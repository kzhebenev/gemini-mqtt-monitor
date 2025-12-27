import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
import paho.mqtt.client as mqtt
import random

app = FastAPI()
templates = Jinja2Templates(directory='templates')

# Хранилище данных
mqtt_data = {'topics': {}, 'sys': {}, 'clients_seen': set(['Monitor-Backend']), 'stats': {'messages_total': 0}}
connected_websockets = []
msg_queue = asyncio.Queue()
loop = None

# Конфигурация ПО УМОЛЧАНИЮ (БЕЗ ПАРОЛЕЙ)
config = {
    "mqtt": {"host": "your_broker_address", "port": 1883, "user": "", "pass": ""},
    "sim_active": False
}

def get_msk_time():
    return datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=3))).strftime('%d.%m.%Y %H:%M:%S')

def predict_commands(payload):
    sug = set()
    if str(payload).upper() in ['ON', 'OFF', 'AUTO']: sug.update(['ON', 'OFF', 'AUTO'])
    if isinstance(payload, dict):
        if any(k in payload for k in ['relay', 'mode', 'status']): sug.update(['ON', 'OFF', 'AUTO', 'STATUS'])
    return sorted(list(sug))

async def broadcast_worker():
    while True:
        topic, payload = await msg_queue.get()
        now = get_msk_time()
        try:
            if isinstance(payload, bytes): payload = payload.decode()
            try: payload = json.loads(payload)
            except: pass
        except: payload = '[Binary]'

        entry = {'value': payload, 'time': now, 'predictions': predict_commands(payload)}
        if topic.startswith('$SYS'): mqtt_data['sys'][topic] = entry
        else:
            mqtt_data['topics'][topic] = entry
            root = topic.split('/')[0]
            if root: mqtt_data['clients_seen'].add(root)
        
        mqtt_data['stats']['messages_total'] += 1
        update_msg = {
            'type': 'update', 'topic': topic, 'data': entry, 'is_sys': topic.startswith('$SYS'),
            'clients': sorted(list(mqtt_data['clients_seen'])),
            'stats': {'topics_count': len(mqtt_data['topics']), 'clients_count': len(mqtt_data['clients_seen'])}
        }
        for ws in connected_websockets[:]:
            try: await ws.send_json(update_msg)
            except: 
                if ws in connected_websockets: connected_websockets.remove(ws)
        msg_queue.task_done()

def on_message(client, userdata, msg):
    if loop: loop.call_soon_threadsafe(msg_queue.put_nowait, (msg.topic, msg.payload))

def on_connect(client, userdata, flags, rc, props=None):
    client.subscribe('#')
    client.subscribe('$SYS/#')

try:
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id="Gemini-Monitor-Server")
except AttributeError:
    mqtt_client = mqtt.Client(client_id="Gemini-Monitor-Server")

mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message

async def mqtt_simulator():
    sim_topics = ["home/hall/temp", "factory/robot/telemetry", "office/security/gate"]
    while True:
        if config["sim_active"]:
            t = random.choice(sim_topics)
            v = {"id": "SIM-42", "status": "OK", "battery": random.randint(10, 100)} if "telemetry" in t else random.choice(["ON", "OFF", "22.5"])
            mqtt_client.publish(t, json.dumps(v) if isinstance(v, dict) else str(v))
        await asyncio.sleep(random.uniform(0.5, 1.5))

@app.on_event('startup')
async def startup():
    global loop
    loop = asyncio.get_running_loop()
    asyncio.create_task(broadcast_worker())
    asyncio.create_task(mqtt_simulator())
    if config["mqtt"]["user"]: mqtt_client.username_pw_set(config["mqtt"]["user"], config["mqtt"]["pass"])
    try:
        mqtt_client.connect(config["mqtt"]["host"], config["mqtt"]["port"], 60)
        mqtt_client.loop_start()
    except: pass

@app.get('/')
async def index(request: Request): return templates.TemplateResponse('index.html', {'request': request})

@app.websocket('/ws')
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    connected_websockets.append(websocket)
    await websocket.send_json({
        'type': 'init', 'topics': mqtt_data['topics'], 'sys': mqtt_data['sys'], 'config': config,
        'clients': sorted(list(mqtt_data['clients_seen'])),
        'stats': {'topics_count': len(mqtt_data['topics']), 'clients_count': len(mqtt_data['clients_seen'])}
    })
    try:
        while True:
            data = await websocket.receive_json()
            if data.get('type') == 'publish':
                p = data['payload']
                mqtt_client.publish(data['topic'], json.dumps(p) if isinstance(p, (dict, list)) else str(p))
            elif data.get('type') == 'toggle_sim':
                config["sim_active"] = not config["sim_active"]
                await websocket.send_json({'type': 'sim_status', 'active': config['sim_active']})
    except: pass
    finally: connected_websockets.remove(websocket)
