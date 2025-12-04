import asyncio
import json
from fastapi import WebSocket
from typing import Dict, Set
from .redis_client import redis_client
from .db import messages_collection


class WebsocketConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, Set[WebSocket]] = {}
        self.lock = asyncio.Lock()

    async def connect(self, room: str, websocket: WebSocket):
        await websocket.accept()
        async with self.lock:
            self.active_connections.setdefault(room, set()).add(websocket)

    async def disconnect(self, room: str, websocket: WebSocket):
        async with self.lock:
            conns = self.active_connections.get(room)
            if conns and websocket in conns:
                conns.remove(websocket)
                # After removing, cleanup the empty room
                if not conns:
                    self.active_connections.pop(room, None)

    # Broadcast a message to all WebSocket connections in the same process (not using Redis)
    async def broadcast_to_room_inprocess(self, room: str, message: str):
        # send to all local connections in this process
        conns = self.active_connections.get(room, set()).copy()
        coroutins = [ws.send_text(message) for ws in conns]
        if coroutins:
            await asyncio.gather(*coroutins, return_exceptions=True)

    async def publish(self, room: str, payload: dict):
        # publish to redis channel so other workers/processes will receive
        channel = f"room: {room}"
        await redis_client.publish(channel, json.dumps(payload))

    async def save_message(self, payload: dict):
        doc = {
            "room": payload["room"],
            "username": payload["username"],
            "message": payload["message"],
            "ts": payload.get("ts")
        }
        res = await messages_collection.insert_one(doc)
        return str(res.inserted_id)
    
manager = WebsocketConnectionManager()


async def redis_subscriber_loop(room: str, websocket: WebSocket):
    pubsub = redis_client.pubsub()
    channel = f"room: {room}"
    await pubsub.subscribe(channel)

    try:
        # Listen indefinitely
        while True:
            message = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is None:
                await asyncio.sleep(0.01)
                continue
             # message dict: {'type': 'message', 'pattern': None, 'channel': 'room:foo', 'data': '...'}
            if message and message.get("type") == "message":
                data = message.get("data")
                try:
                    await websocket.send_text(data)
                except Exception:
                    break
    finally:
        try:
            await pubsub.unsubscribe(channel)
            await pubsub.close()
        except Exception:
            pass



