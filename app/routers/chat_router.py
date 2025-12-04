# app/routers/chat_router.py
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Depends, Query, HTTPException
from typing import List, Optional
from ..websocket_manager import manager, redis_subscriber_loop
from ..models import ChatMessageIn, ChatMessageOut, ChatMessage
from ..db import messages_collection, rooms_collection
import asyncio
import json
from datetime import datetime

router = APIRouter()

@router.websocket("/ws/{room}")
async def websocket_endpoint(websocket: WebSocket, room: str, username: Optional[str] = Query(None)):
    """
    Connect: ws://localhost:8000/ws/<room>?username=alice
    """
    if not username:
        await websocket.close(code=1008)
        return

    await manager.connect(room, websocket)
    # announce join to room (published to redis so all processes see it)
    join_payload = {
        "type": "join",
        "room": room,
        "username": username,
        "ts": datetime.utcnow().isoformat()
    }
    await manager.publish(room, join_payload)
    # send a simple welcome
    await websocket.send_text(json.dumps({"type": "system", "message": f"Welcome to {room}, {username}"}))

    # start redis subscriber task that forwards redis messages to this websocket
    sub_task = asyncio.create_task(redis_subscriber_loop(room, websocket))

    try:
        while True:
            raw = await websocket.receive_text()
            # client sends plain text message
            payload = {
                "type": "message",
                "room": room,
                "username": username,
                "message": raw,
                "ts": datetime.utcnow().isoformat()
            }
            # save to DB
            message_id = await manager.save_message(payload)
            payload["id"] = message_id

            # publish to redis (other workers) and broadcast locally
            await manager.publish(room, payload)
            # also send to local connections in this process
            await manager.broadcast_to_room_inprocess(room, json.dumps(payload))
    except WebSocketDisconnect:
        # notify leave
        leave_payload = {"type": "leave", "room": room, "username": username, "ts": datetime.utcnow().isoformat()}
        await manager.publish(room, leave_payload)
    finally:
        sub_task.cancel()
        await manager.disconnect(room, websocket)

# HTTP: get chat history (last N messages)
@router.get("/rooms/{room}/history", response_model=List[ChatMessageOut])
async def get_history(room: str, limit: int = 50):
    cursor = messages_collection.find({"room": room}).sort("ts", -1).limit(limit)
    docs = []
    async for doc in cursor:
        docs.append(ChatMessageOut(
            id=str(doc.get("_id")),
            room=doc.get("room"),
            username=doc.get("username"),
            message=doc.get("message"),
            ts=doc.get("ts")
        ))
    # return most recent last
    return list(reversed(docs))

# HTTP: list rooms (simple, from rooms collection)
@router.get("/rooms", response_model=List[str])
async def list_rooms():
    cursor = rooms_collection.find({})
    rooms = []
    async for doc in cursor:
        rooms.append(doc.get("room"))
    return rooms
