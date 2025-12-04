from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

class ChatMessage(BaseModel):
    room: str
    username: str
    message: str
    ts: Optional[datetime] = Field(default_factory=datetime.utcnow)

class ChatMessageIn(BaseModel):
    message: str

class ChatMessageOut(ChatMessage):
    id: Optional[str] = None

class RoomInfo(BaseModel):
    room: str
    users_count: int = 0