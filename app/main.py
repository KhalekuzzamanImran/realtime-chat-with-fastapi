import os
import uvicorn
from fastapi import FastAPI
from .routers.chat_router import router as chat_router
from .db import db, messages_collection, rooms_collection


app = FastAPI(title="Realtime Chat")

app.include_router(chat_router)

@app.on_event("startup")
async def startup():
    # create indexes if needed
    await messages_collection.create_index("room")
    await messages_collection.create_index("ts")
    # optionally seed a room
    await rooms_collection.update_one({"room":"general"}, {"$setOnInsert":{"room":"general"}}, upsert=True)

if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=int(os.getenv("PORT", 8000)), reload=True)
