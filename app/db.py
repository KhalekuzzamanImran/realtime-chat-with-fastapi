import os
from motor.motor_asyncio import AsyncIOMotorClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "chatdb")

mongo_client = AsyncIOMotorClient(MONGO_URL)
db = mongo_client[MONGO_DB]

# Collections
messages_collection = db["messages"]
users_collection = db["users"]
rooms_collection = db["rooms"]