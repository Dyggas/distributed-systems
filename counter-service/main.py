import os
import threading
import time
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI
from pydantic import BaseModel
from pymongo import MongoClient

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
HZ_CLUSTER = os.environ.get("HZ_CLUSTER", "hazelcast-1:5701")
CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL", "http://config-server:8005")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "counter-service")
SERVICE_PORT = int(os.environ.get("SERVICE_PORT", "8004"))


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float


class BalanceResponse(BaseModel):
    user_id: str
    balance: float


mongo_client = None
db = None
balances_col = None
hz_client = None
msg_queue = None


def queue_consumer():
    """Background thread that consumes messages from Hazelcast Queue and updates MongoDB."""
    global msg_queue, balances_col
    print("[counter-service] Queue consumer thread started")
    while True:
        try:
            # blocking take() — waits for a message
            item = msg_queue.take()
            tx = dict(item)
            user_id = tx["user_id"]
            amount = tx["amount"]
            tx_id = tx["transaction_id"]

            balances_col.update_one(
                {"user_id": user_id},
                {"$inc": {"balance": amount}},
                upsert=True,
            )
            doc = balances_col.find_one({"user_id": user_id})
            balance = doc["balance"] if doc else 0.0
            print(
                f"[counter-service] Consumed from queue: {tx_id} | user={user_id} | amount={amount} | balance={balance}"
            )
        except Exception as e:
            print(f"[counter-service] Queue consumer error: {e}")
            time.sleep(1)


@asynccontextmanager
async def lifespan(app):
    global mongo_client, db, balances_col, hz_client, msg_queue

    # Connect to MongoDB
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client["banking"]
    balances_col = db["balances"]
    print(f"[counter-service] Connected to MongoDB at {MONGO_URI}")

    # Connect to Hazelcast
    hz_client = hazelcast.HazelcastClient(
        cluster_members=HZ_CLUSTER.split(","),
        cluster_name="dev",
    )
    msg_queue = hz_client.get_queue("counter-queue").blocking()
    print(f"[counter-service] Connected to Hazelcast, watching queue 'counter-queue'")

    # Start queue consumer thread
    consumer_thread = threading.Thread(target=queue_consumer, daemon=True)
    consumer_thread.start()

    # Register with config-server
    for attempt in range(3):
        try:
            with httpx.Client() as client:
                resp = client.post(
                    f"{CONFIG_SERVER_URL}/register",
                    json={
                        "service_name": "counter-service",
                        "url": f"http://{SERVICE_HOST}:{SERVICE_PORT}",
                    },
                )
                print(
                    f"[counter-service] Registered with config-server: {resp.status_code}"
                )
            break
        except Exception as e:
            print(
                f"[counter-service] Config-server registration attempt {attempt + 1} failed: {e}"
            )
            if attempt < 2:
                time.sleep(2)

    yield

    hz_client.shutdown()
    mongo_client.close()


app = FastAPI(lifespan=lifespan)


@app.post("/", response_model=BalanceResponse)
def post_transaction(tx: Transaction):
    """Direct POST — still available for direct calls."""
    balances_col.update_one(
        {"user_id": tx.user_id},
        {"$inc": {"balance": tx.amount}},
        upsert=True,
    )
    doc = balances_col.find_one({"user_id": tx.user_id})
    balance = doc["balance"] if doc else 0.0
    print(
        f"[counter-service] Direct transaction: {tx.transaction_id} | user={tx.user_id} | amount={tx.amount} | balance={balance}"
    )
    return BalanceResponse(user_id=tx.user_id, balance=balance)


@app.get("/user/{user_id}", response_model=BalanceResponse)
def get_user(user_id: str):
    doc = balances_col.find_one({"user_id": user_id})
    balance = doc["balance"] if doc else 0.0
    return BalanceResponse(user_id=user_id, balance=balance)


@app.get("/accounts")
def get_accounts():
    result = {}
    for doc in balances_col.find():
        result[doc["user_id"]] = doc["balance"]
    return result


@app.get("/health")
def health():
    return {"status": "healthy"}
