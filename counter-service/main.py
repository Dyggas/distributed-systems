import base64
import os
import threading
import time
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI
from pydantic import BaseModel
from pymongo import MongoClient

CONSUL_HOST = os.environ.get("CONSUL_HOST", "consul")
CONSUL_PORT = 8500
CONSUL_URL = f"http://{CONSUL_HOST}:{CONSUL_PORT}"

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


def consul_kv_get(key: str) -> str | None:
    """Read a value from Consul KV store."""
    try:
        with httpx.Client() as client:
            resp = client.get(f"{CONSUL_URL}/v1/kv/{key}")
            if resp.status_code == 200:
                data = resp.json()
                if data:
                    return base64.b64decode(data[0]["Value"]).decode("utf-8")
    except Exception:
        pass
    return None


def register_with_consul():
    """Register this service in Consul with an HTTP health check."""
    payload = {
        "ID": SERVICE_HOST,
        "Name": "counter-service",
        "Address": SERVICE_HOST,
        "Port": SERVICE_PORT,
        "Check": {
            "HTTP": f"http://{SERVICE_HOST}:{SERVICE_PORT}/health",
            "Interval": "10s",
            "Timeout": "5s",
        },
    }
    for attempt in range(5):
        try:
            with httpx.Client() as client:
                resp = client.put(
                    f"{CONSUL_URL}/v1/agent/service/register", json=payload
                )
                print(f"[counter-service] Registered with Consul: {resp.status_code}")
            return
        except Exception as e:
            print(
                f"[counter-service] Consul registration attempt {attempt + 1} failed: {e}"
            )
            time.sleep(2)


def queue_consumer():
    """Background thread that consumes messages from Hazelcast Queue and updates MongoDB."""
    global msg_queue, balances_col
    print("[counter-service] Queue consumer thread started")
    while True:
        try:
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

    # Read config from Consul KV
    mongo_uri = consul_kv_get("config/mongo/uri") or "mongodb://mongo:27017"
    hz_cluster = consul_kv_get("config/hazelcast/cluster-members") or "hazelcast-1:5701"
    hz_cluster_name = consul_kv_get("config/hazelcast/cluster-name") or "dev"
    queue_name = consul_kv_get("config/queue/name") or "counter-queue"

    print(
        f"[counter-service] Consul KV: mongo={mongo_uri}, hz={hz_cluster}, queue={queue_name}"
    )

    # Connect to MongoDB
    mongo_client = MongoClient(mongo_uri)
    db = mongo_client["banking"]
    balances_col = db["balances"]
    print(f"[counter-service] Connected to MongoDB")

    # Connect to Hazelcast
    hz_client = hazelcast.HazelcastClient(
        cluster_members=hz_cluster.split(","),
        cluster_name=hz_cluster_name,
    )
    msg_queue = hz_client.get_queue(queue_name).blocking()
    print(f"[counter-service] Connected to Hazelcast, watching queue '{queue_name}'")

    # Start queue consumer thread
    consumer_thread = threading.Thread(target=queue_consumer, daemon=True)
    consumer_thread.start()

    # Register with Consul
    register_with_consul()

    yield

    # Deregister from Consul
    try:
        with httpx.Client() as client:
            client.put(f"{CONSUL_URL}/v1/agent/service/deregister/{SERVICE_HOST}")
    except Exception:
        pass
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
