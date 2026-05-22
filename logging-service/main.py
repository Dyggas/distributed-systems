import os
from contextlib import asynccontextmanager

import hazelcast
from fastapi import FastAPI
from pydantic import BaseModel

HZ_CLUSTER = os.environ.get("HZ_CLUSTER", "hazelcast-1:5701")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "localhost")
SERVICE_PORT = os.environ.get("SERVICE_PORT", "8001")


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float


hz_client = None
tx_map = None


@asynccontextmanager
async def lifespan(app):
    global hz_client, tx_map
    hz_client = hazelcast.HazelcastClient(
        cluster_members=HZ_CLUSTER.split(","),
        cluster_name="dev",
    )
    tx_map = hz_client.get_map("transactions").blocking()
    print(
        f"[{SERVICE_HOST}:{SERVICE_PORT}] Connected to Hazelcast cluster: {HZ_CLUSTER}"
    )
    yield
    hz_client.shutdown()


app = FastAPI(lifespan=lifespan)


@app.post("/")
def log_transaction(tx: Transaction):
    tx_map.put(tx.transaction_id, tx.dict())
    print(
        f"[{SERVICE_HOST}:{SERVICE_PORT}] Logged: {tx.transaction_id} | user={tx.user_id} | amount={tx.amount}"
    )
    return {"status": "ok"}


@app.get("/user/{user_id}")
def get_user_transactions(user_id: str):
    all_entries = tx_map.values()
    user_txs = [tx for tx in all_entries if tx["user_id"] == user_id]
    return user_txs


@app.get("/health")
def health():
    return {"status": "healthy", "host": SERVICE_HOST, "port": SERVICE_PORT}
