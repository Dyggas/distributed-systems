import os
import time
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI
from pydantic import BaseModel

CONSUL_HOST = os.environ.get("CONSUL_HOST", "consul")
CONSUL_PORT = 8500
CONSUL_URL = f"http://{CONSUL_HOST}:{CONSUL_PORT}"

SERVICE_HOST = os.environ.get("SERVICE_HOST", "localhost")
SERVICE_PORT = os.environ.get("SERVICE_PORT", "8001")
INTERNAL_PORT = "8001"  # always the container-internal port


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float


hz_client = None
tx_map = None


def consul_kv_get(key: str) -> str | None:
    """Read a value from Consul KV store."""
    import base64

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
        "ID": f"{SERVICE_HOST}",
        "Name": "logging-service",
        "Address": SERVICE_HOST,
        "Port": int(INTERNAL_PORT),
        "Check": {
            "HTTP": f"http://{SERVICE_HOST}:{INTERNAL_PORT}/health",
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
                print(
                    f"[{SERVICE_HOST}:{SERVICE_PORT}] Registered with Consul: {resp.status_code}"
                )
            return
        except Exception as e:
            print(
                f"[{SERVICE_HOST}:{SERVICE_PORT}] Consul registration attempt {attempt + 1} failed: {e}"
            )
            time.sleep(2)


@asynccontextmanager
async def lifespan(app):
    global hz_client, tx_map

    # Read Hazelcast config from Consul KV
    hz_cluster = consul_kv_get("config/hazelcast/cluster-members")
    hz_cluster_name = consul_kv_get("config/hazelcast/cluster-name")
    if not hz_cluster:
        hz_cluster = "hazelcast-1:5701"
    if not hz_cluster_name:
        hz_cluster_name = "dev"

    print(
        f"[{SERVICE_HOST}:{SERVICE_PORT}] Consul KV: hazelcast cluster = {hz_cluster}, name = {hz_cluster_name}"
    )

    # Connect to Hazelcast
    hz_client = hazelcast.HazelcastClient(
        cluster_members=hz_cluster.split(","),
        cluster_name=hz_cluster_name,
    )
    tx_map = hz_client.get_map("transactions").blocking()
    print(f"[{SERVICE_HOST}:{SERVICE_PORT}] Connected to Hazelcast cluster")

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
