import asyncio
import base64
import os
import random
import time
import uuid
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI

CONSUL_HOST = os.environ.get("CONSUL_HOST", "consul")
CONSUL_PORT = 8500
CONSUL_URL = f"http://{CONSUL_HOST}:{CONSUL_PORT}"

logging_time = 0.0
counter_time = 0.0

# TTL cache for Consul service discovery
_service_cache: dict[str, list[str]] = {}
_cache_timestamp: float = 0
CACHE_TTL = 5.0  # seconds

http_client: httpx.AsyncClient | None = None
hz_client = None
msg_queue = None


def consul_kv_get(key: str) -> str | None:
    """Read a value from Consul KV store."""
    try:
        resp = httpx.get(f"{CONSUL_URL}/v1/kv/{key}")
        if resp.status_code == 200:
            data = resp.json()
            if data:
                return base64.b64decode(data[0]["Value"]).decode("utf-8")
    except Exception:
        pass
    return None


@asynccontextmanager
async def lifespan(app):
    global http_client, hz_client, msg_queue
    http_client = httpx.AsyncClient(timeout=10.0)

    # Read config from Consul KV
    hz_cluster = consul_kv_get("config/hazelcast/cluster-members") or "hazelcast-1:5701"
    hz_cluster_name = consul_kv_get("config/hazelcast/cluster-name") or "dev"
    queue_name = consul_kv_get("config/queue/name") or "counter-queue"

    print(f"[facade] Consul KV: hz={hz_cluster}, queue={queue_name}")

    # Connect to Hazelcast for queue
    hz_client = hazelcast.HazelcastClient(
        cluster_members=hz_cluster.split(","),
        cluster_name=hz_cluster_name,
    )
    msg_queue = hz_client.get_queue(queue_name).blocking()

    print(f"[facade] Connected to Consul: {CONSUL_URL}")
    print(f"[facade] Connected to Hazelcast queue: {queue_name}")
    yield

    await http_client.aclose()
    hz_client.shutdown()


app = FastAPI(lifespan=lifespan)


async def get_healthy_services(service_name: str) -> list[str]:
    """Get healthy service instances from Consul with TTL-based caching."""
    global _service_cache, _cache_timestamp

    now = time.monotonic()
    cached = _service_cache.get(service_name, [])
    if cached and now - _cache_timestamp < CACHE_TTL:
        return cached

    try:
        resp = await http_client.get(
            f"{CONSUL_URL}/v1/health/service/{service_name}",
            params={"passing": "true"},
        )
        if resp.status_code == 200:
            services = resp.json()
            urls = [
                f"http://{s['Service']['Address']}:{s['Service']['Port']}"
                for s in services
                if s["Service"]
            ]
            if urls:
                _service_cache[service_name] = urls
                _cache_timestamp = now
            return urls
    except Exception as e:
        print(f"[facade] Failed to query Consul for {service_name}: {e}")

    return cached  # return stale cache on error


async def timed(coro):
    """Run a coroutine and return (result, elapsed_seconds)."""
    start = time.monotonic()
    result = await coro
    return result, time.monotonic() - start


async def call_logging(method: str, path: str, **kwargs):
    """Call a logging-service instance discovered via Consul with failover."""
    urls = await get_healthy_services("logging-service")
    if not urls:
        raise Exception("No healthy logging-service instances in Consul")

    urls = urls[:]
    random.shuffle(urls)
    last_error = None
    for url in urls:
        try:
            if method == "POST":
                resp = await http_client.post(f"{url}{path}", **kwargs)
            else:
                resp = await http_client.get(f"{url}{path}", **kwargs)
            return resp
        except (httpx.ConnectError, httpx.TimeoutException) as e:
            last_error = e
            print(f"[facade] Failed to reach {url}: {e}, trying next...")
            continue
    raise Exception(f"All logging-service instances unavailable: {last_error}")


async def get_counter_url() -> str:
    """Get a healthy counter-service URL from Consul."""
    urls = await get_healthy_services("counter-service")
    if not urls:
        raise Exception("No healthy counter-service instances in Consul")
    return random.choice(urls)


@app.post("/")
async def create_transaction(request: dict):
    global logging_time, counter_time

    user_id = request["user_id"]
    amount = request["amount"]
    transaction_id = str(uuid.uuid4())

    payload = {"transaction_id": transaction_id, "user_id": user_id, "amount": amount}

    # Send to logging-service via HTTP (parallel with queue put)
    log_task = timed(call_logging("POST", "/", json=payload))

    # Send to counter-service via Hazelcast Queue (async — non-blocking)
    queue_start = time.monotonic()
    msg_queue.put(payload)
    queue_elapsed = time.monotonic() - queue_start
    counter_time += queue_elapsed

    (log_resp, log_elapsed) = await log_task
    logging_time += log_elapsed

    return {"transaction_id": transaction_id, "status": "queued"}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    global logging_time, counter_time

    # Always fetch transactions from logging-service
    log_resp, log_elapsed = await timed(call_logging("GET", f"/user/{user_id}"))
    logging_time += log_elapsed
    transactions = log_resp.json()

    # Try to get balance from counter-service
    try:
        counter_url = await get_counter_url()
        cnt_resp, cnt_elapsed = await timed(
            http_client.get(f"{counter_url}/user/{user_id}")
        )
        counter_time += cnt_elapsed
        balance = cnt_resp.json().get("balance")
    except (httpx.ConnectError, httpx.TimeoutException, Exception) as e:
        print(f"[facade] Counter-service unavailable: {e}")
        balance = None

    return {"balance": balance, "transactions": transactions}


@app.get("/accounts")
async def get_accounts():
    global counter_time

    try:
        counter_url = await get_counter_url()
        resp, elapsed = await timed(http_client.get(f"{counter_url}/accounts"))
        counter_time += elapsed
        return resp.json()
    except (httpx.ConnectError, httpx.TimeoutException, Exception) as e:
        print(f"[facade] Counter-service unavailable: {e}")
        return {}


@app.get("/timing")
async def get_timing():
    return {"logging_time": logging_time, "counter_time": counter_time}


@app.post("/timing/reset")
async def reset_timing():
    global logging_time, counter_time
    logging_time = 0.0
    counter_time = 0.0
    return {"logging_time": logging_time, "counter_time": counter_time}
