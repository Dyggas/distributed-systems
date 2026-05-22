import asyncio
import os
import random
import time
import uuid
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI

CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL", "http://config-server:8005")
HZ_CLUSTER = os.environ.get("HZ_CLUSTER", "hazelcast-1:5701")

# Cache for service URLs from config-server
service_cache: dict[str, list[str]] = {}
cache_timestamp: float = 0
CACHE_TTL = 5.0  # seconds

logging_time = 0.0
counter_time = 0.0

http_client: httpx.AsyncClient | None = None
hz_client = None
msg_queue = None


@asynccontextmanager
async def lifespan(app):
    global http_client, hz_client, msg_queue
    http_client = httpx.AsyncClient(timeout=10.0)

    # Connect to Hazelcast for queue
    hz_client = hazelcast.HazelcastClient(
        cluster_members=HZ_CLUSTER.split(","),
        cluster_name="dev",
    )
    msg_queue = hz_client.get_queue("counter-queue").blocking()

    print(f"[facade] Connected to config-server: {CONFIG_SERVER_URL}")
    print(f"[facade] Connected to Hazelcast queue: counter-queue")
    yield

    await http_client.aclose()
    hz_client.shutdown()


app = FastAPI(lifespan=lifespan)


async def get_service_urls(service_name: str) -> list[str]:
    """Get service URLs from config-server with TTL-based caching."""
    global service_cache, cache_timestamp

    now = time.monotonic()
    cached = service_cache.get(service_name, [])
    should_refresh = (now - cache_timestamp > CACHE_TTL) or len(cached) == 0
    if should_refresh:
        try:
            resp = await http_client.get(f"{CONFIG_SERVER_URL}/services/{service_name}")
            if resp.status_code == 200:
                data = resp.json()
                service_cache[service_name] = data.get("urls", [])
                cache_timestamp = now
        except Exception as e:
            print(f"[facade] Failed to query config-server: {e}")

    return service_cache.get(service_name, [])


async def timed(coro):
    """Run a coroutine and return (result, elapsed_seconds)."""
    start = time.monotonic()
    result = await coro
    return result, time.monotonic() - start


async def call_logging(method: str, path: str, **kwargs):
    """Call a logging-service instance discovered via config-server with failover."""
    urls = await get_service_urls("logging-service")
    if not urls:
        raise Exception("No logging-service instances registered")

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
    """Get a counter-service URL from config-server."""
    urls = await get_service_urls("counter-service")
    if not urls:
        raise Exception("No counter-service instances registered")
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
