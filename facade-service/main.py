import asyncio
import os
import random
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

LOGGING_URLS = os.environ.get(
    "LOGGING_URLS",
    "http://logging-service-1:8001,http://logging-service-2:8002,http://logging-service-3:8003",
).split(",")
COUNTER_URL = os.environ.get("COUNTER_URL", "http://counter-service:8004")

logging_time = 0.0
counter_time = 0.0

http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app):
    global http_client
    http_client = httpx.AsyncClient(timeout=10.0)
    print(f"[facade] Logging URLs: {LOGGING_URLS}")
    print(f"[facade] Counter URL: {COUNTER_URL}")
    yield
    await http_client.aclose()


app = FastAPI(lifespan=lifespan)


async def timed(coro):
    """Run a coroutine and return (result, elapsed_seconds)."""
    start = time.monotonic()
    result = await coro
    return result, time.monotonic() - start


async def call_logging(method: str, path: str, **kwargs):
    """Call a logging-service instance with failover across all instances."""
    urls = LOGGING_URLS[:]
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


@app.post("/")
async def create_transaction(request: dict):
    global logging_time, counter_time

    user_id = request["user_id"]
    amount = request["amount"]
    transaction_id = str(uuid.uuid4())

    payload = {"transaction_id": transaction_id, "user_id": user_id, "amount": amount}

    (log_resp, log_elapsed), (cnt_resp, cnt_elapsed) = await asyncio.gather(
        timed(call_logging("POST", "/", json=payload)),
        timed(http_client.post(f"{COUNTER_URL}/", json=payload)),
    )

    logging_time += log_elapsed
    counter_time += cnt_elapsed

    balance = cnt_resp.json().get("balance")

    return {"transaction_id": transaction_id, "balance": balance}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    global logging_time, counter_time

    (log_resp, log_elapsed), (cnt_resp, cnt_elapsed) = await asyncio.gather(
        timed(call_logging("GET", f"/user/{user_id}")),
        timed(http_client.get(f"{COUNTER_URL}/user/{user_id}")),
    )

    logging_time += log_elapsed
    counter_time += cnt_elapsed

    transactions = log_resp.json()
    balance = cnt_resp.json().get("balance")

    return {"balance": balance, "transactions": transactions}


@app.get("/accounts")
async def get_accounts():
    global counter_time

    resp, elapsed = await timed(http_client.get(f"{COUNTER_URL}/accounts"))
    counter_time += elapsed

    return resp.json()


@app.get("/timing")
async def get_timing():
    return {"logging_time": logging_time, "counter_time": counter_time}


@app.post("/timing/reset")
async def reset_timing():
    global logging_time, counter_time
    logging_time = 0.0
    counter_time = 0.0
    return {"logging_time": logging_time, "counter_time": counter_time}
