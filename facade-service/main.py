import asyncio
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

LOGGING_URL = "http://logging-service:8001"
COUNTER_URL = "http://counter-service:8002"

logging_time = 0.0
counter_time = 0.0

http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app):
    global http_client
    http_client = httpx.AsyncClient()
    yield
    await http_client.aclose()


app = FastAPI(lifespan=lifespan)


@app.post("/")
async def create_transaction(request: dict):
    global logging_time, counter_time

    user_id = request["user_id"]
    amount = request["amount"]
    transaction_id = str(uuid.uuid4())

    payload = {"transaction_id": transaction_id, "user_id": user_id, "amount": amount}

    start_log = time.monotonic()
    log_task = http_client.post(f"{LOGGING_URL}/", json=payload)
    start_cnt = time.monotonic()
    cnt_task = http_client.post(f"{COUNTER_URL}/", json=payload)

    results = await asyncio.gather(log_task, cnt_task)

    logging_time += time.monotonic() - start_log
    counter_time += time.monotonic() - start_cnt

    balance = results[1].json().get("balance")

    return {"transaction_id": transaction_id, "balance": balance}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    global logging_time, counter_time

    start_log = time.monotonic()
    log_task = http_client.get(f"{LOGGING_URL}/user/{user_id}")
    start_cnt = time.monotonic()
    cnt_task = http_client.get(f"{COUNTER_URL}/user/{user_id}")

    results = await asyncio.gather(log_task, cnt_task)

    logging_time += time.monotonic() - start_log
    counter_time += time.monotonic() - start_cnt

    transactions = results[0].json()
    balance = results[1].json().get("balance")

    return {"balance": balance, "transactions": transactions}


@app.get("/accounts")
async def get_accounts():
    global counter_time

    start = time.monotonic()
    resp = await http_client.get(f"{COUNTER_URL}/accounts")
    counter_time += time.monotonic() - start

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
