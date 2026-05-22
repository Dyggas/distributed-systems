import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel
from pymongo import MongoClient

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")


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


@asynccontextmanager
async def lifespan(app):
    global mongo_client, db, balances_col
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client["banking"]
    balances_col = db["balances"]
    print(f"[counter-service] Connected to MongoDB at {MONGO_URI}")
    yield
    mongo_client.close()


app = FastAPI(lifespan=lifespan)


@app.post("/", response_model=BalanceResponse)
def post_transaction(tx: Transaction):
    balances_col.update_one(
        {"user_id": tx.user_id},
        {"$inc": {"balance": tx.amount}},
        upsert=True,
    )
    doc = balances_col.find_one({"user_id": tx.user_id})
    balance = doc["balance"] if doc else 0.0
    print(
        f"[counter-service] Transaction: {tx.transaction_id} | user={tx.user_id} | amount={tx.amount} | balance={balance}"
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
