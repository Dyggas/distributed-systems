from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI()

transactions: dict = {}


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float


@app.post("/")
def log_transaction(tx: Transaction):
    transactions[tx.transaction_id] = tx.dict()
    print(f"Logged transaction: {tx.transaction_id} | user={tx.user_id} | amount={tx.amount}")
    return {"status": "ok"}


@app.get("/user/{user_id}")
def get_user_transactions(user_id: str):
    user_txs = [tx for tx in transactions.values() if tx["user_id"] == user_id]
    return user_txs
