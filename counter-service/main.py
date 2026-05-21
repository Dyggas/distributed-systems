from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI()

balances: dict[str, float] = {}


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float


class BalanceResponse(BaseModel):
    user_id: str
    balance: float


@app.post("/", response_model=BalanceResponse)
def post_transaction(tx: Transaction):
    if tx.user_id not in balances:
        balances[tx.user_id] = 0.0
    balances[tx.user_id] += tx.amount
    return BalanceResponse(user_id=tx.user_id, balance=balances[tx.user_id])


@app.get("/user/{user_id}", response_model=BalanceResponse)
def get_user(user_id: str):
    return BalanceResponse(user_id=user_id, balance=balances.get(user_id, 0.0))


@app.get("/accounts")
def get_accounts():
    return balances
