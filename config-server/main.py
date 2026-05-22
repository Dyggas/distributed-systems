import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI
from pydantic import BaseModel

SERVICE_PORT = int(os.environ.get("SERVICE_PORT", "8005"))

# In-memory registry: service_name -> list of URLs
registry: dict[str, list[str]] = {}


class RegisterRequest(BaseModel):
    service_name: str
    url: str


@asynccontextmanager
async def lifespan(app):
    print(f"[config-server] Starting on port {SERVICE_PORT}")
    print(f"[config-server] Registry initialized (empty)")
    yield
    print("[config-server] Shutting down")


app = FastAPI(lifespan=lifespan)


@app.post("/register")
def register(req: RegisterRequest):
    if req.service_name not in registry:
        registry[req.service_name] = []
    if req.url not in registry[req.service_name]:
        registry[req.service_name].append(req.url)
        print(f"[config-server] Registered: {req.service_name} -> {req.url}")
    else:
        print(f"[config-server] Already registered: {req.service_name} -> {req.url}")
    return {"status": "ok", "service_name": req.service_name, "url": req.url}


@app.get("/services/{service_name}")
def get_services(service_name: str):
    urls = registry.get(service_name, [])
    return {"service_name": service_name, "urls": urls}


@app.get("/services")
def get_all_services():
    return registry


@app.get("/health")
def health():
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
