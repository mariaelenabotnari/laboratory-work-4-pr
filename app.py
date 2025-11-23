import os
import time
import random
import logging
import threading
from typing import Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

ROLE = os.getenv("ROLE", "follower").lower()
PORT = int(os.getenv("PORT", "8080"))

WRITE_QUORUM = int(os.getenv("WRITE_QUORUM", "1"))
MIN_DELAY_MS = float(os.getenv("MIN_DELAY_MS", "0.1"))
MAX_DELAY_MS = float(os.getenv("MAX_DELAY_MS", "1.0"))

FOLLOWER_URLS_ENV = os.getenv("FOLLOWER_URLS", "")
FOLLOWER_URLS = [url.strip() for url in FOLLOWER_URLS_ENV.split(",") if url.strip()]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger("kvstore")

log.info(f"ROLE = {ROLE}, PORT = {PORT}, QUORUM = {WRITE_QUORUM}")
log.info(f"FOLLOWERS = {FOLLOWER_URLS}")

STORE: Dict[str, Dict[str, int]] = {}
STORE_LOCK = threading.Lock()

CURRENT_VERSION = 0

replication_pool = ThreadPoolExecutor(max_workers=20)

HTTP = httpx.Client(timeout=3.0)

app = FastAPI()


def send_update_to_follower(url: str, key: str, value: Optional[str], version: int, delete_flag: bool):
    delay = random.uniform(MIN_DELAY_MS, MAX_DELAY_MS) / 1000.0
    time.sleep(delay)

    try:
        response = HTTP.post(
            f"{url}/replicate",
            json={"key": key, "value": value, "version": version, "is_delete": delete_flag},
        )

        return response.status_code == 200

    except Exception as e:
        log.warning(f"Replicate to {url} EXCEPTION: {e}")
        return False


def broadcast_and_wait(key: str, value: Optional[str], version: int, delete_flag: bool):
    if not FOLLOWER_URLS:
        return 0

    replication_tasks = [
        replication_pool.submit(send_update_to_follower, url, key, value, version, delete_flag)
        for url in FOLLOWER_URLS
    ]

    success = 0
    for task in as_completed(replication_tasks):
        try:
            if task.result():
                success += 1
                if success >= WRITE_QUORUM:
                    return success
        except:
            pass

    return success


@app.get("/kv/{key}")
def get_key(key: str):
    with STORE_LOCK:
        entry = STORE.get(key)

    if entry is None:
        raise HTTPException(status_code=404, detail="key not found")

    return {
        "key": key,
        "value": entry["value"],
        "version": entry["version"],
    }


@app.put("/kv/{key}")
async def put_key(key: str, request: Request):
    global CURRENT_VERSION

    if ROLE != "leader":
        raise HTTPException(status_code=403, detail="not leader")

    body = await request.json()
    if "value" not in body:
        raise HTTPException(status_code=400, detail="missing value")

    value = body["value"]

    with STORE_LOCK:
        CURRENT_VERSION += 1
        version = CURRENT_VERSION
        STORE[key] = {"value": value, "version": version}

    acks = broadcast_and_wait(key, value, version, delete_flag=False)

    if acks >= WRITE_QUORUM:
        return {
            "status": "ok",
            "key": key,
            "value": value,
            "version": version,
            "acks": acks,
        }
    else:
        raise HTTPException(
            status_code=500,
            detail=f"quorum failed: {acks}/{WRITE_QUORUM}"
        )


@app.delete("/kv/{key}")
def delete_key(key: str):
    global CURRENT_VERSION

    if ROLE != "leader":
        raise HTTPException(status_code=403, detail="not leader")

    with STORE_LOCK:
        if key not in STORE:
            raise HTTPException(status_code=404, detail="key not found")

        CURRENT_VERSION += 1
        version = CURRENT_VERSION
        del STORE[key]

    acks = broadcast_and_wait(key, None, version, delete_flag=True)

    if acks >= WRITE_QUORUM:
        return {
            "status": "ok",
            "key": key,
            "version": version,
            "acks": acks
        }
    else:
        raise HTTPException(
            status_code=500,
            detail=f"quorum failed: {acks}/{WRITE_QUORUM}"
        )


class ReplicateBody(BaseModel):
    key: str
    value: Optional[str] = None
    version: int
    is_delete: bool = False


@app.post("/replicate")
def receive_update(body: ReplicateBody):
    if ROLE != "follower":
        raise HTTPException(status_code=403, detail="not follower")

    key = body.key
    value = body.value
    version = body.version

    with STORE_LOCK:
        existing_entry = STORE.get(key)

        if body.is_delete:
            if existing_entry is None or version >= existing_entry["version"]:
                STORE.pop(key, None)
        else:
            if existing_entry is None or version >= existing_entry["version"]:
                STORE[key] = {"value": value, "version": version}

    return {"status": "ok"}


@app.get("/health")
def health():
    return {"status": "ok", "role": ROLE, "count": len(STORE)}
