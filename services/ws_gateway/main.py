"""Stateful WebSocket gateway for live in-app notifications.

- WS /ws/{user_id}: registers the socket locally and maps
  ws:conn:{user_id} -> {gateway_id} in Redis (heartbeat-refreshed TTL).
- Subscribes to Redis pub/sub channel ws:push:{gateway_id}; the in-app worker
  publishes payloads there, and we fan out to that user's local sockets.
- REST inbox endpoints for history + read receipts.
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from motor.motor_asyncio import AsyncIOMotorDatabase

from notif.config import get_settings
from notif.kafka import LIFECYCLE_TOPIC, Producer, ensure_topics
from notif.models import Channel, LifecycleEvent, utcnow
from notif.mongo import ensure_indexes, get_db
from notif.redis_client import get_redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("ws-gateway")

settings = get_settings()
GATEWAY_ID = settings.gateway_id or f"gw-{uuid.uuid4().hex[:8]}"

WS_CONN_PREFIX = "ws:conn:"
WS_PUSH_CHANNEL = f"ws:push:{GATEWAY_ID}"

# user_id -> set of local websockets
_local: dict[str, set[WebSocket]] = {}
_redis: aioredis.Redis | None = None
_db: AsyncIOMotorDatabase | None = None
_producer: Producer | None = None


async def _refresh_conn(user_id: str) -> None:
    key = f"{WS_CONN_PREFIX}{user_id}"
    await _redis.sadd(key, GATEWAY_ID)
    await _redis.expire(key, settings.ws_conn_ttl_s)


async def _heartbeat() -> None:
    while True:
        await asyncio.sleep(settings.ws_conn_ttl_s / 3)
        for user_id in list(_local):
            if _local[user_id]:
                await _refresh_conn(user_id)


async def _pubsub_listener() -> None:
    pubsub = _redis.pubsub()
    await pubsub.subscribe(WS_PUSH_CHANNEL)
    log.info("listening on %s", WS_PUSH_CHANNEL)
    async for message in pubsub.listen():
        if message["type"] != "message":
            continue
        try:
            data = json.loads(message["data"])
            sockets = _local.get(data.get("user_id", ""), set())
            dead = []
            for ws in sockets:
                try:
                    await ws.send_text(message["data"])
                except Exception:
                    dead.append(ws)
            for ws in dead:
                sockets.discard(ws)
        except Exception:
            log.exception("pubsub dispatch error")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _redis, _db, _producer
    _redis = get_redis(settings)
    _db = get_db(settings)
    await ensure_indexes(settings)
    await ensure_topics(settings)
    _producer = Producer(settings)
    await _producer.start()
    tasks = [asyncio.create_task(_heartbeat()), asyncio.create_task(_pubsub_listener())]
    yield
    for t in tasks:
        t.cancel()
    await _producer.stop()


app = FastAPI(title="WebSocket Gateway", lifespan=lifespan)


@app.websocket("/ws/{user_id}")
async def ws_endpoint(ws: WebSocket, user_id: str):
    await ws.accept()
    _local.setdefault(user_id, set()).add(ws)
    await _refresh_conn(user_id)
    log.info("ws connect user=%s gateway=%s", user_id, GATEWAY_ID)
    try:
        while True:
            msg = await ws.receive_text()
            try:
                data = json.loads(msg)
            except json.JSONDecodeError:
                continue
            if data.get("type") == "ping":
                await ws.send_text(json.dumps({"type": "pong"}))
            elif data.get("type") == "read":
                await _mark_read(user_id, data.get("notification_id"))
    except WebSocketDisconnect:
        pass
    finally:
        socks = _local.get(user_id)
        if socks:
            socks.discard(ws)
            if not socks:
                _local.pop(user_id, None)
                await _redis.srem(f"{WS_CONN_PREFIX}{user_id}", GATEWAY_ID)
        log.info("ws disconnect user=%s", user_id)


async def _mark_read(user_id: str, notification_id: str | None):
    if not notification_id:
        return
    await _db.inapp_inbox.update_many(
        {"user_id": user_id, "notification_id": notification_id, "read": False},
        {"$set": {"read": True}},
    )
    await _db.notifications.update_one(
        {"_id": notification_id},
        {"$set": {"channel_statuses.IN_APP.status": "READ",
                  "channel_statuses.IN_APP.updated_at": utcnow()}},
    )
    await _producer.send_event(LIFECYCLE_TOPIC, LifecycleEvent(
        notification_id=notification_id, user_id=user_id,
        channel=Channel.IN_APP, provider="client", status="READ"))


@app.get("/inbox/{user_id}")
async def inbox(user_id: str, unread_only: bool = False, limit: int = 50):
    query: dict = {"user_id": user_id}
    if unread_only:
        query["read"] = False
    cursor = _db.inapp_inbox.find(query).sort("created_at", -1).limit(limit)
    items = await cursor.to_list(limit)
    for i in items:
        i["_id"] = str(i["_id"])
        i["created_at"] = i["created_at"].isoformat()
    return {"items": items}


@app.post("/inbox/{user_id}/read-all")
async def read_all(user_id: str):
    res = await _db.inapp_inbox.update_many(
        {"user_id": user_id, "read": False}, {"$set": {"read": True}})
    return {"updated": res.modified_count}


@app.get("/health")
async def health():
    return {"status": "ok", "gateway_id": GATEWAY_ID}
