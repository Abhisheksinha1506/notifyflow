"""Notification Ingestion Service.

POST /api/v1/notifications - validate, dedupe, persist + outbox, return 202.
GET  /api/v1/notifications/{id} - poll delivery status.
POST /api/v1/notifications/{id}/read - client read receipt.

The outbox relay (background task) publishes embedded pending_events to Kafka
and clears them, giving at-least-once fan-out without a distributed transaction.
"""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

from fastapi import Depends, FastAPI, Header, HTTPException
from motor.motor_asyncio import AsyncIOMotorDatabase

from notif import idempotency
from notif.config import Settings, get_settings
from notif.kafka import ORCHESTRATE_TOPIC, Producer, ensure_topics
from notif.models import (
    Channel, ChannelStatus, IngestResponse, LifecycleEvent,
    NotificationRequest, OrchestrateRequest, RoutingMode, new_id, utcnow,
)
from notif.mongo import ensure_indexes, get_db
from notif.postgres import get_pool
from notif.redis_client import get_redis

log = logging.getLogger(__name__)
settings: Settings = get_settings()
producer: Producer | None = None

ALL_CHANNELS = [Channel.EMAIL, Channel.SMS, Channel.PUSH, Channel.IN_APP]


async def require_auth(x_service_auth: str | None = Header(default=None)) -> None:
    # Internal mesh/mTLS terminates at the load balancer; the shared service
    # token is the application-level check for service-to-service calls.
    if x_service_auth != settings.service_token:
        raise HTTPException(status_code=401, detail="invalid service token")


def _build_route(req: NotificationRequest, notification_id: str) -> OrchestrateRequest:
    return OrchestrateRequest(
        notification_id=notification_id,
        user_id=req.user_id,
        priority=req.priority,
        category=req.category,
        routing_mode=RoutingMode(req.routing_mode) if req.routing_mode else None,
        channels=req.channels,
        template_id=req.template_id,
        locale=req.locale,
        variables=req.variables,
        attachments=req.attachments,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    await ensure_topics(settings)
    await ensure_indexes(settings)
    producer = Producer(settings)
    await producer.start()
    relay = asyncio.create_task(_outbox_relay())
    yield
    relay.cancel()
    await producer.stop()


app = FastAPI(title="Notification Ingestion", lifespan=lifespan)


@app.post("/api/v1/notifications", status_code=202, dependencies=[Depends(require_auth)])
async def ingest(
    req: NotificationRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    db = get_db(settings)
    redis = get_redis(settings)
    key = idempotency_key or new_id("auto")

    # Fast path: known duplicate
    existing = await redis.get(f"idem:{key}")
    if existing:
        return IngestResponse(notification_id=existing,
                              queued_channels=await _channels_of(db, existing))

    notification_id = new_id("notif")
    channels = req.channels or ALL_CHANNELS
    statuses = {ch.value: ChannelStatus().model_dump(mode="json") for ch in channels}

    # Scheduled / recurring -> hand off to the scheduler via Postgres job store
    if req.schedule_at or req.cron_expr:
        pool = await get_pool(settings)
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO scheduled_jobs
                   (id, notification_id, payload, idempotency_key, cron_expr,
                    next_run_at, status)
                   VALUES ($1,$2,$3::jsonb,$4,$5,$6,'PENDING')""",
                new_id("job"), notification_id, json.dumps(req.model_dump(mode="json")),
                key, req.cron_expr, req.schedule_at or utcnow(),
            )
        await redis.set(f"idem:{key}", notification_id, ex=settings.idempotency_ttl_s)
        return IngestResponse(notification_id=notification_id,
                              queued_channels=[], scheduled=True)

    route = _build_route(req, notification_id)
    doc = {
        "_id": notification_id,
        "idempotency_key": key,
        "user_id": req.user_id,
        "tenant_id": "org_default",
        "priority": req.priority.value,
        "category": req.category,
        "routing_mode": req.routing_mode,
        "template_id": req.template_id,
        "locale": req.locale,
        "payload_variables": req.variables,
        "attachments": [a.model_dump() for a in req.attachments],
        "channel_statuses": statuses,
        "planned_chain": [],
        "current_step": 0,
        "acknowledged_at": None,
        "pending_route": route.model_dump(mode="json"),
        "created_at": utcnow(),
    }
    try:
        await db.notifications.insert_one(doc)
    except Exception as e:
        # Unique idempotency_key race: another request won - return theirs
        if "duplicate" in str(e).lower() or "E11000" in str(e):
            dup = await db.notifications.find_one({"idempotency_key": key})
            if dup:
                return IngestResponse(notification_id=dup["_id"],
                                      queued_channels=list(dup.get("channel_statuses", {})))
        raise
    await redis.set(f"idem:{key}", notification_id, ex=settings.idempotency_ttl_s)

    return IngestResponse(notification_id=notification_id,
                          queued_channels=[ch.value for ch in channels])


async def _channels_of(db: AsyncIOMotorDatabase, notification_id: str) -> list[str]:
    doc = await db.notifications.find_one({"_id": notification_id},
                                          {"channel_statuses": 1})
    return list(doc.get("channel_statuses", {})) if doc else []


@app.get("/api/v1/notifications/{notification_id}")
async def get_status(notification_id: str):
    doc = await get_db(settings).notifications.find_one({"_id": notification_id})
    if not doc:
        raise HTTPException(404, "notification not found")
    doc.pop("_id", None)
    doc.pop("pending_route", None)
    return doc


@app.post("/api/v1/notifications/{notification_id}/read",
          dependencies=[Depends(require_auth)])
async def mark_read(notification_id: str, channel: Channel = Channel.IN_APP):
    db = get_db(settings)
    doc = await db.notifications.find_one({"_id": notification_id}, {"user_id": 1})
    await db.notifications.update_one(
        {"_id": notification_id},
        {"$set": {f"channel_statuses.{channel.value}.status": "READ",
                  f"channel_statuses.{channel.value}.updated_at": utcnow()}},
    )
    await producer.send_event("notif.lifecycle.events", LifecycleEvent(
        notification_id=notification_id,
        user_id=(doc or {}).get("user_id", ""), channel=channel,
        provider="client", status="READ"))
    return {"status": "READ"}


# ---------------------------------------------------------------- outbox relay
async def _outbox_relay() -> None:
    """Publish pending_route to the orchestrator, then clear it from the doc."""
    db = get_db(settings)
    while True:
        try:
            doc = await _claim_outbox(db, utcnow())
            if doc is not None:
                await _publish_pending(doc)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("outbox relay error")
        await asyncio.sleep(0.5)


async def _claim_outbox(db: AsyncIOMotorDatabase, now: datetime):
    """Atomically claim a document whose outbox_lock is absent or stale."""
    stale = now - timedelta(seconds=60)
    return await db.notifications.find_one_and_update(
        {
            "pending_route": {"$exists": True, "$ne": None},
            "$or": [
                {"outbox_lock": {"$exists": False}},
                {"outbox_lock": None},
                {"outbox_lock": {"$lt": stale}},
            ],
        },
        {"$set": {"outbox_lock": now}},
    )


async def _publish_pending(doc: dict) -> None:
    route = OrchestrateRequest.model_validate(doc["pending_route"])
    await producer.send_event(ORCHESTRATE_TOPIC, route)
    await get_db(settings).notifications.update_one(
        {"_id": doc["_id"]},
        {"$set": {"pending_route": None}, "$unset": {"outbox_lock": ""}},
    )
