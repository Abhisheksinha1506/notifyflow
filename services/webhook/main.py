"""Provider delivery-callback webhook.

POST /webhooks/v1/providers/{provider} - verifies the HMAC-SHA256 signature,
normalizes the vendor payload, and publishes a canonical LifecycleEvent to
notif.lifecycle.events.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging

from fastapi import FastAPI, HTTPException, Request

from notif.config import get_settings
from notif.kafka import LIFECYCLE_TOPIC, Producer, ensure_topics
from notif.models import Channel, LifecycleEvent

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("webhook")

settings = get_settings()
producer: Producer | None = None

app = FastAPI(title="Provider Webhook")


@app.on_event("startup")
async def startup():
    global producer
    await ensure_topics(settings)
    producer = Producer(settings)
    await producer.start()


@app.on_event("shutdown")
async def shutdown():
    if producer:
        await producer.stop()


def _verify_signature(body: bytes, signature: str | None) -> bool:
    if not signature:
        return False
    expected = hmac.new(settings.webhook_secret.encode(), body, hashlib.sha256).hexdigest()
    # accept "sha256=<hex>" (Svix/Twilio style) or bare hex
    provided = signature.removeprefix("sha256=").strip()
    return hmac.compare_digest(expected, provided)


@app.post("/webhooks/v1/providers/{provider}")
async def provider_callback(provider: str, request: Request):
    body = await request.body()
    signature = (
        request.headers.get("x-webhook-signature")
        or request.headers.get("x-twilio-signature")
        or request.headers.get("svix-signature")
    )
    if not _verify_signature(body, signature):
        raise HTTPException(401, "invalid signature")

    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(400, "invalid JSON")

    notification_id = data.get("notification_id") or data.get("notificationId")
    channel_raw = (data.get("channel") or "EMAIL").upper()
    status = (data.get("status") or data.get("event_type") or "").upper()
    provider_msg_id = data.get("provider_msg_id") or data.get("message_id")

    # normalize common vendor statuses
    status_map = {
        "DELIVERED": "DELIVERED", "EMAIL.DELIVERED": "DELIVERED",
        "OPENED": "READ", "EMAIL.OPENED": "READ",
        "CLICKED": "READ",
        "BOUNCED": "FAILED", "COMPLAINED": "FAILED", "UNSUBSCRIBED": "SUPPRESSED",
        "FAILED": "FAILED", "UNDELIVERED": "FAILED",
        "SENT": "SENT", "QUEUED": "QUEUED",
    }
    canonical = status_map.get(status, status if status in {
        "SENT", "DELIVERED", "READ", "FAILED", "SUPPRESSED"} else "FAILED")

    if not notification_id:
        raise HTTPException(400, "notification_id required")

    event = LifecycleEvent(
        notification_id=notification_id,
        user_id=data.get("user_id", ""),
        channel=Channel(channel_raw) if channel_raw in Channel._value2member_map_ else Channel.EMAIL,
        provider=provider.upper(),
        status=canonical,
        raw_provider_code=status,
    )
    await producer.send_event(LIFECYCLE_TOPIC, event)
    log.info("lifecycle %s %s -> %s", notification_id, channel_raw, canonical)
    return {"status": "accepted"}


@app.get("/health")
async def health():
    return {"status": "ok"}
