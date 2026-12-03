"""In-App worker: persists to the inbox, then pushes live via WebSocket gateways.

Flow: consume notif.inapp.events -> write inbox doc -> look up
ws:conn:{user_id} for gateway node ids -> publish to ws:push:{gateway_id}
Redis channels -> gateways forward to open sockets. Offline users simply get
the inbox row; the client fetches it on next launch.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone

from notif.config import get_settings
from notif.kafka import LIFECYCLE_TOPIC, Consumer, Producer, ensure_topics
from notif.models import Channel, ChannelEvent, LifecycleEvent, utcnow
from notif.mongo import ensure_indexes, get_db
from notif.redis_client import get_redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("inapp-worker")

WS_CONN_PREFIX = "ws:conn:"
WS_PUSH_PREFIX = "ws:push:"


async def handle(redis, db, producer, raw: dict) -> None:
    ev = ChannelEvent.model_validate(raw)
    ch = ev.channel.value  # IN_APP

    # idempotency gate on the notification doc (same pattern as channel workers)
    res = await db.notifications.update_one(
        {"_id": ev.notification_id,
         f"channel_statuses.{ch}.status": {"$in": ["QUEUED", "FAILED", "RETRY"]}},
        {"$set": {f"channel_statuses.{ch}.status": "PROCESSING",
                  f"channel_statuses.{ch}.updated_at": utcnow()},
         "$inc": {f"channel_statuses.{ch}.attempts": 1}},
    )
    if res.matched_count == 1:
        pass  # we own this delivery attempt
    else:
        current = await db.notifications.find_one(
            {"_id": ev.notification_id}, {f"channel_statuses.{ch}.status": 1})
        status = (current or {}).get("channel_statuses", {}).get(ch, {}).get("status")
        if status in {"SENT", "DELIVERED", "READ", "SUPPRESSED"}:
            return  # duplicate consume
        # PROCESSING by another worker or missing doc -> skip
        if status == "PROCESSING":
            return

    # persist to inbox (notification bell history)
    title = str(ev.variables.get("title") or ev.template_id)
    body = str(ev.variables.get("body") or ev.variables.get("message") or "")
    await db.inapp_inbox.insert_one({
        "user_id": ev.user_id,
        "notification_id": ev.notification_id,
        "template_id": ev.template_id,
        "title": title,
        "body": body,
        "variables": ev.variables,
        "priority": ev.priority.value,
        "category": ev.category,
        "read": False,
        "created_at": utcnow(),
    })

    # find connected gateways for this user
    gateways = await redis.smembers(f"{WS_CONN_PREFIX}{ev.user_id}")
    pushed = False
    payload = json.dumps({
        "type": "notification",
        "notification_id": ev.notification_id,
        "user_id": ev.user_id,
        "title": title,
        "body": body,
        "priority": ev.priority.value,
        "created_at": utcnow().isoformat(),
    })
    for gid in gateways:
        await redis.publish(f"{WS_PUSH_PREFIX}{gid}", payload)
        pushed = True

    status = "DELIVERED" if pushed else "SENT"
    await db.notifications.update_one(
        {"_id": ev.notification_id},
        {"$set": {f"channel_statuses.{ch}.status": status,
                  f"channel_statuses.{ch}.provider": "WS_GATEWAY",
                  f"channel_statuses.{ch}.updated_at": utcnow()}},
    )
    await producer.send_event(LIFECYCLE_TOPIC, LifecycleEvent(
        notification_id=ev.notification_id, user_id=ev.user_id,
        channel=Channel.IN_APP, provider="WS_GATEWAY", status=status))


async def main() -> None:
    settings = get_settings()
    await ensure_topics(settings)
    await ensure_indexes(settings)
    producer = Producer(settings)
    await producer.start()
    redis = get_redis(settings)
    db = get_db(settings)

    consumer = Consumer(settings, ["notif.inapp.events"], "cg-inapp-worker")
    await consumer.start()
    log.info("in-app worker consuming notif.inapp.events")
    try:
        async for msg in consumer:
            try:
                await handle(redis, db, producer, msg.value)
                await consumer.commit(msg)
            except Exception:
                log.exception("in-app handle failed offset=%s", msg.offset)
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
