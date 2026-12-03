"""Lifecycle consumer: applies canonical delivery events to Mongo.

Consumes notif.lifecycle.events (provider webhooks, worker outcomes, client
read receipts) and maintains:
  - channel_statuses on the notification doc (monotonic precedence)
  - append-only delivery_events audit trail
  - acknowledged_at (set on first READ) - stops waterfall escalation
  - user_channel_affinity EMA scores (engagement feedback loop)
  - daily budget refunds on terminal FAILED/SUPPRESSED
"""
from __future__ import annotations

import asyncio
import logging

from notif import routing
from notif.config import get_settings
from notif.kafka import LIFECYCLE_TOPIC, Consumer, ensure_topics
from notif.models import LifecycleEvent, utcnow
from notif.mongo import ensure_indexes, get_db
from notif.postgres import get_pool
from notif.redis_client import get_redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("lifecycle")

settings = get_settings()

# status precedence: don't let a stale event downgrade a terminal state
UPGRADE = {"QUEUED": 0, "PROCESSING": 1, "SENT": 2, "DELIVERED": 3, "READ": 4,
           "FAILED": 4, "SUPPRESSED": 4}


async def apply(db, pool, redis, event: LifecycleEvent) -> None:
    ch = event.channel.value
    doc = await db.notifications.find_one(
        {"_id": event.notification_id},
        {"channel_statuses": 1, "category": 1, "acknowledged_at": 1})
    current = ((doc or {}).get("channel_statuses", {}).get(ch, {}) or {}).get("status", "QUEUED")

    set_fields = {
        f"channel_statuses.{ch}.status": event.status,
        f"channel_statuses.{ch}.provider": event.provider,
        f"channel_statuses.{ch}.updated_at": utcnow(),
    }
    # first READ acknowledges the notification -> cancels waterfall escalation
    if event.status == "READ" and not (doc or {}).get("acknowledged_at"):
        set_fields["acknowledged_at"] = utcnow()

    downgrade = (UPGRADE.get(event.status, 0) < UPGRADE.get(current, 0)
                 and current != "PROCESSING")
    if downgrade and event.status != "READ":
        log.debug("ignoring downgrade %s -> %s for %s", current, event.status,
                  event.notification_id)
    else:
        await db.notifications.update_one(
            {"_id": event.notification_id}, {"$set": set_fields})

    await _record(db, event)
    await _side_effects(db, pool, redis, doc, event)


async def _side_effects(db, pool, redis, doc, event: LifecycleEvent) -> None:
    """Affinity EMA, budget refund, promo fatigue are event-driven side effects."""
    # 1. engagement feedback: EMA per (user, channel)
    reward = routing.STATUS_REWARD.get(event.status)
    if reward is not None and event.user_id:
        try:
            await routing.record_engagement(pool, event.user_id,
                                            event.channel.value, reward)
            await redis.delete(f"affinity:{event.user_id}")
        except Exception:
            log.exception("affinity update failed")

    # 2. idempotent budget refund on terminal non-delivery. Reservation
    # metadata (budget_date, reserved_cost_usd) was persisted by the worker at
    # claim time; the CAS on budget_refunded guarantees exactly-once refund
    # across duplicate lifecycle deliveries, and the refund credits the exact
    # daily bucket that was debited (cross-midnight safe).
    category = (doc or {}).get("category", "")
    if event.status in {"FAILED", "SUPPRESSED"} and category not in routing.BROADCAST_CATEGORIES:
        try:
            ch_status = ((doc or {}).get("channel_statuses", {})
                         .get(event.channel.value, {}))
            reserved = ch_status.get("reserved_cost_usd") or 0
            budget_date = ch_status.get("budget_date")
            if reserved and budget_date and not ch_status.get("budget_refunded"):
                claimed = await db.notifications.find_one_and_update(
                    {"_id": event.notification_id,
                     f"channel_statuses.{event.channel.value}.budget_refunded":
                         {"$ne": True}},
                    {"$set": {f"channel_statuses.{event.channel.value}.budget_refunded":
                              True}})
                if claimed is not None:
                    await routing.refund_budget(redis, pool, event.channel,
                                                reserved, budget_date)
                    log.info("budget refund %s %s $%.6f -> %s",
                             event.notification_id, event.channel.value,
                             reserved, budget_date)
        except Exception:
            log.exception("budget refund failed")

    # 3. promo fatigue counter for BEST_CHANNEL sends that reached SENT+
    if event.status in {"SENT", "DELIVERED", "READ"} and category in routing.BEST_CHANNEL_CATEGORIES:
        try:
            await routing.incr_promo_fatigue(redis, event.user_id)
        except Exception:
            log.exception("fatigue incr failed")


async def _record(db, event: LifecycleEvent) -> None:
    await db.delivery_events.insert_one(event.model_dump(mode="json"))


async def main() -> None:
    await ensure_topics(settings)
    await ensure_indexes(settings)
    db = get_db(settings)
    pool = await get_pool(settings)
    redis = get_redis(settings)
    consumer = Consumer(settings, [LIFECYCLE_TOPIC], "cg-lifecycle")
    await consumer.start()
    log.info("lifecycle consumer running")
    try:
        async for msg in consumer:
            try:
                await apply(db, pool, redis, LifecycleEvent.model_validate(msg.value))
                await consumer.commit(msg)
            except Exception:
                log.exception("lifecycle apply failed offset=%s", msg.offset)
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
