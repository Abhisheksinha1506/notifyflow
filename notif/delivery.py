"""Channel-agnostic delivery pipeline shared by all workers.

Per Kafka message:
  1. defer check        - deliver_after in future -> back to delay topic (no retry cost)
  2. idempotency gate   - atomic Mongo transition to PROCESSING; duplicate consume skips
  3. prefs/DND          - SUPPRESSED or deferred until quiet hours end
  4. template render    - Redis/Postgres template + Jinja2 variables
  5. vendor rate limit  - defer if the provider TPS window is exhausted
  6. provider dispatch  - circuit-breaker failover primary -> secondary
  7. outcome            - status update + lifecycle event, retry escalation or DLQ
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import asyncpg
import redis.asyncio as aioredis
from motor.motor_asyncio import AsyncIOMotorDatabase

from notif import ratelimit, templates
from notif.circuit_breaker import CircuitBreaker
from notif.config import Settings
from notif.kafka import (
    DLQ_TOPIC, LIFECYCLE_TOPIC, Producer, channel_topic, retry_topic_for,
)
from notif.models import (
    Channel, ChannelEvent, LifecycleEvent, Priority, ProviderResult, utcnow,
)
from notif.prefs import get_prefs
from notif.providers import RenderedMessage, get_providers
from notif.providers.base import Provider
from notif.routing import (
    BROADCAST_CATEGORIES, RECEIPT_REQUIRED_CATEGORIES, has_active_session,
)

log = logging.getLogger(__name__)

# Statuses from which a (re)delivery attempt is allowed.
CLAIMABLE = {"QUEUED", "FAILED", "RETRY"}

# Seconds each retry tier delays redelivery (matches topic names).
RETRY_DELAYS = {1: 60, 2: 300, 3: 1800}


class ChannelWorker:
    def __init__(self, channel: Channel, settings: Settings,
                 producer: Producer, redis: aioredis.Redis,
                 db: AsyncIOMotorDatabase, pool: asyncpg.Pool):
        self.channel = channel
        self.settings = settings
        self.producer = producer
        self.redis = redis
        self.db = db
        self.pool = pool
        self.providers: list[Provider] = get_providers(settings, channel.value)
        self.breakers = {p.name: CircuitBreaker() for p in self.providers}

    # ------------------------------------------------------------------ main
    async def handle(self, raw: dict) -> None:
        try:
            event = ChannelEvent.model_validate(raw)
        except Exception:
            log.exception("invalid channel event payload")
            await self._dlq(raw, "malformed payload")
            return
        await self._process(event)

    async def _process(self, ev: ChannelEvent) -> None:
        # 1. deferred message whose time has not arrived -> re-park it
        if ev.deliver_after and ev.deliver_after > utcnow():
            await self.producer.send_event(retry_topic_for(1), ev)
            return

        # 2. idempotency gate: only one consumer wins the status transition
        if not await self._claim(ev):
            log.debug("duplicate delivery skipped: %s/%s",
                      ev.notification_id, self.channel.value)
            return

        # 3. preferences / DND
        prefs = await get_prefs(self.redis, self.pool, self.settings, ev.user_id)
        if prefs.opted_out(self.channel.value, ev.category):
            await self._finish(ev, "SUPPRESSED", provider="system",
                               provider_msg_id=None, error="user opted out")
            return
        mandatory = ev.category in {"SECURITY_CRITICAL", "TRANSACTIONAL_OTP"}
        if ev.priority == Priority.NORMAL and not mandatory and prefs.in_dnd():
            ev.defer = True
            ev.attempt = 0  # deferral must not consume retry budget
            ev.deliver_after = prefs.dnd_end_utc()
            await self._release_claim(ev)
            await self.producer.send_event(retry_topic_for(1), ev)
            return

        # 3b. active-session suppression (defense in depth; orchestrator already
        # filters at plan time, but the user may have come online since).
        exempt = (ev.category in BROADCAST_CATEGORIES
                  or ev.category in RECEIPT_REQUIRED_CATEGORIES
                  or ev.category == "TRANSACTIONAL_OTP")
        if (self.channel != Channel.IN_APP and not exempt
                and await has_active_session(self.redis, ev.user_id)):
            await self._finish(ev, "SUPPRESSED", provider="system",
                               provider_msg_id=None, error="active_session")
            return

        # 4. render template
        tpl = await templates.get_template(
            self.redis, self.pool, self.settings, ev.template_id, ev.locale)
        if tpl is None:
            await self._retry_or_dlq(ev, f"template not found: {ev.template_id}", permanent=True)
            return
        rendered = templates.render(tpl, ev.variables)
        msg = RenderedMessage(
            user_id=ev.user_id, channel=self.channel.value,
            subject=rendered.subject, body_text=rendered.body_text,
            body_html=rendered.body_html, variables=ev.variables,
            attachments=ev.attachments,
        )

        # 5. vendor rate limit -> defer until next window, not a failure
        limited = False
        for p in self.providers:
            if not await ratelimit.allow(self.redis, p.name, self.settings.provider_rate_per_min):
                limited = True
                break
        if limited:
            ev.defer = True
            ev.attempt = 0
            ev.deliver_after = _next_minute_boundary()
            await self._release_claim(ev)
            await self.producer.send_event(retry_topic_for(1), ev)
            return

        # 6. provider dispatch with failover
        result = await self._dispatch(msg)

        # 7. outcome
        if result.ok:
            await self._finish(ev, "SENT", provider=result.provider,
                               provider_msg_id=result.provider_msg_id, error=None)
        elif result.permanent:
            await self._retry_or_dlq(ev, result.error or "permanent failure",
                                     permanent=True, provider=result.provider)
        elif ev.attempt + 1 >= self.settings.max_retries:
            await self._retry_or_dlq(ev, result.error or "retries exhausted",
                                     permanent=True, provider=result.provider)
        else:
            await self._retry_or_dlq(ev, result.error or "provider error",
                                     permanent=False, provider=result.provider)

    async def _dispatch(self, msg: RenderedMessage) -> ProviderResult:
        """Try providers in order, skipping open circuits."""
        last: ProviderResult | None = None
        for p in self.providers:
            breaker = self.breakers[p.name]
            if not breaker.allow_request():
                continue
            res = await p.send(msg)
            breaker.record(error=not res.ok)
            log.info("provider %s -> %s (%s)", p.name,
                     "ok" if res.ok else "fail",
                     res.provider_msg_id or res.error)
            if res.ok:
                return res
            last = res
            if not self.settings.failover_enabled:
                break
        return last or ProviderResult(provider="none", ok=False, retryable=True,
                                      error="no provider available")

    # ------------------------------------------------------------- mechanics
    async def _claim(self, ev: ChannelEvent) -> bool:
        """Atomically move this channel's status into PROCESSING.

        Returns False when the channel already reached a non-claimable state
        (SENT/DELIVERED/READ/PROCESSING/SUPPRESSED) - i.e. a duplicate consume.
        """
        ch = ev.channel.value
        res = await self.db.notifications.update_one(
            {
                "_id": ev.notification_id,
                f"channel_statuses.{ch}.status": {"$in": sorted(CLAIMABLE)},
            },
            {
                "$set": {
                    f"channel_statuses.{ch}.status": "PROCESSING",
                    f"channel_statuses.{ch}.updated_at": utcnow(),
                    # budget reservation metadata for lifecycle refunds
                    # (budget_refunded flag is owned by the lifecycle CAS)
                    f"channel_statuses.{ch}.budget_date": ev.budget_date,
                    f"channel_statuses.{ch}.reserved_cost_usd": ev.reserved_cost_usd,
                },
                "$inc": {f"channel_statuses.{ch}.attempts": 1},
            },
        )
        return res.matched_count == 1

    async def _release_claim(self, ev: ChannelEvent) -> None:
        """Undo the PROCESSING claim when deferring - the message wasn't attempted."""
        ch = ev.channel.value
        await self.db.notifications.update_one(
            {"_id": ev.notification_id},
            {"$set": {f"channel_statuses.{ch}.status": "QUEUED",
                      f"channel_statuses.{ch}.updated_at": utcnow()},
             "$inc": {f"channel_statuses.{ch}.attempts": -1}},
        )

    async def _finish(self, ev: ChannelEvent, status: str, provider,
                      provider_msg_id, error) -> None:
        ch = ev.channel.value
        await self.db.notifications.update_one(
            {"_id": ev.notification_id},
            {"$set": {
                f"channel_statuses.{ch}.status": status,
                f"channel_statuses.{ch}.provider": provider,
                f"channel_statuses.{ch}.provider_msg_id": provider_msg_id,
                f"channel_statuses.{ch}.last_error": error,
                f"channel_statuses.{ch}.updated_at": utcnow(),
            }},
        )
        await self.producer.send_event(LIFECYCLE_TOPIC, LifecycleEvent(
            notification_id=ev.notification_id, user_id=ev.user_id,
            channel=ev.channel, provider=provider or "system", status=status,
        ))

    async def _retry_or_dlq(self, ev: ChannelEvent, error: str,
                            permanent: bool, provider: str | None = None) -> None:
        next_attempt = ev.attempt + 1
        ch = ev.channel.value
        if permanent or next_attempt > self.settings.max_retries:
            await self._finish(ev, "FAILED", provider=provider,
                               provider_msg_id=None, error=error)
            await self._dlq_event(ev, error)
            return
        ev.attempt = next_attempt
        ev.deliver_after = utcnow() + timedelta(seconds=RETRY_DELAYS[next_attempt])
        ev.defer = False
        await self.producer.send_event(retry_topic_for(next_attempt), ev)
        await self.db.notifications.update_one(
            {"_id": ev.notification_id},
            {"$set": {
                f"channel_statuses.{ch}.status": "RETRY",
                f"channel_statuses.{ch}.provider": provider,
                f"channel_statuses.{ch}.last_error": error,
                f"channel_statuses.{ch}.updated_at": utcnow(),
            }},
        )

    async def _dlq_event(self, ev: ChannelEvent, error: str) -> None:
        await self.producer.send(DLQ_TOPIC, ev.user_id, {
            "notification_id": ev.notification_id,
            "user_id": ev.user_id,
            "channel": ev.channel.value,
            "attempt": ev.attempt,
            "error": error,
            "event": ev.model_dump(mode="json"),
        })
        log.error("DLQ: %s/%s attempt=%s error=%s",
                  ev.notification_id, ev.channel.value, ev.attempt, error)

    async def _dlq(self, raw: dict, error: str) -> None:
        await self.producer.send(DLQ_TOPIC, "unknown", {"error": error, "raw": raw})


def _next_minute_boundary() -> datetime:
    """Start of the next fixed-window minute plus a small buffer (rate-limit defer)."""
    now = datetime.now(timezone.utc)
    nxt = (now.replace(second=0, microsecond=0) + timedelta(minutes=1))
    return nxt + timedelta(seconds=5)
