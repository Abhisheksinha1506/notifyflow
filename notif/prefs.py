"""User preferences, channel opt-outs and DND quiet-hours evaluation.

Reads Redis cache `prefs:{user_id}` first, falls back to Postgres
`user_notification_preferences`, and repopulates the cache.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

import asyncpg
import redis.asyncio as aioredis

from notif.config import Settings
from notif.models import MANDATORY_CATEGORIES

log = logging.getLogger(__name__)


@dataclass
class UserPrefs:
    user_id: str
    email_enabled: bool = True
    sms_enabled: bool = True
    push_enabled: bool = True
    inapp_enabled: bool = True
    category_opt_outs: list[str] = field(default_factory=list)
    dnd_start_time: time | None = None
    dnd_end_time: time | None = None
    timezone: str = "UTC"

    def channel_enabled(self, channel: str) -> bool:
        return {
            "EMAIL": self.email_enabled,
            "SMS": self.sms_enabled,
            "PUSH": self.push_enabled,
            "IN_APP": self.inapp_enabled,
        }.get(channel, True)

    def opted_out(self, channel: str, category: str) -> bool:
        if category in MANDATORY_CATEGORIES:
            return False
        return (not self.channel_enabled(channel)) or category in self.category_opt_outs

    def in_dnd(self, now: datetime | None = None) -> bool:
        """True if `now` (UTC) falls inside the user's quiet-hours window."""
        if self.dnd_start_time is None or self.dnd_end_time is None:
            return False
        local = (now or datetime.now(ZoneInfo("UTC"))).astimezone(ZoneInfo(self.timezone))
        t = local.time()
        start, end = self.dnd_start_time, self.dnd_end_time
        if start <= end:
            return start <= t < end
        return t >= start or t < end  # overnight window e.g. 22:00 -> 08:00

    def dnd_end_utc(self, now: datetime | None = None) -> datetime:
        """UTC instant when quiet hours end (used as deliver_after)."""
        now = now or datetime.now(ZoneInfo("UTC"))
        local = now.astimezone(ZoneInfo(self.timezone))
        end_local = datetime.combine(local.date(), self.dnd_end_time, tzinfo=ZoneInfo(self.timezone))
        if end_local <= local:
            end_local += timedelta(days=1)
        return end_local.astimezone(ZoneInfo("UTC"))


_DEFAULT_PREFS = UserPrefs(user_id="")


def _row_to_prefs(row: asyncpg.Record) -> UserPrefs:
    return UserPrefs(
        user_id=row["user_id"],
        email_enabled=row["email_enabled"],
        sms_enabled=row["sms_enabled"],
        push_enabled=row["push_enabled"],
        inapp_enabled=row["inapp_enabled"],
        category_opt_outs=list(row["category_opt_outs"] or []),
        dnd_start_time=row["dnd_start_time"],
        dnd_end_time=row["dnd_end_time"],
        timezone=row["timezone"] or "UTC",
    )


def _to_json(prefs: UserPrefs) -> str:
    d = {
        "user_id": prefs.user_id,
        "email_enabled": prefs.email_enabled,
        "sms_enabled": prefs.sms_enabled,
        "push_enabled": prefs.push_enabled,
        "inapp_enabled": prefs.inapp_enabled,
        "category_opt_outs": prefs.category_opt_outs,
        "dnd_start_time": prefs.dnd_start_time.isoformat() if prefs.dnd_start_time else None,
        "dnd_end_time": prefs.dnd_end_time.isoformat() if prefs.dnd_end_time else None,
        "timezone": prefs.timezone,
    }
    return json.dumps(d)


def _from_json(raw: str) -> UserPrefs | None:
    try:
        d = json.loads(raw)
        for k in ("dnd_start_time", "dnd_end_time"):
            if d.get(k):
                d[k] = time.fromisoformat(d[k])
        return UserPrefs(**d)
    except Exception:
        return None


async def get_prefs(
    redis: aioredis.Redis, pool: asyncpg.Pool, settings: Settings, user_id: str
) -> UserPrefs:
    cached = await redis.get(f"prefs:{user_id}")
    if cached:
        prefs = _from_json(cached)
        if prefs:
            return prefs
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM user_notification_preferences WHERE user_id = $1", user_id
        )
    if row is None:
        return UserPrefs(user_id=user_id)  # default: everything enabled
    prefs = _row_to_prefs(row)
    await redis.set(f"prefs:{user_id}", _to_json(prefs), ex=settings.prefs_cache_ttl_s)
    return prefs
