"""Redis access: idempotency, prefs/template cache, rate limits, WS registry."""
from __future__ import annotations

import redis.asyncio as aioredis

from notif.config import Settings

_client: aioredis.Redis | None = None


def get_redis(settings: Settings) -> aioredis.Redis:
    global _client
    if _client is None:
        _client = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _client
