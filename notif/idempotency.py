"""Ingestion idempotency: atomic SET NX on idem:{key} -> notification_id."""
from __future__ import annotations

import redis.asyncio as aioredis


async def claim(redis: aioredis.Redis, key: str, notification_id: str, ttl_s: int) -> str | None:
    """Returns the previously stored notification_id on duplicate, else None."""
    stored = await redis.set(f"idem:{key}", notification_id, nx=True, ex=ttl_s)
    if stored:
        return None
    return await redis.get(f"idem:{key}")
