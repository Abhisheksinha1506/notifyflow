"""Vendor TPS protection: fixed-window counter per provider per minute.

Key: ratelimit:{provider}:{epoch_minute}. If the window is exhausted the caller
should defer the message rather than fail it.
"""
from __future__ import annotations

import time

import redis.asyncio as aioredis


async def allow(redis: aioredis.Redis, provider: str, per_min: int) -> bool:
    window = int(time.time() // 60)
    key = f"ratelimit:{provider}:{window}"
    count = await redis.incr(key)
    if count == 1:
        await redis.expire(key, 120)
    return count <= per_min
