"""Postgres access: user preferences, device tokens, templates, scheduled jobs."""
from __future__ import annotations

import asyncpg

from notif.config import Settings

_pool: asyncpg.Pool | None = None


async def get_pool(settings: Settings) -> asyncpg.Pool:
    global _pool
    if _pool is None:
        _pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=2, max_size=10)
    return _pool
