"""MongoDB access: primary notification log, outbox relay, inbox, events."""
from __future__ import annotations

import logging

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

from notif.config import Settings

log = logging.getLogger(__name__)

_client: AsyncIOMotorClient | None = None


def get_client(settings: Settings) -> AsyncIOMotorClient:
    global _client
    if _client is None:
        _client = AsyncIOMotorClient(settings.mongo_uri)
    return _client


def get_db(settings: Settings) -> AsyncIOMotorDatabase:
    return get_client(settings)[settings.mongo_db]


async def ensure_indexes(settings: Settings) -> None:
    """Indexes for the notification log, inbox, events and idempotency."""
    db = get_db(settings)
    await db.notifications.create_index("idempotency_key", unique=True, sparse=True)
    await db.notifications.create_index([("user_id", 1), ("created_at", -1)])
    await db.notifications.create_index("outbox_lock")
    await db.inapp_inbox.create_index([("user_id", 1), ("read", 1), ("created_at", -1)])
    await db.delivery_events.create_index([("notification_id", 1), ("timestamp", -1)])
    log.info("mongo indexes ensured")
