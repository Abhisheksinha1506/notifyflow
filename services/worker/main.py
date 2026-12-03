"""Channel delivery worker.

CHANNEL env selects the channel (EMAIL|SMS|PUSH). Consumes the urgent and
normal topics in separate consumer groups so bulk traffic cannot starve
urgent delivery, and delegates each message to the shared ChannelWorker.
"""
from __future__ import annotations

import asyncio
import logging
import os

from notif.config import get_settings
from notif.delivery import ChannelWorker
from notif.kafka import Consumer, Producer, channel_topic, ensure_topics
from notif.models import Channel, Priority
from notif.mongo import ensure_indexes, get_db
from notif.postgres import get_pool
from notif.redis_client import get_redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("worker")


async def consume_loop(worker: ChannelWorker, settings, topic: str, group: str) -> None:
    consumer = Consumer(settings, [topic], group)
    await consumer.start()
    log.info("consuming %s as %s", topic, group)
    try:
        async for msg in consumer:
            try:
                await worker.handle(msg.value)
                await consumer.commit(msg)
            except Exception:
                log.exception("handle failed for %s offset=%s", topic, msg.offset)
                # do not commit -> redelivery; idempotency gate prevents duplicates
    finally:
        await consumer.stop()


async def main() -> None:
    settings = get_settings()
    channel_name = os.environ.get("CHANNEL", "EMAIL").upper()
    channel = Channel(channel_name)

    await ensure_topics(settings)
    await ensure_indexes(settings)
    producer = Producer(settings)
    await producer.start()
    await get_pool(settings)  # warm pool

    worker = ChannelWorker(
        channel=channel, settings=settings, producer=producer,
        redis=get_redis(settings), db=get_db(settings), pool=await get_pool(settings),
    )
    loops = [
        consume_loop(worker, settings, channel_topic(channel, Priority.URGENT),
                     f"cg-{channel.value.lower()}-urgent"),
        consume_loop(worker, settings, channel_topic(channel, Priority.NORMAL),
                     f"cg-{channel.value.lower()}-normal"),
    ]
    await asyncio.gather(*loops)


if __name__ == "__main__":
    asyncio.run(main())
