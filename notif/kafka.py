"""Kafka topic topology, producer and consumer helpers."""
from __future__ import annotations

import json
import logging
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from notif.config import Settings
from notif.models import Channel, ChannelEvent, Priority

log = logging.getLogger(__name__)

LIFECYCLE_TOPIC = "notif.lifecycle.events"
ORCHESTRATE_TOPIC = "notif.orchestrate"
DLQ_TOPIC = "notif.dlq"
DEFER_TOPIC = "notif.deferred"
RETRY_TOPICS = {1: "notif.retry.1m", 2: "notif.retry.5m", 3: "notif.retry.30m"}

URGENT_PARTITIONS = 32
NORMAL_PARTITIONS = 64


def channel_topic(channel: Channel, priority: Priority) -> str:
    if channel == Channel.IN_APP:
        return "notif.inapp.events"
    return f"notif.{channel.value.lower()}.{priority.value.lower()}"


def retry_topic_for(attempt: int) -> str:
    """attempt is 1-based retry count -> delay tier."""
    if attempt <= 1:
        return RETRY_TOPICS[1]
    if attempt == 2:
        return RETRY_TOPICS[2]
    return RETRY_TOPICS[3]


def all_topics() -> list[str]:
    topics = [LIFECYCLE_TOPIC, ORCHESTRATE_TOPIC, DLQ_TOPIC, DEFER_TOPIC, *RETRY_TOPICS.values()]
    for ch in (Channel.EMAIL, Channel.SMS, Channel.PUSH):
        topics += [channel_topic(ch, Priority.URGENT), channel_topic(ch, Priority.NORMAL)]
    topics.append(channel_topic(Channel.IN_APP, Priority.NORMAL))
    return topics


async def ensure_topics(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    try:
        await admin.start()
        existing = set(await admin.list_topics())
        new = []
        for name in all_topics():
            if name in existing:
                continue
            parts = URGENT_PARTITIONS if name.endswith(".urgent") else NORMAL_PARTITIONS
            new.append(NewTopic(name=name, num_partitions=parts, replication_factor=1))
        if new:
            await admin.create_topics(new)
            log.info("created kafka topics: %s", [t.name for t in new])
    finally:
        await admin.close()


class Producer:
    def __init__(self, settings: Settings):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode() if isinstance(k, str) else k,
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def send(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        await self._producer.send_and_wait(topic, value=payload, key=key)

    async def send_event(self, topic: str, event: ChannelEvent | Any) -> None:
        payload = event.model_dump(mode="json") if hasattr(event, "model_dump") else event
        await self.send(topic, event.user_id, payload)


class Consumer:
    """Thin wrapper: manual commits so a message is only acked after handling."""

    def __init__(self, settings: Settings, topics: list[str], group_id: str):
        self._consumer = AIOKafkaConsumer(
            *topics,
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=lambda b: json.loads(b.decode()),
            key_deserializer=lambda b: b.decode() if b else None,
        )

    async def start(self) -> None:
        await self._consumer.start()

    async def stop(self) -> None:
        await self._consumer.stop()

    async def __aiter__(self):
        async for msg in self._consumer:
            yield msg

    async def commit(self, msg) -> None:
        from aiokafka.structs import TopicPartition
        await self._consumer.commit({
            TopicPartition(msg.topic, msg.partition): msg.offset + 1
        })

    async def getmany(self, timeout_ms: int = 500):
        return await self._consumer.getmany(timeout_ms=timeout_ms)

    async def commit_offsets(self, offsets: dict) -> None:
        await self._consumer.commit(offsets)
