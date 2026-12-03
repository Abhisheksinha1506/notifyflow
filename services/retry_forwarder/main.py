"""Delay forwarder: drains retry/defer topics back into channel topics.

Every retry-tier topic (1m/5m/30m) and deferred messages land here. A message is
held until its deliver_after timestamp, then republished to its channel topic.

Offset safety: per partition we only commit the contiguous prefix of resolved
offsets, so a crash replays unprocessed work. Worker-side idempotency absorbs
the rare duplicate caused by publish-then-crash-before-commit.
"""
from __future__ import annotations

import asyncio
import heapq
import logging
import time
from dataclasses import dataclass, field

from aiokafka.structs import TopicPartition

from notif.config import get_settings
from notif.kafka import (
    RETRY_TOPICS, Consumer, Producer, channel_topic, ensure_topics,
)
from notif.models import ChannelEvent

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("retry-forwarder")

POLL_MS = 500
RETRY_BACKOFF_S = 5.0


@dataclass
class PartitionState:
    """Ordered pending work for one topic partition."""

    start_offset: int | None = None      # first offset seen after assignment
    resolved: set[int] = field(default_factory=set)
    prefix_len: int = 0                  # contiguous resolved count from start
    heap: list = field(default_factory=list)  # (deliver_ts, offset, payload)

    def push(self, deliver_ts: float, offset: int, payload: dict) -> None:
        if self.start_offset is None:
            self.start_offset = offset
        heapq.heappush(self.heap, (deliver_ts, offset, payload))

    def due(self, now_ts: float):
        out = []
        while self.heap and self.heap[0][0] <= now_ts:
            out.append(heapq.heappop(self.heap))
        return out

    def mark_resolved(self, offset: int) -> int | None:
        """Record a resolved offset; return the next committable offset."""
        self.resolved.add(offset)
        assert self.start_offset is not None
        while self.start_offset + self.prefix_len in self.resolved:
            self.resolved.discard(self.start_offset + self.prefix_len)
            self.prefix_len += 1
        return self.start_offset + self.prefix_len  # = next offset to consume


async def main() -> None:
    settings = get_settings()
    await ensure_topics(settings)
    producer = Producer(settings)
    await producer.start()
    consumer = Consumer(settings, list(RETRY_TOPICS.values()), "cg-retry-forwarder")
    await consumer.start()

    states: dict[TopicPartition, PartitionState] = {}
    log.info("delay forwarder running on %s", list(RETRY_TOPICS.values()))

    try:
        while True:
            records = await consumer.getmany(timeout_ms=POLL_MS)
            now_ts = time.time()
            commits: dict[TopicPartition, int] = {}

            for tp, msgs in records.items():
                st = states.setdefault(tp, PartitionState())
                for msg in msgs:
                    try:
                        ev = ChannelEvent.model_validate(msg.value)
                        deliver_ts = ev.deliver_after.timestamp() if ev.deliver_after else 0.0
                    except Exception:
                        deliver_ts, payload = 0.0, msg.value
                    else:
                        payload = msg.value
                    st.push(deliver_ts, msg.offset, payload)

            # flush due messages
            for tp, st in states.items():
                for deliver_ts, offset, payload in st.due(now_ts):
                    try:
                        ev = ChannelEvent.model_validate(payload)
                        topic = ev.target_topic or channel_topic(ev.channel, ev.priority)
                        await producer.send_event(topic, ev)
                    except Exception:
                        log.exception("forward failed offset=%s; retrying in %ss",
                                      offset, RETRY_BACKOFF_S)
                        st.push(now_ts + RETRY_BACKOFF_S, offset, payload)
                        continue
                    nxt = st.mark_resolved(offset)
                    if nxt is not None:
                        commits[tp] = nxt

            if commits:
                await consumer.commit_offsets(commits)
            await asyncio.sleep(0.05)
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
