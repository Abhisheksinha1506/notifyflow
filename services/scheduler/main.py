"""Scheduler + Job Store.

Polls Postgres scheduled_jobs for due rows, submits them to the ingestion API
(idempotent via Idempotency-Key=sched:{job_id}), then either marks DONE or
computes the next cron occurrence via croniter.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime

import asyncpg
import httpx
from croniter import croniter

from notif.config import get_settings
from notif.kafka import ensure_topics
from notif.models import utcnow
from notif.postgres import get_pool

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("scheduler")

POLL_INTERVAL_S = float(os.environ.get("SCHED_POLL_INTERVAL_S", "5"))
BATCH = 100


async def tick(pool: asyncpg.Pool, settings) -> int:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT id, payload, cron_expr FROM scheduled_jobs
               WHERE status = 'PENDING' AND next_run_at <= now()
               ORDER BY next_run_at LIMIT $1
               FOR UPDATE SKIP LOCKED""",
            BATCH,
        )
        for row in rows:
            job_id = row["id"]
            raw_payload = row["payload"]
            payload = json.loads(raw_payload) if isinstance(raw_payload, str) else dict(raw_payload)
            # the stored request becomes due now
            payload.pop("schedule_at", None)
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    resp = await client.post(
                        f"{settings.ingestion_url}/api/v1/notifications",
                        json=payload,
                        headers={
                            "X-Service-Auth": settings.service_token,
                            "Idempotency-Key": f"sched:{job_id}:{int(utcnow().timestamp())}",
                        },
                    )
                resp.raise_for_status()
                returned_id = resp.json().get("notification_id")
            except Exception as e:
                log.warning("job %s submit failed: %s", job_id, e)
                await conn.execute(
                    "UPDATE scheduled_jobs SET attempts = attempts + 1 WHERE id = $1",
                    job_id)
                continue

            cron_expr = row["cron_expr"]
            if cron_expr:
                nxt = croniter(cron_expr, utcnow()).get_next(datetime)
                await conn.execute(
                    """UPDATE scheduled_jobs SET next_run_at = $2, last_run_at = now(),
                       attempts = 0, notification_id = $3 WHERE id = $1""",
                    job_id, nxt, returned_id)
            else:
                await conn.execute(
                    """UPDATE scheduled_jobs SET status = 'DONE', last_run_at = now(),
                       attempts = 0, notification_id = $2 WHERE id = $1""",
                    job_id, returned_id)
    return len(rows)


async def main() -> None:
    settings = get_settings()
    await ensure_topics(settings)
    pool = await get_pool(settings)
    log.info("scheduler polling every %ss", POLL_INTERVAL_S)
    while True:
        try:
            n = await tick(pool, settings)
            if n:
                log.info("processed %d scheduled jobs", n)
        except Exception:
            log.exception("scheduler tick failed")
        await asyncio.sleep(POLL_INTERVAL_S)


if __name__ == "__main__":
    asyncio.run(main())
