"""Constraint-driven routing engine: costs, budgets, affinity, cohorts, fatigue.

Unit economics (USD per message):
    IN_APP 0.00001 | PUSH 0.00005 | EMAIL 0.0008 | SMS 0.015
Scale targets: ~5M notifications/day, ~1M DAU, $500/day paid-channel cap.

Routing modes (derived from category unless overridden):
    BROADCAST    - SECURITY_CRITICAL / TRANSACTIONAL_OTP: all channels now,
                   bypasses budgets, DND, session suppression, fatigue.
    WATERFALL    - TRANSACTIONAL (default): ordered chain, escalate only while
                   acknowledged_at is null.
    BEST_CHANNEL - PROMOTIONAL / DIGEST / MARKETING: one channel + fatigue cap.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

import asyncpg
import redis.asyncio as aioredis

from notif.config import Settings
from notif.models import Channel, Priority, RoutingMode, utcnow

log = logging.getLogger(__name__)

# ---------------------------------------------------------------- unit costs
COST_USD = {
    Channel.IN_APP: 0.00001,
    Channel.PUSH: 0.00005,
    Channel.EMAIL: 0.0008,
    Channel.SMS: 0.015,
}

# Categories that bypass every guardrail.
BROADCAST_CATEGORIES = {"SECURITY_CRITICAL", "TRANSACTIONAL_OTP"}
# Categories that must reach an external channel even during active sessions
# (receipts, statements - the user needs the artifact in their inbox).
RECEIPT_REQUIRED_CATEGORIES = {"PAYMENT_RECEIPT", "INVOICE", "STATEMENT"}
BEST_CHANNEL_CATEGORIES = {"PROMOTIONAL", "DIGEST", "MARKETING", "NEWSLETTER"}

DEFAULT_COHORT_ORDER = [Channel.IN_APP, Channel.PUSH, Channel.EMAIL, Channel.SMS]
COHORT_ORDERS = {
    "mobile_first": [Channel.IN_APP, Channel.PUSH, Channel.EMAIL, Channel.SMS],
    "web_heavy": [Channel.IN_APP, Channel.EMAIL, Channel.PUSH, Channel.SMS],
    "low_data": [Channel.IN_APP, Channel.SMS, Channel.PUSH, Channel.EMAIL],
}

FATIGUE_MAX_PER_DAY = 3
FATIGUE_KEY_TTL_S = 24 * 3600
EMA_ALPHA = 0.2
COLD_START_INTERACTIONS = 5
AFFINITY_CACHE_TTL_S = 300

# reward fed into the EMA per lifecycle status
STATUS_REWARD = {"READ": 1.0, "DELIVERED": 0.6, "SENT": 0.3, "FAILED": 0.0}


def mode_for(category: str, override: RoutingMode | None = None) -> RoutingMode:
    if override:
        return override
    if category in BROADCAST_CATEGORIES:
        return RoutingMode.BROADCAST
    if category in BEST_CHANNEL_CATEGORIES:
        return RoutingMode.BEST_CHANNEL
    return RoutingMode.WATERFALL


# ------------------------------------------------------------------- budgets
# Redis key: budget:remaining:{YYYY-MM-DD}:{channel} -> remaining USD (float).
# Seeded lazily from channel_budgets.daily_budget_usd, TTL 48h. All mutations
# are single atomic Redis commands (DECRBYFLOAT / INCRBYFLOAT) so concurrent
# reservers and cross-midnight refunds are safe.

async def _seed_budget(redis: aioredis.Redis, pool: asyncpg.Pool,
                       date_key: str, channel: Channel) -> None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT daily_budget_usd FROM channel_budgets WHERE channel = $1",
            channel.value)
    usd = float(row["daily_budget_usd"]) if row else _default_budget(channel)
    await redis.set(f"budget:remaining:{date_key}:{channel.value}", usd,
                    nx=True, ex=48 * 3600)


def _default_budget(channel: Channel) -> float:
    return {Channel.IN_APP: 1e9, Channel.PUSH: 100.0,
            Channel.EMAIL: 300.0, Channel.SMS: 300.0}[channel]


async def reserve_budget(redis: aioredis.Redis, pool: asyncpg.Pool,
                         channel: Channel, cost_usd: float,
                         date_key: str | None = None) -> bool:
    """Atomically reserve `cost_usd` from the daily channel budget.

    `date_key` pins the reservation to a specific UTC day (YYYY-MM-DD); it
    defaults to today. Returns the effective date_key via out-param style is
    avoided - callers that need it should pass date_key explicitly.
    Returns False when the daily budget is exhausted.
    """
    date_key = date_key or utcnow().date().isoformat()
    key = f"budget:remaining:{date_key}:{channel.value}"
    if await redis.exists(key) == 0:
        await _seed_budget(redis, pool, date_key, channel)
    # redis-py has no decrbyfloat; incrbyfloat accepts negatives atomically
    remaining = await redis.incrbyfloat(key, -cost_usd)
    if remaining < 0:
        await redis.incrbyfloat(key, cost_usd)  # rollback the reservation
        return False
    return True


async def refund_budget(redis: aioredis.Redis, pool: asyncpg.Pool,
                        channel: Channel, cost_usd: float,
                        date_key: str) -> None:
    """Return a reservation to the exact daily bucket it was debited from.

    `date_key` MUST be the reservation's budget_date so a refund landing after
    midnight credits the correct day.
    """
    key = f"budget:remaining:{date_key}:{channel.value}"
    await redis.incrbyfloat(key, cost_usd)


# ------------------------------------------------------------------ affinity
async def get_affinity(redis: aioredis.Redis, pool: asyncpg.Pool,
                       user_id: str) -> dict[str, float]:
    """channel -> EMA engagement score, Redis-cached for AFFINITY_CACHE_TTL_S."""
    cache_key = f"affinity:{user_id}"
    cached = await redis.get(cache_key)
    if cached:
        import json
        return json.loads(cached)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT channel, ema_score FROM user_channel_affinity WHERE user_id = $1",
            user_id)
    scores = {r["channel"]: float(r["ema_score"]) for r in rows}
    import json
    await redis.set(cache_key, json.dumps(scores), ex=AFFINITY_CACHE_TTL_S)
    return scores


async def total_interactions(pool: asyncpg.Pool, user_id: str) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT COALESCE(SUM(interactions),0) FROM user_channel_affinity "
            "WHERE user_id = $1", user_id) or 0


async def record_engagement(pool: asyncpg.Pool, user_id: str,
                            channel: str, reward: float) -> None:
    """EMA update: score = (1-a)*score + a*reward; interactions += 1."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO user_channel_affinity
               (user_id, channel, ema_score, interactions, updated_at)
               VALUES ($1,$2,$3,1,now())
               ON CONFLICT (user_id, channel) DO UPDATE SET
                 ema_score = (1-$4)*user_channel_affinity.ema_score + $4*$3,
                 interactions = user_channel_affinity.interactions + 1,
                 updated_at = now()""",
            user_id, channel, reward, EMA_ALPHA)
    # affinity cache is per-user JSON; simplest correct invalidation is delete
    # (next read repopulates). Caller passes redis if available.


# ------------------------------------------------------------------- cohorts
async def cohort_order(pool: asyncpg.Pool, user_id: str) -> list[Channel]:
    """Channel priority for cold-start users from user_cohorts + policies."""
    async with pool.acquire() as conn:
        cohort = await conn.fetchval(
            "SELECT cohort FROM user_cohorts WHERE user_id = $1", user_id)
        if cohort:
            row = await conn.fetchrow(
                "SELECT channel_order FROM cohort_policies WHERE cohort = $1",
                cohort)
            if row:
                import json
                return [Channel(c) for c in json.loads(row["channel_order"])]
    return list(DEFAULT_COHORT_ORDER)


# ------------------------------------------------------------------- fatigue
async def promo_fatigue_count(redis: aioredis.Redis, user_id: str) -> int:
    return int(await redis.get(f"fatigue:{user_id}:promo") or 0)


async def incr_promo_fatigue(redis: aioredis.Redis, user_id: str) -> int:
    key = f"fatigue:{user_id}:promo"
    n = await redis.incr(key)
    if n == 1:
        await redis.expire(key, FATIGUE_KEY_TTL_S)
    return n


# ------------------------------------------------------------- session check
async def has_active_session(redis: aioredis.Redis, user_id: str) -> bool:
    return bool(await redis.exists(f"ws:conn:{user_id}"))


# ------------------------------------------------------------------ scoring
def utility_score(affinity: float, channel: Channel) -> float:
    """affinity / unit cost - expensive channels must earn their keep."""
    return affinity / COST_USD[channel]


@dataclass
class RoutePlan:
    mode: RoutingMode
    ordered_channels: list[Channel] = field(default_factory=list)
    suppressed: dict[str, str] = field(default_factory=dict)  # channel -> reason
    estimated_cost_usd: float = 0.0
    fatigue_blocked: bool = False


async def build_plan(
    redis: aioredis.Redis,
    pool: asyncpg.Pool,
    settings: Settings,
    *,
    user_id: str,
    category: str,
    priority: Priority,
    requested: list[Channel] | None,
    routing_mode: RoutingMode | None,
) -> RoutePlan:
    """Decide the ordered channel chain for one notification.

    Does NOT reserve budget - reservation happens per-step at emission time so
    a mid-waterfall budget exhaustion simply skips to the next channel.
    """
    mode = mode_for(category, routing_mode)
    candidates = list(requested) if requested else [
        Channel.IN_APP, Channel.PUSH, Channel.EMAIL, Channel.SMS]
    plan = RoutePlan(mode=mode)

    # BROADCAST: everything, no guards
    if mode == RoutingMode.BROADCAST:
        plan.ordered_channels = candidates
        plan.estimated_cost_usd = sum(COST_USD[c] for c in candidates)
        return plan

    mandatory_receipt = category in RECEIPT_REQUIRED_CATEGORIES

    # Active-session suppression: user is on the app right now -> in-app only,
    # unless the category legally requires an external artifact.
    session_active = await has_active_session(redis, user_id)
    if session_active and not mandatory_receipt:
        if Channel.IN_APP in candidates:
            plan.suppressed.update({c.value: "active_session" for c in candidates
                                    if c != Channel.IN_APP})
            candidates = [Channel.IN_APP]
        else:
            # user didn't request IN_APP but is online: still prefer it (free)
            candidates = [Channel.IN_APP]
            plan.suppressed["_requested"] = "active_session_reroute"

    # BEST_CHANNEL fatigue cap (promotional fatigue, 3/day)
    if mode == RoutingMode.BEST_CHANNEL:
        count = await promo_fatigue_count(redis, user_id)
        if count >= FATIGUE_MAX_PER_DAY:
            plan.fatigue_blocked = True
            plan.suppressed.update({c.value: "fatigue_cap" for c in candidates})
            return plan

    # Ordering: cold-start users follow cohort priority; warm users follow
    # affinity/cost utility.
    interactions = await total_interactions(pool, user_id)
    if interactions < COLD_START_INTERACTIONS:
        order = await cohort_order(pool, user_id)
        rank = {c: i for i, c in enumerate(order)}
        plan.ordered_channels = sorted(candidates, key=lambda c: rank.get(c, 99))
    else:
        affinity = await get_affinity(redis, pool, user_id)
        plan.ordered_channels = sorted(
            candidates,
            key=lambda c: utility_score(affinity.get(c.value, 0.3), c),
            reverse=True,
        )

    # BEST_CHANNEL keeps only the single best channel; the rest are suppressed
    if mode == RoutingMode.BEST_CHANNEL:
        losers = plan.ordered_channels[1:]
        plan.suppressed.update({c.value: "not_selected" for c in losers})
        plan.ordered_channels = plan.ordered_channels[:1]

    plan.estimated_cost_usd = sum(COST_USD[c] for c in plan.ordered_channels)
    return plan
