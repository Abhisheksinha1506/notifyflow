"""Orchestrator: constraint-driven routing decision engine.

Consumes notif.orchestrate. Two message kinds:
  - OrchestrateRequest (kind="route"): build a RoutePlan, persist routing
    metadata on the notification doc, emit the first deliverable ChannelEvent,
    and (for WATERFALL) schedule an escalation check via the retry topics.
  - ChannelEvent (msg_type="escalation_check"): fired by the delay forwarder
    after WATERFALL_ESCALATION_S. If acknowledged_at is still null, reserve
    budget for and emit the next channel in planned_chain; otherwise cancel
    the chain (remaining channels -> SUPPRESSED/acknowledged).

Budget is reserved per emitted step (atomic DECRBY in Redis) and refunded by
the lifecycle consumer on terminal FAILED/SUPPRESSED.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import timedelta

from notif import routing
from notif.config import get_settings
from notif.kafka import (
    ORCHESTRATE_TOPIC, Consumer, Producer, channel_topic, ensure_topics,
    retry_topic_for,
)
from notif.models import (
    Attachment, Channel, ChannelEvent, OrchestrateRequest, Priority,
    RoutingMode, utcnow,
)
from notif.mongo import ensure_indexes, get_db
from notif.postgres import get_pool
from notif.redis_client import get_redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("orchestrator")

ESCALATION_DELAY_S = int(os.environ.get("WATERFALL_ESCALATION_S", "300"))
MAX_CHAIN_STEPS = 8  # safety bound on waterfall length


class Orchestrator:
    def __init__(self, settings):
        self.settings = settings
        self.producer = Producer(settings)
        self.redis = get_redis(settings)
        self.db = get_db(settings)
        self.pool = None  # set in run()

    # ------------------------------------------------------------- routing
    async def handle_route(self, req: OrchestrateRequest) -> None:
        plan = await routing.build_plan(
            self.redis, self.pool, self.settings,
            user_id=req.user_id, category=req.category,
            priority=req.priority, requested=req.channels,
            routing_mode=req.routing_mode)

        doc_update = {
            "routing_mode": plan.mode.value,
            "planned_chain": [c.value for c in plan.ordered_channels],
            "current_step": 0,
            "acknowledged_at": None,
            "estimated_cost_usd": round(plan.estimated_cost_usd, 6),
            "suppression_reasons": plan.suppressed,
            "updated_at": utcnow(),
        }
        # reflect plan-time suppressions in channel statuses
        for ch_name, reason in plan.suppressed.items():
            if ch_name.startswith("_"):
                continue
            doc_update[f"channel_statuses.{ch_name}.status"] = "SUPPRESSED"
            doc_update[f"channel_statuses.{ch_name}.last_error"] = reason
            doc_update[f"channel_statuses.{ch_name}.updated_at"] = utcnow()
        if plan.fatigue_blocked:
            doc_update["fatigue_blocked"] = True

        # CAS: only the first planner wins. Duplicate route deliveries
        # (outbox relay retry, Kafka redelivery) must not re-plan or re-emit -
        # but they MUST resume a plan whose emit phase crashed midway.
        claimed = await self.db.notifications.find_one_and_update(
            {"_id": req.notification_id, "routing_mode": None},
            {"$set": doc_update})
        if claimed is None:
            await self._resume_planned(req.notification_id, req)
            return

        if plan.fatigue_blocked or not plan.ordered_channels:
            log.info("route %s: nothing to send (mode=%s suppressed=%s)",
                     req.notification_id, plan.mode.value, plan.suppressed)
            return

        if plan.mode == RoutingMode.BROADCAST:
            for ch in plan.ordered_channels:
                await self._emit(req, ch, step=0, schedule_check=False)
            return

        if plan.mode == RoutingMode.BEST_CHANNEL:
            await self._emit_best(req.notification_id, req, plan)
            return

        # WATERFALL: emit step 0, schedule escalation check
        await self._emit_step(req.notification_id, req, plan, step=0)

    async def _emit_best(self, notification_id: str, req: OrchestrateRequest,
                         plan) -> None:
        """BEST_CHANNEL: claim once, then try candidates until budget allows.

        The claim tolerates current_step 0 or 1 so a crashed first attempt can
        be resumed by a duplicate route; emitted_channels still guarantees
        at-most-once publish per channel.
        """
        claimed = await self.db.notifications.find_one_and_update(
            {"_id": notification_id, "current_step": {"$lte": 1},
             "acknowledged_at": None},
            {"$set": {"current_step": 1, "updated_at": utcnow()}})
        if claimed is None:
            return
        for ch in plan.ordered_channels + _remaining(req, plan):
            cost = routing.COST_USD[ch]
            date_key = utcnow().date().isoformat()
            if not await routing.reserve_budget(self.redis, self.pool, ch, cost,
                                                date_key=date_key):
                await self.db.notifications.update_one(
                    {"_id": notification_id},
                    {"$set": {f"channel_statuses.{ch.value}.status": "SUPPRESSED",
                              f"channel_statuses.{ch.value}.last_error":
                                  "budget_exhausted",
                              f"channel_statuses.{ch.value}.updated_at":
                                  utcnow()}})
                continue
            emitted = await self._emit(req, ch, step=0, schedule_check=False,
                                       budget=(date_key, cost))
            if not emitted:
                # someone else already emitted this channel - stop, a
                # BEST_CHANNEL notification must not fan out to two channels
                await routing.refund_budget(self.redis, self.pool, ch, cost,
                                            date_key)
                return
            return
        await self.db.notifications.update_one(
            {"_id": notification_id},
            {"$set": {"chain_exhausted": True, "updated_at": utcnow()}})
        log.info("best_channel %s: all candidates over budget", notification_id)

    async def _claim_step(self, notification_id: str, step: int):
        """Atomic CAS: advance current_step only if it still equals `step`
        and the user hasn't acknowledged. Returns the pre-update doc or None."""
        return await self.db.notifications.find_one_and_update(
            {"_id": notification_id, "current_step": step,
             "acknowledged_at": None},
            {"$set": {"current_step": step + 1, "updated_at": utcnow()}})

    async def _emit_step(self, notification_id: str, req: OrchestrateRequest,
                         plan, step: int) -> None:
        """Emit planned_chain[step] if budget allows; else skip to next.

        Each iteration CAS-claims the step BEFORE reserving budget, so
        consumer rebalances/redeliveries cannot double-deduct or double-send.
        """
        chain = plan.ordered_channels
        while step < len(chain) and step < MAX_CHAIN_STEPS:
            if await self._claim_step(notification_id, step) is None:
                log.info("waterfall %s step %d claim lost (advanced/acked)",
                         notification_id, step)
                return
            ch = chain[step]
            cost = routing.COST_USD[ch]
            date_key = utcnow().date().isoformat()
            if await routing.reserve_budget(self.redis, self.pool, ch, cost,
                                            date_key=date_key):
                emitted = await self._emit(req, ch, step=step,
                                           schedule_check=True,
                                           budget=(date_key, cost))
                if not emitted:
                    await routing.refund_budget(self.redis, self.pool, ch, cost,
                                                date_key)
                return
            log.info("waterfall %s step %d channel %s over budget, skipping",
                     notification_id, step, ch.value)
            await self.db.notifications.update_one(
                {"_id": notification_id},
                {"$set": {f"channel_statuses.{ch.value}.status": "SUPPRESSED",
                          f"channel_statuses.{ch.value}.last_error": "budget_exhausted",
                          f"channel_statuses.{ch.value}.updated_at": utcnow()}})
            step += 1
        # chain exhausted without a successful reservation
        await self.db.notifications.update_one(
            {"_id": notification_id},
            {"$set": {"chain_exhausted": True, "updated_at": utcnow()}})

    def _channel_event(self, req: OrchestrateRequest, ch: Channel,
                       step: int = 0) -> ChannelEvent:
        return ChannelEvent(
            notification_id=req.notification_id, user_id=req.user_id,
            channel=ch, priority=req.priority, category=req.category,
            template_id=req.template_id, locale=req.locale,
            variables=req.variables, attachments=req.attachments,
            step=step)

    async def _emit(self, req: OrchestrateRequest, ch: Channel,
                    step: int, schedule_check: bool,
                    budget: tuple[str, float] | None = None) -> bool:
        """Publish a ChannelEvent at most once per (notification, channel).

        Publish-then-flag ordering: a crash between them yields a duplicate
        Kafka message which the worker's atomic claim gate absorbs; the
        inverse order could silently drop a channel. Returns False when the
        channel was already emitted (caller may need to refund budget).
        """
        nid = req.notification_id
        already = await self.db.notifications.find_one(
            {"_id": nid, f"emitted_channels.{ch.value}": True}, {"_id": 1})
        if already:
            return False
        ev = self._channel_event(req, ch, step)
        if budget:
            ev.budget_date, ev.reserved_cost_usd = budget
        # Re-arm the channel status BEFORE publishing: a BEST_CHANNEL fallback
        # may re-emit a channel marked SUPPRESSED/not_selected at plan time,
        # and SUPPRESSED is not worker-claimable. Doing it pre-publish avoids
        # racing a fast worker's PROCESSING claim.
        await self.db.notifications.update_one(
            {"_id": nid},
            {"$set": {f"channel_statuses.{ch.value}.status": "QUEUED",
                      f"channel_statuses.{ch.value}.last_error": None,
                      f"channel_statuses.{ch.value}.updated_at": utcnow()}})
        topic = channel_topic(ch, req.priority)
        await self.producer.send_event(topic, ev)
        await self.db.notifications.update_one(
            {"_id": nid},
            {"$set": {f"emitted_channels.{ch.value}": True}})
        log.info("emit %s -> %s (step %d)", nid, topic, step)
        if schedule_check:
            await self._schedule_check(req, step)
        return True

    async def _schedule_check(self, req: OrchestrateRequest,
                              emitted_step: int,
                              delay_s: int = ESCALATION_DELAY_S) -> None:
        """Park an escalation_check on retry.1m; forwarder releases it to
        notif.orchestrate after deliver_after. delay_s=0 resumes a stalled
        chain immediately (crash-recovery path only)."""
        check = ChannelEvent(
            notification_id=req.notification_id, user_id=req.user_id,
            channel=Channel.IN_APP,  # placeholder; target_topic overrides
            priority=req.priority, category=req.category,
            template_id=req.template_id, locale=req.locale,
            variables=req.variables, attachments=req.attachments,
            msg_type="escalation_check", target_topic=ORCHESTRATE_TOPIC,
            step=emitted_step,
            deliver_after=utcnow() + timedelta(seconds=delay_s),
            defer=True,
        )
        await self.producer.send_event(retry_topic_for(1), check)

    async def _resume_planned(self, nid: str, req: OrchestrateRequest) -> None:
        """Recover a route whose emit phase crashed after the plan CAS won.

        Idempotent: emitted_channels / current_step CASes absorb repeats.
        - WATERFALL step 0 unclaimed        -> emit step 0 (chain intact)
        - WATERFALL prev step claimed but
          never emitted                    -> nudge an immediate check so the
                                              next CAS-claim resumes the chain
        - WATERFALL healthy (prev emitted)  -> a check is already pending; noop
        - BEST_CHANNEL nothing emitted     -> retry candidate loop (CAS-tolerant)
        - BROADCAST                        -> re-emit; emitted flag dedupes
        """
        doc = await self.db.notifications.find_one({"_id": nid})
        if doc is None:
            return
        if (doc.get("acknowledged_at") or doc.get("fatigue_blocked")
                or doc.get("chain_exhausted")):
            return
        mode = RoutingMode(doc.get("routing_mode", "WATERFALL"))
        chain = doc.get("planned_chain") or []
        step = doc.get("current_step") or 0
        emitted = doc.get("emitted_channels") or {}
        plan = routing.RoutePlan(
            mode=mode, ordered_channels=[Channel(c) for c in chain])

        if mode == RoutingMode.BROADCAST:
            for c in chain:
                await self._emit(req, Channel(c), step=0, schedule_check=False)
        elif mode == RoutingMode.BEST_CHANNEL:
            if not emitted:
                await self._emit_best(nid, req, plan)
        elif step == 0:
            await self._emit_step(nid, req, plan, step=0)
        elif step - 1 < len(chain):
            prev = chain[step - 1]
            prev_status = (doc.get("channel_statuses") or {}
                           ).get(prev, {}).get("status")
            if prev not in emitted and prev_status != "SUPPRESSED":
                # prev step was CAS-claimed but crashed before emit: re-emit it
                # now (still the earliest un-sent channel) - _emit schedules the
                # next escalation check, restarting the chain timer.
                ch = Channel(prev)
                cost = routing.COST_USD[ch]
                date_key = utcnow().date().isoformat()
                log.warning("waterfall %s gap at step %d (%s un-emitted), "
                            "re-emitting", nid, step - 1, prev)
                if await routing.reserve_budget(self.redis, self.pool, ch, cost,
                                                date_key=date_key):
                    await self._emit(req, ch, step=step - 1,
                                     schedule_check=True,
                                     budget=(date_key, cost))
                else:
                    await self._schedule_check(req, step - 1, delay_s=0)

    # -------------------------------------------------------- escalation
    async def handle_check(self, check: ChannelEvent) -> None:
        nid = check.notification_id
        doc = await self.db.notifications.find_one({"_id": nid})
        if doc is None:
            log.warning("escalation_check for missing doc %s", nid)
            return
        if doc.get("acknowledged_at"):
            await self._cancel_chain(doc, "acknowledged")
            return
        if doc.get("chain_exhausted") or doc.get("fatigue_blocked"):
            return

        chain = doc.get("planned_chain") or []
        step = doc.get("current_step") or 0
        if step >= len(chain) or step >= MAX_CHAIN_STEPS:
            await self.db.notifications.update_one(
                {"_id": nid}, {"$set": {"chain_exhausted": True,
                                       "updated_at": utcnow()}})
            return

        # rebuild a minimal request view from the doc
        req = OrchestrateRequest(
            notification_id=nid, user_id=doc["user_id"],
            priority=Priority(doc.get("priority", "NORMAL")),
            category=doc.get("category", "TRANSACTIONAL"),
            routing_mode=RoutingMode(doc.get("routing_mode", "WATERFALL")),
            template_id=doc.get("template_id", ""),
            locale=doc.get("locale", "en-US"),
            variables=doc.get("payload_variables", {}),
            attachments=[Attachment(**a) for a in doc.get("attachments", [])],
        )
        plan = routing.RoutePlan(
            mode=RoutingMode.WATERFALL,
            ordered_channels=[Channel(c) for c in chain])
        await self._emit_step(nid, req, plan, step=step)

    async def _cancel_chain(self, doc: dict, reason: str) -> None:
        nid = doc["_id"]
        chain = doc.get("planned_chain") or []
        step = doc.get("current_step") or 0
        remaining = chain[step:] if step < len(chain) else []
        if remaining:
            await self.db.notifications.update_one(
                {"_id": nid},
                {"$set": {**{f"channel_statuses.{c}.status": "SUPPRESSED"
                            for c in remaining},
                          "chain_cancel_reason": reason,
                          "updated_at": utcnow()}})
        log.info("waterfall %s cancelled: %s (remaining=%s)", nid, reason, remaining)

    # ---------------------------------------------------------------- main
    async def run(self) -> None:
        self.pool = await get_pool(self.settings)
        await self.producer.start()
        consumer = Consumer(self.settings, [ORCHESTRATE_TOPIC], "cg-orchestrator")
        await consumer.start()
        log.info("orchestrator consuming %s (escalation delay %ds)",
                 ORCHESTRATE_TOPIC, ESCALATION_DELAY_S)
        try:
            async for msg in consumer:
                try:
                    payload = msg.value
                    if payload.get("msg_type") == "escalation_check":
                        await self.handle_check(ChannelEvent.model_validate(payload))
                    else:
                        await self.handle_route(OrchestrateRequest.model_validate(payload))
                    await consumer.commit(msg)
                except Exception:
                    log.exception("orchestrate handle failed offset=%s", msg.offset)
        finally:
            await consumer.stop()
            await self.producer.stop()


def _remaining(req: OrchestrateRequest, plan) -> list[Channel]:
    """For BEST_CHANNEL fallback: candidates beyond the top pick."""
    seen = set(plan.ordered_channels)
    all_c = req.channels or [Channel.IN_APP, Channel.PUSH, Channel.EMAIL, Channel.SMS]
    return [c for c in all_c if c not in seen]


async def main() -> None:
    settings = get_settings()
    await ensure_topics(settings)
    await ensure_indexes(settings)
    await Orchestrator(settings).run()


if __name__ == "__main__":
    asyncio.run(main())
