"""Core domain models and Kafka/API payload schemas."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


class Channel(str, Enum):
    EMAIL = "EMAIL"
    SMS = "SMS"
    PUSH = "PUSH"
    IN_APP = "IN_APP"


class Priority(str, Enum):
    URGENT = "URGENT"
    NORMAL = "NORMAL"


# Categories that bypass user opt-outs and DND quiet hours.
MANDATORY_CATEGORIES = {"SECURITY_CRITICAL", "TRANSACTIONAL_OTP"}


class Attachment(BaseModel):
    filename: str
    s3_key: str


class NotificationRequest(BaseModel):
    """POST /api/v1/notifications request body."""

    user_id: str
    priority: Priority = Priority.NORMAL
    category: str = "TRANSACTIONAL"
    channels: list[Channel] | None = None  # default: all channels
    template_id: str
    locale: str = "en-US"
    variables: dict[str, Any] = Field(default_factory=dict)
    attachments: list[Attachment] = Field(default_factory=list)
    schedule_at: datetime | None = None
    cron_expr: str | None = None  # recurring; requires schedule_at as first run
    routing_mode: str | None = None  # BROADCAST|WATERFALL|BEST_CHANNEL override


class ChannelStatus(BaseModel):
    status: str = "QUEUED"  # QUEUED|PROCESSING|SENT|DELIVERED|READ|FAILED|SUPPRESSED
    provider: str | None = None
    provider_msg_id: str | None = None
    attempts: int = 0
    last_error: str | None = None
    updated_at: datetime = Field(default_factory=utcnow)


class ChannelEvent(BaseModel):
    """Message published to channel Kafka topics and retry topics."""

    notification_id: str
    user_id: str
    channel: Channel
    priority: Priority
    category: str
    template_id: str
    locale: str
    variables: dict[str, Any] = Field(default_factory=dict)
    attachments: list[Attachment] = Field(default_factory=list)
    attempt: int = 0          # retry_count; deferrals do not increment this
    deliver_after: datetime | None = None
    defer: bool = False       # True when delayed for DND/schedule, not a failure
    trace_id: str | None = None
    created_at: datetime = Field(default_factory=utcnow)
    # --- routing orchestration fields (ignored by channel workers) ---
    msg_type: str = "deliver"          # "deliver" | "escalation_check"
    target_topic: str | None = None    # forwarder override; default = channel topic
    step: int = 0                      # position in planned_chain (0-based)
    # budget reservation metadata (set by orchestrator at emit time)
    budget_date: str | None = None     # YYYY-MM-DD UTC of the reservation
    reserved_cost_usd: float = 0.0


class RoutingMode(str, Enum):
    BROADCAST = "BROADCAST"        # all channels, immediately, bypasses guards
    WATERFALL = "WATERFALL"        # sequential escalation until acknowledged
    BEST_CHANNEL = "BEST_CHANNEL"  # single highest-utility channel


class OrchestrateRequest(BaseModel):
    """Payload on notif.orchestrate. kind=route plans delivery; the
    escalation_check variant (msg_type on ChannelEvent) advances waterfalls."""

    kind: str = "route"
    notification_id: str
    user_id: str
    priority: Priority
    category: str
    routing_mode: RoutingMode | None = None  # override; default derived from category
    channels: list[Channel] | None = None    # requested channels; None = all
    template_id: str
    locale: str = "en-US"
    variables: dict[str, Any] = Field(default_factory=dict)
    attachments: list[Attachment] = Field(default_factory=list)


class LifecycleEvent(BaseModel):
    """Canonical delivery-status event on notif.lifecycle.events."""

    event_id: str = Field(default_factory=lambda: new_id("evt"))
    notification_id: str
    user_id: str
    channel: Channel
    provider: str
    status: str  # SENT|DELIVERED|READ|FAILED|SUPPRESSED|BOUNCED
    raw_provider_code: str | None = None
    timestamp: datetime = Field(default_factory=utcnow)


class IngestResponse(BaseModel):
    status: str = "ACCEPTED"
    notification_id: str
    queued_channels: list[Channel] = Field(default_factory=list)
    scheduled: bool = False


class ProviderResult(BaseModel):
    provider: str
    ok: bool
    provider_msg_id: str | None = None
    retryable: bool = False
    permanent: bool = False
    error: str | None = None
    raw: dict[str, Any] = Field(default_factory=dict)
