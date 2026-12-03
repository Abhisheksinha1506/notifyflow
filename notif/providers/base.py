"""Provider abstraction: one interface, mock + HTTP implementations."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from notif.models import Attachment, ProviderResult
from notif.templates import RenderedTemplate


@dataclass
class RenderedMessage:
    user_id: str
    channel: str
    subject: str
    body_text: str
    body_html: str
    variables: dict = field(default_factory=dict)
    attachments: list[Attachment] = field(default_factory=list)
    template: RenderedTemplate | None = None


class Provider(Protocol):
    name: str

    async def send(self, msg: RenderedMessage) -> ProviderResult: ...
