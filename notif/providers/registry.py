"""Provider registry.

PROVIDER_MODE=mock  -> deterministic in-process providers (dev/test, no creds).
PROVIDER_MODE=http  -> generic HTTPS POST to the vendor base URL.

Each channel maps to an ordered failover list [primary, secondary].
"""
from __future__ import annotations

import asyncio
import logging
import random
import uuid

import httpx

from notif.config import Settings
from notif.models import ProviderResult
from notif.providers.base import Provider, RenderedMessage

log = logging.getLogger(__name__)


class MockProvider:
    """Simulates a vendor: latency, occasional retryable failure, msg ids."""

    def __init__(self, name: str, latency_s: float = 0.05, fail_rate: float = 0.0):
        self.name = name
        self._latency = latency_s
        self._fail_rate = fail_rate

    async def send(self, msg: RenderedMessage) -> ProviderResult:
        await asyncio.sleep(self._latency)
        if random.random() < self._fail_rate:
            return ProviderResult(
                provider=self.name, ok=False, retryable=True,
                error="mock transient failure",
            )
        prefix = {"EMAIL": "re", "SMS": "SM", "PUSH": "fcm"}.get(msg.channel, "mock")
        return ProviderResult(
            provider=self.name, ok=True,
            provider_msg_id=f"{prefix}_{uuid.uuid4().hex[:16]}",
        )


class HttpProvider:
    """Generic vendor client: POSTs the rendered message to {base}/v1/{channel-path}.

    Configure per-vendor base URLs/credentials via env; real vendor request
    shaping (Resend/Twilio/FCM payloads) plugs in here behind the same send().
    """

    def __init__(self, name: str, base_url: str, api_key: str = "",
                 auth_style: str = "bearer", timeout_s: float = 10.0):
        self.name = name
        self._base = base_url.rstrip("/")
        self._key = api_key
        self._auth_style = auth_style
        self._timeout = timeout_s

    async def send(self, msg: RenderedMessage) -> ProviderResult:
        headers = {"Content-Type": "application/json"}
        if self._key:
            if self._auth_style == "bearer":
                headers["Authorization"] = f"Bearer {self._key}"
            else:
                headers["Authorization"] = f"Basic {self._key}"
        body = {
            "to": msg.user_id,
            "subject": msg.subject,
            "text": msg.body_text,
            "html": msg.body_html,
            "data": msg.variables,
            "attachments": [{"filename": a.filename, "s3_key": a.s3_key} for a in msg.attachments],
        }
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                resp = await client.post(f"{self._base}/v1/notifications", json=body, headers=headers)
        except httpx.TimeoutException:
            return ProviderResult(provider=self.name, ok=False, retryable=True, error="timeout")
        except httpx.HTTPError as e:
            return ProviderResult(provider=self.name, ok=False, retryable=True, error=str(e))

        if resp.status_code < 300:
            data = resp.json() if resp.content else {}
            return ProviderResult(
                provider=self.name, ok=True,
                provider_msg_id=data.get("id") or data.get("message_id"),
                raw=data,
            )
        retryable = resp.status_code in (408, 425, 429) or resp.status_code >= 500
        permanent = 400 <= resp.status_code < 500 and not retryable
        return ProviderResult(
            provider=self.name, ok=False, retryable=retryable, permanent=permanent,
            error=f"HTTP {resp.status_code}: {resp.text[:200]}",
        )


def _build(settings: Settings, channel: str) -> list[Provider]:
    if settings.provider_mode == "http":
        specs = {
            "EMAIL": [("RESEND", settings.resend_base_url, settings.resend_api_key, "bearer"),
                      ("SENDGRID", "https://api.sendgrid.com", settings.resend_api_key, "bearer")],
            "SMS": [("TWILIO", settings.twilio_base_url, settings.twilio_auth_token, "basic"),
                    ("BREVO", "https://api.brevo.com", settings.resend_api_key, "bearer")],
            "PUSH": [("FCM", settings.fcm_base_url, settings.fcm_server_key, "bearer"),
                     ("APNS", "https://api.push.apple.com", "", "bearer")],
        }[channel]
        return [HttpProvider(n, url, key, style, settings.provider_timeout_s) for n, url, key, style in specs]
    # mock mode
    fr = settings.mock_fail_rate
    return {
        "EMAIL": [MockProvider("RESEND", 0.05, fr), MockProvider("SENDGRID", 0.04, fr)],
        "SMS": [MockProvider("TWILIO", 0.03, fr), MockProvider("BREVO", 0.03, fr)],
        "PUSH": [MockProvider("FCM", 0.04, fr), MockProvider("APNS", 0.05, fr)],
    }[channel]


def get_providers(settings: Settings, channel: str) -> list[Provider]:
    return _build(settings, channel)
