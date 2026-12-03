"""Template fetch + render. Redis read-through cache over Postgres `templates`.

Templates use {{variable}} syntax which Jinja2's sandboxed environment renders
natively; autoescape is on for HTML safety.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass

import asyncpg
import redis.asyncio as aioredis
from jinja2.sandbox import SandboxedEnvironment
from jinja2 import select_autoescape

from notif.config import Settings

log = logging.getLogger(__name__)
_jinja = SandboxedEnvironment(autoescape=select_autoescape(["html", "xml"]))


@dataclass
class RenderedTemplate:
    subject: str
    body_text: str
    body_html: str


async def get_template(
    redis: aioredis.Redis, pool: asyncpg.Pool, settings: Settings,
    template_id: str, locale: str,
) -> dict | None:
    key = f"tpl:{template_id}:{locale}"
    cached = await redis.get(key)
    if cached:
        return json.loads(cached)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT subject, body_text, body_html FROM templates WHERE template_id = $1 AND locale = $2",
            template_id, locale,
        )
        if row is None:
            row = await conn.fetchrow(
                "SELECT subject, body_text, body_html FROM templates WHERE template_id = $1 AND locale = 'en-US'",
                template_id,
            )
    if row is None:
        return None
    data = {"subject": row["subject"], "body_text": row["body_text"], "body_html": row["body_html"]}
    await redis.set(key, json.dumps(data), ex=settings.template_cache_ttl_s)
    return data


def render(template: dict, variables: dict) -> RenderedTemplate:
    def _r(s: str | None) -> str:
        if not s:
            return ""
        return _jinja.from_string(s).render(**variables)

    return RenderedTemplate(
        subject=_r(template.get("subject")),
        body_text=_r(template.get("body_text")),
        body_html=_r(template.get("body_html")),
    )
