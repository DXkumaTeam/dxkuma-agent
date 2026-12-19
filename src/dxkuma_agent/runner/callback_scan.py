"""Callback 扫描：送达、有界重试、超限置 dead。"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import datetime

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.storage.callbacks import SqlCallbacks

logger = logging.getLogger(__name__)

Tick = Callable[[ChatKey, str, str], Awaitable[bool]]


async def scan(
    callbacks: SqlCallbacks,
    tick: Tick,
    audit: AuditSink,
    *,
    now: datetime,
    is_busy: Callable[[str], bool],
    max_attempts: int,
    backoff_seconds: float,
    allow: Callable[[str], Awaitable[bool]] | None = None,
) -> None:
    for row in await callbacks.due(now):
        chat_id = row["chat_id"]
        if allow is not None and not await allow(chat_id):
            continue
        if is_busy(chat_id):
            continue
        if not await callbacks.claim(row["id"]):
            continue
        try:
            delivered = await tick(
                ChatKey.parse(chat_id), row["payload"]["content"], row["id"]
            )
        except Exception:
            logger.warning("callback delivery failed", exc_info=True)
            delivered = False
        if delivered:
            await callbacks.done(row["id"])
            continue
        attempts = await callbacks.retry(
            row["id"], max_attempts=max_attempts, backoff_seconds=backoff_seconds
        )
        if max_attempts > 0 and attempts >= max_attempts:
            await audit.write(
                "callback_dead",
                callback_id=row["id"],
                chat_id=chat_id,
                attempts=attempts,
            )
