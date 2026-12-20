"""Callback 扫描：送达、有界重试、超限置 dead。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from enum import StrEnum

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.storage import claims as claim_cfg
from dxkuma_agent.storage.callbacks import SqlCallbacks

logger = logging.getLogger(__name__)


class CallbackResult(StrEnum):
    """单次 Callback 执行结果：只有持续未就绪的延期不消耗失败次数。"""

    DELIVERED = "delivered"
    DEFERRED = "deferred"
    FAILED = "failed"

    def __bool__(self) -> bool:
        return self is CallbackResult.DELIVERED


Tick = Callable[[ChatKey, str, str], Awaitable[CallbackResult | bool]]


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
        claim_now = max(now, claim_cfg.utcnow())
        token = await callbacks.claim(row["id"], now=claim_now)
        if token is None:
            continue
        renew_task = asyncio.create_task(
            claim_cfg.renew_until_lost(
                lambda rid=row["id"], tok=token: callbacks.renew(rid, tok)
            )
        )
        claim_token = claim_cfg.current_claim.set((row["id"], token))
        try:
            raw = await tick(
                ChatKey.parse(chat_id), row["payload"]["content"], row["id"]
            )
        except Exception:
            logger.warning("callback delivery failed", exc_info=True)
            raw = CallbackResult.FAILED
        finally:
            claim_cfg.current_claim.reset(claim_token)
            renew_task.cancel()
            with suppress(asyncio.CancelledError):
                await renew_task
        if isinstance(raw, bool):
            result = CallbackResult.DELIVERED if raw else CallbackResult.FAILED
        else:
            result = raw
        if result is CallbackResult.DELIVERED:
            await callbacks.done(row["id"], token=token)
            continue
        if result is CallbackResult.DEFERRED:
            await callbacks.defer(row["id"], token=token)
            continue
        attempts = await callbacks.retry(
            row["id"],
            token=token,
            max_attempts=max_attempts,
            backoff_seconds=backoff_seconds,
            now=max(now, claim_cfg.utcnow()),
        )
        if max_attempts > 0 and attempts >= max_attempts:
            await audit.write(
                "callback_dead",
                callback_id=row["id"],
                chat_id=chat_id,
                attempts=attempts,
            )
