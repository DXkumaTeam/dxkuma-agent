"""数据库作业认领的租约、时钟与当前持有者上下文。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

CLAIM_LEASE_SECONDS = 300.0

current_claim: ContextVar[tuple[str, str] | None] = ContextVar(
    "dxkuma_current_claim", default=None
)


def utcnow() -> datetime:
    return datetime.now(UTC)


def stale_cutoff(now: datetime, lease_seconds: float | None = None) -> datetime:
    lease = CLAIM_LEASE_SECONDS if lease_seconds is None else lease_seconds
    return now - timedelta(seconds=lease)


async def renew_until_lost(renew: Callable[[], Awaitable[bool]]) -> None:
    """长作业租约续期；失去所有权时返回。"""
    while True:
        await asyncio.sleep(max(0.01, CLAIM_LEASE_SECONDS / 3))
        if not await renew():
            return
