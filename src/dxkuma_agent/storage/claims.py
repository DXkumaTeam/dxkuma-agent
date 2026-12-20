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
current_claim_lost: ContextVar[asyncio.Event | None] = ContextVar(
    "dxkuma_current_claim_lost", default=None
)


def utcnow() -> datetime:
    return datetime.now(UTC)


def stale_cutoff(now: datetime, lease_seconds: float | None = None) -> datetime:
    lease = CLAIM_LEASE_SECONDS if lease_seconds is None else lease_seconds
    return now - timedelta(seconds=lease)


async def renew_until_lost(
    renew: Callable[[], Awaitable[bool]],
    *,
    lost: asyncio.Event | None = None,
) -> bool:
    """长作业租约续期；失租（返回 False、异常或超时）置 lost 并返回 False。"""
    while True:
        await asyncio.sleep(max(0.01, CLAIM_LEASE_SECONDS / 3))
        try:
            async with asyncio.timeout(max(0.01, CLAIM_LEASE_SECONDS / 2)):
                ok = await renew()
        except Exception:
            ok = False
        if not ok:
            if lost is not None:
                lost.set()
            return False
