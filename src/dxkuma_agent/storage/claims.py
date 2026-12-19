"""数据库作业认领的租约常量。"""

from __future__ import annotations

from datetime import datetime, timedelta

CLAIM_LEASE_SECONDS = 300.0


def stale_cutoff(now: datetime, lease_seconds: float = CLAIM_LEASE_SECONDS) -> datetime:
    return now - timedelta(seconds=lease_seconds)
