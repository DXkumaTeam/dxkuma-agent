"""round 表持久化。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import or_, select, update
from sqlalchemy.engine import CursorResult

from dxkuma_agent.runner.state import Round
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import round as round_t

ROUND_LEASE_SECONDS = 30.0


class SqlRoundStore:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def create(
        self,
        r: Round,
        *,
        owner_id: str | None = None,
        lease_seconds: float = ROUND_LEASE_SECONDS,
    ) -> None:
        now = datetime.now(UTC)
        lease_until = (
            now + timedelta(seconds=max(0.0, lease_seconds))
            if owner_id is not None and lease_seconds > 0
            else None
        )
        async with self._db.session() as s:
            await s.execute(
                round_t.insert().values(
                    id=r.id,
                    chat_id=r.chat_id,
                    trigger=r.trigger.value,
                    state=r.state.value,
                    owner_id=owner_id,
                    lease_until=lease_until,
                )
            )

    async def heartbeat(
        self,
        round_id: str,
        owner_id: str,
        *,
        lease_seconds: float = ROUND_LEASE_SECONDS,
    ) -> bool:
        """续租活跃回合；已被恢复器认领或关闭时返回 False 停止续租。"""
        now = datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(round_t)
                    .where(round_t.c.id == round_id)
                    .where(round_t.c.owner_id == owner_id)
                    .where(round_t.c.state.in_(["queued", "running"]))
                    .where(round_t.c.lease_until.is_not(None))
                    .where(round_t.c.lease_until > now)
                    .values(
                        lease_until=now + timedelta(seconds=max(0.0, lease_seconds))
                    )
                ),
            )
            return bool(result.rowcount)

    async def close(self, r: Round, *, owner_id: str | None = None) -> bool:
        now = datetime.now(UTC)
        stmt = round_t.update().where(round_t.c.id == r.id)
        if owner_id is not None:
            stmt = stmt.where(round_t.c.owner_id == owner_id)
            stmt = stmt.where(round_t.c.state.in_(["queued", "running"]))
            stmt = stmt.where(round_t.c.lease_until.is_not(None))
            stmt = stmt.where(round_t.c.lease_until > now)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    stmt.values(
                        state=r.state.value,
                        committed=r.committed,
                        braked=r.braked,
                        degraded=r.degraded,
                        closed_at=now,
                        owner_id=None,
                        lease_until=None,
                    )
                ),
            )
            return bool(result.rowcount)

    async def expire_lease(
        self,
        round_id: str,
        owner_id: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        """主动让当前持有者的租约过期，使失败收尾保持可被恢复器认领。"""
        at = now or datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    round_t.update()
                    .where(round_t.c.id == round_id)
                    .where(round_t.c.owner_id == owner_id)
                    .where(round_t.c.state.in_(["queued", "running"]))
                    .values(lease_until=at - timedelta(seconds=1))
                ),
            )
            return bool(result.rowcount)

    async def stale(self, minutes: int = 10) -> list[tuple[str, str]]:
        now = datetime.now(UTC)
        cutoff = now - timedelta(minutes=minutes)
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(round_t.c.id, round_t.c.chat_id)
                    .where(round_t.c.state.in_(["queued", "running"]))
                    .where(round_t.c.created_at < cutoff)
                    .where(
                        or_(
                            round_t.c.lease_until.is_(None),
                            round_t.c.lease_until <= now,
                        )
                    )
                )
            ).all()
        return [(r[0], r[1]) for r in rows]
