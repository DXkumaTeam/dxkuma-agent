"""延迟作业：linger 窗口等可撤销的轻量调度。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, cast, overload

from sqlalchemy import CursorResult, RowMapping, and_, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.claims import stale_cutoff, utcnow
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import scheduled_job as job_t


class SqlSchedule:
    def __init__(self, db: Database) -> None:
        self._db = db

    @overload
    async def schedule_linger(
        self,
        chat_id: str,
        *,
        fire_at: datetime,
        payload: dict,
        kind: str = "linger",
        guard: None = None,
    ) -> str: ...

    @overload
    async def schedule_linger(
        self,
        chat_id: str,
        *,
        fire_at: datetime,
        payload: dict,
        kind: str = "linger",
        guard: tuple[str, str] | None,
    ) -> str | None: ...

    async def schedule_linger(
        self,
        chat_id: str,
        *,
        fire_at: datetime,
        payload: dict,
        kind: str = "linger",
        guard: tuple[str, str] | None = None,
    ) -> str | None:
        """同 chat 只保留一条待触发 linger，新消息会先撤销旧的。

        guard=(job_id, token) 要求该作业在调度事务内仍持有有效租约，
        避免已失效的旧执行者取消更新登记的作业。
        """
        job_id = uuid.uuid4().hex
        for _ in range(5):
            try:
                cancelled_ids: list[str] = []
                async with self._db.session() as s:
                    now = utcnow()
                    active_ids = list(
                        (
                            await s.execute(
                                select(job_t.c.id)
                                .where(job_t.c.chat_id == chat_id)
                                .where(job_t.c.kind == kind)
                                .where(job_t.c.state.in_(("pending", "claimed")))
                            )
                        )
                        .scalars()
                        .all()
                    )
                    if guard is not None:
                        guard_id, guard_token = guard
                        owned_id = (
                            await s.execute(
                                select(job_t.c.id)
                                .where(job_t.c.id == guard_id)
                                .where(job_t.c.state == "claimed")
                                .where(job_t.c.claim_token == guard_token)
                                .where(job_t.c.claimed_at > stale_cutoff(now))
                                .limit(1)
                            )
                        ).scalar_one_or_none()
                        if owned_id is None:
                            return None
                        result = cast(
                            "CursorResult[Any]",
                            await s.execute(
                                update(job_t)
                                .where(job_t.c.id == guard_id)
                                .where(job_t.c.state == "claimed")
                                .where(job_t.c.claim_token == guard_token)
                                .where(job_t.c.claimed_at > stale_cutoff(now))
                                .values(
                                    state="cancelled",
                                    claim_token=None,
                                    claimed_at=None,
                                    updated_at=now,
                                )
                            ),
                        )
                        if not result.rowcount:
                            return None
                    await s.execute(
                        update(job_t)
                        .where(job_t.c.chat_id == chat_id)
                        .where(job_t.c.kind == kind)
                        .where(job_t.c.state.in_(("pending", "claimed")))
                        .values(
                            state="cancelled",
                            claim_token=None,
                            claimed_at=None,
                            updated_at=datetime.now(UTC),
                        )
                    )
                    await s.execute(
                        job_t.insert().values(
                            id=job_id,
                            kind=kind,
                            chat_id=chat_id,
                            fire_at=fire_at,
                            payload=payload,
                        )
                    )
                    cancelled_ids = active_ids
                for old_id in cancelled_ids:
                    self._db.notify_job(old_id)
                return job_id
            except IntegrityError:
                continue
        raise RuntimeError("scheduled job replacement conflict")

    async def cancel(self, chat_id: str, *, kind: str = "linger") -> int:
        async with self._db.session() as s:
            active_ids = list(
                (
                    await s.execute(
                        select(job_t.c.id)
                        .where(job_t.c.chat_id == chat_id)
                        .where(job_t.c.kind == kind)
                        .where(job_t.c.state.in_(("pending", "claimed")))
                    )
                )
                .scalars()
                .all()
            )
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.chat_id == chat_id)
                    .where(job_t.c.kind == kind)
                    .where(job_t.c.state.in_(("pending", "claimed")))
                    .values(
                        state="cancelled",
                        claim_token=None,
                        claimed_at=None,
                        updated_at=datetime.now(UTC),
                    )
                ),
            )
        for job_id in active_ids:
            self._db.notify_job(job_id)
        return int(result.rowcount or 0)

    async def due(self, now: datetime, *, kind: str = "linger") -> list[RowMapping]:
        cutoff = stale_cutoff(now)
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(job_t)
                        .where(job_t.c.kind == kind)
                        .where(
                            or_(
                                job_t.c.state == "pending",
                                and_(
                                    job_t.c.state == "claimed",
                                    or_(
                                        job_t.c.claimed_at.is_(None),
                                        job_t.c.claimed_at <= cutoff,
                                    ),
                                ),
                            )
                        )
                        .where(job_t.c.fire_at <= now)
                        .order_by(job_t.c.fire_at)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def claim(self, job_id: str, *, now: datetime | None = None) -> str | None:
        """原子认领并返回所有者令牌；租约过期的 claimed 才允许被重新认领。"""
        claimed_at = now or utcnow()
        cutoff = stale_cutoff(claimed_at)
        token = uuid.uuid4().hex
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.id == job_id)
                    .where(
                        or_(
                            job_t.c.state == "pending",
                            and_(
                                job_t.c.state == "claimed",
                                or_(
                                    job_t.c.claimed_at.is_(None),
                                    job_t.c.claimed_at <= cutoff,
                                ),
                            ),
                        )
                    )
                    .values(
                        state="claimed",
                        claim_token=token,
                        claimed_at=claimed_at,
                        updated_at=claimed_at,
                    )
                ),
            )
        return token if result.rowcount else None

    async def recover_claimed(self, now: datetime | None = None) -> int:
        """只接管租约已失效的 claimed 作业，不夺走其他实例的有效认领。"""
        cutoff = stale_cutoff(now or utcnow())
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.state == "claimed")
                    .where(
                        or_(
                            job_t.c.claimed_at.is_(None),
                            job_t.c.claimed_at <= cutoff,
                        )
                    )
                    .values(
                        state="pending",
                        claim_token=None,
                        claimed_at=None,
                        updated_at=utcnow(),
                    )
                ),
            )
        return int(result.rowcount or 0)

    async def renew(
        self, job_id: str, token: str, *, now: datetime | None = None
    ) -> bool:
        """续租；令牌不匹配或租约已过期都视为失租。"""
        at = now or utcnow()
        cutoff = stale_cutoff(at)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.id == job_id)
                    .where(job_t.c.state == "claimed")
                    .where(job_t.c.claim_token == token)
                    .where(job_t.c.claimed_at > cutoff)
                    .values(claimed_at=at, updated_at=at)
                ),
            )
        return bool(result.rowcount)

    async def owned(
        self,
        job_id: str,
        token: str,
        *,
        now: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> bool:
        cutoff = stale_cutoff(now or utcnow())

        async def check(s: AsyncSession) -> bool:
            row = (
                await s.execute(
                    select(job_t.c.id)
                    .where(job_t.c.id == job_id)
                    .where(job_t.c.state == "claimed")
                    .where(job_t.c.claim_token == token)
                    .where(job_t.c.claimed_at > cutoff)
                    .limit(1)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            return row is not None

        if session is not None:
            return await check(session)
        async with self._db.session() as s:
            return await check(s)

    async def finish(
        self, job_id: str, state: str = "done", *, token: str | None = None
    ) -> bool:
        cutoff = stale_cutoff(utcnow())
        async with self._db.session() as s:
            stmt = update(job_t).where(job_t.c.id == job_id)
            if token is not None:
                stmt = (
                    stmt.where(job_t.c.state == "claimed")
                    .where(job_t.c.claim_token == token)
                    .where(job_t.c.claimed_at > cutoff)
                )
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    stmt.values(
                        state=state,
                        claim_token=None,
                        claimed_at=None,
                        updated_at=datetime.now(UTC),
                    )
                ),
            )
        removed = bool(result.rowcount)
        if removed and state != "pending":
            self._db.notify_job(job_id)
        return removed
