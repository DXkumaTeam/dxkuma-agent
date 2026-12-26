"""ingest_job 表：崩溃恢复注记。"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import ingest_job

MAX_INGEST_ATTEMPTS = 5
INGEST_RETRY_BASE_SECONDS = 30.0
INGEST_RETRY_MAX_SECONDS = 300.0


class SqlIngestJobs:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def enqueue(
        self,
        round_id: str,
        chat_id: str,
        error: str,
        *,
        session: AsyncSession | None = None,
    ) -> str:
        job_id = uuid.uuid4().hex
        stmt = ingest_job.insert().values(
            id=job_id,
            round_id=round_id,
            chat_id=chat_id,
            last_error=error,
        )
        if session is not None:
            await session.execute(stmt)
            return job_id
        async with self._db.session() as s:
            await s.execute(stmt)
        return job_id

    async def pending(
        self,
        limit: int = 100,
        *,
        now: datetime | None = None,
        exclude: Collection[str] = (),
    ) -> list[dict]:
        at = now or datetime.now(UTC)
        stmt = (
            select(ingest_job)
            .where(ingest_job.c.state == "pending")
            .where(
                or_(
                    ingest_job.c.next_attempt_at.is_(None),
                    ingest_job.c.next_attempt_at <= at,
                )
            )
            .order_by(ingest_job.c.created_at, ingest_job.c.id)
            .limit(limit)
        )
        if exclude:
            stmt = stmt.where(ingest_job.c.id.not_in(list(exclude)))
        async with self._db.session() as s:
            rows = (await s.execute(stmt)).mappings().all()
        return [dict(row) for row in rows]

    async def mark_ingested(self, job_id: str, *, error: str | None = None) -> None:
        now = datetime.now(UTC)
        async with self._db.session() as s:
            await s.execute(
                update(ingest_job)
                .where(ingest_job.c.id == job_id)
                .where(ingest_job.c.state == "pending")
                .values(
                    state="ingested",
                    attempts=ingest_job.c.attempts + 1,
                    last_error=error if error is not None else ingest_job.c.last_error,
                    next_attempt_at=None,
                    updated_at=now,
                )
            )

    async def mark_failed(self, job_id: str, error: str) -> None:
        now = datetime.now(UTC)
        async with self._db.transaction() as s:
            current = (
                await s.execute(
                    select(ingest_job.c.attempts, ingest_job.c.state).where(
                        ingest_job.c.id == job_id
                    )
                )
            ).first()
            if current is None or current[1] not in ("pending", "ingested"):
                return
            attempts = int(current[0] or 0) + 1
            if attempts >= MAX_INGEST_ATTEMPTS:
                values: dict = {
                    "state": "failed",
                    "attempts": attempts,
                    "last_error": error,
                    "next_attempt_at": None,
                    "updated_at": now,
                }
            else:
                # 首次失败保持立即可重试（兼容立即补偿）；连续失败按指数退避。
                delay = (
                    0.0
                    if attempts <= 2
                    else min(
                        INGEST_RETRY_MAX_SECONDS,
                        INGEST_RETRY_BASE_SECONDS * (2 ** (attempts - 2)),
                    )
                )
                values = {
                    "state": "pending",
                    "attempts": attempts,
                    "last_error": error,
                    "next_attempt_at": (
                        now + timedelta(seconds=delay) if delay > 0 else None
                    ),
                    "updated_at": now,
                }
            changed = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(ingest_job)
                    .where(ingest_job.c.id == job_id)
                    .where(ingest_job.c.state == "pending")
                    .where(ingest_job.c.attempts == int(current[0] or 0))
                    .values(**values)
                ),
            )
            if not changed.rowcount:
                return

    async def take_note(self, chat_id: str) -> str | None:
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(ingest_job.c.id)
                    .where(ingest_job.c.chat_id == chat_id)
                    .where(ingest_job.c.state.in_(("pending", "ingested", "failed")))
                    .where(ingest_job.c.noted.is_(False))
                    .order_by(ingest_job.c.created_at, ingest_job.c.id)
                    .limit(1)
                )
            ).first()
            if row is None:
                return None
            await s.execute(
                update(ingest_job).where(ingest_job.c.id == row[0]).values(noted=True)
            )
        return "上回合异常中断，部分记忆可能缺失"
