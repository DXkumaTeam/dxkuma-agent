"""ingest_job 表：崩溃恢复注记。"""

from __future__ import annotations

import uuid

from sqlalchemy import select, update

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import ingest_job


class SqlIngestJobs:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def enqueue(self, round_id: str, chat_id: str, error: str) -> str:
        job_id = uuid.uuid4().hex
        async with self._db.session() as s:
            await s.execute(
                ingest_job.insert().values(
                    id=job_id,
                    round_id=round_id,
                    chat_id=chat_id,
                    last_error=error,
                )
            )
        return job_id

    async def pending(self, limit: int = 100) -> list[dict]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(ingest_job)
                        .where(ingest_job.c.state == "pending")
                        .order_by(ingest_job.c.created_at, ingest_job.c.id)
                        .limit(limit)
                    )
                )
                .mappings()
                .all()
            )
        return [dict(row) for row in rows]

    async def mark_ingested(self, job_id: str, *, error: str | None = None) -> None:
        async with self._db.session() as s:
            await s.execute(
                update(ingest_job)
                .where(ingest_job.c.id == job_id)
                .values(state="ingested", attempts=ingest_job.c.attempts + 1)
            )

    async def mark_failed(self, job_id: str, error: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                update(ingest_job)
                .where(ingest_job.c.id == job_id)
                .values(
                    attempts=ingest_job.c.attempts + 1,
                    last_error=error,
                )
            )

    async def take_note(self, chat_id: str) -> str | None:
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(ingest_job.c.id)
                    .where(ingest_job.c.chat_id == chat_id)
                    .where(ingest_job.c.state.in_(("pending", "ingested")))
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
