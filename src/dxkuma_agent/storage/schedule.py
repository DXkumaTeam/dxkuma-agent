"""延迟作业：linger 窗口等可撤销的轻量调度。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, select, update

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import scheduled_job as job_t


class SqlSchedule:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def schedule_linger(
        self, chat_id: str, *, fire_at: datetime, payload: dict, kind: str = "linger"
    ) -> str:
        """同 chat 只保留一条待触发 linger，新消息会先撤销旧的。"""
        job_id = uuid.uuid4().hex
        async with self._db.session() as s:
            await s.execute(
                update(job_t)
                .where(job_t.c.chat_id == chat_id)
                .where(job_t.c.kind == kind)
                .where(job_t.c.state == "pending")
                .values(state="cancelled", updated_at=datetime.now(UTC))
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
        return job_id

    async def cancel(self, chat_id: str, *, kind: str = "linger") -> int:
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.chat_id == chat_id)
                    .where(job_t.c.kind == kind)
                    .where(job_t.c.state == "pending")
                    .values(state="cancelled", updated_at=datetime.now(UTC))
                ),
            )
        return int(result.rowcount or 0)

    async def due(self, now: datetime, *, kind: str = "linger") -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(job_t)
                        .where(job_t.c.kind == kind)
                        .where(job_t.c.state.in_(("pending", "claimed")))
                        .where(job_t.c.fire_at <= now)
                        .order_by(job_t.c.fire_at)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def claim(self, job_id: str) -> bool:
        """执行副作用前认领作业；已认领的崩溃遗留作业允许重新认领。"""
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(job_t)
                    .where(job_t.c.id == job_id)
                    .where(job_t.c.state.in_(("pending", "claimed")))
                    .values(state="claimed", updated_at=datetime.now(UTC))
                ),
            )
        return bool(result.rowcount)

    async def finish(self, job_id: str, state: str = "done") -> None:
        async with self._db.session() as s:
            await s.execute(
                update(job_t)
                .where(job_t.c.id == job_id)
                .values(state=state, updated_at=datetime.now(UTC))
            )
