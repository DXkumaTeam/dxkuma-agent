"""Callback：任务完成后的一次性再入。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, select, update

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import callback as cb_t


class SqlCallbacks:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def add(
        self,
        chat_id: str,
        *,
        content: str,
        source: str = "task_completion",
        fire_at: datetime | None = None,
    ) -> str:
        callback_id = uuid.uuid4().hex
        async with self._db.session() as s:
            await s.execute(
                cb_t.insert().values(
                    id=callback_id,
                    chat_id=chat_id,
                    kind=source,
                    payload={"content": content},
                    fire_at=fire_at or datetime.now(UTC),
                )
            )
        return callback_id

    async def trim(self, chat_id: str, *, keep: int) -> None:
        """只保留本会话最新的 keep 条待发，其余置 cancelled。"""
        if keep <= 0:
            return
        kept = (
            select(cb_t.c.id)
            .where(cb_t.c.chat_id == chat_id)
            .where(cb_t.c.state == "pending")
            .order_by(cb_t.c.created_at.desc())
            .limit(keep)
        )
        async with self._db.session() as s:
            await s.execute(
                update(cb_t)
                .where(cb_t.c.chat_id == chat_id)
                .where(cb_t.c.state == "pending")
                .where(cb_t.c.id.not_in(kept))
                .values(state="cancelled")
            )

    async def cancel(self, callback_id: str, *, chat_id: str | None = None) -> bool:
        async with self._db.session() as s:
            stmt = (
                update(cb_t)
                .where(cb_t.c.id == callback_id)
                .where(cb_t.c.state == "pending")
                .values(state="cancelled")
            )
            if chat_id is not None:
                stmt = stmt.where(cb_t.c.chat_id == chat_id)
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def due(self, now: datetime) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(cb_t)
                        .where(cb_t.c.state.in_(("pending", "claimed")))
                        .where((cb_t.c.fire_at.is_(None)) | (cb_t.c.fire_at <= now))
                        .order_by(cb_t.c.created_at)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def claim(self, callback_id: str) -> bool:
        """执行副作用前认领作业；已认领的崩溃遗留作业允许重新认领。"""
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .where(cb_t.c.state.in_(("pending", "claimed")))
                    .values(state="claimed")
                ),
            )
        return bool(result.rowcount)

    async def done(self, callback_id: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                update(cb_t).where(cb_t.c.id == callback_id).values(state="delivered")
            )

    async def retry(
        self,
        callback_id: str,
        *,
        max_attempts: int = 3,
        backoff_seconds: float = 60.0,
    ) -> int:
        """记一次失败；未到上限则退避重排，到上限置 dead。返回累计次数。"""
        now = datetime.now(UTC)
        async with self._db.session() as s:
            current = (
                await s.execute(select(cb_t.c.attempts).where(cb_t.c.id == callback_id))
            ).scalar_one_or_none()
            if current is None:
                return 0
            attempts = int(current) + 1
            if max_attempts > 0 and attempts >= max_attempts:
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .values(state="dead", attempts=attempts)
                )
            else:
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .values(
                        state="pending",
                        attempts=attempts,
                        fire_at=now + timedelta(seconds=backoff_seconds * attempts),
                    )
                )
        return attempts
