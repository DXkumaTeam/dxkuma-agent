"""委托任务落库。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import CursorResult, and_, or_, select, update

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import delegate_task as t

DELEGATE_LEASE_SECONDS = 120.0


class SqlDelegate:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def create(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        owner_id: str | None = None,
        lease_until: datetime | None = None,
    ) -> str:
        task_id = uuid.uuid4().hex
        async with self._db.session() as s:
            await s.execute(
                t.insert().values(
                    id=task_id,
                    chat_id=chat_id,
                    prompt=prompt,
                    preemptible=preemptible,
                    owner_id=owner_id,
                    lease_until=lease_until,
                )
            )
        return task_id

    async def renew(
        self, task_id: str, owner_id: str, *, lease_until: datetime
    ) -> bool:
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .where(t.c.state == "running")
                    .where(t.c.owner_id == owner_id)
                    .values(lease_until=lease_until, updated_at=datetime.now(UTC))
                ),
            )
        return bool(result.rowcount)

    async def stale_running(self, now: datetime) -> list[dict]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(t)
                        .where(t.c.state == "running")
                        .where(
                            or_(
                                t.c.lease_until.is_(None),
                                and_(
                                    t.c.lease_until.is_not(None), t.c.lease_until <= now
                                ),
                            )
                        )
                    )
                )
                .mappings()
                .all()
            )
        return [dict(row) for row in rows]

    async def finish(self, task_id: str, *, state: str, result: str | None) -> None:
        async with self._db.session() as s:
            await s.execute(
                t.update()
                .where(t.c.id == task_id)
                .values(state=state, result=result, updated_at=datetime.now(UTC))
            )

    async def by_id(self, task_id: str) -> dict | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(t).where(t.c.id == task_id))).mappings().first()
            )
        return dict(row) if row else None

    async def latest_running(self, chat_id: str) -> dict | None:
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(t)
                        .where(t.c.chat_id == chat_id)
                        .where(t.c.state == "running")
                        .order_by(t.c.created_at.desc())
                    )
                )
                .mappings()
                .first()
            )
        return dict(row) if row else None

    async def running(self) -> list[dict]:
        async with self._db.session() as s:
            rows = (
                (await s.execute(select(t).where(t.c.state == "running")))
                .mappings()
                .all()
            )
        return [dict(row) for row in rows]
