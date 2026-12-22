"""委托任务落库。"""

from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, and_, case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version, read_forget_version
from dxkuma_agent.storage.tables import delegate_task as t

DELEGATE_LEASE_SECONDS = 120.0

# 同进程内仍存活的委托执行；确认停止并注销之前都占用该行。
_active_delegates: dict[str, str | None] = {}


def register_delegate_execution(task_id: str, owner_id: str | None) -> None:
    _active_delegates[task_id] = owner_id


def unregister_delegate_execution(task_id: str) -> None:
    _active_delegates.pop(task_id, None)


def _reclaimable(row: dict) -> bool:
    task_id = row["id"]
    owner_id = row.get("owner_id")
    if task_id in _active_delegates and _active_delegates[task_id] == owner_id:
        return False
    return True


class SqlDelegate:
    def __init__(self, db: Database) -> None:
        self._db = db

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession]:
        async with self._db.transaction() as session:
            yield session

    async def lock_chat_forget(
        self, chat_id: str, *, session: AsyncSession | None = None
    ) -> int:
        """修改委托行前先锁会话遗忘版本行，保持与 forget 一致的锁顺序。"""
        if session is not None:
            return await lock_forget_version(self._db, session, chat_id)
        async with self._db.transaction() as s:
            return await lock_forget_version(self._db, s, chat_id)

    async def forget_version(self, chat_id: str) -> int:
        return await read_forget_version(self._db, chat_id)

    async def create(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        owner_id: str | None = None,
        lease_until: datetime | None = None,
        forget_version: int | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> str:
        task_id = uuid.uuid4().hex
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            await s.execute(
                t.insert().values(
                    id=task_id,
                    chat_id=chat_id,
                    prompt=prompt,
                    forget_version=forget_version,
                    preemptible=preemptible,
                    cancel_requested=False,
                    owner_id=owner_id,
                    lease_until=lease_until,
                )
            )
        return task_id

    async def renew(
        self,
        task_id: str,
        owner_id: str,
        *,
        lease_until: datetime,
        now: datetime | None = None,
    ) -> bool:
        at = now or datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .where(t.c.state == "running")
                    .where(t.c.owner_id == owner_id)
                    .where(t.c.lease_until.is_not(None))
                    .where(t.c.lease_until > at)
                    .values(lease_until=lease_until, updated_at=at)
                ),
            )
        return bool(result.rowcount)

    async def extend_lease(
        self,
        task_id: str,
        owner_id: str,
        *,
        lease_until: datetime,
        now: datetime | None = None,
    ) -> bool:
        """只给仍持有 running 行的当前执行者续租；即使原租约已过期。"""
        at = now or datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .where(t.c.state == "running")
                    .where(t.c.owner_id == owner_id)
                    .values(lease_until=lease_until, updated_at=at)
                ),
            )
        return bool(result.rowcount)

    async def request_cancel(
        self,
        task_id: str,
        *,
        now: datetime | None = None,
        owner_id: str | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> bool:
        """向仍持有执行权的旧实例发出取消请求；状态由旧实例停止后确认。"""
        at = now or datetime.now(UTC)
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            stmt = update(t).where(t.c.id == task_id).where(t.c.state == "running")
            if owner_id is not None:
                stmt = stmt.where(t.c.owner_id == owner_id)
            grace = min(DELEGATE_LEASE_SECONDS, 5.0)
            lease_until = at + timedelta(seconds=grace)
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    stmt.values(
                        cancel_requested=True,
                        updated_at=at,
                        lease_until=case(
                            (t.c.lease_until.is_(None), lease_until),
                            (t.c.lease_until < lease_until, lease_until),
                            else_=t.c.lease_until,
                        ),
                    )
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
        return [dict(row) for row in rows if _reclaimable(dict(row))]

    async def reclaim_stale(
        self, chat_id: str | None = None, *, now: datetime | None = None
    ) -> list[dict]:
        """把租约已失效的 running 行原子收敛为 interrupted。"""
        at = now or datetime.now(UTC)
        stale = or_(
            t.c.lease_until.is_(None),
            and_(t.c.lease_until.is_not(None), t.c.lease_until <= at),
        )
        query = select(t).where(t.c.state == "running").where(stale)
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        reclaimed: list[dict] = []
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
            for raw in rows:
                row = dict(raw)
                if not _reclaimable(row):
                    continue
                result = cast(
                    "CursorResult[Any]",
                    await s.execute(
                        update(t)
                        .where(t.c.id == row["id"])
                        .where(t.c.state == "running")
                        .where(t.c.cancel_requested.is_(bool(row["cancel_requested"])))
                        .where(stale)
                        .values(
                            state="interrupted",
                            result=None,
                            cancel_requested=False,
                            updated_at=at,
                        )
                    ),
                )
                if result.rowcount:
                    reclaimed.append(row)
        return reclaimed

    async def finish(
        self,
        task_id: str,
        *,
        state: str,
        result: str | None,
        owner_id: str | None = None,
        require_lease: bool = False,
        require_stale: bool = False,
        require_no_cancel: bool = False,
        require_cancel: bool = False,
        pending_state: str | None = None,
        cost_tokens: int | None = None,
        cost_cache_read: int | None = None,
        cost_cache_creation: int | None = None,
        now: datetime | None = None,
        session: AsyncSession | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> bool:
        at = now or datetime.now(UTC)
        stmt = update(t).where(t.c.id == task_id).where(t.c.state == "running")
        if owner_id is not None:
            stmt = stmt.where(t.c.owner_id == owner_id)
        if require_lease:
            stmt = stmt.where(t.c.lease_until.is_not(None)).where(t.c.lease_until > at)
        if require_stale:
            stmt = stmt.where(
                or_(
                    t.c.lease_until.is_(None),
                    and_(t.c.lease_until.is_not(None), t.c.lease_until <= at),
                )
            )
        if require_no_cancel:
            stmt = stmt.where(t.c.cancel_requested.is_(False))
        if require_cancel:
            stmt = stmt.where(t.c.cancel_requested.is_(True))
        changes: dict[str, Any] = {
            "state": state,
            "pending_state": pending_state,
            "result": result,
            "cancel_requested": False,
            "updated_at": at,
        }
        if cost_tokens is not None:
            changes["cost_tokens"] = max(0, cost_tokens)
            changes["cost_cache_read"] = max(0, cost_cache_read or 0)
            changes["cost_cache_creation"] = max(0, cost_cache_creation or 0)
        values = stmt.values(**changes)
        if session is not None:
            await self._db.guard_write(session, guard)
            result_row = cast("CursorResult[Any]", await session.execute(values))
            return bool(result_row.rowcount)
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            result_row = cast("CursorResult[Any]", await s.execute(values))
        return bool(result_row.rowcount)

    async def pending_callbacks(self, chat_id: str | None = None) -> list[dict]:
        query = select(t).where(t.c.state == "callback_pending")
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        query = query.order_by(t.c.created_at)
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        return [dict(row) for row in rows]

    async def lock_row(
        self, task_id: str, *, session: AsyncSession
    ) -> dict[str, Any] | None:
        row = (
            (
                await session.execute(
                    select(t).where(t.c.id == task_id).with_for_update()
                )
            )
            .mappings()
            .first()
        )
        return dict(row) if row else None

    async def pending_cost_rows(
        self, chat_id: str | None = None
    ) -> list[dict[str, Any]]:
        query = select(t).where(
            or_(
                t.c.cost_tokens.is_not(None),
                t.c.cost_cache_read.is_not(None),
                t.c.cost_cache_creation.is_not(None),
            )
        )
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        query = query.order_by(t.c.created_at)
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        return [dict(row) for row in rows]

    async def clear_pending_cost(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .values(
                cost_tokens=None,
                cost_cache_read=None,
                cost_cache_creation=None,
                updated_at=datetime.now(UTC),
            )
        )
        if session is not None:
            result = cast("CursorResult[Any]", await session.execute(stmt))
            return bool(result.rowcount)
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def add_pending_cost(
        self,
        task_id: str,
        *,
        tokens: int,
        cache_read: int = 0,
        cache_creation: int = 0,
    ) -> bool:
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return False
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .values(
                cost_tokens=func.coalesce(t.c.cost_tokens, 0) + max(0, tokens),
                cost_cache_read=func.coalesce(t.c.cost_cache_read, 0)
                + max(0, cache_read),
                cost_cache_creation=func.coalesce(t.c.cost_cache_creation, 0)
                + max(0, cache_creation),
                updated_at=datetime.now(UTC),
            )
        )
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def cancel_pending_callback(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .where(t.c.state == "callback_pending")
            .values(
                state="cancelled",
                pending_state=None,
                result=None,
                cancel_requested=False,
                updated_at=datetime.now(UTC),
            )
        )
        if session is not None:
            result = cast("CursorResult[Any]", await session.execute(stmt))
            return bool(result.rowcount)
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def complete_pending_callback(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        # 历史行没有原始终态：回投成功不把未知执行结果当作 done。
        target = func.coalesce(t.c.pending_state, "uncertain")
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .where(t.c.state == "callback_pending")
            .values(
                state=target,
                pending_state=None,
                result=case((target == "failed", None), else_=t.c.result),
                cancel_requested=False,
                updated_at=datetime.now(UTC),
            )
        )
        if session is not None:
            result = cast("CursorResult[Any]", await session.execute(stmt))
            return bool(result.rowcount)
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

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
