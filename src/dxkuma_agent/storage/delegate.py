"""委托任务落库。"""

from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, and_, case, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    check_forget_version,
    lock_forget_version,
    read_forget_version,
)
from dxkuma_agent.storage.tables import delegate_task as t
from dxkuma_agent.storage.tables import pending_cost as pc_t
from dxkuma_agent.storage.tables import pending_cost_clause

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
            current = await lock_forget_version(self._db, s, chat_id)
            check_forget_version(current, forget_version)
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
                    .where(t.c.cancel_requested.is_(False))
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
        cost_key: str = "base",
        cost_incurred_at: datetime | None = None,
        now: datetime | None = None,
        session: AsyncSession | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        chat_id: str | None = None,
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

        async def apply(s: AsyncSession) -> bool:
            await self._db.guard_write(s, guard)
            result_row = cast("CursorResult[Any]", await s.execute(values))
            changed = bool(result_row.rowcount)
            if cost_tokens is not None:
                pending_chat = (
                    (
                        await s.execute(select(t.c.chat_id).where(t.c.id == task_id))
                    ).scalar_one_or_none()
                    if changed
                    else None
                )
                resolved_chat = pending_chat or chat_id
                if resolved_chat is not None:
                    await self._replace_pending_entry(
                        s,
                        task_id=task_id,
                        charge_key=cost_key,
                        chat_id=str(resolved_chat),
                        tokens=max(0, cost_tokens),
                        cache_read=max(0, cost_cache_read or 0),
                        cache_creation=max(0, cost_cache_creation or 0),
                        incurred_at=cost_incurred_at or at,
                    )
            return changed

        if session is not None:
            return await apply(session)
        async with self._db.transaction() as s:
            return await apply(s)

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
        query = select(t).where(pending_cost_clause(t))
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        query = query.order_by(t.c.created_at)
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        return [dict(row) for row in rows]

    async def lock_pending_entry(
        self,
        task_id: str,
        charge_key: str,
        *,
        session: AsyncSession,
    ) -> dict[str, Any] | None:
        row = (
            (
                await session.execute(
                    select(pc_t)
                    .where(pc_t.c.task_id == task_id)
                    .where(pc_t.c.charge_key == charge_key)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        return dict(row) if row else None

    async def clear_pending_columns(
        self, task_id: str, *, session: AsyncSession
    ) -> None:
        await session.execute(
            update(t)
            .where(t.c.id == task_id)
            .values(
                cost_tokens=None,
                cost_cache_read=None,
                cost_cache_creation=None,
                updated_at=datetime.now(UTC),
            )
        )

    async def _replace_pending_entry(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        chat_id: str,
        tokens: int,
        cache_read: int,
        cache_creation: int,
        incurred_at: datetime | None = None,
    ) -> None:
        now = datetime.now(UTC)
        incurred = incurred_at or now
        insert_cls = sqlite_insert if self._db.dialect == "sqlite" else pg_insert
        values = {
            "task_id": task_id,
            "charge_key": charge_key,
            "chat_id": chat_id,
            "tokens": tokens,
            "cache_read": cache_read,
            "cache_creation": cache_creation,
            "incurred_at": incurred,
            "created_at": now,
            "updated_at": now,
        }
        stmt = insert_cls(pc_t).values(**values)
        stmt = stmt.on_conflict_do_update(
            index_elements=[pc_t.c.task_id, pc_t.c.charge_key],
            set_={
                "chat_id": values["chat_id"],
                "tokens": values["tokens"],
                "cache_read": values["cache_read"],
                "cache_creation": values["cache_creation"],
                "incurred_at": incurred,
                "updated_at": now,
            },
        )
        await session.execute(stmt)

    async def pending_cost_entries(
        self,
        *,
        chat_id: str | None = None,
        task_id: str | None = None,
        session: AsyncSession | None = None,
    ) -> list[dict[str, Any]]:
        query = select(pc_t)
        if chat_id is not None:
            query = query.where(pc_t.c.chat_id == chat_id)
        if task_id is not None:
            query = query.where(pc_t.c.task_id == task_id)
        query = query.order_by(pc_t.c.created_at, pc_t.c.task_id, pc_t.c.charge_key)

        async def load(s: AsyncSession) -> list[dict[str, Any]]:
            rows = (await s.execute(query)).mappings().all()
            return [dict(row) for row in rows]

        if session is not None:
            return await load(session)
        async with self._db.session() as s:
            return await load(s)

    async def pending_cost_chats(self) -> list[str]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(pc_t.c.chat_id).distinct().order_by(pc_t.c.chat_id)
                    )
                )
                .scalars()
                .all()
            )
        return [str(row) for row in rows]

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

        async def apply(s: AsyncSession) -> bool:
            result = cast("CursorResult[Any]", await s.execute(stmt))
            deleted = cast(
                "CursorResult[Any]",
                await s.execute(pc_t.delete().where(pc_t.c.task_id == task_id)),
            )
            return bool(result.rowcount or deleted.rowcount)

        if session is not None:
            return await apply(session)
        async with self._db.transaction() as s:
            return await apply(s)

    async def clear_pending_charge(
        self, task_id: str, charge_key: str, *, session: AsyncSession
    ) -> int:
        """删除一条已结算台账；返回该任务剩余待记账条数。"""
        await session.execute(
            pc_t.delete()
            .where(pc_t.c.task_id == task_id)
            .where(pc_t.c.charge_key == charge_key)
        )
        remaining = (
            await session.execute(
                select(func.count()).select_from(pc_t).where(pc_t.c.task_id == task_id)
            )
        ).scalar_one()
        if not remaining:
            await session.execute(
                update(t)
                .where(t.c.id == task_id)
                .values(
                    cost_tokens=None,
                    cost_cache_read=None,
                    cost_cache_creation=None,
                    updated_at=datetime.now(UTC),
                )
            )
        return int(remaining)

    async def add_pending_cost(
        self,
        task_id: str,
        *,
        tokens: int,
        cache_read: int = 0,
        cache_creation: int = 0,
        chat_id: str | None = None,
        cost_key: str = "late",
        incurred_at: datetime | None = None,
    ) -> bool:
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return False
        tokens = max(0, tokens)
        cache_read = max(0, cache_read)
        cache_creation = max(0, cache_creation)
        requested = (tokens, cache_read, cache_creation)
        async with self._db.transaction() as s:
            row = (
                (
                    await s.execute(
                        select(t.c.chat_id).where(t.c.id == task_id).with_for_update()
                    )
                )
                .mappings()
                .first()
            )
            delegate_chat = str(row["chat_id"]) if row is not None else None
            existing = await self.lock_pending_entry(task_id, cost_key, session=s)
            base = existing or {}
            existing_values = (
                int(base.get("tokens") or 0),
                int(base.get("cache_read") or 0),
                int(base.get("cache_creation") or 0),
            )
            resolved_chat = (
                delegate_chat
                if delegate_chat is not None
                else chat_id
                if chat_id is not None
                else str(base["chat_id"])
                if existing is not None
                else None
            )
            if resolved_chat is None:
                return False
            if existing is not None and existing_values == requested:
                # 同任务同键同载荷视为事件重放：不再累加委托镜像或台账。
                return True
            if row is not None:
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .values(
                        cost_tokens=func.coalesce(t.c.cost_tokens, 0) + tokens,
                        cost_cache_read=func.coalesce(t.c.cost_cache_read, 0)
                        + cache_read,
                        cost_cache_creation=func.coalesce(t.c.cost_cache_creation, 0)
                        + cache_creation,
                        updated_at=datetime.now(UTC),
                    )
                )
            await self._replace_pending_entry(
                s,
                task_id=task_id,
                charge_key=cost_key,
                chat_id=resolved_chat,
                tokens=existing_values[0] + tokens,
                cache_read=existing_values[1] + cache_read,
                cache_creation=existing_values[2] + cache_creation,
                incurred_at=(
                    existing.get("incurred_at")
                    if existing is not None and existing.get("incurred_at") is not None
                    else incurred_at
                ),
            )
            return True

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
