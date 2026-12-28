"""Callback：任务完成后的一次性再入。"""

from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, and_, case, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.claims import stale_cutoff, utcnow
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    check_forget_version,
    lock_forget_version,
)
from dxkuma_agent.storage.retention_cleanup import round_origin_visible
from dxkuma_agent.storage.tables import callback as cb_t
from dxkuma_agent.storage.tables import callback_capacity as cap_t

Guard = Callable[[AsyncSession], Awaitable[None]]

_TASK_COMPLETION = "task_completion"
_REMINDER = "reminder"
_SOURCE_PRIORITY = {_REMINDER: 1, _TASK_COMPLETION: 2}


def _source_priority(source: str) -> int:
    return _SOURCE_PRIORITY.get(source, 1)


class SqlCallbacks:
    def __init__(self, db: Database) -> None:
        self._db = db

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession]:
        async with self._db.transaction() as session:
            yield session

    async def add(
        self,
        chat_id: str,
        *,
        content: str,
        source: str = _TASK_COMPLETION,
        fire_at: datetime | None = None,
        meta: dict[str, Any] | None = None,
        session: AsyncSession | None = None,
        guard: Guard | None = None,
        forget_version: int | None = None,
        origin_round_id: str | None = None,
    ) -> str:
        callback_id = uuid.uuid4().hex
        payload: dict[str, Any] = {"content": content}
        if meta:
            payload.update(meta)
        stmt = cb_t.insert().values(
            id=callback_id,
            chat_id=chat_id,
            origin_round_id=origin_round_id,
            kind=source,
            payload=payload,
            fire_at=fire_at or datetime.now(UTC),
            created_at=utcnow(),
        )
        if session is not None:
            if forget_version is not None:
                check_forget_version(
                    await lock_forget_version(self._db, session, chat_id),
                    forget_version,
                )
            await self._db.guard_write(session, guard)
            await session.execute(stmt)
            return callback_id
        async with self._db.transaction() as s:
            if forget_version is not None:
                check_forget_version(
                    await lock_forget_version(self._db, s, chat_id),
                    forget_version,
                )
            await self._db.guard_write(s, guard)
            await s.execute(stmt)
        return callback_id

    @staticmethod
    async def _origin_visible_in(
        session: AsyncSession, origin_round_id: str | None
    ) -> bool:
        if origin_round_id is None:
            return True
        from dxkuma_agent.storage.tables import round_ephemeral_decision as decision_t

        decision = (
            await session.execute(
                select(decision_t.c.decision).where(
                    decision_t.c.round_id == origin_round_id
                )
            )
        ).scalar_one_or_none()
        return decision is None or decision == "kept"

    async def add_capped(
        self,
        chat_id: str,
        *,
        content: str,
        max_pending: int,
        source: str = _TASK_COMPLETION,
        fire_at: datetime | None = None,
        meta: dict[str, Any] | None = None,
        session: AsyncSession | None = None,
        guard: Guard | None = None,
        forget_version: int | None = None,
        origin_round_id: str | None = None,
    ) -> str | None:
        """按来源优先级与会话待发上限腾位并登记；无法腾位时返回 None。"""

        async def run(s: AsyncSession) -> str | None:
            current = await lock_forget_version(self._db, s, chat_id)
            check_forget_version(current, forget_version)
            now = datetime.now(UTC)
            insert_cls = (
                sqlite_insert if s.get_bind().dialect.name == "sqlite" else pg_insert
            )
            await s.execute(
                insert_cls(cap_t)
                .values(chat_id=chat_id, max_pending=max_pending, updated_at=now)
                .on_conflict_do_update(
                    index_elements=[cap_t.c.chat_id],
                    set_={"max_pending": max_pending, "updated_at": now},
                )
            )
            if max_pending > 0 and await self._origin_visible_in(s, origin_round_id):
                admitted = await self.trim(
                    chat_id,
                    keep=max_pending - 1,
                    incoming_source=source,
                    session=s,
                    guard=guard,
                )
                if admitted is False:
                    return None
            return await self.add(
                chat_id,
                content=content,
                source=source,
                fire_at=fire_at,
                meta=meta,
                session=s,
                guard=guard,
                origin_round_id=origin_round_id,
            )

        if session is not None:
            return await run(session)
        async with self._db.transaction() as s:
            return await run(s)

    async def trim(
        self,
        chat_id: str,
        *,
        keep: int,
        incoming_source: str | None = None,
        session: AsyncSession | None = None,
        guard: Guard | None = None,
        forget_version: int | None = None,
    ) -> bool:
        """按保留数裁剪待发；有 incoming_source 时按来源优先级腾位或拒绝。

        incoming_source 为空时只保留本会话最新的 keep 条待发（keep<=0 清空）。
        指定 incoming_source 时，把待发压到至多 keep 条以容纳新登记：优先取消
        不高于该来源优先级中优先级最低、同优先级最早的记录；若可取消记录不足
        则不改动并返回 False。
        """

        async def run(s: AsyncSession) -> bool:
            if incoming_source is None:
                if keep <= 0:
                    await s.execute(
                        update(cb_t)
                        .where(cb_t.c.chat_id == chat_id)
                        .where(cb_t.c.state == "pending")
                        .where(round_origin_visible(cb_t.c.origin_round_id))
                        .values(state="cancelled")
                    )
                    return True
                kept = (
                    select(cb_t.c.id)
                    .where(cb_t.c.chat_id == chat_id)
                    .where(cb_t.c.state == "pending")
                    .where(round_origin_visible(cb_t.c.origin_round_id))
                    .order_by(cb_t.c.created_at.desc())
                    .limit(keep)
                )
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.chat_id == chat_id)
                    .where(cb_t.c.state == "pending")
                    .where(round_origin_visible(cb_t.c.origin_round_id))
                    .where(cb_t.c.id.not_in(kept))
                    .values(state="cancelled")
                )
                return True
            rows = (
                (
                    await s.execute(
                        select(cb_t.c.id, cb_t.c.kind)
                        .where(cb_t.c.chat_id == chat_id)
                        .where(cb_t.c.state == "pending")
                        .where(round_origin_visible(cb_t.c.origin_round_id))
                        .order_by(cb_t.c.created_at.asc(), cb_t.c.id.asc())
                    )
                )
                .mappings()
                .all()
            )
            needed = len(rows) - max(0, keep)
            if needed <= 0:
                return True
            priority = _source_priority(incoming_source)
            evictable = sorted(
                (row for row in rows if _source_priority(row["kind"]) <= priority),
                key=lambda row: _source_priority(row["kind"]),
            )
            if len(evictable) < needed:
                return False
            await s.execute(
                update(cb_t)
                .where(cb_t.c.id.in_([row["id"] for row in evictable[:needed]]))
                .where(cb_t.c.state == "pending")
                .values(state="cancelled")
            )
            return True

        async def locked(s: AsyncSession) -> bool:
            # 以会话遗忘版本行作为按 chat 的稳定操作锁，使裁剪和登记与并发的
            # 另一登记事务串行，最终待发数量不能越过配置上限。
            current = await lock_forget_version(self._db, s, chat_id)
            check_forget_version(current, forget_version)
            await self._db.guard_write(s, guard)
            return await run(s)

        if session is not None:
            return await locked(session)
        async with self._db.transaction() as s:
            return await locked(s)

    async def cancel(
        self,
        callback_id: str,
        *,
        chat_id: str | None = None,
        guard: Guard | None = None,
        forget_version: int | None = None,
    ) -> bool:
        async with self._db.transaction() as s:
            if forget_version is not None:
                target_chat = chat_id
                if target_chat is None:
                    target_chat = (
                        await s.execute(
                            select(cb_t.c.chat_id).where(cb_t.c.id == callback_id)
                        )
                    ).scalar_one_or_none()
                if target_chat is None:
                    return False
                check_forget_version(
                    await lock_forget_version(self._db, s, target_chat),
                    forget_version,
                )
            await self._db.guard_write(s, guard)
            stmt = (
                update(cb_t)
                .where(cb_t.c.id == callback_id)
                .where(cb_t.c.state.in_(("pending", "claimed")))
                .values(state="cancelled", claim_token=None, claimed_at=None)
            )
            if chat_id is not None:
                stmt = stmt.where(cb_t.c.chat_id == chat_id)
            result = cast("CursorResult[Any]", await s.execute(stmt))
        removed = bool(result.rowcount)
        if removed:
            self._db.notify_job(callback_id)
        return removed

    async def state(self, callback_id: str) -> str | None:
        async with self._db.session() as s:
            return await self.state_in(s, callback_id)

    async def state_in(self, session: AsyncSession, callback_id: str) -> str | None:
        return (
            await session.execute(select(cb_t.c.state).where(cb_t.c.id == callback_id))
        ).scalar_one_or_none()

    async def due(self, now: datetime) -> list[RowMapping]:
        cutoff = stale_cutoff(now)
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(cb_t)
                        .where(
                            or_(
                                cb_t.c.state == "pending",
                                and_(
                                    cb_t.c.state == "claimed",
                                    or_(
                                        cb_t.c.claimed_at.is_(None),
                                        cb_t.c.claimed_at <= cutoff,
                                    ),
                                ),
                            )
                        )
                        .where((cb_t.c.fire_at.is_(None)) | (cb_t.c.fire_at <= now))
                        .where(round_origin_visible(cb_t.c.origin_round_id))
                        .order_by(cb_t.c.created_at)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def claim(
        self, callback_id: str, *, now: datetime | None = None
    ) -> str | None:
        """原子认领并返回所有者令牌；租约过期的 claimed 才允许被重新认领。"""
        claimed_at = now or utcnow()
        cutoff = stale_cutoff(claimed_at)
        token = uuid.uuid4().hex
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .where(or_(cb_t.c.fire_at.is_(None), cb_t.c.fire_at <= claimed_at))
                    .where(round_origin_visible(cb_t.c.origin_round_id))
                    .where(
                        or_(
                            cb_t.c.state == "pending",
                            and_(
                                cb_t.c.state == "claimed",
                                or_(
                                    cb_t.c.claimed_at.is_(None),
                                    cb_t.c.claimed_at <= cutoff,
                                ),
                            ),
                        )
                    )
                    .values(state="claimed", claim_token=token, claimed_at=claimed_at)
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
                    update(cb_t)
                    .where(cb_t.c.state == "claimed")
                    .where(
                        or_(
                            cb_t.c.claimed_at.is_(None),
                            cb_t.c.claimed_at <= cutoff,
                        )
                    )
                    .values(state="pending", claim_token=None, claimed_at=None)
                ),
            )
        return int(result.rowcount or 0)

    async def renew(
        self, callback_id: str, token: str, *, now: datetime | None = None
    ) -> bool:
        """续租；令牌不匹配或租约已过期都视为失租。"""
        at = now or utcnow()
        cutoff = stale_cutoff(at)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                    .values(claimed_at=at)
                ),
            )
        return bool(result.rowcount)

    async def owned(
        self,
        callback_id: str,
        token: str,
        *,
        now: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> bool:
        cutoff = stale_cutoff(now or utcnow())

        async def check(s: AsyncSession) -> bool:
            row = (
                await s.execute(
                    select(cb_t.c.id)
                    .where(cb_t.c.id == callback_id)
                    .where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                    .limit(1)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            return row is not None

        if session is not None:
            return await check(session)
        async with self._db.session() as s:
            return await check(s)

    async def done(self, callback_id: str, *, token: str | None = None) -> bool:
        cutoff = stale_cutoff(utcnow())
        async with self._db.session() as s:
            stmt = update(cb_t).where(cb_t.c.id == callback_id)
            if token is not None:
                stmt = (
                    stmt.where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                )
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    stmt.values(state="delivered", claim_token=None, claimed_at=None)
                ),
            )
        removed = bool(result.rowcount)
        if removed:
            self._db.notify_job(callback_id)
        return removed

    async def defer(self, callback_id: str, *, token: str) -> bool:
        """暂时无法投递：不记失败次数，释放所有权回到 pending。"""
        cutoff = stale_cutoff(utcnow())
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                    .values(state="pending", claim_token=None, claimed_at=None)
                ),
            )
        return bool(result.rowcount)

    async def retry(
        self,
        callback_id: str,
        *,
        token: str | None = None,
        max_attempts: int = 3,
        backoff_seconds: float = 60.0,
        now: datetime | None = None,
    ) -> int:
        """记一次失败；未到上限则退避重排，到上限置 dead。返回累计次数。"""
        fired = now or utcnow()
        cutoff = stale_cutoff(fired)
        async with self._db.session() as s:
            query = select(cb_t.c.attempts).where(cb_t.c.id == callback_id)
            if token is not None:
                query = (
                    query.where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                )
            current = (await s.execute(query)).scalar_one_or_none()
            if current is None:
                return 0
            attempts = int(current) + 1
            stmt = update(cb_t).where(cb_t.c.id == callback_id)
            if token is not None:
                stmt = (
                    stmt.where(cb_t.c.state == "claimed")
                    .where(cb_t.c.claim_token == token)
                    .where(cb_t.c.claimed_at > cutoff)
                )
            if max_attempts > 0 and attempts >= max_attempts:
                stmt = stmt.values(
                    state="dead",
                    attempts=attempts,
                    claim_token=None,
                    claimed_at=None,
                )
            else:
                stmt = stmt.values(
                    state="pending",
                    attempts=attempts,
                    claim_token=None,
                    claimed_at=None,
                    fire_at=fired + timedelta(seconds=backoff_seconds * attempts),
                )
            result = cast("CursorResult[Any]", await s.execute(stmt))
            if not result.rowcount:
                return 0
        dead = max_attempts > 0 and attempts >= max_attempts
        if dead:
            self._db.notify_job(callback_id)
        return attempts


async def reapply_callback_capacity(
    db: Database,
    session: AsyncSession,
    chat_id: str,
    *,
    max_pending: int | None = None,
) -> None:
    """来源回合公开为 kept 后，把此前隐藏的待发记录重新压回会话上限。

    容量只认真实配置：per-chat 持久行优先；缺行时必须由调用方显式传入
    当前配置并在会话锁内物化为持久行，绝不按可见数量猜。既无行也未给
    显式配置时保守不动，避免误取消。
    """
    await lock_forget_version(db, session, chat_id)
    cap = (
        await session.execute(
            select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat_id)
        )
    ).scalar_one_or_none()
    if cap is None:
        if max_pending is None:
            return
        now = datetime.now(UTC)
        insert_cls = (
            sqlite_insert if session.get_bind().dialect.name == "sqlite" else pg_insert
        )
        await session.execute(
            insert_cls(cap_t)
            .values(chat_id=chat_id, max_pending=int(max_pending), updated_at=now)
            .on_conflict_do_nothing(index_elements=[cap_t.c.chat_id])
        )
        cap = (
            await session.execute(
                select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat_id)
            )
        ).scalar_one_or_none()
        if cap is None:
            return
    if int(cap) <= 0:
        return
    priority = case((cb_t.c.kind == _TASK_COMPLETION, 2), else_=1)
    kept = (
        select(cb_t.c.id)
        .where(cb_t.c.chat_id == chat_id)
        .where(cb_t.c.state == "pending")
        .where(round_origin_visible(cb_t.c.origin_round_id))
        .order_by(priority.desc(), cb_t.c.created_at.desc(), cb_t.c.id.desc())
        .limit(int(cap))
    )
    await session.execute(
        update(cb_t)
        .where(cb_t.c.chat_id == chat_id)
        .where(cb_t.c.state == "pending")
        .where(round_origin_visible(cb_t.c.origin_round_id))
        .where(cb_t.c.id.not_in(kept))
        .values(state="cancelled")
    )
