"""持久化作业完成事实，覆盖无发送记录的合法沉默。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version, read_forget_version_in
from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import job_completion as jc_t

RECOVERABLE_OUTCOMES = frozenset({"pending", "memory_failed"})
JOURNAL_KIND = "job_pending_recovery"
JOB_STARTED_KIND = "job_execution_started"
OwnerCheck = Callable[[AsyncSession], Awaitable[bool]]


@dataclass(slots=True, frozen=True)
class JobCompletion:
    job_id: str
    chat_id: str
    outcome: str
    round_id: str | None = None
    payload: dict[str, Any] | None = None
    senders: list[list[str]] | None = None
    profiles: list[dict[str, Any]] | None = None
    pending_outcome: str | None = None


class SqlJobOutcomes:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def _prepare_write(
        self,
        s: AsyncSession,
        guard: OwnerCheck | None,
        *,
        chat_id: str | None = None,
        forget_version: int | None = None,
    ) -> str:
        if self._db.dialect == "sqlite":
            if guard is not None and not await guard(s):
                return "lost"
            if await self._db.acquire_write_lock(s) and guard is not None:
                if not await guard(s):
                    return "lost"
            if forget_version is not None and chat_id is not None:
                current = await read_forget_version_in(s, chat_id)
                if current != forget_version:
                    return "stale"
            return "ok"
        if forget_version is not None and chat_id is not None:
            current = await lock_forget_version(self._db, s, chat_id)
            if current != forget_version:
                return "stale"
        if guard is not None and not await guard(s):
            return "lost"
        return "ok"

    async def _guard_write(self, s: AsyncSession, guard: OwnerCheck | None) -> bool:
        return await self._prepare_write(s, guard) == "ok"

    async def get(self, job_id: str) -> JobCompletion | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(jc_t).where(jc_t.c.job_id == job_id)))
                .mappings()
                .first()
            )
        if row is None:
            return None
        return JobCompletion(
            job_id=row["job_id"],
            chat_id=row["chat_id"],
            outcome=row["outcome"],
            round_id=row.get("round_id"),
            payload=row.get("payload"),
            senders=row.get("senders"),
            profiles=row.get("profiles"),
            pending_outcome=row.get("pending_outcome"),
        )

    async def record(
        self,
        job_id: str,
        *,
        chat_id: str,
        outcome: str,
        round_id: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        pending_outcome: str | None = None,
        session: AsyncSession | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
        terminal_check: OwnerCheck | None = None,
    ) -> bool:
        """条件写入完成事实：只允许推进同一轮次，或让终态覆盖待恢复记录。

        已存在的终态只能被同轮次、同结果的幂等写入更新，旧轮次不能覆盖新
        持有者已经落库的结果。传入 guard 时，在同一事务内先确认持有权；
        传入 forget_version 时在同一事务内锁定并核对会话遗忘版本。
        """
        if session is not None:
            return await self._record(
                session,
                job_id,
                chat_id=chat_id,
                outcome=outcome,
                round_id=round_id,
                payload=payload,
                senders=senders,
                profiles=profiles,
                pending_outcome=pending_outcome,
                guard=guard,
                forget_version=forget_version,
                terminal_check=terminal_check,
            )
        async with self._db.transaction() as s:
            return await self._record(
                s,
                job_id,
                chat_id=chat_id,
                outcome=outcome,
                round_id=round_id,
                payload=payload,
                senders=senders,
                profiles=profiles,
                pending_outcome=pending_outcome,
                guard=guard,
                forget_version=forget_version,
                terminal_check=terminal_check,
            )

    async def stage(
        self,
        job_id: str,
        *,
        chat_id: str,
        round_id: str,
        pending_outcome: str,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        guard: OwnerCheck | None = None,
    ) -> bool:
        """在主事务之前持久化待恢复来源，供跨实例恢复载荷与最终结果。"""
        async with self._db.transaction() as s:
            if not await self._guard_write(s, guard):
                return False
            existing = (
                (
                    await s.execute(
                        select(jc_t.c.outcome, jc_t.c.round_id).where(
                            jc_t.c.job_id == job_id
                        )
                    )
                )
                .mappings()
                .first()
            )
            values = {
                "chat_id": chat_id,
                "outcome": "pending",
                "round_id": round_id,
                "payload": payload,
                "senders": senders,
                "profiles": profiles,
                "pending_outcome": pending_outcome,
            }
            if existing is None:
                await s.execute(jc_t.insert().values(job_id=job_id, **values))
                return True
            old_outcome = existing["outcome"]
            if old_outcome not in RECOVERABLE_OUTCOMES:
                return False
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(jc_t)
                    .where(jc_t.c.job_id == job_id)
                    .where(jc_t.c.outcome == old_outcome)
                    .where(self._round_matches(existing["round_id"]))
                    .values(**values, updated_at=datetime.now(UTC))
                ),
            )
            return bool(result.rowcount)

    async def discard_pending(
        self,
        job_id: str,
        *,
        round_id: str,
        guard: OwnerCheck | None = None,
    ) -> bool:
        async with self._db.transaction() as s:
            if not await self._guard_write(s, guard):
                return False
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(jc_t)
                    .where(jc_t.c.job_id == job_id)
                    .where(jc_t.c.outcome == "pending")
                    .where(self._round_matches(round_id))
                ),
            )
            return bool(result.rowcount)

    async def mark_started(
        self,
        job_id: str,
        *,
        chat_id: str,
        round_id: str,
        owner_token: str | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
    ) -> bool:
        """执行器开始前的耐久标记，用于所有后续写入失败时仍证明已执行过。"""
        body = {
            "job_id": job_id,
            "round_id": round_id,
            "owner_token": owner_token,
            "forget_version": forget_version,
        }
        async with self._db.transaction() as s:
            if (
                await self._prepare_write(
                    s, guard, chat_id=chat_id, forget_version=forget_version
                )
                != "ok"
            ):
                return False
            await s.execute(
                audit_t.insert().values(
                    kind=JOB_STARTED_KIND,
                    chat_id=chat_id,
                    ts=datetime.now(UTC),
                    payload=body,
                )
            )
        return True

    async def started(self, job_id: str) -> JobCompletion | None:
        """读取执行开始标记；遗忘版本已变化时视为已清除。"""
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(audit_t.c.chat_id, audit_t.c.payload)
                        .where(audit_t.c.kind == JOB_STARTED_KIND)
                        .where(audit_t.c.payload["job_id"].as_string() == job_id)
                        .order_by(audit_t.c.id.desc())
                        .limit(1)
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            body = row["payload"] or {}
            stored_version = body.get("forget_version")
            if stored_version is not None:
                current = await read_forget_version_in(s, row["chat_id"])
                if current != stored_version:
                    return None
        return JobCompletion(
            job_id=job_id,
            chat_id=row["chat_id"],
            outcome="uncertain",
            round_id=body.get("round_id"),
        )

    async def journal_pending(
        self,
        job_id: str,
        *,
        chat_id: str,
        round_id: str,
        pending_outcome: str,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        owner_token: str | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
    ) -> bool:
        """job_completion 预写失败时的持久化审计转录回退。"""
        body = {
            "job_id": job_id,
            "round_id": round_id,
            "pending_outcome": pending_outcome,
            "payload": payload,
            "senders": senders,
            "profiles": profiles,
            "owner_token": owner_token,
            "forget_version": forget_version,
        }
        async with self._db.transaction() as s:
            if (
                await self._prepare_write(
                    s, guard, chat_id=chat_id, forget_version=forget_version
                )
                != "ok"
            ):
                return False
            await s.execute(
                audit_t.insert().values(
                    kind=JOURNAL_KIND,
                    chat_id=chat_id,
                    ts=datetime.now(UTC),
                    payload=body,
                )
            )
        return True

    async def journaled_pending(self, job_id: str) -> JobCompletion | None:
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(audit_t.c.chat_id, audit_t.c.payload)
                        .where(audit_t.c.kind == JOURNAL_KIND)
                        .where(audit_t.c.payload["job_id"].as_string() == job_id)
                        .order_by(audit_t.c.id.desc())
                        .limit(1)
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            body = row["payload"] or {}
            stored_version = body.get("forget_version")
            if stored_version is not None:
                current = await read_forget_version_in(s, row["chat_id"])
                if current != stored_version:
                    return None
        return JobCompletion(
            job_id=job_id,
            chat_id=row["chat_id"],
            outcome="pending",
            round_id=body.get("round_id"),
            payload=body.get("payload"),
            senders=body.get("senders"),
            profiles=body.get("profiles"),
            pending_outcome=body.get("pending_outcome"),
        )

    @staticmethod
    def _round_matches(round_id: str | None) -> ColumnElement[bool]:
        if round_id is None:
            return jc_t.c.round_id.is_(None)
        return jc_t.c.round_id == round_id

    async def _record(
        self,
        s: AsyncSession,
        job_id: str,
        *,
        chat_id: str,
        outcome: str,
        round_id: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        pending_outcome: str | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
        terminal_check: OwnerCheck | None = None,
    ) -> bool:
        if (
            await self._prepare_write(
                s, guard, chat_id=chat_id, forget_version=forget_version
            )
            != "ok"
        ):
            return False
        if terminal_check is not None and await terminal_check(s):
            return False
        existing = (
            (
                await s.execute(
                    select(jc_t.c.outcome, jc_t.c.round_id).where(
                        jc_t.c.job_id == job_id
                    )
                )
            )
            .mappings()
            .first()
        )
        values = {
            "chat_id": chat_id,
            "outcome": outcome,
            "round_id": round_id,
            "payload": payload,
            "senders": senders,
            "profiles": profiles,
            "pending_outcome": pending_outcome,
        }
        if existing is None:
            await s.execute(jc_t.insert().values(job_id=job_id, **values))
            return True
        old_outcome = existing["outcome"]
        old_round = existing["round_id"]
        recoverable_old = old_outcome in RECOVERABLE_OUTCOMES
        same_round = old_round == round_id
        if recoverable_old:
            if not same_round and outcome in RECOVERABLE_OUTCOMES:
                return False
        elif outcome != old_outcome or not same_round:
            return False
        result = cast(
            "CursorResult[Any]",
            await s.execute(
                update(jc_t)
                .where(jc_t.c.job_id == job_id)
                .where(jc_t.c.outcome == old_outcome)
                .where(self._round_matches(old_round))
                .values(**values, updated_at=datetime.now(UTC))
            ),
        )
        return bool(result.rowcount)
