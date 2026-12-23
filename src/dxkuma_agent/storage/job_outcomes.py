"""持久化作业完成事实，覆盖无发送记录的合法沉默。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version, read_forget_version_in
from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import chat_forget as cf_t
from dxkuma_agent.storage.tables import job_completion as jc_t
from dxkuma_agent.storage.tables import job_recovery as jr_t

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
    forget_version: int | None = None
    observed_at: datetime | None = None


@dataclass(slots=True, frozen=True)
class JobRecovery:
    """恢复身份、负载与遗忘版本快照，供各恢复写入入口共用。"""

    job_id: str
    chat_id: str
    round_id: str | None = None
    outcome: str = "pending"
    pending_outcome: str | None = None
    payload: dict[str, Any] | None = None
    senders: list[list[str]] | None = None
    profiles: list[dict[str, Any]] | None = None
    owner_token: str | None = None
    forget_version: int | None = None
    observed_at: datetime | None = None


@dataclass(slots=True, frozen=True)
class RecoveryState:
    """当前持久化恢复身份：用于识别旧恢复对象是否已被新轮次取代。"""

    uncertain: bool
    present: bool
    round_id: str | None = None


@dataclass(slots=True, frozen=True)
class RecoverySelection:
    """最新有效恢复来源，供服务重建或最终恢复身份校验共用。"""

    source: str | None
    completion: JobCompletion | None
    has_completion: bool


_RECOVERY_SOURCE_PRIORITY = {"completion": 2, "journal": 1, "started": 0}


def _source_timestamp(value: Any) -> float:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return float("-inf")
    if not isinstance(value, datetime):
        return float("-inf")
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).timestamp()


def _source_version(stored: Any, current: int) -> int | None:
    if stored is None:
        return current
    try:
        parsed = int(stored)
    except TypeError, ValueError:
        return None
    return parsed if parsed == current else None


@dataclass(slots=True, frozen=True)
class _RecoveryEvidence:
    """同一套恢复身份证据：来源、执行时点、轮次、遗忘版本与不确定标记。"""

    source: str
    timestamp: Any
    version: int
    round_id: str | None
    uncertain: bool
    completion: JobCompletion


def _recovery_evidence(
    completion_row: Any,
    recovery_row: Any,
    current_version: int,
) -> list[_RecoveryEvidence]:
    """把三处持久化来源归一成同一执行身份，版本无效的来源整体剔除。

    completion 使用创建时点（代表该轮恢复事实的形成时间），而不是会被清理
    或补写改动的 updated_at；journal/started 使用各自不可变的执行记录时点。
    """
    evidence: list[_RecoveryEvidence] = []
    if completion_row is not None:
        version = _source_version(completion_row.get("forget_version"), current_version)
        if version is not None:
            outcome = str(completion_row.get("outcome") or "")
            pending = completion_row.get("pending_outcome")
            completion = JobCompletion(
                job_id=completion_row["job_id"],
                chat_id=completion_row["chat_id"],
                outcome=outcome,
                round_id=completion_row.get("round_id"),
                payload=completion_row.get("payload"),
                senders=completion_row.get("senders"),
                profiles=completion_row.get("profiles"),
                pending_outcome=pending,
                forget_version=version,
            )
            evidence.append(
                _RecoveryEvidence(
                    source="completion",
                    timestamp=completion_row.get("created_at"),
                    version=version,
                    round_id=completion.round_id,
                    uncertain=outcome == "uncertain" or pending == "uncertain",
                    completion=completion,
                )
            )
    if recovery_row is not None:
        if recovery_row.get("journal_at") is not None:
            version = _source_version(
                recovery_row.get("journal_forget_version"), current_version
            )
            if version is not None:
                pending = recovery_row.get("journal_pending_outcome")
                completion = JobCompletion(
                    job_id=recovery_row["job_id"],
                    chat_id=recovery_row["chat_id"],
                    outcome="pending",
                    round_id=recovery_row.get("journal_round_id"),
                    payload=recovery_row.get("journal_payload"),
                    senders=recovery_row.get("journal_senders"),
                    profiles=recovery_row.get("journal_profiles"),
                    pending_outcome=pending,
                    forget_version=version,
                )
                evidence.append(
                    _RecoveryEvidence(
                        source="journal",
                        timestamp=recovery_row.get("journal_at"),
                        version=version,
                        round_id=completion.round_id,
                        uncertain=pending == "uncertain",
                        completion=completion,
                    )
                )
        if recovery_row.get("started_at") is not None:
            version = _source_version(
                recovery_row.get("started_forget_version"), current_version
            )
            if version is not None:
                completion = JobCompletion(
                    job_id=recovery_row["job_id"],
                    chat_id=recovery_row["chat_id"],
                    outcome="uncertain",
                    round_id=recovery_row.get("started_round_id"),
                    forget_version=version,
                )
                evidence.append(
                    _RecoveryEvidence(
                        source="started",
                        timestamp=recovery_row.get("started_at"),
                        version=version,
                        round_id=completion.round_id,
                        uncertain=False,
                        completion=completion,
                    )
                )
    return evidence


def _is_terminal_completion(item: _RecoveryEvidence) -> bool:
    return (
        item.source == "completion"
        and item.completion.outcome not in RECOVERABLE_OUTCOMES
    )


def _evidence_order_key(
    item: _RecoveryEvidence,
) -> tuple[float, int]:
    return (
        _source_timestamp(item.timestamp),
        _RECOVERY_SOURCE_PRIORITY[item.source],
    )


def _select_evidence(
    evidence: list[_RecoveryEvidence],
) -> _RecoveryEvidence | None:
    if not evidence:
        return None
    # 同一非空轮次内，已提交终态 completion 是状态推进，不受 journal
    # journal_at 时间更晚影响；不同轮次之间才按执行时点比较新旧。
    groups: dict[str, list[_RecoveryEvidence]] = {}
    standalone: list[tuple[float, int, _RecoveryEvidence]] = []
    for item in evidence:
        if item.round_id is None:
            key = _evidence_order_key(item)
            standalone.append((key[0], key[1], item))
        else:
            groups.setdefault(item.round_id, []).append(item)
    candidates: list[tuple[float, int, _RecoveryEvidence]] = list(standalone)
    for group in groups.values():
        terminals = [item for item in group if _is_terminal_completion(item)]
        pool = terminals or group
        chosen = max(pool, key=_evidence_order_key)
        # 以该轮次最新执行证据作为轮次新旧比较时点，避免较早的终态
        # completion 被另一轮次按陈旧 created_at 压过。
        group_ts = max(_source_timestamp(item.timestamp) for item in group)
        chosen_key = _evidence_order_key(chosen)
        candidates.append((group_ts, chosen_key[1], chosen))
    return max(candidates, key=lambda entry: (entry[0], entry[1]))[2]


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

    async def _prepare_entry_write(
        self,
        s: AsyncSession,
        guard: OwnerCheck | None,
        *,
        chat_id: str | None = None,
        forget_version: int | None = None,
    ) -> str:
        if self._db.dialect == "sqlite" or guard is not None:
            return await self._prepare_write(
                s, guard, chat_id=chat_id, forget_version=forget_version
            )
        if forget_version is not None and chat_id is not None:
            if await read_forget_version_in(s, chat_id) != forget_version:
                return "stale"
        return "ok"

    async def _confirm_forget_version(
        self, s: AsyncSession, recovery: JobRecovery
    ) -> bool:
        if self._db.dialect != "postgresql" or recovery.forget_version is None:
            return True
        return (
            await lock_forget_version(self._db, s, recovery.chat_id)
            == recovery.forget_version
        )

    async def _guard_write(self, s: AsyncSession, guard: OwnerCheck | None) -> bool:
        return await self._prepare_write(s, guard) == "ok"

    def _insert_recovery(self):
        if self._db.dialect == "sqlite":
            return sqlite_insert(jr_t)
        return pg_insert(jr_t)

    @staticmethod
    def _completion_values(recovery: JobRecovery) -> dict[str, Any]:
        values: dict[str, Any] = {
            "chat_id": recovery.chat_id,
            "outcome": recovery.outcome,
            "round_id": recovery.round_id,
            "payload": recovery.payload,
            "senders": recovery.senders,
            "profiles": recovery.profiles,
            "pending_outcome": recovery.pending_outcome,
        }
        if recovery.forget_version is not None:
            values["forget_version"] = recovery.forget_version
        return values

    @staticmethod
    def _coerce(
        recovery: JobRecovery | str | None,
        *,
        job_id: str | None = None,
        chat_id: str | None = None,
        round_id: str | None = None,
        outcome: str | None = None,
        pending_outcome: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        owner_token: str | None = None,
        forget_version: int | None = None,
        observed_at: datetime | None = None,
    ) -> JobRecovery:
        if isinstance(recovery, JobRecovery):
            updates: dict[str, Any] = {}
            if job_id is not None:
                updates["job_id"] = job_id
            if chat_id is not None:
                updates["chat_id"] = chat_id
            if round_id is not None:
                updates["round_id"] = round_id
            if outcome is not None:
                updates["outcome"] = outcome
            if pending_outcome is not None:
                updates["pending_outcome"] = pending_outcome
            if payload is not None:
                updates["payload"] = payload
            if senders is not None:
                updates["senders"] = senders
            if profiles is not None:
                updates["profiles"] = profiles
            if owner_token is not None:
                updates["owner_token"] = owner_token
            if forget_version is not None:
                updates["forget_version"] = forget_version
            if observed_at is not None:
                updates["observed_at"] = observed_at
            return replace(recovery, **updates) if updates else recovery
        resolved_job = recovery if isinstance(recovery, str) else job_id
        if resolved_job is None or chat_id is None:
            raise TypeError("job recovery requires job_id and chat_id")
        return JobRecovery(
            job_id=resolved_job,
            chat_id=chat_id,
            round_id=round_id,
            outcome=outcome or "pending",
            pending_outcome=pending_outcome,
            payload=payload,
            senders=senders,
            profiles=profiles,
            owner_token=owner_token,
            forget_version=forget_version,
            observed_at=observed_at,
        )

    async def get(self, job_id: str) -> JobCompletion | None:
        current_version = func.coalesce(cf_t.c.version, 0)
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(
                            jc_t,
                            current_version.label("current_forget_version"),
                        )
                        .select_from(
                            jc_t.outerjoin(cf_t, jc_t.c.chat_id == cf_t.c.chat_id)
                        )
                        .where(jc_t.c.job_id == job_id)
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            stored_version = row.get("forget_version")
            if stored_version is None:
                # 0041 之前的历史完成事实没有版本；同一条 SQL 中携带当前版本作为
                # 快照，避免正文与版本分两次读取时被并发遗忘绑定到新版本。
                stored_version = int(row["current_forget_version"])
        return JobCompletion(
            job_id=row["job_id"],
            chat_id=row["chat_id"],
            outcome=row["outcome"],
            round_id=row.get("round_id"),
            payload=row.get("payload"),
            senders=row.get("senders"),
            profiles=row.get("profiles"),
            pending_outcome=row.get("pending_outcome"),
            forget_version=stored_version,
        )

    async def record(
        self,
        recovery: JobRecovery | str | None = None,
        *,
        job_id: str | None = None,
        chat_id: str | None = None,
        outcome: str | None = None,
        round_id: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        pending_outcome: str | None = None,
        session: AsyncSession | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
        terminal_check: OwnerCheck | None = None,
        observed_at: datetime | None = None,
    ) -> bool:
        """条件写入完成事实：只允许推进同一轮次，或让终态覆盖待恢复记录。

        已存在的终态只能被同轮次、同结果的幂等写入更新，旧轮次不能覆盖新
        持有者已经落库的结果。传入 guard 时，在同一事务内先确认持有权；
        传入 forget_version 时在同一事务内锁定并核对会话遗忘版本。
        """
        rec = self._coerce(
            recovery,
            job_id=job_id,
            chat_id=chat_id,
            round_id=round_id,
            outcome=outcome,
            pending_outcome=pending_outcome,
            payload=payload,
            senders=senders,
            profiles=profiles,
            forget_version=forget_version,
            observed_at=observed_at,
        )
        if session is not None:
            operation_now = datetime.now(UTC)
            return await self._record(
                session,
                rec,
                guard=guard,
                terminal_check=terminal_check,
                operation_now=operation_now,
            )
        async with self._db.transaction() as s:
            operation_now = datetime.now(UTC)
            return await self._record(
                s,
                rec,
                guard=guard,
                terminal_check=terminal_check,
                operation_now=operation_now,
            )

    async def stage(
        self,
        recovery: JobRecovery | str | None = None,
        *,
        job_id: str | None = None,
        chat_id: str | None = None,
        round_id: str | None = None,
        pending_outcome: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        guard: OwnerCheck | None = None,
        observed_at: datetime | None = None,
    ) -> bool:
        """在主事务之前持久化待恢复来源，供跨实例恢复载荷与最终结果。"""
        rec = self._coerce(
            recovery,
            job_id=job_id,
            chat_id=chat_id,
            round_id=round_id,
            pending_outcome=pending_outcome,
            payload=payload,
            senders=senders,
            profiles=profiles,
            observed_at=observed_at,
        )
        if rec.round_id is None or rec.pending_outcome is None:
            raise TypeError("stage requires round_id and pending_outcome")
        operation_now = datetime.now(UTC)
        async with self._db.transaction() as s:
            if (
                await self._prepare_entry_write(
                    s,
                    guard,
                    chat_id=rec.chat_id,
                    forget_version=rec.forget_version,
                )
                != "ok"
            ):
                return False
            if not await self._accept_under_job_lock(s, rec):
                return False
            if not await self._confirm_forget_version(s, rec):
                return False
            existing = (
                (
                    await s.execute(
                        select(jc_t.c.outcome, jc_t.c.round_id).where(
                            jc_t.c.job_id == rec.job_id
                        )
                    )
                )
                .mappings()
                .first()
            )
            values = self._completion_values(rec)
            if existing is None:
                source_at = rec.observed_at or operation_now
                now = datetime.now(UTC)
                await s.execute(
                    jc_t.insert().values(
                        job_id=rec.job_id,
                        created_at=source_at,
                        updated_at=now,
                        **values,
                    )
                )
                return True
            old_outcome = existing["outcome"]
            if old_outcome not in RECOVERABLE_OUTCOMES:
                return False
            now = datetime.now(UTC)
            update_values = dict(values)
            if existing["round_id"] != rec.round_id:
                # 同一恢复行改用新执行轮次时，来源时点随身份一起更新。
                update_values["created_at"] = rec.observed_at or operation_now
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(jc_t)
                    .where(jc_t.c.job_id == rec.job_id)
                    .where(jc_t.c.outcome == old_outcome)
                    .where(self._round_matches(existing["round_id"]))
                    .values(**update_values, updated_at=now)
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
        recovery: JobRecovery | str | None = None,
        *,
        job_id: str | None = None,
        chat_id: str | None = None,
        round_id: str | None = None,
        owner_token: str | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
        observed_at: datetime | None = None,
    ) -> bool:
        """执行器开始前的耐久标记，用于所有后续写入失败时仍证明已执行过。"""
        rec = self._coerce(
            recovery,
            job_id=job_id,
            chat_id=chat_id,
            round_id=round_id,
            owner_token=owner_token,
            forget_version=forget_version,
            observed_at=observed_at,
        )
        if rec.round_id is None:
            raise TypeError("mark_started requires round_id")
        body = {
            "job_id": rec.job_id,
            "round_id": rec.round_id,
            "forget_version": rec.forget_version,
        }
        operation_now = datetime.now(UTC)
        async with self._db.transaction() as s:
            if (
                await self._prepare_entry_write(
                    s,
                    guard,
                    chat_id=rec.chat_id,
                    forget_version=rec.forget_version,
                )
                != "ok"
            ):
                return False
            if not await self._accept_under_job_lock(s, rec):
                return False
            if not await self._confirm_forget_version(s, rec):
                return False
            now = datetime.now(UTC)
            source_at = rec.observed_at or operation_now
            await s.execute(
                audit_t.insert().values(
                    kind=JOB_STARTED_KIND,
                    chat_id=rec.chat_id,
                    ts=now,
                    payload=body,
                )
            )
            stmt = self._insert_recovery().values(
                job_id=rec.job_id,
                chat_id=rec.chat_id,
                started_round_id=rec.round_id,
                started_owner_token=rec.owner_token,
                started_forget_version=rec.forget_version,
                started_at=source_at,
                updated_at=now,
            )
            upd = stmt.excluded
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=[jr_t.c.job_id],
                    set_={
                        "chat_id": upd.chat_id,
                        "started_round_id": upd.started_round_id,
                        "started_owner_token": upd.started_owner_token,
                        "started_forget_version": upd.started_forget_version,
                        "started_at": upd.started_at,
                        "updated_at": upd.updated_at,
                    },
                )
            )
        return True

    async def started(self, job_id: str) -> JobCompletion | None:
        """读取执行开始标记；遗忘版本已变化时视为已清除。"""
        current_version = func.coalesce(cf_t.c.version, 0)
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(
                            jr_t.c.chat_id,
                            jr_t.c.started_round_id,
                            jr_t.c.started_forget_version,
                            jr_t.c.started_at,
                            current_version.label("current_forget_version"),
                        )
                        .select_from(
                            jr_t.outerjoin(cf_t, jr_t.c.chat_id == cf_t.c.chat_id)
                        )
                        .where(jr_t.c.job_id == job_id)
                    )
                )
                .mappings()
                .first()
            )
            if row is None or row["started_at"] is None:
                return None
            stored_version = row["started_forget_version"]
            current = int(row["current_forget_version"])
            if stored_version is None:
                stored_version = current
            elif stored_version != current:
                return None
        return JobCompletion(
            job_id=job_id,
            chat_id=row["chat_id"],
            outcome="uncertain",
            round_id=row["started_round_id"],
            forget_version=stored_version,
        )

    async def journal_pending(
        self,
        recovery: JobRecovery | str | None = None,
        *,
        job_id: str | None = None,
        chat_id: str | None = None,
        round_id: str | None = None,
        pending_outcome: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        owner_token: str | None = None,
        guard: OwnerCheck | None = None,
        forget_version: int | None = None,
        observed_at: datetime | None = None,
    ) -> bool:
        """job_completion 预写失败时的持久化恢复记录。"""
        rec = self._coerce(
            recovery,
            job_id=job_id,
            chat_id=chat_id,
            round_id=round_id,
            pending_outcome=pending_outcome,
            payload=payload,
            senders=senders,
            profiles=profiles,
            owner_token=owner_token,
            forget_version=forget_version,
            observed_at=observed_at,
        )
        if rec.round_id is None or rec.pending_outcome is None:
            raise TypeError("journal_pending requires round_id and pending_outcome")
        body = {
            "job_id": rec.job_id,
            "round_id": rec.round_id,
            "pending_outcome": rec.pending_outcome,
            "forget_version": rec.forget_version,
        }
        operation_now = datetime.now(UTC)
        async with self._db.transaction() as s:
            if (
                await self._prepare_entry_write(
                    s,
                    guard,
                    chat_id=rec.chat_id,
                    forget_version=rec.forget_version,
                )
                != "ok"
            ):
                return False
            if not await self._accept_under_job_lock(s, rec):
                return False
            if not await self._confirm_forget_version(s, rec):
                return False
            now = datetime.now(UTC)
            source_at = rec.observed_at or operation_now
            await s.execute(
                audit_t.insert().values(
                    kind=JOURNAL_KIND,
                    chat_id=rec.chat_id,
                    ts=now,
                    payload=body,
                )
            )
            stmt = self._insert_recovery().values(
                job_id=rec.job_id,
                chat_id=rec.chat_id,
                journal_round_id=rec.round_id,
                journal_pending_outcome=rec.pending_outcome,
                journal_payload=rec.payload,
                journal_senders=rec.senders,
                journal_profiles=rec.profiles,
                journal_owner_token=rec.owner_token,
                journal_forget_version=rec.forget_version,
                journal_at=source_at,
                updated_at=now,
            )
            upd = stmt.excluded
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=[jr_t.c.job_id],
                    set_={
                        "chat_id": upd.chat_id,
                        "journal_round_id": upd.journal_round_id,
                        "journal_pending_outcome": upd.journal_pending_outcome,
                        "journal_payload": upd.journal_payload,
                        "journal_senders": upd.journal_senders,
                        "journal_profiles": upd.journal_profiles,
                        "journal_owner_token": upd.journal_owner_token,
                        "journal_forget_version": upd.journal_forget_version,
                        "journal_at": upd.journal_at,
                        "updated_at": upd.updated_at,
                    },
                )
            )
        return True

    async def journaled_pending(self, job_id: str) -> JobCompletion | None:
        current_version = func.coalesce(cf_t.c.version, 0)
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(
                            jr_t.c.chat_id,
                            jr_t.c.journal_round_id,
                            jr_t.c.journal_pending_outcome,
                            jr_t.c.journal_payload,
                            jr_t.c.journal_senders,
                            jr_t.c.journal_profiles,
                            jr_t.c.journal_forget_version,
                            jr_t.c.journal_at,
                            current_version.label("current_forget_version"),
                        )
                        .select_from(
                            jr_t.outerjoin(cf_t, jr_t.c.chat_id == cf_t.c.chat_id)
                        )
                        .where(jr_t.c.job_id == job_id)
                    )
                )
                .mappings()
                .first()
            )
            if row is None or row["journal_at"] is None:
                return None
            stored_version = row["journal_forget_version"]
            current = int(row["current_forget_version"])
            if stored_version is None:
                stored_version = current
            elif stored_version != current:
                return None
        return JobCompletion(
            job_id=job_id,
            chat_id=row["chat_id"],
            outcome="pending",
            round_id=row["journal_round_id"],
            payload=row["journal_payload"],
            senders=row["journal_senders"],
            profiles=row["journal_profiles"],
            pending_outcome=row["journal_pending_outcome"],
            forget_version=stored_version,
        )

    async def current_recovery(self, job_id: str) -> RecoverySelection:
        """返回有效恢复来源及其完整对象；执行时点较新的来源覆盖旧来源。"""
        current_version = func.coalesce(cf_t.c.version, 0)
        async with self._db.session() as s:
            completion_row = (
                (
                    await s.execute(
                        select(
                            jc_t,
                            current_version.label("current_forget_version"),
                        )
                        .select_from(
                            jc_t.outerjoin(cf_t, jc_t.c.chat_id == cf_t.c.chat_id)
                        )
                        .where(jc_t.c.job_id == job_id)
                    )
                )
                .mappings()
                .first()
            )
            recovery_row = (
                (
                    await s.execute(
                        select(
                            jr_t,
                            current_version.label("current_forget_version"),
                        )
                        .select_from(
                            jr_t.outerjoin(cf_t, jr_t.c.chat_id == cf_t.c.chat_id)
                        )
                        .where(jr_t.c.job_id == job_id)
                    )
                )
                .mappings()
                .first()
            )
        current = max(
            int(completion_row["current_forget_version"])
            if completion_row is not None
            else 0,
            int(recovery_row["current_forget_version"])
            if recovery_row is not None
            else 0,
        )
        evidence = _recovery_evidence(completion_row, recovery_row, current)
        selected = _select_evidence(evidence)
        return RecoverySelection(
            source=selected.source if selected is not None else None,
            completion=selected.completion if selected is not None else None,
            has_completion=any(item.source == "completion" for item in evidence),
        )

    async def recovery_state(self, job_id: str, session: AsyncSession) -> RecoveryState:
        """锁定并读取当前有效恢复身份及同一执行身份的 uncertain 标记。"""
        completion = (
            (
                await session.execute(
                    select(
                        jc_t.c.job_id,
                        jc_t.c.chat_id,
                        jc_t.c.outcome,
                        jc_t.c.pending_outcome,
                        jc_t.c.round_id,
                        jc_t.c.forget_version,
                        jc_t.c.created_at,
                        jc_t.c.payload,
                        jc_t.c.senders,
                        jc_t.c.profiles,
                    )
                    .where(jc_t.c.job_id == job_id)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        journal = (
            (
                await session.execute(
                    select(
                        jr_t.c.job_id,
                        jr_t.c.chat_id,
                        jr_t.c.journal_pending_outcome,
                        jr_t.c.journal_round_id,
                        jr_t.c.journal_forget_version,
                        jr_t.c.journal_payload,
                        jr_t.c.journal_senders,
                        jr_t.c.journal_profiles,
                        jr_t.c.journal_at,
                        jr_t.c.started_round_id,
                        jr_t.c.started_forget_version,
                        jr_t.c.started_at,
                    )
                    .where(jr_t.c.job_id == job_id)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        chat_id = (
            completion["chat_id"]
            if completion is not None
            else (journal["chat_id"] if journal is not None else None)
        )
        current = 0
        if chat_id is not None:
            stored_current = (
                await session.execute(
                    select(cf_t.c.version).where(cf_t.c.chat_id == chat_id)
                )
            ).scalar_one_or_none()
            current = int(stored_current or 0)
        evidence = _recovery_evidence(completion, journal, current)
        selected = _select_evidence(evidence)
        if selected is None:
            return RecoveryState(uncertain=False, present=False)
        # uncertain 只来自当前有效版本、且属于选中执行轮次的来源；有效旧版本
        # 或已被新轮次取代的来源不再污染当前最终结论。
        uncertain = selected.uncertain or any(
            item.uncertain
            and item.round_id is not None
            and selected.round_id is not None
            and item.round_id == selected.round_id
            for item in evidence
        )
        return RecoveryState(
            uncertain=uncertain,
            present=True,
            round_id=selected.round_id,
        )

    async def uncertain_marked(self, job_id: str, session: AsyncSession) -> bool:
        """锁定并检查当前持久化恢复事实是否已有不可降级的 uncertain 结论。"""
        return (await self.recovery_state(job_id, session)).uncertain

    async def _lock_job(self, s: AsyncSession, job_id: str) -> None:
        if self._db.dialect == "postgresql":
            # 空行首次写入也必须按 job 串行化；行锁锁不住尚不存在的记录。
            await s.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:job_id, 0))"),
                {"job_id": job_id},
            )

    async def _accept_under_job_lock(
        self, s: AsyncSession, recovery: JobRecovery
    ) -> bool:
        if not await self._accept_recoverable_identity(s, recovery):
            return False
        await self._lock_job(s, recovery.job_id)
        # 锁后再复核一次，保证锁外读取与写入之间出现的新来源仍能裁决。
        return await self._accept_identity_locked(s, recovery)

    async def _accept_recoverable_identity(
        self,
        s: AsyncSession,
        recovery: JobRecovery,
    ) -> bool:
        return await self._accept_identity_locked(s, recovery)

    async def _accept_identity_locked(
        self,
        s: AsyncSession,
        recovery: JobRecovery,
    ) -> bool:
        """所有恢复写入口共用同一套身份裁决。

        以事务内锁定的 completion、journal、started 证据选出当前权威轮次；
        不同轮次的写入必须带严格更新的观察时点，旧对象缺观察时点一律不能
        覆盖当前来源。
        """
        completion_row = (
            (
                await s.execute(
                    select(jc_t)
                    .where(jc_t.c.job_id == recovery.job_id)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        recovery_row = (
            (
                await s.execute(
                    select(jr_t)
                    .where(jr_t.c.job_id == recovery.job_id)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        if completion_row is None and recovery_row is None:
            return True
        current = await read_forget_version_in(s, recovery.chat_id)
        evidence = _recovery_evidence(
            dict(completion_row) if completion_row is not None else None,
            dict(recovery_row) if recovery_row is not None else None,
            current,
        )
        selected = _select_evidence(evidence)
        if selected is None:
            return True
        if selected.round_id == recovery.round_id:
            return True
        if selected.round_id is None and recovery.round_id is not None:
            # 明确轮次可以取代尚未标识的旧来源。
            return True
        if recovery.observed_at is None:
            return False
        observed = _source_timestamp(recovery.observed_at)
        latest = max(_source_timestamp(item.timestamp) for item in evidence)
        return observed > latest

    @staticmethod
    def _round_matches(round_id: str | None) -> ColumnElement[bool]:
        if round_id is None:
            return jc_t.c.round_id.is_(None)
        return jc_t.c.round_id == round_id

    async def _record(
        self,
        s: AsyncSession,
        recovery: JobRecovery,
        *,
        guard: OwnerCheck | None = None,
        terminal_check: OwnerCheck | None = None,
        operation_now: datetime | None = None,
    ) -> bool:
        if (
            await self._prepare_entry_write(
                s,
                guard,
                chat_id=recovery.chat_id,
                forget_version=recovery.forget_version,
            )
            != "ok"
        ):
            return False
        if terminal_check is not None and await terminal_check(s):
            return False
        if not await self._accept_under_job_lock(s, recovery):
            # 所有恢复写入（含终态）共用同一事务内身份裁决。
            return False
        if not await self._confirm_forget_version(s, recovery):
            return False
        existing = (
            (
                await s.execute(
                    select(jc_t.c.outcome, jc_t.c.round_id).where(
                        jc_t.c.job_id == recovery.job_id
                    )
                )
            )
            .mappings()
            .first()
        )
        values = self._completion_values(recovery)
        fallback_now = operation_now or datetime.now(UTC)
        if existing is None:
            now = recovery.observed_at or fallback_now
            await s.execute(
                jc_t.insert().values(
                    job_id=recovery.job_id,
                    created_at=now,
                    updated_at=datetime.now(UTC),
                    **values,
                )
            )
            return True
        old_outcome = existing["outcome"]
        old_round = existing["round_id"]
        recoverable_old = old_outcome in RECOVERABLE_OUTCOMES
        same_round = old_round == recovery.round_id
        if not recoverable_old and (recovery.outcome != old_outcome or not same_round):
            return False
        now = datetime.now(UTC)
        update_values = dict(values)
        if old_round != recovery.round_id:
            # 完成行从旧轮次改写到新轮次时，执行来源时点随真实轮次前移。
            update_values["created_at"] = recovery.observed_at or fallback_now
        result = cast(
            "CursorResult[Any]",
            await s.execute(
                update(jc_t)
                .where(jc_t.c.job_id == recovery.job_id)
                .where(jc_t.c.outcome == old_outcome)
                .where(self._round_matches(old_round))
                .values(**update_values, updated_at=now)
            ),
        )
        return bool(result.rowcount)
