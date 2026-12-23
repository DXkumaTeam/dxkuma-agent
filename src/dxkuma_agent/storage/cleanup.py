"""忘记我 / 30 天清理。"""

from __future__ import annotations

import asyncio
import gc
import logging
import sqlite3
import tempfile
import threading
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from sqlalchemy import CursorResult, and_, delete, exists, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.memory.sent_log import (
    LEGACY_INDEX_SEARCH_CAP,
    classify_legacy_mark,
    idempotency_key,
)
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    bump_forget_version,
    read_forget_version,
)
from dxkuma_agent.storage.job_outcomes import (
    JOB_STARTED_KIND,
    JOURNAL_KIND,
    RECOVERABLE_OUTCOMES,
)
from dxkuma_agent.storage.tables import (
    action as action_t,
)
from dxkuma_agent.storage.tables import (
    archive as archive_t,
)
from dxkuma_agent.storage.tables import (
    archive_hold as hold_t,
)
from dxkuma_agent.storage.tables import (
    audit as audit_t,
)
from dxkuma_agent.storage.tables import (
    callback as callback_t,
)
from dxkuma_agent.storage.tables import (
    cost as cost_t,
)
from dxkuma_agent.storage.tables import (
    decision as decision_t,
)
from dxkuma_agent.storage.tables import (
    delegate_task as delegate_t,
)
from dxkuma_agent.storage.tables import (
    ingest_job as ingest_t,
)
from dxkuma_agent.storage.tables import (
    intent as intent_t,
)
from dxkuma_agent.storage.tables import (
    job_completion as completion_t,
)
from dxkuma_agent.storage.tables import (
    job_recovery as recovery_t,
)
from dxkuma_agent.storage.tables import (
    learned_sticker as sticker_t,
)
from dxkuma_agent.storage.tables import pending_cost_clause
from dxkuma_agent.storage.tables import (
    proactive_attempt as attempt_t,
)
from dxkuma_agent.storage.tables import (
    proactivity_offset as offset_t,
)
from dxkuma_agent.storage.tables import (
    round as round_t,
)
from dxkuma_agent.storage.tables import (
    scheduled_job as scheduled_job_t,
)
from dxkuma_agent.storage.tables import (
    sent as sent_t,
)
from dxkuma_agent.storage.tables import (
    sticker_learning as learning_t,
)
from dxkuma_agent.storage.tables import (
    unanswered as unanswered_t,
)

_GC_COLLECT_BATCHES = 8

logger = logging.getLogger(__name__)

CANDIDATE_CLOSE_TIMEOUT_SECONDS = 10.0


def _candidate_close_timeout() -> float:
    return max(0.01, float(CANDIDATE_CLOSE_TIMEOUT_SECONDS))


SHORT_TABLES = (
    sent_t,
    action_t,
    round_t,
    decision_t,
    ingest_t,
    audit_t,
    callback_t,
    completion_t,
    recovery_t,
    scheduled_job_t,
    sticker_t,
    delegate_t,
    intent_t,
    attempt_t,
    unanswered_t,
)
CLEAN_TABLES = (
    sent_t,
    action_t,
    decision_t,
    cost_t,
    callback_t,
    completion_t,
    recovery_t,
    sticker_t,
    delegate_t,
    attempt_t,
    unanswered_t,
)
# per-chat 状态没有 created_at，只在 /forget 时按 chat 清。
FORGET_STATE_TABLES = (offset_t, learning_t, hold_t)


async def forget_version(db: Database, chat_id: str) -> int:
    return await read_forget_version(db, chat_id)


async def forget_chat(db: Database, vectors, chat_id: str) -> dict[str, int]:
    async with db.session() as s:
        await bump_forget_version(db, s, chat_id)
        ids = [
            r[0]
            for r in (
                await s.execute(
                    select(archive_t.c.id).where(archive_t.c.chat_id == chat_id)
                )
            ).all()
        ]
        counts: dict[str, int] = {}
        for table in (*SHORT_TABLES, *FORGET_STATE_TABLES, archive_t):
            if table is audit_t:
                condition = or_(
                    audit_t.c.chat_id == chat_id,
                    audit_t.c.payload["chat_id"].as_string() == chat_id,
                )
            else:
                condition = table.c.chat_id == chat_id
            result = cast(
                "CursorResult[Any]",
                await s.execute(delete(table).where(condition)),
            )
            counts[table.name] = result.rowcount or 0
    db.notify_forget(chat_id)
    for point in ids:
        await vectors.delete("checkpoint", point)
    return counts


def _journal_fill_changes(
    completion: dict[str, Any], recovery: dict[str, Any]
) -> dict[str, Any]:
    """从 journal 补正文时保持执行身份与正文来自同一来源。"""
    completed_round = completion.get("round_id")
    journal_round = recovery.get("journal_round_id")
    completed_version = completion.get("forget_version")
    journal_version = recovery.get("journal_forget_version")
    same_round = completed_round is None or completed_round == journal_round
    same_version = completed_version is None or completed_version == journal_version
    if same_round and same_version:
        round_id = completed_round if completed_round is not None else journal_round
        forget_version = (
            completed_version if completed_version is not None else journal_version
        )
    else:
        # 身份不一致时整体采用 journal 来源，避免轮次或版本与正文张冠李戴。
        round_id = journal_round
        forget_version = journal_version
    return {
        "round_id": round_id,
        "payload": recovery.get("journal_payload"),
        "senders": recovery.get("journal_senders"),
        "profiles": recovery.get("journal_profiles"),
        "forget_version": forget_version,
    }


async def _mark_job_uncertain(
    db: Database, session: AsyncSession, job_id: str, chat_id: str
) -> None:
    """清理删除未确认残留证据前，保守持久化作业不确定结论并保留待恢复正文。"""
    now = datetime.now(UTC)
    completion = (
        (
            await session.execute(
                select(completion_t).where(completion_t.c.job_id == job_id)
            )
        )
        .mappings()
        .first()
    )
    recovery = (
        (await session.execute(select(recovery_t).where(recovery_t.c.job_id == job_id)))
        .mappings()
        .first()
    )
    has_journal = recovery is not None and recovery.get("journal_at") is not None
    if completion is not None:
        changes: dict[str, Any] = {}
        outcome = completion["outcome"]
        if outcome in RECOVERABLE_OUTCOMES:
            changes["pending_outcome"] = "uncertain"
            if (
                completion.get("payload") is None
                and has_journal
                and recovery is not None
            ):
                changes.update(_journal_fill_changes(completion, recovery))
        elif outcome == "uncertain":
            if (
                completion.get("payload") is None
                and has_journal
                and recovery is not None
            ):
                changes.update(outcome="pending", pending_outcome="uncertain")
                changes.update(_journal_fill_changes(completion, recovery))
        else:
            changes["outcome"] = "uncertain"
            changes["pending_outcome"] = "uncertain"
        if changes:
            changes["updated_at"] = now
            if "round_id" in changes and changes["round_id"] != completion.get(
                "round_id"
            ):
                # 清理把旧 completion 补成 journal 身份时，来源时点取自同一
                # journal 的执行记录时间；普通 uncertain 标记不制造新执行时间。
                journal_at = (
                    recovery.get("journal_at") if recovery is not None else None
                )
                changes["created_at"] = journal_at or now
            await session.execute(
                update(completion_t)
                .where(completion_t.c.job_id == job_id)
                .values(**changes)
            )
        if has_journal:
            await session.execute(
                update(recovery_t)
                .where(recovery_t.c.job_id == job_id)
                .values(journal_pending_outcome="uncertain", updated_at=now)
            )
        return
    if has_journal:
        await session.execute(
            update(recovery_t)
            .where(recovery_t.c.job_id == job_id)
            .values(journal_pending_outcome="uncertain", updated_at=now)
        )
        return
    insert_cls = sqlite_insert if db.dialect == "sqlite" else pg_insert
    values: dict[str, Any] = {
        "job_id": job_id,
        "chat_id": chat_id,
        "outcome": "uncertain",
        "created_at": now,
        "updated_at": now,
    }
    if recovery is not None and recovery.get("started_at") is not None:
        values["round_id"] = recovery.get("started_round_id")
        if recovery.get("started_forget_version") is not None:
            values["forget_version"] = recovery.get("started_forget_version")
    await session.execute(
        insert_cls(completion_t)
        .values(**values)
        .on_conflict_do_nothing(index_elements=[completion_t.c.job_id])
    )


async def _legacy_sent_page(
    db: Database,
    cutoff: datetime,
    after_chat: str | None,
    after_key: str | None,
    *,
    limit: int = 512,
) -> list[Any]:
    async with db.session() as s:
        stmt = select(
            sent_t.c.key,
            sent_t.c.chat_id,
            sent_t.c.round_id,
            sent_t.c.message_id,
            sent_t.c.delivered,
            (sent_t.c.created_at < cutoff).label("expired"),
        ).where(sent_t.c.job_id.is_(None))
        if after_chat is not None and after_key is not None:
            stmt = stmt.where(
                or_(
                    sent_t.c.chat_id > after_chat,
                    and_(
                        sent_t.c.chat_id == after_chat,
                        sent_t.c.key > after_key,
                    ),
                )
            )
        stmt = stmt.order_by(sent_t.c.chat_id, sent_t.c.key).limit(limit)
        return list((await s.execute(stmt)).mappings().all())


async def _delete_legacy_batch(db: Database, cutoff: datetime, keys: list[str]) -> int:
    removed = 0
    for start in range(0, len(keys), 500):
        batch = keys[start : start + 500]
        async with db.transaction() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(sent_t)
                    .where(sent_t.c.created_at < cutoff)
                    .where(sent_t.c.job_id.is_(None))
                    .where(sent_t.c.key.in_(batch))
                ),
            )
            removed += result.rowcount or 0
    return removed


class _CandidateStore:
    """候选键的磁盘临时索引，使待匹配集合不随候选数量占用进程内存。

    临时目录使用系统 temp（前缀 dxkuma-cleanup-），上下文退出时清理；进程被
    强杀时可能残留该目录，仅含候选键索引，可直接删除。
    """

    def __init__(self) -> None:
        self._tmp: tempfile.TemporaryDirectory[str] | None = None
        self._conn: sqlite3.Connection | None = None
        self._count = 0
        self._lock = threading.RLock()

    def __enter__(self) -> _CandidateStore:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            if self._tmp is not None:
                self._tmp.cleanup()
                self._tmp = None

    def _ensure(self) -> sqlite3.Connection:
        with self._lock:
            if self._conn is None:
                self._tmp = tempfile.TemporaryDirectory(prefix="dxkuma-cleanup-")
                conn = sqlite3.connect(
                    Path(self._tmp.name) / "candidates.sqlite3",
                    check_same_thread=False,
                )
                conn.execute("PRAGMA journal_mode=OFF")
                conn.execute("PRAGMA synchronous=OFF")
                conn.execute(
                    "CREATE TABLE candidates ("
                    "key TEXT PRIMARY KEY, "
                    "expired INTEGER NOT NULL, "
                    "confirmed INTEGER NOT NULL)"
                )
                self._conn = conn
            return self._conn

    def add_candidate(self, key: str, *, expired: bool, confirmed: bool) -> None:
        self.add_candidates([(key, expired, confirmed)])

    def add_candidates(self, rows: list[tuple[str, bool, bool]]) -> None:
        if not rows:
            return
        with self._lock:
            conn = self._ensure()
            before = conn.total_changes
            conn.executemany(
                "INSERT OR IGNORE INTO candidates (key, expired, confirmed) "
                "VALUES (?, ?, ?)",
                [
                    (key, int(expired), int(confirmed))
                    for key, expired, confirmed in rows
                ],
            )
            self._count += conn.total_changes - before

    def empty(self) -> bool:
        return self._count <= 0

    def take_matching(self, keys: list[str]) -> list[str]:
        with self._lock:
            if self._conn is None or self._count <= 0:
                return []
            conn = self._conn
            placeholders = ",".join("?" for _ in keys)
            rows = conn.execute(
                f"SELECT key FROM candidates WHERE key IN ({placeholders})",
                keys,
            ).fetchall()
            if not rows:
                return []
            matched = [row[0] for row in rows]
            delete_placeholders = ",".join("?" for _ in matched)
            conn.execute(
                f"DELETE FROM candidates WHERE key IN ({delete_placeholders})",
                matched,
            )
            self._count = max(0, self._count - len(matched))
            return matched

    def has_unconfirmed_expired(self) -> bool:
        with self._lock:
            if self._conn is None:
                return False
            return (
                self._conn.execute(
                    "SELECT 1 FROM candidates WHERE expired = 1 AND confirmed = 0 "
                    "LIMIT 1"
                ).fetchone()
                is not None
            )

    def pop_expired(self, *, limit: int = 500) -> list[str]:
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT key FROM candidates WHERE expired = 1 LIMIT ?",
                (limit,),
            ).fetchall()
            keys = [row[0] for row in rows]
            if keys:
                placeholders = ",".join("?" for _ in keys)
                self._conn.execute(
                    f"DELETE FROM candidates WHERE key IN ({placeholders})",
                    keys,
                )
                self._count = max(0, self._count - len(keys))
            return keys

    def clear(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.execute("DELETE FROM candidates")
            self._count = 0


def _consume_task_error(task: asyncio.Task[Any]) -> None:
    if task.cancelled():
        return
    with suppress(BaseException):
        task.exception()


async def _close_candidates_async(
    candidates: _CandidateStore,
    *,
    wait_for_thread: bool = False,
) -> None:
    """在工作线程关闭索引，正常路径有总时限，取消/异常路径也有硬上界。"""
    task = asyncio.create_task(asyncio.to_thread(candidates.close))
    loop = asyncio.get_running_loop()
    timeout = _candidate_close_timeout()
    deadline = loop.time() + timeout
    hard_deadline = deadline + timeout
    interrupted: asyncio.CancelledError | None = None
    timed_out = False
    while not task.done():
        now = loop.time()
        remaining = deadline - now
        if remaining <= 0 and interrupted is None and not wait_for_thread:
            timed_out = True
            break
        hard_remaining = hard_deadline - now
        if hard_remaining <= 0:
            timed_out = True
            break
        wait_for = min(remaining, 5.0) if remaining > 0 else min(hard_remaining, 5.0)
        if wait_for <= 0:
            timed_out = True
            break
        try:
            await asyncio.wait({task}, timeout=wait_for)
        except asyncio.CancelledError as exc:
            interrupted = exc
            continue
    if timed_out:
        error: BaseException | None = TimeoutError("candidate index close timed out")
        if not task.done():
            # 不取消包装任务：同步关闭线程无法被 asyncio 取消，让它自然完成。
            task.add_done_callback(_consume_task_error)
    elif task.cancelled():
        error = asyncio.CancelledError()
    else:
        error = task.exception()
    if interrupted is not None:
        if error is not None:
            raise interrupted from error
        raise interrupted
    if error is not None:
        raise error


@dataclass(slots=True)
class _ActiveChat:
    chat_id: str
    job_ids: set[str]
    candidates: _CandidateStore
    evidence_by_job: dict[str, str] = field(default_factory=dict)
    pending_candidates: list[tuple[str, bool, bool]] = field(default_factory=list)


def _feed_active_chat(
    state: _ActiveChat,
    row: Any,
    *,
    max_sends: int,
) -> bool:
    """吸收一行旧发送，返回普通过期行是否可立即删除。"""
    key = row["key"]
    round_id = row["round_id"]
    expired = bool(row["expired"])
    role = classify_legacy_mark(
        state.chat_id, state.job_ids, round_id, key, max_sends=max_sends
    )
    if role == "direct":
        state.evidence_by_job.setdefault(round_id, key)
        return False
    if role == "ordinary":
        return expired
    confirmed = bool(row["delivered"]) or row["message_id"] is not None
    state.pending_candidates.append((key, expired, confirmed))
    return False


async def _flush_candidates(state: _ActiveChat) -> None:
    if not state.pending_candidates:
        return
    pending = state.pending_candidates
    state.pending_candidates = []
    await asyncio.to_thread(state.candidates.add_candidates, pending)


def _match_key_chunk(
    store: _CandidateStore,
    chat_id: str,
    job_id: str,
    start: int,
    end: int,
) -> list[str]:
    keys = [idempotency_key(chat_id, job_id, index) for index in range(start, end)]
    return store.take_matching(keys)


async def _match_active_candidates(state: _ActiveChat) -> None:
    """按稳定作业 ID 枚举键并从磁盘候选索引中取出命中项。"""
    if state.candidates.empty():
        return
    cap = LEGACY_INDEX_SEARCH_CAP
    chunk = 512
    for job_id in sorted(state.job_ids):
        anchor = state.evidence_by_job.get(job_id)
        for start in range(0, cap + 1, chunk):
            end = min(start + chunk, cap + 1)
            matched = await asyncio.to_thread(
                _match_key_chunk, state.candidates, state.chat_id, job_id, start, end
            )
            if matched and anchor is None:
                anchor = min(matched)
            if state.candidates.empty():
                break
        if anchor is not None:
            state.evidence_by_job.setdefault(job_id, anchor)
        if state.candidates.empty():
            break


async def _finish_active_chat(
    db: Database, state: _ActiveChat, cutoff: datetime
) -> int:
    """匹配候选证据，标记不确定作业并删除未命中的过期候选。"""
    await _flush_candidates(state)
    await _match_active_candidates(state)
    if (
        await asyncio.to_thread(state.candidates.has_unconfirmed_expired)
        and state.evidence_by_job
    ):
        await _commit_active_chat(
            db,
            state.chat_id,
            list(state.evidence_by_job),
            state.evidence_by_job,
        )
    removed = 0
    batches = 0
    while True:
        keys = await asyncio.to_thread(state.candidates.pop_expired, limit=500)
        if not keys:
            break
        removed += await _delete_legacy_batch(db, cutoff, keys)
        batches += 1
        if batches % _GC_COLLECT_BATCHES == 0:
            # 周期性回收异步会话循环引用，避免每批都触发全解释器 GC。
            await asyncio.to_thread(gc.collect, 0)
    await asyncio.to_thread(state.candidates.clear)
    return removed


async def _commit_active_chat(
    db: Database,
    chat_id: str,
    uncertain_jobs: list[str],
    evidence_by_job: dict[str, str],
) -> None:
    async with db.transaction() as s:
        active = {
            row[0]
            for row in (
                await s.execute(
                    select(scheduled_job_t.c.id)
                    .where(scheduled_job_t.c.chat_id == chat_id)
                    .where(scheduled_job_t.c.state.in_(("pending", "claimed")))
                )
            ).all()
        }
        jobs = [job_id for job_id in uncertain_jobs if job_id in active]
        if not jobs:
            return
        keys = [evidence_by_job[job_id] for job_id in jobs]
        present = {
            row[0]
            for row in (
                await s.execute(select(sent_t.c.key).where(sent_t.c.key.in_(keys)))
            ).all()
        }
        for job_id in jobs:
            if evidence_by_job[job_id] not in present:
                continue
            await _mark_job_uncertain(db, s, job_id, chat_id)


async def cleanup(db: Database, vectors, days: int = 30, *, max_sends: int = 4) -> int:
    cutoff = datetime.now(UTC) - timedelta(days=days)
    held = exists(
        select(1).where(
            hold_t.c.chat_id == archive_t.c.chat_id,
            hold_t.c.version == archive_t.c.hold_version,
        )
    )
    # 只清普通行与已解锁的迁入行；hold_version 仍等于会话当前版本的迁入行保留。
    dead = and_(
        archive_t.c.created_at < cutoff,
        or_(archive_t.c.hold_version.is_(None), ~held),
    )
    async with db.session() as s:
        archive_ids = [
            r[0] for r in (await s.execute(select(archive_t.c.id).where(dead))).all()
        ]
        active_jobs = (
            await s.execute(
                select(scheduled_job_t.c.id, scheduled_job_t.c.chat_id).where(
                    scheduled_job_t.c.state.in_(("pending", "claimed"))
                )
            )
        ).all()
        active_chat_jobs: dict[str, set[str]] = {}
        for job_id, chat_id in active_jobs:
            active_chat_jobs.setdefault(chat_id, set()).add(job_id)
    removed = 0

    candidates = _CandidateStore()
    primary_error: BaseException | None = None
    try:
        after_chat: str | None = None
        after_key: str | None = None
        current_chat: str | None = None
        active_state: _ActiveChat | None = None
        pending_delete: list[str] = []

        async def flush_delete() -> None:
            nonlocal pending_delete, removed
            if pending_delete:
                removed += await _delete_legacy_batch(db, cutoff, pending_delete)
                pending_delete = []

        async def flush_active() -> None:
            nonlocal active_state, removed
            if active_state is None:
                return
            state = active_state
            active_state = None
            removed += await _finish_active_chat(db, state, cutoff)

        while True:
            page = await _legacy_sent_page(db, cutoff, after_chat, after_key)
            if not page:
                break
            after_chat = page[-1]["chat_id"]
            after_key = page[-1]["key"]
            for row in page:
                chat_id = row["chat_id"]
                if current_chat != chat_id:
                    await flush_active()
                    current_chat = chat_id
                if chat_id in active_chat_jobs:
                    state = active_state
                    if state is None:
                        state = _ActiveChat(
                            chat_id,
                            active_chat_jobs[chat_id],
                            candidates,
                        )
                        active_state = state
                    if _feed_active_chat(
                        state,
                        row,
                        max_sends=max_sends,
                    ):
                        pending_delete.append(row["key"])
                elif bool(row["expired"]):
                    pending_delete.append(row["key"])
                if len(pending_delete) >= 500:
                    await flush_delete()
            if active_state is not None:
                await _flush_candidates(active_state)
            await asyncio.sleep(0)
        await flush_active()
        await flush_delete()

        async with db.transaction() as s:
            active_job_subq = select(scheduled_job_t.c.id).where(
                scheduled_job_t.c.state.in_(("pending", "claimed"))
            )
            for table in CLEAN_TABLES:
                if table.name == "sent":
                    result = cast(
                        "CursorResult[Any]",
                        await s.execute(
                            delete(sent_t)
                            .where(sent_t.c.created_at < cutoff)
                            .where(sent_t.c.job_id.is_not(None))
                            .where(~sent_t.c.job_id.in_(active_job_subq))
                        ),
                    )
                    removed += result.rowcount or 0
                    continue
                stmt = delete(table).where(table.c.created_at < cutoff)
                if table.name == "delegate_task":
                    # 运行中、待回投及待记账补偿的委托行尚未履约，定期清理
                    # 只删已无待办事项的旧终态行。
                    pending_retry = or_(
                        table.c.state.in_(("running", "callback_pending")),
                        pending_cost_clause(table),
                    )
                    stmt = stmt.where(~pending_retry)
                if table.name in {"job_completion", "job_recovery"}:
                    stmt = stmt.where(
                        ~and_(
                            table.c.job_id.is_not(None),
                            table.c.job_id.in_(active_job_subq),
                        )
                    )
                result = cast("CursorResult[Any]", await s.execute(stmt))
                removed += result.rowcount or 0
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(scheduled_job_t)
                    .where(scheduled_job_t.c.created_at < cutoff)
                    .where(scheduled_job_t.c.state.in_(("done", "cancelled")))
                ),
            )
            removed += result.rowcount or 0
            preserve_recovery = and_(
                audit_t.c.kind.in_((JOURNAL_KIND, JOB_STARTED_KIND)),
                audit_t.c.payload["job_id"].as_string().in_(active_job_subq),
            )
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(audit_t)
                    .where(audit_t.c.ts < cutoff)
                    .where(~preserve_recovery)
                ),
            )
            removed += result.rowcount or 0
            result = cast(
                "CursorResult[Any]",
                await s.execute(delete(archive_t).where(dead)),
            )
            removed += result.rowcount or 0
        for point in archive_ids:
            await vectors.delete("checkpoint", point)
        return removed
    except BaseException as body_error:
        primary_error = body_error
        raise
    finally:
        try:
            await _close_candidates_async(
                candidates, wait_for_thread=primary_error is not None
            )
        except BaseException as close_error:
            if primary_error is not None:
                note = (
                    "candidate index close also failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
                with suppress(Exception):
                    primary_error.add_note(note)
                logger.warning(
                    "cleanup candidate index close failed after cleanup error: %s",
                    note,
                )
            else:
                raise
