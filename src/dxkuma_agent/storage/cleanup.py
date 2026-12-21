"""忘记我 / 30 天清理。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, and_, delete, exists, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.memory.sent_log import (
    LEGACY_INDEX_SEARCH_CAP,
    classify_legacy_mark,
    match_legacy_keys,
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
    job_completion as completion_t,
)
from dxkuma_agent.storage.tables import (
    job_recovery as recovery_t,
)
from dxkuma_agent.storage.tables import (
    learned_sticker as sticker_t,
)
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

SHORT_TABLES = (
    sent_t,
    action_t,
    round_t,
    decision_t,
    ingest_t,
    audit_t,
    cost_t,
    callback_t,
    completion_t,
    recovery_t,
    scheduled_job_t,
    sticker_t,
    delegate_t,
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
            result = cast(
                "CursorResult[Any]",
                await s.execute(delete(table).where(table.c.chat_id == chat_id)),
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


@dataclass(slots=True)
class _ActiveChat:
    chat_id: str
    wanted: set[str] = field(default_factory=set)
    expired_wanted: dict[str, bool] = field(default_factory=dict)
    anchors: dict[str, str] = field(default_factory=dict)


def _feed_active_chat(
    state: _ActiveChat,
    jobs: set[str],
    row: Any,
    *,
    max_sends: int,
) -> bool:
    """吸收一行旧发送，返回该行是否为可立即删除的普通过期行。"""
    key = row["key"]
    round_id = row["round_id"]
    expired = bool(row["expired"])
    role = classify_legacy_mark(state.chat_id, jobs, round_id, key, max_sends=max_sends)
    if role == "direct":
        state.anchors.setdefault(round_id, key)
        return False
    if role == "ordinary":
        return expired
    state.wanted.add(key)
    if expired:
        confirmed = bool(row["delivered"]) or row["message_id"] is not None
        state.expired_wanted[key] = confirmed
    return False


async def _finish_active_chat(
    db: Database,
    state: _ActiveChat,
    jobs: set[str],
    cutoff: datetime,
) -> int:
    """按该 chat 全部现存旧发送证据计算删除键与需持久化的不确定作业。"""
    if state.wanted:
        for job_id in jobs:
            if not state.wanted:
                break
            matched = await match_legacy_keys(
                state.chat_id,
                job_id,
                state.wanted,
                cap=LEGACY_INDEX_SEARCH_CAP,
            )
            for key in matched:
                state.expired_wanted.pop(key, None)
                state.anchors.setdefault(job_id, key)
    uncertain_jobs = (
        list(state.anchors)
        if state.expired_wanted
        and any(not confirmed for confirmed in state.expired_wanted.values())
        and state.anchors
        else []
    )
    delete_keys = sorted(state.expired_wanted)
    return await _commit_active_chat(
        db,
        state.chat_id,
        delete_keys,
        uncertain_jobs,
        state.anchors,
        cutoff,
    )


async def _commit_active_chat(
    db: Database,
    chat_id: str,
    delete_keys: list[str],
    uncertain_jobs: list[str],
    anchors: dict[str, str],
    cutoff: datetime,
) -> int:
    removed = 0
    if uncertain_jobs:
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
            if jobs:
                keys = [anchors[job_id] for job_id in jobs]
                present = {
                    row[0]
                    for row in (
                        await s.execute(
                            select(sent_t.c.key).where(sent_t.c.key.in_(keys))
                        )
                    ).all()
                }
                for job_id in jobs:
                    if anchors[job_id] not in present:
                        continue
                    await _mark_job_uncertain(db, s, job_id, chat_id)
    if delete_keys:
        removed += await _delete_legacy_batch(db, cutoff, delete_keys)
    return removed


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
        removed += await _finish_active_chat(
            db,
            state,
            active_chat_jobs[state.chat_id],
            cutoff,
        )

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
                    state = _ActiveChat(chat_id)
                    active_state = state
                if _feed_active_chat(
                    state,
                    active_chat_jobs[chat_id],
                    row,
                    max_sends=max_sends,
                ):
                    pending_delete.append(row["key"])
            elif bool(row["expired"]):
                pending_delete.append(row["key"])
            if len(pending_delete) >= 500:
                await flush_delete()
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
                delete(audit_t).where(audit_t.c.ts < cutoff).where(~preserve_recovery)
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
