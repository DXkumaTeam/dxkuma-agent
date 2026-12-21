"""忘记我 / 30 天清理。"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, and_, delete, exists, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.memory.sent_log import (
    LEGACY_INDEX_SEARCH_CAP,
    idempotency_key,
    is_ordinary_legacy_key,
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
                changes["round_id"] = completion.get("round_id") or recovery.get(
                    "journal_round_id"
                )
                changes["payload"] = recovery.get("journal_payload")
                changes["senders"] = recovery.get("journal_senders")
                changes["profiles"] = recovery.get("journal_profiles")
                if (
                    completion.get("forget_version") is None
                    and recovery.get("journal_forget_version") is not None
                ):
                    changes["forget_version"] = recovery.get("journal_forget_version")
        elif outcome == "uncertain":
            if (
                completion.get("payload") is None
                and has_journal
                and recovery is not None
            ):
                changes.update(
                    outcome="pending",
                    pending_outcome="uncertain",
                    round_id=(
                        completion.get("round_id") or recovery.get("journal_round_id")
                    ),
                    payload=recovery.get("journal_payload"),
                    senders=recovery.get("journal_senders"),
                    profiles=recovery.get("journal_profiles"),
                )
                if (
                    completion.get("forget_version") is None
                    and recovery.get("journal_forget_version") is not None
                ):
                    changes["forget_version"] = recovery.get("journal_forget_version")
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


async def _decide_active_chat(
    chat_id: str,
    jobs: set[str],
    rows: list[Any],
    *,
    max_sends: int,
) -> tuple[list[str], list[str], dict[str, str]]:
    """按该 chat 全部现存旧发送证据计算删除键与需持久化的不确定作业。"""
    wanted: set[str] = set()
    expired_wanted: set[str] = set()
    unconfirmed_expired_wanted: set[str] = set()
    delete_keys: list[str] = []
    anchors: dict[str, str] = {}
    for row in rows:
        key = row["key"]
        round_id = row["round_id"]
        expired = bool(row["expired"])
        confirmed = bool(row["delivered"]) or row["message_id"] is not None
        if round_id in jobs:
            anchors.setdefault(round_id, key)
            continue
        if is_ordinary_legacy_key(chat_id, round_id, key, max_sends=max_sends):
            if expired:
                delete_keys.append(key)
            continue
        wanted.add(key)
        if expired:
            expired_wanted.add(key)
            if not confirmed:
                unconfirmed_expired_wanted.add(key)
    if wanted:
        for job_id in jobs:
            if not wanted:
                break
            for start in range(0, LEGACY_INDEX_SEARCH_CAP + 1, 4096):
                end = min(start + 4096, LEGACY_INDEX_SEARCH_CAP + 1)
                for index in range(start, end):
                    candidate = idempotency_key(chat_id, job_id, index)
                    if candidate in wanted:
                        wanted.discard(candidate)
                        expired_wanted.discard(candidate)
                        unconfirmed_expired_wanted.discard(candidate)
                        anchors.setdefault(job_id, candidate)
                await asyncio.sleep(0)
                if not wanted:
                    break
    uncertain_jobs = list(anchors) if unconfirmed_expired_wanted and anchors else []
    delete_keys.extend(sorted(expired_wanted))
    return delete_keys, uncertain_jobs, anchors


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
    current_rows: list[Any] = []
    pending_delete: list[str] = []

    async def flush_delete() -> None:
        nonlocal pending_delete, removed
        if pending_delete:
            removed += await _delete_legacy_batch(db, cutoff, pending_delete)
            pending_delete = []

    async def flush_current() -> None:
        nonlocal current_chat, current_rows, removed
        if current_chat is None:
            return
        if current_chat in active_chat_jobs:
            delete_keys, uncertain_jobs, anchors = await _decide_active_chat(
                current_chat,
                active_chat_jobs[current_chat],
                current_rows,
                max_sends=max_sends,
            )
            removed += await _commit_active_chat(
                db,
                current_chat,
                delete_keys,
                uncertain_jobs,
                anchors,
                cutoff,
            )
        current_chat = None
        current_rows = []

    while True:
        page = await _legacy_sent_page(db, cutoff, after_chat, after_key)
        if not page:
            break
        after_chat = page[-1]["chat_id"]
        after_key = page[-1]["key"]
        for row in page:
            chat_id = row["chat_id"]
            if current_chat is None:
                current_chat = chat_id
            elif chat_id != current_chat:
                await flush_current()
                current_chat = chat_id
            if current_chat in active_chat_jobs:
                current_rows.append(row)
            elif bool(row["expired"]):
                pending_delete.append(row["key"])
                if len(pending_delete) >= 500:
                    await flush_delete()
        await asyncio.sleep(0)
    await flush_current()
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
