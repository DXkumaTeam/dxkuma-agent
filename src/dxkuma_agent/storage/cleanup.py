"""忘记我 / 30 天清理。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, and_, delete, exists, or_, select, update

from dxkuma_agent.memory.sent_log import is_ordinary_legacy_key
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.job_outcomes import JOB_STARTED_KIND, JOURNAL_KIND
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
    chat_forget as chat_forget_t,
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
    sticker_t,
    delegate_t,
    attempt_t,
    unanswered_t,
)
# per-chat 状态没有 created_at，只在 /forget 时按 chat 清。
FORGET_STATE_TABLES = (offset_t, learning_t, hold_t)


async def forget_version(db: Database, chat_id: str) -> int:
    async with db.session() as s:
        version = (
            await s.execute(
                select(chat_forget_t.c.version).where(
                    chat_forget_t.c.chat_id == chat_id
                )
            )
        ).scalar_one_or_none()
    return int(version or 0)


async def forget_chat(db: Database, vectors, chat_id: str) -> dict[str, int]:
    async with db.session() as s:
        version = (
            await s.execute(
                select(chat_forget_t.c.version)
                .where(chat_forget_t.c.chat_id == chat_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if version is None:
            await s.execute(
                chat_forget_t.insert().values(
                    chat_id=chat_id, version=1, updated_at=datetime.now(UTC)
                )
            )
        else:
            await s.execute(
                update(chat_forget_t)
                .where(chat_forget_t.c.chat_id == chat_id)
                .values(version=int(version) + 1, updated_at=datetime.now(UTC))
            )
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
        active_job_subq = select(scheduled_job_t.c.id).where(
            scheduled_job_t.c.state.in_(("pending", "claimed"))
        )
        legacy_delete_keys: list[str] = []
        if active_chat_jobs:
            legacy_rows = (
                (
                    await s.execute(
                        select(sent_t.c.key, sent_t.c.chat_id, sent_t.c.round_id)
                        .where(sent_t.c.job_id.is_(None))
                        .where(sent_t.c.created_at < cutoff)
                    )
                )
                .mappings()
                .all()
            )
            for row in legacy_rows:
                jobs = active_chat_jobs.get(row["chat_id"])
                if jobs and (
                    row["round_id"] in jobs
                    or not is_ordinary_legacy_key(
                        row["chat_id"],
                        row["round_id"],
                        row["key"],
                        max_sends=max_sends,
                    )
                ):
                    continue
                legacy_delete_keys.append(row["key"])
        removed = 0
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
                if active_chat_jobs:
                    for start in range(0, len(legacy_delete_keys), 500):
                        batch = legacy_delete_keys[start : start + 500]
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
                else:
                    result = cast(
                        "CursorResult[Any]",
                        await s.execute(
                            delete(sent_t)
                            .where(sent_t.c.created_at < cutoff)
                            .where(sent_t.c.job_id.is_(None))
                        ),
                    )
                    removed += result.rowcount or 0
                continue
            stmt = delete(table).where(table.c.created_at < cutoff)
            if table.name == "job_completion":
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
