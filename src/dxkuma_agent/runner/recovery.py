"""启动恢复：悬挂回合标失败并留注记。"""

from __future__ import annotations

import logging
import uuid
from collections import Counter
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import or_, select
from sqlalchemy.engine import CursorResult

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.memory.commit import CommitPayload, EventEntry, Sensitivity
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.runner.retention import persists, retention_from
from dxkuma_agent.runner.state import TriggerKind
from dxkuma_agent.storage.archive import (
    ArchiveEntry,
    archive_entry_ids,
    entry_ordinals,
    write_archive,
)
from dxkuma_agent.storage.audit import scrub_round_transcript as scrub_ack_transcript
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.retention_cleanup import (
    delete_side_effects,
    ensure_round_decision_kept,
    round_ephemeral_cleaned,
    round_side_effect_ids,
)
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.tables import action as action_t
from dxkuma_agent.storage.tables import alias as alias_t
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import event as event_t
from dxkuma_agent.storage.tables import fact as fact_t
from dxkuma_agent.storage.tables import knowledge as knowledge_t
from dxkuma_agent.storage.tables import relation as relation_t
from dxkuma_agent.storage.tables import round as round_t
from dxkuma_agent.storage.tables import sent as sent_t

_CORE_ROUND_TABLES = (event_t, fact_t, relation_t, alias_t, knowledge_t, action_t)
logger = logging.getLogger(__name__)


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


async def _recover_round(
    db: Database,
    audit: AuditSink | None,
    round_id: str,
    chat_id: str,
    *,
    audit_event: bool = True,
    max_pending: int | None = None,
) -> int:
    async with db.session() as s:
        round_row = (
            (
                await s.execute(
                    select(round_t.c.created_at, round_t.c.trigger).where(
                        round_t.c.id == round_id
                    )
                )
            )
            .mappings()
            .first()
        )
        audit_rows = (
            (
                await s.execute(
                    select(audit_t.c.kind, audit_t.c.payload)
                    .where(
                        audit_t.c.kind.in_(
                            ("round_ack", "round_transcript", "round_input")
                        )
                    )
                    .where(
                        or_(
                            audit_t.c.chat_id == chat_id,
                            audit_t.c.payload["chat_id"].as_string() == chat_id,
                        )
                    )
                    .order_by(audit_t.c.ts, audit_t.c.id)
                )
            )
            .mappings()
            .all()
        )
        sent_rows = (
            (
                await s.execute(
                    select(sent_t)
                    .where(sent_t.c.round_id == round_id)
                    .where(sent_t.c.delivered.is_(True))
                    .order_by(sent_t.c.created_at, sent_t.c.key)
                )
            )
            .mappings()
            .all()
        )
    created_at = (
        _utc(round_row["created_at"]) if round_row is not None else datetime.now(UTC)
    )
    trigger: TriggerKind | None = None
    if round_row is not None:
        try:
            trigger = TriggerKind(str(round_row["trigger"]))
        except ValueError:
            trigger = None
    transcript: list[dict] = []
    forget_version: int | None = None
    retention_value: object = None
    for row in audit_rows:
        payload = row["payload"] or {}
        if (
            not isinstance(payload, dict)
            or str(payload.get("round_id", "")) != round_id
        ):
            continue
        if row["kind"] == "round_ack":
            if payload.get("forget_version") is not None:
                try:
                    forget_version = int(payload["forget_version"])
                except TypeError, ValueError:
                    forget_version = None
            if payload.get("retention") is not None:
                retention_value = payload.get("retention")
        events = payload.get("transcript") or payload.get("events")
        if isinstance(events, list) and not transcript:
            transcript = [item for item in events if isinstance(item, dict)]
    retention = retention_from(retention_value, trigger)
    if not persists(retention, bool(sent_rows)):
        side_effect_ids = await round_side_effect_ids(db, round_id, chat_id)
        await delete_side_effects(db, chat_id, side_effect_ids)
        if audit is not None:
            scrub = getattr(audit, "scrub_transcript", None)
            if callable(scrub):
                await scrub(round_id, chat_id)
            else:
                async with db.session() as s:
                    await scrub_ack_transcript(s, round_id, chat_id)
        else:
            async with db.session() as s:
                await scrub_ack_transcript(s, round_id, chat_id)
        if audit_event and audit is not None:
            await audit.write(
                "ingest_recovered",
                round_id=round_id,
                chat_id=chat_id,
                events=0,
                archived=0,
                ephemeral_dropped=True,
            )
        return 0
    entries: list[ArchiveEntry] = []
    user_lines: list[str] = []
    participants: list[str] = []
    seq = 0
    for item in transcript:
        if item.get("synthetic") or item.get("is_bot"):
            continue
        text = str(item.get("text") or "").strip()
        if not text:
            continue
        sender_id = str(item.get("sender_id") or "")
        sender_name = str(item.get("sender_name") or "")
        raw_at = item.get("at")
        occurred = created_at
        if isinstance(raw_at, int | float | str):
            try:
                occurred = datetime.fromtimestamp(float(raw_at), UTC)
            except TypeError, ValueError, OverflowError:
                occurred = created_at
        entries.append(
            ArchiveEntry(
                chat_id=chat_id,
                role="user",
                content=text,
                occurred_at=occurred,
                sender_id=sender_id or None,
                round_id=round_id,
                kind="turn",
                seq=seq,
            )
        )
        seq += 1
        user_lines.append(
            f"{sender_name or sender_id or '用户'}：{text}"
            if sender_name or sender_id
            else text
        )
        if sender_id and sender_id not in participants:
            participants.append(sender_id)
    for item in sent_rows:
        text = str(item.get("content") or "").strip()
        if not text:
            continue
        at_raw = item.get("created_at")
        occurred = _utc(at_raw) if isinstance(at_raw, datetime) else created_at
        entries.append(
            ArchiveEntry(
                chat_id=chat_id,
                role="assistant",
                content=text,
                occurred_at=occurred,
                round_id=round_id,
                kind="sent",
                seq=seq,
            )
        )
        seq += 1
        user_lines.append(f"我：{text}")
    if not participants:
        try:
            participants = [ChatKey.parse(chat_id).native_id]
        except ValueError:
            participants = [chat_id]
    committed = 0
    speaker_id = next(
        (
            str(item.get("sender_id"))
            for item in reversed(transcript)
            if item.get("sender_id") and not item.get("synthetic")
        ),
        None,
    )
    version_for_archive = forget_version
    stale_forgotten = False
    async with db.transaction() as s:
        current_forget = await lock_forget_version(db, s, chat_id)
        if forget_version is not None and current_forget != forget_version:
            version_for_archive = forget_version
            stale_forgotten = True
            # 遗忘已推进：旧 ACK 正文即使早先独立提交并跨重启留存，也在此
            # 与核心记忆裁决同一事务内擦除，避免恢复后重新可导出。
            await scrub_ack_transcript(s, round_id, chat_id)
        else:
            version_for_archive = forget_version
            event_id = uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-recovery:{round_id}").hex
            core_committed = False
            for table in _CORE_ROUND_TABLES:
                found = (
                    await s.execute(
                        select(table.c.id).where(table.c.round_id == round_id).limit(1)
                    )
                ).first()
                if found is not None:
                    core_committed = True
                    break
            existing = (
                await s.execute(select(event_t.c.id).where(event_t.c.id == event_id))
            ).first()
            if not core_committed and existing is None and user_lines:
                payload = CommitPayload(
                    events=[
                        EventEntry(
                            id=event_id,
                            participants=participants,
                            description="\n".join(user_lines),
                            occurred_at=created_at,
                            importance=4,
                            sensitivity=Sensitivity.NORMAL,
                            source_chat_id=chat_id,
                        )
                    ]
                )
                await write_commit(
                    db,
                    payload,
                    chat_id,
                    round_id=round_id,
                    speaker_id=speaker_id,
                    session=s,
                )
                committed = 1
    archived_count = 0
    if entries and not stale_forgotten:
        async with db.session() as s:
            existing_rows = (
                (
                    await s.execute(
                        select(
                            archive_t.c.id,
                            archive_t.c.role,
                            archive_t.c.kind,
                            archive_t.c.sender_id,
                            archive_t.c.content,
                        ).where(archive_t.c.round_id == round_id)
                    )
                )
                .mappings()
                .all()
            )

        def _key(role: object, kind: object, sender: object, content: object):
            sender_value = str(sender) if sender else None
            return (str(role), str(kind), sender_value, str(content))

        full_ids = archive_entry_ids(entries)
        full_ordinals = entry_ordinals(entries)
        deterministic_ids = {
            row_id for row_id, deterministic in full_ids if deterministic
        }
        existing_ids = {str(row["id"]) for row in existing_rows}
        # 旧随机身份行仍按内容计数兼容；新确定性身份必须精确命中同一时序。
        remaining = Counter(
            _key(row["role"], row["kind"], row["sender_id"], row["content"])
            for row in existing_rows
            if str(row["id"]) not in deterministic_ids
        )
        missing: list[ArchiveEntry] = []
        missing_ordinals: list[int] = []
        for index, (entry, (row_id, deterministic)) in enumerate(
            zip(entries, full_ids, strict=True)
        ):
            if deterministic and row_id in existing_ids:
                continue
            key = _key(entry.role, entry.kind, entry.sender_id, entry.content)
            if remaining[key] > 0:
                remaining[key] -= 1
                continue
            missing.append(entry)
            missing_ordinals.append(full_ordinals[index])
        if missing:
            archived_count = await write_archive(
                db,
                missing,
                forget_version=version_for_archive,
                ordinals=missing_ordinals,
            )
            if archived_count < len(missing):
                # 并发恢复可能已替本次写入同一确定性事实：本次新增数为 0，
                # 但只要缺失身份都已存在，补写目标就已完成。
                missing_ids = {
                    row_id
                    for row_id, deterministic in archive_entry_ids(
                        missing, ordinals=missing_ordinals
                    )
                    if deterministic
                }
                present = False
                if len(missing_ids) == len(missing):
                    async with db.session() as s:
                        found = (
                            (
                                await s.execute(
                                    select(archive_t.c.id).where(
                                        archive_t.c.id.in_(sorted(missing_ids))
                                    )
                                )
                            )
                            .scalars()
                            .all()
                        )
                    present = len(found) == len(missing_ids)
                if not present:
                    if audit_event and audit is not None:
                        await audit.write(
                            "ingest_recovered",
                            round_id=round_id,
                            chat_id=chat_id,
                            events=committed,
                            archived=archived_count,
                            incomplete=True,
                        )
                    raise RuntimeError("archive incomplete")
    # 已交付事实已恢复（即使只读归档/记忆），保留决定必须同步收敛，
    # 否则合法 Callback/Intent 会被 pending 来源谓词永久挡住。
    await ensure_round_decision_kept(db, round_id, chat_id, max_pending=max_pending)
    if audit_event and audit is not None:
        await audit.write(
            "ingest_recovered",
            round_id=round_id,
            chat_id=chat_id,
            events=committed,
            archived=archived_count,
        )
    return committed


async def recover_round_ingest(
    db: Database,
    audit: AuditSink | None,
    round_id: str,
    chat_id: str,
    *,
    write_audit: bool = True,
    max_pending: int | None = None,
) -> int:
    """从审计转录补写一次普通回合的记忆/归档；幂等，可安全重试。"""
    return await _recover_round(
        db,
        audit,
        round_id,
        chat_id,
        audit_event=write_audit,
        max_pending=max_pending,
    )


async def consume_ingest_jobs(
    db: Database,
    audit: AuditSink,
    *,
    limit: int = 100,
    max_pending: int | None = None,
) -> int:
    jobs = SqlIngestJobs(db)
    processed = 0
    seen: set[str] = set()
    while True:
        batch = await jobs.pending(limit, exclude=seen)
        if not batch:
            break
        for job in batch:
            seen.add(str(job["id"]))
            try:
                await recover_round_ingest(
                    db,
                    audit,
                    str(job["round_id"]),
                    str(job["chat_id"]),
                    max_pending=max_pending,
                )
                await jobs.mark_ingested(str(job["id"]))
                processed += 1
            except Exception as exc:
                await jobs.mark_failed(str(job["id"]), type(exc).__name__)
                await audit.write(
                    "ingest_failed",
                    round_id=job["round_id"],
                    chat_id=job["chat_id"],
                    error_type=type(exc).__name__,
                )
        if len(batch) < limit:
            break
    return processed


async def recover_stale(
    db: Database,
    audit: AuditSink,
    *,
    minutes: int = 10,
    max_pending: int | None = None,
) -> int:
    rows = await SqlRoundStore(db).stale(minutes)
    jobs = SqlIngestJobs(db)
    claimed: list[tuple[str, str]] = []
    for round_id, chat_id in rows:
        now = datetime.now(UTC)
        try:
            # 认领与持久恢复载体同一事务：ingest 登记失败则回合状态回滚，
            # 仍保持过期租约，下一轮扫描可以重新认领，不会留下无恢复任务的 failed。
            async with db.transaction() as s:
                result = cast(
                    "CursorResult[Any]",
                    await s.execute(
                        round_t.update()
                        .where(round_t.c.id == round_id)
                        .where(round_t.c.state.in_(["queued", "running"]))
                        .where(
                            or_(
                                round_t.c.lease_until.is_(None),
                                round_t.c.lease_until <= now,
                            )
                        )
                        .values(
                            state="failed",
                            closed_at=now,
                            owner_id=None,
                            lease_until=None,
                        )
                    ),
                )
                if not result.rowcount:
                    continue
                await jobs.enqueue(round_id, chat_id, "stale_round", session=s)
        except Exception:
            logger.warning(
                "stale round recovery failed: round_id=%s", round_id, exc_info=True
            )
            continue
        claimed.append((round_id, chat_id))
        await audit.write("round_recovered", round_id=round_id, chat_id=chat_id)
    await consume_ingest_jobs(db, audit, max_pending=max_pending)
    return len(claimed)


async def recover_delegates(
    db: Database,
    audit: AuditSink,
    *,
    now: datetime | None = None,
    max_pending: int = 0,
) -> int:
    """只接管租约已失效的 running 委托，不打断其他实例上的有效执行。"""
    store = SqlDelegate(db)
    at = now or datetime.now(UTC)
    rows = await store.stale_running(at)
    recovered = 0
    for row in rows:
        async with db.transaction() as session:
            await store.lock_chat_forget(row["chat_id"], session=session)
            changed = await store.finish(
                row["id"],
                state="interrupted",
                result=None,
                require_stale=True,
                now=at,
                session=session,
            )
        if not changed:
            continue
        recovered += 1
        await audit.write(
            "delegate_recovered", task_id=row["id"], chat_id=row["chat_id"]
        )
    callbacks = SqlCallbacks(db)
    for row in await store.pending_callbacks():
        content = row.get("result") or "（没有产出结果）"
        try:
            async with db.transaction() as session:
                await store.lock_chat_forget(row["chat_id"], session=session)
                current = await store.lock_row(row["id"], session=session)
                if current is None or current.get("state") != "callback_pending":
                    continue
                origin_round_id = current.get("origin_round_id")
                if origin_round_id and await round_ephemeral_cleaned(
                    session, str(origin_round_id)
                ):
                    await store.cancel_pending_callback(row["id"], session=session)
                    await store.scrub_content(row["id"], session=session)
                    continue
                changed = await store.complete_pending_callback(
                    row["id"], session=session
                )
                if changed:
                    await callbacks.add_capped(
                        row["chat_id"],
                        content=content,
                        max_pending=max_pending,
                        meta={"execution_generation": row["id"]},
                        origin_round_id=origin_round_id,
                        session=session,
                    )
        except Exception:
            continue
        recovered += 1
        await audit.write(
            "delegate_callback_recovered", task_id=row["id"], chat_id=row["chat_id"]
        )
    return recovered
