"""第 23 轮复审回归：费用身份、副作用归属、租约/恢复、归档并发、embedding 与截止。"""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import nonebot
import pytest
import sqlalchemy as sa
from sqlalchemy import select, text, update

from dxkuma_agent.config import SETTINGS
from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
from dxkuma_agent.gating.pipeline import TriggerPath
from dxkuma_agent.memory.commit import CommitPayload, EventEntry, SentEntry
from dxkuma_agent.memory.embedding import embed_metered, report_tokens
from dxkuma_agent.memory.sent_log import InMemorySentLog
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.ops.audit_view import render_jsonl
from dxkuma_agent.ops.cost import render as render_cost
from dxkuma_agent.reflection.skills import SkillWriter
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner import recovery as recovery_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.dispatcher import Batch, Dispatcher
from dxkuma_agent.runner.recovery import (
    consume_ingest_jobs,
    recover_round_ingest,
    recover_stale,
)
from dxkuma_agent.runner.round_config import RoundConfig
from dxkuma_agent.runner.service import RoundService
from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.pending_cost_migration import record_legacy_gaps
from dxkuma_agent.storage.presence import SqlPresence
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.skills import SqlSkills
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import event as event_t
from dxkuma_agent.storage.tables import ingest_job as ingest_job_t
from dxkuma_agent.storage.tables import intent as intent_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import pending_cost_conflict as conflict_t
from dxkuma_agent.storage.tables import pending_cost_event as pending_event_t
from dxkuma_agent.storage.tables import pending_cost_meta as meta_t
from dxkuma_agent.storage.tables import round as round_t

try:
    nonebot.get_driver()
except ValueError:
    nonebot.init(driver="~none")


def event(chat_id: str = "c1", text: str = "hi") -> InboundEvent:
    return InboundEvent(
        message_id=f"m:{text}",
        chat=ChatKey("test", Scope.PRIVATE, chat_id),
        sender_id="u1",
        sender_name="u",
        text=text,
    )


class Committer:
    async def execute(self, round, events, tx, *args, **kwargs) -> None:
        key = await tx.send("hey")
        await tx.sent(key, "out1")
        await tx.commit(
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="hey",
                        occurred_at=datetime.now(UTC),
                    )
                ],
                sent=[
                    SentEntry(
                        message_id="out1",
                        content="hey",
                        chat_id=round.chat_id,
                        sent_at=datetime.now(UTC),
                    )
                ],
            )
        )


def make_service(
    executor,
    db: Database | None,
    audit,
    *,
    round_store=None,
    presence=None,
    sent_log=None,
    cost=None,
    embedder=None,
    vectors=None,
    memory=None,
    transport_for=None,
    rng=None,
    schedule=None,
    drive=None,
) -> RoundService:
    return RoundService(
        executor,
        sent_log or InMemorySentLog(),
        audit,
        max_sends=4,
        wall_seconds=5,
        concurrency=2,
        queue_limit=10,
        debounce_seconds=0,
        round_store=round_store,
        db=db,
        presence=presence,
        affect=None,
        schedule=schedule,
        rng=rng,
        drive=drive,
        cost=cost,
        embedder=embedder,
        vectors=vectors,
        memory=memory,
        transport_for=transport_for,
        config=RoundConfig(read_delay_base=0, embed_batch_limit=2),
    )


async def _task_token_sum(db: Database, task_id: str) -> int:
    async with db.session() as s:
        values = (
            (
                await s.execute(
                    select(cost_t.c.tokens)
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            )
            .scalars()
            .all()
        )
    return sum(int(value or 0) for value in values)


async def test_late_outbox_running_task_settles_once_after_restart(tmp_path) -> None:
    path = tmp_path / "late-running.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:
        task_id = await store.create("c", "仍在运行的任务")
        occurred = datetime.now(UTC)
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=6,
            chat_id="c",
            task_id=task_id,
            cost_key="base",
            occurred_at=occurred,
        )

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        writer = Delegator(store, SqlCallbacks(db), run, cost=cost)
        written = writer._write_outbox(
            "c",
            task_id,
            [
                {
                    "event_key": "late-delta",
                    "tokens": 9,
                    "cache_read": 0,
                    "cache_creation": 0,
                    "incurred_at": occurred,
                }
            ],
            occurred,
            charge_key="late",
        )
        assert written is not None

        fresh = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            run,
            cost=SqlCost(db),
            outbox_dir=str(writer._outbox_dir),
        )
        delegator_mod._UNPERSISTED_PENDING.clear()
        await fresh.flush_pending_callbacks("c")
        row = await store.by_id(task_id)
        pending = await store.pending_cost_entries(task_id=task_id)
        assert await _task_token_sum(db, task_id) == 15
        assert pending == []
        assert row is not None and row["state"] == "cancelled"
        assert not list(writer._outbox_dir.glob(f"{task_id}.late.*.json"))
    finally:
        await db.dispose()


async def test_late_outbox_clears_only_consumed_files_and_keeps_concurrent_delta(
    tmp_path,
) -> None:
    path = tmp_path / "late-concurrent.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    outbox = tmp_path / "outbox"
    try:
        task_id = await store.create("c", "已完成任务")
        await store.finish(task_id, state="done", result="ok")
        occurred = datetime.now(UTC)

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        first = Delegator(
            store, SqlCallbacks(db), run, cost=cost, outbox_dir=str(outbox)
        )
        assert (
            first._write_outbox(
                "c",
                task_id,
                [
                    {
                        "event_key": "seed",
                        "tokens": 9,
                        "cache_read": 0,
                        "cache_creation": 0,
                        "incurred_at": occurred,
                    }
                ],
                occurred,
                charge_key="late",
            )
            is not None
        )
        original_add = store.add_pending_cost
        injected = False

        async def add_and_write(task_id: str, **kwargs) -> bool:
            nonlocal injected
            ok = await original_add(task_id, **kwargs)
            if not injected:
                injected = True
                assert (
                    first._write_outbox(
                        "c",
                        task_id,
                        [
                            {
                                "event_key": "concurrent",
                                "tokens": 4,
                                "cache_read": 0,
                                "cache_creation": 0,
                                "incurred_at": occurred + timedelta(seconds=1),
                            }
                        ],
                        occurred + timedelta(seconds=1),
                        charge_key="late",
                    )
                    is not None
                )
            return ok

        store.add_pending_cost = add_and_write  # type: ignore[method-assign]
        await first.flush_pending_callbacks("c")
        remaining = list(outbox.glob(f"{task_id}.late.*.json"))
        assert len(remaining) == 1
        assert await _task_token_sum(db, task_id) == 9

        delegator_mod._UNPERSISTED_PENDING.clear()
        second = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        await second.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 13
        assert await store.pending_cost_entries(task_id=task_id) == []
        assert not list(outbox.glob(f"{task_id}.late.*.json"))
    finally:
        await db.dispose()


async def test_outbox_same_key_conflicting_payloads_are_both_preserved(
    tmp_path,
) -> None:
    path = tmp_path / "outbox-conflict.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    outbox = tmp_path / "outbox"
    try:
        task_id = await store.create("c", "冲突载荷")
        await store.finish(task_id, state="done", result="ok")
        occurred = datetime.now(UTC)

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(
            store, SqlCallbacks(db), run, cost=SqlCost(db), outbox_dir=str(outbox)
        )
        for tokens, at in ((9, occurred), (4, occurred + timedelta(seconds=1))):
            assert (
                delegator._write_outbox(
                    "c",
                    task_id,
                    [
                        {
                            "event_key": "same-key",
                            "tokens": tokens,
                            "cache_read": 0,
                            "cache_creation": 0,
                            "incurred_at": at,
                        }
                    ],
                    at,
                    charge_key="late",
                )
                is not None
            )
        await delegator.flush_pending_callbacks("c")
        # 同键不同金额保留两份证据为显式身份争议，不再自动相加成正式费用。
        assert await _task_token_sum(db, task_id) == 0
        entries = await store.pending_cost_entries(task_id=task_id)
        assert sum(int(entry["tokens"]) for entry in entries) == 13
        async with db.session() as s:
            conflicts = (
                (
                    await s.execute(
                        select(conflict_t.c.kind, conflict_t.c.event_key).where(
                            conflict_t.c.task_id == task_id
                        )
                    )
                )
                .mappings()
                .all()
            )
        assert {row["kind"] for row in conflicts} == {"event_identity_conflict"}
        assert len({row["event_key"] for row in conflicts}) == 2
        assert not list(outbox.glob(f"{task_id}.late.*.json"))
    finally:
        await db.dispose()


async def test_ephemeral_cleanup_keeps_other_connection_side_effects(tmp_path) -> None:
    path = tmp_path / "ephemeral-other.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    audit = SqlAudit(db)
    drive = SqlDrive(db)
    callbacks = SqlCallbacks(db)

    class SideEffects:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await drive.note_intent(
                round.chat_id, "OWN_INTENT", origin_round_id=round.id
            )
            await callbacks.add(
                round.chat_id,
                content="OWN_CALLBACK",
                fire_at=datetime.now(UTC) + timedelta(seconds=30),
                origin_round_id=round.id,
            )
            other_db = Database(dsn)
            try:
                await SqlDrive(other_db).note_intent(
                    round.chat_id, "OTHER_INTENT", origin_round_id="other-round"
                )
                await SqlCallbacks(other_db).add(
                    round.chat_id,
                    content="OTHER_CALLBACK",
                    fire_at=datetime.now(UTC) + timedelta(seconds=30),
                    origin_round_id="other-round",
                )
            finally:
                await other_db.dispose()
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    pres = SqlPresence(db)
    chat = event().chat
    await pres.bump_unlock(str(chat), events=30)
    svc = make_service(SideEffects(), db, audit, presence=pres)
    try:
        ev = event(text="EPHEMERAL_SECRET")
        await svc._run(
            Batch(str(chat), [ev]),
            chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            intents = (await s.execute(select(intent_t.c.content))).scalars().all()
            callbacks_left = (
                (await s.execute(select(callback_t.c.payload))).scalars().all()
            )
        contents = {str(item.get("content")) for item in callbacks_left}
        assert list(intents) == ["OTHER_INTENT"]
        assert contents == {"OTHER_CALLBACK"}
    finally:
        await svc.close()
        await db.dispose()


class _CancelScrubAudit(SqlAudit):
    def __init__(self, db: Database) -> None:
        super().__init__(db)
        self.cancelled = False

    async def scrub_transcript(self, round_id: str, chat_id: str) -> None:
        if not self.cancelled:
            self.cancelled = True
            raise asyncio.CancelledError()
        await super().scrub_transcript(round_id, chat_id)


async def test_ephemeral_cancelled_cleanup_leaves_pending_job_and_retry_scrubs(
    tmp_path,
) -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = _CancelScrubAudit(db)
    drive = SqlDrive(db)

    class SideEffects:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await drive.note_intent(
                round.chat_id, "SECRET_INTENT", origin_round_id=round.id
            )
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    pres = SqlPresence(db)
    chat = event().chat
    await pres.bump_unlock(str(chat), events=30)
    svc = make_service(
        SideEffects(), db, audit, presence=pres, round_store=SqlRoundStore(db)
    )
    try:
        ev = event(text="EPHEMERAL_SECRET")
        with pytest.raises(asyncio.CancelledError):
            await svc._run(
                Batch(str(chat), [ev]),
                chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.SLOW_INTERRUPT,
                skip_delay=True,
            )
        jobs = SqlIngestJobs(db)
        pending = await jobs.pending()
        async with db.session() as s:
            state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert state == "archived"
        assert len(pending) == 1
        assert pending[0]["state"] == "pending"
        assert pending[0]["attempts"] == 0
        ack_rows = await audit.recent(kind="round_ack", chat_id=str(chat))
        assert "EPHEMERAL_SECRET" in render_jsonl(ack_rows)

        assert await consume_ingest_jobs(db, audit) == 1
        assert await jobs.pending() == []
        ack_rows = await audit.recent(kind="round_ack", chat_id=str(chat))
        assert ack_rows[0]["payload"].get("transcript_purged") is True
        assert "EPHEMERAL_SECRET" not in render_jsonl(ack_rows)
    finally:
        await svc.close()
        await db.dispose()


async def test_lease_guard_blocks_old_executor_send_and_archive(tmp_path) -> None:
    path = tmp_path / "lease-old.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    audit = SqlAudit(db)
    started = asyncio.Event()
    release = asyncio.Event()

    class OldExecutor:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            started.set()
            await release.wait()
            key = await tx.send("迟到的回复")
            await tx.sent(key, "late-out")

    svc = make_service(
        OldExecutor(),
        db,
        audit,
        round_store=SqlRoundStore(db),
        sent_log=SqlSentLog(db),
    )
    other = Database(dsn)
    try:
        ev = event(text="用户消息")
        run_task = asyncio.create_task(
            svc._run(
                Batch(str(ev.chat), [ev]),
                ev.chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.MESSAGE,
                skip_delay=True,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2)
        async with db.session() as s:
            await s.execute(
                round_t.update().values(
                    lease_until=datetime.now(UTC) - timedelta(seconds=1)
                )
            )
        assert await recover_stale(other, SqlAudit(other), minutes=0) == 1
        release.set()
        outcome = await asyncio.wait_for(run_task, timeout=5)
        async with db.session() as s:
            archive_rows = (
                (await s.execute(select(archive_t.c.role, archive_t.c.content)))
                .mappings()
                .all()
            )
            round_state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert outcome.ownership_lost is True
        assert outcome.delivered_sends == 0
        assert round_state == "failed"
        assert not any(
            row["role"] == "assistant" and row["content"] == "迟到的回复"
            for row in archive_rows
        )
    finally:
        release.set()
        await other.dispose()
        await svc.close()
        await db.dispose()


async def test_old_executor_normal_return_after_recovery_is_ownership_lost(
    tmp_path,
) -> None:
    path = tmp_path / "lease-return.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    audit = SqlAudit(db)
    started = asyncio.Event()
    release = asyncio.Event()

    class LateReturnExecutor:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            started.set()
            await release.wait()
            return None

    svc = make_service(
        LateReturnExecutor(),
        db,
        audit,
        round_store=SqlRoundStore(db),
        sent_log=SqlSentLog(db),
    )
    other = Database(dsn)
    try:
        ev = event(text="用户消息")
        run_task = asyncio.create_task(
            svc._run(
                Batch(str(ev.chat), [ev]),
                ev.chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.MESSAGE,
                skip_delay=True,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2)
        async with db.session() as s:
            await s.execute(
                round_t.update().values(
                    lease_until=datetime.now(UTC) - timedelta(seconds=1)
                )
            )
        assert await recover_stale(other, SqlAudit(other), minutes=0) == 1
        release.set()
        outcome = await asyncio.wait_for(run_task, timeout=5)
        async with db.session() as s:
            roles = (await s.execute(select(archive_t.c.role))).scalars().all()
            round_state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert outcome.ownership_lost is True
        assert "assistant" not in roles
        assert round_state == "failed"
    finally:
        release.set()
        await other.dispose()
        await svc.close()
        await db.dispose()


async def test_heartbeat_cannot_revive_expired_lease_and_close_requires_owner(
    db: Database,
) -> None:
    store = SqlRoundStore(db)
    round_ = Round(chat_id="c1", trigger=TriggerKind.MESSAGE)
    await store.create(round_, owner_id="owner-1", lease_seconds=30)
    async with db.session() as s:
        await s.execute(
            round_t.update()
            .where(round_t.c.id == round_.id)
            .values(
                state="running",
                lease_until=datetime.now(UTC) - timedelta(seconds=1),
            )
        )
    assert await store.heartbeat(round_.id, "owner-1") is False
    async with db.session() as s:
        lease = (
            await s.execute(
                select(round_t.c.lease_until).where(round_t.c.id == round_.id)
            )
        ).scalar_one()
    assert lease is not None
    if lease.tzinfo is None:
        lease = lease.replace(tzinfo=UTC)
    assert lease < datetime.now(UTC)
    round_.state = RoundState.ARCHIVED
    assert await store.close(round_, owner_id="other") is False
    assert await store.close(round_, owner_id="owner-1") is False
    async with db.session() as s:
        await s.execute(
            round_t.update()
            .where(round_t.c.id == round_.id)
            .values(lease_until=datetime.now(UTC) + timedelta(seconds=30))
        )
    assert await store.close(round_, owner_id="owner-1") is True
    async with db.session() as s:
        row = (
            (await s.execute(select(round_t).where(round_t.c.id == round_.id)))
            .mappings()
            .one()
        )
    assert row["state"] == "archived"
    assert row["owner_id"] is None


async def test_heartbeat_stops_when_run_finishes_inside_long_lived_outer_task(
    db: Database,
) -> None:
    audit = SqlAudit(db)

    class FailingExecutor:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            raise RuntimeError("boom")

    svc = make_service(
        FailingExecutor(),
        db,
        audit,
        round_store=SqlRoundStore(db),
        sent_log=SqlSentLog(db),
    )
    try:
        ev = event()

        async def outer() -> dict[str, Any]:
            await svc._run(
                Batch(str(ev.chat), [ev]),
                ev.chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.MESSAGE,
                skip_delay=True,
            )
            return dict(svc._round_heartbeats)

        assert await outer() == {}
    finally:
        await svc.close()


async def test_recover_stale_enqueue_failure_rolls_back_round(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'recover-trigger.db'}")
    await db.create_all()
    audit = SqlAudit(db)
    try:
        round_ = Round(chat_id="c1", trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_, owner_id="owner-1", lease_seconds=30)
        async with db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == round_.id)
                .values(
                    state="running",
                    lease_until=datetime.now(UTC) - timedelta(seconds=1),
                )
            )
            await s.execute(
                text(
                    "CREATE TRIGGER reject_ingest BEFORE INSERT ON ingest_job "
                    "BEGIN SELECT RAISE(ABORT, 'ingest rejected'); END"
                )
            )
        assert await recover_stale(db, audit, minutes=0) == 0
        async with db.session() as s:
            row = (
                (await s.execute(select(round_t).where(round_t.c.id == round_.id)))
                .mappings()
                .one()
            )
            jobs_before = (await s.execute(select(ingest_job_t))).all()
            await s.execute(text("DROP TRIGGER reject_ingest"))
        assert row["state"] == "running"
        assert row["owner_id"] == "owner-1"
        assert jobs_before == []
        assert await recover_stale(db, audit, minutes=0) == 1
        async with db.session() as s:
            row = (
                (await s.execute(select(round_t).where(round_t.c.id == round_.id)))
                .mappings()
                .one()
            )
            jobs = (await s.execute(select(ingest_job_t))).mappings().all()
        assert row["state"] == "failed"
        assert len(jobs) == 1
        assert jobs[0]["state"] == "ingested"
    finally:
        await db.dispose()


async def test_mark_failed_does_not_regress_ingested_job(db: Database) -> None:
    jobs = SqlIngestJobs(db)
    job_id = await jobs.enqueue("r1", "c1", "seed")
    await jobs.mark_ingested(job_id)
    await jobs.mark_failed(job_id, "late failure")
    await jobs.mark_ingested(job_id)
    async with db.session() as s:
        row = (
            (await s.execute(select(ingest_job_t).where(ingest_job_t.c.id == job_id)))
            .mappings()
            .one()
        )
    assert row["state"] == "ingested"
    assert row["attempts"] == 1


async def test_runtime_recovery_loop_consumes_without_restart(monkeypatch) -> None:
    import dxkuma_agent.entry_reactive as er

    called = asyncio.Event()
    seen: list[tuple[Any, Any, int]] = []

    async def fake_recover(db, audit, *, minutes=10, max_pending=None) -> int:
        seen.append((db, audit, minutes))
        called.set()
        return 0

    marker_db = object()
    marker_audit = object()
    monkeypatch.setattr(er, "recover_stale", fake_recover)
    monkeypatch.setattr(er, "_db", marker_db)
    monkeypatch.setattr(er, "_audit", marker_audit)
    monkeypatch.setattr(
        er, "SETTINGS", replace(SETTINGS, recovery_interval_seconds=0.01)
    )
    task = asyncio.create_task(er._recovery_loop())
    try:
        await asyncio.wait_for(called.wait(), timeout=1)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
    assert seen and seen[0] == (marker_db, marker_audit, 0)


async def test_concurrent_archive_recovery_writes_single_assistant_row(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    audit = SqlAudit(db)
    chat = "g:1"
    round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
    await SqlRoundStore(db).create(round_)
    async with db.session() as s:
        await s.execute(
            update(round_t)
            .where(round_t.c.id == round_.id)
            .values(state=RoundState.RUNNING)
        )
    await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["u1"],
                    description="已有核心记忆",
                    occurred_at=datetime.now(UTC),
                )
            ]
        ),
        chat,
        round_id=round_.id,
        speaker_id="u1",
    )
    await audit.write(
        "round_ack",
        round_id=round_.id,
        chat_id=chat,
        forget_version=0,
        transcript=[
            {
                "sender_id": "u1",
                "sender_name": "u",
                "text": "用户消息",
                "at": datetime.now(UTC).timestamp(),
                "synthetic": False,
                "is_bot": False,
            }
        ],
    )
    log = SqlSentLog(db)
    await log.reserve("k1", round_id=round_.id, chat_id=chat, content="助手回复")
    await log.commit("k1", "out1")
    await write_archive(
        db,
        [
            ArchiveEntry(
                chat_id=chat,
                role="user",
                sender_id="u1",
                content="用户消息",
                occurred_at=datetime.now(UTC),
                round_id=round_.id,
                kind="turn",
                seq=0,
            )
        ],
    )
    original = recovery_mod.write_archive
    arrived = 0
    both = asyncio.Event()

    async def gated(*args, **kwargs) -> int:
        nonlocal arrived
        arrived += 1
        if arrived >= 2:
            both.set()
        await asyncio.wait_for(both.wait(), timeout=2)
        return await original(*args, **kwargs)

    monkeypatch.setattr(recovery_mod, "write_archive", gated)
    await asyncio.gather(
        recover_round_ingest(db, audit, round_.id, chat, write_audit=False),
        recover_round_ingest(db, audit, round_.id, chat, write_audit=False),
    )
    async with db.session() as s:
        rows = (
            (
                await s.execute(
                    select(archive_t.c.role, archive_t.c.content).where(
                        archive_t.c.round_id == round_.id
                    )
                )
            )
            .mappings()
            .all()
        )
    assistants = [row for row in rows if row["role"] == "assistant"]
    assert len(rows) == 2
    assert len(assistants) == 1
    assert assistants[0]["content"] == "助手回复"


async def test_normal_round_archive_failure_registers_and_recovers_job(
    tmp_path,
) -> None:
    path = tmp_path / "archive-fail.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    audit = SqlAudit(db)
    try:
        async with db.session() as s:
            await s.execute(
                text(
                    "CREATE TRIGGER reject_archive BEFORE INSERT ON archive "
                    "BEGIN SELECT RAISE(ABORT, 'archive rejected'); END"
                )
            )
        svc = make_service(
            Committer(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )
        try:
            ev = event(text="用户消息")
            outcome = await svc._run(
                Batch(str(ev.chat), [ev]),
                ev.chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.MESSAGE,
                skip_delay=True,
            )
        finally:
            await svc.close()
        jobs = SqlIngestJobs(db)
        pending = await jobs.pending()
        async with db.session() as s:
            round_state = (await s.execute(select(round_t.c.state))).scalars().one()
            events = (await s.execute(select(event_t))).all()
            archives = (await s.execute(select(archive_t))).all()
            await s.execute(text("DROP TRIGGER reject_archive"))
        assert outcome.committed is True
        assert round_state == "archived"
        assert len(events) == 1
        assert archives == []
        assert len(pending) == 1
        assert pending[0]["state"] == "pending"
        assert pending[0]["last_error"]

        assert await consume_ingest_jobs(db, audit) == 1
        async with db.session() as s:
            archives = (
                (await s.execute(select(archive_t.c.role, archive_t.c.content)))
                .mappings()
                .all()
            )
        assert sorted(str(row["content"]) for row in archives) == sorted(
            ["用户消息", "hey"]
        )
        assert await jobs.pending() == []
    finally:
        await db.dispose()


def _residual_key(tokens: int) -> str:
    return hashlib.sha256(f"legacy-residual:base:{tokens}:0:0".encode()).hexdigest()[
        :32
    ]


async def test_healthy_settled_task_not_mislabeled_by_record_legacy_gaps(
    tmp_path,
) -> None:
    path = tmp_path / "healthy-settled.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:
        task_id = await store.create("c", "正常结清")
        now = datetime.now(UTC)
        assert await store.add_pending_cost(
            task_id,
            tokens=6,
            chat_id="c",
            cost_key="base",
            event_key="base",
            incurred_at=now,
        )
        await store.finish(task_id, state="done", result="ok")
        delegator_mod._UNPERSISTED_PENDING.clear()

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        await delegator.flush_pending_callbacks("c")
        row = await store.by_id(task_id)
        assert row is not None
        assert row["cost_tokens"] is None
        assert row["cost_cache_read"] is None
        assert row["cost_cache_creation"] is None
        assert row["cost_settled_at"] is not None
        assert await cost.used_tokens("delegate", days=30) == 6
    finally:
        await db.dispose()

    engine = sa.create_engine(f"sqlite:///{path}")
    try:
        with engine.begin() as conn:
            conn.execute(update(meta_t).values(value="old_0047"))
            reported = record_legacy_gaps(conn, datetime.now(UTC))
            conflicts = conn.execute(select(conflict_t)).all()
    finally:
        engine.dispose()
    assert reported == []
    assert conflicts == []


async def test_old_0047_disputed_balance_held_and_visible_in_cost(db: Database) -> None:
    now = datetime.now(UTC)
    async with db.session() as s:
        await s.execute(update(meta_t).values(value="old_0047"))
        tasks = [
            ("old741append", None),
            ("old741paid9", None),
            ("old741dims", (2, 7, 0)),
            ("old480append", (41, 0, 0)),
            ("old480paid9", (41, 0, 0)),
        ]
        for task_id, mirror in tasks:
            await s.execute(
                delegate_t.insert().values(
                    id=task_id,
                    chat_id="c",
                    prompt="p",
                    state="done",
                    cost_tokens=mirror[0] if mirror else None,
                    cost_cache_read=mirror[1] if mirror else None,
                    cost_cache_creation=mirror[2] if mirror else None,
                    updated_at=now,
                )
            )
        await s.execute(
            pending_t.insert(),
            [
                dict(
                    task_id="old741dims",
                    charge_key="base",
                    chat_id="c",
                    tokens=2,
                    cache_read=7,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
                dict(
                    task_id="old480append",
                    charge_key="base",
                    chat_id="c",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
                dict(
                    task_id="old480paid9",
                    charge_key="base",
                    chat_id="c",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
            ],
        )
        residual = _residual_key(41)
        await s.execute(
            pending_event_t.insert(),
            [
                dict(
                    task_id="old741dims",
                    charge_key="base",
                    event_key="rest",
                    chat_id="c",
                    tokens=2,
                    cache_read=7,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
                dict(
                    task_id="old480append",
                    charge_key="base",
                    event_key=residual,
                    chat_id="c",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
                dict(
                    task_id="old480paid9",
                    charge_key="base",
                    event_key=residual,
                    chat_id="c",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    incurred_at=now,
                    created_at=now,
                    updated_at=now,
                ),
            ],
        )
        paid_rows = [
            ("old741append", 1, "paid-741-append"),
            ("old741paid9", 9, "paid-741-paid9"),
            ("old741dims", 1, "paid-741-dims"),
            ("old480append", 1, "paid-480-append"),
            ("old480paid9", 9, "paid-480-paid9"),
        ]
        await s.execute(
            cost_t.insert(),
            [
                dict(
                    id=cid,
                    pool="delegate",
                    amount=0.0,
                    tokens=tokens,
                    chat_id="c",
                    task_id=task_id,
                    created_at=now,
                )
                for task_id, tokens, cid in paid_rows
            ],
        )
    async with db._engine.begin() as conn:
        reported = await conn.run_sync(
            lambda sync_conn: record_legacy_gaps(sync_conn, now)
        )
    assert {task for task, _ in reported} == {
        "old741append",
        "old741paid9",
        "old741dims",
        "old480append",
        "old480paid9",
    }
    async with db.session() as s:
        conflicts = (
            (
                await s.execute(
                    select(
                        conflict_t.c.task_id,
                        conflict_t.c.charge_key,
                        conflict_t.c.event_key,
                        conflict_t.c.kind,
                    )
                )
            )
            .mappings()
            .all()
        )
    by_task = {
        (row["task_id"], row["charge_key"]): row["event_key"] for row in conflicts
    }
    assert all(row["kind"] == "legacy_balance_unverifiable" for row in conflicts)
    assert by_task[("old741dims", "base")] == "rest"
    assert by_task[("old480paid9", "base")] == residual
    assert by_task[("old741paid9", "")] is None

    store = SqlDelegate(db)
    assert await store.add_pending_cost(
        "old741append", tokens=4, chat_id="c", cost_key="base", event_key="new-741"
    )
    assert await store.add_pending_cost(
        "old480append", tokens=4, chat_id="c", cost_key="base", event_key="new-480"
    )

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=SqlCost(db))
    await delegator.flush_pending_callbacks("c")
    totals = {
        task_id: await _task_token_sum(db, task_id)
        for task_id in (
            "old741append",
            "old741paid9",
            "old741dims",
            "old480append",
            "old480paid9",
        )
    }
    assert totals == {
        "old741append": 5,
        "old741paid9": 9,
        "old741dims": 1,
        "old480append": 1,
        "old480paid9": 9,
    }
    remaining = {
        entry["task_id"]: (entry["tokens"], entry["cache_read"])
        for entry in await store.pending_cost_entries()
    }
    assert remaining == {
        "old741dims": (2, 7),
        "old480append": (45, 0),
        "old480paid9": (41, 0),
    }
    disputes = await SqlCost(db).legacy_disputes(chat_id="c")
    assert {row["task_id"] for row in disputes} == {
        "old741append",
        "old741paid9",
        "old741dims",
        "old480append",
        "old480paid9",
    }
    text_out = render_cost({}, {}, legacy_disputes=disputes)
    assert "历史待账争议" in text_out
    assert "old480paid9" in text_out
    assert "41/0/0" in text_out


async def test_current_chain_complete_history_is_not_mislabeled_and_settles(
    db: Database,
) -> None:
    now = datetime.now(UTC)
    task_id = "current-append"
    residual = _residual_key(41)
    async with db.session() as s:
        await s.execute(update(meta_t).values(value="clean"))
        await s.execute(
            delegate_t.insert().values(
                id=task_id,
                chat_id="c",
                prompt="p",
                state="done",
                cost_tokens=41,
                cost_cache_read=0,
                cost_cache_creation=0,
                updated_at=now,
            )
        )
        await s.execute(
            pending_t.insert().values(
                task_id=task_id,
                charge_key="base",
                chat_id="c",
                tokens=41,
                cache_read=0,
                cache_creation=0,
                incurred_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        await s.execute(
            pending_event_t.insert().values(
                task_id=task_id,
                charge_key="base",
                event_key=residual,
                chat_id="c",
                tokens=41,
                cache_read=0,
                cache_creation=0,
                incurred_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        await s.execute(
            cost_t.insert().values(
                id="paid-current-append",
                pool="delegate",
                amount=0.0,
                tokens=1,
                chat_id="c",
                task_id=task_id,
                created_at=now,
            )
        )
    async with db._engine.begin() as conn:
        reported = await conn.run_sync(
            lambda sync_conn: record_legacy_gaps(sync_conn, now)
        )
    assert reported == []
    store = SqlDelegate(db)
    assert await store.add_pending_cost(
        task_id, tokens=4, chat_id="c", cost_key="base", event_key="append-4"
    )

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=SqlCost(db))
    await delegator.flush_pending_callbacks("c")
    assert await _task_token_sum(db, task_id) == 46
    assert await store.pending_cost_entries(task_id=task_id) == []
    async with db.session() as s:
        conflicts = (await s.execute(select(conflict_t))).all()
    assert conflicts == []


class _MeteredEmbedder:
    def __init__(self, tokens: int = 5) -> None:
        self.tokens = tokens
        self.calls = 0

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        report_tokens(self.tokens)
        return [[1.0, 0.0] for _ in texts]


class _SkillVectors:
    async def ensure_collections(self) -> None:
        return None

    async def search(self, collection, vector, *, limit=10) -> list:
        return []

    async def upsert(self, collection, id, vector, payload) -> None:
        return None

    async def delete(self, collection, id) -> None:
        return None


async def test_skill_writer_embedding_is_metered_into_cost_pool(db: Database) -> None:
    cost = SqlCost(db)
    writer = SkillWriter(
        SqlSkills(db),
        _SkillVectors(),
        _MeteredEmbedder(5),
        cost=cost,
    )
    await writer.write("技能", "内容", chat_id="c1")
    assert await cost.used("embedding", days=30) == 2.0
    assert await cost.used_tokens("embedding", days=30) == 10


async def test_embedding_charge_survives_cancellation_while_cost_write_waits(
    db: Database,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost:
        def __init__(self) -> None:
            self.calls = 0
            self.tokens = 0

        async def add(self, pool: str, **kwargs) -> None:
            entered.set()
            await release.wait()
            self.calls += int(kwargs.get("amount") or 0)
            self.tokens += int(kwargs.get("tokens") or 0)

    cost = BlockingCost()
    task = asyncio.create_task(
        embed_metered(_MeteredEmbedder(7), ["文本"], cost=cost, chat_id="c1")
    )
    await asyncio.wait_for(entered.wait(), timeout=1)
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cost.calls == 1
    assert cost.tokens == 7


async def test_delegator_cancel_lifecycle_bounded_when_inner_ignores_cancel(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        finished.set()
        return "done"

    monkeypatch.setattr(delegator_mod, "DELEGATE_INNER_STOP_WAIT_SECONDS", 0.15)
    monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.15)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=1)
        work = delegator._tasks["c"]
        work.cancel()
        await asyncio.wait_for(work, timeout=1.5)
        assert work.done()
    finally:
        release.set()
        with suppress(TimeoutError):
            await asyncio.wait_for(finished.wait(), timeout=1)
        for _ in range(200):
            if not delegator.busy("c"):
                break
            await asyncio.sleep(0.01)


async def test_dispatcher_drain_pending_times_out_expired_before_taking() -> None:
    timed_out: list[InboundEvent] = []

    async def handler(batch: Batch) -> None:
        return None

    async def on_timeout(events: list[InboundEvent], reason: str) -> None:
        timed_out.extend(events)

    dispatcher = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=10,
        debounce_seconds=1.0,
        queue_wait_seconds=0.05,
        on_timeout=on_timeout,
    )
    ev = event("c1", "expired")
    await dispatcher.submit(ev)
    slot = dispatcher._slots[str(ev.chat)]
    loop = asyncio.get_running_loop()
    slot.deadlines[id(ev)] = loop.time() - 1.0
    try:
        assert dispatcher.drain_pending(str(ev.chat)) == []
        for _ in range(3):
            if timed_out:
                break
            await asyncio.sleep(0)
        assert timed_out == [ev]
    finally:
        await dispatcher.close()


def test_frozen_0049_snapshot_is_self_contained() -> None:
    import migrations.frozen_pending_cost_0049 as frozen

    source = Path(
        "migrations/versions/0049_legacy_gaps_and_runtime_leases.py"
    ).read_text(encoding="utf-8")
    assert "dxkuma_agent.storage.pending_cost_migration" not in source
    assert frozen.record_legacy_gaps.__module__ == "migrations.frozen_pending_cost_0049"
