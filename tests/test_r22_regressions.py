"""第 22 轮复审问题回归测试（原子 ACK、未接话清理、租约/归档恢复、费用与迁移）。"""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import select, text, update

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
from dxkuma_agent.gating.pipeline import TriggerPath
from dxkuma_agent.memory.commit import CommitPayload, EventEntry, SentEntry
from dxkuma_agent.memory.sent_log import InMemorySentLog
from dxkuma_agent.ops.audit_view import render_jsonl
from dxkuma_agent.runner.dispatcher import Batch
from dxkuma_agent.runner.recovery import (
    consume_ingest_jobs,
    recover_round_ingest,
    recover_stale,
)
from dxkuma_agent.runner.round_config import RoundConfig
from dxkuma_agent.runner.service import RoundService
from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
from dxkuma_agent.runner.transaction import RoundTransaction
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import bump_forget_version
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import event as event_t
from dxkuma_agent.storage.tables import ingest_job as ingest_job_t
from dxkuma_agent.storage.tables import intent as intent_t
from dxkuma_agent.storage.tables import round as round_t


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


async def test_ack_write_and_forget_version_check_are_atomic(monkeypatch) -> None:
    import dxkuma_agent.storage.forget as forget_mod

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    chat = str(event().chat)
    log = SqlSentLog(db)
    round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(round_, log, audit)
    tx.db = db
    tx.forget_version = 0
    tx.retention = "durable"
    try:
        async with db.transaction() as s:
            await bump_forget_version(db, s, chat)
        await tx.ack(transcript=[{"text": "FORGOTTEN_ACK"}])
        rows = await audit.recent(kind="round_ack", chat_id=chat)
        assert len(rows) == 1
        payload = rows[0]["payload"]
        assert payload.get("transcript_purged") is True
        assert "transcript" not in payload
        assert "FORGOTTEN_ACK" not in render_jsonl(rows)

        async def interrupted_version(db_, session, chat_id):
            raise RuntimeError("interrupted before version check")

        monkeypatch.setattr(forget_mod, "lock_forget_version", interrupted_version)
        round2 = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
        tx2 = RoundTransaction(round2, log, audit)
        tx2.db = db
        tx2.forget_version = 0
        tx2.retention = "durable"
        with pytest.raises(RuntimeError, match="interrupted"):
            await tx2.ack(transcript=[{"text": "INTERRUPTED_ACK"}])
        rows2 = await audit.recent(kind="round_ack", chat_id=chat)
        assert "INTERRUPTED_ACK" not in render_jsonl(rows2)
        # 同事务回滚：中断时未留下可查询的 ACK 正文。
        assert len(rows2) == 1
    finally:
        await db.dispose()


async def test_recovery_scrubs_stale_durable_ack_after_forget() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    chat = str(event().chat)
    try:
        round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_)
        async with db.session() as s:
            await s.execute(
                update(round_t)
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id=chat,
            forget_version=0,
            transcript=[{"text": "STALE_ACK_BODY", "sender_id": "u1"}],
        )
        async with db.transaction() as s:
            await bump_forget_version(db, s, chat)
        assert await recover_stale(db, audit, minutes=0) == 1
        rows = await audit.recent(kind="round_ack", chat_id=chat)
        assert len(rows) == 1
        assert rows[0]["payload"].get("transcript_purged") is True
        assert "STALE_ACK_BODY" not in render_jsonl(rows)
    finally:
        await db.dispose()


class FlakyScrubAudit(SqlAudit):
    def __init__(self, db: Database, failures: int) -> None:
        super().__init__(db)
        self.failures = failures

    async def scrub_transcript(self, round_id: str, chat_id: str) -> None:
        if self.failures > 0:
            self.failures -= 1
            raise RuntimeError("scrub down")
        await super().scrub_transcript(round_id, chat_id)


async def test_ephemeral_scrub_failure_retries_and_cleans_side_effects() -> None:
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    callbacks = SqlCallbacks(db)

    class SideEffects:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await drive.note_intent(
                round.chat_id, "SECRET_INTENT", origin_round_id=round.id
            )
            await callbacks.add(
                round.chat_id,
                content="SECRET_CALLBACK",
                fire_at=datetime.now(UTC) + timedelta(seconds=30),
                origin_round_id=round.id,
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
    audit = FlakyScrubAudit(db, 2)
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
            assert (await s.execute(select(intent_t))).all() == []
            assert (await s.execute(select(callback_t))).all() == []
        jobs = SqlIngestJobs(db)
        pending = await jobs.pending()
        assert len(pending) == 1
        assert pending[0]["state"] == "pending"
        assert pending[0]["attempts"] == 1
        ack_rows = await audit.recent(kind="round_ack", chat_id=str(chat))
        assert "EPHEMERAL_SECRET" in render_jsonl(ack_rows)

        assert await consume_ingest_jobs(db, audit) == 1
        async with db.session() as s:
            state = (
                await s.execute(
                    select(ingest_job_t.c.state).where(
                        ingest_job_t.c.id == pending[0]["id"]
                    )
                )
            ).scalar_one()
        assert state == "ingested"
        assert await jobs.pending() == []
        ack_rows = await audit.recent(kind="round_ack", chat_id=str(chat))
        assert ack_rows[0]["payload"].get("transcript_purged") is True
        assert "EPHEMERAL_SECRET" not in render_jsonl(ack_rows)
    finally:
        await svc.close()
        await db.dispose()


class BlockingCommitter:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, round, events, tx, *args, **kwargs) -> None:
        self.started.set()
        await self.release.wait()
        await Committer().execute(round, events, tx)


async def test_active_round_is_not_recovered_by_second_instance() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    executor = BlockingCommitter()
    svc = make_service(
        executor,
        db,
        audit,
        round_store=SqlRoundStore(db),
        sent_log=SqlSentLog(db),
    )
    try:
        await svc.submit(event())
        await asyncio.wait_for(executor.started.wait(), timeout=2.0)
        assert await recover_stale(db, audit, minutes=0) == 0
        async with db.session() as s:
            assert (await s.execute(select(event_t))).all() == []
        executor.release.set()
        await svc._dispatcher.join()
        async with db.session() as s:
            assert len((await s.execute(select(event_t))).all()) == 1
    finally:
        executor.release.set()
        await svc.close()
        await db.dispose()


async def test_superseded_executor_does_not_write_duplicate_memory() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    executor = BlockingCommitter()
    svc = make_service(
        executor,
        db,
        audit,
        round_store=SqlRoundStore(db),
        sent_log=SqlSentLog(db),
    )
    try:
        await svc.submit(event())
        await asyncio.wait_for(executor.started.wait(), timeout=2.0)
        async with db.session() as s:
            await s.execute(
                update(round_t).values(
                    lease_until=datetime.now(UTC) - timedelta(seconds=1)
                )
            )
        assert await recover_stale(db, audit, minutes=0) == 1
        async with db.session() as s:
            assert len((await s.execute(select(event_t))).all()) == 1
        executor.release.set()
        await svc._dispatcher.join()
        async with db.session() as s:
            assert len((await s.execute(select(event_t))).all()) == 1
            round_state = (await s.execute(select(round_t.c.state))).scalar_one()
    finally:
        executor.release.set()
        await svc.close()
        await db.dispose()
    assert round_state == "failed"


async def test_partial_archive_recovery_fills_only_missing_entries() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    chat = str(event().chat)
    try:
        round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_)
        async with db.session() as s:
            await s.execute(
                update(round_t)
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        log = SqlSentLog(db)
        await log.reserve("k1", round_id=round_.id, chat_id=chat, content="已发回复")
        await log.commit("k1", "out1")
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
        await recover_round_ingest(db, audit, round_.id, chat)
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(archive_t).where(archive_t.c.round_id == round_.id)
                    )
                )
                .mappings()
                .all()
            )
        assert sorted(str(row["content"]) for row in rows) == sorted(
            ["用户消息", "已发回复"]
        )
        recovered = await audit.recent(kind="ingest_recovered", chat_id=chat)
        assert recovered[0]["payload"]["archived"] == 1
        assert "incomplete" not in recovered[0]["payload"]

        await recover_round_ingest(db, audit, round_.id, chat)
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(archive_t).where(archive_t.c.round_id == round_.id)
                    )
                )
                .mappings()
                .all()
            )
        assert len(rows) == 2
        recovered = await audit.recent(kind="ingest_recovered", chat_id=chat)
        assert recovered[0]["payload"]["archived"] == 0
    finally:
        await db.dispose()


def _legacy_schema() -> sa.Engine:
    engine = sa.create_engine("sqlite://")
    metadata = sa.MetaData()
    sa.Table(
        "delegate_task",
        metadata,
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("chat_id", sa.String(128), nullable=False),
        sa.Column("cost_tokens", sa.Integer()),
        sa.Column("cost_cache_read", sa.Integer()),
        sa.Column("cost_cache_creation", sa.Integer()),
    )
    sa.Table(
        "pending_cost",
        metadata,
        sa.Column("task_id", sa.String(64), primary_key=True),
        sa.Column("charge_key", sa.String(32), primary_key=True),
        sa.Column("chat_id", sa.String(128), nullable=False),
        sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("incurred_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    sa.Table(
        "pending_cost_event",
        metadata,
        sa.Column("task_id", sa.String(64), primary_key=True),
        sa.Column("charge_key", sa.String(32), primary_key=True),
        sa.Column("event_key", sa.String(64), primary_key=True),
        sa.Column("chat_id", sa.String(128), nullable=False),
        sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("incurred_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    sa.Table(
        "pending_cost_conflict",
        metadata,
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("task_id", sa.String(64), nullable=False),
        sa.Column("charge_key", sa.String(32), nullable=False),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("event_key", sa.String(64)),
        sa.Column("detail", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    sa.Table(
        "cost",
        metadata,
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("pool", sa.String(16), nullable=False),
        sa.Column("amount", sa.Float(), nullable=False),
        sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "cache_read_tokens", sa.Integer(), nullable=False, server_default="0"
        ),
        sa.Column(
            "cache_creation_tokens", sa.Integer(), nullable=False, server_default="0"
        ),
        sa.Column("task_id", sa.String(64)),
        sa.Column("chat_id", sa.String(128)),
        sa.Column("created_at", sa.DateTime(timezone=True)),
    )
    metadata.create_all(engine)
    return engine


def test_legacy_0047_gaps_are_exposed_as_conflicts() -> None:
    from dxkuma_agent.storage.pending_cost_migration import (
        ensure_repair_tables,
        record_legacy_gaps,
    )

    engine = _legacy_schema()
    ts = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    residual = hashlib.sha256(b"legacy-residual:base:41:0:0").hexdigest()[:32]
    try:
        with engine.begin() as conn:
            # 旧版 0047 只建立了 pending_cost_legacy，没有冲突表。
            conn.exec_driver_sql("DROP TABLE pending_cost_conflict")
            conn.exec_driver_sql(
                "CREATE TABLE pending_cost_legacy (task_id VARCHAR(64) NOT NULL, "
                "charge_key VARCHAR(32) NOT NULL, chat_id VARCHAR(128) NOT NULL "
                "DEFAULT '', tokens INTEGER NOT NULL DEFAULT 0, "
                "cache_read INTEGER NOT NULL DEFAULT 0, "
                "cache_creation INTEGER NOT NULL DEFAULT 0, "
                "cutoff_at DATETIME, created_at DATETIME NOT NULL, "
                "updated_at DATETIME NOT NULL, PRIMARY KEY (task_id, charge_key))"
            )
            ensure_repair_tables(conn)
            rows = [
                ("old741append", "c1", None),
                ("old741paid9", "c2", None),
                ("old741dims", "c3", 2),
                ("old480append", "c4", 41),
                ("old480paid9", "c5", 41),
                ("healthy", "c6", 6),
            ]
            for task_id, chat, mirror in rows:
                conn.execute(
                    text(
                        "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                        "cost_cache_read, cost_cache_creation) "
                        "VALUES (:id, :chat, :mirror, 0, 0)"
                        if mirror is not None
                        else "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                        "cost_cache_read, cost_cache_creation) "
                        "VALUES (:id, :chat, NULL, NULL, NULL)"
                    ),
                    {"id": task_id, "chat": chat, "mirror": mirror},
                )
            conn.execute(
                text(
                    "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                    "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                    "VALUES ('old741dims', 'base', 'c3', 2, 7, 0, :ts, :ts, :ts)"
                ),
                {"ts": ts},
            )
            conn.execute(
                text(
                    "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                    "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                    "created_at, updated_at) "
                    "VALUES ('old741dims', 'base', 'rest', 'c3', 2, 7, 0, "
                    ":ts, :ts, :ts)"
                ),
                {"ts": ts},
            )
            for task_id, chat, tokens in [
                ("old480append", "c4", 41),
                ("old480paid9", "c5", 41),
            ]:
                conn.execute(
                    text(
                        "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                        "tokens, cache_read, cache_creation, incurred_at, "
                        "created_at, updated_at) "
                        "VALUES (:id, 'base', :chat, :tokens, 0, 0, :ts, :ts, :ts)"
                    ),
                    {"id": task_id, "chat": chat, "tokens": tokens, "ts": ts},
                )
                conn.execute(
                    text(
                        "INSERT INTO pending_cost_event (task_id, charge_key, "
                        "event_key, chat_id, tokens, cache_read, cache_creation, "
                        "incurred_at, created_at, updated_at) "
                        "VALUES (:id, 'base', :key, :chat, :tokens, 0, 0, "
                        ":ts, :ts, :ts)"
                    ),
                    {
                        "id": task_id,
                        "key": residual,
                        "chat": chat,
                        "tokens": tokens,
                        "ts": ts,
                    },
                )
            paid = [
                ("old741append", "c1", 1, "paid-741-append"),
                ("old741paid9", "c2", 9, "paid-741-paid9"),
                ("old741dims", "c3", 1, "paid-741-dims"),
                ("old480append", "c4", 1, "paid-480-append"),
                ("old480paid9", "c5", 9, "paid-480-paid9"),
                ("healthy", "c6", 6, "paid-healthy"),
            ]
            for task_id, chat, tokens, cost_id in paid:
                conn.execute(
                    text(
                        "INSERT INTO cost (id, pool, amount, tokens, task_id, "
                        "chat_id, created_at) "
                        "VALUES (:cid, 'delegate', 0.0, :tokens, :id, :chat, :ts)"
                    ),
                    {
                        "cid": cost_id,
                        "tokens": tokens,
                        "id": task_id,
                        "chat": chat,
                        "ts": ts,
                    },
                )
            reported = record_legacy_gaps(conn, datetime.now(UTC))
            conflicts = {
                (str(row[0]), str(row[1]))
                for row in conn.execute(
                    text("SELECT task_id, kind FROM pending_cost_conflict")
                ).all()
            }
    finally:
        engine.dispose()
    old_tasks = {
        "old741append",
        "old741paid9",
        "old741dims",
        "old480append",
        "old480paid9",
    }
    assert {task for task, _ in reported} == old_tasks
    conflict_tasks = {task for task, _ in conflicts}
    assert old_tasks <= conflict_tasks
    assert all(kind == "legacy_balance_unverifiable" for _, kind in conflicts)
    assert "healthy" not in conflict_tasks


def test_repeated_archive_insert_failure_is_not_reported_as_success() -> None:
    async def run() -> None:
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        audit = SqlAudit(db)
        chat = str(event().chat)
        round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_)
        async with db.session() as s:
            await s.execute(
                update(round_t)
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        log = SqlSentLog(db)
        await log.reserve("k1", round_id=round_.id, chat_id=chat, content="回复")
        await log.commit("k1", "out1")
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id=chat,
            forget_version=0,
            transcript=[{"text": "用户", "sender_id": "u1"}],
        )
        try:
            async with db.session() as s:
                await s.execute(
                    text(
                        "CREATE TRIGGER reject_archive BEFORE INSERT ON archive "
                        "BEGIN SELECT RAISE(ABORT, 'archive rejected'); END"
                    )
                )
                await s.execute(
                    text(
                        "INSERT INTO archive_failure (chat_id, count, failed, "
                        "updated_at) VALUES (:chat, 2, 0, :ts)"
                    ),
                    {"chat": chat, "ts": datetime.now(UTC)},
                )
            jobs = SqlIngestJobs(db)
            job_id = await jobs.enqueue(round_.id, chat, "test")
            await consume_ingest_jobs(db, audit)
            async with db.session() as s:
                job = (
                    (
                        await s.execute(
                            select(ingest_job_t).where(ingest_job_t.c.id == job_id)
                        )
                    )
                    .mappings()
                    .one()
                )
                archives = (await s.execute(select(archive_t))).all()
            assert job["state"] == "pending"
            assert job["attempts"] == 1
            assert job["last_error"] == "RuntimeError"
            assert archives == []
            recovered = await audit.recent(kind="ingest_recovered", chat_id=chat)
            assert recovered[0]["payload"]["archived"] == 0
            assert recovered[0]["payload"].get("incomplete") is True
        finally:
            await db.dispose()

    asyncio.run(run())


def test_late_usage_outbox_recovers_after_process_restart(tmp_path) -> None:
    async def run() -> None:
        from dxkuma_agent.runner import delegator as delegator_mod
        from dxkuma_agent.runner.delegator import Delegator
        from dxkuma_agent.runner.sdk_text import Usage
        from dxkuma_agent.storage.cost import SqlCost
        from dxkuma_agent.storage.delegate import SqlDelegate

        path = tmp_path / "late-outbox.db"
        db = Database(f"sqlite+aiosqlite:///{path}")
        await db.create_all()
        store = SqlDelegate(db)
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        cost = SqlCost(db)
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=6,
            chat_id="c",
            task_id=task_id,
            cost_key="base",
            occurred_at=datetime.now(UTC),
        )

        class FailingCost(SqlCost):
            async def add(self, pool: str, **kwargs) -> None:
                if kwargs.get("tokens"):
                    raise RuntimeError("cost down")
                await super().add(pool, **kwargs)

        async with db.session() as s:
            await s.execute(
                text(
                    "CREATE TRIGGER reject_pending BEFORE INSERT ON pending_cost "
                    "BEGIN SELECT RAISE(ABORT, 'pending rejected'); END"
                )
            )

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(store, SqlCallbacks(db), run, cost=FailingCost(db))
        try:
            loop = asyncio.get_running_loop()
            settled: asyncio.Future[Usage] = loop.create_future()
            settled.set_result(Usage())
            exc: Any = RuntimeError("late usage")
            exc.tokens = 15
            await delegator._charge_late_usage(
                "c",
                task_id,
                exc,
                settled,
                (6, 0, 0),
                occurred_at=datetime.now(UTC),
            )
            outboxes = list(delegator._outbox_dir.glob(f"{task_id}.late.*.json"))
            assert len(outboxes) == 1
            assert not (delegator._outbox_dir / f"{task_id}.json").exists()
            delegator_mod._UNPERSISTED_PENDING.clear()
            async with db.session() as s:
                await s.execute(text("DROP TRIGGER reject_pending"))
            fresh = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=SqlCost(db))
            assert fresh._outbox_dir == delegator._outbox_dir
            await fresh.flush_pending_callbacks("c")
            assert await SqlCost(db).used_tokens("delegate") == 15
            assert await SqlDelegate(db).pending_cost_entries(task_id=task_id) == []
            assert not list(delegator._outbox_dir.glob(f"{task_id}.late.*.json"))
        finally:
            await db.dispose()

    asyncio.run(run())


async def test_legacy_noted_ingest_job_is_recovered_after_sqlite_upgrade(
    tmp_path,
) -> None:
    path = tmp_path / "noted-upgrade.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    now = datetime.now(UTC)
    try:
        async with db.session() as s:
            await s.execute(
                text(
                    "INSERT INTO ingest_job (id, round_id, chat_id, state, noted, "
                    "attempts, last_error, created_at, updated_at) "
                    "VALUES ('oldjob', 'r-old', 'c', 'noted', 0, 1, "
                    "'RuntimeError', :now, :now)"
                ),
                {"now": now},
            )
    finally:
        await db.dispose()
    db = Database(dsn)
    try:
        await db.create_all()
        jobs = SqlIngestJobs(db)
        pending = await jobs.pending()
        assert [row["id"] for row in pending] == ["oldjob"]
        assert pending[0]["noted"] is True
        assert pending[0]["attempts"] == 1
        assert pending[0]["last_error"] == "RuntimeError"
        assert await jobs.take_note("c") is None
    finally:
        await db.dispose()


async def test_ingest_retry_lifecycle_backoff_and_terminal() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    jobs = SqlIngestJobs(db)
    job_id = await jobs.enqueue("r1", "c", "seed")
    try:
        for attempt in (1, 2):
            await jobs.mark_failed(job_id, "Err")
            rows = await jobs.pending()
            assert [row["id"] for row in rows] == [job_id]
            assert rows[0]["attempts"] == attempt
            assert rows[0]["next_attempt_at"] is None

        await jobs.mark_failed(job_id, "Err")
        async with db.session() as s:
            row = (
                (
                    await s.execute(
                        select(ingest_job_t).where(ingest_job_t.c.id == job_id)
                    )
                )
                .mappings()
                .one()
            )
        assert row["state"] == "pending"
        assert row["attempts"] == 3
        assert row["next_attempt_at"] is not None
        assert await jobs.pending() == []
        assert (
            len(await jobs.pending(now=datetime.now(UTC) + timedelta(seconds=61))) == 1
        )

        await jobs.mark_failed(job_id, "Err")
        await jobs.mark_failed(job_id, "Err")
        async with db.session() as s:
            row = (
                (
                    await s.execute(
                        select(ingest_job_t).where(ingest_job_t.c.id == job_id)
                    )
                )
                .mappings()
                .one()
            )
        assert row["state"] == "failed"
        assert row["attempts"] == 5
        assert row["next_attempt_at"] is None
        assert await jobs.pending(now=datetime.now(UTC) + timedelta(seconds=1000)) == []
    finally:
        await db.dispose()


async def test_postgres_outbox_dir_uses_persistent_data_dir(
    tmp_path, monkeypatch
) -> None:
    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.delegate import SqlDelegate

    dsn = "postgresql+asyncpg://u:p@example.invalid/dxkuma"
    db = Database(dsn)
    monkeypatch.setenv("DXKUMA_DATA_DIR", str(tmp_path / "data"))
    try:

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run)
        digest = hashlib.sha256(dsn.encode("utf-8")).hexdigest()[:16]
        assert delegator._outbox_dir == (
            tmp_path / "data" / f"delegate-cost-outbox-{digest}"
        )
    finally:
        await db.dispose()


async def test_consume_ingest_jobs_drains_beyond_first_page() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    jobs = SqlIngestJobs(db)
    try:
        for index in range(105):
            await jobs.enqueue("r-bulk", f"c{index}", "seed")
        processed = await consume_ingest_jobs(db, SqlAudit(db))
        async with db.session() as s:
            rows = (await s.execute(select(ingest_job_t.c.state))).scalars().all()
        assert processed == 105
        assert await jobs.pending() == []
        assert set(rows) == {"ingested"}
    finally:
        await db.dispose()
