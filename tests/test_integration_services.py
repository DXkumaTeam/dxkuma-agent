"""门 0/1 服务验收：真实 Postgres 迁移与 Qdrant collection/写入。

本地：DXKUMA_TEST_PG_DSN / DXKUMA_TEST_QDRANT_URL 覆盖默认值。
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from dxkuma_agent.memory.commit import CommitPayload, EventEntry
from dxkuma_agent.memory.ingest import embed_commit
from dxkuma_agent.memory.vectors import QdrantStore

pytestmark = pytest.mark.integration

PG_DSN = os.environ.get(
    "DXKUMA_TEST_PG_DSN",
    "postgresql+asyncpg://dxkuma:dxkuma@localhost:5432/dxkuma_test",
)
QDRANT_URL = os.environ.get("DXKUMA_TEST_QDRANT_URL", "http://localhost:6333")


def alembic(
    command: str, revision: str, *, dsn: str = PG_DSN, schema: str | None = None
) -> None:
    env = {**os.environ, "DXKUMA_PG_DSN": dsn}
    if schema is not None:
        env["DXKUMA_PG_SCHEMA"] = schema
    subprocess.run(
        [sys.executable, "-m", "alembic", command, revision],
        check=True,
        env=env,
    )


async def table_names() -> set[str]:
    conn = await asyncpg.connect(PG_DSN.replace("postgresql+asyncpg", "postgresql"))
    try:
        rows = await conn.fetch(
            "select tablename from pg_tables where schemaname = 'public'"
        )
    finally:
        await conn.close()
    return {r["tablename"] for r in rows}


async def test_migrations_roundtrip() -> None:
    alembic("upgrade", "head")
    assert {"round", "sent", "audit"} <= await table_names()
    assert {
        "silence_budget",
        "chat_unlock",
        "chat_activity",
        "unanswered",
        "affect_fast",
        "affect_slow",
        "recall_state",
        "proactive_attempt",
        "proactivity_offset",
        "reflection_state",
        "delegate_task",
        "sticker_learning",
        "learned_sticker",
        "pull_consent",
        "slow_interrupt",
        "typing_status",
    } <= await table_names()
    alembic("downgrade", "base")
    assert await table_names() == {"alembic_version"}


async def test_postgres_fresh_and_seeded_upgrade_chain() -> None:
    """真实 PostgreSQL 临时 schema：空 schema 完整升级 + 0034 实数据升级到 head。"""
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_mig_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            tables = {
                r["tablename"]
                for r in await conn.fetch(
                    "select tablename from pg_tables where schemaname = $1", schema
                )
            }
            cols = {
                r["column_name"]
                for r in await conn.fetch(
                    "select column_name from information_schema.columns "
                    "where table_schema = $1 and table_name = 'delegate_task'",
                    schema,
                )
            }
        finally:
            await conn.close()
        assert {"chat_forget", "delegate_task", "job_recovery"} <= tables
        assert "pending_state" in cols

        alembic("downgrade", "0034", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            indexes = {
                r["indexname"]
                for r in await conn.fetch(
                    "select indexname from pg_indexes "
                    "where schemaname = $1 and tablename = 'scheduled_job'",
                    schema,
                )
            }
            assert "uq_scheduled_active_chat_kind" not in indexes
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                """
                INSERT INTO scheduled_job
                    (id, kind, chat_id, fire_at, payload, state, attempts,
                     claim_token, claimed_at, created_at, updated_at)
                VALUES
                    ('old', 'linger', 'c', '2026-01-03T00:00:00+00:00'::timestamptz,
                     '{}'::jsonb, 'claimed', 0, 'tok-old',
                     '2026-01-03T00:00:00+00:00'::timestamptz,
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '2026-01-03T00:00:00+00:00'::timestamptz),
                    ('new', 'linger', 'c', '2026-01-02T00:00:00+00:00'::timestamptz,
                     '{}'::jsonb, 'pending', 0, NULL, NULL,
                     '2026-01-02T00:00:00+00:00'::timestamptz,
                     '2026-01-02T00:00:00+00:00'::timestamptz)
                """
            )
            await conn.execute(
                """
                INSERT INTO delegate_task
                    (id, chat_id, prompt, state, preemptible, cancel_requested,
                     result, created_at, updated_at)
                VALUES
                    ('cb', 'c', 'p', 'callback_pending', FALSE, FALSE,
                     '失败通知',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '2026-01-01T00:00:00+00:00'::timestamptz)
                """
            )
            await conn.execute(
                """
                INSERT INTO audit (kind, chat_id, ts, payload)
                VALUES
                    ('job_execution_started', 'mig',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "mig-job", "round_id": "r-start", '
                     '"owner_token": "tok", "forget_version": 2}'::jsonb),
                    ('job_pending_recovery', 'mig',
                     '2026-01-01T00:00:01+00:00'::timestamptz,
                     '{"job_id": "mig-job", "round_id": "r-journal", '
                     '"pending_outcome": "silent", '
                     '"payload": {"events": []}, "senders": [["u1", "甲"]], '
                     '"profiles": [{"key": "k", "value": "v"}], '
                     '"owner_token": "tok", "forget_version": 2}'::jsonb)
                """
            )
        finally:
            await conn.close()
        alembic("upgrade", "0036", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO chat_forget (chat_id, version) VALUES ('mig', 2)"
            )
        finally:
            await conn.close()
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            jobs = await conn.fetch(
                "select id, state, claim_token from scheduled_job order by id"
            )
            row = await conn.fetchrow(
                "select state, result, pending_state from delegate_task where id = 'cb'"
            )
            recovery = await conn.fetchrow(
                "select chat_id, started_round_id, started_owner_token, "
                "started_forget_version, journal_round_id, "
                "journal_pending_outcome, journal_payload, journal_senders, "
                "journal_forget_version from job_recovery "
                "where job_id = 'mig-job'"
            )
        finally:
            await conn.close()
        assert [(r["id"], r["state"], r["claim_token"]) for r in jobs] == [
            ("new", "pending", None),
            ("old", "cancelled", None),
        ]
        assert row is not None
        assert row["state"] == "callback_pending"
        assert row["result"] == "失败通知"
        assert row["pending_state"] == "uncertain"
        assert recovery is not None
        assert recovery["chat_id"] == "mig"
        assert recovery["started_round_id"] == "r-start"
        assert recovery["started_owner_token"] == "tok"
        assert recovery["started_forget_version"] == 2
        assert recovery["journal_round_id"] == "r-journal"
        assert recovery["journal_pending_outcome"] == "silent"
        journal_payload = recovery["journal_payload"]
        journal_senders = recovery["journal_senders"]
        if isinstance(journal_payload, str):
            journal_payload = json.loads(journal_payload)
        if isinstance(journal_senders, str):
            journal_senders = json.loads(journal_senders)
        assert journal_payload == {"events": []}
        assert journal_senders == [["u1", "甲"]]
        assert recovery["journal_forget_version"] == 2
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_backfill_prefers_current_forget_version_evidence() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_mig_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        alembic("upgrade", "0038", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 2)"
            )
            await conn.execute(
                """
                INSERT INTO audit (kind, chat_id, ts, payload)
                VALUES
                    ('job_execution_started', 'c1',
                     '2026-01-02T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-started", "round_id": "round-new", '
                     '"owner_token": null, "forget_version": 2}'::jsonb),
                    ('job_execution_started', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-started", "round_id": "round-old", '
                     '"owner_token": "tok-old", "forget_version": 1}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-04T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-journal", "round_id": "new-null", '
                     '"pending_outcome": "silent", "payload": null, '
                     '"senders": null, "profiles": null, '
                     '"owner_token": null, "forget_version": 2}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-journal", "round_id": "old-full", '
                     '"pending_outcome": "memory_failed", '
                     '"payload": {"events": [{"description": "旧正文"}]}, '
                     '"senders": [["u1", "旧"]], '
                     '"profiles": [{"key": "k", "value": "old"}], '
                     '"owner_token": "tok-old-journal", '
                     '"forget_version": 1}'::jsonb)
                """
            )
        finally:
            await conn.close()
        alembic("upgrade", "0039", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            started = await conn.fetchrow(
                "SELECT started_round_id, started_owner_token, "
                "started_forget_version FROM job_recovery "
                "WHERE job_id = 'j-started'"
            )
            journal = await conn.fetchrow(
                "SELECT journal_round_id, journal_pending_outcome, "
                "journal_payload, journal_forget_version FROM job_recovery "
                "WHERE job_id = 'j-journal'"
            )
        finally:
            await conn.close()
        assert started is not None
        assert started["started_round_id"] == "round-new"
        assert started["started_owner_token"] is None
        assert started["started_forget_version"] == 2
        assert journal is not None
        assert journal["journal_round_id"] == "new-null"
        assert journal["journal_pending_outcome"] == "silent"
        journal_payload = journal["journal_payload"]
        if isinstance(journal_payload, str):
            journal_payload = json.loads(journal_payload)
        assert journal_payload is None
        assert journal["journal_forget_version"] == 2
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_backfill_cross_batch_current_version_filtering() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r13_backfill_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        alembic("upgrade", "0038", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 2)"
            )
            await conn.execute(
                """
                INSERT INTO audit (kind, chat_id, ts, payload)
                VALUES
                    ('job_pending_recovery', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-cross", "round_id": "r1", '
                     '"pending_outcome": "memory_failed", '
                     '"payload": {"events": [{"description": "旧正文"}]}, '
                     '"senders": [["u1", "旧"]], '
                     '"profiles": [{"key": "k", "value": "old"}], '
                     '"owner_token": "tok-old", "forget_version": 1}'::jsonb)
                """
            )
            await conn.execute(
                """
                INSERT INTO audit (kind, chat_id, ts, payload)
                SELECT 'job_execution_started', 'c1',
                       '2026-01-01T00:00:00+00:00'::timestamptz,
                       jsonb_build_object(
                           'job_id', 'filler-' || g,
                           'round_id', 'rf',
                           'forget_version', 2)
                FROM generate_series(1, 1000) AS g
                """
            )
            await conn.execute(
                """
                INSERT INTO audit (kind, chat_id, ts, payload)
                VALUES
                    ('job_pending_recovery', 'c1',
                     '2026-01-02T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-cross", "round_id": "r2", '
                     '"pending_outcome": "silent", "forget_version": 2}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-mixed", "round_id": "round-new", '
                     '"pending_outcome": "silent", '
                     '"payload": {"events": [{"description": "新正文"}]}, '
                     '"senders": [["u1", "新"]], '
                     '"profiles": [{"key": "k", "value": "new"}], '
                     '"owner_token": "tok-new", "forget_version": 2}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-03T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-mixed", "round_id": "bad-missing", '
                     '"pending_outcome": "memory_failed", '
                     '"payload": {"events": [{"description": "旧正文"}]}, '
                     '"senders": [["u1", "旧"]], "profiles": [], '
                     '"owner_token": "tok-bad"}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-04T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-mixed", "round_id": "bad-text", '
                     '"pending_outcome": "memory_failed", '
                     '"payload": {"events": [{"description": "旧正文"}]}, '
                     '"senders": [["u1", "旧"]], "profiles": [], '
                     '"owner_token": "tok-bad", "forget_version": "oops"}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-missing-only", "round_id": "round-lone", '
                     '"pending_outcome": "silent", '
                     '"payload": {"events": []}, "senders": [], '
                     '"profiles": []}'::jsonb),
                    ('job_pending_recovery', 'c1',
                     '2026-01-01T00:00:00+00:00'::timestamptz,
                     '{"job_id": "j-bad-only", "round_id": "round-bad", '
                     '"pending_outcome": "silent", '
                     '"payload": {"events": []}, "senders": [], "profiles": [], '
                     '"forget_version": null}'::jsonb)
                """
            )
        finally:
            await conn.close()
        alembic("upgrade", "0039", schema=schema)
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            cross = await conn.fetchrow(
                "SELECT journal_round_id, journal_pending_outcome, "
                "journal_payload, journal_senders, journal_profiles, "
                "journal_owner_token, journal_forget_version "
                "FROM job_recovery WHERE job_id = 'j-cross'"
            )
            mixed = await conn.fetchrow(
                "SELECT journal_round_id, journal_payload, journal_senders, "
                "journal_profiles, journal_owner_token, journal_forget_version "
                "FROM job_recovery WHERE job_id = 'j-mixed'"
            )
            missing_count = await conn.fetchval(
                "SELECT COUNT(*) FROM job_recovery "
                "WHERE job_id IN ('j-missing-only', 'j-bad-only')"
            )
        finally:
            await conn.close()
        assert cross is not None
        assert cross["journal_round_id"] == "r2"
        assert cross["journal_pending_outcome"] == "silent"
        assert cross["journal_payload"] is None
        assert cross["journal_senders"] is None
        assert cross["journal_profiles"] is None
        assert cross["journal_owner_token"] is None
        assert cross["journal_forget_version"] == 2
        assert mixed is not None
        assert mixed["journal_round_id"] == "round-new"
        mixed_payload = mixed["journal_payload"]
        mixed_senders = mixed["journal_senders"]
        mixed_profiles = mixed["journal_profiles"]
        if isinstance(mixed_payload, str):
            mixed_payload = json.loads(mixed_payload)
        if isinstance(mixed_senders, str):
            mixed_senders = json.loads(mixed_senders)
        if isinstance(mixed_profiles, str):
            mixed_profiles = json.loads(mixed_profiles)
        assert mixed_payload == {"events": [{"description": "新正文"}]}
        assert mixed_senders == [["u1", "新"]]
        assert mixed_profiles == [{"key": "k", "value": "new"}]
        assert mixed["journal_owner_token"] == "tok-new"
        assert mixed["journal_forget_version"] == 2
        assert missing_count == 0
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_qdrant_collections() -> None:
    suffix = uuid.uuid4().hex[:8]
    episodic = f"test_epi_{suffix}"
    store = QdrantStore(
        QDRANT_URL, episodic=episodic, checkpoint=f"test_ckpt_{suffix}", dim=4
    )
    try:
        await store.ensure_collections()
        await store.ensure_collections()
        await store.upsert(episodic, "p1", [1.0, 0.0, 0.0, 0.0], {"x": 1})
        hits = await store.search(episodic, [1.0, 0.0, 0.0, 0.0])
        assert hits and hits[0].id == "p1"
        assert await store.list_ids(episodic) == ["p1"]
        await store.delete(episodic, "p1")
        assert await store.search(episodic, [1.0, 0.0, 0.0, 0.0]) == []
    finally:
        for name in (episodic, f"test_ckpt_{suffix}"):
            await store._client.delete_collection(name)
        await store.close()


async def test_embed_commit_into_qdrant() -> None:
    suffix = uuid.uuid4().hex[:8]
    episodic = f"test_epi_{suffix}"
    store = QdrantStore(
        QDRANT_URL, episodic=episodic, checkpoint=f"test_ckpt_{suffix}", dim=4
    )

    class Emb:
        async def embed(self, texts: list[str]) -> list[list[float]]:
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

    try:
        await store.ensure_collections()
        n = await embed_commit(
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="聊了天",
                        occurred_at=datetime.now(UTC),
                    )
                ]
            ),
            round_id="r1",
            chat_id="c1",
            vectors=store,
            embedder=Emb(),
            collection=episodic,
        )
        assert n == 1
        hits = await store.search(episodic, [1.0, 0.0, 0.0, 0.0])
        assert hits and hits[0].id == "r1:event:0"
        assert hits[0].payload["chat_id"] == "c1"
    finally:
        for name in (episodic, f"test_ckpt_{suffix}"):
            await store._client.delete_collection(name)
        await store.close()


async def test_crash_recovery_on_pg() -> None:
    """崩溃演练：悬挂 running 回合 + 重启恢复。"""
    from datetime import timedelta

    from sqlalchemy import select

    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, TriggerKind
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.ingest import SqlIngestJobs
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import round as round_t

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    try:
        r = Round(chat_id="crash:1", trigger=TriggerKind.MESSAGE)
        store = SqlRoundStore(db)
        await store.create(r)
        r.start(1)
        async with db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == r.id)
                .values(
                    state="running",
                    created_at=datetime.now(UTC) - timedelta(minutes=30),
                )
            )
        assert await recover_stale(db, MemoryAudit()) >= 1
        async with db.session() as s:
            state = (
                await s.execute(select(round_t.c.state).where(round_t.c.id == r.id))
            ).scalar_one()
        assert state == "failed"
        assert await SqlIngestJobs(db).take_note("crash:1") is not None
    finally:
        await db.dispose()


async def test_fifty_concurrent_rounds() -> None:
    """门 3 压测：50 个不同 chat 同跑，全量走门/回合/提交/归档。"""
    import asyncio

    from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, SentEntry
    from dxkuma_agent.memory.sent_log import InMemorySentLog
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.round_config import RoundConfig
    from dxkuma_agent.runner.service import RoundService
    from dxkuma_agent.storage.affect import SqlAffect
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.presence import SqlPresence

    class Ok:
        async def execute(
            self,
            round,
            events,
            tx,
            note=None,
            preamble="",
            energy=0.0,
            unlock=1.0,
        ) -> None:
            key = await tx.send("ok")
            await tx.sent(key, f"out:{round.id}")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=[events[0].sender_id],
                            description="ok",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id=f"out:{round.id}",
                            content="ok",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    audit = MemoryAudit()
    svc = RoundService(
        Ok(),
        InMemorySentLog(),
        audit,
        max_sends=4,
        wall_seconds=60,
        concurrency=50,
        queue_limit=200,
        debounce_seconds=0,
        db=db,
        presence=SqlPresence(db),
        affect=SqlAffect(db),
        config=RoundConfig(read_delay_base=0),
    )
    suffix = uuid.uuid4().hex[:8]
    events = [
        InboundEvent(
            message_id=f"m{i}",
            chat=ChatKey("press", Scope.PRIVATE, f"{suffix}-{i}"),
            sender_id=f"u{i}",
            sender_name="u",
            text="hi",
        )
        for i in range(50)
    ]
    try:
        await asyncio.gather(*(svc.submit(e) for e in events))
        await svc._dispatcher.join()
    finally:
        await svc.close()
        await db.dispose()
    assert svc._dispatcher.errors == []
    archived = [r for r in audit.rows if r["kind"] == "round_archived"]
    assert len(archived) == 50


async def test_postgres_forget_serializes_with_pending_journal() -> None:
    """CLI P1：journal 持有 Callback 锁期间 forget 完成后不得残留恢复负载。"""
    import asyncio
    from datetime import timedelta

    from sqlalchemy import delete, select, text

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat, forget_version
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import JOURNAL_KIND, SqlJobOutcomes
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t

    class Vec:
        async def delete(self, collection: str, point: object) -> None: ...

    alembic("upgrade", "head")
    db_a = Database(PG_DSN)
    db_b = Database(PG_DSN)
    chat_id = f"pg-forget-{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    calls = SqlCallbacks(db_a)
    outcomes = SqlJobOutcomes(db_a)
    now = datetime.now(UTC)
    try:
        cb_id = await calls.add(
            chat_id, content="结果", fire_at=now - timedelta(seconds=1)
        )
        token = await calls.claim(cb_id, now=now)
        assert token is not None
        b_task: list[asyncio.Task[dict[str, int]]] = []

        async def racing_guard(session) -> bool:
            ok = await calls.owned(cb_id, token, session=session)
            if ok and not b_task:
                b_task.append(asyncio.create_task(forget_chat(db_b, Vec(), chat_id)))
                await asyncio.sleep(0.2)
            return ok

        applied = await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="old-round",
            pending_outcome="silent",
            guard=racing_guard,
            forget_version=0,
        )
        assert applied
        assert b_task
        await b_task[0]
        async with db_a.session() as s:
            rows = (
                await s.execute(
                    select(audit_t.c.id).where(
                        audit_t.c.kind == JOURNAL_KIND,
                        audit_t.c.payload["job_id"].as_string() == job_id,
                    )
                )
            ).all()
        assert rows == []
        async with db_a.session() as s:
            recovery_rows = (
                await s.execute(
                    text("SELECT job_id FROM job_recovery WHERE job_id = :job_id"),
                    {"job_id": job_id},
                )
            ).all()
        assert recovery_rows == []
        assert await forget_version(db_a, chat_id) == 1
        assert await calls.state(cb_id) is None
    finally:
        async with db_a.session() as s:
            await s.execute(delete(audit_t).where(audit_t.c.chat_id == chat_id))
            await s.execute(delete(cb_t).where(cb_t.c.chat_id == chat_id))
            if (
                await s.execute(text("SELECT to_regclass('job_recovery')"))
            ).scalar_one() is not None:
                await s.execute(
                    text("DELETE FROM job_recovery WHERE chat_id = :chat_id"),
                    {"chat_id": chat_id},
                )
            await s.execute(delete(cf_t).where(cf_t.c.chat_id == chat_id))
        await db_a.dispose()
        await db_b.dispose()


async def test_postgres_job_recovery_roundtrip() -> None:
    from sqlalchemy import delete, select, text

    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import audit as audit_t

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    outcomes = SqlJobOutcomes(db)
    chat_id = f"pg-recovery-{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    try:
        assert await outcomes.mark_started(
            job_id,
            chat_id=chat_id,
            round_id="round-start",
            owner_token="token-1",
            forget_version=0,
        )
        payload = {"events": [{"description": "负载"}]}
        observed = datetime.now(UTC)
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-journal",
            pending_outcome="silent",
            payload=payload,
            senders=[["u1", "甲"]],
            profiles=[{"key": "k", "value": "v"}],
            owner_token="token-2",
            forget_version=0,
            observed_at=observed + timedelta(seconds=1),
        )
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-journal-2",
            pending_outcome="memory_failed",
            payload={"events": [{"description": "更新"}]},
            senders=[["u2", "乙"]],
            profiles=[{"key": "k2", "value": "v2"}],
            owner_token="token-3",
            forget_version=0,
            observed_at=observed + timedelta(seconds=2),
        )
        marker = await outcomes.started(job_id)
        journal = await outcomes.journaled_pending(job_id)
        assert marker is not None
        assert (marker.outcome, marker.round_id) == ("uncertain", "round-start")
        assert journal is not None
        assert journal.round_id == "round-journal-2"
        assert journal.pending_outcome == "memory_failed"
        assert journal.payload == {"events": [{"description": "更新"}]}
        assert journal.senders == [["u2", "乙"]]
        assert journal.profiles == [{"key": "k2", "value": "v2"}]
        async with db.session() as s:
            trace = (
                (
                    await s.execute(
                        select(audit_t.c.payload).where(
                            audit_t.c.kind == "job_pending_recovery",
                            audit_t.c.chat_id == chat_id,
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert trace and all("payload" not in body for body in trace)
    finally:
        async with db.session() as s:
            await s.execute(delete(audit_t).where(audit_t.c.chat_id == chat_id))
            if (
                await s.execute(text("SELECT to_regclass('job_recovery')"))
            ).scalar_one() is not None:
                await s.execute(
                    text("DELETE FROM job_recovery WHERE chat_id = :chat_id"),
                    {"chat_id": chat_id},
                )
        await db.dispose()


async def test_postgres_concurrent_forget_versions() -> None:
    import asyncio

    from sqlalchemy import delete

    from dxkuma_agent.storage.cleanup import forget_chat, forget_version
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import chat_forget as chat_forget_t

    class Vec:
        async def delete(self, collection: str, point: object) -> None: ...

    alembic("upgrade", "head")
    db_a = Database(PG_DSN)
    db_b = Database(PG_DSN)
    fresh_chat = f"pg-forget-fresh-{uuid.uuid4().hex[:8]}"
    existing_chat = f"pg-forget-existing-{uuid.uuid4().hex[:8]}"
    try:
        await asyncio.gather(
            forget_chat(db_a, Vec(), fresh_chat),
            forget_chat(db_b, Vec(), fresh_chat),
        )
        assert await forget_version(db_a, fresh_chat) == 2

        async with db_a.session() as s:
            await s.execute(
                chat_forget_t.insert().values(chat_id=existing_chat, version=5)
            )
        await asyncio.gather(
            forget_chat(db_a, Vec(), existing_chat),
            forget_chat(db_b, Vec(), existing_chat),
        )
        assert await forget_version(db_a, existing_chat) == 7
    finally:
        async with db_a.session() as s:
            await s.execute(
                delete(chat_forget_t).where(
                    chat_forget_t.c.chat_id.in_([fresh_chat, existing_chat])
                )
            )
        await db_a.dispose()
        await db_b.dispose()


async def test_postgres_job_recovery_downgrade_roundtrip_preserves_payload() -> None:
    from sqlalchemy import delete

    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    outcomes = SqlJobOutcomes(db)
    chat_id = f"pg-downgrade-{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    payload = {"events": [{"description": "降级前负载"}]}
    try:
        assert await outcomes.mark_started(
            job_id,
            chat_id=chat_id,
            round_id="round-start",
            owner_token="token-start",
            forget_version=0,
        )
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-journal",
            pending_outcome="memory_failed",
            payload=payload,
            senders=[["u1", "甲"]],
            profiles=[{"key": "k", "value": "v"}],
            owner_token="token-journal",
            forget_version=0,
            observed_at=datetime.now(UTC) + timedelta(seconds=1),
        )
    finally:
        await db.dispose()

    alembic("downgrade", "0038")
    alembic("upgrade", "head")

    db = Database(PG_DSN)
    outcomes = SqlJobOutcomes(db)
    try:
        marker = await outcomes.started(job_id)
        journal = await outcomes.journaled_pending(job_id)
    finally:
        async with db.session() as s:
            await s.execute(delete(audit_t).where(audit_t.c.chat_id == chat_id))
            await s.execute(delete(jr_t).where(jr_t.c.chat_id == chat_id))
        await db.dispose()
    assert marker is not None
    assert (marker.outcome, marker.round_id) == ("uncertain", "round-start")
    assert journal is not None
    assert journal.round_id == "round-journal"
    assert journal.pending_outcome == "memory_failed"
    assert journal.payload == payload
    assert journal.senders == [["u1", "甲"]]
    assert journal.profiles == [{"key": "k", "value": "v"}]


async def test_postgres_concurrent_callback_registration_respects_limit() -> None:
    import asyncio

    from sqlalchemy import delete, func, select

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t

    alembic("upgrade", "head")
    db_a = Database(PG_DSN)
    db_b = Database(PG_DSN)
    chats: list[str] = []
    try:
        for limit in (1, 3):
            chat_id = f"pg-cb-{limit}-{uuid.uuid4().hex[:8]}"
            chats.append(chat_id)
            calls_a = SqlCallbacks(db_a)
            for i in range(limit - 1):
                await calls_a.add(chat_id, content=f"seed-{i}", source="reminder")

            async def register(
                db: Database,
                content: str,
                *,
                chat_id: str = chat_id,
                keep: int = limit - 1,
            ) -> None:
                calls = SqlCallbacks(db)
                async with calls.transaction() as s:
                    await calls.trim(chat_id, keep=keep, session=s)
                    await asyncio.sleep(0.3)
                    await calls.add(
                        chat_id, content=content, source="reminder", session=s
                    )

            await asyncio.gather(
                register(db_a, "a"),
                register(db_b, "b"),
            )
            async with db_a.session() as s:
                pending = (
                    await s.execute(
                        select(func.count())
                        .select_from(cb_t)
                        .where(cb_t.c.chat_id == chat_id)
                        .where(cb_t.c.state == "pending")
                    )
                ).scalar_one()
            assert pending <= limit, (limit, pending)
            assert pending == limit, (limit, pending)
    finally:
        async with db_a.session() as s:
            await s.execute(delete(cb_t).where(cb_t.c.chat_id.in_(chats)))
            await s.execute(delete(cf_t).where(cf_t.c.chat_id.in_(chats)))
        await db_a.dispose()
        await db_b.dispose()


async def test_postgres_legacy_null_forget_version_recovery_skips_after_forget() -> (
    None
):
    from sqlalchemy import delete, func, select, text, update

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.memory.sent_log import InMemorySentLog
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.service import RoundService
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import fact as fact_t
    from dxkuma_agent.storage.tables import job_completion as jc_t

    class DummyExecutor:
        async def execute(self, *args, **kwargs) -> None:
            return None

    class Vectors:
        async def delete(self, *args, **kwargs) -> None:
            return None

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    chat_id = f"pg-legacy-forget-{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="legacy", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "food",
        "value": "apple",
        "chat_id": chat_id,
        "round_id": "old-round",
        "sensitivity": "normal",
        "category": None,
    }
    outcomes = SqlJobOutcomes(db)
    svc = None
    try:
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id="old-round",
            payload=payload_to_json(payload),
            senders=[["u1", "u"]],
            profiles=[profile],
            pending_outcome="silent",
            forget_version=0,
        )
        async with db.session() as s:
            await s.execute(
                update(jc_t).where(jc_t.c.job_id == job_id).values(forget_version=None)
            )
        svc = RoundService(
            DummyExecutor(),
            InMemorySentLog(),
            MemoryAudit(),
            max_sends=4,
            wall_seconds=1,
            concurrency=1,
            queue_limit=1,
            debounce_seconds=0,
            db=db,
        )
        completion = await svc._load_completion(job_id)
        assert completion is not None
        assert completion.forget_version == 0
        await forget_chat(db, Vectors(), chat_id)
        recovered = await svc._recover_job_memory(completion)
        async with db.session() as s:
            events = (
                await s.execute(
                    select(func.count())
                    .select_from(event_t)
                    .where(event_t.c.chat_id == chat_id)
                )
            ).scalar_one()
            facts = (
                await s.execute(
                    select(func.count())
                    .select_from(fact_t)
                    .where(fact_t.c.user_id == "u1")
                    .where(fact_t.c.key == "food")
                )
            ).scalar_one()
            completion_count = (
                await s.execute(
                    select(func.count())
                    .select_from(jc_t)
                    .where(jc_t.c.job_id == job_id)
                )
            ).scalar_one()
        assert recovered is None
        assert events == 0
        assert facts == 0
        assert completion_count == 0
    finally:
        if svc is not None:
            await svc.close()
        async with db.session() as s:
            await s.execute(delete(event_t).where(event_t.c.chat_id == chat_id))
            await s.execute(
                delete(fact_t)
                .where(fact_t.c.user_id == "u1")
                .where(fact_t.c.key == "food")
            )
            await s.execute(delete(jc_t).where(jc_t.c.chat_id == chat_id))
            await s.execute(
                text("DELETE FROM chat_forget WHERE chat_id = :chat_id"),
                {"chat_id": chat_id},
            )
        await db.dispose()


async def _pg_seed_job_recovery(schema: str, chat_id: str, job_id: str) -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    conn = await asyncpg.connect(admin_url)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            "INSERT INTO chat_forget (chat_id, version) VALUES ($1, 4) "
            "ON CONFLICT (chat_id) DO UPDATE SET version = 4",
            chat_id,
        )
        await conn.execute(
            """
            INSERT INTO job_recovery
                (job_id, chat_id, started_round_id, started_owner_token,
                 started_forget_version, started_at, journal_round_id,
                 journal_pending_outcome, journal_payload, journal_senders,
                 journal_profiles, journal_owner_token,
                 journal_forget_version, journal_at)
            VALUES
                ($1, $2, 'round-start', $3, 4,
                 '2026-01-01T00:00:00+00:00'::timestamptz,
                 'round-journal', 'memory_failed', $4::jsonb, $5::jsonb,
                 $6::jsonb, $7, 4,
                 '2026-01-01T00:00:01+00:00'::timestamptz)
            """,
            job_id,
            chat_id,
            f"{job_id}-start-token",
            json.dumps({"events": [{"description": "降级正文"}]}, ensure_ascii=False),
            json.dumps([["u1", "甲"]], ensure_ascii=False),
            json.dumps([{"key": "k", "value": "v"}], ensure_ascii=False),
            f"{job_id}-journal-token",
        )
    finally:
        await conn.close()


async def _pg_read_job_recovery(schema: str, job_id: str) -> dict | None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    conn = await asyncpg.connect(admin_url)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        row = await conn.fetchrow(
            "SELECT started_round_id, started_owner_token, "
            "started_forget_version, journal_round_id, "
            "journal_pending_outcome, journal_payload, journal_senders, "
            "journal_profiles, journal_owner_token, journal_forget_version "
            "FROM job_recovery WHERE job_id = $1",
            job_id,
        )
    finally:
        await conn.close()
    if row is None:
        return None
    result = dict(row)
    for key in ("journal_payload", "journal_senders", "journal_profiles"):
        if isinstance(result[key], str):
            result[key] = json.loads(result[key])
    return result


async def _pg_alembic(command: str, revision: str, schema: str) -> tuple[bool, str]:
    env = {**os.environ, "DXKUMA_PG_DSN": PG_DSN, "DXKUMA_PG_SCHEMA": schema}
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "alembic",
        command,
        revision,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _out, err = await proc.communicate()
    return proc.returncode == 0, err.decode(errors="replace")


async def _pg_assert_roundtrip(schema: str, chat_id: str, job_id: str) -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    conn = await asyncpg.connect(admin_url)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        traces = await conn.fetch(
            "SELECT kind, payload FROM audit WHERE chat_id = $1 ORDER BY id",
            chat_id,
        )
    finally:
        await conn.close()
    row = await _pg_read_job_recovery(schema, job_id)
    assert row is not None
    assert row["started_round_id"] == "round-start"
    assert row["started_owner_token"] == f"{job_id}-start-token"
    assert row["started_forget_version"] == 4
    assert row["journal_round_id"] == "round-journal"
    assert row["journal_pending_outcome"] == "memory_failed"
    assert row["journal_payload"] == {"events": [{"description": "降级正文"}]}
    assert row["journal_senders"] == [["u1", "甲"]]
    assert row["journal_profiles"] == [{"key": "k", "value": "v"}]
    assert row["journal_owner_token"] == f"{job_id}-journal-token"
    assert row["journal_forget_version"] == 4
    for trace in traces:
        payload = trace["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        assert "payload" not in payload
        assert "owner_token" not in payload


async def _pg_run_roundtrip(
    schema: str, job_id: str, steps: list[tuple[str, str]]
) -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        chat_id = f"{schema}-chat"
        ok, err = await _pg_alembic("upgrade", "0039", schema)
        assert ok, err
        await _pg_seed_job_recovery(schema, chat_id, job_id)
        for command, revision in steps:
            ok, err = await _pg_alembic(command, revision, schema)
            assert ok, err
        await _pg_assert_roundtrip(schema, chat_id, job_id)
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_direct_0039_downgrade_restores_job_recovery() -> None:
    schema = f"dxkuma_r10_direct_{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    await _pg_run_roundtrip(
        schema,
        job_id,
        [("downgrade", "0038"), ("upgrade", "head")],
    )


async def test_postgres_0039_to_0041_downgrade_restores_job_recovery() -> None:
    schema = f"dxkuma_r10_chain_{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    await _pg_run_roundtrip(
        schema,
        job_id,
        [
            ("upgrade", "head"),
            ("downgrade", "0038"),
            ("upgrade", "head"),
        ],
    )


async def test_postgres_large_job_recovery_downgrade_roundtrip() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r10_bulk_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            now = datetime(2026, 1, 1, tzinfo=UTC)
            rows = [
                (
                    f"bulk-job-{i:04d}",
                    "bulk-chat",
                    "r-start",
                    "tok-start",
                    0,
                    now,
                    "r-journal",
                    "silent",
                    json.dumps({"events": [{"description": "x" * 200}]}),
                    json.dumps([["u1", "甲"]]),
                    json.dumps([{"key": "k", "value": "v"}]),
                    "tok-journal",
                    0,
                    now,
                )
                for i in range(600)
            ]
            await conn.executemany(
                """
                INSERT INTO job_recovery
                    (job_id, chat_id, started_round_id, started_owner_token,
                     started_forget_version, started_at, journal_round_id,
                     journal_pending_outcome, journal_payload, journal_senders,
                     journal_profiles, journal_owner_token,
                     journal_forget_version, journal_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10::jsonb,
                        $11::jsonb, $12, $13, $14)
                """,
                rows,
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("downgrade", "0038", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            audit_count = await conn.fetchval(
                "SELECT COUNT(*) FROM audit WHERE chat_id = 'bulk-chat'"
            )
        finally:
            await conn.close()
        assert audit_count == 1200
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM job_recovery WHERE chat_id = 'bulk-chat'"
            )
            payload = await conn.fetchval(
                "SELECT journal_payload FROM job_recovery "
                "WHERE job_id = 'bulk-job-0599'"
            )
        finally:
            await conn.close()
        if isinstance(payload, str):
            payload = json.loads(payload)
        assert count == 600
        assert payload == {"events": [{"description": "x" * 200}]}
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


@pytest.mark.parametrize("entry", ["completion", "started", "journal"])
async def test_postgres_legacy_null_forget_version_snapshot_is_atomic(
    entry: str,
) -> None:
    from contextlib import asynccontextmanager

    from sqlalchemy import delete, func, select, text, update

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.memory.sent_log import InMemorySentLog
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.service import RoundService
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import fact as fact_t
    from dxkuma_agent.storage.tables import job_completion as jc_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    class DummyExecutor:
        async def execute(self, *args, **kwargs) -> None:
            return None

    class Vectors:
        async def delete(self, *args, **kwargs) -> None:
            return None

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    db_forget = Database(PG_DSN)
    chat_id = f"pg-legacy-race-{entry}-{uuid.uuid4().hex[:8]}"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="旧事件", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": f"food-{job_id}",
        "value": "apple",
        "chat_id": chat_id,
        "round_id": "old-round",
        "sensitivity": "normal",
        "category": None,
    }
    outcomes = SqlJobOutcomes(db)
    svc = None
    original_session = db.session
    try:
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id="old-round",
            payload=payload_to_json(payload),
            senders=[["u1", "u"]],
            profiles=[profile],
            pending_outcome="silent",
            forget_version=0,
        )
        if entry == "started":
            assert await outcomes.mark_started(
                job_id,
                chat_id=chat_id,
                round_id="old-round",
                owner_token="tok",
                forget_version=0,
            )
        elif entry == "journal":
            assert await outcomes.journal_pending(
                job_id,
                chat_id=chat_id,
                round_id="old-round",
                pending_outcome="silent",
                payload=payload_to_json(payload),
                senders=[["u1", "u"]],
                profiles=[profile],
                forget_version=0,
            )
            async with db.session() as s:
                await s.execute(delete(jc_t).where(jc_t.c.job_id == job_id))
        async with db.session() as s:
            await s.execute(
                update(jc_t).where(jc_t.c.job_id == job_id).values(forget_version=None)
            )
            if entry == "started":
                await s.execute(
                    update(jr_t)
                    .where(jr_t.c.job_id == job_id)
                    .values(started_forget_version=None)
                )
            elif entry == "journal":
                await s.execute(
                    update(jr_t)
                    .where(jr_t.c.job_id == job_id)
                    .values(journal_forget_version=None)
                )

        table = "job_recovery" if entry != "completion" else "job_completion"
        state = {"saw_target": False, "triggered": False, "active": True}

        @asynccontextmanager
        async def gated_session():
            async with original_session() as s:

                class Session:
                    async def execute(self, statement, *args, **kwargs):
                        sql = str(statement).lower()
                        if (
                            state["active"]
                            and state["saw_target"]
                            and not state["triggered"]
                        ):
                            state["triggered"] = True
                            await forget_chat(db_forget, Vectors(), chat_id)
                        result = await s.execute(statement, *args, **kwargs)
                        if table in sql:
                            state["saw_target"] = True
                        return result

                    def __getattr__(self, name):
                        return getattr(s, name)

                yield Session()

        db.session = gated_session
        svc = RoundService(
            DummyExecutor(),
            InMemorySentLog(),
            MemoryAudit(),
            max_sends=4,
            wall_seconds=1,
            concurrency=1,
            queue_limit=1,
            debounce_seconds=0,
            db=db,
        )
        if entry == "started":
            completion = await outcomes.started(job_id)
        else:
            completion = await svc._load_completion(job_id)
        assert completion is not None
        state["active"] = False
        if not state["triggered"]:
            await forget_chat(db_forget, Vectors(), chat_id)
        if entry == "started":
            applied = await outcomes.record(
                job_id,
                chat_id=chat_id,
                outcome="uncertain",
                round_id=completion.round_id,
                forget_version=completion.forget_version,
            )
            assert applied is False
        else:
            recovered = await svc._recover_job_memory(completion)
            async with db.session() as s:
                events = (
                    await s.execute(
                        select(func.count())
                        .select_from(event_t)
                        .where(event_t.c.chat_id == chat_id)
                    )
                ).scalar_one()
                facts = (
                    await s.execute(
                        select(func.count())
                        .select_from(fact_t)
                        .where(fact_t.c.key == profile["key"])
                    )
                ).scalar_one()
                completed = (
                    await s.execute(
                        select(func.count())
                        .select_from(jc_t)
                        .where(jc_t.c.job_id == job_id)
                    )
                ).scalar_one()
            assert recovered is None
            assert events == 0
            assert facts == 0
            assert completed == 0
        async with db.session() as s:
            if entry == "started":
                completed = (
                    await s.execute(
                        select(func.count())
                        .select_from(jc_t)
                        .where(jc_t.c.job_id == job_id)
                    )
                ).scalar_one()
                assert completed == 0
    finally:
        db.session = original_session
        if svc is not None:
            await svc.close()
        async with db.session() as s:
            await s.execute(delete(event_t).where(event_t.c.chat_id == chat_id))
            await s.execute(delete(fact_t).where(fact_t.c.key == profile["key"]))
            await s.execute(delete(jc_t).where(jc_t.c.chat_id == chat_id))
            await s.execute(delete(jr_t).where(jr_t.c.chat_id == chat_id))
            await s.execute(delete(audit_t).where(audit_t.c.chat_id == chat_id))
            await s.execute(
                text("DELETE FROM chat_forget WHERE chat_id = :chat_id"),
                {"chat_id": chat_id},
            )
        await db_forget.dispose()
        await db.dispose()


def _relative_steps_to(target: str) -> str:
    script = ScriptDirectory.from_config(
        Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
    )
    head = script.get_current_head()
    assert head is not None
    revision = script.get_revision(head)
    steps = 0
    while revision is not None and revision.revision != target:
        down = revision.down_revision
        assert isinstance(down, str)
        revision = script.get_revision(down)
        steps += 1
    assert revision is not None
    return f"-{steps}"


async def test_postgres_relative_downgrade_targets_restore_job_recovery() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    schema = f"dxkuma_r11_rel_{uuid.uuid4().hex[:8]}"
    await _pg_run_roundtrip(
        schema,
        job_id,
        [("downgrade", "-1"), ("upgrade", "0039")],
    )
    pairs = [
        (_relative_steps_to("0039"), "0039"),
        (_relative_steps_to("0038"), "0038"),
    ]
    for relative, absolute in pairs:
        for target in (relative, absolute):
            schema = f"dxkuma_r11_rel_{uuid.uuid4().hex[:8]}"
            admin = await asyncpg.connect(admin_url)
            try:
                await admin.execute(f'CREATE SCHEMA "{schema}"')
            finally:
                await admin.close()
            try:
                chat_id = f"{schema}-chat"
                ok, err = await _pg_alembic("upgrade", "0039", schema)
                assert ok, err
                await _pg_seed_job_recovery(schema, chat_id, job_id)
                ok, err = await _pg_alembic("upgrade", "head", schema)
                assert ok, err
                ok, err = await _pg_alembic("downgrade", target, schema)
                assert ok, err
                conn = await asyncpg.connect(admin_url)
                try:
                    await conn.execute(f'SET search_path TO "{schema}"')
                    downgraded_traces = await conn.fetchval(
                        "SELECT COUNT(*) FROM audit WHERE chat_id = $1",
                        chat_id,
                    )
                finally:
                    await conn.close()
                assert downgraded_traces == 2, target
                ok, err = await _pg_alembic("upgrade", "head", schema)
                assert ok, err
                await _pg_assert_roundtrip(schema, chat_id, job_id)
                conn = await asyncpg.connect(admin_url)
                try:
                    await conn.execute(f'SET search_path TO "{schema}"')
                    upgraded_traces = await conn.fetchval(
                        "SELECT COUNT(*) FROM audit WHERE chat_id = $1",
                        chat_id,
                    )
                finally:
                    await conn.close()
                assert upgraded_traces == 2, target
            finally:
                admin = await asyncpg.connect(admin_url)
                try:
                    await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                finally:
                    await admin.close()


async def test_postgres_segmented_downgrade_restores_audit_once() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r12_seg_{uuid.uuid4().hex[:8]}"
    chat_id = f"{schema}-chat"
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        ok, err = await _pg_alembic("upgrade", "0039", schema)
        assert ok, err
        await _pg_seed_job_recovery(schema, chat_id, job_id)
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        for target in ("0039", "0038"):
            ok, err = await _pg_alembic("downgrade", target, schema)
            assert ok, err
            conn = await asyncpg.connect(admin_url)
            try:
                await conn.execute(f'SET search_path TO "{schema}"')
                traces = await conn.fetch(
                    "SELECT kind, payload FROM audit WHERE chat_id = $1 ORDER BY id",
                    chat_id,
                )
            finally:
                await conn.close()
            assert len(traces) == 2, target
            payloads = [
                json.loads(row["payload"])
                if isinstance(row["payload"], str)
                else row["payload"]
                for row in traces
            ]
            assert {payload["round_id"] for payload in payloads} == {
                "round-start",
                "round-journal",
            }, target
            assert all("owner_token" in payload for payload in payloads), target
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def _pg_wait_for_lock_waiter() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    conn = await asyncpg.connect(admin_url)
    try:
        for _ in range(1000):
            waiting = await conn.fetchval(
                "SELECT COUNT(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND wait_event_type = 'Lock'"
            )
            if waiting:
                return
            await asyncio.sleep(0.01)
    finally:
        await conn.close()
    raise TimeoutError("scheduling timeout: forget transaction did not block on lock")


async def test_postgres_delegate_finish_forget_lock_order() -> None:
    from sqlalchemy import delete, select, text

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    class Vec:
        async def delete(self, collection: str, point: object) -> None: ...

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    db_forget = Database(PG_DSN)
    chat_id = f"pg-lock-finish-{uuid.uuid4().hex[:8]}"
    finished = asyncio.Event()
    release = asyncio.Event()

    class PausingDelegate(SqlDelegate):
        paused = False

        async def finish(self, task_id: str, **kwargs):
            result = await super().finish(task_id, **kwargs)
            if (
                result
                and kwargs.get("state") == "done"
                and kwargs.get("session") is not None
                and not self.paused
            ):
                self.paused = True
                finished.set()
                await release.wait()
            return result

    async def run(prompt: str, chat_id: str) -> str:
        return "done"

    store = PausingDelegate(db)
    calls = SqlCallbacks(db)
    delegator = Delegator(store, calls, run, callback_max_pending=1)
    task = None
    try:
        task_id = await delegator.start(chat_id, "p")
        assert task_id is not None
        task = delegator._tasks[chat_id]
        try:
            await asyncio.wait_for(finished.wait(), timeout=15)
        except TimeoutError as exc:
            raise TimeoutError("scheduling timeout: delegate did not finish") from exc
        forget_task = asyncio.create_task(forget_chat(db_forget, Vec(), chat_id))
        await _pg_wait_for_lock_waiter()
        release.set()
        results = await asyncio.wait_for(
            asyncio.gather(task, forget_task, return_exceptions=True),
            timeout=20,
        )
        errors = [item for item in results if isinstance(item, BaseException)]
        async with db.session() as s:
            delegate_row = (
                (await s.execute(select(dt_t).where(dt_t.c.id == task_id)))
                .mappings()
                .first()
            )
            callbacks = (
                await s.execute(select(cb_t.c.id).where(cb_t.c.chat_id == chat_id))
            ).all()
            version = (
                await s.execute(select(cf_t.c.version).where(cf_t.c.chat_id == chat_id))
            ).scalar_one_or_none()
    finally:
        release.set()
        if task is not None and not task.done():
            await asyncio.gather(task, return_exceptions=True)
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        async with db.session() as s:
            await s.execute(delete(cb_t).where(cb_t.c.chat_id == chat_id))
            await s.execute(delete(dt_t).where(dt_t.c.chat_id == chat_id))
            await s.execute(delete(audit_t).where(audit_t.c.chat_id == chat_id))
            await s.execute(
                text("DELETE FROM chat_forget WHERE chat_id = :chat_id"),
                {"chat_id": chat_id},
            )
        await db_forget.dispose()
        await db.dispose()
    assert errors == []
    assert version == 1
    assert delegate_row is None
    assert callbacks == []


async def test_postgres_delegate_redelivery_and_recovery_forget_lock_order(
    monkeypatch,
) -> None:
    from sqlalchemy import delete, select, text

    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.recovery import recover_delegates
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    class Vec:
        async def delete(self, collection: str, point: object) -> None: ...

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    db_forget = Database(PG_DSN)
    calls = SqlCallbacks(db)
    chat_id = f"pg-lock-redeliver-{uuid.uuid4().hex[:8]}"
    task_id = f"task-{uuid.uuid4().hex[:8]}"

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    try:
        async with db.transaction() as s:
            await s.execute(
                dt_t.insert().values(
                    id=task_id,
                    chat_id=chat_id,
                    prompt="p",
                    state="callback_pending",
                    pending_state="done",
                    preemptible=False,
                    cancel_requested=False,
                    result="恢复结果",
                )
            )
        finished = asyncio.Event()
        release = asyncio.Event()

        class PausingDelegate(SqlDelegate):
            paused = False

            async def complete_pending_callback(
                self, task_id: str, *, session=None
            ) -> bool:
                result = await super().complete_pending_callback(
                    task_id, session=session
                )
                if result and session is not None and not self.paused:
                    self.paused = True
                    finished.set()
                    await release.wait()
                return result

        delegator = Delegator(PausingDelegate(db), calls, run, callback_max_pending=1)
        flush_task = asyncio.create_task(delegator.flush_pending_callbacks(chat_id))
        await asyncio.wait_for(finished.wait(), timeout=15)
        forget_task = asyncio.create_task(forget_chat(db_forget, Vec(), chat_id))
        await _pg_wait_for_lock_waiter()
        release.set()
        results = await asyncio.wait_for(
            asyncio.gather(flush_task, forget_task, return_exceptions=True),
            timeout=20,
        )
        errors = [item for item in results if isinstance(item, BaseException)]
        async with db.session() as s:
            delegate_rows = (
                await s.execute(select(dt_t.c.id).where(dt_t.c.chat_id == chat_id))
            ).all()
            callbacks = (
                await s.execute(select(cb_t.c.id).where(cb_t.c.chat_id == chat_id))
            ).all()
            version = (
                await s.execute(select(cf_t.c.version).where(cf_t.c.chat_id == chat_id))
            ).scalar_one_or_none()
        assert errors == []
        assert version == 1
        assert delegate_rows == []
        assert callbacks == []

        chat_id2 = f"pg-lock-recover-{uuid.uuid4().hex[:8]}"
        task_id2 = f"task-{uuid.uuid4().hex[:8]}"
        async with db.transaction() as s:
            await s.execute(
                dt_t.insert().values(
                    id=task_id2,
                    chat_id=chat_id2,
                    prompt="p",
                    state="callback_pending",
                    pending_state="done",
                    preemptible=False,
                    cancel_requested=False,
                    result="恢复结果2",
                )
            )
        finished2 = asyncio.Event()
        release2 = asyncio.Event()
        original = SqlDelegate.complete_pending_callback
        state = {"paused": False}

        async def pausing_complete(self, task_id: str, *, session=None) -> bool:
            result = await original(self, task_id, session=session)
            if result and session is not None and not state["paused"]:
                state["paused"] = True
                finished2.set()
                await release2.wait()
            return result

        monkeypatch.setattr(SqlDelegate, "complete_pending_callback", pausing_complete)
        recovery_task = asyncio.create_task(
            recover_delegates(db, MemoryAudit(), max_pending=1)
        )
        await asyncio.wait_for(finished2.wait(), timeout=15)
        forget_task2 = asyncio.create_task(forget_chat(db_forget, Vec(), chat_id2))
        await _pg_wait_for_lock_waiter()
        release2.set()
        results2 = await asyncio.wait_for(
            asyncio.gather(recovery_task, forget_task2, return_exceptions=True),
            timeout=20,
        )
        errors2 = [item for item in results2 if isinstance(item, BaseException)]
        async with db.session() as s:
            delegate_rows2 = (
                await s.execute(select(dt_t.c.id).where(dt_t.c.chat_id == chat_id2))
            ).all()
            callbacks2 = (
                await s.execute(select(cb_t.c.id).where(cb_t.c.chat_id == chat_id2))
            ).all()
            version2 = (
                await s.execute(
                    select(cf_t.c.version).where(cf_t.c.chat_id == chat_id2)
                )
            ).scalar_one_or_none()
        assert errors2 == []
        assert version2 == 1
        assert delegate_rows2 == []
        assert callbacks2 == []
    finally:
        monkeypatch.undo()
        async with db.session() as s:
            await s.execute(delete(cb_t).where(cb_t.c.chat_id.like("pg-lock-%")))
            await s.execute(delete(dt_t).where(dt_t.c.chat_id.like("pg-lock-%")))
            await s.execute(delete(audit_t).where(audit_t.c.chat_id.like("pg-lock-%")))
            await s.execute(
                text("DELETE FROM chat_forget WHERE chat_id LIKE 'pg-lock-%'")
            )
        await db_forget.dispose()
        await db.dispose()


async def test_postgres_delegate_cost_and_forget_columns_chain() -> None:
    schema = f"dxkuma_r13_cols_{uuid.uuid4().hex[:8]}"
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()

    async def columns() -> set[str]:
        conn = await asyncpg.connect(admin_url)
        try:
            rows = await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'delegate_task'",
                schema,
            )
            return {str(row["column_name"]) for row in rows}
        finally:
            await conn.close()

    async def row() -> asyncpg.Record:
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            return await conn.fetchrow("SELECT * FROM delegate_task WHERE id = 't1'")
        finally:
            await conn.close()

    try:
        ok, err = await _pg_alembic("upgrade", "0042", schema)
        assert ok, err
        assert await columns()
        # 0007 建表读取当前 metadata，新库 0042 自带新列；先还原成旧表形状。
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "ALTER TABLE delegate_task "
                "DROP COLUMN IF EXISTS cost_tokens, "
                "DROP COLUMN IF EXISTS cost_cache_read, "
                "DROP COLUMN IF EXISTS cost_cache_creation, "
                "DROP COLUMN IF EXISTS forget_version"
            )
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state) "
                "VALUES ('t1', 'c1', 'p1', 'done')"
            )
        finally:
            await conn.close()
        cols = await columns()
        assert not (
            {"cost_tokens", "cost_cache_read", "cost_cache_creation", "forget_version"}
            & cols
        )

        ok, err = await _pg_alembic("upgrade", "0043", schema)
        assert ok, err
        cols = await columns()
        assert {"cost_tokens", "cost_cache_read", "cost_cache_creation"} <= cols
        assert "forget_version" not in cols
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "UPDATE delegate_task SET cost_tokens = 42, cost_cache_read = 5, "
                "cost_cache_creation = 3 WHERE id = 't1'"
            )
        finally:
            await conn.close()
        current = await row()
        assert (
            current["cost_tokens"],
            current["cost_cache_read"],
            current["cost_cache_creation"],
        ) == (42, 5, 3)

        ok, err = await _pg_alembic("upgrade", "0044", schema)
        assert ok, err
        cols = await columns()
        assert {
            "cost_tokens",
            "cost_cache_read",
            "cost_cache_creation",
            "forget_version",
        } <= cols
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "UPDATE delegate_task SET forget_version = 3 WHERE id = 't1'"
            )
        finally:
            await conn.close()
        current = await row()
        assert current["forget_version"] == 3
        assert (
            current["cost_tokens"],
            current["cost_cache_read"],
            current["cost_cache_creation"],
        ) == (42, 5, 3)

        ok, err = await _pg_alembic("downgrade", "0043", schema)
        assert ok, err
        cols = await columns()
        assert "forget_version" not in cols
        assert {"cost_tokens", "cost_cache_read", "cost_cache_creation"} <= cols
        current = await row()
        assert (
            current["cost_tokens"],
            current["cost_cache_read"],
            current["cost_cache_creation"],
        ) == (42, 5, 3)

        ok, err = await _pg_alembic("downgrade", "0042", schema)
        assert ok, err
        cols = await columns()
        assert not (
            {"cost_tokens", "cost_cache_read", "cost_cache_creation", "forget_version"}
            & cols
        )
        current = await row()
        assert (current["id"], current["prompt"], current["state"]) == (
            "t1",
            "p1",
            "done",
        )

        ok, err = await _pg_alembic("upgrade", "0044", schema)
        assert ok, err
        cols = await columns()
        assert {
            "cost_tokens",
            "cost_cache_read",
            "cost_cache_creation",
            "forget_version",
        } <= cols
        current = await row()
        assert current["id"] == "t1"
        assert (
            current["cost_tokens"],
            current["cost_cache_read"],
            current["cost_cache_creation"],
            current["forget_version"],
        ) == (None, None, None, None)
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_0045_validates_columns_and_pending_cost_ledger() -> None:
    schema = f"dxkuma_r14_0045_{uuid.uuid4().hex[:8]}"
    bad_schema = f"dxkuma_r14_bad_{uuid.uuid4().hex[:8]}"
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
        await admin.execute(f'CREATE SCHEMA "{bad_schema}"')
    finally:
        await admin.close()

    try:
        ok, err = await _pg_alembic("upgrade", "0042", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute("DROP TABLE IF EXISTS pending_cost")
            await conn.execute(
                "ALTER TABLE delegate_task "
                "DROP COLUMN IF EXISTS cost_tokens, "
                "DROP COLUMN IF EXISTS cost_cache_read, "
                "DROP COLUMN IF EXISTS cost_cache_creation, "
                "DROP COLUMN IF EXISTS forget_version"
            )
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, updated_at) "
                "VALUES ('t1', 'c1', 'p1', 'done', "
                "'2026-12-20 12:00:00+00')"
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "0044", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "UPDATE delegate_task SET cost_tokens = 42, cost_cache_read = 5, "
                "cost_cache_creation = 3, updated_at = '2026-12-20 12:00:00+00' "
                "WHERE id = 't1'"
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "0045", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            ledger = await conn.fetchrow(
                "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
                "cache_creation, incurred_at FROM pending_cost"
            )
            assert ledger is not None
            assert (
                ledger["task_id"],
                ledger["charge_key"],
                ledger["chat_id"],
                ledger["tokens"],
                ledger["cache_read"],
                ledger["cache_creation"],
            ) == ("t1", "base", "c1", 42, 5, 3)
            assert ledger["incurred_at"].date().isoformat() == "2026-12-20"
            event = await conn.fetchrow(
                "SELECT task_id, charge_key, event_key, chat_id, tokens, "
                "cache_read, cache_creation FROM pending_cost_event "
                "WHERE task_id = 't1' AND charge_key = 'base'"
            )
            assert event is not None
            assert (
                event["event_key"],
                event["chat_id"],
                event["tokens"],
                event["cache_read"],
                event["cache_creation"],
            ) == ("base", "c1", 42, 5, 3)
        finally:
            await conn.close()
        ok, err = await _pg_alembic("downgrade", "0044", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            exists = await conn.fetchval(
                "SELECT to_regclass('pending_cost') IS NOT NULL"
            )
            event_exists = await conn.fetchval(
                "SELECT to_regclass('pending_cost_event') IS NOT NULL"
            )
            assert exists is False
            assert event_exists is False
        finally:
            await conn.close()
        # 0045 校验在旧库同名列不兼容时不能静默成功。
        ok, err = await _pg_alembic("upgrade", "0042", bad_schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{bad_schema}"')
            await conn.execute("DROP TABLE IF EXISTS pending_cost")
            await conn.execute(
                "ALTER TABLE delegate_task "
                "DROP COLUMN IF EXISTS cost_tokens, "
                "DROP COLUMN IF EXISTS cost_cache_read, "
                "DROP COLUMN IF EXISTS cost_cache_creation, "
                "DROP COLUMN IF EXISTS forget_version"
            )
            await conn.execute(
                "ALTER TABLE delegate_task ADD COLUMN "
                "cost_tokens TEXT NOT NULL DEFAULT 'invalid'"
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "0045", bad_schema)
        assert not ok
        assert "cost_tokens" in err
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await admin.execute(f'DROP SCHEMA IF EXISTS "{bad_schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_orphan_pending_cost_ledger_absorbs_concurrent_append(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    class Vec:
        async def delete(self, collection: str, point: object) -> None: ...

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    chat_id = f"pg-ledger-race-{uuid.uuid4().hex[:8]}"
    task_id = f"task-{uuid.uuid4().hex[:8]}"
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if pool == "delegate" and kwargs.get("tokens"):
                entered.set()
                await release.wait()
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    store = SqlDelegate(db)
    cost = BlockingCost(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        await store.create(chat_id, "旧任务")
        row = await store.latest_running(chat_id)
        assert row is not None
        task_id = str(row["id"])
        await store.finish(task_id, state="done", result="ok")
        await forget_chat(db, Vec(), chat_id)
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id=chat_id, cost_key="late"
        )
        flush = asyncio.create_task(delegator.flush_pending_callbacks(chat_id))
        await asyncio.wait_for(entered.wait(), timeout=10)
        assert await store.add_pending_cost(
            task_id, tokens=4, chat_id=chat_id, cost_key="late"
        )
        during = await store.pending_cost_entries(task_id=task_id)
        assert [(entry["tokens"], entry["charge_key"]) for entry in during] == [
            (13, "late")
        ]
        release.set()
        await asyncio.wait_for(flush, timeout=10)
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import cost as cost_t

        async with db.session() as s:
            usage_rows = (
                (await s.execute(select(cost_t).where(cost_t.c.task_id == task_id)))
                .mappings()
                .all()
            )
        used = sum(int(row["tokens"] or 0) for row in usage_rows)
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        release.set()
        await db.dispose()
    assert used == 13
    assert remaining == []


async def test_postgres_pending_cost_event_protocol_roundtrip() -> None:
    from sqlalchemy import delete, select

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import cost as cost_t
    from dxkuma_agent.storage.tables import delegate_task as delegate_t

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)

    async def make_orphan() -> tuple[str, str]:
        chat_id = f"pg-events-{uuid.uuid4().hex[:8]}"
        task_id = await store.create(chat_id, "孤立任务")
        async with db.transaction() as s:
            await s.execute(delete(delegate_t).where(delegate_t.c.id == task_id))
        return chat_id, task_id

    async def task_tokens(task_id: str) -> int:
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(cost_t.c.tokens).where(cost_t.c.task_id == task_id)
                    )
                )
                .scalars()
                .all()
            )
        return sum(int(value or 0) for value in rows)

    try:
        chat_a, task_a = await make_orphan()
        assert await asyncio.gather(
            store.add_pending_cost(
                task_a,
                tokens=9,
                chat_id=chat_a,
                cost_key="late",
                event_key="event-a-1",
            ),
            store.add_pending_cost(
                task_a,
                tokens=4,
                chat_id=chat_a,
                cost_key="late",
                event_key="event-a-2",
            ),
        ) == [True, True]
        entries = await store.pending_cost_entries(task_id=task_a)
        assert [(entry["tokens"], entry["charge_key"]) for entry in entries] == [
            (13, "late")
        ]
        await delegator.flush_pending_callbacks(chat_a)
        assert await store.pending_cost_entries(task_id=task_a) == []
        assert await task_tokens(task_a) == 13

        chat_b, task_b = await make_orphan()
        assert await store.add_pending_cost(
            task_b, tokens=9, chat_id=chat_b, cost_key="late"
        )
        await delegator.flush_pending_callbacks(chat_b)
        assert await task_tokens(task_b) == 9
        assert await store.add_pending_cost(
            task_b, tokens=4, chat_id=chat_b, cost_key="late"
        )
        await delegator.flush_pending_callbacks(chat_b)
        assert await task_tokens(task_b) == 13

        chat_c, task_c = await make_orphan()
        for tokens in (9, 4, 9):
            assert await store.add_pending_cost(
                task_c, tokens=tokens, chat_id=chat_c, cost_key="late"
            )
        entries = await store.pending_cost_entries(task_id=task_c)
        assert [entry["tokens"] for entry in entries] == [13]
        await delegator.flush_pending_callbacks(chat_c)
        assert await store.pending_cost_entries(task_id=task_c) == []
        assert await task_tokens(task_c) == 13
    finally:
        await db.dispose()


async def test_postgres_0045_rejects_bad_shapes_and_roundtrips_ledger() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    names = {
        key: f"dxkuma_r15_0045_{key}_{uuid.uuid4().hex[:6]}"
        for key in (
            "small",
            "big",
            "missing_delegate",
            "broken_pending",
            "match",
            "mismatch",
            "roundtrip",
            "unique_chat",
            "bad_default",
            "chat_mismatch",
            "incurred_mismatch",
            "bad_event",
        )
    }
    admin = await asyncpg.connect(admin_url)
    try:
        for schema in names.values():
            await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()

    async def execute(schema: str, *statements: str) -> None:
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            for statement in statements:
                await conn.execute(statement)
        finally:
            await conn.close()

    async def prepare_legacy(schema: str, cost_type: str) -> None:
        ok, err = await _pg_alembic("upgrade", "0042", schema)
        assert ok, err
        await execute(
            schema,
            "DROP TABLE IF EXISTS pending_cost",
            "ALTER TABLE delegate_task DROP COLUMN IF EXISTS cost_tokens, "
            "DROP COLUMN IF EXISTS cost_cache_read, "
            "DROP COLUMN IF EXISTS cost_cache_creation, "
            "DROP COLUMN IF EXISTS forget_version",
            f"ALTER TABLE delegate_task ADD COLUMN cost_tokens {cost_type}",
            "ALTER TABLE delegate_task ADD COLUMN cost_cache_read INTEGER",
            "ALTER TABLE delegate_task ADD COLUMN cost_cache_creation INTEGER",
            "ALTER TABLE delegate_task ADD COLUMN forget_version INTEGER",
        )

    try:
        for key, cost_type in (("small", "SMALLINT"), ("big", "BIGINT")):
            await prepare_legacy(names[key], cost_type)
            ok, err = await _pg_alembic("upgrade", "0045", names[key])
            assert not ok
            assert "cost_tokens" in err

        ok, err = await _pg_alembic("upgrade", "0044", names["missing_delegate"])
        assert ok, err
        await execute(names["missing_delegate"], "DROP TABLE delegate_task")
        ok, err = await _pg_alembic("upgrade", "0045", names["missing_delegate"])
        assert not ok
        assert "delegate_task" in err

        ok, err = await _pg_alembic("upgrade", "0042", names["broken_pending"])
        assert ok, err
        await execute(
            names["broken_pending"],
            "DROP TABLE pending_cost",
            "CREATE TABLE pending_cost (task_id VARCHAR(64))",
        )
        ok, err = await _pg_alembic("upgrade", "0045", names["broken_pending"])
        assert not ok
        assert "pending_cost" in err

        for key, tokens in (("match", 42), ("mismatch", 41)):
            schema = names[key]
            ok, err = await _pg_alembic("upgrade", "0042", schema)
            assert ok, err
            await execute(
                schema,
                "INSERT INTO delegate_task (id, chat_id, prompt, state, "
                "cost_tokens, cost_cache_read, cost_cache_creation, "
                "forget_version, updated_at) VALUES "
                "('t1', 'c1', 'p', 'done', 42, 5, 3, 0, "
                "'2026-12-20 12:00:00+00')",
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                "tokens, cache_read, cache_creation, incurred_at) VALUES "
                f"('t1', 'base', 'c1', {tokens}, 5, 3, '2026-12-20 12:00:00+00')",
            )
            ok, err = await _pg_alembic("upgrade", "0045", schema)
            if key == "match":
                assert ok, err
                conn = await asyncpg.connect(admin_url)
                try:
                    await conn.execute(f'SET search_path TO "{schema}"')
                    row = await conn.fetchrow(
                        "SELECT tokens FROM pending_cost WHERE task_id = 't1'"
                    )
                finally:
                    await conn.close()
                assert row is not None and row["tokens"] == 42
            else:
                assert not ok
                assert "t1" in err or "不一致" in err

        ok, err = await _pg_alembic("upgrade", "0044", names["unique_chat"])
        assert ok, err
        await execute(
            names["unique_chat"],
            "DROP INDEX ix_pending_cost_chat_id",
            "CREATE UNIQUE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)",
        )
        ok, err = await _pg_alembic("upgrade", "0045", names["unique_chat"])
        assert not ok
        assert "chat_id" in err

        ok, err = await _pg_alembic("upgrade", "0044", names["bad_default"])
        assert ok, err
        await execute(
            names["bad_default"],
            "ALTER TABLE pending_cost ALTER COLUMN created_at "
            "SET DEFAULT '2001-01-01 00:00:00+00'",
        )
        ok, err = await _pg_alembic("upgrade", "0045", names["bad_default"])
        assert not ok
        assert "created_at" in err

        for key, target_chat, incurred in (
            ("chat_mismatch", "other", "2026-12-20 12:00:00+00"),
            ("incurred_mismatch", "c1", "2026-12-19 12:00:00+00"),
        ):
            schema = names[key]
            ok, err = await _pg_alembic("upgrade", "0044", schema)
            assert ok, err
            await execute(
                schema,
                "INSERT INTO delegate_task (id, chat_id, prompt, state, "
                "cost_tokens, cost_cache_read, cost_cache_creation, "
                "forget_version, updated_at) VALUES "
                "('t1', 'c1', 'p', 'done', 42, 5, 3, 0, "
                "'2026-12-20 12:00:00+00')",
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                "tokens, cache_read, cache_creation, incurred_at) VALUES "
                f"('t1', 'base', '{target_chat}', 42, 5, 3, '{incurred}')",
            )
            ok, err = await _pg_alembic("upgrade", "0045", schema)
            assert not ok
            assert "t1" in err or "不一致" in err

        ok, err = await _pg_alembic("upgrade", "0044", names["bad_event"])
        assert ok, err
        await execute(
            names["bad_event"],
            "DROP TABLE pending_cost_event",
            "CREATE TABLE pending_cost_event (task_id VARCHAR(64))",
        )
        ok, err = await _pg_alembic("upgrade", "0045", names["bad_event"])
        assert not ok
        assert "pending_cost_event" in err

        schema = names["roundtrip"]
        ok, err = await _pg_alembic("upgrade", "0042", schema)
        assert ok, err
        await execute(
            schema,
            "DROP TABLE IF EXISTS pending_cost",
            "ALTER TABLE delegate_task DROP COLUMN IF EXISTS cost_tokens, "
            "DROP COLUMN IF EXISTS cost_cache_read, "
            "DROP COLUMN IF EXISTS cost_cache_creation, "
            "DROP COLUMN IF EXISTS forget_version",
            "INSERT INTO delegate_task (id, chat_id, prompt, state, updated_at) "
            "VALUES ('t1', 'c1', 'p', 'done', '2026-12-20 12:00:00+00')",
        )
        ok, err = await _pg_alembic("upgrade", "0044", schema)
        assert ok, err
        await execute(
            schema,
            "UPDATE delegate_task SET cost_tokens = 42, cost_cache_read = 5, "
            "cost_cache_creation = 3 WHERE id = 't1'",
        )
        ok, err = await _pg_alembic("upgrade", "0045", schema)
        assert ok, err
        ok, err = await _pg_alembic("downgrade", "0044", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            exists = await conn.fetchval(
                "SELECT to_regclass('pending_cost') IS NOT NULL"
            )
        finally:
            await conn.close()
        assert exists is False
        ok, err = await _pg_alembic("upgrade", "0045", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            row = await conn.fetchrow(
                "SELECT tokens, cache_read, cache_creation FROM pending_cost "
                "WHERE task_id = 't1'"
            )
        finally:
            await conn.close()
        assert row is not None
        assert (row["tokens"], row["cache_read"], row["cache_creation"]) == (
            42,
            5,
            3,
        )
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            for schema in names.values():
                await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_0047_conflict_event_preserves_uncovered_pending_balance() -> (
    None
):
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r20_0047_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        ok, err = await _pg_alembic("upgrade", "0046", schema)
        assert ok, err
        now = datetime.now(UTC)
        known_cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:mix:base:known").hex
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('mix', 'c1', 'p', 'done', 42, 0, 0, 0, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('mix', 'base', 'c1', 42, 0, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) "
                "VALUES ('mix', 'base', 'known', 'c1', 1, 0, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES ($1, 'delegate', 0.0, 1, 'mix', 'c1', $2)",
                known_cost_id,
                now,
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            pending = await conn.fetchval(
                "SELECT tokens FROM pending_cost WHERE task_id = 'mix' "
                "AND charge_key = 'base'"
            )
            events = await conn.fetch(
                "SELECT tokens FROM pending_cost_event WHERE task_id = 'mix'"
            )
            mirror = await conn.fetchval(
                "SELECT cost_tokens FROM delegate_task WHERE id = 'mix'"
            )
            settled = await conn.fetchval("SELECT sum(tokens) FROM cost")
        finally:
            await conn.close()
        assert pending == 41
        assert sum(row["tokens"] for row in events) == 41
        assert mirror == 41
        assert settled == 1
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_0048_repairs_ledger_stamped_after_old_0047() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r21_0048_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        ok, err = await _pg_alembic("upgrade", "0046", schema)
        assert ok, err
        now = datetime.now(UTC)
        cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:amount:base:known").hex
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('amount', 'c1', 'p', 'done', 9, 0, 0, 0, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('amount', 'base', 'c1', 42, 0, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) "
                "VALUES ('amount', 'base', 'known', 'c1', 1, 0, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES ($1, 'delegate', 0.0, 9, 'amount', 'c1', $2)",
                cost_id,
                now,
            )
            # 模拟旧版 0047 已经执行过：跳过 0047 正文，直接让 head 走 0048。
            await conn.execute("UPDATE alembic_version SET version_num = '0047'")
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            pending = await conn.fetchval(
                "SELECT tokens FROM pending_cost WHERE task_id = 'amount'"
            )
            kinds = [
                row["kind"]
                for row in await conn.fetch(
                    "SELECT kind FROM pending_cost_conflict WHERE task_id = 'amount'"
                )
            ]
        finally:
            await conn.close()
        assert version == "0050"
        assert pending == 33
        # 父版 0049 发现该任务已有 conflict 即跳过整组 legacy 标注；
        # 冻结后的历史迁移保持同一语义。
        assert set(kinds) == {"event_amount_mismatch"}
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_0047_conflicting_amount_and_dims_preserve_balance() -> None:
    admin_url = PG_DSN.replace("postgresql+asyncpg", "postgresql")
    schema = f"dxkuma_r21_conflict_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(admin_url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await admin.close()
    try:
        ok, err = await _pg_alembic("upgrade", "0046", schema)
        assert ok, err
        now = datetime.now(UTC)
        amount_cost_id = uuid.uuid5(
            uuid.NAMESPACE_URL, "dxkuma-cost:amount:base:known"
        ).hex
        dims_cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:dims:base:paid").hex
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('amount', 'c1', 'p', 'done', 9, 0, 0, 0, $1), "
                "('dims', 'c2', 'p', 'done', 1, 0, 0, 0, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('amount', 'base', 'c1', 42, 0, 0, $1, $1, $1), "
                "('dims', 'base', 'c2', 42, 6, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES "
                "('amount', 'base', 'known', 'c1', 1, 0, 0, $1, $1, $1), "
                "('dims', 'base', 'paid', 'c2', 1, 0, 0, $1, $1, $1), "
                "('dims', 'base', 'rest', 'c2', 2, 7, 0, $1, $1, $1)",
                now,
            )
            await conn.execute(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES ($1, 'delegate', 0.0, 9, 'amount', 'c1', $3), "
                "($2, 'delegate', 0.0, 1, 'dims', 'c2', $3)",
                amount_cost_id,
                dims_cost_id,
                now,
            )
        finally:
            await conn.close()
        ok, err = await _pg_alembic("upgrade", "head", schema)
        assert ok, err
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            pending = {
                row["task_id"]: (
                    row["tokens"],
                    row["cache_read"],
                    row["cache_creation"],
                )
                for row in await conn.fetch(
                    "SELECT task_id, tokens, cache_read, cache_creation "
                    "FROM pending_cost"
                )
            }
            event_sums = {
                row["task_id"]: (
                    int(row["tokens"]),
                    int(row["cache_read"]),
                    int(row["cache_creation"]),
                )
                for row in await conn.fetch(
                    "SELECT task_id, coalesce(sum(tokens), 0) AS tokens, "
                    "coalesce(sum(cache_read), 0) AS cache_read, "
                    "coalesce(sum(cache_creation), 0) AS cache_creation "
                    "FROM pending_cost_event GROUP BY task_id"
                )
            }
            conflicts = {
                (row["task_id"], row["kind"])
                for row in await conn.fetch(
                    "SELECT task_id, kind FROM pending_cost_conflict"
                )
            }
        finally:
            await conn.close()
        assert pending == {"amount": (33, 0, 0), "dims": (41, 7, 0)}
        assert event_sums == {"amount": (33, 0, 0), "dims": (41, 7, 0)}
        assert ("amount", "event_amount_mismatch") in conflicts
        assert ("dims", "dimension_overage") in conflicts
    finally:
        admin = await asyncpg.connect(admin_url)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await admin.close()


async def test_postgres_ack_transcript_scrubbed_when_forget_wins_race(
    monkeypatch,
) -> None:
    from sqlalchemy import select

    from dxkuma_agent.runner.state import Round, TriggerKind
    from dxkuma_agent.runner.transaction import RoundTransaction
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import audit as audit_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    alembic("upgrade", "head")
    db = Database(PG_DSN)
    audit = SqlAudit(db)
    chat_id = f"onebot12:group:race-{uuid.uuid4().hex[:8]}"
    round_ = Round(chat_id=chat_id, trigger=TriggerKind.MESSAGE)
    entered = asyncio.Event()
    release = asyncio.Event()
    original_write = SqlAudit.write

    async def gated_write(self, kind: str, **fields) -> None:
        if kind == "round_ack":
            entered.set()
            await release.wait()
        await original_write(self, kind, **fields)

    monkeypatch.setattr(SqlAudit, "write", gated_write)
    tx = RoundTransaction(round_, SqlSentLog(db), audit)
    tx.db = db
    try:
        ack_task = asyncio.create_task(
            tx.ack(
                transcript=[{"message_id": "m1", "text": "FORGOTTEN_ACK"}],
                forget_version=0,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=5)
        await forget_chat(db, NoopVectors(), chat_id)
        release.set()
        await asyncio.wait_for(ack_task, timeout=5)
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(audit_t.c.payload)
                        .where(audit_t.c.kind == "round_ack")
                        .where(audit_t.c.payload["chat_id"].as_string() == chat_id)
                    )
                )
                .scalars()
                .all()
            )
    finally:
        release.set()
        await db.dispose()
    assert len(rows) == 1
    assert "transcript" not in rows[0]
    assert rows[0].get("transcript_purged") is True
