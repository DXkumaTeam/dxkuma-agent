"""第 24 轮复审的真实 PostgreSQL 回归：租约副作用、恢复载体与迁移回环。"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import select, text, update

from dxkuma_agent.memory.commit import CommitPayload, EventEntry, SentEntry
from dxkuma_agent.runner import service as service_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_stale
from dxkuma_agent.runner.state import TriggerKind
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import ingest_job as ingest_job_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import pending_cost_conflict as conflict_t
from dxkuma_agent.storage.tables import recall_state as recall_t
from dxkuma_agent.storage.tables import round as round_t
from tests.test_integration_r23 import (
    ADMIN_URL,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)
from tests.test_r23_regressions import (
    Batch,
    GateKind,
    TriggerPath,
    event,
    make_service,
)

pytestmark = pytest.mark.integration


async def test_postgres_relative_downgrade_keeps_provenance_meta() -> None:
    schema = await create_schema()
    try:
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            first = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
        finally:
            await conn.close()
        assert first == "clean"
        alembic("downgrade", "-1", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            retained = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
        finally:
            await conn.close()
        assert version == "0051"
        assert retained == "clean"
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            after = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
        finally:
            await conn.close()
        assert version == "0052"
        assert after == "clean"
    finally:
        await drop_schema(schema)


async def test_postgres_archive_guard_blocks_old_payload_after_takeover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    other = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        started = asyncio.Event()
        release = asyncio.Event()

        class OldExecutor:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                started.set()
                await release.wait()
                key = await tx.send("hi")
                await tx.sent(key, "late-old")
                await tx.commit(
                    CommitPayload(
                        events=[
                            EventEntry(
                                participants=["u1"],
                                description="hello",
                                occurred_at=datetime.now(UTC),
                            )
                        ],
                        sent=[
                            SentEntry(
                                message_id="late-old",
                                content="OLD_PAYLOAD",
                                chat_id=round_.chat_id,
                                sent_at=datetime.now(UTC),
                                expects_reply=True,
                            )
                        ],
                    )
                )

        svc = make_service(
            OldExecutor(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )

        async def expire() -> None:
            async with other.session() as s:
                await s.execute(
                    update(round_t)
                    .where(round_t.c.owner_id.is_not(None))
                    .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                )
            assert await recover_stale(other, SqlAudit(other), minutes=0) == 1

        original = service_mod.write_archive

        async def interleave(*args, **kwargs):
            await expire()
            return await original(*args, **kwargs)

        monkeypatch.setattr(service_mod, "write_archive", interleave)
        ev = event(text="用户消息")
        task = asyncio.create_task(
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
        await asyncio.wait_for(started.wait(), timeout=3)
        release.set()
        outcome = await asyncio.wait_for(task, timeout=8)
        async with db.session() as s:
            contents = (await s.execute(select(archive_t.c.content))).scalars().all()
            state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert outcome.ownership_lost is True
        assert "OLD_PAYLOAD" not in contents
        assert state == "failed"
    finally:
        release.set()
        await svc.close()
        await other.dispose()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_drive_guard_blocks_override_after_takeover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    other = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        drive = SqlDrive(db)

        class Executor:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                key = await tx.send("hi", expects_reply=True)
                await tx.sent(key, "out")
                await tx.commit(
                    CommitPayload(
                        events=[
                            EventEntry(
                                participants=["u1"],
                                description="hello",
                                occurred_at=datetime.now(UTC),
                            )
                        ],
                        sent=[
                            SentEntry(
                                message_id="out",
                                content="hi",
                                chat_id=round_.chat_id,
                                sent_at=datetime.now(UTC),
                                expects_reply=True,
                            )
                        ],
                    )
                )

        svc = make_service(
            Executor(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
            drive=drive,
        )

        async def expire() -> None:
            async with other.session() as s:
                await s.execute(
                    update(round_t)
                    .where(round_t.c.owner_id.is_not(None))
                    .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                )
            assert await recover_stale(other, SqlAudit(other), minutes=0) == 1

        original = drive.arm_override

        async def arm(*args, **kwargs):
            await expire()
            return await original(*args, **kwargs)

        monkeypatch.setattr(drive, "arm_override", arm)
        ev = event(text="用户消息")
        outcome = await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.REACTIVE,
            round_trigger=TriggerKind.MESSAGE,
            skip_delay=True,
        )
        async with db.session() as s:
            row = (
                (
                    await s.execute(
                        select(recall_t).where(recall_t.c.chat_id == str(ev.chat))
                    )
                )
                .mappings()
                .first()
            )
            state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert outcome.ownership_lost is True
        assert state == "failed"
        assert row is None or row["override_until"] is None
    finally:
        await svc.close()
        await other.dispose()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_ephemeral_delegate_scrubbed_before_late_completion() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        chat = event().chat
        release = asyncio.Event()
        holder: dict[str, Any] = {}

        async def provider(prompt: str, chat_id: str) -> str:
            await release.wait()
            return "summary " + prompt

        boss = Delegator(SqlDelegate(db), SqlCallbacks(db), provider)

        class Silent:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                await tx.ensure_active()
                task_id = await boss.start(
                    str(chat),
                    events[0].text,
                    preemptible=True,
                    forget_version=tx.forget_version,
                    owner_guard=tx.check_owner_in,
                )
                holder["task_id"] = task_id
                holder["task"] = boss._tasks[str(chat)]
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

        svc = make_service(
            Silent(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )
        ev = event(text="EPHEMERAL_PG")
        try:
            outcome = await svc._run(
                Batch(str(chat), [ev]),
                chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.SLOW_INTERRUPT,
                skip_delay=True,
            )
            assert outcome.delivered_sends == 0
            release.set()
            await asyncio.wait_for(holder["task"], timeout=5)
            async with db.session() as s:
                row = (
                    (
                        await s.execute(
                            select(delegate_t).where(
                                delegate_t.c.id == holder["task_id"]
                            )
                        )
                    )
                    .mappings()
                    .one()
                )
                callbacks = (
                    await s.execute(
                        select(callback_t).where(callback_t.c.chat_id == str(chat))
                    )
                ).all()
            assert row["prompt"] == ""
            assert row["result"] is None
            assert row["state"] == "cancelled"
            assert callbacks == []
        finally:
            release.set()
    finally:
        await svc.close()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_failed_registration_keeps_ephemeral_round_reclaimable() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    other = database_for_schema(schema)
    tag = uuid.uuid4().hex[:8]
    chat = event(chat_id=f"ep-{tag}").chat
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)

        class Silent:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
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

        svc = make_service(
            Silent(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )

        async def cancel(*args, **kwargs):
            raise asyncio.CancelledError()

        audit.scrub_transcript = cancel  # type: ignore[method-assign]
        async with other.session() as s:
            await s.execute(
                text(
                    "ALTER TABLE ingest_job ADD CONSTRAINT nojob_r24 "
                    f"CHECK (chat_id NOT LIKE '%{tag}%')"
                )
            )
        ev = event(chat_id=f"ep-{tag}", text="EPHEMERAL_PG")
        try:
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
        finally:
            async with other.session() as s:
                await s.execute(
                    text("ALTER TABLE ingest_job DROP CONSTRAINT nojob_r24")
                )
        assert await recover_stale(other, SqlAudit(other), minutes=0) == 1
        async with db.session() as s:
            round_state = (
                await s.execute(
                    select(round_t.c.state).where(round_t.c.chat_id == str(chat))
                )
            ).scalar_one()
            jobs = (
                (
                    await s.execute(
                        select(ingest_job_t).where(ingest_job_t.c.chat_id == str(chat))
                    )
                )
                .mappings()
                .all()
            )
        assert round_state in {"failed", "archived"}
        assert jobs and all(job["state"] == "ingested" for job in jobs)
        rows = await SqlAudit(db).recent(kind="round_ack", chat_id=str(chat))
        assert rows and rows[-1]["payload"].get("transcript_purged") is True
        assert "EPHEMERAL_PG" not in str(rows[-1]["payload"])
    finally:
        await svc.close()
        await other.dispose()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_failed_registration_keeps_archive_round_reclaimable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    other = database_for_schema(schema)
    tag = uuid.uuid4().hex[:8]
    chat = event(chat_id=f"ar-{tag}").chat
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)

        class Sender:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                key = await tx.send("hi")
                await tx.sent(key, "out-r24")
                await tx.commit(
                    CommitPayload(
                        events=[
                            EventEntry(
                                participants=["u1"],
                                description="hello",
                                occurred_at=datetime.now(UTC),
                            )
                        ],
                        sent=[
                            SentEntry(
                                message_id="out-r24",
                                content="hi",
                                chat_id=round_.chat_id,
                                sent_at=datetime.now(UTC),
                                expects_reply=True,
                            )
                        ],
                    )
                )

        svc = make_service(
            Sender(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )
        original = service_mod.write_archive

        async def broken(*args, **kwargs):
            raise OSError("archive down")

        monkeypatch.setattr(service_mod, "write_archive", broken)
        async with other.session() as s:
            await s.execute(
                text(
                    "ALTER TABLE ingest_job ADD CONSTRAINT nojob_r24_ar "
                    f"CHECK (chat_id NOT LIKE '%{tag}%')"
                )
            )
        ev = event(chat_id=f"ar-{tag}", text="用户消息")
        try:
            await svc._run(
                Batch(str(chat), [ev]),
                chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.REACTIVE,
                round_trigger=TriggerKind.MESSAGE,
                skip_delay=True,
            )
        finally:
            async with other.session() as s:
                await s.execute(
                    text("ALTER TABLE ingest_job DROP CONSTRAINT nojob_r24_ar")
                )
            monkeypatch.setattr(service_mod, "write_archive", original)
        assert await recover_stale(other, SqlAudit(other), minutes=0) == 1
        async with db.session() as s:
            rows = (await s.execute(select(archive_t.c.content))).scalars().all()
            jobs = (
                (
                    await s.execute(
                        select(ingest_job_t).where(ingest_job_t.c.chat_id == str(chat))
                    )
                )
                .mappings()
                .all()
            )
            state = (await s.execute(select(round_t.c.state))).scalar_one()
        assert rows
        assert jobs and all(job["state"] == "ingested" for job in jobs)
        assert state == "failed"
    finally:
        await svc.close()
        await other.dispose()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_outbox_base_replacement_and_identity_conflict(
    tmp_path: Path,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        store = SqlDelegate(db)
        cost = SqlCost(db)
        task_id = await store.create("c", "base")
        await store.finish(task_id, state="done", result="ok")
        outbox = tmp_path / "outbox"
        delegator = Delegator(
            store, SqlCallbacks(db), _never_run, cost=cost, outbox_dir=str(outbox)
        )
        at = datetime.now(UTC)
        assert delegator._write_outbox(
            "c",
            task_id,
            [{"event_key": "event1", "tokens": 9, "incurred_at": at}],
            at,
            charge_key="base",
        )
        assert delegator._write_outbox(
            "c",
            task_id,
            [
                {
                    "event_key": "event2",
                    "tokens": 4,
                    "incurred_at": at + timedelta(seconds=1),
                }
            ],
            at + timedelta(seconds=1),
            charge_key="base",
        )
        await delegator.flush_pending_callbacks("c")
        assert await _task_cost_tokens(db, task_id) == 13
        assert not list(outbox.glob(f"{task_id}*.json"))
        for tokens, when in ((9, at), (4, at + timedelta(seconds=1))):
            assert delegator._write_outbox(
                "c",
                task_id,
                [{"event_key": "same-key", "tokens": tokens, "incurred_at": when}],
                when,
                charge_key="late",
            )
        await delegator.flush_pending_callbacks("c")
        assert await _task_cost_tokens(db, task_id) == 13
        async with db.session() as s:
            pending = (
                (
                    await s.execute(
                        select(pending_t.c.tokens).where(pending_t.c.task_id == task_id)
                    )
                )
                .scalars()
                .all()
            )
            kinds = (
                (
                    await s.execute(
                        select(conflict_t.c.kind).where(conflict_t.c.task_id == task_id)
                    )
                )
                .scalars()
                .all()
            )
        assert sum(int(value or 0) for value in pending) == 13
        assert set(kinds) == {"event_identity_conflict"}
        assert not list(outbox.glob(f"{task_id}.late.*.json"))
    finally:
        await db.dispose()
        await drop_schema(schema)


async def _never_run(prompt: str, chat_id: str) -> str:
    return "unused"


async def _task_cost_tokens(db, task_id: str) -> int:
    from dxkuma_agent.storage.tables import cost as cost_t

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
