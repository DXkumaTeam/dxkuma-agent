import pytest
from sqlalchemy import select

from dxkuma_agent.memory.sent_log import DuplicateSend
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import audit


async def test_reserve_and_duplicate(db: Database) -> None:
    log = SqlSentLog(db)
    await log.reserve("k1", round_id="r1", chat_id="g:1", content="hi")
    with pytest.raises(DuplicateSend):
        await log.reserve("k1", round_id="r1", chat_id="g:1", content="hi")


async def test_commit_and_lookup(db: Database) -> None:
    log = SqlSentLog(db)
    await log.reserve("k1", round_id="r1", chat_id="g:1", content="hi")
    await log.commit("k1", "m1")
    rec = await log.by_message("m1")
    assert rec is not None and rec.content == "hi"
    assert [r.key for r in await log.by_round("r1")] == ["k1"]


async def test_release(db: Database) -> None:
    log = SqlSentLog(db)
    await log.reserve("k1", round_id="r1", chat_id="g:1", content="hi")
    await log.release("k1")
    assert await log.by_round("r1") == []


async def test_audit_persists(db: Database) -> None:
    await SqlAudit(db).write("round_ack", round_id="r1")
    async with db.session() as s:
        rows = (await s.execute(select(audit))).mappings().all()
    assert rows[0]["kind"] == "round_ack"
    assert rows[0]["payload"] == {"round_id": "r1"}


async def test_round_store_roundtrip(db: Database) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import round as round_t

    store = SqlRoundStore(db)
    r = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    await store.create(r)
    assert await store.stale(10) == []
    r.start(5)
    r.committed = True
    await store.close(r)
    async with db.session() as s:
        await s.execute(
            round_t.update()
            .where(round_t.c.id == r.id)
            .values(
                state=RoundState.RUNNING,
                created_at=datetime.now(UTC) - timedelta(minutes=20),
            )
        )
    assert await store.stale(10) == [(r.id, "g:1")]

    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.storage.ingest import SqlIngestJobs

    count = await recover_stale(db, MemoryAudit())
    assert count == 1
    async with db.session() as s:
        row = (
            await s.execute(select(round_t.c.state).where(round_t.c.id == r.id))
        ).scalar_one()
    assert row == "failed"
    jobs = SqlIngestJobs(db)
    assert await jobs.take_note("g:1") == "上回合异常中断，部分记忆可能缺失"
    assert await jobs.take_note("g:1") is None


async def test_recover_stale_without_age_window(db: Database) -> None:
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, TriggerKind
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import round as round_t

    r = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    await SqlRoundStore(db).create(r)
    assert await recover_stale(db, MemoryAudit(), minutes=0) == 1
    async with db.session() as s:
        state = (
            await s.execute(select(round_t.c.state).where(round_t.c.id == r.id))
        ).scalar_one()
    assert state == "failed"


async def test_recover_stale_file_db_no_self_lock(tmp_path) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import round as round_t

    fdb = Database(f"sqlite+aiosqlite:///{tmp_path / 'file.db'}")
    await fdb.create_all()
    try:
        store = SqlRoundStore(fdb)
        rounds = [
            Round(chat_id="g:1", trigger=TriggerKind.MESSAGE),
            Round(chat_id="g:2", trigger=TriggerKind.MESSAGE),
        ]
        for r in rounds:
            await store.create(r)
        async with fdb.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id.in_([r.id for r in rounds]))
                .values(
                    state=RoundState.RUNNING,
                    created_at=datetime.now(UTC) - timedelta(minutes=20),
                )
            )
        assert await recover_stale(fdb, MemoryAudit()) == 2
    finally:
        await fdb.dispose()


async def test_sqlite_memory_shares_sessions_and_starts_empty_on_reopen() -> None:
    from sqlalchemy.pool import StaticPool

    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite:///:memory:")
    await db.create_all()
    assert isinstance(db._engine.pool, StaticPool)
    try:
        async with db.session() as s:
            await s.execute(
                round_t.insert().values(
                    id="r1", chat_id="c", trigger="message", state="done"
                )
            )
        async with db.session() as s:
            assert (await s.execute(select(round_t.c.id))).scalar_one() == "r1"
    finally:
        await db.dispose()

    reopened = Database("sqlite+aiosqlite:///:memory:")
    await reopened.create_all()
    try:
        async with reopened.session() as s:
            assert (await s.execute(select(round_t.c.id))).all() == []
    finally:
        await reopened.dispose()


async def test_sqlite_file_dsn_still_persists(tmp_path) -> None:
    from sqlalchemy.pool import StaticPool

    from dxkuma_agent.storage.tables import round as round_t

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'persist.db').as_posix()}"
    db = Database(dsn)
    assert not isinstance(db._engine.pool, StaticPool)
    await db.create_all()
    try:
        async with db.session() as s:
            await s.execute(
                round_t.insert().values(
                    id="r1", chat_id="c", trigger="message", state="done"
                )
            )
    finally:
        await db.dispose()

    reopened = Database(dsn)
    await reopened.create_all()
    try:
        async with reopened.session() as s:
            assert (await s.execute(select(round_t.c.id))).scalar_one() == "r1"
    finally:
        await reopened.dispose()


async def test_sqlite_memory_session_rolls_back_without_leaking_uncommitted() -> None:
    import asyncio

    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite:///:memory:")
    await db.create_all()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def writer() -> None:
        with pytest.raises(RuntimeError):
            async with db.session() as s:
                await s.execute(
                    round_t.insert().values(
                        id="r1", chat_id="c", trigger="message", state="done"
                    )
                )
                entered.set()
                await release.wait()
                raise RuntimeError("rollback")

    async def reader() -> list[str]:
        async with db.session() as s:
            return list((await s.execute(select(round_t.c.id))).scalars().all())

    try:
        writing = asyncio.create_task(writer())
        await asyncio.wait_for(entered.wait(), timeout=5)
        reading = asyncio.create_task(reader())
        await asyncio.sleep(0)
        assert not reading.done()
        release.set()
        await asyncio.wait_for(writing, timeout=5)
        assert await asyncio.wait_for(reading, timeout=5) == []
    finally:
        release.set()
        await db.dispose()


async def test_sqlite_memory_nested_same_task_session_shares_transaction() -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite:///:memory:")
    await db.create_all()
    try:
        with pytest.raises(RuntimeError, match="rollback"):
            async with db.session() as outer:
                await outer.execute(
                    round_t.insert().values(
                        id="r1", chat_id="c", trigger="message", state="done"
                    )
                )
                await outer.flush()
                async with db.session() as inner:
                    visible = list(
                        (await inner.execute(select(round_t.c.id))).scalars().all()
                    )
                assert visible == ["r1"]
                raise RuntimeError("rollback")
        async with db.session() as fresh:
            rows = list((await fresh.execute(select(round_t.c.id))).scalars().all())
        assert rows == []
    finally:
        await db.dispose()


async def test_audit_sanitizes_exception_text_without_colon(db: Database) -> None:
    import json

    audit_sink = SqlAudit(db)
    await audit_sink.write(
        "reflection_error",
        chat_id="c",
        error=str(RuntimeError("TEST_SECRET_ARG")),
    )
    await audit_sink.write(
        "reflection_error",
        chat_id="c",
        error=RuntimeError("SECRET_OBJECT"),
    )
    await audit_sink.write(
        "reflection_error",
        chat_id="c",
        reason=str(RuntimeError("REASON_SECRET_ARG")),
    )
    await audit_sink.write("ingest_degraded", chat_id="c", reason="no_commit")
    rows = await audit_sink.recent(10)
    payloads = [dict(row["payload"]) for row in rows]
    encoded = json.dumps(payloads, ensure_ascii=False)
    assert "TEST_SECRET_ARG" not in encoded
    assert "SECRET_OBJECT" not in encoded
    assert "REASON_SECRET_ARG" not in encoded
    assert {"chat_id": "c"} in payloads
    assert {"chat_id": "c", "error_type": "RuntimeError"} in payloads
    assert all(
        "reason" not in payload and "error" not in payload for payload in payloads
    )


async def test_recover_stale_consumes_transcript_into_memory_and_archive() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.ingest import SqlIngestJobs
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import archive as archive_t
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store = SqlRoundStore(db)
    round_ = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    await store.create(round_)
    async with db.session() as s:
        await s.execute(
            round_t.update()
            .where(round_t.c.id == round_.id)
            .values(state=RoundState.RUNNING)
        )
    await SqlAudit(db).write(
        "round_ack",
        round_id=round_.id,
        chat_id="g:1",
        forget_version=0,
        transcript=[
            {
                "message_id": "m1",
                "sender_id": "u1",
                "sender_name": "阿一",
                "text": "崩溃前的用户消息",
                "at": datetime.now(UTC).timestamp(),
                "synthetic": False,
                "is_bot": False,
            }
        ],
    )
    log = SqlSentLog(db)
    await log.reserve("k1", round_id=round_.id, chat_id="g:1", content="已发回复")
    await log.commit("k1", "out1")
    try:
        audit = MemoryAudit()
        assert await recover_stale(db, audit, minutes=0) == 1
        async with db.session() as s:
            events = (await s.execute(select(event_t))).mappings().all()
            archives = (await s.execute(select(archive_t))).mappings().all()
        assert any("崩溃前的用户消息" in row["description"] for row in events)
        assert sorted(row["content"] for row in archives) == sorted(
            ["已发回复", "崩溃前的用户消息"]
        )
        jobs = SqlIngestJobs(db)
        assert await jobs.take_note("g:1") == "上回合异常中断，部分记忆可能缺失"
        assert await jobs.take_note("g:1") is None
        assert any(row["kind"] == "ingest_recovered" for row in audit.rows)
    finally:
        await db.dispose()


async def test_ephemeral_recovery_drops_unengaged_transcript_and_scrubs_audit() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import archive as archive_t
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    try:
        store = SqlRoundStore(db)
        round_ = Round(chat_id="onebot11:group:g1", trigger=TriggerKind.SLOW_INTERRUPT)
        await store.create(round_)
        async with db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id="onebot11:group:g1",
            forget_version=0,
            retention="ephemeral",
            transcript=[
                {
                    "message_id": "m1",
                    "sender_id": "u1",
                    "sender_name": "阿一",
                    "text": "EPHEMERAL",
                    "at": datetime.now(UTC).timestamp(),
                    "synthetic": False,
                    "is_bot": False,
                }
            ],
        )
        await recover_stale(db, audit, minutes=0)
        async with db.session() as s:
            events = (await s.execute(select(event_t))).mappings().all()
            archives = (await s.execute(select(archive_t))).mappings().all()
            acks = (
                (
                    await s.execute(
                        select(audit_t.c.payload).where(audit_t.c.kind == "round_ack")
                    )
                )
                .scalars()
                .all()
            )
            recovered = (
                (
                    await s.execute(
                        select(audit_t.c.payload).where(
                            audit_t.c.kind == "ingest_recovered"
                        )
                    )
                )
                .scalars()
                .all()
            )
    finally:
        await db.dispose()
    assert events == [] and archives == []
    assert len(acks) == 1
    assert "transcript" not in acks[0] and acks[0].get("transcript_purged") is True
    assert len(recovered) == 1
    assert recovered[0]["events"] == 0 and recovered[0]["archived"] == 0
    assert recovered[0].get("ephemeral_dropped") is True


async def test_recovery_skips_duplicate_event_when_round_core_committed() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry
    from dxkuma_agent.memory.write import write_commit
    from dxkuma_agent.runner.recovery import recover_stale
    from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
    from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.rounds import SqlRoundStore
    from dxkuma_agent.storage.tables import archive as archive_t
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import round as round_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    try:
        store = SqlRoundStore(db)
        round_ = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
        await store.create(round_)
        async with db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id="g:1",
            forget_version=0,
            transcript=[
                {
                    "message_id": "m1",
                    "sender_id": "u1",
                    "sender_name": "阿一",
                    "text": "崩溃前的用户消息",
                    "at": datetime.now(UTC).timestamp(),
                    "synthetic": False,
                    "is_bot": False,
                }
            ],
        )
        await write_commit(
            db,
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="已正常提交",
                        occurred_at=datetime.now(UTC),
                    )
                ]
            ),
            "g:1",
            round_id=round_.id,
            speaker_id="u1",
        )
        await write_archive(
            db,
            [
                ArchiveEntry(
                    chat_id="g:1",
                    role="user",
                    sender_id="u1",
                    content="崩溃前的用户消息",
                    occurred_at=datetime.now(UTC),
                    round_id=round_.id,
                    kind="turn",
                    seq=0,
                )
            ],
        )
        await recover_stale(db, audit, minutes=0)
        async with db.session() as s:
            events = (await s.execute(select(event_t))).mappings().all()
            archives = (await s.execute(select(archive_t))).mappings().all()
            recovered = (
                (
                    await s.execute(
                        select(audit_t.c.payload).where(
                            audit_t.c.kind == "ingest_recovered"
                        )
                    )
                )
                .scalars()
                .all()
            )
    finally:
        await db.dispose()
    assert len(events) == 1
    assert events[0]["description"] == "已正常提交"
    assert len(archives) == 1
    assert len(recovered) == 1
    assert recovered[0]["events"] == 0
    assert recovered[0]["archived"] == 0


async def test_take_note_keeps_failed_ingest_job_pending() -> None:
    from dxkuma_agent.storage.ingest import SqlIngestJobs

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        jobs = SqlIngestJobs(db)
        job_id = await jobs.enqueue("r1", "g:1", "no_commit")
        await jobs.mark_failed(job_id, "RuntimeError")
        pending = await jobs.pending()
        assert [row["id"] for row in pending] == [job_id]
        assert pending[0]["state"] == "pending"
        assert await jobs.take_note("g:1") is not None
        pending = await jobs.pending()
        assert [row["id"] for row in pending] == [job_id]
        assert pending[0]["noted"] is True
        assert await jobs.take_note("g:1") is None
        await jobs.mark_ingested(job_id)
        assert await jobs.pending() == []
    finally:
        await db.dispose()
