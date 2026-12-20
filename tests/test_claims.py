from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.schedule import SqlSchedule
from dxkuma_agent.storage.tables import callback as cb_t
from dxkuma_agent.storage.tables import scheduled_job as job_t


@pytest.fixture
async def db() -> AsyncGenerator[Database]:
    database = Database("sqlite+aiosqlite://")
    await database.create_all()
    yield database
    await database.dispose()


async def test_callback_claim_exclusive_and_owner_guarded(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    cb_id = await callbacks.add(
        "onebot12:private:1", content="x", fire_at=now - timedelta(seconds=1)
    )
    first = await callbacks.claim(cb_id, now=now)
    assert isinstance(first, str) and first
    assert await callbacks.claim(cb_id, now=now) is None
    assert await callbacks.due(now) == []

    later = now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
    assert [row["id"] for row in await callbacks.due(later)] == [cb_id]
    second = await callbacks.claim(cb_id, now=later)
    assert isinstance(second, str) and second and second != first
    assert await callbacks.done(cb_id, token=first) is False
    assert await callbacks.done(cb_id, token=second) is True
    async with db.session() as s:
        state = (
            await s.execute(select(cb_t.c.state).where(cb_t.c.id == cb_id))
        ).scalar_one()
    assert state == "delivered"


async def test_schedule_claim_exclusive_and_owner_guarded(db: Database) -> None:
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    job_id = await schedule.schedule_linger(
        "onebot12:private:1", fire_at=now - timedelta(seconds=1), payload={}
    )
    first = await schedule.claim(job_id, now=now)
    assert isinstance(first, str) and first
    assert await schedule.claim(job_id, now=now) is None
    assert await schedule.due(now) == []

    later = now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
    assert [row["id"] for row in await schedule.due(later)] == [job_id]
    second = await schedule.claim(job_id, now=later)
    assert isinstance(second, str) and second and second != first
    assert await schedule.finish(job_id, token=first) is False
    assert await schedule.finish(job_id, token=second) is True
    async with db.session() as s:
        state = (
            await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
        ).scalar_one()
    assert state == "done"


async def test_claimed_linger_is_invalidated_by_cancel_or_new_schedule(
    db: Database,
) -> None:
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    chat = "onebot12:private:1"
    past = now - timedelta(seconds=1)
    later = now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)

    job_id = await schedule.schedule_linger(chat, fire_at=past, payload={})
    assert await schedule.claim(job_id, now=now)
    assert await schedule.cancel(chat) == 1
    assert await schedule.due(later) == []

    old_id = await schedule.schedule_linger(chat, fire_at=past, payload={})
    old_token = await schedule.claim(old_id, now=now)
    assert old_token
    new_id = await schedule.schedule_linger(
        chat, fire_at=past + timedelta(seconds=10), payload={}
    )
    assert [row["id"] for row in await schedule.due(later)] == [new_id]
    assert await schedule.finish(old_id, token=old_token) is False
    assert not await schedule.owned(old_id, old_token)


async def test_expired_claim_is_not_owned_or_renewable(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    cb_id = await callbacks.add(
        "onebot12:private:1", content="x", fire_at=now - timedelta(seconds=1)
    )
    job_id = await schedule.schedule_linger(
        "onebot12:private:1", fire_at=now - timedelta(seconds=1), payload={}
    )
    cb_token = await callbacks.claim(cb_id, now=now)
    job_token = await schedule.claim(job_id, now=now)
    assert cb_token and job_token
    expired = now - timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
    async with db.session() as s:
        await s.execute(
            cb_t.update().where(cb_t.c.id == cb_id).values(claimed_at=expired)
        )
        await s.execute(
            job_t.update().where(job_t.c.id == job_id).values(claimed_at=expired)
        )
    assert not await callbacks.owned(cb_id, cb_token)
    assert not await schedule.owned(job_id, job_token)
    assert not await callbacks.renew(cb_id, cb_token)
    assert not await schedule.renew(job_id, job_token)


async def test_startup_recovery_keeps_valid_leases(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    cb_id = await callbacks.add(
        "onebot12:private:1", content="x", fire_at=now - timedelta(seconds=1)
    )
    cb_token = await callbacks.claim(cb_id, now=now)
    assert cb_token
    job_id = await schedule.schedule_linger(
        "onebot12:private:1", fire_at=now - timedelta(seconds=1), payload={}
    )
    job_token = await schedule.claim(job_id, now=now)
    assert job_token

    assert await callbacks.recover_claimed() == 0
    assert await schedule.recover_claimed() == 0
    assert await callbacks.claim(cb_id, now=now) is None
    assert await schedule.claim(job_id, now=now) is None

    expired = now - timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
    async with db.session() as s:
        await s.execute(
            cb_t.update().where(cb_t.c.id == cb_id).values(claimed_at=expired)
        )
        await s.execute(
            job_t.update().where(job_t.c.id == job_id).values(claimed_at=expired)
        )
    assert await callbacks.recover_claimed() == 1
    assert await schedule.recover_claimed() == 1
    assert await callbacks.claim(cb_id, now=now) is not None
    assert await schedule.claim(job_id, now=now) is not None


async def test_old_linger_guard_does_not_cancel_newer_schedule(tmp_path) -> None:
    import asyncio
    from contextlib import asynccontextmanager

    class PausingSession:
        def __init__(self, session, entered, release) -> None:
            self._session = session
            self._entered = entered
            self._release = release
            self._paused = False

        async def execute(self, stmt, *args, **kwargs):
            result = await self._session.execute(stmt, *args, **kwargs)
            sql = str(stmt)
            if (
                not self._paused
                and "SELECT scheduled_job.id" in sql
                and "scheduled_job.claim_token" in sql
            ):
                self._paused = True
                self._entered.set()
                await self._release.wait()
            return result

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 't05.db').as_posix()}"
    db_a = Database(dsn)
    db_b = Database(dsn)
    await db_a.create_all()
    await db_b.create_all()
    schedule_a = SqlSchedule(db_a)
    schedule_b = SqlSchedule(db_b)
    chat = "onebot12:private:1"
    now = datetime.now(UTC)
    old_id = await schedule_a.schedule_linger(chat, fire_at=now, payload={"n": "old"})
    old_token = await schedule_a.claim(old_id, now=now)
    assert old_token
    entered = asyncio.Event()
    release = asyncio.Event()
    original_session = db_a.session

    @asynccontextmanager
    async def pausing_session():
        async with original_session() as session:
            yield PausingSession(session, entered, release)

    db_a.session = pausing_session
    try:
        replacing = asyncio.create_task(
            schedule_a.schedule_linger(
                chat,
                fire_at=now + timedelta(seconds=5),
                payload={"n": "old-new"},
                guard=(old_id, old_token),
            )
        )
        await entered.wait()
        new_id = await schedule_b.schedule_linger(
            chat, fire_at=now + timedelta(seconds=5), payload={"n": "new"}
        )
        release.set()
        await replacing
        async with db_a.session() as s:
            rows = (
                (
                    await s.execute(
                        select(job_t.c.id, job_t.c.state, job_t.c.payload)
                        .where(job_t.c.chat_id == chat)
                        .where(job_t.c.state.in_(("pending", "claimed")))
                    )
                )
                .mappings()
                .all()
            )
        assert len(rows) == 1
        assert rows[0]["id"] == new_id
        assert rows[0]["state"] == "pending"
        assert rows[0]["payload"] == {"n": "new"}
    finally:
        await db_a.dispose()
        await db_b.dispose()


async def test_expired_token_cannot_finish_or_retry(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    old = now - timedelta(seconds=CLAIM_LEASE_SECONDS + 10)
    chat = "onebot12:private:1"

    async def expired_callback() -> tuple[str, str]:
        cb_id = await callbacks.add(chat, content="x", fire_at=now)
        token = await callbacks.claim(cb_id, now=now)
        assert token
        async with db.session() as s:
            await s.execute(
                cb_t.update().where(cb_t.c.id == cb_id).values(claimed_at=old)
            )
        return cb_id, token

    done_id, done_token = await expired_callback()
    assert await callbacks.done(done_id, token=done_token) is False
    defer_id, defer_token = await expired_callback()
    assert await callbacks.defer(defer_id, token=defer_token) is False
    retry_id, retry_token = await expired_callback()
    assert (
        await callbacks.retry(retry_id, token=retry_token, now=now, backoff_seconds=0)
        == 0
    )
    job_id = await schedule.schedule_linger(chat, fire_at=now, payload={})
    job_token = await schedule.claim(job_id, now=now)
    assert job_token
    async with db.session() as s:
        await s.execute(
            job_t.update().where(job_t.c.id == job_id).values(claimed_at=old)
        )
    assert await schedule.finish(job_id, token=job_token) is False
    async with db.session() as s:
        cb_states = (
            (
                await s.execute(
                    select(cb_t.c.state).where(
                        cb_t.c.id.in_((done_id, defer_id, retry_id))
                    )
                )
            )
            .scalars()
            .all()
        )
        job_state = (
            await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
        ).scalar_one()
    assert set(cb_states) == {"claimed"}
    assert job_state == "claimed"


async def test_stale_candidate_claim_respects_backoff(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    cb_id = await callbacks.add(
        "onebot12:private:1", content="x", fire_at=now - timedelta(seconds=1)
    )
    candidates = await callbacks.due(now)
    assert [row["id"] for row in candidates] == [cb_id]
    token = await callbacks.claim(cb_id, now=now)
    assert token
    attempts = await callbacks.retry(
        cb_id, token=token, max_attempts=3, backoff_seconds=600, now=now
    )
    assert attempts == 1
    assert await callbacks.due(now) == []
    assert await callbacks.claim(cb_id, now=now) is None


async def test_sqlite_guard_insert_rechecks_after_other_session_cancel(
    tmp_path,
) -> None:
    import asyncio

    from dxkuma_agent.runner.transaction import JobInvalidated

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t14.db').as_posix()}"
    db_a = Database(dsn)
    db_b = Database(dsn)
    await db_a.create_all()
    calls_a = SqlCallbacks(db_a)
    calls_b = SqlCallbacks(db_b)
    chat = "onebot12:private:1"
    parent = await calls_a.add(chat, content="parent")
    token = await calls_a.claim(parent, now=datetime.now(UTC))
    assert token
    checked = asyncio.Event()
    resume = asyncio.Event()
    guard_calls = 0

    async def guard(session) -> None:
        nonlocal guard_calls
        guard_calls += 1
        if not await calls_a.owned(parent, token, session=session):
            raise JobInvalidated(parent)
        if guard_calls == 1:
            checked.set()
            await resume.wait()

    task = asyncio.create_task(
        calls_a.add(chat, content="child", guard=lambda s: guard(s))
    )
    try:
        await checked.wait()
        assert await calls_b.cancel(parent)
        resume.set()
        raised = False
        try:
            await task
        except JobInvalidated:
            raised = True
        async with db_a.session() as s:
            children = (
                (
                    await s.execute(
                        select(cb_t.c.id)
                        .where(cb_t.c.chat_id == chat)
                        .where(cb_t.c.id != parent)
                    )
                )
                .scalars()
                .all()
            )
        assert raised
        assert children == []
    finally:
        resume.set()
        await db_a.dispose()
        await db_b.dispose()


async def test_stale_linger_guard_returns_none(db: Database) -> None:
    schedule = SqlSchedule(db)
    now = datetime.now(UTC)
    chat = "onebot12:private:1"
    job_id = await schedule.schedule_linger(chat, fire_at=now, payload={})
    token = await schedule.claim(job_id, now=now)
    assert token
    await schedule.cancel(chat)
    rejected = await schedule.schedule_linger(
        chat,
        fire_at=now + timedelta(seconds=5),
        payload={},
        guard=(job_id, token),
    )
    assert rejected is None
    assert await schedule.due(now + timedelta(seconds=10)) == []
