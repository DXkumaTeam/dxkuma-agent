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
