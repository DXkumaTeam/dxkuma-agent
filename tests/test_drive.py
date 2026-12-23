from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest

from dxkuma_agent.presence.temporal import period, time_since
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database


def test_time_since_thresholds() -> None:
    now = datetime(2026, 1, 1, 12, tzinfo=UTC)
    assert time_since(now, None) == ""
    assert time_since(now, now - timedelta(minutes=5)) == ""
    assert "半小时" in time_since(now, now - timedelta(minutes=45))
    assert "3 小时" in time_since(now, now - timedelta(hours=3))
    assert "2 天" in time_since(now, now - timedelta(days=2))


def test_period() -> None:
    assert period(3) == "深夜"
    assert period(7) == "清晨"
    assert period(10) == "上午"
    assert period(15) == "下午"
    assert period(21) == "晚上"


@pytest.fixture
async def drive() -> AsyncGenerator[SqlDrive]:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    yield SqlDrive(db)
    await db.dispose()


async def test_state_due_defer_override(drive: SqlDrive) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    await drive.reset("c", now=now, base_seconds=10)
    assert await drive.due(now) == []
    assert len(await drive.due(now + timedelta(seconds=11))) == 1
    await drive.defer("c", now=now, seconds=30)
    assert await drive.due(now + timedelta(seconds=11)) == []
    assert len(await drive.due(now + timedelta(seconds=31))) == 1
    await drive.arm_override("c", now=now, seconds=5)
    assert len(await drive.due(now + timedelta(seconds=6))) == 1
    await drive.clear_override("c")


async def test_attempts_land_and_expire(drive: SqlDrive) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    a1 = await drive.add_attempt("c", "r1", now=now)
    assert await drive.due_attempts(now, window_seconds=60) == []
    due = await drive.due_attempts(now + timedelta(seconds=61), window_seconds=60)
    assert [r["id"] for r in due] == [a1]
    await drive.land_latest("c", now=now)
    assert (
        await drive.due_attempts(now + timedelta(seconds=61), window_seconds=60) == []
    )
    a2 = await drive.add_attempt("c", "r2", now=now)
    await drive.mark(a2, "fell_flat")
    assert (
        await drive.due_attempts(now + timedelta(seconds=61), window_seconds=60) == []
    )


async def test_due_intents(drive: SqlDrive) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import intent

    now = datetime(2026, 1, 1, tzinfo=UTC)
    async with drive._db.session() as s:
        await s.execute(
            intent.insert().values(
                id="i1", chat_id="c", content="x", fire_at=now - timedelta(seconds=1)
            )
        )
        await s.execute(
            intent.insert().values(
                id="i2", chat_id="c", content="y", fire_at=now + timedelta(hours=1)
            )
        )
        await s.execute(intent.insert().values(id="i3", chat_id="c", content="z"))
    due = await drive.due_intents("c", now)
    assert {r["id"] for r in due} == {"i1", "i3"}
    await drive.take_intent("i1")
    async with drive._db.session() as s:
        state = (
            await s.execute(select(intent.c.state).where(intent.c.id == "i1"))
        ).scalar_one()
    assert state == "fired"


async def test_sqlite_override_due_is_utc_aware_for_tick_path() -> None:
    from dxkuma_agent.domain import ChatKey, Scope
    from dxkuma_agent.entry_reactive import _tick_path

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    now = datetime.now(UTC)
    chat = ChatKey("test", Scope.PRIVATE, "c1")
    try:
        await drive.reset(str(chat), now=now, base_seconds=10)
        await drive.arm_override(str(chat), now=now, seconds=5)
        due = await drive.due(now + timedelta(seconds=6))
        assert len(due) == 1
        assert due[0]["override_until"].tzinfo is not None
        path = _tick_path(chat, due[0], [], now + timedelta(seconds=6))
        assert path is not None and path.value == "immediate_followup"
        naive = {"override_until": datetime(2026, 1, 1, 0, 0, 0)}
        path = _tick_path(chat, naive, [], datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
        assert path is not None and path.value == "immediate_followup"
    finally:
        await db.dispose()
