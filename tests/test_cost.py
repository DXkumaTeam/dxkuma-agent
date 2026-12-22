from collections.abc import AsyncGenerator

import pytest

from dxkuma_agent.ops.cost import render
from dxkuma_agent.storage.cost import POOLS, SqlCost
from dxkuma_agent.storage.engine import Database


@pytest.fixture
async def cost() -> AsyncGenerator[SqlCost]:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    yield SqlCost(db)
    await db.dispose()


async def test_add_used_and_summary(cost: SqlCost) -> None:
    await cost.add("reply", amount=2)
    await cost.add("delegate")
    summary = await cost.summary()
    assert summary["reply"] == pytest.approx(2)
    assert summary["delegate"] == pytest.approx(1)
    assert summary["embedding"] == 0


async def test_over_ignores_zero_cap(cost: SqlCost) -> None:
    await cost.add("delegate")
    assert await cost.over("delegate", 0) is False
    assert await cost.over("delegate", 1) is True
    assert await cost.over("reply", 1) is False


async def test_tokens_count_toward_weight(cost: SqlCost) -> None:
    await cost.add("reply", tokens=500)
    assert await cost.used_tokens("reply") == 500
    assert await cost.weighted("reply") == pytest.approx(1.5)
    assert await cost.over("reply", 2) is False
    await cost.add("reply", amount=0, tokens=600)
    assert await cost.over("reply", 2) is True
    summary = await cost.token_summary()
    assert summary["reply"] == 1100


def test_render() -> None:
    text = render(
        {p: 0 for p in POOLS} | {"delegate": 3},
        {"delegate": 5},
        tokens={"delegate": 1200},
    )
    assert "委托：3 / 1200 tokens / 上限 5" in text
    assert "回复：0 / 0 tokens（无上限）" in text


def test_render_cache() -> None:
    text = render({p: 0 for p in POOLS}, {}, cache=(100, 300, 100))
    assert "读 300 / 写 100 / 未缓存 100" in text
    assert "命中率 60.0%" in text
    assert "命中率 0.0%" in render({p: 0 for p in POOLS}, {}, cache=(0, 0, 0))


async def test_cache_summary(cost: SqlCost) -> None:
    await cost.add("reply", amount=0, tokens=500, input_tokens=400, cache_read=80)
    await cost.add("reply", amount=0, tokens=300, cache_creation=20)
    assert await cost.cache_summary() == (400, 80, 20)


async def test_delegate_generations_lists_all_today_generations(
    cost: SqlCost,
) -> None:
    for index in range(21):
        await cost.add("delegate", chat_id="c", task_id=f"gen-{index}")
    rows = await cost.delegate_generations()
    assert len(rows) == 21
    assert {row["task_id"] for row in rows} == {f"gen-{i}" for i in range(21)}


async def test_today_windows_use_local_calendar_day(monkeypatch, cost: SqlCost) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import update

    import dxkuma_agent.storage.cost as cost_mod
    from dxkuma_agent.storage.tables import cost as cost_t

    fixed = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return fixed.astimezone().replace(tzinfo=None)
            return fixed.astimezone(tz)

    monkeypatch.setattr(cost_mod, "datetime", FixedDateTime)
    local_midnight = fixed.astimezone().replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    yesterday_late = (local_midnight - timedelta(minutes=1)).astimezone(UTC)
    today_start = (local_midnight + timedelta(minutes=1)).astimezone(UTC)
    await cost.add("reply", amount=1, tokens=10, input_tokens=5, cache_read=3)
    await cost.add("delegate", chat_id="c", task_id="gen-old", amount=1, tokens=20)
    await cost.add(
        "delegate",
        chat_id="c",
        task_id="gen-today",
        amount=1,
        tokens=7,
        input_tokens=4,
        cache_read=2,
    )
    async with cost._db.session() as s:
        await s.execute(
            update(cost_t)
            .where(cost_t.c.pool == "reply")
            .values(created_at=yesterday_late)
        )
        await s.execute(
            update(cost_t)
            .where(cost_t.c.task_id == "gen-old")
            .values(created_at=yesterday_late)
        )
        await s.execute(
            update(cost_t)
            .where(cost_t.c.task_id == "gen-today")
            .values(created_at=today_start)
        )
    today = await cost.summary()
    assert today["reply"] == 0
    assert today["delegate"] == 1
    assert await cost.used_tokens("reply") == 0
    assert await cost.used_tokens("delegate") == 7
    assert await cost.cache_summary() == (4, 2, 0)
    generations = await cost.delegate_generations()
    assert [row["task_id"] for row in generations] == ["gen-today"]
    month = await cost.summary(days=30)
    assert month["reply"] == 1
    assert month["delegate"] == 2


async def test_day_window_uses_configured_timezone_and_upper_bound(
    monkeypatch, cost: SqlCost
) -> None:
    from datetime import UTC, datetime

    from sqlalchemy import update

    import dxkuma_agent.storage.cost as cost_mod
    from dxkuma_agent.storage.tables import cost as cost_t

    fixed = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    monkeypatch.setenv("TZ", "America/New_York")
    monkeypatch.setenv("DXKUMA_TIMEZONE", "Asia/Shanghai")

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return fixed.astimezone().replace(tzinfo=None)
            return fixed.astimezone(tz)

    monkeypatch.setattr(cost_mod, "datetime", FixedDateTime)
    # Shanghai Dec 21 day = [Dec 20 16:00 UTC, Dec 21 16:00 UTC).
    await cost.add(
        "reply", amount=1, tokens=11, input_tokens=5, cache_read=3, task_id="old"
    )
    await cost.add(
        "delegate", chat_id="c", task_id="today", amount=2, tokens=7, cache_creation=2
    )
    await cost.add("delegate", chat_id="c", amount=4, tokens=3)
    async with cost._db.session() as s:
        await s.execute(
            update(cost_t)
            .where(cost_t.c.pool == "reply")
            .values(created_at=datetime(2026, 12, 20, 15, 59, tzinfo=UTC))
        )
        await s.execute(
            update(cost_t)
            .where(cost_t.c.task_id == "today")
            .values(created_at=datetime(2026, 12, 20, 16, 1, tzinfo=UTC))
        )
        await s.execute(
            update(cost_t)
            .where(cost_t.c.pool == "delegate")
            .where(cost_t.c.task_id.is_(None))
            .values(
                created_at=datetime(2026, 12, 21, 16, 0, tzinfo=UTC),
                task_id="future",
                chat_id="c",
            )
        )
    summary = await cost.summary()
    assert summary["reply"] == 0
    assert summary["delegate"] == 2
    assert await cost.used_tokens("delegate") == 7
    assert await cost.cache_summary() == (0, 0, 2)
    assert [row["task_id"] for row in await cost.delegate_generations()] == ["today"]
    assert await cost.over("delegate", 2) is True
    assert await cost.over("delegate", 3) is False


async def test_day_window_keeps_dst_length(monkeypatch, cost: SqlCost) -> None:
    from datetime import UTC, datetime

    from sqlalchemy import select, update

    import dxkuma_agent.storage.cost as cost_mod
    from dxkuma_agent.storage.tables import cost as cost_t

    # 纽约 3 月 8 日 23:59:30（EDT），当天窗口上界同时被当前时刻截断。
    fixed = datetime(2026, 3, 9, 3, 59, 30, tzinfo=UTC)
    monkeypatch.setenv("DXKUMA_TIMEZONE", "America/New_York")

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed if tz is not None else fixed.replace(tzinfo=None)

    monkeypatch.setattr(cost_mod, "datetime", FixedDateTime)
    for _ in range(4):
        await cost.add("reply", amount=1)
    stamps = [
        datetime(2026, 3, 8, 4, 30, tzinfo=UTC),
        datetime(2026, 3, 8, 5, 1, tzinfo=UTC),
        datetime(2026, 3, 9, 3, 59, tzinfo=UTC),
        datetime(2026, 3, 9, 4, 0, tzinfo=UTC),
    ]
    async with cost._db.session() as s:
        rows = (
            (await s.execute(select(cost_t.c.id).order_by(cost_t.c.id))).scalars().all()
        )
        for row_id, stamp in zip(rows, stamps, strict=True):
            await s.execute(
                update(cost_t).where(cost_t.c.id == row_id).values(created_at=stamp)
            )
    assert await cost.used("reply") == pytest.approx(2)


async def test_day_window_excludes_future_records_same_day(
    monkeypatch, cost: SqlCost
) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import update

    import dxkuma_agent.storage.cost as cost_mod
    from dxkuma_agent.storage.tables import cost as cost_t

    fixed = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    monkeypatch.setenv("DXKUMA_TIMEZONE", "Asia/Shanghai")

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed if tz is not None else fixed.replace(tzinfo=None)

    monkeypatch.setattr(cost_mod, "datetime", FixedDateTime)
    await cost.add("delegate", chat_id="c", task_id="future", amount=4)
    async with cost._db.session() as s:
        await s.execute(
            update(cost_t)
            .where(cost_t.c.task_id == "future")
            .values(created_at=fixed + timedelta(seconds=20))
        )
    assert await cost.used("delegate") == 0
    assert await cost.over("delegate", 3) is False


@pytest.mark.parametrize(
    "variables",
    [
        {"DXKUMA_TIMEZONE": "Not/AZone"},
        {"DXKUMA_TIMEZONE": "asia/shanghai"},
        {"TZ": "Not/AZone"},
    ],
)
async def test_invalid_configured_timezone_fails_explicitly(
    monkeypatch, variables
) -> None:
    import dxkuma_agent.storage.cost as cost_mod

    for name in ("DXKUMA_TIMEZONE", "TZ"):
        monkeypatch.delenv(name, raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    if "DXKUMA_TIMEZONE" in variables and "TZ" not in variables:
        monkeypatch.setenv("TZ", "America/New_York")
    with pytest.raises(ValueError, match="时区"):
        cost_mod._window_bounds(1.0)
