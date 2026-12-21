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
