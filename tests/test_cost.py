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


async def test_delegate_generations_group_by_task_and_render(
    cost: SqlCost,
) -> None:
    await cost.add("delegate", task_id="gen-1")
    await cost.add(
        "delegate",
        amount=0,
        tokens=15,
        cache_read=2,
        cache_creation=1,
        task_id="gen-1",
    )
    await cost.add("delegate", task_id="gen-2")
    await cost.add("delegate", amount=0, tokens=7, task_id="gen-2")
    await cost.add("delegate", amount=1, tokens=3)
    rows = await cost.delegate_generations()
    by_task = {str(row["task_id"]): row for row in rows}
    assert set(by_task) == {"gen-1", "gen-2"}
    assert by_task["gen-1"]["tokens"] == 15
    assert by_task["gen-1"]["cache_read"] == 2
    assert by_task["gen-1"]["cache_creation"] == 1
    assert by_task["gen-2"]["tokens"] == 7
    text = render({p: 0 for p in POOLS}, {}, delegate_generations=rows)
    assert "gen-1" in text
    assert "15 tokens / 缓存读 2 / 写 1" in text
    assert "gen-2" in text
