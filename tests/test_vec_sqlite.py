from pathlib import Path

import pytest

from dxkuma_agent.memory.vectors import SqliteVecStore


@pytest.fixture
def store(tmp_path: Path) -> SqliteVecStore:
    return SqliteVecStore(
        str(tmp_path / "vec.db"),
        episodic="episodic",
        checkpoint="checkpoint",
        dim=3,
    )


async def test_upsert_search_and_payload(store: SqliteVecStore) -> None:
    await store.ensure_collections()
    await store.upsert("episodic", "a", [1.0, 0.0, 0.0], {"text": "甲"})
    await store.upsert("episodic", "b", [0.0, 1.0, 0.0], {"text": "乙"})
    hits = await store.search("episodic", [1.0, 0.0, 0.0], limit=2)
    assert [h.id for h in hits] == ["a", "b"]
    assert hits[0].score == pytest.approx(1.0)
    assert hits[0].payload == {"text": "甲"}


async def test_upsert_replaces(store: SqliteVecStore) -> None:
    await store.ensure_collections()
    await store.upsert("episodic", "a", [1.0, 0.0, 0.0], {"text": "旧"})
    await store.upsert("episodic", "a", [0.0, 1.0, 0.0], {"text": "新"})
    hits = await store.search("episodic", [0.0, 1.0, 0.0], limit=5)
    assert len(hits) == 1
    assert hits[0].score == pytest.approx(1.0)
    assert hits[0].payload == {"text": "新"}


async def test_delete_and_reopen(store: SqliteVecStore, tmp_path: Path) -> None:
    await store.ensure_collections()
    await store.upsert("checkpoint", "a", [1.0, 0.0, 0.0], {})
    await store.delete("checkpoint", "a")
    assert await store.search("checkpoint", [1.0, 0.0, 0.0], limit=5) == []

    reopened = SqliteVecStore(
        str(tmp_path / "vec.db"),
        episodic="episodic",
        checkpoint="checkpoint",
        dim=3,
    )
    await reopened.ensure_collections()
    await reopened.upsert("checkpoint", "b", [0.0, 0.0, 1.0], {"k": 1})
    hits = await reopened.search("checkpoint", [0.0, 0.0, 1.0], limit=5)
    assert [h.id for h in hits] == ["b"]


async def test_memory_store_reads_across_calls_and_clears_on_close() -> None:
    store = SqliteVecStore(
        ":memory:", episodic="episodic", checkpoint="checkpoint", dim=3
    )
    await store.ensure_collections()
    await store.upsert("episodic", "a", [1.0, 0.0, 0.0], {"text": "甲"})
    hits = await store.search("episodic", [1.0, 0.0, 0.0], limit=2)
    assert [h.id for h in hits] == ["a"]
    await store.close()
    assert await store.search("episodic", [1.0, 0.0, 0.0], limit=2) == []


async def test_empty_path_memory_store_is_isolated() -> None:
    store = SqliteVecStore("", episodic="episodic", checkpoint="checkpoint", dim=3)
    await store.ensure_collections()
    await store.upsert("episodic", "a", [1.0, 0.0, 0.0], {"text": "甲"})
    other = SqliteVecStore("", episodic="episodic", checkpoint="checkpoint", dim=3)
    await other.ensure_collections()
    assert await other.search("episodic", [1.0, 0.0, 0.0], limit=2) == []
    await store.close()
    await other.close()
