from datetime import UTC, datetime, timedelta

import pytest

from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.memory.commit import CommitPayload, EventEntry, FactEntry, Sensitivity
from dxkuma_agent.memory.recall import RecallWeights
from dxkuma_agent.memory.vectors import VectorHit
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.memory_read import SqlMemory


class Vecs:
    def __init__(self) -> None:
        self.hits: dict[str, list[VectorHit]] = {}
        self.calls: list[str] = []

    async def ensure_collections(self) -> None:
        pass

    async def upsert(self, collection, id, vector, payload) -> None:
        pass

    async def delete(self, collection, id) -> None:
        pass

    async def search(self, collection, vector, *, limit=10) -> list[VectorHit]:
        self.calls.append(collection)
        return (self.hits.get(collection) or self.hits.get("all", []))[:limit]


def chat(scope: Scope = Scope.GROUP, native: str = "1") -> ChatKey:
    return ChatKey("test", scope, native)


async def add_event(
    db,
    desc: str,
    *,
    mid: str,
    chat_id="test:group:1",
    sens="normal",
    days=0,
    importance=5,
    participants=("u1",),
) -> str:
    e = EventEntry(
        participants=list(participants),
        description=desc,
        occurred_at=datetime.now(UTC) - timedelta(days=days),
        sensitivity=Sensitivity.SENSITIVE
        if sens == "sensitive"
        else Sensitivity.NORMAL,
        importance=importance,
    )
    await write_commit(db, CommitPayload(events=[e]), chat_id, round_id="r")
    return e.id


async def test_recall_orders_and_excludes(db: Database) -> None:
    old = await add_event(db, "旧事", mid="m1", days=2, importance=9)
    new = await add_event(db, "新事", mid="m2", importance=1)
    vecs = Vecs()
    vecs.hits["all"] = [
        VectorHit(old, 0.9, {"id": old}),
        VectorHit(new, 0.1, {"id": new}),
    ]
    mem = SqlMemory(db, vecs)
    out = await mem.recall(
        chat(), "u1", [1.0], limit=5, pool=10, weights=RecallWeights()
    )
    assert [e.description for e in out] == ["旧事", "新事"]
    out = await mem.recall(
        chat(),
        "u1",
        [1.0],
        limit=5,
        pool=10,
        weights=RecallWeights(),
        exclude={old},
    )
    assert [e.description for e in out] == ["新事"]


async def test_edges_for_matches_either_side(db: Database) -> None:
    from sqlalchemy import insert

    from dxkuma_agent.storage.tables import relation

    async with db.session() as s:
        await s.execute(
            insert(relation).values(
                [
                    {"id": "r1", "user_a": "u1", "user_b": "u2", "label": ""},
                    {"id": "r2", "user_a": "u3", "user_b": "u1", "label": ""},
                    {"id": "r3", "user_a": "u4", "user_b": "u5", "label": ""},
                ]
            )
        )
    mem = SqlMemory(db, Vecs())
    rows = await mem.edges_for("u1")
    assert {r["id"] for r in rows} == {"r1", "r2"}


async def test_recall_sensitive_visibility(db: Database) -> None:
    e = await add_event(db, "秘密", mid="m1", sens="sensitive")
    vecs = Vecs()
    vecs.hits["all"] = [VectorHit(e, 0.5, {"id": e})]
    mem = SqlMemory(db, vecs)
    assert (
        await mem.recall(
            chat(Scope.GROUP, "2"),
            "u9",
            [1.0],
            limit=5,
            pool=5,
            weights=RecallWeights(),
        )
        == []
    )
    assert await mem.recall(
        chat(Scope.PRIVATE, "1"), "u1", [1.0], limit=5, pool=5, weights=RecallWeights()
    )
    assert await mem.recall(
        chat(Scope.PRIVATE, "9"), "u1", [1.0], limit=5, pool=5, weights=RecallWeights()
    )


async def test_profiles_retention_and_visibility(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            facts=[
                FactEntry(user_id="u1", key="可见", value="a"),
                FactEntry(
                    user_id="u1",
                    key="秘密",
                    value="b",
                    sensitivity=Sensitivity.SENSITIVE,
                ),
            ]
        ),
        "test:group:1",
        round_id="r",
    )
    from sqlalchemy import update

    from dxkuma_agent.storage.tables import fact as fact_t

    fixed = datetime.now(UTC)
    async with db.transaction() as s:
        await s.execute(update(fact_t).values(updated_at=fixed))
    mem = SqlMemory(db, Vecs())
    rows = await mem.profiles(
        ["u1"], chat(), "u1", threshold=0.0, half_life_seconds=100
    )
    assert [r.key for r in rows] == ["可见", "秘密"]
    rows = await mem.profiles(
        ["u1"], chat(Scope.GROUP, "2"), "u9", threshold=0.0, half_life_seconds=100
    )
    assert [r.key for r in rows] == ["可见"]


async def test_profiles_threshold(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            facts=[FactEntry(user_id="u1", key="k", value="v", importance=1)]
        ),
        "test:group:1",
        round_id="r",
    )
    mem = SqlMemory(db, Vecs())
    rows = await mem.profiles(
        ["u1"],
        chat(),
        "u1",
        threshold=0.99,
        half_life_seconds=1,
        now=datetime.now(UTC) + timedelta(days=100),
    )
    assert rows == []


async def test_recall_searches_episodic_collection(db: Database) -> None:
    vecs = Vecs()
    mem = SqlMemory(db, vecs, episodic="ep", checkpoint="ck")
    await mem.recall(chat(), "u1", [1.0], limit=1, pool=1, weights=RecallWeights())
    assert vecs.calls == ["ep"]


async def test_axes_decays_tension_from_timestamp(db: Database) -> None:
    from sqlalchemy import insert

    from dxkuma_agent.storage.tables import relationship_axes

    now = datetime.now(UTC)
    async with db.transaction() as s:
        await s.execute(
            insert(relationship_axes).values(
                persona="default",
                user_id="u1",
                tension=0.8,
                affinity=0.5,
                tension_updated_at=now - timedelta(days=7),
            )
        )
        await s.execute(
            insert(relationship_axes).values(
                persona="default", user_id="u2", tension=0.8
            )
        )
        await s.execute(
            insert(relationship_axes).values(
                persona="default",
                user_id="u3",
                familiarity=0.6,
                trust=0.5,
                last_familiarity_date=now.date() - timedelta(days=90),
            )
        )
    mem = SqlMemory(db, Vecs())
    rows = {r["user_id"]: r for r in await mem.axes(["u1", "u2", "u3"], now=now)}
    assert rows["u1"]["tension"] == pytest.approx(0.4, rel=1e-6)
    assert rows["u2"]["tension"] == 0.8
    assert rows["u3"]["familiarity"] == pytest.approx(0.3, rel=1e-6)
    assert rows["u3"]["trust"] == 0.5
    # 半衰期可配：一天半衰时同一条 7 天前记录只剩约 0.00625。
    fast = SqlMemory(db, Vecs(), tension_half_life_seconds=86400)
    row = (await fast.axes(["u1"], now=now))[0]
    assert row["tension"] == pytest.approx(0.8 / 128, rel=1e-6)


async def test_archive_recall_visibility_and_ranking(db: Database) -> None:
    from sqlalchemy import insert

    from dxkuma_agent.storage.tables import archive

    now = datetime.now(UTC)
    async with db.session() as s:
        await s.execute(
            insert(archive).values(
                [
                    {
                        "id": "a1",
                        "chat_id": "test:group:1",
                        "role": "user",
                        "sender_id": "u1",
                        "content": "群里的旧话",
                        "occurred_at": now - timedelta(days=1),
                    },
                    {
                        "id": "a2",
                        "chat_id": "test:group:2",
                        "role": "user",
                        "sender_id": "u1",
                        "content": "别的群",
                        "occurred_at": now,
                    },
                    {
                        "id": "a3",
                        "chat_id": "test:group:2",
                        "role": "assistant",
                        "sender_id": None,
                        "content": "私聊可看",
                        "occurred_at": now - timedelta(hours=1),
                    },
                ]
            )
        )
    vecs = Vecs()
    vecs.hits["ck"] = [
        VectorHit("a1", 0.9, {"_id": "a1"}),
        VectorHit("a2", 1.0, {"_id": "a2"}),
    ]
    mem = SqlMemory(db, vecs, episodic="ep", checkpoint="ck")
    out = await mem.archive_recall(
        chat(), "u1", [1.0], limit=5, pool=5, weights=RecallWeights(), now=now
    )
    assert [a.content for a in out] == ["群里的旧话"]
    out = await mem.archive_recall(
        chat(Scope.PRIVATE, "9"),
        "u1",
        [1.0],
        limit=5,
        pool=5,
        weights=RecallWeights(),
        now=now,
    )
    assert {a.content for a in out} == {"群里的旧话", "别的群"}
    assert vecs.calls == ["ck", "ck"]
