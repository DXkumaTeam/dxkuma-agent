from datetime import UTC, datetime

import pytest
from sqlalchemy import insert, select

from dxkuma_agent.memory.sweep import sweep_embeddings
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import event as event_t


class Vecs:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, dict]] = []

    async def upsert(self, collection, id, vector, payload) -> None:
        self.rows.append((collection, id, payload))

    async def ensure_collections(self) -> None:
        pass

    async def delete(self, collection, id) -> None:
        pass

    async def search(self, collection, vector, *, limit=10) -> list:
        return []


class Emb:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.texts: list[str] = []

    async def embed(self, texts):
        if self.fail:
            raise RuntimeError("down")
        self.texts.extend(texts)
        return [[1.0] for _ in texts]


async def seed(db: Database) -> None:
    now = datetime.now(UTC)
    async with db.session() as s:
        await s.execute(
            insert(event_t).values(
                id="e1",
                chat_id="g:1",
                participants=["u1"],
                description="事件",
                quotes=[],
                importance=5,
                sensitivity="normal",
                source_ctx="g:1",
                mood=None,
                occurred_at=now,
                embedded=False,
            )
        )
        await s.execute(
            insert(archive_t).values(
                id="a1",
                chat_id="g:1",
                role="user",
                sender_id="u1",
                content="原文",
                occurred_at=now,
                embedded=False,
            )
        )


async def test_sweep_embeds_both(db: Database) -> None:
    await seed(db)
    vecs = Vecs()
    n = await sweep_embeddings(
        db, vecs, Emb(), episodic="ep", checkpoint="ck", model="m1", batch_limit=5
    )
    assert n == 2
    assert [r[0] for r in vecs.rows] == ["ep", "ck"]
    assert vecs.rows[0][2]["participants"] == ["u1"]
    async with db.session() as s:
        assert (await s.execute(select(event_t.c.embedded))).scalar_one() is True
        assert (await s.execute(select(archive_t.c.embedded))).scalar_one() is True


async def test_sweep_failure_leaves_flags(db: Database) -> None:
    await seed(db)
    with pytest.raises(RuntimeError):
        await sweep_embeddings(
            db, Vecs(), Emb(fail=True), episodic="ep", checkpoint="ck", model="m1"
        )
    async with db.session() as s:
        assert (await s.execute(select(event_t.c.embedded))).scalar_one() is False
        assert (await s.execute(select(archive_t.c.embedded))).scalar_one() is False


async def test_sweep_reembeds_old_model_but_skips_current(db: Database) -> None:
    now = datetime.now(UTC)
    async with db.session() as s:
        await s.execute(
            insert(event_t).values(
                id="old",
                chat_id="g:1",
                participants=["u1"],
                description="旧",
                importance=5,
                source_ctx="g:1",
                occurred_at=now,
                embedded=True,
                embed_model="old-model",
            )
        )
        await s.execute(
            insert(event_t).values(
                id="new",
                chat_id="g:1",
                participants=["u1"],
                description="新",
                importance=5,
                source_ctx="g:1",
                occurred_at=now,
                embedded=True,
                embed_model="m1",
            )
        )
    emb, vecs = Emb(), Vecs()
    n = await sweep_embeddings(
        db, vecs, emb, episodic="ep", checkpoint="ck", model="m1"
    )
    assert n == 1 and emb.texts == ["旧"]
    assert [r[1] for r in vecs.rows] == ["old"]
    assert vecs.rows[0][2]["embed_model"] == "m1"
    async with db.session() as s:
        models = dict(
            (await s.execute(select(event_t.c.id, event_t.c.embed_model))).all()
        )
    assert models == {"old": "m1", "new": "m1"}


async def test_sweep_embeddings_respects_cost_cap() -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    emb = Emb()
    try:
        await seed(db)
        await cost.add("embedding", amount=1.0)
        n = await sweep_embeddings(
            db,
            Vecs(),
            emb,
            episodic="episodic",
            checkpoint="checkpoint",
            model="m1",
            cost=cost,
            cap=1,
        )
        assert n == 0
        assert emb.texts == []
    finally:
        await db.dispose()


async def test_sweep_embedding_cost_attribution_is_per_chat() -> None:
    from dxkuma_agent.memory.embedding import report_tokens
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    class MeterEmb(Emb):
        async def embed(self, texts):
            self.texts.extend(texts)
            for text in texts:
                report_tokens(len(text))
            return [[1.0] for _ in texts]

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    now = datetime.now(UTC)
    try:
        async with db.session() as s:
            await s.execute(
                insert(event_t),
                [
                    {
                        "id": "e1",
                        "chat_id": "g:1",
                        "participants": ["u1"],
                        "description": "甲事件",
                        "importance": 5,
                        "source_ctx": "g:1",
                        "occurred_at": now,
                        "embedded": False,
                    },
                    {
                        "id": "e2",
                        "chat_id": "g:2",
                        "participants": ["u2"],
                        "description": "乙事件",
                        "importance": 5,
                        "source_ctx": "g:2",
                        "occurred_at": now,
                        "embedded": False,
                    },
                ],
            )
        emb = MeterEmb()
        n = await sweep_embeddings(
            db,
            Vecs(),
            emb,
            episodic="ep",
            checkpoint="ck",
            model="m1",
            cost=cost,
            cap=10,
        )
        async with db.session() as s:
            rows = (
                (await s.execute(select(cost_t).where(cost_t.c.pool == "embedding")))
                .mappings()
                .all()
            )
    finally:
        await db.dispose()
    assert n == 2
    assert {row["chat_id"] for row in rows} == {"g:1", "g:2"}
    assert len(rows) == 2
    assert all(float(row["amount"]) == 1.0 for row in rows)
    assert all(int(row["tokens"]) > 0 for row in rows)
