"""补扫：漏掉的与旧模型产生的 event/archive 补/重 embedding，失败留待下一轮。"""

from __future__ import annotations

from sqlalchemy import or_, select

from dxkuma_agent.memory.embedding import (
    Embedder,
    admit_embedding,
    charge_embedding,
    embed_meter,
)
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import event as event_t


def _stale(embedded, embed_model, model: str):
    """未嵌入或由别的模型嵌入过（含迁移前空标记）。"""
    return or_(embedded.is_(False), embed_model != model)


async def sweep_embeddings(
    db: Database,
    vectors: VectorStore,
    embedder: Embedder,
    *,
    episodic: str,
    checkpoint: str,
    model: str,
    batch_limit: int = 16,
    cost=None,
    cap: int = 0,
) -> int:
    async with db.session() as s:
        events = (
            await s.execute(
                select(event_t)
                .where(_stale(event_t.c.embedded, event_t.c.embed_model, model))
                .order_by(event_t.c.created_at, event_t.c.id)
                .limit(batch_limit)
            )
        ).all()
        archives = (
            await s.execute(
                select(archive_t)
                .where(_stale(archive_t.c.embedded, archive_t.c.embed_model, model))
                .order_by(archive_t.c.created_at, archive_t.c.id)
                .limit(batch_limit)
            )
        ).all()
    total = 0

    def _by_chat(rows):
        groups: dict[str, list] = {}
        for row in rows:
            groups.setdefault(str(row.chat_id), []).append(row)
        return groups.items()

    for chat_id, group in _by_chat(events):
        items = list(group)
        if not await admit_embedding(cost, cap=cap, chat_id=chat_id, path="sweep"):
            continue
        with embed_meter() as meter:
            vectors_batch = await embedder.embed([e.description for e in items])
        await charge_embedding(cost, chat_id=chat_id, tokens=meter[0], calls=1)
        async with db.session() as s:
            for e, vector in zip(items, vectors_batch, strict=True):
                await vectors.upsert(
                    episodic,
                    e.id,
                    vector,
                    {
                        "kind": "event",
                        "id": e.id,
                        "importance": e.importance,
                        "sensitivity": e.sensitivity,
                        "source_ctx": e.source_ctx or e.chat_id,
                        "participants": list(e.participants or []),
                        "mood": e.mood,
                        "occurred_at": e.occurred_at.isoformat(),
                        "chat_id": e.chat_id,
                        "embed_model": model,
                    },
                )
                await s.execute(
                    event_t.update()
                    .where(event_t.c.id == e.id)
                    .values(embedded=True, embed_model=model)
                )
        total += len(items)
    for chat_id, group in _by_chat(archives):
        items = list(group)
        if not await admit_embedding(cost, cap=cap, chat_id=chat_id, path="sweep"):
            continue
        with embed_meter() as meter:
            vectors_batch = await embedder.embed([a.content for a in items])
        await charge_embedding(cost, chat_id=chat_id, tokens=meter[0], calls=1)
        async with db.session() as s:
            for a, vector in zip(items, vectors_batch, strict=True):
                await vectors.upsert(
                    checkpoint,
                    a.id,
                    vector,
                    {
                        "kind": "archive",
                        "chat_id": a.chat_id,
                        "role": a.role,
                        "sender_id": a.sender_id,
                        "occurred_at": a.occurred_at.isoformat(),
                        "embed_model": model,
                    },
                )
                await s.execute(
                    archive_t.update()
                    .where(archive_t.c.id == a.id)
                    .values(embedded=True, embed_model=model)
                )
        total += len(items)
    return total
