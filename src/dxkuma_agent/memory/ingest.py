"""commit 负载 → 向量写入（每回合一次，≤ batch_limit 条）。"""

from __future__ import annotations

from dxkuma_agent.memory.commit import CommitPayload
from dxkuma_agent.memory.embedding import Embedder, embed_metered
from dxkuma_agent.memory.vectors import VectorStore


def _texts(payload: CommitPayload) -> list[tuple[str, str, dict]]:
    """只有 event 进 episodic；(kind, text, payload) 带行 id 供召回归位。"""
    items: list[tuple[str, str, dict]] = []
    for e in payload.events:
        text = e.description
        if e.quotes:
            text += "\n引用：" + "\n".join(e.quotes)
        items.append(
            (
                "event",
                text,
                {
                    "id": e.id,
                    "importance": e.importance,
                    "sensitivity": e.sensitivity.value,
                    "source_ctx": e.source_chat_id,
                    "participants": e.participants,
                    "mood": list(e.mood) if e.mood else None,
                    "occurred_at": e.occurred_at.isoformat(),
                },
            )
        )
    return [(kind, text, extra) for kind, text, extra in items if text.strip()]


# 每回合只调用一次 embedding、最多 batch_limit 条；超出留待补扫。
async def embed_commit(
    payload: CommitPayload,
    *,
    round_id: str,
    chat_id: str,
    vectors: VectorStore,
    embedder: Embedder,
    collection: str,
    model: str = "",
    batch_limit: int = 16,
    cost=None,
) -> int:
    items = _texts(payload)[:batch_limit]
    if not items:
        return 0
    vectors_batch = await embed_metered(
        embedder,
        [text for _, text, _ in items],
        cost=cost,
        chat_id=chat_id,
    )
    for seq, ((kind, _, extra), vector) in enumerate(
        zip(items, vectors_batch, strict=True)
    ):
        await vectors.upsert(
            collection,
            f"{round_id}:{kind}:{seq}",
            vector,
            {
                "kind": kind,
                "chat_id": chat_id,
                "round_id": round_id,
                "embed_model": model,
                **extra,
            },
        )
    return len(items)
