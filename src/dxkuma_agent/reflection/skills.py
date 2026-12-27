"""技能写入查重：向量相近即精炼原条目，否则新建；写后维护索引。"""

from __future__ import annotations

from dxkuma_agent.memory.embedding import Embedder, admit_embedding, embed_metered
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.storage.skills import SqlSkills


def merge_skill(existing: str, new: str) -> str:
    """机械融合：新内容已被覆盖则不重复追加。"""
    new = new.strip()
    if not new or new in existing:
        return existing
    return f"{existing.rstrip()}\n{new}"


def skill_text(name: str, content: str) -> str:
    return f"{name}\n{content}"


async def audit_index(
    skills: SqlSkills, vectors: VectorStore, collection: str
) -> tuple[set[str], set[str]]:
    """返回 (PG 有而索引缺, 索引有而 PG 无)。"""
    lister = getattr(vectors, "list_ids", None)
    if lister is None:
        raise RuntimeError("向量库不支持 list_ids")
    indexed = set(await lister(collection))
    rows = {skill_id for skill_id, _, _ in await skills.all()}
    return rows - indexed, indexed - rows


class SkillWriter:
    """按向量相似度去重写入；无 embedder/向量库时退回按名 upsert。"""

    def __init__(
        self,
        skills: SqlSkills,
        vectors: VectorStore,
        embedder: Embedder,
        *,
        collection: str = "skill",
        threshold: float = 0.85,
        cost=None,
        embedding_cap: int | None = None,
        audit=None,
    ) -> None:
        self._skills = skills
        self._vectors = vectors
        self._embedder = embedder
        self._collection = collection
        self._threshold = threshold
        self._cost = cost
        if embedding_cap is None:
            from dxkuma_agent.config import SETTINGS

            embedding_cap = SETTINGS.cost_cap_embedding
        self._embedding_cap = max(0, int(embedding_cap))
        self._audit = audit

    async def _embed(self, text: str, *, chat_id: str = "") -> list[float] | None:
        if not await admit_embedding(
            self._cost,
            cap=self._embedding_cap,
            chat_id=chat_id,
            path="reflection_skill",
            audit=self._audit,
        ):
            return None
        try:
            return (
                await embed_metered(
                    self._embedder,
                    [text],
                    cost=self._cost,
                    chat_id=chat_id,
                )
            )[0]
        except Exception:
            return None

    async def write(self, name: str, content: str, *, chat_id: str = "") -> str:
        vector = await self._embed(skill_text(name, content), chat_id=chat_id)
        if vector is None:
            await self._skills.upsert(name, content)
            return name
        try:
            hits = await self._vectors.search(self._collection, vector, limit=1)
        except Exception:
            hits = []
        target = None
        if hits and hits[0].score >= self._threshold:
            target = await self._skills.get_by_id(hits[0].id)
        if target is None:
            skill_id = await self._skills.upsert(name, content)
            await self._index(skill_id, name, content, chat_id=chat_id)
            return name
        existing_name, existing_content = target
        merged = merge_skill(existing_content, content)
        await self._skills.update_by_id(hits[0].id, merged)
        await self._index(hits[0].id, existing_name, merged, chat_id=chat_id)
        return existing_name

    async def _index(
        self,
        skill_id: str,
        name: str,
        content: str,
        *,
        chat_id: str = "",
    ) -> None:
        vector = await self._embed(skill_text(name, content), chat_id=chat_id)
        if vector is None:
            return
        try:
            await self._vectors.upsert(
                self._collection,
                skill_id,
                vector,
                {"skill_id": skill_id, "name": name},
            )
        except Exception:
            pass

    async def audit(self) -> tuple[set[str], set[str]]:
        return await audit_index(self._skills, self._vectors, self._collection)

    async def rebuild(self) -> int:
        """删陈旧向量、补缺失向量；返回修复条数。"""
        missing, stale = await self.audit()
        for skill_id in stale:
            await self._vectors.delete(self._collection, skill_id)
        fixed = len(stale)
        for skill_id, name, content in await self._skills.all():
            if skill_id in missing:
                await self._index(skill_id, name, content)
                fixed += 1
        return fixed

    async def backfill(self) -> int:
        """启动补索引：等价 rebuild。"""
        return await self.rebuild()
