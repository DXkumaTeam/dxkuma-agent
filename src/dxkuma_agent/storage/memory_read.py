"""记忆读取：可见性过滤 + 四因子召回。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import RowMapping, func, or_, select

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.memory.recall import (
    RecallWeights,
    age_seconds,
    mood_congruence,
    recency_decay,
    retention_weight,
    score,
    visible,
)
from dxkuma_agent.memory.relationship import (
    FAMILIARITY_HALF_LIFE_DAYS,
    TENSION_HALF_LIFE_SECONDS,
    decayed_familiarity,
    decayed_tension,
)
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.storage.archive import visible as archive_visible
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.retention_cleanup import round_origin_visible
from dxkuma_agent.storage.tables import (
    affect_fast as affect_t,
)
from dxkuma_agent.storage.tables import (
    archive as archive_t,
)
from dxkuma_agent.storage.tables import (
    event as event_t,
)
from dxkuma_agent.storage.tables import (
    event_participants as participants_t,
)
from dxkuma_agent.storage.tables import (
    fact as fact_t,
)
from dxkuma_agent.storage.tables import (
    intent as intent_t,
)
from dxkuma_agent.storage.tables import (
    knowledge as knowledge_t,
)
from dxkuma_agent.storage.tables import (
    relation as relation_t,
)
from dxkuma_agent.storage.tables import (
    relationship_axes as axes_t,
)
from dxkuma_agent.storage.tables import (
    sent as sent_t,
)


@dataclass(slots=True)
class EventRow:
    id: str
    chat_id: str
    participants: list[str]
    description: str
    quotes: list[str]
    importance: int
    sensitivity: str
    mood: tuple[float, float] | None
    occurred_at: datetime
    event_id: str | None = None


@dataclass(slots=True)
class FactRow:
    key: str
    value: str
    status: str
    importance: int | None
    sensitivity: str
    source_ctx: str | None
    scope_id: str
    updated_at: datetime


@dataclass(slots=True)
class ArchiveRow:
    id: str
    chat_id: str
    role: str
    content: str
    sender_id: str | None
    occurred_at: datetime


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _event(row) -> EventRow:
    mood = row.mood if isinstance(row.mood, list | tuple) else None
    return EventRow(
        id=row.id,
        chat_id=row.chat_id,
        participants=list(row.participants or []),
        description=row.description,
        quotes=list(row.quotes or []),
        importance=row.importance,
        sensitivity=row.sensitivity,
        mood=(float(mood[0]), float(mood[1])) if mood else None,
        occurred_at=_utc(row.occurred_at),
        event_id=row.event_id,
    )


def is_visible(row: EventRow, chat: ChatKey, actor_id: str) -> bool:
    return visible(
        sensitivity=row.sensitivity,
        source_chat_id=row.chat_id,
        participants=row.participants,
        current_chat_id=str(chat),
        current_scope=chat.scope.value,
        actor_id=actor_id,
    )


class SqlMemory:
    def __init__(
        self,
        db: Database,
        vectors: VectorStore,
        *,
        episodic: str = "episodic",
        checkpoint: str = "checkpoint",
        tension_half_life_seconds: float = TENSION_HALF_LIFE_SECONDS,
        familiarity_half_life_days: float = FAMILIARITY_HALF_LIFE_DAYS,
    ) -> None:
        self._db = db
        self._vectors = vectors
        self._episodic = episodic
        self._checkpoint = checkpoint
        self._tension_half_life = tension_half_life_seconds
        self._familiarity_half_life = familiarity_half_life_days

    async def profiles(
        self,
        user_ids: list[str],
        chat: ChatKey,
        actor_id: str,
        *,
        threshold: float,
        half_life_seconds: float,
        now: datetime | None = None,
    ) -> list[FactRow]:
        if not user_ids:
            return []
        now = now or datetime.now(UTC)
        async with self._db.session() as s:
            rows = (
                (await s.execute(select(fact_t).where(fact_t.c.scope_id.in_(user_ids))))
                .mappings()
                .all()
            )
        out: list[FactRow] = []
        for row in rows:
            if not visible(
                sensitivity=row.sensitivity,
                source_chat_id=row.source_ctx or "",
                participants=[row.scope_id],
                current_chat_id=str(chat),
                current_scope=chat.scope.value,
                actor_id=actor_id,
            ):
                continue
            weight = retention_weight(
                age=age_seconds(row.updated_at, now),
                importance=row.importance,
                half_life_seconds=half_life_seconds,
            )
            if weight < threshold:
                continue
            out.append(
                FactRow(
                    key=row.key,
                    value=row.value,
                    status=row.status,
                    importance=row.importance,
                    sensitivity=row.sensitivity,
                    source_ctx=row.source_ctx,
                    scope_id=row.scope_id,
                    updated_at=_utc(row.updated_at),
                )
            )
        out.sort(
            key=lambda f: (
                f.status != "confirmed",
                -f.updated_at.timestamp(),
                f.key,
                f.value,
            )
        )
        return out

    async def knowledge(self, chat_id: str) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(knowledge_t)
                        .where(knowledge_t.c.chat_id == chat_id)
                        .order_by(knowledge_t.c.created_at, knowledge_t.c.id)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def axes(
        self, user_ids: list[str], *, now: datetime | None = None
    ) -> list[dict[str, Any]]:
        if not user_ids:
            return []
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(axes_t)
                        .where(axes_t.c.user_id.in_(user_ids))
                        .order_by(axes_t.c.affinity.desc(), axes_t.c.user_id)
                    )
                )
                .mappings()
                .all()
            )
        now = now or datetime.now(UTC)
        today = now.date()
        decayed: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["familiarity"] = decayed_familiarity(
                item["familiarity"],
                item["last_familiarity_date"],
                today=today,
                half_life_days=self._familiarity_half_life,
            )
            item["tension"] = decayed_tension(
                item["tension"],
                item["tension_updated_at"],
                now=now,
                half_life_seconds=self._tension_half_life,
            )
            decayed.append(item)
        return decayed

    async def edges_for(self, user_id: str, limit: int = 20) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(relation_t)
                        .where(
                            (relation_t.c.user_a == user_id)
                            | (relation_t.c.user_b == user_id)
                        )
                        .order_by(relation_t.c.created_at)
                        .limit(limit)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def edges(self, user_ids: list[str], limit: int = 10) -> list[RowMapping]:
        if not user_ids:
            return []
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(relation_t)
                        .where(
                            relation_t.c.user_a.in_(user_ids)
                            | relation_t.c.user_b.in_(user_ids)
                        )
                        .order_by(relation_t.c.created_at)
                        .limit(limit)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def recent_events(
        self,
        chat: ChatKey,
        actor_id: str,
        *,
        days: int = 7,
        limit: int = 5,
        now: datetime | None = None,
    ) -> list[EventRow]:
        now = now or datetime.now(UTC)
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(event_t)
                    .where(event_t.c.archived.is_(False))
                    .where(event_t.c.occurred_at >= now - timedelta(days=days))
                    .order_by(event_t.c.occurred_at.desc())
                    .limit(limit * 4)
                )
            ).all()
        out = [e for e in map(_event, rows) if is_visible(e, chat, actor_id)]
        out.sort(
            key=lambda e: (
                e.importance
                / 10.0
                * (0.5 ** (age_seconds(e.occurred_at, now) / 86400.0))
            ),
            reverse=True,
        )
        return out[:limit]

    async def recent_sent(self, chat_id: str, limit: int = 10) -> list[str]:
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(sent_t.c.content)
                    .where(sent_t.c.chat_id == chat_id)
                    .order_by(sent_t.c.created_at.desc())
                    .limit(limit)
                )
            ).all()
        return [r[0] for r in reversed(rows)]

    async def current_mood(self, chat_id: str) -> tuple[float, float] | None:
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(affect_t.c.valence, affect_t.c.energy).where(
                        affect_t.c.chat_id == chat_id
                    )
                )
            ).first()
        return (row[0], row[1]) if row else None

    async def profiles_for_chat(self, chat_id: str) -> list[FactRow]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(fact_t)
                        .where(fact_t.c.scope == "chat")
                        .where(fact_t.c.scope_id == chat_id)
                        .where(fact_t.c.status == "confirmed")
                        .order_by(fact_t.c.updated_at.desc())
                        .limit(40)
                    )
                )
                .mappings()
                .all()
            )
        return [
            FactRow(
                key=r["key"],
                value=r["value"],
                status=r["status"],
                importance=r["importance"],
                sensitivity=r["sensitivity"],
                source_ctx=r["source_ctx"],
                scope_id=r["scope_id"],
                updated_at=_utc(r["updated_at"]),
            )
            for r in rows
        ]

    async def explain_recall(
        self,
        chat: ChatKey,
        actor_id: str,
        vector: list[float],
        *,
        pool: int,
        weights: RecallWeights,
        current_mood: tuple[float, float] | None = None,
        now: datetime | None = None,
    ) -> list[dict[str, Any]]:
        now = now or datetime.now(UTC)
        hits = await self._vectors.search(self._episodic, vector, limit=pool)
        by_id = {str((h.payload or {}).get("id")): h.score for h in hits}
        by_id.pop("None", None)
        if not by_id:
            return []
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(event_t)
                    .where(event_t.c.id.in_(by_id))
                    .where(event_t.c.archived.is_(False))
                )
            ).all()
        out: list[dict[str, Any]] = []
        for row in rows:
            e = _event(row)
            if not is_visible(e, chat, actor_id):
                continue
            age = e_age(e.occurred_at, now)
            dims = {
                "recency": weights.recency
                * recency_decay(age, weights.half_life_seconds),
                "importance": weights.importance * (e.importance / 10.0),
                "relevance": weights.relevance * max(0.0, by_id.get(e.id, 0.0)),
                "mood": weights.mood * mood_congruence(current_mood, e.mood),
            }
            out.append(
                {
                    "id": e.id,
                    "description": e.description,
                    "occurred_at": e.occurred_at,
                    "dimensions": dims,
                    "total": sum(dims.values()),
                }
            )
        out.sort(key=lambda x: -x["total"])
        return out

    async def search_text(
        self,
        chat: ChatKey,
        actor_id: str,
        query: str,
        *,
        pool: int = 20,
    ) -> list[dict[str, Any]]:
        """无 embedding 的离线回退：按空白切词做 description 字面匹配。"""
        terms = [t for t in query.split() if t][:5]
        if not terms:
            return []
        pattern = or_(*(event_t.c.description.ilike(f"%{t}%") for t in terms))
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(event_t)
                    .where(pattern)
                    .where(event_t.c.archived.is_(False))
                    .order_by(event_t.c.occurred_at.desc())
                    .limit(pool * 2)
                )
            ).all()
        out: list[dict[str, Any]] = []
        for row in rows:
            e = _event(row)
            if not is_visible(e, chat, actor_id):
                continue
            out.append(
                {
                    "id": e.id,
                    "description": e.description,
                    "occurred_at": e.occurred_at,
                }
            )
            if len(out) >= pool:
                break
        return out

    async def last_interaction(self, user_id: str) -> datetime | None:
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(func.max(event_t.c.occurred_at))
                    .select_from(
                        event_t.join(
                            participants_t,
                            participants_t.c.event_id == event_t.c.id,
                        )
                    )
                    .where(participants_t.c.user_id == user_id)
                )
            ).scalar_one_or_none()
        return _utc(value) if value is not None else None

    async def pending_intents(self, chat_id: str) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(intent_t)
                        .where(intent_t.c.chat_id == chat_id)
                        .where(intent_t.c.state == "pending")
                        .where(round_origin_visible(intent_t.c.origin_round_id))
                        .order_by(intent_t.c.created_at)
                    )
                )
                .mappings()
                .all()
            )
        return list(rows)

    async def recall(
        self,
        chat: ChatKey,
        actor_id: str,
        vector: list[float],
        *,
        limit: int,
        pool: int,
        weights: RecallWeights,
        current_mood: tuple[float, float] | None = None,
        exclude: set[str] | None = None,
        now: datetime | None = None,
    ) -> list[EventRow]:
        now = now or datetime.now(UTC)
        hits = await self._vectors.search(self._episodic, vector, limit=pool)
        by_id = {str((h.payload or {}).get("id")): h.score for h in hits}
        by_id.pop("None", None)
        if not by_id:
            return []
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(event_t)
                    .where(event_t.c.id.in_(by_id))
                    .where(event_t.c.archived.is_(False))
                )
            ).all()
        scored: list[tuple[float, EventRow]] = []
        for row in rows:
            e = _event(row)
            if exclude and e.id in exclude:
                continue
            if not is_visible(e, chat, actor_id):
                continue
            scored.append(
                (
                    score(
                        age_seconds=e_age(e.occurred_at, now),
                        importance=e.importance,
                        relevance=by_id.get(e.id, 0.0),
                        current_mood=current_mood,
                        tagged_mood=e.mood,
                        weights=weights,
                    ),
                    e,
                )
            )
        scored.sort(key=lambda x: (-x[0], -x[1].occurred_at.timestamp(), x[1].id))
        return [e for _, e in scored[:limit]]

    async def archive_recall(
        self,
        chat: ChatKey,
        actor_id: str,
        vector: list[float],
        *,
        limit: int,
        pool: int,
        weights: RecallWeights,
        now: datetime | None = None,
    ) -> list[ArchiveRow]:
        """原始对话分条召回；无 importance，只用 recency+relevance 排序。"""
        now = now or datetime.now(UTC)
        hits = await self._vectors.search(self._checkpoint, vector, limit=pool)
        by_id = {str((h.payload or {}).get("_id", h.id)): h.score for h in hits}
        if not by_id:
            return []
        async with self._db.session() as s:
            rows = (
                await s.execute(select(archive_t).where(archive_t.c.id.in_(by_id)))
            ).all()
        private_owner = actor_id if chat.scope.value == "private" else None
        scored: list[tuple[float, ArchiveRow]] = []
        for row in rows:
            entry = ArchiveRow(
                id=row.id,
                chat_id=row.chat_id,
                role=row.role,
                content=row.content,
                sender_id=row.sender_id,
                occurred_at=_utc(row.occurred_at),
            )
            if not archive_visible(entry, str(chat), private_owner):
                continue
            total = weights.recency * recency_decay(
                e_age(entry.occurred_at, now), weights.half_life_seconds
            ) + weights.relevance * max(0.0, by_id.get(entry.id, 0.0))
            scored.append((total, entry))
        scored.sort(key=lambda x: (-x[0], -x[1].occurred_at.timestamp(), x[1].id))
        return [e for _, e in scored[:limit]]


def e_age(occurred_at: datetime, now: datetime) -> float:
    return age_seconds(occurred_at, now)
