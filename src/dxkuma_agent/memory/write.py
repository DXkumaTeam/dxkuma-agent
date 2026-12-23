"""commit 负载落库（单事务；fail-closed 回指与敏感）。"""

from __future__ import annotations

import unicodedata
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.config import SETTINGS
from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.memory.commit import CommitPayload, KnowledgeEntry, Sensitivity
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import (
    action as action_t,
)
from dxkuma_agent.storage.tables import (
    alias as alias_t,
)
from dxkuma_agent.storage.tables import (
    event as event_t,
)
from dxkuma_agent.storage.tables import (
    event_participants as part_t,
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

ALIAS_KEYS = {"称呼", "名字", "昵称", "alias", "name", "nickname"}
SENSITIVE_KEYS = {
    "health",
    "健康",
    "address",
    "住址",
    "地址",
    "financial",
    "财务",
    "relationship_status",
    "感情",
    "感情状态",
}
PRONOUNS = {
    "他",
    "她",
    "它",
    "他们",
    "她们",
    "那个人",
    "这个人",
    "对方",
    "有人",
    "某人",
}
PERSONA = "default"


@dataclass(slots=True)
class WriteReport:
    events: int = 0
    facts: int = 0
    relations: int = 0
    knowledge: int = 0
    aliases: int = 0
    intents: int = 0
    actions: int = 0
    dropped: int = 0


def _norm(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).split())


def _sensitive(flag: Sensitivity, category: str | None, key: str = "") -> str:
    if category and category.strip():
        return Sensitivity.SENSITIVE.value
    if key and _norm(key).casefold() in SENSITIVE_KEYS:
        return Sensitivity.SENSITIVE.value
    return flag.value


def _resolve(value: str | None) -> str | None:
    if value is None:
        return None
    text = _norm(value)
    if not text or text in PRONOUNS or len(text) > 128 or " " in text:
        return None
    return text


def normalize_subject(value: str | None) -> str | None:
    return _resolve(value)


def _subject(structural: str | None, resolved: str | None) -> str | None:
    return normalize_subject(structural) or normalize_subject(resolved)


def resolve_subject(value: str) -> str:
    user = _resolve(value)
    if not user:
        raise ValueError("主体未解析")
    return user


@asynccontextmanager
async def _scope(
    db: Database, session: AsyncSession | None
) -> AsyncGenerator[AsyncSession]:
    """给了共享事务就用它，否则自带短事务（后台/测试路径）。"""
    if session is not None:
        yield session
        return
    async with db.session() as own:
        yield own


def _insert(s, table):
    """按当前 session 的方言造 insert。"""
    factory = pg_insert if s.get_bind().dialect.name == "postgresql" else sqlite_insert
    return factory(table)


async def _alias(
    s,
    *,
    scope: str,
    scope_id: str,
    alias: str,
    user_id: str,
    chat_id: str,
    round_id: str,
) -> bool:
    alias = _norm(alias)
    if not alias or alias == user_id or len(alias) > 128:
        return False
    await s.execute(
        _insert(s, alias_t)
        .values(
            id=uuid_hex(alias, scope, scope_id),
            chat_id=chat_id,
            scope=scope,
            scope_id=scope_id,
            alias=alias,
            user_id=user_id,
            round_id=round_id,
        )
        .on_conflict_do_update(
            index_elements=[alias_t.c.scope, alias_t.c.scope_id, alias_t.c.alias],
            set_={"user_id": user_id, "round_id": round_id},
        )
    )
    return True


def uuid_hex(*parts: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_OID, "|".join(parts)).hex


async def _merge_knowledge(s, chat_id: str, k: KnowledgeEntry, *, round_id: str) -> int:
    rows = (
        await s.execute(
            select(
                knowledge_t.c.id,
                knowledge_t.c.trigger_keywords,
                knowledge_t.c.sensitivity,
                knowledge_t.c.sensitive_category,
                knowledge_t.c.importance,
                knowledge_t.c.canonical_meaning,
                knowledge_t.c.date,
            ).where(knowledge_t.c.chat_id == chat_id)
        )
    ).all()
    want = {_norm(x) for x in k.trigger_keywords if _norm(x)}
    best: tuple[int, str] | None = None
    for row in rows:
        overlap = len(want & {_norm(x) for x in row.trigger_keywords or []})
        if overlap and (best is None or overlap > best[0]):
            best = (overlap, row.id)
    sensitive = _sensitive(k.sensitivity, k.category)
    if best is None:
        await s.execute(
            knowledge_t.insert().values(
                id=k.id,
                chat_id=chat_id,
                trigger_keywords=sorted(want),
                canonical_meaning=k.content,
                importance=k.importance,
                sensitivity=sensitive,
                sensitive_category=k.category,
                source_ctx=chat_id,
                round_id=round_id,
                date=k.date,
            )
        )
        return 1
    row = next(r for r in rows if r.id == best[1])
    await s.execute(
        knowledge_t.update()
        .where(knowledge_t.c.id == best[1])
        .values(
            trigger_keywords=sorted(
                {_norm(x) for x in row.trigger_keywords or [] if _norm(x)} | want
            ),
            canonical_meaning=k.content or row.canonical_meaning,
            importance=max(row.importance or 0, k.importance),
            sensitivity=(
                Sensitivity.SENSITIVE.value
                if Sensitivity.SENSITIVE.value in (row.sensitivity, sensitive)
                else Sensitivity.NORMAL.value
            ),
            sensitive_category=k.category or row.sensitive_category,
            date=k.date or row.date,
            round_id=round_id,
        )
    )
    return 1


async def _axes_row(s, user_id: str):
    ins = _insert(s, axes_t)
    await s.execute(
        ins.values(
            persona=PERSONA, user_id=user_id, updated_at=datetime.now(UTC)
        ).on_conflict_do_nothing(index_elements=[axes_t.c.persona, axes_t.c.user_id])
    )
    return (
        (
            await s.execute(
                select(axes_t).where(
                    axes_t.c.persona == PERSONA, axes_t.c.user_id == user_id
                )
            )
        )
        .mappings()
        .one()
    )


async def _axes(s, user_id: str) -> None:
    """familiarity 按自然日边际递减增长。"""
    row = await _axes_row(s, user_id)
    today = date.today()
    last = row["last_familiarity_date"]
    count = row["familiarity_day_count"] if last == today else 0
    await s.execute(
        axes_t.update()
        .where(axes_t.c.persona == PERSONA, axes_t.c.user_id == user_id)
        .values(
            familiarity=min(1.0, row["familiarity"] + 0.05 * (0.5**count)),
            last_familiarity_date=today,
            familiarity_day_count=count + 1,
            updated_at=datetime.now(UTC),
        )
    )


async def _trust(s, user_id: str) -> None:
    """信任加分记给做出披露的说话人，不记给被谈论者（ADR-0008 issue #181）。"""
    row = await _axes_row(s, user_id)
    await s.execute(
        axes_t.update()
        .where(axes_t.c.persona == PERSONA, axes_t.c.user_id == user_id)
        .values(trust=min(1.0, row["trust"] + 0.02), updated_at=datetime.now(UTC))
    )


async def write_commit(
    db: Database,
    payload: CommitPayload,
    chat_id: str,
    *,
    round_id: str = "",
    senders: list[tuple[str, str]] | None = None,
    speaker_id: str | None = None,
    promotion_days: int = 2,
    today: date | None = None,
    session: AsyncSession | None = None,
) -> WriteReport:
    report = WriteReport()
    touched: set[str] = set()
    day = today or datetime.now(UTC).date()
    async with _scope(db, session) as s:
        for e in payload.events:
            participants = list(
                dict.fromkeys(x for x in (_resolve(p) for p in e.participants) if x)
            )
            resolved = [x for x in (_resolve(s) for s in e.resolved_subjects) if x]
            for subject in resolved:
                if subject not in participants:
                    participants.append(subject)
            sens = _sensitive(e.sensitivity, e.category)
            occurs = e.occurred_at
            if occurs.tzinfo is None:
                occurs = occurs.replace(tzinfo=UTC)
            await s.execute(
                event_t.insert().values(
                    id=e.id,
                    chat_id=chat_id,
                    participants=participants,
                    description=e.description,
                    quotes=e.quotes,
                    importance=e.importance,
                    sensitivity=sens,
                    sensitive_category=e.category,
                    source_ctx=chat_id,
                    mood=list(e.mood) if e.mood else None,
                    occurred_at=occurs,
                    event_id=e.event_id,
                    round_id=round_id,
                    archived=False,
                    embedded=False,
                )
            )
            for user_id in participants:
                await s.execute(
                    _insert(s, part_t)
                    .values(event_id=e.id, user_id=user_id)
                    .on_conflict_do_nothing()
                )
            report.events += 1

        for f in payload.facts:
            user_id = _subject(f.user_id, f.resolved_subject)
            if not user_id:
                report.dropped += 1
                continue
            sens = _sensitive(f.sensitivity, f.category, f.key)
            old = (
                await s.execute(
                    select(fact_t)
                    .where(
                        fact_t.c.scope == "user",
                        fact_t.c.scope_id == user_id,
                        fact_t.c.key == f.key,
                        fact_t.c.status == "tentative",
                    )
                    .limit(1)
                )
            ).first()
            if old is not None and old.sensitivity == Sensitivity.SENSITIVE.value:
                sens = Sensitivity.SENSITIVE.value
            stmt = _insert(s, fact_t).values(
                id=f.id,
                user_id=user_id,
                scope="user",
                scope_id=user_id,
                key=f.key,
                value=f.value,
                confidence=f.confidence,
                importance=f.importance,
                status="tentative",
                sensitivity=sens,
                sensitive_category=f.category,
                source_ctx=chat_id,
                round_id=round_id,
                promotion_count=1,
                promotion_last_date=day,
            )
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=[
                        fact_t.c.scope,
                        fact_t.c.scope_id,
                        fact_t.c.key,
                        fact_t.c.status,
                    ],
                    set_={
                        "value": f.value,
                        "confidence": f.confidence,
                        "importance": f.importance,
                        "sensitivity": sens,
                        "sensitive_category": f.category,
                        "source_ctx": chat_id,
                        "round_id": round_id,
                        "updated_at": datetime.now(UTC),
                    },
                )
            )
            # sensitive 粘性：已有 sensitive 不被洗白
            await s.execute(
                fact_t.update()
                .where(
                    fact_t.c.scope == "user",
                    fact_t.c.scope_id == user_id,
                    fact_t.c.key == f.key,
                    fact_t.c.status == "tentative",
                    fact_t.c.sensitivity == Sensitivity.SENSITIVE.value,
                )
                .values(sensitivity=Sensitivity.SENSITIVE.value)
            )
            # 独立日期晋级：同一 tentative 命中 >= N 个不同日期即原地转正。
            if promotion_days > 0:
                count = 1
                if old is not None:
                    count = int(old.promotion_count or 0)
                    if old.promotion_last_date != day:
                        count += 1
                if count >= promotion_days:
                    confirmed = (
                        await s.execute(
                            select(fact_t.c.id)
                            .where(
                                fact_t.c.scope == "user",
                                fact_t.c.scope_id == user_id,
                                fact_t.c.key == f.key,
                                fact_t.c.status == "confirmed",
                            )
                            .limit(1)
                        )
                    ).scalar_one_or_none()
                    row_id = old.id if old is not None else f.id
                    if confirmed is None:
                        await s.execute(
                            fact_t.update()
                            .where(fact_t.c.id == row_id)
                            .values(
                                status="confirmed",
                                source="auto_promoted",
                                promotion_count=count,
                                promotion_last_date=day,
                                updated_at=datetime.now(UTC),
                            )
                        )
                    elif old is not None:
                        await s.execute(fact_t.delete().where(fact_t.c.id == old.id))
                    else:
                        await s.execute(fact_t.delete().where(fact_t.c.id == row_id))
                elif old is not None:
                    await s.execute(
                        fact_t.update()
                        .where(fact_t.c.id == old.id)
                        .values(promotion_count=count, promotion_last_date=day)
                    )
            report.facts += 1
            touched.add(user_id)
            if sens == Sensitivity.SENSITIVE.value:
                await _axes(s, user_id)
                await _trust(s, _resolve(f.speaker_id) or user_id)
            if _norm(f.key).casefold() in ALIAS_KEYS:
                if await _alias(
                    s,
                    scope="user",
                    scope_id=user_id,
                    alias=f.value,
                    user_id=user_id,
                    chat_id=chat_id,
                    round_id=round_id,
                ):
                    report.aliases += 1

        for r in payload.relations:
            a = _subject(r.user_a_id, r.resolved_subject_a)
            b = _subject(r.user_b_id, r.resolved_subject_b)
            if not a or not b or a == b:
                report.dropped += 1
                continue
            a, b = sorted((a, b))
            sens = _sensitive(r.sensitivity, r.category)
            values = {
                "familiarity": r.familiarity,
                "trust": r.trust,
                "affinity": r.affinity,
                "tension": r.tension,
                "knowing": r.knowing,
                "sensitivity": sens,
                "sensitive_category": r.category,
                "source_ctx": chat_id,
                "round_id": round_id,
            }
            stmt = _insert(s, relation_t).values(
                id=r.id,
                user_a=a,
                user_b=b,
                label=_norm(r.label) or _norm(r.evidence) or "未知",
                **values,
            )
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=[
                        relation_t.c.user_a,
                        relation_t.c.user_b,
                        relation_t.c.label,
                    ],
                    set_={
                        **values,
                        "evidence": r.evidence or "",
                    },
                )
            )
            report.relations += 1

        for k in payload.knowledge:
            report.knowledge += await _merge_knowledge(s, chat_id, k, round_id=round_id)

        for a in payload.aliases:
            user_id = _resolve(a.user_id)
            if not user_id:
                report.dropped += 1
                continue
            if await _alias(
                s,
                scope="user",
                scope_id=user_id,
                alias=a.alias,
                user_id=user_id,
                chat_id=chat_id,
                round_id=round_id,
            ):
                report.aliases += 1

        for sender_id, sender_name in senders or []:
            user_id = _resolve(sender_id)
            if not user_id:
                continue
            scopes = [("chat", chat_id)]
            if ":private:" in chat_id:
                scopes.append(("user", user_id))
            for scope, scope_id in scopes:
                if await _alias(
                    s,
                    scope=scope,
                    scope_id=scope_id,
                    alias=sender_name,
                    user_id=user_id,
                    chat_id=chat_id,
                    round_id=round_id,
                ):
                    report.aliases += 1
            await _axes(s, user_id)

        for act in payload.actions:
            await s.execute(
                action_t.insert().values(
                    id=act.id
                    if hasattr(act, "id")
                    else uuid_hex(round_id, act.tool_name),
                    round_id=round_id,
                    chat_id=chat_id,
                    tool_name=act.tool_name,
                    args_digest=act.args_digest,
                    result_digest=act.result_digest,
                )
            )
            report.actions += 1

        for i in payload.intents:
            await s.execute(
                intent_t.insert().values(
                    id=i.id,
                    chat_id=chat_id,
                    content=i.content,
                    fire_at=i.fire_at,
                    context_mode=i.context_mode,
                )
            )
            report.intents += 1

        for sp in payload.speaker_polarity:
            if not _resolve(sp.user_id):
                continue
            await _axes(s, sp.user_id)
            await s.execute(
                axes_t.update()
                .where(axes_t.c.persona == PERSONA, axes_t.c.user_id == sp.user_id)
                .values(affinity=sa_clamp("affinity", sp.value * 0.05, -1.0, 1.0))
            )

        for sc in payload.speaker_conflict:
            if not _resolve(sc.user_id):
                continue
            await _axes(s, sc.user_id)
            await s.execute(
                axes_t.update()
                .where(axes_t.c.persona == PERSONA, axes_t.c.user_id == sc.user_id)
                .values(
                    tension=sa_clamp("tension", sc.value * 0.3, 0.0, 1.0),
                    tension_updated_at=(
                        datetime.now(UTC) if sc.value else axes_t.c.tension_updated_at
                    ),
                )
            )
        if payload.interaction_polarity:
            from dxkuma_agent.storage.affect import SqlAffect

            resolved_speaker = _resolve(speaker_id) if speaker_id else None
            if resolved_speaker is None:
                for sender_id, _sender_name in reversed(senders or []):
                    candidate = _resolve(sender_id)
                    if candidate is not None:
                        resolved_speaker = candidate
                        break
            if resolved_speaker is None:
                try:
                    parsed_chat = ChatKey.parse(chat_id)
                except ValueError:
                    parsed_chat = None
                if parsed_chat is not None and parsed_chat.scope is Scope.PRIVATE:
                    resolved_speaker = parsed_chat.native_id
            await SqlAffect(db, params=SETTINGS.affect).apply_polarity(
                chat_id,
                polarity=payload.interaction_polarity,
                speaker_id=resolved_speaker,
                label="delta",
                session=s,
            )
    return report


def sa_clamp(column: str, delta: float, low: float, high: float):
    from sqlalchemy import case

    value = getattr(axes_t.c, column) + delta
    # PG 没有标量 max()/min()（那是聚合），SQLite 又没有 greatest()/least()；
    # CASE 两边通用。
    return case((value < low, low), (value > high, high), else_=value)


async def write_profile(
    db: Database,
    *,
    user_id: str,
    key: str,
    value: str,
    chat_id: str,
    round_id: str,
    sensitivity: Sensitivity = Sensitivity.NORMAL,
    category: str | None = None,
    session: AsyncSession | None = None,
) -> None:
    """用户显式纠正：直接写 confirmed，importance=10。"""
    user = resolve_subject(user_id)
    sens = _sensitive(sensitivity, category, key)
    async with _scope(db, session) as s:
        old = (
            await s.execute(
                select(fact_t.c.sensitivity)
                .where(
                    fact_t.c.scope == "user",
                    fact_t.c.scope_id == user,
                    fact_t.c.key == key,
                    fact_t.c.status == "confirmed",
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        if old == Sensitivity.SENSITIVE.value:
            sens = Sensitivity.SENSITIVE.value
        await s.execute(
            _insert(s, fact_t)
            .values(
                id=uuid_hex("profile", user, key, value),
                user_id=user,
                scope="user",
                scope_id=user,
                key=key,
                value=value,
                confidence=1.0,
                importance=10,
                status="confirmed",
                source="user_confirmed",
                sensitivity=sens,
                sensitive_category=category,
                source_ctx=chat_id,
                round_id=round_id,
            )
            .on_conflict_do_update(
                index_elements=[
                    fact_t.c.scope,
                    fact_t.c.scope_id,
                    fact_t.c.key,
                    fact_t.c.status,
                ],
                set_={
                    "value": value,
                    "importance": 10,
                    "source": "user_confirmed",
                    "sensitivity": sens,
                    "source_ctx": chat_id,
                    "round_id": round_id,
                    "updated_at": datetime.now(UTC),
                },
            )
        )


async def write_chat_profile(
    db: Database, *, chat_id: str, key: str, value: str, round_id: str
) -> None:
    """反思产出的会话级画像：chat scope + confirmed。"""
    async with db.session() as s:
        row = (
            await s.execute(
                select(fact_t.c.id)
                .where(fact_t.c.scope == "chat")
                .where(fact_t.c.scope_id == chat_id)
                .where(fact_t.c.key == key)
                .where(fact_t.c.status == "confirmed")
            )
        ).first()
        if row:
            await s.execute(
                fact_t.update()
                .where(fact_t.c.id == row[0])
                .values(value=value, updated_at=func.now())
            )
        else:
            await s.execute(
                fact_t.insert().values(
                    id=uuid.uuid4().hex,
                    scope="chat",
                    scope_id=chat_id,
                    key=key,
                    value=value,
                    status="confirmed",
                    source="reflection",
                    importance=10,
                    round_id=round_id,
                )
            )
