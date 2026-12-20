"""commit_memory 负载：用户侧只落处理后的记录。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date as date_t
from datetime import datetime
from enum import StrEnum
from typing import Any


class Sensitivity(StrEnum):
    NORMAL = "normal"
    SENSITIVE = "sensitive"


@dataclass(slots=True)
class EventEntry:
    participants: list[str]
    description: str
    occurred_at: datetime
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    resolved_subjects: list[str] = field(default_factory=list)
    subject_confidences: list[float | None] = field(default_factory=list)
    event_id: str | None = None
    quotes: list[str] = field(default_factory=list)
    importance: int = 5
    sensitivity: Sensitivity = Sensitivity.NORMAL
    category: str | None = None
    mood: tuple[float, float] | None = None
    source_chat_id: str = ""


@dataclass(slots=True)
class FactEntry:
    user_id: str | None
    key: str
    value: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    resolved_subject: str | None = None
    subject_confidence: float | None = None
    speaker_id: str | None = None
    confidence: float = 1.0
    sensitivity: Sensitivity = Sensitivity.NORMAL
    category: str | None = None
    importance: int = 5


@dataclass(slots=True)
class RelationEntry:
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    label: str = ""
    user_a_id: str | None = None
    user_b_id: str | None = None
    resolved_subject_a: str | None = None
    resolved_subject_b: str | None = None
    resolved_subject_a_confidence: float | None = None
    resolved_subject_b_confidence: float | None = None
    familiarity: float | None = None
    trust: float | None = None
    affinity: float | None = None
    tension: float | None = None
    knowing: bool = True
    sensitivity: Sensitivity = Sensitivity.NORMAL
    category: str | None = None
    evidence: str = ""


@dataclass(slots=True)
class AliasEntry:
    alias: str
    user_id: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)


@dataclass(slots=True)
class KnowledgeEntry:
    chat_id: str
    trigger_keywords: list[str]
    content: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    importance: int = 5
    sensitivity: Sensitivity = Sensitivity.NORMAL
    category: str | None = None
    date: date_t | None = None


@dataclass(slots=True)
class SentEntry:
    message_id: str
    content: str
    chat_id: str
    sent_at: datetime
    expects_reply: bool = False


@dataclass(slots=True)
class ActionEntry:
    tool_name: str
    args_digest: str
    result_digest: str


@dataclass(slots=True)
class IntentEntry:
    chat_id: str
    content: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    fire_at: datetime | None = None
    context_mode: bool = False


@dataclass(slots=True)
class SpeakerPolarity:
    user_id: str
    value: float


@dataclass(slots=True)
class CommitPayload:
    events: list[EventEntry] = field(default_factory=list)
    facts: list[FactEntry] = field(default_factory=list)
    relations: list[RelationEntry] = field(default_factory=list)
    knowledge: list[KnowledgeEntry] = field(default_factory=list)
    sent: list[SentEntry] = field(default_factory=list)
    actions: list[ActionEntry] = field(default_factory=list)
    intents: list[IntentEntry] = field(default_factory=list)
    aliases: list[AliasEntry] = field(default_factory=list)
    interaction_polarity: float = 0.0
    speaker_polarity: list[SpeakerPolarity] = field(default_factory=list)
    speaker_conflict: list[SpeakerPolarity] = field(default_factory=list)
    resolved_subject: str | None = None
    resolved_subject_confidence: float | None = None

    def is_empty(self) -> bool:
        return not any(
            (
                self.events,
                self.facts,
                self.relations,
                self.knowledge,
                self.sent,
                self.actions,
                self.intents,
                self.aliases,
            )
        )

    def validate(self, round_sent_ids: set[str], *, allow_empty: bool = False) -> None:
        """校验覆盖与字段；失败抛 ValueError 供工具回错。"""
        if self.is_empty() and not allow_empty:
            raise ValueError("commit 为空")
        covered = {s.message_id for s in self.sent}
        missing = round_sent_ids - covered
        if missing:
            raise ValueError(f"commit 未覆盖本轮发送：{sorted(missing)}")
        for e in self.events:
            if not e.description:
                raise ValueError("event 缺 description")
            if not e.participants and not e.resolved_subjects:
                raise ValueError("event 无参与者且回指未解析")
            if not 1 <= e.importance <= 10:
                raise ValueError("event importance 越界")
            if any(len(q) > 500 for q in e.quotes):
                raise ValueError("引用超过 500 字")
        for f in self.facts:
            if not f.key or not f.value:
                raise ValueError("fact 缺 key/value")
            if not f.user_id and not f.resolved_subject:
                raise ValueError("fact 主体回指未解析")
            if not 1 <= f.importance <= 10:
                raise ValueError("fact importance 越界")
        for r in self.relations:
            a = r.user_a_id or r.resolved_subject_a
            b = r.user_b_id or r.resolved_subject_b
            if not a or not b:
                raise ValueError("relation 主体回指未解析")
            if a == b:
                raise ValueError("relation 两端相同")
        for k in self.knowledge:
            if not k.trigger_keywords or not k.content:
                raise ValueError("knowledge 缺关键词/内容")
            if not 1 <= k.importance <= 10:
                raise ValueError("knowledge importance 越界")
        for a in self.aliases:
            if not a.alias or not a.user_id:
                raise ValueError("alias 缺 alias/user_id")

    def to_dict(self) -> dict[str, Any]:
        from dataclasses import asdict

        return asdict(self)


def _jsonable(value: Any) -> Any:
    from dataclasses import asdict, is_dataclass
    from enum import Enum

    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime | date_t):
        return value.isoformat()
    if is_dataclass(value):
        return _jsonable(asdict(value))
    if isinstance(value, tuple | list):
        return [_jsonable(item) for item in value]
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    return value


def _time_value(value: Any, default: datetime | None = None) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    if default is not None:
        return default
    return datetime.now()


def _date_value(value: Any) -> date_t | None:
    if isinstance(value, date_t):
        return value
    if isinstance(value, str):
        return date_t.fromisoformat(value)
    return None


def _sensitivity(value: Any) -> Sensitivity:
    return Sensitivity.SENSITIVE if value == "sensitive" else Sensitivity.NORMAL


def payload_to_json(payload: CommitPayload) -> dict[str, Any]:
    return _jsonable(payload)


def profiles_to_json(profiles: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return _jsonable(profiles)


def profile_from_json(profile: dict[str, Any]) -> dict[str, Any]:
    restored = dict(profile)
    if restored.get("sensitivity") is not None:
        restored["sensitivity"] = _sensitivity(restored["sensitivity"])
    return restored


def profiles_from_json(data: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    return [profile_from_json(profile) for profile in (data or [])]


def payload_from_json(data: dict[str, Any]) -> CommitPayload:
    p = CommitPayload(
        interaction_polarity=float(data.get("interaction_polarity") or 0.0),
        resolved_subject=data.get("resolved_subject"),
        resolved_subject_confidence=data.get("resolved_subject_confidence"),
    )
    for e in data.get("events", []):
        mood = e.get("mood")
        p.events.append(
            EventEntry(
                participants=list(e.get("participants", [])),
                description=str(e.get("description", "")),
                occurred_at=_time_value(e.get("occurred_at")),
                id=str(e.get("id") or uuid.uuid4().hex),
                resolved_subjects=list(e.get("resolved_subjects", [])),
                subject_confidences=list(e.get("subject_confidences", [])),
                event_id=e.get("event_id"),
                quotes=list(e.get("quotes", [])),
                importance=int(e.get("importance", 5)),
                sensitivity=_sensitivity(e.get("sensitivity")),
                category=e.get("category"),
                mood=(float(mood[0]), float(mood[1]))
                if isinstance(mood, list | tuple) and len(mood) == 2
                else None,
                source_chat_id=str(e.get("source_chat_id") or ""),
            )
        )
    for f in data.get("facts", []):
        p.facts.append(
            FactEntry(
                user_id=f.get("user_id"),
                key=str(f.get("key", "")),
                value=str(f.get("value", "")),
                id=str(f.get("id") or uuid.uuid4().hex),
                resolved_subject=f.get("resolved_subject"),
                subject_confidence=f.get("subject_confidence"),
                speaker_id=f.get("speaker_id"),
                confidence=float(f.get("confidence", 1.0)),
                sensitivity=_sensitivity(f.get("sensitivity")),
                category=f.get("category"),
                importance=int(f.get("importance", 5)),
            )
        )
    for r in data.get("relations", []):
        p.relations.append(
            RelationEntry(
                id=str(r.get("id") or uuid.uuid4().hex),
                label=str(r.get("label", "")),
                user_a_id=r.get("user_a_id"),
                user_b_id=r.get("user_b_id"),
                resolved_subject_a=r.get("resolved_subject_a"),
                resolved_subject_b=r.get("resolved_subject_b"),
                resolved_subject_a_confidence=r.get("resolved_subject_a_confidence"),
                resolved_subject_b_confidence=r.get("resolved_subject_b_confidence"),
                familiarity=r.get("familiarity"),
                trust=r.get("trust"),
                affinity=r.get("affinity"),
                tension=r.get("tension"),
                knowing=bool(r.get("knowing", True)),
                sensitivity=_sensitivity(r.get("sensitivity")),
                category=r.get("category"),
                evidence=str(r.get("evidence", "")),
            )
        )
    for a in data.get("aliases", []):
        p.aliases.append(
            AliasEntry(
                alias=str(a.get("alias", "")),
                user_id=str(a.get("user_id", "")),
                id=str(a.get("id") or uuid.uuid4().hex),
            )
        )
    for k in data.get("knowledge", []):
        p.knowledge.append(
            KnowledgeEntry(
                chat_id=str(k.get("chat_id", "")),
                trigger_keywords=list(k.get("trigger_keywords", [])),
                content=str(k.get("content", "")),
                id=str(k.get("id") or uuid.uuid4().hex),
                importance=int(k.get("importance", 5)),
                sensitivity=_sensitivity(k.get("sensitivity")),
                category=k.get("category"),
                date=_date_value(k.get("date")),
            )
        )
    for s in data.get("sent", []):
        p.sent.append(
            SentEntry(
                message_id=str(s.get("message_id", "")),
                content=str(s.get("content", "")),
                chat_id=str(s.get("chat_id", "")),
                sent_at=_time_value(s.get("sent_at")),
                expects_reply=bool(s.get("expects_reply", False)),
            )
        )
    for a in data.get("actions", []):
        p.actions.append(
            ActionEntry(
                tool_name=str(a.get("tool_name", "")),
                args_digest=str(a.get("args_digest", "")),
                result_digest=str(a.get("result_digest", "")),
            )
        )
    for i in data.get("intents", []):
        fire = i.get("fire_at")
        p.intents.append(
            IntentEntry(
                chat_id=str(i.get("chat_id", "")),
                content=str(i.get("content", "")),
                id=str(i.get("id") or uuid.uuid4().hex),
                fire_at=_time_value(fire) if fire else None,
                context_mode=bool(i.get("context_mode", False)),
            )
        )
    for sp in data.get("speaker_polarity", []):
        p.speaker_polarity.append(
            SpeakerPolarity(str(sp.get("user_id", "")), float(sp.get("value") or 0.0))
        )
    for sc in data.get("speaker_conflict", []):
        p.speaker_conflict.append(
            SpeakerPolarity(str(sc.get("user_id", "")), float(sc.get("value") or 0.0))
        )
    return p
