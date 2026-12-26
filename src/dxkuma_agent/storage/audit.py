"""audit 表的持久化审计。"""

from __future__ import annotations

import datetime as dt
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from sqlalchemy import RowMapping, or_, select, update

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import audit

_AMBIENT_SESSION: ContextVar[Any | None] = ContextVar(
    "dxkuma_audit_session", default=None
)


@contextmanager
def audit_session(session: Any) -> Generator[None]:
    """让 SqlAudit.write 在当前事务内落库，保证 ACK 与版本复核原子可见。"""
    token = _AMBIENT_SESSION.set(session)
    try:
        yield
    finally:
        _AMBIENT_SESSION.reset(token)


async def scrub_round_transcript(session: Any, round_id: str, chat_id: str) -> None:
    rows = (
        (
            await session.execute(
                select(audit.c.id, audit.c.payload)
                .where(audit.c.kind == "round_ack")
                .where(
                    or_(
                        audit.c.chat_id == chat_id,
                        audit.c.payload["chat_id"].as_string() == chat_id,
                    )
                )
            )
        )
        .mappings()
        .all()
    )
    for row in rows:
        payload = row["payload"]
        if (
            not isinstance(payload, dict)
            or str(payload.get("round_id", "")) != round_id
        ):
            continue
        if "transcript" not in payload and "events" not in payload:
            continue
        cleaned = {
            key: value
            for key, value in payload.items()
            if key not in ("transcript", "events")
        }
        cleaned["transcript_purged"] = True
        await session.execute(
            update(audit).where(audit.c.id == row["id"]).values(payload=cleaned)
        )


def sanitize_audit_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """持久化审计只保留结构化字段与异常类型，不落 reason/error 原文。"""
    clean = dict(fields)
    for key in ("reason", "error"):
        if key not in clean:
            continue
        value = clean.pop(key)
        if isinstance(value, BaseException):
            clean.setdefault("error_type", type(value).__name__)
    return clean


class SqlAudit:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def write(self, kind: str, **fields: Any) -> None:
        ambient = _AMBIENT_SESSION.get()
        if ambient is not None:
            await self.write_in(ambient, kind, **fields)
            return
        async with self._db.session() as s:
            await self.write_in(s, kind, **fields)

    async def write_in(self, session: Any, kind: str, **fields: Any) -> None:
        payload = sanitize_audit_fields(fields)
        raw_chat = fields.get("chat_id")
        chat_id = str(raw_chat) if raw_chat is not None and str(raw_chat) else None
        await session.execute(
            audit.insert().values(
                kind=kind,
                chat_id=chat_id,
                ts=dt.datetime.now(dt.UTC),
                payload=payload,
            )
        )

    async def scrub_transcript(self, round_id: str, chat_id: str) -> None:
        """过后即焚：移除该回合 ACK 审计里的原始转录正文。"""
        async with self._db.transaction() as s:
            await scrub_round_transcript(s, round_id, chat_id)

    async def recent(
        self,
        limit: int = 50,
        *,
        chat_id: str | None = None,
        kind: str | None = None,
    ) -> list[RowMapping]:
        stmt = select(audit)
        if chat_id:
            stmt = stmt.where(
                or_(
                    audit.c.chat_id == chat_id,
                    audit.c.payload["chat_id"].as_string() == chat_id,
                )
            )
        if kind:
            stmt = stmt.where(audit.c.kind == kind)
        async with self._db.session() as s:
            stmt = stmt.order_by(audit.c.ts.desc(), audit.c.id.desc()).limit(limit)
            rows = (await s.execute(stmt)).mappings().all()
        return list(rows)
