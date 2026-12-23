"""audit 表的持久化审计。"""

from __future__ import annotations

import datetime as dt
from typing import Any

from sqlalchemy import RowMapping, or_, select

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import audit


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
        payload = sanitize_audit_fields(fields)
        raw_chat = fields.get("chat_id")
        chat_id = str(raw_chat) if raw_chat is not None and str(raw_chat) else None
        async with self._db.session() as s:
            await s.execute(
                audit.insert().values(
                    kind=kind,
                    chat_id=chat_id,
                    ts=dt.datetime.now(dt.UTC),
                    payload=payload,
                )
            )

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
