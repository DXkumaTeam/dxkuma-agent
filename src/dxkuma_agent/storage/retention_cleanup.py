"""未接话回合的持久化副作用回收：意图与 Callback 必须与转录同生命周期。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import case, delete, select, update
from sqlalchemy.engine import CursorResult

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import intent as intent_t

_ROUND_EXPORT_KINDS = ("intent_noted", "callback_registered")


def _row_ids(rows: list[dict], round_id: str, chat_id: str) -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for row in rows:
        payload = row.get("payload") or {}
        if not isinstance(payload, dict):
            continue
        if str(payload.get("round_id", "")) != round_id:
            continue
        if str(payload.get("chat_id", "")) != chat_id:
            continue
        kind = row.get("kind")
        if kind == "intent_noted" and payload.get("intent_id"):
            found.add(("intent", str(payload["intent_id"])))
        elif kind == "callback_registered" and payload.get("callback_id"):
            found.add(("callback", str(payload["callback_id"])))
    return found


async def round_side_effect_ids(
    db: Database, round_id: str, chat_id: str
) -> set[tuple[str, str]]:
    """只取显式归属本回合的副作用：行来源标记与旧审计关联。"""
    async with db.session() as s:
        audit_rows = (
            (
                await s.execute(
                    select(audit_t.c.kind, audit_t.c.payload)
                    .where(audit_t.c.kind.in_(_ROUND_EXPORT_KINDS))
                    .where(audit_t.c.chat_id == chat_id)
                )
            )
            .mappings()
            .all()
        )
        intent_ids = (
            (
                await s.execute(
                    select(intent_t.c.id)
                    .where(intent_t.c.chat_id == chat_id)
                    .where(intent_t.c.origin_round_id == round_id)
                )
            )
            .scalars()
            .all()
        )
        callback_ids = (
            (
                await s.execute(
                    select(callback_t.c.id)
                    .where(callback_t.c.chat_id == chat_id)
                    .where(callback_t.c.origin_round_id == round_id)
                )
            )
            .scalars()
            .all()
        )
        delegate_ids = (
            (
                await s.execute(
                    select(delegate_t.c.id)
                    .where(delegate_t.c.chat_id == chat_id)
                    .where(delegate_t.c.origin_round_id == round_id)
                )
            )
            .scalars()
            .all()
        )
    found = _row_ids([dict(row) for row in audit_rows], round_id, chat_id)
    found |= {("intent", str(value)) for value in intent_ids}
    found |= {("callback", str(value)) for value in callback_ids}
    found |= {("delegate", str(value)) for value in delegate_ids}
    return found


async def delete_side_effects(
    db: Database, chat_id: str, ids: set[tuple[str, str]]
) -> int:
    intent_ids = sorted(value for kind, value in ids if kind == "intent")
    callback_ids = sorted(value for kind, value in ids if kind == "callback")
    delegate_ids = sorted(value for kind, value in ids if kind == "delegate")
    if not intent_ids and not callback_ids and not delegate_ids:
        return 0
    async with db.transaction() as s:
        removed = 0
        if intent_ids:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(intent_t)
                    .where(intent_t.c.chat_id == chat_id)
                    .where(intent_t.c.id.in_(intent_ids))
                ),
            )
            removed += int(result.rowcount or 0)
        if callback_ids:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    delete(callback_t)
                    .where(callback_t.c.chat_id == chat_id)
                    .where(callback_t.c.id.in_(callback_ids))
                ),
            )
            removed += int(result.rowcount or 0)
        if delegate_ids:
            # 未接话回合派生的委托只保留后台执行骨架：抹去正文与结果，
            # 运行中的请求取消，callback_pending 的直接收敛为无回调取消。
            now = datetime.now(UTC)
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(delegate_t)
                    .where(delegate_t.c.chat_id == chat_id)
                    .where(delegate_t.c.id.in_(delegate_ids))
                    .values(
                        prompt="",
                        result=None,
                        state=case(
                            (delegate_t.c.state == "callback_pending", "cancelled"),
                            else_=delegate_t.c.state,
                        ),
                        pending_state=case(
                            (delegate_t.c.state == "callback_pending", None),
                            else_=delegate_t.c.pending_state,
                        ),
                        cancel_requested=case(
                            (delegate_t.c.state == "running", True),
                            (delegate_t.c.state == "callback_pending", False),
                            else_=delegate_t.c.cancel_requested,
                        ),
                        updated_at=now,
                    )
                ),
            )
            removed += int(result.rowcount or 0)
    return removed


async def round_side_effects_to_remove(
    db: Database, round_id: str, chat_id: str
) -> set[tuple[str, str]]:
    return await round_side_effect_ids(db, round_id, chat_id)
