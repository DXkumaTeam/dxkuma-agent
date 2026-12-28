"""未接话回合的持久化副作用回收：意图与 Callback 必须与转录同生命周期。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import case, delete, exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version
from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import ephemeral_cleanup as cleanup_t
from dxkuma_agent.storage.tables import intent as intent_t
from dxkuma_agent.storage.tables import round_ephemeral_decision as decision_t

_ROUND_EXPORT_KINDS = ("intent_noted", "callback_registered")
DECISION_PENDING = "pending"
DECISION_KEPT = "kept"
DECISION_CLEANED = "cleaned"


class RoundSideEffects(set[tuple[str, str]]):
    """携带来源回合的副作用快照；删除入口据此做带标记的原子失效。"""

    def __init__(
        self,
        items: set[tuple[str, str]] | None = None,
        *,
        round_id: str | None = None,
        chat_id: str | None = None,
    ) -> None:
        super().__init__(items or ())
        self.round_id = round_id
        self.chat_id = chat_id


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


async def round_ephemeral_cleaned(session: AsyncSession, round_id: str) -> bool:
    """清理完成标记与副作用读写共用事务快照，供迟到终态持续失效。"""
    row = (
        await session.execute(
            select(cleanup_t.c.round_id).where(cleanup_t.c.round_id == round_id)
        )
    ).first()
    return row is not None


async def _mark_ephemeral_cleaned(
    session: AsyncSession, round_id: str, chat_id: str, now: datetime
) -> None:
    bind = session.get_bind()
    insert_cls = sqlite_insert if bind.dialect.name == "sqlite" else pg_insert
    await session.execute(
        insert_cls(cleanup_t)
        .values(round_id=round_id, chat_id=chat_id, cleaned_at=now)
        .on_conflict_do_nothing(index_elements=[cleanup_t.c.round_id])
    )


async def _set_round_decision(
    session: AsyncSession,
    round_id: str,
    chat_id: str,
    decision: str,
    now: datetime,
) -> None:
    bind = session.get_bind()
    insert_cls = sqlite_insert if bind.dialect.name == "sqlite" else pg_insert
    await session.execute(
        insert_cls(decision_t)
        .values(
            round_id=round_id,
            chat_id=chat_id,
            decision=decision,
            updated_at=now,
        )
        .on_conflict_do_update(
            index_elements=[decision_t.c.round_id],
            set_={"chat_id": chat_id, "decision": decision, "updated_at": now},
        )
    )


async def _visible_pending_count(session: AsyncSession, chat_id: str) -> int:
    return int(
        (
            await session.execute(
                select(func.count())
                .select_from(callback_t)
                .where(callback_t.c.chat_id == chat_id)
                .where(callback_t.c.state == "pending")
                .where(round_origin_visible(callback_t.c.origin_round_id))
            )
        ).scalar_one()
        or 0
    )


async def publish_round_decision(
    db: Database, round_id: str, chat_id: str, decision: str
) -> None:
    """在派生副作用可被消费前持久发布来源回合的保留/清理决定。"""
    now = datetime.now(UTC)
    async with db.transaction() as s:
        await lock_forget_version(db, s, chat_id)
        visible_before = (
            await _visible_pending_count(s, chat_id) if decision == DECISION_KEPT else 0
        )
        await _set_round_decision(s, round_id, chat_id, decision, now)
        if decision == DECISION_KEPT:
            from dxkuma_agent.storage.callbacks import reapply_callback_capacity

            await reapply_callback_capacity(db, s, chat_id, fallback_cap=visible_before)


async def ensure_round_decision_kept(db: Database, round_id: str, chat_id: str) -> None:
    """恢复已交付回合时同步收敛保留决定，不覆盖已经清理的终态。"""
    now = datetime.now(UTC)
    async with db.transaction() as s:
        await lock_forget_version(db, s, chat_id)
        visible_before = await _visible_pending_count(s, chat_id)
        bind = s.get_bind()
        insert_cls = sqlite_insert if bind.dialect.name == "sqlite" else pg_insert
        await s.execute(
            insert_cls(decision_t)
            .values(
                round_id=round_id,
                chat_id=chat_id,
                decision=DECISION_KEPT,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=[decision_t.c.round_id],
                set_={
                    "chat_id": chat_id,
                    "decision": DECISION_KEPT,
                    "updated_at": now,
                },
                where=decision_t.c.decision != DECISION_CLEANED,
            )
        )
        current = (
            await s.execute(
                select(decision_t.c.decision).where(decision_t.c.round_id == round_id)
            )
        ).scalar_one_or_none()
        if current == DECISION_KEPT:
            from dxkuma_agent.storage.callbacks import reapply_callback_capacity

            await reapply_callback_capacity(db, s, chat_id, fallback_cap=visible_before)


def round_origin_visible(origin_column: Any) -> Any:
    """只有已发布保留决定的来源回合派生副作用对消费者可见。"""
    return ~exists(
        select(decision_t.c.round_id).where(
            decision_t.c.round_id == origin_column,
            decision_t.c.decision != DECISION_KEPT,
        )
    )


async def clear_round_side_effects(db: Database, round_id: str, chat_id: str) -> int:
    """在一个事务内完成“标记已清理 + 发布决定 + 失效同源副作用”。

    先写持久标记，再锁住同源委托行：迟到终态/回投要么先提交后被本次
    按来源删除，要么等锁后看到标记而不再生成可消费 Callback 或正文。
    """
    now = datetime.now(UTC)
    async with db.transaction() as s:
        await _mark_ephemeral_cleaned(s, round_id, chat_id, now)
        await _set_round_decision(s, round_id, chat_id, DECISION_CLEANED, now)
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
        legacy = _row_ids([dict(row) for row in audit_rows], round_id, chat_id)
        legacy_intents = sorted(value for kind, value in legacy if kind == "intent")
        legacy_callbacks = sorted(value for kind, value in legacy if kind == "callback")
        await s.execute(
            select(delegate_t.c.id)
            .where(delegate_t.c.chat_id == chat_id)
            .where(delegate_t.c.origin_round_id == round_id)
            .with_for_update()
        )
        removed = 0
        callback_filter = callback_t.c.origin_round_id == round_id
        if legacy_callbacks:
            callback_filter = or_(
                callback_filter, callback_t.c.id.in_(legacy_callbacks)
            )
        result = cast(
            "CursorResult[Any]",
            await s.execute(
                delete(callback_t)
                .where(callback_t.c.chat_id == chat_id)
                .where(callback_filter)
            ),
        )
        removed += int(result.rowcount or 0)
        intent_filter = intent_t.c.origin_round_id == round_id
        if legacy_intents:
            intent_filter = or_(intent_filter, intent_t.c.id.in_(legacy_intents))
        result = cast(
            "CursorResult[Any]",
            await s.execute(
                delete(intent_t)
                .where(intent_t.c.chat_id == chat_id)
                .where(intent_filter)
            ),
        )
        removed += int(result.rowcount or 0)
        result = cast(
            "CursorResult[Any]",
            await s.execute(
                update(delegate_t)
                .where(delegate_t.c.chat_id == chat_id)
                .where(delegate_t.c.origin_round_id == round_id)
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
    return RoundSideEffects(found, round_id=round_id, chat_id=chat_id)


async def delete_side_effects(
    db: Database, chat_id: str, ids: set[tuple[str, str]]
) -> int:
    if (
        isinstance(ids, RoundSideEffects)
        and ids.round_id is not None
        and ids.chat_id == chat_id
    ):
        return await clear_round_side_effects(db, ids.round_id, chat_id)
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
