"""第 28 轮复审回归：公开来源 Callback 容量。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    ensure_round_decision_kept,
    publish_round_decision,
)
from dxkuma_agent.storage.tables import callback as callback_t


async def test_publish_kept_reapplies_capacity_for_hidden_callbacks() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        callbacks = SqlCallbacks(db)
        chat = "onebot12:private:keptcap"
        legal = await callbacks.add_capped(
            chat, content="legal", max_pending=1, source="task_completion"
        )
        assert legal is not None
        await publish_round_decision(db, "r-kept", chat, DECISION_PENDING)
        hidden = await callbacks.add_capped(
            chat,
            content="hidden",
            max_pending=1,
            source="task_completion",
            origin_round_id="r-kept",
        )
        assert hidden is not None
        await publish_round_decision(db, "r-kept", chat, DECISION_KEPT)
        async with db.session() as session:
            rows = (
                await session.execute(
                    select(callback_t.c.id, callback_t.c.state).where(
                        callback_t.c.chat_id == chat
                    )
                )
            ).all()
        states = {str(row.id): str(row.state) for row in rows}
        assert states[legal] == "cancelled"
        assert states[hidden] == "pending"

        chat2 = "onebot12:private:keptpriority"
        completion = await callbacks.add_capped(
            chat2, content="completion", max_pending=1, source="task_completion"
        )
        assert completion is not None
        await publish_round_decision(db, "r-priority", chat2, DECISION_PENDING)
        reminder = await callbacks.add_capped(
            chat2,
            content="reminder",
            max_pending=1,
            source="reminder",
            origin_round_id="r-priority",
        )
        assert reminder is not None
        await ensure_round_decision_kept(db, "r-priority", chat2)
        due = await callbacks.due(datetime.now(UTC) + timedelta(seconds=1))
        assert [row["id"] for row in due if row["chat_id"] == chat2] == [completion]
    finally:
        await db.dispose()
