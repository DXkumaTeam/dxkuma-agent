"""待记账成本独立台账，并与遗忘删除解耦

Revision ID: 0045
Revises: 0044
Create Date: 2026-12-22
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

from dxkuma_agent.storage.tables import metadata

revision: str = "0045"
down_revision: str | None = "0044"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_table(name: str) -> bool:
    return name in sa.inspect(op.get_bind()).get_table_names()


_EXPECTED_TYPES = {
    "cost_tokens": sa.Integer,
    "cost_cache_read": sa.Integer,
    "cost_cache_creation": sa.Integer,
    "forget_version": sa.Integer,
}


def _validate_delegate_columns() -> None:
    if not _has_table("delegate_task"):
        return
    bind = op.get_bind()
    cols = {col["name"]: col for col in sa.inspect(bind).get_columns("delegate_task")}
    for name, expected in _EXPECTED_TYPES.items():
        col = cols.get(name)
        if col is None:
            raise RuntimeError(f"delegate_task.{name} 缺失")
        actual = col.get("type")
        if not isinstance(actual, expected):
            raise RuntimeError(
                f"delegate_task.{name} 类型不兼容：期望 Integer，实际 {actual!r}"
            )
        if not bool(col.get("nullable")):
            raise RuntimeError(f"delegate_task.{name} 必须可空")
        if col.get("default") is not None:
            raise RuntimeError(
                f"delegate_task.{name} 默认值不兼容："
                f"期望无默认值，实际 {col.get('default')!r}"
            )


def _row_time(value: object, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return fallback


def upgrade() -> None:
    _validate_delegate_columns()
    if not _has_table("pending_cost"):
        metadata.tables["pending_cost"].create(bind=op.get_bind(), checkfirst=True)
    bind = op.get_bind()
    if not _has_table("delegate_task"):
        return
    rows = bind.execute(
        sa.text(
            "SELECT id, chat_id, cost_tokens, cost_cache_read, cost_cache_creation, "
            "updated_at FROM delegate_task WHERE cost_tokens IS NOT NULL "
            "OR cost_cache_read IS NOT NULL OR cost_cache_creation IS NOT NULL"
        )
    ).all()
    if not rows:
        return
    now = datetime.now(UTC)
    values = [
        {
            "task_id": row[0],
            "charge_key": "base",
            "chat_id": row[1],
            "tokens": max(0, int(row[2] or 0)),
            "cache_read": max(0, int(row[3] or 0)),
            "cache_creation": max(0, int(row[4] or 0)),
            "incurred_at": _row_time(row[5], now),
            "created_at": now,
            "updated_at": now,
        }
        for row in rows
    ]
    existing = {
        (r[0], r[1])
        for r in bind.execute(
            sa.text("SELECT task_id, charge_key FROM pending_cost")
        ).all()
    }
    pending = [v for v in values if (v["task_id"], v["charge_key"]) not in existing]
    if pending:
        bind.execute(metadata.tables["pending_cost"].insert(), pending)


def downgrade() -> None:
    if _has_table("pending_cost"):
        op.drop_table("pending_cost")
