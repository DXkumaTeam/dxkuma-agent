"""delegate_task 同 chat 仅允许一个 running

Revision ID: 0026
Revises: 0025
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0026"
down_revision: str | None = "0025"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _index_exists() -> bool:
    inspector = sa.inspect(op.get_bind())
    return any(
        index["name"] == "uq_delegate_running_chat"
        for index in inspector.get_indexes("delegate_task")
    )


def _resolve_duplicate_running(bind: sa.Connection) -> None:
    rows = bind.execute(
        sa.text(
            "SELECT id, chat_id FROM delegate_task WHERE state = 'running' "
            "ORDER BY chat_id, created_at DESC, id DESC"
        )
    ).all()
    seen: set[str] = set()
    for task_id, chat_id in rows:
        if chat_id in seen:
            bind.execute(
                sa.text(
                    "UPDATE delegate_task SET state = 'interrupted', result = NULL, "
                    "updated_at = CURRENT_TIMESTAMP WHERE id = :id"
                ),
                {"id": task_id},
            )
        else:
            seen.add(chat_id)


def upgrade() -> None:
    # 新库在 0001 用当前 metadata 建表时已带该索引；老库才需要补。
    if _index_exists():
        return
    _resolve_duplicate_running(op.get_bind())
    op.create_index(
        "uq_delegate_running_chat",
        "delegate_task",
        ["chat_id"],
        unique=True,
        sqlite_where=sa.text("state = 'running'"),
        postgresql_where=sa.text("state = 'running'"),
    )


def downgrade() -> None:
    if _index_exists():
        op.drop_index("uq_delegate_running_chat", table_name="delegate_task")
