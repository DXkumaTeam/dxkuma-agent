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


def upgrade() -> None:
    # 新库在 0001 用当前 metadata 建表时已带该索引；老库才需要补。
    if _index_exists():
        return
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
