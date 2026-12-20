"""chat 遗忘版本：保护恢复转录与缓存不被旧任务写回

Revision ID: 0036
Revises: 0035
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0036"
down_revision: str | None = "0035"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _table_exists() -> bool:
    return "chat_forget" in sa.inspect(op.get_bind()).get_table_names()


def upgrade() -> None:
    # 新库在 0001 用当前 metadata 建表时已带该表；老库才需要补。
    if _table_exists():
        return
    op.create_table(
        "chat_forget",
        sa.Column("chat_id", sa.String(128), primary_key=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )


def downgrade() -> None:
    if _table_exists():
        op.drop_table("chat_forget")
