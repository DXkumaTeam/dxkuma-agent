"""delegate_task 增加跨实例取消请求标记

Revision ID: 0034
Revises: 0033
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0034"
down_revision: str | None = "0033"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    default = "0" if op.get_bind().dialect.name == "sqlite" else "FALSE"
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS "
        f"cancel_requested BOOLEAN NOT NULL DEFAULT {default}"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS cancel_requested")
