"""delegate_task 记录待回投 Callback 的原始终态

Revision ID: 0037
Revises: 0036
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0037"
down_revision: str | None = "0036"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS pending_state VARCHAR(16)"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS pending_state")
