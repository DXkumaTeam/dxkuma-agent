"""delegate_task 记录待补偿的委托用量

Revision ID: 0043
Revises: 0042
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0043"
down_revision: str | None = "0042"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS cost_tokens INTEGER")
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS cost_cache_read INTEGER"
    )
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS cost_cache_creation INTEGER"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS cost_cache_creation")
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS cost_cache_read")
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS cost_tokens")
