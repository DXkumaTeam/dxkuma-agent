"""cost 记录委托执行代次

Revision ID: 0042
Revises: 0041
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0042"
down_revision: str | None = "0041"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("ALTER TABLE cost ADD COLUMN IF NOT EXISTS task_id VARCHAR(64)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_cost_task_id ON cost (task_id)")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_cost_task_id")
    op.execute("ALTER TABLE cost DROP COLUMN IF EXISTS task_id")
