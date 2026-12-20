"""job_completion 保存记忆恢复前的原始执行结论

Revision ID: 0033
Revises: 0032
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0033"
down_revision: str | None = "0032"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE job_completion "
        "ADD COLUMN IF NOT EXISTS pending_outcome VARCHAR(32)"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE job_completion DROP COLUMN IF EXISTS pending_outcome")
