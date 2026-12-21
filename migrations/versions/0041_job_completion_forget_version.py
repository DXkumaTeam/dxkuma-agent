"""job_completion 保存记忆恢复对应的遗忘版本

Revision ID: 0041
Revises: 0040
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0041"
down_revision: str | None = "0040"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE job_completion ADD COLUMN IF NOT EXISTS forget_version INTEGER"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE job_completion DROP COLUMN IF EXISTS forget_version")
