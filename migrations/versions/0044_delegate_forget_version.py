"""delegate_task 记录创建时的遗忘版本

Revision ID: 0044
Revises: 0043
Create Date: 2026-12-22
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0044"
down_revision: str | None = "0043"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS forget_version INTEGER"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS forget_version")
