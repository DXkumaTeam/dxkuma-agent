"""delegate_task 增加执行者身份与租约

Revision ID: 0032
Revises: 0031
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0032"
down_revision: str | None = "0031"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS owner_id VARCHAR(64)"
    )
    op.execute(
        "ALTER TABLE delegate_task ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS lease_until")
    op.execute("ALTER TABLE delegate_task DROP COLUMN IF EXISTS owner_id")
