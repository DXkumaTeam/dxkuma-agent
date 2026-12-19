"""callback / scheduled_job 增加认领令牌与租约时间

Revision ID: 0029
Revises: 0028
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0029"
down_revision: str | None = "0028"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    for table in ("callback", "scheduled_job"):
        op.execute(
            f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS claim_token VARCHAR(32)"
        )
        op.execute(
            f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ"
        )


def downgrade() -> None:
    for table in ("callback", "scheduled_job"):
        op.execute(f"ALTER TABLE {table} DROP COLUMN IF EXISTS claimed_at")
        op.execute(f"ALTER TABLE {table} DROP COLUMN IF EXISTS claim_token")
