"""job_completion 增加记忆恢复所需的提交负载

Revision ID: 0031
Revises: 0030
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0031"
down_revision: str | None = "0030"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    for column in ("payload", "senders", "profiles"):
        op.execute(
            f"ALTER TABLE job_completion ADD COLUMN IF NOT EXISTS {column} JSONB"
        )


def downgrade() -> None:
    for column in ("profiles", "senders", "payload"):
        op.execute(f"ALTER TABLE job_completion DROP COLUMN IF EXISTS {column}")
