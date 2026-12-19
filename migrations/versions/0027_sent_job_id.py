"""sent 增加稳定作业 ID 索引

Revision ID: 0027
Revises: 0026
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0027"
down_revision: str | None = "0026"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("ALTER TABLE sent ADD COLUMN IF NOT EXISTS job_id VARCHAR(64)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_sent_job_id ON sent (job_id)")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_sent_job_id")
    op.execute("ALTER TABLE sent DROP COLUMN IF EXISTS job_id")
