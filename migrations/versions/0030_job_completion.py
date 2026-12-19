"""作业完成事实表：独立于 sent log 记录合法沉默/已发送

Revision ID: 0030
Revises: 0029
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0030"
down_revision: str | None = "0029"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "CREATE TABLE IF NOT EXISTS job_completion ("
        "job_id VARCHAR(64) PRIMARY KEY, "
        "chat_id VARCHAR(128) NOT NULL, "
        "outcome VARCHAR(32) NOT NULL, "
        "round_id VARCHAR(32), "
        "created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
        "updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS job_completion")
