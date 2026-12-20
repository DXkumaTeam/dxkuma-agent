"""同 chat、kind 只允许一条活跃调度作业

Revision ID: 0035
Revises: 0034
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0035"
down_revision: str | None = "0034"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    rows = bind.execute(
        sa.text(
            "SELECT id, chat_id, kind FROM scheduled_job "
            "WHERE state IN ('pending', 'claimed') "
            "ORDER BY chat_id, kind, created_at DESC, id DESC"
        )
    ).fetchall()
    seen: set[tuple[str, str]] = set()
    for job_id, chat_id, kind in rows:
        key = (kind, chat_id)
        if key in seen:
            bind.execute(
                sa.text(
                    "UPDATE scheduled_job SET state = 'cancelled', "
                    "claim_token = NULL, claimed_at = NULL, "
                    "updated_at = CURRENT_TIMESTAMP WHERE id = :id"
                ),
                {"id": job_id},
            )
        else:
            seen.add(key)
    op.create_index(
        "uq_scheduled_active_chat_kind",
        "scheduled_job",
        ["kind", "chat_id"],
        unique=True,
        sqlite_where=sa.text("state IN ('pending', 'claimed')"),
        postgresql_where=sa.text("state IN ('pending', 'claimed')"),
    )


def downgrade() -> None:
    op.drop_index("uq_scheduled_active_chat_kind", table_name="scheduled_job")
