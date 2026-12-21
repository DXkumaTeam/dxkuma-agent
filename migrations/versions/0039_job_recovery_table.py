"""作业恢复证据独立存储：开始标记与待恢复转录按 job_id 直接索引

Revision ID: 0039
Revises: 0038
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0039"
down_revision: str | None = "0038"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

JSONType = sa.JSON().with_variant(JSONB(), "postgresql")


def _table_exists() -> bool:
    return "job_recovery" in sa.inspect(op.get_bind()).get_table_names()


def upgrade() -> None:
    created = not _table_exists()
    if created:
        op.create_table(
            "job_recovery",
            sa.Column("job_id", sa.String(64), primary_key=True),
            sa.Column("chat_id", sa.String(128), nullable=False),
            sa.Column("started_round_id", sa.String(32)),
            sa.Column("started_owner_token", sa.String(64)),
            sa.Column("started_forget_version", sa.Integer()),
            sa.Column("started_at", sa.DateTime(timezone=True)),
            sa.Column("journal_round_id", sa.String(32)),
            sa.Column("journal_pending_outcome", sa.String(32)),
            sa.Column("journal_payload", JSONType),
            sa.Column("journal_senders", JSONType),
            sa.Column("journal_profiles", JSONType),
            sa.Column("journal_owner_token", sa.String(64)),
            sa.Column("journal_forget_version", sa.Integer()),
            sa.Column("journal_at", sa.DateTime(timezone=True)),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            ),
        )
        op.create_index("ix_job_recovery_chat_id", "job_recovery", ["chat_id"])
    bind = op.get_bind()
    existing = bind.execute(sa.text("SELECT 1 FROM job_recovery LIMIT 1")).first()
    if created or existing is None:
        from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery

        backfill_job_recovery(bind)


def downgrade() -> None:
    if _table_exists():
        op.drop_table("job_recovery")
