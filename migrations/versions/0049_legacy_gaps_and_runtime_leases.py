"""暴露历史台账缺口、补齐回合租约与 ingest 重试列

Revision ID: 0049
Revises: 0048
Create Date: 2026-12-26
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

from dxkuma_agent.storage.pending_cost_migration import (
    ensure_repair_tables,
    record_legacy_gaps,
    repair_pending_cost,
)

revision: str = "0049"
down_revision: str | None = "0048"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    inspector = sa.inspect(bind)
    if table not in inspector.get_table_names():
        return False
    return column in {item["name"] for item in inspector.get_columns(table)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())
    if "round" in tables:
        if not _has_column(bind, "round", "owner_id"):
            op.add_column("round", sa.Column("owner_id", sa.String(64)))
        if not _has_column(bind, "round", "lease_until"):
            op.add_column("round", sa.Column("lease_until", sa.DateTime(timezone=True)))
    if "ingest_job" in tables:
        if not _has_column(bind, "ingest_job", "noted"):
            op.add_column(
                "ingest_job",
                sa.Column(
                    "noted",
                    sa.Boolean(),
                    nullable=False,
                    server_default=sa.false(),
                ),
            )
        if not _has_column(bind, "ingest_job", "next_attempt_at"):
            op.add_column(
                "ingest_job",
                sa.Column("next_attempt_at", sa.DateTime(timezone=True)),
            )
        # 旧 take_note 把状态写成 noted；转回可重试 pending 并保留“已展示”事实。
        bind.execute(
            sa.text(
                "UPDATE ingest_job SET state = 'pending', noted = true, "
                "next_attempt_at = NULL WHERE state = 'noted'"
            )
        )
    ensure_repair_tables(bind)
    now = datetime.now(UTC)
    repair_pending_cost(bind, now)
    record_legacy_gaps(bind, now)


def downgrade() -> None:
    bind = op.get_bind()
    if _has_column(bind, "round", "lease_until"):
        op.drop_column("round", "lease_until")
    if _has_column(bind, "round", "owner_id"):
        op.drop_column("round", "owner_id")
    if _has_column(bind, "ingest_job", "next_attempt_at"):
        op.drop_column("ingest_job", "next_attempt_at")
    if "pending_cost_conflict" in sa.inspect(bind).get_table_names():
        bind.execute(
            sa.text(
                "DELETE FROM pending_cost_conflict "
                "WHERE kind = 'legacy_balance_unverifiable'"
            )
        )
