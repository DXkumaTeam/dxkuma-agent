"""0047 后续：旧版 0047 已有库的守恒修复入口与 ingest 注记独立列

Revision ID: 0048
Revises: 0047
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

from dxkuma_agent.storage.pending_cost_migration import (
    ensure_repair_tables,
    repair_pending_cost,
)

revision: str = "0048"
down_revision: str | None = "0047"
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
    if "ingest_job" in inspector.get_table_names() and not _has_column(
        bind, "ingest_job", "noted"
    ):
        op.add_column(
            "ingest_job",
            sa.Column(
                "noted",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
        )
    ensure_repair_tables(bind)
    # 已执行旧版 0047 的库不会重跑 0047；这里再跑一次同一守恒规划，
    # 对仍可从当前状态推导的台账做幂等修复（已删除且无证据的残量另行报告）。
    repair_pending_cost(bind, datetime.now(UTC))


def downgrade() -> None:
    bind = op.get_bind()
    if _has_column(bind, "ingest_job", "noted"):
        op.drop_column("ingest_job", "noted")
