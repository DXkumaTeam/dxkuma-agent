"""清理旧冲突台账并登记旧 0046 合成事件身份

Revision ID: 0047
Revises: 0046
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from alembic import op

from dxkuma_agent.storage.pending_cost_migration import (
    drop_repair_tables,
    ensure_repair_tables,
    repair_pending_cost,
)

revision: str = "0047"
down_revision: str | None = "0046"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    ensure_repair_tables(bind)
    repair_pending_cost(bind, datetime.now(UTC))


def downgrade() -> None:
    drop_repair_tables(op.get_bind())
