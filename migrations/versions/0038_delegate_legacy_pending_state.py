"""历史待回投委托标注未知终态

Revision ID: 0038
Revises: 0037
Create Date: 2026-12-21
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0038"
down_revision: str | None = "0037"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "UPDATE delegate_task SET pending_state = 'uncertain' "
        "WHERE state = 'callback_pending' AND pending_state IS NULL"
    )


def downgrade() -> None:
    op.execute(
        "UPDATE delegate_task SET pending_state = NULL "
        "WHERE state = 'callback_pending' AND pending_state = 'uncertain'"
    )
