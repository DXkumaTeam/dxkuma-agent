"""记录副作用来源回合、正常清账标记与待账迁移验证状态

Revision ID: 0050
Revises: 0049
Create Date: 2026-12-26
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

revision: str = "0050"
down_revision: str | None = "0049"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_META = sa.Table(
    "pending_cost_meta",
    sa.MetaData(),
    sa.Column("key", sa.String(64), primary_key=True),
    sa.Column("value", sa.Text(), nullable=False),
    sa.Column(
        "updated_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
)
_VERIFIED = sa.Table(
    "pending_cost_verified",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
)


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    inspector = sa.inspect(bind)
    if table not in inspector.get_table_names():
        return False
    return column in {item["name"] for item in inspector.get_columns(table)}


def upgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    prior_legacy = "pending_cost_legacy" in tables
    if "intent" in tables and not _has_column(bind, "intent", "origin_round_id"):
        op.add_column("intent", sa.Column("origin_round_id", sa.String(32)))
    if "callback" in tables and not _has_column(bind, "callback", "origin_round_id"):
        op.add_column("callback", sa.Column("origin_round_id", sa.String(32)))
    if "delegate_task" in tables and not _has_column(
        bind, "delegate_task", "cost_settled_at"
    ):
        op.add_column(
            "delegate_task",
            sa.Column("cost_settled_at", sa.DateTime(timezone=True)),
        )
    _META.create(bind=bind, checkfirst=True)
    _VERIFIED.create(bind=bind, checkfirst=True)
    if prior_legacy:
        exists = bind.execute(
            sa.text("SELECT 1 FROM pending_cost_meta WHERE key = 'legacy_provenance'")
        ).first()
        if exists is None:
            # 0049 之前的存量库没有来源记录：有 legacy 台账即旧 0047 链，
            # 新 0047 迁移会在建表时把来源固化为 clean。
            bind.execute(
                sa.text(
                    "INSERT INTO pending_cost_meta (key, value, updated_at) "
                    "VALUES ('legacy_provenance', 'old_0047', :now)"
                ),
                {"now": datetime.now(UTC)},
            )


def _keep_provenance_meta() -> bool:
    """降到 0048/0049 时保留来源表，避免干净台账回环被误判为旧 0047。"""
    env_ctx = getattr(op.get_context(), "environment_context", None)
    if env_ctx is None:
        return False
    try:
        target = env_ctx.get_revision_argument()
    except Exception:
        return False
    if isinstance(target, (tuple, list)):
        if not target:
            return False
        target = target[0]
    if target is None:
        return False
    text = str(target)
    return text.isdigit() and int(text) >= 48


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    if "pending_cost_verified" in tables:
        _VERIFIED.drop(bind=bind, checkfirst=True)
    if "pending_cost_meta" in tables and not _keep_provenance_meta():
        _META.drop(bind=bind, checkfirst=True)
    if _has_column(bind, "delegate_task", "cost_settled_at"):
        op.drop_column("delegate_task", "cost_settled_at")
    if _has_column(bind, "callback", "origin_round_id"):
        op.drop_column("callback", "origin_round_id")
    if _has_column(bind, "intent", "origin_round_id"):
        op.drop_column("intent", "origin_round_id")
