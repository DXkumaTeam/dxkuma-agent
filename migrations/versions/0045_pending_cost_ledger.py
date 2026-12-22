"""待记账成本独立台账，并与遗忘删除解耦

Revision ID: 0045
Revises: 0044
Create Date: 2026-12-22
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0045"
down_revision: str | None = "0044"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_BATCH_SIZE = 1000

_DELEGATE_COST_COLUMNS = (
    "cost_tokens",
    "cost_cache_read",
    "cost_cache_creation",
    "forget_version",
)

# 迁移内自包含的目标表定义，避免后续模型演化改变历史迁移行为。
_PENDING_COST = sa.Table(
    "pending_cost",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False, index=True),
    sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("incurred_at", sa.DateTime(timezone=True)),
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

_EXPECTED_PENDING_COLUMNS = (
    "task_id",
    "charge_key",
    "chat_id",
    "tokens",
    "cache_read",
    "cache_creation",
    "incurred_at",
    "created_at",
    "updated_at",
)


def _has_table(name: str) -> bool:
    return name in sa.inspect(op.get_bind()).get_table_names()


def _type_name(column_type: Any, dialect: Any) -> str:
    try:
        return str(column_type.compile(dialect=dialect)).upper()
    except Exception:
        return str(column_type).upper()


def _validate_delegate_columns() -> None:
    if not _has_table("delegate_task"):
        raise RuntimeError("delegate_task 表缺失")
    bind = op.get_bind()
    cols = {col["name"]: col for col in sa.inspect(bind).get_columns("delegate_task")}
    for name in _DELEGATE_COST_COLUMNS:
        col = cols.get(name)
        if col is None:
            raise RuntimeError(f"delegate_task.{name} 缺失")
        actual = col.get("type")
        actual_name = _type_name(actual, bind.dialect)
        if actual_name != "INTEGER":
            raise RuntimeError(
                f"delegate_task.{name} 类型不兼容：期望 Integer，实际 {actual!r}"
            )
        if not bool(col.get("nullable")):
            raise RuntimeError(f"delegate_task.{name} 必须可空")
        if col.get("default") is not None:
            raise RuntimeError(
                f"delegate_task.{name} 默认值不兼容："
                f"期望无默认值，实际 {col.get('default')!r}"
            )


def _validate_pending_cost_shape() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = {col["name"]: col for col in inspector.get_columns("pending_cost")}
    missing = [name for name in _EXPECTED_PENDING_COLUMNS if name not in columns]
    if missing:
        raise RuntimeError("pending_cost 表结构不兼容：缺少列 " + ", ".join(missing))
    extra = sorted(set(columns) - set(_EXPECTED_PENDING_COLUMNS))
    if extra:
        raise RuntimeError("pending_cost 表结构不兼容：多出列 " + ", ".join(extra))
    expected_types = {
        col.name: _type_name(col.type, bind.dialect) for col in _PENDING_COST.columns
    }
    for name in _EXPECTED_PENDING_COLUMNS:
        info = columns[name]
        actual_type = _type_name(info.get("type"), bind.dialect)
        if actual_type != expected_types[name]:
            raise RuntimeError(
                f"pending_cost.{name} 类型不兼容：期望 {expected_types[name]}，"
                f"实际 {actual_type}"
            )
    nullable = {
        "task_id": False,
        "charge_key": False,
        "chat_id": False,
        "tokens": False,
        "cache_read": False,
        "cache_creation": False,
        "incurred_at": True,
        "created_at": False,
        "updated_at": False,
    }
    for name, expected_nullable in nullable.items():
        info = columns[name]
        if bool(info.get("nullable")) != expected_nullable:
            raise RuntimeError(
                f"pending_cost.{name} 可空性不兼容：期望 nullable={expected_nullable}，"
                f"实际 {info.get('nullable')}"
            )
    defaults = {
        "task_id": None,
        "charge_key": None,
        "chat_id": None,
        "tokens": "zero",
        "cache_read": "zero",
        "cache_creation": "zero",
        "incurred_at": None,
        "created_at": "present",
        "updated_at": "present",
    }
    for name, expected in defaults.items():
        value = columns[name].get("default")
        if expected is None and value is not None:
            raise RuntimeError(
                f"pending_cost.{name} 默认值不兼容：期望无默认值，实际 {value!r}"
            )
        if expected == "zero":
            normalized = (
                str(value).strip().strip("'\"").upper() if value is not None else ""
            )
            normalized = normalized.split("::", 1)[0].strip("'\"")
            if normalized != "0":
                raise RuntimeError(
                    f"pending_cost.{name} 默认值不兼容：期望 0，实际 {value!r}"
                )
        if expected == "present" and value is None:
            raise RuntimeError(f"pending_cost.{name} 缺少默认值")
    pk = inspector.get_pk_constraint("pending_cost")
    pk_columns = list(pk.get("constrained_columns") or [])
    if len(pk_columns) != 2 or set(pk_columns) != {"task_id", "charge_key"}:
        raise RuntimeError(
            f"pending_cost 主键不兼容：期望 (task_id, charge_key)，实际 {pk_columns!r}"
        )
    indexes = inspector.get_indexes("pending_cost")
    if not any(
        list(index.get("column_names") or []) == ["chat_id"] for index in indexes
    ):
        raise RuntimeError("pending_cost 缺少 chat_id 索引")


def _row_time(value: object, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return fallback


def _backfill() -> None:
    bind = op.get_bind()
    now = datetime.now(UTC)
    last_id: str | None = None
    while True:
        if last_id is None:
            rows = bind.execute(
                sa.text(
                    "SELECT id, chat_id, cost_tokens, cost_cache_read, "
                    "cost_cache_creation, updated_at FROM delegate_task "
                    "WHERE cost_tokens IS NOT NULL "
                    "OR cost_cache_read IS NOT NULL "
                    "OR cost_cache_creation IS NOT NULL "
                    "ORDER BY id LIMIT :limit"
                ),
                {"limit": _BATCH_SIZE},
            ).all()
        else:
            rows = bind.execute(
                sa.text(
                    "SELECT id, chat_id, cost_tokens, cost_cache_read, "
                    "cost_cache_creation, updated_at FROM delegate_task "
                    "WHERE id > :last_id AND (cost_tokens IS NOT NULL "
                    "OR cost_cache_read IS NOT NULL "
                    "OR cost_cache_creation IS NOT NULL) "
                    "ORDER BY id LIMIT :limit"
                ),
                {"last_id": last_id, "limit": _BATCH_SIZE},
            ).all()
        if not rows:
            return
        batch_ids = [str(row[0]) for row in rows]
        existing: dict[str, tuple[int, int, int]] = {}
        # 分块查询已有台账，避免一次性把全部键载入内存。
        for start in range(0, len(batch_ids), 500):
            chunk = batch_ids[start : start + 500]
            placeholders = ", ".join(f":id_{index}" for index in range(len(chunk)))
            params = {f"id_{index}": value for index, value in enumerate(chunk)}
            params["charge_key"] = "base"
            found = bind.execute(
                sa.text(
                    "SELECT task_id, tokens, cache_read, cache_creation "
                    "FROM pending_cost WHERE charge_key = :charge_key "
                    f"AND task_id IN ({placeholders})"
                ),
                params,
            ).all()
            for found_row in found:
                existing[str(found_row[0])] = (
                    max(0, int(found_row[1] or 0)),
                    max(0, int(found_row[2] or 0)),
                    max(0, int(found_row[3] or 0)),
                )
        pending: list[dict[str, Any]] = []
        for row in rows:
            task_id = str(row[0])
            values = (
                max(0, int(row[2] or 0)),
                max(0, int(row[3] or 0)),
                max(0, int(row[4] or 0)),
            )
            if task_id in existing:
                if existing[task_id] != values:
                    raise RuntimeError(
                        f"pending_cost 已有台账与 delegate_task 不一致：{task_id} "
                        f"期望 {values}，实际 {existing[task_id]}"
                    )
                continue
            pending.append(
                {
                    "task_id": task_id,
                    "charge_key": "base",
                    "chat_id": str(row[1]),
                    "tokens": values[0],
                    "cache_read": values[1],
                    "cache_creation": values[2],
                    "incurred_at": _row_time(row[5], now),
                    "created_at": now,
                    "updated_at": now,
                }
            )
        if pending:
            bind.execute(_PENDING_COST.insert(), pending)
        last_id = batch_ids[-1]


def upgrade() -> None:
    _validate_delegate_columns()
    if _has_table("pending_cost"):
        _validate_pending_cost_shape()
    else:
        _PENDING_COST.create(bind=op.get_bind(), checkfirst=True)
    _backfill()


def downgrade() -> None:
    if _has_table("pending_cost"):
        op.drop_table("pending_cost")
