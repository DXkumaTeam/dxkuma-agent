"""待记账成本独立台账，并与遗忘删除解耦

Revision ID: 0045
Revises: 0044
Create Date: 2026-12-22
"""

from __future__ import annotations

import hashlib
import re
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

_PENDING_COST_EVENT = sa.Table(
    "pending_cost_event",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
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
_EXPECTED_EVENT_COLUMNS = (
    "task_id",
    "charge_key",
    "event_key",
    "chat_id",
    "tokens",
    "cache_read",
    "cache_creation",
    "incurred_at",
    "created_at",
    "updated_at",
)
_CURRENT_TIME_PATTERN = re.compile(
    r"(?:"
    r"current_timestamp(?:\(\d+\))?"
    r"|localtimestamp(?:\(\d+\))?"
    r"|now\(\)"
    r"|transaction_timestamp\(\)"
    r"|statement_timestamp\(\)"
    r"|clock_timestamp\(\)"
    r"|datetime\('now'\)"
    r")",
    re.IGNORECASE,
)


def _is_current_time_default(value: Any) -> bool:
    if value is None:
        return False
    text = str(value).strip()
    if not text:
        return False
    while text.startswith("(") and text.endswith(")"):
        depth = 0
        encloses_all = True
        for index, char in enumerate(text):
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            if depth == 0 and index != len(text) - 1:
                encloses_all = False
                break
        if not encloses_all:
            break
        text = text[1:-1].strip()
    text = text.split("::", 1)[0].strip()
    normalized = " ".join(text.split())
    return bool(_CURRENT_TIME_PATTERN.fullmatch(normalized))


def _plain_chat_index(index: Any) -> bool:
    if list(index.get("column_names") or []) != ["chat_id"]:
        return False
    if bool(index.get("unique")):
        return False
    if index.get("expressions"):
        return False
    for key, value in (index.get("dialect_options") or {}).items():
        if key.endswith("_include"):
            if value:
                return False
        elif value not in (None, [], (), {}, ""):
            return False
    return True


def _event_key(
    charge_key: str, tokens: int, cache_read: int, cache_creation: int
) -> str:
    if charge_key == "base":
        return "base"
    payload = f"{max(0, tokens)}:{max(0, cache_read)}:{max(0, cache_creation)}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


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
    optional = {"history_state"}
    extra = sorted(set(columns) - set(_EXPECTED_PENDING_COLUMNS) - optional)
    if extra:
        raise RuntimeError("pending_cost 表结构不兼容：多出列 " + ", ".join(extra))
    if "history_state" in columns:
        info = columns["history_state"]
        if not bool(info.get("nullable")):
            raise RuntimeError("pending_cost.history_state 必须可空")
        if info.get("default") is not None:
            raise RuntimeError("pending_cost.history_state 默认值不兼容")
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
        if expected == "present" and not _is_current_time_default(value):
            raise RuntimeError(
                f"pending_cost.{name} 默认值不兼容：期望当前时间表达式，实际 {value!r}"
            )
    pk = inspector.get_pk_constraint("pending_cost")
    pk_columns = list(pk.get("constrained_columns") or [])
    if len(pk_columns) != 2 or set(pk_columns) != {"task_id", "charge_key"}:
        raise RuntimeError(
            f"pending_cost 主键不兼容：期望 (task_id, charge_key)，实际 {pk_columns!r}"
        )
    indexes = inspector.get_indexes("pending_cost")
    chat_indexes = [
        index for index in indexes if "chat_id" in list(index.get("column_names") or [])
    ]
    if any(bool(index.get("unique")) for index in chat_indexes):
        raise RuntimeError("pending_cost.chat_id 索引不能唯一")
    constraints = inspector.get_unique_constraints("pending_cost") or []
    if any(
        "chat_id" in list(constraint.get("column_names") or [])
        for constraint in constraints
    ):
        raise RuntimeError("pending_cost.chat_id 不能有唯一约束")
    if constraints or len(indexes) != 1 or not _plain_chat_index(indexes[0]):
        raise RuntimeError("pending_cost 索引形状不兼容")


def _validate_pending_cost_event_shape() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = {col["name"]: col for col in inspector.get_columns("pending_cost_event")}
    missing = [name for name in _EXPECTED_EVENT_COLUMNS if name not in columns]
    if missing:
        raise RuntimeError(
            "pending_cost_event 表结构不兼容：缺少列 " + ", ".join(missing)
        )
    extra = sorted(set(columns) - set(_EXPECTED_EVENT_COLUMNS))
    if extra:
        raise RuntimeError(
            "pending_cost_event 表结构不兼容：多出列 " + ", ".join(extra)
        )
    expected_types = {
        col.name: _type_name(col.type, bind.dialect)
        for col in _PENDING_COST_EVENT.columns
    }
    for name in _EXPECTED_EVENT_COLUMNS:
        actual_type = _type_name(columns[name].get("type"), bind.dialect)
        if actual_type != expected_types[name]:
            raise RuntimeError(
                f"pending_cost_event.{name} 类型不兼容：期望 {expected_types[name]}，"
                f"实际 {actual_type}"
            )
    nullable = {
        "task_id": False,
        "charge_key": False,
        "event_key": False,
        "chat_id": False,
        "tokens": False,
        "cache_read": False,
        "cache_creation": False,
        "incurred_at": True,
        "created_at": False,
        "updated_at": False,
    }
    for name, expected_nullable in nullable.items():
        if bool(columns[name].get("nullable")) != expected_nullable:
            raise RuntimeError(
                f"pending_cost_event.{name} 可空性不兼容："
                f"期望 nullable={expected_nullable}，"
                f"实际 {columns[name].get('nullable')}"
            )
    for name in _EXPECTED_EVENT_COLUMNS:
        value = columns[name].get("default")
        if name in {"task_id", "charge_key", "event_key", "chat_id", "incurred_at"}:
            if value is not None:
                raise RuntimeError(
                    f"pending_cost_event.{name} 默认值不兼容："
                    f"期望无默认值，实际 {value!r}"
                )
        elif name in {"tokens", "cache_read", "cache_creation"}:
            normalized = (
                str(value).strip().strip("'\"").split("::", 1)[0].strip("'\"")
                if value is not None
                else ""
            )
            if normalized != "0":
                raise RuntimeError(
                    f"pending_cost_event.{name} 默认值不兼容：期望 0，实际 {value!r}"
                )
        elif not _is_current_time_default(value):
            raise RuntimeError(
                f"pending_cost_event.{name} 默认值不兼容："
                f"期望当前时间表达式，实际 {value!r}"
            )
    pk = inspector.get_pk_constraint("pending_cost_event")
    pk_columns = list(pk.get("constrained_columns") or [])
    if len(pk_columns) != 3 or set(pk_columns) != {
        "task_id",
        "charge_key",
        "event_key",
    }:
        raise RuntimeError(
            "pending_cost_event 主键不兼容："
            f"期望 (task_id, charge_key, event_key)，实际 {pk_columns!r}"
        )
    indexes = inspector.get_indexes("pending_cost_event") or []
    constraints = inspector.get_unique_constraints("pending_cost_event") or []
    if indexes or constraints:
        raise RuntimeError("pending_cost_event 索引/唯一约束形状不兼容")


def _row_time(value: object, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return fallback


def _comparable_time(value: object, fallback: datetime) -> datetime:
    parsed = _row_time(value, fallback)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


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
            break
        batch_ids = [str(row[0]) for row in rows]
        existing: dict[str, list[dict[str, Any]]] = {}
        # 分块查询已有台账，避免一次性把全部键载入内存。
        for start_index in range(0, len(batch_ids), 500):
            chunk = batch_ids[start_index : start_index + 500]
            placeholders = ", ".join(f":id_{index}" for index in range(len(chunk)))
            params = {f"id_{index}": value for index, value in enumerate(chunk)}
            params["charge_key"] = "base"
            found = bind.execute(
                sa.text(
                    "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
                    "cache_creation, incurred_at "
                    "FROM pending_cost "
                    f"WHERE task_id IN ({placeholders})"
                ),
                params,
            ).all()
            for found_row in found:
                existing.setdefault(str(found_row[0]), []).append(
                    {
                        "charge_key": str(found_row[1]),
                        "chat_id": str(found_row[2]),
                        "tokens": max(0, int(found_row[3] or 0)),
                        "cache_read": max(0, int(found_row[4] or 0)),
                        "cache_creation": max(0, int(found_row[5] or 0)),
                        "incurred_at": found_row[6],
                    }
                )
        pending: list[dict[str, Any]] = []
        for row in rows:
            task_id = str(row[0])
            total = (
                max(0, int(row[2] or 0)),
                max(0, int(row[3] or 0)),
                max(0, int(row[4] or 0)),
            )
            delegate_chat = str(row[1])
            delegate_incurred = _comparable_time(row[5], now)
            entries = existing.get(task_id, [])
            base = next(
                (item for item in entries if item["charge_key"] == "base"), None
            )
            others = [item for item in entries if item["charge_key"] != "base"]
            other = tuple(
                sum(int(item[column]) for item in others)
                for column in ("tokens", "cache_read", "cache_creation")
            )
            expected_base = tuple(
                max(0, total[index] - other[index]) for index in range(3)
            )
            for item in entries:
                if item["chat_id"] != delegate_chat:
                    raise RuntimeError(
                        f"pending_cost 已有台账与 delegate_task 不一致：{task_id} "
                        f"chat_id 期望 {delegate_chat}，实际 {item['chat_id']}"
                    )
            if (
                tuple(expected_base[index] + other[index] for index in range(3))
                != total
            ):
                raise RuntimeError(
                    f"pending_cost 已有台账与 delegate_task 合计不一致：{task_id} "
                    f"期望 {total}，台账合计 {expected_base} + {other}"
                )
            if base is not None:
                actual = (
                    int(base["tokens"]),
                    int(base["cache_read"]),
                    int(base["cache_creation"]),
                )
                if actual != expected_base:
                    raise RuntimeError(
                        f"pending_cost 已有台账与 delegate_task 不一致：{task_id} "
                        f"期望 {expected_base}，实际 {actual}"
                    )
                if base["incurred_at"] is None:
                    raise RuntimeError(
                        f"pending_cost 已有台账与 delegate_task 不一致：{task_id} "
                        "incurred_at 缺失"
                    )
                if _comparable_time(base["incurred_at"], now) != delegate_incurred:
                    raise RuntimeError(
                        f"pending_cost 已有台账与 delegate_task 不一致：{task_id} "
                        "incurred_at 不一致"
                    )
                continue
            pending.append(
                {
                    "task_id": task_id,
                    "charge_key": "base",
                    "chat_id": delegate_chat,
                    "tokens": expected_base[0],
                    "cache_read": expected_base[1],
                    "cache_creation": expected_base[2],
                    "incurred_at": _row_time(row[5], now),
                    "created_at": now,
                    "updated_at": now,
                }
            )
        if pending:
            bind.execute(_PENDING_COST.insert(), pending)
        last_id = batch_ids[-1]
    _backfill_events(bind, now)


def _backfill_events(bind: Any, now: datetime) -> None:
    """补齐并校正台账明细：事件总和/会话必须完整解释聚合行。"""
    last_task: str | None = None
    last_key: str | None = None
    while True:
        order_filter = ""
        params: dict[str, Any] = {"limit": _BATCH_SIZE}
        if last_task is not None and last_key is not None:
            order_filter = (
                "AND (task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_key)) "
            )
            params["last_task"] = last_task
            params["last_key"] = last_key
        rows = (
            bind.execute(
                sa.text(
                    "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
                    "cache_creation, incurred_at, created_at "
                    "FROM pending_cost "
                    f"WHERE 1 = 1 {order_filter}"
                    "ORDER BY task_id, charge_key LIMIT :limit"
                ),
                params,
            )
            .mappings()
            .all()
        )
        if not rows:
            return
        task_ids = list({str(row["task_id"]) for row in rows})
        existing: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for start_index in range(0, len(task_ids), 500):
            chunk = task_ids[start_index : start_index + 500]
            placeholders = ", ".join(f":task_{index}" for index in range(len(chunk)))
            chunk_params = {f"task_{index}": value for index, value in enumerate(chunk)}
            found = (
                bind.execute(
                    sa.text(
                        "SELECT task_id, charge_key, event_key, chat_id, tokens, "
                        "cache_read, cache_creation FROM pending_cost_event "
                        f"WHERE task_id IN ({placeholders})"
                    ),
                    chunk_params,
                )
                .mappings()
                .all()
            )
            for item in found:
                existing.setdefault(
                    (str(item["task_id"]), str(item["charge_key"])), []
                ).append(dict(item))
        inserts: list[dict[str, Any]] = []
        updates: list[tuple[str, str, str]] = []
        row_updates: list[dict[str, Any]] = []
        deletes: list[tuple[str, str]] = []
        for row in rows:
            task_id = str(row["task_id"])
            charge_key = str(row["charge_key"])
            chat_id = str(row["chat_id"])
            expected = (
                max(0, int(row["tokens"] or 0)),
                max(0, int(row["cache_read"] or 0)),
                max(0, int(row["cache_creation"] or 0)),
            )
            created_at = _row_time(row["created_at"], now)
            event_rows = existing.get((task_id, charge_key), [])
            if event_rows:
                totals = (
                    sum(max(0, int(ev["tokens"] or 0)) for ev in event_rows),
                    sum(max(0, int(ev["cache_read"] or 0)) for ev in event_rows),
                    sum(max(0, int(ev["cache_creation"] or 0)) for ev in event_rows),
                )
                if totals == expected:
                    if any(str(ev["chat_id"]) != chat_id for ev in event_rows):
                        updates.append((task_id, charge_key, chat_id))
                    continue
                canonical_key = _event_key(
                    charge_key, expected[0], expected[1], expected[2]
                )
                canonical_row = next(
                    (ev for ev in event_rows if str(ev["event_key"]) == canonical_key),
                    None,
                )
                if canonical_row is not None:
                    others = [ev for ev in event_rows if ev is not canonical_row]
                    other_totals = (
                        sum(max(0, int(ev["tokens"] or 0)) for ev in others),
                        sum(max(0, int(ev["cache_read"] or 0)) for ev in others),
                        sum(max(0, int(ev["cache_creation"] or 0)) for ev in others),
                    )
                    if all(
                        expected[index] >= other_totals[index] for index in range(3)
                    ):
                        target = tuple(
                            expected[index] - other_totals[index] for index in range(3)
                        )
                        current = (
                            max(0, int(canonical_row["tokens"] or 0)),
                            max(0, int(canonical_row["cache_read"] or 0)),
                            max(0, int(canonical_row["cache_creation"] or 0)),
                        )
                        if current != target:
                            row_updates.append(
                                {
                                    "task_id": task_id,
                                    "charge_key": charge_key,
                                    "event_key": canonical_key,
                                    "tokens": target[0],
                                    "cache_read": target[1],
                                    "cache_creation": target[2],
                                }
                            )
                        if any(str(ev["chat_id"]) != chat_id for ev in event_rows):
                            updates.append((task_id, charge_key, chat_id))
                        continue
                if all(totals[index] <= expected[index] for index in range(3)):
                    if any(str(ev["chat_id"]) != chat_id for ev in event_rows):
                        updates.append((task_id, charge_key, chat_id))
                    residual = tuple(
                        expected[index] - totals[index] for index in range(3)
                    )
                    existing_keys = {str(ev["event_key"]) for ev in event_rows}
                    residual_key = (
                        "base"
                        if charge_key == "base"
                        else _event_key(
                            charge_key, residual[0], residual[1], residual[2]
                        )
                    )
                    if residual_key in existing_keys:
                        residual_key = canonical_key
                    inserts.append(
                        {
                            "task_id": task_id,
                            "charge_key": charge_key,
                            "event_key": residual_key,
                            "chat_id": chat_id,
                            "tokens": residual[0],
                            "cache_read": residual[1],
                            "cache_creation": residual[2],
                            "incurred_at": _row_time(row["incurred_at"], created_at),
                            "created_at": created_at,
                            "updated_at": now,
                        }
                    )
                    continue
                deletes.append((task_id, charge_key))
            inserts.append(
                {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "event_key": _event_key(
                        charge_key, expected[0], expected[1], expected[2]
                    ),
                    "chat_id": chat_id,
                    "tokens": expected[0],
                    "cache_read": expected[1],
                    "cache_creation": expected[2],
                    "incurred_at": _row_time(row["incurred_at"], created_at),
                    "created_at": created_at,
                    "updated_at": now,
                }
            )
        for task_id, charge_key in deletes:
            bind.execute(
                _PENDING_COST_EVENT.delete()
                .where(_PENDING_COST_EVENT.c.task_id == task_id)
                .where(_PENDING_COST_EVENT.c.charge_key == charge_key)
            )
        for task_id, charge_key, chat_id in updates:
            bind.execute(
                _PENDING_COST_EVENT.update()
                .where(_PENDING_COST_EVENT.c.task_id == task_id)
                .where(_PENDING_COST_EVENT.c.charge_key == charge_key)
                .values(chat_id=chat_id)
            )
        for row_update in row_updates:
            bind.execute(
                _PENDING_COST_EVENT.update()
                .where(_PENDING_COST_EVENT.c.task_id == row_update["task_id"])
                .where(_PENDING_COST_EVENT.c.charge_key == row_update["charge_key"])
                .where(_PENDING_COST_EVENT.c.event_key == row_update["event_key"])
                .values(
                    tokens=row_update["tokens"],
                    cache_read=row_update["cache_read"],
                    cache_creation=row_update["cache_creation"],
                    updated_at=now,
                )
            )
        if inserts:
            bind.execute(_PENDING_COST_EVENT.insert(), inserts)
        last_task = str(rows[-1]["task_id"])
        last_key = str(rows[-1]["charge_key"])


def upgrade() -> None:
    _validate_delegate_columns()
    if _has_table("pending_cost"):
        _validate_pending_cost_shape()
    else:
        _PENDING_COST.create(bind=op.get_bind(), checkfirst=True)
    if _has_table("pending_cost_event"):
        _validate_pending_cost_event_shape()
    else:
        _PENDING_COST_EVENT.create(bind=op.get_bind(), checkfirst=True)
    _backfill()


def downgrade() -> None:
    if _has_table("pending_cost_event"):
        op.drop_table("pending_cost_event")
    if _has_table("pending_cost"):
        op.drop_table("pending_cost")
