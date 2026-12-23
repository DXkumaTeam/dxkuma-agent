"""异步引擎与会话工厂。"""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
import json
import os
import re
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import event, inspect, select, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
from dxkuma_agent.storage.tables import metadata, pending_cost_clause


def json_strict(obj: Any) -> str:
    """JSON 列统一序列化：禁止 NaN/Infinity，避免 PG JSONB 拒收时才炸。"""
    return json.dumps(obj, ensure_ascii=False, allow_nan=False)


_forget_listeners: dict[str, dict[object, Callable[[str], None]]] = {}
_job_listeners: dict[str, dict[object, Callable[[str], None]]] = {}


def _listener_key(dsn: str, instance_id: int) -> str:
    try:
        url = make_url(dsn)
    except Exception:
        return f"dsn:{dsn}"
    if url.get_backend_name() == "sqlite":
        database = url.database
        if database and database != ":memory:":
            path = os.path.normcase(os.path.abspath(str(Path(database))))
            return f"sqlite-file:{path}"
        return f"sqlite-memory:{instance_id}"
    return f"{url.get_backend_name()}:{url.render_as_string(hide_password=False)}"


def _add_listener(
    registry: dict[str, dict[object, Callable[[str], None]]],
    key: str,
    listener: Callable[[str], None],
) -> Callable[[], None]:
    token = object()
    registry.setdefault(key, {})[token] = listener

    def remove() -> None:
        bucket = registry.get(key)
        if bucket is None:
            return
        bucket.pop(token, None)
        if not bucket:
            registry.pop(key, None)

    return remove


def _notify_listeners(
    registry: dict[str, dict[object, Callable[[str], None]]], key: str, value: str
) -> None:
    for listener in list(registry.get(key, {}).values()):
        listener(value)


def _is_sqlite_memory(dsn: str) -> bool:
    try:
        url = make_url(dsn)
    except Exception:
        return False
    if url.get_backend_name() != "sqlite":
        return False
    database = url.database
    if database in (None, "", ":memory:"):
        return True
    name = database.lstrip("/")
    if name == ":memory:":
        return True
    if name.startswith("file:"):
        if name in ("file::memory:", "file:memory:"):
            return True
        mode = url.query.get("mode")
        return mode == "memory" or (isinstance(mode, tuple) and "memory" in mode)
    return False


def _sqlite_pragmas(dbapi_conn: Any, _record: Any) -> None:
    cursor = dbapi_conn.cursor()
    try:
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.execute("PRAGMA foreign_keys=ON")
    finally:
        cursor.close()


def _default_sql(col: Any) -> str | None:
    if col.server_default is not None:
        arg = getattr(col.server_default, "arg", col.server_default)
        if isinstance(arg, bool):
            return "1" if arg else "0"
        if isinstance(arg, str):
            return arg
        value = getattr(arg, "value", None)
        if isinstance(value, bool):
            return "1" if value else "0"
        return str(arg)
    default = col.default
    if default is not None and getattr(default, "is_scalar", False):
        arg = default.arg
        if isinstance(arg, bool):
            return "1" if arg else "0"
        if isinstance(arg, int | float):
            return str(arg)
        if isinstance(arg, str):
            return "'" + arg.replace("'", "''") + "'"
    if not col.nullable:
        if col.type.python_type in (int, float, bool):
            return "0"
        return "''"
    return None


def _resolve_sqlite_delegate_duplicates(conn: Connection) -> None:
    rows = conn.execute(
        text(
            "SELECT id, chat_id FROM delegate_task WHERE state = 'running' "
            "ORDER BY chat_id, created_at DESC, id DESC"
        )
    ).all()
    seen: set[str] = set()
    for task_id, chat_id in rows:
        if chat_id in seen:
            conn.execute(
                text(
                    "UPDATE delegate_task SET state = 'interrupted', result = NULL, "
                    "updated_at = CURRENT_TIMESTAMP WHERE id = :id"
                ),
                {"id": task_id},
            )
        else:
            seen.add(chat_id)


def _resolve_sqlite_scheduled_duplicates(conn: Connection) -> None:
    rows = conn.execute(
        text(
            "SELECT id, chat_id, kind FROM scheduled_job "
            "WHERE state IN ('pending', 'claimed') "
            "ORDER BY chat_id, kind, created_at DESC, id DESC"
        )
    ).all()
    seen: set[tuple[str, str]] = set()
    for job_id, chat_id, kind in rows:
        key = (kind, chat_id)
        if key in seen:
            conn.execute(
                text(
                    "UPDATE scheduled_job SET state = 'cancelled', "
                    "claim_token = NULL, claimed_at = NULL, "
                    "updated_at = CURRENT_TIMESTAMP WHERE id = :id"
                ),
                {"id": job_id},
            )
        else:
            seen.add(key)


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
    return bool(_CURRENT_TIME_PATTERN.fullmatch(" ".join(text.split())))


def _plain_chat_index(index: Mapping[str, Any]) -> bool:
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


def _pending_event_key(
    charge_key: str, tokens: int, cache_read: int, cache_creation: int
) -> str:
    if charge_key == "base":
        return "base"
    payload = f"{max(0, tokens)}:{max(0, cache_read)}:{max(0, cache_creation)}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _pending_cost_id(task_id: str, charge_key: str, event_key: str) -> str:
    if charge_key == "base" and event_key == "base":
        cost_key = "base"
    else:
        cost_key = f"{charge_key}:{event_key}"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:{cost_key}").hex


def _pending_residual_key(
    charge_key: str,
    values: tuple[int, int, int],
    existing: set[str],
) -> str:
    if charge_key != "base":
        key = _pending_event_key(charge_key, *values)
        if key not in existing:
            return key
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    key = hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]
    if key not in existing:
        return key
    counter = 1
    while True:
        candidate = hashlib.sha256(f"{payload}:{counter}".encode("ascii")).hexdigest()[
            :32
        ]
        if candidate not in existing:
            return candidate
        counter += 1


def _sqlite_affinity(type_name: str) -> str:
    upper = type_name.upper()
    if "INT" in upper:
        return "INTEGER"
    if any(token in upper for token in ("CHAR", "CLOB", "TEXT")):
        return "TEXT"
    if not upper or "BLOB" in upper:
        return "BLOB"
    if any(token in upper for token in ("REAL", "FLOA", "DOUB")):
        return "REAL"
    return "NUMERIC"


def _validate_existing_columns(conn: Connection, table: Any, columns: Any) -> None:
    """SQLite 轻量升级不能只按列名跳过：已有列必须与模型形状兼容。"""
    inspector = inspect(conn)
    existing = {column["name"]: column for column in inspector.get_columns(table.name)}
    exact_default = {
        "cost_tokens",
        "cost_cache_read",
        "cost_cache_creation",
        "forget_version",
    }
    for col in columns:
        info = existing.get(col.name)
        if info is None:
            continue
        expected_type = col.type.compile(dialect=conn.dialect)
        actual_type = str(info.get("type") or "")
        if table.name == "delegate_task" and col.name in exact_default:
            if actual_type.strip().upper() != expected_type.strip().upper():
                raise RuntimeError(
                    f"SQLite 表 {table.name}.{col.name} 类型不兼容："
                    f"期望 {expected_type}，实际 {actual_type}"
                )
        elif _sqlite_affinity(actual_type) != _sqlite_affinity(expected_type):
            raise RuntimeError(
                f"SQLite 表 {table.name}.{col.name} 类型不兼容："
                f"期望 {expected_type}，实际 {actual_type}"
            )
        if not info.get("primary_key") and bool(info.get("nullable")) != bool(
            col.nullable
        ):
            raise RuntimeError(
                f"SQLite 表 {table.name}.{col.name} 可空性不兼容："
                f"期望 nullable={col.nullable}，实际 {info.get('nullable')}"
            )
        if col.name in exact_default and info.get("default") is not None:
            raise RuntimeError(
                f"SQLite 表 {table.name}.{col.name} 默认值不兼容："
                f"期望无默认值，实际 {info.get('default')}"
            )


def _validate_sqlite_pending_cost_shape(conn: Connection) -> None:
    """SQLite 的 pending_cost 若是异常同名表，不能靠补列静默通过。"""
    inspector = inspect(conn)
    table = metadata.tables["pending_cost"]
    columns = {column["name"]: column for column in inspector.get_columns(table.name)}
    expected_names = [column.name for column in table.columns]
    missing = [name for name in expected_names if name not in columns]
    if missing:
        raise RuntimeError("SQLite 表 pending_cost 缺少列：" + ", ".join(missing))
    extra = sorted(set(columns) - set(expected_names))
    if extra:
        raise RuntimeError("SQLite 表 pending_cost 多出列：" + ", ".join(extra))
    expected_types = {
        column.name: column.type.compile(dialect=conn.dialect)
        for column in table.columns
    }
    for name in expected_names:
        actual_type = str(columns[name].get("type") or "")
        if _sqlite_affinity(actual_type) != _sqlite_affinity(expected_types[name]):
            raise RuntimeError(
                f"SQLite 表 pending_cost.{name} 类型不兼容："
                f"期望 {expected_types[name]}，实际 {actual_type}"
            )
        expected_nullable = bool(table.c[name].nullable)
        if bool(columns[name].get("nullable")) != expected_nullable:
            raise RuntimeError(
                f"SQLite 表 pending_cost.{name} 可空性不兼容："
                f"期望 nullable={expected_nullable}，"
                f"实际 {columns[name].get('nullable')}"
            )
    for name in expected_names:
        value = columns[name].get("default")
        if name in {"task_id", "charge_key", "chat_id", "incurred_at"}:
            if value is not None:
                raise RuntimeError(
                    f"SQLite 表 pending_cost.{name} 默认值不兼容："
                    f"期望无默认值，实际 {value}"
                )
        elif name in {"tokens", "cache_read", "cache_creation"}:
            normalized = (
                str(value).strip().strip("'\"").split("::", 1)[0].strip("'\"")
                if value is not None
                else ""
            )
            if normalized != "0":
                raise RuntimeError(
                    f"SQLite 表 pending_cost.{name} 默认值不兼容：期望 0，实际 {value}"
                )
        elif not _is_current_time_default(value):
            raise RuntimeError(
                f"SQLite 表 pending_cost.{name} 默认值不兼容："
                f"期望当前时间表达式，实际 {value}"
            )
    pk = inspector.get_pk_constraint(table.name)
    pk_columns = list(pk.get("constrained_columns") or [])
    if len(pk_columns) != 2 or set(pk_columns) != {"task_id", "charge_key"}:
        raise RuntimeError(
            "SQLite 表 pending_cost 主键不兼容："
            f"期望 (task_id, charge_key)，实际 {pk_columns!r}"
        )
    indexes = inspector.get_indexes(table.name)
    chat_indexes = [
        index for index in indexes if "chat_id" in list(index.get("column_names") or [])
    ]
    if any(bool(index.get("unique")) for index in chat_indexes):
        raise RuntimeError("SQLite 表 pending_cost.chat_id 索引不能唯一")
    constraints = inspector.get_unique_constraints(table.name) or []
    if any(
        "chat_id" in list(constraint.get("column_names") or [])
        for constraint in constraints
    ):
        raise RuntimeError("SQLite 表 pending_cost.chat_id 不能有唯一约束")
    if constraints or len(indexes) != 1 or not _plain_chat_index(indexes[0]):
        raise RuntimeError("SQLite 表 pending_cost 索引形状不兼容")


def _validate_sqlite_pending_cost_event_shape(conn: Connection) -> None:
    inspector = inspect(conn)
    table = metadata.tables["pending_cost_event"]
    columns = {
        column["name"]: column for column in inspector.get_columns("pending_cost_event")
    }
    expected_names = [column.name for column in table.columns]
    missing = [name for name in expected_names if name not in columns]
    if missing:
        raise RuntimeError("SQLite 表 pending_cost_event 缺少列：" + ", ".join(missing))
    extra = sorted(set(columns) - set(expected_names))
    if extra:
        raise RuntimeError("SQLite 表 pending_cost_event 多出列：" + ", ".join(extra))
    for column in table.columns:
        info = columns[column.name]
        expected_type = column.type.compile(dialect=conn.dialect).upper()
        actual_type = str(info.get("type") or "").strip().upper()
        if actual_type != expected_type:
            raise RuntimeError(
                f"SQLite 表 pending_cost_event.{column.name} 类型不兼容："
                f"期望 {expected_type}，实际 {actual_type}"
            )
        if bool(info.get("nullable")) != bool(column.nullable):
            raise RuntimeError(
                f"SQLite 表 pending_cost_event.{column.name} 可空性不兼容："
                f"期望 nullable={bool(column.nullable)}，"
                f"实际 {info.get('nullable')}"
            )
        value = info.get("default")
        if column.name in {
            "task_id",
            "charge_key",
            "event_key",
            "chat_id",
            "incurred_at",
        }:
            if value is not None:
                raise RuntimeError(
                    f"SQLite 表 pending_cost_event.{column.name} 默认值不兼容："
                    f"期望无默认值，实际 {value}"
                )
        elif column.name in {"tokens", "cache_read", "cache_creation"}:
            normalized = (
                str(value).strip().strip("'\"").split("::", 1)[0].strip("'\"")
                if value is not None
                else ""
            )
            if normalized != "0":
                raise RuntimeError(
                    f"SQLite 表 pending_cost_event.{column.name} 默认值不兼容："
                    f"期望 0，实际 {value}"
                )
        elif not _is_current_time_default(value):
            raise RuntimeError(
                f"SQLite 表 pending_cost_event.{column.name} 默认值不兼容："
                f"期望当前时间表达式，实际 {value}"
            )
    pk = inspector.get_pk_constraint("pending_cost_event")
    pk_columns = list(pk.get("constrained_columns") or [])
    if len(pk_columns) != 3 or set(pk_columns) != {
        "task_id",
        "charge_key",
        "event_key",
    }:
        raise RuntimeError(
            "SQLite 表 pending_cost_event 主键不兼容："
            f"期望 (task_id, charge_key, event_key)，实际 {pk_columns!r}"
        )
    indexes = inspector.get_indexes("pending_cost_event") or []
    constraints = inspector.get_unique_constraints("pending_cost_event") or []
    if indexes or constraints:
        raise RuntimeError("SQLite 表 pending_cost_event 索引/唯一约束形状不兼容")


def _pending_row_time(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return fallback


def backfill_pending_cost(conn: Connection, *, mark_legacy: bool = False) -> None:
    """把旧 delegate_task 的非 NULL 成本列幂等迁入独立台账。"""
    delegate = metadata.tables["delegate_task"]
    pending = metadata.tables["pending_cost"]
    now = datetime.now(UTC)
    last_id: str | None = None
    batch_size = 1000
    while True:
        query = select(
            delegate.c.id,
            delegate.c.chat_id,
            delegate.c.cost_tokens,
            delegate.c.cost_cache_read,
            delegate.c.cost_cache_creation,
            delegate.c.updated_at,
        ).where(pending_cost_clause(delegate))
        if last_id is not None:
            query = query.where(delegate.c.id > last_id)
        query = query.order_by(delegate.c.id).limit(batch_size)
        rows = conn.execute(query).mappings().all()
        if not rows:
            break
        task_ids = [str(row["id"]) for row in rows]
        existing: dict[str, list[dict[str, Any]]] = {}
        for start in range(0, len(task_ids), 500):
            chunk = task_ids[start : start + 500]
            found = (
                conn.execute(
                    select(
                        pending.c.task_id,
                        pending.c.charge_key,
                        pending.c.chat_id,
                        pending.c.tokens,
                        pending.c.cache_read,
                        pending.c.cache_creation,
                        pending.c.incurred_at,
                    ).where(pending.c.task_id.in_(chunk))
                )
                .mappings()
                .all()
            )
            for item in found:
                existing.setdefault(str(item["task_id"]), []).append(dict(item))
        inserts: list[dict[str, Any]] = []
        for row in rows:
            task_id = str(row["id"])
            total = (
                max(0, int(row["cost_tokens"] or 0)),
                max(0, int(row["cost_cache_read"] or 0)),
                max(0, int(row["cost_cache_creation"] or 0)),
            )
            entries = existing.get(task_id, [])
            base = next(
                (item for item in entries if item["charge_key"] == "base"), None
            )
            other = tuple(
                sum(
                    max(0, int(item[column] or 0))
                    for item in entries
                    if item["charge_key"] != "base"
                )
                for column in ("tokens", "cache_read", "cache_creation")
            )
            expected_base = tuple(
                max(0, total[index] - other[index]) for index in range(3)
            )
            if base is not None:
                if str(base["chat_id"]) != str(row["chat_id"]):
                    raise RuntimeError(
                        "pending_cost 台账与 delegate_task 不一致："
                        f"{task_id} chat_id 期望 {row['chat_id']}，"
                        f"实际 {base['chat_id']}"
                    )
                actual = (
                    max(0, int(base["tokens"] or 0)),
                    max(0, int(base["cache_read"] or 0)),
                    max(0, int(base["cache_creation"] or 0)),
                )
                if actual != expected_base:
                    raise RuntimeError(
                        "pending_cost 台账与 delegate_task 不一致："
                        f"{task_id} 期望 {expected_base}，实际 {actual}"
                    )
                if base["incurred_at"] is None:
                    raise RuntimeError(
                        "pending_cost 台账与 delegate_task 不一致："
                        f"{task_id} incurred_at 缺失"
                    )
                base_time = _pending_row_time(base["incurred_at"], now)
                delegate_time = _pending_row_time(row["updated_at"], now)
                if base_time.tzinfo is None:
                    base_time = base_time.replace(tzinfo=UTC)
                if delegate_time.tzinfo is None:
                    delegate_time = delegate_time.replace(tzinfo=UTC)
                if base_time.astimezone(UTC) != delegate_time.astimezone(UTC):
                    raise RuntimeError(
                        "pending_cost 台账与 delegate_task 不一致："
                        f"{task_id} incurred_at 不一致"
                    )
                continue
            inserts.append(
                {
                    "task_id": task_id,
                    "charge_key": "base",
                    "chat_id": str(row["chat_id"]),
                    "tokens": expected_base[0],
                    "cache_read": expected_base[1],
                    "cache_creation": expected_base[2],
                    "incurred_at": _pending_row_time(row["updated_at"], now),
                    "created_at": now,
                    "updated_at": now,
                }
            )
        if inserts:
            conn.execute(pending.insert(), inserts)
        last_id = str(rows[-1]["id"])
    _backfill_sqlite_pending_events(conn, mark_legacy=mark_legacy)


def _backfill_sqlite_pending_events(
    conn: Connection, *, mark_legacy: bool = False
) -> None:
    event = metadata.tables["pending_cost_event"]
    pending = metadata.tables["pending_cost"]
    cost = metadata.tables.get("cost")
    delegate = metadata.tables.get("delegate_task")
    legacy = metadata.tables.get("pending_cost_legacy")
    now = datetime.now(UTC)
    last_task: str | None = None
    last_key: str | None = None
    affected_tasks: set[str] = set()
    while True:
        query = select(
            pending.c.task_id,
            pending.c.charge_key,
            pending.c.chat_id,
            pending.c.tokens,
            pending.c.cache_read,
            pending.c.cache_creation,
            pending.c.incurred_at,
            pending.c.created_at,
        )
        if last_task is not None and last_key is not None:
            query = query.where(
                (pending.c.task_id > last_task)
                | ((pending.c.task_id == last_task) & (pending.c.charge_key > last_key))
            )
        rows = (
            conn.execute(
                query.order_by(pending.c.task_id, pending.c.charge_key).limit(1000)
            )
            .mappings()
            .all()
        )
        if not rows:
            break
        task_ids = list({str(row["task_id"]) for row in rows})
        existing: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for start in range(0, len(task_ids), 500):
            chunk = task_ids[start : start + 500]
            found = (
                conn.execute(select(event).where(event.c.task_id.in_(chunk)))
                .mappings()
                .all()
            )
            for item in found:
                existing.setdefault(
                    (str(item["task_id"]), str(item["charge_key"])), []
                ).append(dict(item))
        inserts: list[dict[str, Any]] = []
        for row in rows:
            task_id = str(row["task_id"])
            charge_key = str(row["charge_key"])
            chat_id = str(row["chat_id"])
            expected = (
                max(0, int(row["tokens"] or 0)),
                max(0, int(row["cache_read"] or 0)),
                max(0, int(row["cache_creation"] or 0)),
            )
            created_at = _pending_row_time(row["created_at"], now)
            event_rows = existing.get((task_id, charge_key), [])
            conflict_keys: set[str] = set()
            if event_rows and cost is not None:
                cost_ids = [
                    _pending_cost_id(task_id, charge_key, str(ev["event_key"]))
                    for ev in event_rows
                ]
                present = set(
                    str(value)
                    for value in conn.execute(
                        select(cost.c.id).where(cost.c.id.in_(cost_ids))
                    ).scalars()
                )
                conflict_keys = {
                    str(ev["event_key"])
                    for ev, cost_id in zip(event_rows, cost_ids, strict=True)
                    if cost_id in present
                }
                if conflict_keys:
                    conflict_events = [
                        ev for ev in event_rows if str(ev["event_key"]) in conflict_keys
                    ]
                    conflict_totals = (
                        sum(max(0, int(ev["tokens"] or 0)) for ev in conflict_events),
                        sum(
                            max(0, int(ev["cache_read"] or 0)) for ev in conflict_events
                        ),
                        sum(
                            max(0, int(ev["cache_creation"] or 0))
                            for ev in conflict_events
                        ),
                    )
                    conn.execute(
                        event.delete()
                        .where(event.c.task_id == task_id)
                        .where(event.c.charge_key == charge_key)
                        .where(event.c.event_key.in_(sorted(conflict_keys)))
                    )
                    event_rows = [
                        ev
                        for ev in event_rows
                        if str(ev["event_key"]) not in conflict_keys
                    ]
                    # 冲突事件已由既有 cost 结算，只扣除其数量；未由明细
                    # 覆盖的余额仍保留在待账汇总中。
                    expected = (
                        max(0, expected[0] - conflict_totals[0]),
                        max(0, expected[1] - conflict_totals[1]),
                        max(0, expected[2] - conflict_totals[2]),
                    )
                    affected_tasks.add(task_id)
                    conn.execute(
                        pending.update()
                        .where(pending.c.task_id == task_id)
                        .where(pending.c.charge_key == charge_key)
                        .values(
                            tokens=expected[0],
                            cache_read=expected[1],
                            cache_creation=expected[2],
                            updated_at=now,
                        )
                    )
                    if not event_rows and not any(expected):
                        conn.execute(
                            pending.delete()
                            .where(pending.c.task_id == task_id)
                            .where(pending.c.charge_key == charge_key)
                        )
                        continue
            if event_rows:
                totals = (
                    sum(max(0, int(ev["tokens"] or 0)) for ev in event_rows),
                    sum(max(0, int(ev["cache_read"] or 0)) for ev in event_rows),
                    sum(max(0, int(ev["cache_creation"] or 0)) for ev in event_rows),
                )
                if totals != expected:
                    if all(totals[index] <= expected[index] for index in range(3)):
                        residual = (
                            expected[0] - totals[0],
                            expected[1] - totals[1],
                            expected[2] - totals[2],
                        )
                        existing_keys = {
                            str(ev["event_key"]) for ev in event_rows
                        } | conflict_keys
                        residual_key = _pending_residual_key(
                            charge_key, residual, existing_keys
                        )
                        new_event = {
                            "task_id": task_id,
                            "charge_key": charge_key,
                            "event_key": residual_key,
                            "chat_id": chat_id,
                            "tokens": residual[0],
                            "cache_read": residual[1],
                            "cache_creation": residual[2],
                            "incurred_at": _pending_row_time(
                                row["incurred_at"], created_at
                            ),
                            "created_at": created_at,
                            "updated_at": now,
                        }
                        inserts.append(new_event)
                        event_rows.append(new_event)
                        affected_tasks.add(task_id)
                    else:
                        conn.execute(
                            pending.update()
                            .where(pending.c.task_id == task_id)
                            .where(pending.c.charge_key == charge_key)
                            .values(
                                tokens=totals[0],
                                cache_read=totals[1],
                                cache_creation=totals[2],
                                updated_at=now,
                            )
                        )
                        expected = totals
                        affected_tasks.add(task_id)
                if any(str(ev["chat_id"]) != chat_id for ev in event_rows):
                    conn.execute(
                        event.update()
                        .where(event.c.task_id == task_id)
                        .where(event.c.charge_key == charge_key)
                        .values(chat_id=chat_id)
                    )
                    affected_tasks.add(task_id)
                if mark_legacy and legacy is not None and len(event_rows) == 1:
                    single = event_rows[0]
                    values = (
                        int(single["tokens"] or 0),
                        int(single["cache_read"] or 0),
                        int(single["cache_creation"] or 0),
                    )
                    if values == expected and str(
                        single["event_key"]
                    ) == _pending_event_key(charge_key, *expected):
                        stmt = (
                            sqlite_insert(legacy)
                            .values(
                                task_id=task_id,
                                charge_key=charge_key,
                                chat_id=chat_id,
                                tokens=expected[0],
                                cache_read=expected[1],
                                cache_creation=expected[2],
                                cutoff_at=now,
                                created_at=now,
                                updated_at=now,
                            )
                            .on_conflict_do_nothing(
                                index_elements=[legacy.c.task_id, legacy.c.charge_key]
                            )
                        )
                        conn.execute(stmt)
                continue
            if not any(expected):
                continue
            event_key = (
                _pending_residual_key(charge_key, expected, conflict_keys)
                if conflict_keys
                else _pending_event_key(
                    charge_key, expected[0], expected[1], expected[2]
                )
            )
            inserts.append(
                {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "event_key": event_key,
                    "chat_id": chat_id,
                    "tokens": expected[0],
                    "cache_read": expected[1],
                    "cache_creation": expected[2],
                    "incurred_at": _pending_row_time(row["incurred_at"], created_at),
                    "created_at": created_at,
                    "updated_at": now,
                }
            )
            affected_tasks.add(task_id)
            if mark_legacy and legacy is not None and not conflict_keys:
                conn.execute(
                    sqlite_insert(legacy)
                    .values(
                        task_id=task_id,
                        charge_key=charge_key,
                        chat_id=chat_id,
                        tokens=expected[0],
                        cache_read=expected[1],
                        cache_creation=expected[2],
                        cutoff_at=now,
                        created_at=now,
                        updated_at=now,
                    )
                    .on_conflict_do_nothing(
                        index_elements=[legacy.c.task_id, legacy.c.charge_key]
                    )
                )
        if inserts:
            conn.execute(event.insert(), inserts)
        last_task = str(rows[-1]["task_id"])
        last_key = str(rows[-1]["charge_key"])
    if affected_tasks and delegate is not None:
        for task_id in sorted(affected_tasks):
            entries = (
                conn.execute(select(pending).where(pending.c.task_id == task_id))
                .mappings()
                .all()
            )
            if entries:
                totals = (
                    sum(max(0, int(item["tokens"] or 0)) for item in entries),
                    sum(max(0, int(item["cache_read"] or 0)) for item in entries),
                    sum(max(0, int(item["cache_creation"] or 0)) for item in entries),
                )
                base = next(
                    (item for item in entries if item["charge_key"] == "base"), None
                )
                mirror_time = (
                    _pending_row_time(base["incurred_at"], now)
                    if base is not None
                    else now
                )
                conn.execute(
                    delegate.update()
                    .where(delegate.c.id == task_id)
                    .values(
                        cost_tokens=totals[0],
                        cost_cache_read=totals[1],
                        cost_cache_creation=totals[2],
                        updated_at=mirror_time,
                    )
                )
            else:
                conn.execute(
                    delegate.update()
                    .where(delegate.c.id == task_id)
                    .values(
                        cost_tokens=None,
                        cost_cache_read=None,
                        cost_cache_creation=None,
                        updated_at=now,
                    )
                )


def _create_and_upgrade_sqlite(conn: Connection) -> None:
    existing_tables = set(inspect(conn).get_table_names())
    metadata.create_all(conn)
    _validate_sqlite_pending_cost_shape(conn)
    _validate_sqlite_pending_cost_event_shape(conn)
    _upgrade_sqlite_schema(conn)
    # 可重复、只补缺失记录的幂等回填；建表后中断也能在下次启动补齐。
    backfill_pending_cost(
        conn, mark_legacy="pending_cost_legacy" not in existing_tables
    )
    backfill_job_recovery(conn)


def _upgrade_sqlite_schema(conn: Connection) -> None:
    """SQLite dev 库的轻量升级：create_all 不补已有表的列和索引。"""
    inspector = inspect(conn)
    quote = conn.dialect.identifier_preparer.quote
    tables = set(inspector.get_table_names())
    for table in metadata.sorted_tables:
        if table.name not in tables:
            continue
        _validate_existing_columns(conn, table, table.columns)
        existing_cols = {column["name"] for column in inspector.get_columns(table.name)}
        for col in table.columns:
            if col.name in existing_cols:
                continue
            type_sql = col.type.compile(dialect=conn.dialect)
            parts = [quote(col.name), type_sql]
            if not col.nullable:
                parts.append("NOT NULL")
            default_sql = _default_sql(col)
            if default_sql is not None:
                parts.append(f"DEFAULT {default_sql}")
            conn.execute(
                text(f"ALTER TABLE {quote(table.name)} ADD COLUMN {' '.join(parts)}")
            )
        if table.name == "sent":
            # 可重复的条件回填，修复“补列后、回填前”中断的中间状态。
            conn.execute(
                text(
                    "UPDATE sent SET delivered = 1 "
                    "WHERE message_id IS NOT NULL AND delivered = 0"
                )
            )
        existing_indexes = {
            index["name"] for index in inspector.get_indexes(table.name)
        }
        for index in table.indexes:
            if index.name in existing_indexes:
                continue
            if (
                table.name == "delegate_task"
                and index.name == "uq_delegate_running_chat"
            ):
                _resolve_sqlite_delegate_duplicates(conn)
            if (
                table.name == "scheduled_job"
                and index.name == "uq_scheduled_active_chat_kind"
            ):
                _resolve_sqlite_scheduled_duplicates(conn)
            index.create(conn, checkfirst=True)


class Database:
    def __init__(self, dsn: str) -> None:
        engine_kwargs: dict[str, Any] = {
            "pool_pre_ping": True,
            "json_serializer": json_strict,
        }
        self._sqlite_memory = _is_sqlite_memory(dsn)
        if self._sqlite_memory:
            engine_kwargs["poolclass"] = StaticPool
        self._engine = create_async_engine(dsn, **engine_kwargs)
        self._sessions = async_sessionmaker(self._engine, expire_on_commit=False)
        self._session_lock = asyncio.Lock()
        self._session_lock_owner: asyncio.Task[Any] | None = None
        self._session_lock_depth = 0
        self._active_session: contextvars.ContextVar[
            tuple[AsyncSession, asyncio.Task[Any] | None] | None
        ] = contextvars.ContextVar(f"dxkuma-active-session-{id(self)}", default=None)
        if self._engine.dialect.name == "sqlite":
            event.listen(self._engine.sync_engine, "connect", _sqlite_pragmas)
        self._listener_key = _listener_key(dsn, id(self))

    def add_forget_listener(
        self, listener: Callable[[str], None]
    ) -> Callable[[], None]:
        return _add_listener(_forget_listeners, self._listener_key, listener)

    def add_job_listener(self, listener: Callable[[str], None]) -> Callable[[], None]:
        return _add_listener(_job_listeners, self._listener_key, listener)

    def notify_forget(self, chat_id: str) -> None:
        _notify_listeners(_forget_listeners, self._listener_key, chat_id)

    def notify_job(self, job_id: str) -> None:
        _notify_listeners(_job_listeners, self._listener_key, job_id)

    async def acquire_write_lock(self, session: AsyncSession) -> bool:
        """SQLite 在事务第一次写前取得写锁；成功取得时返回 True。"""
        if self._engine.dialect.name != "sqlite" or session.info.get(
            "sqlite_immediate"
        ):
            return False
        try:
            await session.execute(text("BEGIN IMMEDIATE"))
        except OperationalError as exc:
            # 事务已因先前的写语句取得 SQLite 写锁；BEGIN IMMEDIATE 会报
            # cannot start a transaction within a transaction。
            if "cannot start a transaction within a transaction" not in str(exc.orig):
                raise
        session.info["sqlite_immediate"] = True
        return True

    async def guard_write(
        self,
        session: AsyncSession,
        guard: Callable[[AsyncSession], Awaitable[None]] | None,
    ) -> None:
        """执行持有权校验；SQLite 在首次查询后取得写锁并复核一次。"""
        if guard is None:
            return
        await guard(session)
        if await self.acquire_write_lock(session):
            await guard(session)

    async def create_all(self) -> None:
        async with self._engine.begin() as conn:
            if self._engine.dialect.name == "sqlite":
                await conn.run_sync(_create_and_upgrade_sqlite)
            else:
                await conn.run_sync(metadata.create_all)

    async def drop_all(self) -> None:
        async with self._engine.begin() as conn:
            await conn.run_sync(metadata.drop_all)

    @property
    def dialect(self) -> str:
        return self._engine.dialect.name

    async def dispose(self) -> None:
        await self._engine.dispose()

    @asynccontextmanager
    async def _serialized_session(self) -> AsyncGenerator[None]:
        if not self._sqlite_memory:
            yield
            return
        task = asyncio.current_task()
        if task is not None and self._session_lock_owner is task:
            self._session_lock_depth += 1
            try:
                yield
            finally:
                self._session_lock_depth -= 1
            return
        await self._session_lock.acquire()
        self._session_lock_owner = task
        self._session_lock_depth = 1
        try:
            yield
        finally:
            self._session_lock_depth = 0
            self._session_lock_owner = None
            self._session_lock.release()

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession]:
        if self._sqlite_memory:
            task = asyncio.current_task()
            active = self._active_session.get()
            if active is not None and active[1] is task:
                yield active[0]
                return
            async with self._serialized_session():
                async with self._sessions() as session, session.begin():
                    token = self._active_session.set((session, task))
                    try:
                        yield session
                    finally:
                        self._active_session.reset(token)
            return
        async with self._serialized_session():
            async with self._sessions() as session, session.begin():
                yield session

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession]:
        """请求级持久写共享事务：异常即整体回滚（ADR-0013 ①层）。"""
        async with self.session() as session:
            yield session
