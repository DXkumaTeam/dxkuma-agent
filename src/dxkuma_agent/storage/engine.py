"""异步引擎与会话工厂。"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from sqlalchemy import event, inspect, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
from dxkuma_agent.storage.tables import metadata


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
        if _sqlite_affinity(actual_type) != _sqlite_affinity(expected_type):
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


def _create_and_upgrade_sqlite(conn: Connection) -> None:
    metadata.create_all(conn)
    _upgrade_sqlite_schema(conn)
    # 可重复、只补缺失记录的幂等回填；建表后中断也能在下次启动补齐。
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
        self._engine = create_async_engine(
            dsn, pool_pre_ping=True, json_serializer=json_strict
        )
        self._sessions = async_sessionmaker(self._engine, expire_on_commit=False)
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
    async def session(self) -> AsyncGenerator[AsyncSession]:
        async with self._sessions() as session, session.begin():
            yield session

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession]:
        """请求级持久写共享事务：异常即整体回滚（ADR-0013 ①层）。"""
        async with self.session() as session:
            yield session
