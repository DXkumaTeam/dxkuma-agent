"""Alembic 环境：异步引擎，DSN 取自 Settings。"""

from __future__ import annotations

import asyncio
import os
from logging.config import fileConfig

from alembic import context
from alembic.runtime.migration import RevisionStep
from sqlalchemy import Connection, inspect, pool, text
from sqlalchemy.ext.asyncio import async_engine_from_config

from dxkuma_agent.config import SETTINGS
from dxkuma_agent.storage.recovery_backfill import restore_job_recovery_to_audit
from dxkuma_agent.storage.tables import metadata

config = context.config
config.set_main_option("sqlalchemy.url", SETTINGS.pg_dsn)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = metadata


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


_NON_DOWNGRADE_MIGRATION_COMMANDS = frozenset(
    {
        "upgrade",
        "retrieve_migrations",
        "nothing",
        "show_current",
        "_display_current_history",
        "display_version",
        "do_stamp",
        "do_ensure_version",
        "edit_current",
    }
)


def _downgrade_revisions() -> list[str]:
    """返回 Alembic 即将执行的降级修订号；无法识别执行形态时失败关闭。"""
    migration_context = context.get_context()
    fn = getattr(migration_context, "_migrations_fn", None)
    name = getattr(fn, "__name__", "")
    if name in _NON_DOWNGRADE_MIGRATION_COMMANDS:
        return []
    if fn is None or name != "downgrade":
        raise RuntimeError(
            "无法识别 Alembic 迁移执行函数，拒绝在不确定时执行可能跨越 0039 的迁移"
        )
    try:
        heads = migration_context.get_current_heads()
        steps = list(fn(heads, migration_context))
    except Exception as exc:
        raise RuntimeError(
            "无法解析 Alembic 降级目标，拒绝在不确定时执行可能跨越 0039 的迁移"
        ) from exc
    revisions: list[str] = []
    for step in steps:
        if not isinstance(step, RevisionStep):
            raise RuntimeError(
                "无法识别 Alembic 降级步骤，拒绝在不确定时执行可能跨越 0039 的迁移"
            )
        if not step.is_upgrade:
            revisions.append(step.revision.revision)
    return revisions


def _restore_job_recovery_before_downgrade(connection: Connection) -> bool:
    """降级跨越 0039 或 0040 时按批恢复旧审计，避免正文丢失或全量加载。"""
    try:
        current = context.get_context().get_current_revision()
    except Exception as exc:
        raise RuntimeError("无法读取当前 Alembic 修订，拒绝执行降级") from exc
    if current is None:
        return False
    try:
        current_number = int(current)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"无法解析当前 Alembic 修订 {current!r}，拒绝执行可能跨越 0039 的降级"
        ) from exc
    if current_number < 39:
        return False
    if "job_recovery" not in inspect(connection).get_table_names():
        return False
    revisions = _downgrade_revisions()
    drops_table = "0039" in revisions
    if "0040" not in revisions and not drops_table:
        return False
    restore_job_recovery_to_audit(connection)
    if drops_table:
        connection.execute(text("DROP TABLE job_recovery"))
        return False
    # 目标仍为 0039：临时改名让不可修改的 0040 降级跳过重复导出。
    connection.execute(
        text("ALTER TABLE job_recovery RENAME TO __job_recovery_restore_tmp")
    )
    return True


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        renamed = _restore_job_recovery_before_downgrade(connection)
        context.run_migrations()
        if renamed:
            connection.execute(
                text("ALTER TABLE __job_recovery_restore_tmp RENAME TO job_recovery")
            )


async def run_async_migrations() -> None:
    schema = os.environ.get("DXKUMA_PG_SCHEMA")
    connect_args = {"server_settings": {"search_path": schema}} if schema else {}
    engine = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        connect_args=connect_args,
    )
    async with engine.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await engine.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
