"""第 25 轮复审的真实 PostgreSQL 回归：父版 0050 升级与逐账目旧来源。"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import tarfile
import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy import select

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from tests.test_integration_r23 import (
    ADMIN_URL,
    FIXTURES,
    PG_DSN,
    REPO,
    create_schema,
    database_for_schema,
    drop_schema,
)

pytestmark = pytest.mark.integration


def _extract_commit(tmp_path: Path, commit: str, name: str, paths: list[str]) -> Path:
    target = tmp_path / name
    target.mkdir()
    archive = tmp_path / f"{name}.tar"
    result = subprocess.run(
        ["git", "archive", commit, *paths],
        cwd=REPO,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    archive.write_bytes(result.stdout)
    with tarfile.open(archive) as tar:
        tar.extractall(target, filter="data")
    return target


def _config_for(tmp_path: Path, migrations: Path, name: str) -> Path:
    config = tmp_path / f"{name}.ini"
    text = (REPO / "alembic.ini").read_text(encoding="utf-8")
    text = text.replace(
        "script_location = migrations",
        f"script_location = {migrations.as_posix()}",
    )
    config.write_text(text, encoding="utf-8")
    return config


def _run_alembic(
    command: str,
    revision: str,
    *,
    schema: str,
    config: Path | None = None,
    pythonpath: Path | None = None,
) -> None:
    env = {
        **os.environ,
        "DXKUMA_PG_DSN": PG_DSN,
        "DXKUMA_PG_SCHEMA": schema,
    }
    if pythonpath is not None:
        old = env.get("PYTHONPATH")
        env["PYTHONPATH"] = (
            str(pythonpath) if not old else f"{pythonpath}{os.pathsep}{old}"
        )
    args = [sys.executable, "-m", "alembic"]
    if config is not None:
        args += ["-c", str(config)]
    args += [command, revision]
    result = subprocess.run(
        args,
        cwd=REPO,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, (result.stdout + result.stderr)[-4000:]


async def _seed_single_paid9(schema: str) -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    now = datetime.now(UTC)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
            "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
            "VALUES ('paid9', 'c2', 'p', 'done', 42, 0, 0, 0, $1)",
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
            "cache_read, cache_creation, incurred_at, created_at, updated_at) VALUES "
            "('paid9', 'base', 'c2', 42, 0, 0, $1, $1, $1)",
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_event (task_id, charge_key, event_key, chat_id, "
            "tokens, cache_read, cache_creation, incurred_at, created_at, updated_at) "
            "VALUES ('paid9', 'base', 'known', 'c2', 1, 0, 0, $1, $1, $1)",
            now,
        )
        cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:paid9:base:known").hex
        await conn.execute(
            "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
            "created_at) VALUES ($1, 'delegate', 0.0, 9, 'paid9', 'c2', $2)",
            cost_id,
            now,
        )
    finally:
        await conn.close()


async def _total_tokens(db, task_id: str) -> int:
    async with db.session() as s:
        rows = (
            (
                await s.execute(
                    select(cost_t.c.tokens)
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            )
            .scalars()
            .all()
        )
    return sum(int(value or 0) for value in rows)


async def _pending_rows(db, task_id: str) -> list[tuple[int, int]]:
    async with db.session() as s:
        rows = (
            await s.execute(
                select(pending_t.c.tokens, pending_t.c.cache_read).where(
                    pending_t.c.task_id == task_id
                )
            )
        ).all()
    return [(int(row[0]), int(row[1])) for row in rows]


async def test_postgres_parent_0050_database_upgrades_and_starts_delegate() -> None:
    schema = await create_schema()
    tmp_path = Path(os.environ.get("TEMP", ".")) / f"dxkuma_r25_p0_{uuid.uuid4().hex}"
    tmp_path.mkdir()
    db = None
    try:
        old_root = _extract_commit(
            tmp_path,
            "dc40ade",
            "old-parent",
            ["src", "migrations", "alembic.ini"],
        )
        old_config = _config_for(tmp_path, old_root / "migrations", "parent")
        _run_alembic(
            "upgrade",
            "head",
            schema=schema,
            config=old_config,
            pythonpath=old_root / "src",
        )
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            has_column = await conn.fetchval(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_schema = current_schema() "
                "AND table_name = 'delegate_task' "
                "AND column_name = 'origin_round_id'"
            )
        finally:
            await conn.close()
        # 复现已执行父版 0050 的真实部署：revision 是 0050，但缺运行时列。
        assert version == "0050"
        assert has_column == 0

        _run_alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            has_column = await conn.fetchval(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_schema = current_schema() "
                "AND table_name = 'delegate_task' "
                "AND column_name = 'origin_round_id'"
            )
        finally:
            await conn.close()
        assert version == "0051"
        assert has_column == 1

        db = database_for_schema(schema)
        store = SqlDelegate(db)
        callbacks = SqlCallbacks(db)

        async def run(prompt: str, chat_id: str) -> str:
            return "done"

        delegator = Delegator(store, callbacks, run, cost=SqlCost(db))
        delegator_mod._UNPERSISTED_PENDING.clear()
        task_id = await delegator.start("c", "hello", origin_round_id="origin-r25")
        assert task_id is not None
        for _ in range(100):
            if not delegator.busy("c"):
                break
            await asyncio.sleep(0.02)
        row = await store.by_id(task_id)
        assert row is not None
        assert row["origin_round_id"] == "origin-r25"
        assert row["state"] == "done"
        await delegator.flush_pending_callbacks("c")
    finally:
        if db is not None:
            await db.dispose()
        await drop_schema(schema)
        import shutil

        shutil.rmtree(tmp_path, ignore_errors=True)


async def test_postgres_single_paid9_old_0047_chain_isolates_41() -> None:
    schema = await create_schema()
    tmp_path = (
        Path(os.environ.get("TEMP", ".")) / f"dxkuma_r25_paid9_{uuid.uuid4().hex}"
    )
    tmp_path.mkdir()
    db = None
    try:
        # 真实 dbe9f93 旧 0047/0048/0049 链：b480 旧 0047 + 当时代码的 0049。
        old_root = _extract_commit(
            tmp_path,
            "dbe9f93",
            "old-0049",
            ["src", "migrations", "alembic.ini"],
        )
        old_migrations = old_root / "migrations"
        (
            old_migrations / "versions" / "0047_pending_cost_legacy_repair.py"
        ).write_bytes((FIXTURES / "legacy_0047_b480.py").read_bytes())
        old_config = _config_for(tmp_path, old_migrations, "old")
        _run_alembic(
            "upgrade",
            "0046",
            schema=schema,
            config=old_config,
            pythonpath=old_root / "src",
        )
        await _seed_single_paid9(schema)
        _run_alembic(
            "upgrade",
            "0049",
            schema=schema,
            config=old_config,
            pythonpath=old_root / "src",
        )
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            after_0049_pending = await conn.fetchval(
                "SELECT tokens FROM pending_cost WHERE task_id = 'paid9'"
            )
            after_0049_conflicts = await conn.fetchval(
                "SELECT count(*) FROM pending_cost_conflict "
                "WHERE task_id = 'paid9' AND kind = 'legacy_balance_unverifiable'"
            )
        finally:
            await conn.close()
        assert after_0049_pending == 41
        assert after_0049_conflicts == 1

        # 14dca35 旧 0050 的 clean 分支删除证据（此处 0050 语义与父版一致）。
        _run_alembic("upgrade", "0050", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            provenance = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
            conflicts = await conn.fetchval(
                "SELECT count(*) FROM pending_cost_conflict "
                "WHERE task_id = 'paid9' AND kind = 'legacy_balance_unverifiable'"
            )
        finally:
            await conn.close()
        assert version == "0050"
        assert provenance == "clean"
        assert conflicts == 0

        _run_alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            conflicts = await conn.fetchval(
                "SELECT count(*) FROM pending_cost_conflict "
                "WHERE task_id = 'paid9' AND kind = 'legacy_balance_unverifiable'"
            )
            verified = await conn.fetchval(
                "SELECT count(*) FROM pending_cost_verified "
                "WHERE task_id = 'paid9' AND charge_key = 'base'"
            )
        finally:
            await conn.close()
        assert version == "0051"
        assert conflicts >= 1
        assert verified == 0

        db = database_for_schema(schema)
        store = SqlDelegate(db)
        cost = SqlCost(db)

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        delegator_mod._UNPERSISTED_PENDING.clear()
        await delegator.flush_pending_callbacks("c2")
        assert await _total_tokens(db, "paid9") == 9
        assert await _pending_rows(db, "paid9") == [(41, 0)]
        disputes = await cost.legacy_disputes()
        assert any(row["task_id"] == "paid9" for row in disputes)
    finally:
        if db is not None:
            await db.dispose()
        await drop_schema(schema)
        import shutil

        shutil.rmtree(tmp_path, ignore_errors=True)
