"""第 25 轮复审的真实 PostgreSQL 回归：父版 0050 升级与逐账目旧来源。"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from datetime import UTC, datetime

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
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)

pytestmark = pytest.mark.integration


def _residual_for(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


async def _seed_clean_0050_single_paid9(schema: str) -> None:
    """复现旧 0047→旧 0049→14dca35 0050 清掉证据后的单一 paid9 状态。"""
    conn = await asyncpg.connect(ADMIN_URL)
    now = datetime.now(UTC)
    residual = _residual_for("base", (41, 0, 0))
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
            "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
            "VALUES ('paid9', 'c2', 'p', 'done', 41, 0, 0, 0, $1)",
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
            "cache_read, cache_creation, incurred_at, created_at, updated_at) VALUES "
            "('paid9', 'base', 'c2', 41, 0, 0, $1, $1, $1)",
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_event (task_id, charge_key, event_key, chat_id, "
            "tokens, cache_read, cache_creation, incurred_at, created_at, updated_at) "
            "VALUES ('paid9', 'base', $3, 'c2', 41, 0, 0, $1, $2, $2)",
            now,
            now,
            residual,
        )
        cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:paid9:base:known").hex
        await conn.execute(
            "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
            "created_at) VALUES ($1, 'delegate', 0.0, 9, 'paid9', 'c2', $2)",
            cost_id,
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_verified (task_id, charge_key, created_at) "
            "VALUES ('paid9', 'base', $1)",
            now,
        )
        await conn.execute(
            "UPDATE pending_cost_meta SET value = 'clean' "
            "WHERE key = 'legacy_provenance'"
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
    db = None
    try:
        alembic("upgrade", "0050", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            # 当前 0050 快照会补列；先剥离成已执行父版 dc40ade 的缺口形状。
            await conn.execute("ALTER TABLE delegate_task DROP COLUMN origin_round_id")
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            has_column = await conn.fetchval(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_schema = current_schema() "
                "AND table_name = 'delegate_task' "
                "AND column_name = 'origin_round_id'"
            )
        finally:
            await conn.close()
        assert version == "0050"
        assert has_column == 0

        alembic("upgrade", "head", schema=schema)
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
        assert version == "0052"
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


async def test_postgres_clean_0050_single_paid9_reopens_dispute() -> None:
    schema = await create_schema()
    db = None
    try:
        alembic("upgrade", "0050", schema=schema)
        await _seed_clean_0050_single_paid9(schema)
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

        alembic("upgrade", "head", schema=schema)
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
        assert version == "0052"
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
