"""第 23 轮复审的真实 PostgreSQL 回归：历史 0047 链、并发补归档与恢复事务。"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy import event, select, update

from dxkuma_agent.memory.commit import CommitPayload, EventEntry
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.ops.cost import render as render_cost
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner import recovery as recovery_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_round_ingest, recover_stale
from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.pending_history import reconcile_pending_history
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import ingest_job as ingest_job_t
from dxkuma_agent.storage.tables import round as round_t

pytestmark = pytest.mark.integration

REPO = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
PG_DSN = os.environ.get(
    "DXKUMA_TEST_PG_DSN",
    "postgresql+asyncpg://dxkuma:dxkuma@localhost:5432/dxkuma_test",
)
ADMIN_URL = PG_DSN.replace("postgresql+asyncpg", "postgresql")


def alembic(
    command: str,
    revision: str,
    *,
    schema: str,
    config: Path | None = None,
) -> None:
    env = {
        **os.environ,
        "DXKUMA_PG_DSN": PG_DSN,
        "DXKUMA_PG_SCHEMA": schema,
    }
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


async def _admin(sql: str) -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(sql)
    finally:
        await conn.close()


async def create_schema() -> str:
    schema = f"dxkuma_r23_{uuid.uuid4().hex[:8]}"
    await _admin(f'CREATE SCHEMA "{schema}"')
    return schema


async def drop_schema(schema: str) -> None:
    await _admin(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def database_for_schema(schema: str) -> Database:
    db = Database(PG_DSN)

    @event.listens_for(db._engine.sync_engine, "connect")
    def _search_path(dbapi_connection, _record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute(f'SET search_path TO "{schema}"')
        cursor.close()

    return db


async def _seed_0046_inputs(schema: str) -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    now = datetime.now(UTC)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        for task_id, chat, mirror in [
            ("append", "c1", 46),
            ("paid9", "c2", 42),
            ("dims", "c3", None),
        ]:
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ($1, $2, 'p', 'done', $3, 0, 0, 0, $4)",
                task_id,
                chat,
                mirror,
                now,
            )
        await conn.execute(
            "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
            "cache_read, cache_creation, incurred_at, created_at, updated_at) VALUES "
            "('append', 'base', 'c1', 42, 0, 0, $1, $1, $1), "
            "('paid9', 'base', 'c2', 42, 0, 0, $1, $1, $1), "
            "('dims', 'base', 'c3', 42, 6, 0, $1, $1, $1)",
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_event (task_id, charge_key, event_key, chat_id, "
            "tokens, cache_read, cache_creation, incurred_at, created_at, updated_at) "
            "VALUES "
            "('append', 'base', 'known', 'c1', 1, 0, 0, $1, $1, $1), "
            "('paid9', 'base', 'known', 'c2', 1, 0, 0, $1, $1, $1), "
            "('dims', 'base', 'paid', 'c3', 1, 0, 0, $1, $1, $1), "
            "('dims', 'base', 'rest', 'c3', 2, 7, 0, $1, $1, $1)",
            now,
        )
        ids = {
            "append": uuid.uuid5(
                uuid.NAMESPACE_URL, "dxkuma-cost:append:base:known"
            ).hex,
            "paid9": uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:paid9:base:known").hex,
            "dims": uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:dims:base:paid").hex,
        }
        await conn.execute(
            "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
            "created_at) VALUES "
            "($1, 'delegate', 0.0, 1, 'append', 'c1', $4), "
            "($2, 'delegate', 0.0, 9, 'paid9', 'c2', $4), "
            "($3, 'delegate', 0.0, 1, 'dims', 'c3', $4)",
            ids["append"],
            ids["paid9"],
            ids["dims"],
            now,
        )
    finally:
        await conn.close()


def _legacy_0047_script_dir(tmp_path: Path, fixture: str) -> Path:
    migrations = tmp_path / "migrations"
    shutil.copytree(
        REPO / "migrations",
        migrations,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    shutil.copyfile(
        FIXTURES / fixture,
        migrations / "versions" / "0047_pending_cost_legacy_repair.py",
    )
    config = tmp_path / "alembic.ini"
    text = (REPO / "alembic.ini").read_text(encoding="utf-8")
    text = text.replace(
        "script_location = migrations",
        f"script_location = {migrations.as_posix()}",
    )
    config.write_text(text, encoding="utf-8")
    return config


async def _total_tokens(db: Database, task_id: str) -> int:
    from dxkuma_agent.storage.tables import cost as cost_t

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


async def _task_rows(db: Database, task_id: str) -> list[tuple[int, int]]:
    from dxkuma_agent.storage.tables import pending_cost as pending_t

    async with db.session() as s:
        rows = (
            await s.execute(
                select(
                    pending_t.c.tokens,
                    pending_t.c.cache_read,
                ).where(pending_t.c.task_id == task_id)
            )
        ).all()
    return [(int(row[0]), int(row[1])) for row in rows]


@pytest.mark.parametrize("fixture", ["legacy_0047_b741.py", "legacy_0047_b480.py"])
async def test_postgres_real_legacy_0047_chains_hold_disputes(
    tmp_path: Path, fixture: str
) -> None:
    schema = await create_schema()
    db: Database | None = None
    try:
        alembic("upgrade", "0046", schema=schema)
        await _seed_0046_inputs(schema)
        legacy_config = _legacy_0047_script_dir(tmp_path, fixture)
        alembic("upgrade", "0047", schema=schema, config=legacy_config)
        alembic("upgrade", "head", schema=schema)

        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            version = await conn.fetchval("SELECT version_num FROM alembic_version")
            provenance = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
            conflicts = {
                (row["task_id"], row["charge_key"], row["event_key"])
                for row in await conn.fetch(
                    "SELECT task_id, charge_key, event_key "
                    "FROM pending_cost_conflict "
                    "WHERE kind = 'legacy_balance_unverifiable'"
                )
            }
            pending = {
                row["task_id"]: (row["tokens"], row["cache_read"])
                for row in await conn.fetch(
                    "SELECT task_id, tokens, cache_read FROM pending_cost"
                )
            }
        finally:
            await conn.close()
        assert version == "0056"
        assert provenance == "old_0047"
        # r27：没有计划冲突证据时，合成残量与带历史争议的事件都保守隔离。
        if "b741" in fixture:
            assert {task for task, _, _ in conflicts} == {"append", "paid9", "dims"}
            assert pending == {"dims": (2, 7)}
            assert ("append", "", None) in conflicts
            assert ("paid9", "", None) in conflicts
            assert ("dims", "base", "rest") in conflicts
        else:
            assert {task for task, _, _ in conflicts} == {"append", "paid9", "dims"}
            assert pending == {
                "append": (41, 0),
                "paid9": (41, 0),
                "dims": (2, 7),
            }
            assert any(
                task == "paid9" and charge == "base" and key not in (None, "rest")
                for task, charge, key in conflicts
            )
            assert ("dims", "base", "rest") in conflicts

        db = database_for_schema(schema)
        store = SqlDelegate(db)
        cost = SqlCost(db)
        now = datetime.now(UTC)
        assert await store.add_pending_cost(
            "append",
            tokens=4,
            chat_id="c1",
            cost_key="base",
            event_key="new-append",
            incurred_at=now,
        )

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        delegator_mod._UNPERSISTED_PENDING.clear()
        for chat in ("c1", "c2", "c3"):
            await delegator.flush_pending_callbacks(chat)

        if "b741" in fixture:
            # b741 快照身份命中 append 且没有 history/标记：新运行期写入也须
            # fail-closed（契约②：快照内缺 history/标记保守隔离）。
            assert await _total_tokens(db, "append") == 1
        else:
            assert await _total_tokens(db, "append") == 5
        assert await _total_tokens(db, "paid9") == 9
        assert await _total_tokens(db, "dims") == 1
        expected_pending: dict[str, list[tuple[int, int]]] = {
            "append": [(41, 0)] if "b480" in fixture else [(4, 0)],
            "paid9": [(41, 0)] if "b480" in fixture else [],
            "dims": [(2, 7)],
        }
        for task_id, expected in expected_pending.items():
            assert await _task_rows(db, task_id) == expected
        disputes = await cost.legacy_disputes()
        assert {row["task_id"] for row in disputes} == {"append", "paid9", "dims"}
        rendered = render_cost({}, {}, legacy_disputes=disputes)
        assert "历史待账争议" in rendered
        assert "paid9" in rendered
    finally:
        if db is not None:
            await db.dispose()
        await drop_schema(schema)


async def test_postgres_current_0046_chain_settles_planned_and_isolates_synthetic() -> (
    None
):
    schema = await create_schema()
    db: Database | None = None
    try:
        alembic("upgrade", "0046", schema=schema)
        await _seed_0046_inputs(schema)
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            provenance = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
            legacy_conflicts = await conn.fetchval(
                "SELECT count(*) FROM pending_cost_conflict "
                "WHERE kind = 'legacy_balance_unverifiable'"
            )
        finally:
            await conn.close()
        assert provenance == "clean"
        # append 的合成残量本身没有本类别计划冲突，保守隔离；其余计划冲突账结清。
        assert legacy_conflicts == 1

        db = database_for_schema(schema)
        for task_id in ("paid9", "dims"):
            await reconcile_pending_history(
                db,
                task_id=task_id,
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="explicitly reconcile clean 0046 planned accounts",
                basis="live events with paid witness",
                candidate="live_events",
            )
        store = SqlDelegate(db)
        cost = SqlCost(db)
        assert await store.add_pending_cost(
            "append",
            tokens=4,
            chat_id="c1",
            cost_key="base",
            event_key="new-append",
            incurred_at=datetime.now(UTC),
        )

        async def run(prompt: str, chat_id: str) -> str:
            return "unused"

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        delegator_mod._UNPERSISTED_PENDING.clear()
        for chat in ("c1", "c2", "c3"):
            await delegator.flush_pending_callbacks(chat)
        assert await _total_tokens(db, "append") == 5
        assert await _total_tokens(db, "paid9") == 42
        assert await _total_tokens(db, "dims") == 42
        assert await _task_rows(db, "append") == [(41, 0)]
        assert await _task_rows(db, "paid9") == []
        assert await _task_rows(db, "dims") == []
        assert {row["task_id"] for row in await cost.legacy_disputes()} == {"append"}
    finally:
        if db is not None:
            await db.dispose()
        await drop_schema(schema)


async def test_postgres_0050_marks_pre_0050_database_provenance() -> None:
    schema = await create_schema()
    try:
        alembic("upgrade", "0046", schema=schema)
        await _seed_0046_inputs(schema)
        alembic("upgrade", "0049", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            # 无来源表时按父版 0049 留下的冲突证据推断：正常守恒缺口形状
            # 来自完整证据链，不得仅因缺少元数据就误判成旧 0047。
            await conn.execute("DROP TABLE pending_cost_verified")
            await conn.execute("DROP TABLE pending_cost_meta")
        finally:
            await conn.close()
        alembic("upgrade", "head", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            provenance = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
        finally:
            await conn.close()
        assert provenance == "clean"
    finally:
        await drop_schema(schema)


async def test_postgres_concurrent_archive_recovery_writes_single_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        chat = f"g:{uuid.uuid4().hex[:8]}"
        round_ = Round(chat_id=chat, trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_)
        async with db.session() as s:
            await s.execute(
                update(round_t)
                .where(round_t.c.id == round_.id)
                .values(state=RoundState.RUNNING)
            )
        await write_commit(
            db,
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="已有核心记忆",
                        occurred_at=datetime.now(UTC),
                    )
                ]
            ),
            chat,
            round_id=round_.id,
            speaker_id="u1",
        )
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id=chat,
            forget_version=0,
            transcript=[
                {
                    "sender_id": "u1",
                    "sender_name": "u",
                    "text": "用户消息",
                    "at": datetime.now(UTC).timestamp(),
                    "synthetic": False,
                    "is_bot": False,
                }
            ],
        )
        log = SqlSentLog(db)
        await log.reserve("k1", round_id=round_.id, chat_id=chat, content="助手回复")
        await log.commit("k1", "out1")
        await write_archive(
            db,
            [
                ArchiveEntry(
                    chat_id=chat,
                    role="user",
                    sender_id="u1",
                    content="用户消息",
                    occurred_at=datetime.now(UTC),
                    round_id=round_.id,
                    kind="turn",
                    seq=0,
                )
            ],
        )
        original = recovery_mod.write_archive
        arrived = 0
        both = asyncio.Event()

        async def gated(*args, **kwargs) -> int:
            nonlocal arrived
            arrived += 1
            if arrived >= 2:
                both.set()
            await asyncio.wait_for(both.wait(), timeout=5)
            return await original(*args, **kwargs)

        monkeypatch.setattr(recovery_mod, "write_archive", gated)
        await asyncio.gather(
            recover_round_ingest(db, audit, round_.id, chat, write_audit=False),
            recover_round_ingest(db, audit, round_.id, chat, write_audit=False),
        )
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(archive_t.c.role, archive_t.c.content).where(
                            archive_t.c.round_id == round_.id
                        )
                    )
                )
                .mappings()
                .all()
            )
        assistants = [row for row in rows if row["role"] == "assistant"]
        assert len(rows) == 2
        assert len(assistants) == 1
        assert assistants[0]["content"] == "助手回复"
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_recover_stale_rolls_back_claim_when_ingest_rejected() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        round_ = Round(chat_id="c1", trigger=TriggerKind.MESSAGE)
        await SqlRoundStore(db).create(round_, owner_id="owner-1", lease_seconds=30)
        fn = f"reject_ingest_fn_{uuid.uuid4().hex[:8]}"
        trigger = f"reject_ingest_trg_{uuid.uuid4().hex[:8]}"
        async with db.session() as s:
            await s.execute(
                update(round_t)
                .where(round_t.c.id == round_.id)
                .values(
                    state="running",
                    lease_until=datetime.now(UTC) - timedelta(seconds=1),
                )
            )
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                f"CREATE FUNCTION {fn}() RETURNS trigger AS $$ "
                "BEGIN RAISE EXCEPTION 'ingest rejected'; END; $$ LANGUAGE plpgsql"
            )
            await conn.execute(
                f"CREATE TRIGGER {trigger} BEFORE INSERT ON ingest_job "
                f"FOR EACH ROW EXECUTE FUNCTION {fn}()"
            )
        finally:
            await conn.close()
        assert await recover_stale(db, audit, minutes=0) == 0
        async with db.session() as s:
            row = (
                (await s.execute(select(round_t).where(round_t.c.id == round_.id)))
                .mappings()
                .one()
            )
            jobs = (await s.execute(select(ingest_job_t))).all()
        assert row["state"] == "running"
        assert row["owner_id"] == "owner-1"
        assert jobs == []

        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(f"DROP TRIGGER {trigger} ON ingest_job")
        finally:
            await conn.close()
        assert await recover_stale(db, audit, minutes=0) == 1
        async with db.session() as s:
            row = (
                (await s.execute(select(round_t).where(round_t.c.id == round_.id)))
                .mappings()
                .one()
            )
            jobs = (await s.execute(select(ingest_job_t))).mappings().all()
        assert row["state"] == "failed"
        assert len(jobs) == 1 and jobs[0]["state"] == "ingested"
    finally:
        await db.dispose()
        await drop_schema(schema)
