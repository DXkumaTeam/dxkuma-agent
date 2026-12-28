"""第 26 轮复审的真实 PostgreSQL 回归：迁移守恒、ephemeral 发布、取消与费用后备。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import select

from dxkuma_agent.memory import embedding as embedding_mod
from dxkuma_agent.memory.commit import CommitPayload, EventEntry
from dxkuma_agent.memory.embedding import embed_metered, flush_embedding_outbox
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.runner import callback_scan
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner import service as service_mod
from dxkuma_agent.runner.callback_scan import CallbackResult
from dxkuma_agent.runner.delegator import CancelStatus, Delegator
from dxkuma_agent.runner.state import TriggerKind
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.pending_history import reconcile_pending_history
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import event as event_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import (
    round_ephemeral_decision as decision_t,
)
from tests.test_integration_r23 import (
    ADMIN_URL,
    _legacy_0047_script_dir,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)
from tests.test_r23_regressions import (
    Batch,
    GateKind,
    TriggerPath,
    event,
    make_service,
)

pytestmark = pytest.mark.integration

_CASES = (
    ("legit9", 9, 9),
    ("legit2", 2, 2),
    ("low", 5, 1),
    ("one", 1, 1),
    ("two", 1, 1),
    ("zero", 0, 1),
)


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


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


def _residual(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _event_cost_id(task_id: str, event_key: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:base:{event_key}").hex


async def _seed_0046_cases(schema: str) -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    earlier = datetime.now(UTC) - timedelta(hours=1)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        for task_id, event_tokens, paid in _CASES:
            chat = f"chat-{task_id}"
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, "
                "forget_version, updated_at) VALUES ($1, $2, 'p', 'done', 0, $3)",
                task_id,
                chat,
                earlier,
            )
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ($1, 'base', $2, 42, 0, 0, $3, $3, $3)",
                task_id,
                chat,
                earlier,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) "
                "VALUES ($1, 'base', 'paid', $2, $3, 0, 0, $4, $4, $4)",
                task_id,
                chat,
                event_tokens,
                earlier,
            )
            await conn.execute(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES ($1, 'delegate', 0.0, $2, $3, $4, $5)",
                _event_cost_id(task_id, "paid"),
                paid,
                task_id,
                chat,
                earlier,
            )
    finally:
        await conn.close()


@pytest.mark.parametrize("old", [False, True])
async def test_postgres_real_chains_conserve_per_event_and_scope_charges(
    tmp_path: Path, old: bool
) -> None:
    schema = await create_schema()
    db = None
    try:
        alembic("upgrade", "0046", schema=schema)
        await _seed_0046_cases(schema)
        if old:
            config = _legacy_0047_script_dir(tmp_path, "legacy_0047_b480.py")
            alembic("upgrade", "0047", schema=schema, config=config)
        alembic("upgrade", "0050", schema=schema)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            # 合法补记的发生时间早于基础待账；归属只按执行/事件身份，不猜时间。
            await conn.execute(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES ('late', 'delegate', 0.0, 4, 'one', "
                "'chat-one', $1)",
                datetime(2025, 1, 1, tzinfo=UTC),
            )
        finally:
            await conn.close()
        alembic("upgrade", "head", schema=schema)

        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            provenance = await conn.fetchval(
                "SELECT value FROM pending_cost_meta WHERE key = 'legacy_provenance'"
            )
            verified = {
                row["task_id"]
                for row in await conn.fetch(
                    "SELECT task_id FROM pending_cost_verified "
                    "WHERE charge_key = 'base'"
                )
            }
            verified_events = {
                (row["task_id"], row["event_key"])
                for row in await conn.fetch(
                    "SELECT task_id, event_key FROM pending_cost_verified_event"
                )
            }
            proofs = {
                (row["task_id"], row["event_key"]): (
                    json.loads(row["detail"])
                    if isinstance(row["detail"], str)
                    else row["detail"]
                )
                for row in await conn.fetch(
                    "SELECT task_id, event_key, detail FROM pending_cost_proof"
                )
            }
            conflicts = {
                row["task_id"]: (row["event_key"], row["reason"])
                for row in await conn.fetch(
                    "SELECT task_id, event_key, detail->>'reason' AS reason "
                    "FROM pending_cost_conflict "
                    "WHERE kind = 'legacy_balance_unverifiable'"
                )
            }
            charge_keys = {
                row["id"]: row["charge_key"]
                for row in await conn.fetch("SELECT id, charge_key FROM cost")
            }
        finally:
            await conn.close()

        clean = set() if old else {"low", "zero"}
        disputed = {task for task, _, _ in _CASES} - clean
        paid_by_task = {task: paid for task, _, paid in _CASES}
        residual_by_task = {
            "legit9": 33,
            "legit2": 40,
            "low": 37 if old else 41,
            "one": 41,
            "two": 41,
            "zero": 42 if old else 41,
        }
        # 0056：全部历史账先隔离为候选；本类别有逐项计划证据的 low/zero
        # 经显式和解后才签发 v3 proof，其余合成残量继续隔离。旧 b480 链没有
        # 本类别计划证据。
        assert provenance == ("old_0047" if old else "clean")
        assert verified == set()
        assert verified_events == set()
        assert proofs == {}
        assert set(conflicts) == disputed
        for task_id in disputed:
            key, reason = conflicts[task_id]
            assert key == _residual("base", (residual_by_task[task_id], 0, 0))
            assert reason == "old_0047_unverified"
        assert charge_keys["late"] is None
        assert {
            cost_id
            for cost_id, charge_key in charge_keys.items()
            if charge_key == "base"
        } == {
            _event_cost_id(task, "paid")
            for task, _, _ in _CASES
            if old or task not in {"one"}
        }
        assert charge_keys[_event_cost_id("one", "paid")] == ("base" if old else None)

        db = database_for_schema(schema)
        for task_id in sorted(clean):
            await reconcile_pending_history(
                db,
                task_id=task_id,
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="reconcile per-event planned legacy account",
                basis="proof candidate with paid witness",
                candidate="proof_events",
            )
        if clean:
            conn = await asyncpg.connect(ADMIN_URL)
            try:
                await conn.execute(f'SET search_path TO "{schema}"')
                rows = await conn.fetch(
                    "SELECT task_id, event_key, detail FROM pending_cost_proof "
                    "WHERE task_id = ANY($1::text[])",
                    sorted(clean),
                )
            finally:
                await conn.close()
            reconciled = {
                (str(row["task_id"]), str(row["event_key"])): (
                    json.loads(row["detail"])
                    if isinstance(row["detail"], str)
                    else row["detail"]
                )
                for row in rows
            }
            assert len(reconciled) == len(clean)
            for task_id in clean:
                key = _residual("base", (residual_by_task[task_id], 0, 0))
                detail = reconciled[(task_id, key)]
                assert detail["version"] == 3
                assert detail["event_key"] == key
                assert detail["event"] == [residual_by_task[task_id], 0, 0]
                assert detail["paid"] == [paid_by_task[task_id], 0, 0]
                assert detail["baseline"] == [42, 0, 0]
                assert detail["paid_cost_ids"] == [_event_cost_id(task_id, "paid")]

        store = SqlDelegate(db)
        cost = SqlCost(db)
        delegator = Delegator(store, SqlCallbacks(db), _unused_run, cost=cost)
        delegator_mod._UNPERSISTED_PENDING.clear()
        for task_id, _, _ in _CASES:
            await delegator.flush_pending_callbacks(f"chat-{task_id}")

        expected_formal = {
            "legit9": 9,
            "legit2": 2,
            "low": 1 if old else 42,
            "one": 5,
            "two": 1,
            "zero": 1 if old else 42,
        }
        expected_pending = {
            task: ([] if (not old and task in clean) else [(residual_by_task[task], 0)])
            for task, _, _ in _CASES
        }
        for task_id, _, _ in _CASES:
            assert await _total_tokens(db, task_id) == expected_formal[task_id]
            assert await _pending_rows(db, task_id) == expected_pending[task_id]
        disputes = {row["task_id"] for row in await cost.legacy_disputes()}
        assert disputes == disputed
    finally:
        if db is not None:
            await db.dispose()
        await drop_schema(schema)


async def test_postgres_callback_scan_before_cleanup_cannot_consume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    other = database_for_schema(schema)
    release = asyncio.Event()
    cleanup_entered = asyncio.Event()
    cleanup_release = asyncio.Event()
    holder: dict[str, Any] = {}
    svc = None
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        chat = event().chat

        async def provider(prompt: str, chat_id: str) -> str:
            await release.wait()
            return "summary " + prompt

        boss = Delegator(SqlDelegate(db), SqlCallbacks(db), provider)

        class Silent:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                await tx.ensure_active()
                task_id = await boss.start(
                    str(chat),
                    "EPHEMERAL_RACE",
                    preemptible=True,
                    forget_version=tx.forget_version,
                    owner_guard=tx.check_owner_in,
                )
                holder["task_id"] = task_id
                holder["task"] = boss._tasks[str(chat)]
                await tx.commit(
                    CommitPayload(
                        events=[
                            EventEntry(
                                participants=["u1"],
                                description="silent",
                                occurred_at=datetime.now(UTC),
                            )
                        ]
                    )
                )

        svc = make_service(
            Silent(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )
        original_delete = service_mod.delete_side_effects

        async def paused_delete(db_, chat_id, ids):
            cleanup_entered.set()
            await cleanup_release.wait()
            return await original_delete(db_, chat_id, ids)

        monkeypatch.setattr(service_mod, "delete_side_effects", paused_delete)
        ev = event(text="EPHEMERAL_RACE")
        run_task = asyncio.create_task(
            svc._run(
                Batch(str(chat), [ev]),
                chat,
                ev.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.SLOW_INTERRUPT,
                skip_delay=True,
            )
        )
        await asyncio.wait_for(cleanup_entered.wait(), timeout=5)
        release.set()
        await asyncio.wait_for(holder["task"], timeout=5)
        for _ in range(200):
            async with db.session() as s:
                callbacks = (
                    await s.execute(
                        select(callback_t).where(callback_t.c.chat_id == str(chat))
                    )
                ).all()
            if callbacks:
                break
            await asyncio.sleep(0.01)
        assert len(callbacks) == 1

        received: list[str] = []
        scan_now = datetime.now(UTC) + timedelta(seconds=2)

        async def tick(chat_key, content: str, callback_id: str) -> CallbackResult:
            received.append(content)
            await write_commit(
                other,
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description=content,
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                ),
                str(chat_key),
                round_id=f"derived-{callback_id}",
            )
            return CallbackResult.DELIVERED

        callbacks2 = SqlCallbacks(other)
        await callback_scan.scan(
            callbacks2,
            tick,
            SqlAudit(other),
            now=scan_now,
            is_busy=lambda _: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert received == []
        assert await callbacks2.due(scan_now) == []

        cleanup_release.set()
        outcome = await asyncio.wait_for(run_task, timeout=10)
        assert outcome.delivered_sends == 0
        await callback_scan.scan(
            callbacks2,
            tick,
            SqlAudit(other),
            now=scan_now,
            is_busy=lambda _: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert received == []
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(delegate_t).where(delegate_t.c.id == holder["task_id"])
                    )
                )
                .mappings()
                .all()
            )
            callbacks_left = (
                await s.execute(
                    select(callback_t).where(callback_t.c.chat_id == str(chat))
                )
            ).all()
            descriptions = (
                (await s.execute(select(event_t.c.description))).scalars().all()
            )
            decisions = (
                (
                    await s.execute(
                        select(decision_t.c.decision).where(
                            decision_t.c.chat_id == str(chat)
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert callbacks_left == []
        assert rows and rows[0]["prompt"] == "" and rows[0]["result"] is None
        assert not any("EPHEMERAL_RACE" in str(text) for text in descriptions)
        assert decisions == ["cleaned"]
    finally:
        cleanup_release.set()
        release.set()
        if svc is not None:
            await svc.close()
        await other.dispose()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_durable_round_publishes_kept_before_execution() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    holder: dict[str, Any] = {}
    svc = None
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        chat = event().chat
        callbacks = SqlCallbacks(db)

        class Durable:
            async def execute(self, round_, events, tx, *args, **kwargs) -> None:
                await callbacks.add(
                    str(chat), content="DURABLE_CB", origin_round_id=round_.id
                )
                holder["due"] = [
                    row["payload"]["content"]
                    for row in await callbacks.due(
                        datetime.now(UTC) + timedelta(seconds=2)
                    )
                ]
                await tx.commit(
                    CommitPayload(
                        events=[
                            EventEntry(
                                participants=["u1"],
                                description="durable",
                                occurred_at=datetime.now(UTC),
                            )
                        ]
                    )
                )

        svc = make_service(
            Durable(),
            db,
            audit,
            round_store=SqlRoundStore(db),
            sent_log=SqlSentLog(db),
        )
        ev = event(text="DURABLE")
        await svc._run(
            Batch(str(chat), [ev]),
            chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.MESSAGE,
            skip_delay=True,
        )
        assert holder["due"] == ["DURABLE_CB"]
        async with db.session() as s:
            decision = (
                await s.execute(
                    select(decision_t.c.decision).where(
                        decision_t.c.chat_id == str(chat)
                    )
                )
            ).scalar_one()
        assert decision == "kept"
    finally:
        if svc is not None:
            await svc.close()
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_cancel_deadline_covers_row_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    lock_conn = None
    tx = None
    try:
        alembic("upgrade", "head", schema=schema)
        store = SqlDelegate(db)
        task_id = await store.create("c", "p")
        delegator = Delegator(store, SqlCallbacks(db), _unused_run)
        lock_conn = await asyncpg.connect(ADMIN_URL)
        await lock_conn.execute(f'SET search_path TO "{schema}"')
        tx = lock_conn.transaction()
        await tx.start()
        await lock_conn.fetchrow(
            "SELECT id FROM delegate_task WHERE id = $1 FOR UPDATE", task_id
        )
        monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.4)
        begin = time.monotonic()
        status = await delegator.cancel("c", wait=True)
        elapsed = time.monotonic() - begin
        assert status is CancelStatus.TIMEOUT
        assert 0.25 <= elapsed < 1.2
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "running"
    finally:
        if tx is not None:
            with suppress(Exception):
                await tx.rollback()
        if lock_conn is not None:
            await lock_conn.close()
        await db.dispose()
        await drop_schema(schema)


class _MeteredEmbedder:
    def __init__(self, tokens: int = 13) -> None:
        self.tokens = tokens

    async def embed(self, texts: list[str]) -> list[list[float]]:
        embedding_mod.report_tokens(self.tokens)
        return [[1.0, 0.0] for _ in texts]


async def test_postgres_embedding_double_fault_fallback_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    lock_conn = None
    tx = None
    try:
        alembic("upgrade", "head", schema=schema)
        cost = SqlCost(db)
        blocker = tmp_path / "blocked"
        blocker.write_text("not a directory", encoding="utf-8")
        tmproot = tmp_path / "tmproot"
        tmproot.mkdir()
        monkeypatch.setattr(embedding_mod.tempfile, "gettempdir", lambda: str(tmproot))
        monkeypatch.setattr(embedding_mod, "EMBEDDING_CHARGE_WAIT_SECONDS", 0.2)
        directories = embedding_mod.resolve_embedding_outbox_dirs(cost, blocker)
        assert blocker in directories

        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "CREATE FUNCTION r26_reject_cost() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'reject'; END $$"
            )
            await conn.execute(
                "CREATE TRIGGER r26_reject_cost BEFORE INSERT ON cost "
                "FOR EACH ROW EXECUTE FUNCTION r26_reject_cost()"
            )
        finally:
            await conn.close()

        lock_conn = await asyncpg.connect(ADMIN_URL)
        await lock_conn.execute(f'SET search_path TO "{schema}"')
        tx = lock_conn.transaction()
        await tx.start()
        await lock_conn.execute("LOCK TABLE cost IN ACCESS EXCLUSIVE MODE")
        begin = time.monotonic()
        vectors = await asyncio.wait_for(
            embed_metered(
                _MeteredEmbedder(13),
                ["文本"],
                cost=cost,
                chat_id="c",
                outbox_dir=blocker,
            ),
            timeout=2,
        )
        assert vectors == [[1.0, 0.0]]
        assert time.monotonic() - begin < 1.5
        files: list[Path] = []
        for _ in range(300):
            files = [
                path
                for directory in directories
                if directory.is_dir()
                for path in directory.glob("*.json")
            ]
            if files:
                break
            await asyncio.sleep(0.01)
        assert len(files) == 1
        await tx.rollback()
        tx = None
        await asyncio.sleep(0.3)
        # 拒写异常后的连接由新进程/新连接恢复：独立连接池重新加载 schema。
        verify_db = database_for_schema(schema)
        verify_cost = SqlCost(verify_db)
        try:
            assert await verify_cost.used_tokens("embedding", days=30) == 0
            for _ in range(300):
                files = [
                    path
                    for directory in directories
                    if directory.is_dir()
                    for path in directory.glob("*.json")
                ]
                if files:
                    break
                await asyncio.sleep(0.01)
            assert len(files) == 1

            conn = await asyncpg.connect(ADMIN_URL)
            try:
                await conn.execute(f'SET search_path TO "{schema}"')
                await conn.execute("DROP TRIGGER r26_reject_cost ON cost")
                await conn.execute("DROP FUNCTION r26_reject_cost()")
            finally:
                await conn.close()
            assert await flush_embedding_outbox(verify_cost, outbox_dir=blocker) == 1
            assert await verify_cost.used_tokens("embedding", days=30) == 13
            assert await verify_cost.used("embedding", days=30) == 1.0
            assert not [
                path
                for directory in directories
                if directory.is_dir()
                for path in directory.glob("*.json")
            ]
            assert await flush_embedding_outbox(verify_cost, outbox_dir=blocker) == 0
        finally:
            await verify_db.dispose()
    finally:
        if tx is not None:
            with suppress(Exception):
                await tx.rollback()
        if lock_conn is not None:
            await lock_conn.close()
        await db.dispose()
        await drop_schema(schema)
