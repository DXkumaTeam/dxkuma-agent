"""第 25 轮复审回归：逐事件来源、原子清理、outbox、取消与费用事实。"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import time
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType

import nonebot
import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import select

from dxkuma_agent.memory import embedding as embedding_mod
from dxkuma_agent.memory.embedding import embed_metered, flush_embedding_outbox
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import CancelStatus, Delegator
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.retention_cleanup import (
    delete_side_effects,
    round_side_effect_ids,
)
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import (
    cost as cost_t,
)
from dxkuma_agent.storage.tables import (
    delegate_task as delegate_t,
)
from dxkuma_agent.storage.tables import (
    metadata,
)
from dxkuma_agent.storage.tables import (
    pending_cost as pending_t,
)
from dxkuma_agent.storage.tables import (
    pending_cost_conflict as conflict_t,
)
from dxkuma_agent.storage.tables import (
    pending_cost_event as event_t,
)
from dxkuma_agent.storage.tables import (
    pending_cost_meta as meta_t,
)
from dxkuma_agent.storage.tables import (
    pending_cost_verified as verified_t,
)
from dxkuma_agent.storage.tables import (
    pending_cost_verified_event as verified_event_t,
)

nonebot.init(driver="~none")

from dxkuma_agent import entry_reactive as entry_mod  # noqa: E402


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


async def _task_token_sum(db: Database, task_id: str) -> int:
    async with db.session() as s:
        values = (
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
    return sum(int(value or 0) for value in values)


async def test_outbox_second_cleanup_keeps_reused_base_path(tmp_path) -> None:
    path = tmp_path / "outbox-reuse.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        outbox = tmp_path / "outbox"
        task_id = await store.create("c", "base")
        await store.finish(task_id, state="done", result="ok")
        first = Delegator(
            store,
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        second = Delegator(
            store,
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        at = datetime.now(UTC)
        assert first._write_outbox(
            "c",
            task_id,
            [{"event_key": "a", "tokens": 9, "incurred_at": at}],
            at,
            charge_key="base",
        )
        original_clear = first._clear_outbox_paths
        cleared = 0

        def hook(paths):
            nonlocal cleared
            original_clear(paths)
            cleared += 1
            if cleared == 1:
                assert second._write_outbox(
                    "c",
                    task_id,
                    [
                        {
                            "event_key": "b",
                            "tokens": 4,
                            "incurred_at": at + timedelta(seconds=1),
                        }
                    ],
                    at + timedelta(seconds=1),
                    charge_key="base",
                )
                assert list(outbox.glob(f"{task_id}.base.*.json"))

        first._clear_outbox_paths = hook  # type: ignore[method-assign]
        await first.flush_pending_callbacks("c")
        # 第一次清理只删 a；b 使用独立内容寻址路径，不得被旧清理误删。
        assert list(outbox.glob(f"{task_id}.base.*.json"))
        assert await _task_token_sum(db, task_id) == 9

        delegator_mod._UNPERSISTED_PENDING.clear()
        await second.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 13
        assert not list(outbox.glob(f"{task_id}*.json"))
    finally:
        await db.dispose()


async def test_ephemeral_late_callback_deleted_after_snapshot() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        callbacks = SqlCallbacks(db)
        round_id = "ephemeral-race"
        task_id = await store.create("c", "EPHEMERAL_RACE", origin_round_id=round_id)
        ids = await round_side_effect_ids(db, round_id, "c")
        assert {kind for kind, _ in ids} == {"delegate"}
        # 模拟快照读取后、删除前执行器完成并提交可消费 Callback/结果。
        await callbacks.add(
            "c",
            content="summary EPHEMERAL_RACE",
            origin_round_id=round_id,
        )
        await store.finish(
            task_id,
            state="done",
            result="summary EPHEMERAL_RACE",
            owner_id=None,
        )
        await delete_side_effects(db, "c", ids)
        async with db.session() as s:
            row = (
                (await s.execute(select(delegate_t).where(delegate_t.c.id == task_id)))
                .mappings()
                .one()
            )
            callbacks_left = (
                await s.execute(
                    select(callback_t.c.id).where(
                        callback_t.c.origin_round_id == round_id
                    )
                )
            ).all()
        assert row["prompt"] == ""
        assert row["result"] is None
        assert callbacks_left == []
    finally:
        await db.dispose()


async def test_ephemeral_cleanup_marker_suppresses_late_finalize() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        callbacks = SqlCallbacks(db)
        delegator = Delegator(store, callbacks, _unused_run)
        round_id = "ephemeral-finalize-race"
        task_id = await store.create(
            "c",
            "EPHEMERAL_SECRET",
            owner_id=delegator._instance_id,
            origin_round_id=round_id,
        )
        ids = await round_side_effect_ids(db, round_id, "c")
        await delete_side_effects(db, "c", ids)
        # 清理标记已落库后执行器才进入终态事务。
        await delegator._finalize(
            "c",
            task_id,
            state="done",
            result="summary EPHEMERAL_SECRET",
            content="summary EPHEMERAL_SECRET",
            finalizing=asyncio.Event(),
        )
        row = await store.by_id(task_id)
        assert row is not None
        assert row["prompt"] == ""
        assert row["result"] is None
        assert row["state"] == "cancelled"
        assert await callbacks.due(datetime.now(UTC) + timedelta(seconds=1)) == []
    finally:
        await db.dispose()


async def test_public_cancel_bounded_while_inner_ignores_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()
    exited = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        if prompt == "second":
            return "ok"
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        exited.set()
        return "late"

    monkeypatch.setattr(delegator_mod, "DELEGATE_INNER_STOP_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.1)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=1)
        outer = delegator._tasks["c"]
        outer.cancel()
        await asyncio.wait_for(outer, timeout=1)
        assert delegator.busy("c") is True
        assert await delegator.start("c", "second") is None

        begin = time.monotonic()
        status = await delegator.cancel("c", wait=True)
        assert status is CancelStatus.TIMEOUT
        assert time.monotonic() - begin < 0.8
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "running"
        # 旧执行器还活着时不能自称已取消，也不能并发启动新委托。
        assert not exited.is_set()
        assert await delegator.start("c", "second") is None

        begin = time.monotonic()
        again = await delegator.cancel("c", wait=True)
        assert again is CancelStatus.TIMEOUT
        assert time.monotonic() - begin < 0.8
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "running"

        release.set()
        for _ in range(200):
            if not delegator.busy("c"):
                break
            await asyncio.sleep(0.01)
        assert exited.is_set()
        assert delegator.busy("c") is False
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "cancelled"
        assert await delegator.start("c", "second") is not None
    finally:
        release.set()
        with suppress(Exception):
            await db.dispose()


class _MeteredEmbedder:
    def __init__(self, tokens: int = 13) -> None:
        self.tokens = tokens

    async def embed(self, texts: list[str]) -> list[list[float]]:
        embedding_mod.report_tokens(self.tokens)
        return [[1.0, 0.0] for _ in texts]


async def test_embedding_timeout_rejection_leaves_recoverable_fact(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "embedding-outbox.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    entered = asyncio.Event()
    release = asyncio.Event()

    class DelayedRejectCost(SqlCost):
        failed = False

        async def add(self, pool: str, **kwargs) -> None:
            if not self.failed:
                self.failed = True
                entered.set()
                await release.wait()
                raise RuntimeError("late rejection")
            await super().add(pool, **kwargs)

    try:
        cost = DelayedRejectCost(db)
        monkeypatch.setattr(embedding_mod, "EMBEDDING_CHARGE_WAIT_SECONDS", 0.05)
        task = asyncio.create_task(
            embed_metered(_MeteredEmbedder(13), ["文本"], cost=cost, chat_id="c")
        )
        await asyncio.wait_for(entered.wait(), timeout=1)
        vectors = await asyncio.wait_for(task, timeout=1)
        assert vectors == [[1.0, 0.0]]
        directory = embedding_mod.resolve_embedding_outbox_dir(cost)
        assert directory is not None and directory.is_dir()
        files = list(directory.glob("*.json"))
        assert len(files) == 1
        release.set()
        await asyncio.sleep(0.05)
        assert await cost.used("embedding", days=30) == 0.0
        assert list(directory.glob("*.json")) == files

        assert await flush_embedding_outbox(cost) == 1
        assert await cost.used("embedding", days=30) == 1.0
        assert await cost.used_tokens("embedding", days=30) == 13
        assert not list(directory.glob("*.json"))
        assert await flush_embedding_outbox(cost) == 0
        assert await cost.used("embedding", days=30) == 1.0
        assert await cost.used_tokens("embedding", days=30) == 13
    finally:
        release.set()
        await db.dispose()


async def test_write_archive_duplicate_returns_actual_new_count(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'archive-dup.db'}")
    await db.create_all()
    try:
        now = datetime.now(UTC)
        entries = [
            ArchiveEntry(
                chat_id="c",
                role="user",
                content="hi",
                occurred_at=now,
                round_id="r1",
            )
        ]
        assert await write_archive(db, entries) == 1
        assert await write_archive(db, entries) == 0
        async with db.session() as s:
            rows = (await s.execute(select(archive_t))).all()
        assert len(rows) == 1
    finally:
        await db.dispose()


async def test_shutdown_recovery_wait_is_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def stubborn() -> None:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()

    task = asyncio.create_task(stubborn())
    await entered.wait()
    for name in (
        "_cleanup_task",
        "_escalation_task",
        "_linger_task",
        "_drive_task",
        "_reflection_task",
        "_callback_task",
        "_embedding_task",
        "_health_digest_task",
        "_service",
        "_vectors",
        "_embedder",
        "_db",
    ):
        monkeypatch.setattr(entry_mod, name, None)
    monkeypatch.setattr(entry_mod, "_recovery_task", task)
    monkeypatch.setattr(entry_mod, "RECOVERY_STOP_WAIT_SECONDS", 0.05)
    try:
        begin = time.monotonic()
        await asyncio.wait_for(entry_mod._stop(), timeout=1)
        assert time.monotonic() - begin < 0.5
        assert not task.done()
    finally:
        release.set()
        with suppress(BaseException):
            await asyncio.wait_for(task, timeout=1)
        entry_mod._recovery_task = None


def _load_0051() -> ModuleType:
    path = (
        Path(__file__).resolve().parents[1]
        / "migrations"
        / "versions"
        / "0051_ledger_identity_and_ephemeral_marker.py"
    )
    spec = importlib.util.spec_from_file_location("migration_0051_r25", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _residual_for(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _seed_0051_db(path: Path, *, unrelated: bool) -> None:
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    residual = _residual_for("base", (41, 0, 0))
    historical = {
        "kind": "legacy_balance_unverifiable",
        "reason": "legacy_residual_rewritten+orphan_paid_cost",
    }
    with engine.begin() as conn:
        conn.execute(
            meta_t.insert().values(
                key="legacy_provenance",
                value="old_0047" if unrelated else "clean",
            )
        )
        for task_id, chat_id, paid in (
            ("normal", "c1", 1),
            ("old", "c2", 9),
        ):
            conn.execute(
                pending_t.insert().values(
                    task_id=task_id,
                    charge_key="base",
                    chat_id=chat_id,
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            conn.execute(
                event_t.insert().values(
                    task_id=task_id,
                    charge_key="base",
                    event_key=residual,
                    chat_id=chat_id,
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            conn.execute(
                cost_t.insert().values(
                    id=f"cost-{task_id}",
                    pool="delegate",
                    amount=0.0,
                    tokens=paid,
                    task_id=task_id,
                    chat_id=chat_id,
                    created_at=earlier,
                )
            )
            conn.execute(
                conflict_t.insert().values(
                    id=f"legacy-{task_id}",
                    task_id=task_id,
                    charge_key="base",
                    kind="legacy_balance_unverifiable",
                    event_key=None,
                    detail=historical,
                    created_at=now,
                )
            )
        if unrelated:
            conn.execute(
                pending_t.insert().values(
                    task_id="dims",
                    charge_key="base",
                    chat_id="c3",
                    tokens=2,
                    cache_read=7,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            conn.execute(
                conflict_t.insert().values(
                    id="dims-conflict",
                    task_id="dims",
                    charge_key="base",
                    kind="legacy_balance_unverifiable",
                    event_key=None,
                    detail={
                        "kind": "legacy_balance_unverifiable",
                        "reason": "dimension_overage",
                    },
                    created_at=now,
                )
            )
    engine.dispose()


def test_0051_per_charge_source_independent_of_unrelated_conflicts(
    tmp_path: Path,
) -> None:
    migration = _load_0051()
    residual = _residual_for("base", (41, 0, 0))
    for unrelated in (False, True):
        path = tmp_path / f"migration-{unrelated}.db"
        _seed_0051_db(path, unrelated=unrelated)
        engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
        try:
            with engine.begin() as conn:
                with Operations.context(MigrationContext.configure(conn)):
                    migration.upgrade()
                verified = set(
                    conn.execute(
                        sa.select(verified_t.c.task_id).where(
                            verified_t.c.charge_key == "base"
                        )
                    )
                    .scalars()
                    .all()
                )
                verified_events = set(
                    conn.execute(
                        sa.select(verified_event_t.c.task_id).where(
                            verified_event_t.c.event_key == residual
                        )
                    )
                    .scalars()
                    .all()
                )
                conflicts = {
                    (row.task_id, row.event_key): row.kind
                    for row in conn.execute(
                        sa.select(conflict_t).where(
                            conflict_t.c.kind == "legacy_balance_unverifiable"
                        )
                    )
                }
            # 正常 paid1 任务在任何无关冲突/整库 provenance 下都应结清；
            # 旧 paid9 任务在任何组合下都应隔离到合成残量。
            assert "normal" in verified
            assert "normal" in verified_events
            assert "old" not in verified
            assert "old" not in verified_events
            assert ("old", residual) in conflicts
            assert not any(task == "normal" for task, _ in conflicts)

            with engine.begin() as conn:
                with Operations.context(MigrationContext.configure(conn)):
                    migration.downgrade()
                    migration.upgrade()
                assert (
                    conn.execute(
                        sa.select(verified_t.c.task_id).where(
                            verified_t.c.task_id == "normal"
                        )
                    ).first()
                    is not None
                )
                assert (
                    conn.execute(
                        sa.select(verified_t.c.task_id).where(
                            verified_t.c.task_id == "old"
                        )
                    ).first()
                    is None
                )
                assert (
                    conn.execute(
                        sa.select(conflict_t.c.event_key).where(
                            conflict_t.c.task_id == "old"
                        )
                    ).scalar_one()
                    == residual
                )
        finally:
            engine.dispose()


def test_runtime_gap_scan_requires_per_event_verification(tmp_path: Path) -> None:
    from dxkuma_agent.storage.pending_cost_migration import record_legacy_gaps

    engine = sa.create_engine(f"sqlite:///{(tmp_path / 'verified.db').as_posix()}")
    metadata.create_all(engine)
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    try:
        with engine.begin() as conn:
            conn.execute(
                meta_t.insert().values(key="legacy_provenance", value="old_0047")
            )
            conn.execute(
                pending_t.insert().values(
                    task_id="t",
                    charge_key="base",
                    chat_id="c",
                    tokens=6,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            for key, tokens in (("e1", 2), ("e2", 4)):
                conn.execute(
                    event_t.insert().values(
                        task_id="t",
                        charge_key="base",
                        event_key=key,
                        chat_id="c",
                        tokens=tokens,
                        cache_read=0,
                        cache_creation=0,
                        created_at=earlier,
                        updated_at=earlier,
                    )
                )
            # 旧 0050 的组级 verified 不能替 e2 作证；逐事件表只证明 e1。
            conn.execute(
                verified_t.insert().values(
                    task_id="t", charge_key="base", created_at=now
                )
            )
            conn.execute(
                verified_event_t.insert().values(
                    task_id="t",
                    charge_key="base",
                    event_key="e1",
                    created_at=now,
                )
            )
            record_legacy_gaps(conn, now)
            keys = set(
                conn.execute(
                    sa.select(conflict_t.c.event_key).where(conflict_t.c.task_id == "t")
                )
                .scalars()
                .all()
            )
            assert keys == {"e2"}
    finally:
        engine.dispose()
