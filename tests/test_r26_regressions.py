"""第 26 轮复审回归：逐事件守恒证明、outbox 内容寻址、取消代次与恢复退出。"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import time
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import nonebot
import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import select

from dxkuma_agent.memory import embedding as embedding_mod
from dxkuma_agent.memory.embedding import charge_embedding, flush_embedding_outbox
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import CancelStatus, Delegator
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_CLEANED,
    DECISION_KEPT,
    DECISION_PENDING,
    publish_round_decision,
)
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import metadata
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import pending_cost_conflict as conflict_t
from dxkuma_agent.storage.tables import pending_cost_event as event_t
from dxkuma_agent.storage.tables import pending_cost_meta as meta_t
from dxkuma_agent.storage.tables import pending_cost_proof as proof_t
from dxkuma_agent.storage.tables import pending_cost_verified as verified_t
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


def _load_0052() -> ModuleType:
    path = (
        Path(__file__).resolve().parents[1]
        / "migrations"
        / "versions"
        / "0052_conservation_proofs_and_round_decisions.py"
    )
    spec = importlib.util.spec_from_file_location("migration_0052_r26", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _residual(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _event_cost_id(task_id: str, event_key: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:base:{event_key}").hex


def _seed_0052_db(path: Path, *, old: bool) -> None:
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    cases: dict[str, tuple[int, int]] = {
        "legit9": (33, 9),
        "legit2": (40, 2),
        "low": (37 if old else 41, 1),
        "one": (41, 1),
        "two": (41, 1),
        "zero": (42 if old else 41, 1),
    }
    with engine.begin() as conn:
        conn.execute(
            meta_t.insert().values(
                key="legacy_provenance",
                value="clean",
            )
        )
        conn.execute(meta_t.insert().values(key="legacy_gap_scan_done", value="1"))
        for task_id, (residual, paid) in cases.items():
            event_key = _residual("base", (residual, 0, 0))
            conn.execute(
                pending_t.insert().values(
                    task_id=task_id,
                    charge_key="base",
                    chat_id=f"chat-{task_id}",
                    tokens=residual,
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
                    event_key=event_key,
                    chat_id=f"chat-{task_id}",
                    tokens=residual,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            conn.execute(
                cost_t.insert().values(
                    id=_event_cost_id(task_id, "paid"),
                    pool="delegate",
                    amount=0.0,
                    tokens=paid,
                    task_id=task_id,
                    chat_id=f"chat-{task_id}",
                    created_at=earlier,
                )
            )
            if task_id in {"legit2", "legit9", "two"}:
                conn.execute(
                    conflict_t.insert().values(
                        id=f"legacy-{task_id}",
                        task_id=task_id,
                        charge_key="base",
                        kind="legacy_balance_unverifiable",
                        event_key=event_key,
                        detail={
                            "kind": "legacy_balance_unverifiable",
                            "reason": "old_0047_unverified",
                        },
                        created_at=now,
                    )
                )
        conn.execute(
            cost_t.insert().values(
                id="late",
                pool="delegate",
                amount=0.0,
                tokens=4,
                task_id="two",
                chat_id="chat-two",
                created_at=now,
            )
        )
    engine.dispose()


@pytest.mark.parametrize("old", [False, True])
def test_0052_conservation_proofs_are_per_event_and_charge_scoped(
    tmp_path: Path, old: bool
) -> None:
    migration = _load_0052()
    path = tmp_path / f"conservation-{old}.db"
    _seed_0052_db(path, old=old)
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    disputed = {"low", "zero"} if old else set()
    try:
        with engine.begin() as conn:
            with Operations.context(MigrationContext.configure(conn)):
                migration.upgrade()
            provenance = conn.execute(
                sa.select(meta_t.c.value).where(meta_t.c.key == "legacy_provenance")
            ).scalar_one()
            verified = set(
                conn.execute(sa.select(verified_t.c.task_id)).scalars().all()
            )
            verified_events = set(
                conn.execute(
                    sa.select(
                        verified_event_t.c.task_id,
                        verified_event_t.c.event_key,
                    )
                ).all()
            )
            proofs = {
                (row.task_id, row.event_key): row.detail
                for row in conn.execute(sa.select(proof_t)).all()
            }
            conflicts = {
                (row.task_id, row.event_key): row.detail
                for row in conn.execute(
                    sa.select(conflict_t).where(
                        conflict_t.c.kind == "legacy_balance_unverifiable"
                    )
                ).all()
            }
            costs = {
                row.id: row.charge_key for row in conn.execute(sa.select(cost_t)).all()
            }
        assert provenance == ("old_0047" if old else "clean")
        expected_clean = {"legit9", "legit2", "one", "two", "zero", "low"} - disputed
        assert verified == expected_clean
        assert {task for task, _ in verified_events} == expected_clean
        for task_id in expected_clean:
            residual = {
                "legit9": 33,
                "legit2": 40,
                "low": 41,
                "one": 41,
                "two": 41,
                "zero": 41,
            }[task_id]
            key = _residual("base", (residual, 0, 0))
            assert (task_id, key) in verified_events
            detail = proofs[(task_id, key)]
            assert detail["event_key"] == key
            assert detail["event"] == [residual, 0, 0]
            assert detail["event_cost_id"] == _event_cost_id(task_id, key)
            assert detail["aggregate_tokens"] == 42
            assert detail["baseline_tokens"] == 42
            paid_ids = [item["id"] for item in detail["paid_costs"]]
            assert paid_ids == [_event_cost_id(task_id, "paid")]
        for task_id in disputed:
            residual = 37 if task_id == "low" else 42
            key = _residual("base", (residual, 0, 0))
            assert (task_id, key) in conflicts
            assert conflicts[(task_id, key)]["reason"] == "old_0047_unverified"
            assert (task_id, key) not in proofs
        # 同任务的 late 独立费用不得归入 base，也不能改变基础账守恒判断。
        assert costs["late"] is None
        base_ids = [
            cost_id
            for cost_id, charge in costs.items()
            if charge == "base" and cost_id != "late"
        ]
        assert len(base_ids) == 6
    finally:
        engine.dispose()


def test_0052_multiple_events_get_distinct_proof_rows(tmp_path: Path) -> None:
    migration = _load_0052()
    path = tmp_path / "multi-event.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    try:
        with engine.begin() as conn:
            conn.execute(meta_t.insert().values(key="legacy_provenance", value="clean"))
            conn.execute(
                pending_t.insert().values(
                    task_id="multi",
                    charge_key="base",
                    chat_id="c",
                    tokens=42,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            for key, tokens in (("e1", 20), ("e2", 22)):
                conn.execute(
                    event_t.insert().values(
                        task_id="multi",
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
            with Operations.context(MigrationContext.configure(conn)):
                migration.upgrade()
            proofs = {
                row.event_key: row.detail
                for row in conn.execute(
                    sa.select(proof_t).where(proof_t.c.task_id == "multi")
                ).all()
            }
            events = set(
                conn.execute(
                    sa.select(verified_event_t.c.event_key).where(
                        verified_event_t.c.task_id == "multi"
                    )
                )
                .scalars()
                .all()
            )
        assert events == {"e1", "e2"}
        assert proofs["e1"]["event"] == [20, 0, 0]
        assert proofs["e2"]["event"] == [22, 0, 0]
    finally:
        engine.dispose()


async def test_sql_cost_add_records_independent_charge_key() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        cost = SqlCost(db)
        at = datetime.now(UTC)
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=41,
            chat_id="c",
            task_id="two",
            cost_key="base",
            occurred_at=at,
        )
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=4,
            chat_id="c",
            task_id="two",
            cost_key="late:second",
            occurred_at=at + timedelta(seconds=1),
        )
        async with db.session() as s:
            charge_keys = sorted(
                (await s.execute(select(cost_t.c.charge_key))).scalars().all()
            )
        # 新写入在费用行上固化执行类别身份；独立类别不共享 base。
        assert charge_keys == ["base", "late"]
        async with db.session() as s:
            base_tokens = (
                (
                    await s.execute(
                        select(cost_t.c.tokens)
                        .where(cost_t.c.task_id == "two")
                        .where(cost_t.c.charge_key == "base")
                    )
                )
                .scalars()
                .all()
            )
        assert base_tokens == [41]
    finally:
        await db.dispose()


async def test_round_side_effect_consumption_waits_for_decision(
    tmp_path: Path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'decision.db'}")
    await db.create_all()
    try:
        callbacks = SqlCallbacks(db)
        await callbacks.add("c", content="pending", origin_round_id="r1")
        due_now = datetime.now(UTC) + timedelta(seconds=1)
        # 旧数据无决定记录时保持可见；发布 pending 后、kept/cleaned 前不可消费。
        assert [row["payload"]["content"] for row in await callbacks.due(due_now)] == [
            "pending"
        ]
        await publish_round_decision(db, "r1", "c", DECISION_PENDING)
        assert await callbacks.due(due_now) == []
        await publish_round_decision(db, "r1", "c", DECISION_CLEANED)
        assert await callbacks.due(due_now) == []

        await callbacks.add("c", content="kept", origin_round_id="r2")
        await publish_round_decision(db, "r2", "c", DECISION_KEPT)
        rows = await callbacks.due(due_now)
        assert [row["payload"]["content"] for row in rows] == ["kept"]
    finally:
        await db.dispose()


async def test_outbox_clear_never_unlinks_new_content_addressed_charge(
    tmp_path: Path,
) -> None:
    path = tmp_path / "outbox-r26.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        cost = SqlCost(db)
        outbox = tmp_path / "outbox"
        task_id = await store.create("c", "base")
        await store.finish(task_id, state="done", result="ok")
        first = Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost, outbox_dir=str(outbox)
        )
        second = Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost, outbox_dir=str(outbox)
        )
        at = datetime.now(UTC)
        assert first._write_outbox(
            "c",
            task_id,
            [{"event_key": "a", "tokens": 9, "incurred_at": at}],
            at,
            charge_key="base",
        )
        captured: list[Path] = []

        def pause_before_unlink(paths):
            captured.extend(paths)

        first._clear_outbox_paths = pause_before_unlink  # type: ignore[method-assign]
        await first.flush_pending_callbacks("c")
        assert captured and await _task_token_sum(db, task_id) == 9
        # 模拟 A 已完成摘要校验但尚未 unlink：B 完整消费旧事实并清除旧文件，
        # 再写入另一笔合法新增 4，最后 A 恢复执行旧 unlink。
        await second.flush_pending_callbacks("c")
        assert not list(outbox.glob("*.json"))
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
        for old_path in captured:
            old_path.unlink(missing_ok=True)
        delegator_mod._UNPERSISTED_PENDING.clear()
        await second.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 13
        assert not list(outbox.glob("*.json"))
    finally:
        await db.dispose()


class _HookLock:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self.armed = False
        self.released = asyncio.Event()
        self.resume = asyncio.Event()

    async def __aenter__(self) -> None:
        await self._lock.acquire()

    async def __aexit__(self, *exc: Any) -> None:
        self._lock.release()
        if self.armed:
            self.armed = False
            self.released.set()
            await self.resume.wait()


async def test_cancel_targets_initial_generation_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    old_started = asyncio.Event()
    old_release = asyncio.Event()
    new_started = asyncio.Event()
    new_release = asyncio.Event()
    new_cancelled = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        if prompt == "old":
            old_started.set()
            await old_release.wait()
            return "old"
        new_started.set()
        while not new_release.is_set():
            try:
                await new_release.wait()
            except asyncio.CancelledError:
                new_cancelled.set()
                await new_release.wait()
        return "new"

    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run)
    hook = _HookLock()
    monkeypatch.setattr(delegator, "_lock", lambda chat_id: hook)
    chat = "c"
    try:
        old_id = await delegator.start(chat, "old")
        assert old_id is not None
        await asyncio.wait_for(old_started.wait(), timeout=1)
        hook.armed = True
        cancel_task = asyncio.create_task(delegator.cancel(chat, wait=True))
        await asyncio.wait_for(hook.released.wait(), timeout=1)
        # 旧任务自然结束、busy 释放后，在旧 cancel 继续前启动新代次。
        old_release.set()
        for _ in range(200):
            if not delegator.busy(chat):
                break
            await asyncio.sleep(0.01)
        assert not delegator.busy(chat)
        new_id = await delegator.start(chat, "new")
        assert new_id is not None and new_id != old_id
        await asyncio.wait_for(new_started.wait(), timeout=1)
        hook.resume.set()
        status = await asyncio.wait_for(cancel_task, timeout=2)
        assert status in {CancelStatus.CANCELLED, CancelStatus.COMPLETED}
        await asyncio.sleep(0.05)
        assert not new_cancelled.is_set()
        row = await store.by_id(new_id)
        assert row is not None and row["state"] == "running"
        assert delegator.busy(chat) is True
    finally:
        hook.resume.set()
        old_release.set()
        new_release.set()
        with suppress(Exception):
            await db.dispose()


async def test_embedding_slow_sync_outbox_write_does_not_block_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'slow-outbox.db'}")
    await db.create_all()
    cost = SqlCost(db)
    outbox = tmp_path / "outbox"
    original = embedding_mod._write_embedding_outbox
    finished = asyncio.Event()

    def slow_write(directory: Path, payload: dict[str, Any]):
        time.sleep(1.0)
        result = original(directory, payload)
        finished.set()
        return result

    monkeypatch.setattr(embedding_mod, "_write_embedding_outbox", slow_write)
    monkeypatch.setattr(embedding_mod, "EMBEDDING_CHARGE_WAIT_SECONDS", 0.05)
    ticks = 0

    async def heartbeat() -> None:
        nonlocal ticks
        while not finished.is_set():
            ticks += 1
            await asyncio.sleep(0.005)

    try:
        hb = asyncio.create_task(heartbeat())
        begin = time.monotonic()
        await charge_embedding(cost, chat_id="c", tokens=13, calls=1, outbox_dir=outbox)
        elapsed = time.monotonic() - begin
        assert elapsed < 0.5
        assert not finished.is_set()
        assert ticks > 0
        await asyncio.wait_for(finished.wait(), timeout=3)
        await hb
        for _ in range(200):
            if await cost.used_tokens("embedding", days=30) == 13 and not list(
                outbox.glob("*.json")
            ):
                break
            await asyncio.sleep(0.01)
        assert await cost.used_tokens("embedding", days=30) == 13
        assert not list(outbox.glob("*.json"))
    finally:
        await db.dispose()


async def test_embedding_blocked_outbox_uses_fallback_and_replays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'fallback.db'}")
    await db.create_all()
    blocker = tmp_path / "blocked"
    blocker.write_text("not a directory", encoding="utf-8")
    # 连默认临时目录也落在不可建目录路径下，强制走显式路径的 sibling 后备。
    monkeypatch.setattr(embedding_mod.tempfile, "gettempdir", lambda: str(blocker))

    class RejectOnceCost(SqlCost):
        reject = True

        async def add(self, pool: str, **kwargs) -> None:
            if self.reject:
                raise RuntimeError("db rejected")
            await super().add(pool, **kwargs)

    cost = RejectOnceCost(db)
    monkeypatch.setattr(embedding_mod, "EMBEDDING_CHARGE_WAIT_SECONDS", 0.05)
    try:
        directories = embedding_mod.resolve_embedding_outbox_dirs(cost, blocker)
        assert blocker in directories
        with suppress(RuntimeError):
            await charge_embedding(
                cost, chat_id="c", tokens=13, calls=1, outbox_dir=blocker
            )
        for _ in range(100):
            if any(
                path
                for directory in directories
                if directory.is_dir()
                for path in directory.glob("*.json")
            ):
                break
            await asyncio.sleep(0.01)
        files = [
            path
            for directory in directories
            if directory.is_dir()
            for path in directory.glob("*.json")
        ]
        assert len(files) == 1
        cost.reject = False
        assert await flush_embedding_outbox(cost, outbox_dir=blocker) == 1
        assert await cost.used_tokens("embedding", days=30) == 13
        assert not [
            path
            for directory in directories
            if directory.is_dir()
            for path in directory.glob("*.json")
        ]
    finally:
        await db.dispose()


async def test_recovery_loop_exits_after_stop_even_when_cancel_swallowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0
    flushed = 0

    async def delayed_recover(
        db, audit, *, minutes: int = 0, max_pending: int | None = None
    ) -> int:
        nonlocal calls
        calls += 1
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # 模拟恢复操作吞掉取消并迟到返回。
            await release.wait()
        return 0

    async def fake_flush(cost) -> int:
        nonlocal flushed
        flushed += 1
        return 0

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
    ):
        monkeypatch.setattr(entry_mod, name, None)

    class FakeDb:
        async def dispose(self) -> None:
            return None

    monkeypatch.setattr(entry_mod, "_db", FakeDb())
    monkeypatch.setattr(entry_mod, "_audit", object())
    monkeypatch.setattr(entry_mod, "_cost", None)
    monkeypatch.setattr(
        entry_mod,
        "SETTINGS",
        SimpleNamespace(
            recovery_interval_seconds=0.001, callback_max_pending_per_chat=0
        ),
    )
    monkeypatch.setattr(entry_mod, "recover_stale", delayed_recover)
    monkeypatch.setattr(entry_mod, "flush_embedding_outbox", fake_flush)
    monkeypatch.setattr(entry_mod, "RECOVERY_STOP_WAIT_SECONDS", 0.05)
    task = asyncio.create_task(entry_mod._recovery_loop())
    monkeypatch.setattr(entry_mod, "_recovery_task", task)
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
        begin = time.monotonic()
        await asyncio.wait_for(entry_mod._stop(), timeout=1)
        assert time.monotonic() - begin < 0.5
        assert not task.done()
        release.set()
        await asyncio.wait_for(task, timeout=1)
        # 迟到恢复返回后不得再 flush 或进入下一轮数据库扫描。
        assert calls == 1
        assert flushed == 0
    finally:
        release.set()
        with suppress(BaseException):
            await asyncio.wait_for(task, timeout=1)
        entry_mod._recovery_task = None
