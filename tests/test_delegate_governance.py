import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.exc import IntegrityError

from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.callback_scan import scan
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_delegates
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def test_cancel_after_restart_uses_persisted_handle(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    task_id = await first.start("c", "a")
    assert task_id is not None
    first_task = first._tasks["c"]

    restarted = Delegator(store, calls, run)
    assert await restarted.cancel("c") == "cancelled"
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "cancelled"

    gate.set()
    await first_task
    await db.dispose()


async def test_preempt_after_restart_reads_preemptible(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    await first.start("c", "a", preemptible=True)
    first_task = first._tasks["c"]
    restarted = Delegator(store, calls, run)
    assert await restarted.preempt("c") is True

    gate.set()
    await first_task
    await db.dispose()


async def test_recover_delegates_marks_interrupted() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store = SqlDelegate(db)
    task_id = await store.create("c", "a")
    audit = MemoryAudit()
    assert await recover_delegates(db, audit) == 1
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "interrupted"
    assert audit.rows[0]["kind"] == "delegate_recovered"
    await db.dispose()


async def test_recover_delegates_keeps_active_lease(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    started, release = asyncio.Event(), asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        await release.wait()
        return "ok"

    first = Delegator(store, calls, run)
    second = Delegator(store, calls, run)
    task_id = await first.start("c", "a")
    assert task_id is not None
    try:
        await started.wait()
        assert await recover_delegates(db, MemoryAudit()) == 0
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "running"
        assert await second.start("c", "b") is None
        assert first.busy("c")
        assert not second.busy("c")
    finally:
        release.set()
        await first._tasks["c"]
        await db.dispose()


async def test_start_cost_failure_compensates_running_row() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)

    class FlakyCost:
        fail = True

        async def over(self, kind, cap):
            return False

        async def add(self, kind, **kwargs):
            if self.fail:
                self.fail = False
                raise RuntimeError("cost down")

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(store, calls, run, cost=FlakyCost())
    try:
        with pytest.raises(RuntimeError):
            await delegator.start("c", "a")
        assert not delegator.busy("c")
        assert await store.running() == []
        task_id = await delegator.start("c", "a")
        assert task_id is not None
        await delegator._tasks["c"]
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "done"
    finally:
        await db.dispose()


async def test_start_cancel_after_create_compensates_running_row() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    entered = asyncio.Event()

    class BlockingCost:
        async def over(self, kind, cap):
            return False

        async def add(self, kind, **kwargs):
            entered.set()
            await asyncio.Event().wait()

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(store, calls, run, cost=BlockingCost())
    try:
        starting = asyncio.create_task(delegator.start("c", "a"))
        await entered.wait()
        starting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await starting
        assert not delegator.busy("c")
        assert await store.running() == []
    finally:
        await db.dispose()


async def test_start_does_not_mask_unrelated_integrity_error() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)

    class BrokenStore(SqlDelegate):
        async def create(self, *args, **kwargs):
            raise IntegrityError("INSERT", {}, Exception("other constraint"))

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(BrokenStore(db), calls, run)
    try:
        with pytest.raises(IntegrityError):
            await delegator.start("c", "a")
    finally:
        await db.dispose()


async def test_callback_retry_backs_off_then_dies() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    cb = await calls.add("p:private:u", content="x")
    now = datetime.now(UTC)
    assert await calls.retry(cb, max_attempts=3, backoff_seconds=60) == 1
    due = await calls.due(now + timedelta(seconds=61))
    fire_at = due[0]["fire_at"]
    if fire_at.tzinfo is None:
        fire_at = fire_at.replace(tzinfo=UTC)
    assert due[0]["attempts"] == 1 and fire_at > now
    assert await calls.retry(cb, max_attempts=3, backoff_seconds=60) == 2
    assert await calls.retry(cb, max_attempts=3, backoff_seconds=60) == 3
    assert await calls.due(now + timedelta(hours=1)) == []
    await db.dispose()


async def test_scan_retries_then_marks_dead() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    await calls.add("p:private:u", content="x")
    audit = MemoryAudit()
    tried = []

    async def tick(chat, content, _job_id) -> bool:
        tried.append(content)
        raise RuntimeError("down")

    now = datetime.now(UTC)
    for i in range(2):
        await scan(
            calls,
            tick,
            audit,
            now=now + timedelta(seconds=i),
            is_busy=lambda _c: False,
            max_attempts=2,
            backoff_seconds=0,
        )
    assert len(tried) == 2
    assert [r["kind"] for r in audit.rows] == ["callback_dead"]
    assert audit.rows[0]["attempts"] == 2
    await db.dispose()


async def test_failed_pending_callback_retries_as_failed(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store = SqlDelegate(db)

    class FailingCalls(SqlCallbacks):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.fail_next = 1

        async def add(self, chat_id: str, **kwargs) -> str:
            if kwargs.get("session") is not None and self.fail_next:
                self.fail_next -= 1
                raise RuntimeError("callback insert down")
            return await super().add(chat_id, **kwargs)

    calls = FailingCalls(db)

    async def run(prompt: str, chat_id: str) -> str:
        raise RuntimeError("boom")

    delegator = Delegator(store, calls, run)
    try:
        task_a = await delegator.start("c1", "a")
        assert task_a is not None
        await delegator._tasks["c1"]
        await asyncio.sleep(0)
        row_a = await store.by_id(task_a)
        assert row_a is not None and row_a["state"] == "callback_pending"
        await recover_delegates(db, MemoryAudit())
        row_a = await store.by_id(task_a)
        assert row_a is not None and row_a["state"] == "failed"
        assert row_a["result"] is None

        calls.fail_next = 1
        task_b = await delegator.start("c2", "b")
        assert task_b is not None
        await delegator._tasks["c2"]
        await asyncio.sleep(0)
        row_b = await store.by_id(task_b)
        assert row_b is not None and row_b["state"] == "callback_pending"
        delivered = await delegator.flush_pending_callbacks()
        row_b = await store.by_id(task_b)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert delivered == 1
        assert row_b is not None and row_b["state"] == "failed"
        assert row_b["result"] is None
        assert len(due) == 2
        assert all("深挖失败" in r["payload"]["content"] for r in due)
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()


async def test_cross_instance_cancel_prevents_old_callback(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return f"done:{prompt}"

    first = Delegator(store, calls, run)
    second = Delegator(store, calls, run)
    try:
        task_a = await first.start("c", "task-a")
        assert task_a is not None
        first_task = first._tasks["c"]
        assert await second.cancel("c") == "cancelled"
        task_b = await second.start("c", "task-b")
        assert task_b is not None and task_b != task_a
        second_task = second._tasks["c"]
        gate.set()
        await asyncio.gather(first_task, second_task)
        await asyncio.sleep(0)
        row_a = await store.by_id(task_a)
        row_b = await store.by_id(task_b)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert row_a is not None and row_a["state"] == "cancelled"
        assert row_b is not None and row_b["state"] == "done"
        assert [r["payload"]["content"] for r in due] == ["done:task-b"]
    finally:
        gate.set()
        await db.dispose()


async def test_expired_delegate_does_not_callback_after_recovery(tmp_path) -> None:
    from sqlalchemy import update

    from dxkuma_agent.storage.tables import delegate_task as t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run_old(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "old"

    async def run_new(prompt: str, chat_id: str) -> str:
        return "new"

    first = Delegator(store, calls, run_old)
    try:
        task_a = await first.start("c", "old")
        assert task_a is not None
        first_task = first._tasks["c"]
        from dxkuma_agent.storage import delegate as delegate_store

        async with db.session() as s:
            await s.execute(
                update(t)
                .where(t.c.id == task_a)
                .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
            )
        # 模拟独立实例/已崩溃执行者：恢复端看不到本地执行登记。
        unregister = getattr(delegate_store, "unregister_delegate_execution", None)
        if unregister is not None:
            unregister(task_a)
        assert await recover_delegates(db, MemoryAudit()) == 1
        second = Delegator(store, calls, run_new)
        task_b = await second.start("c", "new")
        assert task_b is not None
        second_task = second._tasks["c"]
        gate.set()
        await asyncio.gather(first_task, second_task)
        await asyncio.sleep(0)
        row_a = await store.by_id(task_a)
        row_b = await store.by_id(task_b)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert row_a is not None and row_a["state"] == "interrupted"
        assert row_b is not None and row_b["state"] == "done"
        assert [r["payload"]["content"] for r in due] == ["new"]
    finally:
        gate.set()
        await db.dispose()


async def test_start_reclaims_expired_delegate_without_restart(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    old_id = await store.create(
        "c",
        "old",
        owner_id="dead",
        lease_until=datetime.now(UTC) - timedelta(seconds=1),
    )

    async def run(prompt: str, chat_id: str) -> str:
        return "new"

    delegator = Delegator(store, calls, run)
    try:
        new_id = await delegator.start("c", "new")
        assert new_id is not None and new_id != old_id
        await asyncio.gather(*list(delegator._tasks.values()))
        await asyncio.sleep(0)
        old = await store.by_id(old_id)
        new = await store.by_id(new_id)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert old is not None and old["state"] == "interrupted"
        assert new is not None and new["state"] == "done"
        assert [r["payload"]["content"] for r in due] == ["new"]
    finally:
        await db.dispose()


async def test_finalize_compensation_does_not_swallow_cancel(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class FailingOnceCalls(SqlCallbacks):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.failed = False

        async def add(self, chat_id: str, **kwargs) -> str:
            if not self.failed and kwargs.get("session") is not None:
                self.failed = True
                raise RuntimeError("callback insert down")
            return await super().add(chat_id, **kwargs)

    other_store = SqlDelegate(db)

    class RaceStore(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.injected = False

        async def finish(self, task_id: str, *, state: str, result, **kwargs) -> bool:
            if state == "callback_pending" and not self.injected:
                self.injected = True
                assert await other_store.request_cancel(task_id)
            return await super().finish(task_id, state=state, result=result, **kwargs)

    race_store = RaceStore(db)
    calls = FailingOnceCalls(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    first = Delegator(race_store, calls, run)
    second = Delegator(other_store, calls, run)
    try:
        task_id = await first.start("c", "a")
        assert task_id is not None
        await first._tasks["c"]
        await asyncio.sleep(0)
        await recover_delegates(db, MemoryAudit())
        await second._flush_pending_callbacks("c")
        row = await other_store.by_id(task_id)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert race_store.injected
        assert row is not None and row["state"] == "cancelled"
        assert row["result"] is None
        assert due == []
    finally:
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_renew_failure_during_cancel_cleanup_blocks_overlap(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.45)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class FailingRenew(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.renew_calls = 0

        async def renew(self, *args, **kwargs) -> bool:
            self.renew_calls += 1
            raise RuntimeError("renew down")

    store_a = FailingRenew(db)
    store_b = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started_a = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_cleanup = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await asyncio.Event().wait()
            return "a"
        except asyncio.CancelledError:
            cleanup_entered.set()
            await release_cleanup.wait()
            raise
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store_a, calls, run_a)
    second = Delegator(store_b, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        first_task = first._tasks["c"]
        await started_a.wait()
        status = await second.cancel("c", wait=False)
        assert status == "requested"
        await cleanup_entered.wait()
        await asyncio.sleep(0.6)
        assert store_a.renew_calls >= 1
        second_id = await second.start("c", "b")
        overlapped = active > 1
        release_cleanup.set()
        await first_task
        await asyncio.sleep(0)
        row_a = await store_b.by_id(task_a)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        await asyncio.sleep(0)
        row_b = await store_b.by_id(after_id)
        assert second_id is None
        assert not overlapped
        assert max_active == 1
        assert row_a is not None and row_a["state"] == "cancelled"
        assert row_b is not None and row_b["state"] == "done"
    finally:
        release_cleanup.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_cancel_requested_crashed_delegate_reclaimed_after_lease_expiry(
    tmp_path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    now = datetime.now(UTC)
    task_id = await store.create(
        "c",
        "crashed",
        owner_id="dead",
        lease_until=now + timedelta(seconds=30),
    )
    assert await store.request_cancel(task_id)
    assert await recover_delegates(db, MemoryAudit(), now=now) == 0
    later = now + timedelta(seconds=31)
    reclaimed = await store.reclaim_stale(now=later)
    row = await store.by_id(task_id)

    async def run(prompt: str, chat_id: str) -> str:
        return "new"

    delegator = Delegator(store, calls, run)
    try:
        new_id = await delegator.start("c", "new")
        assert new_id is not None
        await asyncio.gather(*list(delegator._tasks.values()))
        await asyncio.sleep(0)
        new_row = await store.by_id(new_id)
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert [r["id"] for r in reclaimed] == [task_id]
    assert row is not None and row["state"] == "interrupted"
    assert new_row is not None and new_row["state"] == "done"


async def test_renew_failure_without_cancel_request_blocks_overlap_until_stopped(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 2.0)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    request_written = asyncio.Event()
    lease_extended = asyncio.Event()

    class FailingRenew(SqlDelegate):
        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

        async def request_cancel(self, *args, **kwargs) -> bool:
            result = await super().request_cancel(*args, **kwargs)
            if result:
                request_written.set()
            return result

        async def extend_lease(self, *args, **kwargs) -> bool:
            result = await super().extend_lease(*args, **kwargs)
            if result:
                lease_extended.set()
            return result

    store_a = FailingRenew(db)
    store_b = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started_a = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_cleanup = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await asyncio.Event().wait()
            return "a"
        except asyncio.CancelledError:
            cleanup_entered.set()
            await release_cleanup.wait()
            raise
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store_a, calls, run_a)
    second = Delegator(store_b, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        first_task = first._tasks["c"]
        await started_a.wait()
        await cleanup_entered.wait()
        await asyncio.wait_for(request_written.wait(), timeout=10)
        await asyncio.wait_for(lease_extended.wait(), timeout=10)
        row = await store_b.by_id(task_a)
        assert row is not None and row["cancel_requested"]
        second_id = await second.start("c", "b")
        overlapped = active > 1
        release_cleanup.set()
        await first_task
        await asyncio.sleep(0)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        await asyncio.sleep(0)
        row_a = await store_b.by_id(task_a)
        row_b = await store_b.by_id(after_id)
        assert row is not None and row["cancel_requested"]
        assert second_id is None
        assert not overlapped
        assert max_active == 1
        assert row_a is not None and row_a["state"] == "cancelled"
        assert row_b is not None and row_b["state"] == "done"
    finally:
        release_cleanup.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_startup_recovery_does_not_reclaim_canceling_active_runner(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.45)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class FailingRenew(SqlDelegate):
        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

    store_a = FailingRenew(db)
    store_b = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started_a = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_cleanup = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await asyncio.Event().wait()
            return "a"
        except asyncio.CancelledError:
            cleanup_entered.set()
            await release_cleanup.wait()
            raise
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store_a, calls, run_a)
    second = Delegator(store_b, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        first_task = first._tasks["c"]
        await asyncio.wait_for(started_a.wait(), timeout=5.0)
        assert await second.cancel("c", wait=False) == "requested"
        await asyncio.wait_for(cleanup_entered.wait(), timeout=5.0)
        await asyncio.sleep(0.6)
        assert await recover_delegates(db, MemoryAudit()) == 0
        assert await second.start("c", "b") is None
        assert active == 1
        release_cleanup.set()
        await asyncio.wait_for(first_task, timeout=5.0)
        await asyncio.sleep(0)
        row_a = await store_b.by_id(task_a)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        await asyncio.sleep(0)
        row_b = await store_b.by_id(after_id)
        assert not max_active > 1
        assert max_active == 1
        assert row_a is not None and row_a["state"] == "cancelled"
        assert row_b is not None and row_b["state"] == "done"
    finally:
        release_cleanup.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_cross_instance_cancel_waits_for_actual_runner_stop(tmp_path) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    started_a = asyncio.Event()
    release_a = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await release_a.wait()
            return "a"
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store, calls, run_a)
    second = Delegator(store, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        first_task = first._tasks["c"]
        await started_a.wait()
        assert await second.cancel("c") == "cancelled"
        task_b = await second.start("c", "b")
        assert task_b is not None
        await asyncio.gather(*list(second._tasks.values()))
        await asyncio.sleep(0)
        assert max_active == 1
        row_a = await store.by_id(task_a)
        row_b = await store.by_id(task_b)
        assert row_a is not None and row_a["state"] == "cancelled"
        assert row_b is not None and row_b["state"] == "done"
    finally:
        release_a.set()
        await first_task
        await db.dispose()


async def test_late_stopping_runner_keeps_lease_and_blocks_overlap(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 1.0)
    monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.1)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    started_a = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_cleanup = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await asyncio.Event().wait()
            return "a"
        except asyncio.CancelledError:
            cleanup_entered.set()
            await release_cleanup.wait()
            raise
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store, calls, run_a)
    second = Delegator(store, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        first_task = first._tasks["c"]
        await started_a.wait()
        status = await second.cancel("c")
        row = await store.by_id(task_a)
        cancel_saw_running = row is not None and row["state"] == "running"
        await cleanup_entered.wait()
        await asyncio.sleep(1.15)
        second_id = await second.start("c", "b")
        if second_id is not None:
            await asyncio.sleep(0.05)
        overlapped = active > 1
        release_cleanup.set()
        await first_task
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()))
        after_id = await second.start("c", "c")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        row_a = await store.by_id(task_a)
        assert cancel_saw_running
        assert not overlapped
        assert max_active == 1
        assert status == "timeout"
        assert row_a is not None and row_a["state"] == "cancelled"
    finally:
        release_cleanup.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_historical_pending_callback_without_state_recovers_uncertain(
    tmp_path,
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.storage.tables import delegate_task as t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    async with db.session() as s:
        await s.execute(
            t.insert().values(
                id="hist",
                chat_id="c",
                prompt="p",
                state="callback_pending",
                pending_state=None,
                preemptible=False,
                cancel_requested=False,
                result="失败通知",
            )
        )
    recovered = await recover_delegates(db, MemoryAudit())
    row = await store.by_id("hist")
    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    await db.dispose()
    assert recovered == 1
    assert row is not None and row["state"] == "uncertain"
    assert [r["payload"]["content"] for r in due] == ["失败通知"]


async def test_cross_process_canceling_delegate_keeps_stop_lease_until_released(
    tmp_path,
) -> None:
    import asyncio
    import json
    import sys

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'delegate-cross.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()

    old_script = tmp_path / "old_process.py"
    old_script.write_text(
        """
import asyncio
import sys
from datetime import datetime
from pathlib import Path

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    dsn, out_dir = sys.argv[1], Path(sys.argv[2])
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    delegator_mod.DELEGATE_POLL_SECONDS = 0.02
    db = Database(dsn)
    await db.create_all()

    class FailingRenew(SqlDelegate):
        async def renew(self, *args, **kwargs):
            if (out_dir / "fail_renew").exists():
                raise RuntimeError("renew down")
            return await super().renew(*args, **kwargs)

        async def extend_lease(self, *args, **kwargs):
            ok = await super().extend_lease(*args, **kwargs)
            cutoff_file = out_dir / "cutoff"
            now = kwargs.get("now")
            if ok and now is not None and cutoff_file.exists():
                raw = cutoff_file.read_text().strip()
                if raw:
                    cutoff = datetime.fromisoformat(raw)
                    if now >= cutoff:
                        (out_dir / "stop_lease_kept").write_text("1")
            return ok

    async def run(prompt: str, chat_id: str) -> str:
        (out_dir / "old_started").write_text("1")
        try:
            await asyncio.Event().wait()
            return "old"
        except asyncio.CancelledError:
            (out_dir / "cleanup_entered").write_text("1")
            while not (out_dir / "release").exists():
                await asyncio.sleep(0.02)
            raise

    delegator = Delegator(FailingRenew(db), SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "old")
        assert task_id is not None
        (out_dir / "task_id").write_text(task_id)
        await delegator._tasks["c"]
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )
    new_script = tmp_path / "new_process.py"
    new_script.write_text(
        """
import asyncio
import json
import sys

from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_delegates
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    db = Database(sys.argv[1])
    await db.create_all()
    store = SqlDelegate(db)
    try:
        recovered = await recover_delegates(db, MemoryAudit())
        async def run(prompt: str, chat_id: str) -> str:
            return "new"
        delegator = Delegator(store, SqlCallbacks(db), run)
        new_id = await delegator.start("c", "new")
        print(json.dumps({"recovered": recovered, "new_id": new_id}))
        if delegator._tasks:
            await asyncio.gather(*delegator._tasks.values())
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )

    async def wait_file(name: str) -> None:
        for _ in range(600):
            if (tmp_path / name).exists():
                return
            await asyncio.sleep(0.02)
        raise TimeoutError(f"scheduling timeout waiting for {name}")

    async def wait_text(name: str) -> str:
        for _ in range(600):
            path = tmp_path / name
            if path.exists():
                text = path.read_text().strip()
                if text:
                    return text
            await asyncio.sleep(0.02)
        raise TimeoutError(f"scheduling timeout waiting for {name}")

    async def run_new(*args: str) -> dict:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(new_script),
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
        except TimeoutError as exc:
            raise TimeoutError("scheduling timeout waiting for new process") from exc
        assert proc.returncode == 0, stderr.decode(errors="replace")
        return json.loads(stdout.decode().strip().splitlines()[-1])

    old_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(old_script),
        dsn,
        str(tmp_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    db_parent = Database(dsn)
    store = SqlDelegate(db_parent)
    try:
        task_id = await wait_text("task_id")
        await wait_file("old_started")
        assert await store.request_cancel(task_id)
        await wait_file("cleanup_entered")
        (tmp_path / "fail_renew").write_text("1")
        row = await store.by_id(task_id)
        assert row is not None and row["lease_until"] is not None
        lease_until = row["lease_until"]
        if lease_until.tzinfo is None:
            lease_until = lease_until.replace(tzinfo=UTC)
        (tmp_path / "cutoff.tmp").write_text(lease_until.isoformat())
        (tmp_path / "cutoff.tmp").replace(tmp_path / "cutoff")
        await wait_file("stop_lease_kept")
        during = await run_new(dsn)
        assert during == {"recovered": 0, "new_id": None}
        (tmp_path / "release").write_text("1")
        try:
            _stdout, stderr = await asyncio.wait_for(old_proc.communicate(), timeout=30)
        except TimeoutError as exc:
            raise TimeoutError("scheduling timeout waiting for old process") from exc
        assert old_proc.returncode == 0, stderr.decode(errors="replace")
        after = await run_new(dsn)
        assert after["new_id"] is not None, after
    finally:
        (tmp_path / "release").write_text("1")
        if old_proc.returncode is None:
            try:
                await asyncio.wait_for(old_proc.communicate(), timeout=5)
            except TimeoutError:
                old_proc.kill()
                await old_proc.communicate()
        await db_parent.dispose()


async def test_local_active_delegate_not_reclaimed_after_lease_expired(
    tmp_path,
) -> None:
    from sqlalchemy import update

    from dxkuma_agent.storage.tables import delegate_task as t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    started = asyncio.Event()
    release = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started.set()
        try:
            await release.wait()
            return "a"
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store, calls, run_a)
    second = Delegator(store, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        await started.wait()
        async with db.session() as s:
            await s.execute(
                update(t)
                .where(t.c.id == task_a)
                .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
            )
        future = datetime.now(UTC) + timedelta(seconds=1)
        assert await store.reclaim_stale("c", now=future) == []
        assert await recover_delegates(db, MemoryAudit(), now=future) == 0
        assert await second.start("c", "b") is None
        assert active == 1
        release.set()
        await first._tasks["c"]
        await asyncio.sleep(0)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        assert max_active == 1
    finally:
        release.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_blocked_heartbeat_read_does_not_reclaim_local_runner(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 1.2)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    blocker = asyncio.Event()
    block_reads = [False]

    class BlockingRead(SqlDelegate):
        async def by_id(self, task_id: str) -> dict | None:
            if block_reads[0]:
                await blocker.wait()
            return await super().by_id(task_id)

    store_a = BlockingRead(db)
    store_b = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started_a = asyncio.Event()
    release_a = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await release_a.wait()
            return "a"
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    first = Delegator(store_a, calls, run_a)
    second = Delegator(store_b, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        await started_a.wait()
        initial = await store_b.by_id(task_a)
        assert initial is not None and initial["lease_until"] is not None
        initial_until = initial["lease_until"]
        if initial_until.tzinfo is None:
            initial_until = initial_until.replace(tzinfo=UTC)
        block_reads[0] = True
        renewed_until: datetime | None = None
        for _ in range(500):
            current = await store_b.by_id(task_a)
            assert current is not None and current["lease_until"] is not None
            candidate = current["lease_until"]
            if candidate.tzinfo is None:
                candidate = candidate.replace(tzinfo=UTC)
            if candidate > initial_until:
                renewed_until = candidate
                break
            await asyncio.sleep(0.01)
        assert renewed_until is not None
        remaining = (initial_until - datetime.now(UTC)).total_seconds()
        if remaining > 0:
            await asyncio.sleep(remaining + 0.02)
        assert await second.start("c", "b") is None
        assert active == 1
        release_a.set()
        blocker.set()
        await first._tasks["c"]
        await asyncio.sleep(0)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        assert max_active == 1
    finally:
        release_a.set()
        blocker.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_stop_request_failure_keeps_stopping_lease_for_other_process(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.storage import delegate as delegate_mod
    from dxkuma_agent.storage import delegate as delegate_store

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.45)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class FailingRenewAndStop(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.keep_past: datetime | None = None
            self.kept_past = asyncio.Event()

        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

        async def request_cancel(self, *args, **kwargs) -> bool:
            raise RuntimeError("stop write down")

        async def extend_lease(
            self, task_id, owner_id, *, lease_until, now=None
        ) -> bool:
            ok = await super().extend_lease(
                task_id, owner_id, lease_until=lease_until, now=now
            )
            at = now or datetime.now(UTC)
            if ok and self.keep_past is not None and at >= self.keep_past:
                self.kept_past.set()
            return ok

    store_a = FailingRenewAndStop(db)
    store_b = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started_a = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_cleanup = asyncio.Event()
    active = 0
    max_active = 0

    async def run_a(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        started_a.set()
        try:
            await asyncio.Event().wait()
            return "a"
        except asyncio.CancelledError:
            cleanup_entered.set()
            await release_cleanup.wait()
            raise
        finally:
            active -= 1

    async def run_b(prompt: str, chat_id: str) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            return "b"
        finally:
            active -= 1

    audit = MemoryAudit()
    first = Delegator(store_a, calls, run_a, audit=audit)
    second = Delegator(store_b, calls, run_b)
    try:
        task_a = await first.start("c", "a")
        assert task_a is not None
        store_a.keep_past = datetime.now(UTC) + timedelta(
            seconds=delegate_mod.DELEGATE_LEASE_SECONDS
        )
        await started_a.wait()
        await cleanup_entered.wait()
        # 另一个实例看不到本地登记；停止请求落库失败也不能提前放行并发资格。
        unregister = getattr(delegate_store, "unregister_delegate_execution", None)
        if unregister is not None:
            unregister(task_a)
        try:
            await asyncio.wait_for(store_a.kept_past.wait(), timeout=20)
        except TimeoutError as exc:
            raise TimeoutError(
                "scheduling timeout waiting for stop lease extension"
            ) from exc
        assert await store_b.reclaim_stale("c") == []
        assert await recover_delegates(db, audit) == 0
        assert await second.start("c", "b") is None
        assert active == 1
        release_cleanup.set()
        await first._tasks["c"]
        await asyncio.sleep(0)
        row_a = await store_b.by_id(task_a)
        after_id = await second.start("c", "b")
        assert after_id is not None
        await asyncio.gather(*list(second._tasks.values()))
        assert max_active == 1
        assert row_a is not None and row_a["state"] == "cancelled"
        assert any(row["kind"] == "delegate_stop_request_failed" for row in audit.rows)
    finally:
        release_cleanup.set()
        if first._tasks:
            await asyncio.gather(*list(first._tasks.values()), return_exceptions=True)
        if second._tasks:
            await asyncio.gather(*list(second._tasks.values()), return_exceptions=True)
        await db.dispose()


async def test_stop_request_failure_swallowed_cancel_does_not_complete_callback(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.3)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class FailingRenewAndStop(SqlDelegate):
        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

        async def request_cancel(self, *args, **kwargs) -> bool:
            raise RuntimeError("stop write down")

    started = asyncio.Event()
    cancel_seen = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancel_seen.set()
            return "partial"
        return "unexpected"

    calls = SqlCallbacks(db)
    audit = MemoryAudit()
    delegator = Delegator(FailingRenewAndStop(db), calls, run, audit=audit)
    try:
        task_id = await delegator.start("c", "a")
        assert task_id is not None
        await started.wait()
        await asyncio.wait_for(cancel_seen.wait(), timeout=5)
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await delegator._db.by_id(task_id)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None
    assert row["state"] == "cancelled"
    assert row["result"] is None
    assert due == []
    assert any(row_["kind"] == "delegate_stop_request_failed" for row_ in audit.rows)


async def test_renew_failure_sets_lost_before_blocked_extend_lease(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 1.8)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'renew-fail-cancel.db'}")
    await db.create_all()

    class RenewFalseExtendBlocks(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.extend_entered = asyncio.Event()
            self.release_extend = asyncio.Event()

        async def renew(self, *args, **kwargs) -> bool:
            return False

        async def extend_lease(self, *args, **kwargs) -> bool:
            self.extend_entered.set()
            await self.release_extend.wait()
            return True

    started = asyncio.Event()
    cancel_seen = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancel_seen.set()
            raise
        return "unexpected"

    store = RenewFalseExtendBlocks(db)
    delegator = Delegator(store, SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "a")
        assert task_id is not None
        await started.wait()
        await asyncio.wait_for(store.extend_entered.wait(), timeout=5)
        try:
            await asyncio.wait_for(cancel_seen.wait(), timeout=0.6)
        except TimeoutError:
            pytest.fail("普通续租失败后仍等待阻塞的备用续租，未立即取消本地执行器")
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
    finally:
        store.release_extend.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert cancel_seen.is_set()
    row = await delegator._db.by_id(task_id)
    assert row is not None and row["state"] == "cancelled"


async def test_delegate_completion_and_recovery_respect_callback_limit(
    tmp_path,
) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import delegate_task as t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    reminder_id = await calls.add(
        "c",
        content="reminder",
        source="reminder",
        fire_at=datetime.now(UTC) + timedelta(hours=1),
    )

    async def run(prompt: str, chat_id: str) -> str:
        return "done"

    import inspect

    if "callback_max_pending" in inspect.signature(Delegator).parameters:
        delegator = Delegator(store, calls, run, callback_max_pending=1)
    else:
        delegator = Delegator(store, calls, run)
    try:
        task_id = await delegator.start("c", "a")
        assert task_id is not None
        await delegator._tasks["c"]
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(cb_t.c.id, cb_t.c.kind, cb_t.c.state).where(
                        cb_t.c.chat_id == "c"
                    )
                )
            ).all()
        assert [(row[1], row[2]) for row in rows if row[0] == reminder_id] == [
            ("reminder", "cancelled")
        ]
        pending = [row for row in rows if row[2] == "pending"]
        assert [row[1] for row in pending] == ["task_completion"]

        await calls.add(
            "c2",
            content="reminder-2",
            source="reminder",
            fire_at=datetime.now(UTC) + timedelta(hours=1),
        )
        async with db.session() as s:
            await s.execute(
                t.insert().values(
                    id="pending-cb",
                    chat_id="c2",
                    prompt="p",
                    state="callback_pending",
                    pending_state="done",
                    preemptible=False,
                    cancel_requested=False,
                    result="恢复结果",
                )
            )
        if "max_pending" in inspect.signature(recover_delegates).parameters:
            recovered = await recover_delegates(db, MemoryAudit(), max_pending=1)
        else:
            recovered = await recover_delegates(db, MemoryAudit())
        assert recovered == 1
        async with db.session() as s:
            c2_rows = (
                await s.execute(
                    select(cb_t.c.kind, cb_t.c.state).where(cb_t.c.chat_id == "c2")
                )
            ).all()
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert sorted((row[0], row[1]) for row in c2_rows) == [
        ("reminder", "cancelled"),
        ("task_completion", "pending"),
    ]


async def test_reminder_cannot_displace_pending_delegate_completion(
    tmp_path,
) -> None:
    from sqlalchemy import select, update

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'callback-priority.db'}")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    future = datetime.now(UTC) + timedelta(hours=1)

    async def run(prompt: str, chat_id: str) -> str:
        return "完成"

    delegator = Delegator(store, calls, run, callback_max_pending=1)
    try:
        await calls.add(
            "c1",
            content="早先提醒",
            source="reminder",
            fire_at=future,
        )
        task_id = await delegator.start("c1", "任务")
        assert task_id is not None
        await delegator._tasks["c1"]
        async with db.session() as s:
            first_rows = (
                await s.execute(
                    select(cb_t.c.kind, cb_t.c.state).where(cb_t.c.chat_id == "c1")
                )
            ).all()
        assert sorted(first_rows) == [
            ("reminder", "cancelled"),
            ("task_completion", "pending"),
        ]
        rejected = await calls.add_capped(
            "c1",
            content="迟到提醒",
            source="reminder",
            max_pending=1,
            fire_at=future,
        )
        async with db.session() as s:
            after_rows = (
                await s.execute(
                    select(cb_t.c.payload, cb_t.c.kind, cb_t.c.state).where(
                        cb_t.c.chat_id == "c1"
                    )
                )
            ).all()
        assert sorted((kind, state) for _payload, kind, state in after_rows) == [
            ("reminder", "cancelled"),
            ("task_completion", "pending"),
        ]
        assert all(
            payload["content"] != "迟到提醒" for payload, _kind, _state in after_rows
        )
        assert rejected is None

        r1 = await calls.add("c3", content="r1", source="reminder", fire_at=future)
        r2 = await calls.add("c3", content="r2", source="reminder", fire_at=future)
        completion = await calls.add(
            "c3", content="完成", source="task_completion", fire_at=future
        )
        base = datetime(2026, 1, 1, tzinfo=UTC)
        async with db.transaction() as s:
            await s.execute(update(cb_t).where(cb_t.c.id == r1).values(created_at=base))
            await s.execute(
                update(cb_t)
                .where(cb_t.c.id == r2)
                .values(created_at=base + timedelta(seconds=1))
            )
            await s.execute(
                update(cb_t)
                .where(cb_t.c.id == completion)
                .values(created_at=base + timedelta(seconds=2))
            )
        admitted = await calls.add_capped(
            "c3",
            content="r3",
            source="reminder",
            max_pending=3,
            fire_at=future,
        )
        assert admitted is not None
        async with db.session() as s:
            c3_rows = (
                await s.execute(
                    select(cb_t.c.id, cb_t.c.kind, cb_t.c.state).where(
                        cb_t.c.chat_id == "c3"
                    )
                )
            ).all()
        states = {row_id: state for row_id, _kind, state in c3_rows}
        assert states[r1] == "cancelled"
        assert states[r2] == "pending"
        assert states[completion] == "pending"
        assert states[admitted] == "pending"
        assert sum(1 for _row_id, _kind, state in c3_rows if state == "pending") == 3

        completions = []
        for i in range(3):
            callback_id = await calls.add_capped(
                "c4",
                content=f"done-{i}",
                source="task_completion",
                max_pending=3,
                fire_at=future,
            )
            assert callback_id is not None
            completions.append(callback_id)
        rejected_full = await calls.add_capped(
            "c4",
            content="late",
            source="reminder",
            max_pending=3,
            fire_at=future,
        )
        async with db.session() as s:
            c4_rows = (
                await s.execute(
                    select(cb_t.c.id, cb_t.c.state).where(cb_t.c.chat_id == "c4")
                )
            ).all()
        assert rejected_full is None
        assert sorted(c4_rows) == sorted(
            (callback_id, "pending") for callback_id in completions
        )
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()


async def test_callback_trim_evicts_lowest_priority_oldest_within_source(
    tmp_path,
) -> None:
    from sqlalchemy import select, update

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'callback-trim-priority.db'}")
    await db.create_all()
    calls = SqlCallbacks(db)
    future = datetime.now(UTC) + timedelta(hours=1)
    base = datetime(2026, 1, 1, tzinfo=UTC)

    async def seed(chat_id: str, entries: list[tuple[str, str]]) -> dict[str, str]:
        ids: dict[str, str] = {}
        for index, (content, source) in enumerate(entries):
            callback_id = await calls.add(
                chat_id, content=content, source=source, fire_at=future
            )
            ids[content] = callback_id
            async with db.transaction() as s:
                await s.execute(
                    update(cb_t)
                    .where(cb_t.c.id == callback_id)
                    .values(created_at=base + timedelta(seconds=index))
                )
        return ids

    async def states(chat_id: str) -> dict[str, str]:
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(cb_t.c.payload, cb_t.c.state).where(
                        cb_t.c.chat_id == chat_id
                    )
                )
            ).all()
        return {payload["content"]: state for payload, state in rows}

    try:
        await seed(
            "mixed-old-completion-first",
            [("old", "task_completion"), ("rem", "reminder")],
        )
        admitted = await calls.add_capped(
            "mixed-old-completion-first",
            content="new",
            source="task_completion",
            max_pending=2,
            fire_at=future,
        )
        assert admitted is not None
        assert await states("mixed-old-completion-first") == {
            "old": "pending",
            "rem": "cancelled",
            "new": "pending",
        }

        await seed(
            "mixed-old-reminder-first",
            [("old-rem", "reminder"), ("old-done", "task_completion")],
        )
        admitted = await calls.add_capped(
            "mixed-old-reminder-first",
            content="new-done",
            source="task_completion",
            max_pending=2,
            fire_at=future,
        )
        assert admitted is not None
        assert await states("mixed-old-reminder-first") == {
            "old-rem": "cancelled",
            "old-done": "pending",
            "new-done": "pending",
        }

        await seed(
            "all-completions",
            [("done-1", "task_completion"), ("done-2", "task_completion")],
        )
        admitted = await calls.add_capped(
            "all-completions",
            content="done-3",
            source="task_completion",
            max_pending=2,
            fire_at=future,
        )
        assert admitted is not None
        assert await states("all-completions") == {
            "done-1": "cancelled",
            "done-2": "pending",
            "done-3": "pending",
        }

        await seed(
            "reminder-incoming-mixed",
            [("old-done", "task_completion"), ("old-rem", "reminder")],
        )
        admitted = await calls.add_capped(
            "reminder-incoming-mixed",
            content="new-rem",
            source="reminder",
            max_pending=2,
            fire_at=future,
        )
        assert admitted is not None
        assert await states("reminder-incoming-mixed") == {
            "old-done": "pending",
            "old-rem": "cancelled",
            "new-rem": "pending",
        }

        await seed(
            "reminder-rejected-by-completions",
            [("done-1", "task_completion"), ("done-2", "task_completion")],
        )
        rejected = await calls.add_capped(
            "reminder-rejected-by-completions",
            content="late-rem",
            source="reminder",
            max_pending=2,
            fire_at=future,
        )
        assert rejected is None
        assert await states("reminder-rejected-by-completions") == {
            "done-1": "pending",
            "done-2": "pending",
        }
    finally:
        await db.dispose()


async def test_cross_process_all_lease_failures_isolate_stale_execution(
    tmp_path,
) -> None:
    import json
    import sys

    from sqlalchemy import select

    from dxkuma_agent.storage.tables import callback as cb_t

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'delegate-all-fail.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()

    old_script = tmp_path / "old_all_fail.py"
    old_script.write_text(
        """
import asyncio
import sys
from pathlib import Path

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    dsn, out_dir = sys.argv[1], Path(sys.argv[2])
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    delegator_mod.DELEGATE_POLL_SECONDS = 0.02
    db = Database(dsn)
    await db.create_all()

    class FailingAll(SqlDelegate):
        async def renew(self, *args, **kwargs):
            if (out_dir / "fail_renew").exists():
                raise RuntimeError("renew down")
            return await super().renew(*args, **kwargs)

        async def extend_lease(self, *args, **kwargs):
            if (out_dir / "fail_extend").exists():
                raise RuntimeError("extend down")
            return await super().extend_lease(*args, **kwargs)

        async def request_cancel(self, *args, **kwargs):
            if (out_dir / "fail_stop").exists():
                raise RuntimeError("stop write down")
            return await super().request_cancel(*args, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        generation = getattr(
            delegator_mod, "current_delegate_generation", lambda: None
        )()
        (out_dir / "old_generation").write_text(generation or "")
        (out_dir / "old_started").write_text("1")
        try:
            await asyncio.Event().wait()
            return "unexpected"
        except asyncio.CancelledError:
            (out_dir / "cleanup_entered").write_text("1")
            while not (out_dir / "release").exists():
                await asyncio.sleep(0.02)
            return "old-partial"

    delegator = Delegator(FailingAll(db), SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "old")
        assert task_id is not None
        (out_dir / "task_id").write_text(task_id)
        await delegator._tasks["c"]
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )
    new_script = tmp_path / "new_all_fail.py"
    new_script.write_text(
        """
import asyncio
import json
import sys

from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_delegates
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    db = Database(sys.argv[1])
    await db.create_all()
    store = SqlDelegate(db)
    try:
        recovered = await recover_delegates(db, MemoryAudit())
        seen = {"generation": None}

        async def run(prompt: str, chat_id: str) -> str:
            seen["generation"] = getattr(
                delegator_mod, "current_delegate_generation", lambda: None
            )()
            return "new"

        delegator = Delegator(store, SqlCallbacks(db), run)
        new_id = await delegator.start("c", "new")
        if delegator._tasks:
            await asyncio.gather(*delegator._tasks.values())
        print(
            json.dumps(
                {
                    "recovered": recovered,
                    "new_id": new_id,
                    "generation": seen["generation"],
                }
            )
        )
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )

    async def wait_file(name: str) -> None:
        for _ in range(600):
            if (tmp_path / name).exists():
                return
            await asyncio.sleep(0.02)
        raise AssertionError(f"missing {name}")

    async def wait_text(name: str) -> str:
        for _ in range(600):
            path = tmp_path / name
            if path.exists():
                text = path.read_text().strip()
                if text:
                    return text
            await asyncio.sleep(0.02)
        raise AssertionError(f"missing {name}")

    async def run_new() -> dict:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(new_script),
            dsn,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=20)
        assert proc.returncode == 0, stderr.decode(errors="replace")
        return json.loads(stdout.decode().strip().splitlines()[-1])

    old_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(old_script),
        dsn,
        str(tmp_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    db_parent = Database(dsn)
    store = SqlDelegate(db_parent)
    try:
        task_id = await wait_text("task_id")
        await wait_file("old_started")
        for name in ("fail_renew", "fail_extend", "fail_stop"):
            (tmp_path / name).write_text("1")
        assert await store.request_cancel(task_id)
        await wait_file("cleanup_entered")
        for _ in range(600):
            stale = await store.stale_running(datetime.now(UTC))
            if any(row["id"] == task_id for row in stale):
                break
            await asyncio.sleep(0.02)
        else:
            raise TimeoutError("old lease did not expire")
        assert not (tmp_path / "release").exists()
        during = await run_new()
        assert during["recovered"] == 1
        assert during["new_id"] is not None
        assert during["new_id"] != task_id
        assert during["generation"] == during["new_id"]
        assert old_proc.returncode is None
        (tmp_path / "release").write_text("1")
        _stdout, stderr = await asyncio.wait_for(old_proc.communicate(), timeout=20)
        assert old_proc.returncode == 0, stderr.decode(errors="replace")
        old_generation = (tmp_path / "old_generation").read_text()
        old_row = await store.by_id(task_id)
        async with db_parent.session() as s:
            callbacks = [
                dict(row)
                for row in (
                    await s.execute(select(cb_t.c.payload).where(cb_t.c.chat_id == "c"))
                )
                .mappings()
                .all()
            ]
    finally:
        (tmp_path / "release").write_text("1")
        if old_proc.returncode is None:
            try:
                await asyncio.wait_for(old_proc.communicate(), timeout=5)
            except TimeoutError:
                old_proc.kill()
                await old_proc.communicate()
        await db_parent.dispose()
    assert old_generation == task_id
    assert old_row is not None and old_row["state"] == "interrupted"
    assert old_row["result"] is None
    assert during["new_id"] is not None
    payloads = [
        (item["payload"].get("content"), item["payload"].get("execution_generation"))
        for item in callbacks
    ]
    assert payloads == [("new", during["new_id"])]


async def test_cross_process_killed_delegate_reclaimed_after_lease_expiry(
    tmp_path,
) -> None:
    import json
    import sys

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'delegate-killed.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()

    old_script = tmp_path / "old_killed.py"
    old_script.write_text(
        """
import asyncio
import sys
from pathlib import Path

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    dsn, out_dir = sys.argv[1], Path(sys.argv[2])
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    delegator_mod.DELEGATE_POLL_SECONDS = 0.02
    db = Database(dsn)
    await db.create_all()

    async def run(prompt: str, chat_id: str) -> str:
        (out_dir / "old_started").write_text("1")
        await asyncio.Event().wait()
        return "old"

    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "old")
        assert task_id is not None
        (out_dir / "task_id").write_text(task_id)
        await delegator._tasks["c"]
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )
    new_script = tmp_path / "new_killed.py"
    new_script.write_text(
        """
import asyncio
import json
import sys

from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_delegates
from dxkuma_agent.storage import delegate as delegate_mod
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def main() -> None:
    delegate_mod.DELEGATE_LEASE_SECONDS = 0.45
    db = Database(sys.argv[1])
    await db.create_all()
    store = SqlDelegate(db)
    try:
        recovered = await recover_delegates(db, MemoryAudit())

        async def run(prompt: str, chat_id: str) -> str:
            return "new"

        delegator = Delegator(store, SqlCallbacks(db), run)
        new_id = await delegator.start("c", "new")
        if delegator._tasks:
            await asyncio.gather(*delegator._tasks.values())
        print(json.dumps({"recovered": recovered, "new_id": new_id}))
    finally:
        await db.dispose()


asyncio.run(main())
""".lstrip(),
        encoding="utf-8",
    )

    async def wait_file(name: str) -> None:
        for _ in range(600):
            if (tmp_path / name).exists():
                return
            await asyncio.sleep(0.02)
        raise AssertionError(f"missing {name}")

    async def wait_text(name: str) -> str:
        for _ in range(600):
            path = tmp_path / name
            if path.exists():
                text = path.read_text().strip()
                if text:
                    return text
            await asyncio.sleep(0.02)
        raise AssertionError(f"missing {name}")

    old_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(old_script),
        dsn,
        str(tmp_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    db_parent = Database(dsn)
    store = SqlDelegate(db_parent)
    try:
        task_id = await wait_text("task_id")
        await wait_file("old_started")
        old_proc.kill()
        await asyncio.wait_for(old_proc.wait(), timeout=10)
        for _ in range(600):
            stale = await store.stale_running(datetime.now(UTC))
            if any(row["id"] == task_id for row in stale):
                break
            await asyncio.sleep(0.02)
        else:
            raise TimeoutError("killed task lease did not expire")
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(new_script),
            dsn,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=20)
        assert proc.returncode == 0, stderr.decode(errors="replace")
        result = json.loads(stdout.decode().strip().splitlines()[-1])
        old_row = await store.by_id(task_id)
    finally:
        if old_proc.returncode is None:
            old_proc.kill()
            await old_proc.communicate()
        await db_parent.dispose()
    assert result["recovered"] == 1
    assert result["new_id"] is not None
    assert result["new_id"] != task_id
    assert old_row is not None and old_row["state"] == "interrupted"


async def test_stop_during_cost_accounting_does_not_complete_callback(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 2.0)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()

    class BlockingStop(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.stop_entered = asyncio.Event()
            self.stop_release = asyncio.Event()

        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

        async def request_cancel(self, *args, **kwargs) -> bool:
            self.stop_entered.set()
            await self.stop_release.wait()
            raise RuntimeError("stop write down")

    class BlockingCost:
        def __init__(self) -> None:
            self.entered = asyncio.Event()
            self.release = asyncio.Event()
            self.calls: list[tuple] = []

        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs) -> None:
            self.calls.append((pool, kwargs))
            if kwargs.get("tokens"):
                self.entered.set()
                await self.release.wait()

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("partial", 42)

    store = BlockingStop(db)
    calls = SqlCallbacks(db)
    cost = BlockingCost()
    audit = MemoryAudit()
    delegator = Delegator(store, calls, run, cost=cost, audit=audit)
    task = None
    try:
        task_id = await delegator.start("c", "a")
        assert task_id is not None
        task = delegator._tasks["c"]
        try:
            await asyncio.wait_for(cost.entered.wait(), timeout=5)
            await asyncio.wait_for(store.stop_entered.wait(), timeout=5)
        except TimeoutError as exc:
            raise TimeoutError("scheduling timeout waiting for stop") from exc
        cost.release.set()
        for _ in range(500):
            row = await SqlDelegate(db).by_id(task_id)
            if row is not None and row["state"] != "running":
                break
            await asyncio.sleep(0.01)
        else:
            raise TimeoutError("scheduling timeout waiting for finalize")
        store.stop_release.set()
        try:
            await asyncio.wait_for(task, timeout=5)
        except TimeoutError as exc:
            raise TimeoutError("scheduling timeout waiting for task") from exc
        row = await SqlDelegate(db).by_id(task_id)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    finally:
        cost.release.set()
        store.stop_release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None
    assert row["state"] == "cancelled"
    assert row["result"] is None
    assert due == []
    assert any(call[1].get("tokens") == 42 for call in cost.calls)


async def test_lost_lease_cancels_local_runner_before_stop_request_finishes(
    monkeypatch, tmp_path
) -> None:
    from sqlalchemy import update

    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 2.0)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.01)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'lost-cancel.db'}")
    await db.create_all()

    class BlockingStop(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.stop_entered = asyncio.Event()
            self.stop_release = asyncio.Event()

        async def request_cancel(self, *args, **kwargs) -> bool:
            self.stop_entered.set()
            await self.stop_release.wait()
            return False

    runner_started = asyncio.Event()
    runner_cancelled = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        runner_started.set()
        try:
            await asyncio.Event().wait()
            return "unexpected"
        except asyncio.CancelledError:
            runner_cancelled.set()
            raise

    store = BlockingStop(db)
    delegator = Delegator(store, SqlCallbacks(db), run)
    task = None
    try:
        task_id = await delegator.start("c", "lost")
        assert task_id is not None
        task = delegator._tasks["c"]
        await asyncio.wait_for(runner_started.wait(), timeout=5)
        async with db.transaction() as s:
            await s.execute(
                update(dt_t)
                .where(dt_t.c.id == task_id)
                .values(owner_id="other-instance")
            )
        await asyncio.wait_for(store.stop_entered.wait(), timeout=5)
        for _ in range(50):
            await asyncio.sleep(0)
        assert runner_cancelled.is_set()
        store.stop_release.set()
        await asyncio.wait_for(task, timeout=5)
    finally:
        store.stop_release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()


async def test_delegate_cancel_records_runner_tokens_with_task_id(tmp_path) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-cancel.db'}")
    await db.create_all()
    started = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
            return "unexpected"
        except asyncio.CancelledError as exc:
            vars(exc).update(tokens=17, cache_read=3, cache_creation=2)
            raise

    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=5)
        status = await delegator.cancel("c")
        row = await SqlDelegate(db).by_id(task_id)
        used = await cost.used_tokens("delegate")
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (await s.execute(select(cost_t))).mappings().all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert status == "cancelled"
    assert row is not None and row["state"] == "cancelled"
    assert used == 17
    assert len(rows) == 2
    assert all(item.get("task_id") == task_id for item in rows)
    assert all(item["chat_id"] == "c" for item in rows)
    usage = [item for item in rows if item["tokens"]]
    assert len(usage) == 1
    assert (usage[0]["tokens"], usage[0]["cache_read_tokens"]) == (17, 3)
    assert usage[0]["cache_creation_tokens"] == 2


async def test_delegate_cancel_late_result_charges_missing_usage(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-late-cancel.db'}")
    await db.create_all()
    created = asyncio.Event()
    after_message = asyncio.Event()
    release = asyncio.Event()

    class FakeMessage:
        def __init__(self, usage: dict[str, int]) -> None:
            self.usage = usage
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage({"input_tokens": 6})
                after_message.set()
                await release.wait()
                yield FakeMessage({"input_tokens": 9})

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_READER_CANCEL_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 1.0, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), runner, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(created.wait(), timeout=5)
        await asyncio.wait_for(after_message.wait(), timeout=5)
        for _ in range(5):
            await asyncio.sleep(0)
        status = await delegator.cancel("c")
        assert status == "cancelled"
        assert await cost.used_tokens("delegate") == 6
        release.set()
        for _ in range(200):
            if await cost.used_tokens("delegate") == 15:
                break
            await asyncio.sleep(0.01)
        used = await cost.used_tokens("delegate")
        pending = list(getattr(delegator, "_late_tasks", ()))
        if pending:
            await asyncio.wait_for(asyncio.gather(*pending), timeout=5)
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        late_tasks = list(getattr(delegator, "_late_tasks", ()))
        if late_tasks:
            await asyncio.gather(*late_tasks, return_exceptions=True)
        await db.dispose()
    assert status == "cancelled"
    assert used == 15


async def test_delegate_cancel_abandoned_query_charges_late_result(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-abandoned-query.db'}")
    await db.create_all()
    started = asyncio.Event()
    block = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            pass

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            started.set()
            try:
                await block.wait()
            except asyncio.CancelledError:
                await block.wait()

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_READER_CANCEL_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 1.0, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), runner, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=5)
        status = await delegator.cancel("c")
        assert status == "cancelled"
        block.set()
        pending = list(getattr(delegator, "_late_tasks", ()))
        assert pending
        await asyncio.wait_for(asyncio.gather(*pending), timeout=5)
        used = await cost.used_tokens("delegate")
    finally:
        block.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        late_tasks = list(getattr(delegator, "_late_tasks", ()))
        if late_tasks:
            await asyncio.gather(*late_tasks, return_exceptions=True)
        await db.dispose()
    assert status == "cancelled"
    assert used == 42


async def test_delegate_stop_after_result_records_tokens_with_task_id(
    monkeypatch, tmp_path
) -> None:
    from sqlalchemy import select

    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage import delegate as delegate_mod
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.3)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.02)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-stop.db'}")
    await db.create_all()

    class FailingRenewAndStop(SqlDelegate):
        async def renew(self, *args, **kwargs) -> bool:
            raise RuntimeError("renew down")

        async def request_cancel(self, *args, **kwargs) -> bool:
            raise RuntimeError("stop write down")

    started = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return RunText("partial", 23)
        return "unexpected"

    cost = SqlCost(db)
    delegator = Delegator(FailingRenewAndStop(db), SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=5)
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await SqlDelegate(db).by_id(task_id)
        used = await cost.used_tokens("delegate")
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (await s.execute(select(cost_t))).mappings().all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "cancelled"
    assert used == 23
    assert len(rows) == 2
    assert all(item.get("task_id") == task_id for item in rows)
    usage = [item for item in rows if item["tokens"]]
    assert len(usage) == 1
    assert usage[0]["tokens"] == 23


async def test_delegate_cost_write_failure_is_audited_and_recovered(tmp_path) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-fail.db'}")
    await db.create_all()

    class FailingTokenCost(SqlCost):
        fail = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and self.fail:
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    audit = MemoryAudit()
    cost = FailingTokenCost(db)
    delegator = Delegator(
        SqlDelegate(db), SqlCallbacks(db), run, cost=cost, audit=audit
    )
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await SqlDelegate(db).by_id(task_id)
        used = await cost.used_tokens("delegate")
        failures = [
            item for item in audit.rows if item["kind"] == "delegate_cost_failed"
        ]
        await asyncio.sleep(0)
        cost.fail = False
        delivered = await delegator.flush_pending_callbacks("c")
        recovered = await SqlDelegate(db).by_id(task_id)
        used_after = await cost.used_tokens("delegate")
        due = await SqlCallbacks(db).due(datetime.now(UTC) + timedelta(seconds=1))
        async with db.session() as s:
            from sqlalchemy import select

            from dxkuma_agent.storage.tables import cost as cost_t

            cost_rows = [
                dict(item)
                for item in (await s.execute(select(cost_t))).mappings().all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "callback_pending"
    assert row["pending_state"] == "done"
    assert row["result"] == "ok"
    assert (row["cost_tokens"], row["cost_cache_read"], row["cost_cache_creation"]) == (
        42,
        5,
        3,
    )
    assert used == 0
    assert len(failures) == 1
    assert failures[0]["task_id"] == task_id
    assert failures[0]["chat_id"] == "c"
    assert failures[0]["tokens"] == 42
    assert failures[0]["cache_read"] == 5
    assert failures[0]["cache_creation"] == 3
    assert failures[0]["error_type"] == "RuntimeError"
    assert "cost db down" not in failures[0].values()
    assert delivered == 1
    assert recovered is not None and recovered["state"] == "done"
    assert recovered["pending_state"] is None
    assert recovered["result"] == "ok"
    assert (
        recovered["cost_tokens"],
        recovered["cost_cache_read"],
        recovered["cost_cache_creation"],
    ) == (None, None, None)
    assert used_after == 42
    usage_rows = [item for item in cost_rows if item["tokens"]]
    assert len(usage_rows) == 1
    assert usage_rows[0]["task_id"] == task_id
    assert usage_rows[0]["tokens"] == 42
    assert usage_rows[0]["cache_read_tokens"] == 5
    assert usage_rows[0]["cache_creation_tokens"] == 3
    assert [item["payload"]["content"] for item in due] == ["ok"]


async def test_delegate_cost_and_audit_failure_still_persists_pending_usage(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-audit-fail.db'}")
    await db.create_all()

    class FailingAudit:
        async def write(self, kind: str, **fields) -> None:
            raise RuntimeError("audit db down")

    class FailingTokenCost(SqlCost):
        fail = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and self.fail:
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 17, cache_read=2, cache_creation=1)

    cost = FailingTokenCost(db)
    delegator = Delegator(
        SqlDelegate(db), SqlCallbacks(db), run, cost=cost, audit=FailingAudit()
    )
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        await asyncio.sleep(0)
        row = await SqlDelegate(db).by_id(task_id)
        used = await cost.used_tokens("delegate")
        cost.fail = False
        delivered = await delegator.flush_pending_callbacks()
        recovered = await SqlDelegate(db).by_id(task_id)
        used_after = await cost.used_tokens("delegate")
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "callback_pending"
    assert (
        row["cost_tokens"],
        row["cost_cache_read"],
        row["cost_cache_creation"],
    ) == (17, 2, 1)
    assert used == 0
    assert delivered == 1
    assert recovered is not None and recovered["state"] == "done"
    assert (
        recovered["cost_tokens"],
        recovered["cost_cache_read"],
        recovered["cost_cache_creation"],
    ) == (None, None, None)
    assert used_after == 17


async def test_cleanup_preserves_callback_pending_delegate_result(tmp_path) -> None:
    from sqlalchemy import update

    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cleanup.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    now = datetime.now(UTC)
    pending_id = await store.create("c1", "后台任务")
    assert await store.finish(
        pending_id,
        state="callback_pending",
        result="待回投结果",
        pending_state="done",
    )
    done_id = await store.create("c2", "后台任务")
    assert await store.finish(done_id, state="done", result="已回投")
    async with db.session() as s:
        await s.execute(
            update(dt_t)
            .where(dt_t.c.id.in_((pending_id, done_id)))
            .values(created_at=now - timedelta(days=40))
        )
    try:
        await cleanup(db, NoopVectors(), days=30)
        pending = await store.by_id(pending_id)
        done = await store.by_id(done_id)
    finally:
        await db.dispose()
    assert pending is not None
    assert pending["state"] == "callback_pending"
    assert pending["pending_state"] == "done"
    assert pending["result"] == "待回投结果"
    assert done is None


async def test_inflight_delegate_after_forget_has_no_callback(tmp_path) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-forget.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    calls = SqlCallbacks(db)
    started = asyncio.Event()
    release = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        await release.wait()
        return "旧结果"

    delegator = Delegator(store, calls, run)
    try:
        task_id = await delegator.start("c", "旧任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=5)
        await forget_chat(db, NoopVectors(), "c")
        release.set()
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        row = await store.by_id(task_id)
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert due == []
    assert row is None


async def test_delegate_done_cost_records_task_id(tmp_path) -> None:
    from sqlalchemy import select

    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-done.db'}")
    await db.create_all()

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("完成", 9)

    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await delegator._tasks["c"]
        used = await cost.used_tokens("delegate")
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (await s.execute(select(cost_t))).mappings().all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert used == 9
    assert len(rows) == 2
    assert all(item.get("task_id") == task_id for item in rows)


async def test_remote_cancel_is_consumed_while_heartbeat_read_blocks_and_swallows(
    monkeypatch, tmp_path
) -> None:
    import time

    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage import delegate as delegate_mod

    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 1.0)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.01)
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cancel-blocked.db'}")
    await db.create_all()

    blocker = asyncio.Event()
    reading = asyncio.Event()
    block_reads = [False]

    class BlockingRead(SqlDelegate):
        async def by_id(self, task_id: str) -> dict | None:
            if block_reads[0]:
                reading.set()
                try:
                    await blocker.wait()
                except asyncio.CancelledError:
                    await blocker.wait()
            return await super().by_id(task_id)

    store_a = BlockingRead(db)
    store_b = SqlDelegate(db)
    started = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        await asyncio.Event().wait()
        return "unreachable"

    first = Delegator(store_a, SqlCallbacks(db), run)
    try:
        task_id = await first.start("c", "a")
        assert task_id is not None
        block_reads[0] = True
        local_task = first._tasks["c"]
        await asyncio.wait_for(started.wait(), timeout=5)
        await asyncio.wait_for(reading.wait(), timeout=5)
        assert await store_b.request_cancel(task_id) is True
        assert (
            await store_b.renew(
                task_id,
                first._instance_id,
                lease_until=datetime.now(UTC) + timedelta(seconds=1),
            )
            is False
        )
        started_at = time.monotonic()
        row = await store_b.by_id(task_id)
        while (
            row is not None
            and row["state"] == "running"
            and time.monotonic() - started_at < 2.0
        ):
            await asyncio.sleep(0.01)
            row = await store_b.by_id(task_id)
        elapsed = time.monotonic() - started_at
        await asyncio.wait_for(local_task, timeout=3.0)
    finally:
        release = blocker
        release.set()
        if first._tasks:
            await asyncio.wait_for(
                asyncio.gather(*list(first._tasks.values()), return_exceptions=True),
                timeout=5,
            )
        await db.dispose()
    assert elapsed < 1.5
    assert row is not None and row["state"] == "cancelled"


async def test_delegate_late_result_during_initial_cost_charge_charges_delta(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-race.db'}")
    await db.create_all()
    created = asyncio.Event()
    after_message = asyncio.Event()
    release_result = asyncio.Event()
    charging = asyncio.Event()
    release_charge = asyncio.Event()

    class FakeMessage:
        def __init__(self, usage: dict[str, int]) -> None:
            self.usage = usage
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage({"input_tokens": 6})
                after_message.set()
                await release_result.wait()
                yield FakeMessage({"input_tokens": 9})

            return stream()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if pool == "delegate" and kwargs.get("tokens"):
                charging.set()
                await release_charge.wait()
            await super().add(pool, **kwargs)

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.04, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.04, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_READER_CANCEL_TIMEOUT", 0.04, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 1.0, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    cost = BlockingCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), runner, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(created.wait(), timeout=5)
        await asyncio.wait_for(after_message.wait(), timeout=5)
        for _ in range(5):
            await asyncio.sleep(0)
        cancel_task = asyncio.create_task(delegator.cancel("c"))
        await asyncio.wait_for(charging.wait(), timeout=5)
        release_result.set()
        release_charge.set()
        status = await asyncio.wait_for(cancel_task, timeout=5)
        for _ in range(200):
            if await cost.used_tokens("delegate") == 15:
                break
            await asyncio.sleep(0.01)
        pending = list(getattr(delegator, "_late_tasks", ()))
        if pending:
            await asyncio.wait_for(asyncio.gather(*pending), timeout=5)
        used = await cost.used_tokens("delegate")
    finally:
        release_result.set()
        release_charge.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        late_tasks = list(getattr(delegator, "_late_tasks", ()))
        if late_tasks:
            await asyncio.gather(*late_tasks, return_exceptions=True)
        await db.dispose()
    assert status == "cancelled"
    assert used == 15


async def test_delegate_cost_commit_confirmation_loss_does_not_duplicate(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-lost-ack.db'}")
    await db.create_all()

    class LostCommitCost(SqlCost):
        lost = False

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not self.lost:
                self.lost = True
                await super().add(pool, **kwargs)
                raise RuntimeError("commit confirmation lost")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    cost = LostCommitCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await SqlDelegate(db).by_id(task_id)
        assert await delegator.flush_pending_callbacks("c") == 1
        assert await delegator.flush_pending_callbacks("c") == 0
        used = await cost.used_tokens("delegate")
        recovered = await SqlDelegate(db).by_id(task_id)
        async with db.session() as s:
            from sqlalchemy import select

            from dxkuma_agent.storage.tables import cost as cost_t

            rows = [
                dict(item)
                for item in (await s.execute(select(cost_t))).mappings().all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "callback_pending"
    assert recovered is not None and recovered["state"] == "done"
    assert used == 42
    usage_rows = [item for item in rows if item["tokens"]]
    assert len(usage_rows) == 1
    assert (
        usage_rows[0]["tokens"],
        usage_rows[0]["cache_read_tokens"],
        usage_rows[0]["cache_creation_tokens"],
    ) == (42, 5, 3)


async def test_forget_keeps_pending_cost_ledger_and_compensates(tmp_path) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-forget.db'}")
    await db.create_all()

    class FailingCost(SqlCost):
        fail = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and self.fail:
                raise RuntimeError("cost down")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    cost = FailingCost(db)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        await asyncio.sleep(0)
        row = await store.by_id(task_id)
        has_ledger = hasattr(store, "pending_cost_entries")
        before_entries = (
            await store.pending_cost_entries(task_id=task_id) if has_ledger else None
        )
        await forget_chat(db, NoopVectors(), "c")
        after_forget = await store.by_id(task_id)
        cost.fail = False
        delivered = await delegator.flush_pending_callbacks()
        used = await cost.used_tokens("delegate")
        remaining = (
            await store.pending_cost_entries(task_id=task_id) if has_ledger else None
        )
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "callback_pending"
    assert after_forget is None
    assert delivered == 0
    assert used == 42
    if before_entries is not None:
        assert len(before_entries) == 1
        assert before_entries[0]["tokens"] == 42
        assert remaining == []


async def test_late_pending_cost_after_forget_and_zero_pending_entries_clear(
    tmp_path,
) -> None:
    from sqlalchemy import update

    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-pending-edge.db'}")
    await db.create_all()
    cost = SqlCost(db)
    store = SqlDelegate(db)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 0)

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        forgotten_id = await store.create("c", "旧任务")
        await store.finish(forgotten_id, state="done", result="ok")
        await forget_chat(db, NoopVectors(), "c")
        assert await store.add_pending_cost(
            forgotten_id, tokens=9, chat_id="c", cost_key="late"
        )
        zero_id = await store.create("z", "零值")
        assert await store.finish(
            zero_id,
            state="done",
            result="ok",
            cost_tokens=0,
            cost_cache_read=0,
            cost_cache_creation=0,
        )
        legacy_id = await store.create("legacy", "旧行")
        assert await store.finish(legacy_id, state="done", result="ok")
        async with db.session() as s:
            await s.execute(
                update(dt_t)
                .where(dt_t.c.id == legacy_id)
                .values(cost_tokens=0, cost_cache_read=0, cost_cache_creation=0)
            )
        await delegator.flush_pending_callbacks()
        used = await cost.used_tokens("delegate")
        zero_row = await store.by_id(zero_id)
        legacy_row = await store.by_id(legacy_id)
        entries = await store.pending_cost_entries()
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert used == 9
    assert zero_row is not None
    assert (
        zero_row["cost_tokens"],
        zero_row["cost_cache_read"],
        zero_row["cost_cache_creation"],
    ) == (None, None, None)
    assert legacy_row is not None
    assert (
        legacy_row["cost_tokens"],
        legacy_row["cost_cache_read"],
        legacy_row["cost_cache_creation"],
    ) == (None, None, None)
    assert entries == []


async def test_pending_cost_compensation_keeps_incurred_day(tmp_path) -> None:
    from datetime import UTC

    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-day.db'}")
    await db.create_all()
    cost = SqlCost(db)
    store = SqlDelegate(db)
    yesterday = datetime.now(UTC) - timedelta(days=2)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 0)

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await store.create("c", "跨日")
        assert await store.finish(
            task_id,
            state="done",
            result="ok",
            cost_tokens=42,
            cost_cache_read=5,
            cost_cache_creation=3,
            now=yesterday,
        )
        await delegator.flush_pending_callbacks("c")
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (
                    await s.execute(cost_t.select().where(cost_t.c.task_id == task_id))
                )
                .mappings()
                .all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    usage = [item for item in rows if item["tokens"]]
    assert len(usage) == 1
    created = usage[0]["created_at"]
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    assert abs((created - yesterday).total_seconds()) < 2


async def test_cancel_during_normal_result_charge_keeps_usage_in_pending_ledger(
    tmp_path,
) -> None:
    import time

    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-cancel.db'}")
    await db.create_all()
    blocked = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not blocked.is_set():
                blocked.set()
                await release.wait()
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    cost = BlockingCost(db)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(blocked.wait(), timeout=5)
        started = time.monotonic()
        status = await asyncio.wait_for(delegator.cancel("c"), timeout=1.0)
        elapsed = time.monotonic() - started
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        used_before = await cost.used_tokens("delegate")
        release.set()
        await delegator.flush_pending_callbacks("c")
        used_after = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert elapsed < 0.8
    assert status == "cancelled"
    assert row is not None and row["state"] == "cancelled"
    assert used_before == 0
    assert len(entries) == 1
    assert (
        entries[0]["tokens"],
        entries[0]["cache_read"],
        entries[0]["cache_creation"],
    ) == (42, 5, 3)
    assert used_after == 42
    assert remaining == []


async def test_cancel_usage_fallback_persists_pending_when_store_overrides_fail(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cancel-fallback.db'}")
    await db.create_all()
    blocked = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not blocked.is_set():
                blocked.set()
                await release.wait()
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    class FailingStore(SqlDelegate):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.finishes = 0

        async def add_pending_cost(self, *args, **kwargs) -> bool:
            raise RuntimeError("pending add down")

        async def add_pending_events(self, *args, **kwargs) -> bool:
            raise RuntimeError("pending events down")

        async def finish(self, *args, **kwargs) -> bool:
            self.finishes += 1
            if self.finishes == 1:
                raise RuntimeError("finish down")
            return await super().finish(*args, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    store = FailingStore(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=BlockingCost(db))
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(blocked.wait(), timeout=5)
        status = await asyncio.wait_for(delegator.cancel("c"), timeout=1.0)
        entries = await SqlDelegate(db).pending_cost_entries(task_id=task_id)
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert status == "cancelled"
    assert len(entries) == 1
    assert (
        entries[0]["tokens"],
        entries[0]["cache_read"],
        entries[0]["cache_creation"],
    ) == (42, 5, 3)


async def test_pending_cost_add_is_replay_idempotent_and_accumulates_new_increment(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-pending-replay.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 0)

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        await forget_chat(db, NoopVectors(), "c")
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        entries = await store.pending_cost_entries(task_id=task_id)
        assert [(entry["tokens"], entry["charge_key"]) for entry in entries] == [
            (9, "late")
        ]
        assert await store.add_pending_cost(
            task_id, tokens=4, chat_id="c", cost_key="late"
        )
        entries = await store.pending_cost_entries(task_id=task_id)
        assert [entry["tokens"] for entry in entries] == [13]
        await delegator.flush_pending_callbacks()
        used = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert used == 13
    assert remaining == []


async def test_charge_failure_cross_midnight_keeps_actual_occurrence(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    import dxkuma_agent.storage.delegate as delegate_mod
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-cost-midnight.db'}")
    await db.create_all()
    occurrence = datetime(2026, 12, 21, 23, 59, 59, tzinfo=UTC)
    next_day = datetime(2026, 12, 22, 0, 0, 1, tzinfo=UTC)
    clock = {"now": occurrence}

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            current = clock["now"]
            if tz is None:
                return current.astimezone().replace(tzinfo=None)
            return current.astimezone(tz)

    monkeypatch.setattr(delegator_mod, "datetime", FixedDateTime)
    monkeypatch.setattr(delegate_mod, "datetime", FixedDateTime)
    seen: list[datetime | None] = []

    class FailingCost(SqlCost):
        fail = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and self.fail:
                seen.append(kwargs.get("occurred_at"))
                clock["now"] = next_day
                raise RuntimeError("cost down")
            await super().add(pool, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42)

    cost = FailingCost(db)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        cost.fail = False
        await delegator.flush_pending_callbacks("c")
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (
                    await s.execute(cost_t.select().where(cost_t.c.task_id == task_id))
                )
                .mappings()
                .all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "callback_pending"
    assert seen == [occurrence]
    assert len(entries) == 1
    incurred = entries[0]["incurred_at"]
    if incurred.tzinfo is None:
        incurred = incurred.replace(tzinfo=UTC)
    assert incurred == occurrence
    usage = [item for item in rows if item["tokens"]]
    assert len(usage) == 1
    created = usage[0]["created_at"]
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    assert created == occurrence


async def test_flush_pending_callbacks_surfaces_ledger_listing_failure(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-ledger-list-fail.db'}")
    await db.create_all()
    store = SqlDelegate(db)

    class FailingStore(SqlDelegate):
        async def pending_cost_entries(self, *args, **kwargs):
            raise RuntimeError("ledger listing down")

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 0)

    delegator = Delegator(FailingStore(db), SqlCallbacks(db), run, cost=SqlCost(db))
    try:
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        with pytest.raises(RuntimeError, match="ledger listing down"):
            await delegator.flush_pending_callbacks()
    finally:
        await db.dispose()


async def test_all_cost_channels_failure_emits_log_diagnostics(
    tmp_path, caplog
) -> None:
    import logging

    from dxkuma_agent.runner import delegator as delegator_mod
    from dxkuma_agent.runner.sdk_text import Usage
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-all-cost-fail.db'}")
    await db.create_all()

    class FailingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens"):
                raise RuntimeError("cost down")
            await super().add(pool, **kwargs)

    class FailingStore(SqlDelegate):
        async def add_pending_cost(self, *args, **kwargs) -> bool:
            raise RuntimeError("ledger down")

    class FailingAudit:
        async def write(self, kind: str, **fields) -> None:
            raise RuntimeError("audit down")

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(
        FailingStore(db),
        SqlCallbacks(db),
        run,
        cost=FailingCost(db),
        audit=FailingAudit(),
    )
    try:
        loop = asyncio.get_running_loop()
        settled: asyncio.Future[Usage] = loop.create_future()
        settled.set_result(Usage())
        from typing import Any

        exc: Any = RuntimeError("late usage")
        exc.tokens = 42
        with caplog.at_level(logging.WARNING, logger=delegator_mod.__name__):
            await delegator._charge_late_usage(
                "c",
                "task-fail",
                exc,
                settled,
                (0, 0, 0),
                occurred_at=datetime.now(UTC),
            )
    finally:
        await db.dispose()
    messages = " ".join(record.getMessage() for record in caplog.records)
    assert "delegate_cost_pending_failed" in messages
    assert "delegate_cost_failed" in messages
    assert "delegate_cost_lost" in messages


async def test_pending_ledger_late_before_base_survives_sqlite_restart(
    tmp_path,
) -> None:
    from dxkuma_agent.storage.cost import SqlCost

    path = tmp_path / "late-before-base.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    task_id = await store.create("c", "旧任务")
    assert await store.add_pending_cost(task_id, tokens=9, chat_id="c", cost_key="late")
    assert await store.finish(task_id, state="done", result="ok", cost_tokens=6)
    row = await store.by_id(task_id)
    entries = await store.pending_cost_entries(task_id=task_id)
    await db.dispose()
    assert row is not None and row["cost_tokens"] == 15
    assert sorted((entry["charge_key"], entry["tokens"]) for entry in entries) == [
        ("base", 6),
        ("late", 9),
    ]

    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        await db.dispose()
    assert used == 15
    assert remaining == []


async def test_pending_cost_settled_then_appended_accumulates_total(tmp_path) -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'settled-append.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        await delegator.flush_pending_callbacks("c")
        first = await cost.used_tokens("delegate")
        assert await store.add_pending_cost(
            task_id, tokens=4, chat_id="c", cost_key="late"
        )
        await delegator.flush_pending_callbacks("c")
        second = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        await db.dispose()
    assert first == 9
    assert second == 13
    assert remaining == []


async def test_pending_cost_non_adjacent_replay_is_idempotent(tmp_path) -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'replay-ledger.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        for tokens in (9, 4, 9):
            assert await store.add_pending_cost(
                task_id, tokens=tokens, chat_id="c", cost_key="late"
            )
        entries = await store.pending_cost_entries(task_id=task_id)
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate")
    finally:
        await db.dispose()
    assert [entry["tokens"] for entry in entries] == [13]
    assert used == 13


async def test_repeated_cancel_during_pending_cost_finish_keeps_usage(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'double-cancel.db'}")
    await db.create_all()
    cost_entered = asyncio.Event()
    release_cost = asyncio.Event()
    finish_entered = asyncio.Event()
    release_finish = asyncio.Event()
    blocked_cost = [False]
    blocked_finish = [False]
    finish_calls: list[tuple[str, int | None]] = []

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not blocked_cost[0]:
                blocked_cost[0] = True
                cost_entered.set()
                await release_cost.wait()
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    class BlockingFinishStore(SqlDelegate):
        async def finish(self, *args, **kwargs) -> bool:
            finish_calls.append((str(kwargs.get("state")), kwargs.get("cost_tokens")))
            if (
                kwargs.get("state") == "cancelled"
                and kwargs.get("cost_tokens") == 42
                and not blocked_finish[0]
            ):
                blocked_finish[0] = True
                finish_entered.set()
                await release_finish.wait()
            return await super().finish(*args, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    cost = BlockingCost(db)
    store = BlockingFinishStore(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(cost_entered.wait(), timeout=5)
        first_cancel = asyncio.create_task(delegator.cancel("c"))
        await asyncio.wait_for(finish_entered.wait(), timeout=5)
        second_cancel = asyncio.create_task(delegator.cancel("c"))
        await asyncio.sleep(0)
        release_finish.set()
        statuses = await asyncio.wait_for(
            asyncio.gather(first_cancel, second_cancel), timeout=5
        )
        release_cost.set()
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        release_finish.set()
        release_cost.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert list(statuses) == ["cancelled", "cancelled"]
    assert row is not None and row["state"] == "cancelled"
    assert (
        row["cost_tokens"],
        row["cost_cache_read"],
        row["cost_cache_creation"],
    ) == (42, 5, 3)
    assert len(entries) == 1 and entries[0]["tokens"] == 42
    assert [call for call in finish_calls if call[0] == "cancelled"] == [
        ("cancelled", 42)
    ]
    assert used == 42
    assert remaining == []


async def test_two_cancel_wait_false_keeps_usage_in_pending_ledger(tmp_path) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'two-cancel-nowait.db'}")
    await db.create_all()
    cost_entered = asyncio.Event()
    release_cost = asyncio.Event()
    finish_entered = asyncio.Event()
    release_finish = asyncio.Event()
    blocked_cost = [False]
    blocked_finish = [False]

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not blocked_cost[0]:
                blocked_cost[0] = True
                cost_entered.set()
                await release_cost.wait()
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    class BlockingFinishStore(SqlDelegate):
        async def finish(self, *args, **kwargs) -> bool:
            if (
                kwargs.get("state") == "cancelled"
                and kwargs.get("cost_tokens") == 42
                and not blocked_finish[0]
            ):
                blocked_finish[0] = True
                finish_entered.set()
                await release_finish.wait()
            return await super().finish(*args, **kwargs)

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42)

    cost = BlockingCost(db)
    store = BlockingFinishStore(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        local_task = delegator._tasks["c"]
        await asyncio.wait_for(cost_entered.wait(), timeout=5)
        first = await delegator.cancel("c", wait=False)
        await asyncio.wait_for(finish_entered.wait(), timeout=5)
        second = await delegator.cancel("c", wait=False)
        release_finish.set()
        await asyncio.wait_for(asyncio.shield(local_task), timeout=5)
        release_cost.set()
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        release_finish.set()
        release_cost.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert first == "requested"
    assert second == "requested"
    assert row is not None and row["state"] == "cancelled"
    assert len(entries) == 1 and entries[0]["tokens"] == 42
    assert used == 42
    assert remaining == []


async def test_audit_failure_logs_identify_usage_without_exception_details(
    tmp_path, caplog
) -> None:
    import logging
    from typing import Any

    from dxkuma_agent.runner import delegator as delegator_mod
    from dxkuma_agent.runner.sdk_text import Usage
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'audit-log-fields.db'}")
    await db.create_all()

    class SecretCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens"):
                raise RuntimeError("postgres password=COST_SECRET")

    class SecretStore(SqlDelegate):
        async def add_pending_cost(self, *args, **kwargs) -> bool:
            raise RuntimeError("ledger param=LEDGER_SECRET")

    class SecretAudit:
        async def write(self, kind: str, **fields: Any) -> None:
            raise RuntimeError("audit param=AUDIT_SECRET")

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(
        SecretStore(db),
        SqlCallbacks(db),
        run,
        cost=SecretCost(db),
        audit=SecretAudit(),
    )
    try:
        loop = asyncio.get_running_loop()
        settled: asyncio.Future[Usage] = loop.create_future()
        settled.set_result(Usage())
        exc: Any = RuntimeError("late usage param=LATE_SECRET")
        exc.tokens = 17
        exc.cache_read = 5
        exc.cache_creation = 3
        with caplog.at_level(logging.WARNING, logger=delegator_mod.__name__):
            await delegator._charge_late_usage(
                "c-task",
                "task-log-fields",
                exc,
                settled,
                (0, 0, 0),
                occurred_at=datetime.now(UTC),
            )
    finally:
        await db.dispose()
    messages = " ".join(record.getMessage() for record in caplog.records)
    assert "task-log-fields" in messages
    assert "17" in messages and "5" in messages and "3" in messages
    assert "SECRET" not in messages
    assert any(
        getattr(record, "task_id", None) == "task-log-fields"
        and getattr(record, "tokens", None) == 17
        for record in caplog.records
    )


async def test_sdk_usage_time_survives_client_exit_across_midnight(
    monkeypatch, tmp_path
) -> None:
    import dxkuma_agent.runner.delegator as delegator_mod
    import dxkuma_agent.storage.delegate as delegate_mod
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'sdk-midnight.db'}")
    await db.create_all()
    occurrence = datetime(2026, 12, 21, 23, 59, 59, tzinfo=UTC)
    next_day = datetime(2026, 12, 22, 0, 0, 1, tzinfo=UTC)
    clock = {"now": occurrence}

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            current = clock["now"]
            if tz is None:
                return current.astimezone().replace(tzinfo=None)
            return current.astimezone(tz)

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options=None) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc: object) -> bool:
            clock["now"] = next_day
            return False

        async def query(self, prompt: str) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage()

            return stream()

        async def interrupt(self) -> None:
            pass

    monkeypatch.setattr(delegator_mod, "datetime", FixedDateTime)
    monkeypatch.setattr(delegate_mod, "datetime", FixedDateTime)
    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), runner, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        row = await SqlDelegate(db).by_id(task_id)
        async with db.session() as s:
            rows = [
                dict(item)
                for item in (
                    await s.execute(cost_t.select().where(cost_t.c.task_id == task_id))
                )
                .mappings()
                .all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert clock["now"] == next_day
    assert row is not None and row["state"] == "done"
    usage = [item for item in rows if item["tokens"]]
    assert len(usage) == 1 and usage[0]["tokens"] == 42
    created = usage[0]["created_at"]
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    assert created == occurrence


async def test_cancel_terminal_finish_failure_preserves_usage_and_compensates(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.delegator import CancelStatus
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'cancel-finish-fail.db'}")
    await db.create_all()

    class BlockingCost(SqlCost):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.fail_once = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens"):
                self.started.set()
                await self.release.wait()
                if self.fail_once:
                    self.fail_once = False
                    raise RuntimeError("cost exploded")
            await super().add(pool, **kwargs)

    class OneFinishFailStore(SqlDelegate):
        failed = False

        async def finish(self, task_id: str, **kwargs) -> bool:
            if kwargs.get("cost_tokens") == 42 and not self.failed:
                self.failed = True
                raise RuntimeError("finish exploded")
            return await super().finish(task_id, **kwargs)

    cost = BlockingCost(db)
    store = OneFinishFailStore(db)
    audit = MemoryAudit()

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42)

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost, audit=audit)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(cost.started.wait(), timeout=5)
        assert await delegator.cancel("c") is CancelStatus.CANCELLED
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        assert row is not None and row["state"] == "cancelled"
        assert row["cost_tokens"] == 42
        assert [entry["tokens"] for entry in entries] == [42]
        assert any(row_["kind"] == "delegate_finalize_failed" for row_ in audit.rows)
        cost.release.set()
        for _ in range(100):
            if not cost.fail_once:
                break
            await asyncio.sleep(0.01)
        await delegator.flush_pending_callbacks("c")
        assert await cost.used_tokens("delegate") == 42
        assert await store.pending_cost_entries(task_id=task_id) == []
    finally:
        cost.release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()


async def test_settled_cost_event_identity_is_immutable(tmp_path) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'cost-identity.db'}")
    await db.create_all()
    cost = SqlCost(db)
    store = SqlDelegate(db)
    day1 = datetime(2026, 12, 20, 12, tzinfo=UTC)
    day2 = datetime(2026, 12, 22, 12, tzinfo=UTC)
    try:
        task_id = await store.create("c", "任务")
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=9,
            chat_id="c",
            task_id=task_id,
            cost_key="base",
            occurred_at=day1,
        )
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=9,
            chat_id="c",
            task_id=task_id,
            cost_key="base",
            occurred_at=day1,
        )
        with pytest.raises(RuntimeError, match="identity conflict"):
            await cost.add(
                "delegate",
                amount=0.0,
                tokens=9,
                chat_id="c",
                task_id=task_id,
                cost_key="base",
                occurred_at=day2,
            )
        with pytest.raises(RuntimeError, match="identity conflict"):
            await cost.add(
                "delegate",
                amount=0.0,
                tokens=4,
                chat_id="c",
                task_id=task_id,
                cost_key="base",
                occurred_at=day2,
            )
        async with db.session() as s:
            row = (
                (await s.execute(select(cost_t).where(cost_t.c.task_id == task_id)))
                .mappings()
                .one()
            )
        assert row["tokens"] == 9
        created = row["created_at"]
        if created.tzinfo is None:
            created = created.replace(tzinfo=UTC)
        assert created == day1
    finally:
        await db.dispose()


async def test_multiple_usage_occurrences_keep_cross_day_dates(tmp_path) -> None:
    from sqlalchemy import select

    from dxkuma_agent.runner.sdk_text import RunText, UsageOccurrence
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'multi-usage-day.db'}")
    await db.create_all()
    first = datetime(2026, 12, 21, 23, 59, 59, tzinfo=UTC)
    second = datetime(2026, 12, 22, 0, 0, 1, tzinfo=UTC)
    occurrences = (
        UsageOccurrence(first, 6),
        UsageOccurrence(second, 9),
    )

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 15, occurred_at=second, occurrences=occurrences)

    cost = SqlCost(db)
    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(delegator._tasks["c"], timeout=5)
        async with db.session() as s:
            rows = [
                dict(row)
                for row in (
                    await s.execute(select(cost_t).where(cost_t.c.task_id == task_id))
                )
                .mappings()
                .all()
            ]
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    usage = sorted(
        (row for row in rows if row["tokens"]), key=lambda row: row["tokens"]
    )
    assert [row["tokens"] for row in usage] == [6, 9]
    dates = [
        row["created_at"]
        if row["created_at"].tzinfo
        else row["created_at"].replace(tzinfo=UTC)
        for row in usage
    ]
    assert dates == [first, second]


async def test_emit_audit_persists_sanitized_fields(tmp_path) -> None:
    class RecordingAudit:
        def __init__(self) -> None:
            self.rows: list[dict[str, object]] = []

        async def write(self, kind: str, **fields: object) -> None:
            self.rows.append({"kind": kind, **fields})

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'audit-sanitize.db'}")
    await db.create_all()
    audit = RecordingAudit()

    async def run(prompt: str, chat_id: str) -> str:
        return ""

    delegator = Delegator(SqlDelegate(db), SqlCallbacks(db), run, audit=audit)
    try:
        assert await delegator._emit_audit(
            "delegate_cost_failed",
            chat_id="c",
            task_id="t",
            tokens=7,
            reason="RuntimeError: postgres password=SECRET",
        )
    finally:
        await db.dispose()
    assert audit.rows == [
        {
            "kind": "delegate_cost_failed",
            "chat_id": "c",
            "task_id": "t",
            "tokens": 7,
            "error_type": "RuntimeError",
        }
    ]


async def test_second_cancel_during_compensation_audit_keeps_usage(tmp_path) -> None:
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'double-cancel-audit.db'}")
    await db.create_all()

    class BlockingCost(SqlCost):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.fail_once = True

        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens"):
                self.started.set()
                await self.release.wait()
                if self.fail_once:
                    self.fail_once = False
                    raise RuntimeError("cost exploded")
            await super().add(pool, **kwargs)

    class OneFinishFailStore(SqlDelegate):
        failed = False

        async def finish(self, task_id: str, **kwargs) -> bool:
            if kwargs.get("cost_tokens") == 42 and not self.failed:
                self.failed = True
                raise RuntimeError("finish exploded")
            return await super().finish(task_id, **kwargs)

    class BlockingAudit(MemoryAudit):
        def __init__(self) -> None:
            super().__init__()
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def write(self, kind: str, **fields) -> None:
            if kind == "delegate_finalize_failed" and not self.entered.is_set():
                self.entered.set()
                await self.release.wait()
            await super().write(kind, **fields)

    cost = BlockingCost(db)
    store = OneFinishFailStore(db)
    audit = BlockingAudit()

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42)

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost, audit=audit)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(cost.started.wait(), timeout=5)
        cancelling = asyncio.create_task(delegator.cancel("c"))
        await asyncio.wait_for(audit.entered.wait(), timeout=5)
        await delegator.cancel("c", wait=False)
        audit.release.set()
        cost.release.set()
        await asyncio.wait_for(cancelling, timeout=5)
        for _ in range(200):
            entries = await store.pending_cost_entries(task_id=task_id)
            if entries and entries[0]["tokens"] == 42:
                break
            await asyncio.sleep(0.01)
        row = await store.by_id(task_id)
        entries = await store.pending_cost_entries(task_id=task_id)
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate")
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        audit.release.set()
        cost.release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert row is not None and row["state"] == "cancelled"
    assert [entry["tokens"] for entry in entries] == [42]
    assert used == 42
    assert remaining == []


async def test_empty_run_text_multi_usage_cancel_does_not_double_bill(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.sdk_text import RunText, UsageOccurrence
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'empty-multi-usage.db'}")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") == 9:
                started.set()
                await release.wait()
            await super().add(pool, **kwargs)
            if kwargs.get("tokens") == 9:
                finished.set()

    now = datetime.now(UTC)
    occurrences = [
        UsageOccurrence(now - timedelta(hours=2), 6),
        UsageOccurrence(now - timedelta(hours=1), 9),
    ]

    async def run(prompt: str, chat_id: str) -> str:
        return RunText(
            "",
            15,
            occurred_at=occurrences[-1].occurred_at,
            occurrences=occurrences,
        )

    cost = BlockingCost(db)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=5)
        status = await asyncio.wait_for(delegator.cancel("c"), timeout=5)
        assert status == "cancelled"
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import pending_cost_event as pce_t

        async with db.session() as s:
            events = (
                (await s.execute(select(pce_t).where(pce_t.c.task_id == task_id)))
                .mappings()
                .all()
            )
        entries = await store.pending_cost_entries(task_id=task_id)
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=5)
        await delegator.flush_pending_callbacks("c")
        used = await cost.used_tokens("delegate", days=30)
        remaining = await store.pending_cost_entries(task_id=task_id)
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert sorted(row["tokens"] for row in events) == [6, 9]
    assert [entry["tokens"] for entry in entries] == [15]
    assert used == 15
    assert remaining == []


async def test_settled_pending_event_replay_stays_idempotent_and_conflicts_explicit(
    tmp_path,
) -> None:
    import pytest

    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'settled-replay.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    now = datetime.now(UTC)
    day1 = now - timedelta(hours=2)
    day2 = now - timedelta(hours=1)
    try:
        task_id = await store.create("c", "旧任务")
        await store.finish(task_id, state="done", result="ok")
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        await delegator.flush_pending_callbacks("c")
        assert await store.add_pending_cost(
            task_id, tokens=9, chat_id="c", cost_key="late"
        )
        assert await store.pending_cost_entries(task_id=task_id) == []
        assert await store.add_pending_cost(
            task_id, tokens=4, chat_id="c", cost_key="late"
        )
        entries = await store.pending_cost_entries(task_id=task_id)
        assert [entry["tokens"] for entry in entries] == [4]
        await delegator.flush_pending_callbacks("c")
        assert await cost.used_tokens("delegate", days=30) == 13
        assert await store.pending_cost_entries(task_id=task_id) == []

        task_b = await store.create("c2", "另一个任务")
        await store.finish(task_b, state="done", result="ok")
        assert await store.add_pending_cost(
            task_b,
            tokens=5,
            chat_id="c2",
            cost_key="late",
            event_key="fixed",
            incurred_at=day1,
        )
        await delegator.flush_pending_callbacks("c2")
        with pytest.raises(RuntimeError, match="settled cost event identity conflict"):
            await store.add_pending_cost(
                task_b,
                tokens=5,
                chat_id="c2",
                cost_key="late",
                event_key="fixed",
                incurred_at=day2,
            )
        assert await store.pending_cost_entries(task_id=task_b) == []
        assert await cost.used_tokens("delegate", days=30) == 18
    finally:
        await db.dispose()


async def test_pending_event_date_conflict_rejected_before_and_after_settlement(
    tmp_path,
) -> None:
    import pytest

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'pending-date-conflict.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    day1 = datetime(2026, 12, 20, 12, tzinfo=UTC)
    day2 = datetime(2026, 12, 21, 12, tzinfo=UTC)
    try:
        single = await store.create("c1", "单事件")
        assert await store.add_pending_cost(
            single,
            tokens=9,
            chat_id="c1",
            cost_key="late",
            event_key="fixed",
            incurred_at=day1,
        )
        with pytest.raises(RuntimeError, match="身份冲突"):
            await store.add_pending_cost(
                single,
                tokens=9,
                chat_id="c1",
                cost_key="late",
                event_key="fixed",
                incurred_at=day2,
            )
        batch = await store.create("c2", "批量事件")
        assert await store.add_pending_events(
            batch,
            [
                {
                    "event_key": "fixed",
                    "tokens": 9,
                    "cache_read": 0,
                    "cache_creation": 0,
                    "incurred_at": day1,
                }
            ],
            chat_id="c2",
        )
        with pytest.raises(RuntimeError, match="身份冲突"):
            await store.add_pending_events(
                batch,
                [
                    {
                        "event_key": "fixed",
                        "tokens": 9,
                        "cache_read": 0,
                        "cache_creation": 0,
                        "incurred_at": day2,
                    }
                ],
                chat_id="c2",
            )
    finally:
        await db.dispose()


async def test_legacy_synthetic_marker_absorbs_old_event_replay(tmp_path) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import pending_cost_legacy as pcl_t

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'legacy-marker.db'}")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    old_day = datetime(2026, 12, 20, 12, tzinfo=UTC)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        task_id = await store.create("c", "历史任务")
        await store.finish(task_id, state="done", result="ok")
        await cost.add(
            "delegate",
            amount=0.0,
            tokens=42,
            chat_id="c",
            task_id=task_id,
            cost_key="base",
            occurred_at=old_day,
        )
        async with db.session() as s:
            await s.execute(
                pcl_t.insert().values(
                    task_id=task_id,
                    charge_key="base",
                    chat_id="c",
                    tokens=42,
                    cache_read=0,
                    cache_creation=0,
                    cutoff_at=datetime.now(UTC),
                )
            )
        assert await store.add_pending_cost(
            task_id,
            tokens=1,
            chat_id="c",
            cost_key="base",
            event_key="known",
            incurred_at=old_day,
        )
        assert await store.pending_cost_entries(task_id=task_id) == []
        await delegator.flush_pending_callbacks("c")
        assert await cost.used_tokens("delegate", days=30) == 42
        async with db.session() as s:
            events = (await s.execute(select(pcl_t))).mappings().all()
        assert len(events) == 1
    finally:
        await db.dispose()


async def test_cancel_usage_outbox_recovers_when_database_rejects_pending(
    tmp_path,
) -> None:
    from sqlalchemy import text

    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cost import SqlCost

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate-outbox.db'}")
    await db.create_all()
    blocked = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost(SqlCost):
        async def add(self, pool: str, **kwargs) -> None:
            if kwargs.get("tokens") and not blocked.is_set():
                blocked.set()
                await release.wait()
                raise RuntimeError("cost db down")
            await super().add(pool, **kwargs)

    class FailingFinish(SqlDelegate):
        async def finish(self, *args, **kwargs) -> bool:
            raise RuntimeError("finish down")

    async def run(prompt: str, chat_id: str) -> str:
        return RunText("ok", 42, cache_read=5, cache_creation=3)

    store = FailingFinish(db)
    delegator = Delegator(store, SqlCallbacks(db), run, cost=BlockingCost(db))
    recovered = None
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(blocked.wait(), timeout=5)
        async with db.session() as s:
            await s.execute(
                text(
                    "CREATE TRIGGER reject_pending BEFORE INSERT ON pending_cost "
                    "BEGIN SELECT RAISE(ABORT, 'pending rejected'); END"
                )
            )
        await asyncio.wait_for(delegator.cancel("c"), timeout=7.0)
        outboxes = list(delegator._outbox_dir.glob(f"{task_id}.base.*.json"))
        assert len(outboxes) == 1
        release.set()
        async with db.session() as s:
            await s.execute(text("DROP TRIGGER reject_pending"))
        cost = SqlCost(db)
        from dxkuma_agent.runner import delegator as delegator_mod

        delegator_mod._UNPERSISTED_PENDING.pop(task_id, None)
        fresh = Delegator(SqlDelegate(db), SqlCallbacks(db), run, cost=cost)
        assert fresh._outbox_dir == delegator._outbox_dir
        await fresh.flush_pending_callbacks("c")
        recovered_row = await SqlDelegate(db).by_id(task_id)
        recovered = (
            await cost.used_tokens("delegate", days=30),
            await SqlDelegate(db).pending_cost_entries(task_id=task_id),
            recovered_row["state"] if recovered_row is not None else None,
        )
    finally:
        release.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
        await db.dispose()
    assert recovered == (42, [], "cancelled")
    assert not list(delegator._outbox_dir.glob(f"{task_id}.base.*.json"))
