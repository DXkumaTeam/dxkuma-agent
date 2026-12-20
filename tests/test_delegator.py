import asyncio

import pytest

from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


@pytest.fixture
async def env(tmp_path):
    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'delegate.db'}")
    await db.create_all()
    calls = SqlCallbacks(db)
    yield db, SqlDelegate(db), calls
    await db.dispose()


async def drain(d: Delegator) -> None:
    while d._tasks:
        await asyncio.gather(*d._tasks.values(), return_exceptions=True)


async def test_success_creates_callback(env) -> None:
    _db, store, calls = env

    async def run(prompt: str, chat_id: str) -> str:
        return f"结果:{prompt}"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "查成绩")
    await drain(d)
    await asyncio.sleep(0)
    assert d._locks == {}
    assert task_id is not None
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "done" and row["result"] == "结果:查成绩"
    from datetime import UTC, datetime, timedelta

    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert due and due[0]["payload"]["content"] == "结果:查成绩"


async def test_one_per_chat_and_cancel(env) -> None:
    _, store, calls = env
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    d = Delegator(store, calls, run)
    first = await d.start("c", "a")
    assert first is not None
    assert await d.start("c", "b") is None
    assert await d.cancel("c") == "cancelled"
    gate.set()
    await drain(d)
    row = await store.by_id(first)
    assert row is not None and row["state"] == "cancelled"
    assert (
        await calls.due(__import__("datetime").datetime.now(__import__("datetime").UTC))
        == []
    )
    assert await d.cancel("c") == "none"


async def test_local_cancel_rejects_stale_guard_and_keeps_task(env) -> None:
    from dxkuma_agent.runner.transaction import JobInvalidated

    _, store, calls = env
    gate = asyncio.Event()
    started = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        await gate.wait()
        return "ok"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "a")
    assert task_id is not None
    await started.wait()
    guard_calls = 0

    async def stale_guard(session) -> None:
        nonlocal guard_calls
        guard_calls += 1
        raise JobInvalidated(task_id)

    try:
        with pytest.raises(JobInvalidated):
            await d.cancel("c", guard=stale_guard)
        row = await store.by_id(task_id)
        assert guard_calls >= 1
        assert row is not None and row["state"] == "running"
        assert not row["cancel_requested"]
        gate.set()
        await d._tasks["c"]
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "done"
    finally:
        gate.set()
        await drain(d)


async def test_local_cancel_runner_catching_cancel_does_not_deadlock(env) -> None:
    from datetime import UTC, datetime, timedelta

    _, store, calls = env
    started = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return "partial"
        return "unreachable"

    d = Delegator(store, calls, run)
    cancelling = None
    try:
        task_id = await d.start("c", "a")
        assert task_id is not None
        await started.wait()
        cancelling = asyncio.create_task(d.cancel("c"))
        done, _ = await asyncio.wait({cancelling}, timeout=0.5)
        assert cancelling in done, "cancel deadlocked while holding chat lock"
        status = cancelling.result()
        row = await store.by_id(task_id)
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert status == "cancelled"
        assert row is not None and row["state"] == "cancelled"
        assert row["result"] is None
        assert due == []
    finally:
        if cancelling is not None and not cancelling.done():
            cancelling.cancel()
            await asyncio.gather(cancelling, return_exceptions=True)
        await drain(d)


async def test_cancel_during_completion_keeps_done(env) -> None:
    db, store, _calls = env
    entered = asyncio.Event()
    release = asyncio.Event()

    class SlowCalls(SqlCallbacks):
        async def add(self, chat_id: str, **kwargs) -> str:
            entered.set()
            await release.wait()
            return await super().add(chat_id, **kwargs)

    calls = SlowCalls(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "a")
    assert task_id is not None
    await entered.wait()
    cancelling = asyncio.create_task(d.cancel("c"))
    await asyncio.sleep(0)
    release.set()
    assert await cancelling == "completed"
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "done"
    from datetime import UTC, datetime, timedelta

    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert due and due[0]["payload"]["content"] == "ok"


async def test_failure_notifies(env) -> None:
    _, store, calls = env

    async def run(prompt: str, chat_id: str) -> str:
        raise RuntimeError("down")

    d = Delegator(store, calls, run)
    await d.start("c", "a")
    await drain(d)
    from datetime import UTC, datetime, timedelta

    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert due and "深挖失败" in due[0]["payload"]["content"]


async def test_concurrent_start_admits_one_per_chat(env) -> None:
    db, store, calls = env
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    d = Delegator(store, calls, run)
    try:
        results = await asyncio.gather(d.start("c", "a"), d.start("c", "b"))
        assert sum(r is not None for r in results) == 1
        assert results.count(None) == 1
        assert len(d._tasks) == 1
        from sqlalchemy import func, select

        from dxkuma_agent.storage.tables import delegate_task as t

        async with db.session() as s:
            count = (
                await s.execute(
                    select(func.count()).select_from(t).where(t.c.chat_id == "c")
                )
            ).scalar_one()
        assert count == 1
    finally:
        gate.set()
        await drain(d)


async def test_delegate_running_unique_per_chat(env) -> None:
    from sqlalchemy.exc import IntegrityError

    _, store, _ = env
    await store.create("c", "a")
    with pytest.raises(IntegrityError):
        await store.create("c", "b")


async def test_second_instance_start_sees_db_running(env) -> None:
    _, store, calls = env
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    second = Delegator(store, calls, run)
    try:
        assert await first.start("c", "a") is not None
        assert await second.start("c", "b") is None
    finally:
        gate.set()
        await drain(first)
        await drain(second)


async def test_finish_with_pending_callback_not_lost_to_heartbeat(
    env, monkeypatch
) -> None:
    from dxkuma_agent.storage import delegate as delegate_mod

    db, store, _calls = env
    monkeypatch.setattr(delegate_mod, "DELEGATE_LEASE_SECONDS", 0.3)
    entered = asyncio.Event()

    class DelayedCalls(SqlCallbacks):
        async def add(self, chat_id: str, **kwargs) -> str:
            entered.set()
            await asyncio.sleep(0.35)
            return await super().add(chat_id, **kwargs)

    calls = DelayedCalls(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "a")
    assert task_id is not None
    await entered.wait()
    await asyncio.sleep(0.45)
    await drain(d)
    from datetime import UTC, datetime, timedelta

    row = await store.by_id(task_id)
    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert row is not None and row["state"] == "done"
    assert [r["payload"]["content"] for r in due] == ["ok"]


async def test_callback_insert_failure_rolls_back_delegate_finish(env) -> None:
    db, store, _calls = env

    class FailingCalls(SqlCallbacks):
        async def add(self, chat_id: str, **kwargs) -> str:
            raise RuntimeError("callback insert failed")

    calls = FailingCalls(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "a")
    assert task_id is not None
    await drain(d)
    await asyncio.sleep(0)
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "callback_pending"
    assert row["result"] == "ok"
    from datetime import UTC, datetime, timedelta

    assert await calls.due(datetime.now(UTC) + timedelta(seconds=1)) == []


async def test_finalize_failure_does_not_block_next_delegate(env) -> None:
    from datetime import UTC, datetime, timedelta

    db, store, _calls = env

    class FailingCalls(SqlCallbacks):
        def __init__(self, db) -> None:
            super().__init__(db)
            self.fail = False

        async def add(self, chat_id: str, **kwargs) -> str:
            if self.fail:
                raise RuntimeError("callback insert failed")
            return await super().add(chat_id, **kwargs)

    calls = FailingCalls(db)
    order: list[str] = []

    async def run(prompt: str, chat_id: str) -> str:
        order.append(prompt)
        return f"ok:{prompt}"

    d = Delegator(store, calls, run)
    calls.fail = True
    first = await d.start("c", "a")
    assert first is not None
    await drain(d)
    row = await store.by_id(first)
    assert row is not None and row["state"] == "callback_pending"
    assert not d.busy("c")
    calls.fail = False
    second = await d.start("c", "b")
    assert second is not None
    await drain(d)
    old_row = await store.by_id(first)
    new_row = await store.by_id(second)
    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert old_row is not None and old_row["state"] == "done"
    assert new_row is not None and new_row["state"] == "done"
    assert sorted(r["payload"]["content"] for r in due) == ["ok:a", "ok:b"]


async def test_cancel_request_wins_over_returning_runner(env, monkeypatch) -> None:
    from datetime import UTC, datetime, timedelta

    import dxkuma_agent.runner.delegator as delegator_mod

    _, store, calls = env
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 10.0)
    started = asyncio.Event()
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        await gate.wait()
        return "ok"

    d = Delegator(store, calls, run)
    task_id = await d.start("c", "a")
    assert task_id is not None
    await started.wait()
    assert await store.request_cancel(task_id)
    gate.set()
    await drain(d)
    row = await store.by_id(task_id)
    due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
    assert row is not None and row["state"] == "cancelled"
    assert row["result"] is None
    assert due == []


async def test_cancel_without_wait_reports_requested(env, monkeypatch) -> None:
    import inspect
    from datetime import UTC, datetime, timedelta

    import dxkuma_agent.runner.delegator as delegator_mod

    monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(delegator_mod, "DELEGATE_POLL_SECONDS", 0.01)
    _, store, calls = env
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    second = Delegator(store, calls, run)
    try:
        task_id = await first.start("c", "a")
        assert task_id is not None
        first_task = first._tasks["c"]
        if "wait" in inspect.signature(second.cancel).parameters:
            status = await second.cancel("c", wait=False)
        else:
            status = await second.cancel("c")
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "running"
        assert row["cancel_requested"]
        assert status == "requested"
        gate.set()
        await first_task
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "cancelled"
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        assert due == []
    finally:
        gate.set()
        if first._tasks:
            await drain(first)
