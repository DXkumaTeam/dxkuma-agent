import asyncio
from datetime import UTC, datetime, timedelta

from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.callback_scan import scan
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_delegates
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


async def test_cancel_after_restart_uses_persisted_handle() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    task_id = await first.start("c", "a")
    assert task_id is not None

    restarted = Delegator(store, calls, run)
    assert await restarted.cancel("c") is True
    row = await store.by_id(task_id)
    assert row is not None and row["state"] == "cancelled"

    gate.set()
    await first._tasks["c"]
    await db.dispose()


async def test_preempt_after_restart_reads_preemptible() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    store, calls = SqlDelegate(db), SqlCallbacks(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    first = Delegator(store, calls, run)
    await first.start("c", "a", preemptible=True)
    restarted = Delegator(store, calls, run)
    assert await restarted.preempt("c") is True

    gate.set()
    await first._tasks["c"]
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


async def test_recover_delegates_keeps_active_lease() -> None:
    db = Database("sqlite+aiosqlite://")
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
