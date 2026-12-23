import pytest


async def test_cleanup_closes_candidate_index_once(monkeypatch) -> None:
    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = 0
    original_close = cleanup_mod._CandidateStore.close

    def counting_close(self) -> None:
        nonlocal calls
        calls += 1
        original_close(self)

    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", counting_close)
    try:
        await cleanup_mod.cleanup(db, NoopVectors())
    finally:
        await db.dispose()
    assert calls == 1


async def test_cleanup_surfaces_candidate_index_close_failure(monkeypatch) -> None:
    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()

    def failing_close(self) -> None:
        raise OSError("candidate close failed")

    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", failing_close)
    try:
        with pytest.raises(OSError, match="candidate close failed"):
            await cleanup_mod.cleanup(db, NoopVectors())
    finally:
        await db.dispose()


async def test_cleanup_candidate_close_wait_has_total_timeout(monkeypatch) -> None:
    import asyncio
    import threading

    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    entered = threading.Event()
    release = threading.Event()

    def blocking_close(self) -> None:
        entered.set()
        release.wait(timeout=5)

    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", blocking_close)
    monkeypatch.setattr(cleanup_mod, "CANDIDATE_CLOSE_TIMEOUT_SECONDS", 0.05)
    try:
        with pytest.raises(TimeoutError, match="candidate index close timed out"):
            await asyncio.wait_for(cleanup_mod.cleanup(db, NoopVectors()), timeout=2)
        assert entered.is_set()
    finally:
        release.set()
        await db.dispose()


async def test_cleanup_keeps_body_error_when_close_also_fails(
    monkeypatch, caplog
) -> None:
    import logging

    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()

    async def failing_page(*args, **kwargs):
        raise RuntimeError("cleanup body failed")

    def failing_close(self) -> None:
        raise OSError("candidate close failed too")

    monkeypatch.setattr(cleanup_mod, "_legacy_sent_page", failing_page)
    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", failing_close)
    try:
        with caplog.at_level(logging.WARNING, logger=cleanup_mod.__name__):
            with pytest.raises(RuntimeError, match="cleanup body failed") as caught:
                await cleanup_mod.cleanup(db, NoopVectors())
        notes = getattr(caught.value, "__notes__", [])
        assert any("candidate close failed too" in note for note in notes)
        assert any(
            "close failed after cleanup error" in record.getMessage()
            for record in caplog.records
        )
    finally:
        await db.dispose()


async def test_cleanup_body_error_waits_for_close_thread(monkeypatch) -> None:
    import asyncio
    import threading

    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    entered = threading.Event()
    release = threading.Event()
    closed = threading.Event()

    def blocking_close(self) -> None:
        entered.set()
        release.wait(timeout=5)
        closed.set()

    async def failing_page(*args, **kwargs):
        raise RuntimeError("cleanup body failed")

    monkeypatch.setattr(cleanup_mod, "_legacy_sent_page", failing_page)
    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", blocking_close)
    # 截止远大于线程调度时间：验证的是“异常后仍等线程完成”，不是争抢 10ms。
    monkeypatch.setattr(cleanup_mod, "CANDIDATE_CLOSE_TIMEOUT_SECONDS", 5.0)
    try:
        task = asyncio.create_task(cleanup_mod.cleanup(db, NoopVectors()))
        await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), timeout=3)
        assert not task.done()
        release.set()
        with pytest.raises(RuntimeError, match="cleanup body failed"):
            await task
        assert closed.is_set()
    finally:
        release.set()
        await db.dispose()


async def test_close_candidates_cancellation_waits_for_worker_thread(
    monkeypatch,
) -> None:
    import asyncio
    import threading

    from dxkuma_agent.storage import cleanup as cleanup_mod
    from dxkuma_agent.storage.engine import Database

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    entered = threading.Event()
    release = threading.Event()
    closed = threading.Event()

    def blocking_close(self) -> None:
        entered.set()
        release.wait(timeout=5)
        closed.set()

    monkeypatch.setattr(cleanup_mod._CandidateStore, "close", blocking_close)
    monkeypatch.setattr(cleanup_mod, "CANDIDATE_CLOSE_TIMEOUT_SECONDS", 5.0)
    try:
        task = asyncio.create_task(cleanup_mod.cleanup(db, NoopVectors()))
        await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), timeout=3)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set()
    finally:
        release.set()
        await db.dispose()
