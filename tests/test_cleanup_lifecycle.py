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
