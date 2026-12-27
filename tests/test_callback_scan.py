from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from dxkuma_agent.runner.callback_scan import scan
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import callback as cb_t


class Audit:
    def __init__(self) -> None:
        self.kinds: list[str] = []

    async def write(self, kind: str, **_fields: object) -> None:
        self.kinds.append(kind)


async def test_scan_skips_disallowed_without_consuming_attempt(
    db: Database,
) -> None:
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    chat = "onebot12:private:1"
    await callbacks.add(chat, content="x", fire_at=now - timedelta(seconds=1))
    seen: list[str] = []

    async def tick(chat_key: object, content: str, _job_id: str) -> bool:
        seen.append(str(chat_key))
        return True

    async def deny(_chat_id: str) -> bool:
        return False

    await scan(
        callbacks,
        tick,
        Audit(),
        now=now,
        is_busy=lambda _c: False,
        max_attempts=3,
        backoff_seconds=60,
        allow=deny,
    )

    assert seen == []
    rows = await callbacks.due(now)
    assert len(rows) == 1
    assert rows[0]["attempts"] == 0


async def test_scan_allowed_delivers(db: Database) -> None:
    callbacks = SqlCallbacks(db)
    audit = Audit()
    now = datetime.now(UTC)
    chat = "onebot12:private:1"
    await callbacks.add(chat, content="x", fire_at=now - timedelta(seconds=1))

    async def tick(_chat_key: object, _content: str, _job_id: str) -> bool:
        return True

    async def allow(_chat_id: str) -> bool:
        return True

    await scan(
        callbacks,
        tick,
        audit,
        now=now,
        is_busy=lambda _c: False,
        max_attempts=3,
        backoff_seconds=60,
        allow=allow,
    )

    assert await callbacks.due(now) == []


async def test_scan_claims_with_fresh_clock() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    callbacks = SqlCallbacks(db)
    old = datetime.now(UTC) - timedelta(seconds=601)
    await callbacks.add(
        "onebot12:private:1", content="x", fire_at=old - timedelta(seconds=1)
    )
    seen_now: list[datetime | None] = []
    original_claim = callbacks.claim

    async def capture_claim(
        callback_id: str, *, now: datetime | None = None
    ) -> str | None:
        seen_now.append(now)
        return await original_claim(callback_id, now=now)

    callbacks.claim = capture_claim  # type: ignore[method-assign]

    async def tick(_chat_key: object, _content: str, _job_id: str) -> bool:
        return True

    try:
        await scan(
            callbacks,
            tick,
            Audit(),
            now=old,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=60,
        )
        assert seen_now and seen_now[0] is not None
        assert seen_now[0] > old + timedelta(seconds=300)
    finally:
        await db.dispose()


async def test_scan_renews_lease_during_long_tick(monkeypatch, tmp_path) -> None:
    from dxkuma_agent.storage import claims as claim_cfg

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'lease.db'}")
    await db.create_all()
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    cb_id = await callbacks.add(
        "onebot12:private:1", content="x", fire_at=now - timedelta(seconds=1)
    )
    monkeypatch.setattr(claim_cfg, "CLAIM_LEASE_SECONDS", 0.2)
    second_claim: list[str | None] = []
    stamps: list[datetime | None] = []

    async def read_claimed_at() -> datetime | None:
        async with db.session() as s:
            row = await s.execute(select(cb_t.c.claimed_at).where(cb_t.c.id == cb_id))
            value = row.scalar_one()
            return value if isinstance(value, datetime) else None

    async def tick(_chat_key: object, _content: str, _job_id: str) -> bool:
        import asyncio

        stamps.append(await read_claimed_at())
        await asyncio.sleep(0.35)
        stamps.append(await read_claimed_at())
        second_claim.append(await callbacks.claim(cb_id))
        return True

    try:
        await scan(
            callbacks,
            tick,
            Audit(),
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=60,
        )
        assert second_claim == [None]
        assert stamps[0] is not None
        assert stamps[1] is not None and stamps[1] > stamps[0]
    finally:
        await db.dispose()


async def test_trim_keeps_at_most_keep_pending(db: Database) -> None:
    # SQLite 的 created_at 只到秒，同一秒内先后顺序不稳定，只断言数量与状态。
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    chat = "onebot12:private:1"
    for i in range(4):
        await callbacks.add(chat, content=str(i), fire_at=now + timedelta(hours=1))

    await callbacks.trim(chat, keep=2)

    assert len(await callbacks.due(now + timedelta(hours=2))) == 2
    async with db.session() as s:
        cancelled = (
            await s.execute(
                select(func.count())
                .select_from(cb_t)
                .where(cb_t.c.chat_id == chat)
                .where(cb_t.c.state == "cancelled")
            )
        ).scalar_one()
    assert cancelled == 2


async def test_scan_renew_failure_stops_worker_and_continues(
    monkeypatch,
) -> None:
    import asyncio

    from dxkuma_agent.storage import claims as claim_cfg

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    callbacks = SqlCallbacks(db)
    now = datetime.now(UTC)
    await callbacks.add(
        "onebot12:private:1", content="a", fire_at=now - timedelta(seconds=1)
    )
    await callbacks.add(
        "onebot12:private:2", content="b", fire_at=now - timedelta(seconds=1)
    )
    monkeypatch.setattr(claim_cfg, "CLAIM_LEASE_SECONDS", 0.06)
    cancelled: list[str] = []

    async def broken_renew(*args, **kwargs) -> bool:
        raise RuntimeError("renew failed")

    callbacks.renew = broken_renew  # type: ignore[method-assign]

    async def tick(_chat_key: object, content: str, _job_id: str) -> bool:
        try:
            await asyncio.sleep(0.09)
        except asyncio.CancelledError:
            cancelled.append(content)
            raise
        return True

    try:
        try:
            await asyncio.wait_for(
                scan(
                    callbacks,
                    tick,
                    Audit(),
                    now=now,
                    is_busy=lambda _c: False,
                    max_attempts=3,
                    backoff_seconds=0,
                ),
                timeout=1.0,
            )
        except RuntimeError:
            pass
        assert sorted(cancelled) == ["a", "b"]
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(cb_t.c.state, cb_t.c.attempts).order_by(cb_t.c.created_at)
                )
            ).all()
        assert sorted((state, attempts) for state, attempts in rows) == [
            ("pending", 1),
            ("pending", 1),
        ]
    finally:
        await db.dispose()


async def test_scan_retry_backoff_uses_actual_failure_time() -> None:
    from dxkuma_agent.storage import claims as claim_cfg

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    callbacks = SqlCallbacks(db)
    actual = claim_cfg.utcnow()
    stale_now = actual - timedelta(seconds=180)
    await callbacks.add(
        "onebot12:private:1",
        content="x",
        fire_at=stale_now - timedelta(seconds=1),
    )

    async def fail(_chat_key: object, _content: str, _job_id: str) -> bool:
        return False

    try:
        await scan(
            callbacks,
            fail,
            Audit(),
            now=stale_now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=60,
        )
        assert await callbacks.due(actual) == []
        async with db.session() as s:
            row = (await s.execute(select(cb_t.c.attempts, cb_t.c.fire_at))).one()
        assert row.attempts == 1
        assert row.fire_at is not None
        fire_at = row.fire_at
        if fire_at.tzinfo is None:
            fire_at = fire_at.replace(tzinfo=UTC)
        assert fire_at > actual + timedelta(seconds=59)
    finally:
        await db.dispose()
