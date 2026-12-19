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
