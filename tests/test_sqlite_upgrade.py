import sqlite3
from pathlib import Path

from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.schedule import SqlSchedule
from dxkuma_agent.storage.tables import sent as sent_t


async def test_old_sqlite_file_upgrades_columns_and_delivered(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE callback (
            id VARCHAR(32) PRIMARY KEY,
            chat_id VARCHAR(128) NOT NULL,
            kind VARCHAR(32) NOT NULL,
            payload JSON NOT NULL,
            state VARCHAR(16) NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            fire_at DATETIME,
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE scheduled_job (
            id VARCHAR(32) PRIMARY KEY,
            kind VARCHAR(32) NOT NULL,
            chat_id VARCHAR(128) NOT NULL,
            fire_at DATETIME NOT NULL,
            payload JSON NOT NULL,
            state VARCHAR(16) NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE sent (
            key VARCHAR(32) PRIMARY KEY,
            round_id VARCHAR(32) NOT NULL,
            chat_id VARCHAR(128) NOT NULL,
            message_id VARCHAR(128),
            content TEXT NOT NULL,
            expects_reply BOOLEAN NOT NULL,
            quote_message_id VARCHAR(128),
            recalled BOOLEAN NOT NULL,
            edit_count INTEGER NOT NULL,
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        INSERT INTO sent(key, round_id, chat_id, message_id, content,
                         expects_reply, recalled, edit_count)
        VALUES ('old', 'r1', 'c', 'm1', 'hi', 0, 0, 0);
        """
    )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        assert await SqlSchedule(db).recover_claimed() == 0
        assert await SqlCallbacks(db).recover_claimed() == 0
        async with db.session() as s:
            row = (
                (await s.execute(sent_t.select().where(sent_t.c.key == "old")))
                .mappings()
                .one()
            )
        assert row["delivered"] == 1
        assert row["job_id"] is None
    finally:
        await db.dispose()


async def test_sqlite_upgrade_repairs_unbackfilled_delivered(
    tmp_path: Path,
) -> None:
    path = tmp_path / "middle.db"
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    await db.create_all()
    async with db.session() as s:
        await s.execute(
            sent_t.insert().values(
                key="k1",
                round_id="r1",
                chat_id="c",
                message_id="m1",
                content="hi",
                expects_reply=False,
                recalled=False,
                edit_count=0,
                delivered=False,
            )
        )
    await db.dispose()

    for _ in range(2):
        db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
        try:
            await db.create_all()
            async with db.session() as s:
                row = (
                    (await s.execute(sent_t.select().where(sent_t.c.key == "k1")))
                    .mappings()
                    .one()
                )
            assert row["delivered"] == 1
        finally:
            await db.dispose()


async def test_sqlite_upgrade_clears_result_on_delegate_duplicates(
    tmp_path: Path,
) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import delegate_task as delegate_t

    path = tmp_path / "delegate-dup.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE delegate_task (
            id VARCHAR(32) PRIMARY KEY,
            chat_id VARCHAR(128) NOT NULL,
            prompt TEXT NOT NULL,
            state VARCHAR(16) NOT NULL DEFAULT 'running',
            preemptible BOOLEAN NOT NULL DEFAULT 0,
            result TEXT,
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        INSERT INTO delegate_task(
            id, chat_id, prompt, state, result, created_at, updated_at
        )
        VALUES ('old', 'c', 'a', 'running', 'stale', '2026-01-01 00:00:00',
                '2026-01-01 00:00:00');
        INSERT INTO delegate_task(
            id, chat_id, prompt, state, result, created_at, updated_at
        )
        VALUES ('new', 'c', 'b', 'running', NULL, '2026-01-02 00:00:00',
                '2026-01-02 00:00:00');
        """
    )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        async with db.session() as s:
            row = (
                (await s.execute(select(delegate_t).where(delegate_t.c.id == "old")))
                .mappings()
                .one()
            )
        assert row["state"] == "interrupted"
        assert row["result"] is None
    finally:
        await db.dispose()
