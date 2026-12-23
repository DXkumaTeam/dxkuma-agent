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


async def test_sqlite_upgrade_adds_cost_task_id(tmp_path: Path) -> None:
    path = tmp_path / "legacy-cost.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE cost (
            id VARCHAR(32) PRIMARY KEY,
            pool VARCHAR(16) NOT NULL,
            amount FLOAT NOT NULL,
            tokens INTEGER NOT NULL DEFAULT 0,
            input_tokens INTEGER NOT NULL DEFAULT 0,
            cache_read_tokens INTEGER NOT NULL DEFAULT 0,
            cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
            chat_id VARCHAR(128) NOT NULL DEFAULT '',
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        INSERT INTO cost(id, pool, amount, tokens) VALUES ('old', 'reply', 1.0, 5);
        """
    )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        async with db.session() as s:
            await s.execute(sent_t.select())
    finally:
        await db.dispose()
    conn = sqlite3.connect(path)
    try:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(cost)")}
        indexes = {row[1] for row in conn.execute("PRAGMA index_list(cost)").fetchall()}
        row = conn.execute(
            "SELECT pool, tokens, task_id FROM cost WHERE id = 'old'"
        ).fetchone()
    finally:
        conn.close()
    assert "task_id" in cols
    assert "ix_cost_task_id" in indexes
    assert row == ("reply", 5, None)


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


async def test_sqlite_old_audit_recovery_backfills_job_recovery(
    tmp_path: Path,
) -> None:
    import json

    from sqlalchemy import text

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    path = tmp_path / "old-recovery.db"
    conn = sqlite3.connect(path)
    started = {
        "job_id": "old-job",
        "round_id": "r-start",
        "owner_token": "old-token",
    }
    pending = {
        "job_id": "old-job",
        "round_id": "r-journal",
        "pending_outcome": "silent",
        "payload": {"events": [{"description": "旧负载"}]},
        "senders": [["u1", "甲"]],
        "profiles": [{"key": "k", "value": "v"}],
        "owner_token": "old-token",
    }
    conn.executescript(
        """
        CREATE TABLE audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind VARCHAR(64) NOT NULL,
            chat_id VARCHAR(128),
            ts DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            payload JSON NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO audit (kind, chat_id, ts, payload) VALUES (?, ?, ?, ?)",
        (
            "job_execution_started",
            "chat-old",
            "2026-01-01 00:00:00",
            json.dumps(started, ensure_ascii=False),
        ),
    )
    conn.execute(
        "INSERT INTO audit (kind, chat_id, ts, payload) VALUES (?, ?, ?, ?)",
        (
            "job_pending_recovery",
            "chat-old",
            "2026-01-01 00:00:01",
            json.dumps(pending, ensure_ascii=False),
        ),
    )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        async with db.session() as s:
            await s.execute(text("DELETE FROM audit"))
        outcomes = SqlJobOutcomes(db)
        marker = await outcomes.started("old-job")
        journal = await outcomes.journaled_pending("old-job")
    finally:
        await db.dispose()
    assert marker is not None
    assert (marker.outcome, marker.round_id) == ("uncertain", "r-start")
    assert journal is not None
    assert (journal.outcome, journal.pending_outcome) == ("pending", "silent")
    assert journal.payload == pending["payload"]
    assert journal.senders == pending["senders"]
    assert journal.profiles == pending["profiles"]


async def test_sqlite_upgrade_repairs_interrupted_job_recovery_backfill(
    tmp_path: Path, monkeypatch
) -> None:
    import json

    import dxkuma_agent.storage.engine as engine_mod
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    path = tmp_path / "interrupted-recovery.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind VARCHAR(64) NOT NULL,
            chat_id VARCHAR(128),
            ts DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            payload JSON NOT NULL
        );
        """
    )
    for kind, payload in (
        (
            "job_execution_started",
            {"job_id": "old-job", "round_id": "r-start", "owner_token": "tok"},
        ),
        (
            "job_pending_recovery",
            {
                "job_id": "old-job",
                "round_id": "r-journal",
                "pending_outcome": "silent",
                "payload": {"events": [{"description": "旧负载"}]},
                "senders": [["u1", "甲"]],
                "profiles": [{"key": "k", "value": "v"}],
                "owner_token": "tok",
            },
        ),
    ):
        conn.execute(
            "INSERT INTO audit (kind, chat_id, ts, payload) VALUES (?, ?, ?, ?)",
            (
                kind,
                "chat-old",
                "2026-01-01 00:00:00",
                json.dumps(payload, ensure_ascii=False),
            ),
        )
    conn.commit()
    conn.close()

    original = engine_mod.backfill_job_recovery

    def failing_once(_conn) -> int:
        raise RuntimeError("backfill interrupted")

    monkeypatch.setattr(engine_mod, "backfill_job_recovery", failing_once)
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        try:
            await db.create_all()
        except RuntimeError:
            pass
        else:
            raise AssertionError("backfill exception expected")
    finally:
        await db.dispose()

    monkeypatch.setattr(engine_mod, "backfill_job_recovery", original)
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        outcomes = SqlJobOutcomes(db)
        marker = await outcomes.started("old-job")
        journal = await outcomes.journaled_pending("old-job")
    finally:
        await db.dispose()
    assert marker is not None and marker.round_id == "r-start"
    assert journal is not None and journal.pending_outcome == "silent"
    assert journal.payload == {"events": [{"description": "旧负载"}]}


async def test_sqlite_upgrade_fills_missing_job_recovery_without_duplicates(
    tmp_path: Path, monkeypatch
) -> None:
    import json

    from sqlalchemy import text

    import dxkuma_agent.storage.engine as engine_mod
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    path = tmp_path / "partial-recovery.db"
    original = engine_mod.backfill_job_recovery
    monkeypatch.setattr(engine_mod, "backfill_job_recovery", lambda _conn: 0)
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
    finally:
        await db.dispose()
    monkeypatch.setattr(engine_mod, "backfill_job_recovery", original)

    audit_rows = []
    for job_id, payload_body in (
        (
            "partial-job",
            {"events": [{"description": "已有部分记录"}]},
        ),
        (
            "missing-job",
            {"events": [{"description": "缺失记录"}]},
        ),
    ):
        audit_rows.append(
            (
                "job_pending_recovery",
                "chat-old",
                "2026-01-01 00:00:01",
                json.dumps(
                    {
                        "job_id": job_id,
                        "round_id": f"round-{job_id}",
                        "pending_outcome": "silent",
                        "payload": payload_body,
                        "senders": [["u1", "甲"]],
                        "profiles": [],
                        "owner_token": "old-token",
                    },
                    ensure_ascii=False,
                ),
            )
        )
    conn = sqlite3.connect(path)
    conn.executemany(
        "INSERT INTO audit (kind, chat_id, ts, payload) VALUES (?, ?, ?, ?)",
        audit_rows,
    )
    conn.execute(
        "INSERT INTO job_recovery (job_id, chat_id, journal_round_id, "
        "journal_pending_outcome, journal_payload, journal_owner_token, "
        "journal_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "partial-job",
            "chat-old",
            "round-partial-job",
            "silent",
            json.dumps({"events": [{"description": "已有部分记录"}]}),
            "old-token",
            "2026-01-01 00:00:01",
            "2026-01-01 00:00:01",
            "2026-01-01 00:00:01",
        ),
    )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        outcomes = SqlJobOutcomes(db)
        partial = await outcomes.journaled_pending("partial-job")
        missing = await outcomes.journaled_pending("missing-job")
        async with db.session() as s:
            count = (
                await s.execute(text("SELECT COUNT(*) FROM job_recovery"))
            ).scalar_one()
    finally:
        await db.dispose()
    assert count == 2
    assert partial is not None and partial.payload == {
        "events": [{"description": "已有部分记录"}]
    }
    assert missing is not None and missing.payload == {
        "events": [{"description": "缺失记录"}]
    }


async def test_sqlite_upgrade_summarizes_legacy_recovery_audit_before_cleanup(
    tmp_path: Path,
) -> None:
    import json
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import text

    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    class Vecs:
        async def delete(self, collection: str, point: object) -> None: ...

    path = tmp_path / "legacy-recovery-cleanup.db"
    old_ts = (datetime.now(UTC) - timedelta(days=40)).strftime("%Y-%m-%d %H:%M:%S")
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind VARCHAR(64) NOT NULL,
            chat_id VARCHAR(128),
            ts DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            payload JSON NOT NULL
        );
        """
    )
    for kind, body in (
        (
            "job_execution_started",
            {
                "job_id": "active",
                "round_id": "r-start",
                "owner_token": "old-token",
                "forget_version": 0,
            },
        ),
        (
            "job_pending_recovery",
            {
                "job_id": "active",
                "round_id": "r-journal",
                "pending_outcome": "silent",
                "payload": {"events": [{"description": "不丢失"}]},
                "senders": [["u1", "甲"]],
                "profiles": [{"key": "k", "value": "v"}],
                "owner_token": "old-token",
                "forget_version": 0,
            },
        ),
    ):
        conn.execute(
            "INSERT INTO audit (kind, chat_id, ts, payload) VALUES (?, ?, ?, ?)",
            (
                kind,
                "chat-old",
                old_ts,
                json.dumps(body, ensure_ascii=False),
            ),
        )
    conn.commit()
    conn.close()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        await db.create_all()
        now = datetime.now(UTC)
        async with db.session() as s:
            await s.execute(
                job_t.insert().values(
                    id="active",
                    kind="linger",
                    chat_id="chat-old",
                    fire_at=now + timedelta(hours=1),
                    payload={},
                    state="pending",
                )
            )
        await cleanup(db, Vecs(), days=30)
        async with db.session() as s:
            traces = [
                (kind, json.loads(body) if isinstance(body, str) else body)
                for kind, body in (
                    await s.execute(text("SELECT kind, payload FROM audit ORDER BY id"))
                ).all()
            ]
            token = (
                await s.execute(
                    text(
                        "SELECT journal_owner_token FROM job_recovery "
                        "WHERE job_id = 'active'"
                    )
                )
            ).scalar_one()
        journal = await SqlJobOutcomes(db).journaled_pending("active")
    finally:
        await db.dispose()
    assert len(traces) == 2
    for _kind, body in traces:
        assert "old-token" not in body
        assert "payload" not in body
        assert "senders" not in body
        assert "profiles" not in body
        assert body["job_id"] == "active"
    assert token == "old-token"
    assert journal is not None
    assert journal.payload == {"events": [{"description": "不丢失"}]}


async def test_sqlite_upgrade_rejects_incompatible_delegate_cost_column(
    tmp_path: Path,
) -> None:
    import pytest

    path = tmp_path / "bad-column.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(path)
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = 'delegate_task'"
    ).fetchone()[0]
    conn.execute("ALTER TABLE delegate_task RENAME TO old_delegate")
    conn.execute(
        ddl.replace(
            "cost_tokens INTEGER",
            "cost_tokens TEXT NOT NULL DEFAULT 'invalid'",
        )
    )
    conn.execute("DROP TABLE old_delegate")
    conn.commit()
    conn.close()
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="cost_tokens"):
            await db.create_all()
    finally:
        await db.dispose()


async def test_sqlite_upgrade_adds_pending_cost_ledger(tmp_path: Path) -> None:
    from sqlalchemy import text

    path = tmp_path / "legacy-delegate.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE pending_cost")
    for column in (
        "cost_tokens",
        "cost_cache_read",
        "cost_cache_creation",
        "forget_version",
    ):
        conn.execute(f"ALTER TABLE delegate_task DROP COLUMN {column}")
    conn.execute(
        "INSERT INTO delegate_task (id, chat_id, prompt, state) "
        "VALUES ('old', 'c', 'p', 'done')"
    )
    conn.commit()
    conn.close()
    db = Database(dsn)
    try:
        await db.create_all()
        async with db.session() as s:
            cols = [
                row[1]
                for row in (
                    await s.execute(text("PRAGMA table_info(pending_cost)"))
                ).all()
            ]
            restored = {
                row[1]
                for row in (
                    await s.execute(text("PRAGMA table_info(delegate_task)"))
                ).all()
            }
            old_id = (
                await s.execute(text("SELECT id FROM delegate_task WHERE id = 'old'"))
            ).scalar_one_or_none()
        assert "task_id" in cols
        assert "charge_key" in cols
        assert {"cost_tokens", "cost_cache_read", "forget_version"} <= restored
        assert old_id == "old"
    finally:
        await db.dispose()


async def test_sqlite_upgrade_backfills_legacy_delegate_cost_into_ledger(
    tmp_path: Path,
) -> None:
    from sqlalchemy import text

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import pending_cost as pc_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    path = tmp_path / "legacy-pending-cost.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(path)
    old = "2026-12-20 12:00:00"
    conn.execute("DROP TABLE pending_cost")
    conn.execute(
        "INSERT INTO delegate_task "
        "(id, chat_id, prompt, state, cost_tokens, cost_cache_read, "
        "cost_cache_creation, updated_at) VALUES ('t42', 'c', 'p', 'done', "
        "42, 5, 3, ?)",
        (old,),
    )
    conn.execute(
        "INSERT INTO delegate_task "
        "(id, chat_id, prompt, state, cost_tokens, cost_cache_read, "
        "cost_cache_creation, updated_at) VALUES ('tzero', 'c', 'p', 'done', "
        "0, NULL, NULL, ?)",
        (old,),
    )
    conn.commit()
    conn.close()

    db = Database(dsn)
    try:
        await db.create_all()
        async with db.session() as s:
            first = {
                row["task_id"]: dict(row)
                for row in (await s.execute(pc_t.select())).mappings().all()
            }
        assert set(first) == {"t42", "tzero"}
        assert (
            first["t42"]["tokens"],
            first["t42"]["cache_read"],
            first["t42"]["cache_creation"],
        ) == (42, 5, 3)
        assert (
            first["tzero"]["tokens"],
            first["tzero"]["cache_read"],
            first["tzero"]["cache_creation"],
        ) == (0, 0, 0)
        assert first["t42"]["incurred_at"] is not None
    finally:
        await db.dispose()

    # 重复启动不重复追加、不改写既有台账时间。
    db = Database(dsn)
    try:
        await db.create_all()
        async with db.session() as s:
            second = {
                row["task_id"]: dict(row)
                for row in (await s.execute(pc_t.select())).mappings().all()
            }
        assert {
            key: (row["tokens"], row["created_at"]) for key, row in second.items()
        } == {key: (row["tokens"], row["created_at"]) for key, row in first.items()}

        await forget_chat(db, NoopVectors(), "c")
        store = SqlDelegate(db)
        cost = SqlCost(db)

        async def run(prompt: str, chat_id: str) -> str:
            return RunText("ok", 0)

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        await delegator.flush_pending_callbacks()
        used = await cost.used_tokens("delegate", days=30)
        remaining = await store.pending_cost_entries()
        async with db.session() as s:
            legacy_ids = (
                (await s.execute(text("SELECT id FROM delegate_task"))).scalars().all()
            )
    finally:
        await db.dispose()
    assert legacy_ids == []
    assert used == 42
    assert remaining == []


async def test_sqlite_upgrade_rejects_broken_pending_cost_shape(
    tmp_path: Path,
) -> None:
    import pytest

    path = tmp_path / "broken-pending-cost.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE pending_cost")
    conn.execute("CREATE TABLE pending_cost (task_id VARCHAR(64) PRIMARY KEY)")
    conn.commit()
    conn.close()
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="pending_cost"):
            await db.create_all()
    finally:
        await db.dispose()


async def test_sqlite_upgrade_rejects_smallint_delegate_cost_column(
    tmp_path: Path,
) -> None:
    import pytest

    path = tmp_path / "smallint-delegate.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(path)
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = 'delegate_task'"
    ).fetchone()[0]
    conn.execute("ALTER TABLE delegate_task RENAME TO old_delegate")
    conn.execute(ddl.replace("cost_tokens INTEGER", "cost_tokens SMALLINT"))
    conn.execute("DROP TABLE old_delegate")
    conn.commit()
    conn.close()
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="cost_tokens"):
            await db.create_all()
    finally:
        await db.dispose()


async def test_sqlite_upgrade_rejects_bad_pending_index_and_defaults(
    tmp_path: Path,
) -> None:
    import pytest

    async def prepare(name: str, mutate) -> str:
        path = tmp_path / name
        dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
        db = Database(dsn)
        await db.create_all()
        await db.dispose()
        conn = sqlite3.connect(path)
        mutate(conn)
        conn.commit()
        conn.close()
        return dsn

    def unique_index(conn: sqlite3.Connection) -> None:
        conn.execute("DROP INDEX ix_pending_cost_chat_id")
        conn.execute(
            "CREATE UNIQUE INDEX ix_pending_cost_chat_id ON pending_cost(chat_id)"
        )

    dsn = await prepare("unique-index.db", unique_index)
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="唯一"):
            await db.create_all()
    finally:
        await db.dispose()

    def fixed_default(conn: sqlite3.Connection) -> None:
        conn.execute("DROP TABLE pending_cost")
        conn.execute(
            "CREATE TABLE pending_cost ("
            "task_id VARCHAR(64) NOT NULL, charge_key VARCHAR(32) NOT NULL, "
            "chat_id VARCHAR(128) NOT NULL, "
            "tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_read INTEGER NOT NULL DEFAULT 0, "
            "cache_creation INTEGER NOT NULL DEFAULT 0, "
            "incurred_at DATETIME, "
            "created_at DATETIME NOT NULL DEFAULT '2001-01-01 00:00:00', "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "PRIMARY KEY (task_id, charge_key))"
        )
        conn.execute("CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)")

    dsn = await prepare("fixed-default.db", fixed_default)
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="默认值"):
            await db.create_all()
    finally:
        await db.dispose()

    def broken_event(conn: sqlite3.Connection) -> None:
        conn.execute("DROP TABLE pending_cost_event")
        conn.execute(
            "CREATE TABLE pending_cost_event (task_id VARCHAR(64) PRIMARY KEY)"
        )

    dsn = await prepare("broken-event.db", broken_event)
    db = Database(dsn)
    try:
        with pytest.raises(RuntimeError, match="pending_cost_event"):
            await db.create_all()
    finally:
        await db.dispose()


async def test_sqlite_upgrade_repairs_partial_event_and_rejects_extra_event_index(
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime

    import pytest

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.sdk_text import RunText
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import pending_cost_event as pce_t

    path = tmp_path / "partial-event.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
        "cache_read, cache_creation, incurred_at, created_at, updated_at) "
        "VALUES ('t1', 'base', 'c1', 42, 0, 0, ?, ?, ?)",
        (now, now, now),
    )
    conn.execute(
        "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
        "chat_id, tokens, cache_read, cache_creation, incurred_at, created_at, "
        "updated_at) VALUES ('t1', 'base', 'base', 'other', 1, 0, 0, ?, ?, ?)",
        (now, now, now),
    )
    conn.commit()
    conn.close()
    db = Database(dsn)
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:
        async with db.session() as s:
            events = (await s.execute(pce_t.select())).mappings().all()
        assert [(row["chat_id"], row["tokens"]) for row in events] == [
            ("c1", 1),
            ("c1", 41),
        ]

        async def run(prompt: str, chat_id: str) -> str:
            return RunText("ok", 0)

        delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
        await delegator.flush_pending_callbacks("c1")
        assert await cost.used_tokens("delegate", days=30) == 42
        assert await store.pending_cost_entries() == []
    finally:
        await db.dispose()

    bad_path = tmp_path / "extra-event-index.db"
    bad_dsn = f"sqlite+aiosqlite:///{bad_path.as_posix()}"
    db = Database(bad_dsn)
    await db.create_all()
    await db.dispose()
    conn = sqlite3.connect(bad_path)
    conn.execute("CREATE UNIQUE INDEX extra_unique ON pending_cost_event(task_id)")
    conn.commit()
    conn.close()
    db = Database(bad_dsn)
    try:
        with pytest.raises(RuntimeError, match="pending_cost_event"):
            await db.create_all()
    finally:
        await db.dispose()


async def test_sqlite_upgrade_marks_old_synthetic_and_absorbs_replay(
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import pending_cost_legacy as pcl_t

    path = tmp_path / "legacy-synthetic.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    store = SqlDelegate(db)
    task_id = await store.create("c1", "历史任务")
    await store.finish(task_id, state="done", result="ok")
    await db.dispose()
    old = "2026-12-20 12:00:00"
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE pending_cost_legacy")
    conn.execute(
        "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
        "cache_read, cache_creation, incurred_at, created_at, updated_at) "
        "VALUES (?, 'base', 'c1', 42, 0, 0, ?, ?, ?)",
        (task_id, old, old, old),
    )
    conn.execute(
        "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
        "chat_id, tokens, cache_read, cache_creation, incurred_at, created_at, "
        "updated_at) VALUES (?, 'base', 'base', 'c1', 42, 0, 0, ?, ?, ?)",
        (task_id, old, old, old),
    )
    conn.execute(
        "UPDATE delegate_task SET cost_tokens = 42, cost_cache_read = 0, "
        "cost_cache_creation = 0, updated_at = ? WHERE id = ?",
        (old, task_id),
    )
    conn.commit()
    conn.close()

    db = Database(dsn)
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, SqlCallbacks(db), run, cost=cost)
    try:
        async with db.session() as s:
            markers = (await s.execute(pcl_t.select())).mappings().all()
        assert [(row["task_id"], row["tokens"]) for row in markers] == [(task_id, 42)]
        await delegator.flush_pending_callbacks("c1")
        assert await cost.used_tokens("delegate", days=30) == 42
        assert await store.add_pending_cost(
            task_id,
            tokens=1,
            chat_id="c1",
            cost_key="base",
            event_key="known",
            incurred_at=datetime(2026, 12, 20, 12, tzinfo=UTC),
        )
        assert await store.pending_cost_entries(task_id=task_id) == []
        await delegator.flush_pending_callbacks("c1")
        assert await cost.used_tokens("delegate", days=30) == 42
    finally:
        await db.dispose()


async def test_sqlite_upgrade_backfill_preserves_conflicting_event_balance(
    tmp_path: Path,
) -> None:
    import uuid

    path = tmp_path / "conflict-backfill.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    now = "2026-12-20 12:00:00"
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
        "cache_read, cache_creation, incurred_at, created_at, updated_at) "
        "VALUES ('amount', 'base', 'c1', 42, 0, 0, ?, ?, ?)",
        (now, now, now),
    )
    conn.execute(
        "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
        "chat_id, tokens, cache_read, cache_creation, incurred_at, created_at, "
        "updated_at) VALUES ('amount', 'base', 'known', 'c1', 1, 0, 0, ?, ?, ?)",
        (now, now, now),
    )
    cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:amount:base:known").hex
    conn.execute(
        "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, created_at) "
        "VALUES (?, 'delegate', 0.0, 9, 'amount', 'c1', ?)",
        (cost_id, now),
    )
    conn.commit()
    conn.close()
    db = Database(dsn)
    try:
        await db.create_all()
        async with db.session() as s:
            from sqlalchemy import text

            pending = (
                await s.execute(
                    text("SELECT tokens FROM pending_cost WHERE task_id = 'amount'")
                )
            ).scalar_one()
            events = (
                await s.execute(
                    text(
                        "SELECT sum(tokens) FROM pending_cost_event "
                        "WHERE task_id = 'amount'"
                    )
                )
            ).scalar_one()
            conflicts = (
                await s.execute(
                    text(
                        "SELECT kind FROM pending_cost_conflict "
                        "WHERE task_id = 'amount'"
                    )
                )
            ).all()
    finally:
        await db.dispose()
    assert pending == 33
    assert events == 33
    assert [row[0] for row in conflicts] == ["event_amount_mismatch"]
