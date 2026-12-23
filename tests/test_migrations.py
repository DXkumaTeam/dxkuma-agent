import importlib.util
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.exc import IntegrityError

VERSIONS = Path(__file__).resolve().parents[1] / "migrations" / "versions"


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, VERSIONS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_0026_resolves_duplicate_running_rows_before_unique_index() -> None:
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE delegate_task ("
            "id VARCHAR(32) PRIMARY KEY, chat_id VARCHAR(128), prompt TEXT, "
            "state VARCHAR(16), preemptible BOOLEAN, result TEXT, "
            "created_at TIMESTAMP, updated_at TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO delegate_task "
            "(id, chat_id, prompt, state, created_at, updated_at) VALUES "
            "('old', 'g1', 'p', 'running', '2026-01-01', '2026-01-01'), "
            "('new', 'g1', 'p', 'running', '2026-01-02', '2026-01-02'), "
            "('other', 'g2', 'p', 'running', '2026-01-01', '2026-01-01')"
        )
        migration = _load("0026_delegate_running_unique")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()

        states = dict(
            conn.execute(sa.text("SELECT id, state FROM delegate_task")).all()
        )
        assert states == {"old": "interrupted", "new": "running", "other": "running"}
        result = conn.execute(
            sa.text("SELECT result FROM delegate_task WHERE id = 'old'")
        ).scalar_one()
        assert result is None
        indexes = sa.inspect(conn).get_indexes("delegate_task")
        assert any(index["name"] == "uq_delegate_running_chat" for index in indexes)


def test_0035_accepts_index_created_by_initial_migration() -> None:
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        initial = _load("0001_initial")
        with Operations.context(MigrationContext.configure(conn)):
            initial.upgrade()
        indexes = sa.inspect(conn).get_indexes("scheduled_job")
        assert any(
            index["name"] == "uq_scheduled_active_chat_kind" for index in indexes
        )

        migration = _load("0035_scheduled_active_unique")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
        indexes = sa.inspect(conn).get_indexes("scheduled_job")
        assert any(
            index["name"] == "uq_scheduled_active_chat_kind" for index in indexes
        )

        with Operations.context(MigrationContext.configure(conn)):
            migration.downgrade()
            migration.downgrade()
        indexes = sa.inspect(conn).get_indexes("scheduled_job")
        assert not any(
            index["name"] == "uq_scheduled_active_chat_kind" for index in indexes
        )


def test_0035_resolves_duplicates_and_clears_old_claim_before_index() -> None:
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE scheduled_job ("
            "id VARCHAR(32) PRIMARY KEY, chat_id VARCHAR(128), kind VARCHAR(32), "
            "state VARCHAR(16), claim_token VARCHAR(32), claimed_at TIMESTAMP, "
            "created_at TIMESTAMP, updated_at TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO scheduled_job "
            "(id, chat_id, kind, state, claim_token, claimed_at, "
            "created_at, updated_at) VALUES "
            "('old', 'g1', 'linger', 'claimed', 'tok-old', '2026-01-03', "
            "'2026-01-01', '2026-01-03'), "
            "('new', 'g1', 'linger', 'pending', NULL, NULL, "
            "'2026-01-02', '2026-01-02'), "
            "('other', 'g2', 'linger', 'pending', NULL, NULL, "
            "'2026-01-01', '2026-01-01')"
        )
        migration = _load("0035_scheduled_active_unique")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            migration.upgrade()

        rows = conn.execute(
            sa.text(
                "SELECT id, state, claim_token, claimed_at FROM scheduled_job "
                "ORDER BY id"
            )
        ).all()
        assert rows == [
            ("new", "pending", None, None),
            ("old", "cancelled", None, None),
            ("other", "pending", None, None),
        ]
        indexes = sa.inspect(conn).get_indexes("scheduled_job")
        assert any(
            index["name"] == "uq_scheduled_active_chat_kind" for index in indexes
        )
        try:
            conn.exec_driver_sql(
                "INSERT INTO scheduled_job "
                "(id, chat_id, kind, state, created_at, updated_at) VALUES "
                "('dup', 'g2', 'linger', 'claimed', '2026-01-04', '2026-01-04')"
            )
        except IntegrityError:
            pass
        else:
            raise AssertionError("active duplicate was accepted")
        conn.rollback()


def test_0038_marks_legacy_pending_callback_state_unknown() -> None:
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE delegate_task ("
            "id VARCHAR(32) PRIMARY KEY, state VARCHAR(16) NOT NULL, "
            "pending_state VARCHAR(16))"
        )
        conn.exec_driver_sql(
            "INSERT INTO delegate_task (id, state, pending_state) VALUES "
            "('legacy', 'callback_pending', NULL), "
            "('known', 'callback_pending', 'failed'), "
            "('done', 'done', NULL)"
        )
        migration = _load("0038_delegate_legacy_pending_state")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
        rows = dict(
            conn.execute(sa.text("SELECT id, pending_state FROM delegate_task")).all()
        )
        assert rows == {
            "legacy": "uncertain",
            "known": "failed",
            "done": None,
        }


def test_0039_backfills_job_recovery_from_old_audit() -> None:
    import json

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE audit ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "kind VARCHAR(64) NOT NULL, chat_id VARCHAR(128), "
            "ts DATETIME NOT NULL, payload JSON NOT NULL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE chat_forget ("
            "chat_id VARCHAR(128) PRIMARY KEY, "
            "version INTEGER NOT NULL DEFAULT 0, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        conn.execute(
            sa.text("INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 2)")
        )
        started = {
            "job_id": "j1",
            "round_id": "r-start",
            "owner_token": "tok-1",
            "forget_version": 2,
        }
        journal = {
            "job_id": "j1",
            "round_id": "r-journal",
            "pending_outcome": "silent",
            "payload": {"events": [{"description": "旧"}]},
            "senders": [["u1", "甲"]],
            "profiles": [{"key": "k", "value": "v"}],
            "owner_token": "tok-2",
            "forget_version": 2,
        }
        for kind, ts, body in (
            ("job_execution_started", "2026-01-01 00:00:00", started),
            ("job_pending_recovery", "2026-01-01 00:00:01", journal),
        ):
            conn.execute(
                sa.text(
                    "INSERT INTO audit (kind, chat_id, ts, payload) "
                    "VALUES (:kind, :chat_id, :ts, :payload)"
                ),
                {
                    "kind": kind,
                    "chat_id": "c1",
                    "ts": ts,
                    "payload": json.dumps(body, ensure_ascii=False),
                },
            )
        conn.commit()
        migration = _load("0039_job_recovery_table")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            migration.upgrade()
        row = (
            conn.execute(
                sa.text(
                    "SELECT job_id, chat_id, started_round_id, "
                    "started_owner_token, started_forget_version, "
                    "journal_round_id, journal_pending_outcome, "
                    "journal_payload, journal_senders, journal_profiles, "
                    "journal_owner_token, journal_forget_version "
                    "FROM job_recovery WHERE job_id = 'j1'"
                )
            )
            .mappings()
            .one()
        )
        assert row["chat_id"] == "c1"
        assert row["started_round_id"] == "r-start"
        assert row["started_owner_token"] == "tok-1"
        assert row["started_forget_version"] == 2
        assert row["journal_round_id"] == "r-journal"
        assert row["journal_pending_outcome"] == "silent"
        assert json.loads(row["journal_payload"]) == journal["payload"]
        assert json.loads(row["journal_senders"]) == journal["senders"]
        assert json.loads(row["journal_profiles"]) == journal["profiles"]
        assert row["journal_owner_token"] == "tok-2"
        assert row["journal_forget_version"] == 2
        traces = [
            (kind, json.loads(body))
            for kind, body in conn.execute(
                sa.text("SELECT kind, payload FROM audit ORDER BY id")
            ).all()
        ]
        assert traces[0][0] == "job_execution_started"
        assert traces[1][0] == "job_pending_recovery"
        assert set(traces[0][1]) == {"job_id", "round_id", "forget_version"}
        assert set(traces[1][1]) == {
            "job_id",
            "round_id",
            "pending_outcome",
            "forget_version",
        }
        for _kind, body in traces:
            assert "owner_token" not in body
            assert "payload" not in body
            assert "senders" not in body
            assert "profiles" not in body
        with Operations.context(MigrationContext.configure(conn)):
            migration.downgrade()
        assert "job_recovery" not in sa.inspect(conn).get_table_names()


def test_backfill_job_recovery_batches_and_merges_partial_rows() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
    from dxkuma_agent.storage.tables import (
        audit as audit_t,
    )
    from dxkuma_agent.storage.tables import (
        job_recovery as jr_t,
    )

    engine = sa.create_engine("sqlite://")
    with engine.begin() as conn:
        audit_t.create(conn)
        jr_t.create(conn)
        rows = []
        for i in range(1200):
            job_id = f"batch-job-{i}"
            ts = datetime(2026, 1, 1, tzinfo=UTC)
            if i % 2 == 0:
                rows.append(
                    {
                        "kind": "job_execution_started",
                        "chat_id": f"chat-{i}",
                        "ts": ts,
                        "payload": {
                            "job_id": job_id,
                            "round_id": f"start-{i}",
                            "owner_token": f"start-token-{i}",
                            "forget_version": 0,
                        },
                    }
                )
            rows.append(
                {
                    "kind": "job_pending_recovery",
                    "chat_id": f"chat-{i}",
                    "ts": ts,
                    "payload": {
                        "job_id": job_id,
                        "round_id": f"journal-{i}",
                        "pending_outcome": "silent",
                        "payload": {"events": [{"description": f"负载-{i}"}]},
                        "senders": [["u1", "甲"]],
                        "profiles": [],
                        "owner_token": f"journal-token-{i}",
                        "forget_version": 0,
                    },
                }
            )
        conn.execute(audit_t.insert(), rows)
        conn.execute(
            jr_t.insert().values(
                job_id="batch-job-0",
                chat_id="chat-0",
                started_round_id="start-0",
                started_owner_token="start-token-0",
                started_forget_version=0,
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
                updated_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
        # 只写入了开始标记的部分回填行，其余字段应在批量回填中补齐。
        assert backfill_job_recovery(conn) == 1199
        assert backfill_job_recovery(conn) == 0
        count = conn.execute(sa.text("SELECT COUNT(*) FROM job_recovery")).scalar_one()
        partial = (
            conn.execute(
                sa.text("SELECT * FROM job_recovery WHERE job_id = 'batch-job-0'")
            )
            .mappings()
            .one()
        )
    assert count == 1200
    assert partial["started_round_id"] == "start-0"
    assert partial["started_owner_token"] == "start-token-0"
    assert partial["journal_round_id"] == "journal-0"
    assert partial["journal_pending_outcome"] == "silent"
    assert partial["journal_owner_token"] == "journal-token-0"
    import json

    payload = partial["journal_payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    assert payload == {"events": [{"description": "负载-0"}]}


def test_0040_downgrade_restores_full_audit_payload_for_0039() -> None:
    import json
    from datetime import UTC, datetime

    from dxkuma_agent.storage.tables import (
        audit as audit_t,
    )
    from dxkuma_agent.storage.tables import (
        job_recovery as jr_t,
    )

    engine = sa.create_engine("sqlite://")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with engine.begin() as conn:
        audit_t.create(conn)
        jr_t.create(conn)
        conn.exec_driver_sql(
            "CREATE TABLE chat_forget ("
            "chat_id VARCHAR(128) PRIMARY KEY, "
            "version INTEGER NOT NULL DEFAULT 0, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 2)"
        )
        conn.execute(
            jr_t.insert().values(
                job_id="j1",
                chat_id="c1",
                started_round_id="r-start",
                started_owner_token="tok-1",
                started_forget_version=2,
                started_at=now,
                journal_round_id="r-journal",
                journal_pending_outcome="silent",
                journal_payload={"events": [{"description": "旧"}]},
                journal_senders=[["u1", "甲"]],
                journal_profiles=[{"key": "k", "value": "v"}],
                journal_owner_token="tok-2",
                journal_forget_version=2,
                journal_at=now,
                created_at=now,
                updated_at=now,
            )
        )
    migration_40 = _load("0040_job_recovery_downgrade_restore")
    migration_39 = _load("0039_job_recovery_table")
    with engine.begin() as conn:
        with Operations.context(MigrationContext.configure(conn)):
            migration_40.upgrade()
            migration_40.downgrade()
        rows = conn.execute(
            sa.text("SELECT kind, payload FROM audit ORDER BY id")
        ).all()
        by_kind = {kind: json.loads(body) for kind, body in rows}
        assert by_kind["job_execution_started"] == {
            "job_id": "j1",
            "round_id": "r-start",
            "owner_token": "tok-1",
            "forget_version": 2,
        }
        journal = by_kind["job_pending_recovery"]
        assert journal["job_id"] == "j1"
        assert journal["round_id"] == "r-journal"
        assert journal["pending_outcome"] == "silent"
        assert journal["payload"] == {"events": [{"description": "旧"}]}
        assert journal["senders"] == [["u1", "甲"]]
        assert journal["profiles"] == [{"key": "k", "value": "v"}]
        assert journal["owner_token"] == "tok-2"
        assert journal["forget_version"] == 2
        with Operations.context(MigrationContext.configure(conn)):
            migration_39.downgrade()
            migration_39.upgrade()
        restored = (
            conn.execute(
                sa.text(
                    "SELECT started_round_id, started_owner_token, "
                    "started_forget_version, journal_round_id, "
                    "journal_pending_outcome, journal_payload, journal_senders, "
                    "journal_profiles, journal_owner_token, journal_forget_version "
                    "FROM job_recovery WHERE job_id = 'j1'"
                )
            )
            .mappings()
            .one()
        )
        assert restored["started_round_id"] == "r-start"
        assert restored["started_owner_token"] == "tok-1"
        assert restored["started_forget_version"] == 2
        assert restored["journal_round_id"] == "r-journal"
        assert restored["journal_pending_outcome"] == "silent"
        assert json.loads(restored["journal_payload"]) == {
            "events": [{"description": "旧"}]
        }
        assert json.loads(restored["journal_senders"]) == [["u1", "甲"]]
        assert json.loads(restored["journal_profiles"]) == [{"key": "k", "value": "v"}]
        assert restored["journal_owner_token"] == "tok-2"
        assert restored["journal_forget_version"] == 2


def test_backfill_job_recovery_keeps_one_execution_identity_across_batches() -> None:
    import json
    from datetime import UTC, datetime

    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    def seed(conn) -> None:
        audit_t.create(conn)
        jr_t.create(conn)
        conn.exec_driver_sql(
            "CREATE TABLE chat_forget ("
            "chat_id VARCHAR(128) PRIMARY KEY, "
            "version INTEGER NOT NULL DEFAULT 0, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 1)"
        )
        newer = {
            "job_id": "j1",
            "round_id": "round-new",
            "pending_outcome": "silent",
            "payload": {"events": [{"description": "新正文"}]},
            "senders": [["u1", "新"]],
            "profiles": [{"key": "k", "value": "new"}],
            "owner_token": "tok-new",
            "forget_version": 1,
        }
        older = {
            "job_id": "j1",
            "round_id": "round-old",
            "pending_outcome": "memory_failed",
            "payload": {"events": [{"description": "旧正文"}]},
            "senders": [["u1", "旧"]],
            "profiles": [{"key": "k", "value": "old"}],
            "owner_token": "tok-old",
            "forget_version": 0,
        }
        conn.execute(
            audit_t.insert(),
            [
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 2, tzinfo=UTC),
                    "payload": newer,
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": older,
                },
            ],
        )

    def read(conn) -> dict:
        row = (
            conn.execute(
                sa.text(
                    "SELECT journal_round_id, journal_pending_outcome, "
                    "journal_payload, journal_senders, journal_profiles, "
                    "journal_owner_token, journal_forget_version, journal_at "
                    "FROM job_recovery WHERE job_id = 'j1'"
                )
            )
            .mappings()
            .one()
        )
        result = dict(row)
        for column in (
            "journal_payload",
            "journal_senders",
            "journal_profiles",
        ):
            value = result[column]
            if isinstance(value, str):
                result[column] = json.loads(value)
        return result

    for batches in ([1], [1000], [1, 1000, 1]):
        engine = sa.create_engine("sqlite://")
        with engine.begin() as conn:
            seed(conn)
            for size in batches:
                backfill_job_recovery(conn, batch_size=size)
            row = read(conn)
            traces = conn.execute(
                sa.text(
                    "SELECT payload FROM audit WHERE kind = 'job_pending_recovery' "
                    "ORDER BY id"
                )
            ).all()
        assert row["journal_round_id"] == "round-new", batches
        assert row["journal_pending_outcome"] == "silent", batches
        assert row["journal_payload"] == {"events": [{"description": "新正文"}]}, (
            batches
        )
        assert row["journal_senders"] == [["u1", "新"]], batches
        assert row["journal_profiles"] == [{"key": "k", "value": "new"}], batches
        assert row["journal_owner_token"] == "tok-new", batches
        assert row["journal_forget_version"] == 1, batches
        assert {json.loads(body)["round_id"] for (body,) in traces} == {
            "round-new",
            "round-old",
        }, batches
        for (body,) in traces:
            assert "payload" not in json.loads(body)


def test_restore_job_recovery_batches_bounded_memory() -> None:
    import importlib.util
    import json
    import tracemalloc
    from datetime import UTC, datetime
    from pathlib import Path

    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    import dxkuma_agent.storage.recovery_backfill as recovery_backfill
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    engine = sa.create_engine("sqlite://")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with engine.begin() as conn:
        audit_t.create(conn)
        jr_t.create(conn)
        rows = []
        for i in range(2000):
            rows.append(
                {
                    "job_id": f"job-{i:05d}",
                    "chat_id": f"chat-{i % 10}",
                    "started_round_id": "r-start",
                    "started_owner_token": "tok-start",
                    "started_forget_version": 0,
                    "started_at": now,
                    "journal_round_id": "r-journal",
                    "journal_pending_outcome": "silent",
                    "journal_payload": {"events": [{"description": "x" * 200}]},
                    "journal_senders": [["u1", "甲"]],
                    "journal_profiles": [{"key": "k", "value": "v"}],
                    "journal_owner_token": "tok-journal",
                    "journal_forget_version": 0,
                    "journal_at": now,
                    "created_at": now,
                    "updated_at": now,
                }
            )
        conn.execute(jr_t.insert(), rows)
        restore = getattr(recovery_backfill, "restore_job_recovery_to_audit", None)
        tracemalloc.start()
        if restore is not None:
            inserted = restore(conn, batch_size=100)
        else:
            path = (
                Path(__file__).resolve().parents[1]
                / "migrations"
                / "versions"
                / "0040_job_recovery_downgrade_restore.py"
            )
            spec = importlib.util.spec_from_file_location("m0040_restore", path)
            assert spec is not None and spec.loader is not None
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            with Operations.context(MigrationContext.configure(conn)):
                module.downgrade()
            inserted = conn.execute(sa.text("SELECT COUNT(*) FROM audit")).scalar_one()
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        count = conn.execute(sa.text("SELECT COUNT(*) FROM audit")).scalar_one()
        journal = conn.execute(
            sa.text(
                "SELECT payload FROM audit WHERE kind = 'job_pending_recovery' "
                "AND payload LIKE '%job-01999%'"
            )
        ).scalar_one()
    assert inserted == 4000
    assert count == 4000
    assert peak < 1_000_000
    if isinstance(journal, str):
        journal = json.loads(journal)
    assert journal["payload"] == {"events": [{"description": "x" * 200}]}
    assert journal["senders"] == [["u1", "甲"]]
    assert journal["profiles"] == [{"key": "k", "value": "v"}]


def test_restore_job_recovery_to_audit_is_idempotent() -> None:
    import json
    from datetime import UTC, datetime

    from dxkuma_agent.storage.recovery_backfill import restore_job_recovery_to_audit
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    engine = sa.create_engine("sqlite://")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with engine.begin() as conn:
        audit_t.create(conn)
        jr_t.create(conn)
        conn.exec_driver_sql(
            "CREATE TABLE chat_forget ("
            "chat_id VARCHAR(128) PRIMARY KEY, "
            "version INTEGER NOT NULL DEFAULT 0, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO chat_forget (chat_id, version) VALUES ('c1', 2)"
        )
        conn.execute(
            jr_t.insert().values(
                job_id="j1",
                chat_id="c1",
                started_round_id="r-start",
                started_owner_token="tok-start",
                started_forget_version=2,
                started_at=now,
                journal_round_id="r-journal",
                journal_pending_outcome="silent",
                journal_payload={"events": [{"description": "旧正文"}]},
                journal_senders=[["u1", "甲"]],
                journal_profiles=[{"key": "k", "value": "v"}],
                journal_owner_token="tok-journal",
                journal_forget_version=2,
                journal_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        assert restore_job_recovery_to_audit(conn, batch_size=1) == 2
        assert restore_job_recovery_to_audit(conn, batch_size=1) == 0
        rows = conn.execute(
            sa.text("SELECT kind, payload FROM audit ORDER BY id")
        ).all()
    assert [kind for kind, _payload in rows] == [
        "job_execution_started",
        "job_pending_recovery",
    ]
    bodies = [json.loads(payload) for _kind, payload in rows]
    assert bodies[0]["owner_token"] == "tok-start"
    assert bodies[1]["owner_token"] == "tok-journal"
    assert bodies[1]["payload"] == {"events": [{"description": "旧正文"}]}


def test_backfill_explicit_null_fields_keep_execution_identity_across_batches() -> None:
    import json
    from datetime import UTC, datetime

    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    def seed(conn) -> None:
        from dxkuma_agent.storage.tables import chat_forget as cf_t

        audit_t.create(conn)
        jr_t.create(conn)
        cf_t.create(conn)
        conn.execute(
            cf_t.insert().values(chat_id="c1", version=2),
        )
        conn.execute(
            audit_t.insert(),
            [
                {
                    "kind": "job_execution_started",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 2, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-started",
                        "round_id": "round-new",
                        "owner_token": None,
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_execution_started",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-started",
                        "round_id": "round-old",
                        "owner_token": "tok-old",
                        "forget_version": 1,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 4, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-journal",
                        "round_id": "new-null",
                        "pending_outcome": "silent",
                        "payload": None,
                        "senders": None,
                        "profiles": None,
                        "owner_token": None,
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 3, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-journal",
                        "round_id": "new-summary",
                        "pending_outcome": "sent",
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-journal",
                        "round_id": "old-full",
                        "pending_outcome": "memory_failed",
                        "payload": {"events": [{"description": "旧正文"}]},
                        "senders": [["u1", "旧"]],
                        "profiles": [{"key": "k", "value": "old"}],
                        "owner_token": "tok-old-journal",
                        "forget_version": 1,
                    },
                },
            ],
        )

    def read(conn) -> tuple[dict, dict]:
        started = (
            conn.execute(
                sa.text(
                    "SELECT started_round_id, started_owner_token, "
                    "started_forget_version FROM job_recovery "
                    "WHERE job_id = 'j-started'"
                )
            )
            .mappings()
            .one()
        )
        journal = (
            conn.execute(
                sa.text(
                    "SELECT journal_round_id, journal_pending_outcome, "
                    "journal_payload, journal_senders, journal_profiles, "
                    "journal_owner_token, journal_forget_version "
                    "FROM job_recovery WHERE job_id = 'j-journal'"
                )
            )
            .mappings()
            .one()
        )
        journal_data = dict(journal)
        for column in ("journal_payload", "journal_senders", "journal_profiles"):
            value = journal_data[column]
            if isinstance(value, str):
                journal_data[column] = json.loads(value)
        return dict(started), journal_data

    patterns: tuple[tuple[int | None, ...], ...] = (
        (1,),
        (None,),
        (1000,),
        (1, 1000, 1),
    )
    for batches in patterns:
        engine = sa.create_engine("sqlite://")
        with engine.begin() as conn:
            seed(conn)
            for size in batches:
                if size is None:
                    backfill_job_recovery(conn)
                else:
                    backfill_job_recovery(conn, batch_size=size)
            first_started, first_journal = read(conn)
            assert backfill_job_recovery(conn) == 0, batches
            repeated_started, repeated_journal = read(conn)
        expected_started = {
            "started_round_id": "round-new",
            "started_owner_token": None,
            "started_forget_version": 2,
        }
        expected_journal = {
            "journal_round_id": "new-null",
            "journal_pending_outcome": "silent",
            "journal_payload": None,
            "journal_senders": None,
            "journal_profiles": None,
            "journal_owner_token": None,
            "journal_forget_version": 2,
        }
        assert first_started == repeated_started == expected_started, batches
        assert first_journal == repeated_journal == expected_journal, batches


async def test_backfill_current_forget_version_evidence_stays_readable(
    tmp_path,
) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import metadata

    path = tmp_path / "backfill.db"
    sync_engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    with sync_engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(cf_t.insert().values(chat_id="c1", version=2))
        conn.execute(
            audit_t.insert(),
            [
                {
                    "kind": "job_execution_started",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 2, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-started",
                        "round_id": "round-new",
                        "owner_token": None,
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_execution_started",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-started",
                        "round_id": "round-old",
                        "owner_token": "tok-old",
                        "forget_version": 1,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 4, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-journal",
                        "round_id": "new-null",
                        "pending_outcome": "silent",
                        "payload": None,
                        "senders": None,
                        "profiles": None,
                        "owner_token": None,
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-journal",
                        "round_id": "old-full",
                        "pending_outcome": "memory_failed",
                        "payload": {"events": [{"description": "旧正文"}]},
                        "senders": [["u1", "旧"]],
                        "profiles": [{"key": "k", "value": "old"}],
                        "owner_token": "tok-old-journal",
                        "forget_version": 1,
                    },
                },
            ],
        )
        assert backfill_job_recovery(conn, batch_size=1) == 2
        assert backfill_job_recovery(conn, batch_size=1000) == 0
    sync_engine.dispose()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        outcomes = SqlJobOutcomes(db)
        started = await outcomes.started("j-started")
        journal = await outcomes.journaled_pending("j-journal")
    finally:
        await db.dispose()
    assert started is not None
    assert started.round_id == "round-new"
    assert started.forget_version == 2
    assert journal is not None
    assert journal.round_id == "new-null"
    assert journal.pending_outcome == "silent"
    assert journal.forget_version == 2


async def test_backfill_filters_current_version_and_replaces_stale_side_across_batches(
    tmp_path,
) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import metadata

    def seed(conn) -> None:
        metadata.create_all(conn)
        conn.execute(cf_t.insert().values(chat_id="c1", version=2))
        old_payload = {"events": [{"description": "旧正文"}]}
        new_payload = {"events": [{"description": "新正文"}]}
        old_senders = [["u1", "旧"]]
        new_senders = [["u1", "新"]]
        conn.execute(
            audit_t.insert(),
            [
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-cross",
                        "round_id": "r1",
                        "pending_outcome": "memory_failed",
                        "payload": old_payload,
                        "senders": old_senders,
                        "profiles": [{"key": "k", "value": "old"}],
                        "owner_token": "tok-old",
                        "forget_version": 1,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 2, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-cross",
                        "round_id": "r2",
                        "pending_outcome": "silent",
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-mixed",
                        "round_id": "round-new",
                        "pending_outcome": "silent",
                        "payload": new_payload,
                        "senders": new_senders,
                        "profiles": [{"key": "k", "value": "new"}],
                        "owner_token": "tok-new",
                        "forget_version": 2,
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 3, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-mixed",
                        "round_id": "bad-missing-version",
                        "pending_outcome": "memory_failed",
                        "payload": old_payload,
                        "senders": old_senders,
                        "profiles": [],
                        "owner_token": "tok-bad",
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 4, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-mixed",
                        "round_id": "bad-text-version",
                        "pending_outcome": "memory_failed",
                        "payload": old_payload,
                        "senders": old_senders,
                        "profiles": [],
                        "owner_token": "tok-bad",
                        "forget_version": "oops",
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-missing-only",
                        "round_id": "round-lone",
                        "pending_outcome": "silent",
                        "payload": old_payload,
                        "senders": old_senders,
                        "profiles": [],
                        "owner_token": "tok-lone",
                    },
                },
                {
                    "kind": "job_pending_recovery",
                    "chat_id": "c1",
                    "ts": datetime(2026, 1, 1, tzinfo=UTC),
                    "payload": {
                        "job_id": "j-bad-only",
                        "round_id": "round-bad",
                        "pending_outcome": "silent",
                        "payload": old_payload,
                        "senders": old_senders,
                        "profiles": [],
                        "owner_token": "tok-bad",
                        "forget_version": None,
                    },
                },
            ],
        )

    patterns: tuple[tuple[int, ...], ...] = ((1,), (1000,), (1, 1000), (1000, 1))
    for index, batches in enumerate(patterns):
        path = tmp_path / f"cross-batch-{index}.db"
        sync_engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
        with sync_engine.begin() as conn:
            seed(conn)
            for size in batches:
                backfill_job_recovery(conn, batch_size=size)
            raw_cross = (
                conn.execute(
                    sa.text(
                        "SELECT journal_round_id, journal_pending_outcome, "
                        "journal_payload, journal_senders, journal_profiles, "
                        "journal_owner_token, journal_forget_version "
                        "FROM job_recovery WHERE job_id = 'j-cross'"
                    )
                )
                .mappings()
                .one()
            )
            missing_rows = conn.execute(
                sa.text(
                    "SELECT COUNT(*) FROM job_recovery "
                    "WHERE job_id IN ('j-missing-only', 'j-bad-only')"
                )
            ).scalar_one()
        sync_engine.dispose()

        assert raw_cross["journal_round_id"] == "r2", batches
        assert raw_cross["journal_pending_outcome"] == "silent", batches
        assert raw_cross["journal_payload"] is None, batches
        assert raw_cross["journal_senders"] is None, batches
        assert raw_cross["journal_profiles"] is None, batches
        assert raw_cross["journal_owner_token"] is None, batches
        assert raw_cross["journal_forget_version"] == 2, batches
        assert missing_rows == 0, batches

        db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
        try:
            outcomes = SqlJobOutcomes(db)
            cross = await outcomes.journaled_pending("j-cross")
            mixed = await outcomes.journaled_pending("j-mixed")
        finally:
            await db.dispose()
        assert cross is not None, batches
        assert cross.round_id == "r2", batches
        assert cross.pending_outcome == "silent", batches
        assert cross.payload is None, batches
        assert cross.senders is None, batches
        assert cross.profiles is None, batches
        assert cross.forget_version == 2, batches
        assert mixed is not None, batches
        assert mixed.round_id == "round-new", batches
        assert mixed.payload == {"events": [{"description": "新正文"}]}, batches
        assert mixed.senders == [["u1", "新"]], batches
        assert mixed.profiles == [{"key": "k", "value": "new"}], batches
        assert mixed.forget_version == 2, batches


def _load_migrations_env(monkeypatch):
    from alembic.config import Config
    from alembic.runtime.environment import EnvironmentContext
    from alembic.script import ScriptDirectory

    import dxkuma_agent.config as config_module

    monkeypatch.setattr(
        config_module,
        "SETTINGS",
        SimpleNamespace(pg_dsn="sqlite+aiosqlite://"),
    )
    root = Path(__file__).resolve().parents[1]
    config = Config()
    config.set_main_option("script_location", str(root / "migrations"))
    script = ScriptDirectory.from_config(config)
    with EnvironmentContext(config, script, fn=lambda rev, ctx: []):
        spec = importlib.util.spec_from_file_location(
            "dxkuma_agent_test_migrations_env", root / "migrations" / "env.py"
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

    def use_context(current: str | None, fn: object) -> None:
        migration_context = SimpleNamespace(
            _migrations_fn=fn,
            get_current_revision=lambda: current,
            get_current_heads=lambda: (current,) if current else (),
        )
        monkeypatch.setattr(
            module,
            "context",
            SimpleNamespace(get_context=lambda: migration_context),
        )

    return module, use_context


def _revision_step(revision: str, *, is_upgrade: bool = False):
    from typing import Any, cast

    from alembic.runtime.migration import RevisionStep

    step = cast("Any", object.__new__(RevisionStep))
    step.revision = SimpleNamespace(revision=revision)
    step.is_upgrade = is_upgrade
    return step


def test_env_downgrade_fails_closed_for_unknown_command(monkeypatch) -> None:
    env, use_context = _load_migrations_env(monkeypatch)

    def legacy_downgrade(heads, migration_context):
        return [_revision_step("0039")]

    use_context("0040", legacy_downgrade)
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TABLE job_recovery (job_id TEXT PRIMARY KEY)")
        with pytest.raises(RuntimeError, match="无法识别 Alembic 迁移执行函数"):
            env._restore_job_recovery_before_downgrade(conn)
    engine.dispose()


def test_env_downgrade_fails_closed_for_missing_command_or_unknown_step(
    monkeypatch,
) -> None:
    env, use_context = _load_migrations_env(monkeypatch)
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TABLE job_recovery (job_id TEXT PRIMARY KEY)")

        use_context("0040", None)
        with pytest.raises(RuntimeError, match="无法识别 Alembic 迁移执行函数"):
            env._restore_job_recovery_before_downgrade(conn)

        def downgrade(heads, migration_context):
            return [object()]

        use_context("0040", downgrade)
        with pytest.raises(RuntimeError, match="无法识别 Alembic 降级步骤"):
            env._restore_job_recovery_before_downgrade(conn)
    engine.dispose()


def test_env_downgrade_fails_closed_for_unknown_current_revision(monkeypatch) -> None:
    env, use_context = _load_migrations_env(monkeypatch)

    def downgrade(heads, migration_context):
        return []

    use_context("legacy-head", downgrade)
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TABLE job_recovery (job_id TEXT PRIMARY KEY)")
        with pytest.raises(RuntimeError, match="无法解析当前 Alembic 修订"):
            env._restore_job_recovery_before_downgrade(conn)
    engine.dispose()


def test_env_downgrade_keeps_known_commands_and_revision_steps(monkeypatch) -> None:
    env, use_context = _load_migrations_env(monkeypatch)
    restored: list[object] = []
    monkeypatch.setattr(
        env,
        "restore_job_recovery_to_audit",
        lambda connection: restored.append(connection),
    )
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TABLE job_recovery (job_id TEXT PRIMARY KEY)")

        for name in ("upgrade", "display_version", "do_stamp", "do_ensure_version"):

            def command(heads, migration_context):
                return [_revision_step("0040", is_upgrade=True)]

            command.__name__ = name
            use_context("0040", command)
            assert env._restore_job_recovery_before_downgrade(conn) is False
        assert restored == []

        def downgrade(heads, migration_context):
            return [_revision_step("0039")]

        use_context("0040", downgrade)
        assert env._restore_job_recovery_before_downgrade(conn) is False
        assert len(restored) == 1
        assert "job_recovery" not in sa.inspect(conn).get_table_names()

        conn.exec_driver_sql("CREATE TABLE job_recovery (job_id TEXT PRIMARY KEY)")

        def downgrade(heads, migration_context):
            return [_revision_step("0040")]

        use_context("0042", downgrade)
        assert env._restore_job_recovery_before_downgrade(conn) is True
        assert len(restored) == 2
        assert "__job_recovery_restore_tmp" in sa.inspect(conn).get_table_names()
    engine.dispose()


def test_0045_validates_columns_and_backfills_pending_cost_ledger() -> None:
    from datetime import datetime

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE delegate_task ("
            "id VARCHAR(32) PRIMARY KEY, chat_id VARCHAR(128), "
            "cost_tokens INTEGER, cost_cache_read INTEGER, "
            "cost_cache_creation INTEGER, forget_version INTEGER, "
            "updated_at DATETIME)"
        )
        updated = datetime(2026, 12, 20, 12, 0)
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('legacy-pending', 'c1', 42, 5, 3, 0, :ts)"
            ),
            {"ts": updated},
        )
        migration = _load("0045_pending_cost_ledger")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            rows = conn.execute(
                sa.text(
                    "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
                    "cache_creation, incurred_at FROM pending_cost"
                )
            ).all()
            assert len(rows) == 1
            assert rows[0][:6] == ("legacy-pending", "base", "c1", 42, 5, 3)
            from datetime import datetime as dt

            assert dt.fromisoformat(str(rows[0][6])) == updated
            conn.exec_driver_sql(
                "UPDATE delegate_task SET cost_tokens = 0, "
                "cost_cache_read = 0, cost_cache_creation = 0"
            )
            migration.downgrade()
        tables = sa.inspect(conn).get_table_names()
        assert "pending_cost" not in tables
        assert "pending_cost_event" not in tables
    engine.dispose()


def test_0045_rejects_incompatible_same_name_delegate_column() -> None:
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE delegate_task ("
            "id VARCHAR(32) PRIMARY KEY, chat_id VARCHAR(128), "
            "cost_tokens TEXT NOT NULL DEFAULT 'invalid', "
            "cost_cache_read INTEGER, cost_cache_creation INTEGER, "
            "forget_version INTEGER, updated_at DATETIME)"
        )
        migration = _load("0045_pending_cost_ledger")
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="cost_tokens"),
        ):
            migration.upgrade()
    engine.dispose()


def test_backfill_treats_missing_forget_row_and_bad_version_as_zero() -> None:
    import json

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE audit ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "kind VARCHAR(64) NOT NULL, chat_id VARCHAR(128), "
            "ts DATETIME NOT NULL, payload JSON NOT NULL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE chat_forget ("
            "chat_id VARCHAR(128) PRIMARY KEY, "
            "version INTEGER NOT NULL DEFAULT 0, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE job_recovery ("
            "job_id VARCHAR(64) PRIMARY KEY, chat_id VARCHAR(128) NOT NULL, "
            "journal_round_id VARCHAR(64), journal_pending_outcome VARCHAR(32), "
            "journal_payload JSON, journal_senders JSON, journal_profiles JSON, "
            "journal_owner_token VARCHAR(64), journal_forget_version INTEGER, "
            "journal_at DATETIME, started_round_id VARCHAR(64), "
            "started_owner_token VARCHAR(64), started_forget_version INTEGER, "
            "started_at DATETIME, created_at DATETIME, updated_at DATETIME)"
        )
        payload = {
            "job_id": "job-bad",
            "round_id": "round-bad",
            "pending_outcome": "silent",
            "forget_version": "oops",
        }
        conn.execute(
            sa.text(
                "INSERT INTO audit (kind, chat_id, ts, payload) VALUES "
                "('job_pending_recovery', 'no-version-row', "
                "'2026-12-20 12:00:00', :payload)"
            ),
            {"payload": json.dumps(payload)},
        )
        payload_v1 = payload | {
            "job_id": "job-v1",
            "round_id": "round-v1",
            "forget_version": 1,
        }
        conn.execute(
            sa.text(
                "INSERT INTO audit (kind, chat_id, ts, payload) VALUES "
                "('job_pending_recovery', 'no-version-row', "
                "'2026-12-20 12:01:00', :payload)"
            ),
            {"payload": json.dumps(payload_v1)},
        )
        from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery

        assert backfill_job_recovery(conn) == 1
        rows = conn.execute(
            sa.text(
                "SELECT job_id, journal_round_id, journal_forget_version "
                "FROM job_recovery"
            )
        ).all()
        assert rows == [("job-bad", "round-bad", 0)]
    engine.dispose()


def _0045_delegate_ddl(cost_type: str = "INTEGER") -> str:
    return (
        "CREATE TABLE delegate_task ("
        "id VARCHAR(32) PRIMARY KEY, chat_id VARCHAR(128), "
        f"cost_tokens {cost_type}, cost_cache_read {cost_type}, "
        f"cost_cache_creation {cost_type}, forget_version INTEGER, "
        "updated_at DATETIME)"
    )


_0045_PENDING_DDL = (
    "CREATE TABLE pending_cost ("
    "task_id VARCHAR(64) NOT NULL, charge_key VARCHAR(32) NOT NULL, "
    "chat_id VARCHAR(128) NOT NULL, "
    "tokens INTEGER NOT NULL DEFAULT 0, "
    "cache_read INTEGER NOT NULL DEFAULT 0, "
    "cache_creation INTEGER NOT NULL DEFAULT 0, "
    "incurred_at DATETIME, "
    "created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "PRIMARY KEY (task_id, charge_key))"
)


def test_0045_requires_delegate_table_and_valid_pending_shape() -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="delegate_task"),
        ):
            migration.upgrade()

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(
            "CREATE TABLE pending_cost (task_id VARCHAR(64) PRIMARY KEY)"
        )
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="pending_cost"),
        ):
            migration.upgrade()

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(
            "CREATE TABLE pending_cost ("
            "task_id VARCHAR(64) NOT NULL, charge_key VARCHAR(32) NOT NULL, "
            "chat_id VARCHAR(128) NOT NULL, "
            "tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_read INTEGER NOT NULL DEFAULT 0, "
            "cache_creation INTEGER NOT NULL DEFAULT 0, "
            "incurred_at DATETIME, "
            "created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "PRIMARY KEY (task_id))"
        )
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="主键"),
        ):
            migration.upgrade()


@pytest.mark.parametrize("cost_type", ["SMALLINT", "BIGINT", "TEXT"])
def test_0045_rejects_non_exact_integer_delegate_columns(cost_type: str) -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl(cost_type))
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="cost_tokens"),
        ):
            migration.upgrade()
    engine.dispose()


def test_0045_existing_ledger_same_usage_skips_and_mismatch_fails() -> None:
    migration = _load("0045_pending_cost_ledger")
    for mismatch in (False, True):
        engine = sa.create_engine("sqlite://")
        with engine.connect() as conn:
            conn.exec_driver_sql(_0045_delegate_ddl())
            conn.exec_driver_sql(_0045_PENDING_DDL)
            conn.exec_driver_sql(
                "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
            )
            conn.execute(
                sa.text(
                    "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                    "cost_cache_read, cost_cache_creation, forget_version, "
                    "updated_at) VALUES ('t1', 'c1', 42, 5, 3, 0, "
                    "'2026-12-20 12:00:00')"
                )
            )
            conn.execute(
                sa.text(
                    "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                    "tokens, cache_read, cache_creation, incurred_at) VALUES "
                    "('t1', 'base', 'c1', :tokens, 5, 3, '2026-12-20 12:00:00')"
                ),
                {"tokens": 41 if mismatch else 42},
            )
            with Operations.context(MigrationContext.configure(conn)):
                if mismatch:
                    with pytest.raises(RuntimeError, match="t1"):
                        migration.upgrade()
                else:
                    migration.upgrade()
                    rows = conn.execute(
                        sa.text(
                            "SELECT tokens, cache_read, cache_creation "
                            "FROM pending_cost WHERE task_id = 't1'"
                        )
                    ).all()
                    assert rows == [(42, 5, 3)]
                    events = conn.execute(
                        sa.text(
                            "SELECT event_key, tokens FROM pending_cost_event "
                            "WHERE task_id = 't1'"
                        )
                    ).all()
                    assert events == [("base", 42)]
        engine.dispose()


def test_0045_backfills_keyset_batches_and_roundtrips() -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        rows = [
            {
                "id": f"task-{index:05d}",
                "tokens": index,
                "chat": f"c{index % 3}",
            }
            for index in range(1205)
        ]
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, "
                "updated_at) VALUES (:id, :chat, :tokens, 0, 0, 0, "
                "'2026-12-20 12:00:00')"
            ),
            rows,
        )
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            count, total = conn.execute(
                sa.text("SELECT count(*), sum(tokens) FROM pending_cost")
            ).one()
            assert count == 1205
            assert total == sum(index for index in range(1205))
            event_count, event_total = conn.execute(
                sa.text("SELECT count(*), sum(tokens) FROM pending_cost_event")
            ).one()
            assert event_count == 1205
            assert event_total == sum(index for index in range(1205))
            migration.downgrade()
            tables = sa.inspect(conn).get_table_names()
            assert "pending_cost" not in tables
            assert "pending_cost_event" not in tables
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            rows = conn.execute(
                sa.text("SELECT tokens FROM pending_cost WHERE task_id = 'task-00042'")
            ).all()
            assert rows == [(42,)]
    engine.dispose()


def test_backfill_replaces_existing_wrong_version_started_for_all_batches() -> None:
    import json

    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery

    for batch_size in (1, 1000):
        engine = sa.create_engine("sqlite://")
        with engine.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE audit ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "kind VARCHAR(64) NOT NULL, chat_id VARCHAR(128), "
                "ts DATETIME NOT NULL, payload JSON NOT NULL)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE chat_forget ("
                "chat_id VARCHAR(128) PRIMARY KEY, "
                "version INTEGER NOT NULL DEFAULT 0, "
                "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE job_recovery ("
                "job_id VARCHAR(64) PRIMARY KEY, chat_id VARCHAR(128) NOT NULL, "
                "journal_round_id VARCHAR(64), journal_pending_outcome VARCHAR(32), "
                "journal_payload JSON, journal_senders JSON, journal_profiles JSON, "
                "journal_owner_token VARCHAR(64), journal_forget_version INTEGER, "
                "journal_at DATETIME, started_round_id VARCHAR(64), "
                "started_owner_token VARCHAR(64), started_forget_version INTEGER, "
                "started_at DATETIME, created_at DATETIME, updated_at DATETIME)"
            )
            # 缺 chat_forget 行按当前版本 0；已有 started 却是版本 2 的历史坏状态。
            conn.execute(
                sa.text(
                    "INSERT INTO job_recovery (job_id, chat_id, "
                    "started_round_id, started_forget_version, started_at, "
                    "created_at, updated_at) VALUES "
                    "('j1', 'c1', 'v2', 2, '2026-12-20 12:00:00', "
                    "'2026-12-20 12:00:00', '2026-12-20 12:00:00')"
                )
            )
            conn.execute(
                sa.text(
                    "INSERT INTO audit (kind, chat_id, ts, payload) VALUES "
                    "('job_execution_started', 'c1', '2026-12-20 13:00:00', :p)"
                ),
                {
                    "p": json.dumps(
                        {
                            "job_id": "j1",
                            "round_id": "r0",
                            "forget_version": 0,
                        }
                    )
                },
            )
            assert backfill_job_recovery(conn, batch_size=batch_size) == 0
            row = conn.execute(
                sa.text(
                    "SELECT started_round_id, started_forget_version, started_at "
                    "FROM job_recovery WHERE job_id = 'j1'"
                )
            ).one()
            assert row[0] == "r0"
            assert row[1] == 0
            assert row[2].startswith("2026-12-20 13:00:00")
        engine.dispose()


def test_0045_rejects_unique_chat_index_and_fixed_time_default() -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE UNIQUE INDEX uq_pending_chat ON pending_cost (chat_id)"
        )
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="唯一"),
        ):
            migration.upgrade()
    engine.dispose()

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(
            _0045_PENDING_DDL.replace(
                "created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP",
                "created_at DATETIME NOT NULL DEFAULT '2001-01-01 00:00:00'",
            )
        )
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="默认值"),
        ):
            migration.upgrade()
    engine.dispose()


def test_0045_existing_base_requires_full_payload_consistency() -> None:
    migration = _load("0045_pending_cost_ledger")
    for field, value, match in (
        ("chat_id", "'other'", "chat_id"),
        ("incurred_at", "'2026-12-21 12:00:00'", "incurred_at"),
    ):
        engine = sa.create_engine("sqlite://")
        with engine.connect() as conn:
            conn.exec_driver_sql(_0045_delegate_ddl())
            conn.exec_driver_sql(_0045_PENDING_DDL)
            conn.exec_driver_sql(
                "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
            )
            conn.execute(
                sa.text(
                    "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                    "cost_cache_read, cost_cache_creation, forget_version, "
                    "updated_at) VALUES ('t1', 'c1', 42, 5, 3, 0, "
                    "'2026-12-20 12:00:00')"
                )
            )
            row = {
                "task_id": "t1",
                "charge_key": "base",
                "chat_id": "c1",
                "incurred_at": "2026-12-20 12:00:00",
            }
            row[field] = value.strip("'")
            conn.execute(
                sa.text(
                    "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                    "tokens, cache_read, cache_creation, incurred_at) VALUES "
                    "(:task_id, :charge_key, :chat_id, 42, 5, 3, :incurred_at)"
                ),
                row,
            )
            with (
                Operations.context(MigrationContext.configure(conn)),
                pytest.raises(RuntimeError, match=match),
            ):
                migration.upgrade()
        engine.dispose()


def test_0045_creates_events_for_orphan_ledger_rows() -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                "tokens, cache_read, cache_creation, incurred_at) VALUES "
                "('orphan', 'late', 'c1', 9, 2, 1, '2026-12-20 12:00:00')"
            )
        )
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            rows = conn.execute(
                sa.text(
                    "SELECT event_key, tokens, chat_id FROM pending_cost_event "
                    "WHERE task_id = 'orphan'"
                )
            ).all()
            assert len(rows) == 1
            assert rows[0][0] != "base"
            assert rows[0][1] == 9
            assert rows[0][2] == "c1"
    engine.dispose()


_0045_EVENT_DDL = (
    "CREATE TABLE pending_cost_event ("
    "task_id VARCHAR(64) NOT NULL, charge_key VARCHAR(32) NOT NULL, "
    "event_key VARCHAR(64) NOT NULL, chat_id VARCHAR(128) NOT NULL, "
    "tokens INTEGER NOT NULL DEFAULT 0, cache_read INTEGER NOT NULL DEFAULT 0, "
    "cache_creation INTEGER NOT NULL DEFAULT 0, incurred_at DATETIME, "
    "created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "PRIMARY KEY (task_id, charge_key, event_key))"
)


def test_0045_reconciles_partial_event_details() -> None:
    migration = _load("0045_pending_cost_ledger")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        conn.exec_driver_sql(_0045_EVENT_DDL)
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                "tokens, cache_read, cache_creation, incurred_at) VALUES "
                "('t1', 'base', 'c1', 42, 5, 3, '2026-12-20 12:00:00')"
            )
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at) VALUES "
                "('t1', 'base', 'base', 'other', 1, 0, 0, '2026-12-20 12:00:00')"
            )
        )
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            rows = conn.execute(
                sa.text(
                    "SELECT event_key, chat_id, tokens, cache_read, cache_creation "
                    "FROM pending_cost_event WHERE task_id = 't1'"
                )
            ).all()
        assert [tuple(row) for row in rows] == [("base", "c1", 42, 5, 3)]
    engine.dispose()


def test_0045_and_0046_preserve_partial_event_identity() -> None:
    for name in ("0045_pending_cost_ledger", "0046_pending_cost_event_repair"):
        migration = _load(name)
        engine = sa.create_engine("sqlite://")
        with engine.connect() as conn:
            conn.exec_driver_sql(_0045_delegate_ddl())
            conn.exec_driver_sql(_0045_PENDING_DDL)
            conn.exec_driver_sql(
                "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
            )
            conn.exec_driver_sql(_0045_EVENT_DDL)
            conn.execute(
                sa.text(
                    "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                    "tokens, cache_read, cache_creation, incurred_at) VALUES "
                    "('t1', 'base', 'c1', 42, 0, 0, '2026-12-20 12:00:00')"
                )
            )
            conn.execute(
                sa.text(
                    "INSERT INTO pending_cost_event (task_id, charge_key, "
                    "event_key, chat_id, tokens, cache_read, cache_creation, "
                    "incurred_at) VALUES ('t1', 'base', 'known', 'other', 1, "
                    "0, 0, '2026-12-20 12:00:00')"
                )
            )
            with Operations.context(MigrationContext.configure(conn)):
                migration.upgrade()
                rows = conn.execute(
                    sa.text(
                        "SELECT event_key, chat_id, tokens FROM "
                        "pending_cost_event WHERE task_id = 't1' "
                        "ORDER BY event_key"
                    )
                ).all()
            assert [tuple(row) for row in rows] == [
                ("base", "c1", 41),
                ("known", "c1", 1),
            ], name
        engine.dispose()


def test_0047_cleans_conflict_ledger_and_marks_legacy_synthetic() -> None:
    import uuid

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        conn.exec_driver_sql(_0045_EVENT_DDL)
        conn.exec_driver_sql(
            "CREATE TABLE cost (id VARCHAR(32) PRIMARY KEY, pool VARCHAR(16) "
            "NOT NULL, amount FLOAT NOT NULL, tokens INTEGER NOT NULL DEFAULT 0, "
            "input_tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_read_tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_creation_tokens INTEGER NOT NULL DEFAULT 0, "
            "task_id VARCHAR(64), chat_id VARCHAR(128), created_at DATETIME)"
        )
        ts = "2026-12-20 12:00:00"
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('conflict', 'c1', 9, 0, 0, 0, :ts), "
                "('synthetic', 'c2', 42, 0, 0, 0, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('conflict', 'base', 'c1', 9, 0, 0, :ts, :ts, :ts), "
                "('synthetic', 'base', 'c2', 42, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES ('conflict', 'base', 'base', "
                "'c1', 9, 0, 0, :ts, :ts, :ts), ('synthetic', 'base', 'base', "
                "'c2', 42, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        conflict_cost_id = uuid.uuid5(
            uuid.NAMESPACE_URL, "dxkuma-cost:conflict:base"
        ).hex
        conn.execute(
            sa.text(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES (:id, 'delegate', 0.0, 9, 'conflict', 'c1', "
                ":ts)"
            ),
            {"id": conflict_cost_id, "ts": ts},
        )
        migration = _load("0047_pending_cost_legacy_repair")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()

        pending = conn.execute(
            sa.text("SELECT task_id, tokens FROM pending_cost ORDER BY task_id")
        ).all()
        events = conn.execute(
            sa.text("SELECT task_id, event_key, tokens FROM pending_cost_event")
        ).all()
        legacy = conn.execute(
            sa.text("SELECT task_id, tokens, cutoff_at FROM pending_cost_legacy")
        ).all()
        mirrors = dict(
            conn.execute(
                sa.text("SELECT id, cost_tokens FROM delegate_task ORDER BY id")
            ).all()
        )
        assert pending == [("synthetic", 42)]
        assert events == [("synthetic", "base", 42)]
        assert [row[0] for row in legacy] == ["synthetic"]
        assert legacy[0][1] == 42
        assert legacy[0][2] is not None
        assert mirrors == {"conflict": None, "synthetic": 42}
        with Operations.context(MigrationContext.configure(conn)):
            migration.downgrade()
        assert "pending_cost_legacy" not in sa.inspect(conn).get_table_names()
    engine.dispose()


def test_0046_creates_missing_event_table_and_validates_shape() -> None:
    migration = _load("0046_pending_cost_event_repair")
    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, "
                "tokens, cache_read, cache_creation, incurred_at, created_at, "
                "updated_at) VALUES ('t1', 'base', 'c1', 9, 2, 1, "
                "'2026-12-20 12:00:00', '2026-12-20 12:00:00', "
                "'2026-12-20 12:00:00')"
            )
        )
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            assert "pending_cost_event" in sa.inspect(conn).get_table_names()
            rows = conn.execute(
                sa.text(
                    "SELECT event_key, chat_id, tokens FROM pending_cost_event "
                    "WHERE task_id = 't1'"
                )
            ).all()
        assert [tuple(row) for row in rows] == [("base", "c1", 9)]
    engine.dispose()

    bad = sa.create_engine("sqlite://")
    with bad.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(_0045_EVENT_DDL)
        conn.exec_driver_sql(
            "CREATE UNIQUE INDEX extra_unique ON pending_cost_event(task_id)"
        )
        with (
            Operations.context(MigrationContext.configure(conn)),
            pytest.raises(RuntimeError, match="pending_cost_event"),
        ):
            migration.upgrade()
    bad.dispose()


def test_0047_conflict_event_preserves_uncovered_pending_balance() -> None:
    import uuid

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        conn.exec_driver_sql(_0045_delegate_ddl())
        conn.exec_driver_sql(_0045_PENDING_DDL)
        conn.exec_driver_sql(
            "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
        )
        conn.exec_driver_sql(_0045_EVENT_DDL)
        conn.exec_driver_sql(
            "CREATE TABLE cost (id VARCHAR(32) PRIMARY KEY, pool VARCHAR(16) "
            "NOT NULL, amount FLOAT NOT NULL, tokens INTEGER NOT NULL DEFAULT 0, "
            "input_tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_read_tokens INTEGER NOT NULL DEFAULT 0, "
            "cache_creation_tokens INTEGER NOT NULL DEFAULT 0, "
            "task_id VARCHAR(64), chat_id VARCHAR(128), created_at DATETIME)"
        )
        ts = "2026-12-20 12:00:00"
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('mix', 'c1', 42, 0, 0, 0, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('mix', 'base', 'c1', 42, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES ('mix', 'base', 'known', "
                "'c1', 1, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:mix:base:known").hex
        conn.execute(
            sa.text(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES (:id, 'delegate', 0.0, 1, 'mix', 'c1', :ts)"
            ),
            {"id": cost_id, "ts": ts},
        )
        migration = _load("0047_pending_cost_legacy_repair")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
        pending = conn.execute(
            sa.text("SELECT tokens FROM pending_cost WHERE task_id = 'mix'")
        ).all()
        events = conn.execute(
            sa.text(
                "SELECT tokens, cache_read, cache_creation FROM "
                "pending_cost_event WHERE task_id = 'mix'"
            )
        ).all()
        mirror = conn.execute(
            sa.text("SELECT cost_tokens FROM delegate_task WHERE id = 'mix'")
        ).scalar_one()
    engine.dispose()
    assert pending == [(41,)]
    assert [tuple(row) for row in events] == [(41, 0, 0)]
    assert mirror == 41


def _pending_cost_schema(conn) -> None:
    conn.exec_driver_sql(_0045_delegate_ddl())
    conn.exec_driver_sql(_0045_PENDING_DDL)
    conn.exec_driver_sql(
        "CREATE INDEX ix_pending_cost_chat_id ON pending_cost (chat_id)"
    )
    conn.exec_driver_sql(_0045_EVENT_DDL)
    conn.exec_driver_sql(
        "CREATE TABLE cost (id VARCHAR(32) PRIMARY KEY, pool VARCHAR(16) "
        "NOT NULL, amount FLOAT NOT NULL, tokens INTEGER NOT NULL DEFAULT 0, "
        "input_tokens INTEGER NOT NULL DEFAULT 0, "
        "cache_read_tokens INTEGER NOT NULL DEFAULT 0, "
        "cache_creation_tokens INTEGER NOT NULL DEFAULT 0, "
        "task_id VARCHAR(64), chat_id VARCHAR(128), created_at DATETIME)"
    )


def test_0047_same_key_amount_and_multidim_conflicts_preserve_balance() -> None:
    import uuid

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        _pending_cost_schema(conn)
        ts = "2026-12-20 12:00:00"
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('amount', 'c1', 9, 0, 0, 0, :ts), "
                "('dims', 'c2', 1, 0, 0, 0, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('amount', 'base', 'c1', 42, 0, 0, :ts, :ts, :ts), "
                "('dims', 'base', 'c2', 42, 6, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES "
                "('amount', 'base', 'known', 'c1', 1, 0, 0, :ts, :ts, :ts), "
                "('dims', 'base', 'paid', 'c2', 1, 0, 0, :ts, :ts, :ts), "
                "('dims', 'base', 'rest', 'c2', 2, 7, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        amount_cost_id = uuid.uuid5(
            uuid.NAMESPACE_URL, "dxkuma-cost:amount:base:known"
        ).hex
        dims_cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:dims:base:paid").hex
        conn.execute(
            sa.text(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES (:a, 'delegate', 0.0, 9, 'amount', 'c1', :ts), "
                "(:d, 'delegate', 0.0, 1, 'dims', 'c2', :ts)"
            ),
            {"a": amount_cost_id, "d": dims_cost_id, "ts": ts},
        )
        migration = _load("0047_pending_cost_legacy_repair")
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
        pending = dict(
            conn.execute(
                sa.text(
                    "SELECT task_id, tokens || ',' || cache_read || ',' || "
                    "cache_creation FROM pending_cost ORDER BY task_id"
                )
            ).all()
        )
        event_sums = dict(
            conn.execute(
                sa.text(
                    "SELECT task_id, sum(tokens) || ',' || sum(cache_read) || ',' "
                    "|| sum(cache_creation) FROM pending_cost_event "
                    "GROUP BY task_id ORDER BY task_id"
                )
            ).all()
        )
        conflicts = set(
            conn.execute(
                sa.text(
                    "SELECT task_id, kind FROM pending_cost_conflict ORDER BY task_id"
                )
            ).all()
        )
    engine.dispose()
    assert pending == {"amount": "33,0,0", "dims": "41,7,0"}
    assert event_sums == {"amount": "33,0,0", "dims": "41,7,0"}
    assert ("amount", "event_amount_mismatch") in conflicts
    assert ("dims", "dimension_overage") in conflicts


def test_0048_followup_repairs_ledger_stamped_after_old_0047() -> None:
    import uuid

    engine = sa.create_engine("sqlite://")
    with engine.connect() as conn:
        _pending_cost_schema(conn)
        ts = "2026-12-20 12:00:00"
        conn.execute(
            sa.text(
                "INSERT INTO delegate_task (id, chat_id, cost_tokens, "
                "cost_cache_read, cost_cache_creation, forget_version, updated_at) "
                "VALUES ('amount', 'c1', 9, 0, 0, 0, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('amount', 'base', 'c1', 42, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        conn.execute(
            sa.text(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) "
                "VALUES ('amount', 'base', 'known', 'c1', 1, 0, 0, :ts, :ts, :ts)"
            ),
            {"ts": ts},
        )
        cost_id = uuid.uuid5(uuid.NAMESPACE_URL, "dxkuma-cost:amount:base:known").hex
        conn.execute(
            sa.text(
                "INSERT INTO cost (id, pool, amount, tokens, task_id, chat_id, "
                "created_at) VALUES (:id, 'delegate', 0.0, 9, 'amount', 'c1', :ts)"
            ),
            {"id": cost_id, "ts": ts},
        )
        migration = _load("0048_cost_repair_followup")
        assert migration.revision == "0048"
        assert migration.down_revision == "0047"
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
        pending = conn.execute(
            sa.text("SELECT tokens FROM pending_cost WHERE task_id = 'amount'")
        ).scalar_one()
        conflict = conn.execute(
            sa.text("SELECT kind FROM pending_cost_conflict WHERE task_id = 'amount'")
        ).scalar_one()
    engine.dispose()
    assert pending == 33
    assert conflict == "event_amount_mismatch"
