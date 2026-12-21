import importlib.util
from pathlib import Path
from types import ModuleType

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
        with Operations.context(MigrationContext.configure(conn)):
            migration.downgrade()
        assert "job_recovery" not in sa.inspect(conn).get_table_names()
