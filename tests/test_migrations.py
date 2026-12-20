import importlib.util
from pathlib import Path
from types import ModuleType

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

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
