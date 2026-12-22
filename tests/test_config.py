import pytest

from dxkuma_agent.config import Settings
from dxkuma_agent.memory.affect import AffectParams


def test_settings_affect_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DXKUMA_AFFECT_LOCK_START", "0.6")
    s = Settings()
    assert isinstance(s.affect, AffectParams)
    assert s.affect.lock_start == 0.6


def test_bot_names_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DXKUMA_BOT_NAMES", raising=False)
    assert Settings().bot_names == ("迪拉熊",)
    monkeypatch.setenv("DXKUMA_BOT_NAMES", " 迪拉熊 , DilaBear ,")
    assert Settings().bot_names == ("迪拉熊", "DilaBear")
    monkeypatch.setenv("DXKUMA_BOT_NAMES", "")
    assert Settings().bot_names == ()


def test_prod_requires_postgres() -> None:
    s = Settings(
        environment="prod",
        pg_dsn="sqlite+aiosqlite:///data/x.db",
        qdrant_url="http://localhost:6333",
    )
    with pytest.raises(ValueError):
        s.validate()


def test_prod_requires_qdrant() -> None:
    s = Settings(
        environment="prod",
        pg_dsn="postgresql+asyncpg://u:p@localhost/db",
        qdrant_url="",
    )
    with pytest.raises(ValueError):
        s.validate()


def test_dev_allows_sqlite_and_mixed() -> None:
    Settings(environment="dev", pg_dsn="sqlite+aiosqlite://", qdrant_url="").validate()
    Settings(
        environment="dev",
        pg_dsn="postgresql+asyncpg://u:p@localhost/db",
        qdrant_url="",
    ).validate()


def test_unknown_environment() -> None:
    with pytest.raises(ValueError):
        Settings(environment="staging").validate()


def test_workspace_root_required_when_isolated() -> None:
    with pytest.raises(ValueError, match="WORKSPACE"):
        Settings(workspace_isolation=True, workspace_root=" ").validate()
    Settings(workspace_isolation=False, workspace_root=" ").validate()


def test_speech_display_values() -> None:
    Settings(speech_display="raw").validate()
    Settings(speech_display="strip").validate()
    with pytest.raises(ValueError, match="SPEECH_DISPLAY"):
        Settings(speech_display="voice").validate()


def test_skill_similarity_threshold_range() -> None:
    Settings(skill_similarity_threshold=0.85).validate()
    with pytest.raises(ValueError, match="SKILL_SIMILARITY"):
        Settings(skill_similarity_threshold=1.2).validate()


def test_familiarity_half_life_positive() -> None:
    Settings(familiarity_half_life_days=90).validate()
    with pytest.raises(ValueError, match="FAMILIARITY_HALF_LIFE"):
        Settings(familiarity_half_life_days=0).validate()


def test_resource_energy_bounds() -> None:
    Settings().validate()
    with pytest.raises(ValueError, match="RESOURCE_ENERGY_BASELINE"):
        Settings(resource_energy_baseline=1.2).validate()
    with pytest.raises(ValueError, match="RESOURCE_ENERGY_SCALE"):
        Settings(resource_energy_scale=-1).validate()
    with pytest.raises(ValueError, match="RESOURCE_INTERVAL"):
        Settings(resource_interval_seconds=0).validate()


def _fresh_config(monkeypatch: pytest.MonkeyPatch, environment: str):
    import importlib.util
    import sys
    from pathlib import Path

    monkeypatch.setenv("DXKUMA_ENV", environment)
    monkeypatch.delenv("DXKUMA_PG_DSN", raising=False)
    monkeypatch.delenv("DXKUMA_VEC_DB_PATH", raising=False)
    source = Path(__file__).resolve().parents[1] / "src/dxkuma_agent/config.py"
    spec = importlib.util.spec_from_file_location(
        f"dxkuma_config_{environment}_test", source
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(spec.name, None)
    return module


def test_dev_defaults_are_in_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    module = _fresh_config(monkeypatch, "dev")
    settings = module.Settings()
    assert settings.pg_dsn == "sqlite+aiosqlite:///:memory:"
    assert settings.vec_db_path == ":memory:"
    settings.validate()


def test_prod_defaults_still_file_pg_and_qdrant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _fresh_config(monkeypatch, "prod")
    settings = module.Settings()
    assert settings.pg_dsn.startswith("postgresql+asyncpg://")
    assert settings.qdrant_url == "http://localhost:6333"
    assert settings.vec_db_path == "data/dxkuma-vec.db"
    settings.validate()


def test_explicit_storage_env_overrides_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DXKUMA_ENV", "dev")
    monkeypatch.setenv("DXKUMA_PG_DSN", "sqlite+aiosqlite:///tmp/file.db")
    monkeypatch.setenv("DXKUMA_VEC_DB_PATH", "/tmp/vec.db")
    settings = Settings()
    assert settings.pg_dsn == "sqlite+aiosqlite:///tmp/file.db"
    assert settings.vec_db_path == "/tmp/vec.db"
