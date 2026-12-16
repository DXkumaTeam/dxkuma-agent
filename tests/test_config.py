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
