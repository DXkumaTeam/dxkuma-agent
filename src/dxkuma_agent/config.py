"""运行配置（env 驱动，无 IO）。"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any

from dxkuma_agent.memory.affect import (
    COMPRESSION_FLOOR,
    LOCK_FACTOR,
    LOCK_START,
    OUTCOME_DELTA,
    AffectParams,
    FastRates,
)
from dxkuma_agent.memory.relationship import (
    FAMILIARITY_HALF_LIFE_DAYS,
    TENSION_HALF_LIFE_SECONDS,
)
from dxkuma_agent.runner.speech import DISPLAY_MODES

_AFFECT_RATE_KEYS = (
    "k_valence_positive",
    "k_valence_negative",
    "k_energy",
    "k_dominance",
)


def affect_params_from_env() -> AffectParams:
    """情感方程系数（ADR-0011 静态 config）；缺省即保守默认。"""
    rates = FastRates()
    raw = os.environ.get("DXKUMA_AFFECT_RATES")
    if raw:
        data = json.loads(raw)
        unknown = set(data) - set(_AFFECT_RATE_KEYS)
        if unknown:
            raise ValueError(f"DXKUMA_AFFECT_RATES 含未知键：{sorted(unknown)}")
        rates = FastRates(**{k: float(v) for k, v in data.items()})
    delta = dict(OUTCOME_DELTA)
    raw = os.environ.get("DXKUMA_AFFECT_OUTCOME_DELTA")
    if raw:
        delta.update({str(k): float(v) for k, v in json.loads(raw).items()})
    return AffectParams(
        lock_start=_float("DXKUMA_AFFECT_LOCK_START", LOCK_START),
        lock_factor=_float("DXKUMA_AFFECT_LOCK_FACTOR", LOCK_FACTOR),
        compression_floor=_float("DXKUMA_AFFECT_COMPRESSION_FLOOR", COMPRESSION_FLOOR),
        slow_rate=_float("DXKUMA_AFFECT_SLOW_RATE", 0.02),
        rates=rates,
        outcome_delta=delta,
    )


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _json[T](name: str, default: T) -> T:
    raw = os.environ.get(name)
    return json.loads(raw) if raw else default


def _bot_names() -> tuple[str, ...]:
    raw = os.environ.get("DXKUMA_BOT_NAMES", "迪拉熊")
    return tuple(name.strip() for name in raw.split(",") if name.strip())


def _fallbacks() -> list[dict[str, Any]]:
    raw = os.environ.get("DXKUMA_MULTIMODAL_FALLBACKS")
    if raw:
        return json.loads(raw)
    model = os.environ.get("DXKUMA_MULTIMODAL_MODEL")
    if not model:
        return []
    kinds = os.environ.get("DXKUMA_MULTIMODAL_MODEL_MEDIA_KINDS", "image")
    return [
        {"model": model, "kinds": [k.strip() for k in kinds.split(",") if k.strip()]}
    ]


ENVIRONMENT = os.environ.get("DXKUMA_ENV", "dev")


def _default_pg_dsn() -> str:
    if os.environ.get("DXKUMA_ENV", ENVIRONMENT) == "prod":
        return "postgresql+asyncpg://dxkuma:dxkuma@localhost:5432/dxkuma"
    return "sqlite+aiosqlite:///:memory:"


def _default_vec_db_path() -> str:
    if os.environ.get("DXKUMA_ENV", ENVIRONMENT) == "prod":
        return "data/dxkuma-vec.db"
    return ":memory:"


_DEFAULT_PG_DSN = _default_pg_dsn()
_DEFAULT_QDRANT_URL = "http://localhost:6333" if ENVIRONMENT == "prod" else ""
_DEFAULT_VEC_DB_PATH = _default_vec_db_path()

DEFAULT_SANDBOX: dict[str, Any] = {
    "enabled": True,
    "failIfUnavailable": True,
    "autoAllowBashIfSandboxed": True,
    "enableWeakerNestedSandbox": True,
    "network": {"allow": ["api.anthropic.com"], "strictAllowlist": True},
}

DEFAULT_HEALTH: dict[str, Any] = {
    "high_importance_days": 7,
    "high_importance_threshold": 50,
    "tentative_ratio": 0.7,
    "tentative_min": 5,
    "axes_stale_days": 14,
    "axes_threshold": 10,
    "embedding_backlog_hours": 24,
    "embedding_backlog_threshold": 100,
}


@dataclass(frozen=True, slots=True)
class Settings:
    cc_bin: str = os.environ.get("DXKUMA_CC_BIN", "claude")
    model: str | None = os.environ.get("DXKUMA_MODEL") or None
    max_concurrency: int = _int("DXKUMA_MAX_CONCURRENCY", 64)
    target_concurrency: int = _int("DXKUMA_TARGET_CONCURRENCY", 50)
    queue_limit: int = _int("DXKUMA_QUEUE_LIMIT", 200)
    queue_wait_seconds: float = _float("DXKUMA_QUEUE_WAIT_SECONDS", 60.0)
    round_wall_seconds: float = _float("DXKUMA_ROUND_WALL_SECONDS", 120.0)
    max_sends_per_turn: int = _int("DXKUMA_MAX_SENDS_PER_TURN", 4)
    recall_window_seconds: float = _float("DXKUMA_RECALL_WINDOW_SECONDS", 120.0)
    self_recall_per_minute: int = _int("DXKUMA_SELF_RECALL_PER_MINUTE", 10)
    edit_per_minute: int = _int("DXKUMA_EDIT_PER_MINUTE", 10)
    edit_max_per_message: int = _int("DXKUMA_EDIT_MAX_PER_MESSAGE", 3)
    skill_list_limit: int = _int("DXKUMA_SKILL_LIST_LIMIT", 10)
    skill_full_text_max_chars: int = _int("DXKUMA_SKILL_FULL_TEXT_MAX_CHARS", 1200)
    tool_timeout_seconds: float = _float("DXKUMA_TOOL_TIMEOUT_SECONDS", 30.0)
    tool_modules: list[str] = field(
        default_factory=lambda: [
            x.strip()
            for x in os.environ.get("DXKUMA_TOOL_MODULES", "").split(",")
            if x.strip()
        ]
    )
    mcp_servers: dict[str, Any] = field(
        default_factory=lambda: _json("DXKUMA_MCP_SERVERS", {})
    )
    brake_layer1: int = _int("DXKUMA_BRAKE_LAYER1", 6)
    brake_layer2: int = _int("DXKUMA_BRAKE_LAYER2", 10)
    affect: AffectParams = field(default_factory=affect_params_from_env)
    loop_breaker_threshold: int = _int("DXKUMA_LOOP_BREAKER_THRESHOLD", 5)
    max_turns_safety: int = _int("DXKUMA_MAX_TURNS_SAFETY", 50)
    debounce_seconds: float = _float("DXKUMA_DEBOUNCE_SECONDS", 0.8)
    retention_days: int = _int("DXKUMA_RETENTION_DAYS", 30)
    embedding_batch_limit: int = _int("DXKUMA_EMBEDDING_BATCH_LIMIT", 16)
    delegate_concurrency: int = _int("DXKUMA_DELEGATE_CONCURRENCY", 8)
    environment: str = ENVIRONMENT
    pg_dsn: str = field(
        default_factory=lambda: os.environ.get("DXKUMA_PG_DSN") or _default_pg_dsn()
    )
    qdrant_url: str = os.environ.get("DXKUMA_QDRANT_URL") or _DEFAULT_QDRANT_URL
    qdrant_key: str | None = os.environ.get("DXKUMA_QDRANT_KEY") or None
    vec_db_path: str = field(
        default_factory=lambda: os.environ.get(
            "DXKUMA_VEC_DB_PATH", _default_vec_db_path()
        )
    )
    workspace_root: str = os.environ.get("DXKUMA_WORKSPACE_ROOT", "data/workspaces")
    workspace_isolation: bool = os.environ.get("DXKUMA_WORKSPACE_ISOLATION", "1") != "0"
    episodic_collection: str = os.environ.get("DXKUMA_EPISODIC_COLLECTION", "episodic")
    checkpoint_collection: str = os.environ.get(
        "DXKUMA_CHECKPOINT_COLLECTION", "checkpoint"
    )
    skill_collection: str = os.environ.get("DXKUMA_SKILL_COLLECTION", "skill")
    skill_similarity_threshold: float = _float(
        "DXKUMA_SKILL_SIMILARITY_THRESHOLD", 0.85
    )
    embedding_dim: int = _int("DXKUMA_EMBEDDING_DIM", 1536)
    embedding_url: str | None = os.environ.get("DXKUMA_EMBEDDING_URL") or None
    embedding_provider: str = os.environ.get("DXKUMA_EMBEDDING_PROVIDER", "openai")
    embedding_model: str = os.environ.get(
        "DXKUMA_EMBEDDING_MODEL", "text-embedding-3-small"
    )
    embedding_api_key: str | None = os.environ.get("DXKUMA_EMBEDDING_API_KEY") or None
    embedding_timeout: float = _float("DXKUMA_EMBEDDING_TIMEOUT", 20.0)
    side_provider: str = os.environ.get("DXKUMA_SIDE_PROVIDER", "anthropic")
    side_model: str | None = os.environ.get("DXKUMA_SIDE_MODEL") or None
    side_api_base: str | None = (
        os.environ.get("DXKUMA_SIDE_API_BASE")
        or os.environ.get("ANTHROPIC_BASE_URL")
        or None
    )
    side_api_key: str | None = (
        os.environ.get("DXKUMA_SIDE_API_KEY")
        or os.environ.get("ANTHROPIC_AUTH_TOKEN")
        or os.environ.get("CC_ANTHROPIC_AUTH_TOKEN")
        or None
    )
    side_timeout: float = _float("DXKUMA_SIDE_TIMEOUT", 90.0)
    tts_model: str | None = os.environ.get("DXKUMA_TTS_MODEL") or None
    tts_provider: str = os.environ.get("DXKUMA_TTS_PROVIDER", "openai")
    tts_api_base: str | None = (
        os.environ.get("DXKUMA_TTS_API_BASE")
        or os.environ.get("DXKUMA_SIDE_API_BASE")
        or None
    )
    tts_api_key: str | None = (
        os.environ.get("DXKUMA_TTS_API_KEY")
        or os.environ.get("DXKUMA_SIDE_API_KEY")
        or os.environ.get("ANTHROPIC_AUTH_TOKEN")
        or None
    )
    tts_voice: str = os.environ.get("DXKUMA_TTS_VOICE", "alloy")
    tts_format: str = os.environ.get("DXKUMA_TTS_FORMAT", "silk")
    tts_max_chars: int = _int("DXKUMA_TTS_MAX_CHARS", 300)
    tts_voices: list[dict[str, Any]] = field(
        default_factory=lambda: _json("DXKUMA_TTS_VOICES", [])
    )
    speech_fixes: list[list[str]] = field(
        default_factory=lambda: _json(
            "DXKUMA_SPEECH_FIXES", [["滴蜡熊", "迪拉熊"], ["mai", "mai1"]]
        )
    )
    speech_display: str = os.environ.get("DXKUMA_SPEECH_DISPLAY", "raw")
    resource_probe: bool = os.environ.get("DXKUMA_RESOURCE_PROBE", "1") != "0"
    resource_energy_baseline: float = _float("DXKUMA_RESOURCE_ENERGY_BASELINE", 0.5)
    resource_energy_scale: float = _float("DXKUMA_RESOURCE_ENERGY_SCALE", 0.2)
    resource_interval_seconds: float = _float("DXKUMA_RESOURCE_INTERVAL_SECONDS", 30.0)
    tension_half_life_seconds: float = _float(
        "DXKUMA_TENSION_HALF_LIFE_SECONDS", TENSION_HALF_LIFE_SECONDS
    )
    familiarity_half_life_days: float = _float(
        "DXKUMA_FAMILIARITY_HALF_LIFE_DAYS", FAMILIARITY_HALF_LIFE_DAYS
    )
    recall_weight_recency: float = _float("DXKUMA_RECALL_WEIGHT_RECENCY", 0.3)
    recall_weight_importance: float = _float("DXKUMA_RECALL_WEIGHT_IMPORTANCE", 0.3)
    recall_weight_relevance: float = _float("DXKUMA_RECALL_WEIGHT_RELEVANCE", 0.4)
    recall_weight_mood: float = _float("DXKUMA_RECALL_WEIGHT_MOOD", 0.0)
    recall_mood_negative_scale: float = _float("DXKUMA_RECALL_MOOD_NEGATIVE_SCALE", 0.3)
    recall_half_life_seconds: float = _float("DXKUMA_RECALL_HALF_LIFE_SECONDS", 86400.0)
    recall_top_k: int = _int("DXKUMA_RECALL_TOP_K", 5)
    recall_candidate_pool: int = _int("DXKUMA_RECALL_CANDIDATE_POOL", 20)
    snapshot_max_chars: int = _int("DXKUMA_SNAPSHOT_MAX_CHARS", 6000)
    knowledge_max_per_turn: int = _int("DXKUMA_KNOWLEDGE_MAX_PER_TURN", 5)
    knowledge_date_window_days: int = _int("DXKUMA_KNOWLEDGE_DATE_WINDOW_DAYS", 3)
    recent_event_days: int = _int("DXKUMA_RECENT_EVENT_DAYS", 7)
    profile_retention_threshold: float = _float(
        "DXKUMA_PROFILE_RETENTION_THRESHOLD", 0.0
    )
    profile_retention_half_life_seconds: float = _float(
        "DXKUMA_PROFILE_RETENTION_HALF_LIFE_SECONDS", 2592000.0
    )
    profile_promotion_days: int = _int("DXKUMA_PROFILE_PROMOTION_DAYS", 2)
    archive_recall_top_k: int = _int("DXKUMA_ARCHIVE_RECALL_TOP_K", 3)
    embedding_sweep_interval_seconds: float = _float(
        "DXKUMA_EMBEDDING_SWEEP_INTERVAL_SECONDS", 300.0
    )
    search_memory_chars: int = _int("DXKUMA_SEARCH_MEMORY_CHARS", 200)
    search_memory_pool: int = _int("DXKUMA_SEARCH_MEMORY_POOL", 20)
    archive_failure_threshold: int = _int("DXKUMA_ARCHIVE_FAILURE_THRESHOLD", 3)
    persona_lore: list[dict[str, Any]] = field(
        default_factory=lambda: _json("DXKUMA_PERSONA_LORE", [])
    )
    silence_budget_capacity: float = _float("DXKUMA_SILENCE_BUDGET_CAPACITY", 3.0)
    silence_budget_refill: float = _float(
        "DXKUMA_SILENCE_BUDGET_REFILL_PER_SECOND", 1 / 900
    )
    progressive_unlock_gate_scale_floor: float = _float(
        "DXKUMA_PROGRESSIVE_UNLOCK_GATE_SCALE_FLOOR", 0.3
    )
    read_delay_base_seconds: float = _float("DXKUMA_READ_DELAY_BASE_SECONDS", 30.0)
    read_delay_private_ceiling: float = _float(
        "DXKUMA_READ_DELAY_SCOPE_CEILING_PRIVATE_SECONDS", 6.0
    )
    read_delay_group_ceiling: float = _float(
        "DXKUMA_READ_DELAY_SCOPE_CEILING_GROUP_SECONDS", 20.0
    )
    read_delay_cold_ceiling: float = _float(
        "DXKUMA_READ_DELAY_SCOPE_CEILING_COLD_START_SECONDS", 5.0
    )
    circadian_start_hour: int = _int("DXKUMA_CIRCADIAN_ENERGY_NUDGE_START_HOUR", 0)
    circadian_end_hour: int = _int("DXKUMA_CIRCADIAN_ENERGY_NUDGE_END_HOUR", 6)
    circadian_amount: float = _float("DXKUMA_CIRCADIAN_ENERGY_NUDGE_AMOUNT", -0.15)
    recall_unlock_threshold: float = _float("DXKUMA_RECALL_UNLOCK_THRESHOLD", 0.25)
    relations_unlock_threshold: float = _float("DXKUMA_RELATIONS_UNLOCK_THRESHOLD", 0.4)
    unanswered_interval_seconds: float = _float(
        "DXKUMA_UNANSWERED_ESCALATION_INTERVAL_SECONDS", 60.0
    )
    linger_tick_interval_seconds: float = _float(
        "DXKUMA_LINGER_TICK_INTERVAL_SECONDS", 2.0
    )
    linger_base_seconds: float = _float("DXKUMA_LINGER_BASE_SECONDS", 8.0)
    linger_span_seconds: float = _float("DXKUMA_LINGER_SPAN_SECONDS", 16.0)
    drive_interval_seconds: float = _float("DXKUMA_DRIVE_INTERVAL_SECONDS", 5.0)
    drive_reconnect_base_seconds: float = _float(
        "DXKUMA_DRIVE_RECONNECT_BASE_SECONDS", 900.0
    )
    drive_partial_ratio: float = _float("DXKUMA_DRIVE_PARTIAL_RATIO", 0.5)
    drive_override_seconds: float = _float("DXKUMA_DRIVE_OVERRIDE_SECONDS", 120.0)
    drive_time_since_min_seconds: float = _float(
        "DXKUMA_DRIVE_TIME_SINCE_MIN_SECONDS", 1800.0
    )
    proactivity_offset_floor: float = _float("DXKUMA_PROACTIVITY_OFFSET_FLOOR", -0.2)
    proactivity_offset_ceiling: float = _float("DXKUMA_PROACTIVITY_OFFSET_CEILING", 0.3)
    proactivity_offset_up_step: float = _float(
        "DXKUMA_PROACTIVITY_OFFSET_UP_STEP", 0.04
    )
    proactivity_offset_down_step: float = _float(
        "DXKUMA_PROACTIVITY_OFFSET_DOWN_STEP", 0.02
    )
    proactivity_offset_decay_per_hour: float = _float(
        "DXKUMA_PROACTIVITY_OFFSET_DECAY_PER_HOUR", 0.01
    )
    reflection_interval_seconds: float = _float(
        "DXKUMA_REFLECTION_INTERVAL_SECONDS", 3600.0
    )
    reflection_window_seconds: float = _float(
        "DXKUMA_REFLECTION_WINDOW_SECONDS", 86400.0
    )
    reflection_model: str | None = os.environ.get("DXKUMA_REFLECTION_MODEL") or None
    callback_scan_interval_seconds: float = _float(
        "DXKUMA_CALLBACK_SCAN_INTERVAL_SECONDS", 30.0
    )
    recovery_interval_seconds: float = _float("DXKUMA_RECOVERY_INTERVAL_SECONDS", 5.0)
    callback_max_attempts: int = _int("DXKUMA_CALLBACK_MAX_ATTEMPTS", 3)
    # 每 chat 待发总数上限，覆盖提醒、委托完成与恢复回投；委托完成优先于提醒；0 不限。
    callback_max_pending_per_chat: int = _int("DXKUMA_CALLBACK_MAX_PENDING_PER_CHAT", 3)
    callback_retry_base_seconds: float = _float(
        "DXKUMA_CALLBACK_RETRY_BASE_SECONDS", 60.0
    )
    delegate_result_chars: int = _int("DXKUMA_DELEGATE_RESULT_CHARS", 4000)
    cross_pull_interval_seconds: float = _float(
        "DXKUMA_CROSS_PLATFORM_PULL_INTERVAL_SECONDS", 86400.0
    )
    cost_cap_reply: int = _int("DXKUMA_COST_CAP_REPLY", 0)
    cost_cap_proactive: int = _int("DXKUMA_COST_CAP_PROACTIVE", 0)
    cost_cap_reflection: int = _int("DXKUMA_COST_CAP_REFLECTION", 0)
    cost_cap_multimodal: int = _int("DXKUMA_COST_CAP_MULTIMODAL", 0)
    cost_cap_embedding: int = _int("DXKUMA_COST_CAP_EMBEDDING", 0)
    cost_cap_delegate: int = _int("DXKUMA_COST_CAP_DELEGATE", 0)
    cost_cap_tts: int = _int("DXKUMA_COST_CAP_TTS", 0)
    ambient_alpha: float = _float("DXKUMA_AMBIENT_ALPHA", 0.1)
    ambient_baseline: float = _float("DXKUMA_AMBIENT_BASELINE", 0.05)
    ambient_gain: float = _float("DXKUMA_AMBIENT_GAIN", 0.3)
    ambient_limit: float = _float("DXKUMA_AMBIENT_NUDGE_LIMIT", 0.02)
    decision_snapshot_retain_per_chat: int = _int(
        "DXKUMA_DECISION_SNAPSHOT_RETAIN_PER_CHAT", 50
    )
    model_media_kinds: str = os.environ.get("DXKUMA_MODEL_MEDIA_KINDS", "")
    multimodal_model: str | None = os.environ.get("DXKUMA_MULTIMODAL_MODEL") or None
    multimodal_model_media_kinds: str = os.environ.get(
        "DXKUMA_MULTIMODAL_MODEL_MEDIA_KINDS", "image"
    )
    multimodal_fallbacks: list[dict[str, Any]] = field(default_factory=_fallbacks)
    cross_pull_preemptible: bool = (
        os.environ.get("DXKUMA_CROSS_PLATFORM_PULL_PREEMPTIBLE", "1") != "0"
    )
    personality: str = os.environ.get("DXKUMA_PERSONALITY", "default")
    bot_names: tuple[str, ...] = field(default_factory=_bot_names)
    admin_ids: str = os.environ.get("DXKUMA_ADMIN_IDS", "")
    trial_mode: bool = os.environ.get("DXKUMA_TRIAL_MODE", "0") != "0"
    audit_export_dir: str = os.environ.get("DXKUMA_AUDIT_EXPORT_DIR", "data/audit")
    delegate_enabled: bool = os.environ.get("DXKUMA_DELEGATE_ENABLED", "1") != "0"
    delegate_preemptible: bool = (
        os.environ.get("DXKUMA_DELEGATE_PREEMPTIBLE", "1") != "0"
    )
    delegate_max_rounds: int = _int("DXKUMA_DELEGATE_MAX_ROUNDS", 10)
    slow_interrupt_peak_boost: float = _float("DXKUMA_SLOW_INTERRUPT_PEAK_BOOST", 0.1)
    slow_interrupt_half_life_seconds: float = _float(
        "DXKUMA_SLOW_INTERRUPT_HALF_LIFE_SECONDS", 60.0
    )
    slow_interrupt_window_seconds: float = _float(
        "DXKUMA_SLOW_INTERRUPT_WINDOW_SECONDS", 120.0
    )
    read_status: bool = os.environ.get("DXKUMA_READ_STATUS", "1") != "0"
    typing_status_ttl_seconds: float = _float("DXKUMA_TYPING_STATUS_TTL_SECONDS", 10.0)
    online_reconnect_ratio: float = _float("DXKUMA_ONLINE_RECONNECT_RATIO", 0.2)
    sticker_learn_concurrency: int = _int("DXKUMA_STICKER_LEARN_CONCURRENCY", 2)
    sticker_learn_per_minute: int = _int("DXKUMA_STICKER_LEARN_PER_MINUTE", 20)
    slow_interrupt_max_per_window: int = _int("DXKUMA_SLOW_INTERRUPT_MAX_PER_WINDOW", 3)
    slow_interrupt_budget_capacity: float = _float(
        "DXKUMA_SLOW_INTERRUPT_BUDGET_CAPACITY", 2.0
    )
    slow_interrupt_budget_refill: float = _float(
        "DXKUMA_SLOW_INTERRUPT_BUDGET_REFILL_PER_SECOND", 1 / 1800
    )
    persona_path: str | None = os.environ.get("DXKUMA_PERSONA_PATH") or None
    sandbox: dict[str, Any] = field(
        default_factory=lambda: _json("DXKUMA_SANDBOX", DEFAULT_SANDBOX)
    )
    health: dict[str, Any] = field(
        default_factory=lambda: _json("DXKUMA_HEALTH", DEFAULT_HEALTH)
    )
    health_digest_hour: int = _int("DXKUMA_HEALTH_DIGEST_HOUR", 9)
    health_digest_interval_seconds: int = _int(
        "DXKUMA_HEALTH_DIGEST_INTERVAL_SECONDS", 300
    )

    def validate(self) -> None:
        """生产必须 PG+Qdrant；非生产可自由混用 SQLite。"""
        if self.workspace_isolation and not self.workspace_root.strip():
            raise ValueError(
                "启用 DXKUMA_WORKSPACE_ISOLATION 时 WORKSPACE_ROOT 不能为空"
            )
        if self.environment not in {"dev", "prod"}:
            raise ValueError(f"DXKUMA_ENV 只能是 dev/prod：{self.environment}")
        if not 0 <= self.health_digest_hour <= 23:
            raise ValueError(
                f"DXKUMA_HEALTH_DIGEST_HOUR 只能是 0-23：{self.health_digest_hour}"
            )
        if self.health_digest_interval_seconds <= 0:
            raise ValueError("DXKUMA_HEALTH_DIGEST_INTERVAL_SECONDS 必须为正")
        if self.speech_display not in DISPLAY_MODES:
            raise ValueError(
                f"DXKUMA_SPEECH_DISPLAY 只能是 {'/'.join(sorted(DISPLAY_MODES))}："
                f"{self.speech_display}"
            )
        if self.tension_half_life_seconds <= 0:
            raise ValueError("DXKUMA_TENSION_HALF_LIFE_SECONDS 必须为正")
        if self.familiarity_half_life_days <= 0:
            raise ValueError("DXKUMA_FAMILIARITY_HALF_LIFE_DAYS 必须为正")
        if not 0.0 <= self.resource_energy_baseline <= 1.0:
            raise ValueError("DXKUMA_RESOURCE_ENERGY_BASELINE 须在 [0,1]")
        if self.resource_energy_scale < 0:
            raise ValueError("DXKUMA_RESOURCE_ENERGY_SCALE 不能为负")
        if self.resource_interval_seconds <= 0:
            raise ValueError("DXKUMA_RESOURCE_INTERVAL_SECONDS 必须为正")
        if self.recovery_interval_seconds <= 0:
            raise ValueError("DXKUMA_RECOVERY_INTERVAL_SECONDS 必须为正")
        if not 0.0 <= self.skill_similarity_threshold <= 1.0:
            raise ValueError(
                "DXKUMA_SKILL_SIMILARITY_THRESHOLD 须在 [0,1]："
                f"{self.skill_similarity_threshold}"
            )
        if self.environment == "prod":
            if not self.pg_dsn.startswith("postgresql"):
                raise ValueError("prod 环境的 DXKUMA_PG_DSN 必须是 PostgreSQL")
            if not self.qdrant_url:
                raise ValueError("prod 环境必须设置 DXKUMA_QDRANT_URL")


SETTINGS = Settings()
