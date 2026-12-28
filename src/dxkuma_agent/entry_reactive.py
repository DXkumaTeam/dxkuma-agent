"""nonebot 入口：门控 → 归一化 → 回合服务。"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Mapping
from contextlib import suppress
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from nonebot import get_bots, get_driver, on_message, on_notice
from nonebot.adapters import Event
from nonebot.adapters.onebot.v11 import Bot

from dxkuma_agent.adapters.interactions import REGISTRY as INTERACTIONS
from dxkuma_agent.adapters.interactions import to_interaction
from dxkuma_agent.adapters.onebot11 import CAPABILITIES, TAGS, OneBot11Sender
from dxkuma_agent.adapters.onebot12 import (
    ambient_telemetry,
    environment_signal,
    from_onebot11,
    normalize,
)
from dxkuma_agent.config import SETTINGS
from dxkuma_agent.domain import AmbientTelemetrySignal, ChatKey, InboundEvent, Scope
from dxkuma_agent.entry_transport import TransportRouter
from dxkuma_agent.gating.minimal import MinimalGate
from dxkuma_agent.gating.pipeline import TriggerPath
from dxkuma_agent.memory.embedding import flush_embedding_outbox
from dxkuma_agent.memory.media import sticker_refs
from dxkuma_agent.memory.recall import RecallWeights
from dxkuma_agent.memory.sweep import sweep_embeddings
from dxkuma_agent.memory.vectors import QdrantStore, SqliteVecStore
from dxkuma_agent.ops.health import collect as collect_health
from dxkuma_agent.ops.health_digest import digest as build_health_digest
from dxkuma_agent.presence.resource import HostResourceProbe, ResourceProbe
from dxkuma_agent.presence.resource import energy_delta as resource_energy_delta
from dxkuma_agent.presence.unanswered import crossed
from dxkuma_agent.reflection.offset import on_outcome
from dxkuma_agent.runner.callback_scan import scan as scan_callbacks
from dxkuma_agent.runner.context import load_persona
from dxkuma_agent.runner.delegator import Delegator, sdk_runner
from dxkuma_agent.runner.executor_sdk import ExecutorConfig, SdkRoundExecutor
from dxkuma_agent.runner.puller import PULL_PROMPT, Puller
from dxkuma_agent.runner.recovery import recover_delegates, recover_stale
from dxkuma_agent.runner.reflection import ReflectionLoop
from dxkuma_agent.runner.reflector_sdk import SdkReflector
from dxkuma_agent.runner.round_config import RoundConfig
from dxkuma_agent.runner.sandbox import enforce as enforce_sandbox
from dxkuma_agent.runner.service import RoundService
from dxkuma_agent.runner.side_llm import (
    AnyLlmEmbedder,
    AnyLlmSide,
    provider_needs_key,
)
from dxkuma_agent.runner.speech import SpeechFormatter
from dxkuma_agent.runner.sticker_learner import StickerLearner
from dxkuma_agent.runner.tts import AnyLlmTts
from dxkuma_agent.runner.workspace import prune_active as prune_active_workspaces
from dxkuma_agent.storage.affect import SqlAffect
from dxkuma_agent.storage.ambient import SqlAmbient
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.chat_settings import SqlChatSettings
from dxkuma_agent.storage.cleanup import cleanup
from dxkuma_agent.storage.cleanup import forget_chat as forget_chat
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.decision import SqlDecisions
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.guardian import SqlGuardians
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.storage.offset import SqlOffset
from dxkuma_agent.storage.presence import SqlPresence
from dxkuma_agent.storage.pull import SqlPull
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.schedule import SqlSchedule
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.skills import SqlSkills
from dxkuma_agent.storage.slow_interrupt import SqlSlowInterrupt
from dxkuma_agent.storage.status import SqlTyping
from dxkuma_agent.storage.stickers import SqlStickers
from dxkuma_agent.storage.trial import SqlTrialWhitelist
from dxkuma_agent.tools.port import ToolRegistry, load_modules

driver = get_driver()
logger = logging.getLogger(__name__)
_service: RoundService | None = None
_db: Database | None = None
_vectors: QdrantStore | SqliteVecStore | None = None
_embedder: AnyLlmEmbedder | None = None
_gate: MinimalGate | None = None
_gates: dict[str, MinimalGate] = {}
_cleanup_task: asyncio.Task | None = None
_escalation_task: asyncio.Task | None = None
_linger_task: asyncio.Task | None = None
_schedule: SqlSchedule | None = None
_drive_task: asyncio.Task | None = None
_drive: SqlDrive | None = None
_delegator: Delegator | None = None
_slow: SqlSlowInterrupt | None = None
_status: SqlTyping | None = None
_guardians: SqlGuardians | None = None
_trial: SqlTrialWhitelist | None = None
_side: AnyLlmSide | None = None
_offsets: SqlOffset | None = None
_decisions: SqlDecisions | None = None
_skills: SqlSkills | None = None
_reflection_task: asyncio.Task | None = None
_callback_task: asyncio.Task | None = None
_embedding_task: asyncio.Task | None = None
_health_digest_task: asyncio.Task | None = None
_recovery_task: asyncio.Task | None = None
_recovery_stops: set[asyncio.Event] = set()
RECOVERY_STOP_WAIT_SECONDS = 2.0
_callbacks: SqlCallbacks | None = None
_stickers: SqlStickers | None = None
_learner: StickerLearner | None = None
_puller: Puller | None = None
_cost: SqlCost | None = None
_memory: SqlMemory | None = None
_weights: RecallWeights | None = None
_audit: SqlAudit | None = None
_bot_streak: dict[str, int] = {}
_ambient: SqlAmbient | None = None
_affect: SqlAffect | None = None
_resource: ResourceProbe | None = None
_chat_settings: SqlChatSettings | None = None
_tool_registry: ToolRegistry | None = None
_executor: SdkRoundExecutor | None = None
_router = TransportRouter(get_bots)


def _lore_date(value: Any) -> date | None:
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    return None


@driver.on_startup
async def _start() -> None:
    global _service, _db, _vectors, _embedder, _cleanup_task, _escalation_task
    global _linger_task, _schedule, _drive_task, _drive, _offsets, _decisions
    global _reflection_task, _callback_task, _callbacks, _stickers, _learner
    global _embedding_task, _health_digest_task, _recovery_task
    global _skills
    global _guardians, _side
    global _trial
    global _chat_settings, _tool_registry, _executor
    global _puller, _cost, _memory, _weights, _audit, _ambient, _affect
    global _delegator
    global _slow
    global _status
    SETTINGS.validate()
    enforce_sandbox(SETTINGS.sandbox)
    if SETTINGS.pg_dsn.startswith("sqlite"):
        sqlite_path = SETTINGS.pg_dsn.split("///", 1)[-1]
        if sqlite_path and sqlite_path != ":memory:":
            Path(sqlite_path).parent.mkdir(parents=True, exist_ok=True)
    _db = Database(SETTINGS.pg_dsn)
    workspace_root = SETTINGS.workspace_root if SETTINGS.workspace_isolation else None
    if workspace_root:
        await asyncio.to_thread(Path(workspace_root).mkdir, parents=True, exist_ok=True)
    if _db.dialect == "sqlite":
        await _db.create_all()
    if SETTINGS.qdrant_url:
        _vectors = QdrantStore(
            SETTINGS.qdrant_url,
            episodic=SETTINGS.episodic_collection,
            checkpoint=SETTINGS.checkpoint_collection,
            skill=SETTINGS.skill_collection,
            dim=SETTINGS.embedding_dim,
            key=SETTINGS.qdrant_key,
        )
    else:
        _vectors = SqliteVecStore(
            SETTINGS.vec_db_path,
            episodic=SETTINGS.episodic_collection,
            checkpoint=SETTINGS.checkpoint_collection,
            skill=SETTINGS.skill_collection,
            dim=SETTINGS.embedding_dim,
        )
    await _vectors.ensure_collections()
    _embedder = None
    if SETTINGS.embedding_url:
        _embedder = AnyLlmEmbedder(
            provider=SETTINGS.embedding_provider,
            model=SETTINGS.embedding_model,
            api_base=SETTINGS.embedding_url,
            api_key=SETTINGS.embedding_api_key,
        )
    side_model = SETTINGS.side_model or SETTINGS.model
    # 非 Anthropic provider（ollama/vllm 等）经常无鉴权，不能因缺 key 就不建。
    if side_model and (
        SETTINGS.side_api_key or not provider_needs_key(SETTINGS.side_provider)
    ):
        _side = AnyLlmSide(
            provider=SETTINGS.side_provider,
            model=side_model,
            api_base=SETTINGS.side_api_base,
            api_key=SETTINGS.side_api_key,
            timeout=SETTINGS.side_timeout,
        )
    side_reflector = _side or SdkReflector(cc_bin=SETTINGS.cc_bin, model=SETTINGS.model)
    tts = (
        AnyLlmTts(
            provider=SETTINGS.tts_provider,
            model=SETTINGS.tts_model,
            api_base=SETTINGS.tts_api_base,
            api_key=SETTINGS.tts_api_key,
            voice=SETTINGS.tts_voice,
            audio_format=SETTINGS.tts_format,
            voices=SETTINGS.tts_voices,
            max_chars=SETTINGS.tts_max_chars,
        )
        if SETTINGS.tts_model
        else None
    )
    speech = SpeechFormatter(SETTINGS.speech_fixes)
    audit = SqlAudit(_db)
    _audit = audit
    _ambient = SqlAmbient(_db)
    _affect = SqlAffect(_db, params=SETTINGS.affect)
    _resource = (
        HostResourceProbe(interval_seconds=SETTINGS.resource_interval_seconds)
        if SETTINGS.resource_probe
        else None
    )
    _guardians = SqlGuardians(_db)
    await _guardians.seed(SETTINGS.admin_ids.split(","))
    _trial = SqlTrialWhitelist(_db)
    _chat_settings = SqlChatSettings(_db)
    jobs = SqlIngestJobs(_db)
    memory = SqlMemory(
        _db,
        _vectors,
        episodic=SETTINGS.episodic_collection,
        checkpoint=SETTINGS.checkpoint_collection,
        tension_half_life_seconds=SETTINGS.tension_half_life_seconds,
        familiarity_half_life_days=SETTINGS.familiarity_half_life_days,
    )
    _memory = memory
    weights = RecallWeights(
        recency=SETTINGS.recall_weight_recency,
        importance=SETTINGS.recall_weight_importance,
        relevance=SETTINGS.recall_weight_relevance,
        mood=SETTINGS.recall_weight_mood,
        mood_negative_scale=SETTINGS.recall_mood_negative_scale,
        half_life_seconds=SETTINGS.recall_half_life_seconds,
        profile_threshold=SETTINGS.profile_retention_threshold,
        profile_half_life_seconds=SETTINGS.profile_retention_half_life_seconds,
    )
    _schedule = SqlSchedule(_db)
    _callbacks = SqlCallbacks(_db)
    await _schedule.recover_claimed()
    await _callbacks.recover_claimed()
    _cost = SqlCost(_db)
    _stickers = SqlStickers(_db)
    _skills = SqlSkills(_db)
    _slow = SqlSlowInterrupt(_db)
    _status = SqlTyping(_db)
    _drive = SqlDrive(_db)
    _offsets = SqlOffset(_db)
    _decisions = SqlDecisions(
        _db, retain_per_chat=SETTINGS.decision_snapshot_retain_per_chat
    )
    _learner = StickerLearner(
        _stickers,
        side_reflector,
        load_persona(Path(SETTINGS.persona_path) if SETTINGS.persona_path else None),
        cost=_cost,
        decisions=_decisions,
        audit=_audit,
        concurrency=SETTINGS.sticker_learn_concurrency,
        per_minute=SETTINGS.sticker_learn_per_minute,
        cap=SETTINGS.cost_cap_multimodal,
    )
    _puller = Puller(
        _db,
        SqlPull(_db),
        memory,
        sdk_runner(
            cc_bin=SETTINGS.cc_bin,
            model=SETTINGS.model,
            sandbox=SETTINGS.sandbox,
            system_prompt=PULL_PROMPT,
            tools=["Bash", "Read", "Write", "WebFetch", "Grep", "Glob"],
            workspace_root=workspace_root,
        ),
        side_reflector,
        load_persona(Path(SETTINGS.persona_path) if SETTINGS.persona_path else None),
        interval_seconds=SETTINGS.cross_pull_interval_seconds,
        preemptible=SETTINGS.cross_pull_preemptible,
        cost=_cost,
        decisions=_decisions,
        audit=_audit,
        cap=SETTINGS.cost_cap_delegate,
        busy=lambda chat_id: (
            _service is not None and _service._dispatcher.busy(chat_id)
        ),
    )
    delegator = (
        Delegator(
            SqlDelegate(_db),
            _callbacks,
            sdk_runner(
                cc_bin=SETTINGS.cc_bin,
                model=SETTINGS.model,
                sandbox=SETTINGS.sandbox,
                max_turns=SETTINGS.delegate_max_rounds,
                workspace_root=workspace_root,
            ),
            concurrency=SETTINGS.delegate_concurrency,
            result_chars=SETTINGS.delegate_result_chars,
            cost=_cost,
            cap=SETTINGS.cost_cap_delegate,
            audit=_audit,
            callback_max_pending=SETTINGS.callback_max_pending_per_chat,
        )
        if SETTINGS.delegate_enabled
        else None
    )
    _delegator = delegator
    _tool_registry = ToolRegistry()
    load_modules(SETTINGS.tool_modules, _tool_registry)
    executor = SdkRoundExecutor(
        lambda bot: OneBot11Sender(bot),
        config=ExecutorConfig(
            cc_bin=SETTINGS.cc_bin,
            model=SETTINGS.model,
            wall_seconds=SETTINGS.round_wall_seconds,
            max_turns=SETTINGS.max_turns_safety,
            persona_path=(
                Path(SETTINGS.persona_path) if SETTINGS.persona_path else None
            ),
            sandbox=SETTINGS.sandbox,
            workspace_root=workspace_root,
            tags=TAGS,
            recall_weights=weights,
            search_pool=SETTINGS.search_memory_pool,
            search_chars=SETTINGS.search_memory_chars,
            recall_unlock_threshold=SETTINGS.recall_unlock_threshold,
            media_kinds={
                k.strip() for k in SETTINGS.model_media_kinds.split(",") if k.strip()
            },
            fallback_chain=[
                (
                    str(item.get("model", "")),
                    {str(k) for k in item.get("kinds", [])},
                )
                for item in SETTINGS.multimodal_fallbacks
                if item.get("model")
            ],
            speech=speech,
            speech_display=SETTINGS.speech_display,
            tts_cap=SETTINGS.cost_cap_tts,
            embedding_cap=SETTINGS.cost_cap_embedding,
            multimodal_cap=SETTINGS.cost_cap_multimodal,
            recall_window_seconds=SETTINGS.recall_window_seconds,
            callback_max_pending=SETTINGS.callback_max_pending_per_chat,
            self_recall_per_minute=SETTINGS.self_recall_per_minute,
            edit_per_minute=SETTINGS.edit_per_minute,
            edit_max_per_message=SETTINGS.edit_max_per_message,
            skill_list_limit=SETTINGS.skill_list_limit,
            skill_full_text_max_chars=SETTINGS.skill_full_text_max_chars,
            skill_collection=SETTINGS.skill_collection,
            tool_timeout_seconds=SETTINGS.tool_timeout_seconds,
            delegate_preemptible=SETTINGS.delegate_preemptible,
        ),
        memory=memory,
        embedder=_embedder,
        vectors=_vectors,
        db=_db,
        chat_settings=_chat_settings,
        delegator=delegator,
        stickers=_stickers,
        side=_side,
        judge=side_reflector,
        tts=tts,
        audit=audit,
        cost=_cost,
        decisions=_decisions,
        skills=_skills,
        callbacks=_callbacks,
        drive=_drive,
        tool_registry=_tool_registry,
        mcp_servers=SETTINGS.mcp_servers,
        human_pending=lambda chat_id: (
            _service is not None and _service._dispatcher.has_pending(chat_id)
        ),
    )
    _weights = weights
    _executor = executor
    _service = RoundService(
        executor,
        SqlSentLog(_db),
        audit,
        max_sends=SETTINGS.max_sends_per_turn,
        wall_seconds=SETTINGS.round_wall_seconds,
        concurrency=SETTINGS.max_concurrency,
        queue_limit=SETTINGS.queue_limit,
        debounce_seconds=SETTINGS.debounce_seconds,
        queue_wait_seconds=SETTINGS.queue_wait_seconds,
        round_store=SqlRoundStore(_db),
        note_for=jobs.take_note,
        sender_for=lambda bot: OneBot11Sender(bot),
        embedder=_embedder,
        vectors=_vectors,
        db=_db,
        presence=SqlPresence(_db),
        affect=SqlAffect(_db, params=SETTINGS.affect),
        memory=memory,
        schedule=_schedule,
        decisions=_decisions,
        drive=_drive,
        offsets=_offsets,
        slow=_slow,
        status=_status,
        cost=_cost,
        transport_for=_router.resolve,
        config=RoundConfig(
            embedding_collection=SETTINGS.episodic_collection,
            embed_model=SETTINGS.embedding_model,
            embed_batch_limit=SETTINGS.embedding_batch_limit,
            embed_seconds=SETTINGS.embedding_timeout,
            recall_weights=weights,
            recall_top_k=SETTINGS.recall_top_k,
            recall_pool=SETTINGS.recall_candidate_pool,
            snapshot_chars=SETTINGS.snapshot_max_chars,
            knowledge_limit=SETTINGS.knowledge_max_per_turn,
            knowledge_date_window_days=SETTINGS.knowledge_date_window_days,
            recent_event_days=SETTINGS.recent_event_days,
            archive_threshold=SETTINGS.archive_failure_threshold,
            silence_capacity=SETTINGS.silence_budget_capacity,
            silence_refill=SETTINGS.silence_budget_refill,
            unlock_floor_scale=SETTINGS.progressive_unlock_gate_scale_floor,
            read_delay_base=SETTINGS.read_delay_base_seconds,
            read_delay_ceiling_private=SETTINGS.read_delay_private_ceiling,
            read_delay_ceiling_group=SETTINGS.read_delay_group_ceiling,
            read_delay_ceiling_cold=SETTINGS.read_delay_cold_ceiling,
            circadian_start_hour=SETTINGS.circadian_start_hour,
            circadian_end_hour=SETTINGS.circadian_end_hour,
            circadian_amount=SETTINGS.circadian_amount,
            recall_unlock_threshold=SETTINGS.recall_unlock_threshold,
            relations_unlock_threshold=SETTINGS.relations_unlock_threshold,
            linger_base=SETTINGS.linger_base_seconds,
            linger_span=SETTINGS.linger_span_seconds,
            reconnect_base=SETTINGS.drive_reconnect_base_seconds,
            reconnect_partial_ratio=SETTINGS.drive_partial_ratio,
            override_seconds=SETTINGS.drive_override_seconds,
            time_since_min=SETTINGS.drive_time_since_min_seconds,
            offset_floor=SETTINGS.proactivity_offset_floor,
            offset_ceiling=SETTINGS.proactivity_offset_ceiling,
            offset_up=SETTINGS.proactivity_offset_up_step,
            offset_down=SETTINGS.proactivity_offset_down_step,
            slow_peak_boost=SETTINGS.slow_interrupt_peak_boost,
            slow_half_life=SETTINGS.slow_interrupt_half_life_seconds,
            slow_window=SETTINGS.slow_interrupt_window_seconds,
            slow_max_per_window=SETTINGS.slow_interrupt_max_per_window,
            interrupt_budget_capacity=SETTINGS.slow_interrupt_budget_capacity,
            interrupt_budget_refill=SETTINGS.slow_interrupt_budget_refill,
            cap_reply=SETTINGS.cost_cap_reply,
            cap_proactive=SETTINGS.cost_cap_proactive,
            cap_reflection=SETTINGS.cost_cap_reflection,
            cap_multimodal=SETTINGS.cost_cap_multimodal,
            cap_embedding=SETTINGS.cost_cap_embedding,
            cap_delegate=SETTINGS.cost_cap_delegate,
            typing_ttl=SETTINGS.typing_status_ttl_seconds,
            online_ratio=SETTINGS.online_reconnect_ratio,
            lore=[
                (
                    int(item.get("priority", 8)),
                    str(item.get("content", "")),
                    [str(x) for x in item.get("trigger_keywords", [])],
                    _lore_date(item.get("date")),
                )
                for item in SETTINGS.persona_lore
            ],
        ),
    )
    # 启动时本进程尚不持有任何回合，10 分钟内的悬挂回合也要收。
    await recover_stale(
        _db,
        audit,
        minutes=0,
        max_pending=SETTINGS.callback_max_pending_per_chat,
    )
    with suppress(Exception):
        await flush_embedding_outbox(_cost)
    await recover_delegates(
        _db, audit, max_pending=SETTINGS.callback_max_pending_per_chat
    )
    _cleanup_task = asyncio.create_task(_cleanup_loop())
    _escalation_task = asyncio.create_task(_escalation_loop())
    _linger_task = asyncio.create_task(_linger_loop())
    _drive_task = asyncio.create_task(_drive_loop())
    _reflection_task = asyncio.create_task(_reflection_loop())
    _callback_task = asyncio.create_task(_callback_loop())
    _embedding_task = (
        asyncio.create_task(_embedding_loop()) if _embedder is not None else None
    )
    _health_digest_task = asyncio.create_task(_health_digest_loop())
    _recovery_task = asyncio.create_task(_recovery_loop())


async def _cleanup_loop() -> None:
    assert _db is not None and _vectors is not None
    while True:
        try:
            await cleanup(
                _db,
                _vectors,
                SETTINGS.retention_days,
                max_sends=SETTINGS.max_sends_per_turn,
            )
            if SETTINGS.workspace_isolation:
                from datetime import UTC, datetime, timedelta

                await prune_active_workspaces(
                    _db,
                    SETTINGS.workspace_root,
                    datetime.now(UTC) - timedelta(days=SETTINGS.retention_days),
                )
        except Exception:
            logger.warning("cleanup failed", exc_info=True)
        await asyncio.sleep(86400)


async def _escalation_loop() -> None:
    from datetime import UTC, datetime

    assert _db is not None
    presence = SqlPresence(_db)
    affect = SqlAffect(_db, params=SETTINGS.affect)
    while True:
        try:
            now = datetime.now(UTC)
            for row in await presence.scan_unanswered(now):
                steps = crossed(row["sent_at"], row["stage"], now)
                for stage, dv, de in steps:
                    await affect.apply_escalation(row["chat_id"], dv=dv, de=de)
                    await presence.advance_unanswered(row["id"], stage)
        except Exception:
            logger.warning("escalation scan failed", exc_info=True)
        await asyncio.sleep(SETTINGS.unanswered_interval_seconds)


async def _linger_loop() -> None:
    from datetime import UTC, datetime

    assert _schedule is not None and _service is not None
    while True:
        try:
            for job in await _schedule.due(datetime.now(UTC)):
                if not await _trial_ok(job["chat_id"]):
                    continue
                await _service.linger_tick(dict(job))
        except Exception:
            logger.warning("linger tick failed", exc_info=True)
        await asyncio.sleep(SETTINGS.linger_tick_interval_seconds)


def _tick_path(
    chat: ChatKey, state: Mapping[str, Any], intents: list, now: datetime
) -> TriggerPath | None:
    """到期状态 → 触发路径；群聊无意图的普通 tick 直接跳过。"""
    override = state.get("override_until")
    if isinstance(override, datetime):
        if override.tzinfo is None:
            override = override.replace(tzinfo=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
    path = (
        TriggerPath.IMMEDIATE_FOLLOWUP
        if override and override <= now
        else TriggerPath.DRIVE_TICK
    )
    if chat.scope is Scope.GROUP and not intents and path is TriggerPath.DRIVE_TICK:
        return None
    return path


async def _drive_loop() -> None:
    from datetime import UTC

    from dxkuma_agent.domain import ChatKey, Scope
    from dxkuma_agent.reflection.offset import decay as offset_decay

    assert _db is not None and _drive is not None and _service is not None
    affect = SqlAffect(_db, params=SETTINGS.affect)
    while True:
        try:
            now = datetime.now(UTC)
            for attempt in await _drive.due_attempts(
                now, window_seconds=SETTINGS.drive_override_seconds
            ):
                await _drive.mark(attempt["id"], "fell_flat")
                await affect.apply_outcome(attempt["chat_id"], "fell_flat")
                await affect.apply_escalation(attempt["chat_id"], dv=-0.05, de=-0.05)
                if _offsets:
                    current = await _offsets.get(attempt["chat_id"])
                    await _offsets.set(
                        attempt["chat_id"],
                        on_outcome(
                            current,
                            landed=False,
                            floor=SETTINGS.proactivity_offset_floor,
                            ceiling=SETTINGS.proactivity_offset_ceiling,
                            up_step=SETTINGS.proactivity_offset_up_step,
                            down_step=SETTINGS.proactivity_offset_down_step,
                        ),
                    )
            if _offsets:
                hours = SETTINGS.drive_interval_seconds / 3600
                for row in await _offsets.all():
                    moved = offset_decay(
                        row["offset"],
                        hours=hours,
                        per_hour=SETTINGS.proactivity_offset_decay_per_hour,
                        floor=SETTINGS.proactivity_offset_floor,
                        ceiling=SETTINGS.proactivity_offset_ceiling,
                    )
                    if moved != row["offset"]:
                        await _offsets.set(row["chat_id"], moved)
            for state in await _drive.due(now):
                chat_id = state["chat_id"]
                chat = ChatKey.parse(chat_id)
                actor = chat.native_id if chat.scope is Scope.PRIVATE else ""
                if not await _trial_ok(chat_id):
                    continue
                if (
                    _puller is not None
                    and chat.scope is Scope.PRIVATE
                    and await _puller.maybe_start(chat, actor)
                ):
                    await _drive.defer(
                        chat_id, now=now, seconds=SETTINGS.drive_interval_seconds
                    )
                    continue
                intents = await _drive.due_intents(chat_id, now)
                path = _tick_path(chat, state, intents, now)
                if path is None:
                    continue
                await _service.drive_tick(chat, actor, path, intents)
        except Exception:
            logger.warning("drive tick failed", exc_info=True)
        await asyncio.sleep(SETTINGS.drive_interval_seconds)


async def _reflection_loop() -> None:
    from dxkuma_agent.runner.context import load_persona

    assert (
        _db is not None
        and _drive is not None
        and _memory is not None
        and _offsets is not None
        and _decisions is not None
        and _skills is not None
    )
    reflection_model = (
        SETTINGS.reflection_model or SETTINGS.side_model or SETTINGS.model
    )
    if _side is not None and reflection_model:
        reflector = AnyLlmSide(
            provider=SETTINGS.side_provider,
            model=reflection_model,
            api_base=SETTINGS.side_api_base,
            api_key=SETTINGS.side_api_key,
            timeout=SETTINGS.side_timeout,
        )
    else:
        reflector = SdkReflector(
            cc_bin=SETTINGS.cc_bin,
            model=reflection_model,
            sandbox=SETTINGS.sandbox,
        )
    loop = ReflectionLoop(
        _db,
        _drive,
        _memory,
        _offsets,
        _skills,
        _decisions,
        reflector=reflector,
        vectors=_vectors,
        embedder=_embedder,
        skill_collection=SETTINGS.skill_collection,
        skill_threshold=SETTINGS.skill_similarity_threshold,
        persona=load_persona(
            Path(SETTINGS.persona_path) if SETTINGS.persona_path else None
        ),
        window_seconds=SETTINGS.reflection_window_seconds,
        offset_floor=SETTINGS.proactivity_offset_floor,
        offset_ceiling=SETTINGS.proactivity_offset_ceiling,
        cost=_cost,
        audit=_audit,
        cap=SETTINGS.cost_cap_reflection,
        embedding_cap=SETTINGS.cost_cap_embedding,
    )
    await loop.backfill_skills()
    while True:
        await asyncio.sleep(SETTINGS.reflection_interval_seconds)
        try:
            await loop.run_once(allow=_trial_ok)
        except Exception:
            logger.warning("reflection run failed", exc_info=True)


async def _callback_loop() -> None:
    from datetime import UTC, datetime

    assert _callbacks is not None and _service is not None and _audit is not None
    while True:
        if _delegator is not None:
            try:
                await _delegator.flush_pending_callbacks()
            except Exception:
                logger.warning("delegate callback retry failed", exc_info=True)
        try:
            await scan_callbacks(
                _callbacks,
                _service.callback_tick,
                _audit,
                now=datetime.now(UTC),
                is_busy=_service._dispatcher.busy,
                max_attempts=SETTINGS.callback_max_attempts,
                backoff_seconds=SETTINGS.callback_retry_base_seconds,
                allow=_trial_ok,
            )
        except Exception:
            logger.warning("callback scan failed", exc_info=True)
        await asyncio.sleep(SETTINGS.callback_scan_interval_seconds)


async def _embedding_loop() -> None:
    assert _db is not None and _vectors is not None and _embedder is not None
    while True:
        await asyncio.sleep(SETTINGS.embedding_sweep_interval_seconds)
        try:
            async with asyncio.timeout(SETTINGS.embedding_timeout):
                n = await sweep_embeddings(
                    _db,
                    _vectors,
                    _embedder,
                    episodic=SETTINGS.episodic_collection,
                    checkpoint=SETTINGS.checkpoint_collection,
                    model=SETTINGS.embedding_model,
                    batch_limit=SETTINGS.embedding_batch_limit,
                    cost=_cost,
                    cap=SETTINGS.cost_cap_embedding,
                )
            if n and _audit is not None:
                await _audit.write("embedding_swept", count=n)
        except Exception as exc:
            logger.warning("embedding sweep failed", exc_info=True)
            if _audit is not None:
                await _audit.write(
                    "embedding_sweep_failed", error_type=type(exc).__name__
                )


async def _recovery_loop() -> None:
    """运行期持续认领失租回合与到期 ingest 重试，不只在启动时扫描一次。

    每次循环持有自己的停止事件；同一进程重启新循环不会清除旧循环的停止身份。
    """
    assert _db is not None and _audit is not None
    stop = asyncio.Event()
    _recovery_stops.add(stop)
    try:
        while not stop.is_set():
            await asyncio.sleep(SETTINGS.recovery_interval_seconds)
            if stop.is_set():
                return
            try:
                await recover_stale(
                    _db,
                    _audit,
                    minutes=0,
                    max_pending=SETTINGS.callback_max_pending_per_chat,
                )
            except Exception:
                logger.warning("runtime recovery scan failed", exc_info=True)
            if stop.is_set():
                return
            try:
                await flush_embedding_outbox(_cost)
            except Exception:
                logger.warning("runtime embedding outbox replay failed", exc_info=True)
            if stop.is_set():
                return
    finally:
        _recovery_stops.discard(stop)


async def _health_digest_loop() -> None:
    from datetime import datetime

    assert _db is not None
    audit = SqlAudit(_db)
    while True:
        try:
            now = datetime.now().astimezone()
            today = now.date().isoformat()
            last = await audit.recent(1, kind="health_digest")
            done_today = bool(last and last[0]["payload"].get("date") == today)
            if now.hour >= SETTINGS.health_digest_hour and not done_today:
                signals = await collect_health(
                    _db,
                    SETTINGS.health,
                    skills=_skills,
                    vectors=_vectors,
                    skill_collection=SETTINGS.skill_collection,
                    embedding_model=SETTINGS.embedding_model,
                )
                body = build_health_digest(signals, now)
                if body:
                    await audit.write("health_digest", **body)
        except Exception:
            logger.warning("health digest failed", exc_info=True)
        await asyncio.sleep(SETTINGS.health_digest_interval_seconds)


@driver.on_shutdown
async def _stop() -> None:
    for stop in list(_recovery_stops):
        stop.set()
    if _cleanup_task:
        _cleanup_task.cancel()
    if _escalation_task:
        _escalation_task.cancel()
    if _linger_task:
        _linger_task.cancel()
    if _drive_task:
        _drive_task.cancel()
    if _reflection_task:
        _reflection_task.cancel()
    if _callback_task:
        _callback_task.cancel()
    if _embedding_task:
        _embedding_task.cancel()
    if _health_digest_task:
        _health_digest_task.cancel()
    if _recovery_task:
        recovery = _recovery_task
        recovery.cancel()
        done, _pending = await asyncio.wait(
            {recovery}, timeout=RECOVERY_STOP_WAIT_SECONDS
        )
        if done:
            with suppress(asyncio.CancelledError, Exception):
                recovery.result()
        else:
            logger.warning("recovery task stop timed out")

            def _consume_recovery(task: asyncio.Task) -> None:
                if task.cancelled():
                    return
                with suppress(BaseException):
                    task.exception()

            recovery.add_done_callback(_consume_recovery)
    if _service:
        await _service.close()
    if _vectors:
        await _vectors.close()
    if _embedder:
        close = getattr(_embedder, "close", None)
        if close is not None:
            await close()
    if _db:
        await _db.dispose()


matcher = on_message(priority=10)
notice = on_notice(priority=10)


def to_onebot12(event: Event) -> dict[str, Any]:
    # NoneBot11 预处理会从 message 里剥掉 @本人/回复段并改写进 to_me/reply；
    # original_message 保留原始段，用它才能还原 mention 与 reply_to。
    raw = event.model_dump()
    original = raw.get("original_message")
    if isinstance(original, list) and original:
        raw["message"] = original
    return from_onebot11(raw)


async def _is_admin(user_id: str) -> bool:
    if _guardians is None:
        ids = {x.strip() for x in SETTINGS.admin_ids.split(",") if x.strip()}
        return not ids or user_id in ids
    if await _guardians.exists(user_id):
        return True
    return await _guardians.count() == 0


async def _trial_ok(chat_id: str) -> bool:
    """后台回路（drive/callback/linger/reflection）的测试期闸；关闭时全放行。"""
    if not SETTINGS.trial_mode:
        return True
    try:
        chat = ChatKey.parse(chat_id)
    except ValueError:
        return True
    if chat.scope is Scope.PRIVATE and await _is_admin(chat.native_id):
        return True
    return _trial is not None and await _trial.exists(chat_id)


async def _is_group_admin(bot: Bot, group_id: str, user_id: str) -> bool:
    try:
        info = await bot.call_api(
            "get_group_member_info",
            group_id=group_id,
            user_id=user_id,
            no_cache=True,
        )
    except Exception:
        return False
    return str((info or {}).get("role", "")) in {"admin", "owner"}


async def _ambient_beat(chat_id: str) -> None:
    if _ambient is None or _affect is None:
        return
    nudge = await _ambient.beat(
        chat_id,
        alpha=SETTINGS.ambient_alpha,
        baseline=SETTINGS.ambient_baseline,
        gain=SETTINGS.ambient_gain,
        limit=SETTINGS.ambient_limit,
    )
    await _affect.apply_ambient(chat_id, delta=nudge)
    if _resource is not None:
        try:
            sample = await _resource.sample()
        except Exception:
            sample = None
        if sample is not None:
            delta = resource_energy_delta(
                sample,
                baseline=SETTINGS.resource_energy_baseline,
                scale=SETTINGS.resource_energy_scale,
            )
            if delta:
                await _affect.apply_ambient(chat_id, delta=delta)


async def _telemetry_tick(signal: AmbientTelemetrySignal) -> None:
    """per-user 遥测：恒喂 tier-1 速率，显著者再作 drive 事件候选。"""
    if _service is None or signal.is_bot:
        return
    chat = ChatKey(signal.platform, Scope.PRIVATE, signal.user_id)
    await _ambient_beat(str(chat))
    if signal.significant:
        await _service.telemetry_tick(signal)


def _note_source(chat_id: str, is_bot: bool) -> bool:
    """连续智能体源计数；返回 True 表示已熔断、本事件应丢弃。

    人源事件清零；阈值 <=0 关闭。反应式消息与交互原语共用同一份计数。
    """
    if SETTINGS.loop_breaker_threshold <= 0:
        return False
    if not is_bot:
        _bot_streak[chat_id] = 0
        return False
    streak = _bot_streak.get(chat_id, 0) + 1
    _bot_streak[chat_id] = streak
    return streak > SETTINGS.loop_breaker_threshold


def _ensure_gate(self_id: str) -> MinimalGate:
    global _gate
    if _gate is None:
        _gates.clear()
    gate = _gates.get(self_id)
    if gate is None:
        gate = MinimalGate(self_id, names=SETTINGS.bot_names)
        _gates[self_id] = gate
    _gate = gate
    return gate


@notice.handle()
async def _on_notice(bot: Bot, event: Event) -> None:
    if _service is None:
        return
    raw = event.model_dump()
    actor = str(raw.get("user_id") or "")
    if not actor:
        return
    notice = raw.get("notice_type")
    group_id = raw.get("group_id")
    chat = ChatKey(
        "onebot12",
        Scope.GROUP if group_id else Scope.PRIVATE,
        str(group_id or actor),
    )
    _router.remember(chat, bot)

    async def interaction(ev: Any, text: str) -> None:
        assert _service is not None
        if ev.chat.scope is Scope.GROUP and not ev.is_bot:
            await _ambient_beat(str(ev.chat))
        await _service.submit(
            InboundEvent(
                message_id=f"interaction:{uuid.uuid4().hex}",
                chat=ev.chat,
                sender_id=ev.actor_id,
                sender_name=str((raw.get("sender") or {}).get("nickname", "")),
                text=text,
                is_bot=ev.is_bot,
                transport=bot,
            )
        )

    ev = to_interaction(raw, bot.self_id)
    if ev is not None:
        text = INTERACTIONS.render(ev.kind, ev.payload)
        if text is None:
            return
        if ev.kind == "reaction" and ev.target_id:
            own = await _service.sent_log.by_message(ev.target_id)
            ev.target_is_self = own is not None and own.chat_id == str(ev.chat)
        if ev.target_is_self and ev.wakes:
            if _note_source(str(ev.chat), ev.is_bot):
                return
            await interaction(ev, text)
        else:
            if _note_source(str(ev.chat), ev.is_bot):
                return
            if ev.chat.scope is Scope.GROUP and not ev.is_bot:
                await _ambient_beat(str(ev.chat))
            await _service.environment_tick(
                ev.chat, ev.actor_id, text, is_bot=ev.is_bot, transport=bot
            )
        return
    if SETTINGS.read_status and chat.scope is Scope.PRIVATE:
        telemetry = ambient_telemetry(raw)
        if telemetry is not None:
            await _telemetry_tick(telemetry)
        if notice in {"typing", "input_status"} and CAPABILITIES.read_typing_status:
            await _service.typing_notice(actor)
            return
        if notice in {"online", "presence", "friend_online"} and (
            CAPABILITIES.read_online_status
        ):
            await _service.online_notice(chat)
            return
    signal = environment_signal(raw, bot.self_id)
    if signal is None or not signal.significant:
        return
    if _note_source(str(signal.chat), signal.is_bot):
        return
    if signal.chat.scope is Scope.GROUP and not signal.is_bot:
        await _ambient_beat(str(signal.chat))
    await _service.environment_tick(
        signal.chat, signal.actor_id, signal.text, is_bot=signal.is_bot, transport=bot
    )


@matcher.handle()
async def _on_message(bot: Bot, event: Event) -> None:
    if _service is None:
        return
    if event.get_plaintext().strip().startswith(("/forget", "/trial")):
        return
    raw = to_onebot12(event)
    inbound = normalize(raw)
    if inbound is None:
        return
    if _note_source(str(inbound.chat), inbound.is_bot):
        return
    if inbound.chat.scope is Scope.GROUP and not inbound.is_bot:
        await _ambient_beat(str(inbound.chat))
    inbound.transport = bot
    _router.remember(inbound.chat, bot)
    if _learner:
        _learner.submit(str(inbound.chat), sticker_refs(inbound.segments))
    gate = _ensure_gate(bot.self_id)
    decision = await gate.check(inbound, _service.sent_log)
    if not decision.passed:
        if inbound.chat.scope is Scope.GROUP and (
            decision.reason != "unaddressed" or bool(getattr(event, "to_me", False))
        ):
            logger.warning(
                "群消息未过寻址门 reason=%s chat=%s self_id=%s "
                "text=%r segments=%r raw=%r",
                decision.reason,
                inbound.chat,
                bot.self_id,
                inbound.text,
                inbound.segments,
                raw.get("message"),
            )
        if inbound.chat.scope is Scope.GROUP and decision.reason == "unaddressed":
            if _schedule:
                await _schedule.cancel(str(inbound.chat))
            await _service.slow_interrupt(inbound)
        return
    if _puller and inbound.chat.scope is Scope.PRIVATE:
        await _puller.preempt(inbound.sender_id)
    if _delegator:
        await _delegator.preempt(str(inbound.chat))
    if _schedule:
        await _schedule.cancel(str(inbound.chat))
    if _drive:
        from datetime import UTC as _UTC
        from datetime import datetime as _dt

        landed = await _drive.land_latest(str(inbound.chat))
        if landed and _affect:
            await _affect.apply_outcome(str(inbound.chat), "landed")
        if landed and _offsets:
            current = await _offsets.get(str(inbound.chat))
            await _offsets.set(
                str(inbound.chat),
                on_outcome(
                    current,
                    landed=True,
                    floor=SETTINGS.proactivity_offset_floor,
                    ceiling=SETTINGS.proactivity_offset_ceiling,
                    up_step=SETTINGS.proactivity_offset_up_step,
                    down_step=SETTINGS.proactivity_offset_down_step,
                ),
            )
        await _drive.reset(
            str(inbound.chat),
            now=_dt.now(_UTC),
            base_seconds=SETTINGS.drive_reconnect_base_seconds,
        )
    if _service.presence:
        await _service.presence.touch(str(inbound.chat))
        await _service.presence.clear_unanswered(str(inbound.chat))
    await _service.submit(inbound)


# 命令/门 matcher 在独立模块注册；放末尾避免与共享助手循环导入。
import dxkuma_agent.entry_commands  # noqa: E402, F401
