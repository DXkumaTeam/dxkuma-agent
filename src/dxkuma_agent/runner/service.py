"""回合服务：入队、事务、收尾。"""

from __future__ import annotations

import asyncio
import math
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.domain import AmbientTelemetrySignal, ChatKey, InboundEvent, Scope
from dxkuma_agent.gating.pipeline import (
    GateInput,
    TriggerPath,
    Verdict,
    evaluate,
    level1_score,
    threshold,
)
from dxkuma_agent.gating.pipeline import (
    TriggerKind as GateKind,
)
from dxkuma_agent.memory.affect import AffectState
from dxkuma_agent.memory.commit import (
    payload_from_json,
    payload_to_json,
    profiles_from_json,
    profiles_to_json,
)
from dxkuma_agent.memory.embedding import (
    Embedder,
    admit_embedding,
    embed_metered,
)
from dxkuma_agent.memory.ingest import embed_commit
from dxkuma_agent.memory.sent_log import (
    LEGACY_INDEX_SEARCH_CAP,
    SentLog,
    classify_legacy_mark,
    match_legacy_keys,
)
from dxkuma_agent.memory.snapshot import SnapshotData, render_snapshot
from dxkuma_agent.memory.trigger import match
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.memory.write import write_commit, write_profile
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.presence.cold_start import (
    is_cold_start,
    recall_unlocked,
)
from dxkuma_agent.presence.linger import linger_delay_seconds, linger_probability
from dxkuma_agent.presence.read_delay import read_delay as delay_seconds
from dxkuma_agent.presence.render import render_affective_state
from dxkuma_agent.presence.slow_interrupt import active as slow_active
from dxkuma_agent.presence.slow_interrupt import boost as slow_boost
from dxkuma_agent.presence.temporal import period as day_period
from dxkuma_agent.presence.temporal import time_since
from dxkuma_agent.runner.callback_scan import CallbackResult
from dxkuma_agent.runner.dispatcher import Batch, Dispatcher
from dxkuma_agent.runner.outcome import RunOutcome
from dxkuma_agent.runner.pipeline import Phase, Pipeline
from dxkuma_agent.runner.retention import DURABLE, persists, retention_for
from dxkuma_agent.runner.round_config import RoundConfig
from dxkuma_agent.runner.self_control import RateBudget
from dxkuma_agent.runner.state import Round, TriggerKind
from dxkuma_agent.runner.transaction import JobInvalidated, RoundTransaction
from dxkuma_agent.storage import claims as claim_cfg
from dxkuma_agent.storage.affect import SqlAffect
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.audit import scrub_round_transcript
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cleanup import forget_version
from dxkuma_agent.storage.decision import SqlDecisions
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version
from dxkuma_agent.storage.job_outcomes import (
    RECOVERABLE_OUTCOMES,
    JobCompletion,
    JobRecovery,
    SqlJobOutcomes,
)
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.storage.offset import SqlOffset
from dxkuma_agent.storage.presence import SqlPresence
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    delete_side_effects,
    publish_round_decision,
    round_side_effects_to_remove,
)
from dxkuma_agent.storage.rounds import ROUND_LEASE_SECONDS
from dxkuma_agent.storage.schedule import SqlSchedule
from dxkuma_agent.storage.slow_interrupt import SqlSlowInterrupt
from dxkuma_agent.storage.status import SqlTyping
from dxkuma_agent.storage.tables import event as event_t
from dxkuma_agent.storage.tables import round as round_t

_POOL_BY_PATH = {
    TriggerPath.REACTIVE: "reply",
    TriggerPath.CALLBACK: "reply",
    TriggerPath.SLOW_INTERRUPT: "reply",
    TriggerPath.DRIVE_TICK: "proactive",
    TriggerPath.IMMEDIATE_FOLLOWUP: "proactive",
    TriggerPath.ENVIRONMENT_SIGNAL: "proactive",
}


def _cost_pool(path: TriggerPath, kind: GateKind | None = None) -> str:
    # 周期性 linger 复用 SLOW_INTERRUPT 路径判断沉默预算，但它是主动评估，
    # 不能占用受保护的前台 reply 费用池。
    if kind is GateKind.PERIODIC and path is TriggerPath.SLOW_INTERRUPT:
        return "proactive"
    return _POOL_BY_PATH[path]


@dataclass(slots=True)
class _Injected:
    recalled: list[str] = field(default_factory=list)
    archived: list[str] = field(default_factory=list)
    intents: list[str] = field(default_factory=list)


@dataclass(slots=True)
class _OwnerGuard:
    check: Callable[[], Awaitable[bool]]
    check_in: Callable[[AsyncSession], Awaitable[bool]]
    token: str | None = None


_RUN_ROUND_IDS: ContextVar[list[str] | None] = ContextVar(
    "dxkuma_run_round_ids", default=None
)

_TERMINAL_CALLBACK_STATES = frozenset({"dead", "cancelled", "done", "delivered"})
PENDING_COMPLETION_TTL_SECONDS = 3600.0
PENDING_COMPLETION_MAX = 256


class RoundExecutor(Protocol):
    async def execute(
        self,
        round: Round,
        events: list[InboundEvent],
        tx: RoundTransaction,
        note: str | None = None,
        preamble: str = "",
        energy: float = 0.0,
        unlock: float = 1.0,
    ) -> None: ...


class RoundStore(Protocol):
    async def create(
        self,
        r: Round,
        *,
        owner_id: str | None = None,
        lease_seconds: float = ...,
    ) -> None: ...

    async def close(self, r: Round, *, owner_id: str | None = None) -> object: ...


class RoundService:
    def __init__(
        self,
        executor: RoundExecutor,
        sent_log: SentLog,
        audit: AuditSink,
        *,
        max_sends: int,
        wall_seconds: float,
        concurrency: int,
        queue_limit: int,
        debounce_seconds: float,
        queue_wait_seconds: float = 60.0,
        round_store: RoundStore | None = None,
        note_for: Callable[[str], Awaitable[str | None]] | None = None,
        sender_for: Callable[[Any], Any] | None = None,
        embedder: Embedder | None = None,
        vectors: VectorStore | None = None,
        db: Database | None = None,
        memory: SqlMemory | None = None,
        presence: SqlPresence | None = None,
        affect: SqlAffect | None = None,
        schedule: SqlSchedule | None = None,
        decisions: SqlDecisions | None = None,
        rng: Callable[[], float] | None = None,
        drive: SqlDrive | None = None,
        offsets: SqlOffset | None = None,
        slow: SqlSlowInterrupt | None = None,
        status: SqlTyping | None = None,
        cost=None,
        transport_for: Callable[[ChatKey], object] | None = None,
        config: RoundConfig | None = None,
    ) -> None:
        cfg = config or RoundConfig()
        self._cfg = cfg
        self._executor = executor
        self._sent_log = sent_log
        self._audit = audit
        self._wall_seconds = wall_seconds
        self._max_sends = max_sends
        self._round_store = round_store
        self._owner_id = uuid.uuid4().hex
        self._round_heartbeats: dict[str, asyncio.Task[None]] = {}
        self._note_for = note_for
        self._sender_for = sender_for
        self._embedder = embedder
        self._vectors = vectors
        self._db = db
        self._job_outcomes = SqlJobOutcomes(db) if db is not None else None
        self._pending_completions: dict[str, JobCompletion] = {}
        self._pending_stamps: dict[str, float] = {}
        self._pending_versions: dict[str, int] = {}
        self._remove_forget_listener = (
            db.add_forget_listener(self._drop_pending_chat) if db is not None else None
        )
        self._remove_job_listener = (
            db.add_job_listener(self._drop_pending_job) if db is not None else None
        )
        self._callbacks = SqlCallbacks(db) if db is not None else None
        self._memory = memory
        self._presence = presence
        self._affect = affect
        self._read_ceiling = {
            Scope.PRIVATE: cfg.read_delay_ceiling_private,
            Scope.GROUP: cfg.read_delay_ceiling_group,
        }
        self._circadian = (
            cfg.circadian_start_hour,
            cfg.circadian_end_hour,
            cfg.circadian_amount,
        )
        self._schedule = schedule
        self._decisions = decisions
        self._rng = rng or random.random
        self._drive = drive
        self._offsets = offsets
        self._offset_bounds = (
            cfg.offset_floor,
            cfg.offset_ceiling,
            cfg.offset_up,
            cfg.offset_down,
        )
        self._cost = cost
        self._transport_for = transport_for
        self._slow = slow
        self._slow_budget = RateBudget(
            cfg.slow_max_per_window, window_seconds=cfg.slow_window
        )
        self._status = status
        self._caps = {
            "reply": cfg.cap_reply,
            "proactive": cfg.cap_proactive,
            "reflection": cfg.cap_reflection,
            "multimodal": cfg.cap_multimodal,
            "embedding": cfg.cap_embedding,
            "delegate": cfg.cap_delegate,
        }
        self._dispatcher = Dispatcher(
            self._handle,
            concurrency=concurrency,
            queue_limit=queue_limit,
            debounce_seconds=debounce_seconds,
            queue_wait_seconds=queue_wait_seconds,
            on_timeout=self._on_queue_timeout,
        )

    @property
    def sent_log(self) -> SentLog:
        return self._sent_log

    @property
    def presence(self) -> SqlPresence | None:
        return self._presence

    async def _on_queue_timeout(self, events: list[InboundEvent], reason: str) -> None:
        humans = [e for e in events if not e.synthetic and not e.is_bot]
        if not humans:
            return
        event = humans[-1]
        chat = event.chat
        transport, ready = self._resolve_transport(chat, event.transport)
        if not ready or transport is None:
            return
        try:
            sender = (
                self._sender_for(transport)
                if self._sender_for is not None
                else transport
            )
            send = getattr(sender, "send", None)
            if callable(send):
                await send(chat, "忙，稍等")
            else:
                call_api = getattr(transport, "call_api", None)
                if not callable(call_api):
                    raise RuntimeError("transport has no sender")
                action = (
                    "send_group_msg"
                    if chat.scope is Scope.GROUP
                    else "send_private_msg"
                )
                key = "group_id" if chat.scope is Scope.GROUP else "user_id"
                await call_api(
                    action,
                    **{key: chat.native_id},
                    message=[{"type": "text", "data": {"text": "忙，稍等"}}],
                )
            await self._audit.write("queue_busy", chat_id=str(chat), reason=reason)
        except Exception as exc:
            with suppress(Exception):
                await self._audit.write(
                    "queue_busy_failed",
                    chat_id=str(chat),
                    reason=reason,
                    error_type=type(exc).__name__,
                )

    async def submit(self, event: InboundEvent) -> None:
        if self._db is not None and event.forget_version is None:
            # 在消息进入队列/防抖批次之前绑定遗忘版本；之后发生的 /forget
            # 只能让这份旧输入整体失效，不能把它归到新版本名下。
            event.forget_version = await forget_version(self._db, str(event.chat))
        await self._dispatcher.submit(event)

    async def _bind_batch_forget(self, batch: Batch, chat: ChatKey) -> int | None:
        """绑定/校验批次内事件的遗忘版本，并丢弃已过期的旧输入。"""
        if self._db is None:
            return None
        current = await forget_version(self._db, str(chat))
        kept: list[InboundEvent] = []
        for event in batch.events:
            if event.forget_version is None:
                event.forget_version = current
                kept.append(event)
            elif event.forget_version == current:
                kept.append(event)
        batch.events[:] = kept
        return current

    async def _assemble(
        self,
        batch: Batch,
        chat: ChatKey,
        actor_id: str,
        *,
        unlock: float,
        affect: AffectState,
        note: str | None = None,
        forget_guard_version: int | None = None,
    ) -> tuple[str, _Injected]:
        memory = self._memory
        if memory is None:
            text = (
                render_snapshot(
                    SnapshotData(failure_note=note), self._cfg.snapshot_chars
                )
                if note
                else ""
            )
            return text, _Injected()
        meta = _Injected()
        senders = list(dict.fromkeys(e.sender_id for e in batch.events if e.sender_id))
        if not senders and actor_id:
            # 合成事件不再占用用户发送者身份，但目标用户的画像/关系仍需装入上下文。
            senders = [actor_id]
        show_relations = unlock >= self._cfg.relations_unlock_threshold
        now = datetime.now(UTC)
        since = time_since(
            now,
            await memory.last_interaction(actor_id),
            min_seconds=self._cfg.time_since_min,
        )
        typing = False
        if chat.scope is Scope.PRIVATE and self._status:
            typing = await self._status.active(
                actor_id, ttl_seconds=self._cfg.typing_ttl
            )
        data = SnapshotData(
            failure_note=note,
            affective=render_affective_state(affect),
            time_since=since or None,
            typing=typing,
            cold_start=is_cold_start(unlock, self._cfg.recall_unlock_threshold),
            profiles=await memory.profiles(
                senders,
                chat,
                actor_id,
                threshold=self._cfg.recall_weights.profile_threshold,
                half_life_seconds=self._cfg.recall_weights.profile_half_life_seconds,
            ),
            axes=await memory.axes(senders) if show_relations else [],
            edges=(
                [
                    e
                    for e in await memory.edges(senders, limit=40)
                    if e["knowing"]
                    and (
                        e["sensitivity"] != "sensitive"
                        or e["source_ctx"] == str(chat)
                        or (
                            chat.scope is Scope.PRIVATE
                            and actor_id in (e["user_a"], e["user_b"])
                        )
                    )
                ][:10]
                if show_relations
                else []
            ),
            intents=await memory.pending_intents(str(chat)),
            recent_events=await memory.recent_events(
                chat,
                actor_id,
                days=self._cfg.recent_event_days,
                limit=5,
            ),
            recent_sent=await memory.recent_sent(str(chat)),
        )
        text = "\n".join(e.text or "" for e in batch.events)
        entries = [
            (
                row.importance,
                row.canonical_meaning,
                list(row.trigger_keywords or []),
                row.date,
            )
            for row in await memory.knowledge(str(chat))
        ] + self._cfg.lore
        entries.sort(key=lambda x: -x[0])
        data.triggers = match(
            entries,
            text,
            limit=self._cfg.knowledge_limit,
            window_days=self._cfg.knowledge_date_window_days,
        )

        async def is_forgotten() -> bool:
            return (
                forget_guard_version is not None
                and self._db is not None
                and await forget_version(self._db, str(chat)) != forget_guard_version
            )

        if (
            self._embedder
            and recall_unlocked(unlock, self._cfg.recall_unlock_threshold)
            and not await is_forgotten()
            and not await self._embed_over()
            and not await is_forgotten()
        ):
            try:
                query = "\n".join(e.text or "" for e in batch.events[-3:])[:400]
                if query.strip() and not await is_forgotten():
                    vector = (
                        await embed_metered(
                            self._embedder,
                            [query],
                            cost=self._cost,
                            chat_id=str(chat),
                        )
                    )[0]
                    if not await is_forgotten():
                        recalled = await memory.recall(
                            chat,
                            actor_id,
                            vector,
                            limit=self._cfg.recall_top_k,
                            pool=self._cfg.recall_pool,
                            weights=self._cfg.recall_weights,
                            current_mood=(affect.valence, affect.energy),
                            exclude={e.id for e in data.recent_events},
                        )
                        if not await is_forgotten():
                            data.recalled = recalled
                            archived = await memory.archive_recall(
                                chat,
                                actor_id,
                                vector,
                                limit=self._cfg.archive_recall_top_k,
                                pool=self._cfg.recall_pool,
                                weights=self._cfg.recall_weights,
                            )
                            if not await is_forgotten():
                                data.archived = archived
            except Exception as exc:
                await self._audit.write(
                    "recall_failed", chat_id=str(chat), error_type=type(exc).__name__
                )
        meta.recalled = [r.id for r in data.recalled]
        meta.archived = [a.id for a in data.archived]
        return render_snapshot(data, self._cfg.snapshot_chars), meta

    async def _assemble_light(
        self,
        chat: ChatKey,
        actor: str,
        *,
        unlock: float,
        affect: AffectState,
        intents: list | None = None,
        note: str | None = None,
    ) -> str:
        """Drive Tick 的 isolated/light context：不背全量历史。"""
        memory = self._memory
        now = datetime.now(UTC)
        typing = False
        if chat.scope is Scope.PRIVATE and self._status:
            typing = await self._status.active(actor, ttl_seconds=self._cfg.typing_ttl)
        data = SnapshotData(
            failure_note=note,
            affective=render_affective_state(affect),
            period=day_period(now.hour),
            light=True,
            typing=typing,
            intents=intents if intents is not None else [],
        )
        if memory:
            if intents is None:
                data.intents = (await memory.pending_intents(str(chat)))[:5]
            data.time_since = (
                time_since(
                    now,
                    await memory.last_interaction(actor),
                    min_seconds=self._cfg.time_since_min,
                )
                or None
            )
            data.recent_events = await memory.recent_events(
                chat, actor, days=1, limit=3
            )
        return render_snapshot(data, self._cfg.snapshot_chars)

    def _resolve_transport(
        self, chat: ChatKey, explicit: object = None
    ) -> tuple[object, bool]:
        """解析当前连接；未配解析器时保持旧的 None 透传（测试替身用）。"""
        if explicit is not None:
            return explicit, True
        if self._transport_for is None:
            return None, True
        transport = self._transport_for(chat)
        return transport, transport is not None

    async def drive_tick(
        self,
        chat: ChatKey,
        actor: str,
        path: TriggerPath,
        intents: list,
    ) -> None:
        """Drive Tick：冷场/时机覆盖/未决意图到点后的周期评估。"""
        now = datetime.now(UTC)
        if self._drive and intents:
            current_version = await self._drive.current_forget_version(str(chat))
            intents = [
                intent
                for intent in intents
                if intent.get("_forget_version") is None
                or intent.get("_forget_version") == current_version
            ]
        async with self._dispatcher.exclusive(str(chat)) as admitted:
            if not admitted:
                if self._drive:
                    await self._drive.defer(
                        str(chat),
                        now=now,
                        seconds=max(1.0, self._cfg.reconnect_base / 60),
                    )
                return
            if self._drive and intents:
                # 排队期间也可能发生 /forget，占用后复核一次遗忘版本。
                current_version = await self._drive.current_forget_version(str(chat))
                intents = [
                    intent
                    for intent in intents
                    if intent.get("_forget_version") is None
                    or intent.get("_forget_version") == current_version
                ]
            transport, ready = self._resolve_transport(chat)
            if not ready:
                if self._drive:
                    await self._drive.defer(str(chat), now=now, seconds=1.0)
                return
            event = InboundEvent(
                message_id=f"drive:{uuid.uuid4().hex}",
                chat=chat,
                sender_id="",
                sender_name="",
                text="",
                synthetic=True,
                transport=transport,
            )
            batch = Batch(str(chat), [event])
            trigger = (
                TriggerKind.FOLLOWUP
                if path is TriggerPath.IMMEDIATE_FOLLOWUP
                else (
                    TriggerKind.ENVIRONMENT
                    if path is TriggerPath.ENVIRONMENT_SIGNAL
                    else TriggerKind.DRIVE
                )
            )
            proceeded = await self._run(
                batch,
                chat,
                actor,
                GateKind.PERIODIC,
                path,
                round_trigger=trigger,
                skip_delay=True,
                light=not any(i.get("context_mode") for i in intents),
                intents=intents,
            )
            if not self._drive:
                return
            if proceeded:
                for intent in intents:
                    await self._drive.take_intent(intent["id"])
                # 只消费本轮开始前已经到期的覆盖；本轮新设的 expects_reply
                # 覆盖保留到下一次评估。
                await self._drive.clear_override(str(chat), before=now)
            else:
                await self._drive.defer(
                    str(chat), now=now, seconds=max(1.0, self._cfg.reconnect_base / 2)
                )

    @staticmethod
    def _synthetic(
        chat: ChatKey,
        actor: str,
        prefix: str,
        text: str,
        *,
        is_bot: bool = False,
        transport: object = None,
    ) -> InboundEvent:
        return InboundEvent(
            message_id=f"{prefix}:{uuid.uuid4().hex}",
            chat=chat,
            sender_id="",
            sender_name="",
            text=text,
            is_bot=is_bot,
            synthetic=True,
            transport=transport,
        )

    def _callback_owner_guard(self, job_id: str | None) -> _OwnerGuard | None:
        claim = claim_cfg.current_claim.get()
        lost = claim_cfg.current_claim_lost.get()
        if (
            job_id is None
            or claim is None
            or claim[0] != job_id
            or self._callbacks is None
        ):
            return None
        callbacks = self._callbacks
        token = claim[1]

        async def check() -> bool:
            if lost is not None and lost.is_set():
                return False
            return await callbacks.owned(job_id, token)

        async def check_in(session: AsyncSession) -> bool:
            if lost is not None and lost.is_set():
                return False
            return await callbacks.owned(job_id, token, session=session)

        return _OwnerGuard(check, check_in, token=token)

    def _pop_pending(
        self, job_id: str, *, expected: JobCompletion | None = None
    ) -> None:
        if (
            expected is not None
            and self._pending_completions.get(job_id) is not expected
        ):
            return
        self._pending_completions.pop(job_id, None)
        self._pending_stamps.pop(job_id, None)
        self._pending_versions.pop(job_id, None)

    def _prune_pending(self) -> None:
        if not self._pending_completions:
            self._pending_stamps.clear()
            self._pending_versions.clear()
            return
        cutoff = time.monotonic() - PENDING_COMPLETION_TTL_SECONDS
        for job_id in list(self._pending_completions):
            stamp = self._pending_stamps.get(job_id)
            if stamp is None or stamp <= cutoff:
                self._pop_pending(job_id)
        while len(self._pending_completions) > PENDING_COMPLETION_MAX:
            oldest = min(
                self._pending_completions,
                key=lambda job_id: self._pending_stamps.get(job_id, 0.0),
            )
            self._pop_pending(oldest)

    def _remember_pending(
        self, completion: JobCompletion, *, forget_version: int | None = None
    ) -> None:
        self._prune_pending()
        remembered = replace(
            completion,
            forget_version=(
                forget_version
                if forget_version is not None
                and completion.forget_version != forget_version
                else completion.forget_version
            ),
            observed_at=completion.observed_at or datetime.now(UTC),
        )
        self._pending_completions[completion.job_id] = remembered
        self._pending_stamps[completion.job_id] = time.monotonic()
        if forget_version is None:
            self._pending_versions.pop(completion.job_id, None)
        else:
            self._pending_versions[completion.job_id] = forget_version
        while len(self._pending_completions) > PENDING_COMPLETION_MAX:
            oldest = min(
                self._pending_completions,
                key=lambda job_id: self._pending_stamps.get(job_id, 0.0),
            )
            self._pop_pending(oldest)

    def _drop_pending_job(self, job_id: str) -> None:
        self._pop_pending(job_id)

    def _drop_pending_chat(self, chat_id: str) -> None:
        job_ids = [
            job_id
            for job_id, completion in self._pending_completions.items()
            if completion.chat_id == chat_id
        ]
        for job_id in job_ids:
            self._pop_pending(job_id)

    async def _load_completion(
        self, job_id: str, owner_guard: _OwnerGuard | None = None
    ) -> JobCompletion | None:
        if self._job_outcomes is None:
            return None
        self._prune_pending()
        selection = await self._job_outcomes.current_recovery(job_id)
        completion = selection.completion
        if selection.source == "started":
            # 开始标记仍排在待恢复缓存之后处理，保持既有回调缓存优先级。
            completion = None
        if (
            completion is not None
            and selection.source == "journal"
            and not selection.has_completion
            and self._callbacks is not None
        ):
            callback_state = await self._callbacks.state(job_id)
            if callback_state in _TERMINAL_CALLBACK_STATES:
                completion = None
        if completion is not None:
            self._pop_pending(job_id)
            return completion
        pending = self._pending_completions.get(job_id)
        if (
            pending is not None
            and selection.source == "started"
            and selection.completion is not None
            and pending.round_id != selection.completion.round_id
        ):
            # 旧轮次的本地缓存不能压过持久化中较新的执行开始标记。
            self._pop_pending(job_id, expected=pending)
            pending = None
        if pending is not None:
            cached_version = self._pending_versions.get(job_id, pending.forget_version)

            async def terminal_callback(session: AsyncSession) -> bool:
                if self._callbacks is None:
                    return False
                state = await self._callbacks.state_in(session, job_id)
                return state in _TERMINAL_CALLBACK_STATES

            if owner_guard is not None and not await owner_guard.check():
                return pending
            try:
                applied = await self._job_outcomes.record(
                    JobRecovery(
                        job_id=pending.job_id,
                        chat_id=pending.chat_id,
                        round_id=pending.round_id,
                        outcome=pending.outcome,
                        pending_outcome=pending.pending_outcome,
                        payload=pending.payload,
                        senders=pending.senders,
                        profiles=pending.profiles,
                        forget_version=cached_version,
                        observed_at=pending.observed_at,
                    ),
                    guard=owner_guard.check_in if owner_guard is not None else None,
                    terminal_check=(
                        terminal_callback if self._callbacks is not None else None
                    ),
                )
            except Exception as exc:
                with suppress(Exception):
                    await self._audit.write(
                        "job_recovery_failed",
                        chat_id=pending.chat_id,
                        job_id=job_id,
                        error_type=type(exc).__name__,
                    )
                return pending
            if applied is False:
                self._pop_pending(job_id, expected=pending)
                if cached_version is not None and self._db is not None:
                    if (
                        await forget_version(self._db, pending.chat_id)
                        != cached_version
                    ):
                        return None
                if self._callbacks is not None:
                    callback_state = await self._callbacks.state(job_id)
                    if callback_state in _TERMINAL_CALLBACK_STATES:
                        return None
                latest_selection = await self._job_outcomes.current_recovery(job_id)
                if latest_selection.completion is not None:
                    return latest_selection.completion
                latest = await self._job_outcomes.get(job_id)
                if latest is not None:
                    return latest
                started = await self._job_outcomes.started(job_id)
                return started if started is not None else None
            self._pop_pending(job_id, expected=pending)
            # 写回后重新按当前数据库证据裁决：期间出现的新 journal/终态
            # 必须立即接管，不能把刚写入的旧缓存直接当作最终来源返回。
            latest_selection = await self._job_outcomes.current_recovery(job_id)
            if latest_selection.completion is not None:
                return latest_selection.completion
            return pending
        if self._callbacks is not None:
            callback_state = await self._callbacks.state(job_id)
            if callback_state in _TERMINAL_CALLBACK_STATES:
                return None
        started = await self._job_outcomes.started(job_id)
        if started is not None:
            self._pop_pending(job_id)
            return started
        return None

    async def _record_memory_failure(
        self,
        recovery: JobRecovery,
        *,
        owner_guard: _OwnerGuard | None = None,
    ) -> bool:
        if self._job_outcomes is None or self._db is None:
            return False
        if owner_guard is not None and not await owner_guard.check():
            return False
        forget_version_at = recovery.forget_version
        if forget_version_at is None:
            forget_version_at = await forget_version(self._db, recovery.chat_id)
        completion = JobCompletion(
            job_id=recovery.job_id,
            chat_id=recovery.chat_id,
            outcome="memory_failed",
            round_id=recovery.round_id,
            payload=recovery.payload,
            senders=recovery.senders,
            profiles=recovery.profiles,
            pending_outcome=recovery.pending_outcome,
            forget_version=forget_version_at,
            observed_at=recovery.observed_at,
        )
        self._remember_pending(completion, forget_version=forget_version_at)
        failed = replace(
            recovery,
            outcome="memory_failed",
            forget_version=forget_version_at,
        )

        try:
            async with self._db.transaction() as s:
                applied = await self._job_outcomes.record(
                    failed,
                    session=s,
                    guard=owner_guard.check_in if owner_guard is not None else None,
                )
                if applied is False:
                    self._pop_pending(recovery.job_id)
                    return False
        except Exception as exc:
            with suppress(Exception):
                await self._audit.write(
                    "job_recovery_failed",
                    chat_id=recovery.chat_id,
                    job_id=recovery.job_id,
                    error_type=type(exc).__name__,
                )
            return False
        self._pop_pending(recovery.job_id)
        return applied is not False

    @staticmethod
    def _recovery_send_state(final: str | None, payload: dict[str, Any] | None) -> str:
        if final is None:
            return "memory_failed"
        if payload is None:
            # 无正文只能证明执行结论收敛，不能报告为记忆已恢复。
            return final
        return "memory_recovered"

    async def _recover_job_memory(self, completion, owner_guard=None) -> str | None:
        if self._db is None or self._job_outcomes is None:
            return None
        guard = owner_guard or self._callback_owner_guard(completion.job_id)
        if guard is not None and not await guard.check():
            return None
        try:
            payload = (
                payload_from_json(completion.payload)
                if completion.payload is not None
                else None
            )
            senders = [
                (str(pair[0]), str(pair[1])) for pair in (completion.senders or [])
            ]
            profiles = profiles_from_json(completion.profiles)
            if completion.pending_outcome is not None:
                final = completion.pending_outcome
            else:
                # 旧记录缺原始执行结果；已确认发送也不能证明执行器完整成功。
                final = "uncertain"

            async def require_owner(session: AsyncSession) -> None:
                if guard is not None and not await guard.check_in(session):
                    raise JobInvalidated(completion.job_id)

            async with self._db.transaction() as s:
                if completion.forget_version is not None:
                    current_version = await lock_forget_version(
                        self._db, s, completion.chat_id
                    )
                    if current_version != completion.forget_version:
                        return None
                await self._db.guard_write(s, require_owner)
                state = await self._job_outcomes.recovery_state(completion.job_id, s)
                if state.present and state.round_id != completion.round_id:
                    # 旧恢复对象读到后同作业已有新轮次恢复事实，不再写入旧上下文。
                    return None
                if state.uncertain:
                    final = "uncertain"
                if payload is not None:
                    await write_commit(
                        self._db,
                        payload,
                        completion.chat_id,
                        round_id=completion.round_id or "",
                        senders=senders,
                        promotion_days=self._cfg.profile_promotion_days,
                        session=s,
                    )
                for profile in profiles:
                    await write_profile(self._db, session=s, **profile)
                applied = await self._job_outcomes.record(
                    completion.job_id,
                    chat_id=completion.chat_id,
                    outcome=final,
                    round_id=completion.round_id,
                    session=s,
                    forget_version=completion.forget_version,
                )
                if applied is False:
                    raise JobInvalidated(completion.job_id)
                if guard is not None and not await guard.check_in(s):
                    raise JobInvalidated(completion.job_id)
            return final
        except Exception as exc:
            await self._audit.write(
                "job_memory_recovery_failed",
                chat_id=completion.chat_id,
                job_id=completion.job_id,
                error_type=type(exc).__name__,
            )
            return None

    async def _job_send_state(self, chat_id: str, job_id: str) -> str | None:
        """稳定作业 ID 对应发件记录的状态。

        新格式记录按 job_id 查询；旧格式（job_id 为空）的普通回合记录先按
        自身 round_id 识别并排除，再按序号匹配当前作业。遗留记录无法可靠
        归因时保守返回 uncertain，防止重复发送。
        """
        if self._job_outcomes is not None:
            completion = await self._job_outcomes.get(job_id)
            if completion is not None and completion.outcome == "uncertain":
                return "uncertain"
        records = await self._sent_log.by_job(job_id)
        seen = {rec.key for rec in records}
        remaining: dict = {}
        matched_marks = []
        unmatched_legacy = False
        chunk = 512

        async def legacy_pages():
            pager = getattr(self._sent_log, "legacy_mark_page", None)
            if pager is not None:
                after: str | None = None
                while True:
                    page = await pager(chat_id, after_key=after, limit=chunk)
                    if not page:
                        return
                    yield page
                    after = page[-1].key
            else:
                marks = await self._sent_log.legacy_marks_by_chat(chat_id)
                for start in range(0, len(marks), chunk):
                    yield marks[start : start + chunk]

        jobs = {job_id}
        async for page in legacy_pages():
            for mark in page:
                if mark.key in seen:
                    continue
                role = classify_legacy_mark(
                    chat_id,
                    jobs,
                    mark.round_id,
                    mark.key,
                    max_sends=self._max_sends,
                )
                if role == "direct":
                    matched_marks.append(mark)
                elif role == "candidate":
                    remaining[mark.key] = mark
            # 历史记录预处理也可能很长，与候选扫描一样定期让出事件循环。
            await asyncio.sleep(0)
        if remaining:
            wanted = set(remaining)
            matched_keys = await match_legacy_keys(
                chat_id,
                job_id,
                wanted,
                cap=LEGACY_INDEX_SEARCH_CAP,
                chunk=chunk,
            )
            for key in matched_keys:
                matched_marks.append(remaining.pop(key))
            if remaining and matched_marks:
                # 匹配到本作业证据时，仍有未确认旧行可能属于边界外同作业记录；
                # 其他作业的已确认发送不改变本作业结论。
                unmatched_legacy = any(
                    not mark.confirmed for mark in remaining.values()
                )
        if not records and not matched_marks:
            return None
        if (
            any(not mark.confirmed for mark in matched_marks)
            or any(not rec.confirmed for rec in records)
            or unmatched_legacy
        ):
            return "uncertain"
        if any(rec.job_id is not None for rec in records):
            return "missing"
        return "sent"

    async def callback_tick(
        self, chat: ChatKey, content: str, job_id: str | None = None
    ) -> CallbackResult:
        """委托完成：无门控（履约）再入一次全量上下文回合。"""
        async with self._dispatcher.exclusive(str(chat)) as admitted:
            if not admitted:
                return CallbackResult.DEFERRED
            owner_guard = self._callback_owner_guard(job_id)
            if job_id is not None:
                completion = await self._load_completion(job_id, owner_guard)
                if completion is not None:
                    if completion.outcome in RECOVERABLE_OUTCOMES:
                        if owner_guard is not None and not await owner_guard.check():
                            return CallbackResult.FAILED
                        final = await self._recover_job_memory(completion, owner_guard)
                        await self._audit.write(
                            "callback_recovered",
                            chat_id=str(chat),
                            callback_id=job_id,
                            send_state=self._recovery_send_state(
                                final, completion.payload
                            ),
                        )
                        if final in {"sent", "silent"}:
                            return CallbackResult.DELIVERED
                        return CallbackResult.FAILED
                    await self._audit.write(
                        "callback_recovered",
                        chat_id=str(chat),
                        callback_id=job_id,
                        send_state=completion.outcome,
                    )
                    if completion.outcome in {"sent", "silent"}:
                        return CallbackResult.DELIVERED
                    return CallbackResult.FAILED
                state = await self._job_send_state(str(chat), job_id)
                if state is not None:
                    await self._audit.write(
                        "callback_recovered",
                        chat_id=str(chat),
                        callback_id=job_id,
                        send_state=state,
                    )
                    if state == "sent":
                        return CallbackResult.DELIVERED
                    return CallbackResult.FAILED
            transport, ready = self._resolve_transport(chat)
            if not ready:
                return CallbackResult.DEFERRED
            actor = chat.native_id if chat.scope is Scope.PRIVATE else ""
            event = self._synthetic(chat, actor, "callback", "", transport=transport)
            batch = Batch(str(chat), [event])
            outcome = await self._run(
                batch,
                chat,
                actor,
                None,
                TriggerPath.CALLBACK,
                round_trigger=TriggerKind.CALLBACK,
                skip_delay=True,
                extra="后台任务结果：\n" + content,
                idempotency_scope=job_id,
                owner_check=owner_guard.check if owner_guard else None,
                owner_check_in=owner_guard.check_in if owner_guard else None,
                owner_token=owner_guard.token if owner_guard else None,
            )
            return (
                CallbackResult.DELIVERED if outcome.completed else CallbackResult.FAILED
            )

    async def environment_tick(
        self,
        chat: ChatKey,
        actor: str,
        text: str,
        *,
        is_bot: bool = False,
        transport: object = None,
    ) -> None:
        """平台显著信号（poke/reaction）：全上下文、过统一门。"""
        async with self._dispatcher.exclusive(str(chat)) as admitted:
            if not admitted:
                return
            resolved, ready = self._resolve_transport(chat, transport)
            if not ready:
                return
            event = self._synthetic(
                chat, actor, "env", text, is_bot=is_bot, transport=resolved
            )
            batch = Batch(str(chat), [event])
            await self._run(
                batch,
                chat,
                actor,
                GateKind.ENVIRONMENT,
                TriggerPath.ENVIRONMENT_SIGNAL,
                round_trigger=TriggerKind.ENVIRONMENT,
                skip_delay=True,
            )

    async def slow_interrupt(self, event: InboundEvent) -> bool:
        """群内非 @ 消息在能量窗口内：作为 event 触发源过两级门。"""
        if self._slow is None:
            return False
        if self._db is not None and event.forget_version is None:
            event.forget_version = await forget_version(self._db, str(event.chat))
        async with self._dispatcher.exclusive(str(event.chat)) as admitted:
            if not admitted:
                return False
            transport, ready = self._resolve_transport(event.chat, event.transport)
            if not ready:
                return False
            event.transport = transport
            if not await self._slow.enabled(str(event.chat)):
                return False
            last = await self._slow.last_at(str(event.chat))
            if last is None:
                return False
            seconds = (datetime.now(UTC) - last).total_seconds()
            if not slow_active(seconds, window_seconds=self._cfg.slow_window):
                return False
            if not self._slow_allow(str(event.chat)):
                return False
            boost = slow_boost(
                seconds,
                peak=self._cfg.slow_peak_boost,
                half_life_seconds=self._cfg.slow_half_life,
            )
            batch = Batch(str(event.chat), [event])
            outcome = await self._run(
                batch,
                event.chat,
                event.sender_id,
                GateKind.EVENT,
                TriggerPath.SLOW_INTERRUPT,
                round_trigger=TriggerKind.SLOW_INTERRUPT,
                skip_delay=False,
                energy_boost=boost,
            )
            return outcome.completed

    async def _embed_over(self) -> bool:
        return self._cost is not None and await self._cost.over(
            "embedding", self._caps.get("embedding", 0)
        )

    async def _cost_allow(self, pool: str, chat: ChatKey, path: TriggerPath) -> bool:
        if self._cost is None:
            return True
        # reply 池超预算只标记、不停（ADR-0010 protected 态）。
        if pool != "reply" and await self._cost.over(pool, self._caps.get(pool, 0)):
            await self._audit.write(
                "cost_rejected", chat_id=str(chat), pool=pool, path=path.value
            )
            return False
        await self._cost.add(pool, chat_id=str(chat))
        return True

    def _slow_allow(self, chat_id: str) -> bool:
        """同一窗口内最多插嘴 N 次，避免短时刷屏。"""
        return self._slow_budget.allow(chat_id)

    async def typing_notice(self, user_id: str) -> None:
        if self._status:
            await self._status.touch(user_id)

    async def online_notice(self, chat: ChatKey) -> None:
        """沉寂后上线：只缩短冷场计时，仍走既有门。"""
        if chat.scope is not Scope.PRIVATE or not self._drive:
            return
        await self._drive.partial(
            str(chat),
            now=datetime.now(UTC),
            base_seconds=self._cfg.reconnect_base,
            ratio=self._cfg.online_ratio,
        )

    async def telemetry_tick(self, signal: AmbientTelemetrySignal) -> None:
        """per-user 常驻遥测：目标私聊由平台+user_id 推导，作 drive 候选。"""
        chat = ChatKey(signal.platform, Scope.PRIVATE, signal.user_id)
        intents = (
            await self._drive.due_intents(str(chat), datetime.now(UTC))
            if self._drive
            else []
        )
        await self.drive_tick(
            chat, signal.user_id, TriggerPath.ENVIRONMENT_SIGNAL, intents
        )

    async def _handle(self, batch: Batch) -> None:
        chat = batch.events[0].chat
        actor = batch.events[-1].sender_id
        if self._schedule:
            await self._schedule.cancel(str(chat))
        await self._run(
            batch,
            chat,
            actor,
            GateKind.EVENT,
            TriggerPath.REACTIVE,
            round_trigger=TriggerKind.MESSAGE,
            skip_delay=False,
        )

    async def linger_tick(self, job: dict) -> None:
        """linger 作业到点：周期触发再过一次统一两级门。"""
        payload = job["payload"]
        job_id = str(job["id"])
        chat = ChatKey(
            payload["platform"], Scope(payload["scope"]), payload["native_id"]
        )
        schedule = self._schedule
        token: str | None = None
        if schedule is not None:
            # 先认领到期作业，排队/等待超时后放弃本次过时评估，避免后续扫描
            # 再把同一条已过时作业重新执行。
            token = await schedule.claim(job_id)
            if token is None:
                return
        transport, ready = self._resolve_transport(chat)
        if not ready:
            if schedule is not None and token is not None:
                await schedule.finish(job_id, state="pending", token=token)
            return
        try:
            async with self._dispatcher.exclusive(job["chat_id"]) as admitted:
                if not admitted:
                    if schedule is not None and token is not None:
                        keep_pending = False
                        if self._job_outcomes is not None:
                            try:
                                completion = await self._load_completion(job_id)
                            except Exception:
                                # 读不到恢复结论时宁可留给下次扫描，不能结束
                                # 已产生发送副作用且仍待补记忆的作业。
                                keep_pending = True
                            else:
                                keep_pending = (
                                    completion is not None
                                    and completion.outcome in RECOVERABLE_OUTCOMES
                                )
                        await schedule.finish(
                            job_id,
                            state="pending" if keep_pending else "done",
                            token=token,
                        )
                    return
                return await self._linger_admitted(
                    payload,
                    job_id,
                    chat,
                    transport,
                    schedule=schedule,
                    token=token,
                )
        except BaseException:
            if schedule is not None and token is not None:
                with suppress(Exception):
                    await schedule.finish(job_id, state="pending", token=token)
            raise

    async def _linger_admitted(
        self,
        payload: dict,
        job_id: str,
        chat: ChatKey,
        transport: object,
        *,
        schedule: SqlSchedule | None,
        token: str | None,
    ) -> None:
        job_chat_id = str(chat)
        lost = asyncio.Event()
        owner_check: Callable[[], Awaitable[bool]] | None = None
        owner_check_in: Callable[[AsyncSession], Awaitable[bool]] | None = None
        linger_guard: _OwnerGuard | None = None
        if schedule is not None and token is not None:
            current_token = token

            async def linger_owner() -> bool:
                if lost.is_set():
                    return False
                return await schedule.owned(job_id, current_token)

            async def linger_owner_in(session: AsyncSession) -> bool:
                if lost.is_set():
                    return False
                return await schedule.owned(job_id, current_token, session=session)

            owner_check = linger_owner
            owner_check_in = linger_owner_in
            linger_guard = _OwnerGuard(
                linger_owner, linger_owner_in, token=current_token
            )
        if schedule is not None and token is not None:
            completion = await self._load_completion(job_id, linger_guard)
            if completion is not None:
                if completion.outcome in RECOVERABLE_OUTCOMES:
                    if not await schedule.owned(job_id, token):
                        return
                    final = await self._recover_job_memory(completion, linger_guard)
                    await self._audit.write(
                        "linger_recovered",
                        chat_id=job_chat_id,
                        job_id=job_id,
                        send_state=self._recovery_send_state(final, completion.payload),
                    )
                    if final is None:
                        await schedule.finish(job_id, state="pending", token=token)
                    else:
                        await schedule.finish(job_id, token=token)
                    return
                await self._audit.write(
                    "linger_recovered",
                    chat_id=job_chat_id,
                    job_id=job_id,
                    send_state=completion.outcome,
                )
                await schedule.finish(job_id, token=token)
                return
            state = await self._job_send_state(job_chat_id, job_id)
            if state is not None:
                await self._audit.write(
                    "linger_recovered",
                    chat_id=job_chat_id,
                    job_id=job_id,
                    send_state=state,
                )
                if state in {"sent", "uncertain"}:
                    await schedule.finish(job_id, token=token)
                elif state == "missing":
                    await schedule.finish(job_id, state="pending", token=token)
                return
        actor = payload.get("actor") or ""
        event = self._synthetic(chat, actor, "linger", "", transport=transport)
        batch = Batch(job_chat_id, [event])
        renew_task: asyncio.Task[bool] | None = None
        run_task: asyncio.Task[RunOutcome] | None = None
        lost_task: asyncio.Task[bool] | None = None
        if schedule is not None and token is not None:
            assert owner_check is not None
            assert owner_check_in is not None
            assert linger_guard is not None
            renew_task = asyncio.create_task(
                claim_cfg.renew_until_lost(
                    lambda: schedule.renew(job_id, token),
                    lost=lost,
                )
            )
        outcome: RunOutcome | None = None
        try:
            run_task = asyncio.create_task(
                self._run(
                    batch,
                    chat,
                    actor,
                    GateKind.PERIODIC,
                    TriggerPath.SLOW_INTERRUPT,
                    round_trigger=TriggerKind.FOLLOWUP,
                    skip_delay=True,
                    idempotency_scope=job_id,
                    owner_check=owner_check,
                    owner_check_in=owner_check_in,
                    owner_token=token,
                    linger_claim=((job_id, token) if token is not None else None),
                )
            )
            if renew_task is not None:
                lost_task = asyncio.create_task(lost.wait())
                await asyncio.wait(
                    {run_task, lost_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if lost.is_set():
                    if not run_task.done():
                        run_task.cancel()
                    with suppress(BaseException):
                        await run_task
                    outcome = None
                else:
                    outcome = await run_task
            else:
                outcome = await run_task
        finally:
            if lost_task is not None:
                lost_task.cancel()
                with suppress(asyncio.CancelledError):
                    await lost_task
            if renew_task is not None:
                renew_task.cancel()
                with suppress(BaseException):
                    await renew_task
            if run_task is not None and not run_task.done():
                run_task.cancel()
                with suppress(BaseException):
                    await run_task
        if self._schedule and token is not None:
            if outcome is None or outcome.ownership_lost or outcome.memory_failed:
                await self._schedule.finish(job_id, state="pending", token=token)
            else:
                await self._schedule.finish(job_id, token=token)

    async def _gate(
        self,
        chat: ChatKey,
        actor: str,
        kind: GateKind,
        path: TriggerPath,
        *,
        unlock: float,
        affect: AffectState,
    ) -> tuple[Verdict, str | None, float | None]:
        assert self._presence is not None
        fam = 0.0
        if self._memory and actor:
            axes = await self._memory.axes([actor])
            fam = axes[0]["familiarity"] if axes else 0.0
        offset = (
            await self._offsets.get(str(chat))
            if self._offsets and kind is GateKind.PERIODIC
            else 0.0
        )
        g = GateInput(
            str(chat), kind, path, fam, affect, unlock, reflection_offset=offset
        )
        interrupt = path in (
            TriggerPath.SLOW_INTERRUPT,
            TriggerPath.ENVIRONMENT_SIGNAL,
        )
        verdict, _, remaining = await evaluate(
            g,
            presence=self._presence,
            capacity=(
                self._cfg.interrupt_budget_capacity
                if interrupt
                else self._cfg.silence_capacity
            ),
            refill=self._cfg.interrupt_budget_refill
            if interrupt
            else self._cfg.silence_refill,
            floor_scale=self._cfg.unlock_floor_scale,
            pool="interrupt" if interrupt else "default",
        )
        decision_id: str | None = None
        raw_score = level1_score(g)
        # EVENT 的级一得分是 inf 哨兵；JSONB 不接受 Infinity 字面量，落库记 null。
        score_value = round(raw_score, 4) if math.isfinite(raw_score) else None
        if self._decisions:
            decision_id = await self._decisions.write(
                str(chat),
                kind="silent" if verdict is not Verdict.PROCEED else "proceed",
                trigger_path=path.value,
                payload={
                    "trigger_kind": kind.value,
                    "trigger_path": path.value,
                    "familiarity": round(fam, 4),
                    "unlock_level": round(unlock, 4),
                    "reflection_offset": round(offset, 4),
                    "affect": {
                        "valence": round(affect.valence, 4),
                        "energy": round(affect.energy, 4),
                        "dominance": round(affect.dominance, 4),
                    },
                    "score": score_value,
                    "threshold": round(threshold(g), 4),
                    "verdict": verdict.value,
                    "budget_remaining": remaining,
                },
            )
        return verdict, decision_id, remaining

    async def _run(
        self,
        batch: Batch,
        chat: ChatKey,
        actor: str,
        kind: GateKind | None,
        path: TriggerPath,
        *,
        round_trigger: TriggerKind,
        skip_delay: bool,
        light: bool = False,
        intents: list | None = None,
        extra: str | None = None,
        energy_boost: float = 0.0,
        idempotency_scope: str | None = None,
        owner_check: Callable[[], Awaitable[bool]] | None = None,
        owner_check_in: Callable[[AsyncSession], Awaitable[bool]] | None = None,
        owner_token: str | None = None,
        linger_claim: tuple[str, str] | None = None,
    ) -> RunOutcome:
        # 心跳生命周期绑定到本轮 _run，而不是可能长期存活的外层驱动任务；
        # 即使本轮异常退出或取消也必须停止续租，过期后才可被恢复器认领。
        round_ids: list[str] = []
        token = _RUN_ROUND_IDS.set(round_ids)
        try:
            return await self._run_inner(
                batch,
                chat,
                actor,
                kind,
                path,
                round_trigger=round_trigger,
                skip_delay=skip_delay,
                light=light,
                intents=intents,
                extra=extra,
                energy_boost=energy_boost,
                idempotency_scope=idempotency_scope,
                owner_check=owner_check,
                owner_check_in=owner_check_in,
                owner_token=owner_token,
                linger_claim=linger_claim,
            )
        finally:
            _RUN_ROUND_IDS.reset(token)
            for round_id in round_ids:
                await self._stop_round_heartbeat(round_id)

    async def _run_inner(
        self,
        batch: Batch,
        chat: ChatKey,
        actor: str,
        kind: GateKind | None,
        path: TriggerPath,
        *,
        round_trigger: TriggerKind,
        skip_delay: bool,
        light: bool = False,
        intents: list | None = None,
        extra: str | None = None,
        energy_boost: float = 0.0,
        idempotency_scope: str | None = None,
        owner_check: Callable[[], Awaitable[bool]] | None = None,
        owner_check_in: Callable[[AsyncSession], Awaitable[bool]] | None = None,
        owner_token: str | None = None,
        linger_claim: tuple[str, str] | None = None,
    ) -> RunOutcome:
        if self._db is not None:
            await self._bind_batch_forget(batch, chat)
            if not batch.events:
                return RunOutcome(committed=False)
        pipeline = Pipeline()
        pipeline.enter(Phase.GATE)
        unlock = await self._presence.unlock(str(chat)) if self._presence else 1.0
        affect = (
            await self._affect.effective_fast(
                str(chat),
                start_hour=self._circadian[0],
                end_hour=self._circadian[1],
                amount=self._circadian[2],
            )
            if self._affect
            else AffectState()
        )
        if energy_boost:
            affect = replace(
                affect, energy=min(1.0, max(-1.0, affect.energy + energy_boost))
            )
        pool = _cost_pool(path, kind)
        decision_id: str | None = None
        budget_remaining: float | None = None
        if self._presence and kind is not None:
            verdict, decision_id, budget_remaining = await self._gate(
                chat, actor, kind, path, unlock=unlock, affect=affect
            )
            if verdict is not Verdict.PROCEED:
                await self._audit.write(
                    "gate_silent", chat_id=str(chat), verdict=verdict.value
                )
                return RunOutcome(committed=False)
            if not await self._cost_allow(pool, chat, path):
                return RunOutcome(committed=False)
            await self._presence.touch(str(chat))
            await self._presence.clear_unanswered(str(chat))
        elif kind is None:
            if not await self._cost_allow(pool, chat, path):
                return RunOutcome(committed=False)
            if self._decisions:
                decision_id = await self._decisions.write(
                    str(chat),
                    kind="proceed",
                    trigger_path=path.value,
                    payload={
                        "trigger_kind": None,
                        "gate": None,
                        "trigger_path": path.value,
                        "affect": {
                            "valence": round(affect.valence, 4),
                            "energy": round(affect.energy, 4),
                            "dominance": round(affect.dominance, 4),
                        },
                    },
                )
        else:
            if not await self._cost_allow(pool, chat, path):
                return RunOutcome(committed=False)
        if not skip_delay:
            pipeline.enter(Phase.DELAY)
            ceiling = (
                self._cfg.read_delay_ceiling_cold
                if is_cold_start(unlock, self._cfg.recall_unlock_threshold)
                else self._read_ceiling.get(chat.scope, self._read_ceiling[Scope.GROUP])
            )
            delay = delay_seconds(
                affect.energy,
                base_seconds=self._cfg.read_delay_base,
                ceiling_seconds=ceiling,
            )
            if delay and self._cfg.read_delay_base:
                await asyncio.sleep(delay)
                arrived = self._dispatcher.drain_pending(str(chat))
                if arrived:
                    batch.events.extend(arrived)
                    actor = arrived[-1].sender_id
        if self._db is not None:
            forget_version_start = await self._bind_batch_forget(batch, chat)
            if not batch.events:
                return RunOutcome(committed=False)
        else:
            forget_version_start = None
        if intents and forget_version_start is not None:
            # 装配前以本回合绑定的遗忘版本再核一次预读取意图。
            intents = [
                intent
                for intent in intents
                if not isinstance(intent, dict)
                or intent.get("_forget_version") is None
                or intent.get("_forget_version") == forget_version_start
            ]
        pipeline.enter(Phase.ASSEMBLE)
        rnd = Round(chat_id=batch.chat_id, trigger=round_trigger)
        base_owner_check = owner_check
        base_owner_check_in = owner_check_in
        round_guard_enabled = self._db is not None and self._round_store is not None

        def _round_row_owned(row: Any) -> bool:
            if row is None:
                return True
            if str(row["state"]) not in ("queued", "running"):
                return False
            owner = row.get("owner_id") if hasattr(row, "get") else row["owner_id"]
            if owner is not None and str(owner) != self._owner_id:
                return False
            lease = (
                row.get("lease_until") if hasattr(row, "get") else row["lease_until"]
            )
            if lease is not None:
                if isinstance(lease, datetime) and lease.tzinfo is None:
                    lease = lease.replace(tzinfo=UTC)
                if isinstance(lease, datetime) and lease <= datetime.now(UTC):
                    return False
            return True

        async def _round_owned(session: AsyncSession | None = None) -> bool:
            if not round_guard_enabled:
                return True
            assert self._db is not None
            stmt = select(
                round_t.c.state, round_t.c.owner_id, round_t.c.lease_until
            ).where(round_t.c.id == rnd.id)
            if session is not None:
                stmt = stmt.with_for_update()
                row = (await session.execute(stmt)).mappings().first()
            else:
                async with self._db.session() as s:
                    row = (await s.execute(stmt)).mappings().first()
            return _round_row_owned(dict(row) if row is not None else None)

        async def _owner_ok() -> bool:
            if not await _round_owned():
                return False
            if base_owner_check is not None:
                return await base_owner_check()
            return True

        async def _owner_ok_in(session: AsyncSession) -> bool:
            if not await _round_owned(session):
                return False
            if base_owner_check_in is not None:
                return await base_owner_check_in(session)
            if base_owner_check is not None:
                return await base_owner_check()
            return True

        owner_guard = (
            _OwnerGuard(_owner_ok, _owner_ok_in)
            if round_guard_enabled
            or base_owner_check is not None
            or base_owner_check_in is not None
            else None
        )
        tx = RoundTransaction(
            rnd,
            self._sent_log,
            self._audit,
            max_sends=self._max_sends,
            idempotency_scope=idempotency_scope,
            owner_check=_owner_ok,
            owner_check_in=_owner_ok_in,
        )
        tx.db = self._db
        tx.forget_version = forget_version_start
        retention = retention_for(round_trigger)
        tx.retention = retention
        await self._create_round_row(rnd)
        if self._db is not None:
            # 副作用属于本回合，保留决定发布前不得对其它实例可见；
            # 持久回合一开始就确定保留，未接话临时回合要等结算决定。
            await publish_round_decision(
                self._db,
                rnd.id,
                rnd.chat_id,
                DECISION_PENDING if retention != DURABLE else DECISION_KEPT,
                max_pending=getattr(
                    getattr(self._executor, "_cfg", None),
                    "callback_max_pending",
                    None,
                ),
            )
        transcript = [
            {
                "message_id": e.message_id,
                "sender_id": e.sender_id,
                "sender_name": e.sender_name,
                "text": e.text,
                "at": e.at,
                "synthetic": e.synthetic,
                "is_bot": e.is_bot,
                "reply_to": e.reply_to,
            }
            for e in batch.events
        ]
        tx.transcript = transcript
        await tx.ack()
        rnd.start(self._wall_seconds)
        note = await self._note_for(batch.chat_id) if self._note_for else None
        forgotten_after_ack = False
        if self._db is not None and forget_version_start is not None:
            forgotten_after_ack = (
                await forget_version(self._db, rnd.chat_id) != forget_version_start
            )
        if forgotten_after_ack:
            preamble = ""
            injected = _Injected(
                intents=[str(i["id"]) for i in intents or []] if light else []
            )
        elif light:
            preamble = await self._assemble_light(
                chat, actor, unlock=unlock, affect=affect, intents=intents, note=note
            )
            injected = _Injected(intents=[str(i["id"]) for i in intents or []])
        else:
            preamble, injected = await self._assemble(
                batch,
                chat,
                actor,
                unlock=unlock,
                affect=affect,
                note=note,
                forget_guard_version=forget_version_start,
            )
        if decision_id is not None and self._decisions is not None:
            await self._decisions.merge_payload(
                decision_id,
                {
                    "intents": injected.intents,
                    "recalled_ids": injected.recalled,
                    "archived_ids": injected.archived,
                },
                round_id=rnd.id,
            )
        if extra:
            preamble = preamble + "\n\n" + extra if preamble else extra
        forgotten = False
        if self._db is not None and forget_version_start is not None:
            forgotten = (
                await forget_version(self._db, rnd.chat_id) != forget_version_start
            )
        pipeline.enter(Phase.SDK)
        if idempotency_scope is not None and self._job_outcomes is not None:
            try:
                started_ok = await self._job_outcomes.mark_started(
                    JobRecovery(
                        job_id=idempotency_scope,
                        chat_id=rnd.chat_id,
                        round_id=rnd.id,
                        owner_token=owner_token,
                        forget_version=forget_version_start,
                        observed_at=datetime.now(UTC),
                    ),
                    guard=owner_guard.check_in if owner_guard is not None else None,
                )
            except Exception as exc:
                started_ok = False
                with suppress(Exception):
                    await self._audit.write(
                        "job_start_failed",
                        chat_id=rnd.chat_id,
                        job_id=idempotency_scope,
                        error_type=type(exc).__name__,
                    )
            if not started_ok:
                with suppress(Exception):
                    await tx.close(braked=False)
                await self._stop_round_heartbeat(rnd.id)
                if self._round_store:
                    with suppress(Exception):
                        await self._close_owned_round(rnd)
                return RunOutcome(
                    committed=False,
                    persist_required=True,
                    persisted=False,
                )
        executor_failed = False
        ownership_lost = False
        if not forgotten and self._db is not None and forget_version_start is not None:
            forgotten = (
                await forget_version(self._db, rnd.chat_id) != forget_version_start
            )
        if not forgotten:
            try:
                async with asyncio.timeout(self._wall_seconds):
                    await self._executor.execute(
                        rnd, batch.events, tx, note, preamble, affect.energy, unlock
                    )
            except TimeoutError:
                executor_failed = True
                await tx.degrade("wall_clock")
            except Exception as exc:
                executor_failed = True
                if isinstance(exc, JobInvalidated):
                    ownership_lost = True
                await tx.degrade(f"executor:{type(exc).__name__}: {exc}"[:300])
        executor_failed = executor_failed or tx.interrupted
        if (
            owner_guard is not None
            and not ownership_lost
            and not await owner_guard.check()
        ):
            # 租约/持有权失效后不得再归档、推进主动性或写决策副作用。
            ownership_lost = True
        if rnd.tokens or rnd.cache_read or rnd.cache_creation:
            if self._cost is not None:
                await self._cost.add(
                    pool,
                    amount=0.0,
                    tokens=rnd.tokens,
                    input_tokens=rnd.input_tokens,
                    cache_read=rnd.cache_read,
                    cache_creation=rnd.cache_creation,
                    chat_id=str(chat),
                )
            prompt_tokens = rnd.input_tokens + rnd.cache_read + rnd.cache_creation
            await self._audit.write(
                "cache_usage",
                chat_id=rnd.chat_id,
                pool=pool,
                input_tokens=rnd.input_tokens,
                cache_read=rnd.cache_read,
                cache_creation=rnd.cache_creation,
                hit_ratio=(
                    round(rnd.cache_read / prompt_tokens, 4) if prompt_tokens else 0.0
                ),
            )
        records = await self._sent_log.by_round(rnd.id)
        delivered_records = [r for r in records if r.confirmed]
        batch_ids = {e.message_id for e in batch.events}
        quoted = {
            r.quote_message_id
            for r in delivered_records
            if r.message_id and r.quote_message_id in batch_ids
        }
        if delivered_records and not quoted:
            addressed, skipped = batch_ids, set()
        else:
            addressed, skipped = quoted, batch_ids - quoted
        await self._audit.write(
            "coverage",
            chat_id=rnd.chat_id,
            addressed=sorted(addressed),
            skipped=sorted(skipped),
        )
        if self._presence and not ownership_lost:
            for r in delivered_records:
                if r.expects_reply and r.message_id:
                    await self._presence.add_unanswered(rnd.chat_id, r.message_id)
        pipeline.enter(Phase.COMMIT)
        written = False
        # 未接话的插嘴/环境信号过后即焚（ADR-0032/ADR-0014）：不落事件也不归档。
        ephemeral = not persists(retention, bool(delivered_records))
        if self._db is not None and not ephemeral:
            await publish_round_decision(
                self._db,
                rnd.id,
                rnd.chat_id,
                DECISION_KEPT,
                max_pending=getattr(
                    getattr(self._executor, "_cfg", None),
                    "callback_max_pending",
                    None,
                ),
            )
        persist_required = bool(
            rnd.committed and tx.payload and self._db and not ephemeral
        )
        pre_outcome = RunOutcome(
            committed=rnd.committed,
            persist_required=persist_required,
            persisted=True,
            delivered_sends=len(delivered_records),
            failed_sends=len(tx.failed_keys),
            uncertain_sends=len(records) - len(delivered_records),
            executor_failed=executor_failed,
            degraded=rnd.degraded,
        )
        completion_needed = (
            idempotency_scope is not None
            and self._job_outcomes is not None
            and pre_outcome.records_completion
        )
        recorded_completion = False
        pending_recovery = (
            JobRecovery(
                job_id=idempotency_scope,
                chat_id=rnd.chat_id,
                round_id=rnd.id,
                outcome="pending",
                pending_outcome=pre_outcome.kind,
                payload=payload_to_json(tx.payload),
                senders=[[e.sender_id, e.sender_name] for e in batch.events],
                profiles=profiles_to_json(tx.profiles),
                owner_token=owner_token,
                forget_version=forget_version_start,
                observed_at=datetime.now(UTC),
            )
            if completion_needed and idempotency_scope is not None and tx.payload
            else None
        )
        superseded = False
        if persist_required and tx.payload:
            staged_pending = False
            if (
                pending_recovery is not None
                and self._job_outcomes is not None
                and (owner_guard is None or await owner_guard.check())
            ):
                try:
                    staged_pending = await self._job_outcomes.stage(
                        pending_recovery,
                        guard=owner_guard.check_in if owner_guard is not None else None,
                    )
                except Exception as exc:
                    with suppress(Exception):
                        await self._audit.write(
                            "job_recovery_failed",
                            chat_id=rnd.chat_id,
                            job_id=idempotency_scope,
                            error_type=type(exc).__name__,
                        )
                    try:
                        await self._job_outcomes.journal_pending(
                            pending_recovery,
                            guard=(
                                owner_guard.check_in
                                if owner_guard is not None
                                else None
                            ),
                        )
                    except Exception as journal_exc:
                        with suppress(Exception):
                            await self._audit.write(
                                "job_recovery_failed",
                                chat_id=rnd.chat_id,
                                job_id=idempotency_scope,
                                error_type=type(journal_exc).__name__,
                            )
            try:
                async with self._db.transaction() as s:
                    await self._db.guard_write(s, tx.check_owner_in)
                    if idempotency_scope is None and self._round_store is not None:
                        round_row = (
                            (
                                await s.execute(
                                    select(round_t.c.state, round_t.c.owner_id)
                                    .where(round_t.c.id == rnd.id)
                                    .with_for_update()
                                )
                            )
                            .mappings()
                            .first()
                        )
                        if round_row is not None and (
                            round_row["state"] not in ("queued", "running")
                            or (
                                round_row["owner_id"] is not None
                                and round_row["owner_id"] != self._owner_id
                            )
                        ):
                            # 恢复器已认领并成为唯一提交者：
                            # 本执行者不再补写同一业务事实。
                            superseded = True
                    if idempotency_scope is None and forget_version_start is not None:
                        current_forget = await lock_forget_version(
                            self._db, s, rnd.chat_id
                        )
                        if current_forget != forget_version_start:
                            # 在途普通回合取输入后发生 /forget：不把旧输入的新记忆
                            # 写回已清空的会话。
                            forgotten = True
                    if not forgotten and not superseded:
                        await write_commit(
                            self._db,
                            tx.payload,
                            rnd.chat_id,
                            round_id=rnd.id,
                            senders=[
                                (e.sender_id, e.sender_name)
                                for e in batch.events
                                if e.sender_id
                            ],
                            speaker_id=actor or None,
                            promotion_days=self._cfg.profile_promotion_days,
                            session=s,
                        )
                        for profile in tx.profiles:
                            await write_profile(self._db, session=s, **profile)
                        if (
                            completion_needed
                            and idempotency_scope is not None
                            and self._job_outcomes is not None
                        ):
                            applied = await self._job_outcomes.record(
                                JobRecovery(
                                    job_id=idempotency_scope,
                                    chat_id=rnd.chat_id,
                                    round_id=rnd.id,
                                    outcome=pre_outcome.kind,
                                ),
                                session=s,
                                guard=(
                                    owner_guard.check_in
                                    if owner_guard is not None
                                    else None
                                ),
                            )
                            if applied is False:
                                raise JobInvalidated(idempotency_scope)
                            recorded_completion = True
                    await tx.check_owner_in(s)
                written = not forgotten and not superseded
            except JobInvalidated:
                ownership_lost = True
                if (
                    staged_pending
                    and idempotency_scope is not None
                    and self._job_outcomes is not None
                ):
                    with suppress(Exception):
                        await self._job_outcomes.discard_pending(
                            idempotency_scope,
                            round_id=rnd.id,
                            guard=(
                                owner_guard.check_in
                                if owner_guard is not None
                                else None
                            ),
                        )
                with suppress(Exception):
                    await tx.degrade("owner_lost")
            except Exception as exc:
                await tx.degrade(f"write:{type(exc).__name__}: {exc}"[:300])
                if pending_recovery is not None:
                    await self._record_memory_failure(
                        pending_recovery, owner_guard=owner_guard
                    )
        if written and self._presence and tx.payload is not None:
            try:
                await self._presence.bump_unlock(
                    rnd.chat_id,
                    events=len(tx.payload.events),
                    facts=len(tx.payload.facts),
                    senders=len(
                        {
                            e.sender_id
                            for e in batch.events
                            if e.sender_id and not e.synthetic
                        }
                    ),
                )
            except Exception as exc:
                with suppress(Exception):
                    await tx.degrade(f"unlock:{type(exc).__name__}: {exc}"[:300])
        pipeline.enter(Phase.EMBED)
        if (
            rnd.committed
            and written
            and tx.payload
            and self._embedder
            and self._vectors
        ):
            embed_ok = True
            if self._cost is not None:
                embed_ok = await admit_embedding(
                    self._cost,
                    cap=self._caps.get("embedding", 0),
                    chat_id=rnd.chat_id,
                    path=path.value,
                    audit=self._audit,
                )
            if embed_ok:
                try:
                    async with asyncio.timeout(self._cfg.embed_seconds):
                        n = await embed_commit(
                            tx.payload,
                            round_id=rnd.id,
                            chat_id=rnd.chat_id,
                            vectors=self._vectors,
                            embedder=self._embedder,
                            collection=self._cfg.embedding_collection,
                            model=self._cfg.embed_model,
                            batch_limit=self._cfg.embed_batch_limit,
                            cost=self._cost,
                        )
                    if n and self._db:
                        async with self._db.session() as s:
                            await s.execute(
                                event_t.update()
                                .where(
                                    event_t.c.id.in_(
                                        [e.id for e in tx.payload.events[:n]]
                                    )
                                )
                                .values(
                                    embedded=True, embed_model=self._cfg.embed_model
                                )
                            )
                except Exception as exc:
                    await tx.degrade(f"embed:{type(exc).__name__}: {exc}"[:300])
        pipeline.enter(Phase.ARCHIVE)
        if (
            self._db is not None
            and idempotency_scope is None
            and self._round_store is not None
            and not superseded
        ):
            with suppress(Exception):
                async with self._db.session() as s:
                    row = (
                        (
                            await s.execute(
                                select(round_t.c.state, round_t.c.owner_id).where(
                                    round_t.c.id == rnd.id
                                )
                            )
                        )
                        .mappings()
                        .first()
                    )
                if row is not None and (
                    row["state"] not in ("queued", "running")
                    or (
                        row["owner_id"] is not None
                        and row["owner_id"] != self._owner_id
                    )
                ):
                    superseded = True
        if self._db is not None and forget_version_start is not None and not forgotten:
            forgotten = (
                await forget_version(self._db, rnd.chat_id) != forget_version_start
            )
        archive_incomplete = False
        if (
            round_guard_enabled
            and not ownership_lost
            and not superseded
            and not await _round_owned()
        ):
            ownership_lost = True
        if (
            self._db
            and not ephemeral
            and not ownership_lost
            and not forgotten
            and not superseded
        ):
            chat = batch.events[0].chat
            can_embed = self._vectors is not None and self._embedder is not None
            embed_archive = can_embed and not await self._embed_over()
            if can_embed and not embed_archive:
                await self._audit.write(
                    "cost_rejected",
                    chat_id=rnd.chat_id,
                    pool="embedding",
                    path=path.value,
                )
            turns = [e for e in batch.events if not e.synthetic]
            entries = [
                ArchiveEntry(
                    chat_id=str(chat),
                    role="user",
                    sender_id=e.sender_id,
                    content=e.text or "[非文本]",
                    occurred_at=datetime.fromtimestamp(e.at, UTC),
                    round_id=rnd.id,
                    kind="turn",
                    seq=i,
                )
                for i, e in enumerate(turns)
            ] + [
                ArchiveEntry(
                    chat_id=str(chat),
                    role="assistant",
                    content=s.content,
                    occurred_at=s.sent_at,
                    round_id=rnd.id,
                    kind="sent",
                    seq=i,
                )
                for i, s in enumerate(tx.payload.sent if tx.payload else [])
            ]

            async def _archive_version_changed() -> bool:
                db = self._db
                assert db is not None
                return (
                    forget_version_start is not None
                    and await forget_version(db, rnd.chat_id) != forget_version_start
                )

            try:
                archived = await write_archive(
                    self._db,
                    entries,
                    vectors=self._vectors if embed_archive else None,
                    embedder=self._embedder if embed_archive else None,
                    threshold=self._cfg.archive_threshold,
                    model=self._cfg.embed_model,
                    forget_version=forget_version_start,
                    cost=self._cost,
                    guard=tx.check_owner_in if tx.has_owner else None,
                )
                if entries and archived < len(entries):
                    # 版本不符时提前返回 0；达失败阈值时只吞异常仍返回实际
                    # 新增数。核心已提交而归档不全必须登记恢复补写。
                    if await _archive_version_changed():
                        forgotten = True
                    else:
                        archive_incomplete = True
            except JobInvalidated:
                ownership_lost = True
            except Exception as exc:
                if await _archive_version_changed():
                    forgotten = True
                elif entries:
                    archive_incomplete = True
                await tx.degrade(f"archive:{type(exc).__name__}: {exc}"[:300])
        if (
            owner_guard is not None
            and not ownership_lost
            and not await owner_guard.check()
        ):
            ownership_lost = True
        drive_guard = tx.check_owner_in if tx.has_owner else None
        if self._drive and delivered_records and not ownership_lost and not forgotten:
            expects_reply = any(r.expects_reply for r in delivered_records)
            try:
                if expects_reply:
                    await self._drive.arm_override(
                        str(chat),
                        now=datetime.now(UTC),
                        seconds=self._cfg.override_seconds,
                        guard=drive_guard,
                    )
                if kind is GateKind.PERIODIC:
                    await self._drive.add_attempt(str(chat), rnd.id, guard=drive_guard)
                    if not expects_reply:
                        await self._drive.partial(
                            str(chat),
                            now=datetime.now(UTC),
                            base_seconds=self._cfg.reconnect_base,
                            ratio=self._cfg.reconnect_partial_ratio,
                            guard=drive_guard,
                        )
            except JobInvalidated:
                ownership_lost = True
        elif (
            self._drive
            and kind is GateKind.PERIODIC
            and not ownership_lost
            and not forgotten
            and rnd.committed
            and not executor_failed
            and not records
            and not (persist_required and not written)
        ):
            # 合法沉默（已提交、无发送）同样消费了这次周期评估，不能继续
            # 停留在此前已经到期的 next_due_at 上被下一轮扫描立刻重选。
            try:
                await self._drive.partial(
                    str(chat),
                    now=datetime.now(UTC),
                    base_seconds=self._cfg.reconnect_base,
                    ratio=self._cfg.reconnect_partial_ratio,
                    guard=drive_guard,
                )
            except JobInvalidated:
                ownership_lost = True
        if self._decisions and not ownership_lost and not forgotten:
            await self._decisions.write(
                str(chat),
                kind="outcome",
                trigger_path=path.value,
                round_id=rnd.id,
                payload={
                    "addressed": sorted(addressed),
                    "skipped": sorted(skipped),
                    "sends": len(delivered_records),
                    "send_failed": len(tx.failed_keys),
                    "intents": injected.intents,
                    "recalled_ids": injected.recalled,
                    "archived_ids": injected.archived,
                    "budget_remaining": budget_remaining,
                },
            )
        if not ownership_lost:
            if not (persist_required and not written):
                await self._maybe_schedule_linger(
                    chat,
                    actor,
                    affect,
                    delivered_records,
                    owner_check=_owner_ok,
                    linger_claim=linger_claim,
                )
            await self._maybe_touch_slow(chat, delivered_records)
        outcome = RunOutcome(
            committed=rnd.committed,
            persist_required=persist_required,
            persisted=written if persist_required else True,
            delivered_sends=len(delivered_records),
            failed_sends=len(tx.failed_keys),
            uncertain_sends=len(records) - len(delivered_records),
            executor_failed=executor_failed,
            degraded=rnd.degraded,
            ownership_lost=ownership_lost,
        )
        if (
            idempotency_scope is not None
            and self._job_outcomes is not None
            and outcome.records_completion
            and not recorded_completion
        ):
            await self._job_outcomes.record(
                JobRecovery(
                    job_id=idempotency_scope,
                    chat_id=rnd.chat_id,
                    round_id=rnd.id,
                    outcome=outcome.kind,
                ),
                guard=owner_guard.check_in if owner_guard is not None else None,
            )
        recover_reason: str | None = None
        if self._db is not None and not ownership_lost:
            if ephemeral:
                recover_reason = "ephemeral_cleanup"
            elif (
                rnd.committed
                and persist_required
                and not written
                and idempotency_scope is None
            ):
                recover_reason = "write_failed"
            elif archive_incomplete:
                recover_reason = "archive_incomplete"
            elif not rnd.committed and persists(retention, bool(delivered_records)):
                recover_reason = "no_commit"
        jobs = None
        job_id: str | None = None
        if self._db is not None and recover_reason is not None:
            from dxkuma_agent.storage.ingest import SqlIngestJobs

            jobs = SqlIngestJobs(self._db)
            # 清理/收尾前先持久登记恢复载体：关闭后取消也能被运行期消费者接手。
            with suppress(Exception):
                job_id = await jobs.enqueue(rnd.id, rnd.chat_id, recover_reason)
        await tx.close(braked=rnd.braked)
        await self._stop_round_heartbeat(rnd.id)
        can_close_round = bool(
            self._round_store and not superseded and not ownership_lost
        )
        round_closed = False
        if ephemeral:
            if job_id is not None or recover_reason is None:
                if can_close_round:
                    with suppress(Exception):
                        await self._close_owned_round(rnd)
                    round_closed = True
        elif recover_reason is None or job_id is not None:
            if can_close_round:
                with suppress(Exception):
                    await self._close_owned_round(rnd)
                round_closed = True
        else:
            # 恢复载体登记失败时不得关闭回合：保持可被恢复扫描认领的
            # 过期租约，否则隐私擦除/归档补写永久失去入口。
            await self._expire_round_lease(rnd)
        ephemeral_cleanup_failed = False
        ephemeral_error_type = "RuntimeError"
        if ephemeral:
            # 未接话的过后即焚输入不留在持久审计 ACK、意图或 Callback 里；
            # 任一步失败由预登记恢复作业重试，取消也留下 pending 作业。
            try:
                if self._db is not None:
                    ids = await round_side_effects_to_remove(
                        self._db, rnd.id, rnd.chat_id
                    )
                    await delete_side_effects(self._db, rnd.chat_id, ids)
                scrub = getattr(self._audit, "scrub_transcript", None)
                if callable(scrub):
                    await scrub(rnd.id, rnd.chat_id)
                elif self._db is not None:
                    async with self._db.session() as s:
                        await scrub_round_transcript(s, rnd.id, rnd.chat_id)
            except asyncio.CancelledError:
                if job_id is None and not round_closed:
                    with suppress(Exception):
                        await self._expire_round_lease(rnd)
                raise
            except Exception as exc:
                ephemeral_cleanup_failed = True
                ephemeral_error_type = type(exc).__name__
                with suppress(Exception):
                    await self._audit.write(
                        "ephemeral_cleanup_failed",
                        round_id=rnd.id,
                        chat_id=rnd.chat_id,
                        error_type=ephemeral_error_type,
                    )
                # 预登记作业保持 pending，交给下方立即重试或运行期消费者；
                # 失败计数由重试结果统一推进，避免一次失败计两次。
                if job_id is None and jobs is not None:
                    with suppress(Exception):
                        job_id = await jobs.enqueue(
                            rnd.id, rnd.chat_id, "ephemeral_cleanup"
                        )
                if job_id is None and not round_closed:
                    with suppress(Exception):
                        await self._expire_round_lease(rnd)
                elif job_id is not None and not round_closed and can_close_round:
                    with suppress(Exception):
                        await self._close_owned_round(rnd)
                    round_closed = True
            else:
                if job_id is not None and jobs is not None:
                    with suppress(Exception):
                        await jobs.mark_ingested(job_id)
                elif not round_closed and can_close_round:
                    with suppress(Exception):
                        await self._close_owned_round(rnd)
                    round_closed = True
        if (
            self._db is not None
            and jobs is not None
            and recover_reason is not None
            and (not ephemeral or ephemeral_cleanup_failed)
            and job_id is not None
        ):
            from dxkuma_agent.runner.recovery import recover_round_ingest

            try:
                await recover_round_ingest(
                    self._db,
                    self._audit,
                    rnd.id,
                    rnd.chat_id,
                    write_audit=False,
                    max_pending=getattr(
                        getattr(self._executor, "_cfg", None),
                        "callback_max_pending",
                        None,
                    ),
                )
                await jobs.mark_ingested(job_id)
            except Exception as exc:
                with suppress(Exception):
                    await jobs.mark_failed(job_id, type(exc).__name__)
        return outcome

    async def _close_owned_round(self, rnd: Any) -> None:
        if self._round_store is None:
            return
        try:
            await self._round_store.close(rnd, owner_id=self._owner_id)
        except TypeError as exc:
            if "owner_id" not in str(exc):
                raise
            # 兼容旧测试替身 store 的 close(r) 签名。
            await self._round_store.close(rnd)

    async def _expire_round_lease(self, rnd: Any) -> None:
        expire = getattr(self._round_store, "expire_lease", None)
        if callable(expire):
            await expire(rnd.id, self._owner_id)
            return
        if self._db is None:
            return
        now = datetime.now(UTC)
        async with self._db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == rnd.id)
                .where(round_t.c.owner_id == self._owner_id)
                .where(round_t.c.state.in_(["queued", "running"]))
                .values(lease_until=now - timedelta(seconds=1))
            )

    async def _maybe_touch_slow(self, chat: ChatKey, records: list) -> None:
        if not self._slow or not records or chat.scope is not Scope.GROUP:
            return
        if await self._slow.enabled(str(chat)):
            await self._slow.touch(str(chat))

    async def _maybe_schedule_linger(
        self,
        chat: ChatKey,
        actor: str,
        affect: AffectState,
        records: list,
        *,
        owner_check: Callable[[], Awaitable[bool]] | None = None,
        linger_claim: tuple[str, str] | None = None,
    ) -> None:
        if not self._schedule or not records:
            return
        if owner_check is not None and not await owner_check():
            return
        if self._rng() >= linger_probability(affect.energy):
            return
        delay = linger_delay_seconds(
            affect.energy,
            base=self._cfg.linger_base,
            span=self._cfg.linger_span,
            rng=self._rng,
        )
        await self._schedule.schedule_linger(
            str(chat),
            fire_at=datetime.now(UTC) + timedelta(seconds=delay),
            payload={
                "platform": chat.platform,
                "scope": chat.scope.value,
                "native_id": chat.native_id,
                "actor": actor,
            },
            guard=linger_claim,
        )

    async def _create_round_row(self, rnd: Round) -> None:
        if self._round_store is None:
            return
        stack = _RUN_ROUND_IDS.get()
        if stack is not None:
            stack.append(rnd.id)
        try:
            await self._round_store.create(
                rnd,
                owner_id=self._owner_id,
                lease_seconds=ROUND_LEASE_SECONDS,
            )
        except TypeError:
            # 兼容旧测试替身 store 的 create(r) 签名。
            await self._round_store.create(rnd)
            return
        heartbeat = getattr(self._round_store, "heartbeat", None)
        if not callable(heartbeat):
            return
        owner_task = asyncio.current_task()

        async def beat() -> None:
            interval = max(1.0, ROUND_LEASE_SECONDS / 3)
            while owner_task is None or not owner_task.done():
                try:
                    await asyncio.sleep(interval)
                except asyncio.CancelledError:
                    return
                if owner_task is not None and owner_task.done():
                    return
                try:
                    alive = await heartbeat(
                        rnd.id, self._owner_id, lease_seconds=ROUND_LEASE_SECONDS
                    )
                except Exception:
                    continue
                if alive is False:
                    return

        task = asyncio.create_task(beat())
        self._round_heartbeats[rnd.id] = task

    async def _stop_round_heartbeat(self, round_id: str) -> None:
        task = self._round_heartbeats.pop(round_id, None)
        if task is None:
            return
        task.cancel()
        with suppress(BaseException):
            await task

    async def close(self) -> None:
        for round_id in list(self._round_heartbeats):
            await self._stop_round_heartbeat(round_id)
        if self._remove_forget_listener is not None:
            self._remove_forget_listener()
            self._remove_forget_listener = None
        if self._remove_job_listener is not None:
            self._remove_job_listener()
            self._remove_job_listener = None
        self._pending_completions.clear()
        self._pending_stamps.clear()
        self._pending_versions.clear()
        await self._dispatcher.close()
