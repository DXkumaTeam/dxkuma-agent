"""SDK 回合执行器：MCP 工具、刹车钩子、Stop commit 闸、墙钟中断。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, cast

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
    HookCallback,
    HookContext,
    HookMatcher,
    SandboxSettings,
    create_sdk_mcp_server,
    tool,
)

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.memory.commit import CommitPayload, Sensitivity
from dxkuma_agent.memory.commit_parse import parse_payload
from dxkuma_agent.memory.embedding import embed_metered
from dxkuma_agent.memory.media import route
from dxkuma_agent.memory.recall import RecallWeights
from dxkuma_agent.memory.trigger import sanitize_query
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.memory.write import normalize_subject, resolve_subject
from dxkuma_agent.presence.typing import segment_delay_ms
from dxkuma_agent.reflection.drift import DriftCandidate, DriftGuard
from dxkuma_agent.runner.context import build_system_prompt, load_persona, render_batch
from dxkuma_agent.runner.interactions import target_ok
from dxkuma_agent.runner.sdk_opts import BASE_EXTRA_ARGS
from dxkuma_agent.runner.sdk_text import RunText, collect_text, usage_split
from dxkuma_agent.runner.self_control import RateBudget
from dxkuma_agent.runner.speech import DISPLAY_MODES, SpeechFormatter
from dxkuma_agent.runner.state import Round, TriggerKind
from dxkuma_agent.runner.transaction import (
    JobInvalidated,
    RoundForgotten,
    RoundTransaction,
)
from dxkuma_agent.runner.workspace import ensure as ensure_workspace
from dxkuma_agent.segments import file_label
from dxkuma_agent.storage.forget import ForgetVersionMismatch
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.tools.port import ToolRegistry, wrap_tool

MCP_SERVER = "agent"
# 主回合需要的原生工具（ADR-0035 的 cwd/沙盒只有带文件工具才有意义）。
MAIN_TOOLS = ["Bash", "Read", "Write", "Edit", "Glob", "Grep", "WebFetch"]
logger = logging.getLogger(__name__)


# 外部副作用工具：被 cancel 时等它跑完，避免半途中断（ADR-0019 #189）。
async def _release_reserved(tx: Any, key: str) -> None:
    """释放未发送预留；重复取消不得打断释放，失败必须记录并传播。"""

    async def wait_task(task: asyncio.Task[Any]) -> None:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.done():
                    break
                continue
            except BaseException:
                if task.done():
                    break

    release = asyncio.create_task(tx.release_unsent(key))
    await wait_task(release)
    if not release.done():
        return
    if release.cancelled():
        error: BaseException | None = asyncio.CancelledError(
            "reserved send release cancelled"
        )
    else:
        try:
            error = release.exception()
        except BaseException as exc:
            error = exc
    if error is None:
        return
    audit = getattr(tx, "audit", None)
    if audit is not None:
        try:
            record = asyncio.create_task(
                audit.write(
                    "send_release_failed",
                    round_id=getattr(getattr(tx, "round", None), "id", None),
                    key=key,
                    error_type=type(error).__name__,
                )
            )
            await wait_task(record)
            if record.done() and not record.cancelled():
                with suppress(BaseException):
                    record.exception()
        except Exception:
            pass
    logger.warning(
        "reserved send release failed: key=%s error_type=%s",
        key,
        type(error).__name__,
    )
    raise error


SIDE_EFFECT_TOOLS = frozenset(
    {
        "reply",
        "commit_memory",
        "self_recall",
        "edit",
        "react",
        "poke",
        "like_profile",
        "send_sticker",
        "send_voice",
        "inject_skills",
    }
)


def shielded(handler: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """cancel 到达后仍等内层副作用完成，再让 CancelledError 继续上抛。"""

    async def run(args: Any) -> Any:
        task = asyncio.ensure_future(handler(args))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            try:
                await task
            except Exception:
                logger.warning("side-effect tool failed after cancel", exc_info=True)
            raise

    return run


def tool_context(trigger: TriggerKind) -> str:
    if trigger in {TriggerKind.DRIVE, TriggerKind.FOLLOWUP, TriggerKind.SLOW_INTERRUPT}:
        return "drive_tick"
    if trigger is TriggerKind.CALLBACK:
        return "background"
    return "reactive"


class EconomicHook(Protocol):
    """外部计费钩子（可选，存在与否即信号）；崩溃不回滚，同已发消息。"""

    async def charge(self, chat_id: str, *, reason: str, amount: int) -> None: ...


class ReplySender(Protocol):
    async def send(
        self, chat: ChatKey, text: str, *, reply_to: str | None = None
    ) -> str: ...

    async def typing(self, chat: ChatKey) -> None: ...

    async def send_sticker(self, chat: ChatKey, ref: str) -> str: ...

    async def send_voice(
        self, chat: ChatKey, audio: bytes, *, ext: str = "mp3"
    ) -> str: ...

    async def react(self, message_id: str, emoji_id: str) -> None: ...

    async def poke(self, chat: ChatKey, user_id: str) -> None: ...

    async def delete(self, message_id: str) -> None: ...

    async def edit(self, message_id: str, text: str) -> None: ...

    async def like(self, user_id: str) -> None: ...

    async def send_file(self, chat: ChatKey, text: str, *, filename: str) -> None: ...


def media_placeholder(m: Any) -> str:
    if m.kind == "file":
        return f"{file_label(m.name)} {m.url or '（无地址）'}"
    return f"[{m.kind}] {m.url or '（无地址）'}"


_warned_missing_side_effects = False


def protected(tools: list[Any]) -> None:
    """给副作用工具套 cancel 保护；名单没匹配上的工具名只告警一次。"""
    global _warned_missing_side_effects

    missing = SIDE_EFFECT_TOOLS - {t.name for t in tools}
    if missing and not _warned_missing_side_effects:
        _warned_missing_side_effects = True
        logger.warning("SIDE_EFFECT_TOOLS 无对应工具：%s", sorted(missing))
    for t in tools:
        if t.name in SIDE_EFFECT_TOOLS:
            t.handler = shielded(t.handler)


@dataclass(slots=True)
class ExecutorConfig:
    cc_bin: str
    model: str | None
    wall_seconds: float
    max_turns: int
    persona_path: Path | None = None
    sandbox: dict[str, Any] | None = None
    recall_weights: RecallWeights | None = None
    search_pool: int = 20
    search_chars: int = 200
    recall_unlock_threshold: float = 0.25
    recall_window_seconds: float = 120.0
    callback_max_pending: int = 3  # 每 chat 待发总数上限；委托完成优先于提醒；0 不限
    self_recall_per_minute: int = 10
    edit_per_minute: int = 10
    edit_max_per_message: int = 3
    tts_cap: int = 0
    embedding_cap: int = 0
    multimodal_cap: int = 0
    media_kinds: set[str] | None = None
    fallback_model: str | None = None
    fallback_media_kinds: set[str] | None = None
    fallback_chain: list[tuple[str, set[str]]] | None = None
    skill_list_limit: int = 10
    skill_full_text_max_chars: int = 1200
    skill_collection: str = "skill"
    tool_timeout_seconds: float = 30.0
    workspace_root: str | None = None
    delegate_preemptible: bool = True
    tags: Any = None
    speech: SpeechFormatter | None = None
    speech_display: str = "raw"


class SdkRoundExecutor:
    def __init__(
        self,
        sender_for: Any,
        *,
        config: ExecutorConfig,
        memory: SqlMemory | None = None,
        embedder: Any = None,
        vectors: VectorStore | None = None,
        db: Any = None,
        chat_settings: Any = None,
        delegator: Any = None,
        stickers: Any = None,
        tts: Any = None,
        audit: Any = None,
        side: Any = None,
        judge: Any = None,
        cost: Any = None,
        decisions: Any = None,
        skills: Any = None,
        callbacks: Any = None,
        drive: Any = None,
        tool_registry: ToolRegistry | None = None,
        mcp_servers: dict[str, Any] | None = None,
        economic_hook: EconomicHook | None = None,
        human_pending: Callable[[str], bool] | None = None,
    ) -> None:
        self._cfg = config
        self._sender_for = sender_for
        self._persona = load_persona(config.persona_path)
        self._sandbox: SandboxSettings | None = cast(
            "SandboxSettings | None", config.sandbox
        )
        self._memory = memory
        self._embedder = embedder
        self._vectors = vectors
        self._weights = config.recall_weights or RecallWeights()
        self._db = db
        self._chat_settings = chat_settings
        self._delegator = delegator
        self._stickers = stickers
        self._tts = tts
        self._media_kinds = config.media_kinds or set()
        self._speech = config.speech or SpeechFormatter()
        if config.speech_display not in DISPLAY_MODES:
            raise ValueError(
                f"DXKUMA_SPEECH_DISPLAY 须是 {'/'.join(sorted(DISPLAY_MODES))}："
                f"{config.speech_display}"
            )
        self._audit = audit
        kinds = config.fallback_media_kinds or set()
        self._fallbacks = config.fallback_chain or (
            [(config.fallback_model, kinds)] if config.fallback_model else []
        )
        self._side = side
        self._cost = cost
        self._decisions = decisions
        self._recall_budget = RateBudget(config.self_recall_per_minute)
        self._edit_budget = RateBudget(config.edit_per_minute)
        self._skills = skills
        self._callbacks = callbacks
        self._drive = drive
        self._tool_registry = tool_registry
        self._mcp_servers = mcp_servers or {}
        self._economic_hook = economic_hook
        self._human_pending = human_pending
        self._drift = DriftGuard(
            judge or side,
            self._persona,
            decisions=decisions,
            audit=audit,
            cost=cost,
        )

    async def _audit_anaphora(
        self,
        tx: RoundTransaction,
        round: Round,
        payload: CommitPayload,
        events: list[InboundEvent],
    ) -> None:
        """记录靠代词推断落库的主体与自评置信度，并做结构性独立校验。

        校验只证明该 id 在本批发送人/提及或近期事件参与者里出现过，不拦写入
        （ADR-0016 #187）；判定与 write 的落库口径一致。
        """
        inferred: list[tuple[str, float | None]] = []
        for f in payload.facts:
            resolved = normalize_subject(f.resolved_subject)
            if resolved and normalize_subject(f.user_id) is None:
                inferred.append((f"fact:{resolved}", f.subject_confidence))
        for e in payload.events:
            participants = {normalize_subject(p) for p in e.participants}
            confs = e.subject_confidences
            for index, raw in enumerate(e.resolved_subjects):
                resolved = normalize_subject(raw)
                if resolved and resolved not in participants:
                    conf = confs[index] if index < len(confs) else None
                    inferred.append((f"event:{resolved}", conf))
        for r in payload.relations:
            sides = (
                (r.user_a_id, r.resolved_subject_a, r.resolved_subject_a_confidence),
                (r.user_b_id, r.resolved_subject_b, r.resolved_subject_b_confidence),
            )
            landed = [
                normalize_subject(structural) or normalize_subject(resolved)
                for structural, resolved, _conf in sides
            ]
            if not landed[0] or not landed[1] or landed[0] == landed[1]:
                continue
            for (structural, _resolved, conf), norm in zip(sides, landed, strict=True):
                if normalize_subject(structural) is None and norm:
                    inferred.append((f"relation:{norm}", conf))
        if not inferred:
            return
        known: set[str] = set()
        for event in events:
            known.add(normalize_subject(event.sender_id) or "")
            for seg in event.segments:
                if seg.get("type") == "mention":
                    raw_id = str((seg.get("data") or {}).get("id") or "")
                    known.add(normalize_subject(raw_id) or "")
        if self._memory is not None:
            actor = events[-1].sender_id if events else ""
            try:
                rows = await self._memory.recent_events(
                    ChatKey.parse(round.chat_id), actor, days=1, limit=5
                )
            except Exception:
                rows = []
            for row in rows:
                known.update(
                    filter(None, (normalize_subject(p) for p in row.participants))
                )
        known.discard("")
        refs = [ref for ref, _conf in inferred]
        await tx.audit.write(
            "anaphora_inferred",
            round_id=round.id,
            chat_id=round.chat_id,
            count=len(inferred),
            unverified=sum(
                1 for ref, _conf in inferred if ref.rsplit(":", 1)[-1] not in known
            ),
            min_confidence=min(
                (conf for _ref, conf in inferred if conf is not None), default=None
            ),
            samples=refs[:5],
            confidences=[conf for _ref, conf in inferred[:5]],
        )

    def _display_text(self, text: str) -> str:
        if self._cfg.speech_display == "strip":
            return self._speech.render_display(text)
        return text

    async def _screen_knowledge(
        self,
        chat_id: str,
        events: list[InboundEvent],
        payload: CommitPayload,
    ) -> None:
        """Knowledge 候选先过漂移守护，否决项从 payload 移除（ADR-0021）。"""
        known = (
            [str(r["canonical_meaning"]) for r in await self._memory.knowledge(chat_id)]
            if self._memory is not None
            else []
        )
        allowed = await self._drift.screen(
            chat_id,
            [
                DriftCandidate("knowledge", ",".join(k.trigger_keywords), k.content)
                for k in payload.knowledge
            ],
            known=known,
            provenance=render_batch(events)[:2000],
        )
        payload.knowledge = [
            k for k, ok in zip(payload.knowledge, allowed, strict=True) if ok
        ]

    def allow_recall(self, chat_id: str) -> bool:
        return self._recall_budget.allow(chat_id)

    def _transport(self, transport: Any) -> Any:
        return transport

    async def execute(
        self,
        round: Round,
        events: list[InboundEvent],
        tx: RoundTransaction,
        note: str | None = None,
        preamble: str = "",
        energy: float = 0.0,
        unlock: float = 1.0,
    ) -> None:
        sender: ReplySender = self._sender_for(
            self._transport(
                next((e.transport for e in events if e.transport is not None), None)
            )
        )
        actor_id = (
            events[-1].sender_id
            if events and events[-1].sender_id
            else (
                events[-1].chat.native_id
                if events and events[-1].chat.scope is Scope.PRIVATE
                else ""
            )
        )
        sent_ids: dict[str, str] = {}
        dirty = False
        stop_blocks = 0

        def ok(text: str) -> dict[str, Any]:
            return {"content": [{"type": "text", "text": text}]}

        def fail(text: str) -> dict[str, Any]:
            return {
                "content": [{"type": "text", "text": text}],
                "is_error": True,
            }

        async def owned(handle: str):
            rec = await tx.sent_log.by_key(handle)
            if rec is None or rec.chat_id != round.chat_id:
                return None
            return rec

        def outside_window(sent_at: datetime) -> bool:
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=UTC)
            age = (datetime.now(UTC) - sent_at).total_seconds()
            return age > self._cfg.recall_window_seconds

        async def decision(kind: str, payload: dict[str, Any]) -> None:
            if self._decisions is not None:
                await self._decisions.write(
                    round.chat_id,
                    kind=kind,
                    round_id=round.id,
                    payload=payload,
                )

        hints = self._cfg.tags.hints() if self._cfg.tags is not None else ""
        reply_desc = (
            "发一条 QQ 消息；可不发。返回 handle 供 self_recall/edit。"
            "引用某条消息时填 quote_message_id。"
        )
        if hints:
            reply_desc += f"可用内联标签：{hints}。"

        @tool(
            "reply",
            reply_desc,
            {
                "type": "object",
                "properties": {
                    "text": {"type": "string"},
                    "quote_message_id": {"type": "string"},
                    "expects_reply": {"type": "boolean"},
                },
                "required": ["text"],
            },
        )
        async def reply(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            text = str(args.get("text", "")).strip()
            if not text:
                return fail("text 为空")
            text = self._display_text(text)
            quote = args.get("quote_message_id")
            quote_id = str(quote).strip() if quote else None
            if quote_id and not await target_ok(
                events, tx.sent_log, round.chat_id, quote_id
            ):
                # ADR-0012：不属于就丢，降级为不带引用的普通发送。
                quote_id = None
            try:
                key = await tx.send(
                    text,
                    expects_reply=bool(args.get("expects_reply", False)),
                    quote_message_id=quote_id,
                )
            except RoundForgotten:
                return fail("会话已遗忘，本轮不再发送")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                await tx.release_unsent(key)
                return fail("会话已遗忘，本轮不再发送")
            except JobInvalidated:
                await tx.release_unsent(key)
                raise
            typing = getattr(sender, "typing", None)
            delay_ms = segment_delay_ms(len(text), energy=energy)
            if delay_ms:
                if typing is not None and delay_ms >= 500:
                    try:
                        await typing(events[0].chat)
                    except Exception:
                        pass
                await asyncio.sleep(delay_ms / 1000)
            try:
                await tx.ensure_active()
            except RoundForgotten:
                await tx.release_unsent(key)
                return fail("会话已遗忘，本轮不再发送")
            except JobInvalidated:
                await tx.release_unsent(key)
                raise
            try:
                message_id = await sender.send(
                    events[0].chat,
                    text,
                    reply_to=quote_id,
                )
            except Exception as exc:
                await tx.send_failed(key, reason=f"{type(exc).__name__}: {exc}"[:300])
                return fail(f"发送失败：{type(exc).__name__}: {exc}")
            await tx.sent(key, message_id)
            sent_ids[message_id] = text
            dirty = True
            return ok(f"已发送，handle={key}，message_id={message_id}")

        react_send = getattr(sender, "react", None)
        delete_send = getattr(sender, "delete", None)
        edit_send = getattr(sender, "edit", None)

        @tool(
            "self_recall",
            "撤回自己刚发出的一条消息。handle 用 reply/edit 返回的 handle。",
            {
                "type": "object",
                "properties": {"handle": {"type": "string"}},
                "required": ["handle"],
            },
        )
        async def self_recall(args: dict[str, Any]) -> dict[str, Any]:
            handle = str(args.get("handle", "")).strip()
            if not handle:
                return fail("handle 为空")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，不再撤回")
            rec = await owned(handle)
            if rec is None:
                return fail("handle 不属于本会话")
            if rec.message_id is None:
                if rec.delivered:
                    return fail("这条消息没有可撤回的消息 ID")
                await tx.release_unsent(handle)
                await tx.audit.write(
                    "self_recall",
                    round_id=round.id,
                    chat_id=round.chat_id,
                    handle=handle,
                    mode="drop",
                )
                await decision(
                    "self_recall", {"handle": handle, "mode": "drop", "ok": True}
                )
                return ok("尚未发出，已丢弃")
            if rec.recalled:
                return fail("这条已经撤回过了")
            if outside_window(rec.sent_at):
                return fail("超出撤回窗口")
            if delete_send is None:
                return fail("当前平台不支持撤回")
            if not self._recall_budget.allow(round.chat_id):
                return fail("撤回太频繁，先不发")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，不再撤回")
            try:
                await delete_send(rec.message_id)
            except Exception as exc:
                return fail(f"撤回失败：{type(exc).__name__}: {exc}")
            await tx.sent_log.mark_recalled(handle)
            await tx.audit.write(
                "self_recall",
                round_id=round.id,
                chat_id=round.chat_id,
                handle=handle,
                message_id=rec.message_id,
            )
            await decision(
                "self_recall",
                {"handle": handle, "message_id": rec.message_id, "ok": True},
            )
            return ok("已撤回")

        @tool(
            "edit",
            "修改自己刚发出的一条消息。平台不支持编辑时自动撤回并重发，"
            "返回新的 handle。handle 用 reply/edit 返回的 handle。",
            {
                "type": "object",
                "properties": {
                    "handle": {"type": "string"},
                    "text": {"type": "string"},
                },
                "required": ["handle", "text"],
            },
        )
        async def edit(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            handle = str(args.get("handle", "")).strip()
            text = str(args.get("text", "")).strip()
            if not handle or not text:
                return fail("handle / text 为空")
            text = self._display_text(text)
            rec = await owned(handle)
            if rec is None or rec.message_id is None:
                return fail("handle 不属于本会话或尚未发出")
            if rec.recalled:
                return fail("这条已经撤回了，改用 reply 重发")
            if (
                self._cfg.edit_max_per_message > 0
                and rec.edit_count >= self._cfg.edit_max_per_message
            ):
                return fail("这条改的次数到上限了")
            if outside_window(rec.sent_at):
                return fail("超出编辑窗口")
            if edit_send is not None:
                if not self._edit_budget.allow(round.chat_id):
                    return fail("编辑太频繁")
                try:
                    await tx.ensure_active()
                except RoundForgotten:
                    return fail("会话已遗忘，本轮不再编辑")
                try:
                    await edit_send(rec.message_id, text)
                except Exception as exc:
                    return fail(f"编辑失败：{type(exc).__name__}: {exc}")
                await tx.sent_log.bump_edit(handle)
                await tx.sent_log.update_content(handle, text)
                if rec.message_id in sent_ids:
                    sent_ids[rec.message_id] = text
                dirty = True
                await tx.audit.write(
                    "edit",
                    round_id=round.id,
                    chat_id=round.chat_id,
                    handle=handle,
                    message_id=rec.message_id,
                    mode="native",
                )
                await decision(
                    "edit",
                    {"handle": handle, "message_id": rec.message_id, "mode": "native"},
                )
                return ok("已原地编辑")
            if delete_send is None:
                return fail("当前平台不支持撤回重发")
            if round.sends >= tx.max_sends:
                return fail("本轮发送预算已满，改不了")
            if not self._recall_budget.allow(round.chat_id):
                return fail("撤回太频繁，先不改")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，本轮不再编辑")
            try:
                await delete_send(rec.message_id)
            except Exception as exc:
                return fail(f"撤回旧消息失败：{type(exc).__name__}: {exc}")
            await tx.sent_log.mark_recalled(handle)
            try:
                key = await tx.send(
                    text,
                    expects_reply=rec.expects_reply,
                    quote_message_id=rec.quote_message_id,
                )
            except RoundForgotten:
                return fail("旧消息已撤回，新消息未发：会话已遗忘")
            except JobInvalidated:
                raise
            except Exception as exc:
                return fail(f"旧消息已撤回，新消息未发：{type(exc).__name__}")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                await tx.release_unsent(key)
                return fail("旧消息已撤回，新消息未发：会话已遗忘")
            except JobInvalidated:
                await tx.release_unsent(key)
                raise
            try:
                message_id = await sender.send(
                    events[0].chat, text, reply_to=rec.quote_message_id
                )
            except JobInvalidated:
                raise
            except Exception as exc:
                await tx.send_failed(key, reason=f"{type(exc).__name__}: {exc}"[:300])
                return fail(f"旧消息已撤回，重发失败：{type(exc).__name__}")
            await tx.sent(key, message_id)
            await tx.sent_log.bump_edit(handle)
            sent_ids[message_id] = text
            dirty = True
            await tx.audit.write(
                "edit",
                round_id=round.id,
                chat_id=round.chat_id,
                handle=handle,
                message_id=rec.message_id,
                new_handle=key,
                new_message_id=message_id,
                mode="resend",
            )
            await decision(
                "edit",
                {
                    "handle": handle,
                    "message_id": rec.message_id,
                    "new_message_id": message_id,
                    "mode": "resend",
                },
            )
            return ok(f"已撤回重发，handle={key}，message_id={message_id}")

        like_send = getattr(sender, "like", None)

        @tool(
            "like_profile",
            "给某人的 QQ 主页点赞一次。user_id 省略时赞当前发言人。",
            {"type": "object", "properties": {"user_id": {"type": "string"}}},
        )
        async def like_profile(args: dict[str, Any]) -> dict[str, Any]:
            if like_send is None:
                return fail("当前平台不支持主页点赞")
            user_id = str(args.get("user_id", "")).strip() or actor_id
            if not user_id:
                return fail("没有可点赞的 user_id")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未点赞")
            try:
                await like_send(user_id)
            except Exception as exc:
                return fail(f"点赞失败：{type(exc).__name__}: {exc}")
            await tx.audit.write(
                "profile_liked",
                round_id=round.id,
                chat_id=round.chat_id,
                user_id=user_id,
            )
            return ok("已点赞")

        @tool(
            "inject_skills",
            "检索习得技能。不传 name 时按 query 列候选；传 name 展开全文。",
            {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "query": {"type": "string"},
                },
            },
        )
        async def inject_skills(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            if self._skills is None:
                return fail("技能库未接")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未检索技能")
            name = str(args.get("name", "")).strip()
            if name:
                content = await self._skills.get(name)
                if content is None:
                    return fail(f"没有技能：{name}")
                if len(content) <= self._cfg.skill_full_text_max_chars:
                    return ok(content)
                file_send = getattr(sender, "send_file", None)
                if file_send is not None:
                    try:
                        key = await tx.send(f"[技能] {name}")
                    except RoundForgotten:
                        return fail("会话已遗忘，技能文件未发")
                    filename = "".join(
                        c if c.isalnum() or c in "-_." else "_" for c in name
                    )[:60]
                    try:
                        await tx.ensure_active()
                        await file_send(
                            events[0].chat, content, filename=f"{filename}.md"
                        )
                    except RoundForgotten:
                        await tx.release_unsent(key)
                        return fail("会话已遗忘，技能文件未发")
                    except JobInvalidated:
                        await tx.release_unsent(key)
                        raise
                    except Exception as exc:
                        await tx.send_failed(
                            key, reason=f"{type(exc).__name__}: {exc}"[:300]
                        )
                        return fail(f"技能全文发送失败：{type(exc).__name__}")
                    await tx.sent(key, None)
                    dirty = True
                    return ok(f"全文 {len(content)} 字已作为文件发送")
                return ok(
                    content[: self._cfg.skill_full_text_max_chars]
                    + f"\n…（已截断，原文 {len(content)} 字）"
                )
            query = str(args.get("query", "")).strip()
            try:
                rows, vector_used = await self._skill_candidates(
                    query, str(round.chat_id), before_cost=tx.ensure_active
                )
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未检索技能")
            if not rows:
                return ok("没有匹配的技能")
            lines = [
                f"- {n}：{c.strip()[:120]}"
                for n, c in rows[: max(1, self._cfg.skill_list_limit)]
            ]
            head = "技能候选（用 name 展开全文）"
            if query and not vector_used:
                head += "（离线字面匹配）"
            return ok(head + "：\n" + "\n".join(lines))

        @tool(
            "register_callback",
            "登记一次定时再入：delay_seconds 秒后把 content 送回本会话。",
            {
                "type": "object",
                "properties": {
                    "delay_seconds": {"type": "integer"},
                    "content": {"type": "string"},
                },
                "required": ["delay_seconds", "content"],
            },
        )
        async def register_callback(args: dict[str, Any]) -> dict[str, Any]:
            if self._callbacks is None:
                return fail("回调未接")
            content = str(args.get("content", "")).strip()
            if not content:
                return fail("content 为空")
            try:
                delay = max(0, int(args.get("delay_seconds", 0)))
            except TypeError, ValueError:
                return fail("delay_seconds 应为整数")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，提醒未登记")
            guard = tx.check_owner_in if tx.has_owner else None
            try:
                async with self._callbacks.transaction() as s:
                    callback_id = await self._callbacks.add_capped(
                        round.chat_id,
                        content=content,
                        max_pending=self._cfg.callback_max_pending,
                        source="reminder",
                        fire_at=datetime.now(UTC) + timedelta(seconds=delay),
                        session=s,
                        guard=guard,
                        forget_version=tx.forget_version,
                        origin_round_id=round.id,
                    )
            except ForgetVersionMismatch:
                return fail("会话已遗忘，提醒未登记")
            if callback_id is None:
                return fail("待发送的 Callback 已达上限")
            await tx.audit.write(
                "callback_registered",
                round_id=round.id,
                chat_id=round.chat_id,
                callback_id=callback_id,
            )
            return ok(f"已登记，callback_id={callback_id}")

        @tool(
            "cancel_callback",
            "取消一条尚未送达的 callback。",
            {
                "type": "object",
                "properties": {"callback_id": {"type": "string"}},
                "required": ["callback_id"],
            },
        )
        async def cancel_callback(args: dict[str, Any]) -> dict[str, Any]:
            if self._callbacks is None:
                return fail("回调未接")
            callback_id = str(args.get("callback_id", "")).strip()
            if not callback_id:
                return fail("callback_id 为空")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未取消提醒")
            try:
                cancelled = await self._callbacks.cancel(
                    callback_id,
                    chat_id=round.chat_id,
                    guard=tx.check_owner_in if tx.has_owner else None,
                    forget_version=tx.forget_version,
                )
            except ForgetVersionMismatch:
                return fail("会话已遗忘，未取消提醒")
            if not cancelled:
                return fail("没有待送达的这条 callback")
            await tx.audit.write(
                "callback_cancelled",
                round_id=round.id,
                chat_id=round.chat_id,
                callback_id=callback_id,
            )
            return ok("已取消")

        @tool(
            "note_pending_intent",
            "记一条未结事项，之后主动回合可消费。delay_seconds 省略时下轮即可能触发。",
            {
                "type": "object",
                "properties": {
                    "content": {"type": "string"},
                    "delay_seconds": {"type": "integer"},
                    "context_mode": {"type": "boolean"},
                },
                "required": ["content"],
            },
        )
        async def note_pending_intent(args: dict[str, Any]) -> dict[str, Any]:
            if self._drive is None:
                return fail("意图队列未接")
            content = str(args.get("content", "")).strip()
            if not content:
                return fail("content 为空")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，意图未记录")
            delay = args.get("delay_seconds")
            fire_at = (
                datetime.now(UTC) + timedelta(seconds=max(0, int(delay)))
                if delay is not None
                else None
            )
            try:
                intent_id = await self._drive.note_intent(
                    round.chat_id,
                    content,
                    fire_at=fire_at,
                    context_mode=bool(args.get("context_mode", True)),
                    guard=tx.check_owner_in if tx.has_owner else None,
                    forget_version=tx.forget_version,
                    origin_round_id=round.id,
                )
            except ForgetVersionMismatch:
                return fail("会话已遗忘，意图未记录")
            await tx.audit.write(
                "intent_noted",
                round_id=round.id,
                chat_id=round.chat_id,
                intent_id=intent_id,
            )
            return ok(f"已记下，intent_id={intent_id}")

        @tool(
            "react",
            "给上下文里某条消息点一个表情回应。emoji_id 用数字 QQ 表情 id"
            "（如 66 是赞），也可直接传 unicode 表情。",
            {
                "type": "object",
                "properties": {
                    "message_id": {"type": "string"},
                    "emoji_id": {"type": "string"},
                },
                "required": ["message_id", "emoji_id"],
            },
        )
        async def react(args: dict[str, Any]) -> dict[str, Any]:
            message_id = str(args.get("message_id", "")).strip()
            emoji_id = str(args.get("emoji_id", "")).strip()
            if not message_id or not emoji_id:
                return fail("message_id / emoji_id 为空")
            if not await target_ok(events, tx.sent_log, round.chat_id, message_id):
                return fail("message_id 不属于本会话上下文")
            if react_send is None:
                return fail("当前平台不支持表情回应")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未表态")
            try:
                await react_send(message_id, emoji_id)
            except Exception as exc:
                return fail(f"表态失败：{type(exc).__name__}: {exc}")
            await tx.audit.write(
                "reaction_sent",
                round_id=round.id,
                chat_id=round.chat_id,
                message_id=message_id,
                emoji_id=emoji_id,
            )
            return ok("已表态")

        poke_send = getattr(sender, "poke", None)

        @tool(
            "poke",
            "戳一戳某人（私聊戳对方，群里戳指定人）。user_id 省略时戳当前发言人。",
            {
                "type": "object",
                "properties": {"user_id": {"type": "string"}},
            },
        )
        async def poke(args: dict[str, Any]) -> dict[str, Any]:
            user_id = str(args.get("user_id", "")).strip() or actor_id
            if not user_id:
                return fail("没有可戳的 user_id")
            if poke_send is None:
                return fail("当前平台不支持戳一戳")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未戳一戳")
            try:
                await poke_send(events[-1].chat, user_id)
            except Exception as exc:
                return fail(f"戳一戳失败：{type(exc).__name__}: {exc}")
            await tx.audit.write(
                "poke_sent",
                round_id=round.id,
                chat_id=round.chat_id,
                user_id=user_id,
            )
            return ok(f"已戳 {user_id}")

        @tool(
            "commit_memory",
            "回合结束前必须调用。sent 必须覆盖本回合全部 message_id。"
            "knowledge 只记用户说过或明确提供的内容，不要从你先前的回复里反向抽取。"
            "events 若是对快照里已有事件的再次提及，填其 event_id。",
            {
                "type": "object",
                "properties": {
                    "events": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "participants": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "消息里明确点名者的 user_id",
                                },
                                "resolved_subjects": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "user_id": {"type": "string"},
                                            "confidence": {
                                                "type": ["number", "null"],
                                                "minimum": 0,
                                                "maximum": 1,
                                                "description": (
                                                    "对这条指代判断的自评分 0-1，"
                                                    "越不确定越低"
                                                ),
                                            },
                                        },
                                        "required": ["user_id"],
                                    },
                                    "description": (
                                        "代词可确定的 user_id 列表，按出现顺序；无则空"
                                    ),
                                },
                                "event_id": {
                                    "type": ["string", "null"],
                                    "description": (
                                        "再次提及快照已有事件时填它的 id"
                                        "（见事件行 id=）"
                                    ),
                                },
                                "description": {"type": "string"},
                                "occurred_at": {
                                    "type": "string",
                                    "description": "ISO 8601 或相对时间（昨天/上周三）",
                                },
                                "quotes": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                },
                                "importance": {
                                    "type": "integer",
                                    "minimum": 1,
                                    "maximum": 10,
                                },
                                "sensitivity": {
                                    "type": "string",
                                    "enum": ["normal", "sensitive"],
                                    "description": "不确定是否敏感时填 sensitive",
                                },
                                "category": {
                                    "type": "string",
                                    "description": "敏感类目（填了即敏感）",
                                },
                                "mood": {
                                    "type": "array",
                                    "items": {"type": "number"},
                                    "minItems": 2,
                                    "maxItems": 2,
                                },
                            },
                            "required": ["description"],
                        },
                    },
                    "facts": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "user_id": {"type": ["string", "null"]},
                                "resolved_subject": {
                                    "type": ["string", "null"],
                                    "description": "user_id 只为 null 时才用",
                                },
                                "resolved_subject_confidence": {
                                    "type": "number",
                                    "minimum": 0,
                                    "maximum": 1,
                                    "description": "指代自评 0-1，越不确定越低",
                                },
                                "speaker_id": {
                                    "type": ["string", "null"],
                                    "description": (
                                        "说出这条事实的 user_id；谈第三方隐私"
                                        "必须填说话人，否则信任加分记错人"
                                    ),
                                },
                                "key": {"type": "string"},
                                "value": {"type": "string"},
                                "confidence": {"type": "number"},
                                "importance": {
                                    "type": "integer",
                                    "minimum": 1,
                                    "maximum": 10,
                                },
                                "sensitivity": {
                                    "type": "string",
                                    "enum": ["normal", "sensitive"],
                                },
                                "category": {
                                    "type": "string",
                                    "description": "敏感类目（填了即敏感）",
                                },
                            },
                            "required": ["key", "value"],
                        },
                    },
                    "relations": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "label": {
                                    "type": "string",
                                    "description": "关系的简短标签，如 同事/邻居",
                                },
                                "user_a_id": {"type": ["string", "null"]},
                                "resolved_subject_a": {"type": ["string", "null"]},
                                "resolved_subject_a_confidence": {
                                    "type": "number",
                                    "minimum": 0,
                                    "maximum": 1,
                                },
                                "user_b_id": {"type": ["string", "null"]},
                                "resolved_subject_b": {"type": ["string", "null"]},
                                "resolved_subject_b_confidence": {
                                    "type": "number",
                                    "minimum": 0,
                                    "maximum": 1,
                                },
                                "familiarity": {"type": "number"},
                                "trust": {"type": "number"},
                                "affinity": {"type": "number"},
                                "tension": {"type": "number"},
                                "knowing": {"type": "boolean"},
                                "sensitivity": {
                                    "type": "string",
                                    "enum": ["normal", "sensitive"],
                                },
                                "category": {
                                    "type": "string",
                                    "description": "敏感类目（填了即敏感）",
                                },
                                "evidence": {"type": "string"},
                            },
                        },
                    },
                    "knowledge": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "trigger_keywords": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                },
                                "content": {"type": "string"},
                                "importance": {
                                    "type": "integer",
                                    "minimum": 1,
                                    "maximum": 10,
                                },
                                "sensitivity": {
                                    "type": "string",
                                    "enum": ["normal", "sensitive"],
                                },
                                "category": {
                                    "type": "string",
                                    "description": "敏感类目（填了即敏感）",
                                },
                                "date": {
                                    "type": ["string", "null"],
                                    "description": (
                                        "可选的 ISO 日期 YYYY-MM-DD，"
                                        "日期临近时无需关键词也会被注入；"
                                        "如生日/纪念日/约定日子"
                                    ),
                                },
                            },
                            "required": ["trigger_keywords", "content"],
                        },
                    },
                    "aliases": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "alias": {"type": "string"},
                                "user_id": {"type": "string"},
                            },
                            "required": ["alias", "user_id"],
                        },
                    },
                    "sent": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "message_id": {"type": "string"},
                                "content": {"type": "string"},
                                "expects_reply": {"type": "boolean"},
                            },
                            "required": ["message_id"],
                        },
                    },
                    "actions": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "tool_name": {"type": "string"},
                                "args_digest": {"type": "string"},
                                "result_digest": {"type": "string"},
                            },
                            "required": ["tool_name"],
                        },
                    },
                    "interaction_polarity": {
                        "type": "number",
                        "minimum": -1,
                        "maximum": 1,
                        "description": "本批整体对情绪的极性，寻常为 0",
                    },
                    "speaker_polarity": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "user_id": {"type": "string"},
                                "value": {"type": "number"},
                            },
                            "required": ["user_id", "value"],
                        },
                    },
                    "speaker_conflict": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "user_id": {"type": "string"},
                                "value": {"type": "number"},
                            },
                            "required": ["user_id", "value"],
                        },
                    },
                    "intents": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "content": {"type": "string"},
                                "fire_at": {"type": ["string", "null"]},
                                "context_mode": {"type": "boolean"},
                            },
                            "required": ["content"],
                        },
                    },
                    "resolved_subject": {
                        "type": ["string", "null"],
                        "description": "可选的整批兜底；逐条字段优先",
                    },
                    "resolved_subject_confidence": {
                        "type": "number",
                        "minimum": 0,
                        "maximum": 1,
                        "description": "兜底指代的自评分 0-1",
                    },
                },
            },
        )
        async def commit_memory(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            try:
                payload = parse_payload(args, chat_id=round.chat_id, sent_ids=sent_ids)
            except ValueError as exc:
                return fail(str(exc))
            may_be_empty = bool(payload.knowledge)
            try:
                await tx.ensure_active()
                if may_be_empty:
                    await self._screen_knowledge(round.chat_id, events, payload)
                await tx.commit(payload, allow_empty=may_be_empty)
            except RoundForgotten:
                return fail("会话已遗忘，commit 未生效")
            except ValueError as exc:
                return fail(str(exc))
            await self._audit_anaphora(tx, round, payload, events)
            dirty = False
            return ok("commit 成功")

        @tool(
            "search_memory",
            f"按语义搜索过去事件。query 是一句简短意图，≤{self._cfg.search_chars} 字。",
            {
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"],
            },
        )
        async def search_memory(args: dict[str, Any]) -> dict[str, Any]:
            if self._memory is None or self._embedder is None:
                return fail("记忆检索暂时不可用")
            query = sanitize_query(str(args.get("query", "")), self._cfg.search_chars)
            if not query:
                return fail("query 不能为空")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，未检索记忆")
            if await self._over("embedding", self._cfg.embedding_cap):
                try:
                    await tx.ensure_active()
                except RoundForgotten:
                    return fail("会话已遗忘，未检索记忆")
                rows = await self._memory.search_text(
                    events[-1].chat,
                    actor_id,
                    query,
                    pool=self._cfg.search_pool,
                )
                try:
                    await tx.ensure_active()
                except RoundForgotten:
                    return fail("会话已遗忘，未检索记忆")
                hits = [
                    {
                        "content": r["description"],
                        "time": r["occurred_at"].isoformat(),
                        "importance": 0,
                    }
                    for r in rows
                ]
            else:
                try:
                    await tx.ensure_active()
                except RoundForgotten:
                    return fail("会话已遗忘，未检索记忆")
                try:
                    vector = (
                        await embed_metered(
                            self._embedder,
                            [query],
                            cost=self._cost,
                            chat_id=str(events[-1].chat),
                        )
                    )[0]
                    try:
                        await tx.ensure_active()
                    except RoundForgotten:
                        return fail("会话已遗忘，未检索记忆")
                    recalled = await self._memory.recall(
                        events[-1].chat,
                        actor_id,
                        vector,
                        limit=self._cfg.search_pool,
                        pool=self._cfg.search_pool,
                        weights=self._weights,
                    )
                    try:
                        await tx.ensure_active()
                    except RoundForgotten:
                        return fail("会话已遗忘，未检索记忆")
                except Exception:
                    return fail("记忆检索暂时不可用")
                hits = [
                    {
                        "content": h.description,
                        "time": h.occurred_at.isoformat(),
                        "importance": h.importance,
                    }
                    for h in recalled
                ]
            return ok(json.dumps({"hits": hits}, ensure_ascii=False))

        @tool(
            "update_profile",
            "用户明确纠正/陈述画像时调用；记下后在回合提交时成为权威事实。",
            {
                "type": "object",
                "properties": {
                    "key": {"type": "string"},
                    "value": {"type": "string"},
                    "user_id": {"type": "string"},
                    "sensitive": {"type": "boolean"},
                    "category": {"type": "string"},
                },
                "required": ["key", "value"],
            },
        )
        async def update_profile(args: dict[str, Any]) -> dict[str, Any]:
            if self._db is None:
                return fail("画像暂时不可用")
            user_id = str(args.get("user_id") or actor_id)
            try:
                resolve_subject(user_id)
            except ValueError as exc:
                return fail(str(exc))
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，画像未记下")
            tx.queue_profile(
                user_id=user_id,
                key=str(args.get("key", "")),
                value=str(args.get("value", "")),
                chat_id=str(events[-1].chat),
                round_id=round.id,
                sensitivity=(
                    Sensitivity.SENSITIVE
                    if args.get("sensitive")
                    else Sensitivity.NORMAL
                ),
                category=args.get("category"),
            )
            return ok("已记下画像，随本回合提交")

        @tool(
            "lookup_relation",
            "查某人的关系标签；不确定是否认识时用。",
            {
                "type": "object",
                "properties": {"user_id": {"type": "string"}},
                "required": ["user_id"],
            },
        )
        async def lookup_relation(args: dict[str, Any]) -> dict[str, Any]:
            if self._memory is None:
                return fail("关系暂时不可用")
            user_id = str(args.get("user_id", ""))
            if not user_id:
                return fail("user_id 为空")
            if user_id == actor_id:
                return fail("不能查聊天对象自己")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，关系未查")
            edges = await self._memory.edges_for(user_id)
            chat = events[-1].chat
            actor = actor_id
            visible = [
                {"label": e["label"] or "认识", "knowing": e["knowing"]}
                for e in edges
                if e["sensitivity"] != "sensitive"
                or e["source_ctx"] == str(chat)
                or (chat.scope is Scope.PRIVATE and actor in (e["user_a"], e["user_b"]))
            ]
            return ok(json.dumps({"edges": visible}, ensure_ascii=False))

        @tool(
            "delegate_task",
            "把需要长时间钻研的深挖任务丢到后台；先用 reply 应一声再结束本轮。",
            {
                "type": "object",
                "properties": {"prompt": {"type": "string"}},
                "required": ["prompt"],
            },
        )
        async def delegate_task(args: dict[str, Any]) -> dict[str, Any]:
            if self._delegator is None:
                return fail("委托暂时不可用")
            prompt = str(args.get("prompt", "")).strip()
            if not prompt:
                return fail("prompt 为空")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，委托未启动")
            chat_id = str(events[-1].chat)
            if self._delegator.busy(chat_id):
                return fail("之前那个还在弄，先等它跑完")
            autonomous = round.trigger is not TriggerKind.MESSAGE
            if (
                autonomous
                and self._human_pending is not None
                and self._human_pending(chat_id)
            ):
                return fail("真人正说话，先让这轮，稍后再委托")
            preemptible = autonomous and self._cfg.delegate_preemptible
            start_kwargs: dict[str, Any] = {
                "preemptible": preemptible,
                "forget_version": tx.forget_version,
            }
            if tx.has_owner:
                start_kwargs["owner_guard"] = tx.check_owner_in
            try:
                try:
                    task_id = await self._delegator.start(
                        chat_id, prompt, origin_round_id=round.id, **start_kwargs
                    )
                except TypeError as exc:
                    if "origin_round_id" not in str(exc):
                        raise
                    task_id = await self._delegator.start(
                        chat_id, prompt, **start_kwargs
                    )
            except ForgetVersionMismatch:
                return fail("会话已遗忘，委托未启动")
            if task_id is None:
                return fail("之前那个还在弄，先等它跑完")
            if task_id == "over_budget":
                return fail("委托池今日到上限了")
            return ok(f"已在后台开始（{task_id[:8]}），可以先用 reply 应一声")

        @tool(
            "cancel_delegate_task",
            "用户明确说算了/不用查了时取消后台深挖。",
            {"type": "object", "properties": {}},
        )
        async def cancel_delegate_task(args: dict[str, Any]) -> dict[str, Any]:
            if self._delegator is None:
                return fail("委托暂时不可用")
            from dxkuma_agent.runner.delegator import CancelStatus

            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，委托未取消")
            try:
                status = await self._delegator.cancel(
                    str(events[-1].chat),
                    guard=tx.check_owner_in if tx.has_owner else None,
                    forget_version=tx.forget_version,
                )
            except ForgetVersionMismatch:
                return fail("会话已遗忘，委托未取消")
            if status is CancelStatus.CANCELLED:
                return ok("已取消")
            if status is CancelStatus.COMPLETED:
                return ok("已经完成了")
            if status is CancelStatus.REQUESTED:
                return ok("已请求取消，等待后台停止")
            if status is CancelStatus.TIMEOUT:
                return ok("取消请求已发出，但后台还没确认停止")
            return ok("没有正在跑的后台任务")

        @tool(
            "search_stickers",
            "按含义检索本会话学到的贴纸，返回 ref 供 send_sticker 使用。"
            "query 可为空表示列出最近的。",
            {
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"],
            },
        )
        async def search_stickers(args: dict[str, Any]) -> dict[str, Any]:
            if self._stickers is None:
                return fail("贴纸库暂时不可用")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，贴纸未检索")
            chat_id = str(events[-1].chat)
            if not await self._stickers.enabled(chat_id):
                return fail("本会话没开贴纸学习")
            query = str(args.get("query", "")).strip()
            rows = (
                await self._stickers.search(chat_id, query)
                if query
                else await self._stickers.all(chat_id)
            )
            return ok(
                json.dumps(
                    {
                        "stickers": [
                            {"ref": r["sticker_ref"], "meaning": r["meaning"]}
                            for r in rows
                        ]
                    },
                    ensure_ascii=False,
                )
            )

        @tool(
            "send_sticker",
            "发一张 search_stickers 返回的贴纸，ref 原样传入。",
            {
                "type": "object",
                "properties": {"ref": {"type": "string"}},
                "required": ["ref"],
            },
        )
        async def send_sticker(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            ref = str(args.get("ref", "")).strip()
            if not ref:
                return fail("ref 为空")
            sticker_send = getattr(sender, "send_sticker", None)
            if sticker_send is None:
                return fail("当前平台不支持贴纸")
            try:
                key = await tx.send(f"[贴纸] {ref}")
            except RoundForgotten:
                return fail("会话已遗忘，贴纸未发")
            try:
                await tx.ensure_active()
                message_id = await sticker_send(events[0].chat, ref)
            except RoundForgotten:
                await tx.release_unsent(key)
                return fail("会话已遗忘，贴纸未发")
            except JobInvalidated:
                await tx.release_unsent(key)
                raise
            except Exception as exc:
                await tx.send_failed(key, reason=f"{type(exc).__name__}: {exc}"[:300])
                return fail(f"发送失败：{type(exc).__name__}: {exc}")
            await tx.sent(key, message_id)
            sent_ids[message_id] = f"[贴纸] {ref}"
            dirty = True
            return ok(f"已发送贴纸，message_id={message_id}")

        voice_send = getattr(sender, "send_voice", None)

        @tool(
            "send_voice",
            "把一小段文本合成语音发送；适合短句，长文仍用 reply。"
            + (
                "可用音色："
                + "、".join(f"{i}={label}" for i, label in self._tts.voices())
                if self._tts is not None
                else ""
            ),
            {
                "type": "object",
                "properties": {
                    "text": {"type": "string"},
                    "voice_id": {
                        "type": "string",
                        "description": "可用音色 id，留空用默认",
                    },
                },
                "required": ["text"],
            },
        )
        async def send_voice(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal dirty
            if self._tts is None:
                return fail("TTS 未配置")
            assert voice_send is not None
            text = str(args.get("text", "")).strip()
            if not text:
                return fail("text 为空")
            voice_id = str(args.get("voice_id") or "").strip() or None
            try:
                await tx.ensure_active()
            except RoundForgotten:
                return fail("会话已遗忘，语音未发")
            if (
                self._cost is not None
                and self._cfg.tts_cap > 0
                and await self._cost.over("tts", self._cfg.tts_cap)
            ):
                if self._audit is not None:
                    await self._audit.write(
                        "cost_rejected",
                        chat_id=str(events[0].chat),
                        pool="tts",
                    )
                return fail("语音预算已到上限")
            label = f"[语音] {text[:80]}"
            # 先预留发送证据并核对版本，合成、计费、经济扣费与审计都不得
            # 发生在已经失效的旧回合里。
            try:
                key = await tx.send(label)
            except RoundForgotten:
                return fail("会话已遗忘，语音未发")
            spoken = self._speech.render(text)
            try:
                audio, chars = await self._tts.synthesize(spoken, voice_id)
            except asyncio.CancelledError:
                await _release_reserved(tx, key)
                raise
            except Exception as exc:
                await _release_reserved(tx, key)
                return fail(f"合成失败：{type(exc).__name__}: {exc}")
            try:
                await tx.ensure_active()
            except RoundForgotten:
                await _release_reserved(tx, key)
                return fail("会话已遗忘，语音未发")
            except asyncio.CancelledError:
                await _release_reserved(tx, key)
                raise
            except JobInvalidated:
                await _release_reserved(tx, key)
                raise
            if self._cost is not None:
                try:
                    await self._cost.add(
                        "tts", amount=0.0, tokens=chars, chat_id=str(events[0].chat)
                    )
                except asyncio.CancelledError:
                    await _release_reserved(tx, key)
                    raise
                except Exception as exc:
                    await _release_reserved(tx, key)
                    return fail(f"计费失败：{type(exc).__name__}: {exc}")
                try:
                    await tx.ensure_active()
                except RoundForgotten:
                    await _release_reserved(tx, key)
                    return fail("会话已遗忘，语音未发")
                except asyncio.CancelledError:
                    await _release_reserved(tx, key)
                    raise
                except JobInvalidated:
                    await _release_reserved(tx, key)
                    raise
            try:
                await tx.ensure_active()
            except RoundForgotten:
                await _release_reserved(tx, key)
                return fail("会话已遗忘，语音未发")
            except asyncio.CancelledError:
                await _release_reserved(tx, key)
                raise
            except JobInvalidated:
                await _release_reserved(tx, key)
                raise
            try:
                message_id = await voice_send(events[0].chat, audio, ext=self._tts.ext)
            except RoundForgotten:
                await _release_reserved(tx, key)
                return fail("会话已遗忘，语音未发")
            except JobInvalidated:
                raise
            except Exception as exc:
                await tx.send_failed(key, reason=f"{type(exc).__name__}: {exc}"[:300])
                return fail(f"发送失败：{type(exc).__name__}: {exc}")
            await tx.sent(key, message_id)
            if self._economic_hook is not None:
                # 经济扣费只在语音实际发出后发生，避免已遗忘或发送失败仍扣费。
                try:
                    await self._economic_hook.charge(
                        str(events[0].chat), reason="tts", amount=chars
                    )
                except Exception as exc:
                    logger.warning("economic hook 失败：%s", exc)
            if self._audit is not None:
                try:
                    await self._audit.write(
                        "tts_sent",
                        chat_id=str(events[0].chat),
                        chars=chars,
                        voice_id=voice_id or "",
                    )
                except Exception as exc:
                    logger.warning("tts 审计写入失败：%s", type(exc).__name__)
            sent_ids[message_id] = label
            dirty = True
            return ok(f"已发送语音，message_id={message_id}")

        tools = [reply, commit_memory]
        allowed = [
            f"mcp__{MCP_SERVER}__reply",
            f"mcp__{MCP_SERVER}__commit_memory",
            *MAIN_TOOLS,
        ]
        if react_send is not None:
            tools.append(react)
            allowed.append(f"mcp__{MCP_SERVER}__react")
        if poke_send is not None:
            tools.append(poke)
            allowed.append(f"mcp__{MCP_SERVER}__poke")
        if delete_send is not None:
            tools.append(self_recall)
            allowed.append(f"mcp__{MCP_SERVER}__self_recall")
        if delete_send is not None or edit_send is not None:
            tools.append(edit)
            allowed.append(f"mcp__{MCP_SERVER}__edit")
        if like_send is not None:
            tools.append(like_profile)
            allowed.append(f"mcp__{MCP_SERVER}__like_profile")
        if self._skills is not None:
            tools.append(inject_skills)
            allowed.append(f"mcp__{MCP_SERVER}__inject_skills")
        if self._callbacks is not None:
            tools.append(register_callback)
            tools.append(cancel_callback)
            allowed.append(f"mcp__{MCP_SERVER}__register_callback")
            allowed.append(f"mcp__{MCP_SERVER}__cancel_callback")
        if self._drive is not None:
            tools.append(note_pending_intent)
            allowed.append(f"mcp__{MCP_SERVER}__note_pending_intent")
        if self._memory is not None:
            # ADR-0008：恒可见，不随渐进解锁门控。
            tools.append(lookup_relation)
            allowed.append(f"mcp__{MCP_SERVER}__lookup_relation")
        if self._db is not None:
            tools.append(update_profile)
            allowed.append(f"mcp__{MCP_SERVER}__update_profile")
        if self._stickers is not None and await self._stickers.enabled(
            str(events[-1].chat)
        ):
            tools.append(search_stickers)
            allowed.append(f"mcp__{MCP_SERVER}__search_stickers")
            tools.append(send_sticker)
            allowed.append(f"mcp__{MCP_SERVER}__send_sticker")
        if self._tts is not None and voice_send is not None:
            tools.append(send_voice)
            allowed.append(f"mcp__{MCP_SERVER}__send_voice")
        if self._delegator is not None:
            tools.append(delegate_task)
            tools.append(cancel_delegate_task)
            allowed.append(f"mcp__{MCP_SERVER}__delegate_task")
            allowed.append(f"mcp__{MCP_SERVER}__cancel_delegate_task")
        if (
            self._memory is not None
            and self._embedder is not None
            and unlock >= self._cfg.recall_unlock_threshold
        ):
            tools.append(search_memory)
            allowed.append(f"mcp__{MCP_SERVER}__search_memory")

        protected(tools)

        if self._tool_registry is not None:
            disabled = (
                await self._chat_settings.disabled_tools(str(events[-1].chat))
                if self._chat_settings is not None
                else set()
            )
            builtin = {cast("Any", fn).name for fn in tools}
            for defn in self._tool_registry.for_context(tool_context(round.trigger)):
                if defn.name in disabled:
                    continue
                if defn.name in builtin:
                    logger.warning("外部工具名与内置冲突，跳过：%s", defn.name)
                    continue
                tools.append(
                    wrap_tool(defn, timeout_seconds=self._cfg.tool_timeout_seconds)
                )
                allowed.append(f"mcp__{MCP_SERVER}__{defn.name}")
        allowed.extend(f"mcp__{name}__*" for name in self._mcp_servers)

        counter = round.counter
        brake_layer2 = {"denied": 0}

        async def pre_tool(data: Any, tool_use_id: str | None, ctx: HookContext) -> Any:
            name = str(data.get("tool_name", ""))
            level = counter.on_assistant_turn([name])
            if not counter.allows(name):
                round.braked = True
                brake_layer2["denied"] += 1
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": "只剩回复类工具，请收尾",
                    }
                }
            if level == 1:
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "additionalContext": (
                            "已进行多轮。复杂工作请委托，尽快 reply 或 commit 收尾。"
                        ),
                    }
                }
            return {}

        async def stop(data: Any, tool_use_id: str | None, ctx: HookContext) -> Any:
            nonlocal stop_blocks
            if dirty and stop_blocks < 2:
                stop_blocks += 1
                return {
                    "decision": "block",
                    "reason": "发送后还没 commit，请先调用 commit_memory",
                }
            if dirty:
                await tx.degrade("no_commit")
            return {}

        pre_hook: HookCallback = pre_tool
        stop_hook: HookCallback = stop
        media = [m for e in events for m in e.media]
        native, describe, placeholder = route(media, self._media_kinds, self._fallbacks)
        if describe and await self._over("multimodal", self._cfg.multimodal_cap):
            placeholder.extend(item for item, _ in describe)
            describe = []
        model = self._cfg.model
        if self._chat_settings is not None:
            model = await self._chat_settings.model(str(events[-1].chat)) or model

        def blocks(prompt_text: str) -> list[dict[str, Any]]:
            items: list[dict[str, Any]] = [{"type": "text", "text": prompt_text}]
            for m in native:
                if m.kind != "image":
                    continue
                if m.url:
                    source: dict[str, Any] = {"type": "url", "url": m.url}
                elif m.data_base64:
                    source = {
                        "type": "base64",
                        "media_type": m.mime_type,
                        "data": m.data_base64,
                    }
                else:
                    continue
                items.append({"type": "image", "source": source})
            return items

        server = create_sdk_mcp_server(MCP_SERVER, tools=tools)
        servers = {MCP_SERVER: server, **self._mcp_servers}
        cwd = (
            ensure_workspace(self._cfg.workspace_root, events[-1].chat)
            if self._cfg.workspace_root
            else None
        )
        options = ClaudeAgentOptions(
            cli_path=self._cfg.cc_bin,
            setting_sources=[],
            system_prompt=build_system_prompt(self._persona),
            tools=MAIN_TOOLS,
            allowed_tools=allowed,
            mcp_servers=cast("dict[str, Any]", servers),
            permission_mode="auto",
            model=model,
            max_turns=self._cfg.max_turns,
            extra_args=BASE_EXTRA_ARGS,
            hooks={
                "PreToolUse": [HookMatcher(hooks=[pre_hook])],
                "Stop": [HookMatcher(hooks=[stop_hook])],
            },
            sandbox=self._sandbox,
            cwd=cwd,
        )

        timed_out = False
        async with ClaudeSDKClient(options=options) as client:
            batch = render_batch(events)
            prompt = f"{preamble}\n\n{batch}" if preamble else batch
            extra: list[str] = []
            describe_tokens = 0
            for item, describe_model in describe:
                described = ""
                try:
                    async with asyncio.timeout(30):
                        described = await self._describe([item], describe_model)
                except Exception:
                    described = ""
                if described:
                    describe_tokens += getattr(described, "tokens", 0)
                    extra.append(f"[媒体描述] {described}")
                else:
                    placeholder.append(item)
            if describe_tokens and self._cost is not None:
                await self._cost.add(
                    "multimodal",
                    tokens=describe_tokens,
                    chat_id=str(events[-1].chat),
                )
            for m in placeholder:
                extra.append(media_placeholder(m))
            for m in native:
                if m.kind != "image":
                    extra.append(f"[{m.kind}] {m.url or '（无地址）'}")
            if extra:
                prompt = prompt + "\n\n" + "\n".join(extra)
            if native:

                async def stream_input() -> AsyncIterator[dict[str, Any]]:
                    yield {
                        "type": "user",
                        "message": {"role": "user", "content": blocks(prompt)},
                    }

                await client.query(stream_input())
            else:
                await client.query(prompt)
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._cfg.wall_seconds
            stream = client.receive_response()
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    await client.interrupt()
                    timed_out = True
                    await self._drain(stream)
                    break
                try:
                    message = await asyncio.wait_for(anext(stream), remaining)
                except TimeoutError:
                    await client.interrupt()
                    timed_out = True
                    await self._drain(stream)
                    break
                except StopAsyncIteration:
                    break
                used = usage_split(message)
                round.tokens += used.total
                round.input_tokens += used.input
                round.cache_read += used.cache_read
                round.cache_creation += used.cache_creation
        if timed_out:
            await tx.degrade("wall_clock")
        if dirty:
            await tx.degrade("no_commit")

    def reload_persona(self) -> None:
        self._persona = load_persona(self._cfg.persona_path)

    async def _over(self, pool: str, cap: int) -> bool:
        return cap > 0 and self._cost is not None and await self._cost.over(pool, cap)

    async def _skill_candidates(
        self,
        query: str,
        chat_id: str = "",
        *,
        before_cost: Callable[[], Any] | None = None,
    ) -> tuple[list[tuple[str, str]], bool]:
        """返回 (候选, 是否向量检索)。失败或无 query 退回字面。"""
        if not query:
            return (
                (await self._skills.search("", limit=self._cfg.skill_list_limit))
                if self._skills is not None
                else [],
                False,
            )
        if (
            self._embedder is not None
            and self._vectors is not None
            and self._skills is not None
            and not await self._over("embedding", self._cfg.embedding_cap)
        ):
            try:
                if before_cost is not None:
                    await before_cost()
                vector = (
                    await embed_metered(
                        self._embedder,
                        [query],
                        cost=self._cost,
                        chat_id=chat_id,
                    )
                )[0]
                if before_cost is not None:
                    await before_cost()
                hits = await self._vectors.search(
                    self._cfg.skill_collection, vector, limit=self._cfg.skill_list_limit
                )
                rows = []
                for hit in hits:
                    got = await self._skills.get_by_id(hit.id)
                    if got is not None:
                        rows.append(got)
                if rows:
                    if before_cost is not None:
                        await before_cost()
                    return rows, True
            except RoundForgotten:
                raise
            except Exception:
                pass
        if before_cost is not None:
            await before_cost()
        rows = await self._skills.search(query, limit=self._cfg.skill_list_limit)
        return rows, False

    async def _describe(self, media: list, model: str) -> str:
        """兜底模型旁路：只描述媒体，不驱动对话。"""
        if self._side is not None and media:
            item = media[0]
            if item.url or item.data_base64:
                return await self._side.describe(
                    model,
                    url=item.url,
                    data_base64=item.data_base64,
                    mime_type=item.mime_type,
                )
        items: list[dict[str, Any]] = [
            {"type": "text", "text": "客观描述下面这些媒体内容，一两句中文，不要寒暄。"}
        ]
        for m in media:
            if m.url:
                source = {"type": "url", "url": m.url}
            elif m.data_base64:
                source = {
                    "type": "base64",
                    "media_type": m.mime_type,
                    "data": m.data_base64,
                }
            else:
                continue
            items.append({"type": "image", "source": source})
        options = ClaudeAgentOptions(
            cli_path=self._cfg.cc_bin,
            setting_sources=[],
            system_prompt="你是媒体描述器，只输出描述文本。",
            tools=[],
            permission_mode="auto",
            model=model,
            max_turns=1,
            extra_args=BASE_EXTRA_ARGS,
            sandbox=self._sandbox,
        )
        async with ClaudeSDKClient(options=options) as client:

            async def stream() -> AsyncIterator[dict[str, Any]]:
                yield {"type": "user", "message": {"role": "user", "content": items}}

            await client.query(stream())
            text = await collect_text(client.receive_response())
            return RunText(text.strip(), text.tokens)
        raise AssertionError("unreachable")

    @staticmethod
    async def _drain(stream: Any) -> None:
        with_timeout = 10
        try:
            async with asyncio.timeout(with_timeout):
                async for _ in stream:
                    pass
        except TimeoutError:
            pass
