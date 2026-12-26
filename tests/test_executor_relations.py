"""lookup_relation 恒注册（ADR-0008），不随渐进解锁门控。"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from typing import Any, ClassVar

import pytest
from sqlalchemy import select

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.memory.sent_log import InMemorySentLog
from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner import executor_sdk
from dxkuma_agent.runner.executor_sdk import ExecutorConfig, SdkRoundExecutor
from dxkuma_agent.runner.speech import SpeechFormatter
from dxkuma_agent.runner.state import Round, TriggerKind
from dxkuma_agent.runner.transaction import RoundTransaction
from dxkuma_agent.storage.decision import SqlDecisions
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.storage.tables import decision

CHAT = ChatKey("test", Scope.PRIVATE, "c1")


class FakeVectors:
    async def ensure_collections(self) -> None: ...

    async def upsert(self, *a: Any, **kw: Any) -> None: ...

    async def search(self, *a: Any, **kw: Any) -> list:
        return []

    async def delete(self, *a: Any, **kw: Any) -> None: ...


class FakeSender:
    async def send(self, *a: Any, **kw: Any) -> str:
        return "m1"

    async def typing(self, *a: Any, **kw: Any) -> None: ...


class FakeClient:
    seen: ClassVar[list[Any]] = []

    def __init__(self, options: Any) -> None:
        FakeClient.seen.append(options)

    async def __aenter__(self) -> FakeClient:
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False

    async def query(self, prompt: Any) -> None: ...

    async def receive_response(self) -> AsyncGenerator[Any]:
        for _ in ():
            yield None

    async def interrupt(self) -> None: ...


async def _run(executor: SdkRoundExecutor) -> None:
    FakeClient.seen.clear()
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)


def capture_tools(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """替换 SDK client/server，截获注册好的工具表。"""
    captured: dict[str, Any] = {}
    original = executor_sdk.create_sdk_mcp_server

    def capture(name: str, tools: Any = None):
        captured["tools"] = {t.name: t for t in tools or []}
        return original(name, tools=tools)

    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(executor_sdk, "create_sdk_mcp_server", capture)
    FakeClient.seen.clear()
    return captured


def _executor(db: Database, memory: SqlMemory | None) -> SdkRoundExecutor:
    return SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=memory,
    )


async def test_lookup_relation_registered_before_unlock(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    await _run(_executor(db, SqlMemory(db, FakeVectors())))
    allowed = FakeClient.seen[0].allowed_tools
    assert "mcp__agent__lookup_relation" in allowed
    assert "mcp__agent__search_memory" not in allowed
    assert "Bash" in allowed


async def test_transport_does_not_reuse_stale_connection(db: Database) -> None:
    # transport 不跨回合缓存：每次由回合事件/连接路由提供。
    ex = _executor(db, None)
    first, second = object(), object()
    assert ex._transport(None) is None
    assert ex._transport(first) is first
    assert ex._transport(None) is None
    assert ex._transport(second) is second


async def test_main_round_has_builtin_tools(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    await _run(_executor(db, None))
    options = FakeClient.seen[0]
    assert "Bash" in options.tools
    assert "Write" in options.allowed_tools


async def test_system_prompt_stays_stable_with_failure_note(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    executor = _executor(db, None)
    FakeClient.seen.clear()
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    for note in (None, "上回合异常中断，部分记忆可能缺失"):
        r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
        tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
        await executor.execute(r, [e], tx, note=note)
    prompts = [options.system_prompt for options in FakeClient.seen]
    assert len(prompts) == 2
    assert prompts[0] == prompts[1]
    assert "上回合异常" not in prompts[0]


async def test_lookup_relation_needs_memory(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    await _run(_executor(db, None))
    assert "mcp__agent__lookup_relation" not in FakeClient.seen[0].allowed_tools


class Settings:
    async def disabled_tools(self, chat: str) -> set[str]:
        return {"weather"}

    async def model(self, chat: str) -> str:
        return "other-model"


class RecordingSender(FakeSender):
    def __init__(self) -> None:
        self.sent: list[tuple[str, str | None]] = []
        self.edited: list[tuple[str, str]] = []

    async def send(self, chat: Any, text: str, *, reply_to: str | None = None) -> str:
        self.sent.append((text, reply_to))
        return "m1"

    async def edit(self, message_id: str, text: str) -> None:
        self.edited.append((message_id, text))


async def test_reply_drops_foreign_quote(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = capture_tools(monkeypatch)
    sender = RecordingSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    reply = captured["tools"]["reply"].handler
    result = await reply({"text": "在呢", "quote_message_id": "不存在"})
    assert not result.get("is_error")
    result = await reply({"text": "好", "quote_message_id": "m1"})
    assert not result.get("is_error")
    # 不属于本会话的引用丢掉裸发；属于的保留（ADR-0012）。
    assert sender.sent == [("在呢", None), ("好", "m1")]


class GuardSender(RecordingSender):
    def __init__(self) -> None:
        super().__init__()
        self.reacted: list[tuple[str, str]] = []
        self.poked: list[tuple[Any, str]] = []
        self.deleted: list[str] = []
        self.liked: list[str] = []

    async def react(self, message_id: str, emoji_id: str) -> None:
        self.reacted.append((message_id, emoji_id))

    async def poke(self, chat: Any, user_id: str) -> None:
        self.poked.append((chat, user_id))

    async def delete(self, message_id: str) -> None:
        self.deleted.append(message_id)

    async def like(self, user_id: str) -> None:
        self.liked.append(user_id)


async def test_platform_side_effects_require_owner(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.runner.transaction import JobInvalidated

    captured = capture_tools(monkeypatch)
    sender = GuardSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner() -> bool:
        return owner_ok[0]

    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit(), owner_check=check_owner)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["reply"].handler({"text": "在呢"})
    assert not result.get("is_error")
    rec = (await tx.sent_log.by_round(r.id))[0]
    owner_ok[0] = False
    calls = [
        ("edit", {"handle": rec.key, "text": "改"}),
        ("self_recall", {"handle": rec.key}),
        ("react", {"message_id": "m1", "emoji_id": "66"}),
        ("poke", {"user_id": "u1"}),
        ("like_profile", {"user_id": "u1"}),
    ]
    for name, args in calls:
        with pytest.raises(JobInvalidated):
            await captured["tools"][name].handler(args)
    assert sender.edited == []
    assert sender.deleted == []
    assert sender.reacted == []
    assert sender.poked == []
    assert sender.liked == []


async def test_registration_tools_require_owner(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.transaction import JobInvalidated
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    store = SqlDelegate(db)
    gate = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        await gate.wait()
        return "ok"

    delegator = Delegator(store, calls, run)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
        delegator=delegator,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner() -> bool:
        return owner_ok[0]

    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit(), owner_check=check_owner)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    owner_ok[0] = False

    async def invoke(name: str, args: dict[str, Any]) -> None:
        try:
            await captured["tools"][name].handler(args)
        except JobInvalidated:
            pass

    try:
        await invoke("register_callback", {"delay_seconds": 1, "content": "new"})
        await invoke("delegate_task", {"prompt": "new"})
        async with db.session() as s:
            callbacks = (await s.execute(select(cb_t))).all()
        running = await store.running()
        busy = delegator.busy(str(CHAT))
        assert callbacks == []
        assert running == []
        assert not busy
    finally:
        gate.set()
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )


async def test_delegate_started_by_stale_round_after_forget_has_no_callback(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    store = SqlDelegate(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "旧结果"

    delegator = Delegator(store, calls, run)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
        delegator=delegator,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    async with db.transaction() as s:
        await s.execute(cf_t.insert().values(chat_id=str(CHAT), version=1))
    try:
        result = await captured["tools"]["delegate_task"].handler({"prompt": "旧任务"})
        assert result.get("is_error")
        assert not delegator._tasks
        due = await calls.due(datetime.now(UTC) + timedelta(seconds=1))
        async with db.session() as s:
            rows = (
                await s.execute(select(dt_t.c.id, dt_t.c.state, dt_t.c.result))
            ).all()
    finally:
        if delegator._tasks:
            await asyncio.gather(
                *list(delegator._tasks.values()), return_exceptions=True
            )
    assert due == []
    assert rows == []


async def test_register_callback_rechecks_owner_at_insert(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.runner.transaction import JobInvalidated
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner() -> bool:
        return owner_ok[0]

    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit(), owner_check=check_owner)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    original_trim = calls.trim

    async def cancelling_trim(chat_id: str, *, keep: int, **kwargs) -> None:
        await original_trim(chat_id, keep=keep, **kwargs)
        owner_ok[0] = False

    monkeypatch.setattr(calls, "trim", cancelling_trim)
    raised = False
    try:
        await captured["tools"]["register_callback"].handler(
            {"delay_seconds": 1, "content": "new"}
        )
    except JobInvalidated:
        raised = True
    async with db.session() as s:
        rows = (await s.execute(select(cb_t))).all()
    assert raised
    assert rows == []


async def test_cancel_tools_require_owner(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.transaction import JobInvalidated
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    store = SqlDelegate(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(store, calls, run)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
        delegator=delegator,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner() -> bool:
        return owner_ok[0]

    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit(), owner_check=check_owner)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    cb_id = await calls.add(
        str(CHAT), content="keep", fire_at=datetime.now(UTC) + timedelta(hours=1)
    )
    task_id = await store.create(
        str(CHAT),
        "old",
        owner_id="other",
        lease_until=datetime.now(UTC) + timedelta(seconds=60),
    )
    owner_ok[0] = False

    async def invoke(name: str, args: dict[str, Any]) -> None:
        try:
            await captured["tools"][name].handler(args)
        except JobInvalidated:
            pass

    await invoke("cancel_callback", {"callback_id": cb_id})
    await invoke("cancel_delegate_task", {})
    async with db.session() as s:
        state = (
            await s.execute(select(cb_t.c.state).where(cb_t.c.id == cb_id))
        ).scalar_one()
    row = await store.by_id(task_id)
    assert state == "pending"
    assert row is not None and row["state"] == "running"


async def test_speech_display_strip_formats_reply(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = capture_tools(monkeypatch)
    sender = RecordingSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            speech=SpeechFormatter([["mai", "mai1"]]),
            speech_display="strip",
        ),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["reply"].handler({"text": "【想】mai~（歪头）"})
    assert not result.get("is_error")
    # strip 只剔括号语义，不改发音写法。
    assert sender.sent == [("mai~", None)]
    # edit 同样走显示格式化。
    rec = (await tx.sent_log.by_round(r.id))[0]
    result = await captured["tools"]["edit"].handler(
        {"handle": rec.key, "text": "【改】好（笑）"}
    )
    assert not result.get("is_error")
    assert sender.edited == [("m1", "好")]


def test_bad_speech_display_rejected() -> None:
    with pytest.raises(ValueError, match="SPEECH_DISPLAY"):
        SdkRoundExecutor(
            lambda _t: FakeSender(),
            config=ExecutorConfig(
                cc_bin="claude",
                model=None,
                wall_seconds=5,
                max_turns=2,
                speech_display="voice",
            ),
        )


async def test_layer2_denial_marks_braked(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    capture_tools(monkeypatch)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    r.counter.layer2_active = True
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    hook = FakeClient.seen[0].hooks["PreToolUse"][0].hooks[0]
    out = await hook({"tool_name": "send_message"}, None, None)
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert r.braked


async def test_chat_settings_override_model(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude", model="base-model", wall_seconds=5, max_turns=2
        ),
        chat_settings=Settings(),
    )
    await _run(executor)
    assert FakeClient.seen[0].model == "other-model"


class VoiceSender(FakeSender):
    async def send_voice(self, chat: ChatKey, audio: bytes, *, ext: str = "mp3") -> str:
        return "v1"


class FakeTts:
    ext = "silk"

    async def synthesize(self, text: str, voice_id: str | None = None):
        return b"x", len(text)

    def voices(self) -> list[tuple[str, str]]:
        return [("alloy", "中性")]


async def test_tts_char_count_charges_economic_hook(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.memory.sent_log import InMemorySentLog
    from dxkuma_agent.ops.audit import MemoryAudit
    from dxkuma_agent.runner.state import Round, TriggerKind
    from dxkuma_agent.runner.transaction import RoundTransaction

    charged = []

    class Hook:
        async def charge(self, chat_id: str, *, reason: str, amount: int) -> None:
            charged.append((chat_id, reason, amount))

    captured = capture_tools(monkeypatch)
    executor = SdkRoundExecutor(
        lambda _t: VoiceSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=FakeTts(),
        economic_hook=Hook(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    await captured["tools"]["send_voice"].handler({"text": "你好"})
    assert charged == [(str(CHAT), "tts", 2)]


class FakeSide:
    def __init__(self, conflict: bool = False):
        self.conflict = conflict
        self.prompts: list[str] = []

    async def judge(self, prompt: str) -> str:
        self.prompts.append(prompt)
        return json.dumps(
            {"verdicts": [{"index": 0, "conflict": self.conflict, "reason": "r"}]}
        )


async def _commit(
    db: Database, monkeypatch: pytest.MonkeyPatch, side: FakeSide
) -> tuple[dict[str, Any], RoundTransaction]:
    captured: dict[str, Any] = {}
    original = executor_sdk.create_sdk_mcp_server

    def capture(name: str, tools: Any = None):
        captured["tools"] = {t.name: t for t in tools or []}
        return original(name, tools=tools)

    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(executor_sdk, "create_sdk_mcp_server", capture)
    FakeClient.seen.clear()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=SqlMemory(db, FakeVectors()),
        judge=side,
        decisions=SqlDecisions(db),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1",
        chat=CHAT,
        sender_id="u1",
        sender_name="u",
        text="我生日是3月1日",
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["commit_memory"].handler(
        {"knowledge": [{"trigger_keywords": ["生日"], "content": "生日是3月1日"}]}
    )
    return result, tx


async def test_commit_knowledge_passes_judge(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    side = FakeSide()
    result, tx = await _commit(db, monkeypatch, side)
    assert not result.get("is_error")
    assert tx.payload is not None and len(tx.payload.knowledge) == 1
    assert "当前所在地" in side.prompts[0]
    assert "我生日是3月1日" in side.prompts[0]


async def test_commit_knowledge_veto_leaves_trace(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, tx = await _commit(db, monkeypatch, FakeSide(conflict=True))
    assert not result.get("is_error")
    assert tx.payload is not None and tx.payload.knowledge == []
    async with db.session() as s:
        row = (await s.execute(select(decision))).mappings().one()
    assert row["payload"]["lesson"] == "knowledge"
    assert row["payload"]["name"] == "生日"


async def test_commit_audits_inferred_subjects(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = capture_tools(monkeypatch)
    audit = MemoryAudit()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=SqlMemory(db, FakeVectors()),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), audit)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="他叫我老猫"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["commit_memory"].handler(
        {"facts": [{"key": "称呼", "value": "老猫", "resolved_subject": "u2"}]}
    )
    assert not result.get("is_error")
    row = next(x for x in audit.rows if x["kind"] == "anaphora_inferred")
    assert row["count"] == 1 and row["samples"] == ["fact:u2"]
    assert row["unverified"] == 1 and row["confidences"] == [None]
    # 解析到本批发送人 → 结构性校验通过；自评置信度原样记
    await captured["tools"]["commit_memory"].handler(
        {
            "facts": [
                {
                    "key": "k",
                    "value": "v",
                    "resolved_subject": "u1",
                    "resolved_subject_confidence": 0.7,
                }
            ]
        }
    )
    rows = [x for x in audit.rows if x["kind"] == "anaphora_inferred"]
    assert rows[-1]["unverified"] == 0 and rows[-1]["confidences"] == [0.7]
    # 近期事件参与者里出现过 → 同样校验通过
    from datetime import UTC, datetime

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry
    from dxkuma_agent.memory.write import write_commit

    await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["u6"], description="d", occurred_at=datetime.now(UTC)
                )
            ]
        ),
        str(CHAT),
    )
    await captured["tools"]["commit_memory"].handler(
        {"facts": [{"key": "k", "value": "v", "resolved_subject": "u6"}]}
    )
    rows = [x for x in audit.rows if x["kind"] == "anaphora_inferred"]
    assert rows[-1]["unverified"] == 0


async def test_anaphora_audit_skips_known_and_rejected(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = capture_tools(monkeypatch)
    audit = MemoryAudit()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=SqlMemory(db, FakeVectors()),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), audit)
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    commit = captured["tools"]["commit_memory"].handler
    # 结构化主体可用 → 不记
    await commit(
        {
            "facts": [
                {"key": "k", "value": "v", "user_id": "u9", "resolved_subject": "u2"}
            ]
        }
    )
    assert [x for x in audit.rows if x["kind"] == "anaphora_inferred"] == []
    # 结构化位是代词、实际靠 resolved 落库 → 记 fact
    await commit(
        {
            "facts": [
                {"key": "k", "value": "v", "user_id": "他", "resolved_subject": "u2"}
            ]
        }
    )
    rows = [x for x in audit.rows if x["kind"] == "anaphora_inferred"]
    assert len(rows) == 1 and rows[0]["samples"] == ["fact:u2"]
    # 事件 participants 已含（规范化后）同一主体 → 不记
    await commit(
        {
            "events": [
                {
                    "description": "d",
                    "participants": ["u3"],
                    "resolved_subject": "u3",
                }
            ]
        }
    )
    assert len([x for x in audit.rows if x["kind"] == "anaphora_inferred"]) == 1
    # 事件主体只靠回指 → 记 event
    await commit(
        {
            "events": [
                {"description": "d", "participants": ["他"], "resolved_subject": "u4"}
            ]
        }
    )
    # 关系只有 A 侧靠回指 → 只记 A 侧
    await commit(
        {
            "relations": [
                {
                    "label": "朋友",
                    "user_a_id": "他",
                    "user_b_id": "u6",
                    "resolved_subject_a": "u5",
                    "resolved_subject_b": "u7",
                }
            ]
        }
    )
    rows = [x for x in audit.rows if x["kind"] == "anaphora_inferred"]
    assert [x["samples"] for x in rows] == [
        ["fact:u2"],
        ["event:u4"],
        ["relation:u5"],
    ]
    # 关系 B 侧解析不出 → write 整条丢弃，不记
    await commit(
        {"relations": [{"label": "朋友", "user_a_id": "u11", "user_b_id": "他"}]}
    )
    assert len([x for x in audit.rows if x["kind"] == "anaphora_inferred"]) == 3
    # 规范化后两端相同 → 同样丢弃，不记
    await commit(
        {
            "relations": [
                {
                    "label": "朋友",
                    "user_a_id": "u10",
                    "user_b_id": "他",
                    "resolved_subject_b": "u10",
                }
            ]
        }
    )
    assert len([x for x in audit.rows if x["kind"] == "anaphora_inferred"]) == 3
    # 超过 5 条只截样本，count 记全量
    await commit(
        {
            "facts": [
                {"key": f"k{i}", "value": "v", "resolved_subject": f"u{i}"}
                for i in range(1, 8)
            ]
        }
    )
    rows = [x for x in audit.rows if x["kind"] == "anaphora_inferred"]
    assert rows[-1]["count"] == 7
    assert rows[-1]["samples"] == [
        "fact:u1",
        "fact:u2",
        "fact:u3",
        "fact:u4",
        "fact:u5",
    ]
    # 校验失败（空 key）的 commit 不留审计
    result = await commit(
        {"facts": [{"key": "", "value": "v", "resolved_subject": "u9"}]}
    )
    assert result.get("is_error")
    assert len([x for x in audit.rows if x["kind"] == "anaphora_inferred"]) == 4


class FakeDelegator:
    def __init__(self) -> None:
        self.started: list[bool] = []

    def busy(self, chat_id: str) -> bool:
        return False

    async def start(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        forget_version: int | None = None,
    ) -> str:
        self.started.append(preemptible)
        return "abcdef12345678"


async def _delegate(
    monkeypatch: pytest.MonkeyPatch,
    *,
    trigger: TriggerKind,
    pending: bool,
    preemptible: bool = True,
) -> tuple[dict[str, Any], FakeDelegator]:
    captured: dict[str, Any] = {}
    original = executor_sdk.create_sdk_mcp_server

    def capture(name: str, tools: Any = None):
        captured["tools"] = {t.name: t for t in tools or []}
        return original(name, tools=tools)

    monkeypatch.setattr(executor_sdk, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(executor_sdk, "create_sdk_mcp_server", capture)
    FakeClient.seen.clear()
    delegator = FakeDelegator()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            delegate_preemptible=preemptible,
        ),
        delegator=delegator,
        human_pending=lambda _c: pending,
    )
    r = Round(chat_id=str(CHAT), trigger=trigger)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["delegate_task"].handler({"prompt": "查一下"})
    return result, delegator


async def test_autonomous_delegate_preemptible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, delegator = await _delegate(
        monkeypatch, trigger=TriggerKind.DRIVE, pending=False
    )
    assert not result.get("is_error")
    assert delegator.started == [True]


async def test_autonomous_delegate_blocked_by_human(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, delegator = await _delegate(
        monkeypatch, trigger=TriggerKind.DRIVE, pending=True
    )
    assert result.get("is_error")
    assert delegator.started == []


async def test_message_delegate_stays_non_preemptible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, delegator = await _delegate(
        monkeypatch, trigger=TriggerKind.MESSAGE, pending=True
    )
    assert not result.get("is_error")
    assert delegator.started == [False]


async def test_delegate_preemptible_can_be_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, delegator = await _delegate(
        monkeypatch, trigger=TriggerKind.DRIVE, pending=False, preemptible=False
    )
    assert delegator.started == [False]


async def test_register_callback_rolls_back_trim_when_owner_lost(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.transaction import JobInvalidated
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    chat_id = str(CHAT)
    for i in range(2):
        await calls.add(
            chat_id,
            content=f"old-{i}",
            source="reminder",
            fire_at=datetime.now(UTC) + timedelta(hours=1),
        )
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            callback_max_pending=1,
        ),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner() -> bool:
        return owner_ok[0]

    async def check_owner_in(_session) -> bool:
        return owner_ok[0]

    tx = RoundTransaction(
        r,
        InMemorySentLog(),
        MemoryAudit(),
        owner_check=check_owner,
        owner_check_in=check_owner_in,
    )
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    original_trim = calls.trim

    async def cancelling_trim(chat_id: str, *, keep: int, **kwargs) -> None:
        await original_trim(chat_id, keep=keep, **kwargs)
        owner_ok[0] = False

    monkeypatch.setattr(calls, "trim", cancelling_trim)
    raised = False
    try:
        await captured["tools"]["register_callback"].handler(
            {"delay_seconds": 1, "content": "new"}
        )
    except JobInvalidated:
        raised = True
    async with db.session() as s:
        states = (
            (await s.execute(select(cb_t.c.state).where(cb_t.c.chat_id == chat_id)))
            .scalars()
            .all()
        )
    assert raised
    assert sorted(states) == ["pending", "pending"]


async def test_register_callback_trims_and_adds_with_valid_owner(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    chat_id = str(CHAT)
    for i in range(2):
        await calls.add(
            chat_id,
            content=f"old-{i}",
            source="reminder",
            fire_at=datetime.now(UTC) + timedelta(hours=1),
        )
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            callback_max_pending=1,
        ),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]

    async def check_owner_in(_session) -> bool:
        return owner_ok[0]

    tx = RoundTransaction(
        r,
        InMemorySentLog(),
        MemoryAudit(),
        owner_check=lambda: asyncio.sleep(0, owner_ok[0]),
        owner_check_in=check_owner_in,
    )
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["register_callback"].handler(
        {"delay_seconds": 1, "content": "new"}
    )
    async with db.session() as s:
        rows = (
            await s.execute(
                select(cb_t.c.payload, cb_t.c.state).where(cb_t.c.chat_id == chat_id)
            )
        ).all()
    assert not result.get("is_error")
    assert any(
        payload["content"] == "new" and state == "pending" for payload, state in rows
    )
    assert sum(state == "pending" for _payload, state in rows) == 1
    assert sum(state == "cancelled" for _payload, state in rows) == 2


async def test_register_callback_rejected_when_slots_hold_completions(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    chat_id = str(CHAT)
    completion_id = await calls.add(
        chat_id,
        content="委托完成",
        source="task_completion",
        fire_at=datetime.now(UTC) + timedelta(hours=1),
    )
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            callback_max_pending=1,
        ),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)

    async def check_owner_in(_session) -> bool:
        return True

    tx = RoundTransaction(
        r,
        InMemorySentLog(),
        MemoryAudit(),
        owner_check=lambda: asyncio.sleep(0, True),
        owner_check_in=check_owner_in,
    )
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["register_callback"].handler(
        {"delay_seconds": 1, "content": "late reminder"}
    )
    async with db.session() as s:
        rows = (
            await s.execute(
                select(cb_t.c.id, cb_t.c.kind, cb_t.c.state).where(
                    cb_t.c.chat_id == chat_id
                )
            )
        ).all()
    assert result.get("is_error")
    assert rows == [(completion_id, "task_completion", "pending")]


async def test_cancel_delegate_request_rechecks_owner_at_update(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.runner.transaction import JobInvalidated
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.delegate import SqlDelegate

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    store = SqlDelegate(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "ok"

    delegator = Delegator(store, calls, run)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
        delegator=delegator,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    owner_ok = [True]
    tx = RoundTransaction(
        r,
        InMemorySentLog(),
        MemoryAudit(),
        owner_check=lambda: asyncio.sleep(0, owner_ok[0]),
        owner_check_in=lambda _s: asyncio.sleep(0, owner_ok[0]),
    )
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    task_id = await store.create(
        str(CHAT),
        "old",
        owner_id="other",
        lease_until=datetime.now(UTC) + timedelta(seconds=60),
    )
    original_latest = store.latest_running

    async def racing_latest(chat_id: str):
        row = await original_latest(chat_id)
        owner_ok[0] = False
        return row

    monkeypatch.setattr(store, "latest_running", racing_latest)
    raised = False
    try:
        await captured["tools"]["cancel_delegate_task"].handler({})
    except JobInvalidated:
        raised = True
    row = await store.by_id(task_id)
    assert raised
    assert row is not None and row["state"] == "running"
    assert not row["cancel_requested"]


@pytest.mark.parametrize("limit", [1, 3])
async def test_register_callback_keeps_total_pending_within_limit(
    db: Database, monkeypatch: pytest.MonkeyPatch, limit: int
) -> None:
    import asyncio

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    chat_id = str(CHAT)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            callback_max_pending=limit,
        ),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)

    async def check_owner_in(_session) -> bool:
        return True

    tx = RoundTransaction(
        r,
        InMemorySentLog(),
        MemoryAudit(),
        owner_check=lambda: asyncio.sleep(0, True),
        owner_check_in=check_owner_in,
    )
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    handler = captured["tools"]["register_callback"].handler
    for i in range(5):
        result = await handler({"delay_seconds": 1, "content": f"c{i}"})
        assert not result.get("is_error")
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(cb_t.c.payload, cb_t.c.state).where(
                        cb_t.c.chat_id == chat_id
                    )
                )
            ).all()
        pending = [payload["content"] for payload, state in rows if state == "pending"]
        assert len(pending) == min(i + 1, limit)
        assert f"c{i}" in pending


async def test_register_callback_after_forget_fails_without_insert(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import chat_forget as cf_t

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, InMemorySentLog(), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    async with db.transaction() as s:
        await s.execute(cf_t.insert().values(chat_id=str(CHAT), version=1))
    result = await captured["tools"]["register_callback"].handler(
        {"delay_seconds": 1, "content": "旧提醒"}
    )
    due = await calls.due(datetime.now(UTC) + timedelta(seconds=5))
    async with db.session() as s:
        rows = (await s.execute(select(cb_t))).all()
    assert result.get("is_error")
    assert due == []
    assert rows == []


async def test_reply_after_forget_does_not_call_sender_or_reserve_sent(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import chat_forget as cf_t
    from dxkuma_agent.storage.tables import sent as sent_t

    class RecordingSender(FakeSender):
        def __init__(self) -> None:
            self.sent: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

        async def send(self, *args: Any, **kwargs: Any) -> str:
            self.sent.append((args, kwargs))
            return "m1"

    captured = capture_tools(monkeypatch)
    sender = RecordingSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    async with db.transaction() as s:
        await s.execute(cf_t.insert().values(chat_id=str(CHAT), version=1))
    result = await captured["tools"]["reply"].handler({"text": "旧回复"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert result.get("is_error")
    assert sender.sent == []
    assert rows == []


async def test_forget_during_reply_delay_suppresses_sender_and_reservation(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class DelayedSender(FakeSender):
        def __init__(self) -> None:
            self.sent_calls = 0
            self.typing_calls = 0

        async def typing(self, *a: Any, **kw: Any) -> None:
            self.typing_calls += 1
            await forget_chat(db, NoopVectors(), str(CHAT))

        async def send(self, *a: Any, **kw: Any) -> str:
            self.sent_calls += 1
            return "m1"

    captured = capture_tools(monkeypatch)
    sender = DelayedSender()
    monkeypatch.setattr(executor_sdk, "segment_delay_ms", lambda *a, **k: 500)
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["reply"].handler({"text": "旧回复"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert result.get("is_error")
    assert sender.typing_calls == 1
    assert sender.sent_calls == 0
    assert rows == []
    assert r.sends == 0


async def test_forget_after_reserve_commit_returns_no_send_or_reservation(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class RecordingSender(FakeSender):
        def __init__(self) -> None:
            self.sent_calls = 0

        async def send(self, *a: Any, **kw: Any) -> str:
            self.sent_calls += 1
            return "m1"

    captured = capture_tools(monkeypatch)
    sender = RecordingSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    sent_log = SqlSentLog(db)
    original_reserve = sent_log.reserve

    async def reserve_then_forget(*args, **kwargs):
        record = await original_reserve(*args, **kwargs)
        await forget_chat(db, NoopVectors(), str(CHAT))
        return record

    monkeypatch.setattr(sent_log, "reserve", reserve_then_forget)
    tx = RoundTransaction(r, sent_log, MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["reply"].handler({"text": "旧回复"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert result.get("is_error")
    assert sender.sent_calls == 0
    assert rows == []
    assert r.sends == 0


async def test_send_voice_after_forget_skips_synthesis_charge_and_send(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class CountingTts(FakeTts):
        def __init__(self) -> None:
            self.calls = 0

        async def synthesize(self, text: str, voice_id: str | None = None):
            self.calls += 1
            return b"x", len(text)

    class CountingSender(VoiceSender):
        def __init__(self) -> None:
            self.calls = 0

        async def send_voice(
            self, chat: ChatKey, audio: bytes, *, ext: str = "mp3"
        ) -> str:
            self.calls += 1
            return "v1"

    class Hook:
        def __init__(self) -> None:
            self.charged: list[tuple[str, str, int]] = []

        async def charge(self, chat_id: str, *, reason: str, amount: int) -> None:
            self.charged.append((chat_id, reason, amount))

    captured = capture_tools(monkeypatch)
    sender = CountingSender()
    tts = CountingTts()
    hook = Hook()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=tts,
        economic_hook=hook,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    await forget_chat(db, NoopVectors(), str(CHAT))
    result = await captured["tools"]["send_voice"].handler({"text": "你好"})
    assert result.get("is_error")
    assert tts.calls == 0
    assert hook.charged == []
    assert sender.calls == 0
    assert r.sends == 0


async def test_note_pending_intent_after_forget_rejects_and_stores_nothing(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.drive import SqlDrive
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import intent as intent_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    captured = capture_tools(monkeypatch)
    drive = SqlDrive(db)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        drive=drive,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    await forget_chat(db, NoopVectors(), str(CHAT))
    result = await captured["tools"]["note_pending_intent"].handler(
        {"content": "旧执行器记下的意图"}
    )
    async with db.session() as s:
        rows = (await s.execute(select(intent_t))).all()
    assert result.get("is_error")
    assert rows == []


async def test_forget_clears_pending_intents(db: Database) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.drive import SqlDrive
    from dxkuma_agent.storage.tables import intent as intent_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    drive = SqlDrive(db)
    await drive.note_intent(str(CHAT), "旧待办")
    await forget_chat(db, NoopVectors(), str(CHAT))
    async with db.session() as s:
        rows = (await s.execute(select(intent_t))).all()
    assert rows == []


async def test_cancel_callback_after_forget_does_not_cancel_new_callback(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        callbacks=calls,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    await forget_chat(db, NoopVectors(), str(CHAT))
    callback_id = await calls.add(
        str(CHAT),
        content="新回调",
        fire_at=datetime.now(UTC) + timedelta(hours=1),
    )
    result = await captured["tools"]["cancel_callback"].handler(
        {"callback_id": callback_id}
    )
    async with db.session() as s:
        state = (
            await s.execute(select(cb_t.c.state).where(cb_t.c.id == callback_id))
        ).scalar_one()
    assert result.get("is_error")
    assert state == "pending"


async def test_cancel_delegate_task_after_forget_keeps_new_task(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    captured = capture_tools(monkeypatch)
    calls = SqlCallbacks(db)
    store = SqlDelegate(db)

    async def run(prompt: str, chat_id: str) -> str:
        return "unused"

    delegator = Delegator(store, calls, run)
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        delegator=delegator,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    await forget_chat(db, NoopVectors(), str(CHAT))
    task_id = await store.create(str(CHAT), "新委托")
    result = await captured["tools"]["cancel_delegate_task"].handler({})
    row = await store.by_id(task_id)
    assert result.get("is_error")
    assert row is not None and row["state"] == "running"
    assert row["cancel_requested"] is False


async def test_search_memory_after_forget_skips_embedding_cost_and_query(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class CountingEmbedder:
        def __init__(self) -> None:
            self.calls = 0

        async def embed(self, texts: list[str]) -> list[list[float]]:
            self.calls += 1
            return [[0.1] for _ in texts]

    class CountingCost:
        def __init__(self) -> None:
            self.calls = 0

        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            self.calls += 1

    class CountingMemory(SqlMemory):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.recalls = 0

        async def recall(self, *args: Any, **kwargs: Any):
            self.recalls += 1
            return await super().recall(*args, **kwargs)

        async def search_text(self, *args: Any, **kwargs: Any):
            self.recalls += 1
            return await super().search_text(*args, **kwargs)

    captured = capture_tools(monkeypatch)
    embedder = CountingEmbedder()
    cost = CountingCost()
    memory = CountingMemory(db, FakeVectors())
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=memory,
        embedder=embedder,
        cost=cost,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=1.0)
    await forget_chat(db, NoopVectors(), str(CHAT))
    result = await captured["tools"]["search_memory"].handler({"query": "旧记忆"})
    assert result.get("is_error")
    assert embedder.calls == 0
    assert cost.calls == 0
    assert memory.recalls == 0


async def test_search_memory_forget_during_embed_skips_cost_and_query(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class ForgettingEmbedder:
        def __init__(self) -> None:
            self.calls = 0

        async def embed(self, texts: list[str]) -> list[list[float]]:
            self.calls += 1
            await forget_chat(db, NoopVectors(), str(CHAT))
            return [[0.1] for _ in texts]

    class CountingCost:
        def __init__(self) -> None:
            self.calls = 0

        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            self.calls += 1

    class CountingMemory(SqlMemory):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.recalls = 0

        async def recall(self, *args: Any, **kwargs: Any):
            self.recalls += 1
            return await super().recall(*args, **kwargs)

    captured = capture_tools(monkeypatch)
    embedder = ForgettingEmbedder()
    cost = CountingCost()
    memory = CountingMemory(db, FakeVectors())
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        memory=memory,
        embedder=embedder,
        cost=cost,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=1.0)
    result = await captured["tools"]["search_memory"].handler({"query": "旧记忆"})
    assert result.get("is_error")
    assert embedder.calls == 1
    # 供应商调用已经发生，之后才遗忘不撤销这次费用。
    assert cost.calls == 1
    assert memory.recalls == 0


async def test_inject_skills_forget_during_embed_returns_error(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class ForgettingEmbedder:
        def __init__(self) -> None:
            self.calls = 0

        async def embed(self, texts: list[str]) -> list[list[float]]:
            self.calls += 1
            await forget_chat(db, NoopVectors(), str(CHAT))
            return [[0.1] for _ in texts]

    class VectorStore:
        def __init__(self) -> None:
            self.searches = 0

        async def ensure_collections(self) -> None: ...

        async def upsert(self, *args: Any, **kwargs: Any) -> None: ...

        async def search(self, collection: str, vector: Any, *, limit: int = 0):
            self.searches += 1
            return []

        async def delete(self, collection: str, id: str) -> None: ...

    class SkillStore:
        def __init__(self) -> None:
            self.searches = 0

        async def search(self, query: str, *, limit: int = 0):
            self.searches += 1
            return []

        async def get(self, name: str) -> str | None:
            return None

        async def get_by_id(self, item_id: str) -> tuple[str, str] | None:
            return None

    class CountingCost:
        def __init__(self) -> None:
            self.calls = 0

        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            self.calls += 1

    captured = capture_tools(monkeypatch)
    embedder = ForgettingEmbedder()
    vectors = VectorStore()
    skills = SkillStore()
    cost = CountingCost()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        skills=skills,
        embedder=embedder,
        vectors=vectors,
        cost=cost,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["inject_skills"].handler({"query": "旧技能"})
    assert result.get("is_error")
    assert embedder.calls == 1
    # embedding 已实际调用；遗忘只阻止后续检索，不回退已发生费用。
    assert cost.calls == 1
    assert vectors.searches == 0
    assert skills.searches == 0


async def test_send_voice_forget_during_cost_write_skips_hook_and_send(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class CountingTts(FakeTts):
        def __init__(self) -> None:
            self.calls = 0

        async def synthesize(self, text: str, voice_id: str | None = None):
            self.calls += 1
            return b"x", len(text)

    class CountingSender(VoiceSender):
        def __init__(self) -> None:
            self.calls = 0

        async def send_voice(
            self, chat: ChatKey, audio: bytes, *, ext: str = "mp3"
        ) -> str:
            self.calls += 1
            return "v1"

    class Hook:
        def __init__(self) -> None:
            self.charged: list[tuple[str, str, int]] = []

        async def charge(self, chat_id: str, *, reason: str, amount: int) -> None:
            self.charged.append((chat_id, reason, amount))

    class ForgettingCost:
        def __init__(self) -> None:
            self.adds = 0

        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            self.adds += 1
            await forget_chat(db, NoopVectors(), str(CHAT))

    captured = capture_tools(monkeypatch)
    sender = CountingSender()
    tts = CountingTts()
    hook = Hook()
    cost = ForgettingCost()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=tts,
        cost=cost,
        economic_hook=hook,
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["send_voice"].handler({"text": "你好"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert result.get("is_error")
    assert tts.calls == 1
    assert cost.adds == 1
    assert hook.charged == []
    assert sender.calls == 0
    assert rows == []
    assert r.sends == 0


async def test_send_voice_cost_failure_releases_reservation(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class CountingTts(FakeTts):
        def __init__(self) -> None:
            self.calls = 0

        async def synthesize(self, text: str, voice_id: str | None = None):
            self.calls += 1
            return b"x", len(text)

    class CountingSender(VoiceSender):
        def __init__(self) -> None:
            self.calls = 0

        async def send_voice(
            self, chat: ChatKey, audio: bytes, *, ext: str = "mp3"
        ) -> str:
            self.calls += 1
            return "v1"

    class FailingCost:
        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            raise RuntimeError("tts cost down")

    captured = capture_tools(monkeypatch)
    sender = CountingSender()
    tts = CountingTts()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=tts,
        cost=FailingCost(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["send_voice"].handler({"text": "你好"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert result.get("is_error")
    assert tts.calls == 1
    assert sender.calls == 0
    assert rows == []
    assert r.sends == 0


async def test_send_voice_audit_failure_after_send_keeps_success(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class CountingTts(FakeTts):
        async def synthesize(self, text: str, voice_id: str | None = None):
            return b"x", len(text)

    class CountingSender(VoiceSender):
        def __init__(self) -> None:
            self.calls = 0

        async def send_voice(
            self, chat: ChatKey, audio: bytes, *, ext: str = "mp3"
        ) -> str:
            self.calls += 1
            return "v1"

    class FailingAudit:
        async def write(self, kind: str, **fields: Any) -> None:
            if kind == "tts_sent":
                raise RuntimeError("audit down")

    captured = capture_tools(monkeypatch)
    sender = CountingSender()
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=CountingTts(),
        audit=FailingAudit(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    result = await captured["tools"]["send_voice"].handler({"text": "你好"})
    assert not result.get("is_error")
    assert sender.calls == 1
    assert r.sends == 1


async def test_search_memory_forget_during_budget_wait_skips_text_search(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class ForgettingCost:
        def __init__(self) -> None:
            self.over_calls = 0

        async def over(self, pool: str, cap: int) -> bool:
            self.over_calls += 1
            await forget_chat(db, NoopVectors(), str(CHAT))
            return True

        async def add(self, pool: str, **kwargs: Any) -> None:
            pass

    class DummyEmbedder:
        async def embed(self, texts: list[str]) -> list[list[float]]:
            return [[0.1] for _ in texts]

    class CountingMemory(SqlMemory):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.searches = 0

        async def search_text(self, *args: Any, **kwargs: Any):
            self.searches += 1
            return [
                {
                    "description": "POST_FORGET",
                    "occurred_at": datetime.now(UTC),
                }
            ]

    captured = capture_tools(monkeypatch)
    memory = CountingMemory(db, FakeVectors())
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            embedding_cap=10,
        ),
        memory=memory,
        embedder=DummyEmbedder(),
        cost=ForgettingCost(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=1.0)
    result = await captured["tools"]["search_memory"].handler({"query": "旧记忆"})
    assert result.get("is_error")
    assert memory.searches == 0


async def test_search_memory_forget_during_budget_check_without_over_skips_embed(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    class ForgettingCost:
        async def over(self, pool: str, cap: int) -> bool:
            await forget_chat(db, NoopVectors(), str(CHAT))
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            pass

    class CountingEmbedder:
        def __init__(self) -> None:
            self.calls = 0

        async def embed(self, texts: list[str]) -> list[list[float]]:
            self.calls += 1
            return [[0.1] for _ in texts]

    captured = capture_tools(monkeypatch)
    embedder = CountingEmbedder()
    executor = SdkRoundExecutor(
        lambda _t: FakeSender(),
        config=ExecutorConfig(
            cc_bin="claude",
            model=None,
            wall_seconds=5,
            max_turns=2,
            embedding_cap=10,
        ),
        memory=SqlMemory(db, FakeVectors()),
        embedder=embedder,
        cost=ForgettingCost(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=1.0)
    result = await captured["tools"]["search_memory"].handler({"query": "旧记忆"})
    assert result.get("is_error")
    assert embedder.calls == 0


async def test_send_voice_cost_cancelled_releases_reservation(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class CancellingCost:
        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            raise asyncio.CancelledError

    sender = VoiceSender()
    captured = capture_tools(monkeypatch)
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=FakeTts(),
        cost=CancellingCost(),
    )
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SqlSentLog(db), MemoryAudit())
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    with pytest.raises(asyncio.CancelledError):
        await captured["tools"]["send_voice"].handler({"text": "你好"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert rows == []
    assert r.sends == 0


async def test_send_voice_release_failure_is_recorded_and_raised(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class CancellingCost:
        async def over(self, pool: str, cap: int) -> bool:
            return False

        async def add(self, pool: str, **kwargs: Any) -> None:
            raise asyncio.CancelledError

    class FailingReleaseLog(SqlSentLog):
        async def release(self, key: str) -> None:
            raise RuntimeError("release db down")

    sender = VoiceSender()
    captured = capture_tools(monkeypatch)
    executor = SdkRoundExecutor(
        lambda _t: sender,
        config=ExecutorConfig(cc_bin="claude", model=None, wall_seconds=5, max_turns=2),
        tts=FakeTts(),
        cost=CancellingCost(),
    )
    user_audit = MemoryAudit()
    r = Round(chat_id=str(CHAT), trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, FailingReleaseLog(db), user_audit)
    tx.forget_version = 0
    e = InboundEvent(
        message_id="m1", chat=CHAT, sender_id="u1", sender_name="u", text="hi"
    )
    await executor.execute(r, [e], tx, unlock=0.0)
    with pytest.raises(RuntimeError, match="release db down"):
        await captured["tools"]["send_voice"].handler({"text": "你好"})
    async with db.session() as s:
        rows = (await s.execute(select(sent_t))).all()
    assert len(rows) == 1
    assert r.sends == 1
    assert any(
        row["kind"] == "send_release_failed" and row["error_type"] == "RuntimeError"
        for row in user_audit.rows
    )
