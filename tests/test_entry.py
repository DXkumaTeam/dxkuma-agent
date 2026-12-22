from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import nonebot

nonebot.init(driver="~none")

from dxkuma_agent.config import SETTINGS  # noqa: E402
from dxkuma_agent.domain import ChatKey, Scope  # noqa: E402
from dxkuma_agent.entry_commands import _on_revoke  # noqa: E402
from dxkuma_agent.entry_reactive import (  # noqa: E402
    _on_message,
    _on_notice,
    _tick_path,
    to_onebot12,
)
from dxkuma_agent.gating.pipeline import TriggerPath  # noqa: E402


class FakeBot:
    self_id = "10000"


class FakeEvent:
    def __init__(self, raw: dict[str, Any]) -> None:
        self._raw = raw

    def model_dump(self) -> dict[str, Any]:
        return dict(self._raw)

    def get_plaintext(self) -> str:
        return "".join(
            str(s.get("data", {}).get("text", ""))
            for s in self._raw.get("message", [])
            if s.get("type") == "text"
        )


def event() -> dict[str, Any]:
    return {
        "message_id": "m1",
        "user_id": "u1",
        "group_id": "g1",
        "sender": {"nickname": "阿一"},
        "message": [
            {"type": "mention", "data": {"id": "10000", "name": "bot"}},
            {"type": "text", "data": {"text": "hi"}},
        ],
    }


def test_private_and_group_detail() -> None:
    from nonebot.adapters import Event

    assert to_onebot12(cast(Event, FakeEvent(event())))["detail_type"] == "group"
    raw = event()
    raw.pop("group_id")
    assert to_onebot12(cast(Event, FakeEvent(raw)))["detail_type"] == "private"


async def test_handler_submits(monkeypatch) -> None:
    got = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    await _on_message(FakeBot(), FakeEvent(event()))
    assert got and got[0].text.endswith("hi")
    assert got[0].chat.scope.value == "group"


async def test_gate_cache_keeps_seen_per_bot(monkeypatch) -> None:
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.domain import InboundEvent
    from dxkuma_agent.memory.sent_log import InMemorySentLog

    monkeypatch.setattr(er, "_gate", None)
    sent_log = InMemorySentLog()

    def inbound(message_id: str) -> InboundEvent:
        return InboundEvent(
            message_id=message_id,
            chat=ChatKey("test", Scope.PRIVATE, "c1"),
            sender_id="u1",
            sender_name="u1",
            text="hi",
        )

    gate_a = er._ensure_gate("bot-a")
    assert (await gate_a.check(inbound("m1"), sent_log)).passed
    gate_b = er._ensure_gate("bot-b")
    assert (await gate_b.check(inbound("m2"), sent_log)).passed
    again_a = er._ensure_gate("bot-a")
    decision = await again_a.check(inbound("m1"), sent_log)
    assert not decision.passed and decision.reason == "duplicate"


async def test_bot_loop_breaker_resets_on_human(monkeypatch) -> None:
    got = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._gate", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._bot_streak", {})
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._learner", None)
    monkeypatch.setattr(
        "dxkuma_agent.entry_reactive.SETTINGS",
        replace(SETTINGS, loop_breaker_threshold=2),
    )
    for i in range(3):
        raw = event()
        raw["message_id"] = f"b{i}"
        raw["sender"] = {"nickname": "bot", "is_bot": True}
        await _on_message(FakeBot(), FakeEvent(raw))
    assert len(got) == 2
    await _on_message(FakeBot(), FakeEvent(event()))  # 人源清零
    raw = event()
    raw["message_id"] = "b9"
    raw["sender"] = {"nickname": "bot", "is_bot": True}
    await _on_message(FakeBot(), FakeEvent(raw))
    assert len(got) == 4


async def test_bot_loop_breaker_covers_interactions(monkeypatch) -> None:
    got = []
    ticks = []

    class Log:
        async def by_message(self, message_id: str):
            if message_id != "own1":
                return None
            return type("Rec", (), {"chat_id": "onebot12:group:g1"})()

    class Service:
        sent_log = Log()
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

        async def environment_tick(self, chat, actor, text, **kwargs) -> None:
            ticks.append((str(chat), text, kwargs))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._bot_streak", {})
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    monkeypatch.setattr(
        "dxkuma_agent.entry_reactive.SETTINGS",
        replace(SETTINGS, loop_breaker_threshold=1),
    )
    bot = {"nickname": "bot", "is_bot": True}
    reaction = {
        "notice_type": "group_msg_emoji_like",
        "group_id": "g1",
        "user_id": "u1",
        "data": {"message_id": "own1", "is_add": True},
    }
    for _ in range(2):
        await _on_notice(FakeBot(), FakeEvent({**reaction, "sender": bot}))
    assert len(got) == 1
    await _on_notice(FakeBot(), FakeEvent(reaction))  # 人源清零
    assert len(got) == 2
    poke = {
        "notice_type": "notify",
        "group_id": "g1",
        "user_id": "u1",
        "data": {"sub_type": "poke", "target_id": "10000"},
    }
    for _ in range(2):
        await _on_notice(FakeBot(), FakeEvent({**poke, "sender": bot}))
    assert len(ticks) == 1
    await _on_notice(FakeBot(), FakeEvent(poke))  # 人源清零
    await _on_notice(FakeBot(), FakeEvent({**poke, "sender": bot}))
    assert len(ticks) == 3
    for chat_id, text, _kwargs in ticks:
        assert (chat_id, text) == ("onebot12:group:g1", "[戳一戳]")
    assert ticks[0][2]["is_bot"] is True
    assert isinstance(ticks[0][2]["transport"], FakeBot)


async def test_self_poke_goes_environment(monkeypatch) -> None:
    got = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            raise AssertionError("self poke 不应走唤醒")

        async def environment_tick(self, chat, actor, text, **kwargs) -> None:
            got.append((str(chat), actor, text, kwargs))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    bot = FakeBot()
    await _on_notice(
        bot,
        FakeEvent(
            {
                "notice_type": "notify",
                "group_id": "g1",
                "user_id": "u1",
                "data": {"sub_type": "poke", "target_id": "10000"},
            }
        ),
    )
    await _on_notice(
        bot,
        FakeEvent(
            {
                "notice_type": "notify",
                "user_id": "u1",
                "data": {"sub_type": "poke", "target_id": "10000"},
            }
        ),
    )
    assert [(c, actor, text) for c, actor, text, _ in got] == [
        ("onebot12:group:g1", "u1", "[戳一戳]"),
        ("onebot12:private:u1", "u1", "[戳一戳]"),
    ]
    assert all(kwargs["is_bot"] is False for _, _, _, kwargs in got)
    assert all(kwargs["transport"] is bot for _, _, _, kwargs in got)


async def test_reaction_on_own_message_goes_reactive(monkeypatch) -> None:
    got = []

    class Log:
        async def by_message(self, message_id: str):
            if message_id != "own1":
                return None
            return type("Rec", (), {"chat_id": "onebot12:group:g1"})()

    class Service:
        sent_log = Log()
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

        async def environment_tick(self, *args, **kwargs) -> None:
            raise AssertionError("回应自己的消息不应走环境回合")

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    raw = {
        "notice_type": "group_msg_emoji_like",
        "group_id": "g1",
        "user_id": "u1",
        "data": {"message_id": "own1", "is_add": True},
    }
    await _on_notice(FakeBot(), FakeEvent(raw))
    assert got and got[0].text == "[表情回应]"


async def test_other_interactions_go_environment(monkeypatch) -> None:
    got = []

    class Log:
        async def by_message(self, message_id: str):
            return None

    class Service:
        sent_log = Log()
        presence = None

        async def submit(self, inbound) -> None:
            raise AssertionError("他人交互不应走 reactive")

        async def environment_tick(self, chat, actor, text, **kwargs) -> None:
            got.append((str(chat), actor, text))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    for raw in (
        {
            "notice_type": "notify",
            "group_id": "g1",
            "user_id": "u1",
            "data": {"sub_type": "poke", "target_id": "u2"},
        },
        {
            "notice_type": "group_msg_emoji_like",
            "group_id": "g1",
            "user_id": "u1",
            "data": {"message_id": "other1", "is_add": True},
        },
    ):
        await _on_notice(FakeBot(), FakeEvent(raw))
    assert got == [
        ("onebot12:group:g1", "u1", "[戳一戳]"),
        ("onebot12:group:g1", "u1", "[表情回应]"),
    ]


async def test_unregistered_notices_are_dropped(monkeypatch) -> None:
    calls = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            calls.append(("submit", inbound.text))

        async def environment_tick(self, *args, **kwargs) -> None:
            calls.append(("tick", args))

        async def typing_notice(self, user_id) -> None:
            calls.append(("typing", user_id))

        async def online_notice(self, chat) -> None:
            calls.append(("online", str(chat)))

        async def telemetry_tick(self, signal) -> None:
            calls.append(("telemetry", signal.kind))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    await _on_notice(
        FakeBot(),
        FakeEvent({"notice_type": "group_upload", "group_id": "g1", "user_id": "u1"}),
    )
    await _on_notice(
        FakeBot(),
        FakeEvent(
            {
                "notice_type": "group_msg_emoji_like",
                "group_id": "g1",
                "user_id": "u1",
                "data": {"message_id": "m1", "is_add": False},
            }
        ),
    )
    assert calls == []


async def test_status_notices_are_private_only(monkeypatch) -> None:
    calls = []

    class Service:
        sent_log = None
        presence = None

        async def typing_notice(self, user_id) -> None:
            calls.append(("typing", user_id))

        async def online_notice(self, chat) -> None:
            calls.append(("online", str(chat)))

        async def telemetry_tick(self, signal) -> None:
            calls.append(("telemetry", signal.kind))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    for notice in ("typing", "online"):
        raw = {"notice_type": notice, "user_id": "u1"}
        await _on_notice(FakeBot(), FakeEvent(raw))
    assert calls == [
        ("typing", "u1"),
        ("telemetry", "online"),
        ("online", "onebot12:private:u1"),
    ]


async def test_telemetry_feeds_tier1_rate(monkeypatch) -> None:
    from dxkuma_agent.adapters.onebot11 import CAPABILITIES

    beats = []
    nudges = []
    ticks = []

    class Ambient:
        async def beat(self, chat_id, **kwargs) -> float:
            beats.append(chat_id)
            return 0.01

    class Affect:
        async def apply_ambient(self, chat_id, *, delta) -> None:
            nudges.append((chat_id, delta))

    class Service:
        sent_log = None
        presence = None

        async def telemetry_tick(self, signal) -> None:
            ticks.append(signal.kind)

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", Ambient())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._affect", Affect())
    monkeypatch.setattr(
        "dxkuma_agent.entry_reactive.CAPABILITIES",
        replace(CAPABILITIES, read_typing_status=False),
    )
    await _on_notice(FakeBot(), FakeEvent({"notice_type": "typing", "user_id": "u1"}))
    assert beats == ["onebot12:private:u1"]
    assert nudges == [("onebot12:private:u1", 0.01)]
    assert ticks == []


async def test_telemetry_bot_source_skipped(monkeypatch) -> None:
    calls = []

    class Service:
        sent_log = None
        presence = None

        async def online_notice(self, chat) -> None:
            calls.append(("online", str(chat)))

        async def telemetry_tick(self, signal) -> None:
            calls.append(("telemetry", signal.kind))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    raw = {"notice_type": "online", "user_id": "u1", "sender": {"is_bot": True}}
    await _on_notice(FakeBot(), FakeEvent(raw))
    assert calls == [("online", "onebot12:private:u1")]


async def test_status_notices_honor_capability_bits(monkeypatch) -> None:
    calls = []

    class Service:
        sent_log = None
        presence = None

        async def typing_notice(self, user_id) -> None:
            calls.append(("typing", user_id))

        async def online_notice(self, chat) -> None:
            calls.append(("online", str(chat)))

        async def telemetry_tick(self, signal) -> None:
            calls.append(("telemetry", signal.kind))

    from dxkuma_agent.adapters.onebot11 import CAPABILITIES

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    target = "dxkuma_agent.entry_reactive.CAPABILITIES"
    monkeypatch.setattr(target, replace(CAPABILITIES, read_typing_status=False))
    for notice in ("typing", "online"):
        await _on_notice(FakeBot(), FakeEvent({"notice_type": notice, "user_id": "u1"}))
    assert calls == [
        ("telemetry", "online"),
        ("online", "onebot12:private:u1"),
    ]
    calls.clear()
    monkeypatch.setattr(target, replace(CAPABILITIES, read_online_status=False))
    for notice in ("typing", "online"):
        await _on_notice(FakeBot(), FakeEvent({"notice_type": notice, "user_id": "u1"}))
    assert calls == [("typing", "u1"), ("telemetry", "online")]
    assert CAPABILITIES.read_typing_status and CAPABILITIES.read_online_status


async def test_setslowinterrupt_requires_group_admin(monkeypatch) -> None:
    from typing import ClassVar

    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er

    done = []

    class Slow:
        writes: ClassVar[list] = []

        async def set_enabled(self, chat, value) -> None:
            self.writes.append((chat, value))

    class Bot(FakeBot):
        role = "member"

        async def call_api(self, action, **params):
            return {"role": self.role}

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    monkeypatch.setattr(ec.slow_cmd, "finish", finish)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._slow", Slow())
    raw = event()
    raw["message"] = [{"type": "text", "data": {"text": "/setslowinterrupt on"}}]
    with pytest.raises(FinishedException):
        await ec._on_setslowinterrupt(Bot(), FakeEvent(raw))
    assert done and "管理员" in done[0]
    assert er._slow is not None
    assert cast(Any, er._slow).writes == []

    bot = Bot()
    bot.role = "admin"
    with pytest.raises(FinishedException):
        await ec._on_setslowinterrupt(bot, FakeEvent(raw))
    assert cast(Any, er._slow).writes == [("onebot12:group:g1", True)]


async def test_diagnose_reports_health(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.engine import Database

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    done = []
    audited = []

    class Audit:
        async def write(self, kind, **payload) -> None:
            audited.append((kind, payload))

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def admin(_user: str) -> bool:
        return True

    monkeypatch.setattr(er, "_db", db)
    monkeypatch.setattr(er, "_audit", Audit())
    monkeypatch.setattr(er, "_is_admin", admin)
    monkeypatch.setattr(ec.diagnose_cmd, "finish", finish)
    raw = {
        "message_id": "m9",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/diagnose"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_diagnose(FakeBot(), FakeEvent(raw))
    assert done and "健康检查" in done[0]
    assert audited == []
    await db.dispose()


async def test_unaddressed_group_message_offers_slow_interrupt(monkeypatch) -> None:
    got = []

    class Service:
        sent_log = None
        presence = None

        async def slow_interrupt(self, inbound) -> bool:
            got.append(inbound)
            return True

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._learner", None)
    raw = event()
    raw["message_id"] = "m-unaddressed"
    raw["message"] = [{"type": "text", "data": {"text": "今天好热"}}]
    await _on_message(FakeBot(), FakeEvent(raw))
    assert got and got[0].text == "今天好热"


async def test_unaddressed_group_message_cancels_linger(monkeypatch) -> None:
    got = []
    cancelled: list[str] = []

    class Sched:
        async def cancel(self, chat_id: str) -> int:
            cancelled.append(chat_id)
            return 1

    class Service:
        sent_log = None
        presence = None

        async def slow_interrupt(self, inbound) -> bool:
            got.append(inbound)
            return True

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._schedule", Sched())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._learner", None)
    raw = event()
    raw["message_id"] = "m-unaddressed-linger"
    raw["message"] = [{"type": "text", "data": {"text": "今天好热"}}]
    await _on_message(FakeBot(), FakeEvent(raw))
    assert got and cancelled == [str(got[0].chat)]


async def test_revoke_latest_message(monkeypatch) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.memory.sent_log import SentRecord

    calls = []
    recalled = []

    class Log:
        async def latest_message(self, chat_id: str) -> str:
            return "m42"

        async def by_message(self, message_id: str):
            assert message_id == "m42"
            return SentRecord(
                key="k42",
                round_id="r1",
                chat_id="onebot12:private:u1",
                message_id="m42",
                content="hi",
                sent_at=datetime.now(UTC),
            )

        async def mark_recalled(self, key: str) -> None:
            recalled.append(key)

    class Service:
        sent_log = Log()

    class Bot(FakeBot):
        async def call_api(self, action, **params):
            calls.append((action, params))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    import dxkuma_agent.entry_commands as ec

    done = []

    async def finish(msg: str) -> None:
        done.append(msg)

    monkeypatch.setattr(ec.revoke_cmd, "finish", finish)
    raw = {
        "message_id": "rev1",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/revoke"}}],
    }
    await _on_revoke(Bot(), FakeEvent(raw))
    assert calls == [("delete_msg", {"message_id": "m42"})]
    assert recalled == ["k42"]
    assert done == ["已撤回。"]


async def test_revoke_rejects_message_from_other_chat(monkeypatch) -> None:
    from datetime import UTC, datetime

    import pytest
    from nonebot.exception import FinishedException

    from dxkuma_agent.memory.sent_log import SentRecord

    calls = []

    class Log:
        async def latest_message(self, chat_id: str) -> str:
            return "m42"

        async def by_message(self, message_id: str):
            return SentRecord(
                key="k42",
                round_id="r1",
                chat_id="onebot12:private:other",
                message_id=message_id,
                content="hi",
                sent_at=datetime.now(UTC),
            )

        async def mark_recalled(self, key: str) -> None:
            raise AssertionError("不应标记撤回")

    class Service:
        sent_log = Log()

    class Bot(FakeBot):
        async def call_api(self, action, **params):
            calls.append((action, params))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    import dxkuma_agent.entry_commands as ec

    done = []

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    monkeypatch.setattr(ec.revoke_cmd, "finish", finish)
    raw = {
        "message_id": "rev2",
        "user_id": "u1",
        "message": [
            {"type": "reply", "data": {"id": "m42"}},
            {"type": "text", "data": {"text": "/revoke"}},
        ],
    }
    with pytest.raises(FinishedException):
        await _on_revoke(Bot(), FakeEvent(raw))
    assert calls == []
    assert done == ["只能撤回本会话里我发出的消息。"]


async def test_handler_resets_drive_state(monkeypatch) -> None:
    from datetime import UTC, datetime, timedelta

    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.drive import SqlDrive
    from dxkuma_agent.storage.engine import Database

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            return None

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._drive", SqlDrive(db))
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._affect", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._puller", None)
    monkeypatch.setattr("dxkuma_agent.entry_reactive._learner", None)
    try:
        raw = event()
        raw["message_id"] = "m-reset"
        await _on_message(FakeBot(), FakeEvent(raw))
        day_later = datetime.now(UTC) + timedelta(days=1)
        assert er._drive is not None
        rows = await er._drive.due(day_later)
    finally:
        await db.dispose()
    assert any(r["chat_id"] == "onebot12:group:g1" for r in rows)


async def test_setmodel_private_admin(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.chat_settings import SqlChatSettings
    from dxkuma_agent.storage.engine import Database

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    settings = SqlChatSettings(db)
    done = []

    class Audit:
        async def write(self, kind, **payload) -> None:
            pass

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def admin(_user: str) -> bool:
        return True

    monkeypatch.setattr(er, "_chat_settings", settings)
    monkeypatch.setattr(er, "_audit", Audit())
    monkeypatch.setattr(er, "_is_admin", admin)
    monkeypatch.setattr(ec.setmodel_cmd, "finish", finish)
    raw = {
        "message_id": "m1",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/setmodel other-model"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_setmodel(FakeBot(), FakeEvent(raw))
    assert await settings.model("onebot12:private:u1") == "other-model"
    assert done and "DXKUMA_MODEL_MEDIA_KINDS" in done[0]
    await db.dispose()


async def test_settool_rejects_unknown_and_toggles(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.chat_settings import SqlChatSettings
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.tools.port import ToolRegistry

    async def handler(a: dict) -> dict:
        return a

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    settings = SqlChatSettings(db)
    registry = ToolRegistry()
    registry.register(
        name="weather",
        description="wea",
        parameters={"type": "object"},
        handler=handler,
    )
    done = []

    class Audit:
        async def write(self, kind, **payload) -> None:
            pass

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def admin(_user: str) -> bool:
        return True

    monkeypatch.setattr(er, "_chat_settings", settings)
    monkeypatch.setattr(er, "_tool_registry", registry)
    monkeypatch.setattr(er, "_audit", Audit())
    monkeypatch.setattr(er, "_is_admin", admin)
    monkeypatch.setattr(ec.settool_cmd, "finish", finish)

    def raw(text: str) -> dict:
        return {
            "message_id": "m1",
            "user_id": "u1",
            "message": [{"type": "text", "data": {"text": text}}],
        }

    with pytest.raises(FinishedException):
        await ec._on_settool(FakeBot(), FakeEvent(raw("/settool nope off")))
    assert done and "没有这个外部工具" in done[-1]

    with pytest.raises(FinishedException):
        await ec._on_settool(FakeBot(), FakeEvent(raw("/settool weather off")))
    assert await settings.disabled_tools("onebot12:private:u1") == {"weather"}
    with pytest.raises(FinishedException):
        await ec._on_settool(FakeBot(), FakeEvent(raw("/settool weather on")))
    assert await settings.disabled_tools("onebot12:private:u1") == set()
    await db.dispose()


async def test_reloadprompt_reloads(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er

    calls = []

    class Executor:
        def reload_persona(self) -> None:
            calls.append(1)

    async def finish(msg: str) -> None:
        calls.append(msg)
        raise FinishedException

    class Settings:
        persona_path = "persona.md"

    async def admin(_user: str) -> bool:
        return True

    monkeypatch.setattr(er, "_executor", Executor())
    monkeypatch.setattr(er, "SETTINGS", Settings())
    monkeypatch.setattr(er, "_is_admin", admin)
    monkeypatch.setattr(ec.reloadprompt_cmd, "finish", finish)
    raw = {
        "message_id": "m1",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/reloadprompt"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_reloadprompt(FakeBot(), FakeEvent(raw))
    assert 1 in calls
    assert "重载" in calls[-1]


async def test_reloadprompt_rejects_non_admin_private(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er

    calls = []

    class Executor:
        def reload_persona(self) -> None:
            calls.append("reloaded")

    async def finish(msg: str) -> None:
        calls.append(msg)
        raise FinishedException

    async def not_admin(_user: str) -> bool:
        return False

    class Settings:
        persona_path = "persona.md"

    monkeypatch.setattr(er, "_executor", Executor())
    monkeypatch.setattr(er, "SETTINGS", Settings())
    monkeypatch.setattr(er, "_is_admin", not_admin)
    monkeypatch.setattr(ec.reloadprompt_cmd, "finish", finish)
    raw = {
        "message_id": "m1",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/reloadprompt"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_reloadprompt(FakeBot(), FakeEvent(raw))
    assert "reloaded" not in calls
    assert "只有监护人" in calls[-1]


def test_tick_path_selects_followup_and_skips_group_drive() -> None:
    now = datetime.now(UTC)
    past = now - timedelta(seconds=1)
    future = now + timedelta(seconds=1)
    private = ChatKey("p", Scope.PRIVATE, "u")
    group = ChatKey("p", Scope.GROUP, "g")
    assert (
        _tick_path(private, {"override_until": past}, [], now)
        is TriggerPath.IMMEDIATE_FOLLOWUP
    )
    assert (
        _tick_path(private, {"override_until": future}, [], now)
        is TriggerPath.DRIVE_TICK
    )
    assert _tick_path(group, {"override_until": None}, [], now) is None
    assert (
        _tick_path(group, {"override_until": None}, [{"id": "i"}], now)
        is TriggerPath.DRIVE_TICK
    )
    assert (
        _tick_path(group, {"override_until": past}, [], now)
        is TriggerPath.IMMEDIATE_FOLLOWUP
    )


async def test_reaction_on_other_chat_same_id_goes_environment(monkeypatch) -> None:
    got = []

    class Log:
        async def by_message(self, message_id: str):
            return type("Rec", (), {"chat_id": "onebot12:group:other"})()

    class Service:
        sent_log = Log()
        presence = None

        async def submit(self, inbound) -> None:
            raise AssertionError("其他会话消息不算回应自己")

        async def environment_tick(self, chat, actor, text, **kwargs) -> None:
            got.append((str(chat), actor, text))

    monkeypatch.setattr("dxkuma_agent.entry_reactive._service", Service())
    monkeypatch.setattr("dxkuma_agent.entry_reactive._ambient", None)
    raw = {
        "notice_type": "group_msg_emoji_like",
        "group_id": "g1",
        "user_id": "u1",
        "data": {"message_id": "own1", "is_add": True},
    }
    await _on_notice(FakeBot(), FakeEvent(raw))
    assert got == [("onebot12:group:g1", "u1", "[表情回应]")]


async def test_cost_shows_delegate_generation_usage(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.engine import Database

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    await cost.add("delegate", chat_id="onebot12:private:u1", task_id="gen-1")
    await cost.add(
        "delegate",
        amount=0,
        tokens=15,
        cache_read=2,
        cache_creation=1,
        chat_id="onebot12:private:u1",
        task_id="gen-1",
    )
    await cost.add("delegate", chat_id="onebot12:group:g1", task_id="gen-2")
    await cost.add(
        "delegate",
        amount=0,
        tokens=7,
        chat_id="onebot12:group:g1",
        task_id="gen-2",
    )
    await cost.add("delegate", amount=1, tokens=3)
    done = []

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def admin(_user: str) -> bool:
        return True

    monkeypatch.setattr(ec.cost_cmd, "finish", finish)
    monkeypatch.setattr(er, "_cost", cost)
    monkeypatch.setattr(er, "_is_admin", admin)
    raw = {
        "message_id": "m10",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/cost"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_cost(FakeBot(), FakeEvent(raw))
    text = done[0]
    assert "今日委托执行代次用量：" in text
    assert "gen-1：1 次 / 15 tokens / 缓存读 2 / 写 1" in text
    assert "gen-2：1 次 / 7 tokens / 缓存读 0 / 写 0" in text
    assert "None：" not in text
    await db.dispose()


async def test_cost_scopes_delegate_generations_for_non_admin(monkeypatch) -> None:
    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.engine import Database

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    await cost.add("delegate", chat_id="onebot12:private:u1", task_id="gen-own")
    await cost.add("delegate", chat_id="onebot12:group:g1", task_id="gen-other")
    done = []

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def not_admin(_user: str) -> bool:
        return False

    monkeypatch.setattr(ec.cost_cmd, "finish", finish)
    monkeypatch.setattr(er, "_cost", cost)
    monkeypatch.setattr(er, "_is_admin", not_admin)
    raw = {
        "message_id": "m10",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/cost"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_cost(FakeBot(), FakeEvent(raw))
    text = done[0]
    assert "gen-own：" in text
    assert "gen-other" not in text
    await db.dispose()


async def test_forget_removes_workspace_off_event_loop(monkeypatch, tmp_path) -> None:
    import threading

    import pytest
    from nonebot.exception import FinishedException

    import dxkuma_agent.entry_commands as ec
    import dxkuma_agent.entry_reactive as er

    done: list[str] = []
    idents: list[int] = []

    async def finish(msg: str) -> None:
        done.append(msg)
        raise FinishedException

    async def fake_forget(db, vectors, chat_id) -> None:
        return None

    def fake_remove(root, chat) -> None:
        idents.append(threading.get_ident())

    class Settings:
        workspace_isolation = True
        workspace_root = str(tmp_path)

    monkeypatch.setattr(ec.forget_cmd, "finish", finish)
    monkeypatch.setattr(er, "_db", object())
    monkeypatch.setattr(er, "_vectors", object())
    monkeypatch.setattr(er, "forget_chat", fake_forget)
    monkeypatch.setattr(er, "SETTINGS", Settings())
    monkeypatch.setattr(ec, "remove_workspace", fake_remove)
    raw = {
        "message_id": "m-forget",
        "user_id": "u1",
        "message": [{"type": "text", "data": {"text": "/forget"}}],
    }
    with pytest.raises(FinishedException):
        await ec._on_forget(FakeBot(), FakeEvent(raw))
    assert done
    assert idents
    assert all(ident != threading.get_ident() for ident in idents)
