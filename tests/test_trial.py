from dataclasses import replace
from typing import Any, cast

import nonebot
import pytest

nonebot.init(driver="~none")

import dxkuma_agent.entry_commands as ec  # noqa: E402
import dxkuma_agent.entry_reactive as er  # noqa: E402
from dxkuma_agent.domain import ChatKey, Scope  # noqa: E402
from dxkuma_agent.storage.engine import Database  # noqa: E402
from dxkuma_agent.storage.guardian import SqlGuardians  # noqa: E402
from dxkuma_agent.storage.trial import SqlTrialWhitelist  # noqa: E402


@pytest.fixture
async def store():
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    guardians = SqlGuardians(db)
    await guardians.add("1")
    trial = SqlTrialWhitelist(db)
    yield trial, guardians
    await db.dispose()


async def test_store_add_list_remove(store) -> None:
    trial, _guardians = store
    assert not await trial.exists("onebot12:group:9")
    await trial.add("onebot12:group:9")
    await trial.add("onebot12:group:9")
    assert await trial.all() == ["onebot12:group:9"]
    assert await trial.remove("onebot12:group:9")
    assert not await trial.remove("onebot12:group:9")
    assert await trial.all() == []


def test_to_onebot12_maps_onebot11_group_at() -> None:
    class FakeEvent:
        def model_dump(self) -> dict:
            return {
                "message_type": "group",
                "group_id": 1106698850,
                "message_id": 1,
                "user_id": 2,
                "message": [
                    {"type": "at", "data": {"qq": "10000"}},
                    {"type": "text", "data": {"text": " 在吗"}},
                ],
            }

    raw = er.to_onebot12(cast(Any, FakeEvent()))
    assert raw["detail_type"] == "group"
    assert raw["message"][0] == {"type": "mention", "data": {"id": "10000"}}


def test_to_onebot12_uses_original_message_when_nonebot_stripped_at() -> None:
    class FakeEvent:
        def model_dump(self) -> dict:
            return {
                "message_type": "group",
                "group_id": 1106698850,
                "message_id": 1,
                "user_id": 2,
                "to_me": True,
                "message": [{"type": "text", "data": {"text": "说话"}}],
                "original_message": [
                    {"type": "at", "data": {"qq": "10000"}},
                    {"type": "text", "data": {"text": " 说话"}},
                ],
            }

    raw = er.to_onebot12(cast(Any, FakeEvent()))
    assert raw["message"][0] == {"type": "mention", "data": {"id": "10000"}}
    assert raw["message"][1] == {"type": "text", "data": {"text": " 说话"}}


def test_parse_trial_target() -> None:
    assert ec._parse_trial_target(["group", "9"]) == "onebot12:group:9"
    assert ec._parse_trial_target(["private", "2"]) == "onebot12:private:2"
    assert ec._parse_trial_target(["onebot12:group:9"]) == "onebot12:group:9"
    assert ec._parse_trial_target(["group", "x"]) is None
    assert ec._parse_trial_target(["nope", "9"]) is None
    assert ec._parse_trial_target(["onebot12:bad:9"]) is None
    assert ec._parse_trial_target([]) is None


async def test_gate_disabled_allows_everything(monkeypatch) -> None:
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=False))
    monkeypatch.setattr(er, "_trial", None)
    assert await ec._trial_allows(ChatKey("onebot12", Scope.GROUP, "9"), "2")


async def test_gate_fails_closed_without_store(monkeypatch) -> None:
    monkeypatch.setattr(
        er, "SETTINGS", replace(er.SETTINGS, trial_mode=True, admin_ids="1")
    )
    monkeypatch.setattr(er, "_trial", None)
    monkeypatch.setattr(er, "_guardians", None)
    assert not await ec._trial_allows(ChatKey("onebot12", Scope.GROUP, "9"), "2")


async def test_gate_admin_private_and_whitelist(store, monkeypatch) -> None:
    trial, guardians = store
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=True))
    monkeypatch.setattr(er, "_trial", trial)
    monkeypatch.setattr(er, "_guardians", guardians)
    assert await ec._trial_allows(ChatKey("onebot12", Scope.PRIVATE, "1"), "1")
    assert not await ec._trial_allows(ChatKey("onebot12", Scope.PRIVATE, "2"), "2")
    assert not await ec._trial_allows(ChatKey("onebot12", Scope.GROUP, "9"), "2")
    await trial.add("onebot12:group:9")
    assert await ec._trial_allows(ChatKey("onebot12", Scope.GROUP, "9"), "2")


async def test_gate_stops_command_in_unlisted_group(store, monkeypatch, app) -> None:
    trial, guardians = store
    monkeypatch.setattr(er, "_trial", trial)
    monkeypatch.setattr(er, "_guardians", guardians)
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=True))
    from nonebot.adapters.onebot.v11 import Bot

    async with app.test_matcher([ec.trial_message_gate, ec.forget_cmd]) as ctx:
        bot = ctx.create_bot(base=Bot)
        ctx.receive_event(bot, group_event(user_id=2, text="/forget"))
        ctx.should_finished(ec.trial_message_gate)


async def test_gate_passes_listed_chat_to_service(store, monkeypatch, app) -> None:
    trial, guardians = store
    await trial.add("onebot12:private:2")
    got = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

    monkeypatch.setattr(er, "_service", Service())
    monkeypatch.setattr(er, "_gate", None)
    monkeypatch.setattr(er, "_trial", trial)
    monkeypatch.setattr(er, "_guardians", guardians)
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=True))
    from nonebot.adapters.onebot.v11 import Bot

    async with app.test_matcher([ec.trial_message_gate, er.matcher]) as ctx:
        bot = ctx.create_bot(base=Bot)
        ctx.receive_event(bot, private_event(user_id=2, text="hi"))
    assert got and got[0].text == "hi"


async def test_gate_blocks_unlisted_group(store, monkeypatch, app) -> None:
    trial, guardians = store
    got = []

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

    monkeypatch.setattr(er, "_service", Service())
    monkeypatch.setattr(er, "_gate", None)
    monkeypatch.setattr(er, "_trial", trial)
    monkeypatch.setattr(er, "_guardians", guardians)
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=True))
    from nonebot.adapters.onebot.v11 import Bot

    async with app.test_matcher([ec.trial_message_gate, er.matcher]) as ctx:
        bot = ctx.create_bot(base=Bot)
        ctx.receive_event(bot, group_event(user_id=2, text="hi"))
        ctx.should_finished(ec.trial_message_gate)
    assert not got


async def test_gate_db_error_fails_closed(monkeypatch, app) -> None:
    got = []

    class Broken:
        async def exists(self, _chat_id: str) -> bool:
            raise RuntimeError("db down")

    class Service:
        sent_log = None
        presence = None

        async def submit(self, inbound) -> None:
            got.append(inbound)

    async def not_admin(_user_id: str) -> bool:
        return False

    monkeypatch.setattr(er, "_service", Service())
    monkeypatch.setattr(er, "_gate", None)
    monkeypatch.setattr(er, "_trial", Broken())
    monkeypatch.setattr(er, "_is_admin", not_admin)
    monkeypatch.setattr(er, "SETTINGS", replace(er.SETTINGS, trial_mode=True))
    from nonebot.adapters.onebot.v11 import Bot

    async with app.test_matcher([ec.trial_message_gate, er.matcher]) as ctx:
        bot = ctx.create_bot(base=Bot)
        ctx.receive_event(bot, private_event(user_id=2, text="hi"))
        ctx.should_finished(ec.trial_message_gate)
    assert not got


async def test_trial_add_command(store, monkeypatch, app) -> None:
    trial, guardians = store
    monkeypatch.setattr(er, "_trial", trial)
    monkeypatch.setattr(er, "_guardians", guardians)
    monkeypatch.setattr(er, "_audit", Audit())
    from nonebot.adapters.onebot.v11 import Bot

    ev = private_event(user_id=1, text="/trial add group 123")
    async with app.test_matcher(ec.trial_cmd) as ctx:
        bot = ctx.create_bot(base=Bot)
        ctx.receive_event(bot, ev)
        ctx.should_call_send(
            ev, "已加入测试白名单：onebot12:group:123", result={"message_id": 1}
        )
        ctx.should_finished()
    assert await trial.exists("onebot12:group:123")


class Audit:
    async def write(self, *args, **kwargs) -> None:
        pass


def private_event(user_id: int, text: str):
    from nonebot.adapters.onebot.v11 import Message, PrivateMessageEvent
    from nonebot.adapters.onebot.v11.event import Sender

    return PrivateMessageEvent(
        time=0,
        self_id="10000",
        post_type="message",
        sub_type="friend",
        user_id=user_id,
        message_type="private",
        message_id=1,
        message=Message(text),
        original_message=Message(text),
        raw_message=text,
        font=0,
        sender=Sender(user_id=user_id, nickname="u"),
    )


def group_event(user_id: int, text: str):
    from nonebot.adapters.onebot.v11 import GroupMessageEvent, Message
    from nonebot.adapters.onebot.v11.event import Sender

    return GroupMessageEvent(
        time=0,
        self_id="10000",
        post_type="message",
        sub_type="normal",
        user_id=user_id,
        message_type="group",
        message_id=2,
        message=Message(text),
        original_message=Message(text),
        raw_message=text,
        font=0,
        sender=Sender(user_id=user_id, nickname="u"),
        group_id=9,
    )
