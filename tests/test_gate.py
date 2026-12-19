from typing import Any

import pytest

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.gating.minimal import MinimalGate
from dxkuma_agent.memory.sent_log import InMemorySentLog

SELF = "bot"
GROUP = ChatKey("onebot11", Scope.GROUP, "1")
PRIVATE = ChatKey("onebot11", Scope.PRIVATE, "2")


def ev(**kw: Any) -> InboundEvent:
    base: dict[str, Any] = dict(
        message_id="m1",
        chat=GROUP,
        sender_id="u1",
        sender_name="u",
        text="hi",
        segments=[{"type": "text", "data": {"text": "hi"}}],
    )
    base.update(kw)
    return InboundEvent(**base)


def gate() -> MinimalGate:
    return MinimalGate(SELF)


async def test_self_message_blocked() -> None:
    d = await gate().check(ev(sender_id=SELF), InMemorySentLog())
    assert not d.passed and d.reason == "self"


async def test_duplicate_blocked() -> None:
    g = gate()
    log = InMemorySentLog()
    await g.check(ev(), log)
    d = await g.check(ev(text="again"), log)
    assert not d.passed and d.reason == "duplicate"


async def test_empty_blocked() -> None:
    d = await gate().check(ev(text="", segments=[]), InMemorySentLog())
    assert not d.passed and d.reason == "empty"


async def test_private_passes() -> None:
    d = await gate().check(ev(chat=PRIVATE), InMemorySentLog())
    assert d.passed


async def test_group_mention_passes() -> None:
    e = ev(
        text="",
        segments=[{"type": "mention", "data": {"id": SELF}}, {"type": "text"}],
    )
    assert (await gate().check(e, InMemorySentLog())).passed


async def test_group_reply_to_sent_passes() -> None:
    log = InMemorySentLog()
    await log.reserve("k", round_id="r", chat_id=str(GROUP), content="q")
    await log.commit("k", "m9")
    e = ev(reply_to="m9")
    assert (await gate().check(e, log)).passed


async def test_group_unaddressed_blocked() -> None:
    d = await gate().check(ev(), InMemorySentLog())
    assert not d.passed and d.reason == "unaddressed"


async def test_group_name_in_text_passes() -> None:
    g = MinimalGate(SELF, names=("迪拉熊",))
    e = ev(text="迪拉熊在干什么", segments=[{"type": "text"}])
    assert (await g.check(e, InMemorySentLog())).passed


async def test_group_name_match_is_casefolded_and_trimmed() -> None:
    g = MinimalGate(SELF, names=("  DilaBear ", ""))
    e = ev(text="dilabear 在吗", segments=[{"type": "text"}])
    assert (await g.check(e, InMemorySentLog())).passed


async def test_group_other_name_still_unaddressed() -> None:
    g = MinimalGate(SELF, names=("迪拉熊",))
    assert (await g.check(ev(text="小熊在吗"), InMemorySentLog())).reason == (
        "unaddressed"
    )


def test_seen_ring_bounded() -> None:
    g = MinimalGate(SELF, seen_limit=2)
    g._remember("a")
    g._remember("b")
    g._remember("c")
    assert list(g._seen) == ["b", "c"]


@pytest.mark.parametrize("mid", ["", "same"])
async def test_seen_by_message_id_only(mid: str) -> None:
    g = gate()
    if not mid:
        return
    log = InMemorySentLog()
    assert (await g.check(ev(message_id=mid, chat=PRIVATE), log)).passed
    assert (await g.check(ev(message_id=mid, chat=PRIVATE), log)).reason == "duplicate"


async def test_same_message_id_in_different_chats_not_duplicate() -> None:
    g = gate()
    log = InMemorySentLog()
    first = ev(
        message_id="same", chat=ChatKey("onebot11", Scope.PRIVATE, "a"), text="hi"
    )
    second = ev(
        message_id="same", chat=ChatKey("onebot11", Scope.PRIVATE, "b"), text="hi"
    )
    assert (await g.check(first, log)).passed
    assert (await g.check(second, log)).passed


async def test_group_reply_to_other_chat_record_not_addressed() -> None:
    log = InMemorySentLog()
    await log.reserve("k", round_id="r", chat_id=str(PRIVATE), content="q")
    await log.commit("k", "m9")
    d = await gate().check(ev(reply_to="m9"), log)
    assert not d.passed and d.reason == "unaddressed"
