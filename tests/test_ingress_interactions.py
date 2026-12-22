import pytest

from dxkuma_agent.adapters import interactions
from dxkuma_agent.adapters.interactions import (
    REGISTRY,
    InteractionRegistry,
    to_interaction,
)
from dxkuma_agent.domain import Scope

SELF = "10000"


def test_registry_render_duplicate_unknown() -> None:
    registry = InteractionRegistry()
    registry.register("wave", lambda payload: f"[挥手 {payload.get('n')}]")
    assert registry.render("wave", {"n": 2}) == "[挥手 2]"
    assert registry.render("nope", {}) is None
    with pytest.raises(ValueError, match="重复"):
        registry.register("wave", lambda _payload: "x")


def test_poke_self_reports_target_is_self() -> None:
    ev = to_interaction(
        {
            "notice_type": "notify",
            "group_id": "g1",
            "user_id": "u1",
            "data": {"sub_type": "poke", "target_id": SELF},
        },
        SELF,
    )
    assert ev is not None
    assert ev.kind == "poke"
    assert ev.target_is_self
    assert not ev.wakes
    assert str(ev.chat) == "onebot12:group:g1"
    assert REGISTRY.render(ev.kind, ev.payload) == "[戳一戳]"


def test_poke_other_is_not_self() -> None:
    ev = to_interaction(
        {
            "notice_type": "notify",
            "user_id": "u1",
            "data": {"sub_type": "poke", "target_id": "u2"},
        },
        SELF,
    )
    assert ev is not None
    assert not ev.target_is_self
    assert ev.chat.scope is Scope.PRIVATE
    assert str(ev.chat) == "onebot12:private:u1"


def test_reaction_payload_and_removal() -> None:
    ev = to_interaction(
        {
            "notice_type": "group_msg_emoji_like",
            "group_id": "g1",
            "user_id": "u1",
            "data": {"message_id": "m1", "emoji_id": "66", "is_add": True},
        },
        SELF,
    )
    assert ev is not None
    assert ev.kind == "reaction"
    assert ev.target_id == "m1"
    assert ev.payload["emoji"] == "66"
    assert REGISTRY.render(ev.kind, ev.payload) == "[表情回应]"
    assert REGISTRY.render(ev.kind, {"is_add": False}) is None


def test_unknown_or_actorless_is_none() -> None:
    assert to_interaction({"notice_type": "notify", "data": {}}, SELF) is None
    assert (
        to_interaction({"notice_type": "group_upload", "user_id": "u1"}, SELF) is None
    )
    assert interactions.REGISTRY.render("group_upload", {}) is None


def test_is_bot_reported() -> None:
    ev = to_interaction(
        {
            "notice_type": "notify",
            "user_id": "u1",
            "sender": {"is_bot": True},
            "data": {"sub_type": "poke", "target_id": SELF},
        },
        SELF,
    )
    assert ev is not None and ev.is_bot
    ev = to_interaction(
        {"notice_type": "notify", "user_id": "u1", "data": {"sub_type": "poke"}},
        SELF,
    )
    assert ev is not None and not ev.is_bot
