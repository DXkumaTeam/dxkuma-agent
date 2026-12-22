"""入站交互原语 registry：适配器判定 target_is_self，registry 负责渲染。

冒号分隔的 kind 是开放的；未注册 kind 由入口丢弃，不触发回合。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from dxkuma_agent.adapters.onebot12 import is_bot
from dxkuma_agent.domain import ChatKey, Scope

PLATFORM = "onebot12"

InteractionRenderer = Callable[[dict[str, Any]], str | None]


@dataclass(slots=True)
class InteractionEvent:
    chat: ChatKey
    kind: str
    actor_id: str
    target_id: str | None
    target_is_self: bool
    payload: dict[str, Any] = field(default_factory=dict)
    is_bot: bool = False
    wakes: bool = True


class InteractionRegistry:
    def __init__(self) -> None:
        self._renderers: dict[str, InteractionRenderer] = {}

    def register(self, kind: str, renderer: InteractionRenderer) -> None:
        if kind in self._renderers:
            raise ValueError(f"重复的交互 kind：{kind}")
        self._renderers[kind] = renderer

    def render(self, kind: str, payload: dict[str, Any]) -> str | None:
        renderer = self._renderers.get(kind)
        return renderer(payload) if renderer is not None else None


REGISTRY = InteractionRegistry()


def to_interaction(raw: dict[str, Any], self_id: str) -> InteractionEvent | None:
    """OneBot notice → 开放交互；不认识返回 None。"""
    actor = str(raw.get("user_id") or "")
    if not actor:
        return None
    notice = raw.get("notice_type")
    data = raw.get("data") or raw
    group_id = raw.get("group_id")
    chat = ChatKey(
        PLATFORM,
        Scope.GROUP if group_id else Scope.PRIVATE,
        str(group_id or actor),
    )
    if notice == "notify" and data.get("sub_type") == "poke":
        target = str(data.get("target_id") or "")
        return InteractionEvent(
            chat=chat,
            kind="poke",
            actor_id=actor,
            target_id=target or None,
            target_is_self=target == str(self_id),
            payload={"target_id": target},
            is_bot=is_bot(raw),
            wakes=False,
        )
    if notice == "group_msg_emoji_like":
        message_id = str(data.get("message_id") or "")
        return InteractionEvent(
            chat=chat,
            kind="reaction",
            actor_id=actor,
            target_id=message_id or None,
            target_is_self=False,
            payload={
                "message_id": message_id,
                "emoji": data.get("emoji_id"),
                "is_add": data.get("is_add"),
            },
            is_bot=is_bot(raw),
        )
    return None


REGISTRY.register("poke", lambda _payload: "[戳一戳]")
REGISTRY.register(
    "reaction",
    lambda payload: None if payload.get("is_add") is False else "[表情回应]",
)
