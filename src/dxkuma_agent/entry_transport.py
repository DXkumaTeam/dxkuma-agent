"""当前在线 Bot 连接的解析（后台合成事件复用同一连接）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from dxkuma_agent.domain import ChatKey


class TransportRouter:
    """按 chat 记忆最近处理它的 Bot；未记忆时仅当只有一个同平台 Bot 才选。"""

    def __init__(self, connected: Callable[[], Mapping[str, Any]]) -> None:
        self._connected = connected
        self._by_chat: dict[str, str] = {}

    def remember(self, chat: ChatKey, bot: Any) -> None:
        self_id = str(getattr(bot, "self_id", "") or "")
        if self_id:
            self._by_chat[str(chat)] = self_id

    def resolve(self, chat: ChatKey) -> Any:
        if chat.platform != "onebot12":
            return None
        bots = self._connected()
        remembered = self._by_chat.get(str(chat))
        if remembered and remembered in bots:
            return bots[remembered]
        candidates = [
            bot
            for bot in bots.values()
            if getattr(getattr(bot, "adapter", None), "get_name", lambda: "")()
            == "OneBot V11"
        ]
        return candidates[0] if len(candidates) == 1 else None
