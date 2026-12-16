"""级一门控：零 LLM，去重/自我/寻址。"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass

from dxkuma_agent.domain import InboundEvent, Scope
from dxkuma_agent.memory.sent_log import SentLog


@dataclass(frozen=True, slots=True)
class GateDecision:
    passed: bool
    reason: str = ""


def called_by_name(text: str, names: Iterable[str]) -> bool:
    """群消息文本里出现任一配置名字（大小写不敏感）即视为被寻址。"""
    folded = text.casefold()
    return any(name.casefold() in folded for name in names)


class MinimalGate:
    def __init__(
        self,
        self_id: str,
        *,
        seen_limit: int = 4096,
        names: Iterable[str] = (),
    ) -> None:
        self._self_id = self_id
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._limit = seen_limit
        self._names = tuple(name.strip() for name in names if name.strip())

    @property
    def self_id(self) -> str:
        return self._self_id

    def _remember(self, message_id: str) -> bool:
        if message_id in self._seen:
            return False
        self._seen[message_id] = None
        if len(self._seen) > self._limit:
            self._seen.popitem(last=False)
        return True

    async def check(self, event: InboundEvent, sent_log: SentLog) -> GateDecision:
        if event.sender_id == self._self_id:
            return GateDecision(False, "self")
        if not self._remember(event.message_id):
            return GateDecision(False, "duplicate")
        if not event.text and not event.segments:
            return GateDecision(False, "empty")
        if event.chat.scope is Scope.PRIVATE:
            return GateDecision(True)
        if any(
            seg.get("type") == "mention"
            and str((seg.get("data") or {}).get("id")) == self._self_id
            for seg in event.segments
        ):
            return GateDecision(True)
        if event.reply_to and await sent_log.by_message(event.reply_to) is not None:
            return GateDecision(True)
        if called_by_name(event.text, self._names):
            return GateDecision(True)
        return GateDecision(False, "unaddressed")
