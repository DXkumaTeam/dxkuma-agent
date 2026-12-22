"""收集 SDK 响应里的文本块与 token 用量（含缓存读写拆分）。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

USAGE_KEYS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
)


@dataclass(slots=True)
class Usage:
    input: int = 0
    output: int = 0
    cache_creation: int = 0
    cache_read: int = 0
    occurred_at: datetime | None = None

    @property
    def total(self) -> int:
        return self.input + self.output + self.cache_creation + self.cache_read

    def add(self, other: Usage) -> None:
        self.input += other.input
        self.output += other.output
        self.cache_creation += other.cache_creation
        self.cache_read += other.cache_read


class RunText(str):
    """携带本次调用 token 用量的文本，仍是 str。"""

    tokens: int
    cache_read: int
    cache_creation: int
    occurred_at: datetime | None

    def __new__(
        cls,
        text: str,
        tokens: int = 0,
        *,
        cache_read: int = 0,
        cache_creation: int = 0,
        occurred_at: datetime | None = None,
    ) -> RunText:
        obj = super().__new__(cls, text)
        obj.tokens = tokens
        obj.cache_read = cache_read
        obj.cache_creation = cache_creation
        obj.occurred_at = occurred_at
        return obj


def _int(value: Any) -> int:
    return int(value) if isinstance(value, (int, float)) else 0


def usage_split(message: Any) -> Usage:
    usage = getattr(message, "usage", None) or {}
    return Usage(
        input=_int(usage.get("input_tokens")),
        output=_int(usage.get("output_tokens")),
        cache_creation=_int(usage.get("cache_creation_input_tokens")),
        cache_read=_int(usage.get("cache_read_input_tokens")),
    )


def usage_tokens(message: Any) -> int:
    return usage_split(message).total


async def collect_text(
    messages: AsyncIterator[Any],
    *,
    usage: Usage | None = None,
    clock: Callable[[], datetime] | None = None,
) -> RunText:
    parts: list[str] = []
    totals = usage if usage is not None else Usage()
    async for message in messages:
        split = usage_split(message)
        if clock is not None and (
            split.total or split.cache_read or split.cache_creation
        ):
            totals.occurred_at = clock()
        totals.add(split)
        for block in getattr(message, "content", None) or []:
            text = getattr(block, "text", None)
            if text:
                parts.append(text)
    return RunText(
        "".join(parts),
        totals.total,
        cache_read=totals.cache_read,
        cache_creation=totals.cache_creation,
        occurred_at=totals.occurred_at,
    )
