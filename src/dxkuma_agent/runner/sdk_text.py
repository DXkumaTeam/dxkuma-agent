"""收集 SDK 响应里的文本块与 token 用量（含缓存读写拆分）。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

USAGE_KEYS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
)


@dataclass(slots=True, frozen=True)
class UsageOccurrence:
    """单条消息携带的用量及发生时间，保留跨日归属。"""

    occurred_at: datetime | None
    tokens: int
    cache_read: int = 0
    cache_creation: int = 0


@dataclass(slots=True)
class Usage:
    input: int = 0
    output: int = 0
    cache_creation: int = 0
    cache_read: int = 0
    occurred_at: datetime | None = None
    occurrences: list[UsageOccurrence] = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.input + self.output + self.cache_creation + self.cache_read

    def add(self, other: Usage) -> None:
        self.input += other.input
        self.output += other.output
        self.cache_creation += other.cache_creation
        self.cache_read += other.cache_read
        if other.occurrences:
            self.occurrences.extend(other.occurrences)
        elif other.total or other.cache_read or other.cache_creation:
            self.occurrences.append(
                UsageOccurrence(
                    occurred_at=other.occurred_at,
                    tokens=other.total,
                    cache_read=other.cache_read,
                    cache_creation=other.cache_creation,
                )
            )


class RunText(str):
    """携带本次调用 token 用量的文本，仍是 str。"""

    tokens: int
    cache_read: int
    cache_creation: int
    occurred_at: datetime | None
    occurrences: tuple[UsageOccurrence, ...]

    def __new__(
        cls,
        text: str,
        tokens: int = 0,
        *,
        cache_read: int = 0,
        cache_creation: int = 0,
        occurred_at: datetime | None = None,
        occurrences: tuple[UsageOccurrence, ...] | list[UsageOccurrence] = (),
    ) -> RunText:
        obj = super().__new__(cls, text)
        obj.tokens = tokens
        obj.cache_read = cache_read
        obj.cache_creation = cache_creation
        obj.occurred_at = occurred_at
        obj.occurrences = tuple(occurrences)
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
        if split.total or split.cache_read or split.cache_creation:
            if clock is not None:
                split.occurred_at = clock()
                totals.occurred_at = split.occurred_at
            split.occurrences.append(
                UsageOccurrence(
                    occurred_at=split.occurred_at,
                    tokens=split.total,
                    cache_read=split.cache_read,
                    cache_creation=split.cache_creation,
                )
            )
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
        occurrences=totals.occurrences,
    )
