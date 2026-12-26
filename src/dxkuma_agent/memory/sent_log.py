"""发件日志：句柄映射 + at-most-once 预留。"""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol


class DuplicateSend(RuntimeError):
    pass


# 历史（无 job_id）发送按稳定作业 ID 枚举序号识别，支持 0..1,048,575。
LEGACY_INDEX_SEARCH_CAP = (1 << 20) - 1


def idempotency_key(chat_id: str, round_id: str, index: int) -> str:
    return hashlib.sha256(f"{chat_id}|{round_id}|{index}".encode()).hexdigest()[:32]


def is_ordinary_legacy_key(
    chat_id: str, round_id: str, key: str, *, max_sends: int = 4
) -> bool:
    """旧版发送行是否可由自身 round_id 解释为普通回合发送。

    发送失败会释放预算但不回退序号，因此除正常预算内的序号外再保留一位余量。
    """
    limit = max(max_sends, 1) + 2
    return any(
        key == idempotency_key(chat_id, round_id, index) for index in range(limit)
    )


def classify_legacy_mark(
    chat_id: str, job_ids: set[str], round_id: str, key: str, *, max_sends: int = 4
) -> str:
    """按统一归属规则给旧版发送行分类：direct、ordinary 或 candidate。"""
    if round_id in job_ids:
        return "direct"
    if is_ordinary_legacy_key(chat_id, round_id, key, max_sends=max_sends):
        return "ordinary"
    return "candidate"


async def match_legacy_keys(
    chat_id: str,
    job_id: str,
    wanted: set[str],
    *,
    cap: int = LEGACY_INDEX_SEARCH_CAP,
    chunk: int = 4096,
) -> set[str]:
    """按稳定作业 ID 枚举序号，从 wanted 中取出并返回命中的旧发送键。"""
    matched: set[str] = set()
    if not wanted:
        return matched
    step = max(1, chunk)
    for index in range(cap + 1):
        key = idempotency_key(chat_id, job_id, index)
        if key in wanted:
            wanted.discard(key)
            matched.add(key)
            if not wanted:
                break
        if index % step == step - 1:
            await asyncio.sleep(0)
    return matched


@dataclass(slots=True)
class SentRecord:
    key: str
    round_id: str
    chat_id: str
    message_id: str | None
    content: str
    expects_reply: bool = False
    quote_message_id: str | None = None
    sent_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    recalled: bool = False
    edit_count: int = 0
    job_id: str | None = None
    delivered: bool = False

    @property
    def confirmed(self) -> bool:
        return self.delivered or self.message_id is not None


@dataclass(slots=True, frozen=True)
class SentMark:
    key: str
    round_id: str
    confirmed: bool


class SentLog(Protocol):
    async def reserve(
        self,
        key: str,
        *,
        round_id: str,
        chat_id: str,
        content: str,
        expects_reply: bool = False,
        quote_message_id: str | None = None,
        job_id: str | None = None,
        forget_version: int | None = None,
        guard: Any | None = None,
    ) -> SentRecord: ...

    async def commit(
        self,
        key: str,
        message_id: str | None,
        *,
        forget_version: int | None = None,
        guard: Any | None = None,
    ) -> None: ...

    async def release(self, key: str) -> None: ...

    async def by_round(self, round_id: str) -> list[SentRecord]: ...

    async def by_job(self, job_id: str) -> list[SentRecord]: ...

    async def legacy_by_chat(self, chat_id: str) -> list[SentRecord]: ...

    async def legacy_marks_by_chat(self, chat_id: str) -> list[SentMark]: ...

    async def legacy_mark_page(
        self,
        chat_id: str,
        *,
        after_key: str | None = None,
        limit: int = 512,
    ) -> list[SentMark]: ...

    async def by_message(self, message_id: str) -> SentRecord | None: ...

    async def by_key(self, key: str) -> SentRecord | None: ...

    async def mark_recalled(self, key: str) -> None: ...

    async def update_content(self, key: str, content: str) -> None: ...

    async def bump_edit(self, key: str) -> None: ...

    async def latest_message(self, chat_id: str) -> str | None: ...


class InMemorySentLog:
    """崩溃时预留保留 = 视为已发；已知失败才 release。"""

    def __init__(self) -> None:
        self._rows: dict[str, SentRecord] = {}

    async def reserve(
        self,
        key: str,
        *,
        round_id: str,
        chat_id: str,
        content: str,
        expects_reply: bool = False,
        quote_message_id: str | None = None,
        job_id: str | None = None,
        forget_version: int | None = None,
        guard: Any | None = None,
    ) -> SentRecord:
        if guard is not None:
            await guard(None)
        if key in self._rows:
            raise DuplicateSend(key)
        rec = SentRecord(
            key=key,
            round_id=round_id,
            chat_id=chat_id,
            message_id=None,
            content=content,
            expects_reply=expects_reply,
            quote_message_id=quote_message_id,
            job_id=job_id,
        )
        self._rows[key] = rec
        return rec

    async def commit(
        self,
        key: str,
        message_id: str | None,
        *,
        forget_version: int | None = None,
        guard: Any | None = None,
    ) -> None:
        if guard is not None:
            await guard(None)
        self._rows[key].message_id = message_id
        self._rows[key].delivered = True

    async def release(self, key: str) -> None:
        self._rows.pop(key, None)

    async def by_round(self, round_id: str) -> list[SentRecord]:
        return [r for r in self._rows.values() if r.round_id == round_id]

    async def by_job(self, job_id: str) -> list[SentRecord]:
        return [r for r in self._rows.values() if r.job_id == job_id]

    async def legacy_by_chat(self, chat_id: str) -> list[SentRecord]:
        return [
            r for r in self._rows.values() if r.chat_id == chat_id and r.job_id is None
        ]

    async def legacy_marks_by_chat(self, chat_id: str) -> list[SentMark]:
        marks = []
        after: str | None = None
        while True:
            page = await self.legacy_mark_page(chat_id, after_key=after, limit=512)
            if not page:
                return marks
            marks.extend(page)
            after = page[-1].key

    async def legacy_mark_page(
        self,
        chat_id: str,
        *,
        after_key: str | None = None,
        limit: int = 512,
    ) -> list[SentMark]:
        marks = sorted(
            (
                SentMark(key=r.key, round_id=r.round_id, confirmed=r.confirmed)
                for r in self._rows.values()
                if r.chat_id == chat_id and r.job_id is None
            ),
            key=lambda mark: mark.key,
        )
        if after_key is not None:
            marks = [mark for mark in marks if mark.key > after_key]
        return marks[:limit]

    async def by_message(self, message_id: str) -> SentRecord | None:
        return next(
            (r for r in self._rows.values() if r.message_id == message_id), None
        )

    async def by_key(self, key: str) -> SentRecord | None:
        return self._rows.get(key)

    async def mark_recalled(self, key: str) -> None:
        self._rows[key].recalled = True

    async def update_content(self, key: str, content: str) -> None:
        self._rows[key].content = content

    async def bump_edit(self, key: str) -> None:
        self._rows[key].edit_count += 1

    async def latest_message(self, chat_id: str) -> str | None:
        for rec in reversed(list(self._rows.values())):
            if rec.chat_id == chat_id and rec.message_id is not None:
                return rec.message_id
        return None
