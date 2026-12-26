"""sent 表的持久化发件日志。"""

from __future__ import annotations

import asyncio
from typing import Any

from sqlalchemy import RowMapping, delete, select
from sqlalchemy.exc import IntegrityError

from dxkuma_agent.memory.sent_log import DuplicateSend, SentMark, SentRecord
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    ForgetVersionMismatch,
    check_forget_version,
    lock_forget_version,
    read_forget_version,
    read_forget_version_in,
)
from dxkuma_agent.storage.tables import sent


class SqlSentLog:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def check_forget_version(self, chat_id: str, expected: int) -> None:
        """副作用的每个阶段都核对同一遗忘版本，不能仅靠预留或 owner。"""
        check_forget_version(await read_forget_version(self._db, chat_id), expected)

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
        row = sent.insert().values(
            key=key,
            round_id=round_id,
            chat_id=chat_id,
            job_id=job_id,
            content=content,
            expects_reply=expects_reply,
            quote_message_id=quote_message_id,
        )
        try:
            async with self._db.session() as s:
                if guard is not None:
                    await guard(s)
                if forget_version is not None:
                    current = await lock_forget_version(self._db, s, chat_id)
                    # 预留失败必须显式失败，不能返回一个看似正常但未落库的记录。
                    check_forget_version(current, forget_version)
                await s.execute(row)
        except IntegrityError as exc:
            raise DuplicateSend(key) from exc
        if forget_version is not None:
            try:
                await self.check_forget_version(chat_id, forget_version)
            except ForgetVersionMismatch:
                # 提交后到返回前也可能完成 /forget；核对同一版本后再交给上层。
                await self.release(key)
                raise
        return SentRecord(
            key=key,
            round_id=round_id,
            chat_id=chat_id,
            message_id=None,
            content=content,
            expects_reply=expects_reply,
            quote_message_id=quote_message_id,
            job_id=job_id,
        )

    async def commit(
        self,
        key: str,
        message_id: str | None,
        *,
        forget_version: int | None = None,
        guard: Any | None = None,
    ) -> None:
        async with self._db.session() as s:
            if guard is not None:
                await guard(s)
            if forget_version is not None:
                chat_id = (
                    await s.execute(select(sent.c.chat_id).where(sent.c.key == key))
                ).scalar_one_or_none()
                if chat_id is None:
                    return
                if await read_forget_version_in(s, chat_id) != forget_version:
                    return
            await s.execute(
                sent.update()
                .where(sent.c.key == key)
                .values(message_id=message_id, delivered=True)
            )

    async def release(self, key: str) -> None:
        async with self._db.session() as s:
            await s.execute(delete(sent).where(sent.c.key == key))

    async def by_round(self, round_id: str) -> list[SentRecord]:
        async with self._db.session() as s:
            rows = (
                await s.execute(select(sent).where(sent.c.round_id == round_id))
            ).mappings()
            return [self._record(r) for r in rows]

    async def by_job(self, job_id: str) -> list[SentRecord]:
        async with self._db.session() as s:
            rows = (
                await s.execute(select(sent).where(sent.c.job_id == job_id))
            ).mappings()
            return [self._record(r) for r in rows]

    async def legacy_by_chat(self, chat_id: str) -> list[SentRecord]:
        async with self._db.session() as s:
            rows = (
                await s.execute(
                    select(sent)
                    .where(sent.c.chat_id == chat_id)
                    .where(sent.c.job_id.is_(None))
                )
            ).mappings()
            return [self._record(r) for r in rows]

    async def legacy_marks_by_chat(self, chat_id: str) -> list[SentMark]:
        marks: list[SentMark] = []
        after: str | None = None
        while True:
            page = await self.legacy_mark_page(chat_id, after_key=after, limit=512)
            if not page:
                return marks
            marks.extend(page)
            after = page[-1].key
            await asyncio.sleep(0)

    async def legacy_mark_page(
        self,
        chat_id: str,
        *,
        after_key: str | None = None,
        limit: int = 512,
    ) -> list[SentMark]:
        stmt = (
            select(
                sent.c.key,
                sent.c.round_id,
                sent.c.message_id,
                sent.c.delivered,
            )
            .where(sent.c.chat_id == chat_id)
            .where(sent.c.job_id.is_(None))
        )
        if after_key is not None:
            stmt = stmt.where(sent.c.key > after_key)
        stmt = stmt.order_by(sent.c.key).limit(limit)
        async with self._db.session() as s:
            rows = (await s.execute(stmt)).mappings().all()
        return [
            SentMark(
                key=r["key"],
                round_id=r["round_id"],
                confirmed=bool(r["delivered"]) or r["message_id"] is not None,
            )
            for r in rows
        ]

    async def latest_message(self, chat_id: str) -> str | None:
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(sent.c.message_id)
                    .where(sent.c.chat_id == chat_id)
                    .where(sent.c.message_id.is_not(None))
                    .order_by(sent.c.created_at.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
        return row

    async def by_message(self, message_id: str) -> SentRecord | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(sent).where(sent.c.message_id == message_id)))
                .mappings()
                .first()
            )
            return self._record(row) if row else None

    async def by_key(self, key: str) -> SentRecord | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(sent).where(sent.c.key == key)))
                .mappings()
                .first()
            )
            return self._record(row) if row else None

    async def mark_recalled(self, key: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                sent.update().where(sent.c.key == key).values(recalled=True)
            )

    async def update_content(self, key: str, content: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                sent.update().where(sent.c.key == key).values(content=content)
            )

    async def bump_edit(self, key: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                sent.update()
                .where(sent.c.key == key)
                .values(edit_count=sent.c.edit_count + 1)
            )

    @staticmethod
    def _record(row: RowMapping) -> SentRecord:
        return SentRecord(
            key=row["key"],
            round_id=row["round_id"],
            chat_id=row["chat_id"],
            message_id=row["message_id"],
            content=row["content"],
            expects_reply=row["expects_reply"],
            quote_message_id=row.get("quote_message_id"),
            sent_at=row["created_at"],
            recalled=bool(row["recalled"]),
            edit_count=int(row["edit_count"]),
            job_id=row.get("job_id"),
            delivered=bool(row.get("delivered", False)),
        )
