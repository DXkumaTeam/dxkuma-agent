"""原文分条归档：PG 权威 + checkpoint 向量。"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import RowMapping, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.memory.embedding import Embedder, embed_metered
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import lock_forget_version
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import archive_failure as fail_t
from dxkuma_agent.storage.tables import archive_hold as hold_t
from dxkuma_agent.storage.upsert import upsert


@dataclass(slots=True)
class ArchiveEntry:
    chat_id: str
    role: str
    content: str
    occurred_at: datetime
    sender_id: str | None = None
    round_id: str | None = None
    kind: str = "turn"
    seq: int = 0


def entry_ordinals(entries: list[ArchiveEntry]) -> list[int]:
    """按完整序列计算同一事实的出现序号，避免部分恢复重排身份。"""
    seen: dict[tuple[object, ...], int] = {}
    result: list[int] = []
    for entry in entries:
        if not entry.round_id:
            result.append(0)
            continue
        base = (
            entry.chat_id,
            entry.round_id,
            entry.role,
            entry.kind,
            entry.sender_id or "",
            entry.content,
        )
        ordinal = seen.get(base, 0)
        seen[base] = ordinal + 1
        result.append(ordinal)
    return result


def _entry_ids(
    entries: list[ArchiveEntry], *, ordinals: list[int] | None = None
) -> list[tuple[str, bool]]:
    """为回合归档生成确定性身份；并发恢复同一事实只落一行。"""
    if ordinals is not None and len(ordinals) != len(entries):
        raise ValueError("ordinals 数量必须与 entries 一致")
    computed = entry_ordinals(entries) if ordinals is None else ordinals
    result: list[tuple[str, bool]] = []
    for entry, ordinal in zip(entries, computed, strict=True):
        if not entry.round_id:
            result.append((uuid.uuid4().hex, False))
            continue
        base = (
            entry.chat_id,
            entry.round_id,
            entry.role,
            entry.kind,
            entry.sender_id or "",
            entry.content,
        )
        digest = hashlib.sha256(
            "\x1f".join(str(part) for part in (*base, ordinal)).encode("utf-8")
        ).hexdigest()
        result.append(
            (uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-archive:{digest}").hex, True)
        )
    return result


def archive_entry_ids(
    entries: list[ArchiveEntry], *, ordinals: list[int] | None = None
) -> list[tuple[str, bool]]:
    return _entry_ids(entries, ordinals=ordinals)


def visible(entry, current_chat_id: str, private_owner: str | None) -> bool:
    if entry.chat_id == current_chat_id:
        return True
    return private_owner is not None and entry.sender_id == private_owner


async def bump_hold(s, chat_id: str) -> None:
    """会话恢复活跃：换一个保护版本，旧迁入行从此按 created_at 正常过期。"""
    await upsert(
        s,
        hold_t,
        {"chat_id": chat_id},
        {"version": uuid.uuid4().hex, "updated_at": datetime.now(UTC)},
    )


async def _failure(s, chat_id: str, *, ok: bool, threshold: int) -> bool:
    row = (await s.execute(select(fail_t).where(fail_t.c.chat_id == chat_id))).first()
    if ok:
        await upsert(
            s,
            fail_t,
            {"chat_id": chat_id},
            {"count": 0, "failed": False, "updated_at": datetime.now(UTC)},
        )
        return False
    count = (row.count if row else 0) + 1
    failed = count >= threshold
    await upsert(
        s,
        fail_t,
        {"chat_id": chat_id},
        {"count": count, "failed": failed, "updated_at": datetime.now(UTC)},
    )
    return failed


async def _version_current(
    db: Database, s, chat_id: str, forget_version: int | None
) -> bool:
    if forget_version is None:
        return True
    return await lock_forget_version(db, s, chat_id) == forget_version


async def write_archive(
    db: Database,
    entries: list[ArchiveEntry],
    *,
    vectors: VectorStore | None = None,
    embedder: Embedder | None = None,
    collection: str = "checkpoint",
    threshold: int = 3,
    model: str = "",
    forget_version: int | None = None,
    cost=None,
    guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ordinals: list[int] | None = None,
) -> int:
    if not entries:
        return 0
    chat_id = entries[0].chat_id
    inserted = 0
    try:
        identities = _entry_ids(entries, ordinals=ordinals)
        recorded = [
            (row_id, deterministic, e)
            for (row_id, deterministic), e in zip(identities, entries, strict=True)
        ]
        insert_cls = sqlite_insert if db.dialect == "sqlite" else pg_insert
        ensured = 0
        async with db.session() as s:
            await db.guard_write(s, guard)
            if not await _version_current(db, s, chat_id, forget_version):
                return 0
            for row_id, deterministic, e in recorded:
                stmt = insert_cls(archive_t).values(
                    id=row_id,
                    chat_id=e.chat_id,
                    role=e.role,
                    sender_id=e.sender_id,
                    content=e.content,
                    occurred_at=e.occurred_at,
                    round_id=e.round_id,
                    kind=e.kind,
                    seq=e.seq,
                    embedded=False,
                    embed_model=model,
                )
                if deterministic:
                    stmt = stmt.on_conflict_do_nothing(index_elements=[archive_t.c.id])
                result = cast("CursorResult[Any]", await s.execute(stmt))
                if deterministic or result.rowcount:
                    # 确定性身份冲突说明并发恢复的同一事实已落库。
                    ensured += 1
            await bump_hold(s, chat_id)
        inserted = ensured
        if vectors and embedder:
            vectors_batch = await embed_metered(
                embedder,
                [e.content for e in entries],
                cost=cost,
                chat_id=chat_id,
            )
            if len(vectors_batch) != len(entries):
                raise ValueError(
                    f"embedding 返回 {len(vectors_batch)} 条，期望 {len(entries)} 条"
                )
        else:
            vectors_batch = []
        if vectors and vectors_batch:
            async with db.session() as s:
                await db.guard_write(s, guard)
                if not await _version_current(db, s, chat_id, forget_version):
                    return 0
                for (row_id, _deterministic, e), vector in zip(
                    recorded, vectors_batch, strict=True
                ):
                    await vectors.upsert(
                        collection,
                        row_id,
                        vector,
                        {
                            "kind": "archive",
                            "chat_id": e.chat_id,
                            "role": e.role,
                            "sender_id": e.sender_id,
                            "occurred_at": e.occurred_at.isoformat(),
                            "embed_model": model,
                        },
                    )
                    await s.execute(
                        archive_t.update()
                        .where(archive_t.c.id == row_id)
                        .values(embedded=True)
                    )
        async with db.session() as s:
            await db.guard_write(s, guard)
            if not await _version_current(db, s, chat_id, forget_version):
                return 0
            await _failure(s, chat_id, ok=True, threshold=threshold)
        return len(entries)
    except Exception as exc:
        from dxkuma_agent.runner.transaction import JobInvalidated

        if isinstance(exc, JobInvalidated):
            raise
        async with db.session() as s:
            failed = await _failure(s, chat_id, ok=False, threshold=threshold)
        if failed:
            # 达到阈值后只吞掉异常；返回值仍必须是实际已插入的归档条数，
            # 不能把写入失败的 0 条伪装成成功。
            return inserted
        raise


async def get_archive_entries(
    db: Database, chat_id: str, *, after: str | None = None, limit: int = 100
) -> list[RowMapping]:
    async with db.session() as s:
        q = select(archive_t).where(archive_t.c.chat_id == chat_id)
        if after:
            q = q.where(archive_t.c.id > after)
        rows = (
            (await s.execute(q.order_by(archive_t.c.id).limit(limit))).mappings().all()
        )
    return list(rows)
