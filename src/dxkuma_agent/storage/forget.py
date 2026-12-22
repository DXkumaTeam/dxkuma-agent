"""会话遗忘版本：原子递增与受保护事务内的版本锁。"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import chat_forget as cf_t


class ForgetVersionMismatch(RuntimeError):
    """旧输入的遗忘版本已过期，禁止再产生新的持久化副作用。"""


def check_forget_version(current: int, expected: int | None) -> None:
    if expected is not None and current != expected:
        raise ForgetVersionMismatch(f"expected {expected}, current {current}")


async def read_forget_version(db: Database, chat_id: str) -> int:
    async with db.session() as s:
        return await read_forget_version_in(s, chat_id)


async def read_forget_version_in(session: AsyncSession, chat_id: str) -> int:
    version = (
        await session.execute(select(cf_t.c.version).where(cf_t.c.chat_id == chat_id))
    ).scalar_one_or_none()
    return int(version or 0)


async def bump_forget_version(
    db: Database, session: AsyncSession, chat_id: str
) -> None:
    """原子登记一次遗忘：首次插入 1，并发调用各自递增。"""
    if db.dialect == "sqlite":
        await db.acquire_write_lock(session)
        insert_cls = sqlite_insert
    else:
        insert_cls = pg_insert
    now = datetime.now(UTC)
    stmt = insert_cls(cf_t).values(chat_id=chat_id, version=1, updated_at=now)
    stmt = stmt.on_conflict_do_update(
        index_elements=[cf_t.c.chat_id],
        set_={"version": cf_t.c.version + 1, "updated_at": now},
    )
    await session.execute(stmt)


async def lock_forget_version(db: Database, session: AsyncSession, chat_id: str) -> int:
    """在当前事务内锁住会话遗忘版本行并返回当前版本。

    PostgreSQL 缺少行时先插入 0 并重新加锁，使并发的首次 forget 与恢复
    写入按同一行锁顺序串行；SQLite 先取得写锁后直接读取。
    """
    if db.dialect == "sqlite":
        await db.acquire_write_lock(session)
        return await read_forget_version_in(session, chat_id)
    version = (
        await session.execute(
            select(cf_t.c.version).where(cf_t.c.chat_id == chat_id).with_for_update()
        )
    ).scalar_one_or_none()
    if version is None:
        await session.execute(
            pg_insert(cf_t)
            .values(chat_id=chat_id, version=0, updated_at=datetime.now(UTC))
            .on_conflict_do_nothing(index_elements=[cf_t.c.chat_id])
        )
        version = (
            await session.execute(
                select(cf_t.c.version)
                .where(cf_t.c.chat_id == chat_id)
                .with_for_update()
            )
        ).scalar_one()
    return int(version or 0)
