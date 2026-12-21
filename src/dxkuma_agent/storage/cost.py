"""成本池记账（按次计数，日/月窗口）。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import TypedDict

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import cost as cost_t


class DelegateGeneration(TypedDict):
    task_id: str
    amount: float
    tokens: int
    cache_read: int
    cache_creation: int


POOLS = (
    "reply",
    "proactive",
    "reflection",
    "multimodal",
    "embedding",
    "delegate",
    "tts",
)


def _window_start(days: float) -> datetime:
    """日窗口按本地时区自然日起点，其他窗口按滚动天数。"""
    now = datetime.now(UTC)
    if days == 1.0:
        local = now.astimezone()
        return local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(UTC)
    return now - timedelta(days=days)


class SqlCost:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def add(
        self,
        pool: str,
        *,
        amount: float = 1.0,
        tokens: int = 0,
        input_tokens: int = 0,
        cache_read: int = 0,
        cache_creation: int = 0,
        chat_id: str = "",
        task_id: str | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        values = {
            "id": uuid.uuid4().hex,
            "pool": pool,
            "amount": amount,
            "tokens": max(0, tokens),
            "input_tokens": max(0, input_tokens),
            "cache_read_tokens": max(0, cache_read),
            "cache_creation_tokens": max(0, cache_creation),
            "chat_id": chat_id,
            "task_id": task_id,
        }
        if session is not None:
            await session.execute(cost_t.insert().values(**values))
            return
        async with self._db.session() as s:
            await s.execute(cost_t.insert().values(**values))

    async def used(self, pool: str, *, days: float = 1.0) -> float:
        since = _window_start(days)
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(func.coalesce(func.sum(cost_t.c.amount), 0.0))
                    .where(cost_t.c.pool == pool)
                    .where(cost_t.c.created_at >= since)
                )
            ).scalar_one()
        return float(value)

    async def used_tokens(self, pool: str, *, days: float = 1.0) -> int:
        since = _window_start(days)
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(func.coalesce(func.sum(cost_t.c.tokens), 0.0))
                    .where(cost_t.c.pool == pool)
                    .where(cost_t.c.created_at >= since)
                )
            ).scalar_one()
        return int(value)

    async def weighted(self, pool: str, *, days: float = 1.0) -> float:
        """上限口径：1 次 = 1 点，1k tokens = 1 点。"""
        return (
            await self.used(pool, days=days)
            + await self.used_tokens(pool, days=days) / 1000
        )

    async def summary(self, *, days: float = 1.0) -> dict[str, float]:
        return {pool: await self.used(pool, days=days) for pool in POOLS}

    async def token_summary(self, *, days: float = 1.0) -> dict[str, int]:
        return {pool: await self.used_tokens(pool, days=days) for pool in POOLS}

    async def cache_summary(self, *, days: float = 1.0) -> tuple[int, int, int]:
        """近窗口 (未缓存输入, cache 读, cache 写) tokens。"""
        since = _window_start(days)
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(
                        func.coalesce(func.sum(cost_t.c.input_tokens), 0),
                        func.coalesce(func.sum(cost_t.c.cache_read_tokens), 0),
                        func.coalesce(func.sum(cost_t.c.cache_creation_tokens), 0),
                    ).where(cost_t.c.created_at >= since)
                )
            ).one()
        return int(row[0]), int(row[1]), int(row[2])

    async def delegate_generations(
        self,
        *,
        days: float = 1.0,
        limit: int | None = None,
        chat_id: str | None = None,
    ) -> list[DelegateGeneration]:
        """近窗口按执行代次聚合的委托用量，供 /cost 展示代次维度。"""
        since = _window_start(days)
        query = (
            select(
                cost_t.c.task_id,
                func.coalesce(func.sum(cost_t.c.amount), 0.0),
                func.coalesce(func.sum(cost_t.c.tokens), 0),
                func.coalesce(func.sum(cost_t.c.cache_read_tokens), 0),
                func.coalesce(func.sum(cost_t.c.cache_creation_tokens), 0),
                func.max(cost_t.c.created_at).label("last_at"),
            )
            .where(cost_t.c.pool == "delegate")
            .where(cost_t.c.task_id.is_not(None))
            .where(cost_t.c.created_at >= since)
        )
        if chat_id is not None:
            query = query.where(cost_t.c.chat_id == chat_id)
        query = query.group_by(cost_t.c.task_id).order_by(
            func.max(cost_t.c.created_at).desc()
        )
        if limit is not None:
            query = query.limit(max(1, limit))
        async with self._db.session() as s:
            rows = (await s.execute(query)).all()
        return [
            {
                "task_id": str(row[0]),
                "amount": float(row[1]),
                "tokens": int(row[2]),
                "cache_read": int(row[3]),
                "cache_creation": int(row[4]),
            }
            for row in rows
        ]

    async def over(self, pool: str, cap: int) -> bool:
        return cap > 0 and await self.weighted(pool) >= cap
