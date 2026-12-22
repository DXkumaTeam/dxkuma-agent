"""成本池记账（按次计数，日/月窗口）。"""

from __future__ import annotations

import hashlib
import os
import uuid
from datetime import UTC, datetime, time, timedelta
from typing import TypedDict
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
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


def _cost_id(task_id: str | None, cost_key: str | None) -> str:
    if task_id and cost_key:
        return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:{cost_key}").hex
    return uuid.uuid4().hex


def ledger_cost_key(charge_key: str, event_key: str) -> str:
    """台账增量事件映射到稳定的成本行键；base 保留旧确定性键。"""
    if charge_key == "base" and event_key == "base":
        return "base"
    return f"{charge_key}:{event_key}"


def usage_event_key(tokens: int, cache_read: int, cache_creation: int) -> str:
    """未显式给事件身份的调用按用量载荷生成稳定身份，保证重放幂等。"""
    payload = f"{max(0, tokens)}:{max(0, cache_read)}:{max(0, cache_creation)}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _configured_timezone():
    for name in ("DXKUMA_TIMEZONE", "TZ"):
        value = os.environ.get(name)
        if value:
            try:
                return ZoneInfo(value)
            except (ZoneInfoNotFoundError, ValueError) as err:
                raise ValueError(f"无效的 {name} 时区配置：{value}") from err
    return datetime.now(UTC).astimezone().tzinfo


def _window_bounds(days: float) -> tuple[datetime, datetime | None]:
    """自然日窗口按配置时区/进程本地时区计算 [今日 00:00, 明日 00:00)。

    日窗口上界不越过当前时刻，同一天内尚未发生的记录不计入。
    """
    now = datetime.now(UTC)
    if days == 1.0:
        tz = _configured_timezone()
        local = now.astimezone(tz)
        start_local = datetime.combine(local.date(), time.min, tzinfo=tz)
        end_local = datetime.combine(
            local.date() + timedelta(days=1), time.min, tzinfo=tz
        )
        return start_local.astimezone(UTC), min(end_local.astimezone(UTC), now)
    return now - timedelta(days=days), None


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _in_window(column, since: datetime, until: datetime | None):
    clause = column >= since
    return clause if until is None else (clause & (column < until))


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
        cost_key: str | None = None,
        occurred_at: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        values = {
            "id": _cost_id(task_id, cost_key),
            "pool": pool,
            "amount": amount,
            "tokens": max(0, tokens),
            "input_tokens": max(0, input_tokens),
            "cache_read_tokens": max(0, cache_read),
            "cache_creation_tokens": max(0, cache_creation),
            "chat_id": chat_id,
            "task_id": task_id,
        }
        if occurred_at is not None:
            values["created_at"] = _utc(occurred_at)
        stmt = cost_t.insert().values(**values)
        if task_id and cost_key:
            insert_cls = sqlite_insert if self._db.dialect == "sqlite" else pg_insert
            update_values = {key: value for key, value in values.items() if key != "id"}
            stmt = (
                insert_cls(cost_t)
                .values(**values)
                .on_conflict_do_update(index_elements=[cost_t.c.id], set_=update_values)
            )
        if session is not None:
            await session.execute(stmt)
            return
        async with self._db.session() as s:
            await s.execute(stmt)

    async def used(self, pool: str, *, days: float = 1.0) -> float:
        since, until = _window_bounds(days)
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(func.coalesce(func.sum(cost_t.c.amount), 0.0))
                    .where(cost_t.c.pool == pool)
                    .where(_in_window(cost_t.c.created_at, since, until))
                )
            ).scalar_one()
        return float(value)

    async def used_tokens(self, pool: str, *, days: float = 1.0) -> int:
        since, until = _window_bounds(days)
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(func.coalesce(func.sum(cost_t.c.tokens), 0.0))
                    .where(cost_t.c.pool == pool)
                    .where(_in_window(cost_t.c.created_at, since, until))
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
        since, until = _window_bounds(days)
        async with self._db.session() as s:
            row = (
                await s.execute(
                    select(
                        func.coalesce(func.sum(cost_t.c.input_tokens), 0),
                        func.coalesce(func.sum(cost_t.c.cache_read_tokens), 0),
                        func.coalesce(func.sum(cost_t.c.cache_creation_tokens), 0),
                    ).where(_in_window(cost_t.c.created_at, since, until))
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
        since, until = _window_bounds(days)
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
            .where(_in_window(cost_t.c.created_at, since, until))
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
