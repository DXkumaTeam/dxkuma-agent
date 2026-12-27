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
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import pending_cost_conflict as conflict_t


class DelegateGeneration(TypedDict):
    task_id: str
    amount: float
    tokens: int
    cache_read: int
    cache_creation: int


class LegacyDispute(TypedDict):
    task_id: str
    chat_id: str | None
    charge_key: str
    event_keys: list[str]
    whole_charge: bool
    pending: list[int] | None
    reason: str
    paid_tokens: int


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


def cost_event_id(task_id: str | None, cost_key: str | None) -> str:
    """确定性成本行主键；台账与追加入口共用同一身份。"""
    return _cost_id(task_id, cost_key)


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
        charge_key: str | None = None,
        occurred_at: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        token_count = max(0, tokens)
        input_count = max(0, input_tokens)
        cache_read_count = max(0, cache_read)
        cache_creation_count = max(0, cache_creation)
        resolved_charge = charge_key
        if resolved_charge is None and pool == "delegate":
            if cost_key == "base":
                resolved_charge = "base"
            elif cost_key:
                resolved_charge = cost_key.split(":", 1)[0]
            elif task_id:
                resolved_charge = "base"
        values = {
            "id": _cost_id(task_id, cost_key),
            "pool": pool,
            "amount": amount,
            "tokens": token_count,
            "input_tokens": input_count,
            "cache_read_tokens": cache_read_count,
            "cache_creation_tokens": cache_creation_count,
            "chat_id": chat_id,
            "task_id": task_id,
            "charge_key": resolved_charge,
        }
        if occurred_at is not None:
            values["created_at"] = _utc(occurred_at)
        stmt = cost_t.insert().values(**values)
        deterministic = bool(task_id and cost_key)
        if deterministic:
            insert_cls = sqlite_insert if self._db.dialect == "sqlite" else pg_insert
            # 已入账的事件身份不可变：冲突时保留首条记录，并校验重放负载。
            stmt = (
                insert_cls(cost_t)
                .values(**values)
                .on_conflict_do_nothing(index_elements=[cost_t.c.id])
            )

        async def apply(s: AsyncSession) -> None:
            await s.execute(stmt)
            if not deterministic:
                return
            row = (
                (await s.execute(select(cost_t).where(cost_t.c.id == values["id"])))
                .mappings()
                .one()
            )
            expected_amount = float(amount)
            expected_date = _utc(occurred_at) if occurred_at is not None else None
            mismatch = (
                row["pool"] != pool
                or float(row["amount"]) != expected_amount
                or int(row["tokens"]) != token_count
                or int(row["input_tokens"]) != input_count
                or int(row["cache_read_tokens"]) != cache_read_count
                or int(row["cache_creation_tokens"]) != cache_creation_count
                or row["chat_id"] != chat_id
                or row["task_id"] != task_id
            )
            if not mismatch and expected_date is not None:
                stored = row["created_at"]
                if not isinstance(stored, datetime) or _utc(stored) != expected_date:
                    mismatch = True
            if mismatch:
                raise RuntimeError(
                    f"cost event identity conflict: {task_id}/{cost_key}"
                )

        if session is not None:
            await apply(session)
            return
        async with self._db.session() as s:
            await apply(s)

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

    async def legacy_disputes(
        self, *, chat_id: str | None = None
    ) -> list[LegacyDispute]:
        """历史余额不可核销的争议记录，供 /cost 与结算方识别可信度。"""
        query = (
            select(
                conflict_t.c.task_id,
                conflict_t.c.charge_key,
                conflict_t.c.event_key,
                conflict_t.c.detail,
                pending_t.c.tokens.label("pending_tokens"),
                pending_t.c.cache_read.label("pending_read"),
                pending_t.c.cache_creation.label("pending_creation"),
                delegate_t.c.chat_id.label("chat_id"),
            )
            .select_from(
                conflict_t.outerjoin(
                    pending_t,
                    (pending_t.c.task_id == conflict_t.c.task_id)
                    & (pending_t.c.charge_key == conflict_t.c.charge_key),
                ).outerjoin(delegate_t, delegate_t.c.id == conflict_t.c.task_id)
            )
            .where(
                conflict_t.c.kind.in_(
                    ("legacy_balance_unverifiable", "event_identity_conflict")
                )
            )
            .order_by(
                conflict_t.c.created_at, conflict_t.c.task_id, conflict_t.c.charge_key
            )
        )
        if chat_id is not None:
            query = query.where(delegate_t.c.chat_id == chat_id)
        grouped: dict[tuple[str, str], LegacyDispute] = {}
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        for row in rows:
            key = (str(row["task_id"]), str(row["charge_key"]))
            item = grouped.get(key)
            if item is None:
                detail = row["detail"]
                reason = ""
                paid_tokens = 0
                if isinstance(detail, dict):
                    reason = str(detail.get("reason") or "")
                    paid = detail.get("paid_costs")
                    if isinstance(paid, list):
                        paid_tokens = sum(
                            int(part.get("tokens") or 0)
                            for part in paid
                            if isinstance(part, dict)
                        )
                pending = None
                if row["pending_tokens"] is not None:
                    pending = [
                        int(row["pending_tokens"] or 0),
                        int(row["pending_read"] or 0),
                        int(row["pending_creation"] or 0),
                    ]
                item: LegacyDispute = {
                    "task_id": key[0],
                    "chat_id": str(row["chat_id"]) if row["chat_id"] else None,
                    "charge_key": key[1],
                    "event_keys": [],
                    "whole_charge": False,
                    "pending": pending,
                    "reason": reason,
                    "paid_tokens": paid_tokens,
                }
                grouped[key] = item
            event_key = row["event_key"]
            if event_key is None:
                item["whole_charge"] = True
            elif str(event_key) not in item["event_keys"]:
                item["event_keys"].append(str(event_key))
        return list(grouped.values())

    async def over(self, pool: str, cap: int) -> bool:
        return cap > 0 and await self.weighted(pool) >= cap
