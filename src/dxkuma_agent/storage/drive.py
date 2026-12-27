"""Drive Tick 状态：冷却、时机覆盖、主动尝试结局。"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import RowMapping, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    check_forget_version,
    lock_forget_version,
    read_forget_version_in,
)
from dxkuma_agent.storage.retention_cleanup import round_origin_visible
from dxkuma_agent.storage.tables import intent as intent_t
from dxkuma_agent.storage.tables import proactive_attempt as att_t
from dxkuma_agent.storage.tables import recall_state as st_t
from dxkuma_agent.storage.tables import reflection_state as refl_t
from dxkuma_agent.storage.upsert import upsert

_TIME_COLUMNS = frozenset(
    {
        "next_due_at",
        "override_until",
        "created_at",
        "updated_at",
        "sent_at",
        "outcome_at",
        "last_run_at",
        "fire_at",
    }
)


def _utc(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    return value


def _aware_row(row: Any) -> Any:
    data = dict(row)
    for key in _TIME_COLUMNS:
        if key in data:
            data[key] = _utc(data[key])
    return data


class SqlDrive:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def _state(self, s, chat_id: str):
        row = (
            (await s.execute(select(st_t).where(st_t.c.chat_id == chat_id)))
            .mappings()
            .first()
        )
        return _aware_row(row) if row is not None else row

    async def _set(self, s, chat_id: str, values: dict) -> None:
        values["updated_at"] = datetime.now(UTC)
        await upsert(s, st_t, {"chat_id": chat_id}, values)

    async def reset(self, chat_id: str, *, now: datetime, base_seconds: float) -> None:
        async with self._db.session() as s:
            await self._set(
                s,
                chat_id,
                {
                    "next_due_at": now + timedelta(seconds=base_seconds),
                    "override_until": None,
                },
            )

    async def partial(
        self,
        chat_id: str,
        *,
        now: datetime,
        base_seconds: float,
        ratio: float,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> None:
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            await self._set(
                s,
                chat_id,
                {"next_due_at": now + timedelta(seconds=base_seconds * ratio)},
            )

    async def defer(self, chat_id: str, *, now: datetime, seconds: float) -> None:
        async with self._db.session() as s:
            await self._set(
                s, chat_id, {"next_due_at": now + timedelta(seconds=seconds)}
            )

    async def arm_override(
        self,
        chat_id: str,
        *,
        now: datetime,
        seconds: float,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> None:
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            await self._set(
                s,
                chat_id,
                {
                    "override_until": now + timedelta(seconds=seconds),
                    "next_due_at": now + timedelta(seconds=seconds),
                },
            )

    async def clear_override(
        self, chat_id: str, *, before: datetime | None = None
    ) -> None:
        async with self._db.session() as s:
            if not await self._state(s, chat_id):
                return
            stmt = st_t.update().where(st_t.c.chat_id == chat_id)
            if before is not None:
                stmt = stmt.where(
                    st_t.c.override_until.is_not(None),
                    st_t.c.override_until <= before,
                )
            await s.execute(
                stmt.values(override_until=None, updated_at=datetime.now(UTC))
            )

    async def due(self, now: datetime) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(st_t)
                        .where(st_t.c.next_due_at <= now)
                        .order_by(st_t.c.next_due_at)
                    )
                )
                .mappings()
                .all()
            )
        return [_aware_row(row) for row in rows]

    async def add_attempt(
        self,
        chat_id: str,
        round_id: str,
        *,
        now: datetime | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> str:
        attempt_id = uuid.uuid4().hex
        async with self._db.transaction() as s:
            await self._db.guard_write(s, guard)
            await s.execute(
                att_t.insert().values(
                    id=attempt_id,
                    chat_id=chat_id,
                    round_id=round_id,
                    sent_at=now or datetime.now(UTC),
                )
            )
        return attempt_id

    async def land_latest(self, chat_id: str, *, now: datetime | None = None) -> bool:
        now = now or datetime.now(UTC)
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(att_t.c.id)
                        .where(att_t.c.chat_id == chat_id)
                        .where(att_t.c.outcome.is_(None))
                        .order_by(att_t.c.sent_at.desc())
                        .limit(1)
                    )
                )
                .mappings()
                .first()
            )
            if row:
                await s.execute(
                    att_t.update()
                    .where(att_t.c.id == row["id"])
                    .values(outcome="landed", outcome_at=now)
                )
                return True
        return False

    async def due_attempts(
        self, now: datetime, *, window_seconds: float
    ) -> list[RowMapping]:
        cutoff = now - timedelta(seconds=window_seconds)
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(att_t)
                        .where(att_t.c.outcome.is_(None))
                        .where(att_t.c.sent_at <= cutoff)
                    )
                )
                .mappings()
                .all()
            )
        return [_aware_row(row) for row in rows]

    async def mark(self, attempt_id: str, outcome: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                update(att_t)
                .where(att_t.c.id == attempt_id)
                .values(outcome=outcome, outcome_at=datetime.now(UTC))
            )

    async def note_intent(
        self,
        chat_id: str,
        content: str,
        *,
        fire_at: datetime | None = None,
        context_mode: bool = False,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        forget_version: int | None = None,
        origin_round_id: str | None = None,
    ) -> str:
        intent_id = uuid.uuid4().hex
        async with self._db.transaction() as s:
            if forget_version is not None:
                check_forget_version(
                    await lock_forget_version(self._db, s, chat_id),
                    forget_version,
                )
            await self._db.guard_write(s, guard)
            await s.execute(
                intent_t.insert().values(
                    id=intent_id,
                    chat_id=chat_id,
                    origin_round_id=origin_round_id,
                    content=content,
                    fire_at=fire_at,
                    context_mode=context_mode,
                )
            )
        return intent_id

    async def current_forget_version(self, chat_id: str) -> int:
        async with self._db.session() as s:
            return await read_forget_version_in(s, chat_id)

    async def due_intents(self, chat_id: str, now: datetime) -> list[dict]:
        async with self._db.session() as s:
            version = await read_forget_version_in(s, chat_id)
            rows = (
                (
                    await s.execute(
                        select(intent_t)
                        .where(intent_t.c.chat_id == chat_id)
                        .where(intent_t.c.state == "pending")
                        .where(round_origin_visible(intent_t.c.origin_round_id))
                        .where(
                            (intent_t.c.fire_at.is_(None)) | (intent_t.c.fire_at <= now)
                        )
                        .order_by(intent_t.c.created_at)
                    )
                )
                .mappings()
                .all()
            )
        return [_aware_row(dict(row, _forget_version=version)) for row in rows]

    async def take_intent(self, intent_id: str) -> None:
        async with self._db.session() as s:
            await s.execute(
                intent_t.update()
                .where(intent_t.c.id == intent_id)
                .values(state="fired")
            )

    async def prune_attempts(self, cutoff: datetime) -> None:
        async with self._db.session() as s:
            await s.execute(
                delete(att_t)
                .where(att_t.c.outcome.is_not(None))
                .where(att_t.c.sent_at < cutoff)
            )

    async def unreflected(self, limit: int = 200) -> list[RowMapping]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(att_t)
                        .where(att_t.c.reflected.is_(False))
                        .where(att_t.c.outcome.is_not(None))
                        .order_by(att_t.c.sent_at)
                        .limit(limit)
                    )
                )
                .mappings()
                .all()
            )
        return [_aware_row(row) for row in rows]

    async def mark_reflected(self, ids: list[str]) -> None:
        if not ids:
            return
        async with self._db.session() as s:
            await s.execute(delete(att_t).where(att_t.c.id.in_(ids)))

    async def last_run(self) -> datetime | None:
        async with self._db.session() as s:
            value = (
                await s.execute(
                    select(refl_t.c.last_run_at).where(refl_t.c.id == "singleton")
                )
            ).scalar_one_or_none()
        return _utc(value) if value is not None else None  # type: ignore[return-value]

    async def set_last_run(self, now: datetime) -> None:
        async with self._db.session() as s:
            exists = (
                await s.execute(select(refl_t.c.id).where(refl_t.c.id == "singleton"))
            ).first()
            if exists:
                await s.execute(
                    refl_t.update()
                    .where(refl_t.c.id == "singleton")
                    .values(last_run_at=now, updated_at=datetime.now(UTC))
                )
            else:
                await s.execute(refl_t.insert().values(id="singleton", last_run_at=now))
