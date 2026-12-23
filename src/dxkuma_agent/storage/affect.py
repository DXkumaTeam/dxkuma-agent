"""情感态读写：单事务，慢层按作用域。"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.memory.affect import (
    DEFAULT_PARAMS,
    AffectParams,
    AffectState,
    FastRates,
    circadian_nudge,
    dampen,
    is_repeat,
    update_fast,
    update_slow_group,
    update_slow_user,
    with_rates,
)
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import affect_fast as fast_t
from dxkuma_agent.storage.tables import affect_slow as slow_t
from dxkuma_agent.storage.upsert import upsert


def _aware(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


@asynccontextmanager
async def _scope(
    db: Database, session: AsyncSession | None
) -> AsyncGenerator[AsyncSession]:
    if session is not None:
        yield session
        return
    async with db.session() as own:
        yield own


class SqlAffect:
    def __init__(self, db: Database, *, params: AffectParams = DEFAULT_PARAMS) -> None:
        self._db = db
        self._params = params

    async def _fast(
        self, s, chat_id: str
    ) -> tuple[AffectState, str | None, datetime | None]:
        row = (
            (await s.execute(select(fast_t).where(fast_t.c.chat_id == chat_id)))
            .mappings()
            .first()
        )
        if row is None:
            return AffectState(), None, None
        return (
            AffectState(row["valence"], row["energy"], row["dominance"]),
            row.get("last_stimulus_label"),
            _aware(row.get("last_stimulus_at")),
        )

    async def _slow(self, s, subject_kind: str, subject_id: str) -> AffectState:
        row = (
            (
                await s.execute(
                    select(slow_t)
                    .where(slow_t.c.subject_kind == subject_kind)
                    .where(slow_t.c.subject_id == subject_id)
                    .limit(1)
                )
            )
            .mappings()
            .first()
        )
        return (
            AffectState(row["valence"], row["energy"], row["dominance"])
            if row
            else AffectState()
        )

    async def _write_fast(
        self, s, chat_id: str, st: AffectState, label: str | None = None
    ) -> None:
        values = {
            "valence": st.valence,
            "energy": st.energy,
            "dominance": st.dominance,
            "updated_at": datetime.now(UTC),
        }
        if label is not None:
            values["last_stimulus_label"] = label
            values["last_stimulus_at"] = datetime.now(UTC)
        await upsert(s, fast_t, {"chat_id": chat_id}, values)

    async def _write_slow(
        self, s, subject_kind: str, subject_id: str, st: AffectState
    ) -> None:
        exists = (
            await s.execute(
                select(slow_t.c.id)
                .where(slow_t.c.subject_kind == subject_kind)
                .where(slow_t.c.subject_id == subject_id)
                .limit(1)
            )
        ).first()
        if exists:
            await s.execute(
                slow_t.update()
                .where(slow_t.c.id == exists[0])
                .values(
                    valence=st.valence,
                    energy=st.energy,
                    dominance=st.dominance,
                    updated_at=datetime.now(UTC),
                )
            )
        else:
            import uuid

            await s.execute(
                slow_t.insert().values(
                    id=uuid.uuid4().hex,
                    subject_id=subject_id,
                    subject_kind=subject_kind,
                    valence=st.valence,
                    energy=st.energy,
                    dominance=st.dominance,
                )
            )

    async def apply_polarity(
        self,
        chat_id: str,
        *,
        polarity: float,
        speaker_id: str | None,
        label: str,
        repeat_window_seconds: float = 60.0,
        repeat_factor: float = 0.3,
        polarity_scale: float = 0.3,
        rates: FastRates | None = None,
        slow_rate: float | None = None,
        now: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> AffectState:
        now = now or datetime.now(UTC)
        params = with_rates(self._params, rates)
        rate = slow_rate if slow_rate is not None else params.slow_rate
        async with _scope(self._db, session) as s:
            fast, last_label, last_time = await self._fast(s, chat_id)
            repeat = is_repeat(
                label,
                last_label=last_label,
                last_time=last_time,
                now=now,
                window_seconds=repeat_window_seconds,
            )
            delta = dampen(
                polarity * polarity_scale, repeat=repeat, factor=repeat_factor
            )
            is_group = ChatKey.is_group(chat_id)
            if speaker_id:
                subject = speaker_id
            else:
                try:
                    parsed_chat = ChatKey.parse(chat_id)
                except ValueError:
                    parsed_chat = None
                subject = (
                    parsed_chat.native_id
                    if parsed_chat is not None and parsed_chat.scope is Scope.PRIVATE
                    else chat_id
                )
            slow = (
                await self._slow(s, "group", chat_id)
                if is_group
                else (await self._slow(s, "user", subject))
            )
            updated = update_fast(
                fast,
                slow=slow,
                valence_delta=delta,
                energy_delta=delta,
                params=params,
            )
            await self._write_fast(s, chat_id, updated, label)
            if is_group:
                await self._write_slow(
                    s,
                    "group",
                    chat_id,
                    update_slow_group(slow, fast=updated, params=params, k_slow=rate),
                )
                if speaker_id:
                    personal = await self._slow(s, "user", speaker_id)
                    await self._write_slow(
                        s,
                        "user",
                        speaker_id,
                        update_slow_user(
                            personal,
                            valence_delta=delta,
                            energy_delta=delta,
                            k_slow=rate,
                            params=params,
                        ),
                    )
            else:
                await self._write_slow(
                    s,
                    "user",
                    subject,
                    update_slow_user(
                        await self._slow(s, "user", subject),
                        valence_delta=delta,
                        energy_delta=delta,
                        k_slow=rate,
                        params=params,
                    ),
                )
            return updated

    async def apply_escalation(
        self,
        chat_id: str,
        *,
        dv: float,
        de: float,
        rates: FastRates | None = None,
    ) -> None:
        params = with_rates(self._params, rates)
        async with self._db.session() as s:
            fast, _, _ = await self._fast(s, chat_id)
            is_group = ChatKey.is_group(chat_id)
            slow = await self._slow(s, "group", chat_id) if is_group else AffectState()
            updated = update_fast(
                fast,
                slow=slow,
                valence_delta=dv,
                energy_delta=de,
                params=params,
            )
            await self._write_fast(s, chat_id, updated)

    async def apply_outcome(self, chat_id: str, outcome: str) -> None:
        """结局只动快层 dominance（gate 3 口径）。"""
        async with self._db.session() as s:
            fast, _, _ = await self._fast(s, chat_id)
            updated = update_fast(
                fast, slow=AffectState(), outcome=outcome, params=self._params
            )
            await self._write_fast(s, chat_id, updated)

    async def apply_ambient(self, chat_id: str, *, delta: float) -> None:
        if delta == 0:
            return
        async with self._db.session() as s:
            fast, _, _ = await self._fast(s, chat_id)
            slow = (
                await self._slow(s, "group", chat_id)
                if ChatKey.is_group(chat_id)
                else AffectState()
            )
            updated = update_fast(
                fast,
                slow=slow,
                valence_delta=0.0,
                energy_delta=delta,
                params=self._params,
            )
            await self._write_fast(s, chat_id, updated)

    async def effective_fast(
        self,
        chat_id: str,
        *,
        now: datetime | None = None,
        start_hour: int = 23,
        end_hour: int = 7,
        amount: float = -0.1,
    ) -> AffectState:
        async with self._db.session() as s:
            st, _, _ = await self._fast(s, chat_id)
        hour = (now or datetime.now(UTC)).hour
        nudge = circadian_nudge(
            hour, start_hour=start_hour, end_hour=end_hour, amount=amount
        )
        return AffectState(
            st.valence, max(-1.0, min(1.0, st.energy + nudge)), st.dominance
        )
