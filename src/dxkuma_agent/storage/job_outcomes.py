"""持久化作业完成事实，覆盖无发送记录的合法沉默。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import job_completion as jc_t


@dataclass(slots=True, frozen=True)
class JobCompletion:
    job_id: str
    chat_id: str
    outcome: str
    round_id: str | None = None
    payload: dict[str, Any] | None = None
    senders: list[list[str]] | None = None
    profiles: list[dict[str, Any]] | None = None
    pending_outcome: str | None = None


class SqlJobOutcomes:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def get(self, job_id: str) -> JobCompletion | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(jc_t).where(jc_t.c.job_id == job_id)))
                .mappings()
                .first()
            )
        if row is None:
            return None
        return JobCompletion(
            job_id=row["job_id"],
            chat_id=row["chat_id"],
            outcome=row["outcome"],
            round_id=row.get("round_id"),
            payload=row.get("payload"),
            senders=row.get("senders"),
            profiles=row.get("profiles"),
            pending_outcome=row.get("pending_outcome"),
        )

    async def record(
        self,
        job_id: str,
        *,
        chat_id: str,
        outcome: str,
        round_id: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        pending_outcome: str | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        if session is not None:
            await self._record(
                session,
                job_id,
                chat_id=chat_id,
                outcome=outcome,
                round_id=round_id,
                payload=payload,
                senders=senders,
                profiles=profiles,
                pending_outcome=pending_outcome,
            )
            return
        async with self._db.session() as s:
            await self._record(
                s,
                job_id,
                chat_id=chat_id,
                outcome=outcome,
                round_id=round_id,
                payload=payload,
                senders=senders,
                profiles=profiles,
                pending_outcome=pending_outcome,
            )

    async def _record(
        self,
        s: AsyncSession,
        job_id: str,
        *,
        chat_id: str,
        outcome: str,
        round_id: str | None = None,
        payload: dict[str, Any] | None = None,
        senders: list[list[str]] | None = None,
        profiles: list[dict[str, Any]] | None = None,
        pending_outcome: str | None = None,
    ) -> None:
        exists = (
            await s.execute(select(jc_t.c.job_id).where(jc_t.c.job_id == job_id))
        ).scalar_one_or_none()
        values = {
            "chat_id": chat_id,
            "outcome": outcome,
            "round_id": round_id,
            "payload": payload,
            "senders": senders,
            "profiles": profiles,
            "pending_outcome": pending_outcome,
        }
        if exists is None:
            await s.execute(jc_t.insert().values(job_id=job_id, **values))
        else:
            await s.execute(
                update(jc_t)
                .where(jc_t.c.job_id == job_id)
                .values(**values, updated_at=datetime.now(UTC))
            )
