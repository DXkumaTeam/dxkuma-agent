"""委托任务落库。"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import (
    CursorResult,
    and_,
    case,
    delete,
    func,
    or_,
    select,
    update,
)
from sqlalchemy import (
    inspect as sa_inspect,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.cost import (
    cost_event_id,
    ledger_cost_key,
    usage_event_key,
)
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.forget import (
    check_forget_version,
    lock_forget_version,
    read_forget_version,
)
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as t
from dxkuma_agent.storage.tables import pending_cost as pc_t
from dxkuma_agent.storage.tables import pending_cost_clause
from dxkuma_agent.storage.tables import pending_cost_conflict as pcc_t
from dxkuma_agent.storage.tables import pending_cost_event as pce_t
from dxkuma_agent.storage.tables import pending_cost_gate_scope as pcgs_t
from dxkuma_agent.storage.tables import pending_cost_legacy as pcl_t
from dxkuma_agent.storage.tables import pending_cost_proof as pcp_t
from dxkuma_agent.storage.tables import pending_cost_proof_gate as pcg_t
from dxkuma_agent.storage.tables import (
    pending_cost_proof_required as pcr_t,
)
from dxkuma_agent.storage.tables import pending_cost_verified as pcv_t
from dxkuma_agent.storage.tables import (
    pending_cost_verified_event as pcve_t,
)

DELEGATE_LEASE_SECONDS = 120.0

# 同进程内仍存活的委托执行；确认停止并注销之前都占用该行。
_active_delegates: dict[str, str | None] = {}


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _pending_event_matches(
    stored: dict[str, Any],
    requested: tuple[int, int, int],
    incurred_at: datetime | None,
) -> bool:
    existing_values = (
        int(stored["tokens"] or 0),
        int(stored["cache_read"] or 0),
        int(stored["cache_creation"] or 0),
    )
    if existing_values != requested:
        return False
    if incurred_at is None:
        return True
    stored_at = stored.get("incurred_at")
    if isinstance(stored_at, datetime):
        return _as_utc(stored_at) == _as_utc(incurred_at)
    return stored_at is None


def _decode_json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


def _dims_list(value: Any) -> list[int] | None:
    value = _decode_json(value)
    if not isinstance(value, list) or len(value) != 3:
        return None
    if not all(
        isinstance(item, int) and not isinstance(item, bool) and item >= 0
        for item in value
    ):
        return None
    return [int(item) for item in value]


def _gate_event_map(value: Any) -> dict[str, list[int]] | None:
    value = _decode_json(value)
    if not isinstance(value, dict):
        return None
    parsed: dict[str, list[int]] = {}
    for raw_key, raw_dims in value.items():
        dims = _dims_list(raw_dims)
        if not isinstance(raw_key, str) or not raw_key or dims is None:
            return None
        parsed[raw_key] = dims
    return parsed


def _gate_ids(value: Any) -> list[str] | None:
    value = _decode_json(value)
    if not isinstance(value, list):
        return None
    if not all(isinstance(item, str) and item for item in value):
        return None
    if len(set(value)) != len(value):
        return None
    return [str(item) for item in value]


def _time_value(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return _as_utc(value) if isinstance(value, datetime) else None
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return (
            parsed.replace(tzinfo=UTC)
            if parsed.tzinfo is None
            else parsed.astimezone(UTC)
        )
    return None


async def _table_exists(session: AsyncSession, name: str) -> bool:
    def check(sync_session: Any) -> bool:
        return bool(sa_inspect(sync_session.connection()).has_table(name))

    return bool(await session.run_sync(check))


def _scope_fact(value: Any) -> dict[str, Any] | None:
    value = _decode_json(value)
    if not isinstance(value, dict):
        return None
    chat_id = value.get("chat_id")
    if not isinstance(chat_id, str):
        return None
    raw_time = value.get("incurred_at")
    if raw_time is None:
        return {"chat_id": chat_id, "incurred_at": None}
    parsed = _time_value(raw_time)
    if parsed is None:
        return None
    return {"chat_id": chat_id, "incurred_at": parsed}


def register_delegate_execution(task_id: str, owner_id: str | None) -> None:
    _active_delegates[task_id] = owner_id


def unregister_delegate_execution(task_id: str) -> None:
    _active_delegates.pop(task_id, None)


def _reclaimable(row: dict) -> bool:
    task_id = row["id"]
    owner_id = row.get("owner_id")
    if task_id in _active_delegates and _active_delegates[task_id] == owner_id:
        return False
    return True


def _event_conflict_id(
    task_id: str,
    charge_key: str,
    event_key: str,
    event: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    detail = {
        "kind": "event_identity_conflict",
        "reason": "same_event_key_different_payload",
        "event": {
            "event_key": event_key,
            "tokens": int(event.get("tokens") or 0),
            "cache_read": int(event.get("cache_read") or 0),
            "cache_creation": int(event.get("cache_creation") or 0),
        },
    }
    payload = json.dumps(
        [task_id, charge_key, "event_identity_conflict", event_key, detail],
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32], detail


class SqlDelegate:
    def __init__(self, db: Database) -> None:
        self._db = db

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession]:
        async with self._db.transaction() as session:
            yield session

    async def lock_chat_forget(
        self, chat_id: str, *, session: AsyncSession | None = None
    ) -> int:
        """修改委托行前先锁会话遗忘版本行，保持与 forget 一致的锁顺序。"""
        if session is not None:
            return await lock_forget_version(self._db, session, chat_id)
        async with self._db.transaction() as s:
            return await lock_forget_version(self._db, s, chat_id)

    async def forget_version(self, chat_id: str) -> int:
        return await read_forget_version(self._db, chat_id)

    async def create(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        owner_id: str | None = None,
        lease_until: datetime | None = None,
        forget_version: int | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        origin_round_id: str | None = None,
    ) -> str:
        task_id = uuid.uuid4().hex
        async with self._db.transaction() as s:
            current = await lock_forget_version(self._db, s, chat_id)
            check_forget_version(current, forget_version)
            await self._db.guard_write(s, guard)
            await s.execute(
                t.insert().values(
                    id=task_id,
                    chat_id=chat_id,
                    prompt=prompt,
                    origin_round_id=origin_round_id,
                    forget_version=forget_version,
                    preemptible=preemptible,
                    cancel_requested=False,
                    owner_id=owner_id,
                    lease_until=lease_until,
                )
            )
        return task_id

    async def renew(
        self,
        task_id: str,
        owner_id: str,
        *,
        lease_until: datetime,
        now: datetime | None = None,
    ) -> bool:
        at = now or datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .where(t.c.state == "running")
                    .where(t.c.owner_id == owner_id)
                    .where(t.c.cancel_requested.is_(False))
                    .where(t.c.lease_until.is_not(None))
                    .where(t.c.lease_until > at)
                    .values(lease_until=lease_until, updated_at=at)
                ),
            )
        return bool(result.rowcount)

    async def extend_lease(
        self,
        task_id: str,
        owner_id: str,
        *,
        lease_until: datetime,
        now: datetime | None = None,
    ) -> bool:
        """只给仍持有 running 行的当前执行者续租；即使原租约已过期。"""
        at = now or datetime.now(UTC)
        async with self._db.session() as s:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .where(t.c.state == "running")
                    .where(t.c.owner_id == owner_id)
                    .values(lease_until=lease_until, updated_at=at)
                ),
            )
        return bool(result.rowcount)

    async def request_cancel(
        self,
        task_id: str,
        *,
        now: datetime | None = None,
        owner_id: str | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        chat_id: str | None = None,
        forget_version: int | None = None,
    ) -> bool:
        """向仍持有执行权的旧实例发出取消请求；状态由旧实例停止后确认。"""
        at = now or datetime.now(UTC)
        async with self._db.transaction() as s:
            if forget_version is not None:
                target_chat = chat_id
                if target_chat is None:
                    target_chat = (
                        await s.execute(select(t.c.chat_id).where(t.c.id == task_id))
                    ).scalar_one_or_none()
                if target_chat is None:
                    return False
                check_forget_version(
                    await lock_forget_version(self._db, s, target_chat),
                    forget_version,
                )
            await self._db.guard_write(s, guard)
            stmt = update(t).where(t.c.id == task_id).where(t.c.state == "running")
            if owner_id is not None:
                stmt = stmt.where(t.c.owner_id == owner_id)
            grace = min(DELEGATE_LEASE_SECONDS, 5.0)
            lease_until = at + timedelta(seconds=grace)
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    stmt.values(
                        cancel_requested=True,
                        updated_at=at,
                        lease_until=case(
                            (t.c.lease_until.is_(None), lease_until),
                            (t.c.lease_until < lease_until, lease_until),
                            else_=t.c.lease_until,
                        ),
                    )
                ),
            )
        return bool(result.rowcount)

    async def stale_running(self, now: datetime) -> list[dict]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(t)
                        .where(t.c.state == "running")
                        .where(
                            or_(
                                t.c.lease_until.is_(None),
                                and_(
                                    t.c.lease_until.is_not(None), t.c.lease_until <= now
                                ),
                            )
                        )
                    )
                )
                .mappings()
                .all()
            )
        return [dict(row) for row in rows if _reclaimable(dict(row))]

    async def reclaim_stale(
        self, chat_id: str | None = None, *, now: datetime | None = None
    ) -> list[dict]:
        """把租约已失效的 running 行原子收敛为 interrupted。"""
        at = now or datetime.now(UTC)
        stale = or_(
            t.c.lease_until.is_(None),
            and_(t.c.lease_until.is_not(None), t.c.lease_until <= at),
        )
        query = select(t).where(t.c.state == "running").where(stale)
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        reclaimed: list[dict] = []
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
            for raw in rows:
                row = dict(raw)
                if not _reclaimable(row):
                    continue
                result = cast(
                    "CursorResult[Any]",
                    await s.execute(
                        update(t)
                        .where(t.c.id == row["id"])
                        .where(t.c.state == "running")
                        .where(t.c.cancel_requested.is_(bool(row["cancel_requested"])))
                        .where(stale)
                        .values(
                            state="interrupted",
                            result=None,
                            cancel_requested=False,
                            updated_at=at,
                        )
                    ),
                )
                if result.rowcount:
                    reclaimed.append(row)
        return reclaimed

    async def finish(
        self,
        task_id: str,
        *,
        state: str,
        result: str | None,
        owner_id: str | None = None,
        require_lease: bool = False,
        require_stale: bool = False,
        require_no_cancel: bool = False,
        require_cancel: bool = False,
        pending_state: str | None = None,
        cost_tokens: int | None = None,
        cost_cache_read: int | None = None,
        cost_cache_creation: int | None = None,
        cost_events: list[dict[str, Any]] | None = None,
        cost_key: str = "base",
        cost_incurred_at: datetime | None = None,
        now: datetime | None = None,
        session: AsyncSession | None = None,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        chat_id: str | None = None,
    ) -> bool:
        at = now or datetime.now(UTC)
        stmt = update(t).where(t.c.id == task_id).where(t.c.state == "running")
        if owner_id is not None:
            stmt = stmt.where(t.c.owner_id == owner_id)
        if require_lease:
            stmt = stmt.where(t.c.lease_until.is_not(None)).where(t.c.lease_until > at)
        if require_stale:
            stmt = stmt.where(
                or_(
                    t.c.lease_until.is_(None),
                    and_(t.c.lease_until.is_not(None), t.c.lease_until <= at),
                )
            )
        if require_no_cancel:
            stmt = stmt.where(t.c.cancel_requested.is_(False))
        if require_cancel:
            stmt = stmt.where(t.c.cancel_requested.is_(True))
        changes: dict[str, Any] = {
            "state": state,
            "pending_state": pending_state,
            "result": result,
            "cancel_requested": False,
            "updated_at": at,
        }
        has_cost = cost_tokens is not None or bool(cost_events)
        if cost_events:
            total_tokens = sum(max(0, int(ev.get("tokens") or 0)) for ev in cost_events)
            total_read = sum(
                max(0, int(ev.get("cache_read") or 0)) for ev in cost_events
            )
            total_creation = sum(
                max(0, int(ev.get("cache_creation") or 0)) for ev in cost_events
            )
            cost_tokens = (
                max(0, cost_tokens) if cost_tokens is not None else total_tokens
            )
            cost_cache_read = total_read if cost_cache_read is None else cost_cache_read
            cost_cache_creation = (
                total_creation if cost_cache_creation is None else cost_cache_creation
            )
        if has_cost:
            changes["cost_tokens"] = max(0, cost_tokens or 0)
            changes["cost_cache_read"] = max(0, cost_cache_read or 0)
            changes["cost_cache_creation"] = max(0, cost_cache_creation or 0)
        values = stmt.values(**changes)

        async def apply(s: AsyncSession) -> bool:
            await self._db.guard_write(s, guard)
            result_row = cast("CursorResult[Any]", await s.execute(values))
            changed = bool(result_row.rowcount)
            if has_cost:
                pending_chat = (
                    (
                        await s.execute(select(t.c.chat_id).where(t.c.id == task_id))
                    ).scalar_one_or_none()
                    if changed
                    else None
                )
                resolved_chat = pending_chat or chat_id
                if resolved_chat is not None:
                    await self._replace_pending_entry(
                        s,
                        task_id=task_id,
                        charge_key=cost_key,
                        chat_id=str(resolved_chat),
                        tokens=max(0, cost_tokens or 0),
                        cache_read=max(0, cost_cache_read or 0),
                        cache_creation=max(0, cost_cache_creation or 0),
                        incurred_at=cost_incurred_at or at,
                        now=at,
                        events=cost_events,
                    )
            return changed

        if session is not None:
            return await apply(session)
        async with self._db.transaction() as s:
            return await apply(s)

    async def pending_callbacks(self, chat_id: str | None = None) -> list[dict]:
        query = select(t).where(t.c.state == "callback_pending")
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        query = query.order_by(t.c.created_at)
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        return [dict(row) for row in rows]

    async def lock_row(
        self, task_id: str, *, session: AsyncSession
    ) -> dict[str, Any] | None:
        row = (
            (
                await session.execute(
                    select(t).where(t.c.id == task_id).with_for_update()
                )
            )
            .mappings()
            .first()
        )
        return dict(row) if row else None

    async def pending_cost_rows(
        self, chat_id: str | None = None
    ) -> list[dict[str, Any]]:
        query = select(t).where(pending_cost_clause(t))
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)
        query = query.order_by(t.c.created_at)
        async with self._db.session() as s:
            rows = (await s.execute(query)).mappings().all()
        return [dict(row) for row in rows]

    async def lock_pending_entry(
        self,
        task_id: str,
        charge_key: str,
        *,
        session: AsyncSession,
    ) -> dict[str, Any] | None:
        row = (
            (
                await session.execute(
                    select(pc_t)
                    .where(pc_t.c.task_id == task_id)
                    .where(pc_t.c.charge_key == charge_key)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        return dict(row) if row else None

    @staticmethod
    def _insert_cls(dialect: str):
        return sqlite_insert if dialect == "sqlite" else pg_insert

    async def _ensure_pending_row(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        chat_id: str,
        now: datetime,
    ) -> dict[str, Any]:
        existing = await self.lock_pending_entry(task_id, charge_key, session=session)
        if existing is not None:
            return existing
        values = {
            "task_id": task_id,
            "charge_key": charge_key,
            "chat_id": chat_id,
            "tokens": 0,
            "cache_read": 0,
            "cache_creation": 0,
            "incurred_at": None,
            "created_at": now,
            "updated_at": now,
        }
        stmt = (
            self._insert_cls(self._db.dialect)(pc_t)
            .values(**values)
            .on_conflict_do_update(
                index_elements=[pc_t.c.task_id, pc_t.c.charge_key],
                set_={"updated_at": now},
            )
            .returning(pc_t)
        )
        row = (await session.execute(stmt)).mappings().first()
        if row is None:
            raise RuntimeError(f"pending_cost 行缺失：{task_id}/{charge_key}")
        # 运行期新建的待账账目具有完整事件证据，不属于旧 0047 历史余额。
        await session.execute(
            self._insert_cls(self._db.dialect)(pcv_t)
            .values(task_id=task_id, charge_key=charge_key, created_at=now)
            .on_conflict_do_nothing(
                index_elements=[pcv_t.c.task_id, pcv_t.c.charge_key]
            )
        )
        return dict(row)

    async def _mark_verified_event(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        event_key: str,
        now: datetime,
    ) -> None:
        await session.execute(
            self._insert_cls(self._db.dialect)(pcve_t)
            .values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=event_key,
                created_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    pcve_t.c.task_id,
                    pcve_t.c.charge_key,
                    pcve_t.c.event_key,
                ]
            )
        )

    async def scrub_content(
        self,
        task_id: str,
        *,
        session: AsyncSession | None = None,
        now: datetime | None = None,
    ) -> None:
        """抹去未接话回合派生委托的正文与结果，保留执行骨架。"""
        at = now or datetime.now(UTC)
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .values(prompt="", result=None, updated_at=at)
        )

        async def apply(s: AsyncSession) -> None:
            await s.execute(stmt)

        if session is not None:
            await apply(session)
            return
        async with self._db.transaction() as s:
            await apply(s)

    async def _ensure_legacy_events(
        self,
        session: AsyncSession,
        row: dict[str, Any],
        *,
        now: datetime,
    ) -> None:
        task_id = str(row["task_id"])
        charge_key = str(row["charge_key"])
        existing = (
            await session.execute(
                select(pce_t.c.event_key)
                .where(pce_t.c.task_id == task_id)
                .where(pce_t.c.charge_key == charge_key)
                .limit(1)
            )
        ).scalar_one_or_none()
        if existing is not None:
            return
        values = (
            max(0, int(row.get("tokens") or 0)),
            max(0, int(row.get("cache_read") or 0)),
            max(0, int(row.get("cache_creation") or 0)),
        )
        event_key = "base" if charge_key == "base" else usage_event_key(*values)
        await session.execute(
            self._insert_cls(self._db.dialect)(pce_t)
            .values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=event_key,
                chat_id=str(row.get("chat_id") or ""),
                tokens=values[0],
                cache_read=values[1],
                cache_creation=values[2],
                incurred_at=row.get("incurred_at") or row.get("created_at") or now,
                created_at=row.get("created_at") or now,
                updated_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[pce_t.c.task_id, pce_t.c.charge_key, pce_t.c.event_key]
            )
        )

    async def _recompute_pending_row(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        chat_id: str,
        now: datetime,
    ) -> None:
        events = (
            (
                await session.execute(
                    select(
                        pce_t.c.tokens,
                        pce_t.c.cache_read,
                        pce_t.c.cache_creation,
                        pce_t.c.incurred_at,
                    )
                    .where(pce_t.c.task_id == task_id)
                    .where(pce_t.c.charge_key == charge_key)
                    .order_by(pce_t.c.created_at, pce_t.c.event_key)
                )
            )
            .mappings()
            .all()
        )
        totals = [0, 0, 0]
        incurred: datetime | None = None
        for event in events:
            totals[0] += max(0, int(event["tokens"] or 0))
            totals[1] += max(0, int(event["cache_read"] or 0))
            totals[2] += max(0, int(event["cache_creation"] or 0))
            if incurred is None and event["incurred_at"] is not None:
                incurred = event["incurred_at"]
        await session.execute(
            update(pc_t)
            .where(pc_t.c.task_id == task_id)
            .where(pc_t.c.charge_key == charge_key)
            .values(
                chat_id=chat_id,
                tokens=totals[0],
                cache_read=totals[1],
                cache_creation=totals[2],
                incurred_at=incurred,
                updated_at=now,
            )
        )

    async def _sync_pending_mirror(
        self,
        session: AsyncSession,
        task_id: str,
        *,
        now: datetime,
    ) -> None:
        row = (
            await session.execute(
                select(
                    func.count(),
                    func.coalesce(func.sum(pc_t.c.tokens), 0),
                    func.coalesce(func.sum(pc_t.c.cache_read), 0),
                    func.coalesce(func.sum(pc_t.c.cache_creation), 0),
                ).where(pc_t.c.task_id == task_id)
            )
        ).one()
        count = int(row[0] or 0)
        if count:
            await session.execute(
                update(t)
                .where(t.c.id == task_id)
                .values(
                    cost_tokens=max(0, int(row[1] or 0)),
                    cost_cache_read=max(0, int(row[2] or 0)),
                    cost_cache_creation=max(0, int(row[3] or 0)),
                    cost_settled_at=None,
                    updated_at=now,
                )
            )
        else:
            await session.execute(
                update(t)
                .where(t.c.id == task_id)
                .values(
                    cost_tokens=None,
                    cost_cache_read=None,
                    cost_cache_creation=None,
                    cost_settled_at=now,
                    updated_at=now,
                )
            )

    async def _replace_pending_entry(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        chat_id: str,
        tokens: int,
        cache_read: int,
        cache_creation: int,
        incurred_at: datetime | None = None,
        now: datetime | None = None,
        events: list[dict[str, Any]] | None = None,
    ) -> None:
        at = now or datetime.now(UTC)
        incurred = incurred_at or at
        row = await self._ensure_pending_row(
            session,
            task_id=task_id,
            charge_key=charge_key,
            chat_id=chat_id,
            now=at,
        )
        if events:
            await session.execute(
                pce_t.delete()
                .where(pce_t.c.task_id == task_id)
                .where(pce_t.c.charge_key == charge_key)
            )
            rows = []
            for index, event in enumerate(events):
                rows.append(
                    {
                        "task_id": task_id,
                        "charge_key": charge_key,
                        "event_key": str(event.get("event_key") or f"base:{index}"),
                        "chat_id": chat_id,
                        "tokens": max(0, int(event.get("tokens") or 0)),
                        "cache_read": max(0, int(event.get("cache_read") or 0)),
                        "cache_creation": max(0, int(event.get("cache_creation") or 0)),
                        "incurred_at": event.get("incurred_at") or incurred,
                        "created_at": at,
                        "updated_at": at,
                    }
                )
            await session.execute(pce_t.insert(), rows)
        else:
            await self._ensure_legacy_events(session, row, now=at)
            event_key = "base"
            values = {
                "task_id": task_id,
                "charge_key": charge_key,
                "event_key": event_key,
                "chat_id": chat_id,
                "tokens": max(0, tokens),
                "cache_read": max(0, cache_read),
                "cache_creation": max(0, cache_creation),
                "incurred_at": incurred,
                "created_at": at,
                "updated_at": at,
            }
            stmt = self._insert_cls(self._db.dialect)(pce_t).values(**values)
            stmt = stmt.on_conflict_do_update(
                index_elements=[
                    pce_t.c.task_id,
                    pce_t.c.charge_key,
                    pce_t.c.event_key,
                ],
                set_={
                    "chat_id": values["chat_id"],
                    "tokens": values["tokens"],
                    "cache_read": values["cache_read"],
                    "cache_creation": values["cache_creation"],
                    "incurred_at": incurred,
                    "updated_at": at,
                },
            )
            await session.execute(stmt)
        await self._recompute_pending_row(
            session,
            task_id=task_id,
            charge_key=charge_key,
            chat_id=chat_id,
            now=at,
        )
        await self._sync_pending_mirror(session, task_id, now=at)

    async def pending_cost_events(
        self,
        task_id: str,
        charge_key: str,
        *,
        session: AsyncSession,
    ) -> list[dict[str, Any]]:
        rows = (
            (
                await session.execute(
                    select(pce_t)
                    .where(pce_t.c.task_id == task_id)
                    .where(pce_t.c.charge_key == charge_key)
                    .order_by(pce_t.c.created_at, pce_t.c.event_key)
                )
            )
            .mappings()
            .all()
        )
        return [dict(row) for row in rows]

    async def pending_cost_entries(
        self,
        *,
        chat_id: str | None = None,
        task_id: str | None = None,
        session: AsyncSession | None = None,
    ) -> list[dict[str, Any]]:
        query = select(pc_t)
        if chat_id is not None:
            query = query.where(pc_t.c.chat_id == chat_id)
        if task_id is not None:
            query = query.where(pc_t.c.task_id == task_id)
        query = query.order_by(pc_t.c.created_at, pc_t.c.task_id, pc_t.c.charge_key)

        async def load(s: AsyncSession) -> list[dict[str, Any]]:
            rows = (await s.execute(query)).mappings().all()
            return [dict(row) for row in rows]

        if session is not None:
            return await load(session)
        async with self._db.session() as s:
            return await load(s)

    async def pending_cost_chats(self) -> list[str]:
        async with self._db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(pc_t.c.chat_id).distinct().order_by(pc_t.c.chat_id)
                    )
                )
                .scalars()
                .all()
            )
        return [str(row) for row in rows]

    async def _clear_charge_verification(
        self,
        session: AsyncSession,
        task_id: str,
        charge_key: str | None = None,
    ) -> None:
        """清除与待账同生命周期的证明、验证标记、门与必证清单。"""
        tables = [pcp_t, pcve_t, pcv_t, pcr_t]
        if await _table_exists(session, "pending_cost_proof_gate"):
            tables.append(pcg_t)
        if await _table_exists(session, "pending_cost_gate_scope"):
            tables.append(pcgs_t)
        for table in tables:
            stmt = delete(table).where(table.c.task_id == task_id)
            if charge_key is not None:
                stmt = stmt.where(table.c.charge_key == charge_key)
            await session.execute(stmt)

    async def clear_pending_cost(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        now = datetime.now(UTC)

        async def apply(s: AsyncSession) -> bool:
            result = cast(
                "CursorResult[Any]",
                await s.execute(
                    update(t)
                    .where(t.c.id == task_id)
                    .values(
                        cost_tokens=None,
                        cost_cache_read=None,
                        cost_cache_creation=None,
                        cost_settled_at=now,
                        updated_at=now,
                    )
                ),
            )
            deleted_events = cast(
                "CursorResult[Any]",
                await s.execute(pce_t.delete().where(pce_t.c.task_id == task_id)),
            )
            deleted = cast(
                "CursorResult[Any]",
                await s.execute(pc_t.delete().where(pc_t.c.task_id == task_id)),
            )
            await self._clear_charge_verification(s, task_id)
            return bool(result.rowcount or deleted.rowcount or deleted_events.rowcount)

        if session is not None:
            return await apply(session)
        async with self._db.transaction() as s:
            return await apply(s)

    async def clear_pending_charge(
        self, task_id: str, charge_key: str, *, session: AsyncSession
    ) -> int:
        """删除一条已结算台账（聚合行与增量事件）；返回该任务剩余待记账条数。"""
        now = datetime.now(UTC)
        await session.execute(
            pce_t.delete()
            .where(pce_t.c.task_id == task_id)
            .where(pce_t.c.charge_key == charge_key)
        )
        await session.execute(
            pc_t.delete()
            .where(pc_t.c.task_id == task_id)
            .where(pc_t.c.charge_key == charge_key)
        )
        await self._clear_charge_verification(session, task_id, charge_key)
        await self._sync_pending_mirror(session, task_id, now=now)
        remaining = (
            await session.execute(
                select(func.count()).select_from(pc_t).where(pc_t.c.task_id == task_id)
            )
        ).scalar_one()
        return int(remaining)

    async def clear_pending_events(
        self,
        task_id: str,
        charge_key: str,
        settled_keys: set[str],
        *,
        session: AsyncSession,
    ) -> None:
        """只结清已入账事件，保留仍处争议的待账事件与聚合行。"""
        if not settled_keys:
            return
        now = datetime.now(UTC)
        scope_row = None
        if await _table_exists(session, "pending_cost_gate_scope"):
            scope_row = (
                (
                    await session.execute(
                        select(pcgs_t.c.events)
                        .where(pcgs_t.c.task_id == task_id)
                        .where(pcgs_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
        gate_row = scope_row
        if gate_row is None and await _table_exists(session, "pending_cost_proof_gate"):
            gate_row = (
                (
                    await session.execute(
                        select(pcg_t.c.events)
                        .where(pcg_t.c.task_id == task_id)
                        .where(pcg_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
        gate_keys: set[str] = set()
        if gate_row is not None:
            raw_events = gate_row["events"]
            if isinstance(raw_events, str):
                try:
                    raw_events = json.loads(raw_events)
                except ValueError:
                    raw_events = {}
            if isinstance(raw_events, dict):
                gate_keys = {str(key) for key in raw_events}
        await session.execute(
            pce_t.delete()
            .where(pce_t.c.task_id == task_id)
            .where(pce_t.c.charge_key == charge_key)
            .where(pce_t.c.event_key.in_(sorted(settled_keys)))
        )
        if gate_row is not None and gate_keys and gate_keys <= settled_keys:
            # 历史门覆盖的事件已全部结清；剩余事件属于运行期新增，不再需要
            # 用旧门的证明基线约束。
            await self._clear_charge_verification(session, task_id, charge_key)
        row = (
            (
                await session.execute(
                    select(pc_t.c.chat_id)
                    .where(pc_t.c.task_id == task_id)
                    .where(pc_t.c.charge_key == charge_key)
                )
            )
            .mappings()
            .first()
        )
        remaining = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(pce_t)
                    .where(pce_t.c.task_id == task_id)
                    .where(pce_t.c.charge_key == charge_key)
                )
            ).scalar_one()
            or 0
        )
        if remaining == 0:
            await session.execute(
                pc_t.delete()
                .where(pc_t.c.task_id == task_id)
                .where(pc_t.c.charge_key == charge_key)
            )
            await self._clear_charge_verification(session, task_id, charge_key)
        elif row is not None:
            await self._recompute_pending_row(
                session,
                task_id=task_id,
                charge_key=charge_key,
                chat_id=str(row["chat_id"]),
                now=now,
            )
        await self._sync_pending_mirror(session, task_id, now=now)

    async def pending_cost_blocked_events(
        self,
        task_id: str,
        charge_key: str,
        events: list[dict[str, Any]],
        *,
        session: AsyncSession,
    ) -> set[str]:
        """返回缺少或未通过逐事件证明的存量事件；新运行期事件不设准入门。

        有迁移固化门时，以门快照、当前正式事件行与按类别限定的已付费用行
        交叉验证，不再让 proof 自证；门覆盖事件缺失时整条待账阻断，避免
        汇总回退冒充新事件或重算丢失旧余额。
        """
        provided_keys = {str(event["event_key"]) for event in events}
        scope = None
        if await _table_exists(session, "pending_cost_gate_scope"):
            scope = (
                (
                    await session.execute(
                        select(pcgs_t)
                        .where(pcgs_t.c.task_id == task_id)
                        .where(pcgs_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
        if scope is not None:
            scope_events = _gate_event_map(scope.get("events"))
            scope_event_total = _dims_list(scope.get("event_total"))
            scope_paid_total = _dims_list(scope.get("paid_total"))
            scope_ids = _gate_ids(scope.get("paid_cost_ids"))
            scope_baseline = _dims_list(scope.get("baseline"))
            scope_source = str(scope.get("baseline_source") or "")
            raw_events = _decode_json(scope.get("events"))
            fallback_keys = (
                {str(key) for key in raw_events}
                if isinstance(raw_events, dict)
                else set()
            )
            block_all = provided_keys | fallback_keys
            if (
                scope_events is None
                or scope_event_total is None
                or scope_paid_total is None
                or scope_baseline is None
                or scope_ids is None
                or scope_source
                not in {"plan_conflict", "event_plus_paid_cost", "legacy_proof"}
            ):
                return block_all
            scope_keys = set(scope_events)
            block_all = provided_keys | scope_keys
            if not scope_keys:
                return provided_keys
            if not scope_keys <= provided_keys:
                return block_all
            pending_row = (
                (
                    await session.execute(
                        select(pc_t.c.chat_id, pc_t.c.incurred_at)
                        .where(pc_t.c.task_id == task_id)
                        .where(pc_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
            if pending_row is None:
                return block_all
            live_rows = (
                (
                    await session.execute(
                        select(
                            pce_t.c.event_key,
                            pce_t.c.chat_id,
                            pce_t.c.tokens,
                            pce_t.c.cache_read,
                            pce_t.c.cache_creation,
                            pce_t.c.incurred_at,
                        )
                        .where(pce_t.c.task_id == task_id)
                        .where(pce_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .all()
            )
            live_values: dict[str, list[int]] = {}
            live_chat: dict[str, str] = {}
            live_time: dict[str, datetime | None] = {}
            for row in live_rows:
                key = str(row["event_key"])
                live_values[key] = [
                    max(0, int(row["tokens"] or 0)),
                    max(0, int(row["cache_read"] or 0)),
                    max(0, int(row["cache_creation"] or 0)),
                ]
                live_chat[key] = str(row["chat_id"] or "")
                live_time[key] = _time_value(row["incurred_at"])
            if not scope_keys <= set(live_values):
                return block_all
            for key in scope_keys:
                if live_values[key] != scope_events[key]:
                    return scope_keys
            provided_values: dict[str, list[int]] = {}
            for event in events:
                key = str(event["event_key"])
                provided_values[key] = [
                    max(0, int(event.get("tokens") or 0)),
                    max(0, int(event.get("cache_read") or 0)),
                    max(0, int(event.get("cache_creation") or 0)),
                ]
            for key in scope_keys:
                if provided_values.get(key) != scope_events[key]:
                    return scope_keys
            event_facts_raw = _decode_json(scope.get("event_facts"))
            charge_fact = _scope_fact(scope.get("charge_facts"))
            if not isinstance(event_facts_raw, dict) or charge_fact is None:
                return block_all
            if (
                str(pending_row["chat_id"] or "") != charge_fact["chat_id"]
                or _time_value(pending_row["incurred_at"]) != charge_fact["incurred_at"]
            ):
                return block_all
            for key in scope_keys:
                fact = _scope_fact(event_facts_raw.get(key))
                if fact is None:
                    return scope_keys
                if (
                    live_chat[key] != fact["chat_id"]
                    or live_time[key] != fact["incurred_at"]
                ):
                    return scope_keys
            event_sum = [0, 0, 0]
            for values in scope_events.values():
                for index in range(3):
                    event_sum[index] += values[index]
            if event_sum != scope_event_total or any(
                scope_baseline[i] != scope_event_total[i] + scope_paid_total[i]
                for i in range(3)
            ):
                return scope_keys
            gate = (
                (
                    await session.execute(
                        select(pcg_t)
                        .where(pcg_t.c.task_id == task_id)
                        .where(pcg_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
            if gate is None:
                return scope_keys
            gate_events = _gate_event_map(gate.get("events"))
            gate_event_total = _dims_list(gate.get("event_total"))
            gate_paid_total = _dims_list(gate.get("paid_total"))
            gate_baseline = _dims_list(gate.get("baseline"))
            gate_ids = _gate_ids(gate.get("paid_cost_ids"))
            if (
                gate_events != scope_events
                or gate_event_total != scope_event_total
                or gate_paid_total != scope_paid_total
                or gate_baseline != scope_baseline
                or gate_ids is None
                or sorted(gate_ids) != sorted(scope_ids)
            ):
                return scope_keys
            paid_sum = [0, 0, 0]
            if scope_ids:
                cost_rows = {
                    str(row["id"]): dict(row)
                    for row in (
                        (
                            await session.execute(
                                select(
                                    cost_t.c.id,
                                    cost_t.c.pool,
                                    cost_t.c.task_id,
                                    cost_t.c.charge_key,
                                    cost_t.c.tokens,
                                    cost_t.c.cache_read_tokens,
                                    cost_t.c.cache_creation_tokens,
                                ).where(cost_t.c.id.in_(sorted(scope_ids)))
                            )
                        )
                        .mappings()
                        .all()
                    )
                }
                for cost_id in scope_ids:
                    row = cost_rows.get(cost_id)
                    if (
                        row is None
                        or str(row["pool"]) != "delegate"
                        or str(row["task_id"]) != task_id
                        or str(row["charge_key"] or "") != charge_key
                    ):
                        return scope_keys
                    paid_sum[0] += max(0, int(row["tokens"] or 0))
                    paid_sum[1] += max(0, int(row["cache_read_tokens"] or 0))
                    paid_sum[2] += max(0, int(row["cache_creation_tokens"] or 0))
            if paid_sum != scope_paid_total:
                return scope_keys
            group = (
                await session.execute(
                    select(pcv_t.c.task_id)
                    .where(pcv_t.c.task_id == task_id)
                    .where(pcv_t.c.charge_key == charge_key)
                )
            ).first()
            if group is None:
                return scope_keys
            verified_events = set(
                (
                    await session.execute(
                        select(pcve_t.c.event_key)
                        .where(pcve_t.c.task_id == task_id)
                        .where(pcve_t.c.charge_key == charge_key)
                    )
                )
                .scalars()
                .all()
            )
            proofs = {
                str(row["event_key"]): row
                for row in (
                    (
                        await session.execute(
                            select(pcp_t.c.event_key, pcp_t.c.kind, pcp_t.c.detail)
                            .where(pcp_t.c.task_id == task_id)
                            .where(pcp_t.c.charge_key == charge_key)
                        )
                    )
                    .mappings()
                    .all()
                )
            }
            for key in scope_keys:
                if key not in verified_events:
                    return scope_keys
                proof = proofs.get(key)
                if proof is None:
                    return scope_keys
                detail = _decode_json(proof["detail"])
                if not isinstance(detail, dict) or detail.get("version") != 3:
                    return scope_keys
                if str(proof["kind"]) not in {
                    "charge_conservation",
                    "plan_conflict_documented",
                }:
                    return scope_keys
                expected_id = cost_event_id(task_id, ledger_cost_key(charge_key, key))
                if (
                    detail.get("event_key") != key
                    or detail.get("event") != scope_events[key]
                    or detail.get("event_cost_id") != expected_id
                    or detail.get("charge_total") != scope_event_total
                    or detail.get("paid") != scope_paid_total
                    or detail.get("baseline") != scope_baseline
                ):
                    return scope_keys
                proof_ids = _gate_ids(detail.get("paid_cost_ids"))
                if proof_ids is None or sorted(proof_ids) != sorted(scope_ids):
                    return scope_keys
                if str(detail.get("baseline_source") or "") != scope_source:
                    return scope_keys
            return set()
        gate = None
        if await _table_exists(session, "pending_cost_proof_gate"):
            gate = (
                (
                    await session.execute(
                        select(pcg_t)
                        .where(pcg_t.c.task_id == task_id)
                        .where(pcg_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .first()
            )
        if gate is not None:
            gate_events = _gate_event_map(gate.get("events"))
            gate_event_total = _dims_list(gate.get("event_total"))
            gate_paid_total = _dims_list(gate.get("paid_total"))
            gate_baseline = _dims_list(gate.get("baseline"))
            gate_ids = _gate_ids(gate.get("paid_cost_ids"))
            if (
                gate_events is None
                or gate_event_total is None
                or gate_paid_total is None
                or gate_baseline is None
                or gate_ids is None
            ):
                return provided_keys
            gate_keys = set(gate_events)
            if not gate_keys:
                # 历史上没有明细的待账同样必须保守隔离，不能被汇总回退结清。
                return provided_keys | gate_keys
            if not gate_keys <= provided_keys:
                return provided_keys | gate_keys
            live_rows = (
                (
                    await session.execute(
                        select(
                            pce_t.c.event_key,
                            pce_t.c.tokens,
                            pce_t.c.cache_read,
                            pce_t.c.cache_creation,
                        )
                        .where(pce_t.c.task_id == task_id)
                        .where(pce_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .all()
            )
            live_events: dict[str, list[int]] = {}
            for row in live_rows:
                live_events[str(row["event_key"])] = [
                    max(0, int(row["tokens"] or 0)),
                    max(0, int(row["cache_read"] or 0)),
                    max(0, int(row["cache_creation"] or 0)),
                ]
            if not gate_keys <= set(live_events):
                return provided_keys | gate_keys
            live_gate_total = [0, 0, 0]
            for key in gate_keys:
                values = live_events[key]
                if values != gate_events[key]:
                    return provided_keys | gate_keys
                for index in range(3):
                    live_gate_total[index] += values[index]
            if live_gate_total != gate_event_total or any(
                gate_baseline[i] != gate_event_total[i] + gate_paid_total[i]
                for i in range(3)
            ):
                return provided_keys | gate_keys
            cost_rows: dict[str, dict[str, Any]] = {}
            if gate_ids:
                cost_rows = {
                    str(row["id"]): dict(row)
                    for row in (
                        (
                            await session.execute(
                                select(
                                    cost_t.c.id,
                                    cost_t.c.pool,
                                    cost_t.c.task_id,
                                    cost_t.c.charge_key,
                                    cost_t.c.tokens,
                                    cost_t.c.cache_read_tokens,
                                    cost_t.c.cache_creation_tokens,
                                )
                                .where(cost_t.c.id.in_(sorted(gate_ids)))
                                .where(cost_t.c.pool == "delegate")
                                .where(cost_t.c.task_id == task_id)
                                .where(cost_t.c.charge_key == charge_key)
                            )
                        )
                        .mappings()
                        .all()
                    )
                }
            paid_sum = [0, 0, 0]
            if len(cost_rows) != len(gate_ids):
                return gate_keys
            for cost_id in gate_ids:
                row = cost_rows.get(cost_id)
                if row is None:
                    return gate_keys
                paid_sum[0] += max(0, int(row["tokens"] or 0))
                paid_sum[1] += max(0, int(row["cache_read_tokens"] or 0))
                paid_sum[2] += max(0, int(row["cache_creation_tokens"] or 0))
            if paid_sum != gate_paid_total:
                return gate_keys
            group = (
                await session.execute(
                    select(pcv_t.c.task_id)
                    .where(pcv_t.c.task_id == task_id)
                    .where(pcv_t.c.charge_key == charge_key)
                )
            ).first()
            if group is None:
                return gate_keys
            verified_events = set(
                (
                    await session.execute(
                        select(pcve_t.c.event_key)
                        .where(pcve_t.c.task_id == task_id)
                        .where(pcve_t.c.charge_key == charge_key)
                    )
                )
                .scalars()
                .all()
            )
            proofs = {
                str(row["event_key"]): row
                for row in (
                    (
                        await session.execute(
                            select(pcp_t.c.event_key, pcp_t.c.kind, pcp_t.c.detail)
                            .where(pcp_t.c.task_id == task_id)
                            .where(pcp_t.c.charge_key == charge_key)
                        )
                    )
                    .mappings()
                    .all()
                )
            }
            for key in gate_keys:
                if key not in verified_events:
                    return gate_keys
                proof = proofs.get(key)
                if proof is None:
                    return gate_keys
                detail = proof["detail"]
                if isinstance(detail, str):
                    try:
                        detail = json.loads(detail)
                    except ValueError:
                        return gate_keys
                if not isinstance(detail, dict) or detail.get("version") != 3:
                    return gate_keys
                if str(proof["kind"]) not in {
                    "charge_conservation",
                    "plan_conflict_documented",
                }:
                    return gate_keys
                expected_id = cost_event_id(task_id, ledger_cost_key(charge_key, key))
                if (
                    detail.get("event_key") != key
                    or detail.get("event") != gate_events[key]
                    or detail.get("event_cost_id") != expected_id
                    or detail.get("charge_total") != gate_event_total
                    or detail.get("paid") != gate_paid_total
                    or detail.get("baseline") != gate_baseline
                ):
                    return gate_keys
                proof_ids = _gate_ids(detail.get("paid_cost_ids"))
                if proof_ids is None or sorted(proof_ids) != sorted(gate_ids):
                    return gate_keys
                if any(gate_events[key][i] > gate_event_total[i] for i in range(3)):
                    return gate_keys
            return set()

        required_keys = set(
            (
                await session.execute(
                    select(pcr_t.c.event_key)
                    .where(pcr_t.c.task_id == task_id)
                    .where(pcr_t.c.charge_key == charge_key)
                )
            )
            .scalars()
            .all()
        )
        if not required_keys:
            return set()
        required = [
            event for event in events if str(event["event_key"]) in required_keys
        ]
        if not required:
            # 没有 gate 的旧库中，必证事件消失同样不能当作无要求的新事件。
            return provided_keys | required_keys
        group = (
            await session.execute(
                select(pcv_t.c.task_id)
                .where(pcv_t.c.task_id == task_id)
                .where(pcv_t.c.charge_key == charge_key)
            )
        ).first()
        if group is None:
            return required_keys
        verified_events = set(
            (
                await session.execute(
                    select(pcve_t.c.event_key)
                    .where(pcve_t.c.task_id == task_id)
                    .where(pcve_t.c.charge_key == charge_key)
                )
            )
            .scalars()
            .all()
        )
        proofs = {
            str(row["event_key"]): row
            for row in (
                (
                    await session.execute(
                        select(pcp_t.c.event_key, pcp_t.c.kind, pcp_t.c.detail)
                        .where(pcp_t.c.task_id == task_id)
                        .where(pcp_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .all()
            )
        }
        paid_ids: set[str] = set()
        for row in proofs.values():
            detail = row["detail"]
            if isinstance(detail, str):
                try:
                    detail = json.loads(detail)
                except ValueError:
                    continue
            if not isinstance(detail, dict):
                continue
            raw_ids = detail.get("paid_cost_ids")
            if isinstance(raw_ids, list):
                paid_ids.update(str(item) for item in raw_ids if item)
        cost_rows: dict[str, dict[str, Any]] = {}
        if paid_ids:
            cost_rows = {
                str(row["id"]): dict(row)
                for row in (
                    (
                        await session.execute(
                            select(
                                cost_t.c.id,
                                cost_t.c.pool,
                                cost_t.c.task_id,
                                cost_t.c.charge_key,
                                cost_t.c.tokens,
                                cost_t.c.cache_read_tokens,
                                cost_t.c.cache_creation_tokens,
                            )
                            .where(cost_t.c.id.in_(sorted(paid_ids)))
                            .where(cost_t.c.pool == "delegate")
                            .where(cost_t.c.task_id == task_id)
                            .where(cost_t.c.charge_key == charge_key)
                        )
                    )
                    .mappings()
                    .all()
                )
            }
        blocked: set[str] = set()
        for event in required:
            key = str(event["event_key"])
            if key not in verified_events:
                blocked.add(key)
                continue
            proof = proofs.get(key)
            if proof is None:
                blocked.add(key)
                continue
            detail = proof["detail"]
            if isinstance(detail, str):
                try:
                    detail = json.loads(detail)
                except ValueError:
                    blocked.add(key)
                    continue
            if not isinstance(detail, dict) or detail.get("version") != 3:
                blocked.add(key)
                continue
            kind = str(proof["kind"])
            if kind not in {"charge_conservation", "plan_conflict_documented"}:
                blocked.add(key)
                continue
            values = [
                max(0, int(event.get("tokens") or 0)),
                max(0, int(event.get("cache_read") or 0)),
                max(0, int(event.get("cache_creation") or 0)),
            ]
            expected_id = cost_event_id(task_id, ledger_cost_key(charge_key, key))
            if (
                detail.get("event_key") != key
                or detail.get("event") != values
                or detail.get("event_cost_id") != expected_id
            ):
                blocked.add(key)
                continue
            charge_total = detail.get("charge_total")
            paid = detail.get("paid")
            baseline = detail.get("baseline")
            if not all(
                isinstance(item, list)
                and len(item) == 3
                and all(isinstance(x, int) and x >= 0 for x in item)
                for item in (charge_total, paid, baseline)
            ):
                blocked.add(key)
                continue
            ids = detail.get("paid_cost_ids")
            if not isinstance(ids, list) or not all(
                isinstance(item, str) and item for item in ids
            ):
                blocked.add(key)
                continue
            paid_sum = [0, 0, 0]
            valid_paid = True
            for cost_id in ids:
                row = cost_rows.get(str(cost_id))
                if row is None:
                    valid_paid = False
                    break
                paid_sum[0] += max(0, int(row["tokens"] or 0))
                paid_sum[1] += max(0, int(row["cache_read_tokens"] or 0))
                paid_sum[2] += max(0, int(row["cache_creation_tokens"] or 0))
            if not valid_paid or paid_sum != paid:
                blocked.add(key)
                continue
            if any(baseline[i] != charge_total[i] + paid[i] for i in range(3)):
                blocked.add(key)
                continue
            if any(values[i] > charge_total[i] for i in range(3)):
                blocked.add(key)
                continue
        return blocked

    async def legacy_disputed_keys(
        self,
        task_id: str,
        charge_key: str,
        *,
        session: AsyncSession,
    ) -> tuple[bool, set[str]] | None:
        """返回历史/身份争议范围：整条待账或指定事件键。"""
        rows = (
            (
                await session.execute(
                    select(pcc_t.c.event_key, pcc_t.c.created_at)
                    .where(pcc_t.c.task_id == task_id)
                    .where(pcc_t.c.charge_key == charge_key)
                    .where(
                        pcc_t.c.kind.in_(
                            ("legacy_balance_unverifiable", "event_identity_conflict")
                        )
                    )
                )
            )
            .mappings()
            .all()
        )
        if not rows:
            return None
        per_event = {
            str(row["event_key"]) for row in rows if row["event_key"] is not None
        }
        group_times = [
            _as_utc(row["created_at"])
            for row in rows
            if row["event_key"] is None and isinstance(row["created_at"], datetime)
        ]
        has_group = any(row["event_key"] is None for row in rows)
        if has_group:
            events = (
                (
                    await session.execute(
                        select(pce_t.c.event_key, pce_t.c.created_at)
                        .where(pce_t.c.task_id == task_id)
                        .where(pce_t.c.charge_key == charge_key)
                    )
                )
                .mappings()
                .all()
            )
            if events and group_times:
                latest = max(group_times)
                for event in events:
                    created = event["created_at"]
                    if not isinstance(created, datetime):
                        continue
                    if _as_utc(created) <= latest:
                        per_event.add(str(event["event_key"]))
                return False, per_event
            if not per_event:
                return True, set()
        return False, per_event

    async def pending_cost_conflicts(
        self,
        *,
        chat_id: str | None = None,
        session: AsyncSession | None = None,
    ) -> list[dict[str, Any]]:
        query = (
            select(
                pcc_t.c.task_id,
                pcc_t.c.charge_key,
                pcc_t.c.kind,
                pcc_t.c.event_key,
                pcc_t.c.detail,
                t.c.chat_id.label("chat_id"),
            )
            .select_from(pcc_t.join(t, t.c.id == pcc_t.c.task_id, isouter=True))
            .order_by(pcc_t.c.created_at, pcc_t.c.task_id, pcc_t.c.charge_key)
        )
        if chat_id is not None:
            query = query.where(t.c.chat_id == chat_id)

        async def load(s: AsyncSession) -> list[dict[str, Any]]:
            rows = (await s.execute(query)).mappings().all()
            return [dict(row) for row in rows]

        if session is not None:
            return await load(session)
        async with self._db.session() as s:
            return await load(s)

    async def _legacy_absorbed(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        incurred_at: datetime | None,
    ) -> bool:
        """旧 0046 合成事件可能包住未知原事件；旧时间重放按已入账吸收。"""
        row = (
            (
                await session.execute(
                    select(pcl_t.c.cutoff_at)
                    .where(pcl_t.c.task_id == task_id)
                    .where(pcl_t.c.charge_key == charge_key)
                )
            )
            .mappings()
            .first()
        )
        if row is None:
            return False
        if incurred_at is None:
            return True
        cutoff = row["cutoff_at"]
        if isinstance(cutoff, datetime):
            return _as_utc(incurred_at) <= _as_utc(cutoff)
        return True

    async def _settled_event_state(
        self,
        session: AsyncSession,
        *,
        task_id: str,
        charge_key: str,
        event_key: str,
        tokens: int,
        cache_read: int,
        cache_creation: int,
        chat_id: str,
        incurred_at: datetime | None,
    ) -> bool:
        """核对同身份成本是否已结算；相同重放幂等，冲突显式报错。"""
        cost_key = ledger_cost_key(charge_key, event_key)
        cost_id = cost_event_id(task_id, cost_key)
        row = (
            (await session.execute(select(cost_t).where(cost_t.c.id == cost_id)))
            .mappings()
            .first()
        )
        if row is None:
            return False
        mismatch = (
            row["pool"] != "delegate"
            or float(row["amount"]) != 0.0
            or int(row["tokens"] or 0) != tokens
            or int(row["input_tokens"] or 0) != 0
            or int(row["cache_read_tokens"] or 0) != cache_read
            or int(row["cache_creation_tokens"] or 0) != cache_creation
            or row["chat_id"] != chat_id
            or row["task_id"] != task_id
        )
        if not mismatch and incurred_at is not None:
            stored = row["created_at"]
            if isinstance(stored, datetime):
                stored_utc = (
                    stored.replace(tzinfo=UTC)
                    if stored.tzinfo is None
                    else stored.astimezone(UTC)
                )
            else:
                stored_utc = None
            expected = (
                incurred_at.replace(tzinfo=UTC)
                if incurred_at.tzinfo is None
                else incurred_at.astimezone(UTC)
            )
            if stored_utc != expected:
                mismatch = True
        if mismatch:
            raise RuntimeError(
                "settled cost event identity conflict: "
                f"{task_id}/{charge_key}/{event_key}"
            )
        return True

    async def add_pending_cost(
        self,
        task_id: str,
        *,
        tokens: int,
        cache_read: int = 0,
        cache_creation: int = 0,
        chat_id: str | None = None,
        cost_key: str = "late",
        incurred_at: datetime | None = None,
        event_key: str | None = None,
    ) -> bool:
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return False
        tokens = max(0, tokens)
        cache_read = max(0, cache_read)
        cache_creation = max(0, cache_creation)
        resolved_event = event_key or usage_event_key(
            tokens, cache_read, cache_creation
        )
        requested = (tokens, cache_read, cache_creation)
        now = datetime.now(UTC)
        async with self._db.transaction() as s:
            if self._db.dialect == "sqlite":
                await self._db.acquire_write_lock(s)
            row = (
                (
                    await s.execute(
                        select(t.c.chat_id).where(t.c.id == task_id).with_for_update()
                    )
                )
                .mappings()
                .first()
            )
            delegate_chat = str(row["chat_id"]) if row is not None else None
            existing = await self.lock_pending_entry(task_id, cost_key, session=s)
            if existing is not None:
                pending_row: dict[str, Any] | None = existing
                resolved_chat = (
                    delegate_chat
                    if delegate_chat is not None
                    else chat_id
                    if chat_id is not None
                    else str(existing["chat_id"])
                )
            else:
                pending_row = None
                resolved_chat = delegate_chat if delegate_chat is not None else chat_id
            if resolved_chat is None:
                return False
            if await self._legacy_absorbed(
                s,
                task_id=task_id,
                charge_key=cost_key,
                incurred_at=incurred_at,
            ):
                return True
            settled = await self._settled_event_state(
                s,
                task_id=task_id,
                charge_key=cost_key,
                event_key=resolved_event,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                chat_id=str(resolved_chat),
                incurred_at=incurred_at,
            )
            if settled:
                if pending_row is not None:
                    stored = (
                        (
                            await s.execute(
                                select(pce_t)
                                .where(pce_t.c.task_id == task_id)
                                .where(pce_t.c.charge_key == cost_key)
                                .where(pce_t.c.event_key == resolved_event)
                            )
                        )
                        .mappings()
                        .first()
                    )
                    if stored is not None and not _pending_event_matches(
                        stored, requested, incurred_at
                    ):
                        raise RuntimeError(
                            "pending_cost 增量事件身份冲突 "
                            "(cost event identity conflict)："
                            f"{task_id}/{cost_key}/{resolved_event}"
                        )
                return True
            if pending_row is None:
                pending_row = await self._ensure_pending_row(
                    s,
                    task_id=task_id,
                    charge_key=cost_key,
                    chat_id=str(resolved_chat),
                    now=now,
                )
            else:
                await self._ensure_legacy_events(s, pending_row, now=now)
            stored = (
                (
                    await s.execute(
                        select(pce_t)
                        .where(pce_t.c.task_id == task_id)
                        .where(pce_t.c.charge_key == cost_key)
                        .where(pce_t.c.event_key == resolved_event)
                    )
                )
                .mappings()
                .first()
            )
            if stored is not None:
                if _pending_event_matches(stored, requested, incurred_at):
                    return True
                raise RuntimeError(
                    f"pending_cost 增量事件身份冲突 "
                    f"(cost event identity conflict)：{task_id}/{cost_key}/"
                    f"{resolved_event}"
                )
            await s.execute(
                self._insert_cls(self._db.dialect)(pce_t).values(
                    task_id=task_id,
                    charge_key=cost_key,
                    event_key=resolved_event,
                    chat_id=str(resolved_chat),
                    tokens=tokens,
                    cache_read=cache_read,
                    cache_creation=cache_creation,
                    incurred_at=incurred_at or now,
                    created_at=now,
                    updated_at=now,
                )
            )
            await self._mark_verified_event(
                s,
                task_id=task_id,
                charge_key=cost_key,
                event_key=resolved_event,
                now=now,
            )
            await self._recompute_pending_row(
                s,
                task_id=task_id,
                charge_key=cost_key,
                chat_id=str(pending_row["chat_id"]),
                now=now,
            )
            await self._sync_pending_mirror(s, task_id, now=now)
            return True

    async def add_pending_events(
        self,
        task_id: str,
        events: list[dict[str, Any]],
        *,
        chat_id: str | None = None,
        cost_key: str = "base",
    ) -> bool:
        """批量追加台账增量事件（结算前保持幂等且负载不可冲突）。"""
        if not events:
            return False
        normalized: list[dict[str, Any]] = []
        for index, event in enumerate(events):
            tokens = max(0, int(event.get("tokens") or 0))
            cache_read = max(0, int(event.get("cache_read") or 0))
            cache_creation = max(0, int(event.get("cache_creation") or 0))
            if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
                continue
            normalized.append(
                {
                    "event_key": str(event.get("event_key") or f"base:{index}"),
                    "tokens": tokens,
                    "cache_read": cache_read,
                    "cache_creation": cache_creation,
                    "incurred_at": event.get("incurred_at"),
                    "conflicted": bool(event.get("conflicted")),
                }
            )
        if not normalized:
            return False
        now = datetime.now(UTC)
        async with self._db.transaction() as s:
            if self._db.dialect == "sqlite":
                await self._db.acquire_write_lock(s)
            row = (
                (
                    await s.execute(
                        select(t.c.chat_id).where(t.c.id == task_id).with_for_update()
                    )
                )
                .mappings()
                .first()
            )
            delegate_chat = str(row["chat_id"]) if row is not None else None
            existing = await self.lock_pending_entry(task_id, cost_key, session=s)
            if existing is not None:
                pending_row: dict[str, Any] | None = existing
                resolved_chat = (
                    delegate_chat
                    if delegate_chat is not None
                    else chat_id
                    if chat_id is not None
                    else str(existing["chat_id"])
                )
            else:
                pending_row = None
                resolved_chat = delegate_chat if delegate_chat is not None else chat_id
            if resolved_chat is None:
                return False
            absorbed_keys: set[str] = set()
            for event in normalized:
                if await self._legacy_absorbed(
                    s,
                    task_id=task_id,
                    charge_key=cost_key,
                    incurred_at=event["incurred_at"],
                ):
                    absorbed_keys.add(str(event["event_key"]))
            if len(absorbed_keys) == len(normalized):
                return True
            settled_keys: set[str] = set()
            for event in normalized:
                if str(event["event_key"]) in absorbed_keys:
                    continue
                settled = await self._settled_event_state(
                    s,
                    task_id=task_id,
                    charge_key=cost_key,
                    event_key=str(event["event_key"]),
                    tokens=int(event["tokens"]),
                    cache_read=int(event["cache_read"]),
                    cache_creation=int(event["cache_creation"]),
                    chat_id=str(resolved_chat),
                    incurred_at=event["incurred_at"],
                )
                if settled:
                    settled_keys.add(str(event["event_key"]))
            if pending_row is None and (
                len(settled_keys) + len(absorbed_keys) == len(normalized)
            ):
                return True
            if pending_row is None:
                pending_row = await self._ensure_pending_row(
                    s,
                    task_id=task_id,
                    charge_key=cost_key,
                    chat_id=str(resolved_chat),
                    now=now,
                )
            else:
                await self._ensure_legacy_events(s, pending_row, now=now)
            for event in normalized:
                if str(event["event_key"]) in absorbed_keys:
                    continue
                stored = (
                    (
                        await s.execute(
                            select(pce_t)
                            .where(pce_t.c.task_id == task_id)
                            .where(pce_t.c.charge_key == cost_key)
                            .where(pce_t.c.event_key == event["event_key"])
                        )
                    )
                    .mappings()
                    .first()
                )
                if stored is not None:
                    requested = (
                        int(event["tokens"]),
                        int(event["cache_read"]),
                        int(event["cache_creation"]),
                    )
                    if not _pending_event_matches(
                        stored, requested, event["incurred_at"]
                    ):
                        raise RuntimeError(
                            "pending_cost 增量事件身份冲突 "
                            "(cost event identity conflict)："
                            f"{task_id}/{cost_key}/{event['event_key']}"
                        )
                    continue
                if event["event_key"] in settled_keys:
                    continue
                await s.execute(
                    self._insert_cls(self._db.dialect)(pce_t).values(
                        task_id=task_id,
                        charge_key=cost_key,
                        event_key=event["event_key"],
                        chat_id=str(resolved_chat),
                        tokens=event["tokens"],
                        cache_read=event["cache_read"],
                        cache_creation=event["cache_creation"],
                        incurred_at=event["incurred_at"] or now,
                        created_at=now,
                        updated_at=now,
                    )
                )
                await self._mark_verified_event(
                    s,
                    task_id=task_id,
                    charge_key=cost_key,
                    event_key=str(event["event_key"]),
                    now=now,
                )
            for event in normalized:
                if not event.get("conflicted"):
                    continue
                event_key = str(event["event_key"])
                conflict_id, detail = _event_conflict_id(
                    task_id, cost_key, event_key, event
                )
                exists = (
                    await s.execute(select(pcc_t.c.id).where(pcc_t.c.id == conflict_id))
                ).scalar_one_or_none()
                if exists is None:
                    await s.execute(
                        pcc_t.insert().values(
                            id=conflict_id,
                            task_id=task_id,
                            charge_key=cost_key,
                            kind="event_identity_conflict",
                            event_key=event_key,
                            detail=detail,
                            created_at=now,
                        )
                    )
            await self._recompute_pending_row(
                s,
                task_id=task_id,
                charge_key=cost_key,
                chat_id=str(pending_row["chat_id"]),
                now=now,
            )
            await self._sync_pending_mirror(s, task_id, now=now)
            return True

    async def cancel_pending_callback(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .where(t.c.state == "callback_pending")
            .values(
                state="cancelled",
                pending_state=None,
                result=None,
                cancel_requested=False,
                updated_at=datetime.now(UTC),
            )
        )
        if session is not None:
            result = cast("CursorResult[Any]", await session.execute(stmt))
            return bool(result.rowcount)
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def complete_pending_callback(
        self, task_id: str, *, session: AsyncSession | None = None
    ) -> bool:
        # 历史行没有原始终态：回投成功不把未知执行结果当作 done。
        target = func.coalesce(t.c.pending_state, "uncertain")
        stmt = (
            update(t)
            .where(t.c.id == task_id)
            .where(t.c.state == "callback_pending")
            .values(
                state=target,
                pending_state=None,
                result=case((target == "failed", None), else_=t.c.result),
                cancel_requested=False,
                updated_at=datetime.now(UTC),
            )
        )
        if session is not None:
            result = cast("CursorResult[Any]", await session.execute(stmt))
            return bool(result.rowcount)
        async with self._db.session() as s:
            result = cast("CursorResult[Any]", await s.execute(stmt))
        return bool(result.rowcount)

    async def by_id(self, task_id: str) -> dict | None:
        async with self._db.session() as s:
            row = (
                (await s.execute(select(t).where(t.c.id == task_id))).mappings().first()
            )
        return dict(row) if row else None

    async def latest_running(self, chat_id: str) -> dict | None:
        async with self._db.session() as s:
            row = (
                (
                    await s.execute(
                        select(t)
                        .where(t.c.chat_id == chat_id)
                        .where(t.c.state == "running")
                        .order_by(t.c.created_at.desc())
                    )
                )
                .mappings()
                .first()
            )
        return dict(row) if row else None

    async def running(self) -> list[dict]:
        async with self._db.session() as s:
            rows = (
                (await s.execute(select(t).where(t.c.state == "running")))
                .mappings()
                .all()
            )
        return [dict(row) for row in rows]
