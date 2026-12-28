"""待账历史账本：runtime 签发唯一的授权事实，旧来源只作 legacy 候选。

0056 之后新运行期以本模块读取/转换 ``pending_cost_history``，不再把旧
gate/proof/scope 当授权输入；兼容投影只能从历史账本单向重建。
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import delete, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.storage.cost import cost_event_id, ledger_cost_key, usage_event_key
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import pending_cost as pc_t
from dxkuma_agent.storage.tables import pending_cost_conflict as pcc_t
from dxkuma_agent.storage.tables import pending_cost_event as pce_t
from dxkuma_agent.storage.tables import pending_cost_gate_scope as pcgs_t
from dxkuma_agent.storage.tables import pending_cost_history as pch_t
from dxkuma_agent.storage.tables import pending_cost_history_audit as pcha_t
from dxkuma_agent.storage.tables import pending_cost_history_identity as pchi_t
from dxkuma_agent.storage.tables import pending_cost_proof as pcp_t
from dxkuma_agent.storage.tables import pending_cost_proof_gate as pcg_t
from dxkuma_agent.storage.tables import pending_cost_proof_required as pcr_t
from dxkuma_agent.storage.tables import pending_cost_verified as pcv_t
from dxkuma_agent.storage.tables import pending_cost_verified_event as pcve_t

HISTORY_ACTIVE = "active"
HISTORY_AUTHORIZED = "authorized"
HISTORY_LEGACY = "legacy_unverified"
HISTORY_DISPUTED = "disputed"
HISTORY_RETIRED = "retired"

ORIGIN_RUNTIME_NEW = "runtime_new"
ORIGIN_RUNTIME_ADOPTED = "runtime_adopted"
ORIGIN_MIGRATION_LEGACY = "migration_legacy"


def json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return list(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def int3(value: Any) -> list[int] | None:
    if not isinstance(value, list) or len(value) != 3:
        return None
    if not all(
        isinstance(item, int) and not isinstance(item, bool) and item >= 0
        for item in value
    ):
        return None
    return [int(item) for item in value]


def as_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (
            value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        )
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


def iso_time(value: Any) -> str | None:
    parsed = as_utc(value)
    return parsed.isoformat() if parsed is not None else None


def event_fact(
    values: list[int] | tuple[int, int, int],
    chat_id: Any,
    incurred_at: Any,
) -> dict[str, Any]:
    dims = [max(0, int(item)) for item in values]
    return {
        "values": dims,
        "chat_id": str(chat_id or ""),
        "incurred_at": iso_time(incurred_at),
    }


def normalize_fact(value: Any) -> dict[str, Any] | None:
    obj = json_obj(value)
    values = int3(obj.get("values"))
    if values is None:
        return None
    chat_id = obj.get("chat_id")
    if not isinstance(chat_id, str):
        return None
    raw_time = obj.get("incurred_at")
    if raw_time is not None and as_utc(raw_time) is None:
        return None
    return {
        "values": values,
        "chat_id": chat_id,
        "incurred_at": iso_time(raw_time),
    }


def dims_of_fact(fact: Any) -> list[int]:
    obj = json_obj(fact)
    values = int3(obj.get("values"))
    return values if values is not None else [0, 0, 0]


def residual_signature(
    charge_key: str, values: list[int] | tuple[int, int, int]
) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def fallback_guard_key(charge_key: str, values: list[int]) -> str:
    if charge_key == "base":
        return "base"
    return usage_event_key(values[0], values[1], values[2])


def insert_cls(dialect: str) -> Any:
    return sqlite_insert if dialect == "sqlite" else pg_insert


def _dialect(session: AsyncSession) -> str:
    return str(session.get_bind().dialect.name)


def audit_id() -> str:
    return uuid.uuid4().hex


def audit_values(
    *,
    task_id: str,
    charge_key: str,
    revision: int,
    actor: str,
    action: str,
    reason: str | None,
    before: Any,
    after: Any,
    now: datetime,
) -> dict[str, Any]:
    return {
        "id": audit_id(),
        "task_id": task_id,
        "charge_key": charge_key,
        "revision": revision,
        "actor": actor,
        "action": action,
        "reason": reason,
        "before": before,
        "after": after,
        "created_at": now,
    }


async def append_audit(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    revision: int,
    actor: str,
    action: str,
    reason: str | None,
    before: Any,
    after: Any,
    now: datetime,
) -> None:
    await session.execute(
        pcha_t.insert().values(
            **audit_values(
                task_id=task_id,
                charge_key=charge_key,
                revision=revision,
                actor=actor,
                action=action,
                reason=reason,
                before=before,
                after=after,
                now=now,
            )
        )
    )


async def _load_history(
    session: AsyncSession, task_id: str, charge_key: str
) -> dict[str, Any] | None:
    row = (
        (
            await session.execute(
                select(pch_t)
                .where(pch_t.c.task_id == task_id)
                .where(pch_t.c.charge_key == charge_key)
            )
        )
        .mappings()
        .first()
    )
    return dict(row) if row is not None else None


async def _load_pending(
    session: AsyncSession, task_id: str, charge_key: str
) -> dict[str, Any] | None:
    row = (
        (
            await session.execute(
                select(pc_t)
                .where(pc_t.c.task_id == task_id)
                .where(pc_t.c.charge_key == charge_key)
            )
        )
        .mappings()
        .first()
    )
    return dict(row) if row is not None else None


async def _load_live_events(
    session: AsyncSession, task_id: str, charge_key: str
) -> dict[str, dict[str, Any]]:
    rows = (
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
                .order_by(pce_t.c.event_key)
            )
        )
        .mappings()
        .all()
    )
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = str(row["event_key"])
        result[key] = event_fact(
            [
                max(0, int(row["tokens"] or 0)),
                max(0, int(row["cache_read"] or 0)),
                max(0, int(row["cache_creation"] or 0)),
            ],
            row["chat_id"],
            row["incurred_at"],
        )
    return result


async def _charge_cost_rows(
    session: AsyncSession, task_id: str, charge_key: str
) -> list[dict[str, Any]]:
    rows = (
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
                    cost_t.c.chat_id,
                    cost_t.c.created_at,
                )
                .where(cost_t.c.pool == "delegate")
                .where(cost_t.c.task_id == task_id)
                .where(cost_t.c.charge_key == charge_key)
                .order_by(cost_t.c.id)
            )
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]


async def _paid_snapshot(
    session: AsyncSession, task_id: str, charge_key: str
) -> tuple[list[str], list[int]]:
    rows = await _charge_cost_rows(session, task_id, charge_key)
    ids: list[str] = []
    total = [0, 0, 0]
    for row in rows:
        ids.append(str(row["id"]))
        total[0] += max(0, int(row["tokens"] or 0))
        total[1] += max(0, int(row["cache_read_tokens"] or 0))
        total[2] += max(0, int(row["cache_creation_tokens"] or 0))
    return ids, total


async def _event_total(auth: dict[str, Any]) -> list[int]:
    total = [0, 0, 0]
    for fact in auth.values():
        values = dims_of_fact(fact)
        for index in range(3):
            total[index] += values[index]
    return total


async def _existing_tables(session: AsyncSession, names: list[str]) -> set[str]:
    if not names:
        return set()
    params = {f"name_{index}": name for index, name in enumerate(names)}
    placeholders = ", ".join(f":{key}" for key in params)
    dialect = _dialect(session)
    if dialect == "sqlite":
        sql = (
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            f"AND name IN ({placeholders})"
        )
    else:
        sql = (
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = current_schema() "
            f"AND table_name IN ({placeholders})"
        )
    rows = (await session.execute(text(sql), params)).all()
    present = {str(row[0]) for row in rows}
    return {name for name in names if name in present}


async def sync_compat_projections(
    session: AsyncSession,
    task_id: str,
    charge_key: str,
    history: dict[str, Any],
    *,
    now: datetime,
) -> None:
    """从 history 单向重建旧版可消费的 v3 投影；不读旧投影作为输入。"""
    state = str(history.get("state") or "")
    scope_keys = [str(key) for key in json_list(history.get("scope_keys"))]
    auth_raw = json_obj(history.get("authorized_events"))
    auth: dict[str, dict[str, Any]] = {}
    for key, fact in auth_raw.items():
        normalized = normalize_fact(fact)
        if normalized is not None:
            auth[str(key)] = normalized
    projected_keys: set[str] = set()
    if state in {HISTORY_ACTIVE, HISTORY_AUTHORIZED}:
        projected_keys = set(auth)
    required_keys = sorted(set(scope_keys) | set(auth))
    names = {
        table.name: table for table in (pcp_t, pcr_t, pcve_t, pcg_t, pcgs_t, pcv_t)
    }
    present = await _existing_tables(session, sorted(names))
    for name in (pcp_t.name, pcr_t.name, pcve_t.name, pcg_t.name, pcgs_t.name):
        if name not in present:
            continue
        table = names[name]
        await session.execute(
            delete(table)
            .where(table.c.task_id == task_id)
            .where(table.c.charge_key == charge_key)
        )
    # verified group only if at least one projected proof exists
    if pcv_t.name in present:
        if projected_keys:
            await session.execute(
                insert_cls(_dialect(session))(pcv_t)
                .values(task_id=task_id, charge_key=charge_key, created_at=now)
                .on_conflict_do_nothing(
                    index_elements=[pcv_t.c.task_id, pcv_t.c.charge_key]
                )
            )
        else:
            await session.execute(
                delete(pcv_t)
                .where(pcv_t.c.task_id == task_id)
                .where(pcv_t.c.charge_key == charge_key)
            )
    if pcr_t.name in present:
        for key in required_keys:
            await session.execute(
                insert_cls(_dialect(session))(pcr_t)
                .values(
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=key,
                    created_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        pcr_t.c.task_id,
                        pcr_t.c.charge_key,
                        pcr_t.c.event_key,
                    ]
                )
            )
    if not projected_keys:
        return
    event_total = await _event_total(auth)
    paid_ids, paid_total = await _paid_snapshot(session, task_id, charge_key)
    baseline = [event_total[i] + paid_total[i] for i in range(3)]
    source = str(history.get("baseline_source") or "event_plus_paid_cost")
    for key in sorted(projected_keys):
        fact = auth[key]
        values = dims_of_fact(fact)
        detail = {
            "version": 3,
            "event_key": key,
            "event": values,
            "event_cost_id": cost_event_id(task_id, ledger_cost_key(charge_key, key)),
            "charge_total": event_total,
            "paid": paid_total,
            "paid_cost_ids": paid_ids,
            "baseline": baseline,
            "baseline_source": source,
        }
        if pcp_t.name in present:
            await session.execute(
                pcp_t.insert().values(
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=key,
                    kind="charge_conservation",
                    detail=detail,
                    created_at=now,
                )
            )
        if pcve_t.name in present:
            await session.execute(
                insert_cls(_dialect(session))(pcve_t)
                .values(
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=key,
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


async def _identity_hit(session: AsyncSession, task_id: str, charge_key: str) -> bool:
    row = (
        await session.execute(
            select(pchi_t.c.task_id)
            .where(pchi_t.c.task_id == task_id)
            .where(pchi_t.c.charge_key == charge_key)
        )
    ).first()
    return row is not None


async def _has_legacy_artifacts(
    session: AsyncSession, task_id: str, charge_key: str
) -> bool:
    tables = (pcg_t, pcgs_t, pcp_t, pcr_t, pcc_t)
    present = await _existing_tables(session, [table.name for table in tables])
    for table in tables:
        if table.name not in present:
            continue
        row = (
            await session.execute(
                select(table.c.task_id)
                .where(table.c.task_id == task_id)
                .where(table.c.charge_key == charge_key)
                .limit(1)
            )
        ).first()
        if row is not None:
            return True
    return False


async def _conditional_update(
    session: AsyncSession,
    task_id: str,
    charge_key: str,
    expected_revision: int,
    values: dict[str, Any],
) -> bool:
    result = await session.execute(
        update(pch_t)
        .where(pch_t.c.task_id == task_id)
        .where(pch_t.c.charge_key == charge_key)
        .where(pch_t.c.revision == expected_revision)
        .values(revision=expected_revision + 1, **values)
    )
    return bool(getattr(result, "rowcount", 0))


async def _transition(
    session: AsyncSession,
    *,
    history: dict[str, Any],
    task_id: str,
    charge_key: str,
    actor: str,
    action: str,
    reason: str,
    values: dict[str, Any],
    now: datetime,
) -> dict[str, Any] | None:
    expected = int(history["revision"])
    if not await _conditional_update(
        session, task_id, charge_key, expected, {**values, "updated_at": now}
    ):
        return None
    before = _summary(history)
    after = {
        "state": values.get("state", history.get("state")),
        "revision": expected + 1,
        "scope_keys": values.get("scope_keys", history.get("scope_keys")),
        "authorized_events": values.get(
            "authorized_events", history.get("authorized_events")
        ),
        "origin": values.get("origin", history.get("origin")),
    }
    await append_audit(
        session,
        task_id=task_id,
        charge_key=charge_key,
        revision=expected + 1,
        actor=actor,
        action=action,
        reason=reason,
        before=before,
        after=after,
        now=now,
    )
    history = {**history, **values, "revision": expected + 1, "updated_at": now}
    await sync_compat_projections(session, task_id, charge_key, history, now=now)
    return history


def _summary(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "state": row.get("state"),
        "origin": row.get("origin"),
        "revision": row.get("revision"),
        "scope_keys": json_list(row.get("scope_keys")),
        "authorized_events": json_obj(row.get("authorized_events")),
    }


async def _insert_runtime_history(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    pending: dict[str, Any],
    origin: str,
    live: dict[str, dict[str, Any]],
    now: datetime,
) -> dict[str, Any]:
    paid_ids, paid_total = await _paid_snapshot(session, task_id, charge_key)
    event_total = await _event_total(live)
    baseline = [event_total[i] + paid_total[i] for i in range(3)]
    charge_fact = {
        "chat_id": str(pending.get("chat_id") or ""),
        "incurred_at": iso_time(pending.get("incurred_at")),
    }
    history = {
        "task_id": task_id,
        "charge_key": charge_key,
        "revision": 1,
        "origin": origin,
        "state": HISTORY_ACTIVE,
        "scope_keys": sorted(live),
        "authorized_events": live,
        "candidate_events": live,
        "candidates": {"live_events": live},
        "charge_facts": charge_fact,
        "paid_cost_ids": paid_ids,
        "paid_total": paid_total,
        "baseline": baseline,
        "baseline_source": "event_plus_paid_cost",
        "created_at": now,
        "updated_at": now,
    }
    await session.execute(pch_t.insert().values(**history))
    await session.execute(
        update(pc_t)
        .where(pc_t.c.task_id == task_id)
        .where(pc_t.c.charge_key == charge_key)
        .values(history_state="runtime")
    )
    await append_audit(
        session,
        task_id=task_id,
        charge_key=charge_key,
        revision=1,
        actor=f"runtime:{origin}",
        action="issued",
        reason="runtime issued history",
        before=None,
        after=_summary(history),
        now=now,
    )
    await sync_compat_projections(session, task_id, charge_key, history, now=now)
    return history


async def record_runtime_event(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    created_pending: bool,
    now: datetime,
) -> None:
    """新版本正常写入事件时签发/扩展自己的 history；不改旧 live 值。"""
    pending = await _load_pending(session, task_id, charge_key)
    if pending is None:
        return
    live = await _load_live_events(session, task_id, charge_key)
    if not live:
        return
    history = await _load_history(session, task_id, charge_key)
    if history is None:
        marker = str(pending.get("history_state") or "")
        if (
            marker in {"legacy", "runtime"}
            or await _identity_hit(session, task_id, charge_key)
            or await _has_legacy_artifacts(session, task_id, charge_key)
        ):
            return
        origin = ORIGIN_RUNTIME_NEW if created_pending else ORIGIN_RUNTIME_ADOPTED
        await _insert_runtime_history(
            session,
            task_id=task_id,
            charge_key=charge_key,
            pending=pending,
            origin=origin,
            live=live,
            now=now,
        )
        return
    history = await converge_witnesses(
        session,
        task_id=task_id,
        charge_key=charge_key,
        history=history,
        now=now,
    )
    origin = str(history.get("origin") or "")
    state = str(history.get("state") or "")
    if state == HISTORY_RETIRED:
        paid_ids, paid_total = await _paid_snapshot(session, task_id, charge_key)
        event_total = await _event_total(live)
        await _transition(
            session,
            history=history,
            task_id=task_id,
            charge_key=charge_key,
            actor="runtime:issue",
            action="reissued",
            reason="new runtime event after retired history",
            values={
                "origin": (
                    origin
                    if origin in {ORIGIN_RUNTIME_NEW, ORIGIN_RUNTIME_ADOPTED}
                    else ORIGIN_RUNTIME_NEW
                ),
                "state": HISTORY_ACTIVE,
                "scope_keys": sorted(live),
                "authorized_events": live,
                "candidate_events": live,
                "candidates": {"live_events": live},
                "charge_facts": {
                    "chat_id": str(pending.get("chat_id") or ""),
                    "incurred_at": iso_time(pending.get("incurred_at")),
                },
                "paid_cost_ids": paid_ids,
                "paid_total": paid_total,
                "baseline": [event_total[i] + paid_total[i] for i in range(3)],
                "baseline_source": "event_plus_paid_cost",
            },
            now=now,
        )
        return
    if origin in {ORIGIN_RUNTIME_NEW, ORIGIN_RUNTIME_ADOPTED}:
        if state == HISTORY_ACTIVE:
            auth = json_obj(history.get("authorized_events"))
            for key, fact in auth.items():
                live_fact = live.get(str(key))
                if live_fact is None or normalize_fact(fact) != live_fact:
                    await _transition(
                        session,
                        history=history,
                        task_id=task_id,
                        charge_key=charge_key,
                        actor="runtime:issue",
                        action="disputed",
                        reason=f"history differs from live event {key}",
                        values={"state": HISTORY_DISPUTED},
                        now=now,
                    )
                    return
            merged = {str(key): live[key] for key in sorted(live)}
            paid_ids, paid_total = await _paid_snapshot(session, task_id, charge_key)
            event_total = await _event_total(merged)
            await _transition(
                session,
                history=history,
                task_id=task_id,
                charge_key=charge_key,
                actor="runtime:issue",
                action="event_issued",
                reason="runtime event appended",
                values={
                    "scope_keys": sorted(merged),
                    "authorized_events": merged,
                    "candidate_events": merged,
                    "charge_facts": {
                        "chat_id": str(pending.get("chat_id") or ""),
                        "incurred_at": iso_time(pending.get("incurred_at")),
                    },
                    "paid_cost_ids": paid_ids,
                    "paid_total": paid_total,
                    "baseline": [event_total[i] + paid_total[i] for i in range(3)],
                },
                now=now,
            )
        return
    # legacy_unverified/disputed/authorized: new runtime keys remain untracked
    # independent events; reconciliation/authorized projections cover only
    # explicitly authorized keys.  Nothing to update here.


async def _transition_disputed(
    session: AsyncSession,
    history: dict[str, Any],
    *,
    task_id: str,
    charge_key: str,
    reason: str,
    now: datetime,
) -> dict[str, Any]:
    if str(history.get("state")) == HISTORY_DISPUTED:
        return history
    updated = await _transition(
        session,
        history=history,
        task_id=task_id,
        charge_key=charge_key,
        actor="runtime:validate",
        action="disputed",
        reason=reason,
        values={"state": HISTORY_DISPUTED},
        now=now,
    )
    return (
        updated
        if updated is not None
        else (await _load_history(session, task_id, charge_key)) or history
    )


async def _witness_matches(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    key: str,
    fact: dict[str, Any],
) -> bool:
    values = dims_of_fact(fact)
    if not any(values):
        return True
    cost_id = cost_event_id(task_id, ledger_cost_key(charge_key, key))
    row = (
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
                    cost_t.c.chat_id,
                    cost_t.c.created_at,
                ).where(cost_t.c.id == cost_id)
            )
        )
        .mappings()
        .first()
    )
    if row is None:
        return False
    if (
        str(row["pool"]) != "delegate"
        or str(row["task_id"]) != task_id
        or str(row["charge_key"] or "") != charge_key
    ):
        return False
    dims = [
        max(0, int(row["tokens"] or 0)),
        max(0, int(row["cache_read_tokens"] or 0)),
        max(0, int(row["cache_creation_tokens"] or 0)),
    ]
    if dims != values:
        return False
    fact_chat = str(fact.get("chat_id") or "")
    if fact_chat and str(row["chat_id"] or "") != fact_chat:
        return False
    fact_time = as_utc(fact.get("incurred_at"))
    if fact_time is not None and as_utc(row["created_at"]) != fact_time:
        return False
    return True


async def converge_witnesses(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    history: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    """旧应用/正式消费者已经写下确定性 cost 行的 key 记 completed，不授信候选。"""
    if str(history.get("state")) == HISTORY_RETIRED:
        return history
    live = await _load_live_events(session, task_id, charge_key)
    scope_keys = [str(key) for key in json_list(history.get("scope_keys"))]
    auth_raw = json_obj(history.get("authorized_events"))
    auth: dict[str, Any] = {
        str(key): fact
        for key, fact in auth_raw.items()
        if not key.startswith("__guard__")
    }
    candidate_events = json_obj(history.get("candidate_events"))
    completed: list[str] = []
    for key in scope_keys:
        if key in live:
            continue
        fact = normalize_fact(auth.get(key))
        if fact is None:
            fact = normalize_fact(candidate_events.get(key))
        if fact is None:
            continue
        if await _witness_matches(
            session, task_id=task_id, charge_key=charge_key, key=key, fact=fact
        ):
            completed.append(key)
    if not completed:
        return history
    new_scope = [key for key in scope_keys if key not in set(completed)]
    new_auth = {key: fact for key, fact in auth.items() if key not in set(completed)}
    new_state = (
        HISTORY_RETIRED if not new_scope and not new_auth else str(history.get("state"))
    )
    updated = await _transition(
        session,
        history=history,
        task_id=task_id,
        charge_key=charge_key,
        actor="witness",
        action="completed",
        reason="formal cost witness: " + ",".join(sorted(completed)),
        values={
            "state": new_state,
            "scope_keys": new_scope,
            "authorized_events": new_auth,
        },
        now=now,
    )
    return (
        updated
        if updated is not None
        else (await _load_history(session, task_id, charge_key)) or history
    )


async def _validate_active(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    history: dict[str, Any],
) -> tuple[bool, str]:
    pending = await _load_pending(session, task_id, charge_key)
    if pending is None:
        return False, "pending missing"
    live = await _load_live_events(session, task_id, charge_key)
    scope_keys = [str(key) for key in json_list(history.get("scope_keys"))]
    auth_raw = json_obj(history.get("authorized_events"))
    auth: dict[str, dict[str, Any]] = {}
    for key in scope_keys:
        fact = normalize_fact(auth_raw.get(key))
        if fact is None:
            return False, f"authorized event missing for {key}"
        auth[key] = fact
    charge_fact = json_obj(history.get("charge_facts"))
    if str(pending.get("chat_id") or "") != str(
        charge_fact.get("chat_id") or ""
    ) or as_utc(pending.get("incurred_at")) != as_utc(charge_fact.get("incurred_at")):
        return False, "pending attribution differs from history"
    for key in scope_keys:
        live_fact = live.get(key)
        if live_fact is None:
            return False, f"live event missing for {key}"
        if live_fact != auth[key]:
            return False, f"live event differs for {key}"
    live_total = [0, 0, 0]
    for fact in live.values():
        values = dims_of_fact(fact)
        for index in range(3):
            live_total[index] += values[index]
    pending_total = [
        max(0, int(pending.get("tokens") or 0)),
        max(0, int(pending.get("cache_read") or 0)),
        max(0, int(pending.get("cache_creation") or 0)),
    ]
    if pending_total != live_total:
        return False, "pending aggregate differs from live events"
    paid_ids = [str(item) for item in json_list(history.get("paid_cost_ids"))]
    paid_total = int3(json_list(history.get("paid_total")))
    if paid_total is None:
        return False, "history paid_total invalid"
    if paid_ids:
        rows = (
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
                    .where(cost_t.c.id.in_(sorted(set(paid_ids))))
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                    .where(cost_t.c.charge_key == charge_key)
                )
            )
            .mappings()
            .all()
        )
        by_id = {str(row["id"]): row for row in rows}
        total = [0, 0, 0]
        for cost_id in paid_ids:
            row = by_id.get(cost_id)
            if row is None:
                return False, f"paid cost missing {cost_id}"
            total[0] += max(0, int(row["tokens"] or 0))
            total[1] += max(0, int(row["cache_read_tokens"] or 0))
            total[2] += max(0, int(row["cache_creation_tokens"] or 0))
        if total != paid_total:
            return False, "paid cost differs from history"
    elif any(paid_total):
        return False, "paid cost ids missing"
    baseline = int3(json_list(history.get("baseline")))
    if baseline is not None:
        event_total = await _event_total(auth)
        if baseline != [event_total[i] + paid_total[i] for i in range(3)]:
            return False, "baseline differs from history equation"
    return True, ""


async def blocked_events(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    events: list[dict[str, Any]],
    now: datetime,
) -> set[str]:
    provided_keys = {str(event["event_key"]) for event in events}
    pending = await _load_pending(session, task_id, charge_key)
    if pending is None:
        return set()
    history = await _load_history(session, task_id, charge_key)
    if history is None:
        marker = str(pending.get("history_state") or "")
        if (
            marker in {"legacy", "runtime"}
            or await _identity_hit(session, task_id, charge_key)
            or await _has_legacy_artifacts(session, task_id, charge_key)
        ):
            return provided_keys
        live = await _load_live_events(session, task_id, charge_key)
        if not live:
            live = {}
            for event in events:
                live[str(event["event_key"])] = event_fact(
                    [
                        max(0, int(event.get("tokens") or 0)),
                        max(0, int(event.get("cache_read") or 0)),
                        max(0, int(event.get("cache_creation") or 0)),
                    ],
                    event.get("chat_id"),
                    event.get("incurred_at"),
                )
        await _insert_runtime_history(
            session,
            task_id=task_id,
            charge_key=charge_key,
            pending=pending,
            origin=ORIGIN_RUNTIME_ADOPTED,
            live=live,
            now=now,
        )
        return set()
    if str(history.get("state")) == HISTORY_RETIRED:
        return set()
    history = await converge_witnesses(
        session, task_id=task_id, charge_key=charge_key, history=history, now=now
    )
    state = str(history.get("state"))
    if state == HISTORY_RETIRED:
        return set()
    scope_keys = {str(key) for key in json_list(history.get("scope_keys"))}
    if state in {HISTORY_LEGACY, HISTORY_DISPUTED}:
        if not scope_keys:
            return set()
        if scope_keys <= provided_keys:
            return scope_keys
        return provided_keys | scope_keys
    if state in {HISTORY_ACTIVE, HISTORY_AUTHORIZED}:
        valid, reason = await _validate_active(
            session,
            task_id=task_id,
            charge_key=charge_key,
            history=history,
        )
        if not valid:
            history = await _transition_disputed(
                session,
                history,
                task_id=task_id,
                charge_key=charge_key,
                reason=reason,
                now=now,
            )
            scope_keys = {str(key) for key in json_list(history.get("scope_keys"))}
            if scope_keys <= provided_keys:
                return scope_keys
            return provided_keys | scope_keys
        return set()
    return provided_keys


async def complete_settled(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    settled_keys: set[str],
    now: datetime,
    actor: str = "runtime:flush",
) -> None:
    history = await _load_history(session, task_id, charge_key)
    if history is None or str(history.get("state")) == HISTORY_RETIRED:
        return
    scope_keys = [str(key) for key in json_list(history.get("scope_keys"))]
    auth_raw = json_obj(history.get("authorized_events"))
    changed = False
    new_scope = []
    for key in scope_keys:
        if key in settled_keys:
            changed = True
        else:
            new_scope.append(key)
    new_auth = {}
    for key, fact in auth_raw.items():
        if str(key) in settled_keys:
            changed = True
        else:
            new_auth[str(key)] = fact
    for key in settled_keys:
        if key in scope_keys or key in auth_raw:
            changed = True
    if not changed:
        return
    new_state = (
        HISTORY_RETIRED if not new_scope and not new_auth else str(history.get("state"))
    )
    await _transition(
        session,
        history=history,
        task_id=task_id,
        charge_key=charge_key,
        actor=actor,
        action="settled",
        reason="settled events: " + ",".join(sorted(settled_keys)),
        values={
            "state": new_state,
            "scope_keys": new_scope,
            "authorized_events": new_auth,
        },
        now=now,
    )


async def retire_charge(
    session: AsyncSession,
    *,
    task_id: str,
    charge_key: str,
    now: datetime,
    actor: str = "runtime:flush",
    action: str = "retired",
    reason: str = "charge settled",
) -> None:
    history = await _load_history(session, task_id, charge_key)
    if history is None:
        return
    if (
        str(history.get("state")) == HISTORY_RETIRED
        and not json_list(history.get("scope_keys"))
        and not json_obj(history.get("authorized_events"))
    ):
        await sync_compat_projections(session, task_id, charge_key, history, now=now)
        return
    await _transition(
        session,
        history=history,
        task_id=task_id,
        charge_key=charge_key,
        actor=actor,
        action=action,
        reason=reason,
        values={
            "state": HISTORY_RETIRED,
            "scope_keys": [],
            "authorized_events": {},
        },
        now=now,
    )


async def retire_task(
    session: AsyncSession,
    *,
    task_id: str,
    now: datetime,
    actor: str = "runtime:flush",
    action: str = "retired",
    reason: str = "task pending cleared",
) -> None:
    rows = (
        (await session.execute(select(pch_t).where(pch_t.c.task_id == task_id)))
        .mappings()
        .all()
    )
    for row in rows:
        history = dict(row)
        if (
            str(history.get("state")) == HISTORY_RETIRED
            and not json_list(history.get("scope_keys"))
            and not json_obj(history.get("authorized_events"))
        ):
            continue
        await _transition(
            session,
            history=history,
            task_id=task_id,
            charge_key=str(history["charge_key"]),
            actor=actor,
            action=action,
            reason=reason,
            values={
                "state": HISTORY_RETIRED,
                "scope_keys": [],
                "authorized_events": {},
            },
            now=now,
        )


async def reconcile_pending_history(
    db: Any,
    *,
    task_id: str,
    charge_key: str,
    expected_revision: int,
    operator: str,
    reason: str,
    candidate: str | None = None,
    events: dict[str, Any] | None = None,
    charge_facts: dict[str, Any] | None = None,
    basis: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """显式本地受权运维和解：单事务条件更新+审计+投影，失败全部回滚。"""
    if not str(operator).strip():
        raise ValueError("operator required")
    if not str(reason).strip():
        raise ValueError("reason required")
    if not str(basis or "").strip():
        raise ValueError("basis required")
    at = now or datetime.now(UTC)
    async with db.transaction() as session:
        row = (
            (
                await session.execute(
                    select(pch_t)
                    .where(pch_t.c.task_id == task_id)
                    .where(pch_t.c.charge_key == charge_key)
                    .with_for_update()
                )
            )
            .mappings()
            .first()
        )
        if row is None:
            raise ValueError("history row not found")
        history = dict(row)
        if str(history.get("origin")) != ORIGIN_MIGRATION_LEGACY:
            raise ValueError("only migration_legacy history can be reconciled")
        if str(history.get("state")) not in {HISTORY_LEGACY, HISTORY_DISPUTED}:
            raise ValueError("history state is not reconcilable")
        if int(history.get("revision") or 0) != int(expected_revision):
            raise RuntimeError("history revision conflict")
        chosen: dict[str, dict[str, Any]]
        if candidate:
            candidates = json_obj(history.get("candidates"))
            source = json_obj(candidates.get(candidate))
            if not source:
                raise ValueError(f"candidate not found: {candidate}")
            chosen = {}
            for key, fact in source.items():
                normalized = normalize_fact(fact)
                if normalized is None:
                    raise ValueError(f"invalid candidate event: {key}")
                chosen[str(key)] = normalized
        elif events is not None:
            chosen = {}
            for key, fact in events.items():
                normalized = normalize_fact(fact)
                if normalized is None:
                    raise ValueError(f"invalid selected event: {key}")
                chosen[str(key)] = normalized
        else:
            raise ValueError("candidate or explicit events required")
        if not chosen:
            raise ValueError("selected events empty")
        scope_keys = {str(key) for key in json_list(history.get("scope_keys"))}
        if scope_keys and set(chosen) != scope_keys:
            raise ValueError("selected events must cover historical scope keys")
        stored_facts = json_obj(history.get("charge_facts"))
        merged_facts = dict(stored_facts)
        if charge_facts:
            merged_facts.update(charge_facts)
        chosen_facts = {
            "chat_id": str(merged_facts.get("chat_id") or ""),
            "incurred_at": iso_time(merged_facts.get("incurred_at")),
        }
        paid_ids, paid_total = await _paid_snapshot(session, task_id, charge_key)
        event_total = await _event_total(chosen)
        baseline = [event_total[i] + paid_total[i] for i in range(3)]
        new_revision = int(expected_revision) + 1
        before = {
            **_summary(history),
            "candidate_events": json_obj(history.get("candidate_events")),
        }
        after = {
            "state": HISTORY_AUTHORIZED,
            "revision": new_revision,
            "origin": ORIGIN_MIGRATION_LEGACY,
            "scope_keys": sorted(chosen),
            "authorized_events": chosen,
            "charge_facts": chosen_facts,
            "selected": candidate or "explicit",
            "basis": basis,
            "operator": operator,
        }
        # 显式和解选定的候选成为授权事实：同一事务把 live/pending/mirror
        # 对齐到选定事实，旧版兼容投影与后续校验都消费这份已授权事实。
        live_pending = await _load_pending(session, task_id, charge_key)
        for key, fact in sorted(chosen.items()):
            values = dims_of_fact(fact)
            fact_chat = str(fact.get("chat_id") or "")
            fact_time = as_utc(fact.get("incurred_at"))
            stmt = (
                insert_cls(_dialect(session))(pce_t)
                .values(
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=key,
                    chat_id=fact_chat,
                    tokens=values[0],
                    cache_read=values[1],
                    cache_creation=values[2],
                    incurred_at=fact_time,
                    created_at=at,
                    updated_at=at,
                )
                .on_conflict_do_update(
                    index_elements=[
                        pce_t.c.task_id,
                        pce_t.c.charge_key,
                        pce_t.c.event_key,
                    ],
                    set_={
                        "chat_id": fact_chat,
                        "tokens": values[0],
                        "cache_read": values[1],
                        "cache_creation": values[2],
                        "incurred_at": fact_time,
                        "updated_at": at,
                    },
                )
            )
            await session.execute(stmt)
        await session.execute(
            delete(pce_t)
            .where(pce_t.c.task_id == task_id)
            .where(pce_t.c.charge_key == charge_key)
            .where(pce_t.c.event_key.notin_(sorted(chosen)))
        )
        totals = await _event_total(chosen)
        if live_pending is not None:
            await session.execute(
                update(pc_t)
                .where(pc_t.c.task_id == task_id)
                .where(pc_t.c.charge_key == charge_key)
                .values(
                    chat_id=chosen_facts["chat_id"],
                    tokens=totals[0],
                    cache_read=totals[1],
                    cache_creation=totals[2],
                    incurred_at=as_utc(chosen_facts["incurred_at"]),
                    updated_at=at,
                )
            )
            await session.execute(
                update(delegate_t)
                .where(delegate_t.c.id == task_id)
                .values(
                    cost_tokens=totals[0],
                    cost_cache_read=totals[1],
                    cost_cache_creation=totals[2],
                    updated_at=at,
                )
            )
        updated = await session.execute(
            update(pch_t)
            .where(pch_t.c.task_id == task_id)
            .where(pch_t.c.charge_key == charge_key)
            .where(pch_t.c.revision == expected_revision)
            .where(pch_t.c.state.in_([HISTORY_LEGACY, HISTORY_DISPUTED]))
            .values(
                revision=new_revision,
                state=HISTORY_AUTHORIZED,
                scope_keys=sorted(chosen),
                authorized_events=chosen,
                charge_facts=chosen_facts,
                paid_cost_ids=paid_ids,
                paid_total=paid_total,
                baseline=baseline,
                baseline_source="reconciled",
                updated_at=at,
            )
        )
        if not getattr(updated, "rowcount", 0):
            raise RuntimeError("history revision conflict")
        await append_audit(
            session,
            task_id=task_id,
            charge_key=charge_key,
            revision=new_revision,
            actor=f"ops:{operator}",
            action="reconciled",
            reason=reason,
            before=before,
            after=after,
            now=at,
        )
        history = {
            **history,
            "revision": new_revision,
            "state": HISTORY_AUTHORIZED,
            "scope_keys": sorted(chosen),
            "authorized_events": chosen,
            "charge_facts": chosen_facts,
            "paid_cost_ids": paid_ids,
            "paid_total": paid_total,
            "baseline": baseline,
            "baseline_source": "reconciled",
            "updated_at": at,
        }
        await sync_compat_projections(session, task_id, charge_key, history, now=at)
        return history
