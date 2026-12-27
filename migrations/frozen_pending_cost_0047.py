"""Frozen snapshot of the historical 0047/0048/0049 pending-cost helper.

This module mirrors the algorithm that was shipped in the parent revision
before 0050.  It intentionally depends only on the migration bind and
SQLAlchemy so later runtime helper edits cannot drift historical migrations.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import sqlalchemy as sa

logger = logging.getLogger("alembic.runtime.migration")

_DIMENSION_NAMES = ("tokens", "cache_read", "cache_creation")


def _dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return (
        max(0, int(row.get("tokens") or 0)),
        max(0, int(row.get("cache_read") or 0)),
        max(0, int(row.get("cache_creation") or 0)),
    )


def _paid_dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return (
        max(0, int(row.get("tokens") or 0)),
        max(0, int(row.get("cache_read_tokens") or 0)),
        max(0, int(row.get("cache_creation_tokens") or 0)),
    )


@dataclass(slots=True)
class PendingRepairPlan:
    expected_initial: tuple[int, int, int]
    conflict_keys: list[str] = field(default_factory=list)
    remaining: list[dict[str, Any]] = field(default_factory=list)
    residual: tuple[int, int, int] = (0, 0, 0)
    final: tuple[int, int, int] = (0, 0, 0)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    delete_pending: bool = False


def plan_pending_repair(
    expected: tuple[int, int, int],
    events: Sequence[Mapping[str, Any]],
    paid_by_key: Mapping[str, tuple[int, int, int]],
) -> PendingRepairPlan:
    initial = (
        max(0, int(expected[0])),
        max(0, int(expected[1])),
        max(0, int(expected[2])),
    )
    remaining_expected = list(initial)
    plan = PendingRepairPlan(expected_initial=initial)
    for event in events:
        item = dict(event)
        key = str(item.get("event_key"))
        if key in paid_by_key:
            plan.conflict_keys.append(key)
            paid = tuple(max(0, int(x)) for x in paid_by_key[key])
            detail = _dims(item)
            if detail != paid:
                plan.conflicts.append(
                    {
                        "kind": "event_amount_mismatch",
                        "event_key": key,
                        "detail": list(detail),
                        "paid": list(paid),
                    }
                )
            for index in range(3):
                if paid[index] > remaining_expected[index]:
                    plan.conflicts.append(
                        {
                            "kind": "paid_exceeds_aggregate",
                            "event_key": key,
                            "dimension": _DIMENSION_NAMES[index],
                            "paid": paid[index],
                            "expected": remaining_expected[index],
                        }
                    )
                remaining_expected[index] = max(
                    0, remaining_expected[index] - paid[index]
                )
        else:
            plan.remaining.append(item)
    totals = (
        sum(_dims(event)[0] for event in plan.remaining),
        sum(_dims(event)[1] for event in plan.remaining),
        sum(_dims(event)[2] for event in plan.remaining),
    )
    residual = (
        max(0, remaining_expected[0] - totals[0]),
        max(0, remaining_expected[1] - totals[1]),
        max(0, remaining_expected[2] - totals[2]),
    )
    final = (
        max(remaining_expected[0], totals[0]),
        max(remaining_expected[1], totals[1]),
        max(remaining_expected[2], totals[2]),
    )
    for index in range(3):
        excess = totals[index] - remaining_expected[index]
        if excess > 0:
            plan.conflicts.append(
                {
                    "kind": "dimension_overage",
                    "dimension": _DIMENSION_NAMES[index],
                    "events_total": totals[index],
                    "expected": remaining_expected[index],
                    "excess": excess,
                }
            )
    plan.residual = residual
    plan.final = final
    plan.delete_pending = bool(
        plan.conflict_keys and not plan.remaining and not any(final)
    )
    return plan


def cost_paid_dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return _paid_dims(row)


_PENDING = sa.Table(
    "pending_cost",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("incurred_at", sa.DateTime(timezone=True)),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

_EVENT = sa.Table(
    "pending_cost_event",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("incurred_at", sa.DateTime(timezone=True)),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

_COST = sa.Table(
    "cost",
    sa.MetaData(),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("input_tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_read_tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column(
        "cache_creation_tokens", sa.Integer(), nullable=False, server_default="0"
    ),
)

_LEGACY = sa.Table(
    "pending_cost_legacy",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False, server_default=""),
    sa.Column("tokens", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_read", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cache_creation", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("cutoff_at", sa.DateTime(timezone=True)),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

_CONFLICT = sa.Table(
    "pending_cost_conflict",
    sa.MetaData(),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("task_id", sa.String(64), nullable=False),
    sa.Column("charge_key", sa.String(32), nullable=False),
    sa.Column("kind", sa.String(32), nullable=False),
    sa.Column("event_key", sa.String(64)),
    sa.Column("detail", sa.JSON(), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)

_DELEGATE = sa.Table(
    "delegate_task",
    sa.MetaData(),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("cost_tokens", sa.Integer()),
    sa.Column("cost_cache_read", sa.Integer()),
    sa.Column("cost_cache_creation", sa.Integer()),
    sa.Column("updated_at", sa.DateTime(timezone=True)),
)

_META = sa.Table(
    "pending_cost_meta",
    sa.MetaData(),
    sa.Column("key", sa.String(64), primary_key=True),
    sa.Column("value", sa.Text(), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

_VERIFIED = sa.Table(
    "pending_cost_verified",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)

_PROVENANCE_KEY = "legacy_provenance"
_OLD_0047 = "old_0047"


def _has_table(bind: Any, name: str) -> bool:
    return name in sa.inspect(bind).get_table_names()


def _alembic_version(bind: Any) -> str | None:
    if not _has_table(bind, "alembic_version"):
        return None
    row = bind.execute(sa.text("SELECT version_num FROM alembic_version")).first()
    return str(row[0]) if row is not None else None


def _meta_value(bind: Any, key: str) -> str | None:
    if not _has_table(bind, "pending_cost_meta"):
        return None
    row = bind.execute(sa.select(_META.c.value).where(_META.c.key == key)).first()
    return str(row[0]) if row is not None else None


def _set_meta(bind: Any, key: str, value: str, now: datetime) -> None:
    if not _has_table(bind, "pending_cost_meta"):
        return
    exists = bind.execute(sa.select(_META.c.key).where(_META.c.key == key)).first()
    if exists is None:
        bind.execute(_META.insert().values(key=key, value=value, updated_at=now))
    else:
        bind.execute(
            _META.update().where(_META.c.key == key).values(value=value, updated_at=now)
        )


def mark_provenance(
    bind: Any,
    *,
    prior_legacy: bool,
    prior_conflict: bool,
    now: datetime | None = None,
) -> None:
    _META.create(bind=bind, checkfirst=True)
    _VERIFIED.create(bind=bind, checkfirst=True)
    if _meta_value(bind, _PROVENANCE_KEY) is None:
        version = _alembic_version(bind)
        if version is not None:
            if version == "0048":
                # 父版 0048 不写来源；留给 0050 按 0049 产生的冲突证据判定。
                return
            old = version == "0047"
        else:
            old = prior_legacy and not prior_conflict
        _set_meta(
            bind, _PROVENANCE_KEY, _OLD_0047 if old else "clean", now or datetime.now()
        )


def _event_key(
    charge_key: str, tokens: int, cache_read: int, cache_creation: int
) -> str:
    if charge_key == "base":
        return "base"
    payload = f"{max(0, tokens)}:{max(0, cache_read)}:{max(0, cache_creation)}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _cost_id(task_id: str, charge_key: str, event_key: str) -> str:
    if charge_key == "base" and event_key == "base":
        cost_key = "base"
    else:
        cost_key = f"{charge_key}:{event_key}"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:{cost_key}").hex


def _residual_key(
    charge_key: str,
    values: tuple[int, int, int],
    existing: set[str],
) -> str:
    if charge_key != "base":
        key = _event_key(charge_key, *values)
        if key not in existing:
            return key
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    key = hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]
    if key not in existing:
        return key
    counter = 1
    while True:
        candidate = hashlib.sha256(f"{payload}:{counter}".encode("ascii")).hexdigest()[
            :32
        ]
        if candidate not in existing:
            return candidate
        counter += 1


def _residual_signature(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _nonneg(value: Any) -> int:
    return max(0, int(value or 0))


def _row_time(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return fallback


def _record_conflicts(
    bind: Any,
    *,
    task_id: str,
    charge_key: str,
    conflicts: list[dict[str, Any]],
    now: datetime,
) -> None:
    if not conflicts or not _has_table(bind, "pending_cost_conflict"):
        return
    for conflict in conflicts:
        event_key = conflict.get("event_key")
        payload_key = json.dumps(
            [task_id, charge_key, conflict],
            sort_keys=True,
            ensure_ascii=False,
            default=str,
        )
        conflict_id = hashlib.sha256(payload_key.encode("utf-8")).hexdigest()[:32]
        exists = bind.execute(
            sa.select(_CONFLICT.c.id).where(_CONFLICT.c.id == conflict_id)
        ).first()
        if exists is not None:
            continue
        bind.execute(
            _CONFLICT.insert().values(
                id=conflict_id,
                task_id=task_id,
                charge_key=charge_key,
                kind=str(conflict.get("kind")),
                event_key=str(event_key) if event_key is not None else None,
                detail=conflict,
                created_at=now,
            )
        )
        logger.warning(
            "pending_cost conflict exposed: task=%s charge=%s kind=%s",
            task_id,
            charge_key,
            conflict.get("kind"),
        )


def _repair(bind: Any, now: datetime) -> None:
    if not _has_table(bind, "pending_cost") or not _has_table(
        bind, "pending_cost_event"
    ):
        return
    has_cost = _has_table(bind, "cost")
    last_task: str | None = None
    last_key: str | None = None
    while True:
        query = sa.select(_PENDING)
        if last_task is not None and last_key is not None:
            query = query.where(
                (_PENDING.c.task_id > last_task)
                | (
                    (_PENDING.c.task_id == last_task)
                    & (_PENDING.c.charge_key > last_key)
                )
            )
        page = (
            bind.execute(
                query.order_by(_PENDING.c.task_id, _PENDING.c.charge_key).limit(1000)
            )
            .mappings()
            .all()
        )
        if not page:
            break
        pending_rows = [dict(row) for row in page]
        last_task = str(page[-1]["task_id"])
        last_key = str(page[-1]["charge_key"])
        task_ids = sorted({str(row["task_id"]) for row in pending_rows})
        events_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
        all_event_ids: set[str] = set()
        for start in range(0, len(task_ids), 500):
            chunk = task_ids[start : start + 500]
            placeholders = ", ".join(f":t{index}" for index in range(len(chunk)))
            params = {f"t{index}": value for index, value in enumerate(chunk)}
            found = (
                bind.execute(
                    sa.text(
                        "SELECT task_id, charge_key, event_key, chat_id, tokens, "
                        "cache_read, cache_creation, incurred_at, created_at "
                        "FROM pending_cost_event "
                        f"WHERE task_id IN ({placeholders})"
                    ),
                    params,
                )
                .mappings()
                .all()
            )
            for item in found:
                row = dict(item)
                events_by_key.setdefault(
                    (str(row["task_id"]), str(row["charge_key"])), []
                ).append(row)
                all_event_ids.add(
                    _cost_id(
                        str(row["task_id"]),
                        str(row["charge_key"]),
                        str(row["event_key"]),
                    )
                )
        existing_cost_rows: dict[str, dict[str, Any]] = {}
        if has_cost and all_event_ids:
            ids = sorted(all_event_ids)
            for start in range(0, len(ids), 500):
                chunk = ids[start : start + 500]
                placeholders = ", ".join(f":c{index}" for index in range(len(chunk)))
                params = {f"c{index}": value for index, value in enumerate(chunk)}
                found = (
                    bind.execute(
                        sa.text(
                            "SELECT id, tokens, input_tokens, cache_read_tokens, "
                            "cache_creation_tokens FROM cost "
                            f"WHERE id IN ({placeholders})"
                        ),
                        params,
                    )
                    .mappings()
                    .all()
                )
                for item in found:
                    row = dict(item)
                    existing_cost_rows[str(row["id"])] = row

        page_affected: set[str] = set()
        legacy_rows: list[dict[str, Any]] = []
        for pending in pending_rows:
            task_id = str(pending["task_id"])
            charge_key = str(pending["charge_key"])
            chat_id = str(pending["chat_id"])
            expected = (
                max(0, int(pending["tokens"] or 0)),
                max(0, int(pending["cache_read"] or 0)),
                max(0, int(pending["cache_creation"] or 0)),
            )
            created_at = _row_time(pending["created_at"], now)
            events = events_by_key.get((task_id, charge_key), [])
            paid_by_key: dict[str, tuple[int, int, int]] = {}
            for event in events:
                key = str(event["event_key"])
                cost_row = existing_cost_rows.get(_cost_id(task_id, charge_key, key))
                if cost_row is not None:
                    paid_by_key[key] = _paid_dims(cost_row)
            plan = plan_pending_repair(expected, events, paid_by_key)
            conflict_keys = plan.conflict_keys
            if conflict_keys:
                bind.execute(
                    _EVENT.delete()
                    .where(_EVENT.c.task_id == task_id)
                    .where(_EVENT.c.charge_key == charge_key)
                    .where(_EVENT.c.event_key.in_(sorted(conflict_keys)))
                )
                events = plan.remaining
                events_by_key[(task_id, charge_key)] = events
                page_affected.add(task_id)
            _record_conflicts(
                bind,
                task_id=task_id,
                charge_key=charge_key,
                conflicts=plan.conflicts,
                now=now,
            )
            final = plan.final
            if plan.delete_pending:
                bind.execute(
                    _PENDING.delete()
                    .where(_PENDING.c.task_id == task_id)
                    .where(_PENDING.c.charge_key == charge_key)
                )
                continue
            residual = plan.residual
            if any(residual):
                existing_keys = {str(ev["event_key"]) for ev in events} | set(
                    conflict_keys
                )
                residual_key = _residual_key(charge_key, residual, existing_keys)
                row = {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "event_key": residual_key,
                    "chat_id": chat_id,
                    "tokens": residual[0],
                    "cache_read": residual[1],
                    "cache_creation": residual[2],
                    "incurred_at": _row_time(pending["incurred_at"], created_at),
                    "created_at": created_at,
                }
                bind.execute(_EVENT.insert().values(**row, updated_at=now))
                events.append(row)
                events_by_key[(task_id, charge_key)] = events
                page_affected.add(task_id)
            if not events and not any(final):
                continue
            if final != expected or conflict_keys:
                bind.execute(
                    _PENDING.update()
                    .where(_PENDING.c.task_id == task_id)
                    .where(_PENDING.c.charge_key == charge_key)
                    .values(
                        tokens=final[0],
                        cache_read=final[1],
                        cache_creation=final[2],
                        updated_at=now,
                    )
                )
                page_affected.add(task_id)
            for event in events:
                if (
                    str(event["chat_id"]) != chat_id
                    or str(event["task_id"]) != task_id
                    or str(event["charge_key"]) != charge_key
                ):
                    bind.execute(
                        _EVENT.update()
                        .where(_EVENT.c.task_id == task_id)
                        .where(_EVENT.c.charge_key == charge_key)
                        .values(chat_id=chat_id)
                    )
                    page_affected.add(task_id)
                    break
            if len(events) == 1:
                event = events[0]
                values = (
                    _nonneg(event["tokens"]),
                    _nonneg(event["cache_read"]),
                    _nonneg(event["cache_creation"]),
                )
                if values == final and str(event["event_key"]) == _event_key(
                    charge_key, *final
                ):
                    legacy_rows.append(
                        {
                            "task_id": task_id,
                            "charge_key": charge_key,
                            "chat_id": chat_id,
                            "tokens": final[0],
                            "cache_read": final[1],
                            "cache_creation": final[2],
                            "cutoff_at": now,
                            "created_at": now,
                            "updated_at": now,
                        }
                    )
        if _has_table(bind, "pending_cost_legacy") and legacy_rows:
            existing_legacy: set[tuple[str, str]] = set()
            legacy_tasks = sorted({str(row["task_id"]) for row in legacy_rows})
            for start in range(0, len(legacy_tasks), 500):
                chunk = legacy_tasks[start : start + 500]
                placeholders = ", ".join(f":t{index}" for index in range(len(chunk)))
                params = {f"t{index}": value for index, value in enumerate(chunk)}
                found = bind.execute(
                    sa.text(
                        "SELECT task_id, charge_key FROM pending_cost_legacy "
                        f"WHERE task_id IN ({placeholders})"
                    ),
                    params,
                ).mappings()
                existing_legacy.update(
                    (str(row["task_id"]), str(row["charge_key"])) for row in found
                )
            for row in legacy_rows:
                key = (row["task_id"], row["charge_key"])
                if key in existing_legacy:
                    continue
                bind.execute(_LEGACY.insert().values(**row))
                existing_legacy.add(key)
        if page_affected and _has_table(bind, "delegate_task"):
            for task_id in sorted(page_affected):
                pending_entries = (
                    bind.execute(
                        sa.select(_PENDING).where(_PENDING.c.task_id == task_id)
                    )
                    .mappings()
                    .all()
                )
                if pending_entries:
                    totals = (
                        sum(max(0, int(row["tokens"] or 0)) for row in pending_entries),
                        sum(
                            max(0, int(row["cache_read"] or 0))
                            for row in pending_entries
                        ),
                        sum(
                            max(0, int(row["cache_creation"] or 0))
                            for row in pending_entries
                        ),
                    )
                    base = next(
                        (row for row in pending_entries if row["charge_key"] == "base"),
                        None,
                    )
                    mirror_time = (
                        _row_time(base["incurred_at"], now) if base is not None else now
                    )
                    bind.execute(
                        _DELEGATE.update()
                        .where(_DELEGATE.c.id == task_id)
                        .values(
                            cost_tokens=totals[0],
                            cost_cache_read=totals[1],
                            cost_cache_creation=totals[2],
                            updated_at=mirror_time,
                        )
                    )
                else:
                    bind.execute(
                        _DELEGATE.update()
                        .where(_DELEGATE.c.id == task_id)
                        .values(
                            cost_tokens=None,
                            cost_cache_read=None,
                            cost_cache_creation=None,
                            updated_at=now,
                        )
                    )


def _add_conflict(
    bind: Any,
    *,
    task_id: str,
    charge_key: str,
    reason: str,
    pending: dict[str, Any] | None,
    paid: list[dict[str, Any]] | None,
    now: datetime,
) -> bool:
    detail: dict[str, Any] = {
        "kind": "legacy_balance_unverifiable",
        "reason": reason,
        "pending": (
            [
                int(pending.get("tokens") or 0),
                int(pending.get("cache_read") or 0),
                int(pending.get("cache_creation") or 0),
            ]
            if pending is not None
            else None
        ),
        "paid_costs": [
            {
                "id": str(row.get("id")),
                "tokens": int(row.get("tokens") or 0),
                "cache_read": int(row.get("cache_read_tokens") or 0),
                "cache_creation": int(row.get("cache_creation_tokens") or 0),
            }
            for row in (paid or [])
        ],
    }
    conflict = {
        "kind": "legacy_balance_unverifiable",
        "reason": reason,
        "detail": detail["pending"],
    }
    payload_key = json.dumps(
        [task_id, charge_key, conflict], sort_keys=True, ensure_ascii=False
    )
    conflict_id = hashlib.sha256(payload_key.encode("utf-8")).hexdigest()[:32]
    if (
        bind.execute(
            sa.select(_CONFLICT.c.id).where(_CONFLICT.c.id == conflict_id)
        ).first()
        is not None
    ):
        return False
    bind.execute(
        _CONFLICT.insert().values(
            id=conflict_id,
            task_id=task_id,
            charge_key=charge_key,
            kind="legacy_balance_unverifiable",
            event_key=None,
            detail=detail,
            created_at=now,
        )
    )
    logger.warning(
        "pending_cost legacy gap exposed: task=%s charge=%s reason=%s",
        task_id,
        charge_key,
        reason,
    )
    return True


def record_legacy_gaps(bind: Any, now: datetime) -> list[tuple[str, str]]:
    if not (
        _has_table(bind, "pending_cost")
        and _has_table(bind, "pending_cost_event")
        and _has_table(bind, "pending_cost_conflict")
    ):
        return []
    has_cost = _has_table(bind, "cost")
    has_delegate = _has_table(bind, "delegate_task")
    reported: list[tuple[str, str]] = []
    newly_conflicted: set[str] = set()
    last_task: str | None = None
    last_key: str | None = None
    while True:
        query = sa.select(_PENDING)
        if last_task is not None and last_key is not None:
            query = query.where(
                (_PENDING.c.task_id > last_task)
                | (
                    (_PENDING.c.task_id == last_task)
                    & (_PENDING.c.charge_key > last_key)
                )
            )
        page = (
            bind.execute(
                query.order_by(_PENDING.c.task_id, _PENDING.c.charge_key).limit(500)
            )
            .mappings()
            .all()
        )
        if not page:
            break
        pending_rows = [dict(row) for row in page]
        last_task = str(page[-1]["task_id"])
        last_key = str(page[-1]["charge_key"])
        task_ids = sorted({str(row["task_id"]) for row in pending_rows})
        conflicted: set[str] = set(newly_conflicted)
        events_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
        paid_by_task: dict[str, list[dict[str, Any]]] = {}
        for start in range(0, len(task_ids), 500):
            chunk = task_ids[start : start + 500]
            placeholders = ", ".join(f":t{index}" for index in range(len(chunk)))
            params = {f"t{index}": value for index, value in enumerate(chunk)}
            for item in (
                bind.execute(
                    sa.text(
                        "SELECT DISTINCT task_id FROM pending_cost_conflict "
                        f"WHERE task_id IN ({placeholders})"
                    ),
                    params,
                )
                .mappings()
                .all()
            ):
                conflicted.add(str(item["task_id"]))
            for item in (
                bind.execute(
                    sa.text(
                        "SELECT task_id, charge_key, event_key, chat_id, tokens, "
                        "cache_read, cache_creation, incurred_at, created_at "
                        "FROM pending_cost_event "
                        f"WHERE task_id IN ({placeholders})"
                    ),
                    params,
                )
                .mappings()
                .all()
            ):
                row = dict(item)
                events_by_key.setdefault(
                    (str(row["task_id"]), str(row["charge_key"])), []
                ).append(row)
            if has_cost:
                for item in (
                    bind.execute(
                        sa.text(
                            "SELECT id, task_id, tokens, cache_read_tokens, "
                            "cache_creation_tokens FROM cost "
                            "WHERE pool = 'delegate' AND task_id IS NOT NULL "
                            f"AND task_id IN ({placeholders})"
                        ),
                        params,
                    )
                    .mappings()
                    .all()
                ):
                    row = dict(item)
                    paid_by_task.setdefault(str(row["task_id"]), []).append(row)
        for pending in pending_rows:
            task_id = str(pending["task_id"])
            charge_key = str(pending["charge_key"])
            if task_id in conflicted:
                continue
            events = events_by_key.get((task_id, charge_key), [])
            paid = paid_by_task.get(task_id, [])
            expected_cost_ids = {
                _cost_id(task_id, charge_key, str(event["event_key"]))
                for event in events
            }
            orphan_paid = [
                row for row in paid if str(row["id"]) not in expected_cost_ids
            ]
            synthetic_residual = any(
                str(event["event_key"])
                == _residual_signature(
                    charge_key,
                    (
                        _nonneg(event["tokens"]),
                        _nonneg(event["cache_read"]),
                        _nonneg(event["cache_creation"]),
                    ),
                )
                for event in events
            )
            reasons: list[str] = []
            if not events:
                reasons.append("events_missing")
            if synthetic_residual:
                reasons.append("legacy_residual_rewritten")
            if orphan_paid:
                reasons.append("orphan_paid_cost")
            if not reasons:
                continue
            _add_conflict(
                bind,
                task_id=task_id,
                charge_key=charge_key,
                reason="+".join(reasons),
                pending=pending,
                paid=paid,
                now=now,
            )
            reported.append((task_id, charge_key))
            conflicted.add(task_id)
            newly_conflicted.add(task_id)

    if not has_cost:
        return reported
    last_cost_task: str | None = None
    while True:
        sql = (
            "SELECT DISTINCT task_id FROM cost "
            "WHERE pool = 'delegate' AND task_id IS NOT NULL"
        )
        params: dict[str, Any] = {}
        if last_cost_task is not None:
            sql += " AND task_id > :last ORDER BY task_id LIMIT 500"
            params["last"] = last_cost_task
        else:
            sql += " ORDER BY task_id LIMIT 500"
        rows = bind.execute(sa.text(sql), params).all()
        if not rows:
            break
        batch_ids = [str(row[0]) for row in rows]
        last_cost_task = batch_ids[-1]
        placeholders = ", ".join(f":t{index}" for index in range(len(batch_ids)))
        id_params = {f"t{index}": value for index, value in enumerate(batch_ids)}
        pending_tasks = {
            str(item[0])
            for item in bind.execute(
                sa.text(
                    "SELECT DISTINCT task_id FROM pending_cost "
                    f"WHERE task_id IN ({placeholders})"
                ),
                id_params,
            ).all()
        }
        conflicted = set(newly_conflicted)
        for item in (
            bind.execute(
                sa.text(
                    "SELECT DISTINCT task_id FROM pending_cost_conflict "
                    f"WHERE task_id IN ({placeholders})"
                ),
                id_params,
            )
            .mappings()
            .all()
        ):
            conflicted.add(str(item["task_id"]))
        missing_mirror: set[str] | None = None
        if has_delegate:
            missing_mirror = {
                str(item[0])
                for item in bind.execute(
                    sa.text(
                        "SELECT id FROM delegate_task "
                        f"WHERE id IN ({placeholders}) AND cost_tokens IS NULL "
                        "AND cost_cache_read IS NULL AND cost_cache_creation IS NULL"
                    ),
                    id_params,
                ).all()
            }
        paid_by_task: dict[str, list[dict[str, Any]]] = {}
        for item in (
            bind.execute(
                sa.text(
                    "SELECT id, task_id, tokens, cache_read_tokens, "
                    "cache_creation_tokens FROM cost "
                    "WHERE pool = 'delegate' AND task_id IS NOT NULL "
                    f"AND task_id IN ({placeholders})"
                ),
                id_params,
            )
            .mappings()
            .all()
        ):
            row = dict(item)
            paid_by_task.setdefault(str(row["task_id"]), []).append(row)
        for task_id in batch_ids:
            if task_id in pending_tasks or task_id in conflicted:
                continue
            if missing_mirror is not None and task_id not in missing_mirror:
                continue
            paid = paid_by_task.get(task_id, [])
            if not paid:
                continue
            _add_conflict(
                bind,
                task_id=task_id,
                charge_key="",
                reason="pending_missing",
                pending=None,
                paid=paid,
                now=now,
            )
            reported.append((task_id, ""))
            conflicted.add(task_id)
            newly_conflicted.add(task_id)
    return reported


def ensure_repair_tables(bind: Any) -> None:
    legacy_before = _has_table(bind, "pending_cost_legacy")
    conflict_before = _has_table(bind, "pending_cost_conflict")
    _LEGACY.create(bind=bind, checkfirst=True)
    _CONFLICT.create(bind=bind, checkfirst=True)
    mark_provenance(
        bind,
        prior_legacy=legacy_before,
        prior_conflict=conflict_before,
    )


def drop_repair_tables(bind: Any) -> None:
    if _has_table(bind, "pending_cost_conflict"):
        _CONFLICT.drop(bind=bind, checkfirst=True)
    if _has_table(bind, "pending_cost_legacy"):
        _LEGACY.drop(bind=bind, checkfirst=True)


def repair_pending_cost(bind: Any, now: datetime) -> None:
    _repair(bind, now)
