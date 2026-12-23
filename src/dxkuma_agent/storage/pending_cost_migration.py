"""0047/0048 迁移共用的待账台账修复实现。"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import datetime
from typing import Any

import sqlalchemy as sa

from dxkuma_agent.storage.pending_repair import cost_paid_dims, plan_pending_repair

logger = logging.getLogger("alembic.runtime.migration")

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


def _has_table(bind: Any, name: str) -> bool:
    return name in sa.inspect(bind).get_table_names()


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
    pending_rows: list[dict[str, Any]] = []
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
        pending_rows.extend(dict(row) for row in page)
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

    affected_tasks: set[str] = set()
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
                paid_by_key[key] = cost_paid_dims(cost_row)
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
            affected_tasks.add(task_id)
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
            existing_keys = {str(ev["event_key"]) for ev in events} | set(conflict_keys)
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
            affected_tasks.add(task_id)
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
            affected_tasks.add(task_id)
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
                affected_tasks.add(task_id)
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

    if _has_table(bind, "pending_cost_legacy"):
        existing_legacy = {
            (str(row["task_id"]), str(row["charge_key"]))
            for row in bind.execute(
                sa.select(_LEGACY.c.task_id, _LEGACY.c.charge_key)
            ).mappings()
        }
        for row in legacy_rows:
            key = (row["task_id"], row["charge_key"])
            if key in existing_legacy:
                continue
            bind.execute(_LEGACY.insert().values(**row))
            existing_legacy.add(key)

    if affected_tasks and _has_table(bind, "delegate_task"):
        for task_id in sorted(affected_tasks):
            pending_entries = (
                bind.execute(sa.select(_PENDING).where(_PENDING.c.task_id == task_id))
                .mappings()
                .all()
            )
            if pending_entries:
                totals = (
                    sum(max(0, int(row["tokens"] or 0)) for row in pending_entries),
                    sum(max(0, int(row["cache_read"] or 0)) for row in pending_entries),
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


def ensure_repair_tables(bind: Any) -> None:
    _LEGACY.create(bind=bind, checkfirst=True)
    _CONFLICT.create(bind=bind, checkfirst=True)


def drop_repair_tables(bind: Any) -> None:
    if _has_table(bind, "pending_cost_conflict"):
        _CONFLICT.drop(bind=bind, checkfirst=True)
    if _has_table(bind, "pending_cost_legacy"):
        _LEGACY.drop(bind=bind, checkfirst=True)


def repair_pending_cost(bind: Any, now: datetime) -> None:
    _repair(bind, now)
