"""清理旧冲突台账并登记旧 0046 合成事件身份

Revision ID: 0047
Revises: 0046
Create Date: 2026-12-23
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0047"
down_revision: str | None = "0046"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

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

_DELEGATE = sa.Table(
    "delegate_task",
    sa.MetaData(),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("cost_tokens", sa.Integer()),
    sa.Column("cost_cache_read", sa.Integer()),
    sa.Column("cost_cache_creation", sa.Integer()),
    sa.Column("updated_at", sa.DateTime(timezone=True)),
)


def _has_table(name: str) -> bool:
    return name in sa.inspect(op.get_bind()).get_table_names()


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


def _repair(bind: Any, now: datetime) -> None:
    if not _has_table("pending_cost") or not _has_table("pending_cost_event"):
        return
    has_cost = _has_table("cost")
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
    existing_cost_ids: set[str] = set()
    if has_cost and all_event_ids:
        ids = sorted(all_event_ids)
        for start in range(0, len(ids), 500):
            chunk = ids[start : start + 500]
            placeholders = ", ".join(f":c{index}" for index in range(len(chunk)))
            params = {f"c{index}": value for index, value in enumerate(chunk)}
            found = bind.execute(
                sa.text(f"SELECT id FROM cost WHERE id IN ({placeholders})"),
                params,
            ).scalars()
            existing_cost_ids.update(str(value) for value in found)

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
        conflict_keys = [
            str(event["event_key"])
            for event in events
            if _cost_id(task_id, charge_key, str(event["event_key"]))
            in existing_cost_ids
        ]
        if conflict_keys:
            conflict_events = [
                ev for ev in events if str(ev["event_key"]) in conflict_keys
            ]
            conflict_totals = (
                sum(_nonneg(ev["tokens"]) for ev in conflict_events),
                sum(_nonneg(ev["cache_read"]) for ev in conflict_events),
                sum(_nonneg(ev["cache_creation"]) for ev in conflict_events),
            )
            for key in conflict_keys:
                bind.execute(
                    _EVENT.delete()
                    .where(_EVENT.c.task_id == task_id)
                    .where(_EVENT.c.charge_key == charge_key)
                    .where(_EVENT.c.event_key == key)
                )
            events = [ev for ev in events if str(ev["event_key"]) not in conflict_keys]
            events_by_key[(task_id, charge_key)] = events
            # 冲突事件已由既有 cost 结算，只从待账汇总里扣除它们的数量；
            # 未由明细覆盖的余额仍必须保留为待结算用量。
            expected = (
                max(0, expected[0] - conflict_totals[0]),
                max(0, expected[1] - conflict_totals[1]),
                max(0, expected[2] - conflict_totals[2]),
            )
            bind.execute(
                _PENDING.update()
                .where(_PENDING.c.task_id == task_id)
                .where(_PENDING.c.charge_key == charge_key)
                .values(
                    tokens=expected[0],
                    cache_read=expected[1],
                    cache_creation=expected[2],
                    updated_at=now,
                )
            )
            affected_tasks.add(task_id)
            if not events and not any(expected):
                bind.execute(
                    _PENDING.delete()
                    .where(_PENDING.c.task_id == task_id)
                    .where(_PENDING.c.charge_key == charge_key)
                )
                continue
        if not events:
            if not any(expected):
                continue
            if conflict_keys:
                event_key = _residual_key(charge_key, expected, set(conflict_keys))
            else:
                event_key = _event_key(charge_key, *expected)
            events = [
                {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "event_key": event_key,
                    "chat_id": chat_id,
                    "tokens": expected[0],
                    "cache_read": expected[1],
                    "cache_creation": expected[2],
                    "incurred_at": _row_time(pending["incurred_at"], created_at),
                    "created_at": created_at,
                }
            ]
            bind.execute(
                _EVENT.insert().values(**events[0], updated_at=now),
            )
            events_by_key[(task_id, charge_key)] = events
            affected_tasks.add(task_id)
        totals = (
            sum(_nonneg(ev["tokens"]) for ev in events),
            sum(_nonneg(ev["cache_read"]) for ev in events),
            sum(_nonneg(ev["cache_creation"]) for ev in events),
        )
        if totals != expected:
            if all(totals[index] <= expected[index] for index in range(3)):
                residual = (
                    expected[0] - totals[0],
                    expected[1] - totals[1],
                    expected[2] - totals[2],
                )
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
                totals = expected
            else:
                bind.execute(
                    _PENDING.update()
                    .where(_PENDING.c.task_id == task_id)
                    .where(_PENDING.c.charge_key == charge_key)
                    .values(
                        tokens=totals[0],
                        cache_read=totals[1],
                        cache_creation=totals[2],
                        updated_at=now,
                    )
                )
                expected = totals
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
            if values == expected and str(event["event_key"]) == _event_key(
                charge_key, *expected
            ):
                legacy_rows.append(
                    {
                        "task_id": task_id,
                        "charge_key": charge_key,
                        "chat_id": chat_id,
                        "tokens": expected[0],
                        "cache_read": expected[1],
                        "cache_creation": expected[2],
                        "cutoff_at": now,
                        "created_at": now,
                        "updated_at": now,
                    }
                )

    if _has_table("pending_cost_legacy"):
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

    if affected_tasks and _has_table("delegate_task"):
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


def upgrade() -> None:
    _LEGACY.create(bind=op.get_bind(), checkfirst=True)
    _repair(op.get_bind(), datetime.now(UTC))


def downgrade() -> None:
    bind = op.get_bind()
    if _has_table("pending_cost_legacy"):
        _LEGACY.drop(bind=bind, checkfirst=True)
