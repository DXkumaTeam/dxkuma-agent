"""逐账目核对历史待账来源，补齐已发布 0050 缺失列与未接话清理标记

Revision ID: 0051
Revises: 0050
Create Date: 2026-12-27
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0051"
down_revision: str | None = "0050"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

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
_VERIFIED_EVENT = sa.Table(
    "pending_cost_verified_event",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_EPHEMERAL_CLEANUP = sa.Table(
    "ephemeral_cleanup",
    sa.MetaData(),
    sa.Column("round_id", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("cleaned_at", sa.DateTime(timezone=True), nullable=False),
)
_PENDING = sa.Table(
    "pending_cost",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("tokens", sa.Integer(), nullable=False),
    sa.Column("cache_read", sa.Integer(), nullable=False),
    sa.Column("cache_creation", sa.Integer(), nullable=False),
)
_EVENT = sa.Table(
    "pending_cost_event",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("tokens", sa.Integer(), nullable=False),
    sa.Column("cache_read", sa.Integer(), nullable=False),
    sa.Column("cache_creation", sa.Integer(), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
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
)

_PROVENANCE_KEY = "legacy_provenance"
_SCAN_DONE_KEY = "legacy_gap_scan_done"
_OLD_0047 = "old_0047"
_CLEAN = "clean"
_LEGACY_CONFLICT = "legacy_balance_unverifiable"
_PLAN_KINDS = (
    "event_amount_mismatch",
    "dimension_overage",
    "paid_exceeds_aggregate",
)
_HISTORICAL_REASON = frozenset({"legacy_residual_rewritten", "orphan_paid_cost"})
_PAGE = 300


def _has_table(bind: sa.engine.Connection, table: str) -> bool:
    return table in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    if not _has_table(bind, table):
        return False
    return column in {str(item["name"]) for item in sa.inspect(bind).get_columns(table)}


def _utc(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return (
            value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        )
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        return (
            parsed.replace(tzinfo=UTC)
            if parsed.tzinfo is None
            else parsed.astimezone(UTC)
        )
    return None


def _detail_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _nonneg(value: Any) -> int:
    return max(0, int(value or 0))


def _residual_signature(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _meta_value(bind: sa.engine.Connection, key: str) -> str | None:
    if not _has_table(bind, "pending_cost_meta"):
        return None
    row = bind.execute(
        sa.text("SELECT value FROM pending_cost_meta WHERE key = :key"),
        {"key": key},
    ).first()
    return str(row[0]) if row is not None else None


def _set_meta(bind: sa.engine.Connection, key: str, value: str, now: datetime) -> None:
    exists = bind.execute(
        sa.text("SELECT 1 FROM pending_cost_meta WHERE key = :key"),
        {"key": key},
    ).first()
    if exists is None:
        bind.execute(_META.insert().values(key=key, value=value, updated_at=now))
    else:
        bind.execute(
            _META.update().where(_META.c.key == key).values(value=value, updated_at=now)
        )


def _iter_pending(
    bind: sa.engine.Connection,
) -> Iterator[dict[str, Any]]:
    last_task: str | None = None
    last_key: str | None = None
    while True:
        query = sa.text(
            "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
            "cache_creation FROM pending_cost"
            + (
                " WHERE task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_key)"
                if last_task is not None and last_key is not None
                else ""
            )
            + " ORDER BY task_id, charge_key LIMIT :limit"
        )
        params: dict[str, Any] = {"limit": _PAGE}
        if last_task is not None and last_key is not None:
            params["last_task"] = last_task
            params["last_key"] = last_key
        rows = bind.execute(query, params).mappings().all()
        if not rows:
            return
        for row in rows:
            item = dict(row)
            last_task = str(item["task_id"])
            last_key = str(item["charge_key"])
            yield item


def _iter_events(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> Iterator[dict[str, Any]]:
    last_key: str | None = None
    while True:
        sql = (
            "SELECT event_key, tokens, cache_read, cache_creation, created_at "
            "FROM pending_cost_event WHERE task_id = :task_id "
            "AND charge_key = :charge_key"
        )
        params: dict[str, Any] = {
            "task_id": task_id,
            "charge_key": charge_key,
            "limit": _PAGE,
        }
        if last_key is not None:
            sql += " AND event_key > :last_key"
            params["last_key"] = last_key
        sql += " ORDER BY event_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            item = dict(row)
            last_key = str(item["event_key"])
            yield item


def _iter_conflicts(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    *,
    legacy_only: bool = True,
    group_only: bool = False,
) -> Iterator[dict[str, Any]]:
    last_id: str | None = None
    while True:
        sql = (
            "SELECT id, task_id, charge_key, kind, event_key, detail, created_at "
            "FROM pending_cost_conflict WHERE task_id = :task_id "
            "AND charge_key = :charge_key"
        )
        params: dict[str, Any] = {
            "task_id": task_id,
            "charge_key": charge_key,
            "limit": _PAGE,
        }
        if legacy_only:
            sql += " AND kind = :kind"
            params["kind"] = _LEGACY_CONFLICT
        if group_only:
            sql += " AND event_key IS NULL"
        if last_id is not None:
            sql += " AND id > :last_id"
            params["last_id"] = last_id
        sql += " ORDER BY id LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            item = dict(row)
            last_id = str(item["id"])
            yield item


def _has_plan_conflict(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> bool:
    placeholders = ", ".join(f":k{index}" for index in range(len(_PLAN_KINDS)))
    params: dict[str, Any] = {
        "task_id": task_id,
        "charge_key": charge_key,
        **{f"k{index}": kind for index, kind in enumerate(_PLAN_KINDS)},
    }
    row = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_conflict "
            "WHERE task_id = :task_id AND charge_key = :charge_key "
            f"AND kind IN ({placeholders}) LIMIT 1"
        ),
        params,
    ).first()
    return row is not None


def _legacy_shape(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> tuple[bool, bool]:
    """返回 (存在历史冲突, 含非 normal 守恒形状原因)。流式分页，不攒列表。"""
    has_legacy = False
    nonhistorical = False
    for row in _iter_conflicts(bind, task_id, charge_key):
        has_legacy = True
        detail = _detail_dict(row.get("detail"))
        pieces = {part for part in str(detail.get("reason") or "").split("+") if part}
        if not pieces or pieces != _HISTORICAL_REASON:
            nonhistorical = True
    return has_legacy, nonhistorical


def _has_identity_conflict(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> bool:
    row = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_conflict "
            "WHERE task_id = :task_id AND charge_key = :charge_key "
            "AND kind = 'event_identity_conflict' LIMIT 1"
        ),
        {"task_id": task_id, "charge_key": charge_key},
    ).first()
    return row is not None


def _synthetic_key_present(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> bool:
    for event in _iter_events(bind, task_id, charge_key):
        values = (
            _nonneg(event.get("tokens")),
            _nonneg(event.get("cache_read")),
            _nonneg(event.get("cache_creation")),
        )
        if str(event["event_key"]) == _residual_signature(charge_key, values):
            return True
    return False


def _paid_summary(bind: sa.engine.Connection, task_id: str) -> tuple[int, int, int]:
    if not _has_table(bind, "cost"):
        return (0, 0, 0)
    row = bind.execute(
        sa.text(
            "SELECT COALESCE(SUM(tokens), 0), "
            "COALESCE(SUM(cache_read_tokens), 0), "
            "COALESCE(SUM(cache_creation_tokens), 0) "
            "FROM cost WHERE pool = 'delegate' AND task_id = :task_id"
        ),
        {"task_id": task_id},
    ).first()
    if row is None:
        return (0, 0, 0)
    return (
        _nonneg(row[0]),
        _nonneg(row[1]),
        _nonneg(row[2]),
    )


def _scope_group_conflicts(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> None:
    """把整组历史冲突逐事件落位；后续追加事件因此可独立结算。"""
    for group in _iter_conflicts(bind, task_id, charge_key, group_only=True):
        conflict_time = _utc(group.get("created_at"))
        original_id = str(group["id"])
        matched_first = False
        for event in _iter_events(bind, task_id, charge_key):
            event_time = _utc(event.get("created_at"))
            if (
                conflict_time is not None
                and event_time is not None
                and event_time > conflict_time
            ):
                continue
            event_key = str(event["event_key"])
            if not matched_first:
                bind.execute(
                    _CONFLICT.update()
                    .where(_CONFLICT.c.id == original_id)
                    .values(event_key=event_key)
                )
                matched_first = True
                continue
            new_id = hashlib.sha256(f"{original_id}:{event_key}".encode()).hexdigest()[
                :32
            ]
            exists = bind.execute(
                sa.text("SELECT 1 FROM pending_cost_conflict WHERE id = :id"),
                {"id": new_id},
            ).first()
            if exists is not None:
                continue
            bind.execute(
                _CONFLICT.insert().values(
                    id=new_id,
                    task_id=task_id,
                    charge_key=charge_key,
                    kind=_LEGACY_CONFLICT,
                    event_key=event_key,
                    detail=_detail_dict(group.get("detail")),
                    created_at=group.get("created_at"),
                )
            )


def _create_recheck_conflict(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    pending: dict[str, Any],
    paid: tuple[int, int, int],
    now: datetime,
) -> None:
    """证据被旧 0050 删光但账目形状仍可疑时，为合成残量补回逐事件争议。"""
    pending_values = [
        _nonneg(pending.get("tokens")),
        _nonneg(pending.get("cache_read")),
        _nonneg(pending.get("cache_creation")),
    ]
    detail = {
        "kind": _LEGACY_CONFLICT,
        "reason": "old_0047_unverified",
        "pending": pending_values,
        "paid_costs": [
            {
                "id": "",
                "tokens": paid[0],
                "cache_read": paid[1],
                "cache_creation": paid[2],
            }
        ],
    }
    for event in _iter_events(bind, task_id, charge_key):
        values = (
            _nonneg(event.get("tokens")),
            _nonneg(event.get("cache_read")),
            _nonneg(event.get("cache_creation")),
        )
        event_key = str(event["event_key"])
        if event_key != _residual_signature(charge_key, values):
            continue
        conflict_id = hashlib.sha256(
            json.dumps(
                [task_id, charge_key, "old_0047_unverified", event_key],
                sort_keys=True,
                ensure_ascii=False,
            ).encode("utf-8")
        ).hexdigest()[:32]
        exists = bind.execute(
            sa.text("SELECT 1 FROM pending_cost_conflict WHERE id = :id"),
            {"id": conflict_id},
        ).first()
        if exists is not None:
            continue
        bind.execute(
            _CONFLICT.insert().values(
                id=conflict_id,
                task_id=task_id,
                charge_key=charge_key,
                kind=_LEGACY_CONFLICT,
                event_key=event_key,
                detail=detail,
                created_at=now,
            )
        )


def _clear_verified(bind: sa.engine.Connection, task_id: str, charge_key: str) -> None:
    bind.execute(
        _VERIFIED.delete()
        .where(_VERIFIED.c.task_id == task_id)
        .where(_VERIFIED.c.charge_key == charge_key)
    )
    bind.execute(
        _VERIFIED_EVENT.delete()
        .where(_VERIFIED_EVENT.c.task_id == task_id)
        .where(_VERIFIED_EVENT.c.charge_key == charge_key)
    )


def _mark_verified(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    now: datetime,
) -> None:
    exists = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_verified "
            "WHERE task_id = :task_id AND charge_key = :charge_key"
        ),
        {"task_id": task_id, "charge_key": charge_key},
    ).first()
    if exists is None:
        bind.execute(
            _VERIFIED.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                created_at=now,
            )
        )
    for event in _iter_events(bind, task_id, charge_key):
        event_key = str(event["event_key"])
        exists = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_verified_event "
                "WHERE task_id = :task_id AND charge_key = :charge_key "
                "AND event_key = :event_key"
            ),
            {
                "task_id": task_id,
                "charge_key": charge_key,
                "event_key": event_key,
            },
        ).first()
        if exists is not None:
            continue
        bind.execute(
            _VERIFIED_EVENT.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=event_key,
                created_at=now,
            )
        )


def _legacy_provenance_label(bind: sa.engine.Connection, prior_legacy: bool) -> str:
    if not prior_legacy or not _has_table(bind, "pending_cost_conflict"):
        return _CLEAN
    last_id: str | None = None
    while True:
        sql = "SELECT id, detail FROM pending_cost_conflict WHERE kind = :kind"
        params: dict[str, Any] = {
            "kind": _LEGACY_CONFLICT,
            "limit": _PAGE,
        }
        if last_id is not None:
            sql += " AND id > :last_id"
            params["last_id"] = last_id
        sql += " ORDER BY id LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            break
        for row in rows:
            last_id = str(row["id"])
            detail = _detail_dict(row.get("detail"))
            pieces = {
                part for part in str(detail.get("reason") or "").split("+") if part
            }
            if not pieces or pieces != _HISTORICAL_REASON:
                return _OLD_0047
    return _CLEAN


def _ensure_schema(bind: sa.engine.Connection) -> None:
    tables = set(sa.inspect(bind).get_table_names())
    if "delegate_task" in tables and not _has_column(
        bind, "delegate_task", "origin_round_id"
    ):
        # 父版 dc40ade 的 0050 已执行库不会重跑 0050；这里补齐真实运行时列。
        op.add_column(
            "delegate_task",
            sa.Column("origin_round_id", sa.String(32)),
        )
    _META.create(bind=bind, checkfirst=True)
    _VERIFIED.create(bind=bind, checkfirst=True)
    _VERIFIED_EVENT.create(bind=bind, checkfirst=True)
    _EPHEMERAL_CLEANUP.create(bind=bind, checkfirst=True)


def _reconcile(bind: sa.engine.Connection, now: datetime) -> None:
    if not (
        _has_table(bind, "pending_cost")
        and _has_table(bind, "pending_cost_event")
        and _has_table(bind, "pending_cost_conflict")
    ):
        _set_meta(bind, _SCAN_DONE_KEY, "1", now)
        return
    prior_legacy = _has_table(bind, "pending_cost_legacy")
    provenance = _meta_value(bind, _PROVENANCE_KEY)
    label_old = (
        provenance == _OLD_0047
        if provenance is not None
        else _legacy_provenance_label(bind, prior_legacy) == _OLD_0047
    )
    for pending in _iter_pending(bind):
        task_id = str(pending["task_id"])
        charge_key = str(pending["charge_key"])
        has_legacy, nonhistorical = _legacy_shape(bind, task_id, charge_key)
        has_plan = _has_plan_conflict(bind, task_id, charge_key)
        synthetic = _synthetic_key_present(bind, task_id, charge_key)
        paid = _paid_summary(bind, task_id)
        suspicious = synthetic and max(paid) > 1
        # 每个 (task, charge) 只按自己的事件/冲突/已付费用判定，不拿整库
        # provenance 或其他任务的冲突形状参与投票。计划冲突说明事件与已付
        # 金额的差异已逐项登记，剩余残量可独立结算。
        clean = has_plan or (not (has_legacy and nonhistorical) and not suspicious)
        if clean:
            bind.execute(
                _CONFLICT.delete()
                .where(_CONFLICT.c.task_id == task_id)
                .where(_CONFLICT.c.charge_key == charge_key)
                .where(_CONFLICT.c.kind == _LEGACY_CONFLICT)
            )
            if _has_identity_conflict(bind, task_id, charge_key):
                _clear_verified(bind, task_id, charge_key)
            else:
                _mark_verified(bind, task_id, charge_key, now)
        else:
            _clear_verified(bind, task_id, charge_key)
            label_old = True
            if has_legacy:
                _scope_group_conflicts(bind, task_id, charge_key)
            elif suspicious:
                _create_recheck_conflict(bind, task_id, charge_key, pending, paid, now)
    _set_meta(bind, _PROVENANCE_KEY, _OLD_0047 if label_old else _CLEAN, now)
    _set_meta(bind, _SCAN_DONE_KEY, "1", now)


def upgrade() -> None:
    bind = op.get_bind()
    _ensure_schema(bind)
    _reconcile(bind, datetime.now(UTC))


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    if "pending_cost_verified_event" in tables:
        _VERIFIED_EVENT.drop(bind=bind, checkfirst=True)
    if "ephemeral_cleanup" in tables:
        _EPHEMERAL_CLEANUP.drop(bind=bind, checkfirst=True)
    # 0050 以下的 downgrade 仍由 0050 管理 pending_cost_meta/verified 与列。
