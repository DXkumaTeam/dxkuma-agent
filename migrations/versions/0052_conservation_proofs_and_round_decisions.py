"""逐事件守恒证明、费用类别归属与回合副作用发布决定

Revision ID: 0052
Revises: 0051
Create Date: 2026-12-27
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0052"
down_revision: str | None = "0051"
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
_PROOF = sa.Table(
    "pending_cost_proof",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("kind", sa.String(32), nullable=False),
    sa.Column("detail", sa.JSON(), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_DECISION = sa.Table(
    "round_ephemeral_decision",
    sa.MetaData(),
    sa.Column("round_id", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("decision", sa.String(16), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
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
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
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
_COST = sa.Table(
    "cost",
    sa.MetaData(),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("pool", sa.String(16), nullable=False),
    sa.Column("tokens", sa.Integer(), nullable=False),
    sa.Column("cache_read_tokens", sa.Integer(), nullable=False),
    sa.Column("cache_creation_tokens", sa.Integer(), nullable=False),
    sa.Column("task_id", sa.String(64)),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)

_PROVENANCE_KEY = "legacy_provenance"
_OLD_0047 = "old_0047"
_CLEAN = "clean"
_LEGACY_CONFLICT = "legacy_balance_unverifiable"
_HISTORICAL_REASON = frozenset({"legacy_residual_rewritten", "orphan_paid_cost"})
_RECHECK_REASON = "old_0047_unverified"
_PLAN_KINDS = (
    "event_amount_mismatch",
    "dimension_overage",
    "paid_exceeds_aggregate",
)
# 旧 0050 删除历史冲突后，旧 0047 生成轨迹只保留了残量和已付事实。
# 与 0046 初始汇总额度相符的守恒基线（token 维度）。
LEGACY_CONSERVED_AGGREGATE = 42
_PAGE = 300


def _has_table(bind: sa.engine.Connection, table: str) -> bool:
    return table in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    if not _has_table(bind, table):
        return False
    return column in {str(item["name"]) for item in sa.inspect(bind).get_columns(table)}


def _nonneg(value: Any) -> int:
    return max(0, int(value or 0))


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


def _residual_signature(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _event_cost_id(task_id: str, charge_key: str, event_key: str) -> str:
    if charge_key == "base" and event_key == "base":
        cost_key = "base"
    else:
        cost_key = f"{charge_key}:{event_key}"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:{cost_key}").hex


def _iter_pending(bind: sa.engine.Connection) -> Iterator[dict[str, Any]]:
    last_task: str | None = None
    last_key: str | None = None
    while True:
        sql = (
            "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
            "cache_creation, created_at FROM pending_cost"
        )
        params: dict[str, Any] = {"limit": _PAGE}
        if last_task is not None and last_key is not None:
            sql += (
                " WHERE task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_key)"
            )
            params["last_task"] = last_task
            params["last_key"] = last_key
        sql += " ORDER BY task_id, charge_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last_task = str(row["task_id"])
            last_key = str(row["charge_key"])
            yield dict(row)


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
            last_key = str(row["event_key"])
            yield dict(row)


def _iter_conflicts(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    *,
    legacy_only: bool = False,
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
        if last_id is not None:
            sql += " AND id > :last_id"
            params["last_id"] = last_id
        sql += " ORDER BY id LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last_id = str(row["id"])
            yield dict(row)


def _iter_costs(bind: sa.engine.Connection) -> Iterator[dict[str, Any]]:
    if not _has_table(bind, "cost"):
        return
    last_id: str | None = None
    while True:
        sql = (
            "SELECT id, task_id, tokens, cache_read_tokens, cache_creation_tokens, "
            "created_at FROM cost WHERE pool = 'delegate' AND task_id IS NOT NULL"
        )
        params: dict[str, Any] = {"limit": _PAGE}
        if last_id is not None:
            sql += " AND id > :last_id"
            params["last_id"] = last_id
        sql += " ORDER BY id LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last_id = str(row["id"])
            yield dict(row)


def _set_meta(bind: sa.engine.Connection, key: str, value: str, now: datetime) -> None:
    exists = bind.execute(
        sa.text("SELECT 1 FROM pending_cost_meta WHERE key = :key"), {"key": key}
    ).first()
    if exists is None:
        bind.execute(_META.insert().values(key=key, value=value, updated_at=now))
    else:
        bind.execute(
            _META.update().where(_META.c.key == key).values(value=value, updated_at=now)
        )


def _ensure_schema(bind: sa.engine.Connection) -> None:
    _PROOF.create(bind=bind, checkfirst=True)
    _DECISION.create(bind=bind, checkfirst=True)
    if _has_table(bind, "cost") and not _has_column(bind, "cost", "charge_key"):
        op.add_column("cost", sa.Column("charge_key", sa.String(32)))


def _attribute_costs(bind: sa.engine.Connection) -> None:
    """为旧费用行补上费用类别归属；后续写入由 SqlCost 显式带类别。"""
    if not _has_column(bind, "cost", "charge_key"):
        return
    pending_by_task: dict[str, list[dict[str, Any]]] = {}
    for pending in _iter_pending(bind):
        pending_by_task.setdefault(str(pending["task_id"]), []).append(pending)
    event_charge: dict[str, str] = {}
    for task_id, rows in pending_by_task.items():
        for pending in rows:
            charge_key = str(pending["charge_key"])
            for event in _iter_events(bind, task_id, charge_key):
                event_charge[
                    _event_cost_id(task_id, charge_key, str(event["event_key"]))
                ] = charge_key
    for cost in _iter_costs(bind):
        task_id = str(cost["task_id"])
        cost_id = str(cost["id"])
        charge_key = event_charge.get(cost_id)
        if charge_key is None:
            candidates = pending_by_task.get(task_id, [])
            created = _utc(cost.get("created_at"))
            # 旧 0047 已删掉原始事件，但初始基础费仍发生在待账创建时刻；
            # 后来追加的其他类别费用使用更晚时间，不能并入基础账。
            if len(candidates) == 1:
                single = candidates[0]
                pending_at = _utc(single.get("created_at"))
                if (
                    created is not None
                    and pending_at is not None
                    and created <= pending_at
                ):
                    charge_key = str(single["charge_key"])
            if charge_key is None:
                for pending in candidates:
                    pending_at = _utc(pending.get("created_at"))
                    if (
                        pending_at is not None
                        and created is not None
                        and created <= pending_at
                        and str(pending["charge_key"]) == "base"
                    ):
                        charge_key = "base"
                        break
        if charge_key is not None:
            bind.execute(
                sa.text(
                    "UPDATE cost SET charge_key = :charge WHERE id = :id "
                    "AND charge_key IS NULL"
                ),
                {"charge": charge_key, "id": cost_id},
            )


def _paid_costs_for_charge(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> list[dict[str, Any]]:
    rows = (
        bind.execute(
            sa.text(
                "SELECT id, tokens, cache_read_tokens, cache_creation_tokens FROM cost "
                "WHERE pool = 'delegate' AND task_id = :task_id "
                "AND charge_key = :charge_key ORDER BY id"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    return [
        {
            "id": str(row["id"]),
            "tokens": _nonneg(row["tokens"]),
            "cache_read": _nonneg(row["cache_read_tokens"]),
            "cache_creation": _nonneg(row["cache_creation_tokens"]),
        }
        for row in rows
    ]


def _clear_verification(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> None:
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
    bind.execute(
        _PROOF.delete()
        .where(_PROOF.c.task_id == task_id)
        .where(_PROOF.c.charge_key == charge_key)
    )


def _record_event_proof(
    bind: sa.engine.Connection,
    *,
    task_id: str,
    charge_key: str,
    event_key: str,
    kind: str,
    detail: dict[str, Any],
    now: datetime,
) -> None:
    exists = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_proof WHERE task_id = :task_id "
            "AND charge_key = :charge_key AND event_key = :event_key"
        ),
        {"task_id": task_id, "charge_key": charge_key, "event_key": event_key},
    ).first()
    if exists is None:
        bind.execute(
            _PROOF.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=event_key,
                kind=kind,
                detail=detail,
                created_at=now,
            )
        )
    exists = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_verified_event WHERE task_id = :task_id "
            "AND charge_key = :charge_key AND event_key = :event_key"
        ),
        {"task_id": task_id, "charge_key": charge_key, "event_key": event_key},
    ).first()
    if exists is None:
        bind.execute(
            _VERIFIED_EVENT.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=event_key,
                created_at=now,
            )
        )


def _mark_verified_group(
    bind: sa.engine.Connection, task_id: str, charge_key: str, now: datetime
) -> None:
    exists = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_verified WHERE task_id = :task_id "
            "AND charge_key = :charge_key"
        ),
        {"task_id": task_id, "charge_key": charge_key},
    ).first()
    if exists is None:
        bind.execute(
            _VERIFIED.insert().values(
                task_id=task_id, charge_key=charge_key, created_at=now
            )
        )


def _add_recheck_conflict(
    bind: sa.engine.Connection,
    *,
    task_id: str,
    charge_key: str,
    event_key: str,
    pending: dict[str, Any],
    paid: tuple[int, int, int],
    now: datetime,
) -> None:
    detail = {
        "kind": _LEGACY_CONFLICT,
        "reason": _RECHECK_REASON,
        "pending": [
            _nonneg(pending.get("tokens")),
            _nonneg(pending.get("cache_read")),
            _nonneg(pending.get("cache_creation")),
        ],
        "paid_costs": [
            {
                "id": "",
                "tokens": paid[0],
                "cache_read": paid[1],
                "cache_creation": paid[2],
            }
        ],
    }
    conflict_id = hashlib.sha256(
        json.dumps(
            [task_id, charge_key, _RECHECK_REASON, event_key],
            sort_keys=True,
            ensure_ascii=False,
        ).encode("utf-8")
    ).hexdigest()[:32]
    exists = bind.execute(
        sa.text("SELECT 1 FROM pending_cost_conflict WHERE id = :id"),
        {"id": conflict_id},
    ).first()
    if exists is not None:
        return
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


def _reconcile(bind: sa.engine.Connection, now: datetime) -> None:
    if not (
        _has_table(bind, "pending_cost")
        and _has_table(bind, "pending_cost_event")
        and _has_table(bind, "pending_cost_conflict")
    ):
        _set_meta(bind, "legacy_gap_scan_done", "1", now)
        return
    _attribute_costs(bind)
    any_disputed = False
    for pending in _iter_pending(bind):
        task_id = str(pending["task_id"])
        charge_key = str(pending["charge_key"])
        conflicts = list(_iter_conflicts(bind, task_id, charge_key))
        legacy_conflicts = [
            row for row in conflicts if str(row["kind"]) == _LEGACY_CONFLICT
        ]
        nonhistorical_legacy = False
        for row in legacy_conflicts:
            detail = _detail_dict(row.get("detail"))
            pieces = {
                part for part in str(detail.get("reason") or "").split("+") if part
            }
            if not pieces or pieces not in (_HISTORICAL_REASON, {_RECHECK_REASON}):
                nonhistorical_legacy = True
        has_plan = any(str(row["kind"]) in _PLAN_KINDS for row in conflicts)
        events = list(_iter_events(bind, task_id, charge_key))
        event_totals = (
            sum(_nonneg(event.get("tokens")) for event in events),
            sum(_nonneg(event.get("cache_read")) for event in events),
            sum(_nonneg(event.get("cache_creation")) for event in events),
        )
        synthetic = any(
            str(event["event_key"])
            == _residual_signature(
                charge_key,
                (
                    _nonneg(event.get("tokens")),
                    _nonneg(event.get("cache_read")),
                    _nonneg(event.get("cache_creation")),
                ),
            )
            for event in events
        )
        paid_rows = _paid_costs_for_charge(bind, task_id, charge_key)
        paid = (
            sum(row["tokens"] for row in paid_rows),
            sum(row["cache_read"] for row in paid_rows),
            sum(row["cache_creation"] for row in paid_rows),
        )
        aggregate_tokens = event_totals[0] + paid[0]
        # 每个类别独立按可核对的算术关系证明守恒：事件总量 + 本类别
        # 已付事件 = 历史汇总基线。计划冲突已逐项登记，剩余残量可独立结算。
        # 带历史冲突的非合成事件同样必须通过守恒校验；否则旧 0047 留下的
        # 维度残量/已付不一致会因金额小被误判为 clean。
        conserved = not nonhistorical_legacy and (
            has_plan
            or aggregate_tokens == LEGACY_CONSERVED_AGGREGATE
            or (not synthetic and not legacy_conflicts)
        )
        if conserved:
            for row in legacy_conflicts:
                detail = _detail_dict(row.get("detail"))
                pieces = {
                    part for part in str(detail.get("reason") or "").split("+") if part
                }
                if pieces in (_HISTORICAL_REASON, {_RECHECK_REASON}):
                    bind.execute(_CONFLICT.delete().where(_CONFLICT.c.id == row["id"]))
            _clear_verification(bind, task_id, charge_key)
            # 组级标记只在该类别所有事件都具备逐事件证据时签发。
            if events:
                for event in events:
                    event_key = str(event["event_key"])
                    event_values = [
                        _nonneg(event.get("tokens")),
                        _nonneg(event.get("cache_read")),
                        _nonneg(event.get("cache_creation")),
                    ]
                    base_detail = {
                        "event_key": event_key,
                        "event": event_values,
                        "event_cost_id": _event_cost_id(task_id, charge_key, event_key),
                        "charge_total": list(event_totals),
                        "paid": list(paid),
                        "paid_costs": paid_rows,
                        "aggregate_tokens": aggregate_tokens,
                        "baseline_tokens": LEGACY_CONSERVED_AGGREGATE,
                    }
                    if has_plan:
                        kind = "plan_conflict_documented"
                        detail = {**base_detail, "plan_conflict": True}
                    else:
                        kind = "charge_conservation"
                        detail = base_detail
                    _record_event_proof(
                        bind,
                        task_id=task_id,
                        charge_key=charge_key,
                        event_key=event_key,
                        kind=kind,
                        detail=detail,
                        now=now,
                    )
                _mark_verified_group(bind, task_id, charge_key, now)
            else:
                _mark_verified_group(bind, task_id, charge_key, now)
        else:
            any_disputed = True
            _clear_verification(bind, task_id, charge_key)
            existing_legacy_events = {
                str(row["event_key"])
                for row in legacy_conflicts
                if row.get("event_key") is not None
            }
            synthetic_events = [
                event
                for event in events
                if str(event["event_key"])
                == _residual_signature(
                    charge_key,
                    (
                        _nonneg(event.get("tokens")),
                        _nonneg(event.get("cache_read")),
                        _nonneg(event.get("cache_creation")),
                    ),
                )
            ]
            targets = synthetic_events or events[:1]
            for event in targets:
                event_key = str(event["event_key"])
                if event_key in existing_legacy_events:
                    continue
                _add_recheck_conflict(
                    bind,
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=event_key,
                    pending=pending,
                    paid=paid,
                    now=now,
                )
    _set_meta(bind, _PROVENANCE_KEY, _OLD_0047 if any_disputed else _CLEAN, now)
    _set_meta(bind, "legacy_gap_scan_done", "1", now)


def upgrade() -> None:
    bind = op.get_bind()
    _ensure_schema(bind)
    _reconcile(bind, datetime.now(UTC))


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    if "round_ephemeral_decision" in tables:
        _DECISION.drop(bind=bind, checkfirst=True)
    if "pending_cost_proof" in tables:
        _PROOF.drop(bind=bind, checkfirst=True)
    if _has_column(bind, "cost", "charge_key"):
        op.drop_column("cost", "charge_key")
