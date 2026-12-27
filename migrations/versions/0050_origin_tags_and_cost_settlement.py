"""记录副作用来源回合、正常清账标记与待账迁移验证状态

Revision ID: 0050
Revises: 0049
Create Date: 2026-12-26
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0050"
down_revision: str | None = "0049"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_META = sa.Table(
    "pending_cost_meta",
    sa.MetaData(),
    sa.Column("key", sa.String(64), primary_key=True),
    sa.Column("value", sa.Text(), nullable=False),
    sa.Column(
        "updated_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
)
_VERIFIED = sa.Table(
    "pending_cost_verified",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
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

_PROVENANCE_KEY = "legacy_provenance"
_OLD_0047 = "old_0047"
_CLEAN = "clean"
_LEGACY_CONFLICT = "legacy_balance_unverifiable"
_HISTORICAL_REASON = frozenset({"legacy_residual_rewritten", "orphan_paid_cost"})


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    inspector = sa.inspect(bind)
    if table not in inspector.get_table_names():
        return False
    return column in {item["name"] for item in inspector.get_columns(table)}


def _has_table(bind: sa.engine.Connection, table: str) -> bool:
    return table in sa.inspect(bind).get_table_names()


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


def _iter_legacy_conflicts(bind: sa.engine.Connection, *, group_only: bool = False):
    if not _has_table(bind, "pending_cost_conflict"):
        return
    last_id: str | None = None
    while True:
        sql = (
            "SELECT id, task_id, charge_key, event_key, detail, created_at "
            "FROM pending_cost_conflict WHERE kind = :kind"
        )
        params: dict[str, Any] = {"kind": _LEGACY_CONFLICT, "limit": 300}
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


def _infer_provenance(bind: sa.engine.Connection, prior_legacy: bool) -> str:
    """按证据区分旧 0047 与正常父版 0049 部署。

    父版 0049 的 record_legacy_gaps 会把所有历史残缺写成整组冲突；其中只有
    「合成残量 + 孤立已付款」（legacy_residual_rewritten+orphan_paid_cost）
    是正常守恒修复也会产生的形状。出现 pending_missing / events_missing /
    单独的 orphan_paid_cost 等缺口时，才说明确实经过旧版 0047 重写。
    """
    if not prior_legacy:
        return _CLEAN
    for row in _iter_legacy_conflicts(bind):
        detail = _detail_dict(row.get("detail"))
        reason = str(detail.get("reason") or "")
        pieces = {part for part in reason.split("+") if part}
        if not pieces or pieces != _HISTORICAL_REASON:
            return _OLD_0047
    return _CLEAN


def _mark_verified_all_pending(bind: sa.engine.Connection, now: datetime) -> None:
    if not _has_table(bind, "pending_cost"):
        return
    last_task: str | None = None
    last_key: str | None = None
    while True:
        sql = "SELECT task_id, charge_key FROM pending_cost"
        params: dict[str, Any] = {"limit": 300}
        if last_task is not None and last_key is not None:
            sql += (
                " WHERE task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_key)"
            )
            params["last_task"] = last_task
            params["last_key"] = last_key
        sql += " ORDER BY task_id, charge_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).all()
        if not rows:
            return
        for task_id, charge_key in rows:
            last_task = str(task_id)
            last_key = str(charge_key)
            exists = bind.execute(
                sa.text(
                    "SELECT 1 FROM pending_cost_verified "
                    "WHERE task_id = :task_id AND charge_key = :charge_key"
                ),
                {"task_id": str(task_id), "charge_key": str(charge_key)},
            ).first()
            if exists is None:
                bind.execute(
                    _VERIFIED.insert().values(
                        task_id=str(task_id),
                        charge_key=str(charge_key),
                        created_at=now,
                    )
                )


def _set_meta(bind: sa.engine.Connection, key: str, value: str, now: datetime) -> None:
    exists = bind.execute(
        sa.text("SELECT 1 FROM pending_cost_meta WHERE key = :key"),
        {"key": key},
    ).first()
    if exists is None:
        bind.execute(_META.insert().values(key=key, value=value, updated_at=now))
    else:
        bind.execute(
            sa.text(
                "UPDATE pending_cost_meta SET value = :value, updated_at = :now "
                "WHERE key = :key"
            ),
            {"key": key, "value": value, "now": now},
        )


def _scope_group_conflicts(bind: sa.engine.Connection) -> None:
    """把父版 0049 的整组历史冲突收敛到当时已经存在的事件身份。

    整组冲突的 event_key 为 NULL；后续追加的新事件创建时间晚于冲突，不应
    被一起冻结。转换后结算器可以逐事件保留旧余额、结算独立新增量。
    """
    if not (_has_table(bind, "pending_cost_event")):
        return
    for row in _iter_legacy_conflicts(bind, group_only=True):
        task_id = str(row["task_id"])
        charge_key = str(row.get("charge_key") or "")
        if not charge_key:
            continue
        conflict_time = _utc(row.get("created_at"))
        original_id = str(row["id"])
        matched_first = False
        last_event: str | None = None
        while True:
            sql = (
                "SELECT event_key, created_at FROM pending_cost_event "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            )
            params: dict[str, Any] = {
                "task_id": task_id,
                "charge_key": charge_key,
                "limit": 300,
            }
            if last_event is not None:
                sql += " AND event_key > :last_event"
                params["last_event"] = last_event
            sql += " ORDER BY event_key LIMIT :limit"
            events = bind.execute(sa.text(sql), params).mappings().all()
            if not events:
                break
            for event in events:
                last_event = str(event["event_key"])
                event_time = _utc(event.get("created_at"))
                if not (
                    conflict_time is None
                    or event_time is None
                    or event_time <= conflict_time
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
                new_id = hashlib.sha256(
                    f"{original_id}:{event_key}".encode()
                ).hexdigest()[:32]
                exists = bind.execute(
                    sa.text("SELECT 1 FROM pending_cost_conflict WHERE id = :id"),
                    {"id": new_id},
                ).first()
                if exists is not None:
                    continue
                detail_value = row.get("detail")
                if not isinstance(detail_value, dict):
                    detail_value = _detail_dict(detail_value)
                bind.execute(
                    _CONFLICT.insert().values(
                        id=new_id,
                        task_id=task_id,
                        charge_key=charge_key,
                        kind=_LEGACY_CONFLICT,
                        event_key=event_key,
                        detail=detail_value,
                        created_at=row.get("created_at"),
                    )
                )


def upgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    prior_legacy = "pending_cost_legacy" in tables
    if "intent" in tables and not _has_column(bind, "intent", "origin_round_id"):
        op.add_column("intent", sa.Column("origin_round_id", sa.String(32)))
    if "callback" in tables and not _has_column(bind, "callback", "origin_round_id"):
        op.add_column("callback", sa.Column("origin_round_id", sa.String(32)))
    if "delegate_task" in tables:
        if not _has_column(bind, "delegate_task", "cost_settled_at"):
            op.add_column(
                "delegate_task",
                sa.Column("cost_settled_at", sa.DateTime(timezone=True)),
            )
        if not _has_column(bind, "delegate_task", "origin_round_id"):
            op.add_column(
                "delegate_task",
                sa.Column("origin_round_id", sa.String(32)),
            )
    _META.create(bind=bind, checkfirst=True)
    _VERIFIED.create(bind=bind, checkfirst=True)
    now = datetime.now(UTC)
    existing = bind.execute(
        sa.text("SELECT value FROM pending_cost_meta WHERE key = :key"),
        {"key": _PROVENANCE_KEY},
    ).first()
    if existing is not None:
        provenance = str(existing[0])
    else:
        provenance = _infer_provenance(bind, prior_legacy)
        _set_meta(bind, _PROVENANCE_KEY, provenance, now)
    if provenance == _OLD_0047:
        _scope_group_conflicts(bind)
    else:
        if prior_legacy:
            if _has_table(bind, "pending_cost_conflict"):
                bind.execute(
                    _CONFLICT.delete().where(_CONFLICT.c.kind == _LEGACY_CONFLICT)
                )
            _mark_verified_all_pending(bind, now)
        _set_meta(bind, "legacy_gap_scan_done", "1", now)


def _resolved_target(ctx: Any) -> int | None:
    env_ctx = getattr(ctx, "environment_context", None) or ctx
    try:
        target = env_ctx.get_revision_argument()
    except Exception:
        return None
    if isinstance(target, (tuple, list)):
        if not target:
            return None
        target = target[0]
    if target is None:
        return None
    text = str(target)
    if text.isdigit():
        return int(text)
    if text in {"base", "head"}:
        return 0 if text == "base" else None
    if text[:1] in {"-", "+"}:
        try:
            current = ctx.get_current_revision()
            if current is None:
                return None
            current_num = int(str(current))
            return current_num + int(text)
        except Exception:
            return None
    return None


def _keep_provenance_meta() -> bool:
    """降到 0048/0049 时保留来源表，避免干净台账回环被误判为旧 0047。"""
    ctx = op.get_context()
    env_ctx = getattr(ctx, "environment_context", None)
    if env_ctx is None and not hasattr(ctx, "get_revision_argument"):
        return False
    target = _resolved_target(ctx)
    return target is not None and target >= 48


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())
    if "pending_cost_verified" in tables:
        _VERIFIED.drop(bind=bind, checkfirst=True)
    if "pending_cost_meta" in tables and not _keep_provenance_meta():
        _META.drop(bind=bind, checkfirst=True)
    if _has_column(bind, "delegate_task", "cost_settled_at"):
        op.drop_column("delegate_task", "cost_settled_at")
    if _has_column(bind, "delegate_task", "origin_round_id"):
        op.drop_column("delegate_task", "origin_round_id")
    if _has_column(bind, "callback", "origin_round_id"):
        op.drop_column("callback", "origin_round_id")
    if _has_column(bind, "intent", "origin_round_id"):
        op.drop_column("intent", "origin_round_id")
