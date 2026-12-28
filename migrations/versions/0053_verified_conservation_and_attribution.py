"""逐维度守恒证明、费用身份归属与运行期证明准入

Revision ID: 0053
Revises: 0052
Create Date: 2026-12-27
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any, cast

import sqlalchemy as sa
from alembic import op

revision: str = "0053"
down_revision: str | None = "0052"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PAGE = 300
_PLAN_KINDS = (
    "event_amount_mismatch",
    "dimension_overage",
    "paid_exceeds_aggregate",
)
_LEGACY_KIND = "legacy_balance_unverifiable"
_RECHECK_REASON = "old_0047_unverified"
_PROVENANCE_KEY = "legacy_provenance"
_TRUST_KEY = "legacy_synthetic_trust"
_OLD_0047 = "old_0047"
_CLEAN = "clean"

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
_REQUIRED = sa.Table(
    "pending_cost_proof_required",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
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


def _values(row: dict[str, Any]) -> list[int]:
    return [
        _nonneg(row.get("tokens")),
        _nonneg(row.get("cache_read")),
        _nonneg(row.get("cache_creation")),
    ]


def _paid_values(row: dict[str, Any]) -> list[int]:
    return [
        _nonneg(row.get("tokens")),
        _nonneg(row.get("cache_read_tokens")),
        _nonneg(row.get("cache_creation_tokens")),
    ]


def _residual_signature(charge_key: str, values: Sequence[int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _event_cost_id(task_id: str, charge_key: str, event_key: str) -> str:
    if charge_key == "base" and event_key == "base":
        cost_key = "base"
    else:
        cost_key = f"{charge_key}:{event_key}"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:{cost_key}").hex


def _int3(value: Any) -> list[int] | None:
    if not isinstance(value, list) or len(value) != 3:
        return None
    if not all(
        isinstance(item, int) and not isinstance(item, bool) and item >= 0
        for item in value
    ):
        return None
    return [int(item) for item in value]


def _as_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed
    return None


def _legacy_proof_facts(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    event_keys: set[str],
    cost_map: dict[str, list[int]],
) -> dict[str, dict[str, Any]]:
    if not _has_table(bind, "pending_cost_proof"):
        return {}
    rows = (
        bind.execute(
            sa.text(
                "SELECT event_key, kind, detail FROM pending_cost_proof "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    facts: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = str(row["event_key"])
        if key not in event_keys:
            continue
        detail = _detail_dict(row.get("detail"))
        if str(detail.get("event_key") or key) != key:
            continue
        event = _int3(detail.get("event"))
        paid = _int3(detail.get("paid"))
        if event is None or paid is None:
            continue
        event_cost_id = detail.get("event_cost_id")
        if event_cost_id is not None and str(event_cost_id) != _event_cost_id(
            task_id, charge_key, key
        ):
            continue
        ids: list[str] = []
        raw_ids = detail.get("paid_cost_ids")
        if isinstance(raw_ids, list):
            if not all(isinstance(item, str) and item for item in raw_ids):
                continue
            ids = [str(item) for item in raw_ids]
        else:
            raw_costs = detail.get("paid_costs")
            if isinstance(raw_costs, list):
                bad = False
                for item in raw_costs:
                    if not isinstance(item, dict):
                        bad = True
                        break
                    raw_id = item.get("id")
                    if raw_id:
                        if not isinstance(raw_id, str):
                            bad = True
                            break
                        ids.append(raw_id)
                if bad:
                    continue
        if ids:
            total = [0, 0, 0]
            valid = True
            for cost_id in ids:
                dims = cost_map.get(cost_id)
                if dims is None:
                    valid = False
                    break
                for index in range(3):
                    total[index] += dims[index]
            if not valid or total != paid:
                continue
        elif any(paid):
            continue
        charge_total = _int3(detail.get("charge_total"))
        baseline = _int3(detail.get("baseline"))
        if (
            charge_total is not None
            and baseline is not None
            and any(baseline[i] != charge_total[i] + paid[i] for i in range(3))
        ):
            continue
        facts[key] = {
            "event": event,
            "paid": paid,
            "kind": str(row["kind"]),
            "source": str(detail.get("baseline_source") or ""),
        }
    return facts


def _has_valid_plan_conflict(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    cost_map: dict[str, list[int]],
) -> bool:
    if not _has_table(bind, "pending_cost_conflict"):
        return False
    placeholders = ", ".join(f":k{i}" for i in range(len(_PLAN_KINDS)))
    rows = (
        bind.execute(
            sa.text(
                "SELECT kind, event_key, detail FROM pending_cost_conflict "
                "WHERE task_id = :task_id AND charge_key = :charge_key "
                f"AND kind IN ({placeholders})"
            ),
            {
                "task_id": task_id,
                "charge_key": charge_key,
                **{f"k{i}": kind for i, kind in enumerate(_PLAN_KINDS)},
            },
        )
        .mappings()
        .all()
    )
    for row in rows:
        kind = str(row["kind"])
        detail = _detail_dict(row.get("detail"))
        if str(detail.get("kind") or kind) != kind:
            continue
        event_key = row.get("event_key")
        if kind == "event_amount_mismatch":
            if not event_key or str(detail.get("event_key") or "") != str(event_key):
                continue
            event = _int3(detail.get("detail"))
            paid = _int3(detail.get("paid"))
            if event is None or paid is None or event == paid:
                continue
            cost_id = _event_cost_id(task_id, charge_key, str(event_key))
            if cost_map.get(cost_id) != paid:
                continue
            return True
        if kind == "dimension_overage":
            dimension = str(detail.get("dimension") or "")
            events_total = detail.get("events_total")
            expected = detail.get("expected")
            excess = detail.get("excess")
            if dimension not in {"tokens", "cache_read", "cache_creation"}:
                continue
            if not all(
                isinstance(item, int) and not isinstance(item, bool) and item >= 0
                for item in (events_total, expected, excess)
            ):
                continue
            events_total_i = cast(int, events_total)
            expected_i = cast(int, expected)
            excess_i = cast(int, excess)
            if excess_i <= 0 or events_total_i - expected_i != excess_i:
                continue
            return True
        if kind == "paid_exceeds_aggregate":
            if not event_key or str(detail.get("event_key") or "") != str(event_key):
                continue
            dimension = str(detail.get("dimension") or "")
            paid = detail.get("paid")
            expected = detail.get("expected")
            if dimension not in {"tokens", "cache_read", "cache_creation"}:
                continue
            if not all(
                isinstance(item, int) and not isinstance(item, bool) and item >= 0
                for item in (paid, expected)
            ):
                continue
            paid_i = cast(int, paid)
            expected_i = cast(int, expected)
            if paid_i <= expected_i:
                continue
            cost_id = _event_cost_id(task_id, charge_key, str(event_key))
            dims = cost_map.get(cost_id)
            index = {"tokens": 0, "cache_read": 1, "cache_creation": 2}[dimension]
            if dims is None or dims[index] != paid_i:
                continue
            return True
    return False


def _iter_tasks(bind: sa.engine.Connection) -> Iterator[str]:
    last: str | None = None
    while True:
        sql = "SELECT DISTINCT task_id FROM pending_cost"
        params: dict[str, Any] = {"limit": _PAGE}
        if last is not None:
            sql += " WHERE task_id > :last"
            params["last"] = last
        sql += " ORDER BY task_id LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).all()
        if not rows:
            return
        for row in rows:
            last = str(row[0])
            yield last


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
            "SELECT event_key, tokens, cache_read, cache_creation "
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


def _iter_charge_costs(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> Iterator[dict[str, Any]]:
    if not _has_table(bind, "cost") or not _has_column(bind, "cost", "charge_key"):
        return
    last_id: str | None = None
    while True:
        sql = (
            "SELECT id, tokens, cache_read_tokens, cache_creation_tokens FROM cost "
            "WHERE pool = 'delegate' AND task_id = :task_id "
            "AND charge_key = :charge_key"
        )
        params: dict[str, Any] = {
            "task_id": task_id,
            "charge_key": charge_key,
            "limit": _PAGE,
        }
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


def _meta(bind: sa.engine.Connection, key: str) -> str | None:
    if not _has_table(bind, "pending_cost_meta"):
        return None
    row = bind.execute(
        sa.text("SELECT value FROM pending_cost_meta WHERE key = :key"),
        {"key": key},
    ).first()
    return str(row[0]) if row is not None else None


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
    if _has_table(bind, "cost") and not _has_column(bind, "cost", "charge_key"):
        op.add_column("cost", sa.Column("charge_key", sa.String(32)))
    _REQUIRED.create(bind=bind, checkfirst=True)


def _conflict_paid_aggregates(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> list[list[int]]:
    """旧 0052 的整组冲突保留了已付各维度汇总；仅作归属线索使用。"""
    if not _has_table(bind, "pending_cost_conflict"):
        return []
    rows = (
        bind.execute(
            sa.text(
                "SELECT detail FROM pending_cost_conflict "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    aggregates: list[list[int]] = []
    for row in rows:
        detail = _detail_dict(row.get("detail"))
        paid_costs = detail.get("paid_costs")
        if isinstance(paid_costs, list):
            total = [0, 0, 0]
            seen = False
            for item in paid_costs:
                if not isinstance(item, dict):
                    continue
                seen = True
                total[0] += _nonneg(item.get("tokens"))
                total[1] += _nonneg(item.get("cache_read"))
                total[2] += _nonneg(item.get("cache_creation"))
            if seen:
                aggregates.append(total)
        elif isinstance(detail.get("paid"), list) and len(detail["paid"]) == 3:
            aggregates.append([_nonneg(x) for x in detail["paid"]])
    return aggregates


def _attribute_costs(bind: sa.engine.Connection) -> None:
    """仅按任务/费用事件身份归属 cost；无法证明的旧行清空类别而不猜时间。"""
    if not _has_table(bind, "cost") or not _has_column(bind, "cost", "charge_key"):
        return
    for task_id in _iter_tasks(bind):
        charges = [
            str(row[0])
            for row in bind.execute(
                sa.text(
                    "SELECT charge_key FROM pending_cost WHERE task_id = :task_id "
                    "ORDER BY charge_key"
                ),
                {"task_id": task_id},
            ).all()
        ]
        pending_created: dict[str, datetime | None] = {}
        for pending_row in bind.execute(
            sa.text(
                "SELECT charge_key, created_at FROM pending_cost "
                "WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).all():
            pending_created[str(pending_row[0])] = _as_datetime(pending_row[1])
        known: dict[str, str] = {}
        for charge_key in charges:
            for event in _iter_events(bind, task_id, charge_key):
                known[_event_cost_id(task_id, charge_key, str(event["event_key"]))] = (
                    charge_key
                )
        known[uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:base").hex] = (
            "base"
        )
        if _has_table(bind, "pending_cost_proof"):
            for row in (
                bind.execute(
                    sa.text(
                        "SELECT charge_key, detail FROM pending_cost_proof "
                        "WHERE task_id = :task_id"
                    ),
                    {"task_id": task_id},
                )
                .mappings()
                .all()
            ):
                detail = _detail_dict(row.get("detail"))
                proof_charge = str(row["charge_key"])
                ids: list[Any] = []
                raw_ids = detail.get("paid_cost_ids")
                if isinstance(raw_ids, list):
                    ids.extend(raw_ids)
                paid_costs = detail.get("paid_costs")
                if isinstance(paid_costs, list):
                    ids.extend(
                        item.get("id")
                        for item in paid_costs
                        if isinstance(item, dict) and item.get("id")
                    )
                for cost_id in ids:
                    known.setdefault(str(cost_id), proof_charge)
        aggregates: list[tuple[str, list[int]]] = []
        if _has_table(bind, "pending_cost_conflict"):
            for charge_key in charges:
                for dims in _conflict_paid_aggregates(bind, task_id, charge_key):
                    aggregates.append((charge_key, dims))
            for row in (
                bind.execute(
                    sa.text(
                        "SELECT charge_key, detail FROM pending_cost_conflict "
                        "WHERE task_id = :task_id"
                    ),
                    {"task_id": task_id},
                )
                .mappings()
                .all()
            ):
                detail = _detail_dict(row.get("detail"))
                proof_charge = str(row["charge_key"])
                paid_costs = detail.get("paid_costs")
                if isinstance(paid_costs, list):
                    for item in paid_costs:
                        if isinstance(item, dict) and item.get("id"):
                            known.setdefault(str(item["id"]), proof_charge)
        cost_rows = (
            bind.execute(
                sa.text(
                    "SELECT id, tokens, cache_read_tokens, cache_creation_tokens, "
                    "charge_key, created_at FROM cost WHERE pool = 'delegate' "
                    "AND task_id = :task_id ORDER BY id"
                ),
                {"task_id": task_id},
            )
            .mappings()
            .all()
        )
        for row in cost_rows:
            cost_id = str(row["id"])
            existing = row["charge_key"]
            existing_text = str(existing) if existing is not None else ""
            target: str | None = None
            if existing_text not in ("", "base"):
                # 运行期已经显式写下的独立类别优先于其他线索。
                target = existing_text
            elif cost_id in known:
                target = known[cost_id]
            elif existing_text == "base":
                cost_at = _as_datetime(row.get("created_at"))
                base_at = pending_created.get("base")
                if cost_at is not None and base_at is not None and cost_at > base_at:
                    # 旧 0052 只会在费用时间不晚于待账时间时猜测 base；更晚
                    # 写入的 base 是运行期显式事实，不能因金额未命中被清空。
                    target = "base"
            if target is None and aggregates:
                dims = _paid_values(dict(row))
                matches = {
                    charge for charge, aggregate in aggregates if aggregate == dims
                }
                if len(matches) == 1:
                    target = next(iter(matches))
            if target is None:
                if existing is not None and str(existing) not in charges:
                    # 独立类别没有对应待账行时，保留运行期显式写入的类别；
                    # 只有可能与旧 0052 时间猜测冲突的候选才清空。
                    target = str(existing)
            bind.execute(
                sa.text("UPDATE cost SET charge_key = :charge WHERE id = :id"),
                {"charge": target, "id": cost_id},
            )


def _negative_evidence(bind: sa.engine.Connection) -> tuple[bool, bool]:
    """返回 (是否见计划冲突证据, 是否存在 0052 固定 42 守恒证明)。"""
    plan = False
    conservation = False
    if _has_table(bind, "pending_cost_conflict"):
        placeholders = ", ".join(f":k{i}" for i in range(len(_PLAN_KINDS)))
        row = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_conflict "
                f"WHERE kind IN ({placeholders}) LIMIT 1"
            ),
            {f"k{i}": kind for i, kind in enumerate(_PLAN_KINDS)},
        ).first()
        plan = row is not None
    if _has_table(bind, "pending_cost_proof"):
        row = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_proof "
                "WHERE kind = 'plan_conflict_documented' LIMIT 1"
            )
        ).first()
        plan = plan or row is not None
        row = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_proof "
                "WHERE kind = 'charge_conservation' LIMIT 1"
            )
        ).first()
        conservation = row is not None
    return plan, conservation


def _has_legacy_conflict(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> bool:
    if not _has_table(bind, "pending_cost_conflict"):
        return False
    row = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_conflict WHERE task_id = :task_id "
            "AND charge_key = :charge_key AND kind = :kind LIMIT 1"
        ),
        {
            "task_id": task_id,
            "charge_key": charge_key,
            "kind": _LEGACY_KIND,
        },
    ).first()
    return row is not None


def _has_plan_conflict(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> bool:
    if not _has_table(bind, "pending_cost_conflict"):
        return False
    placeholders = ", ".join(f":k{i}" for i in range(len(_PLAN_KINDS)))
    row = bind.execute(
        sa.text(
            "SELECT 1 FROM pending_cost_conflict WHERE task_id = :task_id "
            "AND charge_key = :charge_key "
            f"AND kind IN ({placeholders}) LIMIT 1"
        ),
        {
            "task_id": task_id,
            "charge_key": charge_key,
            **{f"k{i}": kind for i, kind in enumerate(_PLAN_KINDS)},
        },
    ).first()
    return row is not None


def _clear_verification(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> None:
    for table in (_VERIFIED, _VERIFIED_EVENT, _PROOF):
        if not _has_table(bind, table.name):
            continue
        bind.execute(
            table.delete()
            .where(table.c.task_id == task_id)
            .where(table.c.charge_key == charge_key)
        )


def _add_recheck_conflict(
    bind: sa.engine.Connection,
    *,
    task_id: str,
    charge_key: str,
    event_key: str,
    pending: dict[str, Any],
    paid: list[int],
    now: datetime,
) -> None:
    conflict_id = hashlib.sha256(
        json.dumps(
            [task_id, charge_key, _RECHECK_REASON, event_key],
            sort_keys=True,
            ensure_ascii=False,
        ).encode("utf-8")
    ).hexdigest()[:32]
    existing = (
        bind.execute(
            sa.text(
                "SELECT event_key, detail FROM pending_cost_conflict "
                "WHERE task_id = :task_id AND charge_key = :charge_key "
                "AND kind = :kind"
            ),
            {
                "task_id": task_id,
                "charge_key": charge_key,
                "kind": _LEGACY_KIND,
            },
        )
        .mappings()
        .all()
    )
    for row in existing:
        detail = _detail_dict(row.get("detail"))
        if (
            str(row.get("event_key")) == event_key
            and str(detail.get("reason") or "") == _RECHECK_REASON
        ):
            return
    detail = {
        "kind": _LEGACY_KIND,
        "reason": _RECHECK_REASON,
        "pending": _values(pending),
        "paid_costs": [
            {
                "id": "",
                "tokens": paid[0],
                "cache_read": paid[1],
                "cache_creation": paid[2],
            }
        ],
    }
    bind.execute(
        _CONFLICT.insert().values(
            id=conflict_id,
            task_id=task_id,
            charge_key=charge_key,
            kind=_LEGACY_KIND,
            event_key=event_key,
            detail=detail,
            created_at=now,
        )
    )


def _reconcile(bind: sa.engine.Connection, now: datetime) -> None:
    if not (
        _has_table(bind, "pending_cost") and _has_table(bind, "pending_cost_event")
    ):
        _set_meta(bind, "legacy_gap_scan_done", "1", now)
        return
    _attribute_costs(bind)
    prior_provenance = _meta(bind, _PROVENANCE_KEY)
    any_disputed = False
    for pending in _iter_pending(bind):
        task_id = str(pending["task_id"])
        charge_key = str(pending["charge_key"])
        events: list[dict[str, Any]] = []
        event_map: dict[str, list[int]] = {}
        paid_costs: list[dict[str, Any]] = []
        paid = [0, 0, 0]
        cost_map: dict[str, list[int]] = {}
        for event in _iter_events(bind, task_id, charge_key):
            values = _values(event)
            event_key = str(event["event_key"])
            events.append({"event_key": event_key, "values": values})
            event_map[event_key] = values
        for row in _iter_charge_costs(bind, task_id, charge_key):
            dims = _paid_values(row)
            cost_map[str(row["id"])] = dims
            paid_costs.append(
                {
                    "id": str(row["id"]),
                    "tokens": dims[0],
                    "cache_read": dims[1],
                    "cache_creation": dims[2],
                }
            )
            for index in range(3):
                paid[index] += dims[index]
        proof_facts = _legacy_proof_facts(
            bind, task_id, charge_key, set(event_map), cost_map
        )
        recovered = False
        for event in events:
            fact = proof_facts.get(str(event["event_key"]))
            if fact is not None and fact["event"] != event["values"]:
                event["values"] = list(fact["event"])
                recovered = True
                bind.execute(
                    sa.text(
                        "UPDATE pending_cost_event SET tokens = :tokens, "
                        "cache_read = :cache_read, cache_creation = :cache_creation "
                        "WHERE task_id = :task_id AND charge_key = :charge_key "
                        "AND event_key = :event_key"
                    ),
                    {
                        "task_id": task_id,
                        "charge_key": charge_key,
                        "event_key": str(event["event_key"]),
                        "tokens": event["values"][0],
                        "cache_read": event["values"][1],
                        "cache_creation": event["values"][2],
                    },
                )
        marked_recovered = bool(proof_facts) and any(
            item["source"] == "legacy_proof" for item in proof_facts.values()
        )
        event_totals = [0, 0, 0]
        synthetic_keys: list[str] = []
        for event in events:
            values = list(event["values"])
            for index in range(3):
                event_totals[index] += values[index]
            if str(event["event_key"]) == _residual_signature(charge_key, values):
                synthetic_keys.append(str(event["event_key"]))
        pending_row = dict(pending)
        if recovered:
            bind.execute(
                sa.text(
                    "UPDATE pending_cost SET tokens = :tokens, "
                    "cache_read = :cache_read, cache_creation = :cache_creation "
                    "WHERE task_id = :task_id AND charge_key = :charge_key"
                ),
                {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "tokens": event_totals[0],
                    "cache_read": event_totals[1],
                    "cache_creation": event_totals[2],
                },
            )
            pending_row["tokens"] = event_totals[0]
            pending_row["cache_read"] = event_totals[1]
            pending_row["cache_creation"] = event_totals[2]
        has_plan = _has_valid_plan_conflict(bind, task_id, charge_key, cost_map)
        has_legacy = _has_legacy_conflict(bind, task_id, charge_key)
        # 正常 0047 计划修复会为本类别登记可核对事件/已付差异；旧 b480 不登记，
        # 合成残量只是改写后的余额。信任只看本任务本类别自己的有效证据，
        # 不看全库其他任务的迁移轨迹。
        proof_recovered = recovered or marked_recovered
        trusted = has_plan or proof_recovered or (not synthetic_keys and not has_legacy)
        _clear_verification(bind, task_id, charge_key)
        bind.execute(
            _REQUIRED.delete()
            .where(_REQUIRED.c.task_id == task_id)
            .where(_REQUIRED.c.charge_key == charge_key)
        )
        for event in events:
            bind.execute(
                _REQUIRED.insert().values(
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=str(event["event_key"]),
                    created_at=now,
                )
            )
        if trusted:
            if _has_table(bind, "pending_cost_conflict"):
                bind.execute(
                    _CONFLICT.delete()
                    .where(_CONFLICT.c.task_id == task_id)
                    .where(_CONFLICT.c.charge_key == charge_key)
                    .where(_CONFLICT.c.kind == _LEGACY_KIND)
                )
            baseline = [event_totals[i] + paid[i] for i in range(3)]
            kind = "plan_conflict_documented" if has_plan else "charge_conservation"
            baseline_source = (
                "plan_conflict"
                if has_plan
                else ("legacy_proof" if proof_recovered else "event_plus_paid_cost")
            )
            paid_ids = [item["id"] for item in paid_costs]
            for event in events:
                event_key = str(event["event_key"])
                detail = {
                    "version": 3,
                    "event_key": event_key,
                    "event": event["values"],
                    "event_cost_id": _event_cost_id(task_id, charge_key, event_key),
                    "charge_total": event_totals,
                    "paid": paid,
                    "paid_cost_ids": paid_ids,
                    "baseline": baseline,
                    "baseline_source": baseline_source,
                }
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
                bind.execute(
                    _VERIFIED_EVENT.insert().values(
                        task_id=task_id,
                        charge_key=charge_key,
                        event_key=event_key,
                        created_at=now,
                    )
                )
            if events:
                bind.execute(
                    _VERIFIED.insert().values(
                        task_id=task_id, charge_key=charge_key, created_at=now
                    )
                )
        else:
            any_disputed = True
            targets = synthetic_keys or [
                str(event["event_key"]) for event in events[:1]
            ]
            for event_key in targets:
                _add_recheck_conflict(
                    bind,
                    task_id=task_id,
                    charge_key=charge_key,
                    event_key=event_key,
                    pending=pending_row,
                    paid=paid,
                    now=now,
                )
    # provenance 记录的是升级前是否经过旧 0047 链；本轮新增的保守隔离
    # 不能把原本 clean 的正常链改写成 old_0047。0051/0052 会用争议把正常链
    # 误标成 old_0047，而计划冲突是正常 0047 链独有的逐项证据。
    if prior_provenance == _CLEAN:
        provenance = _CLEAN
    elif prior_provenance == _OLD_0047:
        plan_present, _conservation_present = _negative_evidence(bind)
        provenance = _CLEAN if plan_present else _OLD_0047
    else:
        provenance = _OLD_0047 if any_disputed else _CLEAN
    _set_meta(bind, _PROVENANCE_KEY, provenance, now)
    _set_meta(bind, "legacy_gap_scan_done", "1", now)


def upgrade() -> None:
    bind = op.get_bind()
    _ensure_schema(bind)
    _reconcile(bind, datetime.now(UTC))


def downgrade() -> None:
    bind = op.get_bind()
    if _has_table(bind, "pending_cost_proof_required"):
        _REQUIRED.drop(bind=bind, checkfirst=True)
