"""待账历史账本与五零五六归一化。

Revision ID: 0056
Revises: 0055
Create Date: 2026-12-28
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from dxkuma_agent.storage.cost import cost_event_id, ledger_cost_key
from dxkuma_agent.storage.pending_history import (
    ORIGIN_MIGRATION_LEGACY,
    event_fact,
    fallback_guard_key,
    int3,
    iso_time,
    json_list,
    json_obj,
    normalize_fact,
    residual_signature,
)

revision: str = "0056"
down_revision: str | None = "0055"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PAGE = 300
_MIGRATION_ID = "0056"
_LEGACY_CONFLICT = "legacy_balance_unverifiable"

_HISTORY = sa.Table(
    "pending_cost_history",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("revision", sa.Integer, nullable=False, server_default="1"),
    sa.Column("origin", sa.String(32), nullable=False),
    sa.Column("state", sa.String(32), nullable=False),
    sa.Column("scope_keys", sa.JSON(), nullable=False),
    sa.Column("authorized_events", sa.JSON(), nullable=False),
    sa.Column("candidate_events", sa.JSON(), nullable=False),
    sa.Column("candidates", sa.JSON(), nullable=False),
    sa.Column("charge_facts", sa.JSON(), nullable=False),
    sa.Column("paid_cost_ids", sa.JSON(), nullable=False),
    sa.Column("paid_total", sa.JSON(), nullable=False),
    sa.Column("baseline", sa.JSON()),
    sa.Column("baseline_source", sa.String(64)),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)
_AUDIT = sa.Table(
    "pending_cost_history_audit",
    sa.MetaData(),
    sa.Column("id", sa.String(64), primary_key=True),
    sa.Column("task_id", sa.String(64), nullable=False),
    sa.Column("charge_key", sa.String(32), nullable=False),
    sa.Column("revision", sa.Integer, nullable=False),
    sa.Column("actor", sa.String(128), nullable=False),
    sa.Column("action", sa.String(64), nullable=False),
    sa.Column("reason", sa.Text()),
    sa.Column("before", sa.JSON()),
    sa.Column("after", sa.JSON()),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_IDENTITY = sa.Table(
    "pending_cost_history_identity",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("migration_id", sa.String(32), nullable=False),
    sa.Column("source", sa.String(64), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_META = sa.Table(
    "pending_cost_meta",
    sa.MetaData(),
    sa.Column("key", sa.String(64), primary_key=True),
    sa.Column("value", sa.Text(), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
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
_GATE = sa.Table(
    "pending_cost_proof_gate",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("events", sa.JSON(), nullable=False),
    sa.Column("event_total", sa.JSON(), nullable=False),
    sa.Column("paid_total", sa.JSON(), nullable=False),
    sa.Column("paid_cost_ids", sa.JSON(), nullable=False),
    sa.Column("baseline", sa.JSON(), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_SCOPE = sa.Table(
    "pending_cost_gate_scope",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("events", sa.JSON(), nullable=False),
    sa.Column("observed_events", sa.JSON(), nullable=False),
    sa.Column("event_total", sa.JSON(), nullable=False),
    sa.Column("event_facts", sa.JSON(), nullable=False),
    sa.Column("charge_facts", sa.JSON(), nullable=False),
    sa.Column("paid_total", sa.JSON(), nullable=False),
    sa.Column("paid_cost_ids", sa.JSON(), nullable=False),
    sa.Column("baseline", sa.JSON(), nullable=False),
    sa.Column("baseline_source", sa.String(64), nullable=False),
    sa.Column("legacy_baseline", sa.JSON()),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)
_EVENT = sa.Table(
    "pending_cost_event",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("event_key", sa.String(64), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("tokens", sa.Integer, nullable=False),
    sa.Column("cache_read", sa.Integer, nullable=False),
    sa.Column("cache_creation", sa.Integer, nullable=False),
    sa.Column("incurred_at", sa.DateTime(timezone=True)),
)
_PENDING = sa.Table(
    "pending_cost",
    sa.MetaData(),
    sa.Column("task_id", sa.String(64), primary_key=True),
    sa.Column("charge_key", sa.String(32), primary_key=True),
    sa.Column("chat_id", sa.String(128), nullable=False),
    sa.Column("tokens", sa.Integer, nullable=False),
    sa.Column("cache_read", sa.Integer, nullable=False),
    sa.Column("cache_creation", sa.Integer, nullable=False),
    sa.Column("incurred_at", sa.DateTime(timezone=True)),
    sa.Column("history_state", sa.String(32)),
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
)


def _has_table(bind: sa.engine.Connection, table: str) -> bool:
    return table in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    if not _has_table(bind, table):
        return False
    return column in {str(item["name"]) for item in sa.inspect(bind).get_columns(table)}


def _insert_cls(dialect: str) -> Any:
    return sqlite_insert if dialect == "sqlite" else pg_insert


def _meta_value(bind: sa.engine.Connection, key: str) -> str | None:
    if not _has_table(bind, "pending_cost_meta"):
        return None
    row = bind.execute(
        sa.text("SELECT value FROM pending_cost_meta WHERE key = :key"), {"key": key}
    ).first()
    return str(row[0]) if row is not None else None


def _meta_set(bind: sa.engine.Connection, key: str, value: str, now: datetime) -> None:
    if not _has_table(bind, "pending_cost_meta"):
        return
    dialect = bind.dialect.name
    stmt = (
        _insert_cls(dialect)(_META)
        .values(key=key, value=value, updated_at=now)
        .on_conflict_do_update(
            index_elements=[_META.c.key],
            set_={"value": value, "updated_at": now},
        )
    )
    bind.execute(stmt)


def _add_history_state_column(bind: sa.engine.Connection) -> None:
    if not _has_table(bind, "pending_cost"):
        return
    if not _has_column(bind, "pending_cost", "history_state"):
        bind.execute(
            sa.text("ALTER TABLE pending_cost ADD COLUMN history_state VARCHAR(32)")
        )


def _lock_source_tables(bind: sa.engine.Connection) -> None:
    if bind.dialect.name != "postgresql":
        return
    tables = [
        "pending_cost",
        "pending_cost_event",
        "pending_cost_proof",
        "pending_cost_proof_required",
        "pending_cost_proof_gate",
        "pending_cost_gate_scope",
        "pending_cost_conflict",
        "pending_cost_verified",
        "pending_cost_verified_event",
        "cost",
    ]
    existing = [name for name in tables if _has_table(bind, name)]
    if existing:
        quoted = ", ".join(f'"{name}"' for name in existing)
        bind.execute(sa.text(f"LOCK TABLE {quoted} IN SHARE MODE"))


def _iter_pairs(
    bind: sa.engine.Connection,
    *,
    table: str,
    charge_expr: str,
    where: str,
) -> Iterator[tuple[str, str]]:
    if not _has_table(bind, table):
        return
    last_task: str | None = None
    last_charge: str | None = None
    while True:
        sql = (
            f"SELECT DISTINCT task_id, {charge_expr} AS charge_key FROM {table} "
            f"WHERE task_id IS NOT NULL AND {where}"
        )
        params: dict[str, Any] = {"limit": _PAGE}
        if last_task is not None and last_charge is not None:
            sql += (
                " AND (task_id > :last_task OR "
                "(task_id = :last_task AND "
                f"{charge_expr} > :last_charge))"
            )
            params["last_task"] = last_task
            params["last_charge"] = last_charge
        sql += " ORDER BY task_id, charge_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).all()
        if not rows:
            return
        for row in rows:
            task = str(row[0])
            charge = str(row[1]) if row[1] is not None else "base"
            last_task, last_charge = task, charge
            yield task, charge


def _snapshot_identity(bind: sa.engine.Connection, now: datetime) -> None:
    _IDENTITY.create(bind=bind, checkfirst=True)
    if _meta_value(bind, "history_cutover_done") == "1":
        return
    _lock_source_tables(bind)
    dialect = bind.dialect.name
    sources: list[tuple[str, str, str]] = [
        ("pending_cost", "charge_key", "charge_key IS NOT NULL"),
        ("pending_cost_event", "charge_key", "charge_key IS NOT NULL"),
        ("pending_cost_proof", "charge_key", "charge_key IS NOT NULL"),
        (
            "pending_cost_proof_required",
            "charge_key",
            "charge_key IS NOT NULL",
        ),
        ("pending_cost_proof_gate", "charge_key", "charge_key IS NOT NULL"),
        ("pending_cost_gate_scope", "charge_key", "charge_key IS NOT NULL"),
        ("pending_cost_conflict", "charge_key", "charge_key IS NOT NULL"),
        ("pending_cost_verified", "charge_key", "charge_key IS NOT NULL"),
        (
            "pending_cost_verified_event",
            "charge_key",
            "charge_key IS NOT NULL",
        ),
    ]
    if _has_table(bind, "cost") and _has_column(bind, "cost", "charge_key"):
        sources.append(
            (
                "cost",
                "COALESCE(NULLIF(charge_key, ''), 'base')",
                "pool = 'delegate'",
            )
        )
    for table, charge_expr, where in sources:
        batch: list[dict[str, Any]] = []
        for task_id, charge_key in _iter_pairs(
            bind, table=table, charge_expr=charge_expr, where=where
        ):
            batch.append(
                {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "migration_id": _MIGRATION_ID,
                    "source": table,
                    "created_at": now,
                }
            )
            if len(batch) >= _PAGE:
                bind.execute(
                    _insert_cls(dialect)(_IDENTITY)
                    .values(batch)
                    .on_conflict_do_nothing(
                        index_elements=[
                            _IDENTITY.c.task_id,
                            _IDENTITY.c.charge_key,
                        ]
                    )
                )
                batch = []
        if batch:
            bind.execute(
                _insert_cls(dialect)(_IDENTITY)
                .values(batch)
                .on_conflict_do_nothing(
                    index_elements=[_IDENTITY.c.task_id, _IDENTITY.c.charge_key]
                )
            )
    _meta_set(bind, "history_cutover_at", now.isoformat(), now)
    _meta_set(bind, "history_cutover_done", "1", now)


def _iter_pending(bind: sa.engine.Connection) -> Iterator[dict[str, Any]]:
    last_task: str | None = None
    last_charge: str | None = None
    while True:
        sql = (
            "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
            "cache_creation, incurred_at FROM pending_cost"
        )
        params: dict[str, Any] = {"limit": _PAGE}
        if last_task is not None and last_charge is not None:
            sql += (
                " WHERE task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_charge)"
            )
            params["last_task"] = last_task
            params["last_charge"] = last_charge
        sql += " ORDER BY task_id, charge_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last_task = str(row["task_id"])
            last_charge = str(row["charge_key"])
            yield dict(row)


def _fact_map(
    raw_events: Any,
    *,
    facts: Any = None,
    fallback: dict[str, dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    event_map = json_obj(raw_events)
    fact_map = json_obj(facts)
    for key, raw in event_map.items():
        values = int3(raw)
        if values is None:
            continue
        event_key = str(key)
        fact_raw = json_obj(fact_map.get(event_key))
        fallback_fact = (fallback or {}).get(event_key, {})
        chat = fact_raw.get("chat_id", fallback_fact.get("chat_id", ""))
        time_value = fact_raw.get("incurred_at", fallback_fact.get("incurred_at"))
        result[event_key] = event_fact(values, chat, time_value)
    return result


def _extract_proof_ids(detail: dict[str, Any]) -> list[str] | None:
    raw_ids = detail.get("paid_cost_ids")
    if isinstance(raw_ids, list):
        if all(isinstance(item, str) and item for item in raw_ids):
            return [str(item) for item in raw_ids]
        return None
    raw_costs = detail.get("paid_costs")
    if isinstance(raw_costs, list):
        ids: list[str] = []
        for item in raw_costs:
            if not isinstance(item, dict):
                return None
            raw_id = item.get("id")
            if raw_id:
                if not isinstance(raw_id, str):
                    return None
                ids.append(raw_id)
        return ids
    return None


def _paid_rows(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> tuple[list[str], list[int], dict[str, list[int]]]:
    if not _has_table(bind, "cost") or not _has_column(bind, "cost", "charge_key"):
        return [], [0, 0, 0], {}
    rows = (
        bind.execute(
            sa.text(
                "SELECT id, tokens, cache_read_tokens, cache_creation_tokens "
                "FROM cost WHERE pool = 'delegate' AND task_id = :task_id "
                "AND charge_key = :charge_key ORDER BY id"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    ids: list[str] = []
    total = [0, 0, 0]
    by_id: dict[str, list[int]] = {}
    for row in rows:
        dims = [
            max(0, int(row["tokens"] or 0)),
            max(0, int(row["cache_read_tokens"] or 0)),
            max(0, int(row["cache_creation_tokens"] or 0)),
        ]
        ids.append(str(row["id"]))
        by_id[str(row["id"])] = dims
        for index in range(3):
            total[index] += dims[index]
    return ids, total, by_id


def _live_events(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> dict[str, dict[str, Any]]:
    rows = (
        bind.execute(
            sa.text(
                "SELECT event_key, chat_id, tokens, cache_read, cache_creation, "
                "incurred_at FROM pending_cost_event WHERE task_id = :task_id "
                "AND charge_key = :charge_key ORDER BY event_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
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


def _proof_events_and_disagreements(
    bind: sa.engine.Connection,
    task_id: str,
    charge_key: str,
    live: dict[str, dict[str, Any]],
    actual_paid_ids: list[str],
    actual_paid_total: list[int],
    cost_map: dict[str, list[int]],
    reasons: list[str],
) -> tuple[dict[str, dict[str, Any]], list[int] | None, list[dict[str, Any]]]:
    if not _has_table(bind, "pending_cost_proof"):
        return {}, None, []
    rows = (
        bind.execute(
            sa.text(
                "SELECT event_key, kind, detail FROM pending_cost_proof "
                "WHERE task_id = :task_id AND charge_key = :charge_key "
                "ORDER BY event_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    facts: dict[str, dict[str, Any]] = {}
    baseline: list[int] | None = None
    raw_rows: list[dict[str, Any]] = []
    for row in rows:
        key = str(row["event_key"])
        detail = json_obj(row["detail"])
        raw_rows.append({"event_key": key, "kind": str(row["kind"]), "detail": detail})
        values = int3(detail.get("event"))
        if values is None:
            reasons.append(f"proof event invalid:{key}")
            continue
        live_fact = live.get(key, {})
        facts[key] = event_fact(
            values, live_fact.get("chat_id", ""), live_fact.get("incurred_at")
        )
        if key in live and live[key]["values"] != values:
            reasons.append(f"live differs from proof:{key}")
        if key not in live:
            reasons.append(f"proof key not live:{key}")
        paid_ids = _extract_proof_ids(detail)
        if paid_ids is not None and sorted(paid_ids) != sorted(actual_paid_ids):
            reasons.append("proof paid ids differ from actual")
        if "paid" in detail:
            paid = int3(detail.get("paid"))
            if paid is None or paid != actual_paid_total:
                reasons.append("proof paid differs from actual")
        charge_total = (
            int3(detail.get("charge_total")) if "charge_total" in detail else None
        )
        baseline_value = int3(detail.get("baseline")) if "baseline" in detail else None
        if baseline_value is not None and baseline is None:
            baseline = baseline_value
        if charge_total is not None and baseline_value is not None and "paid" in detail:
            paid = int3(detail.get("paid"))
            if paid is not None and any(
                baseline_value[i] != charge_total[i] + paid[i] for i in range(3)
            ):
                reasons.append("proof baseline equation invalid")
    return facts, baseline, raw_rows


def _legacy_disagreements(
    *,
    charge_key: str,
    pending: dict[str, Any],
    live: dict[str, dict[str, Any]],
    observed: dict[str, dict[str, Any]],
    scope_events: dict[str, dict[str, Any]],
    scope_facts: dict[str, Any],
    gate_events: dict[str, dict[str, Any]],
    gate_baseline: list[int] | None,
    gate_paid_total: list[int] | None,
    gate_paid_ids: list[str] | None,
    proof_events: dict[str, dict[str, Any]],
    proof_baseline: list[int] | None,
    actual_paid_ids: list[str],
    actual_paid_total: list[int],
    cost_map: dict[str, list[int]],
    conflicts: list[dict[str, Any]],
) -> list[str]:
    reasons: list[str] = []
    live_total = [0, 0, 0]
    for fact in live.values():
        values = fact["values"]
        for index in range(3):
            live_total[index] += values[index]
    pending_total = [
        max(0, int(pending.get("tokens") or 0)),
        max(0, int(pending.get("cache_read") or 0)),
        max(0, int(pending.get("cache_creation") or 0)),
    ]
    if pending_total != live_total:
        reasons.append("pending aggregate differs from live events")
    if observed:
        if set(observed) != set(live):
            reasons.append("observed keys differ from live")
        for key in sorted(set(observed) & set(live)):
            if observed[key]["values"] != live[key]["values"]:
                reasons.append(f"observed differs from live:{key}")
    if scope_events:
        if set(scope_events) != set(live):
            reasons.append("scope keys differ from live")
        for key in sorted(set(scope_events) & set(live)):
            if scope_events[key]["values"] != live[key]["values"]:
                reasons.append(f"scope differs from live:{key}")
        if scope_facts:
            if str(scope_facts.get("chat_id") or "") != str(
                pending.get("chat_id") or ""
            ) or iso_time(scope_facts.get("incurred_at")) != iso_time(
                pending.get("incurred_at")
            ):
                reasons.append("scope charge facts differ from pending")
    if gate_events:
        if set(gate_events) != set(live):
            reasons.append("gate keys differ from live")
        for key in sorted(set(gate_events) & set(live)):
            if gate_events[key]["values"] != live[key]["values"]:
                reasons.append(f"gate differs from live:{key}")
        if gate_paid_ids is not None and sorted(gate_paid_ids) != sorted(
            actual_paid_ids
        ):
            reasons.append("gate paid ids differ from actual")
        if gate_paid_total is not None and gate_paid_total != actual_paid_total:
            reasons.append("gate paid differs from actual")
        if gate_baseline is not None:
            gate_total = [0, 0, 0]
            for fact in gate_events.values():
                for index in range(3):
                    gate_total[index] += fact["values"][index]
            paid = gate_paid_total if gate_paid_total is not None else [0, 0, 0]
            if any(gate_baseline[i] != gate_total[i] + paid[i] for i in range(3)):
                reasons.append("gate baseline equation invalid")
    if proof_events:
        if set(proof_events) != set(live):
            reasons.append("proof keys differ from live")
        if proof_baseline is not None:
            proof_total = [0, 0, 0]
            for fact in proof_events.values():
                for index in range(3):
                    proof_total[index] += fact["values"][index]
            if any(
                proof_baseline[i] != proof_total[i] + actual_paid_total[i]
                for i in range(3)
            ):
                reasons.append("proof baseline differs from actual")
    # synthetic residual key commits to event dimensions at old repair time.
    for key in sorted(
        set(live)
        | set(observed)
        | set(scope_events)
        | set(gate_events)
        | set(proof_events)
    ):
        values_by_source: dict[tuple[int, int, int], None] = {}
        for source in (live, observed, scope_events, gate_events, proof_events):
            fact = source.get(key)
            if fact is not None:
                values_by_source[tuple(fact["values"])] = None
        if not values_by_source:
            continue
        matches = [
            values
            for values in values_by_source
            if residual_signature(charge_key, list(values)) == key
        ]
        if len(matches) > 1:
            reasons.append(f"synthetic key matches multiple values:{key}")
        live_fact = live.get(key)
        if (
            matches
            and live_fact is not None
            and tuple(live_fact["values"]) not in matches
        ):
            reasons.append(f"synthetic key hash differs from live:{key}")
        if matches and live_fact is None:
            reasons.append(f"synthetic key only non-live:{key}")
    for conflict in conflicts:
        kind = str(conflict.get("kind") or "")
        event_key = conflict.get("event_key")
        detail = json_obj(conflict.get("detail"))
        if kind == _LEGACY_CONFLICT:
            reasons.append("legacy conflict present")
            continue
        if kind == "event_amount_mismatch":
            if not event_key or str(detail.get("event_key") or "") != str(event_key):
                reasons.append("plan conflict event key invalid")
                continue
            event_dim = int3(detail.get("detail"))
            paid = int3(detail.get("paid"))
            if event_dim is None or paid is None or event_dim == paid:
                reasons.append("plan conflict detail invalid")
                continue
            cost_id = cost_event_id(
                str(pending["task_id"]),
                ledger_cost_key(str(pending["charge_key"]), str(event_key)),
            )
            if cost_map.get(cost_id) != paid:
                reasons.append("plan conflict paid cost mismatch")
        elif kind == "dimension_overage":
            dimension = str(detail.get("dimension") or "")
            events_total = detail.get("events_total")
            expected = detail.get("expected")
            excess = detail.get("excess")
            index = {"tokens": 0, "cache_read": 1, "cache_creation": 2}.get(dimension)
            if (
                index is None
                or not all(
                    isinstance(item, int) and not isinstance(item, bool) and item >= 0
                    for item in (events_total, expected, excess)
                )
                or cast_int(excess) <= 0
                or cast_int(events_total) - cast_int(expected) != cast_int(excess)
            ):
                reasons.append("dimension overage invalid")
                continue
            if cast_int(events_total) != live_total[index]:
                reasons.append("dimension overage differs from live events")
        elif kind == "paid_exceeds_aggregate":
            dimension = str(detail.get("dimension") or "")
            paid_value = detail.get("paid")
            expected = detail.get("expected")
            index = {"tokens": 0, "cache_read": 1, "cache_creation": 2}.get(dimension)
            if (
                index is None
                or not isinstance(paid_value, int)
                or not isinstance(expected, int)
                or isinstance(paid_value, bool)
                or isinstance(expected, bool)
                or paid_value <= expected
            ):
                reasons.append("paid exceeds aggregate invalid")
                continue
            if not event_key:
                reasons.append("paid exceeds aggregate missing event")
                continue
            cost_id = cost_event_id(
                str(pending["task_id"]),
                ledger_cost_key(str(pending["charge_key"]), str(event_key)),
            )
            dims = cost_map.get(cost_id)
            if dims is None or dims[index] != paid_value:
                reasons.append("paid exceeds aggregate cost mismatch")
        else:
            reasons.append(f"unknown conflict kind:{kind}")
    return reasons


def cast_int(value: Any) -> int:
    return int(value)


def _history_for_pending(
    bind: sa.engine.Connection,
    pending: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    task_id = str(pending["task_id"])
    charge_key = str(pending["charge_key"])
    live = _live_events(bind, task_id, charge_key)
    scope_row = None
    if _has_table(bind, "pending_cost_gate_scope"):
        row = (
            bind.execute(
                sa.text(
                    "SELECT events, observed_events, event_facts, charge_facts, "
                    "baseline, legacy_baseline, baseline_source "
                    "FROM pending_cost_gate_scope WHERE task_id = :task_id "
                    "AND charge_key = :charge_key"
                ),
                {"task_id": task_id, "charge_key": charge_key},
            )
            .mappings()
            .first()
        )
        scope_row = dict(row) if row is not None else None
    observed: dict[str, dict[str, Any]] = {}
    scope_events: dict[str, dict[str, Any]] = {}
    scope_facts: dict[str, Any] = {}
    if scope_row is not None:
        observed = _fact_map(
            scope_row.get("observed_events"),
            facts=scope_row.get("event_facts"),
            fallback=live,
        )
        scope_events = _fact_map(
            scope_row.get("events"),
            facts=scope_row.get("event_facts"),
            fallback=live,
        )
        scope_facts = json_obj(scope_row.get("charge_facts"))
    gate_row = None
    if _has_table(bind, "pending_cost_proof_gate"):
        row = (
            bind.execute(
                sa.text(
                    "SELECT events, baseline, paid_total, paid_cost_ids "
                    "FROM pending_cost_proof_gate WHERE task_id = :task_id "
                    "AND charge_key = :charge_key"
                ),
                {"task_id": task_id, "charge_key": charge_key},
            )
            .mappings()
            .first()
        )
        gate_row = dict(row) if row is not None else None
    gate_events = (
        _fact_map(gate_row.get("events"), fallback=live) if gate_row is not None else {}
    )
    raw_gate_ids = (
        json_list(gate_row.get("paid_cost_ids")) if gate_row is not None else None
    )
    gate_ids = (
        [str(item) for item in raw_gate_ids] if isinstance(raw_gate_ids, list) else None
    )
    gate_paid_total = (
        int3(json_list(gate_row.get("paid_total"))) if gate_row is not None else None
    )
    gate_baseline = (
        int3(json_list(gate_row.get("baseline"))) if gate_row is not None else None
    )
    required_keys: list[str] = []
    if _has_table(bind, "pending_cost_proof_required"):
        required_keys = [
            str(row[0])
            for row in bind.execute(
                sa.text(
                    "SELECT event_key FROM pending_cost_proof_required "
                    "WHERE task_id = :task_id AND charge_key = :charge_key "
                    "ORDER BY event_key"
                ),
                {"task_id": task_id, "charge_key": charge_key},
            ).all()
            if row[0] is not None
        ]
    paid_ids, paid_total, cost_map = _paid_rows(bind, task_id, charge_key)
    reasons: list[str] = []
    proof_events, proof_baseline, raw_proofs = _proof_events_and_disagreements(
        bind,
        task_id,
        charge_key,
        live,
        paid_ids,
        paid_total,
        cost_map,
        reasons,
    )
    conflicts: list[dict[str, Any]] = []
    if _has_table(bind, "pending_cost_conflict"):
        rows = (
            bind.execute(
                sa.text(
                    "SELECT kind, event_key, detail FROM pending_cost_conflict "
                    "WHERE task_id = :task_id AND charge_key = :charge_key "
                    "ORDER BY kind, event_key"
                ),
                {"task_id": task_id, "charge_key": charge_key},
            )
            .mappings()
            .all()
        )
        for row in rows:
            conflicts.append(
                {
                    "kind": str(row["kind"]),
                    "event_key": row["event_key"],
                    "detail": json_obj(row["detail"]),
                }
            )
    reasons.extend(
        _legacy_disagreements(
            charge_key=charge_key,
            pending=pending,
            live=live,
            observed=observed,
            scope_events=scope_events,
            scope_facts=scope_facts,
            gate_events=gate_events,
            gate_baseline=gate_baseline,
            gate_paid_total=gate_paid_total,
            gate_paid_ids=gate_ids,
            proof_events=proof_events,
            proof_baseline=proof_baseline,
            actual_paid_ids=paid_ids,
            actual_paid_total=paid_total,
            cost_map=cost_map,
            conflicts=conflicts,
        )
    )
    # Deduplicate reasons while keeping order deterministic.
    reasons = list(dict.fromkeys(reasons))
    scope_key_set: set[str] = set(live)
    scope_key_set.update(observed)
    scope_key_set.update(scope_events)
    scope_key_set.update(gate_events)
    scope_key_set.update(proof_events)
    scope_key_set.update(required_keys)
    if not scope_key_set:
        scope_key_set.add(
            fallback_guard_key(
                charge_key,
                [
                    max(0, int(pending.get("tokens") or 0)),
                    max(0, int(pending.get("cache_read") or 0)),
                    max(0, int(pending.get("cache_creation") or 0)),
                ],
            )
        )
    candidate_events: dict[str, dict[str, Any]] = {}
    for key in sorted(scope_key_set):
        for source in (live, observed, scope_events, gate_events, proof_events):
            fact = normalize_fact(source.get(key))
            if fact is not None:
                candidate_events[key] = fact
                break
    script_charge_facts = {
        "chat_id": str(pending.get("chat_id") or ""),
        "incurred_at": iso_time(pending.get("incurred_at")),
    }
    baseline = [0, 0, 0]
    for fact in live.values():
        for index in range(3):
            baseline[index] += fact["values"][index]
    baseline = [baseline[i] + paid_total[i] for i in range(3)]
    state = "disputed" if reasons else "legacy_unverified"
    return {
        "task_id": task_id,
        "charge_key": charge_key,
        "revision": 1,
        "origin": ORIGIN_MIGRATION_LEGACY,
        "state": state,
        "scope_keys": sorted(scope_key_set),
        "authorized_events": {},
        "candidate_events": candidate_events,
        "candidates": {
            "live_events": live,
            "observed_events": observed,
            "scope_events": scope_events,
            "gate_events": gate_events,
            "proof_events": proof_events,
            "scope_charge_facts": scope_facts,
            "gate_baseline": gate_baseline,
            "proof_baseline": proof_baseline,
            "proof_rows": raw_proofs,
            "conflicts": conflicts,
            "paid_cost_ids": paid_ids,
            "paid_total": paid_total,
            "disagreements": reasons,
        },
        "charge_facts": script_charge_facts,
        "paid_cost_ids": paid_ids,
        "paid_total": paid_total,
        "baseline": baseline,
        "baseline_source": "legacy_candidate",
        "created_at": now,
        "updated_at": now,
        "_reasons": reasons,
    }


def _sync_projections(
    bind: sa.engine.Connection,
    history: dict[str, Any],
    now: datetime,
) -> None:
    task_id = str(history["task_id"])
    charge_key = str(history["charge_key"])
    state = str(history["state"])
    scope_keys = sorted(
        {str(key) for key in json_list(history.get("scope_keys")) if key is not None}
    )
    auth_raw = json_obj(history.get("authorized_events"))
    auth: dict[str, dict[str, Any]] = {}
    for key, fact in auth_raw.items():
        normalized = normalize_fact(fact)
        if normalized is not None:
            auth[str(key)] = normalized
    projected = set(auth) if state in {"active", "authorized"} else set()
    required_keys = sorted(set(scope_keys) | set(auth))
    projection_tables = [_PROOF, _REQUIRED, _VERIFIED_EVENT, _GATE]
    if _has_table(bind, "pending_cost_gate_scope"):
        projection_tables.append(_SCOPE)
    for table in projection_tables:
        bind.execute(
            table.delete()
            .where(table.c.task_id == task_id)
            .where(table.c.charge_key == charge_key)
        )
    bind.execute(
        _VERIFIED.delete()
        .where(_VERIFIED.c.task_id == task_id)
        .where(_VERIFIED.c.charge_key == charge_key)
    )
    if projected:
        bind.execute(
            _VERIFIED.insert().values(
                task_id=task_id, charge_key=charge_key, created_at=now
            )
        )
    for key in required_keys:
        dialect = bind.dialect.name
        bind.execute(
            _insert_cls(dialect)(_REQUIRED)
            .values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=key,
                created_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    _REQUIRED.c.task_id,
                    _REQUIRED.c.charge_key,
                    _REQUIRED.c.event_key,
                ]
            )
        )
    if not projected:
        return
    event_total = [0, 0, 0]
    for fact in auth.values():
        for index in range(3):
            event_total[index] += fact["values"][index]
    paid_ids, paid_total, _ = _paid_rows(bind, task_id, charge_key)
    baseline = [event_total[i] + paid_total[i] for i in range(3)]
    source = str(history.get("baseline_source") or "event_plus_paid_cost")
    for key in sorted(projected):
        values = auth[key]["values"]
        detail = {
            "version": 3,
            "event_key": key,
            "event": values,
            "event_cost_id": cost_event_id(task_id, f"{charge_key}:{key}")
            if not (charge_key == "base" and key == "base")
            else cost_event_id(task_id, "base"),
            "charge_total": event_total,
            "paid": paid_total,
            "paid_cost_ids": paid_ids,
            "baseline": baseline,
            "baseline_source": source,
        }
        bind.execute(
            _PROOF.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=key,
                kind="charge_conservation",
                detail=detail,
                created_at=now,
            )
        )
        bind.execute(
            _VERIFIED_EVENT.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                event_key=key,
                created_at=now,
            )
        )


def _backfill_legacy(bind: sa.engine.Connection, now: datetime) -> None:
    dialect = bind.dialect.name
    for pending in _iter_pending(bind):
        task_id = str(pending["task_id"])
        charge_key = str(pending["charge_key"])
        existing = (
            bind.execute(
                sa.text(
                    "SELECT origin FROM pending_cost_history WHERE task_id = :task_id "
                    "AND charge_key = :charge_key"
                ),
                {"task_id": task_id, "charge_key": charge_key},
            )
            .mappings()
            .first()
        )
        if existing is not None:
            marker = (
                "legacy"
                if str(existing["origin"]) == ORIGIN_MIGRATION_LEGACY
                else "runtime"
            )
            bind.execute(
                sa.text(
                    "UPDATE pending_cost SET history_state = :marker "
                    "WHERE task_id = :task_id AND charge_key = :charge_key "
                    "AND history_state IS NULL"
                ),
                {
                    "marker": marker,
                    "task_id": task_id,
                    "charge_key": charge_key,
                },
            )
            continue
        in_identity = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_history_identity "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        ).first()
        if in_identity is None:
            # 迁移 cutover 后旧版新建的 native pending：留给新运行期 adopt。
            continue
        row = _history_for_pending(bind, pending, now)
        reasons = row.pop("_reasons")
        bind.execute(
            _insert_cls(dialect)(_HISTORY)
            .values(**row)
            .on_conflict_do_nothing(
                index_elements=[_HISTORY.c.task_id, _HISTORY.c.charge_key]
            )
        )
        bind.execute(
            sa.text(
                "UPDATE pending_cost SET history_state = 'legacy' "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            ),
            {"task_id": row["task_id"], "charge_key": row["charge_key"]},
        )
        bind.execute(
            _AUDIT.insert().values(
                id=uuid.uuid4().hex,
                task_id=row["task_id"],
                charge_key=row["charge_key"],
                revision=1,
                actor="migration:0056",
                action="legacy_issued",
                reason="; ".join(reasons)
                if reasons
                else "consistent candidates unverified",
                before=None,
                after={
                    "state": row["state"],
                    "origin": row["origin"],
                    "scope_keys": row["scope_keys"],
                    "paid_total": row["paid_total"],
                    "baseline": row["baseline"],
                },
                created_at=now,
            )
        )


def _sync_all_projections(bind: sa.engine.Connection, now: datetime) -> None:
    last_task: str | None = None
    last_charge: str | None = None
    while True:
        sql = "SELECT * FROM pending_cost_history"
        params: dict[str, Any] = {"limit": _PAGE}
        if last_task is not None and last_charge is not None:
            sql += (
                " WHERE task_id > :last_task OR "
                "(task_id = :last_task AND charge_key > :last_charge)"
            )
            params["last_task"] = last_task
            params["last_charge"] = last_charge
        sql += " ORDER BY task_id, charge_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last_task = str(row["task_id"])
            last_charge = str(row["charge_key"])
            history = dict(row)
            _sync_projections(bind, history, now)
            if history.get("origin") != ORIGIN_MIGRATION_LEGACY:
                bind.execute(
                    sa.text(
                        "UPDATE pending_cost SET history_state = 'runtime' "
                        "WHERE task_id = :task_id AND charge_key = :charge_key "
                        "AND history_state IS NULL"
                    ),
                    {"task_id": last_task, "charge_key": last_charge},
                )


def upgrade() -> None:
    bind = op.get_bind()
    now = datetime.now(UTC)
    _add_history_state_column(bind)
    _HISTORY.create(bind=bind, checkfirst=True)
    _AUDIT.create(bind=bind, checkfirst=True)
    _snapshot_identity(bind, now)
    _backfill_legacy(bind, now)
    # 旧投影全部作废：先清空所有可消费证明/验证/必证与 gate/scope，
    # 再由 history 单向重建（legacy 未和解只重建成 required 隔离哨兵）。
    for table in (_PROOF, _REQUIRED, _VERIFIED_EVENT, _VERIFIED):
        if _has_table(bind, table.name):
            bind.execute(table.delete())
    if _has_table(bind, "pending_cost_proof_gate"):
        bind.execute(_GATE.delete())
    if _has_table(bind, "pending_cost_gate_scope"):
        bind.execute(_SCOPE.delete())
    _sync_all_projections(bind, now)


def downgrade() -> None:
    # 0056 只增加 history/identity/audit 与 history_state；旧版本忽略增量对象，
    # 降级保留账本与审计，重升时幂等，避免丢失已签发授权/和解记录。
    return
