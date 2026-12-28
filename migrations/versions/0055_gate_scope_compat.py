"""独立门作用域快照与旧版本证明兼容

Revision ID: 0055
Revises: 0054
Create Date: 2026-12-28
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "0055"
down_revision: str | None = "0054"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PAGE = 300
_ALLOWED_SOURCES = ("plan_conflict", "event_plus_paid_cost", "legacy_proof")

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


def _has_table(bind: sa.engine.Connection, table: str) -> bool:
    return table in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.engine.Connection, table: str, column: str) -> bool:
    if not _has_table(bind, table):
        return False
    return column in {str(item["name"]) for item in sa.inspect(bind).get_columns(table)}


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


def _iso_time(value: Any) -> str | None:
    parsed = _as_datetime(value)
    if parsed is None:
        return None
    return parsed.astimezone(UTC).isoformat()


def _event_map(value: Any) -> dict[str, list[int]] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, dict):
        return None
    parsed: dict[str, list[int]] = {}
    for raw_key, raw_dims in value.items():
        dims = _int3(raw_dims)
        if not isinstance(raw_key, str) or not raw_key or dims is None:
            return None
        parsed[raw_key] = dims
    return parsed


def _ids_list(value: Any) -> list[str] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, list):
        return None
    if not all(isinstance(item, str) and item for item in value):
        return None
    return [str(item) for item in value]


def _iter_pending(bind: sa.engine.Connection) -> Iterator[dict[str, Any]]:
    last_task: str | None = None
    last_key: str | None = None
    while True:
        sql = (
            "SELECT task_id, charge_key, chat_id, tokens, cache_read, "
            "cache_creation, incurred_at FROM pending_cost"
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


def _iter_scopes(bind: sa.engine.Connection) -> Iterator[dict[str, Any]]:
    last_task: str | None = None
    last_key: str | None = None
    while True:
        sql = "SELECT task_id, charge_key, events FROM pending_cost_gate_scope"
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


def _live_events(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> tuple[dict[str, list[int]], dict[str, dict[str, Any]]]:
    values: dict[str, list[int]] = {}
    facts: dict[str, dict[str, Any]] = {}
    rows = (
        bind.execute(
            sa.text(
                "SELECT event_key, chat_id, tokens, cache_read, cache_creation, "
                "incurred_at FROM pending_cost_event "
                "WHERE task_id = :task_id AND charge_key = :charge_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        )
        .mappings()
        .all()
    )
    for row in rows:
        key = str(row["event_key"])
        values[key] = [
            max(0, int(row["tokens"] or 0)),
            max(0, int(row["cache_read"] or 0)),
            max(0, int(row["cache_creation"] or 0)),
        ]
        facts[key] = {
            "chat_id": str(row.get("chat_id") or ""),
            "incurred_at": _iso_time(row.get("incurred_at")),
        }
    return values, facts


def _charge_costs(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> tuple[list[int], list[str]]:
    if not _has_table(bind, "cost") or not _has_column(bind, "cost", "charge_key"):
        return [0, 0, 0], []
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
    total = [0, 0, 0]
    ids: list[str] = []
    for row in rows:
        ids.append(str(row["id"]))
        total[0] += max(0, int(row["tokens"] or 0))
        total[1] += max(0, int(row["cache_read_tokens"] or 0))
        total[2] += max(0, int(row["cache_creation_tokens"] or 0))
    return total, ids


def _restore_live(
    bind: sa.engine.Connection,
    *,
    task_id: str,
    charge_key: str,
    authoritative: dict[str, list[int]],
    live: dict[str, list[int]],
    synced: bool,
) -> bool:
    changed = False
    for key, values in authoritative.items():
        if key not in live or live[key] == values:
            continue
        changed = True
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
                "event_key": key,
                "tokens": values[0],
                "cache_read": values[1],
                "cache_creation": values[2],
            },
        )
    if not changed and not synced:
        return False
    all_events, _ = _live_events(bind, task_id, charge_key)
    # _live_events reads updated rows for restored keys and other live rows.
    live_total = [0, 0, 0]
    for values in all_events.values():
        for index in range(3):
            live_total[index] += values[index]
    bind.execute(
        sa.text(
            "UPDATE pending_cost SET tokens = :tokens, cache_read = :cache_read, "
            "cache_creation = :cache_creation "
            "WHERE task_id = :task_id AND charge_key = :charge_key"
        ),
        {
            "task_id": task_id,
            "charge_key": charge_key,
            "tokens": live_total[0],
            "cache_read": live_total[1],
            "cache_creation": live_total[2],
        },
    )
    return changed


def _convert_proof_versions(bind: sa.engine.Connection) -> None:
    if not _has_table(bind, "pending_cost_proof"):
        return
    last: tuple[str, str, str] | None = None
    while True:
        sql = "SELECT task_id, charge_key, event_key, detail FROM pending_cost_proof"
        params: dict[str, Any] = {"limit": _PAGE}
        if last is not None:
            sql += (
                " WHERE task_id > :task_id OR "
                "(task_id = :task_id AND (charge_key > :charge_key OR "
                "(charge_key = :charge_key AND event_key > :event_key)))"
            )
            params["task_id"], params["charge_key"], params["event_key"] = last
        sql += " ORDER BY task_id, charge_key, event_key LIMIT :limit"
        rows = bind.execute(sa.text(sql), params).mappings().all()
        if not rows:
            return
        for row in rows:
            last = (
                str(row["task_id"]),
                str(row["charge_key"]),
                str(row["event_key"]),
            )
            detail = _detail_dict(row.get("detail"))
            if detail.get("version") != 4:
                continue
            detail = dict(detail)
            detail["version"] = 3
            bind.execute(
                _PROOF.update()
                .where(_PROOF.c.task_id == str(row["task_id"]))
                .where(_PROOF.c.charge_key == str(row["charge_key"]))
                .where(_PROOF.c.event_key == str(row["event_key"]))
                .values(detail=detail)
            )


def _sync_existing_scopes(bind: sa.engine.Connection) -> None:
    for scope in list(_iter_scopes(bind)):
        task_id = str(scope["task_id"])
        charge_key = str(scope["charge_key"])
        events = _event_map(scope.get("events"))
        if not events:
            continue
        live, _ = _live_events(bind, task_id, charge_key)
        _restore_live(
            bind,
            task_id=task_id,
            charge_key=charge_key,
            authoritative=events,
            live=live,
            synced=False,
        )


def _proof_rows(
    bind: sa.engine.Connection, task_id: str, charge_key: str
) -> list[dict[str, Any]]:
    if not _has_table(bind, "pending_cost_proof"):
        return []
    return [
        dict(row)
        for row in (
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
    ]


def _backfill_scopes(bind: sa.engine.Connection, now: datetime) -> None:
    if not _has_table(bind, "pending_cost"):
        return
    for pending in list(_iter_pending(bind)):
        task_id = str(pending["task_id"])
        charge_key = str(pending["charge_key"])
        existing = bind.execute(
            sa.text(
                "SELECT 1 FROM pending_cost_gate_scope WHERE task_id = :task_id "
                "AND charge_key = :charge_key"
            ),
            {"task_id": task_id, "charge_key": charge_key},
        ).first()
        if existing is not None:
            continue
        gate = None
        if _has_table(bind, "pending_cost_proof_gate"):
            gate = (
                bind.execute(
                    sa.text(
                        "SELECT events, event_total, paid_total, paid_cost_ids, "
                        "baseline FROM pending_cost_proof_gate "
                        "WHERE task_id = :task_id AND charge_key = :charge_key"
                    ),
                    {"task_id": task_id, "charge_key": charge_key},
                )
                .mappings()
                .first()
            )
        required: set[str] = set()
        if _has_table(bind, "pending_cost_proof_required"):
            required = {
                str(row[0])
                for row in bind.execute(
                    sa.text(
                        "SELECT event_key FROM pending_cost_proof_required "
                        "WHERE task_id = :task_id AND charge_key = :charge_key"
                    ),
                    {"task_id": task_id, "charge_key": charge_key},
                ).all()
                if row[0] is not None
            }
        proofs = _proof_rows(bind, task_id, charge_key)
        live, live_facts = _live_events(bind, task_id, charge_key)
        gate_events: dict[str, list[int]] | None = None
        gate_baseline: list[int] | None = None
        if gate is not None:
            gate_events = _event_map(gate.get("events"))
            gate_baseline = _int3(gate.get("baseline"))
        proof_events: dict[str, list[int]] = {}
        proof_source: str | None = None
        proof_baseline: list[int] | None = None
        for row in proofs:
            detail = _detail_dict(row.get("detail"))
            key = str(row["event_key"])
            values = _int3(detail.get("event"))
            if values is not None:
                proof_events[key] = values
            source = str(detail.get("baseline_source") or "")
            if source in _ALLOWED_SOURCES and proof_source is None:
                proof_source = source
            candidate = _int3(detail.get("baseline"))
            if candidate is not None and proof_baseline is None:
                proof_baseline = candidate
        if gate_events is not None:
            scope_keys = set(gate_events)
        elif required:
            scope_keys = set(required)
        elif proof_events:
            scope_keys = set(proof_events)
        else:
            continue
        authoritative: dict[str, list[int]] = {}
        for key in sorted(scope_keys):
            if gate_events is not None and key in gate_events:
                authoritative[key] = list(gate_events[key])
            elif key in proof_events:
                authoritative[key] = list(proof_events[key])
            elif key in live:
                authoritative[key] = list(live[key])
            else:
                authoritative[key] = [0, 0, 0]
        observed_events = {
            key: list(live[key]) for key in sorted(scope_keys) if key in live
        }
        _restore_live(
            bind,
            task_id=task_id,
            charge_key=charge_key,
            authoritative=authoritative,
            live=live,
            synced=gate_events is not None or bool(proofs),
        )
        event_total = [0, 0, 0]
        for values in authoritative.values():
            for index in range(3):
                event_total[index] += values[index]
        paid_total, paid_ids = _charge_costs(bind, task_id, charge_key)
        baseline = [event_total[i] + paid_total[i] for i in range(3)]
        legacy_baseline = gate_baseline if gate_baseline is not None else proof_baseline
        bind.execute(
            _SCOPE.insert().values(
                task_id=task_id,
                charge_key=charge_key,
                events=authoritative,
                observed_events=observed_events,
                event_total=event_total,
                event_facts={
                    key: live_facts[key]
                    for key in sorted(scope_keys)
                    if key in live_facts
                },
                charge_facts={
                    "chat_id": str(pending.get("chat_id") or ""),
                    "incurred_at": _iso_time(pending.get("incurred_at")),
                },
                paid_total=paid_total,
                paid_cost_ids=paid_ids,
                baseline=baseline,
                baseline_source=proof_source or "event_plus_paid_cost",
                legacy_baseline=legacy_baseline,
                created_at=now,
            )
        )


def upgrade() -> None:
    bind = op.get_bind()
    _SCOPE.create(bind=bind, checkfirst=True)
    _convert_proof_versions(bind)
    _sync_existing_scopes(bind)
    _backfill_scopes(bind, datetime.now(UTC))


def downgrade() -> None:
    # 作用域表随 0054 的生命周期；降回 0054 时保留由 0054 自己管理。
    return
