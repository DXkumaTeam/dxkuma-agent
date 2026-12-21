"""从旧审计转录批量回填 job_recovery（迁移与 SQLite 轻量升级共用）。"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import job_recovery as jr_t

_STARTED = "job_execution_started"
_JOURNAL = "job_pending_recovery"
_DEFAULT_BATCH_SIZE = 1000

_STARTED_FIELDS = {
    "round_id": "started_round_id",
    "owner_token": "started_owner_token",
    "forget_version": "started_forget_version",
}
_JOURNAL_FIELDS = {
    "round_id": "journal_round_id",
    "pending_outcome": "journal_pending_outcome",
    "payload": "journal_payload",
    "senders": "journal_senders",
    "profiles": "journal_profiles",
    "owner_token": "journal_owner_token",
    "forget_version": "journal_forget_version",
}


def _as_datetime(value: Any) -> Any:
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    return value


def _decode_json(value: Any) -> Any:
    if isinstance(value, bytes):
        value = value.decode()
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _chunks(items: list[str], size: int = 400) -> Iterable[list[str]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _summary(kind: str, job_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    if kind == _STARTED:
        return {
            "job_id": job_id,
            "round_id": payload.get("round_id"),
            "forget_version": payload.get("forget_version"),
        }
    return {
        "job_id": job_id,
        "round_id": payload.get("round_id"),
        "pending_outcome": payload.get("pending_outcome"),
        "forget_version": payload.get("forget_version"),
    }


def _merge_incoming(
    entries: dict[str, dict[str, Any]],
    job_id: str,
    *,
    chat_id: str,
    kind: str,
    ts: Any,
    payload: dict[str, Any],
) -> None:
    entry = entries.setdefault(
        job_id,
        {
            "chat_id": chat_id,
            "created_at": ts,
            "updated_at": ts,
            "started_at": None,
            "started": {},
            "journal_at": None,
            "journal": {},
        },
    )
    entry["chat_id"] = chat_id
    if ts is not None:
        created = entry.get("created_at")
        updated = entry.get("updated_at")
        if created is None or ts < created:
            entry["created_at"] = ts
        if updated is None or ts > updated:
            entry["updated_at"] = ts
        if kind == _STARTED:
            if entry["started_at"] is None or ts > entry["started_at"]:
                entry["started_at"] = ts
        else:
            if entry["journal_at"] is None or ts > entry["journal_at"]:
                entry["journal_at"] = ts
    mapping = _STARTED_FIELDS if kind == _STARTED else _JOURNAL_FIELDS
    target = entry["started" if kind == _STARTED else "journal"]
    for source, column in mapping.items():
        if source in payload:
            target[column] = payload[source]


def _apply_side(
    existing: dict[str, Any],
    *,
    at_column: str,
    fields: dict[str, Any],
    incoming_at: Any,
    changes: dict[str, Any],
) -> None:
    previous_at = _as_datetime(existing.get(at_column))
    incoming_is_newer = (
        incoming_at is None or previous_at is None or incoming_at >= previous_at
    )
    for column, value in fields.items():
        previous = _decode_json(existing.get(column))
        if (incoming_is_newer or previous is None) and previous != value:
            changes[column] = value
            existing[column] = value
    if (
        incoming_at is not None
        and (previous_at is None or incoming_at >= previous_at)
        and previous_at != incoming_at
    ):
        changes[at_column] = incoming_at
        existing[at_column] = incoming_at


def _merge_existing(
    existing: dict[str, Any], incoming: dict[str, Any], job_id: str
) -> dict[str, Any]:
    current = dict(existing)
    for column in (
        "started_round_id",
        "started_owner_token",
        "started_forget_version",
        "started_at",
        "journal_round_id",
        "journal_pending_outcome",
        "journal_payload",
        "journal_senders",
        "journal_profiles",
        "journal_owner_token",
        "journal_forget_version",
        "journal_at",
        "created_at",
        "updated_at",
        "chat_id",
    ):
        if column in current and current[column] is not None:
            if column.endswith("_at") or column in {"created_at", "updated_at"}:
                current[column] = _as_datetime(current[column])
            elif column in {
                "journal_payload",
                "journal_senders",
                "journal_profiles",
            }:
                current[column] = _decode_json(current[column])
    changes: dict[str, Any] = {}
    if incoming.get("chat_id") and current.get("chat_id") != incoming["chat_id"]:
        changes["chat_id"] = incoming["chat_id"]
        current["chat_id"] = incoming["chat_id"]
    created = _as_datetime(current.get("created_at"))
    incoming_created = incoming.get("created_at")
    if incoming_created is not None and (created is None or incoming_created < created):
        changes["created_at"] = incoming_created
        current["created_at"] = incoming_created
    updated = _as_datetime(current.get("updated_at"))
    incoming_updated = incoming.get("updated_at")
    if incoming_updated is not None and (updated is None or incoming_updated > updated):
        changes["updated_at"] = incoming_updated
        current["updated_at"] = incoming_updated
    _apply_side(
        current,
        at_column="started_at",
        fields=incoming["started"],
        incoming_at=incoming.get("started_at"),
        changes=changes,
    )
    _apply_side(
        current,
        at_column="journal_at",
        fields=incoming["journal"],
        incoming_at=incoming.get("journal_at"),
        changes=changes,
    )
    return changes


def _insert_values(incoming: dict[str, Any], job_id: str) -> dict[str, Any]:
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "job_id": job_id,
        "chat_id": incoming["chat_id"],
        "created_at": incoming.get("created_at") or now,
        "updated_at": incoming.get("updated_at") or now,
    }
    if incoming.get("started_at") is not None:
        values["started_at"] = incoming["started_at"]
    values.update(incoming["started"])
    if incoming.get("journal_at") is not None:
        values["journal_at"] = incoming["journal_at"]
    values.update(incoming["journal"])
    return values


def backfill_job_recovery(
    conn: Connection, *, batch_size: int = _DEFAULT_BATCH_SIZE
) -> int:
    inserted = 0
    last_id: Any = None
    update_audit = (
        audit_t.update()
        .where(audit_t.c.id == sa.bindparam("target_audit_id"))
        .values(payload=sa.bindparam("target_audit_payload"))
    )
    while True:
        params: dict[str, Any] = {"limit": batch_size}
        sql = (
            "SELECT id, kind, chat_id, ts, payload FROM audit "
            "WHERE kind IN ('job_execution_started', 'job_pending_recovery') "
        )
        if last_id is not None:
            sql += "AND id > :last_id "
            params["last_id"] = last_id
        sql += "ORDER BY id LIMIT :limit"
        rows = conn.execute(sa.text(sql), params).all()
        if not rows:
            break
        last_id = rows[-1][0]
        entries: dict[str, dict[str, Any]] = {}
        audit_updates: list[dict[str, Any]] = []
        for row_id, kind, chat_id, raw_ts, raw_payload in rows:
            payload = _decode_json(raw_payload)
            if not isinstance(payload, dict):
                continue
            job_id = payload.get("job_id")
            if not isinstance(job_id, str) or not job_id:
                continue
            ts = _as_datetime(raw_ts)
            _merge_incoming(
                entries,
                job_id,
                chat_id=chat_id,
                kind=kind,
                ts=ts,
                payload=payload,
            )
            summary = _summary(kind, job_id, payload)
            if payload != summary:
                audit_updates.append(
                    {"target_audit_id": row_id, "target_audit_payload": summary}
                )
        if not entries:
            if audit_updates:
                conn.execute(update_audit, audit_updates)
            continue
        existing: dict[str, dict[str, Any]] = {}
        for chunk in _chunks(list(entries)):
            for record in conn.execute(
                sa.select(jr_t).where(jr_t.c.job_id.in_(chunk))
            ).mappings():
                existing[record["job_id"]] = dict(record)
        for job_id, incoming in entries.items():
            current = existing.get(job_id)
            if current is None:
                conn.execute(jr_t.insert().values(**_insert_values(incoming, job_id)))
                inserted += 1
                continue
            changes = _merge_existing(current, incoming, job_id)
            if changes:
                conn.execute(
                    jr_t.update().where(jr_t.c.job_id == job_id).values(**changes)
                )
        if audit_updates:
            conn.execute(update_audit, audit_updates)
    return inserted
