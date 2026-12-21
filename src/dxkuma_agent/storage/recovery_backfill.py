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


def _mapping(kind: str) -> dict[str, str]:
    return _STARTED_FIELDS if kind == _STARTED else _JOURNAL_FIELDS


def _is_complete(kind: str, payload: dict[str, Any]) -> bool:
    if kind == _STARTED:
        return "owner_token" in payload
    return any(
        key in payload for key in ("payload", "senders", "profiles", "owner_token")
    )


def _field_view(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    mapping = _mapping(kind)
    return {source: payload[source] for source in mapping if source in payload}


def _canonical(view: dict[str, Any]) -> str:
    present = {key: value for key, value in view.items() if value is not None}
    return json.dumps(present, sort_keys=True, ensure_ascii=False, default=str)


def _ts_key(ts: Any) -> float:
    value = _as_datetime(ts)
    if value is None:
        return float("-inf")
    if not isinstance(value, datetime):
        return float("-inf")
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    else:
        value = value.astimezone(UTC)
    return value.timestamp()


def _record_order(
    kind: str, ts: Any, payload: dict[str, Any], *, complete: bool | None = None
) -> tuple[int, float, str]:
    if complete is None:
        complete = _is_complete(kind, payload)
    return (1 if complete else 0, _ts_key(ts), _canonical(payload))


def _earlier(current: Any, incoming: Any) -> Any:
    if incoming is None:
        return current
    if current is None or _ts_key(incoming) < _ts_key(current):
        return incoming
    return current


def _later(current: Any, incoming: Any) -> Any:
    if incoming is None:
        return current
    if current is None or _ts_key(incoming) > _ts_key(current):
        return incoming
    return current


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
            "created_at": None,
            "updated_at": None,
            "started": None,
            "journal": None,
        },
    )
    entry["chat_id"] = chat_id
    entry["created_at"] = _earlier(entry["created_at"], ts)
    entry["updated_at"] = _later(entry["updated_at"], ts)
    fields = _field_view(kind, payload)
    complete = _is_complete(kind, payload)
    record = {
        "at": ts,
        "fields": fields,
        "order": _record_order(kind, ts, fields, complete=complete),
    }
    side = "started" if kind == _STARTED else "journal"
    current = entry[side]
    if current is None or record["order"] > current["order"]:
        entry[side] = record


def _existing_payload(kind: str, row: dict[str, Any]) -> dict[str, Any]:
    if kind == _STARTED:
        return {
            "round_id": row.get("started_round_id"),
            "owner_token": row.get("started_owner_token"),
            "forget_version": row.get("started_forget_version"),
        }
    return {
        "round_id": row.get("journal_round_id"),
        "pending_outcome": row.get("journal_pending_outcome"),
        "payload": _decode_json(row.get("journal_payload")),
        "senders": _decode_json(row.get("journal_senders")),
        "profiles": _decode_json(row.get("journal_profiles")),
        "owner_token": row.get("journal_owner_token"),
        "forget_version": row.get("journal_forget_version"),
    }


def _existing_side(
    kind: str, row: dict[str, Any]
) -> tuple[dict[str, Any], Any, bool, bool]:
    payload = _existing_payload(kind, row)
    mapping = _mapping(kind)
    columns = {source: mapping[source] for source in mapping}
    if kind == _STARTED:
        at_column = "started_at"
        complete = row.get("started_owner_token") is not None
    else:
        at_column = "journal_at"
        complete = any(
            row.get(columns[source]) is not None
            for source in ("payload", "senders", "profiles", "owner_token")
        )
    at = _as_datetime(row.get(at_column))
    present = at is not None or any(
        row.get(column) is not None for column in columns.values()
    )
    return payload, at, complete, present


def _apply_side(
    kind: str,
    current: dict[str, Any],
    *,
    incoming_side: dict[str, Any],
    changes: dict[str, Any],
) -> None:
    mapping = _mapping(kind)
    payload, at, complete, present = _existing_side(kind, current)
    fields = incoming_side["fields"]
    incoming_order = incoming_side["order"]
    if not present:
        for source, column in mapping.items():
            if source in fields:
                changes[column] = fields[source]
                current[column] = fields[source]
        if incoming_side["at"] is not None:
            at_column = "started_at" if kind == _STARTED else "journal_at"
            changes[at_column] = incoming_side["at"]
            current[at_column] = incoming_side["at"]
        return
    existing_order = _record_order(kind, at, payload, complete=complete)
    if incoming_order > existing_order:
        incoming_complete = _is_complete(kind, fields)
        for source, column in mapping.items():
            if incoming_complete:
                value = fields.get(source)
            elif source in fields:
                value = fields[source]
            else:
                continue
            if current.get(column) != value:
                changes[column] = value
                current[column] = value
        if incoming_side["at"] is not None:
            at_column = "started_at" if kind == _STARTED else "journal_at"
            if _as_datetime(current.get(at_column)) != incoming_side["at"]:
                changes[at_column] = incoming_side["at"]
                current[at_column] = incoming_side["at"]
        return
    if not complete:
        # 旧行只含部分字段时补齐缺失列，但不改动已有完整正文的轮次。
        for source, column in mapping.items():
            if source in fields and current.get(column) is None:
                value = fields[source]
                if value is not None:
                    changes[column] = value
                    current[column] = value
        if at is None and incoming_side["at"] is not None:
            at_column = "started_at" if kind == _STARTED else "journal_at"
            changes[at_column] = incoming_side["at"]
            current[at_column] = incoming_side["at"]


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
    if incoming_created is not None and (
        created is None or _ts_key(incoming_created) < _ts_key(created)
    ):
        changes["created_at"] = incoming_created
        current["created_at"] = incoming_created
    updated = _as_datetime(current.get("updated_at"))
    incoming_updated = incoming.get("updated_at")
    if incoming_updated is not None and (
        updated is None or _ts_key(incoming_updated) > _ts_key(updated)
    ):
        changes["updated_at"] = incoming_updated
        current["updated_at"] = incoming_updated
    if incoming.get("started") is not None:
        _apply_side(
            _STARTED,
            current,
            incoming_side=incoming["started"],
            changes=changes,
        )
    if incoming.get("journal") is not None:
        _apply_side(
            _JOURNAL,
            current,
            incoming_side=incoming["journal"],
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
    for kind, side_name, mapping in (
        (_STARTED, "started", _STARTED_FIELDS),
        (_JOURNAL, "journal", _JOURNAL_FIELDS),
    ):
        side = incoming.get(side_name)
        if side is None:
            continue
        at_column = "started_at" if kind == _STARTED else "journal_at"
        if side["at"] is not None:
            values[at_column] = side["at"]
        for source, column in mapping.items():
            if source in side["fields"]:
                values[column] = side["fields"][source]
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


_RESTORE_STARTED_COLUMNS = (
    "started_round_id",
    "started_owner_token",
    "started_forget_version",
    "started_at",
)
_RESTORE_JOURNAL_COLUMNS = (
    "journal_round_id",
    "journal_pending_outcome",
    "journal_payload",
    "journal_senders",
    "journal_profiles",
    "journal_owner_token",
    "journal_forget_version",
    "journal_at",
)


def restore_job_recovery_to_audit(
    conn: Connection, *, batch_size: int = _DEFAULT_BATCH_SIZE
) -> int:
    """降级前把 job_recovery 分批还原为旧版完整审计转录。"""
    if "job_recovery" not in sa.inspect(conn).get_table_names():
        return 0
    last_job_id: str | None = None
    inserted = 0
    fallback_ts = datetime.now(UTC)
    while True:
        stmt = sa.select(jr_t).order_by(jr_t.c.job_id).limit(batch_size)
        if last_job_id is not None:
            stmt = stmt.where(jr_t.c.job_id > last_job_id)
        rows = conn.execute(stmt).mappings().all()
        if not rows:
            break
        last_job_id = rows[-1]["job_id"]
        audit_rows: list[dict[str, Any]] = []
        for row in rows:
            job_id = row["job_id"]
            chat_id = row["chat_id"]
            if any(row.get(column) is not None for column in _RESTORE_STARTED_COLUMNS):
                body = {
                    "job_id": job_id,
                    "round_id": row.get("started_round_id"),
                    "owner_token": row.get("started_owner_token"),
                    "forget_version": row.get("started_forget_version"),
                }
                audit_rows.append(
                    {
                        "kind": _STARTED,
                        "chat_id": chat_id,
                        "ts": _as_datetime(row.get("started_at")) or fallback_ts,
                        "payload": body,
                    }
                )
            if any(row.get(column) is not None for column in _RESTORE_JOURNAL_COLUMNS):
                body = {
                    "job_id": job_id,
                    "round_id": row.get("journal_round_id"),
                    "pending_outcome": row.get("journal_pending_outcome"),
                    "payload": _decode_json(row.get("journal_payload")),
                    "senders": _decode_json(row.get("journal_senders")),
                    "profiles": _decode_json(row.get("journal_profiles")),
                    "owner_token": row.get("journal_owner_token"),
                    "forget_version": row.get("journal_forget_version"),
                }
                audit_rows.append(
                    {
                        "kind": _JOURNAL,
                        "chat_id": chat_id,
                        "ts": _as_datetime(row.get("journal_at")) or fallback_ts,
                        "payload": body,
                    }
                )
        for start in range(0, len(audit_rows), 500):
            batch = audit_rows[start : start + 500]
            conn.execute(audit_t.insert(), batch)
            inserted += len(batch)
    return inserted
