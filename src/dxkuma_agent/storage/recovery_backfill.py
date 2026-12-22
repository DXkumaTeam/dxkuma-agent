"""从旧审计转录批量回填 job_recovery（迁移与 SQLite 轻量升级共用）。"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection

from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import chat_forget as cf_t
from dxkuma_agent.storage.tables import job_recovery as jr_t

_STARTED = "job_execution_started"
_JOURNAL = "job_pending_recovery"
_DEFAULT_BATCH_SIZE = 1000


@dataclass(frozen=True)
class _SideSpec:
    kind: str
    side: str
    fields: dict[str, str]
    json_columns: frozenset[str]
    at_column: str
    complete_fields: tuple[str, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self.fields.values())


_STARTED_SPEC = _SideSpec(
    kind=_STARTED,
    side="started",
    fields={
        "round_id": "started_round_id",
        "owner_token": "started_owner_token",
        "forget_version": "started_forget_version",
    },
    json_columns=frozenset(),
    at_column="started_at",
    complete_fields=("owner_token",),
)
_JOURNAL_SPEC = _SideSpec(
    kind=_JOURNAL,
    side="journal",
    fields={
        "round_id": "journal_round_id",
        "pending_outcome": "journal_pending_outcome",
        "payload": "journal_payload",
        "senders": "journal_senders",
        "profiles": "journal_profiles",
        "owner_token": "journal_owner_token",
        "forget_version": "journal_forget_version",
    },
    json_columns=frozenset(
        {
            "journal_payload",
            "journal_senders",
            "journal_profiles",
        }
    ),
    at_column="journal_at",
    complete_fields=("payload", "senders", "profiles", "owner_token"),
)
_SIDE_SPECS = {
    _STARTED: _STARTED_SPEC,
    _JOURNAL: _JOURNAL_SPEC,
}
_JSON_COLUMNS = frozenset(
    column for spec in _SIDE_SPECS.values() for column in spec.json_columns
)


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


def _field_view(spec: _SideSpec, values: dict[str, Any]) -> dict[str, Any]:
    return {
        source: values[source]
        for source in spec.fields
        if values.get(source) is not None
    }


def _is_complete(spec: _SideSpec, fields: dict[str, Any]) -> bool:
    return any(fields.get(source) is not None for source in spec.complete_fields)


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


def _current_forget_versions(conn: Connection, chat_ids: set[str]) -> dict[str, int]:
    """读取并锁住本批会话的遗忘版本；缺行统一按版本 0 解释。

    PostgreSQL 与运行时 lock_forget_version 使用同一行锁协议：缺行先补建
    版本 0，再对行加 FOR UPDATE 锁，整个迁移事务内版本不会被并发遗忘推进。
    """
    if not chat_ids or "chat_forget" not in sa.inspect(conn).get_table_names():
        return {}
    ordered = sorted(chat_ids)
    if conn.dialect.name == "postgresql":
        for chunk in _chunks(ordered):
            stmt = pg_insert(cf_t).values(
                [{"chat_id": chat_id, "version": 0} for chat_id in chunk]
            )
            conn.execute(stmt.on_conflict_do_nothing(index_elements=[cf_t.c.chat_id]))
    versions: dict[str, int] = {}
    for chunk in _chunks(ordered):
        stmt = sa.select(cf_t.c.chat_id, cf_t.c.version).where(
            cf_t.c.chat_id.in_(chunk)
        )
        if conn.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        for chat_id, version in conn.execute(stmt).all():
            versions[chat_id] = int(version or 0)
    return versions


def _parsed_forget_version(payload: dict[str, Any]) -> int:
    """把历史审计里的版本统一成合法的非负整数；缺失/坏值按 0 处理。"""
    version = payload.get("forget_version")
    if isinstance(version, bool):
        return 0
    if isinstance(version, int):
        return version if version >= 0 else 0
    if isinstance(version, str):
        try:
            parsed = int(version)
        except ValueError:
            return 0
        return parsed if parsed >= 0 else 0
    return 0


def _version_rank(fields: dict[str, Any], current_version: int) -> tuple[int, int]:
    if "forget_version" not in fields or fields.get("forget_version") is None:
        # 缺列/历史 NULL 由运行时解释为当前版本；排序时低于显式版本。
        return (0, current_version)
    return (1, _parsed_forget_version(fields))


def _record_order(
    spec: _SideSpec,
    ts: Any,
    fields: dict[str, Any],
    *,
    current_version: int,
) -> tuple[tuple[int, int], int, float, str]:
    complete = _is_complete(spec, fields)
    version = _version_rank(fields, current_version)
    return (version, 1 if complete else 0, _ts_key(ts), _canonical(fields))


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
    current_version: int,
) -> None:
    spec = _SIDE_SPECS[kind]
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
    fields = _field_view(spec, payload)
    if "forget_version" in fields:
        # 候选筛选、来源排序与落入整型列的字段使用同一份归一化结果。
        fields["forget_version"] = _parsed_forget_version(fields)
    record = {
        "at": ts,
        "fields": fields,
        "order": _record_order(spec, ts, fields, current_version=current_version),
    }
    current = entry[spec.side]
    if current is None or record["order"] > current["order"]:
        entry[spec.side] = record


def _existing_fields(spec: _SideSpec, row: dict[str, Any]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for source, column in spec.fields.items():
        value = row.get(column)
        if column in spec.json_columns:
            value = _decode_json(value)
        values[source] = value
    return _field_view(spec, values)


def _existing_side(
    spec: _SideSpec, row: dict[str, Any]
) -> tuple[dict[str, Any], Any, bool, bool]:
    fields = _existing_fields(spec, row)
    at = _as_datetime(row.get(spec.at_column))
    complete = _is_complete(spec, fields)
    present = at is not None or any(
        row.get(column) is not None for column in spec.columns
    )
    return fields, at, complete, present


def _runtime_version_valid(fields: dict[str, Any], current_version: int) -> bool:
    """已有恢复行的版本必须与运行时读取规则一致，否则属于不可用旧状态。"""
    raw = fields.get("forget_version")
    if raw is None:
        return True
    try:
        parsed = int(raw)
    except TypeError, ValueError:
        return False
    return parsed == current_version


def _apply_side(
    spec: _SideSpec,
    current: dict[str, Any],
    *,
    incoming_side: dict[str, Any],
    changes: dict[str, Any],
    current_version: int,
) -> None:
    existing_fields = _existing_fields(spec, current)
    at = _as_datetime(current.get(spec.at_column))
    _existing_complete = _is_complete(spec, existing_fields)
    _existing_present = at is not None or any(
        current.get(column) is not None for column in spec.columns
    )
    complete = _existing_complete
    present = _existing_present
    if "forget_version" in existing_fields and not _runtime_version_valid(
        existing_fields, current_version
    ):
        # 已有历史行带错误版本时，运行时已拒绝读取；任何当前版本候选都
        # 应整侧替换，不能让它靠更大的旧版本号压过有效证据。
        existing_order = (
            (-1, 0),
            1 if complete else 0,
            _ts_key(at),
            _canonical(existing_fields),
        )
    else:
        existing_order = _record_order(
            spec, at, existing_fields, current_version=current_version
        )
    incoming_fields = incoming_side["fields"]
    incoming_order = incoming_side["order"]
    if not present:
        for source, column in spec.fields.items():
            if source in incoming_fields:
                changes[column] = incoming_fields[source]
                current[column] = incoming_fields[source]
        if incoming_side["at"] is not None:
            changes[spec.at_column] = incoming_side["at"]
            current[spec.at_column] = incoming_side["at"]
        return
    if incoming_order > existing_order:
        incoming_complete = _is_complete(spec, incoming_fields)
        # 版本变化时必须整侧替换：新版本若显式缺失旧字段，也不能把旧版正文
        # 保留下来并随新版本一起被读取为当前证据。
        replace_side = incoming_complete or incoming_order[0] != existing_order[0]
        for source, column in spec.fields.items():
            if replace_side:
                value = incoming_fields.get(source)
            elif source in incoming_fields:
                value = incoming_fields[source]
            else:
                continue
            if current.get(column) != value:
                changes[column] = value
                current[column] = value
        if incoming_side["at"] is not None:
            if _as_datetime(current.get(spec.at_column)) != incoming_side["at"]:
                changes[spec.at_column] = incoming_side["at"]
                current[spec.at_column] = incoming_side["at"]
        return
    if not complete and _version_rank(
        existing_fields, current_version
    ) == _version_rank(incoming_fields, current_version):
        # 旧行只含部分字段时补齐缺失列，但不改动已有完整正文的轮次，
        # 也不把旧遗忘版本的字段拼进当前版本行。
        for source, column in spec.fields.items():
            if source in incoming_fields and current.get(column) is None:
                value = incoming_fields[source]
                if value is not None:
                    changes[column] = value
                    current[column] = value
        if at is None and incoming_side["at"] is not None:
            changes[spec.at_column] = incoming_side["at"]
            current[spec.at_column] = incoming_side["at"]


def _merge_existing(
    existing: dict[str, Any],
    incoming: dict[str, Any],
    job_id: str,
    *,
    current_version: int,
) -> dict[str, Any]:
    current = dict(existing)
    restored_columns = (
        *(
            column
            for spec in _SIDE_SPECS.values()
            for column in (*spec.columns, spec.at_column)
        ),
        "created_at",
        "updated_at",
        "chat_id",
    )
    for column in restored_columns:
        if column in current and current[column] is not None:
            if column.endswith("_at") or column in {"created_at", "updated_at"}:
                current[column] = _as_datetime(current[column])
            elif column in _JSON_COLUMNS:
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
            _STARTED_SPEC,
            current,
            incoming_side=incoming["started"],
            changes=changes,
            current_version=current_version,
        )
    if incoming.get("journal") is not None:
        _apply_side(
            _JOURNAL_SPEC,
            current,
            incoming_side=incoming["journal"],
            changes=changes,
            current_version=current_version,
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
    for spec in _SIDE_SPECS.values():
        side = incoming.get(spec.side)
        if side is None:
            continue
        if side["at"] is not None:
            values[spec.at_column] = side["at"]
        for source, column in spec.fields.items():
            if source in side["fields"]:
                values[column] = side["fields"][source]
    return values


def backfill_job_recovery(
    conn: Connection, *, batch_size: int = _DEFAULT_BATCH_SIZE
) -> int:
    inserted = 0
    last_id: Any = None
    has_chat_forget: bool | None = None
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
        if has_chat_forget is None:
            has_chat_forget = "chat_forget" in sa.inspect(conn).get_table_names()
        current_versions: dict[str, int] = {}
        if has_chat_forget:
            row_chats = {
                chat_id
                for _row_id, _kind, chat_id, _ts, _payload in rows
                if chat_id is not None
            }
            current_versions.update(_current_forget_versions(conn, row_chats))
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
            summary = _summary(kind, job_id, payload)
            if payload != summary:
                audit_updates.append(
                    {"target_audit_id": row_id, "target_audit_payload": summary}
                )
            current_version = current_versions.get(chat_id, 0)
            parsed_version = _parsed_forget_version(payload)
            if parsed_version != current_version:
                # 回填与运行时一致：缺少 chat_forget 行也按版本 0 比较；缺版本
                # 或坏版本的旧审计按 0 归一化后再参与筛选、排序与落库。
                continue
            _merge_incoming(
                entries,
                job_id,
                chat_id=chat_id,
                kind=kind,
                ts=ts,
                payload=payload,
                current_version=current_version,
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
            changes = _merge_existing(
                current,
                incoming,
                job_id,
                current_version=current_versions.get(incoming["chat_id"], 0),
            )
            if changes:
                conn.execute(
                    jr_t.update().where(jr_t.c.job_id == job_id).values(**changes)
                )
        if audit_updates:
            conn.execute(update_audit, audit_updates)
    return inserted


_RESTORE_COLUMNS = {
    spec.kind: (*spec.columns, spec.at_column) for spec in _SIDE_SPECS.values()
}


def _restore_body(spec: _SideSpec, job_id: str, row: Any) -> dict[str, Any]:
    body: dict[str, Any] = {"job_id": job_id}
    for source, column in spec.fields.items():
        value = row.get(column)
        if column in spec.json_columns:
            value = _decode_json(value)
        body[source] = value
    return body


def _canonical_restore(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)


def _existing_restore_keys(conn: Connection, kind: str, job_ids: list[str]) -> set[str]:
    keys: set[str] = set()
    for chunk in _chunks(job_ids):
        stmt = sa.select(audit_t.c.kind, audit_t.c.payload).where(
            audit_t.c.kind == kind,
            audit_t.c.payload["job_id"].as_string().in_(chunk),
        )
        for _row_kind, raw_payload in conn.execute(stmt).all():
            payload = _decode_json(raw_payload)
            if isinstance(payload, dict):
                keys.add(_canonical_restore(payload))
    return keys


def restore_job_recovery_to_audit(
    conn: Connection, *, batch_size: int = _DEFAULT_BATCH_SIZE
) -> int:
    """降级前把 job_recovery 分批还原为旧版完整审计转录（幂等）。"""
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
        job_ids = [str(row["job_id"]) for row in rows]
        seen: dict[str, set[str]] = {
            spec.kind: _existing_restore_keys(conn, spec.kind, job_ids)
            for spec in _SIDE_SPECS.values()
        }
        audit_rows: list[dict[str, Any]] = []
        for row in rows:
            job_id = row["job_id"]
            chat_id = row["chat_id"]
            for spec in _SIDE_SPECS.values():
                if not any(
                    row.get(column) is not None
                    for column in _RESTORE_COLUMNS[spec.kind]
                ):
                    continue
                body = _restore_body(spec, job_id, row)
                if _canonical_restore(body) in seen[spec.kind]:
                    continue
                audit_rows.append(
                    {
                        "kind": spec.kind,
                        "chat_id": chat_id,
                        "ts": _as_datetime(row.get(spec.at_column)) or fallback_ts,
                        "payload": body,
                    }
                )
        for start in range(0, len(audit_rows), 500):
            batch = audit_rows[start : start + 500]
            conn.execute(audit_t.insert(), batch)
            inserted += len(batch)
    return inserted
