"""从旧审计转录回填 job_recovery（迁移与 SQLite 轻量升级共用）。"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from dxkuma_agent.storage.tables import job_recovery as jr_t

_STARTED = "job_execution_started"
_JOURNAL = "job_pending_recovery"


def _as_datetime(value: Any) -> Any:
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    return value


def backfill_job_recovery(conn: Connection) -> int:
    rows = conn.execute(
        sa.text(
            "SELECT id, kind, chat_id, ts, payload FROM audit "
            "WHERE kind IN ('job_execution_started', 'job_pending_recovery') "
            "ORDER BY id"
        )
    ).all()
    if not rows:
        return 0
    merged: dict[str, dict[str, Any]] = {}
    for row in rows:
        payload = row.payload
        if isinstance(payload, str):
            payload = json.loads(payload)
        elif isinstance(payload, bytes):
            payload = json.loads(payload.decode())
        if not isinstance(payload, dict):
            continue
        job_id = payload.get("job_id")
        if not isinstance(job_id, str) or not job_id:
            continue
        ts = _as_datetime(row.ts)
        entry = merged.setdefault(
            job_id,
            {
                "chat_id": row.chat_id,
                "created_at": ts,
                "updated_at": ts,
            },
        )
        entry["chat_id"] = row.chat_id
        if ts is not None:
            if entry.get("created_at") is None or ts < entry["created_at"]:
                entry["created_at"] = ts
            if entry.get("updated_at") is None or ts > entry["updated_at"]:
                entry["updated_at"] = ts
        if row.kind == _STARTED:
            entry.update(
                started_round_id=payload.get("round_id"),
                started_owner_token=payload.get("owner_token"),
                started_forget_version=payload.get("forget_version"),
                started_at=ts,
            )
        else:
            entry.update(
                journal_round_id=payload.get("round_id"),
                journal_pending_outcome=payload.get("pending_outcome"),
                journal_payload=payload.get("payload"),
                journal_senders=payload.get("senders"),
                journal_profiles=payload.get("profiles"),
                journal_owner_token=payload.get("owner_token"),
                journal_forget_version=payload.get("forget_version"),
                journal_at=ts,
            )
    existing = {
        r[0] for r in conn.execute(sa.text("SELECT job_id FROM job_recovery")).all()
    }
    count = 0
    for job_id, entry in merged.items():
        if job_id in existing:
            continue
        conn.execute(jr_t.insert().values(job_id=job_id, **entry))
        count += 1
    return count
