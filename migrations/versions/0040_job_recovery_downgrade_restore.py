"""job_recovery 降级前恢复旧版审计转录

Revision ID: 0040
Revises: 0039
Create Date: 2026-12-21
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op

from dxkuma_agent.storage.tables import audit as audit_t
from dxkuma_agent.storage.tables import job_recovery as jr_t

revision: str = "0040"
down_revision: str | None = "0039"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_STARTED_COLUMNS = (
    "started_round_id",
    "started_owner_token",
    "started_forget_version",
    "started_at",
)
_JOURNAL_COLUMNS = (
    "journal_round_id",
    "journal_pending_outcome",
    "journal_payload",
    "journal_senders",
    "journal_profiles",
    "journal_owner_token",
    "journal_forget_version",
    "journal_at",
)


def _table_exists() -> bool:
    return "job_recovery" in sa.inspect(op.get_bind()).get_table_names()


def _as_datetime(value: Any) -> Any:
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    return value


def _decode(value: Any) -> Any:
    if isinstance(value, bytes):
        value = value.decode()
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def upgrade() -> None:
    if not _table_exists():
        return
    from dxkuma_agent.storage.recovery_backfill import backfill_job_recovery

    backfill_job_recovery(op.get_bind())


def downgrade() -> None:
    if not _table_exists():
        return
    bind = op.get_bind()
    rows = bind.execute(sa.select(jr_t)).mappings().all()
    audit_rows: list[dict[str, Any]] = []
    fallback_ts = datetime.now(UTC)
    for row in rows:
        job_id = row["job_id"]
        chat_id = row["chat_id"]
        if any(row.get(column) is not None for column in _STARTED_COLUMNS):
            body = {
                "job_id": job_id,
                "round_id": row.get("started_round_id"),
                "owner_token": row.get("started_owner_token"),
                "forget_version": row.get("started_forget_version"),
            }
            audit_rows.append(
                {
                    "kind": "job_execution_started",
                    "chat_id": chat_id,
                    "ts": _as_datetime(row.get("started_at")) or fallback_ts,
                    "payload": body,
                }
            )
        if any(row.get(column) is not None for column in _JOURNAL_COLUMNS):
            body = {
                "job_id": job_id,
                "round_id": row.get("journal_round_id"),
                "pending_outcome": row.get("journal_pending_outcome"),
                "payload": _decode(row.get("journal_payload")),
                "senders": _decode(row.get("journal_senders")),
                "profiles": _decode(row.get("journal_profiles")),
                "owner_token": row.get("journal_owner_token"),
                "forget_version": row.get("journal_forget_version"),
            }
            audit_rows.append(
                {
                    "kind": "job_pending_recovery",
                    "chat_id": chat_id,
                    "ts": _as_datetime(row.get("journal_at")) or fallback_ts,
                    "payload": body,
                }
            )
    if audit_rows:
        bind.execute(audit_t.insert(), audit_rows)
