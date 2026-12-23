"""审计：结构化事件，30 天保留，不进上下文。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Protocol


class AuditSink(Protocol):
    async def write(self, kind: str, **fields: Any) -> None: ...


@dataclass(slots=True)
class MemoryAudit:
    rows: list[dict[str, Any]] = field(default_factory=list)

    async def write(self, kind: str, **fields: Any) -> None:
        self.rows.append({"kind": kind, "ts": time.time(), **fields})

    async def scrub_transcript(self, round_id: str, chat_id: str) -> None:
        for row in self.rows:
            if row.get("kind") != "round_ack":
                continue
            if str(row.get("round_id", "")) != round_id:
                continue
            if str(row.get("chat_id", "")) != chat_id:
                continue
            if "transcript" not in row and "events" not in row:
                continue
            row.pop("transcript", None)
            row.pop("events", None)
            row["transcript_purged"] = True
