"""Frozen 0049 pending-cost repair snapshot.

0047/0048/0049 all ran the same historical helper in the parent revision.
Keep one self-contained snapshot in ``frozen_pending_cost_0047`` and expose
the 0049-facing functions under this module so the migration has a stable,
runtime-independent entry point.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from migrations.frozen_pending_cost_0047 import (
    drop_repair_tables as _drop_repair_tables,
)
from migrations.frozen_pending_cost_0047 import (
    ensure_repair_tables as _ensure_repair_tables,
)
from migrations.frozen_pending_cost_0047 import (
    mark_provenance as _mark_provenance,
)
from migrations.frozen_pending_cost_0047 import (
    record_legacy_gaps as _record_legacy_gaps,
)
from migrations.frozen_pending_cost_0047 import (
    repair_pending_cost as _repair_pending_cost,
)


def ensure_repair_tables(bind: Any) -> None:
    _ensure_repair_tables(bind)


def drop_repair_tables(bind: Any) -> None:
    _drop_repair_tables(bind)


def mark_provenance(
    bind: Any,
    *,
    prior_legacy: bool,
    prior_conflict: bool,
    now: datetime | None = None,
) -> None:
    _mark_provenance(
        bind,
        prior_legacy=prior_legacy,
        prior_conflict=prior_conflict,
        now=now,
    )


def repair_pending_cost(bind: Any, now: datetime) -> None:
    _repair_pending_cost(bind, now)


def record_legacy_gaps(bind: Any, now: datetime) -> list[tuple[str, str]]:
    return _record_legacy_gaps(bind, now)
