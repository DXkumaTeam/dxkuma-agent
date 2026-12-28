"""第 29 轮复审回归：outbox 快照失败仍以独占文件实例清理。"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import cost as cost_t


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


def _write_old(
    outbox: Path, task_id: str, chat: str, tokens: int, at: datetime
) -> None:
    payload = {
        "task_id": task_id,
        "chat_id": chat,
        "charge_key": "base",
        "fallback_at": at.isoformat(),
        "events": [
            {
                "event_key": "a" if tokens == 9 else "b",
                "tokens": tokens,
                "cache_read": 0,
                "cache_creation": 0,
                "incurred_at": at.isoformat(),
                "conflicted": False,
            }
        ],
    }
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    outbox.mkdir(parents=True, exist_ok=True)
    (outbox / f"{task_id}.json").write_bytes(raw)


async def _token_sum(db: Database, task_id: str) -> int:
    async with db.session() as session:
        rows = (
            (
                await session.execute(
                    select(cost_t.c.tokens)
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            )
            .scalars()
            .all()
        )
    return sum(int(row or 0) for row in rows)


async def test_outbox_fsync_failure_still_preserves_reused_new_carrier(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "outbox-r29.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    outbox = tmp_path / "outbox"
    try:
        store = SqlDelegate(db)
        task_id = await store.create("chat-outbox-fsync", "base")
        await store.finish(task_id, state="done", result="ok")
        now = datetime.now(UTC)
        base = outbox / f"{task_id}.json"
        _write_old(outbox, task_id, "chat-outbox-fsync", 9, now)
        real_replace = os.replace
        failures = 0

        def fail_two(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal failures
            source, target = Path(src), Path(dst)
            if (
                source == base
                and (
                    ".claimed." in target.name
                    or target.name.startswith(f"{task_id}.base.")
                )
                and failures < 2
            ):
                failures += 1
                raise PermissionError("injected; old path remains readable")
            return real_replace(src, dst, *args, **kwargs)

        def broken_fsync(fd: int) -> None:
            raise OSError("injected fsync failure")

        monkeypatch.setattr(os, "replace", fail_two)
        monkeypatch.setattr(os, "fsync", broken_fsync)
        first = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        captured: list[tuple[Path, str | None]] = []

        def capture(paths: Any) -> None:
            items = (
                paths.items()
                if isinstance(paths, dict)
                else ((item, None) for item in paths)
            )
            captured.extend(items)

        first._clear_outbox_paths = capture  # type: ignore[method-assign]
        await first.flush_pending_callbacks("chat-outbox-fsync")
        assert failures == 2
        assert await _token_sum(db, task_id) == 9
        assert captured
        assert base.exists()

        monkeypatch.undo()
        delegator_mod._UNPERSISTED_PENDING.clear()
        second = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        await second.flush_pending_callbacks("chat-outbox-fsync")
        assert not base.exists()
        _write_old(
            outbox,
            task_id,
            "chat-outbox-fsync",
            4,
            now + timedelta(seconds=1),
        )
        assert base.exists()
        # A 用消费时的旧路径/旧摘要清理；独占认领拿到的是新 4，必须保留。
        Delegator._clear_outbox_paths(dict(captured))
        assert not base.exists()
        preserved = list(outbox.glob("*.json"))
        assert preserved
        delegator_mod._UNPERSISTED_PENDING.clear()
        await second.flush_pending_callbacks("chat-outbox-fsync")
        assert await _token_sum(db, task_id) == 13
        assert not list(outbox.glob("*.json"))
    finally:
        await db.dispose()
