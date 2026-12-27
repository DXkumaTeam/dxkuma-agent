"""第 24 轮复审回归：恢复、租约副作用、outbox 与 embedding。"""

from __future__ import annotations

import asyncio
import time
from contextlib import suppress
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text, update

from dxkuma_agent.memory import embedding as embedding_mod
from dxkuma_agent.memory.embedding import (
    embed_metered,
    report_tokens,
)
from dxkuma_agent.reflection.skills import SkillWriter
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import consume_ingest_jobs
from dxkuma_agent.runner.state import Round
from dxkuma_agent.runner.state import TriggerKind as RoundTrigger
from dxkuma_agent.runner.transaction import JobInvalidated
from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.retention_cleanup import (
    delete_side_effects,
    round_side_effect_ids,
)
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.skills import SqlSkills
from dxkuma_agent.storage.tables import archive as archive_t
from dxkuma_agent.storage.tables import archive_failure as fail_t
from dxkuma_agent.storage.tables import callback as callback_t
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import pending_cost_meta as meta_t
from dxkuma_agent.storage.tables import round as round_t


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


async def _task_token_sum(db: Database, task_id: str) -> int:
    async with db.session() as s:
        values = (
            (
                await s.execute(
                    select(cost_t.c.tokens)
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            )
            .scalars()
            .all()
        )
    return sum(int(value or 0) for value in values)


async def test_archive_partial_recovery_keeps_duplicate_ordinal(tmp_path) -> None:
    path = tmp_path / "ordinal.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    try:
        audit = SqlAudit(db)
        chat = "test:private:5578"
        round_ = Round(chat_id=chat, trigger=RoundTrigger.MESSAGE)
        await SqlRoundStore(db).create(round_)
        async with db.session() as s:
            await s.execute(
                update(round_t).where(round_t.c.id == round_.id).values(state="failed")
            )
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id=chat,
            forget_version=0,
            transcript=[
                {
                    "sender_id": "5578",
                    "text": "hi",
                    "message_id": str(index),
                    "at": datetime.now(UTC).timestamp(),
                }
                for index in (1, 2)
            ],
        )
        now = datetime.now(UTC)
        await write_archive(
            db,
            [
                ArchiveEntry(
                    chat_id=chat,
                    role="user",
                    sender_id="5578",
                    content="hi",
                    occurred_at=now,
                    round_id=round_.id,
                    kind="turn",
                    seq=0,
                )
            ],
        )
        await SqlIngestJobs(db).enqueue(round_.id, chat, "archive_incomplete")
        assert await consume_ingest_jobs(db, audit) == 1
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(archive_t.c.content, archive_t.c.seq)
                        .where(archive_t.c.round_id == round_.id)
                        .order_by(archive_t.c.seq)
                    )
                )
                .mappings()
                .all()
            )
        assert [(row["content"], row["seq"]) for row in rows] == [
            ("hi", 0),
            ("hi", 1),
        ]
    finally:
        await db.dispose()


async def test_old_provenance_new_pending_charge_verified_after_restart(
    tmp_path,
) -> None:
    path = tmp_path / "newold.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    try:
        store = SqlDelegate(db)
        task_id = await store.create("c", "test")
        await store.finish(task_id, state="done", result="ok")
        await store.add_pending_cost(
            task_id,
            tokens=6,
            chat_id="c",
            cost_key="late",
            event_key="b",
            incurred_at=datetime.now(UTC),
        )
        async with db.session() as s:
            await s.execute(
                update(meta_t)
                .where(meta_t.c.key == "legacy_provenance")
                .values(value="old_0047")
            )
    finally:
        await db.dispose()

    db = Database(dsn)
    await db.create_all()
    try:
        store = SqlDelegate(db)
        cost = SqlCost(db)
        delegator = Delegator(
            store,
            SqlCallbacks(db),
            _unused_run,
            cost=cost,
            outbox_dir=str(tmp_path / "outbox"),
        )
        await delegator.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 6
        assert await cost.legacy_disputes(chat_id="c") == []
        assert await store.pending_cost_entries(task_id=task_id) == []
    finally:
        await db.dispose()


async def test_gap_scan_marker_avoids_rescanning_new_sqlite_charges(tmp_path) -> None:
    path = tmp_path / "marker.db"
    dsn = f"sqlite+aiosqlite:///{path}"
    db = Database(dsn)
    await db.create_all()
    await db.dispose()
    db = Database(dsn)
    await db.create_all()
    try:
        async with db.session() as s:
            value = (
                await s.execute(
                    select(meta_t.c.value).where(meta_t.c.key == "legacy_gap_scan_done")
                )
            ).scalar_one_or_none()
        assert value == "1"
    finally:
        await db.dispose()


async def test_outbox_base_replacement_keeps_new_increment(tmp_path) -> None:
    path = tmp_path / "outbox-base.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        task_id = await store.create("c", "base")
        await store.finish(task_id, state="done", result="ok")
        outbox = tmp_path / "outbox"
        delegator = Delegator(
            store,
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        at = datetime.now(UTC)
        assert (
            delegator._write_outbox(
                "c",
                task_id,
                [{"event_key": "event1", "tokens": 9, "incurred_at": at}],
                at,
                charge_key="base",
            )
            is not None
        )
        assert (
            delegator._write_outbox(
                "c",
                task_id,
                [
                    {
                        "event_key": "event2",
                        "tokens": 4,
                        "incurred_at": at + timedelta(seconds=1),
                    }
                ],
                at + timedelta(seconds=1),
                charge_key="base",
            )
            is not None
        )
        assert len(list(outbox.glob(f"{task_id}*.json"))) == 2
        await delegator.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 13
        assert not list(outbox.glob(f"{task_id}*.json"))
    finally:
        await db.dispose()


async def test_outbox_failed_persistence_does_not_grow_same_event_files(
    tmp_path,
) -> None:
    path = tmp_path / "outbox-fail.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        task_id = await store.create("c", "late")
        await store.finish(task_id, state="done", result="ok")
        outbox = tmp_path / "outbox"
        delegator = Delegator(
            store,
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        at = datetime.now(UTC)
        assert (
            delegator._write_outbox(
                "c",
                task_id,
                [{"event_key": "late7", "tokens": 7, "incurred_at": at}],
                at,
                charge_key="late",
            )
            is not None
        )
        async with db.session() as s:
            await s.execute(
                text(
                    "CREATE TRIGGER reject_pending BEFORE INSERT ON pending_cost "
                    "BEGIN SELECT RAISE(ABORT, 'pending rejected'); END"
                )
            )
        try:
            for _ in range(3):
                await delegator.flush_pending_callbacks("c")
                assert len(list(outbox.glob(f"{task_id}.late.*.json"))) == 1
        finally:
            async with db.session() as s:
                await s.execute(text("DROP TRIGGER reject_pending"))
        await delegator.flush_pending_callbacks("c")
        assert await _task_token_sum(db, task_id) == 7
        assert not list(outbox.glob(f"{task_id}.late.*.json"))
    finally:
        await db.dispose()


class _MeteredEmbedder:
    def __init__(self, tokens: int = 5) -> None:
        self.tokens = tokens
        self.calls = 0

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        report_tokens(self.tokens)
        return [[1.0, 0.0] for _ in texts]


class _SkillVectors:
    async def ensure_collections(self) -> None:
        return None

    async def search(self, collection, vector, *, limit=10) -> list:
        return []

    async def upsert(self, collection, id, vector, payload) -> None:
        return None

    async def delete(self, collection, id) -> None:
        return None


async def test_skill_writer_respects_embedding_cap_before_provider_call() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        cost = SqlCost(db)
        await cost.add("embedding", amount=1.0, chat_id="c")
        embedder = _MeteredEmbedder(5)
        writer = SkillWriter(
            SqlSkills(db),
            _SkillVectors(),
            embedder,
            cost=cost,
            embedding_cap=1,
        )
        await writer.write("技能", "内容", chat_id="c")
        assert embedder.calls == 0
        assert await cost.used("embedding", days=30) == 1.0
    finally:
        await db.dispose()


async def test_embedding_charge_wait_is_bounded_while_cost_write_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingCost:
        async def add(self, pool: str, **kwargs) -> None:
            entered.set()
            await release.wait()

    monkeypatch.setattr(embedding_mod, "EMBEDDING_CHARGE_WAIT_SECONDS", 0.1)
    try:
        task = asyncio.create_task(
            embed_metered(
                _MeteredEmbedder(3),
                ["文本"],
                cost=BlockingCost(),
                chat_id="c",
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=1)
        started = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)
        assert time.monotonic() - started < 0.8
    finally:
        release.set()
        await asyncio.sleep(0)


async def test_ephemeral_cleanup_scrubs_delegate_and_drops_callback() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        store = SqlDelegate(db)
        callbacks = SqlCallbacks(db)
        round_id = "ephemeral-round"
        task_id = await store.create("c", "EPHEMERAL_SECRET", origin_round_id=round_id)
        await callbacks.add(
            "c",
            content="SECRET_CALLBACK",
            origin_round_id=round_id,
        )
        ids = await round_side_effect_ids(db, round_id, "c")
        assert ("delegate", task_id) in ids
        assert len([kind for kind, _ in ids if kind == "callback"]) == 1
        await delete_side_effects(db, "c", ids)
        async with db.session() as s:
            delegate_row = (
                (await s.execute(select(delegate_t).where(delegate_t.c.id == task_id)))
                .mappings()
                .one()
            )
            callbacks_left = (
                await s.execute(
                    select(callback_t.c.id).where(
                        callback_t.c.origin_round_id == round_id
                    )
                )
            ).all()
        assert delegate_row["prompt"] == ""
        assert delegate_row["result"] is None
        assert delegate_row["cancel_requested"] is True
        assert callbacks_left == []
    finally:
        await db.dispose()


async def test_delegator_stop_keeps_activity_protection_until_inner_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()

    async def run(prompt: str, chat_id: str) -> str:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        return "late"

    monkeypatch.setattr(delegator_mod, "DELEGATE_INNER_STOP_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(delegator_mod, "DELEGATE_CANCEL_WAIT_SECONDS", 0.05)
    store = SqlDelegate(db)
    delegator = Delegator(store, SqlCallbacks(db), run)
    try:
        task_id = await delegator.start("c", "任务")
        assert task_id is not None
        await asyncio.wait_for(started.wait(), timeout=1)
        work = delegator._tasks["c"]
        work.cancel()
        await asyncio.wait_for(work, timeout=1)
        assert delegator.busy("c") is True
        assert await delegator.start("c", "第二个") is None
        assert task_id in delegator_mod.delegate_store._active_delegates
        release.set()
        for _ in range(200):
            if not delegator.busy("c"):
                break
            await asyncio.sleep(0.01)
        assert delegator.busy("c") is False
        assert task_id not in delegator_mod.delegate_store._active_delegates
        row = await store.by_id(task_id)
        assert row is not None and row["state"] == "cancelled"
    finally:
        release.set()
        with suppress(Exception):
            await db.dispose()


async def test_write_archive_guard_invalidates_without_failure_count() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:

        async def guard(_session) -> None:
            raise JobInvalidated("lost")

        now = datetime.now(UTC)
        with pytest.raises(JobInvalidated):
            await write_archive(
                db,
                [
                    ArchiveEntry(
                        chat_id="c",
                        role="user",
                        content="old",
                        occurred_at=now,
                        round_id="r1",
                    )
                ],
                guard=guard,
            )
        async with db.session() as s:
            rows = (await s.execute(select(archive_t))).all()
            failures = (await s.execute(select(fail_t))).all()
        assert rows == []
        assert failures == []
    finally:
        await db.dispose()


async def test_drive_guard_blocks_override_after_ownership_loss() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:

        async def guard(_session) -> None:
            raise JobInvalidated("lost")

        drive = SqlDrive(db)
        now = datetime.now(UTC)
        with pytest.raises(JobInvalidated):
            await drive.arm_override("c", now=now, seconds=5, guard=guard)
        assert await drive.due(now + timedelta(seconds=10)) == []
    finally:
        await db.dispose()
