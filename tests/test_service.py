import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy import select

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.memory.commit import CommitPayload, EventEntry, SentEntry
from dxkuma_agent.memory.embedding import report_tokens
from dxkuma_agent.memory.sent_log import InMemorySentLog
from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.round_config import RoundConfig
from dxkuma_agent.runner.service import RoundService
from dxkuma_agent.runner.state import Round
from dxkuma_agent.runner.transaction import RoundTransaction
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import event as event_t


def event() -> InboundEvent:
    return InboundEvent(
        message_id="m1",
        chat=ChatKey("test", Scope.PRIVATE, "c1"),
        sender_id="u1",
        sender_name="u",
        text="hi",
    )


class Committer:
    async def execute(
        self,
        round: Round,
        events: list[InboundEvent],
        tx: RoundTransaction,
        note: str | None = None,
        preamble: str = "",
        energy: float = 0.0,
        unlock: float = 1.0,
    ) -> None:
        key = await tx.send("hey")
        await tx.sent(key, "out1")
        await tx.commit(
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="hey",
                        occurred_at=datetime.now(),
                    )
                ],
                sent=[
                    SentEntry(
                        message_id="out1",
                        content="hey",
                        chat_id=round.chat_id,
                        sent_at=datetime.now(),
                    )
                ],
            )
        )


class Slow:
    async def execute(
        self,
        round: Round,
        events: list[InboundEvent],
        tx: RoundTransaction,
        note: str | None = None,
        preamble: str = "",
        energy: float = 0.0,
        unlock: float = 1.0,
    ) -> None:
        import asyncio

        await asyncio.sleep(5)


class FakeEmbedder:
    def __init__(self, dim: int = 4, *, fail: bool = False) -> None:
        self.dim = dim
        self.fail = fail
        self.calls: list[list[str]] = []

    async def embed(self, texts: list[str]) -> list[list[float]]:
        if self.fail:
            raise RuntimeError("down")
        self.calls.append(texts)
        for t in texts:
            report_tokens(len(t))
        return [[float(len(t))] * self.dim for t in texts]


class FakeVectors:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, list[float], dict]] = []

    async def ensure_collections(self) -> None: ...

    async def upsert(
        self, collection: str, id: str, vector: list[float], payload: dict
    ) -> None:
        self.rows.append((collection, id, vector, payload))

    async def search(self, *a, **kw) -> list:
        return []

    async def delete(self, collection: str, id: str) -> None: ...


def service(
    executor,
    *,
    wall: float = 5,
    embedder=None,
    vectors=None,
    db=None,
    memory=None,
    presence=None,
    affect=None,
    read_delay_base: float = 0.0,
    schedule=None,
    decisions=None,
    rng=None,
    drive=None,
    offsets=None,
    slow=None,
    slow_window: float = 120.0,
    slow_max_per_window: int = 3,
    status=None,
    cost=None,
    transport_for=None,
    cap_reply: int = 0,
    cap_proactive: int = 0,
    cap_embedding: int = 0,
    concurrency: int = 2,
    sent_log=None,
    max_sends: int = 4,
    audit=None,
) -> tuple[RoundService, Any]:
    audit = audit if audit is not None else MemoryAudit()
    return (
        RoundService(
            executor,
            sent_log if sent_log is not None else InMemorySentLog(),
            audit,
            max_sends=max_sends,
            wall_seconds=wall,
            concurrency=concurrency,
            queue_limit=10,
            debounce_seconds=0,
            embedder=embedder,
            vectors=vectors,
            db=db,
            memory=memory,
            presence=presence,
            affect=affect,
            schedule=schedule,
            decisions=decisions,
            rng=rng,
            drive=drive,
            offsets=offsets,
            slow=slow,
            status=status,
            cost=cost,
            transport_for=transport_for,
            config=RoundConfig(
                embed_batch_limit=2,
                read_delay_base=read_delay_base,
                read_delay_ceiling_private=6,
                read_delay_ceiling_group=20,
                read_delay_ceiling_cold=5,
                slow_window=slow_window,
                slow_max_per_window=slow_max_per_window,
                cap_reply=cap_reply,
                cap_proactive=cap_proactive,
                cap_embedding=cap_embedding,
            ),
        ),
        audit,
    )


async def test_committed_round_archives() -> None:
    svc, audit = service(Committer())
    await svc.submit(event())
    await svc._dispatcher.join()
    kinds = [r["kind"] for r in audit.rows]
    assert kinds[:2] == ["round_ack", "commit"]
    assert kinds[-1] == "round_archived"


async def test_inflight_ordinary_round_after_forget_skips_old_event_write() -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()

    class InFlight:
        async def execute(
            self,
            round: Round,
            events: list[InboundEvent],
            tx: RoundTransaction,
            note: str | None = None,
            preamble: str = "",
            energy: float = 0.0,
            unlock: float = 1.0,
        ) -> None:
            started.set()
            await release.wait()
            await Committer().execute(round, events, tx, note, preamble, energy, unlock)

    svc, _ = service(InFlight(), db=db)
    try:
        await svc.submit(event())
        await asyncio.wait_for(started.wait(), timeout=5)
        await forget_chat(db, FakeVectors(), str(event().chat))
        release.set()
        await svc._dispatcher.join()
        async with db.session() as s:
            events = (await s.execute(select(event_t))).all()
            archived = (await s.execute(select(archive_t))).all()
    finally:
        release.set()
        await svc.close()
        await db.dispose()
    assert events == []
    assert archived == []


async def test_inflight_ordinary_forget_without_commit_does_not_archive() -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()

    class Raises:
        async def execute(
            self,
            round: Round,
            events: list[InboundEvent],
            tx: RoundTransaction,
            note: str | None = None,
            preamble: str = "",
            energy: float = 0.0,
            unlock: float = 1.0,
        ) -> None:
            started.set()
            await release.wait()
            raise RuntimeError("sdk died")

    svc, _ = service(Raises(), db=db)
    try:
        await svc.submit(event())
        await asyncio.wait_for(started.wait(), timeout=5)
        await forget_chat(db, FakeVectors(), str(event().chat))
        release.set()
        await svc._dispatcher.join()
        async with db.session() as s:
            archived = (await s.execute(select(archive_t))).all()
    finally:
        release.set()
        await svc.close()
        await db.dispose()
    assert archived == []


async def test_inflight_ordinary_forget_then_real_sent_log_keeps_no_sent_row() -> None:
    from datetime import UTC

    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    started = asyncio.Event()
    release = asyncio.Event()

    class SendAfterForget:
        async def execute(
            self,
            round: Round,
            events: list[InboundEvent],
            tx: RoundTransaction,
            note: str | None = None,
            preamble: str = "",
            energy: float = 0.0,
            unlock: float = 1.0,
        ) -> None:
            started.set()
            await release.wait()
            key = await tx.send("hey")
            await tx.sent(key, "out1")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hey",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="out1",
                            content="hey",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )

    svc, _ = service(SendAfterForget(), db=db, sent_log=SqlSentLog(db))
    try:
        await svc.submit(event())
        await asyncio.wait_for(started.wait(), timeout=5)
        await forget_chat(db, FakeVectors(), str(event().chat))
        release.set()
        await svc._dispatcher.join()
        async with db.session() as s:
            sent_rows = (await s.execute(select(sent_t.c.content))).scalars().all()
    finally:
        release.set()
        await svc.close()
        await db.dispose()
    assert sent_rows == []


async def test_forget_between_core_commit_and_archive_skips_archive(
    monkeypatch,
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    original_write = service_mod.write_archive

    async def forget_then_write(db_arg, entries, **kwargs):
        await forget_chat(db_arg, FakeVectors(), str(event().chat))
        return await original_write(db_arg, entries, **kwargs)

    monkeypatch.setattr(service_mod, "write_archive", forget_then_write)
    svc, _ = service(Committer(), db=db)
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            archived = (await s.execute(select(archive_t))).all()
    finally:
        await svc.close()
        await db.dispose()
    assert archived == []


async def test_callback_round_does_not_archive_synthetic_turn() -> None:
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, _ = service(Committer(), embedder=FakeEmbedder(), vectors=FakeVectors(), db=db)
    try:
        assert await svc.callback_tick(event().chat, "结果")
        async with db.session() as s:
            rows = (await s.execute(select(archive_t.c.role))).all()
    finally:
        await db.dispose()
    assert [r[0] for r in rows] == ["assistant"]


async def test_cost_cap_does_not_stop_reply() -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    await cost.add("reply")
    try:
        svc, audit = service(Committer(), cost=cost, cap_reply=1)
        await svc.submit(event())
        await svc._dispatcher.join()
        kinds = [r["kind"] for r in audit.rows]
        assert "cost_rejected" not in kinds
        assert kinds[-1] == "round_archived"
        assert await cost.used("reply") == 2
    finally:
        await db.dispose()


async def test_cost_cap_stops_proactive() -> None:
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.storage.cost import SqlCost

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    await cost.add("proactive")
    try:
        svc, audit = service(Committer(), cost=cost, cap_proactive=1)
        ok = await svc._cost_allow("proactive", event().chat, TriggerPath.REACTIVE)
        assert not ok
        assert [r["kind"] for r in audit.rows] == ["cost_rejected"]
        assert audit.rows[0]["pool"] == "proactive"
    finally:
        await db.dispose()


async def test_unreplied_slow_interrupt_not_persisted() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import archive as archive_t

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    emb, vec = FakeEmbedder(), FakeVectors()
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(Silent(), db=db, presence=pres, embedder=emb, vectors=vec)
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert (await s.execute(select(event_t))).all() == []
            assert (await s.execute(select(archive_t))).all() == []
        assert vec.rows == []
        assert emb.calls == []
    finally:
        await db.dispose()


async def test_replied_slow_interrupt_persisted() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(Committer(), db=db, presence=pres)
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert len((await s.execute(select(event_t))).all()) == 1
    finally:
        await db.dispose()


async def test_embedding_cap_archives_without_vectors() -> None:
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    await cost.add("embedding", tokens=999)
    emb, vec = FakeEmbedder(), FakeVectors()
    svc, audit = service(
        Committer(),
        embedder=emb,
        vectors=vec,
        db=db,
        cost=cost,
        cap_embedding=1,
    )
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            rows = (await s.execute(select(archive_t.c.embedded))).all()
    finally:
        await db.dispose()
    assert rows and all(not r[0] for r in rows)
    assert vec.rows == [] and emb.calls == []
    assert any(r["kind"] == "cost_rejected" for r in audit.rows)


async def test_round_tokens_charged() -> None:
    from dxkuma_agent.storage.cost import SqlCost

    class TokenCommitter(Committer):
        async def execute(self, round, *args, **kwargs) -> None:
            round.tokens = 321
            round.input_tokens = 100
            round.cache_read = 200
            round.cache_creation = 21
            await super().execute(round, *args, **kwargs)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    try:
        svc, audit = service(TokenCommitter(), cost=cost)
        await svc.submit(event())
        await svc._dispatcher.join()
        assert await cost.used_tokens("reply") == 321
        assert await cost.used("reply") == 1
        assert await cost.cache_summary() == (100, 200, 21)
        event_row = next(r for r in audit.rows if r["kind"] == "cache_usage")
        assert event_row["hit_ratio"] == pytest.approx(200 / 321, abs=1e-4)
    finally:
        await db.dispose()


async def test_wall_clock_degrades() -> None:
    svc, audit = service(Slow(), wall=0.01)
    await svc.submit(event())
    await svc._dispatcher.join()
    kinds = [r["kind"] for r in audit.rows]
    assert "ingest_degraded" in kinds
    assert kinds[-1] == "round_failed"


async def test_commit_embeds_then_archives() -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    emb, vec = FakeEmbedder(), FakeVectors()
    svc, audit = service(Committer(), embedder=emb, vectors=vec, db=db, cost=cost)
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            embedded = (await s.execute(select(event_t.c.embedded))).scalar_one()
        assert embedded is True
        assert await cost.used_tokens("embedding") > 0
        assert emb.calls[0] == ["hey"]
        episodic = [r for r in vec.rows if r[0] == "episodic"]
        assert episodic and episodic[0][1].endswith(":event:0")
        assert episodic[0][3]["kind"] == "event"
        assert any(r[0] == "checkpoint" for r in vec.rows)
        assert audit.rows[-1]["kind"] == "round_archived"
    finally:
        await db.dispose()


async def test_embed_failure_degrades_but_archives() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, audit = service(
        Committer(), embedder=FakeEmbedder(fail=True), vectors=FakeVectors(), db=db
    )
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
    finally:
        await db.dispose()
    kinds = [r["kind"] for r in audit.rows]
    assert "ingest_degraded" in kinds
    assert kinds[-1] == "round_archived"


def test_balance_presence():
    from dxkuma_agent.storage.presence import SqlPresence

    assert SqlPresence


async def test_empty_budget_silences_without_executor(monkeypatch) -> None:
    from dxkuma_agent.storage.presence import SqlPresence

    calls = []

    class Counting(Committer):
        async def execute(self, *args, **kwargs) -> None:
            calls.append(1)
            await super().execute(*args, **kwargs)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        await pres.drain_budget("test:private:c1")
        svc, audit = service(Counting(), db=db, presence=pres)
        await svc.submit(event())
        await svc._dispatcher.join()
    finally:
        await db.dispose()
    assert calls == []
    assert any(r["kind"] == "gate_silent" for r in audit.rows)


async def test_environment_signal_uses_interrupt_pool() -> None:
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence

    calls = []

    class Counting(Committer):
        async def execute(self, round, *args, **kwargs) -> None:
            calls.append(round.trigger)
            await super().execute(round, *args, **kwargs)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    chat = ChatKey("test", Scope.PRIVATE, "c1")
    try:
        for _ in range(3):
            assert await pres.consume_budget(str(chat), capacity=3, rate=0)
        svc, audit = service(Counting(), db=db, presence=pres)
        await svc.environment_tick(chat, "u1", "[表情回应]")
    finally:
        await db.dispose()
    assert calls == [TriggerKind.ENVIRONMENT]
    assert not any(r["kind"] == "gate_silent" for r in audit.rows)


async def test_cold_start_floor_lets_event_through() -> None:
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    calls = []

    class Counting(Committer):
        async def execute(self, *args, **kwargs) -> None:
            calls.append(1)
            await super().execute(*args, **kwargs)

    try:
        await pres.drain_budget("test:private:c1")
        svc, _ = service(Counting(), db=db, presence=pres)
        await svc.submit(event())
        await svc._dispatcher.join()
    finally:
        await db.dispose()
    assert calls == [1]


async def test_read_delay_clamped_to_cold_ceiling(monkeypatch) -> None:
    from dxkuma_agent.storage.presence import SqlPresence

    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("dxkuma_agent.runner.service.asyncio.sleep", fake_sleep)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        svc, _ = service(Committer(), db=db, presence=pres, read_delay_base=100)
        await svc.submit(event())
        await svc._dispatcher.join()
    finally:
        await db.dispose()
    assert 5.0 in delays


async def test_read_delay_private_ceiling_when_warm(monkeypatch) -> None:
    from dxkuma_agent.storage.presence import SqlPresence

    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("dxkuma_agent.runner.service.asyncio.sleep", fake_sleep)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(Committer(), db=db, presence=pres, read_delay_base=100)
        await svc.submit(event())
        await svc._dispatcher.join()
    finally:
        await db.dispose()
    assert 6.0 in delays


async def test_linger_scheduled_then_cancelled_by_new_message() -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import select

    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.tables import scheduled_job

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, sch = SqlPresence(db), SqlSchedule(db)
    dec = SqlDecisions(db)
    later = datetime.now(UTC) + timedelta(hours=1)
    try:
        svc, _ = service(
            Committer(),
            db=db,
            presence=pres,
            schedule=sch,
            decisions=dec,
            rng=lambda: 0.0,
        )
        await svc.submit(event())
        await svc._dispatcher.join()
        first = await sch.due(later)
        assert len(first) == 1
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            states = {
                r["id"]: r["state"]
                for r in (await s.execute(select(scheduled_job))).mappings()
            }
        assert states[first[0]["id"]] == "cancelled"
    finally:
        await db.dispose()


async def test_callback_tick_defers_until_transport_ready_and_uses_new_bot() -> None:
    seen = []

    class Recorder:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            seen.append(events[0].transport)
            await tx.commit(CommitPayload(), allow_empty=True)

    holder: dict[str, object] = {"bot": None}
    svc, _ = service(Recorder(), transport_for=lambda _chat: holder["bot"])
    try:
        assert not await svc.callback_tick(event().chat, "结果")
        assert seen == []
        first = object()
        holder["bot"] = first
        assert await svc.callback_tick(event().chat, "结果")
        assert seen == [first]
        reconnected = object()
        holder["bot"] = reconnected
        assert await svc.callback_tick(event().chat, "结果")
        assert seen == [first, reconnected]
    finally:
        await svc.close()


async def test_callback_no_transport_defers_without_consuming_attempts() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    chat = event().chat
    base = datetime(2026, 12, 20, tzinfo=UTC)
    cb_id = await calls.add(
        str(chat), content="结果", fire_at=base - timedelta(seconds=1)
    )
    svc, audit = service(
        Committer(),
        db=db,
        sent_log=SqlSentLog(db),
        transport_for=lambda _chat: None,
    )
    try:
        for i in range(3):
            await scan(
                calls,
                svc.callback_tick,
                audit,
                now=base + timedelta(seconds=i * 1000),
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=60,
            )
        rows = await calls.due(base + timedelta(hours=1))
        assert [row["id"] for row in rows] == [cb_id]
        assert rows[0]["attempts"] == 0
        assert "callback_dead" not in [row["kind"] for row in audit.rows]
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_not_admitted_returns_deferred() -> None:
    from dxkuma_agent.runner.callback_scan import CallbackResult

    svc, _ = service(Committer())
    chat = event().chat
    try:
        async with svc._dispatcher.exclusive(str(chat)):
            result = await svc.callback_tick(chat, "结果")
        assert result is CallbackResult.DEFERRED
    finally:
        await svc.close()


async def test_cancelled_linger_old_executor_cannot_send() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    now = datetime.now(UTC)
    sch = SqlSchedule(db)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)

    class CancelThenSend:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            assert await sch.cancel(str(events[0].chat)) == 1
            key = await tx.send("旧追问")
            await tx.sent(key, "m1")
            await tx.commit(
                CommitPayload(
                    sent=[
                        SentEntry(
                            message_id="m1",
                            content="旧追问",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    svc, audit = service(
        CancelThenSend(),
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 1.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            sends = (await s.execute(select(sent_t))).all()
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert sends == []
        assert state == "cancelled"
        assert any(
            row["kind"] == "ingest_degraded" and "JobInvalidated" in str(row["reason"])
            for row in audit.rows
        )
    finally:
        await svc.close()
        await db.dispose()


async def test_linger_tick_runs_periodic_round() -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import select

    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.tables import decision

    seen = []

    class Counting(Committer):
        async def execute(self, round, *args, **kwargs) -> None:
            seen.append(round.trigger)
            await super().execute(round, *args, **kwargs)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, sch, dec = SqlPresence(db), SqlSchedule(db), SqlDecisions(db)
    try:
        svc, _ = service(
            Counting(),
            db=db,
            presence=pres,
            schedule=sch,
            decisions=dec,
            rng=lambda: 0.0,
        )
        await pres.bump_unlock("test:private:c1", events=30)
        await svc.submit(event())
        await svc._dispatcher.join()
        jobs = await sch.due(datetime.now(UTC) + timedelta(hours=1))
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            kinds = [r["kind"] for r in (await s.execute(select(decision))).mappings()]
    finally:
        await db.dispose()
    assert TriggerKind.FOLLOWUP in seen
    assert "proceed" in kinds and "outcome" in kinds


async def test_decision_snapshot_gate_payload() -> None:

    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, dec = SqlPresence(db), SqlDecisions(db)
    try:
        svc, _ = service(Committer(), db=db, presence=pres, decisions=dec)
        await svc.submit(event())
        await svc._dispatcher.join()
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import decision

        async with db.session() as s:
            rows = [dict(r) for r in (await s.execute(select(decision))).mappings()]
    finally:
        await db.dispose()
    proceed = [r for r in rows if r["payload"].get("verdict") == "proceed"]
    assert proceed and proceed[0]["trigger_path"] == "reactive"
    assert isinstance(proceed[0]["payload"]["budget_remaining"], (int, float))
    assert "intents" in proceed[0]["payload"]
    assert "recalled_ids" in proceed[0]["payload"]
    outcome = [r for r in rows if r["kind"] == "outcome"]
    assert outcome and "recalled_ids" in outcome[0]["payload"]


async def test_proceed_snapshot_survives_executor_crash() -> None:
    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence

    class Boom(Committer):
        async def execute(self, *args, **kwargs) -> None:
            raise RuntimeError("boom")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, dec = SqlPresence(db), SqlDecisions(db)
    chat = str(event().chat)
    try:
        svc, audit = service(Boom(), db=db, presence=pres, decisions=dec)
        await svc.submit(event())
        await svc._dispatcher.join()
        latest = await dec.latest(chat)
    finally:
        await db.dispose()
    assert latest is not None and latest["kind"] == "outcome"
    assert any(r["kind"] == "ingest_degraded" for r in audit.rows)


async def test_proceed_snapshot_survives_cancelled_round(tmp_path) -> None:
    import asyncio

    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence

    # 文件库：取消可能让 aiosqlite 丢弃连接，内存库会连同表一起消失。
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'cancel.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    pres, dec = SqlPresence(db), SqlDecisions(db)
    chat = str(event().chat)
    try:
        svc, _ = service(Slow(), db=db, presence=pres, decisions=dec)
        await svc.submit(event())
        for _ in range(300):
            latest = await dec.latest(chat)
            if latest and latest["kind"] == "proceed":
                break
            await asyncio.sleep(0.01)
        assert latest is not None and latest["kind"] == "proceed"
        for task in list(svc._dispatcher._tasks):
            task.cancel()
        await svc._dispatcher.join()
        latest = await dec.latest(chat)
    finally:
        await db.dispose()
    assert latest is not None and latest["kind"] == "proceed"


async def test_drive_tick_light_round_records_attempt() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.storage.drive import SqlDrive
    from dxkuma_agent.storage.presence import SqlPresence

    seen = []

    class Counting(Committer):
        async def execute(
            self, round, events, tx, note=None, preamble="", energy=0.0, unlock=1.0
        ) -> None:
            seen.append((round.trigger, preamble, [e.synthetic for e in events]))
            await super().execute(round, events, tx, note, preamble, energy, unlock)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, drive = SqlPresence(db), SqlDrive(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(Counting(), db=db, presence=pres, drive=drive)
        await drive.reset("test:private:c1", now=datetime.now(UTC), base_seconds=0)
        await svc.drive_tick(event().chat, "u1", TriggerPath.DRIVE_TICK, [])
        attempts = await drive.due_attempts(datetime.now(UTC), window_seconds=0)
    finally:
        await db.dispose()
    assert seen and "当前时段" in seen[0][1]
    assert seen[0][2] == [True]
    assert len(attempts) == 1


async def test_drive_tick_silent_defers() -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.storage.drive import SqlDrive
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, drive = SqlPresence(db), SqlDrive(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        await pres.drain_budget("test:private:c1")
        svc, _ = service(Committer(), db=db, presence=pres, drive=drive)
        now = datetime.now(UTC)
        await drive.reset("test:private:c1", now=now, base_seconds=0)
        await svc.drive_tick(event().chat, "u1", TriggerPath.DRIVE_TICK, [])
        state = (await drive.due(now + timedelta(days=1)))[0]
    finally:
        await db.dispose()
    due_at = state["next_due_at"]
    if due_at.tzinfo is None:
        due_at = due_at.replace(tzinfo=UTC)
    assert due_at > now + timedelta(seconds=100)


async def test_gate_applies_reflection_offset() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind, TriggerPath
    from dxkuma_agent.memory.affect import AffectState
    from dxkuma_agent.storage.offset import SqlOffset
    from dxkuma_agent.storage.presence import SqlPresence

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres, offsets = SqlPresence(db), SqlOffset(db)
    try:
        svc, _ = service(Committer(), db=db, presence=pres, offsets=offsets)
        await pres.bump_unlock("test:private:c1", events=30)
        await offsets.set("test:private:c1", 0.3)
        verdict, _, _ = await svc._gate(
            event().chat,
            "u1",
            TriggerKind.PERIODIC,
            TriggerPath.DRIVE_TICK,
            unlock=0.6,
            affect=AffectState(),
        )
    finally:
        await db.dispose()
    assert verdict.value == "silent_level1"


async def test_failure_note_rendered_in_round_preamble() -> None:
    seen = []

    class C(Committer):
        async def execute(
            self, round, events, tx, note=None, preamble="", energy=0.0, unlock=1.0
        ) -> None:
            seen.append((note, preamble))
            await super().execute(round, events, tx, note, preamble, energy, unlock)

    async def note_for(chat_id: str) -> str:
        return "上回合异常中断，部分记忆可能缺失"

    svc = RoundService(
        C(),
        InMemorySentLog(),
        MemoryAudit(),
        max_sends=4,
        wall_seconds=5,
        concurrency=2,
        queue_limit=10,
        debounce_seconds=0,
        note_for=note_for,
        config=RoundConfig(),
    )
    await svc.submit(event())
    await svc._dispatcher.join()
    assert seen
    assert seen[0][0] == "上回合异常中断，部分记忆可能缺失"
    assert "上回合异常：上回合异常中断，部分记忆可能缺失" in seen[0][1]


async def test_callback_tick_injects_result_and_full_context() -> None:
    seen = []

    class C(Committer):
        async def execute(
            self, round, events, tx, note=None, preamble="", energy=0.0, unlock=1.0
        ) -> None:
            seen.append((round.trigger, preamble))
            await super().execute(round, events, tx, note, preamble, energy, unlock)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    from dxkuma_agent.storage.decision import SqlDecisions

    decisions = SqlDecisions(db)
    try:
        svc, _ = service(C(), db=db, decisions=decisions)
        proceeded = await svc.callback_tick(event().chat, "分析完成：胜率 62%")
        snap = await decisions.latest(str(event().chat))
    finally:
        await db.dispose()
    assert seen and proceeded
    assert snap is not None and snap["payload"].get("gate") is None, snap
    trigger, preamble = seen[0]
    assert str(trigger) == "callback"
    assert "后台任务结果" in preamble and "62%" in preamble


async def test_delay_window_merges_new_messages() -> None:
    import asyncio

    seen = []

    class C(Committer):
        async def execute(self, round, events, *a, **kw) -> None:
            seen.append([e.message_id for e in events])
            await super().execute(round, events, *a, **kw)

    svc, _ = service(C(), read_delay_base=0.2)
    try:
        first = event()
        first.message_id = "m1"
        second = event()
        second.message_id = "m2"
        await svc.submit(first)
        await asyncio.sleep(0.05)
        await svc.submit(second)
        await svc._dispatcher.join()
    finally:
        await svc.close()
    assert seen == [["m1", "m2"]]


async def test_online_notice_shortens_reconnect() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.storage.drive import SqlDrive

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    try:
        svc, _ = service(Committer(), db=db, drive=drive)
        await svc.online_notice(event().chat)
        rows = await drive.due(datetime.now(UTC) + timedelta(minutes=4))
    finally:
        await db.dispose()
    assert any(r["chat_id"] == str(event().chat) for r in rows)


async def test_telemetry_runs_environment_path() -> None:
    seen = []

    class C(Committer):
        async def execute(self, round, *a, **kw) -> None:
            seen.append(round.trigger)
            await super().execute(round, *a, **kw)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    from dxkuma_agent.domain import AmbientTelemetrySignal
    from dxkuma_agent.storage.drive import SqlDrive

    try:
        svc, _ = service(C(), db=db, drive=SqlDrive(db))
        await svc.telemetry_tick(
            AmbientTelemetrySignal("onebot12", "u1", "online", text="[上线]")
        )
    finally:
        await db.dispose()
    assert seen == ["environment"]


async def test_light_snapshot_marks_typing() -> None:
    from dxkuma_agent.memory.affect import AffectState
    from dxkuma_agent.storage.status import SqlTyping

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    status = SqlTyping(db)
    await status.touch("u1")
    try:
        svc, _ = service(Committer(), db=db, status=status)
        text = await svc._assemble_light(
            event().chat, "u1", unlock=1.0, affect=AffectState(), intents=[]
        )
    finally:
        await db.dispose()
    assert "对方正在输入" in text


async def test_decision_snapshot_prunes_per_chat() -> None:
    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.tables import decision as decision_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    decisions = SqlDecisions(db, retain_per_chat=2)
    try:
        for i in range(4):
            await decisions.write("chat:a", kind="proceed", payload={"i": i})
        await decisions.write("chat:b", kind="proceed")
        async with db.session() as s:
            by_chat: dict[str, int] = {}
            for row in await s.execute(select(decision_t.c.chat_id)):
                by_chat[row[0]] = by_chat.get(row[0], 0) + 1
    finally:
        await db.dispose()
    assert by_chat == {"chat:a": 2, "chat:b": 1}


async def test_environment_tick_uses_environment_gate() -> None:
    seen = []

    class C(Committer):
        async def execute(self, round, *a, **kw) -> None:
            seen.append(round.trigger)
            await super().execute(round, *a, **kw)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        svc, _ = service(C(), db=db)
        await svc.environment_tick(event().chat, "u1", "[戳一戳]")
    finally:
        await db.dispose()
    assert [str(t) for t in seen] == ["environment"]


async def test_assemble_edges_respect_knowing_and_gate() -> None:
    from dxkuma_agent.memory.affect import AffectState
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.storage.memory_read import SqlMemory
    from dxkuma_agent.storage.tables import relation as relation_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    async with db.session() as s:
        await s.execute(
            relation_t.insert(),
            [
                {
                    "id": "r1",
                    "user_a": "u1",
                    "user_b": "u2",
                    "label": "同事",
                    "knowing": True,
                    "sensitivity": "normal",
                    "source_ctx": "x",
                },
                {
                    "id": "r2",
                    "user_a": "u1",
                    "user_b": "u3",
                    "label": "网传",
                    "knowing": False,
                    "sensitivity": "normal",
                    "source_ctx": "x",
                },
                {
                    "id": "r3",
                    "user_a": "u1",
                    "user_b": "u4",
                    "label": "别处秘密",
                    "knowing": True,
                    "sensitivity": "sensitive",
                    "source_ctx": "别处",
                },
                {
                    "id": "r4",
                    "user_a": "u1",
                    "user_b": "u5",
                    "label": "本地秘密",
                    "knowing": True,
                    "sensitivity": "sensitive",
                    "source_ctx": "test:group:g1",
                },
            ],
        )
    try:
        svc, _ = service(Committer(), db=db, memory=SqlMemory(db, FakeVectors()))
        chat = ChatKey("test", Scope.GROUP, "g1")
        e = InboundEvent(
            message_id="m1", chat=chat, sender_id="u1", sender_name="u", text="hi"
        )
        text, _ = await svc._assemble(
            Batch(str(chat), [e]), chat, "u1", unlock=1.0, affect=AffectState()
        )
    finally:
        await db.dispose()
    assert "同事" in text
    assert "本地秘密" in text
    assert "网传" not in text
    assert "别处秘密" not in text


async def test_reactive_gate_decision_has_no_infinity() -> None:
    # EVENT 级一得分是 inf 哨兵：写 decision 时须落 null，PG JSONB 不接受 Infinity。
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.decision import SqlDecisions
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import decision as decision_t

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(CommitPayload())

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(Silent(), db=db, presence=pres, decisions=SqlDecisions(db))
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.REACTIVE,
            round_trigger=TriggerKind.MESSAGE,
            skip_delay=True,
        )
        async with db.session() as s:
            rows = (
                (
                    await s.execute(
                        select(decision_t.c.payload).where(
                            decision_t.c.chat_id == str(ev.chat)
                        )
                    )
                )
                .scalars()
                .all()
            )
    finally:
        await db.dispose()
    assert rows
    assert rows[0]["verdict"] == "proceed"
    assert rows[0]["score"] is None


def test_json_strict_rejects_nonfinite() -> None:
    from dxkuma_agent.storage.engine import json_strict

    with pytest.raises(ValueError):
        json_strict({"score": float("inf")})


async def test_concurrent_background_callback_is_single_flight() -> None:
    import asyncio

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.runner.state import TriggerKind

    started = asyncio.Event()
    release = asyncio.Event()
    active = 0
    peak = 0

    class Blocking:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                if round.trigger is TriggerKind.CALLBACK and not started.is_set():
                    started.set()
                    await release.wait()
            finally:
                active -= 1
            await tx.commit(CommitPayload(), allow_empty=True)

    svc, _ = service(Blocking(), concurrency=1)
    first = asyncio.create_task(svc.callback_tick(event().chat, "a"))
    try:
        await started.wait()
        second = await svc.callback_tick(event().chat, "b")
        assert second is CallbackResult.DEFERRED
        release.set()
        assert await first is CallbackResult.DELIVERED
        assert peak == 1
    finally:
        release.set()
        await svc.close()
        await first


async def test_background_rounds_share_global_concurrency_limit() -> None:
    import asyncio

    from dxkuma_agent.runner.callback_scan import CallbackResult

    started = asyncio.Event()
    release = asyncio.Event()
    active = 0
    peak = 0
    entered: list[str] = []

    class Blocking:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            entered.append(round.chat_id)
            try:
                if len(entered) == 1:
                    started.set()
                    await release.wait()
            finally:
                active -= 1
            await tx.commit(CommitPayload(), allow_empty=True)

    svc, _ = service(Blocking(), concurrency=1)
    c1 = ChatKey("test", Scope.PRIVATE, "c1")
    c2 = ChatKey("test", Scope.PRIVATE, "c2")
    t1 = asyncio.create_task(svc.callback_tick(c1, "a"))
    t2 = asyncio.create_task(svc.callback_tick(c2, "b"))
    try:
        await started.wait()
        await asyncio.sleep(0.01)
        assert len(entered) == 1
        release.set()
        assert await t1 is CallbackResult.DELIVERED
        assert await t2 is CallbackResult.DELIVERED
        assert peak == 1
    finally:
        release.set()
        await svc.close()
        await asyncio.gather(t1, t2)


async def test_message_during_background_round_waits_for_chat_slot() -> None:
    import asyncio

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.runner.state import TriggerKind

    started = asyncio.Event()
    release = asyncio.Event()
    active = 0
    peak = 0
    order: list[object] = []

    class Blocking:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            order.append(round.trigger)
            try:
                if round.trigger is TriggerKind.CALLBACK:
                    started.set()
                    await release.wait()
            finally:
                active -= 1
            await tx.commit(CommitPayload(), allow_empty=True)

    svc, _ = service(Blocking(), concurrency=2)
    t = asyncio.create_task(svc.callback_tick(event().chat, "a"))
    try:
        await started.wait()
        await svc.submit(event())
        await asyncio.sleep(0.01)
        assert order == [TriggerKind.CALLBACK]
        release.set()
        assert await t is CallbackResult.DELIVERED
        await svc._dispatcher.join()
        assert order == [TriggerKind.CALLBACK, TriggerKind.MESSAGE]
        assert peak == 1
    finally:
        release.set()
        await svc.close()
        await t


async def test_callback_executor_error_retries_not_delivered() -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks

    class Boom:
        async def execute(self, *args, **kwargs) -> None:
            raise RuntimeError("sdk down")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    now = datetime.now(UTC)
    chat_id = str(event().chat)
    cb_id = await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    try:
        svc, audit = service(Boom(), db=db)
        await scan(
            calls,
            svc.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        due = await calls.due(now + timedelta(seconds=1))
        assert [r["id"] for r in due] == [cb_id]
        assert due[0]["attempts"] == 1
        assert any(r["kind"] == "round_failed" for r in audit.rows)
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_send_failure_then_commit_not_delivered() -> None:
    from dxkuma_agent.runner.callback_scan import CallbackResult

    class FailSendCommit:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            key = await tx.send("结果")
            await tx.send_failed(key, reason="platform down")
            await tx.commit(CommitPayload(), allow_empty=True)

    svc, audit = service(FailSendCommit())
    try:
        result = await svc.callback_tick(event().chat, "结果")
    finally:
        await svc.close()
    assert result is CallbackResult.FAILED
    assert any(row["kind"] == "send_failed" for row in audit.rows)


async def test_callback_write_failure_recovers_memory_without_resend(
    monkeypatch,
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_row_t
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    failed = False

    async def fail_once(*args, **kwargs) -> None:
        nonlocal failed
        if not failed:
            failed = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc.callback_tick(chat, "结果", job_id="job-write")
        assert first is CallbackResult.FAILED
        second = await svc.callback_tick(chat, "结果", job_id="job-write")
        assert second is CallbackResult.DELIVERED
        async with db.session() as s:
            events = len((await s.execute(select(event_row_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        assert events == 1
        assert sends == 1
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_write_failure_not_delivered(monkeypatch) -> None:
    from dxkuma_agent.runner.callback_scan import CallbackResult

    async def boom(*args, **kwargs) -> None:
        raise RuntimeError("db down")

    monkeypatch.setattr("dxkuma_agent.runner.service.write_commit", boom)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, audit = service(Committer(), db=db)
    try:
        result = await svc.callback_tick(event().chat, "结果")
    finally:
        await svc.close()
        await db.dispose()
    assert result is CallbackResult.FAILED
    assert any(
        row["kind"] == "ingest_degraded" and str(row["reason"]).startswith("write:")
        for row in audit.rows
    )


async def test_callback_silent_commit_is_delivered() -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    now = datetime.now(UTC)
    await calls.add(
        str(event().chat), content="结果", fire_at=now - timedelta(seconds=1)
    )
    try:
        svc, audit = service(Silent(), db=db)
        await scan(
            calls,
            svc.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert await calls.due(now + timedelta(seconds=1)) == []
        assert any(r["kind"] == "round_archived" for r in audit.rows)
    finally:
        await svc.close()
        await db.dispose()


async def test_silent_completion_fact_is_atomic_with_memory(
    monkeypatch,
) -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import event as event_row_t

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    original = SqlJobOutcomes.record
    calls = 0

    async def flaky(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("crash before completion")
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "record", flaky)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        first, _ = service(Silent(), db=db)
        try:
            await first.callback_tick(event().chat, "结果", job_id="job-atomic")
        except RuntimeError:
            pass
        async with db.session() as s:
            rows_after_first = len((await s.execute(select(event_row_t))).all())
        assert rows_after_first == 0
        assert calls >= 1
        second, _ = service(Silent(), db=db)
        assert await second.callback_tick(event().chat, "结果", job_id="job-atomic")
        async with db.session() as s:
            rows = len((await s.execute(select(event_row_t))).all())
        assert rows == 1
    finally:
        await db.dispose()


async def test_callback_reserved_only_is_uncertain_and_no_followup() -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule

    class ReserveOnly:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.send("结果")
            await tx.commit(CommitPayload(), allow_empty=True)

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    svc, _ = service(ReserveOnly(), db=db, schedule=sch, rng=lambda: 0.0)
    try:
        result = await svc.callback_tick(event().chat, "结果", job_id="job-uncertain")
        completion = await SqlJobOutcomes(db).get("job-uncertain")
        jobs = await sch.due(datetime.now(UTC) + timedelta(hours=1))
        assert result is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "uncertain"
        assert jobs == []
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_reserved_only_write_failure_recovers_uncertain(
    monkeypatch,
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    original_write = service_mod.write_commit
    failed = False

    async def fail_once(*args, **kwargs) -> None:
        nonlocal failed
        if not failed:
            failed = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    class ReserveOnly:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.send("结果")
            await tx.commit(CommitPayload(), allow_empty=True)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, _ = service(ReserveOnly(), db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc.callback_tick(event().chat, "结果", job_id="job-u-recover")
        assert first is CallbackResult.FAILED
        second = await svc.callback_tick(event().chat, "结果", job_id="job-u-recover")
        completion = await SqlJobOutcomes(db).get("job-u-recover")
        assert second is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "uncertain"
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_executor_error_after_commit_is_interrupted() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    class CommitThenRaise:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )
            raise RuntimeError("sdk died")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, _ = service(CommitThenRaise(), db=db)
    try:
        result = await svc.callback_tick(event().chat, "结果", job_id="job-interrupted")
        completion = await SqlJobOutcomes(db).get("job-interrupted")
        assert result is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "interrupted"
    finally:
        await svc.close()
        await db.dispose()


async def test_callback_silent_crash_before_confirm_does_not_rerun() -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.tables import callback as cb_t

    executions: list[str] = []

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            executions.append(round.id)
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    now = datetime(2026, 12, 20, tzinfo=UTC)
    cb_id = await calls.add(
        str(event().chat), content="结果", fire_at=now - timedelta(seconds=1)
    )
    original_done = calls.done
    crashed = False

    async def crash_before_done(callback_id: str, *, token: str | None = None) -> bool:
        nonlocal crashed
        if not crashed:
            crashed = True
            raise RuntimeError("crash before confirm")
        return await original_done(callback_id, token=token)

    calls.done = crash_before_done  # type: ignore[method-assign]
    first = restarted = None
    try:
        first, audit = service(Silent(), db=db)
        with pytest.raises(RuntimeError):
            await scan(
                calls,
                first.callback_tick,
                audit,
                now=now,
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=0,
            )
        assert len(executions) == 1
        restarted, audit = service(Silent(), db=db)
        from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS

        await calls.recover_claimed(
            now=datetime.now(UTC) + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
        )
        await scan(
            calls,
            restarted.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert len(executions) == 1
        async with db.session() as s:
            state = (
                await s.execute(select(cb_t.c.state).where(cb_t.c.id == cb_id))
            ).scalar_one()
        assert state == "delivered"
    finally:
        if first is not None:
            await first.close()
        if restarted is not None:
            await restarted.close()
        await db.dispose()


class JobSender:
    def __init__(self) -> None:
        self.rounds: list[str] = []

    async def execute(self, round, events, tx, *args, **kwargs) -> None:
        self.rounds.append(round.id)
        message_id = f"m{len(self.rounds)}"
        key = await tx.send("结果")
        await tx.sent(key, message_id)
        await tx.commit(
            CommitPayload(
                events=[
                    EventEntry(
                        participants=["u1"],
                        description="hi",
                        occurred_at=datetime.now(),
                    )
                ],
                sent=[
                    SentEntry(
                        message_id=message_id,
                        content="结果",
                        chat_id=round.chat_id,
                        sent_at=datetime.now(),
                    )
                ],
            )
        )


async def test_callback_crash_after_send_before_confirm_does_not_resend() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    sender = JobSender()
    now = datetime(2026, 12, 20, tzinfo=UTC)
    cb_id = await calls.add(
        str(event().chat), content="结果", fire_at=now - timedelta(seconds=1)
    )
    original_done = calls.done
    crashed = False

    async def crash_before_done(callback_id: str, *, token: str | None = None) -> bool:
        nonlocal crashed
        if not crashed:
            crashed = True
            raise RuntimeError("crash before confirm")
        return await original_done(callback_id, token=token)

    calls.done = crash_before_done  # type: ignore[method-assign]
    try:
        first, audit = service(sender, db=db, sent_log=SqlSentLog(db))
        with pytest.raises(RuntimeError):
            await scan(
                calls,
                first.callback_tick,
                audit,
                now=now,
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=0,
            )
        assert len(sender.rounds) == 1
        restarted, audit = service(sender, db=db, sent_log=SqlSentLog(db))
        from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS

        await calls.recover_claimed(
            now=datetime.now(UTC) + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
        )
        await scan(
            calls,
            restarted.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert len(sender.rounds) == 1
        assert await calls.due(now + timedelta(seconds=1)) == []
        async with db.session() as s:
            from dxkuma_agent.storage.tables import callback as cb_t

            state = (
                await s.execute(select(cb_t.c.state).where(cb_t.c.id == cb_id))
            ).scalar_one()
        assert state == "delivered"
    finally:
        await first.close()
        await db.dispose()


async def test_callback_uncertain_reserve_is_not_resent() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    sent_log = SqlSentLog(db)
    sender = JobSender()
    now = datetime(2026, 12, 20, tzinfo=UTC)
    chat_id = str(event().chat)
    cb_id = await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    await sent_log.reserve(
        idempotency_key(chat_id, cb_id, 0),
        round_id="old-round",
        chat_id=chat_id,
        content="结果",
        job_id=cb_id,
    )
    try:
        svc, audit = service(sender, db=db, sent_log=sent_log)
        await scan(
            calls,
            svc.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        assert sender.rounds == []
        rows = await calls.due(max(now, datetime.now(UTC)) + timedelta(seconds=1))
        assert len(rows) == 1
        assert rows[0]["attempts"] == 1
    finally:
        await svc.close()
        await db.dispose()


@pytest.mark.parametrize("index", [0, 1])
async def test_legacy_sent_row_without_job_id_is_recognized(index: int) -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-job"
    key = idempotency_key(chat_id, job_id, index)
    await sent_log.reserve(key, round_id="old-round", chat_id=chat_id, content="结果")
    await sent_log.commit(key, "old-out")
    svc, _ = service(sender, db=db, sent_log=sent_log)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        assert result is CallbackResult.DELIVERED
        assert sender.rounds == []
    finally:
        await svc.close()
        await db.dispose()


async def test_legacy_reserved_only_row_is_uncertain_and_not_resent() -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-uncertain"
    await sent_log.reserve(
        idempotency_key(chat_id, job_id, 1),
        round_id="old-round",
        chat_id=chat_id,
        content="结果",
    )
    svc, _ = service(sender, db=db, sent_log=sent_log)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        assert result is CallbackResult.FAILED
        assert sender.rounds == []
    finally:
        await svc.close()
        await db.dispose()


async def test_linger_crash_after_send_before_finish_does_not_resend() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime(2026, 12, 20, tzinfo=UTC)
    chat = event().chat
    sender = JobSender()
    sch = SqlSchedule(db)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    original_finish = sch.finish
    crashed = False

    async def crash_before_finish(
        job_id: str, state: str = "done", *, token: str | None = None
    ) -> bool:
        nonlocal crashed
        if not crashed:
            crashed = True
            raise RuntimeError("crash before finish")
        return await original_finish(job_id, state=state, token=token)

    sch.finish = crash_before_finish  # type: ignore[method-assign]
    try:
        first, _ = service(
            sender,
            db=db,
            sent_log=SqlSentLog(db),
            schedule=sch,
            rng=lambda: 1.0,
        )
        with pytest.raises(RuntimeError):
            await first.linger_tick(dict(jobs[0]))
        assert len(sender.rounds) == 1
        restarted_sch = SqlSchedule(db)
        restarted, _ = service(
            sender,
            db=db,
            sent_log=SqlSentLog(db),
            schedule=restarted_sch,
            rng=lambda: 1.0,
        )
        from datetime import UTC as _UTC
        from datetime import datetime as _datetime

        from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS

        await restarted_sch.recover_claimed(
            now=_datetime.now(_UTC) + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
        )
        recovered = await restarted_sch.due(now)
        assert len(recovered) == 1
        await restarted.linger_tick(dict(recovered[0]))
        assert len(sender.rounds) == 1
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert state == "done"
    finally:
        await first.close()
        await restarted.close()
        await db.dispose()


async def test_round_archives_without_embedder() -> None:
    from dxkuma_agent.storage.tables import archive as archive_t
    from dxkuma_agent.storage.tables import archive_hold as hold_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    vec = FakeVectors()
    svc, _ = service(Committer(), db=db, vectors=vec, embedder=None)
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            rows = (await s.execute(select(archive_t.c.content))).scalars().all()
            holds = (await s.execute(select(hold_t.c.chat_id))).scalars().all()
    finally:
        await db.dispose()
    assert sorted(rows) == ["hey", "hi"]
    assert holds == ["test:private:c1"]
    assert vec.rows == []


async def test_callback_recovery_finds_high_index_sent_record() -> None:
    from datetime import UTC

    from dxkuma_agent.storage.sent_log import SqlSentLog

    rounds: list[str] = []

    class FailThenSend:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            rounds.append(round.id)
            failed = await tx.send("bad")
            await tx.send_failed(failed, reason="boom")
            key = await tx.send("ok")
            await tx.sent(key, "m1")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="m1",
                            content="ok",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    try:
        first, _ = service(
            FailThenSend(),
            db=db,
            sent_log=SqlSentLog(db),
            max_sends=1,
        )
        assert await first.callback_tick(chat, "结果", job_id="job-high-index")
        assert len(rounds) == 1
        restarted, _ = service(
            FailThenSend(),
            db=db,
            sent_log=SqlSentLog(db),
            max_sends=1,
        )
        assert await restarted.callback_tick(chat, "结果", job_id="job-high-index")
        assert len(rounds) == 1
    finally:
        await first.close()
        await restarted.close()
        await db.dispose()


async def test_slow_interrupt_reserved_only_not_archived() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import archive as archive_t

    class ReserveThenFail:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.send("reply")
            raise RuntimeError("before platform send")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    emb, vec = FakeEmbedder(), FakeVectors()
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(
            ReserveThenFail(), db=db, presence=pres, embedder=emb, vectors=vec
        )
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert (await s.execute(select(event_t))).all() == []
            assert (await s.execute(select(archive_t))).all() == []
        assert vec.rows == []
        assert emb.calls == []
    finally:
        await db.dispose()


async def test_slow_interrupt_file_send_without_message_id_counts() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import archive as archive_t

    class FileReply:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            key = await tx.send("file")
            await tx.sent(key, None)
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, _ = service(FileReply(), db=db, presence=pres)
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert len((await s.execute(select(event_t))).all()) == 1
            archive_rows = (await s.execute(select(archive_t))).all()
        assert len(archive_rows) == 1
    finally:
        await db.dispose()


async def test_callback_owner_lost_before_commit_skips_memory() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    chat = event().chat
    now = datetime.now(UTC)
    cb_id = await calls.add(
        str(chat), content="结果", fire_at=now - timedelta(seconds=1)
    )

    async def keep_renewing(*args, **kwargs) -> bool:
        return True

    calls.renew = keep_renewing  # type: ignore[method-assign]

    class SilentAfterTakeover:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            async with db.session() as s:
                await s.execute(
                    cb_t.update()
                    .where(cb_t.c.id == cb_id)
                    .values(claimed_at=now - timedelta(seconds=1000))
                )
            takeover = await calls.claim(cb_id, now=now + timedelta(seconds=1))
            assert takeover is not None
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=now,
                        )
                    ]
                )
            )

    svc, audit = service(SilentAfterTakeover(), db=db)
    try:
        await scan(
            calls,
            svc.callback_tick,
            audit,
            now=now,
            is_busy=lambda _c: False,
            max_attempts=3,
            backoff_seconds=0,
        )
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
        completion = await SqlJobOutcomes(db).get(cb_id)
        assert events == 0
        assert completion is None
    finally:
        await svc.close()
        await db.dispose()


async def test_sent_without_completion_does_not_confirm_internal_recovery(
    monkeypatch,
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    fail_write = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if fail_write[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    original_record = SqlJobOutcomes.record
    fail_record = [True]

    async def flaky_record(self, *args, **kwargs) -> None:
        if fail_record[0]:
            raise RuntimeError("db down")
        await original_record(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc.callback_tick(chat, "结果", job_id="job-both-fail")
        second = await svc.callback_tick(chat, "结果", job_id="job-both-fail")
        assert first is CallbackResult.FAILED
        assert second is CallbackResult.FAILED
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        assert events == 0
        assert sends == 1
        fail_write[0] = False
        fail_record[0] = False
        third = await svc.callback_tick(chat, "结果", job_id="job-both-fail")
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        completion = await SqlJobOutcomes(db).get("job-both-fail")
        assert third is CallbackResult.DELIVERED
        assert events == 1
        assert sends == 1
        assert completion is not None and completion.outcome == "sent"
    finally:
        await svc.close()
        await db.dispose()


async def test_memory_recovery_restores_profile_enum(monkeypatch) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.memory.commit import Sensitivity
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import fact as fact_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)

    class ProfileThenCommit:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            tx.queue_profile(
                user_id="u1",
                key="food",
                value="apple",
                chat_id=round.chat_id,
                round_id=round.id,
                sensitivity=Sensitivity.NORMAL,
                category=None,
            )
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    svc, _ = service(ProfileThenCommit(), db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc.callback_tick(chat, "结果", job_id="job-profile")
        second = await svc.callback_tick(chat, "结果", job_id="job-profile")
        assert first is CallbackResult.FAILED
        assert second is CallbackResult.DELIVERED
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            rows = (
                await s.execute(
                    select(fact_t.c.key, fact_t.c.value, fact_t.c.sensitivity).where(
                        fact_t.c.key == "food"
                    )
                )
            ).all()
        assert events == 1
        assert [tuple(row) for row in rows] == [("food", "apple", "normal")]
    finally:
        await svc.close()
        await db.dispose()


async def test_memory_recovery_keeps_interrupted_outcome(monkeypatch) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)

    class CommitThenRaise:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )
            raise RuntimeError("sdk died")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    svc, _ = service(CommitThenRaise(), db=db, sent_log=SqlSentLog(db))
    restarted = None
    try:
        first = await svc.callback_tick(chat, "结果", job_id="job-interrupted-mem")
        restarted, _ = service(CommitThenRaise(), db=db, sent_log=SqlSentLog(db))
        second = await restarted.callback_tick(
            chat, "结果", job_id="job-interrupted-mem"
        )
        completion = await SqlJobOutcomes(db).get("job-interrupted-mem")
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
        assert first is CallbackResult.FAILED
        assert second is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "interrupted"
        assert events == 1
    finally:
        if restarted is not None:
            await restarted.close()
        await svc.close()
        await db.dispose()


async def test_sdk_wall_clock_degrade_is_not_silent() -> None:
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    class CommitThenDegrade:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )
            await tx.degrade("wall_clock")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, _ = service(CommitThenDegrade(), db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(event().chat, "结果", job_id="job-wall")
        completion = await SqlJobOutcomes(db).get("job-wall")
        assert result is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "interrupted"
    finally:
        await svc.close()
        await db.dispose()


async def test_linger_memory_failure_stays_due_for_recovery(monkeypatch) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    sender = JobSender()
    svc, _ = service(
        sender,
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 1.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert state == "pending"
        assert len(sender.rounds) == 1
        due = await sch.due(now)
        assert len(due) == 1
        await svc.linger_tick(dict(due[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
            events = len((await s.execute(select(event_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        completion = await SqlJobOutcomes(db).get(job_id)
        assert state == "done"
        assert len(sender.rounds) == 1
        assert events == 1
        assert sends == 1
        assert completion is not None and completion.outcome == "sent"
    finally:
        await svc.close()
        await db.dispose()


async def test_linger_memory_failure_does_not_schedule_replacement(
    monkeypatch,
) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    sender = JobSender()
    svc, _ = service(
        sender,
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 0.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            rows = (await s.execute(select(job_t.c.id, job_t.c.state))).all()
        completion = await SqlJobOutcomes(db).get(job_id)
        assert len(sender.rounds) == 1
        assert rows == [(job_id, "pending")]
        assert completion is not None and completion.outcome == "memory_failed"
        due = await sch.due(now)
        assert len(due) == 1 and due[0]["id"] == job_id
        await svc.linger_tick(dict(due[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        completion = await SqlJobOutcomes(db).get(job_id)
        assert state == "done"
        assert completion is not None and completion.outcome == "sent"
    finally:
        await svc.close()
        await db.dispose()


async def test_linger_recovers_current_version_journal_without_payload() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.journal_pending(
        job_id,
        chat_id=str(chat),
        round_id="round-journal",
        pending_outcome="silent",
        payload=None,
    )
    jobs = await sch.due(now)
    sender = JobSender()
    svc, audit = service(
        sender,
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 0.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
            sends = len((await s.execute(select(sent_t))).all())
        completion = await outcomes.get(job_id)
        due = await sch.due(now)
        recovered = [row for row in audit.rows if row["kind"] == "linger_recovered"]
    finally:
        await svc.close()
        await db.dispose()
    assert state == "done"
    assert len(sender.rounds) == 0
    assert sends == 0
    assert due == []
    assert completion is not None and completion.outcome == "silent"
    assert recovered[-1]["send_state"] == "silent"


async def test_cleanup_keeps_evidence_of_active_scheduled_job(monkeypatch) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import job_completion as completion_t
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    sender = JobSender()
    svc, _ = service(
        sender,
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 1.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        old = now - timedelta(days=31)
        async with db.session() as s:
            for table in (job_t, sent_t, completion_t):
                await s.execute(
                    table.update()
                    .where(table.c.created_at < now)
                    .values(created_at=old)
                )
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            sent_count = len((await s.execute(select(sent_t))).all())
            job_state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        completion = await SqlJobOutcomes(db).get(job_id)
        assert sent_count == 1
        assert job_state == "pending"
        assert completion is not None and completion.outcome == "memory_failed"
        due = await sch.due(now)
        assert len(due) == 1 and due[0]["id"] == job_id
        await svc.linger_tick(dict(due[0]))
        async with db.session() as s:
            sent_count = len((await s.execute(select(sent_t))).all())
            job_state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        completion = await SqlJobOutcomes(db).get(job_id)
        assert len(sender.rounds) == 1
        assert sent_count == 1
        assert job_state == "done"
        assert completion is not None and completion.outcome == "sent"
    finally:
        await svc.close()
        await db.dispose()


async def test_cleanup_keeps_journal_of_active_scheduled_job(monkeypatch) -> None:
    from datetime import UTC, timedelta

    from sqlalchemy import delete

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import JOURNAL_KIND, SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import audit as audit_t
    from dxkuma_agent.storage.tables import job_completion as completion_t
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    original_stage = SqlJobOutcomes.stage
    original_write = service_mod.write_commit
    faults = [True]

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("stage down")
        return await original_stage(self, *args, **kwargs)

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    monkeypatch.setattr(service_mod, "write_commit", flaky_write)

    class CountingSilent:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    exec1 = CountingSilent()
    svc1, _ = service(exec1, db=db, sent_log=SqlSentLog(db), schedule=sch)
    svc2 = None
    try:
        await svc1.linger_tick(dict(jobs[0]))
        assert exec1.calls == 1
        faults[0] = False
        old = now - timedelta(days=31)
        async with db.session() as s:
            journal_rows = (
                await s.execute(
                    select(audit_t.c.id).where(audit_t.c.kind == JOURNAL_KIND)
                )
            ).all()
            assert len(journal_rows) == 1
            await s.execute(delete(completion_t).where(completion_t.c.job_id == job_id))
            await s.execute(
                job_t.update().where(job_t.c.id == job_id).values(created_at=old)
            )
            await s.execute(
                audit_t.update().where(audit_t.c.kind == JOURNAL_KIND).values(ts=old)
            )
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            journal_after = (
                await s.execute(
                    select(audit_t.c.id).where(audit_t.c.kind == JOURNAL_KIND)
                )
            ).all()
            job_state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert len(journal_after) == 1
        assert job_state == "pending"
        due = await sch.due(now)
        assert len(due) == 1 and due[0]["id"] == job_id
        exec2 = CountingSilent()
        svc2, _ = service(exec2, db=db, sent_log=SqlSentLog(db), schedule=sch)
        await svc2.linger_tick(dict(due[0]))
        completion = await SqlJobOutcomes(db).get(job_id)
        async with db.session() as s:
            job_state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert exec2.calls == 0
        assert job_state == "done"
        assert completion is not None and completion.outcome == "silent"
    finally:
        await svc1.close()
        if svc2 is not None:
            await svc2.close()
        await db.dispose()


async def test_unlock_failure_keeps_completion_fact(monkeypatch) -> None:
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    presence = SqlPresence(db)

    async def boom(*args, **kwargs) -> None:
        raise RuntimeError("presence down")

    monkeypatch.setattr(presence, "bump_unlock", boom)
    chat = event().chat
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db), presence=presence)
    try:
        first = await svc.callback_tick(chat, "结果", job_id="job-unlock")
        completion = await SqlJobOutcomes(db).get("job-unlock")
        second = await svc.callback_tick(chat, "结果", job_id="job-unlock")
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
        assert first is CallbackResult.DELIVERED
        assert completion is not None and completion.outcome != "memory_failed"
        assert second is CallbackResult.DELIVERED
        assert events == 1
    finally:
        await svc.close()
        await db.dispose()


async def test_legacy_sent_above_send_budget_is_not_resent() -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-high-index"
    key = idempotency_key(chat_id, job_id, 4)
    await sent_log.reserve(key, round_id="old-round", chat_id=chat_id, content="结果")
    await sent_log.commit(key, "old-out")
    svc, _ = service(sender, db=db, sent_log=sent_log, max_sends=4)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        async with db.session() as s:
            sends = len((await s.execute(select(sent_t))).all())
        assert result is CallbackResult.DELIVERED
        assert sender.rounds == []
        assert sends == 1
    finally:
        await svc.close()
        await db.dispose()


async def test_replaced_linger_does_not_cancel_newer_schedule() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        str(chat),
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    newer: list[str] = []

    class ReplaceDuringRun:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            key = await tx.send("hey")
            await tx.sent(key, "m1")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=now,
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="m1",
                            content="hey",
                            chat_id=round.chat_id,
                            sent_at=now,
                        )
                    ],
                )
            )
            newer.append(
                await sch.schedule_linger(
                    str(chat),
                    fire_at=now + timedelta(hours=1),
                    payload={
                        "platform": chat.platform,
                        "scope": chat.scope.value,
                        "native_id": chat.native_id,
                        "actor": "u1",
                    },
                )
            )

    svc, _ = service(
        ReplaceDuringRun(),
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 0.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == newer[0]))
            ).scalar_one()
            old_state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
        assert old_state == "cancelled"
        assert state == "pending"
    finally:
        await svc.close()
        await db.dispose()


async def test_owner_lost_before_memory_recovery_skips_writes() -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import select

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage import claims as claim_cfg
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t
    from dxkuma_agent.storage.tables import fact as fact_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    cb_id = await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    old_token = await calls.claim(cb_id, now=now)
    assert old_token is not None
    payload = CommitPayload(
        events=[
            EventEntry(
                participants=["u1"],
                description="from-old-owner",
                occurred_at=now,
            )
        ]
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        cb_id,
        chat_id=chat_id,
        outcome="memory_failed",
        round_id="round-old",
        payload=payload_to_json(payload),
        senders=[["u1", "u"]],
        profiles=[
            {
                "user_id": "u1",
                "key": "food",
                "value": "apple",
                "chat_id": chat_id,
                "round_id": "round-old",
                "sensitivity": "normal",
                "category": None,
            }
        ],
        pending_outcome="silent",
    )
    async with db.session() as s:
        await s.execute(
            cb_t.update()
            .where(cb_t.c.id == cb_id)
            .values(claimed_at=now - timedelta(seconds=CLAIM_LEASE_SECONDS + 1))
        )
    new_token = await calls.claim(cb_id, now=now)
    assert new_token is not None and new_token != old_token
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    token_var = claim_cfg.current_claim.set((cb_id, old_token))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
    finally:
        claim_cfg.current_claim.reset(token_var)
        await svc.close()
    async with db.session() as s:
        events = len((await s.execute(select(event_t))).all())
        facts = len((await s.execute(select(fact_t))).all())
    completion = await outcomes.get(cb_id)
    assert result is CallbackResult.FAILED
    assert events == 0
    assert facts == 0
    assert completion is not None and completion.outcome == "memory_failed"
    await db.dispose()


async def test_stale_compensation_does_not_overwrite_newer_completion(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database(f"sqlite+aiosqlite:///{(tmp_path / 't02.db').as_posix()}")
    await db.create_all()
    interleaved = [False]

    async def fail_write(*args, **kwargs) -> None:
        raise RuntimeError("db down")

    original_stage = SqlJobOutcomes.stage

    async def stage_then_interleave(self, *args, **kwargs) -> bool:
        staged = await original_stage(self, *args, **kwargs)
        if staged and not interleaved[0]:
            interleaved[0] = True
            await SqlJobOutcomes(db).record(
                "job-t02",
                chat_id=str(event().chat),
                outcome="interrupted",
                round_id="round-b",
                observed_at=datetime.now(UTC),
            )
        return staged

    monkeypatch.setattr(service_mod, "write_commit", fail_write)
    monkeypatch.setattr(SqlJobOutcomes, "stage", stage_then_interleave)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(event().chat, "结果", job_id="job-t02")
        completion = await SqlJobOutcomes(db).get("job-t02")
        assert result is CallbackResult.FAILED
        assert completion is not None
        assert completion.outcome == "interrupted"
        assert completion.round_id == "round-b"
        assert completion.pending_outcome is None
    finally:
        await svc.close()
        await db.dispose()


async def test_rebuilt_service_recovers_double_write_failure(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    faults = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)

    class CountingCommitter(Committer):
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, *args, **kwargs) -> None:
            self.calls += 1
            await super().execute(*args, **kwargs)

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 't09.db').as_posix()}"
    db1 = Database(dsn)
    await db1.create_all()
    first_exec = CountingCommitter()
    svc1, _ = service(first_exec, db=db1, sent_log=SqlSentLog(db1))
    chat = event().chat
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="job-t09")
        assert first is CallbackResult.FAILED
    finally:
        await svc1.close()
        await db1.dispose()

    db2 = Database(dsn)
    await db2.create_all()
    second_exec = CountingCommitter()
    svc2, _ = service(second_exec, db=db2, sent_log=SqlSentLog(db2))
    try:
        still_failing = await svc2.callback_tick(chat, "结果", job_id="job-t09")
        assert still_failing is CallbackResult.FAILED
        assert second_exec.calls == 0
        faults[0] = False
        recovered = await svc2.callback_tick(chat, "结果", job_id="job-t09")
        async with db2.session() as s:
            events = len((await s.execute(select(event_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        completion = await SqlJobOutcomes(db2).get("job-t09")
        assert recovered is CallbackResult.DELIVERED
        assert second_exec.calls == 0
        assert events == 1
        assert sends == 1
        assert completion is not None and completion.outcome == "sent"
    finally:
        await svc2.close()
        await db2.dispose()


async def test_silent_double_write_failure_does_not_rerun_executor(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    faults = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)

    class CountingSilent:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 't10.db').as_posix()}"
    db1 = Database(dsn)
    await db1.create_all()
    exec1 = CountingSilent()
    svc1, _ = service(exec1, db=db1, sent_log=SqlSentLog(db1))
    chat = event().chat
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="job-t10")
        second = await svc1.callback_tick(chat, "结果", job_id="job-t10")
        assert first is CallbackResult.FAILED
        assert second is CallbackResult.FAILED
        assert exec1.calls == 1
    finally:
        await svc1.close()
        await db1.dispose()

    db2 = Database(dsn)
    await db2.create_all()
    exec2 = CountingSilent()
    svc2, _ = service(exec2, db=db2, sent_log=SqlSentLog(db2))
    try:
        third = await svc2.callback_tick(chat, "结果", job_id="job-t10")
        assert third is CallbackResult.FAILED
        assert exec2.calls == 0
        faults[0] = False
        recovered = await svc2.callback_tick(chat, "结果", job_id="job-t10")
        async with db2.session() as s:
            events = len((await s.execute(select(event_t))).all())
        completion = await SqlJobOutcomes(db2).get("job-t10")
        assert recovered is CallbackResult.DELIVERED
        assert exec1.calls == 1 and exec2.calls == 0
        assert events == 1
        assert completion is not None and completion.outcome == "silent"
    finally:
        await svc2.close()
        await db2.dispose()


async def test_legacy_job_record_ignores_ordinary_sent_and_delivers() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await calls.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    legacy_key = idempotency_key(chat_id, job_id, 4)
    await sent_log.reserve(
        legacy_key, round_id="old-round", chat_id=chat_id, content="结果"
    )
    await sent_log.commit(legacy_key, "old-out")
    ordinary_key = idempotency_key(chat_id, "normal-round", 0)
    await sent_log.reserve(
        ordinary_key, round_id="normal-round", chat_id=chat_id, content="普通"
    )
    await sent_log.commit(ordinary_key, "normal-out")
    svc, _ = service(sender, db=db, sent_log=sent_log)
    audit = MemoryAudit()
    try:
        for i in range(3):
            await scan(
                calls,
                svc.callback_tick,
                audit,
                now=now + timedelta(seconds=i),
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=0,
            )
        async with db.session() as s:
            row = (await s.execute(select(cb_t.c.state, cb_t.c.attempts))).one()
        assert sender.rounds == []
        assert row[0] == "delivered" and row[1] == 0
        assert [r["kind"] for r in audit.rows].count("callback_dead") == 0
    finally:
        await svc.close()
        await db.dispose()


async def test_legacy_memory_failed_without_pending_outcome_not_silent() -> None:
    from datetime import UTC

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-memory-failed"
    payload = CommitPayload(
        events=[
            EventEntry(
                participants=["u1"],
                description="legacy interrupted",
                occurred_at=datetime.now(UTC),
            )
        ]
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="memory_failed",
        round_id="old-round",
        payload=payload_to_json(payload),
        senders=[["u1", "u"]],
        profiles=[],
        pending_outcome=None,
    )
    sender = JobSender()
    svc, _ = service(sender, db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        completion = await outcomes.get(job_id)
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
        assert result is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "uncertain"
        assert events == 1
    finally:
        await svc.close()
        await db.dispose()


async def test_legacy_sent_above_old_index_boundary_is_recognized() -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-boundary"
    for index in (16383, 16384, 16385):
        key = idempotency_key(chat_id, job_id, index)
        await sent_log.reserve(
            key, round_id="old-round", chat_id=chat_id, content="结果"
        )
        await sent_log.commit(key, f"old-{index}")
    svc, _ = service(sender, db=db, sent_log=sent_log)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        async with db.session() as s:
            sends = len((await s.execute(select(sent_t))).all())
        assert result is CallbackResult.DELIVERED
        assert sender.rounds == []
        assert sends == 3
    finally:
        await svc.close()
        await db.dispose()


async def test_pending_recovery_cache_released_on_forget(monkeypatch) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    async def fail_write(*args, **kwargs) -> None:
        raise RuntimeError("db down")

    async def fail_record(self, *args, **kwargs) -> None:
        raise RuntimeError("db down")

    monkeypatch.setattr(service_mod, "write_commit", fail_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", fail_record)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(chat, "结果", job_id="job-forget-cache")
        assert result is CallbackResult.FAILED
        assert len(svc._pending_completions) == 1
        await forget_chat(db, FakeVectors(), str(chat))
        assert svc._pending_completions == {}
        assert svc._pending_stamps == {}
    finally:
        await svc.close()
        await db.dispose()


async def test_pending_recovery_cache_released_on_dead(monkeypatch) -> None:
    from datetime import UTC, datetime, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    async def fail_write(*args, **kwargs) -> None:
        raise RuntimeError("db down")

    async def fail_record(self, *args, **kwargs) -> None:
        raise RuntimeError("db down")

    monkeypatch.setattr(service_mod, "write_commit", fail_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", fail_record)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    chat = event().chat
    now = datetime.now(UTC)
    cb_id = await calls.add(
        str(chat), content="结果", fire_at=now - timedelta(seconds=1)
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
        assert result is CallbackResult.FAILED
        assert len(svc._pending_completions) == 1
        token = await calls.claim(cb_id, now=now)
        assert token
        attempts = await calls.retry(
            cb_id, token=token, max_attempts=1, backoff_seconds=0, now=now
        )
        assert attempts == 1
        async with db.session() as s:
            state = (
                await s.execute(select(cb_t.c.state).where(cb_t.c.id == cb_id))
            ).scalar_one()
        assert state == "dead"
        assert svc._pending_completions == {}
        assert svc._pending_stamps == {}
    finally:
        await svc.close()
        await db.dispose()


async def test_mixed_sends_semantics_consistent_across_entries(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class MixedSender:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            first = await tx.send("confirmed")
            await tx.sent(first, "m1")
            await tx.send("uncertain")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="mixed",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="m1",
                            content="confirmed",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )

    async def counts(db: Database) -> tuple[int, int]:
        async with db.session() as s:
            sends = len((await s.execute(select(sent_t))).all())
            events = len((await s.execute(select(event_t))).all())
        return sends, events

    chat = event().chat
    normal_dsn = f"sqlite+aiosqlite:///{(tmp_path / 't18-normal.db').as_posix()}"
    db = Database(normal_dsn)
    await db.create_all()
    first_exec = MixedSender()
    svc1, _ = service(first_exec, db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="mixed-normal")
        comp = await SqlJobOutcomes(db).get("mixed-normal")
        assert first is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert first_exec.calls == 1
        assert await counts(db) == (2, 1)
    finally:
        await svc1.close()
        await db.dispose()

    db2 = Database(normal_dsn)
    await db2.create_all()
    restarted_exec = MixedSender()
    svc2, _ = service(restarted_exec, db=db2, sent_log=SqlSentLog(db2))
    try:
        restarted = await svc2.callback_tick(chat, "结果", job_id="mixed-normal")
        comp = await SqlJobOutcomes(db2).get("mixed-normal")
        assert restarted is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert restarted_exec.calls == 0
        assert await counts(db2) == (2, 1)
    finally:
        await svc2.close()
        await db2.dispose()

    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    faults = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    mem_dsn = f"sqlite+aiosqlite:///{(tmp_path / 't18-memory.db').as_posix()}"
    mdb = Database(mem_dsn)
    await mdb.create_all()
    mem_exec = MixedSender()
    svc3, _ = service(mem_exec, db=mdb, sent_log=SqlSentLog(mdb))
    try:
        failed_result = await svc3.callback_tick(chat, "结果", job_id="mixed-memory")
        assert failed_result is CallbackResult.FAILED
        assert mem_exec.calls == 1
    finally:
        await svc3.close()
        await mdb.dispose()

    mdb2 = Database(mem_dsn)
    await mdb2.create_all()
    restarted_mem_exec = MixedSender()
    svc4, _ = service(restarted_mem_exec, db=mdb2, sent_log=SqlSentLog(mdb2))
    try:
        faults[0] = False
        recovered = await svc4.callback_tick(chat, "结果", job_id="mixed-memory")
        comp = await SqlJobOutcomes(mdb2).get("mixed-memory")
        assert recovered is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert mem_exec.calls == 1 and restarted_mem_exec.calls == 0
        assert await counts(mdb2) == (2, 1)
    finally:
        await svc4.close()
        await mdb2.dispose()


async def test_stale_stage_keeps_new_owner_pending_outcome(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage import claims as claim_cfg
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database(f"sqlite+aiosqlite:///{(tmp_path / 'r6-t03.db').as_posix()}")
    await db.create_all()
    calls = SqlCallbacks(db)
    outcomes = SqlJobOutcomes(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    cb_id = await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    old_token = await calls.claim(cb_id, now=now)
    assert old_token is not None
    payload = CommitPayload(
        events=[
            EventEntry(
                participants=["u1"],
                description="old-owner",
                occurred_at=now,
            )
        ]
    )
    original_stage = SqlJobOutcomes.stage

    async def racing_stage(self, job_id, *args, **kwargs):
        async with db.session() as s:
            await s.execute(
                cb_t.update()
                .where(cb_t.c.id == cb_id)
                .values(claimed_at=now - timedelta(seconds=CLAIM_LEASE_SECONDS + 1))
            )
        new_token = await calls.claim(cb_id, now=now + timedelta(seconds=1))
        assert new_token is not None and new_token != old_token
        await original_stage(
            self,
            job_id,
            chat_id=chat_id,
            round_id="round-b",
            pending_outcome="interrupted",
            payload=payload_to_json(payload),
            senders=[["u1", "u"]],
            profiles=[],
        )
        return await original_stage(self, job_id, *args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "stage", racing_stage)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    token_var = claim_cfg.current_claim.set((cb_id, old_token))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
    finally:
        claim_cfg.current_claim.reset(token_var)
        await svc.close()
    completion = await outcomes.get(cb_id)
    assert result is CallbackResult.FAILED
    assert completion is not None
    assert completion.round_id == "round-b"
    assert completion.outcome == "pending"
    await db.dispose()


async def test_sqlite_stage_guard_race_keeps_new_owner_pending(tmp_path) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t01.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    calls_b = SqlCallbacks(db_b)
    outcomes_a = SqlJobOutcomes(db_a)
    outcomes_b = SqlJobOutcomes(db_b)
    chat_id = str(event().chat)
    now = datetime.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    old_token = await calls_a.claim(cb_id, now=now)
    assert old_token is not None
    payload_b = CommitPayload(
        events=[
            EventEntry(participants=["u1"], description="new-owner", occurred_at=now)
        ]
    )
    raced = [False]

    async def racing_guard(session) -> bool:
        ok = await calls_a.owned(cb_id, old_token, session=session)
        if ok and not raced[0]:
            raced[0] = True
            new_token = await calls_b.claim(
                cb_id, now=now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
            )
            assert new_token is not None and new_token != old_token
            assert await outcomes_b.stage(
                cb_id,
                chat_id=chat_id,
                round_id="round-b",
                pending_outcome="interrupted",
                payload=payload_to_json(payload_b),
            )
        return ok

    try:
        staged = await outcomes_a.stage(
            cb_id,
            chat_id=chat_id,
            round_id="round-a",
            pending_outcome="silent",
            guard=racing_guard,
        )
        completion = await outcomes_a.get(cb_id)
    finally:
        await db_a.dispose()
        await db_b.dispose()
    assert staged is False
    assert completion is not None
    assert completion.round_id == "round-b"
    assert completion.outcome == "pending"
    assert completion.pending_outcome == "interrupted"


async def test_sqlite_record_guard_race_does_not_overwrite_new_pending(
    tmp_path,
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t02.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    calls_b = SqlCallbacks(db_b)
    outcomes_a = SqlJobOutcomes(db_a)
    outcomes_b = SqlJobOutcomes(db_b)
    chat_id = str(event().chat)
    now = datetime.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    old_token = await calls_a.claim(cb_id, now=now)
    assert old_token is not None
    payload_b = CommitPayload(
        events=[
            EventEntry(participants=["u1"], description="new-owner", occurred_at=now)
        ]
    )
    raced = [False]

    async def racing_guard(session) -> bool:
        ok = await calls_a.owned(cb_id, old_token, session=session)
        if ok and not raced[0]:
            raced[0] = True
            new_token = await calls_b.claim(
                cb_id, now=now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
            )
            assert new_token is not None and new_token != old_token
            assert await outcomes_b.stage(
                cb_id,
                chat_id=chat_id,
                round_id="round-b",
                pending_outcome="interrupted",
                payload=payload_to_json(payload_b),
            )
        return ok

    try:
        applied = await outcomes_a.record(
            cb_id,
            chat_id=chat_id,
            outcome="silent",
            round_id="round-a",
            guard=racing_guard,
        )
        completion = await outcomes_a.get(cb_id)
    finally:
        await db_a.dispose()
        await db_b.dispose()
    assert applied is False
    assert completion is not None
    assert completion.round_id == "round-b"
    assert completion.outcome == "pending"


async def test_sqlite_discard_guard_race_keeps_new_owner_pending(tmp_path) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t02b.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    calls_b = SqlCallbacks(db_b)
    outcomes_a = SqlJobOutcomes(db_a)
    outcomes_b = SqlJobOutcomes(db_b)
    chat_id = str(event().chat)
    now = datetime.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    old_token = await calls_a.claim(cb_id, now=now)
    assert old_token is not None
    payload_b = CommitPayload(
        events=[
            EventEntry(participants=["u1"], description="new-owner", occurred_at=now)
        ]
    )
    raced = [False]

    async def racing_guard(session) -> bool:
        ok = await calls_a.owned(cb_id, old_token, session=session)
        if ok and not raced[0]:
            raced[0] = True
            new_token = await calls_b.claim(
                cb_id, now=now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
            )
            assert new_token is not None and new_token != old_token
            assert await outcomes_b.stage(
                cb_id,
                chat_id=chat_id,
                round_id="round-b",
                pending_outcome="interrupted",
                payload=payload_to_json(payload_b),
            )
        return ok

    try:
        removed = await outcomes_a.discard_pending(
            cb_id, round_id="round-b", guard=racing_guard
        )
        completion = await outcomes_a.get(cb_id)
    finally:
        await db_a.dispose()
        await db_b.dispose()
    assert removed is False
    assert completion is not None
    assert completion.round_id == "round-b"
    assert completion.outcome == "pending"


async def test_stale_owner_stage_error_does_not_journal_pending(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage import claims as claim_cfg
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.claims import CLAIM_LEASE_SECONDS
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as callback_t
    from dxkuma_agent.storage.tables import event as event_t

    class CountingSilent:
        def __init__(
            self,
            description: str,
            *,
            child_calls: SqlCallbacks | None = None,
            chat_id: str | None = None,
        ) -> None:
            self.description = description
            self.child_calls = child_calls
            self.chat_id = chat_id
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            if self.child_calls is not None and self.chat_id is not None:
                await self.child_calls.add(self.chat_id, content="child")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description=self.description,
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t03.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    calls_b = SqlCallbacks(db_b)
    outcomes = SqlJobOutcomes(db_a)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    old_token = await calls_a.claim(cb_id, now=now)
    assert old_token is not None
    raced = [False]
    new_tokens: list[str] = []
    original_stage = SqlJobOutcomes.stage

    async def racing_stage(self, job_id, *args, **kwargs) -> bool:
        if not raced[0]:
            raced[0] = True
            new_token = await calls_b.claim(
                cb_id, now=now + timedelta(seconds=CLAIM_LEASE_SECONDS + 1)
            )
            assert new_token is not None and new_token != old_token
            new_tokens.append(new_token)
            raise RuntimeError("stage failed")
        return await original_stage(self, job_id, *args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "stage", racing_stage)
    exec_a = CountingSilent("from-a", child_calls=calls_a, chat_id=chat_id)
    svc_a, _ = service(exec_a, db=db_a, sent_log=SqlSentLog(db_a))
    old_var = claim_cfg.current_claim.set((cb_id, old_token))
    new_var = None
    try:
        result_a = await svc_a.callback_tick(chat, "结果", job_id=cb_id)
        new_var = claim_cfg.current_claim.set((cb_id, new_tokens[0]))
        assert await outcomes.journaled_pending(cb_id) is None
        exec_b = CountingSilent("from-b")
        svc_b, _ = service(exec_b, db=db_a, sent_log=SqlSentLog(db_a))
        try:
            result_b = await svc_b.callback_tick(chat, "结果", job_id=cb_id)
        finally:
            await svc_b.close()
        completion = await outcomes.get(cb_id)
        started_after_loss = await outcomes.started(cb_id)
        async with db_a.session() as s:
            descriptions = [
                row[0] for row in (await s.execute(select(event_t.c.description))).all()
            ]
            child_callbacks = [
                row[0]
                for row in (
                    await s.execute(
                        select(callback_t.c.payload).where(
                            callback_t.c.payload["content"].as_string() == "child"
                        )
                    )
                ).all()
            ]
    finally:
        if new_var is not None:
            claim_cfg.current_claim.reset(new_var)
        claim_cfg.current_claim.reset(old_var)
        await svc_a.close()
        await db_a.dispose()
        await db_b.dispose()
    assert result_a is CallbackResult.FAILED
    assert result_b is CallbackResult.FAILED
    assert started_after_loss is not None
    assert exec_a.calls == 1 and exec_b.calls == 0
    assert completion is None
    assert descriptions == []
    assert len(child_callbacks) == 1


async def test_forget_during_stage_failure_does_not_write_journal(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, datetime, timedelta

    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage import claims as claim_cfg
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import JOURNAL_KIND, SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import audit as audit_t

    original_stage = SqlJobOutcomes.stage
    chat = event().chat

    async def stage_then_forget(self, job_id, *args, **kwargs) -> bool:
        await forget_chat(self._db, FakeVectors(), str(chat))
        raise RuntimeError("stage failed")

    monkeypatch.setattr(SqlJobOutcomes, "stage", stage_then_forget)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t04.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    calls = SqlCallbacks(db)
    now = datetime.now(UTC)
    cb_id = await calls.add(
        str(chat), content="结果", fire_at=now - timedelta(seconds=1)
    )
    old_token = await calls.claim(cb_id, now=now)
    assert old_token is not None
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    token_var = claim_cfg.current_claim.set((cb_id, old_token))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
        async with db.session() as s:
            kinds = list((await s.execute(select(audit_t.c.kind))).scalars().all())
    finally:
        claim_cfg.current_claim.reset(token_var)
        await svc.close()
        monkeypatch.setattr(SqlJobOutcomes, "stage", original_stage)
        await db.dispose()
    assert result is CallbackResult.FAILED
    assert JOURNAL_KIND not in kinds
    assert kinds == []


async def test_stage_guard_rejects_non_owner_round_advance() -> None:
    import inspect
    from datetime import UTC, datetime

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    outcomes = SqlJobOutcomes(db)
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[
            EventEntry(participants=["u1"], description="new-owner", occurred_at=now)
        ]
    )

    async def stale_guard(_session) -> bool:
        return False

    try:
        await outcomes.stage(
            "job-t04",
            chat_id="onebot12:private:1",
            round_id="round-b",
            pending_outcome="interrupted",
            payload=payload_to_json(payload),
        )
        if "guard" in inspect.signature(outcomes.stage).parameters:
            await outcomes.stage(
                "job-t04",
                chat_id="onebot12:private:1",
                round_id="round-a",
                pending_outcome="silent",
                payload=payload_to_json(payload),
                guard=stale_guard,
            )
        else:
            await outcomes.stage(
                "job-t04",
                chat_id="onebot12:private:1",
                round_id="round-a",
                pending_outcome="silent",
                payload=payload_to_json(payload),
            )
        completion = await outcomes.get("job-t04")
    finally:
        await db.dispose()
    assert completion is not None
    assert completion.round_id == "round-b"
    assert completion.outcome == "pending"


async def test_send_failed_commit_records_completion_and_does_not_replay() -> None:
    from datetime import UTC, datetime

    from dxkuma_agent.memory.commit import Sensitivity
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import fact as fact_t

    class SendFailedCommit:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            key = await tx.send("hi")
            await tx.send_failed(key, reason="platform down")
            tx.queue_profile(
                user_id="u1",
                key="food",
                value="apple",
                chat_id=round.chat_id,
                round_id=round.id,
                sensitivity=Sensitivity.NORMAL,
                category=None,
            )
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="send failed but committed",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sender = SendFailedCommit()
    svc, _ = service(sender, db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc.callback_tick(event().chat, "结果", job_id="job-send-failed")
        second = await svc.callback_tick(event().chat, "结果", job_id="job-send-failed")
        completion = await SqlJobOutcomes(db).get("job-send-failed")
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            facts = len((await s.execute(select(fact_t))).all())
        assert first is CallbackResult.FAILED
        assert second is CallbackResult.FAILED
        assert sender.calls == 1
        assert events == 1
        assert facts == 1
        assert completion is not None
        assert completion.outcome == "send_failed"
    finally:
        await svc.close()
        await db.dispose()


async def test_ordinary_high_index_legacy_sent_does_not_block_fresh_callback() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    key = idempotency_key(chat_id, "ordinary", 5)
    await sent_log.reserve(key, round_id="ordinary", chat_id=chat_id, content="普通")
    await sent_log.commit(key, "ordinary-out")
    await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    svc, audit = service(sender, db=db, sent_log=sent_log)
    try:
        for i in range(3):
            await scan(
                calls,
                svc.callback_tick,
                audit,
                now=now + timedelta(seconds=i),
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=0,
            )
        async with db.session() as s:
            row = (await s.execute(select(cb_t.c.state, cb_t.c.attempts))).one()
        assert len(sender.rounds) == 1
        assert row[0] == "delivered" and row[1] == 0
    finally:
        await svc.close()
        await db.dispose()


async def test_other_job_legacy_sent_does_not_block_fresh_callback() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import scan
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import callback as cb_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    calls = SqlCallbacks(db)
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    key = idempotency_key(chat_id, "other-job", 0)
    await sent_log.reserve(
        key, round_id="other-round", chat_id=chat_id, content="旧作业"
    )
    await sent_log.commit(key, "other-out")
    await calls.add(chat_id, content="结果", fire_at=now - timedelta(seconds=1))
    svc, audit = service(sender, db=db, sent_log=sent_log)
    try:
        for i in range(3):
            await scan(
                calls,
                svc.callback_tick,
                audit,
                now=now + timedelta(seconds=i),
                is_busy=lambda _c: False,
                max_attempts=3,
                backoff_seconds=0,
            )
        async with db.session() as s:
            row = (await s.execute(select(cb_t.c.state, cb_t.c.attempts))).one()
        assert len(sender.rounds) == 1
        assert row[0] == "delivered" and row[1] == 0
    finally:
        await svc.close()
        await db.dispose()


async def test_legacy_send_scan_yields_to_event_loop(monkeypatch) -> None:
    import asyncio

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.memory.sent_log import idempotency_key

    monkeypatch.setattr(service_mod, "LEGACY_INDEX_SEARCH_CAP", 32768)
    sent_log = InMemorySentLog()
    chat_id = str(event().chat)
    key = idempotency_key(chat_id, "other-job", 0)
    await sent_log.reserve(
        key, round_id="other-round", chat_id=chat_id, content="旧作业"
    )
    await sent_log.commit(key, "other-out")
    svc, _ = service(JobSender(), sent_log=sent_log)
    done = asyncio.Event()
    stops = 0

    async def watcher() -> None:
        nonlocal stops
        while not done.is_set():
            stops += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(watcher())
    try:
        state = await svc._job_send_state(chat_id, "fresh-job")
    finally:
        done.set()
        await task
        await svc.close()
    assert state is None
    assert stops >= 16


async def test_legacy_send_preprocessing_yields_to_event_loop(monkeypatch) -> None:
    import asyncio

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.memory.sent_log import idempotency_key

    monkeypatch.setattr(service_mod, "LEGACY_INDEX_SEARCH_CAP", 1)
    sent_log = InMemorySentLog()
    chat_id = str(event().chat)
    for i in range(5000):
        key = idempotency_key(chat_id, f"other-{i}", 0)
        await sent_log.reserve(
            key, round_id=f"other-round-{i}", chat_id=chat_id, content="旧作业"
        )
        await sent_log.commit(key, f"out-{i}")
    svc, _ = service(JobSender(), sent_log=sent_log)
    done = asyncio.Event()
    stops = 0

    async def watcher() -> None:
        nonlocal stops
        while not done.is_set():
            stops += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(watcher())
    try:
        state = await svc._job_send_state(chat_id, "fresh-job")
    finally:
        done.set()
        await task
        await svc.close()
    assert state is None
    assert stops >= 4


async def test_legacy_preprocessing_yields_across_concurrent_jobs(
    monkeypatch,
) -> None:
    import asyncio

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.memory.sent_log import idempotency_key

    monkeypatch.setattr(service_mod, "LEGACY_INDEX_SEARCH_CAP", 1)
    sent_log = InMemorySentLog()
    chat_id = str(event().chat)
    for i in range(10000):
        key = idempotency_key(chat_id, f"other-{i}", 0)
        await sent_log.reserve(
            key, round_id=f"other-round-{i}", chat_id=chat_id, content="旧作业"
        )
        await sent_log.commit(key, f"out-{i}")
    svc, _ = service(JobSender(), sent_log=sent_log)
    done = asyncio.Event()
    beats = 0

    async def heartbeat() -> None:
        nonlocal beats
        while not done.is_set():
            beats += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(heartbeat())
    try:
        states = await asyncio.gather(
            *(svc._job_send_state(chat_id, f"fresh-{i}") for i in range(3))
        )
    finally:
        done.set()
        await task
        await svc.close()
    assert states == [None, None, None]
    assert beats >= 10


async def test_legacy_memory_failed_with_confirmed_send_is_uncertain() -> None:
    from datetime import UTC

    from dxkuma_agent.memory.commit import payload_to_json
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-memory-failed-sent"
    now = datetime.now(UTC)
    key = idempotency_key(chat_id, job_id, 0)
    sent_log = SqlSentLog(db)
    await sent_log.reserve(
        key, round_id="old-round", chat_id=chat_id, content="结果", job_id=job_id
    )
    await sent_log.commit(key, "old-out")
    payload = CommitPayload(
        events=[
            EventEntry(
                participants=["u1"],
                description="legacy interrupted after send",
                occurred_at=now,
            )
        ]
    )
    outcomes = SqlJobOutcomes(db)
    await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="memory_failed",
        round_id="old-round",
        payload=payload_to_json(payload),
        senders=[["u1", "u"]],
        profiles=[],
        pending_outcome=None,
    )
    svc, _ = service(JobSender(), db=db, sent_log=sent_log)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        completion = await outcomes.get(job_id)
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
        assert result is CallbackResult.FAILED
        assert completion is not None and completion.outcome == "uncertain"
        assert events == 1
    finally:
        await svc.close()
        await db.dispose()


async def test_mixed_sends_with_sdk_interrupt_stays_uncertain_across_entries(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class MixedInterrupt:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            first = await tx.send("confirmed")
            await tx.sent(first, "m1")
            await tx.send("uncertain")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="mixed interrupted",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="m1",
                            content="confirmed",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )
            raise RuntimeError("sdk interrupted")

    async def counts(db: Database) -> tuple[int, int]:
        async with db.session() as s:
            sends = len((await s.execute(select(sent_t))).all())
            events = len((await s.execute(select(event_t))).all())
        return sends, events

    chat = event().chat
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t18.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    first_exec = MixedInterrupt()
    svc1, _ = service(first_exec, db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="mixed-interrupt")
        comp = await SqlJobOutcomes(db).get("mixed-interrupt")
        assert first is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert first_exec.calls == 1
        assert await counts(db) == (2, 1)
    finally:
        await svc1.close()
        await db.dispose()

    db2 = Database(dsn)
    await db2.create_all()
    restarted_exec = MixedInterrupt()
    svc2, _ = service(restarted_exec, db=db2, sent_log=SqlSentLog(db2))
    try:
        restarted = await svc2.callback_tick(chat, "结果", job_id="mixed-interrupt")
        comp = await SqlJobOutcomes(db2).get("mixed-interrupt")
        assert restarted is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert restarted_exec.calls == 0
        assert await counts(db2) == (2, 1)
    finally:
        await svc2.close()
        await db2.dispose()

    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    faults = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    mem_dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t18-mem.db').as_posix()}"
    mdb = Database(mem_dsn)
    await mdb.create_all()
    mem_exec = MixedInterrupt()
    svc3, _ = service(mem_exec, db=mdb, sent_log=SqlSentLog(mdb))
    try:
        failed = await svc3.callback_tick(chat, "结果", job_id="mixed-interrupt-mem")
        assert failed is CallbackResult.FAILED
        assert mem_exec.calls == 1
    finally:
        await svc3.close()
        await mdb.dispose()

    mdb2 = Database(mem_dsn)
    await mdb2.create_all()
    restarted_mem_exec = MixedInterrupt()
    svc4, _ = service(restarted_mem_exec, db=mdb2, sent_log=SqlSentLog(mdb2))
    try:
        faults[0] = False
        recovered = await svc4.callback_tick(chat, "结果", job_id="mixed-interrupt-mem")
        comp = await SqlJobOutcomes(mdb2).get("mixed-interrupt-mem")
        assert recovered is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert mem_exec.calls == 1 and restarted_mem_exec.calls == 0
        assert await counts(mdb2) == (2, 1)
    finally:
        await svc4.close()
        await mdb2.dispose()


async def test_uncommitted_mixed_sends_with_sdk_interrupt_is_uncertain(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    class MixedNoCommit:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            first = await tx.send("confirmed")
            await tx.sent(first, "m1")
            await tx.send("uncertain")
            raise RuntimeError("sdk interrupted before commit")

    class MixedAfterCommit:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            first = await tx.send("confirmed")
            await tx.sent(first, "m2")
            await tx.send("uncertain")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="mixed",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="m2",
                            content="confirmed",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                        )
                    ],
                )
            )
            raise RuntimeError("sdk interrupted after commit")

    async def counts(db: Database) -> tuple[int, int]:
        async with db.session() as s:
            sends = len((await s.execute(select(sent_t))).all())
            events = len((await s.execute(select(event_t))).all())
        return sends, events

    chat = event().chat
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t16-pre.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    exec1 = MixedNoCommit()
    svc1, _ = service(exec1, db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="mixed-pre")
        comp = await SqlJobOutcomes(db).get("mixed-pre")
        state = await svc1._job_send_state(str(chat), "mixed-pre")
        assert first is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert state == "uncertain"
        assert exec1.calls == 1
        assert await counts(db) == (2, 1)
        async with db.session() as s:
            descriptions = (
                (await s.execute(select(event_t.c.description))).scalars().all()
            )
        assert any("confirmed" in text for text in descriptions)
    finally:
        await svc1.close()
        await db.dispose()

    db2 = Database(dsn)
    await db2.create_all()
    exec2 = MixedNoCommit()
    svc2, _ = service(exec2, db=db2, sent_log=SqlSentLog(db2))
    try:
        restarted = await svc2.callback_tick(chat, "结果", job_id="mixed-pre")
        comp = await SqlJobOutcomes(db2).get("mixed-pre")
        state = await svc2._job_send_state(str(chat), "mixed-pre")
        assert restarted is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert state == "uncertain"
        assert exec2.calls == 0
        assert await counts(db2) == (2, 1)
    finally:
        await svc2.close()
        await db2.dispose()

    original_write = service_mod.write_commit
    failed = [False]

    async def flaky_write(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    mem_dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t16-mem.db').as_posix()}"
    mdb = Database(mem_dsn)
    await mdb.create_all()
    exec3 = MixedAfterCommit()
    svc3, _ = service(exec3, db=mdb, sent_log=SqlSentLog(mdb))
    try:
        failed_call = await svc3.callback_tick(chat, "结果", job_id="mixed-post-mem")
        comp = await SqlJobOutcomes(mdb).get("mixed-post-mem")
        assert failed_call is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "memory_failed"
        assert comp.pending_outcome == "uncertain"
        assert exec3.calls == 1
    finally:
        await svc3.close()
        await mdb.dispose()

    mdb2 = Database(mem_dsn)
    await mdb2.create_all()
    exec4 = MixedAfterCommit()
    svc4, _ = service(exec4, db=mdb2, sent_log=SqlSentLog(mdb2))
    try:
        recovered = await svc4.callback_tick(chat, "结果", job_id="mixed-post-mem")
        comp = await SqlJobOutcomes(mdb2).get("mixed-post-mem")
        assert recovered is CallbackResult.FAILED
        assert comp is not None and comp.outcome == "uncertain"
        assert exec4.calls == 0
        assert await counts(mdb2) == (2, 1)
    finally:
        await svc4.close()
        await mdb2.dispose()


async def test_started_marker_prevents_replay_when_all_writes_fail(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage import job_outcomes as outcomes_mod
    from dxkuma_agent.storage.job_outcomes import JOURNAL_KIND, SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import audit as audit_t

    JOB_STARTED_KIND = getattr(
        outcomes_mod, "JOB_STARTED_KIND", "job_execution_started"
    )

    original_stage = SqlJobOutcomes.stage
    original_journal = SqlJobOutcomes.journal_pending
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    faults = [True]

    async def failing_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("stage down")
        return await original_stage(self, *args, **kwargs)

    async def failing_journal(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("journal down")
        return await original_journal(self, *args, **kwargs)

    async def failing_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("write down")
        await original_write(*args, **kwargs)

    async def failing_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("record down")
        return await original_record(self, *args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "stage", failing_stage)
    monkeypatch.setattr(SqlJobOutcomes, "journal_pending", failing_journal)
    monkeypatch.setattr(service_mod, "write_commit", failing_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", failing_record)

    class CountingSilent:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    chat = event().chat
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t18.db').as_posix()}"
    db = Database(dsn)
    await db.create_all()
    exec1 = CountingSilent()
    svc1, _ = service(exec1, db=db, sent_log=SqlSentLog(db))
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="job-all-down")
        async with db.session() as s:
            kinds = [
                row[0]
                for row in (
                    await s.execute(
                        select(audit_t.c.kind).where(
                            audit_t.c.kind.in_((JOB_STARTED_KIND, JOURNAL_KIND))
                        )
                    )
                ).all()
            ]
        assert first is CallbackResult.FAILED
        assert exec1.calls == 1
        assert kinds == [JOB_STARTED_KIND]
        assert await SqlJobOutcomes(db).get("job-all-down") is None
    finally:
        await svc1.close()
        await db.dispose()

    faults[0] = False
    db2 = Database(dsn)
    await db2.create_all()
    exec2 = CountingSilent()
    svc2, _ = service(exec2, db=db2, sent_log=SqlSentLog(db2))
    try:
        second = await svc2.callback_tick(chat, "结果", job_id="job-all-down")
        assert second is CallbackResult.FAILED
        assert exec2.calls == 0
        assert await SqlJobOutcomes(db2).get("job-all-down") is None
    finally:
        await svc2.close()
        await db2.dispose()

    marker_fail = [True]
    original_mark = SqlJobOutcomes.mark_started

    async def failing_mark(self, *args, **kwargs) -> bool:
        if marker_fail[0]:
            raise RuntimeError("marker down")
        return await original_mark(self, *args, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "mark_started", failing_mark)
    db3 = Database("sqlite+aiosqlite://")
    await db3.create_all()
    exec3 = CountingSilent()
    svc3, _ = service(exec3, db=db3, sent_log=SqlSentLog(db3))
    try:
        controlled = await svc3.callback_tick(chat, "结果", job_id="job-controlled")
        assert controlled is CallbackResult.FAILED
        assert exec3.calls == 0
        marker_fail[0] = False
        retried = await svc3.callback_tick(chat, "结果", job_id="job-controlled")
        completion = await SqlJobOutcomes(db3).get("job-controlled")
        assert retried is CallbackResult.DELIVERED
        assert exec3.calls == 1
        assert completion is not None and completion.outcome == "silent"
    finally:
        await svc3.close()
        await db3.dispose()


async def test_cleanup_keeps_active_job_legacy_evidence_at_high_indices() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat = event().chat
    chat_id = str(chat)
    for index in (255, 256, 257, 262144):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        try:
            sch = SqlSchedule(db)
            job_id = await sch.schedule_linger(
                chat_id, fire_at=now + timedelta(hours=1), payload={}
            )
            sent_log = SqlSentLog(db)
            key = idempotency_key(chat_id, job_id, index)
            await sent_log.reserve(
                key, round_id="old-round", chat_id=chat_id, content="旧作业证据"
            )
            await sent_log.commit(key, f"out-{index}")
            async with db.session() as s:
                await s.execute(
                    sent_t.update().where(sent_t.c.key == key).values(created_at=old)
                )
            svc, _ = service(JobSender(), db=db, sent_log=sent_log)
            try:
                before = await svc._job_send_state(chat_id, job_id)
                await cleanup(db, FakeVectors(), days=30)
                after = await svc._job_send_state(chat_id, job_id)
                async with db.session() as s:
                    remaining = (
                        await s.execute(select(sent_t.c.key).where(sent_t.c.key == key))
                    ).scalar_one_or_none()
            finally:
                await svc.close()
            assert before == "sent", f"index={index}"
            assert remaining == key, f"index={index}"
            assert after == "sent", f"index={index}"
        finally:
            await db.dispose()


async def test_cleanup_handles_many_active_jobs_without_parameter_overflow() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    jobs = [
        {
            "id": f"job-{i}",
            "kind": "linger",
            "chat_id": f"chat-{i}",
            "fire_at": now + timedelta(hours=1),
            "payload": {},
            "state": "pending",
            "attempts": 0,
        }
        for i in range(1000)
    ]
    evidence_key = idempotency_key("chat-0", "job-0", 256)
    ordinary_key = idempotency_key("chat-0", "ordinary", 0)
    async with db.session() as s:
        await s.execute(job_t.insert(), jobs)
        await s.execute(
            sent_t.insert(),
            [
                {
                    "key": evidence_key,
                    "round_id": "old-round",
                    "chat_id": "chat-0",
                    "job_id": None,
                    "message_id": "out-0",
                    "delivered": True,
                    "content": "作业证据",
                    "expects_reply": False,
                    "recalled": False,
                    "edit_count": 0,
                    "created_at": old,
                },
                {
                    "key": ordinary_key,
                    "round_id": "ordinary",
                    "chat_id": "chat-0",
                    "job_id": None,
                    "message_id": "out-1",
                    "delivered": True,
                    "content": "普通旧发送",
                    "expects_reply": False,
                    "recalled": False,
                    "edit_count": 0,
                    "created_at": old,
                },
            ],
        )
    try:
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            keys = [r[0] for r in (await s.execute(select(sent_t.c.key))).all()]
            job_count = len((await s.execute(select(job_t.c.id))).all())
    finally:
        await db.dispose()
    assert keys == [evidence_key]
    assert job_count == 1000


async def test_legacy_send_mixed_rounds_for_same_job_is_uncertain() -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-mixed-rounds"
    first = idempotency_key(chat_id, job_id, 0)
    second = idempotency_key(chat_id, job_id, 1)
    await sent_log.reserve(first, round_id="round-1", chat_id=chat_id, content="已确认")
    await sent_log.commit(first, "out-1")
    await sent_log.reserve(
        second, round_id="round-2", chat_id=chat_id, content="未确认"
    )
    svc, _ = service(sender, db=db, sent_log=sent_log)
    try:
        state = await svc._job_send_state(chat_id, job_id)
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert state == "uncertain"
    assert result is CallbackResult.FAILED
    assert sender.rounds == []


async def test_cleanup_removes_unrelated_legacy_sent_in_active_job_chat() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id, fire_at=now + timedelta(hours=1), payload={}
    )
    sent_log = SqlSentLog(db)
    evidence_key = idempotency_key(chat_id, job_id, 0)
    ordinary_key = idempotency_key(chat_id, "ordinary", 0)
    await sent_log.reserve(
        evidence_key, round_id="old-job-round", chat_id=chat_id, content="作业证据"
    )
    await sent_log.commit(evidence_key, "job-out")
    await sent_log.reserve(
        ordinary_key, round_id="ordinary", chat_id=chat_id, content="普通旧发送"
    )
    await sent_log.commit(ordinary_key, "ordinary-out")
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(sent_t.update().values(created_at=old))
    try:
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            remaining = list(
                (
                    await s.execute(
                        select(sent_t.c.key, sent_t.c.content).order_by(sent_t.c.key)
                    )
                ).all()
            )
    finally:
        await db.dispose()
    assert remaining == [(evidence_key, "作业证据")]


async def test_pending_cache_invalidated_by_other_database_forget(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    faults = [True]
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t17-forget.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    chat = event().chat
    job_id = "job-cross-forget"
    svc, _ = service(Committer(), db=db_a, sent_log=SqlSentLog(db_a))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        assert result is CallbackResult.FAILED
        assert job_id in svc._pending_completions
        await forget_chat(db_b, FakeVectors(), str(chat))
        assert job_id not in svc._pending_completions
        faults[0] = False
        assert await svc._load_completion(job_id) is None
        assert await SqlJobOutcomes(db_a).get(job_id) is None
    finally:
        await svc.close()
        await db_a.dispose()
        await db_b.dispose()


async def test_pending_cache_invalidated_by_other_process_forget(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    faults = [True]
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t14.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    chat = event().chat
    job_id = "job-cross-process-forget"
    svc, _ = service(Committer(), db=db_a, sent_log=SqlSentLog(db_a))
    try:
        if svc._remove_forget_listener is not None:
            svc._remove_forget_listener()
            svc._remove_forget_listener = None
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        assert result is CallbackResult.FAILED
        assert job_id in svc._pending_completions
        await forget_chat(db_b, FakeVectors(), str(chat))
        assert job_id in svc._pending_completions
        faults[0] = False
        assert await svc._load_completion(job_id) is None
        assert await SqlJobOutcomes(db_a).get(job_id) is None
        assert job_id not in svc._pending_completions
    finally:
        await svc.close()
        await db_a.dispose()
        await db_b.dispose()


async def test_pending_cache_invalidated_by_other_process_dead(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, timedelta
    from datetime import datetime as dt

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    faults = [True]
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r7-t14-dead.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    chat = event().chat
    chat_id = str(chat)
    now = dt.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    svc, _ = service(Committer(), db=db_a, sent_log=SqlSentLog(db_a))
    try:
        if svc._remove_job_listener is not None:
            svc._remove_job_listener()
            svc._remove_job_listener = None
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
        assert result is CallbackResult.FAILED
        assert cb_id in svc._pending_completions
        calls_b = SqlCallbacks(db_b)
        token = await calls_b.claim(cb_id, now=now)
        assert token
        assert (
            await calls_b.retry(
                cb_id, token=token, max_attempts=1, backoff_seconds=0, now=now
            )
            == 1
        )
        assert cb_id in svc._pending_completions
        faults[0] = False
        assert await svc._load_completion(cb_id) is None
        assert await SqlJobOutcomes(db_a).get(cb_id) is None
        assert cb_id not in svc._pending_completions
    finally:
        await svc.close()
        await db_a.dispose()
        await db_b.dispose()


async def test_terminal_callback_states_skip_pending_journal() -> None:
    from datetime import UTC, timedelta
    from datetime import datetime as dt

    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    chat = event().chat
    chat_id = str(chat)
    now = dt.now(UTC)
    for state in ("delivered", "dead", "cancelled"):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        calls = SqlCallbacks(db)
        cb_id = await calls.add(
            chat_id, content="结果", fire_at=now - timedelta(seconds=1)
        )
        if state == "delivered":
            token = await calls.claim(cb_id, now=now)
            assert token is not None
            assert await calls.done(cb_id, token=token)
        elif state == "dead":
            token = await calls.claim(cb_id, now=now)
            assert token is not None
            assert (
                await calls.retry(
                    cb_id, token=token, max_attempts=1, backoff_seconds=0, now=now
                )
                == 1
            )
        else:
            assert await calls.cancel(cb_id)
        assert await calls.state(cb_id) == state
        await SqlJobOutcomes(db).journal_pending(
            cb_id,
            chat_id=chat_id,
            round_id="old-round",
            pending_outcome="silent",
            payload=None,
        )
        svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
        try:
            completion = await svc._load_completion(cb_id)
        finally:
            await svc.close()
            await db.dispose()
        assert completion is None, state


async def test_pending_cache_invalidated_by_other_database_dead(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, datetime, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    faults = [True]
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t17-dead.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    calls_a = SqlCallbacks(db_a)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    cb_id = await calls_a.add(
        chat_id, content="结果", fire_at=now - timedelta(seconds=1)
    )
    svc, _ = service(Committer(), db=db_a, sent_log=SqlSentLog(db_a))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=cb_id)
        assert result is CallbackResult.FAILED
        assert cb_id in svc._pending_completions
        calls_b = SqlCallbacks(db_b)
        token = await calls_b.claim(cb_id, now=now)
        assert token
        assert (
            await calls_b.retry(
                cb_id, token=token, max_attempts=1, backoff_seconds=0, now=now
            )
            == 1
        )
        assert cb_id not in svc._pending_completions
        faults[0] = False
        assert await svc._load_completion(cb_id) is None
        assert await SqlJobOutcomes(db_a).get(cb_id) is None
        assert cb_id not in svc._pending_completions
    finally:
        await svc.close()
        await db_a.dispose()
        await db_b.dispose()


async def test_rebuilt_service_recovers_when_stage_and_commit_and_record_fail(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage
    faults = [True]

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)

    class CountingSilent:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            self.calls += 1
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(),
                        )
                    ]
                )
            )

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r6-t09.db').as_posix()}"
    db1 = Database(dsn)
    await db1.create_all()
    exec1 = CountingSilent()
    svc1, _ = service(exec1, db=db1, sent_log=SqlSentLog(db1))
    chat = event().chat
    try:
        first = await svc1.callback_tick(chat, "结果", job_id="job-t09-journal")
        assert first is CallbackResult.FAILED
        assert exec1.calls == 1
    finally:
        await svc1.close()
        await db1.dispose()

    db2 = Database(dsn)
    await db2.create_all()
    exec2 = CountingSilent()
    svc2, _ = service(exec2, db=db2, sent_log=SqlSentLog(db2))
    try:
        faults[0] = False
        recovered = await svc2.callback_tick(chat, "结果", job_id="job-t09-journal")
        async with db2.session() as s:
            events = len((await s.execute(select(event_t))).all())
        completion = await SqlJobOutcomes(db2).get("job-t09-journal")
        assert recovered is CallbackResult.DELIVERED
        assert exec1.calls == 1 and exec2.calls == 0
        assert events == 1
        assert completion is not None and completion.outcome == "silent"
    finally:
        await svc2.close()
        await db2.dispose()


class _AsyncSelectGate:
    def __init__(self, parties: int = 2, timeout: float = 2.0) -> None:
        self._parties = parties
        self._timeout = timeout
        self._arrived = 0
        self._event = asyncio.Event()
        self.active = True

    async def arrive(self) -> None:
        self._arrived += 1
        if self._arrived >= self._parties:
            self._event.set()
            return
        await asyncio.wait_for(self._event.wait(), self._timeout)


class _GatedSession:
    def __init__(self, session, gate: _AsyncSelectGate) -> None:
        self._session = session
        self._gate = gate

    async def execute(self, statement, *args, **kwargs):
        result = await self._session.execute(statement, *args, **kwargs)
        sql = str(statement).lstrip().upper()
        if self._gate.active and sql.startswith("SELECT") and "FROM CHAT_FORGET" in sql:
            await self._gate.arrive()
        return result

    def __getattr__(self, name):
        return getattr(self._session, name)


@asynccontextmanager
async def _gated_database(db: Database, gate: _AsyncSelectGate):
    original = db.session

    @asynccontextmanager
    async def wrapped():
        async with original() as session:
            yield _GatedSession(session, gate)

    db.session = wrapped
    try:
        yield
    finally:
        gate.active = False
        db.session = original


async def test_concurrent_first_forget_uses_atomic_version(tmp_path) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat, forget_version

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r8-forget-first.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    gate = _AsyncSelectGate()
    try:
        async with _gated_database(db_a, gate), _gated_database(db_b, gate):
            results = await asyncio.gather(
                forget_chat(db_a, FakeVectors(), "c"),
                forget_chat(db_b, FakeVectors(), "c"),
                return_exceptions=True,
            )
        gate.active = False
        version = await forget_version(db_b, "c")
    finally:
        await db_a.dispose()
        await db_b.dispose()
    successes = [r for r in results if not isinstance(r, BaseException)]
    errors = [r for r in results if isinstance(r, BaseException)]
    assert [type(error) for error in errors] == []
    assert len(successes) == 2
    assert version == 2


async def test_concurrent_existing_forget_increments_each_version(tmp_path) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat, forget_version

    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r8-forget-existing.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    await forget_chat(db_a, FakeVectors(), "c")
    db_b = Database(dsn)
    gate = _AsyncSelectGate()
    try:
        async with _gated_database(db_a, gate), _gated_database(db_b, gate):
            results = await asyncio.gather(
                forget_chat(db_a, FakeVectors(), "c"),
                forget_chat(db_b, FakeVectors(), "c"),
                return_exceptions=True,
            )
        gate.active = False
        version = await forget_version(db_b, "c")
    finally:
        await db_a.dispose()
        await db_b.dispose()
    successes = [r for r in results if not isinstance(r, BaseException)]
    errors = [r for r in results if isinstance(r, BaseException)]
    assert [type(error) for error in errors] == []
    assert len(successes) == 2
    assert version == 3


async def test_journal_read_rechecks_saved_forget_version() -> None:
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import chat_forget as cf_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    outcomes = SqlJobOutcomes(db)
    chat_id = str(event().chat)
    try:
        assert await outcomes.journal_pending(
            "job-version-recheck",
            chat_id=chat_id,
            round_id="old-round",
            pending_outcome="silent",
            forget_version=0,
        )
        async with db.session() as s:
            await s.execute(cf_t.insert().values(chat_id=chat_id, version=1))
        assert await outcomes.journaled_pending("job-version-recheck") is None
    finally:
        await db.dispose()


async def test_cached_completion_checks_forget_version_in_write_transaction(
    tmp_path, monkeypatch
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    faults = [True]
    original_write = service_mod.write_commit
    original_record = SqlJobOutcomes.record
    original_stage = SqlJobOutcomes.stage
    original_journal = SqlJobOutcomes.journal_pending

    async def flaky_write(*args, **kwargs) -> None:
        if faults[0]:
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    async def flaky_record(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_record(self, *args, **kwargs)

    async def flaky_stage(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_stage(self, *args, **kwargs)

    async def flaky_journal(self, *args, **kwargs) -> bool:
        if faults[0]:
            raise RuntimeError("db down")
        return await original_journal(self, *args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", flaky_write)
    monkeypatch.setattr(SqlJobOutcomes, "record", flaky_record)
    monkeypatch.setattr(SqlJobOutcomes, "stage", flaky_stage)
    monkeypatch.setattr(SqlJobOutcomes, "journal_pending", flaky_journal)
    dsn = f"sqlite+aiosqlite:///{(tmp_path / 'r8-p2-01.db').as_posix()}"
    db_a = Database(dsn)
    await db_a.create_all()
    db_b = Database(dsn)
    chat = event().chat
    job_id = "job-cache-forget-race"
    svc, _ = service(Committer(), db=db_a, sent_log=SqlSentLog(db_a))
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
        assert result is CallbackResult.FAILED
        assert job_id in svc._pending_completions
        assert svc._pending_versions[job_id] == 0

        async def forget_before_record(self, *args, **kwargs) -> bool:
            await forget_chat(db_b, FakeVectors(), str(chat))
            return await original_record(self, *args, **kwargs)

        monkeypatch.setattr(SqlJobOutcomes, "record", forget_before_record)
        loaded = await svc._load_completion(job_id)
        completion = await SqlJobOutcomes(db_b).get(job_id)
        cached = job_id in svc._pending_completions
    finally:
        await svc.close()
        await db_a.dispose()
        await db_b.dispose()
    assert loaded is None
    assert completion is None
    assert not cached


async def test_linger_legacy_uncertain_send_reaches_terminal_state() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    now = datetime(2026, 12, 20, tzinfo=UTC)
    sch = SqlSchedule(db)
    job_id = await sch.schedule_linger(
        chat_id,
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    sent_log = SqlSentLog(db)
    await sent_log.reserve(
        idempotency_key(chat_id, job_id, 0),
        round_id="old-round",
        chat_id=chat_id,
        content="结果",
    )
    svc, _ = service(JobSender(), db=db, sent_log=sent_log, schedule=sch)
    try:
        jobs = await sch.due(now)
        await svc.linger_tick(dict(jobs[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
    finally:
        await svc.close()
        await db.dispose()
    assert state == "done"


async def test_legacy_cross_round_unconfirmed_send_beyond_old_cap_is_uncertain() -> (
    None
):
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner.callback_scan import CallbackResult
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    sender = JobSender()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-cross-cap"
    first = idempotency_key(chat_id, job_id, 0)
    await sent_log.reserve(first, round_id="round-one", chat_id=chat_id, content="结果")
    await sent_log.commit(first, "out-0")
    high = idempotency_key(chat_id, job_id, 262145)
    await sent_log.reserve(high, round_id="round-two", chat_id=chat_id, content="结果")
    svc, _ = service(sender, db=db, sent_log=sent_log)
    try:
        result = await svc.callback_tick(chat, "结果", job_id=job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert result is CallbackResult.FAILED
    assert sender.rounds == []


async def test_legacy_only_high_index_unconfirmed_send_is_uncertain() -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-only-high-cap"
    await sent_log.reserve(
        idempotency_key(chat_id, job_id, 262145),
        round_id="round-two",
        chat_id=chat_id,
        content="结果",
    )
    svc, _ = service(JobSender(), db=db, sent_log=sent_log)
    try:
        state = await svc._job_send_state(chat_id, job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert state == "uncertain"


async def test_legacy_unattributed_row_after_cap_match_is_uncertain(
    monkeypatch,
) -> None:
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.runner import service as service_mod
    from dxkuma_agent.storage.sent_log import SqlSentLog

    monkeypatch.setattr(service_mod, "LEGACY_INDEX_SEARCH_CAP", 0)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-over-bound"
    first = idempotency_key(chat_id, job_id, 0)
    await sent_log.reserve(first, round_id="round-one", chat_id=chat_id, content="结果")
    await sent_log.commit(first, "out-0")
    await sent_log.reserve(
        idempotency_key(chat_id, job_id, 1),
        round_id="round-two",
        chat_id=chat_id,
        content="结果",
    )
    svc, _ = service(JobSender(), db=db, sent_log=sent_log)
    try:
        state = await svc._job_send_state(chat_id, job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert state == "uncertain"


async def test_cleanup_drops_unrelated_legacy_rows_and_keeps_active_high_index() -> (
    None
):
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id, fire_at=now + timedelta(hours=1), payload={}
    )
    sent_log = SqlSentLog(db)
    ordinary_key = idempotency_key(chat_id, "ordinary", 5)
    other_key = idempotency_key(chat_id, "other-job", 0)
    own_key = idempotency_key(chat_id, job_id, 262145)
    for key, round_id, message_id in (
        (ordinary_key, "ordinary", "ordinary-out"),
        (other_key, "old-round", "other-out"),
        (own_key, "job-round", "own-out"),
    ):
        await sent_log.reserve(
            key, round_id=round_id, chat_id=chat_id, content="旧发送"
        )
        await sent_log.commit(key, message_id)
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(sent_t.update().values(created_at=old))
    try:
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            remaining = [
                r[0]
                for r in (
                    await s.execute(select(sent_t.c.key).order_by(sent_t.c.key))
                ).all()
            ]
    finally:
        await db.dispose()
    assert remaining == [own_key]


async def test_sql_legacy_sent_scan_fetches_in_pages() -> None:
    from sqlalchemy import event as sql_event

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(__import__("datetime").UTC)
    rows = [
        {
            "key": idempotency_key(chat_id, f"other-{i}", 0),
            "round_id": f"other-round-{i}",
            "chat_id": chat_id,
            "job_id": None,
            "message_id": f"out-{i}",
            "delivered": True,
            "content": "旧作业",
            "expects_reply": False,
            "recalled": False,
            "edit_count": 0,
            "created_at": now,
        }
        for i in range(3000)
    ]
    async with db.session() as s:
        await s.execute(sent_t.insert(), rows)
    selects: list[str] = []

    def track(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "FROM sent" in (
            statement
        ):
            selects.append(statement)

    sql_event.listen(db._engine.sync_engine, "after_cursor_execute", track)
    svc, _ = service(JobSender(), db=db, sent_log=SqlSentLog(db))
    try:
        state = await svc._job_send_state(chat_id, "fresh-paged")
    finally:
        sql_event.remove(db._engine.sync_engine, "after_cursor_execute", track)
        await svc.close()
        await db.dispose()
    assert state is None
    assert len(selects) >= 5


async def test_job_recovery_lookup_is_direct_and_audit_keeps_trace_only() -> None:
    import time

    from sqlalchemy import delete, select, text

    from dxkuma_agent.storage.job_outcomes import (
        JOB_STARTED_KIND,
        JOURNAL_KIND,
        SqlJobOutcomes,
    )
    from dxkuma_agent.storage.tables import audit as audit_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    outcomes = SqlJobOutcomes(db)
    try:
        async with db.session() as s:
            await s.execute(
                text(
                    "INSERT INTO chat_forget (chat_id, version) "
                    "VALUES ('chat-trace', 3)"
                )
            )
        assert await outcomes.mark_started(
            "job-trace",
            chat_id="chat-trace",
            round_id="round-1",
            owner_token="secret-token",
            forget_version=3,
        )
        payload = {"events": [{"description": "恢复负载"}]}
        assert await outcomes.journal_pending(
            "job-trace",
            chat_id="chat-trace",
            round_id="round-1",
            pending_outcome="silent",
            payload=payload,
            senders=[["u1", "甲"]],
            profiles=[{"key": "k", "value": "v"}],
            owner_token="secret-token",
            forget_version=3,
        )
        async with db.session() as s:
            trace = {
                row[0]: row[1]
                for row in (
                    await s.execute(select(audit_t.c.kind, audit_t.c.payload))
                ).all()
            }
            await s.execute(delete(audit_t))

        assert trace[JOB_STARTED_KIND]["job_id"] == "job-trace"
        assert "owner_token" not in trace[JOB_STARTED_KIND]
        assert trace[JOURNAL_KIND]["pending_outcome"] == "silent"
        assert "payload" not in trace[JOURNAL_KIND]
        assert "senders" not in trace[JOURNAL_KIND]
        assert "profiles" not in trace[JOURNAL_KIND]
        assert "owner_token" not in trace[JOURNAL_KIND]

        started = await outcomes.started("job-trace")
        journal = await outcomes.journaled_pending("job-trace")
        assert started is not None
        assert (started.outcome, started.round_id) == ("uncertain", "round-1")
        assert journal is not None
        assert (journal.outcome, journal.pending_outcome) == ("pending", "silent")
        assert journal.payload == payload
        assert journal.senders == [["u1", "甲"]]
        assert journal.profiles == [{"key": "k", "value": "v"}]

        async with db.session() as s:
            plan = [
                row[3]
                for row in (
                    await s.execute(
                        text(
                            "EXPLAIN QUERY PLAN SELECT job_id FROM job_recovery "
                            "WHERE job_id = :job_id"
                        ),
                        {"job_id": "fresh"},
                    )
                ).all()
            ]
            await s.execute(
                text(
                    "INSERT INTO job_recovery (job_id, chat_id) "
                    "VALUES (:job_id, :chat_id)"
                ),
                [{"job_id": f"old-{i}", "chat_id": "chat-old"} for i in range(3000)],
            )
            await s.execute(
                audit_t.insert(),
                [
                    {
                        "kind": JOURNAL_KIND if i % 2 else JOB_STARTED_KIND,
                        "chat_id": "chat-old",
                        "payload": {"job_id": f"old-audit-{i}"},
                    }
                    for i in range(3000)
                ],
            )
        assert any("SEARCH" in detail and "job_recovery" in detail for detail in plan)
        assert all("SCAN" not in detail for detail in plan)

        begin = time.perf_counter()
        assert await outcomes.started("fresh-job") is None
        assert await outcomes.journaled_pending("fresh-job") is None
        elapsed = time.perf_counter() - begin
        assert elapsed < 0.5
    finally:
        await db.dispose()


async def test_other_job_confirmed_legacy_send_does_not_make_current_uncertain() -> (
    None
):
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sent_log = SqlSentLog(db)
    chat = event().chat
    chat_id = str(chat)
    job_id = "current-job-confirmed"
    other_job = "other-history-job"
    current_key = idempotency_key(chat_id, job_id, 0)
    other_key = idempotency_key(chat_id, other_job, 0)
    await sent_log.reserve(
        current_key, round_id="round-current", chat_id=chat_id, content="当前"
    )
    await sent_log.commit(current_key, "out-current")
    await sent_log.reserve(
        other_key, round_id="round-other", chat_id=chat_id, content="其他作业"
    )
    await sent_log.commit(other_key, "out-other")
    svc, _ = service(JobSender(), db=db, sent_log=sent_log)
    try:
        state = await svc._job_send_state(chat_id, job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert state == "sent"


async def test_cleanup_keeps_uncertain_for_active_job_over_cap_unconfirmed_send() -> (
    None
):
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id, fire_at=now + timedelta(hours=1), payload={}
    )
    sent_log = SqlSentLog(db)
    first = idempotency_key(chat_id, job_id, 0)
    await sent_log.reserve(first, round_id="r0", chat_id=chat_id, content="已确认")
    await sent_log.commit(first, "out-0")
    over_cap = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    await sent_log.reserve(
        over_cap, round_id="r-over", chat_id=chat_id, content="未确认"
    )
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(sent_t.update().values(created_at=old))
    svc, _ = service(JobSender(), db=db, sent_log=sent_log, schedule=sch)
    try:
        before = await svc._job_send_state(chat_id, job_id)
        await cleanup(db, FakeVectors(), days=30)
        after = await svc._job_send_state(chat_id, job_id)
        completion = await SqlJobOutcomes(db).get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert before == "uncertain"
    assert after == "uncertain"
    assert completion is not None and completion.outcome == "uncertain"


async def test_recover_job_memory_rechecks_forget_version_before_writing() -> None:
    from datetime import UTC

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import fact as fact_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-recover-after-forget"
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="old", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "food",
        "value": "apple",
        "chat_id": chat_id,
        "round_id": "old-round",
        "sensitivity": "normal",
        "category": None,
    }
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.journal_pending(
        job_id,
        chat_id=chat_id,
        round_id="old-round",
        pending_outcome="silent",
        payload=payload_to_json(payload),
        senders=[["u1", "u"]],
        profiles=[profile],
        forget_version=0,
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        completion = await svc._load_completion(job_id)
        assert completion is not None
        await forget_chat(db, FakeVectors(), chat_id)
        recovered = await svc._recover_job_memory(completion)
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            facts = len((await s.execute(select(fact_t))).all())
        completion_after = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert recovered is None
    assert events == 0
    assert facts == 0
    assert completion_after is None


async def test_old_journal_recovery_does_not_overwrite_newer_pending_completion() -> (
    None
):
    from datetime import UTC

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-old-journal-vs-new-pending"
    now = datetime.now(UTC)
    old_payload = payload_to_json(
        CommitPayload(
            events=[
                EventEntry(participants=["u1"], description="旧事件", occurred_at=now)
            ]
        )
    )
    new_payload = payload_to_json(
        CommitPayload(
            events=[
                EventEntry(participants=["u1"], description="新事件", occurred_at=now)
            ]
        )
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.journal_pending(
        job_id,
        chat_id=chat_id,
        round_id="round-old",
        pending_outcome="silent",
        payload=old_payload,
        senders=[["u1", "u"]],
        profiles=[],
        forget_version=0,
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        old_completion = await svc._load_completion(job_id)
        assert old_completion is not None
        assert old_completion.round_id == "round-old"
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id="round-new",
            payload=new_payload,
            senders=[["u1", "u"]],
            profiles=[],
            pending_outcome="sent",
            forget_version=0,
            observed_at=datetime.now(UTC),
        )
        recovered = await svc._recover_job_memory(old_completion)
        async with db.session() as s:
            events = (
                await s.execute(select(event_t).where(event_t.c.chat_id == chat_id))
            ).all()
        stored = await outcomes.get(job_id)
        assert recovered is None
        assert events == []
        assert stored is not None
        assert stored.round_id == "round-new"
        assert stored.outcome == "pending"
        assert stored.pending_outcome == "sent"
        assert stored.payload == new_payload

        new_completion = await svc._load_completion(job_id)
        assert new_completion is not None
        assert new_completion.round_id == "round-new"
        final = await svc._recover_job_memory(new_completion)
        async with db.session() as s:
            descriptions = [
                row.description
                for row in (
                    await s.execute(select(event_t).where(event_t.c.chat_id == chat_id))
                ).all()
            ]
        final_stored = await outcomes.get(job_id)
        assert final == "sent"
        assert descriptions == ["新事件"]
        assert final_stored is not None
        assert final_stored.round_id == "round-new"
        assert final_stored.outcome == "sent"
    finally:
        await svc.close()
        await db.dispose()


async def test_old_completion_recovery_does_not_overwrite_newer_journal() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-old-completion-vs-new-journal"
    now = datetime.now(UTC)
    old_payload = payload_to_json(
        CommitPayload(
            events=[
                EventEntry(participants=["u1"], description="旧事件", occurred_at=now)
            ]
        )
    )
    new_payload = payload_to_json(
        CommitPayload(
            events=[
                EventEntry(participants=["u1"], description="新事件", occurred_at=now)
            ]
        )
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="pending",
        round_id="round-old",
        payload=old_payload,
        senders=[["u1", "u"]],
        profiles=[],
        pending_outcome="silent",
        forget_version=0,
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        old_completion = await svc._load_completion(job_id)
        assert old_completion is not None
        assert old_completion.round_id == "round-old"
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-new",
            pending_outcome="silent",
            payload=new_payload,
            senders=[["u1", "u"]],
            profiles=[],
            forget_version=0,
            observed_at=now + timedelta(seconds=1),
        )
        recovered = await svc._recover_job_memory(old_completion)
        async with db.session() as s:
            events = (
                await s.execute(select(event_t).where(event_t.c.chat_id == chat_id))
            ).all()
        stored = await outcomes.get(job_id)
        assert recovered is None
        assert events == []
        assert stored is not None
        assert stored.round_id == "round-old"
        assert stored.outcome == "pending"
        assert stored.payload == old_payload

        new_completion = await svc._load_completion(job_id)
        assert new_completion is not None
        assert new_completion.round_id == "round-new"
        assert new_completion.outcome == "pending"
        assert new_completion.pending_outcome == "silent"
        assert new_completion.payload == new_payload
        final = await svc._recover_job_memory(new_completion)
        async with db.session() as s:
            descriptions = [
                row.description
                for row in (
                    await s.execute(select(event_t).where(event_t.c.chat_id == chat_id))
                ).all()
            ]
        final_stored = await outcomes.get(job_id)
        assert final == "silent"
        assert descriptions == ["新事件"]
        assert final_stored is not None
        assert final_stored.round_id == "round-new"
        assert final_stored.outcome == "silent"
    finally:
        await svc.close()
        await db.dispose()


async def test_newer_started_identity_overrides_unidentified_recovery_sources() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import job_completion as jc_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-unidentified-vs-newer-started"
    now = datetime.now(UTC)
    payload = payload_to_json(
        CommitPayload(
            events=[
                EventEntry(participants=["u1"], description="旧事件", occurred_at=now)
            ]
        )
    )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="pending",
        round_id=None,
        payload=payload,
        senders=[["u1", "u"]],
        profiles=[],
        pending_outcome="silent",
        forget_version=0,
    )
    assert await outcomes.journal_pending(
        job_id,
        chat_id=chat_id,
        round_id="placeholder",
        pending_outcome="silent",
        payload=payload,
        senders=[["u1", "u"]],
        profiles=[],
        forget_version=0,
    )
    async with db.session() as s:
        await s.execute(
            jc_t.update()
            .where(jc_t.c.job_id == job_id)
            .values(updated_at=now - timedelta(seconds=2))
        )
        await s.execute(
            jr_t.update()
            .where(jr_t.c.job_id == job_id)
            .values(
                journal_round_id=None,
                journal_at=now - timedelta(seconds=3),
            )
        )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        old_completion = await svc._load_completion(job_id)
        assert old_completion is not None
        assert old_completion.round_id is None
        assert old_completion.outcome == "pending"
        assert old_completion.payload == payload
        assert await outcomes.mark_started(
            job_id,
            chat_id=chat_id,
            round_id="round-newer",
            owner_token="tok",
            forget_version=0,
        )
        recovered = await svc._recover_job_memory(old_completion)
        async with db.session() as s:
            events = (
                await s.execute(select(event_t).where(event_t.c.chat_id == chat_id))
            ).all()
        loaded = await svc._load_completion(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert recovered is None
    assert events == []
    assert loaded is not None
    assert loaded.round_id == "round-newer"
    assert loaded.outcome == "uncertain"
    assert loaded.forget_version == 0


async def test_cleanup_streams_many_active_chats_and_preserves_evidence(
    monkeypatch,
) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    monkeypatch.setattr(cleanup_mod, "LEGACY_INDEX_SEARCH_CAP", 32, raising=False)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    job_rows = []
    job_ids: list[str] = []
    sent_rows = []
    expected_keep: list[str] = []
    expected_uncertain: list[str] = []
    for i in range(30):
        chat_id = f"stream-chat-{i}"
        job_id = f"stream-job-{i}"
        job_ids.append(job_id)
        job_rows.append(
            {
                "id": job_id,
                "kind": "linger",
                "chat_id": chat_id,
                "fire_at": now + timedelta(hours=1),
                "payload": {},
                "state": "pending",
                "attempts": 0,
            }
        )
        evidence = idempotency_key(chat_id, job_id, 0)
        expected_keep.append(evidence)
        sent_rows.append(
            {
                "key": evidence,
                "round_id": f"round-{i}",
                "chat_id": chat_id,
                "job_id": None,
                "message_id": f"out-{i}",
                "delivered": True,
                "content": "证据",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
        if i % 2 == 0:
            over = idempotency_key(chat_id, job_id, 33)
            sent_rows.append(
                {
                    "key": over,
                    "round_id": f"over-{i}",
                    "chat_id": chat_id,
                    "job_id": None,
                    "message_id": None,
                    "delivered": False,
                    "content": "超界未确认",
                    "expects_reply": False,
                    "recalled": False,
                    "edit_count": 0,
                    "created_at": old,
                }
            )
            expected_uncertain.append(job_id)
    # 大量非活跃 chat 的旧发送与无关旧行交错，验证按 chat 流式清理。
    for i in range(600):
        sent_rows.append(
            {
                "key": idempotency_key(f"idle-chat-{i}", f"round-{i}", 0),
                "round_id": f"round-{i}",
                "chat_id": f"idle-chat-{i}",
                "job_id": None,
                "message_id": f"idle-out-{i}",
                "delivered": True,
                "content": "旧行",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    async with db.session() as s:
        await s.execute(job_t.insert(), job_rows)
        await s.execute(sent_t.insert(), sent_rows)
    try:
        await cleanup(db, FakeVectors(), days=30)
        async with db.session() as s:
            keys = {row[0] for row in (await s.execute(select(sent_t.c.key))).all()}
        from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

        uncertain_jobs = []
        outcomes = SqlJobOutcomes(db)
        for job_id in job_ids:
            completion = await outcomes.get(job_id)
            if completion is not None and completion.outcome == "uncertain":
                uncertain_jobs.append(job_id)
    finally:
        await db.dispose()
    assert keys == set(expected_keep)
    assert sorted(uncertain_jobs) == sorted(expected_uncertain)


async def test_recover_legacy_null_forget_version_completion_skips_after_forget(
    tmp_path,
) -> None:
    import json
    from datetime import UTC

    from sqlalchemy import text

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import fact as fact_t

    path = tmp_path / "legacy-completion.db"
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "legacy-null-version"
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="legacy", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "food",
        "value": "apple",
        "chat_id": chat_id,
        "round_id": "old-round",
        "sensitivity": "normal",
        "category": None,
    }
    async with db.session() as s:
        # 模拟父版本表结构：升级前没有 forget_version 列，旧完成事实为 NULL。
        await s.execute(text("ALTER TABLE job_completion DROP COLUMN forget_version"))
        await s.execute(
            text(
                "INSERT INTO job_completion "
                "(job_id, chat_id, outcome, round_id, payload, senders, profiles, "
                "pending_outcome) VALUES "
                "(:job_id, :chat_id, 'pending', 'old-round', :payload, :senders, "
                ":profiles, 'silent')"
            ),
            {
                "job_id": job_id,
                "chat_id": chat_id,
                "payload": json.dumps(payload_to_json(payload), ensure_ascii=False),
                "senders": json.dumps([["u1", "u"]], ensure_ascii=False),
                "profiles": json.dumps([profile], ensure_ascii=False),
            },
        )
    await db.dispose()

    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    await db.create_all()
    outcomes = SqlJobOutcomes(db)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        async with db.session() as s:
            stored = (
                await s.execute(
                    text("SELECT forget_version FROM job_completion WHERE job_id = :j"),
                    {"j": job_id},
                )
            ).scalar_one()
        completion = await svc._load_completion(job_id)
        assert stored is None
        assert completion is not None and completion.forget_version == 0
        await forget_chat(db, FakeVectors(), chat_id)
        recovered = await svc._recover_job_memory(completion)
        async with db.session() as s:
            events = len((await s.execute(select(event_t))).all())
            facts = len((await s.execute(select(fact_t))).all())
        completion_after = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert recovered is None
    assert events == 0
    assert facts == 0
    assert completion_after is None


async def test_cleanup_keeps_uncertain_across_expiry_boundary() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id, fire_at=now + timedelta(hours=1), payload={}
    )
    sent_log = SqlSentLog(db)
    first = idempotency_key(chat_id, job_id, 0)
    await sent_log.reserve(first, round_id="r0", chat_id=chat_id, content="已确认")
    await sent_log.commit(first, "out-0")
    over_cap = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    await sent_log.reserve(
        over_cap, round_id="r-over", chat_id=chat_id, content="未确认"
    )
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(
            sent_t.update().where(sent_t.c.key == over_cap).values(created_at=old)
        )
    svc, _ = service(JobSender(), db=db, sent_log=sent_log, schedule=sch)
    try:
        before = await svc._job_send_state(chat_id, job_id)
        await cleanup(db, FakeVectors(), days=30)
        after = await svc._job_send_state(chat_id, job_id)
        completion = await SqlJobOutcomes(db).get(job_id)
        async with db.session() as s:
            remaining = {
                row[0] for row in (await s.execute(select(sent_t.c.key))).all()
            }
    finally:
        await svc.close()
        await db.dispose()
    assert before == "uncertain"
    assert after == "uncertain"
    assert completion is not None and completion.outcome == "uncertain"
    assert remaining == {first}


async def test_cleanup_direct_round_attribution_counts_as_matched_evidence() -> None:
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id, fire_at=now + timedelta(hours=1), payload={}
    )
    sent_log = SqlSentLog(db)
    direct = idempotency_key(chat_id, "direct-round", 0)
    await sent_log.reserve(direct, round_id=job_id, chat_id=chat_id, content="直接归属")
    await sent_log.commit(direct, "out-direct")
    over_cap = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    await sent_log.reserve(
        over_cap, round_id="r-over", chat_id=chat_id, content="超界未确认"
    )
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(sent_t.update().values(created_at=old))
    svc, _ = service(JobSender(), db=db, sent_log=sent_log, schedule=sch)
    try:
        before = await svc._job_send_state(chat_id, job_id)
        await cleanup(db, FakeVectors(), days=30)
        after = await svc._job_send_state(chat_id, job_id)
        completion = await SqlJobOutcomes(db).get(job_id)
        async with db.session() as s:
            remaining = {
                row[0] for row in (await s.execute(select(sent_t.c.key))).all()
            }
    finally:
        await svc.close()
        await db.dispose()
    assert before == "uncertain"
    assert after == "uncertain"
    assert completion is not None and completion.outcome == "uncertain"
    assert remaining == {direct}


async def test_cleanup_preserves_recoverable_state_when_marking_uncertain(
    monkeypatch,
) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import sent as sent_t

    monkeypatch.setattr(cleanup_mod, "LEGACY_INDEX_SEARCH_CAP", 32)
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="待恢复", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "k",
        "value": "v",
        "chat_id": "test:private:c1",
        "round_id": "r-journal",
        "sensitivity": "normal",
        "category": None,
    }
    for state in ("completion", "journal", "started"):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        sch = SqlSchedule(db)
        chat = event().chat
        chat_id = str(chat)
        job_id = await sch.schedule_linger(
            chat_id, fire_at=now + timedelta(hours=1), payload={}
        )
        sent_log = SqlSentLog(db)
        matched = idempotency_key(chat_id, job_id, 0)
        await sent_log.reserve(
            matched, round_id="r0", chat_id=chat_id, content="已确认"
        )
        await sent_log.commit(matched, "out-0")
        over_cap = idempotency_key(chat_id, job_id, 33)
        await sent_log.reserve(
            over_cap, round_id="r-over", chat_id=chat_id, content="未确认"
        )
        async with db.session() as s:
            await s.execute(sent_t.update().values(created_at=old))
        outcomes = SqlJobOutcomes(db)
        if state == "completion":
            assert await outcomes.record(
                job_id,
                chat_id=chat_id,
                outcome="pending",
                round_id="r-completion",
                payload=payload_to_json(payload),
                senders=[["u1", "u"]],
                profiles=[profile],
                pending_outcome="silent",
                forget_version=0,
            )
        elif state == "journal":
            assert await outcomes.journal_pending(
                job_id,
                chat_id=chat_id,
                round_id="r-journal",
                pending_outcome="silent",
                payload=payload_to_json(payload),
                senders=[["u1", "u"]],
                profiles=[profile],
                forget_version=0,
            )
        else:
            assert await outcomes.mark_started(
                job_id,
                chat_id=chat_id,
                round_id="r-started",
                owner_token="tok",
                forget_version=0,
            )
        try:
            await cleanup(db, FakeVectors(), days=30)
            completion = await outcomes.get(job_id)
            journal = await outcomes.journaled_pending(job_id)
            if state == "journal":
                assert completion is None
                assert journal is not None
                assert journal.pending_outcome == "uncertain"
                assert journal.payload == payload_to_json(payload)
                svc, _ = service(Committer(), db=db, sent_log=sent_log, schedule=sch)
                try:
                    loaded = await svc._load_completion(job_id)
                    assert loaded is not None
                    assert loaded.round_id == "r-journal"
                    assert loaded.payload == payload_to_json(payload)
                    assert loaded.pending_outcome == "uncertain"
                    final = await svc._recover_job_memory(loaded)
                    async with db.session() as s:
                        events = len((await s.execute(select(event_t))).all())
                finally:
                    await svc.close()
                assert final == "uncertain"
                assert events == 1
            elif state == "completion":
                assert completion is not None
                assert completion.outcome == "pending"
                assert completion.pending_outcome == "uncertain"
                assert completion.payload == payload_to_json(payload)
                assert completion.round_id == "r-completion"
            else:
                assert completion is not None
                assert completion.outcome == "uncertain"
                assert completion.round_id == "r-started"
                assert completion.forget_version == 0
        finally:
            await db.dispose()


async def test_cleanup_real_scan_does_not_block_concurrent_lease_renewal(
    tmp_path,
) -> None:
    import time
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    path = tmp_path / "cleanup-lock.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    job_rows = []
    sent_rows = []
    for i in range(5):
        chat_id = f"lock-chat-{i}"
        job_id = f"lock-job-{i}"
        job_rows.append(
            {
                "id": job_id,
                "kind": "linger",
                "chat_id": chat_id,
                "fire_at": now + timedelta(hours=1),
                "payload": {},
                "state": "pending",
                "attempts": 0,
            }
        )
        sent_rows.append(
            {
                "key": idempotency_key(chat_id, job_id, 1 << 20),
                "round_id": f"over-{i}",
                "chat_id": chat_id,
                "job_id": None,
                "message_id": None,
                "delivered": False,
                "content": "超界未确认",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    async with db.session() as s:
        await s.execute(job_t.insert(), job_rows)
        await s.execute(sent_t.insert(), sent_rows)
    db_renew = Database(dsn)
    store = SqlDelegate(db_renew)
    task_id = await store.create(
        "renew-chat",
        "p",
        owner_id="renew-owner",
        lease_until=now + timedelta(hours=1),
    )
    stop = asyncio.Event()
    ready = asyncio.Event()
    errors: list[str] = []
    attempts = 0
    max_latency = 0.0

    async def renew_loop() -> None:
        nonlocal attempts, max_latency
        while not stop.is_set():
            started = time.perf_counter()
            try:
                ok = await store.renew(
                    task_id,
                    "renew-owner",
                    lease_until=datetime.now(UTC) + timedelta(hours=1),
                )
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")
                ok = False
            else:
                if not ok:
                    errors.append("lost")
            max_latency = max(max_latency, time.perf_counter() - started)
            attempts += 1
            ready.set()
            try:
                await asyncio.wait_for(stop.wait(), timeout=0.02)
            except TimeoutError:
                pass

    renew_task = asyncio.create_task(renew_loop())
    await asyncio.wait_for(ready.wait(), timeout=5)
    started_cleanup = time.perf_counter()
    try:
        await cleanup(db, FakeVectors(), days=30)
        elapsed = time.perf_counter() - started_cleanup
    finally:
        stop.set()
        await renew_task
        await db_renew.dispose()
        await db.dispose()
    assert errors == []
    assert attempts >= 2
    assert max_latency < 2.0
    assert elapsed < 60


async def test_cleanup_avoids_per_batch_global_gc(monkeypatch) -> None:
    import gc
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    rows = [
        {
            "key": idempotency_key("gc-chat", f"round-{i}", 0),
            "round_id": f"round-{i}",
            "chat_id": "gc-chat",
            "job_id": None,
            "message_id": f"out-{i}",
            "delivered": True,
            "content": "旧行",
            "expects_reply": False,
            "recalled": False,
            "edit_count": 0,
            "created_at": old,
        }
        for i in range(4500)
    ]
    async with db.session() as s:
        await s.execute(sent_t.insert(), rows)
    calls: list[tuple] = []
    original = gc.collect

    def tracking_collect(*args):
        calls.append(args)
        return original(*args)

    monkeypatch.setattr(gc, "collect", tracking_collect)
    try:
        removed = await cleanup(db, FakeVectors(), days=30)
    finally:
        await db.dispose()
    assert removed == 4500
    assert len(calls) <= 2


async def test_cleanup_candidate_index_runs_off_event_loop(monkeypatch) -> None:
    import threading
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat_id = "thread-candidate-chat"
    job_id = "thread-candidate-job"
    async with db.session() as s:
        await s.execute(
            job_t.insert().values(
                id=job_id,
                kind="linger",
                chat_id=chat_id,
                fire_at=now + timedelta(hours=1),
                payload={},
                state="pending",
                attempts=0,
            )
        )
        await s.execute(
            sent_t.insert(),
            [
                {
                    "key": idempotency_key(chat_id, f"off-{i}", 0),
                    "round_id": f"off-round-{i}",
                    "chat_id": chat_id,
                    "job_id": None,
                    "message_id": f"out-{i}",
                    "delivered": True,
                    "content": "候选",
                    "expects_reply": False,
                    "recalled": False,
                    "edit_count": 0,
                    "created_at": old,
                }
                for i in range(4)
            ],
        )
    idents: list[int] = []
    original = cleanup_mod._CandidateStore.take_matching

    def recording_take(self, keys: list[str]) -> list[str]:
        idents.append(threading.get_ident())
        return original(self, keys)

    monkeypatch.setattr(cleanup_mod._CandidateStore, "take_matching", recording_take)
    try:
        await cleanup(db, FakeVectors(), days=30)
    finally:
        await db.dispose()
    main_thread = threading.get_ident()
    assert idents
    assert all(ident != main_thread for ident in idents)


async def test_cleanup_single_active_chat_many_legacy_sends_bounded_memory() -> None:
    import time
    import tracemalloc
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat_id = "single-active-chat"
    job_id = "single-active-job"
    evidence = idempotency_key(chat_id, job_id, 0)
    over = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    rows = []
    for i in range(6000):
        rows.append(
            {
                "key": idempotency_key(chat_id, f"ordinary-{i}", 0),
                "round_id": f"ordinary-{i}",
                "chat_id": chat_id,
                "job_id": None,
                "message_id": f"old-out-{i}",
                "delivered": True,
                "content": "旧行",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    for key, message_id, delivered in (
        (evidence, "out-evidence", True),
        (over, None, False),
    ):
        rows.append(
            {
                "key": key,
                "round_id": f"special-{key[:6]}",
                "chat_id": chat_id,
                "job_id": None,
                "message_id": message_id,
                "delivered": delivered,
                "content": "证据或超界",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    async with db.session() as s:
        await s.execute(
            job_t.insert(),
            [
                {
                    "id": job_id,
                    "kind": "linger",
                    "chat_id": chat_id,
                    "fire_at": now + timedelta(hours=1),
                    "payload": {},
                    "state": "pending",
                    "attempts": 0,
                }
            ],
        )
        await s.execute(sent_t.insert(), rows)
    tracemalloc.start()
    started = time.perf_counter()
    try:
        removed = await cleanup(db, FakeVectors(), days=30)
        elapsed = time.perf_counter() - started
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    try:
        async with db.session() as s:
            remaining = {
                row[0] for row in (await s.execute(select(sent_t.c.key))).all()
            }
        completion = await SqlJobOutcomes(db).get(job_id)
    finally:
        await db.dispose()
    assert removed == 6001
    assert remaining == {evidence}
    assert completion is not None and completion.outcome == "uncertain"
    assert peak < 1_300_000, f"peak={peak}"
    assert elapsed < 60, f"elapsed={elapsed}"


async def test_cleanup_empty_candidates_skips_enumeration_and_temp_db(
    monkeypatch,
) -> None:
    import time
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat_id = "empty-candidate-chat"
    job_id = "empty-candidate-job"
    async with db.session() as s:
        await s.execute(
            job_t.insert().values(
                id=job_id,
                kind="linger",
                chat_id=chat_id,
                fire_at=now + timedelta(hours=1),
                payload={},
                state="pending",
                attempts=0,
            )
        )
        await s.execute(
            sent_t.insert().values(
                key=idempotency_key(chat_id, job_id, 0),
                round_id=job_id,
                chat_id=chat_id,
                job_id=None,
                message_id="out-direct",
                delivered=True,
                content="直接证据",
                expects_reply=False,
                recalled=False,
                edit_count=0,
                created_at=old,
            )
        )
    key_calls = 0
    original_key = cleanup_mod.idempotency_key

    def counting_key(chat: str, job: str, index: int) -> str:
        nonlocal key_calls
        key_calls += 1
        return original_key(chat, job, index)

    temp_dirs: list[str] = []
    original_tempdir = cleanup_mod.tempfile.TemporaryDirectory

    class SpyTempDir:
        def __init__(self, *args, **kwargs) -> None:
            self._inner = original_tempdir(*args, **kwargs)
            temp_dirs.append(self._inner.name)

        def __enter__(self):
            return self._inner.__enter__()

        def __exit__(self, *exc):
            return self._inner.__exit__(*exc)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    monkeypatch.setattr(cleanup_mod, "LEGACY_INDEX_SEARCH_CAP", 16384)
    monkeypatch.setattr(cleanup_mod, "idempotency_key", counting_key)
    monkeypatch.setattr(cleanup_mod.tempfile, "TemporaryDirectory", SpyTempDir)
    started = time.perf_counter()
    try:
        removed = await cleanup(db, FakeVectors(), days=30)
        elapsed = time.perf_counter() - started
    finally:
        await db.dispose()
    assert removed == 0
    assert key_calls == 0
    assert temp_dirs == []
    assert elapsed < 5


async def test_cleanup_candidate_very_dense_active_chat_bounded_memory() -> None:
    import time
    import tracemalloc
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat_id = "candidate-very-dense-chat"
    job_id = "candidate-very-dense-job"
    evidence = idempotency_key(chat_id, job_id, 0)
    over = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    rows = [
        {
            "key": idempotency_key(chat_id, f"unowned-job-{i}", 0),
            "round_id": f"unowned-round-{i}",
            "chat_id": chat_id,
            "job_id": None,
            "message_id": f"old-out-{i}",
            "delivered": True,
            "content": "无法直接归属的候选",
            "expects_reply": False,
            "recalled": False,
            "edit_count": 0,
            "created_at": old,
        }
        for i in range(48000)
    ]
    for key, round_id, message_id, delivered, content in (
        (evidence, "evidence-round", "out-evidence", True, "匹配证据"),
        (over, "over-round", None, False, "超界未确认"),
    ):
        rows.append(
            {
                "key": key,
                "round_id": round_id,
                "chat_id": chat_id,
                "job_id": None,
                "message_id": message_id,
                "delivered": delivered,
                "content": content,
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    async with db.session() as s:
        await s.execute(
            job_t.insert(),
            [
                {
                    "id": job_id,
                    "kind": "linger",
                    "chat_id": chat_id,
                    "fire_at": now + timedelta(hours=1),
                    "payload": {},
                    "state": "pending",
                    "attempts": 0,
                }
            ],
        )
        await s.execute(sent_t.insert(), rows)
    tracemalloc.start()
    started = time.perf_counter()
    try:
        removed = await cleanup(db, FakeVectors(), days=30)
        elapsed = time.perf_counter() - started
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    try:
        async with db.session() as s:
            remaining = {
                row[0] for row in (await s.execute(select(sent_t.c.key))).all()
            }
        completion = await SqlJobOutcomes(db).get(job_id)
    finally:
        await db.dispose()
    assert removed == 48001
    assert remaining == {evidence}
    assert completion is not None and completion.outcome == "uncertain"
    assert peak < 1_300_000, f"peak={peak}"
    assert elapsed < 60, f"elapsed={elapsed}"


async def test_cleanup_candidate_dense_active_chat_bounded_memory() -> None:
    import time
    import tracemalloc
    from datetime import UTC, timedelta

    from dxkuma_agent.memory.sent_log import (
        LEGACY_INDEX_SEARCH_CAP,
        idempotency_key,
    )
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    chat_id = "candidate-dense-chat"
    job_id = "candidate-dense-job"
    evidence = idempotency_key(chat_id, job_id, 0)
    over = idempotency_key(chat_id, job_id, LEGACY_INDEX_SEARCH_CAP + 1)
    rows = []
    for i in range(6000):
        rows.append(
            {
                "key": idempotency_key(chat_id, f"unowned-job-{i}", 0),
                "round_id": f"unowned-round-{i}",
                "chat_id": chat_id,
                "job_id": None,
                "message_id": f"old-out-{i}",
                "delivered": True,
                "content": "无法直接归属的候选",
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    for key, round_id, message_id, delivered, content in (
        (evidence, "evidence-round", "out-evidence", True, "匹配证据"),
        (over, "over-round", None, False, "超界未确认"),
    ):
        rows.append(
            {
                "key": key,
                "round_id": round_id,
                "chat_id": chat_id,
                "job_id": None,
                "message_id": message_id,
                "delivered": delivered,
                "content": content,
                "expects_reply": False,
                "recalled": False,
                "edit_count": 0,
                "created_at": old,
            }
        )
    async with db.session() as s:
        await s.execute(
            job_t.insert(),
            [
                {
                    "id": job_id,
                    "kind": "linger",
                    "chat_id": chat_id,
                    "fire_at": now + timedelta(hours=1),
                    "payload": {},
                    "state": "pending",
                    "attempts": 0,
                }
            ],
        )
        await s.execute(sent_t.insert(), rows)
    tracemalloc.start()
    started = time.perf_counter()
    try:
        removed = await cleanup(db, FakeVectors(), days=30)
        elapsed = time.perf_counter() - started
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    try:
        async with db.session() as s:
            remaining = {
                row[0] for row in (await s.execute(select(sent_t.c.key))).all()
            }
        completion = await SqlJobOutcomes(db).get(job_id)
    finally:
        await db.dispose()
    assert removed == 6001
    assert remaining == {evidence}
    assert completion is not None and completion.outcome == "uncertain"
    assert peak < 1_300_000, f"peak={peak}"
    assert elapsed < 60, f"elapsed={elapsed}"


@pytest.mark.parametrize("entry", ["completion", "started", "journal"])
async def test_legacy_null_forget_version_snapshot_is_atomic(
    tmp_path, entry: str
) -> None:
    from datetime import UTC

    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import fact as fact_t
    from dxkuma_agent.storage.tables import job_completion as jc_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    path = tmp_path / f"legacy-race-{entry}.db"
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    db_forget = Database(dsn)
    chat_id = str(event().chat)
    job_id = f"legacy-race-{entry}"
    now = datetime.now(UTC)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="旧事件", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "food",
        "value": "apple",
        "chat_id": chat_id,
        "round_id": "old-round",
        "sensitivity": "normal",
        "category": None,
    }
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="pending",
        round_id="old-round",
        payload=payload_to_json(payload),
        senders=[["u1", "u"]],
        profiles=[profile],
        pending_outcome="silent",
        forget_version=0,
    )
    if entry == "started":
        assert await outcomes.mark_started(
            job_id,
            chat_id=chat_id,
            round_id="old-round",
            owner_token="tok",
            forget_version=0,
        )
    elif entry == "journal":
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="old-round",
            pending_outcome="silent",
            payload=payload_to_json(payload),
            senders=[["u1", "u"]],
            profiles=[profile],
            forget_version=0,
        )
        async with db.session() as s:
            await s.execute(jc_t.delete().where(jc_t.c.job_id == job_id))
    async with db.session() as s:
        await s.execute(
            jc_t.update().where(jc_t.c.job_id == job_id).values(forget_version=None)
        )
        if entry == "started":
            await s.execute(
                jr_t.update()
                .where(jr_t.c.job_id == job_id)
                .values(started_forget_version=None)
            )
        elif entry == "journal":
            await s.execute(
                jr_t.update()
                .where(jr_t.c.job_id == job_id)
                .values(journal_forget_version=None)
            )

    table = "job_recovery" if entry != "completion" else "job_completion"
    original_session = db.session
    state = {"saw_target": False, "triggered": False, "active": True}

    @asynccontextmanager
    async def gated_session():
        async with original_session() as s:

            class Session:
                async def execute(self, statement, *args, **kwargs):
                    sql = str(statement).lower()
                    if (
                        state["active"]
                        and state["saw_target"]
                        and not state["triggered"]
                    ):
                        state["triggered"] = True
                        await forget_chat(db_forget, FakeVectors(), chat_id)
                    result = await s.execute(statement, *args, **kwargs)
                    if table in sql:
                        state["saw_target"] = True
                    return result

                def __getattr__(self, name):
                    return getattr(s, name)

            yield Session()

    db.session = gated_session
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        if entry == "completion":
            completion = await svc._load_completion(job_id)
        elif entry == "journal":
            completion = await svc._load_completion(job_id)
        else:
            completion = await outcomes.started(job_id)
        assert completion is not None
        state["active"] = False
        if not state["triggered"]:
            await forget_chat(db_forget, FakeVectors(), chat_id)
        if entry == "started":
            applied = await outcomes.record(
                job_id,
                chat_id=chat_id,
                outcome="uncertain",
                round_id=completion.round_id,
                forget_version=completion.forget_version,
            )
            async with db.session() as s:
                completed = len(
                    (await s.execute(select(jc_t).where(jc_t.c.job_id == job_id))).all()
                )
            assert applied is False
            assert completed == 0
        else:
            recovered = await svc._recover_job_memory(completion)
            async with db.session() as s:
                events = len(
                    (
                        await s.execute(
                            select(event_t).where(event_t.c.chat_id == chat_id)
                        )
                    ).all()
                )
                facts = len(
                    (
                        await s.execute(select(fact_t).where(fact_t.c.user_id == "u1"))
                    ).all()
                )
                completed = len(
                    (await s.execute(select(jc_t).where(jc_t.c.job_id == job_id))).all()
                )
            assert recovered is None
            assert events == 0
            assert facts == 0
            assert completed == 0
    finally:
        db.session = original_session
        await svc.close()
        await db_forget.dispose()
        await db.dispose()


async def test_cleanup_uncertain_survives_old_recovery_snapshot(monkeypatch) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import event as event_t
    from dxkuma_agent.storage.tables import sent as sent_t

    monkeypatch.setattr(cleanup_mod, "LEGACY_INDEX_SEARCH_CAP", 32)
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    payload = CommitPayload(
        events=[EventEntry(participants=["u1"], description="待恢复", occurred_at=now)]
    )
    profile = {
        "user_id": "u1",
        "key": "k",
        "value": "v",
        "chat_id": str(event().chat),
        "round_id": "r-recover",
        "sensitivity": "normal",
        "category": None,
    }
    for mode in (
        "journal_old",
        "completion_old",
        "journal_rebuilt",
        "completion_rebuilt",
    ):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        sch = SqlSchedule(db)
        chat = event().chat
        chat_id = str(chat)
        job_id = await sch.schedule_linger(
            chat_id, fire_at=now + timedelta(hours=1), payload={}
        )
        sent_log = SqlSentLog(db)
        matched = idempotency_key(chat_id, job_id, 0)
        await sent_log.reserve(
            matched, round_id="r0", chat_id=chat_id, content="已确认"
        )
        await sent_log.commit(matched, "out-0")
        over_cap = idempotency_key(chat_id, job_id, 33)
        await sent_log.reserve(
            over_cap, round_id="r-over", chat_id=chat_id, content="未确认"
        )
        async with db.session() as s:
            await s.execute(sent_t.update().values(created_at=old))
        outcomes = SqlJobOutcomes(db)
        if mode.startswith("journal"):
            assert await outcomes.journal_pending(
                job_id,
                chat_id=chat_id,
                round_id="r-recover",
                pending_outcome="silent",
                payload=payload_to_json(payload),
                senders=[["u1", "u"]],
                profiles=[profile],
                forget_version=0,
            )
        else:
            assert await outcomes.record(
                job_id,
                chat_id=chat_id,
                outcome="pending",
                round_id="r-recover",
                payload=payload_to_json(payload),
                senders=[["u1", "u"]],
                profiles=[profile],
                pending_outcome="silent",
                forget_version=0,
            )
        svc1, _ = service(Committer(), db=db, sent_log=sent_log, schedule=sch)
        svc2 = None
        try:
            old_completion = await svc1._load_completion(job_id)
            assert old_completion is not None
            await cleanup(db, FakeVectors(), days=30)
            if mode.endswith("rebuilt"):
                await svc1.close()
                svc2, _ = service(Committer(), db=db, sent_log=sent_log, schedule=sch)
                completion = await svc2._load_completion(job_id)
                assert completion is not None
                final = await svc2._recover_job_memory(completion)
            else:
                final = await svc1._recover_job_memory(old_completion)
            async with db.session() as s:
                events = len(
                    (
                        await s.execute(
                            select(event_t).where(event_t.c.chat_id == chat_id)
                        )
                    ).all()
                )
            stored = await outcomes.get(job_id)
            assert final == "uncertain", mode
            assert events == 1, mode
            assert stored is not None and stored.outcome == "uncertain", mode
        finally:
            if svc2 is not None:
                await svc2.close()
            await svc1.close()
            await db.dispose()


async def test_cleanup_journal_fill_keeps_consistent_execution_identity(
    monkeypatch,
) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.storage.cleanup as cleanup_mod
    from dxkuma_agent.memory.commit import CommitPayload, EventEntry, payload_to_json
    from dxkuma_agent.memory.sent_log import idempotency_key
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import sent as sent_t

    monkeypatch.setattr(cleanup_mod, "LEGACY_INDEX_SEARCH_CAP", 32)
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    payload = CommitPayload(
        events=[
            EventEntry(participants=["u1"], description="journal 正文", occurred_at=now)
        ]
    )
    for mismatch in ("round", "version"):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        sch = SqlSchedule(db)
        chat = event().chat
        chat_id = str(chat)
        job_id = await sch.schedule_linger(
            chat_id, fire_at=now + timedelta(hours=1), payload={}
        )
        sent_log = SqlSentLog(db)
        matched = idempotency_key(chat_id, job_id, 0)
        await sent_log.reserve(
            matched, round_id="r0", chat_id=chat_id, content="已确认"
        )
        await sent_log.commit(matched, "out-0")
        over_cap = idempotency_key(chat_id, job_id, 33)
        await sent_log.reserve(
            over_cap, round_id="r-over", chat_id=chat_id, content="未确认"
        )
        async with db.session() as s:
            await s.execute(
                sent_t.update().where(sent_t.c.key == over_cap).values(created_at=old)
            )
        outcomes = SqlJobOutcomes(db)
        completion_round = "correct-round"
        journal_round = "wrong-round" if mismatch == "round" else "correct-round"
        completion_version = 0
        journal_version = 1 if mismatch == "version" else 0
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id=completion_round,
            payload=None,
            pending_outcome="silent",
            forget_version=completion_version,
        )
        if journal_version != completion_version:
            from dxkuma_agent.storage.tables import chat_forget as cf_t

            async with db.transaction() as s:
                await s.execute(
                    cf_t.insert().values(chat_id=chat_id, version=journal_version)
                )
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id=journal_round,
            pending_outcome="silent",
            payload=payload_to_json(payload),
            senders=[["u1", "u"]],
            profiles=None,
            forget_version=journal_version,
            observed_at=now + timedelta(seconds=1),
        )
        try:
            await cleanup(db, FakeVectors(), days=30)
            completion = await outcomes.get(job_id)
        finally:
            await db.dispose()
        assert completion is not None
        assert completion.round_id == journal_round, mismatch
        assert completion.payload == payload_to_json(payload), mismatch
        assert completion.senders == [["u1", "u"]], mismatch
        assert completion.forget_version == journal_version, mismatch
        assert completion.pending_outcome == "uncertain", mismatch


async def test_forget_during_read_delay_drops_queued_input() -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    seen: list[list[str]] = []

    class Recording(Committer):
        async def execute(self, round, events, *a, **kw) -> None:
            seen.append([item.message_id for item in events])
            await super().execute(round, events, *a, **kw)

    svc, _ = service(Recording(), db=db, read_delay_base=0.2)
    try:
        await svc.submit(event())
        await asyncio.sleep(0.05)
        await forget_chat(db, FakeVectors(), str(event().chat))
        await svc._dispatcher.join()
        async with db.session() as s:
            events = (await s.execute(select(event_t))).all()
            archived = (await s.execute(select(archive_t))).all()
    finally:
        await svc.close()
        await db.dispose()
    assert seen == []
    assert events == []
    assert archived == []


async def test_cleanup_uncertain_keeps_execution_time_below_newer_journal() -> None:
    from datetime import UTC, timedelta

    from sqlalchemy import update

    from dxkuma_agent.storage.cleanup import _mark_job_uncertain
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import job_completion as jc_t
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-cleanup-old-completion"
    outcomes = SqlJobOutcomes(db)
    try:
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id="round-old",
            payload={"events": []},
            senders=[],
            profiles=[],
            pending_outcome="silent",
            forget_version=0,
        )
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-new",
            pending_outcome="silent",
            payload={"events": []},
            senders=[],
            profiles=[],
            forget_version=0,
            observed_at=datetime.now(UTC) + timedelta(seconds=1),
        )
        old_at = datetime.now(UTC) - timedelta(hours=2)
        new_at = old_at + timedelta(hours=1)
        async with db.session() as s:
            await s.execute(
                update(jc_t)
                .where(jc_t.c.job_id == job_id)
                .values(created_at=old_at, updated_at=old_at)
            )
            await s.execute(
                update(jr_t)
                .where(jr_t.c.job_id == job_id)
                .values(journal_at=new_at, updated_at=new_at)
            )
        async with db.transaction() as s:
            await _mark_job_uncertain(db, s, job_id, chat_id)
        selection = await outcomes.current_recovery(job_id)
        svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
        try:
            loaded = await svc._load_completion(job_id)
        finally:
            await svc.close()
    finally:
        await db.dispose()
    assert selection.source == "journal"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-new"
    assert loaded is not None and loaded.round_id == "round-new"


async def test_old_local_cache_does_not_override_newer_started_marker() -> None:
    from dxkuma_agent.storage.job_outcomes import JobCompletion, SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-cache-vs-started"
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.mark_started(
        job_id,
        chat_id=chat_id,
        round_id="round-new",
        owner_token="tok",
        forget_version=0,
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        svc._remember_pending(
            JobCompletion(
                job_id=job_id,
                chat_id=chat_id,
                outcome="pending",
                round_id="round-old",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        loaded = await svc._load_completion(job_id)
        stale_recorded = await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            round_id="round-old",
            pending_outcome="silent",
            senders=[],
            profiles=[],
            forget_version=0,
        )
        latest = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert loaded is not None
    assert loaded.round_id == "round-new"
    assert loaded.outcome == "uncertain"
    assert stale_recorded is False
    assert latest is None or latest.round_id != "round-old"


async def test_invalid_version_uncertain_does_not_override_current_recovery() -> None:
    from dxkuma_agent.storage.forget import bump_forget_version
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    chat_id = str(chat)
    job_id = "job-invalid-version-uncertain"
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.journal_pending(
        job_id,
        chat_id=chat_id,
        round_id="round-old",
        pending_outcome="uncertain",
        senders=[],
        profiles=[],
        forget_version=0,
    )
    async with db.transaction() as s:
        await bump_forget_version(db, s, chat_id)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="silent",
        pending_outcome="silent",
        round_id="round-new",
        senders=[],
        profiles=[],
        forget_version=1,
    )
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        completion = await svc._load_completion(job_id)
        assert completion is not None
        assert completion.round_id == "round-new"
        recovered = await svc._recover_job_memory(completion)
        stored = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert recovered == "silent"
    assert stored is not None
    assert stored.outcome == "silent"
    assert stored.round_id == "round-new"


async def test_callback_no_payload_recovery_reports_final_not_memory_recovered() -> (
    None
):
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = event().chat
    outcomes = SqlJobOutcomes(db)
    job_id = "job-callback-no-payload"
    assert await outcomes.journal_pending(
        job_id,
        chat_id=str(chat),
        round_id="round-journal",
        pending_outcome="silent",
        payload=None,
        forget_version=0,
    )
    svc, audit = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        result = await svc.callback_tick(chat, "后台结果", job_id=job_id)
        completion = await outcomes.get(job_id)
        recovered = [row for row in audit.rows if row["kind"] == "callback_recovered"]
    finally:
        await svc.close()
        await db.dispose()
    assert result
    assert completion is not None and completion.outcome == "silent"
    assert recovered[-1]["send_state"] == "silent"


async def test_same_round_terminal_completion_beats_later_journal() -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import update

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import job_recovery as jr_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-same-round-terminal"
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="pending",
        pending_outcome="silent",
        round_id="round-one",
        senders=[],
        profiles=[],
        forget_version=0,
    )
    assert await outcomes.journal_pending(
        job_id,
        chat_id=chat_id,
        round_id="round-one",
        pending_outcome="silent",
        senders=[],
        profiles=[],
        forget_version=0,
    )
    async with db.transaction() as s:
        await s.execute(
            update(jr_t)
            .where(jr_t.c.job_id == job_id)
            .values(journal_at=datetime.now(UTC) + timedelta(hours=1))
        )
    assert await outcomes.record(
        job_id,
        chat_id=chat_id,
        outcome="silent",
        pending_outcome="silent",
        round_id="round-one",
        senders=[],
        profiles=[],
        forget_version=0,
    )
    stored = await outcomes.get(job_id)
    selection = await outcomes.current_recovery(job_id)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        loaded = await svc._load_completion(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert stored is not None and stored.outcome == "silent"
    assert selection.source == "completion"
    assert selection.completion is not None
    assert selection.completion.outcome == "silent"
    assert selection.has_completion is True
    assert loaded is not None and loaded.outcome == "silent"


async def test_record_rejects_unidentified_pending_with_explicit_started() -> None:
    from dxkuma_agent.storage.job_outcomes import JobRecovery, SqlJobOutcomes

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-unidentified-pending"
    outcomes = SqlJobOutcomes(db)
    try:
        assert await outcomes.mark_started(
            job_id,
            chat_id=chat_id,
            round_id="round-real",
            owner_token="tok",
            forget_version=0,
        )
        recorded = await outcomes.record(
            JobRecovery(
                job_id=job_id,
                chat_id=chat_id,
                round_id=None,
                outcome="pending",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        selection = await outcomes.current_recovery(job_id)
    finally:
        await db.dispose()
    assert recorded is False
    assert selection.source == "started"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-real"


async def test_cache_writeback_rechecks_journal_created_after_read(
    monkeypatch,
) -> None:
    from dxkuma_agent.storage.job_outcomes import JobCompletion, SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-cache-writeback-journal"
    outcomes = SqlJobOutcomes(db)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    original_record = SqlJobOutcomes.record
    raced = {"done": False}

    async def racing_record(self, recovery=None, **kwargs):
        if not raced["done"]:
            raced["done"] = True
            assert await outcomes.journal_pending(
                job_id,
                chat_id=chat_id,
                round_id="round-new",
                pending_outcome="silent",
                senders=[],
                profiles=[],
                forget_version=0,
            )
        return await original_record(self, recovery, **kwargs)

    monkeypatch.setattr(SqlJobOutcomes, "record", racing_record)
    try:
        svc._remember_pending(
            JobCompletion(
                job_id=job_id,
                chat_id=chat_id,
                outcome="pending",
                round_id="round-old",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        loaded = await svc._load_completion(job_id)
        selection = await outcomes.current_recovery(job_id)
        stored = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert raced["done"] is True
    assert loaded is not None
    assert loaded.round_id == "round-new"
    assert selection.source == "journal"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-new"
    assert stored is None or stored.round_id != "round-old"


async def test_uncertain_missing_round_ids_are_not_treated_as_same_round() -> None:
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-none-round-uncertain"
    outcomes = SqlJobOutcomes(db)
    try:
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="pending",
            pending_outcome="silent",
            round_id=None,
            senders=[],
            profiles=[],
            forget_version=0,
        )
        assert await outcomes.record(
            job_id,
            chat_id=chat_id,
            outcome="silent",
            pending_outcome="silent",
            round_id=None,
            senders=[],
            profiles=[],
            forget_version=0,
        )
        from datetime import UTC, datetime

        from dxkuma_agent.storage.tables import job_recovery as jr_t

        async with db.transaction() as s:
            await s.execute(
                jr_t.insert().values(
                    job_id=job_id,
                    chat_id=chat_id,
                    journal_round_id=None,
                    journal_pending_outcome="uncertain",
                    journal_forget_version=0,
                    journal_at=datetime(2020, 1, 1, tzinfo=UTC),
                    updated_at=datetime.now(UTC),
                )
            )
            state = await outcomes.recovery_state(job_id, s)
    finally:
        await db.dispose()
    assert state.round_id is None
    assert state.present is True
    assert state.uncertain is False


async def test_forget_during_ack_prevents_old_input_reaching_executor(
    monkeypatch,
) -> None:
    from dxkuma_agent.runner.transaction import RoundTransaction
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import archive as archive_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    seen: list[list[str]] = []

    class Recording(Committer):
        async def execute(self, round, events, *a, **kw) -> None:
            seen.append([item.message_id for item in events])
            await super().execute(round, events, *a, **kw)

    original_ack = RoundTransaction.ack

    async def ack_then_forget(self) -> None:
        await original_ack(self)
        await forget_chat(db, FakeVectors(), str(event().chat))

    monkeypatch.setattr(RoundTransaction, "ack", ack_then_forget)
    svc, audit = service(Recording(), db=db, sent_log=SqlSentLog(db))
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            events = (await s.execute(select(event_t))).all()
            archived = (await s.execute(select(archive_t))).all()
    finally:
        await svc.close()
        await db.dispose()
    assert seen == []
    assert events == []
    assert archived == []
    assert any(row["kind"] == "round_ack" for row in audit.rows)


async def test_missing_observed_at_does_not_override_explicit_journal() -> None:
    from dxkuma_agent.storage.job_outcomes import JobRecovery, SqlJobOutcomes

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-missing-observed-journal"
    outcomes = SqlJobOutcomes(db)
    try:
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-new",
            pending_outcome="silent",
            senders=[],
            profiles=[],
            forget_version=0,
        )
        recorded = await outcomes.record(
            JobRecovery(
                job_id=job_id,
                chat_id=chat_id,
                round_id="round-old",
                outcome="pending",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        selection = await outcomes.current_recovery(job_id)
        stored = await outcomes.get(job_id)
    finally:
        await db.dispose()
    assert recorded is False
    assert stored is None
    assert selection.source == "journal"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-new"


async def test_memory_failure_without_observed_at_cannot_override_newer_journal() -> (
    None
):
    from dxkuma_agent.storage.job_outcomes import JobRecovery, SqlJobOutcomes
    from dxkuma_agent.storage.sent_log import SqlSentLog

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-memory-failure-missing-observed"
    outcomes = SqlJobOutcomes(db)
    svc, _ = service(Committer(), db=db, sent_log=SqlSentLog(db))
    try:
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-new",
            pending_outcome="silent",
            senders=[],
            profiles=[],
            forget_version=0,
        )
        applied = await svc._record_memory_failure(
            JobRecovery(
                job_id=job_id,
                chat_id=chat_id,
                round_id="round-old",
                outcome="pending",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        selection = await outcomes.current_recovery(job_id)
        stored = await outcomes.get(job_id)
    finally:
        await svc.close()
        await db.dispose()
    assert applied is False
    assert stored is None
    assert selection.source == "journal"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-new"


async def test_missing_observed_at_stage_cannot_override_explicit_journal() -> None:
    from dxkuma_agent.storage.job_outcomes import JobRecovery, SqlJobOutcomes

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat_id = str(event().chat)
    job_id = "job-missing-observed-stage-journal"
    outcomes = SqlJobOutcomes(db)
    try:
        assert await outcomes.journal_pending(
            job_id,
            chat_id=chat_id,
            round_id="round-new",
            pending_outcome="silent",
            senders=[],
            profiles=[],
            forget_version=0,
        )
        staged = await outcomes.stage(
            JobRecovery(
                job_id=job_id,
                chat_id=chat_id,
                round_id="round-old",
                outcome="pending",
                pending_outcome="silent",
                forget_version=0,
            )
        )
        selection = await outcomes.current_recovery(job_id)
        stored = await outcomes.get(job_id)
    finally:
        await db.dispose()
    assert staged is False
    assert stored is None
    assert selection.source == "journal"
    assert selection.completion is not None
    assert selection.completion.round_id == "round-new"


async def test_missing_observed_at_terminal_record_cannot_override_newer_source() -> (
    None
):
    from dxkuma_agent.storage.job_outcomes import JobRecovery, SqlJobOutcomes

    for origin in ("mark_started", "journal_pending", "stage"):
        db = Database("sqlite+aiosqlite://")
        await db.create_all()
        outcomes = SqlJobOutcomes(db)
        job_id = f"job-terminal-missing-observed-{origin}"
        chat_id = str(event().chat)
        try:
            if origin == "mark_started":
                created = await outcomes.mark_started(
                    job_id,
                    chat_id=chat_id,
                    round_id="round-new",
                    forget_version=0,
                )
            elif origin == "journal_pending":
                created = await outcomes.journal_pending(
                    job_id,
                    chat_id=chat_id,
                    round_id="round-new",
                    pending_outcome="silent",
                    forget_version=0,
                )
            else:
                created = await outcomes.stage(
                    JobRecovery(
                        job_id=job_id,
                        chat_id=chat_id,
                        round_id="round-new",
                        pending_outcome="silent",
                        forget_version=0,
                    )
                )
            assert created is True
            applied = await outcomes.record(
                JobRecovery(
                    job_id=job_id,
                    chat_id=chat_id,
                    round_id="round-old",
                    outcome="silent",
                    forget_version=0,
                )
            )
            selection = await outcomes.current_recovery(job_id)
            stored = await outcomes.get(job_id)
        finally:
            await db.dispose()
        assert applied is False
        if origin == "stage":
            assert stored is not None
            assert stored.round_id == "round-new"
            assert stored.outcome == "pending"
        else:
            assert stored is None
        assert selection.completion is not None
        assert selection.completion.round_id == "round-new"


async def test_drive_tick_drops_forgotten_prefetched_intents() -> None:
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.drive import SqlDrive

    class Vec:
        async def delete(self, collection: str, id: str) -> None: ...

    seen: list[str] = []

    class Capture:
        async def execute(self, round, events, tx, note=None, preamble="", *a, **kw):
            seen.append(preamble)
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="drive",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    try:
        chat_id = str(event().chat)
        await drive.note_intent(chat_id, "OLDINTENT")
        stale = await drive.due_intents(chat_id, datetime.now(UTC))
        assert stale and "OLDINTENT" in stale[0]["content"]
        await forget_chat(db, Vec(), chat_id)
        svc, _ = service(Capture(), db=db, drive=drive)
        await svc.drive_tick(event().chat, "u1", TriggerPath.DRIVE_TICK, stale)
    finally:
        await db.dispose()
    assert seen and all("OLDINTENT" not in text for text in seen)


async def test_drive_expects_reply_preserves_override_and_silent_advances_due() -> None:
    from datetime import timedelta

    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.drive import SqlDrive

    class Ask:
        async def execute(self, round, events, tx, note=None, preamble="", *a, **kw):
            key = await tx.send("还在吗？", expects_reply=True)
            await tx.sent(key, "out-ask")
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="ask",
                            occurred_at=datetime.now(UTC),
                        )
                    ],
                    sent=[
                        SentEntry(
                            message_id="out-ask",
                            content="还在吗？",
                            chat_id=round.chat_id,
                            sent_at=datetime.now(UTC),
                            expects_reply=True,
                        )
                    ],
                )
            )

    class Silent:
        async def execute(self, round, events, tx, note=None, preamble="", *a, **kw):
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="silent",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    try:
        now = datetime.now(UTC)
        await drive.reset(str(event().chat), now=now, base_seconds=0)
        svc, _ = service(Ask(), db=db, drive=drive)
        await svc.drive_tick(event().chat, "u1", TriggerPath.DRIVE_TICK, [])
        state = (await drive.due(now + timedelta(days=1)))[0]
        assert state["override_until"] is not None

        # 普通 reactive 回复同样应保留 expects_reply 的短窗 override。
        await drive.reset(str(event().chat), now=now, base_seconds=3600)
        await svc._run(
            Batch(str(event().chat), [event()]),
            event().chat,
            "u1",
            GateKind.EVENT,
            TriggerPath.REACTIVE,
            round_trigger=TriggerKind.MESSAGE,
            skip_delay=True,
        )
        state = (await drive.due(now + timedelta(days=1)))[0]
        assert state["override_until"] is not None

        # 合法沉默也要推进 next_due_at，不能继续停在已到期时间上。
        db2 = Database("sqlite+aiosqlite://")
        await db2.create_all()
        drive2 = SqlDrive(db2)
        try:
            await drive2.reset(str(event().chat), now=now, base_seconds=0)
            svc2, _ = service(Silent(), db=db2, drive=drive2)
            await svc2.drive_tick(event().chat, "u1", TriggerPath.DRIVE_TICK, [])
            assert await drive2.due(now + timedelta(seconds=1)) == []
        finally:
            await db2.dispose()
    finally:
        await db.dispose()


async def test_forget_keeps_settled_cost_budget() -> None:
    from dxkuma_agent.storage.cleanup import forget_chat
    from dxkuma_agent.storage.cost import SqlCost

    class Vec:
        async def delete(self, collection: str, id: str) -> None: ...

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    try:
        chat_id = str(event().chat)
        await cost.add("proactive", amount=1.0, chat_id=chat_id)
        assert await cost.over("proactive", 1)
        await forget_chat(db, Vec(), chat_id)
        assert await cost.over("proactive", 1)
        assert await cost.used("proactive") == 1.0
    finally:
        await db.dispose()


async def test_sqlite_second_ordinary_turn_has_no_timezone_error() -> None:
    from dxkuma_agent.storage.memory_read import SqlMemory

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    svc, audit = service(Committer(), db=db, memory=SqlMemory(db, FakeVectors()))
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        second = event()
        second.message_id = "m2"
        second.text = "again"
        await svc.submit(second)
        await svc._dispatcher.join()
        assert not svc._dispatcher.errors
        kinds = [row["kind"] for row in audit.rows]
        assert kinds.count("round_archived") == 2
    finally:
        await svc.close()
        await db.dispose()


async def test_queue_timeout_sends_busy_reply_to_human() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    class Blocking:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            started.set()
            await release.wait()
            await Committer().execute(round, events, tx)

    class Bot:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict]] = []

        async def call_api(self, action: str, **params):
            self.calls.append((action, params))
            return {"message_id": "busy"}

    bot = Bot()
    svc, audit = service(
        Blocking(),
        concurrency=1,
        transport_for=lambda _chat: bot,
    )
    svc._dispatcher._queue_wait = 0.05
    second = InboundEvent(
        message_id="m2",
        chat=ChatKey("test", Scope.PRIVATE, "c2"),
        sender_id="u2",
        sender_name="v",
        text="在吗",
    )
    try:
        await svc.submit(event())
        await asyncio.wait_for(started.wait(), timeout=1.0)
        await svc.submit(second)
        await asyncio.sleep(0.15)
        assert bot.calls and bot.calls[0][0] == "send_private_msg"
        assert bot.calls[0][1]["user_id"] == "c2"
        assert any(row["kind"] == "queue_busy" for row in audit.rows)
    finally:
        release.set()
        await svc._dispatcher.join()
        await svc.close()


async def test_unreplied_slow_interrupt_failure_drops_memory_and_transcript() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.ingest import SqlIngestJobs
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import archive as archive_t

    class Boom:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            raise RuntimeError("model down")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, audit = service(Boom(), db=db, presence=pres)
        ev = event()
        ev.text = "EPHEMERAL"
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert (await s.execute(select(event_t))).all() == []
            assert (await s.execute(select(archive_t))).all() == []
        acks = [r for r in audit.rows if r["kind"] == "round_ack"]
        assert len(acks) == 1
        assert "transcript" not in acks[0]
        assert acks[0].get("retention") == "ephemeral"
        assert await SqlIngestJobs(db).pending() == []
    finally:
        await db.dispose()


async def test_silent_slow_interrupt_scrubs_ack_transcript() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import archive as archive_t

    class Silent:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            await tx.commit(
                CommitPayload(
                    events=[
                        EventEntry(
                            participants=["u1"],
                            description="hi",
                            occurred_at=datetime.now(UTC),
                        )
                    ]
                )
            )

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    try:
        await pres.bump_unlock("test:private:c1", events=30)
        svc, audit = service(Silent(), db=db, presence=pres)
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.EVENT,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.SLOW_INTERRUPT,
            skip_delay=True,
        )
        async with db.session() as s:
            assert (await s.execute(select(event_t))).all() == []
            assert (await s.execute(select(archive_t))).all() == []
        acks = [r for r in audit.rows if r["kind"] == "round_ack"]
        assert len(acks) == 1
        assert "transcript" not in acks[0]
        assert acks[0].get("transcript_purged") is True
    finally:
        await db.dispose()


async def test_write_failure_enqueues_retryable_recovery_job(monkeypatch) -> None:
    from dxkuma_agent.runner.recovery import consume_ingest_jobs
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.ingest import SqlIngestJobs

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    svc, _ = service(Committer(), db=db, audit=audit)
    try:

        async def boom(*args, **kwargs):
            raise RuntimeError("write down")

        with monkeypatch.context() as mp:
            mp.setattr("dxkuma_agent.runner.service.write_commit", boom)
            mp.setattr("dxkuma_agent.runner.recovery.write_commit", boom)
            await svc.submit(event())
            await svc._dispatcher.join()
        jobs = SqlIngestJobs(db)
        pending = await jobs.pending()
        assert len(pending) == 1
        assert pending[0]["last_error"] == "RuntimeError"
        await consume_ingest_jobs(db, audit)
        async with db.session() as s:
            rows = (await s.execute(select(event_t))).all()
        assert len(rows) == 1
        assert await jobs.pending() == []
    finally:
        await svc.close()
        await db.dispose()


async def test_cost_pool_follows_trigger_path() -> None:
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.cost import SqlCost

    class Boom:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            raise RuntimeError("stop after admission")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    cases = [
        (TriggerPath.REACTIVE, TriggerKind.MESSAGE, "reply"),
        (TriggerPath.CALLBACK, TriggerKind.CALLBACK, "reply"),
        (TriggerPath.DRIVE_TICK, TriggerKind.DRIVE, "proactive"),
        (TriggerPath.IMMEDIATE_FOLLOWUP, TriggerKind.FOLLOWUP, "proactive"),
        (TriggerPath.ENVIRONMENT_SIGNAL, TriggerKind.ENVIRONMENT, "proactive"),
    ]
    try:
        for path, trigger, pool in cases:
            before_reply = await cost.used("reply")
            before_proactive = await cost.used("proactive")
            svc, _ = service(Boom(), cost=cost)
            await svc._run(
                Batch(str(event().chat), [event()]),
                event().chat,
                "u1",
                None,
                path,
                round_trigger=trigger,
                skip_delay=True,
            )
            assert await cost.used("reply") == before_reply + (
                1.0 if pool == "reply" else 0.0
            ), path
            assert await cost.used("proactive") == before_proactive + (
                1.0 if pool == "proactive" else 0.0
            ), path
    finally:
        await db.dispose()


async def test_service_embedding_metering_counts_calls_and_tokens() -> None:
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.memory_read import SqlMemory
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    emb, vec = FakeEmbedder(), FakeVectors()
    svc, _ = service(
        Committer(),
        db=db,
        embedder=emb,
        vectors=vec,
        memory=SqlMemory(db, vec),
        cost=cost,
    )
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            rows = (
                (await s.execute(select(cost_t).where(cost_t.c.pool == "embedding")))
                .mappings()
                .all()
            )
    finally:
        await svc.close()
        await db.dispose()
    assert len(emb.calls) == 3
    assert tokens_positive(rows)
    assert sum(float(row["amount"]) for row in rows) == 3.0
    assert {row["chat_id"] for row in rows} == {str(event().chat)}


def tokens_positive(rows) -> bool:
    return all(int(row["tokens"]) > 0 for row in rows)


async def test_synthetic_events_do_not_increase_sender_count() -> None:
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.presence import SqlPresence
    from dxkuma_agent.storage.tables import chat_unlock as unlock_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    pres = SqlPresence(db)
    chat = ChatKey("test", Scope.PRIVATE, "c1")
    synthetic = InboundEvent(
        message_id="sys:1",
        chat=chat,
        sender_id="",
        sender_name="",
        text="poke",
        synthetic=True,
    )
    svc, _ = service(Committer(), db=db, presence=pres)
    try:
        await svc._run(
            Batch(str(chat), [synthetic]),
            chat,
            "",
            None,
            TriggerPath.ENVIRONMENT_SIGNAL,
            round_trigger=TriggerKind.ENVIRONMENT,
            skip_delay=True,
        )
        async with db.session() as s:
            row = (
                (
                    await s.execute(
                        select(unlock_t).where(unlock_t.c.chat_id == str(chat))
                    )
                )
                .mappings()
                .one()
            )
    finally:
        await db.dispose()
    assert row["sender_count"] == 0


async def test_linger_tick_timeout_drops_claimed_job_instead_of_retrying() -> None:
    from datetime import timedelta

    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    now = datetime.now(UTC)
    svc, _ = service(Committer(), db=db, schedule=sch, rng=lambda: 0.0)
    try:
        job_id = await sch.schedule_linger(
            str(chat),
            fire_at=now - timedelta(seconds=1),
            payload={
                "platform": chat.platform,
                "scope": chat.scope.value,
                "native_id": chat.native_id,
                "actor": "u1",
            },
        )
        jobs = await sch.due(now)
        async with svc._dispatcher.exclusive(str(chat)) as admitted:
            assert admitted
            await svc.linger_tick(dict(jobs[0]))
        assert await sch.due(now + timedelta(seconds=1)) == []
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
    finally:
        await svc.close()
        await db.dispose()
    assert state == "done"


async def test_linger_busy_with_memory_failure_stays_pending(monkeypatch) -> None:
    from datetime import UTC, timedelta

    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.schedule import SqlSchedule
    from dxkuma_agent.storage.sent_log import SqlSentLog
    from dxkuma_agent.storage.tables import scheduled_job as job_t
    from dxkuma_agent.storage.tables import sent as sent_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("db down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    chat = event().chat
    chat_id = str(chat)
    now = datetime.now(UTC)
    job_id = await sch.schedule_linger(
        chat_id,
        fire_at=now - timedelta(seconds=1),
        payload={
            "platform": chat.platform,
            "scope": chat.scope.value,
            "native_id": chat.native_id,
            "actor": "u1",
        },
    )
    jobs = await sch.due(now)
    sender = JobSender()
    svc, _ = service(
        sender,
        db=db,
        sent_log=SqlSentLog(db),
        schedule=sch,
        rng=lambda: 1.0,
    )
    try:
        await svc.linger_tick(dict(jobs[0]))
        assert len(sender.rounds) == 1
        due = await sch.due(now)
        assert len(due) == 1
        async with svc._dispatcher.exclusive(chat_id) as admitted:
            assert admitted
            await svc.linger_tick(dict(due[0]))
            async with db.session() as s:
                state = (
                    await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
                ).scalar_one()
                events = len((await s.execute(select(event_t))).all())
                sends = len((await s.execute(select(sent_t))).all())
            completion = await SqlJobOutcomes(db).get(job_id)
            assert state == "pending"
            assert events == 0
            assert sends == 1
            assert completion is not None and completion.outcome == "memory_failed"
            assert len(await sch.due(now)) == 1
        await svc.linger_tick(dict(due[0]))
        async with db.session() as s:
            state = (
                await s.execute(select(job_t.c.state).where(job_t.c.id == job_id))
            ).scalar_one()
            events = len((await s.execute(select(event_t))).all())
            sends = len((await s.execute(select(sent_t))).all())
        assert state == "done"
        assert events == 1
        assert sends == 1
        assert len(sender.rounds) == 1
        assert await sch.due(now) == []
    finally:
        await svc.close()
        await db.dispose()


async def test_periodic_linger_uses_proactive_cost_pool() -> None:
    from dxkuma_agent.gating.pipeline import TriggerKind as GateKind
    from dxkuma_agent.gating.pipeline import TriggerPath
    from dxkuma_agent.runner.dispatcher import Batch
    from dxkuma_agent.runner.state import TriggerKind
    from dxkuma_agent.storage.cost import SqlCost

    class Boom:
        async def execute(self, round, events, tx, *args, **kwargs) -> None:
            raise RuntimeError("stop after admission")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    svc, _ = service(Boom(), db=db, cost=cost)
    try:
        before_reply = await cost.used("reply")
        before_proactive = await cost.used("proactive")
        ev = event()
        await svc._run(
            Batch(str(ev.chat), [ev]),
            ev.chat,
            ev.sender_id,
            GateKind.PERIODIC,
            TriggerPath.SLOW_INTERRUPT,
            round_trigger=TriggerKind.FOLLOWUP,
            skip_delay=True,
        )
        assert await cost.used("reply") == before_reply
        assert await cost.used("proactive") == before_proactive + 1.0
    finally:
        await db.dispose()


async def test_embedding_charged_when_vector_upsert_fails() -> None:
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.memory_read import SqlMemory
    from dxkuma_agent.storage.tables import cost as cost_t

    class FailingVectors(FakeVectors):
        async def upsert(self, collection, id, vector, payload) -> None:
            raise RuntimeError("vectors down")

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    emb = FakeEmbedder()
    vec = FailingVectors()
    svc, _ = service(
        Committer(),
        db=db,
        embedder=emb,
        vectors=vec,
        memory=SqlMemory(db, vec),
        cost=cost,
    )
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            rows = (
                (await s.execute(select(cost_t).where(cost_t.c.pool == "embedding")))
                .mappings()
                .all()
            )
    finally:
        await svc.close()
        await db.dispose()
    assert len(emb.calls) == 3
    assert sum(float(row["amount"]) for row in rows) == 3.0
    assert tokens_positive(rows)


async def test_archive_skipped_before_embedding_does_not_charge() -> None:
    from dxkuma_agent.storage.archive import ArchiveEntry, write_archive
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.tables import cost as cost_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    cost = SqlCost(db)
    emb = FakeEmbedder()
    try:
        written = await write_archive(
            db,
            [
                ArchiveEntry(
                    chat_id=str(event().chat),
                    role="user",
                    sender_id="u1",
                    content="旧遗忘版本",
                    occurred_at=datetime.now(UTC),
                    kind="turn",
                    seq=0,
                )
            ],
            vectors=FakeVectors(),
            embedder=emb,
            forget_version=99,
            cost=cost,
        )
        async with db.session() as s:
            rows = (
                (await s.execute(select(cost_t).where(cost_t.c.pool == "embedding")))
                .mappings()
                .all()
            )
    finally:
        await db.dispose()
    assert written == 0
    assert emb.calls == []
    assert rows == []


async def test_immediate_recovery_success_marks_ingest_job_ingested(
    monkeypatch,
) -> None:
    import dxkuma_agent.runner.service as service_mod
    from dxkuma_agent.storage.audit import SqlAudit
    from dxkuma_agent.storage.ingest import SqlIngestJobs
    from dxkuma_agent.storage.tables import ingest_job as ingest_job_t

    original_write = service_mod.write_commit
    failed = [False]

    async def fail_once(*args, **kwargs) -> None:
        if not failed[0]:
            failed[0] = True
            raise RuntimeError("write down")
        await original_write(*args, **kwargs)

    monkeypatch.setattr(service_mod, "write_commit", fail_once)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    svc, _ = service(Committer(), db=db, audit=audit)
    try:
        await svc.submit(event())
        await svc._dispatcher.join()
        async with db.session() as s:
            rows = (await s.execute(select(ingest_job_t))).mappings().all()
            events = (await s.execute(select(event_t))).all()
        assert len(events) == 1
        assert len(rows) == 1
        assert rows[0]["state"] == "ingested"
        assert rows[0]["attempts"] == 1
        assert rows[0]["last_error"] == "write_failed"
        assert await SqlIngestJobs(db).pending() == []
    finally:
        await svc.close()
        await db.dispose()
