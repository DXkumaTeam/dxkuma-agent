from datetime import datetime

import pytest

from dxkuma_agent.memory.commit import CommitPayload, SentEntry
from dxkuma_agent.memory.sent_log import DuplicateSend, InMemorySentLog
from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.runner.state import Round, TriggerKind
from dxkuma_agent.runner.transaction import RoundTransaction, TransactionError


def make() -> tuple[RoundTransaction, Round]:
    r = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    return RoundTransaction(r, InMemorySentLog(), MemoryAudit(), max_sends=2), r


async def test_send_cap() -> None:
    tx, _ = make()
    await tx.send("a")
    await tx.send("b")
    with pytest.raises(TransactionError):
        await tx.send("c")


async def test_duplicate_reservation() -> None:
    tx, _ = make()
    key = await tx.send("a")
    with pytest.raises(DuplicateSend):
        await tx.sent_log.reserve(key, round_id=tx.round.id, chat_id="g:1", content="x")


async def test_send_failed_releases_and_records() -> None:
    tx, r = make()
    key = await tx.send("a")
    await tx.send_failed(key)
    assert tx.failed_keys == {key}
    assert r.sends == 0


async def test_concurrent_send_respects_hard_cap() -> None:
    import asyncio

    class SlowLog(InMemorySentLog):
        async def reserve(self, *args, **kwargs):
            await asyncio.sleep(0)
            return await super().reserve(*args, **kwargs)

    r = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, SlowLog(), MemoryAudit(), max_sends=1)
    results = await asyncio.gather(tx.send("a"), tx.send("b"), return_exceptions=True)
    assert sum(isinstance(x, TransactionError) for x in results) == 1
    assert r.sends == 1
    assert len(await tx.sent_log.by_round(r.id)) == 1


async def test_send_failed_returns_budget_only_once() -> None:
    tx, r = make()
    await tx.send("a")
    await tx.send("b")
    key = (await tx.sent_log.by_round(r.id))[0].key
    await tx.send_failed(key)
    await tx.send_failed(key)
    assert r.sends == 1


async def test_commit_requires_sent_coverage() -> None:
    tx, _ = make()
    key = await tx.send("a")
    await tx.sent(key, "m1")
    other = SentEntry(
        message_id="m2",
        content="a",
        chat_id="g:1",
        sent_at=datetime.now(),
    )
    with pytest.raises(ValueError, match="未覆盖"):
        await tx.commit(CommitPayload(sent=[other]))


async def test_close_without_commit_fails() -> None:
    tx, r = make()
    assert (await tx.close()).value == "failed"
    assert r.state.value == "failed"


async def test_full_flow() -> None:
    tx, r = make()
    key = await tx.send("a")
    await tx.sent(key, "m1")
    await tx.commit(
        CommitPayload(
            sent=[
                SentEntry(
                    message_id="m1",
                    content="a",
                    chat_id="g:1",
                    sent_at=datetime.now(),
                )
            ]
        )
    )
    assert (await tx.close()).value == "archived"
    assert r.committed


async def test_degrade_marks_round() -> None:
    tx, r = make()
    await tx.degrade("boom")
    assert r.degraded
    key = await tx.send("a")
    await tx.sent(key, "m1")
    await tx.commit(
        CommitPayload(
            sent=[
                SentEntry(
                    message_id="m1",
                    content="a",
                    chat_id="g:1",
                    sent_at=datetime.now(),
                )
            ]
        )
    )
    assert (await tx.close()).value == "archived"
    assert r.degraded


async def test_release_failure_keeps_budget_and_is_retryable() -> None:
    class Flaky(InMemorySentLog):
        def __init__(self) -> None:
            super().__init__()
            self.fail = True

        async def release(self, key: str) -> None:
            if self.fail:
                self.fail = False
                raise RuntimeError("db down")
            await super().release(key)

    r = Round(chat_id="g:1", trigger=TriggerKind.MESSAGE)
    tx = RoundTransaction(r, Flaky(), MemoryAudit(), max_sends=1)
    key = await tx.send("a")
    with pytest.raises(RuntimeError):
        await tx.send_failed(key)
    assert r.sends == 1
    assert len(await tx.sent_log.by_round(r.id)) == 1
    await tx.send_failed(key)
    assert r.sends == 0
    assert await tx.sent_log.by_round(r.id) == []
    await tx.send("b")
    assert r.sends == 1
