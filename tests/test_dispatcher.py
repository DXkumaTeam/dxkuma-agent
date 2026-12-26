import asyncio

import pytest

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.runner.dispatcher import Batch, Dispatcher, QueueFull


def event(chat: str, text: str = "hi") -> InboundEvent:
    return InboundEvent(
        message_id=text,
        chat=ChatKey("test", Scope.PRIVATE, chat),
        sender_id="u1",
        sender_name="u",
        text=text,
    )


def make(handler, *, concurrency: int = 1, limit: int = 10) -> Dispatcher:
    return Dispatcher(
        handler, concurrency=concurrency, queue_limit=limit, debounce_seconds=0
    )


async def test_batches_same_chat_while_running() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    batches: list[list[str]] = []

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])
        if len(batches) == 1:
            started.set()
            await release.wait()

    d = make(handler)
    await d.submit(event("c1", "a"))
    await started.wait()
    await d.submit(event("c1", "b"))
    release.set()
    await d.join()
    assert batches == [["a"], ["b"]]


async def test_handler_error_keeps_processing_pending() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    batches: list[list[str]] = []

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])
        if len(batches) == 1:
            started.set()
            await release.wait()
            raise RuntimeError("boom")

    d = make(handler)
    await d.submit(event("c1", "1"))
    await started.wait()
    await d.submit(event("c1", "2"))
    release.set()
    await d.join()
    assert batches == [["1"], ["2"]]
    assert any(isinstance(e, RuntimeError) for e in d.errors)
    assert not d.busy("test:private:c1")


async def test_has_pending_only_counts_humans() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def handler(batch: Batch) -> None:
        started.set()
        await release.wait()

    d = make(handler)
    await d.submit(event("c1", "a"))
    await started.wait()
    key = str(ChatKey("test", Scope.PRIVATE, "c1"))
    bot = event("c1", "b")
    bot.is_bot = True
    await d.submit(bot)
    assert d.has_pending(key) is False
    await d.submit(event("c1", "c"))
    assert d.has_pending(key) is True
    release.set()
    await d.join()
    assert d.has_pending(key) is False


async def test_global_concurrency() -> None:
    active = 0
    peak = 0

    async def handler(batch: Batch) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1

    d = make(handler, concurrency=1, limit=4)
    await d.submit(event("c1"))
    await d.submit(event("c2"))
    await d.join()
    assert peak == 1


async def test_queue_limit() -> None:
    async def handler(batch: Batch) -> None:
        await asyncio.sleep(0)

    d = make(handler, limit=1)
    await d.submit(event("c1"))
    with pytest.raises(QueueFull):
        await d.submit(event("c2"))
    await d.join()


async def test_close_cancels() -> None:
    async def handler(batch: Batch) -> None:
        await asyncio.sleep(10)

    d = make(handler)
    await d.submit(event("c1"))
    await asyncio.sleep(0)
    await d.close()


async def test_close_waits_for_exclusive_holder() -> None:
    async def handler(batch: Batch) -> None:
        await asyncio.sleep(0)

    d = make(handler)
    entered = asyncio.Event()
    release = asyncio.Event()
    exited = False

    async def holder() -> None:
        nonlocal exited
        async with d.exclusive("test:private:c1") as admitted:
            assert admitted
            entered.set()
            await release.wait()
        exited = True

    holder_task = asyncio.create_task(holder())
    try:
        await entered.wait()
        closing = asyncio.create_task(d.close())
        await asyncio.sleep(0)
        assert not closing.done()
        assert d.busy("test:private:c1")
        release.set()
        await closing
        assert exited
        assert not d.busy("test:private:c1")
        async with d.exclusive("test:private:c2") as admitted:
            assert not admitted
    finally:
        release.set()
        await holder_task


async def test_queue_timeout_drops_waiter_and_notifies() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    dropped: list[list[str]] = []
    timed_out = asyncio.Event()

    async def handler(batch: Batch) -> None:
        started.set()
        await release.wait()

    async def on_timeout(events, reason: str) -> None:
        dropped.append([e.text for e in events])
        assert reason == "timeout"
        timed_out.set()

    d = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=10,
        debounce_seconds=0,
        queue_wait_seconds=0.05,
        on_timeout=on_timeout,
    )
    await d.submit(event("c1", "a"))
    await started.wait()
    await d.submit(event("c2", "late"))
    await asyncio.wait_for(timed_out.wait(), timeout=2.0)
    release.set()
    await d.join()
    assert dropped == [["late"]]


async def test_same_chat_queue_wait_counts_while_running() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    batches: list[list[str]] = []
    dropped: list[list[str]] = []
    timed_out = asyncio.Event()

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])
        started.set()
        await release.wait()

    async def on_timeout(events, reason: str) -> None:
        assert reason == "timeout"
        dropped.append([e.text for e in events])
        timed_out.set()

    d = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=10,
        debounce_seconds=0,
        queue_wait_seconds=0.05,
        on_timeout=on_timeout,
    )
    try:
        await d.submit(event("c1", "a"))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await d.submit(event("c1", "late"))
        await asyncio.wait_for(timed_out.wait(), timeout=2.0)
        release.set()
        await d.join()
    finally:
        release.set()
        await d.close()
    assert dropped == [["late"]]
    assert batches == [["a"]]


async def test_same_chat_multiple_deadlines_all_expire() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    batches: list[list[str]] = []
    dropped: list[list[str]] = []
    both_dropped = asyncio.Event()

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])
        started.set()
        await release.wait()

    async def on_timeout(events, reason: str) -> None:
        assert reason == "timeout"
        dropped.append([e.text for e in events])
        if len(dropped) == 2:
            both_dropped.set()

    d = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=10,
        debounce_seconds=0,
        queue_wait_seconds=0.15,
        on_timeout=on_timeout,
    )
    try:
        await d.submit(event("c1", "a"))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await d.submit(event("c1", "first"))
        await asyncio.sleep(0.07)
        await d.submit(event("c1", "second"))
        await asyncio.wait_for(both_dropped.wait(), timeout=2.0)
        release.set()
        await d.join()
    finally:
        release.set()
        await d.close()
    assert sorted(text for group in dropped for text in group) == ["first", "second"]
    assert batches == [["a"]]


async def test_debounce_and_cross_chat_wait_deadline_expires() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    batches: list[list[str]] = []
    dropped: list[list[str]] = []
    timed_out = asyncio.Event()

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])
        if batch.events[0].text == "holder":
            started.set()
            await release.wait()

    async def on_timeout(events, reason: str) -> None:
        assert reason == "timeout"
        dropped.append([e.text for e in events])
        timed_out.set()

    d = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=10,
        debounce_seconds=0.1,
        queue_wait_seconds=0.35,
        on_timeout=on_timeout,
    )
    try:
        await d.submit(event("c0", "holder"))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await d.submit(event("c1", "late"))
        await asyncio.wait_for(timed_out.wait(), timeout=2.0)
        release.set()
        await d.join()
    finally:
        release.set()
        await d.close()
    assert dropped == [["late"]]
    assert batches == [["holder"]]


async def test_debounce_expiry_reclaims_queue_slot() -> None:
    batches: list[list[str]] = []
    dropped: list[list[str]] = []
    timed_out = asyncio.Event()

    async def handler(batch: Batch) -> None:
        batches.append([e.text for e in batch.events])

    async def on_timeout(events, reason: str) -> None:
        assert reason == "timeout"
        dropped.append([e.text for e in events])
        timed_out.set()

    d = Dispatcher(
        handler,
        concurrency=1,
        queue_limit=1,
        debounce_seconds=0.1,
        queue_wait_seconds=0.03,
        on_timeout=on_timeout,
    )
    try:
        await d.submit(event("c1", "gone"))
        await asyncio.wait_for(timed_out.wait(), timeout=2.0)
        await asyncio.sleep(0.02)
        d._queue_wait = 0.5
        await d.submit(event("c2", "ok"))
        await d.join()
    finally:
        await d.close()
    assert dropped == [["gone"]]
    assert batches == [["ok"]]
