"""每 chat 单飞 + 防抖 + 全局并发上限。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from dxkuma_agent.domain import InboundEvent

logger = logging.getLogger(__name__)


class QueueFull(RuntimeError):
    pass


@dataclass(slots=True)
class Batch:
    chat_id: str
    events: list[InboundEvent] = field(default_factory=list)


Handler = Callable[[Batch], Awaitable[None]]
TimeoutHandler = Callable[[list[InboundEvent], str], Awaitable[None]]


@dataclass(slots=True)
class _Slot:
    pending: list[InboundEvent] = field(default_factory=list)
    deadlines: dict[int, float] = field(default_factory=dict)
    running: bool = False
    timer: asyncio.Task[None] | None = None
    expiry: asyncio.Task[None] | None = None


class Dispatcher:
    """一批事件先防抖；同 chat 回合运行期间的新事件并入下一批。"""

    def __init__(
        self,
        handler: Handler,
        *,
        concurrency: int,
        queue_limit: int,
        debounce_seconds: float,
        queue_wait_seconds: float = 60.0,
        on_timeout: TimeoutHandler | None = None,
    ) -> None:
        self._handler = handler
        self._concurrency = concurrency
        self._queue_limit = queue_limit
        self._debounce = debounce_seconds
        self._queue_wait = queue_wait_seconds
        self._on_timeout = on_timeout
        self._slots: dict[str, _Slot] = {}
        self._sem = asyncio.Semaphore(concurrency)
        self._tasks: set[asyncio.Task[None]] = set()
        self._exclusive_holders: list[
            tuple[asyncio.Task[object] | None, asyncio.Event]
        ] = []
        self._closed = False
        self.errors: list[BaseException] = []

    async def submit(self, event: InboundEvent) -> None:
        if self._closed:
            raise RuntimeError("dispatcher 已关闭")
        chat_id = str(event.chat)
        slot = self._slots.get(chat_id)
        if slot is None:
            if len(self._slots) >= self._queue_limit:
                if self._on_timeout is not None:
                    await self._on_timeout([event], "queue_full")
                    return
                raise QueueFull(chat_id)
            slot = _Slot()
            self._slots[chat_id] = slot
        slot.pending.append(event)
        if self._queue_wait > 0:
            slot.deadlines[id(event)] = (
                asyncio.get_running_loop().time() + self._queue_wait
            )
            self._schedule_expiry(chat_id)
        if slot.running or slot.timer is not None:
            return
        slot.timer = self._spawn(self._debounced(chat_id))

    def _schedule_expiry(self, chat_id: str) -> None:
        slot = self._slots.get(chat_id)
        if slot is None or self._queue_wait <= 0:
            return
        if slot.expiry is not None and not slot.expiry.done():
            slot.expiry.cancel()
        slot.expiry = None
        deadlines = [
            slot.deadlines[id(e)] for e in slot.pending if id(e) in slot.deadlines
        ]
        if not deadlines:
            return
        delay = max(0.0, min(deadlines) - asyncio.get_running_loop().time())
        slot.expiry = self._spawn(self._expire_pending(chat_id, delay))

    def _cancel_expiry(self, slot: _Slot) -> None:
        if slot.expiry is not None and not slot.expiry.done():
            slot.expiry.cancel()
        slot.expiry = None

    def _pop_expired(self, slot: _Slot, now: float) -> list[InboundEvent]:
        if self._queue_wait <= 0:
            return []
        expired: list[InboundEvent] = []
        kept: list[InboundEvent] = []
        for event in slot.pending:
            deadline = slot.deadlines.get(id(event))
            if deadline is not None and deadline <= now:
                expired.append(event)
                slot.deadlines.pop(id(event), None)
            else:
                # 未过期消息的截止时间必须保留，后续同批/防抖/槽等待仍受约束。
                kept.append(event)
        slot.pending = kept
        return expired

    async def _expire_pending(self, chat_id: str, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        if self._closed:
            return
        slot = self._slots.get(chat_id)
        if slot is None:
            return
        slot.expiry = None
        expired = self._pop_expired(slot, asyncio.get_running_loop().time())
        if expired:
            await self._timed_out(expired, "timeout")
        if slot.pending:
            self._schedule_expiry(chat_id)
        elif not slot.running:
            # 消息可能在防抖阶段就全部过期；空 slot 不能继续占用队列容量。
            if slot.timer is not None and not slot.timer.done():
                slot.timer.cancel()
            slot.timer = None
            if self._slots.get(chat_id) is slot:
                self._slots.pop(chat_id, None)

    def busy(self, chat_id: str) -> bool:
        slot = self._slots.get(chat_id)
        return bool(slot and slot.running)

    def _occupied(self, chat_id: str) -> bool:
        slot = self._slots.get(chat_id)
        return bool(slot and (slot.running or slot.timer is not None or slot.pending))

    async def _acquire_slot(self) -> None:
        if self._queue_wait > 0:
            await asyncio.wait_for(self._sem.acquire(), timeout=self._queue_wait)
        else:
            await self._sem.acquire()

    async def _timed_out(self, events: list[InboundEvent], reason: str) -> None:
        if self._on_timeout is not None:
            try:
                await self._on_timeout(events, reason)
            except Exception:
                logger.warning("排队超时回调失败", exc_info=True)

    @asynccontextmanager
    async def exclusive(self, chat_id: str) -> AsyncGenerator[bool]:
        """后台回合的原子占用：同 chat 单飞并计入全局并发。

        占用成功 yield True，并持有一个执行槽直至退出；该 chat 已有排队或运行
        中的回合时 yield False。占用期间新提交的消息会在释放后重新进入防抖队列。
        """
        if self._closed or self._occupied(chat_id):
            yield False
            return
        try:
            await self._acquire_slot()
        except TimeoutError:
            yield False
            return
        slot: _Slot | None = None
        try:
            if self._closed or self._occupied(chat_id):
                yield False
                return
            slot = self._slots.get(chat_id)
            if slot is None:
                slot = _Slot()
                self._slots[chat_id] = slot
            slot.running = True
            holder = asyncio.Event()
            entry: tuple[asyncio.Task[object] | None, asyncio.Event] = (
                asyncio.current_task(),
                holder,
            )
            self._exclusive_holders.append(entry)
            try:
                yield True
            finally:
                self._exclusive_holders.remove(entry)
                holder.set()
                slot.running = False
                if not slot.pending:
                    self._slots.pop(chat_id, None)
                elif not self._closed:
                    slot.timer = self._spawn(self._debounced(chat_id))
        finally:
            self._sem.release()

    def has_pending(self, chat_id: str) -> bool:
        """是否有真人事件已到但尚未成批（自主委托的起点闸用）。"""
        slot = self._slots.get(chat_id)
        return bool(slot and any(not e.is_bot for e in slot.pending))

    def drain_pending(self, chat_id: str) -> list[InboundEvent]:
        """取走尚未过期且未成批的事件（已读延迟窗内并入当前批）。"""
        slot = self._slots.get(chat_id)
        if slot is None:
            return []
        now = asyncio.get_running_loop().time()
        expired = self._pop_expired(slot, now)
        if expired and self._on_timeout is not None:
            self._spawn(self._timed_out(expired, "timeout"))
        events = list(slot.pending)
        slot.pending = []
        for event in events:
            slot.deadlines.pop(id(event), None)
        if not slot.pending:
            self._cancel_expiry(slot)
            if not slot.running:
                if slot.timer is not None and slot.timer.done():
                    slot.timer = None
                if slot.timer is None and self._slots.get(chat_id) is slot:
                    self._slots.pop(chat_id, None)
        return events

    async def _debounced(self, chat_id: str) -> None:
        slot = self._slots.get(chat_id)
        if slot is None:
            return
        try:
            await asyncio.sleep(self._debounce)
            if self._slots.get(chat_id) is not slot:
                return
            slot.timer = None
            if slot.pending and not slot.running and not self._closed:
                slot.running = True
                self._spawn(self._run(chat_id))
        finally:
            slot.timer = None
            if (
                not slot.running
                and not slot.pending
                and not slot.deadlines
                and self._slots.get(chat_id) is slot
            ):
                self._slots.pop(chat_id, None)

    async def _run(self, chat_id: str) -> None:
        slot = self._slots[chat_id]
        loop = asyncio.get_running_loop()
        try:
            while slot.pending and not self._closed:
                self._cancel_expiry(slot)
                expired = self._pop_expired(slot, loop.time())
                if expired:
                    await self._timed_out(expired, "timeout")
                if not slot.pending:
                    break
                batch_events = list(slot.pending)
                slot.pending = []
                deadlines: dict[int, float] = {}
                for event in batch_events:
                    deadline = slot.deadlines.pop(id(event), None)
                    if deadline is not None:
                        deadlines[id(event)] = deadline
                admitted = False
                while batch_events:
                    if self._queue_wait > 0 and deadlines:
                        now = loop.time()
                        expired_now = [
                            event
                            for event in batch_events
                            if deadlines.get(id(event), now + 1.0) <= now
                        ]
                        if expired_now:
                            expired_ids = {id(event) for event in expired_now}
                            batch_events = [
                                event
                                for event in batch_events
                                if id(event) not in expired_ids
                            ]
                            await self._timed_out(expired_now, "timeout")
                            continue
                        remaining = min(
                            deadlines.get(id(event), now + self._queue_wait) - now
                            for event in batch_events
                        )
                        try:
                            await asyncio.wait_for(
                                self._sem.acquire(), timeout=max(0.0, remaining)
                            )
                            admitted = True
                        except TimeoutError:
                            now = loop.time()
                            expired_now = [
                                event
                                for event in batch_events
                                if deadlines.get(id(event), now + 1.0) <= now
                            ]
                            if not expired_now:
                                # 时钟/调度精度导致最早截止尚未过线：按已等待
                                # 最久者丢弃，避免无界重试。
                                earliest = min(
                                    batch_events,
                                    key=lambda event: deadlines.get(id(event), now),
                                )
                                expired_now = [earliest]
                            expired_ids = {id(event) for event in expired_now}
                            batch_events = [
                                event
                                for event in batch_events
                                if id(event) not in expired_ids
                            ]
                            await self._timed_out(expired_now, "timeout")
                            continue
                        break
                    try:
                        await self._acquire_slot()
                        admitted = True
                        break
                    except TimeoutError:
                        await self._timed_out(batch_events, "timeout")
                        batch_events = []
                        break
                if not admitted or not batch_events:
                    continue
                batch = Batch(chat_id, batch_events)
                try:
                    await self._handler(batch)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.errors.append(exc)
                    logger.warning("回合处理失败：%s", exc, exc_info=True)
                finally:
                    self._sem.release()
        except asyncio.CancelledError as exc:
            self.errors.append(exc)
        except BaseException as exc:
            self.errors.append(exc)
            logger.warning("回合处理失败：%s", exc, exc_info=True)
        finally:
            self._cancel_expiry(slot)
            slot.running = False
            if not slot.pending:
                self._slots.pop(chat_id, None)
            elif not self._closed:
                slot.timer = self._spawn(self._debounced(chat_id))

    def _spawn(self, coro: Coroutine[object, object, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def join(self) -> None:
        while self._tasks:
            tasks = tuple(self._tasks)
            await asyncio.gather(*tasks, return_exceptions=True)
            for task in tasks:
                self._tasks.discard(task)

    async def close(self) -> None:
        self._closed = True
        for task in tuple(self._tasks):
            task.cancel()
        await self.join()
        current = asyncio.current_task()
        while True:
            waits = [
                holder.wait()
                for owner, holder in self._exclusive_holders
                if owner is not current
            ]
            if not waits:
                break
            await asyncio.gather(*waits)
        self._slots.clear()
