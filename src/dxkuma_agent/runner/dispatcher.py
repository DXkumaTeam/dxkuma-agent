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
    running: bool = False
    timer: asyncio.Task[None] | None = None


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
        if slot.running or slot.timer is not None:
            return
        slot.timer = self._spawn(self._debounced(chat_id))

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
        """取走已到但尚未成批的事件（已读延迟窗内并入当前批）。"""
        slot = self._slots.get(chat_id)
        if slot is None:
            return []
        events = list(slot.pending)
        slot.pending = []
        return events

    async def _debounced(self, chat_id: str) -> None:
        slot = self._slots[chat_id]
        try:
            await asyncio.sleep(self._debounce)
            slot.timer = None
            if slot.pending and not slot.running:
                slot.running = True
                self._spawn(self._run(chat_id))
        finally:
            slot.timer = None

    async def _run(self, chat_id: str) -> None:
        slot = self._slots[chat_id]
        try:
            while slot.pending and not self._closed:
                batch = Batch(chat_id, slot.pending)
                slot.pending = []
                try:
                    await self._acquire_slot()
                except TimeoutError:
                    await self._timed_out(batch.events, "timeout")
                    continue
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
