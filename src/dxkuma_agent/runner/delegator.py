"""深挖委托：后台带工具子智能体，隔离上下文，结果经 Callback 再入。"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, TypedDict, cast

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, SandboxSettings
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.runner.sdk_opts import BASE_EXTRA_ARGS
from dxkuma_agent.runner.sdk_text import Usage, collect_text
from dxkuma_agent.runner.workspace import ensure as ensure_workspace
from dxkuma_agent.runner.workspace import ensure_delegate as ensure_delegate_workspace
from dxkuma_agent.storage import delegate as delegate_store
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate

Runner = Callable[[str, str], Awaitable[str]]

DELEGATE_POLL_SECONDS = 0.05
DELEGATE_CANCEL_WAIT_SECONDS = 5.0
SDK_INTERRUPT_TIMEOUT = 2.0
SDK_RESULT_DRAIN_TIMEOUT = 2.0
SDK_READER_CANCEL_TIMEOUT = 0.5
SDK_LATE_RESULT_TIMEOUT = 2.0

# 每次执行以持久化 task_id 作为代次；旧执行器失租后仍可能停止收尾，
# 工作目录与 Callback 元数据据此区分不同代次。
_current_generation: ContextVar[str | None] = ContextVar(
    "dxkuma_delegate_generation", default=None
)


def current_delegate_generation() -> str | None:
    return _current_generation.get()


class CancelStatus(StrEnum):
    """取消接口的明确结果：区分未运行、已停止、已完成与未确认停止。"""

    NONE = "none"
    CANCELLED = "cancelled"
    COMPLETED = "completed"
    REQUESTED = "requested"
    TIMEOUT = "timeout"


def _status_for_state(state: str | None) -> CancelStatus:
    if state is None:
        return CancelStatus.NONE
    if state == "cancelled":
        return CancelStatus.CANCELLED
    if state == "running":
        return CancelStatus.TIMEOUT
    return CancelStatus.COMPLETED


SUBAGENT_PROMPT = """你是后台深挖子智能体。只钻研任务并产出蒸馏结果，
不带人设、不对用户说话。可用工具：Bash/Read/Write/Glob/Grep。结论用简洁中文给出，重要数据附出处。"""


def _attach_usage(exc: BaseException, usage: Usage) -> None:
    target = cast("Any", exc)
    target.tokens = usage.total
    target.cache_read = usage.cache_read
    target.cache_creation = usage.cache_creation
    target.usage = usage


def _silence_reader(reader: asyncio.Task[Any]) -> None:
    def done(finished: asyncio.Task[Any]) -> None:
        if not finished.cancelled():
            with suppress(BaseException):
                finished.exception()

    reader.add_done_callback(done)


async def _cancel_reader_bounded(reader: asyncio.Task[Any]) -> None:
    if reader.done():
        return
    reader.cancel()
    timeout = min(SDK_READER_CANCEL_TIMEOUT, SDK_RESULT_DRAIN_TIMEOUT)
    try:
        async with asyncio.timeout(timeout):
            await asyncio.shield(reader)
    except BaseException:
        _silence_reader(reader)


class _CostFields(TypedDict, total=False):
    cost_tokens: int
    cost_cache_read: int
    cost_cache_creation: int


def _cost_columns(cost_pending: tuple[int, int, int] | None) -> _CostFields:
    if cost_pending is None:
        return {}
    tokens, cache_read, cache_creation = cost_pending
    return {
        "cost_tokens": tokens,
        "cost_cache_read": cache_read,
        "cost_cache_creation": cache_creation,
    }


def _reader_outcome(reader: asyncio.Task[Any]) -> tuple[bool, str | None]:
    if reader.cancelled():
        return False, "CancelledError: reader cancelled"
    try:
        error = reader.exception()
    except BaseException as err:
        return False, f"{type(err).__name__}: {err}"[:300]
    if error is not None:
        return False, f"{type(error).__name__}: {error}"[:300]
    return True, None


def _start_late_settlement(
    reader: asyncio.Task[Any],
    usage: Usage,
    exc: asyncio.CancelledError,
) -> asyncio.Future[Usage]:
    """有界等待中断后迟到的最终 result，并更新异常上的用量与诊断。"""

    loop = asyncio.get_running_loop()
    settled: asyncio.Future[Usage] = loop.create_future()
    target = cast("Any", exc)

    async def settle() -> None:
        drained = False
        error: str | None = None
        try:
            async with asyncio.timeout(SDK_LATE_RESULT_TIMEOUT):
                await asyncio.shield(reader)
            drained = True
        except TimeoutError:
            error = "TimeoutError: late interrupt result timed out"
            await _cancel_reader_bounded(reader)
        except BaseException as err:
            error = f"{type(err).__name__}: {err}"[:300]
        if drained or reader.done():
            drained, reader_error = _reader_outcome(reader)
            error = reader_error
        target.result_drained = drained
        target.result_error = error
        _attach_usage(exc, usage)
        if not settled.done():
            settled.set_result(usage)

    task = asyncio.create_task(settle())
    target.usage_task = task
    target.usage_settled = settled
    return settled


async def _cancel_sdk_call(
    client: Any,
    reader: asyncio.Task[Any] | None,
    exc: asyncio.CancelledError,
    usage: Usage,
) -> None:
    target = cast("Any", exc)
    interrupt_ok = True
    interrupt_error: str | None = None
    try:
        async with asyncio.timeout(SDK_INTERRUPT_TIMEOUT):
            await client.interrupt()
    except BaseException as err:
        interrupt_ok = False
        interrupt_error = f"{type(err).__name__}: {err}"[:300]
    result_drained = reader is None
    result_error: str | None = None
    start_late = False
    if reader is not None:
        if reader.done():
            result_drained, result_error = _reader_outcome(reader)
        else:
            try:
                async with asyncio.timeout(SDK_RESULT_DRAIN_TIMEOUT):
                    await asyncio.shield(reader)
                result_drained = True
            except TimeoutError:
                result_error = "TimeoutError: interrupt result drain timed out"
                start_late = True
            except BaseException as err:
                result_error = f"{type(err).__name__}: {err}"[:300]
                if reader.done():
                    result_drained, reader_error = _reader_outcome(reader)
                    if reader_error is not None:
                        result_error = reader_error
    target.interrupt_ok = interrupt_ok
    target.interrupt_error = interrupt_error
    target.result_drained = result_drained
    target.result_error = result_error
    if start_late and reader is not None:
        _start_late_settlement(reader, usage, exc)


def sdk_runner(
    *,
    cc_bin: str,
    model: str | None,
    sandbox: dict[str, Any] | None,
    max_turns: int = 30,
    system_prompt: str = SUBAGENT_PROMPT,
    tools: list[str] | None = None,
    workspace_root: str | None = None,
) -> Runner:
    async def run(prompt: str, chat_id: str) -> str:
        generation = current_delegate_generation()
        cwd = None
        if workspace_root:
            chat = ChatKey.parse(chat_id)
            cwd = (
                ensure_delegate_workspace(workspace_root, chat, generation)
                if generation
                else ensure_workspace(workspace_root, chat)
            )
        options = ClaudeAgentOptions(
            cli_path=cc_bin,
            setting_sources=[],
            system_prompt=system_prompt,
            allowed_tools=tools or ["Bash", "Read", "Write", "Glob", "Grep"],
            permission_mode="auto",
            model=model,
            max_turns=max_turns,
            extra_args=BASE_EXTRA_ARGS,
            sandbox=cast("SandboxSettings | None", sandbox),
            cwd=cwd,
        )
        usage = Usage()
        async with ClaudeSDKClient(options=options) as client:
            reader: asyncio.Task[Any] | None = None
            try:
                await client.query(prompt)
                reader = asyncio.create_task(
                    collect_text(client.receive_response(), usage=usage)
                )
                # 外层取消不直接取消后台读取器：先显式 interrupt，再等待它
                # 消费 interrupt 收束的最终 result，补齐其中携带的用量。
                return await asyncio.shield(reader)
            except asyncio.CancelledError as exc:
                await _cancel_sdk_call(client, reader, exc, usage)
                _attach_usage(exc, usage)
                raise
            except Exception as exc:
                if reader is not None and not reader.done():
                    await _cancel_reader_bounded(reader)
                _attach_usage(exc, usage)
                raise
        raise AssertionError("unreachable")

    return run


class Delegator:
    def __init__(
        self,
        db: SqlDelegate,
        callbacks: SqlCallbacks,
        run: Runner,
        *,
        concurrency: int = 8,
        result_chars: int = 4000,
        cost=None,
        cap: int = 0,
        audit: AuditSink | None = None,
        callback_max_pending: int = 0,
    ) -> None:
        self._db = db
        self._callbacks = callbacks
        self._run = run
        self._sem = asyncio.Semaphore(concurrency)
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._ids: dict[str, str] = {}
        self._preemptible: dict[str, bool] = {}
        self._result_chars = result_chars
        self._cost = cost
        self._cap = cap
        self._audit = audit
        self._callback_max_pending = callback_max_pending
        self._locks: dict[str, asyncio.Lock] = {}
        self._late_tasks: set[asyncio.Task[None]] = set()
        self._instance_id = uuid.uuid4().hex

    def _lock(self, chat_id: str) -> asyncio.Lock:
        return self._locks.setdefault(chat_id, asyncio.Lock())

    def _forget(
        self, chat_id: str, task: asyncio.Task[None], task_id: str
    ) -> Callable[[asyncio.Task[None]], None]:
        def done(finished: asyncio.Task[None]) -> None:
            delegate_store.unregister_delegate_execution(task_id)
            if self._tasks.get(chat_id) is finished:
                self._tasks.pop(chat_id, None)
            lock = self._locks.get(chat_id)
            if lock is not None and not lock.locked() and not lock._waiters:
                self._locks.pop(chat_id, None)

        return done

    def busy(self, chat_id: str) -> bool:
        task = self._tasks.get(chat_id)
        return task is not None and not task.done()

    async def start(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        forget_version: int | None = None,
        owner_guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> str | None:
        async with self._lock(chat_id):
            if self.busy(chat_id):
                return None
            await self._flush_pending_callbacks(chat_id)
            await self._db.reclaim_stale(chat_id)
            if self._cost is not None and await self._cost.over("delegate", self._cap):
                if self._audit is not None:
                    await self._audit.write("delegate_over_budget", chat_id=chat_id)
                return "over_budget"
            if forget_version is None:
                forget_version = await self._db.forget_version(chat_id)
            try:
                task_id = await self._db.create(
                    chat_id,
                    prompt,
                    preemptible=preemptible,
                    owner_id=self._instance_id,
                    lease_until=datetime.now(UTC)
                    + timedelta(seconds=delegate_store.DELEGATE_LEASE_SECONDS),
                    forget_version=forget_version,
                    guard=owner_guard,
                )
            except IntegrityError as exc:
                message = str(exc.orig)
                duplicate = (
                    "uq_delegate_running_chat" in message
                    or "delegate_task.chat_id" in message
                )
                if not duplicate and await self._db.latest_running(chat_id) is None:
                    raise
                return None
            delegate_store.register_delegate_execution(task_id, self._instance_id)
            try:
                if self._cost is not None:
                    await self._cost.add("delegate", chat_id=chat_id, task_id=task_id)
                task = asyncio.create_task(self._work(chat_id, task_id, prompt))
            except BaseException as exc:
                delegate_store.unregister_delegate_execution(task_id)
                state = (
                    "cancelled" if isinstance(exc, asyncio.CancelledError) else "failed"
                )
                await self._db.finish(
                    task_id,
                    state=state,
                    result=None,
                    owner_id=self._instance_id,
                )
                raise
            self._tasks[chat_id] = task
            self._ids[chat_id] = task_id
            self._preemptible[chat_id] = preemptible
            task.add_done_callback(self._forget(chat_id, task, task_id))
            return task_id

    async def flush_pending_callbacks(self, chat_id: str | None = None) -> int:
        """重投 callback_pending 委托并补偿待记账用量，可安全重复调用。"""
        if chat_id is not None:
            async with self._lock(chat_id):
                return await self._flush_pending_callbacks(chat_id)
        try:
            rows = await self._db.pending_callbacks()
        except Exception:
            rows = []
        delivered = 0
        chats = sorted({str(row["chat_id"]) for row in rows})
        for cid in chats:
            async with self._lock(cid):
                delivered += await self._flush_pending_callbacks(cid)
        try:
            cost_rows = await self._db.pending_cost_rows()
        except Exception:
            cost_rows = []
        other_chats = sorted(
            {
                str(row["chat_id"])
                for row in cost_rows
                if row.get("state") != "callback_pending"
            }
            - set(chats)
        )
        for cid in other_chats:
            async with self._lock(cid):
                await self._flush_pending_costs(cid)
        return delivered

    @staticmethod
    def _pending_cost_values(row: dict[str, Any]) -> tuple[int, int, int] | None:
        tokens = int(row.get("cost_tokens") or 0)
        cache_read = int(row.get("cost_cache_read") or 0)
        cache_creation = int(row.get("cost_cache_creation") or 0)
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return None
        return tokens, cache_read, cache_creation

    async def _settle_pending_cost(
        self,
        session: AsyncSession,
        chat_id: str,
        task_id: str,
        row: dict[str, Any],
    ) -> bool:
        values = self._pending_cost_values(row)
        if values is None:
            return True
        if self._cost is None:
            return False
        tokens, cache_read, cache_creation = values
        await self._cost.add(
            "delegate",
            amount=0.0,
            tokens=tokens,
            cache_read=cache_read,
            cache_creation=cache_creation,
            chat_id=chat_id,
            task_id=task_id,
            session=session,
        )
        await self._db.clear_pending_cost(task_id, session=session)
        return True

    async def _flush_pending_costs(self, chat_id: str | None = None) -> int:
        if self._cost is None:
            return 0
        try:
            rows = await self._db.pending_cost_rows(chat_id)
        except Exception:
            return 0
        cleared = 0
        for row in rows:
            if row.get("state") == "callback_pending":
                continue
            values = self._pending_cost_values(row)
            if values is None:
                continue
            cid = str(row["chat_id"])
            task_id = str(row["id"])
            try:
                async with self._db.transaction() as session:
                    await self._db.lock_chat_forget(cid, session=session)
                    current = await self._db.lock_row(task_id, session=session)
                    if current is None:
                        continue
                    if not await self._settle_pending_cost(
                        session, cid, task_id, current
                    ):
                        continue
                    cleared += 1
            except Exception as err:
                await self._report_cost_failure(
                    cid,
                    task_id,
                    tokens=values[0],
                    cache_read=values[1],
                    cache_creation=values[2],
                    exc=err,
                )
        return cleared

    async def _flush_pending_callbacks(self, chat_id: str) -> int:
        try:
            rows = await self._db.pending_callbacks(chat_id)
        except Exception:
            return 0
        delivered = 0
        for row in rows:
            content = row.get("result") or "（没有产出结果）"
            try:
                async with self._db.transaction() as session:
                    current_forget = await self._db.lock_chat_forget(
                        chat_id, session=session
                    )
                    current = await self._db.lock_row(row["id"], session=session)
                    if current is None or current.get("state") != "callback_pending":
                        continue
                    if not await self._settle_pending_cost(
                        session, chat_id, row["id"], current
                    ):
                        continue
                    row_forget = current.get("forget_version")
                    if row_forget is not None and row_forget != current_forget:
                        await self._db.cancel_pending_callback(
                            row["id"], session=session
                        )
                        continue
                    changed = await self._db.complete_pending_callback(
                        row["id"], session=session
                    )
                    if changed:
                        await self._callbacks.add_capped(
                            chat_id,
                            content=content,
                            max_pending=self._callback_max_pending,
                            meta={"execution_generation": row["id"]},
                            session=session,
                        )
                        delivered += 1
            except Exception:
                if self._audit is not None:
                    with suppress(Exception):
                        await self._audit.write(
                            "delegate_callback_retry_failed",
                            chat_id=chat_id,
                            task_id=row["id"],
                        )
        await self._flush_pending_costs(chat_id)
        return delivered

    async def preempt(self, chat_id: str) -> bool:
        preemptible = self._preemptible.get(chat_id)
        if preemptible is None:
            row = await self._db.latest_running(chat_id)
            preemptible = bool(row and row["preemptible"])
        if not preemptible:
            return False
        status = await self.cancel(chat_id)
        return status in {
            CancelStatus.CANCELLED,
            CancelStatus.REQUESTED,
            CancelStatus.TIMEOUT,
        }

    async def cancel(
        self,
        chat_id: str,
        *,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        wait: bool = True,
    ) -> CancelStatus:
        local_task: asyncio.Task[None] | None = None
        task_id: str | None = None
        async with self._lock(chat_id):
            task = self._tasks.get(chat_id)
            local_id = self._ids.get(chat_id)
            if task is not None and not task.done() and local_id is not None:
                requested = await self._db.request_cancel(local_id, guard=guard)
                if not requested:
                    current = await self._db.by_id(local_id)
                    if current is None:
                        return CancelStatus.NONE
                    if current["state"] != "running":
                        return _status_for_state(current["state"])
                local_task = task
                task_id = local_id
            else:
                row = await self._db.latest_running(chat_id)
                if row is None:
                    return CancelStatus.NONE
                task_id = row["id"]
                requested = await self._db.request_cancel(task_id, guard=guard)
                if not requested:
                    current = await self._db.by_id(task_id)
                    if current is None:
                        return CancelStatus.NONE
                    if current["state"] != "running":
                        return _status_for_state(current["state"])
        assert task_id is not None
        if local_task is not None:
            local_task.cancel()
            if not wait:
                return CancelStatus.REQUESTED
            try:
                await local_task
            except asyncio.CancelledError:
                pass
            row = await self._db.by_id(task_id)
            if row is not None and row["state"] == "running":
                await self._db.finish(
                    task_id,
                    state="cancelled",
                    result=None,
                    owner_id=self._instance_id,
                )
                row = await self._db.by_id(task_id)
            return _status_for_state(row["state"] if row else None)
        if not wait:
            return CancelStatus.REQUESTED
        return await self._wait_stopped(task_id)

    async def _wait_stopped(self, task_id: str) -> CancelStatus:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + DELEGATE_CANCEL_WAIT_SECONDS
        while True:
            row = await self._db.by_id(task_id)
            if row is None:
                return CancelStatus.NONE
            if row["state"] != "running":
                return _status_for_state(row["state"])
            remaining = deadline - loop.time()
            if remaining <= 0:
                return CancelStatus.TIMEOUT
            await asyncio.sleep(min(DELEGATE_POLL_SECONDS, max(0.01, remaining)))

    async def _keep_lease(
        self,
        task_id: str,
        lost: asyncio.Event,
        finalizing: asyncio.Event,
    ) -> None:
        lease_seconds = delegate_store.DELEGATE_LEASE_SECONDS
        renew_interval = max(0.01, lease_seconds / 3)
        poll_interval = min(max(0.01, DELEGATE_POLL_SECONDS), renew_interval)
        call_timeout = max(0.01, lease_seconds / 2)
        loop = asyncio.get_running_loop()
        next_renew = loop.time() + renew_interval
        min_read_window = max(poll_interval, 0.05)
        stopping = False
        pending_read: asyncio.Task[dict | None] | None = None
        try:
            while True:
                await asyncio.sleep(poll_interval)
                if finalizing.is_set():
                    return
                row: dict | None = None
                row_known = False
                read_skipped = False
                if pending_read is None:
                    if next_renew - loop.time() > min_read_window:
                        pending_read = asyncio.create_task(self._db.by_id(task_id))
                    else:
                        read_skipped = True
                if pending_read is not None:
                    wait_for = next_renew - loop.time()
                    if wait_for > 0:
                        done, _ = await asyncio.wait({pending_read}, timeout=wait_for)
                        if pending_read in done:
                            finished = pending_read
                            pending_read = None
                            try:
                                row = finished.result()
                                row_known = True
                            except Exception:
                                if finalizing.is_set():
                                    return
                if finalizing.is_set():
                    return
                if row_known:
                    if row is None:
                        lost.set()
                        return
                    owned = row.get("owner_id") == self._instance_id
                    state = row.get("state")
                    if state == "running":
                        if not owned:
                            lost.set()
                            return
                        if row.get("cancel_requested"):
                            stopping = True
                            lost.set()
                    else:
                        if state == "interrupted" or not owned:
                            lost.set()
                        return
                now = loop.time()
                if not read_skipped and now < next_renew:
                    continue
                next_renew = now + renew_interval
                renew_at = datetime.now(UTC)
                lease_until = renew_at + timedelta(seconds=lease_seconds)
                renewed = False
                try:
                    async with asyncio.timeout(call_timeout):
                        renewed = await self._db.renew(
                            task_id, self._instance_id, lease_until=lease_until
                        )
                except Exception:
                    if finalizing.is_set():
                        return
                    renewed = False
                if finalizing.is_set():
                    return
                if renewed:
                    continue
                if (
                    row_known
                    and row is not None
                    and row.get("owner_id") == self._instance_id
                    and row.get("state") in {"done", "failed", "cancelled"}
                ):
                    return
                if not row_known or (
                    row is not None
                    and row.get("owner_id") == self._instance_id
                    and row.get("state") == "running"
                ):
                    stopping = True
                if stopping or (
                    row_known and row is not None and row.get("cancel_requested")
                ):
                    # 普通续租已明确失败：立即宣告失租并取消本地执行器，停止租约
                    # 刷新只负责防止其他实例过早接管，不再阻塞停止信号。
                    lost.set()
                    # 停止收尾可能跨过原租约：即使普通续租失败，也保住停止租约，
                    # 让其他进程看到旧执行者尚未确认停止。
                    try:
                        async with asyncio.timeout(call_timeout):
                            refreshed = await self._db.extend_lease(
                                task_id,
                                self._instance_id,
                                lease_until=lease_until,
                                now=renew_at,
                            )
                    except Exception:
                        if finalizing.is_set():
                            return
                        refreshed = False
                    if refreshed:
                        continue
                lost.set()
                if row_known and row is not None:
                    if row.get("state") == "interrupted" or (
                        row.get("owner_id") != self._instance_id
                    ):
                        return
                # 继续轮询：停止路径可能随后落库取消请求，或写入最终终态。
        finally:
            if pending_read is not None:
                pending_read.cancel()
                with suppress(BaseException):
                    await pending_read

    async def _request_stop(self, task_id: str) -> bool:
        """停止路径先落库取消请求，再取消内部执行器，供其他实例识别收尾中。"""
        timeout = max(0.01, delegate_store.DELEGATE_LEASE_SECONDS / 2)
        try:
            async with asyncio.timeout(timeout):
                return await self._db.request_cancel(
                    task_id, owner_id=self._instance_id
                )
        except Exception as exc:
            if self._audit is not None:
                with suppress(Exception):
                    await self._audit.write(
                        "delegate_stop_request_failed",
                        task_id=task_id,
                        reason=f"{type(exc).__name__}: {exc}"[:300],
                    )
            return False

    async def _work(self, chat_id: str, task_id: str, prompt: str) -> None:
        lost = asyncio.Event()
        finalizing = asyncio.Event()
        stop_decided = asyncio.Event()
        heartbeat = asyncio.create_task(self._keep_lease(task_id, lost, finalizing))
        inner = asyncio.create_task(
            self._work_inner(chat_id, task_id, prompt, finalizing, stop_decided)
        )
        lost_wait = asyncio.create_task(lost.wait())
        try:
            await asyncio.wait({inner, lost_wait}, return_when=asyncio.FIRST_COMPLETED)
            if lost.is_set():
                if not inner.done():
                    stop_decided.set()
                    inner.cancel()
                    await self._request_stop(task_id)
                with suppress(BaseException):
                    await inner
            else:
                await inner
        finally:
            lost_wait.cancel()
            with suppress(asyncio.CancelledError):
                await lost_wait
            if not inner.done():
                stop_decided.set()
                inner.cancel()
                await self._request_stop(task_id)
                with suppress(BaseException):
                    await inner
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            delegate_store.unregister_delegate_execution(task_id)

    async def _admit(self, task_id: str) -> bool:
        row = await self._db.by_id(task_id)
        if (
            row is None
            or row.get("owner_id") != self._instance_id
            or row.get("state") != "running"
        ):
            return False
        if row.get("cancel_requested"):
            await self._db.finish(
                task_id,
                state="cancelled",
                result=None,
                owner_id=self._instance_id,
            )
            return False
        return True

    async def _finalize(
        self,
        chat_id: str,
        task_id: str,
        *,
        state: str,
        result: str | None,
        content: str,
        finalizing: asyncio.Event,
        force_cancel: bool = False,
        stop_decided: asyncio.Event | None = None,
        cost_pending: tuple[int, int, int] | None = None,
    ) -> None:
        finalizing.set()
        cancel_now = force_cancel
        forgotten = False
        cost_fields = _cost_columns(cost_pending)
        async with self._lock(chat_id):
            try:
                async with self._db.transaction() as session:
                    current_forget = await self._db.lock_chat_forget(
                        chat_id, session=session
                    )
                    locked = await self._db.lock_row(task_id, session=session)
                    row_forget = (locked or {}).get("forget_version")
                    forgotten = row_forget is not None and row_forget != current_forget
                    cancel_now = cancel_now or (
                        stop_decided is not None and stop_decided.is_set()
                    )
                    if forgotten:
                        await self._db.finish(
                            task_id,
                            state="cancelled",
                            result=None,
                            owner_id=self._instance_id,
                            session=session,
                            **cost_fields,
                        )
                    elif (
                        not cancel_now
                        and cost_pending is not None
                        and state != "cancelled"
                    ):
                        # 成本未落账时先停在 callback_pending 并持久化待记账
                        # 用量；补偿成功后由 flush 原子记账并回投结果。
                        changed = await self._db.finish(
                            task_id,
                            state="callback_pending",
                            result=content,
                            owner_id=self._instance_id,
                            require_lease=True,
                            require_no_cancel=True,
                            pending_state=state,
                            session=session,
                            **cost_fields,
                        )
                        if not changed:
                            await self._db.finish(
                                task_id,
                                state="cancelled",
                                result=None,
                                owner_id=self._instance_id,
                                session=session,
                                **cost_fields,
                            )
                    else:
                        changed = False
                        if not cancel_now:
                            changed = await self._db.finish(
                                task_id,
                                state=state,
                                result=result,
                                owner_id=self._instance_id,
                                require_lease=True,
                                require_no_cancel=True,
                                session=session,
                                **cost_fields,
                            )
                        if changed:
                            await self._callbacks.add_capped(
                                chat_id,
                                content=content,
                                max_pending=self._callback_max_pending,
                                meta={"execution_generation": task_id},
                                session=session,
                            )
                        else:
                            # 取消请求落库失败、本地已决定停止或租约已失时，
                            # 仍由本执行者确认取消，不写 Callback；由 owner_id +
                            # running 守卫持有权/终态。
                            await self._db.finish(
                                task_id,
                                state="cancelled",
                                result=None,
                                owner_id=self._instance_id,
                                session=session,
                                **cost_fields,
                            )
            except Exception:
                cancel_now = cancel_now or (
                    stop_decided is not None and stop_decided.is_set()
                )
                if self._audit is not None:
                    with suppress(Exception):
                        await self._audit.write(
                            "delegate_finalize_failed",
                            chat_id=chat_id,
                            task_id=task_id,
                        )
                try:
                    compensated = False
                    if not cancel_now and not forgotten:
                        compensated = await self._db.finish(
                            task_id,
                            state="callback_pending",
                            result=content,
                            owner_id=self._instance_id,
                            require_lease=True,
                            require_no_cancel=True,
                            pending_state=state,
                            **cost_fields,
                        )
                    if not compensated:
                        compensated = await self._db.finish(
                            task_id,
                            state="cancelled",
                            result=None,
                            owner_id=self._instance_id,
                            **cost_fields,
                        )
                    if not compensated and self._audit is not None:
                        with suppress(Exception):
                            await self._audit.write(
                                "delegate_finalize_recovery_failed",
                                chat_id=chat_id,
                                task_id=task_id,
                            )
                except Exception:
                    if self._audit is not None:
                        with suppress(Exception):
                            await self._audit.write(
                                "delegate_finalize_recovery_failed",
                                chat_id=chat_id,
                                task_id=task_id,
                            )

    async def _report_cost_failure(
        self,
        chat_id: str,
        task_id: str,
        *,
        tokens: int,
        cache_read: int,
        cache_creation: int,
        exc: BaseException,
    ) -> None:
        if self._audit is None:
            return
        with suppress(Exception):
            await self._audit.write(
                "delegate_cost_failed",
                chat_id=chat_id,
                task_id=task_id,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                reason=f"{type(exc).__name__}: {exc}"[:300],
            )

    @staticmethod
    def _usage_values(source: Any) -> tuple[int, int, int]:
        tokens = int(getattr(source, "tokens", 0) or 0)
        cache_read = int(getattr(source, "cache_read", 0) or 0)
        cache_creation = int(getattr(source, "cache_creation", 0) or 0)
        return tokens, cache_read, cache_creation

    def _schedule_late_usage(
        self,
        chat_id: str,
        task_id: str,
        exc: BaseException,
        charged: tuple[int, int, int],
    ) -> None:
        if self._cost is None:
            return
        settled = getattr(exc, "usage_settled", None)
        if not isinstance(settled, asyncio.Future) or settled.done():
            return
        task = asyncio.create_task(
            self._charge_late_usage(chat_id, task_id, exc, settled, charged)
        )
        self._late_tasks.add(task)
        task.add_done_callback(self._late_tasks.discard)

    async def _charge_late_usage(
        self,
        chat_id: str,
        task_id: str,
        exc: BaseException,
        settled: asyncio.Future[Usage],
        charged: tuple[int, int, int],
    ) -> None:
        try:
            await settled
        except BaseException:
            return
        if self._cost is None:
            return
        final_tokens, final_read, final_creation = self._usage_values(exc)
        base_tokens, base_read, base_creation = charged
        tokens = max(0, final_tokens - base_tokens)
        cache_read = max(0, final_read - base_read)
        cache_creation = max(0, final_creation - base_creation)
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return
        try:
            await self._cost.add(
                "delegate",
                amount=0.0,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                chat_id=chat_id,
                task_id=task_id,
            )
        except Exception as err:
            with suppress(Exception):
                await self._db.add_pending_cost(
                    task_id,
                    tokens=tokens,
                    cache_read=cache_read,
                    cache_creation=cache_creation,
                )
            await self._report_cost_failure(
                chat_id,
                task_id,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                exc=err,
            )

    async def _charge_tokens(
        self,
        chat_id: str,
        task_id: str,
        source: Any,
        *,
        values: tuple[int, int, int] | None = None,
    ) -> bool:
        if self._cost is None:
            return True
        if values is None:
            tokens, cache_read, cache_creation = self._usage_values(source)
        else:
            tokens, cache_read, cache_creation = values
        if tokens <= 0:
            return True
        operation = asyncio.create_task(
            self._cost.add(
                "delegate",
                amount=0.0,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                chat_id=chat_id,
                task_id=task_id,
            )
        )
        try:
            await asyncio.shield(operation)
            return True
        except asyncio.CancelledError:
            # 取消到达时也要等已产生的 token 记账落库再继续传播取消。
            try:
                await operation
            except Exception as exc:
                await self._report_cost_failure(
                    chat_id,
                    task_id,
                    tokens=tokens,
                    cache_read=cache_read,
                    cache_creation=cache_creation,
                    exc=exc,
                )
            except asyncio.CancelledError:
                pass
            raise
        except Exception as exc:
            await self._report_cost_failure(
                chat_id,
                task_id,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                exc=exc,
            )
            return False

    async def _work_inner(
        self,
        chat_id: str,
        task_id: str,
        prompt: str,
        finalizing: asyncio.Event,
        stop_decided: asyncio.Event,
    ) -> None:
        try:
            if not await self._admit(task_id):
                return
            async with self._sem:
                if not await self._admit(task_id):
                    return
                token = _current_generation.set(task_id)
                try:
                    try:
                        result = await self._run(prompt, chat_id)
                    finally:
                        _current_generation.reset(token)
                except Exception as exc:
                    usage = self._usage_values(exc)
                    charged = False
                    with suppress(Exception):
                        charged = await self._charge_tokens(
                            chat_id, task_id, exc, values=usage
                        )
                    await self._finalize(
                        chat_id,
                        task_id,
                        state="failed",
                        result=None,
                        content=f"（深挖失败：{type(exc).__name__}）",
                        finalizing=finalizing,
                        force_cancel=stop_decided.is_set(),
                        stop_decided=stop_decided,
                        cost_pending=(usage if not charged and usage[0] > 0 else None),
                    )
                    return
                usage = self._usage_values(result)
                charged = False
                with suppress(Exception):
                    charged = await self._charge_tokens(
                        chat_id, task_id, result, values=usage
                    )
                cost_pending = usage if not charged and usage[0] > 0 else None
                if stop_decided.is_set():
                    await self._finalize(
                        chat_id,
                        task_id,
                        state="cancelled",
                        result=None,
                        content="",
                        finalizing=finalizing,
                        force_cancel=True,
                        stop_decided=stop_decided,
                        cost_pending=cost_pending,
                    )
                    return
                text = result.strip()[: self._result_chars] or "（没有产出结果）"
                await self._finalize(
                    chat_id,
                    task_id,
                    state="done",
                    result=text,
                    content=text,
                    finalizing=finalizing,
                    stop_decided=stop_decided,
                    cost_pending=cost_pending,
                )
        except asyncio.CancelledError as exc:
            usage = self._usage_values(exc)
            charged = False
            with suppress(Exception):
                charged = await self._charge_tokens(chat_id, task_id, exc, values=usage)
            self._schedule_late_usage(chat_id, task_id, exc, usage)
            await self._db.finish(
                task_id,
                state="cancelled",
                result=None,
                owner_id=self._instance_id,
                **_cost_columns(usage if not charged and usage[0] > 0 else None),
            )
            raise
