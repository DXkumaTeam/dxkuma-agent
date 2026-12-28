"""深挖委托：后台带工具子智能体，隔离上下文，结果经 Callback 再入。"""

from __future__ import annotations

import asyncio
import builtins
import hashlib
import json
import logging
import os
import tempfile
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, TypedDict, cast

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, SandboxSettings
from sqlalchemy.engine import make_url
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
from dxkuma_agent.storage.cost import ledger_cost_key, usage_event_key
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.retention_cleanup import round_ephemeral_cleaned

Runner = Callable[[str, str], Awaitable[str]]

logger = logging.getLogger(__name__)

# 保存原始台账写入入口：取消兜底不能被上层覆写或测试故障注入一起挡住。
_BASE_ADD_PENDING_COST = SqlDelegate.add_pending_cost

DELEGATE_POLL_SECONDS = 0.05
DELEGATE_CANCEL_WAIT_SECONDS = 5.0
SDK_INTERRUPT_TIMEOUT = 2.0
SDK_RESULT_DRAIN_TIMEOUT = 2.0
SDK_READER_CANCEL_TIMEOUT = 0.5
SDK_LATE_RESULT_TIMEOUT = 2.0
DELEGATE_PERSIST_BUDGET_SECONDS = 1.0
DELEGATE_COMPENSATION_WAIT_SECONDS = 2.0
DELEGATE_CLEANUP_WAIT_SECONDS = 0.5
DELEGATE_FINISH_WAIT_SECONDS = 1.0
# 停止收尾的固定总上界：覆盖一次 5s 停止租约保留与终态持久化预算。
DELEGATE_INNER_STOP_WAIT_SECONDS = max(
    9.0,
    DELEGATE_PERSIST_BUDGET_SECONDS
    + DELEGATE_CLEANUP_WAIT_SECONDS
    + DELEGATE_FINISH_WAIT_SECONDS
    + DELEGATE_COMPENSATION_WAIT_SECONDS,
)

# 每次执行以持久化 task_id 作为代次；旧执行器失租后仍可能停止收尾，
# 工作目录与 Callback 元数据据此区分不同代次。
_current_generation: ContextVar[str | None] = ContextVar(
    "dxkuma_delegate_generation", default=None
)


@dataclass(slots=True)
class _Execution:
    """单个委托代次的本地任务引用；取消只能作用于启动时绑定的代次。"""

    task_id: str
    outer: asyncio.Task[None] | None = None
    inner: asyncio.Task[None] | None = None
    guardian: asyncio.Task[None] | None = None


# 进程内待补写台账的取消用量；按 task_id 共享，故障解除后新消费者也能继续补写。
_UNPERSISTED_PENDING: dict[
    str, tuple[str, list[dict[str, Any]], datetime | None, str]
] = {}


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
    target.occurrences = tuple(usage.occurrences)
    target.usage = usage
    if usage.occurred_at is not None:
        target.occurred_at = usage.occurred_at


def _silence_reader(reader: asyncio.Task[Any]) -> None:
    def done(finished: asyncio.Task[Any]) -> None:
        if not finished.cancelled():
            with suppress(BaseException):
                finished.exception()

    reader.add_done_callback(done)


async def _wait_task_until(task: asyncio.Future[Any], limit: float) -> bool:
    """等待任务完成并吞掉收尾期间的重复取消，保证清理步骤有确定上限。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, limit)
    while not task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            return task.done()
        try:
            await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            # 外层重复取消打断收尾时继续等本步骤截止；不能丢掉迟到用量登记。
            continue
    return True


async def _wait_task_uncancellable(
    task: asyncio.Task[Any], *, limit: float | None = None
) -> bool:
    """等待任务自然结束；重复取消不打断落库，给了 limit 则有自身截止。"""
    loop = asyncio.get_running_loop()
    deadline = None if limit is None else loop.time() + max(0.0, limit)
    while not task.done():
        timeout: float | None = None
        if deadline is not None:
            timeout = deadline - loop.time()
            if timeout <= 0:
                return False
        try:
            await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            if task.done():
                break
            continue
    if not task.done() or task.cancelled():
        return False
    try:
        return task.exception() is None
    except BaseException:
        return False


async def _wait_task_bounded(task: asyncio.Task[Any], limit: float) -> bool:
    finished = await _wait_task_uncancellable(task, limit=limit)
    if not task.done():
        task.cancel()
        _silence_reader(task)
    return finished


async def _cancel_reader_bounded(reader: asyncio.Task[Any]) -> None:
    if reader.done():
        return
    reader.cancel()
    timeout = min(SDK_READER_CANCEL_TIMEOUT, SDK_RESULT_DRAIN_TIMEOUT)
    finished = await _wait_task_until(reader, timeout)
    if not finished:
        _silence_reader(reader)


async def _interrupt_bounded(client: Any, limit: float) -> tuple[bool, str | None]:
    """interrupt 本身也可能吞取消，用独立任务 + 截止等待强制限时。"""
    try:
        task = asyncio.create_task(client.interrupt())
    except Exception as err:
        return False, f"{type(err).__name__}: {err}"[:300]
    finished = await _wait_task_until(task, limit)
    if not finished:
        task.cancel()
        _silence_reader(task)
        return False, "TimeoutError: interrupt timed out"
    if task.cancelled():
        return False, "CancelledError: interrupt cancelled"
    error = task.exception()
    if error is not None:
        return False, f"{type(error).__name__}: {error}"[:300]
    return True, None


def _sdk_exit_timeout() -> float:
    return max(
        0.01,
        min(SDK_INTERRUPT_TIMEOUT, SDK_RESULT_DRAIN_TIMEOUT, SDK_LATE_RESULT_TIMEOUT),
    )


async def _exit_client_bounded(client: Any) -> bool:
    """有界退出 SDK 上下文；只有退出任务在截止前正常完成才返回 True。"""
    try:
        task = asyncio.create_task(client.__aexit__(None, None, None))
    except Exception:
        return False
    finished = await _wait_task_until(task, _sdk_exit_timeout())
    if not finished:
        task.cancel()
        _silence_reader(task)
        return False
    if task.cancelled():
        return False
    error = task.exception()
    return error is None


async def _abandon_task(task: asyncio.Task[Any]) -> bool:
    """取消并有限等待建连/初始 query 任务；返回任务是否已实际结束。"""
    if task.done():
        _silence_reader(task)
        return True
    task.cancel()
    timeout = max(
        0.01,
        min(
            SDK_INTERRUPT_TIMEOUT,
            SDK_RESULT_DRAIN_TIMEOUT,
            SDK_READER_CANCEL_TIMEOUT,
            SDK_LATE_RESULT_TIMEOUT,
        ),
    )
    finished = await _wait_task_until(task, timeout)
    _silence_reader(task)
    return finished


async def _exit_after_abandoned_task(
    client: Any,
    task: asyncio.Task[Any],
    target: BaseException | None,
) -> None:
    """等待被放弃的建连/query 真正结束后再退出客户端，避免操作落到已关闭客户端。"""
    with suppress(BaseException):
        await task
    exited = await _exit_client_bounded(client)
    if target is not None:
        cast("Any", target).client_exited = exited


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


def _watch_late_reader(
    reader: asyncio.Task[Any],
    exc: BaseException,
    usage: Usage,
    settled: asyncio.Future[Usage],
    target: Any,
    *,
    client: Any | None = None,
) -> asyncio.Task[Any]:
    """reader 吞取消时等其结束再交最终用量；客户端退出也延后到这里。"""

    async def watch() -> None:
        try:
            with suppress(BaseException):
                # 连接依赖型 reader 需要在客户端仍打开时读完最终 result；保留
                # 宽限期后再退出连接，避免关闭连接抢先让 reader 失败。
                grace = max(SDK_LATE_RESULT_TIMEOUT, 0.25)
                finished = await _wait_task_until(reader, grace)
                if finished:
                    with suppress(BaseException):
                        await reader
                    drained, reader_error = _reader_outcome(reader)
                    target.result_drained = drained
                    target.result_error = reader_error
                else:
                    target.result_drained = False
                    target.result_error = "TimeoutError: late reader still pending"
                _attach_usage(exc, usage)
                if not settled.done():
                    settled.set_result(usage)
        finally:
            if client is not None:
                target.client_exited = await _exit_client_bounded(client)

    watcher = asyncio.create_task(watch())
    target.late_reader_task = watcher
    _silence_reader(watcher)
    return watcher


def _start_late_settlement(
    reader: asyncio.Task[Any],
    usage: Usage,
    exc: asyncio.CancelledError,
    *,
    client: Any | None = None,
) -> asyncio.Future[Usage]:
    """有界等待中断后迟到的最终 result，并更新异常上的用量与诊断。"""

    loop = asyncio.get_running_loop()
    settled: asyncio.Future[Usage] = loop.create_future()
    target = cast("Any", exc)

    async def settle() -> None:
        drained = False
        error: str | None = None
        try:
            finished = await _wait_task_until(reader, SDK_LATE_RESULT_TIMEOUT)
            if not finished:
                error = "TimeoutError: late interrupt result timed out"
                await _cancel_reader_bounded(reader)
            else:
                drained = True
        except BaseException as err:
            error = f"{type(err).__name__}: {err}"[:300]
            if not reader.done():
                await _cancel_reader_bounded(reader)
        if reader.done():
            drained, reader_error = _reader_outcome(reader)
            error = reader_error
            target.result_drained = drained
            target.result_error = error
            _attach_usage(exc, usage)
            if not settled.done():
                settled.set_result(usage)
            # 真实 SDK 连接必须保留到迟到结果被消费之后再退出；退出本身同样有界。
            if client is not None:
                target.client_exited = await _exit_client_bounded(client)
        else:
            target.result_drained = False
            target.result_error = error
            _attach_usage(exc, usage)
            _watch_late_reader(reader, exc, usage, settled, target, client=client)

    task = asyncio.create_task(settle())
    target.usage_task = task
    target.usage_settled = settled
    if client is not None:
        target.client_exited = False
    return settled


def _start_abandoned_settlement(
    client: Any,
    query_task: asyncio.Task[Any],
    exc: BaseException,
    usage: Usage,
) -> asyncio.Task[Any]:
    """被放弃的 query 若随后成功，仍消费最终结果并更新迟到用量。"""
    loop = asyncio.get_running_loop()
    settled: asyncio.Future[Usage] = loop.create_future()
    target = cast("Any", exc)
    target.result_drained = False
    target.result_error = None

    async def settle() -> None:
        drained = False
        error: str | None = None
        defer_settlement = False
        try:
            query_ok = False
            finished = await _wait_task_until(query_task, SDK_LATE_RESULT_TIMEOUT)
            if not finished:
                error = "TimeoutError: abandoned query timed out"
            elif query_task.cancelled():
                query_ok = True
            else:
                try:
                    query_error = query_task.exception()
                except BaseException as err:
                    error = f"{type(err).__name__}: {err}"[:300]
                else:
                    if query_error is None:
                        query_ok = True
                    else:
                        error = (f"{type(query_error).__name__}: {query_error}")[:300]
            if query_ok:
                reader: asyncio.Task[Any] | None
                try:
                    reader = asyncio.create_task(
                        collect_text(
                            client.receive_response(),
                            usage=usage,
                            clock=lambda: datetime.now(UTC),
                        )
                    )
                except Exception as err:
                    reader = None
                    error = f"{type(err).__name__}: {err}"[:300]
                if reader is not None:
                    try:
                        finished = await _wait_task_until(
                            reader, SDK_LATE_RESULT_TIMEOUT
                        )
                        if not finished:
                            error = "TimeoutError: abandoned query result timed out"
                            await _cancel_reader_bounded(reader)
                    except BaseException as err:
                        error = f"{type(err).__name__}: {err}"[:300]
                        if not reader.done():
                            await _cancel_reader_bounded(reader)
                    if reader.done():
                        drained, reader_error = _reader_outcome(reader)
                        if reader_error is not None:
                            error = reader_error
                    else:
                        defer_settlement = True
                        target.result_drained = False
                        target.result_error = error
                        _attach_usage(exc, usage)
                        _watch_late_reader(
                            reader, exc, usage, settled, target, client=client
                        )
        except BaseException as err:
            error = f"{type(err).__name__}: {err}"[:300]
        target.result_drained = drained
        target.result_error = error
        _attach_usage(exc, usage)
        if not defer_settlement and not settled.done():
            settled.set_result(usage)
        if not defer_settlement:
            target.client_exited = await _exit_client_bounded(client)

    cleanup = asyncio.create_task(settle())
    target.usage_task = cleanup
    target.usage_settled = settled
    target.exit_cleanup = cleanup
    target.client_exited = False
    _silence_reader(cleanup)
    return cleanup


async def _cancel_sdk_call(
    client: Any,
    reader: asyncio.Task[Any] | None,
    exc: asyncio.CancelledError,
    usage: Usage,
    *,
    pending_result: bool = False,
) -> None:
    target = cast("Any", exc)
    interrupt_ok, interrupt_error = await _interrupt_bounded(
        client, SDK_INTERRUPT_TIMEOUT
    )
    result_drained = reader is None
    result_error: str | None = None
    start_late = False
    if reader is not None:
        if reader.done():
            result_drained, result_error = _reader_outcome(reader)
        else:
            finished = await _wait_task_until(reader, SDK_RESULT_DRAIN_TIMEOUT)
            if finished:
                result_drained, result_error = _reader_outcome(reader)
            else:
                result_error = "TimeoutError: interrupt result drain timed out"
                start_late = True
    target.interrupt_ok = interrupt_ok
    target.interrupt_error = interrupt_error
    if not pending_result:
        target.result_drained = result_drained
        target.result_error = result_error
    if start_late and reader is not None:
        _start_late_settlement(reader, usage, exc, client=client)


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
        client = ClaudeSDKClient(options=options)
        exit_handed_off = False
        reader: asyncio.Task[Any] | None = None
        enter_task: asyncio.Task[Any] | None = None
        query_task: asyncio.Task[Any] | None = None
        query_started = False
        current_exc: BaseException | None = None
        phase = "enter"

        async def send_query() -> None:
            nonlocal query_started
            query_started = True
            await client.query(prompt)

        async def abandon_or_handoff(
            task: asyncio.Task[Any] | None,
            *,
            consume_result: bool = False,
        ) -> bool:
            nonlocal exit_handed_off
            if task is None or task.done():
                return False
            finished = await _abandon_task(task)
            if finished or exit_handed_off:
                return False
            exit_handed_off = True
            if current_exc is not None:
                cast("Any", current_exc).client_exited = False
                cast("Any", current_exc).abandoned_task = task
            if consume_result and current_exc is not None:
                _start_abandoned_settlement(client, task, current_exc, usage)
            else:
                cleanup = asyncio.create_task(
                    _exit_after_abandoned_task(client, task, current_exc)
                )
                if current_exc is not None:
                    cast("Any", current_exc).exit_cleanup = cleanup
                cleanup.add_done_callback(
                    lambda done: None if done.cancelled() else done.exception()
                )
            return True

        try:
            try:
                enter_task = asyncio.create_task(client.__aenter__())
                await asyncio.shield(enter_task)
                phase = "query"
                query_task = asyncio.create_task(send_query())
                await asyncio.shield(query_task)
                phase = "reader"
                reader = asyncio.create_task(
                    collect_text(
                        client.receive_response(),
                        usage=usage,
                        clock=lambda: datetime.now(UTC),
                    )
                )
                # 外层取消不直接取消后台读取器：先显式 interrupt，再等待它
                # 消费 interrupt 收束的最终 result，补齐其中携带的用量。
                return await asyncio.shield(reader)
            except asyncio.CancelledError as exc:
                current_exc = exc
                handed_off_query = False
                if phase == "enter":
                    await abandon_or_handoff(enter_task)
                elif query_task is not None and not query_task.done():
                    handed_off_query = await abandon_or_handoff(
                        query_task, consume_result=True
                    )
                if (
                    reader is None
                    and not handed_off_query
                    and phase == "query"
                    and query_task is not None
                    and query_task.done()
                    and query_started
                    and (
                        query_task.cancelled()
                        or (
                            not query_task.cancelled()
                            and query_task.exception() is None
                        )
                    )
                ):
                    # query 已发出但取消落在建立读取器之前（或 query 以取消收束）：
                    # 请求可能已被供应商接受，仍需尝试读取最终 result。
                    try:
                        reader = asyncio.create_task(
                            collect_text(
                                client.receive_response(),
                                usage=usage,
                                clock=lambda: datetime.now(UTC),
                            )
                        )
                    except Exception:
                        reader = None
                await _cancel_sdk_call(
                    client,
                    reader,
                    exc,
                    usage,
                    pending_result=handed_off_query,
                )
                _attach_usage(exc, usage)
                usage_task = getattr(exc, "usage_task", None)
                if isinstance(usage_task, asyncio.Task) and not usage_task.done():
                    # 迟到任务持有使用连接的责任；finally 不再抢先退出上下文。
                    exit_handed_off = True
                raise
            except Exception as exc:
                current_exc = exc
                if enter_task is not None and not enter_task.done():
                    await abandon_or_handoff(enter_task)
                if query_task is not None and not query_task.done():
                    await abandon_or_handoff(query_task)
                if reader is not None and not reader.done():
                    await _cancel_reader_bounded(reader)
                _attach_usage(exc, usage)
                raise
        finally:
            if not exit_handed_off:
                exited = await _exit_client_bounded(client)
                if current_exc is not None:
                    cast("Any", current_exc).client_exited = exited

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
        outbox_dir: str | None = None,
    ) -> None:
        self._db = db
        self._callbacks = callbacks
        self._run = run
        self._sem = asyncio.Semaphore(concurrency)
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._outer_tasks: dict[str, asyncio.Task[None]] = {}
        self._inner_tasks: dict[str, asyncio.Task[None]] = {}
        self._executions: dict[str, _Execution] = {}
        self._ids: dict[str, str] = {}
        self._preemptible: dict[str, bool] = {}
        self._result_chars = result_chars
        self._cost = cost
        self._cap = cap
        self._audit = audit
        self._callback_max_pending = callback_max_pending
        self._locks: dict[str, asyncio.Lock] = {}
        self._late_tasks: set[asyncio.Task[None]] = set()
        self._unpersisted_pending = _UNPERSISTED_PENDING
        # outbox 路径不是身份：记录读取时的内容摘要，清理只删已消费的那一份。
        self._pending_files: dict[str, dict[Path, str]] = {}
        self._instance_id = uuid.uuid4().hex
        self._outbox_dir = self._resolve_outbox_dir(outbox_dir)

    def _resolve_outbox_dir(self, explicit: str | None) -> Path:
        if explicit:
            return Path(explicit)
        configured = os.environ.get("DXKUMA_DELEGATE_OUTBOX_DIR")
        if configured:
            return Path(configured)
        db_obj = getattr(self._db, "_db", None)
        dsn = getattr(db_obj, "dsn", None)
        if isinstance(dsn, str) and dsn:
            try:
                url = make_url(dsn)
            except Exception:
                url = None
            if url is not None and url.get_backend_name() == "sqlite":
                database = url.database
                if database and database != ":memory:":
                    path = Path(database)
                    return path.parent / f".{path.name}.delegate-cost-outbox"
            digest = hashlib.sha256(dsn.encode("utf-8")).hexdigest()[:16]
            data_dir = os.environ.get("DXKUMA_DATA_DIR")
            if data_dir:
                return Path(data_dir) / f"delegate-cost-outbox-{digest}"
            # 容器部署持久化 /app/data；该目录存在时 outbox 必须随数据卷跨容器保留。
            persistent = Path("/app/data")
            if persistent.is_dir():
                return persistent / f"delegate-cost-outbox-{digest}"
            return Path(tempfile.gettempdir()) / f"dxkuma-delegate-cost-outbox-{digest}"
        return Path(tempfile.gettempdir()) / "dxkuma-delegate-cost-outbox"

    @staticmethod
    def _pending_key(task_id: str, charge_key: str) -> str:
        return task_id if charge_key == "base" else f"{task_id}:{charge_key}"

    def _outbox_path(
        self, task_id: str, charge_key: str = "base", *, unique: bool = False
    ) -> Path:
        if charge_key == "base":
            return self._outbox_dir / f"{task_id}.json"
        suffix = uuid.uuid4().hex if unique else "0"
        return self._outbox_dir / f"{task_id}.{charge_key}.{suffix}.json"

    def _outbox_paths(self, task_id: str, charge_key: str = "base") -> list[Path]:
        if not self._outbox_dir.is_dir():
            return []
        if charge_key == "base":
            paths = [self._outbox_dir / f"{task_id}.json"]
            paths.extend(sorted(self._outbox_dir.glob(f"{task_id}.base.*.json")))
            return paths
        return sorted(self._outbox_dir.glob(f"{task_id}.{charge_key}.*.json"))

    def _write_outbox(
        self,
        chat_id: str,
        task_id: str,
        events: list[dict[str, Any]],
        fallback_at: datetime | None,
        *,
        charge_key: str = "base",
    ) -> Path | None:
        tmp: Path | None = None
        try:
            self._outbox_dir.mkdir(parents=True, exist_ok=True)
            payload = {
                "task_id": task_id,
                "chat_id": chat_id,
                "charge_key": charge_key,
                "fallback_at": fallback_at.isoformat() if fallback_at else None,
                "events": [
                    {
                        "event_key": str(event.get("event_key") or "base"),
                        "tokens": int(event.get("tokens") or 0),
                        "cache_read": int(event.get("cache_read") or 0),
                        "cache_creation": int(event.get("cache_creation") or 0),
                        "incurred_at": (
                            event["incurred_at"].isoformat()
                            if isinstance(event.get("incurred_at"), datetime)
                            else None
                        ),
                        "conflicted": bool(event.get("conflicted")),
                    }
                    for event in events
                ],
            }
            raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode(
                "utf-8"
            )
            digest = hashlib.sha256(raw).hexdigest()[:32]
            # 路径由任务、费用类别和内容摘要共同决定：不同费用事实永不合法
            # 复用同一路径，并发清理因此不会误删另一份新费用。
            path = self._outbox_dir / f"{task_id}.{charge_key}.{digest}.json"
            if path.exists():
                return path
            tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
            with open(tmp, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
            tmp = None
            # 目录 fsync 尽力而为；Windows 上目录 fd 可能不可用。
            try:
                dir_fd = os.open(self._outbox_dir, os.O_RDONLY)
            except OSError:
                dir_fd = None
            if dir_fd is not None:
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            return path
        except Exception:
            if tmp is not None:
                with suppress(Exception):
                    tmp.unlink(missing_ok=True)
            logger.warning("delegate cost outbox write failed: task_id=%s", task_id)
            return None

    def _clear_outbox(self, task_id: str, charge_key: str = "base") -> None:
        with suppress(Exception):
            for path in self._outbox_paths(task_id, charge_key):
                path.unlink(missing_ok=True)

    @staticmethod
    def _clear_outbox_paths(
        paths: Iterable[Path] | Mapping[Path, str],
    ) -> None:
        items = list(
            paths.items()
            if isinstance(paths, Mapping)
            else ((path, None) for path in paths)
        )
        for path, digest in items:
            # 先原子改名独占这个文件实例；路径名本身可被旧 writer 复用，
            # 改名失败时保留原路径，不以摘要检查代替所有权。
            claim = path.with_name(
                f"{path.stem}.cleanup.{os.getpid()}.{uuid.uuid4().hex}.json"
            )
            try:
                os.replace(path, claim)
            except OSError:
                continue
            try:
                if digest is not None:
                    try:
                        current = hashlib.sha256(claim.read_bytes()).hexdigest()
                    except OSError:
                        continue
                    if current != digest:
                        # 改名后拿到的已不是消费时那份内容；claim 继续作为
                        # 恢复载体留在 outbox，原路径上的新费用也不受影响。
                        continue
                claim.unlink(missing_ok=True)
            except OSError:
                continue

    @staticmethod
    def _event_identity(event: dict[str, Any]) -> str:
        at = event.get("incurred_at")
        if isinstance(at, datetime):
            at_value = (
                at.astimezone(UTC).isoformat()
                if at.tzinfo
                else at.replace(tzinfo=UTC).isoformat()
            )
        else:
            at_value = str(at)
        return (
            f"{int(event.get('tokens') or 0)}:"
            f"{int(event.get('cache_read') or 0)}:"
            f"{int(event.get('cache_creation') or 0)}:{at_value}"
        )

    @classmethod
    def _merge_outbox_events(
        cls, existing: list[dict[str, Any]], incoming: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], bool]:
        merged = [dict(event) for event in existing]
        by_key = {str(event.get("event_key") or "base"): event for event in merged}
        changed = False
        for event in incoming:
            key = str(event.get("event_key") or "base")
            previous = by_key.get(key)
            if previous is None:
                merged.append(dict(event))
                by_key[key] = merged[-1]
                changed = True
                continue
            if cls._event_identity(previous) == cls._event_identity(event):
                continue
            # 同键金额/发生时间不一致时不能静默丢弃；两份事实保留为身份
            # 争议，不自动相加成两笔正式费用，派生稳定新键承载第二份证据。
            previous["conflicted"] = True
            changed = True
            digest = hashlib.sha256(
                f"{key}:{cls._event_identity(event)}".encode()
            ).hexdigest()[:24]
            new_key = f"dup:{digest}"
            while new_key in by_key and cls._event_identity(
                by_key[new_key]
            ) != cls._event_identity(event):
                digest = hashlib.sha256(f"{new_key}:{key}".encode()).hexdigest()[:24]
                new_key = f"dup:{digest}"
            if new_key not in by_key:
                clone = dict(event)
                clone["event_key"] = new_key
                clone["conflicted"] = True
                merged.append(clone)
                by_key[new_key] = clone
                changed = True
        return merged, changed

    def _read_outbox(
        self,
    ) -> list[tuple[str, str, list[dict[str, Any]], datetime | None, str, Path, str]]:
        if not self._outbox_dir.is_dir():
            return []
        result: list[
            tuple[str, str, list[dict[str, Any]], datetime | None, str, Path, str]
        ] = []
        for path in sorted(self._outbox_dir.glob("*.json")):
            # 旧 writer 可能把新费用写回旧路径；如果同摘要的内容寻址副本
            # 已存在，旧路径由另一个清理者持有，本次不移动/删除它。
            if path.name.count(".") == 1:
                try:
                    base_content = path.read_bytes()
                except OSError:
                    continue
                sibling = self._outbox_dir / (
                    f"{path.stem}.base."
                    f"{hashlib.sha256(base_content).hexdigest()[:32]}.json"
                )
                try:
                    if sibling.exists() and sibling.read_bytes() == base_content:
                        continue
                except OSError:
                    pass
            # 旧格式路径不含内容摘要，其他版本 writer 可能复用同一路径。
            # 先原子认领成本次独占文件，再把内容归位到内容寻址路径；
            # 后续清理只删除自己认领的那一份，绝不会碰旧路径上的新费用。
            claim = path.with_name(
                f"{path.stem}.claimed.{os.getpid()}.{uuid.uuid4().hex}.json"
            )
            try:
                os.replace(path, claim)
            except FileNotFoundError:
                continue
            except OSError:
                # 无法原子认领时保留原路径读取，由摘要校验兜底清理。
                claim = path
            try:
                content = claim.read_bytes()
                digest = hashlib.sha256(content).hexdigest()
                raw = json.loads(content.decode("utf-8"))
                task_id = str(raw["task_id"])
                chat_id = str(raw["chat_id"])
                charge_key = str(raw.get("charge_key") or "base")
                fallback_raw = raw.get("fallback_at")
                fallback_at = (
                    datetime.fromisoformat(str(fallback_raw)) if fallback_raw else None
                )
                events: list[dict[str, Any]] = []
                for item in raw.get("events") or []:
                    at_raw = item.get("incurred_at")
                    at = datetime.fromisoformat(str(at_raw)) if at_raw else None
                    events.append(
                        {
                            "event_key": str(item.get("event_key") or "base"),
                            "tokens": int(item.get("tokens") or 0),
                            "cache_read": int(item.get("cache_read") or 0),
                            "cache_creation": int(item.get("cache_creation") or 0),
                            "incurred_at": at,
                            "conflicted": bool(item.get("conflicted")),
                        }
                    )
                if task_id and chat_id and events:
                    canonical = (
                        self._outbox_dir / f"{task_id}.{charge_key}.{digest[:32]}.json"
                    )
                    owned = claim
                    if claim != canonical:
                        try:
                            os.replace(claim, canonical)
                        except FileNotFoundError:
                            pass
                        except OSError:
                            owned = claim
                        else:
                            owned = canonical
                    if claim == path and owned == path:
                        # 两次原子改归位都失败：旧路径仍是复用的名字，先保留
                        # 一份内容寻址快照作为文件实例所有权，再清理旧路径；
                        # 旧路径存在时旧 writer 会改走后备内容寻址路径。
                        snapshot_ok = False
                        try:
                            canonical.parent.mkdir(parents=True, exist_ok=True)
                            existing_ok = (
                                canonical.exists() and canonical.read_bytes() == content
                            )
                            if not existing_ok:
                                tmp = canonical.with_name(
                                    f".{canonical.name}.{os.getpid()}."
                                    f"{uuid.uuid4().hex}.tmp"
                                )
                                try:
                                    with open(tmp, "wb") as handle:
                                        handle.write(content)
                                        handle.flush()
                                        os.fsync(handle.fileno())
                                    os.replace(tmp, canonical)
                                    tmp = None
                                finally:
                                    if tmp is not None:
                                        with suppress(OSError):
                                            tmp.unlink(missing_ok=True)
                            snapshot_ok = True
                        except OSError:
                            snapshot_ok = False
                        if snapshot_ok:
                            result.append(
                                (
                                    task_id,
                                    chat_id,
                                    events,
                                    fallback_at,
                                    charge_key,
                                    path,
                                    digest,
                                )
                            )
                            result.append(
                                (
                                    task_id,
                                    chat_id,
                                    events,
                                    fallback_at,
                                    charge_key,
                                    canonical,
                                    digest,
                                )
                            )
                        else:
                            result.append(
                                (
                                    task_id,
                                    chat_id,
                                    events,
                                    fallback_at,
                                    charge_key,
                                    path,
                                    digest,
                                )
                            )
                    else:
                        result.append(
                            (
                                task_id,
                                chat_id,
                                events,
                                fallback_at,
                                charge_key,
                                owned if owned != path else path,
                                digest,
                            )
                        )
                elif claim != path:
                    with suppress(OSError):
                        os.replace(claim, path)
            except Exception:
                quarantine = path.with_name(f"{path.name}.corrupt")
                if quarantine.exists():
                    quarantine = path.with_name(
                        f"{path.name}.{uuid.uuid4().hex}.corrupt"
                    )
                try:
                    os.replace(claim, quarantine)
                except OSError:
                    pass
                logger.warning(
                    "delegate cost outbox corrupted; quarantined: %s", path.name
                )
                continue
        return result

    def _load_outbox(self, chat_id: str | None = None) -> None:
        for (
            task_id,
            record_chat,
            events,
            fallback_at,
            charge_key,
            path,
            digest,
        ) in self._read_outbox():
            if chat_id is not None and record_chat != chat_id:
                continue
            key = self._pending_key(task_id, charge_key)
            self._pending_files.setdefault(key, {})[path] = digest
            existing = self._unpersisted_pending.get(key)
            if existing is None:
                self._unpersisted_pending[key] = (
                    record_chat,
                    events,
                    fallback_at,
                    charge_key,
                )
            else:
                merged, _ = self._merge_outbox_events(list(existing[1]), events)
                self._unpersisted_pending[key] = (
                    record_chat,
                    merged,
                    existing[2] or fallback_at,
                    charge_key,
                )

    def _lock(self, chat_id: str) -> asyncio.Lock:
        return self._locks.setdefault(chat_id, asyncio.Lock())

    def _forget(
        self, chat_id: str, task: asyncio.Task[None], task_id: str
    ) -> Callable[[asyncio.Task[None]], None]:
        def done(finished: asyncio.Task[None]) -> None:
            execution = self._executions.get(task_id)
            if (
                execution is not None
                and (execution.inner is None or execution.inner.done())
                and (execution.guardian is None or execution.guardian.done())
            ):
                self._executions.pop(task_id, None)
            if self._tasks.get(chat_id) is not finished:
                return
            self._tasks.pop(chat_id, None)
            outer = self._outer_tasks.get(chat_id)
            if outer is not None and outer.done():
                self._outer_tasks.pop(chat_id, None)
            inner = self._inner_tasks.get(chat_id)
            if inner is not None and inner.done():
                self._inner_tasks.pop(chat_id, None)
            delegate_store.unregister_delegate_execution(task_id)
            lock = self._locks.get(chat_id)
            if lock is not None and not lock.locked() and not lock._waiters:
                self._locks.pop(chat_id, None)

        return done

    def busy(self, chat_id: str) -> bool:
        task = self._tasks.get(chat_id)
        if task is not None and not task.done():
            return True
        inner = self._inner_tasks.get(chat_id)
        return inner is not None and not inner.done()

    def _cancel_target(self, chat_id: str) -> asyncio.Task[None] | None:
        outer = self._outer_tasks.get(chat_id)
        if outer is not None and not outer.done():
            return outer
        inner = self._inner_tasks.get(chat_id)
        if inner is not None and not inner.done():
            return inner
        return self._tasks.get(chat_id)

    async def start(
        self,
        chat_id: str,
        prompt: str,
        *,
        preemptible: bool = False,
        forget_version: int | None = None,
        owner_guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        origin_round_id: str | None = None,
    ) -> str | None:
        if origin_round_id is None and owner_guard is not None:
            owner = getattr(owner_guard, "__self__", None)
            round_obj = getattr(owner, "round", None)
            candidate = getattr(round_obj, "id", None)
            if isinstance(candidate, str) and candidate:
                origin_round_id = candidate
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
                    origin_round_id=origin_round_id,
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
                self._executions[task_id] = _Execution(task_id=task_id, outer=task)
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
                    chat_id=chat_id,
                )
                raise
            self._tasks[chat_id] = task
            self._outer_tasks[chat_id] = task
            self._ids[chat_id] = task_id
            self._preemptible[chat_id] = preemptible
            task.add_done_callback(self._forget(chat_id, task, task_id))
            return task_id

    async def flush_pending_callbacks(self, chat_id: str | None = None) -> int:
        """重投 callback_pending 委托并补偿待记账用量，可安全重复调用。"""
        if chat_id is not None:
            async with self._lock(chat_id):
                return await self._flush_pending_callbacks(chat_id)
        rows = await self._db.pending_callbacks()
        delivered = 0
        self._load_outbox()
        cost_rows = await self._db.pending_cost_rows()
        ledger_chats = set(await self._db.pending_cost_chats())
        chats = (
            {str(row["chat_id"]) for row in rows}
            | {str(row["chat_id"]) for row in cost_rows if "chat_id" in row}
            | ledger_chats
            | {
                pending_chat
                for pending_chat, _events, _at, _charge_key in (
                    self._unpersisted_pending.values()
                )
            }
        )
        for cid in sorted(chats):
            async with self._lock(cid):
                delivered += await self._flush_pending_callbacks(cid)
        return delivered

    @staticmethod
    def _pending_cost_values(row: dict[str, Any]) -> tuple[int, int, int] | None:
        if "cost_tokens" in row:
            raw = (
                row.get("cost_tokens"),
                row.get("cost_cache_read"),
                row.get("cost_cache_creation"),
            )
        else:
            raw = (
                row.get("tokens"),
                row.get("cache_read"),
                row.get("cache_creation"),
            )
        if all(value is None for value in raw):
            return None
        tokens, cache_read, cache_creation = (max(0, int(value or 0)) for value in raw)
        return tokens, cache_read, cache_creation

    async def _settle_pending_cost(
        self,
        session: AsyncSession,
        chat_id: str,
        task_id: str,
        row: dict[str, Any],
    ) -> bool:
        entries = await self._db.pending_cost_entries(task_id=task_id, session=session)
        if entries:
            for snapshot in entries:
                charge_key = str(snapshot["charge_key"])
                disputer = getattr(self._db, "legacy_disputed_keys", None)
                disputed = (
                    await disputer(task_id, charge_key, session=session)
                    if callable(disputer)
                    else None
                )
                if disputed is not None and disputed[0]:
                    # 整条待账争议未核销：保留台账，不把不可信残量写入正式成本。
                    continue
                disputed_keys: set[str] = disputed[1] if disputed is not None else set()
                initial = self._pending_cost_values(snapshot) or (0, 0, 0)
                fallback_at = (
                    snapshot.get("incurred_at")
                    or row.get("updated_at")
                    or row.get("created_at")
                )
                snapshot_chat = str(snapshot.get("chat_id") or chat_id)
                raw_events = await self._db.pending_cost_events(
                    task_id, charge_key, session=session
                )
                canonical_key = (
                    "base" if charge_key == "base" else usage_event_key(*initial)
                )
                canonical = {
                    "task_id": task_id,
                    "charge_key": charge_key,
                    "event_key": canonical_key,
                    "chat_id": snapshot_chat,
                    "tokens": initial[0],
                    "cache_read": initial[1],
                    "cache_creation": initial[2],
                    "incurred_at": fallback_at,
                }
                # 汇总与明细分别读取时，两者可能来自不同提交快照；并发追加
                # 是合法增量，必须以逐事件明细的稳定身份并入，不能按旧汇总
                # 覆盖清账。最终仍在同一锁快照内复核汇总与明细一致性。
                events = (
                    [{**dict(event), "chat_id": snapshot_chat} for event in raw_events]
                    if raw_events
                    else [canonical]
                )
                blocker = getattr(self._db, "pending_cost_blocked_events", None)

                async def blocked_events(
                    items: list[dict[str, Any]],
                    *,
                    _blocker=blocker,
                    _charge_key=charge_key,
                ) -> set[str]:
                    if not callable(_blocker) or not items:
                        return set()
                    return await _blocker(task_id, _charge_key, items, session=session)

                blocked_keys = set(disputed_keys)
                blocked_keys.update(await blocked_events(events))
                covered_keys: set[str] = set()

                async def pay(
                    event: dict[str, Any],
                    charge_key: str = charge_key,
                    fallback_at: datetime | None = fallback_at,
                    snapshot_chat: str = snapshot_chat,
                ) -> bool:
                    values = self._pending_cost_values(event) or (0, 0, 0)
                    if not any(values):
                        return True
                    if self._cost is None:
                        return False
                    event_key = str(event["event_key"])
                    await self._cost.add(
                        "delegate",
                        amount=0.0,
                        tokens=values[0],
                        cache_read=values[1],
                        cache_creation=values[2],
                        chat_id=str(event.get("chat_id") or snapshot_chat),
                        task_id=task_id,
                        cost_key=ledger_cost_key(charge_key, event_key),
                        charge_key=charge_key,
                        occurred_at=event.get("incurred_at") or fallback_at,
                        session=session,
                    )
                    return True

                for event in events:
                    event_key = str(event["event_key"])
                    if event_key in blocked_keys:
                        continue
                    if not await pay(event):
                        return False
                    covered_keys.add(event_key)
                # 成本写入可能阻塞；写完后锁住聚合行并吸收等待期间追加的
                # 增量事件，逐事件用稳定成本键再次写入后再清账。
                latest = await self._db.lock_pending_entry(
                    task_id, charge_key, session=session
                )
                if latest is not None:
                    latest_values = self._pending_cost_values(latest) or (0, 0, 0)
                    latest_events = await self._db.pending_cost_events(
                        task_id, charge_key, session=session
                    )
                    if latest_events:
                        blocked_keys.update(await blocked_events(latest_events))
                        totals = (
                            sum(
                                max(0, int(ev.get("tokens") or 0))
                                for ev in latest_events
                            ),
                            sum(
                                max(0, int(ev.get("cache_read") or 0))
                                for ev in latest_events
                            ),
                            sum(
                                max(0, int(ev.get("cache_creation") or 0))
                                for ev in latest_events
                            ),
                        )
                        if totals != latest_values:
                            raise RuntimeError(
                                "pending_cost 汇总与明细不一致："
                                f"{task_id}/{charge_key} "
                                f"aggregate={latest_values} events={totals}"
                            )
                        for event in latest_events:
                            event_key = str(event["event_key"])
                            if event_key in covered_keys or event_key in blocked_keys:
                                continue
                            if not await pay(event):
                                return False
                            covered_keys.add(event_key)
                    elif any(latest_values):
                        latest_chat = str(latest.get("chat_id") or snapshot_chat)
                        latest_key = (
                            "base"
                            if charge_key == "base"
                            else usage_event_key(*latest_values)
                        )
                        if latest_key not in covered_keys:
                            latest_canonical = {
                                "task_id": task_id,
                                "charge_key": charge_key,
                                "event_key": latest_key,
                                "chat_id": latest_chat,
                                "tokens": latest_values[0],
                                "cache_read": latest_values[1],
                                "cache_creation": latest_values[2],
                                "incurred_at": latest.get("incurred_at") or fallback_at,
                            }
                            if latest_key in blocked_keys:
                                pass
                            elif not await pay(latest_canonical):
                                return False
                            else:
                                covered_keys.add(latest_key)
                if disputed is not None or blocked_keys:
                    settled = covered_keys - blocked_keys
                    if settled:
                        await self._db.clear_pending_events(
                            task_id,
                            charge_key,
                            settled,
                            session=session,
                        )
                else:
                    await self._db.clear_pending_charge(
                        task_id, charge_key, session=session
                    )
            return True
        values = self._pending_cost_values(row)
        if values is None:
            return True
        tokens, cache_read, cache_creation = values
        if tokens > 0 or cache_read > 0 or cache_creation > 0:
            if self._cost is None:
                return False
            await self._cost.add(
                "delegate",
                amount=0.0,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                chat_id=chat_id,
                task_id=task_id,
                cost_key="base",
                occurred_at=row.get("updated_at") or row.get("created_at"),
                session=session,
            )
        await self._db.clear_pending_cost(task_id, session=session)
        return True

    async def _flush_pending_costs(self, chat_id: str | None = None) -> int:
        entries = await self._db.pending_cost_entries(chat_id=chat_id)
        cleared = 0
        task_ids: set[str] = set()
        for entry in entries:
            task_id = str(entry["task_id"])
            if task_id in task_ids:
                continue
            task_ids.add(task_id)
            cid = str(entry["chat_id"])
            values = self._pending_cost_values(entry) or (0, 0, 0)
            try:
                async with self._db.transaction() as session:
                    await self._db.lock_chat_forget(cid, session=session)
                    current = await self._db.lock_row(task_id, session=session)
                    if (
                        current is not None
                        and current.get("state") == "callback_pending"
                    ):
                        continue
                    if await self._settle_pending_cost(
                        session, cid, task_id, current or {}
                    ):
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
        rows = await self._db.pending_cost_rows(chat_id)
        for row in rows:
            if row.get("state") == "callback_pending":
                continue
            task_id = str(row["id"])
            if task_id in task_ids:
                continue
            values = self._pending_cost_values(row)
            if values is None:
                continue
            cid = str(row["chat_id"])
            try:
                async with self._db.transaction() as session:
                    await self._db.lock_chat_forget(cid, session=session)
                    current = await self._db.lock_row(task_id, session=session)
                    if current is None or current.get("state") == "callback_pending":
                        continue
                    if await self._settle_pending_cost(session, cid, task_id, current):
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
        self._load_outbox(chat_id)
        for pending_key, (
            pending_chat,
            pending_events,
            pending_at,
            pending_charge_key,
        ) in list(self._unpersisted_pending.items()):
            if pending_chat != chat_id:
                continue
            pending_task_id = (
                pending_key
                if pending_charge_key == "base"
                else pending_key.rsplit(":", 1)[0]
            )
            source_files = dict(self._pending_files.get(pending_key, {}))
            if await self._persist_pending_usage(
                pending_chat,
                pending_task_id,
                pending_events,
                pending_at,
                charge_key=pending_charge_key,
                source_files=source_files,
            ):
                self._unpersisted_pending.pop(pending_key, None)
                self._pending_files.pop(pending_key, None)
                self._clear_outbox_paths(source_files)
                row = await self._db.by_id(pending_task_id)
                if row is not None and row["state"] == "running":
                    totals = (
                        sum(
                            max(0, int(ev.get("tokens") or 0)) for ev in pending_events
                        ),
                        sum(
                            max(0, int(ev.get("cache_read") or 0))
                            for ev in pending_events
                        ),
                        sum(
                            max(0, int(ev.get("cache_creation") or 0))
                            for ev in pending_events
                        ),
                    )
                    await self._db.finish(
                        pending_task_id,
                        state="cancelled",
                        result=None,
                        owner_id=row.get("owner_id"),
                        chat_id=pending_chat,
                        cost_key=pending_charge_key,
                        cost_events=pending_events,
                        cost_incurred_at=pending_at,
                        **_cost_columns(totals if any(totals) else None),
                    )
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
                    origin_round_id = current.get("origin_round_id")
                    if origin_round_id and await round_ephemeral_cleaned(
                        session, str(origin_round_id)
                    ):
                        await self._db.cancel_pending_callback(
                            row["id"], session=session
                        )
                        await self._db.scrub_content(row["id"], session=session)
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
                            origin_round_id=current.get("origin_round_id"),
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
        forget_version: int | None = None,
    ) -> CancelStatus:
        """公开取消的完整业务截止：覆盖数据库等待、锁与本地任务退出。"""
        try:
            async with asyncio.timeout(DELEGATE_CANCEL_WAIT_SECONDS):
                return await self._cancel_impl(
                    chat_id,
                    guard=guard,
                    wait=wait,
                    forget_version=forget_version,
                )
        except TimeoutError:
            return CancelStatus.TIMEOUT

    async def _cancel_impl(
        self,
        chat_id: str,
        *,
        guard: Callable[[AsyncSession], Awaitable[None]] | None = None,
        wait: bool = True,
        forget_version: int | None = None,
    ) -> CancelStatus:
        local_task: asyncio.Task[None] | None = None
        generation: _Execution | None = None
        task_id: str | None = None
        async with self._lock(chat_id):
            task = self._cancel_target(chat_id)
            local_id = self._ids.get(chat_id)
            if task is not None and not task.done() and local_id is not None:
                requested = await self._db.request_cancel(
                    local_id,
                    guard=guard,
                    chat_id=chat_id,
                    forget_version=forget_version,
                )
                if not requested:
                    current = await self._db.by_id(local_id)
                    if current is None:
                        return CancelStatus.NONE
                    if current["state"] != "running":
                        return _status_for_state(current["state"])
                local_task = task
                task_id = local_id
                generation = self._executions.get(local_id)
                if generation is None:
                    generation = _Execution(
                        task_id=local_id,
                        outer=self._outer_tasks.get(chat_id),
                        inner=self._inner_tasks.get(chat_id),
                        guardian=self._tasks.get(chat_id),
                    )
            else:
                row = await self._db.latest_running(chat_id)
                if row is None:
                    return CancelStatus.NONE
                task_id = row["id"]
                requested = await self._db.request_cancel(
                    task_id,
                    guard=guard,
                    chat_id=chat_id,
                    forget_version=forget_version,
                )
                if not requested:
                    current = await self._db.by_id(task_id)
                    if current is None:
                        return CancelStatus.NONE
                    if current["state"] != "running":
                        return _status_for_state(current["state"])
        assert task_id is not None
        if local_task is not None:
            if not wait:
                if not local_task.done() and local_task.cancelling() == 0:
                    local_task.cancel()
                return CancelStatus.REQUESTED
            loop = asyncio.get_running_loop()
            deadline = loop.time() + DELEGATE_CANCEL_WAIT_SECONDS
            assert generation is not None
            current_task: asyncio.Task[None] | None = local_task
            seen: set[int] = set()
            while True:
                if current_task is not None and not current_task.done():
                    if current_task.cancelling() == 0:
                        current_task.cancel()
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        return CancelStatus.TIMEOUT
                    done, _pending = await asyncio.wait(
                        {current_task}, timeout=remaining
                    )
                    if current_task not in done:
                        return CancelStatus.TIMEOUT
                    if not current_task.cancelled():
                        with suppress(BaseException):
                            current_task.exception()
                    seen.add(id(current_task))
                # 只等待取消启动时绑定代次的任务，绝不重新按 chat 读取，
                # 否则旧取消会误作用到随后合法启动的新代次。
                next_task: asyncio.Task[None] | None = None
                for candidate in (
                    generation.inner,
                    generation.guardian,
                    generation.outer,
                ):
                    if (
                        candidate is not None
                        and not candidate.done()
                        and id(candidate) not in seen
                    ):
                        next_task = candidate
                        break
                if next_task is None:
                    break
                current_task = next_task
            row = await self._db.by_id(task_id)
            if row is not None and row["state"] == "running":
                active_generation = [
                    candidate
                    for candidate in (
                        generation.inner,
                        generation.guardian,
                        generation.outer,
                    )
                    if candidate is not None and not candidate.done()
                ]
                if active_generation:
                    return CancelStatus.TIMEOUT
                persisted = await self._finish_with_unpersisted_usage(task_id, chat_id)
                if persisted is CancelStatus.TIMEOUT:
                    return persisted
                if persisted is None:
                    await self._db.finish(
                        task_id,
                        state="cancelled",
                        result=None,
                        owner_id=self._instance_id,
                        chat_id=chat_id,
                    )
                row = await self._db.by_id(task_id)
            return _status_for_state(row["state"] if row else None)
        if not wait:
            return CancelStatus.REQUESTED
        persisted = await self._finish_with_unpersisted_usage(task_id, chat_id)
        if persisted is not None:
            return persisted
        return await self._wait_stopped(task_id)

    async def _finish_with_unpersisted_usage(
        self, task_id: str, chat_id: str
    ) -> CancelStatus | None:
        self._load_outbox(chat_id)
        pending_key = (
            task_id
            if task_id in self._unpersisted_pending
            else self._pending_key(task_id, "late")
        )
        unpersisted = self._unpersisted_pending.get(pending_key)
        if unpersisted is None:
            return None
        pending_chat, pending_events, pending_at, pending_charge_key = unpersisted
        source_files = dict(self._pending_files.get(pending_key, {}))
        if not await self._persist_pending_usage(
            pending_chat,
            task_id,
            pending_events,
            pending_at,
            charge_key=pending_charge_key,
            source_files=source_files,
        ):
            return CancelStatus.TIMEOUT
        totals = (
            sum(max(0, int(ev.get("tokens") or 0)) for ev in pending_events),
            sum(max(0, int(ev.get("cache_read") or 0)) for ev in pending_events),
            sum(max(0, int(ev.get("cache_creation") or 0)) for ev in pending_events),
        )
        current = await self._db.by_id(task_id)
        owner_id = current.get("owner_id") if current is not None else None
        try:
            await self._db.finish(
                task_id,
                state="cancelled",
                result=None,
                owner_id=owner_id,
                chat_id=chat_id,
                cost_key=pending_charge_key,
                cost_events=pending_events,
                cost_incurred_at=pending_at,
                **_cost_columns(totals if any(totals) else None),
            )
        except BaseException:
            return CancelStatus.TIMEOUT
        self._unpersisted_pending.pop(pending_key, None)
        self._pending_files.pop(pending_key, None)
        self._clear_outbox_paths(source_files)
        row = await self._db.by_id(task_id)
        return _status_for_state(row["state"] if row else None)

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
                finished = await _wait_task_until(
                    pending_read,
                    min(0.5, max(0.01, lease_seconds)),
                )
                if not finished:
                    _silence_reader(pending_read)

    async def _request_stop(self, task_id: str) -> bool:
        """停止路径先落库取消请求，再取消内部执行器，供其他实例识别收尾中。"""
        timeout = min(
            DELEGATE_CANCEL_WAIT_SECONDS,
            max(1.0, delegate_store.DELEGATE_LEASE_SECONDS),
        )
        try:
            async with asyncio.timeout(timeout):
                return await self._db.request_cancel(
                    task_id, owner_id=self._instance_id
                )
        except Exception as exc:
            if self._audit is not None:
                with suppress(Exception):
                    await self._emit_audit(
                        "delegate_stop_request_failed",
                        task_id=task_id,
                        reason=f"{type(exc).__name__}: {exc}"[:300],
                    )
            return False

    async def _work(self, chat_id: str, task_id: str, prompt: str) -> None:
        execution = self._executions.get(task_id)
        if execution is None:
            execution = _Execution(task_id=task_id)
            self._executions[task_id] = execution
        lost = asyncio.Event()
        finalizing = asyncio.Event()
        stop_decided = asyncio.Event()
        heartbeat = asyncio.create_task(self._keep_lease(task_id, lost, finalizing))
        inner = asyncio.create_task(
            self._work_inner(chat_id, task_id, prompt, finalizing, stop_decided)
        )
        self._inner_tasks[chat_id] = inner
        execution.inner = inner
        lost_wait = asyncio.create_task(lost.wait())
        stop_sent = False
        inner_settled = False
        inner_budget = DELEGATE_INNER_STOP_WAIT_SECONDS

        async def stop_inner(*, wait_unbounded: bool = False) -> None:
            nonlocal stop_sent, inner_settled
            stop_decided.set()
            if not inner.done() and inner.cancelling() == 0:
                inner.cancel()
            if not stop_sent:
                stop_sent = True
                # 重复取消不得打断停止请求落库，但整个停止仍有固定上限。
                await _wait_task_bounded(
                    asyncio.create_task(self._request_stop(task_id)),
                    DELEGATE_CANCEL_WAIT_SECONDS,
                )
            if not inner.done():
                if wait_unbounded:
                    # 其他实例发出的停止请求：旧执行器持续持有活动资格与
                    # 停止租约，直到内层真正退出，不能只交回外层就丢下内层。
                    await _wait_task_uncancellable(inner, limit=None)
                else:
                    # 内层即使吞掉取消也必须在固定预算内结束，不能无限 shield 等待。
                    await _wait_task_bounded(inner, inner_budget)
            inner_settled = True
            if inner.done() and not inner.cancelled():
                with suppress(BaseException):
                    inner.exception()

        try:
            try:
                await asyncio.wait(
                    {inner, lost_wait}, return_when=asyncio.FIRST_COMPLETED
                )
            except asyncio.CancelledError:
                await stop_inner()
            else:
                if lost.is_set() and not inner.done():
                    await stop_inner(wait_unbounded=True)
        finally:
            guardian_installed = False
            try:
                lost_wait.cancel()
                await _wait_task_bounded(lost_wait, 1.0)
                if not inner.done() and not inner_settled:
                    await stop_inner()
                elif inner.done() and not inner.cancelled():
                    with suppress(BaseException):
                        inner.exception()
                if not inner.done():
                    # 不配合取消的内层不得拖住外层等待，但心跳、本地活动登记与
                    # busy 保护要持续到内层真正退出，避免过期回收器提前接管。

                    async def _guard_inner() -> None:
                        try:
                            while not inner.done():
                                try:
                                    # 守护任务被取消时也不能提前退出：先取消内层
                                    # 并继续守着，直到内层真正结束才释放活动资格。
                                    await asyncio.shield(inner)
                                except asyncio.CancelledError:
                                    if not inner.done() and inner.cancelling() == 0:
                                        inner.cancel()
                                except BaseException:
                                    if inner.done():
                                        break
                            if inner.done() and not inner.cancelled():
                                with suppress(BaseException):
                                    inner.exception()
                        finally:
                            if self._inner_tasks.get(chat_id) is inner:
                                self._inner_tasks.pop(chat_id, None)
                            heartbeat.cancel()
                            await _wait_task_bounded(heartbeat, 1.0)
                            delegate_store.unregister_delegate_execution(task_id)

                    guardian = asyncio.create_task(_guard_inner())
                    self._tasks[chat_id] = guardian
                    execution.guardian = guardian
                    guardian.add_done_callback(self._forget(chat_id, guardian, task_id))
                    guardian_installed = True
            finally:
                if not guardian_installed:
                    if inner.done() and self._inner_tasks.get(chat_id) is inner:
                        self._inner_tasks.pop(chat_id, None)
                    heartbeat.cancel()
                    await _wait_task_bounded(heartbeat, 1.0)
                    delegate_store.unregister_delegate_execution(task_id)

    async def _admit(self, chat_id: str, task_id: str) -> bool:
        async with self._db.transaction() as session:
            current_forget = await self._db.lock_chat_forget(chat_id, session=session)
            row = await self._db.lock_row(task_id, session=session)
            if (
                row is None
                or row.get("owner_id") != self._instance_id
                or row.get("state") != "running"
            ):
                return False
            row_forget = row.get("forget_version")
            if row_forget is not None and row_forget != current_forget:
                await self._db.finish(
                    task_id,
                    state="cancelled",
                    result=None,
                    owner_id=self._instance_id,
                    chat_id=chat_id,
                    session=session,
                )
                return False
            if row.get("cancel_requested"):
                await self._db.finish(
                    task_id,
                    state="cancelled",
                    result=None,
                    owner_id=self._instance_id,
                    chat_id=chat_id,
                    session=session,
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
        cost_events: list[dict[str, Any]] | None = None,
        cost_incurred_at: datetime | None = None,
    ) -> None:
        finalizing.set()
        cancel_now = force_cancel
        forgotten = False
        ephemeral_cleaned = False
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
                    origin_round_id = (locked or {}).get("origin_round_id")
                    ephemeral_cleaned = bool(
                        origin_round_id
                        and await round_ephemeral_cleaned(session, str(origin_round_id))
                    )
                    forgotten = forgotten or ephemeral_cleaned
                    cancel_now = cancel_now or (
                        stop_decided is not None and stop_decided.is_set()
                    )
                    if forgotten:
                        await self._db.finish(
                            task_id,
                            state="cancelled",
                            result=None,
                            owner_id=self._instance_id,
                            chat_id=chat_id,
                            session=session,
                            cost_incurred_at=cost_incurred_at,
                            cost_events=cost_events,
                            **cost_fields,
                        )
                        if ephemeral_cleaned:
                            await self._db.scrub_content(task_id, session=session)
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
                            chat_id=chat_id,
                            require_lease=True,
                            require_no_cancel=True,
                            pending_state=state,
                            session=session,
                            cost_incurred_at=cost_incurred_at,
                            cost_events=cost_events,
                            **cost_fields,
                        )
                        if not changed:
                            await self._db.finish(
                                task_id,
                                state="cancelled",
                                result=None,
                                owner_id=self._instance_id,
                                chat_id=chat_id,
                                session=session,
                                cost_incurred_at=cost_incurred_at,
                                cost_events=cost_events,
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
                                chat_id=chat_id,
                                require_lease=True,
                                require_no_cancel=True,
                                session=session,
                                cost_incurred_at=cost_incurred_at,
                                cost_events=cost_events,
                                **cost_fields,
                            )
                        if changed:
                            await self._callbacks.add_capped(
                                chat_id,
                                content=content,
                                max_pending=self._callback_max_pending,
                                meta={"execution_generation": task_id},
                                origin_round_id=(locked or {}).get("origin_round_id"),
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
                                chat_id=chat_id,
                                session=session,
                                cost_incurred_at=cost_incurred_at,
                                cost_events=cost_events,
                                **cost_fields,
                            )
            except Exception:
                cancel_now = cancel_now or (
                    stop_decided is not None and stop_decided.is_set()
                )

                async def recover() -> None:
                    if self._audit is not None:
                        with suppress(Exception):
                            await self._audit.write(
                                "delegate_finalize_failed",
                                chat_id=chat_id,
                                task_id=task_id,
                            )
                    compensated = False
                    try:
                        if not cancel_now and not forgotten:
                            compensated = await self._db.finish(
                                task_id,
                                state="callback_pending",
                                result=content,
                                owner_id=self._instance_id,
                                chat_id=chat_id,
                                require_lease=True,
                                require_no_cancel=True,
                                pending_state=state,
                                cost_incurred_at=cost_incurred_at,
                                cost_events=cost_events,
                                **cost_fields,
                            )
                        if not compensated:
                            compensated = await self._db.finish(
                                task_id,
                                state="cancelled",
                                result=None,
                                owner_id=self._instance_id,
                                chat_id=chat_id,
                                cost_incurred_at=cost_incurred_at,
                                cost_events=cost_events,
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
                    if cost_pending and not compensated:
                        events = cost_events or [
                            {
                                "event_key": "base",
                                "tokens": cost_pending[0],
                                "cache_read": cost_pending[1],
                                "cache_creation": cost_pending[2],
                                "incurred_at": cost_incurred_at,
                            }
                        ]
                        persisted = await self._persist_pending_usage(
                            chat_id, task_id, events, cost_incurred_at
                        )
                        if persisted:
                            self._unpersisted_pending.pop(task_id, None)
                        else:
                            self._unpersisted_pending[task_id] = (
                                chat_id,
                                [dict(event) for event in events],
                                cost_incurred_at,
                                "base",
                            )
                            await self._emit_audit(
                                "delegate_cost_lost",
                                chat_id=chat_id,
                                task_id=task_id,
                                tokens=cost_pending[0],
                                cache_read=cost_pending[1],
                                cache_creation=cost_pending[2],
                            )

                recovery = asyncio.create_task(recover())
                await _wait_task_bounded(
                    recovery,
                    DELEGATE_PERSIST_BUDGET_SECONDS
                    + DELEGATE_FINISH_WAIT_SECONDS
                    + DELEGATE_COMPENSATION_WAIT_SECONDS,
                )
                if recovery.done() and not recovery.cancelled():
                    with suppress(BaseException):
                        recovery.exception()

    async def _emit_audit(self, kind: str, **fields: Any) -> bool:
        audit_fields = {
            name: fields[name]
            for name in (
                "chat_id",
                "task_id",
                "tokens",
                "cache_read",
                "cache_creation",
            )
            if name in fields
        }
        reason = fields.get("reason")
        if isinstance(reason, BaseException):
            audit_fields["error_type"] = type(reason).__name__
        elif isinstance(reason, str):
            candidate = reason.split(":", 1)[0].strip()
            builtin = getattr(builtins, candidate, None)
            if isinstance(builtin, type) and issubclass(builtin, BaseException):
                audit_fields["error_type"] = candidate
        if isinstance(fields.get("error"), BaseException):
            audit_fields["error_type"] = type(fields["error"]).__name__
        if self._audit is not None:
            try:
                await self._audit.write(kind, **audit_fields)
                return True
            except Exception as exc:
                # 只记录稳定身份/用量字段与异常类型，避免把底层异常参数
                # （可能含连接串或业务文本）写进日志。
                audit_fields["error_type"] = type(exc).__name__
                logger.warning(
                    "delegate audit write failed: %s %s",
                    kind,
                    audit_fields,
                    extra=audit_fields,
                )
                return False
        logger.warning(
            "delegate audit unavailable: %s %s",
            kind,
            audit_fields,
            extra=audit_fields,
        )
        return False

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
        await self._emit_audit(
            "delegate_cost_failed",
            chat_id=chat_id,
            task_id=task_id,
            tokens=tokens,
            cache_read=cache_read,
            cache_creation=cache_creation,
            reason=exc,
        )

    @staticmethod
    def _usage_values(source: Any) -> tuple[int, int, int]:
        tokens = int(getattr(source, "tokens", 0) or 0)
        cache_read = int(getattr(source, "cache_read", 0) or 0)
        cache_creation = int(getattr(source, "cache_creation", 0) or 0)
        return tokens, cache_read, cache_creation

    @staticmethod
    def _billing_events(
        source: Any,
        values: tuple[int, int, int],
        occurred_at: datetime | None,
    ) -> list[dict[str, Any]]:
        """把用量事实拆成逐事件账单；每条 usage 保留自己的发生时间。"""
        normalized = tuple(max(0, int(value or 0)) for value in values)
        raw = getattr(source, "occurrences", None)
        if not raw:
            usage = getattr(source, "usage", None)
            raw = getattr(usage, "occurrences", None)
        candidates: list[tuple[int, int, int, datetime | None]] = []
        for item in raw or ():
            tokens = max(0, int(getattr(item, "tokens", 0) or 0))
            cache_read = max(0, int(getattr(item, "cache_read", 0) or 0))
            cache_creation = max(0, int(getattr(item, "cache_creation", 0) or 0))
            if tokens or cache_read or cache_creation:
                candidates.append(
                    (
                        tokens,
                        cache_read,
                        cache_creation,
                        getattr(item, "occurred_at", None),
                    )
                )
        sums = (
            sum(item[0] for item in candidates),
            sum(item[1] for item in candidates),
            sum(item[2] for item in candidates),
        )
        if candidates and sums == normalized:
            selected = candidates
        elif any(normalized):
            selected = [(*normalized, occurred_at)]
        else:
            return []
        fallback = occurred_at or datetime.now(UTC)
        events: list[dict[str, Any]] = []
        for index, (tokens, cache_read, cache_creation, at) in enumerate(selected):
            events.append(
                {
                    "event_key": "base" if len(selected) == 1 else f"base:{index}",
                    "tokens": tokens,
                    "cache_read": cache_read,
                    "cache_creation": cache_creation,
                    "incurred_at": at or fallback,
                }
            )
        return events

    async def _persist_pending_usage(
        self,
        chat_id: str,
        task_id: str,
        events: list[dict[str, Any]],
        fallback_at: datetime | None = None,
        *,
        charge_key: str = "base",
        source_files: Mapping[Path, str] | None = None,
    ) -> bool:
        if not events:
            return False
        at = fallback_at or datetime.now(UTC)

        def event_key(event: dict[str, Any], index: int, total: int) -> str:
            raw = event.get("event_key")
            if raw:
                return str(raw)
            if charge_key == "base":
                return "base" if total == 1 else f"base:{index}"
            return usage_event_key(
                int(event.get("tokens") or 0),
                int(event.get("cache_read") or 0),
                int(event.get("cache_creation") or 0),
            )

        normalized: list[dict[str, Any]] = [
            {
                **event,
                "event_key": event_key(event, index, len(events)),
                "incurred_at": event.get("incurred_at") or at,
            }
            for index, event in enumerate(events)
        ]

        async def persist() -> bool:
            if len(normalized) == 1:
                event = normalized[0]
                return bool(
                    await self._db.add_pending_cost(
                        task_id,
                        tokens=int(event.get("tokens") or 0),
                        cache_read=int(event.get("cache_read") or 0),
                        cache_creation=int(event.get("cache_creation") or 0),
                        chat_id=chat_id,
                        cost_key=charge_key,
                        incurred_at=event.get("incurred_at") or at,
                        event_key=str(event["event_key"]),
                    )
                )
            add_many = getattr(self._db, "add_pending_events", None)
            if add_many is not None:
                return bool(
                    await add_many(
                        task_id, normalized, chat_id=chat_id, cost_key=charge_key
                    )
                )
            ok = True
            for event in normalized:
                result = await self._db.add_pending_cost(
                    task_id,
                    tokens=int(event.get("tokens") or 0),
                    cache_read=int(event.get("cache_read") or 0),
                    cache_creation=int(event.get("cache_creation") or 0),
                    chat_id=chat_id,
                    cost_key=charge_key,
                    incurred_at=event.get("incurred_at") or at,
                    event_key=str(event["event_key"]),
                )
                ok = ok and bool(result)
            return ok

        loop = asyncio.get_running_loop()
        deadline = loop.time() + DELEGATE_PERSIST_BUDGET_SECONDS
        persisted = False
        for attempt in range(3):
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            task = asyncio.create_task(persist())
            slice_seconds = remaining / (3 - attempt)
            if await _wait_task_bounded(task, slice_seconds):
                try:
                    if bool(task.result()):
                        persisted = True
                        break
                except BaseException:
                    pass
            if attempt < 2:
                await asyncio.sleep(0)
        if not persisted and isinstance(self._db, SqlDelegate):
            # 持久待账是取消/迟到用量的独立兜底；上层方法故障时直接落到
            # 基础仓储写入，避免进程重启后只剩内存集合而丢失已发生费用。
            async def fallback() -> bool:
                if await self._db.by_id(task_id) is None:
                    return False
                base_add = _BASE_ADD_PENDING_COST
                for event in normalized:
                    written = await base_add(
                        self._db,
                        task_id,
                        tokens=int(event.get("tokens") or 0),
                        cache_read=int(event.get("cache_read") or 0),
                        cache_creation=int(event.get("cache_creation") or 0),
                        chat_id=chat_id,
                        cost_key=charge_key,
                        incurred_at=event.get("incurred_at") or at,
                        event_key=str(event["event_key"]),
                    )
                    if not written:
                        return False
                return True

            remaining = deadline - loop.time()
            if remaining > 0:
                task = asyncio.create_task(fallback())
                if await _wait_task_bounded(task, remaining):
                    try:
                        persisted = bool(task.result())
                    except BaseException:
                        persisted = False
        if persisted:
            # 只清理本次实际消费的那几份内容；路径若被并发复用则保留。
            self._clear_outbox_paths(source_files or {})
            return True
        # 数据库整体不可写时，本地磁盘 outbox 是跨进程恢复的独立事实载体。
        self._write_outbox(chat_id, task_id, normalized, at, charge_key=charge_key)
        return False

    def _schedule_late_usage(
        self,
        chat_id: str,
        task_id: str,
        exc: BaseException,
        charged: tuple[int, int, int],
        *,
        occurred_at: datetime | None = None,
    ) -> None:
        if self._cost is None:
            return
        settled = getattr(exc, "usage_settled", None)
        if not isinstance(settled, asyncio.Future):
            return
        task = asyncio.create_task(
            self._charge_late_usage(
                chat_id,
                task_id,
                exc,
                settled,
                charged,
                occurred_at=occurred_at or datetime.now(UTC),
            )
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
        *,
        occurred_at: datetime | None = None,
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
        event_at = getattr(exc, "occurred_at", None) or occurred_at
        residual = (tokens, cache_read, cache_creation)
        selected: list[tuple[int, int, int, datetime | None]] = []
        raw = getattr(exc, "occurrences", None)
        if not raw:
            usage = getattr(exc, "usage", None)
            raw = getattr(usage, "occurrences", None)
        candidates: list[tuple[int, int, int, datetime | None]] = []
        for item in raw or ():
            occ_tokens = max(0, int(getattr(item, "tokens", 0) or 0))
            occ_read = max(0, int(getattr(item, "cache_read", 0) or 0))
            occ_creation = max(0, int(getattr(item, "cache_creation", 0) or 0))
            if occ_tokens or occ_read or occ_creation:
                candidates.append(
                    (
                        occ_tokens,
                        occ_read,
                        occ_creation,
                        getattr(item, "occurred_at", None),
                    )
                )
        final_values = (final_tokens, final_read, final_creation)
        candidate_sums = (
            sum(item[0] for item in candidates),
            sum(item[1] for item in candidates),
            sum(item[2] for item in candidates),
        )
        if candidates and candidate_sums == final_values:
            if charged == (0, 0, 0):
                selected = candidates
            else:
                running = [0, 0, 0]
                prefix: int | None = None
                for index, item in enumerate(candidates):
                    running[0] += item[0]
                    running[1] += item[1]
                    running[2] += item[2]
                    if tuple(running) == charged:
                        prefix = index + 1
                        break
                if prefix is not None:
                    selected = candidates[prefix:]
        selected_sums = (
            sum(item[0] for item in selected),
            sum(item[1] for item in selected),
            sum(item[2] for item in selected),
        )
        if selected_sums != residual:
            selected = [(*residual, event_at)]
        late_base = uuid.uuid4().hex
        events: list[dict[str, Any]] = [
            {
                "event_key": late_base
                if len(selected) == 1
                else f"{late_base}:{index}",
                "tokens": item[0],
                "cache_read": item[1],
                "cache_creation": item[2],
                "incurred_at": item[3] or event_at,
            }
            for index, item in enumerate(selected)
        ]
        try:
            for event in events:
                await self._cost.add(
                    "delegate",
                    amount=0.0,
                    tokens=int(event["tokens"]),
                    cache_read=int(event["cache_read"]),
                    cache_creation=int(event["cache_creation"]),
                    chat_id=chat_id,
                    task_id=task_id,
                    cost_key=ledger_cost_key("late", str(event["event_key"])),
                    occurred_at=event["incurred_at"],
                )
        except Exception as err:
            persisted = await self._persist_pending_usage(
                chat_id,
                task_id,
                events,
                event_at,
                charge_key="late",
            )
            key = self._pending_key(task_id, "late")
            if persisted:
                self._unpersisted_pending.pop(key, None)
            else:
                self._unpersisted_pending[key] = (
                    chat_id,
                    [dict(event) for event in events],
                    event_at,
                    "late",
                )
                await self._emit_audit(
                    "delegate_cost_pending_failed",
                    chat_id=chat_id,
                    task_id=task_id,
                    tokens=tokens,
                    cache_read=cache_read,
                    cache_creation=cache_creation,
                    reason=f"{type(err).__name__}: {err}"[:300],
                )
            await self._report_cost_failure(
                chat_id,
                task_id,
                tokens=tokens,
                cache_read=cache_read,
                cache_creation=cache_creation,
                exc=err,
            )
            if not persisted:
                await self._emit_audit(
                    "delegate_cost_lost",
                    chat_id=chat_id,
                    task_id=task_id,
                    tokens=tokens,
                    cache_read=cache_read,
                    cache_creation=cache_creation,
                )

    async def _charge_tokens(
        self,
        chat_id: str,
        task_id: str,
        source: Any,
        *,
        values: tuple[int, int, int] | None = None,
        occurred_at: datetime | None = None,
    ) -> bool:
        if self._cost is None:
            return True
        if values is None:
            tokens, cache_read, cache_creation = self._usage_values(source)
        else:
            tokens, cache_read, cache_creation = values
        if tokens <= 0 and cache_read <= 0 and cache_creation <= 0:
            return True
        events = self._billing_events(
            source, (tokens, cache_read, cache_creation), occurred_at
        )

        async def charge_all() -> None:
            if self._cost is None:
                return
            for event in events:
                await self._cost.add(
                    "delegate",
                    amount=0.0,
                    tokens=int(event["tokens"]),
                    cache_read=int(event["cache_read"]),
                    cache_creation=int(event["cache_creation"]),
                    chat_id=chat_id,
                    task_id=task_id,
                    cost_key=ledger_cost_key("base", str(event["event_key"])),
                    occurred_at=event["incurred_at"],
                )

        operation = asyncio.create_task(charge_all())
        try:
            await asyncio.shield(operation)
            return True
        except asyncio.CancelledError:
            # 取消到达时不等待可能长期阻塞的记账操作；用量由调用方写入
            # 待记账台账，后台操作失败只补一条诊断，不改变已形成的用量事实。
            def _finished(task: asyncio.Task[Any]) -> None:
                if task.cancelled():
                    return
                try:
                    error = task.exception()
                except BaseException:
                    return
                if error is not None and self._audit is not None:
                    report = asyncio.create_task(
                        self._report_cost_failure(
                            chat_id,
                            task_id,
                            tokens=tokens,
                            cache_read=cache_read,
                            cache_creation=cache_creation,
                            exc=error,
                        )
                    )
                    self._late_tasks.add(report)
                    report.add_done_callback(self._late_tasks.discard)

            operation.add_done_callback(_finished)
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
        # 用量事实和实际发生时间显式保存在局部状态里，不依赖取消异常携带
        # 的字段；跨过记账阶段或取消阶段时仍可用同一份事实落台账。
        usage: tuple[int, int, int] = (0, 0, 0)
        occurred_at: datetime | None = None
        usage_source: Any = None
        usage_events: list[dict[str, Any]] | None = None
        charge_attempted = False
        charged = False
        try:
            if not await self._admit(chat_id, task_id):
                return
            async with self._sem:
                if not await self._admit(chat_id, task_id):
                    return
                token = _current_generation.set(task_id)
                try:
                    try:
                        result = await self._run(prompt, chat_id)
                    finally:
                        _current_generation.reset(token)
                except Exception as exc:
                    occurred_at = getattr(exc, "occurred_at", None) or datetime.now(UTC)
                    usage = self._usage_values(exc)
                    usage_source = exc
                    usage_events = self._billing_events(exc, usage, occurred_at)
                    charge_attempted = True
                    with suppress(Exception):
                        charged = await self._charge_tokens(
                            chat_id,
                            task_id,
                            exc,
                            values=usage,
                            occurred_at=occurred_at,
                        )
                    cost_pending = usage if not charged and any(usage) else None
                    await self._finalize(
                        chat_id,
                        task_id,
                        state="failed",
                        result=None,
                        content=f"（深挖失败：{type(exc).__name__}）",
                        finalizing=finalizing,
                        force_cancel=stop_decided.is_set(),
                        stop_decided=stop_decided,
                        cost_pending=cost_pending,
                        cost_events=usage_events if cost_pending else None,
                        cost_incurred_at=occurred_at,
                    )
                    return
                occurred_at = getattr(result, "occurred_at", None) or datetime.now(UTC)
                usage = self._usage_values(result)
                usage_source = result
                usage_events = self._billing_events(result, usage, occurred_at)
                charge_attempted = True
                with suppress(Exception):
                    charged = await self._charge_tokens(
                        chat_id,
                        task_id,
                        result,
                        values=usage,
                        occurred_at=occurred_at,
                    )
                cost_pending = usage if not charged and any(usage) else None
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
                        cost_events=usage_events if cost_pending else None,
                        cost_incurred_at=occurred_at,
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
                    cost_events=usage_events if cost_pending else None,
                    cost_incurred_at=occurred_at,
                )
        except asyncio.CancelledError as exc:
            if not any(usage):
                usage = self._usage_values(exc)
                usage_source = exc
            at = occurred_at or getattr(exc, "occurred_at", None) or datetime.now(UTC)
            occurred_at = at
            source = usage_source if usage_source is not None else exc
            usage_events = self._billing_events(source, usage, at)
            # 取消用量先落入持久待账台账，使后续成本支付或终态事务失败
            # 时仍能在跨进程恢复中结算；同进程内存集合只作兜底。
            if usage_events and any(usage):
                await self._persist_pending_usage(chat_id, task_id, usage_events, at)
            if not charge_attempted:
                charge_attempted = True
                charge_task = asyncio.create_task(
                    self._charge_tokens(
                        chat_id,
                        task_id,
                        usage_source if usage_source is not None else exc,
                        values=usage,
                        occurred_at=at,
                    )
                )
                if await _wait_task_bounded(
                    charge_task, DELEGATE_PERSIST_BUDGET_SECONDS
                ):
                    try:
                        charged = bool(charge_task.result())
                    except asyncio.CancelledError:
                        charged = False
                    except BaseException:
                        charged = False
                else:
                    charged = False
            if charged:
                clear_task = asyncio.create_task(self._db.clear_pending_cost(task_id))
                await _wait_task_bounded(clear_task, DELEGATE_CLEANUP_WAIT_SECONDS)
            self._schedule_late_usage(chat_id, task_id, exc, usage, occurred_at=at)
            cost_pending = usage if not charged and any(usage) else None
            cost_events = usage_events if cost_pending else None
            finish_kwargs: dict[str, Any] = {
                "cost_incurred_at": at,
                **_cost_columns(cost_pending),
            }
            if cost_events:
                finish_kwargs["cost_events"] = cost_events
            finish_task = asyncio.create_task(
                self._db.finish(
                    task_id,
                    state="cancelled",
                    result=None,
                    owner_id=self._instance_id,
                    chat_id=chat_id,
                    **finish_kwargs,
                )
            )
            finish_ok = await _wait_task_bounded(
                finish_task, DELEGATE_FINISH_WAIT_SECONDS
            )
            changed = False
            error: BaseException | None = None
            if finish_ok and not finish_task.cancelled():
                try:
                    changed = bool(finish_task.result())
                except BaseException as result_error:
                    error = result_error
            elif finish_task.done() and not finish_task.cancelled():
                try:
                    error = finish_task.exception()
                except BaseException as inspect_error:
                    error = inspect_error
            if cost_pending and not changed:
                if error is not None:
                    reason = f"{type(error).__name__}: {error}"[:300]
                elif finish_ok:
                    reason = "FinishNotApplied"
                else:
                    reason = "FinishCancelled"

                async def compensate() -> None:
                    await self._emit_audit(
                        "delegate_finalize_failed",
                        chat_id=chat_id,
                        task_id=task_id,
                        reason=reason,
                    )
                    logger.warning(
                        "delegate terminal finish failed: task_id=%s error_type=%s",
                        task_id,
                        reason.split(":", 1)[0].strip(),
                    )
                    persisted = await self._persist_pending_usage(
                        chat_id, task_id, cost_events or [], at
                    )
                    if persisted:
                        self._unpersisted_pending.pop(task_id, None)
                    else:
                        self._unpersisted_pending[task_id] = (
                            chat_id,
                            [dict(event) for event in (cost_events or ())],
                            at,
                            "base",
                        )
                        await self._emit_audit(
                            "delegate_cost_lost",
                            chat_id=chat_id,
                            task_id=task_id,
                            tokens=usage[0],
                            cache_read=usage[1],
                            cache_creation=usage[2],
                        )

                compensation = asyncio.create_task(compensate())
                await _wait_task_bounded(
                    compensation, DELEGATE_COMPENSATION_WAIT_SECONDS
                )
                if compensation.done() and not compensation.cancelled():
                    with suppress(BaseException):
                        compensation.exception()
            raise
