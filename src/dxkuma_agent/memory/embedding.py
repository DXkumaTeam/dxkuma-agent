"""embedding 端口（实现见 runner/side_llm.AnyLlmEmbedder）。"""

from __future__ import annotations

import asyncio
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Protocol

METER: ContextVar[list[int] | None] = ContextVar("embed_tokens", default=None)
EMBEDDING_CHARGE_WAIT_SECONDS = 2.0


class Embedder(Protocol):
    async def embed(self, texts: list[str]) -> list[list[float]]: ...


@contextmanager
def embed_meter() -> Generator[list[int]]:
    """收集当前任务内 embedding 的 token 用量，供调用方记账。"""
    sink: list[int] = [0]
    token = METER.set(sink)
    try:
        yield sink
    finally:
        METER.reset(token)


def report_tokens(tokens: int) -> None:
    sink = METER.get()
    if sink is not None and tokens > 0:
        sink[0] += tokens


async def admit_embedding(
    cost,
    *,
    cap: int,
    chat_id: str,
    path: str = "",
    audit=None,
) -> bool:
    """embedding 池统一准入：超预算写审计并拒绝，不改变原有预算语义。"""
    if cost is None:
        return True
    if await cost.over("embedding", cap):
        if audit is not None:
            await audit.write(
                "cost_rejected",
                chat_id=chat_id,
                pool="embedding",
                path=path,
            )
        return False
    return True


async def charge_embedding(
    cost,
    *,
    chat_id: str,
    tokens: int = 0,
    calls: int = 1,
) -> None:
    """每次实际 embedding 调用按会话归属同时记次数与 tokens。"""
    if cost is None:
        return
    token_count = max(0, int(tokens))
    call_count = max(0, int(calls))
    if token_count <= 0 and call_count <= 0:
        return

    async def persist() -> None:
        await cost.add(
            "embedding",
            amount=float(call_count),
            tokens=token_count,
            chat_id=chat_id,
        )

    # 供应商调用已经发生；计费写入等待期间取消调用不能把成本行一起取消，
    # 要先让计费落库再继续传播取消。
    task = asyncio.create_task(persist())
    cancelled: asyncio.CancelledError | None = None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + EMBEDDING_CHARGE_WAIT_SECONDS
    while not task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        except asyncio.CancelledError as exc:
            cancelled = exc
        except TimeoutError:
            break
    if not task.done():
        # 计费任务已进入后台：数据库长期阻塞不能把业务等待变成无期限。
        def _consume(done: asyncio.Task[None]) -> None:
            if done.cancelled():
                return
            try:
                done.exception()
            except BaseException:
                pass

        task.add_done_callback(_consume)
        if cancelled is not None:
            raise cancelled
        return
    if task.cancelled():
        if cancelled is not None:
            raise cancelled
        return
    error = task.exception()
    if error is not None:
        raise error
    if cancelled is not None:
        raise cancelled


async def embed_metered(
    embedder: Embedder,
    texts: list[str],
    *,
    cost=None,
    chat_id: str,
    calls: int = 1,
) -> list[list[float]]:
    """调用供应商后立即记账：后续遗忘裁决或向量写入失败不改写已发生用量。"""
    with embed_meter() as meter:
        vectors = await embedder.embed(texts)
    await charge_embedding(
        cost,
        chat_id=chat_id,
        tokens=meter[0],
        calls=calls,
    )
    return vectors
