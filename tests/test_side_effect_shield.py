"""副作用工具在 cancel 时仍完成（ADR-0019 #189）。"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from dxkuma_agent.domain import MediaRef
from dxkuma_agent.runner import executor_sdk
from dxkuma_agent.runner.executor_sdk import (
    SIDE_EFFECT_TOOLS,
    media_placeholder,
    protected,
    shielded,
)


async def test_shielded_handler_finishes_after_cancel() -> None:
    started = asyncio.Event()
    finish = asyncio.Event()
    done: list[object] = []

    async def handler(args: object) -> dict[str, object]:
        started.set()
        await finish.wait()
        done.append(args)
        return {"ok": True}

    task = asyncio.create_task(shielded(handler)("x"))
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert done == ["x"]


async def test_shielded_handler_normal_return() -> None:
    async def handler(args: object) -> dict[str, object]:
        return {"got": args}

    assert await shielded(handler)(1) == {"got": 1}


async def test_shielded_handler_failure_still_cancels() -> None:
    started = asyncio.Event()
    finish = asyncio.Event()

    async def handler(args: object) -> dict[str, object]:
        started.set()
        await finish.wait()
        raise RuntimeError("boom")

    task = asyncio.create_task(shielded(handler)(None))
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_side_effect_set_covers_critical_tools() -> None:
    assert {"reply", "commit_memory", "self_recall", "edit"} <= SIDE_EFFECT_TOOLS


async def test_protected_wraps_only_listed_tools(caplog, monkeypatch) -> None:
    monkeypatch.setattr(executor_sdk, "_warned_missing_side_effects", False)
    calls: list[object] = []

    async def handler(args: object) -> dict[str, object]:
        calls.append(args)
        return {}

    reply = SimpleNamespace(name="reply", handler=handler)
    other = SimpleNamespace(name="other", handler=handler)
    protected([reply, other])
    assert reply.handler is not handler
    assert other.handler is handler
    assert "无对应工具" in caplog.text
    assert await reply.handler("x") == {}
    assert calls == ["x"]


def test_file_placeholder_with_and_without_name() -> None:
    named = MediaRef("file", "application/pdf", url="http://d", name="a.pdf")
    unnamed = MediaRef("file", "application/pdf", url="http://d")
    assert media_placeholder(named) == "[文件 a.pdf] http://d"
    assert media_placeholder(unnamed) == "[文件] http://d"
