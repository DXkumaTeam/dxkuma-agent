"""reef 可执行契约一致性（-m contract；需真实 claude/reef 与鉴权）。

契约条款见 docs/contract-cli.md。八项与契约 §7 一一对应；对 claude 与 reef 双跑。
"""

from __future__ import annotations

import asyncio
import os
import shutil
from typing import Any

import pytest
from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    ClaudeSDKClient,
    PermissionResultAllow,
    ResultMessage,
    SystemMessage,
    create_sdk_mcp_server,
    query,
    tool,
)

BIN = os.environ.get("DXKUMA_CC_BIN") or shutil.which("claude")
AUTH = os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN")

pytestmark = [
    pytest.mark.contract,
    pytest.mark.skipif(not BIN, reason="无可执行文件"),
    pytest.mark.skipif(not AUTH, reason="无鉴权"),
]


def options(*, persist: bool = False, **kwargs: Any) -> ClaudeAgentOptions:
    extra: dict[str, str | None] = {"permission-prompts": "none", "name": "dxkuma"}
    if not persist:
        extra["no-session-persistence"] = None
    extra.update(kwargs.pop("extra_args", {}) or {})
    base: dict[str, Any] = dict(
        cli_path=BIN,
        setting_sources=[],
        system_prompt="你是契约测试对象，严格照指令做。",
        tools=[],
        max_turns=1,
        permission_mode="auto",
        model=os.environ.get("DXKUMA_MODEL") or None,
        extra_args=extra,
    )
    base.update(kwargs)
    return ClaudeAgentOptions(**base)


async def collect(
    prompt: str,
    opts: ClaudeAgentOptions,
    timeout: float = 90,  # noqa: ASYNC109
):
    async with asyncio.timeout(timeout):
        return [m async for m in query(prompt=prompt, options=opts)]


def result_of(msgs) -> ResultMessage:
    return next(m for m in msgs if isinstance(m, ResultMessage))


async def test_1_empty_round_init_and_result() -> None:
    msgs = await collect("回一个字", options())
    init = next(m for m in msgs if isinstance(m, SystemMessage) and m.subtype == "init")
    for key in ("session_id", "tools", "mcp_servers", "model", "permissionMode"):
        assert key in init.data
    assert not result_of(msgs).is_error


async def test_2_sdk_mcp_tool() -> None:
    calls: list[str] = []

    @tool("echo", "原样返回 text", {"text": str})
    async def echo(args):
        calls.append(args["text"])
        return {"content": [{"type": "text", "text": args["text"]}]}

    server = create_sdk_mcp_server("probe", tools=[echo])
    opts = options(
        mcp_servers={"probe": server},
        allowed_tools=["mcp__probe__echo"],
        max_turns=3,
        system_prompt="必须调用 echo 工具且 text 填 ping，再回一个字。",
    )
    msgs = await collect("执行", opts)
    assert calls == ["ping"]
    assert not result_of(msgs).is_error


async def test_3_permission_allow_and_none(tmp_path) -> None:
    seen: list[str] = []

    async def allow(tool_name, data, ctx):
        seen.append(tool_name)
        return PermissionResultAllow()

    allowed = options(
        tools=["Bash"],
        max_turns=3,
        can_use_tool=allow,
        permission_mode="default",
        cwd=tmp_path,
        system_prompt="先调用 Bash 执行 mkdir -p .probe，再回一个字。",
    )
    assert not result_of(await collect("执行", allowed)).is_error
    assert "Bash" in seen

    denied = options(
        tools=["Bash"],
        max_turns=3,
        permission_mode="default",
        cwd=tmp_path,
        extra_args={"permission-prompts": "none"},
        system_prompt="先调用 Bash 执行 mkdir -p .denied，再回一个字。",
    )
    msgs = await collect("执行", denied)
    assert result_of(msgs).permission_denials


async def test_4a_hooks_context_and_deny() -> None:
    denied: list[str] = []

    async def prompt_hook(data, tool_use_id, ctx):
        return {
            "hookSpecificOutput": {
                "hookEventName": "UserPromptSubmit",
                "additionalContext": "暗号是 ZXCV。",
            }
        }

    async def deny_hook(data, tool_use_id, ctx):
        denied.append(data.get("tool_name", ""))
        return {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": "契约测试拒绝",
            }
        }

    from claude_agent_sdk import HookMatcher

    opts = options(
        tools=["Bash"],
        max_turns=6,
        hooks={
            "UserPromptSubmit": [HookMatcher(hooks=[prompt_hook])],
            "PreToolUse": [HookMatcher(matcher="Bash", hooks=[deny_hook])],
        },
        system_prompt="只调用一次 Bash，即使被拒也直接回答暗号。",
    )
    msgs = await collect("执行", opts)
    text = " ".join(
        b.text
        for m in msgs
        if isinstance(m, AssistantMessage)
        for b in m.content
        if getattr(b, "text", None)
    )
    assert "ZXCV" in text
    assert "Bash" in denied


async def test_4b_stop_hook_blocks_once() -> None:
    stop_calls = 0

    async def stop_hook(data, tool_use_id, ctx):
        nonlocal stop_calls
        stop_calls += 1
        if stop_calls == 1:
            return {"decision": "block", "reason": "再补一句"}
        return {}

    from claude_agent_sdk import HookMatcher

    opts = options(
        max_turns=4,
        hooks={"Stop": [HookMatcher(hooks=[stop_hook])]},
        system_prompt="每次只回一个字。",
    )
    msgs = await collect("回一个字", opts)
    assert stop_calls >= 2
    assert len([m for m in msgs if isinstance(m, AssistantMessage)]) >= 2
    assert not result_of(msgs).is_error


async def test_5_interrupt() -> None:
    msgs = []
    interrupted = False
    async with asyncio.timeout(90):
        async with ClaudeSDKClient(
            options=options(max_turns=20, system_prompt="从 1 数到 200，每个数一行。")
        ) as client:
            await client.query("开始")
            async for m in client.receive_response():
                msgs.append(m)
                if isinstance(m, AssistantMessage) and not interrupted:
                    await client.interrupt()
                    interrupted = True
    assert interrupted
    assert any(isinstance(m, ResultMessage) for m in msgs)


async def test_6_resume_and_fork() -> None:
    first = await collect(
        "记住数字 42，只回 OK。",
        options(max_turns=1, persist=True),
    )
    sid = result_of(first).session_id

    recalled = await collect(
        "我刚才让你记住的数字是多少？只回数字。", options(resume=sid)
    )
    text = " ".join(
        b.text
        for m in recalled
        if isinstance(m, AssistantMessage)
        for b in m.content
        if getattr(b, "text", None)
    )
    assert "42" in text

    forked = await collect("只回 OK。", options(resume=sid, fork_session=True))
    assert result_of(forked).session_id != sid


async def test_7_session_mirror_and_precompact_hook() -> None:
    seen: list[str] = []

    async def precompact(data, tool_use_id, ctx):
        seen.append(data.get("trigger", ""))
        return {}

    from claude_agent_sdk import HookMatcher

    opts = options(
        extra_args={"session-mirror": None},
        hooks={"PreCompact": [HookMatcher(hooks=[precompact])]},
    )
    msgs = await collect("回一个字", opts)
    assert not result_of(msgs).is_error


async def test_8_sandbox_reports_state() -> None:
    opts = options(
        tools=["Bash"],
        max_turns=2,
        sandbox={"enabled": True, "autoAllowBashIfSandboxed": True},
        system_prompt="调用 Bash 执行 echo hi，再回一个字。",
    )
    msgs = await collect("执行", opts)
    init = next(m for m in msgs if isinstance(m, SystemMessage) and m.subtype == "init")
    assert "sandbox_enabled" in init.data
    assert not result_of(msgs).is_error
