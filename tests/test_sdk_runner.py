import asyncio

import pytest

from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.workspace import path_for


async def test_sdk_runner_interrupts_inflight_call_on_cancel(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.options = options
            self.started = asyncio.Event()
            self.interrupted = False
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            self.prompt = prompt

        async def interrupt(self) -> None:
            self.interrupted = True
            await asyncio.sleep(0)

        def receive_response(self):
            async def stream():
                self.started.set()
                await asyncio.Event().wait()
                if False:
                    yield None

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    workspace = tmp_path / "workspace"
    runner = delegator_mod.sdk_runner(
        cc_bin="claude",
        model=None,
        sandbox=None,
        workspace_root=str(workspace),
    )
    chat = ChatKey("onebot12", Scope.GROUP, "g1")
    token = delegator_mod._current_generation.set("generation-one")
    try:
        task = asyncio.ensure_future(runner("任务", str(chat)))
        await asyncio.wait_for(created.wait(), timeout=5)
        client = clients[0]
        await asyncio.wait_for(client.started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        delegator_mod._current_generation.reset(token)
    assert client.interrupted is True
    assert client.closed is True
    assert (
        client.options.cwd == path_for(workspace, chat) / "delegates" / "generation-one"
    )


async def test_sdk_runner_attaches_received_usage_to_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {
                "input_tokens": 3,
                "output_tokens": 4,
                "cache_read_input_tokens": 1,
            }
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.after_message = asyncio.Event()
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                self.started.set()
                yield FakeMessage()
                self.after_message.set()
                await asyncio.Event().wait()
                if False:
                    yield None

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    await asyncio.wait_for(client.after_message.wait(), timeout=5)
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    assert getattr(caught.value, "tokens", 0) == 8
    assert getattr(caught.value, "cache_read", 0) == 1
    assert getattr(caught.value, "cache_creation", 0) == 0


async def test_sdk_runner_cancel_drains_result_usage_after_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self, usage: dict[str, int]) -> None:
            self.usage = usage
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.after_message = asyncio.Event()
            self.interrupted = asyncio.Event()
            self.interrupt_called = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            self.interrupt_called = True
            self.interrupted.set()

        def receive_response(self):
            async def stream():
                self.started.set()
                yield FakeMessage({})
                self.after_message.set()
                await self.interrupted.wait()
                yield FakeMessage(
                    {
                        "input_tokens": 5,
                        "output_tokens": 7,
                        "cache_read_input_tokens": 2,
                        "cache_creation_input_tokens": 1,
                    }
                )

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.after_message.wait(), timeout=5)
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    exc = caught.value
    assert client.interrupt_called is True
    assert getattr(exc, "tokens", 0) == 15
    assert getattr(exc, "cache_read", 0) == 2
    assert getattr(exc, "cache_creation", 0) == 1
    assert getattr(exc, "interrupt_ok", None) is True
    assert getattr(exc, "interrupt_error", None) is None
    assert getattr(exc, "result_drained", None) is True
    assert getattr(exc, "result_error", None) is None


@pytest.mark.parametrize("mode", ["error", "timeout"])
async def test_sdk_runner_cancel_reports_interrupt_failure(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self, tokens: int) -> None:
            self.usage = {"input_tokens": tokens}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.after_message = asyncio.Event()
            self.interrupted = asyncio.Event()
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            self.interrupted.set()
            if mode == "error":
                raise RuntimeError("interrupt down")
            await asyncio.Event().wait()

        def receive_response(self):
            async def stream():
                yield FakeMessage(6)
                self.after_message.set()
                await self.interrupted.wait()
                yield FakeMessage(9)

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.after_message.wait(), timeout=5)
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    exc = caught.value
    assert getattr(exc, "tokens", 0) == 15
    assert getattr(exc, "interrupt_ok", None) is False
    assert getattr(exc, "interrupt_error", None) is not None
    assert getattr(exc, "result_drained", None) is True
    assert getattr(exc, "result_error", None) is None
    interrupt_error = getattr(exc, "interrupt_error", "")
    if mode == "error":
        assert "RuntimeError: interrupt down" in interrupt_error
    else:
        assert "Timeout" in interrupt_error


async def test_sdk_runner_interrupts_even_if_client_swallows_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 4, "output_tokens": 5}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.interrupted = asyncio.Event()
            self.swallowed = asyncio.Event()
            self.interrupt_called = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            self.interrupt_called = True
            self.interrupted.set()

        def receive_response(self):
            async def stream():
                self.started.set()
                try:
                    await self.interrupted.wait()
                except asyncio.CancelledError:
                    self.swallowed.set()
                    return
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=5)
    assert client.interrupt_called is True
    assert not client.swallowed.is_set()
    exc = caught.value
    assert getattr(exc, "tokens", 0) == 9
    assert getattr(exc, "interrupt_ok", None) is True
    assert getattr(exc, "result_drained", None) is True


async def test_sdk_runner_cancel_finalization_bounded_when_reader_swallows_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()
    release = asyncio.Event()

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.swallowed = asyncio.Event()
            self.interrupt_called = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            self.interrupt_called = True

        def receive_response(self):
            async def stream():
                self.started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    self.swallowed.set()
                    await release.wait()
                if False:
                    yield None

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_READER_CANCEL_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 0.05, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    task.cancel()
    try:
        with pytest.raises(asyncio.CancelledError) as caught:
            await asyncio.wait_for(task, timeout=1.0)
    finally:
        release.set()
        if not task.done():
            try:
                await task
            except BaseException:
                pass
    await asyncio.wait_for(client.swallowed.wait(), timeout=0.5)
    assert client.interrupt_called is True
    assert client.swallowed.is_set()
    exc = caught.value
    assert getattr(exc, "interrupt_ok", None) is True
    assert getattr(exc, "result_drained", None) is False
    assert getattr(exc, "result_error", None) is not None


async def test_sdk_runner_late_result_after_drain_updates_usage_and_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()
    release = asyncio.Event()

    class FakeMessage:
        def __init__(self, usage: dict[str, int]) -> None:
            self.usage = usage
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.after_message = asyncio.Event()
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage({"input_tokens": 6})
                self.after_message.set()
                await release.wait()
                yield FakeMessage(
                    {
                        "input_tokens": 5,
                        "output_tokens": 2,
                        "cache_read_input_tokens": 1,
                        "cache_creation_input_tokens": 1,
                    }
                )

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_READER_CANCEL_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 1.0, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.after_message.wait(), timeout=5)
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()
    try:
        with pytest.raises(asyncio.CancelledError) as caught:
            await asyncio.wait_for(task, timeout=1.0)
        exc = caught.value
        assert getattr(exc, "tokens", 0) == 6
        release.set()
        for _ in range(100):
            if getattr(exc, "result_drained", False) is True:
                break
            await asyncio.sleep(0.01)
    finally:
        release.set()
    assert getattr(exc, "tokens", 0) == 15
    assert getattr(exc, "cache_read", 0) == 1
    assert getattr(exc, "cache_creation", 0) == 1
    assert getattr(exc, "result_drained", False) is True
    assert getattr(exc, "result_error", "missing") is None


async def test_sdk_runner_cancelled_reader_keeps_diagnostics_and_usage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 4}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            await asyncio.sleep(0)

        def receive_response(self):
            async def stream():
                yield FakeMessage()
                raise asyncio.CancelledError

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    monkeypatch.setattr(delegator_mod, "SDK_INTERRUPT_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_RESULT_DRAIN_TIMEOUT", 0.05, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=5)
    exc = caught.value
    assert getattr(exc, "tokens", 0) == 4
    assert getattr(exc, "interrupt_ok", None) is True
    assert getattr(exc, "interrupt_error", "missing") is None
    assert getattr(exc, "result_drained", None) is False
    assert getattr(exc, "result_error", None) is not None
