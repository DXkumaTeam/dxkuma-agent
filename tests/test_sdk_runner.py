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
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        usage_task = getattr(caught.value, "usage_task", None)
        if usage_task is not None:
            await usage_task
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


async def test_two_processes_sdk_runner_generation_dirs_and_shared_target(
    tmp_path,
) -> None:
    import sys

    script = tmp_path / "generation_runner.py"
    script.write_text(
        """
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

from dxkuma_agent.runner import delegator as delegator_mod

workspace, gen, shared, gate, marks = sys.argv[1:6]


class FakeMessage:
    def __init__(self, text: str) -> None:
        self.usage = {"input_tokens": 1}
        self.content = [SimpleNamespace(text=text)]


class FakeClient:
    def __init__(self, *, options) -> None:
        self.options = options

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False

    async def query(self, prompt: str) -> None:
        cwd = Path(self.options.cwd)
        cwd.mkdir(parents=True, exist_ok=True)
        (cwd / "relative.txt").write_text(gen, encoding="utf-8")
        (Path(marks) / f"{gen}_entered").write_text("1", encoding="utf-8")
        if gen == "old":
            while not Path(gate).exists():
                await asyncio.sleep(0.01)
            with open(shared, "a", encoding="utf-8") as f:
                f.write("old\\n")
        else:
            with open(shared, "a", encoding="utf-8") as f:
                f.write("new\\n")
            Path(gate).write_text("1", encoding="utf-8")

    async def interrupt(self) -> None:
        pass

    def receive_response(self):
        async def stream():
            if False:
                yield None
            yield FakeMessage(f"done-{gen}")

        return stream()


delegator_mod.ClaudeSDKClient = FakeClient


async def main() -> None:
    runner = delegator_mod.sdk_runner(
        cc_bin="claude", model=None, sandbox=None, workspace_root=workspace
    )
    print(await runner("任务", "onebot12:group:g1"))


token = delegator_mod._current_generation.set(gen)
try:
    asyncio.run(main())
finally:
    delegator_mod._current_generation.reset(token)
""".lstrip(),
        encoding="utf-8",
    )
    workspace = tmp_path / "ws"
    shared = tmp_path / "shared.txt"
    gate = tmp_path / "gate"
    marks = tmp_path / "marks"
    marks.mkdir()

    async def spawn(gen: str):
        return await asyncio.create_subprocess_exec(
            sys.executable,
            str(script),
            str(workspace),
            gen,
            str(shared),
            str(gate),
            str(marks),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    old_proc = await spawn("old")
    new_proc = None
    try:
        for _ in range(600):
            if (marks / "old_entered").exists():
                break
            await asyncio.sleep(0.02)
        else:
            if old_proc.returncode is not None:
                _out, err = await old_proc.communicate()
                raise AssertionError(err.decode(errors="replace"))
            raise AssertionError("old generation did not start")
        new_proc = await spawn("new")
        old_out, old_err = await asyncio.wait_for(old_proc.communicate(), timeout=20)
        new_out, new_err = await asyncio.wait_for(new_proc.communicate(), timeout=20)
        assert old_proc.returncode == 0, old_err.decode(errors="replace")
        assert new_proc.returncode == 0, new_err.decode(errors="replace")
    finally:
        for proc in (old_proc, new_proc):
            if proc is not None and proc.returncode is None:
                proc.kill()
                await proc.communicate()
    chat = ChatKey("onebot12", Scope.GROUP, "g1")
    base = path_for(workspace, chat) / "delegates"
    assert (base / "old" / "relative.txt").read_text(encoding="utf-8") == "old"
    assert (base / "new" / "relative.txt").read_text(encoding="utf-8") == "new"
    assert shared.read_text(encoding="utf-8") == "new\nold\n"
    assert old_out.decode().strip() == "done-old"
    assert new_out.decode().strip() == "done-new"


async def test_sdk_runner_cancel_bounded_when_interrupt_and_exit_swallow_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 3}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.exiting = asyncio.Event()
            self.interrupted = asyncio.Event()
            self.exit_calls = 0
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.exit_calls += 1
            self.exiting.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.Event().wait()
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            self.interrupted.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.Event().wait()

        def receive_response(self):
            async def stream():
                await self.interrupted.wait()
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
        "SDK_LATE_RESULT_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.03, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    for _ in range(10):
        await asyncio.sleep(0)
    started = time.monotonic()
    task.cancel()
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    elapsed = time.monotonic() - started
    assert elapsed < 0.5
    assert client.exit_calls == 1
    assert client.exiting.is_set()
    assert getattr(caught.value, "tokens", 0) == 3
    assert getattr(caught.value, "interrupt_ok", None) is False
    await asyncio.sleep(0.01)


async def test_sdk_runner_late_settlement_bounds_reader_and_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    clients: list[FakeClient] = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 5, "output_tokens": 4}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage()
                self.started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    await asyncio.Event().wait()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.03, raising=False)
    monkeypatch.setattr(delegator_mod, "SDK_LATE_RESULT_TIMEOUT", 0.2, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    assert time.monotonic() - started < 0.5
    assert client.closed is False
    exc = caught.value
    assert getattr(exc, "tokens", 0) == 9
    usage_task = getattr(exc, "usage_task", None)
    assert isinstance(usage_task, asyncio.Task)
    await asyncio.wait_for(usage_task, timeout=1.0)
    late = getattr(exc, "late_reader_task", None)
    assert isinstance(late, asyncio.Task)
    await asyncio.wait_for(late, timeout=1.0)
    assert client.closed is True
    assert getattr(exc, "result_drained", None) is False
    assert getattr(exc, "result_error", None) is not None


@pytest.mark.parametrize("phase", ["enter", "query"])
async def test_sdk_runner_cancel_bounded_when_enter_or_query_swallows_cancel(
    monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    import time

    clients: list = []
    created = asyncio.Event()

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.block = asyncio.Event()
            self.finished = False
            self.finished_before_close = False
            self.interrupt_calls = 0
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            if phase == "enter":
                self.started.set()
                try:
                    await self.block.wait()
                except asyncio.CancelledError:
                    await self.block.wait()
                self.finished = True
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.finished_before_close = self.finished
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            if phase == "query":
                self.started.set()
                try:
                    await self.block.wait()
                except asyncio.CancelledError:
                    await self.block.wait()
                self.finished = True

        async def interrupt(self) -> None:
            self.interrupt_calls += 1

        def receive_response(self):
            async def stream():
                if False:
                    yield None

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
        "SDK_LATE_RESULT_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.04, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    elapsed = time.monotonic() - started
    try:
        assert elapsed < 0.35
        assert client.interrupt_calls == 1
        # 外层仍有界返回；真正的退出交给后台等待被放弃任务结束。
        assert client.closed is False
        assert client.finished is False
        cleanup = getattr(caught.value, "exit_cleanup", None)
        assert isinstance(cleanup, asyncio.Task)
        assert getattr(caught.value, "client_exited", None) is False
        client.block.set()
        await asyncio.wait_for(cleanup, timeout=1.0)
        assert client.finished is True
        assert client.finished_before_close is True
        assert client.closed is True
        assert getattr(caught.value, "client_exited", None) is True
    finally:
        client.block.set()


async def test_sdk_runner_client_exited_false_when_exit_swallows_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    clients: list = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 2}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.exiting = asyncio.Event()
            clients.append(self)
            created.set()

        async def __aenter__(self) -> FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.exiting.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.Event().wait()
            return False

        async def query(self, prompt: str) -> None:
            pass

        async def interrupt(self) -> None:
            pass

        def receive_response(self):
            async def stream():
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
        "SDK_LATE_RESULT_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.04, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.sleep(0)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    elapsed = time.monotonic() - started
    exc = caught.value
    usage_task = getattr(exc, "usage_task", None)
    if isinstance(usage_task, asyncio.Task):
        await asyncio.wait_for(usage_task, timeout=1.0)
    assert elapsed < 0.35
    assert client.exiting.is_set()
    assert getattr(exc, "client_exited", None) is False


async def test_sdk_runner_cancel_after_query_done_drains_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dxkuma_agent.runner import delegator as delegator_mod

    task_holder: dict[str, asyncio.Task[object]] = {}
    readers = [0]

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def query(self, prompt: str) -> None:
            task_holder["task"].cancel()

        async def interrupt(self) -> None:
            return None

        def receive_response(self):
            readers[0] += 1

            async def stream():
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    task_holder["task"] = task
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    assert readers[0] == 1
    assert getattr(caught.value, "tokens", 0) == 42


async def test_sdk_runner_abandoned_query_consumes_late_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    clients: list = []
    created = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.block = asyncio.Event()
            self.finished = False
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            self.started.set()
            try:
                await self.block.wait()
            except asyncio.CancelledError:
                await self.block.wait()
            self.finished = True

        async def interrupt(self) -> None:
            return None

        def receive_response(self):
            async def stream():
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
        "SDK_LATE_RESULT_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.04, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    assert time.monotonic() - started < 0.5
    exc = caught.value
    assert client.closed is False
    cleanup = getattr(exc, "exit_cleanup", None)
    assert isinstance(cleanup, asyncio.Task)
    client.block.set()
    await asyncio.wait_for(cleanup, timeout=1.0)
    assert client.finished is True
    assert client.closed is True
    assert getattr(exc, "tokens", 0) == 42
    assert getattr(exc, "result_drained", None) is True
    assert getattr(exc, "result_error", "missing") is None
    assert getattr(exc, "client_exited", None) is True


async def test_sdk_runner_cancelled_query_still_drains_queued_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list = []
    accepted = asyncio.Event()
    readers = [0]

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.closed = False
            clients.append(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            accepted.set()
            await asyncio.Event().wait()

        async def interrupt(self) -> None:
            return None

        def receive_response(self):
            readers[0] += 1

            async def stream():
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(accepted.wait(), timeout=5)
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    exc = caught.value
    assert readers[0] == 1
    assert getattr(exc, "tokens", 0) == 42
    assert getattr(exc, "result_drained", None) is True
    assert getattr(exc, "result_error", "missing") is None
    assert clients[0].closed is True


async def test_sdk_runner_late_abandoned_reader_swallowing_cancel_settles_usage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list = []
    created = asyncio.Event()
    reader_cancelled = asyncio.Event()
    release_reader = asyncio.Event()

    class FakeMessage:
        def __init__(self) -> None:
            self.usage = {"input_tokens": 42}
            self.content: list[object] = []

    class FakeClient:
        def __init__(self, *, options) -> None:
            self.started = asyncio.Event()
            self.block = asyncio.Event()
            self.closed = False
            clients.append(self)
            created.set()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc: object) -> bool:
            self.closed = True
            return False

        async def query(self, prompt: str) -> None:
            self.started.set()
            try:
                await self.block.wait()
            except asyncio.CancelledError:
                await self.block.wait()

        async def interrupt(self) -> None:
            return None

        def receive_response(self):
            async def stream():
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    reader_cancelled.set()
                    await release_reader.wait()
                if self.closed:
                    raise ConnectionError("closed by client exit")
                yield FakeMessage()

            return stream()

    monkeypatch.setattr(delegator_mod, "ClaudeSDKClient", FakeClient)
    for name in (
        "SDK_INTERRUPT_TIMEOUT",
        "SDK_RESULT_DRAIN_TIMEOUT",
        "SDK_READER_CANCEL_TIMEOUT",
        "SDK_LATE_RESULT_TIMEOUT",
    ):
        monkeypatch.setattr(delegator_mod, name, 0.04, raising=False)
    runner = delegator_mod.sdk_runner(cc_bin="claude", model=None, sandbox=None)
    task = asyncio.ensure_future(runner("任务", "onebot12:group:g1"))
    await asyncio.wait_for(created.wait(), timeout=5)
    client = clients[0]
    await asyncio.wait_for(client.started.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError) as caught:
        await asyncio.wait_for(task, timeout=1.0)
    exc = caught.value
    cleanup = getattr(exc, "exit_cleanup", None)
    assert isinstance(cleanup, asyncio.Task)
    client.block.set()
    await asyncio.wait_for(cleanup, timeout=1.0)
    assert client.closed is False
    assert getattr(exc, "client_exited", None) is False
    assert getattr(exc, "tokens", 0) == 0
    assert getattr(exc, "result_drained", None) is False
    settled = getattr(exc, "usage_settled", None)
    assert isinstance(settled, asyncio.Future)
    assert not settled.done()
    await asyncio.wait_for(reader_cancelled.wait(), timeout=1.0)
    release_reader.set()
    late = getattr(exc, "late_reader_task", None)
    assert isinstance(late, asyncio.Task)
    await asyncio.wait_for(late, timeout=1.0)
    await asyncio.wait_for(settled, timeout=1.0)
    assert client.closed is True
    assert getattr(exc, "client_exited", None) is True
    assert getattr(exc, "tokens", 0) == 42
    assert getattr(exc, "result_drained", None) is True
    assert getattr(exc, "result_error", "missing") is None
