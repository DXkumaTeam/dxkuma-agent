from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.entry_transport import TransportRouter


class Adapter:
    def get_name(self) -> str:
        return "OneBot V11"


class Bot:
    adapter = Adapter()

    def __init__(self, self_id: str) -> None:
        self.self_id = self_id


def test_router_uses_reconnected_bot_for_remembered_chat() -> None:
    connected: dict[str, Bot] = {}
    router = TransportRouter(lambda: connected)
    chat = ChatKey("onebot12", Scope.PRIVATE, "u1")
    old = Bot("10000")
    connected["10000"] = old
    router.remember(chat, old)
    assert router.resolve(chat) is old
    new = Bot("10000")
    connected.clear()
    assert router.resolve(chat) is None
    connected["10000"] = new
    assert router.resolve(chat) is new


def test_router_picks_sole_platform_bot_only() -> None:
    connected: dict[str, Bot] = {}
    router = TransportRouter(lambda: connected)
    chat = ChatKey("onebot12", Scope.GROUP, "g1")
    first = Bot("10000")
    connected["10000"] = first
    assert router.resolve(chat) is first
    connected["20000"] = Bot("20000")
    assert router.resolve(chat) is None
