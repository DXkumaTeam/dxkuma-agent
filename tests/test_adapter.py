from dxkuma_agent.adapters.onebot12 import environment_signal, normalize
from dxkuma_agent.domain import Scope


def test_is_bot_reported_from_sender() -> None:
    raw = {
        "detail_type": "group",
        "group_id": "g1",
        "message_id": "m1",
        "user_id": "u1",
        "sender": {"nickname": "bot", "is_bot": True},
        "message": [{"type": "text", "data": {"text": "x"}}],
    }
    ev = normalize(raw)
    assert ev is not None and ev.is_bot
    raw["sender"] = {"nickname": "人"}
    ev = normalize(raw)
    assert ev is not None and not ev.is_bot
    assert normalize({**raw, "detail_type": "x"}) is None


def test_private() -> None:
    ev = normalize(
        {
            "detail_type": "private",
            "message_id": "m1",
            "user_id": "u1",
            "sender": {"nickname": "阿一"},
            "message": [{"type": "text", "data": {"text": "你好"}}],
        }
    )
    assert ev is not None
    assert ev.chat.scope is Scope.PRIVATE
    assert ev.chat.native_id == "u1"
    assert ev.text == "你好"


def test_group_and_reply() -> None:
    ev = normalize(
        {
            "detail_type": "group",
            "group_id": "g1",
            "message_id": "m2",
            "user_id": "u1",
            "message": [
                {"type": "reply", "data": {"id": "m0"}},
                {"type": "text", "data": {"text": "看这个"}},
                {"type": "image", "data": {}},
                {"type": "unknown", "data": {}},
            ],
        }
    )
    assert ev is not None
    assert ev.chat.scope is Scope.GROUP
    assert ev.reply_to == "m0"
    assert ev.text == "看这个[图片]"


def test_environment_signal_carries_is_bot() -> None:
    raw = {
        "notice_type": "notify",
        "group_id": "g1",
        "user_id": "u1",
        "sender": {"is_bot": True},
        "data": {"sub_type": "poke", "target_id": "u2"},
    }
    signal = environment_signal(raw, "10000")
    assert signal is not None and signal.is_bot
    raw["sender"] = {}
    signal = environment_signal(raw, "10000")
    assert signal is not None and not signal.is_bot


def test_ambient_telemetry_maps_private_status_notices() -> None:
    from dxkuma_agent.adapters.onebot12 import ambient_telemetry

    sig = ambient_telemetry({"notice_type": "typing", "user_id": "u1"})
    assert sig is not None
    assert (sig.platform, sig.user_id, sig.kind, sig.text) == (
        "onebot12",
        "u1",
        "typing",
        "[正在输入]",
    )
    assert not sig.significant
    alias = ambient_telemetry({"notice_type": "input_status", "user_id": "u1"})
    assert alias is not None and alias.kind == "typing"
    online = ambient_telemetry(
        {"notice_type": "friend_online", "user_id": "u1", "sender": {"is_bot": True}}
    )
    assert online is not None
    assert online.kind == "online" and online.significant and online.is_bot
    presence = ambient_telemetry({"notice_type": "presence", "user_id": "u1"})
    assert presence is not None and presence.kind == "online"
    assert (
        ambient_telemetry({"notice_type": "typing", "group_id": "g1", "user_id": "u1"})
        is None
    )
    assert ambient_telemetry({"notice_type": "group_upload", "user_id": "u1"}) is None


def test_bad_event_dropped() -> None:
    assert normalize({"detail_type": "channel"}) is None
    assert normalize({"detail_type": "group", "group_id": "g1"}) is None


async def test_onebot11_at_becomes_mention_and_passes_gate() -> None:
    from dxkuma_agent.adapters.onebot12 import from_onebot11, normalize
    from dxkuma_agent.gating.minimal import MinimalGate
    from dxkuma_agent.memory.sent_log import InMemorySentLog

    raw = {
        "message_type": "group",
        "group_id": 1106698850,
        "message_id": 123456789,
        "user_id": 2750978983,
        "self_id": 10000,
        "sender": {"nickname": "珂珞伊"},
        "message": [
            {"type": "at", "data": {"qq": "10000"}},
            {"type": "text", "data": {"text": " 在吗"}},
        ],
    }
    event = normalize(from_onebot11(raw))
    assert event is not None
    assert event.segments[0] == {"type": "mention", "data": {"id": "10000"}}
    assert event.text == "@10000 在吗"
    decision = await MinimalGate("10000").check(event, InMemorySentLog())
    assert decision.passed


def test_media_refs_extracted() -> None:
    from dxkuma_agent.adapters.onebot12 import normalize

    raw = {
        "detail_type": "private",
        "message_id": "m",
        "user_id": "u",
        "message": [
            {"type": "image", "data": {"url": "http://x/a.png"}},
            {"type": "record", "data": {"file": "http://x/a.amr"}},
            {"type": "video", "data": {"url": "http://x/a.mp4"}},
            {
                "type": "file",
                "data": {
                    "url": "http://x/a.pdf",
                    "name": "a.pdf",
                    "mime_type": "application/pdf",
                },
            },
            {"type": "text", "data": {"text": "看"}},
        ],
    }
    event = normalize(raw)
    assert event is not None
    assert [(m.kind, m.url) for m in event.media] == [
        ("image", "http://x/a.png"),
        ("audio", "http://x/a.amr"),
        ("video", "http://x/a.mp4"),
        ("file", "http://x/a.pdf"),
    ]
    file = event.media[-1]
    assert file.name == "a.pdf" and file.mime_type == "application/pdf"


async def test_onebot11_sender_react() -> None:
    from dxkuma_agent.adapters.onebot11 import OneBot11Sender

    calls = []

    class Bot:
        async def call_api(self, action, **params):
            calls.append((action, params))

    sender = OneBot11Sender(Bot())
    await sender.react("123", "66")
    await sender.react("m1", "😀")
    assert calls == [
        (
            "set_msg_emoji_like",
            {"message_id": 123, "emoji_id": "66", "emoji_type": 1},
        ),
        (
            "set_msg_emoji_like",
            {"message_id": "m1", "emoji_id": "😀", "emoji_type": 2},
        ),
    ]


async def test_onebot11_sender_poke() -> None:
    from dxkuma_agent.adapters.onebot11 import OneBot11Sender
    from dxkuma_agent.domain import ChatKey, Scope

    calls = []

    class Bot:
        async def call_api(self, action, **params):
            calls.append((action, params))

    sender = OneBot11Sender(Bot())
    await sender.poke(ChatKey("onebot11", Scope.GROUP, "123"), "42")
    await sender.poke(ChatKey("onebot11", Scope.PRIVATE, "42"), "42")
    assert calls == [
        ("group_poke", {"group_id": 123, "user_id": 42}),
        ("friend_poke", {"user_id": 42}),
    ]


async def test_onebot11_sender_voice() -> None:
    import base64

    from dxkuma_agent.adapters.onebot11 import OneBot11Sender
    from dxkuma_agent.domain import ChatKey, Scope

    calls = []
    result = {"message_id": 7}

    class Bot:
        async def call_api(self, action, **params):
            calls.append((action, params))
            return result

    sender = OneBot11Sender(Bot())
    await sender.send_voice(ChatKey("onebot11", Scope.GROUP, "123"), b"audio")
    await sender.send_voice(ChatKey("onebot11", Scope.PRIVATE, "42"), b"x", ext="opus")
    payload = "base64://" + base64.b64encode(b"audio").decode()
    assert calls[0] == (
        "send_group_msg",
        {"group_id": 123, "message": [{"type": "record", "data": {"file": payload}}]},
    )
    assert calls[1][0] == "send_private_msg"


async def test_onebot11_send_renders_inline_tags() -> None:
    from dxkuma_agent.adapters.onebot11 import send
    from dxkuma_agent.domain import ChatKey, Outbound, Scope

    calls = []

    class Bot:
        async def call_api(self, action, **params):
            calls.append((action, params))
            return {"message_id": "m1"}

    message_id = await send(
        Bot(),
        Outbound(
            ChatKey("onebot11", Scope.GROUP, "123"),
            "看 @user:42 和 @face:66 @all @nope",
        ),
    )
    assert message_id == "m1"
    assert calls == [
        (
            "send_group_msg",
            {
                "group_id": 123,
                "message": [
                    {"type": "text", "data": {"text": "看 "}},
                    {"type": "at", "data": {"qq": 42}},
                    {"type": "text", "data": {"text": " 和 "}},
                    {"type": "face", "data": {"id": 66}},
                    {"type": "text", "data": {"text": " "}},
                    {"type": "at", "data": {"qq": "all"}},
                    {"type": "text", "data": {"text": " "}},
                ],
            },
        )
    ]


def test_environment_signal_poke_and_reaction() -> None:
    from dxkuma_agent.adapters.onebot12 import environment_signal

    poke = {
        "notice_type": "notify",
        "group_id": "g",
        "user_id": "u",
        "data": {"sub_type": "poke", "target_id": "x"},
    }
    sig = environment_signal(poke, "bot")
    assert (
        sig is not None and sig.kind == "poke" and str(sig.chat) == "onebot12:group:g"
    )
    sig_self = environment_signal(
        {**poke, "data": {"sub_type": "poke", "target_id": "bot"}}, "bot"
    )
    assert sig_self is not None and sig_self.kind == "poke"
    reaction = {"notice_type": "group_msg_emoji_like", "group_id": "g", "user_id": "u"}
    sig2 = environment_signal(reaction, "bot")
    assert sig2 is not None and sig2.kind == "reaction"
