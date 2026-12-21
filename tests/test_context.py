from datetime import UTC, date, datetime, timedelta

from dxkuma_agent.domain import ChatKey, InboundEvent, Scope
from dxkuma_agent.memory.commit import Sensitivity
from dxkuma_agent.memory.commit_parse import parse_payload
from dxkuma_agent.memory.snapshot import SnapshotData, render_snapshot
from dxkuma_agent.runner.context import (
    DEFAULT_PERSONA,
    build_system_prompt,
    load_persona,
    render_batch,
)

CHAT = ChatKey("onebot11", Scope.GROUP, "1")


def ev(mid: str, text: str, **kw) -> InboundEvent:
    return InboundEvent(
        message_id=mid,
        chat=CHAT,
        sender_id="u1",
        sender_name="甲",
        text=text,
        **kw,
    )


def test_default_persona_exists() -> None:
    text = load_persona()
    assert text.strip()
    assert DEFAULT_PERSONA.name == "default.md"


def test_persona_override(tmp_path) -> None:
    p = tmp_path / "p.md"
    p.write_text("角色", encoding="utf-8")
    assert load_persona(p) == "角色"


def test_system_prompt_note() -> None:
    prompt = build_system_prompt("p")
    assert prompt.startswith("【安全基线】") and prompt.endswith("p")
    assert "上回合异常" in render_snapshot(SnapshotData(failure_note="崩溃"))


def test_render_batch_ordered_and_annotated() -> None:
    out = render_batch(
        [
            ev("m1", "先", segments=[{"type": "text", "data": {"text": "先"}}]),
            ev(
                "m2",
                "",
                reply_to="m0",
                segments=[
                    {"type": "mention", "data": {"id": "bot", "name": "bot"}},
                    {"type": "image", "data": {}},
                    {"type": "voice", "data": {}},
                    {"type": "file", "data": {"name": "a.txt"}},
                ],
            ),
        ]
    )
    assert out.index("先") < out.index("引用")
    assert "@bot[图片][语音][文件 a.txt]" in out
    assert "引用 m0" in out
    assert "（id=m1）" in out and "（id=m2）" in out


def test_render_batch_marks_synthetic_trigger_not_user_message() -> None:
    ev_syn = ev("drive:abc", "", synthetic=True)
    out = render_batch([ev_syn])
    assert "系统触发，非用户消息" in out
    assert "id=drive:abc" in out
    assert "（无正文）" in out


def test_parse_payload_defaults_and_sent_content() -> None:
    p = parse_payload(
        {
            "sent": [{"message_id": "m1"}],
            "events": [{"participants": ["u1"], "description": "d", "mood": [1, 2]}],
            "facts": [{"user_id": "u1", "key": "k", "value": "v"}],
        },
        chat_id=str(CHAT),
        sent_ids={"m1": "你好"},
    )
    assert p.sent[0].content == "你好"
    assert p.events[0].mood == (1.0, 2.0)
    assert p.events[0].importance == 5
    assert p.events[0].sensitivity is Sensitivity.NORMAL
    assert isinstance(p.events[0].occurred_at, datetime)


def test_parse_payload_event_id() -> None:
    p = parse_payload(
        {"events": [{"description": "续上次", "event_id": "e0"}]},
        chat_id=str(CHAT),
        sent_ids={},
    )
    assert p.events[0].event_id == "e0"


def test_parse_payload_sensitive_and_bad_time() -> None:
    p = parse_payload(
        {
            "events": [
                {
                    "participants": ["u1"],
                    "description": "d",
                    "sensitivity": "sensitive",
                    "occurred_at": "x",
                }
            ]
        },
        chat_id="c",
        sent_ids={},
    )
    assert p.events[0].sensitivity is Sensitivity.SENSITIVE
    assert p.events[0].occurred_at.tzinfo is not None
    assert datetime.fromisoformat("2026-01-02T00:00:00+00:00").tzinfo is UTC


def test_parse_payload_relative_occurred_at() -> None:

    from dxkuma_agent.memory.commit_parse import _time

    now = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    p = parse_payload(
        {
            "events": [
                {
                    "participants": ["u1"],
                    "description": "上周三升职了",
                    "occurred_at": "上周三",
                }
            ]
        },
        chat_id="c",
        sent_ids={},
        now=now,
    )
    assert p.events[0].occurred_at.astimezone().date() == (
        now.astimezone().date() - timedelta(days=7)
    )
    assert _time("昨天", now) < now
    assert _time("不是时间", now) == now


def test_parse_knowledge_date() -> None:
    p = parse_payload(
        {
            "knowledge": [
                {"trigger_keywords": [], "content": "生日", "date": "2026-12-11"},
                {"trigger_keywords": [], "content": "坏日期", "date": "不是日期"},
                {"trigger_keywords": [], "content": "无日期"},
            ]
        },
        chat_id="c",
        sent_ids={},
    )
    assert p.knowledge[0].date == date(2026, 12, 11)
    assert p.knowledge[1].date is None
    assert p.knowledge[2].date is None


def test_parse_subjects_and_aliases() -> None:
    p = parse_payload(
        {
            "resolved_subject": "fallback",
            "events": [{"participants": []}],
            "facts": [{"key": "k", "value": "v"}],
            "relations": [
                {
                    "user_a_id": "u1",
                    "resolved_subject_b": "u2",
                }
            ],
            "aliases": [{"alias": "小甲", "user_id": "u1"}],
        },
        chat_id="c",
        sent_ids={},
    )
    assert p.events[0].resolved_subjects == ["fallback"]
    assert p.facts[0].user_id is None
    assert p.facts[0].resolved_subject == "fallback"
    assert p.relations[0].resolved_subject_b == "u2"
    assert p.aliases[0].user_id == "u1"


def test_parse_event_multiple_subjects() -> None:
    p = parse_payload(
        {"events": [{"description": "d", "resolved_subjects": ["u1", "u2"]}]},
        chat_id="c",
        sent_ids={},
    )
    assert p.events[0].resolved_subjects == ["u1", "u2"]
    legacy = parse_payload(
        {"events": [{"description": "d", "resolved_subject": "u3"}]},
        chat_id="c",
        sent_ids={},
    )
    assert legacy.events[0].resolved_subjects == ["u3"]
    empty = parse_payload(
        {
            "resolved_subject": "u4",
            "events": [{"description": "d", "resolved_subjects": [""]}],
        },
        chat_id="c",
        sent_ids={},
    )
    assert empty.events[0].resolved_subjects == ["u4"]


def test_parse_subject_confidences() -> None:
    p = parse_payload(
        {
            "resolved_subject": "top",
            "resolved_subject_confidence": 0.4,
            "events": [
                {
                    "description": "d",
                    "resolved_subjects": [
                        {"user_id": "u1", "confidence": 0.8},
                        "u2",
                        {"user_id": "u3", "confidence": 1.7},
                    ],
                }
            ],
            "facts": [
                {"key": "k", "value": "v"},
                {
                    "key": "k2",
                    "value": "v",
                    "resolved_subject": "own",
                    "resolved_subject_confidence": -0.2,
                },
            ],
            "relations": [
                {
                    "label": "x",
                    "user_a_id": "u1",
                    "resolved_subject_b": "u2",
                    "resolved_subject_b_confidence": 0.6,
                }
            ],
        },
        chat_id="c",
        sent_ids={},
    )
    assert p.resolved_subject_confidence == 0.4
    assert p.events[0].subject_confidences == [0.8, None, 1.0]
    assert p.facts[0].subject_confidence == 0.4
    assert p.facts[1].subject_confidence == 0.0
    assert p.relations[0].resolved_subject_b_confidence == 0.6
    assert p.relations[0].resolved_subject_a_confidence is None


def test_parse_entry_subject_overrides_fallback() -> None:
    p = parse_payload(
        {
            "resolved_subject": "top",
            "facts": [{"key": "k", "value": "v", "resolved_subject": "own"}],
        },
        chat_id="c",
        sent_ids={},
    )
    assert p.facts[0].resolved_subject == "own"
