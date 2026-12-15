"""OneBot 12 事件归一（all4one 之后的形状）。"""

from __future__ import annotations

import time
from typing import Any

from dxkuma_agent.domain import (
    AmbientTelemetrySignal,
    ChatKey,
    EnvironmentSignal,
    InboundEvent,
    MediaRef,
    Scope,
)
from dxkuma_agent.segments import text_of

PLATFORM = "onebot12"

MEDIA_KINDS = {
    "image": ("image", "image/png"),
    "record": ("audio", "audio/amr"),
    "video": ("video", "video/mp4"),
    "file": ("file", "application/octet-stream"),
}


def _media(segments: list[dict[str, Any]]) -> list[MediaRef]:
    refs = []
    for seg in segments:
        pair = MEDIA_KINDS.get(seg.get("type", ""))
        if pair is None:
            continue
        data = seg.get("data") or {}
        url = data.get("url") or data.get("file")
        raw_b64 = data.get("base64")
        if url or raw_b64:
            refs.append(
                MediaRef(
                    kind=pair[0],
                    mime_type=str(data.get("mime_type") or pair[1]),
                    url=str(url) if url else None,
                    data_base64=str(raw_b64) if raw_b64 else None,
                    name=str(data["name"]) if data.get("name") else None,
                )
            )
    return refs


def is_bot(raw: dict[str, Any]) -> bool:
    """适配器能判就上报；OB11 多数实现没有该字段，缺省按真人源。"""
    sender = raw.get("sender") or {}
    return bool(sender.get("is_bot", raw.get("is_bot", False)))


def from_onebot11(raw: dict[str, Any]) -> dict[str, Any]:
    """OneBot 11 事件 dict → OneBot 12 形状（补 detail_type 与消息段类型）。"""
    out = dict(raw)
    out.setdefault("detail_type", "group" if raw.get("group_id") else "private")
    message = raw.get("message")
    if isinstance(message, list):
        out["message"] = [
            _from_onebot11_segment(seg) for seg in message if isinstance(seg, dict)
        ]
    return out


def _from_onebot11_segment(seg: dict[str, Any]) -> dict[str, Any]:
    if seg.get("type") == "at":
        data = seg.get("data") or {}
        qq = data.get("qq")
        return {
            "type": "mention",
            "data": {"id": "" if qq is None else str(qq)},
        }
    return seg


def normalize(raw: dict[str, Any]) -> InboundEvent | None:
    detail = raw.get("detail_type")
    if detail == "group":
        scope, native = Scope.GROUP, raw.get("group_id")
    elif detail == "private":
        scope, native = Scope.PRIVATE, raw.get("user_id")
    else:
        return None
    message_id = raw.get("message_id")
    sender_id = raw.get("user_id")
    if not native or not message_id or not sender_id:
        return None
    segments = raw.get("message") or []
    reply_to = next(
        (
            str(data["id"])
            for seg in segments
            if (data := (seg.get("data") or {})).get("id") is not None
            and seg.get("type") == "reply"
        ),
        None,
    )
    return InboundEvent(
        message_id=str(message_id),
        chat=ChatKey(PLATFORM, scope, str(native)),
        sender_id=str(sender_id),
        sender_name=str((raw.get("sender") or {}).get("nickname", "")),
        text="".join(text_of(seg) for seg in segments),
        segments=list(segments),
        media=_media(segments),
        reply_to=reply_to,
        at=float(raw.get("time") or time.time()),
        is_bot=is_bot(raw),
    )


def environment_signal(raw: dict[str, Any], self_id: str) -> EnvironmentSignal | None:
    """notice → 旁观环境信号；戳本人走 reactive，不在此返回。"""
    group_id = raw.get("group_id")
    actor = raw.get("user_id")
    if not actor:
        return None
    if group_id:
        chat = ChatKey(PLATFORM, Scope.GROUP, str(group_id))
    else:
        chat = ChatKey(PLATFORM, Scope.PRIVATE, str(actor))
    notice = raw.get("notice_type")
    data = raw.get("data") or raw
    if notice == "notify" and data.get("sub_type") == "poke":
        if str(data.get("target_id")) == self_id:
            return None
        return EnvironmentSignal(
            chat, str(actor), "poke", text="[戳一戳]", is_bot=is_bot(raw)
        )
    if notice == "group_msg_emoji_like":
        return EnvironmentSignal(
            chat, str(actor), "reaction", text="[表情回应]", is_bot=is_bot(raw)
        )
    return None


TELEMETRY_KINDS = {
    "typing": ("typing", False, "[正在输入]"),
    "input_status": ("typing", False, "[正在输入]"),
    "online": ("online", True, "[上线]"),
    "presence": ("online", True, "[上线]"),
    "friend_online": ("online", True, "[上线]"),
}


def ambient_telemetry(raw: dict[str, Any]) -> AmbientTelemetrySignal | None:
    """per-user 遥测 notice → 分型信号；群内 notice 不算遥测。

    输入态只喂 tier-1 速率，上线算显著候选进 tier-2。
    """
    if raw.get("group_id"):
        return None
    actor = raw.get("user_id")
    kind = TELEMETRY_KINDS.get(str(raw.get("notice_type")))
    if not actor or kind is None:
        return None
    name, significant, text = kind
    return AmbientTelemetrySignal(
        PLATFORM,
        str(actor),
        name,
        significant=significant,
        is_bot=is_bot(raw),
        text=text,
    )
