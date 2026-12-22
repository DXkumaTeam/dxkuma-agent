"""领域值对象：核心与适配器共享，不依赖 nonebot。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class Scope(StrEnum):
    PRIVATE = "private"
    GROUP = "group"


@dataclass(frozen=True, slots=True)
class ChatKey:
    platform: str
    scope: Scope
    native_id: str

    def __str__(self) -> str:
        return f"{self.platform}:{self.scope}:{self.native_id}"

    @classmethod
    def parse(cls, value: str) -> ChatKey:
        platform, scope, native_id = value.split(":", 2)
        return cls(platform, Scope(scope), native_id)

    @staticmethod
    def is_group(value: str) -> bool:
        return value.split(":")[1:2] == [Scope.GROUP.value]


@dataclass(frozen=True, slots=True)
class EnvironmentSignal:
    chat: ChatKey
    actor_id: str
    kind: str
    significant: bool = True
    is_bot: bool = False
    text: str = ""


@dataclass(frozen=True, slots=True)
class AmbientTelemetrySignal:
    """per-user 常驻遥测（如视觉/设备活动），显著者同样进 tier-2。

    目标会话由消费方按 ``platform`` + ``user_id`` 机械推导成私聊，不接受来源传入。
    """

    platform: str
    user_id: str
    kind: str
    significant: bool = True
    is_bot: bool = False
    text: str = ""


@dataclass(frozen=True, slots=True)
class MediaRef:
    kind: str
    mime_type: str
    url: str | None = None
    data_base64: str | None = None
    name: str | None = None


@dataclass(slots=True)
class InboundEvent:
    message_id: str
    chat: ChatKey
    sender_id: str
    sender_name: str
    text: str
    segments: list[dict] = field(default_factory=list)
    reply_to: str | None = None
    media: list[MediaRef] = field(default_factory=list)
    transport: Any = None
    at: float = field(default_factory=time.time)
    is_bot: bool = False
    # 定时/回调/平台信号等内部合成的触发事件，不是用户发来的消息。
    synthetic: bool = False
    # 事件被服务接收时绑定的会话遗忘版本；旧输入不能随执行时点漂移。
    forget_version: int | None = None


@dataclass(frozen=True, slots=True)
class Outbound:
    chat: ChatKey
    text: str
    reply_to: str | None = None
