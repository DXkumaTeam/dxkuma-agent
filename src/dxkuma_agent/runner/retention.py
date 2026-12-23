"""回合输入的信息生命周期策略（慢插嘴/环境信号未接话过后即焚）。"""

from __future__ import annotations

from dxkuma_agent.runner.state import TriggerKind

DURABLE = "durable"
EPHEMERAL = "ephemeral"

_EPHEMERAL_TRIGGERS = frozenset({TriggerKind.SLOW_INTERRUPT, TriggerKind.ENVIRONMENT})


def retention_for(trigger: TriggerKind) -> str:
    return EPHEMERAL if trigger in _EPHEMERAL_TRIGGERS else DURABLE


def retention_from(value: object, trigger: TriggerKind | None = None) -> str:
    if value in (DURABLE, EPHEMERAL):
        return str(value)
    return retention_for(trigger) if trigger is not None else DURABLE


def persists(retention: str, engaged: bool) -> bool:
    """ephemeral 输入只有实际接话（有已确认发送）才允许持久化。"""
    return retention != EPHEMERAL or engaged
