"""时间感声明性文本（纯函数，不读墙钟）。"""

from __future__ import annotations

from datetime import UTC, datetime


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def time_since(
    now: datetime, last: datetime | None, *, min_seconds: float = 1800
) -> str:
    if last is None:
        return ""
    seconds = (_utc(now) - _utc(last)).total_seconds()
    if seconds < min_seconds:
        return ""
    if seconds < 3600:
        return "距上次交互：半小时内"
    if seconds < 86400:
        return f"距上次交互：约 {int(seconds // 3600)} 小时"
    return f"距上次交互：约 {int(seconds // 86400)} 天"


def period(hour: int) -> str:
    if 0 <= hour < 6:
        return "深夜"
    if 6 <= hour < 9:
        return "清晨"
    if 9 <= hour < 12:
        return "上午"
    if 12 <= hour < 18:
        return "下午"
    return "晚上"
