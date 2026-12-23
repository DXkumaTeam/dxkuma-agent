"""待账台账守恒修复的纯规划逻辑（迁移 0047/0048 与 SQLite 启动回填共用）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

_DIMENSION_NAMES = ("tokens", "cache_read", "cache_creation")


def _dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return (
        max(0, int(row.get("tokens") or 0)),
        max(0, int(row.get("cache_read") or 0)),
        max(0, int(row.get("cache_creation") or 0)),
    )


def _paid_dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return (
        max(0, int(row.get("tokens") or 0)),
        max(0, int(row.get("cache_read_tokens") or 0)),
        max(0, int(row.get("cache_creation_tokens") or 0)),
    )


@dataclass(slots=True)
class PendingRepairPlan:
    expected_initial: tuple[int, int, int]
    conflict_keys: list[str] = field(default_factory=list)
    remaining: list[dict[str, Any]] = field(default_factory=list)
    residual: tuple[int, int, int] = (0, 0, 0)
    final: tuple[int, int, int] = (0, 0, 0)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    delete_pending: bool = False


def plan_pending_repair(
    expected: tuple[int, int, int],
    events: Sequence[Mapping[str, Any]],
    paid_by_key: Mapping[str, tuple[int, int, int]],
) -> PendingRepairPlan:
    """按已付事实（cost 行实际金额）与逐维余量规划守恒修复。

    - 冲突事件已由既有 cost 结算：按该 cost 的实际金额从待账汇总扣除，
      而不是按待账明细金额扣；明细与实付不一致时显式记录冲突。
    - 剩余明细逐维与理论汇总比较：不足的维度补 residual，超出的维度
      保留明细并记录冲突，其他维度仍保持守恒。
    """
    initial = (
        max(0, int(expected[0])),
        max(0, int(expected[1])),
        max(0, int(expected[2])),
    )
    remaining_expected = list(initial)
    plan = PendingRepairPlan(expected_initial=initial)
    for event in events:
        item = dict(event)
        key = str(item.get("event_key"))
        if key in paid_by_key:
            plan.conflict_keys.append(key)
            paid = tuple(max(0, int(x)) for x in paid_by_key[key])
            detail = _dims(item)
            if detail != paid:
                plan.conflicts.append(
                    {
                        "kind": "event_amount_mismatch",
                        "event_key": key,
                        "detail": list(detail),
                        "paid": list(paid),
                    }
                )
            for index in range(3):
                if paid[index] > remaining_expected[index]:
                    plan.conflicts.append(
                        {
                            "kind": "paid_exceeds_aggregate",
                            "event_key": key,
                            "dimension": _DIMENSION_NAMES[index],
                            "paid": paid[index],
                            "expected": remaining_expected[index],
                        }
                    )
                remaining_expected[index] = max(
                    0, remaining_expected[index] - paid[index]
                )
        else:
            plan.remaining.append(item)
    totals = (
        sum(_dims(event)[0] for event in plan.remaining),
        sum(_dims(event)[1] for event in plan.remaining),
        sum(_dims(event)[2] for event in plan.remaining),
    )
    residual = (
        max(0, remaining_expected[0] - totals[0]),
        max(0, remaining_expected[1] - totals[1]),
        max(0, remaining_expected[2] - totals[2]),
    )
    final = (
        max(remaining_expected[0], totals[0]),
        max(remaining_expected[1], totals[1]),
        max(remaining_expected[2], totals[2]),
    )
    for index in range(3):
        excess = totals[index] - remaining_expected[index]
        if excess > 0:
            plan.conflicts.append(
                {
                    "kind": "dimension_overage",
                    "dimension": _DIMENSION_NAMES[index],
                    "events_total": totals[index],
                    "expected": remaining_expected[index],
                    "excess": excess,
                }
            )
    plan.residual = residual
    plan.final = final
    plan.delete_pending = bool(
        plan.conflict_keys and not plan.remaining and not any(final)
    )
    return plan


def cost_paid_dims(row: Mapping[str, Any]) -> tuple[int, int, int]:
    return _paid_dims(row)
