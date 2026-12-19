"""回合执行结果：区分提交、持久化与实际发送，不再用单个布尔值推断。"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class RunOutcome:
    committed: bool
    persist_required: bool = False
    persisted: bool = True
    delivered_sends: int = 0
    failed_sends: int = 0
    uncertain_sends: int = 0
    degraded: bool = False

    @property
    def memory_failed(self) -> bool:
        return self.persist_required and not self.persisted

    @property
    def completed(self) -> bool:
        """作业可视为已完成：提交且持久化成功，且不是全部发送均失败。"""
        if not self.committed or self.memory_failed:
            return False
        return self.delivered_sends > 0 or self.failed_sends == 0

    @property
    def silent(self) -> bool:
        return (
            self.completed
            and self.delivered_sends == 0
            and self.failed_sends == 0
            and self.uncertain_sends == 0
        )

    @property
    def kind(self) -> str:
        if not self.committed:
            return "failed"
        if self.memory_failed:
            return "memory_failed"
        if self.delivered_sends > 0:
            return "sent"
        if self.failed_sends > 0:
            return "send_failed"
        if self.uncertain_sends > 0:
            return "uncertain"
        return "silent"

    def __bool__(self) -> bool:
        return self.completed
