"""回合执行结果：区分提交、持久化、实际发送、不确定发送与执行中断。"""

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
    executor_failed: bool = False
    degraded: bool = False
    ownership_lost: bool = False

    @property
    def memory_failed(self) -> bool:
        return self.persist_required and not self.persisted

    @property
    def completed(self) -> bool:
        """作业可视为已完成：提交且持久化成功，无中断、无不确定发送、非全败。"""
        if not self.committed or self.memory_failed or self.executor_failed:
            return False
        if self.ownership_lost or self.uncertain_sends > 0:
            return False
        if self.delivered_sends > 0:
            return True
        return self.failed_sends == 0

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
        if self.uncertain_sends > 0:
            return "uncertain"
        if self.memory_failed:
            return "memory_failed"
        if not self.committed:
            return "failed"
        if self.executor_failed:
            return "interrupted"
        if self.delivered_sends > 0:
            return "sent"
        if self.failed_sends > 0:
            return "send_failed"
        return "silent"

    @property
    def records_completion(self) -> bool:
        """已执行过的结果需持久化完成事实，非成功结果也不自动重放。"""
        return (
            not self.ownership_lost
            and not self.memory_failed
            and self.kind
            in {
                "sent",
                "silent",
                "uncertain",
                "interrupted",
                "send_failed",
                "failed",
            }
        )

    def __bool__(self) -> bool:
        return self.completed
