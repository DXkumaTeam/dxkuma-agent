"""回合事务：ack、at-most-once 发送、commit 闸。"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from dxkuma_agent.memory.commit import CommitPayload
from dxkuma_agent.memory.sent_log import SentLog, idempotency_key
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.runner.state import Round, RoundState
from dxkuma_agent.storage.forget import ForgetVersionMismatch


class TransactionError(RuntimeError):
    pass


class JobInvalidated(RuntimeError):
    """作业所有权已失效，禁止继续产生平台副作用。"""


class RoundForgotten(JobInvalidated):
    """本轮输入绑定的遗忘版本已过期，预留与后续发送都要终止。"""


class RoundTransaction:
    def __init__(
        self,
        round: Round,
        sent_log: SentLog,
        audit: AuditSink,
        *,
        max_sends: int = 4,
        idempotency_scope: str | None = None,
        owner_check: Callable[[], Awaitable[bool]] | None = None,
        owner_check_in: Callable[[AsyncSession], Awaitable[bool]] | None = None,
    ) -> None:
        self.round = round
        self.sent_log = sent_log
        self.audit = audit
        self.max_sends = max_sends
        self._idempotency_scope = idempotency_scope
        self._owner_check = owner_check
        self._owner_check_in = owner_check_in
        self.forget_version: int | None = None
        self._index = 0
        self._degraded = False
        self.interrupted = False
        self._lock = asyncio.Lock()
        self._released_keys: set[str] = set()
        self.failed_keys: set[str] = set()
        self.payload: CommitPayload | None = None
        self.profiles: list[dict[str, Any]] = []
        self.transcript: list[dict[str, Any]] | None = None
        self.retention: str | None = None
        self.db: Any | None = None

    async def ack(
        self,
        *,
        transcript: list[dict[str, Any]] | None = None,
        forget_version: int | None = None,
    ) -> None:
        fields: dict[str, Any] = {
            "round_id": self.round.id,
            "chat_id": self.round.chat_id,
        }
        version = forget_version if forget_version is not None else self.forget_version
        if version is not None:
            fields["forget_version"] = version
        if self.retention is not None:
            fields["retention"] = self.retention
        saved = transcript if transcript is not None else self.transcript
        if saved is not None:
            fields["transcript"] = saved
        db = self.db
        if db is not None and version is not None:
            from dxkuma_agent.storage.audit import audit_session, scrub_round_transcript
            from dxkuma_agent.storage.forget import lock_forget_version

            stale = False
            # 审计写入与遗忘版本复核必须在同一事务提交：否则 /forget 之后
            # 完整转录会先对外可见，进程在复核前中断时还会永久留存。
            async with db.transaction() as session:
                with audit_session(session):
                    await self.audit.write("round_ack", **fields)
                current = await lock_forget_version(db, session, self.round.chat_id)
                if current != version:
                    stale = True
                    await scrub_round_transcript(
                        session, self.round.id, self.round.chat_id
                    )
            if stale:
                scrub = getattr(self.audit, "scrub_transcript", None)
                if callable(scrub) and not hasattr(self.audit, "_db"):
                    await scrub(self.round.id, self.round.chat_id)
            return
        # 没有数据库/遗忘版本时（内存审计或纯单测）保持原有普通写入口。
        await self.audit.write("round_ack", **fields)

    @property
    def has_owner(self) -> bool:
        return self._owner_check is not None or self._owner_check_in is not None

    async def check_owner(self) -> None:
        """关键外部副作用前的持有权校验。"""
        if self._owner_check is not None and not await self._owner_check():
            raise JobInvalidated(self._idempotency_scope or self.round.id)

    async def check_owner_in(self, session: AsyncSession) -> None:
        """在共享持久化事务内校验作业持有权。"""
        if self._owner_check_in is not None:
            ok = await self._owner_check_in(session)
        elif self._owner_check is not None:
            ok = await self._owner_check()
        else:
            return
        if not ok:
            raise JobInvalidated(self._idempotency_scope or self.round.id)

    def _storage_guard(self):
        if not self.has_owner:
            return None
        owner_check = self._owner_check
        owner_check_in = self._owner_check_in
        label = self._idempotency_scope or self.round.id

        async def guard(session: Any) -> None:
            if owner_check_in is not None:
                ok = await owner_check_in(session)
            elif owner_check is not None:
                ok = await owner_check()
            else:
                ok = True
            if not ok:
                raise JobInvalidated(label)

        return guard

    @staticmethod
    async def _guarded_call(
        method: Callable[..., Awaitable[Any]], *args: Any, guard: Any, **kwargs: Any
    ) -> Any:
        if guard is not None:
            try:
                params = inspect.signature(method).parameters
            except TypeError, ValueError:
                params = {}
            if "guard" in params or any(
                item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()
            ):
                return await method(*args, guard=guard, **kwargs)
        return await method(*args, **kwargs)

    async def check_forget(self) -> None:
        """核对本轮输入绑定的遗忘版本；普通回合无 owner 也必须生效。"""
        if self.forget_version is None:
            return
        checker = getattr(self.sent_log, "check_forget_version", None)
        if checker is None:
            return
        try:
            await checker(self.round.chat_id, self.forget_version)
        except ForgetVersionMismatch as exc:
            raise RoundForgotten(self._idempotency_scope or self.round.id) from exc

    async def ensure_active(self) -> None:
        """平台副作用的统一准入：持有权与遗忘版本都必须仍有效。"""
        await self.check_owner()
        await self.check_forget()

    async def send(
        self,
        content: str,
        *,
        expects_reply: bool = False,
        quote_message_id: str | None = None,
    ) -> str:
        await self.ensure_active()
        async with self._lock:
            if self.round.sends >= self.max_sends:
                raise TransactionError("MAX_SENDS_PER_TURN")
            key = idempotency_key(
                self.round.chat_id,
                self._idempotency_scope or self.round.id,
                self._index,
            )
            self._index += 1
            self.round.sends += 1
            reserved = False
            try:
                await self.ensure_active()
                guard = self._storage_guard()
                await self._guarded_call(
                    self.sent_log.reserve,
                    key,
                    round_id=self.round.id,
                    chat_id=self.round.chat_id,
                    content=content,
                    expects_reply=expects_reply,
                    quote_message_id=quote_message_id,
                    job_id=self._idempotency_scope,
                    forget_version=self.forget_version,
                    guard=guard,
                )
                reserved = True
                # reserve 返回也可能跨过一次 /forget；进入发送阶段前再核对。
                await self.check_forget()
            except ForgetVersionMismatch as exc:
                if reserved:
                    await self.sent_log.release(key)
                self.round.sends = max(0, self.round.sends - 1)
                self._index = max(0, self._index - 1)
                raise RoundForgotten(self._idempotency_scope or self.round.id) from exc
            except RoundForgotten:
                if reserved:
                    await self.sent_log.release(key)
                self.round.sends = max(0, self.round.sends - 1)
                self._index = max(0, self._index - 1)
                raise
            except JobInvalidated:
                if reserved:
                    await self.sent_log.release(key)
                self.round.sends = max(0, self.round.sends - 1)
                self._index = max(0, self._index - 1)
                raise
            except BaseException:
                if reserved:
                    await self.sent_log.release(key)
                self.round.sends = max(0, self.round.sends - 1)
                raise
        return key

    async def sent(self, key: str, message_id: str | None = None) -> None:
        await self.check_owner()
        guard = self._storage_guard()
        await self._guarded_call(
            self.sent_log.commit,
            key,
            message_id,
            forget_version=self.forget_version,
            guard=guard,
        )

    async def _release(self, key: str) -> bool:
        async with self._lock:
            if key in self._released_keys:
                return False
            await self.sent_log.release(key)
            self._released_keys.add(key)
            self.round.sends = max(0, self.round.sends - 1)
            return True

    async def send_failed(self, key: str, reason: str | None = None) -> None:
        if not await self._release(key):
            return
        self.failed_keys.add(key)
        await self.audit.write(
            "send_failed", round_id=self.round.id, key=key, reason=reason
        )

    async def release_unsent(self, key: str) -> None:
        """丢弃尚未发出的预留并归还发送预算。"""
        if not await self._release(key):
            return

    def queue_profile(self, **fields: Any) -> None:
        """工具期的画像纠正先入内存，随 write 阶段同一事务落库。"""
        self.profiles.append(fields)

    async def commit(
        self, payload: CommitPayload, *, allow_empty: bool = False
    ) -> None:
        await self.ensure_active()
        ids = {
            r.message_id
            for r in await self.sent_log.by_round(self.round.id)
            if r.message_id
        }
        payload.validate(ids, allow_empty=allow_empty)
        self.round.committed = True
        self.payload = payload
        await self.audit.write(
            "commit",
            round_id=self.round.id,
            entries=len(payload.events)
            + len(payload.facts)
            + len(payload.relations)
            + len(payload.knowledge),
        )

    async def degrade(self, reason: str) -> None:
        self._degraded = True
        self.round.degraded = True
        if reason.startswith(("wall_clock", "no_commit", "executor:")):
            self.interrupted = True
        await self.audit.write("ingest_degraded", round_id=self.round.id, reason=reason)

    async def close(self, *, braked: bool = False) -> RoundState:
        if not self.round.committed:
            self.round.state = RoundState.FAILED
            await self.audit.write(
                "round_failed", round_id=self.round.id, reason="no_commit"
            )
            return self.round.state
        self.round.braked = braked
        self.round.state = RoundState.ARCHIVED
        await self.audit.write(
            "round_archived", round_id=self.round.id, degraded=self._degraded
        )
        return self.round.state
