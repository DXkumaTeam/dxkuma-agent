"""离线反思闭环：弱反馈批处理 → 漂移判断 → 有界写入。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from dxkuma_agent.memory.embedding import Embedder
from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.memory.write import write_chat_profile
from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.reflection.drift import DriftCandidate, DriftGuard
from dxkuma_agent.reflection.offset import hit_rate
from dxkuma_agent.reflection.parse import Lesson, LessonError, parse_lessons
from dxkuma_agent.reflection.prompt import batch_prompt
from dxkuma_agent.reflection.skills import SkillWriter
from dxkuma_agent.storage.decision import SqlDecisions
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.storage.offset import SqlOffset
from dxkuma_agent.storage.skills import SqlSkills


class Reflector(Protocol):
    async def analyze(self, prompt: str) -> str: ...

    async def judge(self, prompt: str) -> str: ...


class ReflectionLoop:
    def __init__(
        self,
        db: Database,
        drive: SqlDrive,
        memory: SqlMemory,
        offsets: SqlOffset,
        skills: SqlSkills,
        decisions: SqlDecisions,
        *,
        reflector: Reflector | None,
        vectors: VectorStore | None = None,
        embedder: Embedder | None = None,
        skill_collection: str = "skill",
        skill_threshold: float = 0.85,
        persona: str,
        window_seconds: float = 86400.0,
        batch_limit: int = 200,
        offset_floor: float = -0.2,
        offset_ceiling: float = 0.3,
        cost=None,
        audit: AuditSink | None = None,
        cap: int = 0,
        embedding_cap: int | None = None,
    ) -> None:
        self._db = db
        self._drive = drive
        self._memory = memory
        self._offsets = offsets
        self._skills = skills
        self._decisions = decisions
        self._skill_writer = (
            SkillWriter(
                skills,
                vectors,
                embedder,
                collection=skill_collection,
                threshold=skill_threshold,
                cost=cost,
                embedding_cap=embedding_cap,
                audit=audit,
            )
            if vectors is not None and embedder is not None
            else None
        )
        self._reflector = reflector
        self._persona = persona
        self._window = window_seconds
        self._limit = batch_limit
        self._floor = offset_floor
        self._ceiling = offset_ceiling
        self._cost = cost
        self._audit = audit
        self._cap = cap
        self._guard = DriftGuard(
            reflector, persona, decisions=decisions, audit=audit, cost=cost
        )

    async def _audit_write(self, kind: str, **fields) -> None:
        if self._audit is not None:
            await self._audit.write(kind, **fields)

    async def _charge(self, tokens: int, chat_id: str) -> None:
        if tokens and self._cost is not None:
            await self._cost.add(
                "reflection", amount=0.0, tokens=tokens, chat_id=chat_id
            )

    async def _judge(
        self, chat_id: str, lessons: list[Lesson], known: list[str], evidence: list[str]
    ) -> list[bool]:
        """lessons 已剔除不管辖的 offset；整批一次判断，逐条返回。"""
        candidates = [DriftCandidate(x.kind, x.name, x.value) for x in lessons]
        return await self._guard.screen(
            chat_id,
            candidates,
            known=known,
            provenance=f"弱反馈证据：{'；'.join(evidence[-10:])}",
        )

    async def _commit(self, chat_id: str, lesson: Lesson, round_id: str) -> None:
        if lesson.kind == "profile":
            await write_chat_profile(
                self._db,
                chat_id=chat_id,
                key=lesson.name,
                value=lesson.value,
                round_id=round_id,
            )
        elif lesson.kind == "skill":
            if self._skill_writer is not None:
                await self._skill_writer.write(
                    lesson.name, lesson.value, chat_id=chat_id
                )
            else:
                await self._skills.upsert(lesson.name, lesson.value)
        elif lesson.kind == "offset":
            current = await self._offsets.get(chat_id)
            value = max(self._floor, min(self._ceiling, current + lesson.delta))
            await self._offsets.set(chat_id, value)

    async def backfill_skills(self) -> int:
        """启动对齐技能索引：删陈旧、补缺失；返回修复条数。"""
        if self._skill_writer is None:
            return 0
        try:
            return await self._skill_writer.backfill()
        except Exception:
            return 0

    async def run_once(
        self,
        now: datetime | None = None,
        *,
        allow: Callable[[str], Awaitable[bool]] | None = None,
    ) -> int:
        now = now or datetime.now(UTC)
        if self._reflector is None:
            return 0
        if self._cost is not None and await self._cost.over("reflection", self._cap):
            await self._audit_write("cost_rejected", chat_id="", pool="reflection")
            return 0
        cutoff = now - timedelta(seconds=self._window)
        await self._drive.prune_attempts(cutoff)
        attempts = await self._drive.unreflected(self._limit)
        if not attempts:
            await self._drive.set_last_run(now)
            return 0
        grouped: dict[str, list] = {}
        for row in attempts:
            grouped.setdefault(row["chat_id"], []).append(row)
        written = 0
        for chat_id, rows in grouped.items():
            if allow is not None and not await allow(chat_id):
                continue
            if self._cost is not None and await self._cost.over(
                "reflection", self._cap
            ):
                await self._audit_write(
                    "cost_rejected", chat_id=chat_id, pool="reflection"
                )
                break
            evidence = [
                f"{r['outcome']} @ {r['sent_at'].isoformat(timespec='minutes')}"
                for r in rows[-50:]
            ]
            profiles = [
                f"{p.key}: {p.value}"
                for p in (await self._memory.profiles_for_chat(chat_id))[:20]
            ]
            if self._cost is not None:
                await self._cost.add("reflection", chat_id=chat_id)
            try:
                prompt = batch_prompt(
                    self._persona,
                    chat_id,
                    evidence,
                    profiles,
                    hit_rate([str(r["outcome"]) for r in rows]),
                )
                raw = await self._reflector.analyze(prompt)
                await self._charge(getattr(raw, "tokens", 0), chat_id)
                lessons = parse_lessons(raw)
            except LessonError as exc:
                await self._decisions.write(
                    chat_id,
                    kind="reflection_error",
                    payload={"error": type(exc).__name__},
                )
                await self._audit_write(
                    "reflection_error",
                    chat_id=chat_id,
                    error_type=type(exc).__name__,
                )
                continue
            except Exception as exc:
                await self._decisions.write(
                    chat_id,
                    kind="reflection_error",
                    payload={"error": type(exc).__name__},
                )
                await self._audit_write(
                    "reflection_error",
                    chat_id=chat_id,
                    error_type=type(exc).__name__,
                )
                continue
            judged = [x for x in lessons if x.kind != "offset"]
            allowed = iter(await self._judge(chat_id, judged, profiles, evidence))
            for lesson in lessons:
                if lesson.kind != "offset" and not next(allowed):
                    continue
                await self._commit(chat_id, lesson, rows[-1]["round_id"])
                written += 1
            await self._drive.mark_reflected([r["id"] for r in rows])
        await self._drive.set_last_run(now)
        return written
