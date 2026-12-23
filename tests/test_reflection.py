import json
import re
from datetime import UTC, datetime
from typing import cast

import pytest
from sqlalchemy import select

from dxkuma_agent.memory.vectors import VectorStore
from dxkuma_agent.ops.audit import MemoryAudit
from dxkuma_agent.reflection.parse import LessonError, parse_lessons
from dxkuma_agent.runner.reflection import ReflectionLoop
from dxkuma_agent.storage.decision import SqlDecisions
from dxkuma_agent.storage.drive import SqlDrive
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.memory_read import SqlMemory
from dxkuma_agent.storage.offset import SqlOffset
from dxkuma_agent.storage.skills import SqlSkills
from dxkuma_agent.storage.tables import decision, fact, skill


def test_parse_lessons_filters_invalid() -> None:
    raw = json.dumps(
        {
            "lessons": [
                {"kind": "profile", "key": "称呼", "value": "老猫"},
                {"kind": "profile", "key": "", "value": "x"},
                {"kind": "skill", "name": "少@全体", "content": "重要才用"},
                {"kind": "offset", "delta": "0.02"},
                {"kind": "offset", "delta": "x"},
                {"kind": "other"},
            ]
        }
    )
    lessons = parse_lessons(f"```json\n{raw}\n```")
    assert [x.kind for x in lessons] == ["profile", "skill", "offset"]
    assert lessons[2].delta == pytest.approx(0.02)


def test_parse_rejects_garbage() -> None:
    with pytest.raises(LessonError):
        parse_lessons("not json")


class FakeReflector:
    def __init__(
        self,
        lessons,
        conflict=False,
        fail_judge=False,
        fail_analyze=False,
        fabricated=(),
    ):
        self.lessons = lessons
        self.veto = 0 if conflict else None
        self.fabricated = set(fabricated)
        self.fail_judge = fail_judge
        self.fail_analyze = fail_analyze
        self.prompts = []
        self.judged = []

    async def analyze(self, prompt: str) -> str:
        self.prompts.append(prompt)
        if self.fail_analyze:
            raise RuntimeError("down")
        return json.dumps({"lessons": self.lessons})

    async def judge(self, prompt: str) -> str:
        self.judged.append(prompt)
        if self.fail_judge:
            raise RuntimeError("down")
        found = re.search(r"候选数：(\d+)", prompt)
        assert found is not None
        count = int(found.group(1))
        rows = [
            {
                "index": i,
                "conflict": i == self.veto,
                "fabricated": i in self.fabricated,
                "reason": "r",
            }
            for i in range(count)
        ]
        return json.dumps({"verdicts": rows})


@pytest.fixture
async def env():
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    drive = SqlDrive(db)
    aid = await drive.add_attempt("c", "r1", now=datetime.now(UTC))
    await drive.mark(aid, "fell_flat")
    offsets = SqlOffset(db)
    yield db, drive, offsets
    await db.dispose()


def build(
    env, reflector, audit=None, cost=None, cap=0
) -> tuple[ReflectionLoop, SqlDecisions]:
    db, drive, offsets = env
    dec = SqlDecisions(db)
    loop = ReflectionLoop(
        db,
        drive,
        SqlMemory(db, cast(VectorStore, object())),
        offsets,
        SqlSkills(db),
        dec,
        reflector=reflector,
        persona="猫娘，口癖喵",
        audit=audit,
        cost=cost,
        cap=cap,
    )
    return loop, dec


async def test_event_flow_writes_and_marks(env) -> None:
    fake = FakeReflector(
        [
            {"kind": "profile", "key": "称呼", "value": "老猫"},
            {"kind": "skill", "name": "少@", "content": "少用@"},
            {"kind": "offset", "delta": 0.1},
        ]
    )
    loop, _ = build(env, fake)
    assert await loop.run_once() == 3
    db, drive, offsets = env
    async with db.session() as s:
        assert (await s.execute(select(fact.c.value))).scalar_one() == "老猫"
        assert (await s.execute(select(skill.c.name))).scalar_one() == "少@"
    assert await offsets.get("c") == pytest.approx(0.1)
    assert await drive.unreflected() == []
    assert len(fake.judged) == 1 and "候选数：2" in fake.judged[0]
    assert "offset" not in fake.judged[0]


async def test_conflict_vetoes_and_offset_still_lands(env) -> None:
    loop, _dec = build(
        env,
        FakeReflector(
            [
                {"kind": "profile", "key": "称呼", "value": "老猫"},
                {"kind": "offset", "delta": 0.1},
            ],
            conflict=True,
        ),
    )
    assert await loop.run_once() == 1
    db, _, offsets = env
    async with db.session() as s:
        rows = [dict(r) for r in (await s.execute(select(decision))).mappings()]
    assert rows[0]["kind"] == "drift_veto" and "conflict" not in rows[0]["payload"]
    assert await offsets.get("c") == pytest.approx(0.1)


async def test_veto_does_not_spill_to_other_candidates(env) -> None:
    loop, _dec = build(
        env,
        FakeReflector(
            [
                {"kind": "profile", "key": "称呼", "value": "老猫"},
                {"kind": "profile", "key": "年龄", "value": "3岁"},
            ],
            fabricated={1},
        ),
    )
    assert await loop.run_once() == 1
    db, _, _ = env
    async with db.session() as s:
        rows = [dict(r) for r in (await s.execute(select(decision))).mappings()]
    assert len(rows) == 1 and rows[0]["payload"]["name"] == "年龄"


async def test_offset_alone_skips_judge(env) -> None:
    fake = FakeReflector([{"kind": "offset", "delta": 0.1}])
    loop, _ = build(env, fake)
    assert await loop.run_once() == 1
    assert fake.judged == []
    _, _, offsets = env
    assert await offsets.get("c") == pytest.approx(0.1)


async def test_judge_failure_is_fail_closed(env) -> None:
    loop, _dec = build(
        env,
        FakeReflector(
            [
                {"kind": "profile", "key": "称呼", "value": "老猫"},
                {"kind": "offset", "delta": 0.1},
            ],
            fail_judge=True,
        ),
    )
    assert await loop.run_once() == 1
    db, _, offsets = env
    async with db.session() as s:
        row = (await s.execute(select(decision))).mappings().one()
    assert row["payload"]["judge_failed"] is True
    assert await offsets.get("c") == pytest.approx(0.1)


async def test_analyze_failure_keeps_attempts(env) -> None:
    audit = MemoryAudit()
    loop, _dec = build(env, FakeReflector([], fail_analyze=True), audit)
    assert await loop.run_once() == 0
    db, drive, _ = env
    async with db.session() as s:
        kinds = [r["kind"] for r in (await s.execute(select(decision))).mappings()]
    assert kinds == ["reflection_error"]
    assert audit.rows[0]["kind"] == "reflection_error"
    assert len(await drive.unreflected()) == 1


async def test_veto_and_judge_failure_exported_to_audit(env) -> None:
    audit = MemoryAudit()
    lesson = [{"kind": "profile", "key": "称呼", "value": "老猫"}]
    loop, _dec = build(env, FakeReflector(lesson, conflict=True), audit)
    await loop.run_once()
    assert audit.rows[0]["kind"] == "drift_veto"
    assert audit.rows[0]["judge_failed"] is False

    audit.rows.clear()
    _db, drive, _ = env
    aid = await drive.add_attempt("c", "r2", now=datetime.now(UTC))
    await drive.mark(aid, "fell_flat")
    loop, _dec = build(env, FakeReflector(lesson, fail_judge=True), audit)
    await loop.run_once()
    assert audit.rows[0]["kind"] == "drift_veto"
    assert audit.rows[0]["judge_failed"] is True


async def test_cost_cap_skips_run(env) -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db, _drive, _ = env
    cost = SqlCost(db)
    await cost.add("reflection")
    audit = MemoryAudit()
    loop, _ = build(env, FakeReflector([]), audit, cost=cost, cap=1)
    assert await loop.run_once() == 0
    assert audit.rows[0]["kind"] == "cost_rejected"
    assert await cost.used("reflection") == 1


async def test_reflection_cap_enforced_per_chat(env) -> None:
    from dxkuma_agent.storage.cost import SqlCost

    db, drive, _ = env
    for chat_id, round_id in (("c2", "r2"), ("c3", "r3")):
        aid = await drive.add_attempt(chat_id, round_id, now=datetime.now(UTC))
        await drive.mark(aid, "fell_flat")
    cost = SqlCost(db)
    fake = FakeReflector([])
    loop, _ = build(env, fake, cost=cost, cap=1)
    assert await loop.run_once() == 0
    assert len(fake.prompts) == 1
    assert await cost.used("reflection") == 1
