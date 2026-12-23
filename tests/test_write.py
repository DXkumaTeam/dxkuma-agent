from datetime import UTC, datetime

from sqlalchemy import select

from dxkuma_agent.memory.commit import (
    AliasEntry,
    CommitPayload,
    EventEntry,
    FactEntry,
    IntentEntry,
    KnowledgeEntry,
    RelationEntry,
    Sensitivity,
)
from dxkuma_agent.memory.write import write_commit
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import (
    alias as alias_t,
)
from dxkuma_agent.storage.tables import (
    event as event_t,
)
from dxkuma_agent.storage.tables import (
    fact as fact_t,
)
from dxkuma_agent.storage.tables import (
    intent as intent_t,
)
from dxkuma_agent.storage.tables import (
    knowledge as knowledge_t,
)
from dxkuma_agent.storage.tables import (
    relation as relation_t,
)


async def test_event_appends_resolved_participant(db: Database) -> None:
    rep = await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["u1"],
                    description="d",
                    occurred_at=datetime.now(UTC),
                    resolved_subjects=["u2"],
                )
            ]
        ),
        "c",
    )
    assert rep.events == 1
    async with db.session() as s:
        row = (await s.execute(select(event_t))).mappings().one()
    assert row["participants"] == ["u1", "u2"]


async def test_event_merges_multiple_resolved_subjects(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["u1"],
                    description="d",
                    occurred_at=datetime.now(UTC),
                    resolved_subjects=["u2", "u3"],
                )
            ]
        ),
        "c",
    )
    async with db.session() as s:
        row = (await s.execute(select(event_t))).mappings().one()
    assert row["participants"] == ["u1", "u2", "u3"]


async def test_event_stores_reference(db: Database) -> None:
    rep = await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["u1"],
                    description="续上次",
                    occurred_at=datetime.now(UTC),
                    event_id="e0",
                )
            ]
        ),
        "c",
    )
    assert rep.events == 1
    async with db.session() as s:
        row = (await s.execute(select(event_t))).mappings().one()
    assert row["event_id"] == "e0"


async def test_event_resolved_only_and_dropped(db: Database) -> None:
    rep = await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=[],
                    description="d",
                    occurred_at=datetime.now(UTC),
                    resolved_subjects=["u1"],
                ),
                EventEntry(
                    participants=[],
                    description="x",
                    occurred_at=datetime.now(UTC),
                ),
            ]
        ),
        "c",
    )
    assert (rep.events, rep.dropped) == (2, 0)


async def test_fact_upsert_last_wins(db: Database) -> None:
    await write_commit(
        db, CommitPayload(facts=[FactEntry(user_id="u", key="k", value="a")]), "c"
    )
    await write_commit(
        db,
        CommitPayload(
            facts=[
                FactEntry(
                    user_id="u",
                    key="k",
                    value="b",
                    importance=8,
                    sensitivity=Sensitivity.SENSITIVE,
                )
            ]
        ),
        "c2",
    )
    async with db.session() as s:
        rows = (await s.execute(select(fact_t))).mappings().all()
    assert len(rows) == 1
    assert rows[0]["value"] == "b"
    assert rows[0]["importance"] == 8
    assert rows[0]["source_ctx"] == "c2"


async def test_fact_resolved_subject_fallback(db: Database) -> None:
    rep = await write_commit(
        db,
        CommitPayload(
            facts=[FactEntry(user_id=None, resolved_subject="u1", key="k", value="v")]
        ),
        "c",
    )
    assert rep.facts == 1


async def test_relation_resolved_and_normalized(db: Database) -> None:
    rep = await write_commit(
        db,
        CommitPayload(
            relations=[
                RelationEntry(user_a_id="b", resolved_subject_b="a"),
                RelationEntry(user_a_id="a", user_b_id="a"),
            ]
        ),
        "c",
    )
    assert (rep.relations, rep.dropped) == (1, 1)
    async with db.session() as s:
        row = (await s.execute(select(relation_t))).mappings().one()
    assert (row["user_a"], row["user_b"]) == ("a", "b")


async def test_knowledge_merge(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            knowledge=[
                KnowledgeEntry(
                    chat_id="c",
                    trigger_keywords=["词", "梗"],
                    content="旧",
                    importance=5,
                    sensitivity=Sensitivity.SENSITIVE,
                )
            ]
        ),
        "c",
    )
    rep = await write_commit(
        db,
        CommitPayload(
            knowledge=[
                KnowledgeEntry(
                    chat_id="c",
                    trigger_keywords=["梗", "新"],
                    content="新",
                    importance=8,
                )
            ]
        ),
        "c",
    )
    assert rep.knowledge == 1
    async with db.session() as s:
        rows = (await s.execute(select(knowledge_t))).mappings().all()
    assert len(rows) == 1
    assert rows[0]["trigger_keywords"] == ["新", "梗", "词"]
    assert rows[0]["canonical_meaning"] == "新"
    assert rows[0]["importance"] == 8
    assert rows[0]["sensitivity"] == "sensitive"


async def test_knowledge_disjoint_inserts(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            knowledge=[
                KnowledgeEntry(chat_id="c", trigger_keywords=["甲"], content="1")
            ]
        ),
        "c",
    )
    await write_commit(
        db,
        CommitPayload(
            knowledge=[
                KnowledgeEntry(chat_id="c", trigger_keywords=["乙"], content="2")
            ]
        ),
        "c",
    )
    async with db.session() as s:
        assert len((await s.execute(select(knowledge_t))).all()) == 2


async def test_alias_idempotent_and_intent(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            aliases=[AliasEntry(alias="小甲", user_id="u1")],
            intents=[IntentEntry(chat_id="c", content="提醒")],
        ),
        "c",
    )
    await write_commit(
        db,
        CommitPayload(
            aliases=[AliasEntry(alias="小甲", user_id="u1")],
            intents=[IntentEntry(chat_id="c", content="再提醒")],
        ),
        "c",
    )
    async with db.session() as s:
        assert len((await s.execute(select(alias_t))).all()) == 1
        assert len((await s.execute(select(intent_t))).all()) == 2


async def test_relation_category_forces_sensitive(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            relations=[
                RelationEntry(user_a_id="a", user_b_id="b", category="感情"),
                RelationEntry(
                    user_a_id="a",
                    user_b_id="c",
                    sensitivity=Sensitivity.SENSITIVE,
                    knowing=False,
                ),
            ]
        ),
        "c",
    )
    async with db.session() as s:
        rows = (await s.execute(select(relation_t))).mappings().all()
    by_b = {r["user_b"]: r for r in rows}
    assert by_b["b"]["sensitivity"] == "sensitive"
    assert by_b["b"]["sensitive_category"] == "感情"
    assert by_b["c"]["sensitivity"] == "sensitive"
    assert by_b["c"]["knowing"] is False


async def test_fact_category_forces_sensitive(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            facts=[FactEntry(user_id="a", key="血型", value="O", category="医疗")]
        ),
        "c",
    )
    async with db.session() as s:
        row = (await s.execute(select(fact_t))).mappings().one()
    assert row["sensitivity"] == "sensitive"
    assert row["sensitive_category"] == "医疗"


async def test_event_category_forces_sensitive(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            events=[
                EventEntry(
                    participants=["a"],
                    description="住院",
                    occurred_at=datetime.now(UTC),
                    category="医疗",
                )
            ]
        ),
        "c",
    )
    async with db.session() as s:
        row = (await s.execute(select(event_t))).mappings().one()
    assert row["sensitivity"] == "sensitive"
    assert row["sensitive_category"] == "医疗"


async def test_knowledge_category_forces_sensitive(db: Database) -> None:
    await write_commit(
        db,
        CommitPayload(
            knowledge=[
                KnowledgeEntry(
                    chat_id="c",
                    trigger_keywords=["体检"],
                    content="每年三月体检",
                    category="医疗",
                )
            ]
        ),
        "c",
    )
    async with db.session() as s:
        row = (await s.execute(select(knowledge_t))).mappings().one()
    assert row["sensitivity"] == "sensitive"
    assert row["sensitive_category"] == "医疗"


async def test_synthetic_empty_senders_use_private_target_for_polarity(
    db: Database,
) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import affect_slow

    await write_commit(
        db,
        CommitPayload(interaction_polarity=0.5),
        "test:private:123",
        senders=[("", "")],
    )
    async with db.session() as s:
        rows = (await s.execute(select(affect_slow))).mappings().all()
    subjects = {
        (row["subject_kind"], row["subject_id"])
        for row in rows
        if row["subject_kind"] == "user"
    }
    assert ("user", "123") in subjects
    assert ("user", "test:private:123") not in subjects
