from datetime import UTC, datetime, timedelta

import pytest

from dxkuma_agent.memory.affect import AffectState, FastRates
from dxkuma_agent.storage.affect import SqlAffect
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.presence import SqlPresence

R = FastRates(
    k_valence_positive=0.1, k_valence_negative=0.05, k_energy=0.2, k_dominance=0.1
)


@pytest.fixture
async def pres(db: Database) -> SqlPresence:
    return SqlPresence(db)


async def test_touch_and_last_activity(pres: SqlPresence) -> None:
    assert await pres.last_activity("c") is None
    t1 = datetime(2026, 1, 1, tzinfo=UTC)
    t2 = t1 + timedelta(seconds=30)
    await pres.touch("c", now=t1)
    assert await pres.last_activity("c") == t1
    await pres.touch("c", now=t2)
    assert await pres.last_activity("c") == t2


async def test_unlock_starts_zero_and_rises(pres: SqlPresence) -> None:
    assert await pres.unlock("c") == 0.0
    first = await pres.bump_unlock("c", events=1)
    assert first == await pres.unlock("c")
    second = await pres.bump_unlock("c", events=1, facts=1, senders=1)
    assert second > first


async def test_budget_consumes_then_blocks(pres: SqlPresence) -> None:
    assert await pres.consume_budget("c", capacity=2, rate=0)
    assert await pres.consume_budget("c", capacity=2, rate=0)
    assert not await pres.consume_budget("c", capacity=2, rate=0)


async def test_drain_budget(pres: SqlPresence) -> None:
    await pres.consume_budget("c", capacity=3, rate=0)
    await pres.drain_budget("c")
    assert not await pres.consume_budget("c", capacity=3, rate=0)


async def test_budget_pools_are_independent(pres: SqlPresence) -> None:
    assert await pres.consume_budget("c", capacity=2, rate=0, pool="interrupt")
    assert await pres.consume_budget("c", capacity=2, rate=0)
    assert await pres.consume_budget("c", capacity=2, rate=0, pool="interrupt")
    assert not await pres.consume_budget("c", capacity=2, rate=0, pool="interrupt")
    assert await pres.consume_budget("c", capacity=2, rate=0)
    assert not await pres.consume_budget("c", capacity=2, rate=0)
    await pres.drain_budget("c", pool="interrupt")
    assert not await pres.consume_budget("c", capacity=2, rate=0, pool="interrupt")
    assert await pres.consume_budget("c", capacity=2, rate=0, pool="default") is False


async def test_unanswered_scan_and_advance(pres: SqlPresence) -> None:
    now = datetime(2026, 1, 1, 12, tzinfo=UTC)
    await pres.add_unanswered("c", "old", sent_at=now - timedelta(minutes=31))
    await pres.add_unanswered("c", "fresh", sent_at=now - timedelta(minutes=5))
    due = await pres.scan_unanswered(now)
    assert [r["message_id"] for r in due] == ["old"]
    await pres.advance_unanswered(due[0]["id"], 1)
    assert (await pres.unanswered("c"))[0]["stage"] == 1
    await pres.clear_unanswered("c")
    assert await pres.unanswered("c") == []


async def test_private_polarity_writes_user_slow(db: Database) -> None:
    affect = SqlAffect(db)
    st = await affect.apply_polarity(
        "onebot11:private:u1", polarity=0.8, speaker_id="u1", label="praise", rates=R
    )
    assert st.valence > 0
    async with db.session() as s:
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import affect_slow

        row = (
            (
                await s.execute(
                    select(affect_slow).where(affect_slow.c.subject_kind == "user")
                )
            )
            .mappings()
            .first()
        )
    assert row is not None and row["subject_id"] == "u1" and row["valence"] > 0


async def test_group_polarity_chat_slow_and_speaker(db: Database) -> None:
    affect = SqlAffect(db)
    await affect.apply_polarity(
        "onebot11:group:g1", polarity=0.5, speaker_id="u1", label="joke", rates=R
    )
    async with db.session() as s:
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import affect_slow

        kinds = {
            (r["subject_kind"], r["subject_id"])
            for r in (await s.execute(select(affect_slow))).mappings()
        }
    assert ("group", "onebot11:group:g1") in kinds
    assert ("user", "u1") in kinds


async def test_repeat_dampens(db: Database) -> None:
    affect = SqlAffect(db)
    now = datetime.now(UTC)
    first = await affect.apply_polarity(
        "p:c", polarity=1.0, speaker_id="u", label="x", now=now, rates=R
    )
    second = await affect.apply_polarity(
        "p:c", polarity=1.0, speaker_id="u", label="x", now=now, rates=R
    )
    assert second.valence - first.valence < first.valence


async def test_escalation_and_circadian(pres: SqlPresence, db: Database) -> None:
    affect = SqlAffect(db)
    await affect.apply_escalation("p:c", dv=-0.2, de=-0.2, rates=R)
    late = await affect.effective_fast(
        "p:c", now=datetime(2026, 1, 1, 3, tzinfo=UTC), start_hour=0, end_hour=6
    )
    noon = await affect.effective_fast(
        "p:c", now=datetime(2026, 1, 1, 12, tzinfo=UTC), start_hour=0, end_hour=6
    )
    assert late.energy < noon.energy
    assert isinstance(late, AffectState)


async def test_empty_speaker_private_polarity_falls_back_to_native_user(
    db: Database,
) -> None:
    from sqlalchemy import select

    from dxkuma_agent.storage.tables import affect_slow

    affect = SqlAffect(db)
    await affect.apply_polarity(
        "onebot11:private:u1", polarity=0.8, speaker_id="", label="praise", rates=R
    )
    async with db.session() as s:
        rows = (
            (
                await s.execute(
                    select(affect_slow).where(affect_slow.c.subject_kind == "user")
                )
            )
            .mappings()
            .all()
        )
    assert [row["subject_id"] for row in rows] == ["u1"]
