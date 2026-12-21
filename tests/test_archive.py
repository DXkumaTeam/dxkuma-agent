from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from dxkuma_agent.storage.archive import (
    ArchiveEntry,
    get_archive_entries,
    visible,
    write_archive,
)
from dxkuma_agent.storage.cleanup import cleanup, forget_chat
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import (
    alias as alias_t,
)
from dxkuma_agent.storage.tables import (
    archive as archive_t,
)
from dxkuma_agent.storage.tables import (
    archive_hold as hold_t,
)
from dxkuma_agent.storage.tables import (
    audit as audit_t,
)
from dxkuma_agent.storage.tables import (
    callback as callback_t,
)
from dxkuma_agent.storage.tables import (
    job_completion as completion_t,
)
from dxkuma_agent.storage.tables import (
    round as round_t,
)
from dxkuma_agent.storage.tables import (
    sent as sent_t,
)


class Emb:
    async def embed(self, texts):
        return [[1.0] for _ in texts]


class Vecs:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, dict]] = []
        self.deleted: list[tuple[str, str]] = []

    async def ensure_collections(self) -> None:
        pass

    async def upsert(self, collection, id, vector, payload) -> None:
        self.rows.append((collection, id, payload))

    async def search(self, collection, vector, *, limit=10) -> list:
        return []

    async def delete(self, collection, id) -> None:
        self.deleted.append((collection, id))


def entry(
    text: str, chat_id: str = "p:1", role: str = "user", sender: str | None = "u1"
):
    return ArchiveEntry(
        chat_id=chat_id,
        role=role,
        content=text,
        occurred_at=datetime.now(UTC),
        sender_id=sender,
    )


async def test_write_one_point_per_entry(db: Database) -> None:
    vecs = Vecs()
    n = await write_archive(db, [entry("a"), entry("b")], vectors=vecs, embedder=Emb())
    assert n == 2
    assert len(vecs.rows) == 2
    assert vecs.rows[0][0] == "checkpoint"
    assert "sensitive" not in vecs.rows[0][2]
    async with db.session() as s:
        rows = (await s.execute(select(archive_t))).all()
    assert len(rows) == 2


async def test_archive_pagination(db: Database) -> None:
    await write_archive(db, [entry(f"m{i}") for i in range(5)])
    seen: list[str] = []
    after = None
    while True:
        page = await get_archive_entries(db, "p:1", after=after, limit=2)
        if not page:
            break
        assert len(page) <= 2
        seen.extend(r["content"] for r in page)
        after = page[-1]["id"]
    assert sorted(seen) == [f"m{i}" for i in range(5)]


def test_archive_visibility() -> None:
    e = entry("x")
    assert visible(e, "p:1", None)
    assert visible(e, "g:2", "u1")
    assert not visible(e, "g:2", "u9")


async def test_forget_removes_short_keeps_long(db: Database) -> None:
    await write_archive(db, [entry("a")], vectors=Vecs(), embedder=Emb())
    async with db.session() as s:
        await s.execute(
            sent_t.insert().values(key="k", round_id="r", chat_id="p:1", content="x")
        )
        await s.execute(
            round_t.insert().values(
                id="r", chat_id="p:1", trigger="message", state="archived"
            )
        )
        await s.execute(audit_t.insert().values(kind="x", payload={}, chat_id="p:1"))
        await s.execute(
            alias_t.insert().values(
                id="a1",
                chat_id="p:1",
                scope="user",
                scope_id="u1",
                alias="甲",
                user_id="u1",
            )
        )
        await s.execute(hold_t.update().values(version="v1"))
    vecs = Vecs()
    counts = await forget_chat(db, vecs, "p:1")
    assert counts["sent"] == 1 and counts["archive"] == 1
    async with db.session() as s:
        assert (await s.execute(select(sent_t))).all() == []
        assert (await s.execute(select(archive_t))).all() == []
        assert (await s.execute(select(hold_t))).all() == []
        assert len((await s.execute(select(alias_t))).all()) == 1
    assert vecs.deleted and vecs.deleted[0][0] == "checkpoint"


async def test_cleanup_old_only(db: Database) -> None:
    async with db.session() as s:
        await s.execute(
            audit_t.insert().values(
                kind="old", payload={}, ts=datetime.now(UTC) - timedelta(days=40)
            )
        )
        await s.execute(
            callback_t.insert().values(
                id="cb-old",
                kind="old",
                payload={},
                chat_id="p:1",
                created_at=datetime.now(UTC) - timedelta(days=40),
            )
        )
        await s.execute(audit_t.insert().values(kind="new", payload={}))
    removed = await cleanup(db, Vecs(), days=30)
    assert removed == 2
    async with db.session() as s:
        rows = (await s.execute(select(audit_t.c.kind))).all()
        callbacks = (await s.execute(select(callback_t.c.id))).all()
    assert [r[0] for r in rows] == ["new"]
    assert callbacks == []


async def test_forget_removes_job_completion(db: Database) -> None:
    async with db.session() as s:
        for job_id, chat_id in (("j1", "p:1"), ("j2", "p:2")):
            await s.execute(
                completion_t.insert().values(
                    job_id=job_id, chat_id=chat_id, outcome="sent"
                )
            )
    counts = await forget_chat(db, Vecs(), "p:1")
    assert counts["job_completion"] == 1
    async with db.session() as s:
        left = (await s.execute(select(completion_t.c.job_id))).all()
    assert [r[0] for r in left] == ["j2"]


async def test_cleanup_removes_old_job_completion(db: Database) -> None:
    old = datetime.now(UTC) - timedelta(days=40)
    async with db.session() as s:
        for job_id, created_at in (("old", old), ("new", datetime.now(UTC))):
            await s.execute(
                completion_t.insert().values(
                    job_id=job_id,
                    chat_id="p:1",
                    outcome="sent",
                    created_at=created_at,
                    updated_at=created_at,
                )
            )
    removed = await cleanup(db, Vecs(), days=30)
    assert removed == 1
    async with db.session() as s:
        left = (await s.execute(select(completion_t.c.job_id))).all()
    assert [r[0] for r in left] == ["new"]


async def test_forget_removes_pending_scheduled_job() -> None:
    from dxkuma_agent.storage.schedule import SqlSchedule

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    sch = SqlSchedule(db)
    now = datetime.now(UTC)
    await sch.schedule_linger(
        "p:1", fire_at=now - timedelta(seconds=1), payload={"n": 1}
    )
    await sch.schedule_linger(
        "p:2", fire_at=now - timedelta(seconds=1), payload={"n": 2}
    )
    try:
        counts = await forget_chat(db, Vecs(), "p:1")
        due = await sch.due(now)
        assert counts.get("scheduled_job") == 1
        assert [row["chat_id"] for row in due] == ["p:2"]
    finally:
        await db.dispose()


async def test_cleanup_removes_terminal_scheduled_jobs() -> None:
    from dxkuma_agent.storage.tables import scheduled_job as job_t

    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    async with db.session() as s:
        for job_id, state, created in (
            ("old-done", "done", old),
            ("old-cancel", "cancelled", old),
            ("old-pending", "pending", old),
            ("new-done", "done", now),
        ):
            await s.execute(
                job_t.insert().values(
                    id=job_id,
                    kind="linger",
                    chat_id="p:1",
                    fire_at=created,
                    payload={},
                    state=state,
                    attempts=0,
                    created_at=created,
                    updated_at=created,
                )
            )
    try:
        removed = await cleanup(db, Vecs(), days=30)
        async with db.session() as s:
            left = (await s.execute(select(job_t.c.id))).all()
        assert removed == 2
        assert sorted(r[0] for r in left) == ["new-done", "old-pending"]
    finally:
        await db.dispose()


async def test_cleanup_keeps_held_rows(db: Database) -> None:
    old = datetime.now(UTC) - timedelta(days=40)
    async with db.session() as s:
        await s.execute(hold_t.insert().values(chat_id="p:1", version="v1"))
        for aid, version in (("held", "v1"), ("released", "v0")):
            await s.execute(
                archive_t.insert().values(
                    id=aid,
                    chat_id="p:1",
                    role="user",
                    content=aid,
                    occurred_at=old,
                    created_at=old,
                    hold_version=version,
                )
            )
    removed = await cleanup(db, Vecs(), days=30)
    assert removed == 1
    async with db.session() as s:
        left = (await s.execute(select(archive_t.c.id))).all()
    assert [r[0] for r in left] == ["held"]


async def test_activity_unlocks_held_rows(db: Database) -> None:
    old = datetime.now(UTC) - timedelta(days=40)
    async with db.session() as s:
        await s.execute(hold_t.insert().values(chat_id="p:1", version="v1"))
        await s.execute(
            archive_t.insert().values(
                id="held",
                chat_id="p:1",
                role="user",
                content="x",
                occurred_at=old,
                created_at=old,
                hold_version="v1",
            )
        )
    await write_archive(db, [entry("new")])
    removed = await cleanup(db, Vecs(), days=30)
    assert removed == 1
    async with db.session() as s:
        left = (await s.execute(select(archive_t.c.content))).all()
    assert [r[0] for r in left] == ["new"]


class BadEmb:
    async def embed(self, texts):
        raise RuntimeError("down")


async def test_archive_failure_threshold(db: Database) -> None:
    from sqlalchemy import select as sel

    from dxkuma_agent.storage.tables import archive_failure as fail_t

    with pytest.raises(RuntimeError):
        await write_archive(
            db, [entry("a")], vectors=Vecs(), embedder=BadEmb(), threshold=3
        )
    with pytest.raises(RuntimeError):
        await write_archive(
            db, [entry("b")], vectors=Vecs(), embedder=BadEmb(), threshold=3
        )
    assert (
        await write_archive(
            db, [entry("c")], vectors=Vecs(), embedder=BadEmb(), threshold=3
        )
        == 1
    )
    async with db.session() as s:
        assert (await s.execute(sel(fail_t))).mappings().one()["failed"] is True
    async with db.session() as s:
        assert len((await s.execute(sel(archive_t))).all()) == 3


async def test_archive_vectors_bind_to_inserted_rows(db: Database) -> None:
    vecs = Vecs()

    class Interleaving:
        async def embed(self, texts):
            async with db.session() as s:
                await s.execute(
                    archive_t.insert().values(
                        id="late",
                        chat_id="p:1",
                        role="user",
                        content="late",
                        occurred_at=datetime.now(UTC),
                        embedded=False,
                        created_at=datetime.now(UTC) + timedelta(seconds=10),
                    )
                )
            return [[1.0] for _ in texts]

    await write_archive(db, [entry("early")], vectors=vecs, embedder=Interleaving())
    async with db.session() as s:
        rows = {
            r["id"]: (r["content"], bool(r["embedded"]))
            for r in (await s.execute(select(archive_t))).mappings().all()
        }
    assert rows["late"] == ("late", False)
    early_id = next(row_id for row_id in rows if row_id != "late")
    assert rows[early_id] == ("early", True)
    assert [vid for _, vid, _ in vecs.rows] == [early_id]


async def test_write_archive_rejects_vector_count_mismatch(db: Database) -> None:
    class Short:
        async def embed(self, texts):
            return []

    with pytest.raises(ValueError):
        await write_archive(db, [entry("a")], vectors=Vecs(), embedder=Short())


async def test_forget_removes_job_recovery(db: Database) -> None:
    from sqlalchemy import text

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes

    outcomes = SqlJobOutcomes(db)
    for job_id, chat_id in (("j1", "p:1"), ("j2", "p:2")):
        assert await outcomes.mark_started(
            job_id, chat_id=chat_id, round_id=f"r-{job_id}"
        )
    counts = await forget_chat(db, Vecs(), "p:1")
    assert counts["job_recovery"] == 1
    async with db.session() as s:
        left = (
            await s.execute(text("SELECT job_id FROM job_recovery ORDER BY job_id"))
        ).all()
    assert [row[0] for row in left] == ["j2"]


async def test_cleanup_preserves_active_and_removes_old_job_recovery(
    db: Database,
) -> None:
    from sqlalchemy import text

    from dxkuma_agent.storage.job_outcomes import SqlJobOutcomes
    from dxkuma_agent.storage.tables import scheduled_job as scheduled_job_t

    now = datetime.now(UTC)
    old = now - timedelta(days=40)
    async with db.session() as s:
        await s.execute(
            scheduled_job_t.insert().values(
                id="active",
                kind="linger",
                chat_id="p:1",
                fire_at=now,
                payload={},
                state="pending",
                created_at=old,
                updated_at=old,
            )
        )
    outcomes = SqlJobOutcomes(db)
    assert await outcomes.mark_started("active", chat_id="p:1", round_id="r-active")
    assert await outcomes.mark_started("old-done", chat_id="p:2", round_id="r-old")
    async with db.session() as s:
        await s.execute(
            text("UPDATE job_recovery SET created_at = :old, updated_at = :old"),
            {"old": old},
        )
    removed = await cleanup(db, Vecs(), days=30)
    assert removed == 1
    async with db.session() as s:
        left = (
            await s.execute(text("SELECT job_id FROM job_recovery ORDER BY job_id"))
        ).all()
    assert [row[0] for row in left] == ["active"]
