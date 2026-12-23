from collections.abc import AsyncGenerator
from datetime import UTC, datetime

import pytest

from dxkuma_agent.ops.audit_view import render, render_jsonl
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.engine import Database


def test_render_empty_and_payload() -> None:
    assert render([]) == "还没有审计记录。"
    text = render(
        [
            {
                "ts": datetime(2026, 1, 1, tzinfo=UTC),
                "kind": "commit",
                "payload": {"round_id": "r", "entries": 2, "chat_id": "g:1"},
            }
        ]
    )
    assert "commit" in text and "entries" in text and "[g:1]" in text


def test_render_jsonl() -> None:
    text = render_jsonl(
        [
            {
                "ts": datetime(2026, 1, 1, tzinfo=UTC),
                "kind": "commit",
                "payload": {"chat_id": "g:1"},
            }
        ]
    )
    assert text.endswith("\n") and '"kind": "commit"' in text


@pytest.fixture
async def audit() -> AsyncGenerator[SqlAudit]:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    yield SqlAudit(db)
    await db.dispose()


async def test_recent_is_desc_and_limited(audit: SqlAudit) -> None:
    for i in range(5):
        await audit.write("k", i=i)
    rows = await audit.recent(3)
    assert len(rows) == 3
    assert rows[0]["payload"]["i"] == 4


async def test_recent_filters(audit: SqlAudit) -> None:
    await audit.write("k", chat_id="a")
    await audit.write("k", chat_id="b")
    await audit.write("other", chat_id="a")
    assert len(await audit.recent(10, chat_id="a")) == 2
    assert len(await audit.recent(10, kind="other")) == 1
    rows = await audit.recent(10, chat_id="a", kind="k")
    assert len(rows) == 1 and rows[0]["payload"]["chat_id"] == "a"


async def test_audit_chat_column_matches_query_and_forget_cleanup(
    audit: SqlAudit,
) -> None:
    from dxkuma_agent.storage.cleanup import forget_chat

    class Vec:
        async def delete(self, collection: str, id: str) -> None: ...

    await audit.write("k", chat_id="c1")
    async with audit._db.session() as s:
        from sqlalchemy import select

        from dxkuma_agent.storage.tables import audit as audit_t

        row = (await s.execute(select(audit_t.c.chat_id))).scalar_one()
    assert row == "c1"
    assert len(await audit.recent(10, chat_id="c1")) == 1
    counts = await forget_chat(audit._db, Vec(), "c1")
    assert counts["audit"] == 1
    assert await audit.recent(10, chat_id="c1") == []
