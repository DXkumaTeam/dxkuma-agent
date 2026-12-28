"""第 28 轮复审的真实 PostgreSQL 回归：作用域证明门与公开来源容量。"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import json
import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import select

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.pending_history import reconcile_pending_history
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    publish_round_decision,
)
from dxkuma_agent.storage.tables import callback as callback_t
from tests.test_integration_r23 import (
    ADMIN_URL,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)
from tests.test_integration_r27 import _dims, _seed_0052, _unused_run

pytestmark = pytest.mark.integration


async def _exec(schema: str, sql: str, *params: Any) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        return list(await conn.fetch(sql, *params))
    finally:
        await conn.close()


async def _flush(db: Any, chats: list[str], *, outbox_dir: str | None = None) -> None:
    delegator_mod._UNPERSISTED_PENDING.clear()
    delegator = Delegator(
        SqlDelegate(db),
        SqlCallbacks(db),
        _unused_run,
        cost=SqlCost(db),
        outbox_dir=outbox_dir,
    )
    for chat in chats:
        await delegator.flush_pending_callbacks(chat)


async def test_postgres_unrelated_plan_conflict_cannot_authorize_paid9() -> None:
    for mixed in (False, True):
        schema = await create_schema()
        db = database_for_schema(schema)
        try:
            alembic("upgrade", "0052", schema=schema)
            cases: list[dict[str, Any]] = [
                {
                    "task": "paid9",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "legacy",
                    "proof": False,
                }
            ]
            if mixed:
                cases.append(
                    {
                        "task": "other",
                        "residual": (37, 0, 0),
                        "paid": (3, 0, 0),
                        "conflict": "plan",
                    }
                )
            await _seed_0052(schema, cases)
            alembic("upgrade", "head", schema=schema)
            if mixed:
                await reconcile_pending_history(
                    db,
                    task_id="other",
                    charge_key="base",
                    expected_revision=1,
                    operator="test",
                    reason="authorize unrelated account explicitly",
                    basis="live events with paid witness",
                    candidate="live_events",
                )
            await _flush(db, [f"chat-{case['task']}" for case in cases])
            _, paid = await _dims(db, "paid9")
            pending, _ = await _dims(db, "paid9")
            assert paid == ((9, 0, 0),)
            assert pending == ((41, 0, 0),)
            if mixed:
                other_pending, other_paid = await _dims(db, "other")
                assert other_pending == ()
                assert sum(row[0] for row in other_paid) == 40
        finally:
            await db.dispose()
            await drop_schema(schema)


async def test_postgres_normal_dim_task_stable_across_peers() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        cases = [
            {
                "task": "good73",
                "residual": (66, 12, 3),
                "paid": (7, 4, 2),
                "conflict": "legacy",
                "proof": False,
            },
            {
                "task": "other",
                "residual": (37, 0, 0),
                "paid": (3, 0, 0),
                "conflict": "plan",
            },
        ]
        await _seed_0052(schema, cases)
        alembic("upgrade", "head", schema=schema)
        await _flush(db, [f"chat-{case['task']}" for case in cases])
        pending, paid = await _dims(db, "good73")
        assert pending == ((66, 12, 3),)
        assert paid == ((7, 4, 2),)
        alembic("downgrade", "0052", schema=schema)
        alembic("upgrade", "head", schema=schema)
        await _flush(db, ["chat-good73"])
        pending, paid = await _dims(db, "good73")
        assert pending == ((66, 12, 3),)
        assert paid == ((7, 4, 2),)
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_explicit_late_category_same_amount_survives_migration() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        cases = [
            {
                "task": "trusted9",
                "residual": (33, 0, 0),
                "paid": (9, 0, 0),
                "conflict": "plan",
            },
            {
                "task": "isolated1",
                "residual": (40, 0, 0),
                "paid": (1, 0, 0),
                "conflict": "legacy",
                "proof": False,
            },
        ]
        await _seed_0052(schema, cases)
        now = datetime.now(UTC)
        late_trusted = uuid.uuid5(
            uuid.NAMESPACE_URL, "dxkuma-cost:trusted9:late:same"
        ).hex
        late_isolated = uuid.uuid5(
            uuid.NAMESPACE_URL, "dxkuma-cost:isolated1:late:same"
        ).hex
        await _exec(
            schema,
            "INSERT INTO cost (id, pool, amount, tokens, cache_read_tokens, "
            "cache_creation_tokens, task_id, chat_id, charge_key, created_at) "
            "VALUES ($1, 'delegate', 0.0, 9, 0, 0, 'trusted9', 'chat-trusted9', "
            "'late', $2), ($3, 'delegate', 0.0, 1, 0, 0, 'isolated1', "
            "'chat-isolated1', 'late', $2)",
            late_trusted,
            now - timedelta(minutes=1),
            late_isolated,
        )
        alembic("upgrade", "head", schema=schema)
        await reconcile_pending_history(
            db,
            task_id="trusted9",
            charge_key="base",
            expected_revision=1,
            operator="test",
            reason="authorize trusted legacy account with late charge",
            basis="live events with paid witness",
            candidate="live_events",
        )
        rows = await _exec(
            schema,
            "SELECT task_id, charge_key, tokens FROM cost "
            "WHERE task_id IN ('trusted9', 'isolated1') ORDER BY task_id, charge_key",
        )
        by_key = {
            (str(row["task_id"]), str(row["charge_key"])): int(row["tokens"])
            for row in rows
        }
        assert by_key == {
            ("isolated1", "base"): 1,
            ("isolated1", "late"): 1,
            ("trusted9", "base"): 9,
            ("trusted9", "late"): 9,
        }
        trusted_proof = (
            await _exec(
                schema,
                "SELECT detail FROM pending_cost_proof WHERE task_id = 'trusted9'",
            )
        )[0]["detail"]
        detail = (
            json.loads(trusted_proof)
            if isinstance(trusted_proof, str)
            else trusted_proof
        )
        assert detail["version"] == 3
        assert detail["paid"] == [9, 0, 0]
        assert len(detail["paid_cost_ids"]) == 1
        isolated_proofs = await _exec(
            schema,
            "SELECT task_id FROM pending_cost_proof WHERE task_id = 'isolated1'",
        )
        assert isolated_proofs == []
        await _flush(db, ["chat-trusted9", "chat-isolated1"])
        _, trusted_paid = await _dims(db, "trusted9")
        assert sum(row[0] for row in trusted_paid) == 42 + 9
        isolated_pending, isolated_paid = await _dims(db, "isolated1")
        assert isolated_pending == ((40, 0, 0),)
        assert sum(row[0] for row in isolated_paid) == 2
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_gate_blocks_tamper_or_missing_and_allows_new() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        names = [
            "delproof",
            "delboth",
            "delevent",
            "delall",
            "tamper",
            "appendnew",
            "category",
        ]
        cases = [
            {
                "task": task,
                "residual": (41, 0, 0),
                "paid": (1, 0, 0),
                "conflict": "plan",
            }
            for task in names
        ]
        await _seed_0052(schema, cases)
        alembic("upgrade", "head", schema=schema)
        gates = await _exec(schema, "SELECT task_id FROM pending_cost_proof_gate")
        assert gates == []
        required = await _exec(
            schema, "SELECT task_id FROM pending_cost_proof_required"
        )
        assert {str(row["task_id"]) for row in required} == set(names)
        await _exec(schema, "DELETE FROM pending_cost_proof WHERE task_id = 'delproof'")
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof WHERE task_id = 'delboth'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof_required WHERE task_id = 'delboth'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof WHERE task_id = 'delevent'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_event WHERE task_id = 'delevent'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof WHERE task_id = 'delall'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof_required WHERE task_id = 'delall'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_event WHERE task_id = 'delall'",
        )
        await _exec(
            schema,
            "UPDATE pending_cost_proof SET detail = "
            "jsonb_set(jsonb_set(detail::jsonb, '{charge_total}', '[999,0,0]'), "
            "'{baseline}', '[1000,0,0]') WHERE task_id = 'tamper'",
        )
        await _exec(
            schema, "DELETE FROM pending_cost_proof WHERE task_id = 'appendnew'"
        )
        await _exec(
            schema,
            "UPDATE cost SET charge_key = 'late' WHERE task_id = 'category' "
            "AND charge_key = 'base'",
        )
        delegator_mod._UNPERSISTED_PENDING.clear()
        stored = SqlDelegate(db)
        added = await stored.add_pending_cost(
            "appendnew",
            tokens=4,
            chat_id="chat-appendnew",
            cost_key="base",
            event_key="new-4",
            incurred_at=datetime.now(UTC),
        )
        assert added
        await _flush(db, [f"chat-{name}" for name in names])
        for name in ("delproof", "delboth", "delevent", "delall", "tamper", "category"):
            pending, paid = await _dims(db, name)
            assert pending == ((41, 0, 0),), name
            assert sum(row[0] for row in paid) == 1, name
        pending, paid = await _dims(db, "appendnew")
        assert pending == ((41, 0, 0),)
        assert sum(row[0] for row in paid) == 5
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_gate_is_consumed_then_late_runtime_event_settles() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "one",
                    "residual": (41, 0, 0),
                    "paid": (1, 0, 0),
                    "conflict": "plan",
                }
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await reconcile_pending_history(
            db,
            task_id="one",
            charge_key="base",
            expected_revision=1,
            operator="test",
            reason="authorize legacy account before runtime event",
            basis="live events with paid witness",
            candidate="live_events",
        )
        await _flush(db, ["chat-one"])
        pending, paid = await _dims(db, "one")
        assert pending == ()
        assert sum(row[0] for row in paid) == 42
        gates = await _exec(schema, "SELECT task_id FROM pending_cost_proof_gate")
        assert gates == []
        proofs = await _exec(schema, "SELECT task_id FROM pending_cost_proof")
        assert proofs == []
        assert await SqlDelegate(db).add_pending_cost(
            "one",
            tokens=4,
            chat_id="chat-one",
            cost_key="base",
            event_key="late-4",
            incurred_at=datetime.now(UTC),
        )
        await _flush(db, ["chat-one"])
        pending, paid = await _dims(db, "one")
        assert pending == ()
        assert sum(row[0] for row in paid) == 46
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_kept_ephemeral_callback_reapplies_capacity() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        callbacks = SqlCallbacks(db)
        chat = "onebot12:private:keptcap"
        legal = await callbacks.add_capped(
            chat, content="legal", max_pending=1, source="task_completion"
        )
        assert legal is not None
        await publish_round_decision(db, "r-kept", chat, DECISION_PENDING)
        hidden = await callbacks.add_capped(
            chat,
            content="hidden",
            max_pending=1,
            source="task_completion",
            origin_round_id="r-kept",
        )
        assert hidden is not None
        await publish_round_decision(db, "r-kept", chat, DECISION_KEPT)
        async with db.session() as session:
            rows = (
                await session.execute(
                    select(callback_t.c.id, callback_t.c.state).where(
                        callback_t.c.chat_id == chat
                    )
                )
            ).all()
        states = {str(row.id): str(row.state) for row in rows}
        assert states[legal] == "cancelled"
        assert states[hidden] == "pending"
        due = await callbacks.due(datetime.now(UTC) + timedelta(seconds=1))
        assert [row["id"] for row in due] == [hidden]

        chat2 = "onebot12:private:keptpriority"
        completion = await callbacks.add_capped(
            chat2, content="completion", max_pending=1, source="task_completion"
        )
        assert completion is not None
        await publish_round_decision(db, "r-keep2", chat2, DECISION_PENDING)
        reminder = await callbacks.add_capped(
            chat2,
            content="reminder",
            max_pending=1,
            source="reminder",
            origin_round_id="r-keep2",
        )
        assert reminder is not None
        await publish_round_decision(db, "r-keep2", chat2, DECISION_KEPT)
        due2 = await callbacks.due(datetime.now(UTC) + timedelta(seconds=1))
        assert [row["id"] for row in due2 if row["chat_id"] == chat2] == [completion]
    finally:
        await db.dispose()
        await drop_schema(schema)


def _old_payload(chat: str, task_id: str, tokens: int, at: datetime) -> bytes:
    payload = {
        "task_id": task_id,
        "chat_id": chat,
        "charge_key": "base",
        "fallback_at": at.isoformat(),
        "events": [
            {
                "event_key": "a" if tokens == 9 else "b",
                "tokens": tokens,
                "cache_read": 0,
                "cache_creation": 0,
                "incurred_at": at.isoformat(),
                "conflicted": False,
            }
        ],
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")


def _write_old(
    outbox: Path, chat: str, task_id: str, tokens: int, at: datetime
) -> Path:
    raw = _old_payload(chat, task_id, tokens, at)
    base = outbox / f"{task_id}.json"
    if base.exists() and base.read_bytes() != raw:
        digest = hashlib.sha256(raw).hexdigest()[:32]
        target = outbox / f"{task_id}.base.{digest}.json"
    else:
        target = base
    tmp = target.with_name(f".{target.name}.{uuid.uuid4().hex}.tmp")
    tmp.write_bytes(raw)
    os.replace(tmp, target)
    return target


async def test_postgres_two_rename_failures_do_not_delete_reused_legacy_outbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    out = tmp_path / "outbox"
    try:
        alembic("upgrade", "head", schema=schema)
        store = SqlDelegate(db)
        chat = "chat-outbox-race"
        task_id = await store.create(chat, "base")
        await store.finish(task_id, state="done", result="ok")
        out.mkdir(parents=True)
        now = datetime.now(UTC)
        base = out / f"{task_id}.json"
        _write_old(out, chat, task_id, 9, now)
        real_replace = os.replace
        failures = 0
        entered = False

        def flush_b() -> None:
            db_b = database_for_schema(schema)

            async def run() -> None:
                delegator_mod._UNPERSISTED_PENDING.clear()
                b = Delegator(
                    SqlDelegate(db_b),
                    SqlCallbacks(db_b),
                    _unused_run,
                    cost=SqlCost(db_b),
                    outbox_dir=str(out),
                )
                await b.flush_pending_callbacks(chat)
                await db_b.dispose()

            asyncio.run(run())

        def fail_two(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal failures, entered
            source, target = Path(src), Path(dst)
            if (
                source == base
                and (
                    ".claimed." in target.name
                    or target.name.startswith(f"{task_id}.base.")
                )
                and failures < 2
            ):
                failures += 1
                assert source.read_bytes()
                raise PermissionError("injected; old path remains readable")
            if (
                source == base
                and ".cleanup." in target.name
                and failures >= 2
                and not entered
            ):
                entered = True
                # B 第一轮清掉内容寻址快照，第二轮认领并清掉旧名；旧 writer
                # 随后把新 4 写回旧名，A 的独占清理不能删掉这份新载体。
                os.replace = real_replace
                with concurrent.futures.ThreadPoolExecutor(1) as pool:
                    pool.submit(flush_b).result(60)
                    pool.submit(flush_b).result(60)
                target4 = _write_old(out, chat, task_id, 4, now + timedelta(seconds=1))
                assert target4 == base
                assert base.exists()
            return real_replace(src, dst, *args, **kwargs)

        monkeypatch.setattr(os, "replace", fail_two)
        delegator_mod._UNPERSISTED_PENDING.clear()
        first = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(out),
        )
        await first.flush_pending_callbacks(chat)
        assert failures == 2
        assert entered
        assert not base.exists()
        assert list(out.glob("*.json"))
        await _flush(db, [chat], outbox_dir=str(out))
        pending, paid = await _dims(db, task_id)
        assert pending == ()
        assert sum(row[0] for row in paid) == 13
        assert not any(out.glob("*.json"))
    finally:
        await db.dispose()
        await drop_schema(schema)
