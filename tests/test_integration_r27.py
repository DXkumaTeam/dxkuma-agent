"""第 27 轮复审的真实 PostgreSQL 回归：逐维度证明、归属、运行期准入与决定收敛。"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
import sqlalchemy as sa
from sqlalchemy import select

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_stale
from dxkuma_agent.runner.retention import EPHEMERAL
from dxkuma_agent.runner.state import Round, RoundState, TriggerKind
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.pending_history import reconcile_pending_history
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    publish_round_decision,
)
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import round as round_t
from dxkuma_agent.storage.tables import (
    round_ephemeral_decision as decision_t,
)
from tests.test_integration_r23 import (
    ADMIN_URL,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)

pytestmark = pytest.mark.integration


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


def _residual(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _paid_cost_id(task_id: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:base:paid").hex


async def _seed_0052_task(
    conn: asyncpg.Connection,
    *,
    task_id: str,
    residual: tuple[int, int, int],
    paid: tuple[int, int, int],
    proof: bool,
    conflict: str | None,
) -> str:
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    key = _residual("base", residual)
    chat = f"chat-{task_id}"
    paid_id = _paid_cost_id(task_id)
    await conn.execute(
        "INSERT INTO delegate_task (id, chat_id, prompt, state, "
        "forget_version, updated_at) VALUES ($1, $2, 'p', 'done', 0, $3)",
        task_id,
        chat,
        earlier,
    )
    await conn.execute(
        "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
        "cache_read, cache_creation, incurred_at, created_at, updated_at) "
        "VALUES ($1, 'base', $2, $3, $4, $5, $6, $6, $6)",
        task_id,
        chat,
        residual[0],
        residual[1],
        residual[2],
        earlier,
    )
    await conn.execute(
        "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
        "chat_id, tokens, cache_read, cache_creation, incurred_at, "
        "created_at, updated_at) "
        "VALUES ($1, 'base', $2, $3, $4, $5, $6, $7, $7, $7)",
        task_id,
        key,
        chat,
        residual[0],
        residual[1],
        residual[2],
        earlier,
    )
    await conn.execute(
        "INSERT INTO cost (id, pool, amount, tokens, cache_read_tokens, "
        "cache_creation_tokens, task_id, chat_id, charge_key, created_at) "
        "VALUES ($1, 'delegate', 0.0, $2, $3, $4, $5, $6, 'base', $7)",
        paid_id,
        paid[0],
        paid[1],
        paid[2],
        task_id,
        chat,
        earlier,
    )
    if proof:
        detail = {
            "event_key": key,
            "event": list(residual),
            "paid": list(paid),
            "paid_costs": [
                {
                    "id": paid_id,
                    "tokens": paid[0],
                    "cache_read": paid[1],
                    "cache_creation": paid[2],
                }
            ],
            "aggregate_tokens": sum(residual) + sum(paid),
            "baseline_tokens": 42,
        }
        await conn.execute(
            "INSERT INTO pending_cost_proof (task_id, charge_key, event_key, "
            "kind, detail, created_at) VALUES ($1, 'base', $2, $3, $4::json, $5)",
            task_id,
            key,
            "plan_conflict_documented" if conflict == "plan" else "charge_conservation",
            json.dumps(detail),
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_verified_event (task_id, charge_key, "
            "event_key, created_at) VALUES ($1, 'base', $2, $3)",
            task_id,
            key,
            now,
        )
        await conn.execute(
            "INSERT INTO pending_cost_verified (task_id, charge_key, created_at) "
            "VALUES ($1, 'base', $2)",
            task_id,
            now,
        )
    if conflict == "plan":
        detail = {
            "kind": "event_amount_mismatch",
            "event_key": "paid",
            "detail": [paid[0] + 1, paid[1], paid[2]],
            "paid": list(paid),
        }
        await conn.execute(
            "INSERT INTO pending_cost_conflict (id, task_id, charge_key, kind, "
            "event_key, detail, created_at) VALUES ($1, $2, 'base', "
            "'event_amount_mismatch', 'paid', $3::json, $4)",
            f"legacy-{task_id}",
            task_id,
            json.dumps(detail),
            now,
        )
    elif conflict == "legacy":
        detail = {
            "kind": "legacy_balance_unverifiable",
            "reason": "old_0047_unverified",
            "pending": list(residual),
            "paid_costs": [
                {
                    "id": "",
                    "tokens": paid[0],
                    "cache_read": paid[1],
                    "cache_creation": paid[2],
                }
            ],
        }
        await conn.execute(
            "INSERT INTO pending_cost_conflict (id, task_id, charge_key, kind, "
            "event_key, detail, created_at) VALUES ($1, $2, 'base', "
            "'legacy_balance_unverifiable', $3, $4::json, $5)",
            f"legacy-{task_id}",
            task_id,
            key,
            json.dumps(detail),
            now,
        )
    return key


async def _seed_0052(schema: str, cases: list[dict[str, Any]]) -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        for case in cases:
            await _seed_0052_task(
                conn,
                task_id=str(case["task"]),
                residual=case["residual"],
                paid=case["paid"],
                proof=bool(case.get("proof", True)),
                conflict=case.get("conflict"),
            )
    finally:
        await conn.close()


async def _dims(
    db: Any, task_id: str
) -> tuple[tuple[tuple[int, int, int], ...], tuple[tuple[int, int, int], ...]]:
    async with db.session() as session:
        pending = (
            await session.execute(
                select(
                    pending_t.c.tokens,
                    pending_t.c.cache_read,
                    pending_t.c.cache_creation,
                ).where(pending_t.c.task_id == task_id)
            )
        ).all()
        paid = (
            await session.execute(
                select(
                    cost_t.c.tokens,
                    cost_t.c.cache_read_tokens,
                    cost_t.c.cache_creation_tokens,
                )
                .where(cost_t.c.pool == "delegate")
                .where(cost_t.c.task_id == task_id)
            )
        ).all()
    return (
        tuple((int(r[0]), int(r[1]), int(r[2])) for r in pending),
        tuple((int(r[0]), int(r[1]), int(r[2])) for r in paid),
    )


async def _total(rows: tuple[tuple[int, int, int], ...]) -> tuple[int, int, int]:
    return (
        sum(row[0] for row in rows),
        sum(row[1] for row in rows),
        sum(row[2] for row in rows),
    )


async def test_postgres_0053_arbitrary_dimensions_and_runtime_proof_gate() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        cases = [
            {
                "task": "good41",
                "residual": (40, 0, 0),
                "paid": (1, 0, 0),
                "conflict": "plan",
                "baseline": (41, 0, 0),
            },
            {
                "task": "good43",
                "residual": (42, 0, 0),
                "paid": (1, 0, 0),
                "conflict": "plan",
                "baseline": (43, 0, 0),
            },
            {
                "task": "good73",
                "residual": (66, 12, 3),
                "paid": (7, 4, 2),
                "conflict": "plan",
                "baseline": (73, 16, 5),
            },
            {
                "task": "goodzero",
                "residual": (0, 16, 17),
                "paid": (0, 4, 1),
                "conflict": "plan",
                "baseline": (0, 20, 18),
            },
            {
                "task": "badcache",
                "residual": (41, 4, 5),
                "paid": (1, 5, 6),
                "conflict": "plan",
                "baseline": (42, 9, 11),
            },
        ]
        await _seed_0052(schema, cases)
        alembic("upgrade", "head", schema=schema)
        for case in cases:
            await reconcile_pending_history(
                db,
                task_id=str(case["task"]),
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="reconcile planned legacy dimensions",
                basis="live events with paid witness",
                candidate="live_events",
            )

        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            proofs = {
                row["task_id"]: row["detail"]
                for row in await conn.fetch(
                    "SELECT task_id, detail FROM pending_cost_proof"
                )
            }
            required = await conn.fetch(
                "SELECT task_id, event_key FROM pending_cost_proof_required"
            )
            deleted = await conn.fetchval(
                "DELETE FROM pending_cost_proof WHERE task_id = 'good41' "
                "RETURNING task_id"
            )
            deleted_event = await conn.fetchval(
                "DELETE FROM pending_cost_verified_event "
                "WHERE task_id = 'good73' RETURNING task_id"
            )
            deleted_group = await conn.fetchval(
                "DELETE FROM pending_cost_verified "
                "WHERE task_id = 'goodzero' RETURNING task_id"
            )
        finally:
            await conn.close()
        assert deleted == "good41"
        assert deleted_event == "good73"
        assert deleted_group == "goodzero"
        assert len(required) == len(cases)
        for case in cases:
            task = str(case["task"])
            detail = proofs[task]
            if isinstance(detail, str):
                detail = json.loads(detail)
            assert detail["version"] == 3
            assert detail["baseline"] == list(case["baseline"])
            assert detail["paid"] == list(case["paid"])
            assert detail["paid_cost_ids"] == [_paid_cost_id(task)]
            assert detail["baseline_source"] == "reconciled"

        delegator_mod._UNPERSISTED_PENDING.clear()
        delegator = Delegator(
            SqlDelegate(db), SqlCallbacks(db), _unused_run, cost=SqlCost(db)
        )
        for case in cases:
            await delegator.flush_pending_callbacks(f"chat-{case['task']}")

        # history 是唯一权威：即便兼容投影被删/篡改，新运行时仍按已授权
        # 历史收口全部维度，不再把 proof/gate 当输入。
        expected = {str(case["task"]): ((), tuple(case["baseline"])) for case in cases}
        for task, (pending, cost_total) in expected.items():
            got_pending, got_costs = await _dims(db, task)
            assert got_pending == pending
            assert await _total(got_costs) == cost_total
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_0053_b480_isolation_survives_reupgrade() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        cases = [
            {
                "task": "oldbad42",
                "residual": (39, 0, 0),
                "paid": (3, 0, 0),
                "conflict": None,
            },
            {
                "task": "oldbadcache",
                "residual": (41, 7, 10),
                "paid": (1, 5, 6),
                "conflict": None,
            },
            {
                "task": "oldlow",
                "residual": (37, 0, 0),
                "paid": (1, 0, 0),
                "proof": False,
                "conflict": "legacy",
            },
        ]
        await _seed_0052(schema, cases)
        for _ in range(2):
            alembic("upgrade", "head", schema=schema)
            conn = await asyncpg.connect(ADMIN_URL)
            try:
                await conn.execute(f'SET search_path TO "{schema}"')
                proofs = await conn.fetch("SELECT task_id FROM pending_cost_proof")
                verified = await conn.fetch("SELECT task_id FROM pending_cost_verified")
                verified_events = await conn.fetch(
                    "SELECT task_id FROM pending_cost_verified_event"
                )
                conflicts = await conn.fetch(
                    "SELECT task_id FROM pending_cost_conflict "
                    "WHERE kind = 'legacy_balance_unverifiable' "
                    "AND detail->>'reason' = 'old_0047_unverified'"
                )
            finally:
                await conn.close()
            assert proofs == []
            assert verified == []
            assert verified_events == []
            assert {row["task_id"] for row in conflicts} == {
                str(case["task"]) for case in cases
            }
            if _ == 0:
                delegator_mod._UNPERSISTED_PENDING.clear()
                delegator = Delegator(
                    SqlDelegate(db),
                    SqlCallbacks(db),
                    _unused_run,
                    cost=SqlCost(db),
                )
                for case in cases:
                    await delegator.flush_pending_callbacks(f"chat-{case['task']}")
                for case in cases:
                    pending, costs = await _dims(db, str(case["task"]))
                    assert pending == (case["residual"],)
                    assert await _total(costs) == case["paid"]
                alembic("downgrade", "0052", schema=schema)
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_recovery_converges_delivered_ephemeral_decision() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        audit = SqlAudit(db)
        chat = "onebot12:private:keep27"
        round_ = Round(chat_id=chat, trigger=TriggerKind.SLOW_INTERRUPT)
        await SqlRoundStore(db).create(round_)
        async with db.session() as session:
            await session.execute(
                sa.update(round_t)
                .where(round_t.c.id == round_.id)
                .values(
                    state=RoundState.RUNNING.value,
                    created_at=datetime.now(UTC) - timedelta(minutes=1),
                )
            )
        log = SqlSentLog(db)
        await log.reserve("k27", round_id=round_.id, chat_id=chat, content="已回复")
        await log.commit("k27", "out27")
        await audit.write(
            "round_ack",
            round_id=round_.id,
            chat_id=chat,
            forget_version=0,
            retention=EPHEMERAL,
            transcript=[
                {
                    "sender_id": "u1",
                    "sender_name": "u",
                    "text": "用户消息",
                    "at": datetime.now(UTC).timestamp(),
                    "synthetic": False,
                    "is_bot": False,
                }
            ],
        )
        await publish_round_decision(db, round_.id, chat, DECISION_PENDING)
        callbacks = SqlCallbacks(db)
        await callbacks.add(chat, content="合法后续", origin_round_id=round_.id)
        due_now = datetime.now(UTC) + timedelta(seconds=1)
        assert await callbacks.due(due_now) == []
        assert await recover_stale(db, audit, minutes=0) == 1
        async with db.session() as session:
            decision = (
                await session.execute(
                    select(decision_t.c.decision).where(
                        decision_t.c.round_id == round_.id
                    )
                )
            ).scalar_one()
        assert decision == DECISION_KEPT
        due = await callbacks.due(due_now)
        assert [row["payload"]["content"] for row in due] == ["合法后续"]
    finally:
        await db.dispose()
        await drop_schema(schema)
