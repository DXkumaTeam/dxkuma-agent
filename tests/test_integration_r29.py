"""第 29 轮复审的真实 PostgreSQL 回归：证据范围、迁移恢复与兼容。"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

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
from tests.test_integration_r23 import (
    ADMIN_URL,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)
from tests.test_integration_r27 import (
    _dims,
    _paid_cost_id,
    _residual,
    _seed_0052,
    _unused_run,
)

pytestmark = pytest.mark.integration


async def _exec(schema: str, sql: str, *params: Any) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        return list(await conn.fetch(sql, *params))
    finally:
        await conn.close()


def _jsonv(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


async def _flush(db: Any, chats: list[str]) -> None:
    delegator_mod._UNPERSISTED_PENDING.clear()
    delegator = Delegator(
        SqlDelegate(db),
        SqlCallbacks(db),
        _unused_run,
        cost=SqlCost(db),
    )
    for chat in chats:
        await delegator.flush_pending_callbacks(chat)


async def test_postgres_r29_plan_conflict_must_explain_real_paid_cost() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        cases = [
            {
                "task": "invalid-empty",
                "residual": (41, 0, 0),
                "paid": (9, 0, 0),
                "conflict": "legacy",
                "proof": False,
            },
            {
                "task": "invalid-other",
                "residual": (41, 0, 0),
                "paid": (9, 0, 0),
                "conflict": "legacy",
                "proof": False,
            },
            {
                "task": "valid-plan",
                "residual": (41, 0, 0),
                "paid": (9, 0, 0),
                "conflict": "plan",
            },
        ]
        await _seed_0052(schema, cases)
        await _exec(
            schema,
            "INSERT INTO pending_cost_conflict (id, task_id, charge_key, kind, "
            "event_key, detail, created_at) VALUES "
            "('bad-empty', 'invalid-empty', 'base', 'event_amount_mismatch', "
            "'unrelated', '{}'::json, now()), "
            "('bad-other', 'invalid-other', 'base', 'event_amount_mismatch', "
            "'another', $1::json, now())",
            json.dumps(
                {
                    "kind": "event_amount_mismatch",
                    "event_key": "another",
                    "detail": [1, 0, 0],
                    "paid": [3, 0, 0],
                }
            ),
        )
        # 旧 b480 的 synthetic residual 没有计划授权时仍须被隔离。
        await _exec(
            schema,
            "INSERT INTO pending_cost_proof_required (task_id, charge_key, "
            "event_key, created_at) SELECT task_id, charge_key, event_key, now() "
            "FROM pending_cost_event WHERE task_id = 'invalid-empty'",
        )
        alembic("upgrade", "head", schema=schema)
        await reconcile_pending_history(
            db,
            task_id="valid-plan",
            charge_key="base",
            expected_revision=1,
            operator="test",
            reason="authorize valid plan-conflict account explicitly",
            basis="live events with paid witness",
            candidate="live_events",
        )
        await _flush(
            db,
            ["chat-invalid-empty", "chat-invalid-other", "chat-valid-plan"],
        )
        for name in ("invalid-empty", "invalid-other"):
            pending, paid = await _dims(db, name)
            assert pending == ((41, 0, 0),), name
            assert sum(row[0] for row in paid) == 9, name
        pending, paid = await _dims(db, "valid-plan")
        assert pending == ()
        assert sum(row[0] for row in paid) == 50
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_proof_restores_original_facts_and_baseline() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "single-mutate",
                    "residual": (40, 0, 0),
                    "paid": (1, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "double-mutate",
                    "residual": (40, 0, 0),
                    "paid": (1, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "legacy-mutate",
                    "residual": (40, 0, 0),
                    "paid": (1, 0, 0),
                    "conflict": "legacy",
                    "proof": False,
                },
            ],
        )
        alembic("upgrade", "0053", schema=schema)
        legacy_key = _residual("base", (40, 0, 0))
        await _exec(
            schema,
            "INSERT INTO pending_cost_proof (task_id, charge_key, event_key, "
            "kind, detail, created_at) VALUES ('legacy-mutate', 'base', $1, "
            "'charge_conservation', $2::json, now())",
            legacy_key,
            json.dumps(
                {
                    "version": 3,
                    "event_key": legacy_key,
                    "event": [40, 0, 0],
                    "event_cost_id": uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"dxkuma-cost:legacy-mutate:base:{legacy_key}",
                    ).hex,
                    "charge_total": [40, 0, 0],
                    "paid": [1, 0, 0],
                    "paid_cost_ids": [_paid_cost_id("legacy-mutate")],
                    "baseline": [41, 0, 0],
                    "baseline_source": "event_plus_paid_cost",
                }
            ),
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_conflict WHERE task_id = 'legacy-mutate'",
        )
        alembic("upgrade", "0055", schema=schema)
        # 0055 既有迁移行为之后才篡改 live/pending；0056 只复制候选不改 live。
        await _exec(
            schema,
            "UPDATE pending_cost_event SET tokens = 999 "
            "WHERE task_id IN ('single-mutate', 'double-mutate', 'legacy-mutate')",
        )
        await _exec(
            schema,
            "UPDATE pending_cost SET tokens = 999 WHERE task_id = 'double-mutate'",
        )
        alembic("upgrade", "head", schema=schema)
        live_before = await _exec(
            schema,
            "SELECT task_id, tokens FROM pending_cost_event "
            "WHERE task_id IN ('single-mutate', 'double-mutate', 'legacy-mutate') "
            "ORDER BY task_id",
        )
        assert {str(row["task_id"]): int(row["tokens"]) for row in live_before} == {
            "single-mutate": 999,
            "double-mutate": 999,
            "legacy-mutate": 999,
        }
        for name in ("single-mutate", "double-mutate", "legacy-mutate"):
            # legacy-mutate 的旧 proof 被 0054 清理后由 0055 gate_scope 保留；
            # 其余两账保留旧 proof 候选。两者都应还原 40 并拒绝被篡改的 999。
            candidate = "proof_events" if name != "legacy-mutate" else "scope_events"
            await reconcile_pending_history(
                db,
                task_id=name,
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="restore original proof facts over tampered live",
                basis="proof/scope original facts vs tampered live",
                candidate=candidate,
            )
        live_after = await _exec(
            schema,
            "SELECT task_id, tokens FROM pending_cost_event "
            "WHERE task_id IN ('single-mutate', 'double-mutate', 'legacy-mutate') "
            "ORDER BY task_id",
        )
        assert {str(row["task_id"]): int(row["tokens"]) for row in live_after} == {
            "single-mutate": 40,
            "double-mutate": 40,
            "legacy-mutate": 40,
        }
        pending_after = await _exec(
            schema,
            "SELECT task_id, tokens FROM pending_cost "
            "WHERE task_id IN ('single-mutate', 'double-mutate', 'legacy-mutate') "
            "ORDER BY task_id",
        )
        assert {str(row["task_id"]): int(row["tokens"]) for row in pending_after} == {
            "single-mutate": 40,
            "double-mutate": 40,
            "legacy-mutate": 40,
        }
        proofs = await _exec(
            schema,
            "SELECT task_id, detail FROM pending_cost_proof "
            "WHERE task_id IN ('single-mutate', 'double-mutate', 'legacy-mutate')",
        )
        by_proof = {str(row["task_id"]): row for row in proofs}
        for row in by_proof.values():
            detail = _jsonv(row["detail"])
            assert detail["version"] == 3
            assert detail["event"] == [40, 0, 0]
            assert detail["baseline"] == [41, 0, 0]
        legacy_detail = _jsonv(by_proof["legacy-mutate"]["detail"])
        assert legacy_detail["baseline_source"] == "reconciled"
        added = await SqlDelegate(db).add_pending_cost(
            "single-mutate",
            tokens=4,
            chat_id="chat-single-mutate",
            cost_key="base",
            event_key="new-4",
            incurred_at=datetime.now(UTC),
        )
        assert added
        await _flush(
            db, ["chat-single-mutate", "chat-double-mutate", "chat-legacy-mutate"]
        )
        pending, paid = await _dims(db, "single-mutate")
        assert pending == ()
        assert sum(row[0] for row in paid) == 45
        pending, paid = await _dims(db, "double-mutate")
        assert pending == ()
        assert sum(row[0] for row in paid) == 41
        pending, paid = await _dims(db, "legacy-mutate")
        assert pending == ()
        assert sum(row[0] for row in paid) == 41
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_pre_upgrade_event_is_not_frozen_in_old_scope() -> None:
    results: list[tuple[tuple[tuple[int, int, int], ...], int]] = []
    for upgrade_first in (False, True):
        schema = await create_schema()
        db = database_for_schema(schema)
        try:
            alembic("upgrade", "0052", schema=schema)
            await _seed_0052(
                schema,
                [
                    {
                        "task": "paid9",
                        "residual": (41, 0, 0),
                        "paid": (9, 0, 0),
                        "conflict": "legacy",
                        "proof": False,
                    }
                ],
            )
            if upgrade_first:
                alembic("upgrade", "head", schema=schema)
            else:
                alembic("upgrade", "0053", schema=schema)
            added = await SqlDelegate(db).add_pending_cost(
                "paid9",
                tokens=4,
                chat_id="chat-paid9",
                cost_key="base",
                event_key="new-4",
                incurred_at=datetime.now(UTC),
            )
            assert added
            if not upgrade_first:
                alembic("upgrade", "head", schema=schema)
            await _flush(db, ["chat-paid9"])
            pending, paid = await _dims(db, "paid9")
            results.append((pending, sum(row[0] for row in paid)))
        finally:
            await db.dispose()
            await drop_schema(schema)
    # 升级前写入的新事件身份与旧 live 无法区分，随快照一起成为候选；
    # 升级后写入的新运行期事件保持独立并在旧 key 隔离时单独结清。
    assert results == [(((45, 0, 0),), 9), (((41, 0, 0),), 13)]


async def test_postgres_r29_missing_gate_and_tampered_proof_stay_blocked() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "delgate",
                    "residual": (33, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "tamper",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "nogate",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await _exec(
            schema, "DELETE FROM pending_cost_proof_gate WHERE task_id = 'delgate'"
        )
        await _exec(
            schema, "DELETE FROM pending_cost_proof_required WHERE task_id = 'delgate'"
        )
        await _exec(schema, "DELETE FROM pending_cost_proof WHERE task_id = 'delgate'")
        await _exec(
            schema, "DELETE FROM pending_cost_proof_gate WHERE task_id = 'nogate'"
        )
        await _exec(
            schema,
            "UPDATE pending_cost_proof SET detail = $1::json WHERE task_id = 'tamper'",
            json.dumps(
                {
                    "version": 3,
                    "event_key": "paid",
                    "event": [999, 0, 0],
                    "event_cost_id": None,
                    "charge_total": [999, 0, 0],
                    "paid": [3, 0, 0],
                    "paid_cost_ids": [],
                    "baseline": [1002, 0, 0],
                    "baseline_source": "plan_conflict",
                }
            ),
        )
        await _flush(db, ["chat-delgate", "chat-tamper", "chat-nogate"])
        for name, residual, paid_tokens in (
            ("delgate", 33, 9),
            ("tamper", 37, 3),
            ("nogate", 37, 3),
        ):
            pending, paid = await _dims(db, name)
            assert pending == ((residual, 0, 0),), name
            assert sum(row[0] for row in paid) == paid_tokens, name
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_v3_proof_survives_downgrade_to_0053() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "legal37",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                }
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await reconcile_pending_history(
            db,
            task_id="legal37",
            charge_key="base",
            expected_revision=1,
            operator="test",
            reason="authorize legacy account before downgrade",
            basis="live events with paid witness",
            candidate="live_events",
        )
        row = await _exec(
            schema, "SELECT detail FROM pending_cost_proof WHERE task_id = 'legal37'"
        )
        assert row, "reconciled history must project v3 proof"
        detail = _jsonv(row[0]["detail"])
        assert detail["version"] == 3
        assert detail["event"] == [37, 0, 0]
        assert detail["baseline"] == [40, 0, 0]
        alembic("downgrade", "0053", schema=schema)
        version = await _exec(schema, "SELECT version_num FROM alembic_version")
        assert version[0]["version_num"] == "0053"
        await _flush(db, ["chat-legal37"])
        pending, paid = await _dims(db, "legal37")
        assert pending == ()
        assert sum(row[0] for row in paid) == 40
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_explicit_base_cost_category_is_preserved() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "good41",
                    "residual": (40, 0, 0),
                    "paid": (1, 0, 0),
                    "conflict": "plan",
                }
            ],
        )
        alembic("upgrade", "0053", schema=schema)
        ids = {
            key: uuid.uuid5(
                uuid.NAMESPACE_URL, f"dxkuma-cost:good41:{key}:independent"
            ).hex
            for key in ("base", "manual", "late")
        }
        await _exec(
            schema,
            "INSERT INTO cost (id, pool, amount, tokens, cache_read_tokens, "
            "cache_creation_tokens, task_id, chat_id, charge_key, created_at) VALUES "
            "($1, 'delegate', 0.0, 8, 0, 0, 'good41', 'chat-good41', 'base', $4), "
            "($2, 'delegate', 0.0, 8, 0, 0, 'good41', 'chat-good41', 'manual', $4), "
            "($3, 'delegate', 0.0, 8, 0, 0, 'good41', 'chat-good41', 'late', $4)",
            ids["base"],
            ids["manual"],
            ids["late"],
            datetime.now(UTC),
        )
        alembic("upgrade", "head", schema=schema)
        await reconcile_pending_history(
            db,
            task_id="good41",
            charge_key="base",
            expected_revision=1,
            operator="test",
            reason="authorize legacy base category account",
            basis="live events with paid witness",
            candidate="live_events",
        )
        rows = await _exec(
            schema,
            "SELECT id, charge_key FROM cost WHERE task_id = 'good41'",
        )
        by_id = {str(row["id"]): row["charge_key"] for row in rows}
        assert by_id[ids["base"]] == "base"
        assert by_id[ids["manual"]] == "manual"
        assert by_id[ids["late"]] == "late"
        proof = await _exec(
            schema,
            "SELECT detail FROM pending_cost_proof WHERE task_id = 'good41'",
        )
        assert len(proof) == 1
        detail = _jsonv(proof[0]["detail"])
        assert detail["paid"] == [9, 0, 0]
        assert len(detail["paid_cost_ids"]) == 2
        assert detail["baseline"] == [49, 0, 0]
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_gate_pins_event_time_and_pending_chat() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "badtime",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "badchat",
                    "residual": (33, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await _exec(
            schema,
            "UPDATE pending_cost_event SET incurred_at = '2020-01-01T00:00:00+00:00' "
            "WHERE task_id = 'badtime'",
        )
        await _exec(
            schema,
            "UPDATE pending_cost SET chat_id = 'other' WHERE task_id = 'badchat'",
        )
        await _flush(db, ["chat-badtime", "chat-badchat", "other"])
        pending, paid = await _dims(db, "badtime")
        assert pending == ((37, 0, 0),)
        assert sum(row[0] for row in paid) == 3
        pending, paid = await _dims(db, "badchat")
        assert pending == ((33, 0, 0),)
        assert sum(row[0] for row in paid) == 9
        wrong_time = await _exec(
            schema,
            "SELECT count(*) AS n FROM cost WHERE task_id = 'badtime' "
            "AND extract(year FROM created_at) = 2020",
        )
        assert wrong_time[0]["n"] == 0
        other_chat = await _exec(
            schema,
            "SELECT count(*) AS n FROM cost WHERE task_id = 'badchat' "
            "AND chat_id = 'other'",
        )
        assert other_chat[0]["n"] == 0
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_0055_backfills_scope_and_restores_old0054() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "backfill",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "existing",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "0054", schema=schema)
        await _exec(schema, "DROP TABLE pending_cost_gate_scope")
        await _exec(
            schema,
            "UPDATE pending_cost_event SET tokens = 999 "
            "WHERE task_id IN ('backfill', 'existing')",
        )
        await _exec(
            schema,
            "UPDATE pending_cost SET tokens = 999 "
            "WHERE task_id IN ('backfill', 'existing')",
        )
        await _exec(
            schema,
            "UPDATE pending_cost_proof SET detail = "
            "jsonb_set(detail::jsonb, '{version}', '4'::jsonb) "
            "WHERE task_id IN ('backfill', 'existing')",
        )
        alembic("upgrade", "0055", schema=schema)
        scopes = await _exec(
            schema,
            "SELECT task_id, events, observed_events, baseline, legacy_baseline "
            "FROM pending_cost_gate_scope ORDER BY task_id",
        )
        assert len(scopes) == 2
        for row in scopes:
            events = _jsonv(row["events"])
            observed = _jsonv(row["observed_events"])
            assert list(events.values()) == [[37, 0, 0]]
            assert list(observed.values()) == [[999, 0, 0]]
            assert _jsonv(row["baseline"]) == [40, 0, 0]
            assert _jsonv(row["legacy_baseline"]) == [40, 0, 0]
        proofs = await _exec(
            schema,
            "SELECT task_id, detail FROM pending_cost_proof "
            "WHERE task_id IN ('backfill', 'existing')",
        )
        for row in proofs:
            detail = (
                json.loads(row["detail"])
                if isinstance(row["detail"], str)
                else row["detail"]
            )
            assert detail["version"] == 3
            assert detail["event"] == [37, 0, 0]
            assert detail["baseline"] == [40, 0, 0]
        alembic("upgrade", "head", schema=schema)
        for name in ("backfill", "existing"):
            await reconcile_pending_history(
                db,
                task_id=name,
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="adopt 0055 backfilled scope explicitly",
                basis="scope events from 0055 gate scope",
                candidate="scope_events",
            )
        await _flush(db, ["chat-backfill", "chat-existing"])
        for name in ("backfill", "existing"):
            pending, paid = await _dims(db, name)
            assert pending == (), name
            assert sum(row[0] for row in paid) == 40, name
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r29_callback_capacity_fallback_and_lock_order() -> None:
    schema = await create_schema()
    db1 = database_for_schema(schema)
    db2 = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        callbacks1 = SqlCallbacks(db1)
        callbacks2 = SqlCallbacks(db2)

        chat = "cap-fallback"
        await publish_round_decision(db1, "round-fallback", chat, DECISION_PENDING)
        await callbacks1.add(chat, content="A")
        await asyncio.sleep(0.01)
        await callbacks1.add(chat, content="B", origin_round_id="round-fallback")
        await _exec(schema, "DELETE FROM callback_capacity WHERE chat_id = $1", chat)
        # 缺 capacity 行且未传显式容量时保守不裁剪，也不凭空写默认行。
        await publish_round_decision(db1, "round-fallback", chat, DECISION_KEPT)
        rows = await _exec(
            schema,
            "SELECT state, payload FROM callback WHERE chat_id = $1 "
            "ORDER BY created_at",
            chat,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"A": "pending", "B": "pending"}
        assert (
            await _exec(
                schema,
                "SELECT count(*) AS n FROM callback_capacity WHERE chat_id = $1",
                chat,
            )
        )[0]["n"] == 0
        # 运维入口传入真实配置容量后，在锁内物化容量行并裁剪。
        await publish_round_decision(
            db1, "round-fallback", chat, DECISION_KEPT, max_pending=1
        )
        rows = await _exec(
            schema,
            "SELECT state, payload FROM callback WHERE chat_id = $1 "
            "ORDER BY created_at",
            chat,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"A": "cancelled", "B": "pending"}

        chat2 = "cap-concurrent"
        await _exec(
            schema,
            "INSERT INTO callback_capacity (chat_id, max_pending, updated_at) "
            "VALUES ($1, 0, now())",
            chat2,
        )
        await publish_round_decision(db1, "round-b", chat2, DECISION_PENDING)
        await callbacks1.add(chat2, content="A2")
        ready = asyncio.Event()
        release = asyncio.Event()

        async def holder() -> None:
            async with db1.transaction() as session:
                await callbacks1.add_capped(
                    chat2,
                    content="B2",
                    max_pending=1,
                    origin_round_id="round-b",
                    session=session,
                )
                ready.set()
                await release.wait()

        task1 = asyncio.create_task(holder())
        await asyncio.wait_for(ready.wait(), 10)
        task2 = asyncio.create_task(
            publish_round_decision(db2, "round-b", chat2, DECISION_KEPT)
        )
        await asyncio.sleep(0.2)
        release.set()
        await asyncio.wait_for(task1, 10)
        await asyncio.wait_for(task2, 10)
        rows = await _exec(
            schema,
            "SELECT state, payload FROM callback WHERE chat_id = $1 "
            "ORDER BY created_at",
            chat2,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"A2": "cancelled", "B2": "pending"}
        due = await callbacks2.due(datetime.now(UTC) + timedelta(seconds=1))
        assert [
            _jsonv(row["payload"])["content"] for row in due if row["chat_id"] == chat2
        ] == ["B2"]
    finally:
        await db1.dispose()
        await db2.dispose()
        await drop_schema(schema)
