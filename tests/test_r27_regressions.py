"""第 27 轮复审回归：逐维度证明准入、费用身份、发布决定隔离与恢复代次。"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import nonebot
import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import select

from dxkuma_agent.runner import delegator as delegator_mod
from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.runner.recovery import recover_stale
from dxkuma_agent.storage.audit import SqlAudit
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.cost import SqlCost
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.pending_history import reconcile_pending_history
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    clear_round_side_effects,
    publish_round_decision,
)
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.sent_log import SqlSentLog
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import delegate_task as delegate_t
from dxkuma_agent.storage.tables import metadata
from dxkuma_agent.storage.tables import pending_cost as pending_t
from dxkuma_agent.storage.tables import pending_cost_conflict as conflict_t
from dxkuma_agent.storage.tables import pending_cost_event as event_t
from dxkuma_agent.storage.tables import pending_cost_proof as proof_t
from dxkuma_agent.storage.tables import (
    pending_cost_proof_required as required_t,
)
from dxkuma_agent.storage.tables import pending_cost_verified as verified_t
from dxkuma_agent.storage.tables import (
    pending_cost_verified_event as verified_event_t,
)
from dxkuma_agent.storage.tables import round as round_t
from dxkuma_agent.storage.tables import round_ephemeral_decision as decision_t

nonebot.init(driver="~none")

from dxkuma_agent import entry_reactive as entry_mod  # noqa: E402
from dxkuma_agent.runner.retention import EPHEMERAL  # noqa: E402
from dxkuma_agent.runner.state import Round, RoundState, TriggerKind  # noqa: E402


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


def _load_migration(filename: str, name: str) -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "migrations" / "versions" / filename
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_0053() -> ModuleType:
    return _load_migration(
        "0053_verified_conservation_and_attribution.py", "migration_0053_r27"
    )


def _load_0054() -> ModuleType:
    return _load_migration(
        "0054_scoped_proof_gate_and_capacity.py", "migration_0054_r27"
    )


def _residual(charge_key: str, values: tuple[int, int, int]) -> str:
    payload = f"legacy-residual:{charge_key}:{values[0]}:{values[1]}:{values[2]}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()[:32]


def _event_cost_id(task_id: str, event_key: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dxkuma-cost:{task_id}:base:{event_key}").hex


def _seed_task(
    conn: sa.Connection,
    *,
    task_id: str,
    residual: tuple[int, int, int],
    paid: tuple[int, int, int],
    cost_id: str | None = None,
    proof: bool = True,
    conflict: bool = True,
    plan: bool = False,
    extra_costs: list[tuple[str, tuple[int, int, int], str | None]] | None = None,
) -> str:
    now = datetime.now(UTC)
    earlier = now - timedelta(hours=1)
    key = _residual("base", residual)
    conn.execute(
        delegate_t.insert().values(
            id=task_id,
            chat_id=f"chat-{task_id}",
            prompt="p",
            state="done",
            forget_version=0,
            updated_at=earlier,
        )
    )
    conn.execute(
        pending_t.insert().values(
            task_id=task_id,
            charge_key="base",
            chat_id=f"chat-{task_id}",
            tokens=residual[0],
            cache_read=residual[1],
            cache_creation=residual[2],
            created_at=earlier,
            updated_at=earlier,
        )
    )
    conn.execute(
        event_t.insert().values(
            task_id=task_id,
            charge_key="base",
            event_key=key,
            chat_id=f"chat-{task_id}",
            tokens=residual[0],
            cache_read=residual[1],
            cache_creation=residual[2],
            created_at=earlier,
            updated_at=earlier,
        )
    )
    paid_id = cost_id or _event_cost_id(task_id, "paid")
    conn.execute(
        cost_t.insert().values(
            id=paid_id,
            pool="delegate",
            amount=0.0,
            tokens=paid[0],
            cache_read_tokens=paid[1],
            cache_creation_tokens=paid[2],
            task_id=task_id,
            chat_id=f"chat-{task_id}",
            charge_key="base",
            created_at=earlier,
        )
    )
    for extra_id, dims, charge in extra_costs or []:
        conn.execute(
            cost_t.insert().values(
                id=extra_id,
                pool="delegate",
                amount=0.0,
                tokens=dims[0],
                cache_read_tokens=dims[1],
                cache_creation_tokens=dims[2],
                task_id=task_id,
                chat_id=f"chat-{task_id}",
                charge_key=charge,
                created_at=earlier,
            )
        )
    if proof:
        conn.execute(
            proof_t.insert().values(
                task_id=task_id,
                charge_key="base",
                event_key=key,
                kind="plan_conflict_documented" if plan else "charge_conservation",
                detail={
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
                },
                created_at=now,
            )
        )
        conn.execute(
            verified_event_t.insert().values(
                task_id=task_id,
                charge_key="base",
                event_key=key,
                created_at=now,
            )
        )
        conn.execute(
            verified_t.insert().values(
                task_id=task_id, charge_key="base", created_at=now
            )
        )
    if conflict:
        if plan:
            detail: dict[str, Any] = {
                "kind": "event_amount_mismatch",
                "event_key": "paid",
                "detail": [paid[0] + 1, paid[1], paid[2]],
                "paid": list(paid),
            }
        else:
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
        conn.execute(
            conflict_t.insert().values(
                id=f"legacy-{task_id}",
                task_id=task_id,
                charge_key="base",
                kind=(
                    "event_amount_mismatch" if plan else "legacy_balance_unverifiable"
                ),
                event_key="paid" if plan else key,
                detail=detail,
                created_at=now,
            )
        )
    return key


def _migrate_0053(path: Path) -> None:
    for migration in (_load_0053(), _load_0054()):
        engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
        try:
            with engine.begin() as conn:
                with Operations.context(MigrationContext.configure(conn)):
                    migration.upgrade()
        finally:
            engine.dispose()


def _migrate_0056(path: Path) -> None:
    migration = _load_migration("0056_pending_cost_history.py", "migration_0056_r27")
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            with Operations.context(MigrationContext.configure(conn)):
                migration.upgrade()
    finally:
        engine.dispose()


async def _reconcile_sqlite(path: Path, task_ids: list[str]) -> None:
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        for task_id in task_ids:
            await reconcile_pending_history(
                db,
                task_id=task_id,
                charge_key="base",
                expected_revision=1,
                operator="test",
                reason="explicitly reconcile legacy test account",
                basis="live events with paid witness",
                candidate="live_events",
            )
    finally:
        await db.dispose()


async def _flush_db(path: Path, chats: list[str]) -> None:
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        delegator_mod._UNPERSISTED_PENDING.clear()
        delegator = Delegator(
            SqlDelegate(db), SqlCallbacks(db), _unused_run, cost=SqlCost(db)
        )
        for chat in chats:
            await delegator.flush_pending_callbacks(chat)
    finally:
        await db.dispose()


async def _cost_dims(path: Path, task_id: str) -> list[tuple[int, int, int]]:
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(
                        cost_t.c.tokens,
                        cost_t.c.cache_read_tokens,
                        cost_t.c.cache_creation_tokens,
                    )
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            ).all()
        return [(int(r[0]), int(r[1]), int(r[2])) for r in rows]
    finally:
        await db.dispose()


async def _cost_total(path: Path, task_id: str) -> tuple[int, int, int]:
    rows = await _cost_dims(path, task_id)
    return (
        sum(row[0] for row in rows),
        sum(row[1] for row in rows),
        sum(row[2] for row in rows),
    )


async def _pending_dims(path: Path, task_id: str) -> list[tuple[int, int, int]]:
    db = Database(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        async with db.session() as s:
            rows = (
                await s.execute(
                    select(
                        pending_t.c.tokens,
                        pending_t.c.cache_read,
                        pending_t.c.cache_creation,
                    ).where(pending_t.c.task_id == task_id)
                )
            ).all()
        return [(int(r[0]), int(r[1]), int(r[2])) for r in rows]
    finally:
        await db.dispose()


def test_0053_arbitrary_dimension_conservation_settles_normal_chain(
    tmp_path: Path,
) -> None:
    path = tmp_path / "normal.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    cases = {
        "good41": ((40, 0, 0), (1, 0, 0), (41, 0, 0)),
        "good43": ((42, 0, 0), (1, 0, 0), (43, 0, 0)),
        "good73": ((66, 12, 3), (7, 4, 2), (73, 16, 5)),
        "goodzero": ((0, 16, 17), (0, 4, 1), (0, 20, 18)),
        "bad42": ((37, 0, 0), (3, 0, 0), (40, 0, 0)),
        "badcache": ((41, 4, 5), (1, 5, 6), (42, 9, 11)),
    }
    try:
        with engine.begin() as conn:
            # 正常 0047 计划故障留下事件/已付差异记录，是旧链路径证据。
            for task_id, (residual, paid, _baseline) in cases.items():
                _seed_task(
                    conn,
                    task_id=task_id,
                    residual=residual,
                    paid=paid,
                    plan=True,
                    proof=True,
                )
    finally:
        engine.dispose()

    _migrate_0053(path)

    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            proofs = {
                row.task_id: row.detail for row in conn.execute(select(proof_t)).all()
            }
            verified = {
                row.task_id
                for row in conn.execute(
                    select(verified_t.c.task_id).where(
                        verified_t.c.charge_key == "base"
                    )
                ).all()
            }
            required = {
                row.task_id for row in conn.execute(select(required_t.c.task_id)).all()
            }
        assert verified == set(cases)
        assert required == set(cases)
        for task_id, (_residual_v, paid, baseline) in cases.items():
            detail = proofs[task_id]
            assert detail["version"] == 3
            assert detail["paid"] == list(paid), task_id
            assert detail["baseline"] == list(baseline)
            assert detail["baseline"] == [
                detail["charge_total"][i] + detail["paid"][i] for i in range(3)
            ]
            assert detail["baseline_source"] == "plan_conflict"
    finally:
        engine.dispose()

    _migrate_0056(path)
    asyncio.run(_reconcile_sqlite(path, list(cases)))
    asyncio.run(_flush_db(path, [f"chat-{task}" for task in cases]))
    for task_id, (_residual_v, _paid, baseline) in cases.items():
        assert asyncio.run(_cost_total(path, task_id)) == baseline
        assert asyncio.run(_pending_dims(path, task_id)) == []


def test_0053_isolates_old_b480_residuals_instead_of_trusting_fixed_sum(
    tmp_path: Path,
) -> None:
    path = tmp_path / "old.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    cases = {
        "bad42": ((39, 0, 0), (3, 0, 0)),
        "badcache": ((41, 7, 10), (1, 5, 6)),
        "low": ((37, 0, 0), (1, 0, 0)),
        "zero": ((42, 0, 0), (1, 0, 0)),
        "paid9": ((41, 0, 0), (9, 0, 0)),
    }
    try:
        with engine.begin() as conn:
            for task_id, (residual, paid) in cases.items():
                _seed_task(
                    conn,
                    task_id=task_id,
                    residual=residual,
                    paid=paid,
                    proof=task_id in {"bad42", "badcache"},
                    conflict=task_id not in {"bad42", "badcache"},
                )
    finally:
        engine.dispose()

    _migrate_0053(path)

    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            assert conn.execute(select(proof_t)).all() == []
            assert conn.execute(select(verified_t)).all() == []
            conflicts = {
                row.task_id
                for row in conn.execute(
                    select(conflict_t.c.task_id).where(
                        conflict_t.c.kind == "legacy_balance_unverifiable"
                    )
                ).all()
            }
            assert conflicts == set(cases)
    finally:
        engine.dispose()

    asyncio.run(_flush_db(path, [f"chat-{task}" for task in cases]))
    for task_id, (residual, paid) in cases.items():
        assert asyncio.run(_cost_total(path, task_id)) == paid
        assert asyncio.run(_pending_dims(path, task_id)) == [residual]


def test_0053_single_old_paid9_without_proof_is_still_isolated(
    tmp_path: Path,
) -> None:
    path = tmp_path / "old-one.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    try:
        with engine.begin() as conn:
            _seed_task(
                conn,
                task_id="paid9",
                residual=(41, 0, 0),
                paid=(9, 0, 0),
                proof=False,
            )
    finally:
        engine.dispose()

    _migrate_0053(path)

    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            assert conn.execute(select(proof_t)).all() == []
            assert conn.execute(select(verified_t)).all() == []
            conflicts = {
                row.task_id
                for row in conn.execute(
                    select(conflict_t.c.task_id).where(
                        conflict_t.c.kind == "legacy_balance_unverifiable"
                    )
                ).all()
            }
            assert conflicts == {"paid9"}
    finally:
        engine.dispose()

    asyncio.run(_flush_db(path, ["chat-paid9"]))
    assert asyncio.run(_cost_total(path, "paid9")) == (9, 0, 0)
    assert asyncio.run(_pending_dims(path, "paid9")) == [(41, 0, 0)]


def test_0053_charge_attribution_ignores_occurrence_time_and_settles_early_late(
    tmp_path: Path,
) -> None:
    path = tmp_path / "late.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    try:
        with engine.begin() as conn:
            _seed_task(
                conn,
                task_id="other",
                residual=(37, 0, 0),
                paid=(3, 0, 0),
                plan=True,
                proof=True,
            )
            now = datetime.now(UTC)
            earlier = now - timedelta(hours=2)
            # 模拟旧 0052 按时间把早于待账发生的独立补记猜进 base。
            conn.execute(
                delegate_t.insert().values(
                    id="one",
                    chat_id="chat-one",
                    prompt="p",
                    state="done",
                    forget_version=0,
                    updated_at=earlier,
                )
            )
            conn.execute(
                pending_t.insert().values(
                    task_id="one",
                    charge_key="base",
                    chat_id="chat-one",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            conn.execute(
                event_t.insert().values(
                    task_id="one",
                    charge_key="base",
                    event_key=_residual("base", (41, 0, 0)),
                    chat_id="chat-one",
                    tokens=41,
                    cache_read=0,
                    cache_creation=0,
                    created_at=earlier,
                    updated_at=earlier,
                )
            )
            for cost_id, tokens, created in (
                (_event_cost_id("one", "paid"), 1, earlier),
                ("late", 4, datetime(2025, 1, 1, tzinfo=UTC)),
            ):
                conn.execute(
                    cost_t.insert().values(
                        id=cost_id,
                        pool="delegate",
                        amount=0.0,
                        tokens=tokens,
                        task_id="one",
                        chat_id="chat-one",
                        charge_key="base",
                        created_at=created,
                    )
                )
            conn.execute(
                conflict_t.insert().values(
                    id="plan-one",
                    task_id="one",
                    charge_key="base",
                    kind="event_amount_mismatch",
                    event_key="paid",
                    detail={
                        "kind": "event_amount_mismatch",
                        "event_key": "paid",
                        "detail": [5, 0, 0],
                        "paid": [1, 0, 0],
                    },
                    created_at=now,
                )
            )
            conn.execute(
                conflict_t.insert().values(
                    id="legacy-one",
                    task_id="one",
                    charge_key="base",
                    kind="legacy_balance_unverifiable",
                    event_key=_residual("base", (41, 0, 0)),
                    detail={
                        "kind": "legacy_balance_unverifiable",
                        "reason": "old_0047_unverified",
                        "pending": [41, 0, 0],
                        "paid_costs": [
                            {
                                "id": "",
                                "tokens": 5,
                                "cache_read": 0,
                                "cache_creation": 0,
                            }
                        ],
                    },
                    created_at=now,
                )
            )
    finally:
        engine.dispose()

    _migrate_0053(path)

    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            charges = {
                row.id: row.charge_key
                for row in conn.execute(select(cost_t)).all()
                if row.task_id == "one"
            }
            raw_detail = conn.execute(
                select(proof_t.c.detail).where(proof_t.c.task_id == "one")
            ).scalar_one()
            detail = (
                json.loads(raw_detail) if isinstance(raw_detail, str) else raw_detail
            )
        assert charges["late"] is None
        assert detail["baseline"] == [42, 0, 0]
    finally:
        engine.dispose()

    _migrate_0056(path)
    asyncio.run(_reconcile_sqlite(path, ["one"]))
    asyncio.run(_flush_db(path, ["chat-one", "chat-other"]))
    assert asyncio.run(_cost_total(path, "one")) == (46, 0, 0)
    assert asyncio.run(_pending_dims(path, "one")) == []


def test_0053_proof_is_runtime_settlement_admission(tmp_path: Path) -> None:
    path = tmp_path / "admission.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    metadata.create_all(engine)
    cases = {
        "good41": ((40, 0, 0), (1, 0, 0)),
        "good43": ((42, 0, 0), (1, 0, 0)),
        "good73": ((66, 12, 3), (7, 4, 2)),
        "goodzero": ((0, 16, 17), (0, 4, 1)),
        "other": ((37, 0, 0), (3, 0, 0)),
    }
    try:
        with engine.begin() as conn:
            for task_id, (residual, paid) in cases.items():
                _seed_task(
                    conn,
                    task_id=task_id,
                    residual=residual,
                    paid=paid,
                    plan=True,
                    proof=task_id == "other",
                )
    finally:
        engine.dispose()
    _migrate_0053(path)

    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        with engine.begin() as conn:
            conn.execute(proof_t.delete().where(proof_t.c.task_id == "good41"))
            conn.execute(
                verified_event_t.delete().where(verified_event_t.c.task_id == "good43")
            )
            conn.execute(verified_t.delete().where(verified_t.c.task_id == "good73"))
    finally:
        engine.dispose()

    _migrate_0056(path)
    asyncio.run(_reconcile_sqlite(path, ["goodzero"]))
    asyncio.run(_flush_db(path, [f"chat-{task}" for task in cases]))
    assert asyncio.run(_cost_total(path, "good41")) == (1, 0, 0)
    assert asyncio.run(_pending_dims(path, "good41")) == [(40, 0, 0)]
    assert asyncio.run(_cost_total(path, "good43")) == (1, 0, 0)
    assert asyncio.run(_pending_dims(path, "good43")) == [(42, 0, 0)]
    assert asyncio.run(_cost_total(path, "good73")) == (7, 4, 2)
    assert asyncio.run(_pending_dims(path, "good73")) == [(66, 12, 3)]
    assert asyncio.run(_cost_total(path, "goodzero")) == (0, 20, 18)
    assert asyncio.run(_pending_dims(path, "goodzero")) == []


async def test_recover_stale_converges_delivered_ephemeral_decision_to_kept() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    audit = SqlAudit(db)
    chat = "onebot12:private:keep"
    try:
        round_ = Round(chat_id=chat, trigger=TriggerKind.SLOW_INTERRUPT)
        store = SqlRoundStore(db)
        await store.create(round_)
        async with db.session() as s:
            await s.execute(
                sa.update(round_t)
                .where(round_t.c.id == round_.id)
                .values(
                    state=RoundState.RUNNING.value,
                    created_at=datetime.now(UTC) - timedelta(minutes=1),
                )
            )
        log = SqlSentLog(db)
        await log.reserve("k1", round_id=round_.id, chat_id=chat, content="已发回复")
        await log.commit("k1", "out1")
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
        async with db.session() as s:
            decision = (
                await s.execute(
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


async def test_unpublished_callback_cannot_trim_or_cancel_legal_callback() -> None:
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    chat = "onebot12:private:cap"
    try:
        callbacks = SqlCallbacks(db)
        legal = await callbacks.add_capped(
            chat, content="legal", max_pending=1, source="task_completion"
        )
        assert legal is not None
        await publish_round_decision(db, "ephemeral-pending", chat, DECISION_PENDING)
        pending = await callbacks.add_capped(
            chat,
            content="ephemeral",
            max_pending=1,
            source="task_completion",
            origin_round_id="ephemeral-pending",
        )
        assert pending is not None
        await clear_round_side_effects(db, "ephemeral-pending", chat)
        due = await callbacks.due(datetime.now(UTC) + timedelta(seconds=1))
        assert [row["id"] for row in due] == [legal]
        assert await callbacks.state(legal) == "pending"
    finally:
        await db.dispose()


def _write_old_outbox(
    outbox: Path, task_id: str, chat: str, tokens: int, at: datetime
) -> None:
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
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    outbox.mkdir(parents=True, exist_ok=True)
    (outbox / f"{task_id}.json").write_bytes(raw)


async def _task_token_sum(db: Database, task_id: str) -> int:
    async with db.session() as s:
        values = (
            (
                await s.execute(
                    select(cost_t.c.tokens)
                    .where(cost_t.c.pool == "delegate")
                    .where(cost_t.c.task_id == task_id)
                )
            )
            .scalars()
            .all()
        )
    return sum(int(v or 0) for v in values)


async def test_rolling_old_writer_reusing_base_outbox_path_does_not_lose_new_cost(
    tmp_path: Path,
) -> None:
    path = tmp_path / "rolling.db"
    db = Database(f"sqlite+aiosqlite:///{path}")
    await db.create_all()
    outbox = tmp_path / "outbox"
    try:
        store = SqlDelegate(db)
        cost = SqlCost(db)
        task_id = await store.create("chat-roll", "base")
        await store.finish(task_id, state="done", result="ok")
        at = datetime.now(UTC)
        _write_old_outbox(outbox, task_id, "chat-roll", 9, at)
        first = Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost, outbox_dir=str(outbox)
        )
        second = Delegator(
            SqlDelegate(db),
            SqlCallbacks(db),
            _unused_run,
            cost=SqlCost(db),
            outbox_dir=str(outbox),
        )
        captured: list[Path] = []

        def pause_before_unlink(paths):
            items = (
                paths.items() if isinstance(paths, dict) else ((p, None) for p in paths)
            )
            captured.extend(path for path, _digest in items)

        first._clear_outbox_paths = pause_before_unlink  # type: ignore[method-assign]
        await first.flush_pending_callbacks("chat-roll")
        assert await _task_token_sum(db, task_id) == 9
        assert not (outbox / f"{task_id}.json").exists()
        # 第二消费者幂等恢复并清理已认领的内容，旧 writer 随后复用旧路径写入 4。
        delegator_mod._UNPERSISTED_PENDING.clear()
        await second.flush_pending_callbacks("chat-roll")
        _write_old_outbox(outbox, task_id, "chat-roll", 4, at + timedelta(seconds=1))
        for old_path in captured:
            old_path.unlink(missing_ok=True)
        delegator_mod._UNPERSISTED_PENDING.clear()
        await second.flush_pending_callbacks("chat-roll")
        assert await _task_token_sum(db, task_id) == 13
        assert not list(outbox.glob("*.json"))
    finally:
        await db.dispose()


async def test_restarted_recovery_loop_does_not_revive_old_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    new_called = asyncio.Event()
    holder: dict[str, asyncio.Task[None] | None] = {"first": None}
    old_calls = 0
    new_queries = 0

    async def delayed_recover(
        db, audit, *, minutes: int = 0, max_pending: int | None = None
    ) -> int:
        nonlocal old_calls, new_queries
        current = asyncio.current_task()
        if current is holder["first"]:
            old_calls += 1
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await release.wait()
            return 0
        new_queries += 1
        new_called.set()
        return 0

    async def fake_flush(cost) -> int:
        return 0

    for name in (
        "_cleanup_task",
        "_escalation_task",
        "_linger_task",
        "_drive_task",
        "_reflection_task",
        "_callback_task",
        "_embedding_task",
        "_health_digest_task",
        "_service",
        "_vectors",
        "_embedder",
    ):
        monkeypatch.setattr(entry_mod, name, None)

    class FakeDb:
        async def dispose(self) -> None:
            return None

    monkeypatch.setattr(entry_mod, "_db", FakeDb())
    monkeypatch.setattr(entry_mod, "_audit", object())
    monkeypatch.setattr(entry_mod, "_cost", None)
    monkeypatch.setattr(
        entry_mod,
        "SETTINGS",
        SimpleNamespace(
            recovery_interval_seconds=0.001, callback_max_pending_per_chat=0
        ),
    )
    monkeypatch.setattr(entry_mod, "recover_stale", delayed_recover)
    monkeypatch.setattr(entry_mod, "flush_embedding_outbox", fake_flush)
    monkeypatch.setattr(entry_mod, "RECOVERY_STOP_WAIT_SECONDS", 0.05)
    first = asyncio.create_task(entry_mod._recovery_loop())
    holder["first"] = first
    monkeypatch.setattr(entry_mod, "_recovery_task", first)
    second: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
        await asyncio.wait_for(entry_mod._stop(), timeout=1)
        assert not first.done()
        second = asyncio.create_task(entry_mod._recovery_loop())
        await asyncio.wait_for(new_called.wait(), timeout=1)
        release.set()
        await asyncio.wait_for(first, timeout=1)
        assert old_calls == 1
        assert new_queries >= 1
    finally:
        release.set()
        if second is not None:
            second.cancel()
            with suppress(BaseException):
                await asyncio.wait_for(second, timeout=1)
        with suppress(BaseException):
            await asyncio.wait_for(first, timeout=1)
        entry_mod._recovery_task = None
