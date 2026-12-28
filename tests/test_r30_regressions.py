"""第 30 轮待账历史账本、显式和解与容量边界的 SQLite 回归。"""

from __future__ import annotations

import importlib.util
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import select, text, update

from dxkuma_agent.runner.delegator import Delegator
from dxkuma_agent.storage import pending_history as ph
from dxkuma_agent.storage.callbacks import (
    SqlCallbacks,
    reapply_callback_capacity,
)
from dxkuma_agent.storage.cost import (
    SqlCost,
    cost_event_id,
    ledger_cost_key,
)
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.tables import callback as cb_t
from dxkuma_agent.storage.tables import callback_capacity as cap_t
from dxkuma_agent.storage.tables import cost as cost_t
from dxkuma_agent.storage.tables import pending_cost as pc_t
from dxkuma_agent.storage.tables import pending_cost_conflict as pcc_t
from dxkuma_agent.storage.tables import pending_cost_event as pce_t
from dxkuma_agent.storage.tables import pending_cost_gate_scope as pcgs_t
from dxkuma_agent.storage.tables import pending_cost_history as pch_t
from dxkuma_agent.storage.tables import pending_cost_history_audit as pcha_t
from dxkuma_agent.storage.tables import pending_cost_history_identity as pchi_t
from dxkuma_agent.storage.tables import pending_cost_proof as pcp_t
from dxkuma_agent.storage.tables import pending_cost_proof_gate as pcg_t
from dxkuma_agent.storage.tables import pending_cost_proof_required as pcr_t
from dxkuma_agent.storage.tables import pending_cost_verified as pcv_t
from dxkuma_agent.storage.tables import pending_cost_verified_event as pcve_t

VERSIONS = Path(__file__).resolve().parents[1] / "migrations" / "versions"


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, VERSIONS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


async def _db_at(tmp_path: Path, name: str) -> tuple[Database, str]:
    path = tmp_path / name
    dsn = f"sqlite+aiosqlite:///{path.as_posix()}"
    db = Database(dsn)
    await db.create_all()
    return db, dsn


def _seed_legacy_rows(
    conn: sa.engine.Connection,
    *,
    task_id: str,
    chat_id: str,
    residual: tuple[int, int, int],
    paid: tuple[int, int, int],
    event_key: str | None = None,
    proof: bool = True,
    conflict: str | None = None,
    now: datetime | None = None,
) -> str:
    at = now or datetime.now(UTC)
    key = event_key or ph.residual_signature("base", list(residual))
    paid_id = cost_event_id(task_id, ledger_cost_key("base", "paid"))
    conn.execute(
        text(
            "INSERT INTO delegate_task (id, chat_id, prompt, state, "
            "forget_version, updated_at) VALUES (:task, :chat, 'p', 'done', 0, :at)"
        ),
        {"task": task_id, "chat": chat_id, "at": at},
    )
    conn.execute(
        pc_t.insert().values(
            task_id=task_id,
            charge_key="base",
            chat_id=chat_id,
            tokens=residual[0],
            cache_read=residual[1],
            cache_creation=residual[2],
            incurred_at=at,
            created_at=at,
            updated_at=at,
        )
    )
    conn.execute(
        pce_t.insert().values(
            task_id=task_id,
            charge_key="base",
            event_key=key,
            chat_id=chat_id,
            tokens=residual[0],
            cache_read=residual[1],
            cache_creation=residual[2],
            incurred_at=at,
            created_at=at,
            updated_at=at,
        )
    )
    conn.execute(
        cost_t.insert().values(
            id=paid_id,
            pool="delegate",
            amount=0.0,
            tokens=paid[0],
            input_tokens=0,
            cache_read_tokens=paid[1],
            cache_creation_tokens=paid[2],
            task_id=task_id,
            charge_key="base",
            chat_id=chat_id,
            created_at=at,
        )
    )
    detail = {
        "version": 3,
        "event_key": key,
        "event": list(residual),
        "event_cost_id": cost_event_id(task_id, ledger_cost_key("base", key)),
        "charge_total": list(residual),
        "paid": list(paid),
        "paid_cost_ids": [paid_id],
        "baseline": [residual[i] + paid[i] for i in range(3)],
        "baseline_source": "event_plus_paid_cost",
    }
    charge_facts = {"chat_id": chat_id, "incurred_at": ph.iso_time(at)}
    events = {key: list(residual)}
    event_facts = {key: charge_facts}
    if proof:
        conn.execute(
            pcp_t.insert().values(
                task_id=task_id,
                charge_key="base",
                event_key=key,
                kind="charge_conservation",
                detail=detail,
                created_at=at,
            )
        )
        conn.execute(
            pcve_t.insert().values(
                task_id=task_id, charge_key="base", event_key=key, created_at=at
            )
        )
        conn.execute(
            pcv_t.insert().values(task_id=task_id, charge_key="base", created_at=at)
        )
        conn.execute(
            pcr_t.insert().values(
                task_id=task_id, charge_key="base", event_key=key, created_at=at
            )
        )
        conn.execute(
            pcg_t.insert().values(
                task_id=task_id,
                charge_key="base",
                events=events,
                event_total=list(residual),
                paid_total=list(paid),
                paid_cost_ids=[paid_id],
                baseline=detail["baseline"],
                created_at=at,
            )
        )
        conn.execute(
            pcgs_t.insert().values(
                task_id=task_id,
                charge_key="base",
                events=events,
                observed_events=events,
                event_total=list(residual),
                event_facts=event_facts,
                charge_facts=charge_facts,
                paid_total=list(paid),
                paid_cost_ids=[paid_id],
                baseline=detail["baseline"],
                baseline_source="event_plus_paid_cost",
                legacy_baseline=detail["baseline"],
                created_at=at,
            )
        )
    if conflict == "legacy":
        conn.execute(
            pcc_t.insert().values(
                id=f"conflict-{task_id}",
                task_id=task_id,
                charge_key="base",
                kind="legacy_balance_unverifiable",
                event_key=None,
                detail={"kind": "legacy_balance_unverifiable"},
                created_at=at,
            )
        )
    elif conflict == "tamper":
        conn.execute(
            update(pcp_t)
            .where(pcp_t.c.task_id == task_id)
            .where(pcp_t.c.charge_key == "base")
            .where(pcp_t.c.event_key == key)
            .values(detail={**detail, "event": [999, 0, 0]})
        )
    return key


def _run_0056(conn: sa.engine.Connection) -> None:
    migration = _load("0056_pending_cost_history")
    with Operations.context(MigrationContext.configure(conn)):
        migration.upgrade()


async def test_r30_0056_legacy_history_has_only_required_isolation_sentinel(
    tmp_path: Path,
) -> None:
    db, dsn = await _db_at(tmp_path, "r30-migration.db")
    await db.dispose()
    path = tmp_path / "r30-migration.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    now = datetime.now(UTC)
    with engine.begin() as conn:
        _seed_legacy_rows(
            conn,
            task_id="legacy-ok",
            chat_id="chat-ok",
            residual=(41, 0, 0),
            paid=(9, 0, 0),
            now=now,
        )
        _seed_legacy_rows(
            conn,
            task_id="legacy-disputed",
            chat_id="chat-bad",
            residual=(37, 0, 0),
            paid=(3, 0, 0),
            conflict="tamper",
            now=now,
        )
        _seed_legacy_rows(
            conn,
            task_id="legacy-conflict",
            chat_id="chat-conflict",
            residual=(33, 0, 0),
            paid=(9, 0, 0),
            proof=False,
            conflict="legacy",
            now=now,
        )
        _run_0056(conn)
        histories = {
            str(row["task_id"]): dict(row)
            for row in conn.execute(select(pch_t)).mappings().all()
        }
        assert histories["legacy-ok"]["origin"] == "migration_legacy"
        assert histories["legacy-ok"]["state"] == "legacy_unverified"
        assert histories["legacy-disputed"]["state"] == "disputed"
        assert histories["legacy-conflict"]["state"] == "disputed"
        for row in histories.values():
            assert _json(row["authorized_events"]) == {}
        assert conn.execute(select(pcr_t)).all()
        assert not conn.execute(select(pcp_t)).all()
        assert not conn.execute(select(pcv_t)).all()
        assert not conn.execute(select(pcve_t)).all()
        assert not conn.execute(select(pcg_t)).all()
        assert not conn.execute(select(pcgs_t)).all()
        identities = {
            str(row["task_id"]) for row in conn.execute(select(pchi_t)).mappings().all()
        }
        assert identities == {"legacy-ok", "legacy-disputed", "legacy-conflict"}

    db = Database(dsn)
    try:
        store = SqlDelegate(db)
        for task_id, chat, expected in (
            ("legacy-ok", "chat-ok", (41, 0, 0)),
            ("legacy-disputed", "chat-bad", (37, 0, 0)),
            ("legacy-conflict", "chat-conflict", (33, 0, 0)),
        ):
            # blocked_events 直接以当前 live 事件验证旧版隔离哨兵。
            async with db.session() as session:
                live = await store.pending_cost_events(task_id, "base", session=session)
                blocked = await store.pending_cost_blocked_events(
                    task_id, "base", live, session=session
                )
                assert blocked == {str(live[0]["event_key"])}, task_id
            await Delegator(
                store, SqlCallbacks(db), _unused_run, cost=SqlCost(db)
            ).flush_pending_callbacks(chat)
            entries = await store.pending_cost_entries(task_id=task_id)
            assert [
                (e["tokens"], e["cache_read"], e["cache_creation"]) for e in entries
            ] == [expected]
            async with db.session() as session:
                history = (
                    (
                        await session.execute(
                            select(pch_t).where(pch_t.c.task_id == task_id)
                        )
                    )
                    .mappings()
                    .one()
                )
                assert history["revision"] == 1
                assert history["state"] in {"legacy_unverified", "disputed"}
                assert _json(history["authorized_events"]) == {}
                audit = (
                    (
                        await session.execute(
                            select(pcha_t).where(pcha_t.c.task_id == task_id)
                        )
                    )
                    .mappings()
                    .all()
                )
                assert [row["action"] for row in audit] == ["legacy_issued"]
    finally:
        await db.dispose()


async def test_r30_legacy_reconcile_is_explicit_audited_and_atomic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, dsn = await _db_at(tmp_path, "r30-reconcile.db")
    await db.dispose()
    path = tmp_path / "r30-reconcile.db"
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    now = datetime.now(UTC)
    with engine.begin() as conn:
        key = _seed_legacy_rows(
            conn,
            task_id="reconcile",
            chat_id="chat-reconcile",
            residual=(41, 0, 0),
            paid=(9, 0, 0),
            now=now,
        )
        _run_0056(conn)
    db = Database(dsn)
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:
        # 普通 flush 不会自动升级候选。
        await Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost
        ).flush_pending_callbacks("chat-reconcile")
        assert await cost.used_tokens("delegate") == 9
        async with db.session() as session:
            history = (await session.execute(select(pch_t))).mappings().one()
            assert history["state"] == "legacy_unverified"
            assert history["revision"] == 1
            assert _json(history["authorized_events"]) == {}
            assert (await session.execute(select(pcp_t))).first() is None

        for kwargs in (
            {
                "operator": "",
                "reason": "r",
                "basis": "b",
                "candidate": "live_events",
            },
            {
                "operator": "op",
                "reason": "",
                "basis": "b",
                "candidate": "live_events",
            },
            {
                "operator": "op",
                "reason": "r",
                "basis": "",
                "candidate": "live_events",
            },
            {
                "operator": "op",
                "reason": "r",
                "basis": "b",
                "candidate": "missing",
            },
            {
                "operator": "op",
                "reason": "r",
                "basis": "b",
                "candidate": "live_events",
                "expected_revision": 2,
            },
        ):
            call: dict[str, Any] = {
                "task_id": "reconcile",
                "charge_key": "base",
                "expected_revision": 1,
                "candidate": "live_events",
                **kwargs,
            }
            with pytest.raises((ValueError, RuntimeError)):
                await ph.reconcile_pending_history(db, **call)
            async with db.session() as session:
                row = (await session.execute(select(pch_t))).mappings().one()
                assert row["revision"] == 1
                assert row["state"] == "legacy_unverified"

        async def boom(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("projection failed")

        with monkeypatch.context() as scope:
            scope.setattr(ph, "sync_compat_projections", boom)
            with pytest.raises(RuntimeError, match="projection failed"):
                await ph.reconcile_pending_history(
                    db,
                    task_id="reconcile",
                    charge_key="base",
                    expected_revision=1,
                    operator="alice",
                    reason="checked ledger",
                    basis="live event matches paid witness",
                    candidate="live_events",
                )
        async with db.session() as session:
            row = (await session.execute(select(pch_t))).mappings().one()
            assert row["revision"] == 1
            assert row["state"] == "legacy_unverified"
            audit = (await session.execute(select(pcha_t))).mappings().all()
            assert len(audit) == 1
            assert (await session.execute(select(pcp_t))).first() is None

        result = await ph.reconcile_pending_history(
            db,
            task_id="reconcile",
            charge_key="base",
            expected_revision=1,
            operator="alice",
            reason="checked ledger",
            basis="live event matches paid witness",
            candidate="live_events",
        )
        assert result["state"] == "authorized"
        assert result["revision"] == 2
        async with db.session() as session:
            row = (await session.execute(select(pch_t))).mappings().one()
            assert row["origin"] == "migration_legacy"
            assert row["state"] == "authorized"
            assert _json(row["authorized_events"]).keys() == {key}
            audit = (
                (await session.execute(select(pcha_t).order_by(pcha_t.c.created_at)))
                .mappings()
                .all()
            )
            assert [item["action"] for item in audit] == [
                "legacy_issued",
                "reconciled",
            ]
            ops = audit[-1]
            assert ops["actor"] == "ops:alice"
            assert ops["reason"] == "checked ledger"
            before = _json(ops["before"])
            after = _json(ops["after"])
            assert before["state"] == "legacy_unverified"
            assert after["state"] == "authorized"
            assert after["selected"] == "live_events"
            assert after["basis"] == "live event matches paid witness"
            proof = (await session.execute(select(pcp_t))).mappings().one()
            assert _json(proof["detail"])["version"] == 3
            assert (await session.execute(select(pcv_t))).first() is not None
            assert (
                await session.execute(select(pcve_t).where(pcve_t.c.event_key == key))
            ).first() is not None

        # 只有显式和解后才允许兼容投影结算。
        await Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost
        ).flush_pending_callbacks("chat-reconcile")
        assert await cost.used_tokens("delegate") == 50
        assert await store.pending_cost_entries(task_id="reconcile") == []
        async with db.session() as session:
            row = (await session.execute(select(pch_t))).mappings().one()
            assert row["state"] == "retired"
            assert row["revision"] >= 3
    finally:
        await db.dispose()


async def test_r30_witness_only_completes_and_runtime_reissues_after_old_settle(
    tmp_path: Path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path.as_posix()}/witness.db")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:
        task_id = await store.create("chat-witness", "witness")
        await store.finish(task_id, state="done", result="ok")
        at = datetime.now(UTC) - timedelta(seconds=5)
        assert await store.add_pending_cost(
            task_id,
            tokens=9,
            chat_id="chat-witness",
            cost_key="base",
            incurred_at=at,
            event_key="base",
        )
        # 模拟旧版结清：写入确定性 witness、删掉 pending/live，但未改 history。
        async with db.transaction() as session:
            history = (await session.execute(select(pch_t))).mappings().one()
            assert history["state"] == "active"
            await cost.add(
                "delegate",
                amount=0.0,
                tokens=9,
                chat_id="chat-witness",
                task_id=task_id,
                cost_key="base",
                charge_key="base",
                occurred_at=at,
                session=session,
            )
            await session.execute(pce_t.delete())
            await session.execute(pc_t.delete())
        # 新运行期在新的同账事件上先收敛旧 key completed，再重新签发新事件。
        assert await store.add_pending_cost(
            task_id,
            tokens=4,
            chat_id="chat-witness",
            cost_key="base",
            incurred_at=at + timedelta(seconds=1),
            event_key="base:1",
        )
        async with db.session() as session:
            history = (await session.execute(select(pch_t))).mappings().one()
            assert history["state"] == "active"
            assert history["origin"] == "runtime_new"
            auth = _json(history["authorized_events"])
            assert set(auth) == {"base:1"}
            assert auth["base:1"]["values"] == [4, 0, 0]
            audits = (
                (
                    await session.execute(
                        select(pcha_t).order_by(pcha_t.c.created_at, pcha_t.c.revision)
                    )
                )
                .mappings()
                .all()
            )
            actions = [row["action"] for row in audits]
            assert "completed" in actions
            completed = next(row for row in audits if row["action"] == "completed")
            assert completed["actor"] == "witness"
            assert _json(completed["after"])["state"] == "retired"
        await Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost
        ).flush_pending_callbacks("chat-witness")
        assert await store.pending_cost_entries(task_id=task_id) == []
        assert await cost.used_tokens("delegate") == 13
    finally:
        await db.dispose()


async def test_r30_runtime_adopted_requires_post_cutover_identity_and_fails_closed(
    tmp_path: Path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path.as_posix()}/adopt.db")
    await db.create_all()
    store = SqlDelegate(db)
    cost = SqlCost(db)
    try:

        async def seed_task_and_pending(
            task_id: str, marker: str | None, *, identity: bool, artifact: bool
        ) -> None:
            await store.create(f"chat-{task_id}", task_id)
            await store.finish(task_id, state="done", result="ok")
            at = datetime.now(UTC)
            async with db.transaction() as session:
                if identity:
                    await session.execute(
                        pchi_t.insert().values(
                            task_id=task_id,
                            charge_key="base",
                            migration_id="0056",
                            source="pending_cost",
                            created_at=at,
                        )
                    )
                await session.execute(
                    pc_t.insert().values(
                        task_id=task_id,
                        charge_key="base",
                        chat_id=f"chat-{task_id}",
                        tokens=9,
                        cache_read=0,
                        cache_creation=0,
                        incurred_at=at,
                        history_state=marker,
                        created_at=at,
                        updated_at=at,
                    )
                )
                await session.execute(
                    pce_t.insert().values(
                        task_id=task_id,
                        charge_key="base",
                        event_key="base",
                        chat_id=f"chat-{task_id}",
                        tokens=9,
                        cache_read=0,
                        cache_creation=0,
                        incurred_at=at,
                        created_at=at,
                        updated_at=at,
                    )
                )
                # 旧版运行期新建 native pending 会写 verified 组与 verified_event；
                # 它们不算迁移遗留物。
                await session.execute(
                    pcv_t.insert().values(
                        task_id=task_id, charge_key="base", created_at=at
                    )
                )
                await session.execute(
                    pcve_t.insert().values(
                        task_id=task_id,
                        charge_key="base",
                        event_key="base",
                        created_at=at,
                    )
                )
                if artifact:
                    await session.execute(
                        pcr_t.insert().values(
                            task_id=task_id,
                            charge_key="base",
                            event_key="base",
                            created_at=at,
                        )
                    )

        await seed_task_and_pending("native", None, identity=False, artifact=False)
        await seed_task_and_pending(
            "snapshot-missing", None, identity=True, artifact=False
        )
        await seed_task_and_pending(
            "marker-missing", "legacy", identity=False, artifact=False
        )
        await seed_task_and_pending("artifact", None, identity=False, artifact=True)

        # native post-cutover 旧版新建账无旧物/标记/快照：adopt 为 runtime_adopted。
        async with db.session() as session:
            live = await store.pending_cost_events("native", "base", session=session)
            assert (
                await store.pending_cost_blocked_events(
                    "native", "base", live, session=session
                )
                == set()
            )
        async with db.session() as session:
            history = (
                (
                    await session.execute(
                        select(pch_t).where(pch_t.c.task_id == "native")
                    )
                )
                .mappings()
                .one()
            )
            assert history["origin"] == "runtime_adopted"
            assert history["state"] == "active"

        for task_id in ("snapshot-missing", "marker-missing", "artifact"):
            async with db.session() as session:
                live = await store.pending_cost_events(task_id, "base", session=session)
                blocked = await store.pending_cost_blocked_events(
                    task_id, "base", live, session=session
                )
                assert str(blocked) == "{'base'}", task_id
            await Delegator(
                store, SqlCallbacks(db), _unused_run, cost=cost
            ).flush_pending_callbacks(f"chat-{task_id}")
            entries = await store.pending_cost_entries(task_id=task_id)
            assert [entry["tokens"] for entry in entries] == [9], task_id
            async with db.session() as session:
                history = (
                    (
                        await session.execute(
                            select(pch_t).where(pch_t.c.task_id == task_id)
                        )
                    )
                    .mappings()
                    .first()
                )
                assert history is None, task_id

        await Delegator(
            store, SqlCallbacks(db), _unused_run, cost=cost
        ).flush_pending_callbacks("chat-native")
        assert await cost.used_tokens("delegate") == 9
        assert await store.pending_cost_entries(task_id="native") == []
    finally:
        await db.dispose()


async def test_r30_old_append_does_not_overwrite_history_and_tamper_disputes(
    tmp_path: Path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path.as_posix()}/old-append.db")
    await db.create_all()
    store = SqlDelegate(db)
    try:
        task_id = await store.create("chat-old-add", "old add")
        await store.finish(task_id, state="done", result="ok")
        at = datetime.now(UTC)
        await store.add_pending_cost(
            task_id,
            tokens=9,
            chat_id="chat-old-add",
            cost_key="base",
            incurred_at=at,
            event_key="base:0",
        )
        async with db.session() as session:
            before = dict((await session.execute(select(pch_t))).mappings().one())
        # 旧版把新事件直接写进表：不更新 history / 不重建投影。
        async with db.transaction() as session:
            await session.execute(
                pce_t.insert().values(
                    task_id=task_id,
                    charge_key="base",
                    event_key="base:1",
                    chat_id="chat-old-add",
                    tokens=4,
                    cache_read=0,
                    cache_creation=0,
                    incurred_at=at + timedelta(seconds=1),
                    created_at=at + timedelta(seconds=1),
                    updated_at=at + timedelta(seconds=1),
                )
            )
            await session.execute(
                update(pc_t)
                .where(pc_t.c.task_id == task_id)
                .values(tokens=13, updated_at=at + timedelta(seconds=1))
            )
        async with db.session() as session:
            after = dict((await session.execute(select(pch_t))).mappings().one())
        assert after["revision"] == before["revision"]
        assert after["authorized_events"] == before["authorized_events"]
        assert after["state"] == "active"
        # 新运行期仍以 history 校验通过并允许增量结算，但不会先改历史。
        async with db.session() as session:
            live = await store.pending_cost_events(task_id, "base", session=session)
            assert (
                await store.pending_cost_blocked_events(
                    task_id, "base", live, session=session
                )
                == set()
            )
        # 归因被篡改则立即 disputed，并把兼容投影收回为仅 required 哨兵。
        async with db.transaction() as session:
            await session.execute(
                update(pc_t)
                .where(pc_t.c.task_id == task_id)
                .values(chat_id="other-chat")
            )
        async with db.session() as session:
            live = await store.pending_cost_events(task_id, "base", session=session)
            blocked = await store.pending_cost_blocked_events(
                task_id, "base", live, session=session
            )
            assert blocked == {"base:0"}
        async with db.session() as session:
            row = (await session.execute(select(pch_t))).mappings().one()
            assert row["state"] == "disputed"
            assert (await session.execute(select(pcp_t))).first() is None
            assert (await session.execute(select(pcv_t))).first() is None
            assert (await session.execute(select(pcve_t))).first() is None
    finally:
        await db.dispose()


async def test_r30_capacity_requires_explicit_config_when_row_missing(
    tmp_path: Path,
) -> None:
    db = Database(f"sqlite+aiosqlite:///{tmp_path.as_posix()}/cap.db")
    await db.create_all()
    callbacks = SqlCallbacks(db)
    try:
        chat = "cap-missing"
        await callbacks.add(chat, content="A", source="reminder")
        await callbacks.add(chat, content="B", source="task_completion")
        async with db.transaction() as session:
            await reapply_callback_capacity(db, session, chat)
        assert (await session_rows(db, cb_t, chat)) == {"A": "pending", "B": "pending"}
        async with db.session() as session:
            assert (
                await session.execute(
                    select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat)
                )
            ).scalar_one_or_none() is None

        async with db.transaction() as session:
            await reapply_callback_capacity(db, session, chat, max_pending=1)
        assert (await session_rows(db, cb_t, chat)) == {
            "A": "cancelled",
            "B": "pending",
        }
        async with db.session() as session:
            cap = (
                await session.execute(
                    select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat)
                )
            ).scalar_one()
            assert cap == 1

        # 已有持久行优先：仅 reapply 传入的配置不覆盖它；新配置经
        # add_capped 写入持久行后按新上限生效。
        await callbacks.add(chat, content="C", source="reminder")
        async with db.transaction() as session:
            await reapply_callback_capacity(db, session, chat, max_pending=3)
        assert (await session_rows(db, cb_t, chat)) == {
            "A": "cancelled",
            "B": "pending",
            "C": "cancelled",
        }
        await callbacks.add_capped(chat, content="D", max_pending=3, source="reminder")
        assert (await session_rows(db, cb_t, chat)) == {
            "A": "cancelled",
            "B": "pending",
            "C": "cancelled",
            "D": "pending",
        }
        async with db.session() as session:
            assert (
                await session.execute(
                    select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat)
                )
            ).scalar_one() == 3

        chat_zero = "cap-zero"
        await callbacks.add(chat_zero, content="Z", source="task_completion")
        async with db.transaction() as session:
            await reapply_callback_capacity(db, session, chat_zero, max_pending=0)
        assert (await session_rows(db, cb_t, chat_zero)) == {"Z": "pending"}
        async with db.session() as session:
            assert (
                await session.execute(
                    select(cap_t.c.max_pending).where(cap_t.c.chat_id == chat_zero)
                )
            ).scalar_one() == 0
    finally:
        await db.dispose()


async def session_rows(db: Database, table: Any, chat_id: str) -> dict[str, str]:
    async with db.session() as session:
        rows = (
            (
                await session.execute(
                    select(table.c.state, table.c.payload).where(
                        table.c.chat_id == chat_id
                    )
                )
            )
            .mappings()
            .all()
        )
    result: dict[str, str] = {}
    for row in rows:
        payload = row["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        result[str(payload["content"])] = str(row["state"])
    return result
