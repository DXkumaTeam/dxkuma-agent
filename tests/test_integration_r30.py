"""第 30 轮：0056 历史账本、真实旧版进程兼容、cutover 并发与显式和解。"""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import sys
import tarfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from dxkuma_agent.storage import pending_history as ph
from dxkuma_agent.storage.callbacks import (
    SqlCallbacks,
    reapply_callback_capacity,
)
from dxkuma_agent.storage.cost import (
    cost_event_id,
    ledger_cost_key,
)
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.retention_cleanup import (
    DECISION_KEPT,
    DECISION_PENDING,
    ensure_round_decision_kept,
    publish_round_decision,
)
from tests.test_integration_r23 import (
    ADMIN_URL,
    PG_DSN,
    REPO,
    alembic,
    create_schema,
    database_for_schema,
    drop_schema,
)
from tests.test_integration_r27 import (
    _dims,
    _seed_0052,
)
from tests.test_integration_r29 import _exec, _flush, _jsonv

pytestmark = pytest.mark.integration

OLD_COMMITS = {
    "fa89e65": "fa89e65706ed716be9ab0b0d5fea3dd8652dd700",
    "29418fd": "29418fd1e9b2fcaa46ec8df26aadae5565c5a9d6",
}
OLD_SCRIPT = REPO / "tests" / "fixtures" / "old_runtime_op.py"
RECONCILE_SCRIPT = REPO / "scripts" / "reconcile_pending_history.py"


@pytest.fixture(scope="session")
def old_sources(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("r30-old-sources")
    result: dict[str, Path] = {}
    for label, commit in OLD_COMMITS.items():
        probe = subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "--verify", f"{commit}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
        )
        if probe.returncode != 0:
            pytest.skip(
                f"old runtime commit {commit} unavailable; checkout fetch-depth 0"
            )
        archive = subprocess.check_output(
            ["git", "-C", str(REPO), "archive", commit, "src"]
        )
        target = root / label
        target.mkdir()
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(target)
        result[label] = target
    return result


def _run_old(
    source: Path,
    schema: str,
    *args: str,
    timeout: float = 60,
) -> str:
    env = {
        **os.environ,
        "PYTHONPATH": str(source / "src"),
        "DXKUMA_PG_DSN": PG_DSN,
    }
    result = subprocess.run(
        [sys.executable, str(OLD_SCRIPT), PG_DSN, schema, *args],
        cwd=source,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    assert result.returncode == 0, (result.stdout + result.stderr)[-3000:]
    payload = json.loads(result.stdout.strip().splitlines()[-1])
    assert str(source / "src") in str(payload["module"])
    return result.stdout


async def _history(schema: str, task_id: str) -> dict[str, Any] | None:
    rows = await _exec(
        schema,
        "SELECT * FROM pending_cost_history WHERE task_id = $1 AND charge_key = 'base'",
        task_id,
    )
    if not rows:
        return None
    row = dict(rows[0])
    for key in (
        "scope_keys",
        "authorized_events",
        "candidate_events",
        "candidates",
        "charge_facts",
        "paid_cost_ids",
        "paid_total",
        "baseline",
    ):
        row[key] = _jsonv(row.get(key))
    return row


async def _audits(schema: str, task_id: str) -> list[dict[str, Any]]:
    rows = await _exec(
        schema,
        "SELECT revision, actor, action, reason, before, after "
        "FROM pending_cost_history_audit WHERE task_id = $1 "
        "ORDER BY revision, action",
        task_id,
    )
    result = []
    for row in rows:
        item = dict(row)
        item["before"] = _jsonv(item["before"])
        item["after"] = _jsonv(item["after"])
        result.append(item)
    return result


async def _counts(schema: str, task_id: str) -> dict[str, int]:
    result: dict[str, int] = {}
    for table in (
        "pending_cost_proof",
        "pending_cost_proof_required",
        "pending_cost_verified",
        "pending_cost_verified_event",
        "pending_cost_proof_gate",
        "pending_cost_gate_scope",
    ):
        rows = await _exec(
            schema, f"SELECT count(*) AS n FROM {table} WHERE task_id = $1", task_id
        )
        result[table] = int(rows[0]["n"])
    return result


async def _cost_rows(schema: str, task_id: str) -> list[dict[str, Any]]:
    rows = await _exec(
        schema,
        "SELECT id, tokens, cache_read_tokens, cache_creation_tokens, chat_id, "
        "charge_key FROM cost WHERE task_id = $1 ORDER BY id",
        task_id,
    )
    return [dict(row) for row in rows]


async def _marker(schema: str, task_id: str) -> str | None:
    rows = await _exec(
        schema,
        "SELECT history_state FROM pending_cost "
        "WHERE task_id = $1 AND charge_key = 'base'",
        task_id,
    )
    return None if not rows else rows[0]["history_state"]


async def _seed_tasks_for_old_native(schema: str, tasks: list[tuple[str, str]]) -> None:
    now = datetime.now(UTC) - timedelta(minutes=5)
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(f'SET search_path TO "{schema}"')
        for task_id, chat in tasks:
            await conn.execute(
                "INSERT INTO delegate_task (id, chat_id, prompt, state, "
                "forget_version, updated_at) VALUES ($1, $2, 'p', 'done', 0, $3)",
                task_id,
                chat,
                now,
            )
    finally:
        await conn.close()


async def _seed_legacy_mixed(schema: str) -> list[str]:
    cases = [
        {
            "task": "legacy-ok",
            "residual": (41, 0, 0),
            "paid": (9, 0, 0),
            "conflict": "plan",
        },
        {
            "task": "legacy-tampered",
            "residual": (41, 0, 0),
            "paid": (9, 0, 0),
            "conflict": "plan",
        },
        {
            "task": "legacy-missing",
            "residual": (37, 0, 0),
            "paid": (3, 0, 0),
            "conflict": "plan",
        },
        {
            "task": "legacy-conflict",
            "residual": (33, 0, 0),
            "paid": (9, 0, 0),
            "conflict": "legacy",
            "proof": False,
        },
    ]
    await _seed_0052(schema, cases)
    return [str(case["task"]) for case in cases]


async def test_postgres_r30_migration_matrix_isolation_and_idempotent() -> None:
    schema = await create_schema()
    try:
        alembic("upgrade", "0052", schema=schema)
        tasks = await _seed_legacy_mixed(schema)
        alembic("upgrade", "0053", schema=schema)
        await _exec(
            schema,
            "UPDATE pending_cost_proof SET detail = "
            "jsonb_set(detail::jsonb, '{event}', '[999,0,0]'::jsonb) "
            "WHERE task_id = 'legacy-tampered'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof WHERE task_id = 'legacy-missing'",
        )
        # 模拟真实 0055 库（新增 history_state 列尚不存在）。
        await _exec(schema, "ALTER TABLE pending_cost DROP COLUMN history_state")
        alembic("upgrade", "head", schema=schema)
        marker_cols = await _exec(
            schema,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = 'pending_cost' "
            "AND column_name = 'history_state'",
            schema,
        )
        assert len(marker_cols) == 1
        expected_state = {
            "legacy-ok": "legacy_unverified",
            "legacy-tampered": "disputed",
            "legacy-missing": "legacy_unverified",
            "legacy-conflict": "disputed",
        }
        for task_id in tasks:
            history = await _history(schema, task_id)
            assert history is not None
            assert history["origin"] == "migration_legacy"
            assert history["state"] == expected_state[task_id]
            assert history["revision"] == 1
            assert history["authorized_events"] == {}
            assert history["scope_keys"]
            assert await _marker(schema, task_id) == "legacy"
            counts = await _counts(schema, task_id)
            assert counts["pending_cost_proof"] == 0
            assert counts["pending_cost_verified"] == 0
            assert counts["pending_cost_verified_event"] == 0
            assert counts["pending_cost_proof_gate"] == 0
            assert counts["pending_cost_gate_scope"] == 0
            assert counts["pending_cost_proof_required"] == len(history["scope_keys"])
            audits = await _audits(schema, task_id)
            assert [item["action"] for item in audits] == ["legacy_issued"]
            assert audits[0]["actor"] == "migration:0056"
        global_gate = await _exec(
            schema, "SELECT count(*) AS n FROM pending_cost_proof_gate"
        )
        global_scope = await _exec(
            schema, "SELECT count(*) AS n FROM pending_cost_gate_scope"
        )
        assert int(global_gate[0]["n"]) == 0
        assert int(global_scope[0]["n"]) == 0
        identity_before = await _exec(
            schema,
            "SELECT task_id, charge_key, source FROM pending_cost_history_identity "
            "ORDER BY task_id",
        )
        assert {str(row["task_id"]) for row in identity_before} >= set(tasks)

        # 降级 0053 保留增量对象；重升幂等，不再发新审计/身份行。
        alembic("downgrade", "0053", schema=schema)
        version = await _exec(schema, "SELECT version_num FROM alembic_version")
        assert version[0]["version_num"] == "0053"
        alembic("upgrade", "head", schema=schema)
        for task_id in tasks:
            history = await _history(schema, task_id)
            assert history is not None
            assert history["revision"] == 1
            assert history["state"] == expected_state[task_id]
            assert [item["action"] for item in await _audits(schema, task_id)] == [
                "legacy_issued"
            ]
            counts = await _counts(schema, task_id)
            assert counts["pending_cost_proof_required"] == len(history["scope_keys"])
            assert counts["pending_cost_proof"] == 0
        identity_after = await _exec(
            schema,
            "SELECT task_id, charge_key, source FROM pending_cost_history_identity "
            "ORDER BY task_id",
        )
        assert [dict(row) for row in identity_after] == [
            dict(row) for row in identity_before
        ]
    finally:
        await drop_schema(schema)


@pytest.mark.parametrize("version", ["fa89e65", "29418fd"])
async def test_postgres_r30_real_old_versions_block_unresolved_without_growth(
    version: str, old_sources: dict[str, Path]
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        tasks = await _seed_legacy_mixed(schema)
        alembic("upgrade", "0053", schema=schema)
        await _exec(
            schema,
            "UPDATE pending_cost_proof SET detail = "
            "jsonb_set(detail::jsonb, '{event}', '[999,0,0]'::jsonb) "
            "WHERE task_id = 'legacy-tampered'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_proof WHERE task_id = 'legacy-missing'",
        )
        alembic("upgrade", "head", schema=schema)
        before = {}
        for task_id in tasks:
            before[task_id] = (
                await _dims(db, task_id),
                await _cost_rows(schema, task_id),
                await _counts(schema, task_id),
                await _history(schema, task_id),
                await _audits(schema, task_id),
            )
        source = old_sources[version]
        for task_id in tasks:
            _run_old(source, schema, "flush", f"chat-{task_id}")
            assert await _dims(db, task_id) == before[task_id][0], task_id
            assert await _cost_rows(schema, task_id) == before[task_id][1], task_id
            assert await _counts(schema, task_id) == before[task_id][2], task_id
            history = await _history(schema, task_id)
            assert history is not None
            assert history["revision"] == 1
            assert history["state"] in {"legacy_unverified", "disputed"}
            assert history["authorized_events"] == {}
            assert [item["action"] for item in await _audits(schema, task_id)] == [
                "legacy_issued"
            ]
    finally:
        await db.dispose()
        await drop_schema(schema)


@pytest.mark.parametrize("version", ["fa89e65", "29418fd"])
async def test_postgres_r30_real_old_versions_active_settle_and_append(
    version: str, old_sources: dict[str, Path]
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    store = SqlDelegate(db)
    try:
        alembic("upgrade", "head", schema=schema)
        source = old_sources[version]
        at = datetime.now(UTC) - timedelta(seconds=30)
        tasks = []
        for name in ("settle", "append"):
            task_id = f"runtime-{name}-{version}"
            await store.create(f"chat-{task_id}", "p")
            await store.finish(task_id, state="done", result="ok")
            assert await store.add_pending_cost(
                task_id,
                tokens=9,
                chat_id=f"chat-{task_id}",
                cost_key="base",
                incurred_at=at,
                event_key="base",
            )
            tasks.append(task_id)
        settle_id, append_id = tasks
        settle_before = await _history(schema, settle_id)
        append_before = await _history(schema, append_id)
        assert settle_before is not None and settle_before["state"] == "active"
        assert append_before is not None and append_before["state"] == "active"

        # 旧版写入同账新事件：只写自己的表，不改已签发 history。
        _run_old(
            source,
            schema,
            "add_pending",
            append_id,
            "4",
            f"chat-{append_id}",
            "base",
            "base:1",
            (at + timedelta(seconds=1)).isoformat(),
        )
        append_mid = await _history(schema, append_id)
        assert append_mid is not None
        assert append_mid["revision"] == append_before["revision"]
        assert append_mid["authorized_events"] == append_before["authorized_events"]
        assert append_mid["state"] == "active"

        # 旧版消费 active 运行期投影并结清，不覆盖 history。
        _run_old(source, schema, "flush", f"chat-{settle_id}")
        settle_pending, settle_paid = await _dims(db, settle_id)
        assert settle_pending == ()
        assert sum(row[0] for row in settle_paid) == 9
        settle_after = await _history(schema, settle_id)
        assert settle_after is not None
        assert settle_after["revision"] == settle_before["revision"]
        assert settle_after["state"] == "active"
        assert settle_after["authorized_events"] == settle_before["authorized_events"]
        assert [item["action"] for item in await _audits(schema, settle_id)] == [
            "issued"
        ]

        _run_old(source, schema, "flush", f"chat-{append_id}")
        append_pending, append_paid = await _dims(db, append_id)
        assert append_pending == ()
        assert sum(row[0] for row in append_paid) == 13
        append_after = await _history(schema, append_id)
        assert append_after is not None
        assert append_after["revision"] == append_before["revision"]
        assert append_after["authorized_events"] == append_before["authorized_events"]

        # 新运行期补写同账新事件：先凭旧 cost witness 收敛 completed，再重签。
        assert await store.add_pending_cost(
            settle_id,
            tokens=4,
            chat_id=f"chat-{settle_id}",
            cost_key="base",
            incurred_at=at + timedelta(seconds=2),
            event_key="base:1",
        )
        reissued = await _history(schema, settle_id)
        assert reissued is not None
        assert reissued["state"] == "active"
        assert reissued["origin"] == "runtime_new"
        assert set(reissued["authorized_events"]) == {"base:1"}
        actions = [item["action"] for item in await _audits(schema, settle_id)]
        assert actions == ["issued", "completed", "reissued"]
        issued_cost = await _exec(
            schema, "SELECT tokens FROM cost WHERE task_id = $1", settle_id
        )
        assert sum(row["tokens"] for row in issued_cost) == 9
        await _flush(db, [f"chat-{settle_id}"])
        settle_pending, settle_paid = await _dims(db, settle_id)
        assert settle_pending == ()
        assert sum(row[0] for row in settle_paid) == 13
        retired = await _history(schema, settle_id)
        assert retired is not None and retired["state"] == "retired"
    finally:
        await db.dispose()
        await drop_schema(schema)


@pytest.mark.parametrize("version", ["fa89e65", "29418fd"])
async def test_postgres_r30_real_old_versions_settle_reconciled_authorized(
    version: str, old_sources: dict[str, Path]
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "reconciled-old",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "reconciled-repair",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await ph.reconcile_pending_history(
            db,
            task_id="reconciled-old",
            charge_key="base",
            expected_revision=1,
            operator="ops-local",
            reason="现场核对 live 事件",
            basis="live_events with paid witness",
            candidate="live_events",
        )
        # 篡改 live/pending，显式选择旧 proof 候选必须把 live 修回授权事实，
        # 否则旧版拿 live 值对 proof 会继续阻塞。
        await _exec(
            schema,
            "UPDATE pending_cost_event SET tokens = 999 "
            "WHERE task_id = 'reconciled-repair'",
        )
        await _exec(
            schema,
            "UPDATE pending_cost SET tokens = 999 WHERE task_id = 'reconciled-repair'",
        )
        await ph.reconcile_pending_history(
            db,
            task_id="reconciled-repair",
            charge_key="base",
            expected_revision=1,
            operator="ops-local",
            reason="按旧 proof 修复被篡改 live",
            basis="proof original facts vs tampered live",
            candidate="proof_events",
        )
        authorized = await _history(schema, "reconciled-old")
        assert authorized is not None
        assert authorized["state"] == "authorized"
        assert authorized["revision"] == 2
        proof = await _exec(
            schema,
            "SELECT detail FROM pending_cost_proof WHERE task_id = 'reconciled-old'",
        )
        assert len(proof) == 1
        detail = _jsonv(proof[0]["detail"])
        assert detail["version"] == 3
        assert detail["event"] == [41, 0, 0]
        assert detail["baseline"] == [50, 0, 0]
        _run_old(old_sources[version], schema, "flush", "chat-reconciled-old")
        pending, paid = await _dims(db, "reconciled-old")
        assert pending == ()
        assert sum(row[0] for row in paid) == 50
        after = await _history(schema, "reconciled-old")
        assert after is not None
        assert after["state"] == "authorized"
        assert after["revision"] == 2
        assert after["authorized_events"] == authorized["authorized_events"]

        repaired = await _history(schema, "reconciled-repair")
        assert repaired is not None
        assert repaired["state"] == "authorized"
        assert repaired["authorized_events"]
        assert all(
            fact["values"] == [41, 0, 0]
            for fact in repaired["authorized_events"].values()
        )
        repair_proof = await _exec(
            schema,
            "SELECT detail FROM pending_cost_proof WHERE task_id = 'reconciled-repair'",
        )
        assert len(repair_proof) == 1
        repair_detail = _jsonv(repair_proof[0]["detail"])
        assert repair_detail["event"] == [41, 0, 0]
        assert repair_detail["baseline"] == [50, 0, 0]
        _run_old(old_sources[version], schema, "flush", "chat-reconciled-repair")
        pending, paid = await _dims(db, "reconciled-repair")
        assert pending == ()
        assert sum(row[0] for row in paid) == 50
        after_repair = await _history(schema, "reconciled-repair")
        assert after_repair is not None
        assert after_repair["state"] == "authorized"
        assert after_repair["revision"] == 2
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r30_reconcile_cli_rollback_and_witness_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "cli-ok",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "witness-only",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "race",
                    "residual": (33, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "rollback-pg",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "head", schema=schema)
        # 投影阶段抛错必须把 PG 事务内的更新+审计一起回滚。
        original_sync = ph.sync_compat_projections

        async def boom(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("projection failed")

        monkeypatch.setattr(ph, "sync_compat_projections", boom)
        with pytest.raises(RuntimeError, match="projection failed"):
            await ph.reconcile_pending_history(
                db,
                task_id="rollback-pg",
                charge_key="base",
                expected_revision=1,
                operator="alice",
                reason="pg atomic check",
                basis="live events",
                candidate="live_events",
            )
        monkeypatch.setattr(ph, "sync_compat_projections", original_sync)
        rolled_back = await _history(schema, "rollback-pg")
        assert rolled_back is not None
        assert rolled_back["state"] == "legacy_unverified"
        assert rolled_back["revision"] == 1
        assert [item["action"] for item in await _audits(schema, "rollback-pg")] == [
            "legacy_issued"
        ]
        assert (await _counts(schema, "rollback-pg"))["pending_cost_proof"] == 0
        # 测试 helper 的 SET search_path 在首个事务内；该事务回滚会把
        # 连接 search_path 一并回滚，换新连接继续后续断言。
        await db.dispose()
        db = database_for_schema(schema)
        env = {**os.environ, "PYTHONPATH": str(REPO)}
        bad = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                str(RECONCILE_SCRIPT),
                "--dsn",
                PG_DSN,
                "--schema",
                schema,
                "--task",
                "cli-ok",
                "--expected-revision",
                "2",
                "--operator",
                "alice",
                "--reason",
                "ledger check",
                "--basis",
                "live matches paid witness",
                "--candidate",
                "live_events",
            ],
            cwd=REPO,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad.returncode != 0
        history = await _history(schema, "cli-ok")
        assert history is not None and history["state"] == "legacy_unverified"
        assert history["revision"] == 1
        assert [item["action"] for item in await _audits(schema, "cli-ok")] == [
            "legacy_issued"
        ]
        ok = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                str(RECONCILE_SCRIPT),
                "--dsn",
                PG_DSN,
                "--schema",
                schema,
                "--task",
                "cli-ok",
                "--expected-revision",
                "1",
                "--operator",
                "alice",
                "--reason",
                "ledger check",
                "--basis",
                "live matches paid witness",
                "--candidate",
                "live_events",
            ],
            cwd=REPO,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert ok.returncode == 0, f"{ok.stdout}{ok.stderr}"[-2000:]
        output = json.loads(ok.stdout.strip())
        assert output == {
            "task_id": "cli-ok",
            "charge_key": "base",
            "revision": 2,
            "state": "authorized",
        }
        history = await _history(schema, "cli-ok")
        assert history is not None and history["state"] == "authorized"
        audits = await _audits(schema, "cli-ok")
        assert [item["action"] for item in audits] == ["legacy_issued", "reconciled"]
        assert audits[1]["actor"] == "ops:alice"
        assert audits[1]["after"]["selected"] == "live_events"
        assert audits[1]["after"]["basis"] == "live matches paid witness"
        counts = await _counts(schema, "cli-ok")
        assert counts["pending_cost_proof"] == 1
        assert counts["pending_cost_verified"] == 1
        assert counts["pending_cost_verified_event"] == 1
        assert counts["pending_cost_proof_gate"] == 0
        assert counts["pending_cost_gate_scope"] == 0

        # legacy scope key 已无 live，但存在确定性 cost witness：只记 completed，
        # 不把候选自动升级为 authorized。
        witness_history = await _history(schema, "witness-only")
        assert witness_history is not None
        key = str(witness_history["scope_keys"][0])
        fact = witness_history["candidate_events"][key]
        at = datetime.fromisoformat(fact["incurred_at"])
        witness_id = cost_event_id("witness-only", ledger_cost_key("base", key))
        await _exec(
            schema,
            "INSERT INTO cost (id, pool, amount, tokens, cache_read_tokens, "
            "cache_creation_tokens, task_id, chat_id, charge_key, created_at) "
            "VALUES ($1, 'delegate', 0.0, 37, 0, 0, 'witness-only', $2, 'base', $3)",
            witness_id,
            fact["chat_id"],
            at,
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_event WHERE task_id = 'witness-only'",
        )
        store = SqlDelegate(db)
        async with db.session() as session:
            blocked = await store.pending_cost_blocked_events(
                "witness-only", "base", [], session=session
            )
            assert blocked == set()
        after_witness = await _history(schema, "witness-only")
        assert after_witness is not None
        assert after_witness["state"] == "retired"
        assert after_witness["origin"] == "migration_legacy"
        assert after_witness["authorized_events"] == {}
        audits = await _audits(schema, "witness-only")
        assert [item["action"] for item in audits] == [
            "legacy_issued",
            "completed",
        ]
        assert audits[1]["actor"] == "witness"
        assert audits[1]["after"]["state"] == "retired"
        assert audits[1]["after"]["origin"] == "migration_legacy"
        counts = await _counts(schema, "witness-only")
        assert counts["pending_cost_proof"] == 0
        assert counts["pending_cost_verified"] == 0
        assert counts["pending_cost_proof_required"] == 0

        # 同时到达的显式和解：只能一个成功，另一个按 revision 冲突失败。
        db2 = database_for_schema(schema)

        async def attempt(name: str) -> str:
            try:
                await ph.reconcile_pending_history(
                    db if name == "a" else db2,
                    task_id="race",
                    charge_key="base",
                    expected_revision=1,
                    operator=name,
                    reason=f"operator {name}",
                    basis="live events",
                    candidate="live_events",
                )
                return "ok"
            except (RuntimeError, ValueError) as exc:
                return f"error:{exc}"

        results = await asyncio.gather(attempt("a"), attempt("b"))
        assert sum(1 for item in results if item == "ok") == 1
        assert sum(1 for item in results if item.startswith("error:")) == 1
        await db2.dispose()
        race_audits = await _audits(schema, "race")
        assert [item["action"] for item in race_audits] == [
            "legacy_issued",
            "reconciled",
        ]
        race_history = await _history(schema, "race")
        assert race_history is not None
        assert race_history["revision"] == 2
        assert race_history["state"] == "authorized"
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r30_cutover_concurrent_old_writer_and_adoption(
    old_sources: dict[str, Path],
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0055", schema=schema)
        await _exec(schema, "ALTER TABLE pending_cost DROP COLUMN history_state")
        await _seed_tasks_for_old_native(
            schema,
            [
                ("cutover-waiting", "chat-waiting"),
                ("cutover-post-29418fd", "chat-post-29418fd"),
                ("cutover-post-fa89e65", "chat-post-fa89e65"),
            ],
        )
        at = datetime.now(UTC) - timedelta(minutes=4)
        conn = await asyncpg.connect(ADMIN_URL)
        migration_task: asyncio.Task[None] | None = None
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute("BEGIN")
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, created_at, updated_at) "
                "VALUES ('cutover-waiting', 'base', 'chat-waiting', "
                "9, 0, 0, $1, $1, $1)",
                at,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES "
                "('cutover-waiting', 'base', 'base', 'chat-waiting', "
                "9, 0, 0, $1, $1, $1)",
                at,
            )
            migration_task = asyncio.create_task(
                asyncio.to_thread(alembic, "upgrade", "head", schema=schema)
            )
            deadline = time.monotonic() + 20
            waiting = 0
            while time.monotonic() < deadline:
                if migration_task.done():
                    break
                locks = await conn.fetch(
                    "SELECT count(*) AS n FROM pg_locks l "
                    "JOIN pg_class c ON c.oid = l.relation "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND c.relname = 'pending_cost' "
                    "AND NOT l.granted",
                    schema,
                )
                waiting = int(locks[0]["n"])
                if waiting:
                    break
                await asyncio.sleep(0.05)
            assert waiting > 0
            assert not migration_task.done()
            await conn.execute("COMMIT")
            await asyncio.wait_for(migration_task, 60)
        finally:
            await conn.close()
            if migration_task is not None and not migration_task.done():
                migration_task.cancel()

        history = await _history(schema, "cutover-waiting")
        assert history is not None
        assert history["origin"] == "migration_legacy"
        assert history["state"] == "legacy_unverified"
        identity = await _exec(
            schema,
            "SELECT 1 FROM pending_cost_history_identity "
            "WHERE task_id = 'cutover-waiting'",
        )
        assert identity
        assert await _marker(schema, "cutover-waiting") == "legacy"
        counts = await _counts(schema, "cutover-waiting")
        assert counts["pending_cost_proof_required"] == 1
        assert counts["pending_cost_proof"] == 0
        assert counts["pending_cost_verified"] == 0

        # cutover 提交后旧进程再写新账：不在快照身份内，由新运行期 adopt。
        for label, task_id, chat in (
            ("29418fd", "cutover-post-29418fd", "chat-post-29418fd"),
            ("fa89e65", "cutover-post-fa89e65", "chat-post-fa89e65"),
        ):
            _run_old(
                old_sources[label],
                schema,
                "add_pending",
                task_id,
                "9",
                chat,
                "base",
                "base",
                at.isoformat(),
            )
            post_identity = await _exec(
                schema,
                "SELECT 1 FROM pending_cost_history_identity WHERE task_id = $1",
                task_id,
            )
            assert not post_identity
            store = SqlDelegate(db)
            async with db.session() as session:
                live = await store.pending_cost_events(task_id, "base", session=session)
                assert (
                    await store.pending_cost_blocked_events(
                        task_id, "base", live, session=session
                    )
                    == set()
                )
            post_history = await _history(schema, task_id)
            assert post_history is not None
            assert post_history["origin"] == "runtime_adopted"
            assert post_history["state"] == "active"
            await _flush(db, [chat])
            pending, paid = await _dims(db, task_id)
            assert pending == ()
            assert sum(row[0] for row in paid) == 9
            retired = await _history(schema, task_id)
            assert retired is not None and retired["state"] == "retired"
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r30_snapshot_missing_history_and_marker_fail_closed(
    old_sources: dict[str, Path],
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "0052", schema=schema)
        await _seed_0052(
            schema,
            [
                {
                    "task": "missing-history",
                    "residual": (41, 0, 0),
                    "paid": (9, 0, 0),
                    "conflict": "plan",
                },
                {
                    "task": "missing-marker",
                    "residual": (37, 0, 0),
                    "paid": (3, 0, 0),
                    "conflict": "plan",
                },
            ],
        )
        alembic("upgrade", "head", schema=schema)
        await _exec(
            schema,
            "DELETE FROM pending_cost_history WHERE task_id = 'missing-history'",
        )
        await _exec(
            schema,
            "UPDATE pending_cost SET history_state = NULL "
            "WHERE task_id = 'missing-history'",
        )
        await _exec(
            schema,
            "DELETE FROM pending_cost_history WHERE task_id = 'missing-marker'",
        )
        before = {
            task: (await _dims(db, task), await _cost_rows(schema, task))
            for task in ("missing-history", "missing-marker")
        }
        for task in ("missing-history", "missing-marker"):
            async with db.session() as session:
                store = SqlDelegate(db)
                live = await store.pending_cost_events(task, "base", session=session)
                blocked = await store.pending_cost_blocked_events(
                    task, "base", live, session=session
                )
                assert blocked
            await _flush(db, [f"chat-{task}"])
            assert await _dims(db, task) == before[task][0]
            assert await _cost_rows(schema, task) == before[task][1]
            assert await _history(schema, task) is None
        old_before = {
            task: (await _dims(db, task), await _cost_rows(schema, task))
            for task in ("missing-history", "missing-marker")
        }
        for version in ("fa89e65", "29418fd"):
            for task in ("missing-history", "missing-marker"):
                _run_old(old_sources[version], schema, "flush", f"chat-{task}")
                assert await _dims(db, task) == old_before[task][0]
                assert await _cost_rows(schema, task) == old_before[task][1]
    finally:
        await db.dispose()
        await drop_schema(schema)


@pytest.mark.parametrize("marker", [None, "legacy", "runtime"])
async def test_postgres_r30_marker_without_history_fails_closed(
    marker: str | None,
) -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        await _seed_tasks_for_old_native(schema, [("marker-only", "chat-marker")])
        at = datetime.now(UTC) - timedelta(minutes=2)
        conn = await asyncpg.connect(ADMIN_URL)
        try:
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(
                "INSERT INTO pending_cost_history_identity (task_id, charge_key, "
                "migration_id, source, created_at) VALUES "
                "('marker-only', 'base', '0056', 'pending_cost', $1)",
                at,
            )
            await conn.execute(
                "INSERT INTO pending_cost (task_id, charge_key, chat_id, tokens, "
                "cache_read, cache_creation, incurred_at, history_state, created_at, "
                "updated_at) VALUES ('marker-only', 'base', 'chat-marker', 9, 0, 0, "
                "$1, $2, $1, $1)",
                at,
                marker,
            )
            await conn.execute(
                "INSERT INTO pending_cost_event (task_id, charge_key, event_key, "
                "chat_id, tokens, cache_read, cache_creation, incurred_at, "
                "created_at, updated_at) VALUES "
                "('marker-only', 'base', 'base', 'chat-marker', 9, 0, 0, $1, $1, $1)",
                at,
            )
        finally:
            await conn.close()
        before = (
            await _dims(db, "marker-only"),
            await _cost_rows(schema, "marker-only"),
        )
        await _flush(db, ["chat-marker"])
        assert await _dims(db, "marker-only") == before[0]
        assert await _cost_rows(schema, "marker-only") == before[1]
        assert await _history(schema, "marker-only") is None
    finally:
        await db.dispose()
        await drop_schema(schema)


async def test_postgres_r30_capacity_missing_row_requires_explicit_config() -> None:
    schema = await create_schema()
    db = database_for_schema(schema)
    try:
        alembic("upgrade", "head", schema=schema)
        callbacks = SqlCallbacks(db)

        chat = "cap-explicit"
        await publish_round_decision(db, "round-cap", chat, DECISION_PENDING)
        await callbacks.add(chat, content="A")
        await asyncio.sleep(0.01)
        await callbacks.add(chat, content="B", origin_round_id="round-cap")
        await _exec(schema, "DELETE FROM callback_capacity WHERE chat_id = $1", chat)
        await publish_round_decision(
            db, "round-cap", chat, DECISION_KEPT, max_pending=1
        )
        rows = await _exec(
            schema,
            "SELECT payload, state FROM callback WHERE chat_id = $1",
            chat,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"A": "cancelled", "B": "pending"}
        cap = await _exec(
            schema,
            "SELECT max_pending FROM callback_capacity WHERE chat_id = $1",
            chat,
        )
        assert int(cap[0]["max_pending"]) == 1

        # 缺行且调用方不给配置：保守不动，不猜可见数量，也不物化容量行。
        chat2 = "cap-conservative"
        await publish_round_decision(db, "round-cons", chat2, DECISION_PENDING)
        await callbacks.add(chat2, content="A2")
        await asyncio.sleep(0.01)
        await callbacks.add(chat2, content="B2", origin_round_id="round-cons")
        await publish_round_decision(db, "round-cons", chat2, DECISION_KEPT)
        rows = await _exec(
            schema,
            "SELECT payload, state FROM callback WHERE chat_id = $1",
            chat2,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"A2": "pending", "B2": "pending"}
        cap2 = await _exec(
            schema,
            "SELECT max_pending FROM callback_capacity WHERE chat_id = $1",
            chat2,
        )
        assert cap2 == []

        # ensure_round_decision_kept 同样显式物化缺行并裁剪。
        chat3 = "cap-ensure"
        await publish_round_decision(db, "round-ensure", chat3, DECISION_PENDING)
        for index in range(4):
            await callbacks.add(
                chat3,
                content=f"E{index}",
                origin_round_id="round-ensure",
                source="reminder" if index < 2 else "task_completion",
            )
            await asyncio.sleep(0.005)
        await ensure_round_decision_kept(db, "round-ensure", chat3, max_pending=2)
        rows = await _exec(
            schema,
            "SELECT payload, state FROM callback WHERE chat_id = $1",
            chat3,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {
            "E0": "cancelled",
            "E1": "cancelled",
            "E2": "pending",
            "E3": "pending",
        }
        cap3 = await _exec(
            schema,
            "SELECT max_pending FROM callback_capacity WHERE chat_id = $1",
            chat3,
        )
        assert int(cap3[0]["max_pending"]) == 2

        # 已有持久行优先于 reapply 的显式配置；新配置经 add_capped 写入后生效。
        chat4 = "cap-existing"
        await _exec(
            schema,
            "INSERT INTO callback_capacity (chat_id, max_pending, updated_at) "
            "VALUES ($1, 0, now())",
            chat4,
        )
        await callbacks.add(chat4, content="X")
        await callbacks.add(chat4, content="Y")
        async with db.transaction() as session:
            await reapply_callback_capacity(db, session, chat4, max_pending=1)
        rows = await _exec(
            schema,
            "SELECT payload, state FROM callback WHERE chat_id = $1",
            chat4,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"X": "pending", "Y": "pending"}
        cap4 = await _exec(
            schema,
            "SELECT max_pending FROM callback_capacity WHERE chat_id = $1",
            chat4,
        )
        assert int(cap4[0]["max_pending"]) == 0
        await callbacks.add_capped(
            chat4, content="Z", max_pending=2, source="task_completion"
        )
        rows = await _exec(
            schema,
            "SELECT payload, state FROM callback WHERE chat_id = $1",
            chat4,
        )
        states = {_jsonv(row["payload"])["content"]: str(row["state"]) for row in rows}
        assert states == {"X": "cancelled", "Y": "pending", "Z": "pending"}
        cap4 = await _exec(
            schema,
            "SELECT max_pending FROM callback_capacity WHERE chat_id = $1",
            chat4,
        )
        assert int(cap4[0]["max_pending"]) == 2
    finally:
        await db.dispose()
        await drop_schema(schema)
