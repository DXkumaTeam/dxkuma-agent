"""启动恢复：悬挂回合标失败并留注记。"""

from __future__ import annotations

from datetime import UTC, datetime

from dxkuma_agent.ops.audit import AuditSink
from dxkuma_agent.storage.callbacks import SqlCallbacks
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.ingest import SqlIngestJobs
from dxkuma_agent.storage.rounds import SqlRoundStore
from dxkuma_agent.storage.tables import round as round_t


async def recover_stale(db: Database, audit: AuditSink, *, minutes: int = 10) -> int:
    rows = await SqlRoundStore(db).stale(minutes)
    jobs = SqlIngestJobs(db)
    for round_id, chat_id in rows:
        async with db.session() as s:
            await s.execute(
                round_t.update()
                .where(round_t.c.id == round_id)
                .values(state="failed", closed_at=datetime.now(UTC))
            )
        # 另开会话：SQLite 文件库下嵌套事务会自锁。
        await jobs.enqueue(round_id, chat_id, "stale_round")
        await audit.write("round_recovered", round_id=round_id, chat_id=chat_id)
    return len(rows)


async def recover_delegates(
    db: Database,
    audit: AuditSink,
    *,
    now: datetime | None = None,
    max_pending: int = 0,
) -> int:
    """只接管租约已失效的 running 委托，不打断其他实例上的有效执行。"""
    store = SqlDelegate(db)
    at = now or datetime.now(UTC)
    rows = await store.stale_running(at)
    recovered = 0
    for row in rows:
        async with db.transaction() as session:
            await store.lock_chat_forget(row["chat_id"], session=session)
            changed = await store.finish(
                row["id"],
                state="interrupted",
                result=None,
                require_stale=True,
                now=at,
                session=session,
            )
        if not changed:
            continue
        recovered += 1
        await audit.write(
            "delegate_recovered", task_id=row["id"], chat_id=row["chat_id"]
        )
    callbacks = SqlCallbacks(db)
    for row in await store.pending_callbacks():
        content = row.get("result") or "（没有产出结果）"
        try:
            async with db.transaction() as session:
                await store.lock_chat_forget(row["chat_id"], session=session)
                changed = await store.complete_pending_callback(
                    row["id"], session=session
                )
                if changed:
                    await callbacks.add_capped(
                        row["chat_id"],
                        content=content,
                        max_pending=max_pending,
                        meta={"execution_generation": row["id"]},
                        session=session,
                    )
        except Exception:
            continue
        recovered += 1
        await audit.write(
            "delegate_callback_recovered", task_id=row["id"], chat_id=row["chat_id"]
        )
    return recovered
