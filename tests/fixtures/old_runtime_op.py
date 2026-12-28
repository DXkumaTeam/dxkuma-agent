"""在旧版本源码进程里对一个 PG schema 执行待账操作（真实旧进程兼容测试）。"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime
from typing import Any


async def _unused_run(prompt: str, chat_id: str) -> str:
    return "unused"


def _connect_schema(db: Any, schema: str) -> None:
    if not schema:
        return
    from sqlalchemy import event

    @event.listens_for(db._engine.sync_engine, "connect")
    def _search_path(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute(f'SET search_path TO "{schema}"')
        cursor.close()


async def _main() -> None:
    dsn, schema, mode = sys.argv[1:4]
    from dxkuma_agent.runner.delegator import Delegator
    from dxkuma_agent.storage.callbacks import SqlCallbacks
    from dxkuma_agent.storage.cost import SqlCost
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    db = Database(dsn)
    _connect_schema(db, schema)
    try:
        store = SqlDelegate(db)
        if mode == "flush":
            chat = sys.argv[4]
            delegator = Delegator(
                store, SqlCallbacks(db), _unused_run, cost=SqlCost(db)
            )
            await delegator.flush_pending_callbacks(chat)
        elif mode == "add_pending":
            task_id, tokens, chat, charge_key, event_key, stamp = sys.argv[4:10]
            ok = await store.add_pending_cost(
                task_id,
                tokens=int(tokens),
                chat_id=chat,
                cost_key=charge_key,
                incurred_at=datetime.fromisoformat(stamp),
                event_key=event_key,
            )
            if not ok:
                raise SystemExit("add_pending_cost returned False")
        else:
            raise SystemExit(f"unknown mode: {mode}")
    finally:
        await db.dispose()
    import dxkuma_agent

    print(json.dumps({"module": getattr(dxkuma_agent, "__file__", "")}))


if __name__ == "__main__":
    asyncio.run(_main())
