"""本地受权运维入口：显式和解一条 migration_legacy 待账历史。

只允许人工显式调用本脚本；普通 flush/恢复/重试不会自动转 authorized。
需要给出 operator、reason、expected_revision、选定候选来源（或显式事件
JSON）与核对依据；单事务条件更新 + append-only 审计 + 兼容投影，失败全回滚。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
from typing import Any

from sqlalchemy import event

from dxkuma_agent.storage.engine import Database
from dxkuma_agent.storage.pending_history import reconcile_pending_history


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task", required=True)
    parser.add_argument("--charge", default="base")
    parser.add_argument("--expected-revision", type=int, required=True)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--basis", required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--candidate")
    source.add_argument("--events-json", type=Path)
    parser.add_argument("--charge-chat-id")
    parser.add_argument("--charge-incurred-at")
    parser.add_argument("--dsn", default=os.environ.get("DXKUMA_PG_DSN", ""))
    parser.add_argument("--schema", default=os.environ.get("DXKUMA_PG_SCHEMA", ""))
    return parser


async def _main(args: argparse.Namespace) -> dict[str, Any]:
    if not args.dsn:
        raise SystemExit("DXKUMA_PG_DSN or --dsn required")
    db = Database(args.dsn)
    if args.schema:

        @event.listens_for(db._engine.sync_engine, "connect")
        def _search_path(dbapi_connection: Any, _record: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute(f'SET search_path TO "{args.schema}"')
            cursor.close()

    events = None
    if args.events_json is not None:
        loaded = json.loads(args.events_json.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError("events-json must be an object keyed by event_key")
        events = loaded
    charge_facts = None
    if args.charge_chat_id is not None or args.charge_incurred_at is not None:
        charge_facts = {}
        if args.charge_chat_id is not None:
            charge_facts["chat_id"] = args.charge_chat_id
        if args.charge_incurred_at is not None:
            charge_facts["incurred_at"] = args.charge_incurred_at
    try:
        return await reconcile_pending_history(
            db,
            task_id=args.task,
            charge_key=args.charge,
            expected_revision=args.expected_revision,
            operator=args.operator,
            reason=args.reason,
            candidate=args.candidate,
            events=events,
            charge_facts=charge_facts,
            basis=args.basis,
        )
    finally:
        await db.dispose()


def main() -> None:
    args = _parser().parse_args()
    result = asyncio.run(_main(args))
    print(
        json.dumps(
            {
                "task_id": result["task_id"],
                "charge_key": result["charge_key"],
                "revision": result["revision"],
                "state": result["state"],
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
