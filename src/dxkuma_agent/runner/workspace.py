"""会话级工作目录：一个 chat 一个目录，作为回合子进程 cwd 的隔离边界。"""

from __future__ import annotations

import asyncio
import hashlib
import os
import shutil
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database


def path_for(root: str | Path, chat: ChatKey) -> Path:
    digest = hashlib.sha256(str(chat).encode()).hexdigest()[:24]
    return Path(root) / digest


def ensure(root: str | Path, chat: ChatKey) -> Path:
    path = path_for(root, chat)
    path.mkdir(parents=True, exist_ok=True)
    marker = path / "chat"
    if not marker.exists():
        marker.write_text(str(chat), encoding="utf-8")
    # 每次回合选定工作目录都刷新会话活跃时间，避免恢复闲置旧会话后被清理。
    os.utime(path, None)
    return path


def ensure_delegate(root: str | Path, chat: ChatKey, generation: str) -> Path:
    """委托执行代次独立工作目录，防止失租后新旧执行器相对路径写入相撞。"""
    chat_path = ensure(root, chat)
    path = chat_path / "delegates" / generation
    path.mkdir(parents=True, exist_ok=True)
    # 新建嵌套代次不会更新 chat 根目录 mtime；显式刷新会话活跃时间。
    os.utime(chat_path, None)
    return path


def remove(root: str | Path, chat: ChatKey) -> None:
    shutil.rmtree(path_for(root, chat), ignore_errors=True)


def prune(
    root: str | Path,
    before: datetime,
    *,
    active_chats: Iterable[ChatKey] = (),
) -> int:
    """删掉最后修改早于 before 的会话目录；跳过正在执行委托的会话。"""
    base = Path(root)
    if not base.exists():
        return 0
    protected = {path_for(root, chat) for chat in active_chats}
    removed = 0
    for child in base.iterdir():
        if not child.is_dir() or child in protected:
            continue
        mtime = datetime.fromtimestamp(child.stat().st_mtime, tz=before.tzinfo)
        if mtime < before:
            shutil.rmtree(child, ignore_errors=True)
            removed += 1
    return removed


async def prune_active(db: Database, root: str | Path, before: datetime) -> int:
    """按数据库仍为 running 的委托行保护活跃代次工作目录（跨实例可见）。"""
    rows = await SqlDelegate(db).running()
    active = [ChatKey.parse(str(row["chat_id"])) for row in rows]
    return await asyncio.to_thread(prune, root, before, active_chats=active)
