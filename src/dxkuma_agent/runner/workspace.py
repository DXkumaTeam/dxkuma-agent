"""会话级工作目录：一个 chat 一个目录，作为回合子进程 cwd 的隔离边界。"""

from __future__ import annotations

import hashlib
import shutil
from datetime import datetime
from pathlib import Path

from dxkuma_agent.domain import ChatKey


def path_for(root: str | Path, chat: ChatKey) -> Path:
    digest = hashlib.sha256(str(chat).encode()).hexdigest()[:24]
    return Path(root) / digest


def ensure(root: str | Path, chat: ChatKey) -> Path:
    path = path_for(root, chat)
    path.mkdir(parents=True, exist_ok=True)
    marker = path / "chat"
    if not marker.exists():
        marker.write_text(str(chat), encoding="utf-8")
    return path


def ensure_delegate(root: str | Path, chat: ChatKey, generation: str) -> Path:
    """委托执行代次独立工作目录，防止失租后新旧执行器相对路径写入相撞。"""
    path = ensure(root, chat) / "delegates" / generation
    path.mkdir(parents=True, exist_ok=True)
    return path


def remove(root: str | Path, chat: ChatKey) -> None:
    shutil.rmtree(path_for(root, chat), ignore_errors=True)


def prune(root: str | Path, before: datetime) -> int:
    """删掉最后修改早于 before 的会话目录；返回删除数。"""
    base = Path(root)
    if not base.exists():
        return 0
    removed = 0
    for child in base.iterdir():
        if not child.is_dir():
            continue
        mtime = datetime.fromtimestamp(child.stat().st_mtime, tz=before.tzinfo)
        if mtime < before:
            shutil.rmtree(child, ignore_errors=True)
            removed += 1
    return removed
