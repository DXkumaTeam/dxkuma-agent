"""会话级工作目录：一个 chat 一个目录，作为回合子进程 cwd 的隔离边界。"""

from __future__ import annotations

import asyncio
import filecmp
import hashlib
import logging
import os
import shutil
import uuid
from collections.abc import Iterable
from contextlib import suppress
from datetime import datetime
from pathlib import Path

from dxkuma_agent.domain import ChatKey
from dxkuma_agent.storage.delegate import SqlDelegate
from dxkuma_agent.storage.engine import Database

logger = logging.getLogger(__name__)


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


def _tombstone_original_name(name: str) -> str | None:
    if not (name.startswith(".") and name.endswith(".pruning")):
        return None
    middle = name[1 : -len(".pruning")]
    original, dot, marker = middle.rpartition(".")
    if not original or not dot or not marker:
        return None
    return original


def _remove_tree(path: Path) -> bool:
    """删除一个目录或链接；只有确认目标已经不存在才算成功。"""
    try:
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)
        else:
            return True
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return not path.exists()


def remove(root: str | Path, chat: ChatKey) -> None:
    target = path_for(root, chat)
    _remove_tree(target)
    base = Path(root)
    try:
        children = list(base.iterdir())
    except OSError:
        return
    for child in children:
        if child.is_dir() and _tombstone_original_name(child.name) == target.name:
            _remove_tree(child)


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
        if mtime < before and _remove_tree(child):
            removed += 1
    return removed


def _claim_expired(
    root: str | Path, before: datetime, protected: set[Path]
) -> list[tuple[Path, Path, str]]:
    base = Path(root)
    if not base.exists():
        return []
    claimed: list[tuple[Path, Path, str]] = []
    for child in base.iterdir():
        if not child.is_dir() or child in protected:
            continue
        if child.name.endswith(".pruning"):
            continue
        try:
            mtime = datetime.fromtimestamp(child.stat().st_mtime, tz=before.tzinfo)
        except OSError:
            continue
        if mtime >= before:
            continue
        tombstone = child.with_name(f".{child.name}.{uuid.uuid4().hex[:8]}.pruning")
        try:
            # 先原子改名摘除旧目录，后续即使 ensure_delegate 刷新/重建同名
            # 目录，删除的也只是这个墓碑，不会伤到新活跃目录。
            os.replace(child, tombstone)
        except OSError:
            continue
        claimed.append((child, tombstone, child.name))
    return claimed


def _collect_tombstones(root: str | Path) -> list[tuple[Path, Path, str]]:
    base = Path(root)
    if not base.exists():
        return []
    found: list[tuple[Path, Path, str]] = []
    try:
        children = list(base.iterdir())
    except OSError:
        return []
    for child in children:
        if not child.is_dir():
            continue
        original_name = _tombstone_original_name(child.name)
        if original_name is None:
            continue
        found.append((base / original_name, child, original_name))
    return found


def _same_file(left: Path, right: Path) -> bool:
    if left.is_symlink() or right.is_symlink():
        return (
            left.is_symlink()
            and right.is_symlink()
            and os.readlink(left) == os.readlink(right)
        )
    if not left.is_file() or not right.is_file():
        return False
    try:
        if left.stat().st_size != right.stat().st_size:
            return False
        return filecmp.cmp(left, right, shallow=False)
    except OSError:
        return False


def _place_without_overwrite(source: Path, destination: Path) -> None:
    """原子创建目标，绝不覆盖合并期间活跃写入者刚生成的文件。

    普通文件优先直接用硬链接原子占位，使源文件与目标共享同一底层文件；
    活跃执行器继续写入源文件时，目标会一并保留新增内容。无法硬链接时
    退回独占创建副本，并在移走源文件前复核两边一致。
    """
    if source.is_symlink():
        try:
            os.symlink(
                os.readlink(source),
                destination,
                target_is_directory=source.is_dir(),
            )
        except FileExistsError as exc:
            raise FileExistsError(f"merge conflict: {destination}") from exc
        if not _same_file(source, destination):
            raise FileExistsError(f"merge conflict: {destination}")
        source.unlink()
        return
    linked = False
    try:
        os.link(source, destination)
        linked = True
    except FileExistsError as exc:
        raise FileExistsError(f"merge conflict: {destination}") from exc
    except OSError:
        linked = False
    if not linked:
        temp = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.merge")
        try:
            shutil.copy2(source, temp)
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0)
            try:
                fd = os.open(destination, flags)
            except FileExistsError as exc:
                raise FileExistsError(f"merge conflict: {destination}") from exc
            try:
                with (
                    os.fdopen(fd, "wb") as target_file,
                    temp.open("rb") as src_file,
                ):
                    shutil.copyfileobj(src_file, target_file)
                with suppress(OSError):
                    shutil.copystat(temp, destination)
            except BaseException:
                with suppress(OSError):
                    destination.unlink()
                raise
        finally:
            with suppress(OSError):
                temp.unlink()
        hold = source.with_name(f".{source.name}.{uuid.uuid4().hex}.merged")
        os.replace(source, hold)
        for _ in range(3):
            shutil.copy2(hold, destination)
            if _same_file(hold, destination) and _same_file(hold, destination):
                break
        else:
            raise FileExistsError(f"merge conflict: {destination}")
        hold.unlink()
        return
    # 目标已原子占位；在移走源文件前复核目标是否被活跃写入者替换，
    # 冲突时两边内容都保留并报错。硬链接模式下源文件后续原地写入同样
    # 会落入目标文件，不会在删除源路径时丢失新增内容。
    if not _same_file(source, destination):
        raise FileExistsError(f"merge conflict: {destination}")
    source.unlink()


def _merge_tree(source: Path, target: Path) -> None:
    if target.is_symlink():
        raise FileExistsError(f"merge target is a symlink: {target}")
    target.mkdir(parents=True, exist_ok=True)
    for child in source.iterdir():
        destination = target / child.name
        if child.is_dir() and not child.is_symlink():
            if destination.is_symlink():
                raise FileExistsError(
                    f"merge conflict (symlink destination): {destination}"
                )
            if destination.exists() and not destination.is_dir():
                raise FileExistsError(
                    f"merge conflict (file vs directory): {destination}"
                )
            _merge_tree(child, destination)
        elif destination.is_symlink() or destination.exists():
            if not _same_file(child, destination):
                raise FileExistsError(f"merge conflict: {destination}")
        else:
            _place_without_overwrite(child, destination)


def _finish_claimed(
    claimed: list[tuple[Path, Path, str]],
    active_tasks: dict[str, set[str]],
) -> int:
    removed = 0
    for original, tombstone, name in claimed:
        if not tombstone.exists():
            continue
        if name in active_tasks:
            try:
                if not original.exists():
                    os.replace(tombstone, original)
                    continue
                dest_root = original / "delegates"
                if original.is_symlink() or dest_root.is_symlink():
                    logger.warning(
                        "workspace merge conflict for %s: symlink destination path",
                        name,
                    )
                    continue
                for task_id in sorted(active_tasks.get(name, set())):
                    source = tombstone / "delegates" / task_id
                    if not source.exists():
                        continue
                    try:
                        _merge_tree(source, dest_root / task_id)
                    except OSError as exc:
                        # 冲突时保留墓碑与原始文件，下一轮清理或人工恢复仍可见。
                        logger.warning(
                            "workspace merge conflict for %s task %s: %s",
                            name,
                            task_id,
                            exc,
                        )
                # 活跃执行器可能仍向已改名的旧目录写入，墓碑保留到任务结束
                # 后下一轮清理再合并回收。
                continue
            except OSError as exc:
                logger.warning("workspace merge failed for %s: %s", name, exc)
                continue
        if original.exists():
            try:
                _merge_tree(tombstone, original)
            except OSError as exc:
                logger.warning("workspace merge conflict for %s: %s", name, exc)
                continue
        if _remove_tree(tombstone):
            removed += 1
    return removed


async def prune_active(db: Database, root: str | Path, before: datetime) -> int:
    """按数据库仍为 running 的委托行保护活跃代次工作目录（跨实例可见）。"""
    rows = await SqlDelegate(db).running()
    active = [ChatKey.parse(str(row["chat_id"])) for row in rows]
    protected = {path_for(root, chat) for chat in active}
    orphans = await asyncio.to_thread(_collect_tombstones, root)
    claimed = await asyncio.to_thread(_claim_expired, root, before, protected)
    if not claimed and not orphans:
        return 0
    rows = await SqlDelegate(db).running()
    active_tasks: dict[str, set[str]] = {}
    for row in rows:
        name = path_for(root, ChatKey.parse(str(row["chat_id"]))).name
        active_tasks.setdefault(name, set()).add(str(row["id"]))
    return await asyncio.to_thread(_finish_claimed, [*orphans, *claimed], active_tasks)
