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


def _rename_no_replace(source: Path, destination: Path) -> None:
    """原子移动且绝不覆盖目标；目标已出现时抛 FileExistsError。"""
    if os.name == "nt":
        try:
            os.rename(source, destination)
        except FileExistsError as exc:
            raise FileExistsError(f"merge conflict: {destination}") from exc
        return
    try:
        import ctypes
        import errno

        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is not None:
            renameat2.argtypes = [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint,
            ]
            renameat2.restype = ctypes.c_int
            result = renameat2(
                -100,
                os.fsencode(source),
                -100,
                os.fsencode(destination),
                1,
            )
            if result == 0:
                return
            error = ctypes.get_errno()
            if error == errno.EEXIST:
                raise FileExistsError(f"merge conflict: {destination}")
            if error not in (errno.ENOSYS, errno.EINVAL):
                raise OSError(error, os.strerror(error), str(destination))
    except ImportError, OSError:
        pass
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(f"merge conflict: {destination}")
    os.rename(source, destination)


def _restore_claim(hold: Path, source: Path) -> None:
    if source.exists() or source.is_symlink():
        return
    with suppress(OSError):
        _rename_no_replace(hold, source)


def _place_without_overwrite(source: Path, destination: Path) -> None:
    """原子接管源再放到目标，绝不覆盖合并期间活跃写入者生成的文件。

    先尝试硬链接占位；完成比较后把源路径原子改名为私有 hold 再清理，
    因此比较之后源路径即使被编辑器原子替换，新文件也不会被误删。
    无法硬链接时直接把私有 hold 原子改名到目标（不覆盖）。
    """
    if source.is_symlink():
        _rename_no_replace(source, destination)
        return
    linked = False
    try:
        os.link(source, destination)
        linked = True
    except FileExistsError as exc:
        raise FileExistsError(f"merge conflict: {destination}") from exc
    except OSError:
        linked = False
    if linked:
        # 目标已原子占位；比较后再接管源路径，若源已被替换则保留两边并报冲突。
        if not _same_file(source, destination):
            raise FileExistsError(f"merge conflict: {destination}")
        hold = source.with_name(f".{source.name}.{uuid.uuid4().hex}.merged")
        try:
            os.replace(source, hold)
        except OSError as exc:
            raise FileExistsError(f"merge conflict: {destination}") from exc
        try:
            if not _same_file(hold, destination):
                _restore_claim(hold, source)
                raise FileExistsError(f"merge conflict: {destination}")
            hold.unlink()
            if source.exists() or source.is_symlink():
                raise FileExistsError(f"merge conflict: {destination}")
        except BaseException:
            _restore_claim(hold, source)
            raise
        return
    hold = source.with_name(f".{source.name}.{uuid.uuid4().hex}.merged")
    try:
        os.replace(source, hold)
    except OSError as exc:
        raise FileExistsError(f"merge conflict: {destination}") from exc
    try:
        # 源路径已接管为私有 hold；比较后的持续写入仍落在同一 inode 上。
        if not _same_file(hold, hold):
            raise FileExistsError(f"merge conflict: {destination}")
        _rename_no_replace(hold, destination)
        if not _same_file(destination, destination) or (
            source.exists() or source.is_symlink()
        ):
            raise FileExistsError(f"merge conflict: {destination}")
    except BaseException:
        _restore_claim(hold, source)
        raise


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
