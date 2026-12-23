import os
from datetime import UTC, datetime, timedelta

from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.runner.workspace import ensure, path_for, prune, remove


def test_paths_are_deterministic_and_distinct(tmp_path) -> None:
    a = ChatKey("onebot12", Scope.GROUP, "g1")
    b = ChatKey("onebot12", Scope.GROUP, "g2")
    assert path_for(tmp_path, a) == path_for(tmp_path, a)
    assert path_for(tmp_path, a) != path_for(tmp_path, b)
    assert path_for(tmp_path, a).parent == tmp_path


def test_ensure_marker_and_remove(tmp_path) -> None:
    chat = ChatKey("onebot12", Scope.PRIVATE, "u:1")
    path = ensure(tmp_path, chat)
    assert path.is_dir()
    assert (path / "chat").read_text(encoding="utf-8") == str(chat)
    (path / "chat").write_text("kept", encoding="utf-8")
    ensure(tmp_path, chat)
    assert (path / "chat").read_text(encoding="utf-8") == "kept"
    remove(tmp_path, chat)
    assert not path.exists()
    remove(tmp_path, chat)


def test_prune_only_old(tmp_path) -> None:
    old = ensure(tmp_path, ChatKey("onebot12", Scope.PRIVATE, "old"))
    new = ensure(tmp_path, ChatKey("onebot12", Scope.PRIVATE, "new"))
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(old, (stamp, stamp))
    assert prune(tmp_path, datetime.now(UTC) - timedelta(days=30)) == 1
    assert not old.exists() and new.exists()
    assert prune(tmp_path / "missing", datetime.now(UTC)) == 0


def test_delegate_generation_refreshes_chat_activity_before_prune(tmp_path) -> None:
    from dxkuma_agent.runner.workspace import ensure_delegate

    chat = ChatKey("onebot12", Scope.GROUP, "delegate-active")
    previous = ensure_delegate(tmp_path, chat, "previous-generation")
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(previous, (stamp, stamp))
    os.utime(previous.parent, (stamp, stamp))
    os.utime(path_for(tmp_path, chat), (stamp, stamp))

    current = ensure_delegate(tmp_path, chat, "current-generation")
    assert current.is_dir()
    assert prune(tmp_path, datetime.now(UTC) - timedelta(days=30)) == 0
    assert current.is_dir()
    assert previous.is_dir()


async def test_ensure_refreshes_existing_workspace_activity_before_prune_active(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.workspace import prune_active
    from dxkuma_agent.storage.engine import Database

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'workspace-ensure-active.db'}")
    await db.create_all()
    try:
        chat = ChatKey("onebot12", Scope.GROUP, "main-chat-resumed")
        path = ensure(tmp_path, chat)
        stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
        os.utime(path, (stamp, stamp))

        ensure(tmp_path, chat)
        assert (
            await prune_active(db, tmp_path, datetime.now(UTC) - timedelta(days=30))
            == 0
        )
        assert path.is_dir()
    finally:
        await db.dispose()


async def test_cleanup_before_prune_active_keeps_running_delegate(
    tmp_path,
) -> None:
    from sqlalchemy import update

    from dxkuma_agent.runner.workspace import ensure_delegate, prune_active
    from dxkuma_agent.storage.cleanup import cleanup
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database
    from dxkuma_agent.storage.tables import delegate_task as dt_t

    class NoopVectors:
        async def delete(self, collection: str, id: str) -> None: ...

    db_path = tmp_path / "workspace-cleanup-active.db"
    db_a = Database(f"sqlite+aiosqlite:///{db_path}")
    db_b = Database(f"sqlite+aiosqlite:///{db_path}")
    await db_a.create_all()
    try:
        chat = ChatKey("onebot12", Scope.GROUP, "delegate-cleanup-running")
        now = datetime.now(UTC)
        task_id = await SqlDelegate(db_a).create(
            str(chat),
            "后台任务",
            lease_until=now + timedelta(hours=1),
        )
        generation = ensure_delegate(tmp_path, chat, task_id)
        stamp = (now - timedelta(days=40)).timestamp()
        os.utime(path_for(tmp_path, chat), (stamp, stamp))
        async with db_a.session() as s:
            await s.execute(
                update(dt_t)
                .where(dt_t.c.id == task_id)
                .values(created_at=now - timedelta(days=40))
            )
        before = now - timedelta(days=30)

        await cleanup(db_b, NoopVectors(), days=30)
        assert await SqlDelegate(db_a).by_id(task_id) is not None
        assert await prune_active(db_b, tmp_path, before) == 0
        assert generation.is_dir()
        assert path_for(tmp_path, chat).is_dir()
    finally:
        await db_a.dispose()
        await db_b.dispose()


async def test_prune_active_excludes_running_delegate_from_other_instance(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.workspace import ensure_delegate, prune_active
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    db_path = tmp_path / "workspace-active.db"
    db_a = Database(f"sqlite+aiosqlite:///{db_path}")
    db_b = Database(f"sqlite+aiosqlite:///{db_path}")
    await db_a.create_all()
    try:
        chat = ChatKey("onebot12", Scope.GROUP, "delegate-running")
        task_id = await SqlDelegate(db_a).create(str(chat), "后台任务")
        generation = ensure_delegate(tmp_path, chat, task_id)
        stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
        os.utime(path_for(tmp_path, chat), (stamp, stamp))
        before = datetime.now(UTC) - timedelta(days=30)

        assert await prune_active(db_b, tmp_path, before) == 0
        assert generation.is_dir()

        assert await SqlDelegate(db_a).finish(task_id, state="done", result="ok")
        assert await prune_active(db_b, tmp_path, before) == 1
        assert not path_for(tmp_path, chat).exists()
    finally:
        await db_a.dispose()
        await db_b.dispose()


async def test_prune_active_deletes_directories_off_event_loop(
    tmp_path, monkeypatch
) -> None:
    import threading

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import prune_active
    from dxkuma_agent.storage.engine import Database

    chat = ChatKey("onebot12", Scope.PRIVATE, "thread-prune")
    old = ensure(tmp_path, chat)
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(old, (stamp, stamp))
    idents: list[int] = []
    original = workspace_mod.shutil.rmtree

    def recording_rmtree(path, ignore_errors: bool = False) -> None:
        idents.append(threading.get_ident())
        original(path, ignore_errors=ignore_errors)

    monkeypatch.setattr(workspace_mod.shutil, "rmtree", recording_rmtree)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        removed = await prune_active(
            db, tmp_path, datetime.now(UTC) - timedelta(days=30)
        )
    finally:
        await db.dispose()
    assert removed == 1
    assert not old.exists()
    assert idents
    assert all(ident != threading.get_ident() for ident in idents)


async def test_prune_active_does_not_delete_concurrently_started_delegate_dir(
    tmp_path, monkeypatch
) -> None:
    import asyncio
    import threading

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import ensure, ensure_delegate, prune_active
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    chat = ChatKey("onebot12", Scope.PRIVATE, "concurrent-start")
    old = ensure(tmp_path, chat)
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(old, (stamp, stamp))
    entered = threading.Event()
    release = threading.Event()
    original = workspace_mod.shutil.rmtree

    def paused_rmtree(path, ignore_errors: bool = False) -> None:
        entered.set()
        release.wait(timeout=5)
        original(path, ignore_errors=ignore_errors)

    monkeypatch.setattr(workspace_mod.shutil, "rmtree", paused_rmtree)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        pruning = asyncio.create_task(
            prune_active(db, tmp_path, datetime.now(UTC) - timedelta(days=30))
        )
        for _ in range(500):
            if entered.is_set():
                break
            await asyncio.sleep(0.01)
        assert entered.is_set()
        task_id = await SqlDelegate(db).create(str(chat), "新委托")
        generation = ensure_delegate(tmp_path, chat, task_id)
        release.set()
        removed = await asyncio.wait_for(pruning, timeout=5)
    finally:
        release.set()
        await db.dispose()
    assert removed in {0, 1}
    assert old.is_dir()
    assert generation.is_dir()


async def test_prune_active_merges_active_delegate_dir_after_rename_and_rebuild(
    tmp_path, monkeypatch
) -> None:
    import asyncio
    import threading

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import ensure_delegate, prune_active
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'workspace-race.db'}")
    await db.create_all()
    chat = ChatKey("onebot12", Scope.PRIVATE, "rename-rebuild-race")
    old = ensure(tmp_path, chat)
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(old, (stamp, stamp))
    at_rename = threading.Event()
    release_rename = threading.Event()
    renamed = threading.Event()
    release_after_rename = threading.Event()
    state = {"paused": False}
    original_replace = workspace_mod.os.replace

    def paused_replace(src, dst):
        if (
            not state["paused"]
            and os.fspath(src) == os.fspath(old)
            and str(dst).endswith(".pruning")
        ):
            state["paused"] = True
            at_rename.set()
            release_rename.wait(timeout=5)
            original_replace(src, dst)
            renamed.set()
            release_after_rename.wait(timeout=5)
            return
        original_replace(src, dst)

    monkeypatch.setattr(workspace_mod.os, "replace", paused_replace)
    try:
        pruning = asyncio.create_task(
            prune_active(db, tmp_path, datetime.now(UTC) - timedelta(days=30))
        )
        for _ in range(500):
            if at_rename.is_set():
                break
            await asyncio.sleep(0.01)
        assert at_rename.is_set()
        task_id = await SqlDelegate(db).create(str(chat), "新委托")
        generation = ensure_delegate(tmp_path, chat, task_id)
        (generation / "work.txt").write_text("active", encoding="utf-8")
        release_rename.set()
        for _ in range(500):
            if renamed.is_set():
                break
            await asyncio.sleep(0.01)
        assert renamed.is_set()
        assert not old.exists()
        ensure(tmp_path, chat)
        release_after_rename.set()
        removed = await asyncio.wait_for(pruning, timeout=5)
        restored_dir = path_for(tmp_path, chat) / "delegates" / task_id
        row = await SqlDelegate(db).by_id(task_id)
        tombstones = [
            child for child in tmp_path.iterdir() if child.name.endswith(".pruning")
        ]
        assert len(tombstones) == 1
        # 活跃执行器仍可能写入改名后的旧目录；保留墓碑，下一轮再合并。
        (tombstones[0] / "delegates" / task_id / "late.txt").write_text(
            "late", encoding="utf-8"
        )
        assert (
            await prune_active(db, tmp_path, datetime.now(UTC) - timedelta(days=30))
            == 0
        )
        assert (restored_dir / "late.txt").read_text(encoding="utf-8") == "late"
        tombstones = [
            child for child in tmp_path.iterdir() if child.name.endswith(".pruning")
        ]
        assert len(tombstones) == 1
        assert await SqlDelegate(db).finish(task_id, state="done", result="ok")
        await prune_active(db, tmp_path, datetime.now(UTC) - timedelta(days=30))
        tombstones = [
            child for child in tmp_path.iterdir() if child.name.endswith(".pruning")
        ]
    finally:
        release_rename.set()
        release_after_rename.set()
        await db.dispose()
    assert removed == 0
    assert row is not None and row["state"] == "running"
    assert (restored_dir / "work.txt").read_text(encoding="utf-8") == "active"
    assert (restored_dir / "late.txt").read_text(encoding="utf-8") == "late"
    assert (path_for(tmp_path, chat) / "chat").read_text(encoding="utf-8") == str(chat)
    assert tombstones == []


async def test_prune_active_reclaims_orphan_tombstone_and_remove_deletes_tombstone(
    tmp_path,
) -> None:
    from dxkuma_agent.runner.workspace import prune_active
    from dxkuma_agent.storage.engine import Database

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'workspace-orphan.db'}")
    await db.create_all()
    chat = ChatKey("onebot12", Scope.PRIVATE, "orphan-tombstone")
    try:
        path = ensure(tmp_path, chat)
        tombstone = tmp_path / f".{path.name}.deadbeef.pruning"
        os.replace(path, tombstone)
        assert (
            await prune_active(db, tmp_path, datetime.now(UTC) + timedelta(days=1)) == 1
        )
        assert not tombstone.exists()

        path = ensure(tmp_path, chat)
        tombstone = tmp_path / f".{path.name}.cafebabe.pruning"
        os.replace(path, tombstone)
        remove(tmp_path, chat)
        assert not tombstone.exists()
        assert not path.exists()
    finally:
        await db.dispose()


async def test_prune_active_merge_conflict_keeps_source_in_tombstone(
    tmp_path, caplog
) -> None:
    import logging

    from dxkuma_agent.runner.workspace import ensure_delegate, prune_active
    from dxkuma_agent.storage.delegate import SqlDelegate
    from dxkuma_agent.storage.engine import Database

    db = Database(f"sqlite+aiosqlite:///{tmp_path / 'workspace-conflict.db'}")
    await db.create_all()
    chat = ChatKey("onebot12", Scope.PRIVATE, "merge-conflict")
    try:
        task_id = await SqlDelegate(db).create(str(chat), "活跃任务")
        generation = ensure_delegate(tmp_path, chat, task_id)
        (generation / "work.txt").write_text("old", encoding="utf-8")
        root = path_for(tmp_path, chat)
        tombstone = tmp_path / f".{root.name}.deadbeef.pruning"
        os.replace(root, tombstone)
        ensure(tmp_path, chat)
        (root / "delegates" / task_id / "work.txt").mkdir(parents=True)

        with caplog.at_level(logging.WARNING):
            removed = await prune_active(
                db, tmp_path, datetime.now(UTC) + timedelta(days=1)
            )
        assert removed == 0
        assert tombstone.is_dir()
        assert (tombstone / "delegates" / task_id / "work.txt").read_text(
            encoding="utf-8"
        ) == "old"
        assert (root / "delegates" / task_id / "work.txt").is_dir()
        assert any("merge conflict" in record.getMessage() for record in caplog.records)
    finally:
        await db.dispose()


def test_merge_tree_rejects_destination_symlink_and_different_file(tmp_path) -> None:
    import pytest

    from dxkuma_agent.runner.workspace import _merge_tree

    outside = tmp_path / "outside"
    outside.mkdir()
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("new", encoding="utf-8")
    target = tmp_path / "target"
    target.mkdir()
    (target / "a.txt").write_text("different", encoding="utf-8")
    with pytest.raises(FileExistsError, match="merge conflict"):
        _merge_tree(source, target)
    assert (source / "a.txt").read_text(encoding="utf-8") == "new"

    linked = tmp_path / "linked"
    if hasattr(os, "symlink"):
        try:
            os.symlink(outside, linked, target_is_directory=True)
        except OSError:
            return
        nested = tmp_path / "nested"
        nested.mkdir()
        (nested / "b.txt").write_text("b", encoding="utf-8")
        with pytest.raises(FileExistsError, match="symlink"):
            _merge_tree(nested, linked)
        assert not (outside / "b.txt").exists()


async def test_prune_and_tombstone_count_only_successful_rmtree(
    tmp_path, monkeypatch
) -> None:
    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import prune_active
    from dxkuma_agent.storage.engine import Database

    chat = ChatKey("onebot12", Scope.PRIVATE, "rmtree-fail")
    path = ensure(tmp_path, chat)
    stamp = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(path, (stamp, stamp))
    original = workspace_mod.shutil.rmtree

    def failing(path, ignore_errors: bool = False) -> None:
        raise OSError("rmtree failed")

    monkeypatch.setattr(workspace_mod.shutil, "rmtree", failing)
    assert prune(tmp_path, datetime.now(UTC) - timedelta(days=30)) == 0
    assert path.is_dir()

    tombstone = tmp_path / f".{path.name}.deadbeef.pruning"
    os.replace(path, tombstone)
    db = Database("sqlite+aiosqlite://")
    await db.create_all()
    try:
        assert (
            await prune_active(db, tmp_path, datetime.now(UTC) + timedelta(days=1)) == 0
        )
    finally:
        await db.dispose()
    assert tombstone.is_dir()
    monkeypatch.setattr(workspace_mod.shutil, "rmtree", original)
    assert prune(tmp_path, datetime.now(UTC) + timedelta(days=1)) == 1
    assert not tombstone.exists()


def test_merge_tree_does_not_overwrite_racing_destination(
    tmp_path, monkeypatch
) -> None:
    import pytest

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import _merge_tree

    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    (source / "work.txt").write_text("source", encoding="utf-8")
    real_link = workspace_mod.os.link
    raced = [False]

    def racing_link(src, dst):
        if not raced[0]:
            raced[0] = True
            (target / "work.txt").write_text("new active contents", encoding="utf-8")
        return real_link(src, dst)

    monkeypatch.setattr(workspace_mod.os, "link", racing_link)
    with pytest.raises(FileExistsError, match="merge conflict"):
        _merge_tree(source, target)
    assert (target / "work.txt").read_text(encoding="utf-8") == "new active contents"
    assert (source / "work.txt").read_text(encoding="utf-8") == "source"


def test_merge_tree_keeps_source_write_racing_final_compare(
    tmp_path, monkeypatch
) -> None:
    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import _merge_tree

    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    (source / "work.txt").write_text("initial", encoding="utf-8")
    real_same = workspace_mod._same_file
    raced = [False]

    def racing_same(left, right):
        matched = real_same(left, right)
        if matched and not raced[0]:
            raced[0] = True
            left.write_text("active later", encoding="utf-8")
        return matched

    monkeypatch.setattr(workspace_mod, "_same_file", racing_same)
    _merge_tree(source, target)
    assert raced[0] is True
    assert (target / "work.txt").read_text(encoding="utf-8") == "active later"


def test_merge_tree_keeps_source_write_racing_final_compare_without_hardlink(
    tmp_path, monkeypatch
) -> None:
    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import _merge_tree

    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    (source / "work.txt").write_text("initial", encoding="utf-8")
    real_same = workspace_mod._same_file
    raced = [False]

    def racing_same(left, right):
        matched = real_same(left, right)
        if matched and not raced[0]:
            raced[0] = True
            left.write_text("active later", encoding="utf-8")
        return matched

    def no_link(src, dst):
        raise OSError("hardlink unsupported")

    monkeypatch.setattr(workspace_mod.os, "link", no_link)
    monkeypatch.setattr(workspace_mod, "_same_file", racing_same)
    _merge_tree(source, target)
    assert raced[0] is True
    assert (target / "work.txt").read_text(encoding="utf-8") == "active later"
    assert not any(source.iterdir())


def test_merge_tree_preserves_source_atomic_replace_after_compare(
    tmp_path, monkeypatch
) -> None:
    import pytest

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import _merge_tree

    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    (source / "work.txt").write_text("initial", encoding="utf-8")
    real_same = workspace_mod._same_file
    raced = [False]

    def racing_same(left, right):
        matched = real_same(left, right)
        if matched and not raced[0]:
            raced[0] = True
            replacement = source / "replacement.txt"
            replacement.write_text("active later", encoding="utf-8")
            os.replace(replacement, source / "work.txt")
        return matched

    monkeypatch.setattr(workspace_mod, "_same_file", racing_same)
    with pytest.raises(FileExistsError, match="merge conflict"):
        _merge_tree(source, target)
    assert raced[0] is True
    assert (source / "work.txt").read_text(encoding="utf-8") == "active later"
    assert (target / "work.txt").read_text(encoding="utf-8") == "initial"


def test_merge_tree_keeps_active_target_without_hardlink(tmp_path, monkeypatch) -> None:
    import pytest

    from dxkuma_agent.runner import workspace as workspace_mod
    from dxkuma_agent.runner.workspace import _merge_tree

    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    (source / "work.txt").write_text("initial", encoding="utf-8")
    real_same = workspace_mod._same_file
    raced = [False]

    def racing_same(left, right):
        matched = real_same(left, right)
        if matched and not raced[0]:
            raced[0] = True
            (target / "work.txt").write_text("active target", encoding="utf-8")
        return matched

    def no_link(src, dst):
        raise OSError("hardlink unsupported")

    monkeypatch.setattr(workspace_mod.os, "link", no_link)
    monkeypatch.setattr(workspace_mod, "_same_file", racing_same)
    with pytest.raises(FileExistsError, match="merge conflict"):
        _merge_tree(source, target)
    assert raced[0] is True
    assert (target / "work.txt").read_text(encoding="utf-8") == "active target"
    assert (source / "work.txt").read_text(encoding="utf-8") == "initial"
