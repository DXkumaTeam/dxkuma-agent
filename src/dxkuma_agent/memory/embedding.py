"""embedding 端口（实现见 runner/side_llm.AnyLlmEmbedder）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import tempfile
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from sqlalchemy.engine import make_url

METER: ContextVar[list[int] | None] = ContextVar("embed_tokens", default=None)
EMBEDDING_CHARGE_WAIT_SECONDS = 2.0
logger = logging.getLogger(__name__)


class Embedder(Protocol):
    async def embed(self, texts: list[str]) -> list[list[float]]: ...


@contextmanager
def embed_meter() -> Generator[list[int]]:
    """收集当前任务内 embedding 的 token 用量，供调用方记账。"""
    sink: list[int] = [0]
    token = METER.set(sink)
    try:
        yield sink
    finally:
        METER.reset(token)


def report_tokens(tokens: int) -> None:
    sink = METER.get()
    if sink is not None and tokens > 0:
        sink[0] += tokens


async def admit_embedding(
    cost,
    *,
    cap: int,
    chat_id: str,
    path: str = "",
    audit=None,
) -> bool:
    """embedding 池统一准入：超预算写审计并拒绝，不改变原有预算语义。"""
    if cost is None:
        return True
    if await cost.over("embedding", cap):
        if audit is not None:
            await audit.write(
                "cost_rejected",
                chat_id=chat_id,
                pool="embedding",
                path=path,
            )
        return False
    return True


def resolve_embedding_outbox_dir(
    cost, explicit: str | Path | None = None
) -> Path | None:
    """为已发生的 embedding 费用事实选一个跨重启保留的本地目录。"""
    if explicit is not None:
        return Path(explicit)
    configured = os.environ.get("DXKUMA_EMBEDDING_OUTBOX_DIR")
    if configured:
        return Path(configured)
    db_obj = getattr(cost, "_db", None)
    dsn = getattr(db_obj, "dsn", None)
    if not isinstance(dsn, str) or not dsn:
        return None
    try:
        url = make_url(dsn)
    except Exception:
        url = None
    if url is not None and url.get_backend_name() == "sqlite":
        database = url.database
        if not database or database == ":memory:":
            return None
        path = Path(database)
        return path.parent / f".{path.name}.embedding-cost-outbox"
    digest = hashlib.sha256(dsn.encode("utf-8")).hexdigest()[:16]
    data_dir = os.environ.get("DXKUMA_DATA_DIR")
    if data_dir:
        return Path(data_dir) / f"embedding-cost-outbox-{digest}"
    persistent = Path("/app/data")
    if persistent.is_dir():
        return persistent / f"embedding-cost-outbox-{digest}"
    return Path(tempfile.gettempdir()) / f"dxkuma-embedding-cost-outbox-{digest}"


def resolve_embedding_outbox_dirs(
    cost, explicit: str | Path | None = None
) -> list[Path]:
    """返回主目录与故障后备目录；任一可写即可留下可重放费用事实。"""
    candidates: list[Path] = []

    def add(directory: Path | None) -> None:
        if directory is not None and directory not in candidates:
            candidates.append(directory)

    requested = resolve_embedding_outbox_dir(cost, explicit)
    add(requested)
    default = resolve_embedding_outbox_dir(cost, None)
    add(default)
    db_obj = getattr(cost, "_db", None)
    dsn = getattr(db_obj, "dsn", None)
    digest = hashlib.sha256(
        dsn.encode("utf-8") if isinstance(dsn, str) and dsn else b"local"
    ).hexdigest()[:16]
    add(Path(tempfile.gettempdir()) / f"dxkuma-embedding-cost-outbox-fallback-{digest}")
    if explicit is not None:
        raw = Path(explicit)
        add(raw.parent / f".{raw.name}.fallback")
    return candidates


def _utc_iso(at: datetime) -> str:
    normalized = at.astimezone(UTC) if at.tzinfo else at.replace(tzinfo=UTC)
    return normalized.isoformat()


def _write_embedding_outbox(
    directory: Path, payload: dict[str, Any]
) -> tuple[Path, str] | None:
    tmp: Path | None = None
    try:
        directory.mkdir(parents=True, exist_ok=True)
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        path = directory / f"embedding-{payload['charge_id']}.json"
        tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
        with open(tmp, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        tmp = None
        try:
            dir_fd = os.open(directory, os.O_RDONLY)
        except OSError:
            dir_fd = None
        if dir_fd is not None:
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        return path, digest
    except Exception:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
        logger.warning(
            "embedding cost outbox write failed",
            extra={"charge_id": payload.get("charge_id")},
        )
        return None


def _write_embedding_outbox_any(
    directories: list[Path], payload: dict[str, Any]
) -> tuple[Path, str] | None:
    for directory in directories:
        result = _write_embedding_outbox(directory, payload)
        if result is not None:
            return result
    return None


def _remove_embedding_outbox(path: Path, digest: str) -> None:
    try:
        if not path.exists():
            return
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            return
        path.unlink(missing_ok=True)
    except OSError:
        pass


async def _apply_embedding_charge(
    cost,
    *,
    task_id: str,
    cost_key: str,
    chat_id: str,
    tokens: int,
    calls: int,
    occurred_at: datetime,
) -> None:
    await cost.add(
        "embedding",
        amount=float(calls),
        tokens=tokens,
        chat_id=chat_id,
        task_id=task_id,
        cost_key=cost_key,
        occurred_at=occurred_at,
    )


async def charge_embedding(
    cost,
    *,
    chat_id: str,
    tokens: int = 0,
    calls: int = 1,
    outbox_dir: str | Path | None = None,
) -> None:
    """每次实际 embedding 调用按会话归属同时记次数与 tokens。

    供应商调用已发生，先在本地留确定性费用事实再写库：等待有界，后台
    拒绝/重启后由同一事实重放，成功则只清掉自己那份 outbox。
    """
    if cost is None:
        return
    token_count = max(0, int(tokens))
    call_count = max(0, int(calls))
    if token_count <= 0 and call_count <= 0:
        return
    occurred_at = datetime.now(UTC)
    charge_id = uuid.uuid4().hex
    task_id = f"embedding:{charge_id}"
    cost_key = "call"
    payload = {
        "charge_id": charge_id,
        "task_id": task_id,
        "cost_key": cost_key,
        "chat_id": chat_id,
        "tokens": token_count,
        "calls": call_count,
        "occurred_at": _utc_iso(occurred_at),
    }
    directories = resolve_embedding_outbox_dirs(cost, outbox_dir)

    async def persist() -> None:
        # 目录创建、写入、fsync 与替换统一移出事件循环，并与数据库写入共享
        # 同一个业务等待截止，避免磁盘阻塞绕过费用等待上界。
        written = await asyncio.to_thread(
            _write_embedding_outbox_any, directories, payload
        )
        await _apply_embedding_charge(
            cost,
            task_id=task_id,
            cost_key=cost_key,
            chat_id=chat_id,
            tokens=token_count,
            calls=call_count,
            occurred_at=occurred_at,
        )
        if written is not None:
            await asyncio.to_thread(_remove_embedding_outbox, *written)

    # 供应商调用已经发生；计费写入等待期间取消调用不能把成本行一起取消，
    # 要先让计费落库再继续传播取消。
    loop = asyncio.get_running_loop()
    deadline = loop.time() + EMBEDDING_CHARGE_WAIT_SECONDS
    task = asyncio.create_task(persist())
    cancelled: asyncio.CancelledError | None = None
    while not task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        except asyncio.CancelledError as exc:
            cancelled = exc
        except TimeoutError:
            break
    if not task.done():
        # 计费任务已进入后台：等待有界不等于事实消失，outbox 留待恢复。
        def _consume(done: asyncio.Task[None]) -> None:
            if done.cancelled():
                return
            try:
                error = done.exception()
            except BaseException:
                return
            if error is not None:
                logger.warning(
                    "embedding cost persist failed",
                    extra={
                        "charge_id": charge_id,
                        "error_type": type(error).__name__,
                    },
                )

        task.add_done_callback(_consume)
        if cancelled is not None:
            raise cancelled
        return
    if task.cancelled():
        if cancelled is not None:
            raise cancelled
        return
    error = task.exception()
    if error is not None:
        raise error
    if cancelled is not None:
        raise cancelled


async def flush_embedding_outbox(
    cost,
    *,
    outbox_dir: str | Path | None = None,
) -> int:
    """重放本地 embedding 费用事实；确定性费用身份保证重复重放幂等。"""
    if cost is None:
        return 0
    directories = resolve_embedding_outbox_dirs(cost, outbox_dir)
    paths: list[Path] = []
    seen: set[Path] = set()
    for directory in directories:
        if not directory.is_dir():
            continue
        for path in sorted(directory.glob("*.json")):
            if path not in seen:
                seen.add(path)
                paths.append(path)
    if not paths:
        return 0
    flushed = 0
    for path in paths:
        try:
            content = path.read_bytes()
            digest = hashlib.sha256(content).hexdigest()
            raw = json.loads(content.decode("utf-8"))
            charge_id = str(raw["charge_id"])
            task_id = str(raw.get("task_id") or f"embedding:{charge_id}")
            cost_key = str(raw.get("cost_key") or "call")
            chat_id = str(raw.get("chat_id") or "")
            tokens = max(0, int(raw.get("tokens") or 0))
            calls = max(0, int(raw.get("calls", raw.get("amount", 1)) or 0))
            occurred_at = datetime.fromisoformat(str(raw["occurred_at"]))
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=UTC)
        except Exception:
            quarantine = path.with_name(f"{path.name}.corrupt")
            if quarantine.exists():
                quarantine = path.with_name(f"{path.name}.{uuid.uuid4().hex}.corrupt")
            try:
                os.replace(path, quarantine)
            except OSError:
                pass
            logger.warning(
                "embedding cost outbox corrupted; quarantined: %s", path.name
            )
            continue
        try:
            await _apply_embedding_charge(
                cost,
                task_id=task_id,
                cost_key=cost_key,
                chat_id=chat_id,
                tokens=tokens,
                calls=calls,
                occurred_at=occurred_at,
            )
        except Exception:
            logger.warning(
                "embedding cost outbox replay failed",
                extra={"charge_id": charge_id},
            )
            continue
        _remove_embedding_outbox(path, digest)
        flushed += 1
    return flushed


async def embed_metered(
    embedder: Embedder,
    texts: list[str],
    *,
    cost=None,
    chat_id: str,
    calls: int = 1,
    outbox_dir: str | Path | None = None,
) -> list[list[float]]:
    """调用供应商后立即记账：后续遗忘裁决或向量写入失败不改写已发生用量。"""
    with embed_meter() as meter:
        vectors = await embedder.embed(texts)
    await charge_embedding(
        cost,
        chat_id=chat_id,
        tokens=meter[0],
        calls=calls,
        outbox_dir=outbox_dir,
    )
    return vectors
