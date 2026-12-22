"""向量库：生产 Qdrant，非生产 sqlite-vec；两 collection、冻结维度。"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from qdrant_client import AsyncQdrantClient, models


@dataclass(slots=True)
class VectorHit:
    id: str
    score: float
    payload: dict[str, Any]


class VectorStore(Protocol):
    async def ensure_collections(self) -> None: ...

    async def upsert(
        self, collection: str, id: str, vector: list[float], payload: dict[str, Any]
    ) -> None: ...

    async def search(
        self, collection: str, vector: list[float], *, limit: int = 10
    ) -> list[VectorHit]: ...

    async def delete(self, collection: str, id: str) -> None: ...


class QdrantStore:
    def __init__(
        self,
        url: str,
        *,
        episodic: str,
        checkpoint: str,
        dim: int,
        skill: str = "skill",
        key: str | None = None,
    ) -> None:
        self._client = AsyncQdrantClient(url=url, api_key=key)
        self._collections = (episodic, checkpoint, skill)
        self._dim = dim

    async def ensure_collections(self) -> None:
        for name in self._collections:
            if not await self._client.collection_exists(name):
                await self._client.create_collection(
                    name,
                    vectors_config=models.VectorParams(
                        size=self._dim, distance=models.Distance.COSINE
                    ),
                )

    @staticmethod
    def _point_id(id: str) -> str:
        return str(uuid.uuid5(uuid.NAMESPACE_OID, id))

    async def upsert(
        self, collection: str, id: str, vector: list[float], payload: dict[str, Any]
    ) -> None:
        await self._client.upsert(
            collection,
            points=[
                models.PointStruct(
                    id=self._point_id(id),
                    vector=vector,
                    payload={**payload, "_id": id},
                )
            ],
        )

    async def search(
        self, collection: str, vector: list[float], *, limit: int = 10
    ) -> list[VectorHit]:
        result = await self._client.query_points(
            collection,
            query=vector,
            limit=limit,
            with_payload=True,
        )
        return [
            VectorHit(
                id=str((p.payload or {}).get("_id", p.id)),
                score=p.score,
                payload=p.payload or {},
            )
            for p in result.points
        ]

    async def delete(self, collection: str, id: str) -> None:
        await self._client.delete(collection, points_selector=[self._point_id(id)])

    async def list_ids(self, collection: str, *, limit: int = 1000) -> list[str]:
        points, _ = await self._client.scroll(
            collection, limit=limit, with_payload=True
        )
        return [
            str((p.payload or {}).get("_id", (p.payload or {}).get("skill_id", p.id)))
            for p in points
        ]

    async def close(self) -> None:
        await self._client.close()


class SqliteVecStore:
    """sqlite-vec 本地向量库（非生产）；collection 为 vec0 虚表 + payload 表。"""

    def __init__(
        self,
        path: str,
        *,
        episodic: str,
        checkpoint: str,
        dim: int,
        skill: str = "skill",
    ) -> None:
        raw_path = str(path).strip()
        self._memory = raw_path in ("", ":memory:")
        if self._memory:
            self._path = ":memory:"
            self._uri = self._new_memory_uri()
            self._anchor: sqlite3.Connection | None = None
            self._lock: asyncio.Lock | None = None
        else:
            self._path = str(Path(path).expanduser())
            self._uri = ""
            self._anchor = None
            self._lock = None
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._collections = (episodic, checkpoint, skill)
        self._dim = dim

    @staticmethod
    def _new_memory_uri() -> str:
        return f"file:dxkuma-vec-{uuid.uuid4().hex}?mode=memory&cache=shared"

    def _ensure_memory_anchor(self) -> None:
        if not self._memory or self._anchor is not None:
            return
        import sqlite_vec

        anchor = sqlite3.connect(self._uri, uri=True, check_same_thread=False)
        try:
            anchor.enable_load_extension(True)
            anchor.execute("SELECT load_extension(?)", (sqlite_vec.loadable_path(),))
            for name in self._collections:
                anchor.execute(
                    f"CREATE VIRTUAL TABLE IF NOT EXISTS {self._table(name)} "
                    f"USING vec0(id TEXT PRIMARY KEY, embedding FLOAT[{self._dim}] "
                    "distance_metric=cosine)"
                )
                anchor.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._payload_table(name)} "
                    "(id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
                )
            anchor.commit()
        except Exception:
            anchor.close()
            raise
        self._anchor = anchor

    @staticmethod
    def _table(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    @staticmethod
    def _payload_table(name: str) -> str:
        return SqliteVecStore._table(f"{name}_payload")

    @asynccontextmanager
    async def _db(self) -> AsyncGenerator[Any]:
        import aiosqlite
        import sqlite_vec

        lock: asyncio.Lock | None = None
        if self._memory:
            if self._lock is None:
                self._lock = asyncio.Lock()
            lock = self._lock
            await lock.acquire()
        db: Any = None
        try:
            if self._memory:
                self._ensure_memory_anchor()
            db = await aiosqlite.connect(
                self._uri if self._memory else self._path,
                uri=self._memory,
            )
            await db.enable_load_extension(True)
            await db.execute("SELECT load_extension(?)", (sqlite_vec.loadable_path(),))
            yield db
        finally:
            if db is not None:
                await db.close()
            if lock is not None:
                lock.release()

    async def ensure_collections(self) -> None:
        async with self._db() as db:
            for name in self._collections:
                await db.execute(
                    f"CREATE VIRTUAL TABLE IF NOT EXISTS {self._table(name)} "
                    f"USING vec0(id TEXT PRIMARY KEY, embedding FLOAT[{self._dim}] "
                    "distance_metric=cosine)"
                )
                await db.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._payload_table(name)} "
                    "(id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
                )
            await db.commit()

    async def upsert(
        self, collection: str, id: str, vector: list[float], payload: dict[str, Any]
    ) -> None:
        import sqlite_vec

        async with self._db() as db:
            await db.execute(
                f"DELETE FROM {self._table(collection)} WHERE id = ?", (id,)
            )
            await db.execute(
                f"INSERT INTO {self._table(collection)}(id, embedding) VALUES (?, ?)",
                (id, sqlite_vec.serialize_float32(vector)),
            )
            await db.execute(
                f"INSERT OR REPLACE INTO {self._payload_table(collection)}"
                "(id, payload) VALUES (?, ?)",
                (id, json.dumps(payload, ensure_ascii=False)),
            )
            await db.commit()

    async def search(
        self, collection: str, vector: list[float], *, limit: int = 10
    ) -> list[VectorHit]:
        import sqlite_vec

        async with self._db() as db:
            rows = await (
                await db.execute(
                    f"SELECT v.id, v.distance, p.payload "
                    f"FROM {self._table(collection)} v "
                    f"LEFT JOIN {self._payload_table(collection)} p ON p.id = v.id "
                    "WHERE v.embedding MATCH ? AND k = ? ORDER BY v.distance",
                    (sqlite_vec.serialize_float32(vector), limit),
                )
            ).fetchall()
        return [
            VectorHit(
                id=str(row[0]),
                score=1.0 - float(row[1]),
                payload=json.loads(row[2]) if row[2] else {},
            )
            for row in rows
        ]

    async def delete(self, collection: str, id: str) -> None:
        async with self._db() as db:
            await db.execute(
                f"DELETE FROM {self._table(collection)} WHERE id = ?", (id,)
            )
            await db.execute(
                f"DELETE FROM {self._payload_table(collection)} WHERE id = ?", (id,)
            )
            await db.commit()

    async def list_ids(self, collection: str, *, limit: int = 1000) -> list[str]:
        async with self._db() as db:
            rows = await (
                await db.execute(
                    f"SELECT id FROM {self._payload_table(collection)} LIMIT ?",
                    (limit,),
                )
            ).fetchall()
        return [str(row[0]) for row in rows]

    async def close(self) -> None:
        if not self._memory:
            return
        anchor = self._anchor
        self._anchor = None
        if anchor is not None:
            anchor.close()
        self._uri = self._new_memory_uri()
