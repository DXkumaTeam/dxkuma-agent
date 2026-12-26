"""共享测试夹具。"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator

import pytest

from dxkuma_agent.storage.engine import Database


@pytest.fixture(autouse=True)
def _reset_unpersisted_delegate_pending() -> Generator[None]:
    """待补写台账是进程级共享兜底；测试间清空，避免不同临时库互相污染。"""
    from dxkuma_agent.runner import delegator as delegator_mod

    delegator_mod._UNPERSISTED_PENDING.clear()
    yield
    delegator_mod._UNPERSISTED_PENDING.clear()


@pytest.fixture
async def db() -> AsyncGenerator[Database]:
    database = Database("sqlite+aiosqlite://")
    await database.create_all()
    yield database
    await database.dispose()
