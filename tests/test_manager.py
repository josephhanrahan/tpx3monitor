import asyncio

import pytest

from tpx3monitor.manager import WatcherManager


@pytest.fixture
def counts():
    return asyncio.Queue[int]()


@pytest.fixture
async def manager(counts):
    manager = WatcherManager(counts.put)

    yield manager

    await manager.shutdown()


async def test_enable_monitoring(manager, counts, tmp_path):
    await manager.enable_monitoring(tmp_path)

    assert manager.monitoring
    assert manager.current_directory == tmp_path

    assert tmp_path in manager.watchers
    session = manager.watchers[tmp_path]
    assert session.task
    assert session.watcher

    assert await counts.get() == 0


async def test_manager_file_creation(manager, counts, tmp_path):
    await manager.enable_monitoring(tmp_path)

    async with asyncio.timeout(1):
        assert await counts.get() == 0

        (tmp_path / "test_0.tpx3").touch()
        assert await counts.get() == 1

        (tmp_path / "test_1.tpx3").touch()
        assert await counts.get() == 2

        (tmp_path / "test_2.txt").touch()
        (tmp_path / "test_2.tpx3").touch()
        assert await counts.get() == 3
