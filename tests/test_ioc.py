import asyncio

import pytest

from tpx3monitor.ioc import Tpx3Monitor


@pytest.fixture
async def ioc():
    ioc = Tpx3Monitor(prefix="TEST:")

    yield ioc

    await ioc.watcher_manager.shutdown()


async def test_ioc_watch_directory(ioc):
    async with asyncio.timeout(1):
        with pytest.raises(ValueError):
            await ioc.watch_directory.write("tmp/")

        with pytest.raises(ValueError):
            await ioc.watch_directory.write("/non_existent_dir/")

        await ioc.watch_directory.write("/tmp/")
        assert ioc.watch_directory.value == "/tmp/"

        await ioc.monitor.write("on")
        assert ioc.monitor.value == "on"

        with pytest.raises(ValueError):
            await ioc.watch_directory.write("/tmp/")


async def test_ioc_monitor(ioc, tmp_path):
    async with asyncio.timeout(1):
        await ioc.watch_directory.write(str(tmp_path))
        await ioc.monitor.write("on")

        assert ioc.monitor.value == "on"
        assert ioc.watcher_manager.monitoring
        assert tmp_path in ioc.watcher_manager.watchers

        await ioc.monitor.write("off")
        assert not ioc.watcher_manager.monitoring


async def test_ioc_raw_file_count(ioc):
    assert ioc.raw_file_count.value == 0

    await ioc.watcher_manager.on_count_changed(1)
    assert ioc.raw_file_count.value == 1

    await ioc.watcher_manager.on_count_changed(2)
    assert ioc.raw_file_count.value == 2
