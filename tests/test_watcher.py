import asyncio
import errno
import os

import pytest

from tpx3monitor.watcher import DirectoryWatcher, InotifyEvent


async def test_watcher_notifications_on_file_creation(tmp_path):
    watcher = DirectoryWatcher(tmp_path)
    filepath = tmp_path / "test_file"

    try:
        events = watcher.watch()

        async with asyncio.timeout(1):
            with filepath.open("x"):
                event, path = await anext(events)
                assert event == InotifyEvent.CREATE
                assert path == filepath

        event, path = await anext(events)
        assert event == InotifyEvent.CLOSE_WRITE
        assert path == filepath

    finally:
        watcher.close()


async def test_watcher_wait_for_event(tmp_path):
    watcher = DirectoryWatcher(tmp_path)
    filepath = tmp_path / "test_file"

    try:
        events = watcher.watch()
        async with asyncio.timeout(1), asyncio.TaskGroup() as tg:
            task = tg.create_task(anext(events))

            await asyncio.sleep(0)

            assert not task.done()

            filepath.touch()

            event, path = await task
            assert event == InotifyEvent.CREATE
            assert path == filepath
    finally:
        watcher.close()


def test_watcher_close(tmp_path):
    watcher = DirectoryWatcher(tmp_path)
    fd = watcher.fd
    os.fstat(fd)

    watcher.close()
    assert watcher.fd is None

    with pytest.raises(OSError) as exc_info:
        os.fstat(fd)

    assert exc_info.value.errno == errno.EBADF


def test_watcher_fails_with_non_existent_directory():
    with pytest.raises(FileNotFoundError):
        DirectoryWatcher("non_existent_dir")
