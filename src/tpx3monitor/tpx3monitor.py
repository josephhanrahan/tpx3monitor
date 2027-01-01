import asyncio
import ctypes
import logging
import os
import struct
import sys
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

import caproto.server
from caproto import ChannelData, ChannelType
from caproto.server import PVGroup, pvproperty

logger = logging.getLogger(__name__)

INOTIFY_BUFFER_LEN = 65536
INOTIFY_CREATE = 0x100
INOTIFY_CLOSE_WRITE = 0x8
INOTIFY_QUEUE_OVERFLOW = 0x4000
INOTIFY_EVENT_STRUCT = struct.Struct("iIII")


class DirectoryWatcher:
    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            errno = ctypes.get_errno()
            raise OSError(errno, os.strerror(errno))

        if libc.inotify_add_watch(self.fd, os.fsencode(directory), INOTIFY_CREATE | INOTIFY_CLOSE_WRITE) < 0:
            errno = ctypes.get_errno()
            os.close(self.fd)
            raise OSError(errno, os.strerror(errno), directory)

    async def watch(self) -> AsyncIterator[tuple[int, Path]]:
        loop = asyncio.get_running_loop()
        ready = asyncio.Event()

        while True:
            try:
                data = os.read(self.fd, INOTIFY_BUFFER_LEN)
            except BlockingIOError:
                ready.clear()
                loop.add_reader(self.fd, ready.set)
                try:
                    await ready.wait()
                finally:
                    loop.remove_reader(self.fd)
                continue

            offset = 0
            while offset < len(data):
                _, mask, _, length = INOTIFY_EVENT_STRUCT.unpack_from(data, offset)
                offset += INOTIFY_EVENT_STRUCT.size
                filename = os.fsdecode(data[offset : offset + length].rstrip(b"\0"))
                filepath = self.directory / filename
                offset += length
                if mask & INOTIFY_QUEUE_OVERFLOW:
                    logger.debug("Inotify queue overflow")

                yield mask, filepath

    def close(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


@dataclass
class WatcherSession:
    watcher: DirectoryWatcher
    open_files: set[Path] = field(default_factory=set)
    task: asyncio.Task[None] = field(init=False, repr=False)


class Tpx3Monitor(PVGroup):
    def __init__(self, *args, **kwargs):
        self.watchers: dict[Path, WatcherSession] = {}
        self.monitoring = False
        self.current_directory: Path | None = None

        super().__init__(*args, **kwargs)

    async def enable_monitoring(self):
        watch_directory = Path(self.watch_directory.value)

        if watch_directory not in self.watchers:
            session = WatcherSession(watcher=DirectoryWatcher(watch_directory))
            session.task = asyncio.create_task(self.process_file_events(session), name=f"watch:{watch_directory}")
            self.watchers[watch_directory] = session

        self.current_directory = watch_directory
        await self.raw_file_count.write(0)
        self.monitoring = True
        await self.cleanup_watchers()

    async def disable_monitoring(self):
        self.monitoring = False
        await self.cleanup_watchers()

    async def cleanup_watchers(self):
        for directory, session in list(self.watchers.items()):
            if directory == self.current_directory or session.open_files:
                continue

            logger.info(f"deleting {session.task.get_name()}")
            session.task.cancel()

            try:
                with suppress(asyncio.CancelledError):
                    await session.task
            finally:
                session.watcher.close()
                del self.watchers[directory]

    async def process_file_events(self, session: WatcherSession):
        async for mask, filepath in session.watcher.watch():
            if filepath.suffix != ".tpx3":
                continue

            if mask & INOTIFY_CREATE:
                logger.info(f"{filepath} created")
                if not self.monitoring:
                    continue

                session.open_files.add(filepath)
                if session.watcher.directory == self.current_directory:
                    await self.raw_file_count.write(self.raw_file_count.value + 1)

            if mask & INOTIFY_CLOSE_WRITE:
                if filepath not in session.open_files:
                    continue
                logger.info(f"{filepath} closed")
                session.open_files.discard(filepath)

    watch_directory = pvproperty(
        name="WatchDirectory",
        dtype=ChannelType.CHAR,
        value="",
        max_length=1024,
        doc="Absolute directory path to watch for file writes",
    )

    @watch_directory.putter
    async def watch_directory(self, _instance: ChannelData, value: str):
        if not Path(value).exists():
            raise ValueError(f"Path does not exist: {value}")
        if not Path(value).is_dir():
            raise ValueError(f"Path is not a directory: {value}")
        if not Path(value).absolute():
            raise ValueError(f"Expected absolute path: {value}")

        return value

    raw_file_count = pvproperty(name="RawFileCount", value=0, read_only=True, doc="Number of raw .tpx3 files created")

    monitor = pvproperty(
        name="Monitor",
        record="bo",
        enum_strings=("off", "on"),
        dtype=ChannelType.ENUM,
        value="off",
    )

    @monitor.putter
    async def monitor(self, instance: ChannelData, value: str):
        if instance.value == value:
            return value

        if value == "on":
            # toggle existing watcher, or if DNE create a new one
            await self.enable_monitoring()
            logger.info(f"starting monitor thread at {self.watch_directory.value}")
        elif value == "off":
            # toggle off watcher
            await self.disable_monitoring()

        return value


def main():
    logging.basicConfig(
        level=logging.WARNING,
        stream=sys.stdout,
        format=("%(asctime)s.%(msecs)03d %(levelname)-8s | %(name)s::%(funcName)s:%(message)s"),
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    logger.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    ioc_options, run_options = caproto.server.ioc_arg_parser(
        default_prefix="TPX3-MON:",
        desc="",
    )

    ioc = Tpx3Monitor(**ioc_options)
    caproto.server.run(ioc.pvdb, **run_options)


if __name__ == "__main__":
    main()
