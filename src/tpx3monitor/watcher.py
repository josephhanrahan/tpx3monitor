import asyncio
import ctypes
import logging
import os
import struct
from collections.abc import AsyncIterator
from enum import IntFlag
from pathlib import Path

INOTIFY_BUFFER_LEN = 65536
INOTIFY_EVENT_STRUCT = struct.Struct("iIII")

logger = logging.getLogger(__name__)


class InotifyEvent(IntFlag):
    CREATE = 0x100
    CLOSE_WRITE = 0x8
    QUEUE_OVERFLOW = 0x4000
    IGNORED = 0x8000


class DirectoryWatcher:
    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            errno = ctypes.get_errno()
            raise OSError(errno, os.strerror(errno))

        if libc.inotify_add_watch(self.fd, os.fsencode(directory), InotifyEvent.CREATE | InotifyEvent.CLOSE_WRITE) < 0:
            errno = ctypes.get_errno()
            os.close(self.fd)
            raise OSError(errno, os.strerror(errno), directory)

        logger.debug(f"Registered inotify fd={self.fd} for {self.directory}")

    async def watch(self) -> AsyncIterator[tuple[InotifyEvent, Path]]:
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
                if mask & InotifyEvent.QUEUE_OVERFLOW:
                    raise RuntimeError(f"Inotify queue overflow for {self.directory}")
                if mask & InotifyEvent.IGNORED:
                    raise RuntimeError(f"Inotify watch removed for {self.directory}")

                yield InotifyEvent(mask), filepath

    def close(self) -> None:
        if self.fd is not None:
            logger.debug(f"Closing inotify fd={self.fd} for {self.directory}")
            os.close(self.fd)
            self.fd = None
