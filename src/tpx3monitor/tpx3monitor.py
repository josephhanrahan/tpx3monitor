import asyncio
import ctypes
import os
import struct
from pathlib import Path

import caproto.server
from caproto import ChannelData, ChannelType
from caproto.server import PVGroup, pvproperty

INOTIFY_CREATE = 0x100
INOTIFY_CLOSE_WRITE = 0x8
INOTIFY_QUEUE_OVERFLOW = 0x4000
INOTIFY_EVENT_STRUCT = struct.Struct("iIII")


class CreateWatcher:
    def __init__(self, directory, raw_file_count_inc):
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if libc.inotify_add_watch(self.fd, os.fsencode(directory), INOTIFY_CREATE) < 0:
            os.close(self.fd)

        self.raw_file_count_inc = raw_file_count_inc
        self.loop = asyncio.get_running_loop()

    def start(self):
        self.loop.add_reader(self.fd, self._on_readable)

    def close(self):
        self.loop.remove_reader(self.fd)
        os.close(self.fd)

    def _on_readable(self):
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return

        offset = 0

        while offset < len(data):
            _, mask, _, length = INOTIFY_EVENT_STRUCT.unpack_from(data, offset)
            offset += INOTIFY_EVENT_STRUCT.size
            name = os.fsdecode(data[offset : offset + length].rstrip(b"\0"))
            offset += length
            if mask & INOTIFY_QUEUE_OVERFLOW:
                self.overflow = True
            if mask & INOTIFY_CREATE:
                asyncio.create_task(self.raw_file_count_inc())
                print(f"{name} detected")


class TimepixMonitor(PVGroup):
    def __init__(self, *args, **kwargs):
        self.file_queue = asyncio.Queue()
        self.consumer_task = asyncio.create_task(
            self.process_file_events()
        )
        self._file_monitor = None
        super().__init__(*args, **kwargs)

    async def process_file_events(self):
        while True:
            filepath = await self.file_queue.get()
            await self.raw_file_count.write(
                self.raw_file_count.value + 1
            )
            print(f"Detected {filepath}")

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

        return value

    raw_file_count = pvproperty(
        name="RawFileCount", value=0, read_only=True, doc="Number of raw .tpx3 files written to disk"
    )

    async def raw_file_count_inc(self):
        await self.raw_file_count.write(self.raw_file_count.value + 1)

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
            await self.raw_file_count.write(0)
            self._file_monitor = CreateWatcher(self.watch_directory.value, self.raw_file_count_inc)
            self._file_monitor.start()
            print(f"starting monitor thread at {self.watch_directory.value}")
        elif value == "off" and self._file_monitor is not None:
            self._file_monitor.close()
            self._file_monitor = None

        return value


def main():
    ioc_options, run_options = caproto.server.ioc_arg_parser(
        default_prefix="TPX3-MON:",
        desc="",
    )

    ioc = TimepixMonitor(**ioc_options)
    caproto.server.run(ioc.pvdb, **run_options)


if __name__ == "__main__":
    main()
