import asyncio
import ctypes
import os
import struct
import threading
import queue
from pathlib import Path

from caproto import ChannelData, ChannelType
from caproto.server import PVGroup, pvproperty
import caproto.server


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

    def close(self):
        os.close(self.fd)

    async def _poll(self, stop_event):
        while not stop_event.is_set():
            try:
                data = os.read(self.fd, 65536)
            except BlockingIOError:
                continue
            offset = 0
            while offset < len(data):
                _, mask, _, length = INOTIFY_EVENT_STRUCT.unpack_from(data, offset)
                offset += INOTIFY_EVENT_STRUCT.size
                name = os.fsdecode(data[offset:offset + length].rstrip(b"\0"))
                offset += length
                if mask & INOTIFY_QUEUE_OVERFLOW:
                    self.overflow = True
                if mask & INOTIFY_CREATE:
                    await self.raw_file_count_inc()
                    print(f"{name} detected")
        self.close()

    def poll(self, stop_event):
        asyncio.run(self._poll(stop_event))


class TimepixMonitor(PVGroup):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    watch_directory = pvproperty(
        name='WatchDirectory',
        dtype=ChannelType.CHAR,
        value="",
        max_length=1024,
        doc="Absolute directory path to watch for file writes",
    )

    @watch_directory.putter
    async def watch_directory(self, instance: ChannelData, value: str):
        if not Path(value).exists():
            raise ValueError(f"Path does not exist: {value}")
        if not Path(value).is_dir():
            raise ValueError(f"Path is not a directory: {value}")

        return value

    raw_file_count = pvproperty(
        name="RawFileCount",
        value=0,
        read_only=True,
        doc="Number of raw .tpx3 files written to disk"
    )

    async def raw_file_count_inc(self):
        await self.raw_file_count.write(self.raw_file_count.value+1)

    monitor = pvproperty(
        name="Monitor",
        record="bo",
        enum_strings=("off", "on"),
        dtype=ChannelType.ENUM,
        value="off",
    )

    @monitor.putter
    async def monitor(self, instance: ChannelData, value: str):
        if value == "on":
            await self.raw_file_count.write(0)
            self._file_monitor = CreateWatcher(self.watch_directory.value, self.raw_file_count_inc)
            self._file_monitor_stop_event = threading.Event()
            self._file_monitor_thread = threading.Thread(target=self._file_monitor.poll, args=(self._file_monitor_stop_event,), daemon=True)
            self._file_monitor_thread.start()
            print(f"starting monitor thread at {self.watch_directory.value}")
        if value == "off":
            print("turning off thread")
            self._file_monitor_stop_event.set()
            self._file_monitor_thread.join()
    

def main():
    ioc_options, run_options = caproto.server.ioc_arg_parser(
        default_prefix='TPX3-MON:',
        desc="",
    )

    ioc = TimepixMonitor(**ioc_options)
    caproto.server.run(ioc.pvdb, **run_options)


if __name__ == '__main__':
    main()
