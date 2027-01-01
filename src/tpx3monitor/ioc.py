import logging
from pathlib import Path

from caproto import ChannelData, ChannelType
from caproto.server import PVGroup, pvproperty

from .manager import WatcherManager

logger = logging.getLogger(__name__)


class Tpx3Monitor(PVGroup):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.watcher_manager = WatcherManager(self.raw_file_count.write)

    watch_directory = pvproperty(
        name="WatchDirectory",
        dtype=ChannelType.CHAR,
        value="",
        max_length=1024,
        doc="Absolute directory path to watch for file writes",
    )

    @watch_directory.putter
    async def watch_directory(self, _instance: ChannelData, value: str):
        if self.watcher_manager.monitoring:
            raise ValueError("Disable monitoring before changing WatchDirectory")

        path = Path(value)

        if not path.is_absolute():
            raise ValueError(f"Expected absolute path: {value}")
        if not path.is_dir():
            raise ValueError(f"Path is not a directory: {value}")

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
            await self.watcher_manager.enable_monitoring(self.watch_directory.value)
            logger.info(f"Monitoring enabled for {self.watch_directory.value}")
        elif value == "off":
            await self.watcher_manager.disable_monitoring()
            logger.info("Monitoring disabled")

        return value

    @monitor.shutdown
    async def monitor(self, _instance, _async_lib):
        logger.info("Shutting down directory watchers")

        await self.watcher_manager.shutdown()
