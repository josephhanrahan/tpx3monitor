import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from .watcher import DirectoryWatcher, InotifyEvent

logger = logging.getLogger(__name__)


@dataclass
class WatcherSession:
    watcher: DirectoryWatcher
    open_files: set[Path] = field(default_factory=set)
    task: asyncio.Task[None] = field(init=False, repr=False)


class WatcherManager:
    def __init__(self, on_count_changed: Callable[[int], Awaitable[None]]):
        self.watchers: dict[Path, WatcherSession] = {}
        self.monitoring = False
        self.current_directory: Path | None = None
        self.raw_file_count = 0
        self.on_count_changed = on_count_changed

    async def enable_monitoring(self, watch_directory: str | Path) -> None:
        watch_directory = Path(watch_directory)

        if not watch_directory.is_absolute():
            raise ValueError(f"Expected absolute path: {watch_directory}")

        session = self.watchers.get(watch_directory)

        if session is None or session.task.done() or session.task.cancelling():
            session = WatcherSession(watcher=DirectoryWatcher(watch_directory))
            session.task = asyncio.create_task(self._process_file_events(session), name=f"watch:{watch_directory}")
            session.task.add_done_callback(partial(self._watcher_finished, session))
            self.watchers[watch_directory] = session

        self.current_directory = watch_directory
        self.raw_file_count = 0
        await self.on_count_changed(self.raw_file_count)
        self.monitoring = True
        await self._cleanup_watchers()

    async def disable_monitoring(self) -> None:
        self.monitoring = False
        await self._cleanup_watchers()

    async def _cleanup_watchers(self) -> None:
        for directory, session in list(self.watchers.items()):
            if directory == self.current_directory or session.open_files:
                continue

            logger.info(f"deleting {session.task.get_name()}")
            session.task.cancel()

            with suppress(asyncio.CancelledError):
                await session.task

    async def _process_file_events(self, session: WatcherSession) -> None:
        async for event, filepath in session.watcher.watch():
            if filepath.suffix != ".tpx3":
                continue

            if event & InotifyEvent.CREATE:
                if not self.monitoring or session.watcher.directory != self.current_directory:
                    continue

                logger.info(f"{filepath} created")
                session.open_files.add(filepath)
                self.raw_file_count += 1
                await self.on_count_changed(self.raw_file_count)

            if event & InotifyEvent.CLOSE_WRITE:
                if filepath not in session.open_files:
                    continue

                logger.info(f"{filepath} closed")
                session.open_files.discard(filepath)

    def _watcher_finished(self, session: WatcherSession, task: asyncio.Task[None]) -> None:
        directory = session.watcher.directory
        session.watcher.close()

        if self.watchers.get(directory) is session:
            del self.watchers[directory]

        if task.cancelled():
            return

        if exc := task.exception():
            logger.error(
                "Watcher failed for %s",
                directory,
                exc_info=exc,
            )

    async def shutdown(self) -> None:
        self.monitoring = False
        self.current_directory = None

        sessions = list(self.watchers.values())

        for session in sessions:
            session.task.cancel()

        await asyncio.gather(
            *(session.task for session in sessions),
            return_exceptions=True,
        )
