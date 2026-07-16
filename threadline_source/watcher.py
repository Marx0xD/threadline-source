# threadline_source/watcher.py

from __future__ import annotations

from pathlib import Path
from threading import Event
from typing import Any, Callable

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from threadline_source.filters import is_relevant_source_file
from threadline_source.indexer import index_project
from threadline_source.snapshot import build_source_snapshot

SnapshotHandler = Callable[[dict[str, Any]], None]


def build_current_snapshot(
    repo_root: Path,
) -> dict[str, Any]:
    """
    Build the latest full source snapshot for the repo.
    """

    indexed_files = index_project(repo_root=repo_root)
    current_snapshot = build_source_snapshot(
        repo_root=repo_root, indexed_files=indexed_files
    )

    return current_snapshot


class SourceChangeHandler(FileSystemEventHandler):
    """
    Watchdog handler for source file changes.
    """

    def __init__(
        self,
        repo_root: Path,
        on_snapshot: SnapshotHandler,
    ) -> None:
        self.repo_root = repo_root.resolve()
        self.on_snapshot = on_snapshot

    def on_created(
        self,
        event: FileSystemEvent,
    ) -> None:
        self._handle_event(event=event)

    def on_modified(
        self,
        event: FileSystemEvent,
    ) -> None:
        self._handle_event(event=event)

    def on_deleted(
        self,
        event: FileSystemEvent,
    ) -> None:
        self._handle_event(event=event)

    def on_moved(
        self,
        event: FileSystemEvent,
    ) -> None:
        if event.is_directory:
            return

        src_path = Path(str(event.src_path))

        dest_path_raw = getattr(event, "dest_path", None)
        dest_path = Path(str(dest_path_raw)) if dest_path_raw else None

        src_is_relevant = is_relevant_source_file(path=src_path)
        dest_is_relevant = (
            is_relevant_source_file(path=dest_path) if dest_path is not None else False
        )

        if not src_is_relevant and not dest_is_relevant:
            return

        self._emit_snapshot()

    def _handle_event(
        self,
        event: FileSystemEvent,
    ) -> None:
        if event.is_directory:
            return

        path = Path(str(event.src_path))

        if not is_relevant_source_file(path=path):
            return

        self._emit_snapshot()

    def _emit_snapshot(self) -> None:
        current_snapshot = build_current_snapshot(repo_root=self.repo_root)
        self.on_snapshot(current_snapshot)


def watch_project(
    repo_root: Path,
    on_snapshot: SnapshotHandler,
) -> None:
    """
    Watch repo_root and emit a new snapshot when relevant source files change.
    """
    print("starting watcher")
    repo_root = repo_root.resolve()
    event_handler = SourceChangeHandler(
        repo_root=repo_root,
        on_snapshot=on_snapshot,
    )
    stop_event = Event()
    observer = Observer()
    observer.schedule(
        event_handler,
        path=str(repo_root),
        recursive=True,
    )
    observer.start()

    try:
        stop_event.wait()
    except KeyboardInterrupt:
        observer.stop()

    observer.join()
