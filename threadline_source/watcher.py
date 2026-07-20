from __future__ import annotations

from pathlib import Path
from threading import Event
from typing import Any, Callable

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from threadline_source.filters import is_relevant_source_file
from threadline_source.indexer import index_project
from threadline_source.snapshot import build_source_snapshot
from threadline_source.state import SourceStateStore
from threadline_source.watch_batch import SnapshotBatchUploader, WatchBatchCoordinator
from threadline_source.watch_lock import RepositoryWatcherLock

SnapshotBuilder = Callable[[Path], dict[str, Any]]
ErrorHandler = Callable[[Exception], None]


def build_current_snapshot(repo_root: Path) -> dict[str, Any]:
    """Build the latest complete source snapshot for the repository."""
    indexed_files = index_project(repo_root=repo_root)
    return build_source_snapshot(repo_root=repo_root, indexed_files=indexed_files)


class SourceChangeHandler(FileSystemEventHandler):
    """Filter watchdog events and notify the change-batch coordinator."""

    def __init__(self, coordinator: WatchBatchCoordinator) -> None:
        self.coordinator = coordinator

    def on_created(self, event: FileSystemEvent) -> None:
        self._handle_event(event)

    def on_modified(self, event: FileSystemEvent) -> None:
        self._handle_event(event)

    def on_deleted(self, event: FileSystemEvent) -> None:
        self._handle_event(event)

    def on_moved(self, event: FileSystemEvent) -> None:
        if event.is_directory:
            return

        src_path = Path(str(event.src_path))
        dest_path_raw = getattr(event, "dest_path", None)
        dest_path = Path(str(dest_path_raw)) if dest_path_raw else None

        if is_relevant_source_file(src_path):
            self.coordinator.notify_change(src_path)
        elif dest_path is not None and is_relevant_source_file(dest_path):
            self.coordinator.notify_change(dest_path)

    def _handle_event(self, event: FileSystemEvent) -> None:
        if event.is_directory:
            return
        self.coordinator.notify_change(Path(str(event.src_path)))


def recover_watcher_state(
    repo_root: Path,
    state_store: SourceStateStore,
    coordinator: WatchBatchCoordinator,
    on_snapshot_ready: Callable[[dict[str, Any]], None],
    snapshot_builder: SnapshotBuilder = build_current_snapshot,
) -> None:
    """Recover interrupted work and detect changes missed while stopped."""
    current = state_store.current()
    if current is None:
        key = state_store.create_pending_key()
        coordinator.rebuild_pending_key(key)
        return

    if current.status == "pending":
        if not state_store.has_completed_payload(current.source_version_key):
            coordinator.rebuild_pending_key(str(current.source_version_key))
        return

    snapshot = snapshot_builder(repo_root)
    if snapshot["snapshot_hash"] == current.snapshot_hash:
        return

    key = state_store.create_pending_key()
    queued = state_store.attach_completed_snapshot(key, snapshot)
    on_snapshot_ready(queued)


def watch_project(
    repo_root: Path,
    ingestion_key: str,
    backend_url: str,
    *,
    quiet_period: float = 0.3,
    max_upload_batch_size: int = 10,
    upload_retry_delay: float = 5.0,
    on_error: ErrorHandler | None = None,
) -> None:
    """Watch a repository, durably queue snapshots, and batch-upload them."""
    root = repo_root.resolve()
    error_handler = on_error or (lambda error: print(str(error)))
    watcher_lock = RepositoryWatcherLock(root)

    with watcher_lock:
        state_store = SourceStateStore(root)
        uploader = SnapshotBatchUploader(
            state_store=state_store,
            backend_url=backend_url,
            ingestion_key=ingestion_key,
            max_batch_size=max_upload_batch_size,
            retry_delay=upload_retry_delay,
            on_error=error_handler,
        )
        coordinator = WatchBatchCoordinator(
            repo_root=root,
            state_store=state_store,
            snapshot_builder=build_current_snapshot,
            on_snapshot_ready=uploader.trigger,
            quiet_period=quiet_period,
        )
        observer = Observer()
        observer_started = False
        stop_event = Event()

        try:
            recover_watcher_state(
                repo_root=root,
                state_store=state_store,
                coordinator=coordinator,
                on_snapshot_ready=uploader.trigger,
            )
            uploader.start()
            observer.schedule(
                SourceChangeHandler(coordinator),
                path=str(root),
                recursive=True,
            )
            observer.start()
            observer_started = True
            stop_event.wait()
        except KeyboardInterrupt:
            pass
        finally:
            if observer_started:
                observer.stop()
                observer.join()
            coordinator.close()
            uploader.stop()
