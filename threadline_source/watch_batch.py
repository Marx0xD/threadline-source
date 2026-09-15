"""Filesystem change coordination and durable batch uploading."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from threading import Condition, Event, Lock, Thread, Timer
from typing import Any, Awaitable, Callable

from threadline_source.client import (
    SourceUploadConflictError,
    SourceUploadError,
    upload_source_snapshots,
)
from threadline_source.filters import is_relevant_source_file
from threadline_source.state import SourceStateStore

SnapshotBuilder = Callable[[Path], dict[str, Any]]
SnapshotReadyHandler = Callable[[dict[str, Any]], None]
BuildErrorHandler = Callable[[Exception], None]
UploadErrorHandler = Callable[[SourceUploadError], None]
UploadFunction = Callable[..., Awaitable[dict[str, Any]]]


@dataclass
class _ChangeBatch:
    source_version_key: str
    ready: bool = False
    debounce_generation: int = 0
    queued_snapshot: dict[str, Any] | None = None


class WatchBatchCoordinator:
    """Debounce watchdog events and serialize complete repository builds."""

    def __init__(
        self,
        repo_root: Path,
        state_store: SourceStateStore,
        snapshot_builder: SnapshotBuilder,
        on_snapshot_ready: SnapshotReadyHandler,
        quiet_period: float = 0.3,
        build_retry_delay: float = 5.0,
        on_error: BuildErrorHandler | None = None,
    ) -> None:
        self.repo_root = repo_root.resolve()
        self.state_store = state_store
        self.snapshot_builder = snapshot_builder
        self.on_snapshot_ready = on_snapshot_ready
        self.quiet_period = quiet_period
        self.build_retry_delay = build_retry_delay
        self.on_error = on_error or (lambda error: None)

        self._condition = Condition(Lock())
        self._pending: _ChangeBatch | None = None
        self._ready_queue: deque[_ChangeBatch] = deque()
        self._recovery: _ChangeBatch | None = None
        self._building = False
        self._timer: Timer | None = None
        self._retry_timer: Timer | None = None
        self._closed = False
        self._executor = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="threadline-snapshot",
        )

    def notify_change(self, path: Path) -> None:
        if not is_relevant_source_file(path):
            return

        with self._condition:
            if self._closed:
                return
            if self._pending is None:
                key = self.state_store.create_pending_key()
                self._pending = _ChangeBatch(source_version_key=key)
            self._schedule_debounce_locked()

    def rebuild_pending_key(self, source_version_key: str) -> None:
        """Rebuild an interrupted current snapshot without rotating its key."""
        with self._condition:
            if self._closed:
                return
            self._queue_rebuild_locked(source_version_key)

    def recover_current_state(self) -> str | None:
        """Reserve and immediately start startup recovery."""
        key = self.prepare_recovery()
        self.start_recovery()
        return key

    def prepare_recovery(self) -> str | None:
        """Persist and reserve startup recovery before observation starts."""
        with self._condition:
            if self._closed:
                return None
            if self._recovery is not None:
                return self._recovery.source_version_key

            current = self.state_store.current()
            if current is not None and current.status == "pending":
                if self.state_store.has_completed_payload(current.source_version_key):
                    return None
                key = str(current.source_version_key)
            else:
                key = self.state_store.create_pending_key()

            self._recovery = _ChangeBatch(source_version_key=key, ready=True)
            self._condition.notify_all()
            return key

    def start_recovery(self) -> None:
        """Launch the previously reserved recovery build."""
        with self._condition:
            if self._closed or self._recovery is None:
                return
            self._ready_queue.appendleft(self._recovery)
            self._recovery = None
            self._start_ready_build_locked()
            self._condition.notify_all()

    def _queue_rebuild_locked(self, source_version_key: str) -> None:
        if self._pending is not None:
            if self._pending.source_version_key != source_version_key:
                raise RuntimeError("A different source change batch is already pending")
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            self._pending.ready = True
        else:
            self._pending = _ChangeBatch(
                source_version_key=source_version_key,
                ready=True,
            )
        self._start_ready_build_locked()
        self._condition.notify_all()

    def _schedule_debounce_locked(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        pending = self._pending
        if pending is None:
            return
        pending.ready = False
        pending.debounce_generation += 1
        self._timer = Timer(
            self.quiet_period,
            self._quiet_period_elapsed,
            args=(pending.source_version_key, pending.debounce_generation),
        )
        self._timer.daemon = True
        self._timer.start()

    def _quiet_period_elapsed(
        self,
        source_version_key: str,
        debounce_generation: int,
    ) -> None:
        with self._condition:
            if (
                self._closed
                or self._pending is None
                or self._pending.source_version_key != source_version_key
                or self._pending.debounce_generation != debounce_generation
            ):
                return
            self._timer = None
            self._pending.ready = True
            self._start_ready_build_locked()
            self._condition.notify_all()

    def _start_ready_build_locked(self) -> None:
        if self._closed or self._building or self._retry_timer is not None:
            return
        if self._recovery is not None:
            return
        if self._ready_queue:
            batch = self._ready_queue.popleft()
        elif self._pending is not None and self._pending.ready:
            batch = self._pending
            self._pending = None
        else:
            return
        self._building = True
        self._executor.submit(self._build, batch)

    def _build(self, batch: _ChangeBatch) -> None:
        try:
            if batch.queued_snapshot is None:
                snapshot = self.snapshot_builder(self.repo_root)
                batch.queued_snapshot = self.state_store.attach_completed_snapshot(
                    batch.source_version_key,
                    snapshot,
                )
            self.on_snapshot_ready(batch.queued_snapshot)
        except Exception as exc:
            self._report_error(exc)
            with self._condition:
                self._building = False
                self._schedule_build_retry_locked(batch)
                self._condition.notify_all()
            return

        with self._condition:
            self._building = False
            self._start_ready_build_locked()
            self._condition.notify_all()

    def _report_error(self, error: Exception) -> None:
        try:
            self.on_error(error)
        except Exception:
            pass

    def _schedule_build_retry_locked(self, batch: _ChangeBatch) -> None:
        if self._closed:
            return
        if self._retry_timer is not None:
            self._retry_timer.cancel()
        self._retry_timer = Timer(
            self.build_retry_delay,
            self._build_retry_elapsed,
            args=(batch,),
        )
        self._retry_timer.daemon = True
        self._retry_timer.start()

    def _build_retry_elapsed(self, batch: _ChangeBatch) -> None:
        with self._condition:
            if self._closed:
                return
            self._retry_timer = None
            self._ready_queue.appendleft(batch)
            self._start_ready_build_locked()
            self._condition.notify_all()

    def wait_for_idle(self, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._condition:
            while (
                self._building
                or self._recovery is not None
                or self._pending is not None
                or self._ready_queue
                or self._timer is not None
                or self._retry_timer is not None
            ):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return True

    def close(self) -> None:
        with self._condition:
            self._closed = True
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            if self._retry_timer is not None:
                self._retry_timer.cancel()
                self._retry_timer = None
            self._condition.notify_all()
        self._executor.shutdown(wait=True)


class SnapshotBatchUploader:
    """Drain durable completed snapshots in bounded HTTP batches."""

    def __init__(
        self,
        state_store: SourceStateStore,
        backend_url: str,
        ingestion_key: str,
        max_batch_size: int = 10,
        retry_delay: float = 5.0,
        upload_function: UploadFunction = upload_source_snapshots,
        on_error: UploadErrorHandler | None = None,
    ) -> None:
        if max_batch_size < 1:
            raise ValueError("max_batch_size must be at least 1")
        self.state_store = state_store
        self.backend_url = backend_url
        self.ingestion_key = ingestion_key
        self.max_batch_size = max_batch_size
        self.retry_delay = retry_delay
        self.upload_function = upload_function
        self.on_error = on_error or (lambda error: None)
        self._wake = Event()
        self._stop = Event()
        self._thread: Thread | None = None
        self._terminal_error: SourceUploadConflictError | None = None

    @property
    def terminal_error(self) -> SourceUploadConflictError | None:
        return self._terminal_error

    def start(self) -> None:
        if self._thread is not None or self._terminal_error is not None:
            return
        self._thread = Thread(
            target=self._run,
            name="threadline-uploader",
            daemon=True,
        )
        self._thread.start()
        self.trigger()

    def trigger(self, snapshot: dict[str, Any] | None = None) -> None:
        del snapshot
        if self._terminal_error is None:
            self._wake.set()

    def _run(self) -> None:
        immediate = True
        while not self._stop.is_set() and self._terminal_error is None:
            has_pending = bool(self.state_store.pending_uploads(limit=1))
            timeout = 0 if immediate else (self.retry_delay if has_pending else None)
            immediate = False
            self._wake.wait(timeout=timeout)
            self._wake.clear()
            if self._stop.is_set() or self._terminal_error is not None:
                break
            self.drain_once()

    def drain_once(self) -> int:
        """Upload consecutive full batches until empty, partial, or failed."""
        if self._terminal_error is not None:
            return 0

        confirmed_total = 0
        while not self._stop.is_set():
            submitted = self.state_store.pending_uploads(self.max_batch_size)
            if not submitted:
                break

            try:
                response = asyncio.run(
                    self.upload_function(
                        backend_url=self.backend_url,
                        ingestion_key=self.ingestion_key,
                        snapshots=submitted,
                    )
                )
                results = response.get("data", {}).get("results", [])
                submitted_pairs = {
                    (item["source_version_key"], item["snapshot_hash"])
                    for item in submitted
                }
                submitted_results = [
                    result
                    for result in results
                    if (
                        str(result.get("source_version_key")),
                        result.get("snapshot_hash"),
                    )
                    in submitted_pairs
                ]
                confirmed = self.state_store.mark_confirmed(submitted_results)
            except SourceUploadConflictError as exc:
                self._terminal_error = exc
                self.on_error(exc)
                self._stop.set()
                break
            except SourceUploadError as exc:
                self.on_error(exc)
                break
            except Exception as exc:
                self.on_error(SourceUploadError(f"Invalid batch upload response: {exc}"))
                break

            confirmed_total += len(confirmed)
            if len(confirmed) != len(submitted):
                self.on_error(
                    SourceUploadError(
                        "Source snapshot response omitted one or more submitted items; "
                        "unconfirmed snapshots remain queued"
                    )
                )
                break

        return confirmed_total

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None
