from __future__ import annotations

import errno
import importlib
import json
import sys
from io import BytesIO
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from tests.helpers import snapshot
from threadline_source import state as state_module
from threadline_source import watch_lock as watch_lock_module
from threadline_source.schemas import SourceState
from threadline_source.state import SourceStateStore
from threadline_source.watch_lock import (
    RepositoryWatcherLock,
    WatcherAlreadyRunningError,
)


def enqueue(store: SourceStateStore, index: int = 1) -> dict:
    key = store.create_pending_key()
    return store.attach_completed_snapshot(key, snapshot(index))


def result(item: dict, status: str = "accepted") -> dict:
    return {
        "source_version_key": item["source_version_key"],
        "snapshot_hash": item["snapshot_hash"],
        "status": status,
    }


def test_matching_accepted_and_existing_items_are_removed_and_confirmed(tmp_path):
    store = SourceStateStore(tmp_path)
    first = enqueue(store, 1)
    second = enqueue(store, 2)

    confirmed = store.mark_confirmed([result(first), result(second, "existing")])

    assert len(confirmed) == 2
    assert store.pending_uploads() == []
    state = store.snapshot()
    assert state.current.status == "confirmed"
    assert str(state.last_confirmed.source_version_key) == second["source_version_key"]


def test_missing_response_item_remains_queued_and_newer_current_is_preserved(tmp_path):
    store = SourceStateStore(tmp_path)
    older = enqueue(store, 1)
    newer = enqueue(store, 2)

    store.mark_confirmed([result(older)])

    assert store.pending_uploads() == [newer]
    current = store.current()
    assert str(current.source_version_key) == newer["source_version_key"]
    assert current.status == "pending"


def test_state_reloads_completed_pending_snapshots_with_original_keys(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = enqueue(store)

    reloaded = SourceStateStore(tmp_path)

    assert reloaded.pending_uploads() == [queued]
    assert str(reloaded.current().source_version_key) == queued["source_version_key"]


def test_atomic_state_writes_never_expose_partial_json(tmp_path):
    store = SourceStateStore(tmp_path)
    store.create_pending_key()
    reader_active = Event()
    stop_reader = Event()
    failures: list[Exception] = []
    valid_read_count = 0

    def read_repeatedly() -> None:
        nonlocal valid_read_count
        while not stop_reader.is_set():
            try:
                raw_state = store.path.read_text(encoding="utf-8")
                if not raw_state:
                    raise AssertionError("state file was empty")
                parsed_state = json.loads(raw_state)
                validated_state = SourceState.model_validate(parsed_state)
                if validated_state.current is None:
                    raise AssertionError("state file had no current source version")
                if parsed_state.get("schema_version") != 1:
                    raise AssertionError("state file was partial")
                valid_read_count += 1
                reader_active.set()
            except Exception as exc:  # pragma: no cover - assertion captures race
                failures.append(exc)
                stop_reader.set()

    reader = Thread(target=read_repeatedly)
    reader.start()
    try:
        assert reader_active.wait(2), "reader did not observe the initial state"
        for _ in range(100):
            store.create_pending_key(uuid4())
    finally:
        stop_reader.set()
        reader.join(timeout=5)

    assert not reader.is_alive()
    assert valid_read_count > 0
    assert failures == []


def test_second_watcher_lock_acquisition_fails_and_release_allows_reacquire(tmp_path):
    first = RepositoryWatcherLock(tmp_path)
    second = RepositoryWatcherLock(tmp_path)
    first.acquire()
    try:
        try:
            second.acquire()
        except WatcherAlreadyRunningError:
            pass
        else:  # pragma: no cover - platform flock contract
            raise AssertionError("second lock acquisition unexpectedly succeeded")
    finally:
        first.release()

    second.acquire()
    second.release()




def test_os_lock_contention_is_reported_as_watcher_contention(
    monkeypatch,
    tmp_path,
):
    lock = RepositoryWatcherLock(tmp_path)
    if watch_lock_module.os.name == "nt":
        import msvcrt

        monkeypatch.setattr(
            msvcrt,
            "locking",
            lambda *args: (_ for _ in ()).throw(OSError(errno.EACCES, "lock is held")),
        )
    else:
        import fcntl

        monkeypatch.setattr(
            fcntl,
            "flock",
            lambda *args: (_ for _ in ()).throw(OSError(errno.EAGAIN, "lock is held")),
        )

    with pytest.raises(WatcherAlreadyRunningError):
        lock.acquire()


def test_mocked_windows_locking_contention_is_reported_as_watcher_contention(
    monkeypatch,
    tmp_path,
):
    lock = RepositoryWatcherLock(tmp_path)
    lock_file = BytesIO()
    lock_file.fileno = lambda: 42
    fake_msvcrt = SimpleNamespace(
        LK_NBLCK=1,
        LK_UNLCK=2,
        locking=lambda *args: (_ for _ in ()).throw(
            OSError(errno.EACCES, "lock is held")
        ),
    )
    monkeypatch.setitem(sys.modules, "msvcrt", fake_msvcrt)
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: lock_file)
    monkeypatch.setattr(watch_lock_module.os, "name", "nt")

    with pytest.raises(WatcherAlreadyRunningError):
        lock.acquire()

    assert lock_file.closed


def test_mocked_windows_unexpected_lock_error_is_preserved(monkeypatch, tmp_path):
    lock = RepositoryWatcherLock(tmp_path)
    lock_file = BytesIO()
    lock_file.fileno = lambda: 42
    fake_msvcrt = SimpleNamespace(
        LK_NBLCK=1,
        LK_UNLCK=2,
        locking=lambda *args: (_ for _ in ()).throw(
            OSError(errno.EIO, "lock operation failed")
        ),
    )
    monkeypatch.setitem(sys.modules, "msvcrt", fake_msvcrt)
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: lock_file)
    monkeypatch.setattr(watch_lock_module.os, "name", "nt")

    with pytest.raises(OSError, match="lock operation failed") as raised:
        lock.acquire()

    assert raised.value.errno == errno.EIO
    assert not isinstance(raised.value, WatcherAlreadyRunningError)
    assert lock_file.closed


def test_permission_failure_opening_lock_file_is_not_contention(
    monkeypatch,
    tmp_path,
):
    lock = RepositoryWatcherLock(tmp_path)

    def fail_open(path, *args, **kwargs):
        raise PermissionError(errno.EACCES, "permission denied", str(path))

    monkeypatch.setattr(Path, "open", fail_open)

    with pytest.raises(PermissionError) as raised:
        lock.acquire()

    assert not isinstance(raised.value, WatcherAlreadyRunningError)
    assert lock.path.resolve() not in RepositoryWatcherLock._held_paths


def test_failure_writing_lock_byte_is_not_contention(monkeypatch, tmp_path):
    lock = RepositoryWatcherLock(tmp_path)

    class WriteFailingFile(BytesIO):
        def write(self, data):
            raise OSError(errno.EIO, "write failed")

    lock_file = WriteFailingFile()
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: lock_file)

    with pytest.raises(OSError, match="write failed") as raised:
        lock.acquire()

    assert not isinstance(raised.value, WatcherAlreadyRunningError)
    assert lock_file.closed


def test_unexpected_lock_operation_oserror_is_preserved(monkeypatch, tmp_path):
    lock = RepositoryWatcherLock(tmp_path)
    if watch_lock_module.os.name == "nt":
        import msvcrt

        monkeypatch.setattr(
            msvcrt,
            "locking",
            lambda *args: (_ for _ in ()).throw(
                OSError(errno.EIO, "lock operation failed")
            ),
        )
    else:
        import fcntl

        monkeypatch.setattr(
            fcntl,
            "flock",
            lambda *args: (_ for _ in ()).throw(
                OSError(errno.EIO, "lock operation failed")
            ),
        )

    with pytest.raises(OSError, match="lock operation failed") as raised:
        lock.acquire()

    assert raised.value.errno == errno.EIO
    assert not isinstance(raised.value, WatcherAlreadyRunningError)


def test_failed_lock_acquisition_removes_held_path(monkeypatch, tmp_path):
    lock = RepositoryWatcherLock(tmp_path)

    monkeypatch.setattr(
        RepositoryWatcherLock,
        "_ensure_lock_byte",
        staticmethod(
            lambda lock_file: (_ for _ in ()).throw(
                RuntimeError("initialization failed")
            )
        ),
    )

    with pytest.raises(RuntimeError, match="initialization failed"):
        lock.acquire()

    assert lock.path.resolve() not in RepositoryWatcherLock._held_paths


def test_failed_lock_acquisition_closes_open_file(monkeypatch, tmp_path):
    lock = RepositoryWatcherLock(tmp_path)
    lock_file = BytesIO()
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: lock_file)
    monkeypatch.setattr(
        RepositoryWatcherLock,
        "_lock_file",
        staticmethod(
            lambda opened_file: (_ for _ in ()).throw(OSError(errno.EIO, "failed"))
        ),
    )

    with pytest.raises(OSError, match="failed"):
        lock.acquire()

    assert lock_file.closed


def test_directory_fsync_is_skipped_on_windows(monkeypatch, tmp_path):
    monkeypatch.setattr(state_module.os, "name", "nt")
    monkeypatch.setattr(
        state_module.os,
        "open",
        lambda *args: (_ for _ in ()).throw(AssertionError("directory opened")),
    )

    state_module._fsync_directory(tmp_path)


def test_directory_fsync_is_preserved_where_supported(monkeypatch, tmp_path):
    calls: list[tuple[str, object]] = []
    monkeypatch.setattr(state_module.os, "name", "posix")
    monkeypatch.setattr(
        state_module.os,
        "open",
        lambda path, flags: calls.append(("open", path)) or 42,
    )
    monkeypatch.setattr(
        state_module.os,
        "fsync",
        lambda fd: calls.append(("fsync", fd)),
    )
    monkeypatch.setattr(
        state_module.os,
        "close",
        lambda fd: calls.append(("close", fd)),
    )

    state_module._fsync_directory(tmp_path)

    assert calls == [("open", tmp_path), ("fsync", 42), ("close", 42)]


def test_unsupported_directory_fsync_is_safely_skipped(monkeypatch, tmp_path):
    closed: list[int] = []
    monkeypatch.setattr(state_module.os, "name", "posix")
    monkeypatch.setattr(state_module.os, "open", lambda path, flags: 42)
    monkeypatch.setattr(
        state_module.os,
        "fsync",
        lambda fd: (_ for _ in ()).throw(OSError(errno.EINVAL, "unsupported")),
    )
    monkeypatch.setattr(state_module.os, "close", closed.append)

    state_module._fsync_directory(tmp_path)

    assert closed == [42]


def test_watch_modules_import_without_fcntl_on_windows(monkeypatch):
    monkeypatch.setitem(sys.modules, "fcntl", None)

    import threadline_source.cli as cli
    import threadline_source.watch_lock as watch_lock
    import threadline_source.watcher as watcher

    importlib.reload(watch_lock)
    importlib.reload(watcher)
    importlib.reload(cli)
