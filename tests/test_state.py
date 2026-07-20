from __future__ import annotations

import errno
import importlib
import json
import sys
from uuid import uuid4

from tests.helpers import snapshot
from threadline_source import state as state_module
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
    for _ in range(5):
        store.create_pending_key(uuid4())
        assert json.loads(store.path.read_text(encoding="utf-8"))["current"]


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
