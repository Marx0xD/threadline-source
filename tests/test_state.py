from __future__ import annotations

import json
from threading import Event, Thread
from uuid import uuid4

from tests.helpers import snapshot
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
    stop = Event()
    failures: list[Exception] = []

    def read_repeatedly() -> None:
        while not stop.is_set():
            try:
                json.loads(store.path.read_text(encoding="utf-8"))
            except Exception as exc:  # pragma: no cover - assertion captures race
                failures.append(exc)
                stop.set()

    reader = Thread(target=read_repeatedly)
    reader.start()
    for _ in range(50):
        store.create_pending_key(uuid4())
    stop.set()
    reader.join()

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
