from __future__ import annotations

import time
from threading import Event, Lock
from uuid import uuid4

from watchdog.events import FileModifiedEvent

from tests.helpers import snapshot
from threadline_source import watcher as watcher_module
from threadline_source.client import SourceUploadConflictError, SourceUploadError
from threadline_source.state import SourceStateStore
from threadline_source.watch_batch import SnapshotBatchUploader, WatchBatchCoordinator
from threadline_source.watcher import SourceChangeHandler, recover_watcher_state


def coordinator(
    tmp_path,
    builder,
    ready: list[dict],
    quiet_period: float = 0.01,
) -> tuple[SourceStateStore, WatchBatchCoordinator, SourceChangeHandler]:
    store = SourceStateStore(tmp_path)
    batches = WatchBatchCoordinator(
        repo_root=tmp_path,
        state_store=store,
        snapshot_builder=builder,
        on_snapshot_ready=ready.append,
        quiet_period=quiet_period,
    )
    return store, batches, SourceChangeHandler(batches)


def enqueue(store: SourceStateStore, index: int) -> dict:
    return store.attach_completed_snapshot(store.create_pending_key(), snapshot(index))


def success_response(items: list[dict]) -> dict:
    return {
        "data": {
            "results": [
                {
                    "source_version_key": item["source_version_key"],
                    "snapshot_hash": item["snapshot_hash"],
                    "status": "existing" if index % 2 else "accepted",
                }
                for index, item in enumerate(items)
            ]
        },
        "message": "Source snapshots ingested",
    }


def test_200_watchdog_events_in_one_debounce_create_one_key_build_and_snapshot(
    tmp_path,
):
    builds: list[int] = []
    ready: list[dict] = []

    def build(repo_root):
        builds.append(1)
        return snapshot(1)

    store, batches, handler = coordinator(tmp_path, build, ready)
    try:
        for _ in range(200):
            handler.on_modified(FileModifiedEvent(str(tmp_path / "app.py")))
        key = str(store.current().source_version_key)

        assert batches.wait_for_idle()
        assert len(builds) == 1
        assert len(ready) == 1
        assert ready[0]["source_version_key"] == key
        assert store.pending_uploads() == ready
    finally:
        batches.close()


def test_irrelevant_events_create_no_key_build_or_upload(tmp_path):
    builds: list[int] = []
    ready: list[dict] = []
    store, batches, handler = coordinator(
        tmp_path,
        lambda root: builds.append(1) or snapshot(1),
        ready,
    )
    try:
        handler.on_modified(FileModifiedEvent(str(tmp_path / "README.md")))
        assert batches.wait_for_idle()
        assert store.current() is None
        assert builds == []
        assert ready == []
    finally:
        batches.close()


def test_two_separate_quiet_periods_create_two_keys_and_snapshots(tmp_path):
    build_count = 0
    ready: list[dict] = []

    def build(root):
        nonlocal build_count
        build_count += 1
        return snapshot(build_count)

    store, batches, handler = coordinator(tmp_path, build, ready)
    try:
        handler.on_modified(FileModifiedEvent(str(tmp_path / "app.py")))
        first_key = str(store.current().source_version_key)
        assert batches.wait_for_idle()

        handler.on_modified(FileModifiedEvent(str(tmp_path / "app.py")))
        second_key = str(store.current().source_version_key)
        assert batches.wait_for_idle()

        assert first_key != second_key
        assert [item["source_version_key"] for item in ready] == [
            first_key,
            second_key,
        ]
    finally:
        batches.close()


def test_event_during_build_writes_next_key_immediately_and_serializes_builds(tmp_path):
    build_started = Event()
    release_first = Event()
    active_lock = Lock()
    active = 0
    max_active = 0
    build_count = 0
    ready: list[dict] = []

    def build(root):
        nonlocal active, max_active, build_count
        with active_lock:
            active += 1
            max_active = max(max_active, active)
            build_count += 1
            index = build_count
        if index == 1:
            build_started.set()
            assert release_first.wait(2)
        result = snapshot(index)
        with active_lock:
            active -= 1
        return result

    store, batches, handler = coordinator(tmp_path, build, ready)
    try:
        handler.on_modified(FileModifiedEvent(str(tmp_path / "app.py")))
        first_key = str(store.current().source_version_key)
        assert build_started.wait(2)

        handler.on_modified(FileModifiedEvent(str(tmp_path / "next.py")))
        second_key = str(store.current().source_version_key)
        assert second_key != first_key

        release_first.set()
        assert batches.wait_for_idle()
        assert max_active == 1
        assert [item["source_version_key"] for item in ready] == [
            first_key,
            second_key,
        ]
    finally:
        release_first.set()
        batches.close()


def test_uploader_sends_three_queued_snapshots_in_one_request(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = [enqueue(store, index) for index in range(1, 4)]
    calls: list[list[dict]] = []

    async def upload(**kwargs):
        calls.append(kwargs["snapshots"])
        return success_response(kwargs["snapshots"])

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        upload_function=upload,
    )

    assert uploader.drain_once() == 3
    assert calls == [queued]
    assert store.pending_uploads() == []


def test_uploader_splits_requests_by_max_batch_size(tmp_path):
    store = SourceStateStore(tmp_path)
    for index in range(1, 6):
        enqueue(store, index)
    call_sizes: list[int] = []

    async def upload(**kwargs):
        call_sizes.append(len(kwargs["snapshots"]))
        return success_response(kwargs["snapshots"])

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        max_batch_size=2,
        upload_function=upload,
    )

    assert uploader.drain_once() == 5
    assert call_sizes == [2, 2, 1]


def test_missing_response_item_remains_queued(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = [enqueue(store, index) for index in range(1, 4)]
    errors: list[SourceUploadError] = []

    async def upload(**kwargs):
        return success_response(kwargs["snapshots"][:2])

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        upload_function=upload,
        on_error=errors.append,
    )

    assert uploader.drain_once() == 2
    assert store.pending_uploads() == [queued[2]]
    assert "omitted" in str(errors[0])


def test_network_failure_keeps_all_items_and_original_keys(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = [enqueue(store, index) for index in range(1, 4)]
    errors: list[SourceUploadError] = []

    async def upload(**kwargs):
        raise SourceUploadError("offline")

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        upload_function=upload,
        on_error=errors.append,
    )

    assert uploader.drain_once() == 0
    assert store.pending_uploads() == queued
    assert str(errors[0]) == "offline"


def test_conflict_is_surfaced_without_replacing_queued_item(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = enqueue(store, 1)
    errors: list[SourceUploadError] = []

    async def upload(**kwargs):
        raise SourceUploadConflictError("key conflict")

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        upload_function=upload,
        on_error=errors.append,
    )

    assert uploader.drain_once() == 0
    assert store.pending_uploads() == [queued]
    assert isinstance(errors[0], SourceUploadConflictError)


def test_conflict_enters_terminal_state_and_is_not_retried(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = enqueue(store, 1)
    calls = 0
    errors: list[SourceUploadError] = []

    async def upload(**kwargs):
        nonlocal calls
        calls += 1
        raise SourceUploadConflictError("key conflict")

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        retry_delay=0.01,
        upload_function=upload,
        on_error=errors.append,
    )
    uploader.start()
    try:
        deadline = time.monotonic() + 1
        while not errors and time.monotonic() < deadline:
            time.sleep(0.005)
        uploader.trigger()
        time.sleep(0.05)

        assert calls == 1
        assert len(errors) == 1
        assert isinstance(errors[0], SourceUploadConflictError)
        assert uploader.terminal_error is errors[0]
        assert store.pending_uploads() == [queued]
    finally:
        uploader.stop()


def test_transient_upload_failure_retries_original_key(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = enqueue(store, 1)
    submitted_keys: list[str] = []
    completed = Event()

    async def upload(**kwargs):
        submitted_keys.append(kwargs["snapshots"][0]["source_version_key"])
        if len(submitted_keys) == 1:
            raise SourceUploadError("offline")
        completed.set()
        return success_response(kwargs["snapshots"])

    uploader = SnapshotBatchUploader(
        store,
        "https://threadline.test/snapshots",
        "secret",
        retry_delay=0.02,
        upload_function=upload,
    )
    uploader.start()
    try:
        assert completed.wait(1)
        assert submitted_keys == [
            queued["source_version_key"],
            queued["source_version_key"],
        ]
    finally:
        uploader.stop()


def test_restart_retries_completed_snapshot_with_original_key(tmp_path):
    first_store = SourceStateStore(tmp_path)
    queued = enqueue(first_store, 1)
    reloaded_store = SourceStateStore(tmp_path)
    submitted_keys: list[str] = []

    async def upload(**kwargs):
        submitted_keys.extend(
            item["source_version_key"] for item in kwargs["snapshots"]
        )
        return success_response(kwargs["snapshots"])

    uploader = SnapshotBatchUploader(
        reloaded_store,
        "https://threadline.test/snapshots",
        "secret",
        upload_function=upload,
    )

    uploader.drain_once()
    assert submitted_keys == [queued["source_version_key"]]


def test_restart_rebuilds_pending_key_without_completed_payload(tmp_path):
    first_store = SourceStateStore(tmp_path)
    original_key = first_store.create_pending_key()
    reloaded_store = SourceStateStore(tmp_path)
    ready: list[dict] = []
    batches = WatchBatchCoordinator(
        tmp_path,
        reloaded_store,
        lambda root: snapshot(1),
        ready.append,
        quiet_period=0,
    )
    try:
        recover_watcher_state(
            tmp_path,
            reloaded_store,
            batches,
            ready.append,
            snapshot_builder=lambda root: snapshot(99),
        )
        assert batches.wait_for_idle()
        assert ready[0]["source_version_key"] == original_key
    finally:
        batches.close()


def test_confirmed_unchanged_restart_queues_new_key_before_build(tmp_path):
    store = SourceStateStore(tmp_path)
    queued = enqueue(store, 1)
    store.mark_confirmed(
        [
            {
                "source_version_key": queued["source_version_key"],
                "snapshot_hash": queued["snapshot_hash"],
                "status": "accepted",
            }
        ]
    )
    ready: list[dict] = []
    observed: list[tuple[str, str]] = []

    def build(root):
        persisted = SourceStateStore(root).snapshot()
        observed.append(
            (
                str(persisted.current.source_version_key),
                str(persisted.last_confirmed.source_version_key),
            )
        )
        return snapshot(1)

    batches = WatchBatchCoordinator(
        tmp_path,
        store,
        build,
        ready.append,
    )
    try:
        recover_watcher_state(
            tmp_path,
            store,
            batches,
            ready.append,
        )
        assert batches.wait_for_idle()
        new_key = ready[0]["source_version_key"]
        assert new_key != queued["source_version_key"]
        assert observed == [(new_key, queued["source_version_key"])]
        assert store.pending_uploads() == ready
        assert str(store.current().source_version_key) == new_key
    finally:
        batches.close()


def test_event_during_recovery_gets_later_key_and_serialized_build(tmp_path):
    store = SourceStateStore(tmp_path)
    recovery_started = Event()
    release_recovery = Event()
    active = 0
    max_active = 0
    build_count = 0
    lock = Lock()
    ready: list[dict] = []

    def build(root):
        nonlocal active, max_active, build_count
        with lock:
            active += 1
            max_active = max(max_active, active)
            build_count += 1
            index = build_count
        if index == 1:
            recovery_started.set()
            assert release_recovery.wait(2)
        with lock:
            active -= 1
        return snapshot(index)

    batches = WatchBatchCoordinator(
        tmp_path,
        store,
        build,
        ready.append,
        quiet_period=0.01,
    )
    handler = SourceChangeHandler(batches)
    try:
        recovery_key = batches.prepare_recovery()
        batches.start_recovery()
        assert recovery_started.wait(1)

        handler.on_modified(FileModifiedEvent(str(tmp_path / "changed.py")))
        event_key = str(store.current().source_version_key)
        assert event_key != recovery_key

        release_recovery.set()
        assert batches.wait_for_idle()
        assert max_active == 1
        assert [item["source_version_key"] for item in ready] == [
            recovery_key,
            event_key,
        ]
    finally:
        release_recovery.set()
        batches.close()


def test_irrelevant_event_during_recovery_creates_no_extra_key(tmp_path):
    store = SourceStateStore(tmp_path)
    started = Event()
    release = Event()
    ready: list[dict] = []

    def build(root):
        started.set()
        assert release.wait(2)
        return snapshot(1)

    batches = WatchBatchCoordinator(tmp_path, store, build, ready.append)
    handler = SourceChangeHandler(batches)
    try:
        recovery_key = batches.prepare_recovery()
        batches.start_recovery()
        assert started.wait(1)
        handler.on_modified(FileModifiedEvent(str(tmp_path / "README.md")))
        assert str(store.current().source_version_key) == recovery_key
        release.set()
        assert batches.wait_for_idle()
        assert len(ready) == 1
    finally:
        release.set()
        batches.close()


def test_build_failure_reports_and_retries_same_key_before_later_event(tmp_path):
    store = SourceStateStore(tmp_path)
    attempts: list[float] = []
    errors: list[Exception] = []
    ready: list[dict] = []

    def build(root):
        attempts.append(time.monotonic())
        if len(attempts) == 1:
            raise RuntimeError("index failed")
        return snapshot(len(attempts))

    batches = WatchBatchCoordinator(
        tmp_path,
        store,
        build,
        ready.append,
        quiet_period=0.01,
        build_retry_delay=0.05,
        on_error=errors.append,
    )
    handler = SourceChangeHandler(batches)
    try:
        handler.on_modified(FileModifiedEvent(str(tmp_path / "first.py")))
        original_key = str(store.current().source_version_key)
        deadline = time.monotonic() + 1
        while not errors and time.monotonic() < deadline:
            time.sleep(0.005)

        assert str(store.current().source_version_key) == original_key
        handler.on_modified(FileModifiedEvent(str(tmp_path / "later.py")))
        later_key = str(store.current().source_version_key)
        assert later_key != original_key
        assert batches.wait_for_idle()

        assert str(errors[0]) == "index failed"
        assert attempts[1] - attempts[0] >= 0.04
        assert [item["source_version_key"] for item in ready] == [
            original_key,
            later_key,
        ]
    finally:
        batches.close()


def test_snapshot_ready_failure_retries_callback_without_rebuilding(tmp_path):
    store = SourceStateStore(tmp_path)
    builds = 0
    callbacks: list[str] = []
    completed = Event()

    def build(root):
        nonlocal builds
        builds += 1
        return snapshot(1)

    def ready(item):
        callbacks.append(item["source_version_key"])
        if len(callbacks) == 1:
            raise RuntimeError("wake failed")
        completed.set()

    batches = WatchBatchCoordinator(
        tmp_path,
        store,
        build,
        ready,
        quiet_period=0,
        build_retry_delay=0.02,
    )
    key = store.create_pending_key()
    try:
        batches.rebuild_pending_key(key)
        assert completed.wait(1)
        assert builds == 1
        assert callbacks == [key, key]
        assert store.pending_uploads()[0]["source_version_key"] == key
    finally:
        batches.close()


def test_close_cancels_scheduled_build_retry(tmp_path):
    attempts = 0
    failed = Event()

    def build(root):
        nonlocal attempts
        attempts += 1
        failed.set()
        raise RuntimeError("failed")

    store = SourceStateStore(tmp_path)
    batches = WatchBatchCoordinator(
        tmp_path,
        store,
        build,
        lambda item: None,
        quiet_period=0,
        build_retry_delay=0.1,
    )
    batches.rebuild_pending_key(store.create_pending_key())
    assert failed.wait(1)
    batches.close()
    time.sleep(0.15)
    assert attempts == 1


def test_observer_startup_failure_cleans_up_components(monkeypatch, tmp_path):
    cleaned: list[str] = []

    class FakeUploader:
        def __init__(self, **kwargs):
            pass

        def trigger(self, snapshot=None):
            pass

        def start(self):
            raise AssertionError("uploader must not start")

        def stop(self):
            cleaned.append("uploader")

    class FakeCoordinator:
        def __init__(self, **kwargs):
            pass

        def prepare_recovery(self):
            return str(uuid4())

        def start_recovery(self):
            raise AssertionError("recovery must not start")

        def close(self):
            cleaned.append("coordinator")

    class FakeObserver:
        def schedule(self, *args, **kwargs):
            pass

        def start(self):
            raise RuntimeError("observer failed")

        def stop(self):
            cleaned.append("observer")

        def is_alive(self):
            return False

        def join(self):
            raise AssertionError("unstarted observer must not be joined")

    monkeypatch.setattr(watcher_module, "SnapshotBatchUploader", FakeUploader)
    monkeypatch.setattr(watcher_module, "WatchBatchCoordinator", FakeCoordinator)
    monkeypatch.setattr(watcher_module, "Observer", FakeObserver)

    try:
        watcher_module.watch_project(tmp_path, "secret", "https://threadline.test")
    except RuntimeError as exc:
        assert str(exc) == "observer failed"
    else:
        raise AssertionError("startup failure was not propagated")

    assert cleaned == ["observer", "coordinator", "uploader"]
