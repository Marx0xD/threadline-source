"""Durable, repository-local state for source snapshot ingestion."""

from __future__ import annotations

import errno
import os
from copy import deepcopy
from pathlib import Path
from threading import RLock
from typing import Any, Iterable
from uuid import UUID, uuid4

from pydantic import ValidationError

from threadline_source.client import prepare_snapshot_for_upload
from threadline_source.schemas import (
    ConfirmedSourceVersion,
    CurrentSourceVersion,
    SourceSnapshotBatchResultItem,
    SourceSnapshotUploadItem,
    SourceState,
)


class SourceStateError(RuntimeError):
    """Raised when durable source state is invalid or cannot be reconciled."""


class SourceStateStore:
    """Own and atomically persist ``.threadline/source-state.json``."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root.resolve()
        self.state_dir = self.repo_root / ".threadline"
        self.path = self.state_dir / "source-state.json"
        self._lock = RLock()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self._state = self._load()

    def _load(self) -> SourceState:
        if not self.path.exists():
            return SourceState()

        try:
            return SourceState.model_validate_json(self.path.read_text(encoding="utf-8"))
        except (OSError, ValidationError, ValueError) as exc:
            raise SourceStateError(f"Invalid source state at {self.path}: {exc}") from exc

    def snapshot(self) -> SourceState:
        with self._lock:
            return self._state.model_copy(deep=True)

    def pending_uploads(self, limit: int | None = None) -> list[dict[str, Any]]:
        with self._lock:
            items = self._state.pending_uploads
            if limit is not None:
                items = items[:limit]
            return [item.model_dump(mode="json") for item in items]

    def current(self) -> CurrentSourceVersion | None:
        with self._lock:
            if self._state.current is None:
                return None
            current = self._state.current.model_copy(deep=True)
            if not current.files and current.snapshot_hash is not None:
                queued = next(
                    (
                        item
                        for item in self._state.pending_uploads
                        if item.source_version_key == current.source_version_key
                        and item.snapshot_hash == current.snapshot_hash
                    ),
                    None,
                )
                if queued is not None:
                    current.files = [
                        file.model_copy(deep=True) for file in queued.files
                    ]
            return current

    def create_pending_key(self, source_version_key: UUID | str | None = None) -> str:
        key = UUID(str(source_version_key)) if source_version_key else uuid4()
        with self._lock:
            self._state.current = CurrentSourceVersion(
                source_version_key=key,
                snapshot_hash=None,
                status="pending",
            )
            self._write_locked()
        return str(key)

    def attach_completed_snapshot(
        self,
        source_version_key: UUID | str,
        snapshot: dict[str, Any],
    ) -> dict[str, Any]:
        key = UUID(str(source_version_key))
        payload = prepare_snapshot_for_upload(deepcopy(snapshot))
        payload["source_version_key"] = str(key)

        try:
            item = SourceSnapshotUploadItem.model_validate(payload)
        except ValidationError as exc:
            raise SourceStateError(f"Invalid completed source snapshot: {exc}") from exc

        with self._lock:
            for queued in self._state.pending_uploads:
                if queued.source_version_key != key:
                    continue
                if queued.snapshot_hash != item.snapshot_hash:
                    raise SourceStateError(
                        "source_version_key is already queued with a different snapshot hash"
                    )
                return queued.model_dump(mode="json")

            self._state.pending_uploads.append(item)
            current = self._state.current
            if current is not None and current.source_version_key == key:
                current.snapshot_hash = item.snapshot_hash
                current.status = "pending"
                current.files = [file.model_copy(deep=True) for file in item.files]
            self._write_locked()
            return item.model_dump(mode="json")

    def has_completed_payload(self, source_version_key: UUID | str) -> bool:
        key = UUID(str(source_version_key))
        with self._lock:
            return any(
                item.source_version_key == key
                for item in self._state.pending_uploads
            )

    def mark_confirmed(
        self,
        results: Iterable[dict[str, Any] | SourceSnapshotBatchResultItem],
    ) -> list[tuple[str, str]]:
        parsed_results: list[SourceSnapshotBatchResultItem] = []
        for result in results:
            try:
                parsed = (
                    result
                    if isinstance(result, SourceSnapshotBatchResultItem)
                    else SourceSnapshotBatchResultItem.model_validate(result)
                )
            except ValidationError:
                continue
            if parsed.status in {"accepted", "existing"}:
                parsed_results.append(parsed)

        confirmed_pairs = {
            (result.source_version_key, result.snapshot_hash)
            for result in parsed_results
        }
        if not confirmed_pairs:
            return []

        with self._lock:
            matched_items = [
                item
                for item in self._state.pending_uploads
                if (item.source_version_key, item.snapshot_hash) in confirmed_pairs
            ]
            if not matched_items:
                return []

            matched_pairs = {
                (item.source_version_key, item.snapshot_hash) for item in matched_items
            }
            self._state.pending_uploads = [
                item
                for item in self._state.pending_uploads
                if (item.source_version_key, item.snapshot_hash) not in matched_pairs
            ]

            last = matched_items[-1]
            self._state.last_confirmed = ConfirmedSourceVersion(
                source_version_key=last.source_version_key,
                snapshot_hash=last.snapshot_hash,
            )

            current = self._state.current
            if (
                current is not None
                and current.snapshot_hash is not None
                and (current.source_version_key, current.snapshot_hash) in matched_pairs
            ):
                current.status = "confirmed"

            self._write_locked()
            return [
                (str(item.source_version_key), item.snapshot_hash)
                for item in matched_items
            ]

    def _write_locked(self) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        temporary_path = self.state_dir / f".source-state-{uuid4().hex}.tmp"
        serialized = self._state.model_dump_json(indent=2)

        try:
            with temporary_path.open("w", encoding="utf-8") as state_file:
                state_file.write(serialized)
                state_file.write("\n")
                state_file.flush()
                os.fsync(state_file.fileno())
            os.replace(temporary_path, self.path)
            _fsync_directory(self.state_dir)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()


def _fsync_directory(directory: Path) -> None:
    """Fsync a directory unless the platform does not support doing so."""
    if os.name == "nt":
        return

    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY

    try:
        directory_fd = os.open(directory, flags)
    except OSError as exc:
        if exc.errno in _UNSUPPORTED_DIRECTORY_FSYNC_ERRNOS:
            return
        raise

    try:
        os.fsync(directory_fd)
    except OSError as exc:
        if exc.errno not in _UNSUPPORTED_DIRECTORY_FSYNC_ERRNOS:
            raise
    finally:
        os.close(directory_fd)


_UNSUPPORTED_DIRECTORY_FSYNC_ERRNOS = {
    errno.EINVAL,
    getattr(errno, "ENOTSUP", errno.EINVAL),
    getattr(errno, "EOPNOTSUPP", errno.EINVAL),
}
