"""Process-level locking for a repository source watcher."""

from __future__ import annotations

import errno
import os
from pathlib import Path
from threading import Lock
from typing import BinaryIO, ClassVar


class WatcherAlreadyRunningError(RuntimeError):
    """Raised when another watcher already owns the repository lock."""


class _LockContentionError(RuntimeError):
    """Internal signal raised only by an operating-system lock operation."""


class RepositoryWatcherLock:
    """Hold an advisory OS lock at ``.threadline/watcher.lock``."""

    _held_paths: ClassVar[set[Path]] = set()
    _held_paths_lock: ClassVar[Lock] = Lock()

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root.resolve()
        self.path = self.repo_root / ".threadline" / "watcher.lock"
        self._file: BinaryIO | None = None

    def acquire(self) -> None:
        if self._file is not None:
            return

        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.path.resolve()
        with self._held_paths_lock:
            if lock_path in self._held_paths:
                raise WatcherAlreadyRunningError(
                    f"Another Threadline Source watcher is already running for {self.repo_root}"
                )
            self._held_paths.add(lock_path)

        lock_file: BinaryIO | None = None
        try:
            lock_file = self.path.open("a+b")
            self._ensure_lock_byte(lock_file)
            try:
                self._lock_file(lock_file)
            except _LockContentionError as exc:
                raise WatcherAlreadyRunningError(
                    "Another Threadline Source watcher is already running "
                    f"for {self.repo_root}"
                ) from exc
        except BaseException:
            if lock_file is not None:
                try:
                    lock_file.close()
                except OSError:
                    pass
            with self._held_paths_lock:
                self._held_paths.discard(lock_path)
            raise

        self._file = lock_file

    def release(self) -> None:
        if self._file is None:
            return
        lock_path = self.path.resolve()
        try:
            self._unlock_file(self._file)
        finally:
            self._file.close()
            self._file = None
            with self._held_paths_lock:
                self._held_paths.discard(lock_path)

    @staticmethod
    def _ensure_lock_byte(lock_file: BinaryIO) -> None:
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        lock_file.seek(0)

    @staticmethod
    def _lock_file(lock_file: BinaryIO) -> None:
        if os.name == "nt":
            import msvcrt

            lock_file.seek(0)
            try:
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                if RepositoryWatcherLock._is_lock_contention_error(exc):
                    raise _LockContentionError from exc
                raise
            return

        import fcntl

        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if RepositoryWatcherLock._is_lock_contention_error(exc):
                raise _LockContentionError from exc
            raise

    @staticmethod
    def _is_lock_contention_error(error: OSError) -> bool:
        if os.name == "nt":
            return error.errno in {
                errno.EACCES,
                errno.EAGAIN,
                getattr(errno, "EDEADLK", errno.EACCES),
            } or getattr(error, "winerror", None) in {32, 33, 36}

        return error.errno in {errno.EACCES, errno.EAGAIN}

    @staticmethod
    def _unlock_file(lock_file: BinaryIO) -> None:
        if os.name == "nt":
            import msvcrt

            lock_file.seek(0)
            msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
            return

        import fcntl

        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def __enter__(self) -> "RepositoryWatcherLock":
        self.acquire()
        return self

    def __exit__(self, *args: object) -> None:
        self.release()
