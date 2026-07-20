"""Process-level locking for a repository source watcher."""

from __future__ import annotations

import fcntl
from pathlib import Path
from typing import IO


class WatcherAlreadyRunningError(RuntimeError):
    """Raised when another watcher already owns the repository lock."""


class RepositoryWatcherLock:
    """Hold an advisory OS lock at ``.threadline/watcher.lock``."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root.resolve()
        self.path = self.repo_root / ".threadline" / "watcher.lock"
        self._file: IO[str] | None = None

    def acquire(self) -> None:
        if self._file is not None:
            return

        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_file = self.path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            lock_file.close()
            raise WatcherAlreadyRunningError(
                f"Another Threadline Source watcher is already running for {self.repo_root}"
            ) from exc

        self._file = lock_file

    def release(self) -> None:
        if self._file is None:
            return
        try:
            fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        finally:
            self._file.close()
            self._file = None

    def __enter__(self) -> "RepositoryWatcherLock":
        self.acquire()
        return self

    def __exit__(self, *args: object) -> None:
        self.release()
