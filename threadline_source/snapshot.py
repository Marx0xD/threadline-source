from pathlib import Path
from typing import Any

from threadline_source.git_state import get_head_commit, is_dirty
from threadline_source.hashing import compute_snapshot_hash


def build_source_snapshot(
    repo_root: Path,
    indexed_files: list[dict[str, Any]],
) -> dict[str, Any]:
    repo_root = repo_root.resolve()

    git_metadata = get_snapshot_git_metadata(repo_root)
    snapshot_hash = compute_source_snapshot_hash(indexed_files)

    return build_snapshot_payload(
        repo_root=repo_root,
        indexed_files=indexed_files,
        git_metadata=git_metadata,
        snapshot_hash=snapshot_hash,
    )


def get_snapshot_git_metadata(repo_root: Path) -> dict[str, Any]:
    """
    Read Git metadata for the snapshot.

    Should include:
    - head_commit
    - is_dirty
    """

    return {
        "head_commit": get_head_commit(repo_root),
        "is_dirty": is_dirty(repo_root),
    }


def compute_source_snapshot_hash(
    indexed_files: list[dict[str, Any]],
) -> str:
    file_hashes: dict[str, str] = {}

    for indexed_file in indexed_files:
        relative_path = indexed_file["relative_path"]
        file_hash = indexed_file["file_hash"]

        file_hashes[relative_path] = file_hash

    return compute_snapshot_hash(file_hashes)


def build_snapshot_payload(
    repo_root: Path,
    indexed_files: list[dict[str, Any]],
    git_metadata: dict[str, Any],
    snapshot_hash: str,
) -> dict[str, Any]:
    """
    Build the final snapshot payload.

    This is the object the client will eventually upload.
    """

    return {
        "repo_root": str(repo_root),
        "head_commit": git_metadata["head_commit"],
        "is_dirty": git_metadata["is_dirty"],
        "snapshot_hash": snapshot_hash,
        "files": indexed_files,
    }
