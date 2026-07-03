import hashlib
from pathlib import Path


def sha256_bytes(data: bytes) -> str:
    hash_func = hashlib.sha256()
    hash_func.update(data)
    return hash_func.hexdigest()


def hash_file(path: Path) -> str:
    content = path.read_bytes()
    hashed_content = sha256_bytes(content)
    return hashed_content


def compute_snapshot_hash(file_hashes: dict[str, str]) -> str:
    parts = []

    for file_path, file_hash in sorted(file_hashes.items()):
        parts.append(f"{file_path}:{file_hash}")

    snapshot_content = "\n".join(parts).encode("utf-8")

    return sha256_bytes(snapshot_content)


def compute_dirty_snapshot_hash(
    changed_file_hashes: dict[str, str],
) -> str | None:
    """
    Compute a hash only for dirty/changed files.

    If there are no changed files, return None.

    This answers:
    "What exact uncommitted source state exists on top of HEAD?"
    """
    if not changed_file_hashes:
        return None

    parts = []

    for file_path, file_hash in sorted(changed_file_hashes.items()):
        parts.append(f"{file_path}:{file_hash}")

    dirty_snapshot_content = "\n".join(parts).encode("utf-8")

    return sha256_bytes(dirty_snapshot_content)
