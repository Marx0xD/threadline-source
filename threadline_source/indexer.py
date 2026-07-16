from pathlib import Path
from typing import Any

from threadline_source.filters import (
    get_git_ignored_source_filter_set,
    is_relevant_non_ignored_source_file,
)
from threadline_source.hashing import hash_file
from threadline_source.parser import parse_python_file
from threadline_source.schemas import ParsedSourceFile


def index_project(repo_root: Path) -> list[dict[str, Any]]:
    """
    Index all relevant source files inside an already-resolved Git repo root.

    Caller is responsible for:
    - resolving input path
    - finding repo root
    - passing repo_root here
    """
    indexed_files: list[dict[str, Any]] = []
    repo_root = repo_root.resolve()
    ignored_files = get_git_ignored_source_filter_set(repo_root)
    for file_path in discover_source_files(
        repo_root=repo_root, ignored_files=ignored_files
    ):
        indexed_files.append(index_source_file(repo_root=repo_root, path=file_path))

    return indexed_files


def discover_source_files(
    repo_root: Path, ignored_files: set[str] | None = None
) -> list[Path]:
    """
    Walk repo_root and return relevant source files.

    Should use:
    - is_relevant_non_ignored_source_file(path, repo_root, ignored_files)
    """

    root = repo_root.resolve()
    source_files = []

    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if not is_relevant_non_ignored_source_file(
            path=path, repo_root=root, ignored_files=ignored_files
        ):
            continue
        source_files.append(path)
    return sorted(source_files)


def index_source_file(
    path: Path,
    repo_root: Path,
) -> dict[str, Any]:
    """
    Index one source file.

    Coordinates:
    - parse supported source file
    - build source file index payload
    """

    parsed_files: ParsedSourceFile = parse_supported_source_file(path=path)

    return build_source_file_index_payload(
        path=path, repo_root=repo_root, parsed_file=parsed_files
    )


def parse_supported_source_file(path: Path) -> ParsedSourceFile:
    if path.suffix == ".py":
        return parse_python_file(path)

    raise ValueError(f"Unsupported source file type: {path.suffix}")


def build_source_file_index_payload(
    path: Path,
    repo_root: Path,
    parsed_file: ParsedSourceFile,
) -> dict[str, Any]:
    path = path.resolve()
    repo_root = repo_root.resolve()
    return {
        "file_path": str(path),
        "relative_path": str(path.relative_to(repo_root)),
        "file_hash": hash_file(path=path),
        "language": parsed_file.language,
        "parse_status": parsed_file.parse_status,
        "error": parsed_file.error,
        "symbols": [symbol.model_dump() for symbol in parsed_file.symbols],
        "routes": [route.model_dump() for route in parsed_file.routes],
    }
