from pathlib import Path

from threadline_source.git_state import get_ignored_files, is_git_ignored

SOURCE_EXTENSIONS = {
    ".py",
}


IGNORED_DIR_NAMES = {
    ".git",
    ".venv",
    "venv",
    "env",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "node_modules",
    "dist",
    "build",
    ".next",
    ".turbo",
    "coverage",
    "tests",
    "test",
    "__tests__",
}


IGNORED_SUFFIXES = {
    ".pyc",
    ".pyo",
}

GENERATED_PATH_MARKERS = {
    ".egg-info",
    "__pycache__",
}


def is_ignored_directory_name(name: str) -> bool:
    return name in IGNORED_DIR_NAMES


def is_inside_ignored_directory(path: Path) -> bool:
    return any(part in IGNORED_DIR_NAMES for part in path.parts)


def is_ignored_generated_path(path: Path) -> bool:
    """
    Return True for generated/build metadata paths.

    Example:
    threadline_source.egg-info/PKG-INFO -> True
    """
    return any(
        marker in part for part in path.parts for marker in GENERATED_PATH_MARKERS
    )


def has_supported_source_extension(path: Path) -> bool:
    return path.suffix in SOURCE_EXTENSIONS


def has_ignored_suffix(path: Path) -> bool:
    return path.suffix in IGNORED_SUFFIXES


def is_relevant_source_file(path: str | Path) -> bool:
    candidate = Path(path)

    if is_inside_ignored_directory(candidate):
        return False

    if is_ignored_generated_path(candidate):
        return False

    if has_ignored_suffix(candidate):
        return False

    if not has_supported_source_extension(candidate):
        return False

    return True


def get_git_ignored_source_filter_set(repo_root: str | Path) -> set[str]:
    return get_ignored_files(Path(repo_root).resolve())


def is_relevant_non_ignored_source_file(
    path: str | Path,
    repo_root: str | Path,
    ignored_files: set[str] | None = None,
) -> bool:
    if not is_relevant_source_file(path):
        return False

    root = Path(repo_root).resolve()
    candidate = Path(path).resolve()

    try:
        relative_path = candidate.relative_to(root)
    except ValueError:
        return False

    relative_path_string = relative_path.as_posix()

    if ignored_files is not None:
        return relative_path_string not in ignored_files

    return not is_git_ignored(repo_root=root, path=candidate)


def filter_relevant_source_files(paths: list[str]) -> list[str]:
    """
    Given a list of Git-reported paths, return only relevant source files.

    Example input:
    [
        "threadline_source/cli.py",
        "threadline_source.egg-info/PKG-INFO",
        ".venv/lib/site.py",
        "README.md",
    ]

    Example output:
    [
        "threadline_source/cli.py",
    ]
    """
    relevant_source = []
    for path in paths:
        if not is_relevant_source_file(path):
            continue
        relevant_source.append(path)
    return sorted(relevant_source)
