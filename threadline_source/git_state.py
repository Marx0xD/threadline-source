import subprocess
from pathlib import Path


class GitCommandError(RuntimeError):
    pass


def run_git_command(cwd: Path, args: list[str]) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        raise GitCommandError(result.stderr.strip())
    return result.stdout.strip()


def get_repo_root(path: Path) -> Path:
    output = run_git_command(
        cwd=path,
        args=["rev-parse", "--show-toplevel"],
    )
    return Path(output)


def get_head_commit(repo_root: Path) -> str:
    return run_git_command(
        cwd=repo_root,
        args=["rev-parse", "HEAD"],
    )


def get_git_status_porcelain(repo_root: Path) -> str:
    return run_git_command(
        cwd=repo_root,
        args=[
            "status",
            "--porcelain",
            "--",
            ".",
            ":(exclude).threadline",
            ":(exclude).threadline/**",
        ],
    )


def is_dirty(repo_root: Path) -> bool:
    return bool(get_git_status_porcelain(repo_root))


def get_unstaged_changed_files(repo_root: Path) -> list[str]:
    output = run_git_command(
        cwd=repo_root,
        args=["diff", "--name-only"],
    )
    return [line for line in output.splitlines() if line]


def get_staged_changed_files(repo_root: Path) -> list[str]:
    output = run_git_command(
        cwd=repo_root,
        args=["diff", "--cached", "--name-only"],
    )
    return [line for line in output.splitlines() if line]


def get_untracked_files(repo_root: Path) -> list[str]:
    output = run_git_command(
        cwd=repo_root,
        args=["ls-files", "--others", "--exclude-standard"],
    )
    return [line for line in output.splitlines() if line]


def get_changed_files(repo_root: Path) -> list[str]:
    files: set[str] = set()

    files.update(get_unstaged_changed_files(repo_root))
    files.update(get_staged_changed_files(repo_root))
    files.update(get_untracked_files(repo_root))

    return sorted(files)


def get_ignored_files(repo_root: Path) -> set[str]:
    """
    Return Git-ignored, untracked files as repo-relative paths.

    Uses:
    git ls-files --others --ignored --exclude-standard

    Returns:
    - set[str]
    - paths are relative to repo_root
    """

    repo_root = repo_root.resolve()

    result = subprocess.run(
        [
            "git",
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        raise GitCommandError(result.stderr.strip())

    if not result.stdout:
        return set()

    return {path for path in result.stdout.split("\0") if path}


def is_git_ignored(
    repo_root: Path,
    path: Path,
) -> bool:
    """
    Return True if Git ignores the given path.

    Uses:
    git check-ignore --quiet -- <path>

    Exit codes:
    - 0 = ignored
    - 1 = not ignored
    - other = Git error
    """

    repo_root = repo_root.resolve()
    path = path.resolve()

    try:
        relative_path = path.relative_to(repo_root)
    except ValueError:
        raise GitCommandError(f"Path is not inside repo root: {path}")

    result = subprocess.run(
        [
            "git",
            "check-ignore",
            "--quiet",
            "--",
            str(relative_path),
        ],
        cwd=repo_root,
    )

    if result.returncode == 0:
        return True

    if result.returncode == 1:
        return False

    raise GitCommandError(f"git check-ignore failed for path: {relative_path}")
