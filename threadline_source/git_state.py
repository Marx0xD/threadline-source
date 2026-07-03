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
        args=["status", "--porcelain"],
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
