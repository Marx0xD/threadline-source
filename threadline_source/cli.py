from pathlib import Path

import typer

from threadline_source.filters import filter_relevant_source_files
from threadline_source.git_state import (
    GitCommandError,
    get_changed_files,
    get_head_commit,
    get_repo_root,
    get_untracked_files,
    is_dirty,
)

app = typer.Typer(
    name="threadline-source",
    help="Git-backed source watcher and indexer for Threadline.",
)


@app.command()
def status(
    path: Path = typer.Argument(
        Path("."),
        help="Project path. Defaults to the current directory.",
        no_args_is_help=True,
    ),
) -> None:

    try:
        repo_root = get_repo_root(path.resolve())
        head_commit = get_head_commit(repo_root)
        dirty = is_dirty(repo_root)
        changed_files = get_changed_files(repo_root)
        untracked_files = get_untracked_files(repo_root)

        changed_source_files = filter_relevant_source_files(changed_files)
        untracked_source_files = filter_relevant_source_files(untracked_files)

    except GitCommandError as exc:
        typer.echo("Threadline Source requires a Git repository.", err=True)
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1)

    typer.echo("Threadline Source")
    typer.echo(f"Repo root: {repo_root}")
    typer.echo(f"HEAD: {head_commit}")
    typer.echo(f"Dirty: {dirty}")

    typer.echo("")
    typer.echo("Changed source files:")
    if changed_source_files:
        for file in changed_source_files:
            typer.echo(f"  - {file}")
    else:
        typer.echo("  none")

    typer.echo("")
    typer.echo("Untracked source files:")
    if untracked_source_files:
        for file in untracked_source_files:
            typer.echo(f"  - {file}")
    else:
        typer.echo("  none")


@app.command()
def index(
    path: Path = typer.Argument(
        Path("."),
        help="Project path. Defaults to the current directory.",
    ),
) -> None:
    typer.echo("Index command is not implemented yet.")


@app.command()
def watch(
    path: Path = typer.Argument(
        Path("."),
        help="Project path. Defaults to the current directory.",
    ),
) -> None:
    typer.echo("Watch command is not implemented yet.")
