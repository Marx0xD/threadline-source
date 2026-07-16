import json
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
from threadline_source.indexer import index_project
from threadline_source.parser import parse_python_file
from threadline_source.watcher import watch_project

app = typer.Typer(
    name="threadline-source",
    help="Git-backed source watcher and indexer for Threadline.",
)


@app.command()
def status(
    path: Path = typer.Argument(
        Path("."),
        help="Project path. Defaults to the current directory.",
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
        help="Path inside the Git repo to index.",
    ),
) -> None:
    """
    Index relevant source files in the current Git repo and print the source index.
    """

    repo_root = get_repo_root(path)

    indexed_files = index_project(repo_root)

    typer.echo(json.dumps(indexed_files, indent=2))


@app.command()
def watch(
    path: Path = typer.Argument(
        Path("."),
        help="Project path. Defaults to the current directory.",
    ),
    project_key: str = typer.Option(
        ...,
        "--project-key",
        "-k",
        envvar="THREADLINE_PROJECT_KEY",
        help="Threadline project ingestion key.",
    ),
) -> None:
    """
    Watch relevant source files and rebuild the source snapshot on change.
    """

    try:
        repo_root = get_repo_root(path.resolve())
    except GitCommandError as exc:
        typer.echo("Threadline Source requires a Git repository.", err=True)
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1)

    typer.echo("Threadline Source watcher started.")
    typer.echo(f"Repo root: {repo_root}")
    typer.echo("Watching for source file changes...")
    typer.echo("Press Ctrl+C to stop.")
    typer.echo(f"project_key:{project_key}")

    def on_snapshot(snapshot: dict) -> None:
        typer.echo(json.dumps(snapshot, indent=4))
        typer.echo("")
        typer.echo("Source snapshot rebuilt.")
        typer.echo(f"Snapshot hash: {snapshot['snapshot_hash']}")
        typer.echo(f"Files indexed: {len(snapshot['files'])}")

    watch_project(
        repo_root=repo_root,
        on_snapshot=on_snapshot,
    )


@app.command()
def parse(
    path: Path = typer.Argument(
        ...,
        help="Python file path to parse.",
    ),
) -> None:
    if not path.exists():
        typer.echo(f"File does not exist: {path}", err=True)
        raise typer.Exit(code=1)

    if not path.is_file():
        typer.echo(f"Path is not a file: {path}", err=True)
        raise typer.Exit(code=1)

    if path.suffix != ".py":
        typer.echo(f"Only .py files are supported for now: {path}", err=True)
        raise typer.Exit(code=1)

    parsed_file = parse_python_file(path)

    typer.echo(parsed_file.model_dump_json(indent=2))
