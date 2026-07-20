# threadline_source/client.py

from __future__ import annotations

from typing import Any

import httpx


class SourceClientError(RuntimeError):
    """
    Base error for source client failures.
    """

    pass


class SourceUploadError(SourceClientError):
    """
    Raised when source snapshot upload fails.
    """

    pass


class SourceUploadConflictError(SourceUploadError):
    """Raised when a source-version key conflicts with a stored snapshot."""

    pass


def prepare_snapshot_for_upload(
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    """
    Convert a local source snapshot into an upload-safe payload.
    """
    upload_snapshot = dict(snapshot)
    upload_snapshot.pop("repo_root", None)

    indexed_files = upload_snapshot.get("files", [])
    upload_files: list[dict[str, Any]] = []
    for indexed_file in indexed_files:
        upload_file = dict(indexed_file)
        upload_file.pop("file_path", None)
        upload_files.append(upload_file)

    upload_snapshot["files"] = upload_files
    return upload_snapshot


async def upload_source_snapshots(
    backend_url: str,
    ingestion_key: str,
    snapshots: list[dict[str, Any]],
    *,
    client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """
    Upload several complete snapshots in one HTTP request.
    """
    if not snapshots:
        raise ValueError("At least one source snapshot is required")

    data = {
        "snapshots": [
            prepare_snapshot_for_upload(snapshot=snapshot) for snapshot in snapshots
        ]
    }
    headers = {"X-Threadline-Ingestion-Key": ingestion_key}

    try:
        if client is not None:
            response = await client.post(backend_url, headers=headers, json=data)
        else:
            async with httpx.AsyncClient() as request_client:
                response = await request_client.post(
                    backend_url,
                    headers=headers,
                    json=data,
                )

        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 409:
            raise SourceUploadConflictError(
                "Source snapshot upload conflicted with an existing source-version key"
            ) from exc
        raise SourceUploadError(
            f"Source snapshot batch upload failed with status {exc.response.status_code}"
        ) from exc

    except httpx.HTTPError as exc:
        raise SourceUploadError(f"Source snapshot batch upload failed: {exc}") from exc


async def upload_source_snapshot(
    backend_url: str,
    project_key: str,
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    """Backward-compatible single-item wrapper around the batch endpoint."""
    return await upload_source_snapshots(
        backend_url=backend_url,
        ingestion_key=project_key,
        snapshots=[snapshot],
    )
