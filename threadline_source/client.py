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


async def upload_source_snapshot(
    backend_url: str,
    project_key: str,
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    """
    Upload a source snapshot to the Threadline backend using httpx.
    """
    try:
        async with httpx.AsyncClient() as client:
            data = prepare_snapshot_for_upload(snapshot=snapshot)
            headers = {"x-project-key": project_key}
            response = await client.post(backend_url, headers=headers, json=data)

            response.raise_for_status()

            return response.json()
    except httpx.HTTPStatusError as exc:
        raise SourceUploadError(
            f"Source snapshot upload failed with status {exc.response.status_code}"
        ) from exc

    except httpx.HTTPError as exc:
        raise SourceUploadError(f"Source snapshot upload failed: {exc}") from exc
