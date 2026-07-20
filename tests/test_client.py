from __future__ import annotations

import asyncio
import json
from uuid import uuid4

import httpx
import pytest

import threadline_source.client as source_client
from tests.helpers import snapshot
from threadline_source.client import (
    SourceUploadConflictError,
    prepare_snapshot_for_upload,
    upload_source_snapshots,
)


def upload_item(index: int) -> dict:
    item = prepare_snapshot_for_upload(snapshot(index))
    item["source_version_key"] = str(uuid4())
    return item


def test_three_snapshots_are_sent_in_one_http_request():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = json.loads(request.content)
        results = [
            {
                "source_version_key": item["source_version_key"],
                "snapshot_hash": item["snapshot_hash"],
                "status": "accepted",
            }
            for item in body["snapshots"]
        ]
        return httpx.Response(
            200,
            json={"data": {"results": results}, "message": "Source snapshots ingested"},
        )

    async def run_request() -> None:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await upload_source_snapshots(
                backend_url="https://threadline.test/api/v1/source-intelligence/snapshots",
                ingestion_key="raw-secret",
                snapshots=[upload_item(1), upload_item(2), upload_item(3)],
                client=client,
            )

    asyncio.run(run_request())

    assert len(requests) == 1
    assert requests[0].headers["X-Threadline-Ingestion-Key"] == "raw-secret"
    body = json.loads(requests[0].content)
    assert len(body["snapshots"]) == 3
    assert "repo_root" not in body["snapshots"][0]
    assert "file_path" not in body["snapshots"][0]["files"][0]
    assert body["snapshots"][0]["files"][0]["relative_path"] == "app.py"
    assert body["snapshots"][0]["files"][0]["symbols"]
    assert body["snapshots"][0]["files"][0]["routes"]


def test_http_conflict_is_surfaced_clearly():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(409, request=request, json={"detail": "conflict"})

    async def run_request() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await upload_source_snapshots(
                backend_url="https://threadline.test/snapshots",
                ingestion_key="raw-secret",
                snapshots=[upload_item(1)],
                client=client,
            )

    with pytest.raises(SourceUploadConflictError, match="conflicted"):
        asyncio.run(run_request())


def test_misleading_single_snapshot_wrapper_is_removed():
    assert not hasattr(source_client, "upload_source_snapshot")
