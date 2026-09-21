from __future__ import annotations

import asyncio
import json

from websockets.asyncio.server import serve

from tests.test_exact_source import configured_reader
from threadline_source.exact_source_websocket import ExactSourceWebSocketClient


def test_websocket_round_trip_preserves_request_correlation(tmp_path):
    reader, request, _, _ = configured_reader(tmp_path)
    request.update(start_line=2, read_length=2)
    observed: dict = {}

    async def run_exchange() -> None:
        async def backend(websocket) -> None:
            observed["ingestion_key"] = websocket.request.headers.get(
                "X-Threadline-Ingestion-Key"
            )
            await websocket.send(json.dumps(request))
            observed["response"] = json.loads(await websocket.recv())
            await websocket.close()

        async with serve(backend, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            client = ExactSourceWebSocketClient(
                url=f"ws://127.0.0.1:{port}",
                ingestion_key="raw-secret",
                reader=reader,
            )
            await client.run()

    asyncio.run(run_exchange())

    assert observed["ingestion_key"] == "raw-secret"
    assert observed["response"] == {
        "type": "exact_source_response",
        "ok": True,
        "request_id": "request-1",
        "source_snapshot_id": "a" * 64,
        "source_version_key": request["source_version_key"],
        "file_path": "src/app.py",
        "start_line": 2,
        "end_line": 3,
        "lines_returned": 2,
        "code": "two\nthree",
    }
