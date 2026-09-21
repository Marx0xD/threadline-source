"""Minimal outward WebSocket transport for exact-source requests."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from threading import Event, Lock, Thread
from websockets.asyncio.client import connect

from threadline_source.exact_source import (
    ExactSourceError,
    ExactSourceFailure,
    ExactSourceFailureCode,
    ExactSourceReader,
    ExactSourceResponse,
)

ErrorHandler = Callable[[Exception], None]


class ExactSourceWebSocketClient:
    """Run one WebSocket connection and correlate each response by request ID."""

    def __init__(
        self,
        url: str,
        ingestion_key: str,
        reader: ExactSourceReader,
    ) -> None:
        self.url = url
        self.ingestion_key = ingestion_key
        self.reader = reader
        self._lifecycle_lock = Lock()
        self._stop_requested = Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._task: asyncio.Task[None] | None = None

    async def run(self) -> None:
        with self._lifecycle_lock:
            self._loop = asyncio.get_running_loop()
            self._task = asyncio.current_task()
        try:
            if self._stop_requested.is_set():
                return
            async with connect(
                self.url,
                additional_headers={
                    "X-Threadline-Ingestion-Key": self.ingestion_key,
                },
                max_size=64 * 1024,
            ) as websocket:
                async for message in websocket:
                    response = self._handle_message(message)
                    await websocket.send(response.model_dump_json())
        finally:
            with self._lifecycle_lock:
                self._task = None
                self._loop = None

    def request_stop(self) -> None:
        self._stop_requested.set()
        with self._lifecycle_lock:
            loop = self._loop
            task = self._task
        if loop is not None and task is not None:
            loop.call_soon_threadsafe(task.cancel)

    def _handle_message(self, message: str | bytes) -> ExactSourceResponse:
        try:
            if isinstance(message, bytes):
                message = message.decode("utf-8")
            payload = json.loads(message)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return ExactSourceFailure(
                request_id="",
                error=ExactSourceError(
                    code=ExactSourceFailureCode.INVALID_REQUEST,
                    message="Invalid exact-source request: expected a JSON object",
                ),
            )
        return self.reader.handle(payload)


class ExactSourceWebSocketService:
    """Host the async WebSocket connection beside the synchronous file watcher."""

    def __init__(
        self,
        client: ExactSourceWebSocketClient,
        *,
        on_error: ErrorHandler | None = None,
    ) -> None:
        self.client = client
        self.on_error = on_error or (lambda error: None)
        self._thread: Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = Thread(
            target=self._run,
            name="threadline-exact-source",
            daemon=True,
        )
        self._thread.start()

    def _run(self) -> None:
        try:
            asyncio.run(self.client.run())
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            self.on_error(exc)

    def stop(self) -> None:
        thread = self._thread
        if thread is None:
            return
        self.client.request_stop()
        thread.join(timeout=5)
        self._thread = None
