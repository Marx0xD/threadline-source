"""Constrained retrieval of exact lines from the currently indexed source."""

from __future__ import annotations

from enum import StrEnum
from hashlib import sha256
from pathlib import Path, PurePosixPath
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from threadline_source.schemas import CurrentSourceVersion
from threadline_source.state import SourceStateStore


class ExactSourceFailureCode(StrEnum):
    INVALID_REQUEST = "invalid_request"
    SOURCE_IDENTITY_MISMATCH = "source_identity_mismatch"
    INVALID_PATH = "invalid_path"
    FILE_NOT_INDEXED = "file_not_indexed"
    FILE_NOT_FOUND = "file_not_found"
    INVALID_RANGE = "invalid_range"
    SOURCE_READ_FAILURE = "source_read_failure"


class ExactSourceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["exact_source_request"] = "exact_source_request"
    request_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    source_version_key: UUID
    file_path: str = Field(min_length=1)
    start_line: int = Field(strict=True)
    read_length: int = Field(strict=True)


class ExactSourceSuccess(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["exact_source_response"] = "exact_source_response"
    ok: Literal[True] = True
    request_id: str
    source_snapshot_id: str
    source_version_key: UUID
    file_path: str
    start_line: int
    end_line: int
    lines_returned: int
    code: str


class ExactSourceError(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: ExactSourceFailureCode
    message: str


class ExactSourceFailure(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["exact_source_response"] = "exact_source_response"
    ok: Literal[False] = False
    request_id: str
    error: ExactSourceError
    source_snapshot_id: str | None = None
    source_version_key: UUID | None = None
    file_path: str | None = None


ExactSourceResponse = ExactSourceSuccess | ExactSourceFailure


class ExactSourceReader:
    """Validate and serve bounded reads from one repository's indexed source set."""

    def __init__(
        self,
        repo_root: Path,
        state_store: SourceStateStore,
        *,
        max_read_length: int = 200,
    ) -> None:
        if max_read_length < 1:
            raise ValueError("max_read_length must be at least 1")
        self.repo_root = repo_root.resolve()
        self.state_store = state_store
        self.max_read_length = max_read_length

    def handle(self, payload: Any) -> ExactSourceResponse:
        try:
            request = ExactSourceRequest.model_validate(payload)
        except ValidationError as exc:
            return ExactSourceFailure(
                request_id=_request_id_from(payload),
                error=ExactSourceError(
                    code=ExactSourceFailureCode.INVALID_REQUEST,
                    message=f"Invalid exact-source request: {exc.errors()[0]['msg']}",
                ),
            )
        return self.read(request)

    def read(self, request: ExactSourceRequest) -> ExactSourceResponse:
        state = self.state_store.current()
        identity_failure = self._validate_identity(request, state)
        if identity_failure is not None:
            return identity_failure

        if request.start_line < 1:
            return self._failure(
                request,
                ExactSourceFailureCode.INVALID_RANGE,
                "start_line must be at least 1",
            )
        if request.read_length < 1:
            return self._failure(
                request,
                ExactSourceFailureCode.INVALID_RANGE,
                "read_length must be at least 1",
            )
        if request.read_length > self.max_read_length:
            return self._failure(
                request,
                ExactSourceFailureCode.INVALID_RANGE,
                f"read_length must not exceed {self.max_read_length}",
            )

        relative_path = _validated_relative_path(request.file_path)
        if relative_path is None:
            return self._failure(
                request,
                ExactSourceFailureCode.INVALID_PATH,
                "file_path must be a normalized repository-relative POSIX path",
            )

        assert state is not None
        indexed_files = {item.relative_path: item for item in state.files}
        indexed_file = indexed_files.get(request.file_path)
        if indexed_file is None:
            return self._failure(
                request,
                ExactSourceFailureCode.FILE_NOT_INDEXED,
                "Requested file is not part of the indexed source set",
            )

        try:
            candidate = (self.repo_root / Path(*relative_path.parts)).resolve()
            candidate.relative_to(self.repo_root)
        except (OSError, RuntimeError, ValueError):
            return self._failure(
                request,
                ExactSourceFailureCode.INVALID_PATH,
                "Resolved file_path escapes the indexed repository",
            )

        if not candidate.is_file():
            return self._failure(
                request,
                ExactSourceFailureCode.FILE_NOT_FOUND,
                "Indexed source file was not found",
            )

        try:
            contents = candidate.read_bytes()
            if sha256(contents).hexdigest() != indexed_file.file_hash:
                return self._failure(
                    request,
                    ExactSourceFailureCode.SOURCE_IDENTITY_MISMATCH,
                    "Source file has changed since the requested snapshot was indexed",
                )
            text = contents.decode("utf-8")
        except OSError:
            return self._failure(
                request,
                ExactSourceFailureCode.SOURCE_READ_FAILURE,
                "Unable to read the indexed source file",
            )
        except UnicodeDecodeError:
            return self._failure(
                request,
                ExactSourceFailureCode.SOURCE_READ_FAILURE,
                "Indexed source file is not valid UTF-8",
            )

        lines = text.splitlines(keepends=True)
        returned = lines[request.start_line - 1 : request.start_line - 1 + request.read_length]
        lines_returned = len(returned)
        return ExactSourceSuccess(
            request_id=request.request_id,
            source_snapshot_id=request.source_snapshot_id,
            source_version_key=request.source_version_key,
            file_path=request.file_path,
            start_line=request.start_line,
            end_line=request.start_line + lines_returned - 1,
            lines_returned=lines_returned,
            code="".join(returned),
        )

    def _validate_identity(
        self,
        request: ExactSourceRequest,
        state: CurrentSourceVersion | None,
    ) -> ExactSourceFailure | None:
        if (
            state is None
            or state.snapshot_hash is None
            or state.source_version_key != request.source_version_key
            or state.snapshot_hash != request.source_snapshot_id
        ):
            return self._failure(
                request,
                ExactSourceFailureCode.SOURCE_IDENTITY_MISMATCH,
                "Requested source snapshot/version does not match local indexed state",
            )
        return None

    @staticmethod
    def _failure(
        request: ExactSourceRequest,
        code: ExactSourceFailureCode,
        message: str,
    ) -> ExactSourceFailure:
        return ExactSourceFailure(
            request_id=request.request_id,
            error=ExactSourceError(code=code, message=message),
            source_snapshot_id=request.source_snapshot_id,
            source_version_key=request.source_version_key,
            file_path=request.file_path,
        )


def _validated_relative_path(raw_path: str) -> PurePosixPath | None:
    if "\\" in raw_path or "\x00" in raw_path:
        return None
    segments = raw_path.split("/")
    if any(segment in {"", ".", ".."} for segment in segments):
        return None
    path = PurePosixPath(raw_path)
    if path.is_absolute() or path.as_posix() != raw_path:
        return None
    return path


def _request_id_from(payload: Any) -> str:
    if isinstance(payload, dict) and isinstance(payload.get("request_id"), str):
        return payload["request_id"]
    return ""
