from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class SourceSymbolPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol_type: str
    name: str
    qualified_name: str | None = None
    start_line: int | None = None
    end_line: int | None = None


class SourceRoutePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    http_method: str | None = None
    route_path: str
    handler_name: str | None = None
    start_line: int | None = None
    end_line: int | None = None


class SourceFilePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    relative_path: str
    language: str
    file_hash: str
    parse_status: str
    error: str | None = None
    symbols: list[SourceSymbolPayload] = Field(default_factory=list)
    routes: list[SourceRoutePayload] = Field(default_factory=list)


class SourceSnapshotUploadItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_version_key: UUID
    snapshot_hash: str
    head_commit: str | None
    is_dirty: bool
    files: list[SourceFilePayload] = Field(default_factory=list)


class SourceSnapshotBatchResultItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_version_key: UUID
    snapshot_hash: str
    status: Literal["accepted", "existing"]


class SourceSnapshotBatchUploadResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    results: list[SourceSnapshotBatchResultItem] = Field(default_factory=list)


class CurrentSourceVersion(BaseModel):
    source_version_key: UUID
    snapshot_hash: str | None = None
    status: Literal["pending", "confirmed"]
    files: list[SourceFilePayload] = Field(default_factory=list)


class ConfirmedSourceVersion(BaseModel):
    source_version_key: UUID
    snapshot_hash: str


class SourceState(BaseModel):
    schema_version: Literal[1] = 1
    current: CurrentSourceVersion | None = None
    last_confirmed: ConfirmedSourceVersion | None = None
    pending_uploads: list[SourceSnapshotUploadItem] = Field(default_factory=list)


class ParsedSourceFile(BaseModel):
    language: str
    symbols: list[SourceSymbolPayload] = Field(default_factory=list)
    routes: list[SourceRoutePayload] = Field(default_factory=list)
    parse_status: str = "parsed"
    error: str | None = None
