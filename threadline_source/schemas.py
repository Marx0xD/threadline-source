from pydantic import BaseModel, Field


class SourceSymbolPayload(BaseModel):
    symbol_type: str
    name: str
    qualified_name: str | None = None
    start_line: int | None = None
    end_line: int | None = None


class SourceRoutePayload(BaseModel):
    http_method: str | None = None
    route_path: str
    handler_name: str | None = None
    start_line: int | None = None
    end_line: int | None = None


class SourceFilePayload(BaseModel):
    relative_path: str
    language: str
    content_hash: str
    size_bytes: int | None = None
    symbols: list[SourceSymbolPayload] = Field(default_factory=list)
    routes: list[SourceRoutePayload] = Field(default_factory=list)


class SourceSnapshotPayload(BaseModel):
    project_key: str | None = None
    backend_url: str | None = None
    repo_root: str
    commit_sha: str
    is_dirty: bool
    dirty_snapshot_hash: str | None = None
    snapshot_hash: str
    files: list[SourceFilePayload] = Field(default_factory=list)


class ParsedSourceFile(BaseModel):
    language: str
    symbols: list[SourceSymbolPayload] = Field(default_factory=list)
    routes: list[SourceRoutePayload] = Field(default_factory=list)
    parse_status: str = "parsed"
    error: str | None = None
