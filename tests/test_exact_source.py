from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest

from threadline_source.exact_source import ExactSourceReader
from threadline_source.hashing import sha256_bytes
from threadline_source.state import SourceStateStore


def configured_reader(
    repo_root: Path,
    *,
    content: bytes = b"one\ntwo\nthree",
    relative_path: str = "src/app.py",
    max_read_length: int = 10,
) -> tuple[ExactSourceReader, dict, Path, SourceStateStore]:
    source_path = repo_root / relative_path
    source_path.parent.mkdir(parents=True, exist_ok=True)
    source_path.write_bytes(content)
    snapshot_hash = "a" * 64
    source_version_key = str(uuid4())
    snapshot = {
        "repo_root": str(repo_root),
        "snapshot_hash": snapshot_hash,
        "head_commit": "b" * 40,
        "is_dirty": True,
        "files": [
            {
                "file_path": str(source_path),
                "relative_path": relative_path,
                "file_hash": sha256_bytes(content),
                "language": "python",
                "parse_status": "parsed",
                "error": None,
                "symbols": [],
                "routes": [],
            }
        ],
    }
    store = SourceStateStore(repo_root)
    store.create_pending_key(source_version_key)
    store.attach_completed_snapshot(source_version_key, snapshot)
    reader = ExactSourceReader(
        repo_root,
        store,
        max_read_length=max_read_length,
    )
    request = {
        "request_id": "request-1",
        "source_snapshot_id": snapshot_hash,
        "source_version_key": source_version_key,
        "file_path": relative_path,
        "start_line": 1,
        "read_length": 1,
    }
    return reader, request, source_path, store


def test_reads_exact_lines_and_truncates_normally_at_eof(tmp_path):
    reader, request, _, _ = configured_reader(
        tmp_path,
        content=b"one\r\ntwo\nthree",
    )
    request.update(start_line=2, read_length=10)

    response = reader.handle(request)

    assert response.ok is True
    assert response.request_id == "request-1"
    assert response.file_path == "src/app.py"
    assert response.start_line == 2
    assert response.end_line == 3
    assert response.lines_returned == 2
    assert response.code == "two\nthree"


def test_start_beyond_eof_returns_an_empty_successful_range(tmp_path):
    reader, request, _, _ = configured_reader(tmp_path)
    request.update(start_line=20, read_length=2)

    response = reader.handle(request)

    assert response.ok is True
    assert response.start_line == 20
    assert response.end_line == 19
    assert response.lines_returned == 0
    assert response.code == ""


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_snapshot_id", "wrong-snapshot"),
        ("source_version_key", str(uuid4())),
    ],
)
def test_rejects_source_identity_mismatches(tmp_path, field, value):
    reader, request, _, _ = configured_reader(tmp_path)
    request[field] = value

    response = reader.handle(request)

    assert response.ok is False
    assert response.request_id == "request-1"
    assert response.error.code == "source_identity_mismatch"


@pytest.mark.parametrize(
    "file_path",
    ["/etc/passwd", "../app.py", "src/../app.py", "src\\app.py", "src//app.py"],
)
def test_rejects_non_relative_or_non_normalized_protocol_paths(tmp_path, file_path):
    reader, request, _, _ = configured_reader(tmp_path)
    request["file_path"] = file_path

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "invalid_path"


def test_rejects_a_symlink_that_resolves_outside_the_repository(tmp_path):
    reader, request, source_path, _ = configured_reader(tmp_path)
    outside = tmp_path.parent / f"{tmp_path.name}-outside.py"
    outside.write_text("secret\n", encoding="utf-8")
    source_path.unlink()
    source_path.symlink_to(outside)

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "invalid_path"
    outside.unlink()


def test_rejects_files_outside_the_indexed_source_set(tmp_path):
    reader, request, _, _ = configured_reader(tmp_path)
    (tmp_path / "other.py").write_text("not indexed\n", encoding="utf-8")
    request["file_path"] = "other.py"

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "file_not_indexed"


def test_reports_an_indexed_file_that_has_been_removed(tmp_path):
    reader, request, source_path, _ = configured_reader(tmp_path)
    source_path.unlink()

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "file_not_found"


@pytest.mark.parametrize(
    ("start_line", "read_length"),
    [(0, 1), (1, 0), (1, 11)],
)
def test_validates_line_ranges_and_configured_maximum(
    tmp_path,
    start_line,
    read_length,
):
    reader, request, _, _ = configured_reader(tmp_path, max_read_length=10)
    request.update(start_line=start_line, read_length=read_length)

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "invalid_range"


def test_refuses_contents_changed_since_the_indexed_snapshot(tmp_path):
    reader, request, source_path, _ = configured_reader(tmp_path)
    source_path.write_text("changed\n", encoding="utf-8")

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "source_identity_mismatch"


def test_reports_source_bytes_that_are_not_utf8_as_a_read_failure(tmp_path):
    reader, request, _, _ = configured_reader(tmp_path, content=b"\xff\xfe")

    response = reader.handle(request)

    assert response.ok is False
    assert response.error.code == "source_read_failure"


def test_invalid_request_is_correlated_when_request_id_is_available(tmp_path):
    reader, request, _, _ = configured_reader(tmp_path)
    request.pop("read_length")

    response = reader.handle(request)

    assert response.ok is False
    assert response.request_id == "request-1"
    assert response.error.code == "invalid_request"


def test_confirmed_current_state_retains_indexed_metadata(tmp_path):
    _, request, _, store = configured_reader(tmp_path)
    queued = store.pending_uploads()[0]
    store.mark_confirmed(
        [
            {
                "source_version_key": request["source_version_key"],
                "snapshot_hash": request["source_snapshot_id"],
                "status": "accepted",
            }
        ]
    )

    reloaded = SourceStateStore(tmp_path)

    assert reloaded.pending_uploads() == []
    assert reloaded.current().files[0].relative_path == "src/app.py"
    assert reloaded.current().files[0].file_hash == queued["files"][0]["file_hash"]


def test_legacy_current_state_hydrates_metadata_from_matching_pending_upload(tmp_path):
    _, _, _, store = configured_reader(tmp_path)
    serialized = json.loads(store.path.read_text(encoding="utf-8"))
    serialized["current"].pop("files")
    store.path.write_text(json.dumps(serialized), encoding="utf-8")

    current = SourceStateStore(tmp_path).current()

    assert current.files[0].relative_path == "src/app.py"
