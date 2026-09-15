from threadline_source.cli import source_snapshot_endpoint


def test_source_snapshot_endpoint_uses_api_v1_contract():
    assert source_snapshot_endpoint("http://localhost:8000") == (
        "http://localhost:8000/api/v1/source-intelligence/snapshots"
    )
    assert source_snapshot_endpoint("http://localhost:8000/api") == (
        "http://localhost:8000/api/v1/source-intelligence/snapshots"
    )
    assert source_snapshot_endpoint("http://localhost:8000/api/v1") == (
        "http://localhost:8000/api/v1/source-intelligence/snapshots"
    )
