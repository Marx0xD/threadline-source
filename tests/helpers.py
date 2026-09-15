from __future__ import annotations

from typing import Any


def snapshot(index: int = 1) -> dict[str, Any]:
    return {
        "repo_root": "/private/repository",
        "snapshot_hash": f"{index:064x}"[-64:],
        "head_commit": "a" * 40,
        "is_dirty": True,
        "files": [
            {
                "file_path": "/private/repository/app.py",
                "relative_path": "app.py",
                "file_hash": f"{index + 100:064x}"[-64:],
                "language": "python",
                "parse_status": "parsed",
                "error": None,
                "symbols": [
                    {
                        "symbol_type": "function",
                        "name": "handler",
                        "qualified_name": "app.handler",
                        "start_line": 1,
                        "end_line": 2,
                    }
                ],
                "routes": [
                    {
                        "http_method": "GET",
                        "route_path": "/items",
                        "handler_name": "handler",
                        "start_line": 1,
                        "end_line": 2,
                    }
                ],
            }
        ],
    }
