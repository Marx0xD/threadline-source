import ast
from pathlib import Path

import pytest

from threadline_source.parser import (
    extract_fastapi_route_from_decorator,
    extract_routes_from_function,
    get_apirouter_prefixes,
    get_http_method_from_decorator_call,
    get_route_path_from_decorator_call,
    join_route_prefix,
    parse_python_file,
    parse_source_file,
)
from threadline_source.schemas import SourceRoutePayload


FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_fastapi_routes.py"


def decorator_call_from_source(source: str) -> ast.Call:
    tree = ast.parse(source)
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    )
    decorator = function.decorator_list[0]
    assert isinstance(decorator, ast.Call)
    return decorator


def first_decorator_from_source(source: str) -> ast.expr:
    tree = ast.parse(source)
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    )
    return function.decorator_list[0]


def function_from_source(source: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    tree = ast.parse(source)
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    )


def symbols_by_qualified_name(parsed):
    return {symbol.qualified_name: symbol for symbol in parsed.symbols}


def routes_by_handler(parsed):
    return {route.handler_name: route for route in parsed.routes}


def test_parse_source_file_returns_ast_module_with_function(tmp_path):
    path = tmp_path / "simple.py"
    path.write_text(
        "def hello():\n"
        "    return 'world'\n",
        encoding="utf-8",
    )

    tree = parse_source_file(path)

    assert isinstance(tree, ast.Module)
    assert len(tree.body) == 1
    assert isinstance(tree.body[0], ast.FunctionDef)
    assert tree.body[0].name == "hello"


def test_parse_python_file_extracts_symbols_and_routes_from_fixture():
    parsed = parse_python_file(FIXTURE_PATH)

    assert parsed.language == "python"
    assert parsed.parse_status == "parsed"
    assert parsed.error is None
    assert parsed.symbols
    assert parsed.routes


def test_parse_python_file_extracts_top_level_symbols_from_fixture():
    parsed = parse_python_file(FIXTURE_PATH)
    symbols = symbols_by_qualified_name(parsed)

    expected_symbols = {
        "root": "function",
        "login": "async_function",
        "list_users": "async_function",
        "get_user": "async_function",
        "create_user": "function",
    }

    for qualified_name, symbol_type in expected_symbols.items():
        symbol = symbols[qualified_name]
        data = symbol.model_dump()

        assert data["name"] == qualified_name
        assert data["qualified_name"] == qualified_name
        assert data["symbol_type"] == symbol_type
        assert data["start_line"] is not None
        assert data["end_line"] is not None


def test_parse_python_file_extracts_class_symbols_and_members_from_fixture():
    parsed = parse_python_file(FIXTURE_PATH)
    symbols = symbols_by_qualified_name(parsed)

    expected_symbols = {
        "UserService": ("UserService", "class"),
        "UserService.get_user_by_id": ("get_user_by_id", "method"),
        "UserService.create_user_record": ("create_user_record", "async_method"),
        "UserController": ("UserController", "class"),
        "UserController.delete_user": ("delete_user", "async_method"),
    }

    for qualified_name, (name, symbol_type) in expected_symbols.items():
        symbol = symbols[qualified_name]
        data = symbol.model_dump()

        assert data["name"] == name
        assert data["qualified_name"] == qualified_name
        assert data["symbol_type"] == symbol_type
        assert data["start_line"] is not None
        assert data["end_line"] is not None


def test_extracts_routes_from_positional_decorator_args_in_fixture():
    parsed = parse_python_file(FIXTURE_PATH)
    routes = routes_by_handler(parsed)

    assert routes["root"].model_dump() == {
        "http_method": "GET",
        "route_path": "/",
        "handler_name": "root",
        "start_line": 8,
        "end_line": 9,
    }
    assert routes["login"].model_dump() == {
        "http_method": "POST",
        "route_path": "/login",
        "handler_name": "login",
        "start_line": 13,
        "end_line": 14,
    }
    assert routes["list_users"].model_dump() == {
        "http_method": "GET",
        "route_path": "/users",
        "handler_name": "list_users",
        "start_line": 18,
        "end_line": 19,
    }
    assert routes["get_user"].model_dump() == {
        "http_method": "GET",
        "route_path": "/users/{user_id}",
        "handler_name": "get_user",
        "start_line": 23,
        "end_line": 24,
    }


def test_extracts_route_from_keyword_path_in_fixture():
    parsed = parse_python_file(FIXTURE_PATH)
    route = routes_by_handler(parsed)["create_user"]

    assert route.model_dump() == {
        "http_method": "POST",
        "route_path": "/users",
        "handler_name": "create_user",
        "start_line": 28,
        "end_line": 29,
    }


def test_routes_have_exact_fixture_line_numbers():
    parsed = parse_python_file(FIXTURE_PATH)
    route_lines = {
        route.handler_name: (route.start_line, route.end_line)
        for route in parsed.routes
    }

    assert route_lines == {
        "root": (8, 9),
        "login": (13, 14),
        "list_users": (18, 19),
        "get_user": (23, 24),
        "create_user": (28, 29),
    }
    assert all(start is not None and end is not None for start, end in route_lines.values())


@pytest.mark.parametrize(
    ("decorator_source", "expected"),
    [
        ('@app.get("/x")\ndef handler():\n    pass\n', "GET"),
        ('@router.post("/x")\ndef handler():\n    pass\n', "POST"),
        ('@router.put("/x")\ndef handler():\n    pass\n', "PUT"),
        ('@router.patch("/x")\ndef handler():\n    pass\n', "PATCH"),
        ('@router.delete("/x")\ndef handler():\n    pass\n', "DELETE"),
        ('@router.websocket("/x")\ndef handler():\n    pass\n', None),
        ('@decorator("/x")\ndef handler():\n    pass\n', None),
    ],
)
def test_get_http_method_from_decorator_call(decorator_source, expected):
    decorator = decorator_call_from_source(decorator_source)

    assert get_http_method_from_decorator_call(decorator) == expected


@pytest.mark.parametrize(
    ("decorator_source", "expected"),
    [
        ('@router.get("/users")\ndef handler():\n    pass\n', "/users"),
        ('@router.get(path="/users")\ndef handler():\n    pass\n', "/users"),
        ("@router.get()\ndef handler():\n    pass\n", None),
        ("@router.get(123)\ndef handler():\n    pass\n", None),
        ("@router.get(path=123)\ndef handler():\n    pass\n", None),
        ('@router.get(name="users")\ndef handler():\n    pass\n', None),
    ],
)
def test_get_route_path_from_decorator_call(decorator_source, expected):
    decorator = decorator_call_from_source(decorator_source)

    assert get_route_path_from_decorator_call(decorator) == expected


def test_extract_fastapi_route_from_valid_decorator():
    decorator = decorator_call_from_source(
        '@router.get("/users")\n'
        "def handler():\n"
        "    pass\n"
    )

    route = extract_fastapi_route_from_decorator(
        decorator=decorator,
        handler_name="handler",
        start_line=2,
        end_line=3,
    )

    assert isinstance(route, SourceRoutePayload)
    assert route.model_dump() == {
        "http_method": "GET",
        "route_path": "/users",
        "handler_name": "handler",
        "start_line": 2,
        "end_line": 3,
    }


@pytest.mark.parametrize(
    "source",
    [
        '@decorator("/users")\ndef handler():\n    pass\n',
        "@plain_decorator\ndef handler():\n    pass\n",
        "@router.get()\ndef handler():\n    pass\n",
        '@router.websocket("/users")\ndef handler():\n    pass\n',
    ],
)
def test_extract_fastapi_route_from_invalid_decorator_returns_none(source):
    decorator = first_decorator_from_source(source)

    assert (
        extract_fastapi_route_from_decorator(
            decorator=decorator,
            handler_name="handler",
            start_line=1,
            end_line=2,
        )
        is None
    )


def test_extract_routes_from_function_ignores_non_route_decorators():
    function = function_from_source(
        "@auth_required\n"
        '@router.get("/users")\n'
        '@other_decorator("x")\n'
        "async def list_users():\n"
        "    return []\n"
    )

    routes = extract_routes_from_function(function)

    assert [route.model_dump() for route in routes] == [
        {
            "http_method": "GET",
            "route_path": "/users",
            "handler_name": "list_users",
            "start_line": 4,
            "end_line": 5,
        }
    ]


def test_parse_python_file_ignores_non_function_top_level_nodes(tmp_path):
    path = tmp_path / "routes.py"
    path.write_text(
        "from fastapi import APIRouter\n"
        "router = APIRouter()\n"
        "VALUE = 123\n"
        "\n"
        '@router.get("/ok")\n'
        "def ok():\n"
        '    return {"ok": True}\n',
        encoding="utf-8",
    )

    parsed = parse_python_file(path)

    assert [symbol.qualified_name for symbol in parsed.symbols] == ["ok"]
    assert [route.model_dump() for route in parsed.routes] == [
        {
            "http_method": "GET",
            "route_path": "/ok",
            "handler_name": "ok",
            "start_line": 6,
            "end_line": 7,
        }
    ]


@pytest.mark.parametrize(
    ("router_assignment", "decorator", "expected_path"),
    [
        ('router = APIRouter(prefix="/internal")', '@router.get("/shipments")', "/internal/shipments"),
        ("router = APIRouter()", '@router.get("/shipments")', "/shipments"),
        ('router = APIRouter(prefix="/internal/")', '@router.get("/shipments")', "/internal/shipments"),
        ('router = APIRouter(prefix="/internal")', '@router.get("shipments")', "/internal/shipments"),
        ('router = fastapi.APIRouter(prefix="/internal")', '@router.get("/shipments")', "/internal/shipments"),
        ('router = APIRouter(prefix="/internal")', '@router.get("/")', "/internal/"),
    ],
)
def test_parse_python_file_applies_static_apirouter_prefix(
    tmp_path, router_assignment, decorator, expected_path
):
    path = tmp_path / "routes.py"
    path.write_text(
        f"{router_assignment}\n\n{decorator}\ndef handler():\n    pass\n",
        encoding="utf-8",
    )

    parsed = parse_python_file(path)

    assert [route.route_path for route in parsed.routes] == [expected_path]


def test_parse_python_file_supports_multiple_router_prefixes(tmp_path):
    path = tmp_path / "routes.py"
    path.write_text(
        'public_router = APIRouter(prefix="/public")\n'
        'admin_router = APIRouter(prefix="/admin")\n'
        "\n"
        '@public_router.get("/status")\n'
        "def public_status():\n"
        "    pass\n"
        "\n"
        '@admin_router.post("users")\n'
        "def create_admin_user():\n"
        "    pass\n",
        encoding="utf-8",
    )

    parsed = parse_python_file(path)

    assert {
        route.handler_name: route.route_path for route in parsed.routes
    } == {
        "public_status": "/public/status",
        "create_admin_user": "/admin/users",
    }


def test_unrelated_decorator_object_does_not_receive_router_prefix(tmp_path):
    path = tmp_path / "routes.py"
    path.write_text(
        'router = APIRouter(prefix="/internal")\n'
        "\n"
        '@unrelated.get("/status")\n'
        "def status():\n"
        "    pass\n",
        encoding="utf-8",
    )

    parsed = parse_python_file(path)

    assert [route.route_path for route in parsed.routes] == ["/status"]


def test_dynamic_apirouter_prefix_preserves_decorator_local_path(tmp_path):
    path = tmp_path / "routes.py"
    path.write_text(
        "router = APIRouter(prefix=API_PREFIX)\n"
        "\n"
        '@router.get("/status")\n'
        "def status():\n"
        "    pass\n",
        encoding="utf-8",
    )

    parsed = parse_python_file(path)

    assert [route.route_path for route in parsed.routes] == ["/status"]


def test_get_apirouter_prefixes_only_returns_supported_static_assignments():
    tree = ast.parse(
        'router = APIRouter(prefix="/internal")\n'
        'api_router: APIRouter = fastapi.APIRouter(prefix="/api")\n'
        'dynamic_router = APIRouter(prefix=PREFIX)\n'
        'not_a_router = SomethingElse(prefix="/other")\n'
    )

    assert get_apirouter_prefixes(tree) == {
        "router": "/internal",
        "api_router": "/api",
    }


@pytest.mark.parametrize(
    ("prefix", "route_path", "expected"),
    [
        ("/internal", "/shipments", "/internal/shipments"),
        ("/internal/", "/shipments", "/internal/shipments"),
        ("/internal", "shipments", "/internal/shipments"),
        ("", "/shipments", "/shipments"),
        ("", "/", "/"),
        ("/internal", "/", "/internal/"),
    ],
)
def test_join_route_prefix(prefix, route_path, expected):
    assert join_route_prefix(prefix, route_path) == expected


def test_parse_python_file_with_invalid_syntax_raises_syntax_error(tmp_path):
    path = tmp_path / "invalid.py"
    path.write_text("def broken(:\n    pass\n", encoding="utf-8")

    with pytest.raises(SyntaxError):
        parse_python_file(path)
