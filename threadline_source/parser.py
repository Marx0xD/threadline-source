import ast
from pathlib import Path

from threadline_source.schemas import (
    ParsedSourceFile,
    SourceRoutePayload,
    SourceSymbolPayload,
)

FASTAPI_HTTP_METHODS = {
    "get": "GET",
    "post": "POST",
    "put": "PUT",
    "patch": "PATCH",
    "delete": "DELETE",
}


def parse_source_file(path: Path) -> ast.Module:
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path))

    return tree


def parse_python_file(path: Path) -> ParsedSourceFile:
    """
    Parse one Python file.

    Extract:
    - top-level functions
    - top-level async functions
    - FastAPI route decorators
    """

    tree = parse_source_file(path)

    symbols, routes = extract_top_level_symbols_and_routes(tree)

    return ParsedSourceFile(
        language="python",
        symbols=symbols,
        routes=routes,
        parse_status="parsed",
        error=None,
    )


def extract_top_level_symbols_and_routes(
    tree: ast.Module,
) -> tuple[list[SourceSymbolPayload], list[SourceRoutePayload]]:
    symbols: list[SourceSymbolPayload] = []
    routes: list[SourceRoutePayload] = []

    for node in tree.body:
        if isinstance(node, ast.AsyncFunctionDef):
            symbols.append(
                build_function_symbol(
                    node=node,
                    symbol_type="async_function",
                    qualified_name=node.name,
                )
            )
            routes.extend(extract_routes_from_function(node))

        elif isinstance(node, ast.FunctionDef):
            symbols.append(
                build_function_symbol(
                    node=node,
                    symbol_type="function",
                    qualified_name=node.name,
                )
            )
            routes.extend(extract_routes_from_function(node))

        elif isinstance(node, ast.ClassDef):
            symbols.append(build_class_symbol(node))

            class_symbols, class_routes = extract_class_members(node)
            symbols.extend(class_symbols)
            routes.extend(class_routes)

    return symbols, routes


def extract_class_members(
    class_node: ast.ClassDef,
) -> tuple[list[SourceSymbolPayload], list[SourceRoutePayload]]:
    symbols: list[SourceSymbolPayload] = []
    routes: list[SourceRoutePayload] = []

    for node in class_node.body:
        if isinstance(node, ast.AsyncFunctionDef):
            qualified_name = f"{class_node.name}.{node.name}"

            symbols.append(
                build_function_symbol(
                    node=node,
                    symbol_type="async_method",
                    qualified_name=qualified_name,
                )
            )
        elif isinstance(node, ast.FunctionDef):
            qualified_name = f"{class_node.name}.{node.name}"

            symbols.append(
                build_function_symbol(
                    node=node,
                    symbol_type="method",
                    qualified_name=qualified_name,
                )
            )
    return symbols, routes


def build_class_symbol(
    node: ast.ClassDef,
) -> SourceSymbolPayload:
    """
    Build a SourceSymbolPayload for a class definition.
    """

    return SourceSymbolPayload(
        name=node.name,
        symbol_type="class",
        qualified_name=node.name,
        start_line=get_node_start_line(node),
        end_line=get_node_end_line(node),
    )


def build_function_symbol(
    node: ast.FunctionDef | ast.AsyncFunctionDef,
    symbol_type: str,
    qualified_name: str,
) -> SourceSymbolPayload:
    """
    Build a SourceSymbolPayload for:
    - function
    - async_function
    - method
    - async_method
    """

    return SourceSymbolPayload(
        name=node.name,
        start_line=get_node_start_line(node),
        end_line=get_node_end_line(node),
        symbol_type=symbol_type,
        qualified_name=qualified_name,
    )


def extract_routes_from_function(
    node: ast.FunctionDef | ast.AsyncFunctionDef,
) -> list[SourceRoutePayload]:
    """
    Look at a function's decorators and extract FastAPI routes.

    Example:
    @router.get("/users")
    async def list_users():
        ...
    """

    routes: list[SourceRoutePayload] = []

    for decorator in node.decorator_list:
        if not isinstance(decorator, ast.Call):
            continue

        route = extract_fastapi_route_from_decorator(
            decorator=decorator,
            handler_name=node.name,
            start_line=get_node_start_line(node),
            end_line=get_node_end_line(node),
        )

        if route is not None:
            routes.append(route)

    return routes


def extract_fastapi_route_from_decorator(
    decorator: ast.expr,
    handler_name: str,
    start_line: int | None,
    end_line: int | None,
) -> SourceRoutePayload | None:
    if not isinstance(decorator, ast.Call):
        return None

    http_method = get_http_method_from_decorator_call(decorator)
    route_path = get_route_path_from_decorator_call(decorator)

    if http_method is None or route_path is None:
        return None

    return SourceRoutePayload(
        end_line=end_line,
        start_line=start_line,
        handler_name=handler_name,
        route_path=route_path,
        http_method=http_method,
    )


def get_http_method_from_decorator_call(
    decorator: ast.Call,
) -> str | None:
    """
    Given an ast.Call decorator, detect if it is a FastAPI HTTP method.

    Example:
    @router.get("/users")

    decorator.func should be an ast.Attribute.
    decorator.func.attr should be "get".
    """

    if not isinstance(decorator.func, ast.Attribute):
        return None

    return FASTAPI_HTTP_METHODS.get(decorator.func.attr)


def get_route_path_from_decorator_call(
    decorator: ast.Call,
) -> str | None:
    if decorator.args:
        first_arg = decorator.args[0]

        if isinstance(first_arg, ast.Constant) and isinstance(first_arg.value, str):
            return first_arg.value

    # @router.get(path="/users")
    for keyword in decorator.keywords:
        if keyword.arg == "path":
            value = keyword.value

            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                return value.value

    return None


def get_node_start_line(
    node: ast.AST,
) -> int | None:
    """
    Safely return node.lineno.
    """
    return getattr(node, "lineno", None)


def get_node_end_line(
    node: ast.AST,
) -> int | None:
    """
    Safely return node.end_lineno.
    """
    return getattr(node, "end_lineno", None)
