"""Semantic lock & red-to-green hardening suite for PR #13:
Intra-build get_dependant() 2-tier DAG memoization and _get_flat_body_params() deduplication.

Covers:
1. Diamond (depth 10 & 20), 5-route Enterprise DAG with multiple include_router deps,
   and official 100x50 chain parity (linear unique node count, OpenAPI 3.1 equality,
   runtime responses, O(V) copy.deepcopy).
2. Edge-attribute differentiation: name + non-aliased lists, use_cache True vs False,
   max_concurrency (explicit & dependency=None), scope function/request/None,
   parent_oauth_scopes & reversed scope order with use_cache=False.
3. Static cycle detection: direct, mutual, diamond-into-cycle, parameterless, Security.
4. DependencyScopeError on 2nd visit after valid scope="function" & single-pass
   exception ordering (DependencyScopeError vs AssertionError).
5. Path-vs-Query, AliasChoices, and dependency_overrides on diamond leaf.
6. Cross-route mutation isolation, BaseModel.model_rebuild(force=True), exotic
   callables (UnhashableCallable, EqualCallable), parameterless self-dependency,
   and PR #12 _DEPENDANT_SCOPE_VERSION invariant.
7. _get_flat_body_params() deduplication matrix (JSON BaseModel diamond, Form Union
   diamond, include_router+route Form Union, Form scalar+model diamond, two distinct
   callables with same Form param name, same Form dep under two Security scopes).
8. Shared-model schema build count regression check.
"""

import copy
import inspect
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Annotated, Any, Literal

import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Cookie,
    Depends,
    FastAPI,
    Form,
    Header,
    Path,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
)
from fastapi.dependencies import models as dep_models
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import _get_flat_body_params
from fastapi.exceptions import DependencyScopeError, FastAPIError
from fastapi.requests import HTTPConnection
from fastapi.routing import APIRoute, APIWebSocketRoute, iter_route_contexts
from fastapi.security import APIKeyHeader, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, GetPydanticSchema

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31


def _count_unique_dependant_nodes(root: Dependant) -> int:
    visited: set[int] = set()
    stack: list[Dependant] = [root]
    while stack:
        node = stack.pop()
        node_id = id(node)
        if node_id in visited:
            continue
        visited.add(node_id)
        stack.extend(node.dependencies)
    return len(visited)


def _collect_unique_dependant_ids(root: Dependant) -> set[int]:
    visited: set[int] = set()
    stack: list[Dependant] = [root]
    while stack:
        node = stack.pop()
        node_id = id(node)
        if node_id in visited:
            continue
        visited.add(node_id)
        stack.extend(node.dependencies)
    return visited


def _iter_unique_dependants(root: Dependant) -> list[Dependant]:
    visited: set[int] = set()
    result: list[Dependant] = []
    stack: list[Dependant] = [root]
    while stack:
        node = stack.pop()
        node_id = id(node)
        if node_id in visited:
            continue
        visited.add(node_id)
        result.append(node)
        stack.extend(node.dependencies)
    return result


def _build_diamond_chain(
    *,
    depth: int,
    leaf: Callable[..., Any],
    async_nodes: bool = True,
) -> Callable[..., Any]:
    current: Callable[..., Any] = leaf
    for level in range(depth - 1, -1, -1):
        child = current
        if async_nodes:

            async def _layer_async(
                a: Annotated[Any, Depends(child)],
                b: Annotated[Any, Depends(child)],
            ) -> tuple[Any, Any]:
                return (a, b)

            _layer_async.__name__ = f"diamond_async_{level}"
            current = _layer_async
        else:

            def _layer_sync(
                a: Annotated[Any, Depends(child)],
                b: Annotated[Any, Depends(child)],
            ) -> tuple[Any, Any]:
                return (a, b)

            _layer_sync.__name__ = f"diamond_sync_{level}"
            current = _layer_sync
    return current


def _unwrap_leftmost(value: Any, depth: int) -> Any:
    node = value
    for _ in range(depth):
        node = node[0]
    return node


def _get_api_route(app: FastAPI, path: str, method: str = "GET") -> APIRoute:
    for route in app.routes:
        if (
            isinstance(route, APIRoute)
            and route.path == path
            and route.methods is not None
            and method in route.methods
        ):
            return route
    raise AssertionError(f"Route {method} {path} not found")


# ---------------------------------------------------------------------------
# Group 1: Diamond, Enterprise DAG & Official 100x50 Chain Parity
# ---------------------------------------------------------------------------


def _run_diamond_parity_check(depth: int) -> None:
    class Payload(BaseModel):
        amount: int
        label: str

    def make_leaf(counter: list[int]) -> Callable[..., dict[str, Any]]:
        def leaf(
            item_id: Annotated[int, Path()],
            q: Annotated[int, Query(gt=0)],
            x_trace: Annotated[str, Header()],
            payload: Payload,
        ) -> dict[str, Any]:
            counter[0] += 1
            return {
                "item_id": item_id,
                "q": q,
                "trace": x_trace,
                "amount": payload.amount,
                "label": payload.label,
            }

        return leaf

    def build_app(dep: Callable[..., Any], unwrap_depth: int) -> FastAPI:
        app = FastAPI()

        @app.post("/items/{item_id}")
        async def submit_item(
            top: Annotated[Any, Depends(dep)],
        ) -> dict[str, Any]:
            return {"leaf": _unwrap_leftmost(top, unwrap_depth)}

        return app

    ref_counter = [0]
    ref_leaf = make_leaf(ref_counter)
    app_ref = build_app(ref_leaf, unwrap_depth=0)

    dia_counter = [0]
    dia_leaf = make_leaf(dia_counter)
    top_diamond = _build_diamond_chain(depth=depth, leaf=dia_leaf, async_nodes=True)
    app_dia = build_app(top_diamond, unwrap_depth=depth)

    dia_route = _get_api_route(app_dia, "/items/{item_id}", "POST")

    # Root (1) + top (1) + 2 edges ("a", "b") per depth level (2 * depth)
    expected_nodes = 2 + 2 * depth
    unique_nodes = _count_unique_dependant_nodes(dia_route.dependant)
    assert unique_nodes == expected_nodes

    ref_openapi = app_ref.openapi()
    dia_openapi = app_dia.openapi()
    assert_valid_openapi_31(dia_openapi)
    assert dia_openapi == ref_openapi

    with TestClient(app_dia) as client:
        resp = client.post(
            "/items/77?q=3",
            headers={"X-Trace": "tr-1"},
            json={"amount": 10, "label": "ok"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "leaf": {
                "item_id": 77,
                "q": 3,
                "trace": "tr-1",
                "amount": 10,
                "label": "ok",
            }
        }
        assert dia_counter[0] == 1

    copied = copy.deepcopy(dia_route.dependant)
    assert _count_unique_dependant_nodes(copied) == expected_nodes
    assert _collect_unique_dependant_ids(copied).isdisjoint(
        _collect_unique_dependant_ids(dia_route.dependant)
    )


def test_diamond_depth_10_parity_linear_nodes_and_deepcopy() -> None:
    _run_diamond_parity_check(depth=10)


def test_diamond_depth_20_linear_nodes_openapi_runtime_and_deepcopy() -> None:
    _run_diamond_parity_check(depth=20)


def test_enterprise_dag_5_routes_with_multiple_include_router_dependencies() -> None:
    api_key = APIKeyHeader(name="X-API-Key")
    leaf_calls = [0]

    def base_ctx(
        key: Annotated[str, Security(api_key)],
        tenant: Annotated[str, Header(alias="X-Tenant")],
        env: Annotated[str, Query()] = "prod",
    ) -> dict[str, str]:
        leaf_calls[0] += 1
        return {"key": key, "tenant": tenant, "env": env}

    shared_diamond = _build_diamond_chain(depth=6, leaf=base_ctx, async_nodes=True)

    async def route_guard_1(ctx: Annotated[Any, Depends(shared_diamond)]) -> Any:
        return ctx

    async def route_guard_2(ctx: Annotated[Any, Depends(shared_diamond)]) -> Any:
        return ctx

    def make_app(use_diamond: bool) -> FastAPI:
        src = shared_diamond if use_diamond else base_ctx
        unwrap_depth = 6 if use_diamond else 0

        async def r_auth(ctx: Annotated[Any, Depends(src)]) -> Any:
            return ctx

        async def r_audit(ctx: Annotated[Any, Depends(src)]) -> Any:
            return ctx

        async def r_limit(ctx: Annotated[Any, Depends(src)]) -> Any:
            return ctx

        router = APIRouter()

        @router.get("/users")
        async def list_users(ctx: Annotated[Any, Depends(src)]) -> dict[str, Any]:
            return {"route": "users", "ctx": _unwrap_leftmost(ctx, unwrap_depth)}

        @router.get("/orders/{order_id}")
        async def get_order(
            order_id: int,
            ctx: Annotated[Any, Depends(src)],
        ) -> dict[str, Any]:
            return {
                "route": "order",
                "order_id": order_id,
                "ctx": _unwrap_leftmost(ctx, unwrap_depth),
            }

        @router.get(
            "/reports",
            dependencies=[
                Depends(route_guard_1 if use_diamond else base_ctx),
                Depends(route_guard_2 if use_diamond else base_ctx),
            ],
        )
        async def get_reports(ctx: Annotated[Any, Depends(src)]) -> dict[str, Any]:
            return {"route": "reports", "ctx": _unwrap_leftmost(ctx, unwrap_depth)}

        @router.get("/metrics")
        async def get_metrics(ctx: Annotated[Any, Depends(src)]) -> dict[str, Any]:
            return {"route": "metrics", "ctx": _unwrap_leftmost(ctx, unwrap_depth)}

        @router.get("/health")
        async def get_health(ctx: Annotated[Any, Depends(src)]) -> dict[str, Any]:
            return {"route": "health", "ctx": _unwrap_leftmost(ctx, unwrap_depth)}

        app = FastAPI()
        app.include_router(
            router,
            prefix="/api/v1",
            dependencies=[
                Depends(r_auth),
                Depends(r_audit),
                Depends(r_limit),
            ],
        )
        return app

    app_ref = make_app(use_diamond=False)
    app_dia = make_app(use_diamond=True)

    # Check exact OpenAPI 3.1 parity across all 5 routes
    ref_schema = app_ref.openapi()
    dia_schema = app_dia.openapi()
    assert_valid_openapi_31(dia_schema)
    assert dia_schema == ref_schema

    # Verify linear node counts & shared sub-dependant across router dependencies
    contexts = list(iter_route_contexts(app_dia.routes))
    api_contexts = [
        c for c in contexts if c.path is not None and c.path.startswith("/api/v1/")
    ]
    assert len(api_contexts) == 5
    for ctx in api_contexts:
        # Unmemoized depth-6 diamond across 4+ entry points would be > 500 nodes
        node_count = _count_unique_dependant_nodes(ctx.dependant)
        assert node_count <= 45, f"Expected linear DAG on {ctx.path}, got {node_count}"
        # The 3 router guards share their child sub-dependant for shared_diamond
        prepended = ctx.dependant.dependencies[:3]
        assert prepended[0].dependencies[0] is prepended[1].dependencies[0]
        assert prepended[1].dependencies[0] is prepended[2].dependencies[0]
        copied = copy.deepcopy(ctx.dependant)
        assert _count_unique_dependant_nodes(copied) == node_count

    headers = {"X-API-Key": "k-123", "X-Tenant": "acme"}
    with TestClient(app_dia) as client:
        for path, expected_route in [
            ("/api/v1/users?env=stage", "users"),
            ("/api/v1/orders/42?env=stage", "order"),
            ("/api/v1/reports?env=stage", "reports"),
            ("/api/v1/metrics?env=stage", "metrics"),
            ("/api/v1/health?env=stage", "health"),
        ]:
            leaf_calls[0] = 0
            resp = client.get(path, headers=headers)
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["route"] == expected_route
            assert body["ctx"] == {"key": "k-123", "tenant": "acme", "env": "stage"}
            assert leaf_calls[0] == 1


def test_official_100x50_chain_parity_and_151_unique_nodes() -> None:
    last_index = 100
    endpoint_param_count = 50
    leaf_calls = [0]
    dependencies: dict[int, Callable[..., Any]] = {}

    def create_dependency(index: int) -> Callable[..., Any]:
        if index == last_index:

            def dependency() -> str:
                leaf_calls[0] += 1
                return str(index)

            dependency.__name__ = f"dependency_{index}"
            return dependency

        next_dependency = dependencies[index + 1]

        async def dependency(
            sub_dependency: str = Depends(next_dependency),
        ) -> str:
            return f"{index} -> {sub_dependency}"

        dependency.__name__ = f"dependency_{index}"
        return dependency

    for index in reversed(range(last_index + 1)):
        dependencies[index] = create_dependency(index)

    def create_endpoint() -> Callable[..., Any]:
        parameters = [
            inspect.Parameter(
                name=f"arg_{index}",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=Depends(dependencies[index]),
                annotation=str,
            )
            for index in range(endpoint_param_count)
        ]

        async def endpoint(**kwargs: str) -> dict[str, Any]:
            return {"parameter_count": len(kwargs), "arg_0": kwargs["arg_0"]}

        endpoint_with_sig: Any = endpoint
        endpoint_with_sig.__signature__ = inspect.Signature(parameters)
        return endpoint

    app = FastAPI()
    for method in ("GET", "POST"):
        app.add_api_route("/dynamic-health", create_endpoint(), methods=[method])

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    dynamic_routes = [
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/dynamic-health"
    ]
    assert len(dynamic_routes) == 2
    for route in dynamic_routes:
        assert _count_unique_dependant_nodes(route.dependant) == 151
        copied = copy.deepcopy(route.dependant)
        assert _count_unique_dependant_nodes(copied) == 151

    with TestClient(app) as client:
        for method in ("get", "post"):
            leaf_calls[0] = 0
            resp = getattr(client, method)("/dynamic-health")
            assert resp.status_code == 200
            data = resp.json()
            assert data["parameter_count"] == 50
            assert data["arg_0"].startswith("0 -> 1 ->")
            assert data["arg_0"].endswith("-> 100")
            assert leaf_calls[0] == 1


# ---------------------------------------------------------------------------
# Group 2: Edge-Attribute Differentiation
# ---------------------------------------------------------------------------


def test_edge_differentiation_name_and_non_aliased_lists() -> None:
    app = FastAPI()

    def sub() -> str:
        return "sub"

    def leaf(
        q: Annotated[str, Query()] = "ok",
        h: Annotated[str, Header()] = "hdr",
        s: Annotated[str, Depends(sub)] = "",
    ) -> dict[str, str]:
        return {"q": q, "h": h, "s": s}

    @app.get("/names", dependencies=[Depends(leaf)])
    def ep(
        a: Annotated[dict[str, str], Depends(leaf)],
        b: Annotated[dict[str, str], Depends(leaf)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    route = _get_api_route(app, "/names", "GET")
    dep_paramless, dep_a, dep_b = route.dependant.dependencies
    assert dep_paramless is not dep_a
    assert dep_paramless.parent_oauth_scopes is None
    assert dep_a is not dep_b
    assert dep_a.name == "a"
    assert dep_b.name == "b"
    # Mutable list attributes MUST NOT be aliased between sibling edge clones
    assert dep_a.dependencies is not dep_b.dependencies
    assert dep_a.path_params is not dep_b.path_params
    assert dep_a.query_params is not dep_b.query_params
    assert dep_a.header_params is not dep_b.header_params
    assert dep_a.cookie_params is not dep_b.cookie_params
    assert dep_a.body_params is not dep_b.body_params
    assert dep_a.own_oauth_scopes is not dep_b.own_oauth_scopes
    assert dep_a.parent_oauth_scopes is not dep_b.parent_oauth_scopes
    assert dep_a.parent_oauth_scopes == dep_b.parent_oauth_scopes == []
    # Parameterless and endpoint-param clones still share inner child DAG node
    assert dep_paramless.dependencies[0] is dep_a.dependencies[0]

    with TestClient(app) as client:
        resp = client.get("/names?q=hi", headers={"h": "v1"})
        assert resp.status_code == 200
        expected = {"q": "hi", "h": "v1", "s": "sub"}
        assert resp.json() == {"a": expected, "b": expected}


def test_edge_differentiation_use_cache_true_vs_false() -> None:
    app = FastAPI()
    counter = [0]

    def leaf() -> int:
        counter[0] += 1
        return counter[0]

    def parent_cached(val: Annotated[int, Depends(leaf, use_cache=True)]) -> int:
        return val

    def parent_uncached(val: Annotated[int, Depends(leaf, use_cache=False)]) -> int:
        return val

    @app.get("/cache-diff")
    def ep(
        first: Annotated[int, Depends(parent_cached)],
        second: Annotated[int, Depends(parent_uncached)],
        third: Annotated[int, Depends(leaf, use_cache=True)],
        fourth: Annotated[int, Depends(leaf, use_cache=False)],
    ) -> dict[str, int]:
        return {"first": first, "second": second, "third": third, "fourth": fourth}

    route = _get_api_route(app, "/cache-diff", "GET")
    dep_first = route.dependant.dependencies[0].dependencies[0]
    dep_second = route.dependant.dependencies[1].dependencies[0]
    assert dep_first is not dep_second
    assert dep_first.name == "val"
    assert dep_second.name == "val"
    assert dep_first.use_cache is True
    assert dep_second.use_cache is False

    with TestClient(app) as client:
        resp = client.get("/cache-diff")
        assert resp.status_code == 200
        # first runs leaf (1, cached), second runs leaf (2, uncached),
        # third hits cache (1), fourth runs leaf (3, uncached)
        assert resp.json() == {"first": 1, "second": 2, "third": 1, "fourth": 3}
        assert counter[0] == 3


def test_edge_differentiation_max_concurrency_explicit_and_implicit() -> None:
    app = FastAPI()

    async def leaf() -> str:
        return "leaf"

    class Service:
        def __init__(self, tag: Annotated[str, Query()] = "svc") -> None:
            self.tag = tag

    def holder_a(
        v: Annotated[str, Depends(leaf, max_concurrency=1)],
        s: Annotated[Service, Depends(max_concurrency=1)],
    ) -> str:
        return f"{v}:{s.tag}"

    def holder_b(
        v: Annotated[str, Depends(leaf, max_concurrency=2)],
        s: Annotated[Service, Depends(max_concurrency=2)],
    ) -> str:
        return f"{v}:{s.tag}"

    def holder_c(
        v: Annotated[str, Depends(leaf, max_concurrency=1)],
    ) -> str:
        return v

    @app.get("/concurrency")
    def ep(
        a: Annotated[str, Depends(holder_a)],
        b: Annotated[str, Depends(holder_b)],
        c: Annotated[str, Depends(holder_c)],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c}

    route = _get_api_route(app, "/concurrency", "GET")
    ha, hb, hc = route.dependant.dependencies
    leaf_a, svc_a = ha.dependencies
    leaf_b, svc_b = hb.dependencies
    (leaf_c,) = hc.dependencies

    assert leaf_a is not leaf_b
    assert leaf_a is not leaf_c
    assert leaf_a.concurrency is not None
    assert leaf_b.concurrency is not None
    assert leaf_c.concurrency is not None
    assert leaf_a.concurrency is not leaf_b.concurrency
    assert leaf_a.concurrency is not leaf_c.concurrency
    assert leaf_a.concurrency.max_concurrency == 1
    assert leaf_b.concurrency.max_concurrency == 2
    assert leaf_c.concurrency.max_concurrency == 1

    assert svc_a is not svc_b
    assert svc_a.call is Service
    assert svc_b.call is Service
    assert svc_a.concurrency is not None
    assert svc_b.concurrency is not None
    assert svc_a.concurrency is not svc_b.concurrency
    assert svc_a.concurrency.max_concurrency == 1
    assert svc_b.concurrency.max_concurrency == 2

    with TestClient(app) as client:
        resp = client.get("/concurrency?tag=ok")
        assert resp.status_code == 200
        assert resp.json() == {"a": "leaf:ok", "b": "leaf:ok", "c": "leaf"}


def test_edge_differentiation_scope_function_request_none() -> None:
    app = FastAPI()
    events: list[str] = []
    call_id = [0]

    def gen_leaf() -> Iterator[int]:
        call_id[0] += 1
        current = call_id[0]
        events.append(f"enter:{current}")
        try:
            yield current
        finally:
            events.append(f"exit:{current}")

    def wrap_fn(g: Annotated[int, Depends(gen_leaf, scope="function")]) -> int:
        return g

    def wrap_req(g: Annotated[int, Depends(gen_leaf, scope="request")]) -> int:
        return g

    def wrap_none(g: Annotated[int, Depends(gen_leaf)]) -> int:
        return g

    @app.get("/scopes")
    def ep(
        f: Annotated[int, Depends(wrap_fn)],
        r: Annotated[int, Depends(wrap_req)],
        n: Annotated[int, Depends(wrap_none)],
    ) -> dict[str, int]:
        return {"f": f, "r": r, "n": n}

    route = _get_api_route(app, "/scopes", "GET")
    dep_f = route.dependant.dependencies[0].dependencies[0]
    dep_r = route.dependant.dependencies[1].dependencies[0]
    dep_n = route.dependant.dependencies[2].dependencies[0]
    assert dep_f.scope == "function"
    assert dep_r.scope == "request"
    assert dep_n.scope is None
    assert len({id(dep_f), id(dep_r), id(dep_n)}) == 3

    with TestClient(app) as client:
        resp = client.get("/scopes")
        assert resp.status_code == 200
        # function-scoped gen_leaf is distinct (1); request & None share computed scope "request" (2)
        assert resp.json() == {"f": 1, "r": 2, "n": 2}
        assert events == ["enter:1", "enter:2", "exit:1", "exit:2"]


def test_edge_differentiation_parent_oauth_scopes_and_reversed_order() -> None:
    app = FastAPI()

    def leaf_scopes(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def mid_uncached(
        s: Annotated[list[str], Depends(leaf_scopes, use_cache=False)],
    ) -> list[str]:
        return s

    @app.get("/oauth-scopes")
    def ep(
        read_only: Annotated[list[str], Security(mid_uncached, scopes=["read"])],
        write_only: Annotated[list[str], Security(mid_uncached, scopes=["write"])],
        ba_order: Annotated[
            list[str], Security(mid_uncached, scopes=["b", "a"], use_cache=False)
        ],
        ab_order: Annotated[
            list[str], Security(mid_uncached, scopes=["a", "b"], use_cache=False)
        ],
        direct_ba: Annotated[
            list[str], Security(leaf_scopes, scopes=["b", "a"], use_cache=False)
        ],
        direct_ab: Annotated[
            list[str], Security(leaf_scopes, scopes=["a", "b"], use_cache=False)
        ],
    ) -> dict[str, list[str]]:
        return {
            "read": read_only,
            "write": write_only,
            "ba": ba_order,
            "ab": ab_order,
            "direct_ba": direct_ba,
            "direct_ab": direct_ab,
        }

    with TestClient(app) as client:
        resp = client.get("/oauth-scopes")
        assert resp.status_code == 200
        assert resp.json() == {
            "read": ["read"],
            "write": ["write"],
            "ba": ["b", "a"],
            "ab": ["a", "b"],
            "direct_ba": ["b", "a"],
            "direct_ab": ["a", "b"],
        }


# ---------------------------------------------------------------------------
# Group 3: Static Cycle Detection
# ---------------------------------------------------------------------------


def test_static_cycle_detection_all_shapes() -> None:
    # 1. Direct A -> A
    app_direct = FastAPI()

    def cyc_a(x: Any = None) -> Any:
        return x

    cyc_a.__defaults__ = (Depends(cyc_a),)
    with pytest.raises(FastAPIError, match="Circular dependency detected"):

        @app_direct.get("/direct")
        def ep_direct(v: Any = Depends(cyc_a)) -> Any:
            return v

    # 2. Mutual A -> B -> A
    app_mutual = FastAPI()

    def mut_a(x: Any = None) -> Any:
        return x

    def mut_b(y: Any = Depends(mut_a)) -> Any:
        return y

    mut_a.__defaults__ = (Depends(mut_b),)
    with pytest.raises(FastAPIError, match="Circular dependency detected"):

        @app_mutual.get("/mutual")
        def ep_mutual(v: Any = Depends(mut_a)) -> Any:
            return v

    # 3. Diamond leading into cycle: top -> (L, R) -> X -> Y -> X
    app_dia_cyc = FastAPI()

    def cyc_x(y: Any = None) -> Any:
        return y

    def cyc_y(x: Any = Depends(cyc_x)) -> Any:
        return x

    cyc_x.__defaults__ = (Depends(cyc_y),)

    def left_branch(x: Any = Depends(cyc_x)) -> Any:
        return x

    def right_branch(x: Any = Depends(cyc_x)) -> Any:
        return x

    def top_branch(
        l_val: Any = Depends(left_branch),
        r_val: Any = Depends(right_branch),
    ) -> Any:
        return (l_val, r_val)

    with pytest.raises(FastAPIError, match="Circular dependency detected"):

        @app_dia_cyc.get("/dia-cyc")
        def ep_dia_cyc(v: Any = Depends(top_branch)) -> Any:
            return v

    # 4. Cycle in parameterless route dependencies=[Depends(cyc)]
    app_paramless = FastAPI()
    with pytest.raises(FastAPIError, match="Circular dependency detected"):

        @app_paramless.get("/paramless", dependencies=[Depends(cyc_a)])
        def ep_paramless() -> dict[str, bool]:
            return {"ok": True}

    # 5. Cycle under Security
    app_sec = FastAPI()

    def sec_a(x: Any = None) -> Any:
        return x

    def sec_b(y: Any = Security(sec_a, scopes=["admin"])) -> Any:
        return y

    sec_a.__defaults__ = (Security(sec_b, scopes=["read"]),)
    with pytest.raises(FastAPIError, match="Circular dependency detected"):

        @app_sec.get("/sec-cyc")
        def ep_sec_cyc(v: Any = Security(sec_a, scopes=["read"])) -> Any:
            return v


# ---------------------------------------------------------------------------
# Group 4: DependencyScopeError on 2nd Visit & Exception Ordering
# ---------------------------------------------------------------------------


def test_dependency_scope_error_on_second_visit_after_valid_function_scope() -> None:
    def child() -> Iterator[str]:
        yield "child"

    def gen_parent(
        c: Annotated[str, Depends(child, scope="function")],
    ) -> Iterator[str]:
        yield f"sync:{c}"

    async def async_gen_parent(
        c: Annotated[str, Depends(child, scope="function")],
    ) -> AsyncIterator[str]:
        yield f"async:{c}"

    # Sync generator visited 1st with scope="function" (valid), 2nd with scope=None (invalid)
    app1 = FastAPI()
    with pytest.raises(DependencyScopeError):

        @app1.get("/bad-sync-none")
        def ep1(
            first: Annotated[str, Depends(gen_parent, scope="function")],
            second: Annotated[str, Depends(gen_parent)],
        ) -> dict[str, str]:
            return {"first": first, "second": second}

    # Async generator visited 1st with scope="function" (valid), 2nd with scope="request" (invalid)
    app2 = FastAPI()
    with pytest.raises(DependencyScopeError):

        @app2.get("/bad-async-request")
        def ep2(
            first: Annotated[str, Depends(async_gen_parent, scope="function")],
            second: Annotated[str, Depends(async_gen_parent, scope="request")],
        ) -> dict[str, str]:
            return {"first": first, "second": second}

    # Via shared cache with parameterless dependencies=[Depends(gen_parent)]
    app3 = FastAPI()
    with pytest.raises(DependencyScopeError):

        @app3.get("/bad-paramless", dependencies=[Depends(gen_parent)])
        def ep3(
            first: Annotated[str, Depends(gen_parent, scope="function")],
        ) -> dict[str, str]:
            return {"first": first}


def test_exception_ordering_dependency_scope_error_vs_assertion_error() -> None:
    def child() -> Iterator[str]:
        yield "child"

    def bad_dep_before_bad_path(
        c: str = Depends(child, scope="function"),
        item_id: Annotated[str, Path()] = "bad",
    ) -> Iterator[str]:
        yield f"{c}:{item_id}"

    def bad_path_before_bad_dep(
        item_id: Annotated[str, Path()] = "bad",
        c: str = Depends(child, scope="function"),
    ) -> Iterator[str]:
        yield f"{c}:{item_id}"

    app1 = FastAPI()
    with pytest.raises(DependencyScopeError):

        @app1.get("/items/{item_id}")
        def ep1(val: Annotated[str, Depends(bad_dep_before_bad_path)]) -> str:
            return val

    app2 = FastAPI()
    with pytest.raises(AssertionError, match="Path parameters cannot have default"):

        @app2.get("/items/{item_id}")
        def ep2(val: Annotated[str, Depends(bad_path_before_bad_dep)]) -> str:
            return val


# ---------------------------------------------------------------------------
# Group 5: Path-vs-Query, AliasChoices, & dependency_overrides on Diamond Leaf
# ---------------------------------------------------------------------------


def test_path_vs_query_same_provider_across_routes() -> None:
    app = FastAPI()

    def provider(item_id: int) -> int:
        return item_id * 2

    top = _build_diamond_chain(depth=4, leaf=provider, async_nodes=False)

    @app.get("/items/{item_id}")
    def read_path(val: Annotated[Any, Depends(top)]) -> dict[str, int]:
        return {"val": _unwrap_leftmost(val, 4)}

    @app.get("/items")
    def read_query(val: Annotated[Any, Depends(top)]) -> dict[str, int]:
        return {"val": _unwrap_leftmost(val, 4)}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    path_params = schema["paths"]["/items/{item_id}"]["get"]["parameters"]
    query_params = schema["paths"]["/items"]["get"]["parameters"]
    assert [(p["name"], p["in"]) for p in path_params] == [("item_id", "path")]
    assert [(p["name"], p["in"]) for p in query_params] == [("item_id", "query")]

    with TestClient(app) as client:
        assert client.get("/items/21").json() == {"val": 42}
        assert client.get("/items?item_id=7").json() == {"val": 14}


def test_path_alias_choices_across_routes() -> None:
    app = FastAPI()

    def provider(
        x: Annotated[int, Path(validation_alias=AliasChoices("a", "b"))],
    ) -> int:
        return x

    top = _build_diamond_chain(depth=4, leaf=provider, async_nodes=False)

    @app.get("/xa/{a}")
    def read_a(val: Annotated[Any, Depends(top)]) -> dict[str, int]:
        return {"x": _unwrap_leftmost(val, 4)}

    @app.get("/xb/{b}")
    def read_b(val: Annotated[Any, Depends(top)]) -> dict[str, int]:
        return {"x": _unwrap_leftmost(val, 4)}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert schema["paths"]["/xa/{a}"]["get"]["parameters"][0]["name"] == "a"
    assert schema["paths"]["/xb/{b}"]["get"]["parameters"][0]["name"] == "b"

    with TestClient(app) as client:
        assert client.get("/xa/10").json() == {"x": 10}
        assert client.get("/xb/20").json() == {"x": 20}


def test_dependency_overrides_on_diamond_leaf_preserves_path_and_scopes() -> None:
    app = FastAPI()
    override_calls = [0]

    def leaf(item_id: int, scopes: SecurityScopes) -> dict[str, Any]:
        return {"real": True, "item_id": item_id, "scopes": list(scopes.scopes)}

    def fake_leaf(item_id: int, scopes: SecurityScopes) -> dict[str, Any]:
        override_calls[0] += 1
        return {"real": False, "item_id": item_id, "scopes": list(scopes.scopes)}

    top = _build_diamond_chain(depth=5, leaf=leaf, async_nodes=True)

    @app.get("/items/{item_id}")
    async def ep(
        val: Annotated[Any, Security(top, scopes=["read", "items"])],
    ) -> dict[str, Any]:
        return {"leaf": _unwrap_leftmost(val, 5)}

    route = _get_api_route(app, "/items/{item_id}", "GET")
    leaf_nodes = [
        node for node in _iter_unique_dependants(route.dependant) if node.call is leaf
    ]
    assert len(leaf_nodes) == 2
    assert all(node.path == "/items/{item_id}" for node in leaf_nodes)
    assert all(node.parent_oauth_scopes == ["read", "items"] for node in leaf_nodes)

    app.dependency_overrides[leaf] = fake_leaf

    with TestClient(app) as client:
        resp = client.get("/items/99")
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "leaf": {"real": False, "item_id": 99, "scopes": ["read", "items"]}
        }
        assert override_calls[0] == 1


# ---------------------------------------------------------------------------
# Group 6: Cross-Route Isolation, Rebuilds, Exotic Callables, Self-Dep, PR #12
# ---------------------------------------------------------------------------


def test_cross_route_mutation_isolation() -> None:
    app = FastAPI()

    def leaf(q: Annotated[str, Query(description="orig")] = "d") -> str:
        return q

    top = _build_diamond_chain(depth=3, leaf=leaf, async_nodes=False)

    @app.get("/r1")
    def r1(v: Annotated[Any, Depends(top)]) -> dict[str, Any]:
        return {"v": _unwrap_leftmost(v, 3)}

    @app.get("/r2")
    def r2(v: Annotated[Any, Depends(top)]) -> dict[str, Any]:
        return {"v": _unwrap_leftmost(v, 3)}

    route1 = _get_api_route(app, "/r1", "GET")
    route2 = _get_api_route(app, "/r2", "GET")

    def find_leaf_dep(root: Dependant) -> Dependant:
        stack = [root]
        while stack:
            node = stack.pop()
            if node.call is leaf:
                return node
            stack.extend(node.dependencies)
        raise AssertionError("leaf Dependant not found")

    leaf1 = find_leaf_dep(route1.dependant)
    leaf2 = find_leaf_dep(route2.dependant)
    assert leaf1 is not leaf2
    assert leaf1.query_params[0] is not leaf2.query_params[0]

    def dummy() -> str:
        return "mutated"

    dep1 = route1.dependant.dependencies[0]
    dep2 = route2.dependant.dependencies[0]
    orig_dep2_call = dep2.call
    orig_dep2_deps_len = len(dep2.dependencies)
    orig_leaf2_q_len = len(leaf2.query_params)

    dep1.call = dummy
    dep1.dependencies.append(Dependant(call=dummy))
    leaf1.query_params.append(leaf1.query_params[0])
    leaf1.query_params[0].field_info.description = "mutated"

    assert dep2.call is orig_dep2_call
    assert len(dep2.dependencies) == orig_dep2_deps_len
    assert len(leaf2.query_params) == orig_leaf2_q_len
    assert leaf2.query_params[0].field_info.description == "orig"

    with TestClient(app) as client:
        resp = client.get("/r2?q=clean")
        assert resp.status_code == 200
        assert resp.json() == {"v": "clean"}


def test_model_rebuild_between_routes_picks_up_new_schema() -> None:
    class DynamicPayload(BaseModel):
        val: int

    def read_payload(payload: DynamicPayload) -> Any:
        return payload.val

    app = FastAPI()

    @app.post("/r1")
    def r1(val: Annotated[Any, Depends(read_payload)]) -> dict[str, Any]:
        return {"val": val}

    DynamicPayload.model_fields["val"].annotation = str
    DynamicPayload.model_rebuild(force=True)

    @app.post("/r2")
    def r2(val: Annotated[Any, Depends(read_payload)]) -> dict[str, Any]:
        return {"val": val}

    with TestClient(app) as client:
        assert client.post("/r1", json={"val": 123}).status_code == 200
        assert client.post("/r1", json={"val": "not-int"}).status_code == 422
        resp2 = client.post("/r2", json={"val": "now-a-str"})
        assert resp2.status_code == 200, resp2.text
        assert resp2.json() == {"val": "now-a-str"}


def test_exotic_callables_unhashable_and_equal_in_diamond() -> None:
    app = FastAPI()

    class UnhashableCallable:
        __hash__ = None

        def __call__(self, q: Annotated[str, Query()] = "u") -> str:
            return f"unhashable:{q}"

    class EqualCallable:
        def __init__(self, label: str) -> None:
            self.label = label

        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqualCallable)

        def __hash__(self) -> int:
            return 1

    class EqualA(EqualCallable):
        def __call__(self, qa: Annotated[str, Query()] = "a") -> str:
            return f"{self.label}:{qa}"

    class EqualB(EqualCallable):
        def __call__(self, qb: Annotated[str, Query()] = "b") -> str:
            return f"{self.label}:{qb}"

    unhashable = UnhashableCallable()
    eq_a = EqualA("first")
    eq_b = EqualB("second")
    assert eq_a == eq_b and eq_a is not eq_b

    top_u = _build_diamond_chain(depth=5, leaf=unhashable, async_nodes=False)

    @app.get("/unhashable-diamond")
    def ep_unhashable(u: Any = Depends(top_u)) -> dict[str, Any]:
        return {"u": _unwrap_leftmost(u, 5)}

    @app.get("/equal-callables")
    def ep_equal(
        ea: str = Depends(eq_a, use_cache=False),
        eb: str = Depends(eq_b, use_cache=False),
    ) -> dict[str, Any]:
        return {"ea": ea, "eb": eb}

    class EqFormA(BaseModel):
        a_val: str

    class EqFormB(BaseModel):
        b_val: int

    class EqualFormA(EqualCallable):
        def __call__(self, data: Annotated[EqFormA, Form()]) -> EqFormA:
            return data

    class EqualFormB(EqualCallable):
        def __call__(self, data: Annotated[EqFormB, Form()]) -> EqFormB:
            return data

    eq_fa = EqualFormA("fa")
    eq_fb = EqualFormB("fb")
    assert eq_fa == eq_fb and eq_fa is not eq_fb

    @app.post("/equal-form-callables")
    def ep_equal_form(
        fa: EqFormA = Depends(eq_fa, use_cache=False),
        fb: EqFormB = Depends(eq_fb, use_cache=False),
    ) -> dict[str, Any]:
        return {"fa": fa, "fb": fb}

    route_u = _get_api_route(app, "/unhashable-diamond", "GET")
    assert any(
        node.call is unhashable for node in _iter_unique_dependants(route_u.dependant)
    )

    route_eq = _get_api_route(app, "/equal-callables", "GET")
    dep_ea, dep_eb = route_eq.dependant.dependencies
    assert dep_ea is not dep_eb
    assert dep_ea.call is eq_a
    assert dep_eb.call is eq_b
    assert [f.name for f in dep_ea.query_params] == ["qa"]
    assert [f.name for f in dep_eb.query_params] == ["qb"]

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    u_params = {
        p["name"] for p in schema["paths"]["/unhashable-diamond"]["get"]["parameters"]
    }
    assert u_params == {"q"}
    eq_form_ref = schema["paths"]["/equal-form-callables"]["post"]["requestBody"][
        "content"
    ]["application/x-www-form-urlencoded"]["schema"]["$ref"]
    eq_form_schema = schema["components"]["schemas"][eq_form_ref.rsplit("/", 1)[-1]]
    assert {item["$ref"] for item in eq_form_schema["allOf"]} == {
        "#/components/schemas/EqFormA",
        "#/components/schemas/EqFormB",
    }

    with TestClient(app) as client:
        resp = client.get("/equal-callables?qa=1&qb=2")
        assert resp.status_code == 200
        assert resp.json() == {"ea": "first:1", "eb": "second:2"}

        resp_f = client.post(
            "/equal-form-callables", data={"a_val": "hi", "b_val": "7"}
        )
        assert resp_f.status_code == 200, resp_f.text
        assert resp_f.json() == {"fa": {"a_val": "hi"}, "fb": {"b_val": 7}}


def test_self_dependency_parameterless_no_loop_and_executes_twice() -> None:
    app = FastAPI()
    calls_default = [0]

    def ep_default() -> dict[str, int]:
        calls_default[0] += 1
        return {"n": calls_default[0]}

    app.add_api_route(
        "/self-default",
        ep_default,
        methods=["GET"],
        dependencies=[Depends(ep_default)],
    )

    calls_fn_scope = [0]

    def ep_fn_scope() -> dict[str, int]:
        calls_fn_scope[0] += 1
        return {"n": calls_fn_scope[0]}

    app.add_api_route(
        "/self-fn-scope",
        ep_fn_scope,
        methods=["GET"],
        dependencies=[Depends(ep_fn_scope, scope="function")],
    )

    for path in ("/self-default", "/self-fn-scope"):
        route = _get_api_route(app, path, "GET")
        assert len(route.dependant.dependencies) == 1
        sub = route.dependant.dependencies[0]
        assert sub is not route.dependant
        assert sub.dependencies == []

    with TestClient(app) as client:
        r1 = client.get("/self-default")
        assert r1.status_code == 200
        assert r1.json() == {"n": 2}
        assert calls_default[0] == 2

        r2 = client.get("/self-fn-scope")
        assert r2.status_code == 200
        assert r2.json() == {"n": 2}
        assert calls_fn_scope[0] == 2


def test_pr12_invariant_dependant_scope_version_unchanged_during_get_dependant() -> (
    None
):
    def leaf(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    top = _build_diamond_chain(depth=10, leaf=leaf, async_nodes=True)

    before = dep_models._DEPENDANT_SCOPE_VERSION
    app = FastAPI()

    @app.get("/scoped", dependencies=[Security(top, scopes=["route"])])
    async def ep(
        s1: Annotated[Any, Security(top, scopes=["read"])],
        s2: Annotated[Any, Security(top, scopes=["write"])],
    ) -> dict[str, Any]:
        return {"s1": _unwrap_leftmost(s1, 10), "s2": _unwrap_leftmost(s2, 10)}

    after = dep_models._DEPENDANT_SCOPE_VERSION
    assert after == before


# ---------------------------------------------------------------------------
# Group 7: _get_flat_body_params() Deduplication Matrix
# ---------------------------------------------------------------------------


def test_flat_body_params_diamond_single_json_model() -> None:
    app = FastAPI()

    class Item(BaseModel):
        name: str

    def item_leaf(item: Item) -> Item:
        return item

    top = _build_diamond_chain(depth=6, leaf=item_leaf, async_nodes=False)

    @app.post("/json-diamond")
    def ep(val: Annotated[Any, Depends(top)]) -> dict[str, Any]:
        return {"item": _unwrap_leftmost(val, 6)}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_schema = schema["paths"]["/json-diamond"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    assert req_schema == {"$ref": "#/components/schemas/Item"}
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        resp = client.post("/json-diamond", json={"name": "widget"})
        assert resp.status_code == 200
        assert resp.json() == {"item": {"name": "widget"}}


def test_flat_body_params_diamond_single_form_union() -> None:
    app = FastAPI()

    class FormA(BaseModel):
        kind: Literal["a"]
        a_val: str

    class FormB(BaseModel):
        kind: Literal["b"]
        b_val: int

    def fu_leaf(data: Annotated[FormA | FormB, Form()]) -> FormA | FormB:
        return data

    def fu_disc_leaf(
        data: Annotated[FormA | FormB, Form(discriminator="kind")],
    ) -> FormA | FormB:
        return data

    top = _build_diamond_chain(depth=4, leaf=fu_leaf, async_nodes=False)
    top_disc = _build_diamond_chain(depth=4, leaf=fu_disc_leaf, async_nodes=False)

    @app.post("/form-union-diamond")
    def ep(val: Annotated[Any, Depends(top)]) -> dict[str, Any]:
        return {"data": _unwrap_leftmost(val, 4)}

    @app.post("/form-union-diamond-disc")
    def ep_disc(val: Annotated[Any, Depends(top_disc)]) -> dict[str, Any]:
        return {"data": _unwrap_leftmost(val, 4)}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_schema = schema["paths"]["/form-union-diamond"]["post"]["requestBody"][
        "content"
    ]["application/x-www-form-urlencoded"]["schema"]
    assert "anyOf" in req_schema
    assert {item["$ref"] for item in req_schema["anyOf"]} == {
        "#/components/schemas/FormA",
        "#/components/schemas/FormB",
    }
    assert "allOf" not in req_schema

    disc_schema = schema["paths"]["/form-union-diamond-disc"]["post"]["requestBody"][
        "content"
    ]["application/x-www-form-urlencoded"]["schema"]
    assert "oneOf" in disc_schema
    assert {item["$ref"] for item in disc_schema["oneOf"]} == {
        "#/components/schemas/FormA",
        "#/components/schemas/FormB",
    }
    assert "allOf" not in disc_schema
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        for path in ("/form-union-diamond", "/form-union-diamond-disc"):
            r_a = client.post(path, data={"kind": "a", "a_val": "hello"})
            assert r_a.status_code == 200, r_a.text
            assert r_a.json() == {"data": {"kind": "a", "a_val": "hello"}}
            r_b = client.post(path, data={"kind": "b", "b_val": "42"})
            assert r_b.status_code == 200, r_b.text
            assert r_b.json() == {"data": {"kind": "b", "b_val": 42}}


def test_flat_body_params_include_router_plus_route_form_union() -> None:
    class FormA(BaseModel):
        kind: Literal["a"]
        a_val: str

    class FormB(BaseModel):
        kind: Literal["b"]
        b_val: int

    def fu_leaf(data: Annotated[FormA | FormB, Form()]) -> FormA | FormB:
        return data

    router = APIRouter()

    @router.post("/form-union-router")
    def ep(val: Annotated[FormA | FormB, Depends(fu_leaf)]) -> dict[str, Any]:
        return {"data": val}

    app = FastAPI()
    app.include_router(router, dependencies=[Depends(fu_leaf)])

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_schema = schema["paths"]["/form-union-router"]["post"]["requestBody"][
        "content"
    ]["application/x-www-form-urlencoded"]["schema"]
    assert "anyOf" in req_schema
    assert {item["$ref"] for item in req_schema["anyOf"]} == {
        "#/components/schemas/FormA",
        "#/components/schemas/FormB",
    }
    assert "allOf" not in req_schema
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        r_a = client.post("/form-union-router", data={"kind": "a", "a_val": "hi"})
        assert r_a.status_code == 200, r_a.text
        assert r_a.json() == {"data": {"kind": "a", "a_val": "hi"}}
        r_b = client.post("/form-union-router", data={"kind": "b", "b_val": "7"})
        assert r_b.status_code == 200, r_b.text
        assert r_b.json() == {"data": {"kind": "b", "b_val": 7}}


def test_flat_body_params_diamond_form_scalar_plus_model() -> None:
    app = FastAPI()

    class FormMeta(BaseModel):
        title: str

    def form_leaf(
        x: Annotated[str, Form()],
        meta: Annotated[FormMeta, Form()],
    ) -> dict[str, Any]:
        return {"x": x, "meta": meta}

    top = _build_diamond_chain(depth=4, leaf=form_leaf, async_nodes=False)

    @app.post("/form-scalar-model")
    def ep(val: Annotated[Any, Depends(top)]) -> dict[str, Any]:
        return _unwrap_leftmost(val, 4)

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_ref = schema["paths"]["/form-scalar-model"]["post"]["requestBody"]["content"][
        "application/x-www-form-urlencoded"
    ]["schema"]["$ref"]
    body_schema = schema["components"]["schemas"][req_ref.rsplit("/", 1)[-1]]
    assert set(body_schema["properties"]) == {"x"}
    assert body_schema["required"] == ["x"]
    assert body_schema["allOf"] == [{"$ref": "#/components/schemas/FormMeta"}]

    with TestClient(app) as client:
        resp = client.post("/form-scalar-model", data={"x": "v", "title": "hello"})
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"x": "v", "meta": {"title": "hello"}}


def test_flat_body_params_distinct_callables_same_form_param_name_preserved() -> None:
    app = FastAPI()

    class First(BaseModel):
        first_field: str

    class Second(BaseModel):
        second_field: int

    def dep_first(data: Annotated[First, Form()]) -> First:
        return data

    def dep_second(data: Annotated[Second, Form()]) -> Second:
        return data

    @app.post("/distinct-form-callables")
    def ep(
        f: Annotated[First, Depends(dep_first)],
        s: Annotated[Second, Depends(dep_second)],
    ) -> dict[str, Any]:
        return {"first": f, "second": s}

    route = _get_api_route(app, "/distinct-form-callables", "POST")
    assert route._embed_body_fields is True

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_ref = schema["paths"]["/distinct-form-callables"]["post"]["requestBody"][
        "content"
    ]["application/x-www-form-urlencoded"]["schema"]["$ref"]
    body_schema = schema["components"]["schemas"][req_ref.rsplit("/", 1)[-1]]
    assert {item["$ref"] for item in body_schema["allOf"]} == {
        "#/components/schemas/First",
        "#/components/schemas/Second",
    }

    with TestClient(app) as client:
        resp = client.post(
            "/distinct-form-callables",
            data={"first_field": "abc", "second_field": "9"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "first": {"first_field": "abc"},
            "second": {"second_field": 9},
        }


def test_flat_body_params_same_form_dep_under_two_security_scopes() -> None:
    app = FastAPI()

    class FormA(BaseModel):
        kind: Literal["a"]
        a_val: str

    class FormB(BaseModel):
        kind: Literal["b"]
        b_val: int

    def fu_leaf(
        data: Annotated[FormA | FormB, Form()],
        scopes: SecurityScopes,
    ) -> dict[str, Any]:
        return {"data": data, "scopes": list(scopes.scopes)}

    @app.post("/form-two-scopes")
    def ep(
        left: Annotated[dict[str, Any], Security(fu_leaf, scopes=["read"])],
        right: Annotated[dict[str, Any], Security(fu_leaf, scopes=["write"])],
    ) -> dict[str, Any]:
        return {"left": left, "right": right}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    req_schema = schema["paths"]["/form-two-scopes"]["post"]["requestBody"]["content"][
        "application/x-www-form-urlencoded"
    ]["schema"]
    assert "anyOf" in req_schema
    assert {item["$ref"] for item in req_schema["anyOf"]} == {
        "#/components/schemas/FormA",
        "#/components/schemas/FormB",
    }
    assert "allOf" not in req_schema
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        resp = client.post("/form-two-scopes", data={"kind": "b", "b_val": "11"})
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "left": {"data": {"kind": "b", "b_val": 11}, "scopes": ["read"]},
            "right": {"data": {"kind": "b", "b_val": 11}, "scopes": ["write"]},
        }


# ---------------------------------------------------------------------------
# Group 8: Native Contract Regression (shared model schema build count)
# ---------------------------------------------------------------------------


def test_shared_models_schema_build_count_preserved() -> None:
    schema_builds = 0

    def count_schema_builds(source_type: Any, handler: Any) -> Any:
        nonlocal schema_builds
        schema_builds += 1
        return handler(source_type)

    class Item(BaseModel):
        value: Annotated[int, GetPydanticSchema(count_schema_builds)]
        child: "Item | None" = None

    class Envelope(BaseModel):
        first: Item
        second: Item

    def read_item() -> Envelope:
        return Envelope(first=Item(value=1), second=Item(value=2))

    build_counts: list[int] = []
    for route_count in (1, 10):
        app = FastAPI(separate_input_output_schemas=False)
        for index in range(route_count):
            app.get(f"/items/{index}")(read_item)
        schema_builds = 0
        app.openapi()
        build_counts.append(schema_builds)

    # PR #16 removed the redundant get_flat_models_from_fields() pass inside get_definitions().
    assert build_counts == [1, 1]


# ---------------------------------------------------------------------------
# Group 9: Adversarial Hardening (Non-Field Slots, WebSocket, Router Cache,
#          Self-Dep Form, Generator Callable Class, Synthetic call=None DAG)
# ---------------------------------------------------------------------------


def test_non_field_params_and_cookies_preserved_on_clone_and_call_analysis_hits() -> (
    None
):
    app = FastAPI()
    bg_events: list[str] = []

    def rich_leaf(
        req: Request,
        conn: HTTPConnection,
        resp: Response,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
        item_id: Annotated[int, Path()],
        q: Annotated[str, Query()] = "q0",
        h: Annotated[str, Header()] = "h0",
        c: Annotated[str, Cookie()] = "c0",
    ) -> dict[str, Any]:
        resp.headers["X-Leaf-Scope"] = ",".join(scopes.scopes) or "none"
        bg.add_task(bg_events.append, f"{item_id}:{q}:{h}:{c}:{list(scopes.scopes)}")
        return {
            "req_path": req.url.path,
            "conn_path": conn.url.path,
            "item_id": item_id,
            "q": q,
            "h": h,
            "c": c,
            "scopes": list(scopes.scopes),
        }

    @app.get("/rich/{item_id}")
    def ep(
        # Step 4 (first visit)
        first: Annotated[dict[str, Any], Security(rich_leaf, scopes=["read"])],
        # Step 2 (sub_dependants clone: same scopes, different name)
        second: Annotated[dict[str, Any], Security(rich_leaf, scopes=["read"])],
        # Step 3 (call_analysis hit: different scopes)
        third: Annotated[dict[str, Any], Security(rich_leaf, scopes=["write"])],
    ) -> dict[str, Any]:
        return {"first": first, "second": second, "third": third}

    route = _get_api_route(app, "/rich/{item_id}", "GET")
    dep1, dep2, dep3 = route.dependant.dependencies
    assert dep1 is not dep2 and dep2 is not dep3 and dep1 is not dep3
    for dep in (dep1, dep2, dep3):
        assert dep.request_param_name == "req"
        assert dep.http_connection_param_name == "conn"
        assert dep.response_param_name == "resp"
        assert dep.background_tasks_param_name == "bg"
        assert dep.security_scopes_param_name == "scopes"
        assert [f.name for f in dep.path_params] == ["item_id"]
        assert [f.name for f in dep.query_params] == ["q"]
        assert [f.name for f in dep.header_params] == ["h"]
        assert [f.name for f in dep.cookie_params] == ["c"]
    assert dep1.cookie_params is not dep2.cookie_params
    assert dep1.cookie_params is not dep3.cookie_params

    with TestClient(app, cookies={"c": "cc"}) as client:
        resp = client.get("/rich/5?q=qq", headers={"h": "hh"})
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["first"]["scopes"] == ["read"]
        assert data["second"]["scopes"] == ["read"]
        assert data["third"]["scopes"] == ["write"]
        assert data["third"]["req_path"] == "/rich/5"
        assert data["third"]["conn_path"] == "/rich/5"
        assert data["third"]["c"] == "cc"
        assert resp.headers["X-Leaf-Scope"] == "write"
        assert len(bg_events) == 2


def test_websocket_route_diamond_with_parameterless_and_include_router_deps() -> None:
    app = FastAPI()
    ws_leaf_calls = [0]

    def ws_leaf(
        ws: WebSocket,
        room: str,
        token: Annotated[str, Query()] = "t",
    ) -> str:
        ws_leaf_calls[0] += 1
        return f"{room}:{token}:{ws.url.path}"

    ws_top = _build_diamond_chain(depth=10, leaf=ws_leaf, async_nodes=True)

    async def ws_guard(v: Annotated[Any, Depends(ws_top)]) -> Any:
        return v

    router = APIRouter()

    @router.websocket("/ws/{room}", dependencies=[Depends(ws_guard)])
    async def ws_ep(websocket: WebSocket, v: Annotated[Any, Depends(ws_top)]) -> None:
        await websocket.accept()
        await websocket.send_json({"leaf": _unwrap_leftmost(v, 10)})
        await websocket.close()

    app.include_router(router, prefix="/rt", dependencies=[Depends(ws_guard)])

    ws_contexts = [
        ctx
        for ctx in iter_route_contexts(app.routes)
        if isinstance(ctx._effective_route, APIWebSocketRoute)
    ]
    assert len(ws_contexts) == 1
    ws_route = ws_contexts[0]._effective_route
    assert isinstance(ws_route, APIWebSocketRoute)
    # Linear node count despite depth-10 diamond across 3 entry points
    assert _count_unique_dependant_nodes(ws_route.dependant) <= 30
    ws_leaf_nodes = [
        n for n in _iter_unique_dependants(ws_route.dependant) if n.call is ws_leaf
    ]
    assert ws_leaf_nodes
    assert all(n.websocket_param_name == "ws" for n in ws_leaf_nodes)

    with TestClient(app) as client:
        with client.websocket_connect("/rt/ws/lobby?token=abc") as ws:
            assert ws.receive_json() == {"leaf": "lobby:abc:/rt/ws/lobby"}
            assert ws_leaf_calls[0] == 1


def test_include_router_shared_diamond_form_union_path_and_overrides() -> None:
    class FormA(BaseModel):
        kind: Literal["a"]
        a_val: str

    class FormB(BaseModel):
        kind: Literal["b"]
        b_val: int

    def fu_path_leaf(
        item_id: int,
        data: Annotated[FormA | FormB, Form()],
    ) -> dict[str, Any]:
        return {"item_id": item_id, "data": data.model_dump()}

    fu_dia = _build_diamond_chain(depth=5, leaf=fu_path_leaf, async_nodes=True)

    async def guard_1(v: Annotated[Any, Depends(fu_dia)]) -> Any:
        return v

    async def guard_2(v: Annotated[Any, Depends(fu_dia)]) -> Any:
        return v

    rtr_same = APIRouter()

    @rtr_same.post("/p1/{item_id}")
    async def p1(v: Annotated[Any, Depends(fu_dia)]) -> dict[str, Any]:
        return {"route": "p1", "v": _unwrap_leftmost(v, 5)}

    @rtr_same.post("/p2/{item_id}")
    async def p2(v: Annotated[Any, Depends(fu_dia)]) -> dict[str, Any]:
        return {"route": "p2", "v": _unwrap_leftmost(v, 5)}

    rtr_diff = APIRouter()

    @rtr_diff.post("/d1")
    async def d1(v: Annotated[Any, Depends(fu_dia)]) -> dict[str, Any]:
        return {"route": "d1", "v": _unwrap_leftmost(v, 5)}

    app = FastAPI()
    app.include_router(
        rtr_same, prefix="/same", dependencies=[Depends(guard_1), Depends(guard_2)]
    )
    app.include_router(
        rtr_diff,
        prefix="/diff/{item_id}",
        dependencies=[Depends(guard_1), Depends(guard_2)],
    )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    for path in ("/same/p1/{item_id}", "/same/p2/{item_id}", "/diff/{item_id}/d1"):
        op = schema["paths"][path]["post"]
        req_s = op["requestBody"]["content"]["application/x-www-form-urlencoded"][
            "schema"
        ]
        assert "anyOf" in req_s and "allOf" not in req_s
        assert [(p["name"], p["in"]) for p in op["parameters"]] == [("item_id", "path")]
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        for path, name in [
            ("/same/p1/1", "p1"),
            ("/same/p2/2", "p2"),
            ("/diff/3/d1", "d1"),
        ]:
            resp = client.post(path, data={"kind": "a", "a_val": "ok"})
            assert resp.status_code == 200, resp.text
            assert resp.json()["route"] == name
            assert resp.json()["v"]["data"] == {"kind": "a", "a_val": "ok"}

    def fake_leaf(item_id: int) -> dict[str, Any]:
        return {"item_id": item_id * 10, "data": {"override": True}}

    app.dependency_overrides[fu_path_leaf] = fake_leaf
    with TestClient(app) as client:
        for path, name, expected_id in [
            ("/same/p1/4", "p1", 40),
            ("/same/p2/5", "p2", 50),
            ("/diff/6/d1", "d1", 60),
        ]:
            resp = client.post(path, data={"kind": "a", "a_val": "ignored"})
            assert resp.status_code == 200, resp.text
            assert resp.json() == {
                "route": name,
                "v": {"item_id": expected_id, "data": {"override": True}},
            }


def test_self_dependency_and_indirect_self_dependency_post_form_union() -> None:
    class FormA(BaseModel):
        kind: Literal["a"]
        a_val: str

    class FormB(BaseModel):
        kind: Literal["b"]
        b_val: int

    app = FastAPI()

    def self_ep(data: Annotated[FormA | FormB, Form()]) -> dict[str, Any]:
        return {"data": data.model_dump()}

    app.add_api_route(
        "/self-fu",
        self_ep,
        methods=["POST"],
        dependencies=[Depends(self_ep)],
    )

    def indirect_ep(data: Annotated[FormA | FormB, Form()]) -> dict[str, Any]:
        return {"data": data.model_dump()}

    def mid_self(v: Annotated[Any, Depends(indirect_ep)]) -> Any:
        return v

    app.add_api_route(
        "/indirect-self-fu",
        indirect_ep,
        methods=["POST"],
        dependencies=[Depends(mid_self)],
    )

    route_direct = _get_api_route(app, "/self-fu", "POST")
    assert route_direct.dependant.dependencies[0] is not route_direct.dependant
    route_indirect = _get_api_route(app, "/indirect-self-fu", "POST")
    assert (
        route_indirect.dependant.dependencies[0].dependencies[0]
        is not route_indirect.dependant
    )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    for path in ("/self-fu", "/indirect-self-fu"):
        req_s = schema["paths"][path]["post"]["requestBody"]["content"][
            "application/x-www-form-urlencoded"
        ]["schema"]
        assert "anyOf" in req_s and "allOf" not in req_s
    assert not any(k.startswith("Body_") for k in schema["components"]["schemas"])

    with TestClient(app) as client:
        for path in ("/self-fu", "/indirect-self-fu"):
            resp = client.post(path, data={"kind": "b", "b_val": "99"})
            assert resp.status_code == 200, resp.text
            assert resp.json() == {"data": {"kind": "b", "b_val": 99}}


def test_generator_callable_class_scope_error_and_flat_body_call_none_dag() -> None:
    # 1. Callable class instance with generator __call__ -> DependencyScopeError on 2nd visit
    def child() -> Iterator[str]:
        yield "c"

    class GenCallable:
        def __call__(
            self, c: Annotated[str, Depends(child, scope="function")]
        ) -> Iterator[str]:
            yield c

    gen_inst = GenCallable()
    app = FastAPI()
    with pytest.raises(DependencyScopeError):

        @app.get("/gen-cls")
        def ep(
            a: Annotated[str, Depends(gen_inst, scope="function")],
            b: Annotated[str, Depends(gen_inst)],
        ) -> dict[str, str]:
            return {"a": a, "b": b}

    # 2. _get_flat_body_params() deduplicates shared Dependant(call=None) nodes via visited_dependant_ids
    class Payload(BaseModel):
        x: int

    def payload_holder(p: Payload) -> Payload:
        return p

    app_body = FastAPI()
    app_body.post("/p")(payload_holder)
    body_field = _get_api_route(app_body, "/p", "POST").dependant.body_params[0]

    shared_anon_leaf = Dependant(call=None, body_params=[body_field])
    left_anon = Dependant(call=None, dependencies=[shared_anon_leaf])
    right_anon = Dependant(call=None, dependencies=[shared_anon_leaf])
    root_anon = Dependant(call=None, dependencies=[left_anon, right_anon])
    flat = _get_flat_body_params(root_anon)
    assert flat == [body_field]
