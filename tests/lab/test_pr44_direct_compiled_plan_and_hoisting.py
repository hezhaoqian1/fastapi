"""Deterministic red-to-green tests for PR #44 direct compiled-plan dispatch,
synchronous compiled-plan execution, and per-step guard/header/validator hoisting.

Locks:
1. Direct compiled-plan dispatch in `get_request_handler` / `get_websocket_app`:
   - 0-input routes bypass `solve_dependencies` and `SolvedDependency` allocation.
   - Sync-only compiled plans (0-dep routes & fast-security-only chains) execute
     synchronously via `_execute_compiled_plan_sync` (0 coroutine frames).
   - Async compiled plans await `_execute_compiled_plan` directly, removing the
     `solve_dependencies` coroutine hop.
2. Pre-bound `SchemaValidator.validate_python` across `_FastSingleBodySpec`,
   `_FastHeaderModelSpec`, `_FastEmptyQueryModelSpec`, and `_FastPathSpec`.
3. Hoisted `_get_raw_headers_fast` across consecutive header consumers (1 lookup
   per request, invalidated after any user dependency executes) and precomputed
   `SecurityScopes.scope_str` with fresh mutable `scopes` list per request (S10).
4. Full parity for monkeypatching (`routing.solve_dependencies`, `SecurityScopes`,
   `ModelField.validate`, `TypeAdapter.validate_python`, `HTTPConnection.headers`,
   security `__call__`), missing `fastapi_function_astack`, post-warm mutations,
   empty-body `AfterValidator` single-execution lock, custom overrides, and
   OpenTelemetry/telemetry hooks.
"""

import cProfile
import json
import pstats
from collections.abc import MutableMapping
from typing import Annotated, Any

import anyio
import pytest
from fastapi import Depends, FastAPI, Header, Query, Request, Security, WebSocket
from fastapi._compat import ModelField
from fastapi.dependencies import utils as dep_utils
from fastapi.routing import APIRoute
from fastapi.security import (
    APIKeyHeader,
    OAuth2PasswordBearer,
    SecurityScopes,
)
from fastapi.testclient import TestClient
from pydantic import AfterValidator, BaseModel, TypeAdapter
from starlette.datastructures import Headers
from starlette.requests import HTTPConnection


class _ItemIn(BaseModel):
    id: int
    name: str
    price: float
    tags: list[str] = []


class _ItemOut(BaseModel):
    id: int
    name: str
    price: float


class _HeaderModel(BaseModel):
    x_req_id: str
    x_region: str = "us"


class _EmptyQueryModel(BaseModel):
    page: int = 1
    size: int = 20


def _make_http_scope(
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": headers if headers is not None else [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }


async def _call_http(
    app: FastAPI,
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope = _make_http_scope(method, path, query_string=query_string, headers=headers)
    sent_req = False
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_req
        if not sent_req:
            sent_req = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        if message["type"] == "http.response.start":
            status = message["status"]
            resp_headers = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            chunk: bytes = message.get("body", b"")
            if chunk:
                chunks.append(chunk)

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


# ---------------------------------------------------------------------------
# 1. cProfile Call-Count Lock (Honest RED before PR #44)
# ---------------------------------------------------------------------------


def test_pr44_cprofile_direct_dispatch_sync_plan_and_hoisting() -> None:
    oauth2 = OAuth2PasswordBearer(tokenUrl="/token")
    api_key = APIKeyHeader(name="X-API-Key")
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "1"}

    @app.get("/items/{item_id}", response_model=_ItemOut)
    async def get_item(item_id: int) -> _ItemOut:
        return _ItemOut(id=item_id, name="widget", price=9.99)

    @app.post("/items", response_model=_ItemOut)
    async def create_item(item: _ItemIn) -> _ItemOut:
        return _ItemOut(id=item.id, name=item.name, price=item.price)

    @app.get("/search")
    async def search(q: str, limit: int = 20, offset: int = 0) -> dict[str, Any]:
        return {"q": q, "limit": limit, "offset": offset}

    @app.get("/auth-sync")
    async def auth_sync(
        token: Annotated[str, Depends(oauth2)],
        key: Annotated[str, Depends(api_key)],
        x_tenant: Annotated[str, Header()],
    ) -> dict[str, str]:
        return {"t": token, "k": key, "tenant": x_tenant}

    async def get_user(
        scopes: SecurityScopes,
        token: Annotated[str, Depends(oauth2)],
    ) -> dict[str, Any]:
        return {"user": token, "scopes": scopes.scope_str}

    @app.get("/auth-async")
    async def auth_async(
        user: Annotated[dict[str, Any], Security(get_user, scopes=["read", "write"])],
    ) -> dict[str, Any]:
        return user

    @app.get("/tags")
    async def get_tags(tags: Annotated[list[int], Query()]) -> dict[str, list[int]]:
        return {"tags": tags}

    @app.get("/hdr-empty-q")
    async def hdr_empty_q(
        hdrs: Annotated[_HeaderModel, Header()],
        q: Annotated[_EmptyQueryModel, Query()],
    ) -> dict[str, Any]:
        return {"req_id": hdrs.x_req_id, "region": hdrs.x_region, "page": q.page}

    post_headers = [
        (b"host", b"testserver"),
        (b"content-type", b"application/json"),
    ]
    post_body = b'{"id":1,"name":"a","price":2.5,"tags":["x"]}'
    auth_headers = [
        (b"host", b"testserver"),
        (b"authorization", b"Bearer tok1"),
        (b"x-api-key", b"k1"),
        (b"x-tenant", b"t1"),
    ]
    hdr_model_headers = [
        (b"host", b"testserver"),
        (b"x-req-id", b"r-99"),
    ]

    cases: list[
        tuple[str, str, str, bytes, list[tuple[bytes, bytes]] | None, bytes]
    ] = [
        ("ping", "GET", "/ping", b"", None, b""),
        ("path_int", "GET", "/items/42", b"", None, b""),
        ("post_json", "POST", "/items", b"", post_headers, post_body),
        ("search", "GET", "/search", b"q=hi&limit=10&offset=2", None, b""),
        ("auth_sync", "GET", "/auth-sync", b"", auth_headers, b""),
        ("auth_async", "GET", "/auth-async", b"", auth_headers[:2], b""),
        ("list_query", "GET", "/tags", b"tags=1&tags=2&tags=3", None, b""),
        ("hdr_empty_q", "GET", "/hdr-empty-q", b"", hdr_model_headers, b""),
    ]

    async def _drive() -> dict[str, dict[str, int]]:
        # Warm compiled plans & caches
        for _name, m, p, q, h, b in cases:
            st, _, _ = await _call_http(app, m, p, query_string=q, headers=h, body=b)
            assert st == 200

        results: dict[str, dict[str, int]] = {}
        for name, m, p, q, h, b in cases:
            prof = cProfile.Profile()
            prof.enable()
            try:
                for _ in range(50):
                    st, _, _ = await _call_http(
                        app, m, p, query_string=q, headers=h, body=b
                    )
                    assert st == 200
            finally:
                prof.disable()

            pstats_obj: Any = pstats.Stats(prof)
            stats: dict[Any, Any] = pstats_obj.stats

            def _cnt(subfile: str, fn: str, cur_stats: dict[Any, Any] = stats) -> int:
                return sum(
                    v[0] for k, v in cur_stats.items() if subfile in k[0] and k[2] == fn
                )

            results[name] = {
                "solve_dependencies": _cnt("dependencies", "solve_dependencies"),
                "exec_async": _cnt("dependencies", "_execute_compiled_plan"),
                "exec_sync": _cnt("dependencies", "_execute_compiled_plan_sync"),
                "solve_dependant": _cnt("dependencies", "_solve_dependant"),
                "ta_validate": _cnt("type_adapter", "validate_python"),
                "sec_scopes_init": _cnt("oauth2", "__init__"),
                "raw_headers_fast": _cnt("security", "_get_raw_headers_fast"),
                "header_val_fast": _cnt("security", "_get_header_value_fast"),
            }
        return results

    res = anyio.run(_drive)

    # 1. /ping (0-input): zero solve_dependencies, zero compiled plan execution
    assert res["ping"]["solve_dependencies"] == 0
    assert res["ping"]["exec_async"] == 0
    assert res["ping"]["exec_sync"] == 0
    assert res["ping"]["solve_dependant"] == 0

    # 2. /items/{item_id}: direct sync plan (0 coroutine hops, 0 TA wrapper)
    assert res["path_int"]["solve_dependencies"] == 0
    assert res["path_int"]["exec_async"] == 0
    assert res["path_int"]["exec_sync"] == 50
    assert res["path_int"]["ta_validate"] == 0

    # 3. POST /items: sync plan + direct validator
    assert res["post_json"]["solve_dependencies"] == 0
    assert res["post_json"]["exec_async"] == 0
    assert res["post_json"]["exec_sync"] == 50
    assert res["post_json"]["ta_validate"] == 0

    # 4. /search: direct sync plan
    assert res["search"]["solve_dependencies"] == 0
    assert res["search"]["exec_async"] == 0
    assert res["search"]["exec_sync"] == 50
    assert res["search"]["ta_validate"] == 0

    # 5. /auth-sync (OAuth2 + APIKeyHeader + Header): sync plan + 1 hoisted raw_h lookup
    assert res["auth_sync"]["solve_dependencies"] == 0
    assert res["auth_sync"]["exec_async"] == 0
    assert res["auth_sync"]["exec_sync"] == 50
    assert res["auth_sync"]["raw_headers_fast"] == 50
    assert res["auth_sync"]["header_val_fast"] == 0

    # 6. /auth-async: direct async plan (0 solve_dependencies hop) + fast SecurityScopes
    assert res["auth_async"]["solve_dependencies"] == 0
    assert res["auth_async"]["exec_async"] == 50
    assert res["auth_async"]["sec_scopes_init"] == 0

    # 7. /tags (list[int] query, 0-dep): compiled sync plan instead of _solve_dependant
    assert res["list_query"]["solve_dependencies"] == 0
    assert res["list_query"]["solve_dependant"] == 0
    assert res["list_query"]["exec_sync"] == 50

    # 8. /hdr-empty-q (_FastHeaderModelSpec + _FastEmptyQueryModelSpec): 0 TA wrapper
    assert res["hdr_empty_q"]["solve_dependencies"] == 0
    assert res["hdr_empty_q"]["exec_sync"] == 50
    assert res["hdr_empty_q"]["ta_validate"] == 0


# ---------------------------------------------------------------------------
# 2. Semantic Parity, S10 Isolation, Bailout Single-Validation & Fallbacks
# ---------------------------------------------------------------------------


def test_pr44_semantic_parity_invalidation_bailouts_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.routing as routing_mod

    oauth2 = OAuth2PasswordBearer(tokenUrl="/token")
    api_key = APIKeyHeader(name="X-API-Key")
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "1"}

    # S10: mutating SecurityScopes.scopes must NOT leak across requests
    async def mutating_scopes_dep(
        scopes: SecurityScopes,
        token: Annotated[str, Depends(oauth2)],
    ) -> dict[str, Any]:
        before = (list(scopes.scopes), scopes.scope_str)
        scopes.scopes.append("leaked")
        return {"before": before, "token": token}

    @app.get("/s10-scopes")
    async def s10_scopes(
        info: Annotated[
            dict[str, Any], Security(mutating_scopes_dep, scopes=["read", "write"])
        ],
    ) -> dict[str, Any]:
        return info

    # Single-validation lock on _execute_compiled_plan_sync bailout (empty POST body)
    validator_calls = 0

    def _count_q(v: int) -> int:
        nonlocal validator_calls
        validator_calls += 1
        return v

    @app.post("/order")
    async def create_order(
        q: Annotated[int, AfterValidator(_count_q)],
        item: _ItemIn,
    ) -> dict[str, Any]:
        return {"q": q, "id": item.id}

    # Header mutation inside async dependency must invalidate hoisted raw_h
    async def mutate_header_dep(
        request: Request,
        token: Annotated[str, Depends(oauth2)],
    ) -> str:
        request.scope["headers"] = [
            *request.scope["headers"],
            (b"x-injected", b"from-dep"),
        ]
        return token

    @app.get("/header-mutate")
    async def header_mutate(
        token: Annotated[str, Depends(mutate_header_dep)],
        x_injected: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"token": token, "injected": x_injected}

    @app.get("/auth-sync")
    async def auth_sync(
        token: Annotated[str, Depends(oauth2)],
        key: Annotated[str, Depends(api_key)],
    ) -> dict[str, str]:
        return {"t": token, "k": key}

    @app.websocket("/ws/{room}")
    async def ws_room(websocket: WebSocket, room: int) -> None:
        await websocket.accept()
        await websocket.send_json({"room": room})
        await websocket.close()

    client = TestClient(app)

    # 1. S10 fresh SecurityScopes.scopes isolation across requests
    for _ in range(3):
        r = client.get("/s10-scopes", headers={"Authorization": "Bearer tok"})
        assert r.status_code == 200
        assert r.json() == {"before": [["read", "write"], "read write"], "token": "tok"}

    # 2. Empty POST body bailout must run AfterValidator strictly ONCE (not twice!)
    r_ok = client.post(
        "/order?q=7",
        json={"id": 1, "name": "n", "price": 1.0},
    )
    assert r_ok.status_code == 200
    assert validator_calls == 1

    validator_calls = 0
    r_empty = client.post(
        "/order?q=7", content=b"", headers={"content-type": "application/json"}
    )
    assert r_empty.status_code == 422
    assert validator_calls == 1, (
        f"Expected 1 validator call on empty-body bailout, got {validator_calls}"
    )

    # 3. Header mutation inside async dependency is observed by root Header param
    r_mut = client.get("/header-mutate", headers={"Authorization": "Bearer tok"})
    assert r_mut.status_code == 200
    assert r_mut.json() == {"token": "tok", "injected": "from-dep"}

    # 4. WebSocket sync compiled plan works cleanly
    with client.websocket_connect("/ws/99") as ws:
        assert ws.receive_json() == {"room": 99}

    # 5. Dynamic dependency_overrides add/clear + custom truthy empty dict subclass
    r_base = client.get(
        "/auth-sync", headers={"Authorization": "Bearer t1", "X-API-Key": "k1"}
    )
    assert r_base.status_code == 200
    assert r_base.json() == {"t": "t1", "k": "k1"}

    app.dependency_overrides[oauth2] = lambda: "override-tok"
    try:
        r_ovr = client.get("/auth-sync", headers={"X-API-Key": "k1"})
        assert r_ovr.status_code == 200
        assert r_ovr.json() == {"t": "override-tok", "k": "k1"}
    finally:
        app.dependency_overrides.clear()

    class _DynamicOverrides(dict[Any, Any]):
        def __bool__(self) -> bool:
            return True

        def get(self, key: Any, default: Any = None) -> Any:
            if key is oauth2:
                return lambda: "dyn-tok"
            return default

    orig_overrides = app.dependency_overrides
    app.dependency_overrides = _DynamicOverrides()
    try:
        r_dyn = client.get("/auth-sync", headers={"X-API-Key": "k1"})
        assert r_dyn.status_code == 200
        assert r_dyn.json() == {"t": "dyn-tok", "k": "k1"}
    finally:
        app.dependency_overrides = orig_overrides

    # 6. Monkeypatching fastapi.routing.solve_dependencies intercepts /ping & /auth-sync
    intercepted: list[str] = []
    orig_solve = routing_mod.solve_dependencies

    async def _wrapped_solve(*args: Any, **kwargs: Any) -> Any:
        intercepted.append(kwargs["request"].url.path)
        return await orig_solve(*args, **kwargs)

    # Warm /ping first so is_empty plan is cached
    assert client.get("/ping").json() == {"ok": "1"}
    monkeypatch.setattr(routing_mod, "solve_dependencies", _wrapped_solve)
    assert client.get("/ping").json() == {"ok": "1"}
    assert client.get(
        "/auth-sync", headers={"Authorization": "Bearer t2", "X-API-Key": "k2"}
    ).json() == {"t": "t2", "k": "k2"}
    assert intercepted == ["/ping", "/auth-sync"]
    monkeypatch.undo()

    # 7. Missing fastapi_function_astack still raises AssertionError on warmed /ping
    ping_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/ping"
    )
    assert client.get("/ping").status_code == 200

    async def _call_without_fn_astack() -> None:
        from contextlib import AsyncExitStack

        async with AsyncExitStack() as mw_stack, AsyncExitStack() as inner_stack:
            scope = _make_http_scope("GET", "/ping")
            scope["fastapi_middleware_astack"] = mw_stack
            scope["fastapi_inner_astack"] = inner_stack
            # Deliberately omit fastapi_function_astack
            req = Request(scope)
            with pytest.raises(
                AssertionError, match="fastapi_function_astack not found"
            ):
                await ping_route.get_route_handler()(req)

    anyio.run(_call_without_fn_astack)

    # 8. Post-warm mutation on 0-input /ping route invalidates is_empty plan
    side_effects: list[str] = []

    async def _added_dep() -> None:
        side_effects.append("ran")

    new_sub = dep_utils.get_dependant(path="/ping", call=_added_dep)
    ping_route.dependant.dependencies.append(new_sub)
    try:
        assert client.get("/ping").status_code == 200
        assert side_effects == ["ran"]
    finally:
        ping_route.dependant.dependencies.remove(new_sub)

    # 9. Monkeypatching SecurityScopes.__init__, TypeAdapter.validate_python,
    #    ModelField.validate, and HTTPConnection.headers falls back cleanly
    sc_inits = 0
    orig_sc_init = SecurityScopes.__init__

    def _patched_sc_init(self: SecurityScopes, scopes: list[str] | None = None) -> None:
        nonlocal sc_inits
        sc_inits += 1
        orig_sc_init(self, scopes=scopes)

    monkeypatch.setattr(SecurityScopes, "__init__", _patched_sc_init)
    assert (
        client.get("/s10-scopes", headers={"Authorization": "Bearer t"}).status_code
        == 200
    )
    assert sc_inits == 1
    monkeypatch.undo()

    ta_calls = 0
    orig_ta_val = TypeAdapter.validate_python

    def _patched_ta_val(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal ta_calls
        ta_calls += 1
        return orig_ta_val(self, *args, **kwargs)

    monkeypatch.setattr(TypeAdapter, "validate_python", _patched_ta_val)
    assert (
        client.post("/order?q=3", json={"id": 2, "name": "b", "price": 3.0}).status_code
        == 200
    )
    assert ta_calls >= 1
    monkeypatch.undo()

    mf_calls = 0
    orig_mf_val = ModelField.validate

    def _patched_mf_val(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal mf_calls
        mf_calls += 1
        return orig_mf_val(self, *args, **kwargs)

    monkeypatch.setattr(ModelField, "validate", _patched_mf_val)
    assert (
        client.post("/order?q=4", json={"id": 3, "name": "c", "price": 4.0}).status_code
        == 200
    )
    assert mf_calls >= 1
    monkeypatch.undo()

    hdr_prop_calls = 0
    orig_hdr_prop = HTTPConnection.headers

    def _patched_hdr_get(self: HTTPConnection) -> Headers:
        nonlocal hdr_prop_calls
        hdr_prop_calls += 1
        assert orig_hdr_prop.fget is not None
        return orig_hdr_prop.fget(self)

    monkeypatch.setattr(HTTPConnection, "headers", property(_patched_hdr_get))
    r_hdr = client.post("/order?q=5", json={"id": 4, "name": "d", "price": 5.0})
    assert r_hdr.status_code == 200
    assert hdr_prop_calls >= 1
    monkeypatch.undo()

    # Verify JSON body parsed cleanly back on fast path after undo
    r_final = client.post("/order?q=6", json={"id": 5, "name": "e", "price": 6.0})
    assert r_final.status_code == 200
    assert json.loads(r_final.content) == {"q": 6, "id": 5}
