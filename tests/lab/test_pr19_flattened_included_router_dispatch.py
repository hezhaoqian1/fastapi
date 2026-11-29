import gc
import weakref
from typing import Any

from fastapi import APIRouter, FastAPI, Request, WebSocket
from fastapi.routing import (
    _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY,
    _FASTAPI_FORM_LIMITS_KEY,
    _FASTAPI_INCLUDED_ROUTER_KEY,
    _FASTAPI_SCOPE_KEY,
    APIWebSocketRoute,
    _FlattenedIncludedEntry,
    _IncludedRouter,
)
from fastapi.testclient import TestClient
from starlette.responses import JSONResponse
from starlette.routing import Match, Mount


def test_pr19_three_level_nested_router_flattens_static_dynamic_and_preserves_ws() -> (
    None
):
    app = FastAPI()
    r_leaf = APIRouter(prefix="/users")

    @r_leaf.get("/me")
    async def get_me(request: Request) -> dict[str, Any]:
        fa_scope = request.scope.get(_FASTAPI_SCOPE_KEY, {})
        return {
            "route_path": request.scope["route"].path,
            "has_included_router": isinstance(
                fa_scope.get(_FASTAPI_INCLUDED_ROUTER_KEY), _IncludedRouter
            ),
            "eff_path": fa_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY].path,
        }

    @r_leaf.get("/{user_id:int}")
    async def get_user(user_id: int) -> dict[str, int]:
        return {"user_id": user_id}

    @r_leaf.websocket("/ws")
    async def ws_users(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_json({"ok": True})
        await ws.close()

    r_mid = APIRouter(prefix="/core")
    r_mid.include_router(r_leaf)

    r_top = APIRouter(prefix="/api/v1")
    r_top.include_router(r_mid)
    app.include_router(r_top)

    client = TestClient(app)

    r1 = client.get("/api/v1/core/users/me")
    assert r1.status_code == 200
    assert r1.json() == {
        "route_path": "/users/me",
        "has_included_router": True,
        "eff_path": "/api/v1/core/users/me",
    }

    r2 = client.get("/api/v1/core/users/42")
    assert r2.status_code == 200
    assert r2.json() == {"user_id": 42}

    # Verify dispatch state actually flattened 3-level static & dynamic routes
    state = app.router._app_dispatch_state
    assert state is not None
    assert state.has_flattened_included is True
    assert "/api/v1/core/users/me" in state.static_http_routes
    _, target, _, built_regex = state.static_http_routes["/api/v1/core/users/me"][0]
    assert built_regex is None
    assert isinstance(target, _FlattenedIncludedEntry)

    # WebSocket route inside flattened HTTP router still works seamlessly
    with client.websocket_connect("/api/v1/core/users/ws") as ws:
        assert ws.receive_json() == {"ok": True}


def test_pr19_nested_form_limits_cascade_preserved() -> None:
    app = FastAPI()
    r_leaf = APIRouter(prefix="/upload", form_limits={"max_fields": 20})

    @r_leaf.get("/limits")
    async def read_limits(request: Request) -> dict[str, Any]:
        return dict(
            request.scope.get(_FASTAPI_SCOPE_KEY, {}).get(_FASTAPI_FORM_LIMITS_KEY, {})
        )

    r_mid = APIRouter(prefix="/files", form_limits={"max_files": 5, "max_fields": 100})
    r_mid.include_router(r_leaf)

    r_top = APIRouter(prefix="/v1", form_limits={"max_part_size": 4096})
    r_top.include_router(r_mid)
    app.include_router(r_top)

    client = TestClient(app)
    r = client.get("/v1/files/upload/limits")
    assert r.status_code == 200
    assert r.json() == {
        "max_part_size": 4096,
        "max_files": 5,
        "max_fields": 20,
    }


def test_pr19_interleaved_priority_and_405_exactness() -> None:
    app = FastAPI()

    r1 = APIRouter(prefix="/items")

    @r1.post("/{item_id}")
    async def create_item(item_id: str) -> dict[str, str]:
        return {"source": "r1_post_dyn", "id": item_id}

    @r1.get("/special")
    async def get_special_r1() -> dict[str, str]:
        return {"source": "r1_get_special"}

    r2 = APIRouter(prefix="/items")

    @r2.delete("/special")
    async def del_special_r2() -> dict[str, str]:
        return {"source": "r2_del_special"}

    app.include_router(r1)

    @app.get("/items/top")
    async def get_top() -> dict[str, str]:
        return {"source": "top_get"}

    app.include_router(r2)

    client = TestClient(app)

    # Full match on static route declared AFTER dynamic POST route (different method)
    assert client.get("/items/special").json() == {"source": "r1_get_special"}
    # Dynamic POST matches /items/special when method is POST
    assert client.post("/items/special").json() == {
        "source": "r1_post_dyn",
        "id": "special",
    }
    # Full match on r2 DELETE despite earlier r1 partial matches
    assert client.delete("/items/special").json() == {"source": "r2_del_special"}
    # Top-level static route interleaved between r1 and r2
    assert client.get("/items/top").json() == {"source": "top_get"}
    # 405 on PUT /items/special picks earliest partial (r1 POST /{item_id})
    r405 = client.put("/items/special")
    assert r405.status_code == 405


def test_pr19_post_warmup_mutations_invalidate_flattened_dispatch(
    monkeypatch: Any,
) -> None:
    app = FastAPI()
    r_sub = APIRouter(prefix="/sub")

    @r_sub.get("/a")
    async def ep_a() -> dict[str, str]:
        return {"v": "a"}

    app.include_router(r_sub)
    client = TestClient(app)

    # Warm flattened dispatch state
    assert client.get("/sub/a").json() == {"v": "a"}
    assert app.router._app_dispatch_state is not None
    assert app.router._app_dispatch_state.has_flattened_included is True

    # 1. Adding a route to nested sub-router after warmup takes effect immediately
    @r_sub.get("/b")
    async def ep_b() -> dict[str, str]:
        return {"v": "b"}

    assert client.get("/sub/b").json() == {"v": "b"}

    # 2. Setting custom handle on sub-router after warmup bypasses flattening
    custom_called = False

    async def custom_handle(scope: Any, receive: Any, send: Any) -> None:
        nonlocal custom_called
        custom_called = True
        resp = JSONResponse({"v": "custom-handle"})
        await resp(scope, receive, send)

    monkeypatch.setattr(r_sub, "handle", custom_handle)
    r_custom = client.get("/sub/a")
    assert r_custom.status_code == 200
    assert r_custom.json() == {"v": "custom-handle"}
    assert custom_called is True

    # 3. Removing the instance override via delattr restores normal flattening
    del r_sub.handle
    assert client.get("/sub/a").json() == {"v": "a"}
    assert app.router._app_dispatch_state is not None
    assert app.router._app_dispatch_state.has_flattened_included is True


def test_pr19_mount_router_fallback_and_sibling_flattening() -> None:
    app = FastAPI()

    async def mounted_app(scope: Any, receive: Any, send: Any) -> None:
        resp = JSONResponse({"mounted": scope["path"]})
        await resp(scope, receive, send)

    r_with_mount = APIRouter()
    r_with_mount.routes.append(Mount("/sub", app=mounted_app))

    r_pure = APIRouter(prefix="/pure")

    @r_pure.get("/ok")
    async def pure_ok() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(r_with_mount, prefix="/m")
    app.include_router(r_pure)

    client = TestClient(app)
    assert client.get("/m/sub/hello").json() == {"mounted": "/m/sub/hello"}
    assert client.get("/pure/ok").json() == {"ok": True}

    state = app.router._app_dispatch_state
    assert state is not None
    assert state.has_flattened_included is True
    assert "/pure/ok" in state.static_http_routes


def test_pr19_ws_matches_monkeypatch_and_dynamic_app_gc(monkeypatch: Any) -> None:
    app = FastAPI()
    r_sub = APIRouter(prefix="/ws-mut")

    @r_sub.get("/http")
    async def ep_http() -> dict[str, str]:
        return {"ok": "http"}

    @r_sub.websocket("/sock")
    async def ep_sock(ws: WebSocket) -> None:
        await ws.accept()
        await ws.close()

    app.include_router(r_sub)
    client = TestClient(app)
    assert client.get("/ws-mut/http").json() == {"ok": "http"}

    # Class-level monkeypatching of APIWebSocketRoute.matches bypasses flattened HTTP dispatch
    orig_ws_matches = APIWebSocketRoute.matches
    seen_http = False

    def spy_ws_matches(self: APIWebSocketRoute, scope: Any) -> tuple[Match, Any]:
        nonlocal seen_http
        if scope["type"] == "http":
            seen_http = True
        return orig_ws_matches(self, scope)

    monkeypatch.setattr(APIWebSocketRoute, "matches", spy_ws_matches)
    assert client.get("/ws-mut/nonexistent").status_code == 404
    assert seen_http is True
    monkeypatch.undo()

    # Zero F-MEM-1 memory pinning across 50 dynamically created 3-level apps
    app_refs: list[weakref.ref[FastAPI]] = []
    for i in range(50):
        sub_app = FastAPI()
        rl = APIRouter(prefix="/l")

        @rl.get(f"/x{i}")
        async def _ep(v: int = i) -> dict[str, int]:
            return {"v": v}

        rm = APIRouter(prefix="/m")
        rm.include_router(rl)
        sub_app.include_router(rm, prefix="/t")
        with TestClient(sub_app) as c:
            assert c.get(f"/t/m/l/x{i}").json() == {"v": i}
        app_refs.append(weakref.ref(sub_app))

    del sub_app, rl, rm, _ep, c
    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0


def test_pr19b_dynamic_prefix_group_compaction_and_starlette_ws_symmetry(
    monkeypatch: Any,
) -> None:
    from fastapi.routing import _TOP_LEVEL_FLATTENED_PREFIX_GROUP
    from starlette import routing as starlette_routing

    app = FastAPI()
    r_alpha = APIRouter(prefix="/alpha")

    @r_alpha.get("/a/{x}")
    async def a1(x: str) -> dict[str, str]:
        return {"hit": "a1", "x": x}

    @r_alpha.get("/a/static")
    async def a_static() -> dict[str, str]:
        return {"hit": "a_static"}

    @r_alpha.post("/b/{y}")
    async def a2(y: str) -> dict[str, str]:
        return {"hit": "a2", "y": y}

    r_beta = APIRouter(prefix="/beta")

    @r_beta.get("/p/{id:int}")
    async def b1(id: int) -> dict[str, Any]:
        return {"hit": "b1", "id": id}

    @r_beta.delete("/q/{id:int}")
    async def b2(id: int) -> dict[str, Any]:
        return {"hit": "b2", "id": id}

    @r_beta.websocket("/ws")
    async def b_ws(ws: WebSocket) -> None:
        await ws.accept()
        await ws.close()

    r_top = APIRouter(prefix="/api")
    r_top.include_router(r_alpha)
    r_top.include_router(r_beta)
    app.include_router(r_top)

    client = TestClient(app)

    # Dynamic route declared before static /api/alpha/a/static MUST shadow it
    assert client.get("/api/alpha/a/static").json() == {"hit": "a1", "x": "static"}
    assert client.post("/api/alpha/b/ok").json() == {"hit": "a2", "y": "ok"}
    assert client.get("/api/beta/p/7").json() == {"hit": "b1", "id": 7}
    assert client.delete("/api/beta/q/9").json() == {"hit": "b2", "id": 9}
    assert client.put("/api/beta/p/7").status_code == 405

    state = app.router._app_dispatch_state
    assert state is not None
    assert state.has_flattened_included is True
    group_prefixes = [
        prefix
        for (_, _, kind, prefix, _, _) in state.dynamic_candidates
        if kind == _TOP_LEVEL_FLATTENED_PREFIX_GROUP
    ]
    assert group_prefixes == ["/api/alpha/", "/api/beta/"]

    # Symmetry: monkeypatching starlette.routing.WebSocketRoute.matches bypasses flattening
    orig_base_ws_matches = starlette_routing.WebSocketRoute.matches
    base_ws_seen_http = False

    def spy_base_ws(
        self: starlette_routing.WebSocketRoute, scope: Any
    ) -> tuple[Match, Any]:
        nonlocal base_ws_seen_http
        if scope["type"] == "http":
            base_ws_seen_http = True
        return orig_base_ws_matches(self, scope)

    monkeypatch.setattr(starlette_routing.WebSocketRoute, "matches", spy_base_ws)
    assert client.get("/api/beta/missing").status_code == 404
    assert base_ws_seen_http is True
    monkeypatch.undo()
