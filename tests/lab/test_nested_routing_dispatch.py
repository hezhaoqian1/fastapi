"""Hardening & correctness invariants for nested `_IncludedRouter` dispatch (PR #5).

Locks routing semantics across multi-level `include_router` trees:
- exact first-match priority order (static, parameterized, convertors, siblings)
- `Match.PARTIAL` (405 Method Not Allowed) & exact `Allow` header semantics
- `redirect_slashes=True/False` on static & parameterized nested prefixes
- post-startup dynamic route mutation (official APIs & direct `.routes` list mutation)
- custom `APIRoute` and `APIRouter` subclasses overriding `matches()` & `handle()`
- intermediate `form_limits`, `max_body_size`, and `strict_content_type` inheritance
- mixed route types (`APIRoute`, Starlette `Route`, `APIWebSocketRoute`, `WebSocketRoute`,
  `Mount`, `Mount("/")` with non-empty prefix, `Host`) + `url_path_for`
- concurrent async multi-prefix reuse of the same `APIRouter` with zero scope leakage
"""

import copy
from typing import Annotated, Any

import anyio
import httpx
import pytest
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    File,
    Form,
    Request,
    UploadFile,
    WebSocket,
)
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel
from starlette.routing import Host, Match, Mount, Route, WebSocketRoute
from starlette.types import Message, Receive, Scope, Send

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31


class EchoBody(BaseModel):
    name: str


class SizeBody(BaseModel):
    v: str


class SubmitBody(BaseModel):
    label: str
    seq: int


# ---------------------------------------------------------------------------
# 1. Exact first-match priority order across 3-level nested routers
# ---------------------------------------------------------------------------


def test_nested_first_match_priority_order_static_vs_parameterized() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")
    leaf = APIRouter()

    # Static BEFORE parameterized: /users/me must win over /users/{user_id}
    @leaf.get("/users/me")
    def read_current_user() -> dict[str, str]:
        return {"matched": "static-me"}

    @leaf.get("/users/{user_id}")
    def read_user(user_id: str) -> dict[str, str]:
        return {"matched": "param-user", "user_id": user_id}

    # Parameterized BEFORE static: /orders/{order_id} MUST capture "special"
    @leaf.get("/orders/{order_id}")
    def read_order(order_id: str) -> dict[str, str]:
        return {"matched": "param-order", "order_id": order_id}

    @leaf.get("/orders/special")
    def read_special_order() -> dict[str, str]:
        return {"matched": "static-special"}

    # Typed convertors: :int before :str, and static before :path catch-all
    @leaf.get("/typed/{item_id:int}")
    def read_int_item(item_id: int) -> dict[str, Any]:
        return {"matched": "int", "item_id": item_id}

    @leaf.get("/typed/{item_id:str}")
    def read_str_item(item_id: str) -> dict[str, Any]:
        return {"matched": "str", "item_id": item_id}

    @leaf.get("/files/manifest")
    def read_manifest() -> dict[str, str]:
        return {"matched": "static-manifest"}

    @leaf.get("/files/{file_path:path}")
    def read_file_path(file_path: str) -> dict[str, str]:
        return {"matched": "path-catchall", "file_path": file_path}

    mid.include_router(leaf)

    # Cross-sibling priority: param sibling BEFORE static sibling
    sibling_param_first = APIRouter()

    @sibling_param_first.get("/cross-a/{resource}/{item_id}")
    def cross_a_param(resource: str, item_id: str) -> dict[str, str]:
        return {"matched": "sibling-param", "resource": resource, "item_id": item_id}

    sibling_static_second = APIRouter()

    @sibling_static_second.get("/cross-a/reports/summary")
    def cross_a_static() -> dict[str, str]:
        return {"matched": "sibling-static"}

    mid.include_router(sibling_param_first)
    mid.include_router(sibling_static_second)

    # Reverse cross-sibling priority: static sibling BEFORE param sibling
    sibling_static_first = APIRouter()

    @sibling_static_first.get("/cross-b/reports/summary")
    def cross_b_static() -> dict[str, str]:
        return {"matched": "sibling-static"}

    sibling_param_second = APIRouter()

    @sibling_param_second.get("/cross-b/{resource}/{item_id}")
    def cross_b_param(resource: str, item_id: str) -> dict[str, str]:
        return {"matched": "sibling-param", "resource": resource, "item_id": item_id}

    mid.include_router(sibling_static_first)
    mid.include_router(sibling_param_second)

    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    assert client.get("/api/v1/users/me").json() == {"matched": "static-me"}
    assert client.get("/api/v1/users/alice").json() == {
        "matched": "param-user",
        "user_id": "alice",
    }

    assert client.get("/api/v1/orders/special").json() == {
        "matched": "param-order",
        "order_id": "special",
    }
    assert client.get("/api/v1/orders/42").json() == {
        "matched": "param-order",
        "order_id": "42",
    }

    assert client.get("/api/v1/typed/42").json() == {"matched": "int", "item_id": 42}
    assert client.get("/api/v1/typed/abc").json() == {
        "matched": "str",
        "item_id": "abc",
    }

    assert client.get("/api/v1/files/manifest").json() == {"matched": "static-manifest"}
    assert client.get("/api/v1/files/a/b/c.txt").json() == {
        "matched": "path-catchall",
        "file_path": "a/b/c.txt",
    }

    assert client.get("/api/v1/cross-a/reports/summary").json() == {
        "matched": "sibling-param",
        "resource": "reports",
        "item_id": "summary",
    }
    assert client.get("/api/v1/cross-b/reports/summary").json() == {
        "matched": "sibling-static"
    }
    assert client.get("/api/v1/cross-b/reports/detail").json() == {
        "matched": "sibling-param",
        "resource": "reports",
        "item_id": "detail",
    }


# ---------------------------------------------------------------------------
# 2. Match.PARTIAL (405 Method Not Allowed) & exact Allow header across siblings
# ---------------------------------------------------------------------------


def test_nested_partial_match_405_and_allow_header_across_sibling_routers() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")

    sub_a = APIRouter()
    sub_b = APIRouter()

    @sub_a.get("/shared")
    def get_shared() -> dict[str, str]:
        return {"router": "sub_a", "method": "GET"}

    @sub_a.get("/items/{item_id}")
    def get_item(item_id: str) -> dict[str, str]:
        return {"router": "sub_a", "item_id": item_id}

    @sub_b.post("/shared")
    def post_shared() -> dict[str, str]:
        return {"router": "sub_b", "method": "POST"}

    @sub_b.post("/items/create")
    def post_item_create() -> dict[str, str]:
        return {"router": "sub_b", "action": "create"}

    @sub_b.api_route("/multi", methods=["PUT", "PATCH"])
    def multi_method() -> dict[str, str]:
        return {"router": "sub_b", "route": "multi"}

    @sub_b.api_route("/get-and-head", methods=["GET", "HEAD"])
    def get_and_head() -> dict[str, str]:
        return {"ok": "yes"}

    def starlette_get(_request: Request) -> JSONResponse:
        return JSONResponse({"kind": "starlette-route"})

    sub_b.add_route("/starlette-get", starlette_get, methods=["GET"])

    mid.include_router(sub_a)
    mid.include_router(sub_b)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # Full matches across sibling routers on identical path
    r_get = client.get("/api/v1/shared")
    assert r_get.status_code == 200
    assert r_get.json() == {"router": "sub_a", "method": "GET"}

    r_post = client.post("/api/v1/shared")
    assert r_post.status_code == 200
    assert r_post.json() == {"router": "sub_b", "method": "POST"}

    # DELETE hits Match.PARTIAL on sub_a first (Allow reflects first partial route)
    r_del = client.delete("/api/v1/shared")
    assert r_del.status_code == 405
    assert r_del.headers["allow"] == "GET"

    # FastAPI APIRoute(methods=["GET"]) does NOT auto-register HEAD (upstream behavior)
    r_head_api = client.head("/api/v1/shared")
    assert r_head_api.status_code == 405
    assert r_head_api.headers["allow"] == "GET"

    # Explicit GET+HEAD APIRoute serves HEAD and reports both in Allow on 405
    r_head_explicit = client.head("/api/v1/get-and-head")
    assert r_head_explicit.status_code == 200
    r_put_explicit = client.put("/api/v1/get-and-head")
    assert r_put_explicit.status_code == 405
    assert {m.strip() for m in r_put_explicit.headers["allow"].split(",")} == {
        "GET",
        "HEAD",
    }

    # Starlette Route(methods=["GET"]) auto-adds HEAD
    r_head_starlette = client.head("/api/v1/starlette-get")
    assert r_head_starlette.status_code == 200
    r_del_starlette = client.delete("/api/v1/starlette-get")
    assert r_del_starlette.status_code == 405
    assert {m.strip() for m in r_del_starlette.headers["allow"].split(",")} == {
        "GET",
        "HEAD",
    }

    # Multi-method APIRoute 405 Allow set
    r_del_multi = client.delete("/api/v1/multi")
    assert r_del_multi.status_code == 405
    assert {m.strip() for m in r_del_multi.headers["allow"].split(",")} == {
        "PUT",
        "PATCH",
    }

    # Parameterized Match.PARTIAL in sub_a must NOT short-circuit sub_b's Match.FULL
    r_item_get = client.get("/api/v1/items/create")
    assert r_item_get.status_code == 200
    assert r_item_get.json() == {"router": "sub_a", "item_id": "create"}

    r_item_post = client.post("/api/v1/items/create")
    assert r_item_post.status_code == 200
    assert r_item_post.json() == {"router": "sub_b", "action": "create"}

    r_item_put = client.put("/api/v1/items/create")
    assert r_item_put.status_code == 405
    assert r_item_put.headers["allow"] == "GET"


# ---------------------------------------------------------------------------
# 3. redirect_slashes=True and redirect_slashes=False across 3-level prefixes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("redirect_slashes", [True, False])
def test_nested_redirect_slashes_true_and_false_static_and_parameterized(
    redirect_slashes: bool,
) -> None:
    app = FastAPI(redirect_slashes=redirect_slashes)

    # Static 3-level chain
    api_router = APIRouter(prefix="/api")
    v1_router = APIRouter(prefix="/v1")
    items_router = APIRouter()

    @items_router.get("/items")
    def list_items(page: int = 1) -> dict[str, Any]:
        return {"route": "no-slash", "page": page}

    @items_router.get("/trailing/")
    def list_trailing(q: str = "") -> dict[str, Any]:
        return {"route": "with-slash", "q": q}

    @items_router.post("/only-post")
    def only_post() -> dict[str, str]:
        return {"route": "only-post"}

    v1_router.include_router(items_router)
    api_router.include_router(v1_router)
    app.include_router(api_router)

    # Parameterized 3-level chain
    org_outer = APIRouter(prefix="/orgs/{org_id}")
    org_mid = APIRouter(prefix="/v1")
    org_leaf = APIRouter()

    @org_leaf.get("/items")
    def org_items(org_id: str) -> dict[str, str]:
        return {"org_id": org_id, "route": "org-no-slash"}

    @org_leaf.get("/items/{item_id}/")
    def org_item_detail(org_id: str, item_id: int) -> dict[str, Any]:
        return {"org_id": org_id, "item_id": item_id, "route": "org-with-slash"}

    org_mid.include_router(org_leaf)
    org_outer.include_router(org_mid)
    app.include_router(org_outer)

    client = TestClient(app)

    # Exact-slash matches always return 200
    assert client.get("/api/v1/items?page=3", follow_redirects=False).json() == {
        "route": "no-slash",
        "page": 3,
    }
    assert client.get("/api/v1/trailing/?q=hi", follow_redirects=False).json() == {
        "route": "with-slash",
        "q": "hi",
    }
    assert client.get("/orgs/acme/v1/items", follow_redirects=False).json() == {
        "org_id": "acme",
        "route": "org-no-slash",
    }
    assert client.get("/orgs/acme/v1/items/7/", follow_redirects=False).json() == {
        "org_id": "acme",
        "item_id": 7,
        "route": "org-with-slash",
    }

    r_static_extra = client.get("/api/v1/items/?page=2", follow_redirects=False)
    r_static_missing = client.get("/api/v1/trailing?q=abc", follow_redirects=False)
    r_param_extra = client.get("/orgs/acme/v1/items/", follow_redirects=False)
    r_param_missing = client.get("/orgs/acme/v1/items/99", follow_redirects=False)
    r_post_only_extra = client.get("/api/v1/only-post/", follow_redirects=False)

    if redirect_slashes:
        assert r_static_extra.status_code == 307
        assert r_static_extra.headers["location"].endswith("/api/v1/items?page=2")
        assert client.get("/api/v1/items/?page=2", follow_redirects=True).json() == {
            "route": "no-slash",
            "page": 2,
        }

        assert r_static_missing.status_code == 307
        assert r_static_missing.headers["location"].endswith("/api/v1/trailing/?q=abc")
        assert client.get("/api/v1/trailing?q=abc", follow_redirects=True).json() == {
            "route": "with-slash",
            "q": "abc",
        }

        assert r_param_extra.status_code == 307
        assert r_param_extra.headers["location"].endswith("/orgs/acme/v1/items")
        assert client.get("/orgs/acme/v1/items/", follow_redirects=True).json() == {
            "org_id": "acme",
            "route": "org-no-slash",
        }

        assert r_param_missing.status_code == 307
        assert r_param_missing.headers["location"].endswith("/orgs/acme/v1/items/99/")
        assert client.get("/orgs/acme/v1/items/99", follow_redirects=True).json() == {
            "org_id": "acme",
            "item_id": 99,
            "route": "org-with-slash",
        }

        # Redirect matches even on Match.PARTIAL, then target returns 405
        assert r_post_only_extra.status_code == 307
        assert r_post_only_extra.headers["location"].endswith("/api/v1/only-post")
        r_post_followed = client.get("/api/v1/only-post/", follow_redirects=True)
        assert r_post_followed.status_code == 405
        assert r_post_followed.headers["allow"] == "POST"
    else:
        assert r_static_extra.status_code == 404
        assert r_static_missing.status_code == 404
        assert r_param_extra.status_code == 404
        assert r_param_missing.status_code == 404
        assert r_post_only_extra.status_code == 404


# ---------------------------------------------------------------------------
# 4. Post-startup dynamic route mutation (official methods & direct .routes)
# ---------------------------------------------------------------------------


def test_post_startup_dynamic_route_mutation_via_router_methods() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")
    leaf = APIRouter(prefix="/leaf")

    @leaf.get("/existing")
    def existing() -> dict[str, str]:
        return {"route": "existing"}

    mid.include_router(leaf)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # Warm dispatch caches across all 3 levels
    assert client.get("/api/v1/leaf/existing").json() == {"route": "existing"}
    assert client.get("/api/v1/leaf/added").status_code == 404
    assert client.get("/api/v1/leaf/late/hello").status_code == 404
    assert client.get("/api/v1/leaf/starlette-added").status_code == 404

    # 1) Dynamic add_api_route on depth-3 leaf
    def dynamically_added() -> dict[str, str]:
        return {"route": "added"}

    leaf.add_api_route("/added", dynamically_added, methods=["GET"])
    assert client.get("/api/v1/leaf/added").status_code == 200
    assert client.get("/api/v1/leaf/added").json() == {"route": "added"}

    # 2) Dynamic include_router on depth-3 leaf (creating depth-4 branch)
    late_sub = APIRouter()

    @late_sub.get("/hello")
    def late_hello() -> dict[str, str]:
        return {"route": "late-hello"}

    leaf.include_router(late_sub, prefix="/late")
    assert client.get("/api/v1/leaf/late/hello").status_code == 200
    assert client.get("/api/v1/leaf/late/hello").json() == {"route": "late-hello"}

    # 3) Further depth-4 mutation on late_sub after depth-4 cache is warm
    def deeper_added() -> dict[str, str]:
        return {"route": "depth-4-added"}

    late_sub.add_api_route("/deeper", deeper_added, methods=["GET"])
    assert client.get("/api/v1/leaf/late/deeper").status_code == 200
    assert client.get("/api/v1/leaf/late/deeper").json() == {"route": "depth-4-added"}

    # 4) Dynamic Starlette add_route (Router.add_route does not prepend self.prefix)
    # & APIWebSocketRoute on depth-3 leaf
    def starlette_added(_request: Request) -> PlainTextResponse:
        return PlainTextResponse("starlette-dynamic")

    leaf.add_route(leaf.prefix + "/starlette-added", starlette_added, methods=["GET"])
    r_starlette = client.get("/api/v1/leaf/starlette-added")
    assert r_starlette.status_code == 200
    assert r_starlette.text == "starlette-dynamic"

    async def ws_added(websocket: WebSocket) -> None:
        await websocket.accept()
        msg = await websocket.receive_text()
        await websocket.send_text(f"echo:{msg}")
        await websocket.close()

    leaf.add_api_websocket_route("/ws-added", ws_added)
    with client.websocket_connect("/api/v1/leaf/ws-added") as ws:
        ws.send_text("ping")
        assert ws.receive_text() == "echo:ping"


def test_post_startup_direct_routes_list_mutation_and_mount_invalidation() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")
    leaf = APIRouter(prefix="/leaf")

    @leaf.get("/base")
    def base_endpoint() -> dict[str, str]:
        return {"route": "base"}

    mid.include_router(leaf)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # Warm all _IncludedRouter caches BEFORE mutating .routes directly
    assert client.get("/api/v1/leaf/base").status_code == 200
    assert client.get("/api/v1/leaf/appended").status_code == 404
    assert client.get("/api/v1/leaf/late-mount/ping").status_code == 404

    # 1) Direct leaf.routes.append(APIRoute(...)) bypassing _mark_routes_changed()
    def appended_endpoint() -> dict[str, str]:
        return {"route": "direct-append"}

    leaf.routes.append(
        APIRoute("/leaf/appended", endpoint=appended_endpoint, methods=["GET"])
    )
    r_appended = client.get("/api/v1/leaf/appended")
    assert r_appended.status_code == 200
    assert r_appended.json() == {"route": "direct-append"}

    # 2) Direct leaf.routes.pop() immediately removes route (must return 404!)
    leaf.routes.pop()
    assert client.get("/api/v1/leaf/appended").status_code == 404
    assert client.get("/api/v1/leaf/base").status_code == 200

    # 3) Direct mid.routes.insert(0, ...) & del mid.routes[0] (priority override + removal)
    def shadow_base() -> dict[str, str]:
        return {"route": "mid-shadow"}

    mid.routes.insert(
        0, APIRoute("/v1/leaf/base", endpoint=shadow_base, methods=["GET"])
    )
    r_shadow = client.get("/api/v1/leaf/base")
    assert r_shadow.status_code == 200
    assert r_shadow.json() == {"route": "mid-shadow"}

    del mid.routes[0]
    r_restored = client.get("/api/v1/leaf/base")
    assert r_restored.status_code == 200
    assert r_restored.json() == {"route": "base"}

    # 4) Direct leaf.mount(...) post-warmup
    late_sub_app = FastAPI()

    @late_sub_app.get("/ping")
    def late_mount_ping() -> dict[str, str]:
        return {"mounted": "late"}

    leaf.mount("/leaf/late-mount", late_sub_app, name="late_mount")
    r_mount = client.get("/api/v1/leaf/late-mount/ping")
    assert r_mount.status_code == 200
    assert r_mount.json() == {"mounted": "late"}


# ---------------------------------------------------------------------------
# 5. Custom APIRoute & APIRouter subclasses overriding matches() AND handle()
# ---------------------------------------------------------------------------


def test_custom_api_route_subclass_overrides_matches_and_handle_nested() -> None:
    handle_invocations: list[str] = []

    class BetaHeaderRoute(APIRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] != "http":
                return Match.NONE, {}
            has_beta = any(
                key.lower() == b"x-route-variant" and val == b"beta"
                for key, val in scope.get("headers", [])
            )
            if not has_beta:
                return Match.NONE, {}
            match, child_scope = super().matches(scope)
            if match != Match.NONE:
                fastapi_child = dict(child_scope.get("fastapi", {}))
                fastapi_child["variant_matched"] = "beta"
                child_scope["fastapi"] = fastapi_child
            return match, child_scope

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            handle_invocations.append(scope["method"])

            async def wrapped_send(message: Message) -> None:
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    headers.append((b"x-custom-route-handle", b"beta-route"))
                    updated: dict[str, Any] = dict(message)
                    updated["headers"] = headers
                    await send(updated)
                    return
                await send(message)

            await super().handle(scope, receive, wrapped_send)

    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")
    leaf = APIRouter()

    def beta_feature(request: Request) -> dict[str, Any]:
        return {
            "variant": "beta",
            "scope_flag": request.scope["fastapi"].get("variant_matched"),
        }

    def stable_feature(request: Request) -> dict[str, Any]:
        return {
            "variant": "stable",
            "scope_flag": request.scope.get("fastapi", {}).get("variant_matched"),
        }

    leaf.add_api_route(
        "/feature",
        beta_feature,
        methods=["GET"],
        route_class_override=BetaHeaderRoute,
    )
    leaf.add_api_route("/feature", stable_feature, methods=["GET"])

    mid.include_router(leaf)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # Without beta header -> BetaHeaderRoute.matches() returns Match.NONE -> falls through
    r_stable = client.get("/api/v1/feature")
    assert r_stable.status_code == 200
    assert r_stable.json() == {"variant": "stable", "scope_flag": None}
    assert "x-custom-route-handle" not in r_stable.headers
    assert handle_invocations == []

    # With wrong header value -> still falls through
    r_other = client.get("/api/v1/feature", headers={"X-Route-Variant": "canary"})
    assert r_other.status_code == 200
    assert r_other.json() == {"variant": "stable", "scope_flag": None}
    assert handle_invocations == []

    # With beta header -> hits custom matches() AND custom handle()
    r_beta = client.get("/api/v1/feature", headers={"X-Route-Variant": "beta"})
    assert r_beta.status_code == 200
    assert r_beta.json() == {"variant": "beta", "scope_flag": "beta"}
    assert r_beta.headers["x-custom-route-handle"] == "beta-route"
    assert handle_invocations == ["GET"]

    # Wrong method with beta header -> Match.PARTIAL routed through custom handle()
    # (Route.handle raises HTTPException(405) before calling wrapped_send)
    r_405 = client.post("/api/v1/feature", headers={"X-Route-Variant": "beta"})
    assert r_405.status_code == 405
    assert r_405.headers["allow"] == "GET"
    assert handle_invocations == ["GET", "POST"]


def test_custom_api_router_subclass_overrides_matches_and_handle_nested() -> None:
    class HeaderGatedRouter(APIRouter):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.match_calls = 0
            self.handle_calls = 0

        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            self.match_calls += 1
            if scope["type"] != "http":
                return Match.NONE, {}
            has_gate = any(
                key.lower() == b"x-router-gate" and val == b"open"
                for key, val in scope.get("headers", [])
            )
            if not has_gate:
                return Match.NONE, {}
            return super().matches(scope)

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            self.handle_calls += 1

            async def wrapped_send(message: Message) -> None:
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    headers.append((b"x-custom-router-handle", b"gated"))
                    updated: dict[str, Any] = dict(message)
                    updated["headers"] = headers
                    await send(updated)
                    return
                await send(message)

            await super().handle(scope, receive, wrapped_send)

    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")

    gated_leaf = HeaderGatedRouter()

    @gated_leaf.get("/gate-check")
    def gated_endpoint() -> dict[str, str]:
        return {"source": "gated-router"}

    fallback_leaf = APIRouter()

    @fallback_leaf.get("/gate-check")
    def fallback_endpoint() -> dict[str, str]:
        return {"source": "fallback-router"}

    mid.include_router(gated_leaf)
    mid.include_router(fallback_leaf)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    r_closed = client.get("/api/v1/gate-check")
    assert r_closed.status_code == 200
    assert r_closed.json() == {"source": "fallback-router"}
    assert "x-custom-router-handle" not in r_closed.headers
    assert gated_leaf.match_calls >= 1
    assert gated_leaf.handle_calls == 0

    r_open = client.get("/api/v1/gate-check", headers={"X-Router-Gate": "open"})
    assert r_open.status_code == 200
    assert r_open.json() == {"source": "gated-router"}
    assert r_open.headers["x-custom-router-handle"] == "gated"
    assert gated_leaf.handle_calls == 1


# ---------------------------------------------------------------------------
# 6. Intermediate form_limits, max_body_size, and strict_content_type
# ---------------------------------------------------------------------------


def test_nested_intermediate_form_limits_accumulation_and_override() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/outer", form_limits={"max_fields": 1})
    mid = APIRouter(prefix="/mid", form_limits={"max_part_size": 8})
    leaf = APIRouter(prefix="/leaf")
    leaf_relaxed = APIRouter(prefix="/relaxed", form_limits={"max_fields": 3})

    @leaf.post("/upload")
    async def leaf_upload(
        text: Annotated[str, Form()],
        upload: Annotated[UploadFile | None, File()] = None,
    ) -> dict[str, Any]:
        size = len(await upload.read()) if upload is not None else 0
        return {"text": text, "file_size": size}

    @leaf_relaxed.post("/upload")
    async def relaxed_upload(
        text: Annotated[str, Form()],
        extra: Annotated[str | None, Form()] = None,
    ) -> dict[str, Any]:
        return {"text": text, "extra": extra}

    mid.include_router(leaf)
    mid.include_router(leaf_relaxed)
    outer.include_router(mid)
    app.include_router(outer, form_limits={"max_files": 1})

    client = TestClient(app)

    # Within all 3 ancestor limits (max_files=1, max_fields=1, max_part_size=8) -> 200
    ok_files = [
        ("text", (None, "12345678")),
        ("upload", ("a.bin", b"payload")),
    ]
    r_ok = client.post("/outer/mid/leaf/upload", files=ok_files)
    assert r_ok.status_code == 200
    assert r_ok.json() == {"text": "12345678", "file_size": 7}

    # Violates outer's max_fields=1 -> 400
    two_fields = [
        ("text", (None, "ok")),
        ("extra", (None, "v")),
    ]
    assert client.post("/outer/mid/leaf/upload", files=two_fields).status_code == 400

    # Violates mid's max_part_size=8 (9-byte text field) -> 400
    big_field = [("text", (None, "123456789"))]
    assert client.post("/outer/mid/leaf/upload", files=big_field).status_code == 400

    # Violates app.include_router's max_files=1 (2 files) -> 400
    two_files = [
        ("text", (None, "ok")),
        ("upload", ("a.bin", b"1")),
        ("upload", ("b.bin", b"2")),
    ]
    assert client.post("/outer/mid/leaf/upload", files=two_files).status_code == 400

    # Sibling leaf_relaxed overrides max_fields=3 while STILL inheriting mid's max_part_size=8
    r_relaxed_ok = client.post(
        "/outer/mid/relaxed/upload",
        files=[("text", (None, "12345678")), ("extra", (None, "ok"))],
    )
    assert r_relaxed_ok.status_code == 200
    assert r_relaxed_ok.json() == {"text": "12345678", "extra": "ok"}

    # Exceeds leaf_relaxed's max_fields=3 (4 fields) -> 400
    assert (
        client.post(
            "/outer/mid/relaxed/upload",
            files=[
                ("text", (None, "a")),
                ("extra", (None, "b")),
                ("f3", (None, "c")),
                ("f4", (None, "d")),
            ],
        ).status_code
        == 400
    )

    # Still enforces mid's inherited max_part_size=8 (9-byte text field) -> 400
    assert (
        client.post(
            "/outer/mid/relaxed/upload",
            files=[("text", (None, "123456789"))],
        ).status_code
        == 400
    )


def test_nested_max_body_size_inheritance_and_override() -> None:
    app = FastAPI()
    outer = APIRouter(prefix="/outer")
    mid = APIRouter(prefix="/mid", max_body_size=24)
    leaf = APIRouter(prefix="/leaf")

    @leaf.post("/inherited")
    def inherited_limit(body: SizeBody) -> dict[str, str]:
        return {"v": body.v}

    @leaf.post("/overridden", max_body_size=64)
    def overridden_limit(body: SizeBody) -> dict[str, str]:
        return {"v": body.v}

    async def starlette_raw_body(request: Request) -> JSONResponse:
        raw = await request.body()
        return JSONResponse({"length": len(raw)})

    leaf.add_route(
        leaf.prefix + "/starlette-inherited", starlette_raw_body, methods=["POST"]
    )

    mid.include_router(leaf)
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # 10 bytes <= 24 -> 200
    r_small = client.post(
        "/outer/mid/leaf/inherited",
        content=b'{"v":"ok"}',
        headers={"Content-Type": "application/json"},
    )
    assert r_small.status_code == 200
    assert r_small.json() == {"v": "ok"}

    # 38 bytes > 24 -> 413
    r_big = client.post(
        "/outer/mid/leaf/inherited",
        content=b'{"v":"012345678901234567890123456789"}',
        headers={"Content-Type": "application/json"},
    )
    assert r_big.status_code == 413

    # Non-APIRoute Starlette Route inherits mid's 24-byte limit too
    assert (
        client.post(
            "/outer/mid/leaf/starlette-inherited", content=b"1234567890"
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/outer/mid/leaf/starlette-inherited", content=b"x" * 30
        ).status_code
        == 413
    )

    # Route-level max_body_size=64 overrides mid's 24-byte limit
    r_med = client.post(
        "/outer/mid/leaf/overridden",
        content=b'{"v":"012345678901234567890123456789"}',
        headers={"Content-Type": "application/json"},
    )
    assert r_med.status_code == 200
    assert r_med.json() == {"v": "012345678901234567890123456789"}

    # Exceeding route-level 64 bytes -> 413
    r_huge = client.post(
        "/outer/mid/leaf/overridden",
        content=b'{"v":"' + b"a" * 70 + b'"}',
        headers={"Content-Type": "application/json"},
    )
    assert r_huge.status_code == 413


def test_nested_strict_content_type_inheritance_and_override() -> None:
    app = FastAPI()

    # Branch 1: outer sets strict_content_type=False -> mid -> leaf inherits False;
    # sibling strict_leaf overrides back to True
    relaxed_outer = APIRouter(prefix="/relaxed", strict_content_type=False)
    relaxed_mid = APIRouter(prefix="/mid")
    relaxed_leaf = APIRouter(prefix="/leaf")
    strict_leaf = APIRouter(prefix="/strict", strict_content_type=True)

    @relaxed_leaf.post("/echo")
    def relaxed_echo(body: EchoBody) -> dict[str, str]:
        return {"name": body.name}

    @strict_leaf.post("/echo")
    def strict_echo(body: EchoBody) -> dict[str, str]:
        return {"name": body.name}

    relaxed_mid.include_router(relaxed_leaf)
    relaxed_mid.include_router(strict_leaf)
    relaxed_outer.include_router(relaxed_mid)
    app.include_router(relaxed_outer)

    # Branch 2: all default -> strict_content_type=True
    default_outer = APIRouter(prefix="/default")
    default_mid = APIRouter(prefix="/mid")
    default_leaf = APIRouter(prefix="/leaf")

    @default_leaf.post("/echo")
    def default_echo(body: EchoBody) -> dict[str, str]:
        return {"name": body.name}

    default_mid.include_router(default_leaf)
    default_outer.include_router(default_mid)
    app.include_router(default_outer)

    client = TestClient(app)
    raw_json = b'{"name": "widget"}'

    # Missing Content-Type accepted under strict_content_type=False inheritance
    r_relaxed = client.post("/relaxed/mid/leaf/echo", content=raw_json)
    assert r_relaxed.status_code == 200
    assert r_relaxed.json() == {"name": "widget"}

    # Missing Content-Type rejected when inner router overrides strict_content_type=True
    r_strict = client.post("/relaxed/mid/strict/echo", content=raw_json)
    assert r_strict.status_code == 422

    # Default branch rejects missing Content-Type, accepts explicit application/json
    assert client.post("/default/mid/leaf/echo", content=raw_json).status_code == 422
    r_default_json = client.post(
        "/default/mid/leaf/echo",
        content=raw_json,
        headers={"Content-Type": "application/json"},
    )
    assert r_default_json.status_code == 200
    assert r_default_json.json() == {"name": "widget"}


# ---------------------------------------------------------------------------
# 7. Mixed route types coexisting inside nested routers + url_path_for
# ---------------------------------------------------------------------------


def test_mixed_route_types_coexisting_in_nested_routers() -> None:
    ws_dep_calls: list[str] = []

    def ws_router_dep(room: str) -> str:
        ws_dep_calls.append(room)
        return f"dep:{room}"

    app = FastAPI()
    outer = APIRouter(prefix="/api")
    mid = APIRouter(prefix="/v1")
    leaf = APIRouter()

    # 1) Host route on special.testserver sharing path /api/v1/info with APIRoute
    host_app = FastAPI()

    @host_app.get("/info")
    def host_info() -> dict[str, str]:
        return {"source": "special-host"}

    leaf.routes.append(Host("special.testserver", app=host_app, name="nested_host"))

    # 2) APIRoute on /info (serves default Host: testserver without Host interference)
    @leaf.get("/info", name="nested_api_info")
    def api_info() -> dict[str, str]:
        return {"source": "api-route"}

    # 3) Starlette Route
    def starlette_endpoint(_request: Request) -> PlainTextResponse:
        return PlainTextResponse("from-starlette-route")

    leaf.routes.append(
        Route(
            "/starlette/{slug}",
            endpoint=starlette_endpoint,
            methods=["GET"],
            name="nested_starlette_route",
        )
    )

    # 4) APIWebSocketRoute with router-level dependency
    ws_router = APIRouter(dependencies=[Depends(ws_router_dep)])

    @ws_router.websocket("/ws-api/{room}", name="nested_api_ws")
    async def api_ws_endpoint(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        text = await websocket.receive_text()
        await websocket.send_text(f"api-ws:{room}:{text}")
        await websocket.close()

    # 5) Starlette WebSocketRoute
    async def raw_ws_endpoint(websocket: WebSocket) -> None:
        await websocket.accept()
        room = websocket.path_params["room"]
        text = await websocket.receive_text()
        await websocket.send_text(f"raw-ws:{room}:{text}")
        await websocket.close()

    leaf.routes.append(
        WebSocketRoute("/ws-raw/{room}", endpoint=raw_ws_endpoint, name="nested_raw_ws")
    )

    # 6) Mount("/static", ...)
    static_sub_app = FastAPI()

    @static_sub_app.get("/{asset:path}")
    def serve_asset(asset: str) -> dict[str, str]:
        return {"mounted": "static", "asset": asset}

    leaf.routes.append(Mount("/static", app=static_sub_app, name="nested_static"))

    # 7) Precedence router: APIRoute("/ping") BEFORE Mount("/") under non-empty prefix
    precedence_router = APIRouter()

    @precedence_router.get("/ping", name="precedence_ping")
    def precedence_ping() -> dict[str, str]:
        return {"source": "api-ping"}

    catchall_sub_app = FastAPI()

    @catchall_sub_app.get("/{rest:path}")
    def serve_catchall(rest: str) -> dict[str, str]:
        return {"mounted": "root-mount", "rest": rest}

    precedence_router.routes.append(
        Mount("/", app=catchall_sub_app, name="nested_root_mount")
    )

    mid.include_router(leaf)
    mid.include_router(ws_router)
    mid.include_router(precedence_router, prefix="/fallback")
    outer.include_router(mid)
    app.include_router(outer)

    client = TestClient(app)

    # Host match vs default Host APIRoute on exact same path
    r_host = client.get("/api/v1/info", headers={"Host": "special.testserver"})
    assert r_host.status_code == 200
    assert r_host.json() == {"source": "special-host"}

    r_api = client.get("/api/v1/info")
    assert r_api.status_code == 200
    assert r_api.json() == {"source": "api-route"}

    # Starlette Route
    r_starlette = client.get("/api/v1/starlette/hello")
    assert r_starlette.status_code == 200
    assert r_starlette.text == "from-starlette-route"

    # APIWebSocketRoute + router dependency execution
    with client.websocket_connect("/api/v1/ws-api/lobby") as ws:
        ws.send_text("hi")
        assert ws.receive_text() == "api-ws:lobby:hi"
    assert ws_dep_calls == ["lobby"]

    # Starlette WebSocketRoute
    with client.websocket_connect("/api/v1/ws-raw/ops") as ws:
        ws.send_text("ping")
        assert ws.receive_text() == "raw-ws:ops:ping"

    # Mount("/static", ...)
    r_static = client.get("/api/v1/static/css/site.css")
    assert r_static.status_code == 200
    assert r_static.json() == {"mounted": "static", "asset": "css/site.css"}

    # APIRoute("/ping") before Mount("/") under non-empty prefix /api/v1/fallback
    r_ping = client.get("/api/v1/fallback/ping")
    assert r_ping.status_code == 200
    assert r_ping.json() == {"source": "api-ping"}

    r_root_mount = client.get("/api/v1/fallback/docs/guide")
    assert r_root_mount.status_code == 200
    assert r_root_mount.json() == {"mounted": "root-mount", "rest": "docs/guide"}

    # url_path_for across nested mixed route types
    assert app.url_path_for("nested_api_info") == "/api/v1/info"
    assert app.url_path_for("nested_starlette_route", slug="s1") == (
        "/api/v1/starlette/s1"
    )
    assert app.url_path_for("nested_api_ws", room="r1") == "/api/v1/ws-api/r1"
    assert app.url_path_for("nested_raw_ws", room="r2") == "/api/v1/ws-raw/r2"
    assert app.url_path_for("nested_static", path="js/app.js") == (
        "/api/v1/static/js/app.js"
    )
    assert app.url_path_for("precedence_ping") == "/api/v1/fallback/ping"


# ---------------------------------------------------------------------------
# 8. Same APIRouter mounted under 3 prefixes under concurrent async requests
# ---------------------------------------------------------------------------


def test_same_router_three_prefixes_concurrent_async_scope_isolation() -> None:
    app = FastAPI()

    async def dep_alpha(request: Request) -> None:
        await anyio.sleep(0.001)
        trail: list[str] = getattr(request.state, "dep_trail", [])
        request.state.dep_trail = [*trail, "alpha"]

    async def dep_beta(request: Request, tenant: str) -> None:
        await anyio.sleep(0.001)
        trail: list[str] = getattr(request.state, "dep_trail", [])
        request.state.dep_trail = [*trail, f"beta:{tenant}"]

    async def dep_gamma_outer(request: Request) -> None:
        await anyio.sleep(0.001)
        trail: list[str] = getattr(request.state, "dep_trail", [])
        request.state.dep_trail = [*trail, "gamma-outer"]

    async def dep_gamma_mid(request: Request) -> None:
        trail: list[str] = getattr(request.state, "dep_trail", [])
        request.state.dep_trail = [*trail, "gamma-mid"]

    leaf = APIRouter()

    @leaf.get("/echo/{item_id}")
    async def shared_echo(
        request: Request,
        item_id: int,
        tenant: str = "query-default",
    ) -> dict[str, Any]:
        effective_ctx = request.scope["fastapi"]["effective_route_context"]
        return {
            "item_id": item_id,
            "tenant": tenant,
            "dep_trail": list(request.state.dep_trail),
            "path_params": dict(request.scope["path_params"]),
            "effective_path_format": effective_ctx.path_format,
            "route_is_original": request.scope["route"] is original_echo_route,
        }

    @leaf.post("/submit")
    async def shared_submit(
        request: Request,
        payload: SubmitBody,
    ) -> dict[str, Any]:
        effective_ctx = request.scope["fastapi"]["effective_route_context"]
        return {
            "label": payload.label,
            "seq": payload.seq,
            "dep_trail": list(request.state.dep_trail),
            "effective_path_format": effective_ctx.path_format,
            "route_is_original": request.scope["route"] is original_submit_route,
        }

    original_echo_route = leaf.routes[0]
    original_submit_route = leaf.routes[1]
    assert isinstance(original_echo_route, APIRoute)
    assert isinstance(original_submit_route, APIRoute)

    # Prefix 1 (depth 1): /a
    app.include_router(
        leaf,
        prefix="/a",
        tags=["alpha"],
        dependencies=[Depends(dep_alpha)],
    )

    # Prefix 2 (depth 2): /b/{tenant}
    b_outer = APIRouter(
        prefix="/b/{tenant}",
        tags=["beta"],
        dependencies=[Depends(dep_beta)],
    )
    b_outer.include_router(leaf)
    app.include_router(b_outer)

    # Prefix 3 (depth 3): /c/deep
    c_outer = APIRouter(
        prefix="/c",
        tags=["gamma-outer"],
        dependencies=[Depends(dep_gamma_outer)],
    )
    c_mid = APIRouter(
        prefix="/deep",
        tags=["gamma-mid"],
        dependencies=[Depends(dep_gamma_mid)],
    )
    c_mid.include_router(leaf)
    c_outer.include_router(c_mid)
    app.include_router(c_outer)

    # OpenAPI 3.1 schema check: distinct operationIds, tags, and parameter locations
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    paths = schema["paths"]
    assert "/a/echo/{item_id}" in paths
    assert "/b/{tenant}/echo/{item_id}" in paths
    assert "/c/deep/echo/{item_id}" in paths

    op_a = paths["/a/echo/{item_id}"]["get"]
    op_b = paths["/b/{tenant}/echo/{item_id}"]["get"]
    op_c = paths["/c/deep/echo/{item_id}"]["get"]
    assert len({op_a["operationId"], op_b["operationId"], op_c["operationId"]}) == 3
    assert op_a["tags"] == ["alpha"]
    assert op_b["tags"] == ["beta"]
    assert op_c["tags"] == ["gamma-outer", "gamma-mid"]

    params_a = {p["name"]: p["in"] for p in op_a["parameters"]}
    params_b = {p["name"]: p["in"] for p in op_b["parameters"]}
    params_c = {p["name"]: p["in"] for p in op_c["parameters"]}
    assert params_a == {"item_id": "path", "tenant": "query"}
    assert params_b == {"item_id": "path", "tenant": "path"}
    assert params_c == {"item_id": "path", "tenant": "query"}

    # Concurrent async execution: 12 tasks x 5 iterations = 60 interleaved requests
    errors: list[str] = []

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def worker_alpha(worker_id: int) -> None:
                for step in range(5):
                    item_id = worker_id * 10 + step
                    resp = await client.get(
                        f"/a/echo/{item_id}", params={"tenant": f"qa-{item_id}"}
                    )
                    assert resp.status_code == 200
                    data = resp.json()
                    expected = {
                        "item_id": item_id,
                        "tenant": f"qa-{item_id}",
                        "dep_trail": ["alpha"],
                        "path_params": {"item_id": str(item_id)},
                        "effective_path_format": "/a/echo/{item_id}",
                        "route_is_original": True,
                    }
                    if data != expected:
                        errors.append(f"alpha mismatch: {data} != {expected}")

                    post_resp = await client.post(
                        "/a/submit",
                        json={"label": f"a-{item_id}", "seq": item_id},
                    )
                    assert post_resp.status_code == 200
                    assert post_resp.json() == {
                        "label": f"a-{item_id}",
                        "seq": item_id,
                        "dep_trail": ["alpha"],
                        "effective_path_format": "/a/submit",
                        "route_is_original": True,
                    }

            async def worker_beta(worker_id: int) -> None:
                for step in range(5):
                    item_id = 100 + worker_id * 10 + step
                    tenant = f"org-{worker_id}-{step}"
                    resp = await client.get(f"/b/{tenant}/echo/{item_id}")
                    assert resp.status_code == 200
                    data = resp.json()
                    expected = {
                        "item_id": item_id,
                        "tenant": tenant,
                        "dep_trail": [f"beta:{tenant}"],
                        "path_params": {"tenant": tenant, "item_id": str(item_id)},
                        "effective_path_format": "/b/{tenant}/echo/{item_id}",
                        "route_is_original": True,
                    }
                    if data != expected:
                        errors.append(f"beta mismatch: {data} != {expected}")

                    post_resp = await client.post(
                        f"/b/{tenant}/submit",
                        json={"label": f"b-{item_id}", "seq": item_id},
                    )
                    assert post_resp.status_code == 200
                    assert post_resp.json() == {
                        "label": f"b-{item_id}",
                        "seq": item_id,
                        "dep_trail": [f"beta:{tenant}"],
                        "effective_path_format": "/b/{tenant}/submit",
                        "route_is_original": True,
                    }

            async def worker_gamma(worker_id: int) -> None:
                for step in range(5):
                    item_id = 200 + worker_id * 10 + step
                    resp = await client.get(f"/c/deep/echo/{item_id}")
                    assert resp.status_code == 200
                    data = resp.json()
                    expected = {
                        "item_id": item_id,
                        "tenant": "query-default",
                        "dep_trail": ["gamma-outer", "gamma-mid"],
                        "path_params": {"item_id": str(item_id)},
                        "effective_path_format": "/c/deep/echo/{item_id}",
                        "route_is_original": True,
                    }
                    if data != expected:
                        errors.append(f"gamma mismatch: {data} != {expected}")

                    post_resp = await client.post(
                        "/c/deep/submit",
                        json={"label": f"c-{item_id}", "seq": item_id},
                    )
                    assert post_resp.status_code == 200
                    assert post_resp.json() == {
                        "label": f"c-{item_id}",
                        "seq": item_id,
                        "dep_trail": ["gamma-outer", "gamma-mid"],
                        "effective_path_format": "/c/deep/submit",
                        "route_is_original": True,
                    }

            async with anyio.create_task_group() as tg:
                for worker_id in range(4):
                    tg.start_soon(worker_alpha, worker_id)
                    tg.start_soon(worker_beta, worker_id)
                    tg.start_soon(worker_gamma, worker_id)

    anyio.run(_run, backend="asyncio")
    assert errors == []


def test_custom_router_handle_header_mutation_re_matches_and_hides_match_plan() -> None:
    seen_match_plan_in_handle: list[bool] = []

    class BetaVariantRoute(APIRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] != "http":
                return Match.NONE, {}
            has_beta = any(
                key.lower() == b"x-route-variant" and val == b"beta"
                for key, val in scope.get("headers", [])
            )
            if not has_beta:
                return Match.NONE, {}
            return super().matches(scope)

    class HeaderInjectingRouter(APIRouter):
        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            has_plan = "_match_plan" in scope.get("fastapi", {})
            seen_match_plan_in_handle.append(has_plan)
            assert not has_plan
            scope["headers"] = [
                *scope.get("headers", []),
                (b"x-route-variant", b"beta"),
            ]
            await super().handle(scope, receive, send)

    app = FastAPI()
    outer = APIRouter(prefix="/api")
    custom_router = HeaderInjectingRouter(prefix="/v1")

    def beta_flag(request: Request) -> dict[str, Any]:
        return {
            "variant": "beta",
            "has_match_plan": "_match_plan" in request.scope.get("fastapi", {}),
        }

    def stable_flag(request: Request) -> dict[str, Any]:
        return {
            "variant": "stable",
            "has_match_plan": "_match_plan" in request.scope.get("fastapi", {}),
        }

    custom_router.add_api_route(
        "/flag",
        beta_flag,
        methods=["GET"],
        route_class_override=BetaVariantRoute,
    )
    custom_router.add_api_route("/flag", stable_flag, methods=["GET"])

    outer.include_router(custom_router)
    app.include_router(outer)

    # 1) Custom router handle() mutating scope["headers"] triggers re-match (no stale _match_plan)
    client = TestClient(app)
    resp = client.get("/api/v1/flag")
    assert resp.status_code == 200
    assert resp.json() == {"variant": "beta", "has_match_plan": False}
    assert seen_match_plan_in_handle == [False]

    # 2) Direct matches() on included router with lifespan scope (no "path" key) -> Match.NONE
    lifespan_scope: Scope = {"type": "lifespan"}
    included_outer = app.routes[-1]
    assert included_outer.matches(lifespan_scope) == (Match.NONE, {})
    included_inner = outer.routes[0]
    assert included_inner.matches(lifespan_scope) == (Match.NONE, {})

    # 3) copy.copy(router.routes) returns a detached plain list
    copied_routes = copy.copy(custom_router.routes)
    assert type(copied_routes) is list
    assert len(copied_routes) == len(custom_router.routes)
    copied_routes.pop()
    assert len(copied_routes) == len(custom_router.routes) - 1
