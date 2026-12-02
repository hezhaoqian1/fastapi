from __future__ import annotations

import asyncio
import cProfile
import gc
import pstats
import weakref
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from uuid import UUID

import fastapi.routing as fastapi_routing
import pytest
import starlette.routing as starlette_routing
from fastapi import APIRouter, FastAPI, Form
from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute
from starlette.convertors import (
    Convertor,
    IntegerConvertor,
    StringConvertor,
    register_url_convertor,
)
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import (
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
)
from starlette.routing import BaseRoute, Match, Mount, Route
from starlette.testclient import TestClient
from starlette.types import Message, Receive, Scope, Send


class _CustomDoubleIntConvertor(Convertor[int]):
    regex = "[0-9]+"

    def convert(self, value: str) -> int:
        return int(value) * 2

    def to_string(self, value: int) -> str:
        return str(value // 2)


class _StackAssertingCustomRoute(BaseRoute):
    def __init__(self, target_path: str) -> None:
        self.target_path = target_path
        self.matches_saw_astack = False
        self.handle_saw_astack = False

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] == "http" and scope["path"] == self.target_path:
            self.matches_saw_astack = "fastapi_middleware_astack" in scope
            return Match.FULL, {"endpoint": self.handle, "path_params": {}}
        return Match.NONE, {}

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        self.handle_saw_astack = "fastapi_middleware_astack" in scope
        resp = JSONResponse(
            {
                "custom": True,
                "matches_saw_astack": self.matches_saw_astack,
                "handle_saw_astack": self.handle_saw_astack,
            }
        )
        await resp(scope, receive, send)


class _TaggedAPIRoute(APIRoute):
    def get_route_handler(self) -> Any:
        original = super().get_route_handler()

        async def _custom_handler(request: Request) -> Response:
            resp = await original(request)
            resp.headers["x-custom-route"] = "tagged"
            return resp

        return _custom_handler


async def _raw_asgi_http(
    app: Any,
    method: str,
    path: str,
    *,
    root_path: str = "",
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, dict[bytes, bytes], bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": root_path,
        "headers": headers or [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent_body = False
    status = 0
    resp_headers: dict[bytes, bytes] = {}
    chunks: list[bytes] = []

    async def receive() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(msg: dict[str, Any]) -> None:
        nonlocal status
        if msg["type"] == "http.response.start":
            status = msg["status"]
            for k, v in msg.get("headers", []):
                resp_headers[k.lower()] = v
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def test_pr63_multi_param_and_mid_path_routing_parity() -> None:
    app = FastAPI()

    # Nested 2-level routers with form_limits inheritance
    inner = APIRouter(prefix="/v1", form_limits={"max_fields": 2})

    @inner.get("/orgs/{org}/items/{item_id}")
    async def get_org_item(org: str, item_id: int) -> dict[str, Any]:
        return {"which": "nested_2p", "org": org, "item_id": item_id}

    @inner.post("/orgs/{org}/items/{item_id}")
    async def post_org_item_form(
        org: str,
        item_id: int,
        a: str = Form(),
        b: str = Form(),
    ) -> dict[str, Any]:
        return {"org": org, "item_id": item_id, "a": a, "b": b}

    @inner.get("/orgs/{org}/projects/{proj}/tasks/{task_id}")
    async def get_3p(org: str, proj: int, task_id: str) -> dict[str, Any]:
        return {"org": org, "proj": proj, "task_id": task_id}

    @inner.get("/items/{item_id}/edit")
    async def mid_path_edit(item_id: int) -> dict[str, Any]:
        return {"edit": item_id}

    @inner.get("/trailing/{org}/items/{item_id}/")
    async def trailing_2p(org: str, item_id: int) -> dict[str, Any]:
        return {"trailing": True, "org": org, "item_id": item_id}

    outer = APIRouter(prefix="/api")
    outer.include_router(inner)
    app.include_router(outer)

    # Top-level multi-param & same-pattern multi-method with DIFFERENT param names
    @app.get("/top/{org}/items/{id}")
    async def top_get_item(org: str, id: str) -> dict[str, Any]:
        return {"m": "GET", "org": org, "id": id}

    @app.post("/top/{org}/items/{item_id}")
    async def top_post_item(org: str, item_id: str) -> dict[str, Any]:
        return {"m": "POST", "org": org, "item_id": item_id}

    # Precedence & shadowing matrix
    # 1. Static BEFORE multi-param
    @app.get("/s/special/items/fixed")
    async def static_before_dyn() -> dict[str, str]:
        return {"hit": "static_first"}

    @app.get("/s/{org}/items/{id}")
    async def dyn_after_static(org: str, id: str) -> dict[str, str]:
        return {"hit": "dyn_second", "org": org, "id": id}

    # 2. Multi-param BEFORE static -> dynamic must win
    @app.get("/d/{org}/items/{id}")
    async def dyn_before_static(org: str, id: str) -> dict[str, str]:
        return {"hit": "dyn_first", "org": org, "id": id}

    @app.get("/d/special/items/fixed")
    async def static_after_dyn() -> dict[str, str]:
        return {"hit": "static_second"}

    # 3. Static GET before dynamic POST on same path
    @app.get("/mix/fixed/end")
    async def mix_static_get() -> dict[str, str]:
        return {"hit": "mix_static_get"}

    @app.post("/mix/{a}/{b}")
    async def mix_dyn_post(a: str, b: str) -> dict[str, str]:
        return {"hit": "mix_dyn_post", "a": a, "b": b}

    # 4. Overlapping different-structure routes in BOTH orders
    @app.get("/ov1/{a}/edit")
    async def ov1_first(a: str) -> dict[str, str]:
        return {"hit": "ov1_first", "a": a}

    @app.get("/ov1/special/{b}")
    async def ov1_second(b: str) -> dict[str, str]:
        return {"hit": "ov1_second", "b": b}

    @app.get("/ov2/special/{b}")
    async def ov2_first(b: str) -> dict[str, str]:
        return {"hit": "ov2_first", "b": b}

    @app.get("/ov2/{a}/edit")
    async def ov2_second(a: str) -> dict[str, str]:
        return {"hit": "ov2_second", "a": a}

    # 5. Method partial on overlapping routes
    @app.post("/ov3/special/{b}")
    async def ov3_post(b: str) -> dict[str, str]:
        return {"hit": "ov3_post", "b": b}

    @app.get("/ov3/{a}/{b}")
    async def ov3_get(a: str, b: str) -> dict[str, str]:
        return {"hit": "ov3_get", "a": a, "b": b}

    # 6. Disjoint-but-shared-prefix sibling (greedy trie miss -> fallback)
    @app.get("/sib/foo/bar/{x}")
    async def sib_first(x: str) -> dict[str, str]:
        return {"hit": "sib_first", "x": x}

    @app.get("/sib/{y}/baz/{x}")
    async def sib_second(y: str, x: str) -> dict[str, str]:
        return {"hit": "sib_second", "y": y, "x": x}

    # 7. PathConvertor shadowing vs disjoint multi-param
    @app.get("/files/{p:path}")
    async def files_path(p: str) -> dict[str, str]:
        return {"hit": "path_conv", "p": p}

    @app.get("/files/a/{b}")
    async def files_shadowed(b: str) -> dict[str, str]:
        return {"hit": "shadowed", "b": b}

    # 8. Partial-segment prefix bucketing trap
    @app.get("/part{v}/items/{id}")
    async def partial_seg_route(v: str, id: int) -> dict[str, Any]:
        return {"hit": "partial_seg", "v": v, "id": id}

    @app.get("/part/items/{id}")
    async def exact_seg_route(id: int) -> dict[str, Any]:
        return {"hit": "exact_seg", "id": id}

    # 9. Mounted sub-app inheriting outer path_params
    sub_app = FastAPI()

    @sub_app.get("/orgs/{org}/items/{item_id}")
    async def sub_org_item(request: Request, org: str, item_id: int) -> dict[str, Any]:
        return {
            "tenant": request.path_params["tenant"],
            "org": org,
            "item_id": item_id,
        }

    app.routes.append(Mount("/tenants/{tenant}", app=sub_app))

    client = TestClient(app)

    # Multi-param & mid-path & trailing-slash & form_limits
    assert client.get("/api/v1/orgs/acme/items/42").json() == {
        "which": "nested_2p",
        "org": "acme",
        "item_id": 42,
    }
    assert client.get("/api/v1/orgs/acme/projects/7/tasks/t9").json() == {
        "org": "acme",
        "proj": 7,
        "task_id": "t9",
    }
    assert client.get("/api/v1/items/13/edit").json() == {"edit": 13}
    assert client.get("/api/v1/trailing/acme/items/5/").json() == {
        "trailing": True,
        "org": "acme",
        "item_id": 5,
    }
    # Inherited form_limits max_fields=2 must enforce 400 on 3 fields
    assert (
        client.post(
            "/api/v1/orgs/acme/items/42",
            data={"a": "1", "b": "2"},
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/api/v1/orgs/acme/items/42",
            data={"a": "1", "b": "2", "c": "3"},
        ).status_code
        == 400
    )

    # Empty segments must NOT match [^/]+
    assert client.get("/api/v1/orgs//items/42").status_code == 404
    assert client.get("/api/v1/items//edit").status_code == 404

    # Same-pattern multi-method with different param names
    assert client.get("/top/acme/items/99").json() == {
        "m": "GET",
        "org": "acme",
        "id": "99",
    }
    assert client.post("/top/acme/items/99").json() == {
        "m": "POST",
        "org": "acme",
        "item_id": "99",
    }
    r_del = client.delete("/top/acme/items/99")
    assert r_del.status_code == 405
    assert "GET" in r_del.headers["allow"]

    # Precedence & shadowing
    assert client.get("/s/special/items/fixed").json() == {"hit": "static_first"}
    assert client.get("/s/other/items/7").json() == {
        "hit": "dyn_second",
        "org": "other",
        "id": "7",
    }
    assert client.get("/d/special/items/fixed").json() == {
        "hit": "dyn_first",
        "org": "special",
        "id": "fixed",
    }
    assert client.get("/mix/fixed/end").json() == {"hit": "mix_static_get"}
    assert client.post("/mix/fixed/end").json() == {
        "hit": "mix_dyn_post",
        "a": "fixed",
        "b": "end",
    }
    r_mix_del = client.delete("/mix/fixed/end")
    assert r_mix_del.status_code == 405
    assert "GET" in r_mix_del.headers["allow"]

    assert client.get("/ov1/special/edit").json() == {
        "hit": "ov1_first",
        "a": "special",
    }
    assert client.get("/ov1/special/other").json() == {
        "hit": "ov1_second",
        "b": "other",
    }
    assert client.get("/ov2/special/edit").json() == {
        "hit": "ov2_first",
        "b": "edit",
    }
    assert client.get("/ov2/other/edit").json() == {
        "hit": "ov2_second",
        "a": "other",
    }

    assert client.get("/ov3/special/42").json() == {
        "hit": "ov3_get",
        "a": "special",
        "b": "42",
    }
    r_ov3_del = client.delete("/ov3/special/42")
    assert r_ov3_del.status_code == 405
    assert r_ov3_del.headers["allow"] == "POST"

    assert client.get("/sib/foo/bar/1").json() == {"hit": "sib_first", "x": "1"}
    assert client.get("/sib/foo/baz/42").json() == {
        "hit": "sib_second",
        "y": "foo",
        "x": "42",
    }

    assert client.get("/files/a/hello").json() == {"hit": "path_conv", "p": "a/hello"}
    assert client.get("/part2/items/7").json() == {
        "hit": "partial_seg",
        "v": "2",
        "id": 7,
    }
    assert client.get("/part/items/7").json() == {"hit": "exact_seg", "id": 7}

    # Mounted sub-app with outer path_params
    assert client.get("/tenants/t1/orgs/acme/items/8").json() == {
        "tenant": "t1",
        "org": "acme",
        "item_id": 8,
    }


def test_pr63_fused_miss_dispatch_convertors_streaming_and_custom_routes_parity() -> (
    None
):
    app = FastAPI()

    @app.get("/typed/int/{item_id:int}")
    async def typed_int(item_id: int) -> dict[str, Any]:
        return {"id": item_id, "type": type(item_id).__name__}

    @app.get("/typed/uuid/{uid:uuid}")
    async def typed_uuid(uid: UUID) -> dict[str, str]:
        return {"uid": str(uid)}

    @app.get("/typed/path/{rest:path}")
    async def typed_path(rest: str) -> dict[str, str]:
        return {"rest": rest}

    @app.get("/stream/{item_id:int}")
    async def stream_typed(item_id: int) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield f"chunk:{item_id}:1\n".encode()
            yield f"chunk:{item_id}:2\n".encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/stream-mp/{org}/items/{item_id}")
    async def stream_mp(org: str, item_id: int) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield f"{org}:{item_id}".encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    tagged_router = APIRouter(prefix="/tagged", route_class=_TaggedAPIRoute)

    @tagged_router.get("/orgs/{org}/items/{item_id}")
    async def tagged_item(org: str, item_id: int) -> dict[str, Any]:
        return {"org": org, "item_id": item_id}

    app.include_router(tagged_router)

    custom_route = _StackAssertingCustomRoute("/custom-base-route")
    app.routes.append(custom_route)

    client = TestClient(app)
    assert client.get("/typed/int/42").json() == {"id": 42, "type": "int"}
    assert client.get("/typed/int/abc").status_code == 404
    sample_uuid = "11111111-2222-3333-4444-555555555555"
    assert client.get(f"/typed/uuid/{sample_uuid}").json() == {"uid": sample_uuid}
    assert client.get("/typed/uuid/not-a-uuid").status_code == 404
    assert client.get("/typed/path/a/b/c").json() == {"rest": "a/b/c"}

    assert client.get("/stream/9").text == "chunk:9:1\nchunk:9:2\n"
    assert client.get("/stream-mp/acme/items/3").text == "acme:3"

    r_tagged = client.get("/tagged/orgs/acme/items/11")
    assert r_tagged.status_code == 200
    assert r_tagged.headers["x-custom-route"] == "tagged"
    assert r_tagged.json() == {"org": "acme", "item_id": 11}

    r_custom = client.get("/custom-base-route")
    assert r_custom.status_code == 200
    assert r_custom.json() == {
        "custom": True,
        "matches_saw_astack": True,
        "handle_saw_astack": True,
    }

    # Custom router.default must also see fastapi_middleware_astack
    app_default = FastAPI()
    seen_default: list[bool] = []

    async def _custom_default(scope: Scope, receive: Receive, send: Send) -> None:
        seen_default.append("fastapi_middleware_astack" in scope)
        resp = JSONResponse({"custom_404": True}, status_code=404)
        await resp(scope, receive, send)

    app_default.router.default = _custom_default
    r_def = TestClient(app_default).get("/missing-default")
    assert r_def.status_code == 404
    assert r_def.json() == {"custom_404": True}
    assert seen_default == [True]


def test_pr63_404_405_redirect_slashes_and_low_priority_invalidation_parity(
    tmp_path: Path,
) -> None:
    app = FastAPI(redirect_slashes=True)
    api = APIRouter(prefix="/api/v1")

    @api.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @api.get("/orgs/{org}/items/{item_id}")
    async def org_item(org: str, item_id: int) -> dict[str, Any]:
        return {"org": org, "item_id": item_id}

    @api.get("/late-static")
    async def late_static_get() -> dict[str, str]:
        return {"hit": "static_get"}

    @api.post("/{slug}")
    async def dynamic_post(slug: str) -> dict[str, str]:
        return {"hit": "dyn_post", "slug": slug}

    app.include_router(api)

    # Empty AND non-empty included routers for post-warmup frontend/_low_priority_routes tests
    empty_sub = APIRouter(prefix="/empty-spa")
    app.include_router(empty_sub)

    nonempty_sub = APIRouter(prefix="/sub-lp")

    @nonempty_sub.get("/ping")
    async def sub_ping() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(nonempty_sub)

    client = TestClient(app)

    # 404 cases
    assert client.get("/completely-unknown").status_code == 404
    assert client.get("/api/v1/nested/does-not-exist").status_code == 404
    assert client.get("///").status_code == 404

    # redirect_slashes=True: static, multi-param, and method-mismatch (PARTIAL still 307!)
    r_r1 = client.get("/api/v1/health/", follow_redirects=False)
    assert r_r1.status_code == 307
    assert r_r1.headers["location"].endswith("/api/v1/health")

    r_r2 = client.get("/api/v1/orgs/acme/items/42/", follow_redirects=False)
    assert r_r2.status_code == 307
    assert r_r2.headers["location"].endswith("/api/v1/orgs/acme/items/42")

    r_r3 = client.post("/api/v1/health/", follow_redirects=False)
    assert r_r3.status_code == 307
    assert r_r3.headers["location"].endswith("/api/v1/health")

    # root_path redirect URL parity
    st_rp, hdrs_rp, _ = asyncio.run(
        _raw_asgi_http(app, "GET", "/sub/api/v1/health/", root_path="/sub")
    )
    assert st_rp == 307
    assert hdrs_rp[b"location"].endswith(b"/sub/api/v1/health")

    # 405 on static route with NO matching dynamic route vs 200 when LATER dynamic route matches
    r_405 = client.delete("/api/v1/health")
    assert r_405.status_code == 405
    assert "GET" in r_405.headers["allow"]

    r_not_405 = client.post("/api/v1/late-static")
    assert r_not_405.status_code == 200
    assert r_not_405.json() == {"hit": "dyn_post", "slug": "late-static"}

    # redirect_slashes=False must NOT redirect
    app_noredir = FastAPI(redirect_slashes=False)

    @app_noredir.get("/ping")
    async def ping_nr() -> dict[str, bool]:
        return {"ok": True}

    assert (
        TestClient(app_noredir).get("/ping/", follow_redirects=False).status_code == 404
    )

    # Dynamic low-priority invalidation AFTER warmup 404 primed dispatch state
    spa_dir = tmp_path / "spa"
    spa_dir.mkdir()
    (spa_dir / "index.html").write_text("<h1>hello-spa</h1>", encoding="utf-8")

    # Prime 404s before adding frontend / low-priority routes
    assert client.get("/empty-spa/index.html").status_code == 404
    assert client.get("/sub-lp/direct-spa/index.html").status_code == 404
    assert client.get("/root-lp-direct").status_code == 404

    # 1) Add frontend() to previously-empty included router
    empty_sub.frontend("/", directory=spa_dir)
    r_spa = client.get("/empty-spa/index.html")
    assert r_spa.status_code == 200
    assert "hello-spa" in r_spa.text

    # 2) Add frontend() to non-empty included router after warmup
    nonempty_sub.frontend("/direct-spa", directory=spa_dir)
    r_sub_lp = client.get("/sub-lp/direct-spa/index.html")
    assert r_sub_lp.status_code == 200
    assert "hello-spa" in r_sub_lp.text

    # 3) Direct _low_priority_routes.append on root app.router
    async def _lp_root_ep(request: Request) -> PlainTextResponse:
        return PlainTextResponse("from-root-lp")

    app.router._low_priority_routes.append(Route("/root-lp-direct", _lp_root_ep))
    r_root_lp = client.get("/root-lp-direct")
    assert r_root_lp.status_code == 200
    assert r_root_lp.text == "from-root-lp"


def test_pr63_runtime_mutation_and_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/orgs/{org}/items/{item_id}")
    async def get_item(org: str, item_id: int) -> dict[str, Any]:
        return {"which": "first", "org": org, "item_id": item_id}

    @app.post("/orgs/{org}/items/{item_id}")
    async def post_item(org: str, item_id: int) -> dict[str, Any]:
        return {"which": "second", "org": org, "item_id": item_id}

    client = TestClient(app)

    # Warmup to populate dispatch state
    assert client.get("/orgs/acme/items/21").json() == {
        "which": "first",
        "org": "acme",
        "item_id": 21,
    }
    assert client.post("/orgs/acme/items/21").json() == {
        "which": "second",
        "org": "acme",
        "item_id": 21,
    }

    first_route = next(
        r
        for r in app.router.routes
        if isinstance(r, APIRoute) and r.endpoint is get_item
    )

    # 1) In-place param_convertors dict mutation after warmup
    orig_conv = first_route.param_convertors["item_id"]
    first_route.param_convertors["item_id"] = _CustomDoubleIntConvertor()
    try:
        assert client.get("/orgs/acme/items/21").json() == {
            "which": "first",
            "org": "acme",
            "item_id": 42,
        }
    finally:
        first_route.param_convertors["item_id"] = orig_conv

    # 2) Instance-level convertor.convert monkeypatch after warmup
    # Use setitem on __dict__ so undo() cleanly deletes the instance override
    # rather than planting a bound method onto the shared StringConvertor singleton.
    assert client.get("/orgs/acme/items/10").json()["item_id"] == 10
    monkeypatch.setitem(
        orig_conv.__dict__,
        "convert",
        lambda v: str(int(v) + 5) if v.isdigit() else v,
    )
    assert client.get("/orgs/acme/items/10").json()["item_id"] == 15
    monkeypatch.undo()

    # 3) Class-level StringConvertor.convert monkeypatch
    orig_str_convert = StringConvertor.convert
    monkeypatch.setattr(
        StringConvertor,
        "convert",
        lambda self, v: f"patched_{v}" if v == "acme" else orig_str_convert(self, v),
    )
    assert client.get("/orgs/acme/items/10").json()["org"] == "patched_acme"
    monkeypatch.undo()

    # 4) In-place route.methods.add("POST") on earlier route after warmup
    assert first_route.methods is not None
    first_route.methods.add("POST")
    try:
        assert client.post("/orgs/acme/items/10").json() == {
            "which": "first",
            "org": "acme",
            "item_id": 10,
        }
    finally:
        first_route.methods.remove("POST")
    assert client.post("/orgs/acme/items/10").json()["which"] == "second"

    # 5) Monkeypatch APIRoute.matches / APIRoute.handle / starlette Route.handle / _match_low_priority / not_found
    matches_calls = 0
    orig_matches = APIRoute.matches

    def _patched_matches(self: APIRoute, scope: Scope) -> tuple[Match, Scope]:
        nonlocal matches_calls
        matches_calls += 1
        return orig_matches(self, scope)

    monkeypatch.setattr(APIRoute, "matches", _patched_matches)
    assert client.get("/orgs/acme/items/7").status_code == 200
    assert matches_calls > 0
    monkeypatch.undo()

    handle_calls = 0
    orig_handle = APIRoute.handle

    async def _patched_handle(
        self: APIRoute, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal handle_calls
        handle_calls += 1
        await orig_handle(self, scope, receive, send)

    monkeypatch.setattr(APIRoute, "handle", _patched_handle)
    assert client.get("/orgs/acme/items/7").status_code == 200
    assert handle_calls == 1
    monkeypatch.undo()

    sr_handle_calls = 0
    orig_sr_handle = starlette_routing.Route.handle

    async def _patched_sr_handle(
        self: starlette_routing.Route, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal sr_handle_calls
        sr_handle_calls += 1
        await orig_sr_handle(self, scope, receive, send)

    monkeypatch.setattr(starlette_routing.Route, "handle", _patched_sr_handle)
    assert client.delete("/orgs/acme/items/7").status_code == 405
    assert sr_handle_calls == 1
    monkeypatch.undo()

    lp_calls = 0
    orig_match_lp = APIRouter._match_low_priority

    def _patched_match_lp(self: APIRouter, scope: Scope) -> Any:
        nonlocal lp_calls
        lp_calls += 1
        return orig_match_lp(self, scope)

    monkeypatch.setattr(APIRouter, "_match_low_priority", _patched_match_lp)
    assert client.get("/not-found-lp-hook").status_code == 404
    assert lp_calls == 1
    monkeypatch.undo()

    nf_calls = 0
    orig_nf = starlette_routing.Router.not_found

    async def _patched_nf(
        self: starlette_routing.Router, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal nf_calls
        nf_calls += 1
        await orig_nf(self, scope, receive, send)

    monkeypatch.setattr(starlette_routing.Router, "not_found", _patched_nf)
    app_nf = FastAPI()
    assert TestClient(app_nf).get("/not-found-hook").status_code == 404
    assert nf_calls == 1
    monkeypatch.undo()

    # 6) Monkeypatch fastapi.routing.HTTPException on included-router 405
    app_inc_405 = FastAPI()
    sub_405 = APIRouter(prefix="/sub405")

    @sub_405.get("/only-get")
    async def only_get() -> dict[str, bool]:
        return {"ok": True}

    app_inc_405.include_router(sub_405)
    exc_init_calls = 0

    class _PatchedHTTPException(StarletteHTTPException):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            nonlocal exc_init_calls
            exc_init_calls += 1
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(fastapi_routing, "HTTPException", _PatchedHTTPException)
    assert TestClient(app_inc_405).delete("/sub405/only-get").status_code == 405
    assert exc_init_calls == 1
    monkeypatch.undo()


def test_pr63_cprofile_structural_zero_cellvars_and_lp_invalidation_lock() -> None:
    # 1. Zero-cellvars structural invariant on all 5 hot dispatch functions
    assert APIRouter._resolve_direct_http.__code__.co_cellvars == ()
    assert APIRouter._resolve_direct_multi_param_http.__code__.co_cellvars == ()
    assert APIRouter._app_after_direct_miss.__code__.co_cellvars == ()
    assert fastapi_routing._check_indexed_redirect_slashes.__code__.co_cellvars == ()
    assert FastAPI.__call__.__code__.co_cellvars == ()

    # 2. Build 200-route / 60-router app to lock zero-scan cProfile invariants
    app = FastAPI()
    for i in range(60):
        r = APIRouter(prefix=f"/svc{i % 10}")

        @r.get(f"/static-{i}")
        async def _st() -> dict[str, int]:
            return {"ok": 1}

        @r.get(f"/one-{i}/{{item_id}}")
        async def _one(item_id: int) -> dict[str, int]:
            return {"id": item_id}

        @r.get(f"/two-{i}/{{org_id}}/items/{{item_id}}")
        async def _two(org_id: str, item_id: int) -> dict[str, Any]:
            return {"org": org_id, "id": item_id}

        app.include_router(r)

    api = APIRouter(prefix="/api/v1")

    @api.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @api.get("/items/{item_id}/edit")
    async def mid_param(item_id: int) -> dict[str, int]:
        return {"edit": item_id}

    @api.get("/orgs/{org_id}/items/{item_id}")
    async def multi2(org_id: str, item_id: int) -> dict[str, Any]:
        return {"org": org_id, "id": item_id}

    @api.get("/orgs/{org_id}/projects/{proj_id}/tasks/{task_id}")
    async def multi3(org_id: str, proj_id: int, task_id: int) -> dict[str, Any]:
        return {"org": org_id, "proj": proj_id, "task": task_id}

    @api.get("/typed/{item_id:int}")
    async def typed_int(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    app.include_router(api)

    def _profile_calls(method: str, path: str, expected_status: int) -> dict[str, int]:
        async def _run_batch(n: int) -> None:
            for _ in range(n):
                st, _, _ = await _raw_asgi_http(app, method, path)
                assert st == expected_status

        asyncio.run(_run_batch(5))
        pr = cProfile.Profile()
        pr.enable()
        asyncio.run(_run_batch(20))
        pr.disable()
        ps: Any = pstats.Stats(pr)
        counts: dict[str, int] = {}
        for (filename, _lineno, funcname), stats_tuple in ps.stats.items():
            key = f"{Path(filename).name}:{funcname}"
            counts[key] = counts.get(key, 0) + int(stats_tuple[0])
        return counts

    # Multi-param & mid-param hit direct_multi_param_trie: 0 miss, 0 regex, 0 AsyncExitStack
    for mp_path in (
        "/api/v1/items/42/edit",
        "/api/v1/orgs/acme/items/42",
        "/api/v1/orgs/acme/projects/7/tasks/99",
    ):
        c_mp = _profile_calls("GET", mp_path, 200)
        assert c_mp.get("routing.py:_resolve_direct_multi_param_http", 0) == 20
        assert c_mp.get("routing.py:_app_after_direct_miss", 0) == 0
        assert c_mp.get("routing.py:_match_http_route", 0) == 0
        assert c_mp.get("contextlib.py:__init__", 0) == 0

    # Dynamic typed_int miss fuses directly into _call_from_fastapi: 0 un-fused __call__, 0 AsyncExitStack
    c_typed = _profile_calls("GET", "/api/v1/typed/42", 200)
    assert c_typed.get("routing.py:_app_after_direct_miss", 0) == 20
    assert c_typed.get("routing.py:_call_from_fastapi", 0) == 20
    assert c_typed.get("contextlib.py:__init__", 0) == 0

    # 404 misses: 0 _IncludedRouter.matches, 0 effective_low_priority_routes, 0 _get_routes_version, 0 AsyncExitStack
    for nf_path in ("/api/v1/does-not-exist", "/unknown/does-not-exist"):
        c_404 = _profile_calls("GET", nf_path, 404)
        assert c_404.get("routing.py:effective_low_priority_routes", 0) == 0
        assert c_404.get("routing.py:_get_routes_version", 0) == 0
        assert c_404.get("routing.py:_match_low_priority", 0) == 0
        assert c_404.get("routing.py:matches", 0) == 0
        assert c_404.get("contextlib.py:__init__", 0) == 0

    # 405 & 307 redirect_slashes: 0 AsyncExitStack, 0 _IncludedRouter.matches
    c_405 = _profile_calls("POST", "/api/v1/health", 405)
    assert c_405.get("routing.py:handle", 0) == 0
    assert c_405.get("contextlib.py:__init__", 0) == 0

    c_307 = _profile_calls("GET", "/api/v1/orgs/acme/items/42/", 307)
    assert c_307.get("routing.py:matches", 0) == 0
    assert c_307.get("contextlib.py:__init__", 0) == 0

    # 3. Direct _low_priority_routes.append AND reassignment on nested included router invalidate immediately
    app_lp = FastAPI()
    sub_lp = APIRouter(prefix="/nested-lp")

    @sub_lp.get("/ok")
    async def lp_ok() -> dict[str, bool]:
        return {"ok": True}

    app_lp.include_router(sub_lp)
    c_lp = TestClient(app_lp)
    assert c_lp.get("/nested-lp/direct-a").status_code == 404

    async def _ep_a(request: Request) -> PlainTextResponse:
        return PlainTextResponse("lp-a")

    sub_lp._low_priority_routes.append(Route("/nested-lp/direct-a", _ep_a))
    assert c_lp.get("/nested-lp/direct-a").text == "lp-a"

    async def _ep_b(request: Request) -> PlainTextResponse:
        return PlainTextResponse("lp-b")

    sub_lp._low_priority_routes = [Route("/nested-lp/direct-b", _ep_b)]
    assert c_lp.get("/nested-lp/direct-b").text == "lp-b"

    # 4. redirect_slashes with opaque BaseRoute declared BEFORE static route still runs opaque matches()
    app_op = FastAPI(redirect_slashes=True)
    opaque_redir_calls: list[tuple[str, bool]] = []

    class _SpyRedirectRoute(BaseRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            opaque_redir_calls.append(
                (scope["path"], "fastapi_middleware_astack" in scope)
            )
            return Match.NONE, {}

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            raise AssertionError("should not handle")

    app_op.routes.append(_SpyRedirectRoute())

    @app_op.get("/after-opaque")
    async def after_opaque() -> dict[str, bool]:
        return {"ok": True}

    r_op = TestClient(app_op).get("/after-opaque/", follow_redirects=False)
    assert r_op.status_code == 307
    assert ("/after-opaque/", True) in opaque_redir_calls
    assert ("/after-opaque", True) in opaque_redir_calls

    # 5. Dynamic FastAPI app GC check (zero strong-reference leaks in multi-param trie / dispatch state)
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        dyn_app = FastAPI()
        dyn_r = APIRouter(prefix="/d")

        @dyn_r.get("/orgs/{org}/items/{item_id}")
        async def _dyn_ep(org: str, item_id: int) -> dict[str, Any]:
            return {"org": org, "item_id": item_id}

        dyn_app.include_router(dyn_r)
        st_dyn, _, _ = asyncio.run(_raw_asgi_http(dyn_app, "GET", "/d/orgs/a/items/1"))
        assert st_dyn == 200
        refs.append(weakref.ref(dyn_app))
        del dyn_app, dyn_r, _dyn_ep
    gc.collect()
    assert sum(1 for ref in refs if ref() is not None) == 0


def test_pr63_gate2_pass1_adversarial_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RED->GREEN locks for all 6 Gate-2 Pass-1 findings."""
    # --- Finding 1 [P0]: active effective_route_context must NOT use route.methods fast 405 ---
    app1 = FastAPI()
    sub1 = APIRouter()

    @sub1.get("/eff-ctx-item")
    async def eff_ctx_ep() -> dict[str, bool]:
        return {"ok": True}

    base_route = next(r for r in sub1.routes if isinstance(r, APIRoute))
    eff_ctx = fastapi_routing._EffectiveRouteContext.from_api_route(
        original_route=base_route,
        include_context=fastapi_routing._RouterIncludeContext(included_router=sub1),
    )
    eff_ctx.methods = {"POST"}
    app1.router.routes.append(base_route)

    async def _run_with_eff_ctx() -> tuple[int, bytes]:
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/eff-ctx-item",
            "raw_path": b"/eff-ctx-item",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
            "app": app1,
            "fastapi": {"effective_route_context": eff_ctx},
        }
        status = 0
        chunks: list[bytes] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: Message) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = msg["status"]
            elif msg["type"] == "http.response.body":
                chunks.append(msg.get("body", b""))

        await app1(scope, receive, send)
        return status, b"".join(chunks)

    st1, body1 = asyncio.run(_run_with_eff_ctx())
    assert st1 == 200
    assert body1 == b'{"ok":true}'

    # --- Finding 2 [P1]: redirect_slashes must run earlier dynamic convertor before later static ---
    class _BoomRedirectConvertor(Convertor[str]):
        regex = "[^/]+"

        def convert(self, value: str) -> str:
            raise ValueError("boom-redirect-convertor")

        def to_string(self, value: str) -> str:
            return value

    register_url_convertor("pr63_boom_redir", _BoomRedirectConvertor())
    app2 = FastAPI(redirect_slashes=True)

    @app2.get("/f2/{item:pr63_boom_redir}")
    async def f2_dyn(item: str) -> dict[str, str]:
        return {"item": item}

    @app2.get("/f2/fixed")
    async def f2_static() -> dict[str, bool]:
        return {"fixed": True}

    with pytest.raises(ValueError, match="boom-redirect-convertor"):
        TestClient(app2, raise_server_exceptions=True).get(
            "/f2/fixed/", follow_redirects=False
        )

    # --- Finding 3 [P1]: APIRouter subclass overriding _match_low_priority must NOT be skipped ---
    async def _custom_lp_ep(request: Request) -> PlainTextResponse:
        return PlainTextResponse("from-subclass-lp")

    lp_route = Route("/anything", _custom_lp_ep)

    class _CustomLPRouter(APIRouter):
        def _match_low_priority(self, scope: Scope) -> Any:
            return Match.FULL, {}, lp_route, None

    app3 = FastAPI()
    app3.router = _CustomLPRouter()
    r3 = TestClient(app3).get("/anything")
    assert r3.status_code == 200
    assert r3.text == "from-subclass-lp"

    # --- Finding 4 [P1]: nested child APIRouter subclass with custom _get_routes_version ---
    class _CustomVersionRouter(APIRouter):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.custom_ver = 1

        def _get_routes_version(self, seen: set[int] | None = None) -> int:
            return super()._get_routes_version(seen) + self.custom_ver

    inner4 = _CustomVersionRouter(prefix="/inner4")
    outer4 = APIRouter(prefix="/outer4")
    outer4.include_router(inner4)
    app4 = FastAPI()
    app4.include_router(outer4)
    inc_outer4 = next(
        r for r in app4.router.routes if isinstance(r, fastapi_routing._IncludedRouter)
    )
    assert inc_outer4.effective_low_priority_routes() == []

    async def _f4_ep(request: Request) -> PlainTextResponse:
        return PlainTextResponse("f4-dynamic-lp")

    # Bypass __setattr__ and bump only custom_ver so ONLY inner4._get_routes_version() changes
    object.__setattr__(inner4, "_low_priority_routes", [Route("/inner4/lp", _f4_ep)])
    inner4.custom_ver += 1
    assert len(inc_outer4.effective_low_priority_routes()) == 1
    assert TestClient(app4).get("/outer4/inner4/lp").text == "f4-dynamic-lp"

    # --- Finding 5 [P2]: (a) opaque route mutating scope["path"] before redirect_slashes ---
    app5a = FastAPI(redirect_slashes=True)

    class _PathMutatingRoute(BaseRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] == "http" and scope["path"] == "/alias-in":
                scope["path"] = "/real-dest/"
            return Match.NONE, {}

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            raise AssertionError("not handled")

    app5a.routes.append(_PathMutatingRoute())

    @app5a.get("/real-dest")
    async def real_dest() -> dict[str, bool]:
        return {"ok": True}

    r5a = TestClient(app5a).get("/alias-in", follow_redirects=False)
    assert r5a.status_code == 307
    assert r5a.headers["location"].endswith("/real-dest")

    # --- Finding 5 [P2]: (b) patched RedirectResponse sees fastapi_middleware_astack ---
    app5b = FastAPI(redirect_slashes=True)

    @app5b.get("/redir-target")
    async def redir_target() -> dict[str, bool]:
        return {"ok": True}

    seen_redir_astack: list[bool] = []

    class _SpyRedirectResponse(RedirectResponse):
        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            seen_redir_astack.append("fastapi_middleware_astack" in scope)
            await super().__call__(scope, receive, send)

    monkeypatch.setattr(fastapi_routing, "RedirectResponse", _SpyRedirectResponse)
    r5b = TestClient(app5b).get("/redir-target/", follow_redirects=False)
    assert r5b.status_code == 307
    assert seen_redir_astack == [True]
    monkeypatch.undo()

    # --- Finding 6 [P2]: mp_priors param_convertors mutation on earlier same-pattern route ---
    app6 = FastAPI()

    @app6.get("/mp6/{org}/items/{item_id}")
    async def mp6_get(org: str, item_id: str) -> dict[str, str]:
        return {"m": "GET", "org": org, "item_id": item_id}

    @app6.post("/mp6/{org}/items/{item_id}")
    async def mp6_post(org: str, item_id: str) -> dict[str, str]:
        return {"m": "POST", "org": org, "item_id": item_id}

    c6 = TestClient(app6, raise_server_exceptions=True)
    assert c6.get("/mp6/acme/items/abc").status_code == 200
    assert c6.post("/mp6/acme/items/abc").status_code == 200

    mp6_route0 = next(
        r
        for r in app6.router.routes
        if isinstance(r, APIRoute) and r.endpoint is mp6_get
    )
    orig_mp6_conv = mp6_route0.param_convertors["item_id"]
    mp6_route0.param_convertors["item_id"] = IntegerConvertor()
    try:
        with pytest.raises(ValueError):
            c6.post("/mp6/acme/items/not-an-int")
    finally:
        mp6_route0.param_convertors["item_id"] = orig_mp6_conv
