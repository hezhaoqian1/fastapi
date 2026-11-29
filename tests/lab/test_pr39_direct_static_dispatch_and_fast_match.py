import asyncio
import cProfile
import json
import pstats
from collections.abc import MutableMapping
from typing import Any

import fastapi.routing as routing_mod
import pytest
import starlette.routing as starlette_routing
from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from starlette.convertors import Convertor, StringConvertor
from starlette.routing import Mount, Route


async def _asgi_req(
    app: FastAPI,
    method: str,
    path: str,
    *,
    root_path: str = "",
) -> tuple[int, bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "headers": [(b"host", b"example.com")],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }
    if root_path:
        scope["root_path"] = root_path

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    msgs: list[MutableMapping[str, Any]] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        msgs.append(msg)

    await app(scope, receive, send)
    return int(msgs[0]["status"]), bytes(msgs[1]["body"])


def test_direct_static_dispatch_and_identity_string_convertor_skip_wrappers() -> None:
    app = FastAPI()

    # Register 20 earlier dynamic routes (both top-level and nested) so any
    # linear scan over dynamic_candidates before static routes would show up.
    for i in range(10):

        def _make_top_dyn(idx: int) -> Any:
            async def _ep(item_id: str) -> dict[str, Any]:
                return {"top_dyn": idx, "id": item_id}

            return _ep

        app.get(f"/top-dyn-{i}/{{item_id}}")(_make_top_dyn(i))

    nested = APIRouter(prefix="/nested")
    for i in range(10):

        def _make_nested_dyn(idx: int) -> Any:
            async def _ep(slug: str) -> dict[str, Any]:
                return {"nested_dyn": idx, "slug": slug}

            return _ep

        nested.get(f"/dyn-{i}/{{slug}}")(_make_nested_dyn(i))

    @nested.get("/static/item")
    async def nested_static_get() -> dict[str, str]:
        return {"hit": "nested-static"}

    app.include_router(nested)

    @app.get("/static/top")
    async def top_static_get() -> dict[str, str]:
        return {"hit": "top-get"}

    @app.post("/static/top")
    async def top_static_post() -> dict[str, str]:
        return {"hit": "top-post"}

    @app.get("/dyn/{slug}")
    async def top_dyn_slug(slug: str) -> dict[str, str]:
        return {"slug": slug}

    # Warmup dispatch state & compiled plans
    async def _run_all(n: int) -> None:
        for _ in range(n):
            st, b = await _asgi_req(app, "GET", "/static/top")
            assert st == 200 and json.loads(b) == {"hit": "top-get"}
            st, b = await _asgi_req(app, "POST", "/static/top")
            assert st == 200 and json.loads(b) == {"hit": "top-post"}
            st, b = await _asgi_req(app, "GET", "/nested/static/item")
            assert st == 200 and json.loads(b) == {"hit": "nested-static"}
            st, b = await _asgi_req(app, "GET", "/dyn/hello-world")
            assert st == 200 and json.loads(b) == {"slug": "hello-world"}

    asyncio.run(_run_all(2))

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_all(30))
    finally:
        pr.disable()

    ps: Any = pstats.Stats(pr)
    api_handle_ln = APIRoute.handle.__code__.co_firstlineno
    starlette_handle_ln = Route.handle.__code__.co_firstlineno
    str_conv_ln = StringConvertor.convert.__code__.co_firstlineno
    counts = {
        "get_app_dispatch_state": 0,
        "get_route_path": 0,
        "api_route_handle": 0,
        "starlette_route_handle": 0,
        "string_convertor_convert": 0,
    }
    for (filename, lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if funcname == "_get_app_dispatch_state":
            counts["get_app_dispatch_state"] += nc
        if funcname == "get_route_path":
            counts["get_route_path"] += nc
        if (
            "fastapi" in filename
            and "routing.py" in filename
            and funcname == "handle"
            and lineno == api_handle_ln
        ):
            counts["api_route_handle"] += nc
        if (
            "starlette" in filename
            and "routing.py" in filename
            and funcname == "handle"
            and lineno == starlette_handle_ln
        ):
            counts["starlette_route_handle"] += nc
        if (
            "convertors.py" in filename
            and funcname == "convert"
            and lineno == str_conv_ln
        ):
            counts["string_convertor_convert"] += nc

    assert counts == {
        "get_app_dispatch_state": 0,
        "get_route_path": 0,
        "api_route_handle": 0,
        "starlette_route_handle": 0,
        "string_convertor_convert": 0,
    }, f"Unexpected routing wrapper calls: {counts}"


def test_direct_static_dispatch_shadowing_405_mount_and_in_place_mutations() -> None:
    app = FastAPI()

    # 1. Earlier dynamic route shadowing later static route on GET, while POST hits static
    @app.get("/items/{item_id}")
    async def dyn_item(item_id: str) -> dict[str, str]:
        return {"which": "dyn", "id": item_id}

    @app.get("/items/special")
    async def static_item_get() -> dict[str, str]:
        return {"which": "static-get"}

    @app.post("/items/special")
    async def static_item_post() -> dict[str, str]:
        return {"which": "static-post"}

    # 2. Static GET followed by later dynamic DELETE catch-all (DELETE must hit FULL, PUT -> 405)
    @app.get("/only-get")
    async def only_get() -> dict[str, str]:
        return {"which": "only-get"}

    @app.delete("/{catchall}")
    async def del_catchall(catchall: str) -> dict[str, str]:
        return {"which": "del-catchall", "path": catchall}

    # 3. Same-path GET + POST for in-place methods mutation test
    @app.get("/mutable")
    async def mut_get() -> dict[str, str]:
        return {"which": "mut-get"}

    @app.api_route("/mutable", methods=["POST", "PATCH"])
    async def mut_post() -> dict[str, str]:
        return {"which": "mut-post"}

    # 4. Earlier Mount shadowing later static route
    async def mounted_ep(request: Request) -> JSONResponse:
        return JSONResponse({"which": "mounted"})

    app.routes.append(
        Mount("/mounted", routes=[Route("/sub", mounted_ep, methods=["GET"])])
    )

    @app.get("/mounted/sub")
    async def shadowed_by_mount() -> dict[str, str]:
        return {"which": "shadowed"}

    # 5. Wildcard-method raw Starlette Route before static GET at same path
    async def wild_ep(request: Request) -> JSONResponse:
        return JSONResponse({"which": "wild", "method": request.method})

    wild_route = Route("/wild", wild_ep, methods=None)
    wild_route.methods = None
    app.routes.append(wild_route)

    @app.get("/wild")
    async def after_wild() -> dict[str, str]:
        return {"which": "after-wild"}

    # 6. Raw Starlette Route for F-RT-1 path_regex mutation check
    async def raw_ep(request: Request) -> JSONResponse:
        return JSONResponse({"which": "raw"})

    raw_route = Route("/sub/raw-static", raw_ep, methods=["GET"])
    app.routes.append(raw_route)

    with TestClient(app) as client:
        # Shadowing & 405 precedence
        assert client.get("/items/special").json() == {"which": "dyn", "id": "special"}
        assert client.post("/items/special").json() == {"which": "static-post"}
        assert client.delete("/items/special").status_code == 405

        assert client.get("/only-get").json() == {"which": "only-get"}
        assert client.delete("/only-get").json() == {
            "which": "del-catchall",
            "path": "only-get",
        }
        assert client.put("/only-get").status_code == 405

        # Mount shadowing & wildcard Starlette Route
        assert client.get("/mounted/sub").json() == {"which": "mounted"}
        assert client.get("/wild").json() == {"which": "wild", "method": "GET"}
        assert client.post("/wild").json() == {"which": "wild", "method": "POST"}

        # Warmup /mutable
        assert client.get("/mutable").json() == {"which": "mut-get"}
        assert client.post("/mutable").json() == {"which": "mut-post"}

        # Path with trailing newline must preserve exact Python regex `$` parity (falls back to linear -> 200)
        st_nl, b_nl = asyncio.run(_asgi_req(app, "GET", "/mutable\n"))
        assert st_nl == 200 and json.loads(b_nl) == {"which": "mut-get"}

        # root_path stripping parity
        st_rp, b_rp = asyncio.run(
            _asgi_req(app, "GET", "/api/mutable", root_path="/api")
        )
        assert st_rp == 200 and json.loads(b_rp) == {"which": "mut-get"}

        # In-place mutation of earlier static route's methods.add("POST") must immediately take precedence
        mut_routes = [
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/mutable"
        ]
        r_get, r_post = mut_routes[0], mut_routes[1]
        assert r_get.methods is not None and r_post.methods is not None
        r_get.methods.add("POST")
        try:
            assert client.post("/mutable").json() == {"which": "mut-get"}
        finally:
            r_get.methods.remove("POST")
        assert client.post("/mutable").json() == {"which": "mut-post"}

        # In-place removal of a method (leaving non-empty set) must return 405
        r_post.methods.remove("POST")
        try:
            assert client.post("/mutable").status_code == 405
        finally:
            r_post.methods.add("POST")
        assert client.post("/mutable").json() == {"which": "mut-post"}

        # In-place clearing of earlier route's methods makes it wildcard (matches POST -> mut-get)
        saved_get_methods = set(r_get.methods)
        r_get.methods.clear()
        try:
            assert client.post("/mutable").json() == {"which": "mut-get"}
        finally:
            r_get.methods.update(saved_get_methods)
        assert client.post("/mutable").json() == {"which": "mut-post"}

        # Attribute replacement of route.methods
        orig_methods = r_post.methods
        r_post.methods = {"PATCH"}
        try:
            assert client.post("/mutable").status_code == 405
            assert client.patch("/mutable").json() == {"which": "mut-post"}
        finally:
            r_post.methods = orig_methods
        assert client.post("/mutable").json() == {"which": "mut-post"}

        # Raw Starlette Route path_regex mutation (F-RT-1)
        assert client.get("/sub/raw-static").json() == {"which": "raw"}
        import re

        orig_regex = raw_route.path_regex
        raw_route.path_regex = re.compile(r"^/sub/raw-mutated$")
        try:
            assert client.get("/sub/raw-static").status_code == 404
            assert client.get("/sub/raw-mutated").json() == {"which": "raw"}
        finally:
            raw_route.path_regex = orig_regex
        assert client.get("/sub/raw-static").json() == {"which": "raw"}


def test_pr39_monkeypatch_and_convertor_subclass_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    @app.get("/users/{name}")
    async def user(name: str) -> dict[str, str]:
        return {"name": name}

    class _UpperConvertor(Convertor[str]):
        regex = "[^/]+"

        def convert(self, value: str) -> str:
            return value.upper()

        def to_string(self, value: str) -> str:
            return value

    # Attach custom convertor to a route after registration
    @app.get("/upper/{code}")
    async def upper_ep(code: str) -> dict[str, str]:
        return {"code": code}

    upper_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/upper/{code}"
    )
    upper_route.param_convertors = {"code": _UpperConvertor()}

    with TestClient(app) as client:
        # Warmup all routes
        assert client.get("/ping").json() == {"ok": "yes"}
        assert client.get("/users/alice").json() == {"name": "alice"}
        assert client.get("/upper/abc").json() == {"code": "ABC"}

        # Monkeypatching APIRoute.handle observed on both static and dynamic
        api_hits: list[str] = []
        orig_api_handle = APIRoute.handle

        async def spy_api_handle(
            self: APIRoute, scope: Any, receive: Any, send: Any
        ) -> None:
            api_hits.append(self.path)
            await orig_api_handle(self, scope, receive, send)

        monkeypatch.setattr(APIRoute, "handle", spy_api_handle)
        assert client.get("/ping").json() == {"ok": "yes"}
        assert client.get("/users/bob").json() == {"name": "bob"}
        assert api_hits == ["/ping", "/users/{name}"]
        monkeypatch.undo()

        # Monkeypatching starlette.routing.Route.handle observed on static & dynamic
        sr_hits: list[str] = []
        orig_sr_handle = starlette_routing.Route.handle

        async def spy_sr_handle(
            self: Route, scope: Any, receive: Any, send: Any
        ) -> None:
            sr_hits.append(self.path)
            await orig_sr_handle(self, scope, receive, send)

        monkeypatch.setattr(starlette_routing.Route, "handle", spy_sr_handle)
        assert client.get("/ping").json() == {"ok": "yes"}
        assert client.get("/users/carol").json() == {"name": "carol"}
        assert sr_hits == ["/ping", "/users/{name}"]
        monkeypatch.undo()

        # Monkeypatching fastapi.routing.get_route_path observed
        grp_hits: list[bool] = []
        orig_grp = routing_mod.get_route_path

        def spy_grp(scope: Any) -> str:
            grp_hits.append(True)
            return orig_grp(scope)

        monkeypatch.setattr(routing_mod, "get_route_path", spy_grp)
        assert client.get("/ping").json() == {"ok": "yes"}
        assert len(grp_hits) >= 1
        monkeypatch.undo()

        # Monkeypatching StringConvertor.convert observed
        sc_hits: list[str] = []
        orig_sc = StringConvertor.convert

        def spy_sc(self: StringConvertor, value: str) -> str:
            sc_hits.append(value)
            return orig_sc(self, value)

        monkeypatch.setattr(StringConvertor, "convert", spy_sc)
        assert client.get("/users/dave").json() == {"name": "dave"}
        assert sc_hits == ["dave"]
        monkeypatch.undo()

        # Instance-patched route.matches returning Match.FULL on a disallowed method
        # must still go through APIRoute.handle() -> Route.handle() and enforce 405.
        user_route = next(
            r
            for r in app.routes
            if isinstance(r, APIRoute) and r.path == "/users/{name}"
        )

        def force_full_match(scope: Any) -> tuple[Any, dict[str, Any]]:
            from starlette.routing import Match

            if scope["type"] == "http" and scope["path"].startswith("/users/"):
                return Match.FULL, {
                    "endpoint": user_route.endpoint,
                    "path_params": {"name": "forced"},
                    "route": user_route,
                }
            return Match.NONE, {}

        monkeypatch.setattr(user_route, "matches", force_full_match)
        r_405 = client.post("/users/anyone")
        assert r_405.status_code == 405
        assert client.get("/users/anyone").json() == {"name": "forced"}
        monkeypatch.undo()
