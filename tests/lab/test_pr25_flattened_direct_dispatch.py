import cProfile
import pstats
from typing import Any

import pytest
from fastapi import APIRouter, FastAPI, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient


def test_flattened_dispatch_skips_handle_cast_and_scope_helpers() -> None:
    leaf = APIRouter(prefix="/items")
    observed: list[dict[str, Any]] = []

    @leaf.get("/static")
    async def static_ep(request: Request) -> dict[str, bool]:
        observed.append(
            {
                "endpoint": request.scope.get("endpoint"),
                "path_params": dict(request.scope.get("path_params", {})),
                "has_route": isinstance(request.scope.get("route"), APIRoute),
                "has_fastapi": isinstance(request.scope.get("fastapi"), dict),
            }
        )
        return {"static": True}

    @leaf.get("/{item_id}")
    async def dyn_ep(item_id: int, request: Request) -> dict[str, int]:
        observed.append(
            {
                "endpoint": request.scope.get("endpoint"),
                "path_params": dict(request.scope.get("path_params", {})),
                "has_route": isinstance(request.scope.get("route"), APIRoute),
                "has_fastapi": isinstance(request.scope.get("fastapi"), dict),
            }
        )
        return {"item_id": item_id}

    mid = APIRouter(prefix="/v1")
    mid.include_router(leaf)
    app = FastAPI()
    app.include_router(mid)

    with TestClient(app) as client:
        # Warm up both routes so effective apps are built
        assert client.get("/v1/items/static").json() == {"static": True}
        assert client.get("/v1/items/42").json() == {"item_id": 42}
        observed.clear()

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(5):
            assert client.get("/v1/items/static").json() == {"static": True}
            assert client.get("/v1/items/42").json() == {"item_id": 42}
        pr.disable()

    assert len(observed) == 10
    assert observed[0]["endpoint"] is static_ep
    assert observed[0]["path_params"] == {}
    assert observed[0]["has_route"] is True
    assert observed[0]["has_fastapi"] is True
    assert observed[1]["endpoint"] is dyn_ep
    assert observed[1]["path_params"] == {"item_id": "42"}
    assert observed[1]["has_route"] is True
    assert observed[1]["has_fastapi"] is True

    ps: Any = pstats.Stats(pr)
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "fastapi" in filename and "routing.py" in filename:
            assert funcname != "handle", f"APIRoute.handle was called {nc} times"
            assert funcname != "_update_scope", f"_update_scope was called {nc} times"
            assert funcname != "_apply_router_form_limits", (
                f"_apply_router_form_limits was called {nc} times"
            )
            assert funcname != "_build_static_http_child_scope", (
                f"_build_static_http_child_scope was called {nc} times"
            )
        if "typing.py" in filename and funcname == "cast":
            fastapi_callers = [
                (cf, cl, cfn)
                for (cf, cl, cfn) in _callers
                if "fastapi" in cf and "routing.py" in cf
            ]
            assert not fastapi_callers, (
                f"typing.cast was called from fastapi/routing.py: {fastapi_callers}"
            )


def test_flattened_dispatch_respects_custom_and_patched_handle_405_and_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class CustomAPIRoute(APIRoute):
        async def handle(self, scope: Any, receive: Any, send: Any) -> None:
            events.append("subclass_handle")
            await super().handle(scope, receive, send)

    r_sub = APIRouter(prefix="/sub", route_class=CustomAPIRoute)

    @r_sub.get("/custom")
    async def custom_ep() -> dict[str, bool]:
        return {"custom": True}

    r_std = APIRouter(prefix="/std")

    @r_std.get("/static")
    async def std_static() -> dict[str, bool]:
        return {"ok": True}

    @r_std.get("/item/{item_id}")
    async def std_dyn(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app = FastAPI()
    app.include_router(r_sub, prefix="/api")
    app.include_router(r_std, prefix="/api")

    with TestClient(app) as client:
        # 1. Custom APIRoute subclass handle() runs
        assert client.get("/api/sub/custom").json() == {"custom": True}
        assert events == ["subclass_handle"]

        # 2. 405 on static & dynamic flattened routes returns exact 405 + Allow
        r405_s = client.post("/api/std/static")
        assert r405_s.status_code == 405
        assert "GET" in r405_s.headers["allow"]
        r405_d = client.post("/api/std/item/7")
        assert r405_d.status_code == 405
        assert "GET" in r405_d.headers["allow"]

        # 3. Instance-level route.handle monkeypatch runs
        std_route = next(
            r
            for r in r_std.routes
            if isinstance(r, APIRoute) and r.path == "/std/static"
        )
        orig_bound_handle = std_route.handle

        async def inst_handle(scope: Any, receive: Any, send: Any) -> None:
            events.append("instance_handle")
            await orig_bound_handle(scope, receive, send)

        monkeypatch.setattr(std_route, "handle", inst_handle)
        events.clear()
        assert client.get("/api/std/static").json() == {"ok": True}
        assert events == ["instance_handle"]
        monkeypatch.undo()

        # 4. Class-level APIRoute.handle monkeypatch runs
        orig_cls_handle = APIRoute.handle

        async def cls_handle(
            self: APIRoute, scope: Any, receive: Any, send: Any
        ) -> None:
            events.append("class_handle")
            await orig_cls_handle(self, scope, receive, send)

        monkeypatch.setattr(APIRoute, "handle", cls_handle)
        events.clear()
        assert client.get("/api/std/item/9").json() == {"item_id": 9}
        assert events == ["class_handle"]
