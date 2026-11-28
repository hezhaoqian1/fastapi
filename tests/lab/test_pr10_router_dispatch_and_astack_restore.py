"""Comprehensive deterministic tests for PR #10:
1. Restoring/popping `fastapi_inner_astack` and `fastapi_function_astack` in
   `request_response()` and `websocket_session()`.
2. Version-cached top-level `APIRouter.app()` dispatch table and `_IncludedRouter`
   static-prefix hardening.
"""

import re
import threading
from collections.abc import AsyncIterator, Iterator
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Annotated, Any, cast

import anyio
import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    Form,
    HTTPException,
    Request,
    WebSocket,
)
from fastapi.exceptions import FastAPIError
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.routing import (
    _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY,
    _FASTAPI_MATCH_PLAN_KEY,
    _FASTAPI_SCOPE_KEY,
    APIRoute,
    APIWebSocketRoute,
    _IncludedRouter,
    request_response,
)
from fastapi.telemetry._api import _RequestTelemetry
from fastapi.testclient import TestClient
from starlette import routing as starlette_routing
from starlette.routing import BaseRoute, Match, Mount, Route, WebSocketRoute
from starlette.types import ASGIApp, Message, Receive, Scope, Send


def _make_http_scope(
    path: str = "/",
    method: str = "GET",
    **extra: Any,
) -> Scope:
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "root_path": "",
        "headers": [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    scope.update(extra)
    return scope


def _make_ws_scope(path: str = "/", **extra: Any) -> Scope:
    scope: Scope = {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "root_path": "",
        "headers": [],
        "subprotocols": [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    scope.update(extra)
    return scope


async def _run_http_asgi(
    asgi_app: ASGIApp,
    scope: Scope,
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    sent: list[Message] = []
    body_sent = False

    async def receive() -> Message:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        sent.append(message)

    await asgi_app(scope, receive, send)
    start = next(m for m in sent if m["type"] == "http.response.start")
    chunks = [m.get("body", b"") for m in sent if m["type"] == "http.response.body"]
    return int(start["status"]), list(start.get("headers", [])), b"".join(chunks)


async def _run_ws_asgi(
    asgi_app: ASGIApp,
    scope: Scope,
    incoming: list[Message] | None = None,
) -> list[Message]:
    queue: list[Message] = [{"type": "websocket.connect"}]
    if incoming:
        queue.extend(incoming)
    idx = 0
    sent: list[Message] = []

    async def receive() -> Message:
        nonlocal idx
        if idx < len(queue):
            msg = queue[idx]
            idx += 1
            return msg
        return {"type": "websocket.disconnect", "code": 1000}

    async def send(message: Message) -> None:
        sent.append(message)

    await asgi_app(scope, receive, send)
    return sent


# ---------------------------------------------------------------------------
# 1. request_response() & websocket_session() astack scope restore / pop
# ---------------------------------------------------------------------------


def test_request_response_pops_astacks_on_normal_streaming_exception_and_swallow() -> (
    None
):
    events: list[str] = []

    def fn_dep(request: Request) -> Iterator[AsyncExitStack]:
        fn_stack = request.scope["fastapi_function_astack"]
        assert isinstance(fn_stack, AsyncExitStack)
        try:
            yield fn_stack
        finally:
            assert request.scope.get("fastapi_function_astack") is fn_stack
            assert isinstance(request.scope.get("fastapi_inner_astack"), AsyncExitStack)
            events.append("fn_teardown")

    def req_dep(request: Request) -> Iterator[AsyncExitStack]:
        req_stack = request.scope["fastapi_inner_astack"]
        assert isinstance(req_stack, AsyncExitStack)
        try:
            yield req_stack
        finally:
            assert request.scope.get("fastapi_inner_astack") is req_stack
            assert "fastapi_function_astack" not in request.scope
            events.append("req_teardown")

    def swallow_req_dep() -> Iterator[None]:
        try:
            yield
        except ValueError:
            events.append("swallowed_req")

    def swallow_fn_dep() -> Iterator[None]:
        try:
            yield
        except ValueError:
            events.append("swallowed_fn")

    app = FastAPI()

    @app.get("/normal")
    async def normal(
        _fn: Annotated[AsyncExitStack, Depends(fn_dep, scope="function")],
        _req: Annotated[AsyncExitStack, Depends(req_dep, scope="request")],
    ) -> dict[str, str]:
        return {"ok": "yes"}

    @app.get("/stream")
    async def stream(
        request: Request,
        _fn: Annotated[AsyncExitStack, Depends(fn_dep, scope="function")],
        req_stack: Annotated[AsyncExitStack, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        async def body() -> AsyncIterator[bytes]:
            # Function stack MUST already be removed before stream body executes,
            # while request stack MUST still be active during streaming.
            assert "fastapi_function_astack" not in request.scope
            assert request.scope.get("fastapi_inner_astack") is req_stack
            events.append("stream_chunk")
            yield b"chunk"

        return StreamingResponse(body())

    @app.get("/boom")
    async def boom(
        _fn: Annotated[AsyncExitStack, Depends(fn_dep, scope="function")],
        _req: Annotated[AsyncExitStack, Depends(req_dep, scope="request")],
    ) -> dict[str, str]:
        raise RuntimeError("endpoint boom")

    @app.get("/http-err")
    async def http_err() -> dict[str, str]:
        raise HTTPException(status_code=418, detail="teapot")

    @app.get("/swallow-req")
    async def swallow_req(
        _: Annotated[None, Depends(swallow_req_dep, scope="request")],
    ) -> dict[str, str]:
        raise ValueError("swallowed by request yield dep")

    @app.get("/swallow-fn")
    async def swallow_fn(
        _: Annotated[None, Depends(swallow_fn_dep, scope="function")],
    ) -> dict[str, str]:
        raise ValueError("swallowed by function yield dep")

    async def run() -> None:
        # Normal
        events.clear()
        scope_normal = _make_http_scope("/normal")
        status, _, body = await _run_http_asgi(app, scope_normal)
        assert status == 200
        assert b'"yes"' in body
        assert "fastapi_inner_astack" not in scope_normal
        assert "fastapi_function_astack" not in scope_normal
        assert events == ["fn_teardown", "req_teardown"]

        # Streaming
        events.clear()
        scope_stream = _make_http_scope("/stream")
        status, _, body = await _run_http_asgi(app, scope_stream)
        assert status == 200
        assert body == b"chunk"
        assert "fastapi_inner_astack" not in scope_stream
        assert "fastapi_function_astack" not in scope_stream
        assert events == ["fn_teardown", "stream_chunk", "req_teardown"]

        # Unhandled endpoint exception
        events.clear()
        scope_boom = _make_http_scope("/boom")
        with pytest.raises(RuntimeError, match="endpoint boom"):
            await _run_http_asgi(app, scope_boom)
        assert "fastapi_inner_astack" not in scope_boom
        assert "fastapi_function_astack" not in scope_boom
        assert events == ["fn_teardown", "req_teardown"]

        # HTTPException handled by FastAPI exception handler
        scope_http_err = _make_http_scope("/http-err")
        status, _, _ = await _run_http_asgi(app, scope_http_err)
        assert status == 418
        assert "fastapi_inner_astack" not in scope_http_err
        assert "fastapi_function_astack" not in scope_http_err

        # Yield-swallowed FastAPIError (request scope)
        events.clear()
        scope_swallow_req = _make_http_scope("/swallow-req")
        with pytest.raises(FastAPIError, match="Response not awaited"):
            await _run_http_asgi(app, scope_swallow_req)
        assert "fastapi_inner_astack" not in scope_swallow_req
        assert "fastapi_function_astack" not in scope_swallow_req
        assert events == ["swallowed_req"]

        # Yield-swallowed FastAPIError (function scope)
        events.clear()
        scope_swallow_fn = _make_http_scope("/swallow-fn")
        with pytest.raises(FastAPIError, match="Response not awaited"):
            await _run_http_asgi(app, scope_swallow_fn)
        assert "fastapi_inner_astack" not in scope_swallow_fn
        assert "fastapi_function_astack" not in scope_swallow_fn
        assert events == ["swallowed_fn"]

    anyio.run(run)


def test_request_response_restores_outer_stacks_in_nested_mounted_apps() -> None:
    cleanup_log: list[str] = []
    inner = FastAPI()

    @inner.get("/ok")
    async def inner_ok(request: Request) -> StreamingResponse:
        inner_req = request.scope["fastapi_inner_astack"]
        inner_fn = request.scope["fastapi_function_astack"]
        assert isinstance(inner_req, AsyncExitStack)
        assert isinstance(inner_fn, AsyncExitStack)
        assert inner_req is not inner_fn

        async def chunks() -> AsyncIterator[bytes]:
            # During inner stream, inner_fn is already restored to outer_fn,
            # while inner_req is still active.
            assert request.scope["fastapi_inner_astack"] is inner_req
            assert request.scope["fastapi_function_astack"] is not inner_fn
            cleanup_log.append("inner_stream")
            yield b"inner-ok"

        return StreamingResponse(chunks())

    @inner.get("/fail")
    async def inner_fail() -> dict[str, str]:
        raise RuntimeError("inner fail")

    outer = FastAPI()

    @outer.get("/delegate")
    async def outer_delegate(request: Request) -> JSONResponse:
        outer_req = request.scope["fastapi_inner_astack"]
        outer_fn = request.scope["fastapi_function_astack"]
        assert isinstance(outer_req, AsyncExitStack)
        assert isinstance(outer_fn, AsyncExitStack)

        # Call inner app directly with the SAME scope (simulating nested ASGI delegation).
        saved_path = request.scope["path"]
        request.scope["path"] = "/ok"
        try:
            status, _, body = await _run_http_asgi(inner, request.scope)
        finally:
            request.scope["path"] = saved_path

        assert status == 200
        assert body == b"inner-ok"
        # Outer stacks MUST be restored and still usable!
        assert request.scope["fastapi_inner_astack"] is outer_req
        assert request.scope["fastapi_function_astack"] is outer_fn
        outer_fn.callback(cleanup_log.append, "outer_fn_closed")
        outer_req.callback(cleanup_log.append, "outer_req_closed")

        # Also verify restoration when inner app raises
        request.scope["path"] = "/fail"
        try:
            with pytest.raises(RuntimeError, match="inner fail"):
                await _run_http_asgi(inner, request.scope)
        finally:
            request.scope["path"] = saved_path

        assert request.scope["fastapi_inner_astack"] is outer_req
        assert request.scope["fastapi_function_astack"] is outer_fn
        return JSONResponse({"nested": "ok"})

    # Also test standard app.mount() with pre-existing sentinel stacks in scope
    mounted_parent = FastAPI()
    mounted_parent.mount("/sub", inner)

    async def run() -> None:
        scope = _make_http_scope("/delegate")
        status, _, body = await _run_http_asgi(outer, scope)
        assert status == 200
        assert b'"ok"' in body
        assert "fastapi_inner_astack" not in scope
        assert "fastapi_function_astack" not in scope
        assert cleanup_log == [
            "inner_stream",
            "outer_fn_closed",
            "outer_req_closed",
        ]

        async with (
            AsyncExitStack() as sentinel_req,
            AsyncExitStack() as sentinel_fn,
        ):
            mount_scope = _make_http_scope(
                "/sub/ok",
                fastapi_inner_astack=sentinel_req,
                fastapi_function_astack=sentinel_fn,
            )
            status2, _, body2 = await _run_http_asgi(mounted_parent, mount_scope)
            assert status2 == 200
            assert body2 == b"inner-ok"
            assert mount_scope["fastapi_inner_astack"] is sentinel_req
            assert mount_scope["fastapi_function_astack"] is sentinel_fn

            sentinel_ran: list[str] = []
            sentinel_req.callback(sentinel_ran.append, "req")
            sentinel_fn.callback(sentinel_ran.append, "fn")
        assert sentinel_ran == ["fn", "req"]

    anyio.run(run)


def test_websocket_session_restores_and_pops_astacks_preserving_bg_order() -> None:
    events: list[str] = []

    def ws_fn_dep(ws: WebSocket) -> Iterator[AsyncExitStack]:
        fn_stack = ws.scope["fastapi_function_astack"]
        assert isinstance(fn_stack, AsyncExitStack)
        try:
            yield fn_stack
        finally:
            assert ws.scope.get("fastapi_function_astack") is fn_stack
            events.append("ws_fn_teardown")

    def ws_req_dep(ws: WebSocket) -> Iterator[AsyncExitStack]:
        req_stack = ws.scope["fastapi_inner_astack"]
        assert isinstance(req_stack, AsyncExitStack)
        try:
            yield req_stack
        finally:
            assert ws.scope.get("fastapi_inner_astack") is req_stack
            assert "fastapi_function_astack" not in ws.scope
            events.append("ws_req_teardown")

    app = FastAPI()

    @app.websocket("/ws-ok")
    async def ws_ok(
        websocket: WebSocket,
        background_tasks: BackgroundTasks,
        _fn: Annotated[AsyncExitStack, Depends(ws_fn_dep, scope="function")],
        _req: Annotated[AsyncExitStack, Depends(ws_req_dep, scope="request")],
    ) -> None:
        await websocket.accept()
        background_tasks.add_task(events.append, "ws_bg_task")
        await websocket.close()

    @app.websocket("/ws-fail")
    async def ws_fail(
        websocket: WebSocket,
        _fn: Annotated[AsyncExitStack, Depends(ws_fn_dep, scope="function")],
        _req: Annotated[AsyncExitStack, Depends(ws_req_dep, scope="request")],
    ) -> None:
        await websocket.accept()
        raise RuntimeError("ws boom")

    async def run() -> None:
        # Normal WebSocket with BackgroundTasks: function teardown -> bg -> request teardown -> popped
        events.clear()
        scope_ok = _make_ws_scope("/ws-ok")
        sent = await _run_ws_asgi(app, scope_ok)
        assert any(m["type"] == "websocket.accept" for m in sent)
        assert "fastapi_inner_astack" not in scope_ok
        assert "fastapi_function_astack" not in scope_ok
        assert events == ["ws_fn_teardown", "ws_bg_task", "ws_req_teardown"]

        # Exception in WebSocket pops both stacks
        events.clear()
        scope_fail = _make_ws_scope("/ws-fail")
        with pytest.raises(RuntimeError, match="ws boom"):
            await _run_ws_asgi(app, scope_fail)
        assert "fastapi_inner_astack" not in scope_fail
        assert "fastapi_function_astack" not in scope_fail
        assert events == ["ws_fn_teardown", "ws_req_teardown"]

        # Pre-existing outer stacks (nested mount / wrapper) are preserved and usable
        async with (
            AsyncExitStack() as outer_req,
            AsyncExitStack() as outer_fn,
        ):
            ws_nested_events: list[str] = []
            scope_nested = _make_ws_scope(
                "/ws-ok",
                fastapi_inner_astack=outer_req,
                fastapi_function_astack=outer_fn,
            )
            # Note: ws_req_dep checks "fastapi_function_astack" not in ws.scope, so test with a clean nested app
            inner_ws_app = FastAPI()

            @inner_ws_app.websocket("/nested")
            async def nested_ws(websocket: WebSocket) -> None:
                assert websocket.scope["fastapi_inner_astack"] is not outer_req
                assert websocket.scope["fastapi_function_astack"] is not outer_fn
                await websocket.accept()
                await websocket.close()

            scope_nested["path"] = "/nested"
            await _run_ws_asgi(inner_ws_app, scope_nested)
            assert scope_nested["fastapi_inner_astack"] is outer_req
            assert scope_nested["fastapi_function_astack"] is outer_fn
            outer_fn.callback(ws_nested_events.append, "outer_fn")
            outer_req.callback(ws_nested_events.append, "outer_req")
        assert ws_nested_events == ["outer_fn", "outer_req"]

    anyio.run(run)


# ---------------------------------------------------------------------------
# 2. Starlette Route vs APIRoute child_scope & path_params preservation
# ---------------------------------------------------------------------------


def test_starlette_route_vs_api_route_scope_keys_and_path_params_copy() -> None:
    app = FastAPI()
    observed: dict[str, dict[str, Any]] = {}

    async def starlette_static(request: Request) -> JSONResponse:
        observed["starlette_static"] = {
            "has_route_key": "route" in request.scope,
            "endpoint": request.scope.get("endpoint"),
            "path_params": dict(request.scope.get("path_params", {})),
            "path_params_id": id(request.scope.get("path_params")),
        }
        return JSONResponse({"kind": "starlette_static"})

    async def starlette_dynamic(request: Request) -> JSONResponse:
        observed["starlette_dynamic"] = {
            "has_route_key": "route" in request.scope,
            "endpoint": request.scope.get("endpoint"),
            "path_params": dict(request.scope.get("path_params", {})),
            "path_params_id": id(request.scope.get("path_params")),
        }
        return JSONResponse({"kind": "starlette_dynamic"})

    app.add_route("/starlette-static", starlette_static, methods=["GET"])
    app.add_route("/starlette-dyn/{item_id:int}", starlette_dynamic, methods=["GET"])

    @app.get("/api-static")
    async def api_static(request: Request) -> dict[str, str]:
        observed["api_static"] = {
            "route": request.scope.get("route"),
            "endpoint": request.scope.get("endpoint"),
            "path_params": dict(request.scope.get("path_params", {})),
            "path_params_id": id(request.scope.get("path_params")),
        }
        return {"kind": "api_static"}

    @app.get("/api-dyn/{item_id}")
    async def api_dynamic(request: Request, item_id: int) -> dict[str, Any]:
        observed["api_dynamic"] = {
            "route": request.scope.get("route"),
            "endpoint": request.scope.get("endpoint"),
            "path_params": dict(request.scope.get("path_params", {})),
            "path_params_id": id(request.scope.get("path_params")),
        }
        return {"kind": "api_dynamic", "item_id": item_id}

    api_static_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/api-static"
    )
    api_dyn_route = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/api-dyn/{item_id}"
    )

    async def run() -> None:
        caller_params = {"tenant": "acme"}

        for path, key, expected_params in [
            ("/starlette-static", "starlette_static", {"tenant": "acme"}),
            (
                "/starlette-dyn/42",
                "starlette_dynamic",
                {"tenant": "acme", "item_id": 42},
            ),
            ("/api-static", "api_static", {"tenant": "acme"}),
            ("/api-dyn/7", "api_dynamic", {"tenant": "acme", "item_id": "7"}),
        ]:
            scope = _make_http_scope(path, path_params=caller_params)
            status, _, _ = await _run_http_asgi(app, scope)
            assert status == 200
            assert caller_params == {"tenant": "acme"}
            assert observed[key]["path_params"] == expected_params
            assert observed[key]["path_params_id"] != id(caller_params)

        assert observed["starlette_static"]["has_route_key"] is False
        assert observed["starlette_static"]["endpoint"] is starlette_static
        assert observed["starlette_dynamic"]["has_route_key"] is False
        assert observed["starlette_dynamic"]["endpoint"] is starlette_dynamic
        assert observed["api_static"]["route"] is api_static_route
        assert observed["api_static"]["endpoint"] is api_static
        assert observed["api_dynamic"]["route"] is api_dyn_route
        assert observed["api_dynamic"]["endpoint"] is api_dynamic

    anyio.run(run)


# ---------------------------------------------------------------------------
# 3. Exact priority, Match.PARTIAL (405 + Allow), & _match_plan stripping
# ---------------------------------------------------------------------------


def test_interleaved_priority_partial_405_and_match_plan_stripping() -> None:
    app = FastAPI()
    plan_seen_in_later_static: list[bool] = []
    plan_seen_in_later_dyn: list[bool] = []

    # Order:
    # 0: _IncludedRouter(prefix="/api") -> GET /api/shared, GET /api/dyn-conflict
    # 1: static APIRoute POST /api/shared (wins FULL after earlier _IncludedRouter PARTIAL!)
    # 2: dynamic APIRoute PUT /api/{name} (wins FULL after earlier _IncludedRouter PARTIAL!)
    # 3: static APIRoute GET /first-partial (PARTIAL on DELETE)
    # 4: _IncludedRouter(prefix="/first-partial") -> POST /first-partial (also PARTIAL on DELETE)
    # 5: dynamic APIRoute GET /dyn-first/{slug}
    # 6: static APIRoute GET /dyn-first/literal (MUST lose to idx 5 on GET, win on POST!)
    # 7: static APIRoute POST /dyn-first/literal
    inc_a = APIRouter(prefix="/api")

    @inc_a.get("/shared")
    def inc_a_get_shared() -> dict[str, str]:
        return {"winner": "inc_a"}

    app.include_router(inc_a)

    @app.post("/api/shared")
    def later_static_post_shared(request: Request) -> dict[str, str]:
        fastapi_scope = request.scope.get(_FASTAPI_SCOPE_KEY)
        has_plan = (
            isinstance(fastapi_scope, dict) and _FASTAPI_MATCH_PLAN_KEY in fastapi_scope
        )
        plan_seen_in_later_static.append(has_plan)
        return {"winner": "later_static"}

    @app.put("/api/{name}")
    def later_dyn_put(name: str, request: Request) -> dict[str, str]:
        fastapi_scope = request.scope.get(_FASTAPI_SCOPE_KEY)
        has_plan = (
            isinstance(fastapi_scope, dict) and _FASTAPI_MATCH_PLAN_KEY in fastapi_scope
        )
        plan_seen_in_later_dyn.append(has_plan)
        return {"winner": "later_dyn", "name": name}

    @app.get("/first-partial")
    def first_partial_get() -> dict[str, str]:
        return {"winner": "static_get"}

    inc_b = APIRouter()

    @inc_b.post("/first-partial")
    def inc_b_post() -> dict[str, str]:
        return {"winner": "inc_b_post"}

    app.include_router(inc_b)

    @app.get("/dyn-first/{slug}")
    def dyn_first_get(slug: str) -> dict[str, str]:
        return {"winner": "dyn", "slug": slug}

    @app.get("/dyn-first/literal")
    def static_after_dyn_get() -> dict[str, str]:
        return {"winner": "static_get"}

    @app.post("/dyn-first/literal")
    def static_after_dyn_post() -> dict[str, str]:
        return {"winner": "static_post"}

    client = TestClient(app)

    # Earlier _IncludedRouter returns PARTIAL -> later static wins FULL & _match_plan stripped
    r_post = client.post("/api/shared")
    assert r_post.status_code == 200
    assert r_post.json() == {"winner": "later_static"}
    assert plan_seen_in_later_static == [False]

    # Earlier _IncludedRouter returns PARTIAL -> later dynamic wins FULL & _match_plan stripped
    r_put = client.put("/api/shared")
    assert r_put.status_code == 200
    assert r_put.json() == {"winner": "later_dyn", "name": "shared"}
    assert plan_seen_in_later_dyn == [False]

    # Both _IncludedRouter (idx 0) and later static (idx 1) return PARTIAL on DELETE:
    # Earlier idx 0 (_IncludedRouter) MUST win Allow header ("GET", NOT "POST").
    r_del_shared = client.delete("/api/shared")
    assert r_del_shared.status_code == 405
    assert r_del_shared.headers["allow"] == "GET"

    # Earlier static (idx 3) and later _IncludedRouter (idx 4) both return PARTIAL on DELETE:
    # Earlier static MUST win Allow header ("GET", NOT "POST").
    r_del_first = client.delete("/first-partial")
    assert r_del_first.status_code == 405
    assert r_del_first.headers["allow"] == "GET"
    # Verify _match_plan is stripped before static 405 handle too (via raw ASGI)

    # Dynamic before static: GET /dyn-first/literal captured by dyn; POST wins static;
    # DELETE gets Allow from earlier dynamic route ("GET").
    assert client.get("/dyn-first/literal").json() == {
        "winner": "dyn",
        "slug": "literal",
    }
    assert client.post("/dyn-first/literal").json() == {"winner": "static_post"}
    r_del_dyn = client.delete("/dyn-first/literal")
    assert r_del_dyn.status_code == 405
    assert r_del_dyn.headers["allow"] == "GET"

    async def check_no_plan_on_405() -> None:
        scope = _make_http_scope("/first-partial", method="DELETE")
        status, _, _ = await _run_http_asgi(app, scope)
        assert status == 405
        fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY)
        assert not (
            isinstance(fastapi_scope, dict) and _FASTAPI_MATCH_PLAN_KEY in fastapi_scope
        )

    anyio.run(check_no_plan_on_405)


# ---------------------------------------------------------------------------
# 4. Monkey-patching guards (class & per-instance, including _IncludedRouter)
# ---------------------------------------------------------------------------


def test_monkey_patch_api_route_matches_post_warmup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/ping")
    def ping() -> dict[str, str]:
        return {"ok": "yes"}

    client = TestClient(app)
    # Warm up dispatch cache
    assert client.get("/ping").json() == {"ok": "yes"}

    calls: list[str] = []
    original_matches = APIRoute.matches

    def patched_matches(self: APIRoute, scope: Scope) -> tuple[Match, Scope]:
        calls.append(self.path)
        return original_matches(self, scope)

    monkeypatch.setattr(APIRoute, "matches", patched_matches)
    assert client.get("/ping").json() == {"ok": "yes"}
    assert "/ping" in calls


def test_monkey_patch_starlette_route_matches_top_level_and_included_router(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def top_plain(_request: Request) -> JSONResponse:
        return JSONResponse({"where": "top_plain"})

    app.add_route("/top-plain", top_plain, methods=["GET"])

    sub = APIRouter()

    async def sub_plain(_request: Request) -> JSONResponse:
        return JSONResponse({"where": "sub_plain"})

    sub.add_route("/plain", sub_plain, methods=["GET"])
    app.include_router(sub, prefix="/sub")

    inc_sub = next(r for r in app.routes if isinstance(r, _IncludedRouter))
    assert inc_sub._get_static_prefix() == "/sub/plain"

    client = TestClient(app)
    # Warm up both top-level dispatch cache and _IncludedRouter._static_prefix_cache
    assert client.get("/top-plain").json() == {"where": "top_plain"}
    assert client.get("/sub/plain").json() == {"where": "sub_plain"}
    assert client.get("/hijacked-anywhere").status_code == 404

    original_route_matches = starlette_routing.Route.matches

    def hijacked_route_matches(self: Route, scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] == "http" and scope["path"] == "/hijacked-anywhere":
            if self.path == "/sub/plain":
                return Match.FULL, {"endpoint": self.endpoint, "path_params": {}}
        return original_route_matches(self, scope)

    monkeypatch.setattr(starlette_routing.Route, "matches", hijacked_route_matches)

    # _IncludedRouter._get_static_prefix() MUST NOT prune "/hijacked-anywhere"
    # when starlette.routing.Route.matches is monkey-patched!
    r = client.get("/hijacked-anywhere")
    assert r.status_code == 200
    assert r.json() == {"where": "sub_plain"}


def test_monkey_patch_api_router_matches_post_warmup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    sub = APIRouter(prefix="/v1")

    @sub.get("/items")
    def items() -> dict[str, str]:
        return {"ok": "items"}

    app.include_router(sub)
    client = TestClient(app)
    # Warm up cache
    assert client.get("/v1/items").json() == {"ok": "items"}

    called: list[str] = []
    original_router_matches = APIRouter.matches

    def patched_router_matches(self: APIRouter, scope: Scope) -> tuple[Match, Scope]:
        called.append(scope.get("path", ""))
        return original_router_matches(self, scope)

    monkeypatch.setattr(APIRouter, "matches", patched_router_matches)
    assert client.get("/v1/items").json() == {"ok": "items"}
    assert "/v1/items" in called


def test_per_instance_route_matches_post_warmup_static_dynamic_and_included() -> None:
    # 1. Post-warmup per-instance patch on static route falls back to linear scan
    #    so earlier routes run in order!
    app = FastAPI()
    call_order: list[str] = []

    class RecordingRoute(BaseRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] == "http" and scope["path"] == "/target":
                call_order.append("earlier_custom")
            return Match.NONE, {}

    app.routes.append(RecordingRoute())

    @app.get("/target")
    def target_endpoint() -> dict[str, str]:
        return {"hit": "target"}

    @app.get("/dyn/{item_id}")
    def dyn_endpoint(item_id: str = "fallback") -> dict[str, str]:
        return {"hit": "dyn", "item_id": item_id}

    client = TestClient(app)
    # Warm up cache
    assert client.get("/target").json() == {"hit": "target"}
    assert client.get("/dyn/123").json() == {"hit": "dyn", "item_id": "123"}

    target_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/target"
    )
    dyn_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/dyn/{item_id}"
    )

    # Patch static route post-warmup
    call_order.clear()
    orig_target_matches = target_route.matches

    def custom_target_matches(scope: Scope) -> tuple[Match, Scope]:
        call_order.append("patched_static")
        return orig_target_matches(scope)

    target_route.__dict__["matches"] = custom_target_matches
    assert client.get("/target").json() == {"hit": "target"}
    assert call_order == ["earlier_custom", "patched_static"]

    # Patch dynamic route post-warmup to match a path OUTSIDE its original "/dyn/" prefix
    def custom_dyn_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] == "http" and scope["path"] == "/completely-elsewhere":
            return Match.FULL, {
                "endpoint": dyn_route.endpoint,
                "path_params": {"item_id": "patched"},
                "route": dyn_route,
            }
        return Match.NONE, {}

    dyn_route.__dict__["matches"] = custom_dyn_matches
    assert client.get("/completely-elsewhere").json() == {
        "hit": "dyn",
        "item_id": "patched",
    }

    # 2. _collect_router_static_prefix rejects "matches" in route.__dict__ on
    #    Route / APIWebSocketRoute / WebSocketRoute / Mount
    for kind in ("route", "api_ws", "ws", "mount"):
        sub_router = APIRouter(prefix="/guarded")
        if kind == "route":

            async def _r_ep(_req: Request) -> PlainTextResponse:
                return PlainTextResponse("ok")

            r_obj: BaseRoute = Route("/a", _r_ep, methods=["GET"])
        elif kind == "api_ws":

            async def _aws_ep(ws: WebSocket) -> None:
                await ws.accept()
                await ws.close()

            r_obj = APIWebSocketRoute("/a", _aws_ep)
        elif kind == "ws":

            async def _ws_ep(ws: WebSocket) -> None:
                await ws.accept()
                await ws.close()

            r_obj = WebSocketRoute("/a", _ws_ep)
        else:

            async def _mount_app(scope: Scope, receive: Receive, send: Send) -> None:
                resp = PlainTextResponse("mounted")
                await resp(scope, receive, send)

            r_obj = Mount("/a", app=_mount_app)

        r_obj.__dict__["matches"] = lambda _scope: (Match.NONE, {})
        sub_router.routes.append(r_obj)

        parent = FastAPI()
        parent.include_router(sub_router)
        inc = next(r for r in parent.routes if isinstance(r, _IncludedRouter))
        assert inc._get_static_prefix() is None, (
            f"Expected static prefix None for instance-patched {kind}"
        )


# ---------------------------------------------------------------------------
# 5. Regex / path edge cases, live methods/endpoint mutation, falsy methods
# ---------------------------------------------------------------------------


def test_regex_newline_ignorecase_alternation_live_mutation_and_falsy_methods() -> None:
    app = FastAPI()

    @app.get("/exact")
    def exact_route() -> dict[str, str]:
        return {"route": "exact"}

    @app.get("/ci")
    def case_insensitive_route() -> dict[str, str]:
        return {"route": "ci"}

    @app.get("/items/{item_id}")
    def alternating_route(request: Request) -> dict[str, str]:
        return {"route": "alt", "path": request.url.path}

    @app.get("/post-warmup-dyn/{item_id}")
    def post_warmup_dyn_route(request: Request) -> dict[str, str]:
        return {"route": "pw_dyn", "path": request.url.path}

    @app.get("/post-warmup-static")
    def post_warmup_static_route() -> dict[str, str]:
        return {"route": "pw_static"}

    @app.get("/live-mut")
    def live_mut_v1() -> dict[str, str]:
        return {"v": "1"}

    @app.get("/falsy-set")
    def falsy_set_route() -> dict[str, str]:
        return {"falsy": "set"}

    @app.get("/falsy-none/{item_id}")
    def falsy_none_route(item_id: str) -> dict[str, str]:
        return {"falsy": "none", "item_id": item_id}

    ci_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/ci"
    )
    ci_route.path_regex = re.compile(r"^/ci$", re.IGNORECASE)

    alt_route = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/items/{item_id}"
    )
    alt_route.path_regex = re.compile(r"^/items/foo|^/other$")

    falsy_set = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/falsy-set"
    )
    falsy_set.methods = set()

    falsy_none = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/falsy-none/{item_id}"
    )
    falsy_none.methods = None

    client = TestClient(app)

    # Pre-warmup mutated regexes (re.IGNORECASE + top-level | alternation)
    assert client.get("/CI").json() == {"route": "ci"}
    assert client.get("/other").json() == {"route": "alt", "path": "/other"}
    assert client.get("/items/foo").json() == {"route": "alt", "path": "/items/foo"}

    # Falsy methods (empty set & None) match ANY method as Match.FULL
    assert client.delete("/falsy-set").json() == {"falsy": "set"}
    assert client.patch("/falsy-set").json() == {"falsy": "set"}
    assert client.delete("/falsy-none/abc").json() == {
        "falsy": "none",
        "item_id": "abc",
    }

    # Warm up routes before post-warmup mutations
    assert client.get("/post-warmup-dyn/1").json() == {
        "route": "pw_dyn",
        "path": "/post-warmup-dyn/1",
    }
    assert client.get("/post-warmup-static").json() == {"route": "pw_static"}
    assert client.get("/live-mut").json() == {"v": "1"}
    assert client.post("/live-mut").status_code == 405

    # Post-warmup live mutation of route.methods and route.endpoint
    live_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/live-mut"
    )
    live_route.methods = {"POST"}

    async def live_mut_v2(request: Request) -> JSONResponse:
        return JSONResponse({"endpoint_name": request.scope["endpoint"].__name__})

    live_route.endpoint = live_mut_v2
    assert client.get("/live-mut").status_code == 405
    assert client.post("/live-mut").status_code == 200
    # Verify scope["endpoint"] reflects live route.endpoint mutation
    observed_ep: list[Any] = []

    async def inspect_live_endpoint() -> None:
        scope = _make_http_scope("/live-mut", method="POST")
        status, _, _ = await _run_http_asgi(app, scope)
        assert status == 200
        observed_ep.append(scope["endpoint"])

    anyio.run(inspect_live_endpoint)
    assert observed_ep == [live_mut_v2]

    # Post-warmup mutation of dynamic path_regex with alternation
    pw_dyn = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/post-warmup-dyn/{item_id}"
    )
    pw_dyn.path_regex = re.compile(r"^/post-warmup-dyn/x|^/pw-alt$")
    assert client.get("/pw-alt").json() == {"route": "pw_dyn", "path": "/pw-alt"}

    # Post-warmup mutation of static path_regex must not falsely match old path
    pw_static = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/post-warmup-static"
    )
    pw_static.path_regex = re.compile(r"^/never-matches-old$")
    assert client.get("/post-warmup-static").status_code == 404

    # Trailing "\n" in path falls back to linear scan matching Python re "$" semantics
    async def check_trailing_newline() -> None:
        scope = _make_http_scope("/exact\n")
        status, _, body = await _run_http_asgi(app, scope)
        assert status == 200
        assert b'"exact"' in body

    anyio.run(check_trailing_newline)


# ---------------------------------------------------------------------------
# 6. Scope, subclass, routes replacement, redirect_slashes, frontend,
#    form_limits, WebSocket skipping HTTP routes, and telemetry hook
# ---------------------------------------------------------------------------


def test_non_dict_fastapi_scope_and_effective_route_context_and_synthetic_scopes() -> (
    None
):
    app = FastAPI()

    async def plain_endpoint(_request: Request) -> JSONResponse:
        return JSONResponse({"plain": True})

    app.add_route("/plain", plain_endpoint, methods=["GET"])

    @app.get("/api")
    def api_endpoint() -> dict[str, bool]:
        return {"api": True}

    api_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/api"
    )

    class CustomEffCtx:
        def __init__(self, original_route: APIRoute) -> None:
            self.original_route = original_route
            self.matched_called = False

        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            self.matched_called = True
            if scope["path"] == "/override-via-eff":
                return Match.FULL, {"endpoint": api_endpoint, "path_params": {}}
            return Match.NONE, {}

        @property
        def methods(self) -> set[str]:
            return {"GET"}

        @property
        def app(self) -> ASGIApp:
            async def _app(scope: Scope, receive: Receive, send: Send) -> None:
                resp = JSONResponse({"from": "eff_ctx"})
                await resp(scope, receive, send)

            return _app

    async def run() -> None:
        # 1. Non-dict scope["fastapi"] does NOT crash on routing.Route, APIRoute, or 404
        scope_non_dict = _make_http_scope("/plain", fastapi="not-a-dict")
        status, _, body = await _run_http_asgi(app, scope_non_dict)
        assert status == 200
        assert b"true" in body

        scope_non_dict_api = _make_http_scope("/api", fastapi="not-a-dict")
        status_api, _, body_api = await _run_http_asgi(app, scope_non_dict_api)
        assert status_api == 200
        assert b'"api":true' in body_api

        scope_non_dict_404 = _make_http_scope("/missing", fastapi=12345)
        status_404, _, _ = await _run_http_asgi(app, scope_non_dict_404)
        assert status_404 == 404

        # 2. Pre-existing effective_route_context in scope["fastapi"] falls back to linear scan
        eff_ctx = CustomEffCtx(api_route)
        scope_eff = _make_http_scope(
            "/override-via-eff",
            fastapi={_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY: eff_ctx},
        )
        status_eff, _, body_eff = await _run_http_asgi(app, scope_eff)
        assert status_eff == 200
        assert b'"eff_ctx"' in body_eff
        assert eff_ctx.matched_called is True

        # 3. Synthetic HTTP scope missing "path" or missing "method"
        class SyntheticRoute(BaseRoute):
            def matches(self, scope: Scope) -> tuple[Match, Scope]:
                if scope["type"] == "http" and (
                    "path" not in scope or "method" not in scope
                ):
                    return Match.FULL, {}
                return Match.NONE, {}

            async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
                resp = JSONResponse(
                    {
                        "has_path": "path" in scope,
                        "has_method": "method" in scope,
                    }
                )
                await resp(scope, receive, send)

        synth_app = FastAPI()
        synth_app.routes.insert(0, SyntheticRoute())

        @synth_app.get("/other")
        def other() -> dict[str, str]:
            return {"other": "ok"}

        status_no_path, _, body_no_path = await _run_http_asgi(
            synth_app, {"type": "http", "method": "GET"}
        )
        assert status_no_path == 200
        assert b'"has_path":false' in body_no_path

        status_no_method, _, body_no_method = await _run_http_asgi(
            synth_app, {"type": "http", "path": "/anything"}
        )
        assert status_no_method == 200
        assert b'"has_method":false' in body_no_method

    anyio.run(run)


def test_api_router_subclass_skipping_super_init_and_direct_routes_replacement() -> (
    None
):
    async def ok_ep(_request: Request) -> JSONResponse:
        return JSONResponse({"ok": "subclass"})

    # Subclass A: completely skips APIRouter.__init__, sets _routes as plain list
    class PlainListRouter(APIRouter):
        def __init__(self, routes: list[BaseRoute]) -> None:
            self._routes = routes
            self.form_limits: dict[str, int] = {}
            self.redirect_slashes = False
            self._low_priority_routes: list[BaseRoute] = []
            self.default = PlainTextResponse("404", status_code=404)
            self.middleware_stack = self.app

    # Subclass B: calls starlette Router.__init__ (creates _TrackedRouteList via
    # APIRouter.routes.setter WITHOUT running APIRouter.__init__)
    class StarletteInitRouter(APIRouter):
        def __init__(self, routes: list[BaseRoute]) -> None:
            starlette_routing.Router.__init__(self, routes=routes)
            self.form_limits: dict[str, int] = {}
            self._low_priority_routes: list[BaseRoute] = []

    async def run() -> None:
        r_plain = PlainListRouter([Route("/a", ok_ep, methods=["GET"])])
        status, _, body = await _run_http_asgi(r_plain, _make_http_scope("/a"))
        assert status == 200
        assert b'"subclass"' in body
        assert r_plain._app_dispatch_state is None

        # Mutate plain list directly — must be seen immediately (not cached)
        r_plain._routes.append(Route("/b", ok_ep, methods=["GET"]))
        status_b, _, _ = await _run_http_asgi(r_plain, _make_http_scope("/b"))
        assert status_b == 200

        r_star = StarletteInitRouter([Route("/x", ok_ep, methods=["GET"])])
        status_x, _, _ = await _run_http_asgi(r_star, _make_http_scope("/x"))
        assert status_x == 200
        assert r_star._app_dispatch_state is not None
        r_star.routes.append(Route("/y", ok_ep, methods=["GET"]))
        status_y, _, _ = await _run_http_asgi(r_star, _make_http_scope("/y"))
        assert status_y == 200

    anyio.run(run)

    # Direct router.routes = [...] replacement invalidates cache and re-indexes
    app = FastAPI()

    @app.get("/old")
    def old_ep() -> dict[str, str]:
        return {"which": "old"}

    client = TestClient(app)
    assert client.get("/old").json() == {"which": "old"}
    old_state = app.router._app_dispatch_state
    assert old_state is not None

    new_routes: list[BaseRoute] = [
        APIRoute("/new", lambda: {"which": "new"}, methods=["GET"]),
    ]
    app.router.routes = new_routes
    assert client.get("/old").status_code == 404
    assert client.get("/new").json() == {"which": "new"}
    assert app.router._app_dispatch_state is not old_state

    # Bypassing property setter with plain list disables cache safely
    app.router.__dict__["_routes"] = [
        APIRoute("/bypassed", lambda: {"which": "bypassed"}, methods=["GET"]),
    ]
    assert client.get("/new").status_code == 404
    assert client.get("/bypassed").json() == {"which": "bypassed"}


def test_redirect_slashes_frontend_form_limits_websocket_skip_and_telemetry(
    tmp_path: Path,
) -> None:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "index.html").write_text("<h1>SPA</h1>", encoding="utf-8")

    app = FastAPI(form_limits={"max_fields": 1})
    app.frontend("/", directory=dist_dir)

    @app.get("/slash-target/")
    def slash_target() -> dict[str, str]:
        return {"slash": "ok"}

    @app.post("/form")
    def submit_form(a: Annotated[str, Form()]) -> dict[str, str]:
        return {"a": a}

    @app.get("/items/{item_id}")
    def read_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    # Add an HTTP route with instance-patched matches to ensure non_http_candidates keeps it
    ws_probe_hits: list[str] = []
    patched_http = APIRoute("/patched-http", lambda: {"ok": True}, methods=["GET"])

    def _probe_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] == "websocket":
            ws_probe_hits.append(scope["path"])
        return Match.NONE, {}

    patched_http.__dict__["matches"] = _probe_matches
    app.routes.append(patched_http)

    @app.websocket("/ws-direct")
    async def ws_direct(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("direct-ok")
        await websocket.close()

    ws_sub = APIRouter(prefix="/ws-sub")

    @ws_sub.websocket("/chat")
    async def ws_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("sub-ok")
        await websocket.close()

    app.include_router(ws_sub)

    client = TestClient(app)

    # 1. redirect_slashes preserved
    r_redir = client.get("/slash-target", follow_redirects=False)
    assert r_redir.status_code == 307
    assert r_redir.headers["location"].endswith("/slash-target/")
    assert client.get("/slash-target").json() == {"slash": "ok"}

    # 2. _FrontendRouteGroup fallback preserved
    r_spa = client.get("/unknown-spa-route", headers={"accept": "text/html"})
    assert r_spa.status_code == 200
    assert "<h1>SPA</h1>" in r_spa.text

    # 3. form_limits applied on fast path (1 field ok, 2 fields rejected with 400)
    assert client.post("/form", data={"a": "ok"}).json() == {"a": "ok"}
    r_too_many = client.post("/form", data={"a": "1", "b": "2"})
    assert r_too_many.status_code == 400

    # 4. WebSocket dispatch skips plain HTTP routes, keeps instance-patched HTTP route,
    #    and works for both direct and included WS routes
    state = app.router._app_dispatch_state
    assert state is not None
    # None of the plain unpatched APIRoute/Route instances should be in non_http_candidates
    assert all(
        not (type(r) in (APIRoute, Route) and "matches" not in r.__dict__)
        for r in state.non_http_candidates
    )
    assert patched_http in state.non_http_candidates

    with client.websocket_connect("/ws-direct") as ws:
        assert ws.receive_text() == "direct-ok"
    assert "/ws-direct" in ws_probe_hits

    with client.websocket_connect("/ws-sub/chat") as ws:
        assert ws.receive_text() == "sub-ok"

    # 5. Telemetry _route_selected hook still fires on fast path (static, dynamic, redirect, frontend)
    async def check_telemetry() -> None:
        # Static route
        t_static = _RequestTelemetry(span=None, span_method="GET")
        s_static = _make_http_scope("/slash-target/")
        s_static["fastapi.telemetry"] = t_static
        status, _, _ = await _run_http_asgi(app, s_static)
        assert status == 200
        assert t_static.route == "/slash-target/"

        # Dynamic route
        t_dyn = _RequestTelemetry(span=None, span_method="GET")
        s_dyn = _make_http_scope("/items/99")
        s_dyn["fastapi.telemetry"] = t_dyn
        status, _, _ = await _run_http_asgi(app, s_dyn)
        assert status == 200
        assert t_dyn.route == "/items/{item_id}"

        # Redirect slashes
        t_redir = _RequestTelemetry(span=None, span_method="GET")
        s_redir = _make_http_scope("/slash-target")
        s_redir["fastapi.telemetry"] = t_redir
        status, _, _ = await _run_http_asgi(app, s_redir)
        assert status == 307
        assert t_redir.route == "/slash-target/"

        # Frontend low-priority route
        t_fe = _RequestTelemetry(span=None, span_method="GET")
        s_fe = _make_http_scope("/spa-page", headers=[(b"accept", b"text/html")])
        s_fe["fastapi.telemetry"] = t_fe
        status, _, _ = await _run_http_asgi(app, s_fe)
        assert status == 200
        assert t_fe.route == "/{path}"

    anyio.run(check_telemetry)


def test_request_response_none_handler_raises_typeerror_and_fn_swallow_closes_request_dep() -> (
    None
):
    async def returns_none(_request: Request) -> Any:
        return None

    bad_asgi = request_response(cast(Any, returns_none))

    events: list[str] = []

    def req_dep() -> Iterator[None]:
        try:
            yield
            events.append("req_clean_exit")
        finally:
            events.append("req_finally")

    def fn_swallow_dep() -> Iterator[None]:
        try:
            yield
        except ValueError:
            events.append("fn_swallowed")

    app = FastAPI()

    @app.get("/swallow-with-req-dep")
    async def swallow_with_req_dep(
        _req: Annotated[None, Depends(req_dep, scope="request")],
        _fn: Annotated[None, Depends(fn_swallow_dep, scope="function")],
    ) -> dict[str, str]:
        raise ValueError("swallowed")

    async def run() -> None:
        # Returning None from handler preserves Starlette TypeError (not FastAPIError)
        # and still cleans up both scope stack keys.
        scope_none = _make_http_scope("/none")
        with pytest.raises(TypeError):
            await _run_http_asgi(bad_asgi, scope_none)
        assert "fastapi_inner_astack" not in scope_none
        assert "fastapi_function_astack" not in scope_none

        # Function-scope yield swallow alongside request-scope yield dep closes
        # request_stack cleanly without UnboundLocalError, raises FastAPIError,
        # and pops both scope keys.
        scope_swallow = _make_http_scope("/swallow-with-req-dep")
        with pytest.raises(FastAPIError, match="Response not awaited"):
            await _run_http_asgi(app, scope_swallow)
        assert events == ["fn_swallowed", "req_clean_exit", "req_finally"]
        assert "fastapi_inner_astack" not in scope_swallow
        assert "fastapi_function_astack" not in scope_swallow

    anyio.run(run)


def test_included_router_instance_patch_prefix_and_missing_method_synthetic_scope() -> (
    None
):
    app = FastAPI()
    sub = APIRouter(prefix="/api")

    @sub.get("/a")
    def route_a() -> dict[str, str]:
        return {"route": "a"}

    @sub.get("/c")
    def route_c() -> dict[str, str]:
        return {"route": "c"}

    app.include_router(sub)

    class CatchAllRoute(BaseRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            return Match.FULL, {}

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            resp = JSONResponse({"caught": True, "path": scope.get("path")})
            await resp(scope, receive, send)

    app.routes.append(CatchAllRoute())
    inc = next(r for r in app.routes if isinstance(r, _IncludedRouter))
    assert inc._get_static_prefix() == "/api/"

    async def run() -> None:
        # Warm up dispatch cache and static prefix cache
        status_ok, _, body_ok = await _run_http_asgi(app, _make_http_scope("/api/a"))
        assert status_ok == 200
        assert b'"a"' in body_ok

        # Synthetic HTTP scope matching "/api/" prefix but missing "method" must NOT
        # crash with KeyError('method') inside _IncludedRouter._match()
        status_nomethod, _, body_nomethod = await _run_http_asgi(
            app, {"type": "http", "path": "/api/b"}
        )
        assert status_nomethod == 200
        assert b'"caught":true' in body_nomethod

        # Patching "matches" directly on the _IncludedRouter instance invalidates
        # _get_static_prefix() immediately even after warmup.
        orig_matches = inc.matches

        def patched_inc_matches(scope: Scope) -> tuple[Match, Scope]:
            if scope.get("path") == "/hijacked-inc":
                return Match.FULL, {}
            return orig_matches(scope)

        inc.__dict__["matches"] = patched_inc_matches
        assert inc._get_static_prefix() is None

    anyio.run(run)


def test_preexisting_match_plan_restored_mounted_empty_route_path_and_multi_method_static() -> (
    None
):
    app = FastAPI(redirect_slashes=True)
    inc = APIRouter(prefix="/api")

    @inc.get("/shared")
    def inc_shared() -> dict[str, str]:
        return {"from": "inc"}

    app.include_router(inc)

    @app.post("/api/shared")
    def static_post_shared(request: Request) -> dict[str, str]:
        fastapi_scope = request.scope[_FASTAPI_SCOPE_KEY]
        assert fastapi_scope[_FASTAPI_MATCH_PLAN_KEY] == {"outer": "plan"}
        return {"from": "static_post"}

    @app.get("/multi")
    def multi_get() -> dict[str, str]:
        return {"method": "get"}

    @app.post("/multi")
    def multi_post() -> dict[str, str]:
        return {"method": "post"}

    @app.get("/slash-dir/")
    def slash_dir() -> dict[str, str]:
        return {"dir": "ok"}

    # Mounted sub-app testing root_path == path (empty route_path "") + redirect_slashes
    sub_app = FastAPI(redirect_slashes=True)

    @sub_app.get("/")
    def sub_root() -> dict[str, bool]:
        return {"sub_root": True}

    parent_app = FastAPI()
    parent_app.mount("/sub", sub_app)

    async def run() -> None:
        # 1. Pre-existing outer _match_plan restored by identity on every exit path
        for path, method, expected_status in [
            ("/api/shared", "GET", 200),
            ("/api/shared", "POST", 200),
            ("/api/shared", "DELETE", 405),
            ("/api/missing", "GET", 404),
            ("/slash-dir", "GET", 307),
        ]:
            sentinel_plan = {"outer": "plan"}
            scope = _make_http_scope(
                path,
                method=method,
                fastapi={"custom": 1, _FASTAPI_MATCH_PLAN_KEY: sentinel_plan},
            )
            status, _, _ = await _run_http_asgi(app, scope)
            assert status == expected_status
            assert scope[_FASTAPI_SCOPE_KEY]["custom"] == 1
            assert scope[_FASTAPI_SCOPE_KEY][_FASTAPI_MATCH_PLAN_KEY] is sentinel_plan

        # 2. Mounted sub-app with root_path == path (route_path == "") redirects to /sub/
        mount_scope = _make_http_scope("/sub")
        status_redir, headers_redir, _ = await _run_http_asgi(parent_app, mount_scope)
        assert status_redir == 307
        location = {k.lower(): v for k, v in headers_redir}[b"location"]
        assert location.endswith(b"/sub/")

        status_root, _, body_root = await _run_http_asgi(
            parent_app, _make_http_scope("/sub/")
        )
        assert status_root == 200
        assert b'"sub_root":true' in body_root

        # 3. Multi-method static path: patching POST /multi post-warmup does NOT
        #    invoke POST's patched matches on GET /multi, but DOES invoke it on POST /multi
        assert (await _run_http_asgi(app, _make_http_scope("/multi", "GET")))[0] == 200
        assert (await _run_http_asgi(app, _make_http_scope("/multi", "POST")))[0] == 200

        post_route = next(
            r
            for r in app.routes
            if isinstance(r, APIRoute)
            and r.path == "/multi"
            and r.methods is not None
            and "POST" in r.methods
        )
        post_patch_calls: list[str] = []
        orig_post_matches = post_route.matches

        def patched_post_matches(scope: Scope) -> tuple[Match, Scope]:
            post_patch_calls.append(scope["method"])
            return orig_post_matches(scope)

        post_route.__dict__["matches"] = patched_post_matches

        status_get, _, body_get = await _run_http_asgi(
            app, _make_http_scope("/multi", "GET")
        )
        assert status_get == 200
        assert b'"get"' in body_get
        assert post_patch_calls == []

        status_post, _, body_post = await _run_http_asgi(
            app, _make_http_scope("/multi", "POST")
        )
        assert status_post == 200
        assert b'"post"' in body_post
        assert post_patch_calls == ["POST"]

    anyio.run(run)


def test_concurrent_route_mutation_dispatch_state_consistency() -> None:
    app = FastAPI()

    @app.get("/stable")
    def stable() -> dict[str, bool]:
        return {"stable": True}

    barrier = threading.Barrier(3)
    errors: list[BaseException] = []

    def mutate_routes() -> None:
        try:
            barrier.wait()
            for i in range(150):
                app.routes.append(
                    APIRoute(
                        f"/ephemeral-{i % 16}",
                        lambda val=i: {"i": val},
                        methods=["GET"],
                    )
                )
                if len(app.routes) > 12:
                    app.routes.pop(5)
        except BaseException as exc:
            errors.append(exc)

    def read_dispatch_state() -> None:
        try:
            barrier.wait()
            for _ in range(300):
                state = app.router._get_app_dispatch_state(app.routes)
                assert state is not None
                assert "/stable" in state.static_http_routes
        except BaseException as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=mutate_routes),
        threading.Thread(target=read_dispatch_state),
        threading.Thread(target=read_dispatch_state),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []

    # After mutations settle, cached state MUST exactly reflect current app.routes
    settled_state = app.router._get_app_dispatch_state(app.routes)
    assert settled_state is not None
    assert app.router._app_dispatch_state is settled_state
    expected_api_paths = sorted(r.path for r in app.routes if isinstance(r, APIRoute))
    indexed_api_paths = sorted(
        r.path
        for entries in settled_state.static_http_routes.values()
        for (_, r, is_api, _) in entries
        if is_api
    )
    assert indexed_api_paths == expected_api_paths
