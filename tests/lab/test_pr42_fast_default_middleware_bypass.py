"""Deterministic red-to-green tests for PR #42 fast default middleware bypass.

Locks:
1. Zero outer default middleware / exception wrapper coroutine frames on
   default `FastAPI()` apps (`ServerErrorMiddleware`, `ExceptionTelemetryMiddleware`,
   `AppBodyLimitMiddleware`, `ExceptionMiddleware`, `wrap_app_handling_exceptions`,
   `AsyncExitStackMiddleware`, `Router.__call__`) plus elimination of the unused
   per-request `Request(scope, receive, send)` allocation in `ExceptionMiddleware`.
2. Full semantic parity for HTTP & WebSocket exceptions (`HTTPException`, status
   handlers, sync/async custom handlers, `RequestValidationError`,
   `WebSocketException`, `debug=True/False`, custom 500/`Exception` handlers,
   exceptions after `http.response.start`, exceptions inside exception handlers,
   `ExceptionTelemetryMiddleware._exception` hooks, and `fastapi_middleware_astack`
   execution, suppression, and nested restoration).
3. Full fallback parity for `user_middleware`, `max_body_size`, mounted sub-apps
   under parent `max_body_size`, `app.middleware_stack` reassignment, APM-style
   inner `.app` chain mutation, class `__call__` / `wrap_app_handling_exceptions`
   monkeypatches, `FastAPI` subclasses, and custom ASGI scope types.
"""

import asyncio
import cProfile
import pstats
from collections.abc import AsyncIterator, MutableMapping
from typing import Any

import anyio
import fastapi.middleware.asyncexitstack as astack_mod
import fastapi.telemetry._asgi as telem_asgi_mod
import pytest
import starlette.middleware.exceptions as starlette_exc_mw_mod
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketException
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.testclient import TestClient
from starlette.middleware.errors import ServerErrorMiddleware
from starlette.middleware.exceptions import ExceptionMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send


def _make_http_scope(
    path: str,
    *,
    method: str = "GET",
    headers: list[tuple[bytes, bytes]] | None = None,
    spec_version: str = "2.4",
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": headers if headers is not None else [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }


async def _call_http(
    app: ASGIApp,
    path: str,
    *,
    method: str = "GET",
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    extra_scope: dict[str, Any] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope = _make_http_scope(path, method=method, headers=headers)
    if extra_scope:
        scope.update(extra_scope)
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
# 1. cProfile Call-Count Lock (Honest RED before PR #42)
# ---------------------------------------------------------------------------


def test_pr42_cprofile_eliminates_default_middleware_wrapper_frames() -> None:
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    async def _drive() -> dict[str, int]:
        # Warm middleware stack + dispatch tables
        status, _, body = await _call_http(app, "/ping")
        assert status == 200
        assert body == b'{"ok":"yes"}'

        prof = cProfile.Profile()
        prof.enable()
        try:
            for _ in range(50):
                st, _, b = await _call_http(app, "/ping")
                assert st == 200
                assert b == b'{"ok":"yes"}'
        finally:
            prof.disable()

        pstats_obj: Any = pstats.Stats(prof)
        stats: dict[Any, Any] = pstats_obj.stats
        counts = {
            "server_error_mw": 0,
            "exc_telemetry_mw": 0,
            "body_limit_mw": 0,
            "exc_mw": 0,
            "wrap_app": 0,
            "astack_mw": 0,
            "router_call": 0,
            "request_init": 0,
        }
        for (filename, _line, funcname), stat_val in stats.items():
            ncalls = stat_val[1]
            norm = filename.replace("\\", "/")
            if (
                norm.endswith("starlette/middleware/errors.py")
                and funcname == "__call__"
            ):
                counts["server_error_mw"] += ncalls
            elif norm.endswith("fastapi/telemetry/_asgi.py") and funcname == "__call__":
                counts["exc_telemetry_mw"] += ncalls
            elif norm.endswith("fastapi/_body_limit.py") and funcname == "__call__":
                counts["body_limit_mw"] += ncalls
            elif (
                norm.endswith("starlette/middleware/exceptions.py")
                and funcname == "__call__"
            ):
                counts["exc_mw"] += ncalls
            elif (
                norm.endswith("starlette/_exception_handler.py")
                and funcname == "wrap_app_handling_exceptions"
            ):
                counts["wrap_app"] += ncalls
            elif (
                norm.endswith("fastapi/middleware/asyncexitstack.py")
                and funcname == "__call__"
            ):
                counts["astack_mw"] += ncalls
            elif norm.endswith("starlette/routing.py") and funcname == "__call__":
                counts["router_call"] += ncalls
            elif norm.endswith("starlette/requests.py") and funcname == "__init__":
                counts["request_init"] += ncalls
        return counts

    counts = anyio.run(_drive, backend="asyncio")
    assert counts == {
        "server_error_mw": 0,
        "exc_telemetry_mw": 0,
        "body_limit_mw": 0,
        "exc_mw": 0,
        "wrap_app": 0,
        "astack_mw": 0,
        "router_call": 0,
        # PR #42 cut Request.__init__ + HTTPConnection.__init__ from 200 to 100;
        # PR #57 fused direct HTTP dispatch eliminates Request.__init__ completely (0).
        "request_init": 0,
    }, counts


# ---------------------------------------------------------------------------
# 2. Exception, Debug, 500, WebSocket, and AsyncExitStack Parity
# ---------------------------------------------------------------------------


def test_pr42_exception_debug_500_websocket_and_astack_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _SyncErr(Exception):
        pass

    class _AsyncErr(Exception):
        pass

    class _HandlerBoom(Exception):
        pass

    observed_telem_excs: list[type[BaseException]] = []
    orig_telem_exc = telem_asgi_mod._exception

    def _spy_telem_exc(*, scope: Scope, exc: Exception) -> None:
        observed_telem_excs.append(type(exc))
        orig_telem_exc(scope=scope, exc=exc)

    monkeypatch.setattr(telem_asgi_mod, "_exception", _spy_telem_exc)

    app = FastAPI()

    @app.exception_handler(418)
    async def handle_418(request: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse({"teapot": exc.detail}, status_code=418)

    @app.exception_handler(_SyncErr)
    def handle_sync_err(request: Request, exc: _SyncErr) -> PlainTextResponse:
        return PlainTextResponse(f"sync:{exc}", status_code=409)

    @app.exception_handler(_AsyncErr)
    async def handle_async_err(request: Request, exc: _AsyncErr) -> PlainTextResponse:
        return PlainTextResponse(f"async:{exc}", status_code=422)

    @app.exception_handler(_HandlerBoom)
    async def handle_boom(request: Request, exc: _HandlerBoom) -> PlainTextResponse:
        raise ValueError("handler-exploded")

    @app.get("/418")
    async def ep_418() -> dict[str, str]:
        raise HTTPException(status_code=418, detail="brew")

    @app.get("/sync-err")
    async def ep_sync_err() -> dict[str, str]:
        raise _SyncErr("bad")

    @app.get("/async-err")
    async def ep_async_err() -> dict[str, str]:
        raise _AsyncErr("oops")

    @app.get("/handler-boom")
    async def ep_handler_boom() -> dict[str, str]:
        raise _HandlerBoom("trigger")

    @app.get("/unhandled")
    async def ep_unhandled() -> dict[str, str]:
        raise RuntimeError("unhandled-500")

    @app.get("/val/{item_id}")
    async def ep_val(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    @app.get("/handled-after-start", response_class=StreamingResponse)
    async def ep_handled_after_start() -> AsyncIterator[bytes]:
        yield b"started\n"
        raise HTTPException(status_code=400, detail="too-late")

    @app.get("/unhandled-after-start", response_class=StreamingResponse)
    async def ep_unhandled_after_start() -> AsyncIterator[bytes]:
        yield b"started\n"
        raise RuntimeError("boom-after-start")

    astack_events: list[str] = []

    @app.get("/astack-ok")
    async def ep_astack_ok(request: Request) -> dict[str, str]:
        async def _cb() -> None:
            astack_events.append("cb_ok")

        request.scope["fastapi_middleware_astack"].push_async_callback(_cb)
        return {"ok": "1"}

    @app.get("/astack-suppress")
    async def ep_astack_suppress(request: Request) -> dict[str, str]:
        class _SuppressCM:
            async def __aenter__(self) -> None:
                return None

            async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
                astack_events.append(f"suppressed:{exc_type.__name__}")
                return True

        await request.scope["fastapi_middleware_astack"].enter_async_context(
            _SuppressCM()
        )
        raise RuntimeError("should-be-suppressed")

    @app.websocket("/ws-exc")
    async def ws_exc(ws: WebSocket) -> None:
        await ws.accept()
        raise WebSocketException(code=1008, reason="policy")

    @app.websocket("/ws-boom")
    async def ws_boom(ws: WebSocket) -> None:
        await ws.accept()
        raise RuntimeError("ws-unhandled")

    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/418").status_code == 418
        assert client.get("/418").json() == {"teapot": "brew"}
        assert client.get("/404-missing").status_code == 404
        assert client.get("/val/not-int").status_code == 422

        r_sync = client.get("/sync-err")
        assert r_sync.status_code == 409
        assert r_sync.text == "sync:bad"

        r_async = client.get("/async-err")
        assert r_async.status_code == 422
        assert r_async.text == "async:oops"

        r_500 = client.get("/unhandled")
        assert r_500.status_code == 500
        assert r_500.text == "Internal Server Error"

        r_hb = client.get("/handler-boom")
        assert r_hb.status_code == 500
        assert r_hb.text == "Internal Server Error"

        r_as = client.get("/astack-ok")
        assert r_as.status_code == 200
        assert astack_events == ["cb_ok"]

    assert RuntimeError in observed_telem_excs
    assert ValueError in observed_telem_excs

    # Test unhandled exception re-raises with raise_server_exceptions=True
    with TestClient(app, raise_server_exceptions=True) as client_raise:
        with pytest.raises(RuntimeError, match="unhandled-500"):
            client_raise.get("/unhandled")
        with pytest.raises(ValueError, match="handler-exploded"):
            client_raise.get("/handler-boom")

    # Handled exception after http.response.start raises RuntimeError caused by HTTPException
    async def _run_after_start() -> None:
        starts_seen = 0

        async def _drive_path(path: str) -> BaseException | None:
            nonlocal starts_seen
            starts_seen = 0
            scope = _make_http_scope(path)
            sent_req = False

            async def receive() -> MutableMapping[str, Any]:
                nonlocal sent_req
                if not sent_req:
                    sent_req = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                return {"type": "http.disconnect"}

            async def send(message: MutableMapping[str, Any]) -> None:
                nonlocal starts_seen
                if message["type"] == "http.response.start":
                    starts_seen += 1

            try:
                await app(scope, receive, send)
            except BaseException as exc:
                return exc
            return None

        exc1 = await _drive_path("/handled-after-start")
        assert starts_seen == 1
        assert isinstance(exc1, RuntimeError)
        assert "response already started" in str(exc1)
        assert isinstance(exc1.__cause__, HTTPException)

        exc2 = await _drive_path("/unhandled-after-start")
        assert starts_seen == 1
        assert isinstance(exc2, RuntimeError)
        assert str(exc2) == "boom-after-start"

        # AsyncExitStack suppression prevents ExceptionMiddleware / ServerErrorMiddleware
        astack_events.clear()
        scope_sup = _make_http_scope("/astack-suppress")
        sent_sup = False

        async def recv_sup() -> MutableMapping[str, Any]:
            nonlocal sent_sup
            if not sent_sup:
                sent_sup = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send_sup(_msg: MutableMapping[str, Any]) -> None:
            return None

        await app(scope_sup, recv_sup, send_sup)
        assert astack_events == ["suppressed:RuntimeError"]
        assert "fastapi_middleware_astack" not in scope_sup

    anyio.run(_run_after_start, backend="asyncio")

    # WebSocket handled WebSocketException and unhandled RuntimeError
    with TestClient(app) as ws_client:
        with ws_client.websocket_connect("/ws-exc") as ws:
            msg = ws.receive()
            assert msg["type"] == "websocket.close"
            assert msg["code"] == 1008
        with pytest.raises(RuntimeError, match="ws-unhandled"):
            with ws_client.websocket_connect("/ws-boom") as ws:
                ws.receive()

    # debug=True returns traceback HTML and plain text
    debug_app = FastAPI(debug=True)

    @debug_app.get("/dbg")
    async def dbg_ep() -> dict[str, str]:
        raise ZeroDivisionError("dbg-zero")

    with TestClient(debug_app, raise_server_exceptions=False) as dbg_client:
        r_txt = dbg_client.get("/dbg", headers={"accept": "text/plain"})
        assert r_txt.status_code == 500
        assert "ZeroDivisionError: dbg-zero" in r_txt.text

        r_html = dbg_client.get("/dbg", headers={"accept": "text/html"})
        assert r_html.status_code == 500
        assert "text/html" in r_html.headers["content-type"]
        assert "ZeroDivisionError" in r_html.text

    # Custom 500 / Exception handlers (async and sync)
    for is_async_handler in (True, False):
        custom500_app = FastAPI()
        if is_async_handler:

            @custom500_app.exception_handler(500)
            async def custom_500_async(
                request: Request, exc: Exception
            ) -> JSONResponse:
                return JSONResponse({"custom500": f"async:{exc}"}, status_code=500)

        else:

            @custom500_app.exception_handler(Exception)
            def custom_500_sync(request: Request, exc: Exception) -> JSONResponse:
                return JSONResponse({"custom500": f"sync:{exc}"}, status_code=500)

        @custom500_app.get("/fail")
        async def fail_ep() -> dict[str, str]:
            raise RuntimeError("kaboom")

        with TestClient(custom500_app, raise_server_exceptions=False) as c500:
            resp = c500.get("/fail")
            assert resp.status_code == 500
            expected = "async:kaboom" if is_async_handler else "sync:kaboom"
            assert resp.json() == {"custom500": expected}


# ---------------------------------------------------------------------------
# 3. Fallback Parity: User Middleware, Body Limits, Mounted Apps, Patches
# ---------------------------------------------------------------------------


def test_pr42_fallbacks_user_middleware_body_limit_mounted_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A. User middleware runs normally
    app_mw = FastAPI()
    mw_seen: list[str] = []

    class _HeaderMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                mw_seen.append(scope["path"])
            await self.app(scope, receive, send)

    app_mw.add_middleware(_HeaderMW)

    @app_mw.get("/mw")
    async def ep_mw() -> dict[str, str]:
        return {"ok": "mw"}

    with TestClient(app_mw) as c_mw:
        assert c_mw.get("/mw").json() == {"ok": "mw"}
    assert mw_seen == ["/mw"]

    # B. App-level max_body_size AND mounted sub-app inheriting parent max_body_size
    parent_app = FastAPI(max_body_size=16)
    sub_app = FastAPI()

    @parent_app.post("/p")
    async def parent_post(request: Request) -> dict[str, int]:
        return {"len": len(await request.body())}

    @sub_app.post("/s")
    async def sub_post(request: Request) -> dict[str, int]:
        return {"len": len(await request.body())}

    parent_app.mount("/sub", sub_app)

    with TestClient(parent_app) as c_lim:
        assert c_lim.post("/p", content=b"12345").status_code == 200
        assert c_lim.post("/p", content=b"x" * 64).status_code == 413
        assert c_lim.post("/sub/s", content=b"12345").status_code == 200
        assert c_lim.post("/sub/s", content=b"x" * 64).status_code == 413

    # C. Direct reassignment of app.middleware_stack and APM inner .app mutation
    app_reassign = FastAPI()

    @app_reassign.get("/ok")
    async def ep_ok() -> dict[str, str]:
        return {"ok": "1"}

    with TestClient(app_reassign) as c_re:
        assert c_re.get("/ok").status_code == 200
        inner_calls = 0
        orig_stack: Any = app_reassign.middleware_stack
        assert orig_stack is not None
        orig_inner = orig_stack.app

        async def _apm_inner(scope: Scope, receive: Receive, send: Send) -> None:
            nonlocal inner_calls
            inner_calls += 1
            await orig_inner(scope, receive, send)

        orig_stack.app = _apm_inner
        assert c_re.get("/ok").status_code == 200
        assert inner_calls == 1

        outer_calls = 0

        async def _custom_outer(scope: Scope, receive: Receive, send: Send) -> None:
            nonlocal outer_calls
            outer_calls += 1
            await orig_stack(scope, receive, send)

        app_reassign.middleware_stack = _custom_outer
        assert c_re.get("/ok").status_code == 200
        assert outer_calls == 1

    # D. Monkeypatching ServerErrorMiddleware.__call__, ExceptionMiddleware.__call__,
    #    wrap_app_handling_exceptions, and AsyncExitStackMiddleware's AsyncExitStack
    app_patch = FastAPI()

    @app_patch.get("/p")
    async def ep_p() -> dict[str, str]:
        return {"p": "1"}

    with TestClient(app_patch) as c_p:
        assert c_p.get("/p").status_code == 200

        # 1. ServerErrorMiddleware.__call__
        se_hits = 0
        orig_se_call = ServerErrorMiddleware.__call__

        async def _spy_se(
            self: ServerErrorMiddleware, scope: Scope, receive: Receive, send: Send
        ) -> None:
            nonlocal se_hits
            se_hits += 1
            await orig_se_call(self, scope, receive, send)

        with monkeypatch.context() as mp:
            mp.setattr(ServerErrorMiddleware, "__call__", _spy_se)
            assert c_p.get("/p").status_code == 200
        assert se_hits == 1

        # 2. ExceptionMiddleware.__call__
        em_hits = 0
        orig_em_call = ExceptionMiddleware.__call__

        async def _spy_em(
            self: ExceptionMiddleware, scope: Scope, receive: Receive, send: Send
        ) -> None:
            nonlocal em_hits
            em_hits += 1
            await orig_em_call(self, scope, receive, send)

        with monkeypatch.context() as mp:
            mp.setattr(ExceptionMiddleware, "__call__", _spy_em)
            assert c_p.get("/p").status_code == 200
        assert em_hits == 1

        # 3. starlette.middleware.exceptions.wrap_app_handling_exceptions
        wrap_hits = 0
        orig_wrap = starlette_exc_mw_mod.wrap_app_handling_exceptions

        def _spy_wrap(app_arg: ASGIApp, conn: Any) -> ASGIApp:
            nonlocal wrap_hits
            wrap_hits += 1
            return orig_wrap(app_arg, conn)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_exc_mw_mod, "wrap_app_handling_exceptions", _spy_wrap)
            assert c_p.get("/p").status_code == 200
        assert wrap_hits == 1

        # 4. fastapi.middleware.asyncexitstack.AsyncExitStack
        custom_stack_hits = 0
        orig_astack = astack_mod.AsyncExitStack

        class _TrackedStack(orig_astack):
            async def __aenter__(self) -> "_TrackedStack":
                nonlocal custom_stack_hits
                custom_stack_hits += 1
                return await super().__aenter__()

        with monkeypatch.context() as mp:
            mp.setattr(astack_mod, "AsyncExitStack", _TrackedStack)
            assert c_p.get("/p").status_code == 200
        assert custom_stack_hits == 1

    # E. FastAPI subclass overriding build_middleware_stack falls back cleanly
    sub_build_calls = 0

    class _CustomFastAPI(FastAPI):
        def build_middleware_stack(self) -> ASGIApp:
            nonlocal sub_build_calls
            sub_build_calls += 1
            return super().build_middleware_stack()

    sub_cls_app = _CustomFastAPI()

    @sub_cls_app.get("/sub")
    async def sub_ep() -> dict[str, str]:
        return {"sub": "ok"}

    with TestClient(sub_cls_app) as c_sub:
        assert c_sub.get("/sub").json() == {"sub": "ok"}
    assert sub_build_calls == 1

    # F. Custom non-http/non-websocket scope type falls back cleanly
    custom_scope_seen: list[str] = []
    app_scope = FastAPI()

    async def _custom_router(scope: Scope, receive: Receive, send: Send) -> None:
        custom_scope_seen.append(scope["type"])

    async def _custom_receive() -> Message:
        return {"type": "custom.recv"}

    async def _custom_send(_m: Message) -> None:
        return None

    app_scope_any: Any = app_scope
    app_scope_any.router = _custom_router
    asyncio.run(app_scope({"type": "custom.protocol"}, _custom_receive, _custom_send))
    assert custom_scope_seen == ["custom.protocol"]
