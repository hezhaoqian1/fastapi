from __future__ import annotations

import asyncio
import cProfile
import gc
import pstats
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from contextvars import ContextVar
from typing import Any

import fastapi.applications as fastapi_apps
import fastapi.middleware.asyncexitstack as astack_mw_mod
import pytest
from fastapi import APIRouter, Depends, FastAPI, HTTPException, WebSocket
from fastapi.middleware.asyncexitstack import AsyncExitStackMiddleware
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.telemetry._asgi import ExceptionTelemetryMiddleware
from pydantic import BaseModel
from starlette.middleware.cors import CORSMiddleware
from starlette.middleware.errors import ServerErrorMiddleware
from starlette.middleware.exceptions import ExceptionMiddleware
from starlette.middleware.gzip import GZipMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.testclient import TestClient
from starlette.types import ASGIApp, Message, Receive, Scope, Send

_REQ_CTX_VAR: ContextVar[str] = ContextVar("pr64_req_ctx", default="unset")
_BEARER = HTTPBearer()


class _PayloadIn(BaseModel):
    name: str
    count: int


async def _raw_asgi_http(
    app: ASGIApp,
    method: str,
    path: str,
    *,
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": headers or [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent_body = False
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> Message:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(msg: Message) -> None:
        nonlocal status
        if msg["type"] == "http.response.start":
            status = msg["status"]
            resp_headers.extend((k.lower(), v) for k, v in msg.get("headers", []))
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def test_pr64_cors_middleware_full_matrix_parity() -> None:
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://a.example", "https://b.example"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    api = APIRouter(prefix="/api")

    @api.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @api.get("/single/{item_id}")
    async def single(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    @api.get("/orgs/{org}/items/{item_id}")
    async def multi2(org: str, item_id: int) -> dict[str, Any]:
        return {"org": org, "id": item_id}

    @api.post("/items")
    async def create_item(payload: _PayloadIn) -> dict[str, Any]:
        return {"name": payload.name, "count": payload.count}

    @api.get("/auth")
    async def auth_ep(
        creds: HTTPAuthorizationCredentials = Depends(_BEARER),
    ) -> dict[str, str]:
        return {"tok": creds.credentials}

    @api.get("/http-404")
    async def raise_404() -> dict[str, str]:
        raise HTTPException(status_code=404, detail="missing-item")

    @api.get("/boom-500")
    async def boom_500() -> dict[str, str]:
        raise RuntimeError("unhandled-boom")

    app.include_router(api)

    client = TestClient(app, raise_server_exceptions=False)
    h_a = {"origin": "https://a.example"}
    h_b = {"origin": "https://b.example"}

    # Alternating origins verify no cross-request header mutation/leakage
    for origin_hdr, expected_origin in [
        (h_a, "https://a.example"),
        (h_b, "https://b.example"),
        (h_a, "https://a.example"),
    ]:
        r_h = client.get("/api/health", headers=origin_hdr)
        assert r_h.status_code == 200
        assert r_h.json() == {"status": "ok"}
        assert r_h.headers["access-control-allow-origin"] == expected_origin
        assert r_h.headers["access-control-allow-credentials"] == "true"

    # Without Origin header: no CORS allow-origin header
    r_no_orig = client.get("/api/health")
    assert r_no_orig.status_code == 200
    assert "access-control-allow-origin" not in r_no_orig.headers

    # Single-param, multi-param, POST JSON
    r_sp = client.get("/api/single/7", headers=h_a)
    assert r_sp.status_code == 200 and r_sp.json() == {"id": 7}
    assert r_sp.headers["access-control-allow-origin"] == "https://a.example"

    r_mp = client.get("/api/orgs/acme/items/9", headers=h_b)
    assert r_mp.status_code == 200 and r_mp.json() == {"org": "acme", "id": 9}
    assert r_mp.headers["access-control-allow-origin"] == "https://b.example"

    r_post = client.post("/api/items", json={"name": "box", "count": 3}, headers=h_a)
    assert r_post.status_code == 200 and r_post.json() == {"name": "box", "count": 3}
    assert r_post.headers["access-control-allow-origin"] == "https://a.example"

    # Preflight OPTIONS short-circuit
    r_opt = client.options(
        "/api/items",
        headers={
            "origin": "https://a.example",
            "access-control-request-method": "POST",
        },
    )
    assert r_opt.status_code == 200
    assert r_opt.headers["access-control-allow-origin"] == "https://a.example"

    # Handled errors (401, 404 route-not-found, 404 endpoint, 405, 422) MUST include CORS headers
    for resp, exp_code in [
        (client.get("/api/auth", headers=h_a), 401),
        (client.get("/api/no-such-route", headers=h_a), 404),
        (client.get("/api/http-404", headers=h_a), 404),
        (client.delete("/api/health", headers=h_a), 405),
        (
            client.post("/api/items", json={"name": "x", "count": "bad"}, headers=h_a),
            422,
        ),
    ]:
        assert resp.status_code == exp_code
        assert resp.headers["access-control-allow-origin"] == "https://a.example"

    # Unhandled 500 MUST NOT include CORS headers and MUST re-raise when raise_server_exceptions=True
    r_500 = client.get("/api/boom-500", headers=h_a)
    assert r_500.status_code == 500
    assert "access-control-allow-origin" not in r_500.headers

    with pytest.raises(RuntimeError, match="unhandled-boom"):
        TestClient(app, raise_server_exceptions=True).get("/api/boom-500", headers=h_a)


def test_pr64_outer_vs_inner_exception_boundary_and_started_tracking_parity() -> None:
    # 1. User middleware raising HTTPException(403) BEFORE calling inner app -> MUST hit ServerErrorMiddleware (500), NOT ExceptionMiddleware!
    app_outer_http_exc = FastAPI()
    custom_500_called: list[str] = []

    @app_outer_http_exc.exception_handler(500)
    async def _custom_500(request: Request, exc: Exception) -> JSONResponse:
        custom_500_called.append(type(exc).__name__)
        return JSONResponse(
            {"caught_by": "server_error", "type": type(exc).__name__}, status_code=500
        )

    class _RaiseHTTPInUserMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http" and scope["path"] == "/mw-raise-403":
                raise HTTPException(status_code=403, detail="from-user-mw")
            await self.app(scope, receive, send)

    app_outer_http_exc.add_middleware(_RaiseHTTPInUserMW)

    @app_outer_http_exc.get("/ok")
    async def _ok1() -> dict[str, bool]:
        return {"ok": True}

    c1 = TestClient(app_outer_http_exc, raise_server_exceptions=False)
    assert c1.get("/ok").json() == {"ok": True}
    r_403_as_500 = c1.get("/mw-raise-403")
    assert r_403_as_500.status_code == 500
    assert r_403_as_500.json() == {"caught_by": "server_error", "type": "HTTPException"}
    assert custom_500_called == ["HTTPException"]

    # 2. User middleware wrapping receive() and raising HTTPException(422) during route body read -> MUST return 422 via inner ExceptionMiddleware!
    app_recv = FastAPI()

    class _RaiseInReceiveMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            async def _bad_receive() -> Message:
                raise HTTPException(status_code=422, detail="bad-receive")

            await self.app(scope, _bad_receive, send)

    app_recv.add_middleware(_RaiseInReceiveMW)

    @app_recv.post("/body")
    async def _body_ep(payload: _PayloadIn) -> dict[str, Any]:
        return {"name": payload.name}

    r_recv = TestClient(app_recv).post("/body", json={"name": "a", "count": 1})
    assert r_recv.status_code == 422
    assert r_recv.json() == {"detail": "bad-receive"}

    # 3. User middleware swallowing unhandled ValueError from route and returning 503 -> outer ServerErrorMiddleware MUST NOT fire
    app_swallow = FastAPI()
    outer_500_hits = 0

    @app_swallow.exception_handler(500)
    async def _outer_500_spy(request: Request, exc: Exception) -> PlainTextResponse:
        nonlocal outer_500_hits
        outer_500_hits += 1
        return PlainTextResponse("outer-500", status_code=500)

    class _SwallowErrMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            try:
                await self.app(scope, receive, send)
            except ValueError:
                resp = JSONResponse({"swallowed": True}, status_code=503)
                await resp(scope, receive, send)

    app_swallow.add_middleware(_SwallowErrMW)

    @app_swallow.get("/fail-val")
    async def _fail_val() -> dict[str, bool]:
        raise ValueError("swallow-me")

    r_sw = TestClient(app_swallow).get("/fail-val")
    assert r_sw.status_code == 503
    assert r_sw.json() == {"swallowed": True}
    assert outer_500_hits == 0

    # 4. Route raising handled HTTPException AFTER response started (streaming) -> RuntimeError("Caught handled exception, but response already started.")
    app_started = FastAPI()
    app_started.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )

    class _PostStartHTTPExcResponse(Response):
        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"text/plain")],
                }
            )
            raise HTTPException(status_code=418, detail="too-late")

    @app_started.get("/late-exc")
    async def _late_exc() -> Response:
        return _PostStartHTTPExcResponse()

    with pytest.raises(
        RuntimeError, match="Caught handled exception, but response already started"
    ):
        asyncio.run(_raw_asgi_http(app_started, "GET", "/late-exc"))


def test_pr64_gzip_trustedhost_basehttp_stacked_and_closure_middlewares_parity() -> (
    None
):
    # 1. Stacked TrustedHost + GZip + CORS + closure-based middleware (no .app attribute!)
    app = FastAPI()
    closure_hits: list[str] = []

    def _closure_mw_factory(inner: ASGIApp) -> ASGIApp:
        async def _asgi(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                closure_hits.append(scope["path"])
            await inner(scope, receive, send)

        return _asgi

    app.add_middleware(
        CORSMiddleware, allow_origins=["https://ok.example"], allow_methods=["*"]
    )
    app.add_middleware(GZipMiddleware, minimum_size=50)
    app.add_middleware(_closure_mw_factory)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["testserver"])

    @app.get("/big")
    async def big_json() -> dict[str, Any]:
        return {"items": [{"k": i, "v": "payload-" * 5} for i in range(10)]}

    @app.get("/stream-mw")
    async def stream_mw() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"hello-"
            yield b"world"

        return StreamingResponse(_gen(), media_type="text/plain")

    c = TestClient(app)
    r_big = c.get("/big", headers={"origin": "https://ok.example"})
    assert r_big.status_code == 200
    assert len(r_big.json()["items"]) == 10
    assert r_big.headers["access-control-allow-origin"] == "https://ok.example"
    assert "/big" in closure_hits

    r_stream = c.get("/stream-mw", headers={"origin": "https://ok.example"})
    assert r_stream.status_code == 200
    assert r_stream.text == "hello-world"
    assert r_stream.headers["access-control-allow-origin"] == "https://ok.example"

    r_bad_host = c.get("/big", headers={"host": "evil.example"})
    assert r_bad_host.status_code == 400

    # 2. GZip buffered http.response.start + mid-response handled HTTPException:
    # Inner raises RuntimeError("already started"), outer sees outer_sender.started == False -> sends 500!
    app_gz_err = FastAPI()
    app_gz_err.add_middleware(GZipMiddleware, minimum_size=1024)

    class _BufferedPostStartHTTPExc(Response):
        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"text/plain")],
                }
            )
            raise HTTPException(status_code=400, detail="buffered-boom")

    @app_gz_err.get("/gz-late")
    async def _gz_late() -> Response:
        return _BufferedPostStartHTTPExc()

    r_gz_err = TestClient(app_gz_err, raise_server_exceptions=False).get(
        "/gz-late", headers={"accept-encoding": "gzip"}
    )
    assert r_gz_err.status_code == 500

    # 3. @app.middleware("http") (BaseHTTPMiddleware) + yield dep + ContextVar preservation
    app_bhm = FastAPI()
    teardown_ctx_seen: list[str] = []

    @app_bhm.middleware("http")
    async def _bhm_hdr(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        resp = await call_next(request)
        resp.headers["x-bhm"] = "1"
        return resp

    async def _yield_ctx_dep() -> AsyncIterator[str]:
        tok = _REQ_CTX_VAR.set("from-dep")
        try:
            yield "dep-val"
        finally:
            teardown_ctx_seen.append(_REQ_CTX_VAR.get())
            _REQ_CTX_VAR.reset(tok)

    @app_bhm.get("/ctx-check")
    async def _ctx_ep(v: str = Depends(_yield_ctx_dep)) -> dict[str, str]:
        _REQ_CTX_VAR.set("mutated-in-endpoint")
        return {"v": v, "ctx": _REQ_CTX_VAR.get()}

    r_bhm = TestClient(app_bhm).get("/ctx-check")
    assert r_bhm.status_code == 200
    assert r_bhm.headers["x-bhm"] == "1"
    assert r_bhm.json() == {"v": "dep-val", "ctx": "mutated-in-endpoint"}
    assert teardown_ctx_seen == ["mutated-in-endpoint"]


def test_pr64_scope_mutation_metadata_preexisting_astack_and_retry_mw_parity() -> None:
    app = FastAPI()
    observed: dict[str, Any] = {}

    class _ScopeInspectAndRewriteMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] != "http":
                await self.app(scope, receive, send)
                return
            if scope["path"] == "/rewrite-me":
                scope["path"] = "/target/42"
            if scope["path"] == "/preset-astack":
                outer_stack = AsyncExitStack()
                scope["fastapi_middleware_astack"] = outer_stack
                async with outer_stack:
                    await self.app(scope, receive, send)
                    observed["preset_restored"] = (
                        scope.get("fastapi_middleware_astack") is outer_stack
                    )
                return
            await self.app(scope, receive, send)
            observed["route_path"] = getattr(scope.get("route"), "path", None)
            observed["endpoint_name"] = getattr(scope.get("endpoint"), "__name__", None)
            observed["has_exc_handlers"] = "starlette.exception_handlers" in scope

    app.add_middleware(_ScopeInspectAndRewriteMW)

    @app.get("/target/{item_id}")
    async def target_ep(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    @app.get("/preset-astack")
    async def preset_ep() -> dict[str, bool]:
        return {"ok": True}

    c = TestClient(app)
    r_rw = c.get("/rewrite-me")
    assert r_rw.status_code == 200
    assert r_rw.json() == {"item_id": 42}
    assert observed["route_path"] == "/target/{item_id}"
    assert observed["endpoint_name"] == "target_ep"
    assert observed["has_exc_handlers"] is True

    r_ps = c.get("/preset-astack")
    assert r_ps.status_code == 200
    assert observed["preset_restored"] is True

    # Retry middleware calling inner app twice on the same scope
    app_retry = FastAPI()
    attempts = 0

    class _RetryMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] != "http":
                await self.app(scope, receive, send)
                return
            try:
                await self.app(scope, receive, send)
            except RuntimeError:
                await self.app(scope, receive, send)

    app_retry.add_middleware(_RetryMW)

    @app_retry.get("/flaky")
    async def flaky_ep() -> dict[str, int]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient")
        return {"attempt": attempts}

    r_retry = TestClient(app_retry).get("/flaky")
    assert r_retry.status_code == 200
    assert r_retry.json() == {"attempt": 2}


def test_pr64_introspection_monkeypatch_body_limit_ws_and_cancellation_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Introspection chain + runtime add_exception_handler + debug toggle + monkeypatches
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )

    class _CustomBoom(Exception):
        pass

    @app.get("/ok")
    async def _ok() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/custom-boom")
    async def _custom_boom() -> dict[str, bool]:
        raise _CustomBoom("boom")

    @app.get("/plain-boom")
    async def _plain_boom() -> dict[str, bool]:
        raise RuntimeError("debug-me")

    c = TestClient(app, raise_server_exceptions=False)
    assert c.get("/ok", headers={"origin": "https://a.example"}).status_code == 200

    # Walk .app chain: ServerErrorMiddleware -> ExceptionTelemetryMiddleware -> AppBodyLimitMiddleware -> CORSMiddleware -> ExceptionMiddleware(subclass) -> AsyncExitStackMiddleware -> APIRouter
    mw0: Any = app.middleware_stack
    assert isinstance(mw0, ServerErrorMiddleware)
    assert isinstance(mw0.app, ExceptionTelemetryMiddleware)
    assert isinstance(mw0.app.app.app, CORSMiddleware)
    exc_mw: Any = mw0.app.app.app.app
    assert isinstance(exc_mw, ExceptionMiddleware)
    assert isinstance(exc_mw.app, AsyncExitStackMiddleware)
    assert exc_mw.app.app is app.router

    # Runtime exc_mw.add_exception_handler() must be observed immediately
    async def _handle_custom_boom(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"custom_handled": True}, status_code=418)

    exc_mw.add_exception_handler(_CustomBoom, _handle_custom_boom)
    r_cb = c.get("/custom-boom", headers={"origin": "https://a.example"})
    assert r_cb.status_code == 418
    assert r_cb.json() == {"custom_handled": True}
    assert r_cb.headers["access-control-allow-origin"] == "https://a.example"

    # Runtime server_error_mw.debug = True must render traceback page
    mw0.debug = True
    try:
        r_dbg = c.get("/plain-boom")
        assert r_dbg.status_code == 500
        assert "debug-me" in r_dbg.text
    finally:
        mw0.debug = False

    # Monkeypatching ExceptionMiddleware.__call__ (Sentry pattern) & ServerErrorMiddleware.__call__
    em_calls = 0
    orig_em = ExceptionMiddleware.__call__

    async def _spy_em(
        self: ExceptionMiddleware, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal em_calls
        em_calls += 1
        await orig_em(self, scope, receive, send)

    monkeypatch.setattr(ExceptionMiddleware, "__call__", _spy_em)
    assert c.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert em_calls == 1
    monkeypatch.undo()

    sem_calls = 0
    orig_sem = ServerErrorMiddleware.__call__

    async def _spy_sem(
        self: ServerErrorMiddleware, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal sem_calls
        sem_calls += 1
        await orig_sem(self, scope, receive, send)

    monkeypatch.setattr(ServerErrorMiddleware, "__call__", _spy_sem)
    assert c.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert sem_calls == 1
    monkeypatch.undo()

    astack_calls = 0
    orig_astack = AsyncExitStackMiddleware.__call__

    async def _spy_astack(
        self: AsyncExitStackMiddleware, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal astack_calls
        astack_calls += 1
        await orig_astack(self, scope, receive, send)

    monkeypatch.setattr(AsyncExitStackMiddleware, "__call__", _spy_astack)
    assert c.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert astack_calls == 1
    monkeypatch.undo()

    # Patching AsyncExitStack inside fastapi.middleware.asyncexitstack
    spy_stacks = 0

    class _SpyStack(AsyncExitStack):
        def __init__(self) -> None:
            nonlocal spy_stacks
            spy_stacks += 1
            super().__init__()

    monkeypatch.setattr(astack_mw_mod, "AsyncExitStack", _SpyStack)
    assert c.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert spy_stacks == 1
    monkeypatch.undo()

    # 2. FastAPI(max_body_size=16) + CORSMiddleware -> 413 enforced with CORS headers
    app_lim = FastAPI(max_body_size=16)
    app_lim.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )

    @app_lim.post("/small")
    async def _small(p: _PayloadIn) -> dict[str, Any]:
        return {"name": p.name}

    r_413 = TestClient(app_lim).post(
        "/small",
        content=b'{"name":"' + b"x" * 50 + b'","count":1}',
        headers={
            "content-type": "application/json",
            "origin": "https://a.example",
        },
    )
    assert r_413.status_code == 413

    # 3. WebSocket + user middleware (normal + unhandled exception)
    app_ws = FastAPI()
    ws_mw_seen: list[str] = []

    class _PassthroughMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            ws_mw_seen.append(scope["type"])
            await self.app(scope, receive, send)

    app_ws.add_middleware(_PassthroughMW)

    @app_ws.websocket("/ws")
    async def _ws_ep(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("pong")
        await ws.close()

    with TestClient(app_ws).websocket_connect("/ws") as ws:
        assert ws.receive_text() == "pong"
    assert "websocket" in ws_mw_seen

    # 4. asyncio.CancelledError inside route with yield dep + user middleware -> teardown runs & propagates without 500
    app_cancel = FastAPI()
    app_cancel.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )
    cancel_cleaned = False

    async def _cancel_dep() -> AsyncIterator[str]:
        nonlocal cancel_cleaned
        try:
            yield "x"
        finally:
            cancel_cleaned = True

    @app_cancel.get("/cancel")
    async def _cancel_ep(v: str = Depends(_cancel_dep)) -> dict[str, str]:
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            _raw_asgi_http(
                app_cancel,
                "GET",
                "/cancel",
                headers=[(b"origin", b"https://a.example")],
            )
        )
    assert cancel_cleaned is True

    # Ensure fastapi.applications.Middleware reference is untouched
    assert fastapi_apps.Middleware is not None


def test_pr64_structural_zero_cellvars_cprofile_and_dynamic_app_gc_lock() -> None:
    # 1. Bytecode zero-cellvars lock on hot ASGI entrypoints
    assert fastapi_apps.FastAPI.__call__.__code__.co_cellvars == ()
    assert fastapi_apps._FastExceptionMiddleware.__call__.__code__.co_cellvars == ()

    # 2. Deterministic cProfile lock proving outer 3 + inner 2 + APIRouter.app + AsyncExitStack are bypassed
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://cors.example"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    async def health() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/items/{item_id}")
    async def get_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    @app.get("/orgs/{org}/items/{item_id}")
    async def get_org_item(org: str, item_id: int) -> dict[str, Any]:
        return {"org": org, "item_id": item_id}

    origin_hdrs = [(b"origin", b"https://cors.example")]

    async def _run_batch(
        paths: list[str], count: int
    ) -> dict[tuple[str, int, str], int]:
        for p in paths:
            st, hdrs, _ = await _raw_asgi_http(app, "GET", p, headers=origin_hdrs)
            assert st == (404 if p == "/missing/path" else 200)
            assert (
                dict(hdrs).get(b"access-control-allow-origin")
                == b"https://cors.example"
            )

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(count):
            for p in paths:
                await _raw_asgi_http(app, "GET", p, headers=origin_hdrs)
        pr.disable()
        ps: Any = pstats.Stats(pr)
        return {k: v[0] for k, v in ps.stats.items()}

    import contextlib

    import fastapi._body_limit as body_limit_mod
    import fastapi.routing as fastapi_routing
    import starlette._exception_handler as starlette_exc_handler
    import starlette.requests as starlette_requests

    forbidden_code_objs: dict[str, Any] = {
        "ServerErrorMiddleware.__call__": ServerErrorMiddleware.__call__.__code__,
        "ExceptionTelemetryMiddleware.__call__": ExceptionTelemetryMiddleware.__call__.__code__,
        "AppBodyLimitMiddleware.__call__": body_limit_mod.AppBodyLimitMiddleware.__call__.__code__,
        "ExceptionMiddleware.__call__": ExceptionMiddleware.__call__.__code__,
        "wrap_app_handling_exceptions": starlette_exc_handler.wrap_app_handling_exceptions.__code__,
        "AsyncExitStackMiddleware.__call__": AsyncExitStackMiddleware.__call__.__code__,
        "AsyncExitStack.__init__": contextlib.AsyncExitStack.__init__.__code__,
        "APIRouter.app": fastapi_routing.APIRouter.app.__code__,
        "_FusedAPIRouteApp.__call__": fastapi_routing._FusedAPIRouteApp.__call__.__code__,
    }

    happy_paths = ["/health", "/items/42", "/orgs/acme/items/42"]
    happy_counts = asyncio.run(_run_batch(happy_paths, 10))
    for label, code in forbidden_code_objs.items():
        key = (code.co_filename, code.co_firstlineno, code.co_name)
        assert happy_counts.get(key, 0) == 0, (
            f"Unexpected call to {label}: {happy_counts.get(key)}"
        )
    req_init_code = starlette_requests.HTTPConnection.__init__.__code__
    req_key = (
        req_init_code.co_filename,
        req_init_code.co_firstlineno,
        req_init_code.co_name,
    )
    assert happy_counts.get(req_key, 0) == 0, (
        "Unexpected Request/HTTPConnection allocation on happy path"
    )

    fast_exc_code = fastapi_apps._FastExceptionMiddleware.__call__.__code__
    fast_exc_key = (
        fast_exc_code.co_filename,
        fast_exc_code.co_firstlineno,
        fast_exc_code.co_name,
    )
    assert happy_counts.get(fast_exc_key, 0) == 30

    err_counts = asyncio.run(_run_batch(["/missing/path"], 10))
    for label, code in forbidden_code_objs.items():
        key = (code.co_filename, code.co_firstlineno, code.co_name)
        assert err_counts.get(key, 0) == 0, (
            f"Unexpected 404 call to {label}: {err_counts.get(key)}"
        )
    assert err_counts.get(fast_exc_key, 0) == 10

    # 3. Dynamic-app GC lock: 20 short-lived FastAPI + CORSMiddleware apps collect cleanly
    app_refs: list[weakref.ref[FastAPI]] = []
    exc_refs: list[weakref.ref[Any]] = []

    async def _exercise_dynamic_apps() -> None:
        for idx in range(20):
            dyn = FastAPI()
            dyn.add_middleware(
                CORSMiddleware,
                allow_origins=["https://gc.example"],
                allow_methods=["*"],
            )

            @dyn.get(f"/dyn/{idx}")
            async def _dyn_ep(i: int = idx) -> dict[str, int]:
                return {"i": i}

            st1, _, _ = await _raw_asgi_http(
                dyn, "GET", f"/dyn/{idx}", headers=[(b"origin", b"https://gc.example")]
            )
            assert st1 == 200
            st2, _, _ = await _raw_asgi_http(
                dyn, "GET", "/nope", headers=[(b"origin", b"https://gc.example")]
            )
            assert st2 == 404
            app_refs.append(weakref.ref(dyn))
            mw_stack: Any = dyn.middleware_stack
            exc_refs.append(weakref.ref(mw_stack.app.app.app.app))

    asyncio.run(_exercise_dynamic_apps())
    gc.collect()
    alive_apps = sum(1 for r in app_refs if r() is not None)
    alive_excs = sum(1 for r in exc_refs if r() is not None)
    assert alive_apps == 0, f"{alive_apps}/20 dynamic FastAPI apps leaked"
    assert alive_excs == 0, f"{alive_excs}/20 _FastExceptionMiddleware instances leaked"


def test_pr64_send_introspection_request_patch_and_prebuild_exc_mw_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import inspect

    import starlette.middleware.exceptions as exc_mw_mod
    from starlette._utils import is_async_callable
    from starlette.requests import HTTPConnection

    # 1. User ASGI middleware inspecting send with inspect.iscoroutinefunction & is_async_callable
    send_checks: dict[str, bool] = {}

    class _InspectSendMW:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                send_checks["inspect_coro"] = inspect.iscoroutinefunction(send)
                send_checks["starlette_async"] = is_async_callable(send)
            await self.app(scope, receive, send)

    app_send = FastAPI()
    app_send.add_middleware(_InspectSendMW)

    @app_send.get("/ok")
    async def _send_ok() -> dict[str, bool]:
        return {"ok": True}

    assert TestClient(app_send).get("/ok").status_code == 200
    assert send_checks == {"inspect_coro": True, "starlette_async": True}

    # Python 3.11 fallback path (_call_user_mw_with_coro_send) also passes real coroutine function
    send_checks.clear()
    monkeypatch.setattr(fastapi_apps, "_CAN_MARK_COROUTINE_CALLABLE", False)
    assert TestClient(app_send).get("/ok").status_code == 200
    assert send_checks == {"inspect_coro": True, "starlette_async": True}
    monkeypatch.undo()

    # 2. Monkeypatching starlette.middleware.exceptions.Request & Request.__init__ / HTTPConnection.__init__
    app_req = FastAPI()
    app_req.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )

    @app_req.get("/ok")
    async def _req_ok() -> dict[str, bool]:
        return {"ok": True}

    c_req = TestClient(app_req, raise_server_exceptions=True)
    assert c_req.get("/ok", headers={"origin": "https://a.example"}).status_code == 200

    seen_req_paths: list[str] = []

    class _TrackingRequest(Request):
        def __init__(self, scope: Scope, *args: Any, **kwargs: Any) -> None:
            seen_req_paths.append(scope["path"])
            super().__init__(scope, *args, **kwargs)

    monkeypatch.setattr(exc_mw_mod, "Request", _TrackingRequest)
    assert c_req.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert seen_req_paths == ["/ok"]
    monkeypatch.undo()

    init_hits = 0
    orig_req_init = Request.__init__

    def _spy_req_init(self: Request, scope: Scope, *args: Any, **kwargs: Any) -> None:
        nonlocal init_hits
        init_hits += 1
        orig_req_init(self, scope, *args, **kwargs)

    monkeypatch.setattr(Request, "__init__", _spy_req_init)
    assert c_req.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert init_hits == 2
    monkeypatch.undo()

    conn_hits = 0
    orig_conn_init = HTTPConnection.__init__

    def _spy_conn_init(
        self: HTTPConnection, scope: Scope, receive: Receive | None = None
    ) -> None:
        nonlocal conn_hits
        conn_hits += 1
        orig_conn_init(self, scope, receive)

    monkeypatch.setattr(HTTPConnection, "__init__", _spy_conn_init)
    assert c_req.get("/ok", headers={"origin": "https://a.example"}).status_code == 200
    assert conn_hits >= 1
    monkeypatch.undo()

    # Deleting starlette.middleware.exceptions.Request raises NameError just like upstream
    monkeypatch.delattr(exc_mw_mod, "Request")
    with pytest.raises(NameError, match="Request"):
        c_req.get("/ok", headers={"origin": "https://a.example"})
    monkeypatch.undo()

    # Same Request monkeypatch check on middleware-free app
    app_nomw = FastAPI()

    @app_nomw.get("/ok")
    async def _nomw_ok() -> dict[str, bool]:
        return {"ok": True}

    seen_req_paths.clear()
    monkeypatch.setattr(exc_mw_mod, "Request", _TrackingRequest)
    assert TestClient(app_nomw).get("/ok").status_code == 200
    assert seen_req_paths == ["/ok"]
    monkeypatch.undo()

    # 3. Pre-build monkeypatch of ExceptionMiddleware.__call__ must preserve exact type(self) is ExceptionMiddleware
    seen_types: list[type[Any]] = []
    orig_em_call = ExceptionMiddleware.__call__

    async def _prebuild_spy_em(
        self: ExceptionMiddleware, scope: Scope, receive: Receive, send: Send
    ) -> None:
        seen_types.append(type(self))
        await orig_em_call(self, scope, receive, send)

    monkeypatch.setattr(ExceptionMiddleware, "__call__", _prebuild_spy_em)
    app_pre = FastAPI()
    app_pre.add_middleware(
        CORSMiddleware, allow_origins=["https://a.example"], allow_methods=["*"]
    )

    @app_pre.get("/ok")
    async def _pre_ok() -> dict[str, bool]:
        return {"ok": True}

    assert TestClient(app_pre).get("/ok").status_code == 200
    assert seen_types == [ExceptionMiddleware]
    monkeypatch.undo()
