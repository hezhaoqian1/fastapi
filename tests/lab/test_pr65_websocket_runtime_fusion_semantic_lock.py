import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import AsyncExitStack
from typing import Annotated, Any

import fastapi.routing as routing_mod
import pytest
import starlette._exception_handler as starlette_exc_handler
import starlette.websockets as starlette_ws_mod
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Cookie,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Security,
    WebSocket,
    WebSocketDisconnect,
    WebSocketException,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.routing import APIWebSocketRoute
from fastapi.security import APIKeyHeader, APIKeyQuery
from fastapi.telemetry import _asgi as telemetry_asgi_mod
from starlette.middleware.exceptions import ExceptionMiddleware
from starlette.routing import Mount
from starlette.testclient import TestClient
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from starlette.websockets import WebSocketState


async def _raw_asgi_ws(
    app: ASGIApp,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    incoming: list[dict[str, Any]] | None = None,
    extensions: dict[str, dict[Any, Any]] | None = None,
    root_path: str = "",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    scope: dict[str, Any] = {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": root_path,
        "headers": headers or [],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
    }
    if extensions is not None:
        scope["extensions"] = extensions
    queue: list[dict[str, Any]] = list(incoming or [{"type": "websocket.connect"}])
    idx = 0

    async def receive() -> Message:
        nonlocal idx
        if idx < len(queue):
            msg = queue[idx]
            idx += 1
            return msg
        return {"type": "websocket.disconnect", "code": 1000}

    sent: list[dict[str, Any]] = []

    async def send(message: Message) -> None:
        sent.append(dict(message))

    await app(scope, receive, send)
    return sent, scope


def test_pr65_ws_routing_inclusion_shadowing_scope_and_di_order() -> None:
    dep_order: list[str] = []

    async def dep_app() -> None:
        dep_order.append("app")

    async def dep_outer() -> None:
        dep_order.append("outer")

    async def dep_inner() -> None:
        dep_order.append("inner")

    async def dep_route() -> None:
        dep_order.append("route")

    app = FastAPI(dependencies=[Depends(dep_app)])
    observed: dict[str, Any] = {}

    @app.websocket("/ws/static")
    async def ws_static(websocket: WebSocket) -> None:
        observed["static_route"] = websocket.scope.get("route")
        observed["static_endpoint"] = websocket.scope.get("endpoint")
        observed["static_router"] = websocket.scope.get("router")
        await websocket.accept()
        await websocket.send_json({"kind": "static"})
        await websocket.close()

    @app.websocket("/ws/rooms/{room}")
    async def ws_room(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_json({"room": room, "pp": dict(websocket.path_params)})
        await websocket.close()

    @app.websocket("/ws/orgs/{org}/rooms/{room}")
    async def ws_org_room(websocket: WebSocket, org: str, room: int) -> None:
        await websocket.accept()
        await websocket.send_json({"org": org, "room": room})
        await websocket.close()

    @app.websocket("/ws/files/{file_path:path}")
    async def ws_file(websocket: WebSocket, file_path: str) -> None:
        await websocket.accept()
        await websocket.send_json({"file_path": file_path})
        await websocket.close()

    @app.websocket("/ws/num/{num:int}")
    async def ws_num(websocket: WebSocket, num: int) -> None:
        await websocket.accept()
        await websocket.send_json({"num": num})
        await websocket.close()

    @app.websocket_route("/ws/raw-starlette")
    async def ws_raw_starlette(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("raw-ok")
        await websocket.close()

    inner = APIRouter(prefix="/v1", dependencies=[Depends(dep_inner)])

    @inner.websocket("/chat/{channel}", dependencies=[Depends(dep_route)])
    async def ws_included_chat(websocket: WebSocket, channel: str) -> None:
        observed["inc_route"] = websocket.scope.get("route")
        observed["inc_endpoint"] = websocket.scope.get("endpoint")
        await websocket.accept()
        await websocket.send_json({"channel": channel, "order": list(dep_order)})
        await websocket.close()

    outer = APIRouter(prefix="/api", dependencies=[Depends(dep_outer)])
    outer.include_router(inner)
    app.include_router(outer)

    # Shadowing precedence: dynamic WS route declared BEFORE static WS route wins!
    @app.websocket("/shadow/{slug}")
    async def ws_shadow_dyn(websocket: WebSocket, slug: str) -> None:
        await websocket.accept()
        await websocket.send_json({"winner": "dynamic", "slug": slug})
        await websocket.close()

    @app.websocket("/shadow/fixed")
    async def ws_shadow_static(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_json({"winner": "static"})
        await websocket.close()

    # Mount barrier before WS route
    sub_app = FastAPI()

    @sub_app.websocket("/ping")
    async def sub_ws_ping(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_json({"mounted": True})
        await websocket.close()

    app.routes.append(Mount("/mounted", app=sub_app))

    @app.websocket("/mounted/ping")
    async def shadowed_by_mount(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_json({"mounted": False})
        await websocket.close()

    client = TestClient(app)
    with client.websocket_connect("/ws/static") as ws:
        assert ws.receive_json() == {"kind": "static"}
    top_static_route = next(
        r
        for r in app.routes
        if isinstance(r, APIWebSocketRoute) and r.path == "/ws/static"
    )
    assert observed["static_route"] is top_static_route
    assert observed["static_endpoint"] is ws_static
    assert observed["static_router"] is app.router

    with client.websocket_connect("/ws/rooms/lobby") as ws:
        assert ws.receive_json() == {"room": "lobby", "pp": {"room": "lobby"}}

    with client.websocket_connect("/ws/orgs/acme/rooms/42") as ws:
        assert ws.receive_json() == {"org": "acme", "room": 42}

    with client.websocket_connect("/ws/files/a/b/c.txt") as ws:
        assert ws.receive_json() == {"file_path": "a/b/c.txt"}

    with client.websocket_connect("/ws/num/99") as ws:
        assert ws.receive_json() == {"num": 99}

    with client.websocket_connect("/ws/raw-starlette") as ws:
        assert ws.receive_text() == "raw-ok"

    dep_order.clear()
    with client.websocket_connect("/api/v1/chat/general") as ws:
        data = ws.receive_json()
        assert data == {
            "channel": "general",
            "order": ["app", "outer", "inner", "route"],
        }
    assert isinstance(observed["inc_route"], APIWebSocketRoute)
    assert observed["inc_route"].path == "/api/v1/chat/{channel}"
    assert observed["inc_endpoint"] is ws_included_chat

    with client.websocket_connect("/shadow/fixed") as ws:
        assert ws.receive_json() == {"winner": "dynamic", "slug": "fixed"}

    with client.websocket_connect("/mounted/ping") as ws:
        assert ws.receive_json() == {"mounted": True}

    # Non-existent WS path closes with 1000
    with pytest.raises(WebSocketDisconnect) as exc_info:
        with client.websocket_connect("/ws/does-not-exist"):
            pass
    assert exc_info.value.code == 1000

    # root_path stripped properly
    sent_rp, _ = asyncio.run(
        _raw_asgi_ws(app, "/prefix/ws/static", root_path="/prefix")
    )
    assert any(m["type"] == "websocket.accept" for m in sent_rp)
    assert any(
        m["type"] == "websocket.send" and m.get("text") == '{"kind":"static"}'
        for m in sent_rp
    )


def test_pr65_ws_di_params_yield_teardown_background_overrides_and_stacks() -> None:
    app = FastAPI()
    api_key_hdr = APIKeyHeader(name="x-api-key")
    api_key_q = APIKeyQuery(name="token", auto_error=False)
    events: list[str] = []
    uncached_counter = 0

    async def get_uncached() -> int:
        nonlocal uncached_counter
        uncached_counter += 1
        return uncached_counter

    async def req_yield_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req_val"
        finally:
            events.append("req_exit")

    async def fn_yield_dep() -> AsyncIterator[str]:
        events.append("fn_enter")
        try:
            yield "fn_val"
        finally:
            events.append("fn_exit")

    def sync_yield_dep() -> Iterator[str]:
        events.append("sync_enter")
        try:
            yield "sync_val"
        finally:
            events.append("sync_exit")

    async def get_auth(
        key: str = Security(api_key_hdr),
        tok: str | None = Depends(api_key_q),
    ) -> dict[str, str | None]:
        return {"key": key, "tok": tok}

    @app.websocket("/ws/simple")
    async def ws_simple(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("simple-ok")
        await websocket.close()

    @app.websocket("/ws/bg-order")
    async def ws_bg_order(
        websocket: WebSocket,
        bg: BackgroundTasks,
        req_v: Annotated[str, Depends(req_yield_dep, scope="request")],
        fn_v: Annotated[str, Depends(fn_yield_dep, scope="function")],
        sync_v: Annotated[str, Depends(sync_yield_dep, scope="request")],
    ) -> None:
        events.append(f"ep:{req_v}:{fn_v}:{sync_v}")
        bg.add_task(events.append, "bg_ran")
        await websocket.accept()
        await websocket.send_text("bg-ok")
        await websocket.close()

    @app.websocket("/ws/stacks")
    async def ws_stacks(websocket: WebSocket) -> None:
        mw_s = websocket.scope.get("fastapi_middleware_astack")
        in_s = websocket.scope.get("fastapi_inner_astack")
        fn_s = websocket.scope.get("fastapi_function_astack")
        assert isinstance(mw_s, AsyncExitStack)
        assert isinstance(in_s, AsyncExitStack)
        assert isinstance(fn_s, AsyncExitStack)

        async def _cb(label: str) -> None:
            events.append(label)

        mw_s.push_async_callback(_cb, "mw_cb")
        in_s.push_async_callback(_cb, "in_cb")
        fn_s.push_async_callback(_cb, "fn_cb")
        await websocket.accept()
        await websocket.send_text("stacks-ok")
        await websocket.close()

    # Yield dep catching WebSocketDisconnect
    async def catch_disc_dep() -> AsyncIterator[str]:
        try:
            yield "ok"
        except WebSocketDisconnect as exc:
            events.append(f"caught_disc:{exc.code}")

    @app.websocket("/ws/catch-disc")
    async def ws_catch_disc(
        websocket: WebSocket,
        _v: Annotated[str, Depends(catch_disc_dep, scope="function")],
    ) -> None:
        await websocket.accept()
        await websocket.receive_text()

    client = TestClient(app)

    with client.websocket_connect("/ws/simple") as ws:
        assert ws.receive_text() == "simple-ok"

    # Verify exact BackgroundTasks vs scope="function" / scope="request" teardown order
    events.clear()
    with client.websocket_connect("/ws/bg-order") as ws:
        assert ws.receive_text() == "bg-ok"
    assert events == [
        "req_enter",
        "fn_enter",
        "sync_enter",
        "ep:req_val:fn_val:sync_val",
        "fn_exit",
        "bg_ran",
        "sync_exit",
        "req_exit",
    ]

    # Verify direct push_async_callback on all 3 scope AsyncExitStacks
    events.clear()
    with client.websocket_connect("/ws/stacks") as ws:
        assert ws.receive_text() == "stacks-ok"
    assert events == ["fn_cb", "in_cb", "mw_cb"]

    # Verify yield dep catches WebSocketDisconnect
    events.clear()
    sent_cd, _ = asyncio.run(
        _raw_asgi_ws(
            app,
            "/ws/catch-disc",
            incoming=[
                {"type": "websocket.connect"},
                {"type": "websocket.disconnect", "code": 1001},
            ],
        )
    )
    assert any(m["type"] == "websocket.accept" for m in sent_cd)
    assert events == ["caught_disc:1001"]

    # Verify runtime dependency_overrides added & cleared between connections
    async def _override_auth() -> dict[str, str | None]:
        return {"key": "overridden", "tok": "ov-tok"}

    @app.websocket("/ws/auth-ov/{room}")
    async def ws_auth_ov(
        websocket: WebSocket,
        room: str,
        page: int = Query(1),
        x_trace: str = Header(default="none"),
        session_id: str | None = Cookie(default=None),
        auth: dict[str, str | None] = Depends(get_auth),
        u1: int = Depends(get_uncached, use_cache=False),
        u2: int = Depends(get_uncached, use_cache=False),
    ) -> None:
        await websocket.accept()
        await websocket.send_json(
            {
                "room": room,
                "page": page,
                "x_trace": x_trace,
                "session_id": session_id,
                "auth": auth,
                "u": [u1, u2],
            }
        )
        await websocket.close()

    with client.websocket_connect(
        "/ws/auth-ov/r1?page=3&token=t9",
        headers={"x-api-key": "secret", "x-trace": "tr1", "cookie": "session_id=s7"},
    ) as ws:
        data1 = ws.receive_json()
        assert data1["room"] == "r1"
        assert data1["page"] == 3
        assert data1["x_trace"] == "tr1"
        assert data1["session_id"] == "s7"
        assert data1["auth"] == {"key": "secret", "tok": "t9"}
        assert data1["u"][1] == data1["u"][0] + 1

    app.dependency_overrides[get_auth] = _override_auth
    try:
        with client.websocket_connect("/ws/auth-ov/r2") as ws:
            data2 = ws.receive_json()
            assert data2["auth"] == {"key": "overridden", "tok": "ov-tok"}
    finally:
        app.dependency_overrides.clear()

    with client.websocket_connect(
        "/ws/auth-ov/r3", headers={"x-api-key": "back-to-orig"}
    ) as ws:
        data3 = ws.receive_json()
        assert data3["auth"] == {"key": "back-to-orig", "tok": None}


def test_pr65_ws_exceptions_validation_http_denial_and_custom_handlers() -> None:
    app = FastAPI()

    class _CustomWsErr(Exception):
        pass

    @app.exception_handler(_CustomWsErr)
    async def handle_custom_ws_err(ws: WebSocket, exc: _CustomWsErr) -> None:
        await ws.close(code=4001, reason="custom-handled")

    @app.websocket("/ws/need-int")
    async def ws_need_int(websocket: WebSocket, count: int = Query()) -> None:
        await websocket.accept()
        await websocket.send_json({"count": count})
        await websocket.close()

    @app.websocket("/ws/ws-exc-before")
    async def ws_exc_before(websocket: WebSocket) -> None:
        raise WebSocketException(code=1008, reason="before-accept")

    @app.websocket("/ws/ws-exc-after")
    async def ws_exc_after(websocket: WebSocket) -> None:
        await websocket.accept()
        raise WebSocketException(code=1008, reason="after-accept")

    async def deny_dep() -> None:
        raise HTTPException(status_code=403, detail="denied-dep")

    @app.websocket("/ws/http-deny-dep", dependencies=[Depends(deny_dep)])
    async def ws_http_deny_dep(websocket: WebSocket) -> None:
        await websocket.accept()

    @app.websocket("/ws/http-deny-long")
    async def ws_http_deny_long(websocket: WebSocket) -> None:
        raise HTTPException(status_code=403, detail="长" * 80)

    @app.websocket("/ws/http-deny-after-accept")
    async def ws_http_deny_after_accept(websocket: WebSocket) -> None:
        await websocket.accept()
        raise HTTPException(status_code=403, detail="too-late")

    @app.websocket("/ws/custom-err")
    async def ws_custom_err(websocket: WebSocket) -> None:
        raise _CustomWsErr("boom")

    @app.websocket("/ws/unhandled")
    async def ws_unhandled(websocket: WebSocket) -> None:
        raise RuntimeError("unhandled-ws")

    # 1. WebSocketRequestValidationError -> close 1008
    sent_val, _ = asyncio.run(
        _raw_asgi_ws(app, "/ws/need-int", query_string=b"count=not-an-int")
    )
    assert sent_val[-1]["type"] == "websocket.close"
    assert sent_val[-1]["code"] == 1008

    # 2. WebSocketException before & after accept
    sent_wb, _ = asyncio.run(_raw_asgi_ws(app, "/ws/ws-exc-before"))
    assert sent_wb == [
        {"type": "websocket.close", "code": 1008, "reason": "before-accept"}
    ]
    sent_wa, _ = asyncio.run(_raw_asgi_ws(app, "/ws/ws-exc-after"))
    assert [m["type"] for m in sent_wa] == ["websocket.accept", "websocket.close"]
    assert sent_wa[-1]["code"] == 1008
    assert sent_wa[-1]["reason"] == "after-accept"

    # 3. HTTPException without websocket.http.response -> close 1008 (and <=123 UTF-8 bytes)
    sent_hd1, _ = asyncio.run(_raw_asgi_ws(app, "/ws/http-deny-dep"))
    assert sent_hd1[-1]["type"] == "websocket.close"
    assert sent_hd1[-1]["code"] == 1008

    sent_hd_long, _ = asyncio.run(_raw_asgi_ws(app, "/ws/http-deny-long"))
    assert sent_hd_long[-1]["type"] == "websocket.close"
    assert sent_hd_long[-1]["code"] == 1008
    assert len(sent_hd_long[-1]["reason"].encode("utf-8")) <= 123

    # 4. HTTPException WITH websocket.http.response BEFORE accept -> HTTP 403 denial response
    sent_hd2, scope_hd2 = asyncio.run(
        _raw_asgi_ws(
            app,
            "/ws/http-deny-dep",
            extensions={"websocket.http.response": {}},
        )
    )
    assert sent_hd2[0]["type"] == "websocket.http.response.start"
    assert sent_hd2[0]["status"] == 403
    assert sent_hd2[1]["type"] == "websocket.http.response.body"
    assert b"denied-dep" in sent_hd2[1]["body"]
    assert scope_hd2.get("_fastapi_ws_state") == WebSocketState.RESPONSE

    # 5. HTTPException WITH websocket.http.response AFTER accept -> close 1008 (NOT HTTP denial)
    sent_hd3, scope_hd3 = asyncio.run(
        _raw_asgi_ws(
            app,
            "/ws/http-deny-after-accept",
            extensions={"websocket.http.response": {}},
        )
    )
    assert [m["type"] for m in sent_hd3] == ["websocket.accept", "websocket.close"]
    assert sent_hd3[-1]["code"] == 1008
    assert scope_hd3.get("_fastapi_ws_state") == WebSocketState.DISCONNECTED

    # 6. Custom WS exception handler
    sent_ce, _ = asyncio.run(_raw_asgi_ws(app, "/ws/custom-err"))
    assert sent_ce == [
        {"type": "websocket.close", "code": 4001, "reason": "custom-handled"}
    ]

    # 7. Unhandled RuntimeError propagates out and notifies telemetry _exception
    seen_telem: list[BaseException] = []
    orig_telem_exc = telemetry_asgi_mod._exception

    def _spy_telem(*, scope: Scope, exc: BaseException) -> None:
        seen_telem.append(exc)
        orig_telem_exc(scope=scope, exc=exc)

    mp = pytest.MonkeyPatch()
    try:
        mp.setattr(telemetry_asgi_mod, "_exception", _spy_telem)
        with pytest.raises(RuntimeError, match="unhandled-ws"):
            asyncio.run(_raw_asgi_ws(app, "/ws/unhandled"))
        assert len(seen_telem) == 1 and isinstance(seen_telem[0], RuntimeError)
    finally:
        mp.undo()

    # 8. Unhandled RuntimeError behind custom WS middleware is caught by user middleware
    app_mw = FastAPI()

    class _CatchWsRuntimeMW:
        def __init__(self, inner_app: ASGIApp) -> None:
            self.app = inner_app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            try:
                await self.app(scope, receive, send)
            except RuntimeError:
                await send(
                    {"type": "websocket.close", "code": 4002, "reason": "mw-caught"}
                )

    app_mw.add_middleware(_CatchWsRuntimeMW)

    @app_mw.websocket("/ws/boom")
    async def ws_mw_boom(websocket: WebSocket) -> None:
        raise RuntimeError("inner-boom")

    sent_mw_boom, _ = asyncio.run(_raw_asgi_ws(app_mw, "/ws/boom"))
    assert sent_mw_boom == [
        {"type": "websocket.close", "code": 4002, "reason": "mw-caught"}
    ]


def test_pr65_ws_user_middleware_concurrency_cancellation_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Closure-based WS middleware (no .app) + CORSMiddleware + path rewrite + burst + concurrency
    app = FastAPI()
    mw_events: list[str] = []

    def _closure_ws_mw(inner_app: ASGIApp) -> ASGIApp:
        async def _asgi(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "websocket":
                mw_events.append(f"closure:{scope['path']}")
                if scope["path"] == "/ws/rewrite":
                    scope["path"] = "/ws/echo/rewritten"
            await inner_app(scope, receive, send)

        return _asgi

    app.add_middleware(
        CORSMiddleware, allow_origins=["https://ws.example"], allow_methods=["*"]
    )
    closure_factory: Any = _closure_ws_mw
    app.add_middleware(closure_factory)

    @app.websocket("/ws/echo/{tag}")
    async def ws_echo(websocket: WebSocket, tag: str) -> None:
        await websocket.accept()
        for _ in range(5):
            txt = await websocket.receive_text()
            await websocket.send_text(f"{tag}:{txt}")
        await websocket.close()

    async def _run_concurrent_burst() -> None:
        async def _one(tag: str) -> list[str]:
            incoming = [{"type": "websocket.connect"}] + [
                {"type": "websocket.receive", "text": f"m{i}"} for i in range(5)
            ]
            sent, sc = await _raw_asgi_ws(
                app,
                "/ws/rewrite" if tag == "rewritten" else f"/ws/echo/{tag}",
                incoming=incoming,
            )
            assert sc.get("_fastapi_ws_state") == WebSocketState.DISCONNECTED
            return [m["text"] for m in sent if m["type"] == "websocket.send"]

        results = await asyncio.gather(_one("a"), _one("b"), _one("rewritten"))
        assert results[0] == [f"a:m{i}" for i in range(5)]
        assert results[1] == [f"b:m{i}" for i in range(5)]
        assert results[2] == [f"rewritten:m{i}" for i in range(5)]

    asyncio.run(_run_concurrent_burst())
    assert "closure:/ws/rewrite" in mw_events

    # 2. CancelledError inside active WS endpoint cleans up yield dep + all 3 stacks without 500/handler
    app_cancel = FastAPI()
    cleaned: list[str] = []

    async def _cancel_yield() -> AsyncIterator[str]:
        try:
            yield "x"
        finally:
            cleaned.append("yield")

    @app_cancel.websocket("/ws/cancel")
    async def ws_cancel(
        websocket: WebSocket,
        _v: Annotated[str, Depends(_cancel_yield, scope="request")],
    ) -> None:
        mw_s = websocket.scope["fastapi_middleware_astack"]
        mw_s.callback(cleaned.append, "mw_stack")
        await websocket.accept()
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_raw_asgi_ws(app_cancel, "/ws/cancel"))
    assert cleaned == ["yield", "mw_stack"]

    # 3. Exhaustive runtime monkeypatch & route mutation guards
    app_mp = FastAPI()

    @app_mp.websocket("/ws/mp")
    async def ws_mp(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("mp-ok")
        await websocket.close()

    # Warm up caches
    sent0, _ = asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert any(m.get("text") == "mp-ok" for m in sent0)

    # 3a. WebSocket.__init__ monkeypatch
    ws_inits = 0
    orig_ws_init = starlette_ws_mod.WebSocket.__init__

    def _spy_ws_init(self: WebSocket, *args: Any, **kwargs: Any) -> None:
        nonlocal ws_inits
        ws_inits += 1
        orig_ws_init(self, *args, **kwargs)

    monkeypatch.setattr(starlette_ws_mod.WebSocket, "__init__", _spy_ws_init)
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert ws_inits >= 1
    monkeypatch.undo()

    # 3b. AsyncExitStack.__init__ monkeypatch
    aes_inits = 0
    orig_aes_init = AsyncExitStack.__init__

    def _spy_aes_init(self: AsyncExitStack) -> None:
        nonlocal aes_inits
        aes_inits += 1
        orig_aes_init(self)

    monkeypatch.setattr(AsyncExitStack, "__init__", _spy_aes_init)
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert aes_inits >= 3
    monkeypatch.undo()

    # 3c. solve_dependencies monkeypatch
    sd_hits = 0
    orig_sd = routing_mod.solve_dependencies

    async def _spy_sd(*args: Any, **kwargs: Any) -> Any:
        nonlocal sd_hits
        sd_hits += 1
        return await orig_sd(*args, **kwargs)

    monkeypatch.setattr(routing_mod, "solve_dependencies", _spy_sd)
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert sd_hits == 1
    monkeypatch.undo()

    # 3d. wrap_app_handling_exceptions monkeypatch
    wa_hits = 0
    orig_wa = starlette_exc_handler.wrap_app_handling_exceptions

    def _spy_wa(*args: Any, **kwargs: Any) -> Any:
        nonlocal wa_hits
        wa_hits += 1
        return orig_wa(*args, **kwargs)

    monkeypatch.setattr(starlette_exc_handler, "wrap_app_handling_exceptions", _spy_wa)
    monkeypatch.setattr(routing_mod, "wrap_app_handling_exceptions", _spy_wa)
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert wa_hits >= 1
    monkeypatch.undo()

    # 3e. ExceptionMiddleware.__call__ monkeypatch
    em_hits = 0
    orig_em = ExceptionMiddleware.__call__

    async def _spy_em(
        self: ExceptionMiddleware, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal em_hits
        em_hits += 1
        await orig_em(self, scope, receive, send)

    monkeypatch.setattr(ExceptionMiddleware, "__call__", _spy_em)
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert em_hits == 1
    monkeypatch.undo()

    # 3f. APIWebSocketRoute.handle mutation & matches mutation
    ws_route = next(
        r
        for r in app_mp.routes
        if isinstance(r, APIWebSocketRoute) and r.path == "/ws/mp"
    )
    handle_hits = 0
    orig_handle = ws_route.handle

    async def _custom_handle(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal handle_hits
        handle_hits += 1
        await orig_handle(scope, receive, send)

    ws_route_any: Any = ws_route
    ws_route_any.handle = _custom_handle
    asyncio.run(_raw_asgi_ws(app_mp, "/ws/mp"))
    assert handle_hits == 1
    del ws_route.__dict__["handle"]

    # 3f-2. websocket_session & get_websocket_app monkeypatches before route creation
    sess_hits = 0
    orig_ws_session = routing_mod.websocket_session

    def _spy_ws_session(func: Any) -> Any:
        nonlocal sess_hits
        sess_hits += 1
        return orig_ws_session(func)

    monkeypatch.setattr(routing_mod, "websocket_session", _spy_ws_session)
    app_ws_sess = FastAPI()

    @app_ws_sess.websocket("/ws/s")
    async def ws_s(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    assert sess_hits == 1
    asyncio.run(_raw_asgi_ws(app_ws_sess, "/ws/s"))
    monkeypatch.undo()

    gwa_hits = 0
    orig_gwa = routing_mod.get_websocket_app

    def _spy_gwa(*args: Any, **kwargs: Any) -> Any:
        nonlocal gwa_hits
        gwa_hits += 1
        return orig_gwa(*args, **kwargs)

    monkeypatch.setattr(routing_mod, "get_websocket_app", _spy_gwa)
    app_gwa = FastAPI()

    @app_gwa.websocket("/ws/g")
    async def ws_g(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    assert gwa_hits == 1
    asyncio.run(_raw_asgi_ws(app_gwa, "/ws/g"))
    monkeypatch.undo()

    # 3g. Runtime exc_mw.add_exception_handler after warmup (with CORSMiddleware)
    app_dyn_exc = FastAPI()
    app_dyn_exc.add_middleware(
        CORSMiddleware, allow_origins=["https://ws.example"], allow_methods=["*"]
    )

    class _LateWsErr(Exception):
        pass

    @app_dyn_exc.websocket("/ws/late")
    async def ws_late(websocket: WebSocket) -> None:
        raise _LateWsErr()

    @app_dyn_exc.websocket("/ws/warm")
    async def ws_warm(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    asyncio.run(_raw_asgi_ws(app_dyn_exc, "/ws/warm"))
    mw_stack: Any = app_dyn_exc.middleware_stack
    exc_mw: Any = mw_stack.app.app.app.app

    async def _handle_late(ws: WebSocket, exc: Exception) -> None:
        await ws.close(code=4009, reason="late-handler")

    exc_mw.add_exception_handler(_LateWsErr, _handle_late)
    sent_late, _ = asyncio.run(_raw_asgi_ws(app_dyn_exc, "/ws/late"))
    assert sent_late == [
        {"type": "websocket.close", "code": 4009, "reason": "late-handler"}
    ]
