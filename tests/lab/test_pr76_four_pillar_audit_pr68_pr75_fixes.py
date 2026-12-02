import gc
import re
import weakref
from typing import Any

from fastapi import APIRouter, FastAPI, HTTPException, WebSocket
from fastapi.datastructures import Default
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse, RedirectResponse
from fastapi.testclient import TestClient
from starlette.routing import WebSocketRoute


def test_pr76_p1_starlette_ws_route_path_regex_mutation_vs_mount_and_ws_trie() -> None:
    """PR #68/#73 cross-PR [P1]: mutating WebSocketRoute.path_regex after warmup must rebuild dispatch state."""
    # 1. Cross-PR #73: Starlette WebSocketRoute before mounted WS sub-app
    app_m = FastAPI()
    sub_ws = FastAPI()

    @sub_ws.websocket("/intercept")
    async def sub_ep(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("sub")
        await ws.close()

    async def prior_ws(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("prior")
        await ws.close()

    app_m.router.add_websocket_route("/other", prior_ws)
    app_m.mount("/sub", sub_ws)

    with TestClient(app_m) as client:
        # Warm up _app_dispatch_state
        with client.websocket_connect("/sub/intercept") as ws:
            assert ws.receive_text() == "sub"

        # Mutate prior Starlette WebSocketRoute.path_regex to intercept /sub/intercept
        prior_route = app_m.router.routes[-2]
        assert isinstance(prior_route, WebSocketRoute)
        prior_route.path_regex = re.compile(r"^/sub/intercept$")

        with client.websocket_connect("/sub/intercept") as ws:
            assert ws.receive_text() == "prior"

        # Verify rebuild stabilized (no rebuild thrashing on repeat requests)
        state_after_first = app_m.router._app_dispatch_state
        with client.websocket_connect("/sub/intercept") as ws:
            assert ws.receive_text() == "prior"
        assert app_m.router._app_dispatch_state is state_after_first

    # 2. Cross-PR #68 / #65: Starlette WebSocketRoute before static, single-param, and multi-param WS routes
    app_t = FastAPI()

    async def intercept_ws(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("intercepted")
        await ws.close()

    app_t.router.add_websocket_route("/placeholder", intercept_ws)

    @app_t.websocket("/static-ws")
    async def static_ep(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("static")
        await ws.close()

    @app_t.websocket("/single/{item_id}")
    async def single_ep(ws: WebSocket, item_id: str) -> None:
        await ws.accept()
        await ws.send_text(f"single:{item_id}")
        await ws.close()

    @app_t.websocket("/org/{org}/room/{room}")
    async def multi_ep(ws: WebSocket, org: str, room: int) -> None:
        await ws.accept()
        await ws.send_text(f"multi:{org}:{room}")
        await ws.close()

    with TestClient(app_t) as client:
        # Warm up all 3 WS tables
        with client.websocket_connect("/static-ws") as ws:
            assert ws.receive_text() == "static"
        with client.websocket_connect("/single/abc") as ws:
            assert ws.receive_text() == "single:abc"
        with client.websocket_connect("/org/acme/room/1") as ws:
            assert ws.receive_text() == "multi:acme:1"

        ws_route = next(r for r in app_t.router.routes if type(r) is WebSocketRoute)
        # Intercept multi-param WS trie
        ws_route.path_regex = re.compile(r"^/org/acme/room/1$")
        with client.websocket_connect("/org/acme/room/1") as ws:
            assert ws.receive_text() == "intercepted"

        # Intercept single-param WS table
        ws_route.path_regex = re.compile(r"^/single/abc$")
        with client.websocket_connect("/single/abc") as ws:
            assert ws.receive_text() == "intercepted"

        # Intercept static WS table
        ws_route.path_regex = re.compile(r"^/static-ws$")
        with client.websocket_connect("/static-ws") as ws:
            assert ws.receive_text() == "intercepted"


def test_pr76_p1_starlette_ws_route_handle_and_matches_instance_mutation() -> None:
    """Mutating handle or matches on a plain Starlette WebSocketRoute after warmup rebuilds cleanly."""
    app = FastAPI()

    async def base_ws(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("base")
        await ws.close()

    app.router.add_websocket_route("/ws-base", base_ws)

    @app.get("/after")
    async def after_http() -> dict[str, str]:
        return {"ok": "after"}

    with TestClient(app) as client:
        with client.websocket_connect("/ws-base") as ws:
            assert ws.receive_text() == "base"
        assert client.get("/after").json() == {"ok": "after"}

        ws_route = next(r for r in app.router.routes if type(r) is WebSocketRoute)
        handle_calls = 0
        orig_handle = ws_route.handle

        async def custom_handle(scope: Any, receive: Any, send: Any) -> None:
            nonlocal handle_calls
            handle_calls += 1
            await orig_handle(scope, receive, send)

        ws_route_any: Any = ws_route
        ws_route_any.handle = custom_handle

        with client.websocket_connect("/ws-base") as ws:
            assert ws.receive_text() == "base"
        assert handle_calls == 1
        state_after_handle = app.router._app_dispatch_state
        with client.websocket_connect("/ws-base") as ws:
            assert ws.receive_text() == "base"
        assert handle_calls == 2
        assert app.router._app_dispatch_state is state_after_handle

        # [P3] Instance-monkeypatching matches on Starlette WebSocketRoute rebuilds HTTP state cleanly
        matches_calls = 0
        orig_matches = ws_route.matches

        def custom_matches(scope: Any) -> Any:
            nonlocal matches_calls
            matches_calls += 1
            return orig_matches(scope)

        ws_route_any.matches = custom_matches
        assert client.get("/after").json() == {"ok": "after"}
        assert matches_calls >= 1
        assert app.router._app_dispatch_state is not state_after_handle


def test_pr76_cross_pr68_to_pr75_compound_matrix_and_dynamic_app_gc() -> None:
    """Lock compound PR #68-#75 runtime parity and 0/20 dynamic App GC retention."""

    def _build_compound_app() -> FastAPI:
        app = FastAPI(title="PR76 Compound")
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["https://example.com"],
            allow_methods=["*"],
            allow_headers=["*"],
        )

        @app.websocket("/ws/top/{org}/rooms/{room}")
        async def ws_top(ws: WebSocket, org: str, room: int) -> None:
            await ws.accept()
            await ws.send_json({"org": org, "room": room})
            await ws.close()

        sub = FastAPI()

        @sub.get("/ping")
        async def sub_ping() -> dict[str, str]:
            return {"sub": "pong"}

        @sub.get("/err401")
        async def sub_err401() -> None:
            raise HTTPException(
                status_code=401, detail="sub_unauth", headers={"X-Why": "sub"}
            )

        @sub.websocket("/chat/{room}")
        async def sub_chat(ws: WebSocket, room: str) -> None:
            await ws.accept()
            await ws.send_json({"room": room})
            await ws.close()

        app.mount("/mounted", sub)

        r = APIRouter()

        @r.get("/health")
        async def health() -> dict[str, str]:
            return {"ok": "1"}

        @r.get("/redir", response_class=RedirectResponse)
        async def redir() -> str:
            return "/dest"

        @r.get("/txt", response_model=None, response_class=Default(PlainTextResponse))
        def txt() -> Any:
            return "plain"

        app.include_router(r, prefix="/v1")
        return app

    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        a = _build_compound_app()
        schema = a.openapi()
        assert "/v1/health" in schema["paths"]
        with TestClient(a, follow_redirects=False) as client:
            assert client.get(
                "/v1/health", headers={"Origin": "https://example.com"}
            ).json() == {"ok": "1"}
            r_redir = client.get("/v1/redir")
            assert r_redir.status_code == 307
            assert r_redir.headers["location"] == "/dest"
            r_txt = client.get("/v1/txt")
            assert "text/plain" in r_txt.headers["content-type"]
            assert r_txt.text == "plain"
            assert client.get("/mounted/ping").json() == {"sub": "pong"}
            r_401 = client.get(
                "/mounted/err401", headers={"Origin": "https://example.com"}
            )
            assert r_401.status_code == 401
            assert r_401.headers["x-why"] == "sub"
            with client.websocket_connect("/ws/top/acme/rooms/9") as ws:
                assert ws.receive_json() == {"org": "acme", "room": 9}
            with client.websocket_connect("/mounted/chat/lobby") as ws:
                assert ws.receive_json() == {"room": "lobby"}
        del ws, client, schema
        refs.append(weakref.ref(a))
        del a
    gc.collect()
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0
