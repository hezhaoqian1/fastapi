import asyncio
import cProfile
import gc
import json
import pstats
import subprocess
import sys
import tracemalloc
import weakref
from typing import Any, cast

import pytest
from fastapi import FastAPI, WebSocket
from fastapi import routing as fastapi_routing
from fastapi.middleware.cors import CORSMiddleware
from fastapi.routing import APIWebSocketRoute
from fastapi.testclient import TestClient
from starlette.routing import Match, WebSocketRoute
from starlette.types import ASGIApp, Message, Receive, Scope, Send


async def _raw_asgi_http(
    app: ASGIApp,
    path: str,
    *,
    method: str = "GET",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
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
        "headers": list(headers or []),
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: Message) -> None:
        nonlocal status, resp_headers
        if message["type"] == "http.response.start":
            status = int(message["status"])
            resp_headers = list(message["headers"])
        elif message["type"] == "http.response.body":
            chunks.append(bytes(message.get("body", b"")))

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def test_pr72_ws_routes_before_http_and_mounts_preserve_full_http_and_ws_parity() -> (
    None
):
    app = FastAPI()

    # Register BOTH FastAPI APIWebSocketRoute and raw Starlette WebSocketRoute BEFORE HTTP & Mounts
    @app.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("api-ws-events")
        await websocket.close()

    @app.websocket("/ws/rooms/{room_id}")
    async def ws_room(websocket: WebSocket, room_id: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"room:{room_id}")
        await websocket.close()

    async def starlette_ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("starlette-ws")
        await websocket.close()

    app.router.routes.append(WebSocketRoute("/ws/raw", starlette_ws_ep))

    # HTTP static, single-param, multi-param, slash-redirect, 405, and Mount AFTER WS routes
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    @app.get("/orgs/{org}/repos/{repo}")
    async def get_repo(org: str, repo: str) -> dict[str, str]:
        return {"org": org, "repo": repo}

    @app.get("/trailing/")
    async def trailing() -> dict[str, str]:
        return {"trailing": "yes"}

    # HTTP route sharing the exact same path as a WebSocket route MUST still match HTTP!
    @app.get("/ws/events")
    async def http_ws_events() -> dict[str, str]:
        return {"http_on_ws_path": "ok"}

    sub = FastAPI()

    @sub.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"from": "mounted-sub"}

    app.mount("/sub", sub)

    # HTTP checks
    st, _, b = asyncio.run(_raw_asgi_http(app, "/health"))
    assert st == 200 and json.loads(b) == {"status": "ok"}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/items/abc"))
    assert st == 200 and json.loads(b) == {"item_id": "abc"}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/orgs/acme/repos/core"))
    assert st == 200 and json.loads(b) == {"org": "acme", "repo": "core"}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/ws/events"))
    assert st == 200 and json.loads(b) == {"http_on_ws_path": "ok"}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/sub/ping"))
    assert st == 200 and json.loads(b) == {"from": "mounted-sub"}

    # Redirect slashes, 405, 404
    st, hdrs, _ = asyncio.run(_raw_asgi_http(app, "/trailing"))
    assert st == 307 and dict(hdrs).get(b"location") == b"http://testserver/trailing/"

    st, hdrs, _ = asyncio.run(_raw_asgi_http(app, "/sub"))
    assert st == 307 and dict(hdrs).get(b"location") == b"http://testserver/sub/"

    assert asyncio.run(_raw_asgi_http(app, "/health", method="POST"))[0] == 405
    assert asyncio.run(_raw_asgi_http(app, "/missing/path"))[0] == 404

    # WebSocket checks (all three WS routes still work cleanly!)
    with TestClient(app) as client:
        with client.websocket_connect("/ws/events") as ws1:
            assert ws1.receive_text() == "api-ws-events"
        with client.websocket_connect("/ws/rooms/alpha") as ws2:
            assert ws2.receive_text() == "room:alpha"
        with client.websocket_connect("/ws/raw") as ws3:
            assert ws3.receive_text() == "starlette-ws"

    # Custom APIWebSocketRoute subclass that ALSO matches HTTP stays conservative!
    class DualHTTPWSRoute(APIWebSocketRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] == "http" and scope["path"] == "/dual":
                return Match.FULL, {"endpoint": self.endpoint, "path_params": {}}
            return super().matches(scope)

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                body = b'{"from":"dual-ws-subclass"}'
                await send(
                    {
                        "type": "http.response.start",
                        "status": 200,
                        "headers": [
                            (b"content-length", str(len(body)).encode("ascii")),
                            (b"content-type", b"application/json"),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": body})
                return
            await super().handle(scope, receive, send)

    dual_app = FastAPI()

    async def dual_ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    dual_app.router.routes.append(DualHTTPWSRoute("/dual", dual_ws_ep))

    @dual_app.get("/dual")
    async def shadowed_dual() -> dict[str, str]:
        return {"from": "shadowed"}

    st_d, _, b_d = asyncio.run(_raw_asgi_http(dual_app, "/dual"))
    assert st_d == 200 and json.loads(b_d) == {"from": "dual-ws-subclass"}

    # CORSMiddleware + early WS route + HTTP route & Mount
    cors_app = FastAPI()
    cors_app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )

    @cors_app.websocket("/ws/c")
    async def cors_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    @cors_app.get("/health")
    async def cors_health() -> dict[str, str]:
        return {"ok": "cors"}

    cors_app.mount("/sub", sub)
    st_c, h_c, b_c = asyncio.run(
        _raw_asgi_http(
            cors_app, "/health", headers=[(b"origin", b"https://example.com")]
        )
    )
    assert st_c == 200 and json.loads(b_c) == {"ok": "cors"}
    assert dict(h_c).get(b"access-control-allow-origin") == b"*"
    st_cm, h_cm, b_cm = asyncio.run(
        _raw_asgi_http(
            cors_app, "/sub/ping", headers=[(b"origin", b"https://example.com")]
        )
    )
    assert st_cm == 200 and json.loads(b_cm) == {"from": "mounted-sub"}
    assert dict(h_cm).get(b"access-control-allow-origin") == b"*"


def test_pr72_ws_route_matches_monkeypatches_and_dict_mutations_observed_on_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.websocket("/ws/api")
    async def ws_api(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    async def raw_ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("starlette-ws-ok")
        await websocket.close()

    starlette_ws = WebSocketRoute("/ws/starlette", raw_ws_ep)
    app.router.routes.append(starlette_ws)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "1"}

    @app.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"id": item_id}

    sub = FastAPI()

    @sub.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"sub": "1"}

    app.mount("/sub", sub)

    # Warm dispatch state
    assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
    assert asyncio.run(_raw_asgi_http(app, "/items/1"))[0] == 200
    assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200

    # 1. Class-level APIWebSocketRoute.matches monkeypatch observed on HTTP hits, Mounts, 404, 307
    api_ws_hits = 0
    orig_api_ws_m = APIWebSocketRoute.matches

    def spy_api_ws_m(self: APIWebSocketRoute, scope: Scope) -> tuple[Match, Scope]:
        nonlocal api_ws_hits
        api_ws_hits += 1
        return orig_api_ws_m(self, scope)

    with monkeypatch.context() as mp:
        mp.setattr(APIWebSocketRoute, "matches", spy_api_ws_m)
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/items/1"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
        assert asyncio.run(_raw_asgi_http(app, "/sub"))[0] == 307
    assert api_ws_hits >= 5

    # 2. Class-level starlette WebSocketRoute.matches monkeypatch observed on HTTP
    st_ws_hits = 0
    orig_st_ws_m = WebSocketRoute.matches

    def spy_st_ws_m(self: WebSocketRoute, scope: Scope) -> tuple[Match, Scope]:
        nonlocal st_ws_hits
        st_ws_hits += 1
        return orig_st_ws_m(self, scope)

    with monkeypatch.context() as mp:
        mp.setattr(WebSocketRoute, "matches", spy_st_ws_m)
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert st_ws_hits >= 3

    # 3. Instance-level APIWebSocketRoute.__dict__["matches"] bypass observed on HTTP
    api_ws_route = next(r for r in app.router.routes if type(r) is APIWebSocketRoute)
    inst_api_hits = 0

    def inst_api_m(scope: Scope) -> tuple[Match, Scope]:
        nonlocal inst_api_hits
        inst_api_hits += 1
        return orig_api_ws_m(api_ws_route, scope)

    api_ws_route.__dict__["matches"] = inst_api_m
    try:
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    finally:
        api_ws_route.__dict__.pop("matches", None)
    assert inst_api_hits >= 3

    # 4. Instance-level Starlette WebSocketRoute.matches & __dict__["matches"] observed on HTTP
    inst_st_hits = 0

    def inst_st_m(scope: Scope) -> tuple[Match, Scope]:
        nonlocal inst_st_hits
        inst_st_hits += 1
        return orig_st_ws_m(starlette_ws, scope)

    starlette_ws.__dict__["matches"] = inst_st_m
    try:
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    finally:
        starlette_ws.__dict__.pop("matches", None)
    assert inst_st_hits >= 3

    # 5. Instance-level ws_route.handle override does NOT break WS or HTTP
    ws_handle_hits = 0
    orig_ws_h = WebSocketRoute.handle

    async def inst_ws_h(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal ws_handle_hits
        ws_handle_hits += 1
        await orig_ws_h(starlette_ws, scope, receive, send)

    starlette_ws.__dict__["handle"] = inst_ws_h
    try:
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        with TestClient(app) as client:
            with client.websocket_connect("/ws/starlette") as ws:
                assert ws.receive_text() == "starlette-ws-ok"
    finally:
        starlette_ws.__dict__.pop("handle", None)
    assert ws_handle_hits == 1


def test_pr72_structural_profile_zero_cellvars_preimport_probe_and_gc() -> None:
    # 1. Zero-cellvars & local-slot hygiene locks
    assert fastapi_routing.APIRouter._resolve_direct_http.__code__.co_cellvars == ()
    assert fastapi_routing.APIRouter._resolve_direct_http.__code__.co_nlocals <= 60
    assert fastapi_routing._CAN_FAST_SKIP_WS_FOR_HTTP is True

    # 2. HTTP-only control app keeps has_skipped_ws_routes=False & empty tuple
    ctrl = FastAPI()

    @ctrl.get("/health")
    async def ctrl_health() -> dict[str, str]:
        return {"ok": "ctrl"}

    ctrl_st = ctrl.router._get_app_dispatch_state(ctrl.router.routes)
    assert ctrl_st is not None
    assert ctrl_st.has_skipped_ws_routes is False
    assert ctrl_st.http_skipped_ws_dicts == ()

    # 3. Mixed WS + HTTP + Mount app keeps ALL HTTP & Mount direct tables unpoisoned
    app = FastAPI()

    @app.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    async def raw_ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    app.router.routes.append(WebSocketRoute("/ws/raw", raw_ws_ep))

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    @app.get("/orgs/{org}/repos/{repo}")
    async def get_repo(org: str, repo: str) -> dict[str, str]:
        return {"org": org, "repo": repo}

    @app.get("/trailing/")
    async def trailing() -> dict[str, str]:
        return {"trailing": "yes"}

    sub = FastAPI()

    @sub.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"from": "sub"}

    app.mount("/sub", sub)

    st = app.router._get_app_dispatch_state(app.router.routes)
    assert st is not None
    assert st.has_skipped_ws_routes is True
    assert len(st.http_skipped_ws_dicts) == 2
    assert st.has_opaque_dynamic is False
    assert st.dynamic_by_first_seg is not None
    assert ("/health", "GET") in st.direct_static_http
    assert ("/items", "GET") in st.direct_single_param_http
    assert 4 in st.direct_multi_param_trie
    assert "sub" in st.direct_static_mounts
    assert "/ws/events" in st.direct_static_ws
    assert "/ws/raw" in st.direct_static_ws

    # 4. cProfile lock: 0 calls to WebSocketRoute.matches / APIWebSocketRoute.matches / _app_after_direct_miss
    async def _exercise_profile() -> None:
        direct_paths = [
            ("/health", 200),
            ("/items/abc", 200),
            ("/orgs/a/repos/b", 200),
            ("/sub/ping", 200),
        ]
        for p, code in direct_paths:
            for _ in range(5):
                assert (await _raw_asgi_http(app, p))[0] == code
        pr = cProfile.Profile()
        pr.enable()
        for p, code in direct_paths:
            for _ in range(30):
                assert (await _raw_asgi_http(app, p))[0] == code
        pr.disable()
        stats: dict[Any, Any] = cast(Any, pstats.Stats(pr)).stats
        called = {(k[0].replace("\\", "/").lower(), k[2]) for k in stats.keys()}
        for bad_file_part, bad_fn in (
            ("starlette/routing.py", "matches"),
            ("fastapi/routing.py", "matches"),
            ("fastapi/routing.py", "_app_after_direct_miss"),
        ):
            assert not any(
                bad_file_part in fname and fn == bad_fn for fname, fn in called
            ), f"Unexpected call to {bad_file_part}:{bad_fn} on post-WS direct paths"

        # 404 & slash redirect must ALSO avoid WebSocketRoute.matches
        for p, code in (("/missing/x", 404), ("/trailing", 307)):
            for _ in range(5):
                assert (await _raw_asgi_http(app, p))[0] == code
        pr_miss = cProfile.Profile()
        pr_miss.enable()
        for p, code in (("/missing/x", 404), ("/trailing", 307)):
            for _ in range(30):
                assert (await _raw_asgi_http(app, p))[0] == code
        pr_miss.disable()
        miss_stats: dict[Any, Any] = cast(Any, pstats.Stats(pr_miss)).stats
        miss_called = {
            (k[0].replace("\\", "/").lower(), k[2]) for k in miss_stats.keys()
        }
        for bad_file_part, bad_fn in (
            ("starlette/routing.py", "matches"),
            ("fastapi/routing.py", "matches"),
        ):
            assert not any(
                bad_file_part in fname and fn == bad_fn for fname, fn in miss_called
            ), f"Unexpected call to {bad_file_part}:{bad_fn} on post-WS 404/307"

    asyncio.run(_exercise_profile())

    # 5. Pre-import wrap probe in isolated subprocess
    probe_code = """
import starlette.routing as sr
hits = 0
_orig_ws_m = sr.WebSocketRoute.matches
def w_ws_m(self, scope):
    global hits
    hits += 1
    return _orig_ws_m(self, scope)
sr.WebSocketRoute.matches = w_ws_m

import asyncio
from fastapi import FastAPI, WebSocket
from fastapi import routing as fr
assert fr._CAN_FAST_SKIP_WS_FOR_HTTP is False
app = FastAPI()
@app.websocket("/ws/a")
async def ws_a(ws: WebSocket):
    await ws.accept()
    await ws.close()
@app.get("/health")
async def h():
    return {"ok": 1}
async def go():
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
        "method": "GET", "scheme": "http", "path": "/health",
        "raw_path": b"/health", "query_string": b"", "root_path": "",
        "headers": [], "client": ("127.0.0.1", 1), "server": ("testserver", 80),
    }
    st = 0
    async def recv(): return {"type": "http.request", "body": b"", "more_body": False}
    async def send(m):
        nonlocal st
        if m["type"] == "http.response.start": st = m["status"]
    await app(scope, recv, send)
    assert st == 200
asyncio.run(go())
assert hits >= 1, hits
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Pre-import WS wrap probe failed:\n{proc.stdout}\n{proc.stderr}"
    )

    # 6. Dynamic App GC (0/20 surviving) & steady-state gc.disable() <= 0 B FastAPI net
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        dyn_app = FastAPI()

        @dyn_app.websocket("/ws/d")
        async def _dws(ws: WebSocket) -> None:
            await ws.accept()
            await ws.close()

        @dyn_app.get("/ok")
        async def _dok() -> dict[str, int]:
            return {"ok": 1}

        assert asyncio.run(_raw_asgi_http(dyn_app, "/ok"))[0] == 200
        refs.append(weakref.ref(dyn_app))
        del dyn_app
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0

    async def _check_steady_zero_bytes() -> int:
        gc.collect()
        gc.disable()
        try:
            tracemalloc.start()
            for _ in range(100):
                await _raw_asgi_http(app, "/health")
                await _raw_asgi_http(app, "/sub/ping")
            snap1 = tracemalloc.take_snapshot()
            for _ in range(200):
                await _raw_asgi_http(app, "/health")
                await _raw_asgi_http(app, "/sub/ping")
            snap2 = tracemalloc.take_snapshot()
            tracemalloc.stop()
            diffs = snap2.compare_to(snap1, "filename")
            return sum(
                d.size_diff
                for d in diffs
                if "fastapi" in d.traceback[0].filename.replace("\\", "/").lower()
            )
        finally:
            gc.enable()

    assert asyncio.run(_check_steady_zero_bytes()) <= 0
