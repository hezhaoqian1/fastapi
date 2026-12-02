import asyncio
import cProfile
import gc
import json
import pstats
import re
import subprocess
import sys
import tracemalloc
import weakref
from typing import Any, cast

import pytest
from fastapi import FastAPI, WebSocket
from fastapi import routing as fastapi_routing
from fastapi.middleware.cors import CORSMiddleware
from fastapi.telemetry._api import _route_selected as _orig_route_selected
from fastapi.testclient import TestClient
from starlette import routing as starlette_routing
from starlette._utils import get_route_path as _orig_get_route_path
from starlette.convertors import PathConvertor
from starlette.routing import Match, Mount, WebSocketRoute
from starlette.types import ASGIApp, Message, Receive, Scope, Send


async def _raw_asgi_ws(
    app: ASGIApp,
    path: str,
    *,
    root_path: str = "",
    headers: list[tuple[bytes, bytes]] | None = None,
    extra_scope: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    scope: Scope = {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "root_path": root_path,
        "headers": list(headers or []),
        "subprotocols": [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    if extra_scope:
        scope.update(extra_scope)
    sent: list[dict[str, Any]] = []
    connect_sent = False

    async def receive() -> Message:
        nonlocal connect_sent
        if not connect_sent:
            connect_sent = True
            return {"type": "websocket.connect"}
        return {"type": "websocket.disconnect", "code": 1000}

    async def send(message: Message) -> None:
        sent.append(dict(message))

    await app(scope, receive, send)
    return sent


def test_pr73_static_mount_ws_scope_parity_ordering_precedence_and_subapps() -> None:
    app = FastAPI()

    # 1. Early static Mount BEFORE top-level HTTP & WS routes
    sub_early = FastAPI()

    @sub_early.websocket("/inspect")
    async def sub_early_inspect(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text(
            json.dumps(
                {
                    "root_path": websocket.scope.get("root_path"),
                    "app_root_path": websocket.scope.get("app_root_path"),
                    "path": websocket.scope.get("path"),
                    "path_params": dict(websocket.path_params),
                    "has_mw_astack": "fastapi_middleware_astack" in websocket.scope,
                }
            )
        )
        await websocket.close()

    @sub_early.websocket("/rooms/{room_id}")
    async def sub_early_room(websocket: WebSocket, room_id: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"early-room:{room_id}")
        await websocket.close()

    app.mount("/early", sub_early)

    # HTTP routes in between (must not block WS mount dispatch)
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "1"}

    # Shadowed WS routes registered AFTER /early mount -> /early mount MUST win
    @app.websocket("/early/inspect")
    async def shadowed_early_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("shadowed")
        await websocket.close()

    # Static WS route BEFORE /sub mount -> static WS wins on /sub/special
    @app.websocket("/sub/special")
    async def sub_special_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("parent-special-ws")
        await websocket.close()

    # Nested mounts on same first segment: /sub/v1 BEFORE /sub
    sub_v1 = FastAPI()

    @sub_v1.websocket("/chat")
    async def sub_v1_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("sub-v1-chat")
        await websocket.close()

    sub_main = FastAPI()

    @sub_main.websocket("/chat")
    async def sub_main_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("sub-main-chat")
        await websocket.close()

    app.mount("/sub/v1", sub_v1)
    app.mount("/sub", sub_main)

    # Dynamic WS route BEFORE /dyn-ws mount -> /dyn-ws/{room} wins for 1-seg, mount wins for 2-seg
    @app.websocket("/dyn-ws/{room}")
    async def dyn_ws_before(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"parent-dyn:{room}")
        await websocket.close()

    sub_dyn = FastAPI()

    @sub_dyn.websocket("/a/b")
    async def sub_dyn_ab(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("sub-dyn-ab")
        await websocket.close()

    app.mount("/dyn-ws", sub_dyn)

    # Raw ASGI WS mount (check exact FastAPI APIRouter scope parity)
    seen_raw_checks: list[dict[str, Any]] = []

    async def raw_ws_asgi(scope: Scope, receive: Receive, send: Send) -> None:
        seen_raw_checks.append(
            {
                "has_route": "route" in scope,
                "router_is_app": scope.get("router") is app.router,
                "root_path": scope.get("root_path"),
                "app_root_path": scope.get("app_root_path"),
                "endpoint_is_raw": scope.get("endpoint") is raw_ws_asgi,
                "path_params": dict(scope.get("path_params", {})),
            }
        )
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": "raw-ws-ok"})
        await send({"type": "websocket.close"})

    app.mount("/rawws", raw_ws_asgi)

    # Starlette Mount(routes=[WebSocketRoute(...)])
    async def starlette_ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("mount-ws-routes")
        await websocket.close()

    app.router.routes.append(
        Mount("/mws", routes=[WebSocketRoute("/ok", starlette_ws_ep)])
    )

    # 1. Scope parity & outer root_path & parameterized sub-route
    msgs = asyncio.run(_raw_asgi_ws(app, "/early/inspect"))
    assert msgs[0]["type"] == "websocket.accept"
    assert json.loads(msgs[1]["text"]) == {
        "root_path": "/early",
        "app_root_path": "",
        "path": "/early/inspect",
        "path_params": {},
        "has_mw_astack": True,
    }

    msgs_outer = asyncio.run(
        _raw_asgi_ws(app, "/outer/early/inspect", root_path="/outer")
    )
    d_outer = json.loads(msgs_outer[1]["text"])
    assert d_outer["root_path"] == "/outer/early"
    assert d_outer["app_root_path"] == "/outer"

    msgs_room = asyncio.run(_raw_asgi_ws(app, "/early/rooms/42"))
    assert msgs_room[1]["text"] == "early-room:42"

    # Newline in WS path must NOT match Mount regex (.* excludes \n)
    msgs_nl = asyncio.run(_raw_asgi_ws(app, "/rawws/bad\nline"))
    assert msgs_nl[0]["type"] == "websocket.close"

    # 2. Static WS before mount + nested mount declaration order
    assert asyncio.run(_raw_asgi_ws(app, "/sub/special"))[1]["text"] == (
        "parent-special-ws"
    )
    assert asyncio.run(_raw_asgi_ws(app, "/sub/v1/chat"))[1]["text"] == "sub-v1-chat"
    assert asyncio.run(_raw_asgi_ws(app, "/sub/chat"))[1]["text"] == "sub-main-chat"

    # 3. Dynamic WS before /dyn-ws mount
    assert asyncio.run(_raw_asgi_ws(app, "/dyn-ws/lobby"))[1]["text"] == (
        "parent-dyn:lobby"
    )
    assert asyncio.run(_raw_asgi_ws(app, "/dyn-ws/a/b"))[1]["text"] == "sub-dyn-ab"

    # 4. Raw ASGI WS mount exact scope parity
    seen_raw_checks.clear()
    msgs_raw = asyncio.run(_raw_asgi_ws(app, "/rawws/hi"))
    assert msgs_raw[1]["text"] == "raw-ws-ok"
    assert seen_raw_checks == [
        {
            "has_route": False,
            "router_is_app": True,
            "root_path": "/rawws",
            "app_root_path": "",
            "endpoint_is_raw": True,
            "path_params": {},
        }
    ]

    # 5. Mount(routes=[WebSocketRoute(...)]) & TestClient integration
    with TestClient(app) as client:
        with client.websocket_connect("/mws/ok") as ws:
            assert ws.receive_text() == "mount-ws-routes"
        with client.websocket_connect("/sub/v1/chat") as ws2:
            assert ws2.receive_text() == "sub-v1-chat"

    # 6. Unindexed mount blocker chain for WS: dyn WS -> Mount("/blk", s1) -> Mount("/blk/v2", s2)
    blk_app = FastAPI()
    s1 = FastAPI()
    s2 = FastAPI()

    @s1.websocket("/v2/chat")
    async def s1_v2_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("s1-outer")
        await websocket.close()

    @s2.websocket("/chat")
    async def s2_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("s2-inner")
        await websocket.close()

    @blk_app.websocket("/blk/special/{rid}")
    async def blk_special_ws(websocket: WebSocket, rid: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"blk-special:{rid}")
        await websocket.close()

    blk_app.mount("/blk", s1)
    blk_app.mount("/blk/v2", s2)

    assert asyncio.run(_raw_asgi_ws(blk_app, "/blk/special/9"))[1]["text"] == (
        "blk-special:9"
    )
    assert asyncio.run(_raw_asgi_ws(blk_app, "/blk/v2/chat"))[1]["text"] == "s1-outer"

    # 7. CORSMiddleware parent + mounted WS sub-app
    cors_app = FastAPI()
    cors_app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )
    cors_app.mount("/sub", sub_main)
    assert asyncio.run(_raw_asgi_ws(cors_app, "/sub/chat"))[1]["text"] == (
        "sub-main-chat"
    )


def test_pr73_static_mount_ws_monkeypatches_and_live_mutations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    sub1 = FastAPI()
    sub2 = FastAPI()

    @sub1.websocket("/ping")
    async def sub1_ping(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("ws-v1")
        await websocket.close()

    @sub2.websocket("/ping")
    async def sub2_ping(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("ws-v2")
        await websocket.close()

    app.mount("/sub", sub1)

    # Warm
    assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"

    # 1. Live mutation of mount.app observed on WS
    mount_route = next(r for r in app.router.routes if isinstance(r, Mount))
    mount_route.app = sub2
    try:
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v2"
    finally:
        mount_route.app = sub1

    # 2. Class-level Mount.matches monkeypatch observed on WS
    mm_hits = 0
    orig_mm = Mount.matches

    def spy_mm(self: Mount, scope: Scope) -> tuple[Match, Scope]:
        nonlocal mm_hits
        mm_hits += 1
        return orig_mm(self, scope)

    with monkeypatch.context() as mp:
        mp.setattr(Mount, "matches", spy_mm)
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    assert mm_hits == 1

    # 3. Class-level Mount.handle monkeypatch observed on WS
    mh_hits = 0
    orig_mh = Mount.handle

    async def spy_mh(self: Mount, scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal mh_hits
        mh_hits += 1
        await orig_mh(self, scope, receive, send)

    with monkeypatch.context() as mp:
        mp.setattr(Mount, "handle", spy_mh)
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    assert mh_hits == 1

    # 4. Class-level & instance-level PathConvertor.convert monkeypatch observed on WS
    pc_hits = 0
    orig_pc = PathConvertor.convert

    def spy_pc(self: PathConvertor, value: str) -> str:
        nonlocal pc_hits
        pc_hits += 1
        return orig_pc(self, value)

    with monkeypatch.context() as mp:
        mp.setattr(PathConvertor, "convert", spy_pc)
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    assert pc_hits == 1

    conv_obj = mount_route.param_convertors["path"]
    assert isinstance(conv_obj, PathConvertor)
    inst_pc_hits = 0

    def spy_inst_pc(value: str) -> str:
        nonlocal inst_pc_hits
        inst_pc_hits += 1
        return orig_pc(conv_obj, value)

    conv_obj.__dict__["convert"] = spy_inst_pc
    try:
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    finally:
        conv_obj.__dict__.pop("convert", None)
    assert inst_pc_hits == 1

    # 5. starlette.routing.get_route_path monkeypatch observed on WS
    grp_hits = 0

    def spy_grp(scope: Scope) -> str:
        nonlocal grp_hits
        grp_hits += 1
        return _orig_get_route_path(scope)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_routing, "get_route_path", spy_grp)
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    assert grp_hits >= 1

    # 6. mount_route.path_regex mutation & instance __dict__["matches"/"handle"] observed
    orig_rx = mount_route.path_regex
    mount_route.path_regex = re.compile(r"^/altws/(?P<path>.*)$")
    try:
        assert asyncio.run(_raw_asgi_ws(app, "/altws/ping"))[1]["text"] == "ws-v1"
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[0]["type"] == (
            "websocket.close"
        )
    finally:
        mount_route.path_regex = orig_rx

    inst_h_hits = 0

    async def inst_h(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal inst_h_hits
        inst_h_hits += 1
        await orig_mh(mount_route, scope, receive, send)

    mount_route.__dict__["handle"] = inst_h
    try:
        assert asyncio.run(_raw_asgi_ws(app, "/sub/ping"))[1]["text"] == "ws-v1"
    finally:
        mount_route.__dict__.pop("handle", None)
    assert inst_h_hits == 1


def test_pr73_structural_profile_telemetry_zero_cellvars_preimport_and_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Zero-cellvars & local-slot hygiene locks
    for fn_obj in (
        fastapi_routing.APIRouter._resolve_direct_ws,
        fastapi_routing.APIRouter._resolve_direct_mount_ws,
    ):
        assert fn_obj.__code__.co_cellvars == ()
    assert fastapi_routing.APIRouter._resolve_direct_ws.__code__.co_nlocals <= 45
    assert fastapi_routing.APIRouter._resolve_direct_mount_ws.__code__.co_nlocals <= 30

    # 2. Mount-free WS app keeps empty direct_static_mounts_ws
    ctrl = FastAPI()

    @ctrl.websocket("/ws/ping")
    async def ctrl_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    ctrl_st = ctrl.router._get_app_dispatch_state(ctrl.router.routes)
    assert ctrl_st is not None
    assert ctrl_st.direct_static_mounts_ws == {}

    # 3. Parent app with ONLY mounted WS sub-apps (no top-level WS routes) + HTTP routes
    app = FastAPI()
    sub = FastAPI()

    @sub.websocket("/chat")
    async def sub_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("ok")
        await websocket.close()

    @sub.websocket("/rooms/{room_id}")
    async def sub_room(websocket: WebSocket, room_id: str) -> None:
        await websocket.accept()
        await websocket.send_text(room_id)
        await websocket.close()

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "1"}

    app.mount("/sub", sub)

    seen_pp: list[dict[str, Any]] = []
    record_pp = False

    async def raw_ws(scope: Scope, receive: Receive, send: Send) -> None:
        if record_pp:
            seen_pp.append(dict(scope.get("path_params", {})))
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close"})

    app.mount("/rawws", raw_ws)

    st = app.router._get_app_dispatch_state(app.router.routes)
    assert st is not None
    assert set(st.direct_static_mounts_ws.keys()) == {"sub", "rawws"}

    # 4. cProfile lock: 0 calls to Mount.matches, Mount.handle, PathConvertor.convert, get_route_path, _app_after_direct_miss
    async def _exercise_profile() -> None:
        for path in ("/sub/chat", "/sub/rooms/7", "/rawws/hi"):
            for _ in range(5):
                msgs = await _raw_asgi_ws(app, path)
                assert msgs[0]["type"] == "websocket.accept"
        pr = cProfile.Profile()
        pr.enable()
        for path in ("/sub/chat", "/sub/rooms/7", "/rawws/hi"):
            for _ in range(30):
                msgs = await _raw_asgi_ws(app, path)
                assert msgs[0]["type"] == "websocket.accept"
        pr.disable()
        stats: dict[Any, Any] = cast(Any, pstats.Stats(pr)).stats
        called = {(k[0].replace("\\", "/").lower(), k[2]) for k in stats.keys()}
        for bad_file_part, bad_fn in (
            ("starlette/routing.py", "matches"),
            ("starlette/routing.py", "handle"),
            ("starlette/convertors.py", "convert"),
            ("starlette/_utils.py", "get_route_path"),
            ("fastapi/routing.py", "_app_after_direct_miss"),
        ):
            assert not any(
                bad_file_part in fname and fn == bad_fn for fname, fn in called
            ), f"Unexpected call to {bad_file_part}:{bad_fn} on direct WS mount"

    asyncio.run(_exercise_profile())

    # 5. Telemetry mount=True, outer path_params copied (not aliased), explicit path_params=None raises TypeError
    tel_events: list[tuple[str | None, bool]] = []

    def spy_tel(*, scope: Scope, path: str | None, mount: bool = False) -> None:
        tel_events.append((path, mount))
        _orig_route_selected(scope=scope, path=path, mount=mount)

    outer_pp = {"outer": "1"}
    record_pp = True
    try:
        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "_route_selected", spy_tel)
            seen_pp.clear()
            msgs_tel = asyncio.run(
                _raw_asgi_ws(
                    app,
                    "/rawws/check",
                    extra_scope={
                        "path_params": outer_pp,
                        "fastapi.telemetry": object(),
                    },
                )
            )
    finally:
        record_pp = False
    assert msgs_tel[0]["type"] == "websocket.accept"
    assert tel_events == [("/rawws/{path}", True)]
    assert seen_pp == [{"outer": "1"}]

    with pytest.raises(TypeError):
        asyncio.run(
            _raw_asgi_ws(app, "/rawws/nullpp", extra_scope={"path_params": None})
        )

    # 6. Earlier HTTP route __dict__["matches"] mutation observed on WS mount path
    health_route = next(
        r for r in app.router.routes if getattr(r, "path", None) == "/health"
    )
    h_ws_hits = 0
    orig_h_matches = health_route.matches

    def spy_h_m(scope: Scope) -> tuple[Match, Scope]:
        nonlocal h_ws_hits
        h_ws_hits += 1
        return orig_h_matches(scope)

    health_route.__dict__["matches"] = spy_h_m
    try:
        assert asyncio.run(_raw_asgi_ws(app, "/sub/chat"))[0]["type"] == (
            "websocket.accept"
        )
    finally:
        health_route.__dict__.pop("matches", None)
    assert h_ws_hits == 1

    # 7. Pre-import wrap probe for WS Mount
    probe_code = """
import starlette.routing as sr
hits = {"mm": 0, "mh": 0}
_orig_mm = sr.Mount.matches
_orig_mh = sr.Mount.handle
def w_mm(self, scope):
    hits["mm"] += 1
    return _orig_mm(self, scope)
async def w_mh(self, scope, receive, send):
    hits["mh"] += 1
    return await _orig_mh(self, scope, receive, send)
sr.Mount.matches = w_mm
sr.Mount.handle = w_mh

import asyncio
from fastapi import FastAPI, WebSocket
from fastapi import routing as fr
assert fr._CAN_FAST_STATIC_MOUNT is False
app = FastAPI()
sub = FastAPI()
@sub.websocket("/chat")
async def c(ws: WebSocket):
    await ws.accept()
    await ws.close()
app.mount("/sub", sub)
async def go():
    scope = {
        "type": "websocket", "asgi": {"version": "3.0"}, "scheme": "ws",
        "path": "/sub/chat", "raw_path": b"/sub/chat", "query_string": b"",
        "root_path": "", "headers": [], "subprotocols": [],
        "client": ("127.0.0.1", 1), "server": ("testserver", 80),
    }
    sent = []
    async def recv(): return {"type": "websocket.connect"}
    async def send(m): sent.append(m["type"])
    await app(scope, recv, send)
    assert sent[0] == "websocket.accept"
asyncio.run(go())
assert hits["mm"] >= 1 and hits["mh"] >= 1, hits
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Pre-import WS mount probe failed:\n{proc.stdout}\n{proc.stderr}"
    )

    # 8. Dynamic App GC (0/20) & steady-state gc.disable() <= 0 B FastAPI net
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        dp = FastAPI()
        ds = FastAPI()

        @ds.websocket("/w")
        async def _dw(ws: WebSocket) -> None:
            await ws.accept()
            await ws.close()

        dp.mount("/m", ds)
        assert asyncio.run(_raw_asgi_ws(dp, "/m/w"))[0]["type"] == "websocket.accept"
        refs.append(weakref.ref(dp))
        del dp, ds
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0

    async def _check_steady_zero_bytes() -> tuple[int, int]:
        for _ in range(20):
            await _raw_asgi_ws(app, "/sub/chat")
            await _raw_asgi_ws(app, "/rawws/hi")
        gc.collect()
        gc.disable()
        try:
            tracemalloc.start()
            for _ in range(100):
                await _raw_asgi_ws(app, "/sub/chat")
                await _raw_asgi_ws(app, "/rawws/hi")
            snap1 = tracemalloc.take_snapshot()
            for _ in range(200):
                await _raw_asgi_ws(app, "/sub/chat")
                await _raw_asgi_ws(app, "/rawws/hi")
            snap2 = tracemalloc.take_snapshot()
            for _ in range(400):
                await _raw_asgi_ws(app, "/sub/chat")
                await _raw_asgi_ws(app, "/rawws/hi")
            snap3 = tracemalloc.take_snapshot()
            tracemalloc.stop()

            def _net(a: tracemalloc.Snapshot, b: tracemalloc.Snapshot) -> int:
                return sum(
                    d.size_diff
                    for d in b.compare_to(a, "filename")
                    if "/fastapi/fastapi/"
                    in d.traceback[0].filename.replace("\\", "/").lower()
                )

            return _net(snap1, snap2), _net(snap2, snap3)
        finally:
            gc.enable()

    net_200, net_400 = asyncio.run(_check_steady_zero_bytes())
    assert net_200 <= 256 and net_400 <= 256
