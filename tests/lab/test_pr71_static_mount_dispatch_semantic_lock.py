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
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi import routing as fastapi_routing
from fastapi._form_limits import _validate_form_limits
from fastapi.middleware.cors import CORSMiddleware
from fastapi.telemetry._api import _route_selected as _orig_route_selected
from fastapi.testclient import TestClient
from starlette import routing as starlette_routing
from starlette._utils import get_route_path as _orig_get_route_path
from starlette.convertors import PathConvertor
from starlette.routing import Mount, Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send


async def _raw_asgi_http(
    app: ASGIApp,
    path: str,
    *,
    method: str = "GET",
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
    root_path: str = "",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": query_string,
        "root_path": root_path,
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


def test_pr71_static_mount_scope_parity_ordering_precedence_and_redirects() -> None:
    app = FastAPI()

    # Mount BEFORE routes (previously poisoned all subsequent routes & 404 bucketing!)
    sub_early = FastAPI()

    @sub_early.get("/inspect")
    async def sub_early_inspect(request: Request) -> dict[str, Any]:
        return {
            "root_path": request.scope.get("root_path"),
            "app_root_path": request.scope.get("app_root_path"),
            "path": request.scope.get("path"),
            "path_params": dict(request.path_params),
            "url": str(request.url),
            "has_mw_astack": "fastapi_middleware_astack" in request.scope,
        }

    @sub_early.get("/users/{uid}")
    async def sub_early_user(uid: int) -> dict[str, int]:
        return {"uid": uid}

    @sub_early.get("/err404")
    async def sub_early_err() -> dict[str, str]:
        raise HTTPException(status_code=404, detail="sub not found")

    @sub_early.websocket("/ws")
    async def sub_early_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("from-sub-ws")
        await websocket.close()

    app.mount("/early", sub_early)

    # Routes registered AFTER /early mount (must stay fast & unshadowed on unrelated prefixes)
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    @app.get("/orgs/{org}/repos/{repo}")
    async def get_repo(org: str, repo: str) -> dict[str, str]:
        return {"org": org, "repo": repo}

    @app.websocket("/ws/chat")
    async def ws_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("main-ws")
        await websocket.close()

    # Shadowed HTTP & WS routes AFTER /early mount -> /early mount MUST win
    @app.get("/early/inspect")
    async def shadowed_by_early() -> dict[str, str]:
        return {"shadowed": "should-not-run"}

    @app.get("/early/{x}")
    async def shadowed_sp_by_early(x: str) -> dict[str, str]:
        return {"shadowed_sp": x}

    @app.get("/early/{x}/{y}")
    async def shadowed_mp_by_early(x: str, y: str) -> dict[str, str]:
        return {"shadowed_mp": f"{x}/{y}"}

    @app.websocket("/early/ws")
    async def shadowed_ws_by_early(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("shadowed-ws")
        await websocket.close()

    # Static route BEFORE /sub mount -> GET hits route, POST falls through PARTIAL to /sub mount!
    @app.get("/sub/special")
    async def sub_special_get() -> dict[str, str]:
        return {"from": "parent-get"}

    # Nested mounts on same first segment "sub": /sub/v1 BEFORE /sub
    sub_v1 = FastAPI()

    @sub_v1.get("/ping")
    async def sub_v1_ping() -> dict[str, str]:
        return {"from": "sub-v1"}

    sub_main = FastAPI()

    @sub_main.get("/ping")
    async def sub_main_ping() -> dict[str, str]:
        return {"from": "sub-main"}

    @sub_main.post("/special")
    async def sub_main_special_post() -> dict[str, str]:
        return {"from": "sub-main-post"}

    app.mount("/sub/v1", sub_v1)
    app.mount("/sub", sub_main)

    # Dynamic route BEFORE /dyn-mount -> /dyn-mount/{id} wins for 1-seg, mount wins for 2-seg
    @app.get("/dyn-mount/{item_id}")
    async def dyn_before_mount(item_id: str) -> dict[str, str]:
        return {"from": "dyn-route", "item_id": item_id}

    sub_dyn = FastAPI()

    @sub_dyn.get("/a/b")
    async def sub_dyn_ab() -> dict[str, str]:
        return {"from": "sub-dyn-ab"}

    app.mount("/dyn-mount", sub_dyn)

    # Raw ASGI app mount & Starlette Mount(routes=[...]) & CORS mount
    seen_raw_scope_checks: list[dict[str, Any]] = []

    async def raw_asgi(scope: Scope, receive: Receive, send: Send) -> None:
        seen_raw_scope_checks.append(
            {
                "has_route": "route" in scope,
                "router_is_app": scope.get("router") is app.router,
                "path_params": dict(scope.get("path_params", {})),
            }
        )
        payload = json.dumps(
            {
                "root_path": scope.get("root_path"),
                "app_root_path": scope.get("app_root_path"),
                "path": scope.get("path"),
                "endpoint_is_raw": scope.get("endpoint") is raw_asgi,
            }
        ).encode()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-length", str(len(payload)).encode("latin-1")),
                    (b"content-type", b"application/json"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": payload})

    app.mount("/raw", raw_asgi)

    async def starlette_ep(request: Request) -> Any:
        from starlette.responses import JSONResponse

        return JSONResponse({"from": "mount-routes"})

    app.router.routes.append(Mount("/mroutes", routes=[Route("/ok", starlette_ep)]))

    # 1. Early mount scope & sub-routes & error parity
    st, _, b = asyncio.run(_raw_asgi_http(app, "/early/inspect"))
    assert st == 200
    assert json.loads(b) == {
        "root_path": "/early",
        "app_root_path": "",
        "path": "/early/inspect",
        "path_params": {},
        "url": "http://testserver/early/inspect",
        "has_mw_astack": True,
    }

    # With outer root_path
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/outer/early/inspect", root_path="/outer")
    )
    assert st == 200
    d_outer = json.loads(b)
    assert d_outer["root_path"] == "/outer/early"
    assert d_outer["app_root_path"] == "/outer"

    st, _, b = asyncio.run(_raw_asgi_http(app, "/early/users/42"))
    assert st == 200 and json.loads(b) == {"uid": 42}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/early/err404"))
    assert st == 404 and json.loads(b) == {"detail": "sub not found"}

    # Shadowed static / single-param / multi-param routes registered AFTER /early MUST NOT win
    assert asyncio.run(_raw_asgi_http(app, "/early/unmatched"))[0] == 404
    assert asyncio.run(_raw_asgi_http(app, "/early/x/y"))[0] == 404

    # Newline in path must NOT match Mount regex (.* does not match \n, while [^/] does)
    st_nl_early, _, b_nl_early = asyncio.run(_raw_asgi_http(app, "/early/bad\nline"))
    assert st_nl_early == 200 and json.loads(b_nl_early) == {"shadowed_sp": "bad\nline"}
    st_nl_raw, _, _ = asyncio.run(_raw_asgi_http(app, "/raw/bad\nline"))
    assert st_nl_raw == 404

    # 2. Trailing slash redirect on Mount (/early -> 307 /early/)
    st, hdrs, b = asyncio.run(_raw_asgi_http(app, "/early"))
    assert st == 307 and b == b""
    assert dict(hdrs).get(b"location") == b"http://testserver/early/"

    # 3. Routes after /early mount work cleanly
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/health"))[2]) == {
        "status": "ok"
    }
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/items/abc"))[2]) == {
        "item_id": "abc"
    }
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/orgs/a/repos/b"))[2]) == {
        "org": "a",
        "repo": "b",
    }

    # 4. Static route before Mount vs POST falling through PARTIAL to Mount
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/sub/special"))[2]) == {
        "from": "parent-get"
    }
    assert json.loads(
        asyncio.run(_raw_asgi_http(app, "/sub/special", method="POST"))[2]
    ) == {"from": "sub-main-post"}

    # 5. Nested mounts /sub/v1 vs /sub exact order
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/sub/v1/ping"))[2]) == {
        "from": "sub-v1"
    }
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/sub/ping"))[2]) == {
        "from": "sub-main"
    }

    # 6. Dynamic route before /dyn-mount
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/dyn-mount/123"))[2]) == {
        "from": "dyn-route",
        "item_id": "123",
    }
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/dyn-mount/a/b"))[2]) == {
        "from": "sub-dyn-ab"
    }

    # 7. Raw ASGI mount keeps FastAPI APIRouter scope parity (no scope["route"], sets endpoint/router/path_params)
    seen_raw_scope_checks.clear()
    st, _, b = asyncio.run(_raw_asgi_http(app, "/raw/hello"))
    assert st == 200
    assert json.loads(b) == {
        "root_path": "/raw",
        "app_root_path": "",
        "path": "/raw/hello",
        "endpoint_is_raw": True,
    }
    assert seen_raw_scope_checks == [
        {"has_route": False, "router_is_app": True, "path_params": {}}
    ]

    # 8. Mount(routes=[...])
    st, _, b = asyncio.run(_raw_asgi_http(app, "/mroutes/ok"))
    assert st == 200 and json.loads(b) == {"from": "mount-routes"}

    # 9. WebSockets both on parent (after mount) and inside mounted sub-app
    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as ws1:
            assert ws1.receive_text() == "main-ws"
        with client.websocket_connect("/early/ws") as ws2:
            assert ws2.receive_text() == "from-sub-ws"

    # 10. Root mount ("/") and parameterized mount ("/orgs/{org}/sub") keep exact behavior
    root_app = FastAPI()
    catch_sub = FastAPI()

    @catch_sub.get("/anything")
    async def catch_any() -> dict[str, str]:
        return {"from": "root-mount"}

    @root_app.get("/before")
    async def before_root() -> dict[str, str]:
        return {"from": "before-root"}

    root_app.mount("/", catch_sub)

    @root_app.get("/after")
    async def after_root() -> dict[str, str]:
        return {"from": "after-root-shadowed"}

    assert json.loads(asyncio.run(_raw_asgi_http(root_app, "/before"))[2]) == {
        "from": "before-root"
    }
    assert json.loads(asyncio.run(_raw_asgi_http(root_app, "/anything"))[2]) == {
        "from": "root-mount"
    }
    assert asyncio.run(_raw_asgi_http(root_app, "/after"))[0] == 404

    # 11. CORSMiddleware on parent wraps mounted sub-app cleanly
    cors_parent = FastAPI()
    cors_parent.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )
    cors_parent.mount("/sub", sub_main)
    st_c, h_c, b_c = asyncio.run(
        _raw_asgi_http(
            cors_parent, "/sub/ping", headers=[(b"origin", b"https://example.com")]
        )
    )
    assert st_c == 200 and json.loads(b_c) == {"from": "sub-main"}
    assert dict(h_c).get(b"access-control-allow-origin") == b"*"

    # 12. Parameterized mount stays conservative and passes path_params cleanly
    param_parent = FastAPI()
    tenant_sub = FastAPI()

    @tenant_sub.get("/info")
    async def tenant_info(request: Request) -> dict[str, Any]:
        return {
            "tid": request.path_params.get("tid"),
            "root_path": request.scope.get("root_path"),
        }

    param_parent.mount("/tenants/{tid}", tenant_sub)

    @param_parent.get("/tenants/acme/info")
    async def shadowed_tenant() -> dict[str, str]:
        return {"from": "shadowed"}

    st_t, _, b_t = asyncio.run(_raw_asgi_http(param_parent, "/tenants/acme/info"))
    assert st_t == 200
    assert json.loads(b_t) == {"tid": "acme", "root_path": "/tenants/acme"}


def test_pr71_static_mount_monkeypatches_and_live_mutations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    sub = FastAPI()

    @sub.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"v": "1"}

    sub2 = FastAPI()

    @sub2.get("/ping")
    async def sub2_ping() -> dict[str, str]:
        return {"v": "2"}

    app.mount("/sub", sub)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "yes"}

    @app.websocket("/ws/ping")
    async def ws_ping(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("pong")
        await websocket.close()

    # Warm
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/sub/ping"))[2]) == {"v": "1"}
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/health"))[2]) == {"ok": "yes"}

    # 1. Live mutation of mount.app is immediately observed
    mount_route = next(r for r in app.router.routes if isinstance(r, Mount))
    mount_route.app = sub2
    try:
        assert json.loads(asyncio.run(_raw_asgi_http(app, "/sub/ping"))[2]) == {
            "v": "2"
        }
    finally:
        mount_route.app = sub

    # 2. Class-level Mount.matches monkeypatch observed on BOTH /sub/ping, /health, /missing, AND /ws/ping
    mm_hits = 0
    orig_mm = Mount.matches

    def spy_mm(self: Mount, scope: Scope) -> Any:
        nonlocal mm_hits
        mm_hits += 1
        return orig_mm(self, scope)

    with monkeypatch.context() as mp:
        mp.setattr(Mount, "matches", spy_mm)
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
        with TestClient(app) as client:
            with client.websocket_connect("/ws/ping") as ws:
                assert ws.receive_text() == "pong"
    assert mm_hits >= 4

    # 3. Class-level Mount.handle monkeypatch observed
    mh_hits = 0
    orig_mh = Mount.handle

    async def spy_mh(self: Mount, scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal mh_hits
        mh_hits += 1
        await orig_mh(self, scope, receive, send)

    with monkeypatch.context() as mp:
        mp.setattr(Mount, "handle", spy_mh)
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
    assert mh_hits == 1

    # 4. Instance-level mount_route.matches & mount_route.handle override observed
    inst_m_hits = 0

    def inst_matches(scope: Scope) -> Any:
        nonlocal inst_m_hits
        inst_m_hits += 1
        return orig_mm(mount_route, scope)

    mount_route.__dict__["matches"] = inst_matches
    try:
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/health"))[0] == 200
    finally:
        mount_route.__dict__.pop("matches", None)
    assert inst_m_hits >= 2

    inst_h_hits = 0

    async def inst_handle(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal inst_h_hits
        inst_h_hits += 1
        await orig_mh(mount_route, scope, receive, send)

    mount_route.__dict__["handle"] = inst_handle
    try:
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
    finally:
        mount_route.__dict__.pop("handle", None)
    assert inst_h_hits == 1

    # 5. PathConvertor.convert monkeypatch (class-level AND instance-level) observed
    pc_hits = 0
    orig_pc = PathConvertor.convert

    def spy_pc(self: PathConvertor, value: str) -> str:
        nonlocal pc_hits
        pc_hits += 1
        return orig_pc(self, value)

    with monkeypatch.context() as mp:
        mp.setattr(PathConvertor, "convert", spy_pc)
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub"))[0] == 307
    assert pc_hits == 2

    conv_obj = mount_route.param_convertors["path"]
    assert isinstance(conv_obj, PathConvertor)
    inst_pc_hits = 0

    def spy_inst_pc(value: str) -> str:
        nonlocal inst_pc_hits
        inst_pc_hits += 1
        return str(orig_pc(conv_obj, value))

    conv_obj.__dict__["convert"] = spy_inst_pc
    try:
        assert asyncio.run(_raw_asgi_http(app, "/sub/ping"))[0] == 200
        assert asyncio.run(_raw_asgi_http(app, "/sub"))[0] == 307
    finally:
        conv_obj.__dict__.pop("convert", None)
    assert inst_pc_hits == 2


def test_pr71_static_mount_structural_profile_and_zero_cellvars() -> None:
    # 1. Zero-cellvars & local-slot hygiene locks
    for fn_obj in (
        fastapi_routing.APIRouter._resolve_direct_http,
        fastapi_routing.APIRouter._resolve_direct_mount_http,
        fastapi_routing.APIRouter._resolve_direct_ws,
        fastapi_routing._check_indexed_redirect_slashes,
    ):
        assert fn_obj.__code__.co_cellvars == ()
    assert fastapi_routing.APIRouter._resolve_direct_http.__code__.co_nlocals <= 60
    assert (
        fastapi_routing.APIRouter._resolve_direct_mount_http.__code__.co_nlocals <= 30
    )

    # 2. Mount-free control app keeps empty mount index
    ctrl = FastAPI()

    @ctrl.get("/health")
    async def ctrl_health() -> dict[str, str]:
        return {"ok": "ctrl"}

    ctrl_state = ctrl.router._get_app_dispatch_state(ctrl.router.routes)
    assert ctrl_state is not None
    assert ctrl_state.has_static_mounts is False
    assert ctrl_state.direct_static_mounts == {}

    # 3. Mounted app dispatch state & unblocked post-mount routing tables
    app = FastAPI()
    sub_early = FastAPI()

    @sub_early.get("/ping")
    async def early_ping() -> dict[str, str]:
        return {"from": "early"}

    app.mount("/early", sub_early)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "main"}

    @app.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    @app.get("/orgs/{org}/repos/{repo}")
    async def get_repo(org: str, repo: str) -> dict[str, str]:
        return {"org": org, "repo": repo}

    # Shadowed HTTP routes after /early must NOT be indexed
    @app.get("/early/shadowed")
    async def shadowed_static() -> dict[str, str]:
        return {"bad": "static"}

    @app.get("/early/{x}")
    async def shadowed_sp(x: str) -> dict[str, str]:
        return {"bad": x}

    @app.get("/early/{x}/{y}")
    async def shadowed_mp(x: str, y: str) -> dict[str, str]:
        return {"bad": f"{x}/{y}"}

    sub_main = FastAPI()

    @sub_main.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"from": "sub"}

    app.mount("/sub", sub_main)

    async def raw_asgi(scope: Scope, receive: Receive, send: Send) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-length", b"2"),
                    (b"content-type", b"application/json"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": b"{}"})

    app.mount("/raw", raw_asgi)

    st = app.router._get_app_dispatch_state(app.router.routes)
    assert st is not None
    assert st.has_static_mounts is True
    assert st.has_opaque_dynamic is False
    assert st.dynamic_by_first_seg is not None
    assert ("/health", "GET") in st.direct_static_http
    assert ("/early/shadowed", "GET") not in st.direct_static_http
    assert ("/items", "GET") in st.direct_single_param_http
    assert ("/early", "GET") not in st.direct_single_param_http
    assert 4 in st.direct_multi_param_trie
    assert 3 not in st.direct_multi_param_trie
    assert set(st.direct_static_mounts.keys()) == {"early", "sub", "raw"}

    # WebSocket app with mount BEFORE WS routes: unrelated WS stays indexed, shadowed WS excluded
    ws_app = FastAPI()
    ws_app.mount("/early", sub_early)

    @ws_app.websocket("/ws/chat")
    async def ws_chat(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    @ws_app.websocket("/early/ws")
    async def shadowed_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.close()

    ws_st = ws_app.router._get_app_dispatch_state(ws_app.router.routes)
    assert ws_st is not None
    assert ws_st.has_static_mounts is True
    assert "/ws/chat" in ws_st.direct_static_ws
    assert "/early/ws" not in ws_st.direct_static_ws

    # 4. cProfile lock: 0 calls to Mount.matches, Mount.handle, PathConvertor.convert, get_route_path
    async def _exercise_paths() -> None:
        direct_paths = [
            ("/sub/ping", 200),
            ("/raw/hello", 200),
            ("/health", 200),
            ("/items/abc", 200),
            ("/orgs/a/repos/b", 200),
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
        called_names = {(k[0].replace("\\", "/").lower(), k[2]) for k in stats.keys()}
        for bad_file_part, bad_fn in (
            ("starlette/routing.py", "matches"),
            ("starlette/routing.py", "handle"),
            ("starlette/convertors.py", "convert"),
            ("starlette/_utils.py", "get_route_path"),
            ("fastapi/routing.py", "_app_after_direct_miss"),
        ):
            assert not any(
                bad_file_part in fname and fn == bad_fn for fname, fn in called_names
            ), f"Unexpected call to {bad_file_part}:{bad_fn} on direct paths"

        # Slash redirect to Mount (/early -> 307) must also avoid Mount.matches & PathConvertor.convert
        for _ in range(5):
            assert (await _raw_asgi_http(app, "/early"))[0] == 307
        pr_redir = cProfile.Profile()
        pr_redir.enable()
        for _ in range(30):
            assert (await _raw_asgi_http(app, "/early"))[0] == 307
        pr_redir.disable()
        redir_stats: dict[Any, Any] = cast(Any, pstats.Stats(pr_redir)).stats
        redir_names = {
            (k[0].replace("\\", "/").lower(), k[2]) for k in redir_stats.keys()
        }
        for bad_file_part, bad_fn in (
            ("starlette/routing.py", "matches"),
            ("starlette/convertors.py", "convert"),
            ("starlette/responses.py", "__init__"),
        ):
            assert not any(
                bad_file_part in fname and fn == bad_fn for fname, fn in redir_names
            ), f"Unexpected call to {bad_file_part}:{bad_fn} on mount redirect"

    asyncio.run(_exercise_paths())


def test_pr71_static_mount_edge_cases_telemetry_gc_and_preimport_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Exact path /early (no trailing slash) registered AFTER Mount("/early") matches static route
    app = FastAPI()
    sub_early = FastAPI()

    @sub_early.get("/ping")
    async def early_ping() -> dict[str, str]:
        return {"from": "early-sub"}

    app.mount("/early", sub_early)

    @app.get("/early")
    async def exact_early() -> dict[str, str]:
        return {"from": "exact-early-route"}

    assert json.loads(asyncio.run(_raw_asgi_http(app, "/early"))[2]) == {
        "from": "exact-early-route"
    }
    assert json.loads(asyncio.run(_raw_asgi_http(app, "/early/ping"))[2]) == {
        "from": "early-sub"
    }

    # 2. Unindexed-mount blocker chain: dyn route -> Mount("/blk", s1) -> Mount("/blk/v2", s2)
    #    /blk/v2/ping MUST hit s1 (Mount "/blk"), NOT jump ahead to s2!
    blk_app = FastAPI()
    s1 = FastAPI()
    s2 = FastAPI()

    @s1.get("/v2/ping")
    async def s1_v2_ping() -> dict[str, str]:
        return {"from": "s1-outer-mount"}

    @s2.get("/ping")
    async def s2_ping() -> dict[str, str]:
        return {"from": "s2-inner-mount"}

    @blk_app.get("/blk/special/{item_id}")
    async def blk_special(item_id: str) -> dict[str, str]:
        return {"from": "blk-special", "id": item_id}

    blk_app.mount("/blk", s1)
    blk_app.mount("/blk/v2", s2)

    assert json.loads(asyncio.run(_raw_asgi_http(blk_app, "/blk/special/7"))[2]) == {
        "from": "blk-special",
        "id": "7",
    }
    assert json.loads(asyncio.run(_raw_asgi_http(blk_app, "/blk/v2/ping"))[2]) == {
        "from": "s1-outer-mount"
    }

    # 3. starlette.routing.get_route_path monkeypatch, path_regex & param_convertors mutation,
    #    telemetry mount=True, parent form_limits, and path_params fresh copy
    obs_app = FastAPI()
    obs_app.router.form_limits = _validate_form_limits({"max_fields": 17})
    seen_inner: list[dict[str, Any]] = []

    async def inspect_asgi(scope: Scope, receive: Receive, send: Send) -> None:
        seen_inner.append(
            {
                "path_params": scope.get("path_params"),
                "form_limits": scope.get("fastapi", {}).get("form_limits"),
            }
        )
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-length", b"2"),
                    (b"content-type", b"application/json"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": b"{}"})

    obs_app.mount("/obs", inspect_asgi)

    @obs_app.get("/ok")
    async def obs_ok() -> dict[str, str]:
        return {"ok": "1"}

    # Warm
    assert asyncio.run(_raw_asgi_http(obs_app, "/obs/a"))[0] == 200
    assert asyncio.run(_raw_asgi_http(obs_app, "/ok"))[0] == 200

    # Verify form_limits propagated and outer path_params copied (not aliased)
    outer_pp = {"outer": "v"}

    async def _call_with_outer_pp_and_telemetry() -> None:
        tel_events: list[tuple[str | None, bool]] = []

        def spy_tel(*, scope: Scope, path: str | None, mount: bool = False) -> None:
            tel_events.append((path, mount))
            _orig_route_selected(scope=scope, path=path, mount=mount)

        scope: Scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/obs/check",
            "raw_path": b"/obs/check",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "path_params": outer_pp,
            "fastapi.telemetry": object(),
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }

        async def recv() -> Message:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: Message) -> None:
            pass

        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "_route_selected", spy_tel)
            seen_inner.clear()
            await obs_app(scope, recv, send)

        assert tel_events == [("/obs/{path}", True)]
        assert seen_inner[-1]["path_params"] == {"outer": "v"}
        assert seen_inner[-1]["path_params"] is not outer_pp
        assert seen_inner[-1]["form_limits"] is not None

    asyncio.run(_call_with_outer_pp_and_telemetry())

    # Monkeypatch starlette.routing.get_route_path -> observed on both /obs/a and /ok and /missing
    grp_hits = 0

    def spy_grp(scope: Scope) -> str:
        nonlocal grp_hits
        grp_hits += 1
        return _orig_get_route_path(scope)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_routing, "get_route_path", spy_grp)
        assert asyncio.run(_raw_asgi_http(obs_app, "/obs/a"))[0] == 200
        assert asyncio.run(_raw_asgi_http(obs_app, "/ok"))[0] == 200
        assert asyncio.run(_raw_asgi_http(obs_app, "/missing"))[0] == 404
    assert grp_hits >= 3

    # Mutate mount_route.path_regex -> observed immediately
    m_route = next(r for r in obs_app.router.routes if isinstance(r, Mount))
    orig_rx = m_route.path_regex
    m_route.path_regex = re.compile(r"^/alt/(?P<path>.*)$")
    try:
        assert asyncio.run(_raw_asgi_http(obs_app, "/alt/hi"))[0] == 200
        assert asyncio.run(_raw_asgi_http(obs_app, "/obs/hi"))[0] == 404
    finally:
        m_route.path_regex = orig_rx
    assert asyncio.run(_raw_asgi_http(obs_app, "/obs/hi"))[0] == 200

    # 4. Pre-import wrap probe in isolated subprocess
    probe_code = """
import starlette.routing as sr
import starlette.convertors as sc
hits = {"mm": 0, "mh": 0, "pc": 0}
_orig_mm = sr.Mount.matches
_orig_mh = sr.Mount.handle
_orig_pc = sc.PathConvertor.convert
def w_mm(self, scope):
    hits["mm"] += 1
    return _orig_mm(self, scope)
async def w_mh(self, scope, receive, send):
    hits["mh"] += 1
    return await _orig_mh(self, scope, receive, send)
def w_pc(self, value):
    hits["pc"] += 1
    return _orig_pc(self, value)
sr.Mount.matches = w_mm
sr.Mount.handle = w_mh
sc.PathConvertor.convert = w_pc

import asyncio
from fastapi import FastAPI
from fastapi import routing as fr
assert fr._CAN_FAST_STATIC_MOUNT is False
app = FastAPI()
sub = FastAPI()
@sub.get("/ping")
async def p():
    return {"ok": 1}
app.mount("/sub", sub)
async def go():
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
        "method": "GET", "scheme": "http", "path": "/sub/ping",
        "raw_path": b"/sub/ping", "query_string": b"", "root_path": "",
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
assert hits["mm"] >= 1 and hits["mh"] >= 1 and hits["pc"] >= 1, hits
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Pre-import probe failed:\n{proc.stdout}\n{proc.stderr}"
    )

    # 5. Dynamic App GC (0/20 surviving) & steady-state gc.disable() 0 B FastAPI net
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        dyn_parent = FastAPI()
        dyn_sub = FastAPI()

        @dyn_sub.get("/p")
        async def _dp() -> dict[str, int]:
            return {"ok": 1}

        dyn_parent.mount("/m", dyn_sub)
        assert asyncio.run(_raw_asgi_http(dyn_parent, "/m/p"))[0] == 200
        refs.append(weakref.ref(dyn_parent))
        del dyn_parent, dyn_sub
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0

    async def _check_steady_zero_bytes() -> int:
        gc.collect()
        gc.disable()
        try:
            tracemalloc.start()
            for _ in range(100):
                await _raw_asgi_http(app, "/early/ping")
                await _raw_asgi_http(app, "/early")
            snap1 = tracemalloc.take_snapshot()
            for _ in range(200):
                await _raw_asgi_http(app, "/early/ping")
                await _raw_asgi_http(app, "/early")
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
