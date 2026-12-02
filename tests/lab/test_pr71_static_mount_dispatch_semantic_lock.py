import asyncio
import json
from typing import Any

import pytest
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.testclient import TestClient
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
