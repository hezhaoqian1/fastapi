import asyncio
import cProfile
import gc
import pstats
import weakref
from collections.abc import AsyncIterator
from typing import Annotated, Any
from uuid import UUID

import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.routing import APIWebSocketRoute
from fastapi.testclient import TestClient
from starlette.convertors import StringConvertor
from starlette.routing import Match, WebSocketRoute
from starlette.types import Scope


def test_pr68_multi_param_and_non_trailing_ws_top_and_included_parity() -> None:
    app = FastAPI()
    app.add_middleware(CORSMiddleware, allow_origins=["https://example.com"])
    events: list[str] = []

    async def req_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req_ok"
        finally:
            events.append("req_exit")

    async def fn_dep() -> AsyncIterator[str]:
        events.append("fn_enter")
        try:
            yield "fn_ok"
        finally:
            events.append("fn_exit")

    @app.websocket("/ws/orgs/{org}/rooms/{room}")
    async def top_multi2(
        websocket: WebSocket,
        org: str,
        room: int,
        bg: BackgroundTasks,
        r_val: Annotated[str, Depends(req_dep, scope="request")],
        f_val: Annotated[str, Depends(fn_dep, scope="function")],
    ) -> None:
        await websocket.accept()
        bg.add_task(events.append, "bg_ran")
        await websocket.send_json(
            {
                "org": org,
                "room": room,
                "r": r_val,
                "f": f_val,
                "pp": dict(websocket.path_params),
            }
        )
        await websocket.close()

    @app.websocket("/ws/rooms/{room}/events")
    async def top_mid_param(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_json(
            {"route": "top_mid", "room": room, "pp": dict(websocket.path_params)}
        )
        await websocket.close()

    # Nested 2-level include_router with 3-param & non-trailing WS
    outer = APIRouter(prefix="/api")
    inner = APIRouter(prefix="/v1")

    @inner.websocket("/tenants/{tenant}/orgs/{org}/rooms/{room}")
    async def nested_multi3(
        websocket: WebSocket,
        tenant: str,
        org: str,
        room: int,
    ) -> None:
        await websocket.accept()
        await websocket.send_json(
            {
                "route": "nested_multi3",
                "tenant": tenant,
                "org": org,
                "room": room,
                "pp": dict(websocket.path_params),
            }
        )
        await websocket.close()

    @inner.websocket("/rooms/{room}/status")
    async def nested_mid(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_json({"route": "nested_mid", "room": room})
        await websocket.close()

    outer.include_router(inner)
    app.include_router(outer)

    # Plain Starlette WebSocketRoute with multi-param path
    async def raw_starlette_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_json({"raw": dict(websocket.path_params)})
        await websocket.close()

    app.router.routes.append(
        WebSocketRoute("/star/{a}/mid/{b}", endpoint=raw_starlette_ws)
    )

    with TestClient(app) as client:
        events.clear()
        with client.websocket_connect("/ws/orgs/acme/rooms/42") as ws:
            data = ws.receive_json()
            assert data == {
                "org": "acme",
                "room": 42,
                "r": "req_ok",
                "f": "fn_ok",
                "pp": {"org": "acme", "room": "42"},
            }
        assert events == ["req_enter", "fn_enter", "fn_exit", "bg_ran", "req_exit"]

        # Validation error on int path param closes with 1008
        with pytest.raises(WebSocketDisconnect) as exc_info:
            with client.websocket_connect("/ws/orgs/acme/rooms/notanint") as ws:
                ws.receive_text()
        assert exc_info.value.code == 1008

        with client.websocket_connect("/ws/rooms/general/events") as ws:
            assert ws.receive_json() == {
                "route": "top_mid",
                "room": "general",
                "pp": {"room": "general"},
            }

        with client.websocket_connect("/api/v1/tenants/t1/orgs/o2/rooms/99") as ws:
            assert ws.receive_json() == {
                "route": "nested_multi3",
                "tenant": "t1",
                "org": "o2",
                "room": 99,
                "pp": {"tenant": "t1", "org": "o2", "room": "99"},
            }

        with client.websocket_connect("/api/v1/rooms/r7/status") as ws:
            assert ws.receive_json() == {"route": "nested_mid", "room": "r7"}

        with client.websocket_connect("/star/x1/mid/y2") as ws:
            assert ws.receive_json() == {"raw": {"a": "x1", "b": "y2"}}

    # Verify pre-existing scope["path_params"] keys are preserved on raw ASGI call
    async def _check_preexisting_pp() -> dict[str, Any]:
        received: list[dict[str, Any]] = []
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": "/api/v1/rooms/r9/status",
            "raw_path": b"/api/v1/rooms/r9/status",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
            "path_params": {"outer": "keep"},
        }
        step = 0

        async def receive() -> dict[str, Any]:
            nonlocal step
            step += 1
            if step == 1:
                return {"type": "websocket.connect"}
            return {"type": "websocket.disconnect", "code": 1000}

        async def send(msg: Any) -> None:
            received.append(dict(msg))

        await app(scope, receive, send)
        return scope["path_params"]

    pp_out = asyncio.run(_check_preexisting_pp())
    assert pp_out == {"outer": "keep", "room": "r9"}


def test_pr68_ws_trie_precedence_shadowing_and_convertors() -> None:
    app = FastAPI()

    # 1. Static BEFORE multi-param: static wins for exact path, multi-param wins otherwise
    @app.websocket("/ws/s1/acme/rooms/lobby")
    async def s1_static(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("s1_static")
        await websocket.close()

    @app.websocket("/ws/s1/{org}/rooms/{room}")
    async def s1_multi(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"s1_multi:{org}:{room}")
        await websocket.close()

    # 2. Multi-param BEFORE static, single-param, and duplicate multi-param: first wins
    @app.websocket("/ws/s2/{org}/rooms/{room}")
    async def s2_first(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"s2_first:{org}:{room}")
        await websocket.close()

    @app.websocket("/ws/s2/acme/rooms/lobby")
    async def s2_static_shadowed(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("s2_static_shadowed")
        await websocket.close()

    @app.websocket("/ws/s2/acme/rooms/{room}")
    async def s2_single_shadowed(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"s2_single_shadowed:{room}")
        await websocket.close()

    @app.websocket("/ws/s2/{a}/rooms/{b}")
    async def s2_dup_shadowed(websocket: WebSocket, a: str, b: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"s2_dup:{a}:{b}")
        await websocket.close()

    # 3. Overlapping non-trailing BEFORE single-param
    @app.websocket("/ws/ov1/{org}/rooms/special")
    async def ov1_mid(websocket: WebSocket, org: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"ov1_mid:{org}")
        await websocket.close()

    @app.websocket("/ws/ov1/acme/rooms/{room}")
    async def ov1_sp(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"ov1_sp:{room}")
        await websocket.close()

    # 4. Overlapping single-param BEFORE non-trailing
    @app.websocket("/ws/ov2/acme/rooms/{room}")
    async def ov2_sp(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"ov2_sp:{room}")
        await websocket.close()

    @app.websocket("/ws/ov2/{org}/rooms/special")
    async def ov2_mid(websocket: WebSocket, org: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"ov2_mid:{org}")
        await websocket.close()

    # 5. Disjoint same-segment-count multi-param routes
    @app.websocket("/ws/disj/{org}/rooms/{room}")
    async def disj_rooms(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"rooms:{org}:{room}")
        await websocket.close()

    @app.websocket("/ws/disj/{org}/settings/{tab}")
    async def disj_settings(websocket: WebSocket, org: str, tab: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"settings:{org}:{tab}")
        await websocket.close()

    # 6. Typed convertor BEFORE multi-param fallback
    @app.websocket("/ws/typed/{org}/{room:int}")
    async def typed_int(websocket: WebSocket, org: str, room: int) -> None:
        await websocket.accept()
        await websocket.send_text(f"typed_int:{org}:{room}")
        await websocket.close()

    @app.websocket("/ws/typed/{org}/{slug}")
    async def typed_fallback(websocket: WebSocket, org: str, slug: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"typed_slug:{org}:{slug}")
        await websocket.close()

    # 7. Catch-all {tail:path} BEFORE later multi-param
    @app.websocket("/ws/catch/{tail:path}")
    async def catch_all(websocket: WebSocket, tail: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"catch:{tail}")
        await websocket.close()

    @app.websocket("/ws/catch/{org}/rooms/{room}")
    async def catch_shadowed(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"never:{org}:{room}")
        await websocket.close()

    # 8. UUID convertor
    @app.websocket("/ws/uuid/{uid:uuid}/feed")
    async def uuid_ws(websocket: WebSocket, uid: UUID) -> None:
        await websocket.accept()
        await websocket.send_text(f"uuid:{uid}")
        await websocket.close()

    with TestClient(app) as client:
        with client.websocket_connect("/ws/s1/acme/rooms/lobby") as ws:
            assert ws.receive_text() == "s1_static"
        with client.websocket_connect("/ws/s1/beta/rooms/lobby") as ws:
            assert ws.receive_text() == "s1_multi:beta:lobby"

        with client.websocket_connect("/ws/s2/acme/rooms/lobby") as ws:
            assert ws.receive_text() == "s2_first:acme:lobby"
        with client.websocket_connect("/ws/s2/acme/rooms/99") as ws:
            assert ws.receive_text() == "s2_first:acme:99"

        with client.websocket_connect("/ws/ov1/acme/rooms/special") as ws:
            assert ws.receive_text() == "ov1_mid:acme"
        with client.websocket_connect("/ws/ov1/acme/rooms/other") as ws:
            assert ws.receive_text() == "ov1_sp:other"

        with client.websocket_connect("/ws/ov2/acme/rooms/special") as ws:
            assert ws.receive_text() == "ov2_sp:special"
        with client.websocket_connect("/ws/ov2/beta/rooms/special") as ws:
            assert ws.receive_text() == "ov2_mid:beta"

        with client.websocket_connect("/ws/disj/acme/rooms/r1") as ws:
            assert ws.receive_text() == "rooms:acme:r1"
        with client.websocket_connect("/ws/disj/acme/settings/sec") as ws:
            assert ws.receive_text() == "settings:acme:sec"

        with client.websocket_connect("/ws/typed/acme/123") as ws:
            assert ws.receive_text() == "typed_int:acme:123"
        with client.websocket_connect("/ws/typed/acme/notanint") as ws:
            assert ws.receive_text() == "typed_slug:acme:notanint"

        with client.websocket_connect("/ws/catch/acme/rooms/r1") as ws:
            assert ws.receive_text() == "catch:acme/rooms/r1"

        sample_uid = "12345678-1234-5678-1234-567812345678"
        with client.websocket_connect(f"/ws/uuid/{sample_uid}/feed") as ws:
            assert ws.receive_text() == f"uuid:{sample_uid}"

        # Empty segment MUST NOT match {org}
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/s1//rooms/r1") as ws:
                ws.receive_text()


def test_pr68_ws_trie_mutation_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    sub = APIRouter(prefix="/sub")

    @app.websocket("/ws/first")
    async def first_ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("first")
        await websocket.close()

    @app.websocket("/ws/orgs/{org}/rooms/{room}")
    async def top_mp(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"top:{org}:{room}")
        await websocket.close()

    @sub.websocket("/orgs/{org}/rooms/{room}")
    async def sub_mp(websocket: WebSocket, org: str, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"sub:{org}:{room}")
        await websocket.close()

    app.include_router(sub)

    with TestClient(app) as client:
        # Warm dispatch state
        with client.websocket_connect("/ws/orgs/a/rooms/b") as ws:
            assert ws.receive_text() == "top:a:b"
        with client.websocket_connect("/sub/orgs/a/rooms/b") as ws:
            assert ws.receive_text() == "sub:a:b"

        # 1. Direct __dict__["matches"] injection on EARLIER route intercepts multi-param WS
        first_route = next(
            r
            for r in app.routes
            if isinstance(r, APIWebSocketRoute) and r.path == "/ws/first"
        )
        intercepted: list[str] = []

        def intercept_matches(scope: Scope) -> tuple[Match, Scope]:
            if scope.get("path") == "/ws/orgs/a/rooms/b":
                intercepted.append("hit")
                return Match.FULL, {"endpoint": first_route.endpoint, "path_params": {}}
            return APIWebSocketRoute.matches(first_route, scope)

        first_route.__dict__["matches"] = intercept_matches
        try:
            with client.websocket_connect("/ws/orgs/a/rooms/b") as ws:
                assert ws.receive_text() == "first"
            assert intercepted == ["hit"]
        finally:
            first_route.__dict__.pop("matches", None)

        # 2. Mutating convertor.convert on matched multi-param WS route falls back
        top_route = next(
            r
            for r in app.routes
            if isinstance(r, APIWebSocketRoute)
            and r.path == "/ws/orgs/{org}/rooms/{room}"
        )
        org_conv = top_route.param_convertors["org"]
        org_conv.__dict__["convert"] = lambda v: f"CONV:{v}"
        try:
            with client.websocket_connect("/ws/orgs/a/rooms/b") as ws:
                assert ws.receive_text() == "top:CONV:a:CONV:b"
        finally:
            org_conv.__dict__.pop("convert", None)

        # 3. Monkeypatching StringConvertor.convert globally falls back
        orig_sc_conv = StringConvertor.convert
        monkeypatch.setattr(
            StringConvertor, "convert", lambda self, v: f"G:{orig_sc_conv(self, v)}"
        )
        with client.websocket_connect("/sub/orgs/a/rooms/b") as ws:
            assert ws.receive_text() == "sub:G:a:G:b"
        monkeypatch.undo()

        # 4. Late route added to included router invalidates cache
        @sub.websocket("/late/{x}/item/{y}")
        async def late_mp(websocket: WebSocket, x: str, y: str) -> None:
            await websocket.accept()
            await websocket.send_text(f"late:{x}:{y}")
            await websocket.close()

        with client.websocket_connect("/sub/late/p1/item/p2") as ws:
            assert ws.receive_text() == "late:p1:p2"

        # 5. root_path scoping works identically
        with TestClient(app, root_path="/prefix") as rp_client:
            with rp_client.websocket_connect("/prefix/ws/orgs/r/rooms/q") as ws:
                assert ws.receive_text() == "top:r:q"


def test_pr68_structural_ws_trie_zero_cellvars_and_gc() -> None:
    import fastapi.routing as fr

    # 1. Zero cellvars / freevars on WS direct dispatch helpers
    for fn in (
        fr.APIRouter._resolve_direct_ws,
        fr.APIRouter._resolve_direct_multi_param_ws,
    ):
        assert fn.__code__.co_cellvars == ()
        assert fn.__code__.co_freevars == ()

    # 2. HTTP-only app keeps empty direct_multi_param_ws_trie (0 overhead)
    http_only = FastAPI()

    @http_only.get("/ping")
    async def _ping() -> dict[str, str]:
        return {"ok": "yes"}

    with TestClient(http_only) as hc:
        assert hc.get("/ping").status_code == 200
    assert http_only.router._app_dispatch_state is not None
    assert http_only.router._app_dispatch_state.direct_multi_param_ws_trie == {}

    # 3. Structural cProfile bypass locks on 200-route nested multi-param & non-trailing WS
    app = FastAPI()
    for r_idx in range(10):
        hr = APIRouter(prefix=f"/h{r_idx}")
        for i in range(10):

            @hr.get(f"/x{i}")
            async def _h(i: int = i) -> dict[str, int]:
                return {"i": i}

        app.include_router(hr)

    outer = APIRouter(prefix="/api")
    inner = APIRouter(prefix="/v1")

    @inner.websocket("/orgs/{org}/rooms/{room}")
    async def _ws_m2(websocket: WebSocket, org: str, room: int) -> None:
        await websocket.accept()
        await websocket.send_text(f"{org}:{room}")
        await websocket.close()

    @inner.websocket("/rooms/{room}/events")
    async def _ws_mid(websocket: WebSocket, room: str) -> None:
        await websocket.accept()
        await websocket.send_text(f"ev:{room}")
        await websocket.close()

    outer.include_router(inner)
    app.include_router(outer)

    async def _ws_connect(path: str) -> str:
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }
        step = 0
        out = ""

        async def receive() -> dict[str, Any]:
            nonlocal step
            step += 1
            if step == 1:
                return {"type": "websocket.connect"}
            return {"type": "websocket.disconnect", "code": 1000}

        async def send(msg: Any) -> None:
            nonlocal out
            if msg["type"] == "websocket.send":
                out = msg.get("text", "")

        await app(scope, receive, send)
        return out

    async def _profile_ws(path: str, expected: str, iters: int = 30) -> dict[str, int]:
        for _ in range(5):
            assert await _ws_connect(path) == expected
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(iters):
            assert await _ws_connect(path) == expected
        pr.disable()
        st: Any = pstats.Stats(pr)
        counts: dict[str, int] = {}
        for (_fn, _ln, name), (_cc, nc, _tt, _ct, _cl) in st.stats.items():
            counts[name] = counts.get(name, 0) + int(nc)
        return counts

    for path, expected in (
        ("/api/v1/orgs/acme/rooms/42", "acme:42"),
        ("/api/v1/rooms/gen/events", "ev:gen"),
    ):
        counts = asyncio.run(_profile_ws(path, expected))
        assert counts.get("_resolve_direct_multi_param_ws", 0) == 30
        assert counts.get("_app_after_direct_miss", 0) == 0
        assert counts.get("_match", 0) == 0
        assert counts.get("matches", 0) == 0
        assert counts.get("handle", 0) == 0
        assert counts.get("app", 0) == 0

    # 4. Dynamic App GC: 20 ephemeral WS trie apps -> 0 surviving weakrefs
    def _run_one_ephemeral() -> weakref.ref[FastAPI]:
        dyn = FastAPI()
        sub = APIRouter(prefix="/s")

        @sub.websocket("/orgs/{org}/rooms/{room}")
        async def _dyn_ws(websocket: WebSocket, org: str, room: str) -> None:
            await websocket.accept()
            await websocket.send_text(f"{org}:{room}")
            await websocket.close()

        dyn.include_router(sub)
        with TestClient(dyn) as dc:
            with dc.websocket_connect("/s/orgs/a/rooms/b") as ws:
                assert ws.receive_text() == "a:b"
        return weakref.ref(dyn)

    app_refs: list[weakref.ref[FastAPI]] = [_run_one_ephemeral() for _ in range(20)]
    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
