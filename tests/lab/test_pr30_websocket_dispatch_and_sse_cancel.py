import asyncio
import cProfile
import pstats
from typing import Any

import anyio
import pytest
from fastapi import APIRouter, FastAPI, WebSocket, WebSocketDisconnect
from fastapi.routing import APIRoute, _AsyncSSEChannel
from fastapi.testclient import TestClient
from starlette.routing import Match
from starlette.types import Scope


def test_websocket_dispatch_skips_http_only_routes_and_routers() -> None:
    app = FastAPI()

    # 5 HTTP-only included routers (50 HTTP routes total) + 1 overlapping-prefix HTTP-only router
    for r_idx in range(5):
        http_router = APIRouter(prefix=f"/http{r_idx}")
        for i in range(10):

            @http_router.get(f"/item-{i}")
            async def _http_ep(i: int = i) -> dict[str, int]:
                return {"i": i}

        app.include_router(http_router)

    overlap_http_router = APIRouter(prefix="/mixed")

    @overlap_http_router.get("/other-http")
    async def _overlap_http() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(overlap_http_router)

    # 1 mixed router with 20 HTTP routes before 1 WebSocket route
    mixed_router = APIRouter(prefix="/mixed")
    for i in range(20):

        @mixed_router.get(f"/res-{i}")
        async def _mixed_http(i: int = i) -> dict[str, int]:
            return {"i": i}

    @mixed_router.websocket("/ws/{room_id}")
    async def ws_room(websocket: WebSocket, room_id: int) -> None:
        await websocket.accept()
        await websocket.send_text(f"room:{room_id}")
        await websocket.close()

    app.include_router(mixed_router)

    with TestClient(app) as client:
        # Warmup
        with client.websocket_connect("/mixed/ws/7") as ws:
            assert ws.receive_text() == "room:7"

        pr = cProfile.Profile()
        pr.enable()
        for idx in range(10):
            with client.websocket_connect(f"/mixed/ws/{idx}") as ws:
                assert ws.receive_text() == f"room:{idx}"
        pr.disable()

    ps: Any = pstats.Stats(pr)
    match_via_scope_calls = 0
    included_match_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if filename.endswith("routing.py"):
            if funcname == "_match_api_route_via_scope":
                match_via_scope_calls += nc
            elif funcname == "_match":
                included_match_calls += nc

    assert match_via_scope_calls == 0, (
        f"Expected 0 HTTP _match_api_route_via_scope calls on WS, got {match_via_scope_calls}"
    )
    # Only the 1 mixed router should run _match per WS connect (10 total), not the 5 HTTP-only routers (60).
    assert included_match_calls == 10, (
        f"Expected 10 _IncludedRouter._match calls (1 per WS), got {included_match_calls}"
    )


def test_websocket_dispatch_invalidation_and_custom_route_compat() -> None:
    app = FastAPI()

    # Initially HTTP-only included router
    late_router = APIRouter(prefix="/late")

    @late_router.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(late_router)

    # Custom APIRoute subclass whose matches() intercepts websocket scopes
    ws_subclass_hits: list[str] = []

    class WsAwareAPIRoute(APIRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] == "websocket" and scope["path"] == "/custom/ws-hook":
                ws_subclass_hits.append(scope["path"])
                return Match.NONE, {}
            return super().matches(scope)

    custom_router = APIRouter(prefix="/custom", route_class=WsAwareAPIRoute)

    @custom_router.get("/info")
    async def custom_info() -> dict[str, bool]:
        return {"custom": True}

    app.include_router(custom_router)

    with TestClient(app) as client:
        # Warm dispatch state while late_router is HTTP-only
        assert client.get("/late/ping").json() == {"ok": True}
        assert client.get("/custom/info").json() == {"custom": True}

        # Add a WebSocket route to late_router after warmup: cache must invalidate
        @late_router.websocket("/live")
        async def late_ws(websocket: WebSocket) -> None:
            await websocket.accept()
            await websocket.send_text("late-ok")
            await websocket.close()

        with client.websocket_connect("/late/live") as ws:
            assert ws.receive_text() == "late-ok"

        # Custom APIRoute subclass matches() must still be consulted for websocket scopes
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/custom/ws-hook"):
                pass
        assert ws_subclass_hits == ["/custom/ws-hook"]


def test_async_sse_channel_anext_cancels_before_popping_buffered_item() -> None:
    async def _run() -> None:
        loop = asyncio.get_running_loop()
        channel = _AsyncSSEChannel(loop)
        assert await channel.send(b"data: first\n\n") is True

        producer_resumed = False

        async def _blocked_producer() -> None:
            nonlocal producer_resumed
            await channel.send(b"data: second\n\n")
            producer_resumed = True

        prod_task = asyncio.create_task(_blocked_producer())
        await asyncio.sleep(0)
        assert channel._buf_has_item is True
        assert channel._space_waiter is not None
        assert not prod_task.done()

        # Pre-cancelled AnyIO cancel scope must cancel __anext__ BEFORE popping
        # the buffered item or resolving _space_waiter.
        with anyio.CancelScope() as scope:
            scope.cancel()
            await channel.__anext__()

        assert scope.cancelled_caught is True
        assert channel._buf_has_item is True
        assert channel._buf_item == b"data: first\n\n"
        assert channel._space_waiter is not None
        assert not channel._space_waiter.done()
        assert producer_resumed is False

        # Clean teardown of blocked producer
        channel.close_receive()
        await prod_task

    anyio.run(_run, backend="asyncio")
