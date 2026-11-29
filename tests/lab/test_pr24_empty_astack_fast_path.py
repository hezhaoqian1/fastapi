import cProfile
import pstats
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from typing import Annotated, Any

import fastapi.middleware.asyncexitstack as astack_mod
import fastapi.routing as routing_mod
import pytest
from fastapi import Depends, FastAPI, Request, WebSocket
from fastapi.exceptions import FastAPIError
from fastapi.testclient import TestClient


def test_empty_astack_skips_aenter_and_aexit_coroutines() -> None:
    assert astack_mod._CAN_FAST_EXIT_EMPTY_ASTACK
    app = FastAPI()
    seen_types: list[tuple[type[Any], type[Any], type[Any]]] = []

    @app.get("/ping")
    async def ping(request: Request) -> dict[str, bool]:
        seen_types.append(
            (
                type(request.scope["fastapi_middleware_astack"]),
                type(request.scope["fastapi_inner_astack"]),
                type(request.scope["fastapi_function_astack"]),
            )
        )
        return {"ok": True}

    @app.websocket("/ws")
    async def ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        assert type(websocket.scope["fastapi_inner_astack"]) is AsyncExitStack
        assert type(websocket.scope["fastapi_function_astack"]) is AsyncExitStack
        await websocket.send_text("ok")
        await websocket.close()

    with TestClient(app) as client:
        assert client.get("/ping").json() == {"ok": True}
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(5):
            assert client.get("/ping").json() == {"ok": True}
        with client.websocket_connect("/ws") as ws:
            assert ws.receive_text() == "ok"
        pr.disable()

    assert all(
        t == (AsyncExitStack, AsyncExitStack, AsyncExitStack) for t in seen_types
    )
    aenter_calls = 0
    aexit_calls = 0
    ps: Any = pstats.Stats(pr)
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "contextlib" in filename and funcname == "__aenter__":
            aenter_calls += nc
        if "contextlib" in filename and funcname == "__aexit__":
            aexit_calls += nc
    assert aenter_calls == 0
    assert aexit_calls == 0


def test_nonempty_astack_yield_suppression_and_teardown_parity() -> None:
    app = FastAPI()
    events: list[str] = []

    async def req_dep() -> AsyncIterator[str]:
        events.append("req:enter")
        try:
            yield "req"
        finally:
            events.append("req:exit")

    async def fn_dep() -> AsyncIterator[str]:
        events.append("fn:enter")
        try:
            yield "fn"
        finally:
            events.append("fn:exit")

    async def swallowing_dep() -> AsyncIterator[None]:
        try:
            yield
        except Exception:
            events.append("swallowed")

    async def mw_cb() -> None:
        events.append("mw:exit")

    @app.get("/normal")
    async def normal(
        request: Request,
        r: Annotated[str, Depends(req_dep, scope="request")],
        f: Annotated[str, Depends(fn_dep, scope="function")],
    ) -> dict[str, str]:
        request.scope["fastapi_middleware_astack"].push_async_callback(mw_cb)
        events.append("endpoint")
        return {"r": r, "f": f}

    @app.get("/swallow-fn")
    async def swallow_fn(
        _: Annotated[None, Depends(swallowing_dep, scope="function")],
    ) -> dict[str, bool]:
        raise RuntimeError("boom-fn")

    @app.get("/swallow-req")
    async def swallow_req(
        _: Annotated[None, Depends(swallowing_dep, scope="request")],
    ) -> dict[str, bool]:
        raise RuntimeError("boom-req")

    @app.websocket("/ws-yield")
    async def ws_yield(
        websocket: WebSocket,
        _r: Annotated[str, Depends(req_dep, scope="request")],
        _f: Annotated[str, Depends(fn_dep, scope="function")],
    ) -> None:
        await websocket.accept()
        events.append("ws:body")
        await websocket.send_text("hi")
        await websocket.close()

    with TestClient(app) as client:
        assert client.get("/normal").json() == {"r": "req", "f": "fn"}
        assert events == [
            "req:enter",
            "fn:enter",
            "endpoint",
            "fn:exit",
            "req:exit",
            "mw:exit",
        ]

        events.clear()
        with pytest.raises(FastAPIError, match="Response not awaited"):
            client.get("/swallow-fn")
        assert events == ["swallowed"]

        events.clear()
        with pytest.raises(FastAPIError, match="Response not awaited"):
            client.get("/swallow-req")
        assert events == ["swallowed"]

        events.clear()
        with client.websocket_connect("/ws-yield") as ws:
            assert ws.receive_text() == "hi"
        assert events == ["req:enter", "fn:enter", "ws:body", "fn:exit", "req:exit"]


def test_monkeypatched_astack_class_method_and_instance_fall_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    hits: list[str] = []

    @app.get("/inst")
    async def inst_ep(request: Request) -> dict[str, bool]:
        inner = request.scope["fastapi_inner_astack"]
        orig_aexit = AsyncExitStack.__aexit__

        async def spy_aexit(*args: Any) -> Any:
            hits.append("instance_aexit")
            return await orig_aexit(inner, *args)

        inner.__aexit__ = spy_aexit
        return {"ok": True}

    @app.get("/del-callbacks")
    async def del_callbacks_ep(request: Request) -> dict[str, bool]:
        del request.scope["fastapi_function_astack"]._exit_callbacks
        return {"ok": True}

    @app.get("/mid-patch")
    async def mid_patch_ep() -> dict[str, bool]:
        orig_aexit = AsyncExitStack.__aexit__

        async def class_spy_aexit(self: AsyncExitStack, *args: Any) -> Any:
            hits.append("mid_class_aexit")
            return await orig_aexit(self, *args)

        monkeypatch.setattr(AsyncExitStack, "__aexit__", class_spy_aexit)
        return {"ok": True}

    @app.get("/plain")
    async def plain_ep() -> dict[str, bool]:
        return {"ok": True}

    with TestClient(app) as client:
        # Standard Python `async with` resolves __aexit__ on type(stack) at enter time,
        # so instance-level shadowing on an already-entered stack must NOT be invoked.
        assert client.get("/inst").json() == {"ok": True}
        assert hits == []

        # Deleting _exit_callbacks still raises AttributeError identically to `async with`.
        with pytest.raises(AttributeError):
            client.get("/del-callbacks")

        # Patching AsyncExitStack.__aexit__ mid-request must NOT affect stacks already
        # entered before the patch, and MUST take effect on subsequent requests.
        hits.clear()
        assert client.get("/mid-patch").json() == {"ok": True}
        assert hits == []

        assert client.get("/plain").json() == {"ok": True}
        assert len(hits) == 3  # middleware, inner, function stacks all observed spy
        monkeypatch.undo()

        # Module-level AsyncExitStack replacement in both modules falls back cleanly
        custom_entries: list[str] = []

        class CustomStack(AsyncExitStack):
            async def __aenter__(self) -> "CustomStack":
                custom_entries.append("enter")
                return await super().__aenter__()

        monkeypatch.setattr(routing_mod, "AsyncExitStack", CustomStack)
        monkeypatch.setattr(astack_mod, "AsyncExitStack", CustomStack)
        assert client.get("/plain").json() == {"ok": True}
        assert custom_entries == ["enter", "enter", "enter"]
