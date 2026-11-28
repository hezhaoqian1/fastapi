"""Red-to-green regression tests for PR #8 (5 confirmed P0/P1 production bugs).

Covers:
1. `APIRouter.include_router()` lifespan & `on_startup`/`on_shutdown` exact 1x
   execution across 1-, 2-, 3-level nested routers, diamond/shared routers,
   mixed custom `lifespan` + child events, and post-include event registration.
2. `AsyncExitStackMiddleware` restoring outer `scope["fastapi_middleware_astack"]`
   in nested mounted FastAPI apps (normal return and exception) and popping when
   no outer stack existed, while keeping the inner stack visible during inner
   teardown.
3. `format_sse_event()` rejecting CR/LF/NUL injection in `event`/`id` and invalid
   `retry` values (`bool`, negative `int`, `float`, `str`) while preserving
   `retry=0`, valid fields, Unicode non-splitting (`\\u2028`/`\\u2029`/`\\v`), and
   multi-line `data_str`.
4. `_FrontendRouteGroup` closing `scope="function"` yield dependencies BEFORE
   static file streaming while keeping `scope="request"` yield dependencies open
   during streaming, restoring pre-existing astack scope entries, and raising
   `FastAPIError` without leaking static assets if a yield dep swallows
   `HTTPException(401)` or `RequestValidationError(422)`.
5. `get_websocket_app()` executing `BackgroundTasks` (sync & async, FIFO) on
   normal WebSocket return AFTER `scope="function"` teardown and BEFORE
   `scope="request"` teardown, and skipping background tasks when the endpoint,
   a dependency, or an uncaught `WebSocketDisconnect` raises.
"""

import asyncio
import threading
from collections.abc import AsyncIterator, MutableMapping
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

import anyio
import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
    WebSocketException,
)
from fastapi.exceptions import FastAPIError
from fastapi.middleware.asyncexitstack import AsyncExitStackMiddleware
from fastapi.sse import ServerSentEvent, format_sse_event
from fastapi.testclient import TestClient
from starlette.types import ASGIApp, Receive, Scope, Send

# ---------------------------------------------------------------------------
# 1. APIRouter.include_router() Lifespan & Startup/Shutdown 1x Execution
# ---------------------------------------------------------------------------


def test_include_router_on_startup_shutdown_executes_once_depths_1_2_3() -> None:
    # Depth 1: app -> child
    d1_events: list[str] = []
    app1 = FastAPI(
        on_startup=[lambda: d1_events.append("app_start")],
        on_shutdown=[lambda: d1_events.append("app_stop")],
    )
    child1 = APIRouter()

    async def child1_start() -> None:
        await anyio.sleep(0)
        d1_events.append("child_start")

    async def child1_stop() -> None:
        await anyio.sleep(0)
        d1_events.append("child_stop")

    child1.add_event_handler("startup", child1_start)
    child1.add_event_handler("shutdown", child1_stop)
    app1.include_router(child1, prefix="/c1")

    with TestClient(app1):
        assert d1_events == ["app_start", "child_start"]
    assert d1_events == ["app_start", "child_start", "child_stop", "app_stop"]

    # Depth 2: app -> outer -> child
    d2_events: list[str] = []
    app2 = FastAPI(
        on_startup=[lambda: d2_events.append("app_start")],
        on_shutdown=[lambda: d2_events.append("app_stop")],
    )
    outer2 = APIRouter(
        on_startup=[lambda: d2_events.append("outer_start")],
        on_shutdown=[lambda: d2_events.append("outer_stop")],
    )
    child2 = APIRouter(
        on_startup=[lambda: d2_events.append("child_start")],
        on_shutdown=[lambda: d2_events.append("child_stop")],
    )
    outer2.include_router(child2, prefix="/child")
    app2.include_router(outer2, prefix="/outer")

    with TestClient(app2):
        assert d2_events == ["app_start", "outer_start", "child_start"]
    assert d2_events == [
        "app_start",
        "outer_start",
        "child_start",
        "child_stop",
        "outer_stop",
        "app_stop",
    ]

    # Depth 3: app -> outer -> mid -> leaf (sync & async mix)
    d3_events: list[str] = []

    async def mid_start() -> None:
        d3_events.append("mid_start")

    async def mid_stop() -> None:
        d3_events.append("mid_stop")

    async def leaf_start() -> None:
        await anyio.sleep(0)
        d3_events.append("leaf_start")

    async def leaf_stop() -> None:
        await anyio.sleep(0)
        d3_events.append("leaf_stop")

    app3 = FastAPI(
        on_startup=[lambda: d3_events.append("app_start")],
        on_shutdown=[lambda: d3_events.append("app_stop")],
    )
    outer3 = APIRouter(
        on_startup=[lambda: d3_events.append("outer_start")],
        on_shutdown=[lambda: d3_events.append("outer_stop")],
    )
    mid3 = APIRouter(on_startup=[mid_start], on_shutdown=[mid_stop])
    leaf3 = APIRouter(on_startup=[leaf_start], on_shutdown=[leaf_stop])

    mid3.include_router(leaf3, prefix="/leaf")
    outer3.include_router(mid3, prefix="/mid")
    app3.include_router(outer3, prefix="/outer")

    with TestClient(app3):
        assert d3_events == ["app_start", "outer_start", "mid_start", "leaf_start"]
    assert d3_events == [
        "app_start",
        "outer_start",
        "mid_start",
        "leaf_start",
        "leaf_stop",
        "mid_stop",
        "outer_stop",
        "app_stop",
    ]


def test_include_router_diamond_shared_router_executes_once() -> None:
    events: list[str] = []

    leaf = APIRouter(
        on_startup=[lambda: events.append("leaf_start")],
        on_shutdown=[lambda: events.append("leaf_stop")],
    )

    @leaf.get("/ping")
    def ping() -> dict[str, str]:
        return {"ok": "yes"}

    branch_a = APIRouter(
        on_startup=[lambda: events.append("branch_a_start")],
        on_shutdown=[lambda: events.append("branch_a_stop")],
    )
    branch_b = APIRouter(
        on_startup=[lambda: events.append("branch_b_start")],
        on_shutdown=[lambda: events.append("branch_b_stop")],
    )
    branch_a.include_router(leaf)
    branch_b.include_router(leaf)

    app = FastAPI(
        on_startup=[lambda: events.append("app_start")],
        on_shutdown=[lambda: events.append("app_stop")],
    )
    app.include_router(branch_a, prefix="/a")
    app.include_router(branch_b, prefix="/b")

    with TestClient(app) as client:
        assert client.get("/a/ping").json() == {"ok": "yes"}
        assert client.get("/b/ping").json() == {"ok": "yes"}
        assert events.count("app_start") == 1
        assert events.count("branch_a_start") == 1
        assert events.count("branch_b_start") == 1
        assert events.count("leaf_start") == 1
        assert events.index("app_start") < events.index("branch_a_start")
        assert events.index("branch_a_start") < events.index("leaf_start")

    assert events.count("leaf_stop") == 1
    assert events.count("branch_b_stop") == 1
    assert events.count("branch_a_stop") == 1
    assert events.count("app_stop") == 1
    assert events.index("leaf_stop") < events.index("app_stop")
    assert events[-1] == "app_stop"


def test_include_router_mixed_custom_app_lifespan_and_child_events_and_lifespan() -> (
    None
):
    events: list[str] = []

    @asynccontextmanager
    async def app_lifespan(_app: FastAPI) -> AsyncIterator[dict[str, str]]:
        events.append("app_ls_enter")
        try:
            yield {"app_key": "from-app"}
        finally:
            events.append("app_ls_exit")

    @asynccontextmanager
    async def child_lifespan(_app: FastAPI) -> AsyncIterator[dict[str, str]]:
        events.append("child_ls_enter")
        try:
            yield {"child_key": "from-child"}
        finally:
            events.append("child_ls_exit")

    app = FastAPI(lifespan=app_lifespan)
    child_events = APIRouter(
        on_startup=[lambda: events.append("child_evt_start")],
        on_shutdown=[lambda: events.append("child_evt_stop")],
    )
    child_ls_router = APIRouter(lifespan=child_lifespan)

    @child_ls_router.get("/state")
    def read_state(request: Request) -> dict[str, str]:
        return {
            "app_key": request.state.app_key,
            "child_key": request.state.child_key,
        }

    app.include_router(child_events, prefix="/events")
    app.include_router(child_ls_router, prefix="/ls")

    with TestClient(app) as client:
        resp = client.get("/ls/state")
        assert resp.status_code == 200
        assert resp.json() == {"app_key": "from-app", "child_key": "from-child"}
        assert events == ["app_ls_enter", "child_evt_start", "child_ls_enter"]

    assert events == [
        "app_ls_enter",
        "child_evt_start",
        "child_ls_enter",
        "child_ls_exit",
        "child_evt_stop",
        "app_ls_exit",
    ]


def test_include_router_post_include_child_event_handler_executes_once() -> None:
    events: list[str] = []
    app = FastAPI(
        on_startup=[lambda: events.append("app_start")],
        on_shutdown=[lambda: events.append("app_stop")],
    )
    child = APIRouter()
    app.include_router(child, prefix="/late")

    # Register handlers AFTER app.include_router(child)
    child.add_event_handler("startup", lambda: events.append("late_start"))
    child.add_event_handler("shutdown", lambda: events.append("late_stop"))

    with TestClient(app):
        assert events == ["app_start", "late_start"]
    assert events == ["app_start", "late_start", "late_stop", "app_stop"]


def test_merged_lifespan_nested_restarted_inner_app_and_cross_context_exit() -> None:
    events: list[str] = []

    shared_router = APIRouter(
        on_startup=[lambda: events.append("shared_start")],
        on_shutdown=[lambda: events.append("shared_stop")],
    )
    outer_app = FastAPI(
        on_startup=[lambda: events.append("outer_start")],
        on_shutdown=[lambda: events.append("outer_stop")],
    )
    outer_app.include_router(shared_router, prefix="/shared")

    inner_router = APIRouter(
        on_startup=[lambda: events.append("inner_router_start")],
        on_shutdown=[lambda: events.append("inner_router_stop")],
    )
    inner_app = FastAPI(
        on_startup=[lambda: events.append("inner_start")],
        on_shutdown=[lambda: events.append("inner_stop")],
    )
    inner_app.include_router(inner_router, prefix="/r")
    inner_app.include_router(shared_router, prefix="/shared")

    async def _run_nested_and_restarted() -> None:
        # 1) Nested/restarted inner app inside an active outer merged_lifespan
        #    in the same task/context MUST run startup & shutdown on EVERY cycle,
        #    even for routers shared with the active outer app.
        async with outer_app.router.lifespan_context(outer_app):
            assert events == ["outer_start", "shared_start"]
            for cycle in range(2):
                cycle_start = len(events)
                async with inner_app.router.lifespan_context(inner_app):
                    assert events[cycle_start:] == [
                        "inner_start",
                        "inner_router_start",
                        "shared_start",
                    ]
                assert events[cycle_start:] == [
                    "inner_start",
                    "inner_router_start",
                    "shared_start",
                    "shared_stop",
                    "inner_router_stop",
                    "inner_stop",
                ]
                _ = cycle

        assert events == [
            "outer_start",
            "shared_start",
            "inner_start",
            "inner_router_start",
            "shared_start",
            "shared_stop",
            "inner_router_stop",
            "inner_stop",
            "inner_start",
            "inner_router_start",
            "shared_start",
            "shared_stop",
            "inner_router_stop",
            "inner_stop",
            "shared_stop",
            "outer_stop",
        ]

        # 2) Entering merged_lifespan in one asyncio Task (context) and exiting
        #    in another MUST NOT raise ValueError from ContextVar.reset().
        events.clear()
        cm = outer_app.router.lifespan_context(outer_app)
        await asyncio.create_task(cm.__aenter__())
        assert events == ["outer_start", "shared_start"]
        await asyncio.create_task(cm.__aexit__(None, None, None))
        assert events == ["outer_start", "shared_start", "shared_stop", "outer_stop"]

        # 3) Startup failure inside merged_lifespan cleans up active router state
        #    so a subsequent startup succeeds cleanly.
        fail_events: list[str] = []
        should_fail = True

        def maybe_fail() -> None:
            fail_events.append("child_start")
            if should_fail:
                raise RuntimeError("startup-boom")

        flaky_router = APIRouter(
            on_startup=[maybe_fail],
            on_shutdown=[lambda: fail_events.append("child_stop")],
        )
        flaky_app = FastAPI(
            on_startup=[lambda: fail_events.append("app_start")],
            on_shutdown=[lambda: fail_events.append("app_stop")],
        )
        flaky_app.include_router(flaky_router)

        with pytest.raises(RuntimeError, match="startup-boom"):
            async with flaky_app.router.lifespan_context(flaky_app):
                raise AssertionError("body must not run")
        assert fail_events == ["app_start", "child_start", "app_stop"]

        fail_events.clear()
        should_fail = False
        async with flaky_app.router.lifespan_context(flaky_app):
            assert fail_events == ["app_start", "child_start"]
        assert fail_events == ["app_start", "child_start", "child_stop", "app_stop"]

        # 4) Custom outer lifespan starting AND stopping a sub-app BEFORE yield
        #    (while _active_default_lifespans is active) must discard the shared
        #    router from active on sub-app __aexit__ so outer_app still runs it.
        pre_yield_events: list[str] = []
        pre_shared = APIRouter(
            on_startup=[lambda: pre_yield_events.append("shared_start")],
            on_shutdown=[lambda: pre_yield_events.append("shared_stop")],
        )
        sub_app = FastAPI(
            on_startup=[lambda: pre_yield_events.append("sub_start")],
            on_shutdown=[lambda: pre_yield_events.append("sub_stop")],
        )
        sub_app.include_router(pre_shared)

        @asynccontextmanager
        async def outer_ls(_app: FastAPI) -> AsyncIterator[None]:
            pre_yield_events.append("outer_ls_enter")
            async with sub_app.router.lifespan_context(sub_app):
                pre_yield_events.append("sub_running")
            yield
            pre_yield_events.append("outer_ls_exit")

        pre_outer = FastAPI(lifespan=outer_ls)
        pre_outer.include_router(pre_shared)

        async with pre_outer.router.lifespan_context(pre_outer):
            assert pre_yield_events == [
                "outer_ls_enter",
                "sub_start",
                "shared_start",
                "sub_running",
                "shared_stop",
                "sub_stop",
                "shared_start",
            ]
        assert pre_yield_events == [
            "outer_ls_enter",
            "sub_start",
            "shared_start",
            "sub_running",
            "shared_stop",
            "sub_stop",
            "shared_start",
            "shared_stop",
            "outer_ls_exit",
        ]

    asyncio.run(_run_nested_and_restarted())


# ---------------------------------------------------------------------------
# 2. AsyncExitStackMiddleware Outer Scope Restoration
# ---------------------------------------------------------------------------


def test_asyncexitstack_middleware_preserves_outer_stack_normal_and_exception() -> None:
    events: list[str] = []
    inner_teardown_saw_inner_stack: list[bool] = []
    outer_restored_checks: list[bool] = []

    inner_app = FastAPI()

    @inner_app.get("/ok")
    async def inner_ok(request: Request) -> dict[str, str]:
        inner_stack = request.scope["fastapi_middleware_astack"]
        assert isinstance(inner_stack, AsyncExitStack)
        events.append("inner_ok")

        def _inner_cleanup() -> None:
            inner_teardown_saw_inner_stack.append(
                request.scope.get("fastapi_middleware_astack") is inner_stack
            )
            events.append("inner_stack_closed")

        inner_stack.callback(_inner_cleanup)
        return {"status": "ok"}

    @inner_app.get("/boom")
    async def inner_boom(request: Request) -> dict[str, str]:
        inner_stack = request.scope["fastapi_middleware_astack"]
        assert isinstance(inner_stack, AsyncExitStack)
        events.append("inner_boom")

        def _inner_cleanup() -> None:
            inner_teardown_saw_inner_stack.append(
                request.scope.get("fastapi_middleware_astack") is inner_stack
            )
            events.append("inner_stack_closed")

        inner_stack.callback(_inner_cleanup)
        raise RuntimeError("inner-subapp-boom")

    class OuterProbeMiddleware:
        def __init__(self, app: ASGIApp) -> None:
            self.app = app

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            outer_stack = scope["fastapi_middleware_astack"]
            assert isinstance(outer_stack, AsyncExitStack)
            outer_stack.callback(events.append, "outer_stack_closed")
            try:
                await self.app(scope, receive, send)
            finally:
                outer_restored_checks.append(
                    scope.get("fastapi_middleware_astack") is outer_stack
                )

    outer_app = FastAPI()
    outer_app.mount("/sub", OuterProbeMiddleware(inner_app))

    client = TestClient(outer_app, raise_server_exceptions=True)

    # Normal return path
    r_ok = client.get("/sub/ok")
    assert r_ok.status_code == 200
    assert r_ok.json() == {"status": "ok"}
    assert inner_teardown_saw_inner_stack == [True]
    assert outer_restored_checks == [True]
    assert events == ["inner_ok", "inner_stack_closed", "outer_stack_closed"]

    # Exception path
    events.clear()
    inner_teardown_saw_inner_stack.clear()
    outer_restored_checks.clear()
    with pytest.raises(RuntimeError, match="inner-subapp-boom"):
        client.get("/sub/boom")
    assert inner_teardown_saw_inner_stack == [True]
    assert outer_restored_checks == [True]
    assert events == ["inner_boom", "inner_stack_closed", "outer_stack_closed"]


def test_asyncexitstack_middleware_pops_scope_key_when_no_outer_stack() -> None:
    observed_during_teardown: list[bool] = []

    async def ok_app(scope: Scope, receive: Receive, send: Send) -> None:
        stack = scope["fastapi_middleware_astack"]
        assert isinstance(stack, AsyncExitStack)
        stack.callback(
            lambda: observed_during_teardown.append(
                scope.get("fastapi_middleware_astack") is stack
            )
        )

    async def fail_app(scope: Scope, receive: Receive, send: Send) -> None:
        stack = scope["fastapi_middleware_astack"]
        assert isinstance(stack, AsyncExitStack)
        stack.callback(
            lambda: observed_during_teardown.append(
                scope.get("fastapi_middleware_astack") is stack
            )
        )
        raise RuntimeError("direct-boom")

    async def _noop_receive() -> MutableMapping[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _noop_send(_message: MutableMapping[str, Any]) -> None:
        return None

    async def _run() -> None:
        scope_ok: dict[str, Any] = {"type": "http"}
        await AsyncExitStackMiddleware(ok_app)(scope_ok, _noop_receive, _noop_send)
        assert "fastapi_middleware_astack" not in scope_ok

        scope_err: dict[str, Any] = {"type": "http"}
        with pytest.raises(RuntimeError, match="direct-boom"):
            await AsyncExitStackMiddleware(fail_app)(
                scope_err, _noop_receive, _noop_send
            )
        assert "fastapi_middleware_astack" not in scope_err

    anyio.run(_run, backend="asyncio")
    assert observed_during_teardown == [True, True]


# ---------------------------------------------------------------------------
# 3. format_sse_event() Wire-Injection & retry Validation
# ---------------------------------------------------------------------------


def test_format_sse_event_rejects_crlf_nul_and_invalid_retry() -> None:
    # CR/LF and NUL injection in event (both format_sse_event and ServerSentEvent)
    for bad_event in (
        "ok\ndata: evil",
        "ok\rdata: evil",
        "ok\r\ndata: evil",
        "a\0b",
    ):
        with pytest.raises(ValueError):
            format_sse_event(data_str="hi", event=bad_event)
        with pytest.raises(ValueError):
            ServerSentEvent(data="x", event=bad_event)

    # CR/LF and NUL injection in id
    for bad_id in ("1\nevent: evil", "1\revent: evil", "1\r\nevent: evil", "1\0evil"):
        with pytest.raises(ValueError):
            format_sse_event(data_str="hi", id=bad_id)
        with pytest.raises(ValueError):
            ServerSentEvent(data="x", id=bad_id)

    # Negative int retry
    for bad_neg in (-1, -5000):
        with pytest.raises(ValueError):
            format_sse_event(data_str="hi", retry=bad_neg)

    # bool, float, str retry (must reject bool even though isinstance(True, int))
    invalid_retry_values: list[Any] = [True, False, 1.5, 0.0, "100"]
    for bad_retry in invalid_retry_values:
        with pytest.raises((ValueError, TypeError)):
            format_sse_event(data_str="hi", retry=bad_retry)


def test_format_sse_event_preserves_valid_retry_zero_multiline_data_and_unicode() -> (
    None
):
    # retry=0 is valid
    assert format_sse_event(retry=0) == b"retry: 0\n\n"

    # Single-line fast-path data_str
    assert format_sse_event(data_str='{"a": 1}') == b'data: {"a": 1}\n\n'

    # Multi-line data_str + comment + valid event/id/retry + non-splitting Unicode
    wire = format_sse_event(
        comment="c1\nc2\r\nc3\rc4",
        event="update.v1",
        data_str="l1\nl2\r\nl3\rl4\u2028\u2029\v\n",
        id="evt-99",
        retry=0,
    )
    expected = (
        ": c1\n"
        ": c2\n"
        ": c3\n"
        ": c4\n"
        "event: update.v1\n"
        "data: l1\n"
        "data: l2\n"
        "data: l3\n"
        "data: l4\u2028\u2029\v\n"
        "data: \n"
        "id: evt-99\n"
        "retry: 0\n"
        "\n"
    ).encode()
    assert wire == expected


# ---------------------------------------------------------------------------
# 4. _FrontendRouteGroup Yield Scopes, Stack Restoration & Auth Guard
# ---------------------------------------------------------------------------


def test_frontend_route_closes_function_scope_before_streaming_and_restores_astacks(
    tmp_path: Path,
) -> None:
    (tmp_path / "index.html").write_bytes(b"<html>hello-frontend</html>")

    events: list[str] = []
    func_state: dict[str, bool] = {"closed": False}
    req_state: dict[str, bool] = {"closed": False}
    streaming_observations: list[tuple[bool, bool]] = []

    async def func_dep() -> AsyncIterator[str]:
        events.append("func_enter")
        try:
            yield "func-val"
        finally:
            func_state["closed"] = True
            events.append("func_exit")

    async def req_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req-val"
        finally:
            req_state["closed"] = True
            events.append("req_exit")

    app = FastAPI()
    router = APIRouter(
        dependencies=[
            Depends(func_dep, scope="function"),
            Depends(req_dep, scope="request"),
        ]
    )
    router.frontend("/site", directory=tmp_path)
    app.include_router(router)

    async def _run_asgi(with_outer_stacks: bool) -> bytes:
        received_body = bytearray()
        outer_inner_stack = AsyncExitStack() if with_outer_stacks else None
        outer_func_stack = AsyncExitStack() if with_outer_stacks else None

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/site/",
            "raw_path": b"/site/",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }
        if outer_inner_stack is not None:
            scope["fastapi_inner_astack"] = outer_inner_stack
        if outer_func_stack is not None:
            scope["fastapi_function_astack"] = outer_func_stack

        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await anyio.sleep_forever()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                chunk: bytes = message.get("body", b"")
                if chunk:
                    received_body.extend(chunk)
                    events.append("body_chunk")
                    streaming_observations.append(
                        (func_state["closed"], req_state["closed"])
                    )

        with anyio.fail_after(5):
            await app(scope, receive, send)

        if with_outer_stacks:
            assert scope.get("fastapi_inner_astack") is outer_inner_stack
            assert scope.get("fastapi_function_astack") is outer_func_stack
        else:
            assert "fastapi_inner_astack" not in scope
            assert "fastapi_function_astack" not in scope
        return bytes(received_body)

    # Case 1: Pre-existing outer stacks restored cleanly
    body1 = anyio.run(_run_asgi, True, backend="asyncio")
    assert body1 == b"<html>hello-frontend</html>"
    assert streaming_observations == [(True, False)]
    assert func_state["closed"] is True
    assert req_state["closed"] is True
    assert events == ["func_enter", "req_enter", "func_exit", "body_chunk", "req_exit"]

    # Case 2: No pre-existing outer stacks -> keys popped cleanly
    events.clear()
    streaming_observations.clear()
    func_state["closed"] = False
    req_state["closed"] = False
    body2 = anyio.run(_run_asgi, False, backend="asyncio")
    assert body2 == b"<html>hello-frontend</html>"
    assert streaming_observations == [(True, False)]
    assert events == ["func_enter", "req_enter", "func_exit", "body_chunk", "req_exit"]


def test_frontend_route_auth_http_exception_and_swallowed_exception_never_leak_file(
    tmp_path: Path,
) -> None:
    secret_bytes = b"TOP_SECRET_ASSET"
    (tmp_path / "secret.txt").write_bytes(secret_bytes)

    # Sub-case A: Standard auth HTTPException(401) blocks file serving
    app_auth = FastAPI()

    def deny_auth() -> None:
        raise HTTPException(status_code=401, detail="denied")

    router_auth = APIRouter(dependencies=[Depends(deny_auth)])
    router_auth.frontend("/vault", directory=tmp_path)
    app_auth.include_router(router_auth)

    client_auth = TestClient(app_auth)
    r_auth = client_auth.get("/vault/secret.txt")
    assert r_auth.status_code == 401
    assert r_auth.json() == {"detail": "denied"}
    assert secret_bytes not in r_auth.content

    # Sub-case B: Swallowing scope="function" yield dep MUST raise FastAPIError & never leak file
    app_swallow = FastAPI()

    async def swallowing_func_dep() -> AsyncIterator[str]:
        try:
            yield "guard"
        except Exception:
            pass

    router_swallow = APIRouter(
        dependencies=[
            Depends(swallowing_func_dep, scope="function"),
            Depends(deny_auth),
        ]
    )
    router_swallow.frontend("/vault", directory=tmp_path)
    app_swallow.include_router(router_swallow)

    sent_chunks: list[bytes] = []

    async def _call_swallow() -> None:
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/vault/secret.txt",
            "raw_path": b"/vault/secret.txt",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }

        async def receive() -> MutableMapping[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                sent_chunks.append(message.get("body", b""))

        with pytest.raises(FastAPIError):
            await app_swallow(scope, receive, send)

    anyio.run(_call_swallow, backend="asyncio")
    assert secret_bytes not in b"".join(sent_chunks)


def test_frontend_route_swallowed_validation_error_raises_fastapi_error_never_leaks_file(
    tmp_path: Path,
) -> None:
    secret_bytes = b"TOP_SECRET_ASSET"
    (tmp_path / "secret.txt").write_bytes(secret_bytes)

    app = FastAPI()

    async def swallowing_func_dep() -> AsyncIterator[str]:
        try:
            yield "guard"
        except Exception:
            pass

    def require_token(token: Annotated[str, Query()]) -> str:
        return token

    router = APIRouter(
        dependencies=[
            Depends(swallowing_func_dep, scope="function"),
            Depends(require_token),
        ]
    )
    router.frontend("/vault", directory=tmp_path)
    app.include_router(router)

    sent_chunks: list[bytes] = []

    async def _call_missing_token() -> None:
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/vault/secret.txt",
            "raw_path": b"/vault/secret.txt",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }

        async def receive() -> MutableMapping[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                sent_chunks.append(message.get("body", b""))

        with pytest.raises(FastAPIError):
            await app(scope, receive, send)

    anyio.run(_call_missing_token, backend="asyncio")
    assert secret_bytes not in b"".join(sent_chunks)


# ---------------------------------------------------------------------------
# 5. get_websocket_app() BackgroundTasks Execution & Yield Scope Lifetimes
# ---------------------------------------------------------------------------


def test_websocket_background_tasks_sync_and_async_fifo_and_yield_scopes() -> None:
    app = FastAPI()
    events: list[str] = []
    bg_observations: list[dict[str, Any]] = []
    func_state: dict[str, bool] = {"closed": False}
    req_state: dict[str, bool] = {"closed": False}
    last_bg_done = threading.Event()

    async def func_dep() -> AsyncIterator[dict[str, bool]]:
        events.append("func_enter")
        try:
            yield func_state
        finally:
            func_state["closed"] = True
            events.append("func_exit")

    async def req_dep() -> AsyncIterator[dict[str, bool]]:
        events.append("req_enter")
        try:
            yield req_state
        finally:
            req_state["closed"] = True
            events.append("req_exit")

    def sync_task(label: str) -> None:
        events.append(label)
        bg_observations.append(
            {
                "label": label,
                "func_closed": func_state["closed"],
                "req_closed": req_state["closed"],
            }
        )

    async def async_task(label: str) -> None:
        await anyio.sleep(0)
        events.append(label)
        bg_observations.append(
            {
                "label": label,
                "func_closed": func_state["closed"],
                "req_closed": req_state["closed"],
            }
        )
        if label == "bg_4_async":
            last_bg_done.set()

    def sub_dep_scheduling_bg(background_tasks: BackgroundTasks) -> str:
        background_tasks.add_task(sync_task, "bg_1_sync")
        background_tasks.add_task(async_task, "bg_2_async")
        return "scheduled"

    @app.websocket("/ws-bg")
    async def ws_bg(
        websocket: WebSocket,
        _f: Annotated[dict[str, bool], Depends(func_dep, scope="function")],
        _r: Annotated[dict[str, bool], Depends(req_dep, scope="request")],
        _s: Annotated[str, Depends(sub_dep_scheduling_bg)],
        background_tasks: BackgroundTasks,
    ) -> None:
        events.append("ws_endpoint")
        assert func_state["closed"] is False
        assert req_state["closed"] is False
        background_tasks.add_task(sync_task, "bg_3_sync")
        background_tasks.add_task(async_task, "bg_4_async")
        await websocket.accept()
        msg = await websocket.receive_text()
        await websocket.send_text(f"echo:{msg}")
        await websocket.close()

    expected_events = [
        "func_enter",
        "req_enter",
        "ws_endpoint",
        "func_exit",
        "bg_1_sync",
        "bg_2_async",
        "bg_3_sync",
        "bg_4_async",
        "req_exit",
    ]
    expected_observations = [
        {"label": "bg_1_sync", "func_closed": True, "req_closed": False},
        {"label": "bg_2_async", "func_closed": True, "req_closed": False},
        {"label": "bg_3_sync", "func_closed": True, "req_closed": False},
        {"label": "bg_4_async", "func_closed": True, "req_closed": False},
    ]

    # Part 1: Direct ASGI execution (matches real uvicorn awaiting app() to completion)
    async def _run_direct_asgi() -> list[MutableMapping[str, Any]]:
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": "/ws-bg",
            "raw_path": b"/ws-bg",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "subprotocols": [],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }
        inbound: list[MutableMapping[str, Any]] = [
            {"type": "websocket.connect"},
            {"type": "websocket.receive", "text": "hi"},
        ]
        outbound: list[MutableMapping[str, Any]] = []

        async def receive() -> MutableMapping[str, Any]:
            if inbound:
                return inbound.pop(0)
            return {"type": "websocket.disconnect", "code": 1000}

        async def send(message: MutableMapping[str, Any]) -> None:
            outbound.append(dict(message))

        with anyio.fail_after(5):
            await app(scope, receive, send)
        return outbound

    sent_msgs = anyio.run(_run_direct_asgi, backend="asyncio")
    assert any(
        msg.get("type") == "websocket.send" and msg.get("text") == "echo:hi"
        for msg in sent_msgs
    )
    assert func_state["closed"] is True
    assert req_state["closed"] is True
    assert events == expected_events
    assert bg_observations == expected_observations

    # Part 2: TestClient check synchronizing on last background task before __exit__
    events.clear()
    bg_observations.clear()
    func_state["closed"] = False
    req_state["closed"] = False
    last_bg_done.clear()

    client = TestClient(app)
    with client.websocket_connect("/ws-bg") as ws:
        ws.send_text("hi")
        assert ws.receive_text() == "echo:hi"
        assert last_bg_done.wait(timeout=5.0)

    assert func_state["closed"] is True
    assert req_state["closed"] is True
    assert events == expected_events
    assert bg_observations == expected_observations


def test_websocket_background_tasks_not_run_on_endpoint_exception() -> None:
    app = FastAPI()
    events: list[str] = []
    bg_ran: list[str] = []

    async def func_dep() -> AsyncIterator[str]:
        events.append("func_enter")
        try:
            yield "f"
        finally:
            events.append("func_exit")

    async def req_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "r"
        finally:
            events.append("req_exit")

    @app.websocket("/ws-boom")
    async def ws_boom(
        websocket: WebSocket,
        _f: Annotated[str, Depends(func_dep, scope="function")],
        _r: Annotated[str, Depends(req_dep, scope="request")],
        background_tasks: BackgroundTasks,
    ) -> None:
        events.append("ws_endpoint")
        background_tasks.add_task(bg_ran.append, "should-not-run")
        await websocket.accept()
        raise RuntimeError("ws-endpoint-boom")

    client = TestClient(app)
    with pytest.raises(RuntimeError, match="ws-endpoint-boom"):
        with client.websocket_connect("/ws-boom"):
            pass

    assert bg_ran == []
    assert events == ["func_enter", "req_enter", "ws_endpoint", "func_exit", "req_exit"]


def test_websocket_background_tasks_not_run_when_dependency_raises() -> None:
    app = FastAPI()
    bg_ran: list[str] = []

    def schedule_first(background_tasks: BackgroundTasks) -> str:
        background_tasks.add_task(bg_ran.append, "dep-task-must-not-run")
        return "ok"

    def fail_ws_dep() -> str:
        raise WebSocketException(code=1008, reason="forbidden")

    @app.websocket("/ws-dep-fail")
    async def ws_dep_fail(
        websocket: WebSocket,
        _s: Annotated[str, Depends(schedule_first)],
        _f: Annotated[str, Depends(fail_ws_dep)],
    ) -> None:
        await websocket.accept()  # pragma: no cover

    @app.websocket("/ws-val-fail")
    async def ws_val_fail(
        websocket: WebSocket,
        _s: Annotated[str, Depends(schedule_first)],
        token: Annotated[str, Query()],
    ) -> None:
        await websocket.accept()  # pragma: no cover
        _ = token

    client = TestClient(app)

    with pytest.raises(WebSocketDisconnect) as exc1:
        with client.websocket_connect("/ws-dep-fail"):
            pass
    assert exc1.value.code == 1008
    assert bg_ran == []

    with pytest.raises(WebSocketDisconnect) as exc2:
        with client.websocket_connect("/ws-val-fail"):
            pass
    assert exc2.value.code == 1008
    assert bg_ran == []


def test_websocket_background_tasks_uncaught_vs_caught_disconnect() -> None:
    # Sub-case A: Uncaught WebSocketDisconnect skips background tasks
    app_uncaught = FastAPI()
    uncaught_bg: list[str] = []
    uncaught_events: list[str] = []

    async def uncaught_func_dep() -> AsyncIterator[str]:
        uncaught_events.append("func_enter")
        try:
            yield "f"
        finally:
            uncaught_events.append("func_exit")

    async def uncaught_req_dep() -> AsyncIterator[str]:
        uncaught_events.append("req_enter")
        try:
            yield "r"
        finally:
            uncaught_events.append("req_exit")

    @app_uncaught.websocket("/ws-uncaught")
    async def ws_uncaught(
        websocket: WebSocket,
        _f: Annotated[str, Depends(uncaught_func_dep, scope="function")],
        _r: Annotated[str, Depends(uncaught_req_dep, scope="request")],
        background_tasks: BackgroundTasks,
    ) -> None:
        background_tasks.add_task(uncaught_bg.append, "must-not-run")
        await websocket.accept()
        await websocket.receive_text()

    client_uncaught = TestClient(app_uncaught)
    with pytest.raises(WebSocketDisconnect):
        with client_uncaught.websocket_connect("/ws-uncaught") as ws:
            ws.close()
    assert uncaught_bg == []
    assert uncaught_events == ["func_enter", "req_enter", "func_exit", "req_exit"]

    # Sub-case B: Caught WebSocketDisconnect returning normally executes background tasks
    app_caught = FastAPI()
    caught_obs: list[tuple[bool, bool]] = []
    caught_func_state = {"closed": False}
    caught_req_state = {"closed": False}
    caught_bg_done = threading.Event()

    async def caught_func_dep() -> AsyncIterator[str]:
        try:
            yield "f"
        finally:
            caught_func_state["closed"] = True

    async def caught_req_dep() -> AsyncIterator[str]:
        try:
            yield "r"
        finally:
            caught_req_state["closed"] = True

    def _record_caught_bg() -> None:
        caught_obs.append((caught_func_state["closed"], caught_req_state["closed"]))
        caught_bg_done.set()

    @app_caught.websocket("/ws-caught")
    async def ws_caught(
        websocket: WebSocket,
        _f: Annotated[str, Depends(caught_func_dep, scope="function")],
        _r: Annotated[str, Depends(caught_req_dep, scope="request")],
        background_tasks: BackgroundTasks,
    ) -> None:
        background_tasks.add_task(_record_caught_bg)
        await websocket.accept()
        try:
            await websocket.receive_text()
        except WebSocketDisconnect:
            return

    client_caught = TestClient(app_caught)
    with client_caught.websocket_connect("/ws-caught") as ws:
        ws.close()
        assert caught_bg_done.wait(timeout=5.0)
    assert caught_obs == [(True, False)]
    assert caught_func_state["closed"] is True
    assert caught_req_state["closed"] is True


def test_websocket_background_tasks_scheduled_solely_in_function_dep_finally() -> None:
    app = FastAPI()
    events: list[str] = []
    bg_observations: list[tuple[bool, bool]] = []
    func_state: dict[str, bool] = {"closed": False}
    req_state: dict[str, bool] = {"closed": False}
    bg_done = threading.Event()

    def sync_finally_bg() -> None:
        events.append("bg_from_finally_sync")
        bg_observations.append((func_state["closed"], req_state["closed"]))

    async def async_finally_bg() -> None:
        await anyio.sleep(0)
        events.append("bg_from_finally_async")
        bg_observations.append((func_state["closed"], req_state["closed"]))
        bg_done.set()

    async def func_dep(background_tasks: BackgroundTasks) -> AsyncIterator[str]:
        events.append("func_enter")
        try:
            yield "func-val"
        finally:
            func_state["closed"] = True
            events.append("func_exit")
            background_tasks.add_task(sync_finally_bg)
            background_tasks.add_task(async_finally_bg)

    async def req_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req-val"
        finally:
            req_state["closed"] = True
            events.append("req_exit")

    @app.websocket("/ws-finally-bg")
    async def ws_finally_bg(
        websocket: WebSocket,
        _f: Annotated[str, Depends(func_dep, scope="function")],
        _r: Annotated[str, Depends(req_dep, scope="request")],
    ) -> None:
        events.append("ws_endpoint")
        await websocket.accept()
        msg = await websocket.receive_text()
        await websocket.send_text(f"ack:{msg}")
        await websocket.close()

    expected_events = [
        "func_enter",
        "req_enter",
        "ws_endpoint",
        "func_exit",
        "bg_from_finally_sync",
        "bg_from_finally_async",
        "req_exit",
    ]

    # Part 1: Direct ASGI call
    async def _run_direct_asgi() -> list[MutableMapping[str, Any]]:
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": "/ws-finally-bg",
            "raw_path": b"/ws-finally-bg",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "subprotocols": [],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }
        inbound: list[MutableMapping[str, Any]] = [
            {"type": "websocket.connect"},
            {"type": "websocket.receive", "text": "ping"},
        ]
        outbound: list[MutableMapping[str, Any]] = []

        async def receive() -> MutableMapping[str, Any]:
            if inbound:
                return inbound.pop(0)
            return {"type": "websocket.disconnect", "code": 1000}

        async def send(message: MutableMapping[str, Any]) -> None:
            outbound.append(dict(message))

        with anyio.fail_after(5):
            await app(scope, receive, send)
        return outbound

    outbound = anyio.run(_run_direct_asgi, backend="asyncio")
    assert any(
        msg.get("type") == "websocket.send" and msg.get("text") == "ack:ping"
        for msg in outbound
    )
    assert events == expected_events
    assert bg_observations == [(True, False), (True, False)]
    assert func_state["closed"] is True
    assert req_state["closed"] is True

    # Part 2: TestClient synchronizing deterministically via threading.Event
    events.clear()
    bg_observations.clear()
    func_state["closed"] = False
    req_state["closed"] = False
    bg_done.clear()

    client = TestClient(app)
    with client.websocket_connect("/ws-finally-bg") as ws:
        ws.send_text("ping")
        assert ws.receive_text() == "ack:ping"
        assert bg_done.wait(timeout=5.0)

    assert events == expected_events
    assert bg_observations == [(True, False), (True, False)]
    assert func_state["closed"] is True
    assert req_state["closed"] is True
