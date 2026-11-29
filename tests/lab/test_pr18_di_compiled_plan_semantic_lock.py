"""Step-0 + Layer-1 Semantic-Lock Suite for PR #18 (Compiled DI Execution Plan).

Deterministically locks all FastAPI dependency injection runtime semantics across
10 groups (S1-S10) before any DI execution-plan optimization is introduced:

- S1: Yield lifecycle & cleanup order (nested/sibling async & sync LIFO,
  function vs request scope across JSON / StreamingResponse / JSONL / SSE /
  BackgroundTasks, mixed sync+async function/request scopes on StreamingResponse &
  EventSourceResponse, WebSocket function vs request scope + teardown bg tasks,
  HTTPConnection injection across HTTP & WebSocket routes).
- S2: Exception propagation & PEP 479 (yield catch/translate/swallow ->
  FastAPIError, PEP 479 / bpo-29692 raise-from-orig in except/finally,
  0-yield & 2-yield exact RuntimeError messages including athrow()/throw()
  second yield in except, StopAsyncIteration & StopIteration non-suppression).
- S3: Cancellation & shielded cleanup (external CancelScope.cancel() during
  endpoint / before cleanup / during async cleanup on asyncio & trio, Case A
  unsuppressed app exception + concurrent cancel not masked including nested
  function/request yields, raw asyncio.Task.cancel() during endpoint & async
  yield cleanup, asynccontextmanager / _asynccontextmanager_with_shielded_exit
  monkeypatch compatibility, inner CancelScope / TaskGroup LIFO & ContextVar
  restoration, later sibling error/422 LIFO teardown).
- S4: Mid-request dependency_overrides handoff (callables AND validators:
  in-place and full-dict rebind {} -> {...} / {...} -> {...} / {...} -> {} /
  {...} -> None on flat & diamond without re-running completed deps/yields,
  {} -> {leaf: fake} -> clear() preventing sibling short-circuit, Query / Body /
  Header / Cookie / Path BeforeValidator mutating overrides for both 200 and 422,
  mid-request cycle detection, static overrides, MappingProxyType / ChainMap /
  defaultdict / custom dict subclasses / non-dict fallback, pre-seeded
  dependency_cache, F-DI-1 + F-DI-3 Security override cross-scope separation &
  OAuth scope deduplication).
- S5: use_cache=False under cached parent in diamond, use_cache=False mixed with
  scope="function" vs scope="request" yield LIFO teardown, None results cached
  once, max_concurrency semaphore cap enforcement on async/sync/yield deps.
- S6: Validation error parity (422) & diamond non-aliasing (failed sub-dep
  skips call, sibling errors/HTTPException, downstream param validation +
  Response/BackgroundTasks materialization, diamond 422 exact len/locs/
  non-aliased dicts/2x validator calls including cached succeeding sibling
  called 1x, 422 yield LIFO teardown).
- S7: Parameter fast-path exhaustive edge cases (plain-str headers on GET &
  POST/PUT/PATCH JSON body routes, Header(default_factory=...) on POST/PUT/PATCH
  JSON body routes, one-shot generator scope["headers"], missing/default/
  default_factory/validate_default=True/empty/duplicate/convert_underscores=False/
  constrained str headers, Starlette {id:int} convertor with str annotation,
  UUID/int path params, empty vs non-empty query_string BaseModel &
  Optional[ParamModel], custom Request/WebSocket subclasses and pre-set
  _headers/_query_params including non-Headers Mappings).
- S8: Lazy Response & nested sub-dep Response mutation (returning None /
  Response / StreamingResponse / generator StreamingResponse), deprecated
  async_exit_stack kwarg parity in solve_dependencies(), BackgroundTasks sharing,
  SecurityScopes deduplication / isolation / cache key, dataclasses.replace
  (logfire parity) & exact dependency_cache keys, TelemetryData parity.
- S9: Dependant / ModelField mutation (query/path/header/cookie/body_params,
  field.field_info, field.config, field._type_adapter, grandchild in-place list
  mutations F-DI-4), _DEPENDANT_SCOPE_VERSION invariant for all 6 special param
  names, Dependant fields & __slots__ lock, copy.copy / copy.deepcopy invalidation.
- S10: 24-way concurrent request isolation (zero leakage including concurrent
  SecurityScopes + Header(default_factory=...) + BaseModel(default_factory=...))
  & 200-route realistic manifest (all 13 endpoints) differential equivalence +
  zero leaked sessions.
"""

import asyncio
import copy
import dataclasses
import inspect
import json
import sys
from collections import ChainMap, defaultdict
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from contextvars import ContextVar
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, Literal
from uuid import UUID

import anyio
import anyio.from_thread
import anyio.to_thread
import httpx
import pytest
from anyio import CancelScope, wait_all_tasks_blocked
from anyio.lowlevel import checkpoint
from fastapi import (
    BackgroundTasks,
    Cookie,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
    params,
)
from fastapi.dependencies import models as dep_models
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import (
    SolvedDependency,
    _solve_generator,
    get_dependant,
    solve_dependencies,
)
from fastapi.exceptions import FastAPIError, RequestValidationError
from fastapi.responses import EventSourceResponse, JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from fastapi.security import OAuth2PasswordBearer, SecurityScopes
from fastapi.telemetry import TelemetryConfig, get_telemetry_data
from fastapi.testclient import TestClient
from fastapi.utils import create_model_field
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    TypeAdapter,
    model_validator,
)
from starlette.datastructures import Headers, QueryParams
from starlette.requests import HTTPConnection
from starlette.types import Message, Scope

from benchmarks.lab.bench_uvicorn_realistic import (
    _REQ_HEADERS,
    LARGE_REPORT_DICT,
    SAMPLE_CATALOG_DC,
    SAMPLE_ORDER_ID,
    SAMPLE_ORDERS,
    SAMPLE_USER_ID,
    STREAM_DICTS,
    STREAM_EVENTS,
    WORKLOAD_MANIFEST,
    build_realistic_app,
)

# ---------------------------------------------------------------------------
# Shared Helpers
# ---------------------------------------------------------------------------


class _OverridesProvider:
    def __init__(self, overrides: Any) -> None:
        self.dependency_overrides: Any = overrides


class _CustomAppError(Exception):
    pass


def _make_http_scope(
    *,
    method: str = "GET",
    path: str = "/",
    query_string: bytes = b"",
    headers: Any = None,
    path_params: dict[str, Any] | None = None,
    request_stack: AsyncExitStack | None = None,
    function_stack: AsyncExitStack | None = None,
) -> dict[str, Any]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "headers": [] if headers is None else headers,
        "path_params": {} if path_params is None else path_params,
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
    }
    if request_stack is not None:
        scope["fastapi_inner_astack"] = request_stack
    if function_stack is not None:
        scope["fastapi_function_astack"] = function_stack
    return scope


def _make_http_request(
    *,
    method: str = "GET",
    path: str = "/",
    query_string: bytes = b"",
    headers: Any = None,
    path_params: dict[str, Any] | None = None,
    request_stack: AsyncExitStack,
    function_stack: AsyncExitStack,
) -> Request:
    scope = _make_http_scope(
        method=method,
        path=path,
        query_string=query_string,
        headers=headers,
        path_params=path_params,
        request_stack=request_stack,
        function_stack=function_stack,
    )
    return Request(scope)


async def _run_direct_asgi_http(
    app: FastAPI,
    scope: Scope,
    *,
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    body_sent = False

    async def receive() -> Message:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    status_code = 0
    response_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def send(message: Message) -> None:
        nonlocal status_code, response_headers
        if message["type"] == "http.response.start":
            status_code = int(message["status"])
            response_headers = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            chunks.append(bytes(message.get("body", b"")))

    await app(scope, receive, send)
    return status_code, response_headers, b"".join(chunks)


def _get_api_route(app: FastAPI, path: str, method: str = "GET") -> APIRoute:
    for route in app.routes:
        if (
            isinstance(route, APIRoute)
            and route.path == path
            and route.methods is not None
            and method in route.methods
        ):
            return route
    raise AssertionError(f"Route {method} {path} not found")


# ===========================================================================
# S1 — Yield Lifecycle & Cleanup Order
# ===========================================================================


def test_s1_nested_and_sibling_async_sync_yield_lifo_teardown_order() -> None:
    app = FastAPI()
    events: list[str] = []

    async def dep_a() -> AsyncIterator[str]:
        events.append("enter:a")
        try:
            yield "A"
        finally:
            await checkpoint()
            events.append("exit:a")

    def dep_b(a: Annotated[str, Depends(dep_a)]) -> Iterator[str]:
        events.append("enter:b")
        try:
            yield f"{a}->B"
        finally:
            events.append("exit:b")

    def dep_d() -> Iterator[str]:
        events.append("enter:d")
        try:
            yield "D"
        finally:
            events.append("exit:d")

    async def dep_c(d: Annotated[str, Depends(dep_d)]) -> AsyncIterator[str]:
        events.append("enter:c")
        try:
            yield f"{d}->C"
        finally:
            await checkpoint()
            events.append("exit:c")

    @app.get("/lifo/{mode}")
    async def endpoint(
        mode: str,
        b: Annotated[str, Depends(dep_b)],
        c: Annotated[str, Depends(dep_c)],
    ) -> dict[str, str]:
        events.append(f"endpoint:{mode}")
        if mode == "fail":
            raise ValueError("endpoint-boom")
        return {"b": b, "c": c}

    client = TestClient(app, raise_server_exceptions=True)

    # Normal 200 path
    events.clear()
    r_ok = client.get("/lifo/ok")
    assert r_ok.status_code == 200
    assert r_ok.json() == {"b": "A->B", "c": "D->C"}
    assert events == [
        "enter:a",
        "enter:b",
        "enter:d",
        "enter:c",
        "endpoint:ok",
        "exit:c",
        "exit:d",
        "exit:b",
        "exit:a",
    ]

    # Exception path preserves exact LIFO teardown order
    events.clear()
    with pytest.raises(ValueError, match="endpoint-boom"):
        client.get("/lifo/fail")
    assert events == [
        "enter:a",
        "enter:b",
        "enter:d",
        "enter:c",
        "endpoint:fail",
        "exit:c",
        "exit:d",
        "exit:b",
        "exit:a",
    ]


def test_s1_function_vs_request_scope_json_bg_streaming_jsonl_and_sse() -> None:
    app = FastAPI()
    events: list[str] = []
    bg_observations: list[dict[str, Any]] = []

    async def async_func_dep() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:async_func")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:async_func")

    def sync_func_dep() -> Iterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:sync_func")
        try:
            yield state
        finally:
            state["open"] = False
            events.append("exit:sync_func")

    async def async_req_dep() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:async_req")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:async_req")

    def sync_req_dep() -> Iterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:sync_req")
        try:
            yield state
        finally:
            state["open"] = False
            events.append("exit:sync_req")

    async def record_bg_async(
        tag: str,
        af: dict[str, bool],
        sf: dict[str, bool],
        ar: dict[str, bool],
        sr: dict[str, bool],
    ) -> None:
        await checkpoint()
        events.append(f"bg:{tag}")
        bg_observations.append(
            {
                "tag": tag,
                "af": af["open"],
                "sf": sf["open"],
                "ar": ar["open"],
                "sr": sr["open"],
            }
        )

    def record_bg_sync(
        tag: str,
        af: dict[str, bool],
        sf: dict[str, bool],
        ar: dict[str, bool],
        sr: dict[str, bool],
    ) -> None:
        events.append(f"bg:{tag}")
        bg_observations.append(
            {
                "tag": tag,
                "af": af["open"],
                "sf": sf["open"],
                "ar": ar["open"],
                "sr": sr["open"],
            }
        )

    def sub_bg_registrar(
        bg: BackgroundTasks,
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
    ) -> str:
        bg.add_task(record_bg_sync, "sub", af, sf, ar, sr)
        return "registered"

    @app.get("/json-bg")
    async def ep_json_bg(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
        _sub: Annotated[str, Depends(sub_bg_registrar)],
        bg: BackgroundTasks,
    ) -> dict[str, bool]:
        events.append("endpoint:json")
        bg.add_task(record_bg_async, "ep", af, sf, ar, sr)
        return {
            "af": af["open"],
            "sf": sf["open"],
            "ar": ar["open"],
            "sr": sr["open"],
        }

    @app.get("/explicit-streaming")
    async def ep_explicit_streaming(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        bg: BackgroundTasks,
    ) -> StreamingResponse:
        events.append("endpoint:streaming")
        assert af["open"] is True
        assert ar["open"] is True

        def _bg() -> None:
            events.append(f"bg:stream(af={af['open']},ar={ar['open']})")

        bg.add_task(_bg)

        async def _chunks() -> AsyncIterator[bytes]:
            events.append(f"chunk:0(af={af['open']},ar={ar['open']})")
            yield f"af={af['open']},ar={ar['open']}\n".encode()
            events.append(f"chunk:1(af={af['open']},ar={ar['open']})")
            yield b"done\n"

        return StreamingResponse(_chunks(), media_type="text/plain")

    @app.get("/jsonl-stream")
    async def ep_jsonl_stream(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, bool]]:
        events.append(f"jsonl:item(af={af['open']},ar={ar['open']})")
        yield {"af": af["open"], "ar": ar["open"]}

    @app.get("/sse-stream", response_class=EventSourceResponse)
    async def ep_sse_stream(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, bool]]:
        events.append(f"sse:item(af={af['open']},ar={ar['open']})")
        yield {"af": af["open"], "ar": ar["open"]}

    client = TestClient(app)

    # 1) JSON + BackgroundTasks
    events.clear()
    bg_observations.clear()
    r_json = client.get("/json-bg")
    assert r_json.status_code == 200
    assert r_json.json() == {"af": True, "sf": True, "ar": True, "sr": True}
    assert events == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
        "endpoint:json",
        "exit:sync_func",
        "exit:async_func",
        "bg:sub",
        "bg:ep",
        "exit:sync_req",
        "exit:async_req",
    ]
    assert bg_observations == [
        {"tag": "sub", "af": False, "sf": False, "ar": True, "sr": True},
        {"tag": "ep", "af": False, "sf": False, "ar": True, "sr": True},
    ]

    # 2) Explicit StreamingResponse + BackgroundTasks
    events.clear()
    r_stream = client.get("/explicit-streaming")
    assert r_stream.status_code == 200
    assert r_stream.text == "af=False,ar=True\ndone\n"
    assert events == [
        "enter:async_func",
        "enter:async_req",
        "endpoint:streaming",
        "exit:async_func",
        "chunk:0(af=False,ar=True)",
        "chunk:1(af=False,ar=True)",
        "bg:stream(af=False,ar=True)",
        "exit:async_req",
    ]

    # 3) JSONL generator endpoint
    events.clear()
    r_jsonl = client.get("/jsonl-stream")
    assert r_jsonl.status_code == 200
    assert r_jsonl.content == b'{"af":false,"ar":true}\n'
    assert events == [
        "enter:async_func",
        "enter:async_req",
        "exit:async_func",
        "jsonl:item(af=False,ar=True)",
        "exit:async_req",
    ]

    # 4) EventSourceResponse SSE endpoint
    events.clear()
    r_sse = client.get("/sse-stream")
    assert r_sse.status_code == 200
    assert r_sse.content == b'data: {"af":false,"ar":true}\n\n'
    assert events == [
        "enter:async_func",
        "enter:async_req",
        "exit:async_func",
        "sse:item(af=False,ar=True)",
        "exit:async_req",
    ]


def test_s1_websocket_function_vs_request_scope_and_teardown_background_tasks() -> None:
    app = FastAPI()
    events: list[str] = []

    async def ws_req_dep() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:req")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:req")

    async def ws_func_dep_with_bg(
        bg: BackgroundTasks,
        req_state: Annotated[dict[str, bool], Depends(ws_req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:func")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:func")

            def _teardown_bg() -> None:
                events.append(
                    f"bg:from_func_teardown(func={state['open']},req={req_state['open']})"
                )

            bg.add_task(_teardown_bg)

    async def ws_func_plain() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:func_plain")
        try:
            yield state
        finally:
            state["open"] = False
            events.append("exit:func_plain")

    @app.websocket("/ws-bg")
    async def ws_with_bg(
        websocket: WebSocket,
        bg: BackgroundTasks,
        func_state: Annotated[
            dict[str, bool], Depends(ws_func_dep_with_bg, scope="function")
        ],
        req_state: Annotated[dict[str, bool], Depends(ws_req_dep, scope="request")],
    ) -> None:
        await websocket.accept()
        events.append("ws:endpoint")

        async def _ep_bg() -> None:
            await checkpoint()
            events.append(
                f"bg:from_endpoint(func={func_state['open']},req={req_state['open']})"
            )

        bg.add_task(_ep_bg)
        await websocket.send_json(
            {"func_open": func_state["open"], "req_open": req_state["open"]}
        )
        await websocket.close()

    @app.websocket("/ws-no-bg")
    async def ws_no_bg(
        websocket: WebSocket,
        func_state: Annotated[
            dict[str, bool], Depends(ws_func_plain, scope="function")
        ],
        req_state: Annotated[dict[str, bool], Depends(ws_req_dep, scope="request")],
    ) -> None:
        await websocket.accept()
        events.append("ws:no_bg")
        await websocket.send_json(
            {"func_open": func_state["open"], "req_open": req_state["open"]}
        )
        await websocket.close()

    client = TestClient(app)

    # 1) WS with BackgroundTasks including task added inside scope="function" finally:
    events.clear()
    with client.websocket_connect("/ws-bg") as ws:
        payload = ws.receive_json()
    assert payload == {"func_open": True, "req_open": True}
    assert events == [
        "enter:req",
        "enter:func",
        "ws:endpoint",
        "exit:func",
        "bg:from_endpoint(func=False,req=True)",
        "bg:from_func_teardown(func=False,req=True)",
        "exit:req",
    ]

    # 2) WS without BackgroundTasks still unwinds function scope before request scope
    events.clear()
    with client.websocket_connect("/ws-no-bg") as ws:
        payload2 = ws.receive_json()
    assert payload2 == {"func_open": True, "req_open": True}
    assert events == [
        "enter:func_plain",
        "enter:req",
        "ws:no_bg",
        "exit:func_plain",
        "exit:req",
    ]


def test_s1_http_connection_injection_across_http_and_websocket() -> None:
    app = FastAPI()
    yield_events: list[str] = []

    def dep_conn(conn: HTTPConnection) -> dict[str, Any]:
        return {
            "scope_type": conn.scope["type"],
            "path": conn.url.path,
            "mode": conn.query_params.get("mode"),
            "hdr": conn.headers.get("x-conn"),
            "conn_id": id(conn),
        }

    async def dep_conn_yield(conn: HTTPConnection) -> AsyncIterator[str]:
        tag = f"{conn.scope['type']}:{conn.headers.get('x-conn')}"
        yield_events.append(f"enter:{tag}")
        try:
            yield tag
        finally:
            await checkpoint()
            yield_events.append(f"exit:{tag}")

    @app.get("/http-conn")
    async def ep_http_conn(
        request: Request,
        ep_conn: HTTPConnection,
        info: Annotated[dict[str, Any], Depends(dep_conn)],
        y_tag: Annotated[str, Depends(dep_conn_yield)],
    ) -> dict[str, Any]:
        return {
            "ep_is_request": ep_conn is request,
            "dep_is_request": info["conn_id"] == id(request),
            "scope_type": info["scope_type"],
            "path": info["path"],
            "mode": info["mode"],
            "hdr": info["hdr"],
            "y_tag": y_tag,
        }

    @app.websocket("/ws-conn")
    async def ep_ws_conn(
        websocket: WebSocket,
        ep_conn: HTTPConnection,
        info: Annotated[dict[str, Any], Depends(dep_conn)],
        y_tag: Annotated[str, Depends(dep_conn_yield)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json(
            {
                "ep_is_websocket": ep_conn is websocket,
                "dep_is_websocket": info["conn_id"] == id(websocket),
                "scope_type": info["scope_type"],
                "path": info["path"],
                "mode": info["mode"],
                "hdr": info["hdr"],
                "y_tag": y_tag,
            }
        )
        await websocket.close()

    @app.get("/http-conn-only")
    async def ep_http_conn_only(
        conn: HTTPConnection,
        y_fn: Annotated[str, Depends(dep_conn_yield, scope="function")],
        y_req: Annotated[str, Depends(dep_conn_yield, scope="request")],
    ) -> dict[str, Any]:
        return {
            "is_request": isinstance(conn, Request),
            "scope_type": conn.scope["type"],
            "hdr": conn.headers.get("x-conn"),
            "y_fn": y_fn,
            "y_req": y_req,
        }

    @app.websocket("/ws-conn-only")
    async def ep_ws_conn_only(
        conn: HTTPConnection,
        y_fn: Annotated[str, Depends(dep_conn_yield, scope="function")],
        y_req: Annotated[str, Depends(dep_conn_yield, scope="request")],
    ) -> None:
        assert isinstance(conn, WebSocket)
        await conn.accept()
        await conn.send_json(
            {
                "is_websocket": isinstance(conn, WebSocket),
                "scope_type": conn.scope["type"],
                "hdr": conn.headers.get("x-conn"),
                "y_fn": y_fn,
                "y_req": y_req,
            }
        )
        await conn.close()

    client = TestClient(app)

    yield_events.clear()
    r_http = client.get("/http-conn?mode=alpha", headers={"X-Conn": "h-1"})
    assert r_http.status_code == 200
    assert r_http.json() == {
        "ep_is_request": True,
        "dep_is_request": True,
        "scope_type": "http",
        "path": "/http-conn",
        "mode": "alpha",
        "hdr": "h-1",
        "y_tag": "http:h-1",
    }
    assert yield_events == ["enter:http:h-1", "exit:http:h-1"]

    yield_events.clear()
    with client.websocket_connect(
        "/ws-conn?mode=beta", headers={"X-Conn": "w-2"}
    ) as ws:
        ws_payload = ws.receive_json()
    assert ws_payload == {
        "ep_is_websocket": True,
        "dep_is_websocket": True,
        "scope_type": "websocket",
        "path": "/ws-conn",
        "mode": "beta",
        "hdr": "w-2",
        "y_tag": "websocket:w-2",
    }
    assert yield_events == ["enter:websocket:w-2", "exit:websocket:w-2"]

    # Endpoints with ONLY HTTPConnection (no Request / WebSocket param) + mixed scopes
    yield_events.clear()
    r_http_only = client.get("/http-conn-only", headers={"X-Conn": "h-only"})
    assert r_http_only.status_code == 200
    assert r_http_only.json() == {
        "is_request": True,
        "scope_type": "http",
        "hdr": "h-only",
        "y_fn": "http:h-only",
        "y_req": "http:h-only",
    }
    assert yield_events == [
        "enter:http:h-only",
        "enter:http:h-only",
        "exit:http:h-only",
        "exit:http:h-only",
    ]

    yield_events.clear()
    with client.websocket_connect("/ws-conn-only", headers={"X-Conn": "w-only"}) as ws2:
        ws_only_payload = ws2.receive_json()
    assert ws_only_payload == {
        "is_websocket": True,
        "scope_type": "websocket",
        "hdr": "w-only",
        "y_fn": "websocket:w-only",
        "y_req": "websocket:w-only",
    }
    assert yield_events == [
        "enter:websocket:w-only",
        "enter:websocket:w-only",
        "exit:websocket:w-only",
        "exit:websocket:w-only",
    ]


def test_s1_mixed_sync_and_async_function_request_scopes_on_streaming_and_sse() -> None:
    app = FastAPI()
    events: list[str] = []

    async def async_func_dep() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:async_func")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:async_func")

    def sync_func_dep() -> Iterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:sync_func")
        try:
            yield state
        finally:
            state["open"] = False
            events.append("exit:sync_func")

    async def async_req_dep() -> AsyncIterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:async_req")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append("exit:async_req")

    def sync_req_dep() -> Iterator[dict[str, bool]]:
        state = {"open": True}
        events.append("enter:sync_req")
        try:
            yield state
        finally:
            state["open"] = False
            events.append("exit:sync_req")

    @app.get("/mixed-explicit-stream")
    async def ep_explicit_stream(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
        bg: BackgroundTasks,
    ) -> StreamingResponse:
        events.append("endpoint:explicit_stream")
        assert af["open"] is True and sf["open"] is True
        assert ar["open"] is True and sr["open"] is True

        def _bg() -> None:
            events.append(
                f"bg(af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']})"
            )

        bg.add_task(_bg)

        async def _chunks() -> AsyncIterator[bytes]:
            tag = f"af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']}"
            events.append(f"chunk({tag})")
            yield f"{tag}\n".encode()

        return StreamingResponse(_chunks(), media_type="text/plain")

    @app.get("/mixed-sync-gen-stream", response_class=StreamingResponse)
    def ep_sync_gen_stream(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
    ) -> Iterator[bytes]:
        tag = f"af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']}"
        events.append(f"sync_chunk({tag})")
        yield f"{tag}\n".encode()

    @app.get("/mixed-async-gen-stream", response_class=StreamingResponse)
    async def ep_async_gen_stream(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
    ) -> AsyncIterator[bytes]:
        tag = f"af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']}"
        events.append(f"async_chunk({tag})")
        yield f"{tag}\n".encode()

    async def nested_func_over_req(
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
    ) -> AsyncIterator[tuple[dict[str, bool], dict[str, bool]]]:
        fn_state = {"open": True}
        events.append("enter:nested_fn")
        try:
            yield fn_state, ar
        finally:
            await checkpoint()
            fn_state["open"] = False
            events.append("exit:nested_fn")

    @app.get("/nested-stream", response_class=StreamingResponse)
    async def ep_nested_stream(
        pair: Annotated[
            tuple[dict[str, bool], dict[str, bool]],
            Depends(nested_func_over_req, scope="function"),
        ],
    ) -> AsyncIterator[bytes]:
        fn_state, req_state = pair
        tag = f"fn={fn_state['open']},req={req_state['open']}"
        events.append(f"nested_chunk({tag})")
        yield f"{tag}\n".encode()

    @app.get("/nested-sse", response_class=EventSourceResponse)
    async def ep_nested_sse(
        pair: Annotated[
            tuple[dict[str, bool], dict[str, bool]],
            Depends(nested_func_over_req, scope="function"),
        ],
    ) -> AsyncIterator[dict[str, Any]]:
        fn_state, req_state = pair
        for seq in range(3):
            events.append(
                f"nested_sse:{seq}(fn={fn_state['open']},req={req_state['open']})"
            )
            yield {"seq": seq, "fn": fn_state["open"], "req": req_state["open"]}

    @app.get("/mixed-async-sse", response_class=EventSourceResponse)
    async def ep_async_sse(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, Any]]:
        for seq in range(3):
            events.append(
                f"async_sse:{seq}(af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']})"
            )
            yield {
                "seq": seq,
                "af": af["open"],
                "sf": sf["open"],
                "ar": ar["open"],
                "sr": sr["open"],
            }

    @app.get("/mixed-sync-sse", response_class=EventSourceResponse)
    def ep_sync_sse(
        af: Annotated[dict[str, bool], Depends(async_func_dep, scope="function")],
        sf: Annotated[dict[str, bool], Depends(sync_func_dep, scope="function")],
        ar: Annotated[dict[str, bool], Depends(async_req_dep, scope="request")],
        sr: Annotated[dict[str, bool], Depends(sync_req_dep, scope="request")],
    ) -> Iterator[dict[str, Any]]:
        for seq in range(3):
            events.append(
                f"sync_sse:{seq}(af={af['open']},sf={sf['open']},ar={ar['open']},sr={sr['open']})"
            )
            yield {
                "seq": seq,
                "af": af["open"],
                "sf": sf["open"],
                "ar": ar["open"],
                "sr": sr["open"],
            }

    client = TestClient(app)

    # 1) Explicit StreamingResponse + BackgroundTasks
    events.clear()
    r1 = client.get("/mixed-explicit-stream")
    assert r1.status_code == 200
    assert r1.text == "af=False,sf=False,ar=True,sr=True\n"
    assert events == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
        "endpoint:explicit_stream",
        "exit:sync_func",
        "exit:async_func",
        "chunk(af=False,sf=False,ar=True,sr=True)",
        "bg(af=False,sf=False,ar=True,sr=True)",
        "exit:sync_req",
        "exit:async_req",
    ]

    # 2) Sync generator raw StreamingResponse
    events.clear()
    r2 = client.get("/mixed-sync-gen-stream")
    assert r2.status_code == 200
    assert r2.text == "af=False,sf=False,ar=True,sr=True\n"
    assert events == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
        "exit:sync_func",
        "exit:async_func",
        "sync_chunk(af=False,sf=False,ar=True,sr=True)",
        "exit:sync_req",
        "exit:async_req",
    ]

    # 3) Async generator EventSourceResponse (SSE producer starts with buffer=1 before
    #    function_stack exits; item seq=2 is guaranteed strictly after function_stack exit,
    #    while request-scoped deps stay open through all items and exit LIFO at the end)
    events.clear()
    r3 = client.get("/mixed-async-sse")
    assert r3.status_code == 200
    sse_items_3 = [
        json.loads(block.removeprefix("data: "))
        for block in r3.text.strip().split("\n\n")
        if block
    ]
    assert len(sse_items_3) == 3
    assert all(item["ar"] is True and item["sr"] is True for item in sse_items_3)
    assert sse_items_3[2] == {
        "seq": 2,
        "af": False,
        "sf": False,
        "ar": True,
        "sr": True,
    }
    assert events[:4] == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
    ]
    assert events.index("exit:sync_func") < events.index("exit:async_func")
    assert events.index("exit:async_func") < events.index(
        "async_sse:2(af=False,sf=False,ar=True,sr=True)"
    )
    assert events[-3:] == [
        "async_sse:2(af=False,sf=False,ar=True,sr=True)",
        "exit:sync_req",
        "exit:async_req",
    ]

    # 4) Sync generator EventSourceResponse
    events.clear()
    r4 = client.get("/mixed-sync-sse")
    assert r4.status_code == 200
    sse_items_4 = [
        json.loads(block.removeprefix("data: "))
        for block in r4.text.strip().split("\n\n")
        if block
    ]
    assert len(sse_items_4) == 3
    assert all(item["ar"] is True and item["sr"] is True for item in sse_items_4)
    assert sse_items_4[2] == {
        "seq": 2,
        "af": False,
        "sf": False,
        "ar": True,
        "sr": True,
    }
    assert events[:4] == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
    ]
    assert events.index("exit:sync_func") < events.index("exit:async_func")
    assert events.index("exit:async_func") < events.index(
        "sync_sse:2(af=False,sf=False,ar=True,sr=True)"
    )
    assert events[-3:] == [
        "sync_sse:2(af=False,sf=False,ar=True,sr=True)",
        "exit:sync_req",
        "exit:async_req",
    ]

    # 5) Async generator raw StreamingResponse
    events.clear()
    r5 = client.get("/mixed-async-gen-stream")
    assert r5.status_code == 200
    assert r5.text == "af=False,sf=False,ar=True,sr=True\n"
    assert events == [
        "enter:async_func",
        "enter:sync_func",
        "enter:async_req",
        "enter:sync_req",
        "exit:sync_func",
        "exit:async_func",
        "async_chunk(af=False,sf=False,ar=True,sr=True)",
        "exit:sync_req",
        "exit:async_req",
    ]

    # 6) Nested scope="function" depending on scope="request" on StreamingResponse & SSE
    events.clear()
    r6 = client.get("/nested-stream")
    assert r6.status_code == 200
    assert r6.text == "fn=False,req=True\n"
    assert events == [
        "enter:async_req",
        "enter:nested_fn",
        "exit:nested_fn",
        "nested_chunk(fn=False,req=True)",
        "exit:async_req",
    ]

    events.clear()
    r7 = client.get("/nested-sse")
    assert r7.status_code == 200
    sse_items_7 = [
        json.loads(block.removeprefix("data: "))
        for block in r7.text.strip().split("\n\n")
        if block
    ]
    assert len(sse_items_7) == 3
    assert all(item["req"] is True for item in sse_items_7)
    assert sse_items_7[2] == {"seq": 2, "fn": False, "req": True}
    assert events[:2] == ["enter:async_req", "enter:nested_fn"]
    assert events.index("exit:nested_fn") < events.index(
        "nested_sse:2(fn=False,req=True)"
    )
    assert events[-2:] == ["nested_sse:2(fn=False,req=True)", "exit:async_req"]


# ===========================================================================
# S2 — Exception Propagation & PEP 479
# ===========================================================================


def test_s2_yield_catching_translating_and_swallowing_exceptions() -> None:
    app = FastAPI()

    async def translate_http_dep() -> AsyncIterator[str]:
        try:
            yield "ok"
        except HTTPException as exc:
            raise HTTPException(
                status_code=418, detail=f"translated-http:{exc.detail}"
            ) from exc

    def translate_value_dep() -> Iterator[str]:
        try:
            yield "ok"
        except ValueError as exc:
            raise HTTPException(
                status_code=409, detail=f"translated-value:{exc}"
            ) from exc

    async def swallow_async_dep() -> AsyncIterator[str]:
        try:
            yield "ok"
        except ValueError:
            pass

    def swallow_sync_dep() -> Iterator[str]:
        try:
            yield "ok"
        except ValueError:
            pass

    @app.get("/translate-http")
    async def ep_translate_http(
        _d: Annotated[str, Depends(translate_http_dep)],
    ) -> dict[str, str]:
        raise HTTPException(status_code=400, detail="bad-input")

    @app.get("/translate-value")
    def ep_translate_value(
        _d: Annotated[str, Depends(translate_value_dep)],
    ) -> dict[str, str]:
        raise ValueError("domain-conflict")

    @app.get("/swallow-async")
    async def ep_swallow_async(
        _d: Annotated[str, Depends(swallow_async_dep)],
    ) -> dict[str, str]:
        raise ValueError("swallowed-async")

    @app.get("/swallow-sync")
    def ep_swallow_sync(
        _d: Annotated[str, Depends(swallow_sync_dep)],
    ) -> dict[str, str]:
        raise ValueError("swallowed-sync")

    client = TestClient(app, raise_server_exceptions=True)

    r_http = client.get("/translate-http")
    assert r_http.status_code == 418
    assert r_http.json() == {"detail": "translated-http:bad-input"}

    r_val = client.get("/translate-value")
    assert r_val.status_code == 409
    assert r_val.json() == {"detail": "translated-value:domain-conflict"}

    with pytest.raises(FastAPIError, match="Response not awaited"):
        client.get("/swallow-async")

    with pytest.raises(FastAPIError, match="Response not awaited"):
        client.get("/swallow-sync")


def test_s2_pep479_bpo29692_cleanup_raise_from_original_exception() -> None:
    app = FastAPI()
    orig_holder: list[ValueError] = []

    async def dep_raise_from_in_except() -> AsyncIterator[str]:
        try:
            yield "ok"
        except ValueError as orig:
            raise RuntimeError("cleanup-from-except") from orig

    async def dep_raise_in_finally() -> AsyncIterator[str]:
        try:
            yield "ok"
        finally:
            await checkpoint()
            raise RuntimeError("cleanup-in-finally")

    async def dep_reraise_exact_orig() -> AsyncIterator[str]:
        try:
            yield "ok"
        except ValueError as orig:
            await checkpoint()
            raise orig

    @app.get("/bpo29692-except")
    async def ep_except(
        _d: Annotated[str, Depends(dep_raise_from_in_except)],
    ) -> dict[str, str]:
        orig = ValueError("orig-value-error")
        orig_holder.append(orig)
        raise orig

    @app.get("/bpo29692-finally")
    async def ep_finally(
        _d: Annotated[str, Depends(dep_raise_in_finally)],
    ) -> dict[str, str]:
        orig = ValueError("orig-value-error-finally")
        orig_holder.append(orig)
        raise orig

    @app.get("/bpo29692-reraise")
    async def ep_reraise(
        _d: Annotated[str, Depends(dep_reraise_exact_orig)],
    ) -> dict[str, str]:
        orig = ValueError("orig-reraise")
        orig_holder.append(orig)
        raise orig

    client = TestClient(app, raise_server_exceptions=True)

    # 1) raise RuntimeError("cleanup-from-except") from orig_value_error
    orig_holder.clear()
    with pytest.raises(RuntimeError, match="cleanup-from-except") as exc_info_except:
        client.get("/bpo29692-except")
    assert exc_info_except.value.__cause__ is orig_holder[0]

    # 2) raise RuntimeError("cleanup-in-finally") during active ValueError
    orig_holder.clear()
    with pytest.raises(RuntimeError, match="cleanup-in-finally") as exc_info_finally:
        client.get("/bpo29692-finally")
    assert exc_info_finally.value.__context__ is orig_holder[0]

    # 3) explicit re-raise of exact original exception
    orig_holder.clear()
    with pytest.raises(ValueError, match="orig-reraise") as exc_info_reraise:
        client.get("/bpo29692-reraise")
    assert exc_info_reraise.value is orig_holder[0]


def test_s2_zero_yield_and_two_yield_async_and_sync_generators() -> None:
    app = FastAPI()

    async def async_zero_yield() -> AsyncIterator[str]:
        if False:
            yield "never"

    async def async_two_yield() -> AsyncIterator[str]:
        yield "first"
        yield "second"

    def sync_zero_yield() -> Iterator[str]:
        if False:
            yield "never"

    def sync_two_yield() -> Iterator[str]:
        yield "first"
        yield "second"

    @app.get("/async-0")
    async def ep_a0(_d: Annotated[str, Depends(async_zero_yield)]) -> dict[str, str]:
        return {"ok": _d}

    @app.get("/async-2")
    async def ep_a2(_d: Annotated[str, Depends(async_two_yield)]) -> dict[str, str]:
        return {"ok": _d}

    @app.get("/sync-0")
    def ep_s0(_d: Annotated[str, Depends(sync_zero_yield)]) -> dict[str, str]:
        return {"ok": _d}

    @app.get("/sync-2")
    def ep_s2(_d: Annotated[str, Depends(sync_two_yield)]) -> dict[str, str]:
        return {"ok": _d}

    client = TestClient(app, raise_server_exceptions=True)

    with pytest.raises(RuntimeError) as exc_a0:
        client.get("/async-0")
    assert str(exc_a0.value) == "generator didn't yield"

    with pytest.raises(RuntimeError) as exc_a2:
        client.get("/async-2")
    assert str(exc_a2.value) == "generator didn't stop"

    with pytest.raises(RuntimeError) as exc_s0:
        client.get("/sync-0")
    assert str(exc_s0.value) == "generator didn't yield"

    with pytest.raises(RuntimeError) as exc_s2:
        client.get("/sync-2")
    assert str(exc_s2.value) == "generator didn't stop"


def test_s2_stop_async_iteration_in_endpoint_not_suppressed_by_async_yield() -> None:
    app = FastAPI()
    cleaned: list[str] = []

    async def guard_yield() -> AsyncIterator[str]:
        cleaned.append("enter")
        try:
            yield "ok"
        finally:
            await checkpoint()
            cleaned.append("exit")

    @app.get("/stop-async-iter-req")
    async def ep_req(
        _d: Annotated[str, Depends(guard_yield, scope="request")],
    ) -> dict[str, str]:
        raise StopAsyncIteration("from-endpoint-req")

    @app.get("/stop-async-iter-fn")
    async def ep_fn(
        _d: Annotated[str, Depends(guard_yield, scope="function")],
    ) -> dict[str, str]:
        raise StopAsyncIteration("from-endpoint-fn")

    client = TestClient(app, raise_server_exceptions=True)

    cleaned.clear()
    with pytest.raises(StopAsyncIteration, match="from-endpoint-req"):
        client.get("/stop-async-iter-req")
    assert cleaned == ["enter", "exit"]

    cleaned.clear()
    with pytest.raises(StopAsyncIteration, match="from-endpoint-fn"):
        client.get("/stop-async-iter-fn")
    assert cleaned == ["enter", "exit"]


def test_s2_second_yield_in_except_raises_exact_athrow_and_throw_runtime_errors() -> (
    None
):
    app = FastAPI()
    sync_cleaned: list[str] = []

    async def async_yield_in_except() -> AsyncIterator[str]:
        try:
            yield "first"
        except ValueError:
            yield "second-after-athrow"

    def sync_yield_in_except() -> Iterator[str]:
        try:
            yield "first"
        except ValueError:
            yield "second-after-throw"

    def sync_guard_yield() -> Iterator[str]:
        sync_cleaned.append("enter")
        try:
            yield "ok"
        finally:
            sync_cleaned.append("exit")

    @app.get("/async-athrow-req")
    async def ep_async_req(
        _d: Annotated[str, Depends(async_yield_in_except, scope="request")],
    ) -> dict[str, str]:
        raise ValueError("trigger-athrow-req")

    @app.get("/async-athrow-fn")
    async def ep_async_fn(
        _d: Annotated[str, Depends(async_yield_in_except, scope="function")],
    ) -> dict[str, str]:
        raise ValueError("trigger-athrow-fn")

    @app.get("/sync-throw-req")
    def ep_sync_req(
        _d: Annotated[str, Depends(sync_yield_in_except, scope="request")],
    ) -> dict[str, str]:
        raise ValueError("trigger-throw-req")

    @app.get("/sync-throw-fn")
    def ep_sync_fn(
        _d: Annotated[str, Depends(sync_yield_in_except, scope="function")],
    ) -> dict[str, str]:
        raise ValueError("trigger-throw-fn")

    @app.get("/sync-stop-iter-req")
    def ep_stop_iter_req(
        _d: Annotated[str, Depends(sync_guard_yield, scope="request")],
    ) -> dict[str, str]:
        raise StopIteration("from-sync-req")

    @app.get("/sync-stop-iter-fn")
    def ep_stop_iter_fn(
        _d: Annotated[str, Depends(sync_guard_yield, scope="function")],
    ) -> dict[str, str]:
        raise StopIteration("from-sync-fn")

    outer_cleaned: list[str] = []

    async def outer_async_guard() -> AsyncIterator[str]:
        outer_cleaned.append("outer_async:enter")
        try:
            yield "outer-a"
        finally:
            await checkpoint()
            outer_cleaned.append("outer_async:exit")

    async def nested_async_yield_in_except(
        _outer: Annotated[str, Depends(outer_async_guard)],
    ) -> AsyncIterator[str]:
        try:
            yield "inner-a"
        except ValueError:
            yield "second-nested-athrow"

    def outer_sync_guard() -> Iterator[str]:
        outer_cleaned.append("outer_sync:enter")
        try:
            yield "outer-s"
        finally:
            outer_cleaned.append("outer_sync:exit")

    def nested_sync_yield_in_except(
        _outer: Annotated[str, Depends(outer_sync_guard)],
    ) -> Iterator[str]:
        try:
            yield "inner-s"
        except ValueError:
            yield "second-nested-throw"

    @app.get("/nested-async-athrow")
    async def ep_nested_async_athrow(
        _d: Annotated[str, Depends(nested_async_yield_in_except)],
    ) -> dict[str, str]:
        raise ValueError("trigger-nested-athrow")

    @app.get("/nested-sync-throw")
    def ep_nested_sync_throw(
        _d: Annotated[str, Depends(nested_sync_yield_in_except)],
    ) -> dict[str, str]:
        raise ValueError("trigger-nested-throw")

    client = TestClient(app, raise_server_exceptions=True)

    for path in ("/async-athrow-req", "/async-athrow-fn"):
        with pytest.raises(RuntimeError) as exc_async:
            client.get(path)
        assert str(exc_async.value) == "generator didn't stop after athrow()"

    for path in ("/sync-throw-req", "/sync-throw-fn"):
        with pytest.raises(RuntimeError) as exc_sync:
            client.get(path)
        assert str(exc_sync.value) == "generator didn't stop after throw()"

    # Nested: outer yield finally MUST still run when inner fails athrow() / throw()
    outer_cleaned.clear()
    with pytest.raises(RuntimeError) as exc_nested_a:
        client.get("/nested-async-athrow")
    assert str(exc_nested_a.value) == "generator didn't stop after athrow()"
    assert outer_cleaned == ["outer_async:enter", "outer_async:exit"]

    outer_cleaned.clear()
    with pytest.raises(RuntimeError) as exc_nested_s:
        client.get("/nested-sync-throw")
    assert str(exc_nested_s.value) == "generator didn't stop after throw()"
    assert outer_cleaned == ["outer_sync:enter", "outer_sync:exit"]

    sync_cleaned.clear()
    with pytest.raises(
        RuntimeError, match="coroutine raised StopIteration"
    ) as exc_si_req:
        client.get("/sync-stop-iter-req")
    assert isinstance(exc_si_req.value.__cause__, StopIteration)
    assert str(exc_si_req.value.__cause__) == "from-sync-req"
    assert sync_cleaned == ["enter", "exit"]

    sync_cleaned.clear()
    with pytest.raises(
        RuntimeError, match="coroutine raised StopIteration"
    ) as exc_si_fn:
        client.get("/sync-stop-iter-fn")
    assert isinstance(exc_si_fn.value.__cause__, StopIteration)
    assert str(exc_si_fn.value.__cause__) == "from-sync-fn"
    assert sync_cleaned == ["enter", "exit"]


# ===========================================================================
# S3 — Cancellation & Shielded Cleanup
# ===========================================================================


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_s3_external_cancel_during_endpoint_before_cleanup_and_during_cleanup(
    backend: Literal["asyncio", "trio"],
) -> None:
    async def _run() -> None:
        # --- Subtest A: cancel during endpoint ---
        app_ep = FastAPI()
        events_ep: list[str] = []
        in_endpoint = anyio.Event()
        never_ep = anyio.Event()
        cleanup_started_ep = anyio.Event()
        release_cleanup_ep = anyio.Event()

        async def async_dep_ep() -> AsyncIterator[str]:
            events_ep.append("async:enter")
            try:
                yield "a"
            finally:
                events_ep.append("async:cleanup_start")
                cleanup_started_ep.set()
                await release_cleanup_ep.wait()
                events_ep.append("async:cleanup_done")

        def sync_dep_ep() -> Iterator[str]:
            events_ep.append("sync:enter")
            try:
                yield "s"
            finally:
                events_ep.append("sync:cleanup_done")

        @app_ep.get("/hang")
        async def ep_hang(
            _a: Annotated[str, Depends(async_dep_ep)],
            _s: Annotated[str, Depends(sync_dep_ep)],
        ) -> dict[str, str]:
            events_ep.append("endpoint:enter")
            in_endpoint.set()
            await never_ep.wait()
            return {"ok": "never"}

        req_scope_ep = CancelScope()

        async def _call_ep() -> None:
            with req_scope_ep:
                await _run_direct_asgi_http(app_ep, _make_http_scope(path="/hang"))

        async with anyio.create_task_group() as tg:
            tg.start_soon(_call_ep)
            await in_endpoint.wait()
            await wait_all_tasks_blocked()
            req_scope_ep.cancel()
            await cleanup_started_ep.wait()
            await wait_all_tasks_blocked()
            # Shielded cleanup MUST still be awaiting release_cleanup_ep, not aborted
            assert "async:cleanup_done" not in events_ep
            release_cleanup_ep.set()

        assert req_scope_ep.cancelled_caught is True
        assert events_ep == [
            "async:enter",
            "sync:enter",
            "endpoint:enter",
            "sync:cleanup_done",
            "async:cleanup_start",
            "async:cleanup_done",
        ]

        # --- Subtest B: cancel before cleanup (while solving 2nd dep after 1st yield entered) ---
        app_mid = FastAPI()
        events_mid: list[str] = []
        in_second_dep = anyio.Event()
        never_mid = anyio.Event()
        cleanup_started_mid = anyio.Event()
        release_cleanup_mid = anyio.Event()

        async def first_yield_mid() -> AsyncIterator[str]:
            events_mid.append("y1:enter")
            try:
                yield "y1"
            finally:
                events_mid.append("y1:cleanup_start")
                cleanup_started_mid.set()
                await release_cleanup_mid.wait()
                events_mid.append("y1:cleanup_done")

        async def blocking_second_dep() -> str:
            events_mid.append("d2:enter")
            in_second_dep.set()
            await never_mid.wait()
            return "d2"

        @app_mid.get("/mid-cancel")
        async def ep_mid(
            _y1: Annotated[str, Depends(first_yield_mid)],
            _d2: Annotated[str, Depends(blocking_second_dep)],
        ) -> dict[str, str]:
            events_mid.append("endpoint_should_not_run")
            return {"ok": "never"}

        req_scope_mid = CancelScope()

        async def _call_mid() -> None:
            with req_scope_mid:
                await _run_direct_asgi_http(
                    app_mid, _make_http_scope(path="/mid-cancel")
                )

        async with anyio.create_task_group() as tg:
            tg.start_soon(_call_mid)
            await in_second_dep.wait()
            await wait_all_tasks_blocked()
            req_scope_mid.cancel()
            await cleanup_started_mid.wait()
            await wait_all_tasks_blocked()
            assert "y1:cleanup_done" not in events_mid
            release_cleanup_mid.set()

        assert req_scope_mid.cancelled_caught is True
        assert events_mid == [
            "y1:enter",
            "d2:enter",
            "y1:cleanup_start",
            "y1:cleanup_done",
        ]

        # --- Subtest C: cancel during async cleanup after normal endpoint return ---
        app_cln = FastAPI()
        events_cln: list[str] = []
        in_cleanup_cln = anyio.Event()
        release_cleanup_cln = anyio.Event()

        async def cleanup_dep() -> AsyncIterator[str]:
            events_cln.append("enter")
            try:
                yield "ok"
            finally:
                events_cln.append("cleanup:start")
                in_cleanup_cln.set()
                await release_cleanup_cln.wait()
                events_cln.append("cleanup:done")

        @app_cln.get("/cancel-in-cleanup")
        async def ep_cln(
            val: Annotated[str, Depends(cleanup_dep)],
        ) -> dict[str, str]:
            events_cln.append("endpoint")
            return {"val": val}

        req_scope_cln = CancelScope()

        async def _call_cln() -> None:
            with req_scope_cln:
                await _run_direct_asgi_http(
                    app_cln, _make_http_scope(path="/cancel-in-cleanup")
                )

        async with anyio.create_task_group() as tg:
            tg.start_soon(_call_cln)
            await in_cleanup_cln.wait()
            await wait_all_tasks_blocked()
            req_scope_cln.cancel()
            await wait_all_tasks_blocked()
            assert "cleanup:done" not in events_cln
            release_cleanup_cln.set()

        assert req_scope_cln.cancelled_caught is True
        assert events_cln == ["enter", "endpoint", "cleanup:start", "cleanup:done"]

    anyio.run(_run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_s3_case_a_unsuppressed_app_exception_with_concurrent_cancel_not_masked(
    backend: Literal["asyncio", "trio"],
) -> None:
    async def _run() -> None:
        # Case A (CRITICAL): unsuppressed app exception + concurrent outer CancelScope.cancel()
        # MUST propagate _CustomAppError, NOT cancellation!
        app = FastAPI()
        events: list[str] = []
        in_cleanup = anyio.Event()
        release_cleanup = anyio.Event()

        async def dep_unsuppressed() -> AsyncIterator[str]:
            events.append("enter")
            try:
                yield "res"
            finally:
                events.append("cleanup:start")
                in_cleanup.set()
                await release_cleanup.wait()
                events.append("cleanup:done")

        @app.get("/case-a")
        async def ep_case_a(
            _d: Annotated[str, Depends(dep_unsuppressed)],
        ) -> dict[str, str]:
            events.append("endpoint:raise")
            raise _CustomAppError("must-not-be-masked")

        outer_scope = CancelScope()
        caught: list[BaseException] = []

        async def _run_case_a() -> None:
            with outer_scope:
                try:
                    await _run_direct_asgi_http(app, _make_http_scope(path="/case-a"))
                except _CustomAppError as exc:
                    caught.append(exc)

        async with anyio.create_task_group() as tg:
            tg.start_soon(_run_case_a)
            await in_cleanup.wait()
            await wait_all_tasks_blocked()
            outer_scope.cancel()
            await wait_all_tasks_blocked()
            assert "cleanup:done" not in events
            release_cleanup.set()

        assert outer_scope.cancel_called is True
        assert outer_scope.cancelled_caught is False
        assert len(caught) == 1
        assert isinstance(caught[0], _CustomAppError)
        assert str(caught[0]) == "must-not-be-masked"
        assert events == ["enter", "endpoint:raise", "cleanup:start", "cleanup:done"]

        # Contrast Case B: suppressed app exception + concurrent outer CancelScope.cancel()
        # MUST deliver cancellation via checkpoint_if_cancelled() after cleanup finishes!
        app_sup = FastAPI()
        sup_events: list[str] = []
        sup_in_cleanup = anyio.Event()
        sup_release = anyio.Event()

        async def dep_suppressing() -> AsyncIterator[str]:
            sup_events.append("enter")
            try:
                yield "res"
            except _CustomAppError:
                sup_events.append("suppressed:start")
                sup_in_cleanup.set()
                await sup_release.wait()
                sup_events.append("suppressed:done")

        @app_sup.get("/case-b")
        async def ep_case_b(
            _d: Annotated[str, Depends(dep_suppressing)],
        ) -> dict[str, str]:
            sup_events.append("endpoint:raise")
            raise _CustomAppError("suppressed-error")

        sup_scope = CancelScope()

        async def _run_case_b() -> None:
            with sup_scope:
                await _run_direct_asgi_http(app_sup, _make_http_scope(path="/case-b"))

        async with anyio.create_task_group() as tg:
            tg.start_soon(_run_case_b)
            await sup_in_cleanup.wait()
            await wait_all_tasks_blocked()
            sup_scope.cancel()
            await wait_all_tasks_blocked()
            assert "suppressed:done" not in sup_events
            sup_release.set()

        assert sup_scope.cancelled_caught is True
        assert sup_events == [
            "enter",
            "endpoint:raise",
            "suppressed:start",
            "suppressed:done",
        ]

    anyio.run(_run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_s3_async_yield_inner_cancel_scope_and_task_group_lifo_and_contextvar(
    backend: Literal["asyncio", "trio"],
) -> None:
    ctx_var: ContextVar[str] = ContextVar("s3_ctx_var", default="root")

    async def _run() -> None:
        app = FastAPI()
        events: list[str] = []
        child_started = anyio.Event()
        allow_child_exit = anyio.Event()
        in_cancel_endpoint = anyio.Event()
        never_event = anyio.Event()

        async def outer_scope_dep() -> AsyncIterator[str]:
            enter_task = anyio.get_current_task()
            assert ctx_var.get() == "root"
            token = ctx_var.set("outer")
            events.append("outer:enter")
            try:
                with CancelScope():
                    yield "outer"
            finally:
                assert anyio.get_current_task() == enter_task
                assert ctx_var.get() == "outer"
                ctx_var.reset(token)
                events.append("outer:exit")

        async def inner_tg_dep(
            _outer: Annotated[str, Depends(outer_scope_dep)],
        ) -> AsyncIterator[str]:
            enter_task = anyio.get_current_task()
            assert ctx_var.get() == "outer"
            token = ctx_var.set("inner")
            events.append("inner:enter")

            async def _worker() -> None:
                events.append(f"worker:start({ctx_var.get()})")
                child_started.set()
                try:
                    await allow_child_exit.wait()
                finally:
                    events.append("worker:exit")

            try:
                async with anyio.create_task_group() as tg:
                    tg.start_soon(_worker)
                    await child_started.wait()
                    try:
                        yield "inner"
                    finally:
                        allow_child_exit.set()
            finally:
                assert anyio.get_current_task() == enter_task
                assert ctx_var.get() == "inner"
                ctx_var.reset(token)
                events.append("inner:exit")

        @app.get("/normal")
        async def ep_normal(
            val: Annotated[str, Depends(inner_tg_dep)],
        ) -> dict[str, str]:
            assert ctx_var.get() == "inner"
            events.append("endpoint:normal")
            return {"val": val, "ctx": ctx_var.get()}

        @app.get("/cancelled")
        async def ep_cancelled(
            _val: Annotated[str, Depends(inner_tg_dep)],
        ) -> dict[str, str]:
            assert ctx_var.get() == "inner"
            events.append("endpoint:cancelled")
            in_cancel_endpoint.set()
            await never_event.wait()
            return {"val": "never"}

        # 1) Normal path
        root_token = ctx_var.set("root")
        try:
            events.clear()
            status, _, body = await _run_direct_asgi_http(
                app, _make_http_scope(path="/normal")
            )
            assert status == 200
            assert json.loads(body) == {"val": "inner", "ctx": "inner"}
            assert ctx_var.get() == "root"
            assert events == [
                "outer:enter",
                "inner:enter",
                "worker:start(inner)",
                "endpoint:normal",
                "worker:exit",
                "inner:exit",
                "outer:exit",
            ]

            # 2) External cancellation path
            events.clear()
            child_started = anyio.Event()
            allow_child_exit = anyio.Event()
            in_cancel_endpoint = anyio.Event()
            cancel_scope = CancelScope()

            async def _run_cancelled() -> None:
                with cancel_scope:
                    await _run_direct_asgi_http(
                        app, _make_http_scope(path="/cancelled")
                    )

            async with anyio.create_task_group() as tg:
                tg.start_soon(_run_cancelled)
                await in_cancel_endpoint.wait()
                await wait_all_tasks_blocked()
                cancel_scope.cancel()

            assert cancel_scope.cancelled_caught is True
            assert ctx_var.get() == "root"
            assert events == [
                "outer:enter",
                "inner:enter",
                "worker:start(inner)",
                "endpoint:cancelled",
                "worker:exit",
                "inner:exit",
                "outer:exit",
            ]
        finally:
            ctx_var.reset(root_token)

    anyio.run(_run, backend=backend)


def test_s3_later_sibling_exception_and_validation_failure_cleanup_earlier_yields_lifo() -> (
    None
):
    app = FastAPI()
    events: list[str] = []

    async def y1() -> AsyncIterator[str]:
        events.append("enter:y1")
        try:
            yield "1"
        finally:
            await checkpoint()
            events.append("exit:y1")

    def y2() -> Iterator[str]:
        events.append("enter:y2")
        try:
            yield "2"
        finally:
            events.append("exit:y2")

    async def y3() -> AsyncIterator[str]:
        events.append("enter:y3")
        try:
            yield "3"
        finally:
            await checkpoint()
            events.append("exit:y3")

    def boom_http() -> str:
        events.append("boom:http")
        raise HTTPException(status_code=403, detail="denied")

    def boom_value() -> str:
        events.append("boom:value")
        raise ValueError("sibling-boom")

    def bad_param_dep(count: Annotated[int, Query()]) -> int:
        events.append("bad_param_should_not_run")
        return count

    @app.get("/later-http")
    async def ep_http(
        _1: Annotated[str, Depends(y1)],
        _2: Annotated[str, Depends(y2)],
        _3: Annotated[str, Depends(y3)],
        _b: Annotated[str, Depends(boom_http)],
    ) -> dict[str, str]:
        events.append("endpoint_should_not_run")
        return {"ok": "no"}

    @app.get("/later-value")
    async def ep_value(
        _1: Annotated[str, Depends(y1)],
        _2: Annotated[str, Depends(y2)],
        _3: Annotated[str, Depends(y3)],
        _b: Annotated[str, Depends(boom_value)],
    ) -> dict[str, str]:
        events.append("endpoint_should_not_run")
        return {"ok": "no"}

    @app.get("/later-422")
    async def ep_422(
        _1: Annotated[str, Depends(y1)],
        _2: Annotated[str, Depends(y2)],
        _3: Annotated[str, Depends(y3)],
        _p: Annotated[int, Depends(bad_param_dep)],
    ) -> dict[str, str]:
        events.append("endpoint_should_not_run")
        return {"ok": "no"}

    client = TestClient(app, raise_server_exceptions=True)

    events.clear()
    r1 = client.get("/later-http")
    assert r1.status_code == 403
    assert r1.json() == {"detail": "denied"}
    assert events == [
        "enter:y1",
        "enter:y2",
        "enter:y3",
        "boom:http",
        "exit:y3",
        "exit:y2",
        "exit:y1",
    ]

    events.clear()
    with pytest.raises(ValueError, match="sibling-boom"):
        client.get("/later-value")
    assert events == [
        "enter:y1",
        "enter:y2",
        "enter:y3",
        "boom:value",
        "exit:y3",
        "exit:y2",
        "exit:y1",
    ]

    events.clear()
    r3 = client.get("/later-422?count=not-int")
    assert r3.status_code == 422
    assert events == [
        "enter:y1",
        "enter:y2",
        "enter:y3",
        "exit:y3",
        "exit:y2",
        "exit:y1",
    ]


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_s3_nested_function_and_request_yields_case_a_parity(
    backend: Literal["asyncio", "trio"],
) -> None:
    async def _run() -> None:
        app = FastAPI()
        events: list[str] = []
        in_inner_cleanup = anyio.Event()
        release_inner = anyio.Event()
        in_outer_cleanup = anyio.Event()
        release_outer = anyio.Event()

        async def outer_req_dep() -> AsyncIterator[str]:
            events.append("outer_req:enter")
            try:
                yield "outer"
            finally:
                events.append("outer_req:cleanup_start")
                in_outer_cleanup.set()
                await release_outer.wait()
                events.append("outer_req:cleanup_done")

        def sync_req_sibling() -> Iterator[str]:
            events.append("sync_req:enter")
            try:
                yield "sync"
            finally:
                events.append("sync_req:cleanup_done")

        async def inner_func_dep(
            _outer: Annotated[str, Depends(outer_req_dep, scope="request")],
        ) -> AsyncIterator[str]:
            events.append("inner_func:enter")
            try:
                yield "inner"
            finally:
                events.append("inner_func:cleanup_start")
                in_inner_cleanup.set()
                await release_inner.wait()
                events.append("inner_func:cleanup_done")

        @app.get("/nested-case-a")
        async def ep_nested(
            _s: Annotated[str, Depends(sync_req_sibling, scope="request")],
            _i: Annotated[str, Depends(inner_func_dep, scope="function")],
        ) -> dict[str, str]:
            events.append("endpoint:raise")
            raise _CustomAppError("nested-case-a-unmasked")

        outer_scope = CancelScope()
        caught: list[BaseException] = []

        async def _call() -> None:
            with outer_scope:
                try:
                    await _run_direct_asgi_http(
                        app, _make_http_scope(path="/nested-case-a")
                    )
                except _CustomAppError as exc:
                    caught.append(exc)

        async with anyio.create_task_group() as tg:
            tg.start_soon(_call)
            await in_inner_cleanup.wait()
            await wait_all_tasks_blocked()
            outer_scope.cancel()
            await wait_all_tasks_blocked()
            assert "inner_func:cleanup_done" not in events
            release_inner.set()
            await in_outer_cleanup.wait()
            await wait_all_tasks_blocked()
            assert "outer_req:cleanup_done" not in events
            release_outer.set()

        assert outer_scope.cancel_called is True
        assert outer_scope.cancelled_caught is False
        assert len(caught) == 1
        assert str(caught[0]) == "nested-case-a-unmasked"
        assert events == [
            "sync_req:enter",
            "outer_req:enter",
            "inner_func:enter",
            "endpoint:raise",
            "inner_func:cleanup_start",
            "inner_func:cleanup_done",
            "outer_req:cleanup_start",
            "outer_req:cleanup_done",
            "sync_req:cleanup_done",
        ]

    anyio.run(_run, backend=backend)


def test_s3_raw_asyncio_task_cancel_during_endpoint_and_during_async_yield_cleanup() -> (
    None
):
    async def _run() -> None:
        # Subtest A: raw asyncio.Task.cancel() while endpoint is suspended ->
        # both outer and inner async yield finally blocks complete async cleanup in LIFO
        app_ep = FastAPI()
        events_ep: list[str] = []
        in_endpoint = asyncio.Event()
        never_ep = asyncio.Event()
        cleanup_started = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def outer_ep() -> AsyncIterator[str]:
            events_ep.append("outer:enter")
            try:
                yield "o"
            finally:
                events_ep.append("outer:cleanup_start")
                await checkpoint()
                events_ep.append("outer:cleanup_done")

        async def inner_ep(
            _o: Annotated[str, Depends(outer_ep)],
        ) -> AsyncIterator[str]:
            events_ep.append("inner:enter")
            try:
                yield "i"
            finally:
                events_ep.append("inner:cleanup_start")
                cleanup_started.set()
                await release_cleanup.wait()
                events_ep.append("inner:cleanup_done")

        @app_ep.get("/raw-ep")
        async def ep_raw_a(
            _i: Annotated[str, Depends(inner_ep)],
        ) -> dict[str, str]:
            events_ep.append("endpoint:enter")
            in_endpoint.set()
            await never_ep.wait()
            return {"ok": "never"}

        task_ep = asyncio.create_task(
            _run_direct_asgi_http(app_ep, _make_http_scope(path="/raw-ep"))
        )
        await in_endpoint.wait()
        await wait_all_tasks_blocked()
        task_ep.cancel()
        await cleanup_started.wait()
        await wait_all_tasks_blocked()
        assert "inner:cleanup_done" not in events_ep
        release_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await task_ep
        assert events_ep == [
            "outer:enter",
            "inner:enter",
            "endpoint:enter",
            "inner:cleanup_start",
            "inner:cleanup_done",
            "outer:cleanup_start",
            "outer:cleanup_done",
        ]

        # Subtest B: raw asyncio.Task.cancel() while inner async yield is ALREADY
        # awaiting inside finally -> inner cleanup receives CancelledError (no hang),
        # shield flag restores cleanly, outer yield still runs async cleanup LIFO
        app_cln = FastAPI()
        events_cln: list[str] = []
        in_inner_cleanup = asyncio.Event()
        never_cln = asyncio.Event()

        async def outer_cln() -> AsyncIterator[str]:
            events_cln.append("outer:enter")
            try:
                yield "o"
            finally:
                events_cln.append("outer:cleanup_start")
                await checkpoint()
                events_cln.append("outer:cleanup_done")

        async def inner_cln(
            _o: Annotated[str, Depends(outer_cln)],
        ) -> AsyncIterator[str]:
            events_cln.append("inner:enter")
            try:
                yield "i"
            finally:
                events_cln.append("inner:cleanup_start")
                in_inner_cleanup.set()
                try:
                    await never_cln.wait()
                except asyncio.CancelledError:
                    events_cln.append("inner:cleanup_cancelled")
                    raise

        @app_cln.get("/raw-cln")
        async def ep_raw_b(
            _i: Annotated[str, Depends(inner_cln)],
        ) -> dict[str, str]:
            events_cln.append("endpoint")
            return {"ok": "yes"}

        task_cln = asyncio.create_task(
            _run_direct_asgi_http(app_cln, _make_http_scope(path="/raw-cln"))
        )
        await in_inner_cleanup.wait()
        await wait_all_tasks_blocked()
        task_cln.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_cln
        assert events_cln == [
            "outer:enter",
            "inner:enter",
            "endpoint",
            "inner:cleanup_start",
            "inner:cleanup_cancelled",
            "outer:cleanup_start",
            "outer:cleanup_done",
        ]

        # Subtest C: raw asyncio.Task.cancel() while scope="function" inner async yield
        # is awaiting inside finally -> shared cleanup_scope shield restores cleanly so
        # outer scope="request" async yield STILL runs async cleanup LIFO
        app_mix = FastAPI()
        events_mix: list[str] = []
        in_fn_cleanup = asyncio.Event()
        never_mix = asyncio.Event()

        async def outer_req_mix() -> AsyncIterator[str]:
            events_mix.append("req:enter")
            try:
                yield "r"
            finally:
                events_mix.append("req:cleanup_start")
                await checkpoint()
                events_mix.append("req:cleanup_done")

        async def inner_fn_mix(
            _r: Annotated[str, Depends(outer_req_mix, scope="request")],
        ) -> AsyncIterator[str]:
            events_mix.append("fn:enter")
            try:
                yield "f"
            finally:
                events_mix.append("fn:cleanup_start")
                in_fn_cleanup.set()
                try:
                    await never_mix.wait()
                except asyncio.CancelledError:
                    events_mix.append("fn:cleanup_cancelled")
                    raise

        @app_mix.get("/raw-mixed-scope")
        async def ep_raw_c(
            _f: Annotated[str, Depends(inner_fn_mix, scope="function")],
        ) -> dict[str, str]:
            events_mix.append("endpoint")
            return {"ok": "yes"}

        task_mix = asyncio.create_task(
            _run_direct_asgi_http(app_mix, _make_http_scope(path="/raw-mixed-scope"))
        )
        await in_fn_cleanup.wait()
        await wait_all_tasks_blocked()
        task_mix.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_mix
        assert events_mix == [
            "req:enter",
            "fn:enter",
            "endpoint",
            "fn:cleanup_start",
            "fn:cleanup_cancelled",
            "req:cleanup_start",
            "req:cleanup_done",
        ]

    anyio.run(_run, backend="asyncio")


def test_s3_asynccontextmanager_and_shielded_exit_monkeypatch_compatibility(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shielded_calls: list[Any] = []
    post_warmup_shielded_calls: list[Any] = []
    models_acm_calls: list[Any] = []
    utils_acm_calls: list[Any] = []

    orig_shielded = dep_utils._asynccontextmanager_with_shielded_exit
    orig_models_acm = dep_models.asynccontextmanager
    orig_utils_acm = dep_utils.asynccontextmanager

    def wrapped_shielded(
        cm: AbstractAsyncContextManager[Any], cleanup_scope: CancelScope
    ) -> AbstractAsyncContextManager[Any]:
        shielded_calls.append(cleanup_scope)
        return orig_shielded(cm, cleanup_scope)

    def wrapped_post_warmup_shielded(
        cm: AbstractAsyncContextManager[Any], cleanup_scope: CancelScope
    ) -> AbstractAsyncContextManager[Any]:
        post_warmup_shielded_calls.append(cleanup_scope)
        return orig_shielded(cm, cleanup_scope)

    def wrapped_models_acm(func: Callable[..., Any]) -> Callable[..., Any]:
        models_acm_calls.append(func)
        return orig_models_acm(func)

    def wrapped_utils_acm(func: Callable[..., Any]) -> Callable[..., Any]:
        utils_acm_calls.append(func)
        return orig_utils_acm(func)

    app = FastAPI()
    lifecycle: list[str] = []

    async def mp_yield_dep() -> AsyncIterator[str]:
        lifecycle.append("enter")
        try:
            yield "mp-val"
        finally:
            await checkpoint()
            lifecycle.append("exit")

    async def mp_fn_yield_dep() -> AsyncIterator[str]:
        lifecycle.append("fn:enter")
        try:
            yield "mp-fn-val"
        finally:
            await checkpoint()
            lifecycle.append("fn:exit")

    @app.get("/mp-yield")
    async def ep_mp(val: Annotated[str, Depends(mp_yield_dep)]) -> dict[str, str]:
        return {"val": val}

    @app.get("/mp-fn-yield")
    async def ep_mp_fn(
        val: Annotated[str, Depends(mp_fn_yield_dep, scope="function")],
    ) -> dict[str, str]:
        return {"val": val}

    # Monkeypatch AFTER route registration / before first request
    monkeypatch.setattr(
        dep_utils, "_asynccontextmanager_with_shielded_exit", wrapped_shielded
    )
    monkeypatch.setattr(dep_models, "asynccontextmanager", wrapped_models_acm)
    monkeypatch.setattr(dep_utils, "asynccontextmanager", wrapped_utils_acm)

    client = TestClient(app)

    # Cold + warm requests: _asynccontextmanager_with_shielded_exit invoked each request,
    # dep_models.asynccontextmanager invoked when building runtime cache cm_factory
    r1 = client.get("/mp-yield")
    r2 = client.get("/mp-yield")
    r3 = client.get("/mp-fn-yield")
    assert r1.status_code == 200 and r1.json() == {"val": "mp-val"}
    assert r2.status_code == 200 and r2.json() == {"val": "mp-val"}
    assert r3.status_code == 200 and r3.json() == {"val": "mp-fn-val"}
    assert lifecycle == ["enter", "exit", "enter", "exit", "fn:enter", "fn:exit"]
    assert len(shielded_calls) == 3
    assert models_acm_calls == [mp_yield_dep, mp_fn_yield_dep]

    # Post-warmup monkeypatch of dep_utils._asynccontextmanager_with_shielded_exit MUST
    # take effect immediately on already-warmed request- and function-scoped routes
    monkeypatch.setattr(
        dep_utils,
        "_asynccontextmanager_with_shielded_exit",
        wrapped_post_warmup_shielded,
    )
    r4 = client.get("/mp-yield")
    r5 = client.get("/mp-fn-yield")
    assert r4.status_code == 200 and r4.json() == {"val": "mp-val"}
    assert r5.status_code == 200 and r5.json() == {"val": "mp-fn-val"}
    assert len(shielded_calls) == 3
    assert len(post_warmup_shielded_calls) == 2

    # Direct _solve_generator(..., _runtime_cache=None) invokes dep_utils.asynccontextmanager
    # AND current dep_utils._asynccontextmanager_with_shielded_exit
    dep_direct = Dependant(call=mp_yield_dep, path="/mp-yield")

    async def _run_direct() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/mp-yield", request_stack=req_stack, function_stack=fn_stack
            )
            val = await _solve_generator(
                dependant=dep_direct,
                stack=req_stack,
                sub_values={},
                request=req,
                _runtime_cache=None,
            )
            assert val == "mp-val"

    anyio.run(_run_direct, backend="asyncio")
    assert utils_acm_calls == [mp_yield_dep]
    assert len(post_warmup_shielded_calls) == 3


# ===========================================================================
# S4 — Mid-Request dependency_overrides Handoff (Callables AND Validators)
# ===========================================================================


def test_s4_empty_to_nonempty_override_flat_and_diamond_no_rerun_of_completed_deps() -> (
    None
):
    # --- Flat DAG: {} -> {leaf: fake} after yield dep already entered ---
    app_flat = FastAPI()
    flat_events: list[str] = []

    async def flat_yield() -> AsyncIterator[str]:
        flat_events.append("yield:enter")
        try:
            yield "y-val"
        finally:
            flat_events.append("yield:exit")

    def flat_orig_leaf() -> str:
        flat_events.append("orig_leaf")
        return "orig"

    def flat_fake_leaf() -> str:
        flat_events.append("fake_leaf")
        return "fake"

    def flat_mutator() -> str:
        flat_events.append("mutator")
        app_flat.dependency_overrides[flat_orig_leaf] = flat_fake_leaf
        return "mutated"

    @app_flat.get("/flat")
    async def ep_flat(
        y1: Annotated[str, Depends(flat_yield)],
        _m: Annotated[str, Depends(flat_mutator)],
        y2: Annotated[str, Depends(flat_yield)],
        leaf: Annotated[str, Depends(flat_orig_leaf)],
    ) -> dict[str, str]:
        return {"y1": y1, "y2": y2, "leaf": leaf}

    try:
        r_flat = TestClient(app_flat).get("/flat")
        assert r_flat.status_code == 200
        assert r_flat.json() == {"y1": "y-val", "y2": "y-val", "leaf": "fake"}
        assert flat_events == [
            "yield:enter",
            "mutator",
            "fake_leaf",
            "yield:exit",
        ]
    finally:
        app_flat.dependency_overrides.clear()

    # --- Diamond DAG Case A: shared yield entered in left, mutator sets override, right uses both ---
    app_dia_a = FastAPI()
    dia_a_events: list[str] = []

    async def shared_yield() -> AsyncIterator[str]:
        dia_a_events.append("shared_yield:enter")
        try:
            yield "sy"
        finally:
            dia_a_events.append("shared_yield:exit")

    def dia_target() -> str:
        dia_a_events.append("dia_target_orig")
        return "orig"

    def dia_fake() -> str:
        dia_a_events.append("dia_fake")
        return "fake"

    def dia_left(sy: Annotated[str, Depends(shared_yield)]) -> str:
        dia_a_events.append("left")
        app_dia_a.dependency_overrides[dia_target] = dia_fake
        return f"L:{sy}"

    def dia_right(
        sy: Annotated[str, Depends(shared_yield)],
        t: Annotated[str, Depends(dia_target)],
    ) -> str:
        dia_a_events.append("right")
        return f"R:{sy}:{t}"

    @app_dia_a.get("/diamond-a")
    async def ep_dia_a(
        left: Annotated[str, Depends(dia_left)],
        right: Annotated[str, Depends(dia_right)],
    ) -> dict[str, str]:
        return {"left": left, "right": right}

    try:
        r_a = TestClient(app_dia_a).get("/diamond-a")
        assert r_a.status_code == 200
        assert r_a.json() == {"left": "L:sy", "right": "R:sy:fake"}
        assert dia_a_events == [
            "shared_yield:enter",
            "left",
            "dia_fake",
            "right",
            "shared_yield:exit",
        ]
    finally:
        app_dia_a.dependency_overrides.clear()

    # --- Diamond DAG Case B: parent(yield, leaf) runs before mutator; p2 recurses into override sub-dep
    # without re-running already-completed yield, leaf, or parent ---
    app_dia_b = FastAPI()
    dia_b_events: list[str] = []

    async def b_yield() -> AsyncIterator[str]:
        dia_b_events.append("b_yield:enter")
        try:
            yield "by"
        finally:
            dia_b_events.append("b_yield:exit")

    def b_leaf() -> str:
        dia_b_events.append("b_leaf")
        return "orig-leaf"

    def b_parent(
        y: Annotated[str, Depends(b_yield)],
        v: Annotated[str, Depends(b_leaf)],
    ) -> str:
        dia_b_events.append("b_parent")
        return f"P:{y}:{v}"

    def b_ovr_sub() -> str:
        dia_b_events.append("b_ovr_sub")
        return "sub"

    def b_ovr_leaf(_s: Annotated[str, Depends(b_ovr_sub)]) -> str:
        dia_b_events.append("b_ovr_leaf_should_not_rerun_cached_key")
        return "ovr"

    def b_mutator() -> str:
        dia_b_events.append("b_mutator")
        app_dia_b.dependency_overrides[b_leaf] = b_ovr_leaf
        return "mut"

    @app_dia_b.get("/diamond-b")
    async def ep_dia_b(
        p1: Annotated[str, Depends(b_parent)],
        _m: Annotated[str, Depends(b_mutator)],
        p2: Annotated[str, Depends(b_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    try:
        r_b = TestClient(app_dia_b).get("/diamond-b")
        assert r_b.status_code == 200
        assert r_b.json() == {"p1": "P:by:orig-leaf", "p2": "P:by:orig-leaf"}
        assert dia_b_events.count("b_yield:enter") == 1
        assert dia_b_events.count("b_yield:exit") == 1
        assert dia_b_events.count("b_leaf") == 1
        assert dia_b_events.count("b_parent") == 1
        assert "b_ovr_sub" in dia_b_events
        assert "b_ovr_leaf_should_not_rerun_cached_key" not in dia_b_events
    finally:
        app_dia_b.dependency_overrides.clear()


def test_s4_empty_to_nonempty_to_clear_inside_parent_prevents_sibling_short_circuit() -> (
    None
):
    app = FastAPI()
    events: list[str] = []

    def real_leaf_sub() -> str:
        events.append("real_leaf_sub")
        return "sub"

    def real_leaf(s: Annotated[str, Depends(real_leaf_sub)]) -> str:
        events.append("real_leaf")
        return f"real:{s}"

    def fake_leaf() -> str:
        events.append("fake_leaf")
        return "fake"

    def install_ovr() -> str:
        events.append("install_ovr")
        app.dependency_overrides[real_leaf] = fake_leaf
        return "installed"

    def clear_ovr() -> str:
        events.append("clear_ovr")
        app.dependency_overrides.clear()
        return "cleared"

    def after_clear() -> str:
        events.append("after_clear")
        return "after"

    def flat_parent(
        _1: Annotated[str, Depends(install_ovr)],
        v: Annotated[str, Depends(real_leaf)],
        _3: Annotated[str, Depends(clear_ovr)],
        _4: Annotated[str, Depends(after_clear)],
    ) -> str:
        events.append("flat_parent")
        return f"fp:{v}"

    def nested_inner(
        _1: Annotated[str, Depends(install_ovr)],
        v: Annotated[str, Depends(real_leaf)],
        _3: Annotated[str, Depends(clear_ovr)],
    ) -> str:
        events.append("nested_inner")
        return f"ni:{v}"

    def nested_outer(
        inner_v: Annotated[str, Depends(nested_inner)],
        _4: Annotated[str, Depends(after_clear)],
    ) -> str:
        events.append("nested_outer")
        return f"no:{inner_v}"

    @app.get("/clear-flat")
    def ep_clear_flat(
        p1: Annotated[str, Depends(flat_parent)],
        p2: Annotated[str, Depends(flat_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    @app.get("/clear-nested")
    def ep_clear_nested(
        o1: Annotated[str, Depends(nested_outer)],
        o2: Annotated[str, Depends(nested_outer)],
    ) -> dict[str, str]:
        return {"o1": o1, "o2": o2}

    client = TestClient(app)
    try:
        events.clear()
        r1 = client.get("/clear-flat")
        assert r1.status_code == 200
        assert r1.json() == {"p1": "fp:fake", "p2": "fp:fake"}
        assert "fake_leaf" in events
        assert "real_leaf_sub" in events
        assert events.count("flat_parent") == 1

        events.clear()
        r2 = client.get("/clear-nested")
        assert r2.status_code == 200
        assert r2.json() == {"o1": "no:ni:fake", "o2": "no:ni:fake"}
        assert "fake_leaf" in events
        assert "real_leaf_sub" in events
        assert events.count("nested_outer") == 1
    finally:
        app.dependency_overrides.clear()


@pytest.mark.parametrize("start_with_dummy_override", [False, True])
def test_s4_query_and_body_before_validator_mutating_overrides_200_and_422(
    start_with_dummy_override: bool,
) -> None:
    # --- Part 1: Query BeforeValidator mutating overrides (200 and 422) ---
    app_q = FastAPI()
    q_events: list[str] = []

    def q_leaf() -> str:
        q_events.append("q_orig_leaf")
        return "orig"

    def q_parent(v: Annotated[str, Depends(q_leaf)]) -> str:
        return f"p:{v}"

    def q_ovr_sub() -> str:
        q_events.append("q_ovr_sub")
        return "sub"

    def q_ovr_leaf(s: Annotated[str, Depends(q_ovr_sub)]) -> str:
        return f"ovr:{s}"

    def q_validator_mutate(raw: Any) -> Any:
        q_events.append("q_validator")
        app_q.dependency_overrides[q_leaf] = q_ovr_leaf
        return raw

    def q_validated_dep(
        num: Annotated[int, BeforeValidator(q_validator_mutate), Query()],
    ) -> int:
        q_events.append(f"q_validated_dep:{num}")
        return num

    def q_dummy() -> str:
        return "dummy"

    @app_q.get("/q-val")
    def ep_q_val(
        p1: Annotated[str, Depends(q_parent)],
        p2: Annotated[str, Depends(q_parent)],
        n: Annotated[int, Depends(q_validated_dep)],
        p3: Annotated[str, Depends(q_parent)],
        _d: Annotated[str, Depends(q_dummy)],
    ) -> dict[str, Any]:
        return {"p1": p1, "p2": p2, "p3": p3, "n": n}

    client_q = TestClient(app_q)

    # Query validator succeeding (200)
    q_events.clear()
    app_q.dependency_overrides.clear()
    if start_with_dummy_override:
        app_q.dependency_overrides[q_dummy] = lambda: "mock"
    try:
        r_q_ok = client_q.get("/q-val?num=7")
        assert r_q_ok.status_code == 200
        assert r_q_ok.json() == {"p1": "p:orig", "p2": "p:orig", "p3": "p:orig", "n": 7}
        assert "q_validator" in q_events
        assert "q_validated_dep:7" in q_events
        assert "q_ovr_sub" in q_events
    finally:
        app_q.dependency_overrides.clear()

    # Query validator failing (422)
    q_events.clear()
    if start_with_dummy_override:
        app_q.dependency_overrides[q_dummy] = lambda: "mock"
    try:
        r_q_fail = client_q.get("/q-val?num=not-an-int")
        assert r_q_fail.status_code == 422
        assert "q_validator" in q_events
        assert "q_ovr_sub" in q_events
        assert not any(ev.startswith("q_validated_dep:") for ev in q_events)
    finally:
        app_q.dependency_overrides.clear()

    # --- Part 2: Body BeforeValidator mutating overrides (200 and 422) ---
    app_b = FastAPI()
    b_events: list[str] = []

    def b_leaf() -> str:
        b_events.append("b_orig_leaf")
        return "orig"

    def b_parent(v: Annotated[str, Depends(b_leaf)]) -> str:
        return f"p:{v}"

    def b_ovr_sub() -> str:
        b_events.append("b_ovr_sub")
        return "sub"

    def b_ovr_leaf(s: Annotated[str, Depends(b_ovr_sub)]) -> str:
        return f"ovr:{s}"

    def b_validator_mutate(raw: Any) -> Any:
        b_events.append("b_validator")
        app_b.dependency_overrides[b_leaf] = b_ovr_leaf
        return raw

    class MutatingBody(BaseModel):
        count: Annotated[int, BeforeValidator(b_validator_mutate)]

    def b_validated_dep(payload: MutatingBody) -> int:
        b_events.append(f"b_validated_dep:{payload.count}")
        return payload.count

    def b_dummy() -> str:
        return "dummy"

    @app_b.post("/b-val")
    def ep_b_val(
        p1: Annotated[str, Depends(b_parent)],
        p2: Annotated[str, Depends(b_parent)],
        n: Annotated[int, Depends(b_validated_dep)],
        p3: Annotated[str, Depends(b_parent)],
        _d: Annotated[str, Depends(b_dummy)],
    ) -> dict[str, Any]:
        return {"p1": p1, "p2": p2, "p3": p3, "n": n}

    client_b = TestClient(app_b)

    # Body validator succeeding (200)
    b_events.clear()
    app_b.dependency_overrides.clear()
    if start_with_dummy_override:
        app_b.dependency_overrides[b_dummy] = lambda: "mock"
    try:
        r_b_ok = client_b.post("/b-val", json={"count": 9})
        assert r_b_ok.status_code == 200
        assert r_b_ok.json() == {"p1": "p:orig", "p2": "p:orig", "p3": "p:orig", "n": 9}
        assert "b_validator" in b_events
        assert "b_validated_dep:9" in b_events
        assert "b_ovr_sub" in b_events
    finally:
        app_b.dependency_overrides.clear()

    # Body validator failing (422)
    b_events.clear()
    if start_with_dummy_override:
        app_b.dependency_overrides[b_dummy] = lambda: "mock"
    try:
        r_b_fail = client_b.post("/b-val", json={"count": "not-an-int"})
        assert r_b_fail.status_code == 422
        assert "b_validator" in b_events
        assert "b_ovr_sub" in b_events
        assert not any(ev.startswith("b_validated_dep:") for ev in b_events)
    finally:
        app_b.dependency_overrides.clear()


def test_s4_mid_request_override_introducing_cycle_raises_fastapi_error() -> None:
    # 1) Indirect cycle A -> B -> C with mid-request overrides[C] = A
    app_ind = FastAPI()

    def dep_c() -> str:
        return "C"

    def dep_b(c: Annotated[str, Depends(dep_c)]) -> str:
        return f"B({c})"

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        return f"A({b})"

    def install_cycle() -> str:
        app_ind.dependency_overrides[dep_c] = dep_a
        return "installed"

    @app_ind.get("/cycle-indirect")
    def ep_ind(
        _i: Annotated[str, Depends(install_cycle)],
        a: Annotated[str, Depends(dep_a)],
    ) -> dict[str, str]:
        return {"a": a}

    try:
        with pytest.raises(FastAPIError, match="Circular dependency detected:"):
            TestClient(app_ind, raise_server_exceptions=True).get("/cycle-indirect")
    finally:
        app_ind.dependency_overrides.clear()

    # 2) Self-override wrapper cycle installed mid-request
    app_self = FastAPI()

    def dep_node() -> str:
        return "node"

    def wrapper_node(n: Annotated[str, Depends(dep_node)]) -> str:
        return f"wrap({n})"

    def install_self_cycle() -> str:
        app_self.dependency_overrides[dep_node] = wrapper_node
        return "installed"

    @app_self.get("/cycle-self")
    def ep_self(
        _i: Annotated[str, Depends(install_self_cycle)],
        n: Annotated[str, Depends(dep_node)],
    ) -> dict[str, str]:
        return {"n": n}

    try:
        with pytest.raises(FastAPIError, match="Circular dependency detected:"):
            TestClient(app_self, raise_server_exceptions=True).get("/cycle-self")
    finally:
        app_self.dependency_overrides.clear()


def test_s4_static_overrides_mapping_proxy_and_preseeded_dependency_cache() -> None:
    # 1) Static overrides on diamond DAG
    app = FastAPI()
    calls: dict[str, int] = {"orig": 0, "fake": 0}

    def leaf() -> str:
        calls["orig"] += 1
        return "orig"

    def fake_leaf() -> str:
        calls["fake"] += 1
        return "fake"

    def left(v: Annotated[str, Depends(leaf)]) -> str:
        return f"L:{v}"

    def right(v: Annotated[str, Depends(leaf)]) -> str:
        return f"R:{v}"

    @app.get("/static-dia")
    def ep_static(
        a: Annotated[str, Depends(left)],
        b: Annotated[str, Depends(right)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    app.dependency_overrides[leaf] = fake_leaf
    try:
        r = TestClient(app).get("/static-dia")
        assert r.status_code == 200
        assert r.json() == {"a": "L:fake", "b": "R:fake"}
        assert calls == {"orig": 0, "fake": 1}
    finally:
        app.dependency_overrides.clear()

    # 2) Direct solve_dependencies with MappingProxyType read-only overrides + pre-seeded cache
    def dep_one() -> str:
        raise AssertionError("dep_one must not execute when overridden or pre-seeded")

    def dep_none() -> str | None:
        raise AssertionError("dep_none must not execute when pre-seeded with None")

    def dep_override() -> str:
        return "from-proxy-override"

    def direct_ep(
        v1: Annotated[str, Depends(dep_one)],
        v2: Annotated[str | None, Depends(dep_none)],
    ) -> dict[str, Any]:
        return {"v1": v1, "v2": v2}

    dependant = get_dependant(path="/direct", call=direct_ep)

    async def _run() -> None:
        # 2a) MappingProxyType overrides
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/direct", request_stack=req_stack, function_stack=fn_stack
            )
            proxy_provider = _OverridesProvider(
                MappingProxyType({dep_one: dep_override, dep_none: lambda: None})
            )
            solved_proxy = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=proxy_provider,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_proxy.errors == []
            assert solved_proxy.values == {
                "v1": "from-proxy-override",
                "v2": None,
            }

        # 2b) Pre-seeded dependency_cache (including explicit None entry)
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/direct", request_stack=req_stack, function_stack=fn_stack
            )
            preseeded: dict[Any, Any] = {
                (dep_one, (), ""): "preseeded-v1",
                (dep_none, (), ""): None,
            }
            solved_pre = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_cache=preseeded,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_pre.errors == []
            assert solved_pre.values == {"v1": "preseeded-v1", "v2": None}
            assert solved_pre.dependency_cache is preseeded

    anyio.run(_run, backend="asyncio")


def test_s4_mid_request_full_dict_rebind_flat_and_diamond() -> None:
    # --- 1) Empty {} -> {target: fake} full-dict rebind (flat & diamond) ---
    app_e2n = FastAPI()
    e2n_events: list[str] = []

    async def e2n_yield() -> AsyncIterator[str]:
        e2n_events.append("yield:enter")
        try:
            yield "yv"
        finally:
            e2n_events.append("yield:exit")

    def e2n_target() -> str:
        e2n_events.append("orig_target")
        return "orig"

    def e2n_fake() -> str:
        e2n_events.append("fake_target")
        return "fake"

    def e2n_rebind() -> str:
        e2n_events.append("rebind")
        app_e2n.dependency_overrides = {e2n_target: e2n_fake}
        return "rebound"

    def e2n_left(y: Annotated[str, Depends(e2n_yield)]) -> str:
        e2n_events.append("left")
        app_e2n.dependency_overrides = {e2n_target: e2n_fake}
        return f"L:{y}"

    def e2n_right(
        y: Annotated[str, Depends(e2n_yield)],
        t: Annotated[str, Depends(e2n_target)],
    ) -> str:
        e2n_events.append("right")
        return f"R:{y}:{t}"

    @app_e2n.get("/flat")
    async def ep_e2n_flat(
        y1: Annotated[str, Depends(e2n_yield)],
        _r: Annotated[str, Depends(e2n_rebind)],
        y2: Annotated[str, Depends(e2n_yield)],
        t: Annotated[str, Depends(e2n_target)],
    ) -> dict[str, str]:
        return {"y1": y1, "y2": y2, "t": t}

    @app_e2n.get("/diamond")
    async def ep_e2n_dia(
        left: Annotated[str, Depends(e2n_left)],
        right: Annotated[str, Depends(e2n_right)],
    ) -> dict[str, str]:
        return {"left": left, "right": right}

    client_e2n = TestClient(app_e2n)
    try:
        e2n_events.clear()
        app_e2n.dependency_overrides = {}
        r_ef = client_e2n.get("/flat")
        assert r_ef.status_code == 200
        assert r_ef.json() == {"y1": "yv", "y2": "yv", "t": "fake"}
        assert e2n_events == ["yield:enter", "rebind", "fake_target", "yield:exit"]

        e2n_events.clear()
        app_e2n.dependency_overrides = {}
        r_ed = client_e2n.get("/diamond")
        assert r_ed.status_code == 200
        assert r_ed.json() == {"left": "L:yv", "right": "R:yv:fake"}
        assert e2n_events == [
            "yield:enter",
            "left",
            "fake_target",
            "right",
            "yield:exit",
        ]
    finally:
        app_e2n.dependency_overrides = {}

    # --- 2) Non-empty -> replaced dict full-dict rebind (flat & diamond) ---
    app_rep = FastAPI()
    rep_events: list[str] = []

    async def rep_yield() -> AsyncIterator[str]:
        rep_events.append("yield:enter")
        try:
            yield "ry"
        finally:
            rep_events.append("yield:exit")

    def rep_d1() -> str:
        rep_events.append("orig_d1")
        return "orig1"

    def rep_d2() -> str:
        rep_events.append("orig_d2")
        return "orig2"

    def rep_sub_a() -> str:
        rep_events.append("sub_a")
        return "sa"

    def rep_fake_a(s: Annotated[str, Depends(rep_sub_a)]) -> str:
        rep_events.append("fake_a")
        return f"fa:{s}"

    def rep_sub_b() -> str:
        rep_events.append("sub_b")
        return "sb"

    def rep_fake_b(s: Annotated[str, Depends(rep_sub_b)]) -> str:
        rep_events.append("fake_b")
        return f"fb:{s}"

    def rep_parent(
        y: Annotated[str, Depends(rep_yield)],
        d1: Annotated[str, Depends(rep_d1)],
    ) -> str:
        rep_events.append("parent")
        return f"P:{y}:{d1}"

    def rep_rebind_flat() -> str:
        rep_events.append("rebind_flat")
        app_rep.dependency_overrides = {rep_d1: rep_fake_a, rep_d2: rep_fake_b}
        return "ok"

    def rep_rebind_dia() -> str:
        rep_events.append("rebind_dia")
        app_rep.dependency_overrides = {rep_d1: rep_fake_b}
        return "ok"

    @app_rep.get("/flat")
    async def ep_rep_flat(
        y1: Annotated[str, Depends(rep_yield)],
        v1: Annotated[str, Depends(rep_d1)],
        _r: Annotated[str, Depends(rep_rebind_flat)],
        y2: Annotated[str, Depends(rep_yield)],
        v2: Annotated[str, Depends(rep_d2)],
    ) -> dict[str, str]:
        return {"y1": y1, "y2": y2, "v1": v1, "v2": v2}

    def rep_left(
        y: Annotated[str, Depends(rep_yield)],
        d1: Annotated[str, Depends(rep_d1)],
    ) -> str:
        rep_events.append("left")
        app_rep.dependency_overrides = {rep_d2: rep_fake_b}
        return f"L:{y}:{d1}"

    def rep_right(
        y: Annotated[str, Depends(rep_yield)],
        d2: Annotated[str, Depends(rep_d2)],
    ) -> str:
        rep_events.append("right")
        return f"R:{y}:{d2}"

    @app_rep.get("/diamond")
    async def ep_rep_dia(
        p1: Annotated[str, Depends(rep_parent)],
        _r: Annotated[str, Depends(rep_rebind_dia)],
        p2: Annotated[str, Depends(rep_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    @app_rep.get("/diamond-switch")
    async def ep_rep_dia_switch(
        left: Annotated[str, Depends(rep_left)],
        right: Annotated[str, Depends(rep_right)],
    ) -> dict[str, str]:
        return {"left": left, "right": right}

    client_rep = TestClient(app_rep)
    try:
        rep_events.clear()
        app_rep.dependency_overrides = {rep_d1: rep_fake_a}
        r_rf = client_rep.get("/flat")
        assert r_rf.status_code == 200
        assert r_rf.json() == {"y1": "ry", "y2": "ry", "v1": "fa:sa", "v2": "fb:sb"}
        assert rep_events == [
            "yield:enter",
            "sub_a",
            "fake_a",
            "rebind_flat",
            "sub_b",
            "fake_b",
            "yield:exit",
        ]

        rep_events.clear()
        app_rep.dependency_overrides = {rep_d1: rep_fake_a}
        r_rd = client_rep.get("/diamond")
        assert r_rd.status_code == 200
        assert r_rd.json() == {"p1": "P:ry:fa:sa", "p2": "P:ry:fa:sa"}
        assert rep_events.count("yield:enter") == 1
        assert rep_events.count("yield:exit") == 1
        assert rep_events.count("parent") == 1
        assert rep_events.count("fake_a") == 1
        assert "sub_b" in rep_events
        assert "fake_b" not in rep_events

        rep_events.clear()
        app_rep.dependency_overrides = {rep_d1: rep_fake_a}
        r_rs = client_rep.get("/diamond-switch")
        assert r_rs.status_code == 200
        assert r_rs.json() == {"left": "L:ry:fa:sa", "right": "R:ry:fb:sb"}
        assert rep_events == [
            "yield:enter",
            "sub_a",
            "fake_a",
            "left",
            "sub_b",
            "fake_b",
            "right",
            "yield:exit",
        ]
    finally:
        app_rep.dependency_overrides = {}

    # --- 3) Non-empty -> {} full-dict rebind to empty dict (flat & diamond) ---
    app_n2e = FastAPI()
    n2e_events: list[str] = []

    def n2e_real_sub() -> str:
        n2e_events.append("real_sub")
        return "rsub"

    def n2e_leaf1(s: Annotated[str, Depends(n2e_real_sub)]) -> str:
        n2e_events.append("orig_leaf1")
        return f"orig1:{s}"

    def n2e_leaf2() -> str:
        n2e_events.append("orig_leaf2")
        return "orig2"

    def n2e_fake1() -> str:
        n2e_events.append("fake1")
        return "fake1"

    def n2e_fake2() -> str:
        n2e_events.append("fake2")
        return "fake2"

    def n2e_rebind_empty() -> str:
        n2e_events.append("rebind_empty")
        app_n2e.dependency_overrides = {}
        return "empty"

    def n2e_parent(
        v1: Annotated[str, Depends(n2e_leaf1)],
        _r: Annotated[str, Depends(n2e_rebind_empty)],
    ) -> str:
        n2e_events.append("parent")
        return f"P:{v1}"

    @app_n2e.get("/flat")
    def ep_n2e_flat(
        v1: Annotated[str, Depends(n2e_leaf1)],
        _r: Annotated[str, Depends(n2e_rebind_empty)],
        v2: Annotated[str, Depends(n2e_leaf2)],
    ) -> dict[str, str]:
        return {"v1": v1, "v2": v2}

    @app_n2e.get("/diamond")
    def ep_n2e_dia(
        p1: Annotated[str, Depends(n2e_parent)],
        p2: Annotated[str, Depends(n2e_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    client_n2e = TestClient(app_n2e)
    try:
        n2e_events.clear()
        app_n2e.dependency_overrides = {n2e_leaf1: n2e_fake1, n2e_leaf2: n2e_fake2}
        r_nf = client_n2e.get("/flat")
        assert r_nf.status_code == 200
        assert r_nf.json() == {"v1": "fake1", "v2": "orig2"}
        assert n2e_events == ["fake1", "rebind_empty", "orig_leaf2"]

        n2e_events.clear()
        app_n2e.dependency_overrides = {n2e_leaf1: n2e_fake1}
        r_nd = client_n2e.get("/diamond")
        assert r_nd.status_code == 200
        assert r_nd.json() == {"p1": "P:fake1", "p2": "P:fake1"}
        assert n2e_events == ["fake1", "rebind_empty", "parent", "real_sub"]
    finally:
        app_n2e.dependency_overrides = {}

    # --- 4) Non-empty -> None rebind via provider (flat & diamond) ---
    none_events: list[str] = []
    provider = _OverridesProvider({})

    def none_real_sub() -> str:
        none_events.append("real_sub")
        return "rsub"

    def none_leaf1(s: Annotated[str, Depends(none_real_sub)]) -> str:
        none_events.append("orig_leaf1")
        return f"orig1:{s}"

    def none_leaf2() -> str:
        none_events.append("orig_leaf2")
        return "orig2"

    def none_fake1() -> str:
        none_events.append("fake1")
        return "fake1"

    def none_fake2() -> str:
        none_events.append("fake2")
        return "fake2"

    def none_rebind_null() -> str:
        none_events.append("rebind_none")
        provider.dependency_overrides = None
        return "cleared"

    def none_parent(
        v1: Annotated[str, Depends(none_leaf1)],
        _r: Annotated[str, Depends(none_rebind_null)],
    ) -> str:
        none_events.append("parent")
        return f"P:{v1}"

    def ep_none_flat(
        v1: Annotated[str, Depends(none_leaf1)],
        _r: Annotated[str, Depends(none_rebind_null)],
        v2: Annotated[str, Depends(none_leaf2)],
    ) -> dict[str, str]:
        return {"v1": v1, "v2": v2}

    def ep_none_dia(
        p1: Annotated[str, Depends(none_parent)],
        p2: Annotated[str, Depends(none_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    dep_none_flat = get_dependant(path="/none-flat", call=ep_none_flat)
    dep_none_dia = get_dependant(path="/none-dia", call=ep_none_dia)

    async def _run_none_rebind() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req_f = _make_http_request(
                path="/none-flat", request_stack=req_stack, function_stack=fn_stack
            )
            none_events.clear()
            provider.dependency_overrides = {
                none_leaf1: none_fake1,
                none_leaf2: none_fake2,
            }
            sf = await solve_dependencies(
                request=req_f,
                dependant=dep_none_flat,
                dependency_overrides_provider=provider,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sf.errors == []
            assert sf.values == {"v1": "fake1", "_r": "cleared", "v2": "orig2"}
            assert none_events == ["fake1", "rebind_none", "orig_leaf2"]

            req_d = _make_http_request(
                path="/none-dia", request_stack=req_stack, function_stack=fn_stack
            )
            none_events.clear()
            provider.dependency_overrides = {none_leaf1: none_fake1}
            sd = await solve_dependencies(
                request=req_d,
                dependant=dep_none_dia,
                dependency_overrides_provider=provider,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sd.errors == []
            assert sd.values == {"p1": "P:fake1", "p2": "P:fake1"}
            assert none_events == ["fake1", "rebind_none", "parent", "real_sub"]

    anyio.run(_run_none_rebind, backend="asyncio")

    # Also verify Non-empty -> None over full HTTP FastAPI TestClient (flat & diamond)
    app_http_none = FastAPI()
    http_none_events: list[str] = []

    def hn_real_sub() -> str:
        http_none_events.append("real_sub")
        return "rsub"

    def hn_leaf1(s: Annotated[str, Depends(hn_real_sub)]) -> str:
        http_none_events.append("orig_leaf1")
        return f"orig1:{s}"

    def hn_leaf2() -> str:
        http_none_events.append("orig_leaf2")
        return "orig2"

    def hn_fake1() -> str:
        http_none_events.append("fake1")
        return "fake1"

    def hn_fake2() -> str:
        http_none_events.append("fake2")
        return "fake2"

    def hn_rebind_none() -> str:
        http_none_events.append("rebind_none")
        app_ref: Any = app_http_none
        app_ref.dependency_overrides = None
        return "cleared"

    def hn_parent(
        v1: Annotated[str, Depends(hn_leaf1)],
        _r: Annotated[str, Depends(hn_rebind_none)],
    ) -> str:
        http_none_events.append("parent")
        return f"P:{v1}"

    @app_http_none.get("/flat")
    def ep_hn_flat(
        v1: Annotated[str, Depends(hn_leaf1)],
        _r: Annotated[str, Depends(hn_rebind_none)],
        v2: Annotated[str, Depends(hn_leaf2)],
    ) -> dict[str, str]:
        return {"v1": v1, "v2": v2}

    @app_http_none.get("/diamond")
    def ep_hn_dia(
        p1: Annotated[str, Depends(hn_parent)],
        p2: Annotated[str, Depends(hn_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    client_hn = TestClient(app_http_none)
    try:
        http_none_events.clear()
        app_http_none.dependency_overrides = {hn_leaf1: hn_fake1, hn_leaf2: hn_fake2}
        r_hn_f = client_hn.get("/flat")
        assert r_hn_f.status_code == 200
        assert r_hn_f.json() == {"v1": "fake1", "v2": "orig2"}
        assert http_none_events == ["fake1", "rebind_none", "orig_leaf2"]

        http_none_events.clear()
        app_http_none.dependency_overrides = {hn_leaf1: hn_fake1}
        r_hn_d = client_hn.get("/diamond")
        assert r_hn_d.status_code == 200
        assert r_hn_d.json() == {"p1": "P:fake1", "p2": "P:fake1"}
        assert http_none_events == ["fake1", "rebind_none", "parent", "real_sub"]
    finally:
        app_http_none.dependency_overrides = {}


@pytest.mark.parametrize("start_with_dummy_override", [False, True])
def test_s4_header_cookie_path_before_validator_mutating_overrides_200_and_422(
    start_with_dummy_override: bool,
) -> None:
    def _build_case(
        kind: Literal["header", "cookie", "path"],
    ) -> tuple[FastAPI, list[str], Callable[[], str]]:
        app = FastAPI()
        events: list[str] = []

        def leaf() -> str:
            events.append("orig_leaf")
            return "orig"

        def parent(v: Annotated[str, Depends(leaf)]) -> str:
            return f"p:{v}"

        def ovr_sub() -> str:
            events.append("ovr_sub")
            return "sub"

        def ovr_leaf(s: Annotated[str, Depends(ovr_sub)]) -> str:
            return f"ovr:{s}"

        def later_target() -> str:
            events.append("orig_later")
            return "orig-later"

        def ovr_later() -> str:
            events.append("ovr_later")
            return "overridden-later"

        def validator_mutate(raw: Any) -> Any:
            events.append(f"{kind}_validator")
            app.dependency_overrides[leaf] = ovr_leaf
            app.dependency_overrides[later_target] = ovr_later
            return raw

        def dummy() -> str:
            return "dummy"

        if kind == "header":

            def validated_dep(
                x_num: Annotated[int, BeforeValidator(validator_mutate), Header()],
            ) -> int:
                events.append(f"validated_dep:{x_num}")
                return x_num

            @app.get("/target")
            def ep_hdr(
                p1: Annotated[str, Depends(parent)],
                p2: Annotated[str, Depends(parent)],
                n: Annotated[int, Depends(validated_dep)],
                p3: Annotated[str, Depends(parent)],
                later: Annotated[str, Depends(later_target)],
                _d: Annotated[str, Depends(dummy)],
            ) -> dict[str, Any]:
                return {"p1": p1, "p2": p2, "p3": p3, "later": later, "n": n}

        elif kind == "cookie":

            def validated_dep_c(
                c_num: Annotated[int, BeforeValidator(validator_mutate), Cookie()],
            ) -> int:
                events.append(f"validated_dep:{c_num}")
                return c_num

            @app.get("/target")
            def ep_ck(
                p1: Annotated[str, Depends(parent)],
                p2: Annotated[str, Depends(parent)],
                n: Annotated[int, Depends(validated_dep_c)],
                p3: Annotated[str, Depends(parent)],
                later: Annotated[str, Depends(later_target)],
                _d: Annotated[str, Depends(dummy)],
            ) -> dict[str, Any]:
                return {"p1": p1, "p2": p2, "p3": p3, "later": later, "n": n}

        else:

            def validated_dep_p(
                p_num: Annotated[int, BeforeValidator(validator_mutate), Path()],
            ) -> int:
                events.append(f"validated_dep:{p_num}")
                return p_num

            @app.get("/target/{p_num}")
            def ep_pth(
                p1: Annotated[str, Depends(parent)],
                p2: Annotated[str, Depends(parent)],
                n: Annotated[int, Depends(validated_dep_p)],
                p3: Annotated[str, Depends(parent)],
                later: Annotated[str, Depends(later_target)],
                _d: Annotated[str, Depends(dummy)],
            ) -> dict[str, Any]:
                return {"p1": p1, "p2": p2, "p3": p3, "later": later, "n": n}

        return app, events, dummy

    # 1) Header BeforeValidator (200 & 422)
    app_h, h_events, h_dummy = _build_case("header")
    client_h = TestClient(app_h)
    for hdr_val, expected_status in [("11", 200), ("not-int", 422)]:
        h_events.clear()
        app_h.dependency_overrides.clear()
        if start_with_dummy_override:
            app_h.dependency_overrides[h_dummy] = lambda: "mock"
        try:
            r = client_h.get("/target", headers={"X-Num": hdr_val})
            assert r.status_code == expected_status
            assert "header_validator" in h_events
            assert "ovr_sub" in h_events
            assert "ovr_later" in h_events
            assert "orig_later" not in h_events
            if expected_status == 200:
                assert r.json() == {
                    "p1": "p:orig",
                    "p2": "p:orig",
                    "p3": "p:orig",
                    "later": "overridden-later",
                    "n": 11,
                }
                assert "validated_dep:11" in h_events
            else:
                assert not any(ev.startswith("validated_dep:") for ev in h_events)
        finally:
            app_h.dependency_overrides.clear()

    # 2) Cookie BeforeValidator (200 & 422)
    app_c, c_events, c_dummy = _build_case("cookie")
    client_c = TestClient(app_c)
    for ck_val, expected_status in [("22", 200), ("not-int", 422)]:
        c_events.clear()
        app_c.dependency_overrides.clear()
        if start_with_dummy_override:
            app_c.dependency_overrides[c_dummy] = lambda: "mock"
        try:
            r = client_c.get("/target", headers={"Cookie": f"c_num={ck_val}"})
            assert r.status_code == expected_status
            assert "cookie_validator" in c_events
            assert "ovr_sub" in c_events
            assert "ovr_later" in c_events
            assert "orig_later" not in c_events
            if expected_status == 200:
                assert r.json() == {
                    "p1": "p:orig",
                    "p2": "p:orig",
                    "p3": "p:orig",
                    "later": "overridden-later",
                    "n": 22,
                }
                assert "validated_dep:22" in c_events
            else:
                assert not any(ev.startswith("validated_dep:") for ev in c_events)
        finally:
            app_c.dependency_overrides.clear()

    # 3) Path BeforeValidator (200 & 422)
    app_p, p_events, p_dummy = _build_case("path")
    client_p = TestClient(app_p)
    for path_val, expected_status in [("33", 200), ("not-int", 422)]:
        p_events.clear()
        app_p.dependency_overrides.clear()
        if start_with_dummy_override:
            app_p.dependency_overrides[p_dummy] = lambda: "mock"
        try:
            r = client_p.get(f"/target/{path_val}")
            assert r.status_code == expected_status
            assert "path_validator" in p_events
            assert "ovr_sub" in p_events
            assert "ovr_later" in p_events
            assert "orig_later" not in p_events
            if expected_status == 200:
                assert r.json() == {
                    "p1": "p:orig",
                    "p2": "p:orig",
                    "p3": "p:orig",
                    "later": "overridden-later",
                    "n": 33,
                }
                assert "validated_dep:33" in p_events
            else:
                assert not any(ev.startswith("validated_dep:") for ev in p_events)
        finally:
            app_p.dependency_overrides.clear()


def test_s4_chainmap_defaultdict_and_custom_dict_subclass_overrides() -> None:
    def dep_a() -> str:
        return "orig-a"

    def dep_b() -> str:
        return "orig-b"

    def dep_c() -> str:
        return "orig-c"

    def fake_a1() -> str:
        return "fake-a1"

    def fake_a2() -> str:
        return "fake-a2"

    def fake_b() -> str:
        return "fake-b"

    def fake_c() -> str:
        return "fake-c"

    fallback_called = 0

    def dd_fallback() -> str:
        nonlocal fallback_called
        fallback_called += 1
        return "dd-fallback"

    def ep(
        a: Annotated[str, Depends(dep_a)],
        b: Annotated[str, Depends(dep_b)],
        c: Annotated[str, Depends(dep_c)],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c}

    dependant = get_dependant(path="/custom-ovr", call=ep)

    getitem_log: list[Any] = []

    class _GetItemDict(dict[Any, Any]):
        def __getitem__(self, key: Any) -> Any:
            getitem_log.append(key)
            val = super().__getitem__(key)
            if val is fake_a2:
                return fake_a1
            return val

    class _VirtualContainsDict(dict[Any, Any]):
        def __contains__(self, key: object) -> bool:
            return key is dep_b or super().__contains__(key)

        def __getitem__(self, key: Any) -> Any:
            if key is dep_b and not super().__contains__(key):
                return fake_b
            return super().__getitem__(key)

    class _CustomGetDict(dict[Any, Any]):
        def get(self, key: Any, default: Any = None) -> Any:
            if key is dep_b:
                return fake_b
            return super().get(key, default)

    class _NoGetOverrides:
        def __init__(self, items: dict[Any, Any]) -> None:
            self._items = items

        def __bool__(self) -> bool:
            return bool(self._items)

        def __getitem__(self, key: Any) -> Any:
            return self._items[key]

    cm_mid_events: list[str] = []

    def cm_leaf() -> str:
        cm_mid_events.append("orig_leaf")
        return "orig"

    def cm_parent(v: Annotated[str, Depends(cm_leaf)]) -> str:
        cm_mid_events.append("parent")
        return f"P:{v}"

    def cm_ovr_sub() -> str:
        cm_mid_events.append("ovr_sub")
        return "sub"

    def cm_ovr_leaf(s: Annotated[str, Depends(cm_ovr_sub)]) -> str:
        return f"ovr:{s}"

    cm_mut: ChainMap[Any, Any] = ChainMap({dep_a: fake_a1}, {})

    def cm_mutator() -> str:
        cm_mid_events.append("mutator")
        cm_mut.maps[1][cm_leaf] = cm_ovr_leaf
        return "mutated"

    def ep_cm_mid(
        a: Annotated[str, Depends(dep_a)],
        p1: Annotated[str, Depends(cm_parent)],
        _m: Annotated[str, Depends(cm_mutator)],
        p2: Annotated[str, Depends(cm_parent)],
    ) -> dict[str, str]:
        return {"a": a, "p1": p1, "p2": p2}

    dep_cm_mid = get_dependant(path="/cm-mid", call=ep_cm_mid)

    async def _run() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/custom-ovr", request_stack=req_stack, function_stack=fn_stack
            )

            # 1) ChainMap: front layer shadows back layer, unoverridden runs original
            cm = ChainMap({dep_a: fake_a1}, {dep_a: fake_a2, dep_b: fake_b})
            s_cm = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(cm),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_cm.errors == []
            assert s_cm.values == {"a": "fake-a1", "b": "fake-b", "c": "orig-c"}

            # 2) defaultdict: .get() does NOT invoke default_factory or mutate dict keys
            dd: defaultdict[Any, Any] = defaultdict(
                lambda: dd_fallback, {dep_a: fake_a1}
            )
            s_dd = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(dd),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_dd.errors == []
            assert s_dd.values == {"a": "fake-a1", "b": "orig-b", "c": "orig-c"}
            assert fallback_called == 0
            assert list(dd.keys()) == [dep_a]

            # 3) Custom dict subclass overriding __getitem__ (inheriting dict.get)
            getitem_log.clear()
            gi_dict = _GetItemDict({dep_a: fake_a2, dep_c: fake_c})
            s_gi = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(gi_dict),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_gi.errors == []
            assert s_gi.values == {"a": "fake-a1", "b": "orig-b", "c": "fake-c"}
            assert dep_a in getitem_log and dep_c in getitem_log

            # 4) Custom dict subclass overriding __contains__ and __getitem__
            vc_dict = _VirtualContainsDict({dep_a: fake_a1})
            s_vc = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(vc_dict),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_vc.errors == []
            assert s_vc.values == {"a": "fake-a1", "b": "fake-b", "c": "orig-c"}

            # 5) Custom dict subclass overriding get() (without overriding __getitem__)
            cg_dict = _CustomGetDict({dep_a: fake_a1})
            s_cg = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(cg_dict),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_cg.errors == []
            assert s_cg.values == {"a": "fake-a1", "b": "fake-b", "c": "orig-c"}

            # 6) Non-dict custom mapping object without .get() -> _fallback_get
            no_get = _NoGetOverrides({dep_b: fake_b, dep_c: fake_c})
            s_ng = await solve_dependencies(
                request=req,
                dependant=dependant,
                dependency_overrides_provider=_OverridesProvider(no_get),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_ng.errors == []
            assert s_ng.values == {"a": "orig-a", "b": "fake-b", "c": "fake-c"}

            # 7) Mid-request ChainMap backing-layer mutation invalidates observed cache
            cm_mid_events.clear()
            cm_mut.maps[1].clear()
            s_cm_mid = await solve_dependencies(
                request=req,
                dependant=dep_cm_mid,
                dependency_overrides_provider=_OverridesProvider(cm_mut),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_cm_mid.errors == []
            assert s_cm_mid.values == {
                "a": "fake-a1",
                "p1": "P:orig",
                "_m": "mutated",
                "p2": "P:orig",
            }
            assert cm_mid_events == ["orig_leaf", "parent", "mutator", "ovr_sub"]

    anyio.run(_run, backend="asyncio")


def test_s4_security_override_cross_scope_separation_and_oauth_scope_deduplication() -> (
    None
):
    # Part 1 (F-DI-1): Security dep overridden by plain callable (no SecurityScopes param)
    # MUST keep separate cache keys for distinct scope sets while still sharing reordered sets
    oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/token")
    plain_calls = 0

    def plain_override() -> dict[str, int]:
        nonlocal plain_calls
        plain_calls += 1
        return {"call": plain_calls}

    def ep_fdi1(
        s_read: Annotated[Any, Security(oauth2_scheme, scopes=["read"])],
        s_write: Annotated[Any, Security(oauth2_scheme, scopes=["write"])],
        s_rw: Annotated[Any, Security(oauth2_scheme, scopes=["read", "write"])],
        s_wr: Annotated[Any, Security(oauth2_scheme, scopes=["write", "read"])],
    ) -> dict[str, Any]:
        return {
            "s_read": s_read,
            "s_write": s_write,
            "s_rw": s_rw,
            "s_wr": s_wr,
        }

    dep_fdi1 = get_dependant(path="/fdi1", call=ep_fdi1)

    async def _run_fdi1() -> None:
        nonlocal plain_calls
        plain_calls = 0
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/fdi1", request_stack=req_stack, function_stack=fn_stack
            )
            solved = await solve_dependencies(
                request=req,
                dependant=dep_fdi1,
                dependency_overrides_provider=_OverridesProvider(
                    {oauth2_scheme: plain_override}
                ),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert plain_calls == 3
            assert solved.values["s_read"] == {"call": 1}
            assert solved.values["s_write"] == {"call": 2}
            assert solved.values["s_rw"] == {"call": 3}
            assert solved.values["s_wr"] is solved.values["s_rw"]
            assert set(solved.dependency_cache.keys()) == {
                (oauth2_scheme, ("read",), ""),
                (oauth2_scheme, ("write",), ""),
                (oauth2_scheme, ("read", "write"), ""),
            }

    anyio.run(_run_fdi1, backend="asyncio")

    # Part 2 (F-DI-3 + combined F-DI-1): Overlapping parent & own OAuth scopes deduplicated
    # when Security dep is overridden AND combined with plain-callable override cross-scope separation
    app = FastAPI()
    plain_branch_calls = 0

    def sec_inner(security_scopes: SecurityScopes) -> dict[str, Any]:
        return {"orig": list(security_scopes.scopes)}

    def sec_outer(
        inner: Annotated[
            dict[str, Any], Security(sec_inner, scopes=["admin", "write", "admin"])
        ],
    ) -> dict[str, Any]:
        return inner

    # Parent-scopes-only F-DI-1 case: inner_only_parent has own_oauth_scopes=None
    # (only parent_oauth_scopes from Security(outer_wrapper, scopes=...)) and is
    # overridden by a plain callable without SecurityScopes
    parent_only_calls = 0

    def inner_only_parent(security_scopes: SecurityScopes) -> list[str]:
        return list(security_scopes.scopes)

    def outer_wrapper(v: Annotated[Any, Depends(inner_only_parent)]) -> Any:
        return v

    def plain_parent_only_ovr() -> int:
        nonlocal parent_only_calls
        parent_only_calls += 1
        return parent_only_calls

    def ovr_sub(security_scopes: SecurityScopes) -> list[str]:
        return list(security_scopes.scopes)

    def ovr_inner(
        security_scopes: SecurityScopes,
        sub_scopes: Annotated[list[str], Depends(ovr_sub)],
    ) -> dict[str, Any]:
        return {
            "scopes": list(security_scopes.scopes),
            "scope_str": security_scopes.scope_str,
            "sub_scopes": sub_scopes,
        }

    def plain_scheme_ovr() -> int:
        nonlocal plain_branch_calls
        plain_branch_calls += 1
        return plain_branch_calls

    @app.get("/combined-fdi1-fdi3")
    def ep_combined(
        deduped: Annotated[
            dict[str, Any], Security(sec_outer, scopes=["read", "admin"])
        ],
        tok_a: Annotated[Any, Security(oauth2_scheme, scopes=["read", "admin"])],
        tok_b: Annotated[Any, Security(oauth2_scheme, scopes=["admin", "write"])],
        tok_a_reordered: Annotated[
            Any, Security(oauth2_scheme, scopes=["admin", "read"])
        ],
        po_read: Annotated[Any, Security(outer_wrapper, scopes=["read"])],
        po_write: Annotated[Any, Security(outer_wrapper, scopes=["write"])],
        po_read_again: Annotated[Any, Security(outer_wrapper, scopes=["read"])],
    ) -> dict[str, Any]:
        return {
            "deduped": deduped,
            "tok_a": tok_a,
            "tok_b": tok_b,
            "tok_a_reordered": tok_a_reordered,
            "po_read": po_read,
            "po_write": po_write,
            "po_read_again": po_read_again,
        }

    app.dependency_overrides[sec_inner] = ovr_inner
    app.dependency_overrides[oauth2_scheme] = plain_scheme_ovr
    app.dependency_overrides[inner_only_parent] = plain_parent_only_ovr
    try:
        plain_branch_calls = 0
        parent_only_calls = 0
        r = TestClient(app).get("/combined-fdi1-fdi3")
        assert r.status_code == 200
        assert r.json() == {
            "deduped": {
                "scopes": ["read", "admin", "write"],
                "scope_str": "read admin write",
                "sub_scopes": ["read", "admin", "write"],
            },
            "tok_a": 1,
            "tok_b": 2,
            "tok_a_reordered": 1,
            "po_read": 1,
            "po_write": 2,
            "po_read_again": 1,
        }
        assert plain_branch_calls == 2
        assert parent_only_calls == 2
    finally:
        app.dependency_overrides.clear()


# ===========================================================================
# S5 — use_cache=False, None Results, & concurrency
# ===========================================================================


def test_s5_use_cache_false_leaf_under_cached_parent_in_diamond() -> None:
    app = FastAPI()
    counts: dict[str, int] = {"leaf": 0, "parent": 0, "b1": 0, "b2": 0}
    yield_events: list[str] = []

    def uncached_leaf() -> int:
        counts["leaf"] += 1
        return counts["leaf"]

    def cached_parent(
        val: Annotated[int, Depends(uncached_leaf, use_cache=False)],
    ) -> int:
        counts["parent"] += 1
        return val * 10

    def branch_1(p: Annotated[int, Depends(cached_parent)]) -> int:
        counts["b1"] += 1
        return p

    def branch_2(p: Annotated[int, Depends(cached_parent)]) -> int:
        counts["b2"] += 1
        return p

    @app.get("/diamond-uncached-leaf")
    def ep_diamond(
        a: Annotated[int, Depends(branch_1)],
        b: Annotated[int, Depends(branch_2)],
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    # Also lock uncached async yield leaf under cached parent in diamond
    y_parent_calls = 0

    async def uncached_yield_leaf() -> AsyncIterator[int]:
        idx = len([e for e in yield_events if e.startswith("enter:")]) + 1
        yield_events.append(f"enter:{idx}")
        try:
            yield idx
        finally:
            yield_events.append(f"exit:{idx}")

    async def cached_yield_parent(
        val: Annotated[int, Depends(uncached_yield_leaf, use_cache=False)],
    ) -> int:
        nonlocal y_parent_calls
        y_parent_calls += 1
        return val

    @app.get("/diamond-uncached-yield")
    async def ep_diamond_yield(
        p1: Annotated[int, Depends(cached_yield_parent)],
        p2: Annotated[int, Depends(cached_yield_parent)],
    ) -> dict[str, int]:
        yield_events.append("endpoint")
        return {"p1": p1, "p2": p2}

    client = TestClient(app)

    r1 = client.get("/diamond-uncached-leaf")
    assert r1.status_code == 200
    assert r1.json() == {"a": 10, "b": 10}
    assert counts == {"leaf": 2, "parent": 1, "b1": 1, "b2": 1}

    r2 = client.get("/diamond-uncached-yield")
    assert r2.status_code == 200
    assert r2.json() == {"p1": 1, "p2": 1}
    assert y_parent_calls == 1
    assert yield_events == [
        "enter:1",
        "enter:2",
        "endpoint",
        "exit:2",
        "exit:1",
    ]


def test_s5_cached_dependency_returning_none_runs_once_across_diamond() -> None:
    app = FastAPI()
    counts = {"sync": 0, "async": 0, "yield_enter": 0, "yield_exit": 0}

    def sync_none() -> None:
        counts["sync"] += 1
        return None

    async def async_none() -> None:
        counts["async"] += 1
        return None

    async def yield_none() -> AsyncIterator[None]:
        counts["yield_enter"] += 1
        try:
            yield None
        finally:
            counts["yield_exit"] += 1

    async def left(
        s: Annotated[None, Depends(sync_none)],
        a: Annotated[None, Depends(async_none)],
        y: Annotated[None, Depends(yield_none)],
    ) -> tuple[None, None, None]:
        return (s, a, y)

    async def right(
        s: Annotated[None, Depends(sync_none)],
        a: Annotated[None, Depends(async_none)],
        y: Annotated[None, Depends(yield_none)],
    ) -> tuple[None, None, None]:
        return (s, a, y)

    @app.get("/none-diamond")
    async def ep_none(
        l_val: Annotated[tuple[None, None, None], Depends(left)],
        r_val: Annotated[tuple[None, None, None], Depends(right)],
        direct_s: Annotated[None, Depends(sync_none)],
        direct_a: Annotated[None, Depends(async_none)],
        direct_y: Annotated[None, Depends(yield_none)],
    ) -> dict[str, Any]:
        return {
            "left": list(l_val),
            "right": list(r_val),
            "direct": [direct_s, direct_a, direct_y],
        }

    resp = TestClient(app).get("/none-diamond")
    assert resp.status_code == 200
    assert resp.json() == {
        "left": [None, None, None],
        "right": [None, None, None],
        "direct": [None, None, None],
    }
    assert counts == {"sync": 1, "async": 1, "yield_enter": 1, "yield_exit": 1}


@pytest.mark.parametrize(
    "kind",
    [
        "async",
        "sync",
        "async_yield_request",
        "async_yield_function",
        "sync_yield_request",
        "sync_yield_function",
    ],
)
def test_s5_max_concurrency_semaphore_cap_async_sync_and_yield(kind: str) -> None:
    async def _run() -> None:
        started = anyio.Event()
        release = anyio.Event()
        active = 0
        peak = 0
        calls = 0

        def _enter() -> None:
            nonlocal active, peak, calls
            active += 1
            peak = max(peak, active)
            calls += 1
            if calls == 2:
                started.set()

        def _exit() -> None:
            nonlocal active
            active -= 1

        async def dep_async() -> str:
            _enter()
            try:
                await release.wait()
                return "ok"
            finally:
                _exit()

        def dep_sync() -> str:
            anyio.from_thread.run_sync(_enter)
            try:
                anyio.from_thread.run(release.wait)
                return "ok"
            finally:
                anyio.from_thread.run_sync(_exit)

        async def dep_async_yield() -> AsyncIterator[str]:
            _enter()
            try:
                await release.wait()
                yield "ok"
            finally:
                _exit()

        def dep_sync_yield() -> Iterator[str]:
            anyio.from_thread.run_sync(_enter)
            try:
                anyio.from_thread.run(release.wait)
                yield "ok"
            finally:
                anyio.from_thread.run_sync(_exit)

        scope_arg: Literal["function", "request"] | None = None
        if kind == "async":
            dep_fn: Callable[..., Any] = dep_async
        elif kind == "sync":
            dep_fn = dep_sync
        elif kind == "async_yield_request":
            dep_fn = dep_async_yield
            scope_arg = "request"
        elif kind == "async_yield_function":
            dep_fn = dep_async_yield
            scope_arg = "function"
        elif kind == "sync_yield_request":
            dep_fn = dep_sync_yield
            scope_arg = "request"
        else:
            dep_fn = dep_sync_yield
            scope_arg = "function"

        declaration: Any = Depends(dep_fn, scope=scope_arg, max_concurrency=2)
        app = FastAPI()

        @app.get("/r1")
        @app.get("/r2")
        async def ep(val: Annotated[str, declaration]) -> dict[str, str]:
            return {"val": val}

        sem = declaration._concurrency.get_semaphore()
        workers = anyio.to_thread.current_default_thread_limiter()
        results: list[dict[str, str]] = []

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:

            async def _send(path: str) -> None:
                resp = await client.get(path)
                assert resp.status_code == 200
                results.append(resp.json())

            async with anyio.create_task_group() as tg:
                for idx in range(6):
                    tg.start_soon(_send, "/r1" if idx % 2 == 0 else "/r2")
                await started.wait()
                await wait_all_tasks_blocked()
                assert active == 2
                assert calls == 2
                assert sem.statistics().tasks_waiting == 4
                assert workers.borrowed_tokens == (2 if kind.startswith("sync") else 0)
                release.set()

        assert results == [{"val": "ok"}] * 6
        assert calls == 6
        assert peak == 2
        assert active == 0
        assert sem.value == 2

    anyio.run(_run, backend="asyncio")


def test_s5_max_concurrency_validation_and_same_request_cache_no_deadlock() -> None:
    def leaf() -> str:
        return "ok"

    for invalid in (0, -1, True):
        with pytest.raises(
            ValueError, match="max_concurrency must be a positive integer or None"
        ):
            Depends(leaf, max_concurrency=invalid)

    # Cached reuse within a single request with max_concurrency=1 MUST NOT deadlock
    app = FastAPI()
    calls = 0

    async def limited_yield() -> AsyncIterator[int]:
        nonlocal calls
        calls += 1
        yield calls

    shared_decl: Any = Depends(limited_yield, max_concurrency=1)

    async def branch_a(v: Annotated[int, shared_decl]) -> int:
        return v

    async def branch_b(v: Annotated[int, shared_decl]) -> int:
        return v

    @app.get("/cached-limit-1")
    async def ep(
        a: Annotated[int, Depends(branch_a)],
        b: Annotated[int, Depends(branch_b)],
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    r = TestClient(app).get("/cached-limit-1")
    assert r.status_code == 200
    assert r.json() == {"a": 1, "b": 1}
    assert calls == 1


def test_s5_use_cache_false_mixed_function_and_request_scope_yield_lifo() -> None:
    app = FastAPI()
    events: list[str] = []
    async_seq = 0
    sync_seq = 0

    async def async_res() -> AsyncIterator[dict[str, Any]]:
        nonlocal async_seq
        async_seq += 1
        token = f"a{async_seq}"
        state: dict[str, Any] = {"id": token, "open": True}
        events.append(f"enter:{token}")
        try:
            yield state
        finally:
            await checkpoint()
            state["open"] = False
            events.append(f"exit:{token}")

    def sync_res() -> Iterator[dict[str, Any]]:
        nonlocal sync_seq
        sync_seq += 1
        token = f"s{sync_seq}"
        state: dict[str, Any] = {"id": token, "open": True}
        events.append(f"enter:{token}")
        try:
            yield state
        finally:
            state["open"] = False
            events.append(f"exit:{token}")

    @app.get("/uncached-mixed/{mode}")
    async def ep_mixed(
        mode: str,
        af1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="function")
        ],
        sf1: Annotated[
            dict[str, Any], Depends(sync_res, use_cache=False, scope="function")
        ],
        ar_cached_1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=True, scope="request")
        ],
        ar_uncached: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="request")
        ],
        ar_cached_2: Annotated[
            dict[str, Any], Depends(async_res, use_cache=True, scope="request")
        ],
        sr1: Annotated[
            dict[str, Any], Depends(sync_res, use_cache=False, scope="request")
        ],
        af2: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="function")
        ],
        sr2: Annotated[
            dict[str, Any], Depends(sync_res, use_cache=False, scope="request")
        ],
        bg: BackgroundTasks,
    ) -> dict[str, Any]:
        events.append(f"endpoint:{mode}")

        def _bg() -> None:
            events.append(
                "bg:"
                f"af1={af1['open']},sf1={sf1['open']},af2={af2['open']},"
                f"ar_c={ar_cached_1['open']},ar_u={ar_uncached['open']},"
                f"sr1={sr1['open']},sr2={sr2['open']}"
            )

        bg.add_task(_bg)
        if mode == "fail":
            raise ValueError("mixed-uncached-boom")
        return {
            "ids": [
                af1["id"],
                sf1["id"],
                ar_cached_1["id"],
                ar_uncached["id"],
                ar_cached_2["id"],
                sr1["id"],
                af2["id"],
                sr2["id"],
            ],
            "cached_shared": ar_cached_1 is ar_cached_2,
            "uncached_distinct": len(
                {id(af1), id(af2), id(ar_cached_1), id(ar_uncached)}
            )
            == 4
            and len({id(sf1), id(sr1), id(sr2)}) == 3,
        }

    client = TestClient(app, raise_server_exceptions=True)

    # 1) Normal 200 path: all function-scoped uncached instances unwind LIFO before bg;
    #    all request-scoped (cached + uncached) stay open in bg and unwind LIFO after bg
    events.clear()
    async_seq = 0
    sync_seq = 0
    r_ok = client.get("/uncached-mixed/ok")
    assert r_ok.status_code == 200
    assert r_ok.json() == {
        "ids": ["a1", "s1", "a2", "a3", "a2", "s2", "a4", "s3"],
        "cached_shared": True,
        "uncached_distinct": True,
    }
    assert events == [
        "enter:a1",
        "enter:s1",
        "enter:a2",
        "enter:a3",
        "enter:s2",
        "enter:a4",
        "enter:s3",
        "endpoint:ok",
        "exit:a4",
        "exit:s1",
        "exit:a1",
        "bg:af1=False,sf1=False,af2=False,ar_c=True,ar_u=True,sr1=True,sr2=True",
        "exit:s3",
        "exit:s2",
        "exit:a3",
        "exit:a2",
    ]

    # 2) Exception path: all function-scoped unwind LIFO, then all request-scoped unwind LIFO
    events.clear()
    async_seq = 0
    sync_seq = 0
    with pytest.raises(ValueError, match="mixed-uncached-boom"):
        client.get("/uncached-mixed/fail")
    assert events == [
        "enter:a1",
        "enter:s1",
        "enter:a2",
        "enter:a3",
        "enter:s2",
        "enter:a4",
        "enter:s3",
        "endpoint:fail",
        "exit:a4",
        "exit:s1",
        "exit:a1",
        "exit:s3",
        "exit:s2",
        "exit:a3",
        "exit:a2",
    ]

    # 3) use_cache=False BEFORE use_cache=True on same yield callable + scope:
    #    u1 populates dependency_cache[key] (when absent) so c1 reuses u1 without
    #    opening a duplicate generator, while u2 opens a distinct instance and both
    #    unwind in exact LIFO order within each scope
    @app.get("/uncached-before-cached")
    async def ep_uncached_before_cached(
        fn_u1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="function")
        ],
        fn_c1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=True, scope="function")
        ],
        fn_u2: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="function")
        ],
        req_u1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="request")
        ],
        req_c1: Annotated[
            dict[str, Any], Depends(async_res, use_cache=True, scope="request")
        ],
        req_u2: Annotated[
            dict[str, Any], Depends(async_res, use_cache=False, scope="request")
        ],
    ) -> dict[str, Any]:
        events.append("endpoint:ubc")
        return {
            "fn_ids": [fn_u1["id"], fn_c1["id"], fn_u2["id"]],
            "fn_shared": fn_u1 is fn_c1 and fn_u2 is not fn_u1,
            "req_ids": [req_u1["id"], req_c1["id"], req_u2["id"]],
            "req_shared": req_u1 is req_c1 and req_u2 is not req_u1,
        }

    events.clear()
    async_seq = 0
    sync_seq = 0
    r_ubc = client.get("/uncached-before-cached")
    assert r_ubc.status_code == 200
    assert r_ubc.json() == {
        "fn_ids": ["a1", "a1", "a2"],
        "fn_shared": True,
        "req_ids": ["a3", "a3", "a4"],
        "req_shared": True,
    }
    assert events == [
        "enter:a1",
        "enter:a2",
        "enter:a3",
        "enter:a4",
        "endpoint:ubc",
        "exit:a2",
        "exit:a1",
        "exit:a4",
        "exit:a3",
    ]


# ===========================================================================
# S6 — Validation Error Parity (422) & Diamond Non-Aliasing
# ===========================================================================


def test_s6_failed_subdep_skips_call_runs_sibling_errors_and_http_exception() -> None:
    # 1) Both A and B fail validation -> neither called, both errors collected in order
    app1 = FastAPI()
    called1: list[str] = []

    def dep_a1(a_num: Annotated[int, Query()]) -> int:
        called1.append("a")
        return a_num

    def dep_b1(b_num: Annotated[int, Query()]) -> int:
        called1.append("b")
        return b_num

    @app1.get("/both-fail")
    def ep1(
        a: Annotated[int, Depends(dep_a1)],
        b: Annotated[int, Depends(dep_b1)],
    ) -> dict[str, int]:
        called1.append("ep")
        return {"a": a, "b": b}

    r1 = TestClient(app1).get("/both-fail?a_num=bad&b_num=worse")
    assert r1.status_code == 422
    assert called1 == []
    assert [err["loc"] for err in r1.json()["detail"]] == [
        ["query", "a_num"],
        ["query", "b_num"],
    ]

    # 2) A fails validation, valid sibling B STILL runs, endpoint skipped, returns 422
    app2 = FastAPI()
    called2: list[str] = []

    def dep_a2(a_num: Annotated[int, Query()]) -> int:
        called2.append("a")
        return a_num

    def dep_b2() -> str:
        called2.append("b")
        return "b-ok"

    @app2.get("/a-fail-b-ok")
    def ep2(
        a: Annotated[int, Depends(dep_a2)],
        b: Annotated[str, Depends(dep_b2)],
    ) -> dict[str, Any]:
        called2.append("ep")
        return {"a": a, "b": b}

    r2 = TestClient(app2).get("/a-fail-b-ok?a_num=bad")
    assert r2.status_code == 422
    assert called2 == ["b"]
    assert [err["loc"] for err in r2.json()["detail"]] == [["query", "a_num"]]

    # 3) A fails validation, sibling B raises HTTPException(403) -> 403 takes precedence!
    app3 = FastAPI()
    called3: list[str] = []

    def dep_a3(a_num: Annotated[int, Query()]) -> int:
        called3.append("a")
        return a_num

    def dep_b3() -> str:
        called3.append("b-http")
        raise HTTPException(status_code=403, detail="b-forbidden")

    @app3.get("/a-fail-b-http")
    def ep3(
        a: Annotated[int, Depends(dep_a3)],
        b: Annotated[str, Depends(dep_b3)],
    ) -> dict[str, Any]:
        called3.append("ep")
        return {"a": a, "b": b}

    r3 = TestClient(app3).get("/a-fail-b-http?a_num=bad")
    assert r3.status_code == 403
    assert r3.json() == {"detail": "b-forbidden"}
    assert called3 == ["b-http"]


def test_s6_downstream_validates_own_params_and_materializes_response_and_bg_when_subdep_fails() -> (
    None
):
    app = FastAPI()
    called: list[str] = []

    def dep_a(a_num: Annotated[int, Query()]) -> int:
        called.append("a")
        return a_num

    def dep_c(
        a: Annotated[int, Depends(dep_a)],
        q: Annotated[int, Query()],
        resp: Response,
        bg: BackgroundTasks,
    ) -> dict[str, Any]:
        called.append("c")
        return {"a": a, "q": q, "resp": resp, "bg": bg}

    @app.get("/downstream")
    def ep(c: Annotated[dict[str, Any], Depends(dep_c)]) -> dict[str, Any]:
        called.append("ep")
        return {"c": c}

    # HTTP parity: both A's error and C's own query error are collected
    r = TestClient(app).get("/downstream?a_num=bad&q=also_bad")
    assert r.status_code == 422
    assert called == []
    assert [err["loc"] for err in r.json()["detail"]] == [
        ["query", "a_num"],
        ["query", "q"],
    ]

    # Direct solve_dependencies: C validates q AND materializes resp & bg even though A failed
    route = _get_api_route(app, "/downstream")

    async def _run() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/downstream",
                query_string=b"a_num=bad&q=also_bad",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=route.dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert [err["loc"] for err in solved.errors] == [
                ("query", "a_num"),
                ("query", "q"),
            ]
            assert solved._response is not None
            assert isinstance(solved._response, Response)
            assert solved.background_tasks is not None
            assert isinstance(solved.background_tasks, BackgroundTasks)
            assert called == []

    anyio.run(_run, backend="asyncio")


def test_s6_diamond_422_exact_length_locs_non_aliased_dicts_and_validator_count() -> (
    None
):
    app = FastAPI()
    validator_calls = 0

    def counting_validator(raw: Any) -> Any:
        nonlocal validator_calls
        validator_calls += 1
        return raw

    def leaf(
        x: Annotated[int, BeforeValidator(counting_validator), Query()],
    ) -> int:
        return x

    def left(v: Annotated[int, Depends(leaf)]) -> int:
        return v

    def right(v: Annotated[int, Depends(leaf)]) -> int:
        return v

    @app.get("/diamond-422")
    def ep(
        l_val: Annotated[int, Depends(left)],
        r_val: Annotated[int, Depends(right)],
    ) -> dict[str, int]:
        return {"l": l_val, "r": r_val}

    # 1) HTTP check: exact 2 errors, exact locs, validator invoked 2x on diamond
    validator_calls = 0
    resp = TestClient(app).get("/diamond-422?x=not-an-int")
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert len(detail) == 2
    assert [err["loc"] for err in detail] == [["query", "x"], ["query", "x"]]
    assert validator_calls == 2

    # 2) Direct solve_dependencies: verify non-aliased error dicts
    route = _get_api_route(app, "/diamond-422")

    async def _run() -> None:
        nonlocal validator_calls
        validator_calls = 0
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/diamond-422",
                query_string=b"x=not-an-int",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=route.dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert validator_calls == 2
            assert len(solved.errors) == 2
            assert [err["loc"] for err in solved.errors] == [
                ("query", "x"),
                ("query", "x"),
            ]
            assert solved.errors[0] is not solved.errors[1]
            orig_msg_1 = solved.errors[1]["msg"]
            solved.errors[0]["msg"] = "MUTATED"
            assert solved.errors[1]["msg"] == orig_msg_1

    anyio.run(_run, backend="asyncio")


def test_s6_422_validation_failure_tears_down_earlier_yield_deps_lifo() -> None:
    app = FastAPI()
    events: list[str] = []

    async def y_req_1() -> AsyncIterator[str]:
        events.append("enter:req1")
        try:
            yield "r1"
        finally:
            await checkpoint()
            events.append("exit:req1")

    def y_req_2() -> Iterator[str]:
        events.append("enter:req2")
        try:
            yield "r2"
        finally:
            events.append("exit:req2")

    async def y_fn_1() -> AsyncIterator[str]:
        events.append("enter:fn1")
        try:
            yield "f1"
        finally:
            await checkpoint()
            events.append("exit:fn1")

    def y_fn_2() -> Iterator[str]:
        events.append("enter:fn2")
        try:
            yield "f2"
        finally:
            events.append("exit:fn2")

    @app.get("/same-scope-422")
    async def ep_same(
        _1: Annotated[str, Depends(y_req_1, scope="request")],
        _2: Annotated[str, Depends(y_req_2, scope="request")],
        bad: Annotated[int, Query()],
    ) -> dict[str, int]:
        events.append("ep_should_not_run")
        return {"bad": bad}

    @app.get("/mixed-scope-422")
    async def ep_mixed(
        _f1: Annotated[str, Depends(y_fn_1, scope="function")],
        _r1: Annotated[str, Depends(y_req_1, scope="request")],
        _f2: Annotated[str, Depends(y_fn_2, scope="function")],
        _r2: Annotated[str, Depends(y_req_2, scope="request")],
        bad: Annotated[int, Query()],
    ) -> dict[str, int]:
        events.append("ep_should_not_run")
        return {"bad": bad}

    client = TestClient(app)

    events.clear()
    r1 = client.get("/same-scope-422?bad=oops")
    assert r1.status_code == 422
    assert events == ["enter:req1", "enter:req2", "exit:req2", "exit:req1"]

    events.clear()
    r2 = client.get("/mixed-scope-422?bad=oops")
    assert r2.status_code == 422
    assert events == [
        "enter:fn1",
        "enter:req1",
        "enter:fn2",
        "enter:req2",
        "exit:fn2",
        "exit:fn1",
        "exit:req2",
        "exit:req1",
    ]


def test_s6_diamond_422_cached_succeeding_sibling_once_and_failing_sibling_2x_non_aliased() -> (
    None
):
    app = FastAPI()
    counts: dict[str, int] = {
        "good": 0,
        "good_after_bad": 0,
        "good_yield_enter": 0,
        "good_yield_exit": 0,
        "bad_validator": 0,
        "bad_call": 0,
        "left": 0,
        "right": 0,
        "observer": 0,
        "endpoint": 0,
    }
    observed_values: list[tuple[str, str, str]] = []

    def good_dep() -> str:
        counts["good"] += 1
        return f"good-{counts['good']}"

    def good_after_bad() -> str:
        counts["good_after_bad"] += 1
        return f"after-{counts['good_after_bad']}"

    async def good_yield() -> AsyncIterator[str]:
        counts["good_yield_enter"] += 1
        tag = f"gy-{counts['good_yield_enter']}"
        try:
            yield tag
        finally:
            await checkpoint()
            counts["good_yield_exit"] += 1

    def bad_validator(raw: Any) -> Any:
        counts["bad_validator"] += 1
        return raw

    def bad_dep(x: Annotated[int, BeforeValidator(bad_validator), Query()]) -> int:
        counts["bad_call"] += 1
        return x

    def left(
        g: Annotated[str, Depends(good_dep)],
        gy: Annotated[str, Depends(good_yield)],
        b: Annotated[int, Depends(bad_dep)],
        ga: Annotated[str, Depends(good_after_bad)],
    ) -> str:
        counts["left"] += 1
        return f"L:{g}:{gy}:{b}:{ga}"

    def right(
        g: Annotated[str, Depends(good_dep)],
        gy: Annotated[str, Depends(good_yield)],
        b: Annotated[int, Depends(bad_dep)],
        ga: Annotated[str, Depends(good_after_bad)],
    ) -> str:
        counts["right"] += 1
        return f"R:{g}:{gy}:{b}:{ga}"

    def observer(
        g: Annotated[str, Depends(good_dep)],
        gy: Annotated[str, Depends(good_yield)],
        ga: Annotated[str, Depends(good_after_bad)],
    ) -> str:
        counts["observer"] += 1
        observed_values.append((g, gy, ga))
        return f"O:{g}:{gy}:{ga}"

    @app.get("/diamond-mixed-422")
    async def ep(
        l_val: Annotated[str, Depends(left)],
        r_val: Annotated[str, Depends(right)],
        o_val: Annotated[str, Depends(observer)],
    ) -> dict[str, str]:
        counts["endpoint"] += 1
        return {"l": l_val, "r": r_val, "o": o_val}

    # 1) HTTP check
    observed_values.clear()
    resp = TestClient(app).get("/diamond-mixed-422?x=bad-int")
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert len(detail) == 2
    assert [err["loc"] for err in detail] == [["query", "x"], ["query", "x"]]
    assert counts == {
        "good": 1,
        "good_after_bad": 1,
        "good_yield_enter": 1,
        "good_yield_exit": 1,
        "bad_validator": 2,
        "bad_call": 0,
        "left": 0,
        "right": 0,
        "observer": 1,
        "endpoint": 0,
    }
    assert observed_values == [("good-1", "gy-1", "after-1")]

    # 2) Direct solve_dependencies: verify non-aliased error dicts + 1x cached siblings
    route = _get_api_route(app, "/diamond-mixed-422")

    async def _run() -> None:
        for k in counts:
            counts[k] = 0
        observed_values.clear()
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/diamond-mixed-422",
                query_string=b"x=bad-int",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=route.dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert len(solved.errors) == 2
            assert [err["loc"] for err in solved.errors] == [
                ("query", "x"),
                ("query", "x"),
            ]
            assert solved.errors[0] is not solved.errors[1]
            orig_msg_1 = solved.errors[1]["msg"]
            solved.errors[0]["msg"] = "TAMPERED"
            assert solved.errors[1]["msg"] == orig_msg_1
            assert solved.values == {"o_val": "O:good-1:gy-1:after-1"}
            assert counts["good"] == 1
            assert counts["good_after_bad"] == 1
            assert counts["good_yield_enter"] == 1
            assert counts["good_yield_exit"] == 0
            assert counts["bad_validator"] == 2
            assert counts["bad_call"] == 0
            assert counts["left"] == 0
            assert counts["right"] == 0
            assert counts["observer"] == 1
        assert counts["good_yield_exit"] == 1

    anyio.run(_run, backend="asyncio")


# ===========================================================================
# S7 — Parameter Fast-Path Exhaustive Edge Cases
# ===========================================================================


def test_s7_plain_str_headers_on_get_post_put_json_and_oneshot_generator_scope_headers() -> (
    None
):
    app = FastAPI()

    class ItemPayload(BaseModel):
        name: str

    def dep_headers(
        request: Request,
        x_tenant_id: Annotated[str, Header()] = "default-tenant",
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {
            "tenant": x_tenant_id,
            "auth": authorization,
            "has_cached_headers": hasattr(request, "_headers"),
        }

    @app.get("/hdr-get")
    async def ep_get(
        info: Annotated[dict[str, Any], Depends(dep_headers)],
    ) -> dict[str, Any]:
        return info

    @app.post("/hdr-post")
    async def ep_post(
        payload: ItemPayload,
        info: Annotated[dict[str, Any], Depends(dep_headers)],
    ) -> dict[str, Any]:
        return {"name": payload.name, **info}

    @app.put("/hdr-put")
    async def ep_put(
        payload: ItemPayload,
        info: Annotated[dict[str, Any], Depends(dep_headers)],
    ) -> dict[str, Any]:
        return {"name": payload.name, **info}

    client = TestClient(app)

    r_get = client.get(
        "/hdr-get",
        headers={"X-Tenant-Id": "t-get", "AUTHORIZATION": "Bearer g-tok"},
    )
    assert r_get.status_code == 200
    assert r_get.json()["tenant"] == "t-get"
    assert r_get.json()["auth"] == "Bearer g-tok"

    r_post = client.post(
        "/hdr-post",
        headers={"x-tenant-id": "t-post", "Authorization": "Bearer p-tok"},
        json={"name": "widget"},
    )
    assert r_post.status_code == 200
    assert r_post.json() == {
        "name": "widget",
        "tenant": "t-post",
        "auth": "Bearer p-tok",
        "has_cached_headers": True,
    }

    r_put = client.put(
        "/hdr-put",
        headers={"X-TENANT-ID": "t-put", "authorization": "Bearer u-tok"},
        json={"name": "gadget"},
    )
    assert r_put.status_code == 200
    assert r_put.json() == {
        "name": "gadget",
        "tenant": "t-put",
        "auth": "Bearer u-tok",
        "has_cached_headers": True,
    }

    # Direct ASGI call with one-shot generator scope["headers"] MUST NOT exhaust before downstream reads!
    app_gen = FastAPI()

    def dep_token(x_token: Annotated[str, Header()]) -> str:
        return x_token

    @app_gen.get("/oneshot")
    async def ep_oneshot(
        request: Request,
        tok: Annotated[str, Depends(dep_token)],
        x_tenant_id: Annotated[str, Header()],
    ) -> dict[str, str]:
        return {
            "dep_tok": tok,
            "ep_tenant": x_tenant_id,
            "raw_tok": request.headers["x-token"],
            "raw_tenant": request.headers["x-tenant-id"],
        }

    async def _run_oneshot() -> None:
        raw_pairs = [(b"x-token", b"secret-1"), (b"x-tenant-id", b"tenant-9")]
        one_shot_headers = (pair for pair in raw_pairs)
        scope = _make_http_scope(path="/oneshot", headers=one_shot_headers)
        status, _, body = await _run_direct_asgi_http(app_gen, scope)
        assert status == 200
        assert json.loads(body) == {
            "dep_tok": "secret-1",
            "ep_tenant": "tenant-9",
            "raw_tok": "secret-1",
            "raw_tenant": "tenant-9",
        }

    anyio.run(_run_oneshot, backend="asyncio")


def test_s7_header_missing_defaults_factory_empty_duplicate_underscores_and_constraints() -> (
    None
):
    class DeployEnv(StrEnum):
        PROD = "prod"
        STAGING = "staging"

    class StrippedHeaderModel(BaseModel):
        model_config = ConfigDict(str_strip_whitespace=True)
        x_trimmed: str

    app = FastAPI()
    factory_seq = 0

    def next_token() -> str:
        nonlocal factory_seq
        factory_seq += 1
        return f"tok-{factory_seq}"

    def fresh_list() -> list[str]:
        return []

    def must_start_with_ok(val: str) -> str:
        if not val.startswith("ok:"):
            raise ValueError("must start with ok:")
        return val.upper()

    @app.get("/req")
    def ep_req(x_req_hdr: Annotated[str, Header()]) -> dict[str, str]:
        return {"val": x_req_hdr}

    @app.get("/defaults")
    def ep_defaults(
        x_opt: Annotated[str, Header()] = "def-val",
        x_none: Annotated[str | None, Header()] = None,
        x_empty: Annotated[str, Header()] = "not-empty-default",
    ) -> dict[str, Any]:
        return {"opt": x_opt, "none": x_none, "empty": x_empty}

    @app.get("/factory")
    def ep_factory(
        x_gen: Annotated[str, Header(default_factory=next_token)],
        x_bag: Annotated[list[str], Header(default_factory=fresh_list)],
    ) -> dict[str, Any]:
        x_bag.append(x_gen)
        return {"gen": x_gen, "bag": x_bag}

    @app.get("/dup")
    def ep_dup(
        x_dup: Annotated[str, Header()],
        x_all: Annotated[list[str], Header(alias="x-dup")],
    ) -> dict[str, Any]:
        return {"first": x_dup, "all": x_all}

    @app.get("/no-convert")
    def ep_no_convert(
        x_raw_name: Annotated[str | None, Header(convert_underscores=False)] = None,
    ) -> dict[str, str | None]:
        return {"raw": x_raw_name}

    @app.get("/constrained")
    def ep_constrained(
        x_min: Annotated[str, Header(min_length=4)],
        x_pat: Annotated[str, Header(pattern=r"^[a-z]+-[0-9]+$")],
        x_after: Annotated[str, AfterValidator(must_start_with_ok), Header()],
        x_env: Annotated[DeployEnv, Header()],
        x_strip_c: Annotated[str, StringConstraints(strip_whitespace=True), Header()],
        model_hdrs: Annotated[StrippedHeaderModel, Header()],
    ) -> dict[str, Any]:
        return {
            "min": x_min,
            "pat": x_pat,
            "after": x_after,
            "env": x_env.value,
            "is_enum": isinstance(x_env, DeployEnv),
            "strip_c": x_strip_c,
            "model_trimmed": model_hdrs.x_trimmed,
        }

    client = TestClient(app)

    # 1) Missing required header -> exact 422 loc
    r_miss = client.get("/req")
    assert r_miss.status_code == 422
    miss_err = r_miss.json()["detail"][0]
    assert miss_err["type"] == "missing"
    assert miss_err["loc"] == ["header", "x-req-hdr"]

    # 2) Missing optional defaults + explicit empty "" header
    r_def = client.get("/defaults", headers={"X-Empty": ""})
    assert r_def.status_code == 200
    assert r_def.json() == {"opt": "def-val", "none": None, "empty": ""}

    # 3) default_factory returns fresh values per request (no shared mutable state)
    r_f1 = client.get("/factory")
    r_f2 = client.get("/factory")
    assert r_f1.status_code == 200 and r_f2.status_code == 200
    assert r_f1.json() == {"gen": "tok-1", "bag": ["tok-1"]}
    assert r_f2.json() == {"gen": "tok-2", "bag": ["tok-2"]}

    # 4) Duplicate headers: first wins for scalar str, list receives all (via direct ASGI)
    async def _run_dup() -> None:
        scope = _make_http_scope(
            path="/dup",
            headers=[(b"x-dup", b"first"), (b"x-dup", b"second")],
        )
        status, _, body = await _run_direct_asgi_http(app, scope)
        assert status == 200
        assert json.loads(body) == {"first": "first", "all": ["first", "second"]}

    anyio.run(_run_dup, backend="asyncio")

    # 5) Header(convert_underscores=False)
    assert client.get("/no-convert", headers={"x-raw-name": "hyphen"}).json() == {
        "raw": None
    }
    assert client.get("/no-convert", headers={"x_raw_name": "underscore"}).json() == {
        "raw": "underscore"
    }

    # 6) Constrained str: valid & invalid cases
    valid_headers = {
        "x-min": "abcd",
        "x-pat": "app-42",
        "x-after": "ok:go",
        "x-env": "prod",
        "x-strip-c": "  spaced  ",
        "x-trimmed": "  clean  ",
    }
    r_ok = client.get("/constrained", headers=valid_headers)
    assert r_ok.status_code == 200
    assert r_ok.json() == {
        "min": "abcd",
        "pat": "app-42",
        "after": "OK:GO",
        "env": "prod",
        "is_enum": True,
        "strip_c": "spaced",
        "model_trimmed": "clean",
    }

    for bad_key, bad_val in [
        ("x-min", "abc"),
        ("x-pat", "BAD_1"),
        ("x-after", "nope:1"),
        ("x-env", "invalid-env"),
    ]:
        bad_headers = {**valid_headers, bad_key: bad_val}
        r_bad = client.get("/constrained", headers=bad_headers)
        assert r_bad.status_code == 422, f"Expected 422 for {bad_key}={bad_val}"
        assert r_bad.json()["detail"][0]["loc"] == ["header", bad_key]


def test_s7_path_params_convertor_str_trap_uuid_int_and_constrained_str() -> None:
    app = FastAPI()

    @app.get("/conv/{item_id:int}")
    def ep_convertor_str_trap(item_id: str) -> dict[str, Any]:
        return {"item_id": item_id, "type": type(item_id).__name__}

    @app.get("/uuid/{uid}")
    def ep_uuid(uid: UUID) -> dict[str, str]:
        return {"uid": str(uid), "type": type(uid).__name__}

    @app.get("/num/{num}")
    def ep_int(num: int) -> dict[str, Any]:
        return {"num": num, "type": type(num).__name__}

    @app.get("/slug/{slug}")
    def ep_slug(slug: Annotated[str, Path(min_length=3)]) -> dict[str, str]:
        return {"slug": slug}

    client = TestClient(app)

    # CRITICAL TRAP: Starlette {item_id:int} yields Python int(42) in path_params;
    # str annotation MUST return 422 (string_type), NOT leak int!
    r_trap = client.get("/conv/42")
    assert r_trap.status_code == 422
    trap_err = r_trap.json()["detail"][0]
    assert trap_err["loc"] == ["path", "item_id"]
    assert trap_err["type"] == "string_type"

    # UUID valid & invalid
    r_uid_ok = client.get(f"/uuid/{SAMPLE_USER_ID}")
    assert r_uid_ok.status_code == 200
    assert r_uid_ok.json() == {"uid": str(SAMPLE_USER_ID), "type": "UUID"}

    r_uid_bad = client.get("/uuid/not-a-uuid")
    assert r_uid_bad.status_code == 422
    assert r_uid_bad.json()["detail"][0]["loc"] == ["path", "uid"]

    # int valid & invalid
    r_int_ok = client.get("/num/123")
    assert r_int_ok.status_code == 200
    assert r_int_ok.json() == {"num": 123, "type": "int"}

    r_int_bad = client.get("/num/abc")
    assert r_int_bad.status_code == 422
    assert r_int_bad.json()["detail"][0]["loc"] == ["path", "num"]

    # Constrained str path param valid & invalid
    assert client.get("/slug/abc").status_code == 200
    r_slug_bad = client.get("/slug/ab")
    assert r_slug_bad.status_code == 422
    assert r_slug_bad.json()["detail"][0]["loc"] == ["path", "slug"]


def test_s7_empty_query_string_param_models_and_optional_model() -> None:
    app = FastAPI()
    seq = 0
    mv_events: list[str] = []

    def next_seq() -> int:
        nonlocal seq
        seq += 1
        return seq

    class FactoryQueryModel(BaseModel):
        tags: list[str] = Field(default_factory=list)
        seq_id: int = Field(default_factory=next_seq)

    class ValidatedQueryModel(BaseModel):
        limit: int = 10
        marker: str = "init"

        @model_validator(mode="before")
        @classmethod
        def _before(cls, data: Any) -> Any:
            mv_events.append("before")
            return data

        @model_validator(mode="after")
        def _after(self) -> "ValidatedQueryModel":
            mv_events.append("after")
            self.marker = f"validated:{self.limit}"
            return self

    class StrictQueryModel(BaseModel):
        model_config = ConfigDict(extra="forbid")
        page: int = 1

    class RequiredFieldQueryModel(BaseModel):
        req_field: str

    class OptionalQueryModel(BaseModel):
        q: str = "default-q"
        limit: int = 5

    @app.get("/q-factory")
    def ep_factory(m: Annotated[FactoryQueryModel, Query()]) -> dict[str, Any]:
        m.tags.append(f"t-{m.seq_id}")
        return {"tags": m.tags, "seq_id": m.seq_id}

    @app.get("/q-validated")
    def ep_validated(m: Annotated[ValidatedQueryModel, Query()]) -> dict[str, Any]:
        return {"limit": m.limit, "marker": m.marker}

    @app.get("/q-strict")
    def ep_strict(m: Annotated[StrictQueryModel, Query()]) -> dict[str, int]:
        return {"page": m.page}

    @app.get("/q-required")
    def ep_required(m: Annotated[RequiredFieldQueryModel, Query()]) -> dict[str, str]:
        return {"req_field": m.req_field}

    @app.get("/q-optional")
    def ep_optional(
        m: Annotated[OptionalQueryModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"is_none": m is None, "val": m.model_dump() if m is not None else None}

    client = TestClient(app)

    # 1) default_factory fresh mutable instance per empty-query request
    r_f1 = client.get("/q-factory")
    r_f2 = client.get("/q-factory")
    assert r_f1.status_code == 200 and r_f2.status_code == 200
    assert r_f1.json() == {"tags": ["t-1"], "seq_id": 1}
    assert r_f2.json() == {"tags": ["t-2"], "seq_id": 2}

    # 2) model_validator runs even on empty query_string
    mv_events.clear()
    r_mv = client.get("/q-validated")
    assert r_mv.status_code == 200
    assert r_mv.json() == {"limit": 10, "marker": "validated:10"}
    assert mv_events == ["before", "after"]

    # 3) extra="forbid": 200 on empty query_string, 422 on unknown param
    assert client.get("/q-strict").json() == {"page": 1}
    r_strict_bad = client.get("/q-strict?unknown=1")
    assert r_strict_bad.status_code == 422
    assert r_strict_bad.json()["detail"][0]["type"] == "extra_forbidden"
    assert r_strict_bad.json()["detail"][0]["loc"] == ["query", "unknown"]

    # 4) Missing required field on empty query_string -> exact 422 loc
    r_req_bad = client.get("/q-required")
    assert r_req_bad.status_code == 422
    assert r_req_bad.json()["detail"][0]["type"] == "missing"
    assert r_req_bad.json()["detail"][0]["loc"] == ["query", "req_field"]

    # 5) Optional[ParamModel] returns None on empty query_string, model when field provided
    r_opt_empty = client.get("/q-optional")
    assert r_opt_empty.status_code == 200
    assert r_opt_empty.json() == {"is_none": True, "val": None}

    r_opt_set = client.get("/q-optional?limit=25")
    assert r_opt_set.status_code == 200
    assert r_opt_set.json() == {
        "is_none": False,
        "val": {"q": "default-q", "limit": 25},
    }


def test_s7_custom_request_websocket_subclasses_and_preset_cached_attrs() -> None:
    class _CustomRequest(Request):
        @property
        def headers(self) -> Headers:
            return Headers({"x-custom": "hdr-from-subclass"})

        @property
        def query_params(self) -> QueryParams:
            return QueryParams("q=query-from-subclass")

        @property
        def path_params(self) -> dict[str, Any]:
            return {"item_id": "path-from-subclass"}

    class _CustomWebSocket(WebSocket):
        @property
        def headers(self) -> Headers:
            return Headers({"x-custom": "ws-hdr-subclass"})

        @property
        def query_params(self) -> QueryParams:
            return QueryParams("q=ws-query-subclass")

        @property
        def path_params(self) -> dict[str, Any]:
            return {"item_id": "ws-path-subclass"}

    class _CustomRoute(APIRoute):
        def get_route_handler(
            self,
        ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            original_handler = super().get_route_handler()

            async def _custom_handler(request: Request) -> Response:
                custom_req = _CustomRequest(
                    request.scope, request.receive, request._send
                )
                return await original_handler(custom_req)

            return _custom_handler

    # 1) Custom Request subclass via custom APIRoute over HTTP
    app = FastAPI()
    app.router.route_class = _CustomRoute

    @app.get("/sub/{item_id}")
    async def ep_sub(
        item_id: str,
        q: Annotated[str, Query()],
        x_custom: Annotated[str, Header()],
    ) -> dict[str, str]:
        return {"item_id": item_id, "q": q, "x_custom": x_custom}

    r = TestClient(app).get(
        "/sub/raw-path?q=raw-query", headers={"x-custom": "raw-header"}
    )
    assert r.status_code == 200
    assert r.json() == {
        "item_id": "path-from-subclass",
        "q": "query-from-subclass",
        "x_custom": "hdr-from-subclass",
    }

    # 2) Direct solve_dependencies on custom Request subclass, custom WebSocket subclass,
    #    and standard Request with pre-set request._headers / request._query_params
    def target_ep(
        item_id: str,
        q: Annotated[str, Query()],
        x_custom: Annotated[str, Header()],
    ) -> dict[str, str]:
        return {"item_id": item_id, "q": q, "x_custom": x_custom}

    dependant = get_dependant(path="/sub/{item_id}", call=target_ep)

    async def _run() -> None:
        # 2a) Custom Request subclass
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            scope = _make_http_scope(
                path="/sub/raw",
                query_string=b"q=raw",
                headers=[(b"x-custom", b"raw")],
                path_params={"item_id": "raw"},
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_req = await solve_dependencies(
                request=_CustomRequest(scope),
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_req.errors == []
            assert solved_req.values == {
                "item_id": "path-from-subclass",
                "q": "query-from-subclass",
                "x_custom": "hdr-from-subclass",
            }

        # 2b) Custom WebSocket subclass
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            ws_scope: dict[str, Any] = {
                "type": "websocket",
                "asgi": {"version": "3.0"},
                "scheme": "ws",
                "path": "/sub/raw",
                "query_string": b"q=raw",
                "headers": [(b"x-custom", b"raw")],
                "path_params": {"item_id": "raw"},
                "fastapi_inner_astack": req_stack,
                "fastapi_function_astack": fn_stack,
            }

            async def _ws_receive() -> Message:
                return {"type": "websocket.connect"}

            async def _ws_send(message: Message) -> None:
                _ = message

            ws = _CustomWebSocket(ws_scope, receive=_ws_receive, send=_ws_send)
            solved_ws = await solve_dependencies(
                request=ws,
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_ws.errors == []
            assert solved_ws.values == {
                "item_id": "ws-path-subclass",
                "q": "ws-query-subclass",
                "x_custom": "ws-hdr-subclass",
            }

        # 2c) Standard Request with pre-set _headers and _query_params differing from scope
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/sub/real-id",
                query_string=b"q=stale-scope-query",
                headers=[(b"x-custom", b"stale-scope-hdr")],
                path_params={"item_id": "real-id"},
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            req._headers = Headers({"x-custom": "preset-hdr-cache"})
            req._query_params = QueryParams("q=preset-query-cache")
            solved_preset = await solve_dependencies(
                request=req,
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_preset.errors == []
            assert solved_preset.values == {
                "item_id": "real-id",
                "q": "preset-query-cache",
                "x_custom": "preset-hdr-cache",
            }

    anyio.run(_run, backend="asyncio")


def test_s7_header_default_factory_on_post_put_patch_json_and_patch_plain_str_header() -> (
    None
):
    app = FastAPI()
    factory_seq = 0

    def next_token() -> str:
        nonlocal factory_seq
        factory_seq += 1
        return f"tok-{factory_seq}"

    def fresh_bag() -> list[str]:
        return []

    class BodyPayload(BaseModel):
        name: str

    def dep_factory_headers(
        request: Request,
        x_gen: Annotated[str, Header(default_factory=next_token)],
        x_bag: Annotated[list[str], Header(default_factory=fresh_bag)],
    ) -> dict[str, Any]:
        x_bag.append(x_gen)
        return {
            "gen": x_gen,
            "bag": x_bag,
            "has_cached_headers": hasattr(request, "_headers"),
        }

    def dep_plain_patch_headers(
        request: Request,
        x_tenant_id: Annotated[str, Header()] = "default-patch-tenant",
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {
            "tenant": x_tenant_id,
            "auth": authorization,
            "has_cached_headers": hasattr(request, "_headers"),
        }

    ep_factory_seq = 0

    def next_ep_token() -> str:
        nonlocal ep_factory_seq
        ep_factory_seq += 1
        return f"ep-tok-{ep_factory_seq}"

    @app.post("/factory-json")
    async def ep_post_factory(
        payload: BodyPayload,
        info: Annotated[dict[str, Any], Depends(dep_factory_headers)],
        x_ep_gen: Annotated[str, Header(default_factory=next_ep_token)],
    ) -> dict[str, Any]:
        return {"method": "POST", "name": payload.name, "ep_gen": x_ep_gen, **info}

    @app.put("/factory-json")
    async def ep_put_factory(
        payload: BodyPayload,
        info: Annotated[dict[str, Any], Depends(dep_factory_headers)],
        x_ep_gen: Annotated[str, Header(default_factory=next_ep_token)],
    ) -> dict[str, Any]:
        return {"method": "PUT", "name": payload.name, "ep_gen": x_ep_gen, **info}

    @app.patch("/factory-json")
    async def ep_patch_factory(
        payload: BodyPayload,
        info: Annotated[dict[str, Any], Depends(dep_factory_headers)],
        x_ep_gen: Annotated[str, Header(default_factory=next_ep_token)],
    ) -> dict[str, Any]:
        return {"method": "PATCH", "name": payload.name, "ep_gen": x_ep_gen, **info}

    @app.patch("/plain-patch")
    async def ep_patch_plain(
        payload: BodyPayload,
        info: Annotated[dict[str, Any], Depends(dep_plain_patch_headers)],
    ) -> dict[str, Any]:
        return {"name": payload.name, **info}

    client = TestClient(app)

    # 1) Omitted Header(default_factory=...) on POST/PUT/PATCH JSON routes (request._headers pre-populated)
    for idx, method in enumerate(("POST", "PUT", "PATCH"), start=1):
        r_omit = client.request(method, "/factory-json", json={"name": f"item-{idx}"})
        assert r_omit.status_code == 200
        assert r_omit.json() == {
            "method": method,
            "name": f"item-{idx}",
            "ep_gen": f"ep-tok-{idx}",
            "gen": f"tok-{idx}",
            "bag": [f"tok-{idx}"],
            "has_cached_headers": True,
        }
    assert factory_seq == 3
    assert ep_factory_seq == 3

    # 2) Supplied header on POST/PUT/PATCH MUST NOT call default_factory
    for method in ("POST", "PUT", "PATCH"):
        r_sup = client.request(
            method,
            "/factory-json",
            headers={
                "X-Gen": f"supplied-{method}",
                "X-Ep-Gen": f"ep-supplied-{method}",
            },
            json={"name": "explicit"},
        )
        assert r_sup.status_code == 200
        assert r_sup.json() == {
            "method": method,
            "name": "explicit",
            "ep_gen": f"ep-supplied-{method}",
            "gen": f"supplied-{method}",
            "bag": [f"supplied-{method}"],
            "has_cached_headers": True,
        }
    assert factory_seq == 3
    assert ep_factory_seq == 3

    # 3) PATCH plain-str header (case-insensitive + absent default + pre-populated _headers)
    r_patch_set = client.patch(
        "/plain-patch",
        headers={"X-TENANT-ID": "t-patch", "Authorization": "Bearer patch-tok"},
        json={"name": "delta"},
    )
    assert r_patch_set.status_code == 200
    assert r_patch_set.json() == {
        "name": "delta",
        "tenant": "t-patch",
        "auth": "Bearer patch-tok",
        "has_cached_headers": True,
    }

    r_patch_def = client.patch("/plain-patch", json={"name": "delta-def"})
    assert r_patch_def.status_code == 200
    assert r_patch_def.json() == {
        "name": "delta-def",
        "tenant": "default-patch-tenant",
        "auth": None,
        "has_cached_headers": True,
    }


def test_s7_preset_non_headers_mapping_and_header_validate_default_true() -> None:
    # Part 1: Pre-set non-Headers Mapping (dict & MappingProxyType) on request._headers
    factory_calls = 0

    def next_fac() -> str:
        nonlocal factory_calls
        factory_calls += 1
        return f"fac-{factory_calls}"

    def hdr_ep(
        x_plain: Annotated[str, Header()],
        x_fac: Annotated[str, Header(default_factory=next_fac)],
        x_def: Annotated[str, Header()] = "fallback-def",
        x_tags: Annotated[list[str] | None, Header()] = None,
    ) -> dict[str, Any]:
        return {
            "x_plain": x_plain,
            "x_def": x_def,
            "x_fac": x_fac,
            "x_tags": x_tags,
        }

    dependant = get_dependant(path="/non-hdr-map", call=hdr_ep)

    async def _run_mapping() -> None:
        nonlocal factory_calls
        factory_calls = 0
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            # 1a) Plain dict pre-set on request._headers (including list[str] value)
            req_dict = _make_http_request(
                path="/non-hdr-map",
                headers=[(b"x-plain", b"stale-scope")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            req_dict.__dict__["_headers"] = {
                "x-plain": "from-plain-dict",
                "x-tags": ["t1", "t2"],
            }
            s_dict = await solve_dependencies(
                request=req_dict,
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_dict.errors == []
            assert s_dict.values == {
                "x_plain": "from-plain-dict",
                "x_def": "fallback-def",
                "x_fac": "fac-1",
                "x_tags": ["t1", "t2"],
            }

            # 1b) MappingProxyType pre-set on request._headers
            req_proxy = _make_http_request(
                path="/non-hdr-map",
                headers=[(b"x-plain", b"stale-scope")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            req_proxy.__dict__["_headers"] = MappingProxyType(
                {"x-plain": "from-proxy", "x-def": "proxy-def"}
            )
            s_proxy = await solve_dependencies(
                request=req_proxy,
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_proxy.errors == []
            assert s_proxy.values == {
                "x_plain": "from-proxy",
                "x_def": "proxy-def",
                "x_fac": "fac-2",
                "x_tags": None,
            }

            # 1c) Empty plain dict pre-set on request._headers MUST NOT fall back to
            #     scope["headers"] even when scope["headers"] has matching keys
            req_empty = _make_http_request(
                path="/non-hdr-map",
                headers=[(b"x-plain", b"stale-scope"), (b"x-def", b"stale-def")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            req_empty.__dict__["_headers"] = {}
            s_empty = await solve_dependencies(
                request=req_empty,
                dependant=dependant,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert len(s_empty.errors) == 1
            assert s_empty.errors[0]["type"] == "missing"
            assert s_empty.errors[0]["loc"] == ("header", "x-plain")
            assert s_empty.values["x_def"] == "fallback-def"
            assert s_empty.values["x_fac"] == "fac-3"

    anyio.run(_run_mapping, backend="asyncio")

    # Part 2: Header with validate_default=True (coercion, failure, contrast, default_factory,
    # plain int coercion on GET & POST JSON)
    app = FastAPI()
    fac_val = "ab"

    def dynamic_hdr_factory() -> str:
        return fac_val

    def raw_int_str_factory() -> Any:
        return "42"

    class _VdBody(BaseModel):
        ok: bool = True

    @app.get("/vd-coerce")
    def ep_vd_coerce(
        x_up: Annotated[
            str, AfterValidator(str.upper), Header(validate_default=True)
        ] = "hello",
    ) -> dict[str, str]:
        return {"x_up": x_up}

    @app.get("/vd-fail")
    def ep_vd_fail(
        x_short_def: Annotated[
            str, Header(min_length=5, validate_default=True)
        ] = "abc",
    ) -> dict[str, str]:
        return {"x_short_def": x_short_def}

    @app.get("/vd-false-contrast")
    def ep_vd_false(
        x_short_def: Annotated[str, Header(min_length=5)] = "abc",
    ) -> dict[str, str]:
        return {"x_short_def": x_short_def}

    @app.get("/vd-factory")
    def ep_vd_factory(
        x_fac_vd: Annotated[
            str,
            Header(
                default_factory=dynamic_hdr_factory,
                min_length=5,
                validate_default=True,
            ),
        ],
    ) -> dict[str, str]:
        return {"x_fac_vd": x_fac_vd}

    @app.get("/vd-plain-int")
    def ep_vd_plain_int(
        x_num: Annotated[
            int, Header(default_factory=raw_int_str_factory, validate_default=True)
        ],
    ) -> dict[str, Any]:
        return {"x_num": x_num, "type": type(x_num).__name__}

    @app.post("/vd-plain-int-post")
    def ep_vd_plain_int_post(
        _body: _VdBody,
        x_num: Annotated[
            int, Header(default_factory=raw_int_str_factory, validate_default=True)
        ],
    ) -> dict[str, Any]:
        return {"x_num": x_num, "type": type(x_num).__name__}

    @app.get("/vd-plain-int-false")
    def ep_vd_plain_int_false(
        x_num: Annotated[int, Header(default_factory=raw_int_str_factory)],
    ) -> dict[str, Any]:
        return {"x_num": x_num, "type": type(x_num).__name__}

    client = TestClient(app)

    r_coerce = client.get("/vd-coerce")
    assert r_coerce.status_code == 200
    assert r_coerce.json() == {"x_up": "HELLO"}

    r_fail = client.get("/vd-fail")
    assert r_fail.status_code == 422
    assert r_fail.json()["detail"][0]["type"] == "string_too_short"
    assert r_fail.json()["detail"][0]["loc"] == ["header", "x-short-def"]

    r_fail_supplied = client.get("/vd-fail", headers={"X-Short-Def": "valid-1"})
    assert r_fail_supplied.status_code == 200
    assert r_fail_supplied.json() == {"x_short_def": "valid-1"}

    r_contrast = client.get("/vd-false-contrast")
    assert r_contrast.status_code == 200
    assert r_contrast.json() == {"x_short_def": "abc"}

    fac_val = "ab"
    r_fac_bad = client.get("/vd-factory")
    assert r_fac_bad.status_code == 422
    assert r_fac_bad.json()["detail"][0]["type"] == "string_too_short"
    assert r_fac_bad.json()["detail"][0]["loc"] == ["header", "x-fac-vd"]

    fac_val = "valid-tok"
    r_fac_ok = client.get("/vd-factory")
    assert r_fac_ok.status_code == 200
    assert r_fac_ok.json() == {"x_fac_vd": "valid-tok"}

    assert client.get("/vd-plain-int").json() == {"x_num": 42, "type": "int"}
    assert client.post("/vd-plain-int-post", json={"ok": True}).json() == {
        "x_num": 42,
        "type": "int",
    }
    assert client.get("/vd-plain-int-false").json() == {"x_num": "42", "type": "str"}


def test_s7_optional_param_model_non_empty_vs_empty_query_string() -> None:
    class OptIgnoreModel(BaseModel):
        q: str = "def-q"
        limit: int = 5

    class OptForbidModel(BaseModel):
        model_config = ConfigDict(extra="forbid")
        q: str = "def-q"
        limit: int = 5

    class OptAllowModel(BaseModel):
        model_config = ConfigDict(extra="allow")
        q: str = "def-q"

    class OptRequiredFieldModel(BaseModel):
        req: str
        opt: str = "def-opt"

    app = FastAPI()

    @app.get("/opt-ignore")
    def ep_ignore(
        m: Annotated[OptIgnoreModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"val": m.model_dump() if m is not None else None}

    @app.get("/opt-forbid")
    def ep_forbid(
        m: Annotated[OptForbidModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"val": m.model_dump() if m is not None else None}

    @app.get("/opt-allow")
    def ep_allow(
        m: Annotated[OptAllowModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"val": m.model_dump() if m is not None else None}

    @app.get("/opt-req")
    def ep_req(
        m: Annotated[OptRequiredFieldModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"val": m.model_dump() if m is not None else None}

    opt_mv_calls = 0
    opt_fac_calls = 0

    def next_opt_tag() -> str:
        nonlocal opt_fac_calls
        opt_fac_calls += 1
        return f"ftag-{opt_fac_calls}"

    class OptAliasedValidatedModel(BaseModel):
        q: str = Field(default="def-q", alias="search")
        tag: str = Field(default_factory=next_opt_tag)

        @model_validator(mode="after")
        def _count(self) -> "OptAliasedValidatedModel":
            nonlocal opt_mv_calls
            opt_mv_calls += 1
            return self

    @app.get("/opt-aliased")
    def ep_aliased(
        m: Annotated[OptAliasedValidatedModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"val": m.model_dump() if m is not None else None}

    client = TestClient(app)

    # 1) extra="ignore": empty and non-empty unrelated both yield None; matching builds model
    assert client.get("/opt-ignore").json() == {"val": None}
    assert client.get("/opt-ignore?unrelated=foo&other=2").json() == {"val": None}
    assert client.get("/opt-ignore?limit=25").json() == {
        "val": {"q": "def-q", "limit": 25}
    }
    assert client.get("/opt-ignore?limit=25&unrelated=foo").json() == {
        "val": {"q": "def-q", "limit": 25}
    }

    # 2) extra="forbid": empty -> None, non-empty unrelated -> 422 extra_forbidden
    assert client.get("/opt-forbid").json() == {"val": None}
    r_forbid_bad = client.get("/opt-forbid?unrelated=foo")
    assert r_forbid_bad.status_code == 422
    assert r_forbid_bad.json()["detail"][0]["type"] == "extra_forbidden"
    assert r_forbid_bad.json()["detail"][0]["loc"] == ["query", "unrelated"]
    assert client.get("/opt-forbid?limit=9").json() == {
        "val": {"q": "def-q", "limit": 9}
    }

    # 3) extra="allow": empty -> None, non-empty unrelated -> model populated with extra field
    assert client.get("/opt-allow").json() == {"val": None}
    assert client.get("/opt-allow?unrelated=foo").json() == {
        "val": {"q": "def-q", "unrelated": "foo"}
    }

    # 4) Required field inside Optional[ParamModel]: empty/unrelated -> None, partial -> 422 missing
    assert client.get("/opt-req").json() == {"val": None}
    assert client.get("/opt-req?unrelated=1").json() == {"val": None}
    r_req_partial = client.get("/opt-req?opt=custom")
    assert r_req_partial.status_code == 422
    assert r_req_partial.json()["detail"][0]["type"] == "missing"
    assert r_req_partial.json()["detail"][0]["loc"] == ["query", "req"]
    assert client.get("/opt-req?req=hello").json() == {
        "val": {"req": "hello", "opt": "def-opt"}
    }

    # 5) Aliased + model_validator + default_factory: neither validator nor factory runs
    #    on empty or non-matching (even unaliased ?q=...) query strings; ?search=... runs both
    opt_mv_calls = 0
    opt_fac_calls = 0
    assert client.get("/opt-aliased").json() == {"val": None}
    assert client.get("/opt-aliased?unrelated=1").json() == {"val": None}
    assert client.get("/opt-aliased?q=ignored-unaliased").json() == {"val": None}
    assert opt_mv_calls == 0 and opt_fac_calls == 0

    assert client.get("/opt-aliased?search=matched").json() == {
        "val": {"q": "matched", "tag": "ftag-1"}
    }
    assert opt_mv_calls == 1 and opt_fac_calls == 1


# ===========================================================================
# S8 — Lazy Response, BackgroundTasks, SecurityScopes, dataclasses.replace, TelemetryData
# ===========================================================================


def test_s8_lazy_response_direct_and_propagation_json_streaming_jsonl_sse() -> None:
    # 1) Direct solve_dependencies: _response is None when unused, lazy on .response
    def dep_plain() -> str:
        return "plain"

    def dep_with_resp(response: Response) -> str:
        response.headers["X-Sub"] = "yes"
        return "with-resp"

    def ep_plain(v: Annotated[str, Depends(dep_plain)]) -> dict[str, str]:
        return {"v": v}

    def ep_resp(v: Annotated[str, Depends(dep_with_resp)]) -> dict[str, str]:
        return {"v": v}

    d_plain = get_dependant(path="/plain", call=ep_plain)
    d_resp = get_dependant(path="/resp", call=ep_resp)

    async def _run_direct() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/plain", request_stack=req_stack, function_stack=fn_stack
            )
            solved_unused = await solve_dependencies(
                request=req,
                dependant=d_plain,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_unused.errors == []
            assert solved_unused._response is None
            materialized = solved_unused.response
            assert isinstance(materialized, Response)
            assert solved_unused._response is materialized
            assert materialized.status_code is None
            assert "content-length" not in materialized.headers

            solved_used = await solve_dependencies(
                request=req,
                dependant=d_resp,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_used.errors == []
            assert solved_used._response is not None
            assert solved_used._response.headers["x-sub"] == "yes"

    anyio.run(_run_direct, backend="asyncio")

    # 2) Sub-dep headers/cookies/status propagate to JSON, raw StreamingResponse, JSONL, and SSE
    app = FastAPI()

    def mutate_response_dep(response: Response) -> str:
        response.headers["X-Dep-Hdr"] = "propagated"
        response.set_cookie("dep_cookie", "val42")
        response.status_code = 201
        return "ok"

    @app.get("/json")
    def route_json(_d: Annotated[str, Depends(mutate_response_dep)]) -> dict[str, str]:
        return {"kind": "json"}

    @app.get("/raw-stream", response_class=StreamingResponse)
    async def route_raw_stream(
        _d: Annotated[str, Depends(mutate_response_dep)],
    ) -> AsyncIterator[bytes]:
        yield b"chunk-1\n"

    @app.get("/jsonl")
    async def route_jsonl(
        _d: Annotated[str, Depends(mutate_response_dep)],
    ) -> AsyncIterator[dict[str, str]]:
        yield {"kind": "jsonl"}

    @app.get("/sse", response_class=EventSourceResponse)
    async def route_sse(
        _d: Annotated[str, Depends(mutate_response_dep)],
    ) -> AsyncIterator[dict[str, str]]:
        yield {"kind": "sse"}

    client = TestClient(app)
    for path, expected_body in [
        ("/json", b'{"kind":"json"}'),
        ("/raw-stream", b"chunk-1\n"),
        ("/jsonl", b'{"kind":"jsonl"}\n'),
        ("/sse", b'data: {"kind":"sse"}\n\n'),
    ]:
        r = client.get(path)
        assert r.status_code == 201, f"Wrong status for {path}"
        assert r.headers["x-dep-hdr"] == "propagated"
        assert "dep_cookie=val42" in r.headers["set-cookie"]
        assert r.content == expected_body


def test_s8_shared_background_tasks_across_subdeps_and_endpoint() -> None:
    app = FastAPI()
    bg_ids: list[int] = []
    ran: list[str] = []

    def dep_1(bg: BackgroundTasks) -> BackgroundTasks:
        bg_ids.append(id(bg))
        bg.add_task(ran.append, "dep1")
        return bg

    def dep_2(
        bg: BackgroundTasks,
        bg1: Annotated[BackgroundTasks, Depends(dep_1)],
    ) -> BackgroundTasks:
        assert bg is bg1
        bg_ids.append(id(bg))
        bg.add_task(ran.append, "dep2")
        return bg

    @app.get("/shared-bg")
    def ep(
        bg: BackgroundTasks,
        bg1: Annotated[BackgroundTasks, Depends(dep_1)],
        bg2: Annotated[BackgroundTasks, Depends(dep_2)],
    ) -> dict[str, bool]:
        bg_ids.append(id(bg))
        bg.add_task(ran.append, "endpoint")
        return {"same_all": bg is bg1 and bg is bg2}

    r = TestClient(app).get("/shared-bg")
    assert r.status_code == 200
    assert r.json() == {"same_all": True}
    assert len(set(bg_ids)) == 1
    assert ran == ["dep1", "dep2", "endpoint"]


def test_s8_security_scopes_order_mutation_isolation_and_scope_cache_key() -> None:
    app = FastAPI()
    calls: list[list[str]] = []

    async def inner_sec(security_scopes: SecurityScopes) -> dict[str, Any]:
        snapshot = list(security_scopes.scopes)
        scope_str = security_scopes.scope_str
        calls.append(snapshot)
        # Mutate in-place to verify mutation isolation across requests
        security_scopes.scopes.append("TAMPERED")
        security_scopes.scopes.clear()
        return {"call": len(calls), "scopes": snapshot, "scope_str": scope_str}

    async def mid_sec(
        security_scopes: SecurityScopes,
        inner: Annotated[
            dict[str, Any], Security(inner_sec, scopes=["read", "delete"])
        ],
    ) -> dict[str, Any]:
        mid_snapshot = list(security_scopes.scopes)
        mid_scope_str = security_scopes.scope_str
        security_scopes.scopes.append("MID_TAMPERED")
        return {
            **inner,
            "mid_scopes": mid_snapshot,
            "mid_scope_str": mid_scope_str,
        }

    async def outer_sec(
        mid: Annotated[dict[str, Any], Security(mid_sec, scopes=["admin", "write"])],
    ) -> dict[str, Any]:
        return mid

    @app.get("/scopes-order")
    async def ep_order(
        res: Annotated[dict[str, Any], Security(outer_sec, scopes=["read", "admin"])],
    ) -> dict[str, Any]:
        return res

    @app.get("/scopes-cache-key")
    async def ep_cache_key(
        r_only: Annotated[dict[str, Any], Security(inner_sec, scopes=["read"])],
        rw: Annotated[dict[str, Any], Security(inner_sec, scopes=["read", "write"])],
        wr: Annotated[dict[str, Any], Security(inner_sec, scopes=["write", "read"])],
    ) -> dict[str, Any]:
        return {"r_only": r_only, "rw": rw, "wr": wr, "rw_same_as_wr": rw is wr}

    client = TestClient(app)

    # 1) Deduplicated insertion order & sequential mutation isolation:
    # - 2-level (mid_sec): parent=["read", "admin"], own=["admin", "write"] ->
    #   _get_oauth_scopes deduplicates own against parent -> ["read", "admin", "write"].
    # - 3-level (inner_sec): get_dependant passes parent=parent_oauth_scopes+own_oauth_scopes
    #   (["read", "admin", "admin", "write"]), and _get_oauth_scopes deduplicates inner's own
    #   ["read", "delete"] against that parent -> ["read", "admin", "admin", "write", "delete"].
    calls.clear()
    r1 = client.get("/scopes-order")
    r2 = client.get("/scopes-order")
    expected_mid_scopes = ["read", "admin", "write"]
    expected_inner_scopes = ["read", "admin", "admin", "write", "delete"]
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json()["mid_scopes"] == expected_mid_scopes
    assert r1.json()["mid_scope_str"] == "read admin write"
    assert r1.json()["scopes"] == expected_inner_scopes
    assert r1.json()["scope_str"] == "read admin admin write delete"
    assert r2.json()["mid_scopes"] == expected_mid_scopes
    assert r2.json()["scopes"] == expected_inner_scopes
    assert r2.json()["scope_str"] == "read admin admin write delete"

    # 2) Scope-aware cache key: ["read"] != ["read", "write"] == ["write", "read"]
    calls.clear()
    r_ck = client.get("/scopes-cache-key")
    assert r_ck.status_code == 200
    data = r_ck.json()
    assert data["r_only"]["scopes"] == ["read"]
    assert data["rw"]["scopes"] == ["read", "write"]
    assert data["wr"]["scopes"] == ["read", "write"]
    assert data["rw_same_as_wr"] is True
    assert len(calls) == 2

    # 3) Concurrent mutation isolation across 12 overlapping tasks
    async def _run_concurrent() -> None:
        results: list[tuple[list[str], list[str]]] = []
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as aclient:

            async def _hit() -> None:
                resp = await aclient.get("/scopes-order")
                assert resp.status_code == 200
                body = resp.json()
                results.append((body["mid_scopes"], body["scopes"]))

            async with anyio.create_task_group() as tg:
                for _ in range(12):
                    tg.start_soon(_hit)

        assert len(results) == 12
        assert all(
            mid_s == expected_mid_scopes and inner_s == expected_inner_scopes
            for mid_s, inner_s in results
        )

    anyio.run(_run_concurrent, backend="asyncio")


def test_s8_dataclasses_replace_logfire_parity_and_dependency_cache_keys() -> None:
    def plain_dep() -> str:
        return "plain-v"

    async def yield_req_dep() -> AsyncIterator[str]:
        yield "req-v"

    async def yield_fn_dep() -> AsyncIterator[str]:
        yield "fn-v"

    def scoped_dep(security_scopes: SecurityScopes) -> tuple[str, ...]:
        return tuple(security_scopes.scopes)

    def ep_no_resp(
        p: Annotated[str, Depends(plain_dep)],
        yr: Annotated[str, Depends(yield_req_dep)],
        yf: Annotated[str, Depends(yield_fn_dep, scope="function")],
        sc: Annotated[tuple[str, ...], Security(scoped_dep, scopes=["write", "read"])],
    ) -> dict[str, Any]:
        return {"p": p, "yr": yr, "yf": yf, "sc": sc}

    def ep_with_resp(
        p: Annotated[str, Depends(plain_dep)],
        response: Response,
    ) -> dict[str, Any]:
        return {"p": p, "response": response}

    dep_no_resp = get_dependant(path="/no-resp", call=ep_no_resp)
    dep_with_resp = get_dependant(path="/with-resp", call=ep_with_resp)

    async def _run() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/no-resp", request_stack=req_stack, function_stack=fn_stack
            )
            solved = await solve_dependencies(
                request=req,
                dependant=dep_no_resp,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved._response is None
            assert solved.dependency_cache == {
                (plain_dep, (), ""): "plain-v",
                (yield_req_dep, (), "request"): "req-v",
                (yield_fn_dep, (), "function"): "fn-v",
                (scoped_dep, ("read", "write"), ""): ("write", "read"),
            }

            # SolvedDependency.__replace__ (and copy.replace on Python 3.13+) keeps _response lazy
            replaced_dunder = solved.__replace__(
                values={**solved.values, "dunder_injected": 77}
            )
            assert isinstance(replaced_dunder, SolvedDependency)
            assert replaced_dunder._response is None
            assert solved._response is None
            assert replaced_dunder.values["dunder_injected"] == 77
            assert replaced_dunder.values["p"] == "plain-v"
            assert replaced_dunder.errors is solved.errors
            assert replaced_dunder.background_tasks is solved.background_tasks
            assert replaced_dunder.dependency_cache is solved.dependency_cache

            if sys.version_info >= (3, 13):
                replaced_copy = copy.replace(
                    solved, values={**solved.values, "copy_injected": 88}
                )
                assert isinstance(replaced_copy, SolvedDependency)
                assert replaced_copy._response is None
                assert solved._response is None
                assert replaced_copy.values["copy_injected"] == 88
                assert replaced_copy.values["p"] == "plain-v"
                assert replaced_copy.errors is solved.errors
                assert replaced_copy.background_tasks is solved.background_tasks
                assert replaced_copy.dependency_cache is solved.dependency_cache

            # dataclasses.replace (logfire pattern) returns a valid SolvedDependency
            # with updated values and Response field parity
            replaced = dataclasses.replace(
                solved, values={**solved.values, "injected": 99}
            )
            assert isinstance(replaced, SolvedDependency)
            assert isinstance(replaced.response, Response)
            assert replaced.values["injected"] == 99
            assert replaced.values["p"] == "plain-v"
            assert replaced.errors is solved.errors
            assert replaced.background_tasks is solved.background_tasks
            assert replaced.dependency_cache is solved.dependency_cache

            # When _response IS materialized, dataclasses.replace preserves that exact Response
            solved_resp = await solve_dependencies(
                request=req,
                dependant=dep_with_resp,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_resp._response is not None
            replaced_resp = dataclasses.replace(
                solved_resp, values={**solved_resp.values, "extra": True}
            )
            assert replaced_resp._response is solved_resp._response
            assert replaced_resp.values["extra"] is True

    anyio.run(_run, backend="asyncio")


def test_s8_telemetry_data_parity_success_and_validation_error() -> None:
    span_exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider(shutdown_on_exit=False)
    tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    metric_reader = InMemoryMetricReader()
    meter_provider = MeterProvider(
        metric_readers=[metric_reader], shutdown_on_exit=False
    )
    telemetry_cfg: TelemetryConfig = {
        "tracer_provider": tracer_provider,
        "meter_provider": meter_provider,
    }
    try:
        app = FastAPI(telemetry=telemetry_cfg)
        captured_val_errors: list[Any] = []

        @app.exception_handler(RequestValidationError)
        async def _val_handler(
            request: Request, exc: RequestValidationError
        ) -> JSONResponse:
            _ = request
            td = get_telemetry_data()
            assert td is not None
            assert td.errors is not None
            captured_val_errors.extend(td.errors)
            return JSONResponse(status_code=422, content={"detail": exc.errors()})

        def dep_fn(request: Request, q: Annotated[int, Query()]) -> int:
            td = get_telemetry_data()
            assert td is not None
            assert td.request is request
            assert td.values is None
            return q * 2

        @app.get("/tele")
        async def ep_tele(
            request: Request,
            doubled: Annotated[int, Depends(dep_fn)],
        ) -> dict[str, Any]:
            td = get_telemetry_data()
            assert td is not None
            assert td.request is request
            assert td.values is not None
            assert td.values["doubled"] == doubled
            assert td.errors == []
            return {"doubled": doubled}

        assert get_telemetry_data() is None
        client = TestClient(app)

        r_ok = client.get("/tele?q=5")
        assert r_ok.status_code == 200
        assert r_ok.json() == {"doubled": 10}
        assert get_telemetry_data() is None

        captured_val_errors.clear()
        r_err = client.get("/tele?q=bad")
        assert r_err.status_code == 422
        assert len(captured_val_errors) == 1
        assert captured_val_errors[0]["loc"] == ("query", "q")
        assert get_telemetry_data() is None
    finally:
        tracer_provider.shutdown()
        meter_provider.shutdown()


def test_s8_deprecated_async_exit_stack_kwarg_parity_in_solve_dependencies() -> None:
    # 1) async_exit_stack remains a required keyword-only parameter on solve_dependencies
    sig = inspect.signature(solve_dependencies)
    param = sig.parameters["async_exit_stack"]
    assert param.kind is inspect.Parameter.KEYWORD_ONLY
    assert param.default is inspect.Parameter.empty

    events: list[str] = []

    async def req_yield() -> AsyncIterator[str]:
        events.append("enter:req")
        try:
            yield "r"
        finally:
            await checkpoint()
            events.append("exit:req")

    async def fn_yield() -> AsyncIterator[str]:
        events.append("enter:fn")
        try:
            yield "f"
        finally:
            await checkpoint()
            events.append("exit:fn")

    def ep(
        r: Annotated[str, Depends(req_yield, scope="request")],
        f: Annotated[str, Depends(fn_yield, scope="function")],
    ) -> dict[str, str]:
        return {"r": r, "f": f}

    dependant = get_dependant(path="/deprecated-stack", call=ep)

    async def _run() -> None:
        # 2) Omitting async_exit_stack raises TypeError
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/deprecated-stack",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            incomplete_kwargs: dict[str, Any] = {
                "request": req,
                "dependant": dependant,
                "embed_body_fields": False,
            }
            with pytest.raises(TypeError, match="async_exit_stack"):
                await solve_dependencies(**incomplete_kwargs)

        # 3) Passing a distinct unused AsyncExitStack as async_exit_stack does NOT bind
        #    deps to it: scope["fastapi_inner_astack"] and scope["fastapi_function_astack"]
        #    govern actual teardown
        events.clear()
        req_stack = AsyncExitStack()
        fn_stack = AsyncExitStack()
        unused_stack = AsyncExitStack()
        await req_stack.__aenter__()
        await fn_stack.__aenter__()
        await unused_stack.__aenter__()
        try:
            req = _make_http_request(
                path="/deprecated-stack",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=dependant,
                async_exit_stack=unused_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved.values == {"r": "r", "f": "f"}
            assert events == ["enter:req", "enter:fn"]

            # Closing unused_stack early MUST NOT tear down either dependency
            await unused_stack.aclose()
            assert events == ["enter:req", "enter:fn"]

            # Closing fn_stack tears down ONLY the function-scoped yield dep
            await fn_stack.aclose()
            assert events == ["enter:req", "enter:fn", "exit:fn"]

            # Closing req_stack tears down ONLY the request-scoped yield dep
            await req_stack.aclose()
            assert events == ["enter:req", "enter:fn", "exit:fn", "exit:req"]
        finally:
            await unused_stack.aclose()
            await fn_stack.aclose()
            await req_stack.aclose()

        # 4) Missing scope stacks raise exact AssertionError messages on BOTH yield
        #    and zero-yield/plain dependants
        def plain_no_yield_ep() -> dict[str, str]:
            return {"ok": "yes"}

        plain_dependant = get_dependant(path="/plain-no-yield", call=plain_no_yield_ep)

        async with AsyncExitStack() as dummy_stack:
            for target_dep in (dependant, plain_dependant):
                req_no_inner = Request(_make_http_scope(path="/deprecated-stack"))
                with pytest.raises(
                    AssertionError,
                    match="fastapi_inner_astack not found in request scope",
                ):
                    await solve_dependencies(
                        request=req_no_inner,
                        dependant=target_dep,
                        async_exit_stack=dummy_stack,
                        embed_body_fields=False,
                    )

                req_no_fn = Request(
                    _make_http_scope(
                        path="/deprecated-stack", request_stack=dummy_stack
                    )
                )
                with pytest.raises(
                    AssertionError,
                    match="fastapi_function_astack not found in request scope",
                ):
                    await solve_dependencies(
                        request=req_no_fn,
                        dependant=target_dep,
                        async_exit_stack=dummy_stack,
                        embed_body_fields=False,
                    )

    anyio.run(_run, backend="asyncio")


def test_s8_nested_subdep_response_mutation_when_root_has_no_response_param() -> None:
    app = FastAPI()
    bg_ran: list[str] = []

    def leaf_resp_201(response: Response, bg: BackgroundTasks) -> str:
        response.status_code = 201
        response.headers["X-Nested-Hdr"] = "from-leaf"
        response.set_cookie("nested_cookie", "leaf42")
        bg.add_task(bg_ran.append, "leaf-201")
        return "leaf"

    def mid_dep_201(v: Annotated[str, Depends(leaf_resp_201)]) -> str:
        return f"mid:{v}"

    def leaf_resp_204(response: Response, bg: BackgroundTasks) -> str:
        response.status_code = 204
        response.headers["X-Nested-204"] = "no-content"
        response.set_cookie("nested_204", "empty")
        bg.add_task(bg_ran.append, "leaf-204")
        return "leaf204"

    def mid_dep_204(v: Annotated[str, Depends(leaf_resp_204)]) -> str:
        return f"mid:{v}"

    @app.get("/ret-none-201")
    async def ep_none_201(
        _m: Annotated[str, Depends(mid_dep_201)],
    ) -> None:
        return None

    @app.get("/ret-none-204")
    async def ep_none_204(
        _m: Annotated[str, Depends(mid_dep_204)],
    ) -> None:
        return None

    @app.get("/ret-explicit-response")
    async def ep_explicit_resp(
        _m: Annotated[str, Depends(mid_dep_201)],
    ) -> Response:
        return Response(
            content="direct-resp",
            status_code=202,
            headers={"X-Direct": "yes"},
        )

    @app.get("/ret-explicit-streaming")
    async def ep_explicit_streaming(
        _m: Annotated[str, Depends(mid_dep_201)],
    ) -> StreamingResponse:
        async def _chunks() -> AsyncIterator[bytes]:
            yield b"stream-direct\n"

        return StreamingResponse(
            _chunks(),
            status_code=206,
            headers={"X-Stream-Direct": "yes"},
            media_type="text/plain",
        )

    @app.get("/ret-gen-streaming", response_class=StreamingResponse)
    async def ep_gen_streaming(
        _m: Annotated[str, Depends(mid_dep_201)],
    ) -> AsyncIterator[bytes]:
        yield b"gen-stream-chunk\n"

    @app.get("/ret-explicit-response-with-own-bg")
    async def ep_explicit_resp_own_bg(
        _m: Annotated[str, Depends(mid_dep_201)],
    ) -> Response:
        own_bg = BackgroundTasks()
        own_bg.add_task(bg_ran.append, "own-explicit-bg")
        return Response(
            content="direct-own-bg",
            status_code=202,
            background=own_bg,
        )

    # Confirm root AND intermediate dependants genuinely declare zero Response param
    for route_path in (
        "/ret-none-201",
        "/ret-none-204",
        "/ret-explicit-response",
        "/ret-explicit-streaming",
        "/ret-gen-streaming",
        "/ret-explicit-response-with-own-bg",
    ):
        r_obj = _get_api_route(app, route_path)
        assert r_obj.dependant.response_param_name is None
        assert r_obj.dependant.dependencies[0].response_param_name is None
        assert (
            r_obj.dependant.dependencies[0].dependencies[0].response_param_name
            == "response"
        )

    client = TestClient(app)

    # 1) Endpoint returns None -> nested sub-dep 201 status, header, cookie & bg propagate
    bg_ran.clear()
    r1 = client.get("/ret-none-201")
    assert r1.status_code == 201
    assert r1.headers["x-nested-hdr"] == "from-leaf"
    assert "nested_cookie=leaf42" in r1.headers["set-cookie"]
    assert r1.content == b"null"
    assert bg_ran == ["leaf-201"]

    # 2) Endpoint returns None + nested sub-dep 204 -> empty body, header, cookie & bg propagate
    bg_ran.clear()
    r2 = client.get("/ret-none-204")
    assert r2.status_code == 204
    assert r2.headers["x-nested-204"] == "no-content"
    assert "nested_204=empty" in r2.headers["set-cookie"]
    assert r2.content == b""
    assert bg_ran == ["leaf-204"]

    # 3) Endpoint returns explicit Response -> raw_response wins (sub-dep Response not merged),
    #    but sub-dep BackgroundTasks STILL runs!
    bg_ran.clear()
    r3 = client.get("/ret-explicit-response")
    assert r3.status_code == 202
    assert r3.headers["x-direct"] == "yes"
    assert "x-nested-hdr" not in r3.headers
    assert "set-cookie" not in r3.headers
    assert r3.content == b"direct-resp"
    assert bg_ran == ["leaf-201"]

    # 4) Endpoint returns explicit StreamingResponse -> raw_response wins, bg STILL runs
    bg_ran.clear()
    r4 = client.get("/ret-explicit-streaming")
    assert r4.status_code == 206
    assert r4.headers["x-stream-direct"] == "yes"
    assert "x-nested-hdr" not in r4.headers
    assert "set-cookie" not in r4.headers
    assert r4.content == b"stream-direct\n"
    assert bg_ran == ["leaf-201"]

    # 5) Generator endpoint with response_class=StreamingResponse -> nested sub-dep
    #    status, header, cookie & bg ALL propagate!
    bg_ran.clear()
    r5 = client.get("/ret-gen-streaming")
    assert r5.status_code == 201
    assert r5.headers["x-nested-hdr"] == "from-leaf"
    assert "nested_cookie=leaf42" in r5.headers["set-cookie"]
    assert r5.content == b"gen-stream-chunk\n"
    assert bg_ran == ["leaf-201"]

    # 6) Explicit Response with its OWN background preserves own_bg (does not overwrite)
    bg_ran.clear()
    r6 = client.get("/ret-explicit-response-with-own-bg")
    assert r6.status_code == 202
    assert r6.content == b"direct-own-bg"
    assert bg_ran == ["own-explicit-bg"]


# ===========================================================================
# S9 — Dependant / ModelField Mutation, Version Isolation, & Copy Invalidation
# ===========================================================================


def test_s9_dependant_fields_slots_and_scope_version_invariant() -> None:
    expected_fields = (
        "path_params",
        "query_params",
        "header_params",
        "cookie_params",
        "body_params",
        "dependencies",
        "name",
        "call",
        "request_param_name",
        "websocket_param_name",
        "http_connection_param_name",
        "response_param_name",
        "background_tasks_param_name",
        "security_scopes_param_name",
        "own_oauth_scopes",
        "parent_oauth_scopes",
        "use_cache",
        "path",
        "scope",
        "concurrency",
        "_runtime_cache",
    )
    assert tuple(f.name for f in dataclasses.fields(Dependant)) == expected_fields
    assert Dependant.__slots__ == expected_fields

    # _DEPENDANT_SCOPE_VERSION MUST NOT change during get_dependant() construction
    # OR during runtime dependency_overrides injecting Request/Response/SecurityScopes!
    version_before = dep_models._DEPENDANT_SCOPE_VERSION

    app = FastAPI()

    def base_dep(
        request: Request,
        response: Response,
        bg: BackgroundTasks,
        security_scopes: SecurityScopes,
    ) -> dict[str, Any]:
        _ = (request, response, bg)
        return {"scopes": list(security_scopes.scopes)}

    def override_dep(
        request: Request,
        response: Response,
        security_scopes: SecurityScopes,
    ) -> dict[str, Any]:
        response.headers["X-Ovr"] = request.url.path
        return {"ovr_scopes": list(security_scopes.scopes)}

    @app.get("/ver-check")
    def ep_ver(
        val: Annotated[dict[str, Any], Security(base_dep, scopes=["read"])],
    ) -> dict[str, Any]:
        return val

    # Direct get_dependant call as well
    _ = get_dependant(path="/ver-check", call=ep_ver)
    assert dep_models._DEPENDANT_SCOPE_VERSION == version_before

    # Runtime override using Request/Response/SecurityScopes
    app.dependency_overrides[base_dep] = override_dep
    try:
        r = TestClient(app).get("/ver-check")
        assert r.status_code == 200
        assert r.json() == {"ovr_scopes": ["read"]}
        assert r.headers["x-ovr"] == "/ver-check"
    finally:
        app.dependency_overrides.clear()

    assert dep_models._DEPENDANT_SCOPE_VERSION == version_before


def test_s9_post_warmup_dependant_and_model_field_mutations_take_effect() -> None:
    # 1) dep.call mutation (sync -> new sync, sync -> async, sync -> yield)
    app_call = FastAPI()
    yield_log: list[str] = []

    def orig_call() -> str:
        return "v1"

    def new_sync_call() -> str:
        return "v2-sync"

    async def new_async_call() -> str:
        await checkpoint()
        return "v3-async"

    async def new_yield_call() -> AsyncIterator[str]:
        yield_log.append("enter")
        try:
            yield "v4-yield"
        finally:
            yield_log.append("exit")

    @app_call.get("/mut-call")
    async def ep_call(v: Annotated[str, Depends(orig_call)]) -> dict[str, str]:
        return {"v": v}

    client_call = TestClient(app_call)
    route_call = _get_api_route(app_call, "/mut-call")
    sub_call = route_call.dependant.dependencies[0]

    assert client_call.get("/mut-call").json() == {"v": "v1"}
    sub_call.call = new_sync_call
    assert client_call.get("/mut-call").json() == {"v": "v2-sync"}
    sub_call.call = new_async_call
    assert client_call.get("/mut-call").json() == {"v": "v3-async"}
    sub_call.call = new_yield_call
    assert client_call.get("/mut-call").json() == {"v": "v4-yield"}
    assert yield_log == ["enter", "exit"]

    # 2) dep.name mutation (direct solve_dependencies reflects renamed kwarg)
    def dep_n() -> str:
        return "named-val"

    def ep_n(alpha: Annotated[str, Depends(dep_n)]) -> str:
        return alpha

    d_name = get_dependant(path="/mut-name", call=ep_n)

    async def _run_name_mut() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/mut-name", request_stack=req_stack, function_stack=fn_stack
            )
            s1 = await solve_dependencies(
                request=req,
                dependant=d_name,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s1.values == {"alpha": "named-val"}
            d_name.dependencies[0].name = "beta"
            s2 = await solve_dependencies(
                request=req,
                dependant=d_name,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s2.values == {"beta": "named-val"}

    anyio.run(_run_name_mut, backend="asyncio")

    # 3) dep.use_cache mutation (True -> False on warmed diamond causes 2x execution)
    app_uc = FastAPI()
    uc_count = 0

    def uc_leaf() -> int:
        nonlocal uc_count
        uc_count += 1
        return uc_count

    @app_uc.get("/mut-uc")
    def ep_uc(
        a: Annotated[int, Depends(uc_leaf)],
        b: Annotated[int, Depends(uc_leaf)],
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    client_uc = TestClient(app_uc)
    route_uc = _get_api_route(app_uc, "/mut-uc")
    uc_count = 0
    assert client_uc.get("/mut-uc").json() == {"a": 1, "b": 1}
    assert uc_count == 1
    route_uc.dependant.dependencies[1].use_cache = False
    uc_count = 0
    assert client_uc.get("/mut-uc").json() == {"a": 1, "b": 2}
    assert uc_count == 2

    # 4) dep.scope mutation ("request" -> "function" on warmed yield dep)
    app_sc = FastAPI()
    sc_events: list[str] = []

    async def scoped_yield() -> AsyncIterator[dict[str, bool]]:
        st = {"open": True}
        sc_events.append("enter")
        try:
            yield st
        finally:
            st["open"] = False
            sc_events.append("exit")

    @app_sc.get("/mut-scope")
    async def ep_sc(
        st: Annotated[dict[str, bool], Depends(scoped_yield, scope="request")],
        bg: BackgroundTasks,
    ) -> dict[str, bool]:
        sc_events.append("endpoint")
        bg.add_task(lambda: sc_events.append(f"bg(open={st['open']})"))
        return {"open": st["open"]}

    client_sc = TestClient(app_sc)
    route_sc = _get_api_route(app_sc, "/mut-scope")

    sc_events.clear()
    assert client_sc.get("/mut-scope").status_code == 200
    assert sc_events == ["enter", "endpoint", "bg(open=True)", "exit"]

    route_sc.dependant.dependencies[0].scope = "function"
    sc_events.clear()
    assert client_sc.get("/mut-scope").status_code == 200
    assert sc_events == ["enter", "endpoint", "exit", "bg(open=False)"]

    # 5) dep.dependencies.append(...) AND dep.dependencies[0] = ... on warmed route
    app_deps = FastAPI()
    dep_log: list[str] = []

    def sub_initial() -> str:
        dep_log.append("initial")
        return "init"

    def sub_appended() -> str:
        dep_log.append("appended")
        return "app"

    def sub_replaced() -> str:
        dep_log.append("replaced")
        return "rep"

    def zero_input_parent() -> str:
        dep_log.append("parent")
        return "p"

    @app_deps.get("/mut-deps")
    def ep_deps(
        p: Annotated[str, Depends(zero_input_parent)],
        s: Annotated[str, Depends(sub_initial)],
    ) -> dict[str, str]:
        return {"p": p, "s": s}

    client_deps = TestClient(app_deps)
    route_deps = _get_api_route(app_deps, "/mut-deps")
    parent_dep = route_deps.dependant.dependencies[0]

    dep_log.clear()
    assert client_deps.get("/mut-deps").json() == {"p": "p", "s": "init"}
    assert dep_log == ["parent", "initial"]

    # Append parameterless child to warmed zero-input dependant
    parent_dep.dependencies.append(
        Dependant(call=sub_appended, name=None, path="/mut-deps")
    )
    dep_log.clear()
    assert client_deps.get("/mut-deps").json() == {"p": "p", "s": "init"}
    assert dep_log == ["appended", "parent", "initial"]

    # Replace dependencies[1] in place
    route_deps.dependant.dependencies[1] = Dependant(
        call=sub_replaced, name="s", path="/mut-deps"
    )
    dep_log.clear()
    assert client_deps.get("/mut-deps").json() == {"p": "p", "s": "rep"}
    assert dep_log == ["appended", "parent", "replaced"]

    # 6) dep.header_params.append(...) AND field.field_info mutation on warmed dependant
    def hdr_ep(
        x_orig: Annotated[str, Header()] = "orig-def",
    ) -> dict[str, Any]:
        return {"x_orig": x_orig}

    dep_hdr = get_dependant(path="/mut-hdr", call=hdr_ep)

    async def _run_hdr_mut() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req1 = _make_http_request(
                path="/mut-hdr",
                headers=[(b"x-orig", b"h1"), (b"x-added", b"a1")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            s1 = await solve_dependencies(
                request=req1,
                dependant=dep_hdr,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s1.errors == []
            assert s1.values == {"x_orig": "h1"}

            # Append a new header param after warmup
            added_field = create_model_field(
                name="x_added",
                type_=str,
                alias="x-added",
                field_info=params.Header(alias="x-added", annotation=str),
            )
            dep_hdr.header_params.append(added_field)
            s2 = await solve_dependencies(
                request=req1,
                dependant=dep_hdr,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s2.errors == []
            assert s2.values == {"x_orig": "h1", "x_added": "a1"}

            # Mutate field.field_info on warmed ModelField (rebind alias & make required)
            dep_hdr.header_params[0].field_info = params.Header(
                alias="x-rebound", annotation=str
            )
            req2 = _make_http_request(
                path="/mut-hdr",
                headers=[(b"x-added", b"a1")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            s3 = await solve_dependencies(
                request=req2,
                dependant=dep_hdr,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert len(s3.errors) == 1
            assert s3.errors[0]["loc"] == ("header", "x-rebound")
            assert s3.errors[0]["type"] == "missing"

            req3 = _make_http_request(
                path="/mut-hdr",
                headers=[(b"x-rebound", b"rebound-ok"), (b"x-added", b"a1")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            s4 = await solve_dependencies(
                request=req3,
                dependant=dep_hdr,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s4.errors == []
            assert s4.values == {"x_orig": "rebound-ok", "x_added": "a1"}

    anyio.run(_run_hdr_mut, backend="asyncio")

    # 7) dep.own_oauth_scopes.append(...), dep.parent_oauth_scopes.append(...),
    #    and child.security_scopes_param_name mutation
    app_oauth = FastAPI()

    def sec_child(security_scopes: SecurityScopes) -> list[str]:
        return list(security_scopes.scopes)

    @app_oauth.get("/mut-oauth")
    def ep_oauth(
        sc: Annotated[list[str], Security(sec_child, scopes=["read"])],
    ) -> dict[str, list[str]]:
        return {"sc": sc}

    client_oauth = TestClient(app_oauth)
    route_oauth = _get_api_route(app_oauth, "/mut-oauth")
    oauth_sub = route_oauth.dependant.dependencies[0]

    assert client_oauth.get("/mut-oauth").json() == {"sc": ["read"]}

    assert oauth_sub.own_oauth_scopes is not None
    oauth_sub.own_oauth_scopes.append("write")
    assert client_oauth.get("/mut-oauth").json() == {"sc": ["read", "write"]}

    assert oauth_sub.parent_oauth_scopes is not None
    oauth_sub.parent_oauth_scopes.append("root")
    assert client_oauth.get("/mut-oauth").json() == {"sc": ["root", "read", "write"]}

    # child.security_scopes_param_name mutation invalidates mid_wrapper's cache key
    # (which has parent_oauth_scopes but NO own_oauth_scopes) via _DEPENDANT_SCOPE_VERSION
    mid_calls = 0

    def child_accepting_scopes(security_scopes: Any = None) -> list[str]:
        return (
            list(security_scopes.scopes)
            if isinstance(security_scopes, SecurityScopes)
            else []
        )

    def mid_wrapper(
        c: Annotated[list[str], Depends(child_accepting_scopes)],
    ) -> list[str]:
        nonlocal mid_calls
        mid_calls += 1
        return c

    def outer_scoped(m: Annotated[list[str], Depends(mid_wrapper)]) -> list[str]:
        return m

    def ep_child_mut(
        a: Annotated[list[str], Security(outer_scoped, scopes=["s1"])],
        b: Annotated[list[str], Security(outer_scoped, scopes=["s2"])],
    ) -> dict[str, list[str]]:
        return {"a": a, "b": b}

    dep_cm = get_dependant(path="/child-mut", call=ep_child_mut)

    async def _run_child_scope_mut() -> None:
        nonlocal mid_calls
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/child-mut", request_stack=req_stack, function_stack=fn_stack
            )
            # Warmup: child does NOT use SecurityScopes yet -> mid_wrapper cache key has ()
            # so mid_wrapper runs only once across both branches ("s1" and "s2")
            mid_calls = 0
            s_before = await solve_dependencies(
                request=req,
                dependant=dep_cm,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_before.errors == []
            assert s_before.values == {"a": [], "b": []}
            assert mid_calls == 1

            # Now mutate child.security_scopes_param_name on both branches
            v_pre = dep_models._DEPENDANT_SCOPE_VERSION
            dep_cm.dependencies[0].dependencies[0].dependencies[
                0
            ].security_scopes_param_name = "security_scopes"
            dep_cm.dependencies[1].dependencies[0].dependencies[
                0
            ].security_scopes_param_name = "security_scopes"
            assert dep_models._DEPENDANT_SCOPE_VERSION == v_pre + 2

            mid_calls = 0
            s_after = await solve_dependencies(
                request=req,
                dependant=dep_cm,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_after.errors == []
            assert s_after.values == {"a": ["s1"], "b": ["s2"]}
            assert mid_calls == 2

    anyio.run(_run_child_scope_mut, backend="asyncio")


def test_s9_copy_and_deepcopy_dependant_and_subclasses_clear_runtime_cache() -> None:
    class _SlottedDependant(Dependant):
        __slots__ = ("custom_tag",)

        def __init__(
            self, *args: Any, custom_tag: str = "slot-tag", **kwargs: Any
        ) -> None:
            super().__init__(*args, **kwargs)
            self.custom_tag = custom_tag

    class _DictDependant(Dependant):
        def __init__(
            self, *args: Any, extra_meta: dict[str, str] | None = None, **kwargs: Any
        ) -> None:
            super().__init__(*args, **kwargs)
            self.extra_meta: dict[str, str] = (
                extra_meta if extra_meta is not None else {"k": "v"}
            )

    def leaf() -> str:
        return "leaf"

    def alt_leaf() -> str:
        return "alt"

    def ep(v: Annotated[str, Depends(leaf)]) -> str:
        return v

    dep = get_dependant(path="/copy-test", call=ep)

    # Warm runtime cache on root and child
    rt_root = dep_models._get_dependant_runtime_cache(dependant=dep)
    rt_child = dep_models._get_dependant_runtime_cache(dependant=dep.dependencies[0])
    assert dep._runtime_cache is rt_root
    assert dep.dependencies[0]._runtime_cache is rt_child

    # 1) Dependant copy.copy & copy.deepcopy
    shallow = copy.copy(dep)
    assert type(shallow) is Dependant
    assert shallow._runtime_cache is None
    assert dep._runtime_cache is rt_root

    deep = copy.deepcopy(dep)
    assert type(deep) is Dependant
    assert deep._runtime_cache is None
    assert deep.dependencies[0]._runtime_cache is None
    assert deep.dependencies is not dep.dependencies
    deep.dependencies[0].call = alt_leaf
    assert dep.dependencies[0].call is leaf

    # 2) Slotted subclass copy.copy & copy.deepcopy
    slotted = _SlottedDependant(call=leaf, path="/slot", custom_tag="my-tag")
    _ = dep_models._get_dependant_runtime_cache(dependant=slotted)
    assert slotted._runtime_cache is not None

    slotted_c = copy.copy(slotted)
    assert isinstance(slotted_c, _SlottedDependant)
    assert slotted_c._runtime_cache is None
    assert slotted_c.custom_tag == "my-tag"

    slotted_dc = copy.deepcopy(slotted)
    assert isinstance(slotted_dc, _SlottedDependant)
    assert slotted_dc._runtime_cache is None
    assert slotted_dc.custom_tag == "my-tag"

    # 3) __dict__-backed subclass copy.copy & copy.deepcopy
    dict_dep = _DictDependant(call=leaf, path="/dict", extra_meta={"env": "test"})
    _ = dep_models._get_dependant_runtime_cache(dependant=dict_dep)
    assert dict_dep._runtime_cache is not None

    dict_c = copy.copy(dict_dep)
    assert isinstance(dict_c, _DictDependant)
    assert dict_c._runtime_cache is None
    assert dict_c.extra_meta == {"env": "test"}

    dict_dc = copy.deepcopy(dict_dep)
    assert isinstance(dict_dc, _DictDependant)
    assert dict_dc._runtime_cache is None
    assert dict_dc.extra_meta == {"env": "test"}
    assert dict_dc.extra_meta is not dict_dep.extra_meta


def test_s9_scope_version_unchanged_for_all_6_special_param_names() -> None:
    def ep_all_six(
        req: Request,
        ws: WebSocket,
        conn: HTTPConnection,
        resp: Response,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
    ) -> None:
        _ = (req, ws, conn, resp, bg, scopes)

    def ep_http_specials(
        req: Request,
        conn: HTTPConnection,
        resp: Response,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
    ) -> None:
        _ = (req, conn, resp, bg, scopes)

    def ep_ws_specials(
        ws: WebSocket,
        conn: HTTPConnection,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
    ) -> None:
        _ = (ws, conn, bg, scopes)

    def nested_ep_all_six(
        _child: Annotated[None, Security(ep_all_six, scopes=["read", "write"])],
        conn: HTTPConnection,
        resp: Response,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
    ) -> None:
        _ = (conn, resp, bg, scopes)

    v_before = dep_models._DEPENDANT_SCOPE_VERSION

    d_all = get_dependant(path="/all-six", call=ep_all_six)
    assert dep_models._DEPENDANT_SCOPE_VERSION == v_before
    assert d_all.request_param_name == "req"
    assert d_all.websocket_param_name == "ws"
    assert d_all.http_connection_param_name == "conn"
    assert d_all.response_param_name == "resp"
    assert d_all.background_tasks_param_name == "bg"
    assert d_all.security_scopes_param_name == "scopes"

    d_http = get_dependant(path="/http-six", call=ep_http_specials)
    d_ws = get_dependant(path="/ws-six", call=ep_ws_specials)
    d_nested = get_dependant(path="/nested-six", call=nested_ep_all_six)
    assert dep_models._DEPENDANT_SCOPE_VERSION == v_before
    assert d_http.http_connection_param_name == "conn"
    assert d_ws.websocket_param_name == "ws"
    assert d_ws.http_connection_param_name == "conn"
    assert d_nested.dependencies[0].security_scopes_param_name == "scopes"
    assert d_nested.dependencies[0].own_oauth_scopes == ["read", "write"]

    # Post-construction mutations: the 5 non-scope special param names MUST NOT bump
    # _DEPENDANT_SCOPE_VERSION, while security_scopes_param_name MUST bump it by +1
    d_all.request_param_name = "req2"
    d_all.websocket_param_name = "ws2"
    d_all.http_connection_param_name = "conn2"
    d_all.response_param_name = "resp2"
    d_all.background_tasks_param_name = "bg2"
    assert dep_models._DEPENDANT_SCOPE_VERSION == v_before

    d_all.security_scopes_param_name = "scopes2"
    assert dep_models._DEPENDANT_SCOPE_VERSION == v_before + 1


def test_s9_post_warmup_query_path_cookie_body_params_and_field_config_type_adapter_mutations() -> (
    None
):
    # Part 1: Post-warmup mutations to query_params, path_params, cookie_params, body_params
    # tested INDIVIDUALLY on 4 independent warmed has_no_inputs=True sub-dependants (so a
    # missing guard for any single param list is deterministically caught!) AND on root
    def flex_sub_q(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    def flex_sub_p(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    def flex_sub_c(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    def flex_sub_b(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    def flex_root(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    sub_q = Dependant(call=flex_sub_q, name="sub_q", path="/mut-params/{pid}")
    sub_p = Dependant(call=flex_sub_p, name="sub_p", path="/mut-params/{pid}")
    sub_c = Dependant(call=flex_sub_c, name="sub_c", path="/mut-params/{pid}")
    sub_b = Dependant(call=flex_sub_b, name="sub_b", path="/mut-params/{pid}")
    root_dep = Dependant(
        call=flex_root,
        dependencies=[sub_q, sub_p, sub_c, sub_b],
        path="/mut-params/{pid}",
    )

    class _MutBody(BaseModel):
        title: str

    async def _run_param_list_mutations() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req_full = _make_http_request(
                path="/mut-params/42",
                query_string=b"q=10&rq=root-q",
                headers=[(b"cookie", b"ck=hello; rck=root-ck")],
                path_params={"pid": "42"},
                request_stack=req_stack,
                function_stack=fn_stack,
            )

            # Warmup while all 4 sub-dependants have zero inputs
            s0 = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s0.errors == []
            assert s0.values == {"sub_q": {}, "sub_p": {}, "sub_c": {}, "sub_b": {}}
            for sub_node in (sub_q, sub_p, sub_c, sub_b):
                assert (
                    dep_models._get_dependant_runtime_cache(
                        dependant=sub_node
                    ).has_no_inputs
                    is True
                )

            # 1a) Mutate ONLY sub_q.query_params (other 3 sub-deps still empty)
            sub_q.query_params.append(
                create_model_field(
                    name="q",
                    type_=int,
                    alias="q",
                    field_info=params.Query(alias="q", annotation=int),
                )
            )
            sq = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sq.errors == []
            assert sq.values == {
                "sub_q": {"q": 10},
                "sub_p": {},
                "sub_c": {},
                "sub_b": {},
            }

            # 1b) Mutate ONLY sub_p.path_params
            sub_p.path_params.append(
                create_model_field(
                    name="pid",
                    type_=int,
                    alias="pid",
                    field_info=params.Path(alias="pid", annotation=int),
                )
            )
            sp = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sp.errors == []
            assert sp.values == {
                "sub_q": {"q": 10},
                "sub_p": {"pid": 42},
                "sub_c": {},
                "sub_b": {},
            }

            # 1c) Mutate ONLY sub_c.cookie_params
            sub_c.cookie_params.append(
                create_model_field(
                    name="ck",
                    type_=str,
                    alias="ck",
                    field_info=params.Cookie(alias="ck", annotation=str),
                )
            )
            sc = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sc.errors == []
            assert sc.values == {
                "sub_q": {"q": 10},
                "sub_p": {"pid": 42},
                "sub_c": {"ck": "hello"},
                "sub_b": {},
            }

            # 1d) Mutate ONLY sub_b.body_params
            sub_b.body_params.append(
                create_model_field(
                    name="payload",
                    type_=_MutBody,
                    alias="payload",
                    field_info=params.Body(alias="payload", annotation=_MutBody),
                )
            )
            sb = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert sb.errors == []
            assert sb.values == {
                "sub_q": {"q": 10},
                "sub_p": {"pid": 42},
                "sub_c": {"ck": "hello"},
                "sub_b": {"payload": _MutBody(title="doc")},
            }

            # 1e) Also mutate warmed root_dep's query/path/cookie/body_params
            root_dep.query_params.append(
                create_model_field(
                    name="rq",
                    type_=str,
                    alias="rq",
                    field_info=params.Query(alias="rq", annotation=str),
                )
            )
            root_dep.path_params.append(
                create_model_field(
                    name="pid",
                    type_=int,
                    alias="pid",
                    field_info=params.Path(alias="pid", annotation=int),
                )
            )
            root_dep.cookie_params.append(
                create_model_field(
                    name="rck",
                    type_=str,
                    alias="rck",
                    field_info=params.Cookie(alias="rck", annotation=str),
                )
            )
            root_dep.body_params.append(
                create_model_field(
                    name="root_payload",
                    type_=_MutBody,
                    alias="root_payload",
                    field_info=params.Body(alias="root_payload", annotation=_MutBody),
                )
            )
            s_root = await solve_dependencies(
                request=req_full,
                dependant=root_dep,
                body={"title": "doc"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_root.errors == []
            assert s_root.values["rq"] == "root-q"
            assert s_root.values["pid"] == 42
            assert s_root.values["rck"] == "root-ck"
            assert s_root.values["root_payload"] == _MutBody(title="doc")

            # Missing/invalid appended params surface exact 422 errors
            req_miss = _make_http_request(
                path="/mut-params/bad",
                query_string=b"",
                headers=[],
                path_params={"pid": "bad"},
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            s_miss = await solve_dependencies(
                request=req_miss,
                dependant=root_dep,
                body={},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            locs = [err["loc"] for err in s_miss.errors]
            assert ("path", "pid") in locs
            assert ("query", "q") in locs
            assert ("cookie", "ck") in locs
            assert ("body", "title") in locs
            assert ("query", "rq") in locs
            assert ("cookie", "rck") in locs

    anyio.run(_run_param_list_mutations, backend="asyncio")

    # Part 2: Post-warmup field.config mutation invalidates _ParamFieldMeta aliases
    # on BOTH Query and Header ModelFields
    def cfg_ep(
        item_code: Annotated[str, Query(alias="code")],
        hdr_code: Annotated[str, Header(alias="x-code")],
    ) -> dict[str, str]:
        return {"item_code": item_code, "hdr_code": hdr_code}

    dep_cfg = get_dependant(path="/mut-cfg", call=cfg_ep)
    q_field = dep_cfg.query_params[0]
    h_field = dep_cfg.header_params[0]

    async def _run_config_mut() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            # Warmup: only aliases "code" and "x-code" match
            req_alias = _make_http_request(
                path="/mut-cfg",
                query_string=b"code=ok",
                headers=[(b"x-code", b"hok")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            req_name = _make_http_request(
                path="/mut-cfg",
                query_string=b"item_code=ok",
                headers=[(b"hdr_code", b"hok")],
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            s_a1 = await solve_dependencies(
                request=req_alias,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_a1.errors == [] and s_a1.values == {
                "item_code": "ok",
                "hdr_code": "hok",
            }

            s_n1 = await solve_dependencies(
                request=req_name,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert [e["loc"] for e in s_n1.errors] == [
                ("query", "code"),
                ("header", "x-code"),
            ]

            # Mutate field.config to validate_by_name=True on BOTH query & header
            q_field.config = ConfigDict(validate_by_name=True)
            h_field.config = ConfigDict(validate_by_name=True)
            s_n2 = await solve_dependencies(
                request=req_name,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_n2.errors == [] and s_n2.values == {
                "item_code": "ok",
                "hdr_code": "hok",
            }
            s_a2 = await solve_dependencies(
                request=req_alias,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_a2.errors == [] and s_a2.values == {
                "item_code": "ok",
                "hdr_code": "hok",
            }

            # Mutate field.config to validate_by_alias=False on BOTH query & header
            q_field.config = ConfigDict(validate_by_alias=False)
            h_field.config = ConfigDict(validate_by_alias=False)
            s_a3 = await solve_dependencies(
                request=req_alias,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert [e["loc"] for e in s_a3.errors] == [
                ("query", "item_code"),
                ("header", "hdr_code"),
            ]
            s_n3 = await solve_dependencies(
                request=req_name,
                dependant=dep_cfg,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_n3.errors == [] and s_n3.values == {
                "item_code": "ok",
                "hdr_code": "hok",
            }

    anyio.run(_run_config_mut, backend="asyncio")

    # Part 3: Post-warmup field._type_adapter mutation on plain-str header, query, & path ModelFields
    app_ta = FastAPI()

    @app_ta.get("/mut-ta/{p_tag}")
    def ep_ta(
        p_tag: str,
        x_tag: Annotated[str, Header()],
        q_tag: Annotated[str, Query()],
    ) -> dict[str, str]:
        return {"p_tag": p_tag, "x_tag": x_tag, "q_tag": q_tag}

    client_ta = TestClient(app_ta)
    route_ta = _get_api_route(app_ta, "/mut-ta/{p_tag}")

    # Warmup plain-str fast-paths
    r_pre = client_ta.get("/mut-ta/ef?q_tag=ab", headers={"X-Tag": "cd"})
    assert r_pre.status_code == 200
    assert r_pre.json() == {"p_tag": "ef", "x_tag": "cd", "q_tag": "ab"}

    # Mutate _type_adapter on header, query, AND path ModelFields
    strict_upper_adapter: TypeAdapter[Any] = TypeAdapter(
        Annotated[str, StringConstraints(min_length=4), AfterValidator(str.upper)]
    )
    route_ta.dependant.header_params[0]._type_adapter = strict_upper_adapter
    route_ta.dependant.query_params[0]._type_adapter = strict_upper_adapter
    route_ta.dependant.path_params[0]._type_adapter = strict_upper_adapter

    r_bad_hdr = client_ta.get("/mut-ta/efgh?q_tag=abcd", headers={"X-Tag": "cd"})
    assert r_bad_hdr.status_code == 422
    assert r_bad_hdr.json()["detail"][0]["loc"] == ["header", "x-tag"]
    assert r_bad_hdr.json()["detail"][0]["type"] == "string_too_short"

    r_bad_q = client_ta.get("/mut-ta/efgh?q_tag=ab", headers={"X-Tag": "cdef"})
    assert r_bad_q.status_code == 422
    assert r_bad_q.json()["detail"][0]["loc"] == ["query", "q_tag"]
    assert r_bad_q.json()["detail"][0]["type"] == "string_too_short"

    r_bad_p = client_ta.get("/mut-ta/ef?q_tag=abcd", headers={"X-Tag": "cdef"})
    assert r_bad_p.status_code == 422
    assert r_bad_p.json()["detail"][0]["loc"] == ["path", "p_tag"]
    assert r_bad_p.json()["detail"][0]["type"] == "string_too_short"

    r_post_ok = client_ta.get("/mut-ta/efgh?q_tag=abcd", headers={"X-Tag": "cdef"})
    assert r_post_ok.status_code == 200
    assert r_post_ok.json() == {"p_tag": "EFGH", "x_tag": "CDEF", "q_tag": "ABCD"}


def test_s9_grandchild_in_place_list_mutations_invalidate_ancestor_runtime_cache() -> (
    None
):
    def _build_3level_dependant() -> tuple[
        Dependant, list[int], Callable[[SecurityScopes], list[str]]
    ]:
        mid_calls: list[int] = [0]

        def grandchild() -> str:
            return "gc"

        def child(gc: Annotated[str, Depends(grandchild)]) -> str:
            return gc

        def mid(c: Annotated[str, Depends(child)]) -> str:
            mid_calls[0] += 1
            return f"mid-{mid_calls[0]}:{c}"

        def outer(m: Annotated[str, Depends(mid)]) -> str:
            return m

        def ep(
            a: Annotated[str, Security(outer, scopes=["s1"])],
            b: Annotated[str, Security(outer, scopes=["s2"])],
        ) -> dict[str, str]:
            return {"a": a, "b": b}

        def scoped_leaf(security_scopes: SecurityScopes) -> list[str]:
            return list(security_scopes.scopes)

        dep = get_dependant(path="/gc-mut", call=ep)
        return dep, mid_calls, scoped_leaf

    async def _run() -> None:
        async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
            req = _make_http_request(
                path="/gc-mut", request_stack=req_stack, function_stack=fn_stack
            )

            # Subtest A: grandchild.dependencies.append(...) on _ScopeTrackedList (F-DI-4)
            dep_a, calls_a, scoped_leaf_a = _build_3level_dependant()
            calls_a[0] = 0
            s_a1 = await solve_dependencies(
                request=req,
                dependant=dep_a,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_a1.errors == []
            assert calls_a[0] == 1

            gc_a0 = (
                dep_a.dependencies[0].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_a1 = (
                dep_a.dependencies[1].dependencies[0].dependencies[0].dependencies[0]
            )
            v_pre = dep_models._DEPENDANT_SCOPE_VERSION
            gc_a0.dependencies.append(
                Dependant(
                    call=scoped_leaf_a,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )
            gc_a1.dependencies.append(
                Dependant(
                    call=scoped_leaf_a,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )
            assert dep_models._DEPENDANT_SCOPE_VERSION > v_pre

            calls_a[0] = 0
            s_a2 = await solve_dependencies(
                request=req,
                dependant=dep_a,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_a2.errors == []
            assert calls_a[0] == 2
            assert s_a2.values == {"a": "mid-1:gc", "b": "mid-2:gc"}

            # Subtest B: grandchild.own_oauth_scopes.append(...) on _ScopeTrackedList (F-DI-4)
            dep_b, calls_b, _ = _build_3level_dependant()
            calls_b[0] = 0
            s_b1 = await solve_dependencies(
                request=req,
                dependant=dep_b,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_b1.errors == []
            assert calls_b[0] == 1

            gc_b0 = (
                dep_b.dependencies[0].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_b1 = (
                dep_b.dependencies[1].dependencies[0].dependencies[0].dependencies[0]
            )
            assert gc_b0.own_oauth_scopes is not None
            assert gc_b1.own_oauth_scopes is not None
            v_pre_b = dep_models._DEPENDANT_SCOPE_VERSION
            gc_b0.own_oauth_scopes.append("dyn")
            gc_b1.own_oauth_scopes.append("dyn")
            assert dep_models._DEPENDANT_SCOPE_VERSION > v_pre_b

            calls_b[0] = 0
            s_b2 = await solve_dependencies(
                request=req,
                dependant=dep_b,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_b2.errors == []
            assert calls_b[0] == 2
            assert s_b2.values == {"a": "mid-1:gc", "b": "mid-2:gc"}

            # Subtest C: plain list assigned to grandchild.dependencies before warmup,
            # then mutated in-place via .append(...) -> _descendants_snapshot_matches catches it
            dep_c, calls_c, scoped_leaf_c = _build_3level_dependant()
            gc_c0 = (
                dep_c.dependencies[0].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_c1 = (
                dep_c.dependencies[1].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_c0.dependencies = []
            gc_c1.dependencies = []

            calls_c[0] = 0
            s_c1 = await solve_dependencies(
                request=req,
                dependant=dep_c,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_c1.errors == []
            assert calls_c[0] == 1

            gc_c0.dependencies.append(
                Dependant(
                    call=scoped_leaf_c,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )
            gc_c1.dependencies.append(
                Dependant(
                    call=scoped_leaf_c,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )

            calls_c[0] = 0
            s_c2 = await solve_dependencies(
                request=req,
                dependant=dep_c,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_c2.errors == []
            assert calls_c[0] == 2
            assert s_c2.values == {"a": "mid-1:gc", "b": "mid-2:gc"}

            # Subtest D: plain list assigned to grandchild.own_oauth_scopes before warmup,
            # then mutated in-place via .append(...) -> _descendants_snapshot_matches catches it
            dep_d, calls_d, _ = _build_3level_dependant()
            gc_d0 = (
                dep_d.dependencies[0].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_d1 = (
                dep_d.dependencies[1].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_d0.own_oauth_scopes = []
            gc_d1.own_oauth_scopes = []

            calls_d[0] = 0
            s_d1 = await solve_dependencies(
                request=req,
                dependant=dep_d,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_d1.errors == []
            assert calls_d[0] == 1

            gc_d0.own_oauth_scopes.append("dyn")
            gc_d1.own_oauth_scopes.append("dyn")

            calls_d[0] = 0
            s_d2 = await solve_dependencies(
                request=req,
                dependant=dep_d,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_d2.errors == []
            assert calls_d[0] == 2
            assert s_d2.values == {"a": "mid-1:gc", "b": "mid-2:gc"}

            # Subtest E: copy.deepcopy(dep) preserves _ScopeTrackedList and re-arms on warmup
            dep_e_orig, calls_e, scoped_leaf_e = _build_3level_dependant()
            dep_e = copy.deepcopy(dep_e_orig)
            calls_e[0] = 0
            s_e1 = await solve_dependencies(
                request=req,
                dependant=dep_e,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_e1.errors == []
            assert calls_e[0] == 1

            gc_e0 = (
                dep_e.dependencies[0].dependencies[0].dependencies[0].dependencies[0]
            )
            gc_e1 = (
                dep_e.dependencies[1].dependencies[0].dependencies[0].dependencies[0]
            )
            v_pre_e = dep_models._DEPENDANT_SCOPE_VERSION
            gc_e0.dependencies.append(
                Dependant(
                    call=scoped_leaf_e,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )
            gc_e1.dependencies.append(
                Dependant(
                    call=scoped_leaf_e,
                    name=None,
                    security_scopes_param_name="security_scopes",
                    path="/gc-mut",
                )
            )
            assert dep_models._DEPENDANT_SCOPE_VERSION > v_pre_e

            calls_e[0] = 0
            s_e2 = await solve_dependencies(
                request=req,
                dependant=dep_e,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert s_e2.errors == []
            assert calls_e[0] == 2
            assert s_e2.values == {"a": "mid-1:gc", "b": "mid-2:gc"}

    anyio.run(_run, backend="asyncio")


# ===========================================================================
# S10 — Concurrency & 200-Route Differential Equivalence
# ===========================================================================


def test_s10_24_concurrent_requests_zero_cross_request_leakage() -> None:
    async def _run() -> None:
        app = FastAPI()
        n_tasks = 24
        arrived = 0
        all_in_flight = anyio.Event()
        open_sessions = 0
        open_audits = 0
        bg_records: list[tuple[str, str, str]] = []

        class PageParams(BaseModel):
            limit: int = 10
            offset: int = 0

        async def get_principal(
            security_scopes: SecurityScopes,
            authorization: Annotated[str, Header()],
        ) -> tuple[str, tuple[str, ...]]:
            token = authorization.removeprefix("Bearer ")
            return f"sub:{token}", tuple(security_scopes.scopes)

        async def get_session(
            x_tenant_id: Annotated[str, Header()],
            principal: Annotated[
                tuple[str, tuple[str, ...]], Security(get_principal, scopes=["read"])
            ],
        ) -> AsyncIterator[dict[str, Any]]:
            nonlocal open_sessions
            open_sessions += 1
            sess = {"tenant": x_tenant_id, "sub": principal[0], "open": True}
            try:
                yield sess
            finally:
                sess["open"] = False
                open_sessions -= 1

        def get_audit(
            principal: Annotated[
                tuple[str, tuple[str, ...]], Security(get_principal, scopes=["read"])
            ],
        ) -> Iterator[dict[str, Any]]:
            nonlocal open_audits
            open_audits += 1
            aud = {"actor": principal[0], "closed": False}
            try:
                yield aud
            finally:
                aud["closed"] = True
                open_audits -= 1

        @app.get("/concurrent/{item_id}")
        async def ep_concurrent(
            item_id: UUID,
            page: Annotated[PageParams, Query()],
            x_tenant_id: Annotated[str, Header()],
            principal: Annotated[
                tuple[str, tuple[str, ...]], Security(get_principal, scopes=["read"])
            ],
            sess: Annotated[dict[str, Any], Depends(get_session)],
            aud: Annotated[dict[str, Any], Depends(get_audit)],
            response: Response,
            bg: BackgroundTasks,
        ) -> dict[str, Any]:
            nonlocal arrived
            # Deterministic barrier: hold all 24 requests in-flight simultaneously
            arrived += 1
            if arrived == n_tasks:
                all_in_flight.set()
            await all_in_flight.wait()

            response.headers["X-Echo-Tenant"] = x_tenant_id
            bg.add_task(bg_records.append, (str(item_id), x_tenant_id, principal[0]))
            return {
                "item_id": str(item_id),
                "tenant": x_tenant_id,
                "sess_tenant": sess["tenant"],
                "sub": principal[0],
                "scopes": list(principal[1]),
                "aud_actor": aud["actor"],
                "limit": page.limit,
                "offset": page.offset,
            }

        responses: dict[int, httpx.Response] = {}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:

            async def _worker(idx: int) -> None:
                uid = UUID(int=1000 + idx)
                resp = await client.get(
                    f"/concurrent/{uid}?limit={10 + idx}&offset={idx}",
                    headers={
                        "Authorization": f"Bearer tok-{idx}",
                        "X-Tenant-Id": f"tenant-{idx}",
                    },
                )
                responses[idx] = resp

            async with anyio.create_task_group() as tg:
                for idx in range(n_tasks):
                    tg.start_soon(_worker, idx)

        assert len(responses) == n_tasks
        for idx in range(n_tasks):
            uid = UUID(int=1000 + idx)
            resp = responses[idx]
            assert resp.status_code == 200
            assert resp.headers["x-echo-tenant"] == f"tenant-{idx}"
            assert resp.json() == {
                "item_id": str(uid),
                "tenant": f"tenant-{idx}",
                "sess_tenant": f"tenant-{idx}",
                "sub": f"sub:tok-{idx}",
                "scopes": ["read"],
                "aud_actor": f"sub:tok-{idx}",
                "limit": 10 + idx,
                "offset": idx,
            }

        assert open_sessions == 0
        assert open_audits == 0
        assert len(bg_records) == n_tasks
        assert set(bg_records) == {
            (str(UUID(int=1000 + i)), f"tenant-{i}", f"sub:tok-{i}")
            for i in range(n_tasks)
        }

    anyio.run(_run, backend="asyncio")


def test_s10_200_route_realistic_manifest_13_endpoints_differential_equivalence() -> (
    None
):
    assert len(WORKLOAD_MANIFEST) == 13
    app = build_realistic_app()

    def _assert_manifest_response(idx: int, resp: httpx.Response) -> None:
        req = WORKLOAD_MANIFEST[idx]
        assert resp.status_code == 200, (
            f"Manifest[{idx}] {req.method} {req.path} failed: {resp.status_code} {resp.text[:200]}"
        )
        content_type = resp.headers.get("content-type", "")

        if idx == 0:
            # GET /api/v1/core/users/item/{SAMPLE_USER_ID}
            assert content_type.startswith("application/json")
            data = resp.json()
            assert data["userId"] == str(SAMPLE_USER_ID)
            assert data["fullName"] == "Ada Lovelace"
            assert data["email"] == "ada@example.com"
            assert data["status"] == "active"
            assert data["tenantId"] == "tenant-prod"
            assert data["address"]["postalCode"] == "10115"
            assert data["audit"]["created_by"] == "system"
        elif idx == 1:
            # POST /api/v1/core/users/item
            assert content_type.startswith("application/json")
            data = resp.json()
            assert data["userId"] == str(SAMPLE_USER_ID)
            assert data["fullName"] == "Grace Hopper"
            assert data["email"] == "grace@example.com"
            assert data["tenantId"] == "tenant-prod"
            assert data["address"]["postalCode"] == "10001"
        elif idx == 2:
            # PUT /api/v1/core/users/item/{SAMPLE_USER_ID}
            assert content_type.startswith("application/json")
            data = resp.json()
            assert data["userId"] == str(SAMPLE_USER_ID)
            assert data["fullName"] == "Grace M. Hopper"
            assert data["tenantId"] == "tenant-prod"
            assert data["address"]["city"] == "NYC"
        elif idx == 3:
            # POST /api/v1/commerce/orders/item
            assert content_type.startswith("application/json")
            data = resp.json()
            assert data["order_id"] == str(SAMPLE_ORDER_ID)
            assert data["customer_id"] == str(SAMPLE_USER_ID)
            assert data["status"] == "pending"
            assert data["priority"] == "high"
            assert data["total_amount"] == "84.90"
            assert data["instrument"]["kind"] == "card"
            assert len(data["lines"]) == 2
        elif idx == 4:
            # GET /api/v1/finance/billing/r1/{SAMPLE_ORDER_ID}
            assert content_type.startswith("application/json")
            assert resp.json() == {
                "id": str(SAMPLE_ORDER_ID),
                "tenant": "tenant-prod",
                "domain": "billing",
            }
        elif idx == 5:
            # DELETE /api/v1/finance/inventory/r3/{SAMPLE_ORDER_ID}
            assert content_type.startswith("application/json")
            assert resp.json() == {
                "deleted": str(SAMPLE_ORDER_ID),
                "actor": "user:uvicorn-bench-tok",
            }
        elif idx == 6:
            # GET /api/v1/data/reports/large-dict
            assert content_type.startswith("application/json")
            data = resp.json()
            assert data["tenant"] == LARGE_REPORT_DICT["tenant"]
            assert data["summary"]["total_events"] == 250_000
            assert data["summary"]["active_nodes"] == 64
            assert len(data["series"]) == len(LARGE_REPORT_DICT["series"]) == 50
        elif idx == 7:
            # GET /api/v1/commerce/catalog/products-dc?limit=20
            assert content_type.startswith("application/json")
            data = resp.json()
            assert len(data) == len(SAMPLE_CATALOG_DC) == 20
            assert data[0]["sku"] == "CAT-000"
            assert data[-1]["sku"] == "CAT-019"
        elif idx == 8:
            # GET /api/v1/commerce/orders/list?limit=15
            assert content_type.startswith("application/json")
            data = resp.json()
            assert len(data) == len(SAMPLE_ORDERS) == 15
            assert data[0]["order_id"] == str(UUID(int=300))
            assert data[-1]["order_id"] == str(UUID(int=314))
        elif idx == 9:
            # GET /api/v1/data/streams/jsonl-async
            assert content_type.startswith("application/jsonl")
            lines = [line for line in resp.text.splitlines() if line]
            assert len(lines) == len(STREAM_EVENTS) == 12
            parsed = [json.loads(line) for line in lines]
            assert [row["seq"] for row in parsed] == list(range(12))
            assert all(row["channel"] == "telemetry" for row in parsed)
        elif idx == 10:
            # GET /api/v1/data/streams/jsonl-sync
            assert content_type.startswith("application/jsonl")
            lines = [line for line in resp.text.splitlines() if line]
            assert len(lines) == len(STREAM_DICTS) == 12
            parsed = [json.loads(line) for line in lines]
            assert [row["seq"] for row in parsed] == list(range(12))
            assert all(row["channel"] == "sync-jsonl" for row in parsed)
        elif idx == 11:
            # GET /api/v1/data/streams/sse-events
            assert content_type.startswith("text/event-stream")
            assert resp.headers["cache-control"] == "no-cache"
            assert resp.headers["x-accel-buffering"] == "no"
            blocks = [b for b in resp.text.strip().split("\n\n") if b]
            assert len(blocks) == 10
            for seq_i, block in enumerate(blocks):
                assert block.startswith("data: ")
                item = json.loads(block.removeprefix("data: "))
                assert item["seq"] == seq_i
        elif idx == 12:
            # GET /api/v1/data/streams/raw-chunks
            assert "content-type" not in resp.headers
            lines = [line for line in resp.text.splitlines() if line]
            assert len(lines) == 10
            assert [json.loads(line) for line in lines] == [
                {"chunk": i, "status": "ok"} for i in range(10)
            ]
        else:
            raise AssertionError(f"Unexpected manifest index {idx}")

    async def _run() -> None:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            health = (await client.get("/_bench/health")).json()
            assert health["ok"] is True
            assert health["api_routes"] == 200

            # Pass 1 (cold) + Pass 2 (warm): exact payload & header equivalence
            pass1_bodies: list[bytes] = []
            pass2_bodies: list[bytes] = []
            for pass_bodies in (pass1_bodies, pass2_bodies):
                for idx, req in enumerate(WORKLOAD_MANIFEST):
                    resp = await client.request(
                        req.method,
                        req.path,
                        headers=_REQ_HEADERS,
                        json=req.json_body,
                    )
                    _assert_manifest_response(idx, resp)
                    pass_bodies.append(resp.content)

            assert pass1_bodies == pass2_bodies

            # Pass 3 (concurrent): all 13 manifest endpoints concurrently
            concurrent_resps: dict[int, httpx.Response] = {}

            async def _hit(idx: int) -> None:
                req = WORKLOAD_MANIFEST[idx]
                concurrent_resps[idx] = await client.request(
                    req.method,
                    req.path,
                    headers=_REQ_HEADERS,
                    json=req.json_body,
                )

            async with anyio.create_task_group() as tg:
                for idx in range(len(WORKLOAD_MANIFEST)):
                    tg.start_soon(_hit, idx)

            for idx in range(len(WORKLOAD_MANIFEST)):
                _assert_manifest_response(idx, concurrent_resps[idx])
                assert concurrent_resps[idx].content == pass1_bodies[idx]

            # Auth 401 failure must not leak sessions or audits
            r_unauth = await client.get(f"/api/v1/core/users/item/{SAMPLE_USER_ID}")
            assert r_unauth.status_code == 401
            assert r_unauth.json() == {"detail": "Missing bearer token"}

            # Verify zero leaked sessions/audits and exact total_sessions (11 per pass * 3 passes)
            mem = (await client.get("/_bench/mem")).json()
            assert mem["open_sessions"] == 0
            assert mem["open_audits"] == 0
            assert mem["total_sessions"] == 11 * 3

    anyio.run(_run, backend="asyncio")


def test_s10_24_concurrent_security_scopes_header_and_model_default_factory_zero_aliasing() -> (
    None
):
    async def _run() -> None:
        app = FastAPI()
        n_tasks = 24
        arrived = 0
        all_in_flight = anyio.Event()
        hdr_seq = 0
        model_seq = 0
        seen_hdr_bag_ids: set[int] = set()
        seen_model_ids: set[int] = set()
        seen_model_items_ids: set[int] = set()
        seen_scope_obj_ids: set[int] = set()
        seen_scope_list_ids: set[int] = set()
        # Keep live references until after all 24 tasks finish so id() uniqueness is
        # mathematically sound across all Python versions and memory allocators
        retained_objects: list[Any] = []

        def next_hdr_token() -> str:
            nonlocal hdr_seq
            hdr_seq += 1
            return f"htok-{hdr_seq}"

        def fresh_hdr_bag() -> list[str]:
            return []

        def next_model_seq() -> int:
            nonlocal model_seq
            model_seq += 1
            return model_seq

        class ConcurrentFilterModel(BaseModel):
            page: int = 1
            items: list[str] = Field(default_factory=list)
            seq_id: int = Field(default_factory=next_model_seq)

        async def get_scoped_snapshot(
            security_scopes: SecurityScopes,
            x_req_idx: Annotated[int, Header()],
        ) -> dict[str, Any]:
            initial_scopes = list(security_scopes.scopes)
            initial_scope_str = security_scopes.scope_str
            # Mutate in-place BEFORE barrier and pass the LIVE SecurityScopes object into
            # _shared_handler so all 24 live objects overlap across the barrier and are
            # verified AFTER every task has mutated its own copy
            security_scopes.scopes.append(f"POISON-{x_req_idx}")
            return {
                "scopes": initial_scopes,
                "scope_str": initial_scope_str,
                "live_obj": security_scopes,
            }

        async def _shared_handler(
            x_req_idx: int,
            sec_info: dict[str, Any],
            x_gen_tok: str,
            x_hdr_bag: list[str],
            filt: ConcurrentFilterModel,
        ) -> dict[str, Any]:
            nonlocal arrived
            live_sec: SecurityScopes = sec_info["live_obj"]
            retained_objects.append(
                (live_sec, live_sec.scopes, x_hdr_bag, filt, filt.items)
            )
            seen_scope_obj_ids.add(id(live_sec))
            seen_scope_list_ids.add(id(live_sec.scopes))
            seen_hdr_bag_ids.add(id(x_hdr_bag))
            seen_model_ids.add(id(filt))
            seen_model_items_ids.add(id(filt.items))

            # Mutate default_factory containers BEFORE barrier
            x_hdr_bag.append(f"h-{x_req_idx}")
            filt.items.append(f"m-{x_req_idx}")

            # Deterministic 24-task barrier: all tasks simultaneously in flight
            arrived += 1
            if arrived == n_tasks:
                all_in_flight.set()
            await all_in_flight.wait()

            # Verify zero aliasing AFTER all 24 concurrent tasks have mutated their live copies
            assert live_sec.scopes == [*sec_info["scopes"], f"POISON-{x_req_idx}"]
            assert x_hdr_bag == [f"h-{x_req_idx}"]
            assert filt.items == [f"m-{x_req_idx}"]
            return {
                "idx": x_req_idx,
                "sec_scopes": sec_info["scopes"],
                "sec_scope_str": sec_info["scope_str"],
                "sec_mutated": list(live_sec.scopes),
                "hdr_tok": x_gen_tok,
                "hdr_bag": list(x_hdr_bag),
                "model_page": filt.page,
                "model_items": list(filt.items),
                "model_seq_id": filt.seq_id,
            }

        @app.get("/conc-even")
        async def ep_even(
            x_req_idx: Annotated[int, Header()],
            sec_info: Annotated[
                dict[str, Any],
                Security(get_scoped_snapshot, scopes=["read", "tier-a"]),
            ],
            x_gen_tok: Annotated[str, Header(default_factory=next_hdr_token)],
            x_hdr_bag: Annotated[list[str], Header(default_factory=fresh_hdr_bag)],
            filt: Annotated[ConcurrentFilterModel, Query()],
        ) -> dict[str, Any]:
            return await _shared_handler(
                x_req_idx, sec_info, x_gen_tok, x_hdr_bag, filt
            )

        @app.get("/conc-odd")
        async def ep_odd(
            x_req_idx: Annotated[int, Header()],
            sec_info: Annotated[
                dict[str, Any],
                Security(get_scoped_snapshot, scopes=["write", "tier-b"]),
            ],
            x_gen_tok: Annotated[str, Header(default_factory=next_hdr_token)],
            x_hdr_bag: Annotated[list[str], Header(default_factory=fresh_hdr_bag)],
            filt: Annotated[ConcurrentFilterModel, Query()],
        ) -> dict[str, Any]:
            return await _shared_handler(
                x_req_idx, sec_info, x_gen_tok, x_hdr_bag, filt
            )

        responses: dict[int, httpx.Response] = {}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:

            async def _worker(idx: int) -> None:
                base_path = "/conc-even" if idx % 2 == 0 else "/conc-odd"
                # Half empty query string, half explicit ?page=...
                url = base_path if idx < 12 else f"{base_path}?page={idx + 1}"
                responses[idx] = await client.get(url, headers={"X-Req-Idx": str(idx)})

            async with anyio.create_task_group() as tg:
                for idx in range(n_tasks):
                    tg.start_soon(_worker, idx)

        assert len(responses) == n_tasks
        seen_hdr_tokens: set[str] = set()
        seen_model_seqs: set[int] = set()

        for idx in range(n_tasks):
            resp = responses[idx]
            assert resp.status_code == 200
            data = resp.json()
            expected_scopes = (
                ["read", "tier-a"] if idx % 2 == 0 else ["write", "tier-b"]
            )
            expected_page = 1 if idx < 12 else idx + 1
            assert data["idx"] == idx
            assert data["sec_scopes"] == expected_scopes
            assert data["sec_scope_str"] == " ".join(expected_scopes)
            assert data["sec_mutated"] == [*expected_scopes, f"POISON-{idx}"]
            assert data["hdr_bag"] == [f"h-{idx}"]
            assert data["model_page"] == expected_page
            assert data["model_items"] == [f"m-{idx}"]
            seen_hdr_tokens.add(data["hdr_tok"])
            seen_model_seqs.add(data["model_seq_id"])

        assert len(seen_hdr_tokens) == n_tasks
        assert len(seen_model_seqs) == n_tasks
        assert len(seen_hdr_bag_ids) == n_tasks
        assert len(seen_model_ids) == n_tasks
        assert len(seen_model_items_ids) == n_tasks
        assert len(seen_scope_obj_ids) == n_tasks
        assert len(seen_scope_list_ids) == n_tasks
        assert len(retained_objects) == n_tasks
        assert hdr_seq == n_tasks
        assert model_seq == n_tasks

    anyio.run(_run, backend="asyncio")
