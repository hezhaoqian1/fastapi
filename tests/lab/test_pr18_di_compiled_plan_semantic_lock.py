"""Step-0 Semantic-Lock Suite for PR #18 (Compiled DI Execution Plan).

Deterministically locks all FastAPI dependency injection runtime semantics on
unmodified baseline (`f52cbc8`) across 10 groups (S1-S10) before any DI
execution-plan optimization is introduced:

- S1: Yield lifecycle & cleanup order (nested/sibling async & sync LIFO,
  function vs request scope across JSON / StreamingResponse / JSONL / SSE /
  BackgroundTasks, WebSocket function vs request scope + teardown bg tasks).
- S2: Exception propagation & PEP 479 (yield catch/translate/swallow ->
  FastAPIError, PEP 479 / bpo-29692 raise-from-orig in except/finally,
  0-yield & 2-yield exact RuntimeError messages, StopAsyncIteration non-suppression).
- S3: Cancellation & shielded cleanup (external CancelScope.cancel() during
  endpoint / before cleanup / during async cleanup, Case A unsuppressed app
  exception + concurrent cancel not masked, inner CancelScope / TaskGroup LIFO
  & ContextVar restoration, later sibling error/422 LIFO teardown).
- S4: Mid-request dependency_overrides handoff (callables AND validators:
  {} -> {leaf: fake} on flat & diamond without re-running completed deps/yields,
  {} -> {leaf: fake} -> clear() preventing sibling short-circuit, Query & Body
  BeforeValidator mutating overrides for both 200 and 422, mid-request cycle
  detection, static overrides, MappingProxyType, pre-seeded dependency_cache).
- S5: use_cache=False under cached parent in diamond, None results cached once,
  max_concurrency semaphore cap enforcement on async/sync/yield deps.
- S6: Validation error parity (422) & diamond non-aliasing (failed sub-dep
  skips call, sibling errors/HTTPException, downstream param validation +
  Response/BackgroundTasks materialization, diamond 422 exact len/locs/
  non-aliased dicts/2x validator calls, 422 yield LIFO teardown).
- S7: Parameter fast-path exhaustive edge cases (plain-str headers on GET &
  POST/PUT JSON body routes, one-shot generator scope["headers"], missing/
  default/default_factory/empty/duplicate/convert_underscores=False/constrained
  str headers, Starlette {id:int} convertor with str annotation, UUID/int path
  params, empty query_string BaseModel vs Optional[ParamModel], custom Request/
  WebSocket subclasses and pre-set _headers/_query_params).
- S8: Lazy Response, BackgroundTasks sharing, SecurityScopes deduplication /
  isolation / cache key, dataclasses.replace (logfire parity) & exact
  dependency_cache keys, TelemetryData parity.
- S9: Dependant / ModelField mutation, _DEPENDANT_SCOPE_VERSION invariant,
  Dependant fields & __slots__ lock, copy.copy / copy.deepcopy invalidation.
- S10: 24-way concurrent request isolation (zero leakage) & 200-route realistic
  manifest (all 13 endpoints) differential equivalence + zero leaked sessions.
"""

import copy
import dataclasses
import json
import sys
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator, Mapping
from contextlib import AsyncExitStack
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
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import (
    SolvedDependency,
    get_dependant,
    solve_dependencies,
)
from fastapi.exceptions import FastAPIError, RequestValidationError
from fastapi.responses import EventSourceResponse, JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from fastapi.security import SecurityScopes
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
    model_validator,
)
from starlette.datastructures import Headers, QueryParams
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
    def __init__(self, overrides: Mapping[Any, Any]) -> None:
        self.dependency_overrides = overrides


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
