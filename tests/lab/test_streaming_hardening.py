"""Hardening & regression tests for PR #6 streaming hot-path optimizations.

Locks invariants across SSE, JSONL, and raw StreamingResponse hot paths:
1. SSE keepalive pings (async & sync), fast-burst early disconnect cancellation
   without starvation, and zero ResourceWarning / unretrieved Task exceptions.
2. SSE wire-framing byte-for-byte parity (zero-decode JSON, UTF-8 multibyte,
   WHATWG line terminators & field ordering) and finite/non-finite float JSON
   serialization without mutating caller objects.
3. `_AsyncGeneratorStreamRunner` strict pull-on-demand backpressure, mid-`await`
   disconnect cleanup ordering, `_transform` validation & producer exception
   cleanup, zero-cycle immediate CPython refcount reclamation (`gc.disable()`),
   and `ContextVar` isolation across yields and `finally:`.
4. Sync JSONL / SSE / raw generator abnormal disconnect & mid-stream error
   single-close ordering under deferred `CapacityLimiter(1)`.
"""

import asyncio
import dataclasses
import datetime
import gc
import json
import math
import threading
import warnings
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from contextvars import ContextVar
from decimal import Decimal
from enum import Enum
from typing import Annotated, Any
from uuid import UUID

import anyio
import fastapi.routing
import fastapi.sse
import httpx
import pytest
from fastapi import Depends, FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.routing import (
    _AsyncGeneratorStreamRunner,
    _normalize_non_finite_floats,
)
from fastapi.sse import KEEPALIVE_COMMENT, ServerSentEvent, format_sse_event
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field
from starlette.requests import ClientDisconnect

# ---------------------------------------------------------------------------
# Shared ASGI & Exception Helpers
# ---------------------------------------------------------------------------


def _make_http_scope(path: str, *, spec_version: str = "2.3") -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }


def _collect_exception_leaves(exc: BaseException) -> list[BaseException]:
    leaves: list[BaseException] = []

    def _walk(cur: BaseException) -> None:
        if isinstance(cur, BaseExceptionGroup):
            for sub in cur.exceptions:
                _walk(sub)
        else:
            leaves.append(cur)

    _walk(exc)
    return leaves


async def _asgi_stream_disconnect_after_n_chunks(
    app: FastAPI,
    path: str,
    *,
    chunks_before_disconnect: int = 1,
    spec_version: str = "2.3",
    wait_before_disconnect: anyio.Event | None = None,
    hold_send_on_disconnect: bool = False,
) -> list[bytes]:
    scope = _make_http_scope(path, spec_version=spec_version)
    ready_to_disconnect = anyio.Event()
    disconnect_dispatched = anyio.Event()
    sent_request = False
    sent_disconnect = False
    chunks: list[bytes] = []

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_request, sent_disconnect
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        if not sent_disconnect:
            await ready_to_disconnect.wait()
            if wait_before_disconnect is not None:
                await wait_before_disconnect.wait()
            sent_disconnect = True
            disconnect_dispatched.set()
            return {"type": "http.disconnect"}
        await anyio.sleep(5)
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        if message["type"] == "http.response.body":
            body: bytes = message.get("body", b"")
            if body:
                chunks.append(body)
                if len(chunks) >= chunks_before_disconnect:
                    if spec_version >= "2.4":
                        raise OSError("simulated peer reset")
                    ready_to_disconnect.set()
                    if hold_send_on_disconnect:
                        await disconnect_dispatched.wait()
                        await anyio.sleep(5)

    with anyio.fail_after(5):
        try:
            await app(scope, receive, send)
        except ClientDisconnect:
            if spec_version < "2.4":
                raise
    return chunks


async def _asgi_run_to_completion_or_error(
    app: FastAPI,
    path: str,
) -> tuple[list[bytes], BaseException | None, list[dict[str, Any]]]:
    loop = asyncio.get_running_loop()
    prev_handler = loop.get_exception_handler()
    loop_errors: list[dict[str, Any]] = []
    chunks: list[bytes] = []

    def _capture_exc(_loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        loop_errors.append(context)

    loop.set_exception_handler(_capture_exc)
    scope = _make_http_scope(path, spec_version="2.3")
    sent_request = False

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await anyio.sleep(5)
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        if message["type"] == "http.response.body":
            body: bytes = message.get("body", b"")
            if body:
                chunks.append(body)

    raised: BaseException | None = None
    try:
        with anyio.fail_after(5):
            await app(scope, receive, send)
    except BaseException as exc:
        raised = exc
    finally:
        await anyio.sleep(0)
        gc.collect()
        await anyio.sleep(0)
        loop.set_exception_handler(prev_handler)
    return chunks, raised, loop_errors


def _patch_ping_interval(monkeypatch: pytest.MonkeyPatch, interval: float) -> None:
    monkeypatch.setattr(fastapi.sse, "_PING_INTERVAL", interval)
    if hasattr(fastapi.routing, "_PING_INTERVAL"):
        monkeypatch.setattr(fastapi.routing, "_PING_INTERVAL", interval)


class StreamItemModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    item_id: int = Field(alias="itemId")
    label: str
    optional_note: str | None = None
    secret: str = "hidden"


class StrictCountItem(BaseModel):
    count: int


class SampleColor(Enum):
    RED = "red"
    BLUE = "blue"


@dataclasses.dataclass
class SampleRecord:
    name: str
    created_at: datetime.datetime
    uid: UUID
    color: SampleColor
    amount: Decimal


# ---------------------------------------------------------------------------
# 1. SSE Keepalive, Fast-Burst Cancellation & Zero ResourceWarning (4 tests)
# ---------------------------------------------------------------------------


def test_sse_async_keepalive_ping_slow_producer_preserves_generator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_ping_interval(monkeypatch, 0.02)

    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "db-conn"
        finally:
            events.append("dep_closed")

    async def _run() -> list[bytes]:
        ping_seen = anyio.Event()
        received_chunks: list[bytes] = []

        @app.get("/sse-keepalive", response_class=EventSourceResponse)
        async def sse_keepalive(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                yield {"step": 0}
                with anyio.fail_after(3):
                    await ping_seen.wait()
                yield {"step": 1}
            finally:
                await anyio.sleep(0)
                events.append("gen_closed")

        scope = _make_http_scope("/sse-keepalive")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await anyio.sleep(5)
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    received_chunks.append(body)
                    if KEEPALIVE_COMMENT in body:
                        ping_seen.set()

        with anyio.fail_after(5):
            await app(scope, receive, send)
        return received_chunks

    chunks = anyio.run(_run, backend="asyncio")
    assert chunks[0] == b'data: {"step":0}\n\n'
    assert any(KEEPALIVE_COMMENT in chunk for chunk in chunks[1:-1])
    assert chunks[-1] == b'data: {"step":1}\n\n'
    assert events == ["gen_closed", "dep_closed"]


def test_sse_sync_keepalive_ping_and_early_disconnect_ordering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_ping_interval(monkeypatch, 0.02)

    # Sub-case A: Sync SSE generator emits keepalive ping during idle wait & completes
    app_ok = FastAPI()
    ok_events: list[str] = []
    ping_seen = threading.Event()

    async def ok_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            ok_events.append("dep_closed")

    @app_ok.get("/sse-sync-ping", response_class=EventSourceResponse)
    def sse_sync_ping(
        _conn: Annotated[str, Depends(ok_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            yield {"step": 0}
            assert ping_seen.wait(timeout=3.0)
            yield {"step": 1}
        finally:
            ok_events.append("gen_closed")

    async def _run_ok() -> list[bytes]:
        received: list[bytes] = []
        scope = _make_http_scope("/sse-sync-ping")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await anyio.sleep(5)
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    received.append(body)
                    if (
                        KEEPALIVE_COMMENT in body
                        and b'data: {"step":0}\n\n' in received
                    ):
                        ping_seen.set()

        with anyio.fail_after(5):
            await app_ok(scope, receive, send)
        return received

    chunks_ok = anyio.run(_run_ok, backend="asyncio")
    data_chunks = [c for c in chunks_ok if c != KEEPALIVE_COMMENT]
    assert data_chunks == [b'data: {"step":0}\n\n', b'data: {"step":1}\n\n']
    step0_idx = chunks_ok.index(b'data: {"step":0}\n\n')
    assert any(KEEPALIVE_COMMENT in chunk for chunk in chunks_ok[step0_idx + 1 : -1])
    assert chunks_ok[-1] == b'data: {"step":1}\n\n'
    assert ok_events == ["gen_closed", "dep_closed"]

    # Restore default ping interval before Sub-case B so a 20ms keepalive ping
    # cannot fire and trigger disconnect before sse_sync_disc even starts under load.
    monkeypatch.undo()

    # Sub-case B: Sync SSE early disconnect closes generator once before yield dep
    app_disc = FastAPI()
    disc_events: list[str] = []
    close_count = 0
    release_producer = threading.Event()

    async def disc_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            disc_events.append("dep_closed")

    @app_disc.get("/sse-sync-disc", response_class=EventSourceResponse)
    def sse_sync_disc(
        _conn: Annotated[str, Depends(disc_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        nonlocal close_count
        try:
            yield {"step": 0}
            # Wait briefly in chunks so disconnect triggers cleanly while idle
            for idx in range(1, 200):
                if release_producer.wait(timeout=0.01):
                    break
                yield {"step": idx}
        finally:
            close_count += 1
            disc_events.append("gen_closed")

    try:
        chunks_disc = anyio.run(
            _asgi_stream_disconnect_after_n_chunks,
            app_disc,
            "/sse-sync-disc",
            backend="asyncio",
        )
    finally:
        release_producer.set()

    assert len(chunks_disc) >= 1
    assert close_count == 1
    assert disc_events == ["gen_closed", "dep_closed"]


def test_sse_fast_burst_producer_honours_early_disconnect_without_starvation() -> None:
    def _run_case(spec_version: str) -> None:
        app = FastAPI()
        events: list[str] = []
        produced: list[int] = []

        async def request_scope_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                events.append("dep_closed")

        @app.get("/sse-burst", response_class=EventSourceResponse)
        async def sse_burst(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                for idx in range(500):
                    produced.append(idx)
                    yield {"i": idx}
            finally:
                await anyio.sleep(0)
                events.append("gen_closed")

        async def _drive() -> list[bytes]:
            return await _asgi_stream_disconnect_after_n_chunks(
                app,
                "/sse-burst",
                chunks_before_disconnect=3,
                spec_version=spec_version,
            )

        chunks = anyio.run(_drive, backend="asyncio")
        assert len(chunks) >= 3
        assert len(produced) < 50, (
            f"ASGI {spec_version}: fast SSE producer was not cancelled promptly "
            f"(produced {len(produced)}/500 items)"
        )
        assert events == ["gen_closed", "dep_closed"]

    for spec_version in ("2.3", "2.4"):
        _run_case(spec_version)


def test_sse_fast_burst_no_await_finally_early_disconnect_no_broken_resource_error() -> (
    None
):
    def _run_case(spec_version: str) -> None:
        app = FastAPI()
        events: list[str] = []
        produced: list[int] = []
        loop_errors: list[dict[str, Any]] = []

        async def request_scope_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                events.append("dep_closed")

        @app.get("/sse-burst-sync-finally", response_class=EventSourceResponse)
        async def sse_burst_sync_finally(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                for idx in range(500):
                    produced.append(idx)
                    yield {"i": idx}
            finally:
                events.append("gen_closed")

        async def _drive() -> list[bytes]:
            loop = asyncio.get_running_loop()
            prev_handler = loop.get_exception_handler()

            def _capture_exc(
                _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
            ) -> None:
                loop_errors.append(context)

            loop.set_exception_handler(_capture_exc)
            try:
                chunks = await _asgi_stream_disconnect_after_n_chunks(
                    app,
                    "/sse-burst-sync-finally",
                    chunks_before_disconnect=3,
                    spec_version=spec_version,
                )
                await anyio.sleep(0)
                gc.collect()
                await anyio.sleep(0)
                return chunks
            finally:
                loop.set_exception_handler(prev_handler)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ResourceWarning)
            chunks = anyio.run(_drive, backend="asyncio")
            gc.collect()

        resource_warnings = [
            w for w in caught if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]
        assert loop_errors == []
        assert len(chunks) >= 3
        assert len(produced) < 50, (
            f"ASGI {spec_version}: fast SSE producer was not cancelled promptly "
            f"(produced {len(produced)}/500 items)"
        )
        assert events == ["gen_closed", "dep_closed"]

    for spec_version in ("2.3", "2.4"):
        _run_case(spec_version)


def test_sse_zero_resource_warnings_and_unretrieved_tasks_across_lifecycle() -> None:
    class LifecycleError(RuntimeError):
        pass

    app = FastAPI()

    @app.get("/sse-normal", response_class=EventSourceResponse)
    async def sse_normal() -> AsyncIterator[dict[str, int]]:
        for i in range(5):
            yield {"i": i}

    @app.get("/sse-disconnect", response_class=EventSourceResponse)
    async def sse_disconnect() -> AsyncIterator[dict[str, int]]:
        for i in range(200):
            yield {"i": i}
            await anyio.sleep(0)

    @app.get("/sse-error", response_class=EventSourceResponse)
    async def sse_error() -> AsyncIterator[dict[str, int]]:
        yield {"i": 0}
        await anyio.sleep(0)
        raise LifecycleError("sse-lifecycle-boom")

    async def _run_all() -> tuple[list[dict[str, Any]], BaseException | None]:
        all_loop_errors: list[dict[str, Any]] = []

        # 1) Normal completion
        chunks_norm, err_norm, loop_errs_1 = await _asgi_run_to_completion_or_error(
            app, "/sse-normal"
        )
        assert err_norm is None
        assert len(chunks_norm) == 5
        all_loop_errors.extend(loop_errs_1)

        # 2) Early disconnect
        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()
        disc_loop_errors: list[dict[str, Any]] = []

        def _capture_disc(
            _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            disc_loop_errors.append(context)

        loop.set_exception_handler(_capture_disc)
        try:
            chunks_disc = await _asgi_stream_disconnect_after_n_chunks(
                app, "/sse-disconnect", chunks_before_disconnect=2
            )
            assert len(chunks_disc) >= 2
            await anyio.sleep(0)
            gc.collect()
            await anyio.sleep(0)
        finally:
            loop.set_exception_handler(prev_handler)
        all_loop_errors.extend(disc_loop_errors)

        # 3) Mid-stream exception
        chunks_err, err_mid, loop_errs_3 = await _asgi_run_to_completion_or_error(
            app, "/sse-error"
        )
        assert len(chunks_err) >= 1
        all_loop_errors.extend(loop_errs_3)
        return all_loop_errors, err_mid

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        loop_errors, mid_exc = anyio.run(_run_all, backend="asyncio")
        gc.collect()

    resource_warnings = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert resource_warnings == [], [str(w.message) for w in resource_warnings]
    assert loop_errors == []
    assert mid_exc is not None
    leaves = _collect_exception_leaves(mid_exc)
    assert len(leaves) == 1
    assert isinstance(leaves[0], LifecycleError)


# ---------------------------------------------------------------------------
# 2. SSE Wire-Framing & Finite-JSON Fast-Path Parity (4 tests)
# ---------------------------------------------------------------------------


def test_sse_framing_parity_plain_models_utf8_and_zero_decode() -> None:
    app = FastAPI()

    plain_payload = {
        "greeting": "你好世界 🚀",
        "multiline": 'line1\nline2\r\nline3\r"quoted"',
        "nested": {"ok": True, "count": 7},
    }
    typed_item = StreamItemModel(
        item_id=42,
        label=" café ☕ ",
        optional_note=None,
        secret="do-not-leak",
    )

    @app.get("/sse-plain", response_class=EventSourceResponse, response_model=None)
    async def sse_plain() -> AsyncIterator[dict[str, Any]]:
        yield plain_payload

    @app.get("/sse-plain-typed", response_class=EventSourceResponse)
    async def sse_plain_typed() -> AsyncIterator[dict[str, Any]]:
        yield plain_payload

    @app.get(
        "/sse-typed",
        response_class=EventSourceResponse,
        response_model_by_alias=True,
        response_model_exclude_none=True,
        response_model_exclude={"secret"},
    )
    async def sse_typed() -> AsyncIterator[StreamItemModel]:
        yield typed_item

    @app.get("/sse-wrapped-model", response_class=EventSourceResponse)
    async def sse_wrapped_model() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=typed_item, event="item", id="m-42")

    client = TestClient(app)

    r_plain = client.get("/sse-plain")
    assert r_plain.status_code == 200
    assert r_plain.headers["content-type"].startswith("text/event-stream")
    expected_plain = format_sse_event(data_str=json.dumps(plain_payload))
    assert r_plain.content == expected_plain

    r_plain_typed = client.get("/sse-plain-typed")
    assert r_plain_typed.status_code == 200
    assert r_plain_typed.content == format_sse_event(
        data_str=json.dumps(plain_payload, separators=(",", ":"), ensure_ascii=False)
    )

    r_typed = client.get("/sse-typed")
    assert r_typed.status_code == 200
    expected_typed_json = typed_item.model_dump_json(
        by_alias=True, exclude_none=True, exclude={"secret"}
    )
    assert r_typed.content == format_sse_event(data_str=expected_typed_json)
    assert b"do-not-leak" not in r_typed.content
    assert b"optional_note" not in r_typed.content
    assert b'"itemId":42' in r_typed.content

    r_wrapped = client.get("/sse-wrapped-model")
    assert r_wrapped.status_code == 200
    expected_wrapped = format_sse_event(
        data_str=typed_item.model_dump_json(),
        event="item",
        id="m-42",
    )
    assert r_wrapped.content == expected_wrapped


def test_sse_server_sent_event_line_terminators_and_field_ordering() -> None:
    app = FastAPI()

    json_text = "l1\nl2\r\nl3\rl4\u2028\u2029\v"
    raw_text = "a\nb\r\nc\rd\u2028e\u2029f\vg\n"

    @app.get("/sse-events", response_class=EventSourceResponse)
    async def sse_events() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=json_text)
        yield ServerSentEvent(raw_data=raw_text)
        yield ServerSentEvent(
            comment="c1\nc2\r\nc3\rc4",
            event="update",
            data={"k": 1},
            id="evt-42",
            retry=5000,
        )
        yield ServerSentEvent(comment="heartbeat")
        yield ServerSentEvent()

    client = TestClient(app)
    resp = client.get("/sse-events")
    assert resp.status_code == 200

    expected_chunks = [
        # 1) JSON data escapes all terminators onto a single data: line
        f"data: {json.dumps(json_text)}\n\n".encode(),
        # 2) raw_data splits ONLY on \n, \r\n, \r (NOT \u2028, \u2029, \v)
        ("data: a\ndata: b\ndata: c\ndata: d\u2028e\u2029f\vg\ndata: \n\n").encode(),
        # 3) Exact WHATWG field ordering: comment -> event -> data -> id -> retry
        (
            b": c1\n"
            b": c2\n"
            b": c3\n"
            b": c4\n"
            b"event: update\n"
            b'data: {"k": 1}\n'
            b"id: evt-42\n"
            b"retry: 5000\n"
            b"\n"
        ),
        # 4) Comment-only event (no data: line)
        b": heartbeat\n\n",
        # 5) Empty event (matches format_sse_event() == b"\n")
        format_sse_event(),
    ]
    assert resp.content == b"".join(expected_chunks)


def test_streaming_non_finite_floats_normalized_without_mutating_source() -> None:
    app = FastAPI()

    source_payload: dict[str, Any] = {
        "nan": float("nan"),
        "inf": float("inf"),
        "ninf": float("-inf"),
        "finite": 1.25,
        "nested": {
            "dec_nan": Decimal("NaN"),
            "dec_inf": Decimal("Infinity"),
            "dec_ninf": Decimal("-Infinity"),
            "arr": [float("nan"), 2.5, float("inf"), float("-inf")],
        },
    }

    @app.get("/sse-plain-nan", response_class=EventSourceResponse, response_model=None)
    async def sse_plain_nan() -> AsyncIterator[Any]:
        yield float("nan")
        yield source_payload

    @app.get("/sse-event-nan", response_class=EventSourceResponse)
    async def sse_event_nan() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=source_payload, event="metrics")

    @app.get("/jsonl-async-nan", response_model=None)
    async def jsonl_async_nan() -> AsyncIterator[Any]:
        yield float("inf")
        yield source_payload

    @app.get("/jsonl-sync-nan", response_model=None)
    def jsonl_sync_nan() -> Iterator[Any]:
        yield float("-inf")
        yield source_payload

    def _strict_json_loads(raw: str) -> Any:
        def _reject_constant(val: str) -> Any:
            raise AssertionError(f"Non-standard JSON constant emitted: {val}")

        return json.loads(raw, parse_constant=_reject_constant)

    expected_dict = {
        "nan": None,
        "inf": None,
        "ninf": None,
        "finite": 1.25,
        "nested": {
            "dec_nan": None,
            "dec_inf": None,
            "dec_ninf": None,
            "arr": [None, 2.5, None, None],
        },
    }

    client = TestClient(app)

    # 1) Plain SSE
    r_sse = client.get("/sse-plain-nan")
    assert r_sse.status_code == 200
    sse_frames = [f for f in r_sse.text.split("\n\n") if f]
    assert len(sse_frames) == 2
    assert _strict_json_loads(sse_frames[0].removeprefix("data: ")) is None
    assert _strict_json_loads(sse_frames[1].removeprefix("data: ")) == expected_dict

    # 2) ServerSentEvent(data=...)
    r_evt = client.get("/sse-event-nan")
    assert r_evt.status_code == 200
    evt_lines = [line for line in r_evt.text.splitlines() if line]
    assert evt_lines[0] == "event: metrics"
    assert _strict_json_loads(evt_lines[1].removeprefix("data: ")) == expected_dict

    # 3) Async JSONL
    r_async_jsonl = client.get("/jsonl-async-nan")
    assert r_async_jsonl.status_code == 200
    async_lines = r_async_jsonl.text.splitlines()
    assert len(async_lines) == 2
    assert _strict_json_loads(async_lines[0]) is None
    assert _strict_json_loads(async_lines[1]) == expected_dict

    # 4) Sync JSONL
    r_sync_jsonl = client.get("/jsonl-sync-nan")
    assert r_sync_jsonl.status_code == 200
    sync_lines = r_sync_jsonl.text.splitlines()
    assert len(sync_lines) == 2
    assert _strict_json_loads(sync_lines[0]) is None
    assert _strict_json_loads(sync_lines[1]) == expected_dict

    # Verify original caller dict/list was NOT mutated in-place
    assert math.isnan(source_payload["nan"])
    assert math.isinf(source_payload["inf"]) and source_payload["inf"] > 0
    assert math.isinf(source_payload["ninf"]) and source_payload["ninf"] < 0
    assert source_payload["nested"]["dec_nan"].is_nan()
    assert math.isnan(source_payload["nested"]["arr"][0])


def test_streaming_finite_json_fast_path_matches_exact_bytes_and_custom_types() -> None:
    app = FastAPI()
    sample_dt = datetime.datetime(2026, 11, 27, 12, 30, 45, tzinfo=datetime.UTC)
    sample_uid = UUID("12345678-1234-5678-1234-567812345678")

    items: list[Any] = [
        {"i": 1, "f": 3.14159, "neg_zero": -0.0, "tiny": 1e-10, "ok": True, "n": None},
        {
            "dt": sample_dt,
            "uid": sample_uid,
            "color": SampleColor.BLUE,
            "dec": Decimal("12.50"),
            "rec": SampleRecord(
                name="alpha",
                created_at=sample_dt,
                uid=sample_uid,
                color=SampleColor.RED,
                amount=Decimal("99.95"),
            ),
        },
    ]
    expected_json_bytes = [
        json.dumps(_normalize_non_finite_floats(jsonable_encoder(item))).encode("utf-8")
        for item in items
    ]

    @app.get("/sse-finite", response_class=EventSourceResponse, response_model=None)
    async def sse_finite() -> AsyncIterator[Any]:
        for item in items:
            yield item

    @app.get("/sse-event-finite", response_class=EventSourceResponse)
    async def sse_event_finite() -> AsyncIterator[ServerSentEvent]:
        for item in items:
            yield ServerSentEvent(data=item)

    @app.get("/jsonl-async-finite", response_model=None)
    async def jsonl_async_finite() -> AsyncIterator[Any]:
        for item in items:
            yield item

    @app.get("/jsonl-sync-finite", response_model=None)
    def jsonl_sync_finite() -> Iterator[Any]:
        yield from items

    client = TestClient(app)

    expected_sse_wire = b"".join(
        b"data: " + payload + b"\n\n" for payload in expected_json_bytes
    )
    expected_jsonl_wire = b"".join(payload + b"\n" for payload in expected_json_bytes)

    assert client.get("/sse-finite").content == expected_sse_wire
    assert client.get("/sse-event-finite").content == expected_sse_wire
    assert client.get("/jsonl-async-finite").content == expected_jsonl_wire
    assert client.get("/jsonl-sync-finite").content == expected_jsonl_wire


# ---------------------------------------------------------------------------
# 3. _AsyncGeneratorStreamRunner Backpressure, Lifecycle, Errors & Zero-Cycle
# ---------------------------------------------------------------------------


def test_async_runner_strict_pull_on_demand_backpressure() -> None:
    produced: list[int] = []
    closed_events: list[str] = []

    async def _run() -> None:
        async def source_gen() -> AsyncIterator[int]:
            try:
                for idx in range(10):
                    produced.append(idx)
                    yield idx
            finally:
                closed_events.append("closed")

        runner = _AsyncGeneratorStreamRunner(source_gen(), transform=lambda x: x * 10)

        # Before first pull, producer has NOT started
        await asyncio.sleep(0)
        assert produced == []

        # Pull item 0 -> producer yields 0 and MUST pause (zero eager prefetch of 1)
        val0 = await runner.__anext__()
        assert val0 == 0
        assert produced == [0]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert produced == [0]

        # Pull item 1 -> producer advances to 1 only
        val1 = await runner.__anext__()
        assert val1 == 10
        assert produced == [0, 1]
        await asyncio.sleep(0)
        assert produced == [0, 1]

        # Early close -> item 2 is never produced, finally runs once
        await runner.aclose()
        assert produced == [0, 1]
        assert closed_events == ["closed"]

        # Subsequent __anext__ raises StopAsyncIteration and does not double-close
        with pytest.raises(StopAsyncIteration):
            await runner.__anext__()
        await runner.aclose()
        assert closed_events == ["closed"]

    anyio.run(_run, backend="asyncio")


def test_async_runner_mid_await_disconnect_runs_async_finally_before_yield_dep() -> (
    None
):
    def _run_case(mode: str) -> None:
        app = FastAPI()
        events: list[str] = []

        async def request_scope_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                events.append("dep_finally")

        async def _run() -> list[bytes]:
            entered_await = anyio.Event()
            never_fired = anyio.Event()

            if mode == "jsonl":

                @app.get("/mid-await")
                async def jsonl_mid(
                    _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
                ) -> AsyncIterator[dict[str, int]]:
                    try:
                        yield {"seq": 0}
                        entered_await.set()
                        await never_fired.wait()
                    finally:
                        events.append("gen_finally_start")
                        await anyio.sleep(0)
                        events.append("gen_finally_done")
            else:

                @app.get("/mid-await", response_class=StreamingResponse)
                async def raw_mid(
                    _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
                ) -> AsyncIterator[bytes]:
                    try:
                        yield b"chunk-0\n"
                        entered_await.set()
                        await never_fired.wait()
                    finally:
                        events.append("gen_finally_start")
                        await anyio.sleep(0)
                        events.append("gen_finally_done")

            return await _asgi_stream_disconnect_after_n_chunks(
                app,
                "/mid-await",
                chunks_before_disconnect=1,
                wait_before_disconnect=entered_await,
            )

        chunks = anyio.run(_run, backend="asyncio")
        assert len(chunks) >= 1
        assert events == ["gen_finally_start", "gen_finally_done", "dep_finally"], (
            f"mode={mode}: unexpected teardown order {events}"
        )

    for mode in ("jsonl", "raw"):
        _run_case(mode)


def test_async_runner_transform_validation_error_and_producer_exception_cleanup() -> (
    None
):
    # Sub-case A: _transform raises ResponseValidationError on chunk 1
    app_val = FastAPI()
    val_events: list[str] = []

    async def val_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            val_events.append("dep_closed")

    @app_val.get("/jsonl-invalid")
    async def jsonl_invalid(
        _conn: Annotated[str, Depends(val_dep, scope="request")],
    ) -> AsyncIterator[StrictCountItem]:
        try:
            yield StrictCountItem(count=1)
            bad_item: Any = {"count": "not-an-int"}
            yield bad_item
        finally:
            await anyio.sleep(0)
            val_events.append("gen_closed")

    chunks_val, exc_val, loop_errs_val = anyio.run(
        _asgi_run_to_completion_or_error, app_val, "/jsonl-invalid", backend="asyncio"
    )
    assert len(chunks_val) >= 1
    assert exc_val is not None
    val_leaves = _collect_exception_leaves(exc_val)
    assert len(val_leaves) == 1
    assert isinstance(val_leaves[0], ResponseValidationError)
    assert val_leaves[0].endpoint_ctx is not None
    assert val_leaves[0].endpoint_ctx["path"] == "GET /jsonl-invalid"
    assert val_events == ["gen_closed", "dep_closed"]
    assert loop_errs_val == []

    # Sub-case B: producer raises RuntimeError after chunk 0 on JSONL & raw stream
    class RunnerBoom(RuntimeError):
        pass

    def _run_error_case(mode: str) -> None:
        app_err = FastAPI()
        err_events: list[str] = []

        async def err_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                err_events.append("dep_closed")

        if mode == "jsonl":

            @app_err.get("/err-stream")
            async def jsonl_err(
                _conn: Annotated[str, Depends(err_dep, scope="request")],
            ) -> AsyncIterator[dict[str, int]]:
                try:
                    yield {"seq": 0}
                    await anyio.sleep(0)
                    raise RunnerBoom("runner-boom")
                finally:
                    await anyio.sleep(0)
                    err_events.append("gen_closed")
        else:

            @app_err.get("/err-stream", response_class=StreamingResponse)
            async def raw_err(
                _conn: Annotated[str, Depends(err_dep, scope="request")],
            ) -> AsyncIterator[bytes]:
                try:
                    yield b"chunk-0\n"
                    await anyio.sleep(0)
                    raise RunnerBoom("runner-boom")
                finally:
                    await anyio.sleep(0)
                    err_events.append("gen_closed")

        chunks_err, exc_err, loop_errs = anyio.run(
            _asgi_run_to_completion_or_error, app_err, "/err-stream", backend="asyncio"
        )
        assert len(chunks_err) >= 1
        assert exc_err is not None
        leaves = _collect_exception_leaves(exc_err)
        assert len(leaves) == 1
        assert isinstance(leaves[0], RunnerBoom)
        assert str(leaves[0]) == "runner-boom"
        assert err_events == ["gen_closed", "dep_closed"]
        assert loop_errs == []

    for mode in ("jsonl", "raw"):
        _run_error_case(mode)


def test_async_runner_immediate_refcount_reclamation_no_cycles() -> None:
    async def _exhaust_and_drop(
        with_transform: bool,
    ) -> tuple[weakref.ref[Any], weakref.ref[Any]]:
        async def _gen() -> AsyncIterator[int]:
            yield 1
            yield 2

        gen = _gen()
        runner = _AsyncGeneratorStreamRunner(
            gen,
            transform=(lambda v: v + 1) if with_transform else None,
        )
        runner_ref: weakref.ref[Any] = weakref.ref(runner)
        gen_ref: weakref.ref[Any] = weakref.ref(gen)
        items = [item async for item in runner]
        assert items == ([2, 3] if with_transform else [1, 2])
        return runner_ref, gen_ref

    async def _early_close_and_drop() -> tuple[weakref.ref[Any], weakref.ref[Any]]:
        async def _gen() -> AsyncIterator[int]:
            for idx in range(50):
                yield idx

        gen = _gen()
        runner = _AsyncGeneratorStreamRunner(gen)
        runner_ref: weakref.ref[Any] = weakref.ref(runner)
        gen_ref: weakref.ref[Any] = weakref.ref(gen)
        first = await runner.__anext__()
        assert first == 0
        await runner.aclose()
        return runner_ref, gen_ref

    async def _run() -> None:
        # Disable cyclic GC so reclamation MUST occur via pure CPython refcounting
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for with_transform in (False, True):
                r_ref, g_ref = await _exhaust_and_drop(with_transform)
                await asyncio.sleep(0)
                assert r_ref() is None, (
                    f"Runner leaked ref cycle on exhaustion (transform={with_transform})"
                )
                assert g_ref() is None, (
                    f"Generator leaked ref cycle on exhaustion (transform={with_transform})"
                )

            r_ref_early, g_ref_early = await _early_close_and_drop()
            await asyncio.sleep(0)
            assert r_ref_early() is None, "Runner leaked ref cycle on early aclose()"
            assert g_ref_early() is None, "Generator leaked ref cycle on early aclose()"
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_run, backend="asyncio")


def test_async_runner_preserves_contextvars_across_yields_and_finally() -> None:
    trace_id_var: ContextVar[str] = ContextVar("stream_trace_id", default="unset")
    finally_observed: dict[int, str] = {}

    app = FastAPI()

    async def set_trace_dep(req_id: int) -> AsyncIterator[str]:
        token = trace_id_var.set(f"req-{req_id}")
        try:
            yield f"req-{req_id}"
        finally:
            trace_id_var.reset(token)

    @app.get("/ctx-jsonl/{req_id}")
    async def ctx_jsonl(
        req_id: int,
        _trace: Annotated[str, Depends(set_trace_dep, scope="request")],
    ) -> AsyncIterator[dict[str, Any]]:
        try:
            for step in range(4):
                await anyio.sleep(0)
                yield {"req_id": req_id, "step": step, "ctx": trace_id_var.get()}
        finally:
            await anyio.sleep(0)
            finally_observed[req_id] = trace_id_var.get()

    @app.get("/ctx-raw/{req_id}", response_class=StreamingResponse)
    async def ctx_raw(
        req_id: int,
        _trace: Annotated[str, Depends(set_trace_dep, scope="request")],
    ) -> AsyncIterator[bytes]:
        try:
            for step in range(4):
                await anyio.sleep(0)
                yield f"{req_id}:{step}:{trace_id_var.get()}\n".encode()
        finally:
            await anyio.sleep(0)
            finally_observed[100 + req_id] = trace_id_var.get()

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def _worker(req_id: int) -> None:
                r_jsonl = await client.get(f"/ctx-jsonl/{req_id}")
                assert r_jsonl.status_code == 200
                rows = [json.loads(line) for line in r_jsonl.text.splitlines()]
                assert rows == [
                    {"req_id": req_id, "step": step, "ctx": f"req-{req_id}"}
                    for step in range(4)
                ]

                r_raw = await client.get(f"/ctx-raw/{req_id}")
                assert r_raw.status_code == 200
                raw_lines = r_raw.text.splitlines()
                assert raw_lines == [
                    f"{req_id}:{step}:req-{req_id}" for step in range(4)
                ]

            async with anyio.create_task_group() as tg:
                for req_id in range(6):
                    tg.start_soon(_worker, req_id)

    anyio.run(_run, backend="asyncio")
    for req_id in range(6):
        assert finally_observed[req_id] == f"req-{req_id}"
        assert finally_observed[100 + req_id] == f"req-{req_id}"


# ---------------------------------------------------------------------------
# 4. Sync JSONL / SSE / Raw Generator Abnormal Disconnect & Deferred Limiter
# ---------------------------------------------------------------------------


def test_sync_jsonl_abnormal_disconnect_closes_once_before_request_yield_dep() -> None:
    def _run_case(spec_version: str) -> None:
        app = FastAPI()
        events: list[str] = []
        close_count = 0

        async def request_scope_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                events.append("dep_closed")

        @app.get("/sync-jsonl-disc")
        def sync_jsonl_disc(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[dict[str, int]]:
            nonlocal close_count
            try:
                for idx in range(200):
                    yield {"seq": idx}
            finally:
                close_count += 1
                events.append("gen_closed")

        async def _drive() -> list[bytes]:
            return await _asgi_stream_disconnect_after_n_chunks(
                app,
                "/sync-jsonl-disc",
                chunks_before_disconnect=1,
                spec_version=spec_version,
                hold_send_on_disconnect=(spec_version == "2.3"),
            )

        chunks = anyio.run(_drive, backend="asyncio")
        assert len(chunks) >= 1
        assert close_count == 1
        assert events == ["gen_closed", "dep_closed"]

    for spec_version in ("2.3", "2.4"):
        _run_case(spec_version)


def test_sync_raw_streaming_response_abnormal_disconnect_and_normal_completion() -> (
    None
):
    # Normal completion (deferred CapacityLimiter never needed)
    app_ok = FastAPI()
    ok_events: list[str] = []
    ok_close_count = 0

    async def ok_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            ok_events.append("dep_closed")

    @app_ok.get("/sync-raw-ok", response_class=StreamingResponse)
    def sync_raw_ok(
        _conn: Annotated[str, Depends(ok_dep, scope="request")],
    ) -> Iterator[bytes]:
        nonlocal ok_close_count
        try:
            for idx in range(5):
                yield f"row-{idx}\n".encode()
        finally:
            ok_close_count += 1
            ok_events.append("gen_closed")

    client = TestClient(app_ok)
    resp = client.get("/sync-raw-ok")
    assert resp.status_code == 200
    assert resp.text.splitlines() == [f"row-{idx}" for idx in range(5)]
    assert ok_close_count == 1
    assert ok_events == ["gen_closed", "dep_closed"]

    # Abnormal early disconnect (both ASGI 2.3 and 2.4)
    def _run_disc_case(spec_version: str) -> None:
        app_disc = FastAPI()
        disc_events: list[str] = []
        disc_close_count = 0

        async def disc_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                disc_events.append("dep_closed")

        @app_disc.get("/sync-raw-disc", response_class=StreamingResponse)
        def sync_raw_disc(
            _conn: Annotated[str, Depends(disc_dep, scope="request")],
        ) -> Iterator[bytes]:
            nonlocal disc_close_count
            try:
                for idx in range(200):
                    yield f"row-{idx}\n".encode()
            finally:
                disc_close_count += 1
                disc_events.append("gen_closed")

        async def _drive() -> list[bytes]:
            return await _asgi_stream_disconnect_after_n_chunks(
                app_disc,
                "/sync-raw-disc",
                chunks_before_disconnect=1,
                spec_version=spec_version,
                hold_send_on_disconnect=(spec_version == "2.3"),
            )

        chunks = anyio.run(_drive, backend="asyncio")
        assert len(chunks) >= 1
        assert disc_close_count == 1
        assert disc_events == ["gen_closed", "dep_closed"]

    for spec_version in ("2.3", "2.4"):
        _run_disc_case(spec_version)


def test_sync_jsonl_mid_stream_exception_and_validation_error_single_close() -> None:
    # Sub-case A: Sync JSONL ResponseValidationError on chunk 1
    app_val = FastAPI()
    val_events: list[str] = []
    val_closes = 0

    async def val_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            val_events.append("dep_closed")

    @app_val.get("/sync-jsonl-bad")
    def sync_jsonl_bad(
        _conn: Annotated[str, Depends(val_dep, scope="request")],
    ) -> Iterator[StrictCountItem]:
        nonlocal val_closes
        try:
            yield StrictCountItem(count=1)
            bad_item: Any = {"count": "bad"}
            yield bad_item
        finally:
            val_closes += 1
            val_events.append("gen_closed")

    chunks_val, exc_val, loop_errs_val = anyio.run(
        _asgi_run_to_completion_or_error, app_val, "/sync-jsonl-bad", backend="asyncio"
    )
    assert len(chunks_val) >= 1
    assert exc_val is not None
    val_leaves = _collect_exception_leaves(exc_val)
    assert len(val_leaves) == 1
    assert isinstance(val_leaves[0], ResponseValidationError)
    assert val_leaves[0].endpoint_ctx is not None
    assert val_leaves[0].endpoint_ctx["path"] == "GET /sync-jsonl-bad"
    assert val_closes == 1
    assert val_events == ["gen_closed", "dep_closed"]
    assert loop_errs_val == []

    # Sub-case B & C: Sync JSONL & Sync SSE mid-stream RuntimeError -> single close + zero warnings
    class SyncStreamBoom(RuntimeError):
        pass

    def _run_sync_error_case(mode: str) -> None:
        app_err = FastAPI()
        err_events: list[str] = []
        err_closes = 0

        async def err_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                err_events.append("dep_closed")

        if mode == "jsonl":

            @app_err.get("/sync-err")
            def sync_jsonl_err(
                _conn: Annotated[str, Depends(err_dep, scope="request")],
            ) -> Iterator[dict[str, int]]:
                nonlocal err_closes
                try:
                    yield {"seq": 0}
                    raise SyncStreamBoom("sync-jsonl-boom")
                finally:
                    err_closes += 1
                    err_events.append("gen_closed")
        else:

            @app_err.get("/sync-err", response_class=EventSourceResponse)
            def sync_sse_err(
                _conn: Annotated[str, Depends(err_dep, scope="request")],
            ) -> Iterator[dict[str, int]]:
                nonlocal err_closes
                try:
                    yield {"seq": 0}
                    raise SyncStreamBoom("sync-sse-boom")
                finally:
                    err_closes += 1
                    err_events.append("gen_closed")

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ResourceWarning)
            chunks_err, exc_err, loop_errs = anyio.run(
                _asgi_run_to_completion_or_error,
                app_err,
                "/sync-err",
                backend="asyncio",
            )
            gc.collect()

        resource_warnings = [
            w for w in caught if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]
        assert len(chunks_err) >= 1
        assert exc_err is not None
        leaves = _collect_exception_leaves(exc_err)
        assert len(leaves) == 1
        assert isinstance(leaves[0], SyncStreamBoom)
        assert err_closes == 1
        assert err_events == ["gen_closed", "dep_closed"]
        assert loop_errs == []

    for mode in ("jsonl", "sse"):
        _run_sync_error_case(mode)
