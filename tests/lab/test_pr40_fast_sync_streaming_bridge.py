"""Deterministic red-to-green tests for PR #40 single-worker sync streaming bridge.

Locks:
1. Zero per-chunk `iterate_in_threadpool` / `to_thread.run_sync` fan-out across
   50-chunk sync JSONL, sync raw `StreamingResponse`, and sync SSE on `asyncio`.
2. 0 ms TTFB (chunk 0 delivered to `send()` before `next()` #2 runs), bounded
   backpressure on paused consumers, and concurrent `ContextVar` isolation.
3. Exact error ordering (preceding chunks flushed before mid-stream exception /
   `ResponseValidationError` / `.close()` exception), PR #11 F3 raw
   `asyncio.Task.cancel()` ownership handoff (while blocked in `next()` or
   `send()`), AnyIO `CancelScope` `gen_closed`-before-`dep_closed` ordering,
   infinite-generator cancellation, and zero-cycle CPython refcount reclamation.
4. Full fallback parity for monkeypatched `iterate_in_threadpool` /
   `to_thread.run_sync`, custom `StreamingResponse` subclasses, Trio backend,
   and sync SSE keepalive pings.
"""

import asyncio
import cProfile
import functools
import gc
import json
import pstats
import threading
import warnings
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from contextvars import ContextVar
from typing import Annotated, Any

import anyio
import fastapi.routing
import fastapi.sse
import httpx
import pytest
from anyio import to_thread
from fastapi import Depends, FastAPI
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.sse import KEEPALIVE_COMMENT, ServerSentEvent
from pydantic import BaseModel
from starlette.concurrency import (
    iterate_in_threadpool as starlette_iterate_in_threadpool,
)


def _make_http_scope(path: str, *, spec_version: str = "2.4") -> dict[str, Any]:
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


class _StreamRow(BaseModel):
    idx: int
    label: str


# ---------------------------------------------------------------------------
# 1. cProfile Call-Count Lock (Honest RED before PR #40)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["jsonl", "raw", "sse"])
def test_pr40_sync_streaming_eliminates_per_chunk_threadpool_dispatch(
    mode: str,
) -> None:
    app = FastAPI()
    chunk_count = 50

    if mode == "jsonl":

        @app.get("/stream")
        def sync_jsonl() -> Iterator[_StreamRow]:
            for idx in range(chunk_count):
                yield _StreamRow(idx=idx, label=f"row-{idx}")

    elif mode == "raw":

        @app.get("/stream", response_class=StreamingResponse)
        def sync_raw() -> Iterator[bytes]:
            for idx in range(chunk_count):
                yield f"chunk-{idx}\n".encode()

    else:

        @app.get("/stream", response_class=EventSourceResponse)
        def sync_sse() -> Iterator[Any]:
            for idx in range(chunk_count):
                if idx % 10 == 0:
                    yield ServerSentEvent(
                        data=_StreamRow(idx=idx, label=f"row-{idx}"),
                        event="tick",
                        id=str(idx),
                    )
                else:
                    yield _StreamRow(idx=idx, label=f"row-{idx}")

    async def _run_once() -> list[bytes]:
        scope = _make_http_scope("/stream", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)

        await app(scope, receive, send)
        return chunks

    async def _drive() -> tuple[list[bytes], dict[str, int]]:
        # Warm route dispatch / model serializers
        warm_chunks = await _run_once()
        assert len(warm_chunks) == chunk_count

        prof = cProfile.Profile()
        prof.enable()
        try:
            chunks = await _run_once()
        finally:
            prof.disable()

        pstats_obj: Any = pstats.Stats(prof)
        stats: dict[Any, Any] = pstats_obj.stats
        counts = {"iterate_in_threadpool": 0, "run_sync": 0, "copy_context": 0}
        for (filename, _line, funcname), stat_val in stats.items():
            ncalls = stat_val[1]
            norm = filename.replace("\\", "/")
            if (
                funcname == "iterate_in_threadpool"
                and "starlette/concurrency.py" in norm
            ):
                counts["iterate_in_threadpool"] += ncalls
            elif funcname == "run_sync" and "anyio/to_thread.py" in norm:
                counts["run_sync"] += ncalls
            elif funcname == "copy_context":
                counts["copy_context"] += ncalls
        return chunks, counts

    chunks, counts = anyio.run(_drive, backend="asyncio")
    assert len(chunks) == chunk_count
    if mode == "jsonl":
        parsed = [json.loads(c.decode("utf-8")) for c in chunks]
        assert parsed == [{"idx": i, "label": f"row-{i}"} for i in range(chunk_count)]
    elif mode == "raw":
        assert chunks == [f"chunk-{i}\n".encode() for i in range(chunk_count)]
    else:
        assert chunks[0] == b'event: tick\ndata: {"idx":0,"label":"row-0"}\nid: 0\n\n'
        assert chunks[1] == b'data: {"idx":1,"label":"row-1"}\n\n'
        assert chunks[-1] == b'data: {"idx":49,"label":"row-49"}\n\n'

    assert counts["iterate_in_threadpool"] == 0, counts
    # Single `to_thread.run_sync` coroutine invocation (4 cProfile steps vs 204 before)
    assert counts["run_sync"] <= 4, counts
    assert counts["copy_context"] <= 1, counts


# ---------------------------------------------------------------------------
# 2. 0 ms TTFB, Bounded Backpressure, and ContextVar Isolation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["jsonl", "raw", "sse"])
def test_pr40_sync_bridge_zero_ttfb_and_bounded_backpressure(mode: str) -> None:
    # Sub-case A: 0 ms TTFB — chunk 0 MUST reach send() before next() #2 runs
    app_ttfb = FastAPI()
    chunk0_sent = threading.Event()
    next2_saw_chunk0_sent = False

    def _ttfb_gen() -> Iterator[Any]:
        nonlocal next2_saw_chunk0_sent
        yield b"first\n" if mode == "raw" else {"seq": 0}
        next2_saw_chunk0_sent = chunk0_sent.wait(timeout=5.0)
        yield b"second\n" if mode == "raw" else {"seq": 1}

    if mode == "jsonl":
        app_ttfb.get("/ttfb")(_ttfb_gen)
    elif mode == "raw":
        app_ttfb.get("/ttfb", response_class=StreamingResponse)(_ttfb_gen)
    else:
        app_ttfb.get("/ttfb", response_class=EventSourceResponse)(_ttfb_gen)

    async def _run_ttfb() -> list[bytes]:
        scope = _make_http_scope("/ttfb", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)
                    if len(chunks) == 1:
                        chunk0_sent.set()

        await asyncio.wait_for(app_ttfb(scope, receive, send), timeout=5.0)
        return chunks

    ttfb_chunks = anyio.run(_run_ttfb, backend="asyncio")
    assert len(ttfb_chunks) == 2
    assert next2_saw_chunk0_sent is True

    # Sub-case B: Bounded backpressure — paused consumer caps in-flight production
    app_bp = FastAPI()
    produced: list[int] = []
    chunk1_produced = threading.Event()
    total_items = 200

    def _bp_gen() -> Iterator[Any]:
        for idx in range(total_items):
            produced.append(idx)
            if idx >= 1:
                chunk1_produced.set()
            yield f"{idx}\n".encode() if mode == "raw" else {"seq": idx}

    if mode == "jsonl":
        app_bp.get("/bp")(_bp_gen)
    elif mode == "raw":
        app_bp.get("/bp", response_class=StreamingResponse)(_bp_gen)
    else:
        app_bp.get("/bp", response_class=EventSourceResponse)(_bp_gen)

    async def _run_bp() -> tuple[list[bytes], int]:
        scope = _make_http_scope("/bp", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []
        produced_while_paused = 0

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            nonlocal produced_while_paused
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)
                    if len(chunks) == 2:
                        # Pause consumer while worker fills its bounded ring
                        assert await asyncio.to_thread(chunk1_produced.wait, 5.0)
                        for _ in range(15):
                            await asyncio.sleep(0)
                        produced_while_paused = len(produced)

        await asyncio.wait_for(app_bp(scope, receive, send), timeout=5.0)
        return chunks, produced_while_paused

    bp_chunks, produced_while_paused = anyio.run(_run_bp, backend="asyncio")
    assert len(bp_chunks) == total_items
    assert produced_while_paused <= 24, (
        f"Expected bounded backpressure (<=24), got {produced_while_paused}/{total_items}"
    )


def test_pr40_sync_bridge_preserves_contextvars_concurrently() -> None:
    trace_var: ContextVar[str] = ContextVar("pr40_sync_trace_var", default="unset")
    finally_seen: dict[str, str] = {}
    app = FastAPI()

    async def set_trace(req_id: int) -> AsyncIterator[str]:
        tok = trace_var.set(f"req-{req_id}")
        try:
            yield f"req-{req_id}"
        finally:
            trace_var.reset(tok)

    @app.get("/jsonl/{req_id}")
    def sync_jsonl(
        req_id: int,
        _t: Annotated[str, Depends(set_trace, scope="request")],
    ) -> Iterator[dict[str, Any]]:
        try:
            for step in range(8):
                yield {"req_id": req_id, "step": step, "ctx": trace_var.get()}
        finally:
            finally_seen[f"jsonl-{req_id}"] = trace_var.get()

    @app.get("/raw/{req_id}", response_class=StreamingResponse)
    def sync_raw(
        req_id: int,
        _t: Annotated[str, Depends(set_trace, scope="request")],
    ) -> Iterator[bytes]:
        try:
            for step in range(8):
                yield f"{req_id}:{step}:{trace_var.get()}\n".encode()
        finally:
            finally_seen[f"raw-{req_id}"] = trace_var.get()

    @app.get("/sse/{req_id}", response_class=EventSourceResponse)
    def sync_sse(
        req_id: int,
        _t: Annotated[str, Depends(set_trace, scope="request")],
    ) -> Iterator[dict[str, Any]]:
        try:
            for step in range(8):
                yield {"req_id": req_id, "step": step, "ctx": trace_var.get()}
        finally:
            finally_seen[f"sse-{req_id}"] = trace_var.get()

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def _worker(req_id: int) -> None:
                r1 = await client.get(f"/jsonl/{req_id}")
                assert r1.status_code == 200
                rows = [json.loads(line) for line in r1.text.splitlines()]
                assert rows == [
                    {"req_id": req_id, "step": step, "ctx": f"req-{req_id}"}
                    for step in range(8)
                ]

                r2 = await client.get(f"/raw/{req_id}")
                assert r2.status_code == 200
                assert r2.text.splitlines() == [
                    f"{req_id}:{step}:req-{req_id}" for step in range(8)
                ]

                r3 = await client.get(f"/sse/{req_id}")
                assert r3.status_code == 200
                data_lines = [
                    json.loads(line.removeprefix("data: "))
                    for line in r3.text.splitlines()
                    if line.startswith("data: ")
                ]
                assert data_lines == [
                    {"req_id": req_id, "step": step, "ctx": f"req-{req_id}"}
                    for step in range(8)
                ]

            async with anyio.create_task_group() as tg:
                for req_id in range(6):
                    tg.start_soon(_worker, req_id)

    anyio.run(_run, backend="asyncio")
    for req_id in range(6):
        assert finally_seen[f"jsonl-{req_id}"] == f"req-{req_id}"
        assert finally_seen[f"raw-{req_id}"] == f"req-{req_id}"
        assert finally_seen[f"sse-{req_id}"] == f"req-{req_id}"


# ---------------------------------------------------------------------------
# 3. Error Flush Ordering, Cancellation, Close Errors, and Zero Cycles
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["jsonl", "raw", "sse"])
def test_pr40_sync_bridge_flushes_buffered_chunks_before_error_and_close_error(
    mode: str,
) -> None:
    # Sub-case A: 5 buffered chunks MUST be delivered BEFORE mid-stream boom
    class _MidBoom(RuntimeError):
        pass

    app = FastAPI()
    events: list[str] = []

    async def req_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    def _boom_gen(
        _conn: Annotated[str, Depends(req_dep, scope="request")],
    ) -> Iterator[Any]:
        try:
            for idx in range(5):
                yield f"c-{idx}\n".encode() if mode == "raw" else {"seq": idx}
            raise _MidBoom(f"boom-{mode}")
        finally:
            events.append("gen_closed")

    if mode == "jsonl":
        app.get("/boom")(_boom_gen)
    elif mode == "raw":
        app.get("/boom", response_class=StreamingResponse)(_boom_gen)
    else:
        app.get("/boom", response_class=EventSourceResponse)(_boom_gen)

    async def _run_boom() -> tuple[list[bytes], BaseException | None]:
        scope = _make_http_scope("/boom", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)

        try:
            await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
        except BaseException as exc:
            return chunks, exc
        return chunks, None

    chunks, exc = anyio.run(_run_boom, backend="asyncio")
    assert len(chunks) == 5
    assert exc is not None
    leaves = _collect_exception_leaves(exc)
    assert len(leaves) == 1
    assert isinstance(leaves[0], _MidBoom)
    assert events == ["gen_closed", "dep_closed"]

    # Sub-case B: .close() raising after normal exhaustion propagates once
    class _CloseBoomIter:
        def __init__(self) -> None:
            self._idx = 0

        def __iter__(self) -> "_CloseBoomIter":
            return self

        def __next__(self) -> Any:
            if self._idx >= 2:
                raise StopIteration
            val: Any = (
                f"c-{self._idx}\n".encode() if mode == "raw" else {"seq": self._idx}
            )
            self._idx += 1
            return val

        def close(self) -> None:
            raise RuntimeError(f"close-boom-{mode}")

    def _marker() -> Iterator[Any]:
        yield b"x"

    @functools.wraps(_marker)
    def _close_boom_ep() -> Any:
        return _CloseBoomIter()

    app_close = FastAPI()
    if mode == "jsonl":
        app_close.get("/close-boom")(_close_boom_ep)
    elif mode == "raw":
        app_close.get("/close-boom", response_class=StreamingResponse)(_close_boom_ep)
    else:
        app_close.get("/close-boom", response_class=EventSourceResponse)(_close_boom_ep)

    async def _run_close_boom() -> tuple[list[bytes], BaseException | None]:
        scope = _make_http_scope("/close-boom", spec_version="2.4")
        sent_req = False
        chunks_c: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks_c.append(body)

        try:
            await asyncio.wait_for(app_close(scope, receive, send), timeout=5.0)
        except BaseException as exc:
            return chunks_c, exc
        return chunks_c, None

    close_chunks, close_exc = anyio.run(_run_close_boom, backend="asyncio")
    assert len(close_chunks) == 2
    assert close_exc is not None
    close_leaves = _collect_exception_leaves(close_exc)
    assert len(close_leaves) == 1
    assert isinstance(close_leaves[0], RuntimeError)
    assert str(close_leaves[0]) == f"close-boom-{mode}"


def test_pr40_sync_bridge_raw_cancel_in_send_infinite_cancel_and_refcount() -> None:
    # Sub-case A: Raw Task.cancel() struck inside send() while worker is blocked in next()
    app = FastAPI()
    entered_blocked = threading.Event()
    release_blocked = threading.Event()
    gen_closed_ev = threading.Event()
    in_send_ev = asyncio.Event()
    events: list[str] = []

    async def req_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/cancel-in-send")
    def cancel_in_send(
        _conn: Annotated[str, Depends(req_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            yield {"seq": 0}
            yield {"seq": 1}
            entered_blocked.set()
            assert release_blocked.wait(timeout=5.0)
            yield {"seq": 2}
        finally:
            events.append("gen_closed")
            gen_closed_ev.set()

    async def _run_cancel_in_send() -> None:
        scope = _make_http_scope("/cancel-in-send", spec_version="2.4")
        sent_req = False
        seen = 0
        never = asyncio.Event()

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            nonlocal seen
            if message["type"] == "http.response.body" and message.get("body"):
                seen += 1
                if seen == 2:
                    in_send_ev.set()
                    await never.wait()

        req_task = asyncio.create_task(app(scope, receive, send))
        try:
            await asyncio.wait_for(in_send_ev.wait(), timeout=5.0)
            assert await asyncio.to_thread(entered_blocked.wait, 5.0)
            req_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(req_task, timeout=5.0)
            assert "dep_closed" in events
            release_blocked.set()
            assert await asyncio.to_thread(gen_closed_ev.wait, 5.0)
        finally:
            release_blocked.set()

    asyncio.run(_run_cancel_in_send())
    assert "gen_closed" in events
    assert "dep_closed" in events

    # Sub-case B: Infinite sync generator with non-suspending send() is cancellable
    app_inf = FastAPI()
    inf_closed = False

    @app_inf.get("/inf")
    def inf_gen() -> Iterator[dict[str, int]]:
        nonlocal inf_closed
        i = 0
        try:
            while True:
                yield {"i": i}
                i += 1
        finally:
            inf_closed = True

    async def _run_inf() -> tuple[bool, int]:
        scope = _make_http_scope("/inf", spec_version="2.4")
        sent_req = False
        chunks = 0

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await anyio.sleep(5)
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            nonlocal chunks
            if message["type"] == "http.response.body" and message.get("body"):
                chunks += 1

        with anyio.move_on_after(0.15) as cs:
            await app_inf(scope, receive, send)
        return cs.cancelled_caught, chunks

    cancelled_caught, inf_chunks = anyio.run(_run_inf, backend="asyncio")
    assert cancelled_caught is True
    assert inf_chunks > 0
    assert inf_closed is True

    # Sub-case C: Zero-cycle CPython refcount reclamation with gc.disable()
    bridge_cls = getattr(fastapi.routing, "_SyncStreamAsyncBridge", None)
    assert bridge_cls is not None

    async def _run_refcount() -> None:
        async def _exhaust() -> tuple[weakref.ref[Any], weakref.ref[Any]]:
            def _g() -> Iterator[int]:
                yield 1
                yield 2
                yield 3

            g = _g()
            b = bridge_cls(g, loop=asyncio.get_running_loop())
            b_ref: weakref.ref[Any] = weakref.ref(b)
            g_ref: weakref.ref[Any] = weakref.ref(g)
            got = [x async for x in b]
            assert got == [1, 2, 3]
            return b_ref, g_ref

        async def _early_close() -> tuple[weakref.ref[Any], weakref.ref[Any]]:
            def _g() -> Iterator[int]:
                yield from range(50)

            g = _g()
            b = bridge_cls(g, loop=asyncio.get_running_loop())
            b_ref: weakref.ref[Any] = weakref.ref(b)
            g_ref: weakref.ref[Any] = weakref.ref(g)
            first = await b.__anext__()
            assert first == 0
            await b.aclose()
            return b_ref, g_ref

        async def _wait_for_worker_del(ref: weakref.ref[Any]) -> None:
            # AnyIO's WorkerThread.run() executes `del item, context, func, ...`
            # right after calling `loop.call_soon_threadsafe(_report_result, ...)`.
            # Yield to the worker thread without enabling cyclic GC so the thread
            # finishes its `del func` statement cleanly.
            for _ in range(50):
                if ref() is None:
                    return
                await to_thread.run_sync(lambda: None)
                await asyncio.sleep(0)

        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            b_ref, g_ref = await _exhaust()
            await _wait_for_worker_del(b_ref)
            assert b_ref() is None, "Bridge leaked ref cycle on exhaustion"
            assert g_ref() is None, "Generator leaked ref cycle on exhaustion"

            b_ref2, g_ref2 = await _early_close()
            await _wait_for_worker_del(b_ref2)
            assert b_ref2() is None, "Bridge leaked ref cycle on early aclose()"
            assert g_ref2() is None, "Generator leaked ref cycle on early aclose()"
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_run_refcount, backend="asyncio")


# ---------------------------------------------------------------------------
# 4. Monkeypatch Guards, Custom StreamingResponse, Keepalive, and Trio Parity
# ---------------------------------------------------------------------------


def test_pr40_sync_bridge_fallbacks_custom_response_keepalive_and_trio(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Sub-case A: Custom StreamingResponse subclass receives sync iterator
    seen_content_types: list[bool] = []

    class _CustomStreamingResponse(StreamingResponse):
        def __init__(self, content: Any, **kwargs: Any) -> None:
            seen_content_types.append(hasattr(content, "__next__"))
            super().__init__(content, **kwargs)

    app_custom = FastAPI()

    @app_custom.get("/custom-raw", response_class=_CustomStreamingResponse)
    def custom_raw() -> Iterator[bytes]:
        yield b"hello\n"
        yield b"world\n"

    async def _run_custom() -> list[bytes]:
        scope = _make_http_scope("/custom-raw", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                chunks.append(message["body"])

        await app_custom(scope, receive, send)
        return chunks

    assert anyio.run(_run_custom, backend="asyncio") == [b"hello\n", b"world\n"]
    assert seen_content_types == [True]

    # Sub-case B: Monkeypatching iterate_in_threadpool falls back cleanly
    called_patched = 0

    async def _patched_iterate(iterator: Any) -> AsyncIterator[Any]:
        nonlocal called_patched
        called_patched += 1
        async for item in starlette_iterate_in_threadpool(iterator):
            yield item

    app_patch = FastAPI()

    @app_patch.get("/p-jsonl")
    def p_jsonl() -> Iterator[dict[str, int]]:
        yield {"a": 1}
        yield {"a": 2}

    @app_patch.get("/p-sse", response_class=EventSourceResponse)
    def p_sse() -> Iterator[dict[str, int]]:
        yield {"b": 1}
        yield {"b": 2}

    async def _run_path(app_obj: FastAPI, path: str) -> list[bytes]:
        scope = _make_http_scope(path, spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                chunks.append(message["body"])

        await app_obj(scope, receive, send)
        return chunks

    with monkeypatch.context() as mp:
        mp.setattr(fastapi.routing, "iterate_in_threadpool", _patched_iterate)
        mp.setitem(
            fastapi.routing._STARLETTE_RESPONSES_NS,
            "iterate_in_threadpool",
            _patched_iterate,
        )
        res_j = anyio.run(_run_path, app_patch, "/p-jsonl", backend="asyncio")
        res_s = anyio.run(_run_path, app_patch, "/p-sse", backend="asyncio")
        assert res_j == [b'{"a":1}\n', b'{"a":2}\n']
        assert res_s == [b'data: {"b":1}\n\n', b'data: {"b":2}\n\n']
        assert called_patched == 2

    # Sub-case C: Monkeypatching to_thread.run_sync falls back cleanly
    run_sync_calls = 0
    orig_run_sync = to_thread.run_sync

    async def _tracked_run_sync(*args: Any, **kwargs: Any) -> Any:
        nonlocal run_sync_calls
        run_sync_calls += 1
        return await orig_run_sync(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(to_thread, "run_sync", _tracked_run_sync)
        res_rs = anyio.run(_run_path, app_patch, "/p-jsonl", backend="asyncio")
        assert res_rs == [b'{"a":1}\n', b'{"a":2}\n']
        assert run_sync_calls >= 3  # 2 items + StopIteration via iterate_in_threadpool

    # Sub-case D: Trio parity across sync JSONL, raw, and SSE
    app_trio = FastAPI()

    @app_trio.get("/t-jsonl")
    def t_jsonl() -> Iterator[dict[str, int]]:
        yield {"k": 1}
        yield {"k": 2}

    @app_trio.get("/t-raw", response_class=StreamingResponse)
    def t_raw() -> Iterator[bytes]:
        yield b"x\n"
        yield b"y\n"

    @app_trio.get("/t-sse", response_class=EventSourceResponse)
    def t_sse() -> Iterator[dict[str, int]]:
        yield {"e": 1}
        yield {"e": 2}

    async def _run_trio_all() -> None:
        assert await _run_path(app_trio, "/t-jsonl") == [b'{"k":1}\n', b'{"k":2}\n']
        assert await _run_path(app_trio, "/t-raw") == [b"x\n", b"y\n"]
        assert await _run_path(app_trio, "/t-sse") == [
            b'data: {"e":1}\n\n',
            b'data: {"e":2}\n\n',
        ]

    anyio.run(_run_trio_all, backend="trio")

    # Sub-case E: Sync SSE keepalive ping fires on slow sync producer and preserves all items
    with monkeypatch.context() as mp:
        mp.setattr(fastapi.sse, "_PING_INTERVAL", 0.02)
        mp.setattr(fastapi.routing, "_PING_INTERVAL", 0.02)
        ping_seen = threading.Event()
        app_ka = FastAPI()

        @app_ka.get("/ka", response_class=EventSourceResponse)
        def ka_sse() -> Iterator[dict[str, int]]:
            yield {"step": 0}
            assert ping_seen.wait(timeout=3.0)
            yield {"step": 1}

        async def _run_ka() -> list[bytes]:
            scope = _make_http_scope("/ka", spec_version="2.4")
            sent_req = False
            chunks: list[bytes] = []

            async def receive() -> MutableMapping[str, Any]:
                nonlocal sent_req
                if not sent_req:
                    sent_req = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                return {"type": "http.disconnect"}

            async def send(message: MutableMapping[str, Any]) -> None:
                if message["type"] == "http.response.body":
                    body: bytes = message.get("body", b"")
                    if body:
                        chunks.append(body)
                        if KEEPALIVE_COMMENT in body:
                            ping_seen.set()

            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always", ResourceWarning)
                await asyncio.wait_for(app_ka(scope, receive, send), timeout=5.0)
                gc.collect()
            res_warns = [w for w in caught if issubclass(w.category, ResourceWarning)]
            assert res_warns == []
            return chunks

        ka_chunks = anyio.run(_run_ka, backend="asyncio")
        assert ka_chunks[0] == b'data: {"step":0}\n\n'
        assert any(KEEPALIVE_COMMENT in c for c in ka_chunks[1:-1])
        assert ka_chunks[-1] == b'data: {"step":1}\n\n'

    # Sub-case F: Validation error on chunk 2 delivers chunks 0..1 first
    app_val = FastAPI()
    val_events: list[str] = []

    async def val_dep() -> AsyncIterator[str]:
        try:
            yield "ok"
        finally:
            val_events.append("dep_closed")

    @app_val.get("/val")
    def val_ep(
        _d: Annotated[str, Depends(val_dep, scope="request")],
    ) -> Iterator[_StreamRow]:
        try:
            yield _StreamRow(idx=0, label="a")
            yield _StreamRow(idx=1, label="b")
            bad: Any = {"idx": "bad", "label": "c"}
            yield bad
        finally:
            val_events.append("gen_closed")

    async def _run_val() -> tuple[list[bytes], BaseException | None]:
        scope = _make_http_scope("/val", spec_version="2.4")
        sent_req = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                chunks.append(message["body"])

        try:
            await asyncio.wait_for(app_val(scope, receive, send), timeout=5.0)
        except BaseException as exc:
            return chunks, exc
        return chunks, None

    val_chunks, val_exc = anyio.run(_run_val, backend="asyncio")
    assert len(val_chunks) == 2
    assert val_exc is not None
    val_leaves = _collect_exception_leaves(val_exc)
    assert len(val_leaves) == 1
    assert isinstance(val_leaves[0], ResponseValidationError)
    assert val_events == ["gen_closed", "dep_closed"]
