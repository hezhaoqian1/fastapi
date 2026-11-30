from __future__ import annotations

import asyncio
import gc
import inspect
import json
import threading
import weakref
from collections.abc import Iterator, MutableMapping
from typing import Any

import anyio
import fastapi.routing as fastapi_routing
import pytest
import starlette._exception_handler as starlette_exc_handler
from anyio import to_thread
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import EventSourceResponse, JSONResponse, StreamingResponse
from starlette._utils import is_async_callable


class _ScopeMarker:
    pass


def _make_http_scope(
    path: str,
    *,
    method: str = "GET",
    spec_version: str = "2.4",
    marker: _ScopeMarker | None = None,
) -> dict[str, Any]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    if marker is not None:
        scope["audit11_marker"] = marker
    return scope


async def _call_get_json(app: FastAPI, path: str) -> tuple[int, Any]:
    scope = _make_http_scope(path)
    sent_req = False
    status = 0
    body_parts: list[bytes] = []

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_req
        if not sent_req:
            sent_req = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status
        if message["type"] == "http.response.start":
            status = int(message["status"])
        elif message["type"] == "http.response.body":
            chunk: bytes = message.get("body", b"")
            if chunk:
                body_parts.append(chunk)

    await app(scope, receive, send)
    payload = json.loads(b"".join(body_parts).decode("utf-8")) if body_parts else None
    return status, payload


# ---------------------------------------------------------------------------
# 1. [P1] Backpressured sync streams must NOT starve AnyIO default threadpool
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["raw", "jsonl", "sse"])
@pytest.mark.parametrize("pause_after_chunks", [1, 2])
def test_audit11_p1_sync_stream_backpressure_does_not_starve_default_threadpool(
    mode: str,
    pause_after_chunks: int,
) -> None:
    app = FastAPI()
    total_items = 30
    closed_streams: list[int] = []

    def _stream(stream_id: int) -> Iterator[Any]:
        try:
            for idx in range(total_items):
                if mode == "raw":
                    yield f"{stream_id}:{idx}\n".encode()
                else:
                    yield {"stream_id": stream_id, "idx": idx}
        finally:
            closed_streams.append(stream_id)

    if mode == "raw":
        app.get("/stream/{stream_id}", response_class=StreamingResponse)(_stream)
    elif mode == "jsonl":
        app.get("/stream/{stream_id}")(_stream)
    else:
        app.get("/stream/{stream_id}", response_class=EventSourceResponse)(_stream)

    @app.get("/health")
    def health() -> dict[str, bool]:
        return {"ok": True}

    async def _run() -> tuple[int, Any, list[list[bytes]]]:
        limiter = to_thread.current_default_thread_limiter()
        orig_tokens = limiter.total_tokens
        limiter.total_tokens = 2
        try:
            paused_events = [asyncio.Event(), asyncio.Event()]
            release_streams = asyncio.Event()
            collected: list[list[bytes]] = [[], []]

            async def _consume(stream_id: int) -> None:
                scope = _make_http_scope(f"/stream/{stream_id}", spec_version="2.4")
                sent_req = False

                async def receive() -> MutableMapping[str, Any]:
                    nonlocal sent_req
                    if not sent_req:
                        sent_req = True
                        return {"type": "http.request", "body": b"", "more_body": False}
                    await release_streams.wait()
                    return {"type": "http.disconnect"}

                async def send(message: MutableMapping[str, Any]) -> None:
                    if message["type"] == "http.response.body":
                        body: bytes = message.get("body", b"")
                        if body:
                            collected[stream_id].append(body)
                            if len(collected[stream_id]) == pause_after_chunks:
                                paused_events[stream_id].set()
                                await release_streams.wait()

                await app(scope, receive, send)

            tasks = [
                asyncio.create_task(_consume(0)),
                asyncio.create_task(_consume(1)),
            ]
            try:
                await asyncio.wait_for(
                    asyncio.gather(paused_events[0].wait(), paused_events[1].wait()),
                    timeout=2.0,
                )
                # Both sync streams are now paused under client backpressure.
                # Sync endpoint /health MUST succeed without starving or deadlocking.
                status, payload = await asyncio.wait_for(
                    _call_get_json(app, "/health"),
                    timeout=1.0,
                )
            finally:
                release_streams.set()
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=5.0)
            return status, payload, collected
        finally:
            limiter.total_tokens = orig_tokens

    status, payload, collected = anyio.run(_run, backend="asyncio")
    assert status == 200
    assert payload == {"ok": True}
    assert sorted(closed_streams) == [0, 1]
    for stream_id in (0, 1):
        assert len(collected[stream_id]) == total_items
        if mode == "raw":
            assert collected[stream_id] == [
                f"{stream_id}:{idx}\n".encode() for idx in range(total_items)
            ]
        elif mode == "jsonl":
            parsed = [json.loads(c.decode("utf-8")) for c in collected[stream_id]]
            assert parsed == [
                {"stream_id": stream_id, "idx": idx} for idx in range(total_items)
            ]
        else:
            assert collected[stream_id][0] == (
                f'data: {{"stream_id":{stream_id},"idx":0}}\n\n'.encode()
            )
            assert collected[stream_id][-1] == (
                f'data: {{"stream_id":{stream_id},"idx":{total_items - 1}}}\n\n'.encode()
            )


# ---------------------------------------------------------------------------
# 2. [P1] Reused exceptions must not accumulate tracebacks or pin scopes
# ---------------------------------------------------------------------------


def test_audit11_p1_reused_exception_clears_traceback_and_releases_scopes() -> None:
    shared_route_exc = HTTPException(status_code=403, detail="route-denied")
    shared_mount_exc = HTTPException(status_code=403, detail="mount-denied")
    shared_custom_exc = HTTPException(status_code=418, detail="teapot")
    handler_saw_tb: list[bool] = []

    app = FastAPI()

    @app.get("/route-err")
    async def route_err() -> dict[str, str]:
        raise shared_route_exc

    @app.get("/custom-err")
    async def custom_err() -> dict[str, str]:
        raise shared_custom_exc

    @app.get("/unhandled-err")
    async def unhandled_err() -> dict[str, str]:
        raise ValueError("unhandled boom")

    @app.exception_handler(418)
    async def handle_418(request: Request, exc: HTTPException) -> JSONResponse:
        handler_saw_tb.append(exc.__traceback__ is not None)
        return JSONResponse({"detail": exc.detail}, status_code=418)

    async def raw_mount(
        scope: MutableMapping[str, Any], receive: Any, send: Any
    ) -> None:
        raise shared_mount_exc

    app.mount("/mount-err", raw_mount)

    async def _call(path: str) -> tuple[int, weakref.ReferenceType[_ScopeMarker]]:
        marker = _ScopeMarker()
        marker_ref = weakref.ref(marker)
        scope = _make_http_scope(path, marker=marker)
        del marker
        sent_req = False
        status = 0

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = int(message["status"])

        await app(scope, receive, send)
        return status, marker_ref

    async def _run() -> tuple[
        list[weakref.ReferenceType[_ScopeMarker]],
        list[weakref.ReferenceType[_ScopeMarker]],
        bool,
    ]:
        route_refs: list[weakref.ReferenceType[_ScopeMarker]] = []
        mount_refs: list[weakref.ReferenceType[_ScopeMarker]] = []

        for _ in range(5):
            st, ref = await _call("/route-err")
            assert st == 403
            route_refs.append(ref)

            st_m, ref_m = await _call("/mount-err/x")
            assert st_m == 403
            mount_refs.append(ref_m)

            st_c, _ = await _call("/custom-err")
            assert st_c == 418

        unhandled_kept_tb = False
        try:
            await _call("/unhandled-err")
        except ValueError as err:
            unhandled_kept_tb = err.__traceback__ is not None

        return route_refs, mount_refs, unhandled_kept_tb

    route_refs, mount_refs, unhandled_kept_tb = anyio.run(_run, backend="asyncio")
    gc.collect()

    assert shared_route_exc.__traceback__ is None
    assert shared_mount_exc.__traceback__ is None
    assert shared_custom_exc.__traceback__ is None
    assert all(r() is None for r in route_refs)
    assert all(r() is None for r in mount_refs)
    assert handler_saw_tb == [True] * 5
    assert unhandled_kept_tb is True


# ---------------------------------------------------------------------------
# 3. [P2] Worker startup failure in to_thread.run_sync must raise immediately
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("keepalive", [False, True])
@pytest.mark.parametrize("sync_raise", [False, True])
def test_audit11_p2_sync_bridge_worker_startup_failure_raises_immediately(
    monkeypatch: pytest.MonkeyPatch,
    keepalive: bool,
    sync_raise: bool,
) -> None:
    async def _failing_async_run_sync(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("can't start new thread")

    def _failing_sync_run_sync(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("can't start new thread sync")

    monkeypatch.setattr(
        fastapi_routing.to_thread,
        "run_sync",
        _failing_sync_run_sync if sync_raise else _failing_async_run_sync,
    )

    async def _run() -> None:
        def _gen() -> Iterator[bytes]:
            yield b"chunk-0\n"

        loop = asyncio.get_running_loop()
        bridge = fastapi_routing._SyncStreamAsyncBridge(
            _gen(),
            loop=loop,
            keepalive=keepalive,
        )
        with pytest.raises(RuntimeError, match="can't start new thread"):
            await asyncio.wait_for(bridge.__anext__(), timeout=0.5)

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 4. [P2] _SyncStreamAsyncBridge must not form reference cycles under gc.disable
# ---------------------------------------------------------------------------


def test_audit11_p2_sync_bridge_no_reference_cycle_under_gc_disable() -> None:
    async def _run() -> None:
        loop = asyncio.get_running_loop()

        # Sub-case A: worker buffers chunk 0 then fails; client disconnects early
        # before draining buf -> aclose() must drop _exc so no cycle remains.
        worker_failed = threading.Event()

        def _err_after_chunk0() -> Iterator[bytes]:
            yield b"chunk-0\n"
            worker_failed.set()
            raise ValueError("buffered boom")

        marker_a = _ScopeMarker()
        marker_a_ref = weakref.ref(marker_a)

        def _transform_a(item: bytes, _m: _ScopeMarker = marker_a) -> bytes:
            return item

        del marker_a
        bridge_a = fastapi_routing._SyncStreamAsyncBridge(
            _err_after_chunk0(),
            loop=loop,
            transform=_transform_a,
        )
        bridge_a_ref = weakref.ref(bridge_a)
        del _transform_a

        first = await bridge_a.__anext__()
        assert first == b"chunk-0\n"
        # Enter steady state without draining any error yet, let worker hit ValueError
        with bridge_a._lock:
            bridge_a._steady = True
            bridge_a._producer_waiting = False
            bridge_a._space_ev.set()
        assert await asyncio.to_thread(worker_failed.wait, 2.0)
        # Wait briefly for worker task to finish storing _exc
        wt = bridge_a._worker_task
        if wt is not None:
            await wt
        del wt

        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            await bridge_a.aclose()
            del bridge_a
            assert bridge_a_ref() is None
            assert marker_a_ref() is None
        finally:
            if was_enabled:
                gc.enable()

        # Sub-case B: raw Task.cancel() while worker is blocked in next() #2
        # -> aclose() detaches; worker later raises -> must not store _exc/_close_exc.
        in_next2 = threading.Event()
        unblock_next2 = threading.Event()
        worker_exited = threading.Event()

        def _blocking_err_gen() -> Iterator[bytes]:
            try:
                yield b"first\n"
                in_next2.set()
                unblock_next2.wait(timeout=5.0)
                raise RuntimeError("late detached boom")
            finally:
                worker_exited.set()

        marker_b = _ScopeMarker()
        marker_b_ref = weakref.ref(marker_b)

        def _transform_b(item: bytes, _m: _ScopeMarker = marker_b) -> bytes:
            return item

        del marker_b
        bridge_b = fastapi_routing._SyncStreamAsyncBridge(
            _blocking_err_gen(),
            loop=loop,
            transform=_transform_b,
        )
        bridge_b_ref = weakref.ref(bridge_b)
        del _transform_b

        async def _consumer(
            bridge: fastapi_routing._SyncStreamAsyncBridge,
        ) -> None:
            chunk0 = await bridge.__anext__()
            assert chunk0 == b"first\n"
            await bridge.__anext__()

        consumer_task = asyncio.create_task(_consumer(bridge_b))
        assert await asyncio.to_thread(in_next2.wait, 2.0)
        consumer_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer_task
        del consumer_task

        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            del bridge_b
            unblock_next2.set()
            assert await asyncio.to_thread(worker_exited.wait, 2.0)
            # Let the event loop process the worker task completion callback
            for _ in range(10):
                await asyncio.sleep(0)
            assert bridge_b_ref() is None
            assert marker_b_ref() is None
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 5. [Audit-10 3x P3] FastAPI default-middleware fast-path parity
# ---------------------------------------------------------------------------


def test_audit11_audit10_p3_applications_fast_middleware_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"pong": True}

    sender_checks: list[tuple[bool, bool]] = []

    async def inspect_send_mount(
        scope: MutableMapping[str, Any], receive: Any, send: Any
    ) -> None:
        sender_checks.append(
            (is_async_callable(send), inspect.iscoroutinefunction(send.__call__))
        )
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": b'{"ok":true}'})

    app.mount("/inspect", inspect_send_mount)

    async def raise_404_mount(
        scope: MutableMapping[str, Any], receive: Any, send: Any
    ) -> None:
        raise HTTPException(status_code=404, detail="orig-404")

    app.mount("/boom404", raise_404_mount)

    async def _run() -> None:
        # Warm middleware stack
        st, data = await _call_get_json(app, "/ping")
        assert st == 200 and data == {"pong": True}

        # P3-2: _StartedSend satisfies is_async_callable and inspect.iscoroutinefunction
        st_i, data_i = await _call_get_json(app, "/inspect/x")
        assert st_i == 200 and data_i == {"ok": True}
        assert sender_checks == [(True, True)]

        # P3-1: Rebinding exc_mw._status_handlers / _exception_handlers directly
        assert app._fast_default_mw is not None
        exc_mw = app._fast_default_mw[3]

        async def custom_404(request: Request, exc: Exception) -> JSONResponse:
            return JSONResponse({"rebound": True}, status_code=404)

        exc_mw._status_handlers = {404: custom_404}
        st_b, data_b = await _call_get_json(app, "/boom404/x")
        assert st_b == 404
        assert data_b == {"rebound": True}

    anyio.run(_run, backend="asyncio")

    # P3-3: Deleted global in starlette._exception_handler raises NameError, not KeyError
    app2 = FastAPI()

    async def raise_http_mount(
        scope: MutableMapping[str, Any], receive: Any, send: Any
    ) -> None:
        raise HTTPException(status_code=400, detail="bad")

    app2.mount("/bad", raise_http_mount)

    async def _run_name_error() -> None:
        st, _ = await _call_get_json(app2, "/bad/1")
        assert st == 400
        monkeypatch.delattr(starlette_exc_handler, "HTTPException")
        with pytest.raises(NameError, match="HTTPException"):
            await _call_get_json(app2, "/bad/2")

    anyio.run(_run_name_error, backend="asyncio")
