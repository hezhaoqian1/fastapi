"""Deterministic red-to-green regression tests for PR #11 streaming/SSE fixes.

Covers all four empirically confirmed hazards:
1. F1 [P0]: `_AsyncGeneratorStreamRunner` deadlock when an async raw
   `StreamingResponse` or async JSONL generator catches `asyncio.CancelledError`
   and yields a final chunk on disconnect (ASGI 2.3 & ASGI 2.4).
2. F2 [P0]: `_sse_producer_cm` deadlock when `send_stream` (`max_buffer_size=1`)
   is full and an async SSE generator catches `asyncio.CancelledError` and
   yields a final item on disconnect (ASGI 2.3, ASGI 2.4, and outer
   `anyio.CancelScope`), while preserving bare `ClientDisconnect` on ASGI 2.4.
3. F3 [P1]: Sync streaming threadpool cancel race (`ValueError: generator
   already executing`) across sync JSONL, sync raw `StreamingResponse`, and
   sync SSE (both plain and `@functools.wraps`-decorated) under raw
   `asyncio.Task.cancel()` on ASGI 2.4, plus normal exhaustion, mid-stream
   exceptions, validation errors, and custom sync iterators with `.close()`.
4. F8a & F8b [P2]: Pre-start cancellation leaks in `_AsyncGeneratorStreamRunner`,
   ASGI 2.4 SSE immediate `http.response.start` `OSError` (preventing post-
   disconnect generator body execution while closing streams and iterables
   without `ResourceWarning`), and `_fallback_stream` closing separate async
   iterator objects via `_close_async_iterable`.
"""

import asyncio
import functools
import gc
import json
import threading
import warnings
from collections.abc import AsyncIterator, Callable, Iterator, MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any

import anyio
import fastapi.routing
import pytest
from anyio import to_thread
from fastapi import Depends, FastAPI
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.routing import (
    _AsyncGeneratorStreamRunner,
    _create_async_stream_content,
    _SyncGeneratorStreamGuard,
)
from fastapi.testclient import TestClient
from pydantic import BaseModel
from starlette.requests import ClientDisconnect

# ---------------------------------------------------------------------------
# Shared Helpers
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


class _StrictItem(BaseModel):
    count: int


# ---------------------------------------------------------------------------
# 1. F1 [P0]: _AsyncGeneratorStreamRunner Cancel-Catch-and-Yield Deadlock
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["raw", "jsonl"])
@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
def test_f1_async_streaming_catch_cancelled_and_yield_no_deadlock(
    mode: str, spec_version: str
) -> None:
    app = FastAPI()
    events: list[str] = []
    caught_cancel = False
    second_bye_reached = False

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    async def _run() -> list[bytes]:
        nonlocal caught_cancel, second_bye_reached
        entered_wait = asyncio.Event()
        never_fired = asyncio.Event()
        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()
        loop_errors: list[dict[str, Any]] = []

        def _capture_exc(
            _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            loop_errors.append(context)

        loop.set_exception_handler(_capture_exc)

        if mode == "raw":

            @app.get("/f1-stream", response_class=StreamingResponse)
            async def raw_endpoint(
                _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
            ) -> AsyncIterator[bytes]:
                nonlocal caught_cancel, second_bye_reached
                try:
                    yield b"first\n"
                    entered_wait.set()
                    await never_fired.wait()
                except asyncio.CancelledError:
                    caught_cancel = True
                    yield b"bye\n"
                    second_bye_reached = True
                    yield b"bye-2\n"
                finally:
                    await asyncio.sleep(0)
                    events.append("gen_finally")

        else:

            @app.get("/f1-stream")
            async def jsonl_endpoint(
                _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
            ) -> AsyncIterator[dict[str, Any]]:
                nonlocal caught_cancel, second_bye_reached
                try:
                    yield {"seq": 0}
                    entered_wait.set()
                    await never_fired.wait()
                except asyncio.CancelledError:
                    caught_cancel = True
                    yield {"seq": -1, "bye": True}
                    second_bye_reached = True
                    yield {"seq": -2, "bye": True}
                finally:
                    await asyncio.sleep(0)
                    events.append("gen_finally")

        scope = _make_http_scope("/f1-stream", spec_version=spec_version)
        sent_request = False
        sent_disconnect = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request, sent_disconnect
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            if spec_version == "2.3" and not sent_disconnect:
                await entered_wait.wait()
                sent_disconnect = True
                return {"type": "http.disconnect"}
            await never_fired.wait()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)

        try:
            if spec_version == "2.3":
                await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
            else:
                req_task = asyncio.create_task(app(scope, receive, send))
                await asyncio.wait_for(entered_wait.wait(), timeout=5.0)
                req_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(req_task, timeout=5.0)
        finally:
            await asyncio.sleep(0)
            gc.collect()
            await asyncio.sleep(0)
            loop.set_exception_handler(prev_handler)

        assert loop_errors == []
        return chunks

    chunks = asyncio.run(_run())
    assert len(chunks) == 1
    assert caught_cancel is True
    assert second_bye_reached is False
    assert events == ["gen_finally", "dep_finally"]


@pytest.mark.parametrize("mode", ["raw", "jsonl"])
def test_f1_asgi24_client_disconnect_on_send_oserror_runs_finally_and_raises_bare_disconnect(
    mode: str,
) -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    if mode == "raw":

        @app.get("/f1-24-oserror", response_class=StreamingResponse)
        async def raw_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[bytes]:
            try:
                yield b"first\n"
                yield b"second\n"
            except asyncio.CancelledError:
                yield b"bye\n"
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

    else:

        @app.get("/f1-24-oserror")
        async def jsonl_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                yield {"seq": 0}
                yield {"seq": 1}
            except asyncio.CancelledError:
                yield {"seq": -1}
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

    async def _run() -> None:
        scope = _make_http_scope("/f1-24-oserror", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                raise OSError("peer reset on chunk 0")

        with pytest.raises(ClientDisconnect) as exc_info:
            await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
        assert type(exc_info.value) is ClientDisconnect

    asyncio.run(_run())
    assert events == ["gen_finally", "dep_finally"]


def test_f1_direct_runner_catch_cancelled_and_yield_exits_promptly_and_is_idempotent() -> (
    None
):
    async def _run() -> None:
        entered_wait = asyncio.Event()
        never_fired = asyncio.Event()
        events: list[str] = []
        caught_cancel = False

        async def source_gen() -> AsyncIterator[bytes]:
            nonlocal caught_cancel
            try:
                yield b"chunk-0"
                entered_wait.set()
                await never_fired.wait()
            except asyncio.CancelledError:
                caught_cancel = True
                await asyncio.sleep(0)
                yield b"bye"
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

        runner = _AsyncGeneratorStreamRunner(source_gen())
        first = await asyncio.wait_for(runner.__anext__(), timeout=5.0)
        assert first == b"chunk-0"

        pull_task = asyncio.create_task(runner.__anext__())
        await asyncio.wait_for(entered_wait.wait(), timeout=5.0)
        await asyncio.wait_for(runner.aclose(), timeout=5.0)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pull_task, timeout=5.0)
        # Idempotent second close
        await asyncio.wait_for(runner.aclose(), timeout=5.0)

        assert caught_cancel is True
        assert events == ["gen_finally"]

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 2. F2 [P0]: _sse_producer_cm Full-Buffer Cancel-Catch-and-Yield Deadlock
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
def test_f2_async_sse_full_buffer_catch_cancelled_and_yield_no_deadlock(
    spec_version: str,
) -> None:
    app = FastAPI()
    events: list[str] = []
    caught_cancel = False
    second_bye_reached = False

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    async def _run() -> list[bytes]:
        nonlocal caught_cancel, second_bye_reached
        buffer_full_and_waiting = asyncio.Event()
        ready_to_disconnect = asyncio.Event()
        never_fired = asyncio.Event()
        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()
        loop_errors: list[dict[str, Any]] = []

        def _capture_exc(
            _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            loop_errors.append(context)

        loop.set_exception_handler(_capture_exc)

        @app.get("/f2-sse", response_class=EventSourceResponse)
        async def sse_endpoint(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, Any]]:
            nonlocal caught_cancel, second_bye_reached
            try:
                # Item 0 is read by consumer; item 1 fills max_buffer_size=1.
                yield {"seq": 0}
                yield {"seq": 1}
                buffer_full_and_waiting.set()
                await never_fired.wait()
            except asyncio.CancelledError:
                caught_cancel = True
                yield {"seq": 999, "bye": True}
                second_bye_reached = True
                yield {"seq": 1000, "bye": True}
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

        scope = _make_http_scope("/f2-sse", spec_version=spec_version)
        sent_request = False
        sent_disconnect = False
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request, sent_disconnect
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            if spec_version == "2.3" and not sent_disconnect:
                await ready_to_disconnect.wait()
                sent_disconnect = True
                return {"type": "http.disconnect"}
            await never_fired.wait()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)
                    # Hold consumer on chunk 0 until producer has filled the
                    # buffer with item 1 and entered `await never_fired.wait()`.
                    await asyncio.wait_for(buffer_full_and_waiting.wait(), timeout=5.0)
                    if spec_version == "2.4":
                        raise OSError("peer reset with full SSE buffer")
                    ready_to_disconnect.set()
                    await never_fired.wait()

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            try:
                if spec_version == "2.4":
                    with pytest.raises(ClientDisconnect) as exc_info:
                        await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
                    assert type(exc_info.value) is ClientDisconnect
                else:
                    await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
            finally:
                await asyncio.sleep(0)
                gc.collect()
                await asyncio.sleep(0)
                loop.set_exception_handler(prev_handler)

        resource_warnings = [
            w for w in caught_warnings if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]
        assert loop_errors == []
        return chunks

    chunks = asyncio.run(_run())
    assert chunks == [b'data: {"seq":0}\n\n']
    assert caught_cancel is True
    assert second_bye_reached is False
    assert events == ["gen_finally", "dep_finally"]


def test_f2_async_sse_outer_cancel_scope_full_buffer_catch_cancelled_no_deadlock() -> (
    None
):
    app = FastAPI()
    events: list[str] = []
    caught_cancel = False

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    async def _run() -> bool:
        nonlocal caught_cancel
        buffer_full_and_waiting = anyio.Event()
        never_fired = anyio.Event()
        outer_scope = anyio.CancelScope()

        @app.get("/f2-sse-outer-cancel", response_class=EventSourceResponse)
        async def sse_outer(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            nonlocal caught_cancel
            try:
                yield {"seq": 0}
                yield {"seq": 1}
                buffer_full_and_waiting.set()
                await never_fired.wait()
            except asyncio.CancelledError:
                caught_cancel = True
                yield {"seq": 999}
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

        scope = _make_http_scope("/f2-sse-outer-cancel", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await never_fired.wait()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                await buffer_full_and_waiting.wait()
                outer_scope.cancel()
                await never_fired.wait()

        with anyio.fail_after(5):
            with outer_scope:
                await app(scope, receive, send)
        return outer_scope.cancelled_caught

    cancelled_caught = anyio.run(_run, backend="asyncio")
    assert cancelled_caught is True
    assert caught_cancel is True
    assert events == ["gen_finally", "dep_finally"]


@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
def test_f2_async_sse_blocked_in_send_stream_disconnect_unblocks_cleanly(
    spec_version: str,
) -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    async def _run() -> None:
        item2_yielded = asyncio.Event()
        ready_to_disconnect = asyncio.Event()
        never_fired = asyncio.Event()

        @app.get("/f2-sse-send-blocked", response_class=EventSourceResponse)
        async def sse_send_blocked(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                yield {"seq": 0}
                yield {"seq": 1}
                # Yielding item 2 forces `_run_async_sse` to block on
                # `await send_stream.send(...)` because buffer (size 1) is full.
                item2_yielded.set()
                yield {"seq": 2}
                yield {"seq": 3}
            finally:
                await asyncio.sleep(0)
                events.append("gen_finally")

        scope = _make_http_scope("/f2-sse-send-blocked", spec_version=spec_version)
        sent_request = False
        sent_disconnect = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request, sent_disconnect
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            if spec_version == "2.3" and not sent_disconnect:
                await ready_to_disconnect.wait()
                sent_disconnect = True
                return {"type": "http.disconnect"}
            await never_fired.wait()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                await asyncio.wait_for(item2_yielded.wait(), timeout=5.0)
                # Let producer enter `await send_stream.send(item2)`
                await asyncio.sleep(0)
                if spec_version == "2.4":
                    raise OSError("peer reset while producer blocked in send_stream")
                ready_to_disconnect.set()
                await never_fired.wait()

        if spec_version == "2.4":
            with pytest.raises(ClientDisconnect) as exc_info:
                await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
            assert type(exc_info.value) is ClientDisconnect
        else:
            await asyncio.wait_for(app(scope, receive, send), timeout=5.0)

    asyncio.run(_run())
    assert events == ["gen_finally", "dep_finally"]


# ---------------------------------------------------------------------------
# 3. F3 [P1]: Sync Streaming Threadpool Cancel Race (No ValueError)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["jsonl", "raw", "sse"])
@pytest.mark.parametrize("decorated", [False, True])
def test_f3_sync_streaming_raw_task_cancel_while_blocked_in_next(
    mode: str, decorated: bool
) -> None:
    app = FastAPI()
    entered_blocked_next = threading.Event()
    release_thread = threading.Event()
    closed_event = threading.Event()
    events: list[str] = []
    close_count = 0

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    def _make_sync_endpoint() -> Callable[..., Iterator[Any]]:
        def _base_gen(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[Any]:
            nonlocal close_count
            try:
                if mode == "raw":
                    yield b"chunk-0\n"
                else:
                    yield {"seq": 0}
                entered_blocked_next.set()
                assert release_thread.wait(timeout=5.0)
                if mode == "raw":
                    yield b"chunk-1\n"
                else:
                    yield {"seq": 1}
            finally:
                close_count += 1
                events.append("gen_closed")
                closed_event.set()

        if not decorated:
            return _base_gen

        @functools.wraps(_base_gen)
        def _wrapped(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[Any]:
            return _base_gen(_conn)

        return _wrapped

    endpoint = _make_sync_endpoint()
    if mode == "jsonl":
        app.get("/f3-sync")(endpoint)
    elif mode == "raw":
        app.get("/f3-sync", response_class=StreamingResponse)(endpoint)
    else:
        app.get("/f3-sync", response_class=EventSourceResponse)(endpoint)

    async def _run() -> list[bytes]:
        scope = _make_http_scope("/f3-sync", spec_version="2.4")
        sent_request = False
        chunks: list[bytes] = []
        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()
        loop_errors: list[dict[str, Any]] = []

        def _capture_exc(
            _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            loop_errors.append(context)

        loop.set_exception_handler(_capture_exc)

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks.append(body)

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            req_task = asyncio.create_task(app(scope, receive, send))
            try:
                assert await asyncio.to_thread(entered_blocked_next.wait, 5.0)
                # Raw asyncio.Task.cancel() while worker thread is blocked in next().
                req_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(req_task, timeout=5.0)
                assert "dep_closed" in events
                # Now unblock the worker thread; it must cleanly finalize the
                # generator without raising `ValueError: generator already executing`.
                release_thread.set()
                assert await asyncio.to_thread(closed_event.wait, 5.0)
            finally:
                release_thread.set()
                await asyncio.sleep(0)
                gc.collect()
                await asyncio.sleep(0)
                loop.set_exception_handler(prev_handler)

        resource_warnings = [
            w for w in caught_warnings if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]
        assert loop_errors == []
        return chunks

    chunks = asyncio.run(_run())
    assert len(chunks) >= 1
    assert close_count == 1
    assert "gen_closed" in events
    assert "dep_closed" in events


@pytest.mark.parametrize("mode", ["jsonl", "raw", "sse"])
def test_f3_sync_streaming_normal_exhaustion_errors_and_custom_iterator_close(
    mode: str,
) -> None:
    # Sub-case A: Custom sync iterable returning a separate iterator with `.close()`
    class _SeparateSyncIterator:
        def __init__(self, items: list[Any], log: list[str]) -> None:
            self._items = items
            self._index = 0
            self._log = log

        def __iter__(self) -> "_SeparateSyncIterator":
            return self

        def __next__(self) -> Any:
            if self._index >= len(self._items):
                raise StopIteration
            value = self._items[self._index]
            self._index += 1
            return value

        def close(self) -> None:
            self._log.append("iter_closed")

    class _CustomSyncIterable:
        def __init__(self, items: list[Any], log: list[str]) -> None:
            self._items = items
            self._log = log

        def __iter__(self) -> _SeparateSyncIterator:
            return _SeparateSyncIterator(self._items, self._log)

        def close(self) -> None:
            self._log.append("iterable_closed")

    app_ok = FastAPI()
    ok_events: list[str] = []

    async def ok_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            ok_events.append("dep_closed")

    raw_items: list[Any] = (
        [b"a\n", b"b\n"] if mode == "raw" else [{"seq": 0}, {"seq": 1}]
    )

    def _sync_marker(
        _conn: Annotated[str, Depends(ok_dep, scope="request")],
    ) -> Iterator[Any]:
        yield from raw_items

    @functools.wraps(_sync_marker)
    def _custom_iterable_endpoint(
        _conn: Annotated[str, Depends(ok_dep, scope="request")],
    ) -> Any:
        return _CustomSyncIterable(raw_items, ok_events)

    if mode == "jsonl":
        app_ok.get("/ok")(_custom_iterable_endpoint)
    elif mode == "raw":
        app_ok.get("/ok", response_class=StreamingResponse)(_custom_iterable_endpoint)
    else:
        app_ok.get("/ok", response_class=EventSourceResponse)(_custom_iterable_endpoint)

    with TestClient(app_ok) as client:
        resp = client.get("/ok")
        assert resp.status_code == 200
        if mode == "raw":
            assert resp.content == b"a\nb\n"
        elif mode == "jsonl":
            rows = [json.loads(line) for line in resp.text.splitlines()]
            assert rows == [{"seq": 0}, {"seq": 1}]
        else:
            assert resp.content == b'data: {"seq":0}\n\ndata: {"seq":1}\n\n'

    assert ok_events == ["iter_closed", "iterable_closed", "dep_closed"]

    # Sub-case B: Mid-stream exception in sync generator propagates cleanly
    class _SyncBoom(RuntimeError):
        pass

    app_err = FastAPI()
    err_events: list[str] = []
    err_closes = 0

    async def err_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            err_events.append("dep_closed")

    def _failing_sync_ep(
        _conn: Annotated[str, Depends(err_dep, scope="request")],
    ) -> Iterator[Any]:
        nonlocal err_closes
        try:
            yield b"a\n" if mode == "raw" else {"seq": 0}
            raise _SyncBoom(f"boom-{mode}")
        finally:
            err_closes += 1
            err_events.append("gen_closed")

    if mode == "jsonl":
        app_err.get("/err")(_failing_sync_ep)
    elif mode == "raw":
        app_err.get("/err", response_class=StreamingResponse)(_failing_sync_ep)
    else:
        app_err.get("/err", response_class=EventSourceResponse)(_failing_sync_ep)

    async def _run_err() -> BaseException | None:
        scope = _make_http_scope("/err", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(_message: MutableMapping[str, Any]) -> None:
            return None

        try:
            await asyncio.wait_for(app_err(scope, receive, send), timeout=5.0)
        except BaseException as exc:
            return exc
        return None

    raised = asyncio.run(_run_err())
    assert raised is not None
    leaves = _collect_exception_leaves(raised)
    assert len(leaves) == 1
    assert isinstance(leaves[0], _SyncBoom)
    assert str(leaves[0]) == f"boom-{mode}"
    assert err_closes == 1
    assert err_events == ["gen_closed", "dep_closed"]

    # Sub-case C: ResponseValidationError in sync JSONL & SSE closes generator once
    if mode in ("jsonl", "sse"):
        app_val = FastAPI()
        val_events: list[str] = []
        val_closes = 0

        async def val_dep() -> AsyncIterator[str]:
            try:
                yield "conn"
            finally:
                val_events.append("dep_closed")

        def _invalid_sync_ep(
            _conn: Annotated[str, Depends(val_dep, scope="request")],
        ) -> Iterator[_StrictItem]:
            nonlocal val_closes
            try:
                yield _StrictItem(count=1)
                bad: Any = {"count": "not-an-int"}
                yield bad
            finally:
                val_closes += 1
                val_events.append("gen_closed")

        if mode == "jsonl":
            app_val.get("/bad")(_invalid_sync_ep)
        else:
            app_val.get("/bad", response_class=EventSourceResponse)(_invalid_sync_ep)

        async def _run_val() -> BaseException | None:
            scope = _make_http_scope("/bad", spec_version="2.4")
            sent_request = False

            async def receive() -> MutableMapping[str, Any]:
                nonlocal sent_request
                if not sent_request:
                    sent_request = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                return {"type": "http.disconnect"}

            async def send(_message: MutableMapping[str, Any]) -> None:
                return None

            try:
                await asyncio.wait_for(app_val(scope, receive, send), timeout=5.0)
            except BaseException as exc:
                return exc
            return None

        val_raised = asyncio.run(_run_val())
        assert val_raised is not None
        val_leaves = _collect_exception_leaves(val_raised)
        assert len(val_leaves) == 1
        assert isinstance(val_leaves[0], ResponseValidationError)
        assert val_closes == 1
        assert val_events == ["gen_closed", "dep_closed"]


# ---------------------------------------------------------------------------
# 4. F8a & F8b [P2]: Pre-Start Cancel Leaks & _fallback_stream Separate Iter
# ---------------------------------------------------------------------------


def test_f8a_async_runner_pre_start_cancel_closes_aiter_and_gen() -> None:
    class _TrackedAsyncIterator:
        def __init__(self, log: list[str]) -> None:
            self._log = log

        def __aiter__(self) -> "_TrackedAsyncIterator":
            return self

        async def __anext__(self) -> bytes:
            self._log.append("anext_called")
            return b"never"

        async def aclose(self) -> None:
            self._log.append("aiter_aclose")

    class _TrackedAsyncIterable:
        def __init__(self, log: list[str]) -> None:
            self._log = log

        def __aiter__(self) -> _TrackedAsyncIterator:
            return _TrackedAsyncIterator(self._log)

        async def aclose(self) -> None:
            self._log.append("gen_aclose")

    async def _run() -> None:
        # Case 1: Cancelled AFTER `_task = loop.create_task(self._run())` is
        # scheduled in `__anext__`, BEFORE `_run()` ever steps into its `try:`.
        log1: list[str] = []
        runner1 = _AsyncGeneratorStreamRunner(_TrackedAsyncIterable(log1))
        next_coro = runner1.__anext__()
        try:
            # Advance `__anext__` synchronously up to `await fut`. This creates
            # `runner1._task` without yielding control to the event loop.
            fut = next_coro.send(None)
            assert isinstance(fut, asyncio.Future)
            assert runner1._task is not None
            assert runner1._started is False

            # Close immediately before `runner1._task` executes its first step.
            await asyncio.wait_for(runner1.aclose(), timeout=5.0)
            assert runner1._started is False
        finally:
            next_coro.close()

        assert log1 == ["aiter_aclose", "gen_aclose"]
        # Second close is idempotent
        await asyncio.wait_for(runner1.aclose(), timeout=5.0)
        assert log1 == ["aiter_aclose", "gen_aclose"]

        # Case 2: Cancelled BEFORE `__anext__` is ever called (`_task is None`).
        log2: list[str] = []
        runner2 = _AsyncGeneratorStreamRunner(_TrackedAsyncIterable(log2))
        assert runner2._task is None
        await asyncio.wait_for(runner2.aclose(), timeout=5.0)
        assert log2 == ["aiter_aclose", "gen_aclose"]

    asyncio.run(_run())


@pytest.mark.parametrize("is_async", [True, False])
def test_f8b_asgi24_sse_response_start_oserror_never_starts_body_and_closes_cleanly(
    is_async: bool,
) -> None:
    app = FastAPI()
    gen_body_started = False
    gen_closed = 0
    dep_events: list[str] = []
    created_gen: list[Any] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            dep_events.append("dep_closed")

    if is_async:

        class _TrackedAsyncSSEIterable:
            def __aiter__(self) -> AsyncIterator[dict[str, int]]:
                async def _inner() -> AsyncIterator[dict[str, int]]:
                    nonlocal gen_body_started
                    gen_body_started = True
                    yield {"seq": 0}

                return _inner()

            async def aclose(self) -> None:
                nonlocal gen_closed
                gen_closed += 1

        async def _async_marker(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            yield {"seq": 0}

        @functools.wraps(_async_marker)
        def async_sse_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Any:
            obj = _TrackedAsyncSSEIterable()
            created_gen.append(obj)
            return obj

        app.get("/f8b-sse", response_class=EventSourceResponse)(async_sse_ep)

        @app.get("/f8b-sse-plain", response_class=EventSourceResponse)
        async def plain_async_sse_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            nonlocal gen_body_started
            gen_body_started = True
            yield {"seq": 0}

    else:

        class _TrackedSyncSSEIterable:
            def __iter__(self) -> Iterator[dict[str, int]]:
                def _inner() -> Iterator[dict[str, int]]:
                    nonlocal gen_body_started
                    gen_body_started = True
                    yield {"seq": 0}

                return _inner()

            def close(self) -> None:
                nonlocal gen_closed
                gen_closed += 1

        def _sync_marker(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[dict[str, int]]:
            yield {"seq": 0}

        @functools.wraps(_sync_marker)
        def sync_sse_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Any:
            obj = _TrackedSyncSSEIterable()
            created_gen.append(obj)
            return obj

        app.get("/f8b-sse", response_class=EventSourceResponse)(sync_sse_ep)

        @app.get("/f8b-sse-plain", response_class=EventSourceResponse)
        def plain_sync_sse_ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[dict[str, int]]:
            nonlocal gen_body_started
            gen_body_started = True
            yield {"seq": 0}

    async def _drive(path: str) -> None:
        scope = _make_http_scope(path, spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.start":
                raise OSError("immediate peer reset on response.start")

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            with pytest.raises(ClientDisconnect) as exc_info:
                await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
            assert type(exc_info.value) is ClientDisconnect
            await asyncio.sleep(0)
            gc.collect()
            await asyncio.sleep(0)

        resource_warnings = [
            w for w in caught_warnings if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]

    # 1) Custom iterable verifies `aclose()` / `close()` ran even when producer
    #    was cancelled before starting.
    asyncio.run(_drive("/f8b-sse"))
    assert len(created_gen) == 1
    assert gen_body_started is False
    assert gen_closed == 1
    assert dep_events == ["dep_closed"]

    # 2) Plain generator function verifies user generator body never started.
    dep_events.clear()
    asyncio.run(_drive("/f8b-sse-plain"))
    assert gen_body_started is False
    assert dep_events == ["dep_closed"]


def test_f8_fallback_stream_closes_separate_async_iterator_on_break_error_and_unused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _SeparateAsyncIter:
        def __init__(
            self, items: list[int], log: list[str], *, fail_at: int = -1
        ) -> None:
            self._items = items
            self._idx = 0
            self._log = log
            self._fail_at = fail_at

        def __aiter__(self) -> "_SeparateAsyncIter":
            return self

        async def __anext__(self) -> int:
            if self._idx == self._fail_at:
                raise RuntimeError("iter-boom")
            if self._idx >= len(self._items):
                raise StopAsyncIteration
            val = self._items[self._idx]
            self._idx += 1
            return val

        async def aclose(self) -> None:
            self._log.append("aiter_aclose")

    class _CustomAsyncIterable:
        def __init__(
            self, items: list[int], log: list[str], *, fail_at: int = -1
        ) -> None:
            self._items = items
            self._log = log
            self._fail_at = fail_at

        def __aiter__(self) -> _SeparateAsyncIter:
            return _SeparateAsyncIter(self._items, self._log, fail_at=self._fail_at)

        async def aclose(self) -> None:
            self._log.append("gen_aclose")

    def _no_running_loop() -> asyncio.AbstractEventLoop:
        raise RuntimeError("no running asyncio event loop")

    monkeypatch.setattr(fastapi.routing.asyncio, "get_running_loop", _no_running_loop)

    async def _run() -> None:
        # Case A: Early break after first item
        log_break: list[str] = []
        async with AsyncExitStack() as stack:
            stream = _create_async_stream_content(
                _CustomAsyncIterable([1, 2, 3], log_break),
                stack,
                transform=lambda x: x * 10,
            )
            received: list[int] = []
            async for val in stream:
                received.append(val)
                break
            assert received == [10]
        assert log_break == ["aiter_aclose", "gen_aclose"]

        # Case B: Error during iteration
        log_err: list[str] = []
        with pytest.raises(RuntimeError, match="iter-boom"):
            async with AsyncExitStack() as stack:
                stream = _create_async_stream_content(
                    _CustomAsyncIterable([1, 2, 3], log_err, fail_at=1),
                    stack,
                )
                got = [val async for val in stream]
                _ = got
        assert log_err == ["aiter_aclose", "gen_aclose"]

        # Case C: Error inside transform
        log_xform: list[str] = []

        def _bad_transform(val: int) -> int:
            if val == 2:
                raise ValueError("transform-boom")
            return val

        with pytest.raises(ValueError, match="transform-boom"):
            async with AsyncExitStack() as stack:
                stream = _create_async_stream_content(
                    _CustomAsyncIterable([1, 2, 3], log_xform),
                    stack,
                    transform=_bad_transform,
                )
                got_x = [val async for val in stream]
                _ = got_x
        assert log_xform == ["aiter_aclose", "gen_aclose"]

        # Case D: Never iterated (exit stack closes unused stream)
        log_unused: list[str] = []
        async with AsyncExitStack() as stack:
            _stream = _create_async_stream_content(
                _CustomAsyncIterable([1, 2], log_unused),
                stack,
            )
        assert log_unused == ["aiter_aclose", "gen_aclose"]

        # Case E: Normal exhaustion
        log_done: list[str] = []
        async with AsyncExitStack() as stack:
            stream = _create_async_stream_content(
                _CustomAsyncIterable([1, 2], log_done),
                stack,
            )
            assert [val async for val in stream] == [1, 2]
        assert log_done == ["aiter_aclose", "gen_aclose"]

    asyncio.run(_run())


@pytest.mark.parametrize("is_async", [True, False])
def test_trio_sse_disconnect_pre_start_error_and_normal_completion(
    is_async: bool,
) -> None:
    app = FastAPI()
    events: list[str] = []
    pre_start_body_ran = False
    pre_start_closed = 0

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    if is_async:

        @app.get("/trio-sse", response_class=EventSourceResponse)
        async def trio_async_sse(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                yield {"seq": 0}
                yield {"seq": 1}
                yield {"seq": 2}
            finally:
                await anyio.sleep(0)
                events.append("gen_closed")

        class _TrioAsyncIterable:
            def __aiter__(self) -> AsyncIterator[dict[str, int]]:
                async def _inner() -> AsyncIterator[dict[str, int]]:
                    nonlocal pre_start_body_ran
                    pre_start_body_ran = True
                    yield {"seq": 0}

                return _inner()

            async def aclose(self) -> None:
                nonlocal pre_start_closed
                pre_start_closed += 1

        async def _trio_async_marker(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            yield {"seq": 0}

        @functools.wraps(_trio_async_marker)
        def trio_pre_start_async(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Any:
            return _TrioAsyncIterable()

        app.get("/trio-sse-pre", response_class=EventSourceResponse)(
            trio_pre_start_async
        )
    else:

        @app.get("/trio-sse", response_class=EventSourceResponse)
        def trio_sync_sse(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[dict[str, int]]:
            try:
                yield {"seq": 0}
                yield {"seq": 1}
                yield {"seq": 2}
            finally:
                events.append("gen_closed")

        class _TrioSyncIterable:
            def __iter__(self) -> Iterator[dict[str, int]]:
                def _inner() -> Iterator[dict[str, int]]:
                    nonlocal pre_start_body_ran
                    pre_start_body_ran = True
                    yield {"seq": 0}

                return _inner()

            def close(self) -> None:
                nonlocal pre_start_closed
                pre_start_closed += 1

        def _trio_sync_marker(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Iterator[dict[str, int]]:
            yield {"seq": 0}

        @functools.wraps(_trio_sync_marker)
        def trio_pre_start_sync(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> Any:
            return _TrioSyncIterable()

        app.get("/trio-sse-pre", response_class=EventSourceResponse)(
            trio_pre_start_sync
        )

    async def _run() -> None:
        # 1) Normal completion under Trio
        chunks_ok: list[bytes] = []
        scope_ok = _make_http_scope("/trio-sse", spec_version="2.4")
        sent_ok = False

        async def recv_ok() -> MutableMapping[str, Any]:
            nonlocal sent_ok
            if not sent_ok:
                sent_ok = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send_ok(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    chunks_ok.append(body)

        with anyio.fail_after(5):
            await app(scope_ok, recv_ok, send_ok)
        assert b"".join(chunks_ok) == (
            b'data: {"seq":0}\n\ndata: {"seq":1}\n\ndata: {"seq":2}\n\n'
        )
        assert events == ["gen_closed", "dep_closed"]

        # 2) ASGI 2.4 chunk disconnect under Trio -> bare ClientDisconnect + clean close
        events.clear()
        scope_disc = _make_http_scope("/trio-sse", spec_version="2.4")
        sent_disc = False

        async def recv_disc() -> MutableMapping[str, Any]:
            nonlocal sent_disc
            if not sent_disc:
                sent_disc = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send_disc(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                raise OSError("trio peer reset on chunk 0")

        with anyio.fail_after(5):
            with pytest.raises(ClientDisconnect) as exc_info:
                await app(scope_disc, recv_disc, send_disc)
            assert type(exc_info.value) is ClientDisconnect
        assert events == ["gen_closed", "dep_closed"]

        # 3) ASGI 2.4 immediate response.start OSError under Trio -> pre-start cleanup
        events.clear()
        scope_pre = _make_http_scope("/trio-sse-pre", spec_version="2.4")
        sent_pre = False

        async def recv_pre() -> MutableMapping[str, Any]:
            nonlocal sent_pre
            if not sent_pre:
                sent_pre = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send_pre(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.start":
                raise OSError("trio peer reset on response.start")

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            with anyio.fail_after(5):
                with pytest.raises(ClientDisconnect) as pre_exc:
                    await app(scope_pre, recv_pre, send_pre)
                assert type(pre_exc.value) is ClientDisconnect
            await anyio.sleep(0)
            gc.collect()
            await anyio.sleep(0)

        resource_warnings = [
            w for w in caught_warnings if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == [], [str(w.message) for w in resource_warnings]
        assert pre_start_body_ran is False
        assert pre_start_closed == 1
        assert events == ["dep_closed"]

    anyio.run(_run, backend="trio")


# ---------------------------------------------------------------------------
# 5. Adversarial Hardening Regressions (Multi-Cancel, Exceptions, Scopes)
# ---------------------------------------------------------------------------


def test_f1_double_task_cancel_and_concurrent_aclose_preserve_gen_finally_ordering() -> (
    None
):
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_finally")

    async def _run_double_cancel() -> None:
        entered_wait = asyncio.Event()
        in_gen_finally = asyncio.Event()
        release_gen_finally = asyncio.Event()
        never_fired = asyncio.Event()

        @app.get("/double-cancel", response_class=StreamingResponse)
        async def ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[bytes]:
            try:
                yield b"first\n"
                entered_wait.set()
                await never_fired.wait()
            finally:
                events.append("gen_finally_start")
                in_gen_finally.set()
                await release_gen_finally.wait()
                events.append("gen_finally_end")

        scope = _make_http_scope("/double-cancel", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(_message: MutableMapping[str, Any]) -> None:
            return None

        req_task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(entered_wait.wait(), timeout=5.0)
        req_task.cancel()
        await asyncio.wait_for(in_gen_finally.wait(), timeout=5.0)
        # Second raw Task.cancel() while __anext__'s aclose() awaits gen_finally.
        req_task.cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not req_task.done()
        assert events == ["gen_finally_start"]
        release_gen_finally.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(req_task, timeout=5.0)

    asyncio.run(_run_double_cancel())
    assert events == ["gen_finally_start", "gen_finally_end", "dep_finally"]

    async def _run_direct_cancel_and_concurrent_aclose() -> None:
        # Sub-case A: Direct close_task.cancel() must re-raise CancelledError
        # instead of swallowing it and returning None.
        in_fin = asyncio.Event()
        release_fin = asyncio.Event()
        direct_events: list[str] = []

        async def gen_a() -> AsyncIterator[bytes]:
            try:
                yield b"a"
                await asyncio.Event().wait()
            finally:
                direct_events.append("fin_start")
                in_fin.set()
                await release_fin.wait()
                direct_events.append("fin_end")

        runner_a = _AsyncGeneratorStreamRunner(gen_a())
        assert await asyncio.wait_for(runner_a.__anext__(), timeout=5.0) == b"a"
        pull_a = asyncio.create_task(runner_a.__anext__())
        await asyncio.sleep(0)
        close_task = asyncio.create_task(runner_a.aclose())
        await asyncio.wait_for(in_fin.wait(), timeout=5.0)
        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(close_task, timeout=5.0)
        release_fin.set()
        await asyncio.wait_for(runner_a.aclose(), timeout=5.0)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pull_a, timeout=5.0)
        assert direct_events == ["fin_start", "fin_end"]

        # Sub-case B: Concurrent runner.aclose() calls must wait for cleanup.
        in_fin_b = asyncio.Event()
        release_fin_b = asyncio.Event()
        concurrent_events: list[str] = []

        async def gen_b() -> AsyncIterator[bytes]:
            try:
                yield b"b"
                await asyncio.Event().wait()
            finally:
                concurrent_events.append("fin_start")
                in_fin_b.set()
                await release_fin_b.wait()
                concurrent_events.append("fin_end")

        runner_b = _AsyncGeneratorStreamRunner(gen_b())
        assert await asyncio.wait_for(runner_b.__anext__(), timeout=5.0) == b"b"
        pull_b = asyncio.create_task(runner_b.__anext__())
        await asyncio.sleep(0)
        c1 = asyncio.create_task(runner_b.aclose())
        await asyncio.wait_for(in_fin_b.wait(), timeout=5.0)
        c2 = asyncio.create_task(runner_b.aclose())
        await asyncio.sleep(0)
        assert not c2.done()
        release_fin_b.set()
        await asyncio.wait_for(asyncio.gather(c1, c2), timeout=5.0)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pull_b, timeout=5.0)
        assert concurrent_events == ["fin_start", "fin_end"]

    asyncio.run(_run_direct_cancel_and_concurrent_aclose())


def test_f1_runner_propagates_sync_aclose_errors_cancel_errors_and_ignored_genexit() -> (
    None
):
    async def _run() -> None:
        # 1) Synchronous aclose() error after StopAsyncIteration must propagate once.
        class _BadCloseIter:
            def __init__(self) -> None:
                self._i = 0

            def __aiter__(self) -> "_BadCloseIter":
                return self

            async def __anext__(self) -> bytes:
                if self._i == 0:
                    self._i = 1
                    return b"ok"
                raise StopAsyncIteration

            async def aclose(self) -> None:
                raise RuntimeError("aclose-boom")

        runner = _AsyncGeneratorStreamRunner(_BadCloseIter())
        assert await asyncio.wait_for(runner.__anext__(), timeout=5.0) == b"ok"
        with pytest.raises(RuntimeError, match="aclose-boom"):
            await asyncio.wait_for(runner.__anext__(), timeout=5.0)
        # Subsequent aclose() is an idempotent no-op.
        await asyncio.wait_for(runner.aclose(), timeout=5.0)

        # 2) Non-CancelledError raised inside `except CancelledError:` propagates once.
        entered = asyncio.Event()
        never_fired = asyncio.Event()

        async def _err_on_cancel_gen() -> AsyncIterator[bytes]:
            try:
                yield b"0"
                entered.set()
                await never_fired.wait()
            except asyncio.CancelledError as err:
                raise ValueError("err-on-cancel") from err

        runner_err = _AsyncGeneratorStreamRunner(_err_on_cancel_gen())
        assert await asyncio.wait_for(runner_err.__anext__(), timeout=5.0) == b"0"
        pull_task = asyncio.create_task(runner_err.__anext__())
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        with pytest.raises(ValueError, match="err-on-cancel"):
            await asyncio.wait_for(runner_err.aclose(), timeout=5.0)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pull_task, timeout=5.0)

    asyncio.run(_run())


@pytest.mark.parametrize("mode", ["raw", "sse"])
def test_f1_f2_ignored_generator_exit_propagates_without_deadlock(mode: str) -> None:
    app = FastAPI()
    dep_events: list[str] = []

    async def dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            dep_events.append("dep_closed")

    async def _run_ignored_genexit() -> BaseException | None:
        entered = asyncio.Event()
        never_fired = asyncio.Event()

        if mode == "raw":

            @app.get("/ignored-ge", response_class=StreamingResponse)
            async def raw_ge(
                _conn: Annotated[str, Depends(dep, scope="request")],
            ) -> AsyncIterator[bytes]:
                try:
                    yield b"0"
                    entered.set()
                    await never_fired.wait()
                except asyncio.CancelledError:
                    try:
                        yield b"bye"
                    except GeneratorExit:
                        yield b"ignored-genexit"

        else:

            @app.get("/ignored-ge", response_class=EventSourceResponse)
            async def sse_ge(
                _conn: Annotated[str, Depends(dep, scope="request")],
            ) -> AsyncIterator[dict[str, int]]:
                try:
                    yield {"seq": 0}
                    yield {"seq": 1}
                    entered.set()
                    await never_fired.wait()
                except asyncio.CancelledError:
                    try:
                        yield {"seq": 999}
                    except GeneratorExit:
                        yield {"seq": 1000}

        scope = _make_http_scope("/ignored-ge", spec_version="2.4")
        sent_req = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if (
                mode == "sse"
                and message["type"] == "http.response.body"
                and message.get("body")
            ):
                await asyncio.wait_for(entered.wait(), timeout=5.0)
                raise OSError("reset")

        try:
            if mode == "raw":
                req_task = asyncio.create_task(app(scope, receive, send))
                await asyncio.wait_for(entered.wait(), timeout=5.0)
                req_task.cancel()
                await asyncio.wait_for(req_task, timeout=5.0)
            else:
                await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
        except BaseException as exc:
            return exc
        return None

    raised = asyncio.run(_run_ignored_genexit())
    assert raised is not None
    leaves = _collect_exception_leaves(raised)
    assert any(
        isinstance(leaf, RuntimeError) and "GeneratorExit" in str(leaf)
        for leaf in leaves
    ), leaves
    assert dep_events == ["dep_closed"]


def test_f2_sse_outer_cancel_scope_with_shielded_send_no_closed_resource_escape() -> (
    None
):
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    async def _run() -> tuple[bool, list[dict[str, Any]]]:
        in_send = anyio.Event()
        producer_closed = anyio.Event()
        never_fired = anyio.Event()
        outer_scope = anyio.CancelScope()
        sent_bodies: list[dict[str, Any]] = []

        @app.get("/sse-shielded-send", response_class=EventSourceResponse)
        async def ep(
            _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            try:
                yield {"seq": 0}
                yield {"seq": 1}
                await never_fired.wait()
            finally:
                await asyncio.sleep(0)
                events.append("gen_closed")
                producer_closed.set()

        scope = _make_http_scope("/sse-shielded-send", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                sent_bodies.append(dict(message))
                if message.get("body"):
                    in_send.set()
                    # Shielded send() lets `_producer` close `receive_stream` and
                    # finish cleanup before `_sse_with_keepalive` reads again.
                    with anyio.CancelScope(shield=True):
                        await producer_closed.wait()

        async def trigger_cancel() -> None:
            await in_send.wait()
            outer_scope.cancel()

        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                tg.start_soon(trigger_cancel)
                with outer_scope:
                    await app(scope, receive, send)
        return outer_scope.cancelled_caught, sent_bodies

    cancelled_caught, sent_bodies = anyio.run(_run, backend="asyncio")
    assert cancelled_caught is True
    assert events == ["gen_closed", "dep_closed"]
    assert len(sent_bodies) == 1
    assert sent_bodies[0]["more_body"] is True


def test_f3_sync_sse_outer_cancel_scope_preserves_gen_before_dep_ordering() -> None:
    app = FastAPI()
    entered_next = threading.Event()
    release_thread = threading.Event()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/sync-sse-outer-cancel", response_class=EventSourceResponse)
    def sync_sse_ep(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            yield {"seq": 0}
            entered_next.set()
            assert release_thread.wait(timeout=5.0)
            yield {"seq": 1}
        finally:
            events.append("gen_closed")

    async def _run() -> bool:
        outer_scope = anyio.CancelScope()
        scope = _make_http_scope("/sync-sse-outer-cancel", spec_version="2.4")
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(_message: MutableMapping[str, Any]) -> None:
            return None

        async def trigger_outer_cancel() -> None:
            assert await to_thread.run_sync(entered_next.wait, 5.0)
            outer_scope.cancel()
            for _ in range(5):
                await anyio.sleep(0)
            # Outer AnyIO CancelScope must NOT tear down request-scoped deps
            # while the worker thread is still executing `next(gen)`.
            assert events == []
            release_thread.set()

        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                tg.start_soon(trigger_outer_cancel)
                with outer_scope:
                    await app(scope, receive, send)
        return outer_scope.cancelled_caught

    cancelled_caught = anyio.run(_run, backend="asyncio")
    assert cancelled_caught is True
    assert events == ["gen_closed", "dep_closed"]


def test_f3_sync_guard_skips_next_if_closed_while_iter_blocked() -> None:
    entered_iter = threading.Event()
    release_iter = threading.Event()
    closed_ev = threading.Event()
    log: list[str] = []

    class _SlowIter:
        def __iter__(self) -> "_SlowIter":
            return self

        def __next__(self) -> bytes:
            log.append("next_called")
            return b"never"

        def close(self) -> None:
            log.append("iter_close")

    class _SlowIterable:
        def __iter__(self) -> _SlowIter:
            entered_iter.set()
            assert release_iter.wait(timeout=5.0)
            return _SlowIter()

        def close(self) -> None:
            log.append("iterable_close")
            closed_ev.set()

    async def _run() -> None:
        guard = _SyncGeneratorStreamGuard(_SlowIterable())
        pull_task = asyncio.create_task(to_thread.run_sync(next, guard))
        assert await asyncio.to_thread(entered_iter.wait, 5.0)
        pull_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(pull_task, timeout=5.0)
        await asyncio.wait_for(guard.aclose(), timeout=5.0)
        release_iter.set()
        assert await asyncio.to_thread(closed_ev.wait, 5.0)

    asyncio.run(_run())
    assert log == ["iter_close", "iterable_close"]


def test_f8_create_async_stream_content_closes_gen_when_aiter_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _BadAiterIterable:
        def __init__(self, log: list[str]) -> None:
            self._log = log

        def __aiter__(self) -> AsyncIterator[bytes]:
            raise RuntimeError("aiter-boom")

        async def aclose(self) -> None:
            self._log.append("gen_aclose")

    async def _run_bad_aiter() -> None:
        log_asyncio: list[str] = []
        with pytest.raises(RuntimeError, match="aiter-boom"):
            async with AsyncExitStack() as stack:
                _create_async_stream_content(_BadAiterIterable(log_asyncio), stack)
        assert log_asyncio == ["gen_aclose"]

        def _no_loop() -> asyncio.AbstractEventLoop:
            raise RuntimeError("no running loop")

        monkeypatch.setattr(fastapi.routing.asyncio, "get_running_loop", _no_loop)
        log_fallback: list[str] = []
        with pytest.raises(RuntimeError, match="aiter-boom"):
            async with AsyncExitStack() as stack:
                _create_async_stream_content(_BadAiterIterable(log_fallback), stack)
        assert log_fallback == ["gen_aclose"]

    asyncio.run(_run_bad_aiter())


@pytest.mark.parametrize("mode", ["raw", "jsonl"])
def test_f8_asgi24_raw_jsonl_response_start_oserror_never_starts_body(
    mode: str,
) -> None:
    app = FastAPI()
    body_started = False
    gen_closed = 0
    dep_events: list[str] = []

    async def dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            dep_events.append("dep_closed")

    class _PreStartIterable:
        def __aiter__(self) -> AsyncIterator[Any]:
            async def _inner() -> AsyncIterator[Any]:
                nonlocal body_started
                body_started = True
                yield b"x" if mode == "raw" else {"seq": 0}

            return _inner()

        async def aclose(self) -> None:
            nonlocal gen_closed
            gen_closed += 1

    async def _marker(
        _conn: Annotated[str, Depends(dep, scope="request")],
    ) -> AsyncIterator[Any]:
        yield b"x"

    @functools.wraps(_marker)
    def ep(
        _conn: Annotated[str, Depends(dep, scope="request")],
    ) -> Any:
        return _PreStartIterable()

    if mode == "raw":
        app.get("/pre-start", response_class=StreamingResponse)(ep)
    else:
        app.get("/pre-start")(ep)

    async def _drive() -> None:
        scope = _make_http_scope("/pre-start", spec_version="2.4")
        sent_req = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.start":
                raise OSError("immediate peer reset")

        with pytest.raises(ClientDisconnect) as exc_info:
            await asyncio.wait_for(app(scope, receive, send), timeout=5.0)
        assert type(exc_info.value) is ClientDisconnect

    asyncio.run(_drive())
    assert body_started is False
    assert gen_closed == 1
    assert dep_events == ["dep_closed"]
