"""4-Pillar Audit Finding #1 [P0] RED -> GREEN regression lock:
`_AsyncSSEProducer._run()` must cancel `host_task` via a real AnyIO `CancelScope`
(matching upstream `anyio.create_task_group()`) instead of raw `host_task.cancel()`,
so `anyio.CancelScope(shield=True)` blocks during `scope="function"` dependency
teardowns (sync generator threadpool exit or user shielded async cleanup) are
never pierced.

Covers:
1. Mode A: `scope="function"` sync generator dependency (`_exit_contextmanager_in_threadpool`)
   on BOTH `_FusedAPIRouteApp._call_streaming_from_fastapi` AND `get_request_handler`
   (via `APIRoute` subclass).
2. Mode B: `scope="function"` async generator dependency with `with anyio.CancelScope(shield=True):`
   in `finally:` on BOTH `_call_streaming_from_fastapi` AND `get_request_handler`.
3. Mode C: Normal SSE (with and without `request`-scoped async yield dep) keeps
   `_fast_stream_response_http_parts` active, LIFO teardown, `host_task.cancelling() == 0`;
   mid-stream producer error runs generator cleanup without aborting `_cleanup()`.
4. Mode D: External cancellation propagation, mixed `BaseExceptionGroup` `__aexit__`
   cleanup safety, and zero leaked tasks.
"""

import asyncio
import gc
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Any

import anyio
import pytest
from fastapi import Depends, FastAPI
from fastapi import routing as fastapi_routing
from fastapi.routing import APIRoute
from fastapi.sse import EventSourceResponse


class _CustomHandlerRoute(APIRoute):
    pass


def _make_scope(path: str) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }


def _noop_host(*args: Any, **kwargs: Any) -> Any:
    return None


def test_audit_fix_sse_mode_a_sync_function_scope_dep_cleanup_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mode A: sync generator dep (`scope="function"`) MUST complete its `finally:`
    teardown before `request`-scoped teardown, matching upstream AnyIO TaskGroup
    on BOTH `_call_streaming_from_fastapi` AND `get_request_handler`.
    """

    async def _run_one(
        *, use_custom_route: bool, use_fallback: bool
    ) -> tuple[int, list[str], str]:
        events: list[str] = []
        app = FastAPI()
        if use_custom_route:
            app.router.route_class = _CustomHandlerRoute

        def sync_fn_dep() -> Iterator[str]:
            events.append("sync_fn_enter")
            try:
                yield "fn_res"
            finally:
                events.append("sync_fn_cleanup_start")
                events.append("sync_fn_cleanup_done")

        async def req_dep() -> AsyncIterator[str]:
            events.append("req_enter")
            try:
                yield "req_res"
            finally:
                events.append("req_cleanup")

        @app.get("/sse", response_class=EventSourceResponse)
        async def sse_ep(
            a: str = Depends(sync_fn_dep, scope="function"),
            b: str = Depends(req_dep),
        ) -> AsyncIterator[str]:
            events.append(f"sse_body_start:{a}:{b}")
            raise RuntimeError("boom before first event")
            yield "never"  # pragma: no cover

        status = 0
        hold = asyncio.Event()

        async def recv() -> MutableMapping[str, Any]:
            await hold.wait()
            return {"type": "http.disconnect"}

        async def send(msg: MutableMapping[str, Any]) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = int(msg["status"])

        caught = ""
        with monkeypatch.context() as mp:
            if use_fallback:
                mp.setattr(
                    fastapi_routing, "_get_fast_asyncio_unscoped_host", _noop_host
                )
            try:
                await app(_make_scope("/sse"), recv, send)
            except BaseException as exc:
                caught = type(exc).__name__
            finally:
                hold.set()
        gc.collect()
        return status, events, caught

    async def _verify() -> None:
        for use_custom_route in (False, True):
            fb_status, fb_events, fb_caught = await _run_one(
                use_custom_route=use_custom_route, use_fallback=True
            )
            fast_status, fast_events, fast_caught = await _run_one(
                use_custom_route=use_custom_route, use_fallback=False
            )
            assert "sync_fn_cleanup_start" in fast_events
            assert "sync_fn_cleanup_done" in fast_events
            assert fast_events.index("sync_fn_cleanup_done") < fast_events.index(
                "req_cleanup"
            )
            assert fast_events == fb_events
            assert fast_status == fb_status
            assert fast_caught == fb_caught

    asyncio.run(_verify())


def test_audit_fix_sse_mode_b_async_shielded_function_scope_dep_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mode B: async generator dep (`scope="function"`) executing shielded async
    cleanup (`with anyio.CancelScope(shield=True):`) in `finally:` MUST NOT be
    pierced by `_AsyncSSEProducer`'s producer error cancellation on BOTH
    `_call_streaming_from_fastapi` AND `get_request_handler`.
    """

    async def _run_one(
        *, use_custom_route: bool, use_fallback: bool
    ) -> tuple[int, list[str], str]:
        events: list[str] = []
        app = FastAPI()
        if use_custom_route:
            app.router.route_class = _CustomHandlerRoute

        async def async_fn_dep() -> AsyncIterator[str]:
            events.append("async_fn_enter")
            try:
                yield "fn_res"
            finally:
                with anyio.CancelScope(shield=True):
                    events.append("async_fn_cleanup_start")
                    for _ in range(5):
                        await asyncio.sleep(0)
                    events.append("async_fn_cleanup_done")

        async def req_dep() -> AsyncIterator[str]:
            events.append("req_enter")
            try:
                yield "req_res"
            finally:
                events.append("req_cleanup")

        @app.get("/sse-async-fn", response_class=EventSourceResponse)
        async def sse_ep(
            a: str = Depends(async_fn_dep, scope="function"),
            b: str = Depends(req_dep),
        ) -> AsyncIterator[str]:
            events.append(f"sse_body_start:{a}:{b}")
            raise RuntimeError("boom before first event")
            yield "never"  # pragma: no cover

        status = 0
        hold = asyncio.Event()

        async def recv() -> MutableMapping[str, Any]:
            await hold.wait()
            return {"type": "http.disconnect"}

        async def send(msg: MutableMapping[str, Any]) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = int(msg["status"])

        caught = ""
        with monkeypatch.context() as mp:
            if use_fallback:
                mp.setattr(
                    fastapi_routing, "_get_fast_asyncio_unscoped_host", _noop_host
                )
            try:
                await app(_make_scope("/sse-async-fn"), recv, send)
            except BaseException as exc:
                caught = type(exc).__name__
            finally:
                hold.set()
        gc.collect()
        return status, events, caught

    async def _verify() -> None:
        for use_custom_route in (False, True):
            fb_status, fb_events, fb_caught = await _run_one(
                use_custom_route=use_custom_route, use_fallback=True
            )
            fast_status, fast_events, fast_caught = await _run_one(
                use_custom_route=use_custom_route, use_fallback=False
            )
            assert "async_fn_cleanup_done" in fast_events
            assert fast_events == fb_events
            assert fast_status == fb_status
            assert fast_caught == fb_caught

    asyncio.run(_verify())


def test_audit_fix_sse_normal_midstream_error_and_external_cancel_clean(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify normal SSE (with/without request-scoped async yield dep) keeps
    `_fast_stream_response_http_parts` active + LIFO teardown + cancelling()==0,
    mid-stream error runs generator cleanup without aborting `_cleanup()`,
    mixed BaseExceptionGroup in `__aexit__` cleans up generator, and external
    cancellation propagates with zero leaked tasks.
    """

    async def _verify() -> None:
        events: list[str] = []
        app = FastAPI()

        async def req_dep() -> AsyncIterator[str]:
            events.append("req_enter")
            try:
                yield "db"
            finally:
                events.append("req_exit")

        @app.get("/sse-ok", response_class=EventSourceResponse)
        async def sse_ok(db: str = Depends(req_dep)) -> AsyncIterator[str]:
            events.append(f"gen_enter:{db}")
            try:
                yield "one"
                yield "two"
            finally:
                events.append("gen_exit")

        @app.get("/sse-plain", response_class=EventSourceResponse)
        async def sse_plain() -> AsyncIterator[str]:
            events.append("plain_enter")
            try:
                yield "p1"
            finally:
                events.append("plain_exit")

        @app.get("/sse-mid-err", response_class=EventSourceResponse)
        async def sse_mid_err(db: str = Depends(req_dep)) -> AsyncIterator[str]:
            events.append(f"mid_enter:{db}")
            try:
                yield "first"
                await asyncio.sleep(0)
                raise RuntimeError("mid-stream boom")
            finally:
                events.append("mid_gen_exit")

        gate_started = asyncio.Event()
        gate_block = asyncio.Event()

        @app.get("/sse-hang", response_class=EventSourceResponse)
        async def sse_hang(db: str = Depends(req_dep)) -> AsyncIterator[str]:
            events.append(f"hang_enter:{db}")
            try:
                yield "hello"
                gate_started.set()
                await gate_block.wait()
            finally:
                events.append("hang_gen_exit")

        base_tasks = len(asyncio.all_tasks())
        cur_task = asyncio.current_task()
        assert cur_task is not None

        # 1. Normal SSE (with and without req_dep) MUST keep fast streaming path active
        fast_stream_results: list[bool] = []
        orig_fast_stream = fastapi_routing._fast_stream_response_http_parts

        async def _spy_fast_stream(*args: Any, **kwargs: Any) -> bool:
            res = await orig_fast_stream(*args, **kwargs)
            fast_stream_results.append(res)
            return res

        async def _run_sse_once(path: str) -> bytes:
            chunks: list[bytes] = []
            hold = asyncio.Event()

            async def recv_ok() -> MutableMapping[str, Any]:
                await hold.wait()
                return {"type": "http.disconnect"}

            async def send_ok(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.body":
                    chunks.append(bytes(msg.get("body", b"")))

            await app(_make_scope(path), recv_ok, send_ok)
            hold.set()
            return b"".join(chunks)

        with monkeypatch.context() as mp:
            mp.setattr(
                fastapi_routing, "_fast_stream_response_http_parts", _spy_fast_stream
            )
            for path, expected_events, expected_chunk in (
                (
                    "/sse-ok",
                    ["req_enter", "gen_enter:db", "gen_exit", "req_exit"],
                    b'data: "two"',
                ),
                ("/sse-plain", ["plain_enter", "plain_exit"], b'data: "p1"'),
            ):
                for _ in range(2):
                    events.clear()
                    body = await _run_sse_once(path)
                    assert expected_chunk in body
                    assert events == expected_events
                    assert cur_task.cancelling() == 0
        assert fast_stream_results == [True, True, True, True]

        # 2. Mid-stream error after yielding 1 chunk: generator cleanup + req_exit MUST run,
        #    BaseExceptionGroup wraps RuntimeError("mid-stream boom"), cancelling() == 0
        events.clear()
        mid_chunks: list[bytes] = []
        hold_mid = asyncio.Event()

        async def recv_mid() -> MutableMapping[str, Any]:
            await hold_mid.wait()
            return {"type": "http.disconnect"}

        async def send_mid(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                mid_chunks.append(bytes(msg.get("body", b"")))

        raised: BaseException | None = None
        try:
            await app(_make_scope("/sse-mid-err"), recv_mid, send_mid)
        except BaseException as exc:
            raised = exc
        finally:
            hold_mid.set()
        assert raised is not None
        assert b'data: "first"' in b"".join(mid_chunks)
        assert events == ["req_enter", "mid_enter:db", "mid_gen_exit", "req_exit"]
        assert cur_task.cancelling() == 0

        # 3. External cancellation of request task MUST propagate CancelledError and close gen + req_dep
        events.clear()
        gate_started.clear()
        gate_block.clear()
        hold_ext = asyncio.Event()

        async def recv_ext() -> MutableMapping[str, Any]:
            await hold_ext.wait()
            return {"type": "http.disconnect"}

        async def send_ext(msg: MutableMapping[str, Any]) -> None:
            pass

        req_task = asyncio.create_task(
            app(_make_scope("/sse-hang"), recv_ext, send_ext)
        )
        await gate_started.wait()
        await asyncio.sleep(0)
        req_task.cancel()
        cancelled_ok = False
        try:
            await req_task
        except asyncio.CancelledError:
            cancelled_ok = True
        finally:
            hold_ext.set()
        assert cancelled_ok
        assert events == ["req_enter", "hang_enter:db", "hang_gen_exit", "req_exit"]

        # 4. Trap 2: Mixed BaseExceptionGroup (AnyIO CancelledError + ValueError) entering
        #    _AsyncSSEProducer.__aexit__ must still run generator cleanup and propagate ValueError.
        cleanup_ran = False

        async def _slow_gen() -> AsyncIterator[bytes]:
            nonlocal cleanup_ran
            try:
                yield b"x"
                await asyncio.Event().wait()
            finally:
                cleanup_ran = True

        loop = asyncio.get_running_loop()
        producer = fastapi_routing._AsyncSSEProducer(
            _slow_gen(),
            loop=loop,
            host_task=cur_task,
            transform=lambda x: x,
        )
        await asyncio.sleep(0)
        producer._cancel_scope.cancel()
        mixed_eg = BaseExceptionGroup(
            "mixed",
            [
                asyncio.CancelledError(
                    f"Cancelled via cancel scope {id(producer._cancel_scope):x}"
                ),
                ValueError("from-recv"),
            ],
        )
        caught_mixed: BaseException | None = None
        try:
            await producer.__aexit__(type(mixed_eg), mixed_eg, None)
        except BaseException as exc:
            caught_mixed = exc
        assert cleanup_ran is True
        assert cur_task.cancelling() == 0
        assert caught_mixed is not None
        assert "ValueError" in repr(caught_mixed)

        await asyncio.sleep(0)
        assert len(asyncio.all_tasks()) == base_tasks

    asyncio.run(_verify())
