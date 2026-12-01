"""PR #58 Step 0 semantic-lock test suite for Unified Fused Streaming Runtime.

Locks exact pre-PR#58 behavior BEFORE any production edits across:
1. Inline `_AsyncGeneratorStreamRunner` disconnect, cancellation, PEP-789,
   Issue #14680 fast non-suspending generator, custom AsyncIterator / __await__.
2. Fused streaming dispatch lifecycle (`function` vs `request` yield dep ordering,
   409 on function-dep teardown, RuntimeError on post-start request-dep teardown,
   exact JSONL / SSE / raw response headers, `Response` DI, `BackgroundTasks`,
   `stream_item_field` validation / alias / exclude_none options).
3. Monkeypatch, subclass, ASGI 2.4 (`OSError -> ClientDisconnect`), Trio backend,
   nested `anyio.CancelScope`, and custom middleware `body_iterator` parity.
4. `_SyncStreamAsyncBridge` chunk-0 TTFB / chunk-1 no-prefetch / raw Task.cancel()
   handoff, concurrent mixed streaming stress, and zero-leak GC of dynamic apps.
"""

import asyncio
import contextvars
import gc
import weakref
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Callable,
    Iterator,
    MutableMapping,
)
from contextlib import AsyncExitStack
from typing import Any

import anyio
import fastapi.routing as routing_mod
import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Request,
    Response,
)
from fastapi._compat import ModelField
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import EventSourceResponse, StreamingResponse
from pydantic import BaseModel, Field, TypeAdapter
from starlette.requests import ClientDisconnect


class _StreamItem(BaseModel):
    item_id: int = Field(alias="itemId")
    note: str | None = None


async def _run_asgi(
    app: Any,
    path: str,
    *,
    method: str = "GET",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    receive_fn: Callable[[], Any] | None = None,
    send_hook: Callable[[MutableMapping[str, Any], int], Any] | None = None,
    spec_version: str = "2.3",
) -> tuple[int, list[tuple[bytes, bytes]], bytes, list[MutableMapping[str, Any]]]:
    sent: list[MutableMapping[str, Any]] = []
    disconnect_ev = asyncio.Event()

    async def _default_receive() -> MutableMapping[str, Any]:
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def _send(msg: MutableMapping[str, Any]) -> None:
        sent.append(msg)
        if send_hook is not None:
            res = send_hook(msg, len(sent))
            if asyncio.iscoroutine(res):
                await res

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "headers": list(headers) if headers else [],
    }
    await app(scope, receive_fn if receive_fn is not None else _default_receive, _send)
    status = next(
        (m["status"] for m in sent if m["type"] == "http.response.start"),
        0,
    )
    resp_headers: list[tuple[bytes, bytes]] = next(
        (
            list(m.get("headers", ()))
            for m in sent
            if m["type"] == "http.response.start"
        ),
        [],
    )
    body = b"".join(
        m.get("body", b"") for m in sent if m["type"] == "http.response.body"
    )
    return status, resp_headers, body, sent


def test_pr58_async_gen_disconnect_cancellation_and_pep789_locks() -> None:
    """Lock all async generator disconnect, cancellation, PEP-789, Issue #14680,
    custom AsyncIterator, and custom __await__ semantics before PR #58."""

    async def _scenario() -> None:
        # 1a. Pre-start disconnect before http.response.start: generator NEVER executes
        events: list[str] = []
        app = FastAPI()

        async def _req_dep() -> AsyncIterator[str]:
            events.append("dep_enter")
            try:
                yield "ok"
            finally:
                events.append("dep_exit")

        @app.get("/prestart-jsonl")
        async def _ep_prestart(
            d: str = Depends(_req_dep),
        ) -> AsyncIterable[_StreamItem]:
            events.append("gen_body_started")
            try:
                yield _StreamItem(itemId=1)
            finally:
                events.append("gen_exit")

        async def _immediate_disconnect() -> MutableMapping[str, Any]:
            return {"type": "http.disconnect"}

        gate_start = asyncio.Event()

        async def _slow_start_send(msg: MutableMapping[str, Any], _n: int) -> None:
            if msg["type"] == "http.response.start":
                await gate_start.wait()

        # Disconnect happens immediately while http.response.start is pending
        await _run_asgi(
            app,
            "/prestart-jsonl",
            receive_fn=_immediate_disconnect,
            send_hook=_slow_start_send,
        )
        assert "gen_body_started" not in events
        assert "dep_exit" in events

        # 1b. Mid-stream disconnect while awaiting asyncio.sleep(10) and anyio.sleep(10):
        # generator finally MUST run both await asyncio.sleep(0) and await anyio.sleep(0)
        # uncancelled (edge-triggered cancellation, NOT level-triggered CancelScope!)
        async def _check_mid_wait(sleeper: str) -> None:
            ev2: list[str] = []
            app2 = FastAPI()
            entered_wait = asyncio.Event()
            trigger_dc = asyncio.Event()

            async def _dep2() -> AsyncIterator[None]:
                ev2.append("dep_enter")
                try:
                    yield
                finally:
                    ev2.append("dep_exit")

            @app2.get("/mid-wait")
            async def _ep_mid(_: None = Depends(_dep2)) -> AsyncIterable[_StreamItem]:
                ev2.append("gen_start")
                try:
                    yield _StreamItem(itemId=1)
                    entered_wait.set()
                    if sleeper == "asyncio":
                        await asyncio.sleep(10.0)
                    else:
                        await anyio.sleep(10.0)
                    yield _StreamItem(itemId=2)
                finally:
                    await asyncio.sleep(0)
                    ev2.append("finally_after_asyncio_sleep")
                    await anyio.sleep(0)
                    ev2.append("finally_after_anyio_sleep")

            async def _recv_on_ev() -> MutableMapping[str, Any]:
                await trigger_dc.wait()
                return {"type": "http.disconnect"}

            async def _trigger_task() -> None:
                await entered_wait.wait()
                trigger_dc.set()

            trig = asyncio.create_task(_trigger_task())
            try:
                _, _, body2, _ = await _run_asgi(
                    app2, "/mid-wait", receive_fn=_recv_on_ev
                )
            finally:
                await trig

            assert b'"itemId":1' in body2
            assert b'"itemId":2' not in body2
            assert "finally_after_asyncio_sleep" in ev2
            assert "finally_after_anyio_sleep" in ev2
            assert ev2.index("finally_after_anyio_sleep") < ev2.index("dep_exit")

        for sleeper in ("asyncio", "anyio"):
            await _check_mid_wait(sleeper)

        # 1c. Mid-stream disconnect while suspended in send():
        # finally runs in exact same asyncio.Task, contextvars.Context, and can exit
        # an anyio.CancelScope entered inside the generator (PEP-789).
        cvar: contextvars.ContextVar[str] = contextvars.ContextVar(
            "pr58_cv", default="unset"
        )
        ev3: list[str] = []
        app3 = FastAPI()
        send_blocked = asyncio.Event()
        release_dc3 = asyncio.Event()
        yield_task_ref: list[asyncio.Task[Any] | None] = []
        finally_task_ref: list[asyncio.Task[Any] | None] = []

        async def _dep3() -> AsyncIterator[None]:
            try:
                yield
            finally:
                ev3.append("dep3_exit")

        @app3.get("/send-blocked", response_class=StreamingResponse)
        async def _ep_send_blocked(_: None = Depends(_dep3)) -> AsyncIterator[bytes]:
            cvar.set("inside_gen")
            yield_task_ref.append(asyncio.current_task())
            async with AsyncExitStack() as gen_stack:
                gen_stack.callback(ev3.append, "gen_stack_cb")
                try:
                    yield b"chunk0"
                    yield b"chunk1"
                finally:
                    finally_task_ref.append(asyncio.current_task())
                    ev3.append(f"cv={cvar.get()}")
                    ev3.append("gen3_finally")

        async def _recv3() -> MutableMapping[str, Any]:
            await release_dc3.wait()
            return {"type": "http.disconnect"}

        async def _hook3(msg: MutableMapping[str, Any], _n: int) -> None:
            if msg["type"] == "http.response.body" and msg.get("body") == b"chunk0":
                send_blocked.set()
                await asyncio.sleep(10.0)

        async def _dc3() -> None:
            await send_blocked.wait()
            release_dc3.set()

        t3 = asyncio.create_task(_dc3())
        try:
            await _run_asgi(app3, "/send-blocked", receive_fn=_recv3, send_hook=_hook3)
        finally:
            await t3

        assert len(yield_task_ref) == 1 and len(finally_task_ref) == 1
        assert yield_task_ref[0] is finally_task_ref[0]
        assert "cv=inside_gen" in ev3
        assert "gen_stack_cb" in ev3
        assert (
            ev3.index("gen3_finally")
            < ev3.index("gen_stack_cb")
            < ev3.index("dep3_exit")
        )

        # 1d. Issue #14680 fast non-suspending async generator stops promptly on disconnect
        produced = 0
        gen4_closed = False
        app4 = FastAPI()
        dc4 = asyncio.Event()

        @app4.get("/fast-nosuspend")
        async def _ep_fast_nosuspend() -> AsyncIterable[_StreamItem]:
            nonlocal produced, gen4_closed
            try:
                for i in range(5000):
                    produced += 1
                    yield _StreamItem(itemId=i)
            finally:
                gen4_closed = True

        body_msgs = 0

        def _hook4(msg: MutableMapping[str, Any], _n: int) -> None:
            nonlocal body_msgs
            if msg["type"] == "http.response.body" and msg.get("body"):
                body_msgs += 1
                if body_msgs == 3:
                    dc4.set()

        async def _recv4() -> MutableMapping[str, Any]:
            await dc4.wait()
            return {"type": "http.disconnect"}

        await _run_asgi(app4, "/fast-nosuspend", receive_fn=_recv4, send_hook=_hook4)
        assert gen4_closed is True
        assert 3 <= produced < 50

        # 1e. Generator suppressing CancelledError & trying to yield after disconnect
        app5 = FastAPI()
        gen5_closed = False
        dc5 = asyncio.Event()
        entered_wait5 = asyncio.Event()

        @app5.get("/suppress-cancel", response_class=StreamingResponse)
        async def _ep_suppress_cancel() -> AsyncIterator[bytes]:
            nonlocal gen5_closed
            try:
                yield b"before"
                entered_wait5.set()
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    yield b"SHOULD_NOT_BE_SENT"
            finally:
                gen5_closed = True

        async def _recv5() -> MutableMapping[str, Any]:
            await dc5.wait()
            return {"type": "http.disconnect"}

        async def _trig5() -> None:
            await entered_wait5.wait()
            dc5.set()

        t5 = asyncio.create_task(_trig5())
        try:
            _, _, body5, _ = await _run_asgi(
                app5, "/suppress-cancel", receive_fn=_recv5
            )
        finally:
            await t5
        assert b"before" in body5
        assert b"SHOULD_NOT_BE_SENT" not in body5
        assert gen5_closed is True

        # 1f. Raw external asyncio.Task.cancel() on host_task
        ev6: list[str] = []
        app6 = FastAPI()
        started6 = asyncio.Event()

        async def _dep6() -> AsyncIterator[None]:
            try:
                yield
            finally:
                ev6.append("dep6_exit")

        @app6.get("/raw-cancel", response_class=StreamingResponse)
        async def _ep_raw_cancel(_: None = Depends(_dep6)) -> AsyncIterator[bytes]:
            try:
                yield b"first"
                started6.set()
                await asyncio.sleep(10.0)
            finally:
                ev6.append("gen6_exit")

        host_task = asyncio.create_task(_run_asgi(app6, "/raw-cancel"))
        await started6.wait()
        host_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await host_task
        assert ev6 == ["gen6_exit", "dep6_exit"]

        # 1g. Generator exception + finally exception chaining + dep athrow observation
        ev7: list[str] = []
        seen_dep_exc: list[BaseException] = []
        app7 = FastAPI()

        async def _dep7() -> AsyncIterator[None]:
            try:
                yield
            except BaseException as exc:
                seen_dep_exc.append(exc)
                ev7.append(f"dep_caught:{type(exc).__name__}")
                raise
            finally:
                ev7.append("dep7_exit")

        @app7.get("/err-chain", response_class=StreamingResponse)
        async def _ep_err_chain(_: None = Depends(_dep7)) -> AsyncIterator[bytes]:
            try:
                yield b"ok"
                raise ValueError("gen_boom")
            finally:
                ev7.append("gen7_finally")
                raise KeyError("cleanup_boom")

        with pytest.raises(KeyError, match="cleanup_boom") as exc_info7:
            await _run_asgi(app7, "/err-chain")
        assert isinstance(exc_info7.value.__context__, ValueError)
        assert ev7[0] == "gen7_finally"
        assert "dep_caught:KeyError" in ev7
        assert seen_dep_exc and isinstance(seen_dep_exc[0], KeyError)

        # 1h. Custom AsyncIterator (aiter is not gen) & custom __await__ plain Iterator
        closed_custom: list[str] = []

        class _NoSendIter:
            def __init__(self, val: bytes | None) -> None:
                self._val = val

            def __iter__(self) -> "_NoSendIter":
                return self

            def __next__(self) -> Any:
                if self._val is None:
                    raise StopAsyncIteration
                raise StopIteration(self._val)

        class _PlainIterAwaitable:
            def __init__(self, val: bytes | None) -> None:
                self._val = val

            def __await__(self) -> Any:
                return _NoSendIter(self._val)

        class _InnerAsyncIter:
            def __init__(self) -> None:
                self._n = 0

            def __aiter__(self) -> "_InnerAsyncIter":
                return self

            def __anext__(self) -> Any:
                if self._n >= 2:
                    return _PlainIterAwaitable(None)
                self._n += 1
                return _PlainIterAwaitable(f"c{self._n}".encode())

            async def aclose(self) -> None:
                closed_custom.append("aiter_closed")

        class _OuterAsyncIterable:
            def __aiter__(self) -> _InnerAsyncIter:
                return _InnerAsyncIter()

            async def aclose(self) -> None:
                closed_custom.append("gen_closed")

        app8 = FastAPI()

        @app8.get("/custom-aiter", response_class=StreamingResponse)
        async def _ep_custom_aiter() -> AsyncIterator[bytes]:
            async for chunk in _OuterAsyncIterable():
                yield chunk

        # Also test direct _create_async_stream_content on _OuterAsyncIterable
        st8, _, b8, _ = await _run_asgi(app8, "/custom-aiter")
        assert st8 == 200 and b8 == b"c1c2"

        app8b = FastAPI()

        @app8b.get("/direct-custom")
        async def _ep_direct_custom() -> StreamingResponse:
            async with AsyncExitStack() as _:
                pass
            return StreamingResponse(_OuterAsyncIterable())

        st8b, _, b8b, _ = await _run_asgi(app8b, "/direct-custom")
        assert st8b == 200 and b8b == b"c1c2"

        # Exercise _create_async_stream_content directly with an outer iterable != aiter
        closed_custom.clear()
        async with AsyncExitStack() as stk:
            content = routing_mod._create_async_stream_content(
                _OuterAsyncIterable(), stk
            )
            resp8c = StreamingResponse(content)
            sent8c: list[MutableMapping[str, Any]] = []

            async def _s8c(m: MutableMapping[str, Any]) -> None:
                sent8c.append(m)

            async def _r8c() -> MutableMapping[str, Any]:
                await asyncio.Event().wait()
                return {"type": "http.disconnect"}

            scope8c: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/x",
                "query_string": b"",
                "headers": [],
            }
            await resp8c(scope8c, _r8c, _s8c)
        assert "aiter_closed" in closed_custom and "gen_closed" in closed_custom

    asyncio.run(_scenario())


def test_pr58_fused_streaming_lifecycle_headers_and_di_locks() -> None:
    """Lock function-vs-request yield dep lifecycle, exact headers across JSONL/SSE/raw,
    Response DI, BackgroundTasks, and stream_item_field options."""

    async def _scenario() -> None:
        # 2a. function-scoped yield dep exits BEFORE http.response.start;
        # raising HTTPException(409) in function-scoped teardown returns 409 cleanly.
        async def _check_lifecycle(kind: str) -> None:
            order: list[str] = []
            app = FastAPI()

            async def _fn_dep() -> AsyncIterator[str]:
                order.append("fn_enter")
                try:
                    yield "fn"
                finally:
                    order.append("fn_exit")

            async def _req_dep(
                response: Response, bg: BackgroundTasks
            ) -> AsyncIterator[str]:
                order.append("req_enter")
                response.headers["X-Dep"] = "1"
                bg.add_task(order.append, "bg_ran")
                try:
                    yield "req"
                finally:
                    order.append("req_exit")

            if kind == "jsonl_async":

                @app.get("/s")
                async def _ep_ja(
                    _f: str = Depends(_fn_dep, scope="function"),
                    _r: str = Depends(_req_dep, scope="request"),
                ) -> AsyncIterable[_StreamItem]:
                    try:
                        yield _StreamItem(itemId=10, note="hi")
                    finally:
                        order.append("gen_exit")

            elif kind == "jsonl_sync":

                @app.get("/s")
                def _ep_js(
                    _f: str = Depends(_fn_dep, scope="function"),
                    _r: str = Depends(_req_dep, scope="request"),
                ) -> Iterator[_StreamItem]:
                    try:
                        yield _StreamItem(itemId=10, note="hi")
                    finally:
                        order.append("gen_exit")

            elif kind == "raw_async":

                @app.get("/s", response_class=StreamingResponse, status_code=201)
                async def _ep_ra(
                    _f: str = Depends(_fn_dep, scope="function"),
                    _r: str = Depends(_req_dep, scope="request"),
                ) -> AsyncIterator[bytes]:
                    try:
                        yield b"raw-payload"
                    finally:
                        order.append("gen_exit")

            else:

                @app.get("/s", response_class=EventSourceResponse)
                async def _ep_sse(
                    _f: str = Depends(_fn_dep, scope="function"),
                    _r: str = Depends(_req_dep, scope="request"),
                ) -> AsyncIterable[_StreamItem]:
                    try:
                        yield _StreamItem(itemId=10, note="hi")
                    finally:
                        order.append("gen_exit")

            def _record_start(msg: MutableMapping[str, Any], _n: int) -> None:
                if msg["type"] == "http.response.start":
                    order.append("http_start")
                elif msg["type"] == "http.response.body" and not msg.get(
                    "more_body", False
                ):
                    order.append("http_eof")

            st, hdrs, body, _ = await _run_asgi(app, "/s", send_hook=_record_start)
            if kind == "raw_async":
                assert st == 201
                assert hdrs == [(b"x-dep", b"1")]
                assert body == b"raw-payload"
            elif kind in ("jsonl_async", "jsonl_sync"):
                assert st == 200
                assert hdrs == [
                    (b"content-type", b"application/jsonl"),
                    (b"x-dep", b"1"),
                ]
                assert body == b'{"itemId":10,"note":"hi"}\n'
            else:
                assert st == 200
                assert hdrs == [
                    (b"content-type", b"text/event-stream; charset=utf-8"),
                    (b"cache-control", b"no-cache"),
                    (b"x-accel-buffering", b"no"),
                    (b"x-dep", b"1"),
                ]
                assert body == b'data: {"itemId":10,"note":"hi"}\n\n'

            assert order.index("fn_exit") < order.index("http_start")
            assert order.index("http_eof") < order.index("bg_ran")
            assert order.index("bg_ran") < order.index("req_exit")
            assert order.index("gen_exit") < order.index("req_exit")

        for kind in ("jsonl_async", "jsonl_sync", "raw_async", "sse_async"):
            await _check_lifecycle(kind)

        # 2b. HTTPException(409) in function-scoped teardown -> 409 cleanly
        app_fn_err = FastAPI()

        async def _fn_dep_409() -> AsyncIterator[str]:
            try:
                yield "x"
            finally:
                raise HTTPException(status_code=409, detail="fn_conflict")

        @app_fn_err.get("/fn-409")
        async def _ep_fn409(
            _: str = Depends(_fn_dep_409, scope="function"),
        ) -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=1)

        st409, _, b409, _ = await _run_asgi(app_fn_err, "/fn-409")
        assert st409 == 409 and b"fn_conflict" in b409

        # 2c. HTTPException in request-scoped teardown after stream started -> RuntimeError, 1 start
        app_req_err = FastAPI()

        async def _req_dep_err() -> AsyncIterator[str]:
            try:
                yield "x"
            finally:
                raise HTTPException(status_code=503, detail="too_late")

        @app_req_err.get("/req-err")
        async def _ep_req_err(
            _: str = Depends(_req_dep_err, scope="request"),
        ) -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=1)

        sent_req_err: list[MutableMapping[str, Any]] = []

        def _cap_req_err(m: MutableMapping[str, Any], _n: int) -> None:
            sent_req_err.append(m)

        with pytest.raises(RuntimeError, match="response already started"):
            await _run_asgi(app_req_err, "/req-err", send_hook=_cap_req_err)
        starts = [m for m in sent_req_err if m["type"] == "http.response.start"]
        assert len(starts) == 1

        # 2d. stream_item_field options (exclude_none=True, by_alias=False) & Request param & validation error
        app_opts = FastAPI()

        @app_opts.get(
            "/opts",
            response_model_exclude_none=True,
            response_model_by_alias=False,
        )
        async def _ep_opts(request: Request) -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=42, note=None)
            yield _StreamItem(itemId=43, note=request.url.path)

        st_o, _, b_o, _ = await _run_asgi(app_opts, "/opts")
        assert st_o == 200
        assert b_o == b'{"item_id":42}\n{"item_id":43,"note":"/opts"}\n'

        # Validation error on invalid streamed item
        app_val = FastAPI()

        async def _bad_gen() -> AsyncIterable[_StreamItem]:
            bad_val: Any = {"itemId": "not_an_int"}
            yield bad_val

        app_val.add_api_route("/bad-item", _bad_gen, methods=["GET"])
        with pytest.raises(ResponseValidationError) as rve_info:
            await _run_asgi(app_val, "/bad-item")
        assert rve_info.value.errors()[0]["loc"][0] == "response"

    asyncio.run(_scenario())


def test_pr58_streaming_monkeypatch_subclass_trio_and_asgi24_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock monkeypatch parity, custom subclasses, ASGI 2.4 OSError->ClientDisconnect,
    Trio backend, nested CancelScope, and middleware body_iterator inspection."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.get("/jsonl")
        async def _ep_jsonl() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=1)
            yield _StreamItem(itemId=2)

        @app.get("/jsonl-sync")
        def _ep_jsonl_sync() -> Iterator[_StreamItem]:
            yield _StreamItem(itemId=3)

        @app.get("/raw", response_class=StreamingResponse)
        async def _ep_raw() -> AsyncIterator[bytes]:
            yield b"ab"

        @app.get("/sse", response_class=EventSourceResponse)
        async def _ep_sse() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=4)

        # Warm all 4 routes
        for p in ("/jsonl", "/jsonl-sync", "/raw", "/sse"):
            assert (await _run_asgi(app, p))[0] == 200

        # 3a. Monkeypatching StreamingResponse.__init__ / __call__ / stream_response / listen_for_disconnect
        init_hits = 0
        orig_sr_init = StreamingResponse.__init__

        def _spy_sr_init(self: StreamingResponse, *a: Any, **kw: Any) -> None:
            nonlocal init_hits
            init_hits += 1
            orig_sr_init(self, *a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(StreamingResponse, "__init__", _spy_sr_init)
            for p in ("/jsonl", "/jsonl-sync", "/raw", "/sse"):
                assert (await _run_asgi(app, p))[0] == 200
        assert init_hits == 4

        call_hits = 0
        orig_sr_call = StreamingResponse.__call__

        async def _spy_sr_call(
            self: StreamingResponse, scope: Any, receive: Any, send: Any
        ) -> None:
            nonlocal call_hits
            call_hits += 1
            await orig_sr_call(self, scope, receive, send)

        with monkeypatch.context() as mp:
            mp.setattr(StreamingResponse, "__call__", _spy_sr_call)
            for p in ("/jsonl", "/jsonl-sync", "/raw", "/sse"):
                assert (await _run_asgi(app, p))[0] == 200
        assert call_hits == 4

        # 3b. Monkeypatching TypeAdapter.dump_json mid-stream
        dump_calls = 0
        orig_dump_json = TypeAdapter.dump_json

        def _spy_dump_json(self: TypeAdapter[Any], *a: Any, **kw: Any) -> bytes:
            nonlocal dump_calls
            dump_calls += 1
            return orig_dump_json(self, *a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "dump_json", _spy_dump_json)
            st_dj, _, b_dj, _ = await _run_asgi(app, "/jsonl")
        assert st_dj == 200 and b'"itemId":1' in b_dj and b'"itemId":2' in b_dj
        assert dump_calls == 2

        val_calls = 0
        orig_mf_val = ModelField.validate

        def _spy_mf_val(self: ModelField, *a: Any, **kw: Any) -> Any:
            nonlocal val_calls
            val_calls += 1
            return orig_mf_val(self, *a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(ModelField, "validate", _spy_mf_val)
            assert (await _run_asgi(app, "/jsonl"))[0] == 200
        assert val_calls == 2

        # 3c. Custom StreamingResponse subclass
        class _CustomStream(StreamingResponse):
            media_type = "application/octet-stream"

        app_sub = FastAPI()

        @app_sub.get("/sub-raw", response_class=_CustomStream)
        async def _ep_sub_raw() -> AsyncIterator[bytes]:
            yield b"hello"

        st_sub, h_sub, b_sub, _ = await _run_asgi(app_sub, "/sub-raw")
        assert st_sub == 200 and b_sub == b"hello"
        assert (b"content-type", b"application/octet-stream") in h_sub

        # 3d. ASGI 2.4 path: OSError in send -> closes generator and raises ClientDisconnect(__context__=os_err)
        gen_24_closed = False
        app24 = FastAPI()

        @app24.get("/asgi24")
        async def _ep_24() -> AsyncIterable[_StreamItem]:
            nonlocal gen_24_closed
            try:
                yield _StreamItem(itemId=1)
                yield _StreamItem(itemId=2)
            finally:
                gen_24_closed = True

        boom_os = BrokenPipeError("peer reset")

        def _fail_on_body(msg: MutableMapping[str, Any], _n: int) -> None:
            if msg["type"] == "http.response.body":
                raise boom_os

        with pytest.raises(ClientDisconnect) as cd_info:
            await _run_asgi(
                app24, "/asgi24", send_hook=_fail_on_body, spec_version="2.4"
            )
        assert cd_info.value.__context__ is boom_os
        assert gen_24_closed is True

        # 3e. Nested anyio.CancelScope on asyncio falls back cleanly
        gen_nested_closed = False
        app_nest = FastAPI()

        @app_nest.get("/nested-cs")
        async def _ep_nest() -> AsyncIterable[_StreamItem]:
            nonlocal gen_nested_closed
            try:
                yield _StreamItem(itemId=7)
            finally:
                gen_nested_closed = True

        with anyio.CancelScope():
            st_n, _, b_n, _ = await _run_asgi(app_nest, "/nested-cs")
        assert st_n == 200 and b_n == b'{"itemId":7,"note":null}\n'
        assert gen_nested_closed is True

        # 3f. Custom ASGI middleware inspecting StreamingResponse via standard path
        app_mw = FastAPI()
        mw_ran = 0

        @app_mw.middleware("http")
        async def _inspect_mw(request: Request, call_next: Any) -> Response:
            nonlocal mw_ran
            mw_ran += 1
            return await call_next(request)

        @app_mw.get("/mw-jsonl")
        async def _ep_mw_jsonl() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=99)

        st_mw, _, b_mw, _ = await _run_asgi(app_mw, "/mw-jsonl")
        assert st_mw == 200 and b_mw == b'{"itemId":99,"note":null}\n'
        assert mw_ran == 1

    asyncio.run(_scenario())

    # 3g. Trio backend parity across all 4 streaming routes
    async def _trio_scenario() -> None:
        app_t = FastAPI()
        closed_t: list[str] = []

        @app_t.get("/t-jsonl")
        async def _t_ja() -> AsyncIterable[_StreamItem]:
            try:
                yield _StreamItem(itemId=1)
                yield _StreamItem(itemId=2)
            finally:
                closed_t.append("ja")

        @app_t.get("/t-jsonl-sync")
        def _t_js() -> Iterator[_StreamItem]:
            try:
                yield _StreamItem(itemId=3)
            finally:
                closed_t.append("js")

        @app_t.get("/t-raw", response_class=StreamingResponse)
        async def _t_raw() -> AsyncIterator[bytes]:
            try:
                yield b"trio"
            finally:
                closed_t.append("raw")

        @app_t.get("/t-sse", response_class=EventSourceResponse)
        async def _t_sse() -> AsyncIterable[_StreamItem]:
            try:
                yield _StreamItem(itemId=4)
            finally:
                closed_t.append("sse")

        for path, expect in [
            ("/t-jsonl", b'{"itemId":1,"note":null}\n{"itemId":2,"note":null}\n'),
            ("/t-jsonl-sync", b'{"itemId":3,"note":null}\n'),
            ("/t-raw", b"trio"),
            ("/t-sse", b'data: {"itemId":4,"note":null}\n\n'),
        ]:
            sent_t: list[MutableMapping[str, Any]] = []
            dc_t = anyio.Event()

            async def _recv_t(ev: anyio.Event = dc_t) -> MutableMapping[str, Any]:
                await ev.wait()
                return {"type": "http.disconnect"}

            async def _send_t(
                m: MutableMapping[str, Any],
                out: list[MutableMapping[str, Any]] = sent_t,
            ) -> None:
                out.append(m)

            scope_t: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": path,
                "raw_path": path.encode("ascii"),
                "query_string": b"",
                "headers": [],
            }
            await app_t(scope_t, _recv_t, _send_t)
            body_t = b"".join(
                m.get("body", b"") for m in sent_t if m["type"] == "http.response.body"
            )
            assert body_t == expect
        assert closed_t == ["ja", "js", "raw", "sse"]

    anyio.run(_trio_scenario, backend="trio")


def test_pr58_sync_bridge_concurrent_isolation_and_zero_leak_locks() -> None:
    """Lock _SyncStreamAsyncBridge chunk-1 no-prefetch & raw Task.cancel() handoff,
    40-way concurrent mixed streaming isolation, and zero-leak GC of dynamic apps."""

    async def _scenario() -> None:
        # 4a. Sync JSONL: chunk-1 no-prefetch on disconnect immediately after chunk 0
        produced_sync = 0
        closed_sync = False
        dc_sync = asyncio.Event()
        app_s = FastAPI()

        @app_s.get("/sync-noprefetch")
        def _ep_sync_np() -> Iterator[_StreamItem]:
            nonlocal produced_sync, closed_sync
            try:
                for i in range(100):
                    produced_sync += 1
                    yield _StreamItem(itemId=i)
            finally:
                closed_sync = True

        def _dc_after_chunk0(msg: MutableMapping[str, Any], _n: int) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                dc_sync.set()

        async def _recv_s() -> MutableMapping[str, Any]:
            await dc_sync.wait()
            return {"type": "http.disconnect"}

        await _run_asgi(
            app_s, "/sync-noprefetch", receive_fn=_recv_s, send_hook=_dc_after_chunk0
        )
        assert closed_sync is True
        assert produced_sync == 1

        # 4b. Sync JSONL: steady-state 40-chunk delivery + backpressure
        app_s2 = FastAPI()

        @app_s2.get("/sync-40")
        def _ep_sync_40() -> Iterator[_StreamItem]:
            for i in range(40):
                yield _StreamItem(itemId=i)

        st_s2, _, b_s2, _ = await _run_asgi(app_s2, "/sync-40")
        assert st_s2 == 200
        lines_s2 = b_s2.splitlines()
        assert len(lines_s2) == 40
        assert lines_s2[0] == b'{"itemId":0,"note":null}'
        assert lines_s2[-1] == b'{"itemId":39,"note":null}'

        # 4c. 40-way concurrent mixed streaming + JSON stress with zero leaks
        open_gens = 0
        open_deps = 0
        app_c = FastAPI()
        sub_c = APIRouter(prefix="/v1")

        async def _tracked_dep() -> AsyncIterator[int]:
            nonlocal open_deps
            open_deps += 1
            try:
                yield 1
            finally:
                open_deps -= 1

        @sub_c.get("/ja/{tag}")
        async def _c_ja(
            tag: str, _d: int = Depends(_tracked_dep)
        ) -> AsyncIterable[_StreamItem]:
            nonlocal open_gens
            open_gens += 1
            try:
                for i in range(5):
                    yield _StreamItem(itemId=i, note=tag)
            finally:
                open_gens -= 1

        @sub_c.get("/js/{tag}")
        def _c_js(tag: str, _d: int = Depends(_tracked_dep)) -> Iterator[_StreamItem]:
            nonlocal open_gens
            open_gens += 1
            try:
                for i in range(5):
                    yield _StreamItem(itemId=i, note=tag)
            finally:
                open_gens -= 1

        @sub_c.get("/raw/{tag}", response_class=StreamingResponse)
        async def _c_raw(
            tag: str, _d: int = Depends(_tracked_dep)
        ) -> AsyncIterator[bytes]:
            nonlocal open_gens
            open_gens += 1
            try:
                for i in range(5):
                    yield f"{tag}:{i};".encode()
            finally:
                open_gens -= 1

        @sub_c.get("/sse/{tag}", response_class=EventSourceResponse)
        async def _c_sse(
            tag: str, _d: int = Depends(_tracked_dep)
        ) -> AsyncIterable[_StreamItem]:
            nonlocal open_gens
            open_gens += 1
            try:
                for i in range(5):
                    yield _StreamItem(itemId=i, note=tag)
            finally:
                open_gens -= 1

        @sub_c.get("/json/{tag}")
        async def _c_json(tag: str, _d: int = Depends(_tracked_dep)) -> dict[str, str]:
            return {"tag": tag}

        app_c.include_router(sub_c)

        async def _hit(idx: int) -> None:
            tag = f"t{idx}"
            kind = idx % 5
            if kind == 0:
                st, _, b, _ = await _run_asgi(app_c, f"/v1/ja/{tag}")
                assert st == 200 and b.count(tag.encode()) == 5
            elif kind == 1:
                st, _, b, _ = await _run_asgi(app_c, f"/v1/js/{tag}")
                assert st == 200 and b.count(tag.encode()) == 5
            elif kind == 2:
                st, _, b, _ = await _run_asgi(app_c, f"/v1/raw/{tag}")
                assert (
                    st == 200 and b == "".join(f"{tag}:{i};" for i in range(5)).encode()
                )
            elif kind == 3:
                st, _, b, _ = await _run_asgi(app_c, f"/v1/sse/{tag}")
                assert st == 200 and b.count(tag.encode()) == 5
            else:
                st, _, b, _ = await _run_asgi(app_c, f"/v1/json/{tag}")
                assert st == 200 and b == f'{{"tag":"{tag}"}}'.encode()

        await asyncio.gather(*(_hit(i) for i in range(40)))
        assert open_gens == 0
        assert open_deps == 0

    asyncio.run(_scenario())

    # 4d. Zero-leak GC of dynamic FastAPI apps with all 4 streaming route types
    refs: list[weakref.ReferenceType[FastAPI]] = []

    async def _build_and_hit() -> None:
        for _ in range(10):
            dyn_app = FastAPI()
            dyn_sub = APIRouter(prefix="/dyn")

            @dyn_sub.get("/ja")
            async def _d_ja() -> AsyncIterable[_StreamItem]:
                yield _StreamItem(itemId=1)

            @dyn_sub.get("/js")
            def _d_js() -> Iterator[_StreamItem]:
                yield _StreamItem(itemId=2)

            @dyn_sub.get("/raw", response_class=StreamingResponse)
            async def _d_raw() -> AsyncIterator[bytes]:
                yield b"x"

            @dyn_sub.get("/sse", response_class=EventSourceResponse)
            async def _d_sse() -> AsyncIterable[_StreamItem]:
                yield _StreamItem(itemId=3)

            dyn_app.include_router(dyn_sub)
            for p in ("/dyn/ja", "/dyn/js", "/dyn/raw", "/dyn/sse"):
                assert (await _run_asgi(dyn_app, p))[0] == 200
            refs.append(weakref.ref(dyn_app))

    asyncio.run(_build_and_hit())
    gc.collect()
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"Leaked {alive}/10 dynamic streaming FastAPI apps"


def test_pr58_cprofile_eliminates_streaming_fallback_and_runner_task() -> None:
    """Lock PR #58 structural wins via deterministic cProfile call counts:
    - Zero fallback to get_request_handler on all 4 streaming routes.
    - Zero StreamingResponse.__init__ on default ASGI streaming hot paths.
    - Zero _AsyncGeneratorStreamRunner._run / __anext__ (no Task #3, no per-chunk Futures).
    - Restored _DirectAsyncGenBatch._aexit_fast_no_exc on DB-dep jsonl-async & raw-chunks.
    - Exactly 1 AsyncExitStack per request on streaming routes (down from 3).
    """
    import cProfile
    import pstats

    app = FastAPI()

    async def _db_dep() -> AsyncIterator[str]:
        yield "db"

    @app.get("/ja")
    async def _ep_ja(_db: str = Depends(_db_dep)) -> AsyncIterable[_StreamItem]:
        for i in range(6):
            yield _StreamItem(itemId=i)

    @app.get("/raw", response_class=StreamingResponse)
    async def _ep_raw(_db: str = Depends(_db_dep)) -> AsyncIterator[bytes]:
        for i in range(6):
            yield f"c{i}".encode()

    @app.get("/sse", response_class=EventSourceResponse)
    async def _ep_sse(_db: str = Depends(_db_dep)) -> AsyncIterable[_StreamItem]:
        for i in range(4):
            yield _StreamItem(itemId=i)

    @app.get("/js")
    def _ep_js(_db: str = Depends(_db_dep)) -> Iterator[_StreamItem]:
        for i in range(4):
            yield _StreamItem(itemId=i)

    async def _profile_path(path: str, n: int) -> dict[str, int]:
        # Warm compiled plan
        st0, _, _, _ = await _run_asgi(app, path)
        assert st0 == 200
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(n):
            st, _, _, _ = await _run_asgi(app, path)
            assert st == 200
        pr.disable()
        st_obj: Any = pstats.Stats(pr)
        stats: dict[Any, Any] = st_obj.stats
        counts: dict[str, int] = {
            "sr_init": 0,
            "runner_run": 0,
            "runner_anext": 0,
            "fallback_handler": 0,
            "astack_init": 0,
            "batch_fast_exit": 0,
        }
        for (fname, _lineno, funcname), (cc, _nc, _tt, _ct, _callers) in stats.items():
            if funcname == "__init__" and fname.endswith("responses.py"):
                counts["sr_init"] += cc
            elif funcname == "_run" and fname.endswith("routing.py"):
                counts["runner_run"] += cc
            elif funcname == "__anext__" and fname.endswith("routing.py"):
                counts["runner_anext"] += cc
            elif funcname == "_get_fallback_handler" and fname.endswith("routing.py"):
                counts["fallback_handler"] += cc
            elif funcname == "__init__" and fname.endswith("contextlib.py"):
                counts["astack_init"] += cc
            elif funcname == "_aexit_fast_no_exc" and fname.endswith("concurrency.py"):
                counts["batch_fast_exit"] += cc
        return counts

    async def _run_all() -> None:
        c_ja = await _profile_path("/ja", 25)
        assert c_ja["sr_init"] == 0, c_ja
        assert c_ja["runner_run"] == 0, c_ja
        assert c_ja["runner_anext"] == 0, c_ja
        assert c_ja["fallback_handler"] == 0, c_ja
        assert c_ja["astack_init"] == 25, c_ja
        assert c_ja["batch_fast_exit"] == 25, c_ja

        c_raw = await _profile_path("/raw", 25)
        assert c_raw["sr_init"] == 0, c_raw
        assert c_raw["runner_run"] == 0, c_raw
        assert c_raw["runner_anext"] == 0, c_raw
        assert c_raw["fallback_handler"] == 0, c_raw
        assert c_raw["astack_init"] == 25, c_raw
        assert c_raw["batch_fast_exit"] == 25, c_raw

        c_sse = await _profile_path("/sse", 25)
        assert c_sse["sr_init"] == 0, c_sse
        assert c_sse["fallback_handler"] == 0, c_sse
        assert c_sse["astack_init"] == 25, c_sse

        c_js = await _profile_path("/js", 25)
        assert c_js["sr_init"] == 0, c_js
        assert c_js["fallback_handler"] == 0, c_js
        assert c_js["astack_init"] == 25, c_js

    asyncio.run(_run_all())


def test_pr58_gate2_pass1_adversarial_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression tests locking all 7 Gate-2 Pass-1 findings:
    1. Generator/send-originated asyncio.CancelledError on ASGI 2.3 suppresses cleanly
       (matches Starlette / Trio / _run_stream), closing generator & request dep.
    2. Non-suspending plain-iterator awaitable (no .send) still triggers _yield_once()
       on disconnect (Issue #14680).
    3. Custom AsyncIterable whose aiter.__anext__ property raises still sends
       http.response.start and invokes aclose() on both aiter and gen.
    4. Descriptor __await__ (@staticmethod, @classmethod, @property) works cleanly.
    5. Mid-stream stream_item_field._type_adapter mutation & None clearing work cleanly.
    6. Monkeypatching AsyncExitStack.push_async_callback or _AsyncGeneratorStreamRunner.aclose
       is never bypassed by inline_cb_entry pop.
    7. Fallback StreamingResponse preserves media_type ("application/jsonl" / "text/event-stream"),
       uses _DEFAULT_STREAMING_RESPONSE even if global swapped in function_stack teardown,
       and re-checks charset.
    """

    async def _scenario() -> None:
        # --- Finding 1: Generator awaiting a pre-cancelled Future on ASGI 2.3 ---
        async def _run_cancel_inner_mode(mode: str) -> None:
            ev1: list[str] = []
            app1 = FastAPI()

            async def _dep1() -> AsyncIterator[None]:
                try:
                    yield
                finally:
                    ev1.append("dep1_exit")

            if mode == "jsonl":

                @app1.get("/cancel-inner")
                async def _ep_c1(
                    _: None = Depends(_dep1),
                ) -> AsyncIterable[_StreamItem]:
                    try:
                        yield _StreamItem(itemId=1)
                        fut: asyncio.Future[None] = (
                            asyncio.get_running_loop().create_future()
                        )
                        fut.cancel()
                        await fut
                    finally:
                        ev1.append("gen1_exit")

            else:

                @app1.get("/cancel-inner", response_class=StreamingResponse)
                async def _ep_c1_raw(
                    _: None = Depends(_dep1),
                ) -> AsyncIterator[bytes]:
                    try:
                        yield b"chunk1"
                        fut: asyncio.Future[None] = (
                            asyncio.get_running_loop().create_future()
                        )
                        fut.cancel()
                        await fut
                    finally:
                        ev1.append("gen1_exit")

            st1, _, b1, _ = await _run_asgi(app1, "/cancel-inner")
            assert st1 == 200
            if mode == "jsonl":
                assert b'"itemId":1' in b1
            else:
                assert b"chunk1" in b1
            assert ev1 == ["gen1_exit", "dep1_exit"]

        for mode in ("jsonl", "raw"):
            await _run_cancel_inner_mode(mode)

        # --- Finding 2: Plain-iterator non-suspending awaitable stops on disconnect ---
        produced2 = 0
        closed2 = False
        dc2 = asyncio.Event()

        class _ImmediateIter:
            def __init__(self, val: bytes | None) -> None:
                self._val = val

            def __iter__(self) -> "_ImmediateIter":
                return self

            def __next__(self) -> Any:
                if self._val is None:
                    raise StopAsyncIteration
                raise StopIteration(self._val)

        class _ImmediateAw:
            def __init__(self, val: bytes | None) -> None:
                self._val = val

            def __await__(self) -> Any:
                return _ImmediateIter(self._val)

        class _FastPlainAsyncIter:
            def __aiter__(self) -> "_FastPlainAsyncIter":
                return self

            def __anext__(self) -> Any:
                nonlocal produced2
                if produced2 >= 5000:
                    return _ImmediateAw(None)
                produced2 += 1
                return _ImmediateAw(f"x{produced2}".encode())

            async def aclose(self) -> None:
                nonlocal closed2
                closed2 = True

        async with AsyncExitStack() as stk2:
            runner2 = routing_mod._create_async_stream_content(
                _FastPlainAsyncIter(), stk2
            )
            chunks_seen2 = 0

            async def _recv2() -> MutableMapping[str, Any]:
                await dc2.wait()
                return {"type": "http.disconnect"}

            async def _send2(msg: MutableMapping[str, Any]) -> None:
                nonlocal chunks_seen2
                if msg["type"] == "http.response.body" and msg.get("body"):
                    chunks_seen2 += 1
                    if chunks_seen2 == 3:
                        dc2.set()

            scope2: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/plain-iter",
                "query_string": b"",
                "headers": [],
            }
            ok2 = await routing_mod._fast_stream_response_http_parts(
                200, [], runner2, "utf-8", None, scope2, _recv2, _send2, [False], stk2
            )
            assert ok2 is True
        assert closed2 is True
        assert 3 <= produced2 < 50

        # --- Finding 3: Raising __anext__ property still sends start & closes aiter/gen ---
        closed3: list[str] = []
        sent3: list[MutableMapping[str, Any]] = []

        class _BadAnextIter:
            @property
            def __anext__(self) -> Any:
                raise RuntimeError("broken anext")

            async def aclose(self) -> None:
                closed3.append("aiter_closed")

        class _BadAnextIterable:
            def __aiter__(self) -> _BadAnextIter:
                return _BadAnextIter()

            async def aclose(self) -> None:
                closed3.append("gen_closed")

        async with AsyncExitStack() as stk3:
            runner3 = routing_mod._create_async_stream_content(
                _BadAnextIterable(), stk3
            )

            async def _recv3() -> MutableMapping[str, Any]:
                await asyncio.Event().wait()
                return {"type": "http.disconnect"}

            async def _send3(msg: MutableMapping[str, Any]) -> None:
                sent3.append(msg)

            scope3: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/bad-anext",
                "query_string": b"",
                "headers": [],
            }
            with pytest.raises(RuntimeError, match="broken anext"):
                await routing_mod._fast_stream_response_http_parts(
                    200,
                    [],
                    runner3,
                    "utf-8",
                    None,
                    scope3,
                    _recv3,
                    _send3,
                    [False],
                    stk3,
                )
        assert any(m["type"] == "http.response.start" for m in sent3)
        assert closed3 == ["aiter_closed", "gen_closed"]

        # --- Finding 4: Descriptor __await__ (@staticmethod, @classmethod, @property) ---
        class _StaticAw:
            @staticmethod
            def __await__() -> Any:
                return _ImmediateIter(b"static")

        class _ClassAw:
            @classmethod
            def __await__(cls) -> Any:
                return _ImmediateIter(b"classmethod")

        class _PropAw:
            @property
            def __await__(self) -> Callable[[], Any]:
                return lambda: _ImmediateIter(b"property")

        for aw, expect in [
            (_StaticAw(), b"static"),
            (_ClassAw(), b"classmethod"),
            (_PropAw(), b"property"),
        ]:
            sbox = [False]
            res_aw = await routing_mod._await_track_suspend(aw, sbox)
            assert res_aw == expect and sbox[0] is False

        # --- Finding 5: Mid-stream stream_item_field._type_adapter mutation ---
        class _ItemV2(BaseModel):
            item_id: int = Field(serialization_alias="itemId")
            extra_tag: str = "v2"

        app5 = FastAPI()
        ta_v2: TypeAdapter[Any] = TypeAdapter(_ItemV2)

        @app5.get("/mutate-ta")
        async def _ep_mut_ta() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=1)
            route5 = next(
                r
                for r in app5.routes
                if isinstance(r, routing_mod.APIRoute) and r.path == "/mutate-ta"
            )
            assert route5.stream_item_field is not None
            route5.stream_item_field._type_adapter = ta_v2
            yield _StreamItem(itemId=2)

        st5, _, b5, _ = await _run_asgi(app5, "/mutate-ta")
        assert st5 == 200
        lines5 = b5.splitlines()
        assert lines5[0] == b'{"itemId":1,"note":null}'
        assert lines5[1] == b'{"itemId":2,"extra_tag":"v2"}'

        # --- Finding 6: Patched push_async_callback & runner.aclose never bypassed ---
        app6 = FastAPI()

        @app6.get("/ja6")
        async def _ep_ja6() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=6)

        @app6.get("/raw6", response_class=StreamingResponse)
        async def _ep_raw6() -> AsyncIterator[bytes]:
            yield b"r6"

        # Warm both
        assert (await _run_asgi(app6, "/ja6"))[0] == 200
        assert (await _run_asgi(app6, "/raw6"))[0] == 200

        push_teardowns: list[str] = []
        orig_push_async_cb = AsyncExitStack.push_async_callback

        def _spy_push_async_cb(
            self: AsyncExitStack, callback: Any, /, *args: Any, **kwds: Any
        ) -> Any:
            async def _wrapped() -> Any:
                push_teardowns.append("ran")
                return await callback(*args, **kwds)

            return orig_push_async_cb(self, _wrapped)

        with monkeypatch.context() as mp:
            mp.setattr(AsyncExitStack, "push_async_callback", _spy_push_async_cb)
            assert (await _run_asgi(app6, "/ja6"))[0] == 200
            assert (await _run_asgi(app6, "/raw6"))[0] == 200
        assert len(push_teardowns) == 2

        aclose_hits = 0
        orig_runner_aclose = routing_mod._AsyncGeneratorStreamRunner.aclose

        async def _spy_runner_aclose(
            self: routing_mod._AsyncGeneratorStreamRunner,
        ) -> None:
            nonlocal aclose_hits
            aclose_hits += 1
            await orig_runner_aclose(self)

        with monkeypatch.context() as mp:
            mp.setattr(
                routing_mod._AsyncGeneratorStreamRunner, "aclose", _spy_runner_aclose
            )
            assert (await _run_asgi(app6, "/ja6"))[0] == 200
            assert (await _run_asgi(app6, "/raw6"))[0] == 200
        assert aclose_hits == 2

        # --- Finding 7: Fallback StreamingResponse preserves media_type & resists teardown swap ---
        app7 = FastAPI()

        @app7.get("/fb-jsonl")
        async def _ep_fb_jsonl() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=7)

        @app7.get("/fb-sse", response_class=EventSourceResponse)
        async def _ep_fb_sse() -> AsyncIterable[_StreamItem]:
            yield _StreamItem(itemId=8)

        seen_media_types: list[str | None] = []
        orig_sr_call7 = StreamingResponse.__call__

        async def _spy_sr_call7(
            self: StreamingResponse, scope: Any, receive: Any, send: Any
        ) -> None:
            seen_media_types.append(self.media_type)
            await orig_sr_call7(self, scope, receive, send)

        # Warm first
        assert (await _run_asgi(app7, "/fb-jsonl"))[0] == 200
        assert (await _run_asgi(app7, "/fb-sse"))[0] == 200

        with monkeypatch.context() as mp:
            mp.setattr(StreamingResponse, "__call__", _spy_sr_call7)
            with anyio.CancelScope():
                assert (await _run_asgi(app7, "/fb-jsonl"))[0] == 200
                assert (await _run_asgi(app7, "/fb-sse"))[0] == 200
        assert seen_media_types == ["application/jsonl", "text/event-stream"]

        # Swapping routing_mod.StreamingResponse during function-dep teardown must NOT
        # instantiate the newly swapped class after function_stack exit.
        swapped_sr_inits = 0

        class _SwappedSR(StreamingResponse):
            def __init__(self, *a: Any, **kw: Any) -> None:
                nonlocal swapped_sr_inits
                swapped_sr_inits += 1
                super().__init__(*a, **kw)

        app7b = FastAPI()

        with monkeypatch.context() as mp_swap:

            async def _fn_swap_dep() -> AsyncIterator[None]:
                try:
                    yield
                finally:
                    mp_swap.setattr(routing_mod, "StreamingResponse", _SwappedSR)

            @app7b.get("/fn-swap")
            async def _ep_fn_swap(
                _: None = Depends(_fn_swap_dep, scope="function"),
            ) -> AsyncIterable[_StreamItem]:
                yield _StreamItem(itemId=77)

            with anyio.CancelScope():
                st7b, _, b7b, _ = await _run_asgi(app7b, "/fn-swap")
            assert st7b == 200 and b'"itemId":77' in b7b
            assert swapped_sr_inits == 0

    asyncio.run(_scenario())
