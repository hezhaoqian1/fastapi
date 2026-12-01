import asyncio
import cProfile
import gc
import pstats
import warnings
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import anyio
import fastapi.routing as routing_mod
import pytest
import starlette.responses as starlette_responses
from anyio import CancelScope
from fastapi import BackgroundTasks, Depends, FastAPI
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel
from starlette.requests import ClientDisconnect


def _make_scope(path: str, *, spec_version: str = "2.3") -> dict[str, Any]:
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


class _EventModel(BaseModel):
    seq: int
    msg: str


@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
def test_pr55_streaming_normal_completion_background_and_teardown_order(
    spec_version: str,
) -> None:
    events: list[str] = []
    app = FastAPI()

    async def req_dep() -> AsyncGenerator[str, None]:
        events.append("dep:enter")
        try:
            yield "db"
        finally:
            events.append("dep:exit")

    @app.get("/raw-mixed")
    async def raw_mixed(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        bg.add_task(events.append, "bg:ran")

        async def _gen() -> AsyncIterator[bytes | str | memoryview]:
            try:
                yield b"b1-"
                yield "s2-"
                yield memoryview(b"m3")
            finally:
                events.append("raw:closed")

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/jsonl-async")
    async def jsonl_async(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[_EventModel]:
        bg.add_task(events.append, "bg:jsonl-async")
        try:
            for i in range(3):
                yield _EventModel(seq=i, msg=f"m{i}")
        finally:
            events.append("jsonl-async:closed")

    @app.get("/jsonl-sync")
    def jsonl_sync(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        bg.add_task(events.append, "bg:jsonl-sync")
        try:
            for i in range(3):
                yield {"i": i}
        finally:
            events.append("jsonl-sync:closed")

    @app.get("/sse", response_class=EventSourceResponse)
    async def sse_ep(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[_EventModel]:
        bg.add_task(events.append, "bg:sse")
        try:
            for i in range(3):
                yield _EventModel(seq=i, msg=f"s{i}")
        finally:
            events.append("sse:closed")

    async def _run() -> None:
        async def _call(path: str) -> list[dict[str, Any]]:
            sent: list[dict[str, Any]] = []
            done = asyncio.Event()

            async def receive() -> dict[str, Any]:
                await done.wait()
                return {"type": "http.disconnect"}

            async def send(msg: MutableMapping[str, Any]) -> None:
                sent.append(dict(msg))
                if msg["type"] == "http.response.body" and not msg.get(
                    "more_body", False
                ):
                    done.set()

            await app(_make_scope(path, spec_version=spec_version), receive, send)
            return sent

        # 1. Raw mixed bytes / str / memoryview
        events.clear()
        msgs = await _call("/raw-mixed")
        assert msgs[0]["type"] == "http.response.start"
        assert msgs[0]["status"] == 200
        body_msgs = [m for m in msgs if m["type"] == "http.response.body"]
        assert len(body_msgs) == 4
        assert b"".join(bytes(m["body"]) for m in body_msgs) == b"b1-s2-m3"
        assert body_msgs[-1] == {
            "type": "http.response.body",
            "body": b"",
            "more_body": False,
        }
        assert events == ["dep:enter", "raw:closed", "bg:ran", "dep:exit"]

        # 2. Async JSONL
        events.clear()
        msgs = await _call("/jsonl-async")
        body_msgs = [m for m in msgs if m["type"] == "http.response.body"]
        assert len(body_msgs) == 4
        assert events.index("jsonl-async:closed") < events.index("dep:exit")
        assert "bg:jsonl-async" in events

        # 3. Sync JSONL
        events.clear()
        msgs = await _call("/jsonl-sync")
        body_msgs = [m for m in msgs if m["type"] == "http.response.body"]
        assert len(body_msgs) == 4
        assert events.index("jsonl-sync:closed") < events.index("dep:exit")
        assert "bg:jsonl-sync" in events

        # 4. Async SSE
        events.clear()
        msgs = await _call("/sse")
        body_msgs = [m for m in msgs if m["type"] == "http.response.body"]
        assert len(body_msgs) == 4
        assert events.index("sse:closed") < events.index("dep:exit")
        assert "bg:sse" in events

    anyio.run(_run, backend="asyncio")


def test_pr55_streaming_disconnect_pre_start_mid_stream_and_cancel_count_parity() -> (
    None
):
    events: list[str] = []
    app = FastAPI()

    async def req_dep() -> AsyncGenerator[str, None]:
        events.append("dep:enter")
        try:
            yield "db"
        finally:
            events.append("dep:exit")

    @app.get("/pre-start")
    async def pre_start_ep(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        bg.add_task(events.append, "bg:pre-start")

        async def _gen() -> AsyncIterator[bytes]:
            events.append("gen:started")
            yield b"never"

        return StreamingResponse(_gen())

    @app.get("/mid-shield")
    async def mid_shield_ep(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        bg.add_task(events.append, "bg:mid")

        async def _gen() -> AsyncIterator[bytes]:
            try:
                yield b"chunk0"
                await anyio.sleep(10)
            finally:
                with CancelScope(shield=True):
                    await asyncio.sleep(0)
                    events.append("gen:shielded-cleanup")

        return StreamingResponse(_gen())

    @app.get("/sync-mid-disc")
    def sync_mid_disc(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            yield {"c": 0}
            yield {"c": 1}
        finally:
            events.append("sync:closed")

    @app.get("/jsonl-24-err")
    async def jsonl_24_err(
        bg: BackgroundTasks,
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        bg.add_task(events.append, "bg:jsonl-24")
        try:
            yield {"c": 0}
            yield {"c": 1}
        finally:
            events.append("jsonl-24:closed")

    @app.get("/fast-swallow")
    async def fast_swallow_ep() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"hi"

        return StreamingResponse(_gen())

    async def _run() -> None:
        # 1. Pre-start disconnect on ASGI 2.3 (when send suspends on start):
        #    zero body chunks sent, zero gen body executed, bg still runs, no ResourceWarning!
        events.clear()
        sent: list[dict[str, Any]] = []

        async def recv_immediate_disc() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        async def send_cap(msg: MutableMapping[str, Any]) -> None:
            await asyncio.sleep(0)
            sent.append(dict(msg))

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await app(
                _make_scope("/pre-start", spec_version="2.3"),
                recv_immediate_disc,
                send_cap,
            )
            gc.collect()
        assert sent == []
        assert "gen:started" not in events
        assert events == ["dep:enter", "bg:pre-start", "dep:exit"]
        assert not [w for w in caught if issubclass(w.category, ResourceWarning)]

        # 2. Mid-stream disconnect on ASGI 2.3: AnyIO CancelScope(shield=True) runs, bg runs, no CancelledError!
        events.clear()
        sent.clear()
        chunk0_sent = asyncio.Event()

        async def recv_after_c0() -> dict[str, Any]:
            await chunk0_sent.wait()
            return {"type": "http.disconnect"}

        async def send_after_c0(msg: MutableMapping[str, Any]) -> None:
            sent.append(dict(msg))
            if msg["type"] == "http.response.body" and msg.get("body") == b"chunk0":
                chunk0_sent.set()

        await app(
            _make_scope("/mid-shield", spec_version="2.3"), recv_after_c0, send_after_c0
        )
        assert events == ["dep:enter", "gen:shielded-cleanup", "bg:mid", "dep:exit"]

        # 3. Sync JSONL mid-stream disconnect: sync:closed MUST precede dep:exit!
        events.clear()
        c0_sync = asyncio.Event()

        async def recv_sync_disc() -> dict[str, Any]:
            await c0_sync.wait()
            return {"type": "http.disconnect"}

        async def send_sync_disc(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                c0_sync.set()

        await app(
            _make_scope("/sync-mid-disc", spec_version="2.3"),
            recv_sync_disc,
            send_sync_disc,
        )
        assert events == ["dep:enter", "sync:closed", "dep:exit"]

        # 4. ASGI 2.4 OSError raises bare ClientDisconnect, skips bg;
        #    for FastAPI-managed async generator endpoints, generator closes before dep:exit
        events.clear()

        async def recv_unused() -> dict[str, Any]:
            raise AssertionError("ASGI 2.4 must not call receive()")

        async def send_oserror(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                raise OSError("broken pipe")

        with pytest.raises(ClientDisconnect):
            await app(
                _make_scope("/mid-shield", spec_version="2.4"),
                recv_unused,
                send_oserror,
            )
        assert "bg:mid" not in events
        assert events == ["dep:enter", "dep:exit"]

        events.clear()
        with pytest.raises(ClientDisconnect):
            await app(
                _make_scope("/jsonl-24-err", spec_version="2.4"),
                recv_unused,
                send_oserror,
            )
        assert "bg:jsonl-24" not in events
        assert events == ["dep:enter", "jsonl-24:closed", "dep:exit"]

        # 5. Custom receive() that swallows CancelledError must NOT leak host_task.cancelling()
        host = asyncio.current_task()
        assert host is not None
        before_cancelling = host.cancelling()

        async def recv_swallow_cancel() -> dict[str, Any]:
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                return {"type": "http.disconnect"}
            return {"type": "http.disconnect"}

        async def send_noop(msg: MutableMapping[str, Any]) -> None:
            pass

        await app(
            _make_scope("/fast-swallow", spec_version="2.3"),
            recv_swallow_cancel,
            send_noop,
        )
        assert host.cancelling() == before_cancelling

    anyio.run(_run, backend="asyncio")


def test_pr55_streaming_exceptions_base_exception_group_and_response_started() -> None:
    class StreamBoom(RuntimeError):
        pass

    class RecvBoom(RuntimeError):
        pass

    app = FastAPI()

    @app.get("/single-boom")
    async def single_boom() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"ok"
            raise StreamBoom("stream-failed")

        return StreamingResponse(_gen())

    @app.get("/handled-after-start")
    async def handled_after_start() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"ok"
            raise ValueError("handled-boom")

        return StreamingResponse(_gen())

    @app.exception_handler(ValueError)
    async def _handle_ve(request: Any, exc: ValueError) -> Any:
        from fastapi.responses import JSONResponse

        return JSONResponse({"err": str(exc)}, status_code=400)

    @app.get("/dual-boom")
    async def dual_boom() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            try:
                yield b"ok"
                await anyio.sleep(10)
            finally:
                raise StreamBoom("s-boom")

        return StreamingResponse(_gen())

    async def _run() -> None:
        async def send_noop(msg: MutableMapping[str, Any]) -> None:
            pass

        async def recv_wait() -> dict[str, Any]:
            await asyncio.Future()
            return {"type": "http.disconnect"}

        # 1. Single stream error is unwrapped cleanly (not BaseExceptionGroup)
        with pytest.raises(StreamBoom, match="stream-failed"):
            await app(_make_scope("/single-boom"), recv_wait, send_noop)

        # 2. Handled exception after response_started raises RuntimeError
        with pytest.raises(RuntimeError, match="response already started"):
            await app(_make_scope("/handled-after-start"), recv_wait, send_noop)

        # 3. Simultaneous errors from stream and receive raise BaseExceptionGroup
        started = asyncio.Event()

        async def send_mark(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body") == b"ok":
                started.set()

        async def recv_boom() -> dict[str, Any]:
            await started.wait()
            raise RecvBoom("r-boom")

        with pytest.raises(BaseExceptionGroup) as eg_info:
            await app(_make_scope("/dual-boom"), recv_boom, send_mark)
        leaf_types = {type(e) for e in eg_info.value.exceptions}
        assert leaf_types == {StreamBoom, RecvBoom}

    anyio.run(_run, backend="asyncio")


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_pr55_streaming_outer_cancel_deadline_and_trio_parity(backend: str) -> None:
    events: list[str] = []
    seen_deadlines: list[float] = []
    app = FastAPI()

    async def req_dep() -> AsyncGenerator[str, None]:
        events.append("dep:enter")
        try:
            yield "db"
        finally:
            events.append("dep:exit")

    @app.get("/deadline")
    async def deadline_ep(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            seen_deadlines.append(anyio.current_effective_deadline())
            yield b"ok"

        return StreamingResponse(_gen())

    @app.get("/cancel-outer")
    async def cancel_outer_ep(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            try:
                yield b"first"
                await anyio.sleep(10)
            finally:
                with CancelScope(shield=True):
                    await anyio.sleep(0)
                    events.append("gen:closed")

        return StreamingResponse(_gen())

    @app.get("/sse-trio", response_class=EventSourceResponse)
    async def sse_trio(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        try:
            yield {"n": 1}
            yield {"n": 2}
        finally:
            events.append("sse:closed")

    async def _run() -> None:
        # 1. Outer finite deadline is visible inside streaming generator
        seen_deadlines.clear()
        done = anyio.Event()

        async def recv_wait() -> dict[str, Any]:
            await done.wait()
            return {"type": "http.disconnect"}

        async def send_done(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and not msg.get("more_body", False):
                done.set()

        with anyio.move_on_after(30.0) as scope_dl:
            expected_dl = scope_dl.deadline
            await app(_make_scope("/deadline"), recv_wait, send_done)
        assert seen_deadlines == [expected_dl]

        # 2. Outer CancelScope cancels streaming cleanly, gen:closed before dep:exit
        events.clear()
        with CancelScope() as outer:

            async def recv_forever() -> dict[str, Any]:
                await anyio.sleep(10)
                return {"type": "http.disconnect"}

            async def send_cancel(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.body" and msg.get("body") == b"first":
                    outer.cancel()

            await app(_make_scope("/cancel-outer"), recv_forever, send_cancel)
        assert outer.cancelled_caught is True
        assert events == ["dep:enter", "gen:closed", "dep:exit"]

        # 3. SSE works identically on both asyncio and trio
        events.clear()
        sse_done = anyio.Event()
        chunks: list[bytes] = []

        async def recv_sse() -> dict[str, Any]:
            await sse_done.wait()
            return {"type": "http.disconnect"}

        async def send_sse(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                chunks.append(bytes(msg.get("body", b"")))
                if not msg.get("more_body", False):
                    sse_done.set()

        await app(_make_scope("/sse-trio"), recv_sse, send_sse)
        assert b'data: {"n": 1}\n\n' in b"".join(
            chunks
        ) or b'data: {"n":1}\n\n' in b"".join(chunks)
        assert events == ["dep:enter", "sse:closed", "dep:exit"]

    anyio.run(_run, backend=backend)


def test_pr55_streaming_monkeypatch_subclasses_and_zero_refcycles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hits: list[str] = []

    class _CustomStreaming(StreamingResponse):
        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            hits.append("custom_subclass")
            await super().__call__(scope, receive, send)

    app = FastAPI()

    @app.get("/sub")
    async def sub_ep() -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            yield b"sub"

        return _CustomStreaming(_g())

    @app.get("/std")
    async def std_ep() -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            yield b"std"

        return StreamingResponse(_g())

    client = TestClient(app)
    assert client.get("/sub").content == b"sub"
    assert hits == ["custom_subclass"]

    # Monkeypatch StreamingResponse.stream_response -> MUST be called
    orig_sr = StreamingResponse.stream_response

    async def spy_sr(self: StreamingResponse, send: Any) -> None:
        hits.append("spy_sr")
        await orig_sr(self, send)

    with monkeypatch.context() as mp:
        mp.setattr(StreamingResponse, "stream_response", spy_sr)
        assert client.get("/std").content == b"std"
    assert "spy_sr" in hits

    # Monkeypatch starlette.responses.create_collapsing_task_group -> MUST be called
    orig_cctg = starlette_responses.create_collapsing_task_group

    def spy_cctg() -> Any:
        hits.append("spy_cctg")
        return orig_cctg()

    with monkeypatch.context() as mp:
        mp.setattr(starlette_responses, "create_collapsing_task_group", spy_cctg)
        assert client.get("/std").content == b"std"
    assert "spy_cctg" in hits

    # Monkeypatch StreamingResponse.listen_for_disconnect -> MUST be called on ASGI 2.3
    orig_lfd = StreamingResponse.listen_for_disconnect

    async def spy_lfd(self: StreamingResponse, receive: Any) -> None:
        hits.append("spy_lfd")
        await orig_lfd(self, receive)

    with monkeypatch.context() as mp:
        mp.setattr(StreamingResponse, "listen_for_disconnect", spy_lfd)
        assert client.get("/std").content == b"std"
    assert "spy_lfd" in hits

    # Monkeypatch anyio.create_task_group -> MUST be called on ASGI 2.3
    orig_tg = anyio.create_task_group

    def spy_tg() -> Any:
        hits.append("spy_tg")
        return orig_tg()

    with monkeypatch.context() as mp:
        mp.setattr(anyio, "create_task_group", spy_tg)
        assert client.get("/std").content == b"std"
    assert "spy_tg" in hits

    # Zero reference cycles under gc.disable() for raw streaming & SSE
    async def _gc_check() -> None:
        class _Res:
            pass

        refs: list[weakref.ReferenceType[Any]] = []
        gc_app = FastAPI()

        @gc_app.get("/gc-raw")
        async def gc_raw() -> StreamingResponse:
            r = _Res()
            refs.append(weakref.ref(r))

            async def _g() -> AsyncIterator[bytes]:
                _ = r
                yield b"x"

            return StreamingResponse(_g())

        @gc_app.get("/gc-sse", response_class=EventSourceResponse)
        async def gc_sse() -> AsyncIterator[dict[str, int]]:
            r = _Res()
            refs.append(weakref.ref(r))
            _ = r
            yield {"v": 1}

        async def _hit(path: str) -> None:
            done = asyncio.Event()

            async def recv() -> dict[str, Any]:
                await done.wait()
                return {"type": "http.disconnect"}

            async def send(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.body" and not msg.get(
                    "more_body", False
                ):
                    done.set()

            await gc_app(_make_scope(path), recv, send)

        await _hit("/gc-raw")
        await _hit("/gc-sse")
        refs.clear()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            await _hit("/gc-raw")
            await _hit("/gc-sse")
            assert len(refs) == 2
            assert all(r() is None for r in refs)
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_gc_check, backend="asyncio")


def test_pr55_async_sse_f2_no_deadlock_keepalive_and_backpressure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    app = FastAPI()

    async def req_dep() -> AsyncGenerator[str, None]:
        events.append("dep:enter")
        try:
            yield "db"
        finally:
            events.append("dep:exit")

    @app.get("/sse-f2", response_class=EventSourceResponse)
    async def sse_f2(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, Any]]:
        try:
            for i in range(10):
                yield {"i": i}
        except asyncio.CancelledError:
            events.append("sse:caught-cancel")
            yield {"final": True}
        finally:
            events.append("sse:finally")

    @app.get("/sse-ping", response_class=EventSourceResponse)
    async def sse_ping() -> AsyncIterator[dict[str, int]]:
        await asyncio.sleep(0.05)
        yield {"after_ping": 1}

    async def _run() -> None:
        # 1. F2 deadlock test: full 1-slot buffer + disconnect + generator yields on CancelledError
        events.clear()
        got_first = asyncio.Event()

        async def recv_disc() -> dict[str, Any]:
            await got_first.wait()
            return {"type": "http.disconnect"}

        async def send_slow(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                got_first.set()
                await asyncio.sleep(0.02)

        with anyio.fail_after(3.0):
            await app(_make_scope("/sse-f2", spec_version="2.3"), recv_disc, send_slow)
        assert "sse:finally" in events
        assert events.index("sse:finally") < events.index("dep:exit")

        # 2. Keepalive ping emitted without cancelling generator
        chunks: list[bytes] = []
        done = asyncio.Event()

        async def recv_ping() -> dict[str, Any]:
            await done.wait()
            return {"type": "http.disconnect"}

        async def send_ping(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                chunks.append(bytes(msg.get("body", b"")))
                if not msg.get("more_body", False):
                    done.set()

        with monkeypatch.context() as mp:
            mp.setattr(routing_mod, "_PING_INTERVAL", 0.01)
            await app(
                _make_scope("/sse-ping", spec_version="2.3"), recv_ping, send_ping
            )
        joined = b"".join(chunks)
        assert b": ping\n\n" in joined
        assert b"after_ping" in joined

        # 3. Async SSE pre-start disconnect on ASGI 2.3: zero messages sent,
        #    bg runs, and generator closes cleanly before dep:exit
        events.clear()
        sse_pre_sent: list[dict[str, Any]] = []

        @app.get("/sse-pre-disc", response_class=EventSourceResponse)
        async def sse_pre_disc(
            bg: BackgroundTasks,
            _d: Annotated[str, Depends(req_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            bg.add_task(events.append, "bg:sse-pre")
            try:
                yield {"x": 1}
            finally:
                events.append("sse-pre:closed")

        async def recv_now() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        async def send_rec(msg: MutableMapping[str, Any]) -> None:
            await asyncio.sleep(0)
            sse_pre_sent.append(dict(msg))

        await app(_make_scope("/sse-pre-disc", spec_version="2.3"), recv_now, send_rec)
        assert sse_pre_sent == []
        assert "bg:sse-pre" in events
        assert events[-1] == "dep:exit"
        if "sse-pre:closed" in events:
            assert events.index("sse-pre:closed") < events.index("dep:exit")

        # 4. Async SSE generator error: ExceptionGroup wraps error, bg skipped, finally < dep:exit
        events.clear()

        @app.get("/sse-err", response_class=EventSourceResponse)
        async def sse_err(
            bg: BackgroundTasks,
            _d: Annotated[str, Depends(req_dep, scope="request")],
        ) -> AsyncIterator[dict[str, int]]:
            bg.add_task(events.append, "bg:sse-err")
            try:
                yield {"ok": 1}
                raise ValueError("sse-boom")
            finally:
                events.append("sse-err:finally")

        async def recv_block() -> dict[str, Any]:
            await asyncio.Future()
            return {"type": "http.disconnect"}

        async def send_ignore(msg: MutableMapping[str, Any]) -> None:
            pass

        with pytest.raises(ExceptionGroup) as eg_err:
            await app(
                _make_scope("/sse-err", spec_version="2.3"), recv_block, send_ignore
            )
        assert any(
            isinstance(e, ValueError) and "sse-boom" in str(e)
            for e in eg_err.value.exceptions
        )
        assert "bg:sse-err" not in events
        assert events == ["dep:enter", "sse-err:finally", "dep:exit"]

    anyio.run(_run, backend="asyncio")


def test_pr55_fast_path_eliminates_anyio_task_group_on_unscoped_asyncio(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def req_dep() -> AsyncGenerator[str, None]:
        yield "db"

    @app.get("/raw")
    async def raw_ep(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            yield b"a"
            yield b"b"

        return StreamingResponse(_g())

    @app.get("/sse", response_class=EventSourceResponse)
    async def sse_ep(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[_EventModel]:
        yield _EventModel(seq=1, msg="one")
        yield _EventModel(seq=2, msg="two")

    async def _run() -> None:
        async def _hit(path: str) -> bytes:
            done = asyncio.Event()
            chunks: list[bytes] = []

            async def recv() -> dict[str, Any]:
                await done.wait()
                return {"type": "http.disconnect"}

            async def send(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.body":
                    chunks.append(bytes(msg.get("body", b"")))
                    if not msg.get("more_body", False):
                        done.set()

            await app(_make_scope(path, spec_version="2.3"), recv, send)
            return b"".join(chunks)

        # Warm up
        assert await _hit("/raw") == b"ab"
        assert b'"seq":1' in await _hit("/sse")

        # Profile unscoped asyncio calls (matching uvicorn): zero AnyIO TaskGroup overhead
        pr = cProfile.Profile()
        pr.enable()
        assert await _hit("/raw") == b"ab"
        assert b'"seq":2' in await _hit("/sse")
        pr.disable()

        ps: Any = pstats.Stats(pr)
        tg_calls = 0
        for (_fn, _ln, name), (_cc, nc, _tt, _ct, _callers) in ps.stats.items():
            if name in ("create_collapsing_task_group", "create_task_group"):
                tg_calls += nc
        assert tg_calls == 0, f"Expected 0 AnyIO TaskGroup calls, got {tg_calls}"

        # Monkeypatch fallbacks MUST still fire on unscoped asyncio too
        mp_hits: list[str] = []
        orig_tg = anyio.create_task_group

        def spy_tg() -> Any:
            mp_hits.append("tg")
            return orig_tg()

        with monkeypatch.context() as mp:
            mp.setattr(anyio, "create_task_group", spy_tg)
            assert await _hit("/raw") == b"ab"
            assert b'"seq":1' in await _hit("/sse")
        assert len(mp_hits) >= 2

    anyio.run(_run, backend="asyncio")


def test_pr55_gate2_pass1_concurrency_and_edge_case_regressions() -> None:
    # Covers Gate-1 P0-0 and Gate-2 P0-1, P0-2, P0-3, P0-4, P1-1, P1-2, P2-1
    app = FastAPI()
    events: list[str] = []

    async def req_dep() -> AsyncGenerator[str, None]:
        events.append("dep:enter")
        try:
            yield "db"
        finally:
            events.append("dep:exit")

    @app.get("/sync-fast")
    async def sync_fast() -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            yield b"fast"

        return StreamingResponse(_g())

    @app.get("/prestart-bg")
    async def prestart_bg(bg: BackgroundTasks) -> StreamingResponse:
        bg.add_task(events.append, "bg:ran")

        async def _g() -> AsyncIterator[bytes]:
            await asyncio.sleep(0.05)
            yield b"late"

        return StreamingResponse(_g())

    @app.get("/double-cancel")
    async def double_cancel(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            try:
                yield b"c0"
                await asyncio.sleep(10)
            finally:
                with CancelScope(shield=True):
                    await asyncio.sleep(0.02)
                    events.append("stream:clean-done")

        return StreamingResponse(_g())

    @app.get("/sse-clean-cancel", response_class=EventSourceResponse)
    async def sse_clean_cancel(
        _d: Annotated[str, Depends(req_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        try:
            yield {"i": 0}
            await asyncio.sleep(10)
        finally:
            with CancelScope(shield=True):
                await asyncio.sleep(0.02)
                events.append("sse:clean-done")

    @app.get("/sse-err-bg", response_class=EventSourceResponse)
    async def sse_err_bg(bg: BackgroundTasks) -> AsyncIterator[dict[str, int]]:
        bg.add_task(events.append, "bg:ran")
        try:
            yield {"i": 0}
            raise ValueError("sse-crash")
        finally:
            events.append("gen:closed")

    @app.get("/sse-transform-cleanup-err", response_class=EventSourceResponse)
    async def sse_transform_cleanup_err() -> AsyncIterator[_EventModel]:
        try:
            bad: Any = {"seq": "not-an-int", "msg": "bad"}
            yield bad
        finally:
            raise RuntimeError("cleanup-boom")

    @app.get("/gen-raises-cancel")
    async def gen_raises_cancel(bg: BackgroundTasks) -> StreamingResponse:
        bg.add_task(events.append, "bg:ran")

        async def _g() -> AsyncIterator[bytes]:
            yield b"x"
            raise asyncio.CancelledError()

        return StreamingResponse(_g())

    async def _run() -> None:
        # Gate-1 P0-0: non-suspending receive() returning http.disconnect on tick 0
        # with non-suspending send() still lets stream_task take its initial step
        sent0: list[dict[str, Any]] = []

        async def recv_sync_disc() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        async def send_sync(msg: MutableMapping[str, Any]) -> None:
            sent0.append(dict(msg))

        await app(
            _make_scope("/sync-fast", spec_version="2.3"), recv_sync_disc, send_sync
        )
        assert any(m["type"] == "http.response.start" for m in sent0)
        assert any(m.get("body") == b"fast" for m in sent0)

        # P0-1: external host_task.cancel() racing pre-start disconnect must NOT be swallowed
        events.clear()
        disc_ready = asyncio.Event()

        async def recv_prestart() -> dict[str, Any]:
            await disc_ready.wait()
            return {"type": "http.disconnect"}

        async def send_slow_start(msg: MutableMapping[str, Any]) -> None:
            await asyncio.sleep(0.05)

        t1 = asyncio.create_task(
            app(
                _make_scope("/prestart-bg", spec_version="2.3"),
                recv_prestart,
                send_slow_start,
            )
        )
        await asyncio.sleep(0)
        disc_ready.set()
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1
        assert "bg:ran" not in events

        # P0-2: repeated external host_task.cancel() must NOT orphan stream_task before dep:exit
        events.clear()
        got_c0 = asyncio.Event()

        async def recv_never() -> dict[str, Any]:
            await asyncio.Future()
            return {"type": "http.disconnect"}

        async def send_c0(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body") == b"c0":
                got_c0.set()

        t2 = asyncio.create_task(
            app(_make_scope("/double-cancel", spec_version="2.3"), recv_never, send_c0)
        )
        await got_c0.wait()
        t2.cancel()
        await asyncio.sleep(0)
        t2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t2
        assert events == ["dep:enter", "stream:clean-done", "dep:exit"]

        # P0-3: external host_task.cancel() during SSE shielded cleanup must NOT orphan SSE task
        events.clear()
        sse_c0 = asyncio.Event()
        sse_disc = asyncio.Event()

        async def recv_sse_disc() -> dict[str, Any]:
            await sse_disc.wait()
            return {"type": "http.disconnect"}

        async def send_sse_c0(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                sse_c0.set()

        t3 = asyncio.create_task(
            app(
                _make_scope("/sse-clean-cancel", spec_version="2.3"),
                recv_sse_disc,
                send_sse_c0,
            )
        )
        await sse_c0.wait()
        sse_disc.set()
        await asyncio.sleep(0.005)
        t3.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t3
        assert events == ["dep:enter", "sse:clean-done", "dep:exit"]

        # P0-4a: crashed SSE generator must NOT run BackgroundTasks when disconnect races slow send
        events.clear()
        in_send = asyncio.Event()
        allow_send_done = asyncio.Event()

        async def recv_race_disc() -> dict[str, Any]:
            await in_send.wait()
            await asyncio.sleep(0.01)
            return {"type": "http.disconnect"}

        async def send_race(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                in_send.set()
                await allow_send_done.wait()

        with pytest.raises(ExceptionGroup):
            await app(
                _make_scope("/sse-err-bg", spec_version="2.3"),
                recv_race_disc,
                send_race,
            )
        assert events == ["gen:closed"]
        assert "bg:ran" not in events

        # P0-4b: crashed SSE generator must promptly cancel in-flight stalled/slow send()
        events.clear()
        send_cancelled = False
        in_stalled_send = asyncio.Event()

        @app.get("/sse-err-after-send", response_class=EventSourceResponse)
        async def sse_err_after_send(
            bg: BackgroundTasks,
        ) -> AsyncIterator[dict[str, int]]:
            bg.add_task(events.append, "bg:ran")
            try:
                yield {"i": 0}
                await in_stalled_send.wait()
                raise ValueError("sse-crash-mid-send")
            finally:
                events.append("gen:closed")

        async def send_stalled(msg: MutableMapping[str, Any]) -> None:
            nonlocal send_cancelled
            if msg["type"] == "http.response.body" and msg.get("body"):
                in_stalled_send.set()
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError:
                    send_cancelled = True
                    raise

        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(
                app(
                    _make_scope("/sse-err-after-send", spec_version="2.3"),
                    recv_never,
                    send_stalled,
                ),
                timeout=1.0,
            )
        assert send_cancelled is True
        assert "bg:ran" not in events

        # P0-4c: receive() swallowing CancelledError from crashed SSE producer must NOT run bg
        events.clear()
        in_stalled_send.clear()

        async def recv_swallow_sse_err() -> dict[str, Any]:
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                return {"type": "http.disconnect"}
            return {"type": "http.disconnect"}

        async def send_trigger_err(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                in_stalled_send.set()
                await asyncio.sleep(5.0)

        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(
                app(
                    _make_scope("/sse-err-after-send", spec_version="2.3"),
                    recv_swallow_sse_err,
                    send_trigger_err,
                ),
                timeout=1.0,
            )
        assert events == ["gen:closed"]
        assert "bg:ran" not in events

        # P1-1: user-raised CancelledError in streaming generator matches Starlette (returns + bg runs)
        events.clear()

        async def send_discard(msg: MutableMapping[str, Any]) -> None:
            pass

        await app(
            _make_scope("/gen-raises-cancel", spec_version="2.3"),
            recv_never,
            send_discard,
        )
        assert events == ["bg:ran"]

        # P1-2: SSE transform error + cleanup error chains via try/finally (1-leaf RuntimeError)
        with pytest.raises(ExceptionGroup) as eg_p12:
            await app(
                _make_scope("/sse-transform-cleanup-err", spec_version="2.3"),
                recv_never,
                send_discard,
            )
        assert [type(e) for e in eg_p12.value.exceptions] == [RuntimeError]
        assert eg_p12.value.exceptions[0].__context__ is not None

        # P2-1: scope["asgi"] = None falls back to Starlette and raises AttributeError
        bad_scope = _make_scope("/sync-fast", spec_version="2.3")
        bad_scope["asgi"] = None
        with pytest.raises(AttributeError):
            await app(bad_scope, recv_never, send_discard)

    anyio.run(_run, backend="asyncio")
