import asyncio
import cProfile
import gc
import pstats
import weakref
from collections.abc import AsyncIterator
from typing import Any

import anyio
import anyio.lowlevel as anyio_lowlevel
import fastapi.routing as routing_mod
import fastapi.sse as sse_mod
import pytest
from fastapi import FastAPI
from fastapi.routing import _AsyncGeneratorStreamRunner, _AsyncSSEChannel
from fastapi.sse import KEEPALIVE_COMMENT, EventSourceResponse, ServerSentEvent
from fastapi.testclient import TestClient


def test_async_sse_channel_steady_state_skips_timers_closures_and_cast() -> None:
    async def _run() -> None:
        loop = asyncio.get_running_loop()
        channel = _AsyncSSEChannel(loop)

        async def _producer() -> None:
            try:
                for i in range(60):
                    ok = await channel.send(f"data: {i}\n\n".encode())
                    if not ok:
                        break
            finally:
                channel.close_send()

        prod_task = asyncio.create_task(_producer())
        received: list[bytes] = []

        # Warm first 5 items
        for _ in range(5):
            received.append(await channel.__anext__())

        pr = cProfile.Profile()
        pr.enable()
        try:
            async for item in channel:
                received.append(item)
        finally:
            pr.disable()
        await prod_task

        assert len(received) == 60
        assert received[0] == b"data: 0\n\n"
        assert received[-1] == b"data: 59\n\n"

        ps: Any = pstats.Stats(pr)
        call_later_calls = 0
        cast_calls = 0
        sleep_calls = 0
        for (filename, _lineno, funcname), (
            _cc,
            nc,
            _tt,
            _ct,
            _callers,
        ) in ps.stats.items():
            if "base_events" in filename and funcname == "call_later":
                call_later_calls += nc
            if "typing" in filename and funcname == "cast":
                cast_calls += nc
            if "tasks.py" in filename and funcname == "sleep":
                sleep_calls += nc

        assert call_later_calls <= 1, (
            f"Expected <=1 call_later on steady-state fast SSE (EOF only), got {call_later_calls}"
        )
        assert cast_calls == 0, f"Expected 0 typing.cast calls, got {cast_calls}"
        assert sleep_calls == 0, f"Expected 0 asyncio.sleep calls, got {sleep_calls}"

    anyio.run(_run, backend="asyncio")


def test_async_sse_channel_keepalive_cancellation_and_producer_error_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(routing_mod, "_PING_INTERVAL", 0.02)
    monkeypatch.setattr(sse_mod, "_PING_INTERVAL", 0.02)

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        channel = _AsyncSSEChannel(loop)
        release_second = asyncio.Event()

        async def _slow_producer() -> None:
            try:
                await channel.send(b"data: 1\n\n")
                await release_second.wait()
                await channel.send(b"data: 2\n\n")
            finally:
                channel.close_send()

        prod_task = asyncio.create_task(_slow_producer())
        assert await channel.__anext__() == b"data: 1\n\n"
        # Next __anext__ must emit KEEPALIVE_COMMENT without cancelling producer
        assert await channel.__anext__() == KEEPALIVE_COMMENT
        assert not prod_task.done()
        release_second.set()
        assert await channel.__anext__() == b"data: 2\n\n"
        with pytest.raises(StopAsyncIteration):
            await channel.__anext__()
        await prod_task

        # Pre-cancelled CancelScope still cancels BEFORE popping buffered item or waking producer
        ch2 = _AsyncSSEChannel(loop)
        assert await ch2.send(b"data: first\n\n") is True
        resumed = False

        async def _blocked() -> None:
            nonlocal resumed
            await ch2.send(b"data: second\n\n")
            resumed = True

        t2 = asyncio.create_task(_blocked())
        await asyncio.sleep(0)
        with anyio.CancelScope() as scope:
            scope.cancel()
            await ch2.__anext__()
        assert scope.cancelled_caught is True
        assert ch2._buf_has_item is True
        assert ch2._buf_item == b"data: first\n\n"
        assert resumed is False
        ch2.close_receive()
        await t2

        # Producer cancelled mid-send clears _producer_woken cleanly and terminates consumer
        ch3 = _AsyncSSEChannel(loop)
        assert await ch3.send(b"data: a\n\n") is True

        async def _cancel_me() -> None:
            try:
                await ch3.send(b"data: b\n\n")
            finally:
                ch3.close_send()

        t3 = asyncio.create_task(_cancel_me())
        await asyncio.sleep(0)
        assert await ch3.__anext__() == b"data: a\n\n"
        t3.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t3
        with pytest.raises(StopAsyncIteration):
            await ch3.__anext__()

    anyio.run(_run, backend="asyncio")


def test_async_runner_skips_sniffio_preserves_cancel_scope_shield_and_zero_cycles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _run() -> None:
        # 1. Steady-state 50 chunks: 0 sniffio/get_async_backend calls inside runner
        async def _gen(n: int) -> AsyncIterator[int]:
            for i in range(n):
                yield i

        runner = _AsyncGeneratorStreamRunner(_gen(50))
        out: list[int] = []
        pr = cProfile.Profile()
        pr.enable()
        try:
            for _ in range(50):
                out.append(await runner.__anext__())
        finally:
            pr.disable()
        with pytest.raises(StopAsyncIteration):
            await runner.__anext__()
        assert out == list(range(50))

        ps: Any = pstats.Stats(pr)
        sniffio_calls = 0
        for (filename, _lineno, funcname), (
            _cc,
            nc,
            _tt,
            _ct,
            _callers,
        ) in ps.stats.items():
            if "sniffio" in filename and funcname == "current_async_library":
                sniffio_calls += nc
        assert sniffio_calls == 0, f"Expected 0 sniffio calls, got {sniffio_calls}"

        # 2. Enclosing cancelled AnyIO CancelScope stops BEFORE pulling next chunk (Issue #14680)
        pulled: list[int] = []

        async def _tracked_gen() -> AsyncIterator[int]:
            for i in range(10):
                pulled.append(i)
                yield i

        runner2 = _AsyncGeneratorStreamRunner(_tracked_gen())
        with anyio.CancelScope() as outer:
            assert await runner2.__anext__() == 0
            assert pulled == [0]
            outer.cancel()
            await runner2.__anext__()
        assert outer.cancelled_caught is True
        assert pulled == [0], f"Pulled after cancel: {pulled}"

        # 3. Shielded inner scope inside cancelled outer scope continues normally
        pulled3: list[int] = []

        async def _tracked_gen3() -> AsyncIterator[int]:
            for i in range(3):
                pulled3.append(i)
                yield i

        runner3 = _AsyncGeneratorStreamRunner(_tracked_gen3())
        with anyio.CancelScope() as outer3:
            outer3.cancel()
            with anyio.CancelScope(shield=True):
                assert await runner3.__anext__() == 0
                assert await runner3.__anext__() == 1
                await runner3.aclose()
        assert pulled3 == [0, 1]

        # 4. Monkeypatching fastapi.routing.checkpoint_if_cancelled falls back
        cp_hits: list[bool] = []
        orig_cp = routing_mod.checkpoint_if_cancelled

        async def spy_cp() -> None:
            cp_hits.append(True)
            await orig_cp()

        monkeypatch.setattr(routing_mod, "checkpoint_if_cancelled", spy_cp)
        runner4 = _AsyncGeneratorStreamRunner(_gen(3))
        got4 = [x async for x in runner4]
        assert got4 == [0, 1, 2]
        assert len(cp_hits) == 4  # 3 items + 1 StopAsyncIteration
        monkeypatch.undo()

        # 4b. Monkeypatching anyio.lowlevel.get_async_backend also falls back
        backend_hits: list[bool] = []
        orig_get_backend: Any = anyio_lowlevel.__dict__["get_async_backend"]

        def spy_get_backend(asynclib_name: str | None = None) -> Any:
            backend_hits.append(True)
            return orig_get_backend(asynclib_name)

        monkeypatch.setattr(anyio_lowlevel, "get_async_backend", spy_get_backend)
        runner4b = _AsyncGeneratorStreamRunner(_gen(2))
        assert [x async for x in runner4b] == [0, 1]
        assert len(backend_hits) >= 3
        monkeypatch.undo()

        # 4c. Monkeypatching AsyncIOBackend.checkpoint_if_cancelled with a
        # non-classmethod callable (staticmethod / plain async def) falls back
        # cleanly without raising AttributeError on __func__.
        import anyio._backends._asyncio as anyio_asyncio

        async_cp_hits: list[bool] = []
        orig_backend_cp = anyio_asyncio.AsyncIOBackend.checkpoint_if_cancelled

        async def plain_spy_cp() -> None:
            async_cp_hits.append(True)
            await orig_backend_cp()

        monkeypatch.setattr(
            anyio_asyncio.AsyncIOBackend,
            "checkpoint_if_cancelled",
            staticmethod(plain_spy_cp),
        )
        runner4c = _AsyncGeneratorStreamRunner(_gen(2))
        assert [x async for x in runner4c] == [0, 1]
        assert len(async_cp_hits) == 3  # 2 items + 1 StopAsyncIteration
        monkeypatch.undo()

        # 5. Immediate refcount reclamation with gc disabled (zero strong ref cycles)
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            r5 = _AsyncGeneratorStreamRunner(_gen(2))
            ref = weakref.ref(r5)
            assert [x async for x in r5] == [0, 1]
            del r5
            assert ref() is None
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_run, backend="asyncio")


def test_sse_endpoint_end_to_end_with_pr33_channel() -> None:
    app = FastAPI()

    @app.get("/events", response_class=EventSourceResponse)
    async def events() -> AsyncIterator[ServerSentEvent]:
        for i in range(25):
            yield ServerSentEvent(data={"i": i}, event="tick", id=str(i))

    with TestClient(app) as client:
        r = client.get("/events")
        assert r.status_code == 200
        blocks = [b for b in r.text.split("\n\n") if b]
        assert len(blocks) == 25
        assert blocks[0] == 'event: tick\ndata: {"i": 0}\nid: 0'
        assert blocks[-1] == 'event: tick\ndata: {"i": 24}\nid: 24'
