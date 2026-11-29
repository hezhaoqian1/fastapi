import asyncio
import gc
import weakref
from collections.abc import AsyncIterator
from typing import Any

import fastapi.routing as fastapi_routing
import pytest
from fastapi import FastAPI
from fastapi.responses import EventSourceResponse
from fastapi.routing import KEEPALIVE_COMMENT, _AsyncSSEChannel
from fastapi.testclient import TestClient


def test_pr20_async_sse_channel_backpressure_and_eof_drain() -> None:
    async def _run() -> None:
        loop = asyncio.get_running_loop()
        ch = _AsyncSSEChannel(loop)

        # Item 0 enters the 1-slot buffer without blocking
        assert await ch.send(b"data: 0\n\n") is True

        # Item 1 MUST block because max_buffer_size=1 buffer is full
        item1_sent = False

        async def _send_second() -> bool:
            nonlocal item1_sent
            ok = await ch.send(b"data: 1\n\n")
            item1_sent = True
            return ok

        sender = loop.create_task(_send_second())
        await asyncio.sleep(0)
        assert item1_sent is False

        # Reading item 0 unblocks sender to store item 1 into the 1-slot buffer
        got0 = await ch.__anext__()
        assert got0 == b"data: 0\n\n"
        assert await asyncio.wait_for(sender, timeout=2.0) is True
        assert item1_sent is True

        # Closing send MUST still let consumer drain buffered item 1 before EOF
        ch.close_send()
        got1 = await ch.__anext__()
        assert got1 == b"data: 1\n\n"
        with pytest.raises(StopAsyncIteration):
            await ch.__anext__()

    asyncio.run(_run())


def test_pr20_async_sse_channel_keepalive_never_cancels_producer_and_drops_zero_items(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(fastapi_routing, "_PING_INTERVAL", 0.02)

    async def _run() -> list[bytes]:
        loop = asyncio.get_running_loop()
        ch = _AsyncSSEChannel(loop)
        producer_cancelled = False
        allow_emit = asyncio.Event()

        async def _producer() -> None:
            nonlocal producer_cancelled
            try:
                await allow_emit.wait()
                assert await ch.send(b"data: after-ping\n\n") is True
            except asyncio.CancelledError:
                producer_cancelled = True
                raise
            finally:
                ch.close_send()

        prod_task = loop.create_task(_producer())
        chunks: list[bytes] = []
        # Wait for at least two keepalive pings while producer is paused
        chunks.append(await ch.__anext__())
        chunks.append(await ch.__anext__())
        assert chunks == [KEEPALIVE_COMMENT, KEEPALIVE_COMMENT]
        assert producer_cancelled is False

        # Release producer and collect remaining item + EOF
        allow_emit.set()
        async for chunk in ch:
            chunks.append(chunk)
        await prod_task
        assert producer_cancelled is False
        return chunks

    received = asyncio.run(_run())
    assert received[0] == KEEPALIVE_COMMENT
    assert received[1] == KEEPALIVE_COMMENT
    assert received[-1] == b"data: after-ping\n\n"


def test_pr20_async_sse_channel_close_receive_unblocks_blocked_sender() -> None:
    async def _run() -> None:
        loop = asyncio.get_running_loop()
        ch = _AsyncSSEChannel(loop)
        assert await ch.send(b"data: 0\n\n") is True

        sender = loop.create_task(ch.send(b"data: 1\n\n"))
        await asyncio.sleep(0)
        assert not sender.done()

        ch.close_receive()
        assert await asyncio.wait_for(sender, timeout=2.0) is False

        with pytest.raises(StopAsyncIteration):
            await ch.__anext__()

    asyncio.run(_run())


def test_pr20_async_sse_aiter_error_closes_gen_and_dynamic_apps_do_not_pin_memory() -> (
    None
):
    app = FastAPI()
    closed_count = 0

    class _BadAiterSSE:
        def __aiter__(self) -> AsyncIterator[dict[str, int]]:
            raise RuntimeError("boom-aiter")

        async def aclose(self) -> None:
            nonlocal closed_count
            closed_count += 1

    async def _marker() -> AsyncIterator[dict[str, int]]:
        yield {"n": 1}

    import functools

    @functools.wraps(_marker)
    def bad_ep() -> Any:
        return _BadAiterSSE()

    app.get("/bad-aiter", response_class=EventSourceResponse)(bad_ep)

    with TestClient(app) as client:
        with pytest.raises((RuntimeError, ExceptionGroup)) as exc_info:
            client.get("/bad-aiter")
    assert "boom-aiter" in str(exc_info.value) or any(
        "boom-aiter" in str(e) for e in getattr(exc_info.value, "exceptions", ())
    )
    assert closed_count == 1

    # Zero F-MEM-1 memory pinning across 50 dynamic SSE apps
    app_refs: list[weakref.ref[FastAPI]] = []
    for i in range(50):
        sub_app = FastAPI()

        @sub_app.get("/sse", response_class=EventSourceResponse)
        async def _sse(v: int = i) -> AsyncIterator[dict[str, int]]:
            yield {"v": v}
            yield {"v": v + 1}

        with TestClient(sub_app) as c:
            r = c.get("/sse")
            assert r.status_code == 200
            assert f'"v":{i}' in r.text
        app_refs.append(weakref.ref(sub_app))

    del sub_app, _sse, c, r
    gc.collect()
    gc.collect()
    assert sum(1 for ref in app_refs if ref() is not None) == 0
