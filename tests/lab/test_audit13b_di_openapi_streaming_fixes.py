"""Red->Green regression tests for all 3 verified Audit-13B defects (PR #40-#50)."""

import asyncio
import threading
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import Depends, FastAPI
from fastapi.dependencies import utils as dep_utils
from fastapi.responses import StreamingResponse
from fastapi.sse import EventSourceResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict

# ---------------------------------------------------------------------------
# [13B-F1 / P1 + P3] Nested string forward refs in _eval_signature_from_snapshot
# + NoneType normalization parity with get_typed_annotation
# ---------------------------------------------------------------------------


def test_audit13b_f1_nested_string_forward_refs_and_nonetype_parity() -> None:
    ns: dict[str, Any] = {
        "Depends": Depends,
        "FastAPI": FastAPI,
        "BaseModel": BaseModel,
        "Any": Any,
    }
    code = """
from __future__ import annotations
from typing import Optional, TYPE_CHECKING, Union

if TYPE_CHECKING:
    class OnlyTC: ...

class Item(BaseModel):
    name: str

def dep_list_str(items: list["Item"]) -> OnlyTC:
    return items

def dep_opt_str(item: Optional["Item"] = None) -> OnlyTC:
    return item

def dep_union_str(val: Union["Item", int]) -> OnlyTC:
    return val

def dep_none_type(x: None = None) -> OnlyTC:
    return x

class CallableDep:
    def __call__(self, items: list["Item"]) -> OnlyTC:
        return items

def ep_direct_no_tc(items: list["Item"]) -> dict[str, Any]:
    return {"items": items}
"""
    exec(code, ns)
    dep_list_str = ns["dep_list_str"]
    dep_opt_str = ns["dep_opt_str"]
    dep_union_str = ns["dep_union_str"]
    dep_none_type = ns["dep_none_type"]
    callable_dep_cls = ns["CallableDep"]
    ep_direct_no_tc = ns["ep_direct_no_tc"]

    # Plain function Call #1 and Call #2+ must both resolve nested string forward refs
    app = FastAPI()

    @app.post("/r1")
    def r1(x: Any = Depends(dep_list_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/r2")
    def r2(x: Any = Depends(dep_list_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/o1")
    def o1(x: Any = Depends(dep_opt_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/o2")
    def o2(x: Any = Depends(dep_opt_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/u1")
    def u1(x: Any = Depends(dep_union_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/u2")
    def u2(x: Any = Depends(dep_union_str)) -> dict[str, Any]:
        return {"x": x}

    @app.post("/c1")
    def c1(x: Any = Depends(callable_dep_cls())) -> dict[str, Any]:
        return {"x": x}

    app.post("/direct")(ep_direct_no_tc)

    client = TestClient(app)
    assert client.post("/r1", json=[{"name": "a"}]).json() == {"x": [{"name": "a"}]}
    assert client.post("/r2", json=[{"name": "b"}]).json() == {"x": [{"name": "b"}]}
    assert client.post("/o1", json={"name": "c"}).json() == {"x": {"name": "c"}}
    assert client.post("/o2", json={"name": "d"}).json() == {"x": {"name": "d"}}
    assert client.post("/u1", json={"name": "e"}).json() == {"x": {"name": "e"}}
    assert client.post("/u2", json=42).json() == {"x": 42}
    assert client.post("/c1", json=[{"name": "f"}]).json() == {"x": [{"name": "f"}]}
    assert client.post("/direct", json=[{"name": "g"}]).json() == {
        "items": [{"name": "g"}]
    }

    schema = app.openapi()
    assert "Item" in schema["components"]["schemas"]

    # P3 parity: NoneType annotation normalized identically on Call #1 and Call #2+
    s1 = dep_utils.get_typed_signature(dep_none_type)
    s2 = dep_utils.get_typed_signature(dep_none_type)
    s3 = dep_utils.get_typed_signature(dep_none_type)
    assert s1.parameters["x"].annotation is None
    assert s2.parameters["x"].annotation is None
    assert s3.parameters["x"].annotation is None
    assert s1 == s2 == s3


# ---------------------------------------------------------------------------
# [13B-F2 / P3] GenerateJsonSchema._build_definitions_remapping list vs tuple
# ---------------------------------------------------------------------------


def test_audit13b_f2_definitions_remapping_list_vs_tuple_json_equivalence() -> None:
    def mk1() -> type[BaseModel]:
        class Item(BaseModel):
            model_config = ConfigDict(json_schema_extra={"x-tags": [1, 2]})
            x: int

        return Item

    def mk2() -> type[BaseModel]:
        class Item(BaseModel):
            model_config = ConfigDict(json_schema_extra={"x-tags": (1, 2)})
            x: int

        return Item

    i1, i2 = mk1(), mk2()
    app = FastAPI()

    def a(x: Any) -> Any:
        return x

    a.__annotations__["x"] = i1
    app.post("/a")(a)

    def b(x: Any) -> Any:
        return x

    b.__annotations__["x"] = i2
    app.post("/b")(b)

    schemas = sorted(app.openapi()["components"]["schemas"].keys())
    assert schemas == ["HTTPValidationError", "Item", "ValidationError"]


# ---------------------------------------------------------------------------
# [13B-F3 / P1] _SyncStreamAsyncBridge must not wake chunk-0 worker before _steady
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["jsonl", "sse", "raw_gen"])
def test_audit13b_f3_sync_bridge_no_chunk1_prefetch_or_disconnect_hang(
    mode: str,
) -> None:
    async def _run() -> None:
        calls: list[int] = []
        block_ev = threading.Event()
        closed_ev = threading.Event()
        app = FastAPI()

        def make_gen() -> Iterator[Any]:
            try:
                calls.append(0)
                yield {"n": 0} if mode in ("jsonl", "sse") else b"0\n"
                calls.append(1)
                block_ev.wait(timeout=2.0)
                yield {"n": 1} if mode in ("jsonl", "sse") else b"1\n"
            finally:
                closed_ev.set()

        if mode == "jsonl":

            @app.get("/s")
            def ep_jsonl() -> Iterator[dict[str, int]]:
                yield from make_gen()

        elif mode == "sse":

            @app.get("/s", response_class=EventSourceResponse)
            def ep_sse() -> Iterator[dict[str, int]]:
                yield from make_gen()

        else:

            @app.get("/s", response_class=StreamingResponse)
            def ep_raw() -> Iterator[bytes]:
                yield from make_gen()

        disc_ev = asyncio.Event()

        async def receive() -> dict[str, Any]:
            await disc_ev.wait()
            return {"type": "http.disconnect"}

        async def send(msg: dict[str, Any]) -> None:
            if msg["type"] == "http.response.body" and msg.get("body"):
                # Yield a couple loop turns so any erroneous premature wake runs
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                disc_ev.set()

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/s",
            "raw_path": b"/s",
            "query_string": b"",
            "headers": [],
            "client": ("127.0.0.1", 1),
            "server": ("test", 80),
        }

        task = asyncio.create_task(app(scope, receive, send))
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=0.5)
        except TimeoutError:
            block_ev.set()
            await task
            pytest.fail(f"mode={mode}: hung on disconnect after chunk 0! calls={calls}")
        finally:
            block_ev.set()

        assert calls == [0], f"mode={mode}: chunk 1 eagerly prefetched! calls={calls}"
        assert closed_ev.is_set(), f"mode={mode}: generator not closed on disconnect"

    asyncio.run(_run())


def test_audit13b_f3_sync_bridge_direct_chunk0_keeps_worker_paused() -> None:
    """Direct deterministic check: popping chunk 0 must NOT set _space_ev before _steady."""
    from fastapi.routing import _SyncStreamAsyncBridge

    async def _run() -> None:
        calls: list[int] = []
        closed = threading.Event()

        def gen() -> Iterator[bytes]:
            try:
                calls.append(0)
                yield b"0"
                calls.append(1)
                yield b"1"
            finally:
                closed.set()

        bridge = _SyncStreamAsyncBridge(gen(), loop=asyncio.get_running_loop())
        first = await bridge.__anext__()
        assert first == b"0"
        assert bridge._steady is False
        assert not bridge._space_ev.is_set()
        assert calls == [0]
        await bridge.aclose()
        assert calls == [0]
        assert closed.is_set()

    asyncio.run(_run())
