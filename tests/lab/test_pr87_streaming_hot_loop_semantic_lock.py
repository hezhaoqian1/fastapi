"""PR #87 Step 0 Semantic Lock: Streaming Hot-Loop & Item-Serialization Specialization."""

import asyncio
import cProfile
import gc
import json
from collections.abc import AsyncIterator, Iterator, MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any

import anyio
import pytest
from fastapi import Depends, FastAPI, Request
from fastapi import encoders as fastapi_encoders
from fastapi import routing as fastapi_routing
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    model_validator,
)
from pydantic_core import core_schema
from starlette.testclient import TestClient


class _StreamEvent(BaseModel):
    seq: int
    kind: str
    note: str | None = None
    aliased: str = Field(default="ok", alias="aliasedKey")


class _StreamEventSub(_StreamEvent):
    secret: str = "drop-me"


class _StreamAlwaysReval(BaseModel):
    model_config = ConfigDict(revalidate_instances="always")
    seq: int


class _StreamCustomAlways(BaseModel):
    model_config = ConfigDict(revalidate_instances="always")
    seq: int

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return core_schema.model_schema(
            cls,
            core_schema.model_fields_schema(
                {"seq": core_schema.model_field(core_schema.int_schema())}
            ),
            revalidate_instances="always",
        )


def _http_scope(
    method: str,
    path: str,
    query: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query,
        "headers": headers or [],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
        "root_path": "",
    }


async def _call_asgi(
    app: FastAPI,
    scope: dict[str, Any],
    *,
    disconnect_after_chunks: int | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], list[bytes]]:
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []
    disconnect_ev = asyncio.Event()
    body_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        if disconnect_after_chunks is not None:
            await disconnect_ev.wait()
            return {"type": "http.disconnect"}
        await asyncio.Future()
        return {"type": "http.disconnect"}

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
            resp_headers = list(msg.get("headers", []))
        elif mtype == "http.response.body":
            body = msg.get("body", b"")
            if body:
                chunks.append(body)
            if (
                disconnect_after_chunks is not None
                and len(chunks) >= disconnect_after_chunks
            ):
                disconnect_ev.set()

    await app(scope, receive, send)
    return status, resp_headers, chunks


async def _call_asgi_anyio(
    app: FastAPI,
    scope: dict[str, Any],
) -> tuple[int, list[bytes]]:
    status = 0
    chunks: list[bytes] = []
    never_ev = anyio.Event()
    body_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await never_ev.wait()
        return {"type": "http.disconnect"}

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
        elif mtype == "http.response.body":
            body = msg.get("body", b"")
            if body:
                chunks.append(body)

    await app(scope, receive, send)
    return status, chunks


def test_pr87_exact_basemodel_stream_bypass_and_fallback_parity() -> None:
    """Lock #1: Exact BaseModel stream serialization, subclass stripping, validators, flags, and SSE wrappers."""
    after_hits = 0
    ann_after_hits = 0

    class _AfterEvent(BaseModel):
        seq: int

        @model_validator(mode="after")
        def _count_after(self) -> "_AfterEvent":
            nonlocal after_hits
            after_hits += 1
            return self

    def _ann_after(v: _StreamEvent) -> _StreamEvent:
        nonlocal ann_after_hits
        ann_after_hits += 1
        return v

    _AnnEvent = Annotated[_StreamEvent, AfterValidator(_ann_after)]

    app = FastAPI()

    @app.get("/jsonl-exact")
    async def ep_jsonl_mixed() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=1, kind="exact")
        yield _StreamEventSub(seq=2, kind="sub", secret="top-secret")

    @app.get("/jsonl-dict")
    async def ep_jsonl_dict() -> AsyncIterator[_StreamEvent]:
        raw: Any = {"seq": 3, "kind": "dict"}
        yield raw

    @app.get("/jsonl-bad")
    async def ep_jsonl_bad() -> AsyncIterator[_StreamEvent]:
        bad: Any = {"seq": "not-an-int", "kind": "bad"}
        yield bad

    @app.get("/jsonl-sync-exact")
    def ep_jsonl_sync_exact() -> Iterator[_StreamEvent]:
        yield _StreamEvent(seq=10, kind="sync-exact")
        yield _StreamEventSub(seq=11, kind="sync-sub", secret="hidden")

    @app.get(
        "/jsonl-flags", response_model_by_alias=False, response_model_exclude_none=True
    )
    async def ep_jsonl_flags() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=5, kind="flags", note=None)

    @app.get("/jsonl-always")
    async def ep_jsonl_always() -> AsyncIterator[_StreamAlwaysReval]:
        bad_seq: Any = "bad"
        yield _StreamAlwaysReval.model_construct(seq=bad_seq)

    @app.get("/jsonl-custom-always")
    async def ep_jsonl_custom_always() -> AsyncIterator[_StreamCustomAlways]:
        bad_seq: Any = "bad"
        yield _StreamCustomAlways.model_construct(seq=bad_seq)

    @app.get("/jsonl-after")
    async def ep_jsonl_after() -> AsyncIterator[_AfterEvent]:
        ev = _AfterEvent(seq=7)
        yield ev

    @app.get("/jsonl-ann-after")
    async def ep_jsonl_ann_after() -> AsyncIterator[_AnnEvent]:
        yield _StreamEvent(seq=8, kind="ann")

    @app.get("/sse-exact", response_class=EventSourceResponse)
    async def ep_sse_exact() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=1, kind="sse-exact")
        yield _StreamEventSub(seq=2, kind="sse-sub", secret="drop")

    @app.get("/sse-wrapper", response_class=EventSourceResponse)
    async def ep_sse_wrapper() -> AsyncIterator[Any]:
        yield ServerSentEvent(
            data=_StreamEvent(seq=9, kind="wrapped"), event="update", id="id-9"
        )
        yield ServerSentEvent(raw_data="plain-raw", event="raw")

    @app.get("/sse-always", response_class=EventSourceResponse)
    async def ep_sse_always() -> AsyncIterator[_StreamAlwaysReval]:
        bad_seq: Any = "bad"
        yield _StreamAlwaysReval.model_construct(seq=bad_seq)

    @app.get(
        "/sse-flags",
        response_class=EventSourceResponse,
        response_model_exclude={"note"},
    )
    async def ep_sse_flags() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=6, kind="sse-flags", note="excluded")

    with TestClient(app, raise_server_exceptions=False) as client:
        r_mixed = client.get("/jsonl-exact")
        assert r_mixed.status_code == 200
        lines_mixed = [json.loads(ln) for ln in r_mixed.text.strip().splitlines()]
        assert lines_mixed == [
            {"seq": 1, "kind": "exact", "note": None, "aliasedKey": "ok"},
            {"seq": 2, "kind": "sub", "note": None, "aliasedKey": "ok"},
        ]
        assert "secret" not in lines_mixed[1]

        r_dict = client.get("/jsonl-dict")
        assert r_dict.status_code == 200
        assert json.loads(r_dict.text.strip()) == {
            "seq": 3,
            "kind": "dict",
            "note": None,
            "aliasedKey": "ok",
        }

        r_sync = client.get("/jsonl-sync-exact")
        assert r_sync.status_code == 200
        lines_sync = [json.loads(ln) for ln in r_sync.text.strip().splitlines()]
        assert lines_sync == [
            {"seq": 10, "kind": "sync-exact", "note": None, "aliasedKey": "ok"},
            {"seq": 11, "kind": "sync-sub", "note": None, "aliasedKey": "ok"},
        ]

        r_flags = client.get("/jsonl-flags")
        assert r_flags.status_code == 200
        assert json.loads(r_flags.text.strip()) == {
            "seq": 5,
            "kind": "flags",
            "aliased": "ok",
        }

        after_hits = 0
        r_after = client.get("/jsonl-after")
        assert r_after.status_code == 200
        assert json.loads(r_after.text.strip()) == {"seq": 7}
        # 1 from _AfterEvent(seq=7) construction + 1 from stream item validator
        assert after_hits == 2

        ann_after_hits = 0
        r_ann = client.get("/jsonl-ann-after")
        assert r_ann.status_code == 200
        assert ann_after_hits == 1

        r_sse = client.get("/sse-exact")
        assert r_sse.status_code == 200
        sse_data = [
            json.loads(ln.removeprefix("data: "))
            for ln in r_sse.text.splitlines()
            if ln.startswith("data: ")
        ]
        assert sse_data == [
            {"seq": 1, "kind": "sse-exact", "note": None, "aliasedKey": "ok"},
            {"seq": 2, "kind": "sse-sub", "note": None, "aliasedKey": "ok"},
        ]

        r_wrap = client.get("/sse-wrapper")
        assert r_wrap.status_code == 200
        assert "event: update\n" in r_wrap.text
        assert "id: id-9\n" in r_wrap.text
        assert "event: raw\ndata: plain-raw\n\n" in r_wrap.text

        r_sse_flags = client.get("/sse-flags")
        assert r_sse_flags.status_code == 200
        sse_f_data = [
            json.loads(ln.removeprefix("data: "))
            for ln in r_sse_flags.text.splitlines()
            if ln.startswith("data: ")
        ]
        assert sse_f_data == [{"seq": 6, "kind": "sse-flags", "aliasedKey": "ok"}]

    # Validation error checks (always-revalidate, custom-always, invalid dict)
    with TestClient(app, raise_server_exceptions=True) as client_raise:
        for bad_path in ("/jsonl-bad", "/jsonl-always", "/jsonl-custom-always"):
            with pytest.raises(ResponseValidationError) as exc_info:
                client_raise.get(bad_path)
            assert exc_info.value.errors()[0]["loc"][0] == "response"
            assert not isinstance(exc_info.value.__context__, ValidationError)
        with pytest.raises(BaseExceptionGroup) as eg_info:
            client_raise.get("/sse-always")
        sse_rve = eg_info.value.exceptions[0]
        assert isinstance(sse_rve, ResponseValidationError)
        assert sse_rve.errors()[0]["loc"][0] == "response"
        assert not isinstance(sse_rve.__context__, ValidationError)


def test_pr87_stream_serializer_monkeypatch_guards_mid_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #2: Stream serializer respects ModelField/TypeAdapter/validator/serializer & mid-stream ENCODERS_BY_TYPE patches."""
    app = FastAPI()

    @app.get("/jsonl-m")
    async def ep_jsonl_m() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=1, kind="m")

    @app.get("/sse-m", response_class=EventSourceResponse)
    async def ep_sse_m() -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=2, kind="s")

    class _CustomToken:
        def __init__(self, v: str) -> None:
            self.v = v

    @app.get("/jsonl-sync-unann", response_model=None)
    def ep_jsonl_sync_unann() -> Iterator[Any]:
        yield {"step": 1, "val": "plain"}
        # Mutate ENCODERS_BY_TYPE mid-stream between chunk 1 and chunk 2!
        fastapi_encoders.ENCODERS_BY_TYPE[_CustomToken] = lambda t: f"tok:{t.v}"
        yield {"step": 2, "val": _CustomToken("mid")}

    with TestClient(app) as client:
        # Warm up
        assert client.get("/jsonl-m").status_code == 200
        assert client.get("/sse-m").status_code == 200

        # 1. Patch TypeAdapter.validate_python -> must be called on both JSONL and SSE
        vp_hits = 0
        orig_vp = TypeAdapter.validate_python

        def _spy_vp(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal vp_hits
            vp_hits += 1
            return orig_vp(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "validate_python", _spy_vp)
            assert client.get("/jsonl-m").status_code == 200
            assert client.get("/sse-m").status_code == 200
            assert vp_hits >= 2

        # 2. Patch TypeAdapter.dump_json -> must be called
        dj_hits = 0
        orig_dj = TypeAdapter.dump_json

        def _spy_dj(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal dj_hits
            dj_hits += 1
            return orig_dj(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "dump_json", _spy_dj)
            assert client.get("/jsonl-m").status_code == 200
            assert client.get("/sse-m").status_code == 200
            assert dj_hits >= 2

        # 3. Patch route stream_item_field.__dict__["validate"] -> must be called
        jsonl_route = next(
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/jsonl-m"
        )
        sf = jsonl_route.stream_item_field
        assert sf is not None
        sf_hits = 0
        orig_sf_val = sf.validate

        def _spy_sf_val(*args: Any, **kwargs: Any) -> Any:
            nonlocal sf_hits
            sf_hits += 1
            return orig_sf_val(*args, **kwargs)

        sf_any: Any = sf
        sf_any.validate = _spy_sf_val
        try:
            assert client.get("/jsonl-m").status_code == 200
            assert sf_hits == 1
        finally:
            del sf_any.__dict__["validate"]

        # 4. Patch ta.validator on stream route -> must be called
        ta: Any = sf._type_adapter
        orig_validator = ta.validator
        pv_hits = 0

        class _WrapVal:
            def validate_python(self, value: Any, **kwargs: Any) -> Any:
                nonlocal pv_hits
                pv_hits += 1
                return orig_validator.validate_python(value, **kwargs)

        ta.validator = _WrapVal()
        try:
            assert client.get("/jsonl-m").status_code == 200
            assert pv_hits == 1
        finally:
            ta.validator = orig_validator

        # 5. Mid-stream ENCODERS_BY_TYPE mutation on unannotated jsonl-sync
        try:
            r_mid = client.get("/jsonl-sync-unann")
            assert r_mid.status_code == 200
            rows = [json.loads(ln) for ln in r_mid.text.strip().splitlines()]
            assert rows == [
                {"step": 1, "val": "plain"},
                {"step": 2, "val": "tok:mid"},
            ]
        finally:
            fastapi_encoders.ENCODERS_BY_TYPE.pop(_CustomToken, None)


def test_pr87_inline_stream_suspend_nonsuspend_and_disconnect_fairness() -> None:
    """Lock #3: Sync-yield disconnect fairness (#14680), real suspension, custom __await__ send, & error cleanup."""
    events: list[str] = []
    app = FastAPI()

    async def get_db() -> AsyncIterator[str]:
        events.append("db:enter")
        try:
            yield "db"
        finally:
            events.append("db:exit")

    @app.get("/fast-jsonl")
    async def ep_fast_jsonl(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        events.append("gen:enter")
        try:
            for i in range(50):
                yield _StreamEvent(seq=i, kind="fast")
        finally:
            events.append("gen:exit")

    @app.get("/fast-raw", response_class=StreamingResponse)
    async def ep_fast_raw(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[bytes]:
        events.append("raw:enter")
        try:
            for i in range(50):
                yield f"chunk-{i}\n".encode()
        finally:
            events.append("raw:exit")

    @app.get("/suspending-jsonl")
    async def ep_suspending() -> AsyncIterator[_StreamEvent]:
        for i in range(4):
            await asyncio.sleep(0)
            yield _StreamEvent(seq=i, kind="suspend")

    @app.get("/mid-error-jsonl")
    async def ep_mid_error(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        events.append("errgen:enter")
        try:
            yield _StreamEvent(seq=0, kind="before-err")
            raise RuntimeError("mid-stream-boom")
        finally:
            events.append("errgen:exit")

    async def _run_all() -> None:
        # Warm up
        events.clear()
        st0, _, ch0 = await _call_asgi(app, _http_scope("GET", "/fast-jsonl"))
        assert st0 == 200 and len(ch0) == 50
        assert events == ["db:enter", "gen:enter", "gen:exit", "db:exit"]

        # 1. Disconnect after chunk 1 on purely non-suspending JSONL -> stops promptly (< 10 chunks) & closes gen before db
        events.clear()
        sc_d1 = _http_scope("GET", "/fast-jsonl")
        st1, _, ch1 = await _call_asgi(app, sc_d1, disconnect_after_chunks=1)
        assert st1 == 200
        assert 1 <= len(ch1) < 10
        assert events == ["db:enter", "gen:enter", "gen:exit", "db:exit"]
        assert "fastapi_inner_astack" not in sc_d1

        # 2. Same disconnect fairness on raw StreamingResponse
        events.clear()
        sc_d2 = _http_scope("GET", "/fast-raw")
        st2, _, ch2 = await _call_asgi(app, sc_d2, disconnect_after_chunks=1)
        assert st2 == 200
        assert 1 <= len(ch2) < 10
        assert events == ["db:enter", "raw:enter", "raw:exit", "db:exit"]
        assert "fastapi_inner_astack" not in sc_d2

        # 3. Real suspending async generator
        st3, _, ch3 = await _call_asgi(app, _http_scope("GET", "/suspending-jsonl"))
        assert st3 == 200 and len(ch3) == 4

        # 4. Custom non-coroutine __await__ awaitable returned by send()
        sent_bodies: list[bytes] = []

        class _CustomAwaitable:
            def __init__(self, msg: MutableMapping[str, Any]) -> None:
                self._msg = msg

            def __await__(self) -> Iterator[Any]:
                if self._msg["type"] == "http.response.body" and self._msg.get("body"):
                    sent_bodies.append(self._msg["body"])
                yield None
                return None

        def custom_send(msg: MutableMapping[str, Any]) -> Any:
            return _CustomAwaitable(msg)

        body_sent = False

        async def never_disconnect() -> dict[str, Any]:
            nonlocal body_sent
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await asyncio.Future()
            return {"type": "http.disconnect"}

        await app(
            _http_scope("GET", "/suspending-jsonl"), never_disconnect, custom_send
        )
        assert len(sent_bodies) == 4

        # 5. Mid-stream exception closes generator before db teardown and propagates cleanly
        events.clear()
        sc_err = _http_scope("GET", "/mid-error-jsonl")
        with pytest.raises(RuntimeError, match="mid-stream-boom"):
            await _call_asgi(app, sc_err)
        assert events == ["db:enter", "errgen:enter", "errgen:exit", "db:exit"]
        assert "fastapi_inner_astack" not in sc_err

    asyncio.run(_run_all())


def test_pr87_request_stack_clean_eof_and_late_callback_ordering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #4: Clean-EOF / late user callback / push_async_callback monkeypatch parity across all 4 stream kinds."""
    events: list[str] = []
    app = FastAPI()

    async def get_db() -> AsyncIterator[str]:
        events.append("db:enter")
        try:
            yield "db"
        finally:
            events.append("db:exit")

    @app.get("/s-jsonl-async")
    async def s_jsonl_async(
        request: Request, _db: Annotated[str, Depends(get_db)]
    ) -> AsyncIterator[_StreamEvent]:
        events.append("ja:enter")
        try:
            yield _StreamEvent(seq=1, kind="ja")
            if request.query_params.get("late_cb") == "1":

                async def _late() -> None:
                    events.append("late_cb")

                request.scope["fastapi_inner_astack"].push_async_callback(_late)
            yield _StreamEvent(seq=2, kind="ja")
        finally:
            events.append("ja:exit")

    @app.get("/s-jsonl-sync")
    def s_jsonl_sync(
        request: Request, _db: Annotated[str, Depends(get_db)]
    ) -> Iterator[dict[str, Any]]:
        events.append("js:enter")
        try:
            yield {"seq": 1, "kind": "js"}
            if request.query_params.get("late_cb") == "1":

                async def _late_s() -> None:
                    events.append("late_cb_sync")

                request.scope["fastapi_inner_astack"].push_async_callback(_late_s)
            yield {"seq": 2, "kind": "js"}
        finally:
            events.append("js:exit")

    @app.get("/s-sse", response_class=EventSourceResponse)
    async def s_sse(
        request: Request, _db: Annotated[str, Depends(get_db)]
    ) -> AsyncIterator[_StreamEvent]:
        events.append("sse:enter")
        try:
            yield _StreamEvent(seq=1, kind="sse")
            if request.query_params.get("late_cb") == "1":

                async def _late_sse() -> None:
                    events.append("late_cb_sse")

                request.scope["fastapi_inner_astack"].push_async_callback(_late_sse)
            yield _StreamEvent(seq=2, kind="sse")
        finally:
            events.append("sse:exit")

    @app.get("/s-raw", response_class=StreamingResponse)
    async def s_raw(_db: Annotated[str, Depends(get_db)]) -> AsyncIterator[bytes]:
        events.append("raw:enter")
        try:
            yield b"a"
            yield b"b"
        finally:
            events.append("raw:exit")

    async def _run() -> None:
        # Clean EOF across all 4 stream kinds (2 iterations: cold + warm)
        for path, prefix in (
            ("/s-jsonl-async", "ja"),
            ("/s-jsonl-sync", "js"),
            ("/s-sse", "sse"),
            ("/s-raw", "raw"),
        ):
            for _ in range(2):
                events.clear()
                sc = _http_scope("GET", path)
                st, _, chunks = await _call_asgi(app, sc)
                assert st == 200 and len(chunks) >= 2
                assert events == [
                    "db:enter",
                    f"{prefix}:enter",
                    f"{prefix}:exit",
                    "db:exit",
                ]
                assert "fastapi_inner_astack" not in sc
                assert "fastapi_middleware_astack" not in sc

        # Late user callback pushed mid-stream MUST execute (never popped by clean-EOF optimization!)
        for path, cb_tag in (
            ("/s-jsonl-async", "late_cb"),
            ("/s-jsonl-sync", "late_cb_sync"),
            ("/s-sse", "late_cb_sse"),
        ):
            events.clear()
            sc = _http_scope("GET", path, query=b"late_cb=1")
            st, _, _ = await _call_asgi(app, sc)
            assert st == 200
            assert cb_tag in events
            assert events[-1] == "db:exit"
            assert "fastapi_inner_astack" not in sc

        # Monkeypatching AsyncExitStack.push_async_callback must be honored
        push_hits = 0
        orig_push = AsyncExitStack.push_async_callback

        def _spy_push(self: AsyncExitStack, *args: Any, **kwargs: Any) -> Any:
            nonlocal push_hits
            push_hits += 1
            return orig_push(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(AsyncExitStack, "push_async_callback", _spy_push)
            for path in ("/s-jsonl-async", "/s-jsonl-sync"):
                st, _, _ = await _call_asgi(app, _http_scope("GET", path))
                assert st == 200
            assert push_hits >= 2

    asyncio.run(_run())


def test_pr87_sse_keepalive_empty_slow_fast_and_error_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #5: SSE fast 10-item, 0-item empty, slow keepalive ping (event-driven, zero sleep), & error cleanup."""
    events: list[str] = []
    release_slow: asyncio.Event | None = None
    app = FastAPI()

    async def get_db() -> AsyncIterator[str]:
        events.append("db:enter")
        try:
            yield "db"
        finally:
            events.append("db:exit")

    @app.get("/sse-fast10", response_class=EventSourceResponse)
    async def sse_fast10(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        for i in range(10):
            yield _StreamEvent(seq=i, kind="fast10")

    @app.get("/sse-empty", response_class=EventSourceResponse)
    async def sse_empty(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        if False:
            yield _StreamEvent(seq=0, kind="never")

    @app.get("/sse-slow-ping", response_class=EventSourceResponse)
    async def sse_slow_ping(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        assert release_slow is not None
        await release_slow.wait()
        yield _StreamEvent(seq=99, kind="after-ping")

    @app.get("/sse-err", response_class=EventSourceResponse)
    async def sse_err(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        events.append("sse_err:enter")
        try:
            yield _StreamEvent(seq=1, kind="ok")
            raise RuntimeError("sse-boom")
        finally:
            events.append("sse_err:exit")

    async def _run() -> None:
        nonlocal release_slow
        # 1. Fast 10-item SSE (cold + warm)
        for _ in range(2):
            events.clear()
            sc = _http_scope("GET", "/sse-fast10")
            st, _, chunks = await _call_asgi(app, sc)
            assert st == 200
            joined = b"".join(chunks).decode("utf-8")
            parsed = [
                json.loads(ln.removeprefix("data: "))
                for ln in joined.splitlines()
                if ln.startswith("data: ")
            ]
            assert [p["seq"] for p in parsed] == list(range(10))
            assert events == ["db:enter", "db:exit"]
            assert "fastapi_inner_astack" not in sc

        # 2. Empty 0-item SSE
        events.clear()
        sc_e = _http_scope("GET", "/sse-empty")
        st_e, _, ch_e = await _call_asgi(app, sc_e)
        assert st_e == 200 and b"".join(ch_e) == b""
        assert events == ["db:enter", "db:exit"]
        assert "fastapi_inner_astack" not in sc_e

        # 3. Slow SSE triggering keepalive ping (pure event-driven, zero sleeping)
        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "_PING_INTERVAL", 0.02)
            release_slow = asyncio.Event()
            saw_ping = False
            got_chunks: list[bytes] = []
            body_sent = False

            async def recv_slow() -> dict[str, Any]:
                nonlocal body_sent
                if not body_sent:
                    body_sent = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                await asyncio.Future()
                return {"type": "http.disconnect"}

            async def send_slow(msg: MutableMapping[str, Any]) -> None:
                nonlocal saw_ping
                if msg["type"] == "http.response.body":
                    b = msg.get("body", b"")
                    if b:
                        got_chunks.append(b)
                        if b": ping" in b:
                            saw_ping = True
                            assert release_slow is not None
                            release_slow.set()

            events.clear()
            await app(_http_scope("GET", "/sse-slow-ping"), recv_slow, send_slow)
            assert saw_ping is True
            assert b"after-ping" in b"".join(got_chunks)
            assert events == ["db:enter", "db:exit"]

        # 4. Producer exception after chunk 1 cleans up generator and db
        events.clear()
        sc_err = _http_scope("GET", "/sse-err")
        with pytest.raises(BaseExceptionGroup) as eg_err:
            await _call_asgi(app, sc_err)
        assert any(
            isinstance(sub, RuntimeError) and "sse-boom" in str(sub)
            for sub in eg_err.value.exceptions
        )
        assert events == ["db:enter", "sse_err:enter", "sse_err:exit", "db:exit"]
        assert "fastapi_inner_astack" not in sc_err

    asyncio.run(_run())


def test_pr87_trio_parity_200_route_streaming_and_gc_zero_cycles() -> None:
    """Lock #6: Trio parity across all 4 stream kinds, 200-route streaming parity, & gc.disable() 0 cycles."""
    # 1. Trio backend parity across all 4 stream kinds with scope="request" async yield dep
    trio_events: list[str] = []
    app_trio = FastAPI()

    async def get_trio_db() -> AsyncIterator[str]:
        trio_events.append("db:enter")
        try:
            yield "trio-db"
        finally:
            trio_events.append("db:exit")

    @app_trio.get("/t-ja")
    async def t_ja(
        _db: Annotated[str, Depends(get_trio_db)],
    ) -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=1, kind="t-ja")
        yield _StreamEvent(seq=2, kind="t-ja")

    @app_trio.get("/t-js")
    def t_js(
        _db: Annotated[str, Depends(get_trio_db)],
    ) -> Iterator[dict[str, Any]]:
        yield {"seq": 1, "kind": "t-js"}
        yield {"seq": 2, "kind": "t-js"}

    @app_trio.get("/t-sse", response_class=EventSourceResponse)
    async def t_sse(
        _db: Annotated[str, Depends(get_trio_db)],
    ) -> AsyncIterator[_StreamEvent]:
        yield _StreamEvent(seq=1, kind="t-sse")
        yield _StreamEvent(seq=2, kind="t-sse")

    @app_trio.get("/t-raw")
    async def t_raw(_db: Annotated[str, Depends(get_trio_db)]) -> StreamingResponse:
        async def _g() -> AsyncIterator[bytes]:
            yield b"r1"
            yield b"r2"

        return StreamingResponse(_g(), media_type="text/plain")

    async def _run_trio() -> None:
        for path in ("/t-ja", "/t-js", "/t-sse", "/t-raw"):
            trio_events.clear()
            st, ch = await _call_asgi_anyio(app_trio, _http_scope("GET", path))
            assert st == 200 and len(b"".join(ch)) > 0
            assert trio_events == ["db:enter", "db:exit"]

    anyio.run(_run_trio, backend="trio")

    # 2. All 4 streaming routes of the 200-route realistic app
    from benchmarks.lab.bench_uvicorn_realistic import (
        _REQ_HEADERS,
        WORKLOAD_MANIFEST,
        build_realistic_app,
    )

    real_app = build_realistic_app()
    stream_reqs = [r for r in WORKLOAD_MANIFEST if r.bucket.startswith("stream_")]
    assert len(stream_reqs) == 4
    with TestClient(real_app) as client:
        for req in stream_reqs:
            resp = client.request(req.method, req.path, headers=_REQ_HEADERS)
            assert resp.status_code == 200, (req.path, resp.text)
            assert len(resp.content) > 0
        mem = client.get("/_bench/mem").json()
        assert mem["open_sessions"] == 0
        assert mem["open_audits"] == 0

    # 3. Steady-state gc.disable() 200-iteration zero-cycle check across all 4 stream kinds
    async def _run_gc() -> int:
        paths = ("/t-ja", "/t-js", "/t-sse", "/t-raw")
        for _ in range(5):
            for p in paths:
                st, _, _ = await _call_asgi(app_trio, _http_scope("GET", p))
                assert st == 200
        gc.collect()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for _ in range(50):
                for p in paths:
                    st, _, _ = await _call_asgi(app_trio, _http_scope("GET", p))
                    assert st == 200
            leaked = gc.collect()
        finally:
            if was_enabled:
                gc.enable()
        return leaked

    assert asyncio.run(_run_gc()) == 0


def test_pr87_structural_cprofile_fast_path_lock() -> None:
    """Lock #7: Deterministic cProfile verification of Slices A-D & PluggableSchemaValidator stream parity."""
    from fastapi.routing import _FusedAPIRouteApp
    from pydantic.plugin import SchemaTypePath
    from pydantic.plugin._schema_validator import PluggableSchemaValidator

    # 1. Zero-closure invariant preserved on _call_streaming_from_fastapi
    assert _FusedAPIRouteApp._call_streaming_from_fastapi.__code__.co_cellvars == ()
    assert _FusedAPIRouteApp._call_streaming_from_fastapi.__code__.co_freevars == ()

    # 2. cProfile verification across all 4 streaming kinds with scope="request" async yield DB dep
    app = FastAPI()
    prebuilt_events = [_StreamEvent(seq=i, kind="fast") for i in range(10)]

    async def get_db() -> AsyncIterator[str]:
        yield "db"

    @app.get("/p-ja")
    async def p_ja(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        for ev in prebuilt_events:
            yield ev

    @app.get("/p-js", response_model=None)
    def p_js(_db: Annotated[str, Depends(get_db)]) -> Iterator[dict[str, Any]]:
        for i in range(10):
            yield {"seq": i, "kind": "js"}

    @app.get("/p-sse", response_class=EventSourceResponse)
    async def p_sse(
        _db: Annotated[str, Depends(get_db)],
    ) -> AsyncIterator[_StreamEvent]:
        for ev in prebuilt_events:
            yield ev

    @app.get("/p-raw", response_class=StreamingResponse)
    async def p_raw(_db: Annotated[str, Depends(get_db)]) -> AsyncIterator[bytes]:
        for i in range(10):
            yield f"c{i}\n".encode()

    def _prof(path: str, n: int = 10) -> dict[str, int]:
        async def _run() -> dict[str, int]:
            st0, _, _ = await _call_asgi(app, _http_scope("GET", path))
            assert st0 == 200
            pr = cProfile.Profile()
            pr.enable()
            for _ in range(n):
                st, _, _ = await _call_asgi(app, _http_scope("GET", path))
                assert st == 200
            pr.disable()
            counts: dict[str, int] = {}
            for entry in pr.getstats():
                c_obj = entry.code
                name = c_obj if isinstance(c_obj, str) else c_obj.co_name
                for key in (
                    "validate_python",
                    "_await_track_suspend",
                    "update_wrapper",
                    "_serialize_stream_data_item",
                    "call_later",
                    "_aexit_fast_no_exc",
                    "_cleanup",
                ):
                    if (
                        key == "validate_python" and "validate_python" in name
                    ) or name == key:
                        counts[key] = counts.get(key, 0) + entry.callcount
            return counts

        return asyncio.run(_run())

    n_runs = 10
    c_ja = _prof("/p-ja", n_runs)
    assert c_ja.get("validate_python", 0) == 0
    assert c_ja.get("_await_track_suspend", 0) == 0
    assert c_ja.get("update_wrapper", 0) == 0
    assert c_ja.get("_aexit_fast_no_exc", 0) == n_runs

    c_js = _prof("/p-js", n_runs)
    assert c_js.get("_serialize_stream_data_item", 0) == 0
    assert c_js.get("update_wrapper", 0) == 0
    assert c_js.get("_aexit_fast_no_exc", 0) == n_runs

    c_sse = _prof("/p-sse", n_runs)
    assert c_sse.get("validate_python", 0) == 0
    assert c_sse.get("call_later", 0) == 0
    assert c_sse.get("_cleanup", 0) == 0
    assert c_sse.get("_aexit_fast_no_exc", 0) == n_runs

    c_raw = _prof("/p-raw", n_runs)
    assert c_raw.get("_await_track_suspend", 0) == 0
    assert c_raw.get("update_wrapper", 0) == 0
    assert c_raw.get("_aexit_fast_no_exc", 0) == n_runs

    # 3. Deterministic PluggableSchemaValidator passthrough activation & runtime mutation fallback on stream route
    app_plug = FastAPI()

    @app_plug.get("/plug-stream")
    async def ep_plug_stream() -> AsyncIterator[_StreamEvent]:
        yield prebuilt_events[0]

    plug_route = next(
        r
        for r in app_plug.routes
        if isinstance(r, APIRoute) and r.path == "/plug-stream"
    )
    assert plug_route.stream_item_field is not None
    plug_ta: Any = plug_route.stream_item_field._type_adapter
    passthrough_pv = PluggableSchemaValidator(
        plug_ta.core_schema,
        _StreamEvent,
        SchemaTypePath(__name__, "_StreamEvent"),
        "TypeAdapter",
        None,
        plugins=(),
        plugin_settings={},
    )
    plug_ta.validator = passthrough_pv

    async def _run_plug_stream_vp() -> int:
        st0, _, _ = await _call_asgi(app_plug, _http_scope("GET", "/plug-stream"))
        assert st0 == 200
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(5):
            st, _, _ = await _call_asgi(app_plug, _http_scope("GET", "/plug-stream"))
            assert st == 200
        pr.disable()
        return sum(
            e.callcount
            for e in pr.getstats()
            if "validate_python"
            in (e.code if isinstance(e.code, str) else e.code.co_name)
        )

    assert asyncio.run(_run_plug_stream_vp()) == 0

    pv_any: Any = passthrough_pv
    orig_vp = pv_any.validate_python
    vp_hits = 0

    def _spy_vp(value: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal vp_hits
        vp_hits += 1
        return orig_vp(value, *args, **kwargs)

    pv_any.validate_python = _spy_vp
    try:
        with TestClient(app_plug) as client_p:
            assert client_p.get("/plug-stream").status_code == 200
        assert vp_hits == 1
    finally:
        pv_any.validate_python = orig_vp
