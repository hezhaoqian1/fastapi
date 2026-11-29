import asyncio
import cProfile
import datetime
import decimal
import enum
import json
import pstats
import uuid
from collections.abc import AsyncIterator, MutableMapping
from typing import Any

import fastapi.exception_handlers as eh_mod
import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from pydantic import BaseModel, field_validator
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse


class _OrderIn(BaseModel):
    item: str
    qty: int

    @field_validator("qty")
    @classmethod
    def check_positive(cls, v: int) -> int:
        if v < 0:
            raise ValueError("qty must be non-negative")
        return v


class _Color(enum.Enum):
    RED = "red"


class _StrColor(enum.StrEnum):
    BLUE = "blue"


def test_direct_body_read_skips_request_stream_asyncgen_and_preserves_cache() -> None:
    app = FastAPI()
    seen_body_later: list[bytes] = []
    seen_stream_later: list[list[bytes]] = []

    @app.post("/orders")
    async def create_order(order: _OrderIn, request: Request) -> dict[str, Any]:
        # Subsequent request.body() and request.stream() must work identically
        seen_body_later.append(await request.body())
        chunks: list[bytes] = []
        async for chunk in request.stream():
            chunks.append(chunk)
        seen_stream_later.append(chunks)
        return {"item": order.item, "qty": order.qty}

    payload = b'{"item":"book","qty":3}'

    async def _run_one() -> None:
        sent = False

        async def receive() -> dict[str, Any]:
            nonlocal sent
            if not sent:
                sent = True
                return {"type": "http.request", "body": payload, "more_body": False}
            return {"type": "http.disconnect"}

        messages: list[MutableMapping[str, Any]] = []

        async def send(msg: MutableMapping[str, Any]) -> None:
            messages.append(msg)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/orders",
            "raw_path": b"/orders",
            "query_string": b"",
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(payload)).encode()),
            ],
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }
        await app(scope, receive, send)
        assert messages[0]["status"] == 200
        assert json.loads(messages[1]["body"]) == {"item": "book", "qty": 3}

    async def _run_asgi(n: int) -> None:
        for _ in range(n):
            await _run_one()

    asyncio.run(_run_asgi(2))
    seen_body_later.clear()
    seen_stream_later.clear()

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_asgi(30))
    finally:
        pr.disable()

    assert len(seen_body_later) == 30
    assert all(b == payload for b in seen_body_later)
    assert all(c == [payload, b""] for c in seen_stream_later)

    ps: Any = pstats.Stats(pr)
    body_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "starlette" in filename and "requests.py" in filename and funcname == "body":
            body_calls += nc
    # Only the explicit `await request.body()` inside the endpoint (30 calls) should run,
    # NOT an additional 30 calls from FastAPI's get_request_handler body read.
    assert body_calls == 30, f"Expected 30 Request.body calls, got {body_calls}"


def test_direct_body_read_edge_cases_multichunk_empty_disconnect_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    disconnect_exc: list[BaseException | None] = []
    disconnected_flags: list[bool] = []

    @app.exception_handler(StarletteHTTPException)
    async def _capture_http(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        disconnect_exc.append(exc.__cause__)
        disconnected_flags.append(request._is_disconnected)
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.post("/orders")
    async def create_order(order: _OrderIn | None = None) -> dict[str, Any]:
        return {"order": order.model_dump() if order is not None else None}

    @app.post("/raw")
    async def create_raw(request: Request, order: _OrderIn) -> dict[str, Any]:
        return {"len": len(await request.body()), "item": order.item}

    async def _call_raw(
        path: str,
        frames: list[dict[str, Any]],
        headers: list[tuple[bytes, bytes]] | None = None,
    ) -> tuple[int, bytes]:
        idx = 0

        async def receive() -> dict[str, Any]:
            nonlocal idx
            frame = frames[idx]
            idx += 1
            return frame

        msgs: list[MutableMapping[str, Any]] = []

        async def send(msg: MutableMapping[str, Any]) -> None:
            msgs.append(msg)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": headers or [(b"content-type", b"application/json")],
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }
        await app(scope, receive, send)
        return msgs[0]["status"], msgs[1]["body"]

    # 1. Multi-chunk + empty intermediate chunk + non-bytes bytearray chunk
    st, body = asyncio.run(
        _call_raw(
            "/raw",
            [
                {"type": "http.request", "body": b'{"item":', "more_body": True},
                {"type": "http.request", "body": b"", "more_body": True},
                {
                    "type": "http.request",
                    "body": bytearray(b'"pen","qty":5}'),
                    "more_body": False,
                },
            ],
        )
    )
    assert st == 200
    assert json.loads(body) == {"len": 22, "item": "pen"}

    # 2. Single-chunk bytearray body converts cleanly to exact bytes
    st_ba, body_ba = asyncio.run(
        _call_raw(
            "/raw",
            [
                {
                    "type": "http.request",
                    "body": bytearray(b'{"item":"cup","qty":1}'),
                    "more_body": False,
                }
            ],
        )
    )
    assert st_ba == 200
    assert json.loads(body_ba) == {"len": 22, "item": "cup"}

    # 3. Empty body
    st_empty, body_empty = asyncio.run(
        _call_raw(
            "/orders",
            [{"type": "http.request", "body": b"", "more_body": False}],
        )
    )
    assert st_empty == 200
    assert json.loads(body_empty) == {"order": None}

    # 4. ClientDisconnect mid-stream returns 400 with ClientDisconnect cause and sets _is_disconnected
    st_dc, _ = asyncio.run(
        _call_raw(
            "/orders",
            [
                {"type": "http.request", "body": b'{"item":', "more_body": True},
                {"type": "http.disconnect"},
            ],
        )
    )
    assert st_dc == 400
    assert isinstance(disconnect_exc[-1], ClientDisconnect)
    assert disconnected_flags[-1] is True

    # 5. Monkeypatching Request.stream falls back cleanly
    stream_hits: list[bool] = []
    orig_stream = Request.stream

    async def spy_stream(self: Request) -> AsyncIterator[bytes]:
        stream_hits.append(True)
        async for chunk in orig_stream(self):
            yield chunk

    monkeypatch.setattr(Request, "stream", spy_stream)
    with TestClient(app) as client:
        r = client.post("/orders", json={"item": "hat", "qty": 2})
        assert r.status_code == 200
        assert r.json() == {"order": {"item": "hat", "qty": 2}}
    assert len(stream_hits) == 1
    monkeypatch.undo()


def test_fast_422_handler_skips_jsonable_encoder_for_pure_json_and_matches_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.post("/orders")
    async def create_order(order: _OrderIn) -> dict[str, Any]:
        return order.model_dump()

    # 1. Pure-JSON 422 error skips jsonable_encoder and matches baseline bytes identically
    pure_errors: list[dict[str, Any]] = [
        {
            "type": "int_parsing",
            "loc": ("body", "qty"),
            "msg": "Input should be a valid integer — 中文🎉",
            "input": "not-an-int",
            "ctx": {"nested": [1, 2.5, True, False, None, {"k": "v"}]},
        }
    ]
    exc_pure = RequestValidationError(pure_errors)
    expected_pure = JSONResponse(
        status_code=422,
        content={"detail": eh_mod.jsonable_encoder(exc_pure.errors())},
    )

    dummy_req = Request({"type": "http", "headers": [], "method": "POST", "path": "/"})
    pr = cProfile.Profile()
    pr.enable()
    try:
        for _ in range(40):
            resp = asyncio.run(
                eh_mod.request_validation_exception_handler(dummy_req, exc_pure)
            )
    finally:
        pr.disable()

    assert type(resp) is JSONResponse
    assert resp.status_code == 422
    assert resp.body == expected_pure.body
    assert resp.raw_headers == expected_pure.raw_headers
    assert dict(resp.headers) == dict(expected_pure.headers)

    ps: Any = pstats.Stats(pr)
    je_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "encoders.py" in filename and funcname == "jsonable_encoder":
            je_calls += nc
    assert je_calls == 0, (
        f"Expected 0 jsonable_encoder calls on pure JSON, got {je_calls}"
    )

    # 2. Complex / non-JSON / _sa-prefixed errors match byte-for-byte with fallback
    complex_errors: list[dict[str, Any]] = [
        {
            "type": "value_error",
            "loc": ("body", "qty"),
            "msg": "Value error, qty must be non-negative",
            "input": -1,
            "ctx": {
                "error": ValueError("qty must be non-negative"),
                "raw": b"bytes-val",
                "dec": decimal.Decimal("12.34"),
                "uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
                "dt": datetime.datetime(2026, 1, 2, 3, 4, 5),
                "enum": _Color.RED,
                "str_enum": _StrColor.BLUE,
                "_sa_instance_state": "must-be-stripped",
            },
        }
    ]
    exc_complex = RequestValidationError(complex_errors)
    expected_complex = JSONResponse(
        status_code=422,
        content={"detail": eh_mod.jsonable_encoder(exc_complex.errors())},
    )
    resp_complex = asyncio.run(
        eh_mod.request_validation_exception_handler(dummy_req, exc_complex)
    )
    assert resp_complex.body == expected_complex.body
    assert b"_sa_instance_state" not in resp_complex.body
    assert resp_complex.raw_headers == expected_complex.raw_headers

    # 3. NaN still raises ValueError under allow_nan=False
    exc_nan = RequestValidationError(
        [{"type": "err", "loc": ("body",), "msg": "bad", "input": float("nan")}]
    )
    with pytest.raises(ValueError, match="Out of range float"):
        asyncio.run(eh_mod.request_validation_exception_handler(dummy_req, exc_nan))

    # 4. End-to-end ValueError from Pydantic validator returns exact 422 JSON
    with TestClient(app) as client:
        r = client.post("/orders", json={"item": "book", "qty": -5})
        assert r.status_code == 422
        data = r.json()
        assert data["detail"][0]["type"] == "value_error"
        assert "qty must be non-negative" in data["detail"][0]["msg"]

    # 5. Monkeypatching jsonable_encoder or JSONResponse.render falls back cleanly
    je_hits: list[bool] = []
    orig_je = eh_mod.jsonable_encoder

    def spy_je(*args: Any, **kwargs: Any) -> Any:
        je_hits.append(True)
        return orig_je(*args, **kwargs)

    monkeypatch.setattr(eh_mod, "jsonable_encoder", spy_je)
    resp_mp = asyncio.run(
        eh_mod.request_validation_exception_handler(dummy_req, exc_pure)
    )
    assert resp_mp.body == expected_pure.body
    assert len(je_hits) == 1
    monkeypatch.undo()

    render_hits: list[bool] = []
    orig_render = JSONResponse.render

    def spy_render(self: JSONResponse, content: Any) -> bytes:
        render_hits.append(True)
        return orig_render(self, content)

    monkeypatch.setattr(JSONResponse, "render", spy_render)
    resp_mp2 = asyncio.run(
        eh_mod.request_validation_exception_handler(dummy_req, exc_pure)
    )
    assert resp_mp2.body == expected_pure.body
    assert len(render_hits) == 1
    monkeypatch.undo()

    dumps_hits: list[bool] = []
    orig_dumps = json.dumps

    def spy_dumps(*args: Any, **kwargs: Any) -> str:
        dumps_hits.append(True)
        return orig_dumps(*args, **kwargs)

    monkeypatch.setattr(json, "dumps", spy_dumps)
    resp_mp3 = asyncio.run(
        eh_mod.request_validation_exception_handler(dummy_req, exc_pure)
    )
    assert resp_mp3.body == expected_pure.body
    assert len(dumps_hits) == 1
    monkeypatch.undo()
