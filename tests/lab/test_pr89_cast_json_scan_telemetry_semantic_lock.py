"""PR #89 Step 0 Semantic Lock: zero-runtime cast/GenericAlias, direct C JSON scan_once + CT scan, and NativeTelemetry dict-subscript."""

import asyncio
import cProfile
import gc
import json
from collections.abc import AsyncIterator, Iterator, Mapping, MutableMapping
from typing import Annotated, Any

import pytest
from fastapi import (
    APIRouter,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Header,
    Query,
    Request,
    WebSocket,
)
from fastapi.responses import StreamingResponse
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from fastapi.sse import EventSourceResponse
from pydantic import BaseModel
from starlette.datastructures import Headers, QueryParams
from starlette.requests import Request as StarletteRequest
from starlette.testclient import TestClient


class _UserPayload(BaseModel):
    full_name: str
    age: int


class _ItemOut(BaseModel):
    id: int
    label: str


def _http_scope(
    method: str,
    path: str,
    query: bytes = b"",
    headers: list[tuple[Any, Any]] | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    sc: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query,
        "headers": headers if headers is not None else [],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
        "root_path": "",
    }
    if extra:
        sc.update(extra)
    return sc


async def _call_asgi(
    app: FastAPI,
    scope: dict[str, Any],
    body: bytes = b"",
    on_receive: Any = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            if on_receive is not None:
                on_receive()
            return {"type": "http.request", "body": body, "more_body": False}
        await asyncio.Future()
        return {"type": "http.disconnect"}

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
            resp_headers = list(msg.get("headers", []))
        elif mtype == "http.response.body":
            b = msg.get("body", b"")
            if b:
                chunks.append(b)

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def test_pr89_header_cookie_query_and_concurrency_cast_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #1 (Slice 1): Fast header/cookie/query accessors, WS, monkeypatches, streaming & function-scope async-yield."""
    app = FastAPI()
    bearer = HTTPBearer(auto_error=False)
    api_key_hdr = APIKeyHeader(name="x-api-key", auto_error=False)

    async def dep_cached_prewarm(req: Request) -> str:
        # Force population of req._headers, req._cookies, req._query_params
        _ = req.headers.get("x-trace")
        _ = req.cookies.get("sid")
        _ = req.query_params.get("q")
        return "warm"

    async def dep_fn_yield() -> AsyncIterator[str]:
        yield "fn-db"

    @app.get("/auth-uncached")
    async def ep_auth_uncached(
        creds: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
        api_key: Annotated[str | None, Depends(api_key_hdr)],
        x_trace: Annotated[str | None, Header()] = None,
        sid: Annotated[str | None, Cookie()] = None,
        q: Annotated[str | None, Query()] = None,
    ) -> dict[str, Any]:
        return {
            "tok": creds.credentials if creds else None,
            "key": api_key,
            "trace": x_trace,
            "sid": sid,
            "q": q,
        }

    @app.get("/auth-cached")
    async def ep_auth_cached(
        _w: Annotated[str, Depends(dep_cached_prewarm)],
        api_key: Annotated[str | None, Depends(api_key_hdr)],
        sid: Annotated[str | None, Cookie()] = None,
        q: Annotated[str | None, Query()] = None,
        fn_db: Annotated[str, Depends(dep_fn_yield, scope="function")] = "",
    ) -> dict[str, Any]:
        return {"key": api_key, "sid": sid, "q": q, "fn_db": fn_db}

    @app.get("/stream-explicit")
    async def ep_stream_explicit() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"part-1|"
            yield b"part-2"

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/jsonl-sync")
    def ep_jsonl_sync() -> Iterator[_ItemOut]:
        yield _ItemOut(id=1, label="a")
        yield _ItemOut(id=2, label="b")

    @app.get("/sse", response_class=EventSourceResponse)
    async def ep_sse() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=10, label="ev")

    sub_router = APIRouter()

    @sub_router.get("/dyn/{item_id}")
    async def ep_dyn(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app.include_router(sub_router, prefix="/sub")

    @app.websocket("/ws-hdr")
    async def ws_hdr(
        ws: WebSocket,
        x_ws: Annotated[str | None, Header()] = None,
    ) -> None:
        await ws.accept()
        await ws.send_json({"x_ws": x_ws})
        await ws.close()

    client = TestClient(app)

    r1 = client.get(
        "/auth-uncached?q=hello",
        headers={
            "Authorization": "Bearer secret-tok",
            "x-api-key": "k-123",
            "x-trace": "t-9",
            "Cookie": "sid=s-42",
        },
    )
    assert r1.status_code == 200
    assert r1.json() == {
        "tok": "secret-tok",
        "key": "k-123",
        "trace": "t-9",
        "sid": "s-42",
        "q": "hello",
    }

    r2 = client.get(
        "/auth-cached?q=cached-q",
        headers={"x-api-key": "k-999", "x-trace": "t-1", "Cookie": "sid=s-77"},
    )
    assert r2.status_code == 200
    assert r2.json() == {
        "key": "k-999",
        "sid": "s-77",
        "q": "cached-q",
        "fn_db": "fn-db",
    }

    assert client.get("/stream-explicit").content == b"part-1|part-2"
    r_jsonl = client.get("/jsonl-sync")
    assert r_jsonl.status_code == 200
    lines = [json.loads(ln) for ln in r_jsonl.text.strip().splitlines()]
    assert lines == [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}]
    r_sse = client.get("/sse")
    assert r_sse.status_code == 200 and '"label":"ev"' in r_sse.text
    assert client.get("/sub/dyn/55").json() == {"item_id": 55}

    with client.websocket_connect("/ws-hdr", headers={"x-ws": "ws-val"}) as ws:
        assert ws.receive_json() == {"x_ws": "ws-val"}

    # Monkeypatched Headers.get / QueryParams.__init__ must still be respected
    orig_hdr_get = Headers.get
    hdr_calls = 0

    def _spy_hdr_get(self: Headers, key: str, default: Any = None) -> Any:
        nonlocal hdr_calls
        hdr_calls += 1
        return orig_hdr_get(self, key, default)

    with monkeypatch.context() as mp:
        mp.setattr(Headers, "get", _spy_hdr_get)
        r_mp = client.get(
            "/auth-uncached?q=mp",
            headers={"Authorization": "Bearer b", "x-api-key": "k", "x-trace": "t"},
        )
        assert r_mp.status_code == 200
        assert r_mp.json()["key"] == "k"
    assert hdr_calls > 0

    orig_qp_init = QueryParams.__init__
    qp_calls = 0

    def _spy_qp_init(self: QueryParams, *args: Any, **kwargs: Any) -> None:
        nonlocal qp_calls
        qp_calls += 1
        orig_qp_init(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(QueryParams, "__init__", _spy_qp_init)
        r_qp = client.get("/auth-uncached?q=spied")
        assert r_qp.status_code == 200 and r_qp.json()["q"] == "spied"
    assert qp_calls > 0


def test_pr89_json_body_scan_once_decoding_and_error_parity() -> None:
    """Lock #2 (Slice 2): JSON body edge cases (BOM/UTF-16/32/whitespace/scalars/errors/surrogates/Content-Type)."""
    app_strict = FastAPI(strict_content_type=True)
    app_lax = FastAPI(strict_content_type=False)

    for target_app in (app_strict, app_lax):

        @target_app.post("/user")
        async def ep_user(payload: _UserPayload) -> dict[str, Any]:
            return {"full_name": payload.full_name, "age": payload.age}

        @target_app.post("/any-json")
        async def ep_any(payload: Annotated[Any, Body()]) -> dict[str, Any]:
            return {"val": payload}

        @target_app.post("/list-json")
        async def ep_list(payload: list[int]) -> dict[str, Any]:
            return {"sum": sum(payload)}

    # 1. Valid compact object, list, leading/trailing whitespace, UTF-8 BOM, UTF-16LE/BE, UTF-32LE/BE
    compact = b'{"full_name":"Ada","age":36}'
    ct_json = [(b"content-type", b"application/json")]
    for raw_bytes in (
        compact,
        b"  \n\t" + compact,
        compact + b" \r\n\t",
        b"\xef\xbb\xbf" + compact,
        compact.decode("utf-8").encode("utf-16-le"),
        compact.decode("utf-8").encode("utf-16-be"),
        compact.decode("utf-8").encode("utf-32-le"),
        compact.decode("utf-8").encode("utf-32-be"),
    ):
        st, _, out = asyncio.run(
            _call_asgi(
                app_strict, _http_scope("POST", "/user", headers=ct_json), raw_bytes
            )
        )
        assert st == 200, f"Failed for {raw_bytes!r}: {st} {out!r}"
        assert json.loads(out) == {"full_name": "Ada", "age": 36}

    st_l, _, out_l = asyncio.run(
        _call_asgi(
            app_strict, _http_scope("POST", "/list-json", headers=ct_json), b"[1,2,3]"
        )
    )
    assert st_l == 200 and json.loads(out_l) == {"sum": 6}

    # 2. JSON scalar roots (int, str, null) and empty body
    for scalar_raw, expected in ((b"123", 123), (b'"hi"', "hi"), (b"null", None)):
        st_s, _, out_s = asyncio.run(
            _call_asgi(
                app_strict,
                _http_scope("POST", "/any-json", headers=ct_json),
                scalar_raw,
            )
        )
        assert st_s == 200 and json.loads(out_s) == {"val": expected}

    st_empty, _, _ = asyncio.run(
        _call_asgi(app_strict, _http_scope("POST", "/user", headers=ct_json), b"")
    )
    assert st_empty == 422

    # 3. Exact JSON syntax error & Extra data error fidelity (loc=("body", pos) + msg)
    for bad_json in (
        b"{",
        b'{"full_name":}',
        b'{"full_name":"Ada","age":36} extra',
        b"{\x00}",
        b'{"full_name":"Ada","age":36}\x00',
    ):
        try:
            json.loads(bad_json)
            pytest.fail(f"Expected JSONDecodeError for {bad_json!r}")
        except json.JSONDecodeError as ref_err:
            expected_pos = ref_err.pos
            expected_msg = ref_err.msg
        st_bad, _, out_bad = asyncio.run(
            _call_asgi(
                app_strict, _http_scope("POST", "/user", headers=ct_json), bad_json
            )
        )
        assert st_bad == 422
        detail = json.loads(out_bad)["detail"][0]
        assert detail["type"] == "json_invalid"
        assert detail["loc"] == ["body", expected_pos]
        assert detail["ctx"]["error"] == expected_msg

    # 4. Invalid UTF-8 bytes (small, mid-string, truncated multibyte, large 128KB) -> exact HTTP 400 payload
    for bad_utf8 in (
        b"{\xff}",
        b'{"full_name":"\x80\x81","age":1}',
        b'{"full_name":"\xe4\xb8","age":1}',
        b'{"full_name":"' + (b"a" * 131072) + b'\xff","age":1}',
    ):
        st_u, _, out_u = asyncio.run(
            _call_asgi(
                app_strict, _http_scope("POST", "/user", headers=ct_json), bad_utf8
            )
        )
        assert st_u == 400, (
            f"Expected 400 for invalid UTF-8 len={len(bad_utf8)}, got {st_u}"
        )
        assert out_u == b'{"detail":"There was an error parsing the body"}'

    # 4b. Oversized body (> max_body_size at app & route level, including invalid UTF-8 & multi-chunk) -> exact 413 b'Content Too Large'
    app_limit = FastAPI(max_body_size=64)

    @app_limit.post("/user")
    async def ep_user_limit(payload: _UserPayload) -> dict[str, Any]:
        return {"len": len(payload.full_name), "age": payload.age}

    app_route_limit = FastAPI()

    @app_route_limit.post("/route-lim", max_body_size=32)
    async def ep_route_limit(payload: _UserPayload) -> dict[str, Any]:
        return {"len": len(payload.full_name), "age": payload.age}

    oversized_body = b'{"full_name":"' + (b"x" * 200) + b'","age":1}'
    st_over, _, out_over = asyncio.run(
        _call_asgi(
            app_limit, _http_scope("POST", "/user", headers=ct_json), oversized_body
        )
    )
    assert st_over == 413 and out_over == b'{"detail":"Content Too Large"}'

    # With Content-Length header, AppBodyLimitMiddleware rejects directly with plain text
    st_over_cl, _, out_over_cl = asyncio.run(
        _call_asgi(
            app_limit,
            _http_scope(
                "POST",
                "/user",
                headers=[
                    *ct_json,
                    (b"content-length", str(len(oversized_body)).encode("ascii")),
                ],
            ),
            oversized_body,
        )
    )
    assert st_over_cl == 413 and out_over_cl == b"Content Too Large"

    oversized_bad_utf8 = b'{"full_name":"' + (b"x" * 200) + b'\xff","age":1}'
    st_over_u, _, out_over_u = asyncio.run(
        _call_asgi(
            app_limit, _http_scope("POST", "/user", headers=ct_json), oversized_bad_utf8
        )
    )
    assert st_over_u == 413 and out_over_u == b'{"detail":"Content Too Large"}'

    st_rlim, _, out_rlim = asyncio.run(
        _call_asgi(
            app_route_limit,
            _http_scope("POST", "/route-lim", headers=ct_json),
            b'{"full_name":"' + (b"y" * 40) + b'","age":1}',
        )
    )
    assert st_rlim == 413 and out_rlim == b'{"detail":"Content Too Large"}'

    async def _call_multichunk_over() -> tuple[int, bytes]:
        chunks_in = [b'{"full_name":"' + (b"z" * 30), (b"z" * 30) + b'","age":1}']
        idx = 0
        status = 0
        out_chunks: list[bytes] = []

        async def recv() -> dict[str, Any]:
            nonlocal idx
            if idx < len(chunks_in):
                c = chunks_in[idx]
                idx += 1
                return {
                    "type": "http.request",
                    "body": c,
                    "more_body": idx < len(chunks_in),
                }
            await asyncio.Future()
            return {"type": "http.disconnect"}

        async def snd(msg: MutableMapping[str, Any]) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = int(msg["status"])
            elif msg["type"] == "http.response.body" and msg.get("body"):
                out_chunks.append(msg["body"])

        await app_limit(_http_scope("POST", "/user", headers=ct_json), recv, snd)
        return status, b"".join(out_chunks)

    st_mc, out_mc = asyncio.run(_call_multichunk_over())
    assert st_mc == 413 and out_mc == b'{"detail":"Content Too Large"}'

    large_valid = b'{"full_name":"' + (b"A" * 262144) + b'","age":42}'
    st_big, _, out_big = asyncio.run(
        _call_asgi(
            app_strict, _http_scope("POST", "/user", headers=ct_json), large_valid
        )
    )
    assert st_big == 200 and json.loads(out_big) == {
        "full_name": "A" * 262144,
        "age": 42,
    }

    # 5. Content-Type variations & duplicate headers (first wins) & strict vs lax
    for ct_val in (
        b"application/json",
        b"application/json; charset=utf-8",
        b"application/problem+json",
        b"APPLICATION/JSON",
    ):
        st_c, _, out_c = asyncio.run(
            _call_asgi(
                app_strict,
                _http_scope("POST", "/user", headers=[(b"content-type", ct_val)]),
                compact,
            )
        )
        assert st_c == 200 and json.loads(out_c) == {"full_name": "Ada", "age": 36}

    # Duplicate content-type: first wins (json first -> 200; text/plain first -> 422 under strict)
    st_dup_ok, _, _ = asyncio.run(
        _call_asgi(
            app_strict,
            _http_scope(
                "POST",
                "/user",
                headers=[
                    (b"content-type", b"application/json"),
                    (b"content-type", b"text/plain"),
                ],
            ),
            compact,
        )
    )
    assert st_dup_ok == 200
    st_dup_bad, _, _ = asyncio.run(
        _call_asgi(
            app_strict,
            _http_scope(
                "POST",
                "/user",
                headers=[
                    (b"content-type", b"text/plain"),
                    (b"content-type", b"application/json"),
                ],
            ),
            compact,
        )
    )
    assert st_dup_bad == 422

    # Missing content-type: strict -> 422, lax -> 200
    st_miss_strict, _, _ = asyncio.run(
        _call_asgi(app_strict, _http_scope("POST", "/user", headers=[]), compact)
    )
    assert st_miss_strict == 422
    st_miss_lax, _, out_miss_lax = asyncio.run(
        _call_asgi(app_lax, _http_scope("POST", "/user", headers=[]), compact)
    )
    assert st_miss_lax == 200 and json.loads(out_miss_lax) == {
        "full_name": "Ada",
        "age": 36,
    }

    # Non-bytes unrelated header value: Starlette Headers ignores non-matching header values when looking up content-type
    st_unrel, _, out_unrel = asyncio.run(
        _call_asgi(
            app_strict,
            _http_scope(
                "POST",
                "/user",
                headers=[
                    (b"x-other", "not-bytes"),
                    (b"content-type", b"application/json"),
                ],
            ),
            compact,
        )
    )
    assert st_unrel == 200 and json.loads(out_unrel) == {"full_name": "Ada", "age": 36}


def test_pr89_json_decode_and_header_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #3 (Slice 2): Monkeypatching json.loads, detect_encoding, _default_decoder, scan_once, JSONDecoder, Request.body/json/headers."""
    import starlette.requests as starlette_requests

    app = FastAPI()

    @app.post("/item")
    async def ep_item(payload: _UserPayload) -> dict[str, Any]:
        return {"name": payload.full_name, "age": payload.age}

    ct_json = [(b"content-type", b"application/json")]
    raw = b'{"full_name":"Grace","age":85}'

    # Warm up route first
    st0, _, out0 = asyncio.run(
        _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
    )
    assert st0 == 200 and json.loads(out0) == {"name": "Grace", "age": 85}

    # 1. json.loads
    orig_loads = json.loads
    loads_hits = 0

    def _spy_loads(s: Any, *a: Any, **kw: Any) -> Any:
        nonlocal loads_hits
        loads_hits += 1
        return orig_loads(s, *a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(json, "loads", _spy_loads)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert loads_hits == 1

    # 2. json.detect_encoding
    orig_det = json.detect_encoding
    det_hits = 0

    def _spy_det(b: bytes) -> str:
        nonlocal det_hits
        det_hits += 1
        return orig_det(b)

    with monkeypatch.context() as mp:
        mp.setattr(json, "detect_encoding", _spy_det)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert det_hits == 1

    # 3. json._default_decoder replacement
    dec_hits = 0

    class _SpyDecoder(json.JSONDecoder):
        def decode(self, s: str, _w: Any = None) -> Any:
            nonlocal dec_hits
            dec_hits += 1
            return super().decode(s)

    with monkeypatch.context() as mp:
        mp.setattr(json, "_default_decoder", _SpyDecoder())
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert dec_hits == 1

    # 4. json._default_decoder.scan_once replacement
    json_mod: Any = json
    default_decoder: Any = json_mod._default_decoder
    orig_scan = default_decoder.scan_once
    scan_hits = 0

    def _spy_scan(s: str, idx: int) -> tuple[Any, int]:
        nonlocal scan_hits
        scan_hits += 1
        res_scan: tuple[Any, int] = orig_scan(s, idx)
        return res_scan

    with monkeypatch.context() as mp:
        mp.setattr(default_decoder, "scan_once", _spy_scan)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert scan_hits == 1

    # 5. json.JSONDecoder.decode & raw_decode class monkeypatches
    orig_decode = json.JSONDecoder.decode
    cls_dec_hits = 0

    def _spy_cls_decode(self: json.JSONDecoder, s: str, *a: Any, **kw: Any) -> Any:
        nonlocal cls_dec_hits
        cls_dec_hits += 1
        return orig_decode(self, s, *a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(json.JSONDecoder, "decode", _spy_cls_decode)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert cls_dec_hits == 1

    orig_raw_dec = json.JSONDecoder.raw_decode
    cls_raw_hits = 0

    def _spy_cls_raw(self: json.JSONDecoder, s: str, idx: int = 0) -> tuple[Any, int]:
        nonlocal cls_raw_hits
        cls_raw_hits += 1
        return orig_raw_dec(self, s, idx)

    with monkeypatch.context() as mp:
        mp.setattr(json.JSONDecoder, "raw_decode", _spy_cls_raw)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert cls_raw_hits == 1

    # 6. starlette.requests.json monkeypatch
    sr_hits = 0

    class _SpyJsonMod:
        @staticmethod
        def loads(data: Any) -> Any:
            nonlocal sr_hits
            sr_hits += 1
            return orig_loads(data)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_requests, "json", _SpyJsonMod)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert sr_hits == 1

    # 7. Request.body & Request.json monkeypatch
    orig_req_body = StarletteRequest.body
    rb_hits = 0

    async def _spy_req_body(self: StarletteRequest) -> bytes:
        nonlocal rb_hits
        rb_hits += 1
        return await orig_req_body(self)

    with monkeypatch.context() as mp:
        mp.setattr(StarletteRequest, "body", _spy_req_body)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert rb_hits >= 1

    orig_req_json = StarletteRequest.json
    rj_hits = 0

    async def _spy_req_json(self: StarletteRequest) -> Any:
        nonlocal rj_hits
        rj_hits += 1
        return await orig_req_json(self)

    with monkeypatch.context() as mp:
        mp.setattr(StarletteRequest, "json", _spy_req_json)
        st, _, _ = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/item", headers=ct_json), raw)
        )
        assert st == 200
    assert rj_hits == 1

    # 8. TOCTOU: Request.headers patched DURING await receive() must still be observed
    hdr_toctou_hits = 0
    req_cls: Any = StarletteRequest
    orig_req_headers: Any = req_cls.headers
    orig_req_headers_fget = orig_req_headers.fget
    assert orig_req_headers_fget is not None

    with monkeypatch.context() as mp:

        def _patch_during_recv() -> None:
            def _getter(self: StarletteRequest) -> Headers:
                nonlocal hdr_toctou_hits
                hdr_toctou_hits += 1
                res_hdr: Headers = orig_req_headers_fget(self)
                return res_hdr

            mp.setattr(StarletteRequest, "headers", property(_getter))

        st, _, _ = asyncio.run(
            _call_asgi(
                app,
                _http_scope("POST", "/item", headers=ct_json),
                raw,
                on_receive=_patch_during_recv,
            )
        )
        assert st == 200
    assert hdr_toctou_hits >= 1


def test_pr89_telemetry_config_and_gc_zero_leak_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #4 (Slice 3 + Memory): NativeTelemetry dict/Mapping/partial config, env mutation, sub-app scope, and zero GC cycles."""
    app_default = FastAPI()

    @app_default.get("/ping")
    async def ep_ping() -> dict[str, bool]:
        return {"ok": True}

    @app_default.post("/u")
    async def ep_u(p: _UserPayload) -> dict[str, Any]:
        return {"n": p.full_name, "a": p.age}

    @app_default.get("/sse-gc", response_class=EventSourceResponse)
    async def ep_sse_gc() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=1, label="gc")

    # 1. Default FastAPI() disabled telemetry fast path
    assert app_default._native_telemetry.enabled() is False
    st, _, out = asyncio.run(_call_asgi(app_default, _http_scope("GET", "/ping")))
    assert st == 200 and json.loads(out) == {"ok": True}

    # 2. Explicitly disabled telemetry config
    app_off = FastAPI(telemetry={"tracing": False, "metrics": False, "logs": False})
    assert app_off._native_telemetry.enabled() is False

    # 3. Partial/mutated dict config (missing key) must not raise KeyError
    app_partial = FastAPI()
    partial_cfg: Any = {"tracing": True}  # missing metrics/logs/providers
    app_partial._native_telemetry.config = partial_cfg
    assert app_partial._native_telemetry.enabled() is False

    # 4. Custom Mapping replacing config must work cleanly
    class _CustomMapping(Mapping[str, Any]):
        def __init__(self, data: dict[str, Any]) -> None:
            self._d = data

        def __getitem__(self, k: str) -> Any:
            return self._d[k]

        def __iter__(self) -> Iterator[str]:
            return iter(self._d)

        def __len__(self) -> int:
            return len(self._d)

    app_map = FastAPI()
    custom_cfg: Any = _CustomMapping({"tracing": True, "metrics": True, "logs": True})
    app_map._native_telemetry.config = custom_cfg
    assert app_map._native_telemetry.enabled() is False

    # 5. Runtime env var mutation after warmup (OTEL_PYTHON_TRACER_PROVIDER) -- restore OTel globals cleanly!
    import opentelemetry.trace as otel_trace

    otel_trace_any: Any = otel_trace
    orig_tp = otel_trace_any._TRACER_PROVIDER
    orig_done = otel_trace_any._TRACER_PROVIDER_SET_ONCE._done
    with monkeypatch.context() as mp:
        mp.setenv("OTEL_PYTHON_TRACER_PROVIDER", "sdk_tracer_provider")
        mp.setattr(otel_trace_any, "_TRACER_PROVIDER", orig_tp)
        mp.setattr(otel_trace_any._TRACER_PROVIDER_SET_ONCE, "_done", orig_done)
        # Calling enabled() checks env; must not crash and must return bool
        res_env = app_default._native_telemetry.enabled()
        assert isinstance(res_env, bool)

    # 6. Pre-populated "fastapi.telemetry" in scope (e.g., parent app mounted sub-app)
    sub_app = FastAPI()

    @sub_app.get("/inside")
    async def ep_inside() -> dict[str, str]:
        return {"loc": "sub"}

    st_sub, _, out_sub = asyncio.run(
        _call_asgi(
            sub_app,
            _http_scope("GET", "/inside", extra={"fastapi.telemetry": None}),
        )
    )
    assert st_sub == 200 and json.loads(out_sub) == {"loc": "sub"}

    # 7. Zero reference cycles across GET + POST JSON + SSE
    async def _gc_check() -> int:
        ct = [(b"content-type", b"application/json")]
        body = b'{"full_name":"GC","age":1}'
        for _ in range(5):
            assert (await _call_asgi(app_default, _http_scope("GET", "/ping")))[
                0
            ] == 200
            assert (
                await _call_asgi(
                    app_default, _http_scope("POST", "/u", headers=ct), body
                )
            )[0] == 200
            assert (await _call_asgi(app_default, _http_scope("GET", "/sse-gc")))[
                0
            ] == 200
        gc.collect()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for _ in range(25):
                assert (await _call_asgi(app_default, _http_scope("GET", "/ping")))[
                    0
                ] == 200
                assert (
                    await _call_asgi(
                        app_default, _http_scope("POST", "/u", headers=ct), body
                    )
                )[0] == 200
                assert (await _call_asgi(app_default, _http_scope("GET", "/sse-gc")))[
                    0
                ] == 200
            return gc.collect()
        finally:
            if was_enabled:
                gc.enable()

    assert asyncio.run(_gc_check()) == 0


def test_pr89_slice1_zero_cast_cprofile_lock() -> None:
    """Lock #5a (Slice 1): Deterministic cProfile verification of zero typing.cast & GenericAlias on 200-route GET & POST."""
    from benchmarks.lab.bench_uvicorn_realistic import (
        _REQ_HEADERS,
        WORKLOAD_MANIFEST,
        build_realistic_app,
    )

    real_app = build_realistic_app()
    req_hdrs = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in _REQ_HEADERS.items()
    ]
    w_user = WORKLOAD_MANIFEST[0]
    w_post = WORKLOAD_MANIFEST[1]
    post_hdrs = [*req_hdrs, (b"content-type", b"application/json")]
    post_body = json.dumps(w_post.json_body).encode("utf-8")

    async def _prof_get_and_post() -> tuple[dict[str, int], dict[str, int]]:
        st0, _, _ = await _call_asgi(
            real_app, _http_scope(w_user.method, w_user.path, b"", req_hdrs)
        )
        assert st0 == 200
        st1, _, _ = await _call_asgi(
            real_app,
            _http_scope(w_post.method, w_post.path, b"", post_hdrs),
            post_body,
        )
        assert st1 in (200, 201)

        pr_get = cProfile.Profile()
        pr_get.enable()
        for _ in range(20):
            st, _, _ = await _call_asgi(
                real_app, _http_scope(w_user.method, w_user.path, b"", req_hdrs)
            )
            assert st == 200
        pr_get.disable()
        get_hits: dict[str, int] = {}
        for entry in pr_get.getstats():
            c_obj = entry.code
            if not isinstance(c_obj, str):
                fn = c_obj.co_filename.replace("\\", "/").rsplit("/", 1)[-1]
                qual = f"{fn}:{c_obj.co_name}"
                if qual in ("typing.py:cast", "abc.py:__class_getitem__"):
                    get_hits[qual] = get_hits.get(qual, 0) + entry.callcount

        pr_post = cProfile.Profile()
        pr_post.enable()
        for _ in range(20):
            st, _, _ = await _call_asgi(
                real_app,
                _http_scope(w_post.method, w_post.path, b"", post_hdrs),
                post_body,
            )
            assert st in (200, 201)
        pr_post.disable()
        post_hits: dict[str, int] = {}
        for entry in pr_post.getstats():
            c_obj = entry.code
            if not isinstance(c_obj, str):
                fn = c_obj.co_filename.replace("\\", "/").rsplit("/", 1)[-1]
                qual = f"{fn}:{c_obj.co_name}"
                if qual in ("typing.py:cast", "abc.py:__class_getitem__"):
                    post_hits[qual] = post_hits.get(qual, 0) + entry.callcount
        return get_hits, post_hits

    get_hits, post_hits = asyncio.run(_prof_get_and_post())
    assert get_hits.get("typing.py:cast", 0) == 0, f"GET still called cast: {get_hits}"
    assert get_hits.get("abc.py:__class_getitem__", 0) == 0, (
        f"GET still called __class_getitem__: {get_hits}"
    )
    assert post_hits.get("typing.py:cast", 0) == 0, (
        f"POST still called cast: {post_hits}"
    )
    assert post_hits.get("abc.py:__class_getitem__", 0) == 0, (
        f"POST still called __class_getitem__: {post_hits}"
    )


def test_pr89_slice2_direct_json_scan_cprofile_lock() -> None:
    """Lock #5b (Slice 2): Deterministic cProfile verification of 0 json.loads/detect_encoding/decode/raw_decode on 200-route POST."""
    from benchmarks.lab.bench_uvicorn_realistic import (
        _REQ_HEADERS,
        WORKLOAD_MANIFEST,
        build_realistic_app,
    )

    real_app = build_realistic_app()
    req_hdrs = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in _REQ_HEADERS.items()
    ]
    w_post = WORKLOAD_MANIFEST[1]
    post_hdrs = [*req_hdrs, (b"content-type", b"application/json")]
    post_body = json.dumps(w_post.json_body).encode("utf-8")

    async def _prof_post() -> dict[str, int]:
        st0, _, _ = await _call_asgi(
            real_app,
            _http_scope(w_post.method, w_post.path, b"", post_hdrs),
            post_body,
        )
        assert st0 in (200, 201)
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(20):
            st, _, _ = await _call_asgi(
                real_app,
                _http_scope(w_post.method, w_post.path, b"", post_hdrs),
                post_body,
            )
            assert st in (200, 201)
        pr.disable()
        hits: dict[str, int] = {}
        for entry in pr.getstats():
            c_obj = entry.code
            if not isinstance(c_obj, str):
                fn = c_obj.co_filename.replace("\\", "/").rsplit("/", 1)[-1]
                qual = f"{fn}:{c_obj.co_name}"
                if qual in (
                    "__init__.py:loads",
                    "__init__.py:detect_encoding",
                    "decoder.py:decode",
                    "decoder.py:raw_decode",
                ):
                    hits[qual] = hits.get(qual, 0) + entry.callcount
        return hits

    hits = asyncio.run(_prof_post())
    assert hits.get("__init__.py:loads", 0) == 0, f"POST called json.loads: {hits}"
    assert hits.get("__init__.py:detect_encoding", 0) == 0, (
        f"POST called detect_encoding: {hits}"
    )
    assert hits.get("decoder.py:decode", 0) == 0, (
        f"POST called JSONDecoder.decode: {hits}"
    )
    assert hits.get("decoder.py:raw_decode", 0) == 0, (
        f"POST called JSONDecoder.raw_decode: {hits}"
    )


def test_pr89_slice2_gate2_toctou_json_loads_and_decoder_class_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #6 (Slice 2 Gate-2): Mid-json.loads Request.headers/Headers TOCTOU mutation & _default_decoder.__class__ swap."""
    from fastapi import HTTPException

    app = FastAPI()

    @app.post("/echo-lazy")
    async def ep_echo_lazy(
        payload: _UserPayload,
        x_test: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"name": payload.full_name, "x_test": x_test}

    ct_json = [(b"content-type", b"application/json")]
    raw = b'{"full_name":"Ada","age":36}'

    # Warm route first
    st0, _, out0 = asyncio.run(
        _call_asgi(app, _http_scope("POST", "/echo-lazy", headers=ct_json), raw)
    )
    assert st0 == 200 and json.loads(out0) == {"name": "Ada", "x_test": None}

    # 1. Mid-json.loads Request.headers patch raising HTTPException(401) must return 401 with calls == 1 & stacks materialized!
    orig_loads = json.loads
    hdr_calls = 0
    seen_stacks: list[tuple[bool, bool, bool]] = []

    with monkeypatch.context() as mp:

        def _raising_headers(req_self: StarletteRequest) -> Headers:
            nonlocal hdr_calls
            hdr_calls += 1
            seen_stacks.append(
                (
                    "fastapi_inner_astack" in req_self.scope,
                    "fastapi_function_astack" in req_self.scope,
                    "fastapi_middleware_astack" in req_self.scope,
                )
            )
            raise HTTPException(status_code=401, detail="hdr-denied")

        def _loads_patches_headers(data: Any, *a: Any, **kw: Any) -> Any:
            mp.setattr(StarletteRequest, "headers", property(_raising_headers))
            return orig_loads(data, *a, **kw)

        mp.setattr(json, "loads", _loads_patches_headers)
        st_401, _, out_401 = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/echo-lazy", headers=ct_json), raw)
        )
    assert st_401 == 401, f"Expected 401, got {st_401} {out_401!r}"
    assert json.loads(out_401) == {"detail": "hdr-denied"}
    assert hdr_calls == 1, f"Expected single Request.headers call, got {hdr_calls}"
    assert seen_stacks == [(True, True, True)], (
        f"Lazy stacks were NOT materialized before patched Request.headers: {seen_stacks}"
    )

    # 2. Mid-json.loads Request.headers patch on 422 validation error (no double call) + stacks materialized
    hdr_calls_422 = 0
    seen_stacks_422: list[tuple[bool, bool, bool]] = []
    bad_age_raw = b'{"full_name":"Ada","age":"not-an-int"}'

    with monkeypatch.context() as mp:

        def _custom_headers_422(req_self: StarletteRequest) -> Headers:
            nonlocal hdr_calls_422
            hdr_calls_422 += 1
            seen_stacks_422.append(
                (
                    "fastapi_inner_astack" in req_self.scope,
                    "fastapi_function_astack" in req_self.scope,
                    "fastapi_middleware_astack" in req_self.scope,
                )
            )
            return Headers({"x-test": "patched"})

        def _loads_patches_headers_422(data: Any, *a: Any, **kw: Any) -> Any:
            mp.setattr(StarletteRequest, "headers", property(_custom_headers_422))
            return orig_loads(data, *a, **kw)

        mp.setattr(json, "loads", _loads_patches_headers_422)
        st_422, _, _ = asyncio.run(
            _call_asgi(
                app, _http_scope("POST", "/echo-lazy", headers=ct_json), bad_age_raw
            )
        )
    assert st_422 == 422
    assert seen_stacks_422 == [(True, True, True), (True, True, True)], (
        f"Lazy stacks unmaterialized on 422: {seen_stacks_422}"
    )
    # 1 call for body content-type materialization + 1 call for x_test Header() extraction (0 extra calls in 422 handler!)
    assert hdr_calls_422 == 2, (
        f"Unexpected Request.headers call count on 422: {hdr_calls_422}"
    )

    # 3. Runtime json._default_decoder.__class__ swap must NOT be bypassed by direct C scan_once
    json_mod: Any = json
    default_decoder: Any = json_mod._default_decoder
    orig_cls = default_decoder.__class__
    swap_hits = 0

    class _SwappedJSONDecoder(json.JSONDecoder):
        def decode(self, s: str, _w: Any = None) -> Any:
            nonlocal swap_hits
            swap_hits += 1
            return super().decode(s)

    try:
        default_decoder.__class__ = _SwappedJSONDecoder
        st_sw, _, out_sw = asyncio.run(
            _call_asgi(app, _http_scope("POST", "/echo-lazy", headers=ct_json), raw)
        )
    finally:
        default_decoder.__class__ = orig_cls
    assert st_sw == 200 and json.loads(out_sw)["name"] == "Ada"
    assert swap_hits == 1, f"_default_decoder.__class__ swap bypassed: {swap_hits}"


def test_pr89_slice3_telemetry_zero_dict_get_cprofile_lock() -> None:
    """Lock #5c (Slice 3): Deterministic cProfile verification of 0 dict.get calls inside NativeTelemetry.enabled()."""
    app = FastAPI()
    pr = cProfile.Profile()
    pr.enable()
    for _ in range(50):
        assert app._native_telemetry.enabled() is False
    pr.disable()
    dict_get_calls = sum(
        e.callcount
        for e in pr.getstats()
        if isinstance(e.code, str) and "method 'get' of 'dict'" in e.code
    )
    assert dict_get_calls == 0, (
        f"NativeTelemetry.enabled() still called dict.get {dict_get_calls}x"
    )
