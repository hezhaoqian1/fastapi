import asyncio
import cProfile
import gc
import json
import pstats
import subprocess
import sys
import tracemalloc
import weakref
from collections.abc import AsyncIterator
from http import HTTPStatus
from typing import Annotated, Any

import pytest
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket
from fastapi import applications as apps_mod
from fastapi import exception_handlers as eh_mod
from fastapi import routing as routing_mod
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer
from fastapi.testclient import TestClient
from pydantic import BaseModel, field_validator
from starlette import _exception_handler as starlette_exc_handler_mod
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import HTTPConnection
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send


async def _raw_asgi_http(
    app: ASGIApp,
    path: str,
    *,
    method: str = "GET",
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": query_string,
        "root_path": "",
        "headers": list(headers or []),
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent_body = False
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> Message:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        nonlocal status, resp_headers
        if message["type"] == "http.response.start":
            status = int(message["status"])
            resp_headers = list(message["headers"])
        elif message["type"] == "http.response.body":
            chunks.append(bytes(message.get("body", b"")))

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def _expected_http_exc_wire(
    exc: StarletteHTTPException,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    eh_any: Any = eh_mod
    headers = getattr(exc, "headers", None)
    if not eh_any.is_body_allowed_for_status_code(exc.status_code):
        resp: Response = Response(status_code=exc.status_code, headers=headers)
    else:
        resp = JSONResponse(
            {"detail": exc.detail}, status_code=exc.status_code, headers=headers
        )
    return resp.status_code, list(resp.raw_headers), bytes(resp.body)


def test_pr69_http_exception_exact_wire_headers_body_and_edge_cases() -> None:
    app = FastAPI()

    class _CountingHTTPException(HTTPException):
        def __init__(self) -> None:
            super().__init__(status_code=418, detail="sub")
            self.detail_reads = 0

        def __getattribute__(self, name: str) -> Any:
            if name == "detail":
                reads: int = object.__getattribute__(self, "detail_reads")
                object.__setattr__(self, "detail_reads", reads + 1)
            return object.__getattribute__(self, name)

    sub_exc_holder: list[_CountingHTTPException] = []

    @app.get("/exc/{kind}")
    async def ep_exc(kind: str) -> dict[str, str]:
        if kind == "404_default":
            raise HTTPException(status_code=404)
        if kind == "401_headers":
            raise HTTPException(
                status_code=401,
                detail="unauth",
                headers={"WWW-Authenticate": "Bearer", "X-Custom": "1"},
            )
        if kind == "400_custom_ct":
            raise HTTPException(
                status_code=400,
                detail="custom ct",
                headers={"Content-Type": "application/problem+json", "X-A": "1"},
            )
        if kind == "400_custom_cl":
            raise HTTPException(
                status_code=400,
                detail="custom cl",
                headers={"Content-Length": "999"},
            )
        if kind == "400_dup_ct":
            raise HTTPException(
                status_code=400,
                detail="dup",
                headers={
                    "Content-Type": "text/plain",
                    "content-type": "application/json",
                },
            )
        if kind == "400_empty_hdrs":
            raise HTTPException(status_code=400, detail="empty", headers={})
        if kind == "204_plain":
            raise HTTPException(status_code=204)
        if kind == "204_hdr":
            raise HTTPException(status_code=204, headers={"X-Empty": "yes"})
        if kind == "304_hdr":
            raise HTTPException(status_code=304, headers={"ETag": '"abc"'})
        if kind == "103_hdr":
            raise HTTPException(
                status_code=103, headers={"Link": "</a.css>; rel=preload"}
            )
        if kind == "205_plain":
            raise HTTPException(status_code=205)
        if kind == "205_hdr":
            raise HTTPException(status_code=205, headers={"X-Reset": "1"})
        if kind == "nested":
            raise HTTPException(
                status_code=400,
                detail={
                    "nested": [1, "中文🎉", True, False, None],
                    "esc": 'a"b\\c\n\t',
                },
            )
        if kind == "detail_none":
            e: Any = HTTPException(status_code=400)
            e.detail = None
            raise e
        if kind == "detail_sa_key":
            raise HTTPException(status_code=400, detail={"_sa_state": 1, "k": "v"})
        if kind == "nan":
            raise HTTPException(status_code=400, detail=float("nan"))
        if kind == "unserializable":
            raise HTTPException(status_code=400, detail=object())
        if kind == "bad_hdr_latin1":
            raise HTTPException(status_code=400, detail="ok", headers={"X-Bad": "€"})
        if kind == "both_bad":
            raise HTTPException(
                status_code=400, detail=object(), headers={"X-Bad": "€"}
            )
        if kind == "http_status_enum":
            raise HTTPException(status_code=HTTPStatus.IM_A_TEAPOT, detail="tea")
        if kind == "starlette_exc":
            raise StarletteHTTPException(
                status_code=403, detail="forbidden", headers={"X-S": "1"}
            )
        if kind == "subclass":
            se = _CountingHTTPException()
            sub_exc_holder.append(se)
            raise se
        return {"ok": kind}

    cases: list[tuple[str, StarletteHTTPException]] = [
        ("404_default", HTTPException(status_code=404)),
        (
            "401_headers",
            HTTPException(
                status_code=401,
                detail="unauth",
                headers={"WWW-Authenticate": "Bearer", "X-Custom": "1"},
            ),
        ),
        (
            "400_custom_ct",
            HTTPException(
                status_code=400,
                detail="custom ct",
                headers={"Content-Type": "application/problem+json", "X-A": "1"},
            ),
        ),
        (
            "400_custom_cl",
            HTTPException(
                status_code=400,
                detail="custom cl",
                headers={"Content-Length": "999"},
            ),
        ),
        (
            "400_dup_ct",
            HTTPException(
                status_code=400,
                detail="dup",
                headers={
                    "Content-Type": "text/plain",
                    "content-type": "application/json",
                },
            ),
        ),
        (
            "400_empty_hdrs",
            HTTPException(status_code=400, detail="empty", headers={}),
        ),
        ("204_plain", HTTPException(status_code=204)),
        ("204_hdr", HTTPException(status_code=204, headers={"X-Empty": "yes"})),
        ("304_hdr", HTTPException(status_code=304, headers={"ETag": '"abc"'})),
        (
            "103_hdr",
            HTTPException(status_code=103, headers={"Link": "</a.css>; rel=preload"}),
        ),
        ("205_plain", HTTPException(status_code=205)),
        ("205_hdr", HTTPException(status_code=205, headers={"X-Reset": "1"})),
        (
            "nested",
            HTTPException(
                status_code=400,
                detail={
                    "nested": [1, "中文🎉", True, False, None],
                    "esc": 'a"b\\c\n\t',
                },
            ),
        ),
        (
            "detail_sa_key",
            HTTPException(status_code=400, detail={"_sa_state": 1, "k": "v"}),
        ),
        (
            "http_status_enum",
            HTTPException(status_code=HTTPStatus.IM_A_TEAPOT, detail="tea"),
        ),
        (
            "starlette_exc",
            StarletteHTTPException(
                status_code=403, detail="forbidden", headers={"X-S": "1"}
            ),
        ),
    ]
    for kind, ref_exc in cases:
        got = asyncio.run(_raw_asgi_http(app, f"/exc/{kind}"))
        exp = _expected_http_exc_wire(ref_exc)
        assert got == exp, f"Mismatch on {kind}: got={got!r} exp={exp!r}"

    # Verify exact custom header ordering on 401_headers
    st_401, hdrs_401, body_401 = asyncio.run(_raw_asgi_http(app, "/exc/401_headers"))
    assert st_401 == 401
    assert [k for k, _ in hdrs_401] == [
        b"www-authenticate",
        b"x-custom",
        b"content-length",
        b"content-type",
    ]
    assert body_401 == b'{"detail":"unauth"}'

    # Verify 205 keeps content-length: 0 and no content-type
    st_205, hdrs_205, body_205 = asyncio.run(_raw_asgi_http(app, "/exc/205_plain"))
    assert st_205 == 205
    assert hdrs_205 == [(b"content-length", b"0")]
    assert body_205 == b""

    # Verify detail=None
    st_none, hdrs_none, body_none = asyncio.run(_raw_asgi_http(app, "/exc/detail_none"))
    assert st_none == 400
    assert body_none == b'{"detail":null}'
    assert hdrs_none == [
        (b"content-length", b"15"),
        (b"content-type", b"application/json"),
    ]

    # Verify subclass property runs once
    st_sub, _, body_sub = asyncio.run(_raw_asgi_http(app, "/exc/subclass"))
    assert st_sub == 418
    assert body_sub == b'{"detail":"sub"}'
    assert len(sub_exc_holder) == 1
    assert sub_exc_holder[0].detail_reads == 1

    # Verify error propagation & exact error priority
    with pytest.raises(ValueError, match="Out of range float"):
        asyncio.run(_raw_asgi_http(app, "/exc/nan"))
    with pytest.raises(TypeError):
        asyncio.run(_raw_asgi_http(app, "/exc/unserializable"))
    with pytest.raises(UnicodeEncodeError):
        asyncio.run(_raw_asgi_http(app, "/exc/bad_hdr_latin1"))
    # Render runs before init_headers -> TypeError beats UnicodeEncodeError
    with pytest.raises(TypeError):
        asyncio.run(_raw_asgi_http(app, "/exc/both_bad"))


def test_pr69_router_404_405_security_401_and_cors_middleware_isolation() -> None:
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    oauth2 = OAuth2PasswordBearer(tokenUrl="token")
    api_key = APIKeyHeader(name="X-API-Key")

    class _Order(BaseModel):
        item: str
        qty: int

    @app.get("/only-get")
    async def only_get() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/oauth")
    async def oauth_ep(token: Annotated[str, Depends(oauth2)]) -> dict[str, str]:
        return {"token": token}

    @app.get("/apikey")
    async def apikey_ep(key: Annotated[str, Depends(api_key)]) -> dict[str, str]:
        return {"key": key}

    @app.post("/orders")
    async def orders_ep(order: _Order) -> dict[str, Any]:
        return {"item": order.item, "qty": order.qty}

    # Repeat calls with and without Origin header to prove raw_headers is never shared/mutated
    for i in range(3):
        origin_hdr = [(b"origin", b"https://example.com")] if i % 2 == 0 else []

        st404, h404, b404 = asyncio.run(
            _raw_asgi_http(app, "/no-such-route", headers=origin_hdr)
        )
        assert st404 == 404
        assert b404 == b'{"detail":"Not Found"}'
        keys404 = [k for k, _ in h404]
        assert (b"access-control-allow-origin" in keys404) == (i % 2 == 0)

        st405, h405, b405 = asyncio.run(
            _raw_asgi_http(app, "/only-get", method="POST", headers=origin_hdr)
        )
        assert st405 == 405
        assert b405 == b'{"detail":"Method Not Allowed"}'
        h405_dict = dict(h405)
        assert b"allow" in h405_dict
        assert b"GET" in h405_dict[b"allow"]
        assert (b"access-control-allow-origin" in h405_dict) == (i % 2 == 0)

        st_oa, h_oa, b_oa = asyncio.run(
            _raw_asgi_http(app, "/oauth", headers=origin_hdr)
        )
        assert st_oa == 401
        assert b_oa == b'{"detail":"Not authenticated"}'
        h_oa_dict = dict(h_oa)
        assert h_oa_dict.get(b"www-authenticate") == b"Bearer"
        assert (b"access-control-allow-origin" in h_oa_dict) == (i % 2 == 0)

        st_ak, h_ak, b_ak = asyncio.run(
            _raw_asgi_http(app, "/apikey", headers=origin_hdr)
        )
        assert st_ak == 401
        assert b_ak == b'{"detail":"Not authenticated"}'
        assert (b"access-control-allow-origin" in dict(h_ak)) == (i % 2 == 0)

        st_422, h_422, b_422 = asyncio.run(
            _raw_asgi_http(
                app,
                "/orders",
                method="POST",
                body=b'{"item":"book","qty":"bad"}',
                headers=[(b"content-type", b"application/json"), *origin_hdr],
            )
        )
        assert st_422 == 422
        assert b"int_parsing" in b_422
        assert (b"access-control-allow-origin" in dict(h_422)) == (i % 2 == 0)

    # Also test plain app WITHOUT user middleware (FastAPI.__call__ fast default middleware path)
    plain = FastAPI()

    @plain.get("/only-get")
    async def plain_only_get() -> dict[str, bool]:
        return {"ok": True}

    st_p404, h_p404, b_p404 = asyncio.run(_raw_asgi_http(plain, "/missing"))
    assert st_p404 == 404
    assert b_p404 == b'{"detail":"Not Found"}'
    assert h_p404 == [
        (b"content-length", b"22"),
        (b"content-type", b"application/json"),
    ]

    st_p405, h_p405, b_p405 = asyncio.run(
        _raw_asgi_http(plain, "/only-get", method="DELETE")
    )
    assert st_p405 == 405
    assert b_p405 == b'{"detail":"Method Not Allowed"}'
    assert [k for k, _ in h_p405] == [b"allow", b"content-length", b"content-type"]


def test_pr69_validation_422_pure_non_pure_subclass_and_single_errors_call() -> None:
    app = FastAPI()

    class _Item(BaseModel):
        name: str
        qty: int

        @field_validator("qty")
        @classmethod
        def _positive(cls, v: int) -> int:
            if v < 0:
                raise ValueError("qty must be >= 0")
            return v

    @app.post("/items")
    async def create_item(item: _Item) -> dict[str, Any]:
        return {"name": item.name, "qty": item.qty}

    @app.get("/search")
    async def search(limit: int, offset: int = 0) -> dict[str, int]:
        return {"limit": limit, "offset": offset}

    class _CountingRVE(RequestValidationError):
        def __init__(self, errors: list[dict[str, Any]]) -> None:
            super().__init__(errors)
            self.calls = 0

        def errors(self) -> list[dict[str, Any]]:
            self.calls += 1
            return list(super().errors())

    rve_holder: list[_CountingRVE] = []

    @app.get("/custom-rve")
    async def custom_rve() -> dict[str, str]:
        e = _CountingRVE([{"type": "custom", "loc": ("query", "x"), "msg": "bad"}])
        rve_holder.append(e)
        raise e

    @app.get("/nonpure-rve")
    async def nonpure_rve() -> dict[str, str]:
        raise RequestValidationError(
            [
                {
                    "type": "custom",
                    "loc": ("body", "raw"),
                    "msg": "bad bytes",
                    "input": b"raw-bytes",
                    "ctx": {"_sa_instance_state": "drop-me", "err": ValueError("boom")},
                }
            ]
        )

    # Pure JSON 422 body
    st1, h1, b1 = asyncio.run(
        _raw_asgi_http(
            app,
            "/items",
            method="POST",
            body=b'{"name":"pen","qty":"nope"}',
            headers=[(b"content-type", b"application/json")],
        )
    )
    assert st1 == 422
    assert h1 == [
        (b"content-length", str(len(b1)).encode("latin-1")),
        (b"content-type", b"application/json"),
    ]
    assert json.loads(b1)["detail"][0]["type"] == "int_parsing"

    # Non-pure JSON 422 body (ValueError in ctx)
    st2, h2, b2 = asyncio.run(
        _raw_asgi_http(
            app,
            "/items",
            method="POST",
            body=b'{"name":"pen","qty":-3}',
            headers=[(b"content-type", b"application/json")],
        )
    )
    assert st2 == 422
    assert h2 == [
        (b"content-length", str(len(b2)).encode("latin-1")),
        (b"content-type", b"application/json"),
    ]
    parsed2 = json.loads(b2)
    assert parsed2["detail"][0]["type"] == "value_error"
    assert "qty must be >= 0" in parsed2["detail"][0]["msg"]

    # Pure JSON 422 query
    st3, h3, b3 = asyncio.run(_raw_asgi_http(app, "/search", query_string=b"limit=abc"))
    assert st3 == 422
    assert h3 == [
        (b"content-length", str(len(b3)).encode("latin-1")),
        (b"content-type", b"application/json"),
    ]
    assert json.loads(b3)["detail"][0]["loc"] == ["query", "limit"]

    # Subclass RequestValidationError.errors() called exactly once
    st4, _, b4 = asyncio.run(_raw_asgi_http(app, "/custom-rve"))
    assert st4 == 422
    assert json.loads(b4) == {
        "detail": [{"type": "custom", "loc": ["query", "x"], "msg": "bad"}]
    }
    assert len(rve_holder) == 1
    assert rve_holder[0].calls == 1

    # Non-pure bytes + _sa_instance_state + ValueError parity with jsonable_encoder
    st5, h5, b5 = asyncio.run(_raw_asgi_http(app, "/nonpure-rve"))
    assert st5 == 422
    assert b"_sa_instance_state" not in b5
    assert b"raw-bytes" in b5
    assert h5 == [
        (b"content-length", str(len(b5)).encode("latin-1")),
        (b"content-type", b"application/json"),
    ]


def test_pr69_websocket_yield_lifecycle_and_response_already_started() -> None:
    app = FastAPI()
    events: list[str] = []

    async def fn_dep() -> AsyncIterator[str]:
        events.append("fn_enter")
        try:
            yield "fn"
        except HTTPException as exc:
            events.append(f"fn_saw_{exc.status_code}")
            raise
        finally:
            events.append("fn_exit")

    async def req_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req"
        finally:
            events.append("req_exit")

    @app.get("/yield-err")
    async def yield_err(
        request: Request,
        a: Annotated[str, Depends(fn_dep, scope="function")],
        b: Annotated[str, Depends(req_dep, scope="request")],
    ) -> dict[str, str]:
        request.scope["fastapi_middleware_astack"].callback(
            lambda: events.append("mw_exit")
        )
        events.append(f"ep_{a}_{b}")
        raise HTTPException(status_code=401, detail="denied")

    @app.get("/yield-transform")
    async def yield_transform() -> dict[str, str]:
        raise HTTPException(status_code=401, detail="orig")

    async def transform_dep() -> AsyncIterator[None]:
        try:
            yield
        except HTTPException:
            raise HTTPException(status_code=403, detail="transformed") from None

    @app.get("/yield-override", dependencies=[Depends(transform_dep)])
    async def yield_override() -> dict[str, str]:
        raise HTTPException(status_code=401, detail="orig")

    @app.websocket("/ws-err-before-accept")
    async def ws_err_before_accept(websocket: WebSocket) -> None:
        raise HTTPException(status_code=403, detail="ws denied")

    @app.websocket("/ws-err-after-accept")
    async def ws_err_after_accept(websocket: WebSocket) -> None:
        await websocket.accept()
        raise HTTPException(status_code=403, detail="ws forbidden")

    class _StartThenRaiseResponse(Response):
        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"text/plain")],
                }
            )
            raise HTTPException(status_code=400, detail="too late")

    @app.get("/already-started")
    async def already_started() -> Response:
        return _StartThenRaiseResponse()

    # Track exact response send timing relative to request-scope yield exit
    async def _run_yield_err() -> int:
        scope: Scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/yield-err",
            "raw_path": b"/yield-err",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }
        status = 0

        async def recv() -> Message:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: Message) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = int(msg["status"])
                events.append("resp_start")
            elif msg["type"] == "http.response.body":
                events.append("resp_body")

        await app(scope, recv, send)
        return status

    assert asyncio.run(_run_yield_err()) == 401
    assert events == [
        "fn_enter",
        "req_enter",
        "ep_fn_req",
        "fn_saw_401",
        "fn_exit",
        "req_exit",
        "resp_start",
        "resp_body",
        "mw_exit",
    ]

    st_tr, _, b_tr = asyncio.run(_raw_asgi_http(app, "/yield-override"))
    assert st_tr == 403
    assert b_tr == b'{"detail":"transformed"}'

    # Already started -> RuntimeError
    with pytest.raises(
        RuntimeError,
        match="Caught handled exception, but response already started.",
    ):
        asyncio.run(_raw_asgi_http(app, "/already-started"))

    # WebSocket HTTPException: denial HTTP response before accept AND 1008 close after accept
    with TestClient(app) as client:
        with pytest.raises(Exception) as deny_info:
            with client.websocket_connect("/ws-err-before-accept"):
                pass
        deny_resp: Any = deny_info.value
        assert getattr(deny_resp, "status_code", None) == 403
        assert deny_resp.json() == {"detail": "ws denied"}

        with pytest.raises(Exception) as close_info:
            with client.websocket_connect("/ws-err-after-accept") as ws:
                ws.receive_text()
        assert getattr(close_info.value, "code", None) == 1008
        assert getattr(close_info.value, "reason", None) == "ws forbidden"


def test_pr69_custom_handlers_and_monkeypatch_fallback_matrix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Custom handlers on app override defaults cleanly
    custom_app = FastAPI()

    @custom_app.exception_handler(StarletteHTTPException)
    async def custom_http_h(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"custom_http": exc.detail, "path": request.url.path},
        )

    @custom_app.exception_handler(RequestValidationError)
    async def custom_val_h(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(status_code=422, content={"custom_422": len(exc.errors())})

    @custom_app.exception_handler(404)
    async def custom_404_h(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        return JSONResponse(status_code=404, content={"custom_404": True})

    @custom_app.get("/e401")
    async def ce401() -> dict[str, str]:
        raise HTTPException(status_code=401, detail="nope")

    @custom_app.get("/e422")
    async def ce422(x: int) -> dict[str, int]:
        return {"x": x}

    assert json.loads(asyncio.run(_raw_asgi_http(custom_app, "/e401"))[2]) == {
        "custom_http": "nope",
        "path": "/e401",
    }
    assert json.loads(asyncio.run(_raw_asgi_http(custom_app, "/missing"))[2]) == {
        "custom_404": True
    }
    assert json.loads(
        asyncio.run(_raw_asgi_http(custom_app, "/e422", query_string=b"x=bad"))[2]
    ) == {"custom_422": 1}

    # 2. Full monkeypatch fallback matrix on default app
    app = FastAPI()

    class _Payload(BaseModel):
        v: int

    @app.get("/http401")
    async def http401() -> dict[str, str]:
        raise HTTPException(
            status_code=401, detail="unauth", headers={"WWW-Authenticate": "Bearer"}
        )

    @app.get("/http204")
    async def http204() -> dict[str, str]:
        raise HTTPException(status_code=204)

    @app.post("/val422")
    async def val422(p: _Payload) -> dict[str, int]:
        return {"v": p.v}

    # Warm routes
    assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
    assert asyncio.run(_raw_asgi_http(app, "/http204"))[0] == 204
    assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert (
        asyncio.run(
            _raw_asgi_http(
                app,
                "/val422",
                method="POST",
                body=b'{"v":"bad"}',
                headers=[(b"content-type", b"application/json")],
            )
        )[0]
        == 422
    )

    # (a) JSONResponse.__call__
    jr_call_hits = 0
    orig_resp_call = Response.__call__

    async def spy_resp_call(
        self: Response, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal jr_call_hits
        jr_call_hits += 1
        await orig_resp_call(self, scope, receive, send)

    with monkeypatch.context() as mp:
        mp.setattr(Response, "__call__", spy_resp_call)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/http204"))[0] == 204
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
        assert (
            asyncio.run(
                _raw_asgi_http(
                    app,
                    "/val422",
                    method="POST",
                    body=b'{"v":"bad"}',
                    headers=[(b"content-type", b"application/json")],
                )
            )[0]
            == 422
        )
    assert jr_call_hits == 4

    # (b) eh_mod.JSONResponse & eh_mod.Response & eh_mod.is_body_allowed_for_status_code
    eh_any: Any = eh_mod
    seh_any: Any = starlette_exc_handler_mod
    body_allowed_hits = 0
    orig_body_allowed = eh_any.is_body_allowed_for_status_code

    def spy_body_allowed(code: Any) -> bool:
        nonlocal body_allowed_hits
        body_allowed_hits += 1
        return bool(orig_body_allowed(code))

    with monkeypatch.context() as mp:
        mp.setattr(eh_mod, "is_body_allowed_for_status_code", spy_body_allowed)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert body_allowed_hits == 2

    # (c) eh_mod.jsonable_encoder
    je_hits = 0
    orig_je = eh_any.jsonable_encoder

    def spy_je(*args: Any, **kwargs: Any) -> Any:
        nonlocal je_hits
        je_hits += 1
        return orig_je(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(eh_mod, "jsonable_encoder", spy_je)
        assert (
            asyncio.run(
                _raw_asgi_http(
                    app,
                    "/val422",
                    method="POST",
                    body=b'{"v":"bad"}',
                    headers=[(b"content-type", b"application/json")],
                )
            )[0]
            == 422
        )
    assert je_hits == 1

    # (d) json.dumps
    dumps_hits = 0
    orig_dumps = json.dumps

    def spy_dumps(*args: Any, **kwargs: Any) -> str:
        nonlocal dumps_hits
        dumps_hits += 1
        return orig_dumps(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(json, "dumps", spy_dumps)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
        assert (
            asyncio.run(
                _raw_asgi_http(
                    app,
                    "/val422",
                    method="POST",
                    body=b'{"v":"bad"}',
                    headers=[(b"content-type", b"application/json")],
                )
            )[0]
            == 422
        )
    assert dumps_hits == 3

    # (e) Request.__init__ & HTTPConnection.__init__
    req_init_hits = 0
    orig_req_init = Request.__init__

    def spy_req_init(self: Request, *args: Any, **kwargs: Any) -> None:
        nonlocal req_init_hits
        req_init_hits += 1
        orig_req_init(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(Request, "__init__", spy_req_init)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert req_init_hits >= 2

    hc_init_hits = 0
    orig_hc_init = HTTPConnection.__init__

    def spy_hc_init(
        self: HTTPConnection, scope: Scope, receive: Receive | None = None
    ) -> None:
        nonlocal hc_init_hits
        hc_init_hits += 1
        orig_hc_init(self, scope, receive)

    with monkeypatch.context() as mp:
        mp.setattr(HTTPConnection, "__init__", spy_hc_init)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert hc_init_hits >= 2

    # (f) starlette._exception_handler.is_async_callable patched & deleted
    iac_hits = 0
    orig_iac = seh_any.is_async_callable

    def spy_iac(obj: Any) -> bool:
        nonlocal iac_hits
        iac_hits += 1
        return bool(orig_iac(obj))

    with monkeypatch.context() as mp:
        mp.setattr(starlette_exc_handler_mod, "is_async_callable", spy_iac)
        mp.setattr(routing_mod, "is_async_callable", spy_iac)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert iac_hits >= 2

    with monkeypatch.context() as mp:
        mp.delattr(starlette_exc_handler_mod, "is_async_callable")
        with pytest.raises(NameError, match="is_async_callable"):
            asyncio.run(_raw_asgi_http(app, "/missing"))

    # (g) JSONResponse.render, Response.init_headers, json.JSONEncoder, eh_mod.JSONResponse/Response
    render_hits = 0
    orig_render = JSONResponse.render

    def spy_render(self: JSONResponse, content: Any) -> bytes:
        nonlocal render_hits
        render_hits += 1
        return orig_render(self, content)

    with monkeypatch.context() as mp:
        mp.setattr(JSONResponse, "render", spy_render)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
        assert (
            asyncio.run(
                _raw_asgi_http(
                    app,
                    "/val422",
                    method="POST",
                    body=b'{"v":"bad"}',
                    headers=[(b"content-type", b"application/json")],
                )
            )[0]
            == 422
        )
    assert render_hits == 3

    init_hdrs_hits = 0
    orig_init_hdrs = Response.init_headers

    def spy_init_hdrs(self: Response, headers: Any = None) -> None:
        nonlocal init_hdrs_hits
        init_hdrs_hits += 1
        orig_init_hdrs(self, headers)

    with monkeypatch.context() as mp:
        mp.setattr(Response, "init_headers", spy_init_hdrs)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/http204"))[0] == 204
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert init_hdrs_hits == 3

    enc_hits = 0

    class _SpyEncoder(json.JSONEncoder):
        def encode(self, o: Any) -> str:
            nonlocal enc_hits
            enc_hits += 1
            return super().encode(o)

    with monkeypatch.context() as mp:
        mp.setattr(json, "JSONEncoder", _SpyEncoder)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert (
            asyncio.run(
                _raw_asgi_http(
                    app,
                    "/val422",
                    method="POST",
                    body=b'{"v":"bad"}',
                    headers=[(b"content-type", b"application/json")],
                )
            )[0]
            == 422
        )
    assert enc_hits == 2

    jr_cls_hits = 0

    class _SpyJR(JSONResponse):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            nonlocal jr_cls_hits
            jr_cls_hits += 1
            super().__init__(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(eh_mod, "JSONResponse", _SpyJR)
        assert asyncio.run(_raw_asgi_http(app, "/http401"))[0] == 401
        assert asyncio.run(_raw_asgi_http(app, "/missing"))[0] == 404
    assert jr_cls_hits == 2

    resp_cls_hits = 0

    class _SpyResp(Response):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            nonlocal resp_cls_hits
            resp_cls_hits += 1
            super().__init__(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(eh_mod, "Response", _SpyResp)
        assert asyncio.run(_raw_asgi_http(app, "/http204"))[0] == 204
    assert resp_cls_hits == 1

    # (h) Adversarial non-pure 422 whose custom object mutates JSONResponse.render during jsonable_encoder
    adv_app = FastAPI()
    adv_je_calls = 0
    adv_render_hits = 0

    class _MutatingErr:
        def __iter__(self) -> Any:
            nonlocal adv_je_calls
            adv_je_calls += 1

            def _patched_render(self_r: JSONResponse, content: Any) -> bytes:
                nonlocal adv_render_hits
                adv_render_hits += 1
                return orig_render(self_r, content)

            monkeypatch.setattr(JSONResponse, "render", _patched_render)
            return iter([("status", "mutated")])

    @adv_app.get("/adv422")
    async def adv422() -> dict[str, str]:
        raise RequestValidationError(
            [
                {
                    "type": "adv",
                    "loc": ("body",),
                    "msg": "bad",
                    "ctx": {"e": _MutatingErr()},
                }
            ]
        )

    try:
        st_adv, _, b_adv = asyncio.run(_raw_asgi_http(adv_app, "/adv422"))
        assert st_adv == 422
        assert b"mutated" in b_adv
        assert adv_je_calls == 1
        assert adv_render_hits == 1
    finally:
        monkeypatch.setattr(JSONResponse, "render", orig_render)


def test_pr69_structural_cprofile_zero_cellvars_leak_and_dynamic_app_gc() -> None:
    # 1. Zero cellvars & tight locals on all hot functions
    eh_any: Any = eh_mod
    apps_any: Any = apps_mod
    routing_any: Any = routing_mod
    hot_fns = [
        eh_any._try_build_fast_http_exception_parts,
        eh_any._try_build_fast_validation_exception_parts,
        routing_any._FusedAPIRouteApp._handle_matched_exception,
        routing_any._FusedAPIRouteApp._call_from_fastapi,
        apps_any._handle_inner_exception,
        FastAPI.__call__,
        apps_any._FastExceptionMiddleware.__call__,
    ]
    for fn in hot_fns:
        assert fn.__code__.co_cellvars == (), f"{fn} unexpectedly has cellvars"
    assert routing_any._FusedAPIRouteApp._call_from_fastapi.__code__.co_nlocals <= 100

    # 2. cProfile confirms 0 calls to slow handler/Response/Request/AsyncExitStack machinery
    app = FastAPI()

    class _Order(BaseModel):
        item: str
        qty: int

    @app.get("/e404")
    async def e404() -> dict[str, str]:
        raise HTTPException(status_code=404, detail="Item not found")

    @app.get("/e401")
    async def e401() -> dict[str, str]:
        raise HTTPException(
            status_code=401,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )

    @app.get("/e204")
    async def e204() -> None:
        raise HTTPException(status_code=204)

    @app.get("/only-get")
    async def only_get() -> dict[str, bool]:
        return {"ok": True}

    @app.post("/orders")
    async def orders(o: _Order) -> dict[str, Any]:
        return {"item": o.item, "qty": o.qty}

    @app.get("/search")
    async def search(limit: int) -> dict[str, int]:
        return {"limit": limit}

    cors_app = FastAPI()
    cors_app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )

    @cors_app.get("/e401")
    async def cors_e401() -> dict[str, str]:
        raise HTTPException(
            status_code=401,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Warm all routes
    async def _hit_all() -> None:
        assert (await _raw_asgi_http(app, "/e404"))[0] == 404
        assert (await _raw_asgi_http(app, "/e401"))[0] == 401
        assert (await _raw_asgi_http(app, "/e204"))[0] == 204
        assert (await _raw_asgi_http(app, "/missing"))[0] == 404
        assert (await _raw_asgi_http(app, "/only-get", method="POST"))[0] == 405
        assert (
            await _raw_asgi_http(
                app,
                "/orders",
                method="POST",
                body=b'{"item":"book","qty":"bad"}',
                headers=[(b"content-type", b"application/json")],
            )
        )[0] == 422
        assert (await _raw_asgi_http(app, "/search", query_string=b"limit=abc"))[
            0
        ] == 422
        assert (
            await _raw_asgi_http(
                cors_app, "/e401", headers=[(b"origin", b"https://example.com")]
            )
        )[0] == 401

    async def _profile_all() -> dict[tuple[str, int, str], Any]:
        for _ in range(5):
            await _hit_all()
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(30):
            await _hit_all()
        pr.disable()
        st: Any = pstats.Stats(pr)
        stats_map: dict[tuple[str, int, str], Any] = st.stats
        return stats_map

    stats = asyncio.run(_profile_all())
    forbidden_funcs = {
        "http_exception_handler",
        "request_validation_exception_handler",
        "is_async_callable",
        "_create_request_obj",
        "init_headers",
        "render",
    }
    for (filename, _lineno, funcname), (cc, _nc, _tt, _ct, _callers) in stats.items():
        norm = filename.replace("\\", "/")
        if funcname in forbidden_funcs and ("fastapi/" in norm or "starlette/" in norm):
            raise AssertionError(
                f"Slow error helper {funcname} in {filename} called {cc} times"
            )
        if funcname == "__init__" and (
            norm.endswith("starlette/responses.py")
            or norm.endswith("starlette/requests.py")
            or norm.endswith("contextlib.py")
        ):
            raise AssertionError(
                f"Slow __init__ in {filename} called {cc} times on fast error path"
            )
        if funcname == "__call__" and norm.endswith("starlette/responses.py"):
            raise AssertionError(
                f"Response.__call__ in {filename} called {cc} times on fast error path"
            )

    # 3. Steady-state gc.disable() zero-leak verification across 1,600 error requests
    async def _check_leak() -> int:
        for _ in range(20):
            await _hit_all()
        gc.collect()
        gc.disable()
        tracemalloc.start()
        try:
            for _ in range(100):
                await _hit_all()
            snap1 = tracemalloc.take_snapshot()
            for _ in range(200):
                await _hit_all()
            snap2 = tracemalloc.take_snapshot()
        finally:
            tracemalloc.stop()
            gc.enable()
            gc.collect()
        diff = snap2.compare_to(snap1, "filename")
        return sum(
            d.size_diff
            for d in diff
            if "fastapi" in str(d.traceback).lower() and d.size_diff > 0
        )

    assert asyncio.run(_check_leak()) == 0

    # 4. Dynamic ephemeral FastAPI app GC test (0/20 retained)
    refs: list[weakref.ref[FastAPI]] = []

    def _run_one_ephemeral() -> None:
        ep_app = FastAPI()

        @ep_app.get("/err")
        async def _ep_err() -> dict[str, str]:
            raise HTTPException(status_code=401, detail="no", headers={"X-A": "1"})

        @ep_app.get("/q")
        async def _ep_q(x: int) -> dict[str, int]:
            return {"x": x}

        assert asyncio.run(_raw_asgi_http(ep_app, "/err"))[0] == 401
        assert asyncio.run(_raw_asgi_http(ep_app, "/missing"))[0] == 404
        assert asyncio.run(_raw_asgi_http(ep_app, "/err", method="POST"))[0] == 405
        assert (
            asyncio.run(_raw_asgi_http(ep_app, "/q", query_string=b"x=bad"))[0] == 422
        )
        refs.append(weakref.ref(ep_app))

    for _ in range(20):
        _run_one_ephemeral()
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"{alive}/20 ephemeral FastAPI apps leaked after error requests"


def test_pr69_gate2_descriptor_class_headers_provenance_and_none_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/del-hdr")
    async def del_hdr() -> dict[str, str]:
        exc = HTTPException(status_code=400, detail="boom")
        del exc.headers
        raise exc

    cred_exc = HTTPException(status_code=401, detail="secret")

    @app.get("/cred")
    async def cred() -> dict[str, str]:
        raise cred_exc

    rve_exc = RequestValidationError(
        [{"type": "orig", "loc": ("query", "a"), "msg": "orig"}]
    )

    @app.get("/rve-prop")
    async def rve_prop() -> dict[str, str]:
        raise rve_exc

    # Finding 1a: del exc.headers + class-level HTTPException.headers must be preserved
    with monkeypatch.context() as mp:
        mp.setattr(HTTPException, "headers", {"X-Class": "1"}, raising=False)
        st, hdrs, body = asyncio.run(_raw_asgi_http(app, "/del-hdr"))
        assert st == 400
        assert dict(hdrs).get(b"x-class") == b"1"
        assert body == b'{"detail":"boom"}'

    # Finding 1b: Class-level property / __getattribute__ on HTTPException & RequestValidationError
    with monkeypatch.context() as mp:
        mp.setattr(
            HTTPException, "detail", property(lambda self: "redacted"), raising=False
        )
        st_c, _, body_c = asyncio.run(_raw_asgi_http(app, "/cred"))
        assert st_c == 401
        assert body_c == b'{"detail":"redacted"}'

    ga_hits = 0
    orig_ga = BaseException.__getattribute__

    def _spy_ga(self: Any, name: str) -> Any:
        nonlocal ga_hits
        if name == "detail":
            ga_hits += 1
            return "via-getattribute"
        return orig_ga(self, name)

    with monkeypatch.context() as mp:
        mp.setattr(HTTPException, "__getattribute__", _spy_ga)
        st_ga, _, body_ga = asyncio.run(_raw_asgi_http(app, "/cred"))
        assert st_ga == 401
        assert body_ga == b'{"detail":"via-getattribute"}'
    assert ga_hits >= 1

    with monkeypatch.context() as mp:
        mp.setattr(
            RequestValidationError,
            "_errors",
            property(
                lambda self: [
                    {"type": "prop", "loc": ("query", "a"), "msg": "from-prop"}
                ]
            ),
            raising=False,
        )
        st_r, _, body_r = asyncio.run(_raw_asgi_http(app, "/rve-prop"))
        assert st_r == 422
        assert b"from-prop" in body_r

    # Finding 2: Pre-import APM wraps on Response.__init__, ValidationException.errors, and Request.__init__
    probe_script = "\n".join(
        [
            "import asyncio",
            "from starlette.requests import Request",
            "from starlette.responses import Response",
            "from fastapi.exceptions import ValidationException",
            "hits = {'resp_init': 0, 'rve_errors': 0, 'req_init': 0}",
            "orig_ri = Response.__init__",
            "def wrap_ri(self, *a, **kw):",
            "    hits['resp_init'] += 1",
            "    return orig_ri(self, *a, **kw)",
            "Response.__init__ = wrap_ri",
            "orig_re = ValidationException.errors",
            "def wrap_re(self):",
            "    hits['rve_errors'] += 1",
            "    return orig_re(self)",
            "ValidationException.errors = wrap_re",
            "orig_rqi = Request.__init__",
            "def wrap_rqi(self, *a, **kw):",
            "    hits['req_init'] += 1",
            "    return orig_rqi(self, *a, **kw)",
            "Request.__init__ = wrap_rqi",
            "from fastapi import FastAPI, HTTPException",
            "app = FastAPI()",
            "@app.get('/e204')",
            "async def e204(): raise HTTPException(status_code=204)",
            "@app.get('/q')",
            "async def q(x: int): return {'x': x}",
            "async def call(path, qs=b''):",
            "    sc = {'type':'http','asgi':{'version':'3.0'},'http_version':'1.1','method':'GET','scheme':'http','path':path,'raw_path':path.encode(),'query_string':qs,'root_path':'','headers':[],'client':('127.0.0.1',1),'server':('test',80)}",
            "    st = 0",
            "    async def recv(): return {'type':'http.request','body':b'','more_body':False}",
            "    async def send(m):",
            "        nonlocal st",
            "        if m['type'] == 'http.response.start': st = m['status']",
            "    await app(sc, recv, send)",
            "    return st",
            "async def main():",
            "    assert await call('/e204') == 204",
            "    assert await call('/q', b'x=bad') == 422",
            "    assert await call('/missing') == 404",
            "    assert hits['resp_init'] >= 3, hits",
            "    assert hits['rve_errors'] >= 1, hits",
            "    assert hits['req_init'] >= 3, hits",
            "asyncio.run(main())",
        ]
    )
    res = subprocess.run(
        [sys.executable, "-c", probe_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"Pre-import wrap probe failed:\n{res.stderr}"

    # Finding 3: Mid-encoding monkeypatch replacing eh_mod.JSONResponse with callable returning None
    # must NOT fall through and invoke jsonable_encoder / JSONResponse a second time.
    none_app = FastAPI()
    none_je_calls = 0
    none_jr_calls = 0
    eh_any: Any = eh_mod
    orig_eh_jr = eh_any.JSONResponse

    class _ReturnNoneTrigger:
        def __iter__(self) -> Any:
            nonlocal none_je_calls
            none_je_calls += 1

            def _return_none(*args: Any, **kwargs: Any) -> Any:
                nonlocal none_jr_calls
                none_jr_calls += 1
                return None

            monkeypatch.setattr(eh_mod, "JSONResponse", _return_none)
            return iter([("k", "v")])

    @none_app.get("/none422")
    async def none422() -> dict[str, str]:
        raise RequestValidationError(
            [
                {
                    "type": "none",
                    "loc": ("body",),
                    "msg": "bad",
                    "ctx": {"e": _ReturnNoneTrigger()},
                }
            ]
        )

    try:
        st_n, _, body_n = asyncio.run(_raw_asgi_http(none_app, "/none422"))
        assert st_n == 0
        assert body_n == b""
        assert none_je_calls == 1
        assert none_jr_calls == 1
    finally:
        monkeypatch.setattr(eh_mod, "JSONResponse", orig_eh_jr)
