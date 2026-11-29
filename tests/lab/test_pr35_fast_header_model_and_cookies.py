import asyncio
import cProfile
import http.cookies
import json
import pstats
from collections.abc import MutableMapping
from typing import Annotated, Any

import pytest
import starlette.requests as starlette_requests
from fastapi import Cookie, FastAPI, Header, Request
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, Json, field_validator
from starlette.datastructures import Headers
from starlette.requests import HTTPConnection


class _CommonHeaders(BaseModel):
    x_request_id: str
    x_tenant_id: str
    x_retry_count: int = 0
    x_tag: list[str] = []


def test_header_model_single_pass_skips_headers_init_and_getitem() -> None:
    app = FastAPI()

    @app.get("/hdrs")
    async def read_headers(
        headers: Annotated[_CommonHeaders, Header()],
    ) -> dict[str, Any]:
        return headers.model_dump()

    raw_headers = [
        (b"host", b"example.com"),
        (b"user-agent", b"bench/1.0"),
        (b"x-request-id", b"first-req"),
        (b"x-request-id", b"second-req-ignored"),
        (b"x-tenant-id", b"acme"),
        (b"x-retry-count", b"3"),
        (b"x-tag", b"alpha"),
        (b"x-tag", b"beta"),
        (b"accept", b"application/json"),
    ]

    async def _call_once() -> dict[str, Any]:
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/hdrs",
            "raw_path": b"/hdrs",
            "query_string": b"",
            "headers": raw_headers,
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        msgs: list[MutableMapping[str, Any]] = []

        async def send(msg: MutableMapping[str, Any]) -> None:
            msgs.append(msg)

        await app(scope, receive, send)
        assert msgs[0]["status"] == 200
        return json.loads(msgs[1]["body"])

    async def _run(n: int) -> list[dict[str, Any]]:
        return [await _call_once() for _ in range(n)]

    warm = asyncio.run(_run(2))
    assert warm[0] == {
        "x_request_id": "first-req",
        "x_tenant_id": "acme",
        "x_retry_count": 3,
        "x_tag": ["alpha", "beta"],
    }

    pr = cProfile.Profile()
    pr.enable()
    try:
        results = asyncio.run(_run(50))
    finally:
        pr.disable()

    assert len(results) == 50
    assert results[-1] == warm[0]

    ps: Any = pstats.Stats(pr)
    headers_init_calls = 0
    headers_getitem_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "datastructures.py" in filename and funcname == "__init__":
            headers_init_calls += nc
        if "datastructures.py" in filename and funcname == "__getitem__":
            headers_getitem_calls += nc

    assert headers_init_calls == 0, (
        f"Expected 0 Headers.__init__ calls, got {headers_init_calls}"
    )
    assert headers_getitem_calls == 0, (
        f"Expected 0 Headers.__getitem__ calls, got {headers_getitem_calls}"
    )


def test_header_model_parity_extra_alias_choices_validation_error_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    validator_calls: list[str] = []

    class _ValidatedHeaders(BaseModel):
        x_request_id: str
        x_limit: int = 10

        @field_validator("x_request_id")
        @classmethod
        def check_prefix(cls, v: str) -> str:
            validator_calls.append(v)
            if not v.startswith("req_"):
                raise ValueError("must start with req_")
            return v

    class _NoUnderscoreHeaders(BaseModel):
        x_raw_key: str

    class _ForbidHeaders(BaseModel):
        model_config = ConfigDict(extra="forbid")
        x_token: str

    class _AllowHeaders(BaseModel):
        model_config = ConfigDict(extra="allow")
        x_token: str

    class _AliasChoiceHeaders(BaseModel):
        token: str = Field(validation_alias=AliasChoices("x-primary", "x-fallback"))

    class _JsonSeqHeaders(BaseModel):
        x_nums: Json[list[int]] = [9]

    @app.get("/validated")
    async def ep_validated(
        h: Annotated[_ValidatedHeaders, Header()],
    ) -> dict[str, Any]:
        return h.model_dump()

    @app.get("/no-convert")
    async def ep_no_convert(
        h: Annotated[_NoUnderscoreHeaders, Header(convert_underscores=False)],
    ) -> dict[str, Any]:
        return h.model_dump()

    @app.get("/forbid")
    async def ep_forbid(h: Annotated[_ForbidHeaders, Header()]) -> dict[str, Any]:
        return h.model_dump()

    @app.get("/allow")
    async def ep_allow(h: Annotated[_AllowHeaders, Header()]) -> dict[str, Any]:
        return h.model_dump()

    @app.get("/choices")
    async def ep_choices(h: Annotated[_AliasChoiceHeaders, Header()]) -> dict[str, Any]:
        return h.model_dump()

    @app.get("/optional")
    async def ep_optional(
        h: Annotated[_CommonHeaders | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"h": h.model_dump() if h is not None else None}

    @app.get("/json-seq")
    async def ep_json_seq(h: Annotated[_JsonSeqHeaders, Header()]) -> dict[str, Any]:
        return h.model_dump()

    with TestClient(app) as client:
        # 1. Validated header error runs validator EXACTLY ONCE, rewrites hyphenated loc,
        # and populates extra headers into error input
        validator_calls.clear()
        r_err = client.get(
            "/validated",
            headers={"x-request-id": "bad", "x-extra-ctx": "ctx1"},
        )
        assert r_err.status_code == 422
        assert validator_calls == ["bad"]
        err0 = r_err.json()["detail"][0]
        assert err0["loc"] == ["header", "x-request-id"]

        r_miss = client.get("/validated", headers={"x-extra-ctx": "ctx2"})
        assert r_miss.status_code == 422
        miss0 = r_miss.json()["detail"][0]
        assert miss0["loc"] == ["header", "x-request-id"]
        assert miss0["input"]["x-extra-ctx"] == "ctx2"

        # 2. convert_underscores=False
        assert (
            client.get("/no-convert", headers={"x-raw-key": "nope"}).status_code == 422
        )
        r_nc = client.get("/no-convert", headers={"x_raw_key": "ok"})
        assert r_nc.status_code == 200
        assert r_nc.json() == {"x_raw_key": "ok"}

        # 3. extra="forbid" / extra="allow"
        assert (
            client.get(
                "/forbid", headers={"x-token": "t", "x-unknown": "u"}
            ).status_code
            == 422
        )
        r_allow = client.get("/allow", headers={"x-token": "t", "x-extra": "v"})
        assert r_allow.status_code == 200
        assert r_allow.json()["x_token"] == "t"
        assert r_allow.json()["x-extra"] == "v"

        # 4. AliasChoices
        r_ch = client.get("/choices", headers={"x-fallback": "fb"})
        assert r_ch.status_code == 200
        assert r_ch.json() == {"token": "fb"}

        # 5. Optional Header(BaseModel)
        r_opt_none = client.get("/optional")
        assert r_opt_none.status_code == 200
        assert r_opt_none.json() == {"h": None}
        r_opt_some = client.get(
            "/optional", headers={"x-request-id": "r1", "x-tenant-id": "t1"}
        )
        assert r_opt_some.status_code == 200
        assert r_opt_some.json()["h"]["x_request_id"] == "r1"

        # 6. Json[list[int]] header (valid JSON & empty string default)
        r_js1 = client.get("/json-seq", headers={"x-nums": "[1, 2, 3]"})
        assert r_js1.status_code == 200
        assert r_js1.json() == {"x_nums": [1, 2, 3]}
        r_js2 = client.get("/json-seq", headers={"x-nums": ""})
        assert r_js2.status_code == 200
        assert r_js2.json() == {"x_nums": [9]}

        # 7. Monkeypatching Headers.__getitem__ falls back cleanly
        getitem_hits: list[str] = []
        orig_getitem = Headers.__getitem__

        def spy_getitem(self: Headers, key: str) -> str:
            getitem_hits.append(key)
            return orig_getitem(self, key)

        monkeypatch.setattr(Headers, "__getitem__", spy_getitem)
        r_mp = client.get(
            "/validated",
            headers={"x-request-id": "req_ok", "x-limit": "5"},
        )
        assert r_mp.status_code == 200
        assert r_mp.json() == {"x_request_id": "req_ok", "x_limit": 5}
        assert len(getitem_hits) >= 1
        monkeypatch.undo()


def test_fast_cookies_skips_cookie_parser_and_preserves_full_rfc_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    cookie_identities: list[bool] = []

    @app.get("/me")
    async def read_cookies(
        request: Request,
        session_id: Annotated[str, Cookie()],
        theme: Annotated[str, Cookie()] = "light",
        locale: Annotated[str, Cookie()] = "en",
    ) -> dict[str, Any]:
        # request.cookies must return the exact same cached dict populated by fast path
        cookie_identities.append(request.cookies is request._cookies)
        return {"session_id": session_id, "theme": theme, "locale": locale}

    @app.get("/all-cookies")
    async def read_all_cookies(
        request: Request,
        a: Annotated[str | None, Cookie()] = None,
    ) -> dict[str, Any]:
        return {"a": a, "all": request.cookies}

    async def _call(
        path: str, headers: list[tuple[bytes, bytes]]
    ) -> tuple[int, dict[str, Any]]:
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": headers,
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        msgs: list[MutableMapping[str, Any]] = []

        async def send(msg: MutableMapping[str, Any]) -> None:
            msgs.append(msg)

        await app(scope, receive, send)
        return int(msgs[0]["status"]), json.loads(msgs[1]["body"])

    # 1. Steady-state 50 requests skip starlette.requests.cookie_parser & Headers.__init__
    std_headers = [
        (b"host", b"example.com"),
        (b"cookie", b"session_id=abc123; theme=dark; locale=zh-CN"),
    ]
    st0, data0 = asyncio.run(_call("/me", std_headers))
    assert st0 == 200
    assert data0 == {"session_id": "abc123", "theme": "dark", "locale": "zh-CN"}
    cookie_identities.clear()

    async def _run_50() -> None:
        for _ in range(50):
            st, data = await _call("/me", std_headers)
            assert st == 200
            assert data == data0

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_50())
    finally:
        pr.disable()

    assert len(cookie_identities) == 50 and all(cookie_identities)

    ps: Any = pstats.Stats(pr)
    cp_calls = 0
    hdr_init_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "requests.py" in filename and funcname == "cookie_parser":
            cp_calls += nc
        if "datastructures.py" in filename and funcname == "__init__":
            hdr_init_calls += nc

    assert cp_calls == 0, f"Expected 0 cookie_parser calls, got {cp_calls}"
    assert hdr_init_calls == 0, (
        f"Expected 0 Headers.__init__ calls, got {hdr_init_calls}"
    )

    # 2. Exact byte-for-byte parity with Starlette cookie_parser on tricky RFC edge cases
    tricky_headers = [
        (b"cookie", b' a = "x\\"y\\012z" ; tok = a=b=c ; dup=1; dup=2 ; valonly ;  '),
        (b"cookie", b'dup=3; empty=; quoted_plain="hello"; single_quote="'),
    ]
    expected_cookies: dict[str, str] = {}
    for _k, v in tricky_headers:
        expected_cookies.update(starlette_requests.cookie_parser(v.decode("latin-1")))
    st_t, data_t = asyncio.run(_call("/all-cookies", tricky_headers))
    assert st_t == 200
    assert data_t["all"] == expected_cookies
    assert data_t["a"] == expected_cookies["a"]

    # 3. Monkeypatching starlette.requests.cookie_parser falls back cleanly
    cp_hits: list[str] = []
    orig_cp = starlette_requests.cookie_parser

    def spy_cp(cookie_string: str) -> dict[str, str]:
        cp_hits.append(cookie_string)
        return orig_cp(cookie_string)

    monkeypatch.setattr(starlette_requests, "cookie_parser", spy_cp)
    st_mp, data_mp = asyncio.run(_call("/me", std_headers))
    assert st_mp == 200
    assert data_mp == data0
    assert len(cp_hits) == 1
    monkeypatch.undo()

    # 4. Monkeypatching http.cookies._unquote falls back cleanly
    unq_hits: list[str] = []
    orig_unq: Any = http.cookies.__dict__["_unquote"]

    def spy_unq(val: str) -> str:
        unq_hits.append(val)
        return orig_unq(val)

    monkeypatch.setattr(http.cookies, "_unquote", spy_unq)
    st_mp2, data_mp2 = asyncio.run(_call("/me", std_headers))
    assert st_mp2 == 200
    assert data_mp2 == data0
    assert len(unq_hits) >= 3
    monkeypatch.undo()

    # 5. Monkeypatching HTTPConnection.cookies falls back cleanly
    prop_hits: list[bool] = []
    orig_prop = HTTPConnection.cookies

    @property
    def spy_cookies(self: HTTPConnection) -> dict[str, str]:
        prop_hits.append(True)
        assert orig_prop.fget is not None
        return orig_prop.fget(self)

    monkeypatch.setattr(HTTPConnection, "cookies", spy_cookies)
    st_mp3, data_mp3 = asyncio.run(_call("/me", std_headers))
    assert st_mp3 == 200
    assert data_mp3 == data0
    assert len(prop_hits) >= 1
    monkeypatch.undo()
