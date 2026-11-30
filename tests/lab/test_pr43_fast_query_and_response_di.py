"""Deterministic red-to-green tests for PR #43 compiled _FastQuerySpec and Response DI fast path.

Locks:
1. Compiled non-empty scalar `_FastQuerySpec` eliminates `request_params_to_args`
   and Python `TypeAdapter.validate_python` wrappers for mixed required/optional
   scalar query params (`str`, `int`, `bool`, `Enum`, `UUID`) on both `_RootPlan`
   and `_PlanNode` steps.
2. Compiled-plan eligibility for 0-dep routes with `Response`, `BackgroundTasks`,
   `Cookie`, `Request`, `WebSocket`, `HTTPConnection`, and 0-input routes eliminates
   `_solve_dependant` coroutine frames.
3. Direct `Response.__new__` / `JSONResponse.__new__` when `dep_response is not None`
   eliminates `_build_response_args`, `Response.__init__`, `Response.init_headers`,
   and final-response `MutableHeaders` allocations while preserving status-code
   precedence (201/204/205/304), custom headers, multiple `Set-Cookie` headers,
   `BackgroundTasks`, and all monkeypatch / custom `response_class` fallbacks.
"""

import cProfile
import json
import pstats
from collections.abc import MutableMapping
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID

import anyio
import pytest
from fastapi import BackgroundTasks, Cookie, Depends, FastAPI, Query, Request, Response
from fastapi._compat import ModelField
from fastapi.responses import PlainTextResponse
from fastapi.testclient import TestClient
from pydantic import AfterValidator, AliasChoices, BaseModel, TypeAdapter
from starlette.datastructures import MutableHeaders


class _Role(StrEnum):
    ADMIN = "admin"
    USER = "user"


class _ItemOut(BaseModel):
    id: int
    name: str


def _make_http_scope(
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": headers if headers is not None else [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }


async def _call_http(
    app: FastAPI,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope = _make_http_scope(path, query_string=query_string, headers=headers)
    sent_req = False
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_req
        if not sent_req:
            sent_req = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        if message["type"] == "http.response.start":
            status = message["status"]
            resp_headers = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            body: bytes = message.get("body", b"")
            if body:
                chunks.append(body)

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


# ---------------------------------------------------------------------------
# 1. cProfile Call-Count Lock (Honest RED before PR #43)
# ---------------------------------------------------------------------------


def test_pr43_cprofile_fast_query_response_di_and_zero_input_routes() -> None:
    app = FastAPI()
    bg_ran = 0

    def _bg_job() -> None:
        nonlocal bg_ran
        bg_ran += 1

    @app.get("/search")
    async def search(
        q: str,
        limit: int = 20,
        offset: int = 0,
        active: bool = True,
        role: _Role = _Role.USER,
        uid: UUID | None = None,
    ) -> dict[str, Any]:
        return {
            "q": q,
            "limit": limit,
            "offset": offset,
            "active": active,
            "role": role.value,
            "uid": str(uid) if uid is not None else None,
        }

    @app.get("/with-resp", response_model=_ItemOut)
    async def with_resp(
        response: Response, background_tasks: BackgroundTasks
    ) -> _ItemOut:
        response.headers["X-Trace"] = "t1"
        background_tasks.add_task(_bg_job)
        return _ItemOut(id=7, name="alpha")

    @app.get("/with-resp-unannotated")
    async def with_resp_unannotated(response: Response) -> dict[str, str]:
        response.headers["X-Mode"] = "fast"
        return {"ok": "yes"}

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "1"}

    uid_str = "12345678-1234-5678-1234-567812345678"
    qs = f"q=hello&limit=25&offset=5&active=false&role=admin&uid={uid_str}".encode()

    async def _drive() -> dict[str, dict[str, int]]:
        # Warm compiled plans & serializers
        st, _, b = await _call_http(app, "/search", query_string=qs)
        assert st == 200
        assert json.loads(b) == {
            "q": "hello",
            "limit": 25,
            "offset": 5,
            "active": False,
            "role": "admin",
            "uid": uid_str,
        }
        st2, h2, b2 = await _call_http(app, "/with-resp")
        assert st2 == 200
        assert b2 == b'{"id":7,"name":"alpha"}'
        assert (b"x-trace", b"t1") in h2

        st3, h3, b3 = await _call_http(app, "/with-resp-unannotated")
        assert st3 == 200
        assert b3 == b'{"ok":"yes"}'
        assert (b"x-mode", b"fast") in h3

        st4, _, b4 = await _call_http(app, "/ping")
        assert st4 == 200
        assert b4 == b'{"ok":"1"}'

        results: dict[str, dict[str, int]] = {}
        for name, path, qbytes in (
            ("search", "/search", qs),
            ("with_resp", "/with-resp", b""),
            ("with_resp_unannotated", "/with-resp-unannotated", b""),
            ("ping", "/ping", b""),
        ):
            prof = cProfile.Profile()
            prof.enable()
            try:
                for _ in range(50):
                    s, _, _ = await _call_http(app, path, query_string=qbytes)
                    assert s == 200
            finally:
                prof.disable()

            pstats_obj: Any = pstats.Stats(prof)
            stats: dict[Any, Any] = pstats_obj.stats
            counts = {
                "request_params_to_args": 0,
                "ta_validate_python": 0,
                "solve_dependant": 0,
                "build_response_args": 0,
                "response_init": 0,
                "init_headers": 0,
            }
            for (filename, _line, funcname), stat_val in stats.items():
                ncalls = stat_val[1]
                norm = filename.replace("\\", "/")
                if (
                    norm.endswith("fastapi/dependencies/utils.py")
                    and funcname == "request_params_to_args"
                ):
                    counts["request_params_to_args"] += ncalls
                elif (
                    norm.endswith("pydantic/type_adapter.py")
                    and funcname == "validate_python"
                ):
                    counts["ta_validate_python"] += ncalls
                elif (
                    norm.endswith("fastapi/dependencies/utils.py")
                    and funcname == "_solve_dependant"
                ):
                    counts["solve_dependant"] += ncalls
                elif (
                    norm.endswith("fastapi/routing.py")
                    and funcname == "_build_response_args"
                ):
                    counts["build_response_args"] += ncalls
                elif norm.endswith("starlette/responses.py") and funcname == "__init__":
                    counts["response_init"] += ncalls
                elif (
                    norm.endswith("starlette/responses.py")
                    and funcname == "init_headers"
                ):
                    counts["init_headers"] += ncalls
            results[name] = counts
        return results

    results = anyio.run(_drive, backend="asyncio")
    assert bg_ran == 51
    assert results["search"] == {
        "request_params_to_args": 0,
        "ta_validate_python": 0,
        "solve_dependant": 0,
        "build_response_args": 0,
        "response_init": 0,
        "init_headers": 0,
    }, results["search"]
    assert results["with_resp"] == {
        "request_params_to_args": 0,
        "ta_validate_python": 0,
        "solve_dependant": 0,
        "build_response_args": 0,
        "response_init": 0,
        "init_headers": 0,
    }, results["with_resp"]
    assert results["with_resp_unannotated"] == {
        "request_params_to_args": 0,
        "ta_validate_python": 0,
        "solve_dependant": 0,
        "build_response_args": 0,
        "response_init": 0,
        "init_headers": 0,
    }, results["with_resp_unannotated"]
    assert results["ping"]["solve_dependant"] == 0, results["ping"]


# ---------------------------------------------------------------------------
# 2. Fast Query Validation, Single-Call Errors, Sub-Deps, and Fallbacks
# ---------------------------------------------------------------------------


def test_pr43_fast_query_errors_single_validation_subdeps_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validator_calls: list[int] = []

    def _check_positive(v: int) -> int:
        validator_calls.append(v)
        if v <= 0:
            raise ValueError("must be > 0")
        return v

    PositiveInt = Annotated[int, AfterValidator(_check_positive)]

    app = FastAPI()

    async def sub_query_dep(
        tenant: str,
        page: PositiveInt = 1,
    ) -> dict[str, Any]:
        return {"tenant": tenant, "page": page}

    @app.get("/dep-search")
    async def dep_search(
        request: Request,
        ctx: Annotated[dict[str, Any], Depends(sub_query_dep)],
        q: str,
        limit: PositiveInt = 10,
    ) -> dict[str, Any]:
        return {
            "ctx": ctx,
            "q": q,
            "limit": limit,
            "raw_q": request.query_params.get("q"),
        }

    # Non-fast fallback shapes: sequence, model, AliasChoices, default_factory, Json
    class _FilterModel(BaseModel):
        tag: str = "all"

    factory_calls = 0

    def _next_token() -> str:
        nonlocal factory_calls
        factory_calls += 1
        return f"tok-{factory_calls}"

    @app.get("/fallback-seq")
    async def fb_seq(tags: Annotated[list[str], Query()]) -> list[str]:
        return tags

    @app.get("/fallback-model")
    async def fb_model(f: Annotated[_FilterModel, Query()]) -> dict[str, str]:
        return {"tag": f.tag}

    @app.get("/fallback-alias")
    async def fb_alias(
        val: Annotated[str, Query(validation_alias=AliasChoices("a", "b"))],
    ) -> dict[str, str]:
        return {"val": val}

    @app.get("/fallback-factory")
    async def fb_factory(
        tok: Annotated[str, Query(default_factory=_next_token)],
    ) -> dict[str, str]:
        return {"tok": tok}

    @app.get("/fallback-validate-default")
    async def fb_val_default(
        n: Annotated[PositiveInt, Query(validate_default=True)] = 1,
    ) -> dict[str, int]:
        return {"n": n}

    @app.get("/cookie-only")
    async def cookie_only(
        session_id: Annotated[str | None, Cookie()] = None,
    ) -> dict[str, Any]:
        return {"sid": session_id}

    with TestClient(app) as client:
        # Percent-encoded + S7 request.query_params consistency
        r_ok = client.get("/dep-search?tenant=acme&page=3&q=hello%20world&limit=5")
        assert r_ok.status_code == 200
        assert r_ok.json() == {
            "ctx": {"tenant": "acme", "page": 3},
            "q": "hello world",
            "limit": 5,
            "raw_q": "hello world",
        }

        # Missing required query param matches get_missing_field_error exactly
        r_miss = client.get("/dep-search?tenant=acme")
        assert r_miss.status_code == 422
        assert r_miss.json()["detail"] == [
            {
                "type": "missing",
                "loc": ["query", "q"],
                "msg": "Field required",
                "input": None,
            }
        ]

        # Single-validation guarantee on invalid values (zero duplicate calls)
        validator_calls.clear()
        r_bad = client.get("/dep-search?tenant=acme&page=2&q=hi&limit=0")
        assert r_bad.status_code == 422
        assert validator_calls == [2, 0]

        # Sub-dep invalid param bails cleanly without running root twice
        validator_calls.clear()
        r_sub_bad = client.get("/dep-search?tenant=acme&page=0&q=hi&limit=5")
        assert r_sub_bad.status_code == 422
        assert validator_calls == [0, 5]

        # Fallback shapes
        assert client.get("/fallback-seq?tags=a&tags=b").json() == ["a", "b"]
        assert client.get("/fallback-model?tag=v1").json() == {"tag": "v1"}
        assert client.get("/fallback-alias?b=hit").json() == {"val": "hit"}
        assert client.get("/fallback-factory").json() == {"tok": "tok-1"}
        assert client.get("/fallback-factory").json() == {"tok": "tok-2"}
        validator_calls.clear()
        assert client.get("/fallback-validate-default").json() == {"n": 1}
        assert validator_calls == [1]
        assert client.get(
            "/cookie-only", headers={"cookie": "session_id=abc"}
        ).json() == {"sid": "abc"}

        # Monkeypatch TypeAdapter.validate_python -> falls back cleanly
        ta_hits = 0
        orig_ta_vp = TypeAdapter.validate_python

        def _spy_ta_vp(self: TypeAdapter[Any], *args: Any, **kwargs: Any) -> Any:
            nonlocal ta_hits
            ta_hits += 1
            return orig_ta_vp(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "validate_python", _spy_ta_vp)
            r_mp = client.get("/dep-search?tenant=acme&page=2&q=hi&limit=4")
            assert r_mp.status_code == 200
        assert ta_hits >= 2

        # Monkeypatch ModelField.validate -> falls back cleanly
        mf_hits = 0
        orig_mf_val = ModelField.validate

        def _spy_mf_val(
            self: ModelField,
            value: Any,
            values: dict[str, Any] | None = None,
            *,
            loc: tuple[int | str, ...] = (),
        ) -> tuple[Any, list[dict[str, Any]]]:
            nonlocal mf_hits
            mf_hits += 1
            return orig_mf_val(self, value, {} if values is None else values, loc=loc)

        with monkeypatch.context() as mp:
            mp.setattr(ModelField, "validate", _spy_mf_val)
            r_mf = client.get("/dep-search?tenant=acme&page=2&q=hi&limit=4")
            assert r_mf.status_code == 200
        assert mf_hits >= 2


# ---------------------------------------------------------------------------
# 3. Response DI Status Codes, Headers, Cookies, BackgroundTasks, Fallbacks
# ---------------------------------------------------------------------------


def test_pr43_response_di_status_headers_cookies_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/model-201", response_model=_ItemOut)
    async def model_201(response: Response) -> _ItemOut:
        response.status_code = 201
        response.headers["X-One"] = "1"
        response.set_cookie("c1", "v1")
        response.set_cookie("c2", "v2")
        return _ItemOut(id=1, name="created")

    @app.get("/model-default-201", response_model=_ItemOut, status_code=201)
    async def model_default_201(response: Response) -> _ItemOut:
        # Leave response.status_code as None and don't touch response.headers
        return _ItemOut(id=2, name="default-201")

    @app.get("/model-no-body/{code}", response_model=_ItemOut)
    async def model_no_body(code: int, response: Response) -> _ItemOut:
        response.status_code = code
        response.headers["X-Code"] = str(code)
        return _ItemOut(id=3, name="ignored")

    @app.get("/unann-no-body/{code}")
    async def unann_no_body(code: int, response: Response) -> dict[str, int]:
        response.status_code = code
        response.headers["X-Code"] = str(code)
        return {"code": code}

    @app.get("/unann-replaced-headers")
    async def unann_replaced_headers(response: Response) -> dict[str, str]:
        response._headers = MutableHeaders({"x-replaced": "yes"})
        return {"ok": "yes"}

    @app.get("/plain-resp", response_class=PlainTextResponse)
    async def plain_resp(response: Response) -> str:
        response.headers["X-Plain"] = "1"
        return "hello"

    with TestClient(app) as client:
        r1 = client.get("/model-201")
        assert r1.status_code == 201
        assert r1.json() == {"id": 1, "name": "created"}
        assert r1.headers["x-one"] == "1"
        set_cookies = r1.headers.get_list("set-cookie")
        assert len(set_cookies) == 2
        assert any("c1=v1" in c for c in set_cookies)
        assert any("c2=v2" in c for c in set_cookies)

        r2 = client.get("/model-default-201")
        assert r2.status_code == 201
        assert r2.json() == {"id": 2, "name": "default-201"}

        for no_body_code in (204, 205, 304):
            rm = client.get(f"/model-no-body/{no_body_code}")
            assert rm.status_code == no_body_code
            assert rm.content == b""
            assert rm.headers["x-code"] == str(no_body_code)

            ru = client.get(f"/unann-no-body/{no_body_code}")
            assert ru.status_code == no_body_code
            assert ru.content == b""
            assert ru.headers["x-code"] == str(no_body_code)

        rr = client.get("/unann-replaced-headers")
        assert rr.status_code == 200
        assert rr.json() == {"ok": "yes"}
        assert rr.headers["x-replaced"] == "yes"

        rp = client.get("/plain-resp")
        assert rp.status_code == 200
        assert rp.text == "hello"
        assert rp.headers["x-plain"] == "1"

        # Monkeypatching Response.init_headers falls back cleanly
        init_h_hits = 0
        orig_init_h = Response.init_headers

        def _spy_init_h(self: Response, headers: Any = None) -> None:
            nonlocal init_h_hits
            init_h_hits += 1
            orig_init_h(self, headers)

        with monkeypatch.context() as mp:
            mp.setattr(Response, "init_headers", _spy_init_h)
            rmp = client.get("/model-201")
            assert rmp.status_code == 201
            assert rmp.headers["x-one"] == "1"
        assert init_h_hits >= 1
