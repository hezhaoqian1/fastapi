"""PR #85 Step 0 Semantic Lock: Compiled Multi-Layer DI Execution & Fast Query/Async-Gen Parity."""

import asyncio
import cProfile
import gc
import pstats
from collections.abc import AsyncIterator, MutableMapping
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Annotated, Any, Literal
from uuid import UUID

import anyio
import pytest
from fastapi import (
    BackgroundTasks,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
)
from fastapi import concurrency as fastapi_concurrency
from fastapi.dependencies import utils as dep_utils
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import SecurityScopes
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from starlette import datastructures as starlette_ds
from starlette import requests as starlette_requests
from starlette.datastructures import Headers, QueryParams
from starlette.testclient import TestClient


class _PageQuery(BaseModel):
    limit: int = Field(default=10, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    tag: str | None = None


class _RequiredPageQuery(BaseModel):
    limit: int = Field(ge=1)
    tag: str


class _ItemPayload(BaseModel):
    name: str
    qty: int = Field(ge=1)


def _make_asgi_scope(
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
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
        "query_string": query_string,
        "root_path": "",
        "headers": headers or [],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
    }


async def _call_asgi(
    app: FastAPI,
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, bytes]:
    scope = _make_asgi_scope(method, path, query_string=query_string, headers=headers)
    sent_body = False
    status_code = 0
    chunks: list[bytes] = []

    async def _receive() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def _send(message: MutableMapping[str, Any]) -> None:
        nonlocal status_code
        if message["type"] == "http.response.start":
            status_code = int(message["status"])
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    await app(scope, _receive, _send)
    return status_code, b"".join(chunks)


def test_query_model_header_canonical_422_order_and_header_bailout_no_qp_side_effect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #1: _POS_SHAPE_QUERY_MODEL_HEADER canonical 422 ordering, 0/1 headers & header bailout."""
    app = FastAPI()

    async def get_auth(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"scopes": list(security_scopes.scopes), "auth": authorization}

    async def get_ctx_req_hdr(
        principal: Annotated[dict[str, Any], Depends(get_auth)],
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()],
    ) -> dict[str, Any]:
        return {
            "auth": principal["auth"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "tag": pagination.tag,
            "tenant": x_tenant_id,
        }

    async def get_ctx_no_hdr(
        principal: Annotated[dict[str, Any], Depends(get_auth)],
        pagination: Annotated[_PageQuery, Query()],
    ) -> dict[str, Any]:
        return {
            "auth": principal["auth"],
            "limit": pagination.limit,
            "offset": pagination.offset,
        }

    async def get_ctx_raw_hdr(
        pagination: Annotated[_PageQuery, Query()],
        x_raw_key: Annotated[str, Header(convert_underscores=False)] = "def",
    ) -> dict[str, Any]:
        return {"limit": pagination.limit, "raw": x_raw_key}

    @app.get("/req-hdr")
    async def ep_req_hdr(
        ctx: Annotated[dict[str, Any], Depends(get_ctx_req_hdr)],
    ) -> dict[str, Any]:
        return ctx

    @app.get("/no-hdr")
    async def ep_no_hdr(
        ctx: Annotated[dict[str, Any], Depends(get_ctx_no_hdr)],
    ) -> dict[str, Any]:
        return ctx

    @app.get("/raw-hdr")
    async def ep_raw_hdr(
        ctx: Annotated[dict[str, Any], Depends(get_ctx_raw_hdr)],
    ) -> dict[str, Any]:
        return ctx

    with TestClient(app) as client:
        # Happy path (empty query + required header)
        r_ok = client.get(
            "/req-hdr",
            headers={"Authorization": "Bearer tok", "X-Tenant-Id": "t1"},
        )
        assert r_ok.status_code == 200
        assert r_ok.json() == {
            "auth": "Bearer tok",
            "limit": 10,
            "offset": 0,
            "tag": None,
            "tenant": "t1",
        }

        # Happy path (0 headers)
        r_no = client.get("/no-hdr?limit=25&offset=5")
        assert r_no.status_code == 200
        assert r_no.json() == {"auth": None, "limit": 25, "offset": 5}

        # convert_underscores=False
        r_raw = client.get("/raw-hdr?limit=7", headers={"x_raw_key": "custom"})
        assert r_raw.status_code == 200
        assert r_raw.json() == {"limit": 7, "raw": "custom"}

        # Both query invalid AND required header missing -> query error strictly before header error
        r_both = client.get("/req-hdr?limit=0")
        assert r_both.status_code == 422
        locs = [tuple(e["loc"]) for e in r_both.json()["detail"]]
        assert locs == [("query", "limit"), ("header", "x-tenant-id")]

        # Header bailout via patched Headers.get must run cleanly with identical output
        orig_get = Headers.get
        get_hits = 0

        def _spy_get(self: Any, key: str, default: Any = None) -> Any:
            nonlocal get_hits
            get_hits += 1
            return orig_get(self, key, default)

        with monkeypatch.context() as mp:
            mp.setattr(Headers, "get", _spy_get)
            r_bail = client.get(
                "/req-hdr?limit=15&tag=vip",
                headers={"Authorization": "Bearer b", "X-Tenant-Id": "t2"},
            )
            assert r_bail.status_code == 200
            assert r_bail.json() == {
                "auth": "Bearer b",
                "limit": 15,
                "offset": 0,
                "tag": "vip",
                "tenant": "t2",
            }
            assert get_hits >= 1


def test_path_body_canonical_422_order_and_update_user_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #2: _POS_SHAPE_PATH_BODY canonical Path-before-Body 422 order, embed & validate patch."""
    app = FastAPI()

    async def get_ctx(
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "default-t",
    ) -> dict[str, Any]:
        return {"limit": pagination.limit, "tenant": x_tenant_id}

    @app.put("/items/{item_id}")
    async def update_item(
        item_id: UUID,
        payload: _ItemPayload,
        ctx: Annotated[dict[str, Any], Depends(get_ctx)],
    ) -> dict[str, Any]:
        return {
            "id": str(item_id),
            "name": payload.name,
            "qty": payload.qty,
            "tenant": ctx["tenant"],
        }

    @app.put("/embed/{item_id}")
    async def update_embed(
        item_id: UUID,
        payload: Annotated[_ItemPayload, Body(embed=True)],
    ) -> dict[str, Any]:
        return {"id": str(item_id), "name": payload.name, "qty": payload.qty}

    uid = "11111111-2222-3333-4444-555555555555"
    with TestClient(app) as client:
        # 200 happy path
        r_ok = client.put(
            f"/items/{uid}",
            json={"name": "widget", "qty": 3},
            headers={"X-Tenant-Id": "acme"},
        )
        assert r_ok.status_code == 200
        assert r_ok.json() == {
            "id": uid,
            "name": "widget",
            "qty": 3,
            "tenant": "acme",
        }

        # Invalid path only
        r_p = client.put("/items/not-a-uuid", json={"name": "w", "qty": 1})
        assert r_p.status_code == 422
        assert [tuple(e["loc"]) for e in r_p.json()["detail"]] == [("path", "item_id")]

        # Invalid body only
        r_b = client.put(f"/items/{uid}", json={"name": "w", "qty": 0})
        assert r_b.status_code == 422
        assert [tuple(e["loc"]) for e in r_b.json()["detail"]] == [
            ("body", "qty"),
        ]

        # Both invalid -> path strictly before body
        r_both = client.put("/items/not-a-uuid", json={"name": "w", "qty": 0})
        assert r_both.status_code == 422
        assert [tuple(e["loc"]) for e in r_both.json()["detail"]] == [
            ("path", "item_id"),
            ("body", "qty"),
        ]

        # Body(embed=True)
        r_emb = client.put(f"/embed/{uid}", json={"payload": {"name": "emb", "qty": 2}})
        assert r_emb.status_code == 200
        assert r_emb.json() == {"id": uid, "name": "emb", "qty": 2}

        # ModelField.validate monkeypatch fallback parity
        dep_utils_any: Any = dep_utils
        mf_cls = dep_utils_any.ModelField
        orig_val = mf_cls.validate
        val_hits = 0

        def _spy_validate(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal val_hits
            val_hits += 1
            return orig_val(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(mf_cls, "validate", _spy_validate)
            r_patch = client.put(f"/items/{uid}", json={"name": "p", "qty": 4})
            assert r_patch.status_code == 200
            assert r_patch.json()["name"] == "p"
            assert val_hits >= 1


def test_cross_step_header_mutation_and_private_headers_override() -> None:
    """Lock #3: Step 0 header mutations (in-place, rebind, _headers) must be observed by Step 1."""
    app = FastAPI()

    async def step0_mutate(
        request: Request,
        mode: str = "inplace",
    ) -> str:
        if mode == "inplace":
            request.scope["headers"].append((b"x-tenant-id", b"from-inplace"))
        elif mode == "rebind":
            request.scope["headers"] = [(b"x-tenant-id", b"from-rebind")]
        elif mode == "private":
            request.__dict__["_headers"] = Headers({"x-tenant-id": "from-private"})
        return mode

    async def step1_read(
        mode: Annotated[str, Depends(step0_mutate)],
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "fallback",
    ) -> dict[str, Any]:
        return {"mode": mode, "limit": pagination.limit, "tenant": x_tenant_id}

    @app.get("/hdr-mut")
    async def ep_hdr_mut(
        ctx: Annotated[dict[str, Any], Depends(step1_read)],
    ) -> dict[str, Any]:
        return ctx

    with TestClient(app) as client:
        for mode, expected in [
            ("inplace", "from-inplace"),
            ("rebind", "from-rebind"),
            ("private", "from-private"),
        ]:
            r = client.get(f"/hdr-mut?mode={mode}&limit=12")
            assert r.status_code == 200
            assert r.json() == {"mode": mode, "limit": 12, "tenant": expected}


def test_query_model_s7_query_params_cache_single_and_multi_param() -> None:
    """Lock #4: S7 _query_params caching, edge-case query syntax, and model_fields_set parity."""
    app = FastAPI()

    @app.get("/qm")
    async def ep_qm(
        request: Request,
        q: Annotated[_PageQuery, Query()],
    ) -> dict[str, Any]:
        return {
            "cached_qp": "_query_params" in request.__dict__,
            "multi_items": list(request.query_params.multi_items()),
            "fields_set": sorted(q.model_fields_set),
            "data": q.model_dump(),
        }

    with TestClient(app) as client:
        # Single param
        r1 = client.get("/qm?limit=20")
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["cached_qp"] is True
        assert d1["multi_items"] == [["limit", "20"]]
        assert d1["fields_set"] == ["limit"]
        assert d1["data"] == {"limit": 20, "offset": 0, "tag": None}

        # Multi param + unknown extra excluded from model_fields_set
        r2 = client.get("/qm?limit=20&offset=5&unknown=foo")
        assert r2.status_code == 200
        d2 = r2.json()
        assert d2["cached_qp"] is True
        assert d2["fields_set"] == ["limit", "offset"]
        assert d2["multi_items"] == [
            ["limit", "20"],
            ["offset", "5"],
            ["unknown", "foo"],
        ]

        # Edge-case query strings: empty, flag, '=', 'a=1=2', '&&', '+' space, '%26/%3D'
        for raw_qs, expected_items, expected_tag in [
            ("", [], None),
            ("flag", [["flag", ""]], None),
            ("=", [["", ""]], None),
            ("tag=a=1=2", [["tag", "a=1=2"]], "a=1=2"),
            ("&&tag=ok&&", [["tag", "ok"]], "ok"),
            ("tag=hello+world", [["tag", "hello world"]], "hello world"),
            ("tag=a%26b%3D1", [["tag", "a&b=1"]], "a&b=1"),
        ]:
            url = f"/qm?{raw_qs}" if raw_qs else "/qm"
            r = client.get(url)
            assert r.status_code == 200
            dj = r.json()
            assert dj["multi_items"] == expected_items
            assert dj["data"]["tag"] == expected_tag
            if raw_qs and "%" not in raw_qs:
                assert dj["cached_qp"] is True


def test_query_model_422_error_input_duplicate_extras_and_no_dict_aliasing() -> None:
    """Lock #5: 422 error['input'] preserves duplicate-extra list grouping & never aliases _dict."""
    app = FastAPI()
    alias_check: dict[str, Any] = {}

    @app.exception_handler(RequestValidationError)
    async def custom_rve_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        errs = exc.errors()
        first_input = errs[0].get("input")
        if isinstance(first_input, dict):
            first_input["mutated_sentinel"] = "leaked"
        qp_internal = request.__dict__.get("_query_params")
        alias_check["leaked_into_qp_dict"] = (
            qp_internal is not None and "mutated_sentinel" in qp_internal._dict
        )
        return JSONResponse(status_code=422, content={"detail": errs})

    @app.get("/req-qm")
    async def ep_req_qm(
        q: Annotated[_RequiredPageQuery, Query()],
    ) -> dict[str, Any]:
        return q.model_dump()

    with TestClient(app) as client:
        # Missing required fields + duplicate unknown extras
        r_miss = client.get("/req-qm?extra=1&extra=2&single=x")
        assert r_miss.status_code == 422
        assert alias_check["leaked_into_qp_dict"] is False
        detail_miss = r_miss.json()["detail"]
        assert len(detail_miss) == 2
        for err in detail_miss:
            assert err["input"]["extra"] == ["1", "2"]
            assert err["input"]["single"] == "x"

        # Invalid scalar + duplicate unknown extras
        r_bad = client.get("/req-qm?limit=bad&tag=ok&extra=1&extra=2")
        assert r_bad.status_code == 422
        assert alias_check["leaked_into_qp_dict"] is False
        detail_bad = r_bad.json()["detail"]
        assert detail_bad[0]["loc"] == ["query", "limit"]
        assert detail_bad[0]["input"] == "bad"


def test_query_model_special_configs_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #6: extra=forbid/allow, populate_by_name, AliasChoices, model_validator & patches."""

    class _ForbidQuery(BaseModel):
        model_config = ConfigDict(extra="forbid")
        limit: int = 10

    class _AllowQuery(BaseModel):
        model_config = ConfigDict(extra="allow")
        limit: int = 10

    class _PopByNameQuery(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        page_size: int = Field(default=10, alias="pageSize")

    class _AliasChoicesQuery(BaseModel):
        q: str = Field(validation_alias=AliasChoices("q", "query"))

    class _ValidatedQuery(BaseModel):
        limit: int = 10

        @model_validator(mode="before")
        @classmethod
        def _clamp(cls, data: Any) -> Any:
            if isinstance(data, dict) and data.get("limit") == "max":
                return {**data, "limit": 99}
            return data

    class _MutConfigQuery(BaseModel):
        model_config = ConfigDict(extra="ignore")
        limit: int = 10

    app = FastAPI()

    @app.get("/forbid")
    async def ep_forbid(q: Annotated[_ForbidQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/allow")
    async def ep_allow(q: Annotated[_AllowQuery, Query()]) -> dict[str, Any]:
        return {"limit": q.limit, "extra": q.model_extra}

    @app.get("/pbn")
    async def ep_pbn(q: Annotated[_PopByNameQuery, Query()]) -> dict[str, Any]:
        return {"page_size": q.page_size}

    @app.get("/ac")
    async def ep_ac(q: Annotated[_AliasChoicesQuery, Query()]) -> dict[str, Any]:
        return {"q": q.q}

    @app.get("/val")
    async def ep_val(q: Annotated[_ValidatedQuery, Query()]) -> dict[str, Any]:
        return {"limit": q.limit}

    @app.get("/mut")
    async def ep_mut(q: Annotated[_MutConfigQuery, Query()]) -> dict[str, Any]:
        return {"limit": q.limit}

    with TestClient(app) as client:
        assert client.get("/forbid?limit=5&oops=1").status_code == 422
        assert client.get("/allow?limit=5&x=hello").json() == {
            "limit": 5,
            "extra": {"x": "hello"},
        }
        assert client.get("/pbn?pageSize=25").json() == {"page_size": 25}
        assert client.get("/pbn?page_size=30").json() == {"page_size": 30}
        assert client.get("/ac?query=abc").json() == {"q": "abc"}
        assert client.get("/val?limit=max").json() == {"limit": 99}
        # Duplicate scalar key -> last wins
        assert client.get("/mut?limit=10&limit=20").json() == {"limit": 20}

        # Runtime model_config mutation + TypeAdapter rebuild -> fallback sees updated config
        mut_route: Any = app.routes[-1]
        mut_ta: Any = mut_route.dependant.query_params[0]._type_adapter
        mut_cfg: Any = _MutConfigQuery.model_config
        with monkeypatch.context() as mp:
            mp.setitem(mut_cfg, "extra", "forbid")
            _MutConfigQuery.model_rebuild(force=True)
            mut_ta.rebuild(force=True)
            assert client.get("/mut?limit=5&bad=1").status_code == 422
        _MutConfigQuery.model_rebuild(force=True)
        mut_ta.rebuild(force=True)

        # Monkeypatch QueryParams.get / parse_qsl / starlette.requests.QueryParams
        parse_hits = 0
        starlette_ds_any: Any = starlette_ds
        orig_parse_qsl = starlette_ds_any.parse_qsl

        def _spy_parse_qsl(*args: Any, **kwargs: Any) -> Any:
            nonlocal parse_hits
            parse_hits += 1
            return orig_parse_qsl(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_ds, "parse_qsl", _spy_parse_qsl)
            assert client.get("/mut?limit=17").json() == {"limit": 17}
            assert parse_hits >= 1

        qp_get_hits = 0
        orig_qp_get = QueryParams.get

        def _spy_qp_get(self: Any, key: str, default: Any = None) -> Any:
            nonlocal qp_get_hits
            qp_get_hits += 1
            return orig_qp_get(self, key, default)

        with monkeypatch.context() as mp:
            mp.setattr(QueryParams, "get", _spy_qp_get)
            assert client.get("/mut?limit=19").json() == {"limit": 19}
            assert qp_get_hits >= 1

        qp_cls_hits = 0
        starlette_req_any: Any = starlette_requests
        orig_req_qp_cls = starlette_req_any.QueryParams

        class _SpyQP(QueryParams):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                nonlocal qp_cls_hits
                qp_cls_hits += 1
                super().__init__(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_requests, "QueryParams", _SpyQP)
            assert client.get("/mut?limit=21").json() == {"limit": 21}
            assert qp_cls_hits >= 1
            assert orig_req_qp_cls is QueryParams


def test_async_yield_request_vs_function_scope_lifo_and_nesting() -> None:
    """Lock #7: Single/nested/mixed request+function scopes, use_cache=False & BackgroundTasks LIFO."""
    events: list[str] = []
    app = FastAPI()

    async def req_outer() -> AsyncIterator[str]:
        events.append("req_outer:enter")
        try:
            yield "outer"
        finally:
            events.append("req_outer:exit")

    async def req_inner(
        outer: Annotated[str, Depends(req_outer, scope="request")],
    ) -> AsyncIterator[str]:
        events.append("req_inner:enter")
        try:
            yield f"{outer}+inner"
        finally:
            events.append("req_inner:exit")

    async def fn_dep() -> AsyncIterator[str]:
        events.append("fn_dep:enter")
        try:
            yield "fn"
        finally:
            events.append("fn_dep:exit")

    counter = 0

    async def uncached_req() -> AsyncIterator[int]:
        nonlocal counter
        counter += 1
        cid = counter
        events.append(f"uncached:{cid}:enter")
        try:
            yield cid
        finally:
            events.append(f"uncached:{cid}:exit")

    @app.get("/nested")
    async def ep_nested(
        bg: BackgroundTasks,
        inner: Annotated[str, Depends(req_inner, scope="request")],
        fn_val: Annotated[str, Depends(fn_dep, scope="function")],
    ) -> dict[str, str]:
        events.append("endpoint")

        def _bg() -> None:
            events.append("bg_task")

        bg.add_task(_bg)
        return {"inner": inner, "fn": fn_val}

    @app.get("/uncached")
    async def ep_uncached(
        a: Annotated[int, Depends(uncached_req, use_cache=False, scope="request")],
        b: Annotated[int, Depends(uncached_req, use_cache=False, scope="request")],
    ) -> dict[str, int]:
        events.append("ep_uncached")
        return {"a": a, "b": b}

    with TestClient(app) as client:
        r1 = client.get("/nested")
        assert r1.status_code == 200
        assert r1.json() == {"inner": "outer+inner", "fn": "fn"}
        assert events == [
            "req_outer:enter",
            "req_inner:enter",
            "fn_dep:enter",
            "endpoint",
            "fn_dep:exit",
            "bg_task",
            "req_inner:exit",
            "req_outer:exit",
        ]

        events.clear()
        r2 = client.get("/uncached")
        assert r2.status_code == 200
        assert r2.json() == {"a": 1, "b": 2}
        assert events == [
            "uncached:1:enter",
            "uncached:2:enter",
            "ep_uncached",
            "uncached:2:exit",
            "uncached:1:exit",
        ]


def test_async_yield_exceptions_suppression_and_generator_errors() -> None:
    """Lock #8: Pre-yield errors, bad generators, exception catch/suppress, and teardown errors."""
    events: list[str] = []
    app = FastAPI()

    async def pre_yield_fail() -> AsyncIterator[str]:
        events.append("pre_yield:start")
        raise HTTPException(status_code=418, detail="pre-yield")
        yield "never"  # pragma: no cover

    async def no_yield() -> AsyncIterator[str]:
        if False:
            yield "never"

    async def double_yield() -> AsyncIterator[str]:
        yield "one"
        yield "two"

    async def catch_and_convert() -> AsyncIterator[str]:
        events.append("catch:enter")
        try:
            yield "ok"
        except ValueError:
            events.append("catch:converted")
            raise HTTPException(status_code=409, detail="converted") from None

    async def fn_teardown_http() -> AsyncIterator[str]:
        try:
            yield "ok"
        finally:
            events.append("fn_teardown:raise")
            raise HTTPException(status_code=422, detail="fn-teardown")

    async def req_teardown_boom() -> AsyncIterator[str]:
        try:
            yield "ok"
        finally:
            events.append("req_teardown:boom")
            raise RuntimeError("req-teardown-boom")

    @app.get("/pre")
    async def ep_pre(
        v: Annotated[str, Depends(pre_yield_fail, scope="request")],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/noyield")
    async def ep_noyield(
        v: Annotated[str, Depends(no_yield, scope="request")],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/double-req")
    async def ep_double_req(
        v: Annotated[str, Depends(double_yield, scope="request")],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/double-fn")
    async def ep_double_fn(
        v: Annotated[str, Depends(double_yield, scope="function")],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/convert")
    async def ep_convert(
        v: Annotated[str, Depends(catch_and_convert, scope="function")],
    ) -> dict[str, str]:
        raise ValueError(v)

    @app.get("/fn-td")
    async def ep_fn_td(
        v: Annotated[str, Depends(fn_teardown_http, scope="function")],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/req-td")
    async def ep_req_td(
        v: Annotated[str, Depends(req_teardown_boom, scope="request")],
    ) -> dict[str, str]:
        return {"v": v}

    with TestClient(app, raise_server_exceptions=False) as client:
        r_pre = client.get("/pre")
        assert r_pre.status_code == 418
        assert r_pre.json() == {"detail": "pre-yield"}
        assert events == ["pre_yield:start"]

        assert client.get("/noyield").status_code == 500
        assert client.get("/double-fn").status_code == 500

        events.clear()
        r_conv = client.get("/convert")
        assert r_conv.status_code == 409
        assert r_conv.json() == {"detail": "converted"}
        assert events == ["catch:enter", "catch:converted"]

        events.clear()
        r_fn = client.get("/fn-td")
        assert r_fn.status_code == 422
        assert r_fn.json() == {"detail": "fn-teardown"}
        assert events == ["fn_teardown:raise"]

    with TestClient(app, raise_server_exceptions=True) as client_raise:
        with pytest.raises(RuntimeError, match="generator didn't stop"):
            client_raise.get("/double-req")
        with pytest.raises(RuntimeError, match="req-teardown-boom"):
            client_raise.get("/req-td")


def test_async_yield_mid_anext_stack_mutation_and_late_callbacks() -> None:
    """Lock #9: Mid-anext mutation of fastapi_astack (enter_async_context/push/pop_all) LIFO."""
    events: list[str] = []
    app = FastAPI()

    @asynccontextmanager
    async def _extra_cm(name: str) -> AsyncIterator[None]:
        events.append(f"cm:{name}:enter")
        try:
            yield
        finally:
            events.append(f"cm:{name}:exit")

    async def mutating_push_dep(request: Request) -> AsyncIterator[str]:
        astack: AsyncExitStack = request.scope["fastapi_inner_astack"]
        await astack.enter_async_context(_extra_cm("mid"))

        async def _cb() -> None:
            events.append("late_cb")

        astack.push_async_callback(_cb)
        events.append("dep:yield")
        try:
            yield "ok"
        finally:
            events.append("dep:exit")

    async def pop_all_dep(request: Request) -> AsyncIterator[str]:
        astack: AsyncExitStack = request.scope["fastapi_inner_astack"]
        popped = astack.pop_all()
        events.append("pop_all:yield")
        try:
            yield "popped"
        finally:
            events.append("pop_all:exit")
            await popped.aclose()

    @app.get("/mid-push")
    async def ep_mid_push(
        v: Annotated[str, Depends(mutating_push_dep, scope="request")],
    ) -> dict[str, str]:
        events.append("ep_mid_push")
        return {"v": v}

    @app.get("/mid-pop")
    async def ep_mid_pop(
        v: Annotated[str, Depends(pop_all_dep, scope="request")],
    ) -> dict[str, str]:
        events.append("ep_mid_pop")
        return {"v": v}

    with TestClient(app) as client:
        r1 = client.get("/mid-push")
        assert r1.status_code == 200
        assert events == [
            "cm:mid:enter",
            "dep:yield",
            "ep_mid_push",
            "dep:exit",
            "late_cb",
            "cm:mid:exit",
        ]

        events.clear()
        r2 = client.get("/mid-pop")
        assert r2.status_code == 200
        assert events == [
            "pop_all:yield",
            "ep_mid_pop",
            "pop_all:exit",
        ]


def test_async_yield_with_streaming_response_unscoped_host() -> None:
    """Lock #10: scope='request' async yield stays open across StreamingResponse & populates cleanup_scopes."""
    state: dict[str, Any] = {
        "open": 0,
        "seen_open_during_stream": [],
        "has_cleanup_scopes": False,
    }
    app = FastAPI()

    async def db_dep(request: Request) -> AsyncIterator[str]:
        state["open"] += 1
        state["has_cleanup_scopes"] = "fastapi_async_cleanup_scopes" in request.scope
        try:
            yield "db-conn"
        finally:
            state["open"] -= 1

    @app.get("/stream")
    async def ep_stream(
        db: Annotated[str, Depends(db_dep, scope="request")],
    ) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            for i in range(3):
                state["seen_open_during_stream"].append(state["open"])
                yield f"{db}:{i}\n".encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    with TestClient(app) as client:
        r = client.get("/stream")
        assert r.status_code == 200
        assert r.text == "db-conn:0\ndb-conn:1\ndb-conn:2\n"
        assert state["seen_open_during_stream"] == [1, 1, 1]
        assert state["open"] == 0
        assert state["has_cleanup_scopes"] is True


def test_async_yield_trio_backend_parity() -> None:
    """Lock #11: scope='request' + scope='function' nested async yield & exception conversion under Trio."""
    events: list[str] = []
    app = FastAPI()

    async def req_db() -> AsyncIterator[str]:
        events.append("trio_req:enter")
        try:
            yield "trio-db"
        finally:
            events.append("trio_req:exit")

    async def fn_guard() -> AsyncIterator[str]:
        events.append("trio_fn:enter")
        try:
            yield "trio-fn"
        except KeyError:
            events.append("trio_fn:caught")
            raise HTTPException(status_code=400, detail="trio-caught") from None
        finally:
            events.append("trio_fn:exit")

    @app.get("/trio-ok")
    async def ep_trio_ok(
        db: Annotated[str, Depends(req_db, scope="request")],
        g: Annotated[str, Depends(fn_guard, scope="function")],
    ) -> dict[str, str]:
        events.append("trio_ep")
        return {"db": db, "g": g}

    @app.get("/trio-err")
    async def ep_trio_err(
        db: Annotated[str, Depends(req_db, scope="request")],
        g: Annotated[str, Depends(fn_guard, scope="function")],
    ) -> dict[str, str]:
        raise KeyError(f"{db}:{g}")

    async def _run_trio() -> None:
        st1, body1 = await _call_asgi(app, "GET", "/trio-ok")
        assert st1 == 200
        assert b'"trio-db"' in body1
        assert events == [
            "trio_req:enter",
            "trio_fn:enter",
            "trio_ep",
            "trio_fn:exit",
            "trio_req:exit",
        ]

        events.clear()
        st2, body2 = await _call_asgi(app, "GET", "/trio-err")
        assert st2 == 400
        assert b"trio-caught" in body2
        assert events == [
            "trio_req:enter",
            "trio_fn:enter",
            "trio_fn:caught",
            "trio_fn:exit",
            "trio_req:exit",
        ]

    anyio.run(_run_trio, backend="trio")


def test_async_yield_monkeypatch_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lock #12: Monkeypatching AsyncExitStack, enter_async_context, CancelScope, or shielded CM."""
    closed = 0
    app = FastAPI()

    async def db_dep() -> AsyncIterator[str]:
        nonlocal closed
        try:
            yield "db"
        finally:
            closed += 1

    @app.get("/mp-db")
    async def ep_mp_db(
        db: Annotated[str, Depends(db_dep, scope="request")],
    ) -> dict[str, str]:
        return {"db": db}

    with TestClient(app) as client:
        # Warm compiled plan first
        assert client.get("/mp-db").json() == {"db": "db"}
        assert closed == 1

        # 1. Patch fastapi.dependencies.utils.AsyncExitStack
        class _SubStack(AsyncExitStack):
            pass

        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "AsyncExitStack", _SubStack)
            assert client.get("/mp-db").json() == {"db": "db"}
        assert closed == 2

        # 2. Patch fastapi.concurrency.AsyncExitStack
        with monkeypatch.context() as mp:
            mp.setattr(fastapi_concurrency, "AsyncExitStack", _SubStack)
            assert client.get("/mp-db").json() == {"db": "db"}
        assert closed == 3

        # 3. Patch AsyncExitStack.enter_async_context
        eac_hits = 0
        orig_eac = AsyncExitStack.enter_async_context

        async def _spy_eac(self: Any, cm: Any) -> Any:
            nonlocal eac_hits
            eac_hits += 1
            return await orig_eac(self, cm)

        with monkeypatch.context() as mp:
            mp.setattr(AsyncExitStack, "enter_async_context", _spy_eac)
            assert client.get("/mp-db").json() == {"db": "db"}
        assert closed == 4
        assert eac_hits >= 1

        # 4. Patch fastapi.concurrency.CancelScope
        cs_hits = 0
        concurrency_any: Any = fastapi_concurrency
        orig_cs = concurrency_any.CancelScope

        def _spy_cs(*args: Any, **kwargs: Any) -> Any:
            nonlocal cs_hits
            cs_hits += 1
            return orig_cs(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(fastapi_concurrency, "CancelScope", _spy_cs)
            assert client.get("/mp-db").json() == {"db": "db"}
        assert closed == 5
        assert cs_hits >= 1


def test_dependency_overrides_and_dynamic_override_switch() -> None:
    """Lock #13: Dynamic dependency_overrides toggling on QueryModel+Header and async yield steps."""
    closed_real = 0
    closed_fake = 0
    app = FastAPI()

    async def get_ctx(
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "real-t",
    ) -> dict[str, Any]:
        return {"limit": pagination.limit, "tenant": x_tenant_id}

    async def get_db(
        ctx: Annotated[dict[str, Any], Depends(get_ctx)],
    ) -> AsyncIterator[str]:
        nonlocal closed_real
        try:
            yield f"real:{ctx['tenant']}:{ctx['limit']}"
        finally:
            closed_real += 1

    @app.get("/ov")
    async def ep_ov(
        db: Annotated[str, Depends(get_db, scope="request")],
    ) -> dict[str, str]:
        return {"db": db}

    async def fake_ctx() -> dict[str, Any]:
        return {"limit": 99, "tenant": "fake-t"}

    async def fake_db() -> AsyncIterator[str]:
        nonlocal closed_fake
        try:
            yield "fake-db"
        finally:
            closed_fake += 1

    with TestClient(app) as client:
        # Real path (compiles plan)
        assert client.get("/ov?limit=5").json() == {"db": "real:real-t:5"}
        assert closed_real == 1

        # Override step 1 only
        app.dependency_overrides[get_ctx] = fake_ctx
        assert client.get("/ov?limit=5").json() == {"db": "real:fake-t:99"}
        assert closed_real == 2

        # Override step 2 as well
        app.dependency_overrides[get_db] = fake_db
        assert client.get("/ov?limit=5").json() == {"db": "fake-db"}
        assert closed_fake == 1

        # Clear overrides -> resumes real fast path
        app.dependency_overrides.clear()
        assert client.get("/ov?limit=7").json() == {"db": "real:real-t:7"}
        assert closed_real == 3


def test_gc_disabled_zero_cycle_leak_multi_layer_di() -> None:
    """Lock #14: Under gc.disable(), 250 iterations of 3-layer DI produce 0 cyclic leaks."""
    open_db = 0
    app = FastAPI()

    async def auth(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> str:
        return authorization or "anon"

    async def ctx_dep(
        principal: Annotated[str, Depends(auth)],
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "t0",
    ) -> dict[str, Any]:
        return {
            "p": principal,
            "limit": pagination.limit,
            "t": x_tenant_id,
        }

    async def db_dep(
        ctx: Annotated[dict[str, Any], Depends(ctx_dep)],
    ) -> AsyncIterator[dict[str, Any]]:
        nonlocal open_db
        open_db += 1
        try:
            yield ctx
        finally:
            open_db -= 1

    @app.put("/gc-item/{item_id}")
    async def ep_gc(
        item_id: UUID,
        payload: _ItemPayload,
        db: Annotated[dict[str, Any], Depends(db_dep, scope="request")],
    ) -> dict[str, Any]:
        return {"id": str(item_id), "name": payload.name, "t": db["t"]}

    uid = "11111111-2222-3333-4444-555555555555"
    hdrs = [
        (b"authorization", b"Bearer tok"),
        (b"x-tenant-id", b"t-prod"),
        (b"content-type", b"application/json"),
    ]
    body = b'{"name":"gc-test","qty":2}'

    async def _run_loop() -> int:
        # Warmup
        for _ in range(10):
            st, _ = await _call_asgi(
                app,
                "PUT",
                f"/gc-item/{uid}",
                query_string=b"limit=15",
                headers=hdrs,
                body=body,
            )
            assert st == 200
        gc.collect()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for _ in range(250):
                st, _ = await _call_asgi(
                    app,
                    "PUT",
                    f"/gc-item/{uid}",
                    query_string=b"limit=15",
                    headers=hdrs,
                    body=body,
                )
                assert st == 200
            leaked = gc.collect()
        finally:
            if was_enabled:
                gc.enable()
        return leaked

    leaked_cycles = asyncio.run(_run_loop())
    assert open_db == 0
    assert leaked_cycles == 0, f"Detected {leaked_cycles} unreachable cyclic objects!"


def test_pr85_structural_cprofile_specialized_di_paths() -> None:
    """Lock #15: Structural cProfile verifying hot 3-layer DI skips monolithic extractors & 9-tuple prep."""
    app = FastAPI()

    async def auth(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> str:
        return authorization or "anon"

    async def ctx_dep(
        principal: Annotated[str, Depends(auth)],
        pagination: Annotated[_PageQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "t0",
    ) -> dict[str, Any]:
        return {"p": principal, "limit": pagination.limit, "t": x_tenant_id}

    async def db_dep(
        ctx: Annotated[dict[str, Any], Depends(ctx_dep)],
    ) -> AsyncIterator[dict[str, Any]]:
        yield ctx

    @app.put("/struct/{item_id}")
    async def ep_struct(
        item_id: UUID,
        payload: _ItemPayload,
        db: Annotated[dict[str, Any], Depends(db_dep, scope="request")],
    ) -> dict[str, Any]:
        return {"id": str(item_id), "name": payload.name, "limit": db["limit"]}

    uid = "11111111-2222-3333-4444-555555555555"
    hdrs = [
        (b"authorization", b"Bearer tok"),
        (b"x-tenant-id", b"t-prod"),
        (b"content-type", b"application/json"),
    ]
    body = b'{"name":"struct","qty":1}'

    async def _run() -> dict[str, int]:
        for _ in range(5):
            st, _ = await _call_asgi(
                app,
                "PUT",
                f"/struct/{uid}",
                query_string=b"limit=15",
                headers=hdrs,
                body=body,
            )
            assert st == 200
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(50):
            st, _ = await _call_asgi(
                app,
                "PUT",
                f"/struct/{uid}",
                query_string=b"limit=15",
                headers=hdrs,
                body=body,
            )
            assert st == 200
        pr.disable()
        stats_obj: Any = pstats.Stats(pr)
        counts: dict[str, int] = {
            "_extract_pos_call_args": 0,
            "_extract_pos_query_model_header_args": 0,
            "_extract_pos_path_body_args": 0,
            "_prepare_direct_async_gen_batch": 0,
            "_prepare_request_async_gen_batch": 0,
            "_create_and_enter_cleanup_scope_fast": 0,
            "_get_query_params_fast": 0,
        }
        for (_fn, _ln, name), (cc, _nc, _tt, _ct, _c) in stats_obj.stats.items():
            if name in counts:
                counts[name] += cc
        return counts

    counts = asyncio.run(_run())
    assert counts["_extract_pos_call_args"] == 0, counts
    assert counts["_extract_pos_query_model_header_args"] == 50, counts
    assert counts["_extract_pos_path_body_args"] == 50, counts
    assert counts["_prepare_direct_async_gen_batch"] == 0, counts
    assert counts["_prepare_request_async_gen_batch"] == 50, counts
    assert counts["_create_and_enter_cleanup_scope_fast"] == 0, counts
    assert counts["_get_query_params_fast"] == 0, counts


def test_pr85_four_pillar_audit_findings_param_model_inner_missing_and_proxy_cancel_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #16: 4-pillar audit [P1] inner missing ValidationError input isolation & [P2] ProxyCancelScope."""

    # [P1] Inner @field_validator missing ValidationError must NEVER overwrite or inject extras/headers
    class _InnerMissing(BaseModel):
        a: str
        b: str = "ok"

        @field_validator("a")
        @classmethod
        def _check_a(cls, v: str) -> str:
            if v == "boom":
                raise ValidationError.from_exception_data(
                    "Inner",
                    [{"type": "missing", "loc": (), "input": {"custom_inner": 1}}],
                )
            return v

    app_pm = FastAPI()

    @app_pm.get("/q")
    async def _ep_q(q: Annotated[_InnerMissing, Query()]) -> dict[str, str]:
        return q.model_dump()

    @app_pm.get("/h")
    async def _ep_h(h: Annotated[_InnerMissing, Header()]) -> dict[str, str]:
        return h.model_dump()

    @app_pm.get("/c")
    async def _ep_c(c: Annotated[_InnerMissing, Cookie()]) -> dict[str, str]:
        return c.model_dump()

    @app_pm.post("/f")
    async def _ep_f(f: Annotated[_InnerMissing, Form()]) -> dict[str, str]:
        return f.model_dump()

    with TestClient(app_pm) as client_pm:
        # Query: zero extras & with duplicate extras -> exact inner input preserved
        r_q0 = client_pm.get("/q?a=boom")
        assert r_q0.status_code == 422
        assert r_q0.json()["detail"][0]["input"] == {"custom_inner": 1}

        r_q1 = client_pm.get("/q?a=boom&extra=1&extra=2")
        assert r_q1.status_code == 422
        assert r_q1.json()["detail"][0]["input"] == {"custom_inner": 1}

        # Real top-level missing field on Query STILL preserves duplicate extras
        r_q_miss = client_pm.get("/q?extra=1&extra=2")
        assert r_q_miss.status_code == 422
        assert r_q_miss.json()["detail"][0]["input"] == {"extra": ["1", "2"]}

        # Header: MUST NOT leak authorization / x-secret / host headers into error["input"]
        r_h = client_pm.get(
            "/h",
            headers={"a": "boom", "authorization": "Bearer topsecret", "x-secret": "s"},
        )
        assert r_h.status_code == 422
        assert r_h.json()["detail"][0]["input"] == {"custom_inner": 1}

        # Cookie: MUST NOT leak extra session cookie into error["input"]
        r_c = client_pm.get("/c", headers={"cookie": "a=boom; session=secret-cookie"})
        assert r_c.status_code == 422
        assert r_c.json()["detail"][0]["input"] == {"custom_inner": 1}

        # Form: MUST NOT leak extra form field into error["input"]
        r_f = client_pm.post("/f", data={"a": "boom", "secret": "form-secret"})
        assert r_f.status_code == 422
        assert r_f.json()["detail"][0]["input"] == {"custom_inner": 1}

    # [P2] CancelScope.__enter__() returning non-self ProxyHandle (single & nested request+function yields)
    events: list[str] = []

    class _ProxyHandle:
        def __init__(self) -> None:
            self.shield = False

    class _ProxyCancelScope:
        def __enter__(self) -> _ProxyHandle:
            events.append("cs:enter")
            return _ProxyHandle()

        def __exit__(self, *args: Any) -> Literal[False]:
            events.append("cs:exit")
            return False

    app_cs = FastAPI()

    async def _req_outer() -> AsyncIterator[str]:
        events.append("req:enter")
        try:
            yield "outer"
        finally:
            events.append("req:exit")

    async def _fn_inner(
        outer: Annotated[str, Depends(_req_outer, scope="request")],
    ) -> AsyncIterator[str]:
        events.append("fn:enter")
        try:
            yield f"{outer}+fn"
        finally:
            events.append("fn:exit")

    @app_cs.get("/proxy-single")
    async def _ep_ps(
        v: Annotated[str, Depends(_req_outer, scope="request")],
    ) -> dict[str, str]:
        events.append("ep:single")
        return {"v": v}

    @app_cs.get("/proxy-nested")
    async def _ep_pn(
        v: Annotated[str, Depends(_fn_inner, scope="function")],
    ) -> dict[str, str]:
        events.append("ep:nested")
        return {"v": v}

    with monkeypatch.context() as mp:
        mp.setattr(anyio, "CancelScope", _ProxyCancelScope)
        mp.setattr(fastapi_concurrency, "CancelScope", _ProxyCancelScope)
        mp.setattr(dep_utils, "CancelScope", _ProxyCancelScope)
        with TestClient(app_cs, raise_server_exceptions=True) as client_cs:
            r1 = client_cs.get("/proxy-single")
            assert r1.status_code == 200
            assert r1.json() == {"v": "outer"}
            assert events.count("cs:enter") == events.count("cs:exit")
            assert events.count("cs:enter") >= 1
            assert "req:enter" in events and "req:exit" in events

            events.clear()
            r2 = client_cs.get("/proxy-nested")
            assert r2.status_code == 200
            assert r2.json() == {"v": "outer+fn"}
            assert events.count("cs:enter") == events.count("cs:exit")
            assert events.count("cs:enter") >= 1
            assert events.index("fn:exit") < events.index("req:exit")
