"""PR #86 Step 0 Semantic Lock: _FusedAPIRouteApp._call_from_fastapi & Exact BaseModel Response Fast Path."""

import asyncio
import cProfile
import dis
import gc
import json
from collections.abc import AsyncIterator, Iterator, Mapping, MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any, Generic, TypeVar

import pytest
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Request,
    Response,
)
from fastapi import routing as fastapi_routing
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.middleware import asyncexitstack as fastapi_mw_astack
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    StreamingResponse,
)
from fastapi.routing import APIRoute
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    PlainValidator,
    RootModel,
    TypeAdapter,
    WrapSerializer,
    WrapValidator,
    computed_field,
    field_serializer,
    field_validator,
    model_serializer,
    model_validator,
)
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.testclient import TestClient

_T = TypeVar("_T")


class _SimpleOut(BaseModel):
    id: int
    name: str
    opt: str | None = None


class _SimpleSub(_SimpleOut):
    secret: str = "hidden"


class _Box(BaseModel, Generic[_T]):
    value: _T


class _Node(BaseModel):
    val: int
    child: "_Node | None" = None


_Node.model_rebuild()


class _MyRoot(RootModel[int]):
    pass


class _MyList(list[Any]):
    pass


class _CustomJSONResponse(JSONResponse):
    def render(self, content: Any) -> bytes:
        return json.dumps({"wrapped": content}, separators=(",", ":")).encode("utf-8")


class _MappingScope(MutableMapping[str, Any]):
    def __init__(self, inner: dict[str, Any]) -> None:
        self._inner = inner

    def __getitem__(self, key: str) -> Any:
        return self._inner[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._inner[key] = value

    def __delitem__(self, key: str) -> None:
        del self._inner[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._inner)

    def __len__(self) -> int:
        return len(self._inner)


async def _call_asgi(
    app: Any,
    scope: Mapping[str, Any],
    *,
    body: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    sent = False
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def _receive() -> MutableMapping[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def _send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        if msg["type"] == "http.response.start":
            status = int(msg["status"])
            resp_headers = list(msg.get("headers", []))
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    await app(scope, _receive, _send)
    return status, resp_headers, b"".join(chunks)


def _http_scope(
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


def test_pr86_call_from_fastapi_core_dispatch_alt_modes_and_errors() -> None:
    """Lock #1: Core JSON/POST/sync/async, BackgroundTasks, dep Response, alt modes 1-5 & errors."""
    bg_ran: list[str] = []
    yield_events: list[str] = []
    app = FastAPI()

    async def req_yield() -> AsyncIterator[str]:
        yield_events.append("req:enter")
        try:
            yield "r"
        finally:
            yield_events.append("req:exit")

    async def fn_yield() -> AsyncIterator[str]:
        yield_events.append("fn:enter")
        try:
            yield "f"
        finally:
            yield_events.append("fn:exit")

    @app.get("/json-unann")
    async def ep_unann() -> dict[str, int]:
        return {"ok": 1}

    @app.get("/json-sync")
    def ep_sync(x: int = 2) -> dict[str, int]:
        return {"x": x}

    @app.post("/json-post", response_model=_SimpleOut)
    async def ep_post(item: _SimpleOut) -> _SimpleOut:
        return item

    @app.get("/bg-empty")
    async def ep_bg_empty(bg: BackgroundTasks) -> dict[str, bool]:
        return {"empty": len(bg.tasks) == 0}

    @app.get("/bg-nonempty", response_model=_SimpleOut)
    async def ep_bg_nonempty(bg: BackgroundTasks) -> _SimpleOut:
        bg.add_task(bg_ran.append, "ran")
        return _SimpleOut(id=1, name="bg")

    @app.get("/dep-resp", response_model=_SimpleOut)
    async def ep_dep_resp(response: Response) -> _SimpleOut:
        response.headers["x-custom"] = "yes"
        response.status_code = 201
        return _SimpleOut(id=2, name="dep")

    @app.delete("/no-content-json", status_code=204)
    async def ep_204_json() -> None:
        return None

    @app.delete("/no-content-resp", status_code=204, response_class=Response)
    async def ep_204_resp() -> None:
        return None

    @app.get("/plain", response_class=PlainTextResponse)
    async def ep_plain() -> str:
        return "hello-plain"

    @app.get("/html", response_class=HTMLResponse)
    async def ep_html() -> str:
        return "<h1>hi</h1>"

    @app.get("/redir", response_class=RedirectResponse)
    async def ep_redir() -> str:
        return "/plain"

    @app.get("/redir-model", response_class=RedirectResponse, response_model=str)
    async def ep_redir_model() -> str:
        return "/html"

    @app.get("/resp-bypass", response_model=_SimpleOut)
    async def ep_resp_bypass() -> Response:
        return JSONResponse({"bypassed": True}, status_code=202)

    @app.get("/direct-stream")
    async def ep_direct_stream() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"a"
            yield b"b"

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/bad-resp", response_model=_SimpleOut)
    async def ep_bad_resp() -> Any:
        return {"id": "not-an-int", "name": "bad"}

    @app.get("/http-err")
    async def ep_http_err() -> dict[str, int]:
        raise HTTPException(status_code=403, detail="nope", headers={"x-e": "1"})

    @app.get("/yield-ok")
    async def ep_yield_ok(
        r: Annotated[str, Depends(req_yield, scope="request")],
        f: Annotated[str, Depends(fn_yield, scope="function")],
    ) -> dict[str, str]:
        yield_events.append("ep")
        return {"r": r, "f": f}

    @app.get("/yield-err")
    async def ep_yield_err(
        r: Annotated[str, Depends(req_yield, scope="request")],
        f: Annotated[str, Depends(fn_yield, scope="function")],
    ) -> dict[str, str]:
        yield_events.append("ep_err")
        raise HTTPException(status_code=409, detail=f"{r}:{f}")

    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/json-unann").json() == {"ok": 1}
        assert client.get("/json-sync?x=9").json() == {"x": 9}
        assert client.post(
            "/json-post", json={"id": 5, "name": "p", "opt": None}
        ).json() == {"id": 5, "name": "p", "opt": None}
        # Invalid JSON body -> 422
        assert (
            client.post(
                "/json-post",
                content=b"{not-json",
                headers={"content-type": "application/json"},
            ).status_code
            == 422
        )
        assert client.get("/bg-empty").json() == {"empty": True}
        assert client.get("/bg-nonempty").json() == {"id": 1, "name": "bg", "opt": None}
        assert bg_ran == ["ran"]

        r_dep = client.get("/dep-resp")
        assert r_dep.status_code == 201
        assert r_dep.headers["x-custom"] == "yes"
        assert r_dep.json() == {"id": 2, "name": "dep", "opt": None}

        r_204j = client.delete("/no-content-json")
        assert r_204j.status_code == 204 and r_204j.content == b""
        r_204r = client.delete("/no-content-resp")
        assert r_204r.status_code == 204 and r_204r.content == b""
        assert client.get("/plain").text == "hello-plain"
        assert client.get("/html").text == "<h1>hi</h1>"
        r_red = client.get("/redir", follow_redirects=False)
        assert r_red.status_code == 307 and r_red.headers["location"] == "/plain"
        r_redm = client.get("/redir-model", follow_redirects=False)
        assert r_redm.status_code == 307 and r_redm.headers["location"] == "/html"
        r_byp = client.get("/resp-bypass")
        assert r_byp.status_code == 202 and r_byp.json() == {"bypassed": True}
        assert client.get("/direct-stream").text == "ab"
        assert client.get("/bad-resp").status_code == 500
        r_err = client.get("/http-err")
        assert r_err.status_code == 403 and r_err.headers["x-e"] == "1"

        yield_events.clear()
        assert client.get("/yield-ok").json() == {"r": "r", "f": "f"}
        assert yield_events == [
            "req:enter",
            "fn:enter",
            "ep",
            "fn:exit",
            "req:exit",
        ]
        yield_events.clear()
        assert client.get("/yield-err").status_code == 409
        assert yield_events == [
            "req:enter",
            "fn:enter",
            "ep_err",
            "fn:exit",
            "req:exit",
        ]

    with TestClient(app, raise_server_exceptions=True) as client_raise:
        with pytest.raises(ResponseValidationError):
            client_raise.get("/bad-resp")


def test_pr86_toctou_non_dict_scope_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #2: json.loads TOCTOU, non-dict Mapping scope, serialize_response/TypeAdapter/AsyncExitStack patches."""
    app = FastAPI()

    @app.post("/echo", response_model=_SimpleOut)
    async def ep_echo(item: _SimpleOut, request: Request) -> _SimpleOut:
        _ = request.headers.get("x-test")
        return item

    @app.post("/echo-lazy")
    async def ep_echo_lazy(
        item: _SimpleOut, x_test: Annotated[str | None, Header()] = None
    ) -> dict[str, Any]:
        return {"id": item.id, "x_test": x_test}

    @app.get("/model", response_model=_SimpleOut)
    async def ep_model() -> _SimpleOut:
        return _SimpleOut(id=7, name="m")

    @app.get("/unann", response_model=None)
    async def ep_unann() -> dict[str, int]:
        return {"v": 3}

    with TestClient(app) as client:
        # Warm up fused route apps
        assert client.post("/echo", json={"id": 1, "name": "a"}).status_code == 200
        assert client.post(
            "/echo-lazy", json={"id": 1, "name": "a"}, headers={"x-test": "warm"}
        ).json() == {"id": 1, "x_test": "warm"}
        assert client.get("/model").json() == {"id": 7, "name": "m", "opt": None}
        assert client.get("/unann").json() == {"v": 3}

        # 1. Monkeypatch json.loads to mutate Request.headers mid-body-parse (lazy-stack TOCTOU)
        orig_loads = json.loads
        orig_req_headers = Request.headers
        loads_hits = 0
        patched_hdr_hits = 0

        from starlette.datastructures import Headers

        def _patched_headers(req_self: Request) -> Headers:
            nonlocal patched_hdr_hits
            patched_hdr_hits += 1
            return Headers({"x-test": "patched-mid-parse"})

        def _mutating_loads(s: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal loads_hits
            loads_hits += 1
            req_cls_any: Any = Request
            req_cls_any.headers = property(_patched_headers)
            return orig_loads(s, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(json, "loads", _mutating_loads)
            try:
                r = client.post(
                    "/echo-lazy",
                    json={"id": 2, "name": "b"},
                    headers={"x-test": "original"},
                )
                assert r.status_code == 200
                assert r.json() == {"id": 2, "x_test": "patched-mid-parse"}
                assert loads_hits >= 1
                assert patched_hdr_hits >= 1
            finally:
                req_cls_restore: Any = Request
                req_cls_restore.headers = orig_req_headers
            assert Request.headers is orig_req_headers

        # 2. Monkeypatch fastapi.routing.serialize_response
        ser_hits = 0
        routing_any: Any = fastapi_routing
        orig_ser = routing_any.serialize_response

        async def _spy_ser(*args: Any, **kwargs: Any) -> Any:
            nonlocal ser_hits
            ser_hits += 1
            return await orig_ser(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "serialize_response", _spy_ser)
            assert client.get("/model").json()["id"] == 7
            assert ser_hits >= 1

        # 3. Monkeypatch TypeAdapter.validate_python on response_model route
        vp_hits = 0
        orig_vp = TypeAdapter.validate_python

        def _spy_vp(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal vp_hits
            vp_hits += 1
            return orig_vp(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "validate_python", _spy_vp)
            assert client.get("/model").json()["id"] == 7
            assert vp_hits >= 1

        # 4. Monkeypatch TypeAdapter.dump_json on response_model route
        dj_hits = 0
        orig_dj = TypeAdapter.dump_json

        def _spy_dj(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal dj_hits
            dj_hits += 1
            return orig_dj(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(TypeAdapter, "dump_json", _spy_dj)
            assert client.get("/model").json()["id"] == 7
            assert dj_hits >= 1

        # 5. Monkeypatch fastapi.routing.jsonable_encoder on unannotated JSON route
        je_hits = 0
        orig_je = routing_any.jsonable_encoder

        def _spy_je(*args: Any, **kwargs: Any) -> Any:
            nonlocal je_hits
            je_hits += 1
            return orig_je(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "jsonable_encoder", _spy_je)
            assert client.get("/unann").json() == {"v": 3}
            assert je_hits >= 1

        # 6. Monkeypatch fastapi.routing.AsyncExitStack
        aes_hits = 0

        class _SpyStack(AsyncExitStack):
            def __init__(self) -> None:
                nonlocal aes_hits
                aes_hits += 1
                super().__init__()

        with monkeypatch.context() as mp:
            mp.setattr(fastapi_routing, "AsyncExitStack", _SpyStack)
            mp.setattr(fastapi_mw_astack, "AsyncExitStack", _SpyStack)
            assert client.get("/model").json()["id"] == 7
            assert aes_hits >= 1

    # 7. Non-dict MutableMapping scope directly to route.app
    model_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/model"
    )
    raw_scope = _http_scope("GET", "/model")
    raw_scope["path_params"] = {}
    raw_scope["fastapi_middleware_astack"] = AsyncExitStack()
    st, _hdrs, body = asyncio.run(_call_asgi(model_route.app, _MappingScope(raw_scope)))
    assert st == 200
    assert json.loads(body) == {"id": 7, "name": "m", "opt": None}


def test_pr86_exact_basemodel_and_list_adversarial_pydantic_v2_matrix() -> None:
    """Lock #3: Adversarial Pydantic v2 matrix for single & list[ExactBaseModel] response_model."""
    counters: dict[str, int] = {
        "after": 0,
        "wrap": 0,
        "inherited_after": 0,
        "root_after": 0,
        "rec_after": 0,
        "before": 0,
        "field_val": 0,
        "post_init": 0,
        "nested_always": 0,
        "ann_after": 0,
        "ann_before": 0,
        "ann_wrap": 0,
        "ann_plain": 0,
        "ann_plain_ser": 0,
        "ann_wrap_ser": 0,
        "list_plain_ser": 0,
    }

    class _AlwaysModel(BaseModel):
        model_config = ConfigDict(revalidate_instances="always")
        x: int

    class _SubInstModel(BaseModel):
        model_config = ConfigDict(revalidate_instances="subclass-instances")
        x: int

    class _SubOfSubInst(_SubInstModel):
        extra_secret: str = "nope"

    class _NeverModel(BaseModel):
        model_config = ConfigDict(revalidate_instances="never")
        x: int

    class _StrictModel(BaseModel):
        model_config = ConfigDict(strict=True)
        x: int

    class _AllowExtraModel(BaseModel):
        model_config = ConfigDict(extra="allow")
        x: int

    class _AfterModel(BaseModel):
        x: int

        @model_validator(mode="after")
        def _after(self) -> "_AfterModel":
            counters["after"] += 1
            return self

    class _InheritedAfter(_AfterModel):
        y: str = "ok"

        @model_validator(mode="after")
        def _after2(self) -> "_InheritedAfter":
            counters["inherited_after"] += 1
            return self

    class _WrapModel(BaseModel):
        x: int

        @model_validator(mode="wrap")
        @classmethod
        def _wrap(cls, v: Any, handler: Any) -> Any:
            counters["wrap"] += 1
            return handler(v)

    class _RootAfter(RootModel[int]):
        @model_validator(mode="after")
        def _ra(self) -> "_RootAfter":
            counters["root_after"] += 1
            return self

    class _RecAfter(BaseModel):
        v: int
        nxt: "_RecAfter | None" = None

        @model_validator(mode="after")
        def _reca(self) -> "_RecAfter":
            counters["rec_after"] += 1
            return self

    _RecAfter.model_rebuild()

    class _BeforeFieldPostModel(BaseModel):
        x: int

        @model_validator(mode="before")
        @classmethod
        def _bef(cls, v: Any) -> Any:
            counters["before"] += 1
            return v

        @field_validator("x")
        @classmethod
        def _fv(cls, v: int) -> int:
            counters["field_val"] += 1
            return v

        def model_post_init(self, __context: Any) -> None:
            counters["post_init"] += 1

    class _NestedAlwaysChild(BaseModel):
        model_config = ConfigDict(revalidate_instances="always")
        n: int

        @model_validator(mode="after")
        def _na(self) -> "_NestedAlwaysChild":
            counters["nested_always"] += 1
            return self

    class _OuterNever(BaseModel):
        model_config = ConfigDict(revalidate_instances="never")
        child: _NestedAlwaysChild

    class _RichSerModel(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        a: int = Field(default=1, serialization_alias="alpha")
        b: str | None = None
        c: int = 10

        @field_serializer("a")
        def _ser_a(self, v: int) -> int:
            return v * 10

        @computed_field
        def total(self) -> int:
            return self.a + self.c

    class _ModelSerModel(BaseModel):
        x: int

        @model_serializer
        def _mser(self) -> dict[str, int]:
            return {"doubled": self.x * 2}

    class _DeferredModel(BaseModel):
        model_config = ConfigDict(defer_build=True)
        k: int

    def _inc_after(v: _SimpleOut) -> _SimpleOut:
        counters["ann_after"] += 1
        return v

    def _inc_before(v: Any) -> Any:
        counters["ann_before"] += 1
        return v

    def _inc_wrap(v: Any, h: Any) -> Any:
        counters["ann_wrap"] += 1
        return h(v)

    def _inc_plain(v: Any) -> _SimpleOut:
        counters["ann_plain"] += 1
        return v if isinstance(v, _SimpleOut) else _SimpleOut.model_validate(v)

    def _ser_plain(v: _SimpleOut) -> dict[str, Any]:
        counters["ann_plain_ser"] += 1
        return {"ps": v.id}

    def _ser_wrap(v: _SimpleOut, nxt: Any) -> Any:
        counters["ann_wrap_ser"] += 1
        res = nxt(v)
        res["ws"] = True
        return res

    def _ser_list_plain(v: list[_SimpleOut]) -> dict[str, int]:
        counters["list_plain_ser"] += 1
        return {"count": len(v)}

    app = FastAPI()

    @app.get("/simple", response_model=_SimpleOut)
    async def ep_simple() -> _SimpleOut:
        return _SimpleOut(id=1, name="ok")

    @app.get("/simple-sub", response_model=_SimpleOut)
    async def ep_simple_sub() -> _SimpleOut:
        return _SimpleSub(id=1, name="sub", secret="MUST_NOT_LEAK")

    @app.get("/simple-dict", response_model=_SimpleOut)
    async def ep_simple_dict() -> Any:
        return {"id": "42", "name": "coerced", "secret": "strip"}

    @app.get("/generic", response_model=_Box[int])
    async def ep_generic() -> _Box[int]:
        return _Box[int](value=99)

    @app.get("/recursive", response_model=_Node)
    async def ep_recursive() -> _Node:
        return _Node(val=1, child=_Node(val=2))

    @app.get("/root", response_model=_MyRoot)
    async def ep_root() -> _MyRoot:
        return _MyRoot(7)

    @app.get("/always-bad", response_model=_AlwaysModel)
    async def ep_always_bad() -> _AlwaysModel:
        bad_x: Any = "bad"
        return _AlwaysModel.model_construct(x=bad_x)

    @app.get("/always-list-bad", response_model=list[_AlwaysModel])
    async def ep_always_list_bad() -> list[_AlwaysModel]:
        bad_x: Any = "bad"
        return [_AlwaysModel.model_construct(x=bad_x)]

    @app.get("/subinst-exact", response_model=_SubInstModel)
    async def ep_subinst_exact() -> _SubInstModel:
        return _SubInstModel(x=5)

    @app.get("/subinst-sub", response_model=_SubInstModel)
    async def ep_subinst_sub() -> _SubInstModel:
        return _SubOfSubInst(x=6, extra_secret="strip")

    @app.get("/never-construct", response_model=_NeverModel)
    async def ep_never_construct() -> _NeverModel:
        return _NeverModel.model_construct(x=7)

    @app.get("/strict", response_model=_StrictModel)
    async def ep_strict() -> _StrictModel:
        return _StrictModel(x=8)

    @app.get("/allow-extra", response_model=_AllowExtraModel)
    async def ep_allow_extra() -> _AllowExtraModel:
        return _AllowExtraModel.model_validate({"x": 9, "bonus": "kept"})

    @app.get("/after", response_model=_AfterModel)
    async def ep_after() -> _AfterModel:
        return _AfterModel(x=1)

    @app.get("/after-list", response_model=list[_AfterModel])
    async def ep_after_list() -> list[_AfterModel]:
        return [_AfterModel(x=1)]

    @app.get("/inh-after", response_model=_InheritedAfter)
    async def ep_inh_after() -> _InheritedAfter:
        return _InheritedAfter(x=1)

    @app.get("/wrap", response_model=_WrapModel)
    async def ep_wrap() -> _WrapModel:
        return _WrapModel(x=2)

    @app.get("/root-after", response_model=_RootAfter)
    async def ep_root_after() -> _RootAfter:
        return _RootAfter(3)

    @app.get("/rec-after", response_model=_RecAfter)
    async def ep_rec_after() -> _RecAfter:
        return _RecAfter(v=1, nxt=_RecAfter(v=2))

    @app.get("/bfp", response_model=_BeforeFieldPostModel)
    async def ep_bfp() -> _BeforeFieldPostModel:
        return _BeforeFieldPostModel(x=10)

    @app.get("/outer-never", response_model=_OuterNever)
    async def ep_outer_never() -> _OuterNever:
        return _OuterNever(child=_NestedAlwaysChild(n=3))

    @app.get("/rich", response_model=_RichSerModel)
    async def ep_rich() -> _RichSerModel:
        return _RichSerModel(a=2)

    @app.get(
        "/rich-unset", response_model=_RichSerModel, response_model_exclude_unset=True
    )
    async def ep_rich_unset() -> _RichSerModel:
        return _RichSerModel(a=2)

    @app.get(
        "/rich-defaults",
        response_model=_RichSerModel,
        response_model_exclude_defaults=True,
    )
    async def ep_rich_defaults() -> _RichSerModel:
        return _RichSerModel(a=1, b=None, c=10)

    @app.get(
        "/rich-none", response_model=_RichSerModel, response_model_exclude_none=True
    )
    async def ep_rich_none() -> _RichSerModel:
        return _RichSerModel(a=2, b=None)

    @app.get(
        "/rich-no-alias",
        response_model=_RichSerModel,
        response_model_by_alias=False,
    )
    async def ep_rich_no_alias() -> _RichSerModel:
        return _RichSerModel(a=2)

    @app.get(
        "/rich-inc-exc",
        response_model=_RichSerModel,
        response_model_include={"a", "c"},
        response_model_exclude={"c"},
    )
    async def ep_rich_inc_exc() -> _RichSerModel:
        return _RichSerModel(a=3, b="x", c=99)

    @app.get("/model-ser", response_model=_ModelSerModel)
    async def ep_model_ser() -> _ModelSerModel:
        return _ModelSerModel(x=4)

    @app.get("/list-empty", response_model=list[_SimpleOut])
    async def ep_list_empty() -> list[_SimpleOut]:
        return []

    @app.get("/list-one", response_model=list[_SimpleOut])
    async def ep_list_one() -> list[_SimpleOut]:
        return [_SimpleOut(id=1, name="one")]

    @app.get("/list-many", response_model=list[_SimpleOut])
    async def ep_list_many() -> list[_SimpleOut]:
        return [_SimpleOut(id=1, name="a"), _SimpleOut(id=2, name="b")]

    @app.get("/list-sub", response_model=list[_SimpleOut])
    async def ep_list_sub() -> list[_SimpleOut]:
        return _MyList([_SimpleSub(id=1, name="s", secret="hide")])

    @app.get(
        "/ann-after", response_model=Annotated[_SimpleOut, AfterValidator(_inc_after)]
    )
    async def ep_ann_after() -> _SimpleOut:
        return _SimpleOut(id=1, name="a")

    @app.get(
        "/ann-before",
        response_model=Annotated[_SimpleOut, BeforeValidator(_inc_before)],
    )
    async def ep_ann_before() -> _SimpleOut:
        return _SimpleOut(id=1, name="b")

    @app.get(
        "/ann-wrap", response_model=Annotated[_SimpleOut, WrapValidator(_inc_wrap)]
    )
    async def ep_ann_wrap() -> _SimpleOut:
        return _SimpleOut(id=1, name="w")

    @app.get(
        "/ann-plain",
        response_model=Annotated[
            _SimpleOut,
            PlainValidator(_inc_plain),
            PlainSerializer(lambda v: {"id": v.id, "name": v.name}),
        ],
    )
    async def ep_ann_plain() -> _SimpleOut:
        return _SimpleOut(id=1, name="p")

    @app.get(
        "/ann-pser", response_model=Annotated[_SimpleOut, PlainSerializer(_ser_plain)]
    )
    async def ep_ann_pser() -> _SimpleOut:
        return _SimpleOut(id=11, name="ps")

    @app.get(
        "/ann-wser", response_model=Annotated[_SimpleOut, WrapSerializer(_ser_wrap)]
    )
    async def ep_ann_wser() -> _SimpleOut:
        return _SimpleOut(id=12, name="ws")

    @app.get(
        "/list-minlen",
        response_model=Annotated[list[_SimpleOut], Field(min_length=1)],
    )
    async def ep_list_minlen() -> list[_SimpleOut]:
        return []

    @app.get(
        "/list-maxlen",
        response_model=Annotated[list[_SimpleOut], Field(max_length=1)],
    )
    async def ep_list_maxlen() -> list[_SimpleOut]:
        return [_SimpleOut(id=1, name="a"), _SimpleOut(id=2, name="b")]

    @app.get(
        "/list-pser",
        response_model=Annotated[list[_SimpleOut], PlainSerializer(_ser_list_plain)],
    )
    async def ep_list_pser() -> list[_SimpleOut]:
        return []

    @app.get("/deferred", response_model=_DeferredModel)
    async def ep_deferred() -> _DeferredModel:
        return _DeferredModel(k=5)

    @app.get(
        "/custom-rc",
        response_model=_SimpleOut,
        response_class=_CustomJSONResponse,
    )
    async def ep_custom_rc() -> _SimpleOut:
        return _SimpleOut(id=8, name="crc")

    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/simple").json() == {"id": 1, "name": "ok", "opt": None}
        r_sub = client.get("/simple-sub").json()
        assert r_sub == {"id": 1, "name": "sub", "opt": None}
        assert "secret" not in r_sub
        assert client.get("/simple-dict").json() == {
            "id": 42,
            "name": "coerced",
            "opt": None,
        }
        assert client.get("/generic").json() == {"value": 99}
        assert client.get("/recursive").json() == {
            "val": 1,
            "child": {"val": 2, "child": None},
        }
        assert client.get("/root").json() == 7

        # revalidate_instances="always" MUST fail on bad model_construct
        assert client.get("/always-bad").status_code == 500
        assert client.get("/always-list-bad").status_code == 500
        assert client.get("/subinst-exact").json() == {"x": 5}
        assert client.get("/subinst-sub").json() == {"x": 6}
        assert client.get("/never-construct").json() == {"x": 7}
        assert client.get("/strict").json() == {"x": 8}
        assert client.get("/allow-extra").json() == {"x": 9, "bonus": "kept"}

        # @model_validator(mode="after"|"wrap") MUST run on EVERY request (construction + response validation)
        counters["after"] = 0
        assert client.get("/after").json() == {"x": 1}
        after_first = counters["after"]
        assert client.get("/after").json() == {"x": 1}
        assert counters["after"] == after_first * 2
        assert after_first == 2

        counters["after"] = 0
        assert client.get("/after-list").json() == [{"x": 1}]
        assert counters["after"] == 2

        counters["inherited_after"] = 0
        assert client.get("/inh-after").json() == {"x": 1, "y": "ok"}
        assert counters["inherited_after"] == 2

        counters["wrap"] = 0
        assert client.get("/wrap").json() == {"x": 2}
        assert counters["wrap"] == 2

        counters["root_after"] = 0
        assert client.get("/root-after").json() == 3
        assert counters["root_after"] == 2

        counters["rec_after"] = 0
        assert client.get("/rec-after").json() == {"v": 1, "nxt": {"v": 2, "nxt": None}}
        assert (
            counters["rec_after"] == 4
        )  # inner + outer (validates child + self) + response validation

        # before/field_validator/post_init run on construction only (NOT re-run on exact revalidate_instances=never)
        counters["before"] = counters["field_val"] = counters["post_init"] = 0
        assert client.get("/bfp").json() == {"x": 10}
        assert counters["before"] == 1
        assert counters["field_val"] == 1
        assert counters["post_init"] == 1

        # Nested revalidate_instances=always inside outer revalidate_instances=never:
        # runs twice during construction (inner + outer field validation), 0 on response validation
        counters["nested_always"] = 0
        assert client.get("/outer-never").json() == {"child": {"n": 3}}
        assert counters["nested_always"] == 2

        # Rich serializers, computed_field, aliases & response_model_* flags
        assert client.get("/rich").json() == {
            "alpha": 20,
            "b": None,
            "c": 10,
            "total": 12,
        }
        assert client.get("/rich-unset").json() == {"alpha": 20, "total": 12}
        assert client.get("/rich-defaults").json() == {"alpha": 10, "total": 11}
        assert client.get("/rich-none").json() == {"alpha": 20, "c": 10, "total": 12}
        assert client.get("/rich-no-alias").json() == {
            "a": 20,
            "b": None,
            "c": 10,
            "total": 12,
        }
        assert client.get("/rich-inc-exc").json() == {"alpha": 30}
        assert client.get("/model-ser").json() == {"doubled": 8}

        # Lists: empty, singleton, multi, MyList subclass with SubModel
        assert client.get("/list-empty").json() == []
        assert client.get("/list-one").json() == [{"id": 1, "name": "one", "opt": None}]
        assert client.get("/list-many").json() == [
            {"id": 1, "name": "a", "opt": None},
            {"id": 2, "name": "b", "opt": None},
        ]
        r_lsub = client.get("/list-sub").json()
        assert r_lsub == [{"id": 1, "name": "s", "opt": None}]
        assert "secret" not in r_lsub[0]

        # Annotated validators & serializers MUST execute
        assert client.get("/ann-after").json()["id"] == 1 and counters["ann_after"] == 1
        assert (
            client.get("/ann-before").json()["id"] == 1 and counters["ann_before"] == 1
        )
        assert client.get("/ann-wrap").json()["id"] == 1 and counters["ann_wrap"] == 1
        assert client.get("/ann-plain").json()["id"] == 1 and counters["ann_plain"] == 1
        assert (
            client.get("/ann-pser").json() == {"ps": 11}
            and counters["ann_plain_ser"] == 1
        )
        assert (
            client.get("/ann-wser").json()["ws"] is True
            and counters["ann_wrap_ser"] == 1
        )

        # Annotated list constraints & PlainSerializer MUST NOT be bypassed by b"[]"
        assert client.get("/list-minlen").status_code == 500
        assert client.get("/list-maxlen").status_code == 500
        assert client.get("/list-pser").json() == {"count": 0}
        assert counters["list_plain_ser"] == 1

        # defer_build=True & custom response_class
        assert client.get("/deferred").json() == {"k": 5}
        assert client.get("/custom-rc").json() == {
            "wrapped": {"id": 8, "name": "crc", "opt": None}
        }


def test_pr86_model_rebuild_and_pluggable_validator_wrapper() -> None:
    """Lock #4: Post-warmup rebuild & wrapped ta.validator (e.g., Pydantic plugin) are respected."""

    class _RebuildOut(BaseModel):
        x: int

    app = FastAPI()

    @app.get("/rb", response_model=_RebuildOut)
    async def ep_rb() -> _RebuildOut:
        return _RebuildOut(x=5)

    with TestClient(app) as client:
        assert client.get("/rb").json() == {"x": 5}

        route = next(
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/rb"
        )
        assert route.response_field is not None
        ta = route.response_field._type_adapter

        # Rebuild model + TypeAdapter after warmup
        _RebuildOut.model_rebuild(force=True)
        ta.rebuild(force=True)
        assert client.get("/rb").json() == {"x": 5}

        # Replace ta.validator with a custom wrapper (simulating PluggableSchemaValidator)
        orig_validator = ta.validator
        wrap_hits = 0

        class _PlugValidator:
            def validate_python(self, value: Any, **kwargs: Any) -> Any:
                nonlocal wrap_hits
                wrap_hits += 1
                return orig_validator.validate_python(value, **kwargs)

        ta_any: Any = ta
        ta_any.validator = _PlugValidator()
        try:
            assert client.get("/rb").json() == {"x": 5}
            assert wrap_hits >= 1
        finally:
            ta_any.validator = orig_validator


def test_pr86_realistic_200_route_app_parity_and_gc_zero_cycles() -> None:
    """Lock #5: All 9 non-stream 200-route manifest routes + empty-list filler + 0 GC cycles."""
    from benchmarks.lab.bench_uvicorn_realistic import (
        _REQ_HEADERS,
        WORKLOAD_MANIFEST,
        build_realistic_app,
    )

    app = build_realistic_app()
    non_stream = [r for r in WORKLOAD_MANIFEST if not r.bucket.startswith("stream_")]
    assert len(non_stream) == 9

    with TestClient(app) as client:
        for req in non_stream:
            if req.json_body is not None:
                resp = client.request(
                    req.method, req.path, headers=_REQ_HEADERS, json=req.json_body
                )
            else:
                resp = client.request(req.method, req.path, headers=_REQ_HEADERS)
            assert resp.status_code == 200, (req.method, req.path, resp.text)
            assert resp.json() is not None

        # Verify empty-list domain filler route too
        r_fill = client.get("/api/v1/core/users/r0", headers=_REQ_HEADERS)
        assert r_fill.status_code == 200
        assert r_fill.json() == []

        mem = client.get("/_bench/mem").json()
        assert mem["open_sessions"] == 0
        assert mem["open_audits"] == 0

    # Steady-state gc.disable() 200-request cycle check on single-model + list + unannotated routes
    app_gc = FastAPI()

    @app_gc.get("/m", response_model=_SimpleOut)
    async def ep_m() -> _SimpleOut:
        return _SimpleOut(id=1, name="gc")

    @app_gc.get("/l0", response_model=list[_SimpleOut])
    async def ep_l0() -> list[_SimpleOut]:
        return []

    @app_gc.get("/l1", response_model=list[_SimpleOut])
    async def ep_l1() -> list[_SimpleOut]:
        return [_SimpleOut(id=2, name="one")]

    @app_gc.post("/p", response_model=_SimpleOut)
    async def ep_p(item: _SimpleOut) -> _SimpleOut:
        return item

    async def _run_gc() -> int:
        scopes = [
            (_http_scope("GET", "/m"), b""),
            (_http_scope("GET", "/l0"), b""),
            (_http_scope("GET", "/l1"), b""),
            (
                _http_scope(
                    "POST", "/p", headers=[(b"content-type", b"application/json")]
                ),
                b'{"id":3,"name":"post"}',
            ),
        ]
        for _ in range(5):
            for sc, b in scopes:
                st, _, _ = await _call_asgi(app_gc, dict(sc), body=b)
                assert st == 200
        gc.collect()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for _ in range(50):
                for sc, b in scopes:
                    st, _, _ = await _call_asgi(app_gc, dict(sc), body=b)
                    assert st == 200
            leaked = gc.collect()
        finally:
            if was_enabled:
                gc.enable()
        return leaked

    assert asyncio.run(_run_gc()) == 0


def test_pr86_structural_bytecode_and_cprofile_fast_path_lock() -> None:
    """Lock #6: Slimmed _call_from_fastapi bytecode, cProfile validate_python=0 fast paths, malformed receive parity."""
    from fastapi.routing import _FusedAPIRouteApp

    # 1. Bytecode frame slimming invariants (baseline: nlocals=100, names=274, code=25964B, EXTENDED_ARG=627)
    code = _FusedAPIRouteApp._call_from_fastapi.__code__
    insns = list(dis.get_instructions(code))
    ext_arg_count = sum(1 for ins in insns if ins.opname == "EXTENDED_ARG")
    assert code.co_cellvars == ()
    assert code.co_freevars == ()
    assert code.co_nlocals <= 86, f"co_nlocals regressed: {code.co_nlocals}"
    assert len(code.co_names) < 256, f"co_names overflowed 255: {len(code.co_names)}"
    assert len(code.co_code) <= 17000, f"co_code regressed: {len(code.co_code)}"
    assert ext_arg_count <= 320, f"EXTENDED_ARG regressed: {ext_arg_count}"

    # 2. cProfile deterministic call-count verification of exact response_model & zero-dep inline paths
    app = FastAPI()
    prebuilt_simple = _SimpleOut(id=1, name="exact")
    prebuilt_sub = _SimpleSub(id=2, name="sub", secret="drop")
    prebuilt_one = _SimpleOut(id=3, name="one")
    prebuilt_many = [
        _SimpleOut(id=1, name="a"),
        _SimpleOut(id=2, name="b"),
        _SimpleOut(id=3, name="c"),
    ]

    @app.get("/health")
    async def ep_health() -> dict[str, str]:
        return {"ok": "1"}

    @app.get("/simple", response_model=_SimpleOut)
    async def ep_simple() -> _SimpleOut:
        return prebuilt_simple

    @app.get("/sub", response_model=_SimpleOut)
    async def ep_sub() -> _SimpleOut:
        return prebuilt_sub

    @app.get("/list-empty", response_model=list[_SimpleOut])
    async def ep_list_empty() -> list[_SimpleOut]:
        return []

    @app.get("/list-one", response_model=list[_SimpleOut])
    async def ep_list_one() -> list[_SimpleOut]:
        return [prebuilt_one]

    @app.get("/list-many", response_model=list[_SimpleOut])
    async def ep_list_many() -> list[_SimpleOut]:
        return list(prebuilt_many)

    @app.post("/post-model", response_model=_SimpleOut)
    async def ep_post_model(item: _SimpleOut) -> _SimpleOut:
        return item

    def _profile_route(path: str, n: int = 20) -> tuple[dict[str, int], bytes]:
        async def _run() -> tuple[dict[str, int], bytes]:
            sc = _http_scope("GET", path)
            st0, _, b0 = await _call_asgi(app, dict(sc))
            assert st0 == 200
            prof = cProfile.Profile()
            prof.enable()
            last_body = b0
            for _ in range(n):
                st, _, last_body = await _call_asgi(app, dict(sc))
                assert st == 200
            prof.disable()
            counts: dict[str, int] = {}
            for entry in prof.getstats():
                c_obj = entry.code
                name = c_obj if isinstance(c_obj, str) else c_obj.co_name
                if "validate_python" in name:
                    counts["validate_python"] = (
                        counts.get("validate_python", 0) + entry.callcount
                    )
                elif "to_json" in name:
                    counts["to_json"] = counts.get("to_json", 0) + entry.callcount
                elif name == "_invoke_endpoint_slow":
                    counts["_invoke_endpoint_slow"] = (
                        counts.get("_invoke_endpoint_slow", 0) + entry.callcount
                    )
            return counts, last_body

        return asyncio.run(_run())

    n_runs = 20
    c_health, b_health = _profile_route("/health", n_runs)
    assert json.loads(b_health) == {"ok": "1"}
    assert c_health.get("_invoke_endpoint_slow", 0) == 0

    c_simple, b_simple = _profile_route("/simple", n_runs)
    assert json.loads(b_simple) == {"id": 1, "name": "exact", "opt": None}
    assert c_simple.get("validate_python", 0) == 0
    assert c_simple.get("to_json", 0) == n_runs
    assert c_simple.get("_invoke_endpoint_slow", 0) == 0

    c_empty, b_empty = _profile_route("/list-empty", n_runs)
    assert b_empty == b"[]"
    assert c_empty.get("validate_python", 0) == 0
    assert c_empty.get("to_json", 0) == 0

    c_one, b_one = _profile_route("/list-one", n_runs)
    assert json.loads(b_one) == [{"id": 3, "name": "one", "opt": None}]
    assert c_one.get("validate_python", 0) == 0
    assert c_one.get("to_json", 0) == n_runs

    c_many, b_many = _profile_route("/list-many", n_runs)
    assert len(json.loads(b_many)) == 3
    assert c_many.get("validate_python", 0) == n_runs
    assert c_many.get("to_json", 0) == n_runs

    c_sub, b_sub = _profile_route("/sub", n_runs)
    assert json.loads(b_sub) == {"id": 2, "name": "sub", "opt": None}
    assert c_sub.get("validate_python", 0) == n_runs

    # 3. Malformed first_msg in single-chunk body fast path maps to HTTP 400 (not unhandled KeyError/TypeError)
    async def _run_malformed_receive() -> tuple[int, bytes]:
        sc = _http_scope(
            "POST", "/post-model", headers=[(b"content-type", b"application/json")]
        )
        status = 0
        chunks: list[bytes] = []

        async def bad_receive() -> Any:
            return {"missing_type_key": True}

        async def send(msg: MutableMapping[str, Any]) -> None:
            nonlocal status
            if msg["type"] == "http.response.start":
                status = msg["status"]
            elif msg["type"] == "http.response.body":
                chunks.append(msg.get("body", b""))

        await app(sc, bad_receive, send)
        return status, b"".join(chunks)

    bad_status, bad_body = asyncio.run(_run_malformed_receive())
    assert bad_status == 400
    assert json.loads(bad_body) == {"detail": "There was an error parsing the body"}

    # 4. Deterministic PluggableSchemaValidator passthrough activation & runtime mutation fallback
    from pydantic.plugin import SchemaTypePath
    from pydantic.plugin._schema_validator import PluggableSchemaValidator

    app_plug = FastAPI()

    @app_plug.get("/plug", response_model=_SimpleOut)
    async def ep_plug() -> _SimpleOut:
        return prebuilt_simple

    plug_route = next(
        r for r in app_plug.routes if isinstance(r, APIRoute) and r.path == "/plug"
    )
    assert plug_route.response_field is not None
    plug_ta: Any = plug_route.response_field._type_adapter
    passthrough_pv = PluggableSchemaValidator(
        plug_ta.core_schema,
        _SimpleOut,
        SchemaTypePath(__name__, "_SimpleOut"),
        "TypeAdapter",
        None,
        plugins=(),
        plugin_settings={},
    )
    # Assign before first request so lazy _FusedAPIRouteApp.__init__ inspects passthrough_pv
    plug_ta.validator = passthrough_pv

    async def _run_plug_profile() -> int:
        sc = _http_scope("GET", "/plug")
        st0, _, _ = await _call_asgi(app_plug, dict(sc))
        assert st0 == 200
        prof = cProfile.Profile()
        prof.enable()
        for _ in range(10):
            st, _, _ = await _call_asgi(app_plug, dict(sc))
            assert st == 200
        prof.disable()
        vp_count = 0
        for entry in prof.getstats():
            c_obj = entry.code
            name = c_obj if isinstance(c_obj, str) else c_obj.co_name
            if "validate_python" in name:
                vp_count += entry.callcount
        return vp_count

    assert asyncio.run(_run_plug_profile()) == 0

    pv_any: Any = passthrough_pv
    orig_vp = pv_any.validate_python
    vp_hits = 0

    def _spy_vp(value: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal vp_hits
        vp_hits += 1
        return orig_vp(value, *args, **kwargs)

    pv_any.validate_python = _spy_vp
    try:
        with TestClient(app_plug) as client:
            assert client.get("/plug").json() == {
                "id": 1,
                "name": "exact",
                "opt": None,
            }
        assert vp_hits >= 1
    finally:
        pv_any.validate_python = orig_vp


def test_pr86_gate2_pass1_audit_repros() -> None:
    """Lock #7: RED->GREEN reproducers for all 5 Gate-2 Pass-1 findings ([P0 #1], [P1 #2..#4], [P2 #5])."""
    from pydantic_core import core_schema

    # --- Finding #1 [P0]: _solve_deps_slow lost lazy_stacks_box on exception ---
    # Repro 1A: sync endpoint with compiled deps, mid-request override to yield dep + exception
    app1a = FastAPI()
    yield_closed = False
    trigger_override = False

    def dep_a() -> str:
        if trigger_override:
            app1a.dependency_overrides[dep_b] = dep_b_yield
        return "a"

    def dep_b() -> str:
        return "b"

    def dep_b_yield() -> Iterator[str]:
        nonlocal yield_closed
        try:
            yield "b-yield"
        finally:
            yield_closed = True

    def dep_c() -> str:
        if trigger_override:
            raise HTTPException(status_code=418, detail="teapot")
        return "c"

    @app1a.get("/repro1a")
    def ep_1a(
        a: Annotated[str, Depends(dep_a)],
        b: Annotated[str, Depends(dep_b)],
        c: Annotated[str, Depends(dep_c)],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c}

    async def _run_1a() -> tuple[int, dict[str, Any]]:
        nonlocal trigger_override
        sc_warm = _http_scope("GET", "/repro1a")
        st0, _, _ = await _call_asgi(app1a, sc_warm)
        assert st0 == 200
        trigger_override = True
        sc = _http_scope("GET", "/repro1a")
        st, _, _ = await _call_asgi(app1a, sc)
        return st, sc

    st_1a, sc_1a = asyncio.run(_run_1a())
    assert st_1a == 418
    assert yield_closed is True
    assert "fastapi_inner_astack" not in sc_1a
    assert "fastapi_function_astack" not in sc_1a
    assert "fastapi_middleware_astack" not in sc_1a

    # Repro 1B: zero overrides / zero monkeypatching — sync endpoint validation error + RuntimeError
    app1b = FastAPI()
    raise_in_dep_err = False

    def dep_hdr(x: Annotated[int, Header()]) -> int:
        return x

    def dep_err() -> str:
        if raise_in_dep_err:
            raise RuntimeError("boom-1b")
        return "ok"

    @app1b.get("/repro1b")
    def ep_1b(
        a: Annotated[int, Depends(dep_hdr)],
        b: Annotated[str, Depends(dep_err)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    async def _run_1b() -> dict[str, Any]:
        nonlocal raise_in_dep_err
        sc_warm = _http_scope("GET", "/repro1b", headers=[(b"x", b"1")])
        st0, _, _ = await _call_asgi(app1b, sc_warm)
        assert st0 == 200
        raise_in_dep_err = True
        sc = _http_scope("GET", "/repro1b", headers=[])
        with pytest.raises(RuntimeError, match="boom-1b"):
            await _call_asgi(app1b, sc)
        return sc

    sc_1b = asyncio.run(_run_1b())
    assert "fastapi_inner_astack" not in sc_1b
    assert "fastapi_function_astack" not in sc_1b
    assert "fastapi_middleware_astack" not in sc_1b

    # --- Finding #2 [P1]: _parse_single_chunk_json_body lost body_read_without_headers & lazy_stacks_box ---
    # Repro 2A: malformed JSON & invalid UTF-8 must materialize request._headers before exception handler
    app2a = FastAPI()
    rve_had_headers: list[bool] = []
    http_exc_had_headers: list[bool] = []

    @app2a.exception_handler(RequestValidationError)
    async def handle_rve(request: Request, exc: RequestValidationError) -> JSONResponse:
        rve_had_headers.append("_headers" in request.__dict__)
        return JSONResponse({"detail": "rve"}, status_code=422)

    @app2a.exception_handler(StarletteHTTPException)
    async def handle_http(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        http_exc_had_headers.append("_headers" in request.__dict__)
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)

    @app2a.post("/items2a", response_model=_SimpleOut)
    async def ep_2a(item: _SimpleOut) -> _SimpleOut:
        return item

    with TestClient(app2a) as client:
        assert client.post("/items2a", json={"id": 1, "name": "ok"}).status_code == 200
        r_bad_json = client.post(
            "/items2a",
            content=b"{bad",
            headers={"content-type": "application/json"},
        )
        assert r_bad_json.status_code == 422
        assert rve_had_headers == [True]
        r_bad_utf8 = client.post(
            "/items2a",
            content=b"\x80\x81",
            headers={"content-type": "application/json"},
        )
        assert r_bad_utf8.status_code == 400
        assert http_exc_had_headers == [True]

    # Repro 2B: missing "headers" (400) & iterator "headers" + bad JSON (422) via b_flag==3 must not leak stacks
    app2b = FastAPI(strict_content_type=False)

    @app2b.post("/items2b", response_model=_SimpleOut)
    async def ep_2b(item: _SimpleOut) -> _SimpleOut:
        return item

    async def _run_2b() -> tuple[int, dict[str, Any], int, dict[str, Any]]:
        sc_warm = _http_scope(
            "POST", "/items2b", headers=[(b"content-type", b"application/json")]
        )
        st0, _, _ = await _call_asgi(app2b, sc_warm, body=b'{"id":1,"name":"ok"}')
        assert st0 == 200
        sc_no_hdr = _http_scope("POST", "/items2b")
        sc_no_hdr.pop("headers", None)
        st_no_hdr, _, _ = await _call_asgi(app2b, sc_no_hdr, body=b"{bad")
        sc_iter_hdr = _http_scope("POST", "/items2b")
        sc_iter_hdr["headers"] = iter([(b"content-type", b"application/json")])
        st_iter_hdr, _, _ = await _call_asgi(app2b, sc_iter_hdr, body=b"{bad")
        return st_no_hdr, sc_no_hdr, st_iter_hdr, sc_iter_hdr

    st_2b_no, sc_2b_no, st_2b_iter, sc_2b_iter = asyncio.run(_run_2b())
    assert st_2b_no == 400
    assert st_2b_iter == 422
    for sc_chk in (sc_2b_no, sc_2b_iter):
        assert "fastapi_inner_astack" not in sc_chk
        assert "fastapi_function_astack" not in sc_chk
        assert "fastapi_middleware_astack" not in sc_chk

    # Repro 2C: patched json.loads mutates Request.headers AND then raises JSONDecodeError (b_flag == 4)
    app2c = FastAPI()
    patched_hdr_2c_calls = 0

    @app2c.post("/items2c", response_model=_SimpleOut)
    async def ep_2c(item: _SimpleOut) -> _SimpleOut:
        return item

    async def _run_2c() -> tuple[int, dict[str, Any]]:
        nonlocal patched_hdr_2c_calls
        sc_warm = _http_scope(
            "POST", "/items2c", headers=[(b"content-type", b"application/json")]
        )
        st0, _, _ = await _call_asgi(app2c, sc_warm, body=b'{"id":1,"name":"ok"}')
        assert st0 == 200
        orig_loads_2c = json.loads
        orig_hdr_2c = Request.headers
        from starlette.datastructures import Headers

        def _custom_hdr_2c(req_self: Request) -> Headers:
            nonlocal patched_hdr_2c_calls
            patched_hdr_2c_calls += 1
            return Headers(scope=req_self.scope)

        def _patch_then_fail_loads(s: Any, *args: Any, **kwargs: Any) -> Any:
            req_any: Any = Request
            req_any.headers = property(_custom_hdr_2c)
            return orig_loads_2c(s, *args, **kwargs)

        json_any: Any = json
        json_any.loads = _patch_then_fail_loads
        sc_fail = _http_scope(
            "POST", "/items2c", headers=[(b"content-type", b"application/json")]
        )
        try:
            st, _, _ = await _call_asgi(app2c, sc_fail, body=b"{bad")
            return st, sc_fail
        finally:
            json_any.loads = orig_loads_2c
            req_restore: Any = Request
            req_restore.headers = orig_hdr_2c

    st_2c, sc_2c = asyncio.run(_run_2c())
    assert st_2c == 422
    assert patched_hdr_2c_calls == 1
    assert "fastapi_inner_astack" not in sc_2c
    assert "fastapi_function_astack" not in sc_2c
    assert "fastapi_middleware_astack" not in sc_2c

    # Repro 2D: patched Request.headers raising HTTPException(401) in b_flag==4 must return 401 (not 500)
    async def _run_2d() -> tuple[int, dict[str, Any]]:
        orig_loads_2d = json.loads
        orig_hdr_2d = Request.headers

        def _deny_hdr(req_self: Request) -> Any:
            raise HTTPException(status_code=401, detail="hdr-denied")

        def _patch_deny_loads(s: Any, *args: Any, **kwargs: Any) -> Any:
            req_any: Any = Request
            req_any.headers = property(_deny_hdr)
            return orig_loads_2d(s, *args, **kwargs)

        json_any: Any = json
        json_any.loads = _patch_deny_loads
        sc_deny = _http_scope(
            "POST", "/items2c", headers=[(b"content-type", b"application/json")]
        )
        try:
            st, _, _ = await _call_asgi(app2c, sc_deny, body=b"{bad")
            return st, sc_deny
        finally:
            json_any.loads = orig_loads_2d
            req_restore: Any = Request
            req_restore.headers = orig_hdr_2d

    st_2d, sc_2d = asyncio.run(_run_2d())
    assert st_2d == 401
    assert "fastapi_inner_astack" not in sc_2d
    assert "fastapi_function_astack" not in sc_2d
    assert "fastapi_middleware_astack" not in sc_2d

    # --- Finding #3 [P1]: _send_response_object lost mw_stack/request_stack on exception ---
    app3 = FastAPI()
    resp_inner_cleaned = False
    resp_mw_cleaned = False
    should_fail_resp = False

    class _FailingResp(Response):
        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            nonlocal resp_inner_cleaned, resp_mw_cleaned
            if should_fail_resp:

                def _mark_inner() -> None:
                    nonlocal resp_inner_cleaned
                    resp_inner_cleaned = True

                def _mark_mw() -> None:
                    nonlocal resp_mw_cleaned
                    resp_mw_cleaned = True

                scope["fastapi_inner_astack"].callback(_mark_inner)
                scope["fastapi_middleware_astack"].callback(_mark_mw)
                raise RuntimeError("boom-resp")
            await super().__call__(scope, receive, send)

    @app3.get("/fail-resp")
    async def ep_3() -> Response:
        return _FailingResp(content=b"ok")

    async def _run_3() -> dict[str, Any]:
        nonlocal should_fail_resp
        sc_warm = _http_scope("GET", "/fail-resp")
        st0, _, _ = await _call_asgi(app3, sc_warm)
        assert st0 == 200
        should_fail_resp = True
        sc = _http_scope("GET", "/fail-resp")
        with pytest.raises(RuntimeError, match="boom-resp"):
            await _call_asgi(app3, sc)
        return sc

    sc_3 = asyncio.run(_run_3())
    assert resp_inner_cleaned is True
    assert resp_mw_cleaned is True
    assert "fastapi_inner_astack" not in sc_3
    assert "fastapi_middleware_astack" not in sc_3

    # --- Finding #4 [P1]: ResponseValidationError.__context__ must be None & single Request reuse ---
    app4 = FastAPI()

    @app4.get("/bad-json", response_model=_SimpleOut)
    async def ep_4_json() -> Any:
        return {"id": "not-an-int", "name": "bad"}

    @app4.get("/bad-plain", response_class=PlainTextResponse, response_model=int)
    async def ep_4_plain() -> Any:
        return "not-an-int"

    with TestClient(app4, raise_server_exceptions=True) as client4:
        with pytest.raises(ResponseValidationError) as exc_json:
            client4.get("/bad-json")
        assert exc_json.value.__context__ is None

        with pytest.raises(ResponseValidationError) as exc_plain:
            client4.get("/bad-plain")
        assert exc_plain.value.__context__ is None

    # Also verify single Request object construction when custom ResponseValidationError handler runs (warm zero-dep route)
    app4_single = FastAPI()
    created_req_ids: list[int] = []
    handler_req_ids: list[int] = []
    fail_single = False
    orig_create_req = fastapi_routing._create_request_obj

    def _spy_create_req(*args: Any, **kwargs: Any) -> Request:
        req = orig_create_req(*args, **kwargs)
        created_req_ids.append(id(req))
        return req

    @app4_single.exception_handler(ResponseValidationError)
    async def handle_rve_4(
        request: Request, exc: ResponseValidationError
    ) -> JSONResponse:
        assert exc.__context__ is None
        handler_req_ids.append(id(request))
        return JSONResponse({"err": "resp"}, status_code=500)

    @app4_single.get("/bad-single", response_model=_SimpleOut)
    async def ep_4_single() -> Any:
        if fail_single:
            return {"id": "bad", "name": "x"}
        return _SimpleOut(id=1, name="ok")

    routing_any4: Any = fastapi_routing
    routing_any4._create_request_obj = _spy_create_req
    try:
        with TestClient(app4_single) as client4s:
            assert client4s.get("/bad-single").status_code == 200
            fail_single = True
            assert client4s.get("/bad-single").status_code == 500
    finally:
        routing_any4._create_request_obj = orig_create_req
    assert len(created_req_ids) == 1
    assert handler_req_ids == created_req_ids

    # --- Finding #5 [P2]: model_config revalidate_instances='always' with custom __get_pydantic_core_schema__ + non-dict ta._config ---
    class _CustomAlways(BaseModel):
        model_config = ConfigDict(revalidate_instances="always")
        x: int

        @classmethod
        def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
            return core_schema.model_schema(
                cls,
                core_schema.model_fields_schema(
                    {"x": core_schema.model_field(core_schema.int_schema())}
                ),
            )

    app5 = FastAPI()

    @app5.get("/custom-always", response_model=_CustomAlways)
    async def ep_5_one() -> Any:
        bad_x: Any = "not-an-int"
        return _CustomAlways.model_construct(x=bad_x)

    @app5.get("/custom-always-list", response_model=list[_CustomAlways])
    async def ep_5_list() -> Any:
        bad_x: Any = "not-an-int"
        return [_CustomAlways.model_construct(x=bad_x)]

    with TestClient(app5, raise_server_exceptions=False) as client5:
        assert client5.get("/custom-always").status_code == 500
        assert client5.get("/custom-always-list").status_code == 500

    # Non-dict ta._config must cause _extract_exact_response_model_fast_spec to decline fast path
    app5_cfg = FastAPI()

    @app5_cfg.get("/cfg", response_model=_SimpleOut)
    async def ep_5_cfg() -> _SimpleOut:
        return _SimpleOut(id=1, name="cfg")

    cfg_route = next(
        r for r in app5_cfg.routes if isinstance(r, APIRoute) and r.path == "/cfg"
    )
    assert cfg_route.response_field is not None
    cfg_ta: Any = cfg_route.response_field._type_adapter
    orig_cfg = cfg_ta._config
    try:

        class _LegacyCfg:
            revalidate_instances = "always"

        cfg_ta._config = _LegacyCfg
        assert fastapi_routing._extract_exact_response_model_fast_spec(
            cfg_route.response_field
        ) == (0, None, None, None, None, None)
    finally:
        cfg_ta._config = orig_cfg
