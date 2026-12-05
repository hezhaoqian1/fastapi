"""PR #86 Step 0 Semantic Lock: _FusedAPIRouteApp._call_from_fastapi & Exact BaseModel Response Fast Path."""

import asyncio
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
    HTTPException,
    Request,
    Response,
)
from fastapi import routing as fastapi_routing
from fastapi.exceptions import ResponseValidationError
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

    @app.get("/model", response_model=_SimpleOut)
    async def ep_model() -> _SimpleOut:
        return _SimpleOut(id=7, name="m")

    @app.get("/unann", response_model=None)
    async def ep_unann() -> dict[str, int]:
        return {"v": 3}

    with TestClient(app) as client:
        # Warm up fused route apps
        assert client.post("/echo", json={"id": 1, "name": "a"}).status_code == 200
        assert client.get("/model").json() == {"id": 7, "name": "m", "opt": None}
        assert client.get("/unann").json() == {"v": 3}

        # 1. Monkeypatch json.loads to mutate Request.headers mid-body-parse (TOCTOU)
        orig_loads = json.loads
        orig_req_headers = Request.headers
        loads_hits = 0

        def _mutating_loads(s: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal loads_hits
            loads_hits += 1
            return orig_loads(s, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(json, "loads", _mutating_loads)
            r = client.post(
                "/echo",
                json={"id": 2, "name": "b"},
                headers={"x-test": "1"},
            )
            assert r.status_code == 200
            assert loads_hits >= 1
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
