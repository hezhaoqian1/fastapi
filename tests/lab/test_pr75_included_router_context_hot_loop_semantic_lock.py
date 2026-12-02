import copy
import cProfile
import dataclasses
import gc
import hashlib
import json
import pstats
import re
import weakref
from collections.abc import AsyncIterator
from http import HTTPStatus
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Depends, FastAPI, Header, Query
from fastapi import routing as fastapi_routing
from fastapi.dependencies import models as dep_models
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.models import (
    _is_async_gen_callable as _orig_is_async_gen,
)
from fastapi.dependencies.models import _is_gen_callable as _orig_is_gen
from fastapi.responses import PlainTextResponse
from fastapi.routing import (
    APIRoute,
    _EffectiveRouteContext,
    _RouterIncludeContext,
    iter_route_contexts,
)
from fastapi.sse import EventSourceResponse
from fastapi.testclient import TestClient
from fastapi.utils import (
    generate_unique_id as _orig_generate_unique_id,
)
from fastapi.utils import (
    get_path_param_names as _orig_get_path_param_names,
)
from fastapi.utils import (
    get_value_or_default as _orig_get_value_or_default,
)
from pydantic import BaseModel
from starlette.convertors import CONVERTOR_TYPES, Convertor, register_url_convertor
from starlette.routing import compile_path as _orig_compile_path


class _ItemOut(BaseModel):
    id: int
    name: str


class _ErrOut(BaseModel):
    detail: str
    code: int


class _CustomAPIRoute(APIRoute):
    pass


def _canonical_sha256(schema: dict[str, Any]) -> str:
    raw = json.dumps(schema, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _build_comprehensive_included_app() -> FastAPI:
    app = FastAPI(title="PR75 Lock")

    def auth_dep(x_token: Annotated[str | None, Header()] = None) -> str:
        return x_token or "anon"

    def org_dep(org_id: str) -> str:
        return org_id

    # 1. APIRouter with own prefix, tags, deps, responses
    r_own = APIRouter(
        prefix="/svc",
        tags=["svc"],
        dependencies=[Depends(auth_dep)],
        responses={404: {"model": _ErrOut}},
    )

    @r_own.get("/ping")
    async def svc_ping() -> dict[str, str]:
        """Short summary.\fHidden notes."""
        return {"ok": "ping"}

    @r_own.get("/items/{item_id}")
    async def svc_get_item(
        item_id: int, q: str | None = Query(default=None)
    ) -> _ItemOut:
        return _ItemOut(id=item_id, name=q or "x")

    @r_own.post("/items", status_code=HTTPStatus.CREATED)
    async def svc_create_item(item: _ItemOut) -> _ItemOut:
        return item

    @r_own.get("/stream-jsonl")
    async def svc_stream_jsonl() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=1, name="a")

    @r_own.get("/stream-sse", response_class=EventSourceResponse)
    async def svc_stream_sse() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=2, name="b")

    app.include_router(r_own)

    # 2. APIRouter included with external static prefix + overrides + empty sub-path
    r_ext = APIRouter(responses={404: {"model": _ErrOut}})

    @r_ext.get("")
    async def ext_root() -> dict[str, str]:
        return {"root": "1"}

    @r_ext.get("/{item_id:int}/info")
    async def ext_info(item_id: int) -> _ItemOut:
        return _ItemOut(id=item_id, name="info")

    app.include_router(
        r_ext,
        prefix="/ext/v1",
        tags=["ext"],
        dependencies=[Depends(auth_dep)],
        deprecated=True,
    )

    # 3. Nested routers (2 levels) + custom generate_unique_id + PlainTextResponse
    r_inner = APIRouter()

    @r_inner.get("/hello/{who}")
    async def inner_hello(who: str) -> str:
        return f"hi {who}"

    r_outer = APIRouter(prefix="/nested")
    r_outer.include_router(
        r_inner,
        prefix="/deep",
        default_response_class=PlainTextResponse,
        generate_unique_id_function=lambda r: f"custom_{r.name}",
    )
    app.include_router(r_outer)

    # 4. Parameterized include prefix `{org_id}` (tests same_path_params=False path)
    r_org = APIRouter()

    @r_org.get("/members/{member_id}")
    async def org_member(member_id: int, org: str = Depends(org_dep)) -> dict[str, Any]:
        return {"org": org, "member_id": member_id}

    app.include_router(r_org, prefix="/orgs/{org_id}")

    # 5. Custom APIRoute subclass (must hit conservative _populate_api_route_state fallback)
    r_sub = APIRouter(route_class=_CustomAPIRoute)

    @r_sub.get("/custom")
    async def custom_ep() -> dict[str, bool]:
        return {"custom": True}

    app.include_router(r_sub, prefix="/sub")

    return app


def test_pr75_included_router_full_semantic_parity_and_field_completeness() -> None:
    app = _build_comprehensive_included_app()
    expected_fields = {f.name for f in dataclasses.fields(_EffectiveRouteContext)}

    contexts = list(iter_route_contexts(app.routes))
    eff_contexts = [
        rc._effective_route
        for rc in contexts
        if isinstance(rc._effective_route, _EffectiveRouteContext)
    ]
    assert len(eff_contexts) >= 10

    by_path: dict[str, _EffectiveRouteContext] = {}
    for ctx in eff_contexts:
        # Every dataclass field must be present on __dict__
        missing = expected_fields - set(ctx.__dict__.keys())
        assert not missing, f"Missing fields on _EffectiveRouteContext: {missing}"
        by_path[ctx.path] = ctx

    # Check docstring \f splitting vs empty docstring
    assert by_path["/svc/ping"].description == "Short summary."
    assert by_path["/svc/items/{item_id}"].description == ""

    # Check IntEnum status_code normalized to int
    assert by_path["/svc/items"].status_code == 201
    assert type(by_path["/svc/items"].status_code) is int

    # Check generator stream flags
    assert by_path["/svc/stream-jsonl"].is_json_stream is True
    assert by_path["/svc/stream-jsonl"].is_sse_stream is False
    assert by_path["/svc/stream-sse"].is_sse_stream is True
    assert by_path["/svc/stream-sse"].is_json_stream is False
    assert by_path["/svc/ping"].is_json_stream is False
    assert by_path["/svc/ping"].is_sse_stream is False

    # Check external static prefix, empty sub-path, convertor & unique_id
    assert by_path["/ext/v1"].path_format == "/ext/v1"
    assert by_path["/ext/v1/{item_id:int}/info"].path_format == "/ext/v1/{item_id}/info"
    assert "item_id" in by_path["/ext/v1/{item_id:int}/info"].param_convertors
    assert by_path["/nested/deep/hello/{who}"].unique_id == "custom_inner_hello"
    assert by_path["/nested/deep/hello/{who}"].response_class is PlainTextResponse

    # Check distinct ModelField identities across sibling routes sharing router responses={404: ...}
    f_404_a = by_path["/svc/ping"].response_fields[404]
    f_404_b = by_path["/svc/items/{item_id}"].response_fields[404]
    assert f_404_a is not f_404_b
    assert f_404_a.name != f_404_b.name

    # Check distinct Dependant copies & isolation from original_route
    orig_ext = by_path["/ext/v1"].original_route
    assert isinstance(orig_ext, APIRoute)
    ext_dep = by_path["/ext/v1"].dependant
    assert ext_dep is not None
    assert ext_dep is not orig_ext.dependant
    assert len(ext_dep.dependencies) == 1
    assert len(orig_ext.dependant.dependencies) == 0

    # End-to-end runtime verification via TestClient
    with TestClient(app) as client:
        assert client.get("/svc/ping").json() == {"ok": "ping"}
        assert client.get("/svc/items/7?q=hi").json() == {"id": 7, "name": "hi"}
        r_create = client.post("/svc/items", json={"id": 3, "name": "new"})
        assert r_create.status_code == 201
        assert r_create.json() == {"id": 3, "name": "new"}
        assert client.get("/ext/v1").json() == {"root": "1"}
        assert client.get("/ext/v1/42/info").json() == {"id": 42, "name": "info"}
        r_hello = client.get("/nested/deep/hello/world")
        assert r_hello.text == "hi world"
        assert "text/plain" in r_hello.headers["content-type"]
        assert client.get("/orgs/acme/members/9").json() == {
            "org": "acme",
            "member_id": 9,
        }
        assert client.get("/sub/custom").json() == {"custom": True}

    # Deterministic OpenAPI SHA-256 across two fresh apps
    app2 = _build_comprehensive_included_app()
    assert _canonical_sha256(app.openapi()) == _canonical_sha256(app2.openapi())


def test_pr75_mutation_custom_convertor_and_monkeypatch_observability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Mutating original_route.path_regex before inclusion must NOT be trusted as clean
    app_mut = FastAPI()
    r_mut = APIRouter()

    @r_mut.get("/items/{item_id}")
    async def get_item(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    orig_route = r_mut.routes[0]
    assert isinstance(orig_route, APIRoute)
    orig_route.path_regex = re.compile(r"^/alt/(?P<item_id>[^/]+)$")
    orig_route.methods = {"get"}
    app_mut.include_router(r_mut)
    with TestClient(app_mut) as client:
        assert client.get("/alt/abc").json() == {"item_id": "abc"}
        assert client.get("/items/abc").status_code == 404

    # 2. Custom Starlette URL convertor with include_router prefix
    class _Pr75TagConvertor(Convertor[str]):
        regex = r"tag-[a-z]+"

        def convert(self, value: str) -> str:
            return value

        def to_string(self, value: str) -> str:
            return value

    register_url_convertor("pr75tag", _Pr75TagConvertor())
    try:
        app_conv = FastAPI()
        r_conv = APIRouter()

        @r_conv.get("/t/{tag:pr75tag}")
        async def get_tag(tag: str) -> dict[str, str]:
            return {"tag": tag}

        app_conv.include_router(r_conv, prefix="/v2")
        with TestClient(app_conv) as client:
            assert client.get("/v2/t/tag-ok").json() == {"tag": "tag-ok"}
            assert client.get("/v2/t/bad123").status_code == 404
    finally:
        CONVERTOR_TYPES.pop("pr75tag", None)

    # 3. Monkeypatching compile_path, generate_unique_id, _is_async_gen_callable,
    #    _is_gen_callable, and Dependant.__copy__ must remain observable
    def _make_simple_included_app() -> FastAPI:
        a = FastAPI()
        r = APIRouter(responses={404: {"model": _ErrOut}})

        def d() -> int:
            return 1

        @r.get("/x/{item_id}")
        async def ep(item_id: int) -> _ItemOut:
            return _ItemOut(id=item_id, name="n")

        a.include_router(r, prefix="/p", dependencies=[Depends(d)])
        return a

    cp_hits = 0

    def spy_cp(path: str) -> Any:
        nonlocal cp_hits
        cp_hits += 1
        return _orig_compile_path(path)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "compile_path", spy_cp)
        _ = list(iter_route_contexts(a.routes))
    assert cp_hits > 0

    uid_hits = 0
    orig_resolve_uid = fastapi_routing._resolve_unique_id

    def spy_resolve_uid(route: Any, gen_fn: Any) -> str:
        nonlocal uid_hits
        uid_hits += 1
        return orig_resolve_uid(route, gen_fn)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "_resolve_unique_id", spy_resolve_uid)
        _ = list(iter_route_contexts(a.routes))
    assert uid_hits > 0

    custom_uid_hits = 0

    def spy_custom_uid(route: Any) -> str:
        nonlocal custom_uid_hits
        custom_uid_hits += 1
        return _orig_generate_unique_id(route)

    a_uid = FastAPI()
    r_uid = APIRouter()

    @r_uid.get("/u/{item_id}")
    async def u_ep(item_id: int) -> _ItemOut:
        return _ItemOut(id=item_id, name="u")

    a_uid.include_router(
        r_uid, prefix="/pu", generate_unique_id_function=spy_custom_uid
    )
    _ = list(iter_route_contexts(a_uid.routes))
    assert custom_uid_hits > 0

    ag_hits = 0

    def spy_ag(call: Any) -> bool:
        nonlocal ag_hits
        ag_hits += 1
        return _orig_is_async_gen(call)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "_is_async_gen_callable", spy_ag)
        _ = list(iter_route_contexts(a.routes))
    assert ag_hits > 0

    g_hits = 0

    def spy_g(call: Any) -> bool:
        nonlocal g_hits
        g_hits += 1
        return _orig_is_gen(call)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "_is_gen_callable", spy_g)
        _ = list(iter_route_contexts(a.routes))
    assert g_hits > 0

    dc_hits = 0
    orig_dep_copy = Dependant.__copy__

    def spy_dep_copy(self: Dependant) -> Dependant:
        nonlocal dc_hits
        dc_hits += 1
        return orig_dep_copy(self)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(Dependant, "__copy__", spy_dep_copy)
        _ = list(iter_route_contexts(a.routes))
    assert dc_hits > 0

    # 4. Monkeypatching copy.copy, get_value_or_default, validate_max_body_size,
    #    is_body_allowed_for_status_code, and get_path_param_names must remain observable
    cc_hits = 0
    orig_copy = copy.copy

    def spy_copy(obj: Any) -> Any:
        nonlocal cc_hits
        cc_hits += 1
        return orig_copy(obj)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(copy, "copy", spy_copy)
        _ = list(iter_route_contexts(a.routes))
    assert cc_hits > 0

    gvd_hits = 0

    def spy_gvd(first: Any, *rest: Any) -> Any:
        nonlocal gvd_hits
        gvd_hits += 1
        return _orig_get_value_or_default(first, *rest)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "get_value_or_default", spy_gvd)
        _ = list(iter_route_contexts(a.routes))
    assert gvd_hits > 0

    ppn_hits = 0

    def spy_ppn(path: str) -> set[str]:
        nonlocal ppn_hits
        ppn_hits += 1
        return _orig_get_path_param_names(path)

    with monkeypatch.context() as mp:
        a = _make_simple_included_app()
        mp.setattr(fastapi_routing, "get_path_param_names", spy_ppn)
        _ = list(iter_route_contexts(a.routes))
    assert ppn_hits > 0


def test_pr75_in_place_mutations_direct_call_and_zero_scope_version_bump() -> None:
    # 1. In-place mutation of param_convertors must invalidate _is_api_route_path_clean
    class _UpperConvertor(Convertor[str]):
        regex = "[^/]+"

        def convert(self, value: str) -> str:
            return value.upper()

        def to_string(self, value: str) -> str:
            return value

    r_inplace = APIRouter()

    @r_inplace.get("/items/{code}")
    async def get_code(code: str) -> dict[str, str]:
        return {"code": code}

    orig = r_inplace.routes[0]
    assert isinstance(orig, APIRoute)
    assert fastapi_routing._is_api_route_path_clean(orig) is True
    orig.param_convertors["code"] = _UpperConvertor()
    assert fastapi_routing._is_api_route_path_clean(orig) is False

    app_ip = FastAPI()
    app_ip.include_router(r_inplace)
    with TestClient(app_ip) as client:
        assert client.get("/items/abc").json() == {"code": "ABC"}

    # 2. Mutating route.endpoint invalidates cached _is_generator_endpoint
    r_ep = APIRouter()

    @r_ep.get("/e")
    async def normal_ep() -> dict[str, int]:
        return {"v": 1}

    async def gen_ep() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=1, name="g")

    orig_ep = r_ep.routes[0]
    assert isinstance(orig_ep, APIRoute)
    assert orig_ep.__dict__.get("_is_generator_endpoint") is False
    orig_ep.endpoint = gen_ep
    assert orig_ep.__dict__.get("_is_generator_endpoint") is None
    orig_ep.dependant.call = gen_ep
    app_ep = FastAPI()
    app_ep.include_router(r_ep, prefix="/g")
    ctxs = list(iter_route_contexts(app_ep.routes))
    eff = [
        rc._effective_route
        for rc in ctxs
        if isinstance(rc._effective_route, _EffectiveRouteContext)
    ]
    assert len(eff) == 1
    assert eff[0].is_json_stream is True

    # 3. Direct call to from_api_route without _router_precomputed matches full path
    r_dir = APIRouter()

    @r_dir.get("/d/{x}")
    async def dir_ep(x: int) -> _ItemOut:
        return _ItemOut(id=x, name="d")

    dir_route = r_dir.routes[0]
    assert isinstance(dir_route, APIRoute)
    inc_ctx = _RouterIncludeContext(included_router=r_dir, prefix="/direct")
    direct_ctx = _EffectiveRouteContext.from_api_route(
        original_route=dir_route, include_context=inc_ctx
    )
    assert direct_ctx.path == "/direct/d/{x}"
    assert direct_ctx.path_format == "/direct/d/{x}"
    assert direct_ctx.response_field is not None
    assert direct_ctx.response_field is not dir_route.response_field

    # 4. Materializing included routes must NOT bump global _DEPENDANT_SCOPE_VERSION
    app_ver = FastAPI()
    r_ver = APIRouter()

    def shared_dep() -> int:
        return 7

    for i in range(10):

        def _make_v(idx: int) -> Any:
            async def ep(x: int) -> _ItemOut:
                return _ItemOut(id=x + idx, name="v")

            ep.__name__ = f"ver_ep_{idx}"
            return ep

        r_ver.get(f"/v{i}/{{x}}")(_make_v(i))
    app_ver.include_router(r_ver, prefix="/ver", dependencies=[Depends(shared_dep)])
    before_ver = dep_models._DEPENDANT_SCOPE_VERSION
    _ = list(iter_route_contexts(app_ver.routes))
    after_ver = dep_models._DEPENDANT_SCOPE_VERSION
    assert after_ver == before_ver


def test_pr75_cprofile_hot_loop_call_locks_and_dynamic_app_gc() -> None:
    def _dep() -> int:
        return 1

    def _build_50_route_included_app(*, external_prefix: bool) -> FastAPI:
        app = FastAPI(title="PR75 Lock 50")
        router = APIRouter(
            prefix="" if external_prefix else "/svc",
            tags=[] if external_prefix else ["svc"],
            dependencies=[] if external_prefix else [Depends(_dep)],
            responses={404: {"model": _ErrOut}},
        )
        for i in range(50):

            def _make(idx: int) -> Any:
                async def ep(item_id: int) -> _ItemOut:
                    return _ItemOut(id=item_id + idx, name="ok")

                ep.__name__ = f"ep_{idx}"
                return ep

            router.get(f"/r{i}/{{item_id}}")(_make(i))
        if external_prefix:
            app.include_router(
                router,
                prefix="/ext",
                tags=["ext"],
                dependencies=[Depends(_dep)],
            )
        else:
            app.include_router(router)
        return app

    for ext in (False, True):
        app = _build_50_route_included_app(external_prefix=ext)
        pr = cProfile.Profile()
        pr.enable()
        ctxs = list(iter_route_contexts(app.routes))
        pr.disable()
        assert len(ctxs) >= 50

        counts: dict[str, int] = {}
        st: Any = pstats.Stats(pr)
        for (_fn, _ln, funcname), (_cc, nc, _tt, _ct, _callers) in st.stats.items():
            counts[funcname] = counts.get(funcname, 0) + nc

        assert counts.get("copy", 0) == 0
        assert counts.get("_reconstruct", 0) == 0
        assert counts.get("__newobj__", 0) == 0
        assert counts.get("Default", 0) == 0
        assert counts.get("cleandoc", 0) == 0
        assert counts.get("compile_path", 0) == 0
        assert counts.get("_resolve_unique_id", 0) == 0
        assert counts.get("generate_unique_id", 0) == 0
        assert counts.get("_is_async_gen_callable", 0) == 0
        assert counts.get("_is_gen_callable", 0) == 0
        assert counts.get("get_path_param_names", 0) == 0
        assert counts.get("is_body_allowed_for_status_code", 0) == 0

    # Dynamic App GC lock: 20 fresh included-router apps -> 0 surviving
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        a = _build_50_route_included_app(external_prefix=True)
        ctxs_tmp = list(iter_route_contexts(a.routes))
        schema_tmp = a.openapi()
        del ctxs_tmp, schema_tmp
        refs.append(weakref.ref(a))
        del a
    gc.collect()
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0


def test_pr75_gate2_regressions_and_custom_convertor_coexistence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.datastructures import Default

    # 1. [P1] Explicit Default(PlainTextResponse) on route must win over router's Default(JSONResponse)
    r_def = APIRouter()

    @r_def.get("/txt", response_model=None, response_class=Default(PlainTextResponse))
    def ep_txt() -> Any:
        return "hello"

    app_def = FastAPI()
    app_def.include_router(r_def)
    def_ctxs = [
        rc._effective_route
        for rc in iter_route_contexts(app_def.routes)
        if isinstance(rc._effective_route, _EffectiveRouteContext)
    ]
    assert def_ctxs[0].response_class == Default(PlainTextResponse)
    assert (
        "text/plain"
        in (app_def.openapi()["paths"]["/txt"]["get"]["responses"]["200"]["content"])
    )
    with TestClient(app_def) as client:
        resp = client.get("/txt")
        assert resp.status_code == 200
        assert "text/plain" in resp.headers["content-type"]
        assert resp.text == "hello"

    # 2. [P1] Custom generate_unique_id accessing repr(route), route.dependencies, route.response_fields
    seen_reprs: list[str] = []

    def custom_uid(route: Any) -> str:
        seen_reprs.append(repr(route))
        assert isinstance(route.dependencies, list)
        assert isinstance(route.response_fields, dict)
        return f"uid_{route.name}"

    app_uid = FastAPI(generate_unique_id_function=custom_uid)
    r_uid = APIRouter()

    @r_uid.get("/x")
    def ep_uid() -> dict[str, int]:
        return {"ok": 1}

    app_uid.include_router(r_uid)
    schema_uid = app_uid.openapi()
    assert seen_reprs
    assert schema_uid["paths"]["/x"]["get"]["operationId"] == "uid_ep_uid"

    # 3. [P2] Doubled braces "/items/{{foo}}" must keep router dep's `foo` as Query, NOT Path
    def brace_dep(foo: str = "default") -> str:
        return foo

    r_brace = APIRouter()

    @r_brace.get("/items/{{foo}}")
    def ep_brace() -> dict[str, int]:
        return {"ok": 1}

    app_brace = FastAPI()
    app_brace.include_router(r_brace, dependencies=[Depends(brace_dep)])
    brace_schema = app_brace.openapi()
    brace_params = brace_schema["paths"]["/items/{{foo}}"]["get"]["parameters"]
    foo_param = next(p for p in brace_params if p["name"] == "foo")
    assert foo_param["in"] == "query"

    # 4a. [P2] Monkeypatched _resolve_unique_id must still fire when route.operation_id is set
    op_uid_hits = 0
    orig_resolve = fastapi_routing._resolve_unique_id

    def spy_resolve(route: Any, fn: Any) -> str:
        nonlocal op_uid_hits
        op_uid_hits += 1
        return orig_resolve(route, fn)

    with monkeypatch.context() as mp:
        app_op = FastAPI()
        r_op = APIRouter()

        @r_op.get("/op", operation_id="fixed_op_id")
        def ep_op() -> dict[str, int]:
            return {"ok": 1}

        app_op.include_router(r_op)
        mp.setattr(fastapi_routing, "_resolve_unique_id", spy_resolve)
        _ = list(iter_route_contexts(app_op.routes))
    assert op_uid_hits > 0

    # 4b. [P2] Mutated route.responses/response_fields with disallowed status code 204 must still assert
    r_204 = APIRouter(responses={200: {"model": _ErrOut}})

    @r_204.get("/m204")
    def ep_204() -> dict[str, int]:
        return {"ok": 1}

    orig_204 = r_204.routes[0]
    assert isinstance(orig_204, APIRoute)
    orig_204.responses[204] = {"model": _ErrOut}
    orig_204.response_fields[204] = orig_204.response_fields[200]
    app_204 = FastAPI()
    app_204.include_router(r_204)
    with pytest.raises(AssertionError, match="204"):
        _ = list(iter_route_contexts(app_204.routes))

    # 5. [P3] Non-list Sequence (tuple) tags/dependencies must copy cleanly
    r_seq = APIRouter()

    @r_seq.get("/seq")
    def ep_seq() -> dict[str, int]:
        return {"ok": 1}

    seq_route = r_seq.routes[0]
    assert isinstance(seq_route, APIRoute)
    seq_route_any: Any = seq_route
    seq_route_any.tags = ("t1",)
    app_seq = FastAPI()
    app_seq.include_router(r_seq)
    seq_ctxs = list(iter_route_contexts(app_seq.routes))
    seq_eff = [
        rc._effective_route
        for rc in seq_ctxs
        if isinstance(rc._effective_route, _EffectiveRouteContext)
    ]
    assert seq_eff[0].tags == ["t1"]

    # 6. Registering an unrelated custom convertor must NOT break clean status for normal routes,
    #    while overwriting a built-in convertor ("int") MUST invalidate clean status.
    class _ExtraConv(Convertor[str]):
        regex = "[a-z]+"

        def convert(self, value: str) -> str:
            return value

        def to_string(self, value: str) -> str:
            return value

    register_url_convertor("pr75_extra_only", _ExtraConv())
    try:
        r_coex = APIRouter()

        @r_coex.get("/norm/{item_id:int}")
        def ep_coex(item_id: int) -> dict[str, int]:
            return {"id": item_id}

        orig_coex = r_coex.routes[0]
        assert isinstance(orig_coex, APIRoute)
        assert fastapi_routing._is_api_route_path_clean(orig_coex) is True

        # Overwriting built-in "int" convertor MUST invalidate _is_api_route_path_clean
        orig_int_conv = CONVERTOR_TYPES["int"]
        try:
            CONVERTOR_TYPES["int"] = _ExtraConv()
            assert fastapi_routing._is_api_route_path_clean(orig_coex) is False
        finally:
            CONVERTOR_TYPES["int"] = orig_int_conv
    finally:
        CONVERTOR_TYPES.pop("pr75_extra_only", None)
