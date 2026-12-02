import dataclasses
import hashlib
import json
import re
from collections.abc import AsyncIterator
from http import HTTPStatus
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Depends, FastAPI, Header, Query
from fastapi import routing as fastapi_routing
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.models import (
    _is_async_gen_callable as _orig_is_async_gen,
)
from fastapi.dependencies.models import _is_gen_callable as _orig_is_gen
from fastapi.responses import PlainTextResponse
from fastapi.routing import APIRoute, _EffectiveRouteContext, iter_route_contexts
from fastapi.sse import EventSourceResponse
from fastapi.testclient import TestClient
from fastapi.utils import generate_unique_id as _orig_generate_unique_id
from pydantic import BaseModel
from starlette.convertors import Convertor, register_url_convertor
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

    from starlette.convertors import CONVERTOR_TYPES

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
