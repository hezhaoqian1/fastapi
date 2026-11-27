"""Hardening & differential lock tests for PR #4A (DI/OpenAPI fixes) and PR #4B (nested include_router)."""

import functools
import hashlib
import json
import sys
import types
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from pathlib import Path
from typing import Annotated, Any, Generic, TypeVar

import anyio
import httpx
import pytest
from fastapi import (
    APIRouter,
    Cookie,
    Depends,
    FastAPI,
    Form,
    Header,
    Query,
    Request,
    Security,
)
from fastapi._compat import (
    get_definitions,
    get_flat_models_from_fields,
    get_model_name_map,
)
from fastapi.exceptions import FastAPIError, ResponseValidationError
from fastapi.openapi.utils import (
    get_fields_from_routes,
    get_openapi_path,
)
from fastapi.responses import EventSourceResponse, PlainTextResponse, Response
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, RootModel
from starlette.routing import Mount

from benchmarks.lab.bench_large_app_startup import (
    build_domain_model_registry,
    build_large_app,
)
from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

# ---------------------------------------------------------------------------
# 1. PR #4A Regression Tests
# ---------------------------------------------------------------------------


def test_static_circular_dependencies_raise_fastapi_error_and_diamond_dag_succeeds() -> (
    None
):
    # 1a. Self cycle: A -> A
    app_self = FastAPI()

    def dep_self(x: Any = None) -> Any:
        return x

    dep_self.__defaults__ = (Depends(dep_self),)

    with pytest.raises(FastAPIError, match="dep_self"):

        @app_self.get("/self-cycle")
        def ep_self(v: Any = Depends(dep_self)) -> dict[str, Any]:
            return {"v": v}

    # 1b. 2-node cycle: A -> B -> A
    app_two = FastAPI()

    def dep_a2(b: Any = None) -> Any:
        return b

    def dep_b2(a: Any = Depends(dep_a2)) -> Any:
        return a

    dep_a2.__defaults__ = (Depends(dep_b2),)

    with pytest.raises(FastAPIError, match="dep_a2"):

        @app_two.get("/two-cycle")
        def ep_two(v: Any = Depends(dep_a2)) -> dict[str, Any]:
            return {"v": v}

    # 1c. 3-node cycle: A -> B -> C -> A
    app_three = FastAPI()

    def dep_a3(c: Any = None) -> Any:
        return c

    def dep_b3(a: Any = Depends(dep_a3)) -> Any:
        return a

    def dep_c3(b: Any = Depends(dep_b3)) -> Any:
        return b

    dep_a3.__defaults__ = (Depends(dep_c3),)

    with pytest.raises(FastAPIError, match="dep_a3"):

        @app_three.get("/three-cycle")
        def ep_three(v: Any = Depends(dep_a3)) -> dict[str, Any]:
            return {"v": v}

    # 1d. Diamond DAG (A -> B -> D, A -> C -> D) must succeed cleanly
    app_dag = FastAPI()
    d_calls = 0

    def dep_d() -> int:
        nonlocal d_calls
        d_calls += 1
        return 10

    def dep_b(d: Annotated[int, Depends(dep_d)]) -> int:
        return d + 1

    def dep_c(d: Annotated[int, Depends(dep_d)]) -> int:
        return d + 2

    def dep_a(
        b: Annotated[int, Depends(dep_b)],
        c: Annotated[int, Depends(dep_c)],
    ) -> int:
        return b + c

    @app_dag.get("/diamond")
    def ep_dag(total: Annotated[int, Depends(dep_a)]) -> dict[str, int]:
        return {"total": total}

    with TestClient(app_dag) as client:
        resp = client.get("/diamond")
        assert resp.status_code == 200
        assert resp.json() == {"total": 23}
        assert d_calls == 1


def test_runtime_dependency_overrides_cycle_raises_fastapi_error_not_recursion_error() -> (
    None
):
    app = FastAPI()

    def dep_a() -> str:
        return "original-a"

    def dep_b(val: Annotated[str, Depends(dep_a)]) -> str:
        return f"b:{val}"

    @app.get("/rt-cycle")
    async def ep(val: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"val": val}

    with TestClient(app) as client:
        assert client.get("/rt-cycle").json() == {"val": "original-a"}

        # Runtime cycle: dep_a -> overridden by dep_b -> depends on dep_a
        app.dependency_overrides[dep_a] = dep_b
        with pytest.raises(FastAPIError):
            client.get("/rt-cycle")


def test_functools_partial_endpoint_and_dep_under_future_annotations_forward_refs() -> (
    None
):
    mod_name = "_lab_future_partial_forward_ref_mod"
    source = """
from __future__ import annotations

import functools
from typing import Annotated

from fastapi import Depends
from pydantic import BaseModel


def raw_dep(prefix: str, item: ForwardPayload) -> ForwardDepOut:
    return ForwardDepOut(tag=f"{prefix}:{item.name}")


partial_dep = functools.partial(raw_dep, "pfx")


def raw_endpoint(
    extra: str,
    item: ForwardPayload,
    dep_val: Annotated[ForwardDepOut, Depends(partial_dep)],
) -> ForwardResponse:
    return ForwardResponse(extra=extra, name=item.name, tag=dep_val.tag)


partial_endpoint = functools.partial(raw_endpoint, "fixed")


class ForwardPayload(BaseModel):
    name: str


class ForwardDepOut(BaseModel):
    tag: str


class ForwardResponse(BaseModel):
    extra: str
    name: str
    tag: str
"""
    mod = types.ModuleType(mod_name)
    sys.modules[mod_name] = mod
    try:
        exec(compile(source, f"<{mod_name}>", "exec"), mod.__dict__)
        app = FastAPI()
        app.add_api_route("/partial-fwd", mod.partial_endpoint, methods=["POST"])

        schema = app.openapi()
        assert_valid_openapi_31(schema)
        assert "ForwardPayload" in schema["components"]["schemas"]
        assert "ForwardResponse" in schema["components"]["schemas"]

        with TestClient(app) as client:
            resp = client.post("/partial-fwd", json={"name": "alice"})
            assert resp.status_code == 200
            assert resp.json() == {
                "extra": "fixed",
                "name": "alice",
                "tag": "pfx:alice",
            }
    finally:
        sys.modules.pop(mod_name, None)


def test_reused_query_and_header_field_info_instances_do_not_cross_corrupt() -> None:
    app = FastAPI()
    shared_query = Query(default=None, description="shared query")
    shared_header = Header(default=None, description="shared header")

    @app.get("/shared-fi")
    async def shared_fi(
        first_q: str | None = shared_query,
        second_q: int | None = shared_query,
        x_first_hdr: str | None = shared_header,
        x_second_hdr: int | None = shared_header,
    ) -> dict[str, Any]:
        return {
            "first_q": first_q,
            "second_q": second_q,
            "x_first_hdr": x_first_hdr,
            "x_second_hdr": x_second_hdr,
        }

    # Shared FieldInfo objects themselves must remain unmutated
    assert shared_query.alias is None
    assert shared_header.alias is None

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    params = schema["paths"]["/shared-fi"]["get"]["parameters"]
    param_map = {(p["in"], p["name"]): p for p in params}
    assert ("query", "first_q") in param_map
    assert ("query", "second_q") in param_map
    assert ("header", "x-first-hdr") in param_map
    assert ("header", "x-second-hdr") in param_map

    with TestClient(app) as client:
        resp = client.get(
            "/shared-fi?first_q=hi&second_q=42",
            headers={"x-first-hdr": "alpha", "x-second-hdr": "7"},
        )
        assert resp.status_code == 200
        assert resp.json() == {
            "first_q": "hi",
            "second_q": 42,
            "x_first_hdr": "alpha",
            "x_second_hdr": 7,
        }


def test_dependency_overrides_with_security_scopes_and_yield_generators() -> None:
    app = FastAPI()
    plain_calls = 0
    scoped_calls: list[list[str]] = []
    gen_events: list[str] = []

    async def plain_dep() -> dict[str, Any]:
        nonlocal plain_calls
        plain_calls += 1
        return {"kind": "plain", "calls": plain_calls}

    async def scoped_override(security_scopes: SecurityScopes) -> dict[str, Any]:
        scopes_copy = list(security_scopes.scopes)
        scoped_calls.append(scopes_copy)
        return {"kind": "scoped", "scopes": scopes_copy}

    async def async_yield_override(
        security_scopes: SecurityScopes,
    ) -> AsyncIterator[dict[str, Any]]:
        scopes_copy = list(security_scopes.scopes)
        gen_events.append(f"enter:async:{scopes_copy}")
        try:
            yield {"kind": "async-gen", "scopes": scopes_copy}
        finally:
            gen_events.append(f"exit:async:{scopes_copy}")

    def sync_yield_override(
        security_scopes: SecurityScopes,
    ) -> Iterator[dict[str, Any]]:
        scopes_copy = list(security_scopes.scopes)
        gen_events.append(f"enter:sync:{scopes_copy}")
        try:
            yield {"kind": "sync-gen", "scopes": scopes_copy}
        finally:
            gen_events.append(f"exit:sync:{scopes_copy}")

    async def parent_read(
        inner: Annotated[dict[str, Any], Depends(plain_dep)],
    ) -> dict[str, Any]:
        return inner

    async def parent_write(
        inner: Annotated[dict[str, Any], Depends(plain_dep)],
    ) -> dict[str, Any]:
        return inner

    @app.get("/override-scopes")
    async def ep(
        r: Annotated[dict[str, Any], Security(parent_read, scopes=["read"])],
        w: Annotated[dict[str, Any], Security(parent_write, scopes=["write"])],
    ) -> dict[str, Any]:
        return {"r": r, "w": w}

    with TestClient(app) as client:
        # Original plain_dep sits under parent Security deps with own_oauth_scopes=[] -> cached once
        r0 = client.get("/override-scopes")
        assert r0.status_code == 200
        assert plain_calls == 1

        # Override plain_dep with SecurityScopes-aware dep -> must split cache keys by parent scopes!
        app.dependency_overrides[plain_dep] = scoped_override
        r1 = client.get("/override-scopes")
        assert r1.status_code == 200
        assert r1.json() == {
            "r": {"kind": "scoped", "scopes": ["read"]},
            "w": {"kind": "scoped", "scopes": ["write"]},
        }
        assert scoped_calls == [["read"], ["write"]]

        # Override with async yield generator -> enters & exits cleanly per scope
        gen_events.clear()
        app.dependency_overrides[plain_dep] = async_yield_override
        r2 = client.get("/override-scopes")
        assert r2.status_code == 200
        assert r2.json() == {
            "r": {"kind": "async-gen", "scopes": ["read"]},
            "w": {"kind": "async-gen", "scopes": ["write"]},
        }
        assert gen_events == [
            "enter:async:['read']",
            "enter:async:['write']",
            "exit:async:['write']",
            "exit:async:['read']",
        ]

        # Override with sync yield generator -> enters & exits cleanly per scope
        gen_events.clear()
        app.dependency_overrides[plain_dep] = sync_yield_override
        r3 = client.get("/override-scopes")
        assert r3.status_code == 200
        assert r3.json() == {
            "r": {"kind": "sync-gen", "scopes": ["read"]},
            "w": {"kind": "sync-gen", "scopes": ["write"]},
        }
        assert gen_events == [
            "enter:sync:['read']",
            "enter:sync:['write']",
            "exit:sync:['write']",
            "exit:sync:['read']",
        ]


def test_shared_mock_override_across_distinct_deps_no_cache_collision() -> None:
    app = FastAPI()
    counter = 0

    async def dep_a() -> int:
        return 100

    async def dep_b() -> int:
        return 200

    async def shared_mock() -> int:
        nonlocal counter
        counter += 1
        return counter

    @app.get("/shared-override")
    async def ep(
        a1: Annotated[int, Depends(dep_a)],
        a2: Annotated[int, Depends(dep_a)],
        b: Annotated[int, Depends(dep_b)],
    ) -> dict[str, int]:
        return {"a1": a1, "a2": a2, "b": b}

    app.dependency_overrides[dep_a] = shared_mock
    app.dependency_overrides[dep_b] = shared_mock

    with TestClient(app) as client:
        resp = client.get("/shared-override")
        assert resp.status_code == 200
        # dep_a cached once across a1 & a2 (1), dep_b resolved independently (2)
        assert resp.json() == {"a1": 1, "a2": 1, "b": 2}
        assert counter == 2


class WebhookEvent(BaseModel):
    event_id: int
    kind: str


def test_openapi_cache_invalidates_when_webhook_added_after_first_call() -> None:
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"ok": True}

    schema_before = app.openapi()
    assert_valid_openapi_31(schema_before)
    assert "webhooks" not in schema_before

    # Register webhook AFTER initial app.openapi() cached schema_before
    @app.webhooks.post("order-created")
    async def on_order_created(body: WebhookEvent) -> dict[str, bool]:
        return {"received": True}

    # Must auto-invalidate without manual `app.openapi_schema = None`
    schema_after = app.openapi()
    assert_valid_openapi_31(schema_after)
    assert "webhooks" in schema_after
    assert "order-created" in schema_after["webhooks"]
    assert "WebhookEvent" in schema_after["components"]["schemas"]


class OpaqueCustomResponse(Response):
    media_type = "application/octet-stream"

    def __init__(self, content: Any = None, *args: Any, **kwargs: Any) -> None:
        super().__init__(content, *args, **kwargs)


def test_custom_response_subclass_without_int_status_code_default_openapi() -> None:
    app = FastAPI()

    @app.get("/opaque", response_class=OpaqueCustomResponse)
    async def get_opaque() -> OpaqueCustomResponse:
        return OpaqueCustomResponse(b"binary-ok")

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert "200" in schema["paths"]["/opaque"]["get"]["responses"]

    with TestClient(app) as client:
        resp = client.get("/opaque")
        assert resp.status_code == 200
        assert resp.content == b"binary-ok"


class CleanQueryModel(BaseModel):
    q: str = "default"
    limit: int = 10


class CleanHeaderModel(BaseModel):
    x_trace_id: str = "t0"


class CleanCookieModel(BaseModel):
    session_id: str = "s0"


def test_param_models_do_not_leak_example_none_before_encoding() -> None:
    app = FastAPI()

    @app.get("/clean-params")
    async def clean_params(
        qm: Annotated[CleanQueryModel, Query()],
        hm: Annotated[CleanHeaderModel, Header()],
        cm: Annotated[CleanCookieModel, Cookie()],
    ) -> dict[str, Any]:
        return {"q": qm.q, "t": hm.x_trace_id, "s": cm.session_id}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    # Check raw operation parameters BEFORE OpenAPI(**output) strips None fields
    route_ctx: Any = next(
        rc
        for rc in iter_route_contexts(app.routes)
        if isinstance(rc.original_route, APIRoute)
        and rc.original_route.path == "/clean-params"
    )
    all_fields = get_fields_from_routes(app.routes)
    flat_models = get_flat_models_from_fields(all_fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    field_mapping, _ = get_definitions(
        fields=all_fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=True,
    )
    raw_path, _, _ = get_openapi_path(
        route=route_ctx,
        operation_ids=set(),
        model_name_map=model_name_map,
        field_mapping=field_mapping,
        separate_input_output_schemas=True,
    )
    raw_params = raw_path["get"]["parameters"]
    assert len(raw_params) >= 4
    for param in raw_params:
        assert "example" not in param or param["example"] is not None, (
            f"Leaked example=None in raw parameter dict: {param!r}"
        )


# ---------------------------------------------------------------------------
# 2. PR #4B Nested include_router OpenAPI & Runtime Edge-Case Lock
# ---------------------------------------------------------------------------


def test_include_router_prefix_path_param_reclassifies_query_to_path() -> None:
    app = FastAPI()
    sub = APIRouter()

    # Before inclusion, org_id is NOT in sub's path so it starts as a Query param
    @sub.get("/members/{member_id}")
    async def get_member(org_id: str, member_id: int) -> dict[str, Any]:
        return {"org_id": org_id, "member_id": member_id}

    app.include_router(sub, prefix="/orgs/{org_id}")

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    op = schema["paths"]["/orgs/{org_id}/members/{member_id}"]["get"]
    param_map = {(p["in"], p["name"]): p for p in op["parameters"]}
    assert ("path", "org_id") in param_map
    assert param_map[("path", "org_id")]["required"] is True
    assert ("query", "org_id") not in param_map
    assert ("path", "member_id") in param_map

    with TestClient(app) as client:
        resp = client.get("/orgs/acme/members/7")
        assert resp.status_code == 200
        assert resp.json() == {"org_id": "acme", "member_id": 7}


class AuditBody(BaseModel):
    actor: str
    reason: str


class ItemBody(BaseModel):
    title: str


def test_include_router_dependencies_adding_body_and_form_fields() -> None:
    app = FastAPI()
    captured: list[Any] = []

    async def require_audit_body(audit: AuditBody) -> AuditBody:
        captured.append(("audit", audit.actor, audit.reason))
        return audit

    async def require_form_token(form_token: Annotated[str, Form()]) -> str:
        captured.append(("form", form_token))
        return form_token

    # Case A: bodyless endpoint gains JSON body via router dependency
    sub_json = APIRouter()

    @sub_json.post("/audit")
    async def audit_ep() -> dict[str, str]:
        return {"status": "audited"}

    app.include_router(
        sub_json,
        prefix="/j",
        dependencies=[Depends(require_audit_body)],
    )

    # Case B: endpoint with ItemBody gains second body -> flips embed_body_fields=True
    sub_multi = APIRouter()

    @sub_multi.post("/multi")
    async def multi_ep(item: ItemBody) -> dict[str, str]:
        return {"title": item.title}

    app.include_router(
        sub_multi,
        prefix="/m",
        dependencies=[Depends(require_audit_body)],
    )

    # Case C: bodyless endpoint gains Form field via router dependency
    sub_form = APIRouter()

    @sub_form.post("/form-dep")
    async def form_ep() -> dict[str, str]:
        return {"status": "form-ok"}

    app.include_router(
        sub_form,
        prefix="/f",
        dependencies=[Depends(require_form_token)],
    )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert "requestBody" in schema["paths"]["/j/audit"]["post"]
    assert (
        "application/json"
        in schema["paths"]["/j/audit"]["post"]["requestBody"]["content"]
    )
    assert "requestBody" in schema["paths"]["/m/multi"]["post"]
    assert (
        "application/x-www-form-urlencoded"
        in schema["paths"]["/f/form-dep"]["post"]["requestBody"]["content"]
    )

    with TestClient(app) as client:
        captured.clear()
        assert client.post("/j/audit").status_code == 422
        r_j = client.post("/j/audit", json={"actor": "alice", "reason": "sync"})
        assert r_j.status_code == 200
        assert r_j.json() == {"status": "audited"}
        assert ("audit", "alice", "sync") in captured

        captured.clear()
        r_m = client.post(
            "/m/multi",
            json={
                "item": {"title": "book"},
                "audit": {"actor": "bob", "reason": "create"},
            },
        )
        assert r_m.status_code == 200
        assert r_m.json() == {"title": "book"}
        assert ("audit", "bob", "create") in captured

        captured.clear()
        assert client.post("/f/form-dep").status_code == 422
        r_f = client.post("/f/form-dep", data={"form_token": "tok-99"})
        assert r_f.status_code == 200
        assert r_f.json() == {"status": "form-ok"}
        assert ("form", "tok-99") in captured


class RouterErrModel(BaseModel):
    error_code: str
    detail: str


def test_include_router_three_level_metadata_overrides_and_hidden_routes() -> None:
    app = FastAPI()

    def custom_uid(route: APIRoute) -> str:
        return f"custom_{route.name}"

    leaf_visible = APIRouter()

    @leaf_visible.get("/hello")
    async def hello_ep() -> str:
        return "plain-hello"

    leaf_hidden = APIRouter()

    @leaf_hidden.get("/secret")
    async def secret_ep() -> str:
        return "hidden-ok"

    mid = APIRouter(prefix="/mid")
    mid.include_router(
        leaf_visible,
        tags=["mid-tag"],
        responses={404: {"model": RouterErrModel}},
    )
    mid.include_router(leaf_hidden, include_in_schema=False)

    top = APIRouter(prefix="/top")
    top.include_router(
        mid,
        default_response_class=PlainTextResponse,
        deprecated=True,
        generate_unique_id_function=custom_uid,
    )

    app.include_router(top)

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    assert "/top/mid/hello" in schema["paths"]
    assert "/top/mid/secret" not in schema["paths"]

    op = schema["paths"]["/top/mid/hello"]["get"]
    assert op["operationId"] == "custom_hello_ep"
    assert op["deprecated"] is True
    assert "mid-tag" in op["tags"]
    assert "404" in op["responses"]
    assert "RouterErrModel" in schema["components"]["schemas"]
    assert "text/plain" in op["responses"]["200"]["content"]

    with TestClient(app) as client:
        r_vis = client.get("/top/mid/hello")
        assert r_vis.status_code == 200
        assert r_vis.headers["content-type"].startswith("text/plain")
        assert r_vis.text == "plain-hello"

        r_hid = client.get("/top/mid/secret")
        assert r_hid.status_code == 200
        assert r_hid.text == "hidden-ok"


def test_same_router_included_twice_zero_shared_mutable_state_corruption() -> None:
    app = FastAPI()
    dep_calls: list[str] = []

    async def dep_v1() -> None:
        dep_calls.append("v1")

    async def dep_v2() -> None:
        dep_calls.append("v2")

    shared_router = APIRouter()

    @shared_router.get("/items/{item_id}")
    async def read_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app.include_router(
        shared_router,
        prefix="/v1",
        tags=["v1"],
        dependencies=[Depends(dep_v1)],
    )
    app.include_router(
        shared_router,
        prefix="/v2",
        tags=["v2"],
        dependencies=[Depends(dep_v2)],
    )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert schema["paths"]["/v1/items/{item_id}"]["get"]["tags"] == ["v1"]
    assert schema["paths"]["/v2/items/{item_id}"]["get"]["tags"] == ["v2"]

    with TestClient(app) as client:
        dep_calls.clear()
        r1 = client.get("/v1/items/1")
        assert r1.status_code == 200
        assert r1.json() == {"item_id": 1}
        assert dep_calls == ["v1"]

        dep_calls.clear()
        r2 = client.get("/v2/items/2")
        assert r2.status_code == 200
        assert r2.json() == {"item_id": 2}
        assert dep_calls == ["v2"]


def test_100_route_nested_large_app_openapi_validity_and_byte_determinism() -> None:
    registry = build_domain_model_registry(num_domains=4)

    app_a = build_large_app(num_routes=100, registry=registry)
    schema_a1 = app_a.openapi()
    assert_valid_openapi_31(schema_a1)

    app_a.openapi_schema = None
    schema_a2 = app_a.openapi()
    assert_valid_openapi_31(schema_a2)

    app_b = build_large_app(num_routes=100, registry=registry)
    schema_b = app_b.openapi()
    assert_valid_openapi_31(schema_b)

    def _canonical_sha256(s: dict[str, Any]) -> str:
        raw = json.dumps(
            s, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    sha_a1 = _canonical_sha256(schema_a1)
    sha_a2 = _canonical_sha256(schema_a2)
    sha_b = _canonical_sha256(schema_b)
    assert sha_a1 == sha_a2 == sha_b


# ---------------------------------------------------------------------------
# 3. PR #4B Deep Safety Locks (Overrides, Custom APIRoute, Empty Path, Rebuilds)
# ---------------------------------------------------------------------------


def test_router_level_depends_overridden_to_read_leaf_path_param() -> None:
    app = FastAPI()
    observed: list[str] = []

    async def router_auth() -> None:
        observed.append("original")

    async def override_reading_path(item_id: int | None = None) -> None:
        observed.append(f"override:{item_id}")

    router = APIRouter(dependencies=[Depends(router_auth)])

    @router.get("/a")
    async def route_a() -> dict[str, str]:
        return {"route": "a"}

    @router.get("/b/{item_id}")
    async def route_b(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app.include_router(router)

    with TestClient(app) as client:
        observed.clear()
        assert client.get("/b/42").json() == {"item_id": 42}
        assert observed == ["original"]

        app.dependency_overrides[router_auth] = override_reading_path

        observed.clear()
        r_b = client.get("/b/42")
        assert r_b.status_code == 200
        assert r_b.json() == {"item_id": 42}
        assert observed == ["override:42"]

        observed.clear()
        r_a = client.get("/a")
        assert r_a.status_code == 200
        assert r_a.json() == {"route": "a"}
        assert observed == ["override:None"]


def test_custom_api_route_subclass_nested_include_router_runs_once_per_request() -> (
    None
):
    calls: list[str] = []

    class TrackingAPIRoute(APIRoute):
        def get_route_handler(
            self,
        ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            original_handler = super().get_route_handler()

            async def wrapped_handler(request: Request) -> Response:
                calls.append("custom_wrapper")
                response = await original_handler(request)
                response.headers["X-Wrapped"] = "yes"
                return response

            return wrapped_handler

    leaf = APIRouter(route_class=TrackingAPIRoute)

    @leaf.get("/ping")
    async def ping_ep() -> dict[str, str]:
        calls.append("endpoint")
        return {"ok": "yes"}

    mid = APIRouter(prefix="/mid")
    mid.include_router(leaf)

    app = FastAPI()
    app.include_router(mid, prefix="/top")

    with TestClient(app) as client:
        calls.clear()
        resp = client.get("/top/mid/ping")
        assert resp.status_code == 200
        assert resp.json() == {"ok": "yes"}
        assert resp.headers["x-wrapped"] == "yes"
        assert calls == ["custom_wrapper", "endpoint"]

    # Also lock custom APIRoute subclass wrapping self.dependant.call directly
    # and wrapping endpoint in __init__ across 2 nesting levels (strictly once, no double-wrap)
    direct_wrap_events: list[str] = []

    class DirectCallWrappingAPIRoute(APIRoute):
        def get_route_handler(
            self,
        ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            orig_call = self.dependant.call
            assert orig_call is not None

            async def wrapped_call(*args: Any, **kwargs: Any) -> Any:
                direct_wrap_events.append("dependant_call_wrapper")
                return await orig_call(*args, **kwargs)

            self.dependant.call = wrapped_call
            return super().get_route_handler()

    app_direct = FastAPI()
    app_direct.router.route_class = DirectCallWrappingAPIRoute

    @app_direct.get("/wrapped-direct")
    async def wrapped_direct_ep() -> dict[str, str]:
        direct_wrap_events.append("direct_endpoint")
        return {"wrapped": "direct"}

    with TestClient(app_direct) as client_direct:
        direct_wrap_events.clear()
        rd = client_direct.get("/wrapped-direct")
        assert rd.status_code == 200
        assert rd.json() == {"wrapped": "direct"}
        assert direct_wrap_events == ["dependant_call_wrapper", "direct_endpoint"]

    init_wrap_events: list[str] = []

    class InitEndpointWrappingAPIRoute(APIRoute):
        def __init__(
            self, path: str, endpoint: Callable[..., Any], **kwargs: Any
        ) -> None:
            @functools.wraps(endpoint)
            async def wrapped_ep(*args: Any, **kw: Any) -> Any:
                init_wrap_events.append("init_endpoint_wrapper")
                return await endpoint(*args, **kw)

            super().__init__(path, wrapped_ep, **kwargs)

    leaf2 = APIRouter(route_class=InitEndpointWrappingAPIRoute)

    @leaf2.get("/wrapped-call")
    async def wrapped_ep() -> dict[str, str]:
        init_wrap_events.append("wrapped_endpoint")
        return {"wrapped": "once"}

    mid2 = APIRouter(prefix="/mid2")
    mid2.include_router(leaf2)
    app2 = FastAPI()
    app2.include_router(mid2, prefix="/top2")

    with TestClient(app2) as client2:
        init_wrap_events.clear()
        r2 = client2.get("/top2/mid2/wrapped-call")
        assert r2.status_code == 200
        assert r2.json() == {"wrapped": "once"}
        assert init_wrap_events == ["init_endpoint_wrapper", "wrapped_endpoint"]


def test_nested_include_router_empty_prefix_empty_path_and_mount_root() -> None:
    # 1. Nested include_router with empty prefix + empty route path raises eagerly
    leaf_empty = APIRouter()

    @leaf_empty.get("")
    async def empty_ep() -> dict[str, bool]:
        return {"empty": True}

    mid_empty = APIRouter()
    with pytest.raises(FastAPIError, match="Prefix and path cannot be both empty"):
        mid_empty.include_router(leaf_empty)

    # 2. Non-empty router prefix with empty leaf path works cleanly
    leaf_prefixed = APIRouter(prefix="/leaf")

    @leaf_prefixed.get("")
    async def leaf_root() -> dict[str, str]:
        return {"where": "leaf"}

    app_prefixed = FastAPI()
    mid_outer = APIRouter()
    mid_outer.include_router(leaf_prefixed)
    app_prefixed.include_router(mid_outer)
    with TestClient(app_prefixed) as client:
        assert client.get("/leaf").json() == {"where": "leaf"}

    # 3. Mount("/") inside nested include_router with prefix dispatches cleanly
    mounted_sub = FastAPI()

    @mounted_sub.get("/hello")
    async def mounted_hello() -> dict[str, str]:
        return {"mounted": "ok"}

    leaf_mount = APIRouter(routes=[Mount("/", app=mounted_sub)])
    mid_mount = APIRouter()
    mid_mount.include_router(leaf_mount, prefix="/sub")
    app_mount = FastAPI()
    app_mount.include_router(mid_mount)

    with TestClient(app_mount) as client:
        resp = client.get("/sub/hello")
        assert resp.status_code == 200
        assert resp.json() == {"mounted": "ok"}


def test_forward_ref_basemodel_rebuild_invalidates_type_adapter_cache() -> None:
    mod_name = "_lab_model_rebuild_cache_mod"
    source = """
from pydantic import BaseModel

class ChildV1(BaseModel):
    v1_label: str

class ChildV2(BaseModel):
    v2_count: int

class DynamicEnvelope(BaseModel):
    payload: "ChildAlias"
"""
    mod = types.ModuleType(mod_name)
    sys.modules[mod_name] = mod
    try:
        exec(compile(source, f"<{mod_name}>", "exec"), mod.__dict__)
        envelope_cls: Any = mod.DynamicEnvelope
        envelope_cls.model_rebuild(_types_namespace={"ChildAlias": mod.ChildV1})

        app_v1 = FastAPI()

        async def ep_v1(body: Any) -> Any:
            return body

        ep_v1.__annotations__["body"] = envelope_cls
        ep_v1.__annotations__["return"] = envelope_cls
        app_v1.add_api_route(
            "/env", ep_v1, methods=["POST"], response_model=envelope_cls
        )

        schema_v1 = app_v1.openapi()
        assert_valid_openapi_31(schema_v1)
        assert "ChildV1" in schema_v1["components"]["schemas"]
        with TestClient(app_v1) as c1:
            r1 = c1.post("/env", json={"payload": {"v1_label": "first"}})
            assert r1.status_code == 200
            assert r1.json() == {"payload": {"v1_label": "first"}}

        # Update field annotation & force rebuild -> new route must NOT see stale TypeAdapter
        envelope_cls.model_fields["payload"].annotation = mod.ChildV2
        envelope_cls.model_rebuild(force=True)

        app_v2 = FastAPI()

        async def ep_v2(body: Any) -> Any:
            return body

        ep_v2.__annotations__["body"] = envelope_cls
        ep_v2.__annotations__["return"] = envelope_cls
        app_v2.add_api_route(
            "/env", ep_v2, methods=["POST"], response_model=envelope_cls
        )

        schema_v2 = app_v2.openapi()
        assert_valid_openapi_31(schema_v2)
        assert "ChildV2" in schema_v2["components"]["schemas"]
        assert "ChildV1" not in schema_v2["components"]["schemas"]
        with TestClient(app_v2) as c2:
            r2 = c2.post("/env", json={"payload": {"v2_count": 99}})
            assert r2.status_code == 200
            assert r2.json() == {"payload": {"v2_count": 99}}
    finally:
        sys.modules.pop(mod_name, None)


class StrictIntOut(BaseModel):
    value: int


def test_same_router_included_twice_response_validation_endpoint_ctx_path_isolation() -> (
    None
):
    shared_router = APIRouter()

    @shared_router.get("/bad-resp", response_model=StrictIntOut)
    async def bad_resp() -> dict[str, str]:
        await anyio.sleep(0.005)
        return {"value": "not-an-int"}

    app = FastAPI()
    app.include_router(shared_router, prefix="/v1")
    app.include_router(shared_router, prefix="/v2")

    captured: list[tuple[str, ResponseValidationError, str | None]] = []

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def fire(url: str, expected_path: str) -> None:
                with pytest.raises(ResponseValidationError) as exc_info:
                    await client.get(url)
                exc = exc_info.value
                assert exc.endpoint_ctx is not None
                captured.append((expected_path, exc, exc.endpoint_ctx.get("path")))

            async with anyio.create_task_group() as tg:
                tg.start_soon(fire, "/v1/bad-resp", "GET /v1/bad-resp")
                tg.start_soon(fire, "/v2/bad-resp", "GET /v2/bad-resp")

    anyio.run(_run, backend="asyncio")

    assert len(captured) == 2
    for expected_path, exc, immediate_path in captured:
        assert exc.endpoint_ctx is not None
        assert immediate_path == expected_path
        assert exc.endpoint_ctx.get("path") == expected_path


class SharedItemIn(BaseModel):
    title: str
    qty: int = 1


class SharedItemOut(BaseModel):
    org_id: str
    title: str
    qty: int


class V2ErrorModel(BaseModel):
    err: str


def test_same_router_included_three_ways_across_nesting_depths_zero_cross_prefix_contamination() -> (
    None
):
    dep_trace: list[str] = []

    async def dep_v1() -> None:
        dep_trace.append("v1")

    async def dep_v2_header(x_v2_key: Annotated[str, Header()]) -> None:
        dep_trace.append(f"v2:{x_v2_key}")

    async def dep_org_guard(org_id: str) -> None:
        dep_trace.append(f"org_guard:{org_id}")

    async def dep_v3_role(x_v3_role: Annotated[str, Header()]) -> None:
        dep_trace.append(f"v3_role:{x_v3_role}")

    # Single shared leaf router included 3 distinct ways across depths 1, 2, and 3
    leaf_router = APIRouter()

    @leaf_router.get("/items", response_model=SharedItemOut)
    async def list_shared_items(org_id: str = "default") -> SharedItemOut:
        return SharedItemOut(org_id=org_id, title="listed", qty=0)

    @leaf_router.post("/items", response_model=SharedItemOut)
    async def create_shared_item(
        payload: SharedItemIn, org_id: str = "default"
    ) -> SharedItemOut:
        return SharedItemOut(org_id=org_id, title=payload.title, qty=payload.qty)

    app = FastAPI()

    # Depth 1: direct shallow prefix /v1 (org_id stays optional Query)
    app.include_router(
        leaf_router,
        prefix="/v1",
        tags=["v1"],
        dependencies=[Depends(dep_v1)],
    )

    # Depth 2: /api/v2 with extra header dep, tags, and custom 418 response
    mid_v2 = APIRouter(
        prefix="/v2",
        tags=["v2-outer"],
        dependencies=[Depends(dep_v2_header)],
        responses={418: {"model": V2ErrorModel}},
    )
    mid_v2.include_router(leaf_router, tags=["v2-leaf"])
    app.include_router(mid_v2, prefix="/api")

    # Depth 3: /org/{org_id}/v3/sub — outer path param reclassifies org_id Query -> Path
    l3_sub = APIRouter(
        prefix="/sub",
        tags=["v3-sub"],
        dependencies=[Depends(dep_v3_role)],
    )
    l3_sub.include_router(leaf_router)
    l2_v3 = APIRouter(prefix="/v3", tags=["v3-mid"])
    l2_v3.include_router(l3_sub)
    l1_org = APIRouter(
        prefix="/org/{org_id}",
        dependencies=[Depends(dep_org_guard)],
    )
    l1_org.include_router(l2_v3)
    app.include_router(l1_org)

    # 1. OpenAPI 3.1 structural validity, distinct opIds/tags/params, zero leakage
    schema_1 = app.openapi()
    assert_valid_openapi_31(schema_1)

    p1 = "/v1/items"
    p2 = "/api/v2/items"
    p3 = "/org/{org_id}/v3/sub/items"
    assert {p1, p2, p3}.issubset(schema_1["paths"].keys())

    # Distinct operationIds across all 6 operations
    op_ids = [
        schema_1["paths"][p][m]["operationId"]
        for p in (p1, p2, p3)
        for m in ("get", "post")
    ]
    assert len(set(op_ids)) == 6

    # Tags isolated per inclusion depth
    assert schema_1["paths"][p1]["get"]["tags"] == ["v1"]
    assert schema_1["paths"][p2]["get"]["tags"] == ["v2-outer", "v2-leaf"]
    assert schema_1["paths"][p3]["get"]["tags"] == ["v3-mid", "v3-sub"]

    # Custom 418 response only on /api/v2/items
    assert "418" not in schema_1["paths"][p1]["get"]["responses"]
    assert "418" in schema_1["paths"][p2]["get"]["responses"]
    assert "418" not in schema_1["paths"][p3]["get"]["responses"]

    def _param_index(
        path_key: str, method: str
    ) -> dict[tuple[str, str], dict[str, Any]]:
        return {
            (p["in"], p["name"]): p
            for p in schema_1["paths"][path_key][method].get("parameters", [])
        }

    # v1: org_id is optional Query, no v2/v3 headers
    v1_get_params = _param_index(p1, "get")
    assert ("query", "org_id") in v1_get_params
    assert v1_get_params[("query", "org_id")]["required"] is False
    assert ("path", "org_id") not in v1_get_params
    assert ("header", "x-v2-key") not in v1_get_params
    assert ("header", "x-v3-role") not in v1_get_params

    # v2: org_id is optional Query, has x-v2-key header, no path org_id or x-v3-role
    v2_get_params = _param_index(p2, "get")
    assert ("query", "org_id") in v2_get_params
    assert v2_get_params[("query", "org_id")]["required"] is False
    assert ("header", "x-v2-key") in v2_get_params
    assert ("path", "org_id") not in v2_get_params
    assert ("header", "x-v3-role") not in v2_get_params

    # v3: org_id reclassified to required Path, has x-v3-role header, no query org_id or x-v2-key
    v3_get_params = _param_index(p3, "get")
    assert ("path", "org_id") in v3_get_params
    assert v3_get_params[("path", "org_id")]["required"] is True
    assert ("query", "org_id") not in v3_get_params
    assert ("header", "x-v3-role") in v3_get_params
    assert ("header", "x-v2-key") not in v3_get_params

    # 2. Byte-for-byte determinism across repeated cold openapi() builds
    app.openapi_schema = None
    schema_2 = app.openapi()
    assert_valid_openapi_31(schema_2)
    b1 = json.dumps(schema_1, sort_keys=True, separators=(",", ":")).encode("utf-8")
    b2 = json.dumps(schema_2, sort_keys=True, separators=(",", ":")).encode("utf-8")
    assert hashlib.sha256(b1).hexdigest() == hashlib.sha256(b2).hexdigest()

    # 3. Runtime isolation: each mount triggers ONLY its own dependency chain & params
    with TestClient(app) as client:
        dep_trace.clear()
        r1_get = client.get("/v1/items?org_id=q1")
        assert r1_get.status_code == 200
        assert r1_get.json() == {"org_id": "q1", "title": "listed", "qty": 0}
        assert dep_trace == ["v1"]

        dep_trace.clear()
        r1_post = client.post("/v1/items", json={"title": "t1", "qty": 2})
        assert r1_post.status_code == 200
        assert r1_post.json() == {"org_id": "default", "title": "t1", "qty": 2}
        assert dep_trace == ["v1"]

        # Depth 2 requires X-V2-Key header
        assert client.get("/api/v2/items").status_code == 422
        dep_trace.clear()
        r2_get = client.get("/api/v2/items?org_id=q2", headers={"X-V2-Key": "k2"})
        assert r2_get.status_code == 200
        assert r2_get.json() == {"org_id": "q2", "title": "listed", "qty": 0}
        assert dep_trace == ["v2:k2"]

        dep_trace.clear()
        r2_post = client.post(
            "/api/v2/items",
            headers={"X-V2-Key": "k2"},
            json={"title": "t2", "qty": 3},
        )
        assert r2_post.status_code == 200
        assert r2_post.json() == {"org_id": "default", "title": "t2", "qty": 3}
        assert dep_trace == ["v2:k2"]

        # Depth 3 requires X-V3-Role header and extracts org_id from Path
        assert client.get("/org/acme/v3/sub/items").status_code == 422
        dep_trace.clear()
        r3_get = client.get("/org/acme/v3/sub/items", headers={"X-V3-Role": "admin"})
        assert r3_get.status_code == 200
        assert r3_get.json() == {"org_id": "acme", "title": "listed", "qty": 0}
        assert dep_trace == ["org_guard:acme", "v3_role:admin"]

        dep_trace.clear()
        r3_post = client.post(
            "/org/acme/v3/sub/items",
            headers={"X-V3-Role": "admin"},
            json={"title": "t3", "qty": 4},
        )
        assert r3_post.status_code == 200
        assert r3_post.json() == {"org_id": "acme", "title": "t3", "qty": 4}
        assert dep_trace == ["org_guard:acme", "v3_role:admin"]


# ---------------------------------------------------------------------------
# 4. Extra PR #4B Isolation, Streaming Override, TypeAdapter & 500-Route Locks
# ---------------------------------------------------------------------------


class StreamTick(BaseModel):
    seq: int
    label: str


def test_include_router_default_response_class_event_source_two_prefixes() -> None:
    stream_router = APIRouter()

    @stream_router.get("/ticks")
    async def stream_ticks() -> AsyncIterator[StreamTick]:
        yield StreamTick(seq=1, label="first")
        yield StreamTick(seq=2, label="second")

    app = FastAPI()
    # First inclusion keeps default JSONResponse -> JSONL streaming
    app.include_router(stream_router, prefix="/jsonl")
    # Second inclusion overrides default_response_class -> SSE streaming
    app.include_router(
        stream_router,
        prefix="/sse",
        default_response_class=EventSourceResponse,
    )

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    jsonl_op = schema["paths"]["/jsonl/ticks"]["get"]
    sse_op = schema["paths"]["/sse/ticks"]["get"]
    assert jsonl_op["operationId"] != sse_op["operationId"]
    assert "application/jsonl" in jsonl_op["responses"]["200"]["content"]
    assert "text/event-stream" not in jsonl_op["responses"]["200"]["content"]
    assert "text/event-stream" in sse_op["responses"]["200"]["content"]
    assert "application/jsonl" not in sse_op["responses"]["200"]["content"]

    with TestClient(app) as client:
        r_jsonl = client.get("/jsonl/ticks")
        assert r_jsonl.status_code == 200
        assert r_jsonl.headers["content-type"].startswith("application/jsonl")
        jsonl_items = [
            json.loads(line) for line in r_jsonl.text.splitlines() if line.strip()
        ]
        assert jsonl_items == [
            {"seq": 1, "label": "first"},
            {"seq": 2, "label": "second"},
        ]

        r_sse = client.get("/sse/ticks")
        assert r_sse.status_code == 200
        assert r_sse.headers["content-type"].startswith("text/event-stream")
        sse_data = [
            json.loads(line.removeprefix("data: ").strip())
            for line in r_sse.text.splitlines()
            if line.startswith("data:")
        ]
        assert sse_data == [
            {"seq": 1, "label": "first"},
            {"seq": 2, "label": "second"},
        ]


class BodyPartA(BaseModel):
    a: str


class BodyPartB(BaseModel):
    b: int


def test_multi_body_and_form_route_included_under_two_prefixes_distinct_body_schemas() -> (
    None
):
    shared = APIRouter()

    @shared.post("/multi")
    async def multi_body(part_a: BodyPartA, part_b: BodyPartB) -> dict[str, Any]:
        return {"a": part_a.a, "b": part_b.b}

    @shared.post("/form")
    async def form_ep(
        name: Annotated[str, Form()],
        count: Annotated[int, Form()],
    ) -> dict[str, Any]:
        return {"name": name, "count": count}

    app = FastAPI()
    app.include_router(shared, prefix="/v1")
    app.include_router(shared, prefix="/v2")

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    comp_schemas = schema["components"]["schemas"]

    v1_multi_ref = schema["paths"]["/v1/multi"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]["$ref"]
    v2_multi_ref = schema["paths"]["/v2/multi"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]["$ref"]
    assert v1_multi_ref != v2_multi_ref
    v1_multi_name = v1_multi_ref.removeprefix("#/components/schemas/")
    v2_multi_name = v2_multi_ref.removeprefix("#/components/schemas/")
    assert v1_multi_name.startswith("Body_") and v1_multi_name in comp_schemas
    assert v2_multi_name.startswith("Body_") and v2_multi_name in comp_schemas

    v1_form_ref = schema["paths"]["/v1/form"]["post"]["requestBody"]["content"][
        "application/x-www-form-urlencoded"
    ]["schema"]["$ref"]
    v2_form_ref = schema["paths"]["/v2/form"]["post"]["requestBody"]["content"][
        "application/x-www-form-urlencoded"
    ]["schema"]["$ref"]
    assert v1_form_ref != v2_form_ref
    v1_form_name = v1_form_ref.removeprefix("#/components/schemas/")
    v2_form_name = v2_form_ref.removeprefix("#/components/schemas/")
    assert v1_form_name.startswith("Body_") and v1_form_name in comp_schemas
    assert v2_form_name.startswith("Body_") and v2_form_name in comp_schemas

    with TestClient(app) as client:
        for prefix in ("/v1", "/v2"):
            rm = client.post(
                f"{prefix}/multi",
                json={"part_a": {"a": "hi"}, "part_b": {"b": 7}},
            )
            assert rm.status_code == 200
            assert rm.json() == {"a": "hi", "b": 7}

            rf = client.post(f"{prefix}/form", data={"name": "alice", "count": "3"})
            assert rf.status_code == 200
            assert rf.json() == {"name": "alice", "count": 3}


class Unused204Model(BaseModel):
    msg: str


def test_include_router_responses_204_with_model_raises_assertion_error() -> None:
    for prefix in ("", "/v1"):
        leaf = APIRouter()

        @leaf.get("/items")
        async def list_items() -> dict[str, bool]:
            return {"ok": True}

        app = FastAPI()
        with pytest.raises(
            AssertionError, match="Status code 204 must not have a response body"
        ):
            app.include_router(
                leaf,
                prefix=prefix,
                responses={204: {"model": Unused204Model}},
            )
            app.openapi()

    # Also verify 2-level nested include_router rejects 204 with a model
    leaf2 = APIRouter()

    @leaf2.get("/nested")
    async def nested_items() -> dict[str, bool]:
        return {"ok": True}

    mid = APIRouter(prefix="/mid")
    app_nested = FastAPI()
    with pytest.raises(
        AssertionError, match="Status code 204 must not have a response body"
    ):
        mid.include_router(leaf2, responses={204: {"model": Unused204Model}})
        app_nested.include_router(mid)
        app_nested.openapi()


TBox = TypeVar("TBox")


class DeferredBuildModel(BaseModel):
    model_config = ConfigDict(defer_build=True)

    name: str
    score: int


class GenericBox(BaseModel, Generic[TBox]):
    item: TBox


class IntListRoot(RootModel[list[int]]):
    pass


class StrDictRoot(RootModel[dict[str, str]]):
    pass


def test_type_adapter_cache_defer_build_generic_rootmodel_and_repeated_rebuild() -> (
    None
):
    app = FastAPI()

    @app.post("/deferred", response_model=DeferredBuildModel)
    async def ep_deferred(body: DeferredBuildModel) -> DeferredBuildModel:
        return body

    @app.post("/box-int", response_model=GenericBox[int])
    async def ep_box_int(body: GenericBox[int]) -> GenericBox[int]:
        return body

    @app.post("/box-str", response_model=GenericBox[str])
    async def ep_box_str(body: GenericBox[str]) -> GenericBox[str]:
        return body

    @app.post("/box-unparam", response_model=GenericBox[Any])
    async def ep_box_unparam(body: GenericBox) -> GenericBox[Any]:
        return body

    @app.post("/root-list", response_model=IntListRoot)
    async def ep_root_list(body: IntListRoot) -> IntListRoot:
        return body

    @app.post("/root-dict", response_model=StrDictRoot)
    async def ep_root_dict(body: StrDictRoot) -> StrDictRoot:
        return body

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    with TestClient(app) as client:
        assert client.post("/deferred", json={"name": "d", "score": 9}).json() == {
            "name": "d",
            "score": 9,
        }
        assert client.post("/box-int", json={"item": 42}).json() == {"item": 42}
        assert client.post("/box-int", json={"item": "not-an-int"}).status_code == 422
        assert client.post("/box-str", json={"item": "hello"}).json() == {
            "item": "hello"
        }
        assert client.post("/box-unparam", json={"item": [1, "x"]}).json() == {
            "item": [1, "x"]
        }
        assert client.post("/root-list", json=[1, 2, 3]).json() == [1, 2, 3]
        assert client.post("/root-dict", json={"k": "v"}).json() == {"k": "v"}

    # Repeated model_rebuild(force=True) across 3 versions (v1 -> v2 -> v3)
    mod_name = "_lab_repeated_rebuild_3_versions_mod"
    source = """
from pydantic import BaseModel

class V1Child(BaseModel):
    v1_int: int

class V2Child(BaseModel):
    v2_str: str

class V3Child(BaseModel):
    v3_flag: bool

class EvolvingEnvelope(BaseModel):
    payload: "CurrentChild"
"""
    mod = types.ModuleType(mod_name)
    sys.modules[mod_name] = mod
    try:
        exec(compile(source, f"<{mod_name}>", "exec"), mod.__dict__)
        env_cls: Any = mod.EvolvingEnvelope

        versions: list[tuple[str, Any, dict[str, Any]]] = [
            ("V1Child", mod.V1Child, {"v1_int": 11}),
            ("V2Child", mod.V2Child, {"v2_str": "two"}),
            ("V3Child", mod.V3Child, {"v3_flag": True}),
        ]
        for idx, (child_name, child_cls, sample_payload) in enumerate(versions):
            if idx == 0:
                env_cls.model_rebuild(_types_namespace={"CurrentChild": child_cls})
            else:
                env_cls.model_fields["payload"].annotation = child_cls
                env_cls.model_rebuild(force=True)

            ver_app = FastAPI()

            async def _ep(body: Any) -> Any:
                return body

            _ep.__annotations__["body"] = env_cls
            _ep.__annotations__["return"] = env_cls
            ver_app.add_api_route("/e", _ep, methods=["POST"], response_model=env_cls)

            ver_schema = ver_app.openapi()
            assert_valid_openapi_31(ver_schema)
            assert child_name in ver_schema["components"]["schemas"]
            for other_name, _, _ in versions:
                if other_name != child_name:
                    assert other_name not in ver_schema["components"]["schemas"]

            with TestClient(ver_app) as ver_client:
                resp = ver_client.post("/e", json={"payload": sample_payload})
                assert resp.status_code == 200
                assert resp.json() == {"payload": sample_payload}
    finally:
        sys.modules.pop(mod_name, None)


def test_500_route_large_app_openapi_exact_sha256_against_baseline() -> None:
    baseline_path = (
        Path(__file__).resolve().parents[2]
        / "benchmarks"
        / "lab"
        / "large_app_baseline.json"
    )
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    expected_sha256: str = baseline["by_routes"]["500"]["openapi_sha256"]

    registry = build_domain_model_registry(num_domains=20)
    app = build_large_app(num_routes=500, registry=registry)
    schema = app.openapi()
    assert_valid_openapi_31(schema)

    raw = json.dumps(
        schema,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    actual_sha256 = hashlib.sha256(raw).hexdigest()
    assert actual_sha256 == expected_sha256
