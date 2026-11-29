"""Semantic-lock, spy call-count, and edge-case tests for PR #17:
Per-get_openapi() Deduplication (1B + 1C + 1D + 1E) in fastapi/openapi/utils.py.
"""

import copy
import gc
import inspect
import json
import warnings
import weakref
from collections.abc import Sequence
from enum import StrEnum
from typing import Annotated, Any, cast

import pytest
from fastapi import (
    APIRouter,
    Cookie,
    Depends,
    FastAPI,
    Header,
    Path,
    Query,
    Security,
    routing,
)
from fastapi._compat import (
    ModelField,
    get_definitions,
    get_flat_models_from_fields,
    get_model_name_map,
)
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.utils import _get_param_aliases, get_flat_params
from fastapi.encoders import jsonable_encoder
from fastapi.openapi import utils as openapi_utils
from fastapi.openapi.models import APIKey as APIKeyModel
from fastapi.openapi.models import APIKeyIn, OpenAPI
from fastapi.openapi.models import SecurityBase as SecurityBaseModel
from fastapi.openapi.utils import get_fields_from_routes, get_openapi, get_openapi_path
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute, RouteContext, iter_route_contexts
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer
from fastapi.security.base import SecurityBase
from fastapi.testclient import TestClient
from pydantic import (
    AliasChoices,
    AliasPath,
    BaseModel,
    ConfigDict,
    Field,
    GetPydanticSchema,
)
from starlette.requests import Request
from starlette.routing import BaseRoute

from benchmarks.lab.bench_large_app_startup import (
    _canonical_openapi_sha256,
    build_domain_model_registry,
    build_large_app,
)
from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

# ---------------------------------------------------------------------------
# Reference helper: uncached OpenAPI assembly using public helpers (_cache=None)
# ---------------------------------------------------------------------------


def _reference_uncached_openapi(
    *,
    title: str,
    version: str,
    routes: Sequence[BaseRoute | RouteContext],
    webhooks: Sequence[BaseRoute | RouteContext] | None = None,
    separate_input_output_schemas: bool = True,
) -> dict[str, Any]:
    output: dict[str, Any] = {
        "openapi": "3.1.0",
        "info": {"title": title, "version": version},
    }
    components: dict[str, dict[str, Any]] = {}
    paths: dict[str, dict[str, Any]] = {}
    webhook_paths: dict[str, dict[str, Any]] = {}
    operation_ids: set[str] = set()
    all_fields = get_fields_from_routes(list(routes) + list(webhooks or []))
    flat_models = get_flat_models_from_fields(all_fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    field_mapping, definitions = get_definitions(
        fields=all_fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=separate_input_output_schemas,
    )
    for route_context in iter_route_contexts(routes):
        if isinstance(route_context.original_route, APIRoute):
            path, security_schemes, path_definitions = get_openapi_path(
                route=cast(Any, route_context),
                operation_ids=operation_ids,
                model_name_map=model_name_map,
                field_mapping=field_mapping,
                separate_input_output_schemas=separate_input_output_schemas,
            )
            if path:
                assert route_context.path_format is not None
                paths.setdefault(route_context.path_format, {}).update(path)
            if security_schemes:
                components.setdefault("securitySchemes", {}).update(security_schemes)
            if path_definitions:
                definitions.update(path_definitions)
    for webhook_context in iter_route_contexts(webhooks or []):
        if isinstance(webhook_context.original_route, APIRoute):
            path, security_schemes, path_definitions = get_openapi_path(
                route=cast(Any, webhook_context),
                operation_ids=operation_ids,
                model_name_map=model_name_map,
                field_mapping=field_mapping,
                separate_input_output_schemas=separate_input_output_schemas,
            )
            if path:
                assert webhook_context.path_format is not None
                webhook_paths.setdefault(webhook_context.path_format, {}).update(path)
            if security_schemes:
                components.setdefault("securitySchemes", {}).update(security_schemes)
            if path_definitions:
                definitions.update(path_definitions)
    if definitions:
        components["schemas"] = {k: definitions[k] for k in sorted(definitions)}
    if components:
        output["components"] = components
    output["paths"] = paths
    if webhook_paths:
        output["webhooks"] = webhook_paths
    encoded: dict[str, Any] = jsonable_encoder(
        OpenAPI(**output), by_alias=True, exclude_none=True
    )
    return encoded


def _build_flat_scalar_app(num_routes: int = 500) -> FastAPI:
    app = FastAPI(title="FlatScalarApp", version="1.0.0")
    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token",
        scopes={"read": "Read", "write": "Write"},
    )
    api_key = APIKeyHeader(name="X-Scalar-Key")

    class CustomScalarResponse(JSONResponse):
        def __init__(
            self, content: Any = None, status_code: int = 200, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code, **kwargs)

    def dep_tenant(
        x_tenant_id: Annotated[str, Header()] = "default",
        trace_cookie: Annotated[str | None, Cookie()] = None,
    ) -> dict[str, str | None]:
        return {"tenant": x_tenant_id, "trace": trace_cookie}

    def dep_auth(
        token: Annotated[str, Security(oauth2, scopes=["read"])],
        key: Annotated[str, Security(api_key)],
    ) -> str:
        return f"{token}:{key}"

    root_router = APIRouter(prefix="/api/v1")
    for group_idx in range(10):
        sub_router = APIRouter(
            prefix=f"/grp-{group_idx}",
            tags=[f"group-{group_idx}"],
            dependencies=[Depends(dep_tenant)],
        )
        routes_in_group = num_routes // 10
        for r in range(routes_in_group):
            idx = group_idx * routes_in_group + r
            if idx % 2 == 0:

                def _make_get(route_idx: int) -> Any:
                    def endpoint(
                        item_id: Annotated[int, Path(ge=1)],
                        q: Annotated[str | None, Query(max_length=50)] = None,
                        limit: Annotated[int, Query(ge=1, le=100)] = 20,
                        x_req_id: Annotated[str | None, Header()] = None,
                        auth: Annotated[str, Depends(dep_auth)] = "",
                    ) -> dict[str, Any]:
                        return {
                            "idx": route_idx,
                            "item_id": item_id,
                            "q": q,
                            "limit": limit,
                            "x_req_id": x_req_id,
                            "auth": auth,
                        }

                    endpoint.__name__ = f"get_scalar_{route_idx}"
                    return endpoint

                sub_router.get(
                    f"/items-{idx}/{{item_id}}",
                    response_class=CustomScalarResponse,
                    responses={404: {"description": "Not found"}},
                )(_make_get(idx))
            else:

                def _make_post(route_idx: int) -> Any:
                    def endpoint(
                        flag: Annotated[bool, Query()] = False,
                        tag: Annotated[str, Query(alias="tagName")] = "all",
                        session_id: Annotated[str | None, Cookie()] = None,
                    ) -> dict[str, Any]:
                        return {
                            "idx": route_idx,
                            "flag": flag,
                            "tag": tag,
                            "session_id": session_id,
                        }

                    endpoint.__name__ = f"post_scalar_{route_idx}"
                    return endpoint

                sub_router.post(
                    f"/actions-{idx}",
                    status_code=201,
                    responses={409: {"description": "Conflict"}},
                )(_make_post(idx))
        root_router.include_router(sub_router)
    app.include_router(root_router)
    return app


# ---------------------------------------------------------------------------
# Group 1: 500-route SHA-256 + 500-route Flat Scalar parity + build_counts [1, 1]
# ---------------------------------------------------------------------------


def test_group1_500_route_large_app_exact_sha256_and_valid_openapi_31() -> None:
    registry = build_domain_model_registry(20)
    app = build_large_app(500, registry)
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    sha, byte_len = _canonical_openapi_sha256(schema)
    assert sha == "f24a5aca4195a282e7d7f4ea9c6582d8463d93a81a1adac5d04292e8aa4415b3"
    assert byte_len == 583739


def test_group1_500_route_flat_scalar_exact_parity() -> None:
    app = _build_flat_scalar_app(500)
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    ref_schema = _reference_uncached_openapi(
        title=app.title,
        version=app.version,
        routes=app.routes,
    )
    assert len(schema["paths"]) == 500
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)


def test_group1_computed_fields_build_counts_1_1_lock() -> None:
    schema_builds = 0

    def count_schema_builds(source_type: Any, handler: Any) -> Any:
        nonlocal schema_builds
        schema_builds += 1
        return handler(source_type)

    class Item(BaseModel):
        value: Annotated[int, GetPydanticSchema(count_schema_builds)]
        child: "Item | None" = None

    class Envelope(BaseModel):
        first: Item
        second: Item

    def read_item() -> Envelope:
        return Envelope(first=Item(value=1), second=Item(value=2))

    build_counts: list[int] = []
    schemas: list[dict[str, Any]] = []
    for route_count in (1, 10):
        app = FastAPI(separate_input_output_schemas=False)
        for index in range(route_count):
            app.get(f"/items/{index}")(read_item)
        schema_builds = 0
        schemas.append(app.openapi()["components"]["schemas"])
        build_counts.append(schema_builds)

    assert build_counts == [1, 1]
    assert build_counts[0] > 0
    assert schemas[0] == schemas[1]
    assert set(schemas[0]) == {"Item", "Envelope"}


# ---------------------------------------------------------------------------
# Group 2: Spy / deterministic call-count invariants (RED on 32f8083, GREEN on PR #17)
# ---------------------------------------------------------------------------


def test_group2_spy_inspect_signature_once_per_distinct_response_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class DefaultJSONResponse(JSONResponse):
        pass

    class AcceptedResponse(Response):
        media_type = "text/plain"

        def __init__(
            self, content: Any = None, status_code: int = 202, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code, **kwargs)

    class NoStatusCodeParamResponse(Response):
        media_type = "text/plain"

        def __init__(self, content: Any = None, **kwargs: Any) -> None:
            super().__init__(content=content, **kwargs)

    class NonIntDefaultResponse(Response):
        media_type = "text/plain"

        def __init__(
            self, content: Any = None, status_code: Any = None, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code or 200, **kwargs)

    class EmptyDefaultStatusCodeResponse(Response):
        media_type = "text/plain"

        def __init__(self, status_code: int, content: Any = None) -> None:
            super().__init__(content=content, status_code=status_code)

    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/notify", response_class=AcceptedResponse)
    def cb_notify() -> str:
        return "ok"

    app = FastAPI()
    for i in range(5):
        app.get(f"/default-{i}", response_class=DefaultJSONResponse)(lambda: {"ok": 1})
        app.get(f"/accepted-{i}", response_class=AcceptedResponse)(lambda: "accepted")
        app.get(f"/no-param-{i}", response_class=NoStatusCodeParamResponse)(
            lambda: "ok"
        )
        app.get(f"/non-int-{i}", response_class=NonIntDefaultResponse)(lambda: "ok")
        app.get(f"/empty-def-{i}", response_class=EmptyDefaultStatusCodeResponse)(
            lambda: "ok"
        )
    app.post(
        "/explicit-status",
        status_code=201,
        response_class=AcceptedResponse,
        callbacks=cb_router.routes,
    )(lambda: "created")
    app.webhooks.post("on-event", response_class=AcceptedResponse)(lambda: "hook")

    real_signature = inspect.signature
    sig_calls: list[Any] = []

    def spy_signature(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        sig_calls.append(obj)
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", spy_signature)
    schema = app.openapi()
    assert_valid_openapi_31(schema)

    assert "200" in schema["paths"]["/default-0"]["get"]["responses"]
    assert "202" in schema["paths"]["/accepted-0"]["get"]["responses"]
    assert "200" in schema["paths"]["/no-param-0"]["get"]["responses"]
    assert "200" in schema["paths"]["/non-int-0"]["get"]["responses"]
    assert "200" in schema["paths"]["/empty-def-0"]["get"]["responses"]
    assert "201" in schema["paths"]["/explicit-status"]["post"]["responses"]
    assert (
        "202"
        in schema["paths"]["/explicit-status"]["post"]["callbacks"]["cb_notify"][
            "{$callback_url}/notify"
        ]["post"]["responses"]
    )
    assert "202" in schema["webhooks"]["on-event"]["post"]["responses"]
    assert len(sig_calls) == 5


def test_group2_spy_jsonable_encoder_once_per_distinct_security_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oauth2 = OAuth2PasswordBearer(tokenUrl="/token", scopes={"read": "Read"})
    api_key = APIKeyHeader(name="X-API-Key")

    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/hook")
    def cb_hook(
        token: Annotated[str, Security(oauth2, scopes=["read"])],
        key: Annotated[str, Security(api_key)],
    ) -> dict[str, str]:
        return {"t": token, "k": key}

    app = FastAPI()
    for i in range(6):

        def _make_ep() -> Any:
            def ep(
                token: Annotated[str, Security(oauth2, scopes=["read"])],
                key: Annotated[str, Security(api_key)],
            ) -> dict[str, str]:
                return {"t": token, "k": key}

            return ep

        app.get(
            f"/sec-{i}",
            callbacks=cb_router.routes if i == 0 else None,
        )(_make_ep())

    @app.webhooks.post("sec-hook")
    def wh_ep(
        token: Annotated[str, Security(oauth2, scopes=["read"])],
        key: Annotated[str, Security(api_key)],
    ) -> dict[str, str]:
        return {"t": token, "k": key}

    real_encoder = jsonable_encoder
    encoded_objs: list[Any] = []

    def spy_encoder(obj: Any, *args: Any, **kwargs: Any) -> Any:
        encoded_objs.append(obj)
        return real_encoder(obj, *args, **kwargs)

    monkeypatch.setattr(openapi_utils, "jsonable_encoder", spy_encoder)
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert set(schema["components"]["securitySchemes"]) == {
        "OAuth2PasswordBearer",
        "APIKeyHeader",
    }
    # 1x oauth2.model + 1x api_key.model + 1x final OpenAPI(**output)
    assert len(encoded_objs) == 3
    assert encoded_objs[0] is oauth2.model or encoded_objs[0] is api_key.model
    assert isinstance(encoded_objs[-1], OpenAPI)


def test_group2_spy_dependency_data_once_per_route_and_single_iter_route_contexts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def shared_dep(q: str = "x") -> str:
        return q

    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/cb")
    def cb_ep(v: Annotated[str, Depends(shared_dep)]) -> dict[str, str]:
        return {"v": v}

    sub = APIRouter(prefix="/sub")
    for i in range(4):
        sub.get(f"/r-{i}", callbacks=cb_router.routes if i == 0 else None)(
            lambda v=Depends(shared_dep): {"v": v}
        )
    sub.get("/hidden", include_in_schema=False)(lambda v=Depends(shared_dep): {"v": v})

    app = FastAPI()
    app.include_router(sub)

    @app.webhooks.post("wh-1")
    def wh_ep(v: Annotated[str, Depends(shared_dep)]) -> dict[str, str]:
        return {"v": v}

    real_dep_data = openapi_utils._get_openapi_dependency_data
    dep_data_calls: list[Any] = []

    def spy_dep_data(dependant: Any) -> Any:
        dep_data_calls.append(dependant)
        return real_dep_data(dependant)

    real_get_flat_params = get_flat_params
    flat_params_calls: list[Any] = []

    def spy_get_flat_params(dependant: Any) -> Any:
        flat_params_calls.append(dependant)
        return real_get_flat_params(dependant)

    real_iter = routing.iter_route_contexts
    iter_calls: list[Any] = []

    def spy_iter(routes: Any) -> Any:
        iter_calls.append(routes)
        return real_iter(routes)

    monkeypatch.setattr(openapi_utils, "_get_openapi_dependency_data", spy_dep_data)
    monkeypatch.setattr(openapi_utils, "get_flat_params", spy_get_flat_params)
    monkeypatch.setattr(routing, "iter_route_contexts", spy_iter)

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    # 4 visible routes + 1 callback + 1 webhook = 6 distinct dependants (hidden skipped)
    assert len(dep_data_calls) == 6
    assert len({id(d) for d in dep_data_calls}) == 6
    # Inside get_openapi(), get_flat_params is completely replaced by shared dep_data
    assert len(flat_params_calls) == 0
    # iter_route_contexts called 1x for app.routes, 1x for app.webhooks.routes, plus callbacks
    assert iter_calls[0] is app.routes
    assert iter_calls[1] is app.webhooks.routes
    assert sum(1 for arg in iter_calls if arg is app.routes) == 1
    assert sum(1 for arg in iter_calls if arg is app.webhooks.routes) == 1


def test_group2_spy_param_model_once_per_distinct_parent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FilterQuery(BaseModel):
        page: int = 1
        search: str | None = None

    class OptionalQuery(BaseModel):
        tag: str

    def shared_filter_dep(f: Annotated[FilterQuery, Query()]) -> FilterQuery:
        return f

    app = FastAPI()
    router = APIRouter(dependencies=[Depends(shared_filter_dep)])
    for i in range(4):

        def _make_ep() -> Any:
            def ep(
                opt: Annotated[OptionalQuery | None, Query()] = None,
                limit: int = 10,
            ) -> dict[str, Any]:
                return {"opt": opt, "limit": limit}

            return ep

        router.api_route(f"/search-{i}", methods=["GET", "POST"])(_make_ep())
    app.include_router(router)

    real_get_param_model = dep_utils._get_param_model
    seen_parents: list[int] = []

    def spy_get_param_model(field: ModelField) -> Any:
        seen_parents.append(id(field))
        return real_get_param_model(field)

    monkeypatch.setattr(openapi_utils, "_get_param_model", spy_get_param_model)
    monkeypatch.setattr(dep_utils, "_get_param_model", spy_get_param_model)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        schema = app.openapi()
    assert_valid_openapi_31(schema, allow_duplicate_operation_ids=True)
    assert len(seen_parents) > 0
    assert len(seen_parents) == len(set(seen_parents))

    # Direct public get_openapi_path (_cache=None) must also call _get_param_model
    # at most 1x per parent inside _get_openapi_operation_parameters (no L185+L191 dup)
    single_app = FastAPI()

    @single_app.post("/direct")
    def direct_ep(
        f: Annotated[FilterQuery, Query()],
        body: OptionalQuery,
    ) -> dict[str, Any]:
        return {"f": f, "body": body}

    all_fields = get_fields_from_routes(single_app.routes)
    flat_models = get_flat_models_from_fields(all_fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    field_mapping, _ = get_definitions(
        fields=all_fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=True,
    )
    route_ctx = next(
        rc
        for rc in iter_route_contexts(single_app.routes)
        if isinstance(rc.original_route, APIRoute)
    )
    seen_parents.clear()
    get_openapi_path(
        route=cast(Any, route_ctx),
        operation_ids=set(),
        model_name_map=model_name_map,
        field_mapping=field_mapping,
        separate_input_output_schemas=True,
    )
    # Only 1 parent param (FilterQuery), and body_field short-circuits 422 check -> 1 call
    assert len(seen_parents) == 1


def test_group2_spy_deepcopy_shallow_fast_path_and_nested_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ErrDetail(BaseModel):
        code: str
        message: str

    shallow_404: dict[str, Any] = {"model": ErrDetail, "description": "Not Found"}
    shallow_400: dict[str, Any] = {"model": ErrDetail}
    shallow_409: dict[str, Any] = {"description": "Conflict"}

    app_shallow = FastAPI()

    @app_shallow.get(
        "/shallow",
        responses={404: shallow_404, 400: shallow_400, 409: shallow_409},
    )
    def get_shallow() -> dict[str, str]:
        return {"ok": "yes"}

    real_deepcopy = copy.deepcopy
    deepcopy_calls: list[Any] = []

    def spy_deepcopy(x: Any, *args: Any, **kwargs: Any) -> Any:
        deepcopy_calls.append(x)
        return real_deepcopy(x, *args, **kwargs)

    monkeypatch.setattr(copy, "deepcopy", spy_deepcopy)
    schema_shallow = app_shallow.openapi()
    assert_valid_openapi_31(schema_shallow)
    assert len(deepcopy_calls) == 0
    assert shallow_404 == {"model": ErrDetail, "description": "Not Found"}
    assert shallow_400 == {"model": ErrDetail}
    assert shallow_409 == {"description": "Conflict"}
    assert (
        schema_shallow["paths"]["/shallow"]["get"]["responses"]["404"]["description"]
        == "Not Found"
    )
    assert (
        "$ref"
        in schema_shallow["paths"]["/shallow"]["get"]["responses"]["404"]["content"][
            "application/json"
        ]["schema"]
    )

    nested_400: dict[str, Any] = {
        "model": ErrDetail,
        "description": "Bad Request",
        "content": {
            "application/json": {"example": {"code": "BAD", "message": "invalid input"}}
        },
    }
    nested_snapshot = real_deepcopy(nested_400)
    app_nested = FastAPI()

    @app_nested.get("/nested", responses={400: nested_400})
    def get_nested() -> dict[str, str]:
        return {"ok": "yes"}

    deepcopy_calls.clear()
    schema_nested = app_nested.openapi()
    assert_valid_openapi_31(schema_nested)
    assert len(deepcopy_calls) >= 1
    assert nested_400 == nested_snapshot
    nested_json = schema_nested["paths"]["/nested"]["get"]["responses"]["400"][
        "content"
    ]["application/json"]
    assert nested_json["example"] == {"code": "BAD", "message": "invalid input"}
    assert "$ref" in nested_json["schema"]


def test_group2_spy_route_context_unwrapping_avoids_getattr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    sub = APIRouter(prefix="/v1")
    for i in range(5):
        sub.get(f"/item-{i}")(lambda: {"ok": True})
    app.include_router(sub)
    app.get("/direct")(lambda: {"ok": True})

    real_getattr = RouteContext.__getattr__
    getattr_calls: list[str] = []

    def spy_getattr(self: RouteContext, name: str) -> Any:
        getattr_calls.append(name)
        return real_getattr(self, name)

    monkeypatch.setattr(RouteContext, "__getattr__", spy_getattr)
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert len(getattr_calls) == 0


# ---------------------------------------------------------------------------
# Group 3: No global retention, zero staleness, unhashable metas, non-pollution
# ---------------------------------------------------------------------------


def test_group3_no_global_retention_weakref_gc_dynamic_response_subclass() -> None:
    def _build_and_generate() -> weakref.ref[Any]:
        class EphemeralResponse(JSONResponse):
            def __init__(
                self, content: Any = None, status_code: int = 202, **kwargs: Any
            ) -> None:
                super().__init__(content=content, status_code=status_code, **kwargs)

        app = FastAPI()
        app.get("/ephemeral", response_class=EphemeralResponse)(lambda: {"ok": True})
        schema = app.openapi()
        assert "202" in schema["paths"]["/ephemeral"]["get"]["responses"]
        return weakref.ref(EphemeralResponse)

    ref = _build_and_generate()
    gc.collect()
    assert ref() is None


def test_group3_zero_cross_call_staleness_mutated_response_and_security_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class MutableResponse(Response):
        media_type = "text/plain"

        def __init__(
            self, content: Any = None, status_code: int = 200, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code, **kwargs)

    api_key = APIKeyHeader(name="X-Mutable-Key", description="v1")
    app = FastAPI()

    @app.get("/mutable", response_class=MutableResponse)
    def ep(key: Annotated[str, Security(api_key)]) -> str:
        return key

    schema1 = app.openapi()
    assert "200" in schema1["paths"]["/mutable"]["get"]["responses"]
    assert "202" not in schema1["paths"]["/mutable"]["get"]["responses"]
    assert (
        schema1["components"]["securitySchemes"]["APIKeyHeader"]["description"] == "v1"
    )

    def _new_init(
        self: MutableResponse,
        content: Any = None,
        status_code: int = 202,
        **kwargs: Any,
    ) -> None:
        super(MutableResponse, self).__init__(
            content=content, status_code=status_code, **kwargs
        )

    monkeypatch.setattr(MutableResponse, "__init__", _new_init)
    api_key.model.description = "v2"
    app.openapi_schema = None

    schema2 = app.openapi()
    assert "202" in schema2["paths"]["/mutable"]["get"]["responses"]
    assert "200" not in schema2["paths"]["/mutable"]["get"]["responses"]
    assert (
        schema2["components"]["securitySchemes"]["APIKeyHeader"]["description"] == "v2"
    )


def test_group3_unhashable_metaclass_response_and_fresh_property_security_model() -> (
    None
):
    class UnhashableMeta(type):
        def __eq__(self, other: object) -> bool:
            return self is other

    class UnhashableResponse(Response, metaclass=UnhashableMeta):
        media_type = "text/plain"

        def __init__(
            self, content: Any = None, status_code: int = 202, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code, **kwargs)

    with pytest.raises(TypeError):
        hash(UnhashableResponse)

    class FreshPropertySecurity(SecurityBase):
        def __init__(self) -> None:
            self.scheme_name = "FreshPropKey"
            self._counter = 0

        @property
        def model(self) -> SecurityBaseModel:
            self._counter += 1
            return APIKeyModel(
                **{"in": APIKeyIn.header},
                name="X-Fresh",
                description=f"gen-{self._counter}",
            )

        @model.setter
        def model(self, value: SecurityBaseModel) -> None:
            _ = value

        async def __call__(self, request: Request) -> str:
            return request.headers.get("X-Fresh", "")

    sec = FreshPropertySecurity()
    app = FastAPI()

    @app.get("/u1", response_class=UnhashableResponse)
    def u1(k: Annotated[str, Security(sec)]) -> str:
        return k

    @app.get("/u2", response_class=UnhashableResponse)
    def u2(k: Annotated[str, Security(sec)]) -> str:
        return k

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert "202" in schema["paths"]["/u1"]["get"]["responses"]
    assert "202" in schema["paths"]["/u2"]["get"]["responses"]
    # Second route obtained a fresh model instance ("gen-2"), not stale "gen-1"
    assert (
        schema["components"]["securitySchemes"]["FreshPropKey"]["description"]
        == "gen-2"
    )


def test_group3_mutating_returned_security_schemes_does_not_pollute_next_call() -> None:
    oauth2 = OAuth2PasswordBearer(tokenUrl="/tok", scopes={"read": "Read"})
    api_key = APIKeyHeader(name="X-Iso")
    app = FastAPI()

    @app.get("/iso")
    def iso(
        t: Annotated[str, Security(oauth2, scopes=["read"])],
        k: Annotated[str, Security(api_key)],
    ) -> dict[str, str]:
        return {"t": t, "k": k}

    schema1 = app.openapi()
    expected = copy.deepcopy(schema1["components"]["securitySchemes"])
    schema1["components"]["securitySchemes"]["APIKeyHeader"]["name"] = "POLLUTED"
    schema1["components"]["securitySchemes"]["OAuth2PasswordBearer"]["flows"][
        "password"
    ]["scopes"]["evil"] = "bad"

    app.openapi_schema = None
    schema2 = app.openapi()
    assert schema2["components"]["securitySchemes"] == expected


# ---------------------------------------------------------------------------
# Group 4: Parameter, alias & 422 edge-case locks
# ---------------------------------------------------------------------------


def test_group4_empty_basemodel_query_header_cookie_emits_no_422() -> None:
    class Empty(BaseModel):
        pass

    class Payload(BaseModel):
        x: int

    app = FastAPI()

    @app.get("/empty-q")
    def eq(q: Annotated[Empty, Query()]) -> dict[str, bool]:
        return {"ok": True}

    @app.get("/empty-h")
    def eh(h: Annotated[Empty, Header()]) -> dict[str, bool]:
        return {"ok": True}

    @app.get("/empty-c")
    def ec(c: Annotated[Empty, Cookie()]) -> dict[str, bool]:
        return {"ok": True}

    @app.get("/empty-opt")
    def eo(q: Annotated[Empty | None, Query()] = None) -> dict[str, bool]:
        return {"ok": True}

    @app.post("/empty-plus-body")
    def eb(q: Annotated[Empty, Query()], body: Payload) -> dict[str, int]:
        return {"x": body.x}

    @app.get("/empty-plus-scalar")
    def es(q: Annotated[Empty, Query()], limit: int = 10) -> dict[str, int]:
        return {"limit": limit}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    for p in ("/empty-q", "/empty-h", "/empty-c", "/empty-opt"):
        op = schema["paths"][p]["get"]
        assert "parameters" not in op
        assert "422" not in op["responses"]

    assert "422" in schema["paths"]["/empty-plus-body"]["post"]["responses"]
    assert "422" in schema["paths"]["/empty-plus-scalar"]["get"]["responses"]

    # Also verify parity with direct uncached get_openapi_path (_cache=None)
    ref_schema = _reference_uncached_openapi(
        title=app.title, version=app.version, routes=app.routes
    )
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)

    # Pure empty-model app must not emit ValidationError / HTTPValidationError at all
    pure_empty_app = FastAPI()
    pure_empty_app.get("/only-empty")(eq)
    pure_schema = pure_empty_app.openapi()
    assert "422" not in pure_schema["paths"]["/only-empty"]["get"]["responses"]
    assert "HTTPValidationError" not in pure_schema.get("components", {}).get(
        "schemas", {}
    )


def test_group4_include_in_schema_false_omits_parameters_but_still_emits_422() -> None:
    class HiddenParams(BaseModel):
        token: str

    class Empty(BaseModel):
        pass

    app = FastAPI()

    @app.get("/hidden-scalar")
    def hs(secret: Annotated[str, Query(include_in_schema=False)] = "x") -> str:
        return secret

    @app.get("/hidden-model")
    def hm(
        secret: Annotated[HiddenParams, Query(include_in_schema=False)],
    ) -> str:
        return secret.token

    @app.get("/hidden-empty")
    def he(secret: Annotated[Empty, Query(include_in_schema=False)]) -> str:
        return "ok"

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    op_hs = schema["paths"]["/hidden-scalar"]["get"]
    assert "parameters" not in op_hs
    assert "422" in op_hs["responses"]

    op_hm = schema["paths"]["/hidden-model"]["get"]
    assert "parameters" not in op_hm
    assert "422" in op_hm["responses"]

    op_he = schema["paths"]["/hidden-empty"]["get"]
    assert "parameters" not in op_he
    assert "422" not in op_he["responses"]

    assert "HTTPValidationError" in schema["components"]["schemas"]

    # Parity with direct uncached get_openapi_path (_cache=None)
    ref_schema = _reference_uncached_openapi(
        title=app.title, version=app.version, routes=app.routes
    )
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)


def test_group4_alias_end_to_end_openapi_parity() -> None:
    class AliasQueryModel(BaseModel):
        model_config = ConfigDict(validate_by_alias=False, validate_by_name=True)
        q_item: str = Field(alias="qItem")

    class ChoicesHeaderModel(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        x_tok: str = Field(validation_alias=AliasChoices("x_primary_tok", "x_alt"))
        x_path_choice: str = Field(
            validation_alias=AliasChoices("ignored_choice", AliasPath("nested", "k"))
        )

    class PathAliasModel(BaseModel):
        model_config = ConfigDict(validate_by_alias=False)
        x_val: str = Field(validation_alias=AliasPath("a", "b"))

    app = FastAPI()

    @app.get("/aliases/{item_id}")
    def alias_ep(
        item_id: Annotated[int, Path(alias="item_id")],
        q_model: Annotated[AliasQueryModel, Query()],
        h_model: Annotated[ChoicesHeaderModel, Header()],
        p_model: Annotated[PathAliasModel, Header()],
    ) -> dict[str, Any]:
        return {
            "id": item_id,
            "q": q_model.q_item,
            "h": h_model.x_tok,
            "p": p_model.x_val,
        }

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    ref_schema = _reference_uncached_openapi(
        title=app.title, version=app.version, routes=app.routes
    )
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)


def test_group4_first_param_alias_exhaustive_differential_matrix() -> None:
    get_first = openapi_utils._get_first_param_alias

    param_factories: list[Any] = [
        Path,
        Query,
        Header,
        Cookie,
        Field,
    ]
    names = ("x_my_param", "simple")
    aliases: list[str | None] = [None, "", "x_my_param", "custom_alias", "X-Custom"]
    validation_aliases: list[Any] = [
        None,
        "",
        "val_alias",
        "x_my_param",
        AliasPath("a", "b"),
        AliasChoices("first_opt", "second_opt"),
        AliasChoices("first_opt", AliasPath("x")),
        AliasChoices(AliasPath("x"), "second_opt"),
    ]
    configs: list[ConfigDict | None] = [
        None,
        ConfigDict(),
        ConfigDict(validate_by_alias=False),
        ConfigDict(validate_by_alias=True),
        ConfigDict(validate_by_name=True),
        ConfigDict(populate_by_name=True),
        ConfigDict(validate_by_alias=False, validate_by_name=True),
        ConfigDict(validate_by_alias=False, populate_by_name=True),
    ]

    checked = 0
    for factory in param_factories:
        for name in names:
            for alias in aliases:
                for val_alias in validation_aliases:
                    fi = factory(alias=alias, validation_alias=val_alias)
                    fi.annotation = str
                    for cfg in configs:
                        mf = ModelField(field_info=fi, name=name, config=cfg)
                        for convert in (False, True):
                            expected = _get_param_aliases(
                                mf, convert_underscores=convert
                            )[0]
                            actual = get_first(mf, convert_underscores=convert)
                            assert actual == expected, (
                                f"Mismatch for factory={factory.__name__}, name={name!r}, "
                                f"alias={alias!r}, val_alias={val_alias!r}, "
                                f"config={cfg!r}, convert={convert}: "
                                f"actual={actual!r} != expected={expected!r}"
                            )
                            checked += 1

    # Also verify ModelField subclasses overriding validation_alias / alias properties
    class CustomVAModelField(ModelField):
        @property
        def validation_alias(self) -> str | None:
            return "override_va"

    class CustomAliasModelField(ModelField):
        @property
        def alias(self) -> str:
            return "override_alias"

    class CustomEmptyVAModelField(ModelField):
        @property
        def validation_alias(self) -> str | None:
            return ""

    for sub_cls in (CustomVAModelField, CustomAliasModelField, CustomEmptyVAModelField):
        for va in (None, "", "v_a", AliasPath("p"), AliasChoices("c1", "c2")):
            fi_sub = Query(validation_alias=va)
            fi_sub.annotation = str
            sub_mf = sub_cls(field_info=fi_sub, name="x_sub")
            for convert in (False, True):
                assert (
                    get_first(sub_mf, convert_underscores=convert)
                    == _get_param_aliases(sub_mf, convert_underscores=convert)[0]
                )
                checked += 1

    # Also verify mutated empty AliasChoices parity across config combinations
    empty_configs: list[ConfigDict | None] = [
        None,
        ConfigDict(),
        ConfigDict(validate_by_name=True),
        ConfigDict(populate_by_name=True),
        ConfigDict(validate_by_alias=False),
        ConfigDict(validate_by_name=False, populate_by_name=True),
    ]
    for cfg in empty_configs:
        empty_choices = AliasChoices("placeholder")
        empty_choices.choices = []
        fi_empty = Query(validation_alias=empty_choices)
        fi_empty.annotation = str
        mf_empty = ModelField(field_info=fi_empty, name="x_empty", config=cfg)
        for convert in (False, True):
            try:
                expected_empty: tuple[str, str] | None = _get_param_aliases(
                    mf_empty, convert_underscores=convert
                )[0]
                expected_exc: type[BaseException] | None = None
            except IndexError:
                expected_empty = None
                expected_exc = IndexError
            try:
                actual_empty: tuple[str, str] | None = get_first(
                    mf_empty, convert_underscores=convert
                )
                actual_exc: type[BaseException] | None = None
            except IndexError:
                actual_empty = None
                actual_exc = IndexError
            assert actual_exc is expected_exc
            assert actual_empty == expected_empty
            checked += 1

    assert checked > 2000


def test_group4_multi_field_header_basemodel_convert_underscores_false_and_optional() -> (
    None
):
    class HeaderGroup(BaseModel):
        x_alpha_id: str
        x_beta_code: int = 7

    app = FastAPI()

    @app.get("/hdr-no-conv")
    def hdr_no_conv(
        h: Annotated[HeaderGroup, Header(convert_underscores=False)],
    ) -> dict[str, Any]:
        return {"a": h.x_alpha_id, "b": h.x_beta_code}

    @app.get("/hdr-opt-no-conv")
    def hdr_opt_no_conv(
        h: Annotated[HeaderGroup | None, Header(convert_underscores=False)] = None,
    ) -> dict[str, Any]:
        return {"h": h.model_dump() if h is not None else None}

    @app.get("/hdr-opt-conv")
    def hdr_opt_conv(
        h: Annotated[HeaderGroup | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"h": h.model_dump() if h is not None else None}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    ref_schema = _reference_uncached_openapi(
        title=app.title, version=app.version, routes=app.routes
    )
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)

    p_no_conv = {
        p["name"]: p["required"]
        for p in schema["paths"]["/hdr-no-conv"]["get"]["parameters"]
    }
    assert p_no_conv == {"x_alpha_id": True, "x_beta_code": False}

    p_opt_no_conv = {
        p["name"]: p["required"]
        for p in schema["paths"]["/hdr-opt-no-conv"]["get"]["parameters"]
    }
    assert p_opt_no_conv == {"x_alpha_id": False, "x_beta_code": False}

    p_opt_conv = {
        p["name"]: p["required"]
        for p in schema["paths"]["/hdr-opt-conv"]["get"]["parameters"]
    }
    assert p_opt_conv == {"x-alpha-id": False, "x-beta-code": False}

    client = TestClient(app)
    r1 = client.get("/hdr-no-conv", headers={"x_alpha_id": "abc"})
    assert r1.status_code == 200
    assert r1.json() == {"a": "abc", "b": 7}
    r2 = client.get("/hdr-opt-no-conv")
    assert r2.status_code == 200
    assert r2.json() == {"h": None}


# ---------------------------------------------------------------------------
# Group 5: Nested callbacks & webhooks, direct public helpers, custom RouteContext,
#          dict-subclass & non-dict additional_response
# ---------------------------------------------------------------------------


def test_group5_nested_included_router_callbacks_and_webhooks_parity() -> None:
    oauth2 = OAuth2PasswordBearer(tokenUrl="/oauth", scopes={"cb": "Callback"})
    api_key = APIKeyHeader(name="X-Hook-Key")

    class Accepted202Response(Response):
        media_type = "application/json"

        def __init__(
            self, content: Any = None, status_code: int = 202, **kwargs: Any
        ) -> None:
            super().__init__(content=content, status_code=status_code, **kwargs)

    class EventBody(BaseModel):
        event_id: str

    cb_leaf = APIRouter()

    @cb_leaf.post(
        "{$callback_url}/delivered",
        response_class=Accepted202Response,
        responses={400: {"description": "Bad callback"}},
    )
    def cb_delivered(
        body: EventBody,
        token: Annotated[str, Security(oauth2, scopes=["cb"])],
    ) -> dict[str, str]:
        return {"id": body.event_id, "t": token}

    cb_parent = APIRouter()
    cb_parent.include_router(cb_leaf)

    api_leaf = APIRouter(prefix="/orders")

    @api_leaf.post(
        "/create",
        callbacks=cb_parent.routes,
        response_class=Accepted202Response,
    )
    def create_order(
        body: EventBody,
        key: Annotated[str, Security(api_key)],
    ) -> dict[str, str]:
        return {"id": body.event_id, "k": key}

    api_parent = APIRouter(prefix="/v2")
    api_parent.include_router(api_leaf)

    wh_sub = APIRouter()

    @wh_sub.post("order-shipped", response_class=Accepted202Response)
    def wh_shipped(
        body: EventBody,
        token: Annotated[str, Security(oauth2, scopes=["cb"])],
        key: Annotated[str, Security(api_key)],
    ) -> dict[str, str]:
        return {"id": body.event_id, "t": token, "k": key}

    app = FastAPI(title="NestedApp", version="2.0.0")
    app.include_router(api_parent)
    app.webhooks.include_router(wh_sub)

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    ref_schema = _reference_uncached_openapi(
        title=app.title,
        version=app.version,
        routes=app.routes,
        webhooks=app.webhooks.routes,
    )
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)
    assert "202" in schema["paths"]["/v2/orders/create"]["post"]["responses"]
    assert "cb_delivered" in schema["paths"]["/v2/orders/create"]["post"]["callbacks"]
    assert "order-shipped" in schema["webhooks"]
    assert set(schema["components"]["securitySchemes"]) == {
        "OAuth2PasswordBearer",
        "APIKeyHeader",
    }


def test_group5_direct_public_signatures_and_behavior() -> None:
    sig_fields = inspect.signature(get_fields_from_routes)
    assert list(sig_fields.parameters) == ["routes"]

    sig_path = inspect.signature(get_openapi_path)
    assert list(sig_path.parameters) == [
        "route",
        "operation_ids",
        "model_name_map",
        "field_mapping",
        "separate_input_output_schemas",
    ]

    api_key = APIKeyHeader(name="X-Direct")

    class BodyIn(BaseModel):
        value: int

    app = FastAPI()

    @app.post("/direct/{item_id}", responses={404: {"description": "Missing"}})
    def direct(
        item_id: int,
        body: BodyIn,
        q: str = "a",
        key: Annotated[str, Security(api_key)] = "",
    ) -> dict[str, Any]:
        return {"id": item_id, "v": body.value, "q": q, "k": key}

    fields = get_fields_from_routes(app.routes)
    assert len(fields) >= 3
    flat_models = get_flat_models_from_fields(fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    field_mapping, _ = get_definitions(
        fields=fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=True,
    )
    route_ctx = next(
        rc
        for rc in iter_route_contexts(app.routes)
        if isinstance(rc.original_route, APIRoute)
    )
    path_item, sec_schemes, defs = get_openapi_path(
        route=cast(Any, route_ctx),
        operation_ids=set(),
        model_name_map=model_name_map,
        field_mapping=field_mapping,
        separate_input_output_schemas=True,
    )
    assert "post" in path_item
    assert "422" in path_item["post"]["responses"]
    assert "APIKeyHeader" in sec_schemes
    assert "ValidationError" in defs


def test_group5_custom_route_context_subclass_preserved() -> None:
    class CustomRouteContext(RouteContext):
        @property
        def path_format(self) -> str:
            return "/custom-overridden"

        def __getattr__(self, name: str) -> Any:
            if name == "summary":
                return "Overridden Summary"
            if name == "description":
                return "Overridden Description"
            return super().__getattr__(name)

    app = FastAPI()

    @app.get("/orig")
    def orig() -> dict[str, str]:
        return {"ok": "yes"}

    orig_route = next(r for r in app.routes if isinstance(r, APIRoute))
    custom_ctx = CustomRouteContext(orig_route)

    schema = get_openapi(title="CustomCtx", version="1.0.0", routes=[custom_ctx])
    assert_valid_openapi_31(schema)
    assert "/custom-overridden" in schema["paths"]
    assert "/orig" not in schema["paths"]
    op = schema["paths"]["/custom-overridden"]["get"]
    assert op["summary"] == "Overridden Summary"
    assert op["description"] == "Overridden Description"


def test_group5_dict_subclass_and_non_dict_additional_response() -> None:
    deepcopy_invocations = 0

    class TrackingDict(dict[str, Any]):
        def __deepcopy__(self, memo: dict[int, Any]) -> "TrackingDict":
            nonlocal deepcopy_invocations
            deepcopy_invocations += 1
            copied = TrackingDict(copy.deepcopy(dict(self), memo))
            copied["x-from-deepcopy"] = True
            return copied

    app = FastAPI()
    custom_resp = TrackingDict(description="Tracked")

    @app.get("/dict-sub", responses={418: custom_resp})
    def dict_sub() -> dict[str, str]:
        return {"ok": "yes"}

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert deepcopy_invocations == 1
    resp_418 = schema["paths"]["/dict-sub"]["get"]["responses"]["418"]
    assert resp_418["description"] == "Tracked"
    assert resp_418["x-from-deepcopy"] is True
    assert "x-from-deepcopy" not in custom_resp

    # Non-dict additional_response implementing .pop() must still hit AssertionError
    class NonDictWithPop:
        def pop(self, key: str, default: Any = None) -> Any:
            return default

    app_bad = FastAPI()

    @app_bad.get("/bad-resp")
    def bad_resp() -> dict[str, str]:
        return {"ok": "yes"}

    bad_route = next(r for r in app_bad.routes if isinstance(r, APIRoute))
    bad_route.responses[404] = cast(Any, NonDictWithPop())

    with pytest.raises(AssertionError, match="An additional response must be a dict"):
        app_bad.openapi()


def test_group5_additional_response_non_str_key_and_str_subclass_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ModelLookalikeKey:
        def __eq__(self, other: object) -> bool:
            return other == "model"

        def __hash__(self) -> int:
            return hash("model")

    class CustomDesc(StrEnum):
        ERR = "Custom Enum Error"

    real_deepcopy = copy.deepcopy
    deepcopy_calls: list[Any] = []

    def spy_deepcopy(x: Any, *args: Any, **kwargs: Any) -> Any:
        deepcopy_calls.append(x)
        return real_deepcopy(x, *args, **kwargs)

    monkeypatch.setattr(copy, "deepcopy", spy_deepcopy)

    lookalike_resp: dict[Any, Any] = {
        ModelLookalikeKey(): {"nested": [1]},
        "description": "ok",
    }
    copied_lookalike = openapi_utils._copy_additional_response(lookalike_resp)
    assert len(deepcopy_calls) == 1
    assert copied_lookalike == {"description": "ok"}

    deepcopy_calls.clear()
    enum_resp: dict[str, Any] = {"description": CustomDesc.ERR}
    copied_enum = openapi_utils._copy_additional_response(enum_resp)
    assert len(deepcopy_calls) == 1
    assert copied_enum == {"description": CustomDesc.ERR}
    assert type(copied_enum["description"]) is CustomDesc


def test_group5_shared_security_model_across_distinct_scheme_names_is_unaliased(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared_model = APIKeyModel(
        **{"in": APIKeyIn.header},
        name="X-Shared",
        **{"x-extra": {"nested": [1, 2]}},
    )
    scheme_a = APIKeyHeader(name="X-Shared", scheme_name="SchemeA")
    scheme_b = APIKeyHeader(name="X-Shared", scheme_name="SchemeB")
    scheme_a.model = shared_model
    scheme_b.model = shared_model

    app = FastAPI()

    @app.get("/a")
    def ep_a(k: Annotated[str, Security(scheme_a)]) -> str:
        return k

    @app.get("/b")
    def ep_b(k: Annotated[str, Security(scheme_b)]) -> str:
        return k

    real_encoder = jsonable_encoder
    encoded_objs: list[Any] = []

    def spy_encoder(obj: Any, *args: Any, **kwargs: Any) -> Any:
        encoded_objs.append(obj)
        return real_encoder(obj, *args, **kwargs)

    monkeypatch.setattr(openapi_utils, "jsonable_encoder", spy_encoder)
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    # 1x shared_model + 1x final OpenAPI(**output)
    assert len(encoded_objs) == 2
    assert encoded_objs[0] is shared_model
    sec_a = schema["components"]["securitySchemes"]["SchemeA"]
    sec_b = schema["components"]["securitySchemes"]["SchemeB"]
    assert sec_a == sec_b
    assert sec_a is not sec_b
    assert sec_a["x-extra"] is not sec_b["x-extra"]
    assert sec_a["x-extra"]["nested"] is not sec_b["x-extra"]["nested"]


def test_group5_shared_and_nested_callbacks_across_multi_method_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cb_inner = APIRouter()

    @cb_inner.post("{$callback_url}/inner")
    def cb_in(q: str = "x") -> dict[str, str]:
        return {"q": q}

    cb_outer = APIRouter()

    @cb_outer.post("{$callback_url}/outer", callbacks=cb_inner.routes)
    def cb_out(tag: str = "t") -> dict[str, str]:
        return {"tag": tag}

    app = FastAPI()
    multi_router = APIRouter()

    @multi_router.api_route(
        "/multi-1",
        methods=["GET", "POST"],
        callbacks=cb_outer.routes,
    )
    def multi_1(limit: int = 10) -> dict[str, int]:
        return {"limit": limit}

    app.include_router(multi_router)

    @app.post("/multi-2", callbacks=cb_outer.routes)
    def multi_2(limit: int = 20) -> dict[str, int]:
        return {"limit": limit}

    real_dep_data = openapi_utils._get_openapi_dependency_data
    dep_calls: list[int] = []

    def spy_dep_data(dependant: Any) -> Any:
        dep_calls.append(id(dependant))
        return real_dep_data(dependant)

    monkeypatch.setattr(openapi_utils, "_get_openapi_dependency_data", spy_dep_data)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        schema = app.openapi()
    # 2 parent routes + 1 outer callback + 1 inner callback = 4 distinct dependants, 1x each
    assert len(dep_calls) == 4
    assert len(set(dep_calls)) == 4
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        ref_schema = _reference_uncached_openapi(
            title=app.title, version=app.version, routes=app.routes
        )
    assert_valid_openapi_31(schema, allow_duplicate_operation_ids=True)
    assert json.dumps(schema, sort_keys=True) == json.dumps(ref_schema, sort_keys=True)
