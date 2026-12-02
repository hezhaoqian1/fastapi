import cProfile
import gc
import hashlib
import json
import pstats
import weakref
from collections.abc import AsyncIterator
from enum import StrEnum
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Cookie, Depends, FastAPI, Header, Query, Security
from fastapi._compat import v2 as compat_v2
from fastapi._compat.v2 import ModelField, get_definitions
from fastapi._compat.v2 import (
    get_cached_model_fields as _orig_get_cached_model_fields,
)
from fastapi._compat.v2 import (
    get_flat_models_from_field as _orig_get_flat_models_from_field,
)
from fastapi.dependencies import models as dep_models
from fastapi.dependencies.models import _get_cache_key as _orig_get_cache_key
from fastapi.dependencies.models import (
    _get_computed_scope as _orig_get_computed_scope,
)
from fastapi.dependencies.models import (
    _get_oauth_scopes as _orig_get_oauth_scopes,
)
from fastapi.dependencies.models import (
    _is_security_scheme as _orig_is_security_scheme,
)
from fastapi.dependencies.models import _uses_scopes as _orig_uses_scopes
from fastapi.dependencies.utils import _get_param_model as _orig_get_param_model
from fastapi.openapi import utils as openapi_utils
from fastapi.openapi.utils import _get_first_param_alias as _orig_get_first_param_alias
from fastapi.params import Query as QueryParam
from fastapi.responses import PlainTextResponse
from fastapi.security import OAuth2PasswordBearer, SecurityScopes
from pydantic import BaseModel, Field, Json, computed_field


class _Addr(BaseModel):
    city: str
    zip_code: str = Field(default="00000", description="Postal code")


class _User(BaseModel):
    id: int
    name: str
    email: str | None = None
    address: _Addr

    @computed_field
    def label(self) -> str:
        return f"{self.id}:{self.name}"


class _ErrOut(BaseModel):
    code: str
    message: str


class _FilterQuery(BaseModel):
    q: str | None = None
    page: int = Field(default=1, ge=1)


def _canonical_sha256(schema: dict[str, Any]) -> str:
    raw = json.dumps(schema, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _build_complex_openapi_app(*, separate_io: bool = True) -> FastAPI:
    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token", scopes={"read": "Read", "write": "Write"}
    )
    app = FastAPI(
        title="PR74 Semantic Lock",
        version="1.2.3",
        separate_input_output_schemas=separate_io,
    )

    async def base_dep(
        x_req_id: str | None = Header(default=None),
        session_id: str | None = Cookie(default=None),
    ) -> str:
        return x_req_id or session_id or ""

    async def auth_read(
        token: str = Security(oauth2, scopes=["read"]),
        req_id: str = Depends(base_dep),
        shared_q: str | None = Query(default=None),
    ) -> str:
        return f"{token}:{req_id}:{shared_q}"

    async def auth_write(
        token: str = Security(oauth2, scopes=["write"]),
        shared_q: str = Query(...),
    ) -> str:
        return f"{token}:{shared_q}"

    # 1. Leaf route (0 dependencies, 0 params)
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "1"}

    # 2. Duplicate param across deps: required MUST beat optional AND preserve first-occurrence order
    @app.get("/dup-req-after-opt")
    async def dup_req_after_opt(
        a: str = Depends(auth_read),
        b: str = Depends(auth_write),
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    @app.get("/dup-opt-after-req")
    async def dup_opt_after_req(
        b: str = Depends(auth_write),
        a: str = Depends(auth_read),
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    # 3. Query(BaseModel) + optional Query(BaseModel) + Header convert_underscores + custom response class
    @app.get("/filter", response_class=PlainTextResponse)
    async def filter_items(
        flt: Annotated[_FilterQuery, Query()],
        x_trace_id: str = Header(...),
    ) -> str:
        return f"{flt.q}:{x_trace_id}"

    # 4. Generator yield dependency (tests _get_computed_scope caching for gen & async gen!)
    async def async_gen_dep(tag: str = Query(default="v")) -> AsyncIterator[str]:
        yield tag

    def sync_gen_dep(flag: bool = Query(default=False)) -> Any:
        yield flag

    @app.post(
        "/items/{item_id}",
        response_model=_User,
        responses={404: {"model": _ErrOut, "description": "Not Found"}},
        openapi_extra={"x-custom": {"nested": [1, 2]}},
    )
    async def create_item(
        item_id: int,
        payload: _User,
        t: str = Depends(async_gen_dep),
        f: bool = Depends(sync_gen_dep),
        auth: str = Depends(auth_read),
    ) -> _User:
        return payload

    # 5. Included routers with shared dependencies and callbacks
    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/notify")
    async def notify(payload: _ErrOut) -> dict[str, str]:
        return {"ok": payload.code}

    sub_router = APIRouter(prefix="/v1", tags=["v1"])
    for i in range(25):

        def _make_ep(idx: int) -> Any:
            async def ep(
                item_id: int,
                q: str | None = Query(default=None, description="Search"),
                limit: int = Query(default=10, ge=1, le=100),
                auth: str = Depends(auth_read),
            ) -> _User:
                raise NotImplementedError

            ep.__name__ = f"sub_get_{idx}"
            return ep

        sub_router.add_api_route(
            f"/r{i}/{{item_id}}",
            _make_ep(i),
            methods=["GET"],
            response_model=_User,
            responses={404: {"model": _ErrOut}},
            callbacks=cb_router.routes if i == 0 else None,
        )

    app.include_router(sub_router)

    # 6. Webhook
    @app.webhooks.post("user-created")
    def webhook_user_created(body: _User) -> None:
        return None

    return app


def test_pr74_openapi_full_semantic_parity_and_param_dedup_order() -> None:
    for separate_io in (True, False):
        app = _build_complex_openapi_app(separate_io=separate_io)
        schema = app.openapi()

        # Verify parameter dedup order AND required precedence in BOTH orders
        op_rao = schema["paths"]["/dup-req-after-opt"]["get"]
        params_rao = op_rao["parameters"]
        names_rao = [(p["in"], p["name"], p["required"]) for p in params_rao]
        assert ("query", "shared_q", True) in names_rao
        assert [p["name"] for p in params_rao].count("shared_q") == 1
        # Security scopes merged across read + write
        assert op_rao["security"] == [{"OAuth2PasswordBearer": ["read", "write"]}]

        op_oar = schema["paths"]["/dup-opt-after-req"]["get"]
        params_oar = op_oar["parameters"]
        names_oar = [(p["in"], p["name"], p["required"]) for p in params_oar]
        assert ("query", "shared_q", True) in names_oar
        assert [p["name"] for p in params_oar].count("shared_q") == 1
        # Order preserved: shared_q came FIRST in dup-opt-after-req!
        assert params_oar[0]["name"] == "shared_q"
        assert params_oar[0]["required"] is True

        # Verify Leaf route /health has NO 422 response & NO parameters & NO security
        op_health = schema["paths"]["/health"]["get"]
        assert "parameters" not in op_health
        assert "security" not in op_health
        assert "422" not in op_health["responses"]

        # Verify Header convert_underscores + Query(BaseModel) + PlainTextResponse
        op_filter = schema["paths"]["/filter"]["get"]
        filter_param_names = {(p["in"], p["name"]) for p in op_filter["parameters"]}
        assert ("query", "q") in filter_param_names
        assert ("query", "page") in filter_param_names
        assert ("header", "x-trace-id") in filter_param_names
        assert "text/plain" in op_filter["responses"]["200"]["content"]

        # Verify aliased schemas are NOT mutated/shared across distinct fields with different titles
        op_r0 = schema["paths"]["/v1/r0/{item_id}"]["get"]
        op_r1 = schema["paths"]["/v1/r1/{item_id}"]["get"]
        assert op_r0["parameters"] == op_r1["parameters"]
        # Mutating returned schema of r0 does NOT mutate r1!
        op_r0["parameters"][0]["schema"]["title"] = "MUTATED"
        assert op_r1["parameters"][0]["schema"]["title"] != "MUTATED"

        # Verify webhooks, callbacks, 404, 422, openapi_extra, ValidationError
        assert "user-created" in schema["webhooks"]
        assert "callbacks" in op_r0
        assert "404" in op_r0["responses"]
        assert "422" in op_r0["responses"]
        assert schema["paths"]["/items/{item_id}"]["post"]["x-custom"] == {
            "nested": [1, 2]
        }
        assert "ValidationError" in schema["components"]["schemas"]
        assert "HTTPValidationError" in schema["components"]["schemas"]

    # Deterministic repeat call produces identical SHA-256
    app_a = _build_complex_openapi_app(separate_io=True)
    app_b = _build_complex_openapi_app(separate_io=True)
    assert _canonical_sha256(app_a.openapi()) == _canonical_sha256(app_b.openapi())


def test_pr74_openapi_monkeypatch_observability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = _build_complex_openapi_app(separate_io=True)

    # 1. Monkeypatching _get_param_model in openapi.utils is observed
    pm_hits = 0

    def spy_pm(field: Any) -> Any:
        nonlocal pm_hits
        pm_hits += 1
        return _orig_get_param_model(field)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_param_model", spy_pm)
        app.openapi_schema = None
        _ = app.openapi()
    assert pm_hits > 0

    # 2. Monkeypatching _get_cache_key in openapi.utils is observed
    ck_hits = 0

    def spy_ck(*, dependant: Any, uses_scopes_cache: Any = None) -> Any:
        nonlocal ck_hits
        ck_hits += 1
        return _orig_get_cache_key(
            dependant=dependant, uses_scopes_cache=uses_scopes_cache
        )

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_cache_key", spy_ck)
        app.openapi_schema = None
        _ = app.openapi()
    assert ck_hits > 0

    # 3. Monkeypatching _is_security_scheme in openapi.utils is observed
    ss_hits = 0

    def spy_ss(*, dependant: Any) -> bool:
        nonlocal ss_hits
        ss_hits += 1
        return _orig_is_security_scheme(dependant=dependant)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_is_security_scheme", spy_ss)
        app.openapi_schema = None
        _ = app.openapi()
    assert ss_hits > 0

    # 4. Monkeypatching _get_computed_scope, _uses_scopes, _get_oauth_scopes,
    #    get_cached_model_fields, _get_first_param_alias, and get_flat_models_from_field
    cs_hits = 0

    def spy_cs(*, dependant: Any) -> str | None:
        nonlocal cs_hits
        cs_hits += 1
        return _orig_get_computed_scope(dependant=dependant)

    with monkeypatch.context() as mp:
        mp.setattr(dep_models, "_get_computed_scope", spy_cs)
        app.openapi_schema = None
        _ = app.openapi()
    assert cs_hits > 0

    us_hits = 0

    def spy_us(*, dependant: Any, cache: Any = None) -> bool:
        nonlocal us_hits
        us_hits += 1
        return _orig_uses_scopes(dependant=dependant, cache=cache)

    with monkeypatch.context() as mp:
        mp.setattr(dep_models, "_uses_scopes", spy_us)
        app.openapi_schema = None
        _ = app.openapi()
    assert us_hits > 0

    os_hits = 0

    def spy_os(*, dependant: Any) -> list[str]:
        nonlocal os_hits
        os_hits += 1
        return _orig_get_oauth_scopes(dependant=dependant)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_oauth_scopes", spy_os)
        app.openapi_schema = None
        _ = app.openapi()
    assert os_hits > 0

    cmf_hits = 0

    def spy_cmf(model: type[BaseModel]) -> list[ModelField]:
        nonlocal cmf_hits
        cmf_hits += 1
        return _orig_get_cached_model_fields(model)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "get_cached_model_fields", spy_cmf)
        app.openapi_schema = None
        _ = app.openapi()
    assert cmf_hits > 0

    fpa_hits = 0

    def spy_fpa(
        field: ModelField, *, convert_underscores: bool = False
    ) -> tuple[str, str]:
        nonlocal fpa_hits
        fpa_hits += 1
        return _orig_get_first_param_alias(
            field, convert_underscores=convert_underscores
        )

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_first_param_alias", spy_fpa)
        app.openapi_schema = None
        _ = app.openapi()
    assert fpa_hits > 0

    gfm_hits = 0

    def spy_gfm(field: ModelField, known_models: Any) -> Any:
        nonlocal gfm_hits
        gfm_hits += 1
        return _orig_get_flat_models_from_field(field, known_models=known_models)

    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "get_flat_models_from_field", spy_gfm)
        app.openapi_schema = None
        _ = app.openapi()
    assert gfm_hits > 0

    # 5. Legacy 1-arg monkeypatch of _get_openapi_dependency_data(dependant) remains compatible
    orig_dep_data = openapi_utils._get_openapi_dependency_data
    dd_hits = 0

    def spy_dep_data_one_arg(dependant: Any) -> Any:
        nonlocal dd_hits
        dd_hits += 1
        return orig_dep_data(dependant)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_openapi_dependency_data", spy_dep_data_one_arg)
        app.openapi_schema = None
        _ = app.openapi()
    assert dd_hits > 0


class _ColorEnum(StrEnum):
    RED = "red"
    BLUE = "blue"


def test_pr74_json_model_does_not_poison_query_model_and_enum_models() -> None:
    """Json[BaseModel] in Query must NOT poison non-model annotation cache for a later Query(BaseModel)."""
    app = FastAPI(title="PR74 Json Coexistence")

    @app.get("/json-first")
    async def json_first(
        raw_flt: Annotated[Json[_FilterQuery], Query()],
        color: _ColorEnum | None = None,
    ) -> dict[str, Any]:
        return {"raw": raw_flt, "color": color}

    @app.get("/model-second")
    async def model_second(
        flt: Annotated[_FilterQuery, Query()],
        color: _ColorEnum = _ColorEnum.RED,
    ) -> dict[str, Any]:
        return {"q": flt.q, "page": flt.page, "color": color}

    schema = app.openapi()
    # Route 1 has raw_flt as a single JSON-encoded query param (not expanded)
    p1 = {p["name"]: p for p in schema["paths"]["/json-first"]["get"]["parameters"]}
    assert "raw_flt" in p1
    assert "q" not in p1
    assert "color" in p1

    # Route 2 MUST expand _FilterQuery into separate query params `q` and `page`
    p2 = {p["name"]: p for p in schema["paths"]["/model-second"]["get"]["parameters"]}
    assert "q" in p2
    assert "page" in p2
    assert "flt" not in p2
    assert "_ColorEnum" in schema["components"]["schemas"]


def test_pr74_get_definitions_copy_isolation_across_flat_anyof_and_deep_schemas() -> (
    None
):
    """Aliased ModelFields in get_definitions must get independent mutable copies across all 3 copy tiers."""
    flat_1 = ModelField(field_info=QueryParam(annotation=int), name="a1")
    flat_2 = ModelField(field_info=QueryParam(annotation=int), name="a2")
    opt_1 = ModelField(
        field_info=QueryParam(annotation=str | None, default=None), name="o1"
    )
    opt_2 = ModelField(
        field_info=QueryParam(annotation=str | None, default=None), name="o2"
    )
    deep_1 = ModelField(
        field_info=QueryParam(annotation=dict[str, list[dict[str, int]]]), name="d1"
    )
    deep_2 = ModelField(
        field_info=QueryParam(annotation=dict[str, list[dict[str, int]]]), name="d2"
    )

    fields = [flat_1, flat_2, opt_1, opt_2, deep_1, deep_2, opt_1, flat_2]
    field_mapping, _ = get_definitions(
        fields=fields,
        model_name_map={},
        separate_input_output_schemas=True,
    )

    # Tier 0 (flat dict)
    sf1 = field_mapping[(flat_1, "validation")]
    sf2 = field_mapping[(flat_2, "validation")]
    assert sf1 is not sf2
    assert sf1 == sf2
    sf1["title"] = "MUTATED_FLAT"
    assert sf2.get("title") != "MUTATED_FLAT"

    # Tier 1 (anyOf list of flat dicts)
    so1 = field_mapping[(opt_1, "validation")]
    so2 = field_mapping[(opt_2, "validation")]
    assert so1 is not so2
    assert so1["anyOf"] is not so2["anyOf"]
    assert so1["anyOf"][0] is not so2["anyOf"][0]
    so1["anyOf"][0]["type"] = "MUTATED_ANYOF"
    assert so2["anyOf"][0]["type"] != "MUTATED_ANYOF"

    # Tier 2 (deep nested dict/list)
    sd1 = field_mapping[(deep_1, "validation")]
    sd2 = field_mapping[(deep_2, "validation")]
    assert sd1 is not sd2
    sd1["additionalProperties"]["items"]["additionalProperties"]["type"] = (
        "MUTATED_DEEP"
    )
    assert (
        sd2["additionalProperties"]["items"]["additionalProperties"]["type"]
        != "MUTATED_DEEP"
    )


def test_pr74_cprofile_hot_loop_call_locks_and_dynamic_app_gc() -> None:
    """Lock structural O(1)/zero-recursion call reductions and prove 0/20 surviving dynamic apps."""
    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token", scopes={"read": "Read", "write": "Write"}
    )

    def get_db() -> Any:
        yield "db"

    async def get_user(
        security_scopes: SecurityScopes,
        token: Annotated[str, Depends(oauth2)],
        x_tenant: Annotated[str | None, Header()] = None,
        db: Any = Depends(get_db),
    ) -> str:
        return f"{token}:{x_tenant}:{db}"

    def require_read(
        user: Annotated[str, Security(get_user, scopes=["read"])],
    ) -> str:
        return user

    def _build_60_route_app() -> FastAPI:
        app = FastAPI(title="PR74 Lock 60")
        router = APIRouter(
            prefix="/api",
            dependencies=[Depends(require_read)],
            responses={404: {"model": _ErrOut}},
        )
        for i in range(60):

            def _make(idx: int) -> Any:
                async def ep(
                    item_id: int,
                    q: Annotated[str | None, Query(max_length=50)] = None,
                    x_trace: Annotated[str | None, Header()] = None,
                    user: str = Depends(require_read),
                ) -> _User:
                    raise NotImplementedError

                ep.__name__ = f"item_ep_{idx}"
                return ep

            router.get(f"/r{i}/{{item_id}}")(_make(i))
        app.include_router(router)
        return app

    app = _build_60_route_app()
    pr = cProfile.Profile()
    pr.enable()
    schema = app.openapi()
    pr.disable()
    assert len(schema["paths"]) == 60

    counts: dict[str, int] = {}
    st: Any = pstats.Stats(pr)
    for (_filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in st.stats.items():
        counts[funcname] = counts.get(funcname, 0) + nc

    # Hot-loop structural invariants on 60 routes with shared deps & optional scalar params:
    assert counts.get("_copy_json_schema", 0) == 0
    assert counts.get("_copy_json_schema_value", 0) == 0
    assert counts.get("_get_param_model", 0) == 0
    assert counts.get("_get_first_param_alias", 0) == 0
    assert counts.get("_uses_scopes", 0) == 0
    assert counts.get("_get_cache_key", 0) == 0
    assert counts.get("deep_dict_update", 0) == 0
    assert counts.get("get_flat_models_from_field", 0) == 0
    # Cached O(unique deps) instead of O(routes * deps)
    assert counts.get("_is_security_scheme", 0) <= 10
    assert counts.get("_get_computed_scope", 0) <= 10

    # Dynamic App GC lock: 20 fresh apps generating OpenAPI -> 0 surviving
    refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        a = _build_60_route_app()
        _ = a.openapi()
        refs.append(weakref.ref(a))
        del a
    gc.collect()
    gc.collect()
    surviving = sum(1 for r in refs if r() is not None)
    assert surviving == 0
