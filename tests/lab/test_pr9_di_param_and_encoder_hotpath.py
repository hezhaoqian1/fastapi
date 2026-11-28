"""Regression & semantic lock suite for PR #9 (DI, param model, encoder & routing hot paths).

Locks invariants across:
1. Zero-input leaf sub-dependencies: sync, async, sync/async yield (request & function scope),
   `use_cache=True/False`, `dependency_overrides`, `max_concurrency`, `Security` scopes,
   and post-init mutation guard on `_DependantRuntimeCache.has_no_inputs`.
2. `Query()` / `Header()` / `Cookie()` Pydantic models (`_ParamModelPlan`):
   `extra="forbid"`, `extra="allow"`, `extra="ignore"` with and without
   `@model_validator(mode="before")` / `BeforeValidator` / `AliasPath` / custom `__init__`,
   `model_rebuild(force=True)` & in-place `model_config` invalidation,
   `Header(convert_underscores=True/False)` + `loc_by_alias=True/False`,
   `AliasChoices` multi-alias selection (including `Json[list[int]]` empty first choice),
   and nullable `ParamModel | None = None` (`own_names` intersection).
3. `jsonable_encoder` exact leaf encoder fast path: all exact leaf types inside nested
   dicts/lists and direct calls, live `ENCODERS_BY_TYPE` monkeypatching & deletion,
   `custom_encoder` precedence, and `datetime`/`Decimal`/`bytes` subclasses (including
   `@dataclass` and `Enum` subclasses) falling through cleanly.
4. Mutated `route.responses[409]["model"]` rebuilding response field on `APIRoute` inclusion.
"""

import dataclasses
import datetime
import ipaddress
import re
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from enum import Enum
from types import MappingProxyType
from typing import Annotated, Any
from uuid import UUID

import anyio
import httpx
import pytest
from anyio.lowlevel import checkpoint
from fastapi import (
    APIRouter,
    Cookie,
    Depends,
    FastAPI,
    Header,
    Query,
    Response,
    Security,
    WebSocket,
)
from fastapi.dependencies.utils import (
    _get_multidict_value,
    _get_param_field_meta,
    _request_param_model_to_args,
)
from fastapi.encoders import ENCODERS_BY_TYPE, jsonable_encoder
from fastapi.routing import APIRoute, _EffectiveRouteContext, _IncludedRouter
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import (
    AliasChoices,
    AliasGenerator,
    AliasPath,
    AnyUrl,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    Json,
    RootModel,
    SecretBytes,
    SecretStr,
    model_validator,
)
from pydantic_core import CoreSchema, Url, core_schema
from starlette.datastructures import QueryParams

# ---------------------------------------------------------------------------
# 1. Zero-Input Leaf Sub-Dependencies (solve_dependencies hot path)
# ---------------------------------------------------------------------------


def test_zero_input_leaf_deps_sync_async_yield_caching_and_mutation_guard() -> None:
    app = FastAPI()
    events: list[str] = []
    sync_counter = 0
    async_counter = 0

    def sync_leaf() -> int:
        nonlocal sync_counter
        sync_counter += 1
        return sync_counter

    async def async_leaf() -> int:
        nonlocal async_counter
        async_counter += 1
        return async_counter

    def sync_yield_req() -> Iterator[str]:
        events.append("sync_req:enter")
        try:
            yield "sync-req"
        finally:
            events.append("sync_req:exit")

    def sync_yield_fn() -> Iterator[str]:
        events.append("sync_fn:enter")
        try:
            yield "sync-fn"
        finally:
            events.append("sync_fn:exit")

    async def async_yield_req() -> AsyncIterator[str]:
        events.append("async_req:enter")
        try:
            yield "async-req"
        finally:
            events.append("async_req:exit")

    async def async_yield_fn() -> AsyncIterator[str]:
        events.append("async_fn:enter")
        try:
            yield "async-fn"
        finally:
            events.append("async_fn:exit")

    def non_leaf_dep(q: int = 1) -> int:
        return q * 10

    @app.get("/leaves")
    async def endpoint_leaves(
        s1: Annotated[int, Depends(sync_leaf)],
        s2: Annotated[int, Depends(sync_leaf)],
        s_uncached: Annotated[int, Depends(sync_leaf, use_cache=False)],
        a1: Annotated[int, Depends(async_leaf)],
        a2: Annotated[int, Depends(async_leaf)],
        a_uncached: Annotated[int, Depends(async_leaf, use_cache=False)],
        syr: Annotated[str, Depends(sync_yield_req, scope="request")],
        syf: Annotated[str, Depends(sync_yield_fn, scope="function")],
        ayr: Annotated[str, Depends(async_yield_req, scope="request")],
        ayf: Annotated[str, Depends(async_yield_fn, scope="function")],
        nl: Annotated[int, Depends(non_leaf_dep)],
    ) -> dict[str, Any]:
        events.append("endpoint")
        return {
            "s1": s1,
            "s2": s2,
            "s_uncached": s_uncached,
            "a1": a1,
            "a2": a2,
            "a_uncached": a_uncached,
            "syr": syr,
            "syf": syf,
            "ayr": ayr,
            "ayf": ayf,
            "nl": nl,
        }

    client = TestClient(app)

    r1 = client.get("/leaves?q=3")
    assert r1.status_code == 200
    assert r1.json() == {
        "s1": 1,
        "s2": 1,
        "s_uncached": 2,
        "a1": 1,
        "a2": 1,
        "a_uncached": 2,
        "syr": "sync-req",
        "syf": "sync-fn",
        "ayr": "async-req",
        "ayf": "async-fn",
        "nl": 30,
    }
    # Function-scoped yield deps exit before request-scoped yield deps
    assert events == [
        "sync_req:enter",
        "sync_fn:enter",
        "async_req:enter",
        "async_fn:enter",
        "endpoint",
        "async_fn:exit",
        "sync_fn:exit",
        "async_req:exit",
        "sync_req:exit",
    ]

    route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/leaves"
    )
    by_name = {dep.name: dep for dep in route.dependant.dependencies}
    for leaf_name in ("s1", "a1", "syr", "syf", "ayr", "ayf"):
        leaf_rt = by_name[leaf_name]._runtime_cache
        assert leaf_rt is not None
        assert leaf_rt.has_no_inputs is True
    non_leaf_rt = by_name["nl"]._runtime_cache
    assert non_leaf_rt is not None
    assert non_leaf_rt.has_no_inputs is False

    # Second request uses cached runtime metadata cleanly
    events.clear()
    r2 = client.get("/leaves?q=4")
    assert r2.status_code == 200
    assert r2.json()["s1"] == 3
    assert r2.json()["s2"] == 3
    assert r2.json()["s_uncached"] == 4
    assert r2.json()["nl"] == 40
    assert events[-2:] == ["async_req:exit", "sync_req:exit"]

    # Defensive mutation guard: mutating query_params on a cached zero-input leaf
    # forces input solving instead of skipping.
    def guarded_leaf(**kwargs: Any) -> dict[str, Any]:
        return kwargs

    @app.get("/guarded")
    def endpoint_guarded(
        val: Annotated[dict[str, Any], Depends(guarded_leaf)],
    ) -> dict[str, Any]:
        return val

    # Note: guarded_leaf has **kwargs (which FastAPI treats as a query param),
    # so construct a true zero-input leaf and attach a synthetic query param field
    # from non_leaf_dep after warming.
    seen_guard_val: list[int] = []

    def true_leaf(x: int = 0) -> int:
        seen_guard_val.append(x)
        return x

    def pure_zero() -> int:
        return 7

    @app.get("/mut-guard")
    def endpoint_mut_guard(
        v: Annotated[int, Depends(pure_zero)],
    ) -> dict[str, int]:
        return {"v": v}

    @app.get("/donor")
    def endpoint_donor(x: int) -> dict[str, int]:
        return {"x": x}

    assert client.get("/mut-guard").json() == {"v": 7}
    mut_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/mut-guard"
    )
    donor_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/donor"
    )
    sub_dep = mut_route.dependant.dependencies[0]
    assert sub_dep._runtime_cache is not None
    assert sub_dep._runtime_cache.has_no_inputs is True

    # Attach a required query param AFTER _runtime_cache was populated
    sub_dep.query_params.append(donor_route.dependant.query_params[0])
    # Missing required query param `x` MUST now produce 422 (fast path bypassed)
    assert client.get("/mut-guard").status_code == 422
    # Clean up unused helper references
    assert true_leaf(1) == 1
    assert seen_guard_val == [1]


def test_zero_input_leaf_dependency_overrides_never_skipped() -> None:
    app = FastAPI()

    def zero_leaf() -> str:
        return "original"

    @app.get("/ovr")
    def endpoint_ovr(val: Annotated[str, Depends(zero_leaf)]) -> dict[str, str]:
        return {"val": val}

    client = TestClient(app)

    # Warm to populate _runtime_cache with has_no_inputs=True
    r_orig = client.get("/ovr")
    assert r_orig.status_code == 200
    assert r_orig.json() == {"val": "original"}

    route = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/ovr")
    sub_rt = route.dependant.dependencies[0]._runtime_cache
    assert sub_rt is not None
    assert sub_rt.has_no_inputs is True

    # Override with a callable that requires a query param and mutates Response
    def override_with_inputs(token: str, response: Response) -> str:
        response.headers["X-Overridden"] = token
        response.status_code = 202
        return f"ovr:{token}"

    app.dependency_overrides[zero_leaf] = override_with_inputs
    try:
        # Missing required query param must fail validation with 422
        assert client.get("/ovr").status_code == 422
        r_ovr = client.get("/ovr?token=abc")
        assert r_ovr.status_code == 202
        assert r_ovr.json() == {"val": "ovr:abc"}
        assert r_ovr.headers["x-overridden"] == "abc"
    finally:
        app.dependency_overrides.clear()

    r_restored = client.get("/ovr")
    assert r_restored.status_code == 200
    assert r_restored.json() == {"val": "original"}
    assert "x-overridden" not in r_restored.headers


def test_zero_input_leaf_max_concurrency_and_security_scopes() -> None:
    app = FastAPI()

    active_async = 0
    max_seen_async = 0
    first_entered = anyio.Event()
    release_first = anyio.Event()
    call_idx = 0

    async def limited_async_leaf() -> int:
        nonlocal active_async, max_seen_async, call_idx
        active_async += 1
        max_seen_async = max(max_seen_async, active_async)
        call_idx += 1
        my_id = call_idx
        try:
            if my_id == 1:
                first_entered.set()
                await release_first.wait()
            return my_id
        finally:
            active_async -= 1

    active_yield = 0
    max_seen_yield = 0
    yield_entered = anyio.Event()
    yield_release = anyio.Event()
    yield_idx = 0

    async def limited_yield_leaf() -> AsyncIterator[int]:
        nonlocal active_yield, max_seen_yield, yield_idx
        active_yield += 1
        max_seen_yield = max(max_seen_yield, active_yield)
        yield_idx += 1
        my_id = yield_idx
        try:
            if my_id == 1:
                yield_entered.set()
                await yield_release.wait()
            yield my_id
        finally:
            active_yield -= 1

    sec_leaf_calls = 0

    def scoped_zero_leaf() -> int:
        nonlocal sec_leaf_calls
        sec_leaf_calls += 1
        return sec_leaf_calls

    def scoped_reader(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    @app.get("/limit-async")
    async def ep_limit_async(
        v: Annotated[int, Depends(limited_async_leaf, max_concurrency=1)],
    ) -> dict[str, int]:
        return {"v": v}

    @app.get("/limit-yield")
    async def ep_limit_yield(
        v: Annotated[int, Depends(limited_yield_leaf, max_concurrency=1)],
    ) -> dict[str, int]:
        return {"v": v}

    @app.get("/sec-leaves")
    def ep_sec_leaves(
        r1: Annotated[int, Security(scoped_zero_leaf, scopes=["read"])],
        r2: Annotated[int, Security(scoped_zero_leaf, scopes=["read"])],
        w1: Annotated[int, Security(scoped_zero_leaf, scopes=["write"])],
        sr: Annotated[list[str], Security(scoped_reader, scopes=["admin", "read"])],
    ) -> dict[str, Any]:
        return {"r1": r1, "r2": r2, "w1": w1, "sr": sr}

    # Test Security scopes on zero-input leaf + non-leaf SecurityScopes
    client = TestClient(app)
    r_sec = client.get("/sec-leaves")
    assert r_sec.status_code == 200
    assert r_sec.json() == {
        "r1": 1,
        "r2": 1,
        "w1": 2,
        "sr": ["admin", "read"],
    }
    sec_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/sec-leaves"
    )
    sec_by_name = {dep.name: dep for dep in sec_route.dependant.dependencies}
    assert sec_by_name["r1"]._runtime_cache is not None
    assert sec_by_name["r1"]._runtime_cache.has_no_inputs is True
    assert sec_by_name["sr"]._runtime_cache is not None
    assert sec_by_name["sr"]._runtime_cache.has_no_inputs is False

    # Deterministic concurrency enforcement without sleeps
    async def _run_concurrency() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as ac:
            async_results: list[int] = []

            async def _req_async() -> None:
                resp = await ac.get("/limit-async")
                assert resp.status_code == 200
                async_results.append(resp.json()["v"])

            async def _coordinator_async() -> None:
                await first_entered.wait()
                # Yield once so the second request reaches the semaphore cleanly
                await checkpoint()
                assert active_async == 1
                release_first.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(_req_async)
                tg.start_soon(_req_async)
                tg.start_soon(_coordinator_async)

            assert sorted(async_results) == [1, 2]
            assert max_seen_async == 1

            yield_results: list[int] = []

            async def _req_yield() -> None:
                resp = await ac.get("/limit-yield")
                assert resp.status_code == 200
                yield_results.append(resp.json()["v"])

            async def _coordinator_yield() -> None:
                await yield_entered.wait()
                await checkpoint()
                assert active_yield == 1
                yield_release.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(_req_yield)
                tg.start_soon(_req_yield)
                tg.start_soon(_coordinator_yield)

            assert sorted(yield_results) == [1, 2]
            assert max_seen_yield == 1

    anyio.run(_run_concurrency, backend="asyncio")


# ---------------------------------------------------------------------------
# 2. Query / Header / Cookie Pydantic Model Plan (_ParamModelPlan)
# ---------------------------------------------------------------------------


def test_param_model_extra_policies_validators_and_edge_cases() -> None:
    class PlainIgnoreModel(BaseModel):
        a: int = 1
        b: str = "x"

    class ForbidModel(BaseModel):
        model_config = ConfigDict(extra="forbid")
        a: int = 1

    class AllowModel(BaseModel):
        model_config = ConfigDict(extra="allow")
        a: int = 1

    class BeforeModelValidatorModel(BaseModel):
        model_config = ConfigDict(extra="ignore")
        a: int = 1
        seen_extra: str = "none"

        @model_validator(mode="before")
        @classmethod
        def capture_extra(cls, data: Any) -> Any:
            if isinstance(data, dict) and "secret_extra" in data:
                data = {**data, "seen_extra": str(data["secret_extra"])}
            return data

    class InheritedValidatorChild(BeforeModelValidatorModel):
        b: str = "child"

    def before_param_validator(data: Any) -> Any:
        if isinstance(data, dict) and "injected" in data:
            return {**data, "b": f"from-extra:{data['injected']}"}
        return data

    class AliasPathModel(BaseModel):
        x: str = Field(validation_alias=AliasPath("nested", 0))

    class JsonAliasChoicesModel(BaseModel):
        items: Json[list[int]] = Field(validation_alias=AliasChoices("first", "second"))

    class CustomInitModel(BaseModel):
        a: int = 1

        def __init__(self, **data: Any) -> None:
            if "override_a" in data:
                data["a"] = int(data["override_a"])
            super().__init__(**data)

    app = FastAPI()

    @app.get("/q-ignore")
    def ep_q_ignore(p: Annotated[PlainIgnoreModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-forbid")
    def ep_q_forbid(p: Annotated[ForbidModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/h-forbid")
    def ep_h_forbid(p: Annotated[ForbidModel, Header()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/c-forbid")
    def ep_c_forbid(p: Annotated[ForbidModel, Cookie()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-allow")
    def ep_q_allow(p: Annotated[AllowModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/h-allow")
    def ep_h_allow(p: Annotated[AllowModel, Header()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/c-allow")
    def ep_c_allow(p: Annotated[AllowModel, Cookie()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-mv")
    def ep_q_mv(p: Annotated[BeforeModelValidatorModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-mv-child")
    def ep_q_mv_child(p: Annotated[InheritedValidatorChild, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-bv")
    def ep_q_bv(
        p: Annotated[
            PlainIgnoreModel, BeforeValidator(before_param_validator), Query()
        ],
    ) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-alias-path")
    def ep_q_alias_path(p: Annotated[AliasPathModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-json-ac")
    def ep_q_json_ac(p: Annotated[JsonAliasChoicesModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/q-custom-init")
    def ep_q_custom_init(p: Annotated[CustomInitModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    client = TestClient(app)

    # Plain ignore skips extras cleanly (and backfills error["input"] on missing-field 422)
    r_ign = client.get("/q-ignore?a=5&unknown=999")
    assert r_ign.status_code == 200
    assert r_ign.json() == {"a": 5, "b": "x"}
    q_ignore_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/q-ignore"
    )
    q_ignore_meta = _get_param_field_meta(q_ignore_route.dependant.query_params[0])
    assert q_ignore_meta.param_model_plan is not None
    assert q_ignore_meta.param_model_plan.skip_extras is True

    # Missing required field on skip_extras=True model MUST still report full input dict
    class RequiredIgnoreModel(BaseModel):
        req_key: str

    @app.get("/q-ignore-req")
    def ep_q_ignore_req(p: Annotated[RequiredIgnoreModel, Query()]) -> dict[str, str]:
        return {"req_key": p.req_key}

    r_ign_missing = client.get("/q-ignore-req?other_key=abc")
    assert r_ign_missing.status_code == 422
    assert r_ign_missing.json()["detail"][0]["type"] == "missing"
    assert r_ign_missing.json()["detail"][0]["input"] == {"other_key": "abc"}

    # extra="forbid" across Query, Header, Cookie
    assert client.get("/q-forbid?a=2").json() == {"a": 2}
    r_qf = client.get("/q-forbid?a=2&nope=1")
    assert r_qf.status_code == 422
    assert r_qf.json()["detail"][0]["type"] == "extra_forbidden"

    r_hf = client.get("/h-forbid", headers={"a": "2", "x-unexpected": "1"})
    assert r_hf.status_code == 422
    assert any(err["type"] == "extra_forbidden" for err in r_hf.json()["detail"])

    r_cf_ok = TestClient(app, cookies={"a": "3"}).get("/c-forbid")
    assert r_cf_ok.status_code == 200
    assert r_cf_ok.json() == {"a": 3}
    r_cf_bad = TestClient(app, cookies={"a": "3", "bad_cookie": "yes"}).get("/c-forbid")
    assert r_cf_bad.status_code == 422
    assert r_cf_bad.json()["detail"][0]["type"] == "extra_forbidden"

    # extra="allow" across Query, Header, Cookie
    r_qa = client.get("/q-allow?a=2&extra_q=hello")
    assert r_qa.status_code == 200
    assert r_qa.json() == {"a": 2, "extra_q": "hello"}

    r_ha = client.get("/h-allow", headers={"a": "2", "x-extra-h": "world"})
    assert r_ha.status_code == 200
    assert r_ha.json()["a"] == 2
    assert r_ha.json()["x-extra-h"] == "world"

    r_ca = TestClient(app, cookies={"a": "4", "extra_c": "cookie-val"}).get("/c-allow")
    assert r_ca.status_code == 200
    assert r_ca.json() == {"a": 4, "extra_c": "cookie-val"}

    # extra="ignore" + @model_validator(mode="before") (direct & inherited)
    r_mv = client.get("/q-mv?a=7&secret_extra=caught")
    assert r_mv.status_code == 200
    assert r_mv.json() == {"a": 7, "seen_extra": "caught"}

    r_mv_child = client.get("/q-mv-child?a=8&secret_extra=inherited")
    assert r_mv_child.status_code == 200
    assert r_mv_child.json() == {"a": 8, "seen_extra": "inherited", "b": "child"}

    # Annotated[ParamModel, BeforeValidator(...), Query()] sees extra keys
    r_bv = client.get("/q-bv?a=9&injected=magic")
    assert r_bv.status_code == 200
    assert r_bv.json() == {"a": 9, "b": "from-extra:magic"}

    # AliasPath, Json[list[int]] with AliasChoices, and custom __init__
    r_ap = client.get("/q-alias-path?nested=first&nested=second")
    assert r_ap.status_code == 200
    assert r_ap.json() == {"x": "first"}

    r_jac = client.get("/q-json-ac?first=&second=[10,20]")
    assert r_jac.status_code == 200
    assert r_jac.json() == {"items": [10, 20]}

    r_ci = client.get("/q-custom-init?override_a=77")
    assert r_ci.status_code == 200
    assert r_ci.json() == {"a": 77}


def test_param_model_rebuild_and_config_mutation_invalidate_plan() -> None:
    class RebuildableParams(BaseModel):
        model_config = ConfigDict(extra="ignore")
        limit: int = 10

    app = FastAPI()

    @app.get("/rebuild")
    def ep_rebuild(p: Annotated[RebuildableParams, Query()]) -> dict[str, int]:
        return {"limit": p.limit}

    client = TestClient(app)
    assert client.get("/rebuild?limit=5&extra=ignored").json() == {"limit": 5}

    route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/rebuild"
    )
    field = route.dependant.query_params[0]
    meta = _get_param_field_meta(field)
    plan_v1 = meta.param_model_plan
    assert plan_v1 is not None
    assert plan_v1.skip_extras is True
    assert plan_v1.core_schema is RebuildableParams.__pydantic_core_schema__

    # Subsequent request reuses exact cached plan
    assert client.get("/rebuild?limit=6").json() == {"limit": 6}
    assert meta.param_model_plan is plan_v1

    # model_rebuild(force=True) changes __pydantic_core_schema__ -> invalidates plan
    RebuildableParams.model_rebuild(force=True)
    assert client.get("/rebuild?limit=7").json() == {"limit": 7}
    plan_v2 = meta.param_model_plan
    assert plan_v2 is not None
    assert plan_v2 is not plan_v1
    assert plan_v2.core_schema is RebuildableParams.__pydantic_core_schema__
    assert plan_v2.skip_extras is True

    # In-place model_config mutation ALSO invalidates plan cleanly
    RebuildableParams.model_config["extra"] = "forbid"
    assert client.get("/rebuild?limit=8").json() == {"limit": 8}
    plan_v3 = meta.param_model_plan
    assert plan_v3 is not None
    assert plan_v3 is not plan_v2
    assert plan_v3.skip_extras is False
    assert plan_v3.extra_in_allow_forbid is True


def test_param_model_header_convert_underscores_loc_by_alias_and_alias_choices() -> (
    None
):
    class HeaderLocByAliasTrue(BaseModel):
        model_config = ConfigDict(loc_by_alias=True)
        x_trace_id: int

    class HeaderLocByAliasFalse(BaseModel):
        model_config = ConfigDict(loc_by_alias=False)
        x_trace_id: int

    class MultiAliasQueryModel(BaseModel):
        model_config = ConfigDict(extra="forbid")
        token: str = Field(validation_alias=AliasChoices("tok", "access_token"))
        count: int = 1

    class MultiAliasHeaderModel(BaseModel):
        x_api_key: str = Field(validation_alias=AliasChoices("X-Api-Key", "X-Alt-Key"))
        x_client_id: int

    class MultiAliasCookieModel(BaseModel):
        session: str = Field(validation_alias=AliasChoices("sid", "session_id"))

    app = FastAPI()

    @app.get("/h-conv-alias-true")
    def ep_h1(
        h: Annotated[HeaderLocByAliasTrue, Header(convert_underscores=True)],
    ) -> dict[str, int]:
        return {"id": h.x_trace_id}

    @app.get("/h-conv-alias-false")
    def ep_h2(
        h: Annotated[HeaderLocByAliasFalse, Header(convert_underscores=True)],
    ) -> dict[str, int]:
        return {"id": h.x_trace_id}

    @app.get("/h-noconv")
    def ep_h3(
        h: Annotated[HeaderLocByAliasTrue, Header(convert_underscores=False)],
    ) -> dict[str, int]:
        return {"id": h.x_trace_id}

    @app.get("/q-ac")
    def ep_q_ac(p: Annotated[MultiAliasQueryModel, Query()]) -> dict[str, Any]:
        return {"token": p.token, "count": p.count}

    @app.get("/h-ac")
    def ep_h_ac(
        h: Annotated[MultiAliasHeaderModel, Header(convert_underscores=True)],
    ) -> dict[str, Any]:
        return {"key": h.x_api_key, "cid": h.x_client_id}

    @app.get("/c-ac")
    def ep_c_ac(c: Annotated[MultiAliasCookieModel, Cookie()]) -> dict[str, str]:
        return {"session": c.session}

    client = TestClient(app)

    # convert_underscores=True + loc_by_alias=True remaps error loc to hyphenated header
    for _ in range(2):
        r_err_true = client.get("/h-conv-alias-true", headers={"X-Trace-Id": "bad"})
        assert r_err_true.status_code == 422
        assert r_err_true.json()["detail"][0]["loc"] == ["header", "x-trace-id"]

    # Unconverted underscore header is ignored when convert_underscores=True
    r_err_under = client.get("/h-conv-alias-true", headers={"x_trace_id": "42"})
    assert r_err_under.status_code == 422
    assert r_err_under.json()["detail"][0]["loc"] == ["header", "x-trace-id"]

    r_ok_true = client.get("/h-conv-alias-true", headers={"X-Trace-Id": "42"})
    assert r_ok_true.status_code == 200
    assert r_ok_true.json() == {"id": 42}

    # convert_underscores=True + loc_by_alias=False keeps field name in error loc
    r_err_false = client.get("/h-conv-alias-false", headers={"X-Trace-Id": "bad"})
    assert r_err_false.status_code == 422
    assert r_err_false.json()["detail"][0]["loc"] == ["header", "x_trace_id"]

    # convert_underscores=False requires underscore header and rejects hyphenated-only
    assert client.get("/h-noconv", headers={"X-Trace-Id": "42"}).status_code == 422
    r_ok_noconv = client.get("/h-noconv", headers={"x_trace_id": "42"})
    assert r_ok_noconv.status_code == 200
    assert r_ok_noconv.json() == {"id": 42}

    # AliasChoices across Query, Header, Cookie
    assert client.get("/q-ac?tok=abc&count=3").json() == {"token": "abc", "count": 3}
    assert client.get("/q-ac?access_token=def").json() == {"token": "def", "count": 1}
    r_q_both = client.get("/q-ac?tok=abc&access_token=def")
    assert r_q_both.status_code == 422
    assert r_q_both.json()["detail"][0]["type"] == "extra_forbidden"

    r_hac1 = client.get("/h-ac", headers={"X-Api-Key": "k1", "X-Client-Id": "9"})
    assert r_hac1.status_code == 200
    assert r_hac1.json() == {"key": "k1", "cid": 9}
    r_hac2 = client.get("/h-ac", headers={"X-Alt-Key": "k2", "X-Client-Id": "10"})
    assert r_hac2.status_code == 200
    assert r_hac2.json() == {"key": "k2", "cid": 10}
    r_hac_err = client.get("/h-ac", headers={"X-Alt-Key": "k2", "X-Client-Id": "bad"})
    assert r_hac_err.status_code == 422
    assert r_hac_err.json()["detail"][0]["loc"] == ["header", "x-client-id"]

    assert TestClient(app, cookies={"sid": "s1"}).get("/c-ac").json() == {
        "session": "s1"
    }
    assert TestClient(app, cookies={"session_id": "s2"}).get("/c-ac").json() == {
        "session": "s2"
    }


def test_param_model_nullable_own_names_intersection() -> None:
    class OptIgnore(BaseModel):
        q_item: str = "def"

    class OptForbid(BaseModel):
        model_config = ConfigDict(extra="forbid")
        q_item: str = "def"

    class OptAllow(BaseModel):
        model_config = ConfigDict(extra="allow")
        q_item: str = "def"

    app = FastAPI()

    @app.get("/opt-q-ignore")
    def ep_oq_ign(p: Annotated[OptIgnore | None, Query()] = None) -> Any:
        return p.model_dump() if p is not None else None

    @app.get("/opt-q-forbid")
    def ep_oq_forbid(p: Annotated[OptForbid | None, Query()] = None) -> Any:
        return p.model_dump() if p is not None else None

    @app.get("/opt-q-allow")
    def ep_oq_allow(p: Annotated[OptAllow | None, Query()] = None) -> Any:
        return p.model_dump() if p is not None else None

    @app.get("/opt-h-ignore")
    def ep_oh_ign(p: Annotated[OptIgnore | None, Header()] = None) -> Any:
        return p.model_dump() if p is not None else None

    @app.get("/opt-c-ignore")
    def ep_oc_ign(p: Annotated[OptIgnore | None, Cookie()] = None) -> Any:
        return p.model_dump() if p is not None else None

    client = TestClient(app)

    # Absent or only unrelated extras -> None for extra="ignore"
    assert client.get("/opt-q-ignore").json() is None
    assert client.get("/opt-q-ignore?unrelated=1").json() is None
    assert client.get("/opt-q-ignore?q_item=hi").json() == {"q_item": "hi"}

    # Absent -> None; unrelated extra -> 422 for extra="forbid"
    assert client.get("/opt-q-forbid").json() is None
    r_of = client.get("/opt-q-forbid?unrelated=1")
    assert r_of.status_code == 422
    assert r_of.json()["detail"][0]["type"] == "extra_forbidden"
    assert client.get("/opt-q-forbid?q_item=hi").json() == {"q_item": "hi"}

    # Absent -> None; unrelated extra -> instantiates model with extra for extra="allow"
    assert client.get("/opt-q-allow").json() is None
    assert client.get("/opt-q-allow?unrelated=1").json() == {
        "q_item": "def",
        "unrelated": "1",
    }

    # Nullable Header model uses lowercase converted header names in own_names
    assert client.get("/opt-h-ignore").json() is None
    assert client.get("/opt-h-ignore", headers={"X-Other": "1"}).json() is None
    assert client.get("/opt-h-ignore", headers={"Q-Item": "hdr"}).json() == {
        "q_item": "hdr"
    }

    # Nullable Cookie model
    assert client.get("/opt-c-ignore").json() is None
    assert TestClient(app, cookies={"other": "1"}).get("/opt-c-ignore").json() is None
    assert TestClient(app, cookies={"q_item": "ck"}).get("/opt-c-ignore").json() == {
        "q_item": "ck"
    }


# ---------------------------------------------------------------------------
# 3. jsonable_encoder Exact Leaf Fast Path
# ---------------------------------------------------------------------------


def test_jsonable_encoder_exact_leaf_types_direct_nested_dict_and_list() -> None:
    dt = datetime.datetime(2026, 7, 1, 12, 34, 56, tzinfo=datetime.UTC)
    d = datetime.date(2026, 7, 1)
    t = datetime.time(12, 34, 56)
    td = datetime.timedelta(seconds=90, milliseconds=500)
    dec_int = Decimal("42")
    dec_float = Decimal("12.75")
    uid = UUID("87654321-4321-8765-4321-876543218765")
    raw_bytes = b"hello-bytes"
    ipv4 = ipaddress.IPv4Address("10.0.0.1")
    ipv4_if = ipaddress.IPv4Interface("10.0.0.1/24")
    ipv4_net = ipaddress.IPv4Network("10.0.0.0/24")
    ipv6 = ipaddress.IPv6Address("2001:db8::2")
    ipv6_if = ipaddress.IPv6Interface("2001:db8::2/64")
    ipv6_net = ipaddress.IPv6Network("2001:db8::/64")
    pattern = re.compile(r"^foo-\d+$")
    sec_str = SecretStr("hidden-str")
    sec_bytes = SecretBytes(b"hidden-bytes")
    core_url = Url("https://fastapi.tiangolo.com/docs")
    any_url = AnyUrl("https://example.org/items")

    payload: dict[str, Any] = {
        "dt": dt,
        "d": d,
        "t": t,
        "td": td,
        "dec_int": dec_int,
        "dec_float": dec_float,
        "uid": uid,
        "bytes": raw_bytes,
        "ipv4": ipv4,
        "ipv4_if": ipv4_if,
        "ipv4_net": ipv4_net,
        "ipv6": ipv6,
        "ipv6_if": ipv6_if,
        "ipv6_net": ipv6_net,
        "pattern": pattern,
        "sec_str": sec_str,
        "sec_bytes": sec_bytes,
        "core_url": core_url,
        "any_url": any_url,
        "none_val": None,
        "nested_dict": {"dt": dt, "uid": uid, "dec": dec_float},
        "nested_list": [
            dt,
            d,
            t,
            td,
            dec_int,
            dec_float,
            uid,
            raw_bytes,
            ipv4,
            sec_str,
            core_url,
        ],
        "nested_tuple": (uid, dec_int, any_url),
    }

    expected_nested_list = [
        dt.isoformat(),
        "2026-07-01",
        "12:34:56",
        90.5,
        42,
        12.75,
        str(uid),
        "hello-bytes",
        "10.0.0.1",
        "**********",
        "https://fastapi.tiangolo.com/docs",
    ]

    # Direct encoding
    assert jsonable_encoder(dt) == dt.isoformat()
    assert jsonable_encoder(dec_int) == 42
    assert type(jsonable_encoder(dec_int)) is int
    assert jsonable_encoder(dec_float) == 12.75
    assert type(jsonable_encoder(dec_float)) is float
    assert jsonable_encoder(uid) == str(uid)
    assert jsonable_encoder(core_url) == "https://fastapi.tiangolo.com/docs"
    assert jsonable_encoder(any_url) == "https://example.org/items"

    # Full nested dict & list fast path (include=None, exclude=None, exclude_none=False)
    encoded = jsonable_encoder(payload)
    assert encoded["dt"] == dt.isoformat()
    assert encoded["d"] == "2026-07-01"
    assert encoded["t"] == "12:34:56"
    assert encoded["td"] == 90.5
    assert encoded["dec_int"] == 42
    assert type(encoded["dec_int"]) is int
    assert encoded["dec_float"] == 12.75
    assert type(encoded["dec_float"]) is float
    assert encoded["uid"] == str(uid)
    assert encoded["bytes"] == "hello-bytes"
    assert encoded["ipv4"] == "10.0.0.1"
    assert encoded["ipv4_if"] == "10.0.0.1/24"
    assert encoded["ipv4_net"] == "10.0.0.0/24"
    assert encoded["ipv6"] == "2001:db8::2"
    assert encoded["ipv6_if"] == "2001:db8::2/64"
    assert encoded["ipv6_net"] == "2001:db8::/64"
    assert encoded["pattern"] == r"^foo-\d+$"
    assert encoded["sec_str"] == "**********"
    assert encoded["sec_bytes"] == "b'**********'"
    assert encoded["core_url"] == "https://fastapi.tiangolo.com/docs"
    assert encoded["any_url"] == "https://example.org/items"
    assert encoded["none_val"] is None
    assert encoded["nested_dict"] == {
        "dt": dt.isoformat(),
        "uid": str(uid),
        "dec": 12.75,
    }
    assert encoded["nested_list"] == expected_nested_list
    assert encoded["nested_tuple"] == [str(uid), 42, "https://example.org/items"]

    # Filtered dict branch (exclude_none=True, include=...)
    encoded_filtered = jsonable_encoder(
        payload,
        include={"dt", "uid", "dec_float", "none_val"},
        exclude_none=True,
    )
    assert encoded_filtered == {
        "dt": dt.isoformat(),
        "uid": str(uid),
        "dec_float": 12.75,
    }


def test_jsonable_encoder_monkeypatch_encoders_by_type_and_custom_encoder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dt = datetime.datetime(2026, 7, 1, 12, 34, 56, tzinfo=datetime.UTC)
    dec = Decimal("3.50")
    uid = UUID("12345678-1234-5678-1234-567812345678")

    # 1. Live monkeypatch of ENCODERS_BY_TYPE is respected across direct, dict, and list
    monkeypatch.setitem(
        ENCODERS_BY_TYPE,
        datetime.datetime,
        lambda v: f"PATCHED:{v.year}",
    )
    assert jsonable_encoder(dt) == "PATCHED:2026"
    assert jsonable_encoder({"dt": dt, "arr": [dt]}) == {
        "dt": "PATCHED:2026",
        "arr": ["PATCHED:2026"],
    }
    assert jsonable_encoder({"dt": dt, "x": None}, exclude_none=True) == {
        "dt": "PATCHED:2026"
    }

    # 2. Removing an entry from ENCODERS_BY_TYPE falls through without crashing
    monkeypatch.delitem(ENCODERS_BY_TYPE, Decimal)
    assert jsonable_encoder({"d": dec, "arr": [dec]}) == {"d": 3.5, "arr": [3.5]}

    # 3. custom_encoder always overrides exact leaf types (even when ENCODERS_BY_TYPE is patched)
    encoded_custom = jsonable_encoder(
        {"dt": dt, "dec": dec, "uid": uid, "arr": [dt, dec, uid]},
        custom_encoder={
            datetime.datetime: lambda v: f"CUSTOM_DT:{v.day}",
            Decimal: lambda v: f"CUSTOM_DEC:{v}",
            UUID: lambda v: v.hex,
        },
    )
    assert encoded_custom == {
        "dt": "CUSTOM_DT:1",
        "dec": "CUSTOM_DEC:3.50",
        "uid": uid.hex,
        "arr": ["CUSTOM_DT:1", "CUSTOM_DEC:3.50", uid.hex],
    }


def test_jsonable_encoder_leaf_subclasses_fall_through_cleanly() -> None:
    @dataclasses.dataclass(init=False)
    class DataclassDatetime(datetime.datetime):
        label: str

        def __new__(
            cls, year: int, month: int, day: int, label: str = "dc-dt"
        ) -> "DataclassDatetime":
            obj = super().__new__(cls, year, month, day)
            obj.label = label
            return obj

    class PlainDatetimeSubclass(datetime.datetime):
        pass

    class PlainDecimalSubclass(Decimal):
        pass

    class BytesEnum(bytes, Enum):
        TOKEN = b"enum-bytes"

    dc_dt = DataclassDatetime(2026, 7, 1, label="preserved-as-dataclass")
    sub_dt = PlainDatetimeSubclass(2026, 7, 1, 8, 15, 0)
    sub_dec = PlainDecimalSubclass("9.25")

    # Dataclass subclass of datetime MUST take the dataclass path, NOT isoformat()
    assert jsonable_encoder(dc_dt) == {"label": "preserved-as-dataclass"}
    assert jsonable_encoder({"dc": dc_dt, "arr": [dc_dt]}) == {
        "dc": {"label": "preserved-as-dataclass"},
        "arr": [{"label": "preserved-as-dataclass"}],
    }

    # Enum subclass of bytes MUST take the Enum path (encoding .value recursively)
    assert jsonable_encoder(BytesEnum.TOKEN) == "enum-bytes"
    assert jsonable_encoder({"e": BytesEnum.TOKEN, "arr": [BytesEnum.TOKEN]}) == {
        "e": "enum-bytes",
        "arr": ["enum-bytes"],
    }

    # Plain subclasses of datetime & Decimal fall through to encoders_by_class_tuples
    assert jsonable_encoder(
        {"dt": sub_dt, "dec": sub_dec, "arr": [sub_dt, sub_dec]}
    ) == {
        "dt": "2026-07-01T08:15:00",
        "dec": 9.25,
        "arr": ["2026-07-01T08:15:00", 9.25],
    }


# ---------------------------------------------------------------------------
# 4. Mutated route.responses[409]["model"] Rebuilds Field on APIRoute Inclusion
# ---------------------------------------------------------------------------


def test_mutated_additional_response_model_rebuilds_field_on_include_router() -> None:
    class ConflictV1(BaseModel):
        old_reason: str

    class ConflictV2(BaseModel):
        new_code: int
        detail: str

    class StableError(BaseModel):
        message: str

    sub_router = APIRouter()

    @sub_router.get(
        "/resource",
        responses={
            409: {"model": ConflictV1, "description": "Conflict"},
            410: {"model": StableError, "description": "Gone"},
        },
    )
    def get_resource() -> dict[str, str]:
        return {"status": "ok"}

    orig_route = next(r for r in sub_router.routes if isinstance(r, APIRoute))
    orig_409_field = orig_route.response_fields[409]
    orig_410_field = orig_route.response_fields[410]
    assert orig_409_field.field_info.annotation is ConflictV1
    assert orig_410_field.field_info.annotation is StableError

    # Mutate route.responses[409]["model"] in place BEFORE include_router
    orig_route.responses[409]["model"] = ConflictV2

    app = FastAPI()
    app.include_router(sub_router, prefix="/api")

    schema = app.openapi()
    resp_409_schema = schema["paths"]["/api/resource"]["get"]["responses"]["409"][
        "content"
    ]["application/json"]["schema"]
    assert resp_409_schema == {"$ref": "#/components/schemas/ConflictV2"}
    assert "ConflictV2" in schema["components"]["schemas"]
    assert "ConflictV1" not in schema["components"]["schemas"]

    resp_410_schema = schema["paths"]["/api/resource"]["get"]["responses"]["410"][
        "content"
    ]["application/json"]["schema"]
    assert resp_410_schema == {"$ref": "#/components/schemas/StableError"}

    # Verify effective route context rebuilt 409 and reused 410's TypeAdapter
    included_router = next(r for r in app.routes if isinstance(r, _IncludedRouter))
    effective_ctx = next(
        c
        for c in included_router.effective_candidates()
        if isinstance(c, _EffectiveRouteContext) and c.path == "/api/resource"
    )
    assert effective_ctx.response_fields[409].field_info.annotation is ConflictV2
    assert (
        effective_ctx.response_fields[409]._type_adapter
        is not orig_409_field._type_adapter
    )
    assert effective_ctx.response_fields[410].field_info.annotation is StableError
    assert effective_ctx.response_fields[410] is not orig_410_field
    assert (
        effective_ctx.response_fields[410]._type_adapter is orig_410_field._type_adapter
    )


# ---------------------------------------------------------------------------
# 5. Deep Edge Cases: populate_by_name on dict/model/dc fields, custom core
#    schema, in-place config/metadata mutation, scalar param_name guard,
#    callable instances, WS, override cycles, and encoder key/parent edge cases
# ---------------------------------------------------------------------------


def test_param_model_validate_by_name_with_dict_model_dataclass_fields() -> None:
    class InnerSub(BaseModel):
        x: int = 1

    @dataclasses.dataclass
    class InnerDC:
        x: int = 1

    class DictPopulateByName(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        data: Json[dict[str, Any]] | None = None
        raw: Json[dict] = Field(alias="raw_alias")

    class DictValidateByAliasFalse(BaseModel):
        model_config = ConfigDict(validate_by_alias=False)
        raw: Json[dict] = Field(alias="raw_alias")

    class SubModelValidateByName(BaseModel):
        model_config = ConfigDict(validate_by_name=True)
        sub: Annotated[
            InnerSub,
            BeforeValidator(lambda v: {"x": int(v)} if isinstance(v, str) else v),
        ] = Field(alias="sub_alias")

    class DataclassPopulateByName(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        dc: Annotated[
            InnerDC,
            BeforeValidator(lambda v: {"x": int(v)} if isinstance(v, str) else v),
        ] = Field(alias="dc_alias")

    class HeaderDictPopulateByName(BaseModel):
        model_config = ConfigDict(populate_by_name=True)
        x_payload: Json[dict] = Field(alias="X-Payload-Alias")

    app = FastAPI()

    @app.get("/dict-pbn")
    def ep_dict_pbn(p: Annotated[DictPopulateByName, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/dict-vbaf")
    def ep_dict_vbaf(
        p: Annotated[DictValidateByAliasFalse, Query()],
    ) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/sub-vbn")
    def ep_sub_vbn(p: Annotated[SubModelValidateByName, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/dc-pbn")
    def ep_dc_pbn(p: Annotated[DataclassPopulateByName, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/hdr-pbn")
    def ep_hdr_pbn(
        h: Annotated[HeaderDictPopulateByName, Header()],
    ) -> dict[str, Any]:
        return h.model_dump()

    client = TestClient(app)

    r1 = client.get('/dict-pbn?raw={"k":1}')
    assert r1.status_code == 200
    assert r1.json() == {"data": None, "raw": {"k": 1}}

    r1_alias = client.get('/dict-pbn?raw_alias={"k":2}')
    assert r1_alias.status_code == 200
    assert r1_alias.json() == {"data": None, "raw": {"k": 2}}

    r2 = client.get('/dict-vbaf?raw={"k":3}')
    assert r2.status_code == 200
    assert r2.json() == {"raw": {"k": 3}}
    assert client.get('/dict-vbaf?raw_alias={"k":3}').status_code == 422

    r3 = client.get("/sub-vbn?sub=5")
    assert r3.status_code == 200
    assert r3.json() == {"sub": {"x": 5}}

    r4 = client.get("/dc-pbn?dc=7")
    assert r4.status_code == 200
    assert r4.json() == {"dc": {"x": 7}}

    r5 = client.get("/hdr-pbn", headers={"x_payload": '{"h":9}'})
    assert r5.status_code == 200
    assert r5.json() == {"x_payload": {"h": 9}}


def test_param_model_custom_core_schema_config_refresh_metadata_and_nested_errors() -> (
    None
):
    class CustomSchemaModel(BaseModel):
        a: int = 1
        captured: str = "none"

        @classmethod
        def __get_pydantic_core_schema__(
            cls, source: type[Any], handler: GetCoreSchemaHandler
        ) -> CoreSchema:
            schema = handler(source)
            assert schema["type"] == "model"
            inner = schema["schema"]

            def inject(v: Any) -> Any:
                if isinstance(v, dict) and "secret" in v:
                    return {**v, "captured": str(v["secret"])}
                return v

            return {
                **schema,
                "schema": core_schema.no_info_before_validator_function(inject, inner),
            }

    class SharedMutConfigModel(BaseModel):
        item_id: int = Field(alias="itemId")

    class ExtraNoneModel(BaseModel):
        model_config = ConfigDict(extra=None)
        a: int = 1

    class MyRootModel(RootModel[dict[str, str]]):
        pass

    class AliasGenPathModel(BaseModel):
        model_config = ConfigDict(
            alias_generator=AliasGenerator(
                validation_alias=lambda n: AliasPath("wrap", n)
            )
        )
        x: str = "def"

    class NestedChild(BaseModel):
        c: int

    class ParentWithNested(BaseModel):
        a: int
        child: Json[NestedChild]

    class MetaMutModel(BaseModel):
        a: int = 1

    app = FastAPI()

    @app.get("/custom-schema")
    def ep_cs(p: Annotated[CustomSchemaModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/shared-v1")
    def ep_s1(p: Annotated[SharedMutConfigModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/extra-none")
    def ep_en(p: Annotated[ExtraNoneModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/root-model")
    def ep_rm(p: Annotated[MyRootModel, Query()]) -> dict[str, str]:
        return p.model_dump()

    @app.get("/ag-path")
    def ep_ag(p: Annotated[AliasGenPathModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/nested-err")
    def ep_ne(p: Annotated[ParentWithNested, Query()]) -> dict[str, Any]:
        return p.model_dump()

    @app.get("/meta-mut")
    def ep_mm(p: Annotated[MetaMutModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    client = TestClient(app)

    # Custom __get_pydantic_core_schema__ wrapping inner model-fields sees extras
    r_cs = client.get("/custom-schema?a=2&secret=hello")
    assert r_cs.status_code == 200
    assert r_cs.json() == {"a": 2, "captured": "hello"}
    cs_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/custom-schema"
    )
    cs_plan = _get_param_field_meta(cs_route.dependant.query_params[0]).param_model_plan
    assert cs_plan is not None
    assert cs_plan.skip_extras is False

    # In-place model_config mutation + model_rebuild refreshes stale field._param_meta
    assert client.get("/shared-v1?itemId=1").json() == {"item_id": 1}
    SharedMutConfigModel.model_config["populate_by_name"] = True
    SharedMutConfigModel.model_rebuild(force=True)

    app2 = FastAPI()

    @app2.get("/shared-v2")
    def ep_s2(p: Annotated[SharedMutConfigModel, Query()]) -> dict[str, Any]:
        return p.model_dump()

    r_s2 = TestClient(app2).get("/shared-v2?item_id=42")
    assert r_s2.status_code == 200
    assert r_s2.json() == {"item_id": 42}

    # ConfigDict(extra=None), RootModel, AliasGenerator(AliasPath)
    assert client.get("/extra-none?a=2&x=9").json() == {"a": 2}
    assert client.get("/root-model?a=1&b=2").json() == {"a": "1", "b": "2"}
    assert client.get("/ag-path?wrap=ignored").json() == {"x": "def"}

    # Nested missing error input stays {} while top-level missing error input gets extras
    r_ne_nested = client.get("/nested-err?a=1&child={}&extra=99")
    assert r_ne_nested.status_code == 422
    assert r_ne_nested.json()["detail"] == [
        {
            "type": "missing",
            "loc": ["query", "child", "c"],
            "msg": "Field required",
            "input": {},
        }
    ]
    r_ne_both = client.get("/nested-err?child={}&extra=99")
    assert r_ne_both.status_code == 422
    details_by_loc = {tuple(d["loc"]): d for d in r_ne_both.json()["detail"]}
    assert details_by_loc[("query", "a")]["input"] == {"child": "{}", "extra": "99"}
    assert details_by_loc[("query", "child", "c")]["input"] == {}

    # In-place model_field.field_info.metadata mutation invalidates skip_extras
    assert client.get("/meta-mut?a=1&extra=abc").json() == {"a": 1}
    mm_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/meta-mut"
    )
    mm_field = mm_route.dependant.query_params[0]
    mm_meta = _get_param_field_meta(mm_field)
    assert mm_meta.param_model_plan is not None
    assert mm_meta.param_model_plan.skip_extras is True
    mm_field.field_info.metadata.append(BeforeValidator(lambda d: d))
    assert client.get("/meta-mut?a=2&extra=abc").json() == {"a": 2}
    assert mm_meta.param_model_plan is not None
    assert mm_meta.param_model_plan.skip_extras is False

    # Direct calls without internal keyword arguments remain compatible
    val, errs = _request_param_model_to_args(
        mm_field, MetaMutModel, QueryParams("a=11")
    )
    assert errs == []
    assert isinstance(val, MetaMutModel) and val.a == 11
    raw_val = _get_multidict_value(
        mm_meta.param_model_plan.entries[0][0], QueryParams("a=12"), alias="a"
    )
    assert raw_val == "12"


def test_zero_input_leaf_scalar_guard_callables_ws_and_override_cycles() -> None:
    class SyncCallable:
        def __call__(self) -> str:
            return "sync-obj"

    class AsyncCallable:
        async def __call__(self) -> str:
            return "async-obj"

    class GenCallable:
        def __call__(self) -> Iterator[str]:
            yield "gen-obj"

    class AsyncGenCallable:
        async def __call__(self) -> AsyncIterator[str]:
            yield "agen-obj"

    sc = SyncCallable()
    ac = AsyncCallable()
    gc = GenCallable()
    agc = AsyncGenCallable()

    def pure_leaf() -> str:
        return "leaf"

    def parent_dep(x: Annotated[str, Depends(pure_leaf)]) -> str:
        return f"parent:{x}"

    app = FastAPI()

    @app.get("/callables")
    async def ep_callables(
        a: Annotated[str, Depends(sc)],
        b: Annotated[str, Depends(ac)],
        c: Annotated[str, Depends(gc)],
        d: Annotated[str, Depends(agc)],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c, "d": d}

    @app.get("/scalar-guard")
    def ep_scalar_guard(v: Annotated[str, Depends(pure_leaf)]) -> dict[str, str]:
        return {"v": v}

    @app.get("/cycle-check")
    def ep_cycle_check(v: Annotated[str, Depends(parent_dep)]) -> dict[str, str]:
        return {"v": v}

    @app.websocket("/ws-leaf")
    async def ws_leaf(
        websocket: WebSocket,
        a: Annotated[str, Depends(sc)],
        b: Annotated[str, Depends(ac)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"a": a, "b": b})
        await websocket.close()

    client = TestClient(app)

    # Callable instances across all 4 execution kinds
    assert client.get("/callables").json() == {
        "a": "sync-obj",
        "b": "async-obj",
        "c": "gen-obj",
        "d": "agen-obj",
    }

    # WebSocket route with zero-input leaf dependencies
    with client.websocket_connect("/ws-leaf") as ws:
        assert ws.receive_json() == {"a": "sync-obj", "b": "async-obj"}

    # Non-dict MappingProxyType dependency_overrides works cleanly
    original_overrides = app.dependency_overrides
    proxy_app: Any = app
    proxy_app.dependency_overrides = MappingProxyType({pure_leaf: lambda: "proxy"})
    try:
        assert client.get("/scalar-guard").json() == {"v": "proxy"}
    finally:
        app.dependency_overrides = original_overrides

    # Recursive dependency_overrides cycle detection involving a zero-input leaf
    assert client.get("/cycle-check").json() == {"v": "parent:leaf"}
    app.dependency_overrides[pure_leaf] = parent_dep
    try:
        with pytest.raises(RuntimeError, match="Circular dependency"):
            client.get("/cycle-check")
    finally:
        app.dependency_overrides.clear()

    # Post-init mutation of scalar request_param_name bypasses zero-input fast path
    assert client.get("/scalar-guard").json() == {"v": "leaf"}
    sg_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/scalar-guard"
    )
    sg_sub = sg_route.dependant.dependencies[0]
    sg_sub.request_param_name = "req"
    with pytest.raises(TypeError):
        client.get("/scalar-guard")


def test_jsonable_encoder_leaf_dict_keys_parent_custom_encoder_and_leaf_enum() -> None:
    dt = datetime.datetime(2026, 7, 1, 12, 0, 0, tzinfo=datetime.UTC)
    uid = UUID("11111111-2222-3333-4444-555555555555")
    dec = Decimal("7.25")

    class LeafValueEnum(Enum):
        PRICE = dec
        STAMP = dt

    # Exact leaf types as dict keys (unfiltered and filtered branches)
    assert jsonable_encoder({uid: dt, dec: b"ok"}) == {
        str(uid): dt.isoformat(),
        7.25: "ok",
    }
    assert jsonable_encoder({uid: dt, dec: None}, exclude_none=True) == {
        str(uid): dt.isoformat()
    }

    # custom_encoder matching parent class (datetime.date) overrides datetime.datetime
    assert jsonable_encoder(
        {"dt": dt, "arr": [dt]},
        custom_encoder={datetime.date: lambda v: f"DATE:{v.year}"},
    ) == {"dt": "DATE:2026", "arr": ["DATE:2026"]}

    # Enum whose .value is an exact leaf type encodes cleanly
    assert jsonable_encoder({"p": LeafValueEnum.PRICE, "s": LeafValueEnum.STAMP}) == {
        "p": 7.25,
        "s": dt.isoformat(),
    }
