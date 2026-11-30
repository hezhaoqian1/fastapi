from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from enum import StrEnum
from functools import partial, wraps
from typing import Annotated, Any, ForwardRef
from uuid import UUID

import pytest
from fastapi import Depends, FastAPI, Header, Query, Security, WebSocket
from fastapi._compat import ModelField
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.utils import (
    _STEP_FAST_SEC,
    _STEP_GENERAL,
    _STEP_PURE_POS,
    _STEP_SEC_SCOPES_POS,
    _STEP_SINGLE_HEADER_POS,
    _CompiledSolvePlan,
    _FastHeaderSpec,
    solve_dependencies,
)
from fastapi.routing import APIRoute
from fastapi.security import OAuth2PasswordBearer, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import AfterValidator, TypeAdapter
from starlette.requests import Request


class _Tier(StrEnum):
    FREE = "free"
    PRO = "pro"


def _get_compiled_plan(app: FastAPI, path: str) -> _CompiledSolvePlan:
    route = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == path)
    rt = route.dependant._runtime_cache
    assert rt is not None
    assert isinstance(rt.solve_plan, _CompiledSolvePlan)
    return rt.solve_plan


def test_pr52_constrained_scalar_headers_and_compiled_step_kinds() -> None:
    app = FastAPI()
    oauth2 = OAuth2PasswordBearer(tokenUrl="/token", scopes={"read": "Read"})
    yield_closed: list[str] = []

    async def dep_tenant(
        x_tenant_id: Annotated[str, Header(pattern=r"^[a-z0-9_-]+$")],
    ) -> str:
        return x_tenant_id

    async def dep_principal(
        scopes: SecurityScopes,
        token: Annotated[str, Depends(oauth2)],
    ) -> dict[str, Any]:
        return {"token": token, "scopes": list(scopes.scopes)}

    async def dep_db(
        tenant: Annotated[str, Depends(dep_tenant)],
        principal: Annotated[dict[str, Any], Security(dep_principal, scopes=["read"])],
    ) -> AsyncIterator[str]:
        try:
            yield f"{tenant}:{principal['token']}:{','.join(principal['scopes'])}"
        finally:
            yield_closed.append(tenant)

    async def dep_svc(
        db: Annotated[str, Depends(dep_db)],
        tenant: Annotated[str, Depends(dep_tenant)],
    ) -> dict[str, str]:
        return {"db": db, "tenant": tenant}

    @app.get("/items/{item_id}")
    async def endpoint(
        item_id: int,
        svc: Annotated[dict[str, str], Depends(dep_svc)],
        x_count: Annotated[int, Header(ge=1, le=10)] = 2,
        x_req_id: Annotated[UUID | None, Header()] = None,
        x_tier: Annotated[_Tier, Header()] = _Tier.FREE,
        x_raw_key: Annotated[str, Header(convert_underscores=False)] = "raw",
        x_custom: Annotated[str, Header(alias="X-Custom-Alias", min_length=2)] = "ok",
        limit: Annotated[int, Query(ge=1)] = 10,
    ) -> dict[str, Any]:
        return {
            "item_id": item_id,
            "svc": svc,
            "x_count": x_count,
            "x_req_id": str(x_req_id) if x_req_id else None,
            "x_tier": x_tier.value,
            "x_raw_key": x_raw_key,
            "x_custom": x_custom,
            "limit": limit,
        }

    client = TestClient(app)
    uid = "12345678-1234-5678-1234-567812345678"
    resp = client.get(
        "/items/7?limit=5",
        headers={
            "Authorization": "Bearer tok-1",
            "X-Tenant-Id": "acme_1",
            "X-Count": "5",
            "X-Req-Id": uid,
            "X-Tier": "pro",
            "x_raw_key": "custom_u",
            "X-Custom-Alias": "hi",
        },
    )
    assert resp.status_code == 200
    assert resp.json() == {
        "item_id": 7,
        "svc": {"db": "acme_1:tok-1:read", "tenant": "acme_1"},
        "x_count": 5,
        "x_req_id": uid,
        "x_tier": "pro",
        "x_raw_key": "custom_u",
        "x_custom": "hi",
        "limit": 5,
    }
    assert yield_closed == ["acme_1"]

    # Verify compiled plan selected our specialized step kinds and scalar fast headers.
    plan = _get_compiled_plan(app, "/items/{item_id}")
    by_call = {s.call: s for s in plan.steps}
    assert by_call[oauth2].fast_step_kind == _STEP_FAST_SEC
    assert by_call[dep_tenant].fast_step_kind == _STEP_SINGLE_HEADER_POS
    assert isinstance(by_call[dep_tenant].fast_single_header, _FastHeaderSpec)
    assert by_call[dep_principal].fast_step_kind == _STEP_SEC_SCOPES_POS
    assert by_call[dep_db].fast_step_kind == _STEP_PURE_POS
    assert by_call[dep_svc].fast_step_kind == _STEP_PURE_POS
    assert isinstance(plan.root.fast_headers, tuple)
    assert len(plan.root.fast_headers) == 5

    # Missing required constrained header -> exact 422 loc parity.
    r_missing = client.get("/items/7", headers={"Authorization": "Bearer tok-1"})
    assert r_missing.status_code == 422
    assert r_missing.json()["detail"][0]["type"] == "missing"
    assert r_missing.json()["detail"][0]["loc"] == ["header", "x-tenant-id"]

    # Invalid regex constrained header -> exact 422 loc parity.
    r_bad_pat = client.get(
        "/items/7",
        headers={"Authorization": "Bearer tok-1", "X-Tenant-Id": "BAD!"},
    )
    assert r_bad_pat.status_code == 422
    assert r_bad_pat.json()["detail"][0]["type"] == "string_pattern_mismatch"
    assert r_bad_pat.json()["detail"][0]["loc"] == ["header", "x-tenant-id"]

    # Empty query string + optional header defaults work cleanly.
    r_defaults = client.get(
        "/items/9",
        headers={"Authorization": "Bearer tok-2", "X-Tenant-Id": "t2"},
    )
    assert r_defaults.status_code == 200
    assert r_defaults.json()["x_count"] == 2
    assert r_defaults.json()["x_req_id"] is None
    assert r_defaults.json()["x_tier"] == "free"
    assert r_defaults.json()["x_raw_key"] == "raw"
    assert r_defaults.json()["x_custom"] == "ok"
    assert r_defaults.json()["limit"] == 10

    # Invalid root constrained headers collect all errors with exact loc.
    r_root_bad = client.get(
        "/items/9",
        headers={
            "Authorization": "Bearer tok-2",
            "X-Tenant-Id": "t2",
            "X-Count": "99",
            "X-Custom-Alias": "a",
        },
    )
    assert r_root_bad.status_code == 422
    locs = {tuple(err["loc"]) for err in r_root_bad.json()["detail"]}
    assert ("header", "x-count") in locs
    assert ("header", "X-Custom-Alias") in locs


def test_pr52_duplicate_headers_first_match_parity() -> None:
    app = FastAPI()

    async def dep_h(x_num: Annotated[int, Header(ge=1)]) -> int:
        return x_num

    @app.get("/dup")
    async def endpoint(v: Annotated[int, Depends(dep_h)]) -> dict[str, int]:
        return {"v": v}

    client = TestClient(app)
    r = client.get("/dup", headers=[("x-num", "11"), ("x-num", "22")])
    assert r.status_code == 200
    assert r.json() == {"v": 11}


def test_pr52_multi_header_pass1_bailout_runs_custom_validator_once() -> None:
    calls: list[str] = []

    def track(v: str) -> str:
        calls.append(v)
        return v.upper()

    app = FastAPI()

    @app.get("/multi")
    async def endpoint(
        x_a: Annotated[str, AfterValidator(track), Header()],
        x_b: Annotated[str, Header()] = "default",
    ) -> dict[str, str]:
        return {"a": x_a, "b": x_b}

    client = TestClient(app)
    # Warm compiled plan.
    assert client.get("/multi", headers={"X-A": "one", "X-B": "two"}).json() == {
        "a": "ONE",
        "b": "two",
    }
    assert calls == ["one"]
    calls.clear()

    # Mutate second header field's alias to force Pass-1 bailout in _extract_fast_headers.
    plan = _get_compiled_plan(app, "/multi")
    assert isinstance(plan.root.fast_headers, tuple)
    spec_b = plan.root.fast_headers[1]
    orig_alias = spec_b.field_info.alias
    try:
        spec_b.field_info.alias = "x-b-mutated"
        resp = client.get("/multi", headers={"X-A": "three", "x-b-mutated": "mut-val"})
        assert resp.status_code == 200
        assert resp.json() == {"a": "THREE", "b": "mut-val"}
        # Pass-1 caught the mutation before Pass-2 ran, so custom validator ran strictly once!
        assert calls == ["three"]
    finally:
        spec_b.field_info.alias = orig_alias


def test_pr52_header_monkeypatch_transparency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def dep_plain(x_plain: Annotated[str, Header()]) -> str:
        return x_plain

    async def dep_int(x_int: Annotated[int, Header(ge=0)]) -> int:
        return x_int

    @app.get("/mp")
    async def endpoint(
        p: Annotated[str, Depends(dep_plain)],
        n: Annotated[int, Depends(dep_int)],
    ) -> dict[str, Any]:
        return {"p": p, "n": n}

    client = TestClient(app)
    assert client.get("/mp", headers={"X-Plain": "ok", "X-Int": "3"}).json() == {
        "p": "ok",
        "n": 3,
    }

    # 1. Patch ModelField.validate -> both plain str and constrained headers observe it.
    seen_fields: list[str] = []
    orig_validate = ModelField.validate

    def patched_validate(
        self: ModelField, value: Any, values: dict[str, Any], *, loc: tuple[str, ...]
    ) -> tuple[Any, list[dict[str, Any]]]:
        seen_fields.append(self.name)
        return orig_validate(self, value, values, loc=loc)

    monkeypatch.setattr(ModelField, "validate", patched_validate)
    assert client.get("/mp", headers={"X-Plain": "a", "X-Int": "4"}).json() == {
        "p": "a",
        "n": 4,
    }
    assert seen_fields[:2] == ["x_plain", "x_int"]
    monkeypatch.undo()

    # 2. Patch TypeAdapter.validate_python -> constrained header observes it.
    seen_ta: list[Any] = []
    orig_ta_val = TypeAdapter.validate_python

    def patched_ta_val(self: TypeAdapter[Any], value: Any, **kwargs: Any) -> Any:
        seen_ta.append(value)
        return orig_ta_val(self, value, **kwargs)

    monkeypatch.setattr(TypeAdapter, "validate_python", patched_ta_val)
    assert client.get("/mp", headers={"X-Plain": "b", "X-Int": "5"}).json() == {
        "p": "b",
        "n": 5,
    }
    assert "5" in seen_ta
    monkeypatch.undo()

    # 3. Patch Request.headers -> both headers observe patched mapping.
    monkeypatch.setattr(
        Request,
        "headers",
        property(lambda self: {"x-plain": "patched", "x-int": "9"}),
    )
    assert client.get("/mp").json() == {"p": "patched", "n": 9}


def test_pr52_positional_fast_call_edge_cases_and_code_swap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def dep_a() -> str:
        return "A"

    async def dep_b(a: Annotated[str, Depends(dep_a)]) -> str:
        return f"B({a})"

    async def dep_kwonly(*, a: Annotated[str, Depends(dep_a)]) -> str:
        return f"KW({a})"

    class CallableDep:
        async def __call__(self, a: Annotated[str, Depends(dep_a)]) -> str:
            return f"CLS({a})"

    callable_dep = CallableDep()

    async def dep_base(prefix: str, a: Annotated[str, Depends(dep_a)]) -> str:
        return f"{prefix}({a})"

    partial_dep = partial(dep_base, "PART")

    async def dep_orig(a: Annotated[str, Depends(dep_a)]) -> str:
        return f"WRAP({a})"

    @wraps(dep_orig)
    async def dep_wrapped(a: Annotated[str, Depends(dep_a)]) -> str:
        return await dep_orig(a=a)

    @app.get("/edge")
    async def endpoint(
        b: Annotated[str, Depends(dep_b)],
        kw: Annotated[str, Depends(dep_kwonly)],
        c: Annotated[str, Depends(callable_dep)],
        p: Annotated[str, Depends(partial_dep)],
        w: Annotated[str, Depends(dep_wrapped)],
    ) -> dict[str, str]:
        return {"b": b, "kw": kw, "c": c, "p": p, "w": w}

    client = TestClient(app)
    r = client.get("/edge")
    assert r.status_code == 200
    assert r.json() == {
        "b": "B(A)",
        "kw": "KW(A)",
        "c": "CLS(A)",
        "p": "PART(A)",
        "w": "WRAP(A)",
    }

    plan = _get_compiled_plan(app, "/edge")
    by_call = {s.call: s for s in plan.steps}
    assert by_call[dep_b].fast_step_kind == _STEP_PURE_POS
    assert by_call[dep_kwonly].fast_step_kind == _STEP_GENERAL
    assert by_call[callable_dep].fast_step_kind == _STEP_GENERAL
    assert by_call[partial_dep].fast_step_kind == _STEP_GENERAL
    assert by_call[dep_wrapped].fast_step_kind == _STEP_GENERAL

    # Dynamic __code__ swap with kw-only code object must fall back cleanly to kwargs!
    async def replacement(*, a: str) -> str:
        return f"SWAPPED({a})"

    orig_code = dep_b.__code__
    try:
        dep_b.__code__ = replacement.__code__
        r2 = client.get("/edge")
        assert r2.status_code == 200
        assert r2.json()["b"] == "SWAPPED(A)"
    finally:
        dep_b.__code__ = orig_code

    # Positional-only dependency must NOT bypass kwargs TypeError parity.
    app_posonly = FastAPI()

    async def dep_posonly_src() -> str:
        return "X"

    async def dep_posonly(a: Annotated[str, Depends(dep_posonly_src)], /) -> str:
        return a

    @app_posonly.get("/posonly")
    async def ep_posonly(v: Annotated[str, Depends(dep_posonly)]) -> dict[str, str]:
        return {"v": v}

    client_pos = TestClient(app_posonly, raise_server_exceptions=True)
    with pytest.raises(TypeError, match="positional-only"):
        client_pos.get("/posonly")

    # Patched asynccontextmanager on single-header async-yield dep must call validator once!
    val_calls: list[str] = []

    def count_val(v: str) -> str:
        val_calls.append(v)
        return v

    app_yield = FastAPI()
    cm_invocations: list[str] = []

    async def dep_hdr_yield(
        x_tok: Annotated[str, AfterValidator(count_val), Header()],
    ) -> AsyncIterator[str]:
        yield f"yielded:{x_tok}"

    @app_yield.get("/hy")
    async def ep_hy(v: Annotated[str, Depends(dep_hdr_yield)]) -> dict[str, str]:
        return {"v": v}

    client_y = TestClient(app_yield)
    assert client_y.get("/hy", headers={"X-Tok": "v1"}).json() == {"v": "yielded:v1"}
    assert val_calls == ["v1"]
    val_calls.clear()

    def custom_acm(func: Any) -> Any:
        cm_invocations.append(func.__name__)
        return asynccontextmanager(func)

    monkeypatch.setattr(dep_utils, "asynccontextmanager", custom_acm)
    assert client_y.get("/hy", headers={"X-Tok": "v2"}).json() == {"v": "yielded:v2"}
    assert cm_invocations == ["dep_hdr_yield"]
    assert val_calls == ["v2"]


def test_pr52_lazy_dependency_cache_bailout_and_direct_solve_parity() -> None:
    app = FastAPI()
    counts = {"a": 0, "b": 0, "c": 0}

    async def dep_a() -> str:
        counts["a"] += 1
        return f"a-{counts['a']}"

    async def dep_b(a: Annotated[str, Depends(dep_a)]) -> str:
        counts["b"] += 1
        # Mid-request overrides mutation triggers bailout from compiled plan
        # while routing.py passed need_dependency_cache=False!
        if counts["b"] == 2:
            app.dependency_overrides[dep_c] = lambda a=Depends(dep_a): (
                f"overridden({a})"
            )
        return f"b({a})"

    async def dep_c(a: Annotated[str, Depends(dep_a)]) -> str:
        counts["c"] += 1
        return f"c({a})"

    @app.get("/bailout")
    async def endpoint(
        b: Annotated[str, Depends(dep_b)],
        c: Annotated[str, Depends(dep_c)],
    ) -> dict[str, str]:
        return {"b": b, "c": c}

    client = TestClient(app)
    # Request 1: warms plan and runs normally with need_dependency_cache=False.
    r1 = client.get("/bailout")
    assert r1.status_code == 200
    assert r1.json() == {"b": "b(a-1)", "c": "c(a-1)"}
    assert counts == {"a": 1, "b": 1, "c": 1}

    # Request 2: dep_b mutates app.dependency_overrides mid-request!
    # Lazy dependency_cache MUST materialize dep_a so overridden dep_c reuses "a-2"
    # without calling dep_a twice!
    try:
        r2 = client.get("/bailout")
        assert r2.status_code == 200
        assert r2.json() == {"b": "b(a-2)", "c": "overridden(a-2)"}
        assert counts == {"a": 2, "b": 2, "c": 1}
    finally:
        app.dependency_overrides.clear()

    # Bailout on validation error inside _STEP_SINGLE_HEADER_POS with lazy cache!
    app_err = FastAPI()
    step0_calls = 0

    async def dep_first() -> str:
        nonlocal step0_calls
        step0_calls += 1
        return "first"

    async def dep_hdr(
        f: Annotated[str, Depends(dep_first)],
        x_id: Annotated[int, Header(ge=10)],
    ) -> str:
        return f"{f}:{x_id}"

    async def dep_sibling(
        f: Annotated[str, Depends(dep_first)],
        x_other: Annotated[int, Header()],
    ) -> str:
        return f"{f}:{x_other}"

    @app_err.get("/err-bailout")
    async def ep_err(
        h: Annotated[str, Depends(dep_hdr)],
        s: Annotated[str, Depends(dep_sibling)],
    ) -> dict[str, str]:
        return {"h": h, "s": s}

    client_err = TestClient(app_err)
    assert client_err.get(
        "/err-bailout", headers={"X-Id": "15", "X-Other": "2"}
    ).json() == {"h": "first:15", "s": "first:2"}
    assert step0_calls == 1

    # Invalid X-Id in _STEP_SINGLE_HEADER_POS bails out to resume sibling dep_sibling,
    # which must ALSO fail on missing X-Other and reuse dep_first from materialized cache!
    step0_calls = 0
    r_err = client_err.get("/err-bailout", headers={"X-Id": "1"})
    assert r_err.status_code == 422
    assert step0_calls == 1
    locs = [tuple(e["loc"]) for e in r_err.json()["detail"]]
    assert ("header", "x-id") in locs
    assert ("header", "x-other") in locs

    # Direct solve_dependencies() MUST still populate SolvedDependency.dependency_cache!
    import asyncio

    async def _check_direct_solve() -> None:
        route = next(
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/bailout"
        )
        scope: dict[str, Any] = {
            "type": "http",
            "method": "GET",
            "path": "/bailout",
            "headers": [],
            "query_string": b"",
        }
        req = Request(scope)
        async with AsyncExitStack() as astack:
            scope["fastapi_inner_astack"] = astack
            scope["fastapi_function_astack"] = astack
            solved = await solve_dependencies(
                request=req,
                dependant=route.dependant,
                async_exit_stack=astack,
                embed_body_fields=False,
            )
            assert not solved.errors
            assert len(solved.dependency_cache) == 3
            assert any(k[0] is dep_a for k in solved.dependency_cache)
            assert any(k[0] is dep_b for k in solved.dependency_cache)
            assert any(k[0] is dep_c for k in solved.dependency_cache)

    asyncio.run(_check_direct_solve())


def test_pr52_websocket_compiled_plan_with_lazy_cache() -> None:
    app = FastAPI()

    async def dep_hdr(x_ws_key: Annotated[str, Header(pattern=r"^ws-[0-9]+$")]) -> str:
        return x_ws_key

    async def dep_wrap(k: Annotated[str, Depends(dep_hdr)]) -> str:
        return f"ok:{k}"

    @app.websocket("/ws")
    async def ws_endpoint(
        websocket: WebSocket,
        v: Annotated[str, Depends(dep_wrap)],
    ) -> None:
        await websocket.accept()
        await websocket.send_text(v)
        await websocket.close()

    client = TestClient(app)
    with client.websocket_connect("/ws", headers={"X-Ws-Key": "ws-42"}) as ws:
        assert ws.receive_text() == "ok:ws-42"


def test_pr52_incomplete_forward_ref_header_does_not_crash_plan_compile() -> None:
    unresolved_ref: Any = ForwardRef("PR52UnresolvedHeaderType")
    app = FastAPI()

    async def dep_opt(x_ref: Any = None) -> Any:
        return x_ref

    dep_opt.__annotations__["x_ref"] = Annotated[unresolved_ref | None, Header()]

    async def dep_req(x_ref: Any) -> Any:
        return x_ref

    dep_req.__annotations__["x_ref"] = Annotated[unresolved_ref, Header()]

    @app.get("/opt")
    async def ep_opt(v: Annotated[Any, Depends(dep_opt)]) -> dict[str, Any]:
        return {"v": v}

    @app.get("/req")
    async def ep_req(v: Annotated[Any, Depends(dep_req)]) -> dict[str, Any]:
        return {"v": v}

    client = TestClient(app)
    r_opt = client.get("/opt")
    assert r_opt.status_code == 200
    assert r_opt.json() == {"v": None}

    r_req = client.get("/req")
    assert r_req.status_code == 422
    assert r_req.json()["detail"][0]["type"] == "missing"
    assert r_req.json()["detail"][0]["loc"] == ["header", "x-ref"]
