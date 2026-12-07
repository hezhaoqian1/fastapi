"""4-Pillar Audit Finding #3 [P2] RED -> GREEN regression lock:
Monkeypatching `get_path_param_names` on a brace-free path (e.g. `/synthetic`)
must NOT be bypassed by a `"{" not in path` short-circuit.

Covers:
1. Direct `get_dependant(path="/synthetic", call=...)`.
2. Slice B Branch 1 (0-arg matched override on brace-free path).
3. Slice B Branch 2 (non-local parameterized matched override on brace-free path,
   both call observation and synthetic path-param classification).
4. Route construction with parameterless `dependencies=[Depends(...)]`
   (`_build_dependant_with_parameterless_dependencies`).
5. `include_router` with router-level `dependencies=[Depends(...)]`.
"""

from typing import Annotated

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi import routing as fastapi_routing
from fastapi.dependencies import utils as dep_utils
from fastapi.testclient import TestClient
from fastapi.utils import get_path_param_names as orig_get_path_param_names


def _module_level_param_ovr(syn_id: str = "q-default") -> str:
    return f"ovr:{syn_id}"


def _module_level_tenant_ovr(tenant: str) -> str:
    return f"tenant:{tenant}"


def test_audit_fix_get_path_param_names_no_braces_direct_get_dependant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    def _spy(path: str) -> set[str]:
        calls.append(path)
        return {"syn_id"}

    def dep_fn(syn_id: str) -> str:
        return syn_id

    monkeypatch.setattr(dep_utils, "get_path_param_names", _spy)
    dep = dep_utils.get_dependant(path="/synthetic", call=dep_fn)
    assert calls == ["/synthetic"]
    assert [f.name for f in dep.path_params] == ["syn_id"]
    assert dep.query_params == []

    # Gate-2 [P2]: Recursive sub-dependencies must also invoke patched get_path_param_names
    sub_calls: list[str] = []

    def _spy_sub(path: str) -> set[str]:
        sub_calls.append(path)
        return orig_get_path_param_names(path)

    def sub_dep(x: str = "d") -> str:
        return x

    def ep_with_sub(v: Annotated[str, Depends(sub_dep)]) -> str:
        return v

    monkeypatch.setattr(dep_utils, "get_path_param_names", _spy_sub)
    dep_utils.get_dependant(path="/synthetic", call=ep_with_sub)
    assert sub_calls == ["/synthetic", "/synthetic"]


def test_audit_fix_get_path_param_names_no_braces_slice_b_0arg_and_param_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def dep_orig() -> str:
        return "orig"

    app = FastAPI()

    @app.get("/synthetic")
    async def ep(val: Annotated[str, Depends(dep_orig)]) -> dict[str, str]:
        return {"val": val}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plan without overrides
        assert client.get("/synthetic").json() == {"val": "orig"}

        # Case 2: 0-arg override on brace-free path with patched get_path_param_names
        calls_0arg: list[str] = []

        def _spy_empty(path: str) -> set[str]:
            calls_0arg.append(path)
            return orig_get_path_param_names(path)

        app.dependency_overrides = {dep_orig: lambda: "mock-0arg"}
        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_path_param_names", _spy_empty)
            r = client.get("/synthetic")
            assert r.status_code == 200 and r.json() == {"val": "mock-0arg"}
        assert calls_0arg == ["/synthetic"]

        # Case 3a: Non-local parameterized override (Slice B Branch 2) spy observation
        calls_param: list[str] = []

        def _spy_param(path: str) -> set[str]:
            calls_param.append(path)
            return orig_get_path_param_names(path)

        app.dependency_overrides = {dep_orig: _module_level_param_ovr}
        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_path_param_names", _spy_param)
            r_p = client.get("/synthetic?syn_id=from-query")
            assert r_p.status_code == 200 and r_p.json() == {"val": "ovr:from-query"}
        assert calls_param == ["/synthetic"]

        # Case 3b: Non-local parameterized override when patched get_path_param_names
        # classifies `syn_id` as a path param (missing path param -> 422, not query!)
        calls_syn: list[str] = []

        def _spy_syn(path: str) -> set[str]:
            calls_syn.append(path)
            return {"syn_id"}

        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_path_param_names", _spy_syn)
            r_syn = client.get("/synthetic?syn_id=from-query")
            assert r_syn.status_code == 422
            assert r_syn.json()["detail"][0]["loc"] == ["path", "syn_id"]
        assert calls_syn == ["/synthetic"]

        # Case 3c: Exact 4-pillar audit `tenant` reproducer — patched get_path_param_names
        # returning {"tenant"} on brace-free "/synthetic" MUST classify `tenant` under
        # ["path", "tenant"] (NOT misclassify as ["query", "tenant"]!).
        calls_tenant: list[str] = []

        def _spy_tenant(path: str) -> set[str]:
            calls_tenant.append(path)
            return (
                {"tenant"} if path == "/synthetic" else orig_get_path_param_names(path)
            )

        app.dependency_overrides = {dep_orig: _module_level_tenant_ovr}
        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_path_param_names", _spy_tenant)
            r_t = client.get("/synthetic?tenant=q-val")
            assert r_t.status_code == 422
            assert r_t.json()["detail"][0]["loc"] == ["path", "tenant"]
        assert calls_tenant == ["/synthetic"]


def test_audit_fix_get_path_param_names_no_braces_route_and_include_router(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def paramless_dep(syn_id: str = "d") -> str:
        return syn_id

    # Case 4: Route with parameterless dependencies on brace-free path
    calls_route: list[str] = []

    def _spy_route(path: str) -> set[str]:
        calls_route.append(path)
        return orig_get_path_param_names(path)

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_path_param_names", _spy_route)
        app_r = FastAPI()

        @app_r.get("/synthetic-paramless", dependencies=[Depends(paramless_dep)])
        async def ep_r() -> dict[str, bool]:
            return {"ok": True}

    assert "/synthetic-paramless" in calls_route

    # Case 5: include_router with router-level dependencies on brace-free path
    # (patching only dep_utils.get_path_param_names must also be observed!)
    calls_inc: list[str] = []

    def _spy_inc(path: str) -> set[str]:
        calls_inc.append(path)
        return orig_get_path_param_names(path)

    router = APIRouter()

    @router.get("/leaf")
    async def ep_leaf() -> dict[str, bool]:
        return {"ok": True}

    app_i = FastAPI()
    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_path_param_names", _spy_inc)
        app_i.include_router(
            router, prefix="/inc", dependencies=[Depends(paramless_dep)]
        )
        with TestClient(app_i, raise_server_exceptions=True) as client_i:
            assert client_i.get("/inc/leaf").status_code == 200

    assert "/inc/leaf" in calls_inc

    # Case 6 (Gate-2 [P1] reproducer a & b): include_router WITHOUT router deps
    # must NOT reuse route.dependant when dep_utils.get_path_param_names is patched
    # (neither path-dependent patch nor post-router constant patch!).
    router_t = APIRouter()

    @router_t.get("/leaf")
    async def ep_tenant(tenant: str) -> dict[str, str]:
        return {"tenant": tenant}

    calls_inc_t: list[str] = []

    def _spy_inc_t(path: str) -> set[str]:
        calls_inc_t.append(path)
        return {"tenant"} if path == "/inc/leaf" else orig_get_path_param_names(path)

    app_t1 = FastAPI()
    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_path_param_names", _spy_inc_t)
        app_t1.include_router(router_t, prefix="/inc")
        with TestClient(app_t1, raise_server_exceptions=True) as client_t1:
            r_t1 = client_t1.get("/inc/leaf?tenant=q-val")
            assert r_t1.status_code == 422
            assert r_t1.json()["detail"][0]["loc"] == ["path", "tenant"]
    assert calls_inc_t == ["/inc/leaf"]

    # Constant post-router patch (both dep_utils & fastapi_routing patched to return {"tenant"})
    calls_inc_const: list[str] = []

    def _spy_const(path: str) -> set[str]:
        calls_inc_const.append(path)
        return {"tenant"}

    app_t2 = FastAPI()
    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_path_param_names", _spy_const)
        mp.setattr(fastapi_routing, "get_path_param_names", _spy_const)
        app_t2.include_router(router_t, prefix="/inc2")
        with TestClient(app_t2, raise_server_exceptions=True) as client_t2:
            r_t2 = client_t2.get("/inc2/leaf?tenant=q-val")
            assert r_t2.status_code == 422
            assert r_t2.json()["detail"][0]["loc"] == ["path", "tenant"]
    assert "/inc2/leaf" in calls_inc_const
