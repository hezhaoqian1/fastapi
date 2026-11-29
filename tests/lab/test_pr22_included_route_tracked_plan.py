from typing import Annotated, Any

import fastapi.dependencies.utils as dep_utils
from fastapi import APIRouter, Depends, FastAPI, Security
from fastapi.dependencies.models import _ScopeTrackedList
from fastapi.dependencies.utils import (
    _CompiledSolvePlan,
    get_parameterless_sub_dependant,
)
from fastapi.routing import iter_route_contexts
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient


def _find_effective_dependant(app: FastAPI, path: str) -> Any:
    for route_ctx in iter_route_contexts(app.routes):
        if route_ctx.path == path:
            inner = route_ctx._route_context
            assert inner is not None, f"Expected _EffectiveRouteContext for {path}"
            return inner.dependant
    raise AssertionError(f"Could not locate effective dependant for {path}")


def test_included_router_compiled_plan_has_zero_untracked_lists(
    monkeypatch: Any,
) -> None:
    calls: list[str] = []

    async def router_guard() -> None:
        calls.append("router_guard")

    async def auth(scopes: SecurityScopes) -> str:
        calls.append(f"auth:{','.join(scopes.scopes)}")
        return "alice"

    async def tenant(user: Annotated[str, Security(auth, scopes=["read"])]) -> str:
        calls.append(f"tenant:{user}")
        return f"t-{user}"

    leaf = APIRouter(prefix="/items")

    @leaf.get("/{item_id}")
    async def read_item(
        item_id: int,
        t: Annotated[str, Depends(tenant)],
    ) -> dict[str, Any]:
        return {"item_id": item_id, "tenant": t}

    domain = APIRouter(prefix="/catalog", dependencies=[Depends(router_guard)])
    domain.include_router(leaf)

    api = APIRouter(prefix="/api/v1")
    api.include_router(domain)

    app = FastAPI()
    app.include_router(api)

    with TestClient(app) as client:
        r1 = client.get("/api/v1/catalog/items/7")
        assert r1.status_code == 200
        assert r1.json() == {"item_id": 7, "tenant": "t-alice"}

        eff_dep = _find_effective_dependant(app, "/api/v1/catalog/items/{item_id}")
        assert type(eff_dep.dependencies) is _ScopeTrackedList
        assert eff_dep._runtime_cache is not None
        plan = eff_dep._runtime_cache.solve_plan
        assert isinstance(plan, _CompiledSolvePlan)
        assert plan.untracked_lists == ()

        plan_valid_calls = 0
        orig_plan_is_valid = dep_utils._plan_is_valid

        def _spy_plan_is_valid(p: _CompiledSolvePlan) -> bool:
            nonlocal plan_valid_calls
            plan_valid_calls += 1
            return orig_plan_is_valid(p)

        monkeypatch.setattr(dep_utils, "_plan_is_valid", _spy_plan_is_valid)

        r2 = client.get("/api/v1/catalog/items/8")
        assert r2.status_code == 200
        assert r2.json() == {"item_id": 8, "tenant": "t-alice"}
        assert plan_valid_calls == 0


def test_included_router_dependant_mutation_invalidates_plan_o1() -> None:
    events: list[str] = []

    async def router_dep() -> None:
        events.append("router_dep")

    async def extra_dep() -> None:
        events.append("extra_dep")

    sub = APIRouter(prefix="/sub", dependencies=[Depends(router_dep)])

    @sub.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"ok": True}

    app = FastAPI()
    app.include_router(sub, prefix="/v1")

    with TestClient(app) as client:
        assert client.get("/v1/sub/ping").status_code == 200
        assert events == ["router_dep"]

        eff_dep = _find_effective_dependant(app, "/v1/sub/ping")
        plan_v1 = eff_dep._runtime_cache.solve_plan
        assert isinstance(plan_v1, _CompiledSolvePlan)
        assert plan_v1.untracked_lists == ()

        extra_sub = get_parameterless_sub_dependant(
            depends=Depends(extra_dep), path="/v1/sub/ping"
        )
        eff_dep.dependencies.append(extra_sub)
        assert not dep_utils._plan_is_valid(plan_v1)

        events.clear()
        assert client.get("/v1/sub/ping").status_code == 200
        assert events == ["router_dep", "extra_dep"]

        plan_v2 = eff_dep._runtime_cache.solve_plan
        assert isinstance(plan_v2, _CompiledSolvePlan)
        assert plan_v2 is not plan_v1
        assert plan_v2.untracked_lists == ()


def test_included_router_mid_request_dependencies_mutation_bails_out() -> None:
    events: list[str] = []
    target_holder: list[Any] = []
    should_mutate = False

    async def injected_dep() -> None:
        events.append("injected")

    async def mutating_router_dep() -> None:
        events.append("router")
        if should_mutate and target_holder:
            target_holder[0].dependencies.append(
                get_parameterless_sub_dependant(
                    depends=Depends(injected_dep), path="/v1/sub/op"
                )
            )

    sub = APIRouter(prefix="/sub", dependencies=[Depends(mutating_router_dep)])

    @sub.get("/op")
    async def op() -> dict[str, bool]:
        return {"ok": True}

    app = FastAPI()
    app.include_router(sub, prefix="/v1")

    with TestClient(app) as client:
        assert client.get("/v1/sub/op").status_code == 200
        assert events == ["router"]

        eff_dep = _find_effective_dependant(app, "/v1/sub/op")
        plan = eff_dep._runtime_cache.solve_plan
        assert isinstance(plan, _CompiledSolvePlan)
        assert plan.untracked_lists == ()
        target_holder.append(eff_dep)

        events.clear()
        should_mutate = True
        assert client.get("/v1/sub/op").status_code == 200
        assert events == ["router", "injected"]
