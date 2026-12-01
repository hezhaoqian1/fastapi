import gc
import weakref
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Query, Security
from fastapi.dependencies import models as dep_models
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient


def _get_route_dependant(app: FastAPI, path: str) -> Dependant:
    for route in app.routes:
        if isinstance(route, APIRoute) and route.path == path:
            return route.dependant
    raise AssertionError(f"Route {path!r} not found")


def test_compiled_plan_hits_with_zero_untracked_lists_on_security_diamond() -> None:
    app = FastAPI()
    calls: list[str] = []

    async def leaf(scopes: SecurityScopes) -> tuple[str, ...]:
        calls.append("leaf")
        return tuple(scopes.scopes)

    async def left(x: Annotated[tuple[str, ...], Depends(leaf)]) -> tuple[str, ...]:
        calls.append("left")
        return x

    async def right(x: Annotated[tuple[str, ...], Depends(leaf)]) -> tuple[str, ...]:
        calls.append("right")
        return x

    @app.get("/diamond")
    async def endpoint(
        a: Annotated[tuple[str, ...], Security(left, scopes=["read"])],
        b: Annotated[tuple[str, ...], Security(right, scopes=["read"])],
    ) -> dict[str, list[str]]:
        return {"a": list(a), "b": list(b)}

    client = TestClient(app)
    r1 = client.get("/diamond")
    assert r1.status_code == 200
    assert r1.json() == {"a": ["read"], "b": ["read"]}
    assert calls == ["leaf", "left", "right"]

    root_dep = _get_route_dependant(app, "/diamond")
    rt = root_dep._runtime_cache
    assert rt is not None
    plan = rt.solve_plan
    assert isinstance(plan, dep_utils._CompiledSolvePlan)
    assert plan.untracked_lists == ()
    assert len(plan.steps) == 3

    calls.clear()
    r2 = client.get("/diamond")
    assert r2.status_code == 200
    assert r2.json() == {"a": ["read"], "b": ["read"]}
    assert calls == ["leaf", "left", "right"]
    assert root_dep._runtime_cache is rt
    assert rt.solve_plan is plan


def test_compiled_plan_invalidates_on_attr_and_list_mutations() -> None:
    app = FastAPI()

    async def dep_v1() -> str:
        return "v1"

    async def dep_v2() -> str:
        return "v2"

    @app.get("/mut")
    async def endpoint(val: Annotated[str, Depends(dep_v1)]) -> dict[str, str]:
        return {"val": val}

    client = TestClient(app)
    assert client.get("/mut").json() == {"val": "v1"}

    root_dep = _get_route_dependant(app, "/mut")
    assert root_dep._runtime_cache is not None
    plan_v1 = root_dep._runtime_cache.solve_plan
    assert isinstance(plan_v1, dep_utils._CompiledSolvePlan)

    # 1. Attribute mutation on child Dependant invalidates plan in O(1)
    root_dep.dependencies[0].call = dep_v2
    assert not dep_utils._plan_is_valid(plan_v1)
    assert client.get("/mut").json() == {"val": "v2"}
    plan_v2 = root_dep._runtime_cache.solve_plan
    assert isinstance(plan_v2, dep_utils._CompiledSolvePlan)
    assert plan_v2 is not plan_v1

    # 2. In-place list mutation on dependencies invalidates plan in O(1)
    side_calls: list[str] = []

    async def extra_dep() -> None:
        side_calls.append("extra")

    root_dep.dependencies.append(Dependant(call=extra_dep, path="/mut"))
    assert not dep_utils._plan_is_valid(plan_v2)
    assert client.get("/mut").json() == {"val": "v2"}
    assert side_calls == ["extra"]


def test_compiled_plan_mid_request_ast_mutation_bails_out_same_request() -> None:
    app = FastAPI()
    mutated = False

    async def target_v1() -> str:
        return "old"

    async def target_v2() -> str:
        return "new"

    async def mutator() -> str:
        nonlocal mutated
        if not mutated:
            mutated = True
            root_dep = _get_route_dependant(app, "/mid-ast")
            root_dep.dependencies[1].call = target_v2
        return "ok"

    @app.get("/mid-ast")
    async def endpoint(
        first: Annotated[str, Depends(mutator)],
        second: Annotated[str, Depends(target_v1)],
    ) -> dict[str, str]:
        return {"first": first, "second": second}

    client = TestClient(app)
    r1 = client.get("/mid-ast")
    assert r1.status_code == 200
    assert r1.json() == {"first": "ok", "second": "new"}

    r2 = client.get("/mid-ast")
    assert r2.status_code == 200
    assert r2.json() == {"first": "ok", "second": "new"}


def test_compiled_plan_diamond_clone_descendant_list_mutation_invalidates() -> None:
    app = FastAPI()

    async def leaf() -> str:
        return "leaf"

    async def mid(x: Annotated[str, Depends(leaf)]) -> str:
        return x

    @app.get("/sec-clone")
    async def endpoint(
        a: Annotated[str, Security(mid, scopes=["a"])],
        b: Annotated[str, Security(mid, scopes=["b"])],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    client = TestClient(app)
    assert client.get("/sec-clone").json() == {"a": "leaf", "b": "leaf"}

    root_dep = _get_route_dependant(app, "/sec-clone")
    assert root_dep._runtime_cache is not None
    plan = root_dep._runtime_cache.solve_plan
    assert isinstance(plan, dep_utils._CompiledSolvePlan)

    # Mutate the deduplicated second branch's descendant list to add a SecurityScopes dep
    seen_scopes: list[list[str]] = []

    async def scope_reader(scopes: SecurityScopes) -> str:
        seen_scopes.append(list(scopes.scopes))
        return "scoped"

    second_mid = root_dep.dependencies[1]
    second_mid.dependencies.append(
        dep_utils.get_dependant(
            path="/sec-clone",
            call=scope_reader,
            parent_oauth_scopes=list(second_mid.own_oauth_scopes or []),
        )
    )
    assert not dep_utils._plan_is_valid(plan)
    assert client.get("/sec-clone").json() == {"a": "leaf", "b": "leaf"}
    assert seen_scopes == [["b"]]


def test_compiled_plan_diamond_last_step_override_mutation_bailout() -> None:
    app = FastAPI()
    events: list[str] = []

    async def spy() -> str:
        events.append("spy")
        return "spy"

    async def child() -> str:
        events.append("real_child")
        return "real"

    async def fake_child(s: Annotated[str, Depends(spy)]) -> str:
        events.append("fake_child")
        return f"fake:{s}"

    async def parent(c: Annotated[str, Depends(child)]) -> str:
        app.dependency_overrides[child] = fake_child
        return f"parent:{c}"

    @app.get("/last-step-bailout")
    async def endpoint(
        d0: Annotated[str, Depends(parent)],
        d1: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"d0": d0, "d1": d1}

    client = TestClient(app)
    r = client.get("/last-step-bailout")
    assert r.status_code == 200
    assert r.json() == {"d0": "parent:real", "d1": "parent:real"}
    # On d1, last-step bailout must re-traverse parent -> child (overridden by
    # fake_child) -> spy even though parent was the final step in plan.steps.
    assert events == ["real_child", "spy"]


def test_compiled_plan_validation_error_bailout_preserves_cache_and_collects_all_errors() -> (
    None
):
    app = FastAPI()
    a_calls = 0

    async def dep_a(x: Annotated[int, Query()]) -> int:
        nonlocal a_calls
        a_calls += 1
        return x

    async def dep_b(bad_b: Annotated[int, Query()]) -> int:
        return bad_b

    async def dep_c(
        a: Annotated[int, Depends(dep_a)],
        bad_c: Annotated[int, Query()],
    ) -> int:
        return a + bad_c

    @app.get("/err-bailout")
    async def endpoint(
        a: Annotated[int, Depends(dep_a)],
        b: Annotated[int, Depends(dep_b)],
        c: Annotated[int, Depends(dep_c)],
    ) -> dict[str, int]:
        return {"a": a, "b": b, "c": c}

    client = TestClient(app)
    # Warm compiled plan
    ok = client.get("/err-bailout?x=1&bad_b=2&bad_c=3")
    assert ok.status_code == 200
    assert ok.json() == {"a": 1, "b": 2, "c": 4}
    assert a_calls == 1

    # Now fail both dep_b and dep_c; dep_a must still run only once!
    a_calls = 0
    bad = client.get("/err-bailout?x=7&bad_b=oops&bad_c=nope")
    assert bad.status_code == 422
    assert a_calls == 1
    locs = [err["loc"] for err in bad.json()["detail"]]
    assert ["query", "bad_b"] in locs
    assert ["query", "bad_c"] in locs


def test_compiled_plan_uncompilable_cases_fall_back_cleanly() -> None:
    app = FastAPI()
    nocache_calls = 0

    async def nocache_dep() -> int:
        nonlocal nocache_calls
        nocache_calls += 1
        return nocache_calls

    async def conc_dep() -> str:
        return "limited"

    parent_calls = 0

    async def cached_parent_with_uncached_child(
        c: Annotated[int, Depends(nocache_dep, use_cache=False)],
    ) -> int:
        nonlocal parent_calls
        parent_calls += 1
        return c

    @app.get("/nocache")
    async def ep_nocache(
        a: Annotated[int, Depends(nocache_dep, use_cache=False)],
        b: Annotated[int, Depends(nocache_dep, use_cache=False)],
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    @app.get("/conc")
    async def ep_conc(
        v: Annotated[str, Depends(conc_dep, max_concurrency=2)],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/cached-parent-uncached-child")
    async def ep_cached_parent(
        p1: Annotated[int, Depends(cached_parent_with_uncached_child, use_cache=True)],
        p2: Annotated[int, Depends(cached_parent_with_uncached_child, use_cache=True)],
    ) -> dict[str, int]:
        return {"p1": p1, "p2": p2, "parent_calls": parent_calls}

    client = TestClient(app)
    assert client.get("/nocache").json() == {"a": 1, "b": 2}
    assert client.get("/nocache").json() == {"a": 3, "b": 4}
    assert client.get("/conc").json() == {"v": "limited"}
    assert client.get("/cached-parent-uncached-child").json() == {
        "p1": 5,
        "p2": 5,
        "parent_calls": 1,
    }
    # Second cached parent re-solved uncached child (nocache_calls == 6)
    assert nocache_calls == 6

    # PR #60 compiles direct use_cache=False plans cleanly
    rt_nc = _get_route_dependant(app, "/nocache")._runtime_cache
    assert rt_nc is not None
    assert isinstance(rt_nc.solve_plan, dep_utils._CompiledSolvePlan)

    # Concurrency-limited & repeated use_cache=True parent with use_cache=False descendant remain uncompilable
    for path in ("/conc", "/cached-parent-uncached-child"):
        rt = _get_route_dependant(app, path)._runtime_cache
        assert rt is not None
        assert isinstance(rt.solve_plan, tuple)
        assert rt.solve_plan[0] is dep_utils._UNCOMPILABLE_PLAN


def test_compiled_plan_unhashable_callable_and_custom_dict_overrides_fallback() -> None:
    class UnhashableDep:
        def __eq__(self, other: object) -> bool:
            return self is other

        async def __call__(self) -> str:
            return "unhashable"

    # Verify _compile_solve_plan returns None (never raises TypeError) on unhashable call
    dep_instance = UnhashableDep()
    root = dep_utils.get_dependant(
        path="/u",
        call=lambda x=Depends(dep_instance): x,
    )
    assert dep_utils._compile_solve_plan(root, None) is None

    # Verify truthy custom dict subclass with len == 0 bypasses compiled plan
    app = FastAPI()

    async def base_dep() -> str:
        return "base"

    async def dyn_override() -> str:
        return "from-custom-dict"

    class DynamicOverrides(dict[Any, Any]):
        def __bool__(self) -> bool:
            return True

        def get(self, key: Any, default: Any = None) -> Any:
            if key is base_dep:
                return dyn_override
            return default

    @app.get("/dd")
    async def ep_dd(v: Annotated[str, Depends(base_dep)]) -> dict[str, str]:
        return {"v": v}

    app.dependency_overrides = DynamicOverrides()
    assert len(app.dependency_overrides) == 0
    client = TestClient(app)
    r = client.get("/dd")
    assert r.status_code == 200
    assert r.json() == {"v": "from-custom-dict"}


def test_compiled_plan_dynamic_apps_do_not_pin_memory() -> None:
    app_refs: list[weakref.ref[FastAPI]] = []
    dep_refs: list[weakref.ref[Any]] = []
    initial_version = dep_models._DEPENDANT_PLAN_VERSION

    for i in range(50):
        sub_app = FastAPI()

        async def _leaf(v: int = i) -> int:
            return v

        async def _mid(x: int = Depends(_leaf)) -> int:
            return x + 1

        @sub_app.get("/dyn")
        async def _ep(y: int = Depends(_mid)) -> dict[str, int]:
            return {"y": y}

        with TestClient(sub_app) as client:
            resp = client.get("/dyn")
            assert resp.status_code == 200
            assert resp.json() == {"y": i + 1}

        route_dep = _get_route_dependant(sub_app, "/dyn")
        assert route_dep._runtime_cache is not None
        assert isinstance(
            route_dep._runtime_cache.solve_plan, dep_utils._CompiledSolvePlan
        )
        app_refs.append(weakref.ref(sub_app))
        dep_refs.append(weakref.ref(_leaf))
        dep_refs.append(weakref.ref(_mid))
        dep_refs.append(weakref.ref(_ep))

    del sub_app, _leaf, _mid, _ep, client, resp, route_dep
    gc.collect()
    gc.collect()

    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in dep_refs if r() is not None) == 0
    # Creating and running 50 normal apps must NEVER bump _DEPENDANT_PLAN_VERSION!
    assert dep_models._DEPENDANT_PLAN_VERSION == initial_version


def test_compiled_plan_falsy_dependency_overrides_provider() -> None:
    import asyncio
    from contextlib import AsyncExitStack

    from starlette.requests import Request

    async def leaf() -> str:
        return "leaf"

    async def endpoint(v: Annotated[str, Depends(leaf)]) -> str:
        return v

    root_dep = dep_utils.get_dependant(path="/falsy-provider", call=endpoint)

    class FalsyProvider:
        dependency_overrides: dict[Any, Any] = {leaf: lambda: "ignored"}

        def __bool__(self) -> bool:
            return False

    async def _run(provider: Any) -> Any:
        async with AsyncExitStack() as inner_stack, AsyncExitStack() as fn_stack:
            scope = {
                "type": "http",
                "method": "GET",
                "path": "/falsy-provider",
                "headers": [],
                "query_string": b"",
                "fastapi_inner_astack": inner_stack,
                "fastapi_function_astack": fn_stack,
            }
            req = Request(scope)
            return await dep_utils.solve_dependencies(
                request=req,
                dependant=root_dep,
                dependency_overrides_provider=provider,
                async_exit_stack=inner_stack,
                embed_body_fields=False,
            )

    for falsy_provider in (False, {}, "", FalsyProvider()):
        solved = asyncio.run(_run(falsy_provider))
        assert solved.errors == []
        assert solved.values == {"v": "leaf"}


def test_compiled_plan_invalidates_on_list_reverse_and_sort() -> None:
    app = FastAPI()
    order: list[str] = []

    async def dep_a() -> str:
        order.append("a")
        return "a"

    async def dep_b() -> str:
        order.append("b")
        return "b"

    @app.get("/order")
    async def endpoint(
        a: Annotated[str, Depends(dep_a)],
        b: Annotated[str, Depends(dep_b)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    client = TestClient(app)
    assert client.get("/order").json() == {"a": "a", "b": "b"}
    assert order == ["a", "b"]

    root_dep = _get_route_dependant(app, "/order")
    assert root_dep._runtime_cache is not None
    plan_v1 = root_dep._runtime_cache.solve_plan
    assert isinstance(plan_v1, dep_utils._CompiledSolvePlan)

    # In-place reverse() must invalidate compiled plan
    order.clear()
    root_dep.dependencies.reverse()
    assert not dep_utils._plan_is_valid(plan_v1)
    assert client.get("/order").json() == {"a": "a", "b": "b"}
    assert order == ["b", "a"]

    # In-place sort() must invalidate compiled plan back to original order
    plan_v2 = root_dep._runtime_cache.solve_plan
    assert isinstance(plan_v2, dep_utils._CompiledSolvePlan)
    order.clear()
    root_dep.dependencies.sort(key=lambda d: d.name or "")
    assert not dep_utils._plan_is_valid(plan_v2)
    assert client.get("/order").json() == {"a": "a", "b": "b"}
    assert order == ["a", "b"]


def test_compiled_plan_equal_but_distinct_parent_descendant_callables() -> None:
    app = FastAPI()
    calls: list[str] = []

    class EqualCallable:
        def __init__(self, label: str) -> None:
            self.label = label

        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqualCallable)

        def __hash__(self) -> int:
            return 42

        async def __call__(self, *args: Any, **kwargs: Any) -> str:
            calls.append(self.label)
            return self.label

    child_call = EqualCallable("child")
    parent_call = EqualCallable("parent")
    assert child_call == parent_call
    assert child_call is not parent_call

    async def parent_wrapper(x: Annotated[str, Depends(child_call)]) -> str:
        return await parent_call(x)

    # Build a Dependant tree where parent_dep.call == child_dep.call (distinct objects)
    root_dep = Dependant(call=lambda v: v, path="/eq")
    child_dep = Dependant(call=child_call, name="c", path="/eq")
    parent_dep = Dependant(
        call=parent_call,
        name="p",
        path="/eq",
        dependencies=[child_dep],
    )
    root_dep.dependencies.append(parent_dep)

    # Must decline compilation and fall back to _solve_dependant
    assert dep_utils._compile_solve_plan(root_dep, None) is None

    import asyncio
    from contextlib import AsyncExitStack

    from starlette.requests import Request

    async def _run() -> Any:
        async with AsyncExitStack() as inner_stack, AsyncExitStack() as fn_stack:
            req = Request(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/eq",
                    "headers": [],
                    "query_string": b"",
                    "fastapi_inner_astack": inner_stack,
                    "fastapi_function_astack": fn_stack,
                }
            )
            return await dep_utils.solve_dependencies(
                request=req,
                dependant=root_dep,
                async_exit_stack=inner_stack,
                embed_body_fields=False,
            )

    solved = asyncio.run(_run())
    assert solved.errors == []
    # Exact parity with _solve_dependant: child populates dependency_cache[ck],
    # so parent hits dependency_cache[ck] and returns "child" without calling parent.
    assert solved.values == {"p": "child"}
    assert calls == ["child"]
    assert parent_wrapper is not None
    assert app is not None


def test_include_router_does_not_invalidate_warmed_compiled_plans() -> None:
    from fastapi import APIRouter

    app1 = FastAPI()

    async def dep1() -> str:
        return "ok"

    @app1.get("/warm")
    async def ep1(v: Annotated[str, Depends(dep1)]) -> dict[str, str]:
        return {"v": v}

    client1 = TestClient(app1)
    assert client1.get("/warm").json() == {"v": "ok"}

    root_dep = _get_route_dependant(app1, "/warm")
    assert root_dep._runtime_cache is not None
    plan = root_dep._runtime_cache.solve_plan
    assert isinstance(plan, dep_utils._CompiledSolvePlan)
    ver_before = dep_models._DEPENDANT_PLAN_VERSION

    # Building another app via include_router must NOT bump _DEPENDANT_PLAN_VERSION
    app2 = FastAPI()
    router = APIRouter(prefix="/v1")

    @router.get("/other")
    async def ep2(v: Annotated[str, Depends(dep1)]) -> dict[str, str]:
        return {"v": v}

    app2.include_router(router)
    assert dep_models._DEPENDANT_PLAN_VERSION == ver_before
    assert dep_utils._plan_is_valid(plan)
