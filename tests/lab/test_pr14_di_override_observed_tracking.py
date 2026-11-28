"""Semantic lock & red-to-green verification suite for PR #14.

Locks invariants for O(|V_route|) observed-key override tracking and O(1) active
call-stack cycle detection in `fastapi/dependencies/utils.py`:
1. Deterministic O(1)-in-K proof via `CountingOverridesMapping` (2,000 unrelated
   overrides; forbids `__iter__`/`keys`/`items`/`values`/`copy` and bounds lookups).
2. Mid-request override mutations (`_MISSING -> fake`, `fake1 -> fake2`,
   `fake -> _MISSING`, child mutating parent/self, unrelated override mutation
   preserving diamond short-circuit, `overrides.clear()`, `{}` -> `{leaf: fake}`,
   overridden parent clearing overrides mid-subtree before sibling visit).
3. ABA mutations (`_MISSING -> fake -> _MISSING`, `fake1 -> fake2 -> fake1`).
4. `MappingProxyType`, `ChainMap`, and pre-populated `dependency_cache`.
5. `use_cache=False` descendant inside an overridden diamond, F4 (`yield` overridden
   by plain callable), and `SecurityScopes` scope-isolated overrides.
6. Cycle detection parity: indirect `A -> B -> C` with `overrides[C] = A` exact
   message, self-override wrapper cycle, distinct callables with `__eq__ == True`
   not falsely tripping cycle detection, non-empty `_call_stack=(fn,)` passed
   directly to `solve_dependencies()`, and clean `active_stack`/`active_ids`
   unwind on exceptions.
"""

from collections import ChainMap
from collections.abc import Callable, Iterator, Mapping
from contextlib import AsyncExitStack
from types import MappingProxyType
from typing import Annotated, Any

import anyio
import pytest
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
)
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.utils import get_dependant, solve_dependencies
from fastapi.exceptions import FastAPIError
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient


class CountingOverridesMapping(Mapping[Any, Any]):
    """Read-only Mapping that fails on O(K) iteration/copy and counts key lookups."""

    def __init__(self, data: dict[Any, Any]) -> None:
        self._data = data
        self.get_calls = 0
        self.getitem_calls = 0

    def __getitem__(self, key: Any) -> Any:
        self.getitem_calls += 1
        return self._data[key]

    def get(self, key: Any, default: Any = None) -> Any:
        self.get_calls += 1
        return self._data.get(key, default)

    def __iter__(self) -> Iterator[Any]:
        raise AssertionError(
            "O(K) __iter__() must not be called on dependency_overrides"
        )

    def keys(self) -> Any:
        raise AssertionError("O(K) keys() must not be called on dependency_overrides")

    def items(self) -> Any:
        raise AssertionError("O(K) items() must not be called on dependency_overrides")

    def values(self) -> Any:
        raise AssertionError("O(K) values() must not be called on dependency_overrides")

    def copy(self) -> Any:
        raise AssertionError("O(K) copy() must not be called on dependency_overrides")

    def __len__(self) -> int:
        return len(self._data)

    @property
    def total_lookups(self) -> int:
        return self.get_calls + self.getitem_calls


class _OverridesProvider:
    def __init__(self, overrides: Mapping[Any, Any]) -> None:
        self.dependency_overrides = overrides


def _make_unrelated_overrides(count: int) -> dict[Any, Any]:
    out: dict[Any, Any] = {}
    for idx in range(count):

        def _dummy(_i: int = idx) -> int:
            return _i

        out[_dummy] = _dummy
    return out


def _make_http_request(
    *,
    path: str = "/",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    path_params: dict[str, Any] | None = None,
    request_stack: AsyncExitStack,
    function_stack: AsyncExitStack,
) -> Request:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "query_string": query_string,
        "headers": headers if headers is not None else [],
        "path_params": path_params if path_params is not None else {},
        "fastapi_inner_astack": request_stack,
        "fastapi_function_astack": function_stack,
    }
    return Request(scope)


def _build_diamond(
    *,
    depth: int,
    leaf: Callable[..., Any],
    counts: dict[str, int] | None = None,
) -> Callable[..., Any]:
    current: Callable[..., Any] = leaf
    for level in range(depth - 1, -1, -1):
        child = current
        key = f"L{level}"

        async def _layer(
            left: Annotated[Any, Depends(child)],
            right: Annotated[Any, Depends(child)],
            _key: str = key,
        ) -> tuple[Any, Any]:
            if counts is not None:
                counts[_key] = counts.get(_key, 0) + 1
            return (left, right)

        _layer.__name__ = f"pr14_diamond_{level}"
        current = _layer
    return current


# ---------------------------------------------------------------------------
# 1. Deterministic O(1)-in-K Proof (2,000 unrelated overrides, zero full scan)
# ---------------------------------------------------------------------------


def test_red_to_green_o1_in_k_no_full_scan_or_copy_linear_and_diamond_2000_overrides() -> (
    None
):
    # Linear depth-15 chain with 2,000 unrelated overrides (0 matching)
    async def lin_leaf(
        item_id: int,
        q: Annotated[str, Query()] = "ok",
        x_tenant: Annotated[str, Header()] = "acme",
    ) -> str:
        return f"{item_id}:{q}:{x_tenant}"

    current: Callable[..., Any] = lin_leaf
    for idx in range(14, 0, -1):
        prev = current

        async def _lin_layer(val: Annotated[str, Depends(prev)]) -> str:
            return val

        _lin_layer.__name__ = f"lin_{idx}"
        current = _lin_layer

    async def lin_endpoint(val: Annotated[str, Depends(current)]) -> dict[str, str]:
        return {"val": val}

    lin_dep = get_dependant(path="/items/{item_id}", call=lin_endpoint)

    # Diamond depth-6 with 2,000 unrelated overrides + 1 matched override on leaf
    diamond_counts: dict[str, int] = {}

    async def d_leaf() -> str:
        diamond_counts["orig_leaf"] = diamond_counts.get("orig_leaf", 0) + 1
        return "orig"

    async def d_fake_leaf() -> str:
        diamond_counts["fake_leaf"] = diamond_counts.get("fake_leaf", 0) + 1
        return "fake"

    d_top = _build_diamond(depth=6, leaf=d_leaf, counts=diamond_counts)

    async def d_endpoint(
        a: Annotated[Any, Depends(d_top)],
        b: Annotated[Any, Depends(d_top)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    d_dep = get_dependant(path="/diamond", call=d_endpoint)

    unrelated = _make_unrelated_overrides(2000)

    async def _run() -> None:
        # Case A: Linear depth-15 with 2,000 unrelated overrides -> <= 15 lookups!
        lin_map = CountingOverridesMapping(dict(unrelated))
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/items/42",
                query_string=b"q=hi",
                headers=[(b"x-tenant", b"lab")],
                path_params={"item_id": "42"},
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=lin_dep,
                dependency_overrides_provider=_OverridesProvider(lin_map),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved.values == {"val": "42:hi:lab"}
            # Strictly O(|V_route|) = 15 nodes, NOT 2,000!
            assert lin_map.total_lookups == 15

        # Case B: Depth-6 diamond (7 unique nodes, 128 paths) with 2,000 unrelated
        # overrides + 1 matching override -> still O(|V_route|^2) max, NEVER O(K)!
        d_data = dict(unrelated)
        d_data[d_leaf] = d_fake_leaf
        d_map = CountingOverridesMapping(d_data)
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/diamond",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_d = await solve_dependencies(
                request=req,
                dependant=d_dep,
                dependency_overrides_provider=_OverridesProvider(d_map),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_d.errors == []
            assert solved_d.values["a"] is solved_d.values["b"]
            node = solved_d.values["a"]
            for _ in range(6):
                node = node[0]
            assert node == "fake"
            assert diamond_counts.get("orig_leaf", 0) == 0
            assert diamond_counts["fake_leaf"] == 1
            for lvl in range(6):
                assert diamond_counts[f"L{lvl}"] == 1
            # 7 unique nodes; even with dirty checks on each verified hit, total
            # lookups stay tiny (<< 100), nowhere near K = 2,000.
            assert d_map.total_lookups <= 80

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 2. Mid-Request Mutations & Unrelated Override Short-Circuit Preservation
# ---------------------------------------------------------------------------


def test_mid_request_observed_leaf_transitions_missing_fake1_fake2_missing() -> None:
    app = FastAPI()
    events: list[str] = []

    def sub_orig() -> str:
        events.append("sub_orig")
        return "orig-sub"

    def sub_fake1() -> str:
        events.append("sub_fake1")
        return "fake1-sub"

    def sub_fake2() -> str:
        events.append("sub_fake2")
        return "fake2-sub"

    def leaf(s: Annotated[str, Depends(sub_orig)]) -> str:
        events.append("leaf_orig")
        return f"leaf:{s}"

    def fake1(s: Annotated[str, Depends(sub_fake1)]) -> str:
        events.append("fake1")
        return f"f1:{s}"

    def fake2(s: Annotated[str, Depends(sub_fake2)]) -> str:
        events.append("fake2")
        return f"f2:{s}"

    def parent(v: Annotated[str, Depends(leaf)]) -> str:
        events.append("parent")
        return f"p:{v}"

    def dummy() -> str:
        return "dummy"

    def step_to_fake1() -> str:
        app.dependency_overrides[leaf] = fake1
        return "to_f1"

    def step_to_fake2() -> str:
        app.dependency_overrides[leaf] = fake2
        return "to_f2"

    def step_to_missing() -> str:
        del app.dependency_overrides[leaf]
        return "to_missing"

    # Case 2a: _MISSING -> fake1 -> fake2 -> _MISSING within a single request
    @app.get("/transitions")
    def ep_transitions(
        p0: Annotated[str, Depends(parent)],
        _s1: Annotated[str, Depends(step_to_fake1)],
        p1: Annotated[str, Depends(parent)],
        _s2: Annotated[str, Depends(step_to_fake2)],
        p2: Annotated[str, Depends(parent)],
        _s3: Annotated[str, Depends(step_to_missing)],
        p3: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1, "p2": p2, "p3": p3}

    # Case 2b: fake -> _MISSING after starting with leaf=fake1 (so sub_orig never ran yet)
    @app.get("/fake-to-missing")
    def ep_fake_to_missing(
        p0: Annotated[str, Depends(parent)],
        _s3: Annotated[str, Depends(step_to_missing)],
        p1: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1}

    client = TestClient(app)

    app.dependency_overrides[dummy] = lambda: "mock-dummy"
    try:
        events.clear()
        r1 = client.get("/transitions")
        assert r1.status_code == 200
        # p0 runs orig -> parent; p1 must recurse into fake1 -> sub_fake1;
        # p2 must recurse into fake2 -> sub_fake2; p3 recurses into orig (already cached)
        assert "sub_orig" in events
        assert "sub_fake1" in events
        assert "sub_fake2" in events
    finally:
        app.dependency_overrides.clear()

    app.dependency_overrides[dummy] = lambda: "mock-dummy"
    app.dependency_overrides[leaf] = fake1
    try:
        events.clear()
        r2 = client.get("/fake-to-missing")
        assert r2.status_code == 200
        assert "sub_fake1" in events
        assert "sub_orig" in events
    finally:
        app.dependency_overrides.clear()


def test_mid_request_child_b_mutates_parent_a_and_self_b_caught_on_branch2() -> None:
    # 2a. Child B mutates overrides[A] = fake_A -> Branch 2 catches fake_A's sub-dep
    app_a = FastAPI()
    events_a: list[str] = []

    def fake_a_sub() -> str:
        events_a.append("fake_a_sub")
        return "fas"

    def fake_a(s: Annotated[str, Depends(fake_a_sub)]) -> str:
        events_a.append("fake_a")
        return f"fa:{s}"

    def dep_b_mut_a() -> str:
        events_a.append("dep_b_mut_a")
        app_a.dependency_overrides[dep_a] = fake_a
        return "b"

    def dep_a(b: Annotated[str, Depends(dep_b_mut_a)]) -> str:
        events_a.append("dep_a")
        return f"a:{b}"

    def dummy_a() -> str:
        return "dummy"

    @app_a.get("/child-mut-parent")
    def ep_child_mut_parent(
        a1: Annotated[str, Depends(dep_a)],
        a2: Annotated[str, Depends(dep_a)],
        _d: Annotated[str, Depends(dummy_a)],
    ) -> dict[str, str]:
        return {"a1": a1, "a2": a2}

    app_a.dependency_overrides[dummy_a] = lambda: "mock"
    try:
        r_a = TestClient(app_a).get("/child-mut-parent")
        assert r_a.status_code == 200
        assert "fake_a_sub" in events_a
    finally:
        app_a.dependency_overrides.clear()

    # 2b. Child B mutates overrides[B] = fake_B -> Branch 2 hitting A catches fake_B's sub-dep
    app_b = FastAPI()
    events_b: list[str] = []

    def fake_b_sub() -> str:
        events_b.append("fake_b_sub")
        return "fbs"

    def fake_b(s: Annotated[str, Depends(fake_b_sub)]) -> str:
        events_b.append("fake_b")
        return f"fb:{s}"

    def dep_b_mut_self() -> str:
        events_b.append("dep_b_mut_self")
        app_b.dependency_overrides[dep_b_mut_self] = fake_b
        return "b"

    def dep_a2(b: Annotated[str, Depends(dep_b_mut_self)]) -> str:
        events_b.append("dep_a2")
        return f"a2:{b}"

    def dummy_b() -> str:
        return "dummy"

    @app_b.get("/child-mut-self")
    def ep_child_mut_self(
        a1: Annotated[str, Depends(dep_a2)],
        a2: Annotated[str, Depends(dep_a2)],
        _d: Annotated[str, Depends(dummy_b)],
    ) -> dict[str, str]:
        return {"a1": a1, "a2": a2}

    app_b.dependency_overrides[dummy_b] = lambda: "mock"
    try:
        r_b = TestClient(app_b).get("/child-mut-self")
        assert r_b.status_code == 200
        assert "fake_b_sub" in events_b
    finally:
        app_b.dependency_overrides.clear()


def test_red_to_green_unrelated_override_mutation_preserves_diamond_short_circuit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    counts: dict[str, int] = {}

    async def leaf() -> str:
        counts["leaf"] = counts.get("leaf", 0) + 1
        return "leaf"

    top = _build_diamond(depth=6, leaf=leaf, counts=counts)

    def unrelated_a() -> str:
        return "ua"

    def unrelated_b() -> str:
        return "ub"

    def mutate_unrelated() -> str:
        app.dependency_overrides[unrelated_b] = lambda: "mock-ub"
        return "mutated"

    @app.get("/unrelated-mut")
    async def ep(
        d1: Annotated[Any, Depends(top)],
        _m: Annotated[str, Depends(mutate_unrelated)],
        d2: Annotated[Any, Depends(top)],
    ) -> dict[str, bool]:
        return {"same": d1 is d2}

    client = TestClient(app)
    app.dependency_overrides[unrelated_a] = lambda: "mock-ua"
    try:
        # Warm runtime caches once
        assert client.get("/unrelated-mut").status_code == 200
        app.dependency_overrides.pop(unrelated_b, None)

        solve_calls = 0
        orig_solve = dep_utils._solve_dependant

        async def counted_solve(*args: Any, **kwargs: Any) -> Any:
            nonlocal solve_calls
            solve_calls += 1
            return await orig_solve(*args, **kwargs)

        monkeypatch.setattr(dep_utils, "_solve_dependant", counted_solve)

        counts.clear()
        resp = client.get("/unrelated-mut")
        assert resp.status_code == 200
        assert resp.json() == {"same": True}
        assert counts["leaf"] == 1
        for lvl in range(6):
            assert counts[f"L{lvl}"] == 1
        # Root (1) + 6 diamond layers (6) = 7 `_solve_dependant` calls total!
        # (leaf and mutate_unrelated are `has_no_inputs` leaves; d2 MUST short-circuit
        # without re-recursing through the 6 diamond layers!)
        assert solve_calls == 7
    finally:
        app.dependency_overrides.clear()


def test_overrides_clear_and_empty_to_nonempty_and_overridden_parent_mid_subtree_clear() -> (
    None
):
    # 2c. {} -> {leaf: fake} mid-request
    app_e2n = FastAPI()
    e2n_events: list[str] = []

    def e2n_leaf() -> str:
        e2n_events.append("orig_leaf")
        return "orig"

    def e2n_fake_sub() -> str:
        e2n_events.append("fake_sub")
        return "fs"

    def e2n_fake(s: Annotated[str, Depends(e2n_fake_sub)]) -> str:
        e2n_events.append("fake_leaf")
        return f"fake:{s}"

    def e2n_parent(v: Annotated[str, Depends(e2n_leaf)]) -> str:
        return f"p:{v}"

    def install_leaf() -> str:
        app_e2n.dependency_overrides[e2n_leaf] = e2n_fake
        return "installed"

    @app_e2n.get("/e2n")
    def ep_e2n(
        p1: Annotated[str, Depends(e2n_parent)],
        _i: Annotated[str, Depends(install_leaf)],
        p2: Annotated[str, Depends(e2n_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    try:
        r_e2n = TestClient(app_e2n).get("/e2n")
        assert r_e2n.status_code == 200
        assert "fake_sub" in e2n_events
    finally:
        app_e2n.dependency_overrides.clear()

    # 2d. overrides.clear() mid-request inside overridden parent BEFORE another child runs:
    # fake_parent -> (clear_ovr, sibling_after_clear); second visit to parent MUST NOT
    # short-circuit in the `if not overrides:` branch and MUST run real_sub!
    app_clr = FastAPI()
    clr_events: list[str] = []

    def real_sub() -> str:
        clr_events.append("real_sub")
        return "real-sub"

    def real_parent(s: Annotated[str, Depends(real_sub)]) -> str:
        clr_events.append("real_parent")
        return f"real:{s}"

    def clear_ovr() -> str:
        clr_events.append("clear_ovr")
        app_clr.dependency_overrides.clear()
        return "cleared"

    def sibling_after_clear() -> str:
        clr_events.append("sibling_after_clear")
        return "after"

    def fake_parent(
        _c: Annotated[str, Depends(clear_ovr)],
        _s: Annotated[str, Depends(sibling_after_clear)],
    ) -> str:
        clr_events.append("fake_parent")
        return "fake"

    @app_clr.get("/mid-subtree-clear")
    def ep_mid_subtree_clear(
        p1: Annotated[str, Depends(real_parent)],
        p2: Annotated[str, Depends(real_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    app_clr.dependency_overrides[real_parent] = fake_parent
    try:
        r_clr = TestClient(app_clr).get("/mid-subtree-clear")
        assert r_clr.status_code == 200
        assert clr_events == [
            "clear_ovr",
            "sibling_after_clear",
            "fake_parent",
            "real_sub",
        ]
    finally:
        app_clr.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 3. ABA Mutations (_MISSING -> fake -> _MISSING and fake1 -> fake2 -> fake1)
# ---------------------------------------------------------------------------


def test_aba_mutations_missing_fake_missing_and_fake1_fake2_fake1() -> None:
    # 3a. _MISSING -> fake -> _MISSING (both without and with intermediate visit)
    app1 = FastAPI()
    ev1: list[str] = []

    def sub_orig() -> str:
        ev1.append("sub_orig")
        return "orig"

    def leaf(s: Annotated[str, Depends(sub_orig)]) -> str:
        ev1.append("leaf")
        return f"l:{s}"

    def sub_f1() -> str:
        ev1.append("sub_f1")
        return "f1"

    def fake1(s: Annotated[str, Depends(sub_f1)]) -> str:
        ev1.append("fake1")
        return f"f1:{s}"

    def sub_f2() -> str:
        ev1.append("sub_f2")
        return "f2"

    def fake2(s: Annotated[str, Depends(sub_f2)]) -> str:
        ev1.append("fake2")
        return f"f2:{s}"

    def parent(v: Annotated[str, Depends(leaf)]) -> str:
        ev1.append("parent")
        return f"p:{v}"

    def set_f1() -> str:
        app1.dependency_overrides[leaf] = fake1
        return "f1"

    def set_f2() -> str:
        app1.dependency_overrides[leaf] = fake2
        return "f2"

    def del_leaf() -> str:
        app1.dependency_overrides.pop(leaf, None)
        return "del"

    def dummy() -> str:
        return "dummy"

    @app1.get("/aba-missing-intermediate")
    def ep_aba_missing(
        p0: Annotated[str, Depends(parent)],
        _1: Annotated[str, Depends(set_f1)],
        p1: Annotated[str, Depends(parent)],
        _2: Annotated[str, Depends(del_leaf)],
        p2: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1, "p2": p2}

    @app1.get("/aba-f1-f2-f1")
    def ep_aba_f1_f2_f1(
        p0: Annotated[str, Depends(parent)],
        _1: Annotated[str, Depends(set_f2)],
        p1: Annotated[str, Depends(parent)],
        _2: Annotated[str, Depends(set_f1)],
        p2: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1, "p2": p2}

    # Same ABA without intermediate visit: fake1 -> fake2 -> fake1
    @app1.get("/aba-f1-f2-f1-direct")
    def ep_aba_f1_f2_f1_direct(
        p0: Annotated[str, Depends(parent)],
        _1: Annotated[str, Depends(set_f2)],
        _2: Annotated[str, Depends(set_f1)],
        p1: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1}

    client = TestClient(app1)

    app1.dependency_overrides[dummy] = lambda: "mock"
    try:
        ev1.clear()
        r1 = client.get("/aba-missing-intermediate")
        assert r1.status_code == 200
        assert "sub_orig" in ev1
        assert "sub_f1" in ev1
    finally:
        app1.dependency_overrides.clear()

    # fake1 -> p0 -> fake2 -> p1 -> fake1 -> p2 (with fake1 having an uncached sub-dep
    # to prove p2 truly recursed back into fake1!)
    uncached_f1_runs = 0

    def uncached_sub_f1() -> int:
        nonlocal uncached_f1_runs
        uncached_f1_runs += 1
        return uncached_f1_runs

    def fake1_uncached(
        n: Annotated[int, Depends(uncached_sub_f1, use_cache=False)],
    ) -> str:
        ev1.append(f"fake1_u:{n}")
        return f"f1u:{n}"

    def set_f1_u() -> str:
        app1.dependency_overrides[leaf] = fake1_uncached
        return "f1u"

    @app1.get("/aba-f1-f2-f1-probe")
    def ep_aba_probe(
        p0: Annotated[str, Depends(parent)],
        _1: Annotated[str, Depends(set_f2)],
        p1: Annotated[str, Depends(parent)],
        _2: Annotated[str, Depends(set_f1_u)],
        p2: Annotated[str, Depends(parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1, "p2": p2}

    app1.dependency_overrides[dummy] = lambda: "mock"
    app1.dependency_overrides[leaf] = fake1
    try:
        ev1.clear()
        r2 = client.get("/aba-f1-f2-f1")
        assert r2.status_code == 200
        assert "sub_f1" in ev1
        assert "sub_f2" in ev1

        ev1.clear()
        r3 = client.get("/aba-f1-f2-f1-direct")
        assert r3.status_code == 200
        assert "sub_f1" in ev1
        assert "sub_f2" not in ev1
    finally:
        app1.dependency_overrides.clear()

    app1.dependency_overrides[dummy] = lambda: "mock"
    app1.dependency_overrides[leaf] = fake1_uncached
    try:
        ev1.clear()
        uncached_f1_runs = 0
        r4 = client.get("/aba-f1-f2-f1-probe")
        assert r4.status_code == 200
        assert "sub_f2" in ev1
        assert uncached_f1_runs == 2
    finally:
        app1.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 4. MappingProxyType, ChainMap, and pre-populated dependency_cache
# ---------------------------------------------------------------------------


def test_mapping_proxy_chainmap_and_prepopulated_dependency_cache() -> None:
    calls = {"orig": 0, "ovr": 0}

    def leaf(
        count: Annotated[int, Query(gt=0)],
        response: Response,
        bg: BackgroundTasks,
    ) -> str:
        calls["orig"] += 1
        return f"orig:{count}:{response}:{bg}"

    def ovr_leaf(
        count: Annotated[int, Query(gt=0)],
        response: Response,
        bg: BackgroundTasks,
    ) -> str:
        calls["ovr"] += 1
        return f"ovr:{count}:{response}:{bg}"

    def parent(v: Annotated[str, Depends(leaf)]) -> str:
        return f"p:{v}"

    def endpoint(
        p1: Annotated[str, Depends(parent)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    dep = get_dependant(path="/direct", call=endpoint)
    parent_key = (parent, (), "")
    leaf_key = (leaf, (), "")

    async def _run() -> None:
        # 4a. MappingProxyType + ChainMap with 500 unrelated entries
        unrelated = _make_unrelated_overrides(500)
        backing: dict[Any, Any] = {**unrelated, leaf: ovr_leaf}
        chain_front: dict[Any, Any] = {}
        chain_map: ChainMap[Any, Any] = ChainMap(chain_front, backing)

        for mapping in (MappingProxyType(backing), chain_map):
            calls["orig"] = 0
            calls["ovr"] = 0
            async with (
                AsyncExitStack() as req_stack,
                AsyncExitStack() as fn_stack,
            ):
                req = _make_http_request(
                    path="/direct",
                    query_string=b"count=7",
                    request_stack=req_stack,
                    function_stack=fn_stack,
                )
                solved = await solve_dependencies(
                    request=req,
                    dependant=dep,
                    dependency_overrides_provider=_OverridesProvider(mapping),
                    async_exit_stack=req_stack,
                    embed_body_fields=False,
                )
                assert solved.errors == []
                assert solved.values["p1"] == solved.values["p2"]
                assert solved.values["p1"].startswith("p:ovr:7:")
                assert calls == {"orig": 0, "ovr": 1}

        # 4b. ChainMap mid-request front-layer override mutation
        cm_events: list[str] = []

        def cm_leaf() -> str:
            cm_events.append("orig")
            return "orig"

        def cm_ovr1_sub() -> str:
            cm_events.append("ovr1_sub")
            return "1"

        def cm_ovr1(s: Annotated[str, Depends(cm_ovr1_sub)]) -> str:
            return f"o1:{s}"

        def cm_ovr2_sub() -> str:
            cm_events.append("ovr2_sub")
            return "2"

        def cm_ovr2(s: Annotated[str, Depends(cm_ovr2_sub)]) -> str:
            return f"o2:{s}"

        def cm_parent(v: Annotated[str, Depends(cm_leaf)]) -> str:
            return f"p:{v}"

        front: dict[Any, Any] = {}
        back: dict[Any, Any] = {cm_leaf: cm_ovr1}
        cm: ChainMap[Any, Any] = ChainMap(front, back)

        def cm_mutator() -> str:
            front[cm_leaf] = cm_ovr2
            return "mut"

        def cm_ep(
            a: Annotated[str, Depends(cm_parent)],
            _m: Annotated[str, Depends(cm_mutator)],
            b: Annotated[str, Depends(cm_parent)],
        ) -> dict[str, str]:
            return {"a": a, "b": b}

        cm_dep = get_dependant(path="/cm", call=cm_ep)
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/cm",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_cm = await solve_dependencies(
                request=req,
                dependant=cm_dep,
                dependency_overrides_provider=_OverridesProvider(cm),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_cm.errors == []
            assert "ovr1_sub" in cm_events
            assert "ovr2_sub" in cm_events

        # 4c. Pre-populated dependency_cache with non-empty overrides STILL validates
        # params & materializes lazy Response/BackgroundTasks (no false short-circuit)
        calls["orig"] = 0
        calls["ovr"] = 0
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            bad_req = _make_http_request(
                path="/direct",
                query_string=b"count=bad",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_bad = await solve_dependencies(
                request=bad_req,
                dependant=dep,
                dependency_overrides_provider=_OverridesProvider(backing),
                dependency_cache={parent_key: "preset-p", leaf_key: "preset-leaf"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert len(solved_bad.errors) >= 1
            assert solved_bad.errors[0]["loc"] == ("query", "count")
            assert calls == {"orig": 0, "ovr": 0}

        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            good_req = _make_http_request(
                path="/direct",
                query_string=b"count=9",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_good = await solve_dependencies(
                request=good_req,
                dependant=dep,
                response=None,
                background_tasks=None,
                dependency_overrides_provider=_OverridesProvider(backing),
                dependency_cache={parent_key: "preset-p", leaf_key: "preset-leaf"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_good.errors == []
            assert solved_good.values == {"p1": "preset-p", "p2": "preset-p"}
            assert solved_good._response is not None
            assert solved_good.background_tasks is not None
            assert calls == {"orig": 0, "ovr": 0}

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 5. use_cache=False in overridden diamond, F4 yield->plain, SecurityScopes
# ---------------------------------------------------------------------------


def test_uncached_descendant_in_overridden_diamond_f4_and_security_scopes() -> None:
    app = FastAPI()

    # 5a. use_cache=False descendant inside an overridden diamond
    counts = {"uncached": 0, "mid": 0}

    def uncached_leaf() -> int:
        counts["uncached"] += 1
        return counts["uncached"]

    def orig_mid() -> str:
        return "orig-mid"

    def ovr_mid(u: Annotated[int, Depends(uncached_leaf, use_cache=False)]) -> str:
        counts["mid"] += 1
        return f"mid:{u}"

    def branch_l(m: Annotated[str, Depends(orig_mid)]) -> str:
        return f"l:{m}"

    def branch_r(m: Annotated[str, Depends(orig_mid)]) -> str:
        return f"r:{m}"

    @app.get("/uncached-in-ovr-diamond")
    def ep_uncached_diamond(
        l1: Annotated[str, Depends(branch_l)],
        r1: Annotated[str, Depends(branch_r)],
        l2: Annotated[str, Depends(branch_l)],
    ) -> dict[str, str]:
        return {"l1": l1, "r1": r1, "l2": l2}

    # 5b. F4: yield overridden by plain callable preserves computed scope
    class Session:
        def __init__(self, idx: int) -> None:
            self.idx = idx

    def yield_db() -> Iterator[Session]:
        yield Session(0)

    f4_calls = 0

    def plain_db() -> Session:
        nonlocal f4_calls
        f4_calls += 1
        return Session(f4_calls)

    @app.get("/f4")
    def ep_f4(
        s_def: Annotated[Session, Depends(yield_db)],
        s_req: Annotated[Session, Depends(yield_db, scope="request")],
        s_fn: Annotated[Session, Depends(yield_db, scope="function")],
    ) -> dict[str, Any]:
        return {
            "def_is_req": s_def is s_req,
            "def_is_not_fn": s_def is not s_fn,
            "indices": [s_def.idx, s_req.idx, s_fn.idx],
        }

    # 5c. SecurityScopes scope-isolated overrides
    seen_scopes: list[list[str]] = []

    def sec_leaf() -> str:
        return "orig"

    def sec_mid(v: Annotated[str, Depends(sec_leaf)]) -> str:
        return f"m:{v}"

    def ovr_sec_leaf(scopes: SecurityScopes) -> str:
        seen_scopes.append(list(scopes.scopes))
        return ",".join(scopes.scopes)

    @app.get("/sec-ovr")
    def ep_sec_ovr(
        a: Annotated[str, Security(sec_mid, scopes=["read"])],
        b: Annotated[str, Security(sec_mid, scopes=["write"])],
        c: Annotated[str, Security(sec_mid, scopes=["read"])],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c}

    client = TestClient(app)

    app.dependency_overrides[orig_mid] = ovr_mid
    app.dependency_overrides[yield_db] = plain_db
    app.dependency_overrides[sec_leaf] = ovr_sec_leaf
    try:
        r_u = client.get("/uncached-in-ovr-diamond")
        assert r_u.status_code == 200
        # orig_mid is cached (runs 1x), but uncached_leaf runs on every visit (3x: l1, r1, l2)!
        assert counts["mid"] == 1
        assert counts["uncached"] == 3

        r_f4 = client.get("/f4")
        assert r_f4.status_code == 200
        assert r_f4.json() == {
            "def_is_req": True,
            "def_is_not_fn": True,
            "indices": [1, 1, 2],
        }
        assert f4_calls == 2

        r_sec = client.get("/sec-ovr")
        assert r_sec.status_code == 200
        assert r_sec.json() == {"a": "m:read", "b": "m:write", "c": "m:read"}
        # ["read"] runs once and short-circuits on `c`; ["write"] runs separately
        assert seen_scopes == [["read"], ["write"]]
    finally:
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 6. Cycle Detection Parity (exact message, wrapper, __eq__, _call_stack, unwind)
# ---------------------------------------------------------------------------


def test_cycle_detection_parity_indirect_wrapper_eq_call_stack_and_exception_unwind() -> (
    None
):
    # 6a. Indirect override cycle A -> B -> C with overrides[C] = A (exact message)
    app_ind = FastAPI()

    def dep_c() -> str:
        return "c"

    def dep_b(c: Annotated[str, Depends(dep_c)]) -> str:
        return f"b:{c}"

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        return f"a:{b}"

    @app_ind.get("/indirect-cycle")
    def ep_ind(a: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"a": a}

    app_ind.dependency_overrides[dep_c] = dep_a
    expected_msg = (
        f"Circular dependency detected: "
        f"{dep_a.__qualname__} -> {dep_b.__qualname__} -> {dep_a.__qualname__}"
    )
    try:
        with pytest.raises(FastAPIError) as exc_info:
            TestClient(app_ind).get("/indirect-cycle")
        assert str(exc_info.value) == expected_msg
    finally:
        app_ind.dependency_overrides.clear()

    # 6b. Self-override cycle via wrapper: overrides[leaf] = wrapper where wrapper -> leaf
    app_wrap = FastAPI()

    def wrap_leaf() -> str:
        return "leaf"

    def wrapper(x: Annotated[str, Depends(wrap_leaf)]) -> str:
        return f"wrap:{x}"

    @app_wrap.get("/wrapper-cycle")
    def ep_wrap(v: Annotated[str, Depends(wrap_leaf)]) -> dict[str, str]:
        return {"v": v}

    app_wrap.dependency_overrides[wrap_leaf] = wrapper
    expected_wrap_msg = (
        f"Circular dependency detected: "
        f"{wrapper.__qualname__} -> {wrapper.__qualname__}"
    )
    try:
        with pytest.raises(FastAPIError) as wrap_exc:
            TestClient(app_wrap).get("/wrapper-cycle")
        assert str(wrap_exc.value) == expected_wrap_msg
    finally:
        app_wrap.dependency_overrides.clear()

    # 6c. Two distinct callable instances with __eq__ returning True in same chain
    # MUST NOT falsely trigger cycle error (identity `is`, not equality `==`)!
    class AlwaysEqualBase:
        def __eq__(self, other: object) -> bool:
            return isinstance(other, AlwaysEqualBase)

        def __hash__(self) -> int:
            return 42

    class AlwaysEqualDep(AlwaysEqualBase):
        def __init__(self, label: str) -> None:
            self.label = label

        def __call__(self) -> str:
            return self.label

    eq_leaf = AlwaysEqualDep("eq-leaf")

    class AlwaysEqualWrapper(AlwaysEqualBase):
        def __call__(self, v: Annotated[str, Depends(eq_leaf)]) -> str:
            return f"outer:{v}"

    eq_outer = AlwaysEqualWrapper()
    assert eq_outer == eq_leaf
    assert eq_leaf == eq_outer
    assert id(eq_outer) != id(eq_leaf)

    app_eq = FastAPI()

    def eq_placeholder() -> str:
        return "placeholder"

    @app_eq.get("/eq-no-false-cycle")
    def ep_eq(v: Annotated[str, Depends(eq_placeholder)]) -> dict[str, str]:
        return {"v": v}

    app_eq.dependency_overrides[eq_placeholder] = eq_outer
    try:
        r_eq = TestClient(app_eq).get("/eq-no-false-cycle")
        assert r_eq.status_code == 200
        assert r_eq.json() == {"v": "outer:eq-leaf"}
    finally:
        app_eq.dependency_overrides.clear()

    # 6d. Non-empty _call_stack=(fn,) passed directly to solve_dependencies()
    # Tested for BOTH a has_no_inputs leaf and a nested dep!
    def direct_leaf() -> str:
        return "leaf"

    def direct_parent(x: Annotated[str, Depends(direct_leaf)]) -> str:
        return f"p:{x}"

    def direct_ep_leaf(x: Annotated[str, Depends(direct_leaf)]) -> dict[str, str]:
        return {"x": x}

    def direct_ep_parent(x: Annotated[str, Depends(direct_parent)]) -> dict[str, str]:
        return {"x": x}

    dep_direct_leaf = get_dependant(path="/cs-leaf", call=direct_ep_leaf)
    dep_direct_parent = get_dependant(path="/cs-parent", call=direct_ep_parent)
    dummy_ovr = _OverridesProvider({lambda: None: lambda: None})

    async def _run_call_stack() -> None:
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/cs-leaf",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            with pytest.raises(
                FastAPIError,
                match=f"Circular dependency detected: {direct_leaf.__qualname__} -> {direct_leaf.__qualname__}",
            ):
                await solve_dependencies(
                    request=req,
                    dependant=dep_direct_leaf,
                    dependency_overrides_provider=dummy_ovr,
                    async_exit_stack=req_stack,
                    embed_body_fields=False,
                    _call_stack=(direct_leaf,),
                )

        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/cs-parent",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            with pytest.raises(
                FastAPIError,
                match=(
                    f"Circular dependency detected: {direct_leaf.__qualname__} -> "
                    f"{direct_parent.__qualname__} -> {direct_leaf.__qualname__}"
                ),
            ):
                await solve_dependencies(
                    request=req,
                    dependant=dep_direct_parent,
                    dependency_overrides_provider=dummy_ovr,
                    async_exit_stack=req_stack,
                    embed_body_fields=False,
                    _call_stack=(direct_leaf,),
                )

    anyio.run(_run_call_stack, backend="asyncio")

    # 6e. Exception raised inside nested dep unwinds active_stack / active_ids cleanly
    app_err = FastAPI()
    should_fail = True

    def err_leaf() -> str:
        if should_fail:
            raise HTTPException(status_code=418, detail="boom")
        return "recovered"

    def err_mid(x: Annotated[str, Depends(err_leaf)]) -> str:
        return f"m:{x}"

    def err_top(x: Annotated[str, Depends(err_mid)]) -> str:
        return f"t:{x}"

    def err_dummy() -> str:
        return "dummy"

    @app_err.get("/err-unwind")
    def ep_err(
        v: Annotated[str, Depends(err_top)],
        _d: Annotated[str, Depends(err_dummy)],
    ) -> dict[str, str]:
        return {"v": v}

    app_err.dependency_overrides[err_dummy] = lambda: "mock"
    client_err = TestClient(app_err)
    try:
        r_fail = client_err.get("/err-unwind")
        assert r_fail.status_code == 418
        assert r_fail.json() == {"detail": "boom"}

        should_fail = False
        r_ok = client_err.get("/err-unwind")
        assert r_ok.status_code == 200
        assert r_ok.json() == {"v": "t:m:recovered"}
    finally:
        app_err.dependency_overrides.clear()

    # 6f. Mid-subtree overrides.clear() + re-populate cycle back to active ancestor
    app_repop_cyc = FastAPI()

    def rc_step1_clear() -> str:
        app_repop_cyc.dependency_overrides.clear()
        return "cleared"

    def rc_step2_repop() -> str:
        app_repop_cyc.dependency_overrides[rc_target] = rc_ancestor
        return "repop"

    def rc_target() -> str:
        return "target"

    def rc_ancestor(
        _1: Annotated[str, Depends(rc_step1_clear)],
        _2: Annotated[str, Depends(rc_step2_repop)],
        _3: Annotated[str, Depends(rc_target)],
    ) -> str:
        return "ancestor"

    @app_repop_cyc.get("/repop-cycle")
    def ep_repop_cyc(a: Annotated[str, Depends(rc_ancestor)]) -> dict[str, str]:
        return {"a": a}

    app_repop_cyc.dependency_overrides[rc_step1_clear] = rc_step1_clear
    try:
        with pytest.raises(
            FastAPIError,
            match=f"Circular dependency detected: {rc_ancestor.__qualname__} -> {rc_ancestor.__qualname__}",
        ):
            TestClient(app_repop_cyc).get("/repop-cycle")
    finally:
        app_repop_cyc.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 7. observed_matched fast-path soundness (same-len key/val swap & additions)
# ---------------------------------------------------------------------------


def test_observed_matched_fast_path_mutations_same_len_swap_and_additions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    events: list[str] = []

    def dep_x() -> str:
        events.append("dep_x")
        return "x"

    def dep_y() -> str:
        events.append("dep_y")
        return "y"

    def sub_fake_x() -> str:
        events.append("sub_fake_x")
        return "fx"

    def fake_x(s: Annotated[str, Depends(sub_fake_x)]) -> str:
        events.append("fake_x")
        return f"fx:{s}"

    def sub_fake_y1() -> str:
        events.append("sub_fake_y1")
        return "fy1"

    def fake_y1(s: Annotated[str, Depends(sub_fake_y1)]) -> str:
        events.append("fake_y1")
        return f"fy1:{s}"

    def sub_fake_y2() -> str:
        events.append("sub_fake_y2")
        return "fy2"

    def fake_y2(s: Annotated[str, Depends(sub_fake_y2)]) -> str:
        events.append("fake_y2")
        return f"fy2:{s}"

    def parent(
        x: Annotated[str, Depends(dep_x)],
        y: Annotated[str, Depends(dep_y)],
    ) -> str:
        events.append("parent")
        return f"p:{x}:{y}"

    def unrelated_target() -> str:
        return "u"

    mode = "key_swap"

    def mutator() -> str:
        if mode == "key_swap":
            # Same len(overrides) == 1, but replaces key dep_y with dep_x!
            del app.dependency_overrides[dep_y]
            app.dependency_overrides[dep_x] = fake_x
        elif mode == "val_swap":
            # Same len(overrides) == 1, replaces value for dep_y!
            app.dependency_overrides[dep_y] = fake_y2
        elif mode == "add_observed":
            # Increases len(overrides) 1 -> 2 by overriding observed-missing dep_x!
            app.dependency_overrides[dep_x] = fake_x
        elif mode == "add_unrelated":
            # Increases len(overrides) 1 -> 2 with an UNRELATED key!
            app.dependency_overrides[unrelated_target] = lambda: "mock-u"
        return mode

    @app.get("/matched-fastpath")
    def ep(
        p1: Annotated[str, Depends(parent)],
        _m: Annotated[str, Depends(mutator)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    client = TestClient(app)

    # 7a. Same-len key swap: overrides = {dep_y: fake_y1} -> {dep_x: fake_x}
    mode = "key_swap"
    events.clear()
    app.dependency_overrides = {dep_y: fake_y1}
    try:
        r = client.get("/matched-fastpath")
        assert r.status_code == 200
        assert "sub_fake_y1" in events
        assert "sub_fake_x" in events
    finally:
        app.dependency_overrides.clear()

    # 7b. Same-len value swap: overrides = {dep_y: fake_y1} -> {dep_y: fake_y2}
    mode = "val_swap"
    events.clear()
    app.dependency_overrides = {dep_y: fake_y1}
    try:
        r = client.get("/matched-fastpath")
        assert r.status_code == 200
        assert "sub_fake_y1" in events
        assert "sub_fake_y2" in events
    finally:
        app.dependency_overrides.clear()

    # 7c. Add observed-missing key: overrides = {dep_y: fake_y1} -> {dep_y: fake_y1, dep_x: fake_x}
    mode = "add_observed"
    events.clear()
    app.dependency_overrides = {dep_y: fake_y1}
    try:
        r = client.get("/matched-fastpath")
        assert r.status_code == 200
        assert "sub_fake_y1" in events
        assert "sub_fake_x" in events
    finally:
        app.dependency_overrides.clear()

    # 7d. Add unrelated key: overrides = {dep_y: fake_y1} -> {dep_y: fake_y1, unrelated: mock}
    # MUST still short-circuit p2 without recursing into parent!
    mode = "add_unrelated"
    events.clear()
    app.dependency_overrides = {dep_y: fake_y1}
    solve_calls = 0
    orig_solve = dep_utils._solve_dependant

    async def counted_solve(*args: Any, **kwargs: Any) -> Any:
        nonlocal solve_calls
        solve_calls += 1
        return await orig_solve(*args, **kwargs)

    monkeypatch.setattr(dep_utils, "_solve_dependant", counted_solve)
    try:
        r = client.get("/matched-fastpath")
        assert r.status_code == 200
        assert events == ["dep_x", "sub_fake_y1", "fake_y1", "parent"]
        # Root (1) + parent (1) + fake_y1 (1) = 3; p2 short-circuits!
        assert solve_calls == 3
    finally:
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 8. Adversarial Regressions: Empty->NonEmpty->Empty, Duplicate _call_stack,
#    Duck-Typed Overrides Without .get(), Direct active_stack/active_ids Unwind,
#    and ABA _MISSING -> fake -> _MISSING Recursion Proof
# ---------------------------------------------------------------------------


def test_empty_to_nonempty_to_empty_mid_subtree_does_not_skip_unoverridden_subdep() -> (
    None
):
    # 8a. Flat parent: {} -> {real_leaf: fake_leaf} -> clear() -> after_clear
    # inside parent (ovr_branch=False). Second visit p2 MUST recurse into
    # real_leaf -> real_leaf_sub!
    app = FastAPI()
    events: list[str] = []

    def real_leaf_sub() -> str:
        events.append("real_leaf_sub")
        return "real-sub"

    def real_leaf(s: Annotated[str, Depends(real_leaf_sub)]) -> str:
        events.append("real_leaf")
        return f"real:{s}"

    def fake_leaf() -> str:
        events.append("fake_leaf")
        return "fake"

    def install_ovr() -> str:
        events.append("install_ovr")
        app.dependency_overrides[real_leaf] = fake_leaf
        return "installed"

    def clear_ovr() -> str:
        events.append("clear_ovr")
        app.dependency_overrides.clear()
        return "cleared"

    def after_clear() -> str:
        events.append("after_clear")
        return "after"

    def parent(
        _1: Annotated[str, Depends(install_ovr)],
        _2: Annotated[str, Depends(real_leaf)],
        _3: Annotated[str, Depends(clear_ovr)],
        _4: Annotated[str, Depends(after_clear)],
    ) -> str:
        events.append("parent")
        return f"p:{_2}"

    @app.get("/e2n2e-flat")
    def ep_flat(
        p1: Annotated[str, Depends(parent)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    # 8b. Nested outer -> (inner[install, real_leaf, clear], after_clear)
    def inner(
        _1: Annotated[str, Depends(install_ovr)],
        _2: Annotated[str, Depends(real_leaf)],
        _3: Annotated[str, Depends(clear_ovr)],
    ) -> str:
        events.append("inner")
        return f"i:{_2}"

    def outer(
        i: Annotated[str, Depends(inner)],
        _4: Annotated[str, Depends(after_clear)],
    ) -> str:
        events.append("outer")
        return f"o:{i}"

    @app.get("/e2n2e-nested")
    def ep_nested(
        o1: Annotated[str, Depends(outer)],
        o2: Annotated[str, Depends(outer)],
    ) -> dict[str, str]:
        return {"o1": o1, "o2": o2}

    client = TestClient(app)

    try:
        events.clear()
        r_flat = client.get("/e2n2e-flat")
        assert r_flat.status_code == 200
        assert "fake_leaf" in events
        assert "real_leaf_sub" in events

        events.clear()
        r_nested = client.get("/e2n2e-nested")
        assert r_nested.status_code == 200
        assert "fake_leaf" in events
        assert "real_leaf_sub" in events
    finally:
        app.dependency_overrides.clear()


def test_duplicate_call_stack_cycle_path_and_direct_active_stack_unwind() -> None:
    # 8c. Pre-seeded _call_stack=(fn_a, fn_b, fn_a) with duplicate entries MUST
    # preserve exact cycle_path formatting (fn_b -> fn_a -> fn_c -> fn_b)!
    def fn_a() -> str:
        return "a"

    def fn_b() -> str:
        return "b"

    def fn_c(x: Annotated[str, Depends(fn_b)]) -> str:
        return f"c:{x}"

    def ep_dup_cs(c: Annotated[str, Depends(fn_c)]) -> dict[str, str]:
        return {"c": c}

    dep_dup_cs = get_dependant(path="/dup-cs", call=ep_dup_cs)
    dummy_ovr = _OverridesProvider({lambda: None: lambda: None})

    # 8d. Direct _solve_dependant unwind check on HTTPException AND FastAPIError
    def err_leaf() -> str:
        raise HTTPException(status_code=418, detail="boom")

    def err_mid(x: Annotated[str, Depends(err_leaf)]) -> str:
        return f"m:{x}"

    def err_top(x: Annotated[str, Depends(err_mid)]) -> str:
        return f"t:{x}"

    def ep_err(v: Annotated[str, Depends(err_top)]) -> dict[str, str]:
        return {"v": v}

    dep_err = get_dependant(path="/direct-err", call=ep_err)

    def cyc_leaf() -> str:
        return "leaf"

    def cyc_mid(x: Annotated[str, Depends(cyc_leaf)]) -> str:
        return f"m:{x}"

    def cyc_top(x: Annotated[str, Depends(cyc_mid)]) -> str:
        return f"t:{x}"

    def ep_cyc(v: Annotated[str, Depends(cyc_top)]) -> dict[str, str]:
        return {"v": v}

    dep_cyc = get_dependant(path="/direct-cyc", call=ep_cyc)

    async def _run() -> None:
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/dup-cs",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            expected_msg = (
                f"Circular dependency detected: "
                f"{fn_b.__qualname__} -> {fn_a.__qualname__} -> "
                f"{fn_c.__qualname__} -> {fn_b.__qualname__}"
            )
            with pytest.raises(FastAPIError) as exc_info:
                await solve_dependencies(
                    request=req,
                    dependant=dep_dup_cs,
                    dependency_overrides_provider=dummy_ovr,
                    async_exit_stack=req_stack,
                    embed_body_fields=False,
                    _call_stack=(fn_a, fn_b, fn_a),
                )
            assert str(exc_info.value) == expected_msg

        # Verify active_stack (solve_state[5]) and active_ids (solve_state[6])
        # unwind back to empty after HTTPException inside nested dependencies!
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/direct-err",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solve_state: list[Any] = [
                None,
                None,
                None,
                None,
                False,
                None,
                None,
                None,
                None,
            ]
            with pytest.raises(HTTPException) as http_exc:
                await dep_utils._solve_dependant(
                    request=req,
                    dependant=dep_err,
                    body=None,
                    background_tasks=None,
                    response=None,
                    overrides={lambda: None: lambda: None},
                    dependency_cache={},
                    request_astack=req_stack,
                    function_astack=fn_stack,
                    embed_body_fields=False,
                    uses_scopes_cache=None,
                    solve_state=solve_state,
                )
            assert http_exc.value.status_code == 418
            assert solve_state[5] == []
            assert solve_state[6] == set()

        # Verify active_stack and active_ids unwind back to empty after FastAPIError!
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/direct-cyc",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solve_state_cyc: list[Any] = [
                None,
                None,
                None,
                None,
                False,
                None,
                None,
                None,
                None,
            ]
            with pytest.raises(FastAPIError, match="Circular dependency detected"):
                await dep_utils._solve_dependant(
                    request=req,
                    dependant=dep_cyc,
                    body=None,
                    background_tasks=None,
                    response=None,
                    overrides={cyc_leaf: cyc_top},
                    dependency_cache={},
                    request_astack=req_stack,
                    function_astack=fn_stack,
                    embed_body_fields=False,
                    uses_scopes_cache=None,
                    solve_state=solve_state_cyc,
                )
            assert solve_state_cyc[5] == []
            assert solve_state_cyc[6] == set()

    anyio.run(_run, backend="asyncio")


def test_duck_typed_overrides_without_get_and_aba_missing_recursion_probe() -> None:
    # 8e. Duck-typed overrides container implementing ONLY __bool__/__contains__/
    # __getitem__ (NO .get(), NO __iter__/keys/items/values/copy) with 2,000
    # unrelated entries works in O(|V_route|) lookups!
    class DuckOverridesNoGet:
        def __init__(self, data: dict[Any, Any]) -> None:
            self._data = data
            self.getitem_calls = 0

        def __bool__(self) -> bool:
            return bool(self._data)

        def __contains__(self, key: Any) -> bool:
            return key in self._data

        def __getitem__(self, key: Any) -> Any:
            self.getitem_calls += 1
            return self._data[key]

    class DuckProvider:
        def __init__(self, overrides: DuckOverridesNoGet) -> None:
            self.dependency_overrides = overrides

    def leaf() -> str:
        return "orig"

    def fake() -> str:
        return "fake"

    def parent(v: Annotated[str, Depends(leaf)]) -> str:
        return f"p:{v}"

    def ep(
        p1: Annotated[str, Depends(parent)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    dep = get_dependant(path="/duck", call=ep)

    async def _run_duck() -> None:
        data = _make_unrelated_overrides(2000)
        data[leaf] = fake
        duck = DuckOverridesNoGet(data)
        assert not hasattr(duck, "get")
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/duck",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=dep,
                dependency_overrides_provider=DuckProvider(duck),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved.values == {"p1": "p:fake", "p2": "p:fake"}
            # Strictly O(|V_route|), nowhere near 2,000!
            assert duck.getitem_calls <= 10

    anyio.run(_run_duck, backend="asyncio")

    # 8f. ABA _MISSING -> fake -> _MISSING with uncached sub-dep under orig leaf
    # proves p2 truly recursed back into orig leaf (uncached_orig_runs == 2)!
    app = FastAPI()
    uncached_orig_runs = 0
    sub_fake_runs = 0

    def uncached_orig_sub() -> int:
        nonlocal uncached_orig_runs
        uncached_orig_runs += 1
        return uncached_orig_runs

    def orig_leaf(
        n: Annotated[int, Depends(uncached_orig_sub, use_cache=False)],
    ) -> str:
        return f"orig:{n}"

    def fake_sub() -> str:
        nonlocal sub_fake_runs
        sub_fake_runs += 1
        return "fs"

    def fake_leaf(s: Annotated[str, Depends(fake_sub)]) -> str:
        return f"fake:{s}"

    def aba_parent(v: Annotated[str, Depends(orig_leaf)]) -> str:
        return f"p:{v}"

    def set_fake() -> str:
        app.dependency_overrides[orig_leaf] = fake_leaf
        return "set"

    def del_fake() -> str:
        app.dependency_overrides.pop(orig_leaf, None)
        return "del"

    def dummy() -> str:
        return "d"

    @app.get("/aba-missing-probe")
    def ep_aba_missing_probe(
        p0: Annotated[str, Depends(aba_parent)],
        _1: Annotated[str, Depends(set_fake)],
        p1: Annotated[str, Depends(aba_parent)],
        _2: Annotated[str, Depends(del_fake)],
        p2: Annotated[str, Depends(aba_parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p0": p0, "p1": p1, "p2": p2}

    app.dependency_overrides[dummy] = lambda: "mock"
    try:
        r = TestClient(app).get("/aba-missing-probe")
        assert r.status_code == 200
        assert sub_fake_runs == 1
        assert uncached_orig_runs == 2
    finally:
        app.dependency_overrides.clear()


def test_dict_subclass_overrides_without_get_and_defaultdict_parity() -> None:
    """Custom dict subclasses overriding __getitem__/__contains__ without .get()
    must still resolve overrides, while defaultdict must never trigger
    default_factory on absent keys (exact origin/master `in` / `[]` parity)."""
    from collections import defaultdict

    real_runs = 0
    fake_runs = 0
    alt_sub_runs = 0

    def real_leaf() -> str:
        nonlocal real_runs
        real_runs += 1
        return "real"

    def fake_leaf() -> str:
        nonlocal fake_runs
        fake_runs += 1
        return "fake"

    def alt_sub() -> str:
        nonlocal alt_sub_runs
        alt_sub_runs += 1
        return "alt-sub"

    def alt_leaf(s: Annotated[str, Depends(alt_sub)]) -> str:
        return f"alt:{s}"

    def parent(v: Annotated[str, Depends(real_leaf)]) -> str:
        return f"p:{v}"

    class DynamicDictOverrides(dict[Any, Any]):
        """Dict subclass (e.g. ContextVar-backed) that does NOT override .get()."""

        def __init__(self, target: Callable[..., Any]) -> None:
            super().__init__()
            self.target = target
            self.contains_calls = 0

        def __bool__(self) -> bool:
            return True

        def __contains__(self, key: object) -> bool:
            self.contains_calls += 1
            return key is real_leaf

        def __getitem__(self, key: Any) -> Any:
            if key is real_leaf:
                return self.target
            raise KeyError(key)

    dyn = DynamicDictOverrides(fake_leaf)
    app = FastAPI()
    app.dependency_overrides = dyn

    def swap_target() -> str:
        dyn.target = alt_leaf
        return "swapped"

    @app.get("/dyn-dict")
    def ep_dyn(
        p1: Annotated[str, Depends(parent)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    @app.get("/dyn-dict-mutate")
    def ep_dyn_mutate(
        p1: Annotated[str, Depends(parent)],
        _s: Annotated[str, Depends(swap_target)],
        p2: Annotated[str, Depends(parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    client = TestClient(app)
    r1 = client.get("/dyn-dict")
    assert r1.status_code == 200
    assert r1.json() == {"p1": "p:fake", "p2": "p:fake"}
    assert real_runs == 0
    assert fake_runs == 1

    # Mid-request dynamic target change must also be detected on p2 (resolving
    # alt_leaf's sub-dependency alt_sub just like origin/master).
    fake_runs = 0
    alt_sub_runs = 0
    r2 = client.get("/dyn-dict-mutate")
    assert r2.status_code == 200
    assert r2.json() == {"p1": "p:fake", "p2": "p:fake"}
    assert real_runs == 0
    assert fake_runs == 1
    assert alt_sub_runs == 1

    # defaultdict as dependency_overrides must never invoke default_factory on absent keys.
    factory_calls = 0

    def bad_factory() -> Callable[..., Any]:
        nonlocal factory_calls
        factory_calls += 1

        def _never() -> str:
            return "never"

        return _never

    def other_dep() -> str:
        return "other"

    def other_override() -> str:
        return "other-mock"

    dd: defaultdict[Any, Any] = defaultdict(bad_factory)
    dd[other_dep] = other_override
    app2 = FastAPI()
    app2.dependency_overrides = dd

    @app2.get("/dd")
    def ep_dd(
        p1: Annotated[str, Depends(parent)],
        o1: Annotated[str, Depends(other_dep)],
    ) -> dict[str, str]:
        return {"p1": p1, "o1": o1}

    r3 = TestClient(app2).get("/dd")
    assert r3.status_code == 200
    assert r3.json() == {"p1": "p:real", "o1": "other-mock"}
    assert factory_calls == 0
    assert real_leaf not in dd
    assert parent not in dd
