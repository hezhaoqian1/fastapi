"""Red-first reproduction & verification suite for Round-4 Quality Audit Fix #1.

Covers all 5 empirically verified defects across Memory Pinning & DI:
- F-MEM-1 [P1]: Strong-reference pinning in module-level callable classification
  caches (`fastapi/dependencies/models.py`) and bare BaseModel TypeAdapter cache
  (`fastapi/_compat/v2.py`).
- F-DI-1 [P1]: Security override scope cache-key collapse when a scope-using
  original dependency (SecurityBase / SecurityScopes / own scopes / transitive)
  is overridden by a plain callable.
- F-DI-2 [P2]: Stale `dependency_overrides` reference when user code reassigns
  `app.dependency_overrides = {...}` mid-request (flat & diamond DAGs).
- F-DI-3 [P2]: Duplicate OAuth scopes propagated to sub-dependencies of an
  overridden Security dependency when parent & own scopes overlap.
- F-DI-4 [P3]: Stale `_DependantRuntimeCache.cache_key` after in-place mutation
  of descendant `dependencies` or `own_oauth_scopes` lists.
"""

import copy
import functools
import gc
import pickle
import weakref
from collections.abc import AsyncGenerator, Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from types import MappingProxyType
from typing import Annotated, Any, Generic, TypeVar, cast

import pytest
from fastapi import Depends, FastAPI, Security
from fastapi._compat import ModelField
from fastapi.dependencies import models as dep_models
from fastapi.dependencies.models import (
    Dependant,
    _get_dependant_runtime_cache,
    _is_async_gen_callable,
    _is_async_gen_callable_cached,
    _is_coroutine_callable,
    _is_coroutine_callable_cached,
    _is_gen_callable,
    _is_gen_callable_cached,
    _ScopeTrackedList,
    _WeakCallableClassificationCache,
)
from fastapi.dependencies.utils import get_dependant
from fastapi.routing import APIRoute
from fastapi.security import OAuth2PasswordBearer, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, RootModel, create_model, field_validator
from pydantic.fields import FieldInfo


class _PayloadHolder:
    """Weakrefable holder simulating large closure-captured app state."""

    def __init__(self, size_bytes: int) -> None:
        self.blob = bytearray(size_bytes)


# ---------------------------------------------------------------------------
# 1. F-MEM-1 [P1]: Zero strong-reference pinning in module-level caches
# ---------------------------------------------------------------------------


def _build_and_exercise_ephemeral_app(
    idx: int,
) -> tuple[
    weakref.ref[FastAPI],
    weakref.ref[type[BaseModel]],
    weakref.ref[Callable[..., Any]],
    weakref.ref[Callable[..., Any]],
    weakref.ref[Any],
    weakref.ref[_PayloadHolder],
]:
    app = FastAPI()
    payload = _PayloadHolder(100 * 1024)
    dyn_model = create_model(f"EphemeralModel_{idx}", value=(int, ...), tag=(str, ...))

    class _BoundOwner:
        def get_tag(self) -> str:
            return f"bound-{idx}"

    bound_owner = _BoundOwner()

    def orig_dep() -> str:
        return f"orig-{idx}-{len(payload.blob)}"

    def override_dep() -> str:
        return f"ovr-{idx}-{len(payload.blob)}"

    async def async_dep() -> str:
        return f"async-{idx}"

    def gen_dep() -> Generator[str, None, None]:
        yield f"gen-{idx}"

    async def async_gen_dep() -> AsyncGenerator[str, None]:
        yield f"agen-{idx}"

    def sec_leaf(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    # Use default-value Depends/Security rather than typing.Annotated so
    # CPython's stdlib `typing._tp_cache` (lru_cache(128)) does not pin the
    # last 128 Annotated aliases independently of FastAPI's caches.
    def sec_mid(val: str = Depends(sec_leaf)) -> str:
        return f"sec:{val}"

    def endpoint(
        body: Any,
        dep_val: str = Depends(orig_dep),
        a_val: str = Depends(async_dep),
        g_val: str = Depends(gen_dep),
        ag_val: str = Depends(async_gen_dep),
        b_val: str = Depends(bound_owner.get_tag),
        s_val: str = Security(sec_mid, scopes=["read"]),
    ) -> Any:
        # Closure intentionally captures `app` and `payload` just like real apps
        assert app.title == "FastAPI"
        assert len(payload.blob) == 100 * 1024
        assert dep_val.startswith("ovr-")
        assert a_val == f"async-{idx}"
        assert g_val == f"gen-{idx}"
        assert ag_val == f"agen-{idx}"
        assert b_val == f"bound-{idx}"
        assert s_val == "sec:read"
        return body

    endpoint.__annotations__["body"] = dyn_model
    endpoint.__annotations__["return"] = dyn_model
    app.add_api_route(
        "/items",
        endpoint,
        methods=["POST"],
        response_model=dyn_model,
    )
    app.dependency_overrides[orig_dep] = override_dep

    with TestClient(app) as client:
        resp = client.post("/items", json={"value": idx, "tag": f"t-{idx}"})
        assert resp.status_code == 200
        assert resp.json() == {"value": idx, "tag": f"t-{idx}"}

    return (
        weakref.ref(app),
        weakref.ref(dyn_model),
        weakref.ref(orig_dep),
        weakref.ref(override_dep),
        weakref.ref(bound_owner),
        weakref.ref(payload),
    )


def test_f_mem_1_dynamic_apps_models_deps_overrides_and_payloads_reclaimed_by_gc() -> (
    None
):
    app_refs: list[weakref.ref[FastAPI]] = []
    model_refs: list[weakref.ref[type[BaseModel]]] = []
    dep_refs: list[weakref.ref[Callable[..., Any]]] = []
    ovr_refs: list[weakref.ref[Callable[..., Any]]] = []
    owner_refs: list[weakref.ref[Any]] = []
    payload_refs: list[weakref.ref[_PayloadHolder]] = []

    for idx in range(50):
        a_r, m_r, d_r, o_r, own_r, p_r = _build_and_exercise_ephemeral_app(idx)
        app_refs.append(a_r)
        model_refs.append(m_r)
        dep_refs.append(d_r)
        ovr_refs.append(o_r)
        owner_refs.append(own_r)
        payload_refs.append(p_r)

    gc.collect()
    gc.collect()

    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in model_refs if r() is not None) == 0
    assert sum(1 for r in dep_refs if r() is not None) == 0
    assert sum(1 for r in ovr_refs if r() is not None) == 0
    assert sum(1 for r in owner_refs if r() is not None) == 0
    assert sum(1 for r in payload_refs if r() is not None) == 0


def test_f_mem_1_callable_classification_cache_weakref_eviction_and_edge_cases() -> (
    None
):
    class SlottedNoWeakSync:
        __slots__ = ("val",)

        def __init__(self, val: int) -> None:
            self.val = val

        def __call__(self) -> int:
            return self.val

    class SlottedNoWeakAsync:
        __slots__ = ("val",)

        def __init__(self, val: int) -> None:
            self.val = val

        async def __call__(self) -> int:
            return self.val

    class SlottedNoWeakGen:
        __slots__ = ()

        def __call__(self) -> Generator[int, None, None]:
            yield 1

    class SlottedNoWeakAsyncGen:
        __slots__ = ()

        async def __call__(self) -> AsyncGenerator[int, None]:
            yield 1

    class SlottedWithWeakAsync:
        __slots__ = ("val", "__weakref__")

        def __init__(self, val: int) -> None:
            self.val = val

        async def __call__(self) -> int:
            return self.val

    class UnhashableAsync:
        def __eq__(self, other: object) -> bool:
            return self is other

        async def __call__(self) -> int:
            return 1

    class BoundHolder:
        def sync_meth(self) -> int:
            return 1

        async def async_meth(self) -> int:
            return 2

    # Non-weakrefable slotted callables classify accurately without error or pinning
    assert UnhashableAsync.__hash__ is None
    assert not _is_coroutine_callable(SlottedNoWeakSync(1))
    assert not _is_gen_callable(SlottedNoWeakSync(1))
    assert not _is_async_gen_callable(SlottedNoWeakSync(1))
    assert _is_coroutine_callable(SlottedNoWeakAsync(1))
    assert _is_gen_callable(SlottedNoWeakGen())
    assert _is_async_gen_callable(SlottedNoWeakAsyncGen())

    # Weakrefable slotted, unhashable, partial, and bound methods classify & evict
    def _classify_ephemeral_callables() -> list[weakref.ref[Any]]:
        refs: list[weakref.ref[Any]] = []
        for _ in range(25):
            slotted = SlottedWithWeakAsync(7)
            unhashable = UnhashableAsync()
            holder = BoundHolder()
            bound_sync = holder.sync_meth
            bound_async = holder.async_meth

            def _base(x: int) -> int:
                return x

            part = functools.partial(_base, 1)

            assert _is_coroutine_callable(slotted)
            assert _is_coroutine_callable(unhashable)
            assert not _is_coroutine_callable(bound_sync)
            assert _is_coroutine_callable(bound_async)
            assert not _is_gen_callable(part)
            assert not _is_async_gen_callable(part)

            refs.extend(
                [
                    weakref.ref(slotted),
                    weakref.ref(unhashable),
                    weakref.ref(holder),
                    weakref.ref(bound_sync),
                    weakref.ref(bound_async),
                    weakref.ref(part),
                ]
            )
        return refs

    _is_gen_callable_cached.cache_clear()
    _is_async_gen_callable_cached.cache_clear()
    _is_coroutine_callable_cached.cache_clear()

    refs = _classify_ephemeral_callables()
    gc.collect()
    gc.collect()

    assert sum(1 for r in refs if r() is not None) == 0
    assert _is_gen_callable_cached.cache_info().currsize == 0
    assert _is_async_gen_callable_cached.cache_info().currsize == 0
    assert _is_coroutine_callable_cached.cache_info().currsize == 0

    # Verify bounded LRU maxsize (4096) with live callables and clean release afterward
    def _exercise_bounded_lru() -> list[weakref.ref[Any]]:
        live_callables: list[Callable[[], None]] = [lambda: None for _ in range(4200)]
        for fn in live_callables:
            assert not _is_coroutine_callable(fn)
        info_bounded = _is_coroutine_callable_cached.cache_info()
        assert info_bounded.maxsize == 4096
        assert info_bounded.currsize == 4096
        # Touching the newest entry is a cache hit
        assert not _is_coroutine_callable(live_callables[-1])
        assert _is_coroutine_callable_cached.cache_info().hits == info_bounded.hits + 1
        return [weakref.ref(fn) for fn in live_callables]

    live_refs = _exercise_bounded_lru()
    gc.collect()
    gc.collect()
    assert sum(1 for r in live_refs if r() is not None) == 0
    assert _is_coroutine_callable_cached.cache_info().currsize == 0

    # Verify ABA guard: a stale eviction callback for an old weakref must NOT
    # pop a newer entry occupying the same cache key.
    _is_coroutine_callable_cached.cache_clear()

    async def keeper() -> int:
        return 1

    assert _is_coroutine_callable(keeper)
    keeper_id = id(keeper)
    stale_evict = _is_coroutine_callable_cached._make_evict(keeper_id)
    stale_evict(weakref.ref(lambda: None))
    assert _is_coroutine_callable_cached.cache_info().currsize == 1
    assert _is_coroutine_callable(keeper)
    assert _is_coroutine_callable_cached.cache_info().hits == 1


def test_f_mem_1_bare_model_type_adapter_gc_subclass_isolation_rebuild_and_pickle() -> (
    None
):
    # 1. Dynamic create_model instances must NOT be pinned after ModelField creation
    def _build_dynamic_model_fields() -> list[weakref.ref[type[BaseModel]]]:
        model_refs: list[weakref.ref[type[BaseModel]]] = []
        for idx in range(50):
            dyn = create_model(f"BareDyn_{idx}", a=(int, ...), b=(str, ...))
            mf1 = ModelField(field_info=FieldInfo(annotation=dyn), name="m1")
            mf2 = ModelField(field_info=FieldInfo(annotation=dyn), name="m2")
            assert mf1._type_adapter is mf2._type_adapter
            model_refs.append(weakref.ref(dyn))
        return model_refs

    refs = _build_dynamic_model_fields()
    gc.collect()
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0

    # 2. Subclass must NEVER inherit parent's cached TypeAdapter, and BaseModel metadata stays clean
    class ParentModel(BaseModel):
        model_config = ConfigDict(frozen=True)
        a: int

    parent_mf1 = ModelField(field_info=FieldInfo(annotation=ParentModel), name="p1")
    parent_mf2 = ModelField(field_info=FieldInfo(annotation=ParentModel), name="p2")
    assert parent_mf1._type_adapter is parent_mf2._type_adapter

    class ChildModel(ParentModel):
        b: str

    child_mf = ModelField(field_info=FieldInfo(annotation=ChildModel), name="c1")
    assert child_mf._type_adapter is not parent_mf1._type_adapter

    validated_child, child_errors = child_mf.validate({"a": 1, "b": "hi"})
    assert child_errors == []
    assert isinstance(validated_child, ChildModel)
    assert validated_child.model_dump() == {"a": 1, "b": "hi"}

    assert list(ParentModel.model_fields) == ["a"]
    assert list(ChildModel.model_fields) == ["a", "b"]
    assert ParentModel.__private_attributes__ == {}
    assert ChildModel.__private_attributes__ == {}
    assert set(ParentModel.model_json_schema()["properties"]) == {"a"}
    assert set(ChildModel.model_json_schema()["properties"]) == {"a", "b"}
    assert copy.deepcopy(validated_child) == validated_child

    # 3. model_rebuild(force=True) must invalidate cached TypeAdapter
    class Rebuildable(BaseModel):
        x: int

    mf_before = ModelField(field_info=FieldInfo(annotation=Rebuildable), name="r")
    Rebuildable.model_fields["x"].annotation = str
    Rebuildable.model_rebuild(force=True)
    mf_after = ModelField(field_info=FieldInfo(annotation=Rebuildable), name="r")
    assert mf_after._type_adapter is not mf_before._type_adapter
    val_after, errs_after = mf_after.validate({"x": "hello"})
    assert errs_after == []
    assert isinstance(val_after, Rebuildable)
    assert val_after.x == "hello"

    # 4. Module-level BaseModel instance remains picklable after ModelField caching
    inst = _PicklableModel(code=42)
    _ = ModelField(field_info=FieldInfo(annotation=_PicklableModel), name="pm")
    assert pickle.loads(pickle.dumps(inst)) == inst


class _PicklableModel(BaseModel):
    code: int


# ---------------------------------------------------------------------------
# 2. F-DI-1 [P1]: Security override scope cache-key collapse
# ---------------------------------------------------------------------------


def test_f_di_1_security_override_by_plain_callable_preserves_scope_separation() -> (
    None
):
    # Case 1a: OAuth2PasswordBearer (SecurityBase) overridden by plain callable
    app_oauth = FastAPI()
    oauth2_scheme = OAuth2PasswordBearer(tokenUrl="token")
    oauth_calls = 0

    def fake_oauth2() -> str:
        nonlocal oauth_calls
        oauth_calls += 1
        return f"tok-{oauth_calls}"

    def use_oauth(token: Annotated[str, Depends(oauth2_scheme)]) -> str:
        return token

    @app_oauth.get("/oauth")
    def ep_oauth(
        r1: Annotated[str, Security(use_oauth, scopes=["read"])],
        w1: Annotated[str, Security(use_oauth, scopes=["write"])],
        r2: Annotated[str, Security(use_oauth, scopes=["read"])],
    ) -> dict[str, str]:
        return {"r1": r1, "w1": w1, "r2": r2}

    app_oauth.dependency_overrides[oauth2_scheme] = fake_oauth2
    resp_oauth = TestClient(app_oauth).get("/oauth")
    assert resp_oauth.status_code == 200
    assert resp_oauth.json() == {"r1": "tok-1", "w1": "tok-2", "r2": "tok-1"}
    assert oauth_calls == 2

    # Case 1b: Dep taking SecurityScopes overridden by plain callable
    app_sec = FastAPI()
    sec_calls = 0

    def real_sec_dep(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    def fake_plain() -> str:
        nonlocal sec_calls
        sec_calls += 1
        return f"plain-{sec_calls}"

    def wrap_sec(val: Annotated[str, Depends(real_sec_dep)]) -> str:
        return val

    @app_sec.get("/sec-param")
    def ep_sec_param(
        r1: Annotated[str, Security(wrap_sec, scopes=["read"])],
        w1: Annotated[str, Security(wrap_sec, scopes=["write"])],
        r2: Annotated[str, Security(wrap_sec, scopes=["read"])],
    ) -> dict[str, str]:
        return {"r1": r1, "w1": w1, "r2": r2}

    app_sec.dependency_overrides[real_sec_dep] = fake_plain
    resp_sec = TestClient(app_sec).get("/sec-param")
    assert resp_sec.status_code == 200
    assert resp_sec.json() == {"r1": "plain-1", "w1": "plain-2", "r2": "plain-1"}
    assert sec_calls == 2

    # Case 1c: Direct Security(real_plain, scopes=...) overridden by plain callable
    app_direct = FastAPI()
    direct_calls = 0

    def real_plain() -> str:
        return "real"

    def fake_direct() -> str:
        nonlocal direct_calls
        direct_calls += 1
        return f"direct-{direct_calls}"

    @app_direct.get("/direct-sec")
    def ep_direct(
        r1: Annotated[str, Security(real_plain, scopes=["read"])],
        w1: Annotated[str, Security(real_plain, scopes=["write"])],
        r2: Annotated[str, Security(real_plain, scopes=["read"])],
    ) -> dict[str, str]:
        return {"r1": r1, "w1": w1, "r2": r2}

    app_direct.dependency_overrides[real_plain] = fake_direct
    resp_direct = TestClient(app_direct).get("/direct-sec")
    assert resp_direct.status_code == 200
    assert resp_direct.json() == {
        "r1": "direct-1",
        "w1": "direct-2",
        "r2": "direct-1",
    }
    assert direct_calls == 2

    # Case 1d: Transitive scope-using wrapper overridden by plain callable
    app_trans = FastAPI()
    trans_calls = 0

    def inner_sec(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    def mid_wrapper(s: Annotated[str, Depends(inner_sec)]) -> str:
        return f"mid:{s}"

    def outer_wrapper(m: Annotated[str, Depends(mid_wrapper)]) -> str:
        return f"out:{m}"

    def fake_mid() -> str:
        nonlocal trans_calls
        trans_calls += 1
        return f"fmid-{trans_calls}"

    @app_trans.get("/trans")
    def ep_trans(
        r1: Annotated[str, Security(outer_wrapper, scopes=["read"])],
        w1: Annotated[str, Security(outer_wrapper, scopes=["write"])],
        r2: Annotated[str, Security(outer_wrapper, scopes=["read"])],
    ) -> dict[str, str]:
        return {"r1": r1, "w1": w1, "r2": r2}

    app_trans.dependency_overrides[mid_wrapper] = fake_mid
    resp_trans = TestClient(app_trans).get("/trans")
    assert resp_trans.status_code == 200
    assert resp_trans.json() == {
        "r1": "out:fmid-1",
        "w1": "out:fmid-2",
        "r2": "out:fmid-1",
    }
    assert trans_calls == 2


# ---------------------------------------------------------------------------
# 3. F-DI-2 [P2]: Mid-request `app.dependency_overrides = {...}` reassignment
# ---------------------------------------------------------------------------


def test_f_di_2_mid_request_dependency_overrides_reassignment_flat_and_diamond() -> (
    None
):
    # Case 2a: Flat, empty {} -> reassigned {dep2: fake2}
    app_e2n = FastAPI()

    def dep2_a() -> str:
        return "real2"

    def fake2_a() -> str:
        return "fake2"

    def dep1_a() -> str:
        app_e2n.dependency_overrides = {dep2_a: fake2_a}
        return "dep1"

    @app_e2n.get("/flat-e2n")
    def ep_e2n(
        a: Annotated[str, Depends(dep1_a)],
        b: Annotated[str, Depends(dep2_a)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    r_e2n = TestClient(app_e2n).get("/flat-e2n")
    assert r_e2n.status_code == 200
    assert r_e2n.json() == {"a": "dep1", "b": "fake2"}

    # Case 2b: Flat, non-empty {dummy: mock} -> reassigned {dep2: fake2}
    app_n2n = FastAPI()

    def dummy_b() -> str:
        return "dummy"

    def dep2_b() -> str:
        return "real2"

    def fake2_b() -> str:
        return "fake2"

    def dep1_b() -> str:
        app_n2n.dependency_overrides = {dep2_b: fake2_b}
        return "dep1"

    @app_n2n.get("/flat-n2n")
    def ep_n2n(
        a: Annotated[str, Depends(dep1_b)],
        b: Annotated[str, Depends(dep2_b)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    app_n2n.dependency_overrides = {dummy_b: lambda: "mock"}
    r_n2n = TestClient(app_n2n).get("/flat-n2n")
    assert r_n2n.status_code == 200
    assert r_n2n.json() == {"a": "dep1", "b": "fake2"}

    # Case 2c: Flat, non-empty {dep2: fake2} -> reassigned {}
    app_n2e = FastAPI()

    def dep2_c() -> str:
        return "real2"

    def fake2_c() -> str:
        return "fake2"

    def dep1_c() -> str:
        app_n2e.dependency_overrides = {}
        return "dep1"

    @app_n2e.get("/flat-n2e")
    def ep_n2e(
        a: Annotated[str, Depends(dep1_c)],
        b: Annotated[str, Depends(dep2_c)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    app_n2e.dependency_overrides = {dep2_c: fake2_c}
    r_n2e = TestClient(app_n2e).get("/flat-n2e")
    assert r_n2e.status_code == 200
    assert r_n2e.json() == {"a": "dep1", "b": "real2"}

    # Case 2d & 2e: Diamond DAG (both empty -> replaced AND non-empty -> replaced)
    def _run_diamond_reassignment(start_non_empty: bool) -> None:
        app_d = FastAPI()
        events: list[str] = []

        def orig_sub() -> str:
            events.append("orig_sub")
            return "os"

        def leaf(s: Annotated[str, Depends(orig_sub)]) -> str:
            events.append("leaf")
            return f"leaf:{s}"

        def fake_sub() -> str:
            events.append("fake_sub")
            return "fs"

        def fake_leaf(s: Annotated[str, Depends(fake_sub)]) -> str:
            events.append("fake_leaf")
            return f"fake:{s}"

        def parent(v: Annotated[str, Depends(leaf)]) -> str:
            events.append("parent")
            return f"p:{v}"

        def dummy_d() -> str:
            return "dummy"

        def reassign_d() -> str:
            app_d.dependency_overrides = {leaf: fake_leaf}
            return "reassigned"

        @app_d.get("/diamond")
        def ep_d(
            p1: Annotated[str, Depends(parent)],
            _m: Annotated[str, Depends(reassign_d)],
            p2: Annotated[str, Depends(parent)],
        ) -> dict[str, str]:
            return {"p1": p1, "p2": p2}

        if start_non_empty:
            app_d.dependency_overrides = {dummy_d: lambda: "mock"}
        resp_d = TestClient(app_d).get("/diamond")
        assert resp_d.status_code == 200
        assert resp_d.json() == {"p1": "p:leaf:os", "p2": "p:leaf:os"}
        assert "orig_sub" in events
        assert "fake_sub" in events

    _run_diamond_reassignment(start_non_empty=False)
    _run_diamond_reassignment(start_non_empty=True)

    # Case 2f: Overridden parent reassigns app.dependency_overrides = {} mid-subtree;
    # second visit to parent MUST NOT short-circuit and MUST run real_sub!
    app_mid = FastAPI()
    mid_events: list[str] = []

    def real_sub() -> str:
        mid_events.append("real_sub")
        return "real-sub"

    def real_parent(s: Annotated[str, Depends(real_sub)]) -> str:
        mid_events.append("real_parent")
        return f"real:{s}"

    def clear_by_reassign() -> str:
        mid_events.append("clear_by_reassign")
        app_mid.dependency_overrides = {}
        return "cleared"

    def fake_parent(_c: Annotated[str, Depends(clear_by_reassign)]) -> str:
        mid_events.append("fake_parent")
        return "fake"

    @app_mid.get("/mid-reassign-empty")
    def ep_mid(
        p1: Annotated[str, Depends(real_parent)],
        p2: Annotated[str, Depends(real_parent)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    app_mid.dependency_overrides = {real_parent: fake_parent}
    r_mid = TestClient(app_mid).get("/mid-reassign-empty")
    assert r_mid.status_code == 200
    assert mid_events == ["clear_by_reassign", "fake_parent", "real_sub"]

    # Case 2g: Mid-request reassignment from dict to MappingProxyType refreshes getter
    app_proxy = FastAPI()

    def target_dep() -> str:
        return "orig"

    def proxy_fake() -> str:
        return "from-proxy"

    def switch_to_proxy() -> str:
        app_proxy.dependency_overrides = cast(
            Any, MappingProxyType({target_dep: proxy_fake})
        )
        return "switched"

    @app_proxy.get("/proxy-switch")
    def ep_proxy(
        _s: Annotated[str, Depends(switch_to_proxy)],
        val: Annotated[str, Depends(target_dep)],
    ) -> dict[str, str]:
        return {"val": val}

    r_proxy = TestClient(app_proxy).get("/proxy-switch")
    assert r_proxy.status_code == 200
    assert r_proxy.json() == {"val": "from-proxy"}


# ---------------------------------------------------------------------------
# 4. F-DI-3 [P2]: Deduplicated OAuth scopes on overridden Security deps
# ---------------------------------------------------------------------------


def test_f_di_3_overridden_security_dep_deduplicates_overlapping_oauth_scopes() -> None:
    app = FastAPI()
    observed_scopes: list[list[str]] = []

    def inner_dep(scopes: SecurityScopes) -> list[str]:
        copied = list(scopes.scopes)
        observed_scopes.append(copied)
        return copied

    def real_mid() -> list[str]:
        return ["real"]

    def fake_mid(s: Annotated[list[str], Depends(inner_dep)]) -> list[str]:
        return s

    def outer_same(m: Annotated[list[str], Security(real_mid, scopes=["read"])]) -> Any:
        return m

    def outer_overlap(
        m: Annotated[list[str], Security(real_mid, scopes=["items", "write"])],
    ) -> Any:
        return m

    @app.get("/dup-same")
    def ep_dup_same(
        val: Annotated[list[str], Security(outer_same, scopes=["read"])],
    ) -> dict[str, list[str]]:
        return {"scopes": val}

    @app.get("/dup-overlap")
    def ep_dup_overlap(
        val: Annotated[list[str], Security(outer_overlap, scopes=["read", "items"])],
    ) -> dict[str, list[str]]:
        return {"scopes": val}

    app.dependency_overrides[real_mid] = fake_mid
    client = TestClient(app)

    observed_scopes.clear()
    r1 = client.get("/dup-same")
    assert r1.status_code == 200
    assert r1.json() == {"scopes": ["read"]}
    assert observed_scopes == [["read"]]

    observed_scopes.clear()
    r2 = client.get("/dup-overlap")
    assert r2.status_code == 200
    assert r2.json() == {"scopes": ["read", "items", "write"]}
    assert observed_scopes == [["read", "items", "write"]]


# ---------------------------------------------------------------------------
# 5. F-DI-4 [P3]: Stale _DependantRuntimeCache.cache_key on descendant mutations
# ---------------------------------------------------------------------------


def test_f_di_4_runtime_cache_invalidates_on_in_place_descendant_list_mutations() -> (
    None
):
    def top_fn() -> str:
        return "top"

    def mid_fn() -> str:
        return "mid"

    def inner_fn() -> str:
        return "inner"

    def scope_fn(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    scope_dep = Dependant(call=scope_fn, security_scopes_param_name="scopes")

    # Case 4a: Depth-2 in-place dependencies.append() and pop()
    mid = Dependant(call=mid_fn, own_oauth_scopes=[])
    top = Dependant(
        call=top_fn,
        dependencies=[mid],
        parent_oauth_scopes=["read"],
    )
    rt1 = _get_dependant_runtime_cache(dependant=top)
    assert rt1.cache_key == (top_fn, (), "")

    top.dependencies[0].dependencies.append(scope_dep)
    rt2 = _get_dependant_runtime_cache(dependant=top)
    assert rt2 is not rt1
    assert rt2.cache_key == (top_fn, ("read",), "")

    top.dependencies[0].dependencies.pop()
    rt3 = _get_dependant_runtime_cache(dependant=top)
    assert rt3 is not rt2
    assert rt3.cache_key == (top_fn, (), "")

    # Case 4b: Descendant own_oauth_scopes.append() and clear() in-place
    assert top.dependencies[0].own_oauth_scopes is not None
    top.dependencies[0].own_oauth_scopes.append("admin")
    rt4 = _get_dependant_runtime_cache(dependant=top)
    assert rt4 is not rt3
    assert rt4.cache_key == (top_fn, ("read",), "")

    top.dependencies[0].own_oauth_scopes.clear()
    rt5 = _get_dependant_runtime_cache(dependant=top)
    assert rt5 is not rt4
    assert rt5.cache_key == (top_fn, (), "")

    # Case 4c: Depth-3 in-place append & index replacement (same length)
    plain_leaf = Dependant(call=inner_fn)
    inner = Dependant(call=inner_fn, dependencies=[plain_leaf])
    mid3 = Dependant(call=mid_fn, dependencies=[inner])
    top3 = Dependant(call=top_fn, dependencies=[mid3], parent_oauth_scopes=["write"])

    rt3_1 = _get_dependant_runtime_cache(dependant=top3)
    assert rt3_1.cache_key == (top_fn, (), "")

    inner.dependencies[0] = scope_dep
    rt3_2 = _get_dependant_runtime_cache(dependant=top3)
    assert rt3_2 is not rt3_1
    assert rt3_2.cache_key == (top_fn, ("write",), "")

    inner.dependencies[0] = plain_leaf
    rt3_3 = _get_dependant_runtime_cache(dependant=top3)
    assert rt3_3 is not rt3_2
    assert rt3_3.cache_key == (top_fn, (), "")

    # Case 4d: Manual cyclic Dependant graph terminates cleanly without RecursionError
    cyc_a = Dependant(call=top_fn, parent_oauth_scopes=["read"])
    cyc_b = Dependant(call=mid_fn, dependencies=[cyc_a])
    cyc_a.dependencies.append(cyc_b)
    # _uses_scopes itself does not handle cycles unless stopped, so add a scope dep
    # directly on cyc_b to ensure _snapshot_descendants handles cyclic graphs safely.
    cyc_b.own_oauth_scopes = ["admin"]
    rt_cyc = dep_models._get_dependant_runtime_cache(dependant=cyc_a)
    assert rt_cyc.cache_key == (top_fn, ("read",), "")
    # Repeated call hits cache without infinite loop
    assert dep_models._get_dependant_runtime_cache(dependant=cyc_a) is rt_cyc


# ---------------------------------------------------------------------------
# 6. Deep Hardening: Concurrency, Combined Interactions, and O(1) F-DI-4 Lock
# ---------------------------------------------------------------------------


def test_f_mem_1_concurrency_exotic_models_and_non_weakrefable_callables() -> None:
    # 6a. 8-thread concurrent stress on _WeakCallableClassificationCache + GC + cache_clear
    thread_errors: list[Exception] = []

    def _classify_worker(tid: int) -> None:
        try:
            for i in range(250):

                async def _af(val: int = i) -> int:
                    return val

                def _gf(val: int = i) -> Generator[int, None, None]:
                    yield val

                def _sf(val: int = i) -> int:
                    return val

                assert _is_coroutine_callable(_af)
                assert _is_coroutine_callable(_af)
                assert _is_gen_callable(_gf)
                assert not _is_async_gen_callable(_sf)
                if i % 60 == 0:
                    gc.collect()
                if i % 80 == 0 and tid == 0:
                    _is_coroutine_callable_cached.cache_clear()
        except Exception as exc:
            thread_errors.append(exc)

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(_classify_worker, t) for t in range(8)]
        for fut in futures:
            fut.result()
    assert thread_errors == []
    gc.collect()
    gc.collect()
    assert _is_coroutine_callable_cached.cache_info().currsize == 0

    # 6b. Raising __eq__/__hash__, C builtins, and maxsize=0 edge cases
    class _RaisingEqAsync:
        def __eq__(self, other: object) -> bool:
            raise RuntimeError("eq must not be called")

        def __hash__(self) -> int:
            raise TypeError("hash must not be called")

        async def __call__(self) -> int:
            return 1

    raising_obj = _RaisingEqAsync()
    assert _is_coroutine_callable(raising_obj)
    assert _is_coroutine_callable(raising_obj)
    assert not _is_gen_callable(len)
    assert not _is_coroutine_callable(dict)
    assert not _is_async_gen_callable([].append)
    assert not _is_coroutine_callable(str.upper)

    zero_cache = _WeakCallableClassificationCache(lambda _fn: True, maxsize=0)
    assert zero_cache(lambda: None) is True
    assert zero_cache.cache_info().currsize == 0
    assert zero_cache.cache_info().misses == 1

    # 6c. 8-thread concurrent ModelField cold-start coalescing + GC + model_rebuild race
    def _run_concurrent_model_coalescing() -> list[weakref.ref[type[BaseModel]]]:
        refs: list[weakref.ref[type[BaseModel]]] = []
        for idx in range(20):
            dyn_cls = create_model(f"ConcBare_{idx}", a=(int, ...), b=(str, ...))

            def _make_adapter(_: int, model: type[BaseModel] = dyn_cls) -> Any:
                return ModelField(
                    field_info=FieldInfo(annotation=model), name="m"
                )._type_adapter

            with ThreadPoolExecutor(max_workers=8) as ex:
                adapters = list(ex.map(_make_adapter, range(16)))
            assert len({id(a) for a in adapters}) == 1
            refs.append(weakref.ref(dyn_cls))
        return refs

    conc_refs = _run_concurrent_model_coalescing()
    gc.collect()
    gc.collect()
    assert sum(1 for r in conc_refs if r() is not None) == 0

    class _RaceRebuildModel(BaseModel):
        x: int

    race_errors: list[Exception] = []

    def _race_reader(_: int) -> None:
        try:
            for _ in range(80):
                mf = ModelField(
                    field_info=FieldInfo(annotation=_RaceRebuildModel), name="r"
                )
                assert mf._type_adapter is not None
        except Exception as exc:
            race_errors.append(exc)

    def _race_rebuilder() -> None:
        try:
            for _ in range(20):
                _RaceRebuildModel.model_rebuild(force=True)
        except Exception as exc:
            race_errors.append(exc)

    with ThreadPoolExecutor(max_workers=5) as ex:
        futs = [ex.submit(_race_reader, i) for i in range(4)]
        futs.append(ex.submit(_race_rebuilder))
        for fut in futs:
            fut.result()
    assert race_errors == []

    # 6d. Exotic BaseModel variants: extra=forbid, Generic[T], RootModel, defer_build, create_model(__base__)
    class _StrictBase(BaseModel):
        model_config = ConfigDict(extra="forbid", frozen=True)
        a: int

    mf_sb = ModelField(field_info=FieldInfo(annotation=_StrictBase), name="sb")
    dyn_sub = create_model("StrictDynSub", __base__=_StrictBase, b=(str, ...))
    mf_ds = ModelField(field_info=FieldInfo(annotation=dyn_sub), name="ds")
    assert mf_ds._type_adapter is not mf_sb._type_adapter
    val_ds, err_ds = mf_ds.validate({"a": 1, "b": "ok"})
    assert err_ds == [] and val_ds.model_dump() == {"a": 1, "b": "ok"}
    _, err_extra = mf_ds.validate({"a": 1, "b": "ok", "extra": 2})
    assert len(err_extra) == 1

    _BoxT = TypeVar("_BoxT")

    class _GenericBox(BaseModel, Generic[_BoxT]):
        item: _BoxT

    mf_bi = ModelField(field_info=FieldInfo(annotation=_GenericBox[int]), name="bi")
    mf_bs = ModelField(field_info=FieldInfo(annotation=_GenericBox[str]), name="bs")
    assert mf_bi._type_adapter is not mf_bs._type_adapter

    class _IntRoot(RootModel[int]):
        pass

    mf_ir1 = ModelField(field_info=FieldInfo(annotation=_IntRoot), name="ir1")
    mf_ir2 = ModelField(field_info=FieldInfo(annotation=_IntRoot), name="ir2")
    assert mf_ir1._type_adapter is mf_ir2._type_adapter

    class _Deferred(BaseModel):
        model_config = ConfigDict(defer_build=True)
        x: int

    mf_def = ModelField(field_info=FieldInfo(annotation=_Deferred), name="df")
    val_def, err_def = mf_def.validate({"x": 7})
    assert err_def == [] and isinstance(val_def, _Deferred) and val_def.x == 7

    # 6e. Ephemeral apps exercising /openapi.json + OAuth2PasswordBearer + class deps reclaim cleanly
    def _build_openapi_app(idx: int) -> tuple[weakref.ref[Any], ...]:
        app = FastAPI()
        dyn = create_model(f"HeavyOA_{idx}", x=(int, ...), y=(str, ...))
        oauth2 = OAuth2PasswordBearer(tokenUrl=f"token-{idx}")

        class _DepClass:
            def __init__(self, q: int = 1) -> None:
                self.q = q

        def _sec_inner(scopes: SecurityScopes) -> list[str]:
            return list(scopes.scopes)

        def _sec_mid(v: list[str] = Depends(_sec_inner)) -> list[str]:
            return v

        def _ep(
            body: Any,
            d: Any = Depends(_DepClass),
            s: list[str] = Security(_sec_mid, scopes=["read"]),
            t: str = Depends(oauth2),
        ) -> Any:
            assert d.q == 1 and s == ["read"] and t == f"tok-{idx}"
            return body

        _ep.__annotations__["body"] = dyn
        _ep.__annotations__["return"] = dyn
        app.add_api_route("/h", _ep, methods=["POST"], response_model=dyn)
        app.dependency_overrides[oauth2] = lambda: f"tok-{idx}"
        with TestClient(app) as client:
            assert client.post("/h", json={"x": idx, "y": "ok"}).status_code == 200
            assert client.get("/openapi.json").status_code == 200
        return (
            weakref.ref(app),
            weakref.ref(dyn),
            weakref.ref(oauth2),
            weakref.ref(_DepClass),
            weakref.ref(_sec_mid),
        )

    oa_refs = [_build_openapi_app(i) for i in range(20)]
    gc.collect()
    gc.collect()
    for slot_idx in range(5):
        assert sum(1 for row in oa_refs if row[slot_idx]() is not None) == 0


def test_f_di_1_2_3_combined_interactions_and_extra_edge_cases() -> None:
    # 7a. Combined F-DI-1 + F-DI-2 + F-DI-3: mid-request reassignment activates
    # overlapping Security override + plain SecurityBase override in same request
    app_combo = FastAPI()
    oauth2 = OAuth2PasswordBearer(tokenUrl="token")
    combo_log: list[tuple[Any, ...]] = []

    def inner_sec(scopes: SecurityScopes) -> list[str]:
        res = list(scopes.scopes)
        combo_log.append(("inner_sec", res))
        return res

    def fake_oauth_plain() -> str:
        combo_log.append(("fake_oauth_plain",))
        return f"tok-{len(combo_log)}"

    def real_mid(t: Annotated[str, Depends(oauth2)]) -> str:
        return f"real:{t}"

    def fake_mid(s: Annotated[list[str], Depends(inner_sec)]) -> str:
        combo_log.append(("fake_mid", s))
        return f"fake:{s}"

    def mutator() -> str:
        app_combo.dependency_overrides = {oauth2: fake_oauth_plain, real_mid: fake_mid}
        return "mut"

    def outer_same(m: Annotated[str, Security(real_mid, scopes=["read"])]) -> str:
        return m

    def outer_write(m: Annotated[str, Security(real_mid, scopes=["write"])]) -> str:
        return m

    @app_combo.get("/combo")
    def ep_combo(
        _m: Annotated[str, Depends(mutator)],
        r1: Annotated[str, Security(outer_same, scopes=["read"])],
        w1: Annotated[str, Security(outer_write, scopes=["read"])],
        r2: Annotated[str, Security(outer_same, scopes=["read"])],
    ) -> dict[str, str]:
        return {"r1": r1, "w1": w1, "r2": r2}

    r_combo = TestClient(app_combo).get("/combo")
    assert r_combo.status_code == 200
    assert r_combo.json() == {
        "r1": "fake:['read']",
        "w1": "fake:['read', 'write']",
        "r2": "fake:['read']",
    }
    assert combo_log == [
        ("inner_sec", ["read"]),
        ("fake_mid", ["read"]),
        ("inner_sec", ["read", "write"]),
        ("fake_mid", ["read", "write"]),
    ]

    # 7b. F-DI-1: Security(real, scopes=["read"]) vs Depends(real) overridden by plain callable
    app_sec_vs_dep = FastAPI()
    svd_calls = 0

    def real_svd(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def fake_svd() -> str:
        nonlocal svd_calls
        svd_calls += 1
        return f"svd-{svd_calls}"

    @app_sec_vs_dep.get("/svd")
    def ep_svd(
        a: Annotated[Any, Security(real_svd, scopes=["read"])],
        b: Annotated[Any, Depends(real_svd)],
        c: Annotated[Any, Security(real_svd, scopes=["read"])],
    ) -> dict[str, Any]:
        return {"a": a, "b": b, "c": c}

    app_sec_vs_dep.dependency_overrides[real_svd] = fake_svd
    r_svd = TestClient(app_sec_vs_dep).get("/svd")
    assert r_svd.status_code == 200
    assert r_svd.json() == {"a": "svd-1", "b": "svd-2", "c": "svd-1"}
    assert svd_calls == 2

    # 7c. F-DI-2: Reassignment inside Pydantic validator, yield dep, to None,
    # to dict subclass overriding __getitem__, and non-empty -> empty diamond
    app_val = FastAPI()

    def target_val() -> str:
        return "real"

    def fake_val() -> str:
        return "fake-from-validator"

    class _ValidatorBody(BaseModel):
        x: int

        @field_validator("x")
        @classmethod
        def _reassign_on_validate(cls, v: int) -> int:
            app_val.dependency_overrides = {target_val: fake_val}
            return v

    def dep_body(m: _ValidatorBody) -> int:
        return m.x

    @app_val.post("/val")
    def ep_val(
        a: Annotated[int, Depends(dep_body)],
        b: Annotated[str, Depends(target_val)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    r_val = TestClient(app_val).post("/val", json={"x": 9})
    assert r_val.status_code == 200
    assert r_val.json() == {"a": 9, "b": "fake-from-validator"}

    # Yield dep reassignment + reassignment to None + dict subclass overriding __getitem__
    app_y = FastAPI()

    def target_y() -> str:
        return "real-y"

    def fake_y() -> str:
        return "fake-y"

    class _CustomGetItemDict(dict[Any, Any]):
        def __getitem__(self, key: Any) -> Any:
            if key is target_y:
                return fake_y
            return super().__getitem__(key)

        def __contains__(self, key: object) -> bool:
            return key is target_y or super().__contains__(key)

    def yield_reassign_custom() -> Generator[str, None, None]:
        app_y.dependency_overrides = _CustomGetItemDict({"sentinel": 1})
        yield "y1"

    def clear_to_none() -> str:
        app_y.dependency_overrides = cast(Any, None)
        return "cleared"

    @app_y.get("/yield-custom")
    def ep_yc(
        _y: Annotated[str, Depends(yield_reassign_custom)],
        v1: Annotated[str, Depends(target_y)],
        _c: Annotated[str, Depends(clear_to_none)],
        v2: Annotated[str, Depends(target_y, use_cache=False)],
    ) -> dict[str, str]:
        return {"v1": v1, "v2": v2}

    r_yc = TestClient(app_y).get("/yield-custom")
    assert r_yc.status_code == 200
    assert r_yc.json() == {"v1": "fake-y", "v2": "real-y"}

    # Non-empty -> empty diamond AND nested last-child reassignment
    app_n2e = FastAPI()
    ev_n2e: list[str] = []

    def real_sub_n2e() -> str:
        ev_n2e.append("real_sub")
        return "rs"

    def leaf_n2e(s: Annotated[str, Depends(real_sub_n2e)]) -> str:
        ev_n2e.append("leaf")
        return f"leaf:{s}"

    def fake_leaf_n2e() -> str:
        ev_n2e.append("fake_leaf")
        return "fake"

    def parent_n2e(x: Annotated[str, Depends(leaf_n2e)]) -> str:
        ev_n2e.append("parent")
        return f"p:{x}"

    def clear_n2e() -> str:
        ev_n2e.append("clear")
        app_n2e.dependency_overrides = {}
        return "ok"

    @app_n2e.get("/n2e")
    def ep_n2e(
        p1: Annotated[str, Depends(parent_n2e)],
        _c: Annotated[str, Depends(clear_n2e)],
        p2: Annotated[str, Depends(parent_n2e)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    app_n2e.dependency_overrides = {leaf_n2e: fake_leaf_n2e}
    r_n2e = TestClient(app_n2e).get("/n2e")
    assert r_n2e.status_code == 200
    assert r_n2e.json() == {"p1": "p:fake", "p2": "p:fake"}
    assert ev_n2e == ["fake_leaf", "parent", "clear", "real_sub"]


def test_f_di_4_o1_tracked_list_warm_hit_and_all_in_place_mutators(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 8a. On get_dependant()-built Security diamonds, warm hits MUST be O(1)
    # with descendants_snapshot == () and 0 calls to _descendants_snapshot_matches
    app = FastAPI()

    async def leaf(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    current: Callable[..., Any] = leaf
    for idx in range(6):
        prev = current

        async def _layer(
            left: Annotated[Any, Depends(prev)],
            right: Annotated[Any, Depends(prev)],
        ) -> tuple[Any, Any]:
            return (left, right)

        _layer.__name__ = f"sec_diamond_{idx}"
        current = _layer

    @app.get("/sec-diamond-o1")
    async def ep_sec_diamond(
        val: Annotated[Any, Security(current, scopes=["read", "write"])],
    ) -> dict[str, bool]:
        return {"ok": val is not None}

    client = TestClient(app)
    assert client.get("/sec-diamond-o1").json() == {"ok": True}

    route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/sec-diamond-o1"
    )
    top_sec_dep = route.dependant.dependencies[0]
    mid_dep = top_sec_dep.dependencies[0]
    assert mid_dep._runtime_cache is not None
    assert mid_dep._runtime_cache.descendants_snapshot == ()

    snapshot_match_calls = 0
    orig_matches = dep_models._descendants_snapshot_matches

    def _counted_matches(snapshot: Any) -> bool:
        nonlocal snapshot_match_calls
        snapshot_match_calls += 1
        return orig_matches(snapshot)

    monkeypatch.setattr(dep_models, "_descendants_snapshot_matches", _counted_matches)
    assert client.get("/sec-diamond-o1").json() == {"ok": True}
    assert snapshot_match_calls == 0

    # Runtime override get_dependant() with nested sub-deps must NOT bump _DEPENDANT_SCOPE_VERSION
    version_before = dep_models._DEPENDANT_SCOPE_VERSION

    def _ovr_child(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def _ovr_parent(s: Annotated[list[str], Depends(_ovr_child)]) -> list[str]:
        return s

    _ = get_dependant(path="/sec-diamond-o1", call=_ovr_parent)
    assert dep_models._DEPENDANT_SCOPE_VERSION == version_before

    # 8b. All in-place mutators on armed _ScopeTrackedList descendants invalidate in O(1)
    def _plain() -> str:
        return "p"

    def _scope_fn(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    scope_leaf = Dependant(call=_scope_fn, security_scopes_param_name="scopes")
    plain_leaf = Dependant(call=_plain)

    # Build a 3-level tree via get_dependant (so dependencies & own_oauth_scopes are _ScopeTrackedList)
    def _d_inner() -> str:
        return "i"

    def _d_mid(x: Annotated[str, Depends(_d_inner)]) -> str:
        return x

    def _d_top(m: Annotated[str, Depends(_d_mid)]) -> str:
        return m

    tree = get_dependant(path="/mut", call=_d_top, parent_oauth_scopes=["read"])
    inner_node = tree.dependencies[0].dependencies[0]
    assert isinstance(inner_node.dependencies, _ScopeTrackedList)
    assert isinstance(inner_node.own_oauth_scopes, _ScopeTrackedList)

    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")
    assert rt.descendants_snapshot == ()

    # append & pop
    inner_node.dependencies.append(scope_leaf)
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    inner_node.dependencies.pop()
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")

    # Failed pop() / remove() must NOT bump _DEPENDANT_SCOPE_VERSION
    v_stable = dep_models._DEPENDANT_SCOPE_VERSION
    with pytest.raises(IndexError):
        inner_node.dependencies.pop()
    with pytest.raises(ValueError):
        inner_node.dependencies.remove(scope_leaf)
    assert dep_models._DEPENDANT_SCOPE_VERSION == v_stable

    # extend & clear
    inner_node.dependencies.extend([scope_leaf])
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    inner_node.dependencies.clear()
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")

    # insert & remove
    inner_node.dependencies.insert(0, scope_leaf)
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    inner_node.dependencies.remove(scope_leaf)
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")

    # += & __setitem__ & __delitem__ & *= 0
    inner_node.dependencies += [plain_leaf]
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")
    inner_node.dependencies[0] = scope_leaf
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    del inner_node.dependencies[0]
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")
    inner_node.dependencies.append(scope_leaf)
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    inner_node.dependencies *= 0
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")

    # own_oauth_scopes tracked list append & clear
    assert inner_node.own_oauth_scopes is not None
    inner_node.own_oauth_scopes.append("admin")
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")
    inner_node.own_oauth_scopes.clear()
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, (), "")

    # Descendant call mutated to SecurityBase
    inner_node.call = OAuth2PasswordBearer(tokenUrl="token")
    rt = _get_dependant_runtime_cache(dependant=tree)
    assert rt.cache_key == (_d_top, ("read",), "")

    # 8c. copy.copy, copy.deepcopy (unarmed copy!), and pickle on _ScopeTrackedList
    armed_list: _ScopeTrackedList[str] = _ScopeTrackedList(["a", "b"])
    armed_list._armed = True
    assert copy.copy(armed_list) == ["a", "b"]
    assert type(copy.copy(armed_list)) is list
    dc_list = copy.deepcopy(armed_list)
    assert isinstance(dc_list, _ScopeTrackedList)
    assert dc_list == ["a", "b"]
    assert dc_list._armed is False
    assert pickle.loads(pickle.dumps(armed_list)) == ["a", "b"]
