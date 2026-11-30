from __future__ import annotations

import builtins
import concurrent.futures
import gc
import inspect
import sys
import threading
import weakref
from enum import Enum
from typing import Annotated, Any, TypeVar

import fastapi.dependencies.models as dep_models
import fastapi.dependencies.utils as dep_utils
import fastapi.routing as fastapi_routing
import pytest
from fastapi import Body, Depends, FastAPI, Query
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from fastapi.security import HTTPBearer
from fastapi.testclient import TestClient
from pydantic import AfterValidator, BaseModel

# ---------------------------------------------------------------------------
# Module-level state for string-annotation invalidation & TOCTOU probes
# ---------------------------------------------------------------------------

_TOCTOU_T: Any = int
_GAP1_ITEM: Any = int
_GAP2_TARGET: Any = int
_GAP2_REF: Any = "_GAP2_TARGET"
_GAP3_LIMITS: list[int] = [10]
_GAP4_CUR: Any = int
_SIDE_EFFECT_T: Any = int


def _gap4_get_type() -> Any:
    return _GAP4_CUR


def _side_effect_mutator() -> Any:
    global _SIDE_EFFECT_T
    _SIDE_EFFECT_T = str
    return int


class _SampleBody(BaseModel):
    a: int
    b: str


def _dep1(q: int = 1) -> int:
    return q


def _dep2(x: int = Depends(_dep1)) -> int:
    return x


# ---------------------------------------------------------------------------
# 1. [12A-F1] Lazy APIRoute.app concurrency: single build, single wrap, no clobber
# ---------------------------------------------------------------------------


def test_audit12_lazy_api_route_app_concurrent_first_access_and_assignment() -> None:
    prev_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-5)
    try:
        # (a) 16 concurrent threads on brand-new unpatched APIRoute -> always 1 build
        multi_build_trials = 0
        for _ in range(25):
            app = FastAPI()

            @app.post("/items")
            async def ep(
                body: _SampleBody = Body(...), d: int = Depends(_dep2)
            ) -> dict[str, Any]:
                return {"a": body.a, "d": d}

            route = next(
                r for r in app.routes if isinstance(r, APIRoute) and r.path == "/items"
            )
            assert "app" not in route.__dict__
            barrier = threading.Barrier(16)

            def _read_app(r: APIRoute = route, b: threading.Barrier = barrier) -> Any:
                b.wait()
                return r.app

            with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
                results = [
                    f.result() for f in [pool.submit(_read_app) for _ in range(16)]
                ]
            if len({id(x) for x in results}) > 1:
                multi_build_trials += 1
        assert multi_build_trials == 0
    finally:
        sys.setswitchinterval(prev_interval)

    # (b) Instance wrapper mutating dependant.call inside get_route_handler runs ONCE
    app2 = FastAPI()

    @app2.get("/wrap")
    async def wrap_ep() -> dict[str, int]:
        return {"ok": 1}

    route2 = next(
        r for r in app2.routes if isinstance(r, APIRoute) and r.path == "/wrap"
    )
    orig_grh = route2.get_route_handler
    wrap_builds = 0
    wrapped_invocations = 0
    entered_grh = threading.Event()
    release_grh = threading.Event()

    def _wrapping_grh() -> Any:
        nonlocal wrap_builds
        wrap_builds += 1
        orig_call = route2.dependant.call
        assert orig_call is not None

        async def _wrapped_call(*a: Any, **kw: Any) -> Any:
            nonlocal wrapped_invocations
            wrapped_invocations += 1
            return await orig_call(*a, **kw)

        route2.dependant.call = _wrapped_call
        entered_grh.set()
        release_grh.wait(timeout=5)
        return orig_grh()

    route2_any: Any = route2
    route2_any.get_route_handler = _wrapping_grh
    barrier2 = threading.Barrier(8)

    def _worker2() -> Any:
        barrier2.wait()
        return route2.app

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_worker2) for _ in range(8)]
        assert entered_grh.wait(timeout=5)
        release_grh.set()
        built_apps = [f.result() for f in futs]

    assert wrap_builds == 1
    assert len({id(a) for a in built_apps}) == 1
    assert TestClient(app2).get("/wrap").json() == {"ok": 1}
    assert wrapped_invocations == 1

    # (c) Concurrent `route.app = custom_app` must NOT be clobbered by in-flight build
    app3 = FastAPI()

    @app3.get("/clobber")
    async def clobber_ep() -> dict[str, str]:
        return {"from": "orig"}

    route3 = next(
        r for r in app3.routes if isinstance(r, APIRoute) and r.path == "/clobber"
    )
    orig_grh3 = route3.get_route_handler
    in_build = threading.Event()
    proceed_build = threading.Event()

    def _slow_grh3() -> Any:
        in_build.set()
        proceed_build.wait(timeout=5)
        return orig_grh3()

    route3_any: Any = route3
    route3_any.get_route_handler = _slow_grh3

    async def _custom_app(scope: Any, receive: Any, send: Any) -> None:
        resp = JSONResponse({"from": "custom"})
        await resp(scope, receive, send)

    t = threading.Thread(target=lambda: route3.app)
    t.start()
    assert in_build.wait(timeout=5)
    route3.app = _custom_app
    proceed_build.set()
    t.join(timeout=5)
    assert route3.app is _custom_app
    assert TestClient(app3).get("/clobber").json() == {"from": "custom"}


# ---------------------------------------------------------------------------
# 2. [12A-F6 & 12A-F7] APIRoute re-init invalidation + late monkeypatch isolation
# ---------------------------------------------------------------------------


def test_audit12_lazy_api_route_reinit_and_late_monkeypatch_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/old")
    async def old_ep() -> dict[str, str]:
        return {"ep": "old"}

    client = TestClient(app)
    assert client.get("/old").json() == {"ep": "old"}

    r = next(x for x in app.routes if isinstance(x, APIRoute) and x.path == "/old")
    v0 = fastapi_routing._route_mutation_version

    async def new_ep() -> dict[str, str]:
        return {"ep": "new"}

    r.__init__("/new", new_ep, methods=["GET"])
    assert fastapi_routing._route_mutation_version > v0
    assert client.get("/new").status_code == 200
    assert client.get("/new").json() == {"ep": "new"}

    # Late temporary monkeypatch of routing.get_request_handler must NOT poison
    # a pre-existing lazy route (matches eager b8dc350 semantics)
    app2 = FastAPI()

    @app2.get("/real")
    async def real_ep() -> dict[str, str]:
        return {"from": "real"}

    pre_route = next(
        x for x in app2.routes if isinstance(x, APIRoute) and x.path == "/real"
    )
    assert "app" not in pre_route.__dict__

    def _fake_grh(*args: Any, **kwargs: Any) -> Any:
        async def _fake_handler(request: Any) -> JSONResponse:
            return JSONResponse({"from": "TEMP_MOCK"})

        return _fake_handler

    monkeypatch.setattr(fastapi_routing, "get_request_handler", _fake_grh)
    # Route created BEFORE patch stays real during AND after patch
    assert TestClient(app2).get("/real").json() == {"from": "real"}
    # Route created DURING patch uses patched handler
    app3 = FastAPI()

    @app3.get("/mocked")
    async def mocked_ep() -> dict[str, str]:
        return {"from": "real"}

    assert TestClient(app3).get("/mocked").json() == {"from": "TEMP_MOCK"}
    monkeypatch.undo()
    assert TestClient(app2).get("/real").json() == {"from": "real"}


# ---------------------------------------------------------------------------
# 3. [12A-F2] Bound __call__ cache rejects __getattr__ / custom __getattribute__
# ---------------------------------------------------------------------------


def test_audit12_bound_call_sig_cache_rejects_getattr_and_custom_getattribute() -> None:
    class _ProxySig:
        def __init__(self, target: Any) -> None:
            self._target = target

        def __getattr__(self, name: str) -> Any:
            return getattr(self._target, name)

        def __call__(self, *args: Any, **kwargs: Any) -> Any:
            return self._target(*args, **kwargs)

    def fn1(a: int) -> None:
        pass

    def fn2(b: str) -> None:
        pass

    fn1_any: Any = fn1
    fn2_any: Any = fn2
    fn1_any.__signature__ = inspect.signature(fn1)
    fn2_any.__signature__ = inspect.signature(fn2)

    s1 = dep_utils.get_typed_signature(_ProxySig(fn1))
    s2 = dep_utils.get_typed_signature(_ProxySig(fn2))
    assert list(s1.parameters.keys()) == ["a"]
    assert list(s2.parameters.keys()) == ["b"]

    class _ProxyWrapped:
        def __init__(self, target: Any) -> None:
            self._target = target

        def __getattr__(self, name: str) -> Any:
            if name == "__wrapped__":
                return self._target
            raise AttributeError(name)

        def __call__(self, *args: Any, **kwargs: Any) -> Any:
            return self._target(*args, **kwargs)

    def w1(x: int) -> None:
        pass

    def w2(y: float) -> None:
        pass

    sw1 = dep_utils.get_typed_signature(_ProxyWrapped(w1))
    sw2 = dep_utils.get_typed_signature(_ProxyWrapped(w2))
    assert list(sw1.parameters.keys()) == ["x"]
    assert list(sw2.parameters.keys()) == ["y"]

    class _CustomGetAttribute:
        def __init__(self, sig: inspect.Signature) -> None:
            object.__setattr__(self, "_sig", sig)

        def __getattribute__(self, name: str) -> Any:
            if name == "__signature__":
                return object.__getattribute__(self, "_sig")
            return object.__getattribute__(self, name)

        def __call__(self, *args: Any, **kwargs: Any) -> None:
            pass

    sg1 = dep_utils.get_typed_signature(_CustomGetAttribute(inspect.signature(fn1)))
    sg2 = dep_utils.get_typed_signature(_CustomGetAttribute(inspect.signature(fn2)))
    assert list(sg1.parameters.keys()) == ["a"]
    assert list(sg2.parameters.keys()) == ["b"]


# ---------------------------------------------------------------------------
# 4. [12A-F3] Multi-threaded & side-effect TOCTOU never permanently poisons cache
# ---------------------------------------------------------------------------


def test_audit12_sig_cache_toctou_race_never_poisons_snapshot() -> None:
    global _TOCTOU_T, _SIDE_EFFECT_T

    # (a) Single-threaded annotation side-effect mutating global used by earlier param
    _SIDE_EFFECT_T = int

    def _se_fn(
        a: _SIDE_EFFECT_T, b: Annotated[int, _side_effect_mutator()] = 1
    ) -> None:
        pass

    # Warm to admit into _FUNC_TYPED_SIG_CACHE
    dep_utils.get_typed_signature(_se_fn)
    _SIDE_EFFECT_T = int
    dep_utils.get_typed_signature(_se_fn)
    # Now _SIDE_EFFECT_T is str; subsequent call MUST observe str, not stale int!
    _SIDE_EFFECT_T = str
    assert dep_utils.get_typed_signature(_se_fn).parameters["a"].annotation is str

    # (b) Multi-threaded int <-> str ABA mutator racing against get_typed_signature
    _TOCTOU_T = int

    def _toctou_fn(a: _TOCTOU_T, b: int = 1, c: str = "x", d: float = 1.0) -> None:
        pass

    prev_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    stop = threading.Event()

    def _mutator() -> None:
        global _TOCTOU_T
        while not stop.is_set():
            _TOCTOU_T = str if _TOCTOU_T is int else int

    mt = threading.Thread(target=_mutator)
    mt.start()
    try:
        for _ in range(120):
            with dep_utils._FUNC_TYPED_SIG_CACHE._lock:
                dep_utils._FUNC_TYPED_SIG_CACHE._cache.pop(id(_toctou_fn), None)
                dep_utils._FUNC_TYPED_SIG_CACHE._seen[id(_toctou_fn)] = None
            dep_utils.get_typed_signature(_toctou_fn)
    finally:
        stop.set()
        mt.join(timeout=5)
        sys.setswitchinterval(prev_interval)

    _TOCTOU_T = int
    assert dep_utils.get_typed_signature(_toctou_fn).parameters["a"].annotation is int
    _TOCTOU_T = str
    assert dep_utils.get_typed_signature(_toctou_fn).parameters["a"].annotation is str
    _TOCTOU_T = int


# ---------------------------------------------------------------------------
# 5. [12A-F4] All 4 string-annotation cache invalidation gaps closed
# ---------------------------------------------------------------------------


def test_audit12_sig_cache_string_annotation_invalidation_gaps() -> None:
    global _GAP1_ITEM, _GAP2_TARGET, _GAP4_CUR

    # Gap 1: nested comprehension inside string annotation
    _GAP1_ITEM = int

    def _g1_fn(x: Annotated[int, tuple(_GAP1_ITEM for _ in (1,))]) -> None:
        pass

    dep_utils.get_typed_signature(_g1_fn)
    dep_utils.get_typed_signature(_g1_fn)
    _GAP1_ITEM = str
    s_g1 = dep_utils.get_typed_signature(_g1_fn)
    assert s_g1.parameters["x"].annotation.__metadata__ == ((str,),)

    # Gap 2: double-indirection string annotation
    _GAP2_TARGET = int

    def _g2_fn(x: Any) -> None:
        pass

    _g2_fn.__annotations__["x"] = "_GAP2_REF"

    dep_utils.get_typed_signature(_g2_fn)
    dep_utils.get_typed_signature(_g2_fn)
    _GAP2_TARGET = str
    assert dep_utils.get_typed_signature(_g2_fn).parameters["x"].annotation is str

    # Gap 3: mutable list global mutated in place
    _GAP3_LIMITS[0] = 10

    def _g3_fn(x: Annotated[int, Query(le=_GAP3_LIMITS[0])]) -> None:
        pass

    dep_utils.get_typed_signature(_g3_fn)
    dep_utils.get_typed_signature(_g3_fn)
    _GAP3_LIMITS[0] = 999
    s_g3 = dep_utils.get_typed_signature(_g3_fn)
    q_meta = s_g3.parameters["x"].annotation.__metadata__[0]
    assert any(getattr(m, "le", None) == 999 for m in q_meta.metadata)

    # Gap 4a: user function call inside string annotation
    _GAP4_CUR = int

    def _g4_fn(x: Any) -> None:
        pass

    _g4_fn.__annotations__["x"] = "_gap4_get_type()"

    dep_utils.get_typed_signature(_g4_fn)
    dep_utils.get_typed_signature(_g4_fn)
    _GAP4_CUR = str
    assert dep_utils.get_typed_signature(_g4_fn).parameters["x"].annotation is str

    # Gap 4b: builtins mutation for name absent from fn.__globals__
    builtin_name = "_audit12_temp_builtin_type"
    setattr(builtins, builtin_name, int)
    try:

        def _g4b_fn(x: Any) -> None:
            pass

        _g4b_fn.__annotations__["x"] = builtin_name

        dep_utils.get_typed_signature(_g4b_fn)
        dep_utils.get_typed_signature(_g4b_fn)
        setattr(builtins, builtin_name, str)
        assert dep_utils.get_typed_signature(_g4b_fn).parameters["x"].annotation is str
    finally:
        delattr(builtins, builtin_name)


# ---------------------------------------------------------------------------
# 6. [12A-F5] Zero permanent GC-surviving memory leaks in _TypedSignatureCache
# ---------------------------------------------------------------------------


def test_audit12_sig_cache_no_permanent_memory_leaks() -> None:
    def _case_after_validator() -> list[weakref.ref[Any]]:
        def target(x: Any) -> None:
            pass

        def validator(v: Any) -> Any:
            return target if v is None else v

        target.__annotations__["x"] = Annotated[int, AfterValidator(validator)]
        dep_utils.get_typed_signature(target)
        dep_utils.get_typed_signature(target)
        return [weakref.ref(target), weakref.ref(validator)]

    def _case_field_info_extra() -> list[weakref.ref[Any]]:
        def target(x: int = 1) -> None:
            pass

        q = Query(1, json_schema_extra=lambda s: s.update({"fn": target.__name__}))
        target.__defaults__ = (q,)
        dep_utils.get_typed_signature(target)
        dep_utils.get_typed_signature(target)
        return [weakref.ref(target), weakref.ref(q)]

    def _case_dynamic_type_self_ref() -> list[weakref.ref[Any]]:
        def _call(self: Any, x: Any = None) -> None:
            pass

        dyn_cls = type("Audit12DynCallable", (), {"__call__": _call})
        _call.__annotations__["x"] = dyn_cls
        inst = dyn_cls()
        dep_utils.get_typed_signature(inst)
        dep_utils.get_typed_signature(inst)
        return [weakref.ref(dyn_cls), weakref.ref(_call)]

    def _case_local_enum() -> list[weakref.ref[Any]]:
        def target(x: Any = None) -> None:
            pass

        class _LocalEnum(Enum):
            A = target

        target.__defaults__ = (_LocalEnum.A,)
        dep_utils.get_typed_signature(target)
        dep_utils.get_typed_signature(target)
        return [weakref.ref(target), weakref.ref(_LocalEnum)]

    def _case_security_base_custom_attr() -> list[weakref.ref[Any]]:
        def target(x: Any = None) -> None:
            pass

        scheme = HTTPBearer()
        scheme_any: Any = scheme
        scheme_any.extra_ref = target
        target.__defaults__ = (Depends(scheme),)
        dep_utils.get_typed_signature(target)
        dep_utils.get_typed_signature(target)
        return [weakref.ref(target), weakref.ref(scheme)]

    def _case_typevar_local_bound() -> list[weakref.ref[Any]]:
        def target(x: Any = None) -> None:
            pass

        class _LocalBound:
            owner = target

        _Audit12TV = TypeVar("_Audit12TV", bound=_LocalBound)
        target.__annotations__["x"] = _Audit12TV
        dep_utils.get_typed_signature(target)
        dep_utils.get_typed_signature(target)
        return [weakref.ref(target), weakref.ref(_LocalBound)]

    import typing

    for name, fn in [
        ("after_validator", _case_after_validator),
        ("field_info_extra", _case_field_info_extra),
        ("dynamic_type", _case_dynamic_type_self_ref),
        ("local_enum", _case_local_enum),
        ("security_base_attr", _case_security_base_custom_attr),
        ("typevar_bound", _case_typevar_local_bound),
    ]:
        refs = fn()
        # Clear stdlib typing._tp_cache (e.g. Annotated[int, AfterValidator(...)]) so
        # only FastAPI references could possibly keep targets alive.
        for cleanup in getattr(typing, "_cleanups", ()):
            cleanup()
        gc.collect()
        gc.collect()
        alive = [r() for r in refs if r() is not None]
        assert alive == [], f"Permanent leak in {name}: {alive!r}"


# ---------------------------------------------------------------------------
# 7. [12A-F8] Minor parity: error order, inspect monkeypatch, no dead _make_evict
# ---------------------------------------------------------------------------


def test_audit12_minor_error_order_and_inspect_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Monkeypatching inspect.isgeneratorfunction is respected on plain functions
    called = 0
    orig_isgen = inspect.isgeneratorfunction

    def _patched_isgen(obj: Any) -> bool:
        nonlocal called
        called += 1
        return orig_isgen(obj)

    def _plain_fn() -> int:
        return 1

    monkeypatch.setattr(inspect, "isgeneratorfunction", _patched_isgen)
    assert dep_models._is_gen_callable_uncached(_plain_fn) is False
    assert called > 0
    monkeypatch.undo()

    # Endpoint with invalid Path param AND invalid/undefined return annotation should fail
    # on Path param validation (AssertionError) BEFORE return annotation (SyntaxError/NameError)
    app = FastAPI()
    ns: dict[str, Any] = {}
    exec(
        "from __future__ import annotations\n"
        "from fastapi import Path\n"
        "def bad_path_syntax(a: dict[str, int] = Path()) -> '1 +':\n"
        "    return a\n",
        ns,
    )
    with pytest.raises(AssertionError):
        app.get("/bad-path-syntax/{a}")(ns["bad_path_syntax"])

    ns2: dict[str, Any] = {}
    exec(
        "from __future__ import annotations\n"
        "from fastapi import Path\n"
        "def bad_path_ep(a: dict[str, int] = Path()) -> 'Audit12UndefinedRet':\n"
        "    return a\n",
        ns2,
    )
    with pytest.raises(AssertionError):
        app.get("/bad-path/{a}")(ns2["bad_path_ep"])
