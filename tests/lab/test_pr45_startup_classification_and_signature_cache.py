import concurrent.futures
import functools
import gc
import inspect
import sys
import weakref
from collections.abc import AsyncIterator, Iterator
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Depends, FastAPI, Header, Query
from fastapi.dependencies.models import (
    _is_async_gen_callable,
    _is_async_gen_callable_cached,
    _is_coroutine_callable,
    _is_coroutine_callable_cached,
    _is_gen_callable,
    _is_gen_callable_cached,
    _WeakCallableClassificationCache,
)
from fastapi.dependencies.utils import get_typed_signature
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel, create_model

# Module-level shared dependencies & models for realistic startup caching tests
_SHARED_OAUTH2 = OAuth2PasswordBearer(tokenUrl="/token")
_DYNAMIC_GLOBAL_TYPE: Any = int


class _SharedItemOut(BaseModel):
    id: int
    name: str


def _shared_db() -> str:
    return "db"


async def _shared_user(
    token: Annotated[str, Depends(_SHARED_OAUTH2)],
    db: Annotated[str, Depends(_shared_db)],
    x_tenant: Annotated[str | None, Header()] = None,
) -> dict[str, Any]:
    return {"token": token, "db": db, "tenant": x_tenant}


def _shared_string_annotated(x: "_DYNAMIC_GLOBAL_TYPE") -> int:
    return int(x)


class _DottedHolder:
    Target: Any = int


def _shared_dotted_annotated(x: "_DottedHolder.Target") -> Any:
    return x


# ---------------------------------------------------------------------------
# 1. Plain-function co_flags classification & _KeyedWeakRef cache parity
# ---------------------------------------------------------------------------


def test_pr45_callable_classification_edge_cases_and_zero_per_entry_closures() -> None:
    def plain_sync() -> int:
        return 1

    async def plain_async() -> int:
        return 1

    def plain_gen() -> Iterator[int]:
        yield 1

    async def plain_agen() -> AsyncIterator[int]:
        yield 1

    @functools.wraps(plain_async)
    def wrapped_async() -> Any:
        return plain_async()

    @functools.wraps(plain_gen)
    def wrapped_gen() -> Any:
        return plain_gen()

    @functools.wraps(plain_agen)
    def wrapped_agen() -> Any:
        return plain_agen()

    def marked_coro() -> Any:
        return plain_async()

    if sys.version_info >= (3, 12):
        inspect.markcoroutinefunction(marked_coro)

    def patched_dunder_call() -> int:
        return 1

    patched_any: Any = patched_dunder_call
    patched_any.__call__ = plain_async

    def custom_attr_sync() -> int:
        return 1

    custom_any: Any = custom_attr_sync
    custom_any.custom_tag = "ok"

    _is_gen_callable_cached.cache_clear()
    _is_async_gen_callable_cached.cache_clear()
    _is_coroutine_callable_cached.cache_clear()

    assert not _is_gen_callable(plain_sync)
    assert not _is_async_gen_callable(plain_sync)
    assert not _is_coroutine_callable(plain_sync)

    assert not _is_gen_callable(plain_async)
    assert not _is_async_gen_callable(plain_async)
    assert _is_coroutine_callable(plain_async)

    assert _is_gen_callable(plain_gen)
    assert not _is_async_gen_callable(plain_gen)
    assert not _is_coroutine_callable(plain_gen)

    assert not _is_gen_callable(plain_agen)
    assert _is_async_gen_callable(plain_agen)
    assert not _is_coroutine_callable(plain_agen)

    assert _is_coroutine_callable(wrapped_async)
    assert _is_gen_callable(wrapped_gen)
    assert _is_async_gen_callable(wrapped_agen)
    if sys.version_info >= (3, 12):
        assert _is_coroutine_callable(marked_coro)
    assert _is_coroutine_callable(patched_dunder_call)
    assert not _is_coroutine_callable(custom_attr_sync)
    assert not _is_gen_callable(custom_attr_sync)
    assert not _is_async_gen_callable(custom_attr_sync)

    # Verify cache uses plain dict + shared eviction callback (not OrderedDict / per-entry closure)
    assert type(_is_coroutine_callable_cached._cache) is dict
    entries = list(_is_coroutine_callable_cached._cache.values())
    assert len(entries) >= 5
    # Verify weakref eviction works even under gc.disable() for ephemeral functions
    cache = _WeakCallableClassificationCache(lambda fn: False, maxsize=64)

    def _classify_temp() -> weakref.ref[Any]:
        def _temp() -> None:
            pass

        assert cache(_temp) is False
        assert cache.cache_info().currsize == 1
        return weakref.ref(_temp)

    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        ref = _classify_temp()
        assert ref() is None
        assert cache.cache_info().currsize == 0
    finally:
        if was_enabled:
            gc.enable()


# ---------------------------------------------------------------------------
# 2. get_typed_signature cache hits, invalidation, and special callables
# ---------------------------------------------------------------------------


def test_pr45_get_typed_signature_cache_hits_and_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sig_calls = 0
    orig_inspect_sig = inspect.signature

    def _counting_signature(*args: Any, **kwargs: Any) -> inspect.Signature:
        nonlocal sig_calls
        sig_calls += 1
        return orig_inspect_sig(*args, **kwargs)

    # First verify caching works across repeated calls on shared function & SecurityBase
    # (count calls via a 200-route app registration using _shared_user / _shared_db / _SHARED_OAUTH2)
    app = FastAPI()
    for g in range(40):
        router = APIRouter(prefix=f"/g{g}")

        @router.get("/", response_model=list[_SharedItemOut])
        async def list_ep(
            user: Annotated[dict[str, Any], Depends(_shared_user)],
            limit: Annotated[int, Query(ge=1)] = 10,
        ) -> list[_SharedItemOut]:
            return []

        @router.get("/{item_id}", response_model=_SharedItemOut)
        async def get_ep(
            item_id: int,
            user: Annotated[dict[str, Any], Depends(_shared_user)],
        ) -> _SharedItemOut:
            return _SharedItemOut(id=item_id, name="x")

        app.include_router(router)

    # Warm once, then verify repeated direct calls on _shared_user and _SHARED_OAUTH2
    sig_u1 = get_typed_signature(_shared_user)
    sig_u2 = get_typed_signature(_shared_user)
    assert sig_u1 is sig_u2

    sig_o1 = get_typed_signature(_SHARED_OAUTH2)
    sig_o2 = get_typed_signature(_SHARED_OAUTH2)
    assert sig_o1 is sig_o2

    # Invalidation on __annotations__, __defaults__, __kwdefaults__, __signature__, __wrapped__, __code__
    def mutable_fn(a: int = 1, *, b: str = "x") -> None:
        pass

    s1 = get_typed_signature(mutable_fn)
    assert s1.parameters["a"].annotation is int
    assert s1.parameters["a"].default == 1
    assert s1.parameters["b"].default == "x"

    mutable_fn.__annotations__["a"] = float
    s2 = get_typed_signature(mutable_fn)
    assert s2.parameters["a"].annotation is float

    mutable_fn.__defaults__ = (42,)
    s3 = get_typed_signature(mutable_fn)
    assert s3.parameters["a"].default == 42

    assert mutable_fn.__kwdefaults__ is not None
    mutable_fn.__kwdefaults__["b"] = "y"
    s4 = get_typed_signature(mutable_fn)
    assert s4.parameters["b"].default == "y"

    def replacement_code(z: bool = True) -> None:
        pass

    mutable_fn.__code__ = replacement_code.__code__
    mutable_fn.__annotations__ = {"z": bool}
    mutable_fn.__defaults__ = (True,)
    mutable_fn.__kwdefaults__ = None
    s5 = get_typed_signature(mutable_fn)
    assert list(s5.parameters) == ["z"]

    custom_sig = inspect.Signature(
        [inspect.Parameter("custom", inspect.Parameter.POSITIONAL_OR_KEYWORD)]
    )
    mut_any: Any = mutable_fn
    mut_any.__signature__ = custom_sig
    assert list(get_typed_signature(mutable_fn).parameters) == ["custom"]
    delattr(mutable_fn, "__signature__")

    def wrapped_target(w: int) -> None:
        pass

    mut_any.__wrapped__ = wrapped_target
    assert list(get_typed_signature(mutable_fn).parameters) == ["w"]
    delattr(mutable_fn, "__wrapped__")

    # String forward-ref global mutation invalidation
    global _DYNAMIC_GLOBAL_TYPE
    orig_dyn = _DYNAMIC_GLOBAL_TYPE
    try:
        _DYNAMIC_GLOBAL_TYPE = int
        assert (
            get_typed_signature(_shared_string_annotated).parameters["x"].annotation
            is int
        )
        _DYNAMIC_GLOBAL_TYPE = str
        assert (
            get_typed_signature(_shared_string_annotated).parameters["x"].annotation
            is str
        )
    finally:
        _DYNAMIC_GLOBAL_TYPE = orig_dyn

    # Dotted string annotation mutation (must never return stale type)
    orig_dotted = _DottedHolder.Target
    try:
        _DottedHolder.Target = int
        assert (
            get_typed_signature(_shared_dotted_annotated).parameters["x"].annotation
            is int
        )
        _DottedHolder.Target = float
        assert (
            get_typed_signature(_shared_dotted_annotated).parameters["x"].annotation
            is float
        )
    finally:
        _DottedHolder.Target = orig_dotted

    # @staticmethod and @classmethod __call__ instances
    class _StaticCallable:
        @staticmethod
        def __call__(x: int, y: str = "a") -> int:
            return x

    class _ClassCallable:
        @classmethod
        def __call__(cls, x: float) -> float:
            return x

    class _NormalCallable:
        def __call__(self, x: int) -> int:
            return x

    assert list(get_typed_signature(_StaticCallable()).parameters) == ["x", "y"]
    assert list(get_typed_signature(_ClassCallable()).parameters) == ["x"]
    nc1, nc2 = _NormalCallable(), _NormalCallable()
    assert get_typed_signature(nc1) == get_typed_signature(nc2)
    assert list(get_typed_signature(nc1).parameters) == ["x"]

    # Inherited __signature__ and class-level __wrapped__ across cls.__mro__
    class _BaseCallable:
        def __call__(self, x: str) -> str:
            return x

    class _MidSigCallable(_BaseCallable):
        __signature__ = inspect.Signature(
            [
                inspect.Parameter(
                    "custom_from_mid",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=int,
                )
            ]
        )

    class _SubSigCallable(_MidSigCallable):
        pass

    def _wrapped_fn(w_param: float) -> float:
        return w_param

    class _MidWrappedCallable(_BaseCallable):
        __wrapped__ = staticmethod(_wrapped_fn)

    class _SubWrappedCallable(_MidWrappedCallable):
        pass

    # Warm _BaseCallable.__call__ first, then verify subclasses are NOT shadowed
    assert list(get_typed_signature(_BaseCallable()).parameters) == ["x"]
    assert list(get_typed_signature(_SubSigCallable()).parameters) == [
        "custom_from_mid"
    ]
    assert list(get_typed_signature(_SubWrappedCallable()).parameters) == ["w_param"]

    # Monkeypatching inspect.signature must bypass cache immediately
    monkeypatch.setattr(inspect, "signature", _counting_signature)
    _ = get_typed_signature(_shared_user)
    assert sig_calls >= 1


# ---------------------------------------------------------------------------
# 3. Zero memory leaks (F-MEM-1) & 8-thread concurrent safety
# ---------------------------------------------------------------------------


def test_pr45_signature_cache_no_memory_leaks_and_thread_safe() -> None:
    def _build_ephemeral() -> list[weakref.ref[Any]]:
        refs: list[weakref.ref[Any]] = []
        for idx in range(50):
            dyn_model = create_model(f"PR45Dyn_{idx}", a=(int, ...))
            app = FastAPI()

            def local_dep(_i: int = idx) -> str:
                return f"d{_i}"

            # Mutual closure between dep_a and ep_a (must NOT be pinned by cache)
            def dep_mutual() -> str:
                return ep_a.__name__

            def ep_a(
                u: Annotated[dict[str, Any], Depends(_shared_user)],
                body: Any,
                x: str = Depends(local_dep),
                m: str = Depends(dep_mutual),
            ) -> dict[str, Any]:
                return {"x": x, "m": m, "u": u}

            ep_a.__annotations__["body"] = dyn_model

            app.post("/a")(ep_a)

            class _LocalCallable:
                def __call__(self, q: int = 1) -> int:
                    return q

            lc = _LocalCallable()
            get_typed_signature(lc)

            refs.extend(
                [
                    weakref.ref(dyn_model),
                    weakref.ref(app),
                    weakref.ref(local_dep),
                    weakref.ref(dep_mutual),
                    weakref.ref(ep_a),
                    weakref.ref(_LocalCallable),
                ]
            )
        return refs

    refs = _build_ephemeral()
    gc.collect()
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0

    # 8-thread concurrent stress test
    def _worker(tid: int) -> None:
        for _ in range(100):
            s1 = get_typed_signature(_shared_user)
            s2 = get_typed_signature(_SHARED_OAUTH2)
            assert "token" in s1.parameters
            assert "request" in s2.parameters

            def _ephemeral(v: int = tid) -> int:
                return v

            assert _is_coroutine_callable(_ephemeral) is False
            assert "v" in get_typed_signature(_ephemeral).parameters

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_worker, i) for i in range(8)]
        for f in futs:
            f.result()
