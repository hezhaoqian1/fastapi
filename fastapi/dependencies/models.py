import inspect
import sys
import threading
import types
import weakref
from collections.abc import Callable, Iterable
from contextlib import asynccontextmanager as asynccontextmanager
from contextlib import contextmanager as contextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Literal, NamedTuple, Self, SupportsIndex, TypeVar

from fastapi._compat import ModelField
from fastapi.concurrency import _DependencyConcurrency
from fastapi.security.base import SecurityBase
from fastapi.types import DependencyCacheKey

if sys.version_info >= (3, 13):  # pragma: no cover
    from inspect import iscoroutinefunction
else:  # pragma: no cover
    # Preserve legacy _is_coroutine marker detection on Python 3.11 and 3.12.
    # inspect.iscoroutinefunction does not recognize that marker, which affects
    # whether FastAPI awaits a dependency or runs it in a thread.
    from asyncio import iscoroutinefunction


def _unwrapped_call(call: Callable[..., Any] | None) -> Any:
    if call is None:
        return call  # pragma: no cover
    if type(call) is types.FunctionType and "__wrapped__" not in call.__dict__:
        return call
    unwrapped = inspect.unwrap(_impartial(call))
    return unwrapped


def _impartial(func: Callable[..., Any]) -> Callable[..., Any]:
    while isinstance(func, partial):
        func = func.func
    return func


_CALL_SYNC = 0
_CALL_CORO = 1
_CALL_GEN = 2
_CALL_ASYNC_GEN = 3

_DEPENDANT_SCOPE_VERSION: int = 0
_DEPENDANT_PLAN_VERSION: int = 0
_SCOPE_MUTATION_ATTRS: frozenset[str] = frozenset(
    {"call", "dependencies", "own_oauth_scopes", "security_scopes_param_name"}
)

_T = TypeVar("_T")
_EMPTY_ITERABLE: tuple[Any, ...] = ()


class _ScopeTrackedList(list[_T]):
    __slots__ = ("_armed", "_plan_armed")

    def __init__(self, iterable: Iterable[_T] = _EMPTY_ITERABLE) -> None:
        if iterable is not _EMPTY_ITERABLE:
            list.__init__(self, iterable)
        self._armed: bool = False
        self._plan_armed: bool = False

    def _mark_mutated(self) -> None:
        global _DEPENDANT_SCOPE_VERSION, _DEPENDANT_PLAN_VERSION
        if self._armed:
            _DEPENDANT_SCOPE_VERSION += 1
            _DEPENDANT_PLAN_VERSION += 1
        elif self._plan_armed:
            _DEPENDANT_PLAN_VERSION += 1

    def __setitem__(self, index: Any, value: Any) -> None:
        super().__setitem__(index, value)
        self._mark_mutated()

    def __delitem__(self, index: Any) -> None:
        super().__delitem__(index)
        self._mark_mutated()

    def append(self, value: _T, /) -> None:
        list.append(self, value)
        if self._armed or self._plan_armed:
            self._mark_mutated()

    def extend(self, values: Iterable[_T], /) -> None:
        super().extend(values)
        self._mark_mutated()

    def insert(self, index: SupportsIndex, value: _T, /) -> None:
        super().insert(index, value)
        self._mark_mutated()

    def pop(self, index: SupportsIndex = -1, /) -> _T:
        item = super().pop(index)
        self._mark_mutated()
        return item

    def remove(self, value: _T, /) -> None:
        super().remove(value)
        self._mark_mutated()

    def clear(self) -> None:
        if self:
            super().clear()
            self._mark_mutated()

    def reverse(self) -> None:
        super().reverse()
        self._mark_mutated()

    def sort(self, *, key: Any = None, reverse: bool = False) -> None:
        super().sort(key=key, reverse=reverse)
        self._mark_mutated()

    def __add__(self, value: Any, /) -> Any:
        return super().__add__(value)

    def __iadd__(self, value: Any, /) -> Any:
        super().__iadd__(value)
        self._mark_mutated()
        return self

    def __imul__(self, value: SupportsIndex, /) -> Self:
        super().__imul__(value)
        self._mark_mutated()
        return self

    def __copy__(self) -> list[_T]:
        return list(self)

    def __deepcopy__(self, memo: dict[int, Any]) -> "_ScopeTrackedList[_T]":
        copied: _ScopeTrackedList[_T] = _ScopeTrackedList()
        memo[id(self)] = copied
        list.extend(copied, (deepcopy(item, memo) for item in self))
        return copied

    def __reduce__(self) -> tuple[type[list[Any]], tuple[list[Any]]]:
        return (list, (list(self),))


_DescendantSnapshot = tuple[
    tuple["Dependant", tuple["Dependant", ...] | None, bool | None], ...
]


@dataclass(frozen=True, slots=True)
class _DependantRuntimeCache:
    call: Callable[..., Any] | None
    call_kind: int
    cm_factory: Callable[..., Any] | None
    sync_gen_needs_deferred_call: bool
    oauth_scopes: tuple[str, ...]
    cache_key: DependencyCacheKey
    scope: Literal["function", "request"] | None
    has_no_inputs: bool
    own_oauth_scopes_copy: list[str] | None
    parent_oauth_scopes_copy: list[str] | None
    security_scopes_param_name: str | None
    descendants_snapshot: _DescendantSnapshot | None
    scope_version: int
    async_cm_decorator: Any = None
    sync_cm_decorator: Any = None
    solve_plan: Any = None


@dataclass(slots=True, init=False)
class Dependant:
    path_params: list[ModelField] = field(default_factory=list)
    query_params: list[ModelField] = field(default_factory=list)
    header_params: list[ModelField] = field(default_factory=list)
    cookie_params: list[ModelField] = field(default_factory=list)
    body_params: list[ModelField] = field(default_factory=list)
    dependencies: list["Dependant"] = field(default_factory=list)
    name: str | None = None
    call: Callable[..., Any] | None = None
    request_param_name: str | None = None
    websocket_param_name: str | None = None
    http_connection_param_name: str | None = None
    response_param_name: str | None = None
    background_tasks_param_name: str | None = None
    security_scopes_param_name: str | None = None
    own_oauth_scopes: list[str] | None = None
    parent_oauth_scopes: list[str] | None = None
    use_cache: bool = True
    path: str | None = None
    scope: Literal["function", "request"] | None = None
    concurrency: _DependencyConcurrency | None = None
    _runtime_cache: _DependantRuntimeCache | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __init__(
        self,
        path_params: list[ModelField] | None = None,
        query_params: list[ModelField] | None = None,
        header_params: list[ModelField] | None = None,
        cookie_params: list[ModelField] | None = None,
        body_params: list[ModelField] | None = None,
        dependencies: list["Dependant"] | None = None,
        name: str | None = None,
        call: Callable[..., Any] | None = None,
        request_param_name: str | None = None,
        websocket_param_name: str | None = None,
        http_connection_param_name: str | None = None,
        response_param_name: str | None = None,
        background_tasks_param_name: str | None = None,
        security_scopes_param_name: str | None = None,
        own_oauth_scopes: list[str] | None = None,
        parent_oauth_scopes: list[str] | None = None,
        use_cache: bool = True,
        path: str | None = None,
        scope: Literal["function", "request"] | None = None,
        concurrency: _DependencyConcurrency | None = None,
    ) -> None:
        if type(self) is Dependant:
            _DEP_SET_PATH_PARAMS(
                self, _ScopeTrackedList() if path_params is None else path_params
            )
            _DEP_SET_QUERY_PARAMS(
                self, _ScopeTrackedList() if query_params is None else query_params
            )
            _DEP_SET_HEADER_PARAMS(
                self, _ScopeTrackedList() if header_params is None else header_params
            )
            _DEP_SET_COOKIE_PARAMS(
                self, _ScopeTrackedList() if cookie_params is None else cookie_params
            )
            _DEP_SET_BODY_PARAMS(
                self, _ScopeTrackedList() if body_params is None else body_params
            )
            _DEP_SET_DEPENDENCIES(
                self, _ScopeTrackedList() if dependencies is None else dependencies
            )
            _DEP_SET_NAME(self, name)
            _DEP_SET_CALL(self, call)
            _DEP_SET_REQUEST_PARAM_NAME(self, request_param_name)
            _DEP_SET_WEBSOCKET_PARAM_NAME(self, websocket_param_name)
            _DEP_SET_HTTP_CONNECTION_PARAM_NAME(self, http_connection_param_name)
            _DEP_SET_RESPONSE_PARAM_NAME(self, response_param_name)
            _DEP_SET_BACKGROUND_TASKS_PARAM_NAME(self, background_tasks_param_name)
            _DEP_SET_SECURITY_SCOPES_PARAM_NAME(self, security_scopes_param_name)
            _DEP_SET_OWN_OAUTH_SCOPES(self, own_oauth_scopes)
            _DEP_SET_PARENT_OAUTH_SCOPES(self, parent_oauth_scopes)
            _DEP_SET_USE_CACHE(self, use_cache)
            _DEP_SET_PATH(self, path)
            _DEP_SET_SCOPE(self, scope)
            _DEP_SET_CONCURRENCY(self, concurrency)
            _DEP_SET_RUNTIME_CACHE(self, None)
            return
        _set = object.__setattr__
        _set(
            self,
            "path_params",
            _ScopeTrackedList() if path_params is None else path_params,
        )
        _set(
            self,
            "query_params",
            _ScopeTrackedList() if query_params is None else query_params,
        )
        _set(
            self,
            "header_params",
            _ScopeTrackedList() if header_params is None else header_params,
        )
        _set(
            self,
            "cookie_params",
            _ScopeTrackedList() if cookie_params is None else cookie_params,
        )
        _set(
            self,
            "body_params",
            _ScopeTrackedList() if body_params is None else body_params,
        )
        _set(
            self,
            "dependencies",
            _ScopeTrackedList() if dependencies is None else dependencies,
        )
        _set(self, "name", name)
        _set(self, "call", call)
        _set(self, "request_param_name", request_param_name)
        _set(self, "websocket_param_name", websocket_param_name)
        _set(self, "http_connection_param_name", http_connection_param_name)
        _set(self, "response_param_name", response_param_name)
        _set(self, "background_tasks_param_name", background_tasks_param_name)
        _set(self, "security_scopes_param_name", security_scopes_param_name)
        _set(self, "own_oauth_scopes", own_oauth_scopes)
        _set(self, "parent_oauth_scopes", parent_oauth_scopes)
        _set(self, "use_cache", use_cache)
        _set(self, "path", path)
        _set(self, "scope", scope)
        _set(self, "concurrency", concurrency)
        _set(self, "_runtime_cache", None)

    def __setattr__(self, name: str, value: Any) -> None:
        global _DEPENDANT_SCOPE_VERSION, _DEPENDANT_PLAN_VERSION
        was_warm = getattr(self, "_runtime_cache", None) is not None
        object.__setattr__(self, name, value)
        if was_warm:
            _DEPENDANT_PLAN_VERSION += 1
        if name in _SCOPE_MUTATION_ATTRS:
            _DEPENDANT_SCOPE_VERSION += 1

    def __copy__(self) -> "Dependant":
        cls = type(self)
        copied = cls.__new__(cls)
        _set = object.__setattr__
        if cls is Dependant:
            _set(copied, "path_params", self.path_params)
            _set(copied, "query_params", self.query_params)
            _set(copied, "header_params", self.header_params)
            _set(copied, "cookie_params", self.cookie_params)
            _set(copied, "body_params", self.body_params)
            _set(copied, "dependencies", self.dependencies)
            _set(copied, "name", self.name)
            _set(copied, "call", self.call)
            _set(copied, "request_param_name", self.request_param_name)
            _set(copied, "websocket_param_name", self.websocket_param_name)
            _set(copied, "http_connection_param_name", self.http_connection_param_name)
            _set(copied, "response_param_name", self.response_param_name)
            _set(
                copied,
                "background_tasks_param_name",
                self.background_tasks_param_name,
            )
            _set(
                copied,
                "security_scopes_param_name",
                self.security_scopes_param_name,
            )
            _set(copied, "own_oauth_scopes", self.own_oauth_scopes)
            _set(copied, "parent_oauth_scopes", self.parent_oauth_scopes)
            _set(copied, "use_cache", self.use_cache)
            _set(copied, "path", self.path)
            _set(copied, "scope", self.scope)
            _set(copied, "concurrency", self.concurrency)
            _set(copied, "_runtime_cache", None)
            return copied
        for base in cls.__mro__:
            slots = base.__dict__.get("__slots__")
            if not slots:
                continue
            if isinstance(slots, str):
                slots = (slots,)
            for slot in slots:
                if slot in ("__dict__", "__weakref__"):
                    continue
                if slot == "_runtime_cache":
                    _set(copied, "_runtime_cache", None)
                    continue
                attr_name = (
                    f"_{base.__name__.lstrip('_')}{slot}"
                    if slot.startswith("__") and not slot.endswith("__")
                    else slot
                )
                try:
                    value = object.__getattribute__(self, attr_name)
                except AttributeError:
                    continue
                _set(copied, attr_name, value)
        try:
            self_dict = object.__getattribute__(self, "__dict__")
        except AttributeError:
            self_dict = None
        if self_dict is not None:
            copied.__dict__.update(self_dict)
        _set(copied, "_runtime_cache", None)
        return copied

    def __deepcopy__(self, memo: dict[int, Any]) -> "Dependant":
        cls = type(self)
        copied = cls.__new__(cls)
        memo[id(self)] = copied
        _set = object.__setattr__
        if cls is Dependant:
            _set(copied, "path_params", deepcopy(self.path_params, memo))
            _set(copied, "query_params", deepcopy(self.query_params, memo))
            _set(copied, "header_params", deepcopy(self.header_params, memo))
            _set(copied, "cookie_params", deepcopy(self.cookie_params, memo))
            _set(copied, "body_params", deepcopy(self.body_params, memo))
            _set(copied, "dependencies", deepcopy(self.dependencies, memo))
            _set(copied, "name", deepcopy(self.name, memo))
            _set(copied, "call", deepcopy(self.call, memo))
            _set(copied, "request_param_name", deepcopy(self.request_param_name, memo))
            _set(
                copied,
                "websocket_param_name",
                deepcopy(self.websocket_param_name, memo),
            )
            _set(
                copied,
                "http_connection_param_name",
                deepcopy(self.http_connection_param_name, memo),
            )
            _set(
                copied,
                "response_param_name",
                deepcopy(self.response_param_name, memo),
            )
            _set(
                copied,
                "background_tasks_param_name",
                deepcopy(self.background_tasks_param_name, memo),
            )
            _set(
                copied,
                "security_scopes_param_name",
                deepcopy(self.security_scopes_param_name, memo),
            )
            _set(copied, "own_oauth_scopes", deepcopy(self.own_oauth_scopes, memo))
            _set(
                copied,
                "parent_oauth_scopes",
                deepcopy(self.parent_oauth_scopes, memo),
            )
            _set(copied, "use_cache", deepcopy(self.use_cache, memo))
            _set(copied, "path", deepcopy(self.path, memo))
            _set(copied, "scope", deepcopy(self.scope, memo))
            _set(copied, "concurrency", deepcopy(self.concurrency, memo))
            _set(copied, "_runtime_cache", None)
            return copied
        for base in cls.__mro__:
            slots = base.__dict__.get("__slots__")
            if not slots:
                continue
            if isinstance(slots, str):
                slots = (slots,)
            for slot in slots:
                if slot in ("__dict__", "__weakref__"):
                    continue
                if slot == "_runtime_cache":
                    _set(copied, "_runtime_cache", None)
                    continue
                attr_name = (
                    f"_{base.__name__.lstrip('_')}{slot}"
                    if slot.startswith("__") and not slot.endswith("__")
                    else slot
                )
                try:
                    value = object.__getattribute__(self, attr_name)
                except AttributeError:
                    continue
                _set(copied, attr_name, deepcopy(value, memo))
        try:
            self_dict = object.__getattribute__(self, "__dict__")
        except AttributeError:
            self_dict = None
        if self_dict is not None:
            copied.__dict__.update(deepcopy(self_dict, memo))
        _set(copied, "_runtime_cache", None)
        return copied

    def __getstate__(self) -> Any:
        state = object.__getstate__(self)
        if isinstance(state, tuple) and len(state) == 2 and isinstance(state[1], dict):
            dict_state, slot_state = state
            if "_runtime_cache" in slot_state:
                slot_state = dict(slot_state)
                slot_state["_runtime_cache"] = None
            return (dict_state, slot_state)
        return state


_UsesScopesCache = dict[int, tuple[Dependant, bool]]
_CALLABLE_CLASSIFICATION_CACHE_SIZE = 4096


class _CacheInfo(NamedTuple):
    hits: int
    misses: int
    maxsize: int
    currsize: int


_CO_GENERATOR = inspect.CO_GENERATOR
_CO_ASYNC_GENERATOR = inspect.CO_ASYNC_GENERATOR
_CO_COROUTINE = inspect.CO_COROUTINE
_CO_ITERABLE_COROUTINE = inspect.CO_ITERABLE_COROUTINE


class _KeyedWeakRef(weakref.ref[Any]):
    __slots__ = ("key",)
    key: int

    def __new__(
        cls,
        obj: Any,
        key: int,
        callback: Callable[[Any], Any],
    ) -> Self:
        return super().__new__(cls, obj, callback)

    def __init__(
        self,
        obj: Any,
        key: int,
        callback: Callable[[Any], Any],
    ) -> None:
        self.key = key


class _WeakCallableClassificationCache:
    __slots__ = (
        "_func",
        "_maxsize",
        "_cache",
        "_lock",
        "_evict_ref",
        "_hits",
        "_misses",
    )

    def __init__(
        self,
        func: Callable[[Callable[..., Any]], bool],
        *,
        maxsize: int = _CALLABLE_CLASSIFICATION_CACHE_SIZE,
    ) -> None:
        self._func = func
        self._maxsize = maxsize
        cache: dict[int, tuple[weakref.ref[Any], bool]] = {}
        lock = threading.RLock()
        self._cache = cache
        self._lock = lock
        self._hits = 0
        self._misses = 0

        def _evict_ref(dead_ref: _KeyedWeakRef) -> None:
            key = dead_ref.key
            with lock:
                entry = cache.get(key)
                if entry is not None and entry[0] is dead_ref:
                    cache.pop(key, None)

        self._evict_ref = _evict_ref

    def _make_evict(self, key: int) -> Callable[[weakref.ref[Any]], None]:
        cache = self._cache
        lock = self._lock

        def _evict(dead_ref: weakref.ref[Any]) -> None:
            with lock:
                entry = cache.get(key)
                if entry is not None and entry[0] is dead_ref:
                    cache.pop(key, None)

        return _evict

    def __call__(self, call: Callable[..., Any]) -> bool:
        call_id = id(call)
        cache = self._cache
        with self._lock:
            entry = cache.get(call_id)
            if entry is not None and entry[0]() is call:
                self._hits += 1
                del cache[call_id]
                cache[call_id] = entry
                return entry[1]
        result = self._func(call)
        new_entry: tuple[weakref.ref[Any], bool] | None = None
        if self._maxsize > 0:
            try:
                ref: weakref.ref[Any] | None = _KeyedWeakRef(
                    call, call_id, self._evict_ref
                )
            except TypeError:
                ref = None
            if ref is not None:
                new_entry = (ref, result)
        with self._lock:
            self._misses += 1
            if new_entry is not None:
                existing = cache.get(call_id)
                if existing is not None and existing[0]() is call:
                    del cache[call_id]
                    cache[call_id] = existing
                else:
                    if call_id in cache:
                        del cache[call_id]
                    cache[call_id] = new_entry
                    if len(cache) > self._maxsize:
                        cache.pop(next(iter(cache)), None)
        return result

    def cache_clear(self) -> None:
        with self._lock:
            self._cache.clear()
            self._hits = 0
            self._misses = 0

    def cache_info(self) -> _CacheInfo:
        with self._lock:
            return _CacheInfo(
                hits=self._hits,
                misses=self._misses,
                maxsize=self._maxsize,
                currsize=len(self._cache),
            )


def _get_oauth_scopes(*, dependant: Dependant) -> list[str]:
    scopes = (
        dependant.parent_oauth_scopes.copy() if dependant.parent_oauth_scopes else []
    )
    # This doesn't use a set to preserve order, just in case
    for scope in dependant.own_oauth_scopes or []:
        if scope not in scopes:
            scopes.append(scope)
    return scopes


def _get_cache_key(
    *,
    dependant: Dependant,
    uses_scopes_cache: _UsesScopesCache | None = None,
) -> DependencyCacheKey:
    scopes_for_cache = (
        tuple(sorted(set(_get_oauth_scopes(dependant=dependant))))
        if _uses_scopes(dependant=dependant, cache=uses_scopes_cache)
        else ()
    )
    return (
        dependant.call,
        scopes_for_cache,
        _get_computed_scope(dependant=dependant) or "",
    )


def _uses_scopes(
    *, dependant: Dependant, cache: _UsesScopesCache | None = None
) -> bool:
    if cache is None:
        cache = {}
    cache_key = id(dependant)
    cached = cache.get(cache_key)
    if cached is not None and cached[0] is dependant:
        return cached[1]
    if dependant.own_oauth_scopes:
        result = True
    elif dependant.security_scopes_param_name is not None:
        result = True
    elif _is_security_scheme(dependant=dependant):
        result = True
    else:
        result = any(
            _uses_scopes(dependant=sub_dep, cache=cache)
            for sub_dep in dependant.dependencies
        )
    cache[cache_key] = (dependant, result)
    return result


def _is_security_scheme(*, dependant: Dependant) -> bool:
    if dependant.call is None:
        return False  # pragma: no cover
    unwrapped = _unwrapped_call(dependant.call)
    return isinstance(unwrapped, SecurityBase)


def _get_security_scheme(*, dependant: Dependant) -> SecurityBase:
    # Mainly to get the type of SecurityBase, but it's the same dependant.call
    unwrapped = _unwrapped_call(dependant.call)
    assert isinstance(unwrapped, SecurityBase)
    return unwrapped


_DEFAULT_IS_GENERATOR_FUNCTION: Any = inspect.isgeneratorfunction
_DEFAULT_IS_ASYNC_GEN_FUNCTION: Any = inspect.isasyncgenfunction
_DEFAULT_IS_COROUTINE_FUNCTION: Any = iscoroutinefunction


def _is_gen_callable_uncached(call: Callable[..., Any]) -> bool:
    if (
        type(call) is types.FunctionType
        and inspect.isgeneratorfunction is _DEFAULT_IS_GENERATOR_FUNCTION
    ):
        if call.__code__.co_flags & _CO_GENERATOR:
            return True
        d = call.__dict__
        if not d or ("__wrapped__" not in d and "__call__" not in d):
            return False
    if inspect.isgeneratorfunction(_impartial(call)) or inspect.isgeneratorfunction(
        _unwrapped_call(call)
    ):
        return True
    if inspect.isclass(_unwrapped_call(call)):
        return False
    dunder_call = getattr(_impartial(call), "__call__", None)  # noqa: B004
    if dunder_call is None:
        return False  # pragma: no cover
    if inspect.isgeneratorfunction(
        _impartial(dunder_call)
    ) or inspect.isgeneratorfunction(_unwrapped_call(dunder_call)):
        return True
    dunder_unwrapped_call = getattr(_unwrapped_call(call), "__call__", None)  # noqa: B004
    if dunder_unwrapped_call is None:
        return False  # pragma: no cover
    return inspect.isgeneratorfunction(
        _impartial(dunder_unwrapped_call)
    ) or inspect.isgeneratorfunction(_unwrapped_call(dunder_unwrapped_call))


_is_gen_callable_cached = _WeakCallableClassificationCache(_is_gen_callable_uncached)


def _is_gen_callable(call: Callable[..., Any] | None) -> bool:
    if call is None:
        return False  # pragma: no cover
    return _is_gen_callable_cached(call)


def _is_async_gen_callable_uncached(call: Callable[..., Any]) -> bool:
    if (
        type(call) is types.FunctionType
        and inspect.isasyncgenfunction is _DEFAULT_IS_ASYNC_GEN_FUNCTION
    ):
        if call.__code__.co_flags & _CO_ASYNC_GENERATOR:
            return True
        d = call.__dict__
        if not d or ("__wrapped__" not in d and "__call__" not in d):
            return False
    if inspect.isasyncgenfunction(_impartial(call)) or inspect.isasyncgenfunction(
        _unwrapped_call(call)
    ):
        return True
    if inspect.isclass(_unwrapped_call(call)):
        return False
    dunder_call = getattr(_impartial(call), "__call__", None)  # noqa: B004
    if dunder_call is None:
        return False  # pragma: no cover
    if inspect.isasyncgenfunction(
        _impartial(dunder_call)
    ) or inspect.isasyncgenfunction(_unwrapped_call(dunder_call)):
        return True
    dunder_unwrapped_call = getattr(_unwrapped_call(call), "__call__", None)  # noqa: B004
    if dunder_unwrapped_call is None:
        return False  # pragma: no cover
    return inspect.isasyncgenfunction(
        _impartial(dunder_unwrapped_call)
    ) or inspect.isasyncgenfunction(_unwrapped_call(dunder_unwrapped_call))


_is_async_gen_callable_cached = _WeakCallableClassificationCache(
    _is_async_gen_callable_uncached
)


def _is_async_gen_callable(call: Callable[..., Any] | None) -> bool:
    if call is None:
        return False  # pragma: no cover
    return _is_async_gen_callable_cached(call)


_CO_ANY_GENERATOR = _CO_GENERATOR | _CO_ASYNC_GENERATOR
_DEFAULT_MOD_IS_GEN_CALLABLE: Any = _is_gen_callable
_DEFAULT_MOD_IS_ASYNC_GEN_CALLABLE: Any = _is_async_gen_callable
_DEP_DICT: Any = Dependant.__dict__
_DEP_SET_PATH_PARAMS: Any = _DEP_DICT["path_params"].__set__
_DEP_SET_QUERY_PARAMS: Any = _DEP_DICT["query_params"].__set__
_DEP_SET_HEADER_PARAMS: Any = _DEP_DICT["header_params"].__set__
_DEP_SET_COOKIE_PARAMS: Any = _DEP_DICT["cookie_params"].__set__
_DEP_SET_BODY_PARAMS: Any = _DEP_DICT["body_params"].__set__
_DEP_SET_DEPENDENCIES: Any = _DEP_DICT["dependencies"].__set__
_DEP_SET_NAME: Any = _DEP_DICT["name"].__set__
_DEP_SET_CALL: Any = _DEP_DICT["call"].__set__
_DEP_SET_REQUEST_PARAM_NAME: Any = _DEP_DICT["request_param_name"].__set__
_DEP_SET_WEBSOCKET_PARAM_NAME: Any = _DEP_DICT["websocket_param_name"].__set__
_DEP_SET_HTTP_CONNECTION_PARAM_NAME: Any = _DEP_DICT[
    "http_connection_param_name"
].__set__
_DEP_SET_RESPONSE_PARAM_NAME: Any = _DEP_DICT["response_param_name"].__set__
_DEP_SET_BACKGROUND_TASKS_PARAM_NAME: Any = _DEP_DICT[
    "background_tasks_param_name"
].__set__
_DEP_SET_SECURITY_SCOPES_PARAM_NAME: Any = _DEP_DICT[
    "security_scopes_param_name"
].__set__
_DEP_SET_OWN_OAUTH_SCOPES: Any = _DEP_DICT["own_oauth_scopes"].__set__
_DEP_SET_PARENT_OAUTH_SCOPES: Any = _DEP_DICT["parent_oauth_scopes"].__set__
_DEP_SET_USE_CACHE: Any = _DEP_DICT["use_cache"].__set__
_DEP_SET_PATH: Any = _DEP_DICT["path"].__set__
_DEP_SET_SCOPE: Any = _DEP_DICT["scope"].__set__
_DEP_SET_CONCURRENCY: Any = _DEP_DICT["concurrency"].__set__
_DEP_SET_RUNTIME_CACHE: Any = _DEP_DICT["_runtime_cache"].__set__


def _new_dependant_slotted(
    *,
    path_params: list[ModelField],
    query_params: list[ModelField],
    header_params: list[ModelField],
    cookie_params: list[ModelField],
    body_params: list[ModelField],
    dependencies: list[Dependant],
    name: str | None,
    call: Callable[..., Any] | None,
    request_param_name: str | None,
    websocket_param_name: str | None,
    http_connection_param_name: str | None,
    response_param_name: str | None,
    background_tasks_param_name: str | None,
    security_scopes_param_name: str | None,
    own_oauth_scopes: list[str] | None,
    parent_oauth_scopes: list[str] | None,
    use_cache: bool,
    path: str | None,
    scope: Literal["function", "request"] | None,
    concurrency: _DependencyConcurrency | None,
) -> Dependant:
    dep = object.__new__(Dependant)
    _DEP_SET_PATH_PARAMS(dep, path_params)
    _DEP_SET_QUERY_PARAMS(dep, query_params)
    _DEP_SET_HEADER_PARAMS(dep, header_params)
    _DEP_SET_COOKIE_PARAMS(dep, cookie_params)
    _DEP_SET_BODY_PARAMS(dep, body_params)
    _DEP_SET_DEPENDENCIES(dep, dependencies)
    _DEP_SET_NAME(dep, name)
    _DEP_SET_CALL(dep, call)
    _DEP_SET_REQUEST_PARAM_NAME(dep, request_param_name)
    _DEP_SET_WEBSOCKET_PARAM_NAME(dep, websocket_param_name)
    _DEP_SET_HTTP_CONNECTION_PARAM_NAME(dep, http_connection_param_name)
    _DEP_SET_RESPONSE_PARAM_NAME(dep, response_param_name)
    _DEP_SET_BACKGROUND_TASKS_PARAM_NAME(dep, background_tasks_param_name)
    _DEP_SET_SECURITY_SCOPES_PARAM_NAME(dep, security_scopes_param_name)
    _DEP_SET_OWN_OAUTH_SCOPES(dep, own_oauth_scopes)
    _DEP_SET_PARENT_OAUTH_SCOPES(dep, parent_oauth_scopes)
    _DEP_SET_USE_CACHE(dep, use_cache)
    _DEP_SET_PATH(dep, path)
    _DEP_SET_SCOPE(dep, scope)
    _DEP_SET_CONCURRENCY(dep, concurrency)
    _DEP_SET_RUNTIME_CACHE(dep, None)
    return dep


def _is_any_gen_callable_fast(call: Callable[..., Any] | None) -> bool:
    if call is None:
        return False  # pragma: no cover
    if (
        type(call) is types.FunctionType
        and inspect.isgeneratorfunction is _DEFAULT_IS_GENERATOR_FUNCTION
        and inspect.isasyncgenfunction is _DEFAULT_IS_ASYNC_GEN_FUNCTION
        and _is_gen_callable is _DEFAULT_MOD_IS_GEN_CALLABLE
        and _is_async_gen_callable is _DEFAULT_MOD_IS_ASYNC_GEN_CALLABLE
    ):
        if call.__code__.co_flags & _CO_ANY_GENERATOR:
            return True
        d = call.__dict__
        if not d or ("__wrapped__" not in d and "__call__" not in d):
            return False
    return _is_async_gen_callable(call) or _is_gen_callable(call)


def _is_coroutine_callable_uncached(call: Callable[..., Any]) -> bool:
    if (
        type(call) is types.FunctionType
        and iscoroutinefunction is _DEFAULT_IS_COROUTINE_FUNCTION
    ):
        flags = call.__code__.co_flags
        if flags & _CO_COROUTINE:
            return True
        if not (flags & _CO_ITERABLE_COROUTINE):
            d = call.__dict__
            if not d or (
                "__wrapped__" not in d
                and "__call__" not in d
                and "_is_coroutine_marker" not in d
                and "_is_coroutine" not in d
            ):
                return False
    if (
        inspect.isroutine(_impartial(call)) and iscoroutinefunction(_impartial(call))  # ty: ignore[deprecated]
    ):
        return True
    if (
        inspect.isroutine(_unwrapped_call(call))
        and iscoroutinefunction(_unwrapped_call(call))  # ty: ignore[deprecated]
    ):
        return True
    if inspect.isclass(_unwrapped_call(call)):
        return False
    dunder_call = getattr(_impartial(call), "__call__", None)  # noqa: B004
    if dunder_call is None:
        return False  # pragma: no cover
    if (
        iscoroutinefunction(_impartial(dunder_call))  # ty: ignore[deprecated]
        or iscoroutinefunction(_unwrapped_call(dunder_call))  # ty: ignore[deprecated]
    ):
        return True
    dunder_unwrapped_call = getattr(_unwrapped_call(call), "__call__", None)  # noqa: B004
    if dunder_unwrapped_call is None:
        return False  # pragma: no cover
    return iscoroutinefunction(  # ty: ignore[deprecated]
        _impartial(dunder_unwrapped_call)
    ) or iscoroutinefunction(  # ty: ignore[deprecated]
        _unwrapped_call(dunder_unwrapped_call)
    )


_is_coroutine_callable_cached = _WeakCallableClassificationCache(
    _is_coroutine_callable_uncached
)


def _is_coroutine_callable(call: Callable[..., Any] | None) -> bool:
    if call is None:
        return False  # pragma: no cover
    return _is_coroutine_callable_cached(call)


_DEFAULT_MOD_IS_COROUTINE_CALLABLE: Any = _is_coroutine_callable
_DEFAULT_ASYNCCONTEXTMANAGER: Any = asynccontextmanager
_CAN_SKIP_ASYNC_CM_WRAP: bool = (
    type(asynccontextmanager) is types.FunctionType
    and getattr(asynccontextmanager, "__module__", None) == "contextlib"
    and getattr(asynccontextmanager, "__qualname__", None) == "asynccontextmanager"
    and not hasattr(asynccontextmanager, "__wrapped__")
)


def _classify_plain_fn_call_kind(call: types.FunctionType) -> int | None:
    if (
        inspect.isasyncgenfunction is _DEFAULT_IS_ASYNC_GEN_FUNCTION
        and inspect.isgeneratorfunction is _DEFAULT_IS_GENERATOR_FUNCTION
        and iscoroutinefunction is _DEFAULT_IS_COROUTINE_FUNCTION
        and _is_async_gen_callable is _DEFAULT_MOD_IS_ASYNC_GEN_CALLABLE
        and _is_gen_callable is _DEFAULT_MOD_IS_GEN_CALLABLE
        and _is_coroutine_callable is _DEFAULT_MOD_IS_COROUTINE_CALLABLE
    ):
        flags = call.__code__.co_flags
        if flags & _CO_ASYNC_GENERATOR:
            return _CALL_ASYNC_GEN
        d = call.__dict__
        if not d or ("__wrapped__" not in d and "__call__" not in d):
            if flags & _CO_GENERATOR:
                return _CALL_GEN
            if flags & _CO_COROUTINE:
                return _CALL_CORO
            if not (flags & _CO_ITERABLE_COROUTINE) and (
                not d or ("_is_coroutine_marker" not in d and "_is_coroutine" not in d)
            ):
                return _CALL_SYNC
    return None


def _snapshot_descendants(dependant: Dependant) -> _DescendantSnapshot:
    untracked: list[tuple[Dependant, tuple[Dependant, ...] | None, bool | None]] = []
    seen: set[int] = {id(dependant)}
    stack: list[Dependant] = [dependant]
    while stack:
        node = stack.pop()
        deps = node.dependencies
        if type(deps) is _ScopeTrackedList:
            deps._armed = True
            deps_snap: tuple[Dependant, ...] | None = None
        else:
            deps_snap = tuple(deps)
        own_scopes = node.own_oauth_scopes
        if own_scopes is None or node is dependant:
            had_own_scopes: bool | None = None
        elif type(own_scopes) is _ScopeTrackedList:
            own_scopes._armed = True
            had_own_scopes = None
        else:
            had_own_scopes = bool(own_scopes)
        if deps_snap is not None or had_own_scopes is not None:
            untracked.append((node, deps_snap, had_own_scopes))
        for child in deps:
            child_id = id(child)
            if child_id not in seen:
                seen.add(child_id)
                stack.append(child)
    return tuple(untracked)


def _descendants_snapshot_matches(snapshot: _DescendantSnapshot) -> bool:
    for node, deps_snap, had_own_scopes in snapshot:
        if had_own_scopes is not None and bool(node.own_oauth_scopes) != had_own_scopes:
            return False
        if deps_snap is not None:
            deps = node.dependencies
            if len(deps) != len(deps_snap):
                return False
            if deps_snap and any(
                a is not b for a, b in zip(deps, deps_snap, strict=True)
            ):
                return False
    return True


def _get_computed_scope(*, dependant: Dependant) -> str | None:
    if dependant.scope:
        return dependant.scope
    if _is_gen_callable(dependant.call) or _is_async_gen_callable(dependant.call):
        return "request"
    return None


def _get_dependant_runtime_cache(
    *,
    dependant: Dependant,
    uses_scopes_cache: _UsesScopesCache | None = None,
) -> _DependantRuntimeCache:
    call = dependant.call
    cached = dependant._runtime_cache
    if (
        cached is not None
        and cached.call is call
        and cached.scope == dependant.scope
        and cached.security_scopes_param_name == dependant.security_scopes_param_name
        and (
            not dependant.own_oauth_scopes
            if cached.own_oauth_scopes_copy is None
            else dependant.own_oauth_scopes == cached.own_oauth_scopes_copy
        )
        and (
            not dependant.parent_oauth_scopes
            if cached.parent_oauth_scopes_copy is None
            else (
                dependant.parent_oauth_scopes == cached.parent_oauth_scopes_copy
                and (
                    cached.descendants_snapshot is None
                    or (
                        cached.scope_version == _DEPENDANT_SCOPE_VERSION
                        and (
                            not cached.descendants_snapshot
                            or _descendants_snapshot_matches(
                                cached.descendants_snapshot
                            )
                        )
                    )
                )
            )
        )
        and not (cached.has_no_inputs and dependant.dependencies)
        and (
            cached.call_kind != _CALL_ASYNC_GEN
            or cached.async_cm_decorator is asynccontextmanager
        )
        and (
            cached.call_kind != _CALL_GEN or cached.sync_cm_decorator is contextmanager
        )
    ):
        return cached
    cm_factory: Callable[..., Any] | None = None
    async_cm_decorator: Any = None
    sync_cm_decorator: Any = None
    sync_gen_needs_deferred_call = False
    if call is None:
        call_kind = _CALL_SYNC
    else:
        plain_kind = (
            _classify_plain_fn_call_kind(call)
            if type(call) is types.FunctionType
            else None
        )
        if plain_kind is not None:
            call_kind = plain_kind
            if call_kind == _CALL_ASYNC_GEN:
                async_cm_decorator = asynccontextmanager
                if not (
                    _CAN_SKIP_ASYNC_CM_WRAP
                    and async_cm_decorator is _DEFAULT_ASYNCCONTEXTMANAGER
                ):
                    cm_factory = async_cm_decorator(call)
            elif call_kind == _CALL_GEN:
                sync_cm_decorator = contextmanager
                cm_factory = sync_cm_decorator(call)
        elif _is_async_gen_callable(call):
            call_kind = _CALL_ASYNC_GEN
            async_cm_decorator = asynccontextmanager
            if not (
                _CAN_SKIP_ASYNC_CM_WRAP
                and async_cm_decorator is _DEFAULT_ASYNCCONTEXTMANAGER
            ):
                cm_factory = async_cm_decorator(call)
        elif _is_gen_callable(call):
            call_kind = _CALL_GEN
            sync_cm_decorator = contextmanager
            cm_factory = sync_cm_decorator(call)
            sync_gen_needs_deferred_call = not inspect.isgeneratorfunction(
                _impartial(call)
            )
        elif _is_coroutine_callable(call):
            call_kind = _CALL_CORO
        else:
            call_kind = _CALL_SYNC
    oauth_scopes = tuple(_get_oauth_scopes(dependant=dependant))
    self_uses_scopes = bool(
        dependant.own_oauth_scopes
        or dependant.security_scopes_param_name is not None
        or _is_security_scheme(dependant=dependant)
    )
    scopes_for_cache = (
        tuple(sorted(set(oauth_scopes)))
        if (
            self_uses_scopes
            or _uses_scopes(dependant=dependant, cache=uses_scopes_cache)
        )
        else ()
    )
    computed_scope = dependant.scope or ("request" if call_kind >= _CALL_GEN else "")
    has_no_inputs = not (
        dependant.dependencies
        or dependant.path_params
        or dependant.query_params
        or dependant.header_params
        or dependant.cookie_params
        or dependant.body_params
        or dependant.request_param_name
        or dependant.websocket_param_name
        or dependant.http_connection_param_name
        or dependant.response_param_name
        or dependant.background_tasks_param_name
        or dependant.security_scopes_param_name
    )
    own_oauth_scopes_copy = (
        list(dependant.own_oauth_scopes) if dependant.own_oauth_scopes else None
    )
    parent_oauth_scopes_copy = (
        list(dependant.parent_oauth_scopes) if dependant.parent_oauth_scopes else None
    )
    descendants_snapshot = (
        _snapshot_descendants(dependant)
        if parent_oauth_scopes_copy is not None and not self_uses_scopes
        else None
    )
    runtime_cache = _DependantRuntimeCache(
        call=call,
        call_kind=call_kind,
        cm_factory=cm_factory,
        sync_gen_needs_deferred_call=sync_gen_needs_deferred_call,
        oauth_scopes=oauth_scopes,
        cache_key=(call, scopes_for_cache, computed_scope),
        scope=dependant.scope,
        has_no_inputs=has_no_inputs,
        own_oauth_scopes_copy=own_oauth_scopes_copy,
        parent_oauth_scopes_copy=parent_oauth_scopes_copy,
        security_scopes_param_name=dependant.security_scopes_param_name,
        descendants_snapshot=descendants_snapshot,
        scope_version=_DEPENDANT_SCOPE_VERSION,
        async_cm_decorator=async_cm_decorator,
        sync_cm_decorator=sync_cm_decorator,
    )
    object.__setattr__(dependant, "_runtime_cache", runtime_cache)
    return runtime_cache
