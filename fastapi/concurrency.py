import asyncio
import threading
import types
import weakref
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from contextlib import asynccontextmanager as asynccontextmanager
from types import TracebackType
from typing import Any, TypeVar, cast
from weakref import WeakKeyDictionary

import anyio.to_thread
from anyio import CancelScope, CapacityLimiter, Semaphore
from anyio.lowlevel import RunVar, checkpoint_if_cancelled
from starlette.concurrency import iterate_in_threadpool as iterate_in_threadpool  # noqa
from starlette.concurrency import run_in_threadpool as run_in_threadpool  # noqa
from starlette.concurrency import (  # noqa
    run_until_first_complete as run_until_first_complete,
)

_T = TypeVar("_T")

_DEFAULT_CHECKPOINT_IF_CANCELLED = checkpoint_if_cancelled
_DEFAULT_ANYIO_CANCEL_SCOPE = CancelScope
_DEFAULT_ANYIO_CANCEL_SCOPE_NEW: Any = CancelScope.__new__
_DEFAULT_ASYNCIO_CURRENT_TASK = asyncio.current_task
_CAN_FAST_ASYNCIO_CHECKPOINT = False
_CAN_FAST_ASYNCIO_CANCEL_SCOPE = False
_HAS_SNIFFIO = False
_ANYIO_LOWLEVEL_DICT: dict[str, Any] = {}
_ANYIO_TASKS_DICT: dict[str, Any] = {}
_ANYIO_EVENTLOOP_DICT: dict[str, Any] = {}
_ANYIO_ASYNCIO_MODULE_DICT: dict[str, Any] = {}
_SNIFFIO_MODULE_DICT: dict[str, Any] = {}
_ANYIO_LOADED_BACKENDS: dict[str, Any] = {}
_ANYIO_ASYNCIO_BACKEND: Any = None
_ANYIO_ASYNCIO_BACKEND_DICT: Mapping[str, Any] = {}
_ANYIO_ASYNCIO_TASK_STATES: Any = None
_ANYIO_ASYNCIO_TASK_STATES_DATA: dict[Any, Any] = {}
_ANYIO_ASYNCIO_CANCEL_SCOPE: type[Any] = object
_DEFAULT_ANYIO_GET_ASYNC_BACKEND: Any = None
_DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY: Any = None
_DEFAULT_EVENTLOOP_SNIFFIO: Any = None
_DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY: Any = None
_DEFAULT_ASYNCIO_CHECKPOINT_IF_CANCELLED_ATTR: Any = None
_DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR: Any = None
_SNIFFIO_THREAD_LOCAL: Any = None
_SNIFFIO_CVAR: Any = None

try:
    import anyio._backends._asyncio as _anyio_asyncio_mod
    import anyio._core._eventloop as _anyio_eventloop_mod
    import anyio._core._tasks as _anyio_tasks_mod
    import anyio.lowlevel as _anyio_lowlevel_mod

    _probe_ev_sniffio: Any = _anyio_eventloop_mod.__dict__.get("sniffio")
    _probe_sniffio_mod: Any = None
    _probe_sniffio_current_lib: Any = None
    if _probe_ev_sniffio is not None:
        import sniffio as _sniffio_mod

        _probe_sniffio_mod = _sniffio_mod
        _probe_sniffio_current_lib = _sniffio_mod.__dict__.get("current_async_library")
        del _sniffio_mod

    _probe_task_states = _anyio_asyncio_mod._task_states
    _probe_task_states_data: Any = getattr(_probe_task_states, "data", None)
    _probe_backend = _anyio_asyncio_mod.AsyncIOBackend
    _probe_backend_cp_attr: Any = _probe_backend.__dict__.get("checkpoint_if_cancelled")
    _probe_backend_cp_func: Any = (
        _probe_backend_cp_attr.__func__
        if isinstance(_probe_backend_cp_attr, classmethod)
        else None
    )
    _probe_backend_cs_attr: Any = _probe_backend.__dict__.get("create_cancel_scope")
    _probe_backend_cs_func: Any = (
        _probe_backend_cs_attr.__func__
        if isinstance(_probe_backend_cs_attr, classmethod)
        else None
    )
    _probe_get_backend: Any = _anyio_lowlevel_mod.__dict__.get("get_async_backend")
    _probe_tasks_get_backend: Any = _anyio_tasks_mod.__dict__.get("get_async_backend")
    _probe_ev_current_lib: Any = _anyio_eventloop_mod.__dict__.get(
        "current_async_library"
    )
    _probe_cancel_scope = _anyio_asyncio_mod.CancelScope
    _probe_task_state = _anyio_asyncio_mod.TaskState
    _probe_cs_instance = _probe_cancel_scope()
    _sniffio_ok = (
        _probe_ev_sniffio is None
        and type(_probe_ev_current_lib) is types.FunctionType
        and _probe_ev_current_lib.__module__ == "anyio._core._eventloop"
        and _probe_ev_current_lib.__qualname__ == "current_async_library"
        and not hasattr(_probe_ev_current_lib, "__wrapped__")
    ) or (
        _probe_sniffio_mod is not None
        and _probe_ev_sniffio is _probe_sniffio_mod
        and type(_probe_ev_current_lib) is types.FunctionType
        and _probe_ev_current_lib.__module__
        in ("anyio._core._eventloop", "sniffio", "sniffio._impl")
        and _probe_ev_current_lib.__qualname__ == "current_async_library"
        and not hasattr(_probe_ev_current_lib, "__wrapped__")
        and isinstance(_probe_sniffio_current_lib, types.FunctionType)
        and _probe_sniffio_current_lib.__module__.startswith("sniffio")
        and _probe_sniffio_current_lib.__qualname__ == "current_async_library"
        and not hasattr(_probe_sniffio_current_lib, "__wrapped__")
        and hasattr(_probe_sniffio_mod, "thread_local")
        and hasattr(type(_probe_sniffio_mod.thread_local), "name")
        and hasattr(_probe_sniffio_mod, "current_async_library_cvar")
    )
    if (
        _sniffio_ok
        and isinstance(_probe_task_states, weakref.WeakKeyDictionary)
        and type(_probe_task_states_data) is dict
        and type(_DEFAULT_CHECKPOINT_IF_CANCELLED) is types.FunctionType
        and _DEFAULT_CHECKPOINT_IF_CANCELLED.__module__ == "anyio.lowlevel"
        and _DEFAULT_CHECKPOINT_IF_CANCELLED.__qualname__ == "checkpoint_if_cancelled"
        and not hasattr(_DEFAULT_CHECKPOINT_IF_CANCELLED, "__wrapped__")
        and type(_probe_get_backend) is types.FunctionType
        and _probe_get_backend.__module__ == "anyio._core._eventloop"
        and _probe_get_backend.__qualname__ == "get_async_backend"
        and not hasattr(_probe_get_backend, "__wrapped__")
        and type(_probe_backend_cp_func) is types.FunctionType
        and _probe_backend_cp_func.__module__ == "anyio._backends._asyncio"
        and _probe_backend_cp_func.__qualname__
        == "AsyncIOBackend.checkpoint_if_cancelled"
        and not hasattr(_probe_backend_cp_func, "__wrapped__")
        and _anyio_asyncio_mod.__dict__.get("backend_class") is _probe_backend
        and _anyio_asyncio_mod.__dict__.get("CancelScope") is _probe_cancel_scope
        and "cancel_scope" in getattr(_probe_task_state, "__slots__", ())
        and isinstance(_probe_cancel_scope.__dict__.get("cancel_called"), property)
        and isinstance(_probe_cancel_scope.__dict__.get("shield"), property)
        and hasattr(_probe_cs_instance, "_cancel_called")
        and hasattr(_probe_cs_instance, "_shield")
        and hasattr(_probe_cs_instance, "_parent_scope")
        and isinstance(_anyio_eventloop_mod.loaded_backends, dict)
    ):
        _ANYIO_LOWLEVEL_DICT = _anyio_lowlevel_mod.__dict__
        _ANYIO_TASKS_DICT = _anyio_tasks_mod.__dict__
        _ANYIO_EVENTLOOP_DICT = _anyio_eventloop_mod.__dict__
        _ANYIO_ASYNCIO_MODULE_DICT = _anyio_asyncio_mod.__dict__
        _ANYIO_LOADED_BACKENDS = _anyio_eventloop_mod.loaded_backends
        _ANYIO_ASYNCIO_BACKEND = _probe_backend
        _ANYIO_ASYNCIO_BACKEND_DICT = _probe_backend.__dict__
        _ANYIO_ASYNCIO_TASK_STATES = _probe_task_states
        _ANYIO_ASYNCIO_TASK_STATES_DATA = _probe_task_states_data
        _ANYIO_ASYNCIO_CANCEL_SCOPE = _probe_cancel_scope
        _DEFAULT_ANYIO_GET_ASYNC_BACKEND = _probe_get_backend
        _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY = _probe_ev_current_lib
        _DEFAULT_EVENTLOOP_SNIFFIO = _probe_ev_sniffio
        _DEFAULT_ASYNCIO_CHECKPOINT_IF_CANCELLED_ATTR = _probe_backend_cp_attr
        if _probe_sniffio_mod is not None:
            _HAS_SNIFFIO = True
            _SNIFFIO_MODULE_DICT = _probe_sniffio_mod.__dict__
            _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY = _probe_sniffio_current_lib
            _SNIFFIO_THREAD_LOCAL = _probe_sniffio_mod.thread_local
            _SNIFFIO_CVAR = _probe_sniffio_mod.current_async_library_cvar
        _CAN_FAST_ASYNCIO_CHECKPOINT = True
        if (
            _probe_tasks_get_backend is _probe_get_backend
            and type(_DEFAULT_ANYIO_CANCEL_SCOPE_NEW) is types.FunctionType
            and _DEFAULT_ANYIO_CANCEL_SCOPE_NEW.__module__ == "anyio._core._tasks"
            and _DEFAULT_ANYIO_CANCEL_SCOPE_NEW.__qualname__ == "CancelScope.__new__"
            and not hasattr(_DEFAULT_ANYIO_CANCEL_SCOPE_NEW, "__wrapped__")
            and type(_probe_backend_cs_func) is types.FunctionType
            and _probe_backend_cs_func.__module__ == "anyio._backends._asyncio"
            and _probe_backend_cs_func.__qualname__
            == "AsyncIOBackend.create_cancel_scope"
            and not hasattr(_probe_backend_cs_func, "__wrapped__")
        ):
            _DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR = _probe_backend_cs_attr
            _CAN_FAST_ASYNCIO_CANCEL_SCOPE = True
    del (
        _anyio_asyncio_mod,
        _anyio_eventloop_mod,
        _anyio_tasks_mod,
        _anyio_lowlevel_mod,
        _probe_ev_sniffio,
        _probe_sniffio_mod,
        _probe_sniffio_current_lib,
        _probe_task_states,
        _probe_task_states_data,
        _probe_backend,
        _probe_backend_cp_attr,
        _probe_backend_cp_func,
        _probe_backend_cs_attr,
        _probe_backend_cs_func,
        _probe_get_backend,
        _probe_tasks_get_backend,
        _probe_ev_current_lib,
        _probe_cancel_scope,
        _probe_task_state,
        _probe_cs_instance,
        _sniffio_ok,
    )
except Exception:  # pragma: no cover
    _CAN_FAST_ASYNCIO_CHECKPOINT = False
    _CAN_FAST_ASYNCIO_CANCEL_SCOPE = False


def _create_cancel_scope_fast() -> CancelScope:
    if _CAN_FAST_ASYNCIO_CANCEL_SCOPE and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE:
        try:
            if (
                _DEFAULT_ANYIO_CANCEL_SCOPE.__new__ is _DEFAULT_ANYIO_CANCEL_SCOPE_NEW
                and _ANYIO_TASKS_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
                and _ANYIO_LOADED_BACKENDS.get("asyncio")
                in (None, _ANYIO_ASYNCIO_BACKEND)
                and _ANYIO_ASYNCIO_MODULE_DICT["backend_class"]
                is _ANYIO_ASYNCIO_BACKEND
                and _ANYIO_ASYNCIO_MODULE_DICT["CancelScope"]
                is _ANYIO_ASYNCIO_CANCEL_SCOPE
                and _ANYIO_ASYNCIO_BACKEND_DICT["create_cancel_scope"]
                is _DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR
                and (
                    not _HAS_SNIFFIO
                    or (
                        _SNIFFIO_MODULE_DICT["current_async_library"]
                        is _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY
                        and _SNIFFIO_THREAD_LOCAL.name in (None, "asyncio")
                        and _SNIFFIO_CVAR.get() in (None, "asyncio")
                    )
                )
            ):
                if _DEFAULT_ASYNCIO_CURRENT_TASK() is not None:
                    return cast(CancelScope, _ANYIO_ASYNCIO_CANCEL_SCOPE())
        except (KeyError, RuntimeError):
            pass
    return CancelScope()


def _asyncio_checkpoint_is_noop(
    caller_checkpoint_fn: Any,
    cached_task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None = None,
) -> tuple[bool, weakref.ReferenceType[asyncio.Task[Any]] | None]:
    if (
        _CAN_FAST_ASYNCIO_CHECKPOINT
        and caller_checkpoint_fn is _DEFAULT_CHECKPOINT_IF_CANCELLED
    ):
        try:
            if (
                _ANYIO_LOWLEVEL_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
                and _ANYIO_LOADED_BACKENDS.get("asyncio")
                in (None, _ANYIO_ASYNCIO_BACKEND)
                and _ANYIO_ASYNCIO_MODULE_DICT["backend_class"]
                is _ANYIO_ASYNCIO_BACKEND
                and _ANYIO_ASYNCIO_BACKEND_DICT["checkpoint_if_cancelled"]
                is _DEFAULT_ASYNCIO_CHECKPOINT_IF_CANCELLED_ATTR
                and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                is _ANYIO_ASYNCIO_TASK_STATES
                and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and (
                    not _HAS_SNIFFIO
                    or (
                        _SNIFFIO_MODULE_DICT["current_async_library"]
                        is _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY
                        and _SNIFFIO_THREAD_LOCAL.name in (None, "asyncio")
                        and _SNIFFIO_CVAR.get() in (None, "asyncio")
                    )
                )
            ):
                task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                if task is not None:
                    task_ref = cached_task_ref
                    if task_ref is None or task_ref() is not task:
                        task_ref = weakref.ref(task)
                    state = _ANYIO_ASYNCIO_TASK_STATES_DATA.get(task_ref)
                    if state is None:
                        return True, task_ref
                    cancel_scope = state.cancel_scope
                    while cancel_scope is not None:
                        if type(cancel_scope) is not _ANYIO_ASYNCIO_CANCEL_SCOPE:
                            return False, task_ref
                        if cancel_scope._cancel_called:
                            return False, task_ref
                        if cancel_scope._shield:
                            return True, task_ref
                        cancel_scope = cancel_scope._parent_scope
                    return True, task_ref
        except (KeyError, RuntimeError):
            pass
    return False, cached_task_ref


# Weak keys release semaphore bookkeeping when its declaration is collected.
_dependency_semaphores: RunVar[
    WeakKeyDictionary["_DependencyConcurrency", Semaphore]
] = RunVar("fastapi_dependency_semaphores")


async def _exit_contextmanager_in_threadpool(
    cm: AbstractContextManager[Any],
    exc_type: type[BaseException] | None,
    exc_value: BaseException | None,
    traceback: TracebackType | None,
) -> bool:
    # blocking __exit__ from running waiting on a free thread
    # can create race conditions/deadlocks if the context manager itself
    # has its own internal pool (e.g. a database connection pool)
    # to avoid this we let __exit__ run without a capacity limit
    # since we're creating a new limiter for each call, any non-zero limit
    # works (1 is arbitrary)
    exit_limiter = CapacityLimiter(1)
    suppressed = False
    with CancelScope(shield=True):
        suppressed = bool(
            await anyio.to_thread.run_sync(
                cm.__exit__,
                exc_type,
                exc_value,
                traceback,
                limiter=exit_limiter,
            )
        )
    return suppressed


class _ThreadpoolContextManager(AbstractAsyncContextManager[_T]):
    __slots__ = ("_cm",)

    def __init__(self, cm: AbstractContextManager[_T]) -> None:
        self._cm = cm

    async def __aenter__(self) -> _T:
        # Both AnyIO cancellation (which waits for a running worker before
        # raising) and raw asyncio.Task.cancel() (which cancels the awaited
        # future while the worker is still inside __enter__) can prevent
        # AsyncExitStack from registering __aexit__. Coordinate ownership via
        # a lock so __exit__ runs exactly once whenever __enter__ succeeds.
        lock = threading.Lock()
        entered = False
        abandoned_exc: BaseException | None = None

        def _enter() -> _T:
            nonlocal entered
            with lock:
                if abandoned_exc is not None:
                    return cast(_T, None)
            value = self._cm.__enter__()
            with lock:
                if abandoned_exc is not None:
                    exc = abandoned_exc
                else:
                    entered = True
                    return value
            self._cm.__exit__(type(exc), exc, exc.__traceback__)
            return value

        try:
            value = await run_in_threadpool(_enter)
            await checkpoint_if_cancelled()
            return value
        except BaseException as exc:
            with lock:
                if entered:
                    should_exit = True
                else:
                    abandoned_exc = exc
                    should_exit = False
            if should_exit:
                await _exit_contextmanager_in_threadpool(
                    self._cm, type(exc), exc, exc.__traceback__
                )
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        return await _exit_contextmanager_in_threadpool(
            self._cm, exc_type, exc_value, traceback
        )


def contextmanager_in_threadpool(
    cm: AbstractContextManager[_T],
) -> AbstractAsyncContextManager[_T]:
    return _ThreadpoolContextManager(cm)


class _DeferredThreadpoolContextManager(AbstractAsyncContextManager[_T]):
    __slots__ = ("_cm_factory", "_kwargs", "_cm")

    def __init__(
        self,
        cm_factory: Callable[..., AbstractContextManager[_T]],
        kwargs: dict[str, Any],
    ) -> None:
        self._cm_factory = cm_factory
        self._kwargs = kwargs
        self._cm: AbstractContextManager[_T] | None = None

    async def __aenter__(self) -> _T:
        lock = threading.Lock()
        entered = False
        abandoned_exc: BaseException | None = None

        def _enter() -> _T:
            nonlocal entered
            with lock:
                if abandoned_exc is not None:
                    return cast(_T, None)
            cm = self._cm_factory(**self._kwargs)
            self._cm = cm
            value = cm.__enter__()
            with lock:
                if abandoned_exc is not None:
                    exc = abandoned_exc
                else:
                    entered = True
                    return value
            cm.__exit__(type(exc), exc, exc.__traceback__)
            return value

        try:
            value = await run_in_threadpool(_enter)
            await checkpoint_if_cancelled()
            return value
        except BaseException as exc:
            with lock:
                if entered:
                    should_exit = True
                    cm = self._cm
                else:
                    abandoned_exc = exc
                    should_exit = False
                    cm = None
            if should_exit and cm is not None:
                await _exit_contextmanager_in_threadpool(
                    cm, type(exc), exc, exc.__traceback__
                )
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        assert self._cm is not None
        return await _exit_contextmanager_in_threadpool(
            self._cm, exc_type, exc_value, traceback
        )


def _deferred_contextmanager_in_threadpool(
    cm_factory: Callable[..., AbstractContextManager[_T]],
    kwargs: dict[str, Any],
) -> AbstractAsyncContextManager[_T]:
    return _DeferredThreadpoolContextManager(cm_factory, kwargs)


class _ShieldedExitAsyncContextManager(AbstractAsyncContextManager[_T]):
    __slots__ = ("_cm", "_cleanup_scope", "_was_shielded")

    def __init__(
        self,
        cm: AbstractAsyncContextManager[_T],
        cleanup_scope: CancelScope,
    ) -> None:
        self._cm = cm
        self._cleanup_scope = cleanup_scope
        self._was_shielded = False

    async def __aenter__(self) -> _T:
        # The shared scope was entered before the dependency, so exiting a scope
        # opened by the dependency still follows LIFO order.
        self._was_shielded = self._cleanup_scope.shield
        try:
            return await self._cm.__aenter__()
        except BaseException:
            self._cleanup_scope.shield = self._was_shielded
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        self._cleanup_scope.shield = True
        try:
            suppressed = await self._cm.__aexit__(exc_type, exc_value, traceback)
        finally:
            self._cleanup_scope.shield = self._was_shielded
        if exc_type is None or suppressed:
            # A task group can suppress cancellation while its parent is shielded.
            await checkpoint_if_cancelled()
        return suppressed


def _asynccontextmanager_with_shielded_exit(
    cm: AbstractAsyncContextManager[_T], cleanup_scope: CancelScope
) -> AbstractAsyncContextManager[_T]:
    return _ShieldedExitAsyncContextManager(cm, cleanup_scope)


class _AsyncCleanupScopeEntry:
    __slots__ = ("_cleanup_scopes", "_request_stack", "scope")

    def __init__(
        self,
        cleanup_scopes: dict[Any, CancelScope],
        request_stack: Any,
    ) -> None:
        self._cleanup_scopes = cleanup_scopes
        self._request_stack = request_stack
        self.scope = _create_cancel_scope_fast()

    def __enter__(self) -> CancelScope:
        scope = self.scope.__enter__()
        self._cleanup_scopes[self._request_stack] = scope
        return scope

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        self._cleanup_scopes.pop(self._request_stack, None)
        return self.scope.__exit__(exc_type, exc_value, traceback)


class _DirectAsyncGenCM(AbstractAsyncContextManager[_T]):
    __slots__ = ("_agen", "_cleanup_scope", "_was_shielded")

    def __init__(
        self,
        agen: AsyncGenerator[_T, None],
        cleanup_scope: CancelScope,
    ) -> None:
        self._agen = agen
        self._cleanup_scope = cleanup_scope
        self._was_shielded = False

    async def __aenter__(self) -> _T:
        self._was_shielded = self._cleanup_scope.shield
        try:
            return await anext(self._agen)
        except StopAsyncIteration:
            self._cleanup_scope.shield = self._was_shielded
            raise RuntimeError("generator didn't yield") from None
        except BaseException:
            self._cleanup_scope.shield = self._was_shielded
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        self._cleanup_scope.shield = True
        suppressed = False
        try:
            if exc_type is None:
                try:
                    await anext(self._agen)
                except StopAsyncIteration:
                    pass
                else:
                    try:
                        raise RuntimeError("generator didn't stop")
                    finally:
                        await self._agen.aclose()
            else:
                if exc_value is None:
                    exc_value = exc_type()
                try:
                    await self._agen.athrow(exc_value)
                except StopAsyncIteration as exc:
                    suppressed = exc is not exc_value
                except RuntimeError as exc:
                    if exc is exc_value:
                        exc.__traceback__ = traceback
                        return False
                    if (
                        isinstance(exc_value, (StopIteration, StopAsyncIteration))
                        and exc.__cause__ is exc_value
                    ):
                        exc_value.__traceback__ = traceback
                        return False
                    raise
                except BaseException as exc:
                    if exc is not exc_value:
                        raise
                    exc.__traceback__ = traceback
                    return False
                else:
                    try:
                        raise RuntimeError("generator didn't stop after athrow()")
                    finally:
                        await self._agen.aclose()
        finally:
            self._cleanup_scope.shield = self._was_shielded
        if exc_type is None or suppressed:
            is_noop, _ = _asyncio_checkpoint_is_noop(checkpoint_if_cancelled)
            if not is_noop:
                await checkpoint_if_cancelled()
        return suppressed


class _DependencyConcurrency:
    def __init__(self, max_concurrency: int) -> None:
        self.max_concurrency = max_concurrency

    def get_semaphore(self) -> Semaphore:
        semaphores = _dependency_semaphores.get(None)
        if semaphores is None:
            semaphores = WeakKeyDictionary()
            _dependency_semaphores.set(semaphores)

        semaphore = semaphores.get(self)
        if semaphore is None:
            semaphore = semaphores[self] = Semaphore(self.max_concurrency)
        return semaphore


class _ConcurrencyLimitAsyncContextManager(AbstractAsyncContextManager[_T]):
    __slots__ = ("_cm", "_semaphore")

    def __init__(
        self,
        cm: AbstractAsyncContextManager[_T],
        semaphore: Semaphore,
    ) -> None:
        self._cm = cm
        self._semaphore = semaphore

    async def __aenter__(self) -> _T:
        await self._semaphore.__aenter__()
        try:
            return await self._cm.__aenter__()
        except BaseException as exc:
            await self._semaphore.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        # The wrapped generator handles cancellation-safe cleanup. Do not open
        # a cancel scope here: the dependency may own scopes that must exit first.
        try:
            return await self._cm.__aexit__(exc_type, exc_value, traceback)
        finally:
            await self._semaphore.__aexit__(exc_type, exc_value, traceback)


def _contextmanager_with_concurrency_limit(
    cm: AbstractAsyncContextManager[_T], semaphore: Semaphore
) -> AbstractAsyncContextManager[_T]:
    return _ConcurrencyLimitAsyncContextManager(cm, semaphore)
