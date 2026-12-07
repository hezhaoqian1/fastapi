import asyncio
import math
import sys
import threading
import types
import weakref
from collections import deque
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
)
from contextlib import AsyncExitStack as AsyncExitStack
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
_CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE = False
_CAN_FAST_TASK_STATE_NEW = False
_CAN_FAST_TASK_STATES_DIRECT_SET = False
_HAS_SNIFFIO = False
_MATH_INF = math.inf
_CS_INITIAL_PENDING_UNCANCELLATIONS: int | None = (
    0 if sys.version_info >= (3, 11) else None
)
_GET_CURRENT_EXCEPTION: Callable[[], BaseException | None] = (
    sys.exception
    if sys.version_info >= (3, 11)
    else (lambda: sys.exc_info()[1])  # pragma: no cover
)
_EXPECTED_ASYNCIO_CS_SLOTS: frozenset[str] = frozenset(
    {
        "_active",
        "_cancel_called",
        "_cancel_handle",
        "_cancel_reason",
        "_cancelled_caught",
        "_child_scopes",
        "_deadline",
        "_host_task",
        "_parent_scope",
        "_pending_uncancellations",
        "_shield",
        "_tasks",
        "_timeout_handle",
    }
)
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
_ANYIO_ASYNCIO_TASK_STATES_REMOVE: Any = None
_DEFAULT_WKD_SETITEM: Any = weakref.WeakKeyDictionary.__setitem__
_ANYIO_ASYNCIO_TASK_STATE: type[Any] = object
_ANYIO_ASYNCIO_CANCEL_SCOPE: type[Any] = object
_DEFAULT_ANYIO_GET_ASYNC_BACKEND: Any = None
_DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY: Any = None
_DEFAULT_EVENTLOOP_SNIFFIO: Any = None
_DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY: Any = None
_DEFAULT_ASYNCIO_CHECKPOINT_IF_CANCELLED_ATTR: Any = None
_DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR: Any = None
_DEFAULT_ASYNCIO_CS_NEW: Any = None
_DEFAULT_ASYNCIO_CS_INIT: Any = None
_DEFAULT_ASYNCIO_CS_ENTER: Any = None
_DEFAULT_ASYNCIO_CS_EXIT: Any = None
_DEFAULT_ASYNCIO_CS_SHIELD: Any = None
_DEFAULT_ASYNCIO_CS_CANCEL_CALLED: Any = None
_DEFAULT_ASYNCIO_TASK_STATE_INIT: Any = None
_SNIFFIO_THREAD_LOCAL: Any = None
_SNIFFIO_CVAR: Any = None

_DEFAULT_ASYNC_EXIT_STACK = AsyncExitStack
_DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT: Any = AsyncExitStack.enter_async_context
_DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT: Any = AsyncExitStack.enter_context
_DEFAULT_ASYNC_EXIT_STACK_AEXIT: Any = AsyncExitStack.__aexit__
_CAN_FAST_ASYNC_GEN_BATCH: bool = (
    AsyncExitStack.__module__ == "contextlib"
    and type(_DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT) is types.FunctionType
    and _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT.__module__ == "contextlib"
    and _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT.__qualname__
    == "AsyncExitStack.enter_async_context"
    and not hasattr(_DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT, "__wrapped__")
    and type(_DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT) is types.FunctionType
    and _DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT.__module__ == "contextlib"
    and _DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT.__qualname__
    == "_BaseExitStack.enter_context"
    and not hasattr(_DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT, "__wrapped__")
    and type(_DEFAULT_ASYNC_EXIT_STACK_AEXIT) is types.FunctionType
    and _DEFAULT_ASYNC_EXIT_STACK_AEXIT.__module__ == "contextlib"
    and _DEFAULT_ASYNC_EXIT_STACK_AEXIT.__qualname__ == "AsyncExitStack.__aexit__"
    and not hasattr(_DEFAULT_ASYNC_EXIT_STACK_AEXIT, "__wrapped__")
    and isinstance(AsyncExitStack().__dict__.get("_exit_callbacks"), deque)
)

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
            _probe_cs_new = _probe_cancel_scope.__dict__.get("__new__")
            _probe_cs_init = _probe_cancel_scope.__dict__.get("__init__")
            _probe_cs_enter = _probe_cancel_scope.__dict__.get("__enter__")
            _probe_cs_exit = _probe_cancel_scope.__dict__.get("__exit__")
            _probe_cs_shield = _probe_cancel_scope.__dict__.get("shield")
            _probe_cs_cancel_called = _probe_cancel_scope.__dict__.get("cancel_called")
            _probe_ts_init = _probe_task_state.__dict__.get("__init__")
            if (
                _anyio_asyncio_mod.__dict__.get("TaskState") is _probe_task_state
                and _anyio_asyncio_mod.__dict__.get("_task_states")
                is _probe_task_states
                and _anyio_asyncio_mod.__dict__.get("current_task")
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and frozenset(getattr(_probe_cancel_scope, "__slots__", ()))
                == _EXPECTED_ASYNCIO_CS_SLOTS
                and _probe_cs_new is not None
                and type(_probe_cs_init) is types.FunctionType
                and _probe_cs_init.__module__ == "anyio._backends._asyncio"
                and _probe_cs_init.__qualname__ == "CancelScope.__init__"
                and not hasattr(_probe_cs_init, "__wrapped__")
                and type(_probe_cs_enter) is types.FunctionType
                and _probe_cs_enter.__module__ == "anyio._backends._asyncio"
                and _probe_cs_enter.__qualname__ == "CancelScope.__enter__"
                and not hasattr(_probe_cs_enter, "__wrapped__")
                and type(_probe_cs_exit) is types.FunctionType
                and _probe_cs_exit.__module__ == "anyio._backends._asyncio"
                and _probe_cs_exit.__qualname__ == "CancelScope.__exit__"
                and not hasattr(_probe_cs_exit, "__wrapped__")
                and isinstance(_probe_cs_shield, property)
                and type(_probe_cs_shield.fget) is types.FunctionType
                and _probe_cs_shield.fget.__module__ == "anyio._backends._asyncio"
                and not hasattr(_probe_cs_shield.fget, "__wrapped__")
                and type(_probe_cs_shield.fset) is types.FunctionType
                and _probe_cs_shield.fset.__module__ == "anyio._backends._asyncio"
                and not hasattr(_probe_cs_shield.fset, "__wrapped__")
                and isinstance(_probe_cs_cancel_called, property)
                and isinstance(_probe_ts_init, types.FunctionType)
                and _probe_ts_init.__module__ == "anyio._backends._asyncio"
                and _probe_ts_init.__qualname__ == "TaskState.__init__"
                and not hasattr(_probe_ts_init, "__wrapped__")
                and _probe_cs_instance._deadline == _MATH_INF
                and _probe_cs_instance._shield is False
                and _probe_cs_instance._active is False
                and _probe_cs_instance._cancel_called is False
                and _probe_cs_instance._pending_uncancellations
                == _CS_INITIAL_PENDING_UNCANCELLATIONS
                and type(_probe_cs_instance._tasks) is set
                and type(_probe_cs_instance._child_scopes) is set
            ):
                _ANYIO_ASYNCIO_TASK_STATE = _probe_task_state
                _DEFAULT_ASYNCIO_CS_NEW = _probe_cancel_scope.__new__
                _DEFAULT_ASYNCIO_CS_INIT = _probe_cs_init
                _DEFAULT_ASYNCIO_CS_ENTER = _probe_cs_enter
                _DEFAULT_ASYNCIO_CS_EXIT = _probe_cs_exit
                _DEFAULT_ASYNCIO_CS_SHIELD = _probe_cs_shield
                _DEFAULT_ASYNCIO_CS_CANCEL_CALLED = _probe_cs_cancel_called
                _DEFAULT_ASYNCIO_TASK_STATE_INIT = _probe_ts_init
                _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE = True
                _probe_ts_slots = frozenset(getattr(_probe_task_state, "__slots__", ()))
                _probe_ts_sample = _probe_task_state(None, _probe_cs_instance)
                _CAN_FAST_TASK_STATE_NEW = (
                    _probe_task_state.__bases__ == (object,)
                    and _probe_task_state.__new__ is object.__new__
                    and {"parent_id", "cancel_scope"} <= _probe_ts_slots
                    and _probe_ts_slots
                    <= frozenset(("parent_id", "cancel_scope", "__weakref__"))
                    and _probe_ts_sample.parent_id is None
                    and _probe_ts_sample.cancel_scope is _probe_cs_instance
                )
                del _probe_ts_slots, _probe_ts_sample
                _probe_wkd_remove = getattr(_probe_task_states, "_remove", None)
                if (
                    type(_probe_task_states) is weakref.WeakKeyDictionary
                    and "__setitem__" not in _probe_task_states.__dict__
                    and callable(_probe_wkd_remove)
                    and isinstance(_DEFAULT_WKD_SETITEM, types.FunctionType)
                    and _DEFAULT_WKD_SETITEM.__module__ == "weakref"
                    and _DEFAULT_WKD_SETITEM.__qualname__
                    == "WeakKeyDictionary.__setitem__"
                    and not hasattr(_DEFAULT_WKD_SETITEM, "__wrapped__")
                ):
                    _ANYIO_ASYNCIO_TASK_STATES_REMOVE = _probe_wkd_remove
                    _CAN_FAST_TASK_STATES_DIRECT_SET = True
                del _probe_wkd_remove
            del (
                _probe_cs_new,
                _probe_cs_init,
                _probe_cs_enter,
                _probe_cs_exit,
                _probe_cs_shield,
                _probe_cs_cancel_called,
                _probe_ts_init,
            )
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
    _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE = False
    _CAN_FAST_TASK_STATE_NEW = False
    _CAN_FAST_TASK_STATES_DIRECT_SET = False


def _create_cancel_scope_fast() -> CancelScope:
    if _CAN_FAST_ASYNCIO_CANCEL_SCOPE and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE:
        try:
            lb = _ANYIO_LOADED_BACKENDS.get("asyncio")
            if (
                _DEFAULT_ANYIO_CANCEL_SCOPE.__new__ is _DEFAULT_ANYIO_CANCEL_SCOPE_NEW
                and _ANYIO_TASKS_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
                and (lb is _ANYIO_ASYNCIO_BACKEND or lb is None)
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
                        and (
                            (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                            or tl_name == "asyncio"
                        )
                        and (
                            (cvar_val := _SNIFFIO_CVAR.get()) is None
                            or cvar_val == "asyncio"
                        )
                    )
                )
            ):
                if _DEFAULT_ASYNCIO_CURRENT_TASK() is not None:
                    cs_fast: CancelScope = _ANYIO_ASYNCIO_CANCEL_SCOPE()
                    return cs_fast
        except (KeyError, RuntimeError):
            pass
    return CancelScope()


def _create_and_enter_cleanup_scope_fast() -> tuple[
    CancelScope,
    asyncio.Task[Any] | None,
    weakref.ReferenceType[asyncio.Task[Any]] | None,
    Any,
    bool,
]:
    if (
        _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE
        and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE
    ):
        try:
            try:
                lb_ok = _ANYIO_LOADED_BACKENDS["asyncio"] is _ANYIO_ASYNCIO_BACKEND
            except KeyError:
                lb_ok = True
            if (
                lb_ok
                and _DEFAULT_ANYIO_CANCEL_SCOPE.__new__
                is _DEFAULT_ANYIO_CANCEL_SCOPE_NEW
                and _ANYIO_TASKS_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
                and _ANYIO_ASYNCIO_MODULE_DICT["backend_class"]
                is _ANYIO_ASYNCIO_BACKEND
                and _ANYIO_ASYNCIO_MODULE_DICT["CancelScope"]
                is _ANYIO_ASYNCIO_CANCEL_SCOPE
                and _ANYIO_ASYNCIO_MODULE_DICT["TaskState"] is _ANYIO_ASYNCIO_TASK_STATE
                and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                is _ANYIO_ASYNCIO_TASK_STATES
                and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and _ANYIO_ASYNCIO_BACKEND_DICT["create_cancel_scope"]
                is _DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__new__ is _DEFAULT_ASYNCIO_CS_NEW
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__init__ is _DEFAULT_ASYNCIO_CS_INIT
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__enter__ is _DEFAULT_ASYNCIO_CS_ENTER
                and _ANYIO_ASYNCIO_TASK_STATE.__init__
                is _DEFAULT_ASYNCIO_TASK_STATE_INIT
                and (
                    not _HAS_SNIFFIO
                    or (
                        _SNIFFIO_MODULE_DICT["current_async_library"]
                        is _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY
                        and (
                            (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                            or tl_name == "asyncio"
                        )
                        and (
                            (cvar_val := _SNIFFIO_CVAR.get()) is None
                            or cvar_val == "asyncio"
                        )
                    )
                )
            ):
                host_task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                if host_task is not None:
                    task_ref = weakref.ref(host_task)
                    task_state: Any = (
                        _ANYIO_ASYNCIO_TASK_STATES_DATA[task_ref]
                        if task_ref in _ANYIO_ASYNCIO_TASK_STATES_DATA
                        else None
                    )
                    if task_state is None or (
                        task_state.cancel_scope is None
                        or type(task_state.cancel_scope) is _ANYIO_ASYNCIO_CANCEL_SCOPE
                    ):
                        scope: Any = object.__new__(_ANYIO_ASYNCIO_CANCEL_SCOPE)
                        scope._deadline = _MATH_INF
                        scope._shield = False
                        scope._parent_scope = None
                        scope._child_scopes = set()
                        scope._cancel_called = False
                        scope._cancel_reason = None
                        scope._cancelled_caught = False
                        scope._active = True
                        scope._timeout_handle = None
                        scope._cancel_handle = None
                        scope._tasks = {host_task}
                        scope._host_task = host_task
                        scope._pending_uncancellations = (
                            _CS_INITIAL_PENDING_UNCANCELLATIONS
                        )
                        if task_state is None:
                            if (
                                _CAN_FAST_TASK_STATE_NEW
                                and _ANYIO_ASYNCIO_TASK_STATE.__new__ is object.__new__
                            ):
                                task_state = object.__new__(_ANYIO_ASYNCIO_TASK_STATE)
                                task_state.parent_id = None
                                task_state.cancel_scope = scope
                            else:
                                task_state = _ANYIO_ASYNCIO_TASK_STATE(None, scope)
                            if (
                                _CAN_FAST_TASK_STATES_DIRECT_SET
                                and weakref.WeakKeyDictionary.__setitem__
                                is _DEFAULT_WKD_SETITEM
                                and "__setitem__"
                                not in _ANYIO_ASYNCIO_TASK_STATES.__dict__
                                and _ANYIO_ASYNCIO_TASK_STATES.data
                                is _ANYIO_ASYNCIO_TASK_STATES_DATA
                                and _ANYIO_ASYNCIO_TASK_STATES._remove
                                is _ANYIO_ASYNCIO_TASK_STATES_REMOVE
                            ):
                                _ANYIO_ASYNCIO_TASK_STATES_DATA[
                                    weakref.ref(
                                        host_task, _ANYIO_ASYNCIO_TASK_STATES_REMOVE
                                    )
                                ] = task_state
                            else:
                                _ANYIO_ASYNCIO_TASK_STATES[host_task] = task_state
                        else:
                            parent = task_state.cancel_scope
                            scope._parent_scope = parent
                            task_state.cancel_scope = scope
                            if parent is not None:
                                parent._child_scopes.add(scope)
                                parent._tasks.discard(host_task)
                        cs_entered: CancelScope = scope
                        return (
                            cs_entered,
                            host_task,
                            task_ref,
                            task_state,
                            True,
                        )
        except (KeyError, RuntimeError):
            pass
    scope_fallback = _create_cancel_scope_fast()
    return scope_fallback.__enter__(), None, None, None, False


def _exit_cleanup_scope_fast(
    scope: Any,
    host_task: asyncio.Task[Any] | None,
    task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None,
    task_state: Any,
    fast_asyncio: bool,
    exc_type: type[BaseException] | None,
    exc_val: BaseException | None,
    exc_tb: TracebackType | None,
) -> bool:
    if (
        fast_asyncio
        and exc_val is None
        and _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
        and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"] is _ANYIO_ASYNCIO_TASK_STATES
        and _ANYIO_ASYNCIO_MODULE_DICT["current_task"] is _DEFAULT_ASYNCIO_CURRENT_TASK
        and scope._active
        and not scope._cancel_called
        and not scope._pending_uncancellations
        and scope._timeout_handle is None
        and scope._parent_scope is None
        and host_task is scope._host_task
        and host_task is not None
        and _DEFAULT_ASYNCIO_CURRENT_TASK() is host_task
        and task_ref is not None
        and _ANYIO_ASYNCIO_TASK_STATES_DATA.get(task_ref) is task_state
        and task_state is not None
        and task_state.cancel_scope is scope
        and host_task in scope._tasks
    ):
        scope._active = False
        scope._tasks.remove(host_task)
        task_state.cancel_scope = None
        scope._host_task = None
        return False
    return bool(scope.__exit__(exc_type, exc_val, exc_tb))


def _get_fast_asyncio_unscoped_host(
    request_scope: Any,
    request_stack: AsyncExitStack | None,
    allowed_scope: Any = None,
) -> tuple[asyncio.AbstractEventLoop, asyncio.Task[Any]] | None:
    if (
        _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE
        and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE
    ):
        try:
            try:
                lb_ok = _ANYIO_LOADED_BACKENDS["asyncio"] is _ANYIO_ASYNCIO_BACKEND
            except KeyError:
                lb_ok = True
            if (
                lb_ok
                and _DEFAULT_ANYIO_CANCEL_SCOPE.__new__
                is _DEFAULT_ANYIO_CANCEL_SCOPE_NEW
                and _ANYIO_TASKS_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
                and _ANYIO_ASYNCIO_MODULE_DICT["backend_class"]
                is _ANYIO_ASYNCIO_BACKEND
                and _ANYIO_ASYNCIO_MODULE_DICT["CancelScope"]
                is _ANYIO_ASYNCIO_CANCEL_SCOPE
                and _ANYIO_ASYNCIO_MODULE_DICT["TaskState"] is _ANYIO_ASYNCIO_TASK_STATE
                and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                is _ANYIO_ASYNCIO_TASK_STATES
                and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and _ANYIO_ASYNCIO_BACKEND_DICT["create_cancel_scope"]
                is _DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__new__ is _DEFAULT_ASYNCIO_CS_NEW
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__init__ is _DEFAULT_ASYNCIO_CS_INIT
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__enter__ is _DEFAULT_ASYNCIO_CS_ENTER
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
                and _ANYIO_ASYNCIO_TASK_STATE.__init__
                is _DEFAULT_ASYNCIO_TASK_STATE_INIT
                and (
                    not _HAS_SNIFFIO
                    or (
                        _SNIFFIO_MODULE_DICT["current_async_library"]
                        is _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY
                        and (
                            (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                            or tl_name == "asyncio"
                        )
                        and (
                            (cvar_val := _SNIFFIO_CVAR.get()) is None
                            or cvar_val == "asyncio"
                        )
                    )
                )
            ):
                host_task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                if host_task is not None and host_task.cancelling() == 0:
                    loop = host_task.get_loop()
                    if loop.get_task_factory() is None:
                        state = _ANYIO_ASYNCIO_TASK_STATES_DATA.get(
                            weakref.ref(host_task)
                        )
                        if state is not None and state.cancel_scope is not None:
                            cs = state.cancel_scope
                            cleanup_scopes = (
                                request_scope.get("fastapi_async_cleanup_scopes")
                                if type(request_scope) is dict
                                else None
                            )
                            req_cs = (
                                cleanup_scopes.get(request_stack)
                                if request_stack is not None
                                and type(cleanup_scopes) is dict
                                else None
                            )
                            req_cs_ok = (
                                req_cs is not None
                                and type(req_cs) is _ANYIO_ASYNCIO_CANCEL_SCOPE
                                and req_cs._parent_scope is None
                                and not req_cs._cancel_called
                                and req_cs._deadline == _MATH_INF
                                and not req_cs._shield
                            )
                            if cs is req_cs:
                                if not req_cs_ok:
                                    return None
                            elif (
                                allowed_scope is not None
                                and cs is allowed_scope
                                and type(cs) is _ANYIO_ASYNCIO_CANCEL_SCOPE
                                and not cs._cancel_called
                                and cs._deadline == _MATH_INF
                                and not cs._shield
                                and (
                                    cs._parent_scope is None
                                    or (cs._parent_scope is req_cs and req_cs_ok)
                                )
                            ):
                                pass
                            else:
                                return None
                        return loop, host_task
        except (KeyError, RuntimeError):
            pass
    return None


def _asyncio_checkpoint_is_noop(
    caller_checkpoint_fn: Any,
    cached_task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None = None,
) -> tuple[bool, weakref.ReferenceType[asyncio.Task[Any]] | None]:
    if (
        _CAN_FAST_ASYNCIO_CHECKPOINT
        and caller_checkpoint_fn is _DEFAULT_CHECKPOINT_IF_CANCELLED
    ):
        try:
            try:
                lb_ok = _ANYIO_LOADED_BACKENDS["asyncio"] is _ANYIO_ASYNCIO_BACKEND
            except KeyError:
                lb_ok = True
            if (
                lb_ok
                and _ANYIO_LOWLEVEL_DICT["get_async_backend"]
                is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                and _ANYIO_EVENTLOOP_DICT["loaded_backends"] is _ANYIO_LOADED_BACKENDS
                and _ANYIO_EVENTLOOP_DICT["sniffio"] is _DEFAULT_EVENTLOOP_SNIFFIO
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
                        and (
                            (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                            or tl_name == "asyncio"
                        )
                        and (
                            (cvar_val := _SNIFFIO_CVAR.get()) is None
                            or cvar_val == "asyncio"
                        )
                    )
                )
            ):
                task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                if task is not None:
                    task_ref = cached_task_ref
                    if task_ref is None or task_ref() is not task:
                        task_ref = weakref.ref(task)
                    state = (
                        _ANYIO_ASYNCIO_TASK_STATES_DATA[task_ref]
                        if task_ref in _ANYIO_ASYNCIO_TASK_STATES_DATA
                        else None
                    )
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


def _fix_exception_context(
    new_exc: BaseException,
    old_exc: BaseException | None,
    frame_exc: BaseException | None,
) -> None:
    cur: BaseException = new_exc
    while True:
        exc_context = cur.__context__
        if exc_context is None or exc_context is old_exc:
            return
        if exc_context is frame_exc:
            break
        cur = exc_context
    cur.__context__ = old_exc


class _DirectAsyncGenBatch:
    __slots__ = (
        "_entries",
        "_cleanup_scope",
        "_owns_scope",
        "_cleanup_scopes",
        "_request_stack",
        "_owner_callbacks",
        "_host_task",
        "_task_ref",
        "_task_state",
        "_fast_asyncio",
        "_scope_cm",
    )

    def __init__(
        self,
        cleanup_scope: CancelScope,
        owns_scope: bool,
        cleanup_scopes: dict[Any, CancelScope] | None,
        request_stack: Any,
        owner_callbacks: deque[Any] | None,
        host_task: asyncio.Task[Any] | None,
        task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None,
        task_state: Any,
        fast_asyncio: bool,
        scope_cm: Any = None,
    ) -> None:
        self._entries: list[tuple[AsyncGenerator[Any, None], bool]] = []
        self._cleanup_scope: Any = cleanup_scope
        self._owns_scope = owns_scope
        self._cleanup_scopes = cleanup_scopes
        self._request_stack = request_stack
        self._owner_callbacks = owner_callbacks
        self._host_task = host_task
        self._task_ref = task_ref
        self._task_state = task_state
        self._fast_asyncio = fast_asyncio
        self._scope_cm: Any = scope_cm

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        if (
            exc_type is None
            and not self._owner_callbacks
            and _GET_CURRENT_EXCEPTION() is None
        ):
            await self._aexit_fast_no_exc()
            return False
        received_exc = exc_type is not None
        if received_exc and exc_value is None:
            assert exc_type is not None
            cur_exc: BaseException | None = exc_type()
        else:
            cur_exc = exc_value
        owner_callbacks = self._owner_callbacks
        return await self._aexit_continue(
            cur_exc=cur_exc,
            cur_tb=traceback,
            frame_exc=_GET_CURRENT_EXCEPTION(),
            received_exc=received_exc,
            suppressed_exc=False,
            pending_raise=False,
            pre_len=len(owner_callbacks) if owner_callbacks is not None else -1,
        )

    async def _aexit_fast_no_exc(self) -> None:
        entries = self._entries
        scope = self._cleanup_scope
        fast_asyncio = self._fast_asyncio
        host_task = self._host_task
        task_ref = self._task_ref
        task_state = self._task_state
        owner_callbacks = self._owner_callbacks

        scope_verified_clean = False
        last_state: Any = None

        while entries:
            scope_verified_clean = False
            agen, was_shielded = entries.pop()
            if (
                fast_asyncio
                and scope._parent_scope is None
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield is _DEFAULT_ASYNCIO_CS_SHIELD
            ):
                scope._shield = True
            else:
                scope.shield = True
            raised_exc: BaseException | None = None
            try:
                try:
                    await anext(agen)
                except StopAsyncIteration:
                    pass
                else:
                    try:
                        raise RuntimeError("generator didn't stop")
                    finally:
                        await agen.aclose()
            except BaseException as new_exc:
                raised_exc = new_exc
            finally:
                if (
                    fast_asyncio
                    and scope._parent_scope is None
                    and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield is _DEFAULT_ASYNCIO_CS_SHIELD
                ):
                    scope._shield = was_shielded
                else:
                    scope.shield = was_shielded

            if raised_exc is not None:
                self._host_task = host_task
                self._task_ref = task_ref
                self._task_state = task_state
                if owner_callbacks:
                    pushed = list(owner_callbacks)
                    owner_callbacks.clear()
                    owner_callbacks.append((False, self.__aexit__))
                    owner_callbacks.extend(pushed)
                    raise raised_exc
                await self._aexit_continue(
                    cur_exc=raised_exc,
                    cur_tb=raised_exc.__traceback__,
                    frame_exc=_GET_CURRENT_EXCEPTION(),
                    received_exc=False,
                    suppressed_exc=False,
                    pending_raise=True,
                    pre_len=0 if owner_callbacks is not None else -1,
                )
                return

            cp_noop = False
            if (
                _CAN_FAST_ASYNCIO_CHECKPOINT
                and checkpoint_if_cancelled is _DEFAULT_CHECKPOINT_IF_CANCELLED
            ):
                try:
                    try:
                        lb_ok = (
                            _ANYIO_LOADED_BACKENDS["asyncio"] is _ANYIO_ASYNCIO_BACKEND
                        )
                    except KeyError:
                        lb_ok = True
                    if (
                        lb_ok
                        and _ANYIO_LOWLEVEL_DICT["get_async_backend"]
                        is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                        and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                        is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                        and _ANYIO_EVENTLOOP_DICT["loaded_backends"]
                        is _ANYIO_LOADED_BACKENDS
                        and _ANYIO_EVENTLOOP_DICT["sniffio"]
                        is _DEFAULT_EVENTLOOP_SNIFFIO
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
                                and (
                                    (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                                    or tl_name == "asyncio"
                                )
                                and (
                                    (cvar_val := _SNIFFIO_CVAR.get()) is None
                                    or cvar_val == "asyncio"
                                )
                            )
                        )
                    ):
                        task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                        if task is not None:
                            if task is not host_task or task_ref is None:
                                task_ref = weakref.ref(task)
                                host_task = task
                            try:
                                state = _ANYIO_ASYNCIO_TASK_STATES_DATA[task_ref]
                            except KeyError:
                                state = None
                            if state is None:
                                cp_noop = True
                            else:
                                cs = state.cancel_scope
                                if (
                                    fast_asyncio
                                    and cs is scope
                                    and not scope._cancel_called
                                    and scope._parent_scope is None
                                    and _ANYIO_ASYNCIO_CANCEL_SCOPE.cancel_called
                                    is _DEFAULT_ASYNCIO_CS_CANCEL_CALLED
                                    and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield
                                    is _DEFAULT_ASYNCIO_CS_SHIELD
                                ):
                                    cp_noop = True
                                    scope_verified_clean = True
                                    last_state = state
                                else:
                                    cp_noop = True
                                    while cs is not None:
                                        if (
                                            type(cs) is not _ANYIO_ASYNCIO_CANCEL_SCOPE
                                            or cs._cancel_called
                                        ):
                                            cp_noop = False
                                            break
                                        if cs._shield:
                                            break
                                        cs = cs._parent_scope
                except (KeyError, RuntimeError):
                    pass
            if not cp_noop:
                scope_verified_clean = False
                try:
                    await checkpoint_if_cancelled()
                except BaseException as cp_exc:
                    self._host_task = host_task
                    self._task_ref = task_ref
                    self._task_state = task_state
                    if owner_callbacks:
                        pushed = list(owner_callbacks)
                        owner_callbacks.clear()
                        owner_callbacks.append((False, self.__aexit__))
                        owner_callbacks.extend(pushed)
                        raise cp_exc
                    await self._aexit_continue(
                        cur_exc=cp_exc,
                        cur_tb=cp_exc.__traceback__,
                        frame_exc=_GET_CURRENT_EXCEPTION(),
                        received_exc=False,
                        suppressed_exc=False,
                        pending_raise=True,
                        pre_len=0 if owner_callbacks is not None else -1,
                    )
                    return

            if owner_callbacks and (entries or self._owns_scope):
                pushed = list(owner_callbacks)
                owner_callbacks.clear()
                owner_callbacks.append((False, self.__aexit__))
                owner_callbacks.extend(pushed)
                self._host_task = host_task
                self._task_ref = task_ref
                self._task_state = task_state
                return

        if self._owns_scope:
            self._owns_scope = False
            if self._cleanup_scopes is not None and self._request_stack is not None:
                self._cleanup_scopes.pop(self._request_stack, None)
            if (
                scope_verified_clean
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
                and scope._active
                and not scope._pending_uncancellations
                and scope._timeout_handle is None
                and host_task is scope._host_task
                and host_task is not None
                and last_state is not None
                and host_task in scope._tasks
            ):
                scope._active = False
                scope._tasks.remove(host_task)
                last_state.cancel_scope = None
                scope._host_task = None
            elif (
                fast_asyncio
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
                and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                is _ANYIO_ASYNCIO_TASK_STATES
                and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and scope._active
                and not scope._cancel_called
                and not scope._pending_uncancellations
                and scope._timeout_handle is None
                and scope._parent_scope is None
                and host_task is scope._host_task
                and host_task is not None
                and _DEFAULT_ASYNCIO_CURRENT_TASK() is host_task
                and task_ref is not None
                and _ANYIO_ASYNCIO_TASK_STATES_DATA.get(task_ref) is task_state
                and task_state is not None
                and task_state.cancel_scope is scope
                and host_task in scope._tasks
            ):
                scope._active = False
                scope._tasks.remove(host_task)
                task_state.cancel_scope = None
                scope._host_task = None
            else:
                exit_cm = self._scope_cm if self._scope_cm is not None else scope
                try:
                    exit_cm.__exit__(None, None, None)
                finally:
                    self._cleanup_scopes = None
                    self._request_stack = None
                    self._owner_callbacks = None
                    self._host_task = None
                    self._task_ref = None
                    self._task_state = None
                    self._scope_cm = None
                return

        self._cleanup_scopes = None
        self._request_stack = None
        self._owner_callbacks = None
        self._host_task = None
        self._task_ref = None
        self._task_state = None
        self._scope_cm = None

    def _try_exit_empty_scope_sync(self) -> bool:
        if self._entries:
            return False
        if not self._owns_scope:
            self._cleanup_scopes = None
            self._request_stack = None
            self._owner_callbacks = None
            self._host_task = None
            self._task_ref = None
            self._task_state = None
            self._scope_cm = None
            return True
        if not self._fast_asyncio:
            return False
        scope = self._cleanup_scope
        host_task = self._host_task
        task_ref = self._task_ref
        task_state = self._task_state
        if (
            _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
            and _ANYIO_ASYNCIO_MODULE_DICT.get("_task_states")
            is _ANYIO_ASYNCIO_TASK_STATES
            and _ANYIO_ASYNCIO_MODULE_DICT.get("current_task")
            is _DEFAULT_ASYNCIO_CURRENT_TASK
            and scope._active
            and not scope._cancel_called
            and not scope._pending_uncancellations
            and scope._timeout_handle is None
            and scope._parent_scope is None
            and host_task is scope._host_task
            and host_task is not None
            and _DEFAULT_ASYNCIO_CURRENT_TASK() is host_task
            and task_ref is not None
            and _ANYIO_ASYNCIO_TASK_STATES_DATA.get(task_ref) is task_state
            and task_state is not None
            and task_state.cancel_scope is scope
            and host_task in scope._tasks
        ):
            self._owns_scope = False
            if self._cleanup_scopes is not None and self._request_stack is not None:
                self._cleanup_scopes.pop(self._request_stack, None)
            scope._active = False
            scope._tasks.remove(host_task)
            task_state.cancel_scope = None
            scope._host_task = None
            self._cleanup_scopes = None
            self._request_stack = None
            self._owner_callbacks = None
            self._host_task = None
            self._task_ref = None
            self._task_state = None
            self._scope_cm = None
            return True
        return False

    async def _aexit_continue(
        self,
        *,
        cur_exc: BaseException | None,
        cur_tb: TracebackType | None,
        frame_exc: BaseException | None,
        received_exc: bool,
        suppressed_exc: bool,
        pending_raise: bool,
        pre_len: int,
    ) -> bool:
        entries = self._entries
        scope = self._cleanup_scope
        fast_asyncio = self._fast_asyncio
        host_task = self._host_task
        task_ref = self._task_ref
        task_state = self._task_state
        owner_callbacks = self._owner_callbacks

        while entries:
            agen, was_shielded = entries.pop()
            if (
                fast_asyncio
                and scope._parent_scope is None
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield is _DEFAULT_ASYNCIO_CS_SHIELD
            ):
                scope._shield = True
            else:
                scope.shield = True
            step_suppressed = False
            try:
                if cur_exc is None:
                    try:
                        await anext(agen)
                    except StopAsyncIteration:
                        pass
                    else:
                        try:
                            raise RuntimeError("generator didn't stop")
                        finally:
                            await agen.aclose()
                else:
                    try:
                        await agen.athrow(cur_exc)
                    except StopAsyncIteration as exc:
                        step_suppressed = exc is not cur_exc
                    except RuntimeError as exc:
                        if exc is cur_exc:
                            exc.__traceback__ = cur_tb
                        elif (
                            isinstance(cur_exc, (StopIteration, StopAsyncIteration))
                            and exc.__cause__ is cur_exc
                        ):
                            cur_exc.__traceback__ = cur_tb
                        else:
                            raise
                    except BaseException as exc:
                        if exc is not cur_exc:
                            raise
                        exc.__traceback__ = cur_tb
                    else:
                        try:
                            raise RuntimeError("generator didn't stop after athrow()")
                        finally:
                            await agen.aclose()
            except BaseException as new_exc:
                _fix_exception_context(new_exc, cur_exc, frame_exc)
                cur_exc = new_exc
                cur_tb = new_exc.__traceback__
                pending_raise = True
                suppressed_exc = False
            finally:
                if (
                    fast_asyncio
                    and scope._parent_scope is None
                    and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield is _DEFAULT_ASYNCIO_CS_SHIELD
                ):
                    scope._shield = was_shielded
                else:
                    scope.shield = was_shielded

            if step_suppressed:
                suppressed_exc = True
                pending_raise = False
                cur_exc = None
                cur_tb = None

            if cur_exc is None:
                is_noop, task_ref = _asyncio_checkpoint_is_noop(
                    checkpoint_if_cancelled, task_ref
                )
                if not is_noop:
                    try:
                        await checkpoint_if_cancelled()
                    except BaseException as cp_exc:
                        _fix_exception_context(cp_exc, cur_exc, frame_exc)
                        cur_exc = cp_exc
                        cur_tb = cp_exc.__traceback__
                        pending_raise = True
                        suppressed_exc = False

            if owner_callbacks is not None:
                cur_len = len(owner_callbacks)
                if cur_len > pre_len and (entries or self._owns_scope):
                    # Preserve LIFO if generator teardown pushed callbacks onto owner stack.
                    pushed = [owner_callbacks.pop() for _ in range(cur_len - pre_len)]
                    pushed.reverse()
                    owner_callbacks.append((False, self.__aexit__))
                    owner_callbacks.extend(pushed)
                    self._host_task = host_task
                    self._task_ref = task_ref
                    if pending_raise:
                        assert cur_exc is not None
                        try:
                            fixed_ctx = cur_exc.__context__
                            raise cur_exc
                        except BaseException:
                            cur_exc.__context__ = fixed_ctx
                            raise
                    return received_exc and suppressed_exc
                if cur_len < pre_len:
                    pre_len = cur_len

        if self._owns_scope:
            self._owns_scope = False
            if self._cleanup_scopes is not None and self._request_stack is not None:
                self._cleanup_scopes.pop(self._request_stack, None)
            if (
                fast_asyncio
                and cur_exc is None
                and _ANYIO_ASYNCIO_CANCEL_SCOPE.__exit__ is _DEFAULT_ASYNCIO_CS_EXIT
                and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                is _ANYIO_ASYNCIO_TASK_STATES
                and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                is _DEFAULT_ASYNCIO_CURRENT_TASK
                and scope._active
                and not scope._cancel_called
                and not scope._pending_uncancellations
                and scope._timeout_handle is None
                and scope._parent_scope is None
                and host_task is scope._host_task
                and host_task is not None
                and _DEFAULT_ASYNCIO_CURRENT_TASK() is host_task
                and task_ref is not None
                and _ANYIO_ASYNCIO_TASK_STATES_DATA.get(task_ref) is task_state
                and task_state is not None
                and task_state.cancel_scope is scope
                and host_task in scope._tasks
            ):
                scope._active = False
                scope._tasks.remove(host_task)
                task_state.cancel_scope = None
                scope._host_task = None
            else:
                exit_cm = self._scope_cm if self._scope_cm is not None else scope
                try:
                    if cur_exc is None:
                        scope_suppress = exit_cm.__exit__(None, None, None)
                    else:
                        scope_suppress = exit_cm.__exit__(
                            type(cur_exc), cur_exc, cur_tb
                        )
                    if scope_suppress:
                        suppressed_exc = True
                        pending_raise = False
                        cur_exc = None
                        cur_tb = None
                except BaseException as scope_exc:
                    _fix_exception_context(scope_exc, cur_exc, frame_exc)
                    cur_exc = scope_exc
                    cur_tb = scope_exc.__traceback__
                    pending_raise = True
                    suppressed_exc = False

        self._cleanup_scopes = None
        self._request_stack = None
        self._owner_callbacks = None
        self._host_task = None
        self._task_ref = None
        self._task_state = None
        self._scope_cm = None

        if pending_raise:
            assert cur_exc is not None
            try:
                fixed_ctx = cur_exc.__context__
                raise cur_exc
            except BaseException:
                cur_exc.__context__ = fixed_ctx
                raise
        return received_exc and suppressed_exc


def _prepare_direct_async_gen_batch(
    request_scope: Any,
    request_stack: AsyncExitStack,
    use_stack: AsyncExitStack,
    caller_async_exit_stack_cls: Any = _DEFAULT_ASYNC_EXIT_STACK,
) -> (
    tuple[
        Any,
        Any,
        _DirectAsyncGenBatch | None,
        Any,
        asyncio.Task[Any] | None,
        weakref.ReferenceType[asyncio.Task[Any]] | None,
        Any,
        bool,
        bool,
    ]
    | None
):
    if (
        _CAN_FAST_ASYNC_GEN_BATCH
        and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE
        and caller_async_exit_stack_cls is _DEFAULT_ASYNC_EXIT_STACK
        and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
        and _DEFAULT_ASYNC_EXIT_STACK.enter_async_context
        is _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT
        and _DEFAULT_ASYNC_EXIT_STACK.enter_context
        is _DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT
        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__ is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
        and type(request_stack) is _DEFAULT_ASYNC_EXIT_STACK
        and type(use_stack) is _DEFAULT_ASYNC_EXIT_STACK
        and "enter_async_context" not in use_stack.__dict__
        and "enter_context" not in request_stack.__dict__
        and "__aexit__" not in use_stack.__dict__
        and "__aexit__" not in request_stack.__dict__
    ):
        req_callbacks = request_stack.__dict__.get("_exit_callbacks")
        use_callbacks = (
            req_callbacks
            if use_stack is request_stack
            else use_stack.__dict__.get("_exit_callbacks")
        )
        if type(req_callbacks) is deque and type(use_callbacks) is deque:
            cleanup_scopes: dict[Any, CancelScope] | None = request_scope.get(
                "fastapi_async_cleanup_scopes"
            )
            cleanup_scope: Any = (
                None if cleanup_scopes is None else cleanup_scopes.get(request_stack)
            )
            root_batch: _DirectAsyncGenBatch | None = None
            root_entry: Any = None
            if cleanup_scope is None:
                (
                    cleanup_scope,
                    host_task,
                    task_ref,
                    task_state,
                    fast_asyncio,
                ) = _create_and_enter_cleanup_scope_fast()
                if cleanup_scopes is None:
                    cleanup_scopes = {request_stack: cleanup_scope}
                    request_scope["fastapi_async_cleanup_scopes"] = cleanup_scopes
                else:
                    cleanup_scopes[request_stack] = cleanup_scope
                root_batch = _DirectAsyncGenBatch(
                    cleanup_scope,
                    True,
                    cleanup_scopes,
                    request_stack,
                    req_callbacks,
                    host_task,
                    task_ref,
                    task_state,
                    fast_asyncio,
                )
                root_entry = (False, root_batch.__aexit__)
                req_callbacks.append(root_entry)
            else:
                host_task = None
                task_ref = None
                task_state = None
                fast_asyncio = (
                    _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE
                    and type(cleanup_scope) is _ANYIO_ASYNCIO_CANCEL_SCOPE
                )
            cs_any: Any = cleanup_scope
            was_shielded: bool = (
                cs_any._shield
                if (
                    fast_asyncio
                    and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield is _DEFAULT_ASYNCIO_CS_SHIELD
                )
                else cs_any.shield
            )
            return (
                cleanup_scope,
                use_callbacks,
                root_batch if use_stack is request_stack else None,
                root_entry if use_stack is request_stack else None,
                host_task,
                task_ref,
                task_state,
                fast_asyncio,
                was_shielded,
            )
    return None


def _prepare_request_async_gen_batch(
    request_scope: Any,
    request_stack: AsyncExitStack,
    caller_async_exit_stack_cls: Any = _DEFAULT_ASYNC_EXIT_STACK,
) -> tuple[_DirectAsyncGenBatch, Any, bool] | None:
    """Fast single-stack preparation for fresh scope='request' async yield dependencies."""
    if (
        _CAN_FAST_ASYNC_GEN_BATCH
        and CancelScope is _DEFAULT_ANYIO_CANCEL_SCOPE
        and caller_async_exit_stack_cls is _DEFAULT_ASYNC_EXIT_STACK
        and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
        and _DEFAULT_ASYNC_EXIT_STACK.enter_async_context
        is _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT
        and _DEFAULT_ASYNC_EXIT_STACK.enter_context
        is _DEFAULT_ASYNC_EXIT_STACK_ENTER_CONTEXT
        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__ is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
        and type(request_stack) is _DEFAULT_ASYNC_EXIT_STACK
        and type(request_scope) is dict
    ):
        req_dict = request_stack.__dict__
        if (
            "enter_async_context" not in req_dict
            and "enter_context" not in req_dict
            and "__aexit__" not in req_dict
        ):
            req_callbacks = req_dict.get("_exit_callbacks")
            if type(req_callbacks) is deque:
                cleanup_scopes: Any = request_scope.get("fastapi_async_cleanup_scopes")
                if cleanup_scopes is not None:
                    if (
                        type(cleanup_scopes) is not dict
                        or request_stack in cleanup_scopes
                    ):
                        return None
                cleanup_scope: Any = None
                scope_cm: Any = None
                host_task: asyncio.Task[Any] | None = None
                task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None = None
                task_state: Any = None
                fast_asyncio = False
                if _CAN_FAST_ASYNCIO_CANCEL_SCOPE_LIFECYCLE:
                    try:
                        try:
                            lb_ok = (
                                _ANYIO_LOADED_BACKENDS["asyncio"]
                                is _ANYIO_ASYNCIO_BACKEND
                            )
                        except KeyError:
                            lb_ok = True
                        if (
                            lb_ok
                            and _DEFAULT_ANYIO_CANCEL_SCOPE.__new__
                            is _DEFAULT_ANYIO_CANCEL_SCOPE_NEW
                            and _ANYIO_TASKS_DICT["get_async_backend"]
                            is _DEFAULT_ANYIO_GET_ASYNC_BACKEND
                            and _ANYIO_EVENTLOOP_DICT["current_async_library"]
                            is _DEFAULT_EVENTLOOP_CURRENT_ASYNC_LIBRARY
                            and _ANYIO_EVENTLOOP_DICT["loaded_backends"]
                            is _ANYIO_LOADED_BACKENDS
                            and _ANYIO_EVENTLOOP_DICT["sniffio"]
                            is _DEFAULT_EVENTLOOP_SNIFFIO
                            and _ANYIO_ASYNCIO_MODULE_DICT["backend_class"]
                            is _ANYIO_ASYNCIO_BACKEND
                            and _ANYIO_ASYNCIO_MODULE_DICT["CancelScope"]
                            is _ANYIO_ASYNCIO_CANCEL_SCOPE
                            and _ANYIO_ASYNCIO_MODULE_DICT["TaskState"]
                            is _ANYIO_ASYNCIO_TASK_STATE
                            and _ANYIO_ASYNCIO_MODULE_DICT["_task_states"]
                            is _ANYIO_ASYNCIO_TASK_STATES
                            and _ANYIO_ASYNCIO_MODULE_DICT["current_task"]
                            is _DEFAULT_ASYNCIO_CURRENT_TASK
                            and _ANYIO_ASYNCIO_BACKEND_DICT["create_cancel_scope"]
                            is _DEFAULT_ASYNCIO_CREATE_CANCEL_SCOPE_ATTR
                            and _ANYIO_ASYNCIO_CANCEL_SCOPE.__new__
                            is _DEFAULT_ASYNCIO_CS_NEW
                            and _ANYIO_ASYNCIO_CANCEL_SCOPE.__init__
                            is _DEFAULT_ASYNCIO_CS_INIT
                            and _ANYIO_ASYNCIO_CANCEL_SCOPE.__enter__
                            is _DEFAULT_ASYNCIO_CS_ENTER
                            and _ANYIO_ASYNCIO_TASK_STATE.__init__
                            is _DEFAULT_ASYNCIO_TASK_STATE_INIT
                            and (
                                not _HAS_SNIFFIO
                                or (
                                    _SNIFFIO_MODULE_DICT["current_async_library"]
                                    is _DEFAULT_SNIFFIO_CURRENT_ASYNC_LIBRARY
                                    and (
                                        (tl_name := _SNIFFIO_THREAD_LOCAL.name) is None
                                        or tl_name == "asyncio"
                                    )
                                    and (
                                        (cvar_val := _SNIFFIO_CVAR.get()) is None
                                        or cvar_val == "asyncio"
                                    )
                                )
                            )
                        ):
                            host_task = _DEFAULT_ASYNCIO_CURRENT_TASK()
                            if host_task is not None:
                                task_ref = weakref.ref(host_task)
                                task_state = (
                                    _ANYIO_ASYNCIO_TASK_STATES_DATA[task_ref]
                                    if task_ref in _ANYIO_ASYNCIO_TASK_STATES_DATA
                                    else None
                                )
                                if task_state is None or (
                                    task_state.cancel_scope is None
                                    or type(task_state.cancel_scope)
                                    is _ANYIO_ASYNCIO_CANCEL_SCOPE
                                ):
                                    scope_obj: Any = object.__new__(
                                        _ANYIO_ASYNCIO_CANCEL_SCOPE
                                    )
                                    scope_obj._deadline = _MATH_INF
                                    scope_obj._shield = False
                                    scope_obj._parent_scope = None
                                    scope_obj._child_scopes = set()
                                    scope_obj._cancel_called = False
                                    scope_obj._cancel_reason = None
                                    scope_obj._cancelled_caught = False
                                    scope_obj._active = True
                                    scope_obj._timeout_handle = None
                                    scope_obj._cancel_handle = None
                                    scope_obj._tasks = {host_task}
                                    scope_obj._host_task = host_task
                                    scope_obj._pending_uncancellations = (
                                        _CS_INITIAL_PENDING_UNCANCELLATIONS
                                    )
                                    if task_state is None:
                                        if (
                                            _CAN_FAST_TASK_STATE_NEW
                                            and _ANYIO_ASYNCIO_TASK_STATE.__new__
                                            is object.__new__
                                        ):
                                            task_state = object.__new__(
                                                _ANYIO_ASYNCIO_TASK_STATE
                                            )
                                            task_state.parent_id = None
                                            task_state.cancel_scope = scope_obj
                                        else:
                                            task_state = _ANYIO_ASYNCIO_TASK_STATE(
                                                None, scope_obj
                                            )
                                        if (
                                            _CAN_FAST_TASK_STATES_DIRECT_SET
                                            and weakref.WeakKeyDictionary.__setitem__
                                            is _DEFAULT_WKD_SETITEM
                                            and "__setitem__"
                                            not in _ANYIO_ASYNCIO_TASK_STATES.__dict__
                                            and _ANYIO_ASYNCIO_TASK_STATES.data
                                            is _ANYIO_ASYNCIO_TASK_STATES_DATA
                                            and _ANYIO_ASYNCIO_TASK_STATES._remove
                                            is _ANYIO_ASYNCIO_TASK_STATES_REMOVE
                                        ):
                                            _ANYIO_ASYNCIO_TASK_STATES_DATA[
                                                weakref.ref(
                                                    host_task,
                                                    _ANYIO_ASYNCIO_TASK_STATES_REMOVE,
                                                )
                                            ] = task_state
                                        else:
                                            _ANYIO_ASYNCIO_TASK_STATES[host_task] = (
                                                task_state
                                            )
                                    else:
                                        parent = task_state.cancel_scope
                                        scope_obj._parent_scope = parent
                                        task_state.cancel_scope = scope_obj
                                        if parent is not None:
                                            parent._child_scopes.add(scope_obj)
                                            parent._tasks.discard(host_task)
                                    cleanup_scope = scope_obj
                                    fast_asyncio = True
                    except (KeyError, RuntimeError):
                        pass
                if cleanup_scope is None:
                    scope_fb = _create_cancel_scope_fast()
                    cleanup_scope = scope_fb.__enter__()
                    scope_cm = scope_fb if scope_fb is not cleanup_scope else None
                    host_task = None
                    task_ref = None
                    task_state = None
                    fast_asyncio = False
                if cleanup_scopes is None:
                    cleanup_scopes = {request_stack: cleanup_scope}
                    request_scope["fastapi_async_cleanup_scopes"] = cleanup_scopes
                else:
                    cleanup_scopes[request_stack] = cleanup_scope
                root_batch = object.__new__(_DirectAsyncGenBatch)
                root_batch._entries = []
                root_batch._cleanup_scope = cleanup_scope
                root_batch._owns_scope = True
                root_batch._cleanup_scopes = cleanup_scopes
                root_batch._request_stack = request_stack
                root_batch._owner_callbacks = req_callbacks
                root_batch._host_task = host_task
                root_batch._task_ref = task_ref
                root_batch._task_state = task_state
                root_batch._fast_asyncio = fast_asyncio
                root_batch._scope_cm = scope_cm
                root_entry = (False, root_batch.__aexit__)
                req_callbacks.append(root_entry)
                was_shielded: bool = (
                    False
                    if (
                        fast_asyncio
                        and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield
                        is _DEFAULT_ASYNCIO_CS_SHIELD
                    )
                    else cleanup_scope.shield
                )
                return root_batch, root_entry, was_shielded
    return None


def _commit_direct_async_gen_batch(
    use_callbacks: deque[Any],
    cleanup_scope: Any,
    agen: AsyncGenerator[Any, None],
    was_shielded: bool,
    host_task: asyncio.Task[Any] | None,
    task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None,
    task_state: Any,
    fast_asyncio: bool,
) -> tuple[_DirectAsyncGenBatch, Any]:
    if (
        use_callbacks
        and not (top_entry := use_callbacks[-1])[0]
        and type(top_cb := top_entry[1]) is types.MethodType
        and top_cb.__func__ is _DirectAsyncGenBatch.__aexit__
        and type(top_batch := top_cb.__self__) is _DirectAsyncGenBatch
        and top_batch._cleanup_scope is cleanup_scope
    ):
        top_batch._entries.append((agen, was_shielded))
        return top_batch, top_entry
    new_batch = _DirectAsyncGenBatch(
        cleanup_scope,
        False,
        None,
        None,
        use_callbacks,
        host_task,
        task_ref,
        task_state,
        fast_asyncio,
    )
    new_batch._entries.append((agen, was_shielded))
    new_entry = (False, new_batch.__aexit__)
    use_callbacks.append(new_entry)
    return new_batch, new_entry


def _push_direct_async_gen_fallback(
    use_stack: AsyncExitStack,
    agen: AsyncGenerator[Any, None],
    cleanup_scope: Any,
    was_shielded: bool,
) -> None:
    cm = _DirectAsyncGenCM(agen, cleanup_scope)
    cm._was_shielded = was_shielded
    use_stack.push_async_exit(cm)


async def _enter_direct_async_gen_fallback(
    agen: AsyncGenerator[_T, None],
    request_scope: Any,
    request_stack: AsyncExitStack,
    use_stack: AsyncExitStack,
) -> _T:
    cleanup_scopes_fb: dict[Any, CancelScope] = request_scope.setdefault(
        "fastapi_async_cleanup_scopes", {}
    )
    cleanup_scope_fb = cleanup_scopes_fb.get(request_stack)
    if cleanup_scope_fb is None:
        cleanup_scope_fb = request_stack.enter_context(
            _AsyncCleanupScopeEntry(cleanup_scopes_fb, request_stack)
        )
    return await use_stack.enter_async_context(
        _DirectAsyncGenCM(agen, cleanup_scope_fb)
    )


async def _enter_direct_async_gen_batched(
    agen: AsyncGenerator[_T, None],
    request_scope: Any,
    request_stack: AsyncExitStack,
    use_stack: AsyncExitStack,
    caller_async_exit_stack_cls: Any = _DEFAULT_ASYNC_EXIT_STACK,
) -> _T:
    prep = _prepare_direct_async_gen_batch(
        request_scope, request_stack, use_stack, caller_async_exit_stack_cls
    )
    if prep is not None:
        (
            cleanup_scope,
            use_callbacks,
            root_batch,
            root_entry,
            host_task,
            task_ref,
            task_state,
            fast_asyncio,
            was_shielded,
        ) = prep
        try:
            value = await anext(agen)
        except StopAsyncIteration:
            cleanup_scope.shield = was_shielded
            raise RuntimeError("generator didn't yield") from None
        except BaseException:
            cleanup_scope.shield = was_shielded
            raise
        cur_cbs = use_stack.__dict__.get("_exit_callbacks")
        if (
            root_batch is not None
            and cur_cbs is use_callbacks
            and cur_cbs
            and cur_cbs[-1] is root_entry
        ):
            root_batch._entries.append((agen, was_shielded))
        elif type(cur_cbs) is deque:
            _commit_direct_async_gen_batch(
                cur_cbs,
                cleanup_scope,
                agen,
                was_shielded,
                host_task,
                task_ref,
                task_state,
                fast_asyncio,
            )
        else:
            _push_direct_async_gen_fallback(
                use_stack, agen, cleanup_scope, was_shielded
            )
        return value
    return await _enter_direct_async_gen_fallback(
        agen, request_scope, request_stack, use_stack
    )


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
