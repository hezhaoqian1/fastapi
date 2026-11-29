import threading
from collections.abc import AsyncGenerator, Callable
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
        self.scope = CancelScope()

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
