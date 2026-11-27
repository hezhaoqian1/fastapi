from contextlib import AbstractAsyncContextManager, AbstractContextManager
from contextlib import asynccontextmanager as asynccontextmanager
from types import TracebackType
from typing import TypeVar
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


class _ThreadpoolContextManager(AbstractAsyncContextManager[_T]):
    __slots__ = ("_cm",)

    def __init__(self, cm: AbstractContextManager[_T]) -> None:
        self._cm = cm

    async def __aenter__(self) -> _T:
        # AnyIO cancellation waits for a running worker, but not for worker capacity.
        # Only call __exit__ after __enter__ has succeeded.
        return await run_in_threadpool(self._cm.__enter__)

    async def __aexit__(
        self,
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
                    self._cm.__exit__,
                    exc_type,
                    exc_value,
                    traceback,
                    limiter=exit_limiter,
                )
            )
        return suppressed


def contextmanager_in_threadpool(
    cm: AbstractContextManager[_T],
) -> AbstractAsyncContextManager[_T]:
    return _ThreadpoolContextManager(cm)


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
