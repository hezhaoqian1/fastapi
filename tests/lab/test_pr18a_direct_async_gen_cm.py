from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack
from typing import Any

import anyio
import pytest
from anyio import CancelScope
from anyio.lowlevel import checkpoint
from fastapi import Depends, FastAPI
from fastapi.concurrency import _AsyncCleanupScopeEntry, _DirectAsyncGenCM
from fastapi.testclient import TestClient


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_direct_async_gen_cm_lifecycle_errors_and_case_a(backend: str) -> None:
    async def _run() -> None:
        # 1) Normal enter/exit + shield restoration (preserving pre-existing shield=False/True)
        events: list[str] = []

        async def normal_gen() -> AsyncGenerator[str, None]:
            events.append("enter")
            try:
                yield "ok"
            finally:
                events.append(f"exit:shield={scope.shield}")

        scope = CancelScope()
        with scope:
            assert scope.shield is False
            async with _DirectAsyncGenCM(normal_gen(), scope) as val:
                assert val == "ok"
                assert scope.shield is False
            assert scope.shield is False
        assert events == ["enter", "exit:shield=True"]

        # 2) Zero-yield -> exact RuntimeError("generator didn't yield") + shield restored
        async def zero_gen() -> AsyncGenerator[int, None]:
            if False:
                yield 1

        scope2 = CancelScope(shield=True)
        with scope2:
            with pytest.raises(RuntimeError, match="^generator didn't yield$"):
                async with _DirectAsyncGenCM(zero_gen(), scope2):
                    pass
            assert scope2.shield is True

        # 3) Two-yield -> RuntimeError("generator didn't stop") + aclose() called
        closed_two = False

        async def two_gen() -> AsyncGenerator[int, None]:
            nonlocal closed_two
            try:
                yield 1
                yield 2
            finally:
                closed_two = True

        scope3 = CancelScope()
        with scope3:
            with pytest.raises(RuntimeError, match="^generator didn't stop$"):
                async with _DirectAsyncGenCM(two_gen(), scope3) as v:
                    assert v == 1
            assert closed_two is True
            assert scope3.shield is False

        # 4) Yield inside except -> RuntimeError("generator didn't stop after athrow()")
        closed_athrow = False

        async def athrow_two_gen() -> AsyncGenerator[int, None]:
            nonlocal closed_athrow
            try:
                yield 1
            except ValueError:
                yield 2
            finally:
                closed_athrow = True

        scope4 = CancelScope()
        with scope4:
            with pytest.raises(
                RuntimeError, match="^generator didn't stop after athrow\\(\\)$"
            ):
                async with _DirectAsyncGenCM(athrow_two_gen(), scope4):
                    raise ValueError("boom")
            assert closed_athrow is True
            assert scope4.shield is False

        # 5) PEP 479 / bpo-29692: StopAsyncIteration raised in body is NOT suppressed,
        #    while RuntimeError("cleanup") from orig_val DOES propagate!
        async def passthrough_gen() -> AsyncGenerator[int, None]:
            yield 1

        scope5 = CancelScope()
        with scope5:
            with pytest.raises(StopAsyncIteration):
                async with _DirectAsyncGenCM(passthrough_gen(), scope5):
                    raise StopAsyncIteration("body-stop")

        async def wrap_err_gen() -> AsyncGenerator[int, None]:
            try:
                yield 1
            except ValueError as e:
                raise RuntimeError("cleanup-fail") from e

        scope6 = CancelScope()
        with scope6:
            with pytest.raises(RuntimeError, match="^cleanup-fail$") as exc_info:
                async with _DirectAsyncGenCM(wrap_err_gen(), scope6):
                    raise ValueError("orig-val")
            assert isinstance(exc_info.value.__cause__, ValueError)

        # 6) Case A: unsuppressed app exception + concurrent outer CancelScope.cancel()
        #    MUST propagate app exception (not masked by checkpoint_if_cancelled)!
        cleanup_ran = False

        async def case_a_gen(outer_scope: CancelScope) -> AsyncGenerator[int, None]:
            nonlocal cleanup_ran
            try:
                yield 1
            finally:
                outer_scope.cancel()
                await checkpoint()
                cleanup_ran = True

        outer = CancelScope()
        with outer:
            inner = CancelScope()
            with inner:
                with pytest.raises(KeyError, match="app-err"):
                    async with _DirectAsyncGenCM(case_a_gen(outer), inner):
                        raise KeyError("app-err")
                assert inner.shield is False
        assert cleanup_ran is True

        # 7) Suppressed exception + concurrent outer cancel MUST trigger cancellation checkpoint
        suppressed_cleanup = False

        async def suppress_gen(outer_scope: CancelScope) -> AsyncGenerator[int, None]:
            nonlocal suppressed_cleanup
            try:
                yield 1
            except ValueError:
                outer_scope.cancel()
                await checkpoint()
                suppressed_cleanup = True

        outer2 = CancelScope()
        after_cm = False
        with outer2:
            inner2 = CancelScope()
            with inner2:
                async with _DirectAsyncGenCM(suppress_gen(outer2), inner2):
                    raise ValueError("suppressed")
                after_cm = True
        assert suppressed_cleanup is True
        assert after_cm is False

    anyio.run(_run, backend=backend)


def test_async_cleanup_scope_entry_single_callback_and_lifo_order() -> None:
    async def _run() -> None:
        cleanup_scopes: dict[AsyncExitStack, CancelScope] = {}
        stack = AsyncExitStack()
        async with stack:
            entry = _AsyncCleanupScopeEntry(cleanup_scopes, stack)
            scope = stack.enter_context(entry)
            assert scope is entry.scope
            assert cleanup_scopes[stack] is scope
            # Single callback entry on AsyncExitStack (down from 2: enter_context + callback)
            stack_any: Any = stack
            assert len(stack_any._exit_callbacks) == 1
        assert stack not in cleanup_scopes

    anyio.run(_run, backend="asyncio")


def test_fastapi_route_uses_single_layer_direct_async_gen_cm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_stack_entries: list[int] = []
    lifecycle: list[str] = []

    async def db_dep() -> AsyncGenerator[str, None]:
        lifecycle.append("db_enter")
        try:
            yield "db-conn"
        finally:
            lifecycle.append("db_exit")

    async def cache_dep(db: str = Depends(db_dep)) -> AsyncGenerator[str, None]:
        lifecycle.append("cache_enter")
        try:
            yield f"cache({db})"
        finally:
            lifecycle.append("cache_exit")

    app = FastAPI()

    @app.get("/direct-cm")
    async def ep(
        val: str = Depends(cache_dep),
    ) -> dict[str, Any]:
        return {"val": val}

    # Spy on AsyncExitStack.enter_async_context to confirm _DirectAsyncGenCM is used directly
    seen_cm_types: list[type[Any]] = []
    orig_enter = AsyncExitStack.enter_async_context

    async def spy_enter(self: AsyncExitStack, cm: Any) -> Any:
        seen_cm_types.append(type(cm))
        if isinstance(cm, _DirectAsyncGenCM):
            self_any: Any = self
            seen_stack_entries.append(len(self_any._exit_callbacks))
        return await orig_enter(self, cm)

    monkeypatch.setattr(AsyncExitStack, "enter_async_context", spy_enter)
    resp = TestClient(app).get("/direct-cm")

    assert resp.status_code == 200
    assert resp.json() == {"val": "cache(db-conn)"}
    assert lifecycle == ["db_enter", "cache_enter", "cache_exit", "db_exit"]
    assert seen_cm_types.count(_DirectAsyncGenCM) == 2
    # First _DirectAsyncGenCM enters when request_stack has ONLY 1 entry (_AsyncCleanupScopeEntry)
    assert seen_stack_entries[0] == 1


def test_pr18a_pre_and_post_warmup_monkeypatch_all_three_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.dependencies.models as dep_models
    import fastapi.dependencies.utils as dep_utils
    from fastapi.dependencies.models import Dependant
    from starlette.requests import Request

    async def y_dep() -> AsyncGenerator[str, None]:
        yield "ok"

    app = FastAPI()

    @app.get("/mp")
    async def ep(val: str = Depends(y_dep)) -> dict[str, str]:
        return {"val": val}

    client = TestClient(app)

    # 1) Warm default fast path (stdlib hooks -> _DirectAsyncGenCM)
    assert client.get("/mp").json() == {"val": "ok"}

    # 2) Post-warmup monkeypatch of dep_models.asynccontextmanager alone invalidates
    #    cached cm_factory and takes effect immediately on subsequent requests
    models_post: list[Any] = []
    orig_models_acm = dep_models.asynccontextmanager

    def spy_models_post(fn: Any) -> Any:
        models_post.append(fn)
        return orig_models_acm(fn)

    with monkeypatch.context() as mp:
        mp.setattr(dep_models, "asynccontextmanager", spy_models_post)
        assert client.get("/mp").json() == {"val": "ok"}
        assert client.get("/mp").json() == {"val": "ok"}
    assert models_post == [y_dep]

    # 3) Post-warmup monkeypatch of dep_utils._asynccontextmanager_with_shielded_exit alone
    shield_post: list[Any] = []
    orig_shield = dep_utils._asynccontextmanager_with_shielded_exit

    def spy_shield_post(cm: Any, scope: CancelScope) -> Any:
        shield_post.append(scope)
        return orig_shield(cm, scope)

    with monkeypatch.context() as mp:
        mp.setattr(
            dep_utils, "_asynccontextmanager_with_shielded_exit", spy_shield_post
        )
        assert client.get("/mp").json() == {"val": "ok"}
    assert len(shield_post) == 1

    # 4) Direct _solve_generator(..., _runtime_cache=None) invokes dep_utils.asynccontextmanager
    utils_direct: list[Any] = []
    orig_utils_acm = dep_utils.asynccontextmanager

    def spy_utils_direct(fn: Any) -> Any:
        utils_direct.append(fn)
        return orig_utils_acm(fn)

    async def _run_direct() -> None:
        async with AsyncExitStack() as req_stack:
            req = Request(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/mp",
                    "headers": [],
                    "fastapi_inner_astack": req_stack,
                }
            )
            val = await dep_utils._solve_generator(
                dependant=Dependant(call=y_dep, path="/mp"),
                stack=req_stack,
                sub_values={},
                request=req,
                _runtime_cache=None,
            )
            assert val == "ok"

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "asynccontextmanager", spy_utils_direct)
        anyio.run(_run_direct, backend="asyncio")
    assert utils_direct == [y_dep]
