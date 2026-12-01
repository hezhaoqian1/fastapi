import gc
import weakref
from collections.abc import AsyncGenerator, MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any, Literal

import anyio
import pytest
from anyio import CancelScope
from anyio.lowlevel import checkpoint
from fastapi import Depends, FastAPI, Request
from fastapi.concurrency import _DirectAsyncGenBatch
from fastapi.dependencies import utils as dep_utils
from fastapi.exceptions import FastAPIError
from fastapi.testclient import TestClient


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_pr53_batch_lifo_order_multi_dep_and_mixed_scopes(backend: str) -> None:
    async def _run() -> None:
        events: list[str] = []
        observed_req_stack_len: list[int] = []

        async def dep_req_1(request: Request) -> AsyncGenerator[str, None]:
            events.append("req1:enter")
            try:
                yield "r1"
            finally:
                events.append("req1:exit")

        async def dep_req_2(
            r1: Annotated[str, Depends(dep_req_1)],
        ) -> AsyncGenerator[str, None]:
            events.append("req2:enter")
            try:
                yield f"{r1}+r2"
            finally:
                events.append("req2:exit")

        async def dep_fn_1(
            r2: Annotated[str, Depends(dep_req_2)],
        ) -> AsyncGenerator[str, None]:
            events.append("fn1:enter")
            try:
                yield f"{r2}+f1"
            finally:
                events.append("fn1:exit")

        async def dep_fn_2(
            f1: Annotated[str, Depends(dep_fn_1, scope="function")],
        ) -> AsyncGenerator[str, None]:
            events.append("fn2:enter")
            try:
                yield f"{f1}+f2"
            finally:
                events.append("fn2:exit")

        app = FastAPI()

        @app.get("/mixed")
        async def ep(
            request: Request,
            r2: Annotated[str, Depends(dep_req_2)],
            f2: Annotated[str, Depends(dep_fn_2, scope="function")],
        ) -> dict[str, str]:
            events.append("endpoint")
            req_stack: Any = request.scope["fastapi_inner_astack"]
            observed_req_stack_len.append(len(req_stack._exit_callbacks))
            return {"r2": r2, "f2": f2}

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        sent_bodies: list[bytes] = []

        async def send(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                events.append("response:sent")
                sent_bodies.append(msg.get("body", b""))

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/mixed",
            "raw_path": b"/mixed",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        await app(scope, receive, send)
        assert sent_bodies == [b'{"r2":"r1+r2","f2":"r1+r2+f1+f2"}']
        # All contiguous request-scoped async yield deps collapse into 1 stack entry.
        assert observed_req_stack_len == [1]
        # Exact LIFO: function scope closes before response send; request scope after.
        assert events == [
            "req1:enter",
            "req2:enter",
            "fn1:enter",
            "fn2:enter",
            "endpoint",
            "fn2:exit",
            "fn1:exit",
            "response:sent",
            "req2:exit",
            "req1:exit",
        ]

        # Interleaved sync yield dep MUST split batch and preserve exact LIFO!
        events_interleaved: list[str] = []

        async def a1() -> AsyncGenerator[str, None]:
            events_interleaved.append("a1:enter")
            try:
                yield "a1"
            finally:
                events_interleaved.append("a1:exit")

        def s1(v: Annotated[str, Depends(a1)]) -> Any:
            events_interleaved.append("s1:enter")
            try:
                yield f"{v}+s1"
            finally:
                events_interleaved.append("s1:exit")

        async def a2(v: Annotated[str, Depends(s1)]) -> AsyncGenerator[str, None]:
            events_interleaved.append("a2:enter")
            try:
                yield f"{v}+a2"
            finally:
                events_interleaved.append("a2:exit")

        async def a3(v: Annotated[str, Depends(a2)]) -> AsyncGenerator[str, None]:
            events_interleaved.append("a3:enter")
            try:
                yield f"{v}+a3"
            finally:
                events_interleaved.append("a3:exit")

        app2 = FastAPI()

        @app2.get("/interleaved")
        async def ep2(v: Annotated[str, Depends(a3)]) -> dict[str, str]:
            events_interleaved.append("ep2")
            return {"v": v}

        sent2: list[bytes] = []

        async def send2(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                sent2.append(msg.get("body", b""))

        await app2(
            dict(scope, path="/interleaved", raw_path=b"/interleaved"), receive, send2
        )
        assert sent2 == [b'{"v":"a1+s1+a2+a3"}']
        assert events_interleaved == [
            "a1:enter",
            "s1:enter",
            "a2:enter",
            "a3:enter",
            "ep2",
            "a3:exit",
            "a2:exit",
            "s1:exit",
            "a1:exit",
        ]

    anyio.run(_run, backend=backend)


def test_pr53_batch_mid_enter_and_mid_teardown_stack_callback_lifo() -> None:
    # Sub-case A: dep1 pushes custom callback onto request_stack BEFORE yielding.
    events_a: list[str] = []
    app_a = FastAPI()

    async def dep_a1(request: Request) -> AsyncGenerator[str, None]:
        events_a.append("a1:enter")
        request.scope["fastapi_inner_astack"].callback(
            lambda: events_a.append("mid_enter_cb")
        )
        try:
            yield "ok"
        finally:
            events_a.append("a1:exit")

    async def dep_a2(v: Annotated[str, Depends(dep_a1)]) -> AsyncGenerator[str, None]:
        events_a.append("a2:enter")
        try:
            yield v
        finally:
            events_a.append("a2:exit")

    @app_a.get("/a")
    async def ep_a(v: Annotated[str, Depends(dep_a2)]) -> dict[str, str]:
        events_a.append("ep_a")
        return {"v": v}

    assert TestClient(app_a).get("/a").json() == {"v": "ok"}
    # dep_a2 and dep_a1 yielded AFTER mid_enter_cb was pushed, so BOTH exit before it.
    assert events_a == [
        "a1:enter",
        "a2:enter",
        "ep_a",
        "a2:exit",
        "a1:exit",
        "mid_enter_cb",
    ]

    # Sub-case B: dep2 pushes late callback onto request_stack DURING teardown.
    events_b: list[str] = []
    scope_still_active: list[bool] = []
    app_b = FastAPI()

    async def dep_b1() -> AsyncGenerator[str, None]:
        events_b.append("b1:enter")
        try:
            yield "ok"
        finally:
            events_b.append("b1:exit")

    async def dep_b2(
        request: Request,
        v: Annotated[str, Depends(dep_b1)],
    ) -> AsyncGenerator[str, None]:
        events_b.append("b2:enter")
        try:
            yield v
        finally:
            events_b.append("b2:exit")
            req_stack = request.scope["fastapi_inner_astack"]

            def _late_cb() -> None:
                events_b.append("late_cb")
                scopes = request.scope.get("fastapi_async_cleanup_scopes", {})
                scope_still_active.append(req_stack in scopes)

            req_stack.callback(_late_cb)

    @app_b.get("/b")
    async def ep_b(v: Annotated[str, Depends(dep_b2)]) -> dict[str, str]:
        events_b.append("ep_b")
        return {"v": v}

    assert TestClient(app_b).get("/b").json() == {"v": "ok"}
    # late_cb pushed during dep_b2 teardown MUST run before dep_b1 exit & while scope is active.
    assert events_b == ["b1:enter", "b2:enter", "ep_b", "b2:exit", "late_cb", "b1:exit"]
    assert scope_still_active == [True]


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_pr53_batch_exception_chaining_suppression_and_pep479(backend: str) -> None:
    async def _run() -> None:
        # 1. Suppression by inner dep2 -> outer dep1 exits cleanly with anext (no athrow)
        seen_by_dep1: list[str] = []
        app_sup = FastAPI()

        async def d1() -> AsyncGenerator[str, None]:
            try:
                yield "d1"
            except BaseException as e:
                seen_by_dep1.append(f"exc:{type(e).__name__}")
                raise
            else:
                seen_by_dep1.append("clean")

        async def d2(v: Annotated[str, Depends(d1)]) -> AsyncGenerator[str, None]:
            try:
                yield v
            except ValueError:
                pass  # suppress!

        @app_sup.get("/sup")
        async def ep_sup(v: Annotated[str, Depends(d2)]) -> dict[str, str]:
            raise ValueError("suppressed-by-d2")

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        base_scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/sup",
            "raw_path": b"/sup",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        with pytest.raises(FastAPIError, match="Response not awaited"):
            await app_sup(dict(base_scope), receive, send)
        assert seen_by_dep1 == ["clean"]

        # 2. Replacement exception in dep2 chains __context__ to app exception & reaches dep1
        seen_in_d1_chain: list[tuple[str, str | None]] = []
        app_chain = FastAPI()

        async def c1() -> AsyncGenerator[str, None]:
            try:
                yield "c1"
            except BaseException as e:
                ctx_name = type(e.__context__).__name__ if e.__context__ else None
                seen_in_d1_chain.append((type(e).__name__, ctx_name))
                raise

        async def c2(v: Annotated[str, Depends(c1)]) -> AsyncGenerator[str, None]:
            try:
                yield v
            except ValueError:
                err = RuntimeError("c2-cleanup-boom")
                raise err from None

        @app_chain.get("/chain")
        async def ep_chain(v: Annotated[str, Depends(c2)]) -> dict[str, str]:
            raise ValueError("app-boom")

        with pytest.raises(RuntimeError, match="^c2-cleanup-boom$") as exc_info:
            await app_chain(
                dict(base_scope, path="/chain", raw_path=b"/chain"), receive, send
            )
        assert isinstance(exc_info.value.__context__, ValueError)
        assert seen_in_d1_chain == [("RuntimeError", "ValueError")]

        # 3. PEP 479: StopAsyncIteration raised in endpoint is NOT suppressed
        app_stop = FastAPI()

        async def s1() -> AsyncGenerator[int, None]:
            yield 1

        async def s2(v: Annotated[int, Depends(s1)]) -> AsyncGenerator[int, None]:
            yield v

        @app_stop.get("/stop")
        async def ep_stop(v: Annotated[int, Depends(s2)]) -> dict[str, int]:
            raise StopAsyncIteration("endpoint-stop")

        with pytest.raises(StopAsyncIteration, match="endpoint-stop"):
            await app_stop(
                dict(base_scope, path="/stop", raw_path=b"/stop"), receive, send
            )

        # 4. Zero-yield in dep2 still unwinds dep1 and exits cleanup_scope cleanly
        z1_closed = False
        app_zero = FastAPI()

        async def z1() -> AsyncGenerator[int, None]:
            nonlocal z1_closed
            try:
                yield 1
            finally:
                z1_closed = True

        async def z2(v: Annotated[int, Depends(z1)]) -> AsyncGenerator[int, None]:
            if False:
                yield v

        @app_zero.get("/zero")
        async def ep_zero(v: Annotated[int, Depends(z2)]) -> dict[str, int]:
            return {"v": v}

        with pytest.raises(RuntimeError, match="^generator didn't yield$"):
            await app_zero(
                dict(base_scope, path="/zero", raw_path=b"/zero"), receive, send
            )
        assert z1_closed is True

        # 5. Two-yield in dep2 calls aclose() and passes RuntimeError to dep1
        t1_saw: list[str] = []
        t2_closed = False
        app_two = FastAPI()

        async def t1() -> AsyncGenerator[int, None]:
            try:
                yield 1
            except RuntimeError as e:
                t1_saw.append(str(e))
                raise

        async def t2(v: Annotated[int, Depends(t1)]) -> AsyncGenerator[int, None]:
            nonlocal t2_closed
            try:
                yield v
                yield v + 1
            finally:
                t2_closed = True

        @app_two.get("/two")
        async def ep_two(v: Annotated[int, Depends(t2)]) -> dict[str, int]:
            return {"v": v}

        with pytest.raises(RuntimeError, match="^generator didn't stop$"):
            await app_two(
                dict(base_scope, path="/two", raw_path=b"/two"), receive, send
            )
        assert t2_closed is True
        assert t1_saw == ["generator didn't stop"]

    anyio.run(_run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_pr53_batch_cancellation_shielding_and_case_a(backend: str) -> None:
    async def _run() -> None:
        # 1. Outer cancel during endpoint: BOTH batched deps run shielded cleanup!
        cleaned: list[str] = []
        outer_ref: list[CancelScope] = []
        app = FastAPI()

        async def d1() -> AsyncGenerator[str, None]:
            try:
                yield "d1"
            finally:
                await checkpoint()
                cleaned.append("d1")

        async def d2(v: Annotated[str, Depends(d1)]) -> AsyncGenerator[str, None]:
            try:
                yield v
            finally:
                await checkpoint()
                cleaned.append("d2")

        @app.get("/cancel")
        async def ep(v: Annotated[str, Depends(d2)]) -> dict[str, str]:
            outer_ref[0].cancel()
            await checkpoint()
            return {"v": v}

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        base_scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/cancel",
            "raw_path": b"/cancel",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        with CancelScope() as outer:
            outer_ref.append(outer)
            await app(dict(base_scope), receive, send)
        assert outer.cancelled_caught is True
        assert cleaned == ["d2", "d1"]

        # 2. Case A: unsuppressed app exception + outer cancel inside dep2 teardown
        #    MUST propagate app KeyError (not masked by checkpoint_if_cancelled).
        case_a_cleaned: list[str] = []
        outer2_ref: list[CancelScope] = []
        app_a = FastAPI()

        async def a1() -> AsyncGenerator[str, None]:
            try:
                yield "a1"
            finally:
                await checkpoint()
                case_a_cleaned.append("a1")

        async def a2(v: Annotated[str, Depends(a1)]) -> AsyncGenerator[str, None]:
            try:
                yield v
            finally:
                outer2_ref[0].cancel()
                await checkpoint()
                case_a_cleaned.append("a2")

        @app_a.get("/case-a")
        async def ep_a(v: Annotated[str, Depends(a2)]) -> dict[str, str]:
            raise KeyError("must-not-be-masked")

        with CancelScope() as outer2:
            outer2_ref.append(outer2)
            with pytest.raises(KeyError, match="must-not-be-masked"):
                await app_a(
                    dict(base_scope, path="/case-a", raw_path=b"/case-a"),
                    receive,
                    send,
                )
        assert case_a_cleaned == ["a2", "a1"]

        # 3. Suppressed exception + outer cancel inside dep2 triggers checkpoint before dep1!
        sup_events: list[str] = []
        outer3_ref: list[CancelScope] = []
        app_s = FastAPI()

        async def s1() -> AsyncGenerator[str, None]:
            try:
                yield "s1"
            except BaseException as exc:
                sup_events.append(f"s1:exc:{type(exc).__name__}")
                await checkpoint()
                sup_events.append("s1:shielded-done")
                raise

        async def s2(v: Annotated[str, Depends(s1)]) -> AsyncGenerator[str, None]:
            try:
                yield v
            except ValueError:
                outer3_ref[0].cancel()
                await checkpoint()
                sup_events.append("s2:suppressed")

        @app_s.get("/sup-cancel")
        async def ep_s(v: Annotated[str, Depends(s2)]) -> dict[str, str]:
            raise ValueError("to-suppress")

        with CancelScope() as outer3:
            outer3_ref.append(outer3)
            await app_s(
                dict(base_scope, path="/sup-cancel", raw_path=b"/sup-cancel"),
                receive,
                send,
            )
        assert outer3.cancelled_caught is True
        assert sup_events[0] == "s2:suppressed"
        assert sup_events[-1] == "s1:shielded-done"

    anyio.run(_run, backend=backend)


def test_pr53_batch_monkeypatch_transparency_including_mid_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.concurrency as concurrency_mod

    app = FastAPI()
    enter_calls: list[str] = []
    orig_enter = AsyncExitStack.enter_async_context

    async def dep1() -> AsyncGenerator[str, None]:
        yield "d1"

    async def dep2(v: Annotated[str, Depends(dep1)]) -> AsyncGenerator[str, None]:
        yield f"{v}+d2"

    @app.get("/mp")
    async def ep(v: Annotated[str, Depends(dep2)]) -> dict[str, str]:
        return {"v": v}

    client = TestClient(app)
    # Warm fast batched path
    assert client.get("/mp").json() == {"v": "d1+d2"}

    # 1. Patch checkpoint_if_cancelled -> MUST be called ONCE per batched async yield dep (2x!)
    cp_hits: list[bool] = []
    orig_cp = concurrency_mod.checkpoint_if_cancelled

    async def spy_cp() -> None:
        cp_hits.append(True)
        await orig_cp()

    with monkeypatch.context() as mp:
        mp.setattr(concurrency_mod, "checkpoint_if_cancelled", spy_cp)
        assert client.get("/mp").json() == {"v": "d1+d2"}
    assert len(cp_hits) == 2

    # 2. Patch AsyncExitStack.enter_async_context mid-request inside dep1 -> dep2 observes it!
    app_mid = FastAPI()
    mid_active = False

    async def spy_enter(self: AsyncExitStack, cm: Any) -> Any:
        enter_calls.append(type(cm).__name__)
        return await orig_enter(self, cm)

    async def m1() -> AsyncGenerator[str, None]:
        nonlocal mid_active
        if mid_active:
            monkeypatch.setattr(AsyncExitStack, "enter_async_context", spy_enter)
        yield "m1"

    async def m2(v: Annotated[str, Depends(m1)]) -> AsyncGenerator[str, None]:
        yield f"{v}+m2"

    @app_mid.get("/mid")
    async def ep_mid(v: Annotated[str, Depends(m2)]) -> dict[str, str]:
        return {"v": v}

    client_mid = TestClient(app_mid)
    assert client_mid.get("/mid").json() == {"v": "m1+m2"}
    mid_active = True
    try:
        assert client_mid.get("/mid").json() == {"v": "m1+m2"}
        assert enter_calls == ["_DirectAsyncGenCM"]
    finally:
        monkeypatch.undo()

    # 3. Patch dep_utils.asynccontextmanager -> observed cleanly
    acm_hits: list[str] = []
    orig_acm = dep_utils.asynccontextmanager

    def spy_acm(fn: Any) -> Any:
        acm_hits.append(fn.__name__)
        return orig_acm(fn)

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "asynccontextmanager", spy_acm)
        assert client.get("/mp").json() == {"v": "d1+d2"}
    assert acm_hits == ["dep1", "dep2"]


def test_pr53_batch_zero_refcycles_under_gc_disable() -> None:
    class _Resource:
        pass

    async def _run() -> None:
        batch_ids: list[int] = []
        res_refs: list[weakref.ReferenceType[Any]] = []

        async def d1() -> AsyncGenerator[_Resource, None]:
            r = _Resource()
            res_refs.append(weakref.ref(r))
            yield r

        async def d2(
            r1: Annotated[_Resource, Depends(d1)],
        ) -> AsyncGenerator[_Resource, None]:
            r = _Resource()
            res_refs.append(weakref.ref(r))
            yield r

        async def d3(
            r2: Annotated[_Resource, Depends(d2)],
        ) -> AsyncGenerator[_Resource, None]:
            r = _Resource()
            res_refs.append(weakref.ref(r))
            yield r

        app = FastAPI()

        @app.get("/gc")
        async def ep(
            request: Request,
            r3: Annotated[_Resource, Depends(d3)],
        ) -> dict[str, bool]:
            req_stack: Any = request.scope["fastapi_inner_astack"]
            for _, cb in req_stack._exit_callbacks:
                self_obj = getattr(cb, "__self__", None)
                if isinstance(self_obj, _DirectAsyncGenBatch):
                    batch_ids.append(id(self_obj))
            return {"ok": r3 is not None}

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/gc",
            "raw_path": b"/gc",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        # Warm compiled plan
        await app(dict(scope), receive, send)
        batch_ids.clear()
        res_refs.clear()

        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            await app(dict(scope), receive, send)
            assert len(batch_ids) == 1
            assert len(res_refs) == 3
            assert all(ref() is None for ref in res_refs)
            live_batches = [
                o for o in gc.get_objects() if isinstance(o, _DirectAsyncGenBatch)
            ]
            assert live_batches == []
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_run, backend="asyncio")


@pytest.mark.parametrize("dep_scope", ["request", "function"])
def test_pr53_active_outer_except_preserves_teardown_exception_context(
    dep_scope: Literal["function", "request"],
) -> None:
    class OuterError(RuntimeError):
        pass

    class Dep2Error(RuntimeError):
        pass

    class Dep1Error(RuntimeError):
        pass

    app = FastAPI()

    async def d1() -> AsyncGenerator[str, None]:
        caught = False
        try:
            yield "d1"
        except Dep2Error:
            caught = True
        if caught:
            raise Dep1Error("d1-after-d2")

    async def d2(
        v: Annotated[str, Depends(d1, scope=dep_scope)],
    ) -> AsyncGenerator[str, None]:
        try:
            yield f"{v}+d2"
        finally:
            raise Dep2Error("d2-boom")

    @app.get("/outer-exc")
    async def ep(v: Annotated[str, Depends(d2, scope=dep_scope)]) -> dict[str, str]:
        return {"v": v}

    async def _run() -> None:
        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/outer-exc",
            "raw_path": b"/outer-exc",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        try:
            raise OuterError("outer-active")
        except OuterError:
            with pytest.raises(Dep1Error) as exc_info:
                await app(dict(scope), receive, send)
        assert isinstance(exc_info.value.__context__, Dep2Error)
        assert str(exc_info.value.__context__) == "d2-boom"

    anyio.run(_run, backend="asyncio")


@pytest.mark.parametrize("dep_scope", ["request", "function"])
def test_pr53_late_callback_teardown_exception_context_matches_stdlib_exit_stack(
    dep_scope: Literal["function", "request"],
) -> None:
    class Dep2Error(RuntimeError):
        pass

    class LateError(RuntimeError):
        pass

    class Dep1Error(RuntimeError):
        pass

    stack_key = (
        "fastapi_function_astack" if dep_scope == "function" else "fastapi_inner_astack"
    )

    def _chain(exc: BaseException) -> list[str]:
        out: list[str] = []
        cur: BaseException | None = exc
        while cur is not None:
            out.append(f"{type(cur).__name__}({cur})")
            cur = cur.__context__
        return out

    # Case 1: d2 registers late callback raising LateError, then d2 raises Dep2Error.
    app1 = FastAPI()

    async def c1_d1() -> AsyncGenerator[str, None]:
        yield "d1"

    async def c1_d2(
        request: Request,
        v: Annotated[str, Depends(c1_d1, scope=dep_scope)],
    ) -> AsyncGenerator[str, None]:
        try:
            yield f"{v}+d2"
        finally:

            def _late() -> None:
                raise LateError("late")

            request.scope[stack_key].callback(_late)
            raise Dep2Error("d2")

    @app1.get("/late-plain")
    async def ep1(
        v: Annotated[str, Depends(c1_d2, scope=dep_scope)],
    ) -> dict[str, str]:
        return {"v": v}

    # Case 2: same, plus d1 catches LateError, exits except, and raises Dep1Error.
    app2 = FastAPI()

    async def c2_d1() -> AsyncGenerator[str, None]:
        caught = False
        try:
            yield "d1"
        except LateError:
            caught = True
        if caught:
            raise Dep1Error("d1-after-late")

    async def c2_d2(
        request: Request,
        v: Annotated[str, Depends(c2_d1, scope=dep_scope)],
    ) -> AsyncGenerator[str, None]:
        try:
            yield f"{v}+d2"
        finally:

            def _late() -> None:
                raise LateError("late-boom")

            request.scope[stack_key].callback(_late)
            raise Dep2Error("d2-boom")

    @app2.get("/late-caught")
    async def ep2(
        v: Annotated[str, Depends(c2_d2, scope=dep_scope)],
    ) -> dict[str, str]:
        return {"v": v}

    async def _run() -> None:
        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        base_scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }
        with pytest.raises(LateError) as exc1:
            await app1(
                dict(base_scope, path="/late-plain", raw_path=b"/late-plain"),
                receive,
                send,
            )
        assert _chain(exc1.value) == ["LateError(late)"]

        with pytest.raises(Dep1Error) as exc2:
            await app2(
                dict(base_scope, path="/late-caught", raw_path=b"/late-caught"),
                receive,
                send,
            )
        assert _chain(exc2.value) == ["Dep1Error(d1-after-late)"]

    anyio.run(_run, backend="asyncio")


def test_pr53_pop_all_mid_plan_and_pre_yield_does_not_leak_async_yield_deps() -> None:
    # 1. Mid-plan pop_all() between two contiguous pure-positional async yield deps
    events_mid: list[str] = []
    popped_stacks_mid: list[AsyncExitStack] = []
    app_mid = FastAPI()

    async def md1() -> AsyncGenerator[str, None]:
        events_mid.append("d1:enter")
        try:
            yield "d1"
        finally:
            events_mid.append("d1:exit")

    async def mid_popper(
        request: Request,
        v1: Annotated[str, Depends(md1)],
    ) -> str:
        events_mid.append("mid:pop")
        popped_stacks_mid.append(request.scope["fastapi_inner_astack"].pop_all())
        return v1

    async def md2(v1: Annotated[str, Depends(mid_popper)]) -> AsyncGenerator[str, None]:
        events_mid.append("d2:enter")
        try:
            yield f"{v1}+d2"
        finally:
            events_mid.append("d2:exit")

    @app_mid.get("/mid-pop")
    async def ep_mid(v: Annotated[str, Depends(md2)]) -> dict[str, str]:
        events_mid.append("ep")
        return {"v": v}

    # 2. Pre-yield pop_all() inside an async yield dep itself
    events_pre: list[str] = []
    popped_stacks_pre: list[AsyncExitStack] = []
    app_pre = FastAPI()

    async def pre_dep(request: Request) -> AsyncGenerator[str, None]:
        events_pre.append("d:before-pop")
        popped_stacks_pre.append(request.scope["fastapi_inner_astack"].pop_all())
        try:
            yield "ok"
        finally:
            events_pre.append("d:exit")

    @app_pre.get("/pre-pop")
    async def ep_pre(v: Annotated[str, Depends(pre_dep)]) -> dict[str, str]:
        events_pre.append("ep")
        return {"v": v}

    # 3. Direct _solve_generator path (non-compiled plan via dependency_overrides) pre-yield pop_all()
    events_ov: list[str] = []
    popped_stacks_ov: list[AsyncExitStack] = []
    app_ov = FastAPI()

    async def orig_dep() -> str:
        return "orig"

    async def ov_dep(request: Request) -> AsyncGenerator[str, None]:
        events_ov.append("ov:before-pop")
        popped_stacks_ov.append(request.scope["fastapi_inner_astack"].pop_all())
        try:
            yield "ov"
        finally:
            events_ov.append("ov:exit")

    @app_ov.get("/ov-pop")
    async def ep_ov(v: Annotated[str, Depends(orig_dep)]) -> dict[str, str]:
        events_ov.append("ep")
        return {"v": v}

    app_ov.dependency_overrides[orig_dep] = ov_dep

    async def _run() -> None:
        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        base_scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
        }

        await app_mid(
            dict(base_scope, path="/mid-pop", raw_path=b"/mid-pop"), receive, send
        )
        assert events_mid == ["d1:enter", "mid:pop", "d2:enter", "ep", "d2:exit"]
        assert len(popped_stacks_mid) == 1
        await popped_stacks_mid[0].aclose()
        assert events_mid == [
            "d1:enter",
            "mid:pop",
            "d2:enter",
            "ep",
            "d2:exit",
            "d1:exit",
        ]

        await app_pre(
            dict(base_scope, path="/pre-pop", raw_path=b"/pre-pop"), receive, send
        )
        assert events_pre == ["d:before-pop", "ep", "d:exit"]
        assert len(popped_stacks_pre) == 1
        await popped_stacks_pre[0].aclose()

        await app_ov(
            dict(base_scope, path="/ov-pop", raw_path=b"/ov-pop"), receive, send
        )
        assert events_ov == ["ov:before-pop", "ep", "ov:exit"]
        assert len(popped_stacks_ov) == 1
        await popped_stacks_ov[0].aclose()

    anyio.run(_run, backend="asyncio")
