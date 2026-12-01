"""PR #60 Step 0 semantic-lock test suite: Fast BackgroundTasks, scope="function" Batching & Compiled use_cache=False DI.

Locks exact pre-PR#60 behavior BEFORE any production edits across:
1. `BackgroundTasks.add_task` callable matrix (plain async/sync def, bound async/sync methods,
   `functools.partial`, callable classes with async/sync `__call__`, and `inspect.markcoroutinefunction`).
2. `BackgroundTasks` monkeypatch, subclass, empty-tasks `__call__` spy, dynamic task append during
   execution, and dynamic telemetry activation between tasks.
3. Strict execution ordering (`scope="function"` yield -> HTTP response send -> `BackgroundTasks` ->
   `scope="request"` yield) combined with `Response` DI headers.
4. Multi-step `scope="function"` `fn_batch` LIFO teardown, exception suppression across yields,
   interleaved manual `push_async_callback` on `function_stack`, mid-plan bailout into `scope="request"`
   yield without `CancelScope` exit-order errors, and Trio backend parity.
5. `use_cache=False` first-writer-wins & DAG parity (2x `use_cache=False` yields, mixed
   `use_cache=False`/`True` ordering, shared `use_cache=True` child under `use_cache=False` parents,
   `use_cache=False` child under `use_cache=True` parent, mid-request `dependency_overrides` mutation,
   and failure teardown).
6. Lazy `Request` omission error parity on `BackgroundTasks` / `Response`-only routes (`HTTPException`,
   `ResponseValidationError` with `endpoint_ctx`, unhandled `ValueError`).
"""

import asyncio
import cProfile
import functools
import inspect
import sys
from collections.abc import AsyncIterator, MutableMapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Literal

import anyio
import fastapi.background as bg_mod
import fastapi.concurrency as concurrency_mod
import fastapi.dependencies.utils as dep_utils_mod
import fastapi.routing as routing_mod
import fastapi.telemetry._api as telemetry_api
import pytest
import starlette.background as starlette_bg
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Request, Response
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


async def _run_asgi(
    app: Any,
    path: str,
    *,
    method: str = "GET",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    events_log: list[str] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: MutableMapping[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": list(headers) if headers is not None else [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    status_code = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def _send(message: MutableMapping[str, Any]) -> None:
        nonlocal status_code, resp_headers
        msg_type = message["type"]
        if msg_type == "http.response.start":
            status_code = int(message["status"])
            resp_headers = list(message["headers"])
        elif msg_type == "http.response.body":
            chunk = message.get("body", b"")
            if chunk:
                chunks.append(bytes(chunk))
            if not message.get("more_body", False) and events_log is not None:
                events_log.append("http_send")

    await app(scope, _receive, _send)
    return status_code, resp_headers, b"".join(chunks)


def _header_dict(headers: list[tuple[bytes, bytes]]) -> dict[bytes, bytes]:
    return {k.lower(): v for k, v in headers}


class _ItemOut(BaseModel):
    item_id: int = Field(serialization_alias="itemId")
    tag: str


def test_pr60_background_tasks_add_task_callable_matrix() -> None:
    """Lock BackgroundTasks.add_task callable detection and execution across all callable types."""

    async def _scenario() -> None:
        ran: list[str] = []

        async def _plain_async(a: int, *, k: str = "") -> None:
            ran.append(f"plain_async:{a}:{k}")

        def _plain_sync(a: int, *, k: str = "") -> None:
            ran.append(f"plain_sync:{a}:{k}")

        class _Receiver:
            async def bound_async(self, x: str) -> None:
                ran.append(f"bound_async:{x}")

            def bound_sync(self, x: str) -> None:
                ran.append(f"bound_sync:{x}")

        class _AsyncCallableObj:
            async def __call__(self, x: str) -> None:
                ran.append(f"async_obj:{x}")

        class _SyncCallableObj:
            def __call__(self, x: str) -> None:
                ran.append(f"sync_obj:{x}")

        def _marked_coro(x: str) -> Any:
            async def _inner() -> None:
                ran.append(f"marked_coro:{x}")

            return _inner()

        if sys.version_info >= (3, 12):
            inspect.markcoroutinefunction(_marked_coro)

        recv = _Receiver()
        p_async = functools.partial(_plain_async, 10)
        p_sync = functools.partial(_plain_sync, 20)
        async_obj = _AsyncCallableObj()
        sync_obj = _SyncCallableObj()

        app = FastAPI()

        @app.get("/bg-matrix", response_model=_ItemOut)
        async def _ep_matrix(bg: BackgroundTasks) -> _ItemOut:
            bg.add_task(_plain_async, 1, k="a")
            bg.add_task(_plain_sync, 2, k="s")
            bg.add_task(recv.bound_async, "ba")
            bg.add_task(recv.bound_sync, "bs")
            bg.add_task(p_async, k="pa")
            bg.add_task(p_sync, k="ps")
            bg.add_task(async_obj, "ao")
            bg.add_task(sync_obj, "so")
            if sys.version_info >= (3, 12):
                bg.add_task(_marked_coro, "mc")

            expected_async = [True, False, True, False, True, False, True, False]
            if sys.version_info >= (3, 12):
                expected_async.append(True)
            assert len(bg.tasks) == len(expected_async)
            for task, exp_is_async in zip(bg.tasks, expected_async, strict=True):
                assert type(task) is starlette_bg.BackgroundTask
                assert task.is_async is exp_is_async
            return _ItemOut(item_id=9, tag="matrix")

        for _ in range(2):
            ran.clear()
            st, _, body = await _run_asgi(app, "/bg-matrix")
            assert st == 200 and body == b'{"itemId":9,"tag":"matrix"}'
            expected_ran = [
                "plain_async:1:a",
                "plain_sync:2:s",
                "bound_async:ba",
                "bound_sync:bs",
                "plain_async:10:pa",
                "plain_sync:20:ps",
                "async_obj:ao",
                "sync_obj:so",
            ]
            if sys.version_info >= (3, 12):
                expected_ran.append("marked_coro:mc")
            assert ran == expected_ran

    asyncio.run(_scenario())


def test_pr60_background_tasks_monkeypatch_subclass_and_dynamic_telemetry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock BackgroundTasks monkeypatches, subclasses, dynamic append, and mid-run telemetry."""

    async def _scenario() -> None:
        ran: list[str] = []

        async def _a1() -> None:
            ran.append("a1")

        def _s1() -> None:
            ran.append("s1")

        app = FastAPI()

        @app.get("/bg-empty")
        async def _ep_empty(bg: BackgroundTasks) -> dict[str, int]:
            _ = bg
            return {"n": 0}

        @app.get("/bg-both")
        async def _ep_both(bg: BackgroundTasks) -> dict[str, int]:
            bg.add_task(_a1)
            bg.add_task(_s1)
            return {"n": 2}

        @app.get("/bg-append")
        async def _ep_append(bg: BackgroundTasks) -> dict[str, int]:
            async def _t2() -> None:
                ran.append("t2")

            async def _t1() -> None:
                ran.append("t1")
                bg.add_task(_t2)

            bg.add_task(_t1)
            return {"n": 1}

        # Warm all routes
        assert (await _run_asgi(app, "/bg-empty"))[0] == 200
        assert (await _run_asgi(app, "/bg-both"))[0] == 200
        ran.clear()
        assert (await _run_asgi(app, "/bg-append"))[0] == 200
        assert ran == ["t1", "t2"]

        # 2A: Monkeypatch BackgroundTasks.__call__ even on empty BackgroundTasks route
        bg_call_hits = 0
        orig_bg_call = BackgroundTasks.__call__

        async def _spy_bg_call(self: BackgroundTasks) -> None:
            nonlocal bg_call_hits
            bg_call_hits += 1
            await orig_bg_call(self)

        with monkeypatch.context() as mp:
            mp.setattr(BackgroundTasks, "__call__", _spy_bg_call)
            assert (await _run_asgi(app, "/bg-empty"))[0] == 200
            assert bg_call_hits == 1

        # 2B: Monkeypatch starlette.background.BackgroundTask
        bt_inits = 0
        orig_bt = starlette_bg.BackgroundTask

        class _SpyBT(orig_bt):
            def __init__(self, *a: Any, **kw: Any) -> None:
                nonlocal bt_inits
                bt_inits += 1
                super().__init__(*a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_bg, "BackgroundTask", _SpyBT)
            ran.clear()
            assert (await _run_asgi(app, "/bg-both"))[0] == 200
            assert bt_inits == 2 and ran == ["a1", "s1"]

        # 2C: Monkeypatch starlette.background.is_async_callable
        iac_hits = 0
        orig_iac = starlette_bg.is_async_callable

        def _spy_iac(obj: Any) -> bool:
            nonlocal iac_hits
            iac_hits += 1
            return orig_iac(obj)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_bg, "is_async_callable", _spy_iac)
            ran.clear()
            assert (await _run_asgi(app, "/bg-both"))[0] == 200
            assert iac_hits == 2 and ran == ["a1", "s1"]

        # 2D: Monkeypatch starlette.background.run_in_threadpool
        rit_hits = 0
        orig_rit = starlette_bg.run_in_threadpool

        async def _spy_rit(func: Any, *a: Any, **kw: Any) -> Any:
            nonlocal rit_hits
            rit_hits += 1
            return await orig_rit(func, *a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_bg, "run_in_threadpool", _spy_rit)
            ran.clear()
            assert (await _run_asgi(app, "/bg-both"))[0] == 200
            assert rit_hits == 1 and ran == ["a1", "s1"]

        # 2E: Custom BackgroundTasks subclass overriding add_task & __call__
        sub_events: list[str] = []

        class _CustomBG(BackgroundTasks):
            def add_task(self, func: Any, *args: Any, **kwargs: Any) -> None:
                sub_events.append("sub_add")
                super().add_task(func, *args, **kwargs)

            async def __call__(self) -> None:
                sub_events.append("sub_call")
                await super().__call__()

        cbg = _CustomBG()
        cbg.add_task(_a1)
        ran.clear()
        await cbg()
        assert sub_events == ["sub_add", "sub_call"] and ran == ["a1"]

        # 2F: Dynamic telemetry activation during task 1 triggers _operation for task 2
        op_names: list[str] = []

        @contextmanager
        def _spy_operation(*, name: str, function: Any = None, **kw: Any) -> Any:
            op_names.append(name)
            yield

        app_tel = FastAPI()

        @app_tel.get("/bg-tel")
        async def _ep_tel(bg: BackgroundTasks) -> dict[str, int]:
            async def _task2() -> None:
                ran.append("tel_t2")

            async def _task1() -> None:
                ran.append("tel_t1")
                telemetry_api._active_telemetry_count += 1

            bg.add_task(_task1)
            bg.add_task(_task2)
            return {"ok": 1}

        orig_tel_count = telemetry_api._active_telemetry_count
        try:
            with monkeypatch.context() as mp:
                mp.setattr(bg_mod, "_operation", _spy_operation)
                ran.clear()
                assert (await _run_asgi(app_tel, "/bg-tel"))[0] == 200
                assert ran == ["tel_t1", "tel_t2"]
                assert op_names == ["background_task"]
        finally:
            telemetry_api._active_telemetry_count = orig_tel_count

    asyncio.run(_scenario())


def test_pr60_canonical_teardown_ordering_fn_send_bg_req() -> None:
    """Lock strict execution ordering: fn_yield -> http_send -> BackgroundTasks -> req_yield."""

    async def _scenario() -> None:
        log: list[str] = []

        async def _fn_dep(bg: BackgroundTasks) -> AsyncIterator[str]:
            log.append("fn_enter")
            bg.add_task(_bg1)
            try:
                yield "fn"
            finally:
                log.append("fn_exit")

        async def _req_dep(resp: Response) -> AsyncIterator[str]:
            log.append("req_enter")
            resp.headers["X-Trace"] = "canonical"
            try:
                yield "req"
            finally:
                log.append("req_exit")

        async def _bg1() -> None:
            log.append("bg1")

        async def _bg2() -> None:
            log.append("bg2")

        app = FastAPI()

        @app.get("/order", response_model=_ItemOut)
        async def _ep_order(
            bg: BackgroundTasks,
            f: str = Depends(_fn_dep, scope="function"),
            r: str = Depends(_req_dep, scope="request"),
        ) -> _ItemOut:
            log.append("ep")
            bg.add_task(_bg2)
            return _ItemOut(item_id=7, tag=f"{f}+{r}")

        for _ in range(3):
            log.clear()
            st, hdrs, body = await _run_asgi(app, "/order", events_log=log)
            assert st == 200 and body == b'{"itemId":7,"tag":"fn+req"}'
            assert _header_dict(hdrs)[b"x-trace"] == b"canonical"
            assert log == [
                "fn_enter",
                "req_enter",
                "ep",
                "fn_exit",
                "http_send",
                "bg1",
                "bg2",
                "req_exit",
            ]

    asyncio.run(_scenario())


def test_pr60_function_scope_batch_lifo_suppression_bailout_and_trio() -> None:
    """Lock multi-step scope='function' batch LIFO, suppression, manual callback, bailout & Trio."""

    async def _scenario() -> None:
        log: list[str] = []

        async def _f1() -> AsyncIterator[str]:
            log.append("enter:f1")
            try:
                yield "f1"
            finally:
                log.append("exit:f1")

        async def _f2(a: str = Depends(_f1, scope="function")) -> AsyncIterator[str]:
            log.append("enter:f2")
            try:
                yield f"{a}+f2"
            except ValueError:
                log.append("suppress:f2")
            finally:
                log.append("exit:f2")

        async def _f3(b: str = Depends(_f2, scope="function")) -> AsyncIterator[str]:
            log.append("enter:f3")
            try:
                yield f"{b}+f3"
            finally:
                log.append("exit:f3")

        app = FastAPI()

        @app.get("/fn3", response_model=_ItemOut)
        async def _ep_fn3(
            v: str = Depends(_f3, scope="function"), fail: int = 0
        ) -> _ItemOut:
            log.append("ep")
            if fail == 1:
                raise HTTPException(status_code=418, detail="fn-teapot")
            return _ItemOut(item_id=3, tag=v)

        # 4A: Normal 3-deep function-scope LIFO (cold + warm)
        for _ in range(3):
            log.clear()
            st, _, body = await _run_asgi(app, "/fn3", events_log=log)
            assert st == 200 and body == b'{"itemId":3,"tag":"f1+f2+f3"}'
            assert log == [
                "enter:f1",
                "enter:f2",
                "enter:f3",
                "ep",
                "exit:f3",
                "exit:f2",
                "exit:f1",
                "http_send",
            ]

        # 4B: Exception raised in endpoint propagates cleanly through f3 -> f2 -> f1 before 418 send
        log.clear()
        st, _, _ = await _run_asgi(app, "/fn3", query_string=b"fail=1", events_log=log)
        assert st == 418
        assert log == [
            "enter:f1",
            "enter:f2",
            "enter:f3",
            "ep",
            "exit:f3",
            "exit:f2",
            "exit:f1",
            "http_send",
        ]

        # 4C: Interleaved manual push_async_callback onto fastapi_function_astack
        man_log: list[str] = []
        app_man = FastAPI()

        async def _mf1(req: Request) -> AsyncIterator[str]:
            man_log.append("enter:mf1")
            try:
                yield "mf1"
            finally:
                man_log.append("exit:mf1")

        async def _push_fn_cb(
            req: Request, v: str = Depends(_mf1, scope="function")
        ) -> str:
            async def _cb() -> None:
                man_log.append("exit:manual_fn_cb")

            req.scope["fastapi_function_astack"].push_async_callback(_cb)
            man_log.append("pushed:manual_fn_cb")
            return v

        async def _mf2(
            v: str = Depends(_push_fn_cb, scope="function"),
        ) -> AsyncIterator[str]:
            man_log.append("enter:mf2")
            try:
                yield f"{v}+mf2"
            finally:
                man_log.append("exit:mf2")

        @app_man.get("/fn-manual")
        async def _ep_fn_manual(
            v: str = Depends(_mf2, scope="function"),
        ) -> dict[str, str]:
            man_log.append("ep")
            return {"v": v}

        for _ in range(2):
            man_log.clear()
            st, _, b = await _run_asgi(app_man, "/fn-manual")
            assert st == 200 and b == b'{"v":"mf1+mf2"}'
            assert man_log == [
                "enter:mf1",
                "pushed:manual_fn_cb",
                "enter:mf2",
                "ep",
                "exit:mf2",
                "exit:manual_fn_cb",
                "exit:mf1",
            ]

        # 4D: Mid-plan override mutation inside function-scoped yield -> bailout into request yield
        # Must NOT trigger AnyIO CancelScope exit-order RuntimeError!
        bail_log: list[str] = []
        app_bail = FastAPI()

        async def _req_orig() -> AsyncIterator[str]:
            bail_log.append("enter:req_orig")
            try:
                yield "orig"
            finally:
                bail_log.append("exit:req_orig")

        async def _req_alt() -> AsyncIterator[str]:
            bail_log.append("enter:req_alt")
            try:
                yield "alt"
            finally:
                bail_log.append("exit:req_alt")

        async def _fn_mutator() -> AsyncIterator[str]:
            bail_log.append("enter:fn_mut")
            app_bail.dependency_overrides[_req_orig] = _req_alt
            try:
                yield "mut"
            finally:
                bail_log.append("exit:fn_mut")

        @app_bail.get("/fn-bailout")
        async def _ep_bail(
            f: str = Depends(_fn_mutator, scope="function"),
            r: str = Depends(_req_orig, scope="request"),
        ) -> dict[str, str]:
            bail_log.append("ep")
            return {"f": f, "r": r}

        try:
            for _ in range(2):
                app_bail.dependency_overrides.clear()
                bail_log.clear()
                st, _, b = await _run_asgi(app_bail, "/fn-bailout", events_log=bail_log)
                assert st == 200 and b == b'{"f":"mut","r":"alt"}'
                assert bail_log == [
                    "enter:fn_mut",
                    "enter:req_alt",
                    "ep",
                    "exit:fn_mut",
                    "http_send",
                    "exit:req_alt",
                ]
        finally:
            app_bail.dependency_overrides.clear()

    asyncio.run(_scenario())

    # 4E: Trio backend parity on fn_3 + bg_yield_fn
    async def _trio_scenario() -> None:
        trio_log: list[str] = []

        async def _tf1() -> AsyncIterator[str]:
            trio_log.append("t_enter:1")
            try:
                yield "1"
            finally:
                trio_log.append("t_exit:1")

        async def _tf2(
            bg: BackgroundTasks, a: str = Depends(_tf1, scope="function")
        ) -> AsyncIterator[str]:
            trio_log.append("t_enter:2")

            async def _tbg() -> None:
                trio_log.append("t_bg")

            bg.add_task(_tbg)
            try:
                yield f"{a}+2"
            finally:
                trio_log.append("t_exit:2")

        app_trio = FastAPI()

        @app_trio.get("/trio-fn", response_model=_ItemOut)
        async def _ep_trio(v: str = Depends(_tf2, scope="function")) -> _ItemOut:
            trio_log.append("t_ep")
            return _ItemOut(item_id=1, tag=v)

        for _ in range(2):
            trio_log.clear()
            st, _, b = await _run_asgi(app_trio, "/trio-fn", events_log=trio_log)
            assert st == 200 and b == b'{"itemId":1,"tag":"1+2"}'
            assert trio_log == [
                "t_enter:1",
                "t_enter:2",
                "t_ep",
                "t_exit:2",
                "t_exit:1",
                "http_send",
                "t_bg",
            ]

    anyio.run(_trio_scenario, backend="trio")


def test_pr60_use_cache_false_first_writer_wins_and_dag_parity() -> None:
    """Lock use_cache=False first-writer-wins, LIFO yield teardown, shared DAG, and overrides."""

    async def _scenario() -> None:
        # 5A: 2x use_cache=False async yield deps -> fresh values + LIFO teardown
        y_log: list[str] = []
        y_counter = 0

        async def _counter_gen() -> AsyncIterator[int]:
            nonlocal y_counter
            y_counter += 1
            val = y_counter
            y_log.append(f"enter:{val}")
            try:
                yield val
            finally:
                y_log.append(f"exit:{val}")

        app_a = FastAPI()

        @app_a.get("/nocache-y2")
        async def _ep_y2(
            a: int = Depends(_counter_gen, use_cache=False),
            b: int = Depends(_counter_gen, use_cache=False),
        ) -> dict[str, int]:
            y_log.append(f"ep:{a}:{b}")
            return {"a": a, "b": b}

        for expected_base in (0, 2):
            y_log.clear()
            st, _, body = await _run_asgi(app_a, "/nocache-y2")
            v1, v2 = expected_base + 1, expected_base + 2
            assert st == 200 and body == f'{{"a":{v1},"b":{v2}}}'.encode("ascii")
            assert y_log == [
                f"enter:{v1}",
                f"enter:{v2}",
                f"ep:{v1}:{v2}",
                f"exit:{v2}",
                f"exit:{v1}",
            ]

        # 5B & 5C: First-writer-wins invariant for mixed use_cache=False / True
        c_val = 0

        async def _counter() -> int:
            nonlocal c_val
            c_val += 1
            return c_val

        app_fw = FastAPI()

        @app_fw.get("/f-f-t")
        async def _ep_fft(
            x1: int = Depends(_counter, use_cache=False),
            x2: int = Depends(_counter, use_cache=False),
            x3: int = Depends(_counter, use_cache=True),
        ) -> dict[str, int]:
            return {"x1": x1, "x2": x2, "x3": x3}

        @app_fw.get("/t-f-t")
        async def _ep_tft(
            x1: int = Depends(_counter, use_cache=True),
            x2: int = Depends(_counter, use_cache=False),
            x3: int = Depends(_counter, use_cache=True),
        ) -> dict[str, int]:
            return {"x1": x1, "x2": x2, "x3": x3}

        for _ in range(2):
            c_val = 0
            st, _, b = await _run_asgi(app_fw, "/f-f-t")
            assert st == 200 and b == b'{"x1":1,"x2":2,"x3":1}'

            c_val = 0
            st, _, b = await _run_asgi(app_fw, "/t-f-t")
            assert st == 200 and b == b'{"x1":1,"x2":2,"x3":1}'

        # 5D & 5E: Shared use_cache=True child under 2x use_cache=False parents,
        # and use_cache=False child under cached parent referenced twice.
        child_calls = 0
        parent_calls = 0

        async def _child() -> int:
            nonlocal child_calls
            child_calls += 1
            return child_calls

        async def _parent_with_cached_child(
            ch: int = Depends(_child, use_cache=True),
        ) -> str:
            nonlocal parent_calls
            parent_calls += 1
            return f"p{parent_calls}-c{ch}"

        async def _parent_with_uncached_child(
            ch: int = Depends(_child, use_cache=False),
        ) -> str:
            nonlocal parent_calls
            parent_calls += 1
            return f"p{parent_calls}-c{ch}"

        app_dag = FastAPI()

        @app_dag.get("/dag-uncached-parents")
        async def _ep_dag1(
            p1: str = Depends(_parent_with_cached_child, use_cache=False),
            p2: str = Depends(_parent_with_cached_child, use_cache=False),
        ) -> dict[str, str]:
            return {"p1": p1, "p2": p2}

        @app_dag.get("/dag-cached-parents")
        async def _ep_dag2(
            p1: str = Depends(_parent_with_uncached_child, use_cache=True),
            p2: str = Depends(_parent_with_uncached_child, use_cache=True),
        ) -> dict[str, str]:
            return {"p1": p1, "p2": p2}

        for _ in range(2):
            child_calls = 0
            parent_calls = 0
            st, _, b = await _run_asgi(app_dag, "/dag-uncached-parents")
            assert st == 200 and b == b'{"p1":"p1-c1","p2":"p2-c1"}'
            assert child_calls == 1 and parent_calls == 2

            child_calls = 0
            parent_calls = 0
            st, _, b = await _run_asgi(app_dag, "/dag-cached-parents")
            assert st == 200 and b == b'{"p1":"p1-c1","p2":"p1-c1"}'
            # Upstream FastAPI solves a cached parent's uncached child before
            # hitting dependency_cache for the parent itself.
            assert child_calls == 2 and parent_calls == 1

        # 5F: Dynamic dependency_overrides mutated inside use_cache=False #1
        app_ov = FastAPI()
        ov_count = 0

        async def _alt_dep() -> str:
            return "alt"

        async def _mut_dep() -> str:
            nonlocal ov_count
            ov_count += 1
            if ov_count == 1:
                app_ov.dependency_overrides[_mut_dep] = _alt_dep
                return "first"
            return "unexpected"

        @app_ov.get("/ov-nocache")
        async def _ep_ov(
            a: str = Depends(_mut_dep, use_cache=False),
            b: str = Depends(_mut_dep, use_cache=False),
            c: str = Depends(_mut_dep, use_cache=True),
        ) -> dict[str, str]:
            return {"a": a, "b": b, "c": c}

        try:
            for _ in range(2):
                app_ov.dependency_overrides.clear()
                ov_count = 0
                st, _, b = await _run_asgi(app_ov, "/ov-nocache")
                assert st == 200 and b == b'{"a":"first","b":"alt","c":"first"}'
        finally:
            app_ov.dependency_overrides.clear()

        # 5G: use_cache=False yield #1 succeeds, yield #2 raises before yielding -> #1 tears down
        fail_log: list[str] = []
        fail_idx = 0

        async def _fail_on_second() -> AsyncIterator[int]:
            nonlocal fail_idx
            fail_idx += 1
            n = fail_idx
            fail_log.append(f"enter:{n}")
            if n == 2:
                raise HTTPException(status_code=409, detail="second-failed")
            try:
                yield n
            except HTTPException:
                fail_log.append(f"caught_409:{n}")
                raise
            finally:
                fail_log.append(f"exit:{n}")

        app_fail = FastAPI()

        @app_fail.get("/fail-second")
        async def _ep_fail2(
            a: int = Depends(_fail_on_second, use_cache=False),
            b: int = Depends(_fail_on_second, use_cache=False),
        ) -> dict[str, int]:
            return {"a": a, "b": b}

        for _ in range(2):
            fail_log.clear()
            fail_idx = 0
            st, _, _ = await _run_asgi(app_fail, "/fail-second")
            assert st == 409
            assert fail_log == ["enter:1", "enter:2", "caught_409:1", "exit:1"]

    asyncio.run(_scenario())


def test_pr60_lazy_request_omission_error_parity_on_bg_and_response_routes() -> None:
    """Lock HTTPException, ResponseValidationError.endpoint_ctx, and custom handler Request parity."""

    async def _scenario() -> None:
        seen_paths: list[str] = []
        app = FastAPI()

        @app.exception_handler(ValueError)
        async def _handle_val_err(request: Request, exc: ValueError) -> JSONResponse:
            seen_paths.append(request.url.path)
            return JSONResponse({"err": str(exc)}, status_code=422)

        @app.get("/bg-http-exc")
        async def _ep_http_exc(bg: BackgroundTasks) -> dict[str, int]:
            _ = bg
            raise HTTPException(status_code=403, detail="denied")

        @app.get("/bg-resp-val-err", response_model=_ItemOut)
        async def _ep_resp_val_err(bg: BackgroundTasks, resp: Response) -> Any:
            _ = bg
            resp.headers["X-Test"] = "1"
            return {"item_id": "not-an-int", "tag": "bad"}

        @app.get("/bg-val-err")
        async def _ep_val_err(bg: BackgroundTasks) -> dict[str, int]:
            _ = bg
            raise ValueError("boom-bg")

        # 6A: HTTPException
        st, _, b = await _run_asgi(app, "/bg-http-exc")
        assert st == 403 and b == b'{"detail":"denied"}'

        # 6B: ResponseValidationError carries exact endpoint_ctx
        with pytest.raises(ResponseValidationError) as exc_info:
            await _run_asgi(app, "/bg-resp-val-err")
        assert exc_info.value.endpoint_ctx is not None
        assert exc_info.value.endpoint_ctx.get("path") == "GET /bg-resp-val-err"

        # 6C: Custom exception handler receives real Request
        st, _, b = await _run_asgi(app, "/bg-val-err")
        assert st == 422 and b == b'{"err":"boom-bg"}'
        assert seen_paths == ["/bg-val-err"]

    asyncio.run(_scenario())


def test_pr60_cprofile_verifies_fast_bg_fn_batch_and_compiled_nocache() -> None:
    """Structural lock: zero cellvars on hot functions + cProfile call counts on all 3 PR #60 pillars."""
    # 7A: Zero cellvars invariant across all hot dispatch / DI / BG / batch functions
    assert FastAPI.__call__.__code__.co_cellvars == ()
    assert routing_mod._FusedAPIRouteApp.__call__.__code__.co_cellvars == ()
    assert routing_mod._FusedAPIRouteApp._call_from_fastapi.__code__.co_cellvars == ()
    assert (
        routing_mod._FusedAPIRouteApp._call_streaming_from_fastapi.__code__.co_cellvars
        == ()
    )
    assert dep_utils_mod._execute_compiled_plan.__code__.co_cellvars == ()
    assert dep_utils_mod._execute_compiled_plan_sync.__code__.co_cellvars == ()
    assert BackgroundTasks.add_task.__code__.co_cellvars == ()
    assert BackgroundTasks.__call__.__code__.co_cellvars == ()
    assert (
        concurrency_mod._DirectAsyncGenBatch._try_exit_empty_scope_sync.__code__.co_cellvars
        == ()
    )

    async def _scenario() -> None:
        bg_hits = 0
        nocache_hits = 0

        async def _noop_bg(v: int) -> None:
            nonlocal bg_hits
            bg_hits += v

        async def _fn_y1() -> AsyncIterator[int]:
            yield 1

        async def _fn_y2(
            a: int = Depends(_fn_y1, scope="function"),
        ) -> AsyncIterator[int]:
            yield a + 1

        async def _fn_y3(
            b: int = Depends(_fn_y2, scope="function"),
        ) -> AsyncIterator[int]:
            yield b + 1

        async def _nc_yield() -> AsyncIterator[int]:
            nonlocal nocache_hits
            nocache_hits += 1
            yield nocache_hits

        app = FastAPI()

        @app.get("/bg-empty")
        async def _ep_bg_empty(bg: BackgroundTasks) -> dict[str, int]:
            _ = bg
            return {"ok": 1}

        @app.get("/bg-3async")
        async def _ep_bg_3async(bg: BackgroundTasks) -> dict[str, int]:
            bg.add_task(_noop_bg, 1)
            bg.add_task(_noop_bg, 2)
            bg.add_task(_noop_bg, 3)
            return {"ok": 3}

        @app.get("/bg-resp-di", response_model=_ItemOut)
        async def _ep_bg_resp_di(bg: BackgroundTasks, resp: Response) -> _ItemOut:
            resp.headers["X-Fast"] = "1"
            bg.add_task(_noop_bg, 1)
            return _ItemOut(item_id=7, tag="fast")

        @app.get("/fn-3")
        async def _ep_fn3(v: int = Depends(_fn_y3, scope="function")) -> dict[str, int]:
            return {"v": v}

        @app.get("/nocache-y")
        async def _ep_nocache_y(
            a: int = Depends(_nc_yield, use_cache=False, scope="function"),
            b: int = Depends(_nc_yield, use_cache=False, scope="function"),
        ) -> dict[str, int]:
            return {"s": a + b}

        async def _profile_path(path: str, n: int = 30) -> dict[tuple[str, str], int]:
            # Warm route compilation
            for _ in range(3):
                st, _, _ = await _run_asgi(app, path)
                assert st == 200
            prof = cProfile.Profile()
            prof.enable()
            for _ in range(n):
                st, _, _ = await _run_asgi(app, path)
                assert st == 200
            prof.disable()
            counts: dict[tuple[str, str], int] = {}
            for entry in prof.getstats():
                code = entry.code
                if isinstance(code, str):
                    continue
                fn_name = code.co_filename.replace("\\", "/")
                short_file = fn_name.rsplit("/", 1)[-1]
                key = (short_file, code.co_qualname)
                counts[key] = counts.get(key, 0) + entry.callcount
            return counts

        # 7B: bg-empty -> zero BackgroundTasks.__call__, zero Request construction, zero _extract_pos_call_args
        c_empty = await _profile_path("/bg-empty", 30)
        assert c_empty.get(("background.py", "BackgroundTasks.__call__"), 0) == 0
        assert c_empty.get(("requests.py", "Request.__init__"), 0) == 0
        assert c_empty.get(("routing.py", "_create_request_obj"), 0) == 0
        assert c_empty.get(("utils.py", "_extract_pos_call_args"), 0) == 0

        # 7C: bg-3async -> zero BackgroundTask.__init__ / __call__ / is_async_callable, zero Request construction
        bg_before = bg_hits
        c_bg3 = await _profile_path("/bg-3async", 30)
        # 3 warmup + 30 measured, each adds 1+2+3=6
        assert bg_hits - bg_before == 33 * 6
        assert c_bg3.get(("background.py", "BackgroundTask.__init__"), 0) == 0
        assert c_bg3.get(("background.py", "BackgroundTask.__call__"), 0) == 0
        assert c_bg3.get(("_utils.py", "is_async_callable"), 0) == 0
        assert c_bg3.get(("requests.py", "Request.__init__"), 0) == 0
        assert c_bg3.get(("routing.py", "_create_request_obj"), 0) == 0
        assert c_bg3.get(("utils.py", "_extract_pos_call_args"), 0) == 0

        # 7D: bg-resp-di -> zero Request construction, zero _extract_pos_call_args
        c_resp = await _profile_path("/bg-resp-di", 30)
        assert c_resp.get(("requests.py", "Request.__init__"), 0) == 0
        assert c_resp.get(("routing.py", "_create_request_obj"), 0) == 0
        assert c_resp.get(("utils.py", "_extract_pos_call_args"), 0) == 0

        # 7E: fn-3 -> 1 prepare, 1 commit, 1 _aexit_fast_no_exc (fn_batch), 1 _try_exit_empty_scope_sync (root_batch) per req
        c_fn3 = await _profile_path("/fn-3", 30)
        assert c_fn3.get(("concurrency.py", "_prepare_direct_async_gen_batch"), 0) == 30
        assert c_fn3.get(("concurrency.py", "_commit_direct_async_gen_batch"), 0) == 30
        assert (
            c_fn3.get(("concurrency.py", "_DirectAsyncGenBatch._aexit_fast_no_exc"), 0)
            == 30
        )
        assert (
            c_fn3.get(
                ("concurrency.py", "_DirectAsyncGenBatch._try_exit_empty_scope_sync"),
                0,
            )
            == 30
        )

        # 7F: nocache-y -> compiled plan runs (zero solve_dependencies), 1 prepare, 1 _aexit_fast_no_exc, 1 sync root exit
        nc_before = nocache_hits
        c_nc = await _profile_path("/nocache-y", 30)
        assert nocache_hits - nc_before == 33 * 2
        assert c_nc.get(("utils.py", "solve_dependencies"), 0) == 0
        assert c_nc.get(("concurrency.py", "_prepare_direct_async_gen_batch"), 0) == 30
        assert (
            c_nc.get(("concurrency.py", "_DirectAsyncGenBatch._aexit_fast_no_exc"), 0)
            == 30
        )
        assert (
            c_nc.get(
                ("concurrency.py", "_DirectAsyncGenBatch._try_exit_empty_scope_sync"),
                0,
            )
            == 30
        )

    asyncio.run(_scenario())


def test_pr60_gate2_pass1_adversarial_edge_cases() -> None:
    """Lock all Gate-2 Pass-1 adversarial findings (descriptor, ContextVar scope, eval order, synthetic DAG)."""

    async def _scenario() -> None:
        # 8A: Class-level `BackgroundTasks.tasks` data descriptor must NOT be bypassed in add_task
        # and must be evaluated strictly ONCE during response send (never twice on non-empty BG).
        reads: list[str] = []

        def _get_tasks(self: Any) -> list[Any]:
            reads.append("get")
            return self.__dict__["tasks"]

        def _set_tasks(self: Any, value: Any) -> None:
            self.__dict__["tasks"] = value

        ran: list[int] = []

        async def _task_fn(x: int) -> None:
            ran.append(x)

        app_desc = FastAPI()

        @app_desc.get("/desc-nonempty")
        async def _ep_desc_nonempty(bg: BackgroundTasks) -> dict[str, int]:
            bg.add_task(_task_fn, 7)
            return {"ok": 1}

        @app_desc.get("/desc-empty")
        async def _ep_desc_empty(bg: BackgroundTasks) -> dict[str, int]:
            _ = bg
            return {"ok": 0}

        # Warm routes first
        st, _, _ = await _run_asgi(app_desc, "/desc-nonempty")
        assert st == 200
        st, _, _ = await _run_asgi(app_desc, "/desc-empty")
        assert st == 200

        bg_cls: Any = BackgroundTasks
        bg_cls.tasks = property(_get_tasks, _set_tasks)
        try:
            # Direct add_task must invoke descriptor
            reads.clear()
            bg_direct = BackgroundTasks()
            bg_direct.add_task(_task_fn, 1)
            assert reads == ["get"]

            # Non-empty route: 1 read in add_task + strictly 1 read in __call__ (NOT 2!)
            reads.clear()
            ran.clear()
            st, _, _ = await _run_asgi(app_desc, "/desc-nonempty")
            assert st == 200 and ran == [7]
            assert reads == ["get", "get"]

            # Empty route: strictly 1 read in __call__ (not bypassed by empty-BG skip!)
            reads.clear()
            st, _, _ = await _run_asgi(app_desc, "/desc-empty")
            assert st == 200
            assert reads == ["get"]
        finally:
            del bg_cls.tasks

        # 8B: ContextVar-held ASGI scope clears `fastapi_async_cleanup_scopes` mid-plan
        # on a route with `exposes_connection_to_user == False` (both req & fn scopes).
        scope_var: ContextVar[dict[str, Any]] = ContextVar("pr60_scope_var")

        async def _run_ctx_mut(dep_scope: Literal["request", "function"]) -> None:
            seen_scopes: list[Any] = []
            app_ctx = FastAPI()

            async def _gen1() -> AsyncIterator[int]:
                cs_map = scope_var.get().get("fastapi_async_cleanup_scopes", {})
                seen_scopes.append(next(iter(cs_map.values()), None))
                yield 1

            async def _mutator() -> str:
                cs_map = scope_var.get().get("fastapi_async_cleanup_scopes")
                if cs_map is not None:
                    cs_map.clear()
                return "mut"

            async def _gen2(m: str = Depends(_mutator)) -> AsyncIterator[int]:
                _ = m
                cs_map = scope_var.get().get("fastapi_async_cleanup_scopes", {})
                seen_scopes.append(next(iter(cs_map.values()), None))
                yield 2

            @app_ctx.get("/ctx-mut")
            async def _ep_ctx_mut(
                a: int = Depends(_gen1, scope=dep_scope),
                b: int = Depends(_gen2, scope=dep_scope),
            ) -> dict[str, int]:
                return {"a": a, "b": b}

            for _ in range(2):
                seen_scopes.clear()
                req_scope: dict[str, Any] = {
                    "type": "http",
                    "asgi": {"version": "3.0", "spec_version": "2.3"},
                    "http_version": "1.1",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/ctx-mut",
                    "raw_path": b"/ctx-mut",
                    "query_string": b"",
                    "root_path": "",
                    "headers": [],
                    "client": ("127.0.0.1", 12345),
                    "server": ("testserver", 80),
                }

                async def _recv() -> dict[str, Any]:
                    return {"type": "http.request", "body": b"", "more_body": False}

                st_code = 0

                async def _send(msg: MutableMapping[str, Any]) -> None:
                    nonlocal st_code
                    if msg["type"] == "http.response.start":
                        st_code = int(msg["status"])

                tok = scope_var.set(req_scope)
                try:
                    await app_ctx(req_scope, _recv, _send)
                finally:
                    scope_var.reset(tok)
                assert st_code == 200
                assert len(seen_scopes) == 2
                assert seen_scopes[0] is not None
                assert seen_scopes[1] is not None
                assert seen_scopes[1] is not seen_scopes[0]

        await _run_ctx_mut("request")
        await _run_ctx_mut("function")

        # 8C: BackgroundTasks.__call__ evaluates task.func -> task.args -> task.kwargs left-to-right
        task_missing = starlette_bg.BackgroundTask(_task_fn, 1)
        del task_missing.func
        del task_missing.kwargs
        bg_missing = BackgroundTasks([task_missing])
        with pytest.raises(AttributeError, match="func"):
            await bg_missing()

        # 8D: Synthetic Dependant sharing cache_key with mismatched descendant use_cache=False
        async def _leaf() -> int:
            return 1

        async def _parent(x: int = Depends(_leaf)) -> int:
            return x

        d1 = dep_utils_mod.get_dependant(path="/syn", call=_parent, name="p1")
        d2 = dep_utils_mod.get_dependant(path="/syn", call=_parent, name="p2")
        d2.dependencies[0].use_cache = False
        root_syn = dep_utils_mod.Dependant(
            path="/syn", call=lambda p1, p2: (p1, p2), dependencies=[d1, d2]
        )
        assert dep_utils_mod._compile_solve_plan(root_syn, None) is None

    asyncio.run(_scenario())
