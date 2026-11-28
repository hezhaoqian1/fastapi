"""Deterministic red-to-green regression tests for Surprise Audit Round 2 (4 hazards).

Covers:
1. Hazard #1 (`fastapi/concurrency.py`): `_ThreadpoolContextManager.__aenter__`
   cancelled while worker thread is blocked in `__enter__` MUST clean up via
   `__exit__` and still propagate `CancelledError` (while `__enter__` errors and
   pre-cancellation skip `__exit__`).
2. Hazard #2 (`fastapi/dependencies/utils.py`, `fastapi/routing.py`):
   `@functools.wraps`-decorated sync `yield` dependencies (including
   `max_concurrency=1`) and decorated sync streaming endpoints (SSE, JSONL,
   raw `StreamingResponse`) MUST run their wrapper bodies off the asyncio event
   loop thread.
3. Hazard #3 (`fastapi/_compat/v2.py`): OpenAPI 3.1 schema generation under
   `separate_input_output_schemas=False` MUST preserve `@computed_field` for
   Pydantic dataclasses inside `list`, `Optional`, `dict`, `Union`, nested
   `BaseModel`, PEP 695 `TypeAliasType`, and self-referential recursive
   dataclasses without infinite recursion.
4. Hazard #4 (`fastapi/dependencies/utils.py`): Multipart file upload sent to a
   `Form()` `Json[list[...]]` parameter (bare or inside a Form `BaseModel`)
   MUST return HTTP 422 (never HTTP 500 `TypeError`), while preserving optional
   empty-string `Form()` handling.
"""

import asyncio
import dataclasses
import functools
import sys
import threading
import types
from collections.abc import AsyncIterator, Callable, Iterator, MutableMapping
from contextlib import AbstractContextManager, contextmanager
from typing import Annotated, Any, Generic, TypeVar, cast

import anyio
import anyio.to_thread
import httpx
import pydantic
import pytest
import typing_extensions
from fastapi import Depends, FastAPI, Form
from fastapi._compat.v2 import _core_schema_has_computed_fields
from fastapi.concurrency import contextmanager_in_threadpool
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field, GetCoreSchemaHandler, Json, computed_field
from pydantic_core import core_schema
from typing_extensions import TypeAliasType

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

# ---------------------------------------------------------------------------
# Module-scope Models & Dataclasses for Hazard #3 (OpenAPI @computed_field)
# ---------------------------------------------------------------------------


@pydantic.dataclasses.dataclass
class ItemDC:
    price: int
    qty: int

    @computed_field
    @property
    def total(self) -> int:
        return self.price * self.qty


@pydantic.dataclasses.dataclass
class OtherDC:
    code: str

    @computed_field
    @property
    def upper_code(self) -> str:
        return self.code.upper()


class WrapperModel(BaseModel):
    single: ItemDC
    many: list[ItemDC]


class ModelWithComputedField(BaseModel):
    x: int

    @computed_field
    @property
    def doubled(self) -> int:
        return self.x * 2


AliasModel = TypeAliasType("AliasModel", ModelWithComputedField)
AliasDC = TypeAliasType("AliasDC", ItemDC)


@pydantic.dataclasses.dataclass
class TreeNodeDC:
    name: str
    children: list["TreeNodeDC"] = Field(default_factory=list)

    @computed_field
    @property
    def child_count(self) -> int:
        return len(self.children)


pydantic.dataclasses.rebuild_dataclass(cast(Any, TreeNodeDC))

_T = TypeVar("_T")


class ExtTypedDict(typing_extensions.TypedDict):
    item: ItemDC


class ForwardRefTypedDict(typing_extensions.TypedDict):
    item: "ItemDC"


class GenericBoxTD(typing_extensions.TypedDict, Generic[_T]):
    tag: _T
    item: ItemDC


@pydantic.dataclasses.dataclass
class PlainPydanticBaseDC:
    base_val: int


@dataclasses.dataclass
class StdlibSubWithOwnCF(PlainPydanticBaseDC):
    extra: int

    @computed_field
    @property
    def combined(self) -> int:
        return self.base_val + self.extra


@dataclasses.dataclass
class StdlibSubWithNestedField(PlainPydanticBaseDC):
    item: ItemDC


@dataclasses.dataclass
class StdlibSubInheritingCF(ItemDC):
    note: str


class ModelNamedComputedFields(BaseModel):
    type: str
    computed_fields: list[str]


class ModelNamedCoreSchemaMetaKeys(BaseModel):
    metadata: ItemDC
    default: ItemDC
    expected: ItemDC


class _CustomErrorContextMeta:
    def __get_pydantic_core_schema__(
        self, source: Any, handler: GetCoreSchemaHandler
    ) -> core_schema.CoreSchema:
        return core_schema.custom_error_schema(
            handler(source),
            custom_error_type="custom_val_err",
            custom_error_message="invalid",
            custom_error_context={
                "type": "model-fields",
                "computed_fields": ["not_real"],
            },
        )


class ModelWithCustomErrorContext(BaseModel):
    x: Annotated[int, _CustomErrorContextMeta()]


# ---------------------------------------------------------------------------
# Hazard #1: _ThreadpoolContextManager.__aenter__ Disconnect / Cancel Leak
# ---------------------------------------------------------------------------


def test_threadpool_cm_cancel_while_blocked_in_enter_cleans_up_and_propagates_cancel() -> (
    None
):
    entered_thread = threading.Event()
    release_thread = threading.Event()
    body_entered: list[str] = []
    closed: list[bool] = []

    @contextmanager
    def blocking_sync_cm() -> Iterator[str]:
        entered_thread.set()
        assert release_thread.wait(timeout=5.0)
        try:
            yield "conn"
        finally:
            closed.append(True)

    async def _run() -> bool:
        inner_scope = anyio.CancelScope()

        async def _worker() -> None:
            with inner_scope:
                async with contextmanager_in_threadpool(blocking_sync_cm()) as val:
                    body_entered.append(val)

        async def _canceller() -> None:
            assert await anyio.to_thread.run_sync(entered_thread.wait, 5.0)
            inner_scope.cancel()
            release_thread.set()

        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(_worker)
                tg.start_soon(_canceller)
        finally:
            release_thread.set()
        return inner_scope.cancelled_caught

    cancelled_caught = anyio.run(_run, backend="asyncio")
    assert cancelled_caught is True
    assert body_entered == []
    assert closed == [True]


def test_threadpool_cm_enter_error_and_pre_cancel_do_not_call_exit() -> None:
    class FailingEnterCM(AbstractContextManager[str]):
        def __init__(self) -> None:
            self.enter_calls = 0
            self.exit_calls = 0

        def __enter__(self) -> str:
            self.enter_calls += 1
            raise RuntimeError("setup-boom")

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.exit_calls += 1
            return False

    class NeverEnterCM(AbstractContextManager[str]):
        def __init__(self) -> None:
            self.enter_calls = 0
            self.exit_calls = 0

        def __enter__(self) -> str:
            self.enter_calls += 1
            return "never"

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.exit_calls += 1
            return False

    pre_yield_finally: list[bool] = []

    @contextmanager
    def gen_raises_before_yield() -> Iterator[str]:
        should_raise = True
        try:
            if should_raise:
                raise RuntimeError("gen-setup-boom")
            yield "never"
        finally:
            pre_yield_finally.append(True)

    async def _run() -> None:
        # 1) Custom CM raising in __enter__ never calls __exit__
        failing_cm = FailingEnterCM()
        with pytest.raises(RuntimeError, match="setup-boom"):
            async with contextmanager_in_threadpool(failing_cm):
                raise AssertionError("body must not run")
        assert failing_cm.enter_calls == 1
        assert failing_cm.exit_calls == 0

        # 2) @contextmanager raising before yield runs pre-yield finally once (no double close)
        with pytest.raises(RuntimeError, match="gen-setup-boom"):
            async with contextmanager_in_threadpool(gen_raises_before_yield()):
                raise AssertionError("body must not run")
        assert pre_yield_finally == [True]

        # 3) Cancelled BEFORE entering worker thread -> neither __enter__ nor __exit__ runs
        never_cm = NeverEnterCM()
        with anyio.CancelScope() as pre_cancelled:
            pre_cancelled.cancel()
            async with contextmanager_in_threadpool(never_cm):
                raise AssertionError("body must not run")
        assert pre_cancelled.cancelled_caught is True
        assert never_cm.enter_calls == 0
        assert never_cm.exit_calls == 0

    anyio.run(_run, backend="asyncio")


def test_fastapi_sync_yield_dep_cancel_during_setup_cleans_up_resource() -> None:
    app = FastAPI()
    entered_thread = threading.Event()
    release_thread = threading.Event()
    endpoint_ran: list[str] = []
    closed: list[bool] = []

    def blocking_sync_yield_dep() -> Iterator[str]:
        entered_thread.set()
        assert release_thread.wait(timeout=5.0)
        try:
            yield "db-conn"
        finally:
            closed.append(True)

    @app.get("/slow-setup")
    async def slow_setup(
        conn: Annotated[str, Depends(blocking_sync_yield_dep)],
    ) -> dict[str, str]:
        endpoint_ran.append(conn)
        return {"conn": conn}

    async def _run() -> bool:
        req_scope = anyio.CancelScope()
        asgi_scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/slow-setup",
            "raw_path": b"/slow-setup",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }

        async def receive() -> MutableMapping[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(_message: MutableMapping[str, Any]) -> None:
            return None

        async def _drive_request() -> None:
            with req_scope:
                await app(asgi_scope, receive, send)

        async def _cancel_mid_setup() -> None:
            assert await anyio.to_thread.run_sync(entered_thread.wait, 5.0)
            req_scope.cancel()
            release_thread.set()

        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(_drive_request)
                tg.start_soon(_cancel_mid_setup)
        finally:
            release_thread.set()
        return req_scope.cancelled_caught

    cancelled_caught = anyio.run(_run, backend="asyncio")
    assert cancelled_caught is True
    assert endpoint_ran == []
    assert closed == [True]


def test_raw_asyncio_task_cancel_while_blocked_in_sync_yield_dep_enter_cleans_up() -> (
    None
):
    def _run_case(decorated: bool) -> None:
        app = FastAPI()
        entered_thread = threading.Event()
        release_thread = threading.Event()
        cleanup_done = threading.Event()
        endpoint_ran: list[str] = []
        cleaned: list[bool] = []

        def blocking_sync_dep() -> Iterator[str]:
            entered_thread.set()
            assert release_thread.wait(timeout=5.0)
            try:
                yield "db-conn"
            finally:
                cleaned.append(True)
                cleanup_done.set()

        if decorated:

            @functools.wraps(blocking_sync_dep)
            def wrapped_dep() -> Iterator[str]:
                return blocking_sync_dep()

            dep: Callable[[], Iterator[str]] = wrapped_dep
        else:
            dep = blocking_sync_dep

        @app.get("/raw-cancel")
        async def raw_cancel_endpoint(
            conn: Annotated[str, Depends(dep)],
        ) -> dict[str, str]:
            endpoint_ran.append(conn)
            return {"conn": conn}

        async def _run() -> None:
            asgi_scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/raw-cancel",
                "raw_path": b"/raw-cancel",
                "query_string": b"",
                "root_path": "",
                "headers": [(b"host", b"testserver")],
                "client": ("127.0.0.1", 50000),
                "server": ("testserver", 80),
                "state": {},
            }

            async def receive() -> MutableMapping[str, Any]:
                return {"type": "http.request", "body": b"", "more_body": False}

            async def send(_message: MutableMapping[str, Any]) -> None:
                return None

            task = asyncio.create_task(app(asgi_scope, receive, send))
            try:
                assert await asyncio.to_thread(entered_thread.wait, 5.0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                # Worker is still blocked in __enter__(); unblocking it now
                # must unwind __exit__ deterministically on the worker thread.
                release_thread.set()
                assert await asyncio.to_thread(cleanup_done.wait, 5.0)
            finally:
                release_thread.set()

        asyncio.run(_run())
        assert endpoint_ran == []
        assert cleaned == [True]

    for decorated in (False, True):
        _run_case(decorated)


def test_raw_asyncio_task_cancel_after_enter_completed_runs_threadpool_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.concurrency as fastapi_concurrency

    def _run_case(decorated: bool) -> None:
        cleaned: list[bool] = []
        endpoint_ran: list[str] = []
        exit_helper_calls: list[bool] = []
        real_exit_helper = fastapi_concurrency._exit_contextmanager_in_threadpool

        async def _spy_exit_helper(*args: Any, **kwargs: Any) -> bool:
            exit_helper_calls.append(True)
            return await real_exit_helper(*args, **kwargs)

        async def _cancel_at_checkpoint() -> None:
            current = asyncio.current_task()
            assert current is not None
            current.cancel()
            await asyncio.sleep(0)

        monkeypatch.setattr(
            fastapi_concurrency, "_exit_contextmanager_in_threadpool", _spy_exit_helper
        )
        monkeypatch.setattr(
            fastapi_concurrency, "checkpoint_if_cancelled", _cancel_at_checkpoint
        )

        app = FastAPI()

        def sync_dep() -> Iterator[str]:
            try:
                yield "conn"
            finally:
                cleaned.append(True)

        if decorated:

            @functools.wraps(sync_dep)
            def wrapped_dep() -> Iterator[str]:
                return sync_dep()

            dep: Callable[[], Iterator[str]] = wrapped_dep
        else:
            dep = sync_dep

        @app.get("/post-enter-cancel")
        async def post_enter_cancel_endpoint(
            conn: Annotated[str, Depends(dep)],
        ) -> dict[str, str]:
            endpoint_ran.append(conn)
            return {"conn": conn}

        async def _run() -> None:
            asgi_scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/post-enter-cancel",
                "raw_path": b"/post-enter-cancel",
                "query_string": b"",
                "root_path": "",
                "headers": [(b"host", b"testserver")],
                "client": ("127.0.0.1", 50000),
                "server": ("testserver", 80),
                "state": {},
            }

            async def receive() -> MutableMapping[str, Any]:
                return {"type": "http.request", "body": b"", "more_body": False}

            async def send(_message: MutableMapping[str, Any]) -> None:
                return None

            task = asyncio.create_task(app(asgi_scope, receive, send))
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(_run())
        assert endpoint_ran == []
        assert cleaned == [True]
        assert exit_helper_calls == [True]

    for decorated in (False, True):
        _run_case(decorated)


# ---------------------------------------------------------------------------
# Hazard #2: Decorated Sync Yield Dep & Decorated Sync Streaming Off-Loop
# ---------------------------------------------------------------------------


def test_decorated_sync_yield_dep_runs_off_event_loop_with_concurrent_ping() -> None:
    app = FastAPI()
    wrapper_started = threading.Event()
    ping_done = threading.Event()
    cleaned: list[bool] = []
    saw_no_loop: list[bool] = []

    def off_loop_decorator(
        fn: Callable[..., Iterator[str]],
    ) -> Callable[..., Iterator[str]]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Iterator[str]:
            with pytest.raises(RuntimeError):
                asyncio.get_running_loop()
            saw_no_loop.append(True)
            wrapper_started.set()
            assert ping_done.wait(timeout=5.0)
            return fn(*args, **kwargs)

        return wrapper

    @off_loop_decorator
    def decorated_dep() -> Iterator[str]:
        try:
            yield "wrapped-conn"
        finally:
            cleaned.append(True)

    @app.get("/decorated-dep")
    async def endpoint_decorated(
        val: Annotated[str, Depends(decorated_dep)],
    ) -> dict[str, str]:
        return {"val": val}

    @app.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"pong": True}

    async def _run() -> tuple[dict[str, str], dict[str, bool]]:
        dep_result: dict[str, str] = {}
        ping_result: dict[str, bool] = {}
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def _call_dep() -> None:
                resp = await client.get("/decorated-dep")
                assert resp.status_code == 200
                dep_result.update(resp.json())

            async def _call_ping() -> None:
                assert await anyio.to_thread.run_sync(wrapper_started.wait, 5.0)
                resp = await client.get("/ping")
                assert resp.status_code == 200
                ping_result.update(resp.json())
                ping_done.set()

            try:
                async with anyio.create_task_group() as tg:
                    tg.start_soon(_call_dep)
                    tg.start_soon(_call_ping)
            finally:
                ping_done.set()
        return dep_result, ping_result

    dep_json, ping_json = anyio.run(_run, backend="asyncio")
    assert dep_json == {"val": "wrapped-conn"}
    assert ping_json == {"pong": True}
    assert saw_no_loop == [True]
    assert cleaned == [True]


def test_decorated_sync_yield_dep_honors_max_concurrency_one() -> None:
    app = FastAPI()
    lock = threading.Lock()
    state = {"active": 0, "max_active": 0, "total": 0}

    def tracking_decorator(
        fn: Callable[..., Iterator[str]],
    ) -> Callable[..., Iterator[str]]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Iterator[str]:
            with pytest.raises(RuntimeError):
                asyncio.get_running_loop()
            with lock:
                state["active"] += 1
                state["total"] += 1
                state["max_active"] = max(state["max_active"], state["active"])
            return fn(*args, **kwargs)

        return wrapper

    @tracking_decorator
    def limited_dep() -> Iterator[str]:
        try:
            yield "slot"
        finally:
            with lock:
                state["active"] -= 1

    @app.get("/limited")
    async def endpoint_limited(
        slot: Annotated[str, Depends(limited_dep, max_concurrency=1)],
    ) -> dict[str, str]:
        # Yield control several turns so sibling requests queue on the semaphore
        for _ in range(5):
            await anyio.sleep(0)
        return {"slot": slot}

    async def _run() -> list[dict[str, str]]:
        results: list[dict[str, str]] = []
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def _worker() -> None:
                resp = await client.get("/limited")
                assert resp.status_code == 200
                results.append(resp.json())

            async with anyio.create_task_group() as tg:
                for _ in range(4):
                    tg.start_soon(_worker)
        return results

    results = anyio.run(_run, backend="asyncio")
    assert len(results) == 4
    assert state["total"] == 4
    assert state["max_active"] == 1
    assert state["active"] == 0


def test_decorated_sync_streaming_sse_jsonl_and_raw_run_wrapper_off_event_loop() -> (
    None
):
    def _run_mode(mode: str) -> None:
        app = FastAPI()
        wrapper_started = threading.Event()
        ping_done = threading.Event()
        saw_no_loop: list[bool] = []
        gen_closed: list[bool] = []

        def stream_wrapper_decorator(
            fn: Callable[..., Iterator[Any]],
        ) -> Callable[..., Iterator[Any]]:
            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Iterator[Any]:
                with pytest.raises(RuntimeError):
                    asyncio.get_running_loop()
                saw_no_loop.append(True)
                wrapper_started.set()
                assert ping_done.wait(timeout=5.0)
                return fn(*args, **kwargs)

            return wrapper

        if mode == "sse":

            @app.get("/stream", response_class=EventSourceResponse)
            @stream_wrapper_decorator
            def stream_sse() -> Iterator[dict[str, int]]:
                try:
                    yield {"n": 1}
                    yield {"n": 2}
                finally:
                    gen_closed.append(True)

        elif mode == "jsonl":

            @app.get("/stream")
            @stream_wrapper_decorator
            def stream_jsonl() -> Iterator[dict[str, int]]:
                try:
                    yield {"n": 1}
                    yield {"n": 2}
                finally:
                    gen_closed.append(True)

        else:

            @app.get("/stream", response_class=StreamingResponse)
            @stream_wrapper_decorator
            def stream_raw() -> Iterator[bytes]:
                try:
                    yield b"part-1\n"
                    yield b"part-2\n"
                finally:
                    gen_closed.append(True)

        @app.get("/ping")
        async def ping() -> dict[str, bool]:
            return {"pong": True}

        async def _drive() -> tuple[bytes, dict[str, bool]]:
            stream_body = bytearray()
            ping_json: dict[str, bool] = {}
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:

                async def _call_stream() -> None:
                    resp = await client.get("/stream")
                    assert resp.status_code == 200
                    stream_body.extend(resp.content)

                async def _call_ping() -> None:
                    assert await anyio.to_thread.run_sync(wrapper_started.wait, 5.0)
                    resp = await client.get("/ping")
                    assert resp.status_code == 200
                    ping_json.update(resp.json())
                    ping_done.set()

                try:
                    async with anyio.create_task_group() as tg:
                        tg.start_soon(_call_stream)
                        tg.start_soon(_call_ping)
                finally:
                    ping_done.set()
            return bytes(stream_body), ping_json

        body, ping_json = anyio.run(_drive, backend="asyncio")
        assert ping_json == {"pong": True}
        assert saw_no_loop == [True]
        assert gen_closed == [True]
        if mode == "sse":
            assert body == b'data: {"n":1}\n\ndata: {"n":2}\n\n'
        elif mode == "jsonl":
            assert body == b'{"n":1}\n{"n":2}\n'
        else:
            assert body == b"part-1\npart-2\n"

    for mode in ("sse", "jsonl", "raw"):
        _run_mode(mode)


def test_async_gen_wrapping_sync_gen_runs_on_event_loop_not_threadpool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.routing as fastapi_routing

    threadpool_calls: list[Any] = []
    real_run_in_threadpool = fastapi_routing.run_in_threadpool

    async def _spy_run_in_threadpool(func: Any, *args: Any, **kwargs: Any) -> Any:
        threadpool_calls.append((func, args, kwargs))
        return await real_run_in_threadpool(func, *args, **kwargs)

    monkeypatch.setattr(fastapi_routing, "run_in_threadpool", _spy_run_in_threadpool)

    def _run_mode(mode: str) -> None:
        threadpool_calls.clear()
        app = FastAPI()

        def sync_template() -> Iterator[Any]:
            yield {"n": 1}  # pragma: no cover

        @functools.wraps(sync_template)
        async def async_wrapped_stream() -> AsyncIterator[Any]:
            if mode == "raw":
                yield b"chunk-1\n"
            else:
                yield {"n": 1}

        if mode == "sse":
            app.get("/stream", response_class=EventSourceResponse)(async_wrapped_stream)
        elif mode == "jsonl":
            app.get("/stream")(async_wrapped_stream)
        else:
            app.get("/stream", response_class=StreamingResponse)(async_wrapped_stream)

        async def _drive() -> bytes:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:
                resp = await client.get("/stream")
                assert resp.status_code == 200
                return resp.content

        body = anyio.run(_drive, backend="asyncio")
        assert threadpool_calls == []
        if mode == "sse":
            assert body == b'data: {"n":1}\n\n'
        elif mode == "jsonl":
            assert body == b'{"n":1}\n'
        else:
            assert body == b"chunk-1\n"

    for mode in ("sse", "jsonl", "raw"):
        _run_mode(mode)


# ---------------------------------------------------------------------------
# Hazard #3: OpenAPI 3.1 @computed_field under separate_input_output_schemas=False
# ---------------------------------------------------------------------------


def test_computed_field_pydantic_dataclass_containers_and_unions_no_schema_split() -> (
    None
):
    # Each shape runs in its OWN isolated FastAPI(separate_input_output_schemas=False)
    # instance so one working container can never mask a bug in another.

    # 1) response_model=list[ItemDC]
    app_list = FastAPI(separate_input_output_schemas=False)

    @app_list.get("/list-dc", response_model=list[ItemDC])
    def get_list_dc() -> list[ItemDC]:
        return [ItemDC(price=10, qty=3)]

    schema_list = app_list.openapi()
    assert_valid_openapi_31(schema_list)
    assert "total" in schema_list["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_list).get("/list-dc").json() == [
        {"price": 10, "qty": 3, "total": 30}
    ]

    # 2) response_model=ItemDC | None
    app_opt = FastAPI(separate_input_output_schemas=False)

    @app_opt.get("/opt-dc", response_model=ItemDC | None)
    def get_opt_dc() -> ItemDC | None:
        return ItemDC(price=5, qty=4)

    schema_opt = app_opt.openapi()
    assert_valid_openapi_31(schema_opt)
    assert "total" in schema_opt["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_opt).get("/opt-dc").json() == {
        "price": 5,
        "qty": 4,
        "total": 20,
    }

    # 3) response_model=dict[str, ItemDC]
    app_dict = FastAPI(separate_input_output_schemas=False)

    @app_dict.get("/dict-dc", response_model=dict[str, ItemDC])
    def get_dict_dc() -> dict[str, ItemDC]:
        return {"first": ItemDC(price=7, qty=2)}

    schema_dict = app_dict.openapi()
    assert_valid_openapi_31(schema_dict)
    assert "total" in schema_dict["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_dict).get("/dict-dc").json() == {
        "first": {"price": 7, "qty": 2, "total": 14}
    }

    # 4) response_model=ItemDC | OtherDC
    app_union = FastAPI(separate_input_output_schemas=False)

    @app_union.get("/union-dc", response_model=ItemDC | OtherDC)
    def get_union_dc(kind: str = "other") -> ItemDC | OtherDC:
        if kind == "item":
            return ItemDC(price=3, qty=9)
        return OtherDC(code="ab1")

    schema_union = app_union.openapi()
    assert_valid_openapi_31(schema_union)
    assert "total" in schema_union["components"]["schemas"]["ItemDC"]["properties"]
    assert (
        "upper_code" in schema_union["components"]["schemas"]["OtherDC"]["properties"]
    )
    client_union = TestClient(app_union)
    assert client_union.get("/union-dc?kind=other").json() == {
        "code": "ab1",
        "upper_code": "AB1",
    }
    assert client_union.get("/union-dc?kind=item").json() == {
        "price": 3,
        "qty": 9,
        "total": 27,
    }

    # 5) BaseModel containing ItemDC & list[ItemDC]
    app_nested = FastAPI(separate_input_output_schemas=False)

    @app_nested.get("/nested-model", response_model=WrapperModel)
    def get_nested_model() -> WrapperModel:
        return WrapperModel(
            single=ItemDC(price=4, qty=5),
            many=[ItemDC(price=2, qty=6)],
        )

    schema_nested = app_nested.openapi()
    assert_valid_openapi_31(schema_nested)
    assert "total" in schema_nested["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_nested).get("/nested-model").json() == {
        "single": {"price": 4, "qty": 5, "total": 20},
        "many": [{"price": 2, "qty": 6, "total": 12}],
    }


def test_computed_field_type_alias_type_model_and_dataclass_no_schema_split() -> None:
    # 1) TypeAliasType wrapping BaseModel with @computed_field
    app_alias_model = FastAPI(separate_input_output_schemas=False)

    @app_alias_model.get("/alias-model", response_model=AliasModel)
    def get_alias_model() -> ModelWithComputedField:
        return ModelWithComputedField(x=11)

    schema_m = app_alias_model.openapi()
    assert_valid_openapi_31(schema_m)
    assert "doubled" in schema_m["components"]["schemas"]["AliasModel"]["properties"]
    assert TestClient(app_alias_model).get("/alias-model").json() == {
        "x": 11,
        "doubled": 22,
    }

    # 2) TypeAliasType wrapping Pydantic dataclass with @computed_field
    app_alias_dc = FastAPI(separate_input_output_schemas=False)

    @app_alias_dc.get("/alias-dc", response_model=AliasDC)
    def get_alias_dc() -> ItemDC:
        return ItemDC(price=8, qty=3)

    schema_dc = app_alias_dc.openapi()
    assert_valid_openapi_31(schema_dc)
    assert "total" in schema_dc["components"]["schemas"]["AliasDC"]["properties"]
    assert TestClient(app_alias_dc).get("/alias-dc").json() == {
        "price": 8,
        "qty": 3,
        "total": 24,
    }


def test_computed_field_self_referential_recursive_dataclass_no_infinite_recursion() -> (
    None
):
    app = FastAPI(separate_input_output_schemas=False)

    @app.get("/tree", response_model=TreeNodeDC)
    def get_tree() -> TreeNodeDC:
        return TreeNodeDC(
            name="root",
            children=[TreeNodeDC(name="leaf-1"), TreeNodeDC(name="leaf-2")],
        )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    components = schema["components"]["schemas"]
    assert "child_count" in components["TreeNodeDC"]["properties"]

    client = TestClient(app)
    assert client.get("/tree").json() == {
        "name": "root",
        "child_count": 2,
        "children": [
            {"name": "leaf-1", "children": [], "child_count": 0},
            {"name": "leaf-2", "children": [], "child_count": 0},
        ],
    }


def test_computed_field_typing_extensions_generic_typeddict_and_mixed_dataclass_no_schema_split() -> (
    None
):
    # 1) typing_extensions.TypedDict containing dataclass with @computed_field
    app_ext_td = FastAPI(separate_input_output_schemas=False)

    @app_ext_td.get("/ext-td", response_model=ExtTypedDict)
    def get_ext_td() -> ExtTypedDict:
        return {"item": ItemDC(price=6, qty=5)}

    schema_ext_td = app_ext_td.openapi()
    assert_valid_openapi_31(schema_ext_td)
    assert "total" in schema_ext_td["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_ext_td).get("/ext-td").json() == {
        "item": {"price": 6, "qty": 5, "total": 30}
    }

    # 2) typing_extensions.TypedDict with string forward ref ("ItemDC")
    app_fwd_td = FastAPI(separate_input_output_schemas=False)

    @app_fwd_td.get("/fwd-td", response_model=ForwardRefTypedDict)
    def get_fwd_td() -> ForwardRefTypedDict:
        return {"item": ItemDC(price=3, qty=4)}

    schema_fwd_td = app_fwd_td.openapi()
    assert_valid_openapi_31(schema_fwd_td)
    assert "total" in schema_fwd_td["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_fwd_td).get("/fwd-td").json() == {
        "item": {"price": 3, "qty": 4, "total": 12}
    }

    # 3) Parameterized generic TypedDict[T] where non-TypeVar field holds ItemDC
    app_gen_td = FastAPI(separate_input_output_schemas=False)

    @app_gen_td.get("/gen-td", response_model=GenericBoxTD[int])
    def get_gen_td() -> GenericBoxTD[int]:
        return {"tag": 7, "item": ItemDC(price=4, qty=5)}

    schema_gen_td = app_gen_td.openapi()
    assert_valid_openapi_31(schema_gen_td)
    assert "total" in schema_gen_td["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_gen_td).get("/gen-td").json() == {
        "tag": 7,
        "item": {"price": 4, "qty": 5, "total": 20},
    }

    # 4) Stdlib @dataclass subclassing @pydantic.dataclasses.dataclass with subclass @computed_field
    app_sub_cf = FastAPI(separate_input_output_schemas=False)

    @app_sub_cf.get("/sub-cf", response_model=StdlibSubWithOwnCF)
    def get_sub_cf() -> StdlibSubWithOwnCF:
        return StdlibSubWithOwnCF(base_val=10, extra=5)

    schema_sub_cf = app_sub_cf.openapi()
    assert_valid_openapi_31(schema_sub_cf)
    assert (
        "combined"
        in schema_sub_cf["components"]["schemas"]["StdlibSubWithOwnCF"]["properties"]
    )
    assert TestClient(app_sub_cf).get("/sub-cf").json() == {
        "base_val": 10,
        "extra": 5,
        "combined": 15,
    }

    # 5) Stdlib @dataclass subclassing @pydantic.dataclasses.dataclass with subclass field holding ItemDC
    app_sub_field = FastAPI(separate_input_output_schemas=False)

    @app_sub_field.get("/sub-field", response_model=StdlibSubWithNestedField)
    def get_sub_field() -> StdlibSubWithNestedField:
        return StdlibSubWithNestedField(base_val=1, item=ItemDC(price=9, qty=2))

    schema_sub_field = app_sub_field.openapi()
    assert_valid_openapi_31(schema_sub_field)
    assert "total" in schema_sub_field["components"]["schemas"]["ItemDC"]["properties"]
    assert TestClient(app_sub_field).get("/sub-field").json() == {
        "base_val": 1,
        "item": {"price": 9, "qty": 2, "total": 18},
    }

    # 6) Stdlib @dataclass subclassing @pydantic.dataclasses.dataclass inheriting parent @computed_field
    app_sub_inherit = FastAPI(separate_input_output_schemas=False)

    @app_sub_inherit.get("/sub-inherit", response_model=StdlibSubInheritingCF)
    def get_sub_inherit() -> StdlibSubInheritingCF:
        return StdlibSubInheritingCF(price=8, qty=4, note="ok")

    schema_sub_inherit = app_sub_inherit.openapi()
    assert_valid_openapi_31(schema_sub_inherit)
    assert (
        "total"
        in schema_sub_inherit["components"]["schemas"]["StdlibSubInheritingCF"][
            "properties"
        ]
    )
    assert TestClient(app_sub_inherit).get("/sub-inherit").json() == {
        "price": 8,
        "qty": 4,
        "note": "ok",
        "total": 32,
    }

    # 7) Regular BaseModel with fields named "type" and "computed_fields" MUST NOT false-positive split
    app_no_split = FastAPI(separate_input_output_schemas=False)

    @app_no_split.post("/no-split", response_model=ModelNamedComputedFields)
    def post_no_split(payload: ModelNamedComputedFields) -> ModelNamedComputedFields:
        return payload

    schema_no_split = app_no_split.openapi()
    assert_valid_openapi_31(schema_no_split)
    component_names = set(schema_no_split["components"]["schemas"])
    assert "ModelNamedComputedFields" in component_names
    assert "ModelNamedComputedFields-Input" not in component_names
    assert "ModelNamedComputedFields-Output" not in component_names

    # 8) BaseModel with fields named "metadata", "default", "expected" holding ItemDC
    app_meta_names = FastAPI(separate_input_output_schemas=False)

    @app_meta_names.get("/meta-names", response_model=ModelNamedCoreSchemaMetaKeys)
    def get_meta_names() -> ModelNamedCoreSchemaMetaKeys:
        item = ItemDC(price=2, qty=5)
        return ModelNamedCoreSchemaMetaKeys(metadata=item, default=item, expected=item)

    schema_meta_names = app_meta_names.openapi()
    assert_valid_openapi_31(schema_meta_names)
    assert "total" in schema_meta_names["components"]["schemas"]["ItemDC"]["properties"]

    # 9) CustomErrorSchema custom_error_context MUST NOT false-positive split
    app_custom_err = FastAPI(separate_input_output_schemas=False)

    @app_custom_err.post("/custom-err", response_model=ModelWithCustomErrorContext)
    def post_custom_err(
        payload: ModelWithCustomErrorContext,
    ) -> ModelWithCustomErrorContext:
        return payload

    schema_custom_err = app_custom_err.openapi()
    assert_valid_openapi_31(schema_custom_err)
    custom_err_names = set(schema_custom_err["components"]["schemas"])
    assert "ModelWithCustomErrorContext" in custom_err_names
    assert "ModelWithCustomErrorContext-Input" not in custom_err_names
    assert "ModelWithCustomErrorContext-Output" not in custom_err_names

    # 10) TaggedUnionSchema with string tag alias "type" and "metadata" branch holding computed_fields
    tagged_choices: dict[Any, Any] = {
        "other": core_schema.int_schema(),
        "type": "other",
        "metadata": core_schema.model_fields_schema(
            fields={},
            model_name="TaggedBranch",
            computed_fields=[
                core_schema.computed_field("total", core_schema.int_schema())
            ],
        ),
    }
    tagged_schema = core_schema.tagged_union_schema(
        choices=tagged_choices, discriminator="kind"
    )
    assert _core_schema_has_computed_fields(tagged_schema, seen=set()) is True

    # 11) Real PEP 563 (`from __future__ import annotations`) module with TypedDict & stdlib dataclass
    pep563_source = """
from __future__ import annotations
import dataclasses
import pydantic
from pydantic import computed_field
from typing_extensions import TypedDict

@pydantic.dataclasses.dataclass
class Pep563LeafDC:
    n: int

    @computed_field
    @property
    def doubled(self) -> int:
        return self.n * 2

class Pep563TD(TypedDict):
    leaf: Pep563LeafDC

@dataclasses.dataclass
class Pep563StdDC:
    leaf: Pep563LeafDC
"""
    mod_name = "_fastapi_test_pep563_computed_fields_mod"
    pep563_mod = types.ModuleType(mod_name)
    sys.modules[mod_name] = pep563_mod
    try:
        exec(compile(pep563_source, f"{mod_name}.py", "exec"), pep563_mod.__dict__)
        for cls_name in ("Pep563TD", "Pep563StdDC"):
            cls = getattr(pep563_mod, cls_name)
            app_pep563 = FastAPI(separate_input_output_schemas=False)
            app_pep563.get("/pep563", response_model=cls)(lambda: None)
            schema_pep563 = app_pep563.openapi()
            assert_valid_openapi_31(schema_pep563)
            assert (
                "doubled"
                in schema_pep563["components"]["schemas"]["Pep563LeafDC"]["properties"]
            )
    finally:
        sys.modules.pop(mod_name, None)


# ---------------------------------------------------------------------------
# Hazard #4: Multipart File Upload for Form() Json[list[...]] -> 422 (Not 500)
# ---------------------------------------------------------------------------


def test_form_json_list_bare_and_model_reject_multipart_file_upload_with_422() -> None:
    class JsonListFormModel(BaseModel):
        items: Json[list[int]]

    app = FastAPI()

    @app.post("/form-json-bare")
    def form_json_bare(
        items: Annotated[Json[list[int]], Form()],
    ) -> dict[str, list[int]]:
        return {"items": items}

    @app.post("/form-json-model")
    def form_json_model(
        form: Annotated[JsonListFormModel, Form()],
    ) -> dict[str, list[int]]:
        return {"items": form.items}

    client = TestClient(app, raise_server_exceptions=True)

    for path in ("/form-json-bare", "/form-json-model"):
        # Non-empty uploaded file -> 422 (must NEVER crash with 500 TypeError)
        r_file = client.post(
            path,
            files={"items": ("evil.txt", b"[1, 2]", "text/plain")},
        )
        assert r_file.status_code == 422

        # Empty uploaded file -> 422 (must NEVER crash with 500)
        r_empty_file = client.post(
            path,
            files={"items": ("empty.txt", b"", "text/plain")},
        )
        assert r_empty_file.status_code == 422

        # Empty string form field -> 422 missing required field
        r_empty_str = client.post(path, data={"items": ""})
        assert r_empty_str.status_code == 422

        # Valid JSON string form field -> 200
        r_ok = client.post(path, data={"items": "[1, 2, 3]"})
        assert r_ok.status_code == 200
        assert r_ok.json() == {"items": [1, 2, 3]}


def test_form_default_json_list_preserves_empty_string_and_rejects_file_with_422() -> (
    None
):
    class DefaultJsonListFormModel(BaseModel):
        items: Json[list[int]] = Field(default_factory=lambda: [9])

    app = FastAPI()

    @app.post("/form-json-default")
    def form_json_default(
        items: Annotated[Json[tuple[int, ...]], Form()] = (9,),
    ) -> dict[str, list[int]]:
        return {"items": list(items)}

    @app.post("/form-json-default-model")
    def form_json_default_model(
        form: Annotated[DefaultJsonListFormModel, Form()],
    ) -> dict[str, list[int]]:
        return {"items": form.items}

    client = TestClient(app, raise_server_exceptions=True)

    for path in ("/form-json-default", "/form-json-default-model"):
        # Empty string form field hits Sized len(value) == 0 -> Undefined -> default [9]
        r_empty = client.post(path, data={"items": ""})
        assert r_empty.status_code == 200
        assert r_empty.json() == {"items": [9]}

        # Non-empty uploaded file -> 422 (never 500 TypeError)
        r_file = client.post(
            path,
            files={"items": ("evil.txt", b"[1, 2]", "text/plain")},
        )
        assert r_file.status_code == 422

        # Valid JSON string -> 200
        r_ok = client.post(path, data={"items": "[4, 5]"})
        assert r_ok.status_code == 200
        assert r_ok.json() == {"items": [4, 5]}
