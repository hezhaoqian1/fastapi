"""Hardening tests for FastAPI DI graphs, yield lifecycles, concurrency, overrides, and JSON content types."""

import functools
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import anyio
import httpx
import pytest
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Security,
    WebSocket,
)
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# 1. Deep & Diamond DI Graphs
# ---------------------------------------------------------------------------


def test_four_level_nested_depends_execution_order() -> None:
    app = FastAPI()
    trace: list[str] = []

    def dep_l1(seed: int = 1) -> int:
        trace.append("l1")
        return seed * 10

    async def dep_l2(v1: Annotated[int, Depends(dep_l1)]) -> int:
        trace.append("l2")
        return v1 + 2

    def dep_l3(v2: Annotated[int, Depends(dep_l2)], boost: int = 0) -> int:
        trace.append("l3")
        return v2 + boost

    async def dep_l4(v3: Annotated[int, Depends(dep_l3)]) -> int:
        trace.append("l4")
        return v3 * 3

    @app.get("/deep/{item_id}")
    async def endpoint(
        item_id: int,
        final_val: Annotated[int, Depends(dep_l4)],
    ) -> dict[str, Any]:
        trace.append("endpoint")
        return {"item_id": item_id, "final_val": final_val}

    with TestClient(app) as client:
        resp = client.get("/deep/7?seed=3&boost=5")
        assert resp.status_code == 200
        assert resp.json() == {"item_id": 7, "final_val": (3 * 10 + 2 + 5) * 3}
        assert trace == ["l1", "l2", "l3", "l4", "endpoint"]


def test_diamond_graph_cache_enabled_vs_disabled() -> None:
    app = FastAPI()
    calls: list[int] = []

    def root_dep() -> dict[str, int]:
        token = len(calls) + 1
        calls.append(token)
        return {"token": token}

    def branch_cached_a(
        root: Annotated[dict[str, int], Depends(root_dep)],
    ) -> dict[str, int]:
        return root

    def branch_cached_b(
        root: Annotated[dict[str, int], Depends(root_dep)],
    ) -> dict[str, int]:
        return root

    def branch_uncached_a(
        root: Annotated[dict[str, int], Depends(root_dep, use_cache=False)],
    ) -> dict[str, int]:
        return root

    def branch_uncached_b(
        root: Annotated[dict[str, int], Depends(root_dep, use_cache=False)],
    ) -> dict[str, int]:
        return root

    @app.get("/diamond-cached")
    def diamond_cached(
        a: Annotated[dict[str, int], Depends(branch_cached_a)],
        b: Annotated[dict[str, int], Depends(branch_cached_b)],
    ) -> dict[str, Any]:
        return {"a": a["token"], "b": b["token"], "same_obj": a is b}

    @app.get("/diamond-uncached")
    def diamond_uncached(
        a: Annotated[dict[str, int], Depends(branch_uncached_a)],
        b: Annotated[dict[str, int], Depends(branch_uncached_b)],
    ) -> dict[str, Any]:
        return {"a": a["token"], "b": b["token"], "same_obj": a is b}

    @app.get("/diamond-mixed")
    def diamond_mixed(
        a: Annotated[dict[str, int], Depends(branch_cached_a)],
        b: Annotated[dict[str, int], Depends(branch_uncached_b)],
    ) -> dict[str, Any]:
        return {"a": a["token"], "b": b["token"], "same_obj": a is b}

    with TestClient(app) as client:
        calls.clear()
        r1 = client.get("/diamond-cached")
        assert r1.status_code == 200
        assert r1.json() == {"a": 1, "b": 1, "same_obj": True}
        assert len(calls) == 1

        calls.clear()
        r2 = client.get("/diamond-uncached")
        assert r2.status_code == 200
        assert r2.json() == {"a": 1, "b": 2, "same_obj": False}
        assert len(calls) == 2

        calls.clear()
        r3 = client.get("/diamond-mixed")
        assert r3.status_code == 200
        assert r3.json() == {"a": 1, "b": 2, "same_obj": False}
        assert len(calls) == 2


def test_security_scopes_cache_isolation() -> None:
    app = FastAPI()
    invocations: list[list[str]] = []

    async def get_principal(security_scopes: SecurityScopes) -> dict[str, Any]:
        scopes_copy = list(security_scopes.scopes)
        invocations.append(scopes_copy)
        return {"call_index": len(invocations), "scopes": scopes_copy}

    async def sub_reader(
        principal: Annotated[dict[str, Any], Security(get_principal, scopes=["read"])],
    ) -> dict[str, Any]:
        return principal

    @app.get("/scoped")
    async def scoped_endpoint(
        bare: Annotated[dict[str, Any], Security(get_principal)],
        read_only: Annotated[dict[str, Any], Security(get_principal, scopes=["read"])],
        read_from_sub: Annotated[dict[str, Any], Depends(sub_reader)],
        read_write: Annotated[
            dict[str, Any], Security(get_principal, scopes=["read", "write"])
        ],
    ) -> dict[str, Any]:
        return {
            "bare": bare,
            "read_only": read_only,
            "read_from_sub": read_from_sub,
            "read_cached_same": read_only is read_from_sub,
            "read_write": read_write,
        }

    with TestClient(app) as client:
        resp = client.get("/scoped")
        assert resp.status_code == 200
        data = resp.json()
        assert data["bare"]["scopes"] == []
        assert data["read_only"]["scopes"] == ["read"]
        assert data["read_from_sub"]["scopes"] == ["read"]
        assert data["read_cached_same"] is True
        assert data["read_write"]["scopes"] == ["read", "write"]
        # Exactly 3 distinct scope tuples executed; duplicate ["read"] hit cache
        assert len(invocations) == 3
        assert invocations == [[], ["read"], ["read", "write"]]


# ---------------------------------------------------------------------------
# 2. Yield Generator Lifecycle (Sync & Async)
# ---------------------------------------------------------------------------


def test_nested_sync_and_async_yield_lifo_teardown_order() -> None:
    app = FastAPI()
    events: list[str] = []

    async def async_outer() -> AsyncIterator[str]:
        events.append("enter:async_outer")
        try:
            yield "outer"
        finally:
            events.append("exit:async_outer")

    def sync_mid_1(outer: Annotated[str, Depends(async_outer)]) -> Iterator[str]:
        events.append("enter:sync_mid_1")
        try:
            yield f"{outer}->mid1"
        finally:
            events.append("exit:sync_mid_1")

    async def async_mid_2(
        m1: Annotated[str, Depends(sync_mid_1)],
    ) -> AsyncIterator[str]:
        events.append("enter:async_mid_2")
        try:
            yield f"{m1}->mid2"
        finally:
            events.append("exit:async_mid_2")

    def sync_inner(m2: Annotated[str, Depends(async_mid_2)]) -> Iterator[str]:
        events.append("enter:sync_inner")
        try:
            yield f"{m2}->inner"
        finally:
            events.append("exit:sync_inner")

    @app.get("/lifo")
    async def lifo_endpoint(val: Annotated[str, Depends(sync_inner)]) -> dict[str, str]:
        events.append("endpoint")
        return {"chain": val}

    with TestClient(app) as client:
        resp = client.get("/lifo")
        assert resp.status_code == 200
        assert resp.json() == {"chain": "outer->mid1->mid2->inner"}

    assert events == [
        "enter:async_outer",
        "enter:sync_mid_1",
        "enter:async_mid_2",
        "enter:sync_inner",
        "endpoint",
        "exit:sync_inner",
        "exit:async_mid_2",
        "exit:sync_mid_1",
        "exit:async_outer",
    ]


class CustomDomainError(Exception):
    pass


def test_exception_propagation_into_yield_not_wrapped_in_exception_group() -> None:
    app = FastAPI()
    observed: list[tuple[str, type[BaseException], bool, str]] = []

    @app.exception_handler(CustomDomainError)
    async def domain_error_handler(
        request: Request, exc: CustomDomainError
    ) -> JSONResponse:
        observed.append(
            (
                "handler",
                type(exc),
                isinstance(exc, BaseExceptionGroup),
                str(exc),
            )
        )
        return JSONResponse(status_code=422, content={"domain_error": str(exc)})

    async def async_yield_dep() -> AsyncIterator[str]:
        try:
            yield "async-res"
        except CustomDomainError as exc:
            observed.append(
                (
                    "async_yield",
                    type(exc),
                    isinstance(exc, BaseExceptionGroup),
                    str(exc),
                )
            )
            raise

    def sync_yield_dep(
        _parent: Annotated[str, Depends(async_yield_dep)],
    ) -> Iterator[str]:
        try:
            yield "sync-res"
        except CustomDomainError as exc:
            observed.append(
                (
                    "sync_yield",
                    type(exc),
                    isinstance(exc, BaseExceptionGroup),
                    str(exc),
                )
            )
            raise

    async def converting_async_yield() -> AsyncIterator[str]:
        try:
            yield "conv"
        except CustomDomainError as exc:
            observed.append(
                (
                    "converting_async",
                    type(exc),
                    isinstance(exc, BaseExceptionGroup),
                    str(exc),
                )
            )
            raise HTTPException(status_code=418, detail=f"caught:{exc}") from exc

    @app.get("/reraise")
    async def reraise_endpoint(
        _res: Annotated[str, Depends(sync_yield_dep)],
    ) -> dict[str, str]:
        raise CustomDomainError("boom-nested")

    @app.get("/convert")
    async def convert_endpoint(
        _res: Annotated[str, Depends(converting_async_yield)],
    ) -> dict[str, str]:
        raise CustomDomainError("boom-convert")

    with TestClient(app) as client:
        observed.clear()
        r1 = client.get("/reraise")
        assert r1.status_code == 422
        assert r1.json() == {"domain_error": "boom-nested"}
        assert observed == [
            ("sync_yield", CustomDomainError, False, "boom-nested"),
            ("async_yield", CustomDomainError, False, "boom-nested"),
            ("handler", CustomDomainError, False, "boom-nested"),
        ]

        observed.clear()
        r2 = client.get("/convert")
        assert r2.status_code == 418
        assert r2.json() == {"detail": "caught:boom-convert"}
        assert observed == [
            ("converting_async", CustomDomainError, False, "boom-convert"),
        ]


def test_http_exception_in_endpoint_vs_yield_cleanup() -> None:
    app = FastAPI()
    cleanup_log: list[str] = []

    async def observe_endpoint_http_exc() -> AsyncIterator[None]:
        try:
            yield
        except HTTPException as exc:
            cleanup_log.append(f"caught_http_{exc.status_code}")
            raise
        finally:
            cleanup_log.append("finally_endpoint_exc")

    async def raise_in_function_cleanup() -> AsyncIterator[str]:
        yield "ok"
        cleanup_log.append("raising_in_func_cleanup")
        raise HTTPException(status_code=503, detail="cleanup-unavailable")

    @app.get("/endpoint-http-exc")
    async def endpoint_http_exc(
        _: Annotated[None, Depends(observe_endpoint_http_exc)],
    ) -> dict[str, str]:
        raise HTTPException(status_code=409, detail="conflict-from-endpoint")

    @app.get("/cleanup-http-exc")
    async def cleanup_http_exc(
        val: Annotated[str, Depends(raise_in_function_cleanup, scope="function")],
    ) -> dict[str, str]:
        cleanup_log.append("endpoint_returned")
        return {"val": val}

    with TestClient(app) as client:
        cleanup_log.clear()
        r1 = client.get("/endpoint-http-exc")
        assert r1.status_code == 409
        assert r1.json() == {"detail": "conflict-from-endpoint"}
        assert cleanup_log == ["caught_http_409", "finally_endpoint_exc"]

        cleanup_log.clear()
        r2 = client.get("/cleanup-http-exc")
        assert r2.status_code == 503
        assert r2.json() == {"detail": "cleanup-unavailable"}
        assert cleanup_log == ["endpoint_returned", "raising_in_func_cleanup"]


def test_background_tasks_with_request_and_function_scoped_yield_deps() -> None:
    app = FastAPI()
    events: list[str] = []
    req_state: dict[str, bool] = {"open": False}
    func_state: dict[str, bool] = {"open": False}

    async def request_scoped_dep() -> AsyncIterator[dict[str, bool]]:
        req_state["open"] = True
        events.append("enter:request")
        try:
            yield req_state
        finally:
            req_state["open"] = False
            events.append("exit:request")

    async def function_scoped_dep() -> AsyncIterator[dict[str, bool]]:
        func_state["open"] = True
        events.append("enter:function")
        try:
            yield func_state
        finally:
            func_state["open"] = False
            events.append("exit:function")

    def run_bg(r_state: dict[str, bool], f_state: dict[str, bool]) -> None:
        events.append(f"bg:req_open={r_state['open']},func_open={f_state['open']}")

    @app.get("/bg-scopes")
    async def bg_scopes(
        background_tasks: BackgroundTasks,
        r_state: Annotated[
            dict[str, bool], Depends(request_scoped_dep, scope="request")
        ],
        f_state: Annotated[
            dict[str, bool], Depends(function_scoped_dep, scope="function")
        ],
    ) -> dict[str, bool]:
        events.append("endpoint")
        background_tasks.add_task(run_bg, r_state, f_state)
        return {"req_open": r_state["open"], "func_open": f_state["open"]}

    with TestClient(app) as client:
        resp = client.get("/bg-scopes")
        assert resp.status_code == 200
        assert resp.json() == {"req_open": True, "func_open": True}

    assert events == [
        "enter:request",
        "enter:function",
        "endpoint",
        "exit:function",
        "bg:req_open=True,func_open=False",
        "exit:request",
    ]


def test_cancellation_safe_async_yield_cleanup() -> None:
    app = FastAPI()
    events: list[str] = []
    entered_endpoint = anyio.Event()
    never_set = anyio.Event()

    async def shielded_async_dep() -> AsyncIterator[str]:
        events.append("dep:enter")
        try:
            yield "resource"
        finally:
            # Async checkpoint inside finally must complete even under cancellation
            await anyio.sleep(0)
            events.append("dep:cleaned")

    @app.get("/hang")
    async def hang_endpoint(
        _res: Annotated[str, Depends(shielded_async_dep)],
    ) -> dict[str, str]:
        events.append("endpoint:enter")
        entered_endpoint.set()
        await never_set.wait()
        return {"unreachable": "yes"}

    async def _run() -> None:
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/hang",
            "raw_path": b"/hang",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }

        async def receive() -> MutableMapping[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: MutableMapping[str, Any]) -> None:
            return None

        cancel_scope = anyio.CancelScope()

        async def run_request() -> None:
            with cancel_scope:
                await app(scope, receive, send)
            if not entered_endpoint.is_set():
                raise AssertionError("Endpoint was never entered before request ended")

        async def cancel_after_entry() -> None:
            await entered_endpoint.wait()
            cancel_scope.cancel()

        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                tg.start_soon(run_request)
                tg.start_soon(cancel_after_entry)

    anyio.run(_run, backend="asyncio")
    assert events == ["dep:enter", "endpoint:enter", "dep:cleaned"]


# ---------------------------------------------------------------------------
# 3. Concurrency & Request Isolation
# ---------------------------------------------------------------------------


class MutableDefaultsBody(BaseModel):
    req_id: int
    tags: list[str] = Field(default_factory=list)
    meta: dict[str, int] = Field(default_factory=dict)


def test_concurrent_async_requests_isolation_and_zero_leaks() -> None:
    app = FastAPI()
    open_resources: set[int] = set()
    closed_resources: list[int] = []
    request_count = 12

    async def per_request_token(req_id: int) -> dict[str, int]:
        await anyio.sleep(0.002)
        return {"token": req_id * 100 + 7}

    async def diamond_left(
        tok: Annotated[dict[str, int], Depends(per_request_token)],
    ) -> dict[str, int]:
        return tok

    async def diamond_right(
        tok: Annotated[dict[str, int], Depends(per_request_token)],
    ) -> dict[str, int]:
        return tok

    async def tracked_yield_resource(req_id: int) -> AsyncIterator[int]:
        open_resources.add(req_id)
        try:
            await anyio.sleep(0.002)
            yield req_id
        finally:
            open_resources.remove(req_id)
            closed_resources.append(req_id)

    @app.post("/isolated/{req_id}")
    async def isolated_endpoint(
        req_id: int,
        payload: MutableDefaultsBody,
        left: Annotated[dict[str, int], Depends(diamond_left)],
        right: Annotated[dict[str, int], Depends(diamond_right)],
        res_id: Annotated[int, Depends(tracked_yield_resource)],
    ) -> dict[str, Any]:
        # Mutate the request's own default-factory collections to verify zero sharing
        payload.tags.append(f"tag-{req_id}")
        payload.meta["owner"] = req_id
        await anyio.sleep(0.002)
        return {
            "req_id": req_id,
            "body_req_id": payload.req_id,
            "res_id": res_id,
            "left_token": left["token"],
            "right_token": right["token"],
            "same_token_obj": left is right,
            "tags": list(payload.tags),
            "meta": dict(payload.meta),
        }

    results: dict[int, dict[str, Any]] = {}

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def worker(rid: int) -> None:
                resp = await client.post(
                    f"/isolated/{rid}",
                    json={"req_id": rid},
                )
                assert resp.status_code == 200
                results[rid] = resp.json()

            async with anyio.create_task_group() as tg:
                for rid in range(request_count):
                    tg.start_soon(worker, rid)

    anyio.run(_run, backend="asyncio")

    assert len(results) == request_count
    for rid in range(request_count):
        row = results[rid]
        assert row == {
            "req_id": rid,
            "body_req_id": rid,
            "res_id": rid,
            "left_token": rid * 100 + 7,
            "right_token": rid * 100 + 7,
            "same_token_obj": True,
            "tags": [f"tag-{rid}"],
            "meta": {"owner": rid},
        }
    assert open_resources == set()
    assert sorted(closed_resources) == list(range(request_count))


def test_concurrent_multi_method_mounted_request_validation_endpoint_ctx_isolation() -> (
    None
):
    captured: list[tuple[str, RequestValidationError, str | None]] = []

    async def slow_dep() -> str:
        await anyio.sleep(0.005)
        return "ok"

    async def shared_check(
        count: int,
        _dep: Annotated[str, Depends(slow_dep)],
    ) -> dict[str, int]:
        return {"count": count}

    def build_sub_app() -> FastAPI:
        sub = FastAPI()
        sub.add_api_route("/check", shared_check, methods=["GET", "POST"])

        @sub.exception_handler(RequestValidationError)
        async def record_validation_error(
            request: Request, exc: RequestValidationError
        ) -> JSONResponse:
            expected_path = f"{request.method} {request.scope.get('root_path', '').rstrip('/')}/check"
            assert exc.endpoint_ctx is not None
            immediate_path = exc.endpoint_ctx.get("path")
            captured.append((expected_path, exc, immediate_path))
            return JSONResponse(
                status_code=422,
                content={"ctx_path": immediate_path},
            )

        return sub

    root_app = FastAPI()
    root_app.mount("/v1", build_sub_app())
    root_app.mount("/v2", build_sub_app())

    targets = [
        ("GET", "/v1/check?count=not-an-int", "GET /v1/check"),
        ("POST", "/v1/check?count=not-an-int", "POST /v1/check"),
        ("GET", "/v2/check?count=not-an-int", "GET /v2/check"),
        ("POST", "/v2/check?count=not-an-int", "POST /v2/check"),
    ]
    responses: dict[str, str | None] = {}

    async def _run() -> None:
        transport = httpx.ASGITransport(app=root_app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def fire(method: str, url: str, expected: str) -> None:
                resp = await client.request(method, url)
                assert resp.status_code == 422
                responses[expected] = resp.json()["ctx_path"]

            async with anyio.create_task_group() as tg:
                for method, url, expected in targets:
                    tg.start_soon(fire, method, url, expected)

    anyio.run(_run, backend="asyncio")

    assert len(captured) == len(targets)
    for expected, exc, immediate_path in captured:
        # Must match both when handled and after all concurrent requests finish
        assert exc.endpoint_ctx is not None
        assert immediate_path == expected
        assert exc.endpoint_ctx.get("path") == expected
        assert responses[expected] == expected


class StrictResponseOut(BaseModel):
    value: int


def test_concurrent_multi_method_mounted_response_validation_endpoint_ctx_isolation() -> (
    None
):
    captured: list[tuple[str, ResponseValidationError, str | None]] = []

    async def shared_bad_response() -> dict[str, str]:
        # Yield to event loop so concurrent GET/POST and /v1 /v2 requests overlap
        await anyio.sleep(0.005)
        return {"value": "not-an-integer"}

    def build_sub_app() -> FastAPI:
        sub = FastAPI()
        sub.add_api_route(
            "/resp",
            shared_bad_response,
            methods=["GET", "POST"],
            response_model=StrictResponseOut,
        )
        return sub

    root_app = FastAPI()
    root_app.mount("/v1", build_sub_app())
    root_app.mount("/v2", build_sub_app())

    targets = [
        ("GET", "/v1/resp", "GET /v1/resp"),
        ("POST", "/v1/resp", "POST /v1/resp"),
        ("GET", "/v2/resp", "GET /v2/resp"),
        ("POST", "/v2/resp", "POST /v2/resp"),
    ]

    async def _run() -> None:
        transport = httpx.ASGITransport(app=root_app, raise_app_exceptions=True)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def fire(method: str, url: str, expected: str) -> None:
                with pytest.raises(ResponseValidationError) as exc_info:
                    await client.request(method, url)
                exc = exc_info.value
                assert exc.endpoint_ctx is not None
                captured.append((expected, exc, exc.endpoint_ctx.get("path")))

            async with anyio.create_task_group() as tg:
                for method, url, expected in targets:
                    tg.start_soon(fire, method, url, expected)

    anyio.run(_run, backend="asyncio")

    assert len(captured) == len(targets)
    for expected, exc, immediate_path in captured:
        assert exc.endpoint_ctx is not None
        assert immediate_path == expected
        assert exc.endpoint_ctx.get("path") == expected


# ---------------------------------------------------------------------------
# 4. dependency_overrides Edge Cases
# ---------------------------------------------------------------------------


def test_dependency_overrides_unrelated_active_with_nested_override() -> None:
    app = FastAPI()

    async def unrelated_dep() -> str:
        return "unrelated-original"

    async def unrelated_override() -> str:
        return "unrelated-overridden"

    async def leaf_dep() -> str:
        return "leaf-original"

    async def leaf_override() -> str:
        return "leaf-overridden"

    async def sibling_dep() -> str:
        return "sibling-original"

    async def parent_dep(
        leaf: Annotated[str, Depends(leaf_dep)],
        sibling: Annotated[str, Depends(sibling_dep)],
    ) -> dict[str, str]:
        return {"leaf": leaf, "sibling": sibling}

    @app.get("/nested-override")
    async def endpoint(
        data: Annotated[dict[str, str], Depends(parent_dep)],
    ) -> dict[str, str]:
        return data

    app.dependency_overrides[unrelated_dep] = unrelated_override
    app.dependency_overrides[leaf_dep] = leaf_override

    with TestClient(app) as client:
        resp = client.get("/nested-override")
        assert resp.status_code == 200
        assert resp.json() == {
            "leaf": "leaf-overridden",
            "sibling": "sibling-original",
        }


def test_dependency_overrides_mutate_and_clear_across_requests() -> None:
    app = FastAPI()

    async def get_mode() -> str:
        return "default"

    async def mode_a() -> str:
        return "override-a"

    async def mode_b() -> str:
        return "override-b"

    @app.get("/mode")
    async def read_mode(mode: Annotated[str, Depends(get_mode)]) -> dict[str, str]:
        return {"mode": mode}

    with TestClient(app) as client:
        assert client.get("/mode").json() == {"mode": "default"}

        app.dependency_overrides[get_mode] = mode_a
        assert client.get("/mode").json() == {"mode": "override-a"}

        app.dependency_overrides[get_mode] = mode_b
        assert client.get("/mode").json() == {"mode": "override-b"}

        app.dependency_overrides.clear()
        assert client.get("/mode").json() == {"mode": "default"}


class OriginalBody(BaseModel):
    label: str


class OverrideExtraBody(BaseModel):
    reason: str
    priority: int


def test_dependency_overrides_adding_new_query_header_body_params() -> None:
    app = FastAPI()

    async def original_no_body_dep() -> dict[str, Any]:
        return {"source": "original-no-body"}

    async def override_query_header_dep(
        extra_q: Annotated[str, Query()],
        x_override_token: Annotated[str, Header()],
    ) -> dict[str, Any]:
        return {
            "source": "override-qh",
            "extra_q": extra_q,
            "token": x_override_token,
        }

    async def original_body_dep(payload: OriginalBody) -> dict[str, Any]:
        return {"source": "original-body", "label": payload.label}

    async def enriched_body_override(
        extra_q: Annotated[str, Query()],
        x_override_token: Annotated[str, Header()],
        extra_body: OverrideExtraBody,
    ) -> dict[str, Any]:
        return {
            "source": "override-full",
            "extra_q": extra_q,
            "token": x_override_token,
            "reason": extra_body.reason,
            "priority": extra_body.priority,
        }

    @app.get("/override-qh")
    async def endpoint_qh(
        info: Annotated[dict[str, Any], Depends(original_no_body_dep)],
    ) -> dict[str, Any]:
        return info

    @app.post("/override-params")
    async def endpoint_body(
        info: Annotated[dict[str, Any], Depends(original_body_dep)],
    ) -> dict[str, Any]:
        return info

    with TestClient(app) as client:
        # 1. Original GET dep requires no params; override adds required Query + Header
        assert client.get("/override-qh").json() == {"source": "original-no-body"}
        app.dependency_overrides[original_no_body_dep] = override_query_header_dep
        assert client.get("/override-qh").status_code == 422
        r_qh = client.get(
            "/override-qh?extra_q=ping",
            headers={"X-Override-Token": "tok-1"},
        )
        assert r_qh.status_code == 200
        assert r_qh.json() == {
            "source": "override-qh",
            "extra_q": "ping",
            "token": "tok-1",
        }

        # 2. Original POST dep reads OriginalBody; override adds Query + Header + new Body model
        r_orig = client.post("/override-params", json={"label": "v1"})
        assert r_orig.status_code == 200
        assert r_orig.json() == {"source": "original-body", "label": "v1"}

        app.dependency_overrides[original_body_dep] = enriched_body_override
        r_missing = client.post("/override-params", json={"label": "v1"})
        assert r_missing.status_code == 422

        r_valid = client.post(
            "/override-params?extra_q=hello",
            headers={"X-Override-Token": "secret-123"},
            json={"reason": "testing", "priority": 5},
        )
        assert r_valid.status_code == 200
        assert r_valid.json() == {
            "source": "override-full",
            "extra_q": "hello",
            "token": "secret-123",
            "reason": "testing",
            "priority": 5,
        }

        app.dependency_overrides.clear()
        r_restored = client.post("/override-params", json={"label": "v2"})
        assert r_restored.status_code == 200
        assert r_restored.json() == {"source": "original-body", "label": "v2"}


def test_dependency_overrides_on_websocket_route() -> None:
    app = FastAPI()

    async def ws_auth_dep() -> str:
        return "real-user"

    async def ws_auth_override() -> str:
        return "mock-user"

    @app.websocket("/ws")
    async def ws_endpoint(
        websocket: WebSocket,
        user: Annotated[str, Depends(ws_auth_dep)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"user": user})
        await websocket.close()

    with TestClient(app) as client:
        with client.websocket_connect("/ws") as ws:
            assert ws.receive_json() == {"user": "real-user"}

        app.dependency_overrides[ws_auth_dep] = ws_auth_override
        with client.websocket_connect("/ws") as ws:
            assert ws.receive_json() == {"user": "mock-user"}

        app.dependency_overrides.clear()
        with client.websocket_connect("/ws") as ws:
            assert ws.receive_json() == {"user": "real-user"}


# ---------------------------------------------------------------------------
# 5. JSON Content-Type Matrix
# ---------------------------------------------------------------------------


class JsonPayload(BaseModel):
    name: str
    count: int


@pytest.mark.parametrize(
    ("content_type", "strict_content_type", "expected_status"),
    [
        ("application/json", True, 200),
        ("application/json", False, 200),
        ("APPLICATION/JSON", True, 200),
        ("APPLICATION/JSON", False, 200),
        ("application/json; charset=utf-8", True, 200),
        ("application/json; charset=utf-8", False, 200),
        ("application/json ; charset=utf-8", True, 200),
        ("application/problem+json", True, 200),
        ("application/problem+json", False, 200),
        ("application/vnd.api+json; version=1", True, 200),
        ("application/vnd.api+json; version=1", False, 200),
        ("application/json (comment)", True, 422),
        ("application/json (comment)", False, 422),
        ("application/jsonx", True, 422),
        ("text/plain", True, 422),
        ("text/plain", False, 422),
        (None, True, 422),
        (None, False, 200),
    ],
)
def test_json_content_type_matrix_strict_and_non_strict(
    content_type: str | None,
    strict_content_type: bool,
    expected_status: int,
) -> None:
    app = FastAPI(strict_content_type=strict_content_type)

    @app.post("/echo")
    async def echo(payload: JsonPayload) -> dict[str, Any]:
        return {"name": payload.name, "count": payload.count}

    raw_body = b'{"name": "alpha", "count": 3}'
    headers: dict[str, str] = {}
    if content_type is not None:
        headers["Content-Type"] = content_type

    with TestClient(app) as client:
        resp = client.post("/echo", content=raw_body, headers=headers)
        assert resp.status_code == expected_status
        if expected_status == 200:
            assert resp.json() == {"name": "alpha", "count": 3}


# ---------------------------------------------------------------------------
# 6. Non-Weakrefable Endpoints & Query(default_factory=...) Isolation
# ---------------------------------------------------------------------------


def test_non_weakrefable_functools_partial_endpoint_validation_error() -> None:
    app = FastAPI()
    captured_ctx: list[dict[str, Any]] = []

    async def base_handler(fixed: str, count: int) -> dict[str, Any]:
        return {"fixed": fixed, "count": count}

    partial_endpoint = functools.partial(base_handler, "locked")
    app.add_api_route("/partial-check", partial_endpoint, methods=["GET"])

    @app.exception_handler(RequestValidationError)
    async def capture_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        assert exc.endpoint_ctx is not None
        captured_ctx.append(dict(exc.endpoint_ctx))
        return JSONResponse(
            status_code=422, content={"path": exc.endpoint_ctx.get("path")}
        )

    with TestClient(app) as client:
        ok = client.get("/partial-check?count=7")
        assert ok.status_code == 200
        assert ok.json() == {"fixed": "locked", "count": 7}

        bad = client.get("/partial-check?count=nope")
        assert bad.status_code == 422
        assert bad.json() == {"path": "GET /partial-check"}
        assert len(captured_ctx) == 1
        assert captured_ctx[0]["path"] == "GET /partial-check"


def test_query_default_factory_single_invocation_and_mutable_isolation() -> None:
    app = FastAPI()
    factory_calls = 0

    def make_default_tags() -> list[str]:
        nonlocal factory_calls
        factory_calls += 1
        return [f"seed-{factory_calls}"]

    @app.get("/factory-tags")
    async def read_factory_tags(
        tags: Annotated[list[str], Query(default_factory=make_default_tags)],
    ) -> dict[str, Any]:
        # Mutate returned list to prove subsequent requests never share it
        tags.append("mutated-in-handler")
        return {"tags": tags, "factory_calls": factory_calls}

    with TestClient(app) as client:
        r1 = client.get("/factory-tags")
        assert r1.status_code == 200
        assert r1.json() == {
            "tags": ["seed-1", "mutated-in-handler"],
            "factory_calls": 1,
        }

        r2 = client.get("/factory-tags")
        assert r2.status_code == 200
        assert r2.json() == {
            "tags": ["seed-2", "mutated-in-handler"],
            "factory_calls": 2,
        }

        # Providing explicit query values must NOT invoke default_factory at all
        r3 = client.get("/factory-tags?tags=explicit")
        assert r3.status_code == 200
        assert r3.json() == {
            "tags": ["explicit", "mutated-in-handler"],
            "factory_calls": 2,
        }
