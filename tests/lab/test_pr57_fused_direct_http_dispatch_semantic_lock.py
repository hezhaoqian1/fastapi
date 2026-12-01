"""PR #57 Step 0 semantic-lock test suite for fused direct HTTP dispatch & zero-wrapper route execution.

Locks exact upstream/pre-PR#57 behavior BEFORE any production edits across:
1. AsyncExitStack lifecycle ordering, exception suppression (FastAPIError),
   exception-handler scope visibility, and nested mounted FastAPI isolation.
2. Full monkeypatch & subclass parity (JSONResponse/Response.__call__,
   AsyncExitStack.__init__/__aenter__/__aexit__, Request/HTTPConnection.__init__,
   APIRouter.app, APIRoute.handle/matches/get_route_handler, get_request_handler,
   request_response, wrap_app_handling_exceptions, route.app, router.middleware_stack,
   custom APIRoute subclasses, inspect.iscoroutinefunction & direct route.app calls).
3. Body Content-Type parsing, direct request._send() single-start guarantee,
   mid-request dependency_overrides switching to Request, Response DI (204/headers)
   + BackgroundTasks, max_body_size (app/router/route), form_limits, 404/405/307.
4. Concurrent mixed-route isolation, streaming disconnect teardown ordering, and
   zero-leak GC of dynamic FastAPI apps with nested routers.
"""

import asyncio
import gc
import inspect
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, MutableMapping
from contextlib import AsyncExitStack
from typing import Any

import fastapi.middleware.asyncexitstack as astack_mw_mod
import fastapi.routing as routing_mod
import pytest
import starlette._utils as starlette_utils
import starlette.requests as starlette_requests
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Request,
    Response,
)
from fastapi.exceptions import FastAPIError
from fastapi.responses import EventSourceResponse, JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel


async def _asgi_request(
    app: Any,
    path: str,
    *,
    method: str = "GET",
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    disconnect_after_chunks: int | None = None,
    extra_scope: dict[str, Any] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes, list[MutableMapping[str, Any]]]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "headers": headers if headers is not None else [],
        "server": ("127.0.0.1", 80),
        "client": ("127.0.0.1", 1234),
    }
    if extra_scope:
        scope.update(extra_scope)
    sent_body = False
    done_ev = asyncio.Event()
    body_chunks = 0

    async def receive() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        await done_ev.wait()
        return {"type": "http.disconnect"}

    messages: list[MutableMapping[str, Any]] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal body_chunks
        messages.append(msg)
        if msg["type"] == "http.response.body":
            body_chunks += 1
            if (
                disconnect_after_chunks is not None
                and body_chunks >= disconnect_after_chunks
            ):
                done_ev.set()
            elif not msg.get("more_body", False):
                done_ev.set()

    await app(scope, receive, send)
    start_msgs = [m for m in messages if m["type"] == "http.response.start"]
    status = int(start_msgs[0]["status"]) if start_msgs else 0
    resp_headers = list(start_msgs[0]["headers"]) if start_msgs else []
    resp_body = b"".join(
        m.get("body", b"") for m in messages if m["type"] == "http.response.body"
    )
    return status, resp_headers, resp_body, messages


# ---------------------------------------------------------------------------
# 1. Stack Ordering, Lifecycle, Exception-Handler Scope & Nested App Isolation
# ---------------------------------------------------------------------------


def test_pr57_stack_ordering_lifecycle_and_nested_app_isolation() -> None:
    app = FastAPI()
    events: list[str] = []

    async def fn_yield_raises_409() -> AsyncIterator[str]:
        events.append("fn_enter")
        yield "ok"
        events.append("fn_exit_raise")
        raise HTTPException(status_code=409, detail="conflict_after_yield")

    async def fn_yield_suppresses() -> AsyncIterator[str]:
        try:
            yield "ok"
        except ValueError:
            events.append("fn_suppressed")

    async def req_yield_dep() -> AsyncIterator[str]:
        events.append("req_enter")
        try:
            yield "req_ok"
        finally:
            events.append("req_exit")

    async def req_yield_raises_after_stream() -> AsyncIterator[str]:
        yield "req_ok"
        raise HTTPException(status_code=418, detail="too_late")

    class _CustomAppError(Exception):
        pass

    exc_handler_saw_astack: list[bool] = []

    @app.exception_handler(_CustomAppError)
    async def handle_custom_err(request: Request, exc: _CustomAppError) -> JSONResponse:
        mw_stack = request.scope.get("fastapi_middleware_astack")
        exc_handler_saw_astack.append(isinstance(mw_stack, AsyncExitStack))
        return JSONResponse(status_code=422, content={"custom": True})

    @app.get("/fn-409")
    async def ep_fn_409(
        v: str = Depends(fn_yield_raises_409, scope="function"),
    ) -> dict[str, str]:
        events.append("ep_fn_409")
        return {"v": v}

    @app.get("/fn-suppress")
    async def ep_fn_suppress(
        v: str = Depends(fn_yield_suppresses, scope="function"),
    ) -> dict[str, str]:
        raise ValueError("boom")

    @app.get("/req-json")
    async def ep_req_json(
        v: str = Depends(req_yield_dep, scope="request"),
    ) -> dict[str, str]:
        events.append("ep_req_json")
        return {"v": v}

    @app.get("/req-stream", response_model=None)
    async def ep_req_stream(
        v: str = Depends(req_yield_dep, scope="request"),
    ) -> AsyncIterator[dict[str, int]]:
        try:
            yield {"seq": 1}
            yield {"seq": 2}
        finally:
            events.append("gen_closed")

    @app.get("/req-stream-late-http-exc", response_model=None)
    async def ep_req_stream_late_exc(
        v: str = Depends(req_yield_raises_after_stream, scope="request"),
    ) -> AsyncIterator[dict[str, int]]:
        yield {"seq": 1}

    @app.get("/raise-no-req")
    async def ep_raise_no_req() -> dict[str, str]:
        raise _CustomAppError("fail")

    @app.get("/inspect-stacks")
    async def ep_inspect_stacks(request: Request) -> dict[str, bool]:
        mw = request.scope.get("fastapi_middleware_astack")
        inner = request.scope.get("fastapi_inner_astack")
        fn = request.scope.get("fastapi_function_astack")
        return {
            "all_astacks": (
                isinstance(mw, AsyncExitStack)
                and isinstance(inner, AsyncExitStack)
                and isinstance(fn, AsyncExitStack)
            ),
            "all_distinct": len({id(mw), id(inner), id(fn)}) == 3,
        }

    nested_router = APIRouter(prefix="/sub")

    @nested_router.get("/inspect/{item_id}")
    async def ep_nested_inspect(item_id: str, request: Request) -> dict[str, Any]:
        mw = request.scope.get("fastapi_middleware_astack")
        inner = request.scope.get("fastapi_inner_astack")
        fn = request.scope.get("fastapi_function_astack")
        return {
            "id": item_id,
            "all_astacks": (
                isinstance(mw, AsyncExitStack)
                and isinstance(inner, AsyncExitStack)
                and isinstance(fn, AsyncExitStack)
            ),
            "all_distinct": len({id(mw), id(inner), id(fn)}) == 3,
        }

    app.include_router(nested_router)

    # Mounted sub-app isolation
    parent_app = FastAPI()
    child_app = FastAPI()
    child_stack_ids: list[tuple[int, int, int]] = []
    parent_stack_ids: list[tuple[int, int, int]] = []

    @child_app.get("/ping")
    async def child_ping(request: Request) -> dict[str, bool]:
        mw = request.scope.get("fastapi_middleware_astack")
        inner = request.scope.get("fastapi_inner_astack")
        fn = request.scope.get("fastapi_function_astack")
        assert isinstance(mw, AsyncExitStack)
        assert isinstance(inner, AsyncExitStack)
        assert isinstance(fn, AsyncExitStack)
        child_stack_ids.append((id(mw), id(inner), id(fn)))
        return {"child": True}

    @parent_app.get("/delegate")
    async def parent_delegate(request: Request) -> JSONResponse:
        mw_before = request.scope.get("fastapi_middleware_astack")
        inner_before = request.scope.get("fastapi_inner_astack")
        fn_before = request.scope.get("fastapi_function_astack")
        assert isinstance(mw_before, AsyncExitStack)
        assert isinstance(inner_before, AsyncExitStack)
        assert isinstance(fn_before, AsyncExitStack)
        parent_stack_ids.append((id(mw_before), id(inner_before), id(fn_before)))

        sub_scope = dict(request.scope)
        sub_scope["path"] = "/ping"
        sub_scope["raw_path"] = b"/ping"
        sent_msgs: list[MutableMapping[str, Any]] = []

        async def _sub_send(msg: MutableMapping[str, Any]) -> None:
            sent_msgs.append(msg)

        await child_app(sub_scope, request.receive, _sub_send)
        assert sub_scope.get("fastapi_middleware_astack") is mw_before
        assert sub_scope.get("fastapi_inner_astack") is inner_before
        assert sub_scope.get("fastapi_function_astack") is fn_before
        return JSONResponse({"delegated": True})

    with TestClient(app, raise_server_exceptions=True) as client:
        # 1. Function-scoped yield raises 409 before body send
        events.clear()
        r_409 = client.get("/fn-409")
        assert r_409.status_code == 409
        assert r_409.json() == {"detail": "conflict_after_yield"}
        assert events == ["fn_enter", "ep_fn_409", "fn_exit_raise"]

        # 2. Function-scoped yield suppressing endpoint exception raises FastAPIError
        events.clear()
        with pytest.raises(FastAPIError, match="Response not awaited"):
            client.get("/fn-suppress")
        assert events == ["fn_suppressed"]

        # 3. Request-scoped yield exits after JSON send
        events.clear()
        r_rj = client.get("/req-json")
        assert r_rj.status_code == 200
        assert r_rj.json() == {"v": "req_ok"}
        assert events == ["req_enter", "ep_req_json", "req_exit"]

        # 4. Request-scoped yield exits after streaming generator closes
        events.clear()
        r_rs = client.get("/req-stream")
        assert r_rs.status_code == 200
        assert r_rs.content == b'{"seq": 1}\n{"seq": 2}\n'
        assert events == ["req_enter", "gen_closed", "req_exit"]

        # 5. Handled HTTPException raised after streaming started raises RuntimeError
        #    and does NOT emit duplicate http.response.start
        async def _check_late_stream_exc() -> None:
            msgs: list[MutableMapping[str, Any]] = []
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/req-stream-late-http-exc",
                "raw_path": b"/req-stream-late-http-exc",
                "query_string": b"",
                "headers": [],
                "server": ("127.0.0.1", 80),
                "client": ("127.0.0.1", 1234),
            }
            sent_req = False
            done_ev = asyncio.Event()

            async def receive() -> dict[str, Any]:
                nonlocal sent_req
                if not sent_req:
                    sent_req = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                await done_ev.wait()
                return {"type": "http.disconnect"}

            async def send(msg: MutableMapping[str, Any]) -> None:
                msgs.append(msg)
                if msg["type"] == "http.response.body" and not msg.get(
                    "more_body", False
                ):
                    done_ev.set()

            with pytest.raises(
                RuntimeError, match="Caught handled exception, but response already"
            ):
                await app(scope, receive, send)
            starts = [m for m in msgs if m["type"] == "http.response.start"]
            assert len(starts) == 1

        asyncio.run(_check_late_stream_exc())

        # 6. Custom exception handler sees middleware AsyncExitStack even without Request param
        exc_handler_saw_astack.clear()
        r_exc = client.get("/raise-no-req")
        assert r_exc.status_code == 422
        assert r_exc.json() == {"custom": True}
        assert exc_handler_saw_astack == [True]

        # 7. Request-accepting endpoints (static & included single-param) see 3 distinct stacks
        assert client.get("/inspect-stacks").json() == {
            "all_astacks": True,
            "all_distinct": True,
        }
        assert client.get("/sub/inspect/abc").json() == {
            "id": "abc",
            "all_astacks": True,
            "all_distinct": True,
        }

    # 8. Nested mounted FastAPI isolates and restores all 3 AsyncExitStack scope keys
    with TestClient(parent_app, raise_server_exceptions=True) as p_client:
        r_del = p_client.get("/delegate")
        assert r_del.status_code == 200
        assert r_del.json() == {"delegated": True}
        assert len(parent_stack_ids) == 1
        assert len(child_stack_ids) == 1
        assert set(parent_stack_ids[0]).isdisjoint(set(child_stack_ids[0]))


# ---------------------------------------------------------------------------
# 2. Monkeypatch & Subclass Dispatch Guards
# ---------------------------------------------------------------------------


def test_pr57_monkeypatch_and_subclass_dispatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ItemOut(BaseModel):
        id: int
        name: str

    app = FastAPI()

    @app.get("/plain", response_model=None)
    async def ep_plain() -> dict[str, int]:
        return {"ok": 1}

    @app.get("/typed", response_model=_ItemOut)
    async def ep_typed() -> _ItemOut:
        return _ItemOut(id=7, name="seven")

    sub = APIRouter(prefix="/v1")

    @sub.get("/items/{item_id}")
    async def ep_sub_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app.include_router(sub)

    # Custom APIRoute subclass (both top-level and inside include_router)
    custom_route_hits: list[str] = []

    class _CustomAPIRoute(APIRoute):
        def get_route_handler(self) -> Callable[[Request], Any]:
            original = super().get_route_handler()

            async def custom_handler(request: Request) -> Response:
                custom_route_hits.append(request.url.path)
                return await original(request)

            return custom_handler

    sub_custom = APIRouter(prefix="/custom", route_class=_CustomAPIRoute)

    @sub_custom.get("/ping")
    async def ep_custom_sub() -> dict[str, bool]:
        return {"custom_sub": True}

    app.include_router(sub_custom)

    custom_top_app = FastAPI()
    custom_top_app.router.route_class = _CustomAPIRoute

    @custom_top_app.get("/top")
    async def ep_custom_top() -> dict[str, bool]:
        return {"custom_top": True}

    # Verify inspect.iscoroutinefunction & Starlette is_async_callable & direct route.app call
    plain_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/plain"
    )
    assert inspect.iscoroutinefunction(plain_route.app)
    assert starlette_utils.is_async_callable(plain_route.app)
    with pytest.raises(AssertionError, match="fastapi_middleware_astack"):
        asyncio.run(_asgi_request(plain_route.app, "/plain"))
    status_dir, _, body_dir, _ = asyncio.run(
        _asgi_request(
            plain_route.app,
            "/plain",
            extra_scope={"fastapi_middleware_astack": AsyncExitStack()},
        )
    )
    assert status_dir == 200
    assert body_dir == b'{"ok":1}'

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warmup fast paths
        assert client.get("/plain").content == b'{"ok":1}'
        assert client.get("/typed").content == b'{"id":7,"name":"seven"}'
        assert client.get("/v1/items/42").content == b'{"item_id":42}'

        # Custom APIRoute subclass inside include_router
        custom_route_hits.clear()
        assert client.get("/custom/ping").json() == {"custom_sub": True}
        assert custom_route_hits == ["/custom/ping"]

        # 1. Monkeypatch JSONResponse.__call__ and Response.__call__
        jr_calls: list[bool] = []
        orig_jr_call = JSONResponse.__call__

        async def spy_jr_call(
            self: JSONResponse, scope: Any, receive: Any, send: Any
        ) -> None:
            jr_calls.append(True)
            await orig_jr_call(self, scope, receive, send)

        monkeypatch.setattr(JSONResponse, "__call__", spy_jr_call)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(jr_calls) == 1
        monkeypatch.undo()

        resp_calls: list[bool] = []
        orig_resp_call = Response.__call__

        async def spy_resp_call(
            self: Response, scope: Any, receive: Any, send: Any
        ) -> None:
            resp_calls.append(True)
            await orig_resp_call(self, scope, receive, send)

        monkeypatch.setattr(Response, "__call__", spy_resp_call)
        assert client.get("/typed").content == b'{"id":7,"name":"seven"}'
        assert len(resp_calls) >= 1
        monkeypatch.undo()

        # 2. Monkeypatch AsyncExitStack.__init__ / __aenter__ / __aexit__
        aes_inits: list[bool] = []
        orig_aes_init = AsyncExitStack.__init__

        def spy_aes_init(self: AsyncExitStack) -> None:
            aes_inits.append(True)
            orig_aes_init(self)

        monkeypatch.setattr(AsyncExitStack, "__init__", spy_aes_init)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(aes_inits) >= 3
        monkeypatch.undo()

        aes_aenters: list[bool] = []
        orig_aes_aenter = AsyncExitStack.__aenter__

        async def spy_aes_aenter(self: AsyncExitStack) -> AsyncExitStack:
            aes_aenters.append(True)
            return await orig_aes_aenter(self)

        monkeypatch.setattr(AsyncExitStack, "__aenter__", spy_aes_aenter)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(aes_aenters) >= 3
        monkeypatch.undo()

        aes_aexits: list[bool] = []
        orig_aes_aexit = AsyncExitStack.__aexit__

        async def spy_aes_aexit(self: AsyncExitStack, *exc_details: Any) -> bool | None:
            aes_aexits.append(True)
            return await orig_aes_aexit(self, *exc_details)

        monkeypatch.setattr(AsyncExitStack, "__aexit__", spy_aes_aexit)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(aes_aexits) >= 3
        monkeypatch.undo()

        # Monkeypatch AsyncExitStack symbol in middleware.asyncexitstack & routing
        mw_stack_hits: list[bool] = []

        class _SpyStack(AsyncExitStack):
            def __init__(self) -> None:
                mw_stack_hits.append(True)
                super().__init__()

        monkeypatch.setattr(astack_mw_mod, "AsyncExitStack", _SpyStack)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(mw_stack_hits) == 1
        monkeypatch.undo()

        mw_stack_hits.clear()
        monkeypatch.setattr(astack_mw_mod, "AsyncExitStack", _SpyStack)
        monkeypatch.setattr(routing_mod, "AsyncExitStack", _SpyStack)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(mw_stack_hits) >= 3
        monkeypatch.undo()

        # 3. Monkeypatch Request.__init__ and HTTPConnection.__init__
        req_inits: list[bool] = []
        orig_req_init = Request.__init__

        def spy_req_init(self: Request, *args: Any, **kwargs: Any) -> None:
            req_inits.append(True)
            orig_req_init(self, *args, **kwargs)

        monkeypatch.setattr(Request, "__init__", spy_req_init)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(req_inits) == 1
        monkeypatch.undo()

        conn_inits: list[bool] = []
        orig_conn_init = starlette_requests.HTTPConnection.__init__

        def spy_conn_init(
            self: starlette_requests.HTTPConnection, *args: Any, **kwargs: Any
        ) -> None:
            conn_inits.append(True)
            orig_conn_init(self, *args, **kwargs)

        monkeypatch.setattr(
            starlette_requests.HTTPConnection, "__init__", spy_conn_init
        )
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(conn_inits) == 1
        monkeypatch.undo()

        # 4. Monkeypatch APIRouter.app (before app init, since Starlette binds
        #    router.middleware_stack = self.app in Router.__init__), APIRoute.handle, APIRoute.matches
        router_app_hits: list[bool] = []
        orig_router_app = APIRouter.app

        async def spy_router_app(
            self: APIRouter, scope: Any, receive: Any, send: Any
        ) -> None:
            router_app_hits.append(True)
            await orig_router_app(self, scope, receive, send)

        monkeypatch.setattr(APIRouter, "app", spy_router_app)
        app_rspy = FastAPI()

        @app_rspy.get("/rspy")
        async def ep_rspy() -> dict[str, int]:
            return {"ok": 1}

        with TestClient(app_rspy, raise_server_exceptions=True) as c_rspy:
            assert c_rspy.get("/rspy").content == b'{"ok":1}'
        assert len(router_app_hits) >= 1
        monkeypatch.undo()

        handle_hits: list[bool] = []
        orig_handle = APIRoute.handle

        async def spy_handle(
            self: APIRoute, scope: Any, receive: Any, send: Any
        ) -> None:
            handle_hits.append(True)
            await orig_handle(self, scope, receive, send)

        monkeypatch.setattr(APIRoute, "handle", spy_handle)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(handle_hits) == 1
        monkeypatch.undo()

        matches_hits: list[bool] = []
        orig_matches = APIRoute.matches

        def spy_matches(self: APIRoute, scope: Any) -> Any:
            matches_hits.append(True)
            return orig_matches(self, scope)

        monkeypatch.setattr(APIRoute, "matches", spy_matches)
        assert client.get("/v1/items/9").content == b'{"item_id":9}'
        assert len(matches_hits) >= 1
        monkeypatch.undo()

        # 5. Monkeypatch wrap_app_handling_exceptions
        wrap_hits: list[bool] = []
        orig_wrap = routing_mod.wrap_app_handling_exceptions

        def spy_wrap(inner: Any, conn: Any) -> Any:
            wrap_hits.append(True)
            return orig_wrap(inner, conn)

        monkeypatch.setattr(routing_mod, "wrap_app_handling_exceptions", spy_wrap)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(wrap_hits) == 1
        monkeypatch.undo()

        # 6. Replace route.app and router.middleware_stack at runtime
        async def custom_asgi(scope: Any, receive: Any, send: Any) -> None:
            resp = JSONResponse({"replaced_route_app": True})
            await resp(scope, receive, send)

        orig_plain_app = plain_route.app
        monkeypatch.setattr(plain_route, "app", custom_asgi)
        assert client.get("/plain").json() == {"replaced_route_app": True}
        monkeypatch.undo()
        assert plain_route.app is orig_plain_app
        assert client.get("/plain").content == b'{"ok":1}'

        mw_hits: list[bool] = []
        orig_mw_stack = app.router.middleware_stack

        async def custom_router_mw(scope: Any, receive: Any, send: Any) -> None:
            mw_hits.append(True)
            await orig_mw_stack(scope, receive, send)

        monkeypatch.setattr(app.router, "middleware_stack", custom_router_mw)
        assert client.get("/plain").content == b'{"ok":1}'
        assert len(mw_hits) == 1
        monkeypatch.undo()

    # 7. Monkeypatch get_request_handler / request_response / APIRoute.get_route_handler
    #    at route creation time + custom top-level APIRoute subclass
    with TestClient(custom_top_app, raise_server_exceptions=True) as top_client:
        custom_route_hits.clear()
        assert top_client.get("/top").json() == {"custom_top": True}
        assert custom_route_hits == ["/top"]

    grh_hits: list[bool] = []
    orig_grh = routing_mod.get_request_handler

    def spy_grh(*args: Any, **kwargs: Any) -> Any:
        grh_hits.append(True)
        return orig_grh(*args, **kwargs)

    monkeypatch.setattr(routing_mod, "get_request_handler", spy_grh)
    app_grh = FastAPI()

    @app_grh.get("/grh")
    async def ep_grh() -> dict[str, int]:
        return {"g": 1}

    with TestClient(app_grh, raise_server_exceptions=True) as c_grh:
        assert c_grh.get("/grh").json() == {"g": 1}
        assert len(grh_hits) == 1
    monkeypatch.undo()

    rr_hits: list[bool] = []
    orig_rr = routing_mod.request_response

    def spy_rr(func: Any) -> Any:
        rr_hits.append(True)
        return orig_rr(func)

    monkeypatch.setattr(routing_mod, "request_response", spy_rr)
    app_rr = FastAPI()

    @app_rr.get("/rr")
    async def ep_rr() -> dict[str, int]:
        return {"r": 1}

    with TestClient(app_rr, raise_server_exceptions=True) as c_rr:
        assert c_rr.get("/rr").json() == {"r": 1}
        assert len(rr_hits) == 1
    monkeypatch.undo()


# ---------------------------------------------------------------------------
# 3. Body Content-Type, Direct _send, Mid-Request Overrides, Response DI & Limits
# ---------------------------------------------------------------------------


def test_pr57_body_headers_overrides_response_di_and_routing_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Payload(BaseModel):
        name: str
        qty: int

    class _PayloadOut(BaseModel):
        name: str
        qty: int

    app = FastAPI()
    bg_log: list[str] = []

    @app.post("/strict-json", response_model=_PayloadOut)
    async def ep_strict_json(item: _Payload) -> _PayloadOut:
        return _PayloadOut(name=item.name, qty=item.qty)

    @app.put("/strict-json/{item_id}")
    async def ep_put_json(item_id: int, item: _Payload) -> dict[str, Any]:
        return {"id": item_id, "name": item.name, "qty": item.qty}

    app_loose = FastAPI(strict_content_type=False)

    @app_loose.post("/loose-json")
    async def ep_loose_json(item: _Payload) -> dict[str, Any]:
        return {"name": item.name, "qty": item.qty}

    # Direct request._send() followed by unhandled error -> MUST NOT send duplicate start
    @app.get("/direct-send-then-crash")
    async def ep_direct_send_crash(request: Request) -> None:
        await request._send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/plain")],
            }
        )
        raise RuntimeError("crash_after_direct_send")

    # Mid-request dependency_overrides switching dep2 to a callable taking Request
    override_saw_stacks: list[bool] = []

    async def dep2_default() -> str:
        return "default"

    async def dep2_with_req(request: Request) -> str:
        override_saw_stacks.append(
            isinstance(request.scope.get("fastapi_middleware_astack"), AsyncExitStack)
            and isinstance(request.scope.get("fastapi_inner_astack"), AsyncExitStack)
            and isinstance(request.scope.get("fastapi_function_astack"), AsyncExitStack)
        )
        return "overridden_with_req"

    async def dep1_mutates_override() -> str:
        app.dependency_overrides[dep2_default] = dep2_with_req
        return "mutated"

    @app.get("/mid-override")
    async def ep_mid_override(
        a: str = Depends(dep1_mutates_override),
        b: str = Depends(dep2_default),
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    # Response DI (204 / custom headers) + BackgroundTasks on both unannotated & response_model
    @app.get("/resp-di-unannotated", response_model=None)
    async def ep_resp_di_unannotated(
        response: Response, bg: BackgroundTasks, empty: bool = False
    ) -> Any:
        response.headers["x-custom"] = "u1"
        bg.add_task(bg_log.append, "bg_unannotated")
        if empty:
            response.status_code = 204
            return None
        return {"ok": True}

    @app.get("/resp-di-typed", response_model=_PayloadOut)
    async def ep_resp_di_typed(response: Response, bg: BackgroundTasks) -> _PayloadOut:
        response.status_code = 201
        response.headers["x-custom"] = "t1"
        bg.add_task(bg_log.append, "bg_typed")
        return _PayloadOut(name="box", qty=3)

    # Trailing slash redirect + 405 + 404
    sub_edge = APIRouter(prefix="/edge")

    @sub_edge.get("/dir/")
    async def ep_dir() -> dict[str, bool]:
        return {"dir": True}

    @sub_edge.post("/only-post")
    async def ep_only_post() -> dict[str, bool]:
        return {"posted": True}

    app.include_router(sub_edge)

    with TestClient(app, raise_server_exceptions=True) as client:
        raw_body = b'{"name":"bolt","qty":5}'
        # Content-Type variants
        for ct in (
            "application/json",
            "application/json; charset=utf-8",
            "application/vnd.api+json",
        ):
            r_ct = client.post(
                "/strict-json", content=raw_body, headers={"content-type": ct}
            )
            assert r_ct.status_code == 200
            assert r_ct.content == b'{"name":"bolt","qty":5}'

        # Missing Content-Type with strict_content_type=True -> 422
        r_no_ct = client.post("/strict-json", content=raw_body)
        assert r_no_ct.status_code == 422

        # PUT single-param dynamic route with JSON body
        r_put = client.put(
            "/strict-json/11",
            content=raw_body,
            headers={"content-type": "application/json"},
        )
        assert r_put.status_code == 200
        assert r_put.json() == {"id": 11, "name": "bolt", "qty": 5}

        # Monkeypatched Request.headers is respected during content-type check
        hdr_accesses: list[bool] = []
        orig_headers_prop = Request.headers
        assert orig_headers_prop.fget is not None
        fget = orig_headers_prop.fget

        def clean_spy_headers(self: Request) -> Any:
            hdr_accesses.append(True)
            return fget(self)

        monkeypatch.setattr(Request, "headers", property(clean_spy_headers))
        r_hdr_spy = client.post(
            "/strict-json",
            content=raw_body,
            headers={"content-type": "application/json"},
        )
        assert r_hdr_spy.status_code == 200
        assert len(hdr_accesses) >= 1
        monkeypatch.undo()

        # Mid-request override switching dep2 to Request sees all 3 stacks
        app.dependency_overrides.clear()
        override_saw_stacks.clear()
        r_ov = client.get("/mid-override")
        assert r_ov.status_code == 200
        assert r_ov.json() == {"a": "mutated", "b": "overridden_with_req"}
        assert override_saw_stacks == [True]
        app.dependency_overrides.clear()

        # Response DI + BackgroundTasks (200, 204, 201)
        bg_log.clear()
        r_u = client.get("/resp-di-unannotated")
        assert r_u.status_code == 200
        assert r_u.headers["x-custom"] == "u1"
        assert r_u.content == b'{"ok":true}'

        r_u204 = client.get("/resp-di-unannotated?empty=true")
        assert r_u204.status_code == 204
        assert r_u204.headers["x-custom"] == "u1"
        assert r_u204.content == b""

        r_t = client.get("/resp-di-typed")
        assert r_t.status_code == 201
        assert r_t.headers["x-custom"] == "t1"
        assert r_t.content == b'{"name":"box","qty":3}'
        assert bg_log == ["bg_unannotated", "bg_unannotated", "bg_typed"]

        # 404, 405 (Allow), 307 redirect
        assert client.get("/does-not-exist").status_code == 404
        r_405 = client.get("/edge/only-post")
        assert r_405.status_code == 405
        assert "POST" in r_405.headers.get("allow", "")
        r_307 = client.get("/edge/dir", follow_redirects=False)
        assert r_307.status_code == 307
        assert r_307.headers["location"].endswith("/edge/dir/")

    # Direct request._send() then crash -> exactly 1 http.response.start
    async def _check_direct_send_single_start() -> None:
        msgs: list[MutableMapping[str, Any]] = []
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/direct-send-then-crash",
            "raw_path": b"/direct-send-then-crash",
            "query_string": b"",
            "headers": [],
            "server": ("127.0.0.1", 80),
            "client": ("127.0.0.1", 1234),
        }

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            msgs.append(msg)

        with pytest.raises(RuntimeError, match="crash_after_direct_send"):
            await app(scope, receive, send)
        starts = [m for m in msgs if m["type"] == "http.response.start"]
        assert len(starts) == 1

    asyncio.run(_check_direct_send_single_start())

    # strict_content_type=False allows missing Content-Type
    with TestClient(app_loose, raise_server_exceptions=True) as loose_client:
        r_l = loose_client.post("/loose-json", content=b'{"name":"nut","qty":2}')
        assert r_l.status_code == 200
        assert r_l.json() == {"name": "nut", "qty": 2}

    # max_body_size at app, router, and route level
    app_lim = FastAPI(max_body_size=10)

    @app_lim.post("/app-lim")
    async def ep_app_lim(item: _Payload) -> dict[str, str]:
        return {"name": item.name}

    with TestClient(app_lim, raise_server_exceptions=True) as c_lim:
        assert (
            c_lim.post(
                "/app-lim",
                content=b'{"name":"too_long_payload","qty":1}',
                headers={"content-type": "application/json"},
            ).status_code
            == 413
        )

    app_rlim = FastAPI()
    rtr_lim = APIRouter(prefix="/rlim", max_body_size=10)

    @rtr_lim.post("/in-rtr")
    async def ep_in_rtr(item: _Payload) -> dict[str, str]:
        return {"name": item.name}

    app_rlim.include_router(rtr_lim)

    @app_rlim.post("/route-lim", max_body_size=10)
    async def ep_route_lim(item: _Payload) -> dict[str, str]:
        return {"name": item.name}

    with TestClient(app_rlim, raise_server_exceptions=True) as c_rlim:
        big = b'{"name":"too_long_payload","qty":1}'
        assert (
            c_rlim.post(
                "/rlim/in-rtr",
                content=big,
                headers={"content-type": "application/json"},
            ).status_code
            == 413
        )
        assert (
            c_rlim.post(
                "/route-lim",
                content=big,
                headers={"content-type": "application/json"},
            ).status_code
            == 413
        )


# ---------------------------------------------------------------------------
# 4. Concurrency, Streaming Disconnect Teardown & Zero-Leak App GC
# ---------------------------------------------------------------------------


def test_pr57_concurrency_streaming_disconnect_and_gc_lifecycle() -> None:
    open_sessions = 0
    open_audits = 0

    async def db_session() -> AsyncIterator[str]:
        nonlocal open_sessions
        open_sessions += 1
        try:
            yield "db"
        finally:
            open_sessions -= 1

    def audit_session() -> Iterator[str]:
        nonlocal open_audits
        open_audits += 1
        try:
            yield "audit"
        finally:
            open_audits -= 1

    class _ItemIn(BaseModel):
        v: int

    class _ItemOut(BaseModel):
        id: int
        v: int

    app = FastAPI()
    api = APIRouter(prefix="/api")

    @api.get("/static")
    async def ep_static(db: str = Depends(db_session)) -> dict[str, str]:
        return {"db": db}

    @api.get("/single/{item_id}", response_model=_ItemOut)
    async def ep_single(
        item_id: int,
        db: str = Depends(db_session),
        audit: str = Depends(audit_session),
    ) -> _ItemOut:
        return _ItemOut(id=item_id, v=item_id * 2)

    @api.post("/create/{item_id}", response_model=_ItemOut)
    async def ep_create(
        item_id: int, body: _ItemIn, db: str = Depends(db_session)
    ) -> _ItemOut:
        return _ItemOut(id=item_id, v=body.v)

    @api.get("/jsonl-async", response_model=None)
    async def ep_jsonl_async(
        db: str = Depends(db_session),
    ) -> AsyncIterator[dict[str, int]]:
        for i in range(4):
            yield {"i": i}

    @api.get("/jsonl-sync", response_model=None)
    def ep_jsonl_sync(db: str = Depends(db_session)) -> Iterator[dict[str, int]]:
        for i in range(4):
            yield {"s": i}

    @api.get("/raw-chunks")
    async def ep_raw(db: str = Depends(db_session)) -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            for i in range(3):
                yield f"chunk-{i}\n".encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    @api.get("/sse", response_class=EventSourceResponse)
    async def ep_sse(db: str = Depends(db_session)) -> AsyncIterator[dict[str, int]]:
        for i in range(3):
            yield {"e": i}

    disconnect_order: list[str] = []

    async def disc_dep() -> AsyncIterator[str]:
        try:
            yield "dep"
        finally:
            disconnect_order.append("dep_closed")

    @api.get("/disconnect-stream", response_model=None)
    async def ep_disc_stream(
        dep: str = Depends(disc_dep),
    ) -> AsyncIterator[dict[str, int]]:
        try:
            for i in range(50):
                yield {"i": i}
                await asyncio.sleep(0)
        finally:
            disconnect_order.append("gen_closed")

    app.include_router(api)

    async def _run_concurrent_and_disconnect() -> None:
        tasks = []
        for idx in range(1, 9):
            tasks.append(_asgi_request(app, "/api/static"))
            tasks.append(_asgi_request(app, f"/api/single/{idx}"))
            tasks.append(
                _asgi_request(
                    app,
                    f"/api/create/{idx}",
                    method="POST",
                    body=f'{{"v":{idx + 10}}}'.encode(),
                    headers=[(b"content-type", b"application/json")],
                )
            )
            tasks.append(_asgi_request(app, "/api/jsonl-async"))
            tasks.append(_asgi_request(app, "/api/jsonl-sync"))
            tasks.append(_asgi_request(app, "/api/raw-chunks"))
            tasks.append(_asgi_request(app, "/api/sse"))

        results = await asyncio.gather(*tasks)
        for status, _, body, msgs in results:
            assert status == 200
            assert body
            starts = [m for m in msgs if m["type"] == "http.response.start"]
            assert len(starts) == 1

        # Verify mid-stream client disconnect closes generator BEFORE request yield dep
        disconnect_order.clear()
        status_d, _, _, msgs_d = await _asgi_request(
            app, "/api/disconnect-stream", disconnect_after_chunks=2
        )
        assert status_d == 200
        starts_d = [m for m in msgs_d if m["type"] == "http.response.start"]
        assert len(starts_d) == 1
        assert disconnect_order == ["gen_closed", "dep_closed"]

    asyncio.run(_run_concurrent_and_disconnect())
    assert open_sessions == 0
    assert open_audits == 0

    # Zero-leak GC of dynamic FastAPI apps with nested routers & warmed routes
    refs: list[weakref.ref[FastAPI]] = []
    for i in range(15):
        dyn_app = FastAPI()
        dyn_rtr = APIRouter(prefix=f"/dyn{i}")

        @dyn_rtr.get("/ping")
        async def _dyn_ping() -> dict[str, int]:
            return {"ok": 1}

        @dyn_rtr.get("/item/{item_id}")
        async def _dyn_item(item_id: int) -> dict[str, int]:
            return {"id": item_id}

        dyn_app.include_router(dyn_rtr)
        st1, _, b1, _ = asyncio.run(_asgi_request(dyn_app, f"/dyn{i}/ping"))
        st2, _, b2, _ = asyncio.run(_asgi_request(dyn_app, f"/dyn{i}/item/3"))
        assert st1 == 200 and b1 == b'{"ok":1}'
        assert st2 == 200 and b2 == b'{"id":3}'
        refs.append(weakref.ref(dyn_app))
        del dyn_app, dyn_rtr, _dyn_ping, _dyn_item

    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"Expected 0 leaked FastAPI apps, found {alive}"
