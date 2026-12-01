"""PR #59 Step 0 semantic-lock test suite: Zero-Redundancy HTTP Dispatch & Positional DI Execution.

Locks exact pre-PR#59 behavior BEFORE any production edits across:
1. Cross-module `AsyncExitStack` monkeypatch, deleted keys in `starlette._exception_handler`,
   and direct non-`FastAPI.__call__` bypasses (custom middleware, direct `app.router`/`route.app`).
2. TOCTOU mutations during `await receive()` (`dependency_overrides`, `Request.json`, `Headers`,
   `Headers.get`/`__getitem__`, `QueryParams`, `solve_dependencies`, `scope["headers"]`,
   missing `scope["headers"]`, `need_all_stacks=True`).
3. TOCTOU during custom streaming `AsyncIterable.__aiter__()` and `scope="function"` yield
   dependency teardown on JSONL / raw / SSE streams.
4. Non-empty vs empty query model/scalar extraction (`_extract_pos_call_args`), 422 `loc` parity,
   `QueryParams.__init__` monkeypatching, and custom `Request` subclass `@property def scope`
   no-side-effect bailout.
5. Multi-step `async yield` dependency `req_batch` LIFO & `function`/`request` scope isolation
   across `_STEP_SEC_HEADER_POS`, `_STEP_SINGLE_HEADER_POS`, `_STEP_SEC_SCOPES_POS`,
   `_STEP_COMPILED_POS`, and `_STEP_PURE_POS` (including interleaved manual `push_async_callback`,
   raised `HTTPException`, and mid-chain `enter_async_context` monkeypatch).
6. Backward-compatible keyword invocation of `_execute_compiled_plan` /
   `_execute_compiled_plan_sync`, `Content-Length` boundary parity (`0..8192` bytes), and
   `response_model` default vs non-default serialization flags.
"""

import asyncio
from abc import ABCMeta
from collections.abc import AsyncIterable, AsyncIterator, Callable, MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any, Self

import fastapi.dependencies.utils as dep_utils
import fastapi.routing as routing_mod
import pytest
import starlette._exception_handler as starlette_exc_handler
import starlette.datastructures as starlette_ds
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Security
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.security import SecurityScopes
from pydantic import BaseModel, Field


async def _run_asgi(
    app: Any,
    path: str,
    *,
    method: str = "GET",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    include_headers_key: bool = True,
    body: bytes = b"",
    receive_fn: Callable[[], Any] | None = None,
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
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    if include_headers_key:
        scope["headers"] = list(headers) if headers is not None else []

    body_sent = False
    disconnect_ev = asyncio.Event()

    async def _default_receive() -> dict[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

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

    await app(scope, receive_fn if receive_fn is not None else _default_receive, _send)
    return status_code, resp_headers, b"".join(chunks)


def _header_dict(headers: list[tuple[bytes, bytes]]) -> dict[bytes, bytes]:
    return {k.lower(): v for k, v in headers}


class _ItemIn(BaseModel):
    name: str
    count: int = 1


class _ItemOut(BaseModel):
    item_name: str = Field(serialization_alias="itemName")
    note: str | None = None


class _PaginationQuery(BaseModel):
    limit: int = Field(default=10, ge=1)
    offset: int = Field(default=0, ge=0)


def test_pr59_cross_module_astack_and_exc_ns_guard_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock cross-module AsyncExitStack monkeypatch, deleted exc-handler NS keys, and bypasses."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.get("/json")
        async def _ep_json() -> dict[str, int]:
            return {"ok": 1}

        @app.get("/stream", response_class=StreamingResponse)
        async def _ep_stream() -> AsyncIterator[bytes]:
            yield b"hello"
            yield b"-world"

        # Warm both routes first
        st, _, b = await _run_asgi(app, "/json")
        assert st == 200 and b == b'{"ok":1}'
        st, _, b = await _run_asgi(app, "/stream")
        assert st == 200 and b == b"hello-world"

        # 1A: Patch fastapi.routing.AsyncExitStack ONLY (leaving middleware default)
        custom_entries = 0
        custom_exits = 0

        class _TrackedExitStackMeta(ABCMeta):
            def __instancecheck__(cls, instance: Any) -> bool:
                return isinstance(instance, AsyncExitStack)

        class _TrackedExitStack(AsyncExitStack, metaclass=_TrackedExitStackMeta):
            async def __aenter__(self) -> Self:
                nonlocal custom_entries
                custom_entries += 1
                return await super().__aenter__()

            async def __aexit__(self, *exc_details: Any) -> bool | None:
                nonlocal custom_exits
                custom_exits += 1
                return await super().__aexit__(*exc_details)

        with monkeypatch.context() as mp:
            mp.setattr(routing_mod, "AsyncExitStack", _TrackedExitStack)
            st, _, b = await _run_asgi(app, "/json")
            assert st == 200 and b == b'{"ok":1}'
            assert custom_entries >= 2 and custom_exits == custom_entries

            before_stream = custom_entries
            st, _, b = await _run_asgi(app, "/stream")
            assert st == 200 and b == b"hello-world"
            assert custom_entries >= before_stream + 2
            assert custom_exits == custom_entries

        # 1B: Delete each guarded key from starlette._exception_handler.__dict__
        for ns_key in (
            "HTTPException",
            "_lookup_exception_handler",
            "is_async_callable",
            "run_in_threadpool",
        ):
            with monkeypatch.context() as mp:
                mp.delitem(starlette_exc_handler.__dict__, ns_key, raising=False)
                st_j, _, b_j = await _run_asgi(app, "/json")
                assert st_j == 200 and b_j == b'{"ok":1}'
                st_s, _, b_s = await _run_asgi(app, "/stream")
                assert st_s == 200 and b_s == b"hello-world"

        # 1C: Bypass FastAPI.__call__ via custom middleware & direct app.router
        mw_hits = 0
        app_mw = FastAPI()

        class _PassThroughMW:
            def __init__(self, inner: Any) -> None:
                self.inner = inner

            async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
                nonlocal mw_hits
                mw_hits += 1
                await self.inner(scope, receive, send)

        app_mw.add_middleware(_PassThroughMW)

        @app_mw.get("/mw-json")
        async def _ep_mw_json() -> dict[str, str]:
            return {"via": "mw"}

        @app_mw.get("/mw-stream", response_class=StreamingResponse)
        async def _ep_mw_stream() -> AsyncIterator[bytes]:
            yield b"mw-stream"

        st, _, b = await _run_asgi(app_mw, "/mw-json")
        assert st == 200 and b == b'{"via":"mw"}' and mw_hits == 1
        st, _, b = await _run_asgi(app_mw, "/mw-stream")
        assert st == 200 and b == b"mw-stream" and mw_hits == 2

        # Direct call to app.router (bypassing FastAPI.__call__, with middleware astack in scope)
        async def _router_with_mw_stack(scope: Any, receive: Any, send: Any) -> None:
            async with AsyncExitStack() as mw_stack:
                scope["fastapi_middleware_astack"] = mw_stack
                await app.router(scope, receive, send)

        st, _, b = await _run_asgi(_router_with_mw_stack, "/json")
        assert st == 200 and b == b'{"ok":1}'
        st, _, b = await _run_asgi(_router_with_mw_stack, "/stream")
        assert st == 200 and b == b"hello-world"

    asyncio.run(_scenario())


def test_pr59_body_receive_toctou_and_headers_guard_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock all TOCTOU mutations occurring during await receive() on JSON body routes."""

    async def _scenario() -> None:
        def _dep() -> str:
            return "orig"

        app = FastAPI()

        @app.post("/items", response_model=_ItemOut)
        async def _create_item(payload: _ItemIn, tag: str = Depends(_dep)) -> _ItemOut:
            return _ItemOut(item_name=f"{payload.name}:{tag}", note=None)

        @app.post("/items-with-req")
        async def _create_with_req(
            payload: _ItemIn, req: Request, tag: str = Depends(_dep)
        ) -> dict[str, Any]:
            return {
                "name": payload.name,
                "tag": tag,
                "ct": req.headers.get("content-type"),
            }

        json_hdrs = [(b"content-type", b"application/json")]
        body_bytes = b'{"name":"widget","count":2}'

        # Warm both routes
        st, _, b = await _run_asgi(
            app, "/items", method="POST", headers=json_hdrs, body=body_bytes
        )
        assert st == 200 and b == b'{"itemName":"widget:orig","note":null}'
        st, _, b = await _run_asgi(
            app, "/items-with-req", method="POST", headers=json_hdrs, body=body_bytes
        )
        assert st == 200 and b'"tag":"orig"' in b

        # 2A: Mutate dependency_overrides during await receive()
        async def _receive_mutating_overrides() -> dict[str, Any]:
            app.dependency_overrides[_dep] = lambda: "mutated"
            return {"type": "http.request", "body": body_bytes, "more_body": False}

        try:
            st, _, b = await _run_asgi(
                app,
                "/items",
                method="POST",
                headers=json_hdrs,
                receive_fn=_receive_mutating_overrides,
            )
            assert st == 200 and b == b'{"itemName":"widget:mutated","note":null}'
        finally:
            app.dependency_overrides.clear()

        # 2B: Monkeypatch Request.json / Headers / Headers.get / solve_dependencies during receive()
        req_json_calls = 0
        orig_req_json = Request.json

        async def _patched_req_json(self: Request) -> Any:
            nonlocal req_json_calls
            req_json_calls += 1
            return await orig_req_json(self)

        with monkeypatch.context() as mp:

            async def _receive_patch_req_json() -> dict[str, Any]:
                mp.setattr(Request, "json", _patched_req_json)
                return {
                    "type": "http.request",
                    "body": body_bytes,
                    "more_body": False,
                }

            st, _, b = await _run_asgi(
                app,
                "/items",
                method="POST",
                headers=json_hdrs,
                receive_fn=_receive_patch_req_json,
            )
            assert st == 200 and req_json_calls == 1

        hdr_get_calls = 0
        orig_hdr_get = starlette_ds.Headers.get

        def _patched_hdr_get(
            self: starlette_ds.Headers, key: str, default: Any = None
        ) -> Any:
            nonlocal hdr_get_calls
            hdr_get_calls += 1
            return orig_hdr_get(self, key, default)

        with monkeypatch.context() as mp:

            async def _receive_patch_hdr_get() -> dict[str, Any]:
                mp.setattr(starlette_ds.Headers, "get", _patched_hdr_get)
                return {
                    "type": "http.request",
                    "body": body_bytes,
                    "more_body": False,
                }

            st, _, b = await _run_asgi(
                app,
                "/items",
                method="POST",
                headers=json_hdrs,
                receive_fn=_receive_patch_hdr_get,
            )
            assert st == 200 and hdr_get_calls >= 1

        solve_dep_calls = 0
        orig_solve_deps = routing_mod.solve_dependencies

        async def _patched_solve_deps(*a: Any, **kw: Any) -> Any:
            nonlocal solve_dep_calls
            solve_dep_calls += 1
            return await orig_solve_deps(*a, **kw)

        with monkeypatch.context() as mp:

            async def _receive_patch_solve() -> dict[str, Any]:
                mp.setattr(routing_mod, "solve_dependencies", _patched_solve_deps)
                return {
                    "type": "http.request",
                    "body": body_bytes,
                    "more_body": False,
                }

            st, _, b = await _run_asgi(
                app,
                "/items",
                method="POST",
                headers=json_hdrs,
                receive_fn=_receive_patch_solve,
            )
            assert st == 200 and solve_dep_calls == 1

        # 2C: Mutate scope["headers"] during receive(), plus strict vs non-strict missing headers
        app_strict = FastAPI(strict_content_type=True)

        @app_strict.post("/strict")
        async def _ep_strict(payload: _ItemIn) -> dict[str, str]:
            return {"name": payload.name}

        app_lax = FastAPI(strict_content_type=False)

        @app_lax.post("/lax")
        async def _ep_lax(payload: _ItemIn) -> dict[str, str]:
            return {"name": payload.name}

        # Warm
        assert (
            await _run_asgi(
                app_strict,
                "/strict",
                method="POST",
                headers=json_hdrs,
                body=body_bytes,
            )
        )[0] == 200
        assert (
            await _run_asgi(
                app_lax, "/lax", method="POST", headers=json_hdrs, body=body_bytes
            )
        )[0] == 200

        # Missing content-type -> 422 on strict with empty headers;
        # missing scope["headers"] key raises KeyError inside Starlette Headers -> 400 on both.
        st_s_empty, _, _ = await _run_asgi(
            app_strict, "/strict", method="POST", headers=[], body=body_bytes
        )
        assert st_s_empty == 422
        st_s_missing, _, _ = await _run_asgi(
            app_strict,
            "/strict",
            method="POST",
            include_headers_key=False,
            body=body_bytes,
        )
        assert st_s_missing == 400
        st_l_missing, _, _ = await _run_asgi(
            app_lax,
            "/lax",
            method="POST",
            include_headers_key=False,
            body=body_bytes,
        )
        assert st_l_missing == 400

        # Mutate scope["headers"] in-place inside receive() from text/plain -> application/json
        class _MutatingHeaderMW:
            def __init__(self, inner: Any) -> None:
                self.inner = inner

            async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
                async def _wrapped_receive() -> Any:
                    scope["headers"] = [(b"content-type", b"application/json")]
                    return await receive()

                await self.inner(scope, _wrapped_receive, send)

        st_mut, _, b_mut = await _run_asgi(
            _MutatingHeaderMW(app_strict),
            "/strict",
            method="POST",
            headers=[(b"content-type", b"text/plain")],
            body=body_bytes,
        )
        assert st_mut == 200 and b_mut == b'{"name":"widget"}'

        # 2D: need_all_stacks=True route with custom receive()
        st_req, _, b_req = await _run_asgi(
            app,
            "/items-with-req",
            method="POST",
            headers=json_hdrs,
            body=body_bytes,
        )
        assert st_req == 200 and b'"ct":"application/json"' in b_req

    asyncio.run(_scenario())


def test_pr59_streaming_aiter_and_function_teardown_toctou_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock streaming TOCTOU inside custom AsyncIterable.__aiter__() and function-dep teardown."""

    async def _scenario() -> None:
        patched_calls: list[str] = []
        orig_stream_response = StreamingResponse.stream_response

        async def _spy_stream_response(self: StreamingResponse, send: Any) -> None:
            patched_calls.append(self.media_type or "raw")
            await orig_stream_response(self, send)

        # 3A: Custom AsyncIterable.__aiter__() monkeypatches StreamingResponse.stream_response
        with monkeypatch.context() as mp:

            class _PatchingIterable:
                def __init__(self, items: list[Any]) -> None:
                    self._items = items

                def __aiter__(self) -> AsyncIterator[Any]:
                    mp.setattr(
                        StreamingResponse, "stream_response", _spy_stream_response
                    )
                    items = self._items

                    async def _gen() -> AsyncIterator[Any]:
                        for it in items:
                            yield it

                    return _gen()

            app_aiter = FastAPI()

            @app_aiter.get("/aiter-jsonl")
            async def _ep_aiter_jsonl() -> AsyncIterable[_ItemOut]:
                yield _ItemOut(item_name="placeholder")

            @app_aiter.get("/aiter-raw", response_class=StreamingResponse)
            async def _ep_aiter_raw() -> AsyncIterator[bytes]:
                yield b"placeholder"

            # Warm routes first so _FusedAPIRouteApp is constructed with is_async_gen=True,
            # then replace dependant.call with a factory returning a custom AsyncIterable
            # so _create_async_stream_content calls __aiter__() on a non-AsyncGeneratorType.
            assert (await _run_asgi(app_aiter, "/aiter-jsonl"))[0] == 200
            assert (await _run_asgi(app_aiter, "/aiter-raw"))[0] == 200

            for r in app_aiter.routes:
                if isinstance(r, routing_mod.APIRoute) and r.path == "/aiter-jsonl":
                    r.dependant.call = lambda: _PatchingIterable(
                        [_ItemOut(item_name="a1")]
                    )
                elif isinstance(r, routing_mod.APIRoute) and r.path == "/aiter-raw":
                    r.dependant.call = lambda: _PatchingIterable([b"raw1"])

            st1, _, b1 = await _run_asgi(app_aiter, "/aiter-jsonl")
            assert st1 == 200 and b'"itemName":"a1"' in b1
            assert patched_calls == ["application/jsonl"]

            mp.undo()
            patched_calls.clear()

            st2, _, b2 = await _run_asgi(app_aiter, "/aiter-raw")
            assert st2 == 200 and b2 == b"raw1"
            assert patched_calls == ["raw"]

        # 3B: scope="function" yield dependency cleanup patches StreamingResponse.stream_response
        async def _run_fn_teardown_case(kind: str) -> None:
            patched_calls.clear()
            with monkeypatch.context() as mp:
                app_fn = FastAPI()

                async def _fn_dep() -> AsyncIterator[None]:
                    try:
                        yield
                    finally:
                        mp.setattr(
                            StreamingResponse,
                            "stream_response",
                            _spy_stream_response,
                        )

                if kind == "jsonl":

                    @app_fn.get("/fn-stream")
                    async def _ep_fn_jsonl(
                        _: None = Depends(_fn_dep, scope="function"),
                    ) -> AsyncIterable[_ItemOut]:
                        yield _ItemOut(item_name="fn1")

                    expected_mt = "application/jsonl"
                elif kind == "raw":

                    @app_fn.get("/fn-stream", response_class=StreamingResponse)
                    async def _ep_fn_raw(
                        _: None = Depends(_fn_dep, scope="function"),
                    ) -> AsyncIterator[bytes]:
                        yield b"fn-raw"

                    expected_mt = "raw"
                else:

                    @app_fn.get("/fn-stream", response_class=EventSourceResponse)
                    async def _ep_fn_sse(
                        _: None = Depends(_fn_dep, scope="function"),
                    ) -> AsyncIterable[_ItemOut]:
                        yield _ItemOut(item_name="fn-sse")

                    expected_mt = "text/event-stream"

                st, _, body = await _run_asgi(app_fn, "/fn-stream")
                assert st == 200 and body
                assert patched_calls == [expected_mt]

        for kind in ("jsonl", "raw", "sse"):
            await _run_fn_teardown_case(kind)

        # 3C: Normal async generator without function dep streams cleanly
        app_plain = FastAPI()

        @app_plain.get("/plain-jsonl")
        async def _ep_plain_jsonl() -> AsyncIterable[_ItemOut]:
            yield _ItemOut(item_name="ok")

        st, hdrs, body = await _run_asgi(app_plain, "/plain-jsonl")
        assert st == 200
        assert _header_dict(hdrs)[b"content-type"] == b"application/jsonl"
        assert body == b'{"itemName":"ok","note":null}\n'

    asyncio.run(_scenario())


def test_pr59_query_short_circuit_and_custom_request_scope_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock query extraction on empty/non-empty/invalid queries, monkeypatches & custom Request."""

    async def _scenario() -> None:
        async def _tenant_dep(x_tenant: str = Header(default="t0")) -> str:
            return x_tenant

        app = FastAPI()

        @app.get("/qm")
        async def _ep_qm(
            q: Annotated[_PaginationQuery, Query()],
            tenant: str = Depends(_tenant_dep),
        ) -> dict[str, Any]:
            return {"limit": q.limit, "offset": q.offset, "tenant": tenant}

        @app.get("/qs")
        async def _ep_qs(
            limit: int = 10,
            tag: str = "all",
            tenant: str = Depends(_tenant_dep),
        ) -> dict[str, Any]:
            return {"limit": limit, "tag": tag, "tenant": tenant}

        # Warm both routes with empty & non-empty query strings
        st, _, b = await _run_asgi(app, "/qm")
        assert st == 200 and b == b'{"limit":10,"offset":0,"tenant":"t0"}'
        st, _, b = await _run_asgi(
            app,
            "/qm",
            query_string=b"limit=20&offset=5",
            headers=[(b"x-tenant", b"acme")],
        )
        assert st == 200 and b == b'{"limit":20,"offset":5,"tenant":"acme"}'

        # 422 parity on invalid query
        st_err, _, b_err = await _run_asgi(app, "/qm", query_string=b"limit=0")
        assert st_err == 422 and b'"loc":["query","limit"]' in b_err

        # Scalar query defaults & overrides
        st, _, b = await _run_asgi(app, "/qs")
        assert st == 200 and b == b'{"limit":10,"tag":"all","tenant":"t0"}'
        st, _, b = await _run_asgi(app, "/qs", query_string=b"limit=25&tag=vip")
        assert st == 200 and b == b'{"limit":25,"tag":"vip","tenant":"t0"}'

        # Monkeypatched QueryParams.__init__ must trigger on BOTH empty and non-empty query strings
        qp_init_calls = 0
        orig_qp_init = starlette_ds.QueryParams.__init__

        def _spy_qp_init(self: starlette_ds.QueryParams, *a: Any, **kw: Any) -> None:
            nonlocal qp_init_calls
            qp_init_calls += 1
            orig_qp_init(self, *a, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(starlette_ds.QueryParams, "__init__", _spy_qp_init)
            st, _, _ = await _run_asgi(app, "/qm")
            assert st == 200 and qp_init_calls >= 1
            prev = qp_init_calls
            st, _, _ = await _run_asgi(app, "/qm", query_string=b"limit=15&offset=2")
            assert st == 200 and qp_init_calls > prev
            prev = qp_init_calls
            st, _, _ = await _run_asgi(app, "/qs")
            assert st == 200 and qp_init_calls > prev
            prev = qp_init_calls
            st, _, _ = await _run_asgi(app, "/qs", query_string=b"limit=7&tag=x")
            assert st == 200 and qp_init_calls > prev

        # 4B: Custom Request subclass with side-effecting @property def scope
        # Verify _extract_pos_call_args bails out BEFORE touching .scope!
        route_qm = next(
            r
            for r in app.routes
            if isinstance(r, routing_mod.APIRoute) and r.path == "/qm"
        )
        route_qs = next(
            r
            for r in app.routes
            if isinstance(r, routing_mod.APIRoute) and r.path == "/qs"
        )
        assert route_qm.dependant._runtime_cache is not None
        assert route_qs.dependant._runtime_cache is not None
        qm_plan = route_qm.dependant._runtime_cache.solve_plan
        qs_plan = route_qs.dependant._runtime_cache.solve_plan
        assert qm_plan is not None and qm_plan.root.pos_plan is not None
        assert qs_plan is not None and qs_plan.root.pos_plan is not None

        scope_reads = 0

        class _SideEffectScopeRequest(Request):
            def __init__(self, raw_scope: MutableMapping[str, Any]) -> None:
                self._raw_scope = raw_scope

            @property
            def scope(self) -> MutableMapping[str, Any]:
                nonlocal scope_reads
                scope_reads += 1
                return self._raw_scope

        custom_req = _SideEffectScopeRequest(
            {"type": "http", "query_string": b"", "headers": []}
        )
        handled_qm, *_ = dep_utils._extract_pos_call_args(
            qm_plan.root.pos_plan,
            custom_req,
            dep_utils.Undefined,
            False,
            ["t0"],
            None,
            None,
            (),
            "",
            dep_utils._MISSING,
        )
        assert handled_qm is False and scope_reads == 0

        handled_qs, *_ = dep_utils._extract_pos_call_args(
            qs_plan.root.pos_plan,
            custom_req,
            dep_utils.Undefined,
            False,
            ["t0"],
            None,
            None,
            (),
            "",
            dep_utils._MISSING,
        )
        assert handled_qs is False and scope_reads == 0

    asyncio.run(_scenario())


def test_pr59_multistep_async_gen_req_batch_lifo_and_scope_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock LIFO teardown & function/request scope isolation across all 5 positional step kinds."""

    async def _scenario() -> None:
        events: list[str] = []

        # _STEP_SEC_HEADER_POS (SecurityScopes + Header, scope="request")
        async def _sec_hdr_gen(
            scopes: SecurityScopes, x_a: str = Header(default="a")
        ) -> AsyncIterator[str]:
            events.append(f"enter:sec_hdr:{scopes.scope_str}:{x_a}")
            try:
                yield f"{scopes.scope_str}:{x_a}"
            finally:
                events.append("exit:sec_hdr")

        # _STEP_SINGLE_HEADER_POS (Header + dep, scope="request")
        async def _single_hdr_gen(
            a: str = Security(_sec_hdr_gen, scopes=["read"]),
            x_b: str = Header(default="b"),
        ) -> AsyncIterator[str]:
            events.append(f"enter:single_hdr:{x_b}")
            try:
                yield f"{a}|{x_b}"
            finally:
                events.append("exit:single_hdr")

        # _STEP_SEC_SCOPES_POS (SecurityScopes + dep, scope="request")
        async def _sec_scopes_gen(
            scopes: SecurityScopes,
            b: str = Depends(_single_hdr_gen),
        ) -> AsyncIterator[str]:
            events.append(f"enter:sec_scopes:{scopes.scope_str}")
            try:
                yield f"{b}|{scopes.scope_str}"
            finally:
                events.append("exit:sec_scopes")

        # _STEP_COMPILED_POS (Query + Header + dep, scope="request")
        async def _compiled_pos_gen(
            c: str = Security(_sec_scopes_gen, scopes=["write"]),
            x_c: str = Header(default="c"),
            q_flag: int = 7,
        ) -> AsyncIterator[str]:
            events.append(f"enter:compiled:{x_c}:{q_flag}")
            try:
                yield f"{c}|{x_c}:{q_flag}"
            finally:
                events.append("exit:compiled")

        # _STEP_PURE_POS (dep-only, scope="function")
        async def _fn_pure_gen(
            d: str = Depends(_compiled_pos_gen),
        ) -> AsyncIterator[str]:
            events.append("enter:fn_pure")
            try:
                yield f"{d}|fn"
            finally:
                events.append("exit:fn_pure")

        # _STEP_PURE_POS (dep-only, scope="request")
        async def _req_pure_gen(
            e: str = Depends(_compiled_pos_gen),
        ) -> AsyncIterator[str]:
            events.append("enter:req_pure")
            try:
                yield f"{e}|req"
            finally:
                events.append("exit:req_pure")

        app = FastAPI()

        @app.get("/chain")
        async def _ep_chain(
            fn_val: str = Depends(_fn_pure_gen, scope="function"),
            req_val: str = Depends(_req_pure_gen, scope="request"),
            fail: int = 0,
        ) -> dict[str, str]:
            events.append("endpoint")
            if fail:
                raise HTTPException(status_code=418, detail="teapot")
            return {"fn": fn_val, "req": req_val}

        # Run twice (cold + warm compiled plan) for 200
        expected_normal = [
            "enter:sec_hdr:write read:a",
            "enter:single_hdr:b",
            "enter:sec_scopes:write",
            "enter:compiled:c:7",
            "enter:fn_pure",
            "enter:req_pure",
            "endpoint",
            "exit:fn_pure",
            "exit:req_pure",
            "exit:compiled",
            "exit:sec_scopes",
            "exit:single_hdr",
            "exit:sec_hdr",
        ]
        for _ in range(2):
            events.clear()
            st, _, b = await _run_asgi(app, "/chain")
            assert st == 200 and b'"fn":' in b
            assert events == expected_normal

        # Raised HTTPException(418) preserves identical strict LIFO order
        events.clear()
        st, _, _ = await _run_asgi(app, "/chain", query_string=b"fail=1")
        assert st == 418
        assert events == expected_normal

        # Interleaved manual push_async_callback on request_stack between two request-scoped gens
        interleaved: list[str] = []
        app_manual = FastAPI()

        async def _g1(req: Request) -> AsyncIterator[str]:
            interleaved.append("enter:g1")

            async def _manual_cb() -> None:
                interleaved.append("exit:manual_cb")

            try:
                yield "v1"
            finally:
                interleaved.append("exit:g1")

        async def _push_manual(req: Request, v1: str = Depends(_g1)) -> str:
            async def _manual_cb() -> None:
                interleaved.append("exit:manual_cb")

            req.scope["fastapi_inner_astack"].push_async_callback(_manual_cb)
            interleaved.append("pushed:manual_cb")
            return v1

        async def _g2(
            v: str = Depends(_push_manual), x_k: str = Header(default="k")
        ) -> AsyncIterator[str]:
            interleaved.append(f"enter:g2:{x_k}")
            try:
                yield f"{v}:{x_k}"
            finally:
                interleaved.append("exit:g2")

        @app_manual.get("/interleaved")
        async def _ep_interleaved(val: str = Depends(_g2)) -> dict[str, str]:
            interleaved.append("endpoint")
            return {"val": val}

        for _ in range(2):
            interleaved.clear()
            st, _, b = await _run_asgi(app_manual, "/interleaved")
            assert st == 200 and b == b'{"val":"v1:k"}'
            assert interleaved == [
                "enter:g1",
                "pushed:manual_cb",
                "enter:g2:k",
                "endpoint",
                "exit:g2",
                "exit:manual_cb",
                "exit:g1",
            ]

        # Monkeypatched AsyncExitStack.enter_async_context still falls back cleanly
        enter_ctx_calls = 0
        orig_enter_ctx = AsyncExitStack.enter_async_context

        async def _spy_enter_ctx(self: AsyncExitStack, cm: Any) -> Any:
            nonlocal enter_ctx_calls
            enter_ctx_calls += 1
            return await orig_enter_ctx(self, cm)

        with monkeypatch.context() as mp:
            mp.setattr(AsyncExitStack, "enter_async_context", _spy_enter_ctx)
            events.clear()
            st, _, _ = await _run_asgi(app, "/chain")
            assert st == 200
            assert enter_ctx_calls >= 6
            assert events == expected_normal

    asyncio.run(_scenario())


def test_pr59_positional_plan_kwargs_compat_and_content_length_locks() -> None:
    """Lock keyword-arg compatibility of compiled plan runners & Content-Length boundary parity."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.get("/sync-ep")
        async def _ep_sync(limit: int = 5) -> dict[str, int]:
            return {"limit": limit}

        @app.get("/payload/{size}")
        async def _ep_payload(size: int) -> str:
            return "x" * size

        @app.get("/model-default", response_model=_ItemOut)
        async def _ep_model_default(size: int = 10) -> _ItemOut:
            return _ItemOut(item_name="a" * size, note=None)

        @app.get(
            "/model-exclude-none",
            response_model=_ItemOut,
            response_model_exclude_none=True,
        )
        async def _ep_model_excl(size: int = 10) -> _ItemOut:
            return _ItemOut(item_name="a" * size, note=None)

        # Warm /sync-ep so its compiled plan is populated
        st, _, b = await _run_asgi(app, "/sync-ep", query_string=b"limit=9")
        assert st == 200 and b == b'{"limit":9}'

        route_sync = next(
            r
            for r in app.routes
            if isinstance(r, routing_mod.APIRoute) and r.path == "/sync-ep"
        )
        assert route_sync.dependant._runtime_cache is not None
        sync_plan = route_sync.dependant._runtime_cache.solve_plan
        assert sync_plan is not None and sync_plan.is_sync_only

        req = Request(
            {
                "type": "http",
                "method": "GET",
                "path": "/sync-ep",
                "query_string": b"limit=12",
                "headers": [],
            }
        )

        # Keyword-argument calls to _execute_compiled_plan_sync (both want_pos_args modes)
        res_sync = dep_utils._execute_compiled_plan_sync(
            plan=sync_plan,
            request=req,
            body=dep_utils.Undefined,
            background_tasks=None,
            response=None,
            overrides=None,
            dependency_overrides_provider=app,
            embed_body_fields=False,
        )
        assert res_sync is not None and res_sync.values == {"limit": 12}

        res_sync_pos = dep_utils._execute_compiled_plan_sync(
            plan=sync_plan,
            request=req,
            body=dep_utils.Undefined,
            background_tasks=None,
            response=None,
            overrides=None,
            dependency_overrides_provider=app,
            embed_body_fields=False,
            want_pos_args=True,
        )
        assert isinstance(res_sync_pos, tuple) and res_sync_pos[0] == [12]

        # Keyword-argument calls to _execute_compiled_plan (both want_pos_args modes)
        async with AsyncExitStack() as r_stack, AsyncExitStack() as f_stack:
            res_async = await dep_utils._execute_compiled_plan(
                plan=sync_plan,
                dependant=route_sync.dependant,
                request=req,
                body=dep_utils.Undefined,
                background_tasks=None,
                response=None,
                overrides=None,
                dependency_overrides_provider=app,
                request_astack=r_stack,
                function_astack=f_stack,
                embed_body_fields=False,
                uses_scopes_cache=None,
            )
            assert res_async.values == {"limit": 12}

            res_async_pos = await dep_utils._execute_compiled_plan(
                plan=sync_plan,
                dependant=route_sync.dependant,
                request=req,
                body=dep_utils.Undefined,
                background_tasks=None,
                response=None,
                overrides=None,
                dependency_overrides_provider=app,
                request_astack=r_stack,
                function_astack=f_stack,
                embed_body_fields=False,
                uses_scopes_cache=None,
                want_pos_args=True,
            )
            assert isinstance(res_async_pos, tuple) and res_async_pos[0] == [12]

        # Content-Length boundary parity: 0, 1, 4093 (json len 4095), 4094 (4096), 4095 (4097), 8192
        for sz in (0, 1, 4093, 4094, 4095, 8192):
            st, hdrs, body = await _run_asgi(app, f"/payload/{sz}")
            assert st == 200
            assert len(body) == sz + 2
            assert _header_dict(hdrs)[b"content-length"] == str(len(body)).encode(
                "latin-1"
            )

        # response_model default flags vs exclude_none across 4095/4096 boundary
        for sz in (0, 10, 4070, 4071, 4072, 5000):
            st_d, hdrs_d, b_d = await _run_asgi(
                app, "/model-default", query_string=f"size={sz}".encode("ascii")
            )
            assert st_d == 200 and b'"note":null' in b_d
            assert _header_dict(hdrs_d)[b"content-length"] == str(len(b_d)).encode(
                "latin-1"
            )

            st_e, hdrs_e, b_e = await _run_asgi(
                app, "/model-exclude-none", query_string=f"size={sz}".encode("ascii")
            )
            assert st_e == 200 and b'"note"' not in b_e
            assert _header_dict(hdrs_e)[b"content-length"] == str(len(b_e)).encode(
                "latin-1"
            )

    asyncio.run(_scenario())
