"""Hardening & regression tests for PR #7 DI runtime cache, lazy Response, and concurrency CMs.

Locks invariants across:
1. Lazy `Response()` instantiation & propagation across sibling sub-dependencies,
   JSON & SSE/JSONL streaming routes, runtime `dependency_overrides`, and direct
   `solve_dependencies(..., response=None)` backwards compatibility.
2. `SecurityScopes` list mutation isolation across sequential & concurrent requests,
   post-init `dependant.call` mutation invalidating `_runtime_cache`, and runtime
   `dependency_overrides` bypassing static `cache_key` (preserving shared-mock
   non-collision).
3. Shared `BaseModel` param models across `Header(convert_underscores=True/False)`
   and `Query()`, `Json[list[int]]` empty-string handling, `AliasChoices`
   `processed_keys` with sibling fields & `extra="forbid"`, `default_factory`,
   mutable defaults, and `validate_default=True`.
4. `__slots__` `_ShieldedExitAsyncContextManager` & `_ThreadpoolContextManager`
   (`fastapi/concurrency.py`): `__aenter__`/`__enter__` error skips teardown,
   exception suppression after `yield`, unsuppressed app exception not masked by
   concurrent cancellation, and shielded sync teardown under cancellation.
"""

import dataclasses
from collections.abc import AsyncIterator, Iterator, MutableMapping
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    AsyncExitStack,
)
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
    Response,
    Security,
)
from fastapi.concurrency import (
    _asynccontextmanager_with_shielded_exit,
    contextmanager_in_threadpool,
)
from fastapi.dependencies.utils import (
    SolvedDependency,
    get_dependant,
    solve_dependencies,
)
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.routing import APIRoute
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, Json

# ---------------------------------------------------------------------------
# 1. Lazy Response() Propagation & Backwards Compatibility (3 tests)
# ---------------------------------------------------------------------------


def test_lazy_response_sub_deps_propagate_headers_cookies_status_json_and_streaming() -> (
    None
):
    app = FastAPI()

    def dep_a(response: Response) -> str:
        response.headers["X-From-A"] = "alpha"
        response.set_cookie("session_a", "tok-1")
        response.status_code = 201
        return "a"

    def dep_b(response: Response, _a: Annotated[str, Depends(dep_a)]) -> str:
        seen_a = response.headers.get("X-From-A", "missing")
        response.headers["X-From-B"] = f"saw:{seen_a}"
        return "b"

    def plain_dep() -> str:
        return "plain"

    # Root endpoints do NOT inject Response themselves
    @app.get("/lazy-json")
    def lazy_json(
        a: Annotated[str, Depends(dep_a)],
        b: Annotated[str, Depends(dep_b)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    @app.get("/lazy-sse", response_class=EventSourceResponse)
    async def lazy_sse(
        _a: Annotated[str, Depends(dep_a)],
        _b: Annotated[str, Depends(dep_b)],
    ) -> AsyncIterator[dict[str, str]]:
        yield {"stream": "sse"}

    @app.get("/lazy-jsonl")
    async def lazy_jsonl(
        _a: Annotated[str, Depends(dep_a)],
        _b: Annotated[str, Depends(dep_b)],
    ) -> AsyncIterator[dict[str, str]]:
        yield {"stream": "jsonl"}

    @app.get("/no-response-dep")
    def no_response_dep(p: Annotated[str, Depends(plain_dep)]) -> dict[str, str]:
        return {"p": p}

    client = TestClient(app)

    r_json = client.get("/lazy-json")
    assert r_json.status_code == 201
    assert r_json.json() == {"a": "a", "b": "b"}
    assert r_json.headers["x-from-a"] == "alpha"
    assert r_json.headers["x-from-b"] == "saw:alpha"
    assert "session_a=tok-1" in r_json.headers["set-cookie"]

    r_sse = client.get("/lazy-sse")
    assert r_sse.status_code == 201
    assert r_sse.headers["x-from-a"] == "alpha"
    assert r_sse.headers["x-from-b"] == "saw:alpha"
    assert "session_a=tok-1" in r_sse.headers["set-cookie"]
    assert r_sse.content == b'data: {"stream":"sse"}\n\n'

    r_jsonl = client.get("/lazy-jsonl")
    assert r_jsonl.status_code == 201
    assert r_jsonl.headers["x-from-a"] == "alpha"
    assert r_jsonl.headers["x-from-b"] == "saw:alpha"
    assert "session_a=tok-1" in r_jsonl.headers["set-cookie"]
    assert r_jsonl.content == b'{"stream":"jsonl"}\n'

    # Fast path where no dep touches Response still returns clean 200
    r_plain = client.get("/no-response-dep")
    assert r_plain.status_code == 200
    assert r_plain.json() == {"p": "plain"}
    assert "x-from-a" not in r_plain.headers


def test_lazy_response_dependency_override_injecting_response_propagates() -> None:
    app = FastAPI()

    def inner_plain() -> str:
        return "inner-orig"

    def outer_plain(val: Annotated[str, Depends(inner_plain)]) -> str:
        return f"outer:{val}"

    @app.get("/direct")
    def endpoint_direct(val: Annotated[str, Depends(inner_plain)]) -> dict[str, str]:
        return {"val": val}

    @app.get("/nested")
    def endpoint_nested(val: Annotated[str, Depends(outer_plain)]) -> dict[str, str]:
        return {"val": val}

    client = TestClient(app)

    # Warm both routes with non-Response dependencies first
    r_direct_orig = client.get("/direct")
    assert r_direct_orig.status_code == 200
    assert r_direct_orig.json() == {"val": "inner-orig"}
    assert "x-override-resp" not in r_direct_orig.headers

    r_nested_orig = client.get("/nested")
    assert r_nested_orig.status_code == 200
    assert r_nested_orig.json() == {"val": "outer:inner-orig"}

    # Override inner_plain with a callable that injects Response
    def override_with_response(response: Response) -> str:
        response.headers["X-Override-Resp"] = "injected"
        response.set_cookie("ovr", "yes")
        response.status_code = 202
        return "inner-overridden"

    app.dependency_overrides[inner_plain] = override_with_response
    try:
        r_direct_ovr = client.get("/direct")
        assert r_direct_ovr.status_code == 202
        assert r_direct_ovr.json() == {"val": "inner-overridden"}
        assert r_direct_ovr.headers["x-override-resp"] == "injected"
        assert "ovr=yes" in r_direct_ovr.headers["set-cookie"]

        r_nested_ovr = client.get("/nested")
        assert r_nested_ovr.status_code == 202
        assert r_nested_ovr.json() == {"val": "outer:inner-overridden"}
        assert r_nested_ovr.headers["x-override-resp"] == "injected"
        assert "ovr=yes" in r_nested_ovr.headers["set-cookie"]
    finally:
        app.dependency_overrides.clear()

    # After clearing override, routes return clean 200 with no leaked headers
    r_restored = client.get("/nested")
    assert r_restored.status_code == 200
    assert r_restored.json() == {"val": "outer:inner-orig"}
    assert "x-override-resp" not in r_restored.headers


def test_direct_solve_dependencies_response_none_lazily_provides_starlette_response() -> (
    None
):
    def no_resp_dep(q: str = "ok") -> str:
        return q

    def endpoint_no_resp(v: Annotated[str, Depends(no_resp_dep)]) -> dict[str, str]:
        return {"v": v}

    def resp_dep(response: Response) -> Response:
        response.headers["X-Explicit"] = "seen"
        return response

    def endpoint_with_resp(r: Annotated[Response, Depends(resp_dep)]) -> dict[str, Any]:
        return {"r": r}

    dep_no_resp = get_dependant(path="/no-resp", call=endpoint_no_resp)
    dep_with_resp = get_dependant(path="/with-resp", call=endpoint_with_resp)

    async def _run() -> None:
        async with (
            AsyncExitStack() as request_stack,
            AsyncExitStack() as function_stack,
        ):
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/no-resp",
                "query_string": b"",
                "headers": [],
                "fastapi_inner_astack": request_stack,
                "fastapi_function_astack": function_stack,
            }
            req = Request(scope)

            solved_lazy = await solve_dependencies(
                request=req,
                dependant=dep_no_resp,
                response=None,
                async_exit_stack=request_stack,
                embed_body_fields=False,
            )
            assert [f.name for f in dataclasses.fields(SolvedDependency)] == [
                "values",
                "errors",
                "background_tasks",
                "response",
                "dependency_cache",
            ]
            assert solved_lazy.errors == []
            assert solved_lazy.values == {"v": "ok"}
            replaced_before = dataclasses.replace(
                solved_lazy, values={"replaced": True}
            )
            assert replaced_before.values == {"replaced": True}
            assert isinstance(replaced_before.response, Response)
            # Reading solved.response must lazily materialize a Starlette Response
            mat_resp = solved_lazy.response
            assert isinstance(mat_resp, Response)
            assert mat_resp.status_code is None
            assert "content-length" not in mat_resp.headers
            # Repeated accesses return the exact same Response instance
            assert solved_lazy.response is mat_resp
            mat_resp.headers["X-After"] = "works"
            assert solved_lazy.response.headers["X-After"] == "works"
            replaced_after = dataclasses.replace(solved_lazy, values={"after": True})
            assert replaced_after.values == {"after": True}
            assert replaced_after.response is mat_resp

            # Explicit response passed by caller is forwarded directly
            explicit_resp = Response()
            solved_explicit = await solve_dependencies(
                request=req,
                dependant=dep_with_resp,
                response=explicit_resp,
                async_exit_stack=request_stack,
                embed_body_fields=False,
            )
            assert solved_explicit.errors == []
            assert solved_explicit.response is explicit_resp
            assert solved_explicit.values["r"] is explicit_resp
            assert explicit_resp.headers["X-Explicit"] == "seen"

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 2. SecurityScopes Isolation & _DependantRuntimeCache Invalidation (3 tests)
# ---------------------------------------------------------------------------


def test_security_scopes_list_mutation_isolated_across_requests() -> None:
    app = FastAPI()

    def poison_scopes(scopes: SecurityScopes) -> list[str]:
        observed = list(scopes.scopes)
        if scopes.scopes:
            scopes.scopes[0] = "corrupted"
        scopes.scopes.append("poison")
        return observed

    def outer_scopes(
        inner: Annotated[list[str], Security(poison_scopes, scopes=["read"])],
        scopes: SecurityScopes,
    ) -> dict[str, list[str]]:
        observed = list(scopes.scopes)
        scopes.scopes.clear()
        return {"outer": observed, "inner": inner}

    @app.get("/flat-scopes")
    def flat_endpoint(
        seen: Annotated[list[str], Security(poison_scopes, scopes=["read", "write"])],
    ) -> dict[str, list[str]]:
        return {"seen": seen}

    @app.get("/nested-scopes")
    def nested_endpoint(
        seen: Annotated[dict[str, list[str]], Security(outer_scopes, scopes=["admin"])],
    ) -> dict[str, list[str]]:
        return seen

    # Sequential requests
    client = TestClient(app)
    for _ in range(5):
        r_flat = client.get("/flat-scopes")
        assert r_flat.status_code == 200
        assert r_flat.json() == {"seen": ["read", "write"]}

        r_nested = client.get("/nested-scopes")
        assert r_nested.status_code == 200
        assert r_nested.json() == {"outer": ["admin"], "inner": ["admin", "read"]}

    # Concurrent async requests
    async def _run_concurrent() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as async_client:

            async def _worker() -> None:
                for _ in range(3):
                    r1 = await async_client.get("/flat-scopes")
                    assert r1.status_code == 200
                    assert r1.json() == {"seen": ["read", "write"]}
                    r2 = await async_client.get("/nested-scopes")
                    assert r2.status_code == 200
                    assert r2.json() == {"outer": ["admin"], "inner": ["admin", "read"]}

            async with anyio.create_task_group() as tg:
                for _ in range(6):
                    tg.start_soon(_worker)

    anyio.run(_run_concurrent, backend="asyncio")


def test_post_init_dependant_call_mutation_invalidates_runtime_cache() -> None:
    app = FastAPI()
    cleanup_log: list[str] = []

    def dep_sync_v1() -> str:
        return "sync-v1"

    async def dep_async_v2() -> str:
        await anyio.sleep(0)
        return "async-v2"

    def dep_sync_gen_v3() -> Iterator[str]:
        try:
            yield "sync-gen-v3"
        finally:
            cleanup_log.append("sync-gen-v3-closed")

    async def dep_async_gen_v4() -> AsyncIterator[str]:
        try:
            await anyio.sleep(0)
            yield "async-gen-v4"
        finally:
            cleanup_log.append("async-gen-v4-closed")

    def dep_sync_v5() -> str:
        return "sync-v5"

    @app.get("/mut-dep")
    def mut_dep_endpoint(val: Annotated[str, Depends(dep_sync_v1)]) -> dict[str, str]:
        return {"val": val}

    route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/mut-dep"
    )
    sub_dep = route.dependant.dependencies[0]

    client = TestClient(app)

    # 1) Warm with initial sync callable
    assert client.get("/mut-dep").json() == {"val": "sync-v1"}

    # 2) Mutate sync -> async coroutine
    sub_dep.call = dep_async_v2
    assert client.get("/mut-dep").json() == {"val": "async-v2"}

    # 3) Mutate async coroutine -> sync generator
    sub_dep.call = dep_sync_gen_v3
    assert client.get("/mut-dep").json() == {"val": "sync-gen-v3"}
    assert cleanup_log == ["sync-gen-v3-closed"]

    # 4) Mutate sync generator -> async generator
    sub_dep.call = dep_async_gen_v4
    assert client.get("/mut-dep").json() == {"val": "async-gen-v4"}
    assert cleanup_log == ["sync-gen-v3-closed", "async-gen-v4-closed"]

    # 5) Mutate async generator -> sync callable again
    sub_dep.call = dep_sync_v5
    assert client.get("/mut-dep").json() == {"val": "sync-v5"}


def test_runtime_dependency_overrides_bypass_static_cache_key_and_preserve_shared_mock() -> (
    None
):
    app = FastAPI()
    orig_calls: list[str] = []

    def dep_a() -> int:
        orig_calls.append("a")
        return 100

    def dep_b() -> int:
        orig_calls.append("b")
        return 200

    def dep_scoped(scopes: SecurityScopes) -> list[str]:
        return ["orig", *scopes.scopes]

    @app.get("/shared-mock")
    def endpoint_shared_mock(
        a1: Annotated[int, Depends(dep_a)],
        a2: Annotated[int, Depends(dep_a)],
        b: Annotated[int, Depends(dep_b)],
        sc: Annotated[list[str], Security(dep_scoped, scopes=["s1"])],
    ) -> dict[str, Any]:
        return {"a1": a1, "a2": a2, "b": b, "sc": sc}

    client = TestClient(app)

    # Warm with real dependencies to populate any static runtime cache
    r_warm = client.get("/shared-mock")
    assert r_warm.status_code == 200
    assert r_warm.json() == {"a1": 100, "a2": 100, "b": 200, "sc": ["orig", "s1"]}
    assert orig_calls == ["a", "b"]

    # Override BOTH dep_a and dep_b to the exact same shared_mock callable
    mock_seq = 0

    def shared_mock() -> int:
        nonlocal mock_seq
        mock_seq += 1
        return mock_seq

    def scoped_override(scopes: SecurityScopes) -> list[str]:
        return ["overridden", *scopes.scopes]

    app.dependency_overrides[dep_a] = shared_mock
    app.dependency_overrides[dep_b] = shared_mock
    app.dependency_overrides[dep_scoped] = scoped_override
    try:
        r_ovr = client.get("/shared-mock")
        assert r_ovr.status_code == 200
        # a1 and a2 share cached 1; b gets distinct call 2 (zero cache collision!)
        assert r_ovr.json() == {
            "a1": 1,
            "a2": 1,
            "b": 2,
            "sc": ["overridden", "s1"],
        }
        assert mock_seq == 2
        assert orig_calls == ["a", "b"]
    finally:
        app.dependency_overrides.clear()

    # Restored to originals immediately
    r_after = client.get("/shared-mock")
    assert r_after.status_code == 200
    assert r_after.json() == {"a1": 100, "a2": 100, "b": 200, "sc": ["orig", "s1"]}
    assert orig_calls == ["a", "b", "a", "b"]


# ---------------------------------------------------------------------------
# 3. Shared BaseModel Param Models & _ParamFieldMeta Edge Cases (4 tests)
# ---------------------------------------------------------------------------


def test_shared_param_model_header_convert_underscores_true_false_and_query_zero_contamination() -> (
    None
):
    class SharedParams(BaseModel):
        x_request_id: str
        custom_flag: int = 1

    app = FastAPI()

    @app.get("/h-convert")
    def endpoint_h_convert(
        params: Annotated[SharedParams, Header(convert_underscores=True)],
    ) -> dict[str, Any]:
        return {
            "mode": "h-convert",
            "id": params.x_request_id,
            "flag": params.custom_flag,
        }

    @app.get("/h-raw")
    def endpoint_h_raw(
        params: Annotated[SharedParams, Header(convert_underscores=False)],
    ) -> dict[str, Any]:
        return {"mode": "h-raw", "id": params.x_request_id, "flag": params.custom_flag}

    @app.get("/q-params")
    def endpoint_q_params(
        params: Annotated[SharedParams, Query()],
    ) -> dict[str, Any]:
        return {"mode": "query", "id": params.x_request_id, "flag": params.custom_flag}

    client = TestClient(app)

    # Interleave calls across all 3 modes multiple times to catch any shared-model cache bleed
    for step in range(3):
        r_conv = client.get(
            "/h-convert",
            headers={"X-Request-Id": f"conv-{step}", "Custom-Flag": str(10 + step)},
        )
        assert r_conv.status_code == 200
        assert r_conv.json() == {
            "mode": "h-convert",
            "id": f"conv-{step}",
            "flag": 10 + step,
        }

        # convert_underscores=False rejects hyphenated-only header with 422
        assert client.get("/h-raw", headers={"X-Request-Id": "nope"}).status_code == 422
        r_raw = client.get(
            "/h-raw",
            headers={"x_request_id": f"raw-{step}", "custom_flag": str(20 + step)},
        )
        assert r_raw.status_code == 200
        assert r_raw.json() == {
            "mode": "h-raw",
            "id": f"raw-{step}",
            "flag": 20 + step,
        }

        r_q = client.get(
            "/q-params",
            params={"x_request_id": f"q-{step}", "custom_flag": 30 + step},
        )
        assert r_q.status_code == 200
        assert r_q.json() == {
            "mode": "query",
            "id": f"q-{step}",
            "flag": 30 + step,
        }


def test_json_sequence_query_param_empty_string_handling_matches_upstream() -> None:
    app = FastAPI()

    @app.get("/json-req")
    def json_required(
        items: Annotated[Json[list[int]], Query()],
    ) -> dict[str, list[int]]:
        return {"items": items}

    def _default_items() -> list[int]:
        return [99]

    @app.get("/json-opt")
    def json_optional(
        items: Annotated[Json[list[int]], Query(default_factory=_default_items)],
    ) -> dict[str, list[int]]:
        return {"items": items}

    client = TestClient(app)

    # Empty query string ?items= -> Undefined -> 422 missing on required param
    r_req_empty = client.get("/json-req?items=")
    assert r_req_empty.status_code == 422
    req_err = r_req_empty.json()["detail"][0]
    assert req_err["loc"] == ["query", "items"]
    assert req_err["type"] == "missing"

    # Empty query string ?items= -> Undefined -> default [99] on optional param
    r_opt_empty = client.get("/json-opt?items=")
    assert r_opt_empty.status_code == 200
    assert r_opt_empty.json() == {"items": [99]}

    # Valid JSON sequence
    r_valid = client.get("/json-req?items=[1,2,3]")
    assert r_valid.status_code == 200
    assert r_valid.json() == {"items": [1, 2, 3]}

    # Invalid JSON payload
    r_bad = client.get("/json-req?items=[1,bad]")
    assert r_bad.status_code == 422
    assert r_bad.json()["detail"][0]["type"] == "json_invalid"


def test_alias_choices_processed_keys_does_not_block_sibling_or_extra_forbid() -> None:
    class SiblingAliasModel(BaseModel):
        model_config = ConfigDict(extra="forbid")

        primary: str = Field(validation_alias=AliasChoices("a", "shared"))
        secondary: int = Field(validation_alias=AliasChoices("b", "shared"))

    class ForbidExtraAliasModel(BaseModel):
        model_config = ConfigDict(extra="forbid")

        primary: str = Field(validation_alias=AliasChoices("a", "alt_a"))

    app = FastAPI()

    @app.get("/sibling")
    def endpoint_sibling(
        params: Annotated[SiblingAliasModel, Query()],
    ) -> dict[str, Any]:
        return {"primary": params.primary, "secondary": params.secondary}

    @app.get("/forbid")
    def endpoint_forbid(
        params: Annotated[ForbidExtraAliasModel, Query()],
    ) -> dict[str, str]:
        return {"primary": params.primary}

    client = TestClient(app)

    # "a" satisfies primary -> unused "shared" MUST remain available for secondary
    r_sib = client.get("/sibling?a=hello&shared=42")
    assert r_sib.status_code == 200
    assert r_sib.json() == {"primary": "hello", "secondary": 42}

    # Both primary via "shared" and secondary via "b"
    r_sib2 = client.get("/sibling?shared=world&b=7")
    assert r_sib2.status_code == 200
    assert r_sib2.json() == {"primary": "world", "secondary": 7}

    # Unused alias choice "alt_a" MUST be flagged by extra="forbid" when "a" is provided
    r_extra = client.get("/forbid?a=hello&alt_a=unexpected")
    assert r_extra.status_code == 422
    assert r_extra.json()["detail"][0]["type"] == "extra_forbidden"

    # Single valid alias works for both choices
    assert client.get("/forbid?a=hello").json() == {"primary": "hello"}
    assert client.get("/forbid?alt_a=hello").json() == {"primary": "hello"}


def test_param_default_factory_runs_fresh_and_validate_default_executes() -> None:
    counter = 0

    def next_id() -> int:
        nonlocal counter
        counter += 1
        return counter

    app = FastAPI()

    @app.get("/factory")
    def endpoint_factory(
        seq: Annotated[int, Query(default_factory=next_id)],
        tags: Annotated[list[str], Query(default_factory=list)],
        nums: list[int] = Query(default=[1, 2]),
    ) -> dict[str, Any]:
        # Mutate returned lists to prove neither factory nor mutable default leaks
        tags_before = list(tags)
        tags.append("mutated")
        nums_before = list(nums)
        nums.append(99)
        return {"seq": seq, "tags": tags_before, "nums": nums_before}

    @app.get("/validate-coerce")
    def endpoint_validate_coerce(
        count: int = Query(default="123", validate_default=True),
    ) -> dict[str, Any]:
        return {"count": count, "is_int": type(count) is int}

    @app.get("/validate-fail")
    def endpoint_validate_fail(
        count: Annotated[int, Query(gt=10, validate_default=True)] = 5,
    ) -> dict[str, int]:
        return {"count": count}

    client = TestClient(app)

    for expected_seq in (1, 2, 3):
        resp = client.get("/factory")
        assert resp.status_code == 200
        assert resp.json() == {
            "seq": expected_seq,
            "tags": [],
            "nums": [1, 2],
        }

    # Explicit query value does NOT invoke default_factory
    r_explicit = client.get("/factory?seq=999")
    assert r_explicit.status_code == 200
    assert r_explicit.json()["seq"] == 999
    assert counter == 3

    # validate_default=True coerces string default "123" -> int 123
    r_coerce = client.get("/validate-coerce")
    assert r_coerce.status_code == 200
    assert r_coerce.json() == {"count": 123, "is_int": True}

    # validate_default=True rejects default 5 violating gt=10 with 422
    r_fail = client.get("/validate-fail")
    assert r_fail.status_code == 422
    assert r_fail.json()["detail"][0]["loc"] == ["query", "count"]


# ---------------------------------------------------------------------------
# 4. __slots__ Concurrency Context Managers (fastapi/concurrency.py) (4 tests)
# ---------------------------------------------------------------------------


def test_yield_dep_raising_before_yield_skips_teardown_async_and_sync() -> None:
    # Direct unit checks on _asynccontextmanager_with_shielded_exit & contextmanager_in_threadpool
    class FailingEnterAsyncCM(AbstractAsyncContextManager[str]):
        def __init__(self) -> None:
            self.exit_calls = 0

        async def __aenter__(self) -> str:
            await anyio.sleep(0)
            raise RuntimeError("async-enter-boom")

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.exit_calls += 1
            return False

    class FailingEnterSyncCM(AbstractContextManager[str]):
        def __init__(self) -> None:
            self.exit_calls = 0

        def __enter__(self) -> str:
            raise RuntimeError("sync-enter-boom")

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.exit_calls += 1
            return False

    async def _run_direct() -> None:
        async_cm = FailingEnterAsyncCM()
        with anyio.CancelScope() as cleanup_scope:
            with pytest.raises(RuntimeError, match="async-enter-boom"):
                async with _asynccontextmanager_with_shielded_exit(
                    async_cm, cleanup_scope
                ):
                    raise AssertionError("body must not run")
        assert async_cm.exit_calls == 0

        sync_cm = FailingEnterSyncCM()
        with pytest.raises(RuntimeError, match="sync-enter-boom"):
            async with contextmanager_in_threadpool(sync_cm):
                raise AssertionError("body must not run")
        assert sync_cm.exit_calls == 0

    anyio.run(_run_direct, backend="asyncio")

    # End-to-end FastAPI yield deps raising before yield never run post-yield cleanup
    app = FastAPI()
    post_yield_ran: list[str] = []
    should_fail = True

    async def async_pre_fail() -> AsyncIterator[str]:
        if should_fail:
            raise HTTPException(status_code=418, detail="async-pre")
        try:
            yield "never"
        finally:
            post_yield_ran.append("async")

    def sync_pre_fail() -> Iterator[str]:
        if should_fail:
            raise HTTPException(status_code=418, detail="sync-pre")
        try:
            yield "never"
        finally:
            post_yield_ran.append("sync")

    @app.get("/async-pre")
    async def ep_async_pre(
        v: Annotated[str, Depends(async_pre_fail)],
    ) -> dict[str, str]:
        return {"v": v}

    @app.get("/sync-pre")
    def ep_sync_pre(v: Annotated[str, Depends(sync_pre_fail)]) -> dict[str, str]:
        return {"v": v}

    client = TestClient(app)
    assert client.get("/async-pre").status_code == 418
    assert client.get("/sync-pre").status_code == 418
    assert post_yield_ran == []


def test_yield_dep_suppressing_exception_after_yield_async_and_sync() -> None:
    # Direct suppression tests on both concurrency context managers
    class SuppressingAsyncCM(AbstractAsyncContextManager[str]):
        def __init__(self) -> None:
            self.seen: list[type[BaseException] | None] = []

        async def __aenter__(self) -> str:
            return "async-res"

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            await anyio.sleep(0)
            self.seen.append(exc_type)
            return exc_type is ValueError

    class SuppressingSyncCM(AbstractContextManager[str]):
        def __init__(self) -> None:
            self.seen: list[type[BaseException] | None] = []

        def __enter__(self) -> str:
            return "sync-res"

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.seen.append(exc_type)
            return exc_type is ValueError

    async def _run_direct() -> None:
        acm = SuppressingAsyncCM()
        with anyio.CancelScope() as cleanup_scope:
            async with _asynccontextmanager_with_shielded_exit(
                acm, cleanup_scope
            ) as val:
                assert val == "async-res"
                raise ValueError("suppressed-async")
        assert acm.seen == [ValueError]

        scm = SuppressingSyncCM()
        async with contextmanager_in_threadpool(scm) as val:
            assert val == "sync-res"
            raise ValueError("suppressed-sync")
        assert scm.seen == [ValueError]

    anyio.run(_run_direct, backend="asyncio")

    # End-to-end yield deps catching & translating HTTPException / ValueError after yield
    app = FastAPI()

    async def async_catch_dep() -> AsyncIterator[str]:
        try:
            yield "ok"
        except HTTPException as exc:
            raise HTTPException(
                status_code=409, detail=f"async-caught:{exc.detail}"
            ) from None
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=f"async-val:{exc}") from None

    def sync_catch_dep() -> Iterator[str]:
        try:
            yield "ok"
        except HTTPException as exc:
            raise HTTPException(
                status_code=409, detail=f"sync-caught:{exc.detail}"
            ) from None
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=f"sync-val:{exc}") from None

    @app.get("/async-http-err")
    async def ep_async_http(
        _d: Annotated[str, Depends(async_catch_dep)],
    ) -> dict[str, str]:
        raise HTTPException(status_code=400, detail="bad-req")

    @app.get("/sync-http-err")
    def ep_sync_http(_d: Annotated[str, Depends(sync_catch_dep)]) -> dict[str, str]:
        raise HTTPException(status_code=400, detail="bad-req")

    @app.get("/async-val-err")
    async def ep_async_val(
        _d: Annotated[str, Depends(async_catch_dep)],
    ) -> dict[str, str]:
        raise ValueError("domain-invalid")

    @app.get("/sync-val-err")
    def ep_sync_val(_d: Annotated[str, Depends(sync_catch_dep)]) -> dict[str, str]:
        raise ValueError("domain-invalid")

    client = TestClient(app)
    r1 = client.get("/async-http-err")
    assert r1.status_code == 409
    assert r1.json() == {"detail": "async-caught:bad-req"}

    r2 = client.get("/sync-http-err")
    assert r2.status_code == 409
    assert r2.json() == {"detail": "sync-caught:bad-req"}

    r3 = client.get("/async-val-err")
    assert r3.status_code == 422
    assert r3.json() == {"detail": "async-val:domain-invalid"}

    r4 = client.get("/sync-val-err")
    assert r4.status_code == 422
    assert r4.json() == {"detail": "sync-val:domain-invalid"}


def test_async_yield_dep_unsuppressed_app_exception_not_masked_by_concurrent_cancel() -> (
    None
):
    class AppBoom(RuntimeError):
        pass

    class ShieldedCleanupCM(AbstractAsyncContextManager[str]):
        def __init__(self) -> None:
            self.cleanup_started = False
            self.cleanup_finished = False

        async def __aenter__(self) -> str:
            return "resource"

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.cleanup_started = True
            await anyio.sleep(0)
            self.cleanup_finished = True
            return False

    async def _run() -> None:
        # Case A: Unsuppressed AppBoom + concurrent outer cancel -> AppBoom MUST propagate
        cm_err = ShieldedCleanupCM()
        with pytest.raises(AppBoom, match="must-not-be-masked"):
            with anyio.CancelScope() as outer_scope:
                with anyio.CancelScope() as cleanup_scope:
                    async with _asynccontextmanager_with_shielded_exit(
                        cm_err, cleanup_scope
                    ):
                        outer_scope.cancel()
                        raise AppBoom("must-not-be-masked")
        assert cm_err.cleanup_started is True
        assert cm_err.cleanup_finished is True

        # Case B: Normal exit + concurrent outer cancel -> cleanup runs shielded,
        # AND cancellation is delivered immediately after exit (not swallowed)
        cm_ok = ShieldedCleanupCM()
        reached_after_cm = False
        with anyio.CancelScope() as outer_scope:
            with anyio.CancelScope() as cleanup_scope:
                async with _asynccontextmanager_with_shielded_exit(
                    cm_ok, cleanup_scope
                ):
                    outer_scope.cancel()
            reached_after_cm = True
        assert cm_ok.cleanup_started is True
        assert cm_ok.cleanup_finished is True
        assert outer_scope.cancelled_caught is True
        assert reached_after_cm is False

    anyio.run(_run, backend="asyncio")


def test_sync_yield_dep_teardown_completes_under_cancellation_shield() -> None:
    # Part 1: Direct contextmanager_in_threadpool shielded teardown under cancellation
    class TrackedSyncCM(AbstractContextManager[str]):
        def __init__(self) -> None:
            self.events: list[str] = []

        def __enter__(self) -> str:
            self.events.append("enter")
            return "sync-handle"

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            tb: Any,
        ) -> bool:
            self.events.append("exit-start")
            self.events.append("exit-done")
            return False

    async def _run_direct() -> None:
        cm = TrackedSyncCM()
        with anyio.CancelScope() as outer_scope:
            async with contextmanager_in_threadpool(cm) as handle:
                assert handle == "sync-handle"
                outer_scope.cancel()
                await anyio.sleep(0)
        assert outer_scope.cancelled_caught is True
        assert cm.events == ["enter", "exit-start", "exit-done"]

    anyio.run(_run_direct, backend="asyncio")

    # Part 2: End-to-end FastAPI sync yield dep completes cleanly on stream disconnect
    app = FastAPI()
    events: list[str] = []

    def sync_request_dep() -> Iterator[str]:
        events.append("dep-enter")
        try:
            yield "sync-conn"
        finally:
            events.append("dep-exit")

    @app.get("/stream-sync-dep", response_class=StreamingResponse)
    async def stream_with_sync_dep(
        _conn: Annotated[str, Depends(sync_request_dep, scope="request")],
    ) -> AsyncIterator[bytes]:
        try:
            for idx in range(200):
                yield f"chunk-{idx}\n".encode()
                await anyio.sleep(0)
        finally:
            events.append("gen-exit")

    async def _run_disconnect() -> None:
        got_chunk = anyio.Event()
        sent_request = False
        sent_disconnect = False
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/stream-sync-dep",
            "raw_path": b"/stream-sync-dep",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request, sent_disconnect
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            if not sent_disconnect:
                await got_chunk.wait()
                sent_disconnect = True
                return {"type": "http.disconnect"}
            await anyio.sleep(5)
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                got_chunk.set()

        with anyio.fail_after(5):
            await app(scope, receive, send)

    anyio.run(_run_disconnect, backend="asyncio")
    assert events == ["dep-enter", "gen-exit", "dep-exit"]


# ---------------------------------------------------------------------------
# 5. Core DI Semantic Locks: BackgroundTasks, Diamond use_cache, Security/LIFO
# ---------------------------------------------------------------------------


def test_background_tasks_receives_dependency_values_and_obeys_yield_scopes() -> None:
    app = FastAPI()
    events: list[str] = []
    bg_records: list[dict[str, Any]] = []
    func_res_holder: list[dict[str, Any]] = []
    req_res_holder: list[dict[str, Any]] = []
    cached_calls = 0
    uncached_calls = 0

    async def func_resource_dep() -> AsyncIterator[dict[str, Any]]:
        events.append("func_enter")
        resource: dict[str, Any] = {"name": "func", "closed": False}
        func_res_holder.append(resource)
        try:
            yield resource
        finally:
            resource["closed"] = True
            events.append("func_exit")

    async def req_resource_dep() -> AsyncIterator[dict[str, Any]]:
        events.append("req_enter")
        resource: dict[str, Any] = {"name": "req", "closed": False}
        req_res_holder.append(resource)
        try:
            yield resource
        finally:
            resource["closed"] = True
            events.append("req_exit")

    def cached_dep() -> int:
        nonlocal cached_calls
        cached_calls += 1
        return cached_calls

    def uncached_dep() -> int:
        nonlocal uncached_calls
        uncached_calls += 1
        return uncached_calls

    def record_bg_task(
        source: str,
        func_res: dict[str, Any],
        req_res: dict[str, Any],
        cached_val: int,
        uncached_val: int,
    ) -> None:
        events.append(f"bg_{source}")
        bg_records.append(
            {
                "source": source,
                "cached": cached_val,
                "uncached": uncached_val,
                "func_closed": func_res["closed"],
                "req_closed": req_res["closed"],
            }
        )

    def sub_dep_with_bg(
        func_res: Annotated[
            dict[str, Any], Depends(func_resource_dep, scope="function")
        ],
        req_res: Annotated[dict[str, Any], Depends(req_resource_dep, scope="request")],
        cached_val: Annotated[int, Depends(cached_dep, use_cache=True)],
        uncached_val: Annotated[int, Depends(uncached_dep, use_cache=False)],
        background_tasks: BackgroundTasks,
    ) -> dict[str, int]:
        background_tasks.add_task(
            record_bg_task,
            "subdep",
            func_res,
            req_res,
            cached_val,
            uncached_val,
        )
        return {"cached": cached_val, "uncached": uncached_val}

    @app.get("/bg-scopes")
    async def bg_scopes_endpoint(
        func_res: Annotated[
            dict[str, Any], Depends(func_resource_dep, scope="function")
        ],
        req_res: Annotated[dict[str, Any], Depends(req_resource_dep, scope="request")],
        sub_info: Annotated[dict[str, int], Depends(sub_dep_with_bg)],
        cached_val: Annotated[int, Depends(cached_dep, use_cache=True)],
        uncached_val: Annotated[int, Depends(uncached_dep, use_cache=False)],
        background_tasks: BackgroundTasks,
    ) -> dict[str, Any]:
        events.append("endpoint")
        assert func_res["closed"] is False
        assert req_res["closed"] is False
        background_tasks.add_task(
            record_bg_task,
            "endpoint",
            func_res,
            req_res,
            cached_val,
            uncached_val,
        )
        return {
            "sub": sub_info,
            "endpoint": {"cached": cached_val, "uncached": uncached_val},
        }

    client = TestClient(app)
    resp = client.get("/bg-scopes")
    assert resp.status_code == 200
    assert resp.json() == {
        "sub": {"cached": 1, "uncached": 1},
        "endpoint": {"cached": 1, "uncached": 2},
    }
    assert cached_calls == 1
    assert uncached_calls == 2
    assert len(func_res_holder) == 1 and func_res_holder[0]["closed"] is True
    assert len(req_res_holder) == 1 and req_res_holder[0]["closed"] is True
    assert events == [
        "func_enter",
        "req_enter",
        "endpoint",
        "func_exit",
        "bg_subdep",
        "bg_endpoint",
        "req_exit",
    ]
    assert bg_records == [
        {
            "source": "subdep",
            "cached": 1,
            "uncached": 1,
            "func_closed": True,
            "req_closed": False,
        },
        {
            "source": "endpoint",
            "cached": 1,
            "uncached": 2,
            "func_closed": True,
            "req_closed": False,
        },
    ]


def test_diamond_use_cache_true_vs_false_and_security_scope_cache_partitioning() -> (
    None
):
    app = FastAPI()
    cached_leaf_calls = 0
    uncached_leaf_calls = 0
    scoped_calls = 0

    def leaf_cached() -> int:
        nonlocal cached_leaf_calls
        cached_leaf_calls += 1
        return cached_leaf_calls

    def branch_a_cached(
        val: Annotated[int, Depends(leaf_cached, use_cache=True)],
    ) -> int:
        return val

    def branch_b_cached(
        val: Annotated[int, Depends(leaf_cached, use_cache=True)],
    ) -> int:
        return val

    def leaf_uncached() -> int:
        nonlocal uncached_leaf_calls
        uncached_leaf_calls += 1
        return uncached_leaf_calls

    def branch_a_uncached(
        val: Annotated[int, Depends(leaf_uncached, use_cache=False)],
    ) -> int:
        return val

    def branch_b_uncached(
        val: Annotated[int, Depends(leaf_uncached, use_cache=False)],
    ) -> int:
        return val

    def scoped_dep(scopes: SecurityScopes) -> dict[str, Any]:
        nonlocal scoped_calls
        scoped_calls += 1
        return {"call": scoped_calls, "scopes": list(scopes.scopes)}

    @app.get("/diamond")
    def diamond_endpoint(
        ca: Annotated[int, Depends(branch_a_cached)],
        cb: Annotated[int, Depends(branch_b_cached)],
        ua: Annotated[int, Depends(branch_a_uncached)],
        ub: Annotated[int, Depends(branch_b_uncached)],
        r1: Annotated[dict[str, Any], Security(scoped_dep, scopes=["read"])],
        r2: Annotated[dict[str, Any], Security(scoped_dep, scopes=["read"])],
        w1: Annotated[dict[str, Any], Security(scoped_dep, scopes=["write"])],
    ) -> dict[str, Any]:
        return {
            "cached": [ca, cb],
            "uncached": [ua, ub],
            "r1": r1,
            "r2": r2,
            "w1": w1,
        }

    client = TestClient(app)

    r_first = client.get("/diamond")
    assert r_first.status_code == 200
    assert r_first.json() == {
        "cached": [1, 1],
        "uncached": [1, 2],
        "r1": {"call": 1, "scopes": ["read"]},
        "r2": {"call": 1, "scopes": ["read"]},
        "w1": {"call": 2, "scopes": ["write"]},
    }
    assert cached_leaf_calls == 1
    assert uncached_leaf_calls == 2
    assert scoped_calls == 2

    # Second request starts with a fresh per-request dependency_cache
    r_second = client.get("/diamond")
    assert r_second.status_code == 200
    assert r_second.json() == {
        "cached": [2, 2],
        "uncached": [3, 4],
        "r1": {"call": 3, "scopes": ["read"]},
        "r2": {"call": 3, "scopes": ["read"]},
        "w1": {"call": 4, "scopes": ["write"]},
    }
    assert cached_leaf_calls == 2
    assert uncached_leaf_calls == 4
    assert scoped_calls == 4


def test_nested_security_scope_merging_order_and_yield_lifo_cleanup_order() -> None:
    app = FastAPI()
    events: list[str] = []

    # 3-level nested Security scope merging: outer ["a"] -> mid ["b"] -> inner ["c"]
    def inner_sec(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def mid_sec(
        inner: Annotated[list[str], Security(inner_sec, scopes=["c"])],
        scopes: SecurityScopes,
    ) -> dict[str, list[str]]:
        return {"mid": list(scopes.scopes), "inner": inner}

    def outer_sec(
        mid: Annotated[dict[str, list[str]], Security(mid_sec, scopes=["b"])],
        scopes: SecurityScopes,
    ) -> dict[str, list[str]]:
        return {
            "outer": list(scopes.scopes),
            "mid": mid["mid"],
            "inner": mid["inner"],
        }

    # 3-level nested async + sync yield dependency chain with LIFO teardown
    async def outer_yield() -> AsyncIterator[str]:
        events.append("outer_enter")
        try:
            yield "outer"
        finally:
            await anyio.sleep(0)
            events.append("outer_exit")

    def mid_yield(_outer: Annotated[str, Depends(outer_yield)]) -> Iterator[str]:
        events.append("mid_enter")
        try:
            yield "mid"
        finally:
            events.append("mid_exit")

    async def inner_yield(
        _mid: Annotated[str, Depends(mid_yield)],
    ) -> AsyncIterator[str]:
        events.append("inner_enter")
        try:
            yield "inner"
        finally:
            await anyio.sleep(0)
            events.append("inner_exit")

    @app.get("/chain/{mode}")
    async def chain_endpoint(
        mode: str,
        merged_scopes: Annotated[
            dict[str, list[str]], Security(outer_sec, scopes=["a"])
        ],
        _inner: Annotated[str, Depends(inner_yield)],
    ) -> dict[str, Any]:
        events.append("endpoint")
        if mode == "http-err":
            raise HTTPException(status_code=409, detail="conflict")
        if mode == "val-err":
            raise ValueError("endpoint-boom")
        return {"scopes": merged_scopes}

    expected_order = [
        "outer_enter",
        "mid_enter",
        "inner_enter",
        "endpoint",
        "inner_exit",
        "mid_exit",
        "outer_exit",
    ]
    client = TestClient(app, raise_server_exceptions=True)

    # 1) Normal 200 response
    events.clear()
    r_ok = client.get("/chain/ok")
    assert r_ok.status_code == 200
    assert r_ok.json() == {
        "scopes": {
            "outer": ["a"],
            "mid": ["a", "b"],
            "inner": ["a", "b", "c"],
        }
    }
    assert events == expected_order

    # 2) HTTPException(409) propagation
    events.clear()
    r_http = client.get("/chain/http-err")
    assert r_http.status_code == 409
    assert r_http.json() == {"detail": "conflict"}
    assert events == expected_order

    # 3) Unhandled ValueError propagation (not wrapped in ExceptionGroup)
    events.clear()
    with pytest.raises(ValueError, match="endpoint-boom"):
        client.get("/chain/val-err")
    assert events == expected_order
