"""Semantic lock & red-to-green hardening suite for PR #12 DI DAG cache short-circuit.

Locks invariants across:
1. Diamond DAG `use_cache=True` equivalence & call counts (header/query/path/body/
   `UploadFile`/`yield`/async/sync leaves, `1x` provider & `UploadFile` read, 422 errors).
2. Depth-10 `Security(..., scopes=["read"])` diamond with non-scope leaves (semantics
   plus O(|V|) short-circuit & zero `_uses_scopes` calls on warm requests).
3. Trap 1: `use_cache=False` under cached parents in BOTH visit orders (plain, yield
   with LIFO teardown, and `max_concurrency`).
4. Trap 2: Pre-populated external `dependency_cache` still validates params and lazily
   materializes `Response` / `BackgroundTasks`.
5. Trap 3: Grandchild override introducing `SecurityScopes` under differing
   `parent_oauth_scopes` runs for every distinct scope set (403 not bypassed).
6. Trap 4: Mid-request `dependency_overrides` install, `EqualAsyncCallable` ->
   `EqualSyncCallable` swap, runtime override cycle, nested `overrides.clear()`, and
   `clear()` + re-populate.
7. Trap 5: `UnhashableCallable` overrides (sync/async/generator) and `MappingProxyType`
   / custom `Mapping` override providers.
8. F4 red-to-green: Override cache key computed scope deduplication (`Depends(yield_db)`
   + `Depends(yield_db, scope="request")` overridden by plain func), reverse plain ->
   yield `"request"` teardown, and explicit `scope="function"` isolation.
9. F6 red-to-green: `_DependantRuntimeCache` invalidation on `own_oauth_scopes.append`,
   `parent_oauth_scopes.append`, `dependencies.append`, `child.security_scopes_param_name`,
   `copy.copy(dep)` (base & custom subclass), preserving `__slots__` & `dataclasses.fields`.
10. `Response`, `BackgroundTasks`, `ContextVar`, `yield` exception suppression,
    `scope="function"` vs `"request"`, `None` cached return value, and
    `dataclasses.replace(solved, ...)` across a diamond DAG.
"""

import copy
import dataclasses
import json
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import AsyncExitStack
from contextvars import ContextVar
from types import MappingProxyType
from typing import Annotated, Any

import anyio
import httpx
import pytest
from anyio.lowlevel import checkpoint
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    File,
    Header,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
    Security,
    UploadFile,
)
from fastapi.dependencies import models as dep_models
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant, _get_dependant_runtime_cache
from fastapi.dependencies.utils import get_dependant, solve_dependencies
from fastapi.exceptions import FastAPIError
from fastapi.responses import StreamingResponse
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel, BeforeValidator


def _build_diamond_chain(
    *,
    depth: int,
    leaf: Callable[..., Any],
    async_nodes: bool = True,
    counts: dict[str, int] | None = None,
) -> Callable[..., Any]:
    """Build a depth-`depth` binary diamond where layer i depends twice on layer i+1."""
    current: Callable[..., Any] = leaf
    for level in range(depth - 1, -1, -1):
        child = current
        key = f"L{level}"
        if async_nodes:

            async def _make_async(
                a: Annotated[Any, Depends(child)],
                b: Annotated[Any, Depends(child)],
                _key: str = key,
            ) -> tuple[Any, Any]:
                if counts is not None:
                    counts[_key] = counts.get(_key, 0) + 1
                assert a is b or a == b
                return (a, b)

            _make_async.__name__ = f"diamond_async_{level}"
            current = _make_async
        else:

            def _make_sync(
                a: Annotated[Any, Depends(child)],
                b: Annotated[Any, Depends(child)],
                _key: str = key,
            ) -> tuple[Any, Any]:
                if counts is not None:
                    counts[_key] = counts.get(_key, 0) + 1
                assert a is b or a == b
                return (a, b)

            _make_sync.__name__ = f"diamond_sync_{level}"
            current = _make_sync
    return current


def _make_http_request(
    *,
    path: str = "/",
    query_string: bytes = b"",
    request_stack: AsyncExitStack,
    function_stack: AsyncExitStack,
) -> Request:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "query_string": query_string,
        "headers": [],
        "fastapi_inner_astack": request_stack,
        "fastapi_function_astack": function_stack,
    }
    return Request(scope)


# ---------------------------------------------------------------------------
# 1. Diamond DAG use_cache=True equivalence, call counts, UploadFile & 422
# ---------------------------------------------------------------------------


def test_diamond_dag_cached_equivalence_call_counts_uploadfile_and_422() -> None:
    app = FastAPI()
    counts: dict[str, int] = {}
    teardowns: list[str] = []

    class Payload(BaseModel):
        amount: int
        tag: str

    def sync_leaf(
        item_id: Annotated[int, Path()],
        q: Annotated[int, Query(gt=0)],
        x_token: Annotated[str, Header()],
    ) -> dict[str, Any]:
        counts["sync_leaf"] = counts.get("sync_leaf", 0) + 1
        return {"item_id": item_id, "q": q, "token": x_token}

    async def async_leaf(payload: Payload) -> dict[str, Any]:
        counts["async_leaf"] = counts.get("async_leaf", 0) + 1
        return {"amount": payload.amount, "tag": payload.tag}

    async def yield_leaf(
        s: Annotated[dict[str, Any], Depends(sync_leaf)],
        a: Annotated[dict[str, Any], Depends(async_leaf)],
    ) -> AsyncIterator[dict[str, Any]]:
        counts["yield_leaf"] = counts.get("yield_leaf", 0) + 1
        try:
            yield {"sync": s, "async": a}
        finally:
            teardowns.append("yield_leaf")

    top_json = _build_diamond_chain(
        depth=6, leaf=yield_leaf, async_nodes=True, counts=counts
    )

    @app.post("/diamond-json/{item_id}")
    async def endpoint_diamond_json(
        left: Annotated[Any, Depends(top_json)],
        right: Annotated[Any, Depends(top_json)],
    ) -> dict[str, Any]:
        assert left is right
        # Unwrap leftmost leaf through 6 layers
        node = left
        for _ in range(6):
            node = node[0]
        return {"leaf": node}

    upload_counts: dict[str, int] = {}

    async def upload_leaf(file: Annotated[UploadFile, File()]) -> dict[str, Any]:
        upload_counts["upload_leaf"] = upload_counts.get("upload_leaf", 0) + 1
        raw = await file.read()
        return {"filename": file.filename, "size": len(raw), "text": raw.decode()}

    top_upload = _build_diamond_chain(
        depth=6, leaf=upload_leaf, async_nodes=True, counts=upload_counts
    )

    @app.post("/diamond-upload")
    async def endpoint_diamond_upload(
        left: Annotated[Any, Depends(top_upload)],
        right: Annotated[Any, Depends(top_upload)],
    ) -> dict[str, Any]:
        assert left is right
        node = left
        for _ in range(6):
            node = node[0]
        return {"upload": node}

    client = TestClient(app)

    # Valid JSON diamond request
    r_ok = client.post(
        "/diamond-json/42?q=7",
        headers={"X-Token": "tok-1"},
        json={"amount": 99, "tag": "ok"},
    )
    assert r_ok.status_code == 200
    assert r_ok.json() == {
        "leaf": {
            "sync": {"item_id": 42, "q": 7, "token": "tok-1"},
            "async": {"amount": 99, "tag": "ok"},
        }
    }
    assert counts["sync_leaf"] == 1
    assert counts["async_leaf"] == 1
    assert counts["yield_leaf"] == 1
    for level in range(6):
        assert counts[f"L{level}"] == 1
    assert teardowns == ["yield_leaf"]

    # 422 validation errors preserved on query, header, path, and body
    counts.clear()
    teardowns.clear()
    r_bad_q = client.post(
        "/diamond-json/42?q=0",
        headers={"X-Token": "tok-1"},
        json={"amount": 99, "tag": "ok"},
    )
    assert r_bad_q.status_code == 422
    assert any(err["loc"] == ["query", "q"] for err in r_bad_q.json()["detail"])
    # Sibling async_leaf has valid body so it executes 1x while sync_leaf & ancestors do not
    assert counts == {"async_leaf": 1}
    assert teardowns == []

    r_bad_body = client.post(
        "/diamond-json/42?q=5",
        headers={"X-Token": "tok-1"},
        json={"amount": "not-an-int", "tag": "ok"},
    )
    assert r_bad_body.status_code == 422
    assert any(err["loc"] == ["body", "amount"] for err in r_bad_body.json()["detail"])

    # UploadFile diamond: file read exactly 1x
    r_up = client.post(
        "/diamond-upload",
        files={"file": ("hello.txt", b"diamond-payload", "text/plain")},
    )
    assert r_up.status_code == 200
    assert r_up.json() == {
        "upload": {
            "filename": "hello.txt",
            "size": len(b"diamond-payload"),
            "text": "diamond-payload",
        }
    }
    assert upload_counts["upload_leaf"] == 1
    for level in range(6):
        assert upload_counts[f"L{level}"] == 1


# ---------------------------------------------------------------------------
# 2. Depth-10 Security(..., scopes=["read"]) Diamond with non-scope leaves
# ---------------------------------------------------------------------------


def test_security_diamond_semantic_equivalence() -> None:
    app = FastAPI()
    counts: dict[str, int] = {}

    async def leaf() -> str:
        counts["leaf"] = counts.get("leaf", 0) + 1
        return "ok"

    top = _build_diamond_chain(depth=10, leaf=leaf, async_nodes=True, counts=counts)

    @app.get("/sec-diamond-sem")
    async def endpoint_sec_diamond(
        val: Annotated[Any, Security(top, scopes=["read"])],
    ) -> dict[str, str]:
        node = val
        for _ in range(10):
            node = node[0]
        return {"leaf": node}

    client = TestClient(app)
    for _ in range(2):
        counts.clear()
        resp = client.get("/sec-diamond-sem")
        assert resp.status_code == 200
        assert resp.json() == {"leaf": "ok"}
        assert counts["leaf"] == 1
        for level in range(10):
            assert counts[f"L{level}"] == 1


def test_red_to_green_diamond_and_security_short_circuit_linear_recursion_and_zero_uses_scopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def leaf() -> str:
        return "leaf-val"

    top_plain = _build_diamond_chain(depth=10, leaf=leaf, async_nodes=True)
    top_sec = _build_diamond_chain(depth=10, leaf=leaf, async_nodes=True)

    @app.get("/d10-plain")
    async def ep_plain(val: Annotated[Any, Depends(top_plain)]) -> dict[str, bool]:
        return {"ok": val is not None}

    @app.get("/d10-sec")
    async def ep_sec(
        val: Annotated[Any, Security(top_sec, scopes=["read"])],
    ) -> dict[str, bool]:
        return {"ok": val is not None}

    client = TestClient(app)
    # Warm runtime caches once
    assert client.get("/d10-plain").status_code == 200
    assert client.get("/d10-sec").status_code == 200

    solve_calls = 0
    orig_solve = dep_utils._solve_dependant

    async def counted_solve(*args: Any, **kwargs: Any) -> Any:
        nonlocal solve_calls
        solve_calls += 1
        return await orig_solve(*args, **kwargs)

    uses_scopes_calls = 0
    orig_uses_scopes = dep_models._uses_scopes

    def counted_uses_scopes(*args: Any, **kwargs: Any) -> bool:
        nonlocal uses_scopes_calls
        uses_scopes_calls += 1
        return orig_uses_scopes(*args, **kwargs)

    monkeypatch.setattr(dep_utils, "_solve_dependant", counted_solve)
    monkeypatch.setattr(dep_models, "_uses_scopes", counted_uses_scopes)

    # Warm Depth-10 plain diamond: O(|V|) recursion (11 nodes, NOT 2047!)
    solve_calls = 0
    uses_scopes_calls = 0
    assert client.get("/d10-plain").json() == {"ok": True}
    assert solve_calls <= 15
    assert uses_scopes_calls == 0

    # Warm Depth-10 Security diamond with non-scope leaves: O(|V|) recursion & ZERO _uses_scopes calls!
    solve_calls = 0
    uses_scopes_calls = 0
    assert client.get("/d10-sec").json() == {"ok": True}
    assert solve_calls <= 15
    assert uses_scopes_calls == 0


# ---------------------------------------------------------------------------
# 3. Trap 1: use_cache=False under cached parent (BOTH visit orders)
# ---------------------------------------------------------------------------


def test_trap1_uncached_child_under_cached_parent_plain_yield_lifo_and_concurrency() -> (
    None
):
    app = FastAPI()
    plain_counts = {"P": 0, "B": 0, "C": 0}

    def dep_b() -> int:
        plain_counts["B"] += 1
        return plain_counts["B"]

    def dep_c() -> int:
        plain_counts["C"] += 1
        return plain_counts["C"]

    def dep_p(
        b: Annotated[int, Depends(dep_b)],
        c: Annotated[int, Depends(dep_c, use_cache=False)],
    ) -> dict[str, int]:
        plain_counts["P"] += 1
        return {"p": plain_counts["P"], "b": b, "c": c}

    @app.get("/trap1-plain")
    def ep_plain(
        p1: Annotated[dict[str, int], Depends(dep_p)],
        p2: Annotated[dict[str, int], Depends(dep_p)],
    ) -> dict[str, Any]:
        assert p1 is p2
        return {"p1": p1, "p2": p2}

    client = TestClient(app)
    r_plain = client.get("/trap1-plain")
    assert r_plain.status_code == 200
    assert r_plain.json() == {
        "p1": {"p": 1, "b": 1, "c": 1},
        "p2": {"p": 1, "b": 1, "c": 1},
    }
    assert plain_counts == {"P": 1, "B": 1, "C": 2}

    # Yield variant with LIFO teardown order
    events: list[str] = []
    c_seq = 0

    async def yield_b() -> AsyncIterator[str]:
        events.append("B:enter")
        try:
            yield "b"
        finally:
            events.append("B:exit")

    async def yield_c() -> AsyncIterator[int]:
        nonlocal c_seq
        c_seq += 1
        my_id = c_seq
        events.append(f"C{my_id}:enter")
        try:
            yield my_id
        finally:
            events.append(f"C{my_id}:exit")

    async def yield_p(
        b: Annotated[str, Depends(yield_b)],
        c: Annotated[int, Depends(yield_c, use_cache=False)],
    ) -> AsyncIterator[str]:
        events.append("P:enter")
        try:
            yield f"{b}:{c}"
        finally:
            events.append("P:exit")

    @app.get("/trap1-yield")
    async def ep_yield(
        p1: Annotated[str, Depends(yield_p)],
        p2: Annotated[str, Depends(yield_p)],
    ) -> dict[str, str]:
        events.append("endpoint")
        return {"p1": p1, "p2": p2}

    r_yield = client.get("/trap1-yield")
    assert r_yield.status_code == 200
    assert r_yield.json() == {"p1": "b:1", "p2": "b:1"}
    # Exact LIFO teardown: C2 entered after P, so exits before P, which exits before C1, then B
    assert events == [
        "B:enter",
        "C1:enter",
        "P:enter",
        "C2:enter",
        "endpoint",
        "C2:exit",
        "P:exit",
        "C1:exit",
        "B:exit",
    ]

    # Yield + max_concurrency=2 on uncached child under cached parent:
    # Request 1 enters the uncached yield child twice (holding both semaphore slots
    # until the endpoint finishes), blocking Request 2 until Request 1 releases them.
    yield_active = 0
    yield_max = 0
    req1_in_endpoint = anyio.Event()
    release_req1 = anyio.Event()
    yield_calls = 0

    async def limited_yield_c() -> AsyncIterator[int]:
        nonlocal yield_active, yield_max, yield_calls
        yield_active += 1
        yield_max = max(yield_max, yield_active)
        yield_calls += 1
        my_id = yield_calls
        try:
            yield my_id
        finally:
            yield_active -= 1

    p_yield_conc_calls = 0

    async def cached_parent_yield_conc(
        c: Annotated[int, Depends(limited_yield_c, use_cache=False, max_concurrency=2)],
    ) -> int:
        nonlocal p_yield_conc_calls
        p_yield_conc_calls += 1
        return c

    @app.get("/trap1-yield-conc")
    async def ep_yield_conc(
        p1: Annotated[int, Depends(cached_parent_yield_conc)],
        p2: Annotated[int, Depends(cached_parent_yield_conc)],
    ) -> dict[str, int]:
        if p1 == 1:
            req1_in_endpoint.set()
            await release_req1.wait()
        return {"p1": p1, "p2": p2}

    # Non-yield async + max_concurrency=1 on uncached child under cached parent
    non_yield_active = 0
    non_yield_max = 0
    ny_first_entered = anyio.Event()
    ny_release_first = anyio.Event()
    ny_calls = 0

    async def limited_async_c() -> int:
        nonlocal non_yield_active, non_yield_max, ny_calls
        non_yield_active += 1
        non_yield_max = max(non_yield_max, non_yield_active)
        ny_calls += 1
        my_id = ny_calls
        try:
            if my_id == 1:
                ny_first_entered.set()
                await ny_release_first.wait()
            return my_id
        finally:
            non_yield_active -= 1

    p_conc_calls = 0

    async def cached_parent_ny(
        c: Annotated[int, Depends(limited_async_c, use_cache=False, max_concurrency=1)],
    ) -> int:
        nonlocal p_conc_calls
        p_conc_calls += 1
        return c

    @app.get("/trap1-conc")
    async def ep_conc(
        p1: Annotated[int, Depends(cached_parent_ny)],
        p2: Annotated[int, Depends(cached_parent_ny)],
    ) -> dict[str, int]:
        return {"p1": p1, "p2": p2}

    async def _run_conc() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as ac:
            results: list[dict[str, int]] = []

            async def _worker() -> None:
                resp = await ac.get("/trap1-conc")
                assert resp.status_code == 200
                results.append(resp.json())

            async def _coord() -> None:
                await ny_first_entered.wait()
                await checkpoint()
                assert non_yield_active == 1
                ny_release_first.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(_worker)
                tg.start_soon(_worker)
                tg.start_soon(_coord)

            assert len(results) == 2
            # 2 concurrent requests x 2 visits to uncached child = 4 executions,
            # max concurrency strictly 1, cached parent called 1x per request = 2x.
            assert ny_calls == 4
            assert non_yield_max == 1
            assert p_conc_calls == 2

            y_results: list[dict[str, int]] = []

            async def _y_worker() -> None:
                resp = await ac.get("/trap1-yield-conc")
                assert resp.status_code == 200
                y_results.append(resp.json())

            async def _y_coord() -> None:
                await req1_in_endpoint.wait()
                tg.start_soon(_y_worker)
                await checkpoint()
                assert yield_active == 2
                assert yield_calls == 2
                release_req1.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(_y_worker)
                tg.start_soon(_y_coord)

            assert len(y_results) == 2
            assert yield_calls == 4
            assert yield_max == 2
            assert p_yield_conc_calls == 2

    anyio.run(_run_conc, backend="asyncio")


def test_trap1_uncached_first_visit_then_cached_visit_still_runs_uncached_child() -> (
    None
):
    app = FastAPI()
    counts = {"P": 0, "C": 0}

    def dep_c() -> int:
        counts["C"] += 1
        return counts["C"]

    def dep_p(c: Annotated[int, Depends(dep_c, use_cache=False)]) -> dict[str, int]:
        counts["P"] += 1
        return {"p": counts["P"], "c": c}

    @app.get("/trap1-reverse-order")
    def ep_reverse(
        p_uncached: Annotated[dict[str, int], Depends(dep_p, use_cache=False)],
        p_cached: Annotated[dict[str, int], Depends(dep_p, use_cache=True)],
    ) -> dict[str, Any]:
        assert p_uncached is p_cached
        return {"first": p_uncached, "second": p_cached}

    client = TestClient(app)
    resp = client.get("/trap1-reverse-order")
    assert resp.status_code == 200
    assert resp.json() == {
        "first": {"p": 1, "c": 1},
        "second": {"p": 1, "c": 1},
    }
    assert counts == {"P": 1, "C": 2}


# ---------------------------------------------------------------------------
# 4. Trap 2: Pre-populated external dependency_cache
# ---------------------------------------------------------------------------


def test_trap2_prepopulated_external_dependency_cache_validates_and_creates_lazy_objects() -> (
    None
):
    dep_calls = 0

    def dep_with_param_and_side_objects(
        count: Annotated[int, Query(gt=0)],
        response: Response,
        bg: BackgroundTasks,
    ) -> str:
        nonlocal dep_calls
        dep_calls += 1
        return f"live:{count}:{response}:{bg}"

    def endpoint(
        val: Annotated[str, Depends(dep_with_param_and_side_objects)],
    ) -> dict[str, str]:
        return {"val": val}

    dependant = get_dependant(path="/trap2", call=endpoint)
    cache_key = (dep_with_param_and_side_objects, (), "")

    async def _run() -> None:
        # Case A: invalid query param MUST still fail validation despite pre-populated cache
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            bad_req = _make_http_request(
                path="/trap2",
                query_string=b"count=not-an-int",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_bad = await solve_dependencies(
                request=bad_req,
                dependant=dependant,
                dependency_cache={cache_key: "preset-value"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert len(solved_bad.errors) == 1
            assert solved_bad.errors[0]["loc"] == ("query", "count")
            assert dep_calls == 0

        # Case B: valid query param returns preset value AND still materializes
        # lazy Response + BackgroundTasks required by the dependency's signature
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            good_req = _make_http_request(
                path="/trap2",
                query_string=b"count=5",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved_good = await solve_dependencies(
                request=good_req,
                dependant=dependant,
                response=None,
                background_tasks=None,
                dependency_cache={cache_key: "preset-value"},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved_good.errors == []
            assert solved_good.values == {"val": "preset-value"}
            assert solved_good.background_tasks is not None
            assert solved_good._response is not None
            assert dep_calls == 0

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 5. Trap 3: Grandchild override introducing SecurityScopes under differing parent scopes
# ---------------------------------------------------------------------------


def test_trap3_grandchild_override_security_scopes_under_differing_parent_scopes() -> (
    None
):
    app = FastAPI()

    def dep_b() -> str:
        return "orig-b"

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        return f"a:{b}"

    def p1(a: Annotated[str, Depends(dep_a)]) -> str:
        return f"p1:{a}"

    def p2(a: Annotated[str, Depends(dep_a)]) -> str:
        return f"p2:{a}"

    @app.get("/trap3")
    def endpoint_trap3(
        x: Annotated[str, Security(p1, scopes=["read"])],
        y: Annotated[str, Security(p2, scopes=["write"])],
    ) -> dict[str, str]:
        return {"x": x, "y": y}

    seen_scopes: list[list[str]] = []

    def ovr_b_record(scopes: SecurityScopes) -> str:
        seen_scopes.append(list(scopes.scopes))
        return f"ovr:{','.join(scopes.scopes)}"

    def ovr_b_forbid_write(scopes: SecurityScopes) -> str:
        seen_scopes.append(list(scopes.scopes))
        if "write" in scopes.scopes:
            raise HTTPException(status_code=403, detail="write forbidden")
        return "allowed"

    client = TestClient(app)

    # Warm without overrides first so static _runtime_cache on dep_a has empty scopes_for_cache
    r_warm = client.get("/trap3")
    assert r_warm.status_code == 200
    assert r_warm.json() == {"x": "p1:a:orig-b", "y": "p2:a:orig-b"}

    # Override dep_b with a callable reading SecurityScopes: MUST run for BOTH ["read"] and ["write"]
    app.dependency_overrides[dep_b] = ovr_b_record
    try:
        seen_scopes.clear()
        r_rec = client.get("/trap3")
        assert r_rec.status_code == 200
        assert seen_scopes == [["read"], ["write"]]
    finally:
        app.dependency_overrides.clear()

    # Override dep_b rejecting "write" with 403: MUST NOT be bypassed by dep_a cache!
    app.dependency_overrides[dep_b] = ovr_b_forbid_write
    try:
        seen_scopes.clear()
        r_403 = client.get("/trap3")
        assert r_403.status_code == 403
        assert r_403.json() == {"detail": "write forbidden"}
        assert seen_scopes == [["read"], ["write"]]
    finally:
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 6. Trap 4: Mid-request overrides mutations (install, equal swap, cycle, clear, repopulate)
# ---------------------------------------------------------------------------


def test_trap4_mid_request_override_install_equal_swap_cycle_and_clear_repopulate() -> (
    None
):
    # 6a. Mid-request override install (both from empty overrides AND from non-empty overrides)
    app_install = FastAPI()
    events: list[str] = []

    def dep_b() -> str:
        events.append("orig_b")
        return "orig-b"

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        events.append("dep_a")
        return f"a:{b}"

    def ovr_sub() -> str:
        events.append("ovr_sub")
        return "sub"

    def ovr_b(s: Annotated[str, Depends(ovr_sub)]) -> str:
        events.append("ovr_b")
        return f"ovr:{s}"

    def install_override() -> str:
        app_install.dependency_overrides[dep_b] = ovr_b
        return "installed"

    def unrelated_dep() -> str:
        return "unrelated"

    @app_install.get("/install")
    def ep_install(
        first: Annotated[str, Depends(dep_a)],
        _m: Annotated[str, Depends(install_override)],
        second: Annotated[str, Depends(dep_a)],
        _u: Annotated[str, Depends(unrelated_dep)],
    ) -> dict[str, str]:
        return {"first": first, "second": second}

    client_install = TestClient(app_install)

    # Start with EMPTY overrides -> install mid-request -> second dep_a MUST recurse into ovr_b -> ovr_sub
    events.clear()
    try:
        r1 = client_install.get("/install")
        assert r1.status_code == 200
        assert "ovr_sub" in events
    finally:
        app_install.dependency_overrides.clear()

    # Start with NON-EMPTY overrides -> install another override mid-request -> second dep_a MUST recurse
    events.clear()
    app_install.dependency_overrides[unrelated_dep] = lambda: "mocked-unrelated"
    try:
        r2 = client_install.get("/install")
        assert r2.status_code == 200
        assert "ovr_sub" in events
    finally:
        app_install.dependency_overrides.clear()

    # 6b. EqualAsyncCallable -> EqualSyncCallable mid-request swap
    class EqualCallable:
        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqualCallable)

        def __hash__(self) -> int:
            return 1

    swap_events: list[str] = []

    def async_sub() -> str:
        swap_events.append("async_sub")
        return "a-sub"

    def sync_sub() -> str:
        swap_events.append("sync_sub")
        return "s-sub"

    class EqualAsyncCallable(EqualCallable):
        async def __call__(self, s: Annotated[str, Depends(async_sub)]) -> str:
            swap_events.append("eq_async")
            return f"async:{s}"

    class EqualSyncCallable(EqualCallable):
        def __call__(self, s: Annotated[str, Depends(sync_sub)]) -> str:
            swap_events.append("eq_sync")
            return f"sync:{s}"

    eq_async = EqualAsyncCallable()
    eq_sync = EqualSyncCallable()
    assert eq_async == eq_sync

    app_swap = FastAPI()

    def target_dep() -> str:
        return "orig-target"

    def parent_dep(t: Annotated[str, Depends(target_dep)]) -> str:
        return f"p:{t}"

    def swap_to_sync() -> str:
        app_swap.dependency_overrides[target_dep] = eq_sync
        return "swapped"

    @app_swap.get("/swap")
    def ep_swap(
        p1: Annotated[str, Depends(parent_dep)],
        _s: Annotated[str, Depends(swap_to_sync)],
        p2: Annotated[str, Depends(parent_dep)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    app_swap.dependency_overrides[target_dep] = eq_async
    try:
        r_swap = TestClient(app_swap).get("/swap")
        assert r_swap.status_code == 200
        assert "async_sub" in swap_events
        assert "sync_sub" in swap_events
    finally:
        app_swap.dependency_overrides.clear()

    # 6c. Runtime override cycle introduced mid-request after first visit cached dep_a
    app_cycle = FastAPI()

    def cyc_b() -> str:
        return "b"

    def cyc_a(b: Annotated[str, Depends(cyc_b)]) -> str:
        return f"a:{b}"

    def introduce_cycle() -> str:
        app_cycle.dependency_overrides[cyc_b] = cyc_a
        return "cycled"

    def dummy_dep() -> str:
        return "dummy"

    @app_cycle.get("/cycle")
    def ep_cycle(
        a1: Annotated[str, Depends(cyc_a)],
        _c: Annotated[str, Depends(introduce_cycle)],
        a2: Annotated[str, Depends(cyc_a)],
        _d: Annotated[str, Depends(dummy_dep)],
    ) -> dict[str, str]:
        return {"a1": a1, "a2": a2}

    app_cycle.dependency_overrides[dummy_dep] = lambda: "mock-dummy"
    try:
        with pytest.raises(FastAPIError, match="Circular dependency detected"):
            TestClient(app_cycle).get("/cycle")
    finally:
        app_cycle.dependency_overrides.clear()

    # 6d. Nested overrides.clear() (no NoneType crash) AND clear() + re-populate
    app_clear = FastAPI()
    clear_events: list[str] = []

    def orig_leaf_sub() -> str:
        clear_events.append("orig_leaf_sub")
        return "orig-sub"

    def orig_leaf(s: Annotated[str, Depends(orig_leaf_sub)]) -> str:
        clear_events.append("orig_leaf")
        return f"orig:{s}"

    def holder(v: Annotated[str, Depends(orig_leaf)]) -> str:
        return f"h:{v}"

    def do_clear() -> str:
        app_clear.dependency_overrides.clear()
        clear_events.append("cleared")
        return "cleared"

    def after_clear_child() -> str:
        clear_events.append("after_clear_child")
        return "ok"

    def nested_clearer(
        _c: Annotated[str, Depends(do_clear)],
        _a: Annotated[str, Depends(after_clear_child)],
    ) -> str:
        return "nested-cleared"

    @app_clear.get("/nested-clear")
    def ep_nested_clear(
        h1: Annotated[str, Depends(holder)],
        _nc: Annotated[str, Depends(nested_clearer)],
        h2: Annotated[str, Depends(holder)],
    ) -> dict[str, str]:
        return {"h1": h1, "h2": h2}

    app_clear.dependency_overrides[orig_leaf] = lambda: "mocked-leaf"
    try:
        r_clr = TestClient(app_clear).get("/nested-clear")
        assert r_clr.status_code == 200
        # After nested clear, h2 MUST recurse into un-overridden orig_leaf -> orig_leaf_sub!
        assert "orig_leaf_sub" in clear_events
    finally:
        app_clear.dependency_overrides.clear()

    # 6e. Nested clear() + re-populate with a different override
    repop_events: list[str] = []

    def repop_sub_v2() -> str:
        repop_events.append("repop_sub_v2")
        return "v2"

    def ovr_v2(s: Annotated[str, Depends(repop_sub_v2)]) -> str:
        return f"ovr-v2:{s}"

    def do_repopulate() -> str:
        app_clear.dependency_overrides[orig_leaf] = ovr_v2
        repop_events.append("repopulated")
        return "repop"

    def touch_after_repop() -> str:
        repop_events.append("touched")
        return "touched"

    def nested_clear_and_repop(
        _c: Annotated[str, Depends(do_clear)],
        _r: Annotated[str, Depends(do_repopulate)],
        _t: Annotated[str, Depends(touch_after_repop)],
    ) -> str:
        return "done"

    @app_clear.get("/nested-repop")
    def ep_nested_repop(
        h1: Annotated[str, Depends(holder)],
        _ncr: Annotated[str, Depends(nested_clear_and_repop)],
        h2: Annotated[str, Depends(holder)],
    ) -> dict[str, str]:
        return {"h1": h1, "h2": h2}

    app_clear.dependency_overrides[orig_leaf] = lambda: "ovr-v1"
    try:
        r_repop = TestClient(app_clear).get("/nested-repop")
        assert r_repop.status_code == 200
        assert "repop_sub_v2" in repop_events
    finally:
        app_clear.dependency_overrides.clear()

    # 6f. Pydantic query validator mutating overrides mid-request (even when sibling fails 422!)
    app_val = FastAPI()
    val_events: list[str] = []

    def val_leaf() -> str:
        val_events.append("orig_val_leaf")
        return "orig"

    def val_parent(v: Annotated[str, Depends(val_leaf)]) -> str:
        return f"p:{v}"

    def val_ovr_sub() -> str:
        val_events.append("val_ovr_sub")
        return "sub"

    def val_ovr_leaf(s: Annotated[str, Depends(val_ovr_sub)]) -> str:
        return f"ovr:{s}"

    def validator_mutating_overrides(raw: Any) -> Any:
        app_val.dependency_overrides[val_leaf] = val_ovr_leaf
        return raw

    def failing_validator_dep(
        bad_num: Annotated[int, BeforeValidator(validator_mutating_overrides), Query()],
    ) -> int:
        val_events.append("failing_validator_dep_should_not_run")
        return bad_num

    def val_dummy() -> str:
        return "dummy"

    @app_val.get("/validator-mut")
    def ep_validator_mut(
        p1: Annotated[str, Depends(val_parent)],
        p2: Annotated[str, Depends(val_parent)],
        _f: Annotated[int, Depends(failing_validator_dep)],
        p3: Annotated[str, Depends(val_parent)],
        _d: Annotated[str, Depends(val_dummy)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2, "p3": p3}

    # p2 hits verified cache (clearing overrides_dirty=False), then failing_validator_dep's
    # BeforeValidator mutates overrides AND fails int parsing (so failing_validator_dep never runs),
    # then p3 MUST detect overrides_dirty=True from request_params_to_args and recurse into val_ovr_sub!
    app_val.dependency_overrides[val_dummy] = lambda: "mock"
    try:
        r_val = TestClient(app_val).get("/validator-mut?bad_num=not-an-int")
        assert r_val.status_code == 422
        assert "val_ovr_sub" in val_events
        assert "failing_validator_dep_should_not_run" not in val_events
    finally:
        app_val.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 7. Trap 5: UnhashableCallable override + MappingProxyType / custom Mapping provider
# ---------------------------------------------------------------------------


def test_trap5_unhashable_callable_override_and_mapping_proxy_provider() -> None:
    class UnhashableAsyncOverride:
        def __init__(self, label: str) -> None:
            self.label = label
            self.calls = 0

        def __eq__(self, other: object) -> bool:
            return self is other

        async def __call__(self, q: int = 1) -> str:
            self.calls += 1
            return f"{self.label}:{q}:{self.calls}"

    class UnhashableGenOverride:
        def __init__(self) -> None:
            self.entered = 0
            self.exited = 0

        def __eq__(self, other: object) -> bool:
            return self is other

        def __call__(self) -> Iterator[str]:
            self.entered += 1
            try:
                yield f"gen:{self.entered}"
            finally:
                self.exited += 1

    ovr_async = UnhashableAsyncOverride("unhashable")
    ovr_gen = UnhashableGenOverride()
    with pytest.raises(TypeError):
        hash(ovr_async)
    with pytest.raises(TypeError):
        hash(ovr_gen)

    app = FastAPI()

    async def leaf_dep(q: int = 1) -> str:
        return f"orig:{q}"

    def gen_dep() -> str:
        return "orig-gen"

    top = _build_diamond_chain(depth=4, leaf=leaf_dep, async_nodes=True)

    @app.get("/trap5-diamond")
    async def ep_trap5(
        d: Annotated[Any, Depends(top)],
        g1: Annotated[str, Depends(gen_dep)],
        g2: Annotated[str, Depends(gen_dep)],
    ) -> dict[str, Any]:
        node = d
        for _ in range(4):
            node = node[0]
        return {"leaf": node, "g1": g1, "g2": g2}

    app.dependency_overrides[leaf_dep] = ovr_async
    app.dependency_overrides[gen_dep] = ovr_gen
    try:
        resp = TestClient(app).get("/trap5-diamond?q=9")
        assert resp.status_code == 200
        assert resp.json() == {"leaf": "unhashable:9:1", "g1": "gen:1", "g2": "gen:1"}
        assert ovr_async.calls == 1
        assert ovr_gen.entered == 1
        assert ovr_gen.exited == 1
    finally:
        app.dependency_overrides.clear()

    # MappingProxyType AND custom Mapping (with NO .copy() method) via solve_dependencies
    class ReadOnlyMapping(Mapping[Any, Any]):
        def __init__(self, data: dict[Any, Any]) -> None:
            self._data = data

        def __getitem__(self, key: Any) -> Any:
            return self._data[key]

        def __iter__(self) -> Iterator[Any]:
            return iter(self._data)

        def __len__(self) -> int:
            return len(self._data)

    class Provider:
        def __init__(self, overrides: Mapping[Any, Any]) -> None:
            self.dependency_overrides = overrides

    def endpoint_direct(
        a: Annotated[str, Depends(leaf_dep)],
        b: Annotated[str, Depends(leaf_dep)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    dep = get_dependant(path="/direct", call=endpoint_direct)

    async def _run_mappings() -> None:
        for mapping_cls_name, overrides_map in (
            ("proxy", MappingProxyType({leaf_dep: UnhashableAsyncOverride("proxy")})),
            (
                "custom",
                ReadOnlyMapping({leaf_dep: UnhashableAsyncOverride("custom")}),
            ),
        ):
            async with (
                AsyncExitStack() as req_stack,
                AsyncExitStack() as fn_stack,
            ):
                req = _make_http_request(
                    path="/direct",
                    query_string=b"q=3",
                    request_stack=req_stack,
                    function_stack=fn_stack,
                )
                solved = await solve_dependencies(
                    request=req,
                    dependant=dep,
                    dependency_overrides_provider=Provider(overrides_map),
                    async_exit_stack=req_stack,
                    embed_body_fields=False,
                )
                assert solved.errors == []
                assert solved.values == {
                    "a": f"{mapping_cls_name}:3:1",
                    "b": f"{mapping_cls_name}:3:1",
                }

    anyio.run(_run_mappings, backend="asyncio")


# ---------------------------------------------------------------------------
# 8. F4 Red-to-Green: Override cache key computed scope
# ---------------------------------------------------------------------------


def test_red_to_green_f4_override_cache_key_scope_dedup_reverse_and_function_scope() -> (
    None
):
    app = FastAPI()

    class SessionObj:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.open = True

    def yield_db() -> Iterator[SessionObj]:
        s = SessionObj(0)
        try:
            yield s
        finally:
            s.open = False

    def plain_dep() -> SessionObj:
        return SessionObj(0)

    @app.get("/f4-yield-overridden-by-plain")
    def ep_yield_by_plain(
        s_default: Annotated[SessionObj, Depends(yield_db)],
        s_req: Annotated[SessionObj, Depends(yield_db, scope="request")],
        s_fn: Annotated[SessionObj, Depends(yield_db, scope="function")],
    ) -> dict[str, Any]:
        return {
            "same_default_and_request": s_default is s_req,
            "different_from_function": s_default is not s_fn,
            "default_idx": s_default.idx,
            "req_idx": s_req.idx,
            "fn_idx": s_fn.idx,
        }

    @app.get("/f4-plain-overridden-by-yield")
    def ep_plain_by_yield(
        s1: Annotated[SessionObj, Depends(plain_dep)],
        s2: Annotated[SessionObj, Depends(plain_dep, scope="request")],
    ) -> StreamingResponse:
        same = s1 is s2

        def _stream() -> Iterator[str]:
            yield json.dumps({"same": same, "open_during_stream": s1.open})

        return StreamingResponse(_stream())

    client = TestClient(app)

    # F4 Part 1: yield_db (default + scope="request") overridden by plain func ->
    # MUST deduplicate to 1x call & exact same object, while scope="function" stays separate!
    plain_calls = 0

    def fake_plain_db() -> SessionObj:
        nonlocal plain_calls
        plain_calls += 1
        return SessionObj(plain_calls)

    app.dependency_overrides[yield_db] = fake_plain_db
    try:
        r1 = client.get("/f4-yield-overridden-by-plain")
        assert r1.status_code == 200
        assert r1.json() == {
            "same_default_and_request": True,
            "different_from_function": True,
            "default_idx": 1,
            "req_idx": 1,
            "fn_idx": 2,
        }
        assert plain_calls == 2
    finally:
        app.dependency_overrides.clear()

    # F4 Part 2: Reverse — plain_dep overridden by yield dep preserves "request" teardown
    yield_ovr_events: list[str] = []
    yield_ovr_calls = 0

    def fake_yield_dep() -> Iterator[SessionObj]:
        nonlocal yield_ovr_calls
        yield_ovr_calls += 1
        s = SessionObj(yield_ovr_calls)
        yield_ovr_events.append("enter")
        try:
            yield s
        finally:
            s.open = False
            yield_ovr_events.append("exit")

    app.dependency_overrides[plain_dep] = fake_yield_dep
    try:
        r2 = client.get("/f4-plain-overridden-by-yield")
        assert r2.status_code == 200
        # Matches upstream 05e6df7 (_get_cache_key uses sub_dependant's own computed_scope:
        # "" for Depends(plain_dep) vs "request" for Depends(plain_dep, scope="request")),
        # while the yield override still exits cleanly after streaming completes.
        assert r2.json() == {"same": False, "open_during_stream": True}
        assert yield_ovr_calls == 2
        assert yield_ovr_events == ["enter", "enter", "exit", "exit"]
    finally:
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 9. F6 Red-to-Green: _DependantRuntimeCache invalidation & Dependant.__copy__
# ---------------------------------------------------------------------------


def test_red_to_green_f6_runtime_cache_invalidation_mutations_and_copy() -> None:
    def fn_a() -> str:
        return "a"

    def fn_sec(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    # 9a. Preserve __slots__ (no __dict__) and exact dataclasses.fields(Dependant)
    base_dep = Dependant(call=fn_a)
    assert not hasattr(base_dep, "__dict__")
    field_names = [f.name for f in dataclasses.fields(Dependant)]
    assert field_names == [
        "path_params",
        "query_params",
        "header_params",
        "cookie_params",
        "body_params",
        "dependencies",
        "name",
        "call",
        "request_param_name",
        "websocket_param_name",
        "http_connection_param_name",
        "response_param_name",
        "background_tasks_param_name",
        "security_scopes_param_name",
        "own_oauth_scopes",
        "parent_oauth_scopes",
        "use_cache",
        "path",
        "scope",
        "concurrency",
        "_runtime_cache",
    ]

    # 9b. own_oauth_scopes.append("write") invalidates _runtime_cache
    dep_own = Dependant(call=fn_a, own_oauth_scopes=["read"])
    rt_own_1 = _get_dependant_runtime_cache(dependant=dep_own)
    assert rt_own_1.oauth_scopes == ("read",)
    assert rt_own_1.cache_key == (fn_a, ("read",), "")
    assert dep_own.own_oauth_scopes is not None
    dep_own.own_oauth_scopes.append("write")
    rt_own_2 = _get_dependant_runtime_cache(dependant=dep_own)
    assert rt_own_2 is not rt_own_1
    assert rt_own_2.oauth_scopes == ("read", "write")
    assert rt_own_2.cache_key == (fn_a, ("read", "write"), "")

    # 9c. parent_oauth_scopes.append("read") invalidates _runtime_cache
    dep_par = Dependant(
        call=fn_sec,
        security_scopes_param_name="scopes",
        parent_oauth_scopes=[],
    )
    rt_par_1 = _get_dependant_runtime_cache(dependant=dep_par)
    assert rt_par_1.oauth_scopes == ()
    assert rt_par_1.cache_key == (fn_sec, (), "")
    assert dep_par.parent_oauth_scopes is not None
    dep_par.parent_oauth_scopes.append("read")
    rt_par_2 = _get_dependant_runtime_cache(dependant=dep_par)
    assert rt_par_2 is not rt_par_1
    assert rt_par_2.oauth_scopes == ("read",)
    assert rt_par_2.cache_key == (fn_sec, ("read",), "")

    # 9d. dep.dependencies.append(sec_dep) invalidates _runtime_cache
    sec_dep = Dependant(call=fn_sec, security_scopes_param_name="scopes")
    dep_children = Dependant(call=fn_a, parent_oauth_scopes=["read"])
    rt_dep_1 = _get_dependant_runtime_cache(dependant=dep_children)
    assert rt_dep_1.cache_key == (fn_a, (), "")
    dep_children.dependencies.append(sec_dep)
    rt_dep_2 = _get_dependant_runtime_cache(dependant=dep_children)
    assert rt_dep_2 is not rt_dep_1
    assert rt_dep_2.cache_key == (fn_a, ("read",), "")

    # 9e. child.security_scopes_param_name = "scopes" invalidates ancestor _runtime_cache
    child = Dependant(call=fn_a)
    parent = Dependant(
        call=fn_a,
        dependencies=[child],
        parent_oauth_scopes=["admin"],
    )
    rt_anc_1 = _get_dependant_runtime_cache(dependant=parent)
    assert rt_anc_1.cache_key == (fn_a, (), "")
    child.security_scopes_param_name = "scopes"
    rt_anc_2 = _get_dependant_runtime_cache(dependant=parent)
    assert rt_anc_2 is not rt_anc_1
    assert rt_anc_2.cache_key == (fn_a, ("admin",), "")

    # 9f. copy.copy(dep) clears _runtime_cache on base Dependant AND custom subclass
    orig = Dependant(call=fn_a, own_oauth_scopes=["s1"])
    orig_rt = _get_dependant_runtime_cache(dependant=orig)
    assert orig._runtime_cache is orig_rt
    cloned = copy.copy(orig)
    assert type(cloned) is Dependant
    assert not hasattr(cloned, "__dict__")
    assert cloned._runtime_cache is None
    assert cloned.call is fn_a
    assert cloned.own_oauth_scopes == ["s1"]
    cloned_rt = _get_dependant_runtime_cache(dependant=cloned)
    assert cloned_rt is not orig_rt
    assert cloned_rt.cache_key == orig_rt.cache_key

    # Custom subclass with both __dict__ and custom attribute
    class CustomDictDependant(Dependant):
        def __init__(self, extra_tag: str, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.extra_tag = extra_tag

    sub_dict = CustomDictDependant(extra_tag="v1", call=fn_a, own_oauth_scopes=["s2"])
    sub_dict_rt = _get_dependant_runtime_cache(dependant=sub_dict)
    assert sub_dict._runtime_cache is sub_dict_rt
    sub_dict_copy = copy.copy(sub_dict)
    assert isinstance(sub_dict_copy, CustomDictDependant)
    assert sub_dict_copy._runtime_cache is None
    assert sub_dict_copy.extra_tag == "v1"
    assert sub_dict_copy.own_oauth_scopes == ["s2"]

    # Custom slotted subclass
    class CustomSlottedDependant(Dependant):
        __slots__ = ("slot_tag",)

        def __init__(self, slot_tag: str, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.slot_tag = slot_tag

    sub_slot = CustomSlottedDependant(slot_tag="s-tag", call=fn_a)
    _ = _get_dependant_runtime_cache(dependant=sub_slot)
    sub_slot_copy = copy.copy(sub_slot)
    assert isinstance(sub_slot_copy, CustomSlottedDependant)
    assert not hasattr(sub_slot_copy, "__dict__")
    assert sub_slot_copy._runtime_cache is None
    assert sub_slot_copy.slot_tag == "s-tag"


# ---------------------------------------------------------------------------
# 10. Response, BackgroundTasks, ContextVar, yield suppression, scopes, None & replace
# ---------------------------------------------------------------------------


def test_diamond_response_background_tasks_contextvar_yield_suppression_none_and_replace() -> (
    None
):
    app = FastAPI()
    trace_var: ContextVar[str] = ContextVar("pr12_trace_var", default="unset")
    bg_log: list[str] = []
    none_calls = 0
    leaf_calls = 0

    def none_leaf() -> None:
        nonlocal none_calls
        none_calls += 1
        return None

    async def ctx_and_side_effects_leaf(
        response: Response,
        bg: BackgroundTasks,
        _n: Annotated[None, Depends(none_leaf)],
    ) -> AsyncIterator[str]:
        nonlocal leaf_calls
        leaf_calls += 1
        response.headers["X-Diamond-Leaf"] = "set"
        response.set_cookie("d_cookie", "ok")
        bg.add_task(bg_log.append, "leaf-bg")
        token = trace_var.set("in-diamond")
        try:
            yield "ctx-ok"
        finally:
            trace_var.reset(token)

    top_ctx = _build_diamond_chain(depth=4, leaf=ctx_and_side_effects_leaf)

    @app.get("/diamond-ctx")
    async def ep_diamond_ctx(
        a: Annotated[Any, Depends(top_ctx)],
        b: Annotated[Any, Depends(top_ctx)],
        _n1: Annotated[None, Depends(none_leaf)],
        _n2: Annotated[None, Depends(none_leaf)],
        bg: BackgroundTasks,
    ) -> dict[str, Any]:
        assert a is b
        bg.add_task(bg_log.append, "endpoint-bg")
        return {"trace": trace_var.get(), "none_is_none": _n1 is None and _n2 is None}

    # Yield exception suppression across diamond
    suppressed_events: list[str] = []

    class HandledDomainError(Exception):
        pass

    async def suppressing_yield_leaf() -> AsyncIterator[str]:
        suppressed_events.append("enter")
        try:
            yield "ok"
        except HandledDomainError:
            suppressed_events.append("suppressed")
            raise HTTPException(status_code=409, detail="converted") from None

    top_sup = _build_diamond_chain(depth=3, leaf=suppressing_yield_leaf)

    @app.get("/diamond-suppress")
    async def ep_suppress(
        _a: Annotated[Any, Depends(top_sup)],
        _b: Annotated[Any, Depends(top_sup)],
    ) -> dict[str, str]:
        raise HandledDomainError("boom")

    # scope="function" vs scope="request" across diamond StreamingResponse
    class Resource:
        def __init__(self) -> None:
            self.open = True

    def fn_scoped_res() -> Iterator[Resource]:
        r = Resource()
        try:
            yield r
        finally:
            r.open = False

    def req_scoped_res() -> Iterator[Resource]:
        r = Resource()
        try:
            yield r
        finally:
            r.open = False

    def pair_left(
        f: Annotated[Resource, Depends(fn_scoped_res, scope="function")],
        r: Annotated[Resource, Depends(req_scoped_res, scope="request")],
    ) -> tuple[Resource, Resource]:
        return (f, r)

    def pair_right(
        f: Annotated[Resource, Depends(fn_scoped_res, scope="function")],
        r: Annotated[Resource, Depends(req_scoped_res, scope="request")],
    ) -> tuple[Resource, Resource]:
        return (f, r)

    @app.get("/diamond-scopes")
    def ep_scopes(
        left: Annotated[tuple[Resource, Resource], Depends(pair_left)],
        right: Annotated[tuple[Resource, Resource], Depends(pair_right)],
    ) -> StreamingResponse:
        assert left[0] is right[0]
        assert left[1] is right[1]
        fn_res, req_res = left

        def _gen() -> Iterator[str]:
            yield json.dumps({"fn_open": fn_res.open, "req_open": req_res.open})

        return StreamingResponse(_gen())

    client = TestClient(app)

    r_ctx = client.get("/diamond-ctx")
    assert r_ctx.status_code == 200
    assert r_ctx.json() == {"trace": "in-diamond", "none_is_none": True}
    assert r_ctx.headers["x-diamond-leaf"] == "set"
    assert "d_cookie=ok" in r_ctx.headers["set-cookie"]
    assert bg_log == ["leaf-bg", "endpoint-bg"]
    assert leaf_calls == 1
    assert none_calls == 1
    assert trace_var.get() == "unset"

    r_sup = client.get("/diamond-suppress")
    assert r_sup.status_code == 409
    assert r_sup.json() == {"detail": "converted"}
    assert suppressed_events == ["enter", "suppressed"]

    r_sc = client.get("/diamond-scopes")
    assert r_sc.status_code == 200
    assert r_sc.json() == {"fn_open": False, "req_open": True}

    # Direct solve_dependencies + dataclasses.replace(solved, ...) across diamond
    direct_none_calls = 0

    async def direct_none() -> None:
        nonlocal direct_none_calls
        direct_none_calls += 1
        return None

    direct_top = _build_diamond_chain(depth=4, leaf=direct_none)

    async def direct_ep(
        x: Annotated[Any, Depends(direct_top)],
        y: Annotated[Any, Depends(direct_top)],
    ) -> dict[str, Any]:
        return {"x": x, "y": y}

    direct_dep = get_dependant(path="/direct-diamond", call=direct_ep)

    async def _run_replace() -> None:
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/direct-diamond",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=direct_dep,
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved.values["x"] is solved.values["y"]
            assert direct_none_calls == 1
            replaced = dataclasses.replace(solved, values={"custom": 123})
            assert replaced.values == {"custom": 123}
            assert replaced.dependency_cache is solved.dependency_cache
            assert isinstance(replaced.response, Response)

    anyio.run(_run_replace, backend="asyncio")


# ---------------------------------------------------------------------------
# 11. Hardening regressions: ABA snapshot poisoning, MappingProxy mutation,
#     EqualCallable use_cache=False swap, body validator, external None cache
# ---------------------------------------------------------------------------


def test_aba_override_snapshot_mutation_mapping_proxy_use_cache_false_swap_and_body_validator() -> (
    None
):
    # 11a. ABA snapshot poisoning: start non-empty -> install overrides[dep_b] ->
    # first visit dep_p (cache miss) -> delete overrides[dep_b] (back to snap_1!) ->
    # second visit dep_p MUST recurse into un-overridden dep_b -> orig_b_sub!
    app_aba = FastAPI()
    aba_events: list[str] = []

    def orig_b_sub() -> str:
        aba_events.append("orig_b_sub")
        return "orig-sub"

    def dep_b(s: Annotated[str, Depends(orig_b_sub)]) -> str:
        aba_events.append("orig_b")
        return f"orig_b:{s}"

    def ovr_b() -> str:
        aba_events.append("ovr_b")
        return "ovr_b"

    def dep_p(b: Annotated[str, Depends(dep_b)]) -> str:
        aba_events.append("dep_p")
        return f"p:{b}"

    def install_b() -> str:
        app_aba.dependency_overrides[dep_b] = ovr_b
        return "installed"

    def remove_b() -> str:
        del app_aba.dependency_overrides[dep_b]
        return "removed"

    def dummy() -> str:
        return "dummy"

    @app_aba.get("/aba")
    def ep_aba(
        _1: Annotated[str, Depends(install_b)],
        p1: Annotated[str, Depends(dep_p)],
        _2: Annotated[str, Depends(remove_b)],
        p2: Annotated[str, Depends(dep_p)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    app_aba.dependency_overrides[dummy] = lambda: "mock-dummy"
    try:
        r_aba = TestClient(app_aba).get("/aba")
        assert r_aba.status_code == 200
        assert aba_events == ["ovr_b", "dep_p", "orig_b_sub"]
    finally:
        app_aba.dependency_overrides.clear()

    # 11b. ABA via MappingProxyType(backing_dict) mutated behind the read-only proxy
    proxy_events: list[str] = []
    backing: dict[Any, Any] = {dummy: lambda: "mock-dummy"}
    proxy_overrides: Mapping[Any, Any] = MappingProxyType(backing)

    class ProxyProvider:
        def __init__(self, overrides: Mapping[Any, Any]) -> None:
            self.dependency_overrides = overrides

    def proxy_orig_sub() -> str:
        proxy_events.append("proxy_orig_sub")
        return "orig-sub"

    def proxy_leaf(s: Annotated[str, Depends(proxy_orig_sub)]) -> str:
        proxy_events.append("proxy_orig_leaf")
        return f"orig:{s}"

    def proxy_ovr_leaf() -> str:
        proxy_events.append("proxy_ovr_leaf")
        return "ovr"

    def proxy_parent(v: Annotated[str, Depends(proxy_leaf)]) -> str:
        proxy_events.append("proxy_parent")
        return f"p:{v}"

    def proxy_install() -> str:
        backing[proxy_leaf] = proxy_ovr_leaf
        return "in"

    def proxy_remove() -> str:
        del backing[proxy_leaf]
        return "out"

    def proxy_ep(
        _1: Annotated[str, Depends(proxy_install)],
        p1: Annotated[str, Depends(proxy_parent)],
        _2: Annotated[str, Depends(proxy_remove)],
        p2: Annotated[str, Depends(proxy_parent)],
        _d: Annotated[str, Depends(dummy)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2}

    proxy_dep = get_dependant(path="/proxy-aba", call=proxy_ep)

    async def _run_proxy_aba() -> None:
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/proxy-aba",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=proxy_dep,
                dependency_overrides_provider=ProxyProvider(proxy_overrides),
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert proxy_events == ["proxy_ovr_leaf", "proxy_parent", "proxy_orig_sub"]

    anyio.run(_run_proxy_aba, backend="asyncio")

    # 11c. EqualAsyncCallable -> EqualSyncCallable swap directly on a use_cache=False target
    class EqBase:
        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqBase)

        def __hash__(self) -> int:
            return 7

    class EqAsync(EqBase):
        async def __call__(self) -> str:
            return "ran-async"

    class EqSync(EqBase):
        def __call__(self) -> str:
            return "ran-sync"

    eq_async = EqAsync()
    eq_sync = EqSync()
    assert eq_async == eq_sync

    app_eq = FastAPI()

    def uncached_target() -> str:
        return "orig"

    def swap_target() -> str:
        app_eq.dependency_overrides[uncached_target] = eq_sync
        return "swapped"

    @app_eq.get("/eq-uncached")
    def ep_eq_uncached(
        t1: Annotated[str, Depends(uncached_target, use_cache=False)],
        _s: Annotated[str, Depends(swap_target)],
        t2: Annotated[str, Depends(uncached_target, use_cache=False)],
    ) -> dict[str, str]:
        return {"t1": t1, "t2": t2}

    app_eq.dependency_overrides[uncached_target] = eq_async
    try:
        r_eq = TestClient(app_eq).get("/eq-uncached")
        assert r_eq.status_code == 200
        assert r_eq.json() == {"t1": "ran-async", "t2": "ran-sync"}
    finally:
        app_eq.dependency_overrides.clear()

    # 11d. Mid-request Pydantic body BeforeValidator mutating overrides (failing 422 sibling)
    app_body = FastAPI()
    body_events: list[str] = []

    def body_leaf() -> str:
        body_events.append("orig_body_leaf")
        return "orig"

    def body_parent(v: Annotated[str, Depends(body_leaf)]) -> str:
        return f"p:{v}"

    def body_ovr_sub() -> str:
        body_events.append("body_ovr_sub")
        return "sub"

    def body_ovr_leaf(s: Annotated[str, Depends(body_ovr_sub)]) -> str:
        return f"ovr:{s}"

    def body_validator_mutate(raw: Any) -> Any:
        app_body.dependency_overrides[body_leaf] = body_ovr_leaf
        return raw

    class MutatingPayload(BaseModel):
        count: Annotated[int, BeforeValidator(body_validator_mutate)]

    def failing_body_dep(payload: MutatingPayload) -> int:
        body_events.append("failing_body_dep_should_not_run")
        return payload.count

    def body_dummy() -> str:
        return "dummy"

    @app_body.post("/body-validator-mut")
    def ep_body_mut(
        p1: Annotated[str, Depends(body_parent)],
        p2: Annotated[str, Depends(body_parent)],
        _f: Annotated[int, Depends(failing_body_dep)],
        p3: Annotated[str, Depends(body_parent)],
        _d: Annotated[str, Depends(body_dummy)],
    ) -> dict[str, str]:
        return {"p1": p1, "p2": p2, "p3": p3}

    app_body.dependency_overrides[body_dummy] = lambda: "mock"
    try:
        r_body = TestClient(app_body).post(
            "/body-validator-mut", json={"count": "not-an-int"}
        )
        assert r_body.status_code == 422
        assert "body_ovr_sub" in body_events
        assert "failing_body_dep_should_not_run" not in body_events
    finally:
        app_body.dependency_overrides.clear()

    # 11e. Pre-populated external dependency_cache containing None value
    none_ext_calls = 0

    def ext_none_dep(
        n: Annotated[int, Query(gt=0)],
        response: Response,
        bg: BackgroundTasks,
    ) -> str | None:
        nonlocal none_ext_calls
        none_ext_calls += 1
        return f"live:{n}:{response}:{bg}"

    def ext_none_ep(
        val: Annotated[str | None, Depends(ext_none_dep)],
    ) -> dict[str, Any]:
        return {"val": val}

    ext_dep = get_dependant(path="/ext-none", call=ext_none_ep)
    ext_key = (ext_none_dep, (), "")

    async def _run_ext_none() -> None:
        async with (
            AsyncExitStack() as req_stack,
            AsyncExitStack() as fn_stack,
        ):
            req = _make_http_request(
                path="/ext-none",
                query_string=b"n=3",
                request_stack=req_stack,
                function_stack=fn_stack,
            )
            solved = await solve_dependencies(
                request=req,
                dependant=ext_dep,
                response=None,
                background_tasks=None,
                dependency_cache={ext_key: None},
                async_exit_stack=req_stack,
                embed_body_fields=False,
            )
            assert solved.errors == []
            assert solved.values == {"val": None}
            assert solved._response is not None
            assert solved.background_tasks is not None
            assert none_ext_calls == 0

    anyio.run(_run_ext_none, backend="asyncio")


# ---------------------------------------------------------------------------
# 12. SecurityScopes override get_dependant() must NOT bump _DEPENDANT_SCOPE_VERSION
# ---------------------------------------------------------------------------


def test_security_scopes_override_get_dependant_does_not_bump_scope_version_or_thrash_diamond(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def leaf() -> str:
        return "ok"

    top_sec = _build_diamond_chain(depth=10, leaf=leaf, async_nodes=True)

    @app.get("/sec-diamond")
    async def ep_sec_diamond(
        val: Annotated[Any, Security(top_sec, scopes=["read"])],
    ) -> dict[str, bool]:
        return {"ok": val is not None}

    def plain_leaf() -> str:
        return "orig"

    @app.get("/ovr-target")
    def ep_ovr_target(
        val: Annotated[str, Security(plain_leaf, scopes=["write"])],
    ) -> dict[str, str]:
        return {"val": val}

    def sec_override(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    client = TestClient(app)
    # Warm the Depth-10 Security diamond
    assert client.get("/sec-diamond").status_code == 200

    version_before = dep_models._DEPENDANT_SCOPE_VERSION
    # Constructing Dependant and running get_dependant (including SecurityScopes) must not bump version
    _ = Dependant(call=sec_override, security_scopes_param_name="scopes")
    _ = get_dependant(path="/ovr-target", call=sec_override)
    assert dep_models._DEPENDANT_SCOPE_VERSION == version_before

    # Runtime request with a SecurityScopes override must NOT bump _DEPENDANT_SCOPE_VERSION
    app.dependency_overrides[plain_leaf] = sec_override
    try:
        r_ovr = client.get("/ovr-target")
        assert r_ovr.status_code == 200
        assert r_ovr.json() == {"val": "write"}
        assert dep_models._DEPENDANT_SCOPE_VERSION == version_before
    finally:
        app.dependency_overrides.clear()

    # The already-warmed Depth-10 Security diamond must still hit _runtime_cache with 0 _uses_scopes calls!
    solve_calls = 0
    orig_solve = dep_utils._solve_dependant

    async def counted_solve(*args: Any, **kwargs: Any) -> Any:
        nonlocal solve_calls
        solve_calls += 1
        return await orig_solve(*args, **kwargs)

    uses_scopes_calls = 0
    orig_uses_scopes = dep_models._uses_scopes

    def counted_uses_scopes(*args: Any, **kwargs: Any) -> bool:
        nonlocal uses_scopes_calls
        uses_scopes_calls += 1
        return orig_uses_scopes(*args, **kwargs)

    monkeypatch.setattr(dep_utils, "_solve_dependant", counted_solve)
    monkeypatch.setattr(dep_models, "_uses_scopes", counted_uses_scopes)

    assert client.get("/sec-diamond").json() == {"ok": True}
    assert solve_calls <= 15
    assert uses_scopes_calls == 0

    # Standalone public add_non_field_param_to_dependency on an existing child MUST still invalidate cached parent
    child = Dependant(call=plain_leaf)
    parent = Dependant(
        call=plain_leaf,
        dependencies=[child],
        parent_oauth_scopes=["admin"],
    )
    rt_before = _get_dependant_runtime_cache(dependant=parent)
    assert rt_before.cache_key == (plain_leaf, (), "")
    dep_utils.add_non_field_param_to_dependency(
        param_name="scopes",
        type_annotation=SecurityScopes,
        dependant=child,
    )
    rt_after = _get_dependant_runtime_cache(dependant=parent)
    assert rt_after is not rt_before
    assert rt_after.cache_key == (plain_leaf, ("admin",), "")


# ---------------------------------------------------------------------------
# 13. Dependant.__deepcopy__ clears _runtime_cache, rebinds cm_factory, preserves memo
# ---------------------------------------------------------------------------


def test_dependant_deepcopy_clears_runtime_cache_rebinds_cm_factory_and_preserves_dag_memo() -> (
    None
):
    class StatefulGenCallable:
        def __init__(self, tag: str) -> None:
            self.tag = tag

        def __call__(self) -> Iterator[str]:
            yield self.tag

    orig_call = StatefulGenCallable("orig")
    dep = Dependant(call=orig_call, parent_oauth_scopes=["read"])
    rt_orig = _get_dependant_runtime_cache(dependant=dep)
    assert dep._runtime_cache is rt_orig

    version_before = dep_models._DEPENDANT_SCOPE_VERSION
    dc = copy.deepcopy(dep)
    assert dep_models._DEPENDANT_SCOPE_VERSION == version_before
    assert type(dc) is Dependant
    assert not hasattr(dc, "__dict__")
    assert dc._runtime_cache is None
    assert isinstance(dc.call, StatefulGenCallable)
    assert dc.call is not orig_call

    dc.call.tag = "mutated-copy"
    rt_dc = _get_dependant_runtime_cache(dependant=dc)
    assert rt_dc is not rt_orig
    assert rt_dc.cm_factory is not None
    with rt_dc.cm_factory() as yielded_val:
        assert yielded_val == "mutated-copy"

    # Shared DAG node identity preserved via memo, and child _runtime_cache also cleared
    def leaf_fn() -> str:
        return "leaf"

    shared_child = Dependant(call=leaf_fn)
    _ = _get_dependant_runtime_cache(dependant=shared_child)
    dag_parent = Dependant(call=leaf_fn, dependencies=[shared_child, shared_child])
    _ = _get_dependant_runtime_cache(dependant=dag_parent)
    dag_copy = copy.deepcopy(dag_parent)
    assert dag_copy._runtime_cache is None
    assert dag_copy.dependencies[0] is dag_copy.dependencies[1]
    assert dag_copy.dependencies[0] is not shared_child
    assert dag_copy.dependencies[0]._runtime_cache is None

    # Slotted subclass with private __slot and optional unassigned slot
    class SlottedSubDependant(Dependant):
        __slots__ = ("__secret", "optional_slot")

        def __init__(self, secret: list[str], **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.__secret = secret

        def get_secret(self) -> list[str]:
            return self.__secret

    sub_slot = SlottedSubDependant(secret=["s1"], call=leaf_fn)
    _ = _get_dependant_runtime_cache(dependant=sub_slot)
    sub_slot_dc = copy.deepcopy(sub_slot)
    assert isinstance(sub_slot_dc, SlottedSubDependant)
    assert not hasattr(sub_slot_dc, "__dict__")
    assert sub_slot_dc._runtime_cache is None
    assert sub_slot_dc.get_secret() == ["s1"]
    assert sub_slot_dc.get_secret() is not sub_slot.get_secret()
    assert not hasattr(sub_slot_dc, "optional_slot")

    # Dict subclass with self-referential cycle in __dict__
    class DictSubDependant(Dependant):
        def __init__(self, payload: dict[str, Any], **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.payload = payload
            self.self_ref: DictSubDependant = self

    sub_dict = DictSubDependant(payload={"k": [1, 2]}, call=leaf_fn)
    _ = _get_dependant_runtime_cache(dependant=sub_dict)
    sub_dict_dc = copy.deepcopy(sub_dict)
    assert isinstance(sub_dict_dc, DictSubDependant)
    assert sub_dict_dc._runtime_cache is None
    assert sub_dict_dc.payload == {"k": [1, 2]}
    assert sub_dict_dc.payload is not sub_dict.payload
    assert sub_dict_dc.self_ref is sub_dict_dc
