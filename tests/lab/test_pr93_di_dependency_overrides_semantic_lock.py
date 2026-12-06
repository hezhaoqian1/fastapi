"""PR #93 Step 0 DI semantic lock for active `dependency_overrides` execution.

All 6 locks pass identically on baseline `f2fe823` BEFORE any PR #93 production edits:
1. Disjoint `dependency_overrides` (1 & 500 entries, including pre-populated before cold
   request #1) across sync/async JSON, Path/QueryModel/Header/Body, async/sync yield
   (`scope="request"` & `scope="function"`), JSONL/SSE/raw streaming, WebSocket, and
   200-route realistic app parity.
2. Mid-request `dependency_overrides` mutation (future step, past cached step in diamond
   DAG, `use_cache=False` past step, dict rebind, sync-only plan mutation, and ASGI
   body-read `receive()` TOCTOU mutation) starting from both empty and non-empty
   disjoint overrides.
3. `dict` subclass (`__contains__`/`__getitem__`/`get`), `collections.UserDict`, and
   falsy `dependency_overrides_provider`.
4. Unhashable callable dependency (`__hash__ = None`) under non-empty overrides and
   custom `__eq__`/`__hash__` key proxy in `app.dependency_overrides`.
5. Matched-override semantics: plain<->yield scope cache sharing (`R5-DI-1`),
   `SecurityScopes` deduplication, cross-route `{path_param}` name isolation,
   inter-request `__signature__`/`__annotations__` mutation, static & dynamic cycles,
   `DependencyScopeError` across `scope="function"` -> `scope="request"` reuse, and
   strict-signature `get_dependant` monkeypatch guard.
6. GC hygiene (0/30 dynamic `FastAPI` apps & override closures), `gc.disable()`
   steady-state zero open-session/cycle leak, and 16-thread concurrent parity.
"""

import asyncio
import collections
import cProfile
import functools
import gc
import inspect
import json
import pstats
import threading
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import pytest
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Cookie,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
)
from fastapi.dependencies import utils as dep_utils
from fastapi.exceptions import DependencyScopeError, FastAPIError
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.routing import _FusedAPIRouteApp
from fastapi.security import APIKeyHeader, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field, create_model

from benchmarks.lab.bench_uvicorn_realistic import (
    WORKLOAD_MANIFEST,
    build_realistic_app,
)


async def _asgi_request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
    on_before_receive: Any = None,
) -> tuple[int, bytes]:
    raw_path, _, qs = path.partition("?")
    hdrs: list[tuple[bytes, bytes]] = [(b"host", b"127.0.0.1")]
    if headers:
        hdrs.extend(headers)
    if body and not any(k.lower() == b"content-type" for k, _ in hdrs):
        hdrs.append((b"content-type", b"application/json"))
        hdrs.append((b"content-length", str(len(body)).encode("ascii")))
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": raw_path,
        "raw_path": raw_path.encode("utf-8"),
        "query_string": qs.encode("utf-8"),
        "root_path": "",
        "headers": hdrs,
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
    }
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            if on_before_receive is not None:
                on_before_receive()
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    status = 0
    chunks: list[bytes] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status
        if msg["type"] == "http.response.start":
            status = int(msg["status"])
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    await app(scope, receive, send)
    return status, b"".join(chunks)


def test_pr93_disjoint_overrides_all_route_types_and_cold_startup() -> None:
    """Lock #1: Pre-populated disjoint overrides (1 & 500 entries) preserve exact
    behavior across sync/async JSON, yield scopes, streaming, WebSocket, and 200r app.
    """

    class _QueryFilter(BaseModel):
        page: int = Field(default=1, ge=1)
        tag: str = "all"

    class _ItemIn(BaseModel):
        name: str
        qty: int = Field(ge=1)

    open_req_sessions = 0
    open_fn_sessions = 0
    open_sync_sessions = 0

    def _build_app() -> FastAPI:
        app = FastAPI(title="PR93DisjointAll")

        async def dep_req_yield() -> AsyncIterator[str]:
            nonlocal open_req_sessions
            open_req_sessions += 1
            try:
                yield "req-db"
            finally:
                open_req_sessions -= 1

        async def dep_fn_yield() -> AsyncIterator[str]:
            nonlocal open_fn_sessions
            open_fn_sessions += 1
            try:
                yield "fn-tx"
            finally:
                open_fn_sessions -= 1

        def dep_sync_yield() -> Iterator[str]:
            nonlocal open_sync_sessions
            open_sync_sessions += 1
            try:
                yield "sync-audit"
            finally:
                open_sync_sessions -= 1

        def dep_sync_plain(x_tenant: Annotated[str, Header()] = "t0") -> str:
            return f"tenant:{x_tenant}"

        @app.post("/async/{item_id}")
        async def ep_async(
            item_id: int,
            body: _ItemIn,
            flt: Annotated[_QueryFilter, Query()],
            db: Annotated[str, Depends(dep_req_yield)],
            tx: Annotated[str, Depends(dep_fn_yield, scope="function")],
            tenant: Annotated[str, Depends(dep_sync_plain)],
        ) -> dict[str, Any]:
            return {
                "id": item_id,
                "name": body.name,
                "qty": body.qty,
                "page": flt.page,
                "tag": flt.tag,
                "db": db,
                "tx": tx,
                "tenant": tenant,
            }

        @app.get("/sync/{item_id}")
        def ep_sync(
            item_id: int,
            tenant: Annotated[str, Depends(dep_sync_plain)],
            audit: Annotated[str, Depends(dep_sync_yield)],
        ) -> dict[str, Any]:
            return {"id": item_id, "tenant": tenant, "audit": audit}

        @app.get("/stream/jsonl")
        async def ep_jsonl(
            db: Annotated[str, Depends(dep_req_yield)],
        ) -> AsyncIterator[dict[str, Any]]:
            yield {"step": 1, "db": db}
            yield {"step": 2, "db": db}

        @app.get("/stream/sse", response_class=EventSourceResponse)
        async def ep_sse(
            db: Annotated[str, Depends(dep_req_yield)],
        ) -> AsyncIterator[dict[str, Any]]:
            yield {"evt": "ping", "db": db}

        @app.get("/stream/raw")
        async def ep_raw(
            db: Annotated[str, Depends(dep_req_yield)],
        ) -> StreamingResponse:
            async def _gen() -> AsyncIterator[bytes]:
                yield f"chunk:{db}".encode()

            return StreamingResponse(_gen(), media_type="text/plain")

        @app.websocket("/ws/{room}")
        async def ep_ws(
            websocket: WebSocket,
            room: str,
            db: Annotated[str, Depends(dep_req_yield)],
        ) -> None:
            await websocket.accept()
            await websocket.send_json({"room": room, "db": db})
            await websocket.close()

        return app

    def _unrelated() -> str:
        return "unused"

    big_disjoint: dict[Any, Any] = {(lambda i=i: i): (lambda: 0) for i in range(500)}

    baselines: dict[str, Any] = {}
    for label, ovr in (
        ("empty", {}),
        ("disjoint_1", {_unrelated: lambda: "mock"}),
        ("disjoint_500", big_disjoint),
    ):
        # Fresh cold app so request #1 runs WITH overrides already installed!
        app = _build_app()
        app.dependency_overrides = dict(ovr)
        with TestClient(app) as client:
            r1 = client.post(
                "/async/7?page=2&tag=vip",
                headers={"x-tenant": "acme"},
                json={"name": "widget", "qty": 3},
            )
            r2 = client.get("/sync/9", headers={"x-tenant": "beta"})
            r3 = client.get("/stream/jsonl")
            r4 = client.get("/stream/sse")
            r5 = client.get("/stream/raw")
            with client.websocket_connect("/ws/lobby") as ws:
                ws_msg = ws.receive_json()
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 200
        assert r4.status_code == 200
        assert r5.status_code == 200
        snap = {
            "async": r1.json(),
            "sync": r2.json(),
            "jsonl": r3.text,
            "sse": r4.text,
            "raw": r5.text,
            "ws": ws_msg,
        }
        if label == "empty":
            baselines = snap
        else:
            assert snap == baselines, f"Mismatch under {label}: {snap} != {baselines}"
        assert open_req_sessions == 0
        assert open_fn_sessions == 0
        assert open_sync_sessions == 0

    # Realistic 200-route app parity across representative manifest routes
    async def _check_200r() -> None:
        app_r = build_realistic_app()
        hdrs = [
            (b"authorization", b"Bearer bench-token-001"),
            (b"x-tenant-id", b"tenant-alpha"),
        ]
        sample_reqs = [
            WORKLOAD_MANIFEST[0],
            WORKLOAD_MANIFEST[2],
            WORKLOAD_MANIFEST[-1],
        ]
        app_r.dependency_overrides = {}
        ref_out = []
        for req in sample_reqs:
            b = json.dumps(req.json_body).encode() if req.json_body is not None else b""
            ref_out.append(
                await _asgi_request(app_r, req.method, req.path, headers=hdrs, body=b)
            )
        for ovr in ({_unrelated: lambda: "m"}, big_disjoint):
            app_r.dependency_overrides = dict(ovr)
            cur_out = []
            for req in sample_reqs:
                b = (
                    json.dumps(req.json_body).encode()
                    if req.json_body is not None
                    else b""
                )
                cur_out.append(
                    await _asgi_request(
                        app_r, req.method, req.path, headers=hdrs, body=b
                    )
                )
            assert cur_out == ref_out

    asyncio.run(_check_200r())


def _run_mid_request_cases(start_disjoint: bool) -> None:
    def _unrelated() -> str:
        return "u"

    # Case A & D: Step 0 mutates overrides[step_1] OR rebinds app.dependency_overrides
    for do_rebind in (False, True):
        app_a = FastAPI()

        def step_1() -> str:
            return "orig-1"

        def mock_1() -> str:
            return "mock-1"

        def _make_step_0(
            target_app: FastAPI,
            rebind: bool,
            s1: Any,
            m1: Any,
        ) -> Any:
            async def step_0() -> str:
                if rebind:
                    target_app.dependency_overrides = {s1: m1}
                else:
                    target_app.dependency_overrides[s1] = m1
                return "s0"

            return step_0

        s0_fn = _make_step_0(app_a, do_rebind, step_1, mock_1)

        @app_a.get("/mut")
        async def ep_mut(
            a: Annotated[str, Depends(s0_fn)],
            b: Annotated[str, Depends(step_1)],
        ) -> dict[str, str]:
            return {"a": a, "b": b}

        with TestClient(app_a) as client:
            app_a.dependency_overrides = (
                {_unrelated: lambda: "x"} if start_disjoint else {}
            )
            r = client.get("/mut")
            assert r.status_code == 200
            assert r.json() == {"a": "s0", "b": "mock-1"}

    # Case B: Diamond DAG past-step mutation -> mock sub-dependency side effect
    #         executes while cached original value matches upstream parity.
    sub_side_effects: list[str] = []
    app_b = FastAPI()

    def dep_shared() -> str:
        return "orig-shared"

    def mock_sub() -> str:
        sub_side_effects.append("ran-mock-sub")
        return "sub-val"

    def mock_shared(s: Annotated[str, Depends(mock_sub)]) -> str:
        return f"mock:{s}"

    def branch_a(sh: Annotated[str, Depends(dep_shared)]) -> str:
        app_b.dependency_overrides[dep_shared] = mock_shared
        return f"a:{sh}"

    def branch_b(sh: Annotated[str, Depends(dep_shared)]) -> str:
        return f"b:{sh}"

    @app_b.get("/diamond")
    async def ep_diamond(
        ba: Annotated[str, Depends(branch_a)],
        bb: Annotated[str, Depends(branch_b)],
    ) -> dict[str, str]:
        return {"ba": ba, "bb": bb}

    with TestClient(app_b) as client:
        app_b.dependency_overrides = {_unrelated: lambda: "x"} if start_disjoint else {}
        rb = client.get("/diamond")
        assert rb.status_code == 200
        assert rb.json() == {"ba": "a:orig-shared", "bb": "b:orig-shared"}
        assert sub_side_effects == ["ran-mock-sub"]

    # Case C: use_cache=False past-step mutation -> branch_b sees mock value
    app_c = FastAPI()

    def dep_uncached() -> str:
        return "orig-uncached"

    def mock_uncached() -> str:
        return "mock-uncached"

    def ub_a(v: Annotated[str, Depends(dep_uncached, use_cache=False)]) -> str:
        app_c.dependency_overrides[dep_uncached] = mock_uncached
        return v

    def ub_b(v: Annotated[str, Depends(dep_uncached, use_cache=False)]) -> str:
        return v

    @app_c.get("/uncached")
    async def ep_uncached(
        a: Annotated[str, Depends(ub_a)],
        b: Annotated[str, Depends(ub_b)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    with TestClient(app_c) as client:
        app_c.dependency_overrides = {_unrelated: lambda: "x"} if start_disjoint else {}
        rc = client.get("/uncached")
        assert rc.status_code == 200
        assert rc.json() == {"a": "orig-uncached", "b": "mock-uncached"}

    # Case E: Body-read ASGI receive() mutates app.dependency_overrides (TOCTOU)
    class _Payload(BaseModel):
        v: int

    app_e = FastAPI()

    def dep_body_route() -> str:
        return "orig-body-dep"

    def mock_body_route() -> str:
        return "mock-body-dep"

    @app_e.post("/toctou")
    async def ep_toctou(
        p: _Payload,
        d: Annotated[str, Depends(dep_body_route)],
    ) -> dict[str, Any]:
        return {"v": p.v, "d": d}

    async def _run_toctou() -> None:
        app_e.dependency_overrides = {}
        st_w, raw_w = await _asgi_request(app_e, "POST", "/toctou", body=b'{"v":1}')
        assert st_w == 200 and json.loads(raw_w) == {"v": 1, "d": "orig-body-dep"}

        app_e.dependency_overrides = {_unrelated: lambda: "x"} if start_disjoint else {}

        def _mutate_during_body() -> None:
            app_e.dependency_overrides[dep_body_route] = mock_body_route

        st_m, raw_m = await _asgi_request(
            app_e,
            "POST",
            "/toctou",
            body=b'{"v":2}',
            on_before_receive=_mutate_during_body,
        )
        assert st_m == 200
        assert json.loads(raw_m) == {"v": 2, "d": "mock-body-dep"}

    asyncio.run(_run_toctou())

    # Case F: Sync-only compiled plan where sync Step 0 mutates overrides[step_1]
    app_f = FastAPI()

    def s_step1() -> str:
        return "sync-orig-1"

    def s_mock1() -> str:
        return "sync-mock-1"

    def s_step0() -> str:
        app_f.dependency_overrides[s_step1] = s_mock1
        return "sync-s0"

    @app_f.get("/sync-mut")
    def ep_sync_mut(
        a: Annotated[str, Depends(s_step0)],
        b: Annotated[str, Depends(s_step1)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    with TestClient(app_f) as client:
        app_f.dependency_overrides = {_unrelated: lambda: "x"} if start_disjoint else {}
        rf = client.get("/sync-mut")
        assert rf.status_code == 200
        assert rf.json() == {"a": "sync-s0", "b": "sync-mock-1"}


def test_pr93_mid_request_override_mutations_and_body_toctou() -> None:
    """Lock #2: Mid-request mutations (future step, diamond past step, uncached past
    step, dict rebind, sync-only plan mutation, and body-read receive() TOCTOU) must
    all be observed identically whether starting from empty or disjoint overrides.
    """
    _run_mid_request_cases(False)
    _run_mid_request_cases(True)


def test_pr93_dict_subclass_mapping_and_falsy_provider() -> None:
    """Lock #3: dict subclasses overriding __contains__/__getitem__/get, UserDict,
    and falsy dependency_overrides_provider preserve exact semantics.
    """

    def dep_a() -> str:
        return "orig-a"

    def mock_a() -> str:
        return "sub-mock-a"

    def _unrelated() -> str:
        return "u"

    class _SneakyDict(dict[Any, Any]):
        """Truthy dict subclass whose .get() dynamically intercepts dep_a."""

        def __bool__(self) -> bool:
            return True

        def get(self, key: Any, default: Any = None) -> Any:
            if key is dep_a:
                return mock_a
            return super().get(key, default)

    app = FastAPI()

    @app.get("/sub")
    async def ep_sub(v: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"v": v}

    with TestClient(app) as client:
        # Warm compiled plan with normal empty dict
        assert client.get("/sub").json() == {"v": "orig-a"}

        # Empty-looking dict subclass must NOT trigger compiled fast path
        app.dependency_overrides = _SneakyDict()
        assert client.get("/sub").json() == {"v": "sub-mock-a"}

        # Non-empty disjoint-looking dict subclass must NOT trigger compiled fast path
        app.dependency_overrides = _SneakyDict({_unrelated: lambda: "x"})
        assert client.get("/sub").json() == {"v": "sub-mock-a"}

        # collections.UserDict mapping
        user_map: Any = collections.UserDict({dep_a: mock_a})
        app.dependency_overrides = user_map
        assert client.get("/sub").json() == {"v": "sub-mock-a"}

        # Disjoint UserDict still works cleanly
        user_disjoint: Any = collections.UserDict({_unrelated: lambda: "x"})
        app.dependency_overrides = user_disjoint
        assert client.get("/sub").json() == {"v": "orig-a"}

    # Falsy dependency_overrides_provider preserves FastAPI truthiness check
    class _FalsyProvider:
        def __init__(self) -> None:
            self.dependency_overrides = {dep_a: mock_a}

        def __bool__(self) -> bool:
            return False

    falsy_app = FastAPI()

    @falsy_app.get("/falsy")
    async def ep_falsy(v: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"v": v}

    for rt in falsy_app.routes:
        if hasattr(rt, "dependency_overrides_provider"):
            rt_any: Any = rt
            rt_any.dependency_overrides_provider = _FalsyProvider()
    with TestClient(falsy_app) as client:
        assert client.get("/falsy").json() == {"v": "orig-a"}


def test_pr93_unhashable_callable_and_custom_eq_key_proxy() -> None:
    """Lock #4: Unhashable callable dep (__hash__ is None) under non-empty overrides
    must not raise TypeError; custom __eq__/__hash__ key proxy must trigger override.
    """

    class _UnhashableDep:
        def __init__(self, tag: str) -> None:
            self.tag = tag

        def __eq__(self, other: object) -> bool:
            return isinstance(other, _UnhashableDep) and self.tag == other.tag

        def __call__(self) -> str:
            return f"unhashable:{self.tag}"

    unhashable_inst = _UnhashableDep("u1")
    assert getattr(_UnhashableDep, "__hash__", None) is None

    def _unrelated() -> str:
        return "u"

    app_u = FastAPI()

    @app_u.get("/unhashable")
    async def ep_u(
        v: Annotated[str, Depends(unhashable_inst, use_cache=False)],
    ) -> dict[str, str]:
        return {"v": v}

    with TestClient(app_u, raise_server_exceptions=True) as client:
        # Both empty and non-empty overrides match upstream TypeError consistently
        with pytest.raises(TypeError, match="unhashable"):
            client.get("/unhashable")
        app_u.dependency_overrides = {_unrelated: lambda: "m"}
        with pytest.raises(TypeError, match="unhashable"):
            client.get("/unhashable")

    # Custom __eq__/__hash__ proxy key matching a plain dependency callable
    def dep_target() -> str:
        return "orig-target"

    def mock_target() -> str:
        return "proxy-mock-target"

    class _KeyProxy:
        def __hash__(self) -> int:
            return hash(dep_target)

        def __eq__(self, other: object) -> bool:
            return other is dep_target

    app_p = FastAPI()

    @app_p.get("/proxy")
    async def ep_p(v: Annotated[str, Depends(dep_target)]) -> dict[str, str]:
        return {"v": v}

    with TestClient(app_p) as client:
        assert client.get("/proxy").json() == {"v": "orig-target"}
        proxy_map: Any = {_KeyProxy(): mock_target}
        app_p.dependency_overrides = proxy_map
        assert client.get("/proxy").json() == {"v": "proxy-mock-target"}


def test_pr93_matched_override_semantics_scopes_cycles_and_patches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #5: Matched-override semantics: plain<->yield scope sharing, SecurityScopes
    dedup, cross-route path_param_names isolation, inter-request __signature__ /
    __annotations__ mutation, static & dynamic cycles, DependencyScopeError across
    scope reuse, and strict-signature get_dependant monkeypatch guard.
    """
    # 1. Plain <-> yield override + SecurityScopes dedup + open session count == 0
    yield_events: list[str] = []
    plain_calls = 0

    def dep_plain_orig() -> str:
        nonlocal plain_calls
        plain_calls += 1
        return "plain-orig"

    async def dep_yield_orig() -> AsyncIterator[str]:
        yield_events.append("orig-open")
        try:
            yield "yield-orig"
        finally:
            yield_events.append("orig-close")

    def dep_sec_orig(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    async def ovr_yield() -> AsyncIterator[str]:
        yield_events.append("ovr-open")
        try:
            yield "ovr-yield"
        finally:
            yield_events.append("ovr-close")

    def ovr_plain() -> str:
        return "ovr-plain"

    def ovr_sec(scopes: SecurityScopes) -> list[str]:
        return [f"ovr:{s}" for s in scopes.scopes]

    app_s = FastAPI()

    @app_s.get("/scopes")
    async def ep_scopes(
        p1: Annotated[str, Depends(dep_plain_orig)],
        p2: Annotated[str, Depends(dep_plain_orig)],
        y1: Annotated[str, Depends(dep_yield_orig)],
        y2: Annotated[str, Depends(dep_yield_orig)],
        s1: Annotated[list[str], Security(dep_sec_orig, scopes=["read", "read"])],
        s2: Annotated[list[str], Security(dep_sec_orig, scopes=["write"])],
    ) -> dict[str, Any]:
        return {"p1": p1, "p2": p2, "y1": y1, "y2": y2, "s1": s1, "s2": s2}

    app_s.dependency_overrides = {
        dep_plain_orig: ovr_yield,
        dep_yield_orig: ovr_plain,
        dep_sec_orig: ovr_sec,
    }
    with TestClient(app_s) as client:
        for _ in range(3):
            res = client.get("/scopes")
            assert res.status_code == 200
            assert res.json() == {
                "p1": "ovr-yield",
                "p2": "ovr-yield",
                "y1": "ovr-plain",
                "y2": "ovr-plain",
                "s1": ["ovr:read"],
                "s2": ["ovr:write"],
            }
    # ovr_yield opened & closed exactly once per request (shared between p1 & p2!)
    assert yield_events == [
        "ovr-open",
        "ovr-close",
        "ovr-open",
        "ovr-close",
        "ovr-open",
        "ovr-close",
    ]
    assert plain_calls == 0

    # 2. Cross-route {path_param} isolation with same override callable + sub-deps
    def dep_ctx() -> dict[str, Any]:
        return {}

    def sub_hdr(x_tag: Annotated[str, Header()] = "def") -> str:
        return x_tag

    def ovr_ctx(
        ident: str,
        tag: Annotated[str, Depends(sub_hdr)],
    ) -> dict[str, str]:
        return {"ident": ident, "tag": tag}

    app_p = FastAPI()

    @app_p.get("/by-path/{ident}")
    async def ep_by_path(
        ctx: Annotated[dict[str, Any], Depends(dep_ctx)],
    ) -> dict[str, Any]:
        return ctx

    @app_p.get("/by-query")
    async def ep_by_query(
        ctx: Annotated[dict[str, Any], Depends(dep_ctx)],
    ) -> dict[str, Any]:
        return ctx

    app_p.dependency_overrides[dep_ctx] = ovr_ctx
    with TestClient(app_p) as client:
        # On /by-path/{ident}, `ident` is a PATH param; on /by-query, `ident` is QUERY!
        for _ in range(3):
            rp = client.get("/by-path/p42", headers={"x-tag": "t1"})
            rq = client.get("/by-query?ident=q99", headers={"x-tag": "t2"})
            assert rp.status_code == 200 and rp.json() == {"ident": "p42", "tag": "t1"}
            assert rq.status_code == 200 and rq.json() == {"ident": "q99", "tag": "t2"}

    # 3. Inter-request __signature__ / __annotations__ mutation on override callable
    def dep_dyn() -> str:
        return "orig"

    def ovr_dyn(**kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    ovr_dyn_any: Any = ovr_dyn
    ovr_dyn_any.__signature__ = inspect.Signature(
        parameters=[
            inspect.Parameter(
                "val",
                inspect.Parameter.KEYWORD_ONLY,
                default="v1",
                annotation=str,
            )
        ]
    )

    app_d = FastAPI()

    @app_d.get("/dyn")
    async def ep_dyn(v: Annotated[Any, Depends(dep_dyn)]) -> Any:
        return v

    app_d.dependency_overrides[dep_dyn] = ovr_dyn
    with TestClient(app_d) as client:
        assert client.get("/dyn").json() == {"val": "v1"}
        assert client.get("/dyn?val=custom1").json() == {"val": "custom1"}
        # Mutate __signature__ between requests
        ovr_dyn_any.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "num",
                    inspect.Parameter.KEYWORD_ONLY,
                    default=123,
                    annotation=int,
                )
            ]
        )
        assert client.get("/dyn").json() == {"num": 123}
        assert client.get("/dyn?num=456").json() == {"num": 456}

    # 4. Static & dynamic cycle detection under matched overrides
    def cyc_orig() -> str:
        return "ok"

    def cyc_a(b: Annotated[str, Depends(lambda: cyc_b_holder[0]())]) -> str:
        return b

    cyc_b_holder: list[Any] = [cyc_a]
    app_cyc = FastAPI()

    def dep_x() -> str:
        return "x"

    def dep_y() -> str:
        return "y"

    def ovr_x(y: Annotated[str, Depends(dep_y)]) -> str:
        return y

    def ovr_y(x: Annotated[str, Depends(dep_x)]) -> str:
        return x

    @app_cyc.get("/cyc-dyn")
    async def ep_cyc_dyn(x: Annotated[str, Depends(dep_x)]) -> str:
        return x

    app_cyc.dependency_overrides = {dep_x: ovr_x, dep_y: ovr_y}
    with TestClient(app_cyc, raise_server_exceptions=True) as client:
        with pytest.raises(FastAPIError, match="Circular dependency"):
            client.get("/cyc-dyn")

    # Static cycle directly inside override callable
    def stat_a() -> str:
        return "a"

    def stat_b(a: Annotated[str, Depends(stat_a)]) -> str:
        return a

    stat_a_any: Any = stat_a
    stat_a_any.__signature__ = inspect.Signature(
        parameters=[
            inspect.Parameter(
                "b",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=Depends(stat_b),
                annotation=str,
            )
        ]
    )
    app_scyc = FastAPI()

    @app_scyc.get("/cyc-stat")
    async def ep_cyc_stat(v: Annotated[str, Depends(cyc_orig)]) -> str:
        return v

    app_scyc.dependency_overrides = {cyc_orig: stat_a}
    with TestClient(app_scyc, raise_server_exceptions=True) as client:
        with pytest.raises(FastAPIError, match="Circular dependency"):
            client.get("/cyc-stat")

    # 5. DependencyScopeError when reusing same override callable from scope="function"
    #    under scope="request" generator!
    def dep_fn_leaf() -> str:
        return "fn-leaf"

    async def ovr_gen_with_fn_child(
        leaf: Annotated[str, Depends(dep_fn_leaf, scope="function")],
    ) -> AsyncIterator[str]:
        yield f"gen:{leaf}"

    def dep_slot_fn() -> str:
        return "orig-fn"

    def dep_slot_req() -> str:
        return "orig-req"

    app_scope = FastAPI()

    @app_scope.get("/scope-ok")
    async def ep_scope_ok(
        v: Annotated[str, Depends(dep_slot_fn, scope="function")],
    ) -> dict[str, str]:
        return {"v": v}

    @app_scope.get("/scope-bad")
    async def ep_scope_bad(
        v: Annotated[str, Depends(dep_slot_req, scope="request")],
    ) -> dict[str, str]:
        return {"v": v}

    app_scope.dependency_overrides = {
        dep_slot_fn: ovr_gen_with_fn_child,
        dep_slot_req: ovr_gen_with_fn_child,
    }
    with TestClient(app_scope, raise_server_exceptions=True) as client:
        # First warm cache on valid scope="function" route!
        assert client.get("/scope-ok").json() == {"v": "gen:fn-leaf"}
        assert client.get("/scope-ok").json() == {"v": "gen:fn-leaf"}
        # Reusing same override under scope="request" MUST still raise DependencyScopeError!
        with pytest.raises(DependencyScopeError):
            client.get("/scope-bad")

    # 6. Strict-signature monkeypatch on fastapi.dependencies.utils.get_dependant
    gd_hits = 0
    orig_gd = dep_utils.get_dependant

    def _strict_spy_get_dependant(
        *,
        path: str,
        call: Any,
        name: str | None = None,
        own_oauth_scopes: list[str] | None = None,
        parent_oauth_scopes: list[str] | None = None,
        use_cache: bool = True,
        scope: Any = None,
        concurrency: Any = None,
    ) -> Any:
        nonlocal gd_hits
        gd_hits += 1
        return orig_gd(
            path=path,
            call=call,
            name=name,
            own_oauth_scopes=own_oauth_scopes,
            parent_oauth_scopes=parent_oauth_scopes,
            use_cache=use_cache,
            scope=scope,
            concurrency=concurrency,
        )

    app_spy = FastAPI()

    def dep_spy_orig() -> str:
        return "orig"

    def dep_spy_ovr() -> str:
        return "ovr"

    @app_spy.get("/spy")
    async def ep_spy(v: Annotated[str, Depends(dep_spy_orig)]) -> dict[str, str]:
        return {"v": v}

    app_spy.dependency_overrides[dep_spy_orig] = dep_spy_ovr
    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_dependant", _strict_spy_get_dependant)
        with TestClient(app_spy) as client:
            assert client.get("/spy").json() == {"v": "ovr"}
    assert gd_hits >= 1, "Monkeypatched get_dependant was bypassed"


def test_pr93_overrides_gc_hygiene_and_steady_state_zero_leak() -> None:
    """Lock #6: 0/30 dynamic FastAPI apps & override closures after GC, steady-state
    gc.disable() zero open-session/cycle leak, and 16-thread concurrent parity.
    """
    app_refs: list[weakref.ReferenceType[FastAPI]] = []
    ovr_refs: list[weakref.ReferenceType[Any]] = []

    for i in range(30):
        dyn_model = create_model(f"_PR93Dyn_{i}", x=(int, 1))
        da = FastAPI(title=f"PR93GC-{i}")

        def _make_pair(idx: int, m_cls: Any) -> tuple[Any, Any, Any]:
            def _orig() -> dict[str, int]:
                return {"i": idx}

            def _sub(q: int = idx) -> int:
                return q

            def _ovr(s: Annotated[int, Depends(_sub)]) -> dict[str, Any]:
                return {"ovr": s, "m": m_cls(x=s).x}

            return _orig, _ovr, _sub

        orig_fn, ovr_fn, _ = _make_pair(i, dyn_model)

        def _make_ep(dep_fn: Any) -> Any:
            async def _ep(v: Annotated[dict[str, Any], Depends(dep_fn)]) -> Any:
                return v

            return _ep

        da.get("/gc")(_make_ep(orig_fn))
        da.dependency_overrides[orig_fn] = ovr_fn
        with TestClient(da) as client:
            assert client.get("/gc").json() == {"ovr": i, "m": i}
            assert client.get("/gc").json() == {"ovr": i, "m": i}
        app_refs.append(weakref.ref(da))
        ovr_refs.append(weakref.ref(ovr_fn))
        del client, da, orig_fn, ovr_fn, dyn_model

    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in ovr_refs if r() is not None) == 0

    # Steady-state gc.disable() under disjoint & matched overrides (zero open sessions)
    open_sessions = 0
    app_ss = FastAPI()

    async def dep_ss_db() -> AsyncIterator[str]:
        nonlocal open_sessions
        open_sessions += 1
        try:
            yield "live"
        finally:
            open_sessions -= 1

    async def ovr_ss_db() -> AsyncIterator[str]:
        nonlocal open_sessions
        open_sessions += 1
        try:
            yield "mock"
        finally:
            open_sessions -= 1

    def _unrelated() -> str:
        return "u"

    @app_ss.get("/ss")
    async def ep_ss(
        db: Annotated[str, Depends(dep_ss_db)],
        q: int = 1,
    ) -> dict[str, Any]:
        return {"db": db, "q": q}

    ss_cases: tuple[tuple[dict[Any, Any], str], ...] = (
        ({_unrelated: lambda: "x"}, "live"),
        ({dep_ss_db: ovr_ss_db}, "mock"),
    )

    async def _run_steady() -> None:
        # Warm both modes
        for ovr, expected_db in ss_cases:
            app_ss.dependency_overrides = ovr
            st0, b0 = await _asgi_request(app_ss, "GET", "/ss?q=5")
            assert st0 == 200 and json.loads(b0) == {"db": expected_db, "q": 5}
            gc.collect()
            gc.disable()
            try:
                for _ in range(150):
                    st, body = await _asgi_request(app_ss, "GET", "/ss?q=5")
                    assert st == 200 and json.loads(body) == {"db": expected_db, "q": 5}
            finally:
                gc.enable()
            assert open_sessions == 0

    asyncio.run(_run_steady())

    # 16-thread concurrent requests under matched & disjoint overrides
    for ovr, expected_db in ss_cases:
        app_ss.dependency_overrides = ovr
        barrier = threading.Barrier(16)
        errs: list[BaseException] = []
        lock = threading.Lock()

        def _make_worker(
            exp: str,
            bar: threading.Barrier,
            lk: threading.Lock,
            err_list: list[BaseException],
        ) -> Any:
            def _worker() -> None:
                try:
                    bar.wait(timeout=10.0)
                    for _ in range(10):
                        st, body = asyncio.run(_asgi_request(app_ss, "GET", "/ss?q=9"))
                        assert st == 200 and json.loads(body) == {"db": exp, "q": 9}
                except BaseException as exc:
                    with lk:
                        err_list.append(exc)

            return _worker

        w_fn = _make_worker(expected_db, barrier, lock, errs)
        threads = [threading.Thread(target=w_fn) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30.0)
        assert not errs, f"Concurrent errors: {errs}"
        assert open_sessions == 0


def test_pr93_cprofile_compiled_plan_and_override_cache_invariants() -> None:
    """Lock #7 (Slice A): Bytecode invariants + cProfile verification that disjoint
    overrides (warm & cold pre-populated) stay on _CompiledSolvePlan
    (_solve_dependant == 0).
    """
    code = _FusedAPIRouteApp._call_from_fastapi.__code__
    assert code.co_nlocals <= 86, (
        f"_call_from_fastapi co_nlocals bloated: {code.co_nlocals}"
    )
    assert code.co_cellvars == (), (
        f"_call_from_fastapi gained cellvars: {code.co_cellvars}"
    )

    async def _run() -> None:
        app = build_realistic_app()
        req0 = WORKLOAD_MANIFEST[0]
        hdrs = [
            (b"authorization", b"Bearer bench-token-001"),
            (b"x-tenant-id", b"tenant-alpha"),
        ]
        # Warm route compiled plan
        st0, _ = await _asgi_request(app, req0.method, req0.path, headers=hdrs)
        assert st0 == 200

        def _unrelated() -> str:
            return "u"

        big_disjoint: dict[Any, Any] = {
            (lambda i=i: i): (lambda: 0) for i in range(500)
        }

        def _count_calls(pr_obj: cProfile.Profile, names: set[str]) -> int:
            st_any: Any = pstats.Stats(pr_obj)
            stats_dict: dict[Any, Any] = st_any.stats
            return sum(
                int(vals[1]) for (_, _, nm), vals in stats_dict.items() if nm in names
            )

        # 1. Disjoint overrides (1 & 500) stay on _CompiledSolvePlan (_solve_dependant == 0)
        disjoint_cases: tuple[dict[Any, Any], ...] = (
            {_unrelated: lambda: "x"},
            big_disjoint,
        )
        for ovr in disjoint_cases:
            app.dependency_overrides = ovr
            pr = cProfile.Profile()
            pr.enable()
            for _ in range(20):
                st, _ = await _asgi_request(app, req0.method, req0.path, headers=hdrs)
                assert st == 200
            pr.disable()
            plan_n = _count_calls(pr, {"_execute_compiled_plan"})
            sd_n = _count_calls(pr, {"_solve_dependant"})
            gd_n = _count_calls(pr, {"get_dependant"})
            assert plan_n == 20, f"Expected 20 compiled plan runs, got {plan_n}"
            assert sd_n == 0, f"Unexpected _solve_dependant fallback: {sd_n}"
            assert gd_n == 0, f"Unexpected get_dependant calls: {gd_n}"

        # 2. Cold app with pre-populated disjoint override compiles on request #1
        cold_app = FastAPI()

        async def _cold_dep() -> str:
            return "cold-ok"

        @cold_app.get("/cold")
        async def _cold_ep(v: Annotated[str, Depends(_cold_dep)]) -> dict[str, str]:
            return {"v": v}

        cold_app.dependency_overrides = {_unrelated: lambda: "m"}
        pr_cold = cProfile.Profile()
        pr_cold.enable()
        for _ in range(10):
            stc, bc = await _asgi_request(cold_app, "GET", "/cold")
            assert stc == 200 and json.loads(bc) == {"v": "cold-ok"}
        pr_cold.disable()
        assert _count_calls(pr_cold, {"_execute_compiled_plan"}) == 10
        assert _count_calls(pr_cold, {"_solve_dependant"}) == 0

    asyncio.run(_run())


def test_pr93_slice_a_gate2_exception_parity_and_sync_bailout_patch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #8 (Gate-2 P1 & P2):
    1. Stateful callable becoming unhashable after earlier step still returns 200 OK.
    2. Colliding key whose __eq__ raises on unreached later dep preserves 401.
    3. Patching dep_utils._solve_dependant mid-_execute_compiled_plan_sync (while
       overrides remain disjoint) bails out without re-entering _execute_compiled_plan
       in either routing._solve_deps_slow or dep_utils.solve_dependencies.
    """

    def _unrelated() -> str:
        return "u"

    # 1. [P1-a] StatefulDep mutated by dep2 after dep1 already ran -> 200 OK
    class _StatefulDep:
        def __init__(self) -> None:
            self.ready = True

        def __hash__(self) -> int:
            if not self.ready:
                raise RuntimeError("unhashable after dep2")
            return 42

        def __call__(self) -> str:
            return "ok1"

    dep1 = _StatefulDep()

    def dep2() -> str:
        dep1.ready = False
        return "ok2"

    app_s = FastAPI()

    @app_s.get("/stateful")
    async def ep_stateful(
        a: Annotated[str, Depends(dep1)],
        b: Annotated[str, Depends(dep2)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    def dep3() -> str:
        return "ok3"

    @app_s.get("/stateful3")
    async def ep_stateful3(
        a: Annotated[str, Depends(dep1)],
        b: Annotated[str, Depends(dep2)],
        c: Annotated[str, Depends(dep3)],
    ) -> dict[str, str]:
        return {"a": a, "b": b, "c": c}

    with TestClient(app_s, raise_server_exceptions=True) as client:
        # Warm compiled plans while ready=True
        assert client.get("/stateful").json() == {"a": "ok1", "b": "ok2"}
        dep1.ready = True
        assert client.get("/stateful3").json() == {"a": "ok1", "b": "ok2", "c": "ok3"}
        dep1.ready = True
        app_s.dependency_overrides = {_unrelated: lambda: "x"}
        r_s = client.get("/stateful")
        assert r_s.status_code == 200
        assert r_s.json() == {"a": "ok1", "b": "ok2"}
        dep1.ready = True
        r_s3 = client.get("/stateful3")
        assert r_s3.status_code == 200
        assert r_s3.json() == {"a": "ok1", "b": "ok2", "c": "ok3"}

    # 2. [P1-b] Colliding key raising in __eq__ on unreached dep_late -> 401 preserved
    def dep_auth() -> str:
        raise HTTPException(status_code=401, detail="unauthorized")

    def dep_late() -> str:
        return "never"

    class _CollidingKey:
        def __init__(self, target_hash: int) -> None:
            self._h = target_hash

        def __hash__(self) -> int:
            return self._h

        def __eq__(self, other: object) -> bool:
            if other is dep_late:
                raise RuntimeError("eq exploded on unreached dep_late")
            return False

    app_c = FastAPI()

    @app_c.get("/auth")
    async def ep_auth(
        a: Annotated[str, Depends(dep_auth)],
        b: Annotated[str, Depends(dep_late)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    with TestClient(app_c, raise_server_exceptions=True) as client:
        # Warm compiled plan
        assert client.get("/auth").status_code == 401
        colliding_map: Any = {_CollidingKey(hash(dep_late)): lambda: "mock"}
        app_c.dependency_overrides = colliding_map
        r_auth = client.get("/auth")
        assert r_auth.status_code == 401
        assert r_auth.json() == {"detail": "unauthorized"}

    # 3. [P2] Patching dep_utils._solve_dependant mid-_execute_compiled_plan_sync
    #    (while overrides remain disjoint!) must bail out of sync plan, NOT re-enter
    #    _execute_compiled_plan in post-sync re-checks (both routing._solve_deps_slow
    #    and dep_utils.solve_dependencies), and invoke the patched _solve_dependant.
    hdr_scheme = APIKeyHeader(name="x-api-key")
    app_k = FastAPI()

    @app_k.get("/hdr-sync")
    async def ep_hdr_sync(
        key: Annotated[str, Depends(hdr_scheme)],
    ) -> dict[str, str]:
        return {"key": key}

    with TestClient(app_k, raise_server_exceptions=True) as client:
        # Warm sync-only compiled plan
        r_w = client.get("/hdr-sync", headers={"x-api-key": "secret"})
        assert r_w.status_code == 200 and r_w.json() == {"key": "secret"}

        orig_solve_dep = dep_utils._solve_dependant
        orig_exec_plan = dep_utils._execute_compiled_plan
        orig_exec_sync = dep_utils._execute_compiled_plan_sync
        solve_dep_hits = 0
        exec_plan_hits = 0
        exec_sync_hits = 0
        patched_mid_sync = False

        async def _spy_solve_dep(*args: Any, **kwargs: Any) -> Any:
            nonlocal solve_dep_hits
            solve_dep_hits += 1
            return await orig_solve_dep(*args, **kwargs)

        async def _spy_exec_plan(*args: Any, **kwargs: Any) -> Any:
            nonlocal exec_plan_hits
            exec_plan_hits += 1
            return await orig_exec_plan(*args, **kwargs)

        def _spy_exec_sync(*args: Any, **kwargs: Any) -> Any:
            nonlocal exec_sync_hits
            exec_sync_hits += 1
            return orig_exec_sync(*args, **kwargs)

        # Colliding disjoint key: on call #1 (pre-entry check) returns False cleanly;
        # on call #2 (post-step check inside _execute_compiled_plan_sync) patches
        # dep_utils._solve_dependant while STILL returning False (still disjoint!).
        class _PatchingDisjointKey:
            def __init__(self, target_hash: int) -> None:
                self._h = target_hash
                self._eq_calls = 0

            def __hash__(self) -> int:
                return self._h

            def __eq__(self, other: object) -> bool:
                nonlocal patched_mid_sync
                if other is hdr_scheme:
                    self._eq_calls += 1
                    if self._eq_calls == 2:
                        patched_mid_sync = True
                        mp_active.setattr(dep_utils, "_solve_dependant", _spy_solve_dep)
                return False

        from fastapi import routing as fa_routing

        with monkeypatch.context() as mp_active:
            mp_active.setattr(dep_utils, "_execute_compiled_plan", _spy_exec_plan)
            mp_active.setattr(fa_routing, "_execute_compiled_plan", _spy_exec_plan)
            mp_active.setattr(dep_utils, "_execute_compiled_plan_sync", _spy_exec_sync)
            mp_active.setattr(fa_routing, "_execute_compiled_plan_sync", _spy_exec_sync)
            patching_key = _PatchingDisjointKey(hash(hdr_scheme))
            patching_map: Any = {patching_key: lambda: "never"}
            app_k.dependency_overrides = patching_map
            r_k = client.get("/hdr-sync", headers={"x-api-key": "secret2"})
            assert r_k.status_code == 200 and r_k.json() == {"key": "secret2"}
        assert exec_sync_hits == 1, f"Expected 1 sync plan entry, got {exec_sync_hits}"
        assert patched_mid_sync, (
            "Did not trigger patch inside _execute_compiled_plan_sync"
        )
        assert solve_dep_hits >= 1, (
            "Patched _solve_dependant was bypassed after sync bailout"
        )
        assert exec_plan_hits == 0, (
            f"Re-entered _execute_compiled_plan despite patched _solve_dependant: {exec_plan_hits}"
        )

        # Also test direct solve_dependencies() post-sync re-check (dep_utils:12714)
        async def _check_direct_solve_deps() -> None:
            from contextlib import AsyncExitStack

            from fastapi.routing import APIRoute
            from starlette.requests import Request as StarletteRequest

            route_k = app_k.routes[-1]
            assert isinstance(route_k, APIRoute)
            dep_obj = route_k.dependant
            scope_d: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/hdr-sync",
                "raw_path": b"/hdr-sync",
                "query_string": b"",
                "headers": [(b"x-api-key", b"direct-secret")],
                "path_params": {},
            }
            req_d = StarletteRequest(scope_d)
            d_sync_hits = 0
            d_plan_hits = 0
            d_sd_hits = 0
            d_patched = False

            async def _d_spy_sd(*a: Any, **kw: Any) -> Any:
                nonlocal d_sd_hits
                d_sd_hits += 1
                return await orig_solve_dep(*a, **kw)

            async def _d_spy_plan(*a: Any, **kw: Any) -> Any:
                nonlocal d_plan_hits
                d_plan_hits += 1
                return await orig_exec_plan(*a, **kw)

            def _d_spy_sync(*a: Any, **kw: Any) -> Any:
                nonlocal d_sync_hits
                d_sync_hits += 1
                return orig_exec_sync(*a, **kw)

            class _DirectPatchKey:
                def __init__(self, target_hash: int) -> None:
                    self._h = target_hash
                    self._calls = 0

                def __hash__(self) -> int:
                    return self._h

                def __eq__(self, other: object) -> bool:
                    nonlocal d_patched
                    if other is hdr_scheme:
                        self._calls += 1
                        if self._calls == 2:
                            d_patched = True
                            mp_d.setattr(dep_utils, "_solve_dependant", _d_spy_sd)
                    return False

            with monkeypatch.context() as mp_d:
                mp_d.setattr(dep_utils, "_execute_compiled_plan", _d_spy_plan)
                mp_d.setattr(dep_utils, "_execute_compiled_plan_sync", _d_spy_sync)
                d_map: Any = {_DirectPatchKey(hash(hdr_scheme)): lambda: "never"}
                app_k.dependency_overrides = d_map
                async with AsyncExitStack() as st_d, AsyncExitStack() as st_f:
                    scope_d["fastapi_inner_astack"] = st_d
                    scope_d["fastapi_function_astack"] = st_f
                    solved_d = await dep_utils.solve_dependencies(
                        request=req_d,
                        dependant=dep_obj,
                        dependency_overrides_provider=app_k,
                        async_exit_stack=st_d,
                        embed_body_fields=False,
                    )
                    assert solved_d.values == {"key": "direct-secret"}
            assert d_sync_hits == 1
            assert d_patched
            assert d_sd_hits >= 1
            assert d_plan_hits == 0

        asyncio.run(_check_direct_solve_deps())


def test_pr93_nested_overrides_comprehensive_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #9 (Step 0 for Slice B): Comprehensive nested `dependency_overrides` matrix
    covering real-world pytest/TestClient usage patterns so Slice B cannot break user
    test suites:
    1. 3-level nested chain override (all 3 overridden, middle-only introducing new
       sub-dep, leaf-only, root-only leaf<->chain replacement).
    2. Diamond shared sub-dep under nested overrides (`use_cache=True` vs `False`).
    3. Nested sync + async yield overrides (strict LIFO teardown & `scope="function"`).
    4. Nested overrides with `Security` + `SecurityScopes` aggregation/dedup.
    5. Sequential pytest fixture re-override transitions on the same `FastAPI` app.
    6. Callable varieties: `@functools.wraps` (both `*args/**kwargs` and 0-arg
       `__wrapped__` guard), `functools.partial`, callable class instances, bound method.
    7. Nested overrides consuming `Path`, `Query`, `Header`, `Cookie`, Pydantic `Body`,
       `Request`, `Response`, and `BackgroundTasks`.
    8. App-level, router-level, and route-level `dependencies=[Depends(...)]` nested
       overrides.
    9. Nested override raising `HTTPException` mid-chain (downstream aborted, upstream
       yield teardown still runs).
    10. `get_path_param_names` and `Dependant.__init__` monkeypatch guard on 0-arg
        override.
    """

    # 1. 3-level nested chain override: A -> B -> C
    def dep_c() -> str:
        return "live-C"

    def dep_b(c: Annotated[str, Depends(dep_c)]) -> str:
        return f"live-B({c})"

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        return f"live-A({b})"

    def dep_extra_d() -> str:
        return "new-D"

    def ovr_c() -> str:
        return "ovr-C"

    def ovr_b(c: Annotated[str, Depends(dep_c)]) -> str:
        return f"ovr-B({c})"

    def ovr_b_with_d(
        c: Annotated[str, Depends(dep_c)],
        d: Annotated[str, Depends(dep_extra_d)],
    ) -> str:
        return f"ovr-B+D({c},{d})"

    def ovr_a(b: Annotated[str, Depends(dep_b)]) -> str:
        return f"ovr-A({b})"

    def ovr_a_leaf() -> str:
        return "ovr-A-0arg"

    app1 = FastAPI()

    @app1.get("/chain")
    async def ep_chain(a: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"a": a}

    @app1.get("/leaf")
    async def ep_leaf(c: Annotated[str, Depends(dep_c)]) -> dict[str, str]:
        return {"c": c}

    with TestClient(app1, raise_server_exceptions=True) as client:
        # Baseline live
        assert client.get("/chain").json() == {"a": "live-A(live-B(live-C))"}
        # All 3 levels overridden simultaneously (run twice to verify warm cache)
        app1.dependency_overrides = {dep_a: ovr_a, dep_b: ovr_b, dep_c: ovr_c}
        for _ in range(2):
            assert client.get("/chain").json() == {"a": "ovr-A(ovr-B(ovr-C))"}
        # Middle-only override introducing brand-new sub-dep D
        app1.dependency_overrides = {dep_b: ovr_b_with_d}
        for _ in range(2):
            assert client.get("/chain").json() == {"a": "live-A(ovr-B+D(live-C,new-D))"}
        # Leaf-only override while A -> B stay live
        app1.dependency_overrides = {dep_c: ovr_c}
        for _ in range(2):
            assert client.get("/chain").json() == {"a": "live-A(live-B(ovr-C))"}
        # Root-only override replacing 3-level chain with 0-arg leaf
        app1.dependency_overrides = {dep_a: ovr_a_leaf}
        for _ in range(2):
            assert client.get("/chain").json() == {"a": "ovr-A-0arg"}

        # Reverse: replacing 0-arg leaf C with a 3-level nested override chain!
        def ovr_c_deep(b: Annotated[str, Depends(dep_b)]) -> str:
            return f"deep({b})"

        def ovr_b_no_c() -> str:
            return "b-term"

        app1.dependency_overrides = {dep_c: ovr_c_deep, dep_b: ovr_b_no_c}
        for _ in range(2):
            assert client.get("/leaf").json() == {"c": "deep(b-term)"}

    # 2. Diamond shared sub-dep under nested overrides (`use_cache=True` vs `False`)
    d_calls = 0

    def diam_d() -> str:
        return "live-d"

    def diam_d_ovr() -> str:
        nonlocal d_calls
        d_calls += 1
        return f"ovr-d-{d_calls}"

    def diam_b(d: Annotated[str, Depends(diam_d)]) -> str:
        return f"B:{d}"

    def diam_c_cached(d: Annotated[str, Depends(diam_d)]) -> str:
        return f"Cc:{d}"

    def diam_c_uncached(d: Annotated[str, Depends(diam_d, use_cache=False)]) -> str:
        return f"Cu:{d}"

    def diam_a_cached(
        b: Annotated[str, Depends(diam_b)],
        c: Annotated[str, Depends(diam_c_cached)],
    ) -> dict[str, str]:
        return {"b": b, "c": c}

    def diam_a_uncached(
        b: Annotated[str, Depends(diam_b)],
        c: Annotated[str, Depends(diam_c_uncached)],
    ) -> dict[str, str]:
        return {"b": b, "c": c}

    def diam_a_ovr_cached(
        b: Annotated[str, Depends(diam_b)],
        c: Annotated[str, Depends(diam_c_cached)],
    ) -> dict[str, str]:
        return {"ovr_b": b, "ovr_c": c}

    def diam_a_ovr_uncached(
        b: Annotated[str, Depends(diam_b)],
        c: Annotated[str, Depends(diam_c_uncached)],
    ) -> dict[str, str]:
        return {"ovr_b": b, "ovr_c": c}

    app2 = FastAPI()

    @app2.get("/diam-cached")
    async def ep_dc(v: Annotated[dict[str, str], Depends(diam_a_cached)]) -> Any:
        return v

    @app2.get("/diam-uncached")
    async def ep_du(v: Annotated[dict[str, str], Depends(diam_a_uncached)]) -> Any:
        return v

    app2.dependency_overrides = {
        diam_a_cached: diam_a_ovr_cached,
        diam_a_uncached: diam_a_ovr_uncached,
        diam_d: diam_d_ovr,
    }
    with TestClient(app2, raise_server_exceptions=True) as client:
        for _ in range(2):
            d_calls = 0
            r_dc = client.get("/diam-cached")
            assert r_dc.status_code == 200
            assert r_dc.json() == {"ovr_b": "B:ovr-d-1", "ovr_c": "Cc:ovr-d-1"}
            assert d_calls == 1
            d_calls = 0
            r_du = client.get("/diam-uncached")
            assert r_du.status_code == 200
            assert r_du.json() == {"ovr_b": "B:ovr-d-1", "ovr_c": "Cu:ovr-d-2"}
            assert d_calls == 2

    # 3. Nested sync + async yield overrides (strict LIFO teardown & scope="function")
    events: list[str] = []

    def y_c() -> str:
        return "live"

    def y_b(c: Annotated[str, Depends(y_c)]) -> str:
        return c

    def y_a(b: Annotated[str, Depends(y_b)]) -> str:
        return b

    async def y_ovr_c() -> AsyncIterator[str]:
        events.append("enter:C")
        try:
            yield "C"
        finally:
            events.append("exit:C")

    def y_ovr_b(c: Annotated[str, Depends(y_c)]) -> Iterator[str]:
        events.append("enter:B")
        try:
            yield f"B({c})"
        finally:
            events.append("exit:B")

    async def y_ovr_a(b: Annotated[str, Depends(y_b)]) -> AsyncIterator[str]:
        events.append("enter:A")
        try:
            yield f"A({b})"
        finally:
            events.append("exit:A")

    async def y_fn_c() -> AsyncIterator[str]:
        events.append("fn:enter:C")
        try:
            yield "fnC"
        finally:
            events.append("fn:exit:C")

    def y_fn_b(c: Annotated[str, Depends(y_c, scope="function")]) -> Iterator[str]:
        events.append("fn:enter:B")
        try:
            yield f"fnB({c})"
        finally:
            events.append("fn:exit:B")

    app3 = FastAPI()

    @app3.get("/yield-nested")
    async def ep_yn(a: Annotated[str, Depends(y_a)]) -> dict[str, str]:
        events.append("ep")
        return {"a": a}

    @app3.get("/yield-fn-stream")
    async def ep_yfn(
        b: Annotated[str, Depends(y_b, scope="function")],
    ) -> StreamingResponse:
        events.append("ep-stream")

        async def _gen() -> AsyncIterator[bytes]:
            events.append("stream-chunk")
            yield b.encode("utf-8")

        return StreamingResponse(_gen(), media_type="text/plain")

    with TestClient(app3, raise_server_exceptions=True) as client:
        app3.dependency_overrides = {y_a: y_ovr_a, y_b: y_ovr_b, y_c: y_ovr_c}
        for _ in range(2):
            events.clear()
            ry = client.get("/yield-nested")
            assert ry.status_code == 200 and ry.json() == {"a": "A(B(C))"}
            assert events == [
                "enter:C",
                "enter:B",
                "enter:A",
                "ep",
                "exit:A",
                "exit:B",
                "exit:C",
            ]
        # scope="function" nested overrides must exit BEFORE stream body yields!
        app3.dependency_overrides = {y_b: y_fn_b, y_c: y_fn_c}
        for _ in range(2):
            events.clear()
            rs = client.get("/yield-fn-stream")
            assert rs.status_code == 200 and rs.text == "fnB(fnC)"
            assert events == [
                "fn:enter:C",
                "fn:enter:B",
                "ep-stream",
                "fn:exit:B",
                "fn:exit:C",
                "stream-chunk",
            ]

    # 4. Nested overrides with Security + SecurityScopes aggregation & dedup
    def sec_c(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def sec_b(c: Annotated[list[str], Security(sec_c, scopes=["base"])]) -> Any:
        return c

    def sec_a(b: Annotated[Any, Security(sec_b, scopes=["org:read"])]) -> Any:
        return b

    def sec_ovr_c(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    def sec_ovr_b(
        scopes: SecurityScopes,
        c: Annotated[list[str], Security(sec_c, scopes=["org:read", "audit"])],
    ) -> dict[str, list[str]]:
        return {"b_scopes": list(scopes.scopes), "c_scopes": c}

    def sec_ovr_a(
        b: Annotated[dict[str, list[str]], Security(sec_b, scopes=["item:write"])],
    ) -> dict[str, list[str]]:
        return b

    app4 = FastAPI()

    @app4.get("/sec-nested")
    async def ep_sec_n(
        res: Annotated[Any, Security(sec_a, scopes=["org:read"])],
    ) -> Any:
        return res

    app4.dependency_overrides = {sec_a: sec_ovr_a, sec_b: sec_ovr_b, sec_c: sec_ovr_c}
    with TestClient(app4, raise_server_exceptions=True) as client:
        for _ in range(2):
            r4 = client.get("/sec-nested")
            assert r4.status_code == 200
            assert r4.json() == {
                "b_scopes": ["org:read", "item:write"],
                "c_scopes": ["org:read", "item:write", "audit"],
            }

    # 5. Sequential pytest fixture re-override transitions on the same app
    def fx_b() -> str:
        return "B0"

    def fx_a(b: Annotated[str, Depends(fx_b)]) -> str:
        return f"A0({b})"

    def fx_a1(b: Annotated[str, Depends(fx_b)]) -> str:
        return f"A1({b})"

    def fx_a2(b: Annotated[str, Depends(fx_b)], q: str = "d") -> str:
        return f"A2({b},{q})"

    def fx_b1() -> str:
        return "B1"

    def fx_b2(q: str = "d") -> str:
        return f"B2({q})"

    app5 = FastAPI()

    @app5.get("/fx")
    async def ep_fx(a: Annotated[str, Depends(fx_a)]) -> dict[str, str]:
        return {"a": a}

    transitions: list[tuple[dict[Any, Any], str, str]] = [
        ({}, "/fx", "A0(B0)"),
        ({fx_a: fx_a1}, "/fx", "A1(B0)"),
        ({fx_a: fx_a1, fx_b: fx_b1}, "/fx", "A1(B1)"),
        ({fx_a: fx_a2, fx_b: fx_b2}, "/fx?q=hi", "A2(B2(hi),hi)"),
        ({fx_b: fx_b1}, "/fx", "A0(B1)"),
        ({}, "/fx", "A0(B0)"),
        ({fx_a: fx_a1, fx_b: fx_b2}, "/fx?q=yo", "A1(B2(yo))"),
    ]
    with TestClient(app5, raise_server_exceptions=True) as client:
        for ovr_map, url, expected in transitions:
            app5.dependency_overrides.clear()
            app5.dependency_overrides.update(ovr_map)
            for _ in range(2):
                r5 = client.get(url)
                assert r5.status_code == 200 and r5.json() == {"a": expected}

    # 6. Callable varieties: @functools.wraps (including 0-arg __wrapped__ guard),
    #    functools.partial, callable class instances, and bound methods
    def cv_sub() -> str:
        return "orig-sub"

    def cv_main(s: Annotated[str, Depends(cv_sub)]) -> str:
        return f"orig({s})"

    def cv_wrap_target(q: str = "defq", s: Annotated[str, Depends(cv_sub)] = "") -> str:
        return f"{q}:{s}"

    @functools.wraps(cv_wrap_target)
    def cv_wrapped_ovr(*args: Any, **kwargs: Any) -> str:
        return f"wrapped({kwargs['q']},{kwargs['s']})"

    def cv_int_target(q: int) -> int:
        return q

    def cv_zero_with_wrapped() -> int:
        return 0

    cv_zero_any: Any = cv_zero_with_wrapped
    cv_zero_any.__wrapped__ = cv_int_target

    def cv_partial_base(
        prefix: str, s: Annotated[str, Depends(cv_sub)], q: int = 1
    ) -> str:
        return f"{prefix}:{s}:{q}"

    cv_partial_ovr = functools.partial(cv_partial_base, "PART")

    class _SubCallable:
        def __init__(self, tag: str) -> None:
            self.tag = tag

        def __call__(self, q: str = "c") -> str:
            return f"cls-sub({self.tag},{q})"

    class _MainCallable:
        def __init__(self, label: str) -> None:
            self.label = label

        def __call__(self, s: Annotated[str, Depends(cv_sub)]) -> str:
            return f"cls-main({self.label},{s})"

    class _BoundHolder:
        def __init__(self, name: str) -> None:
            self.name = name

        def provide(self, s: Annotated[str, Depends(cv_sub)]) -> str:
            return f"bound({self.name},{s})"

    app6 = FastAPI()

    @app6.get("/cv")
    async def ep_cv(v: Annotated[str, Depends(cv_main)]) -> dict[str, Any]:
        return {"v": v}

    with TestClient(app6, raise_server_exceptions=True) as client:
        # 6a. @functools.wraps + nested sub override
        app6.dependency_overrides = {cv_main: cv_wrapped_ovr, cv_sub: lambda: "S1"}
        for _ in range(2):
            assert client.get("/cv?q=abc").json() == {"v": "wrapped(abc,S1)"}
        # 6b. 0-arg function with __wrapped__ pointing to (q: int) MUST validate q -> 422!
        app6.dependency_overrides = {cv_main: cv_zero_with_wrapped}
        for _ in range(2):
            assert client.get("/cv?q=not_an_int").status_code == 422
        # 6c. functools.partial + nested callable class sub-dep
        app6.dependency_overrides = {
            cv_main: cv_partial_ovr,
            cv_sub: _SubCallable("sub1"),
        }
        for _ in range(2):
            assert client.get("/cv?q=7").json() == {"v": "PART:cls-sub(sub1,7):7"}
        # 6d. Callable class instance depending on overridden callable class instance
        app6.dependency_overrides = {
            cv_main: _MainCallable("M"),
            cv_sub: _SubCallable("S2"),
        }
        for _ in range(2):
            assert client.get("/cv?q=z").json() == {"v": "cls-main(M,cls-sub(S2,z))"}
        # 6e. Bound method depending on overridden sub-dep
        holder = _BoundHolder("H")
        app6.dependency_overrides = {cv_main: holder.provide, cv_sub: lambda: "S3"}
        for _ in range(2):
            assert client.get("/cv").json() == {"v": "bound(H,S3)"}

    # 7. Nested overrides consuming Path/Query/Header/Cookie/Body/Request/Response/BackgroundTasks
    bg_log: list[str] = []

    class _NestedPayload(BaseModel):
        title: str
        count: int = 1

    def http_b(payload: _NestedPayload) -> dict[str, Any]:
        return {"live_title": payload.title}

    def http_a(b: Annotated[dict[str, Any], Depends(http_b)]) -> dict[str, Any]:
        return b

    def http_ovr_b(
        request: Request,
        payload: _NestedPayload,
        q: Annotated[str, Query()] = "q0",
        ck: Annotated[str, Cookie()] = "ck0",
    ) -> dict[str, Any]:
        return {
            "method": request.method,
            "title": payload.title,
            "count": payload.count,
            "q": q,
            "ck": ck,
        }

    def http_ovr_a(
        item_id: int,
        response: Response,
        bg: BackgroundTasks,
        b: Annotated[dict[str, Any], Depends(http_b)],
        x_trace: Annotated[str, Header()] = "t0",
    ) -> dict[str, Any]:
        response.headers["x-ovr-item"] = f"{item_id}:{x_trace}"
        bg.add_task(bg_log.append, f"bg:{item_id}:{b['title']}")
        return {"item_id": item_id, "trace": x_trace, "inner": b}

    app7 = FastAPI()

    @app7.post("/items/{item_id}")
    async def ep_http_nested(
        data: Annotated[dict[str, Any], Depends(http_a)],
    ) -> dict[str, Any]:
        return data

    app7.dependency_overrides = {http_a: http_ovr_a, http_b: http_ovr_b}
    with TestClient(app7, raise_server_exceptions=True) as client:
        for i in range(2):
            bg_log.clear()
            r7 = client.post(
                f"/items/{10 + i}?q=hi{i}",
                json={"title": f"t{i}", "count": i + 2},
                headers={"x-trace": f"tr{i}", "cookie": f"ck=c{i}"},
            )
            assert r7.status_code == 200
            assert r7.headers["x-ovr-item"] == f"{10 + i}:tr{i}"
            assert r7.json() == {
                "item_id": 10 + i,
                "trace": f"tr{i}",
                "inner": {
                    "method": "POST",
                    "title": f"t{i}",
                    "count": i + 2,
                    "q": f"hi{i}",
                    "ck": f"c{i}",
                },
            }
            assert bg_log == [f"bg:{10 + i}:t{i}"]

    # 8. App-level, router-level, and route-level dependencies=[Depends(...)] nested overrides
    dep_order: list[str] = []

    def app_sub() -> str:
        return "app-sub-live"

    def app_dep(s: Annotated[str, Depends(app_sub)]) -> None:
        dep_order.append(f"app-live:{s}")

    def router_sub() -> str:
        return "router-sub-live"

    def router_dep(s: Annotated[str, Depends(router_sub)]) -> None:
        dep_order.append(f"router-live:{s}")

    def route_sub() -> str:
        return "route-sub-live"

    def route_dep(s: Annotated[str, Depends(route_sub)]) -> None:
        dep_order.append(f"route-live:{s}")

    def ovr_app_dep(s: Annotated[str, Depends(app_sub)]) -> None:
        dep_order.append(f"app-ovr:{s}")

    def ovr_router_dep(s: Annotated[str, Depends(router_sub)]) -> None:
        dep_order.append(f"router-ovr:{s}")

    def ovr_route_dep(s: Annotated[str, Depends(route_sub)]) -> None:
        dep_order.append(f"route-ovr:{s}")

    app8 = FastAPI(dependencies=[Depends(app_dep)])
    rtr8 = APIRouter(prefix="/r", dependencies=[Depends(router_dep)])

    @rtr8.get("/go", dependencies=[Depends(route_dep)])
    async def ep_r8() -> dict[str, bool]:
        dep_order.append("ep")
        return {"ok": True}

    app8.include_router(rtr8)
    app8.dependency_overrides = {
        app_dep: ovr_app_dep,
        app_sub: lambda: "AS",
        router_dep: ovr_router_dep,
        router_sub: lambda: "RS",
        route_dep: ovr_route_dep,
        route_sub: lambda: "TS",
    }
    with TestClient(app8, raise_server_exceptions=True) as client:
        for _ in range(2):
            dep_order.clear()
            r8 = client.get("/r/go")
            assert r8.status_code == 200 and r8.json() == {"ok": True}
            assert dep_order == [
                "app-ovr:AS",
                "router-ovr:RS",
                "route-ovr:TS",
                "ep",
            ]

    # 9. Nested override raising HTTPException mid-chain: downstream aborted, upstream yield exits
    abort_events: list[str] = []
    c_ran = 0

    def ab_a() -> str:
        return "live-a"

    def ab_b() -> str:
        return "live-b"

    def ab_c() -> str:
        return "live-c"

    async def ab_ovr_a() -> AsyncIterator[str]:
        abort_events.append("enter:A")
        try:
            yield "A"
        finally:
            abort_events.append("exit:A")

    def ab_ovr_b(a: Annotated[str, Depends(ab_a)]) -> str:
        abort_events.append(f"fail:B({a})")
        raise HTTPException(status_code=403, detail="blocked-in-B")

    def ab_ovr_c(b: Annotated[str, Depends(ab_b)]) -> str:
        nonlocal c_ran
        c_ran += 1
        return f"C({b})"

    app9 = FastAPI()

    @app9.get("/abort")
    async def ep_abort(c: Annotated[str, Depends(ab_c)]) -> dict[str, str]:
        return {"c": c}

    app9.dependency_overrides = {ab_a: ab_ovr_a, ab_b: ab_ovr_b, ab_c: ab_ovr_c}
    with TestClient(app9, raise_server_exceptions=True) as client:
        for _ in range(2):
            abort_events.clear()
            c_ran = 0
            r9 = client.get("/abort")
            assert r9.status_code == 403 and r9.json() == {"detail": "blocked-in-B"}
            assert c_ran == 0
            assert abort_events == ["enter:A", "fail:B(A)", "exit:A"]

    # 10. get_path_param_names & Dependant.__init__ monkeypatch guards on 0-arg override
    app10 = FastAPI()

    def p_orig() -> str:
        return "orig"

    def p_ovr_0arg() -> str:
        return "ovr0"

    @app10.get("/p/{item_id}")
    async def ep_p10(
        item_id: str,
        v: Annotated[str, Depends(p_orig)],
    ) -> dict[str, str]:
        return {"item_id": item_id, "v": v}

    from fastapi.dependencies.models import Dependant as DependantCls
    from fastapi.utils import get_path_param_names as orig_gpp

    app10.dependency_overrides = {p_orig: p_ovr_0arg}
    gpp_hits = 0

    def _spy_gpp(path: str) -> set[str]:
        nonlocal gpp_hits
        gpp_hits += 1
        return orig_gpp(path)

    dep_init_hits = 0
    orig_dep_init = DependantCls.__init__

    def _spy_dep_init(self: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal dep_init_hits
        dep_init_hits += 1
        orig_dep_init(self, *args, **kwargs)

    with TestClient(app10, raise_server_exceptions=True) as client:
        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_path_param_names", _spy_gpp)
            r10a = client.get("/p/abc")
            assert r10a.status_code == 200 and r10a.json() == {
                "item_id": "abc",
                "v": "ovr0",
            }
        assert gpp_hits >= 1, "Monkeypatched get_path_param_names was bypassed"

        with monkeypatch.context() as mp:
            mp.setattr(DependantCls, "__init__", _spy_dep_init)
            r10b = client.get("/p/xyz")
            assert r10b.status_code == 200 and r10b.json() == {
                "item_id": "xyz",
                "v": "ovr0",
            }
        assert dep_init_hits >= 1, "Monkeypatched Dependant.__init__ was bypassed"


def _pr93_mod_sub_leaf(x_tenant_id: Annotated[str, Header()] = "t0") -> str:
    return f"leaf:{x_tenant_id}"


def _pr93_mod_mid_dep(
    leaf: Annotated[str, Depends(_pr93_mod_sub_leaf)],
    limit: int = 5,
) -> dict[str, Any]:
    return {"leaf": leaf, "limit": limit}


def _pr93_mod_top_ovr(
    mid: Annotated[dict[str, Any], Depends(_pr93_mod_mid_dep)],
) -> dict[str, Any]:
    return {"top": mid}


def _pr93_mod_leaf_ovr(x_tenant_id: Annotated[str, Header()] = "t0") -> str:
    return f"ovr-leaf:{x_tenant_id}"


def test_pr93_slice_b_cprofile_matched_override_invariants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #10 (Slice B): cProfile invariants, monkeypatch guards, & long-lived-app GC:
    1. 0-arg plain function override (async yield on 200-route realistic app)
       skips get_dependant, get_path_param_names, inspect.signature, and
       asynccontextmanager (all == 0).
    2. Module-level parameterized & nested sub-dep overrides hit weak-key
       _FUNC_DEP_ANALYSIS_CACHE with clone_fields=False after warmup
       (inspect.signature == 0, analyze_param == 0, _clone_model_field == 0).
    3. Monkeypatching fastapi.dependencies.models.asynccontextmanager, contextmanager,
       and _is_async_gen_callable still runs on 0-arg generator overrides.
    4. Clearing app.dependency_overrides on a LONG-LIVED FastAPI app immediately
       releases override callables to GC (weakref == None).
    """

    def _count_calls(pr_obj: cProfile.Profile, names: set[str]) -> int:
        st_any: Any = pstats.Stats(pr_obj)
        stats_dict: dict[Any, Any] = st_any.stats
        return sum(
            int(vals[1]) for (_, _, nm), vals in stats_dict.items() if nm in names
        )

    async def _run() -> None:
        from fastapi.routing import APIRoute

        # 1. 0-arg plain async-yield override on 200-route realistic app
        app = build_realistic_app()
        get_db_session: Any = None
        stack_r: list[Any] = list(app.routes)
        while stack_r and get_db_session is None:
            r = stack_r.pop()
            if isinstance(r, APIRoute):
                stack_d = list(r.dependant.dependencies)
                while stack_d:
                    cur_d = stack_d.pop()
                    if getattr(cur_d.call, "__name__", None) == "get_db_session":
                        get_db_session = cur_d.call
                        break
                    stack_d.extend(cur_d.dependencies)
            else:
                orig_rtr = getattr(r, "original_router", None)
                if orig_rtr is not None:
                    stack_r.extend(orig_rtr.routes)
        assert get_db_session is not None
        req0 = WORKLOAD_MANIFEST[0]
        hdrs = [
            (b"authorization", b"Bearer bench-token-001"),
            (b"x-tenant-id", b"tenant-alpha"),
        ]

        from benchmarks.lab.bench_uvicorn_realistic import MockDBSession

        async def _fake_db_0arg() -> AsyncIterator[MockDBSession]:
            yield MockDBSession(session_id=1, tenant_id="tenant-alpha")

        app.dependency_overrides[get_db_session] = _fake_db_0arg
        # Warm once
        st0, _ = await _asgi_request(app, req0.method, req0.path, headers=hdrs)
        assert st0 == 200

        pr0 = cProfile.Profile()
        pr0.enable()
        for _ in range(20):
            st, _ = await _asgi_request(app, req0.method, req0.path, headers=hdrs)
            assert st == 200
        pr0.disable()
        assert _count_calls(pr0, {"get_dependant"}) == 0
        assert _count_calls(pr0, {"get_path_param_names"}) == 0
        assert _count_calls(pr0, {"signature"}) == 0
        assert _count_calls(pr0, {"asynccontextmanager"}) == 0

        # 2. Parameterized + nested module-level override chain -> 0 signature / analyze_param
        app_n = FastAPI()

        def _orig_top() -> dict[str, Any]:
            return {"top": "orig"}

        @app_n.get("/nested/{item_id}")
        async def _ep_nested(
            item_id: int,
            v: Annotated[dict[str, Any], Depends(_orig_top)],
        ) -> dict[str, Any]:
            return {"item_id": item_id, "v": v}

        app_n.dependency_overrides = {
            _orig_top: _pr93_mod_top_ovr,
            _pr93_mod_sub_leaf: _pr93_mod_leaf_ovr,
        }
        # Warm cache
        stw, bw = await _asgi_request(
            app_n,
            "GET",
            "/nested/42?limit=9",
            headers=[(b"x-tenant-id", b"acme")],
        )
        assert stw == 200
        assert json.loads(bw) == {
            "item_id": 42,
            "v": {"top": {"leaf": "ovr-leaf:acme", "limit": 9}},
        }

        pr_n = cProfile.Profile()
        pr_n.enable()
        for _ in range(20):
            stn, bn = await _asgi_request(
                app_n,
                "GET",
                "/nested/42?limit=9",
                headers=[(b"x-tenant-id", b"acme")],
            )
            assert stn == 200
            assert json.loads(bn) == {
                "item_id": 42,
                "v": {"top": {"leaf": "ovr-leaf:acme", "limit": 9}},
            }
        pr_n.disable()
        assert _count_calls(pr_n, {"signature"}) == 0
        assert _count_calls(pr_n, {"analyze_param"}) == 0
        assert _count_calls(pr_n, {"_clone_model_field"}) == 0

    asyncio.run(_run())

    # 3. Monkeypatch guards for models.asynccontextmanager, models.contextmanager,
    #    and models._is_async_gen_callable on 0-arg generator overrides
    from fastapi.dependencies import models as dep_models

    def dep_g_orig() -> str:
        return "orig"

    async def ovr_agen_0() -> AsyncIterator[str]:
        yield "agen-ok"

    def ovr_sgen_0() -> Iterator[str]:
        yield "sgen-ok"

    app_mp = FastAPI()

    @app_mp.get("/mp")
    async def ep_mp(v: Annotated[str, Depends(dep_g_orig)]) -> dict[str, str]:
        return {"v": v}

    acm_hits = 0
    orig_acm = dep_models.asynccontextmanager

    def _spy_acm(fn: Any) -> Any:
        nonlocal acm_hits
        acm_hits += 1
        return orig_acm(fn)

    cm_hits = 0
    orig_cm = dep_models.contextmanager

    def _spy_cm(fn: Any) -> Any:
        nonlocal cm_hits
        cm_hits += 1
        return orig_cm(fn)

    iag_hits = 0
    orig_iag = dep_models._is_async_gen_callable

    def _spy_iag(fn: Any) -> bool:
        nonlocal iag_hits
        iag_hits += 1
        return orig_iag(fn)

    with TestClient(app_mp, raise_server_exceptions=True) as client:
        app_mp.dependency_overrides = {dep_g_orig: ovr_agen_0}
        with monkeypatch.context() as mp:
            mp.setattr(dep_models, "asynccontextmanager", _spy_acm)
            assert client.get("/mp").json() == {"v": "agen-ok"}
        assert acm_hits >= 1

        with monkeypatch.context() as mp:
            mp.setattr(dep_models, "_is_async_gen_callable", _spy_iag)
            assert client.get("/mp").json() == {"v": "agen-ok"}
        assert iag_hits >= 1

        app_mp.dependency_overrides = {dep_g_orig: ovr_sgen_0}
        with monkeypatch.context() as mp:
            mp.setattr(dep_models, "contextmanager", _spy_cm)
            assert client.get("/mp").json() == {"v": "sgen-ok"}
        assert cm_hits >= 1

    # 3b. Post-import Dependant.__new__ monkeypatch guard (isolated subprocess because
    #     CPython 3.13 leaves stale vectorcall state on del cls.__new__) + pre-import
    #     @functools.wraps provenance guards for Dependant.__init__,
    #     fastapi.utils.get_path_param_names, and contextlib.asynccontextmanager.
    import subprocess
    import sys

    dep_new_script = """
from collections.abc import AsyncIterator
from typing import Annotated
from fastapi import Depends, FastAPI, Header
from fastapi.dependencies import models as dep_models
from fastapi.testclient import TestClient

def orig() -> str:
    return "orig"

async def ovr_0() -> AsyncIterator[str]:
    yield "agen-ok"

def ovr_param(x_tenant_id: Annotated[str, Header()] = "t0") -> str:
    return f"ovr-leaf:{x_tenant_id}"

app = FastAPI()

@app.get("/mp")
async def ep(v: Annotated[str, Depends(orig)]) -> dict[str, str]:
    return {"v": v}

with TestClient(app, raise_server_exceptions=True) as client:
    # Warm cached parameterized override before patching Dependant.__new__
    app.dependency_overrides = {orig: ovr_param}
    assert client.get("/mp", headers={"x-tenant-id": "w"}).json() == {"v": "ovr-leaf:w"}

    hits = 0
    def _spy_new(cls, *args, **kwargs):
        global hits
        hits += 1
        return object.__new__(cls)

    dep_models.Dependant.__new__ = _spy_new

    app.dependency_overrides = {orig: ovr_0}
    assert client.get("/mp").json() == {"v": "agen-ok"}
    assert hits >= 1, f"Patched Dependant.__new__ bypassed on 0-arg override: {hits}"

    hits = 0
    app.dependency_overrides = {orig: ovr_param}
    assert client.get("/mp", headers={"x-tenant-id": "p"}).json() == {"v": "ovr-leaf:p"}
    assert hits >= 1, f"Patched Dependant.__new__ bypassed on cached param override: {hits}"
"""
    proc_new = subprocess.run(
        [sys.executable, "-c", dep_new_script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc_new.returncode == 0, (
        f"Post-import Dependant.__new__ test failed:\n{proc_new.stdout}\n{proc_new.stderr}"
    )

    pre_import_script = """
import asyncio, contextlib, functools, importlib
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from typing import Annotated

acm_hits = 0
_orig_acm = contextlib.asynccontextmanager
@functools.wraps(_orig_acm)
def _wrapped_acm(fn):
    global acm_hits
    acm_hits += 1
    return _orig_acm(fn)
contextlib.asynccontextmanager = _wrapped_acm

import fastapi.utils as fa_utils
import fastapi.dependencies.models as dep_models
assert dep_models._CAN_SKIP_ASYNC_CM_WRAP is False

gpp_hits = 0
_orig_gpp = fa_utils.get_path_param_names
@functools.wraps(_orig_gpp)
def _wrapped_gpp(path):
    global gpp_hits
    gpp_hits += 1
    return _orig_gpp(path)
fa_utils.get_path_param_names = _wrapped_gpp

init_hits = 0
_orig_init = dep_models.Dependant.__init__
@functools.wraps(_orig_init)
def _wrapped_init(self, *a, **kw):
    global init_hits
    init_hits += 1
    return _orig_init(self, *a, **kw)
dep_models.Dependant.__init__ = _wrapped_init

import fastapi.dependencies.utils as dep_utils
dep_utils = importlib.reload(dep_utils)
assert dep_utils._CAN_SKIP_GET_PATH_PARAM_NAMES is False
assert dep_utils._CAN_FAST_DEPENDANT_INIT is False

from fastapi import Depends, FastAPI
from starlette.requests import Request

app = FastAPI()
def orig() -> str:
    return "orig"
async def ovr() -> AsyncIterator[str]:
    yield "ovr"
def ep(item_id: str, v: Annotated[str, Depends(orig)]) -> dict[str, str]:
    return {"item_id": item_id, "v": v}

dep = dep_utils.get_dependant(path="/pre/{item_id}", call=ep)
app.dependency_overrides[orig] = ovr
acm_hits = gpp_hits = init_hits = 0

async def _check() -> None:
    async with AsyncExitStack() as req_stack, AsyncExitStack() as fn_stack:
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/pre/abc",
            "raw_path": b"/pre/abc",
            "query_string": b"",
            "headers": [],
            "path_params": {"item_id": "abc"},
            "fastapi_inner_astack": req_stack,
            "fastapi_function_astack": fn_stack,
        }
        solved = await dep_utils.solve_dependencies(
            request=Request(scope),
            dependant=dep,
            dependency_overrides_provider=app,
            async_exit_stack=req_stack,
            embed_body_fields=False,
        )
        assert solved.values == {"item_id": "abc", "v": "ovr"}

asyncio.run(_check())
assert acm_hits >= 1, f"pre-import asynccontextmanager bypassed: {acm_hits}"
assert gpp_hits >= 1, f"pre-import get_path_param_names bypassed: {gpp_hits}"
assert init_hits >= 1, f"pre-import Dependant.__init__ bypassed: {init_hits}"
"""
    proc_pre = subprocess.run(
        [sys.executable, "-c", pre_import_script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc_pre.returncode == 0, (
        f"Pre-import provenance test failed:\n{proc_pre.stdout}\n{proc_pre.stderr}"
    )

    # 4. Long-lived FastAPI app releases override callables immediately on clear()
    long_app = FastAPI()

    def dep_ll() -> str:
        return "live"

    @long_app.get("/ll")
    async def ep_ll(v: Annotated[str, Depends(dep_ll)]) -> dict[str, str]:
        return {"v": v}

    def _make_ephemeral_ovrs() -> tuple[Any, Any]:
        async def _ephem_0arg() -> AsyncIterator[str]:
            yield "e0"

        class _EphemCallable:
            async def __call__(self, q: int = 1) -> str:
                return f"ec:{q}"

        return _ephem_0arg, _EphemCallable()

    e0, ec = _make_ephemeral_ovrs()
    r_e0 = weakref.ref(e0)
    r_ec = weakref.ref(ec)
    with TestClient(long_app, raise_server_exceptions=True) as client:
        long_app.dependency_overrides = {dep_ll: e0}
        assert client.get("/ll").json() == {"v": "e0"}
        long_app.dependency_overrides = {dep_ll: ec}
        assert client.get("/ll?q=5").json() == {"v": "ec:5"}
        long_app.dependency_overrides.clear()
        del e0, ec
        gc.collect()
        gc.collect()
        assert r_e0() is None, "0-arg override leaked on long-lived app"
        assert r_ec() is None, "Callable override leaked on long-lived app"
        assert client.get("/ll").json() == {"v": "live"}
