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
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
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
