"""PR #93 Slice C Step 0 semantic lock:
0-arg matched `dependency_overrides` execution inside `_CompiledSolvePlan`.

All 5 semantic locks pass identically on baseline `c51b596` BEFORE any Slice C
production edits:
1. Sub-dependency skip parity (dead exclusive sub-deps skipped, shared sub-deps kept,
   parameterless route dependencies preserved & their exclusive sub-deps skipped).
2. Plain <-> sync/async yield 0-arg overrides preserving exact `request_stack` vs
   `function_stack` teardown ordering (including `StreamingResponse`).
3. Diamond `use_cache=True` dedup, `SecurityScopes` key isolation, and mid-request
   `dependency_overrides` mutation / `clear()` bailout parity.
4. `__wrapped__`/`__signature__` guards, `get_dependant` monkeypatch guard, and
   long-lived-app `clear()` zero-retention GC.
5. `HTTPException` mid-chain teardown, `POST` ASGI `receive()` TOCTOU mutation,
   mixed 0-arg + parameterized overrides, and sync-only plan with async/yield override.
"""

import asyncio
import cProfile
import gc
import inspect
import json
import pstats
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import pytest
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Security
from fastapi.dependencies import models as dep_models
from fastapi.dependencies import utils as dep_utils
from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute, _FusedAPIRouteApp
from fastapi.security import APIKeyHeader, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel

from benchmarks.lab.bench_uvicorn_realistic import (
    WORKLOAD_MANIFEST,
    MockDBSession,
    build_realistic_app,
)


async def _asgi_request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, bytes]:
    raw_path, _, qs = path.partition("?")
    req_headers = [(b"host", b"127.0.0.1")]
    if headers:
        req_headers.extend(headers)
    if body:
        req_headers.extend(
            [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ]
        )
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": raw_path,
        "raw_path": raw_path.encode(),
        "query_string": qs.encode(),
        "root_path": "",
        "headers": req_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
    }
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    status = 0
    chunks: list[bytes] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status
        if msg["type"] == "http.response.start":
            status = msg["status"]
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    await app(scope, receive, send)
    return status, b"".join(chunks)


def test_pr93_slice_c_lock1_subdep_skip_and_parameterless_parity() -> None:
    """Lock C1:
    1. Overriding A(b=Depends(B)) with 0-arg mock MUST NOT invoke B or C when B/C
       have no other live consumers (even when B would raise 401!).
    2. When another live branch/endpoint parameter also depends on B, B MUST still run once.
    3. Parameterless route/app dependencies MUST still run when an endpoint dep is overridden;
       when the parameterless dep itself is overridden by 0-arg mock, its exclusive sub-dep
       MUST NOT run.
    """
    calls: list[str] = []

    def dep_c() -> str:
        calls.append("C")
        return "C"

    def dep_b(c: Annotated[str, Depends(dep_c)]) -> str:
        calls.append("B")
        raise HTTPException(status_code=401, detail="B-should-be-skipped")

    def dep_a(b: Annotated[str, Depends(dep_b)]) -> str:
        calls.append("A")
        return f"A({b})"

    def dep_shared() -> str:
        calls.append("SHARED")
        return "S"

    def dep_uses_shared(s: Annotated[str, Depends(dep_shared)]) -> str:
        calls.append("USES_SHARED")
        return f"U({s})"

    def dep_guard_sub() -> str:
        calls.append("GUARD_SUB")
        return "GS"

    def dep_guard(gs: Annotated[str, Depends(dep_guard_sub)]) -> None:
        calls.append(f"GUARD({gs})")

    app = FastAPI()

    @app.get("/skip-dead")
    async def ep_skip(a: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"a": a}

    @app.get("/keep-shared")
    async def ep_shared(
        s: Annotated[str, Depends(dep_shared)],
        u: Annotated[str, Depends(dep_uses_shared)],
    ) -> dict[str, str]:
        return {"s": s, "u": u}

    @app.get("/paramless", dependencies=[Depends(dep_guard)])
    async def ep_paramless(a: Annotated[str, Depends(dep_a)]) -> dict[str, str]:
        return {"a": a}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plans first
        assert client.get("/skip-dead").status_code == 401
        assert client.get("/keep-shared").json() == {"s": "S", "u": "U(S)"}
        assert client.get("/paramless").status_code == 401

        # 1. Exclusive dead sub-deps B & C MUST be skipped!
        app.dependency_overrides = {dep_a: lambda: "mock-A"}
        for _ in range(2):
            calls.clear()
            r1 = client.get("/skip-dead")
            assert r1.status_code == 200 and r1.json() == {"a": "mock-A"}
            assert calls == []

        # 2. Shared sub-dep STILL runs once when root also consumes it
        app.dependency_overrides = {dep_uses_shared: lambda: "mock-U"}
        for _ in range(2):
            calls.clear()
            r2 = client.get("/keep-shared")
            assert r2.status_code == 200 and r2.json() == {"s": "S", "u": "mock-U"}
            assert calls == ["SHARED"]

        # 3a. Parameterless guard still runs when endpoint dep A is overridden
        app.dependency_overrides = {dep_a: lambda: "mock-A"}
        for _ in range(2):
            calls.clear()
            r3 = client.get("/paramless")
            assert r3.status_code == 200 and r3.json() == {"a": "mock-A"}
            assert calls == ["GUARD_SUB", "GUARD(GS)"]

        # 3b. Overriding parameterless guard skips guard's exclusive sub-dep!
        def _mock_guard() -> None:
            calls.append("MOCK_GUARD")

        app.dependency_overrides = {dep_a: lambda: "mock-A", dep_guard: _mock_guard}
        for _ in range(2):
            calls.clear()
            r4 = client.get("/paramless")
            assert r4.status_code == 200 and r4.json() == {"a": "mock-A"}
            assert calls == ["MOCK_GUARD"]


def test_pr93_slice_c_lock2_plain_yield_scope_and_teardown_parity() -> None:
    """Lock C2: Plain <-> sync/async yield 0-arg overrides preserve exact
    request_stack vs function_stack teardown ordering (including StreamingResponse).
    """
    log: list[str] = []

    def dep_plain() -> str:
        log.append("live-plain")
        return "live-plain"

    async def dep_agen() -> AsyncIterator[str]:
        log.append("enter:live-agen")
        try:
            yield "live-agen"
        finally:
            log.append("exit:live-agen")

    async def ovr_agen() -> AsyncIterator[str]:
        log.append("enter:ovr-agen")
        try:
            yield "ovr-agen"
        finally:
            log.append("exit:ovr-agen")

    def ovr_sgen() -> Iterator[str]:
        log.append("enter:ovr-sgen")
        try:
            yield "ovr-sgen"
        finally:
            log.append("exit:ovr-sgen")

    async def ovr_coro() -> str:
        log.append("ovr-coro")
        return "ovr-coro"

    def ovr_sync() -> str:
        log.append("ovr-sync")
        return "ovr-sync"

    app = FastAPI()

    @app.get("/plain-req")
    async def ep_pr(v: Annotated[str, Depends(dep_plain)]) -> StreamingResponse:
        log.append("ep")

        async def _gen() -> AsyncIterator[bytes]:
            log.append("chunk")
            yield v.encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/plain-fn")
    async def ep_pf(
        v: Annotated[str, Depends(dep_plain, scope="function")],
    ) -> StreamingResponse:
        log.append("ep")

        async def _gen() -> AsyncIterator[bytes]:
            log.append("chunk")
            yield v.encode()

        return StreamingResponse(_gen(), media_type="text/plain")

    @app.get("/agen-req")
    async def ep_ar(v: Annotated[str, Depends(dep_agen)]) -> dict[str, str]:
        log.append("ep")
        return {"v": v}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plans (note: /plain-req and /plain-fn have has_request_gen=False!)
        assert client.get("/plain-req").text == "live-plain"
        assert client.get("/plain-fn").text == "live-plain"
        assert client.get("/agen-req").json() == {"v": "live-agen"}

        # Plain -> async yield (request scope: exits AFTER stream chunk!)
        app.dependency_overrides = {dep_plain: ovr_agen}
        for _ in range(2):
            log.clear()
            r = client.get("/plain-req")
            assert r.status_code == 200 and r.text == "ovr-agen"
            assert log == ["enter:ovr-agen", "ep", "chunk", "exit:ovr-agen"]

        # Plain -> async yield (function scope: exits BEFORE stream chunk!)
        for _ in range(2):
            log.clear()
            r = client.get("/plain-fn")
            assert r.status_code == 200 and r.text == "ovr-agen"
            assert log == ["enter:ovr-agen", "ep", "exit:ovr-agen", "chunk"]

        # Plain -> sync yield (request & function scope)
        app.dependency_overrides = {dep_plain: ovr_sgen}
        for _ in range(2):
            log.clear()
            assert client.get("/plain-req").text == "ovr-sgen"
            assert log == ["enter:ovr-sgen", "ep", "chunk", "exit:ovr-sgen"]
            log.clear()
            assert client.get("/plain-fn").text == "ovr-sgen"
            assert log == ["enter:ovr-sgen", "ep", "exit:ovr-sgen", "chunk"]

        # Async yield -> plain sync / async coro / async yield / sync yield
        for ovr_fn, expected_v, expected_log in (
            (ovr_sync, "ovr-sync", ["ovr-sync", "ep"]),
            (ovr_coro, "ovr-coro", ["ovr-coro", "ep"]),
            (ovr_agen, "ovr-agen", ["enter:ovr-agen", "ep", "exit:ovr-agen"]),
            (ovr_sgen, "ovr-sgen", ["enter:ovr-sgen", "ep", "exit:ovr-sgen"]),
        ):
            app.dependency_overrides = {dep_agen: ovr_fn}
            for _ in range(2):
                log.clear()
                r = client.get("/agen-req")
                assert r.status_code == 200 and r.json() == {"v": expected_v}
                assert log == expected_log


def test_pr93_slice_c_lock3_diamond_scopes_and_mid_request_mutation() -> None:
    """Lock C3: Diamond use_cache=True dedup, SecurityScopes key isolation,
    and mid-request dependency_overrides mutation/clear/rebind bailout parity.
    """
    db_hits = 0

    def dep_db() -> str:
        return "live-db"

    def ovr_db() -> str:
        nonlocal db_hits
        db_hits += 1
        return f"mock-db-{db_hits}"

    def dep_x(db: Annotated[str, Depends(dep_db)]) -> str:
        return f"X:{db}"

    def dep_y(db: Annotated[str, Depends(dep_db)]) -> str:
        return f"Y:{db}"

    def dep_sec(scopes: SecurityScopes) -> str:
        return ",".join(scopes.scopes)

    sec_hits = 0

    def ovr_sec() -> str:
        nonlocal sec_hits
        sec_hits += 1
        return f"ovr-sec-{sec_hits}"

    def dep_first() -> str:
        return "live-1"

    def dep_second() -> str:
        return "live-2"

    app = FastAPI()

    @app.get("/diam")
    async def ep_diam(
        x: Annotated[str, Depends(dep_x)],
        y: Annotated[str, Depends(dep_y)],
    ) -> dict[str, str]:
        return {"x": x, "y": y}

    @app.get("/sec")
    async def ep_sec(
        a: Annotated[str, Security(dep_sec, scopes=["read"])],
        b: Annotated[str, Security(dep_sec, scopes=["write"])],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    @app.get("/mutate")
    async def ep_mut(
        a: Annotated[str, Depends(dep_first)],
        b: Annotated[str, Depends(dep_second)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plans
        assert client.get("/diam").json() == {"x": "X:live-db", "y": "Y:live-db"}
        assert client.get("/sec").json() == {"a": "read", "b": "write"}
        assert client.get("/mutate").json() == {"a": "live-1", "b": "live-2"}

        # 1. Diamond dedup: ovr_db runs ONCE
        app.dependency_overrides = {dep_db: ovr_db}
        for _ in range(2):
            db_hits = 0
            assert client.get("/diam").json() == {
                "x": "X:mock-db-1",
                "y": "Y:mock-db-1",
            }
            assert db_hits == 1

        # 2. SecurityScopes isolation: distinct scopes run ovr_sec TWICE
        app.dependency_overrides = {dep_sec: ovr_sec}
        for _ in range(2):
            sec_hits = 0
            assert client.get("/sec").json() == {"a": "ovr-sec-1", "b": "ovr-sec-2"}
            assert sec_hits == 2

        # 3. Mid-request mutation from inside 0-arg override
        def _mutating_ovr_first() -> str:
            app.dependency_overrides[dep_second] = lambda: "injected-2"
            return "ovr-1"

        for _ in range(2):
            app.dependency_overrides = {dep_first: _mutating_ovr_first}
            assert client.get("/mutate").json() == {"a": "ovr-1", "b": "injected-2"}

        # 4. Mid-request clear() from inside 0-arg override
        def _clearing_ovr_first() -> str:
            app.dependency_overrides.clear()
            return "cleared-1"

        for _ in range(2):
            app.dependency_overrides = {
                dep_first: _clearing_ovr_first,
                dep_second: lambda: "should-not-run",
            }
            assert client.get("/mutate").json() == {"a": "cleared-1", "b": "live-2"}


def test_pr93_slice_c_lock4_monkeypatch_wrapped_and_gc_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock C4: __wrapped__/__signature__ guards, get_dependant/_solve_dependant
    monkeypatch guards, and long-lived app zero-retention GC under 0-arg overrides.
    """
    app = FastAPI()

    def dep_orig() -> str:
        return "orig"

    @app.get("/g")
    async def ep_g(v: Annotated[str, Depends(dep_orig)]) -> dict[str, Any]:
        return {"v": v}

    def _int_target(q: int) -> int:
        return q

    def _zero_wrapped() -> int:
        return 0

    zw_any: Any = _zero_wrapped
    zw_any.__wrapped__ = _int_target

    def _zero_sig() -> str:
        return "s"

    zs_any: Any = _zero_sig
    zs_any.__signature__ = inspect.Signature(
        [inspect.Parameter("q", inspect.Parameter.KEYWORD_ONLY, annotation=int)]
    )

    with TestClient(app, raise_server_exceptions=True) as client:
        assert client.get("/g").json() == {"v": "orig"}

        # __wrapped__ & __signature__ on 0-arg fn MUST still validate q: int -> 422!
        app.dependency_overrides = {dep_orig: _zero_wrapped}
        assert client.get("/g?q=bad").status_code == 422
        app.dependency_overrides = {dep_orig: _zero_sig}
        assert client.get("/g?q=bad").status_code == 422

        # Strict monkeypatch on dep_utils.get_dependant MUST still be called!
        gd_hits = 0
        orig_gd = dep_utils.get_dependant

        def _spy_gd(*args: Any, **kwargs: Any) -> Any:
            nonlocal gd_hits
            gd_hits += 1
            return orig_gd(*args, **kwargs)

        app.dependency_overrides = {dep_orig: lambda: "m"}
        with monkeypatch.context() as mp:
            mp.setattr(dep_utils, "get_dependant", _spy_gd)
            assert client.get("/g").json() == {"v": "m"}
        assert gd_hits >= 1

        # Long-lived app clear() releases 0-arg override closure immediately
        def _make_ovr() -> Any:
            async def _ephem() -> AsyncIterator[str]:
                yield "ephem"

            return _ephem

        ephem = _make_ovr()
        ref = weakref.ref(ephem)
        app.dependency_overrides = {dep_orig: ephem}
        assert client.get("/g").json() == {"v": "ephem"}
        app.dependency_overrides.clear()
        del ephem
        gc.collect()
        gc.collect()
        assert ref() is None


def test_pr93_slice_c_lock5_exception_toctou_mixed_and_sync_plan_parity() -> None:
    """Lock C5:
    1. HTTPException raised inside 0-arg override aborts downstream & runs upstream yield exit.
    2. ASGI receive() TOCTOU mutation on POST route with active 0-arg override switches cleanly.
    3. Mixed 0-arg + parameterized override falls back cleanly with exact parity.
    4. Sync-only compiled plan (APIKeyHeader) overridden by async / async-yield 0-arg fn.
    """
    ev: list[str] = []
    tail_ran = 0

    async def dep_up() -> AsyncIterator[str]:
        ev.append("enter:up")
        try:
            yield "up"
        finally:
            ev.append("exit:up")

    def dep_mid() -> str:
        return "mid"

    def dep_tail(m: Annotated[str, Depends(dep_mid)]) -> str:
        nonlocal tail_ran
        tail_ran += 1
        return f"tail:{m}"

    def ovr_mid_fail() -> str:
        ev.append("fail:mid")
        raise HTTPException(status_code=403, detail="mid-denied")

    class _Item(BaseModel):
        name: str

    def dep_p() -> str:
        return "live-p"

    hdr_sec = APIKeyHeader(name="x-key")

    app = FastAPI()

    @app.get("/exc")
    async def ep_exc(
        u: Annotated[str, Depends(dep_up)],
        t: Annotated[str, Depends(dep_tail)],
    ) -> dict[str, str]:
        return {"u": u, "t": t}

    @app.post("/toctou")
    async def ep_toctou(
        item: _Item,
        p: Annotated[str, Depends(dep_p)],
    ) -> dict[str, str]:
        return {"name": item.name, "p": p}

    @app.get("/mixed")
    async def ep_mixed(
        m: Annotated[str, Depends(dep_mid)],
        p: Annotated[str, Depends(dep_p)],
    ) -> dict[str, str]:
        return {"m": m, "p": p}

    @app.get("/sync-sec")
    async def ep_sync_sec(k: Annotated[str, Depends(hdr_sec)]) -> dict[str, str]:
        return {"k": k}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plans
        assert client.get("/exc").json() == {"u": "up", "t": "tail:mid"}
        assert client.post("/toctou", json={"name": "a"}).json() == {
            "name": "a",
            "p": "live-p",
        }
        assert client.get("/mixed").json() == {"m": "mid", "p": "live-p"}
        assert client.get("/sync-sec", headers={"x-key": "k0"}).json() == {"k": "k0"}

        # 1. HTTPException inside 0-arg override runs upstream yield teardown & skips tail
        app.dependency_overrides = {dep_mid: ovr_mid_fail}
        for _ in range(2):
            ev.clear()
            tail_ran = 0
            r = client.get("/exc")
            assert r.status_code == 403 and r.json() == {"detail": "mid-denied"}
            assert tail_ran == 0
            assert ev == ["enter:up", "fail:mid", "exit:up"]

        # 3. Mixed 0-arg + parameterized override
        def _param_p(q: str = "qp") -> str:
            return f"param:{q}"

        app.dependency_overrides = {dep_mid: lambda: "m0", dep_p: _param_p}
        for _ in range(2):
            assert client.get("/mixed?q=hi").json() == {"m": "m0", "p": "param:hi"}

        # 4. Sync-only plan overridden by async & async-yield 0-arg fns
        async def _async_k() -> str:
            return "async-key"

        async def _agen_k() -> AsyncIterator[str]:
            ev.append("enter:agen-k")
            try:
                yield "agen-key"
            finally:
                ev.append("exit:agen-k")

        app.dependency_overrides = {hdr_sec: _async_k}
        for _ in range(2):
            assert client.get("/sync-sec").json() == {"k": "async-key"}
        app.dependency_overrides = {hdr_sec: _agen_k}
        for _ in range(2):
            ev.clear()
            assert client.get("/sync-sec").json() == {"k": "agen-key"}
            assert ev == ["enter:agen-k", "exit:agen-k"]

    # 2. ASGI receive() TOCTOU mutation while POST has active 0-arg override
    async def _run_toctou() -> None:
        def _param_ovr(q: str = "from-toctou") -> str:
            return f"toctou:{q}"

        async def _run_one(next_ovr: Any, expected_p: str) -> None:
            app.dependency_overrides = {dep_p: lambda: "initial-0arg"}
            body = b'{"name":"x"}'
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/toctou",
                "raw_path": b"/toctou",
                "query_string": b"q=abc",
                "root_path": "",
                "headers": [
                    (b"host", b"127.0.0.1"),
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode()),
                ],
                "client": ("127.0.0.1", 12345),
                "server": ("127.0.0.1", 8000),
            }
            sent = False

            async def _recv() -> dict[str, Any]:
                nonlocal sent
                if not sent:
                    sent = True
                    app.dependency_overrides[dep_p] = next_ovr
                    return {"type": "http.request", "body": body, "more_body": False}
                return {"type": "http.disconnect"}

            status = 0
            chunks: list[bytes] = []

            async def _send(msg: MutableMapping[str, Any]) -> None:
                nonlocal status
                if msg["type"] == "http.response.start":
                    status = msg["status"]
                elif msg["type"] == "http.response.body":
                    chunks.append(msg.get("body", b""))

            await app(scope, _recv, _send)
            assert status == 200
            assert json.loads(b"".join(chunks)) == {"name": "x", "p": expected_p}

        for target_ovr, expected_p in (
            (lambda: "swapped-0arg", "swapped-0arg"),
            (_param_ovr, "toctou:abc"),
        ):
            await _run_one(target_ovr, expected_p)

    asyncio.run(_run_toctou())


def _find_dep_by_name(app: FastAPI, dep_name: str) -> Any:
    stack_r: list[Any] = list(app.routes)
    while stack_r:
        r = stack_r.pop()
        if isinstance(r, APIRoute):
            stack_d = list(r.dependant.dependencies)
            while stack_d:
                cur_d = stack_d.pop()
                if getattr(cur_d.call, "__name__", None) == dep_name:
                    return cur_d.call
                stack_d.extend(cur_d.dependencies)
        else:
            orig_rtr = getattr(r, "original_router", None)
            if orig_rtr is not None:
                stack_r.extend(orig_rtr.routes)
    raise AssertionError(f"Dependency {dep_name!r} not found")


def test_pr93_slice_c_lock6_cprofile_compiled_plan_matched_0arg() -> None:
    """Lock C6 (RED on c51b596/f414559, GREEN after Slice C):
    200-route realistic app GET & POST with {get_db_session: _fake_db_0arg}
    stays on _CompiledSolvePlan (_execute_compiled_plan == 20, _solve_dependant == 0,
    get_dependant == 0), and _FusedAPIRouteApp._call_from_fastapi preserves
    co_nlocals <= 86 and co_cellvars == ().
    """
    code = _FusedAPIRouteApp._call_from_fastapi.__code__
    assert code.co_nlocals <= 86, (
        f"_call_from_fastapi co_nlocals bloated: {code.co_nlocals}"
    )
    assert code.co_cellvars == (), (
        f"_call_from_fastapi gained cellvars: {code.co_cellvars}"
    )

    def _count_calls(pr_obj: cProfile.Profile, names: set[str]) -> int:
        st_any: Any = pstats.Stats(pr_obj)
        stats_dict: dict[Any, Any] = st_any.stats
        return sum(
            int(vals[1]) for (_, _, nm), vals in stats_dict.items() if nm in names
        )

    async def _run() -> None:
        app = build_realistic_app()
        get_db_session = _find_dep_by_name(app, "get_db_session")
        req_get = WORKLOAD_MANIFEST[0]
        req_post = next(r for r in WORKLOAD_MANIFEST if r.method == "POST")
        hdrs = [
            (b"authorization", b"Bearer bench-token-001"),
            (b"x-tenant-id", b"tenant-alpha"),
        ]
        post_body = json.dumps(req_post.json_body).encode()

        async def _fake_db_0arg() -> AsyncIterator[MockDBSession]:
            yield MockDBSession(session_id=1, tenant_id="tenant-alpha")

        app.dependency_overrides[get_db_session] = _fake_db_0arg

        for method, path, body in (
            (req_get.method, req_get.path, b""),
            (req_post.method, req_post.path, post_body),
        ):
            st0, _ = await _asgi_request(app, method, path, headers=hdrs, body=body)
            assert st0 == 200
            pr = cProfile.Profile()
            pr.enable()
            for _ in range(20):
                st, _ = await _asgi_request(app, method, path, headers=hdrs, body=body)
                assert st == 200
            pr.disable()
            assert _count_calls(pr, {"_execute_compiled_plan"}) == 20
            assert _count_calls(pr, {"_solve_dependant"}) == 0
            assert _count_calls(pr, {"get_dependant"}) == 0

    asyncio.run(_run())


def test_pr93_slice_c_lock7_gate2_diamond_order_uncached_bailout_and_cm_patch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock C7 (Gate-2 P0, P1, P2):
    1. [P0] Diamond/shared dep execution order when an earlier consumer is overridden
       by a 0-arg mock:
       - 401 vs 422 status parity when shared dep has a missing required Header.
       - Call order parity: ["ovr_first", "shared", "second"].
       - Generator LIFO teardown parity: shared exits BEFORE ovr_first.
       - Mid-request mutation visibility: ovr_first overriding dep_shared takes effect.
    2. [P1] Bailout with uncached descendant (`use_cache=False` leaf under cached parent)
       must NOT mark parent in `init_ovr_verified`, so post-bailout override depending on
       parent re-runs leaf (`leaf_calls == 2`).
    3. [P2] Mid-request patching of `dep_models.asynccontextmanager`,
       `dep_utils.asynccontextmanager`, `dep_utils._asynccontextmanager_with_shielded_exit`,
       and `dep_models.contextmanager` inside step 0 must take effect on step 1's 0-arg
       generator override.
    """
    # 1. [P0] Diamond execution-order, 401-vs-422, LIFO teardown, and mutation parity
    order: list[str] = []

    def dep_shared_hdr(x_req: Annotated[str, Header()]) -> str:
        order.append("shared")
        return x_req

    def dep_first_hdr(s: Annotated[str, Depends(dep_shared_hdr)]) -> str:
        order.append("first")
        return f"F:{s}"

    def dep_second_hdr(s: Annotated[str, Depends(dep_shared_hdr)]) -> str:
        order.append("second")
        return f"S:{s}"

    def ovr_first_401() -> str:
        order.append("ovr_first_401")
        raise HTTPException(status_code=401, detail="denied")

    def ovr_first_ok() -> str:
        order.append("ovr_first")
        return "OF"

    app_d = FastAPI()

    @app_d.get("/diamond-order")
    async def ep_diam_order(
        a: Annotated[str, Depends(dep_first_hdr)],
        b: Annotated[str, Depends(dep_second_hdr)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    # Yield LIFO variant
    y_order: list[str] = []

    async def y_shared() -> AsyncIterator[str]:
        y_order.append("enter:shared")
        try:
            yield "YS"
        finally:
            y_order.append("exit:shared")

    async def y_first(s: Annotated[str, Depends(y_shared)]) -> str:
        return f"F:{s}"

    async def y_second(s: Annotated[str, Depends(y_shared)]) -> str:
        y_order.append("second")
        return f"S:{s}"

    async def ovr_y_first() -> AsyncIterator[str]:
        y_order.append("enter:ovr_first")
        try:
            yield "OYF"
        finally:
            y_order.append("exit:ovr_first")

    @app_d.get("/diamond-yield")
    async def ep_diam_yield(
        a: Annotated[str, Depends(y_first)],
        b: Annotated[str, Depends(y_second)],
    ) -> dict[str, str]:
        y_order.append("ep")
        return {"a": a, "b": b}

    # Mutation variant
    def mut_shared() -> str:
        return "live-shared"

    def mut_first(s: Annotated[str, Depends(mut_shared)]) -> str:
        return f"F:{s}"

    def mut_second(s: Annotated[str, Depends(mut_shared)]) -> str:
        return f"S:{s}"

    def ovr_mut_first() -> str:
        app_d.dependency_overrides[mut_shared] = lambda: "mock-shared"
        return "OMF"

    @app_d.get("/diamond-mut")
    async def ep_diam_mut(
        a: Annotated[str, Depends(mut_first)],
        b: Annotated[str, Depends(mut_second)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    with TestClient(app_d, raise_server_exceptions=True) as client:
        # Warm compiled plans
        assert client.get("/diamond-order", headers={"x-req": "v0"}).json() == {
            "a": "F:v0",
            "b": "S:v0",
        }
        assert client.get("/diamond-yield").json() == {"a": "F:YS", "b": "S:YS"}
        assert client.get("/diamond-mut").json() == {
            "a": "F:live-shared",
            "b": "S:live-shared",
        }

        # 1a. 401 (NOT 422!) when x-req header is missing
        order.clear()
        app_d.dependency_overrides = {dep_first_hdr: ovr_first_401}
        r_401 = client.get("/diamond-order")
        assert r_401.status_code == 401 and r_401.json() == {"detail": "denied"}
        assert order == ["ovr_first_401"]

        # 1b. Call order: ovr_first BEFORE shared BEFORE second
        order.clear()
        app_d.dependency_overrides = {dep_first_hdr: ovr_first_ok}
        r_ok = client.get("/diamond-order", headers={"x-req": "v1"})
        assert r_ok.status_code == 200 and r_ok.json() == {"a": "OF", "b": "S:v1"}
        assert order == ["ovr_first", "shared", "second"]

        # 1c. LIFO yield teardown: enter ovr_first -> enter shared -> second -> ep -> exit shared -> exit ovr_first
        y_order.clear()
        app_d.dependency_overrides = {y_first: ovr_y_first}
        r_y = client.get("/diamond-yield")
        assert r_y.status_code == 200 and r_y.json() == {"a": "OYF", "b": "S:YS"}
        assert y_order == [
            "enter:ovr_first",
            "enter:shared",
            "second",
            "ep",
            "exit:shared",
            "exit:ovr_first",
        ]

        # 1d. Mid-request mutation: ovr_mut_first overrides mut_shared BEFORE mut_second runs
        app_d.dependency_overrides = {mut_first: ovr_mut_first}
        r_m = client.get("/diamond-mut")
        assert r_m.status_code == 200 and r_m.json() == {
            "a": "OMF",
            "b": "S:mock-shared",
        }

    # 2. [P1] Uncached descendant under cached parent must NOT be marked ovr_verified on bailout
    leaf_calls = 0

    def leaf() -> int:
        nonlocal leaf_calls
        leaf_calls += 1
        return leaf_calls

    def parent(x: Annotated[int, Depends(leaf, use_cache=False)]) -> int:
        return x

    def dep_other() -> str:
        return "orig"

    def dep_after() -> int:
        return 0

    def ovr_after(p2: Annotated[int, Depends(parent)]) -> int:
        return p2

    def mutator(request: Request) -> str:
        request.app.dependency_overrides[dep_after] = ovr_after
        return "mut"

    app_u = FastAPI()

    @app_u.get("/uncached-bailout")
    async def ep_uncached(
        o: Annotated[str, Depends(dep_other)],
        p1: Annotated[int, Depends(parent)],
        m: Annotated[str, Depends(mutator)],
        a: Annotated[int, Depends(dep_after)],
    ) -> dict[str, Any]:
        return {"o": o, "p1": p1, "a": a, "leaf_calls": leaf_calls}

    with TestClient(app_u, raise_server_exceptions=True) as client:
        # Warm compiled plan without mutator triggering override mismatch
        leaf_calls = 0
        app_u.dependency_overrides = {}
        r_w = client.get("/uncached-bailout")
        assert r_w.status_code == 200
        # Now run with dep_other overridden (0-arg) so compiled plan runs until mutator bails out
        leaf_calls = 0
        app_u.dependency_overrides = {dep_other: lambda: "ovr0"}
        r_u = client.get("/uncached-bailout")
        assert r_u.status_code == 200
        # parent itself has use_cache=True (returns cached 1), while its
        # use_cache=False child leaf MUST still execute twice (leaf_calls == 2)!
        assert r_u.json() == {"o": "ovr0", "p1": 1, "a": 1, "leaf_calls": 2}

    # 3. [P2] Mid-request patching of CM decorators in dep_0 must take effect on dep_1 0-arg gen override
    acm_hits = 0
    shield_hits = 0
    cm_hits = 0
    from fastapi.concurrency import (
        _asynccontextmanager_with_shielded_exit as orig_shield,
    )

    orig_mod_acm = dep_models.asynccontextmanager
    orig_mod_cm = dep_models.contextmanager

    def _spy_mod_acm(fn: Any) -> Any:
        nonlocal acm_hits
        acm_hits += 1
        return orig_mod_acm(fn)

    def _spy_shield(cm: Any, scope: Any) -> Any:
        nonlocal shield_hits
        shield_hits += 1
        return orig_shield(cm, scope)

    def _spy_mod_cm(fn: Any) -> Any:
        nonlocal cm_hits
        cm_hits += 1
        return orig_mod_cm(fn)

    patch_mode = ""

    def dep_patcher() -> str:
        if patch_mode == "acm":
            mp_cm.setattr(dep_models, "asynccontextmanager", _spy_mod_acm)
        elif patch_mode == "shield":
            mp_cm.setattr(
                dep_utils, "_asynccontextmanager_with_shielded_exit", _spy_shield
            )
        elif patch_mode == "cm":
            mp_cm.setattr(dep_models, "contextmanager", _spy_mod_cm)
        return "patched"

    def dep_gen_slot() -> str:
        return "orig"

    async def ovr_agen_1() -> AsyncIterator[str]:
        yield "agen1"

    def ovr_sgen_1() -> Iterator[str]:
        yield "sgen1"

    app_cm = FastAPI()

    @app_cm.get("/cm-mid")
    async def ep_cm(
        p: Annotated[str, Depends(dep_patcher)],
        g: Annotated[str, Depends(dep_gen_slot)],
    ) -> dict[str, str]:
        return {"p": p, "g": g}

    with TestClient(app_cm, raise_server_exceptions=True) as client:
        # Warm compiled plan
        patch_mode = ""
        assert client.get("/cm-mid").json() == {"p": "patched", "g": "orig"}

        app_cm.dependency_overrides = {dep_gen_slot: ovr_agen_1}
        patch_mode = "acm"
        acm_hits = 0
        with monkeypatch.context() as mp_cm:
            assert client.get("/cm-mid").json() == {"p": "patched", "g": "agen1"}
        assert acm_hits >= 1

        patch_mode = "shield"
        shield_hits = 0
        with monkeypatch.context() as mp_cm:
            assert client.get("/cm-mid").json() == {"p": "patched", "g": "agen1"}
        assert shield_hits >= 1

        app_cm.dependency_overrides = {dep_gen_slot: ovr_sgen_1}
        patch_mode = "cm"
        cm_hits = 0
        with monkeypatch.context() as mp_cm:
            assert client.get("/cm-mid").json() == {"p": "patched", "g": "sgen1"}
        assert cm_hits >= 1


def test_pr93_slice_c_lock8_inplace_ovr_mutation_and_path_param_patch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock C8 (4-Pillar Audit #2 [P1] + #3 [P2] Slice C part):
    1. Mid-request in-place mutation of a later 0-arg override (`__code__` +
       `__defaults__` + `__annotations__`) inside an earlier step must trigger
       bailout and inject the mutated query param rather than leaking raw FieldInfo.
    2. Mid-request attachment of `__signature__` on a later 0-arg override must
       trigger bailout and validate the new required query param (422 when missing).
    3. Mid-request monkeypatching of `dep_utils.get_dependant` inside step 0 must
       trigger bailout so step 1 runs through the patched `get_dependant`.
    4. Monkeypatching `dep_utils.get_path_param_names` on a brace-free path
       (`/synthetic`) with a Slice C 0-arg override must NOT bypass the patch.
    """

    # 1. In-place __code__ / __defaults__ / __annotations__ mutation of ovr_b by ovr_a
    def dep_a() -> str:
        return "orig-a"

    def dep_b() -> str:
        return "orig-b"

    def new_b(q: str = Query("default")) -> str:
        return f"mut:{q}"

    def ovr_b() -> str:
        return "0arg-b"

    def ovr_a() -> str:
        ovr_b.__code__ = new_b.__code__
        ovr_b.__defaults__ = new_b.__defaults__
        ovr_b.__annotations__ = new_b.__annotations__
        return "A"

    app = FastAPI()

    @app.get("/inplace-code")
    async def ep_inplace_code(
        a: Annotated[str, Depends(dep_a)],
        b: Annotated[str, Depends(dep_b)],
    ) -> dict[str, Any]:
        return {"a": a, "b": repr(b) if not isinstance(b, str) else b}

    # 2. In-place __signature__ attachment on ovr_b2 by ovr_a2
    def dep_a2() -> str:
        return "orig-a2"

    def dep_b2() -> str:
        return "orig-b2"

    def ovr_b2() -> str:
        return "0arg-b2"

    def ovr_a2() -> str:
        ovr_b2_any: Any = ovr_b2
        ovr_b2_any.__signature__ = inspect.signature(lambda req_q: req_q)
        return "A2"

    @app.get("/inplace-sig")
    async def ep_inplace_sig(
        a: Annotated[str, Depends(dep_a2)],
        b: Annotated[str, Depends(dep_b2)],
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    # 3. Mid-request get_dependant monkeypatch in step 0 before step 1 0-arg override
    gd_hits = 0
    orig_gd = dep_utils.get_dependant

    def _spy_gd(*args: Any, **kwargs: Any) -> Any:
        nonlocal gd_hits
        gd_hits += 1
        return orig_gd(*args, **kwargs)

    def dep_patch_gd() -> str:
        mp_gd.setattr(dep_utils, "get_dependant", _spy_gd)
        return "P"

    def dep_after_gd() -> str:
        return "orig-after"

    @app.get("/mid-gd")
    async def ep_mid_gd(
        p: Annotated[str, Depends(dep_patch_gd)],
        a: Annotated[str, Depends(dep_after_gd)],
    ) -> dict[str, str]:
        return {"p": p, "a": a}

    # 4. Brace-free path (/synthetic) with patched get_path_param_names
    def dep_syn() -> str:
        return "orig-syn"

    @app.get("/synthetic")
    async def ep_syn(s: Annotated[str, Depends(dep_syn)]) -> dict[str, str]:
        return {"s": s}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Warm compiled plans on all routes
        assert client.get("/inplace-code").json() == {"a": "orig-a", "b": "orig-b"}
        assert client.get("/inplace-sig").json() == {"a": "orig-a2", "b": "orig-b2"}
        with monkeypatch.context() as mp_gd:
            assert client.get("/mid-gd").json() == {"p": "P", "a": "orig-after"}
        assert client.get("/synthetic").json() == {"s": "orig-syn"}

        # 1. ovr_a mutates ovr_b.__code__ in place -> must bail out & inject ?q=hello
        app.dependency_overrides = {dep_a: ovr_a, dep_b: ovr_b}
        r1 = client.get("/inplace-code?q=hello")
        assert r1.status_code == 200
        assert r1.json() == {"a": "A", "b": "mut:hello"}

        # 2. ovr_a2 attaches __signature__ with required req_q -> must return 422
        app.dependency_overrides = {dep_a2: ovr_a2, dep_b2: ovr_b2}
        r2 = client.get("/inplace-sig")
        assert r2.status_code == 422

        # 3. dep_patch_gd monkeypatches dep_utils.get_dependant -> step 1 must invoke spy
        app.dependency_overrides = {dep_after_gd: lambda: "mock-after"}
        gd_hits = 0
        with monkeypatch.context() as mp_gd:
            r3 = client.get("/mid-gd")
            assert r3.status_code == 200
            assert r3.json() == {"p": "P", "a": "mock-after"}
        assert gd_hits >= 1

        # 4. Brace-free path /synthetic + monkeypatched get_path_param_names
        #    Note: Slice C must fall back (not skip get_path_param_names on /synthetic).
        #    Here we also verify _resolve_compiled_plan_0arg_overrides returns None!
        from fastapi.utils import get_path_param_names as orig_gppn

        gppn_calls: list[str] = []

        def _spy_gppn(path_str: str) -> set[str]:
            gppn_calls.append(path_str)
            return orig_gppn(path_str)

        app.dependency_overrides = {dep_syn: lambda: "mock-syn"}
        syn_route = next(
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/synthetic"
        )
        syn_plan = syn_route.dependant._runtime_cache
        assert syn_plan is not None and syn_plan.solve_plan is not None
        with monkeypatch.context() as mp_pp:
            mp_pp.setattr(dep_utils, "get_path_param_names", _spy_gppn)
            assert (
                dep_utils._resolve_compiled_plan_0arg_overrides(
                    app.dependency_overrides, syn_plan.solve_plan
                )
                is None
            )
            r4 = client.get("/synthetic")
            assert r4.status_code == 200 and r4.json() == {"s": "mock-syn"}
