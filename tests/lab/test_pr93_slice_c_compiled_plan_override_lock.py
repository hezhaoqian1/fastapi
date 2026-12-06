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
import gc
import inspect
import json
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import pytest
from fastapi import Depends, FastAPI, HTTPException, Security
from fastapi.dependencies import utils as dep_utils
from fastapi.responses import StreamingResponse
from fastapi.security import APIKeyHeader, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import BaseModel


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
