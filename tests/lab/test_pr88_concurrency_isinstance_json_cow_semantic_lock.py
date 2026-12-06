"""PR #88 Step 0 Semantic Lock: _prepare_request_async_gen_batch, hot isinstance guards, & JSON COW/list short-circuit."""

import abc
import asyncio
import cProfile
import datetime
import gc
import json
import uuid
import weakref
from collections.abc import AsyncIterator, MutableMapping
from decimal import Decimal
from typing import Annotated, Any

import anyio
import pytest
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi import encoders as fastapi_encoders
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel
from starlette.testclient import TestClient


class _OutModel(BaseModel):
    id: int
    name: str


class _ModelAndResponse(BaseModel, Response):
    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}
    id: int = 1

    def __init__(self, **data: Any) -> None:
        BaseModel.__init__(self, **data)
        Response.__init__(
            self,
            content=f"dual-{self.id}".encode(),
            status_code=202,
            media_type="text/plain",
        )


class _ModelAndSSE(ServerSentEvent):
    id_num: int = 1


def _http_scope(
    method: str,
    path: str,
    query: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query,
        "headers": headers or [],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
        "root_path": "",
    }


async def _call_asgi(
    app: FastAPI,
    scope: dict[str, Any],
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []
    body_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Future()
        return {"type": "http.disconnect"}

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
            resp_headers = list(msg.get("headers", []))
        elif mtype == "http.response.body":
            body = msg.get("body", b"")
            if body:
                chunks.append(body)

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


async def _call_asgi_anyio(
    app: FastAPI,
    scope: dict[str, Any],
) -> tuple[int, bytes]:
    status = 0
    chunks: list[bytes] = []
    never_ev = anyio.Event()
    body_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await never_ev.wait()
        return {"type": "http.disconnect"}

    async def send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
        elif mtype == "http.response.body":
            body = msg.get("body", b"")
            if body:
                chunks.append(body)

    await app(scope, receive, send)
    return status, b"".join(chunks)


def test_pr88_hot_isinstance_guard_parity() -> None:
    """Lock #1: Response/BaseModel dispatch, SSE mixed BaseModel+ServerSentEvent, & kw-only/pos tuple parity."""
    app = FastAPI()

    class _CustomResp(Response):
        media_type = "text/plain"

    @app.get("/resp-or-model/{mode}", response_model=_OutModel)
    async def ep_resp_or_model(mode: str) -> Any:
        if mode == "model":
            return _OutModel(id=1, name="ok")
        if mode == "json-resp":
            return JSONResponse({"custom": True}, status_code=201)
        if mode == "custom-resp":
            return _CustomResp(content=b"raw-text", status_code=202)
        return {"id": 2, "name": "dict"}

    @app.get("/kw-only", response_model=_OutModel)
    async def ep_kw_only(*, x: int = 5) -> _OutModel:
        return _OutModel(id=x, name="kw")

    @app.get("/sse-mixed", response_class=EventSourceResponse)
    async def ep_sse_mixed() -> AsyncIterator[Any]:
        yield _OutModel(id=1, name="m1")
        yield ServerSentEvent(data=_OutModel(id=2, name="m2"), event="ev", id="id2")
        yield {"id": 3, "name": "d3"}

    @app.get("/sse-typed-mixed", response_class=EventSourceResponse)
    async def ep_sse_typed_mixed() -> AsyncIterator[_OutModel]:
        yield _OutModel(id=10, name="typed1")
        sse_wrap: Any = ServerSentEvent(
            data=_OutModel(id=11, name="typed2"), event="custom", id="i11"
        )
        yield sse_wrap
        yield _OutModel(id=12, name="typed3")

    with TestClient(app) as client:
        for _ in range(2):
            r1 = client.get("/resp-or-model/model")
            assert r1.status_code == 200 and r1.json() == {"id": 1, "name": "ok"}

            r2 = client.get("/resp-or-model/json-resp")
            assert r2.status_code == 201 and r2.json() == {"custom": True}

            r3 = client.get("/resp-or-model/custom-resp")
            assert r3.status_code == 202 and r3.text == "raw-text"

            r4 = client.get("/resp-or-model/dict")
            assert r4.status_code == 200 and r4.json() == {"id": 2, "name": "dict"}

            rk = client.get("/kw-only?x=9")
            assert rk.status_code == 200 and rk.json() == {"id": 9, "name": "kw"}

            rs1 = client.get("/sse-mixed")
            assert rs1.status_code == 200
            assert 'data: {"id":1,"name":"m1"}\n\n' in rs1.text
            assert 'event: ev\ndata: {"id":2,"name":"m2"}\nid: id2\n\n' in rs1.text
            assert 'data: {"id":3,"name":"d3"}\n\n' in rs1.text

            rs2 = client.get("/sse-typed-mixed")
            assert rs2.status_code == 200
            assert 'data: {"id":10,"name":"typed1"}\n\n' in rs2.text
            assert (
                'event: custom\ndata: {"id":11,"name":"typed2"}\nid: i11\n\n'
                in rs2.text
            )
            assert 'data: {"id":12,"name":"typed3"}\n\n' in rs2.text


def test_pr88_prepare_request_async_gen_batch_lifecycle_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #2: Fresh task, nested CancelScope, Trio parity, WeakKeyDictionary/TaskState monkeypatches, & _remove GC."""
    import anyio._backends._asyncio as anyio_asyncio

    events: list[str] = []
    app = FastAPI()

    async def get_db() -> AsyncIterator[str]:
        events.append("db:enter")
        try:
            yield "db-conn"
        finally:
            events.append("db:exit")

    @app.get("/ok")
    async def ep_ok(db: Annotated[str, Depends(get_db)]) -> dict[str, str]:
        events.append("ep:ok")
        return {"db": db}

    @app.get("/err")
    async def ep_err(db: Annotated[str, Depends(get_db)]) -> dict[str, str]:
        _ = db
        events.append("ep:err")
        raise HTTPException(status_code=418, detail="teapot")

    async def _run_asyncio() -> None:
        # Warm up
        events.clear()
        st0, _, _ = await _call_asgi(app, _http_scope("GET", "/ok"))
        assert st0 == 200
        assert events == ["db:enter", "ep:ok", "db:exit"]

        # 1. Fresh asyncio.Task (task_state is None initially) -> normal & HTTPException
        async def _fresh_ok() -> int:
            sc = _http_scope("GET", "/ok")
            st, _, _ = await _call_asgi(app, sc)
            assert "fastapi_inner_astack" not in sc
            return st

        events.clear()
        assert await asyncio.create_task(_fresh_ok()) == 200
        assert events == ["db:enter", "ep:ok", "db:exit"]

        async def _fresh_err() -> int:
            sc = _http_scope("GET", "/err")
            st, _, _ = await _call_asgi(app, sc)
            assert "fastapi_inner_astack" not in sc
            return st

        events.clear()
        assert await asyncio.create_task(_fresh_err()) == 418
        assert events == ["db:enter", "ep:err", "db:exit"]

        # 2. Nested inside existing anyio.CancelScope (pre-existing TaskState)
        async def _nested_scope() -> int:
            res_st = 0
            with anyio.CancelScope() as outer:
                assert outer is not None
                sc = _http_scope("GET", "/ok")
                st, _, _ = await _call_asgi(app, sc)
                assert not outer.cancel_called
                res_st = st
            return res_st

        events.clear()
        assert await asyncio.create_task(_nested_scope()) == 200
        assert events == ["db:enter", "ep:ok", "db:exit"]

        # 3. WeakKeyDictionary.__setitem__ monkeypatch MUST be honored on fresh tasks
        wkd_set_hits = 0
        orig_wkd_set = weakref.WeakKeyDictionary.__setitem__

        def _spy_wkd_set(
            self: weakref.WeakKeyDictionary[Any, Any], k: Any, v: Any
        ) -> None:
            nonlocal wkd_set_hits
            wkd_set_hits += 1
            orig_wkd_set(self, k, v)

        with monkeypatch.context() as mp:
            mp.setattr(weakref.WeakKeyDictionary, "__setitem__", _spy_wkd_set)
            assert await asyncio.create_task(_fresh_ok()) == 200
            assert wkd_set_hits >= 1

        # 4. TaskState.__init__ monkeypatch MUST be honored on fresh tasks
        ts_init_hits = 0
        orig_ts_init = anyio_asyncio.TaskState.__init__

        def _spy_ts_init(self: Any, *args: Any, **kwargs: Any) -> None:
            nonlocal ts_init_hits
            ts_init_hits += 1
            orig_ts_init(self, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(anyio_asyncio.TaskState, "__init__", _spy_ts_init)
            assert await asyncio.create_task(_fresh_ok()) == 200
            assert ts_init_hits >= 1

        # 5. Weakref _remove GC leak test across 150 distinct completed asyncio.Tasks
        gc.collect()
        gc.collect()
        base_task_states_len = len(anyio_asyncio._task_states)
        for _ in range(150):
            t = asyncio.create_task(_fresh_ok())
            assert await t == 200
            del t
        gc.collect()
        gc.collect()
        assert len(anyio_asyncio._task_states) <= base_task_states_len + 2

    asyncio.run(_run_asyncio())

    # 6. Trio backend parity
    async def _run_trio() -> None:
        events.clear()
        st, body = await _call_asgi_anyio(app, _http_scope("GET", "/ok"))
        assert st == 200 and json.loads(body) == {"db": "db-conn"}
        assert events == ["db:enter", "ep:ok", "db:exit"]

    anyio.run(_run_trio, backend="trio")


def test_pr88_json_cow_subdict_and_pure_list_short_circuit_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #3: Single-pass COW sub-dict, pure-list lv>3 short-circuit, allow_nan, dtoa floats, & ENCODERS_BY_TYPE."""
    app = FastAPI()
    sample_dt = datetime.datetime(2026, 12, 6, 8, 30, 0, tzinfo=datetime.UTC)
    sample_uid = uuid.UUID("12345678-1234-5678-1234-567812345678")

    payload_box: dict[str, Any] = {"value": None}

    @app.get("/dyn", response_model=None)
    async def ep_dyn() -> Any:
        return payload_box["value"]

    def _expected_bytes(obj: Any) -> bytes:
        return bytes(JSONResponse(jsonable_encoder(obj)).body)

    rich_payloads: list[Any] = [
        # LARGE_REPORT_DICT shape: top-level datetime + sub-dict with Decimal + 50 series with 12-float samples
        {
            "report_id": "rep-1",
            "generated_at": sample_dt,
            "summary": {
                "total_events": 250_000,
                "error_rate": Decimal("0.0012"),
                "whole_dec": Decimal("10"),
                "frac_zero_dec": Decimal("10.0"),
                "uid": sample_uid,
                "active_nodes": 64,
            },
            "series": [
                {
                    "name": f"metric-{i}",
                    "tags": {"env": "prod", "region": "us", "tier": str(i % 3)},
                    "samples": [float(i + j) * 0.5 for j in range(12)],
                }
                for i in range(50)
            ],
            "sci_floats": [1e20, 1e-5, -0.0, 0.125],
        },
        # list[dict] whose sub-dicts have rich types, _sa keys, non-str keys, and deep nesting
        [
            {
                "id": 1,
                "meta": {"ts": sample_dt, "rate": Decimal("0.25"), "uid": sample_uid},
                "nums": [1, 2, 3, Decimal("4.5")],
            },
            {
                "id": 2,
                "meta": {"_sa_instance_state": "drop-me", "ok": 1},
                "nums": [1, 2, Decimal("3.5")],
            },
            {
                "id": 3,
                "meta": {1: "int-key", "nested": {"k": sample_dt}},
                "nums": [1, Decimal("2.5")],
            },
            {
                "id": 4,
                "meta": {"plain": "yes"},
                "nums": [Decimal("1.5")],
            },
        ],
        # Pure-list edge cases for lengths 1, 2, 3, 4, 12 with non-pure element at EVERY position
        {
            "len1_0": [Decimal("1.1")],
            "len2_0": [Decimal("1.1"), 2],
            "len2_1": [1, Decimal("2.2")],
            "len3_0": [Decimal("1.1"), 2, 3],
            "len3_1": [1, Decimal("2.2"), 3],
            "len3_2": [1, 2, Decimal("3.3")],
            "len4_0": [Decimal("1.1"), 2, 3, 4],
            "len4_1": [1, Decimal("2.2"), 3, 4],
            "len4_2": [1, 2, Decimal("3.3"), 4],
            "len4_3": [1, 2, 3, Decimal("4.4")],
            "len12_last": [1.0] * 11 + [sample_dt],
            "len12_mid": [1.0] * 5 + [sample_uid] + [2.0] * 6,
            "sub_sa": {"_sa_hidden": 1, "visible": 2},
            "sub_int_key": {42: "answer"},
            "sub_deep": {"a": 1, "b": {"c": Decimal("9.5")}},
        },
    ]

    with TestClient(app, raise_server_exceptions=True) as client:
        for payload in rich_payloads:
            payload_box["value"] = payload
            resp = client.get("/dyn")
            assert resp.status_code == 200
            assert resp.content == _expected_bytes(payload)

        # allow_nan=False MUST raise ValueError for NaN / Inf at index 0, 1, 2, 3, 11 and inside sub-dicts
        for bad_nan in (
            {"arr": [float("nan")]},
            {"arr": [1.0, float("inf")]},
            {"arr": [1.0, 2.0, float("-inf")]},
            {"arr": [1.0, 2.0, 3.0, float("nan")]},
            {"arr": [1.0] * 11 + [float("nan")]},
            {"sub": {"x": Decimal("NaN")}},
            [{"sub": {"x": float("inf")}}],
        ):
            payload_box["value"] = bad_nan
            with pytest.raises(ValueError):
                client.get("/dyn")

        # Runtime ENCODERS_BY_TYPE mutation MUST be respected even inside sub-dicts
        orig_dec_enc = fastapi_encoders.ENCODERS_BY_TYPE[Decimal]
        with monkeypatch.context() as mp:
            mp.setitem(
                fastapi_encoders.ENCODERS_BY_TYPE,
                Decimal,
                lambda d: f"DEC:{d}",
            )
            p_mut = {
                "sub": {"rate": Decimal("0.5"), "ok": 1},
                "rows": [{"sub": {"rate": Decimal("1.5")}}],
            }
            payload_box["value"] = p_mut
            r_mut = client.get("/dyn")
            assert r_mut.status_code == 200
            assert r_mut.json() == {
                "sub": {"rate": "DEC:0.5", "ok": 1},
                "rows": [{"sub": {"rate": "DEC:1.5"}}],
            }
            assert fastapi_encoders.ENCODERS_BY_TYPE[Decimal] is not orig_dec_enc


def test_pr88_200_route_parity_and_gc_zero_cycles() -> None:
    """Lock #4: 200-route realistic parity for large-dict, products-dc, get_user, sse-events + 0 GC cycles."""
    from benchmarks.lab.bench_uvicorn_realistic import (
        _REQ_HEADERS,
        LARGE_REPORT_DICT,
        WORKLOAD_MANIFEST,
        build_realistic_app,
    )

    real_app = build_realistic_app()
    req_hdrs = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in _REQ_HEADERS.items()
    ]
    expected_large = JSONResponse(jsonable_encoder(LARGE_REPORT_DICT)).body

    with TestClient(real_app) as client:
        r_large = client.get("/api/v1/data/reports/large-dict", headers=_REQ_HEADERS)
        assert r_large.status_code == 200
        assert r_large.content == expected_large

        r_dc = client.get(
            "/api/v1/commerce/catalog/products-dc?limit=20", headers=_REQ_HEADERS
        )
        assert r_dc.status_code == 200 and len(r_dc.json()) == 20

        r_user = client.get(WORKLOAD_MANIFEST[0].path, headers=_REQ_HEADERS)
        assert r_user.status_code == 200

        r_sse = client.get("/api/v1/data/streams/sse-events", headers=_REQ_HEADERS)
        assert r_sse.status_code == 200 and "data: " in r_sse.text

        mem = client.get("/_bench/mem").json()
        assert mem["open_sessions"] == 0
        assert mem["open_audits"] == 0

    async def _run_gc() -> int:
        scopes = [
            _http_scope("GET", "/api/v1/data/reports/large-dict", b"", req_hdrs),
            _http_scope(
                "GET", "/api/v1/commerce/catalog/products-dc", b"limit=20", req_hdrs
            ),
            _http_scope("GET", WORKLOAD_MANIFEST[0].path, b"", req_hdrs),
            _http_scope("GET", "/api/v1/data/streams/sse-events", b"", req_hdrs),
        ]
        for _ in range(5):
            for sc in scopes:
                st, _, _ = await _call_asgi(real_app, dict(sc))
                assert st == 200
        gc.collect()
        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            for _ in range(50):
                for sc in scopes:
                    st, _, _ = await _call_asgi(real_app, dict(sc))
                    assert st == 200
            leaked = gc.collect()
        finally:
            if was_enabled:
                gc.enable()
        return leaked

    assert asyncio.run(_run_gc()) == 0


def test_pr88_structural_cprofile_lock() -> None:
    """Lock #5: Deterministic cProfile verification of Slices A-C (zero TaskState/WKD/Batch __init__ & 1x prepare on LARGE_REPORT_DICT)."""
    from fastapi.routing import _prepare_json_response_value

    from benchmarks.lab.bench_uvicorn_realistic import LARGE_REPORT_DICT

    # 1. Verify Slice B: zero TaskState.__init__, WeakKeyDictionary.__setitem__, _DirectAsyncGenBatch.__init__ on fresh Tasks
    app = FastAPI()

    async def get_db() -> AsyncIterator[str]:
        yield "db"

    @app.get("/y", response_model=_OutModel)
    async def ep_y(_db: Annotated[str, Depends(get_db)]) -> _OutModel:
        return _OutModel(id=1, name="y")

    async def _prof_fresh_tasks() -> dict[str, int]:
        st0, _, _ = await _call_asgi(app, _http_scope("GET", "/y"))
        assert st0 == 200
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(10):
            t = asyncio.create_task(_call_asgi(app, _http_scope("GET", "/y")))
            st, _, _ = await t
            assert st == 200
        pr.disable()
        hits: dict[str, int] = {}
        for entry in pr.getstats():
            c_obj = entry.code
            if not isinstance(c_obj, str):
                fn = c_obj.co_filename.replace("\\", "/")
                qual = f"{fn.rsplit('/', 1)[-1]}:{c_obj.co_name}"
                if qual in (
                    "_asyncio.py:__init__",
                    "weakref.py:__setitem__",
                    "concurrency.py:__init__",
                ):
                    hits[qual] = hits.get(qual, 0) + entry.callcount
        return hits

    task_hits = asyncio.run(_prof_fresh_tasks())
    assert task_hits.get("_asyncio.py:__init__", 0) == 0
    assert task_hits.get("weakref.py:__setitem__", 0) == 0
    assert task_hits.get("concurrency.py:__init__", 0) == 0

    # 2. Verify Slice C: LARGE_REPORT_DICT invokes _prepare_json_response_value only ONCE (zero recursive sub-dict rescan!)
    pr_json = cProfile.Profile()
    pr_json.enable()
    for _ in range(20):
        res = _prepare_json_response_value(LARGE_REPORT_DICT, 0, [None, None, False])
        assert res is not None
    pr_json.disable()
    prep_calls = sum(
        e.callcount
        for e in pr_json.getstats()
        if not isinstance(e.code, str)
        and e.code.co_name == "_prepare_json_response_value"
    )
    assert prep_calls == 20, f"Expected 20 top-level calls (1/req), got {prep_calls}"


def test_pr88_gate2_response_sse_guards_and_slice_c_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #6 (Gate-2): Response/ServerSentEvent monkeypatch guards & Slice C boundary parity."""
    import fastapi.routing as fastapi_routing

    # 1a. Dual BaseModel + Response warmed while fastapi.routing.Response is patched, then restored
    class _UnrelatedResponse:
        def __new__(cls, *args: Any, **kwargs: Any) -> Any:
            return Response(*args, **kwargs)

    app_dual_resp = FastAPI()

    @app_dual_resp.get("/dual", response_model=_ModelAndResponse)
    async def ep_dual(as_raw: bool = True) -> Any:
        if as_raw:
            return _ModelAndResponse(id=7)
        return {"id": 7}

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "Response", _UnrelatedResponse)
        # First request builds & caches _FusedAPIRouteApp while Response is patched
        st_warm, _, body_warm = asyncio.run(
            _call_asgi(app_dual_resp, _http_scope("GET", "/dual", b"as_raw=false"))
        )
        assert st_warm == 200
        assert json.loads(body_warm)["id"] == 7

    # After Response is restored, returning _ModelAndResponse MUST be handled as a Response (202, b"dual-7")
    st_dual, _, body_dual = asyncio.run(
        _call_asgi(app_dual_resp, _http_scope("GET", "/dual", b"as_raw=true"))
    )
    assert st_dual == 202, f"Expected 202 Response, got {st_dual} body={body_dual!r}"
    assert body_dual == b"dual-7"

    # 1b. Runtime monkeypatch of fastapi.routing.Response to ABC matching dict must NOT be bypassed
    seen_response_checks: list[type[Any]] = []

    class _SpyResponseMeta(abc.ABCMeta):
        def __instancecheck__(cls, instance: Any) -> bool:
            seen_response_checks.append(type(instance))
            return False

    class _SpyResponse(metaclass=_SpyResponseMeta):
        def __new__(cls, *args: Any, **kwargs: Any) -> Any:
            return Response(*args, **kwargs)

    app_dict = FastAPI()

    @app_dict.get("/d", response_model=None)
    async def ep_d() -> dict[str, int]:
        return {"ok": 1}

    # Warm up first under default Response
    st_d0, _, body_d0 = asyncio.run(_call_asgi(app_dict, _http_scope("GET", "/d")))
    assert st_d0 == 200 and json.loads(body_d0) == {"ok": 1}

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "Response", _SpyResponse)
        st_d1, _, body_d1 = asyncio.run(_call_asgi(app_dict, _http_scope("GET", "/d")))
        assert st_d1 == 200 and json.loads(body_d1) == {"ok": 1}
    assert dict in seen_response_checks, (
        f"_NON_RESPONSE_TYPES bypassed monkeypatched Response.__instancecheck__: {seen_response_checks}"
    )

    # 2a. Runtime monkeypatch of fastapi.routing.ServerSentEvent must NOT be bypassed on warmed SSE route
    seen_sse_checks: list[type[Any]] = []

    class _SpySSEMeta(abc.ABCMeta):
        def __instancecheck__(cls, instance: Any) -> bool:
            seen_sse_checks.append(type(instance))
            return False

    class _SpySSE(metaclass=_SpySSEMeta):
        pass

    app_sse = FastAPI()

    @app_sse.get("/sse-spy", response_class=EventSourceResponse)
    async def ep_sse_spy() -> AsyncIterator[_OutModel]:
        yield _OutModel(id=3, name="spy")

    st_s0, _, body_s0 = asyncio.run(_call_asgi(app_sse, _http_scope("GET", "/sse-spy")))
    assert st_s0 == 200 and b'"name":"spy"' in body_s0

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "ServerSentEvent", _SpySSE)
        st_s1, _, body_s1 = asyncio.run(
            _call_asgi(app_sse, _http_scope("GET", "/sse-spy"))
        )
        assert st_s1 == 200 and b'"name":"spy"' in body_s1
    assert _OutModel in seen_sse_checks, (
        f"_FastSSEItemSerializer bypassed monkeypatched ServerSentEvent.__instancecheck__: {seen_sse_checks}"
    )

    # 2b. Dual BaseModel + ServerSentEvent warmed under patched ServerSentEvent, then restored
    class _UnrelatedSSE:
        pass

    app_dual_sse = FastAPI()

    @app_dual_sse.get("/dual-sse", response_class=EventSourceResponse)
    async def ep_dual_sse(as_sse: bool = True) -> AsyncIterator[_ModelAndSSE]:
        if as_sse:
            yield _ModelAndSSE(raw_data="dual-sse-9", event="dual", id_num=9)
        else:
            yield _ModelAndSSE(raw_data="dual-sse-0", event="dual", id_num=0)

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "ServerSentEvent", _UnrelatedSSE)
        st_ds0, _, _ = asyncio.run(
            _call_asgi(app_dual_sse, _http_scope("GET", "/dual-sse", b"as_sse=false"))
        )
        assert st_ds0 == 200

    st_ds1, _, body_ds1 = asyncio.run(
        _call_asgi(app_dual_sse, _http_scope("GET", "/dual-sse", b"as_sse=true"))
    )
    assert st_ds1 == 200
    assert b"event: dual\r\ndata: dual-sse-9\r\n\r\n" == body_ds1 or (
        b"event: dual\ndata: dual-sse-9\n\n" == body_ds1
    ), f"Dual BaseModel+ServerSentEvent mis-serialized: {body_ds1!r}"

    # 3. Slice C boundary cases: Decimal special values, rich subclasses, BaseModel inside sub-dict, depth 30/31/32
    class _SubDecimal(Decimal):
        pass

    class _SubDatetime(datetime.datetime):
        pass

    class _SubUUID(uuid.UUID):
        pass

    app_bounds = FastAPI()

    @app_bounds.get("/sub-types", response_model=None)
    async def ep_sub_types() -> dict[str, Any]:
        return {
            "sub": {
                "d": _SubDecimal("3.25"),
                "dt": _SubDatetime(2026, 6, 1, 12, 0, 0),
                "u": _SubUUID("12345678-1234-5678-1234-567812345678"),
            },
            "rows": [
                {
                    "sub": {
                        "d": _SubDecimal("4.5"),
                        "dt": _SubDatetime(2026, 6, 2, 8, 30, 0),
                        "u": _SubUUID("12345678-1234-5678-1234-567812345679"),
                    }
                }
            ],
        }

    @app_bounds.get("/sub-model", response_model=None)
    async def ep_sub_model() -> dict[str, Any]:
        return {
            "meta": {"owner": _OutModel(id=11, name="alice")},
            "rows": [{"nested": {"item": _OutModel(id=12, name="bob")}}],
        }

    @app_bounds.get("/dec-special/{kind}", response_model=None)
    async def ep_dec_special(kind: str) -> dict[str, Any]:
        val = {
            "inf": Decimal("Infinity"),
            "ninf": Decimal("-Infinity"),
            "nan": Decimal("NaN"),
            "snan": Decimal("sNaN"),
        }[kind]
        return {"sub": {"x": val}}

    @app_bounds.get("/depth/{n}", response_model=None)
    async def ep_depth(n: int) -> dict[str, Any]:
        leaf: Any = [{"v": Decimal("1.5")}]
        cur: Any = leaf
        for _ in range(n):
            cur = {"child": cur}
        return {"root": cur}

    client = TestClient(app_bounds, raise_server_exceptions=False)

    # Subclasses in sub-dict & list[dict] match jsonable_encoder (NOT coerced as exact Decimal!)
    sub_expected = jsonable_encoder(
        {
            "sub": {
                "d": _SubDecimal("3.25"),
                "dt": _SubDatetime(2026, 6, 1, 12, 0, 0),
                "u": _SubUUID("12345678-1234-5678-1234-567812345678"),
            },
            "rows": [
                {
                    "sub": {
                        "d": _SubDecimal("4.5"),
                        "dt": _SubDatetime(2026, 6, 2, 8, 30, 0),
                        "u": _SubUUID("12345678-1234-5678-1234-567812345679"),
                    }
                }
            ],
        }
    )
    r_sub = client.get("/sub-types")
    assert r_sub.status_code == 200
    assert r_sub.json() == sub_expected
    assert r_sub.json()["sub"]["d"] == sub_expected["sub"]["d"]

    # BaseModel inside sub-dict with default and temporarily mutated ENCODERS_BY_TYPE
    r_mod = client.get("/sub-model")
    assert r_mod.status_code == 200
    assert r_mod.json() == {
        "meta": {"owner": {"id": 11, "name": "alice"}},
        "rows": [{"nested": {"item": {"id": 12, "name": "bob"}}}],
    }
    orig_dec_enc = fastapi_encoders.ENCODERS_BY_TYPE[Decimal]
    try:
        fastapi_encoders.ENCODERS_BY_TYPE[Decimal] = lambda v: f"DEC:{v}"
        r_mod2 = client.get("/sub-model")
        assert r_mod2.status_code == 200
        assert r_mod2.json() == r_mod.json()
    finally:
        fastapi_encoders.ENCODERS_BY_TYPE[Decimal] = orig_dec_enc

    # Decimal Infinity / -Infinity / NaN / sNaN match standard json.dumps(allow_nan=False) error behavior
    for kind in ("inf", "ninf", "nan", "snan"):
        r_sp = client.get(f"/dec-special/{kind}")
        assert r_sp.status_code == 500, (
            f"Expected 500 for Decimal({kind}), got {r_sp.status_code}"
        )

    # Depth 28, 29, 30, 31, 32 nested list[dict] parity with jsonable_encoder
    for depth_n in (28, 29, 30, 31, 32):
        r_dp = client.get(f"/depth/{depth_n}")
        assert r_dp.status_code == 200
        expected_leaf: Any = [{"v": 1.5}]
        expected_cur: Any = expected_leaf
        for _ in range(depth_n):
            expected_cur = {"child": expected_cur}
        assert r_dp.json() == {"root": expected_cur}

    # 4. deep-investigator [P1]: _is_pure_json_response_value MUST stay True on pure nested containers inside sub-dicts
    assert (
        fastapi_routing._is_pure_json_response_value({"outer": {"tags": ["a", "b"]}})
        is True
    )
    assert (
        fastapi_routing._is_pure_json_response_value([{"outer": {"nested": {"x": 1}}}])
        is True
    )
    assert (
        fastapi_routing._is_pure_json_response_value(
            [{"outer": {"tags": ["a", "b"], "inner": {"k": [1, 2, 3]}}}]
        )
        is True
    )
