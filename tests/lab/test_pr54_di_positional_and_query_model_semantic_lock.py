import asyncio
import dataclasses
import functools
import gc
import inspect
import weakref
from collections.abc import AsyncGenerator, MutableMapping
from typing import Annotated, Any
from uuid import UUID

import anyio
import pytest
import starlette.datastructures as starlette_ds
from fastapi import (
    APIRouter,
    Cookie,
    Depends,
    FastAPI,
    Header,
    Path,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
)
from fastapi import routing as fastapi_routing
from fastapi._compat import ModelField
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from fastapi.security import SecurityScopes
from fastapi.telemetry import _api as telemetry_api
from fastapi.testclient import TestClient
from pydantic import (
    AfterValidator,
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    TypeAdapter,
    model_validator,
)
from starlette.convertors import Convertor, StringConvertor
from starlette.datastructures import Headers, QueryParams
from starlette.requests import HTTPConnection
from starlette.routing import Mount, Route


class _PaginationQuery(BaseModel):
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0)


class _TaggedQuery(BaseModel):
    limit: int = Field(default=10, ge=1, le=100)
    tags: list[str] = Field(default_factory=list)
    q: str = ""


class _StrictQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = 10


class _AllowExtraQuery(BaseModel):
    model_config = ConfigDict(extra="allow")
    limit: int = 10


class _AliasChoicesQuery(BaseModel):
    q: str = Field(default="none", validation_alias=AliasChoices("q", "query"))


class _ModelValidatedQuery(BaseModel):
    lo: int = 1
    hi: int = 10

    @model_validator(mode="after")
    def _check_range(self) -> "_ModelValidatedQuery":
        if self.lo > self.hi:
            raise ValueError("lo must be <= hi")
        return self


class _RequiredQueryModel(BaseModel):
    token: str
    limit: int = 10


class _ItemPayload(BaseModel):
    name: str
    qty: int = 1


def test_pr54_multi_source_positional_binding_and_signature_exclusions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    seen_scopes_ids: list[int] = []

    async def extract_auth(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        seen_scopes_ids.append(id(security_scopes.scopes))
        snapshot = list(security_scopes.scopes)
        security_scopes.scopes.append("mutated-should-not-leak")
        return {"auth": authorization, "scopes": snapshot}

    # Build a clean version for normal annotation order tests
    async def get_ctx_clean(
        principal: Annotated[dict[str, Any], Security(extract_auth)],
        pagination: Annotated[_PaginationQuery, Query()],
        x_tenant: Annotated[str, Header()] = "default-tenant",
    ) -> dict[str, Any]:
        return {
            "tenant": x_tenant,
            "principal": principal,
            "limit": pagination.limit,
            "offset": pagination.offset,
        }

    async def get_ctx_reordered(
        pagination: Annotated[_PaginationQuery, Query()],
        conn: HTTPConnection,
        principal: Annotated[dict[str, Any], Security(extract_auth, scopes=["read"])],
        x_tenant: Annotated[str, Header()] = "default-tenant",
    ) -> dict[str, Any]:
        return {
            "tenant": x_tenant,
            "principal": principal,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "path": conn.url.path,
        }

    @app.post("/combo/{item_id}")
    async def combo_ep(
        item_id: UUID,
        payload: _ItemPayload,
        ctx: Annotated[dict[str, Any], Depends(get_ctx_clean)],
        req: Request,
    ) -> dict[str, Any]:
        return {
            "item_id": str(item_id),
            "payload": payload.model_dump(),
            "ctx": ctx,
            "method": req.method,
        }

    @app.get("/reordered/{item_id}")
    async def reordered_ep(
        ctx: Annotated[dict[str, Any], Depends(get_ctx_reordered)],
        item_id: int,
    ) -> dict[str, Any]:
        return {"item_id": item_id, "ctx": ctx}

    # Signature exclusions: kw-only, pos-only, callable instance, functools.partial, __wrapped__
    async def kwonly_dep(
        *, x_a: Annotated[str, Header()] = "ka", sc: SecurityScopes
    ) -> dict[str, Any]:
        return {"x_a": x_a, "scopes": list(sc.scopes)}

    async def posonly_dep(
        x_a: Annotated[str, Header()] = "pa", /, x_b: Annotated[str, Header()] = "pb"
    ) -> str:
        return f"{x_a}:{x_b}"

    class _CallableDep:
        async def __call__(self, x_c: Annotated[str, Header()] = "call") -> str:
            return f"callable:{x_c}"

    async def _partial_target(
        prefix: str, x_p: Annotated[str, Header()] = "part"
    ) -> str:
        return f"{prefix}:{x_p}"

    partial_dep = functools.partial(_partial_target, "pre")

    async def wrapped_dep(x_w: Annotated[str, Header()] = "w") -> str:
        return f"orig:{x_w}"

    def _custom_sig_fn(a: str) -> str:
        return a

    wrapped_dep.__dict__["__signature__"] = inspect.signature(lambda x_w="custom": None)

    @app.get("/exclusions")
    async def exclusions_ep(
        kw: Annotated[dict[str, Any], Security(kwonly_dep, scopes=["s1"])],
        ci: Annotated[str, Depends(_CallableDep())],
        pt: Annotated[str, Depends(partial_dep)],
    ) -> dict[str, Any]:
        return {"kw": kw, "ci": ci, "pt": pt}

    @app.get("/posonly-error")
    async def posonly_ep(po: Annotated[str, Depends(posonly_dep)]) -> dict[str, str]:
        return {"po": po}

    # Runtime __code__ swap on positional step
    async def swappable_dep(x_s: Annotated[str, Header()] = "v1") -> str:
        return f"v1:{x_s}"

    async def _alt_code(x_s: Annotated[str, Header()] = "v1") -> str:
        return f"v2:{x_s}"

    @app.get("/swap")
    async def swap_ep(v: Annotated[str, Depends(swappable_dep)]) -> dict[str, str]:
        return {"v": v}

    _ = (_custom_sig_fn, wrapped_dep)

    client = TestClient(app)
    uid = "11111111-2222-3333-4444-555555555555"
    hdrs = {"Authorization": "Bearer t1", "X-Tenant": "acme"}

    r1 = client.post(
        f"/combo/{uid}?limit=5&offset=2",
        json={"name": "widget", "qty": 3},
        headers=hdrs,
    )
    assert r1.status_code == 200
    assert r1.json() == {
        "item_id": uid,
        "payload": {"name": "widget", "qty": 3},
        "ctx": {
            "tenant": "acme",
            "principal": {"auth": "Bearer t1", "scopes": []},
            "limit": 5,
            "offset": 2,
        },
        "method": "POST",
    }

    # Second call: SecurityScopes.scopes must be fresh & NOT contain "mutated-should-not-leak"
    r2 = client.get("/reordered/42", headers=hdrs)
    assert r2.status_code == 200
    assert r2.json() == {
        "item_id": 42,
        "ctx": {
            "tenant": "acme",
            "principal": {"auth": "Bearer t1", "scopes": ["read"]},
            "limit": 20,
            "offset": 0,
            "path": "/reordered/42",
        },
    }
    r3 = client.get("/reordered/43", headers=hdrs)
    assert r3.status_code == 200
    assert r3.json()["ctx"]["principal"]["scopes"] == ["read"]

    # Exclusions work identically (and pos-only MUST keep raising TypeError, never silently bind positionally!)
    rx = client.get(
        "/exclusions",
        headers={"X-A": "ha", "X-B": "hb", "X-C": "hc", "X-P": "hp"},
    )
    assert rx.status_code == 200
    assert rx.json() == {
        "kw": {"x_a": "ha", "scopes": ["s1"]},
        "ci": "callable:hc",
        "pt": "pre:hp",
    }
    with pytest.raises(TypeError, match="positional-only"):
        client.get("/posonly-error", headers={"X-A": "ha", "X-B": "hb"})

    # Runtime __code__ swap observed immediately
    assert client.get("/swap", headers={"X-S": "ok"}).json() == {"v": "v1:ok"}
    orig_code = swappable_dep.__code__
    try:
        swappable_dep.__code__ = _alt_code.__code__
        assert client.get("/swap", headers={"X-S": "ok"}).json() == {"v": "v2:ok"}
    finally:
        swappable_dep.__code__ = orig_code

    # SecurityScopes.__init__ monkeypatch observed cleanly
    init_hits: list[list[str]] = []
    orig_sc_init = SecurityScopes.__init__

    def spy_sc_init(self: SecurityScopes, scopes: list[str] | None = None) -> None:
        init_hits.append(list(scopes or []))
        orig_sc_init(self, scopes)

    with monkeypatch.context() as mp:
        mp.setattr(SecurityScopes, "__init__", spy_sc_init)
        r4 = client.get("/reordered/44", headers=hdrs)
        assert r4.status_code == 200
    assert init_hits == [["read"]]


def test_pr54_canonical_error_order_single_validator_and_bailout_parity() -> None:
    app = FastAPI()
    validator_hits: list[str] = []

    def _track_q(v: Any) -> Any:
        validator_hits.append(f"q:{v}")
        return v

    def _track_h(v: Any) -> Any:
        validator_hits.append(f"h:{v}")
        return v

    def _track_p(v: Any) -> Any:
        validator_hits.append(f"p:{v}")
        return v

    TrackedQInt = Annotated[int, BeforeValidator(_track_q)]
    TrackedHInt = Annotated[int, AfterValidator(_track_h)]
    TrackedPInt = Annotated[int, BeforeValidator(_track_p)]

    @app.post("/multi-err/{p_id}")
    async def multi_err_ep(
        body: _ItemPayload,
        c_val: Annotated[int, Cookie()],
        h_val: Annotated[TrackedHInt, Header()],
        q_val: Annotated[TrackedQInt, Query()],
        p_id: Annotated[TrackedPInt, Path()],
    ) -> dict[str, Any]:
        return {
            "p": p_id,
            "q": q_val,
            "h": h_val,
            "c": c_val,
            "b": body.model_dump(),
        }

    # Mid-request header mutation + override mutation + yield cleanup on sibling 422
    events: list[str] = []

    async def yield_outer() -> AsyncGenerator[str, None]:
        events.append("y:enter")
        try:
            yield "y"
        finally:
            events.append("y:exit")

    async def mutator_step(
        request: Request,
        y: Annotated[str, Depends(yield_outer)],
    ) -> str:
        events.append("mut:run")
        # Mutate scope headers so downstream header dep MUST see updated header
        request.scope["headers"] = [
            (k, v) for k, v in request.scope["headers"] if k != b"x-dyn"
        ] + [(b"x-dyn", b"from-mutator")]
        return y

    async def reader_step(
        m: Annotated[str, Depends(mutator_step)],
        x_dyn: Annotated[str, Header()] = "fallback",
    ) -> str:
        events.append(f"read:{x_dyn}")
        return f"{m}:{x_dyn}"

    @app.get("/header-mutate")
    async def header_mutate_ep(
        v: Annotated[str, Depends(reader_step)],
        must_be_int: Annotated[int, Query()] = 1,
    ) -> dict[str, Any]:
        return {"v": v, "n": must_be_int}

    # Override mutation mid-plan (both in-place and dict rebind)
    app_ov = FastAPI()

    async def leaf_dep() -> str:
        return "orig-leaf"

    async def ov_leaf() -> str:
        return "overridden-leaf"

    async def rebind_leaf() -> str:
        return "rebound-leaf"

    async def trigger_inplace(request: Request) -> str:
        request.app.dependency_overrides[leaf_dep] = ov_leaf
        return "t1"

    async def trigger_rebind(request: Request) -> str:
        request.app.dependency_overrides = {leaf_dep: rebind_leaf}
        return "t2"

    @app_ov.get("/ov-inplace")
    async def ov_inplace_ep(
        _t: Annotated[str, Depends(trigger_inplace)],
        leaf: Annotated[str, Depends(leaf_dep)],
    ) -> dict[str, str]:
        return {"leaf": leaf}

    @app_ov.get("/ov-rebind")
    async def ov_rebind_ep(
        _t: Annotated[str, Depends(trigger_rebind)],
        leaf: Annotated[str, Depends(leaf_dep)],
    ) -> dict[str, str]:
        return {"leaf": leaf}

    client = TestClient(app)
    # Warm valid request
    validator_hits.clear()
    ok = client.post(
        "/multi-err/7?q_val=8",
        json={"name": "ok"},
        headers={"x-unused": "1", "h-val": "9", "cookie": "c_val=10"},
    )
    assert ok.status_code == 200
    assert validator_hits == ["p:7", "q:8", "h:9"]

    # All 5 sources invalid: canonical order MUST be path -> query -> header -> cookie -> body
    # and each validator MUST be invoked at most once!
    validator_hits.clear()
    bad = client.post(
        "/multi-err/badp?q_val=badq",
        json={"qty": "badb"},
        headers={"h-val": "badh", "cookie": "c_val=badc"},
    )
    assert bad.status_code == 422
    locs = [e["loc"][0] for e in bad.json()["detail"]]
    assert locs[:4] == ["path", "query", "header", "cookie"]
    assert locs[4] == "body"
    assert validator_hits.count("p:badp") == 1
    assert validator_hits.count("q:badq") == 1

    # Mid-request header mutation observed even after warm compiled plan
    events.clear()
    rm1 = client.get("/header-mutate", headers={"x-dyn": "initial"})
    assert rm1.status_code == 200
    assert rm1.json() == {"v": "y:from-mutator", "n": 1}
    assert events == ["y:enter", "mut:run", "read:from-mutator", "y:exit"]

    # Validation error in root still unwinds yield dep in LIFO order
    events.clear()
    rm_err = client.get("/header-mutate?must_be_int=nope", headers={"x-dyn": "init"})
    assert rm_err.status_code == 422
    assert events == ["y:enter", "mut:run", "read:from-mutator", "y:exit"]

    # Mid-plan overrides mutation (in-place and dict rebind)
    client_ov = TestClient(app_ov)
    assert client_ov.get("/ov-inplace").json() == {"leaf": "overridden-leaf"}
    app_ov.dependency_overrides.clear()
    assert client_ov.get("/ov-rebind").json() == {"leaf": "rebound-leaf"}


def test_pr54_root_positional_bypass_guards_and_zero_refcycles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def auth_dep(
        sc: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> str:
        return f"{authorization}:{','.join(sc.scopes)}"

    async def ctx_dep(
        auth: Annotated[str, Security(auth_dep, scopes=["r"])],
        pg: Annotated[_PaginationQuery, Query()],
        x_t: Annotated[str, Header()] = "t0",
    ) -> dict[str, Any]:
        return {"auth": auth, "limit": pg.limit, "t": x_t}

    @app.get("/pos-root/{item_id}")
    async def pos_root(
        item_id: int,
        ctx: Annotated[dict[str, Any], Depends(ctx_dep)],
    ) -> dict[str, Any]:
        return {"id": item_id, "ctx": ctx}

    @app.get("/sync-root/{item_id}")
    def sync_root(
        item_id: int,
        ctx: Annotated[dict[str, Any], Depends(ctx_dep)],
    ) -> dict[str, Any]:
        return {"id": item_id, "ctx": ctx}

    @app.websocket("/ws-root/{room}")
    async def ws_root(
        websocket: WebSocket,
        room: str,
        x_t: Annotated[str, Header()] = "wt",
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"room": room, "t": x_t})
        await websocket.close()

    client = TestClient(app)
    hdrs = {"Authorization": "Bearer abc", "X-T": "t1"}
    assert client.get("/pos-root/5?limit=7", headers=hdrs).json() == {
        "id": 5,
        "ctx": {"auth": "Bearer abc:r", "limit": 7, "t": "t1"},
    }
    assert client.get("/sync-root/6", headers=hdrs).json() == {
        "id": 6,
        "ctx": {"auth": "Bearer abc:r", "limit": 20, "t": "t1"},
    }
    with client.websocket_connect("/ws-root/lobby", headers={"X-T": "ws1"}) as ws:
        assert ws.receive_json() == {"room": "lobby", "t": "ws1"}

    # Monkeypatching routing.solve_dependencies & run_endpoint_function MUST be observed
    import fastapi.routing as routing_mod

    solve_hits: list[bool] = []
    orig_solve = routing_mod.solve_dependencies

    async def spy_solve(*args: Any, **kwargs: Any) -> Any:
        solve_hits.append(True)
        res = await orig_solve(*args, **kwargs)
        # Verify SolvedDependency dataclass & dataclasses.replace compatibility
        replaced = dataclasses.replace(res, values=dict(res.values))
        assert replaced.values == res.values
        return res

    with monkeypatch.context() as mp:
        mp.setattr(routing_mod, "solve_dependencies", spy_solve)
        assert client.get("/pos-root/8", headers=hdrs).status_code == 200
    assert len(solve_hits) == 1

    run_ep_hits: list[bool] = []
    orig_run_ep = routing_mod.run_endpoint_function

    async def spy_run_ep(*args: Any, **kwargs: Any) -> Any:
        run_ep_hits.append(True)
        return await orig_run_ep(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(routing_mod, "run_endpoint_function", spy_run_ep)
        assert client.get("/pos-root/9", headers=hdrs).status_code == 200
    assert len(run_ep_hits) == 1

    # 24-way concurrent isolation + zero reference cycles under gc.disable()
    async def _concurrent_and_gc() -> None:
        class _Token:
            pass

        tok_refs: list[weakref.ReferenceType[Any]] = []

        async def d_auth(
            sc: SecurityScopes,
            x_user: Annotated[str, Header()] = "anon",
        ) -> tuple[str, list[str]]:
            return x_user, list(sc.scopes)

        async def d_yield(
            auth: Annotated[tuple[str, list[str]], Security(d_auth, scopes=["iso"])],
            pg: Annotated[_PaginationQuery, Query()],
        ) -> AsyncGenerator[tuple[str, int, _Token], None]:
            t = _Token()
            tok_refs.append(weakref.ref(t))
            yield (auth[0], pg.limit, t)

        iso_app = FastAPI()

        @iso_app.get("/iso/{idx}")
        async def iso_ep(
            idx: int,
            item: Annotated[tuple[str, int, _Token], Depends(d_yield)],
        ) -> dict[str, Any]:
            return {"idx": idx, "user": item[0], "limit": item[1]}

        async def _call_one(i: int) -> dict[str, Any]:
            body_chunks: list[bytes] = []

            async def receive() -> dict[str, Any]:
                return {"type": "http.request", "body": b"", "more_body": False}

            async def send(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.body":
                    body_chunks.append(msg.get("body", b""))

            scope = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": f"/iso/{i}",
                "raw_path": f"/iso/{i}".encode(),
                "query_string": f"limit={i + 1}".encode(),
                "root_path": "",
                "headers": [
                    (b"host", b"testserver"),
                    (b"x-user", f"u{i}".encode()),
                ],
            }
            await iso_app(scope, receive, send)
            import json

            return json.loads(b"".join(body_chunks))

        # Warm plan
        assert await _call_one(0) == {"idx": 0, "user": "u0", "limit": 1}
        tok_refs.clear()

        gc.collect()
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            results = await asyncio.gather(*(_call_one(i) for i in range(24)))
            for i, res in enumerate(results):
                assert res == {"idx": i, "user": f"u{i}", "limit": i + 1}
            assert len(tok_refs) == 24
            assert all(r() is None for r in tok_refs)
        finally:
            if was_enabled:
                gc.enable()

    anyio.run(_concurrent_and_gc, backend="asyncio")


def test_pr54_query_model_spec_semantic_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/pg")
    async def ep_pg(
        request: Request,
        pg: Annotated[_PaginationQuery, Query()],
    ) -> dict[str, Any]:
        return {
            "limit": pg.limit,
            "offset": pg.offset,
            "has_cached_qp": "_query_params" in request.__dict__,
            "qp_limit": request.query_params.get("limit"),
        }

    @app.get("/tagged")
    async def ep_tagged(q: Annotated[_TaggedQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/strict")
    async def ep_strict(q: Annotated[_StrictQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/allow")
    async def ep_allow(q: Annotated[_AllowExtraQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/alias-choices")
    async def ep_alias(q: Annotated[_AliasChoicesQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/mval")
    async def ep_mval(q: Annotated[_ModelValidatedQuery, Query()]) -> dict[str, Any]:
        return q.model_dump()

    @app.get("/req")
    async def ep_req(q: Annotated[_RequiredQueryModel, Query()]) -> dict[str, Any]:
        return q.model_dump()

    client = TestClient(app)

    # Empty, non-empty, duplicate scalar (last wins), unrelated key, S7 _query_params
    r_empty = client.get("/pg")
    assert r_empty.status_code == 200
    assert r_empty.json()["limit"] == 20

    r_nonempty = client.get("/pg?limit=15&offset=3")
    assert r_nonempty.status_code == 200
    assert r_nonempty.json() == {
        "limit": 15,
        "offset": 3,
        "has_cached_qp": True,
        "qp_limit": "15",
    }

    # Duplicate scalar takes last value
    r_dup = client.get("/pg?limit=10&limit=25")
    assert r_dup.status_code == 200
    assert r_dup.json()["limit"] == 25

    # Unrelated key only -> defaults
    r_unrel = client.get("/pg?unrelated=foo")
    assert r_unrel.status_code == 200
    assert r_unrel.json()["limit"] == 20

    # ValidationError extras hydration parity (including extra & duplicate extras)
    r_err = client.get("/pg?limit=bad&extra=1&dup=a&dup=b")
    assert r_err.status_code == 422
    detail = r_err.json()["detail"][0]
    assert detail["loc"] == ["query", "limit"]
    assert detail["input"] == "bad"

    # Required query model missing with unrelated query param
    r_req_err = client.get("/req?unrelated=1")
    assert r_req_err.status_code == 422
    assert r_req_err.json()["detail"][0]["loc"] == ["query", "token"]
    assert r_req_err.json()["detail"][0]["input"] == {"unrelated": "1"}

    # Sequence field (single & repeated) + percent & plus decoding
    r_t1 = client.get("/tagged?tags=one&q=hello+world%20%26%20more")
    assert r_t1.status_code == 200
    assert r_t1.json() == {"limit": 10, "tags": ["one"], "q": "hello world & more"}

    r_t2 = client.get("/tagged?tags=a&tags=b&limit=5")
    assert r_t2.status_code == 200
    assert r_t2.json() == {"limit": 5, "tags": ["a", "b"], "q": ""}

    # extra="forbid" rejects extra params
    assert client.get("/strict?limit=5&extra=nope").status_code == 422
    assert client.get("/strict?limit=5").json() == {"limit": 5}

    # extra="allow" preserves extra params
    assert client.get("/allow?limit=5&extra=yes").json() == {
        "limit": 5,
        "extra": "yes",
    }

    # AliasChoices & model_validator
    assert client.get("/alias-choices?query=hi").json() == {"q": "hi"}
    assert client.get("/alias-choices?q=hello").json() == {"q": "hello"}
    assert client.get("/mval?lo=5&hi=2").status_code == 422
    assert client.get("/mval?lo=2&hi=5").json() == {"lo": 2, "hi": 5}

    # Monkeypatches: ModelField.validate, TypeAdapter.validate_python, parse_qsl, QueryParams
    mf_hits: list[str] = []
    orig_mf_val = ModelField.validate

    def spy_mf_val(self: ModelField, *args: Any, **kwargs: Any) -> Any:
        mf_hits.append(self.name)
        return orig_mf_val(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(ModelField, "validate", spy_mf_val)
        assert client.get("/pg?limit=12").json()["limit"] == 12
    assert "pg" in mf_hits

    ta_hits: list[bool] = []
    orig_ta_val = TypeAdapter.validate_python

    def spy_ta_val(self: Any, *args: Any, **kwargs: Any) -> Any:
        ta_hits.append(True)
        return orig_ta_val(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(TypeAdapter, "validate_python", spy_ta_val)
        assert client.get("/pg?limit=13").json()["limit"] == 13
    assert len(ta_hits) >= 1

    pq_hits: list[bool] = []
    orig_parse_qsl = starlette_ds.parse_qsl

    def spy_parse_qsl(*args: Any, **kwargs: Any) -> Any:
        pq_hits.append(True)
        return orig_parse_qsl(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_ds, "parse_qsl", spy_parse_qsl)
        assert client.get("/pg?limit=14").json()["limit"] == 14
    assert len(pq_hits) >= 1

    # Pre-populated custom request._query_params via custom APIRoute MUST be respected
    class _PresetQPRoute(APIRoute):
        def get_route_handler(self) -> Any:
            orig_handler = super().get_route_handler()

            async def _wrapped(request: Request) -> Response:
                request.__dict__["_query_params"] = QueryParams("limit=77&offset=4")
                return await orig_handler(request)

            return _wrapped

    app_mw = FastAPI()
    mw_router = APIRouter(route_class=_PresetQPRoute)

    @mw_router.get("/mw-pg")
    async def ep_mw_pg(pg: Annotated[_PaginationQuery, Query()]) -> dict[str, int]:
        return {"limit": pg.limit, "offset": pg.offset}

    app_mw.include_router(mw_router)
    assert TestClient(app_mw).get("/mw-pg?limit=1").json() == {
        "limit": 77,
        "offset": 4,
    }


def test_pr54_direct_single_param_dynamic_dispatch_semantic_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    # 1. Static before dynamic
    api = APIRouter(prefix="/api/v1")
    users = APIRouter(prefix="/users")

    @users.get("/me")
    async def get_me() -> dict[str, str]:
        return {"route": "static-me"}

    @users.get("/{user_id}")
    async def get_user(user_id: str) -> dict[str, str]:
        return {"route": "dyn-user-get", "id": user_id}

    @users.put("/{user_id}")
    async def put_user(user_id: str) -> dict[str, str]:
        return {"route": "dyn-user-put", "id": user_id}

    # 2. Dynamic before static (dynamic MUST win!)
    shadow = APIRouter(prefix="/shadow")

    @shadow.get("/{slug}")
    async def shadow_dyn(slug: str) -> dict[str, str]:
        return {"route": "shadow-dyn", "slug": slug}

    @shadow.get("/fixed")
    async def shadow_static() -> dict[str, str]:
        return {"route": "shadow-static"}

    # 3. Typed convertors & path convertor
    typed = APIRouter(prefix="/typed")

    @typed.get("/num/{n:int}")
    async def typed_int(n: int) -> dict[str, int]:
        return {"n": n}

    @typed.get("/files/{fp:path}")
    async def typed_path(fp: str) -> dict[str, str]:
        return {"fp": fp}

    # 4. Mount shadowing later dynamic route
    async def _mounted_app(scope: Any, receive: Any, send: Any) -> None:
        resp = Response(content=b'{"route":"mounted"}', media_type="application/json")
        await resp(scope, receive, send)

    api.include_router(users)
    api.include_router(shadow)
    api.include_router(typed)
    app.include_router(api)
    app.routes.append(Mount("/mnt", app=_mounted_app))

    @app.get("/mnt/{item}")
    async def after_mount(item: str) -> dict[str, str]:
        return {"route": "after-mount", "item": item}

    client = TestClient(app)

    # Static before dynamic
    assert client.get("/api/v1/users/me").json() == {"route": "static-me"}
    assert client.get("/api/v1/users/alice").json() == {
        "route": "dyn-user-get",
        "id": "alice",
    }
    assert client.put("/api/v1/users/bob").json() == {
        "route": "dyn-user-put",
        "id": "bob",
    }

    # 405 Method Not Allowed parity on same dynamic path (Starlette first-partial-match Allow)
    r405 = client.delete("/api/v1/users/alice")
    assert r405.status_code == 405
    allow_set = {m.strip() for m in r405.headers["allow"].split(",")}
    assert "GET" in allow_set

    # Trailing slash / empty segment must NOT match [^/]+; extra slash -> 404
    assert client.get("/api/v1/users/", follow_redirects=False).status_code == 404
    assert client.get("/api/v1/users/a/b").status_code == 404
    assert client.get("/api/v1/users/hello%20world").json() == {
        "route": "dyn-user-get",
        "id": "hello world",
    }

    # Dynamic before static
    assert client.get("/api/v1/shadow/fixed").json() == {
        "route": "shadow-dyn",
        "slug": "fixed",
    }

    # Typed convertors
    assert client.get("/api/v1/typed/num/123").json() == {"n": 123}
    assert client.get("/api/v1/typed/num/abc").status_code == 404
    assert client.get("/api/v1/typed/files/a/b/c.txt").json() == {"fp": "a/b/c.txt"}

    # Mount precedence
    assert client.get("/mnt/anything").json() == {"route": "mounted"}

    # StringConvertor.convert monkeypatch observed cleanly
    conv_hits: list[str] = []
    orig_conv = StringConvertor.convert

    def spy_conv(self: StringConvertor, value: str) -> str:
        conv_hits.append(value)
        return orig_conv(self, value)

    with monkeypatch.context() as mp:
        mp.setattr(StringConvertor, "convert", spy_conv)
        assert client.get("/api/v1/users/carol").json()["id"] == "carol"
    assert "carol" in conv_hits

    # Pre-existing scope["path_params"] merged without mutating original dict
    async def _test_scope_merge() -> None:
        outer_pp = {"org": "acme"}
        body_chunks: list[bytes] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg: MutableMapping[str, Any]) -> None:
            if msg["type"] == "http.response.body":
                body_chunks.append(msg.get("body", b""))

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/api/v1/users/dave",
            "raw_path": b"/api/v1/users/dave",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "path_params": outer_pp,
        }
        await app(scope, receive, send)
        assert outer_pp == {"org": "acme"}
        assert scope["path_params"] == {"org": "acme", "user_id": "dave"}

    anyio.run(_test_scope_merge, backend="asyncio")

    # Instance route.handle monkeypatch observed cleanly
    handle_hits: list[bool] = []
    target_route: APIRoute | None = None
    for r in users.routes:
        if (
            isinstance(r, APIRoute)
            and r.path == "/users/{user_id}"
            and r.methods is not None
            and "GET" in r.methods
        ):
            target_route = r
            break
    assert target_route is not None
    orig_handle = target_route.handle

    async def spy_handle(scope: Any, receive: Any, send: Any) -> None:
        handle_hits.append(True)
        await orig_handle(scope, receive, send)

    target_route.__dict__["handle"] = spy_handle
    try:
        assert client.get("/api/v1/users/eve").json()["id"] == "eve"
        assert len(handle_hits) == 1
    finally:
        del target_route.__dict__["handle"]


def test_pr54_fast_content_type_header_semantic_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.post("/strict-body")
    async def strict_body(item: _ItemPayload) -> dict[str, Any]:
        return item.model_dump()

    app_lax = FastAPI(strict_content_type=False)

    @app_lax.post("/lax-body")
    async def lax_body(item: _ItemPayload) -> dict[str, Any]:
        return item.model_dump()

    client = TestClient(app)
    client_lax = TestClient(app_lax)

    # Valid JSON, charset, +json suffix
    assert client.post(
        "/strict-body",
        content=b'{"name":"a","qty":2}',
        headers={"Content-Type": "application/json; charset=utf-8"},
    ).json() == {"name": "a", "qty": 2}
    assert client.post(
        "/strict-body",
        content=b'{"name":"b"}',
        headers={"Content-Type": "application/problem+json"},
    ).json() == {"name": "b", "qty": 1}

    # Missing content-type rejected under strict_content_type=True, accepted under False
    r_missing = client.post(
        "/strict-body", content=b'{"name":"c"}', headers={"Content-Type": ""}
    )
    assert r_missing.status_code == 422
    assert client_lax.post(
        "/lax-body", content=b'{"name":"c"}', headers={"Content-Type": ""}
    ).json() == {"name": "c", "qty": 1}

    # Pre-populated request._headers respected by custom APIRoute
    class _PresetHeadersRoute(APIRoute):
        def get_route_handler(self) -> Any:
            orig_handler = super().get_route_handler()

            async def _wrapped(request: Request) -> Response:
                request.__dict__["_headers"] = Headers(
                    {"content-type": "application/json", "host": "testserver"}
                )
                return await orig_handler(request)

            return _wrapped

    app_mw = FastAPI()
    ct_router = APIRouter(route_class=_PresetHeadersRoute)

    @ct_router.post("/mw-body")
    async def mw_body(item: _ItemPayload) -> dict[str, Any]:
        return item.model_dump()

    app_mw.include_router(ct_router)
    assert TestClient(app_mw).post(
        "/mw-body", content=b'{"name":"mw"}', headers={"Content-Type": "text/plain"}
    ).json() == {"name": "mw", "qty": 1}

    # Monkeypatched Headers.get observed cleanly
    hdr_hits: list[str] = []
    orig_headers_get = Headers.get

    def spy_headers_get(self: Headers, key: str, default: Any = None) -> Any:
        hdr_hits.append(key.lower())
        return orig_headers_get(self, key, default)

    with monkeypatch.context() as mp:
        mp.setattr(Headers, "get", spy_headers_get)
        assert client.post("/strict-body", json={"name": "mp"}).status_code == 200
    assert "content-type" in hdr_hits

    # Ensure dep_utils referenced so import is clean
    assert dep_utils.solve_dependencies is not None


class _ReqScalarQuery(BaseModel):
    token: str


class _UpperConvertor(Convertor[str]):
    regex = "[^/]+"

    def convert(self, value: str) -> str:
        return value.upper()

    def to_string(self, value: str) -> str:
        return value


def test_pr54_p1_1_mid_request_root_pos_guard_reverification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Dependency swapping endpoint.__code__ (reordered args & kw-only) mid-request
    app1 = FastAPI()
    swap_mode = "none"

    async def alt_reordered(b: str, a: int) -> dict[str, Any]:
        return {"a": a, "b": b, "from": "alt_reordered"}

    async def alt_kwonly(*, b: str, a: int) -> dict[str, Any]:
        return {"a": a, "b": b, "from": "alt_kwonly"}

    async def swap_dep() -> AsyncGenerator[str, None]:
        orig_code = ep_swap.__code__
        if swap_mode == "reordered":
            ep_swap.__code__ = alt_reordered.__code__
        elif swap_mode == "kwonly":
            ep_swap.__code__ = alt_kwonly.__code__
        try:
            yield "dep_val"
        finally:
            ep_swap.__code__ = orig_code

    @app1.get("/swap/{a}")
    async def ep_swap(
        a: int,
        b: Annotated[str, Depends(swap_dep)],
    ) -> dict[str, Any]:
        return {"a": a, "b": b, "from": "orig"}

    c1 = TestClient(app1)
    assert c1.get("/swap/42").json() == {"a": 42, "b": "dep_val", "from": "orig"}
    swap_mode = "reordered"
    assert c1.get("/swap/42").json() == {
        "a": 42,
        "b": "dep_val",
        "from": "alt_reordered",
    }
    swap_mode = "kwonly"
    assert c1.get("/swap/42").json() == {
        "a": 42,
        "b": "dep_val",
        "from": "alt_kwonly",
    }

    # 2. Yield dependency monkeypatching fastapi.routing.run_endpoint_function mid-request
    app2 = FastAPI()
    run_ep_hits: list[dict[str, Any]] = []
    orig_run_ep = fastapi_routing.run_endpoint_function

    async def spy_run_ep(
        *,
        dependant: Dependant,
        values: dict[str, Any],
        is_coroutine: bool,
    ) -> Any:
        run_ep_hits.append(dict(values))
        return await orig_run_ep(
            dependant=dependant, values=values, is_coroutine=is_coroutine
        )

    async def patch_run_ep_dep() -> AsyncGenerator[str, None]:
        with monkeypatch.context() as mp_run:
            mp_run.setattr(fastapi_routing, "run_endpoint_function", spy_run_ep)
            yield "ok"

    @app2.get("/run-ep/{a}")
    async def ep_run_ep(
        a: int,
        d: Annotated[str, Depends(patch_run_ep_dep)],
    ) -> dict[str, Any]:
        return {"a": a, "d": d}

    c2 = TestClient(app2)
    assert c2.get("/run-ep/2").json() == {"a": 2, "d": "ok"}
    assert run_ep_hits == [{"d": "ok", "a": 2}]

    # 3. Yield dependency activating telemetry mid-request MUST emit 'endpoint' span
    app3 = FastAPI()
    tel_ops: list[str] = []
    orig_op = fastapi_routing._operation

    def spy_op(*, name: str, function: Any = None, **kwargs: Any) -> Any:
        tel_ops.append(name)
        return orig_op(name=name, function=function, **kwargs)

    async def enable_tel_dep() -> AsyncGenerator[str, None]:
        telemetry_api._active_telemetry_count += 1
        try:
            yield "tel"
        finally:
            telemetry_api._active_telemetry_count -= 1

    @app3.get("/tel/{a}")
    async def ep_tel(
        a: int,
        d: Annotated[str, Depends(enable_tel_dep)],
    ) -> dict[str, Any]:
        return {"a": a, "d": d}

    c3 = TestClient(app3)
    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "_operation", spy_op)
        assert c3.get("/tel/9").json() == {"a": 9, "d": "tel"}
    assert "endpoint" in tel_ops


def test_pr54_p1_2_direct_single_param_runtime_param_convertors_mutation() -> None:
    app = FastAPI()

    @app.get("/api-conv/{name}")
    async def api_conv(name: str) -> dict[str, str]:
        return {"name": name}

    inc = APIRouter(prefix="/inc")

    @inc.get("/conv/{name}")
    async def inc_conv(name: str) -> dict[str, str]:
        return {"name": name}

    app.include_router(inc)

    async def st_ep(request: Request) -> Response:
        return JSONResponse({"name": request.path_params["name"]})

    st_route_in_place = Route("/st-conv1/{name}", st_ep, methods=["GET"])
    st_route_replace = Route("/st-conv2/{name}", st_ep, methods=["GET"])
    app.routes.append(st_route_in_place)
    app.routes.append(st_route_replace)

    client = TestClient(app)
    # Warm up direct_single_param_http dispatch state
    assert client.get("/api-conv/alice").json() == {"name": "alice"}
    assert client.get("/inc/conv/alice").json() == {"name": "alice"}
    assert client.get("/st-conv1/alice").json() == {"name": "alice"}
    assert client.get("/st-conv2/alice").json() == {"name": "alice"}

    # Mutate param_convertors in place and by replacement after warmup
    api_route = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/api-conv/{name}"
    )
    api_route.param_convertors["name"] = _UpperConvertor()
    st_route_in_place.param_convertors["name"] = _UpperConvertor()
    st_route_replace.param_convertors = {"name": _UpperConvertor()}

    # Mutate effective_context.param_convertors on the flattened included entry as well
    state = app.router._app_dispatch_state
    assert state is not None
    inc_entry = state.direct_single_param_http[("/inc/conv", "GET")][0]
    assert isinstance(inc_entry, fastapi_routing._FlattenedIncludedEntry)
    inc_entry.effective_context.param_convertors["name"] = _UpperConvertor()

    assert client.get("/api-conv/alice").json() == {"name": "ALICE"}
    assert client.get("/inc/conv/alice").json() == {"name": "ALICE"}
    assert client.get("/st-conv1/alice").json() == {"name": "ALICE"}
    assert client.get("/st-conv2/alice").json() == {"name": "ALICE"}


def test_pr54_p1_3_query_params_no_call_amplification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.post("/qb")
    async def ep_qb(q: int, item: _ItemPayload) -> dict[str, Any]:
        return {"q": q, "name": item.name}

    @app.get("/qh")
    async def ep_qh(
        q: Annotated[_PaginationQuery, Query()],
        x_h: Annotated[str, Header()],
    ) -> dict[str, Any]:
        return {"limit": q.limit, "h": x_h}

    @app.get("/rsq")
    async def ep_rsq(q: Annotated[_ReqScalarQuery, Query()]) -> dict[str, str]:
        return {"token": q.token}

    @app.get("/q1")
    async def ep_q1(q: int) -> dict[str, int]:
        return {"q": q}

    @app.get("/qm1")
    async def ep_qm1(q: Annotated[_PaginationQuery, Query()]) -> dict[str, int]:
        return {"limit": q.limit}

    client = TestClient(app)
    # Warm up compiled plans
    assert client.post("/qb?q=1", json={"name": "w"}).status_code == 200
    assert client.get("/qh?limit=5", headers={"x-h": "ok"}).status_code == 200
    assert client.get("/rsq?token=ok").status_code == 200
    assert client.get("/q1?q=3").status_code == 200
    assert client.get("/qm1?limit=5").status_code == 200

    # 1-3: Counting uncached HTTPConnection.query_params monkeypatch
    qp_hits = 0

    def counting_qp(self: HTTPConnection) -> QueryParams:
        nonlocal qp_hits
        qp_hits += 1
        return QueryParams(self.scope["query_string"])

    orig_headers_get = Headers.get

    def spy_headers_get(self: Headers, key: str, default: Any = None) -> Any:
        return orig_headers_get(self, key, default)

    with monkeypatch.context() as mp:
        mp.setattr(HTTPConnection, "query_params", property(counting_qp))

        # Case 1: POST /qb with missing body -> strictly 1 query_params access
        qp_hits = 0
        r_qb = client.post("/qb?q=1")
        assert r_qb.status_code == 422
        assert qp_hits == 1

        # Case 2: GET /qh with patched Headers.get -> strictly 1 query_params access
        with monkeypatch.context() as mp2:
            mp2.setattr(Headers, "get", spy_headers_get)
            qp_hits = 0
            r_qh = client.get("/qh?limit=5", headers={"x-h": "ok"})
            assert r_qh.status_code == 200
            assert r_qh.json() == {"limit": 5, "h": "ok"}
            assert qp_hits == 1

        # Case 3: Scalar _FastQueryModelSpec 422 extras hydration -> strictly 1 access
        qp_hits = 0
        r_rsq = client.get("/rsq?extra=1&dup=a&dup=b")
        assert r_rsq.status_code == 422
        assert qp_hits == 1
        rsq_input = r_rsq.json()["detail"][0]["input"]
        assert rsq_input["extra"] == "1"
        assert rsq_input["dup"] == ["a", "b"]

    # Case 4: Custom QueryParams subclass returned by patched HTTPConnection.query_params
    class _CustomQP(QueryParams):
        pass

    def custom_qp(self: HTTPConnection) -> QueryParams:
        nonlocal qp_hits
        qp_hits += 1
        return _CustomQP(self.scope["query_string"])

    with monkeypatch.context() as mp:
        mp.setattr(HTTPConnection, "query_params", property(custom_qp))

        qp_hits = 0
        assert client.get("/q1?q=7").json() == {"q": 7}
        assert qp_hits == 1

        qp_hits = 0
        assert client.get("/qm1?limit=9").json() == {"limit": 9}
        assert qp_hits == 1
