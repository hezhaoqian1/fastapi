import gc
import weakref
from collections.abc import Iterator, Mapping
from enum import StrEnum
from typing import Annotated, Any

import pytest
import starlette.requests as starlette_requests
from fastapi import Depends, FastAPI, Header, Request
from fastapi.security import (
    APIKeyCookie,
    APIKeyHeader,
    APIKeyQuery,
    OAuth2PasswordBearer,
)
from fastapi.testclient import TestClient
from starlette.datastructures import Headers, QueryParams
from starlette.requests import HTTPConnection

# ---------------------------------------------------------------------------
# 1. [P2] _execute_compiled_plan_sync must pre-check all fallback hooks
# ---------------------------------------------------------------------------


def test_audit11_p2_sync_plan_bailout_complete_prechecks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Sub-case A: APIKeyQuery + APIKeyHeader with patched starlette.requests.QueryParams
    app_q = FastAPI()
    api_q = APIKeyQuery(name="qk")
    api_h = APIKeyHeader(name="x-hk")

    @app_q.get("/qh")
    async def ep_qh(
        qk: Annotated[str, Depends(api_q)],
        hk: Annotated[str, Depends(api_h)],
    ) -> dict[str, str]:
        return {"qk": qk, "hk": hk}

    client_q = TestClient(app_q)
    # Warm compiled sync plan
    r_warm = client_q.get("/qh?qk=warm", headers={"x-hk": "warm-h"})
    assert r_warm.status_code == 200
    assert r_warm.json() == {"qk": "warm", "hk": "warm-h"}

    orig_qp_cls = starlette_requests.QueryParams

    def _mutating_qp_cls(raw: Any) -> QueryParams:
        app_q.dependency_overrides[api_q] = lambda: "OVERRIDDEN_STEP0"
        app_q.dependency_overrides[api_h] = lambda: "OVERRIDDEN_STEP1"
        return orig_qp_cls(raw)

    monkeypatch.setattr(starlette_requests, "QueryParams", _mutating_qp_cls)
    r_q = client_q.get("/qh?qk=real", headers={"x-hk": "real-h"})
    assert r_q.status_code == 200
    assert r_q.json() == {"qk": "real", "hk": "OVERRIDDEN_STEP1"}
    monkeypatch.undo()

    # Sub-case B: APIKeyCookie + APIKeyHeader with patched HTTPConnection.headers
    app_c = FastAPI()
    api_c = APIKeyCookie(name="ck")
    api_h2 = APIKeyHeader(name="x-hk")

    @app_c.get("/ch")
    async def ep_ch(
        ck: Annotated[str, Depends(api_c)],
        hk: Annotated[str, Depends(api_h2)],
    ) -> dict[str, str]:
        return {"ck": ck, "hk": hk}

    client_c = TestClient(app_c)
    r_warm_c = client_c.get("/ch", headers={"cookie": "ck=warm", "x-hk": "warm-h"})
    assert r_warm_c.status_code == 200
    assert r_warm_c.json() == {"ck": "warm", "hk": "warm-h"}

    orig_headers_prop = HTTPConnection.headers

    @property
    def _mutating_headers(self: HTTPConnection) -> Headers:
        app_c.dependency_overrides[api_c] = lambda: "OVERRIDDEN_COOKIE_STEP0"
        app_c.dependency_overrides[api_h2] = lambda: "OVERRIDDEN_H_STEP1"
        return Headers(scope=self.scope)

    monkeypatch.setattr(HTTPConnection, "headers", _mutating_headers)
    try:
        r_c = client_c.get("/ch", headers={"cookie": "ck=real", "x-hk": "real-h"})
    finally:
        monkeypatch.setattr(HTTPConnection, "headers", orig_headers_prop)
    assert r_c.status_code == 200
    assert r_c.json() == {"ck": "real", "hk": "OVERRIDDEN_H_STEP1"}

    # Sub-case C: APIKeyCookie + APIKeyHeader with custom pre-set request._cookies
    app_c2 = FastAPI()
    api_c2 = APIKeyCookie(name="ck")
    api_h3 = APIKeyHeader(name="x-hk")

    class _MutatingCookies(Mapping[str, str]):
        def __getitem__(self, key: str) -> str:
            app_c2.dependency_overrides[api_c2] = lambda: "OVERRIDDEN_MAP_STEP0"
            app_c2.dependency_overrides[api_h3] = lambda: "OVERRIDDEN_MAP_STEP1"
            if key == "ck":
                return "real-map"
            raise KeyError(key)

        def __iter__(self) -> Iterator[str]:
            yield "ck"

        def __len__(self) -> int:
            return 1

    @app_c2.get("/ch2")
    async def ep_ch2(
        ck: Annotated[str, Depends(api_c2)],
        hk: Annotated[str, Depends(api_h3)],
    ) -> dict[str, str]:
        return {"ck": ck, "hk": hk}

    client_c2 = TestClient(app_c2)
    assert (
        client_c2.get("/ch2", headers={"cookie": "ck=warm", "x-hk": "w"}).status_code
        == 200
    )

    orig_req_init = starlette_requests.Request.__init__

    def _preset_cookies_init(self: Request, *args: Any, **kwargs: Any) -> None:
        orig_req_init(self, *args, **kwargs)
        self.__dict__["_cookies"] = _MutatingCookies()

    monkeypatch.setattr(starlette_requests.Request, "__init__", _preset_cookies_init)
    try:
        r_c2 = client_c2.get("/ch2", headers={"x-hk": "real-h"})
    finally:
        monkeypatch.setattr(starlette_requests.Request, "__init__", orig_req_init)
    assert r_c2.status_code == 200
    assert r_c2.json() == {"ck": "real-map", "hk": "OVERRIDDEN_MAP_STEP1"}


# ---------------------------------------------------------------------------
# 2. [P2] S7 request._query_params must be cached on %-free query strings
# ---------------------------------------------------------------------------


def test_audit11_p2_s7_query_dict_fast_caches_request_query_params() -> None:
    app = FastAPI()

    def dep(q: str, request: Request) -> tuple[str, bool]:
        has_cached = "_query_params" in request.__dict__
        request.scope["query_string"] = b"q=mutated"
        return q, has_cached

    @app.get("/s7")
    async def ep(
        d: Annotated[tuple[str, bool], Depends(dep)],
        q: str = "def",
    ) -> dict[str, Any]:
        return {"d": d[0], "cached": d[1], "q": q}

    client = TestClient(app)
    r_plain = client.get("/s7?q=orig")
    assert r_plain.status_code == 200
    assert r_plain.json() == {"d": "orig", "cached": True, "q": "orig"}

    r_pct = client.get("/s7?q=orig%201")
    assert r_pct.status_code == 200
    assert r_pct.json() == {"d": "orig 1", "cached": True, "q": "orig 1"}


# ---------------------------------------------------------------------------
# 3. [P3] cached_raw_h must be invalidated after non-header fast_sec steps
# ---------------------------------------------------------------------------


def test_audit11_p3_cached_raw_headers_invalidated_after_non_header_fast_sec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    oauth2 = OAuth2PasswordBearer(tokenUrl="token")
    api_q = APIKeyQuery(name="qk")
    api_h = APIKeyHeader(name="x-api-key")

    @app.get("/mixed-sec")
    async def ep(
        tok: Annotated[str, Depends(oauth2)],
        qk: Annotated[str, Depends(api_q)],
        hk: Annotated[str, Depends(api_h)],
        x_hdr: Annotated[str, Header()],
    ) -> dict[str, str]:
        return {"tok": tok, "qk": qk, "hk": hk, "x_hdr": x_hdr}

    client = TestClient(app)
    r_warm = client.get(
        "/mixed-sec?qk=1",
        headers={
            "authorization": "Bearer t",
            "x-api-key": "orig",
            "x-hdr": "orig",
        },
    )
    assert r_warm.status_code == 200
    assert r_warm.json() == {"tok": "t", "qk": "1", "hk": "orig", "x_hdr": "orig"}

    orig_qp_prop = HTTPConnection.query_params

    @property
    def _mutating_qp_prop(self: HTTPConnection) -> QueryParams:
        self.scope["headers"] = [
            (k, b"mutated" if k in (b"x-api-key", b"x-hdr") else v)
            for k, v in self.scope["headers"]
        ]
        self.__dict__.pop("_headers", None)
        return QueryParams(self.scope.get("query_string", b""))

    monkeypatch.setattr(HTTPConnection, "query_params", _mutating_qp_prop)
    try:
        r_mut = client.get(
            "/mixed-sec?qk=1",
            headers={
                "authorization": "Bearer t",
                "x-api-key": "orig",
                "x-hdr": "orig",
            },
        )
    finally:
        monkeypatch.setattr(HTTPConnection, "query_params", orig_qp_prop)

    assert r_mut.status_code == 200
    assert r_mut.json() == {
        "tok": "t",
        "qk": "1",
        "hk": "mutated",
        "x_hdr": "mutated",
    }


# ---------------------------------------------------------------------------
# 4. [P3] _extract_fast_empty_query must respect patched query_params / QueryParams
# ---------------------------------------------------------------------------


def test_audit11_p3_extract_fast_empty_query_respects_patched_query_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/empty-q")
    async def empty_q(q: str = "def") -> dict[str, str]:
        return {"q": q}

    client = TestClient(app)
    assert client.get("/empty-q").json() == {"q": "def"}

    orig_qp_prop = HTTPConnection.query_params

    @property
    def _injected_qp_prop(self: HTTPConnection) -> QueryParams:
        return QueryParams("q=injected")

    monkeypatch.setattr(HTTPConnection, "query_params", _injected_qp_prop)
    try:
        assert client.get("/empty-q").json() == {"q": "injected"}
    finally:
        monkeypatch.setattr(HTTPConnection, "query_params", orig_qp_prop)

    orig_qp_cls = starlette_requests.QueryParams
    monkeypatch.setattr(
        starlette_requests,
        "QueryParams",
        lambda _raw: orig_qp_cls("q=patched-cls"),
    )
    assert client.get("/empty-q").json() == {"q": "patched-cls"}


# ---------------------------------------------------------------------------
# 5. [P3] _is_immutable_default must respect instance-level __deepcopy__ on Enum
# ---------------------------------------------------------------------------


def test_audit11_p3_is_immutable_default_respects_enum_instance_deepcopy() -> None:
    deepcopy_calls = 0

    class _Color(StrEnum):
        RED = "red"
        BLUE = "blue"

    def _custom_deepcopy(memo: dict[int, Any]) -> _Color:
        nonlocal deepcopy_calls
        deepcopy_calls += 1
        return _Color.BLUE

    _Color.RED.__dict__["__deepcopy__"] = _custom_deepcopy

    app = FastAPI()

    @app.get("/enum-default")
    async def ep(color: _Color = _Color.RED) -> dict[str, str]:
        return {"color": color.value}

    client = TestClient(app)
    r1 = client.get("/enum-default")
    assert r1.status_code == 200
    assert r1.json() == {"color": "blue"}
    assert deepcopy_calls == 1

    r2 = client.get("/enum-default")
    assert r2.status_code == 200
    assert r2.json() == {"color": "blue"}
    assert deepcopy_calls == 2


# ---------------------------------------------------------------------------
# 6. [P3] Dependant -> _CompiledSolvePlan must have no reference cycle
# ---------------------------------------------------------------------------


def test_audit11_p3_compiled_plan_dependant_no_cycle_under_gc_disable() -> None:
    # 1) Verify mid-plan bailout works when root ancestor frame stores None
    app2 = FastAPI()

    async def step0() -> str:
        app2.dependency_overrides[step1] = lambda: "BAILOUT_STEP1"
        return "s0"

    async def step1(s0: Annotated[str, Depends(step0)]) -> str:
        return f"s1:{s0}"

    @app2.get("/bailout")
    async def ep_bailout(
        s0: Annotated[str, Depends(step0)],
        s1: Annotated[str, Depends(step1)],
    ) -> dict[str, str]:
        return {"s0": s0, "s1": s1}

    with TestClient(app2) as client2:
        rb = client2.get("/bailout")
        assert rb.status_code == 200
        assert rb.json() == {"s0": "s0", "s1": "BAILOUT_STEP1"}

    # 2) Verify Dependant -> _runtime_cache -> _CompiledSolvePlan has zero cycle
    # under gc.disable() (tracked via weakref to ep callable held by Dependant.call).
    from contextlib import AsyncExitStack

    import anyio
    from fastapi.dependencies.utils import get_dependant, solve_dependencies

    async def _warm_standalone_dependant() -> tuple[
        weakref.ReferenceType[Any],
        weakref.ReferenceType[Any],
    ]:
        async def dep_leaf() -> str:
            return "leaf"

        async def dep_mid(leaf: str = Depends(dep_leaf)) -> str:
            return f"mid:{leaf}"

        async def dep_sibling(mid: str = Depends(dep_mid)) -> str:
            return f"sib:{mid}"

        async def ep(
            mid: str = Depends(dep_mid),
            sib: str = Depends(dep_sibling),
        ) -> dict[str, str]:
            return {"mid": mid, "sib": sib}

        dep = get_dependant(path="/chain", call=ep)
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/chain",
            "raw_path": b"/chain",
            "query_string": b"",
            "headers": [],
        }
        async with AsyncExitStack() as astack:
            scope["fastapi_inner_astack"] = astack
            scope["fastapi_function_astack"] = astack
            req = Request(scope)
            solved = await solve_dependencies(
                request=req,
                dependant=dep,
                async_exit_stack=astack,
                embed_body_fields=False,
            )
            assert solved.values == {"mid": "mid:leaf", "sib": "sib:mid:leaf"}
        rt = dep._runtime_cache
        assert rt is not None
        assert rt.solve_plan is not None
        assert len(rt.solve_plan.steps) == 3
        return weakref.ref(ep), weakref.ref(dep_leaf)

    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        ep_ref, leaf_ref = anyio.run(_warm_standalone_dependant, backend="asyncio")
        assert ep_ref() is None
        assert leaf_ref() is None
    finally:
        if was_enabled:
            gc.enable()
