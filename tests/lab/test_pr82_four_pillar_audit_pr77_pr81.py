"""PR #82 Four-Pillar Cross-PR Audit & Hardening Regression Lock (PR #77-#81)."""

import datetime
import decimal
import enum
import functools
import gc
import hashlib
import inspect
import json
import math
import re
import threading
import typing
import uuid
import weakref
from typing import Annotated, Any, Generic, TypeVar

import pytest
from fastapi import (
    APIRouter,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Header,
    Security,
    WebSocket,
)
from fastapi import routing as fastapi_routing
from fastapi._compat import lenient_issubclass as orig_lenient_issubclass
from fastapi.dependencies import utils as dep_utils
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader, SecurityScopes
from pydantic import BaseModel, ConfigDict, Field, computed_field
from starlette.testclient import TestClient
from typing_extensions import TypedDict

T = TypeVar("T")


class _PR82Role(enum.StrEnum):
    ADMIN = "admin"
    USER = "user"


class _PR82ItemIn(BaseModel):
    name: str
    tags: list[str] = Field(default_factory=list)
    note: str | None = None


class _PR82ItemOut(BaseModel):
    id: int
    name: str
    note: str | None = None

    @computed_field
    def slug(self) -> str:
        return f"{self.id}-{self.name}"


class _PR82Box(BaseModel, Generic[T]):
    value: T
    extra: str | None = None


class _PR82TD(TypedDict):
    k: str
    v: int


class _PR82InfStr(BaseModel):
    model_config = ConfigDict(ser_json_inf_nan="strings")
    val: float = float("inf")


def test_pr82_lazy_path_regex_ignores_post_registration_re_compile_patch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P2] Post-registration re.compile patch must not break or poison lazy path_regex."""
    app = FastAPI(title="PR82 LazyRegex Patch")
    sub = APIRouter(prefix="/sub/{tenant}")

    @app.get("/items/{item_id:int}")
    async def get_top(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    @sub.get("/orders/{order_id:int}")
    async def get_sub(tenant: str, order_id: int) -> dict[str, Any]:
        return {"tenant": tenant, "order_id": order_id}

    app.include_router(sub)

    top_route = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == "/items/{item_id:int}"
    )
    inc_router = next(
        r for r in app.routes if isinstance(r, fastapi_routing._IncludedRouter)
    )
    sub_ctx = list(inc_router.effective_route_contexts())[0]

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("patched re.compile")

    # 1. Patch re.compile to raise after route/context creation: reading path_regex must succeed.
    with monkeypatch.context() as mp:
        mp.setattr(re, "compile", _boom)
        top_rx = top_route.path_regex
        sub_rx = sub_ctx.path_regex

    assert isinstance(top_rx, re.Pattern)
    assert top_rx.match("/items/42") is not None
    assert top_rx.match("/items/abc") is None
    assert isinstance(sub_rx, re.Pattern)
    assert sub_rx.match("/sub/acme/orders/7") is not None
    assert sub_rx.match("/sub/acme/orders/xyz") is None

    # 2. Patch re.compile to return a fake object on a fresh route: must NOT cache fake object.
    app2 = FastAPI(title="PR82 LazyRegex Fake")

    @app2.get("/fresh/{fid:int}")
    async def get_fresh(fid: int) -> dict[str, int]:
        return {"fid": fid}

    fresh_route = app2.routes[-1]
    assert isinstance(fresh_route, APIRoute)
    with monkeypatch.context() as mp:
        mp.setattr(re, "compile", lambda *_a, **_kw: "FAKE_REGEX")
        fresh_rx = fresh_route.path_regex

    assert isinstance(fresh_rx, re.Pattern)
    assert fresh_rx.match("/fresh/99") is not None

    with TestClient(app) as client:
        assert client.get("/items/42").json() == {"item_id": 42}
        assert client.get("/sub/acme/orders/7").json() == {
            "tenant": "acme",
            "order_id": 7,
        }


def test_pr82_analyze_param_respects_lenient_issubclass_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P3] analyze_param must call lenient_issubclass when monkeypatched."""
    seen_annotations: list[Any] = []

    def _spy(cls: Any, class_or_tuple: Any) -> bool:
        seen_annotations.append(cls)
        return orig_lenient_issubclass(cls, class_or_tuple)

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "lenient_issubclass", _spy)
        dep_utils.analyze_param(
            param_name="a",
            annotation=int,
            value=inspect.Parameter.empty,
            path_param_names=set(),
        )
        dep_utils.analyze_param(
            param_name="b",
            annotation=str | None,
            value=None,
            path_param_names=set(),
        )
        dep_utils.analyze_param(
            param_name="c",
            annotation=list[int],
            value=Body(default_factory=list),
            path_param_names=set(),
        )

    assert int in seen_annotations
    assert (str | None) in seen_annotations
    assert list[int] in seen_annotations


def test_pr82_cross_pr77_pr81_registration_openapi_and_runtime_parity() -> None:
    """Pillar 1 & 2: Cross-PR #77-#81 registration, DI, OpenAPI 3.1, HTTP & WS matrix."""
    api_key = APIKeyHeader(name="X-Api-Key", auto_error=False)

    def sync_dep(q: str = "d") -> str:
        return f"sync:{q}"

    async def async_dep(x_hdr: Annotated[str | None, Header()] = None) -> str:
        return f"async:{x_hdr or 'none'}"

    def sync_yield_dep(s: Annotated[str, Depends(sync_dep)]) -> Any:
        yield f"sy:{s}"

    async def async_yield_dep(a: Annotated[str, Depends(async_dep)]) -> Any:
        yield f"ay:{a}"

    def scoped_dep(
        scopes: SecurityScopes, key: Annotated[str | None, Depends(api_key)]
    ) -> dict[str, Any]:
        return {"scopes": list(scopes.scopes), "key": key}

    def partial_target(prefix: str, item_id: int, flag: bool = False) -> str:
        return f"{prefix}:{item_id}:{flag}"

    partial_dep = functools.partial(partial_target, "pre")

    class _CallableDep:
        def __call__(self, c: Annotated[str | None, Cookie()] = None) -> str:
            return f"call:{c or 'no'}"

    call_dep = _CallableDep()

    def _build_app() -> FastAPI:
        app = FastAPI(title="PR82 Matrix", version="2.0.0")
        r3 = APIRouter(prefix="/v3/{tenant}", tags=["core"])
        r2 = APIRouter(prefix="/v2")
        r1 = APIRouter(prefix="/api")

        @r3.get("/items/{item_id:int}", response_model=_PR82ItemOut)
        async def get_item(
            tenant: str,
            item_id: int,
            sy: Annotated[str, Depends(sync_yield_dep)],
            ay: Annotated[str, Depends(async_yield_dep)],
            sc: Annotated[
                dict[str, Any], Security(scoped_dep, scopes=["read", "items"])
            ],
            q: str | None = None,
            role: _PR82Role = _PR82Role.USER,
        ) -> _PR82ItemOut:
            return _PR82ItemOut(
                id=item_id,
                name=f"{tenant}:{q}:{role.value}:{sy}:{ay}:{sc['scopes']}:{sc['key']}",
            )

        @r3.post(
            "/containers/{item_id:int}",
            responses={
                400: {
                    "model": Annotated[str, Field(json_schema_extra={"x-flag": None})],
                    "content": {"application/json": {"schema": {"x-flag": "stale"}}},
                },
            },
        )
        async def post_containers(
            tenant: str,
            item_id: int,
            items: list[_PR82ItemIn],
            opt_item: _PR82ItemIn | None = Body(default=None),
            mapping: dict[str, _PR82ItemIn] = Body(default_factory=dict),
            p: Annotated[str, Depends(partial_dep)] = "",
            cd: Annotated[str, Depends(call_dep)] = "",
        ) -> dict[str, Any]:
            return {
                "tenant": tenant,
                "count": len(items),
                "opt": opt_item.name if opt_item else None,
                "keys": sorted(mapping.keys()),
                "p": p,
                "cd": cd,
            }

        @r3.get("/containers-out", response_model=list[_PR82ItemOut] | None)
        def get_containers_out(empty: bool = False) -> list[_PR82ItemOut] | None:
            if empty:
                return None
            return [_PR82ItemOut(id=1, name="a")]

        @r3.get("/box", response_model=_PR82Box[_PR82ItemOut])
        def get_box() -> _PR82Box[_PR82ItemOut]:
            return _PR82Box(value=_PR82ItemOut(id=7, name="boxed"), extra="ok")

        @r3.post("/td")
        def post_td(payload: _PR82TD) -> _PR82TD:
            return payload

        @r3.get(
            "/extra-rich",
            openapi_extra={
                "x-dec": decimal.Decimal("3.14"),
                "x-uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
                "x-dt": datetime.datetime(2026, 5, 6, 7, 8, 9),
                "x-inf": _PR82InfStr(),
                "x-gen": (i for i in range(3)),
                "x-big": 10**5000,
                "x-nested": {"ok": 1, "_sa_secret": "hidden", "drop": None},
            },
        )
        async def extra_rich() -> dict[str, int]:
            return {"ok": 1}

        @r3.websocket("/ws/{room}")
        async def ws_ep(ws: WebSocket, room: str, q: str = "hi") -> None:
            await ws.accept()
            msg = await ws.receive_text()
            await ws.send_text(f"{room}:{q}:{msg}")
            await ws.close()

        r2.include_router(r3)
        r1.include_router(r2)
        app.include_router(r1)
        return app

    app_sep = _build_app()
    s_sep = get_openapi(
        title=app_sep.title,
        version=app_sep.version,
        routes=app_sep.routes,
        separate_input_output_schemas=True,
    )
    op_extra = s_sep["paths"]["/api/v2/v3/{tenant}/extra-rich"]["get"]
    assert op_extra["x-gen"] == [0, 1, 2]
    assert op_extra["x-big"] == 10**5000
    assert isinstance(op_extra["x-inf"]["val"], float) and math.isinf(
        op_extra["x-inf"]["val"]
    )
    assert op_extra["x-nested"] == {"ok": 1}
    s400 = s_sep["paths"]["/api/v2/v3/{tenant}/containers/{item_id}"]["post"][
        "responses"
    ]["400"]["content"]["application/json"]["schema"]
    assert "x-flag" not in s400

    app_comb = _build_app()
    s_comb = get_openapi(
        title=app_comb.title,
        version=app_comb.version,
        routes=app_comb.routes,
        separate_input_output_schemas=False,
    )
    assert "_PR82ItemOut" in s_comb["components"]["schemas"]

    with TestClient(app_sep) as client:
        r = client.get(
            "/api/v2/v3/acme/items/42?q=hi&role=admin",
            headers={"X-Api-Key": "k1", "x-hdr": "h1"},
        )
        assert r.status_code == 200
        assert r.json() == {
            "id": 42,
            "name": "acme:hi:admin:sy:sync:hi:ay:async:h1:['read', 'items']:k1",
            "note": None,
            "slug": "42-acme:hi:admin:sy:sync:hi:ay:async:h1:['read', 'items']:k1",
        }
        client.cookies.set("c", "ck")
        r2_res = client.post(
            "/api/v2/v3/acme/containers/9",
            json={
                "items": [{"name": "a"}, {"name": "b"}],
                "opt_item": {"name": "o"},
                "mapping": {"k1": {"name": "m1"}},
            },
        )
        assert r2_res.status_code == 200
        assert r2_res.json() == {
            "tenant": "acme",
            "count": 2,
            "opt": "o",
            "keys": ["k1"],
            "p": "pre:9:False",
            "cd": "call:ck",
        }
        assert client.get("/api/v2/v3/acme/containers-out?empty=true").json() is None
        assert client.get("/api/v2/v3/acme/box").json()["value"]["slug"] == "7-boxed"
        assert client.post("/api/v2/v3/acme/td", json={"k": "a", "v": 1}).json() == {
            "k": "a",
            "v": 1,
        }
        with client.websocket_connect("/api/v2/v3/acme/ws/lobby?q=yo") as ws:
            ws.send_text("ping")
            assert ws.receive_text() == "lobby:yo:ping"


def test_pr82_cross_pr77_pr81_16_thread_concurrency_and_dynamic_gc() -> None:
    """Pillar 3 & 4: 16-thread concurrent lazy init/cache/OpenAPI + 20 dynamic app/model GC."""

    class _SharedModel(BaseModel):
        id: int
        name: str
        note: str | None = None

    app = FastAPI(title="PR82 Concurrency")
    sub = APIRouter(prefix="/c/{org}")
    for i in range(40):

        def _mk(idx: int) -> Any:
            async def _ep(
                org: str,
                item_id: int,
                items: list[_SharedModel] = Body(...),
                q: str | None = None,
            ) -> list[_SharedModel] | None:
                return items

            _ep.__name__ = f"cep_{idx}"
            return _ep

        sub.post(f"/r_{i}/{{item_id:int}}")(_mk(i))
    app.include_router(sub)

    barrier = threading.Barrier(16)
    shas: list[str] = [""] * 16
    errors: list[str] = []

    def _worker(tid: int) -> None:
        try:
            barrier.wait(timeout=10)
            for r in app.routes:
                if isinstance(r, fastapi_routing._IncludedRouter):
                    for ctx in r.effective_route_contexts():
                        _ = ctx.path_regex
                        _ = ctx.app
                elif isinstance(r, APIRoute):
                    _ = r.path_regex
                    _ = r.app
            local_app = FastAPI(title=f"Local_{tid}")

            @local_app.post(f"/t/{tid}/{{x:int}}")
            async def _lep(
                x: int,
                a: list[_SharedModel],
                b: dict[str, _SharedModel],
                c: _SharedModel | None = Body(default=None),
            ) -> list[_SharedModel] | None:
                return a

            _ = local_app.openapi()
            s = get_openapi(title=app.title, version=app.version, routes=app.routes)
            shas[tid] = hashlib.sha256(
                json.dumps(s, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
        except Exception as exc:
            errors.append(f"tid={tid}: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert all(shas)
    assert len(set(shas)) == 1

    # Dynamic factory app & dynamic BaseModel GC check (0/20 apps, 0/20 models alive)
    app_refs: list[weakref.ReferenceType[Any]] = []
    model_refs: list[weakref.ReferenceType[Any]] = []
    for k in range(20):

        class _DynModel(BaseModel):
            id: int
            label: str | None = None

        da = FastAPI(title=f"DynPR82_{k}")
        dsub = APIRouter(prefix=f"/dyn_{k}")

        @dsub.post("/items/{item_id:int}")
        async def _dep_ep(
            item_id: int,
            items: list[_DynModel],
            opt: _DynModel | None = Body(default=None),
            q: str | None = None,
        ) -> list[_DynModel]:
            return items

        da.include_router(dsub)
        _ = da.openapi()
        app_refs.append(weakref.ref(da))
        model_refs.append(weakref.ref(_DynModel))
        del da, dsub, _dep_ep, _DynModel

    for cleanup in getattr(typing, "_cleanups", []):
        cleanup()
    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in model_refs if r() is not None) == 0
