import hashlib
import json
from collections.abc import AsyncIterator
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Cookie, Depends, FastAPI, Header, Query, Security
from fastapi.dependencies.models import _get_cache_key as _orig_get_cache_key
from fastapi.dependencies.models import (
    _is_security_scheme as _orig_is_security_scheme,
)
from fastapi.dependencies.utils import _get_param_model as _orig_get_param_model
from fastapi.openapi import utils as openapi_utils
from fastapi.responses import PlainTextResponse
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel, Field, computed_field


class _Addr(BaseModel):
    city: str
    zip_code: str = Field(default="00000", description="Postal code")


class _User(BaseModel):
    id: int
    name: str
    email: str | None = None
    address: _Addr

    @computed_field
    def label(self) -> str:
        return f"{self.id}:{self.name}"


class _ErrOut(BaseModel):
    code: str
    message: str


class _FilterQuery(BaseModel):
    q: str | None = None
    page: int = Field(default=1, ge=1)


def _canonical_sha256(schema: dict[str, Any]) -> str:
    raw = json.dumps(schema, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _build_complex_openapi_app(*, separate_io: bool = True) -> FastAPI:
    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token", scopes={"read": "Read", "write": "Write"}
    )
    app = FastAPI(
        title="PR74 Semantic Lock",
        version="1.2.3",
        separate_input_output_schemas=separate_io,
    )

    async def base_dep(
        x_req_id: str | None = Header(default=None),
        session_id: str | None = Cookie(default=None),
    ) -> str:
        return x_req_id or session_id or ""

    async def auth_read(
        token: str = Security(oauth2, scopes=["read"]),
        req_id: str = Depends(base_dep),
        shared_q: str | None = Query(default=None),
    ) -> str:
        return f"{token}:{req_id}:{shared_q}"

    async def auth_write(
        token: str = Security(oauth2, scopes=["write"]),
        shared_q: str = Query(...),
    ) -> str:
        return f"{token}:{shared_q}"

    # 1. Leaf route (0 dependencies, 0 params)
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"ok": "1"}

    # 2. Duplicate param across deps: required MUST beat optional AND preserve first-occurrence order
    @app.get("/dup-req-after-opt")
    async def dup_req_after_opt(
        a: str = Depends(auth_read),
        b: str = Depends(auth_write),
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    @app.get("/dup-opt-after-req")
    async def dup_opt_after_req(
        b: str = Depends(auth_write),
        a: str = Depends(auth_read),
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    # 3. Query(BaseModel) + optional Query(BaseModel) + Header convert_underscores + custom response class
    @app.get("/filter", response_class=PlainTextResponse)
    async def filter_items(
        flt: Annotated[_FilterQuery, Query()],
        x_trace_id: str = Header(...),
    ) -> str:
        return f"{flt.q}:{x_trace_id}"

    # 4. Generator yield dependency (tests _get_computed_scope caching for gen & async gen!)
    async def async_gen_dep(tag: str = Query(default="v")) -> AsyncIterator[str]:
        yield tag

    def sync_gen_dep(flag: bool = Query(default=False)) -> Any:
        yield flag

    @app.post(
        "/items/{item_id}",
        response_model=_User,
        responses={404: {"model": _ErrOut, "description": "Not Found"}},
        openapi_extra={"x-custom": {"nested": [1, 2]}},
    )
    async def create_item(
        item_id: int,
        payload: _User,
        t: str = Depends(async_gen_dep),
        f: bool = Depends(sync_gen_dep),
        auth: str = Depends(auth_read),
    ) -> _User:
        return payload

    # 5. Included routers with shared dependencies and callbacks
    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/notify")
    async def notify(payload: _ErrOut) -> dict[str, str]:
        return {"ok": payload.code}

    sub_router = APIRouter(prefix="/v1", tags=["v1"])
    for i in range(25):

        def _make_ep(idx: int) -> Any:
            async def ep(
                item_id: int,
                q: str | None = Query(default=None, description="Search"),
                limit: int = Query(default=10, ge=1, le=100),
                auth: str = Depends(auth_read),
            ) -> _User:
                raise NotImplementedError

            ep.__name__ = f"sub_get_{idx}"
            return ep

        sub_router.add_api_route(
            f"/r{i}/{{item_id}}",
            _make_ep(i),
            methods=["GET"],
            response_model=_User,
            responses={404: {"model": _ErrOut}},
            callbacks=cb_router.routes if i == 0 else None,
        )

    app.include_router(sub_router)

    # 6. Webhook
    @app.webhooks.post("user-created")
    def webhook_user_created(body: _User) -> None:
        return None

    return app


def test_pr74_openapi_full_semantic_parity_and_param_dedup_order() -> None:
    for separate_io in (True, False):
        app = _build_complex_openapi_app(separate_io=separate_io)
        schema = app.openapi()

        # Verify parameter dedup order AND required precedence in BOTH orders
        op_rao = schema["paths"]["/dup-req-after-opt"]["get"]
        params_rao = op_rao["parameters"]
        names_rao = [(p["in"], p["name"], p["required"]) for p in params_rao]
        assert ("query", "shared_q", True) in names_rao
        assert [p["name"] for p in params_rao].count("shared_q") == 1
        # Security scopes merged across read + write
        assert op_rao["security"] == [{"OAuth2PasswordBearer": ["read", "write"]}]

        op_oar = schema["paths"]["/dup-opt-after-req"]["get"]
        params_oar = op_oar["parameters"]
        names_oar = [(p["in"], p["name"], p["required"]) for p in params_oar]
        assert ("query", "shared_q", True) in names_oar
        assert [p["name"] for p in params_oar].count("shared_q") == 1
        # Order preserved: shared_q came FIRST in dup-opt-after-req!
        assert params_oar[0]["name"] == "shared_q"
        assert params_oar[0]["required"] is True

        # Verify Leaf route /health has NO 422 response & NO parameters & NO security
        op_health = schema["paths"]["/health"]["get"]
        assert "parameters" not in op_health
        assert "security" not in op_health
        assert "422" not in op_health["responses"]

        # Verify Header convert_underscores + Query(BaseModel) + PlainTextResponse
        op_filter = schema["paths"]["/filter"]["get"]
        filter_param_names = {(p["in"], p["name"]) for p in op_filter["parameters"]}
        assert ("query", "q") in filter_param_names
        assert ("query", "page") in filter_param_names
        assert ("header", "x-trace-id") in filter_param_names
        assert "text/plain" in op_filter["responses"]["200"]["content"]

        # Verify aliased schemas are NOT mutated/shared across distinct fields with different titles
        op_r0 = schema["paths"]["/v1/r0/{item_id}"]["get"]
        op_r1 = schema["paths"]["/v1/r1/{item_id}"]["get"]
        assert op_r0["parameters"] == op_r1["parameters"]
        # Mutating returned schema of r0 does NOT mutate r1!
        op_r0["parameters"][0]["schema"]["title"] = "MUTATED"
        assert op_r1["parameters"][0]["schema"]["title"] != "MUTATED"

        # Verify webhooks, callbacks, 404, 422, openapi_extra, ValidationError
        assert "user-created" in schema["webhooks"]
        assert "callbacks" in op_r0
        assert "404" in op_r0["responses"]
        assert "422" in op_r0["responses"]
        assert schema["paths"]["/items/{item_id}"]["post"]["x-custom"] == {
            "nested": [1, 2]
        }
        assert "ValidationError" in schema["components"]["schemas"]
        assert "HTTPValidationError" in schema["components"]["schemas"]

    # Deterministic repeat call produces identical SHA-256
    app_a = _build_complex_openapi_app(separate_io=True)
    app_b = _build_complex_openapi_app(separate_io=True)
    assert _canonical_sha256(app_a.openapi()) == _canonical_sha256(app_b.openapi())


def test_pr74_openapi_monkeypatch_observability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = _build_complex_openapi_app(separate_io=True)

    # 1. Monkeypatching _get_param_model in openapi.utils is observed
    pm_hits = 0

    def spy_pm(field: Any) -> Any:
        nonlocal pm_hits
        pm_hits += 1
        return _orig_get_param_model(field)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_param_model", spy_pm)
        app.openapi_schema = None
        _ = app.openapi()
    assert pm_hits > 0

    # 2. Monkeypatching _get_cache_key in openapi.utils is observed
    ck_hits = 0

    def spy_ck(*, dependant: Any, uses_scopes_cache: Any = None) -> Any:
        nonlocal ck_hits
        ck_hits += 1
        return _orig_get_cache_key(
            dependant=dependant, uses_scopes_cache=uses_scopes_cache
        )

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_cache_key", spy_ck)
        app.openapi_schema = None
        _ = app.openapi()
    assert ck_hits > 0

    # 3. Monkeypatching _is_security_scheme in openapi.utils is observed
    ss_hits = 0

    def spy_ss(*, dependant: Any) -> bool:
        nonlocal ss_hits
        ss_hits += 1
        return _orig_is_security_scheme(dependant=dependant)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_is_security_scheme", spy_ss)
        app.openapi_schema = None
        _ = app.openapi()
    assert ss_hits > 0
