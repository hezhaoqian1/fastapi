"""PR #83 Step 0 Semantic Lock: Cold OpenAPI Paths Smart-Union Bypass & Hot-Loop Cleanup."""

import cProfile
import gc
import json
import pstats
import threading
import warnings
import weakref
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Cookie, Depends, FastAPI, Header, Path, Query, Security
from fastapi.openapi import utils as openapi_utils
from fastapi.openapi.models import OpenAPI, Reference
from fastapi.openapi.utils import get_openapi
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, ConfigDict, Field, ValidationError


class _PR83Item(BaseModel):
    id: int
    name: str
    desc: str | None = None


class _PR83Constrained(BaseModel):
    x: int = Field(ge=5, le=10, multiple_of=2)


class _PR83UserValidationError(BaseModel):
    msg: str


_PR83UserValidationError.__name__ = "ValidationError"


def _reference_full_openapi(
    app: FastAPI, *, separate_input_output_schemas: bool = True
) -> dict[str, Any]:
    """Force full OpenAPI(**output) validation & jsonable_encoder via identity wrapper."""
    oai_mod: Any = openapi_utils
    orig_oai = oai_mod.OpenAPI
    orig_je = oai_mod.jsonable_encoder
    try:
        oai_mod.OpenAPI = lambda **kw: orig_oai(**kw)
        oai_mod.jsonable_encoder = lambda *a, **kw: orig_je(*a, **kw)
        return get_openapi(
            title=app.title,
            version=app.version,
            routes=app.routes,
            webhooks=app.webhooks.routes,
            separate_input_output_schemas=separate_input_output_schemas,
        )
    finally:
        oai_mod.OpenAPI = orig_oai
        oai_mod.jsonable_encoder = orig_je


def test_pr83_byte_exact_key_order_and_type_parity_mixed_param_and_noparam_paths() -> (
    None
):
    """Mixed param/no-param/multi-method/$ref/constrained/user-ValidationError parity."""
    api_key = APIKeyHeader(name="X-Key", auto_error=False)
    app = FastAPI(title="PR83 Parity Matrix", version="1.0.0")
    sub = APIRouter(prefix="/v1")

    # 1. All 4 ParameterInType values: path, query, header, cookie
    @sub.get("/p/{item_id:int}")
    async def ep_path(item_id: Annotated[int, Path()]) -> _PR83Item:
        return _PR83Item(id=item_id, name="p")

    @sub.get("/q")
    async def ep_query(q: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        return {"q": q}

    @sub.get("/h")
    async def ep_header(
        x_tok: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        return {"t": x_tok}

    @sub.get("/c")
    async def ep_cookie(
        sess: Annotated[str | None, Cookie()] = None,
    ) -> dict[str, Any]:
        return {"s": sess}

    # 2. Multi-method path: GET has params, POST has no params + requestBody
    @sub.get("/multi/{mid:int}")
    async def ep_multi_get(mid: int) -> _PR83Item:
        return _PR83Item(id=mid, name="m")

    @sub.post("/multi/{mid:int}")
    async def ep_multi_post(mid: int, body: _PR83Item) -> _PR83Item:
        return body

    # 3. No-param routes with requestBody, deprecated, Security, and inline constraints
    @sub.post("/noparam-body", deprecated=True)
    async def ep_noparam_body(
        body: _PR83Item,
        key: Annotated[str | None, Security(api_key)] = None,
    ) -> _PR83Item:
        return body

    @sub.get(
        "/noparam-constrained",
        responses={
            200: {
                "description": "OK",
                "content": {
                    "application/json": {
                        "schema": {
                            "type": "integer",
                            "minimum": 5,
                            "maximum": 10,
                            "multipleOf": 2,
                        }
                    }
                },
            }
        },
    )
    async def ep_noparam_constrained() -> int:
        return 6

    # 4. Route with $ref parameter + extra "in" key via openapi_extra (Reference allows extra)
    @sub.get(
        "/ref-param",
        openapi_extra={
            "parameters": [{"$ref": "#/components/parameters/Foo", "in": "query"}]
        },
    )
    async def ep_ref_param() -> dict[str, int]:
        return {"ok": 1}

    # 5. User model literally named "ValidationError" (overwritten by 422 definition)
    @sub.post("/user-ve")
    async def ep_user_ve(body: _PR83UserValidationError) -> _PR83UserValidationError:
        return body

    # 6. Custom non-standard HTTP method
    sub.add_api_route("/custom-meth", ep_noparam_constrained, methods=["CUSTOM"])

    app.include_router(sub)

    @app.webhooks.post("order-created")
    async def wh_order(body: _PR83Item) -> _PR83Item:
        return body

    for sep in (True, False):
        ref = _reference_full_openapi(app, separate_input_output_schemas=sep)
        fast = get_openapi(
            title=app.title,
            version=app.version,
            routes=app.routes,
            webhooks=app.webhooks.routes,
            separate_input_output_schemas=sep,
        )
        # Verify BOTH value equality AND exact insertion key order (sort_keys=False)!
        assert fast == ref
        assert json.dumps(fast, sort_keys=False) == json.dumps(ref, sort_keys=False)
        # Verify PathItem Schema float coercion preserved on no-param route
        sch = fast["paths"]["/v1/noparam-constrained"]["get"]["responses"]["200"][
            "content"
        ]["application/json"]["schema"]
        assert type(sch["minimum"]) is float and sch["minimum"] == 5.0
        assert type(sch["maximum"]) is float and sch["maximum"] == 10.0
        assert type(sch["multipleOf"]) is float and sch["multipleOf"] == 2.0
        # Verify 422 ValidationError overwrote user model
        assert (
            fast["components"]["schemas"]["ValidationError"]
            == openapi_utils.validation_error_definition
        )


def test_pr83_openapi_validation_error_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ValidationError preservation, mutated validation_error_definition & monkeypatch guards."""

    # 1. Invalid Schema.properties with None must still raise ValidationError
    class _BadSchema(BaseModel):
        model_config = ConfigDict(
            json_schema_extra=lambda s: s["properties"].__setitem__("bad", None)
        )
        x: int = 1

    app_bad = FastAPI(title="PR83 Bad")

    @app_bad.get("/bad/{item_id:int}")
    async def ep_bad(item_id: int) -> _BadSchema:
        return _BadSchema()

    with pytest.raises(ValidationError):
        app_bad.openapi()

    # 2. Mutated validation_error_definition with _sa_secret & None must fall back cleanly
    app_ve = FastAPI(title="PR83 VE Mutated")

    @app_ve.get("/items/{item_id:int}")
    async def ep_ve(item_id: int, q: str | None = None) -> dict[str, Any]:
        return {"id": item_id, "q": q}

    oai_mod: Any = openapi_utils
    ve_def: dict[str, Any] = oai_mod.validation_error_definition
    orig_ve_def = dict(ve_def)
    try:
        ve_def["_sa_secret"] = "hidden"
        ve_def["x-drop"] = None
        s_ve = get_openapi(title=app_ve.title, version="1.0.0", routes=app_ve.routes)
        ve_out = s_ve["components"]["schemas"]["ValidationError"]
        assert "_sa_secret" not in ve_out
        assert "x-drop" not in ve_out
    finally:
        ve_def.clear()
        ve_def.update(orig_ve_def)

    # 3. _get_param_model monkeypatch must still be invoked for scalar params
    pm_hits = 0
    orig_pm = oai_mod._get_param_model

    def _spy_pm(field: Any) -> Any:
        nonlocal pm_hits
        pm_hits += 1
        return orig_pm(field)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "_get_param_model", _spy_pm)
        _ = get_openapi(title=app_ve.title, version="1.0.0", routes=app_ve.routes)
    assert pm_hits >= 2

    # 4. OpenAPI monkeypatch must still receive full paths dict
    seen_paths_len = -1
    orig_oai = oai_mod.OpenAPI

    def _spy_oai(**kw: Any) -> Any:
        nonlocal seen_paths_len
        seen_paths_len = len(kw.get("paths") or {})
        return orig_oai(**kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "OpenAPI", _spy_oai)
        _ = get_openapi(title=app_ve.title, version="1.0.0", routes=app_ve.routes)
    assert seen_paths_len == 1


def test_pr83_concurrent_openapi_and_dynamic_app_gc() -> None:
    """8-thread concurrent get_openapi() parity + 20 dynamic apps GC (0/20)."""

    def _dep(tok: str = "t") -> str:
        return tok

    app = FastAPI(title="PR83 Concurrency")
    sub = APIRouter(prefix="/c")
    for i in range(60):

        def _mk(idx: int) -> Any:
            if idx % 2 == 0:

                async def _eg(
                    item_id: int,
                    q: str | None = None,
                    d: Annotated[str, Depends(_dep)] = "",
                ) -> _PR83Item:
                    return _PR83Item(id=item_id + idx, name=q or d)

                _eg.__name__ = f"eg_{idx}"
                return _eg

            async def _ep() -> dict[str, int]:
                return {"idx": idx}

            _ep.__name__ = f"ep_{idx}"
            return _ep

        if i % 2 == 0:
            sub.get(f"/p_{i}/{{item_id:int}}")(_mk(i))
        else:
            sub.get(f"/s_{i}")(_mk(i))
    app.include_router(sub)

    barrier = threading.Barrier(8)
    outputs: list[str] = [""] * 8
    errors: list[str] = []

    def _worker(tid: int) -> None:
        try:
            barrier.wait(timeout=10)
            s = get_openapi(title=app.title, version="1.0.0", routes=app.routes)
            outputs[tid] = json.dumps(s, sort_keys=False)
        except Exception as exc:
            errors.append(f"tid={tid}: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert all(outputs)
    assert len(set(outputs)) == 1

    # Dynamic app GC check (0/20 alive)
    refs: list[weakref.ReferenceType[FastAPI]] = []
    for k in range(20):
        da = FastAPI(title=f"DynPR83_{k}")

        @da.get(f"/d_{k}/{{item_id:int}}")
        async def _dyn_ep(item_id: int, q: str | None = None) -> _PR83Item:
            return _PR83Item(id=item_id, name=q or "x")

        _ = da.openapi()
        refs.append(weakref.ref(da))
        del da
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0


def test_pr83_structural_cprofile_and_path_union_bypass_verified() -> None:
    """Structural cProfile, strict/rebuild guards, and param-bearing paths union bypass."""

    def shared_dep(token: str = "t") -> str:
        return token

    app = FastAPI(title="PR83 Structural 150")
    for r in range(3):
        sub = APIRouter(prefix=f"/g{r}")
        for j in range(50):

            def _make(ri: int, ji: int) -> Any:
                if ji % 2 == 0:

                    async def ep_g(
                        item_id: int,
                        q: str | None = None,
                        dep: Annotated[str, Depends(shared_dep)] = "",
                    ) -> _PR83Item:
                        return _PR83Item(id=item_id, name=f"{q or dep}-{ri}-{ji}")

                    ep_g.__name__ = f"g_{ri}_{ji}"
                    return ep_g

                async def ep_p(
                    item_id: int,
                    body: _PR83Item,
                    dep: Annotated[str, Depends(shared_dep)] = "",
                ) -> _PR83Item:
                    return _PR83Item(id=item_id, name=f"{body.name}-{dep}")

                ep_p.__name__ = f"p_{ri}_{ji}"
                return ep_p

            if j % 2 == 0:
                sub.get(f"/r_{r}_{j}/{{item_id:int}}")(_make(r, j))
            else:
                sub.post(f"/r_{r}_{j}/{{item_id:int}}")(_make(r, j))
        app.include_router(sub)

    assert openapi_utils._can_skip_param_path_item_validation() is True

    pr = cProfile.Profile()
    pr.enable()
    schema = app.openapi()
    pr.disable()

    assert len(schema["paths"]) == 150
    ref = _reference_full_openapi(app)
    assert json.dumps(schema, sort_keys=False) == json.dumps(ref, sort_keys=False)

    st: Any = pstats.Stats(pr)
    je_calls = 0
    plain_calls = 0
    pm_calls = 0
    for (fname, _ln, fn), (cc, _nc, _tt, _ct, _callers) in st.stats.items():
        norm = fname.replace("\\", "/").lower()
        if norm.endswith("encoders.py") and fn == "jsonable_encoder":
            je_calls += cc
        elif norm.endswith("_compat/v2.py") and fn == "_is_plain_json_value":
            plain_calls += cc
        elif (
            norm.endswith("openapi/utils.py")
            and fn == "_get_param_model_and_flat_fields"
        ):
            pm_calls += cc

    assert je_calls == 0, f"jsonable_encoder called {je_calls} times"
    assert plain_calls <= 80, f"_is_plain_json_value called {plain_calls} times"
    assert pm_calls == 0, f"_get_param_model_and_flat_fields called {pm_calls} times"

    # Guard 1: OpenAPI.model_config["strict"] = True disables param-path union skip.
    orig_strict = OpenAPI.model_config.get("strict", False)
    try:
        OpenAPI.model_config["strict"] = True
        assert openapi_utils._can_skip_param_path_item_validation() is False
    finally:
        if orig_strict:
            OpenAPI.model_config["strict"] = orig_strict
        else:
            OpenAPI.model_config.pop("strict", None)

    # Guard 2: OpenAPI.model_rebuild(force=True) invalidates validator cache and re-verifies.
    OpenAPI.model_rebuild(force=True)
    assert openapi_utils._can_skip_param_path_item_validation() is True
    assert openapi_utils._VERIFIED_PARAM_PATH_SKIP[0] is OpenAPI.__pydantic_validator__


def test_pr83_gate2_hardening_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lock all Gate-2 Pass-1 [P1]/[P2] hardening edge cases."""

    # 1. [P1 #1a] Non-exact-str key (bytes) in paths mixed with param-bearing path
    # must preserve PathItem validation (minimum=5.0 float) and emit zero warnings.
    app_bytes = FastAPI(title="PR83 BytesPath")

    @app_bytes.get("/p/{item_id:int}")
    async def ep_p(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    @app_bytes.get(
        "/s",
        responses={
            200: {
                "description": "OK",
                "content": {
                    "application/json": {"schema": {"type": "integer", "minimum": 5}}
                },
            }
        },
    )
    async def ep_s() -> int:
        return 5

    route_any: Any = app_bytes.routes[-1]
    route_any.path_format = b"/s"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        schema_b = get_openapi(
            title=app_bytes.title, version=app_bytes.version, routes=app_bytes.routes
        )
    assert not caught, f"Unexpected warnings: {[str(w.message) for w in caught]}"
    sch_b = schema_b["paths"]["/s"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    assert type(sch_b["minimum"]) is float and sch_b["minimum"] == 5.0
    ref_b = _reference_full_openapi(app_bytes)
    assert schema_b == ref_b

    # 1b. [P1 #1b] str subclass key in paths mixed with param-bearing path must
    # not bypass OpenAPI validation / key normalization.
    class _MyPathStr(str):
        pass

    app_sub = FastAPI(title="PR83 SubStrPath")

    @app_sub.get("/p/{item_id:int}")
    async def ep_sub_p(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    @app_sub.get("/s")
    async def ep_sub_s() -> dict[str, int]:
        return {"ok": 1}

    route_sub_any: Any = app_sub.routes[-1]
    route_sub_any.path_format = _MyPathStr("/s")
    schema_sub = get_openapi(
        title=app_sub.title, version=app_sub.version, routes=app_sub.routes
    )
    assert all(type(k) is str for k in schema_sub["paths"])
    assert schema_sub == _reference_full_openapi(app_sub)

    # 2. [P2 #2a] Monkeypatching OpenAPI.__init__ must observe full paths dict.
    app_init = FastAPI(title="PR83 InitSpy")

    @app_init.get("/p/{item_id:int}")
    async def ep_init_p(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    seen_init_paths: list[dict[str, Any]] = []
    orig_init = OpenAPI.__init__

    def _spy_init(self: Any, /, **data: Any) -> None:
        seen_init_paths.append(dict(data.get("paths") or {}))
        orig_init(self, **data)

    with monkeypatch.context() as mp:
        mp.setattr(OpenAPI, "__init__", _spy_init)
        _ = get_openapi(title="t", version="1", routes=app_init.routes)
    assert len(seen_init_paths) == 1
    assert "/p/{item_id}" in seen_init_paths[0]

    # 2b. [P2 #2b] Overriding OpenAPI.model_post_init must observe full paths & preserve mutations.
    seen_post_paths: list[list[str]] = []

    def _spy_post_init(self: Any, context: Any) -> None:
        if isinstance(self.paths, dict):
            seen_post_paths.append(list(self.paths.keys()))
            self.paths["/injected"] = {"x-injected": True}

    with monkeypatch.context() as mp:
        mp.setattr(OpenAPI, "model_post_init", _spy_post_init)
        mp.setattr(OpenAPI, "__pydantic_post_init__", "model_post_init")
        OpenAPI.model_rebuild(force=True)
        try:
            assert openapi_utils._can_skip_param_path_item_validation() is False
            s_post = get_openapi(title="t", version="1", routes=app_init.routes)
        finally:
            mp.undo()
            OpenAPI.model_rebuild(force=True)
    assert seen_post_paths == [["/p/{item_id}"]]
    assert s_post["paths"]["/injected"] == {"x-injected": True}

    # 2c. [P2 #2c] String-mutating OpenAPI.model_config (str_to_lower=True) must
    # still transform param-bearing path keys.
    app_lower = FastAPI(title="PR83 Lower")

    @app_lower.get("/Items/{item_id:int}")
    async def ep_lower(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    orig_lower = OpenAPI.model_config.get("str_to_lower")
    try:
        OpenAPI.model_config["str_to_lower"] = True
        OpenAPI.model_rebuild(force=True)
        s_lower = get_openapi(title="t", version="1", routes=app_lower.routes)
        assert "/items/{item_id}" in s_lower["paths"]
        assert "/Items/{item_id}" not in s_lower["paths"]
    finally:
        if orig_lower is None:
            OpenAPI.model_config.pop("str_to_lower", None)
        else:
            OpenAPI.model_config["str_to_lower"] = orig_lower
        OpenAPI.model_rebuild(force=True)

    # 2d. [P2 #2d] Reference.model_config["populate_by_name"] = True must disable skip
    # so {"ref": ..., "in": "query"} matches Reference strictly just like baseline.
    orig_pbn = Reference.model_config.get("populate_by_name")
    try:
        Reference.model_config["populate_by_name"] = True
        OpenAPI.model_rebuild(force=True)
        assert openapi_utils._can_skip_param_path_item_validation() is False
    finally:
        if orig_pbn is None:
            Reference.model_config.pop("populate_by_name", None)
        else:
            Reference.model_config["populate_by_name"] = orig_pbn
        OpenAPI.model_rebuild(force=True)

    # 3. [P2 #3] str subclass method overriding .lower() must be invoked.
    class _CustomMethod(str):
        def lower(self) -> str:
            return "x-get"

    app_meth = FastAPI(title="PR83 CustomMethod")

    async def ep_meth() -> dict[str, int]:
        return {"ok": 1}

    app_meth.add_api_route("/m", ep_meth, methods=["GET"])
    route_meth_any: Any = app_meth.routes[-1]
    route_meth_any.methods = {_CustomMethod("GET")}
    s_meth = app_meth.openapi()
    assert "x-get" in s_meth["paths"]["/m"]
    assert "get" not in s_meth["paths"]["/m"]
