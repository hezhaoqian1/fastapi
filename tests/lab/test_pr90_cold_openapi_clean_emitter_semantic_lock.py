"""PR #90 Step 0 Semantic Lock: lazy fastapi.openapi.models import & pure-Python exact clean OpenAPI emitter."""

import gc
import hashlib
import json
import subprocess
import sys
import threading
import weakref
from enum import Enum, StrEnum
from typing import Annotated, Any, Literal

import pytest
from fastapi import Depends, FastAPI, Query
from fastapi.openapi import utils as openapi_utils
from fastapi.responses import PlainTextResponse
from fastapi.security import APIKeyHeader, HTTPBearer, OAuth2PasswordBearer
from pydantic import BaseModel, ConfigDict, Field, ValidationError, create_model


def _sha256_exact(schema: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(schema, sort_keys=False, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def _openapi_forced_fallback(
    app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Any]:
    """Generate OpenAPI schema forcing the full Pydantic OpenAPI(**output) + jsonable_encoder path."""
    from fastapi.openapi.models import OpenAPI as RealOpenAPI

    class _ForcedOpenAPI(RealOpenAPI):
        pass

    app.openapi_schema = None
    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "OpenAPI", _ForcedOpenAPI)
        res = app.openapi()
    app.openapi_schema = None
    return res


class _ColorEnum(StrEnum):
    RED = "red"
    BLUE = "blue"


class _Cat(BaseModel):
    kind: Literal["cat"] = "cat"
    meows: int = Field(default=1, ge=1, le=10, multiple_of=1)


class _Dog(BaseModel):
    kind: Literal["dog"] = "dog"
    barks: float = Field(default=2.5, gt=0.0, lt=100.0)


class _StrictExtra(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str = Field(min_length=2, max_length=8, pattern="^[A-Z]+$")
    zero_val: int = 0
    empty_str: str = ""
    false_flag: bool = False
    opt_none: str | None = None
    color: _ColorEnum = _ColorEnum.RED
    pet: Annotated[_Cat | _Dog, Field(discriminator="kind")]


def test_pr90_exact_sha256_key_order_parity_matrix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #1: Exact sort_keys=False SHA-256 parity across 200-route realistic app + mixed edge apps."""
    from benchmarks.lab.bench_uvicorn_realistic import build_realistic_app

    # 1. Full 200-route 34-model realistic app (separate_input_output_schemas=True and False)
    for sep_io in (True, False):
        real_app = build_realistic_app()
        real_app.separate_input_output_schemas = sep_io
        ref = _openapi_forced_fallback(real_app, monkeypatch)
        actual = real_app.openapi()
        assert actual == ref
        assert _sha256_exact(actual) == _sha256_exact(ref), (
            f"Exact key-order SHA mismatch for 200-route app (separate_input_output_schemas={sep_io})"
        )

    # 2. Mixed param-free + param-bearing + rich Info + constrained Schema + Discriminator + 204 + PlainText
    app_mixed = FastAPI(
        title="Mixed Parity App",
        version="2.3.4",
        summary="App summary",
        description="App description",
        terms_of_service="https://example.com/terms",
    )

    @app_mixed.get("/health", tags=["ops"])
    async def ep_health() -> dict[str, bool]:
        return {"ok": True}

    @app_mixed.get("/plain", response_class=PlainTextResponse)
    async def ep_plain() -> str:
        return "hi"

    @app_mixed.delete("/empty", status_code=204)
    async def ep_empty() -> None:
        return None

    @app_mixed.post("/body-only", response_model=_StrictExtra)
    async def ep_body_only(item: _StrictExtra) -> _StrictExtra:
        return item

    @app_mixed.get("/unann", response_model=None)
    async def ep_unann(q: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        return {"q": q}

    ref_mixed = _openapi_forced_fallback(app_mixed, monkeypatch)
    act_mixed = app_mixed.openapi()
    assert act_mixed == ref_mixed
    assert _sha256_exact(act_mixed) == _sha256_exact(ref_mixed)

    # 3. Fallback-triggering features (enum with None, json_schema_extra, contact/license/servers/tags/external_docs/securitySchemes/webhooks)
    class _WithExtraAndNullEnum(BaseModel):
        model_config = ConfigDict(json_schema_extra={"x-custom": "keep-me"})
        x: int = Field(default=1, json_schema_extra={"enum": [1, None, 2]})

    app_full = FastAPI(
        title="Full Meta App",
        version="1.0.0",
        contact={"name": "Team", "url": "https://example.com", "email": "a@b.com"},
        license_info={"name": "MIT", "url": "https://opensource.org/licenses/MIT"},
        servers=[{"url": "https://api.example.com", "description": "prod"}],
        openapi_tags=[{"name": "meta", "description": "Meta endpoints"}],
    )
    oauth2 = OAuth2PasswordBearer(tokenUrl="token")
    bearer = HTTPBearer()
    api_key = APIKeyHeader(name="X-API-Key")

    @app_full.post("/sec", tags=["meta"])
    async def ep_sec(
        body: _WithExtraAndNullEnum,
        _t1: Annotated[str, Depends(oauth2)],
        _t2: Annotated[Any, Depends(bearer)],
        _t3: Annotated[str, Depends(api_key)],
    ) -> _WithExtraAndNullEnum:
        return body

    @app_full.webhooks.post("on-event")
    def wh_event(body: _Cat) -> dict[str, bool]:
        return {"ok": True}

    ref_full = _openapi_forced_fallback(app_full, monkeypatch)
    act_full = app_full.openapi()
    assert act_full == ref_full
    assert _sha256_exact(act_full) == _sha256_exact(ref_full)


def test_pr90_mutation_isolation_lock() -> None:
    """Lock #2: Mutating app.openapi() result must NEVER mutate route.tags, sibling routes, or module globals."""
    shared_tags: list[str | Enum] = ["shared-tag"]
    app = FastAPI()

    @app.get("/r1", tags=shared_tags)
    async def ep_r1(q: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        return {"q": q}

    @app.get("/r2", tags=shared_tags)
    async def ep_r2(q: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        return {"q": q}

    orig_val_err_props = set(openapi_utils.validation_error_definition["properties"])
    spec = app.openapi()

    # Mutate tags, parameter nested anyOf list, and ValidationError component schema
    spec["paths"]["/r1"]["get"]["tags"].append("MUTATED")
    p1_schema = spec["paths"]["/r1"]["get"]["parameters"][0]["schema"]
    assert "anyOf" in p1_schema
    p1_schema["anyOf"].append({"type": "integer"})
    spec["components"]["schemas"]["ValidationError"]["properties"]["injected"] = {
        "type": "string"
    }

    assert shared_tags == ["shared-tag"], f"route.tags mutated: {shared_tags}"
    for r in app.routes:
        if getattr(r, "path", None) in ("/r1", "/r2"):
            assert getattr(r, "tags", None) == ["shared-tag"]
    assert spec["paths"]["/r2"]["get"]["tags"] == ["shared-tag"]
    p2_schema = spec["paths"]["/r2"]["get"]["parameters"][0]["schema"]
    assert len(p2_schema["anyOf"]) == 2, f"Sibling route schema aliased: {p2_schema}"
    assert (
        set(openapi_utils.validation_error_definition["properties"])
        == orig_val_err_props
    ), "Module global validation_error_definition was mutated!"


def test_pr90_validation_errors_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #3: ValidationError parity, post-import & pre-import monkeypatches, and PEP 562 module exports."""
    # 1. Invalid OpenAPI inputs must still raise Pydantic ValidationError identically
    app_bad_contact = FastAPI(contact={"url": "not-a-valid-url"})

    @app_bad_contact.get("/x")
    async def ep_x() -> dict[str, int]:
        return {"x": 1}

    with pytest.raises(ValidationError):
        app_bad_contact.openapi()

    bad_extras: tuple[dict[str, Any], ...] = (
        {"minLength": -1},
        {"multipleOf": 0},
        {"type": "bogus-json-type"},
    )
    for bad_extra in bad_extras:

        class _BadSchemaModel(BaseModel):
            model_config = ConfigDict(json_schema_extra=bad_extra)
            a: str

        app_bad = FastAPI()

        @app_bad.post("/bad")
        async def ep_bad(m: _BadSchemaModel) -> _BadSchemaModel:
            return m

        with pytest.raises(ValidationError):
            app_bad.openapi()

    # Non-strict Pydantic Schema coerces bool minLength=True -> 1 (must match fallback identically!)
    bool_extra: dict[str, Any] = {"minLength": True}

    class _BoolMinLenModel(BaseModel):
        model_config = ConfigDict(json_schema_extra=bool_extra)
        a: str

    app_bool_ml = FastAPI()

    @app_bool_ml.post("/bool-ml")
    async def ep_bool_ml(m: _BoolMinLenModel) -> _BoolMinLenModel:
        return m

    ref_bml = _openapi_forced_fallback(app_bool_ml, monkeypatch)
    act_bml = app_bool_ml.openapi()
    assert act_bml == ref_bml and _sha256_exact(act_bml) == _sha256_exact(ref_bml)

    # 2. Post-import monkeypatches (OpenAPI, OpenAPI.model_post_init, BaseModel.model_dump, jsonable_encoder)
    app_mp = FastAPI()

    @app_mp.get("/ok")
    async def ep_ok(q: int = 1) -> dict[str, int]:
        return {"q": q}

    from fastapi.openapi.models import OpenAPI as RealOpenAPI

    oai_calls = 0

    class _SpyOpenAPI(RealOpenAPI):
        def __init__(self, **data: Any) -> None:
            nonlocal oai_calls
            oai_calls += 1
            super().__init__(**data)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "OpenAPI", _SpyOpenAPI)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert oai_calls == 1

    init_calls = 0
    orig_init = RealOpenAPI.__init__

    def _spy_init(self: Any, **data: Any) -> None:
        nonlocal init_calls
        init_calls += 1
        orig_init(self, **data)

    with monkeypatch.context() as mp:
        mp.setattr(RealOpenAPI, "__init__", _spy_init)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert init_calls == 1

    enc_calls = 0
    openapi_utils_any: Any = openapi_utils
    orig_enc = openapi_utils_any.jsonable_encoder

    def _spy_enc(*args: Any, **kwargs: Any) -> Any:
        nonlocal enc_calls
        enc_calls += 1
        return orig_enc(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "jsonable_encoder", _spy_enc)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert enc_calls >= 1

    dump_calls = 0
    orig_dump = BaseModel.model_dump

    def _spy_dump(self: BaseModel, *args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal dump_calls
        dump_calls += 1
        return orig_dump(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(BaseModel, "model_dump", _spy_dump)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert dump_calls >= 1

    # 3. Export compatibility on fastapi.openapi.utils
    u_dir = dir(openapi_utils)
    for export_name in ("OpenAPI", "Operation", "Parameter", "PathItem", "Reference"):
        assert export_name in u_dir
        assert getattr(openapi_utils, export_name) is not None

    # 4. Pre-import BaseModel.__init__ monkeypatch in a fresh subprocess must be observed
    probe_script = (
        "from pydantic import BaseModel\n"
        "orig = BaseModel.__init__\n"
        "hits = 0\n"
        "def spy(self, *a, **kw):\n"
        "    global hits; hits += 1; return orig(self, *a, **kw)\n"
        "BaseModel.__init__ = spy\n"
        "from fastapi import FastAPI\n"
        "app = FastAPI()\n"
        "@app.get('/p')\n"
        "def p(x: int = 1): return {'x': x}\n"
        "_ = app.openapi()\n"
        "assert hits >= 1, f'pre-import BaseModel.__init__ patch bypassed: {hits}'\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"Pre-import probe failed:\n{proc.stderr}"


def test_pr90_concurrency_and_dynamic_app_gc_zero_leak() -> None:
    """Lock #4: 16-thread concurrent cold app.openapi() parity & 0/20 dynamic app/model GC leaks."""
    # 1. 16-thread barrier concurrent cold openapi()
    app_conc = FastAPI(title="Concurrent OpenAPI")

    @app_conc.post("/items/{item_id}", response_model=_StrictExtra)
    async def ep_conc(
        item_id: int, body: _StrictExtra, q: str | None = None
    ) -> _StrictExtra:
        return body

    barrier = threading.Barrier(16)
    shas: list[str] = []
    errs: list[BaseException] = []
    lock = threading.Lock()

    def _worker() -> None:
        try:
            barrier.wait(timeout=10.0)
            s = app_conc.openapi()
            h = _sha256_exact(s)
            with lock:
                shas.append(h)
        except BaseException as exc:
            with lock:
                errs.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20.0)
    assert errs == [], f"Concurrent openapi() errors: {errs}"
    assert len(shas) == 16 and len(set(shas)) == 1

    # 2. 20 dynamic FastAPI + dynamic create_model apps -> 0/20 surviving weakrefs after gc.collect()
    app_refs: list[weakref.ReferenceType[FastAPI]] = []
    model_refs: list[weakref.ReferenceType[type[BaseModel]]] = []
    for i in range(20):
        dyn_model = create_model(
            f"_PR90DynModel_{i}",
            ident=(int, Field(ge=0)),
            label=(str, ...),
        )
        dyn_app = FastAPI(title=f"DynApp-{i}")

        def _make_ep(m_cls: type[BaseModel]) -> Any:
            async def _ep(payload: Any) -> Any:
                return payload

            _ep.__annotations__ = {"payload": m_cls, "return": m_cls}
            return _ep

        dyn_app.post(f"/dyn/{i}", response_model=dyn_model)(_make_ep(dyn_model))
        spec_i = dyn_app.openapi()
        assert f"/dyn/{i}" in spec_i["paths"]
        app_refs.append(weakref.ref(dyn_app))
        model_refs.append(weakref.ref(dyn_model))
        del spec_i, dyn_app, dyn_model

    gc.collect()
    gc.collect()
    alive_apps = sum(1 for r in app_refs if r() is not None)
    alive_models = sum(1 for r in model_refs if r() is not None)
    assert alive_apps == 0, f"Dynamic apps leaked: {alive_apps}/20"
    assert alive_models == 0, f"Dynamic models leaked: {alive_models}/20"
