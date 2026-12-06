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


def test_pr90_cold_structural_lazy_import_and_preimport_patches() -> None:
    """Lock #5: Cold 200-route & param-free app.openapi() must NOT import
    fastapi.openapi.models or email_validator, and must honor pre-import
    BaseModel.model_dump, @wraps, jsonable_encoder, direct setattr, and
    active Pydantic plugins without bypass.
    """
    # 1. Cold 200-route realistic app must keep fastapi.openapi.models & email_validator unloaded
    #    and match OpenAPI(**spec) / warm OpenAPI(**output) exact sort_keys=False SHA-256.
    cold_script = (
        "import hashlib, json, sys\n"
        "from benchmarks.lab.bench_uvicorn_realistic import build_realistic_app\n"
        "assert 'fastapi.openapi.models' not in sys.modules\n"
        "assert 'email_validator' not in sys.modules\n"
        "app = build_realistic_app()\n"
        "cold_spec = app.openapi()\n"
        "assert 'fastapi.openapi.models' not in sys.modules, 'openapi.models eagerly imported!'\n"
        "assert 'email_validator' not in sys.modules, 'email_validator eagerly imported!'\n"
        "assert list(cold_spec.keys()) == ['openapi', 'info', 'paths', 'components']\n"
        "cold_sha = hashlib.sha256(json.dumps(cold_spec, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
        "# Also verify param-free routes (with requestBody, deprecated, multi-method order, int->float)\n"
        "from fastapi import FastAPI\n"
        "from pydantic import BaseModel, Field\n"
        "class Item(BaseModel):\n"
        "    count: int = Field(ge=1, multiple_of=2)\n"
        "    note: str | None = None\n"
        "pf = FastAPI(title='PF', summary='Sum', description='Desc', terms_of_service='https://ex.com', version='2.0')\n"
        "@pf.post('/items', deprecated=True, response_model=Item)\n"
        "def create_item(body: Item) -> Item: return body\n"
        "@pf.get('/items')\n"
        "def list_items() -> dict[str, int]: return {'n': 0}\n"
        "pf_cold = pf.openapi()\n"
        "assert 'fastapi.openapi.models' not in sys.modules, 'param-free imported openapi.models!'\n"
        "assert list(pf_cold['info'].keys()) == ['title', 'summary', 'description', 'termsOfService', 'version']\n"
        "assert list(pf_cold['paths']['/items'].keys()) == ['get', 'post']\n"
        "pf_cold_sha = hashlib.sha256(json.dumps(pf_cold, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
        "# Now force full Pydantic fallback via jsonable_encoder spy and verify exact SHA-256 parity\n"
        "import fastapi.openapi.utils as u\n"
        "orig_enc = u.jsonable_encoder\n"
        "u.jsonable_encoder = lambda *a, **kw: orig_enc(*a, **kw)\n"
        "app.openapi_schema = None\n"
        "warm_spec = app.openapi()\n"
        "pf.openapi_schema = None\n"
        "pf_warm = pf.openapi()\n"
        "assert 'fastapi.openapi.models' in sys.modules\n"
        "warm_sha = hashlib.sha256(json.dumps(warm_spec, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
        "pf_warm_sha = hashlib.sha256(json.dumps(pf_warm, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
        "assert cold_sha == warm_sha, f'200-route mismatch: {cold_sha} != {warm_sha}'\n"
        "assert pf_cold_sha == pf_warm_sha, f'param-free mismatch: {pf_cold_sha} != {pf_warm_sha}'\n"
    )
    proc_cold = subprocess.run(
        [sys.executable, "-c", cold_script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc_cold.returncode == 0, (
        f"Cold structural probe failed:\nSTDOUT:\n{proc_cold.stdout}\nSTDERR:\n{proc_cold.stderr}"
    )

    # 2. Pre-import BaseModel.model_dump (including @functools.wraps) must NOT be bypassed
    #    on either clean apps or apps with servers (fallback ser.to_json path).
    for use_wraps in (False, True):
        for with_servers in (False, True):
            wrap_dec = "@functools.wraps(orig)\n" if use_wraps else ""
            srv_arg = (
                "servers=[{'url': 'https://api.example.com'}]" if with_servers else ""
            )
            dump_script = (
                "import functools\n"
                "from pydantic import BaseModel\n"
                "orig = BaseModel.model_dump\n"
                "hits = 0\n"
                f"{wrap_dec}"
                "def spy(self, *a, **kw):\n"
                "    global hits; hits += 1; return orig(self, *a, **kw)\n"
                "BaseModel.model_dump = spy\n"
                "from fastapi import FastAPI\n"
                f"app = FastAPI({srv_arg})\n"
                "@app.get('/p')\n"
                "def p(x: int = 1): return {'x': x}\n"
                "_ = app.openapi()\n"
                "assert hits >= 1, f'pre-import model_dump bypassed: hits={hits}'\n"
            )
            proc_dump = subprocess.run(
                [sys.executable, "-c", dump_script],
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert proc_dump.returncode == 0, (
                f"Pre-import model_dump (wraps={use_wraps}, servers={with_servers}) failed:\n"
                f"{proc_dump.stderr}"
            )

    # 3. Pre-import fastapi.encoders.jsonable_encoder & direct setattr(utils, 'OpenAPI', ...)
    #    without prior getattr, plus pre-import models.OpenAPI subclass & active Pydantic plugin.
    guard_scripts = [
        (
            "preimport_jsonable_encoder",
            "import fastapi.encoders as enc\n"
            "orig = enc.jsonable_encoder\n"
            "hits = 0\n"
            "def spy(*a, **kw):\n"
            "    global hits; hits += 1; return orig(*a, **kw)\n"
            "enc.jsonable_encoder = spy\n"
            "from fastapi import FastAPI\n"
            "app = FastAPI()\n"
            "@app.get('/e')\n"
            "def e(): return {'ok': 1}\n"
            "_ = app.openapi()\n"
            "assert hits >= 1, f'pre-import jsonable_encoder bypassed: {hits}'\n",
        ),
        (
            "direct_setattr_without_getattr",
            "import fastapi.openapi.utils as u\n"
            "hits = 0\n"
            "def fake_oai(**kw):\n"
            "    global hits; hits += 1; return kw\n"
            "u.OpenAPI = fake_oai\n"
            "from fastapi import FastAPI\n"
            "app = FastAPI()\n"
            "@app.get('/s')\n"
            "def s(): return {'ok': 1}\n"
            "_ = app.openapi()\n"
            "assert hits == 1, f'direct setattr bypassed: {hits}'\n",
        ),
        (
            "preimport_models_openapi_subclass",
            "import fastapi.openapi.models as m\n"
            "hits = 0\n"
            "class SubOAI(m.OpenAPI):\n"
            "    def __init__(self, **kw):\n"
            "        global hits; hits += 1; super().__init__(**kw)\n"
            "m.OpenAPI = SubOAI\n"
            "from fastapi import FastAPI\n"
            "app = FastAPI()\n"
            "@app.get('/m')\n"
            "def ep(): return {'ok': 1}\n"
            "_ = app.openapi()\n"
            "assert hits == 1, f'pre-import models.OpenAPI subclass bypassed: {hits}'\n",
        ),
        (
            "active_pydantic_plugin",
            "import pydantic.plugin._loader as pl\n"
            "hits = 0\n"
            "class SpyPlugin:\n"
            "    def new_schema_validator(self, schema, schema_type, schema_type_path, schema_kind, config, plugin_settings):\n"
            "        global hits\n"
            "        if schema_type_path.name == 'OpenAPI':\n"
            "            hits += 1\n"
            "        return None, None, None\n"
            "pl.get_plugins()\n"
            "pl._plugins = {'spy': SpyPlugin()}\n"
            "from fastapi import FastAPI\n"
            "app = FastAPI()\n"
            "@app.get('/pl')\n"
            "def ep(): return {'ok': 1}\n"
            "_ = app.openapi()\n"
            "assert hits >= 1, f'active pydantic plugin bypassed: {hits}'\n",
        ),
        (
            "schema_config_mutation_warm",
            "import fastapi.openapi.models as m\n"
            "m.OpenAPI.model_config['strict'] = True\n"
            "from fastapi import FastAPI\n"
            "from pydantic import BaseModel, Field\n"
            "class M(BaseModel):\n"
            "    x: int = Field(ge=1)\n"
            "app = FastAPI()\n"
            "@app.get('/c', response_model=M)\n"
            "def ep(): return {'x': 1}\n"
            "import fastapi.openapi.utils as u\n"
            "assert u._can_use_clean_openapi_emitter() is False\n",
        ),
    ]
    for label, script in guard_scripts:
        proc_g = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc_g.returncode == 0, (
            f"Guard probe {label!r} failed:\nSTDOUT:\n{proc_g.stdout}\nSTDERR:\n{proc_g.stderr}"
        )


def test_pr90_gate2_pass1_guards_and_smart_union_parity() -> None:
    """Lock #6 (Gate-2 Pass-1 RED->GREEN):
    1. Temporary monkeypatch on fastapi.openapi.models.OpenAPI / Schema or
       sys.modules['fastapi.openapi.models'] before first load must NOT poison
       cached defaults, must NOT strip default=None via default_oai_serialization,
       must recover _can_use_clean_openapi_emitter() == True, and must not leak
       dynamic patched classes after gc.collect().
    2. Replacing __pydantic_validator__ / __pydantic_serializer__ on an unbuilt
       defer_build=True OpenAPI model (MockValSer) must NOT be bypassed.
    3. Blocking pydantic.plugin._loader (sys.modules[...] = None) or non-callable
       get_plugins must fail closed without raising ModuleNotFoundError.
    4. Smart-union parity for param-free inline Body(ge=1, multiple_of=2) (POST before GET),
       inline response Annotated[int, Field(le=100)], and $ref + int minimum coercion.
    5. Replacing pydantic.BaseModel subclass or utils.OpenAPI with models=None in sys.modules.
    """
    probes = [
        (
            "temp_models_openapi_no_poison_no_leak",
            "import gc, weakref\n"
            "import fastapi.openapi.models as m\n"
            "import fastapi.openapi.utils as u\n"
            "from fastapi import FastAPI\n"
            "a0 = FastAPI(); a0.get('/0')(lambda: {'ok': 1}); a0.openapi()\n"
            "assert m.OpenAPI.__pydantic_complete__ is False, 'warm clean emitter triggered model_rebuild!'\n"
            "hits = 0\n"
            "seen_default_none = False\n"
            "orig_oai = m.OpenAPI\n"
            "def _run_patched():\n"
            "    class _LocalSub(orig_oai):\n"
            "        def __init__(self, **kw):\n"
            "            global hits, seen_default_none\n"
            "            hits += 1\n"
            "            p = kw.get('paths', {}).get('/1', {}).get('get', {}).get('parameters', [])\n"
            "            if p and 'default' in p[0].get('schema', {}) and p[0]['schema']['default'] is None:\n"
            "                seen_default_none = True\n"
            "            super().__init__(**kw)\n"
            "    ref = weakref.ref(_LocalSub)\n"
            "    m.OpenAPI = _LocalSub\n"
            "    try:\n"
            "        a1 = FastAPI()\n"
            "        @a1.get('/1')\n"
            "        def ep1(q: str | None = None): return {'q': q}\n"
            "        a1.openapi()\n"
            "    finally:\n"
            "        m.OpenAPI = orig_oai\n"
            "    return ref\n"
            "ref = _run_patched()\n"
            "assert hits == 1, f'expected 1 hit, got {hits}'\n"
            "assert seen_default_none, 'default_oai_serialization stripped default=None for patched m.OpenAPI'\n"
            "a2 = FastAPI(); a2.get('/2')(lambda: {'ok': 2}); a2.openapi()\n"
            "assert hits == 1, f'cross-test contamination! hits={hits}'\n"
            "assert u._can_use_clean_openapi_emitter() is True, 'fast path permanently disabled'\n"
            "gc.collect(); gc.collect()\n"
            "assert ref() is None, 'dynamic _LocalSub leaked in utils caches!'\n",
        ),
        (
            "temp_models_schema_and_fake_module_no_poison",
            "import gc, sys, types, weakref\n"
            "import fastapi.openapi.utils as u\n"
            "from fastapi import FastAPI\n"
            "fake_mod = types.ModuleType('fastapi.openapi.models')\n"
            "fake_hits = 0\n"
            "def _fake_oai(**kw):\n"
            "    global fake_hits; fake_hits += 1; return kw\n"
            "fake_mod.OpenAPI = _fake_oai\n"
            "sys.modules['fastapi.openapi.models'] = fake_mod\n"
            "try:\n"
            "    af = FastAPI(); af.get('/f')(lambda: {'ok': 1}); af.openapi()\n"
            "    assert fake_hits == 1\n"
            "finally:\n"
            "    del sys.modules['fastapi.openapi.models']\n"
            "assert u._can_use_clean_openapi_emitter() is True, 'fake module poisoned clean emitter'\n"
            "import fastapi.openapi.models as m\n"
            "orig_schema = m.Schema\n"
            "def _patch_schema():\n"
            "    class _TempSchema(orig_schema): pass\n"
            "    r = weakref.ref(_TempSchema)\n"
            "    m.Schema = _TempSchema\n"
            "    try:\n"
            "        assert u._can_use_clean_openapi_emitter() is False\n"
            "    finally:\n"
            "        m.Schema = orig_schema\n"
            "    return r\n"
            "sref = _patch_schema()\n"
            "assert u._can_use_clean_openapi_emitter() is True, 'Schema patch poisoned clean emitter'\n"
            "gc.collect(); gc.collect()\n"
            "assert sref() is None, '_TempSchema leaked in utils caches!'\n",
        ),
        (
            "unbuilt_defer_build_mock_val_ser_spy",
            "import fastapi.openapi.models as m\n"
            "from fastapi import FastAPI\n"
            "assert m.OpenAPI.__pydantic_complete__ is False\n"
            "orig_val = m.OpenAPI.__pydantic_validator__\n"
            "hits = 0\n"
            "class _SpyVal:\n"
            "    def validate_python(self, data, **kw):\n"
            "        global hits; hits += 1; return orig_val.validate_python(data, **kw)\n"
            "m.OpenAPI.__pydantic_validator__ = _SpyVal()\n"
            "app = FastAPI(); app.get('/x')(lambda: {'ok': 1}); app.openapi()\n"
            "assert hits == 1, f'unbuilt MockValSer validator spy bypassed: hits={hits}'\n",
        ),
        (
            "unbuilt_defer_build_mock_ser_spy",
            "import fastapi.openapi.models as m\n"
            "import fastapi.openapi.utils as u\n"
            "assert m.OpenAPI.__pydantic_complete__ is False\n"
            "class _SpySer: pass\n"
            "m.OpenAPI.__pydantic_serializer__ = _SpySer()\n"
            "assert u._can_use_clean_openapi_emitter() is False\n",
        ),
        (
            "plugin_loader_blocked_and_noncallable_fail_closed",
            "import sys, types\n"
            "import fastapi.openapi.utils as u\n"
            "orig = sys.modules.get('pydantic.plugin._loader')\n"
            "sys.modules['pydantic.plugin._loader'] = None\n"
            "try:\n"
            "    assert u._has_active_pydantic_plugin() is True\n"
            "    assert u._can_use_clean_openapi_emitter() is False\n"
            "finally:\n"
            "    if orig is not None: sys.modules['pydantic.plugin._loader'] = orig\n"
            "    else: sys.modules.pop('pydantic.plugin._loader', None)\n"
            "stub = types.ModuleType('pydantic.plugin._loader')\n"
            "stub.get_plugins = 123\n"
            "sys.modules['pydantic.plugin._loader'] = stub\n"
            "try:\n"
            "    assert u._has_active_pydantic_plugin() is True\n"
            "finally:\n"
            "    if orig is not None: sys.modules['pydantic.plugin._loader'] = orig\n"
            "    else: sys.modules.pop('pydantic.plugin._loader', None)\n",
        ),
        (
            "pydantic_base_model_replaced_and_utils_openapi_with_models_none",
            "import sys\n"
            "import pydantic\n"
            "import fastapi.openapi.utils as u\n"
            "from fastapi import FastAPI\n"
            "orig_bm = pydantic.BaseModel\n"
            "class _SubBM(orig_bm): pass\n"
            "pydantic.BaseModel = _SubBM\n"
            "try:\n"
            "    assert u._can_use_clean_openapi_emitter() is False\n"
            "finally:\n"
            "    pydantic.BaseModel = orig_bm\n"
            "assert u._can_use_clean_openapi_emitter() is True\n"
            "sys.modules['fastapi.openapi.models'] = None\n"
            "hits = 0\n"
            "def _fake(**kw):\n"
            "    global hits; hits += 1; return kw\n"
            "u.OpenAPI = _fake\n"
            "app = FastAPI(); app.get('/n')(lambda: {'ok': 1}); app.openapi()\n"
            "assert hits == 1\n",
        ),
        (
            "smart_union_inline_constraints_and_ref_coercion",
            "import hashlib, json, sys\n"
            "from typing import Annotated\n"
            "from fastapi import Body, FastAPI\n"
            "from pydantic import Field, RootModel\n"
            "class MyRootInt(RootModel[int]): pass\n"
            "app = FastAPI(title='SmartUnion')\n"
            "@app.post('/inline')\n"
            "def post_inline(x: Annotated[int, Body(ge=1, multiple_of=2)]) -> Annotated[int, Field(le=100)]:\n"
            "    return x\n"
            "@app.get('/inline')\n"
            "def get_inline() -> Annotated[int, Field(le=100)]:\n"
            "    return 1\n"
            "@app.post('/refc')\n"
            "def post_refc(x: Annotated[MyRootInt, Body(json_schema_extra={'minimum': 1})]) -> MyRootInt:\n"
            "    return x\n"
            "cold = app.openapi()\n"
            "assert 'fastapi.openapi.models' not in sys.modules\n"
            "assert list(cold['paths']['/inline'].keys()) == ['get', 'post']\n"
            "assert cold['paths']['/refc']['post']['requestBody']['content']['application/json']['schema'] == {'$ref': '#/components/schemas/MyRootInt', 'minimum': 1.0}\n"
            "cold_sha = hashlib.sha256(json.dumps(cold, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
            "# Also verify unknown extra key ('ge') on $ref safely bails with exact parity\n"
            "app_extra = FastAPI(title='SmartUnionExtra')\n"
            "@app_extra.post('/refge')\n"
            "def post_refge(x: Annotated[MyRootInt, Body(ge=1)]) -> MyRootInt:\n"
            "    return x\n"
            "extra_spec = app_extra.openapi()\n"
            "extra_sha = hashlib.sha256(json.dumps(extra_spec, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
            "import fastapi.openapi.utils as u\n"
            "orig_enc = u.jsonable_encoder\n"
            "u.jsonable_encoder = lambda *a, **kw: orig_enc(*a, **kw)\n"
            "app.openapi_schema = None\n"
            "warm = app.openapi()\n"
            "warm_sha = hashlib.sha256(json.dumps(warm, sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
            "assert cold_sha == warm_sha, f'Smart-union mismatch: cold={cold} warm={warm}'\n"
            "app_extra.openapi_schema = None\n"
            "extra_warm_sha = hashlib.sha256(json.dumps(app_extra.openapi(), sort_keys=False, separators=(',', ':')).encode()).hexdigest()\n"
            "assert extra_sha == extra_warm_sha\n",
        ),
    ]
    for label, script in probes:
        proc_p = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc_p.returncode == 0, (
            f"Gate-2 Pass-1 probe {label!r} failed:\n"
            f"STDOUT:\n{proc_p.stdout}\nSTDERR:\n{proc_p.stderr}"
        )
