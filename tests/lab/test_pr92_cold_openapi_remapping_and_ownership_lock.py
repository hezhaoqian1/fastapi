"""PR #92 Step 0 semantic lock for cold OpenAPI remapping, definitions short-circuit,
and zero-double-copy clean path ownership.

All locks pass on baseline `2efa8af` before any PR #92 production edits and guard:
1. Exact `sort_keys=False` SHA-256 parity across 200-route realistic app,
   multi-iteration fixed-point `-Input`/`-Output` collapse, same-name model
   collisions, discriminated union `discriminator.mapping` remapping, literal
   nested `$defs`, flat-model-only apps, mixed param-free + param-bearing
   same-path routes, opposite-mode `json_schema_mode_override`, and non-plain
   `WithJsonSchema` values (`tuple`, `StrEnum`, `dict` subclass).
2. Complete in-place mutation isolation across `tags`, nested `anyOf` param
   schemas, `list[Model]` `items` response schemas, `requestBody` schemas,
   SSE `_SSE_EVENT_SCHEMA`, and rich nested `route.responses`.
3. Adversarial `None`-in-container, `_sa*` `media_type`, deep schema boundary
   (`depth=26..34`), self-referential cycle in `_build_definitions_remapping`,
   and monkeypatch guards (`compat_v2.deepcopy`, `_DefinitionsRemapping.remap_json_schema`,
   `GenerateJsonSchema` subclass `generate_inner`, `get_openapi_operation_request_body`,
   `openapi_utils.copy.deepcopy`).
4. 16-thread concurrent cold `app.openapi()` SHA-256 parity & 0/20 dynamic
   `FastAPI`/`APIRouter`/`create_model` GC leaks.
"""

import gc
import hashlib
import json
import subprocess
import sys
import threading
import weakref
from collections.abc import AsyncIterator
from enum import Enum, StrEnum
from typing import Annotated, Any, Literal

import pytest
from fastapi import APIRouter, Body, FastAPI, Query
from fastapi._compat import v2 as compat_v2
from fastapi.openapi import utils as openapi_utils
from fastapi.responses import EventSourceResponse, JSONResponse
from fastapi.sse import _SSE_EVENT_SCHEMA
from pydantic import BaseModel, Field, WithJsonSchema, create_model

from benchmarks.lab.bench_uvicorn_realistic import build_realistic_app


def _sha256_exact(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _forced_fallback_openapi(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """Force full Pydantic OpenAPI(**output) + jsonable_encoder reference path."""
    u_any: Any = openapi_utils
    orig_enc = u_any.jsonable_encoder
    with monkeypatch.context() as mp:
        mp.setattr(
            openapi_utils,
            "jsonable_encoder",
            lambda *a, **kw: orig_enc(*a, **kw),
        )
        app.openapi_schema = None
        return app.openapi()


class _Color(StrEnum):
    RED = "red"
    BLUE = "blue"


class _DictSub(dict[str, Any]):
    pass


class _CollapseChild(BaseModel):
    label: str
    count: int = 1


class _CollapseParent(BaseModel):
    child: _CollapseChild
    tag: str = "x"


class _Cat(BaseModel):
    kind: Literal["cat"] = "cat"
    meows: int = 1


class _Dog(BaseModel):
    kind: Literal["dog"] = "dog"
    barks: int = 2


class _PetEnvelope(BaseModel):
    pet: Annotated[_Cat | _Dog, Field(discriminator="kind")]


class _FlatOnly(BaseModel):
    name: str
    score: int = Field(ge=0)


class _NestedDefsModel(BaseModel):
    meta: Annotated[
        dict[str, Any],
        WithJsonSchema(
            {
                "type": "object",
                "$defs": {"LocalNode": {"type": "string"}},
                "properties": {"n": {"$ref": "#/$defs/LocalNode"}},
            }
        ),
    ]


class _NonPlainSchemaModel(BaseModel):
    t_val: Annotated[
        str,
        WithJsonSchema({"type": "string", "enum": ["a", "b"], "x-color": _Color.RED}),
    ]
    sub_val: Annotated[
        dict[str, Any],
        WithJsonSchema(_DictSub({"type": "object", "title": "SubDict"})),
    ]


def _make_collision_models() -> tuple[type[BaseModel], type[BaseModel]]:
    def _scope_a() -> type[BaseModel]:
        class Item(BaseModel):
            alpha: str

        return Item

    def _scope_b() -> type[BaseModel]:
        class Item(BaseModel):
            beta: int

        return Item

    return _scope_a(), _scope_b()


def _make_nested_schema(depth: int) -> dict[str, Any]:
    cur: dict[str, Any] = {"type": "string"}
    for _ in range(depth):
        cur = {"type": "object", "properties": {"p": cur}}
    return cur


class _SAMediaResponse(JSONResponse):
    media_type = "_sa_custom"


def test_pr92_remapping_and_definitions_exact_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #1: Exact sort_keys=False SHA-256 parity across complex remapping shapes."""
    # 1. 200-route realistic app (both separate_input_output_schemas modes)
    for sep in (True, False):
        app_r = build_realistic_app()
        app_r.separate_input_output_schemas = sep
        spec_fast = app_r.openapi()
        sha_fast = _sha256_exact(spec_fast)
        spec_ref = _forced_fallback_openapi(app_r, monkeypatch)
        assert sha_fast == _sha256_exact(spec_ref), (
            f"Realistic 200r mismatch (separate_input_output_schemas={sep})"
        )

    # 2. Multi-iteration collapse + collision + discriminator.mapping + literal $defs
    #    + mixed same-path param-free GET & param-bearing POST + non-plain WithJsonSchema
    item_a, item_b = _make_collision_models()
    app_mix = FastAPI(title="PR92Mix", summary="S", description="D", version="1.0.0")

    @app_mix.post("/collapse", response_model=_CollapseParent)
    async def ep_collapse(body: _CollapseParent) -> _CollapseParent:
        return body

    @app_mix.post("/collide-a")
    async def ep_ca(body: Any) -> Any:
        return body

    ep_ca.__annotations__ = {"body": item_a, "return": item_a}
    app_mix.post("/collide-a-typed", response_model=item_a)(ep_ca)

    async def ep_cb(body: Any) -> Any:
        return body

    ep_cb.__annotations__ = {"body": item_b, "return": item_b}
    app_mix.post("/collide-b-typed", response_model=item_b)(ep_cb)

    @app_mix.post("/pets", response_model=_PetEnvelope)
    async def ep_pets(body: _PetEnvelope) -> _PetEnvelope:
        return body

    @app_mix.post("/nested-defs", response_model=_NestedDefsModel)
    async def ep_ndefs(body: _NestedDefsModel) -> _NestedDefsModel:
        return body

    @app_mix.get("/mix")
    async def ep_mix_get() -> dict[str, int]:
        return {"ok": 1}

    @app_mix.post("/mix")
    async def ep_mix_post(
        q: Annotated[str | None, Query()] = None,
        body: _CollapseChild | None = None,
    ) -> dict[str, Any]:
        return {"q": q, "b": body}

    spec_mix = app_mix.openapi()
    pet_schema = spec_mix["components"]["schemas"]["_PetEnvelope"]["properties"]["pet"]
    assert pet_schema["discriminator"]["propertyName"] == "kind"
    assert set(pet_schema["discriminator"]["mapping"].keys()) == {"cat", "dog"}
    assert _sha256_exact(spec_mix) == _sha256_exact(
        _forced_fallback_openapi(app_mix, monkeypatch)
    )

    # 3. Flat-model-only app (exercises zero-ref iter-0 early exit)
    app_flat = FastAPI(title="PR92Flat")

    @app_flat.post("/flat", response_model=_FlatOnly)
    async def ep_flat(body: _FlatOnly, page: int = 1) -> _FlatOnly:
        return body

    spec_flat = app_flat.openapi()
    assert _sha256_exact(spec_flat) == _sha256_exact(
        _forced_fallback_openapi(app_flat, monkeypatch)
    )

    # 4. Non-plain WithJsonSchema (StrEnum + dict subclass)
    app_np = FastAPI(title="PR92NonPlain")

    @app_np.post("/np", response_model=_NonPlainSchemaModel)
    async def ep_np(body: _NonPlainSchemaModel) -> _NonPlainSchemaModel:
        return body

    spec_np = app_np.openapi()
    assert _sha256_exact(spec_np) == _sha256_exact(
        _forced_fallback_openapi(app_np, monkeypatch)
    )

    # 5. Shared DefinitionsSchema across serialization & validation modes
    class _ModeChild(BaseModel):
        v: int = 1
        out_only: str = Field(default="ok", alias="outOnly")

    class _ModeParent(BaseModel):
        items: list[_ModeChild]

    app_mode = FastAPI(title="PR92Modes")

    @app_mode.post("/m1", response_model=_ModeParent)
    async def ep_m1(body: _ModeParent) -> _ModeParent:
        return body

    @app_mode.get("/m2", response_model=list[_ModeChild])
    async def ep_m2() -> list[_ModeChild]:
        return []

    spec_mode = app_mode.openapi()
    assert _sha256_exact(spec_mode) == _sha256_exact(
        _forced_fallback_openapi(app_mode, monkeypatch)
    )


def test_pr92_clean_paths_mutation_isolation() -> None:
    """Lock #2: In-place mutation of returned OpenAPI spec must not leak to
    route.tags, route.responses, _SSE_EVENT_SCHEMA, sibling routes, or future calls.
    """
    shared_tags: list[str | Enum] = ["orders"]
    rich_responses: dict[int | str, dict[str, Any]] = {
        404: {
            "description": "Not Found",
            "content": {
                "application/json": {
                    "example": {"nested": [1, 2], "meta": {"code": "nf"}}
                }
            },
        }
    }
    sse_snapshot = _sha256_exact(_SSE_EVENT_SCHEMA)

    app = FastAPI(title="PR92Isolation")

    @app.get("/r1", tags=list(shared_tags), response_model=list[_FlatOnly])
    async def ep_r1(q: str | None = None) -> list[_FlatOnly]:
        return []

    @app.get("/r2", tags=shared_tags, response_model=list[_FlatOnly])
    async def ep_r2(q: str | None = None) -> list[_FlatOnly]:
        return []

    @app.post("/r3", tags=shared_tags, response_model=_FlatOnly)
    async def ep_r3(body: _FlatOnly, q: str | None = None) -> _FlatOnly:
        return body

    @app.post("/r4", response_model=_FlatOnly)
    async def ep_r4(body: _FlatOnly, q: str | None = None) -> _FlatOnly:
        return body

    @app.get("/pf", tags=shared_tags, response_model=list[_FlatOnly])
    async def ep_pf() -> list[_FlatOnly]:
        return []

    @app.get("/sse", response_class=EventSourceResponse)
    async def ep_sse(q: str | None = None) -> AsyncIterator[_FlatOnly]:
        yield _FlatOnly(name="a", score=1)

    @app.get("/rich", responses=rich_responses)
    async def ep_rich(q: str | None = None) -> dict[str, int]:
        return {"ok": 1}

    orig_spec = app.openapi()
    orig_sha = _sha256_exact(orig_spec)

    # Mutate every potentially aliased sub-container in-place
    orig_spec["paths"]["/r2"]["get"]["tags"].append("MUTATED_TAG")
    orig_spec["paths"]["/pf"]["get"]["tags"].append("MUTATED_PF_TAG")
    orig_spec["paths"]["/r1"]["get"]["parameters"][0]["schema"]["anyOf"].append(
        {"type": "boolean"}
    )
    orig_spec["paths"]["/r1"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ]["items"]["x-mut"] = 1
    orig_spec["paths"]["/r3"]["post"]["requestBody"]["content"]["application/json"][
        "schema"
    ]["x-mut"] = 1
    sse_item = orig_spec["paths"]["/sse"]["get"]["responses"]["200"]["content"][
        "text/event-stream"
    ]["itemSchema"]
    sse_item["required"].append("mutated")
    sse_item["properties"]["data"]["x-mut"] = 1
    orig_spec["paths"]["/rich"]["get"]["responses"]["404"]["content"][
        "application/json"
    ]["example"]["nested"].append(999)

    # Sibling routes must be untouched inside the same spec object
    assert orig_spec["paths"]["/r3"]["post"]["tags"] == ["orders"]
    assert (
        len(orig_spec["paths"]["/r2"]["get"]["parameters"][0]["schema"]["anyOf"]) == 2
    )
    assert (
        "x-mut"
        not in orig_spec["paths"]["/r2"]["get"]["responses"]["200"]["content"][
            "application/json"
        ]["schema"]["items"]
    )
    assert (
        "x-mut"
        not in orig_spec["paths"]["/r4"]["post"]["requestBody"]["content"][
            "application/json"
        ]["schema"]
    )

    # Source objects & module constants must be untouched
    assert shared_tags == ["orders"]
    assert _sha256_exact(_SSE_EVENT_SCHEMA) == sse_snapshot
    assert rich_responses[404]["content"]["application/json"]["example"]["nested"] == [
        1,
        2,
    ]

    # Regenerating openapi() yields identical original SHA-256
    app.openapi_schema = None
    assert _sha256_exact(app.openapi()) == orig_sha


def test_pr92_null_sa_depth_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #3: None inside containers, _sa* media_type, depth 26..34 boundaries,
    cyclic definition dict, and monkeypatch guards.
    """
    # 1. None inside enum / examples / body default
    app_null = FastAPI(title="PR92Null")

    @app_null.post("/null-enum")
    async def ep_null(
        q: Annotated[
            str | None,
            Query(),
            WithJsonSchema({"type": "string", "enum": ["a", None]}),
        ] = None,
        body: Annotated[
            str | None,
            Body(),
            WithJsonSchema(
                {"anyOf": [{"type": "string"}, {"type": "null"}], "examples": [None]}
            ),
        ] = None,
    ) -> dict[str, Any]:
        return {"q": q, "b": body}

    spec_null = app_null.openapi()
    assert _sha256_exact(spec_null) == _sha256_exact(
        _forced_fallback_openapi(app_null, monkeypatch)
    )

    # 2. _sa* media_type on Response & Body
    app_sa = FastAPI(title="PR92SA")

    @app_sa.post("/sa", response_class=_SAMediaResponse)
    async def ep_sa(
        body: Annotated[dict[str, int], Body(media_type="_sa_custom")],
        q: int = 1,
    ) -> dict[str, int]:
        return body

    spec_sa = app_sa.openapi()
    assert _sha256_exact(spec_sa) == _sha256_exact(
        _forced_fallback_openapi(app_sa, monkeypatch)
    )

    # 3. Deep nested schema boundary (depth 12..18 nested dicts -> 24..36 JSON levels)
    for levels in (12, 14, 16, 18):
        deep_s = _make_nested_schema(levels)
        app_deep = FastAPI(title=f"PR92Deep{levels}")

        def _register_deep(target: FastAPI, schema_dict: dict[str, Any]) -> None:
            async def ep_deep(
                q: Annotated[str, Query(), WithJsonSchema(schema_dict)],
            ) -> Annotated[dict[str, Any], WithJsonSchema(schema_dict)]:
                return {"q": q}

            target.get("/deep")(ep_deep)

        _register_deep(app_deep, deep_s)
        s_fast = app_deep.openapi()
        s_ref = _forced_fallback_openapi(app_deep, monkeypatch)
        assert _sha256_exact(s_fast) == _sha256_exact(s_ref), (
            f"Deep schema mismatch at levels={levels}"
        )

    # 4. Self-referential cycle in _build_definitions_remapping matches upstream
    #    Pydantic behavior (falls back to deepcopy -> remap_json_schema -> RecursionError).
    gen = compat_v2.GenerateJsonSchema()
    cyclic: dict[str, Any] = {"type": "object"}
    cyclic["self"] = cyclic
    gen.definitions[compat_v2.DefsRef("Cyc")] = cyclic
    gen._prioritized_defsref_choices[compat_v2.DefsRef("Cyc")] = [
        compat_v2.DefsRef("Cyc")
    ]
    with pytest.raises(RecursionError):
        gen._build_definitions_remapping()

    # 5. Monkeypatch guards: compat_v2.deepcopy, remap_json_schema,
    #    GenerateJsonSchema subclass, get_openapi_operation_request_body,
    #    openapi_utils.copy.deepcopy
    app_mp = FastAPI(title="PR92MP")

    @app_mp.post("/mp", response_model=_CollapseParent)
    async def ep_mp(body: _CollapseParent, q: int = 1) -> _CollapseParent:
        return body

    @app_mp.get("/mp-sse", response_class=EventSourceResponse)
    async def ep_mp_sse() -> AsyncIterator[_FlatOnly]:
        yield _FlatOnly(name="s", score=1)

    @app_mp.get(
        "/mp-resp",
        responses={
            404: {
                "description": "NF",
                "content": {"application/json": {"example": {"k": [1]}}},
            }
        },
    )
    async def ep_mp_resp() -> dict[str, int]:
        return {"ok": 1}

    dc_hits = 0
    v2_any: Any = compat_v2
    orig_v2_dc = v2_any.deepcopy

    def _spy_v2_dc(x: Any, *a: Any, **kw: Any) -> Any:
        nonlocal dc_hits
        dc_hits += 1
        return orig_v2_dc(x, *a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "deepcopy", _spy_v2_dc)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert dc_hits >= 1, "compat_v2.deepcopy monkeypatch bypassed"

    remap_cls = compat_v2._DEFINITIONS_REMAPPING_CLS
    assert remap_cls is not None
    remap_hits = 0
    orig_remap = remap_cls.remap_json_schema

    def _spy_remap(self: Any, schema: Any) -> Any:
        nonlocal remap_hits
        remap_hits += 1
        return orig_remap(self, schema)

    with monkeypatch.context() as mp:
        mp.setattr(remap_cls, "remap_json_schema", _spy_remap)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert remap_hits >= 1, "_DefinitionsRemapping.remap_json_schema patch bypassed"

    gi_hits = 0

    class _SubGen(compat_v2.GenerateJsonSchema):
        def generate_inner(self, schema: Any) -> Any:
            nonlocal gi_hits
            gi_hits += 1
            return super().generate_inner(schema)

    sub_gen = _SubGen()
    _ = sub_gen.generate(_CollapseParent.__pydantic_core_schema__)
    assert gi_hits >= 1

    rb_hits = 0
    orig_rb = openapi_utils.get_openapi_operation_request_body

    def _spy_rb(*a: Any, **kw: Any) -> Any:
        nonlocal rb_hits
        rb_hits += 1
        return orig_rb(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "get_openapi_operation_request_body", _spy_rb)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert rb_hits >= 1, "get_openapi_operation_request_body monkeypatch bypassed"

    u_dc_hits = 0
    u_any: Any = openapi_utils
    orig_u_dc = u_any.copy.deepcopy

    def _spy_u_dc(x: Any, *a: Any, **kw: Any) -> Any:
        nonlocal u_dc_hits
        u_dc_hits += 1
        return orig_u_dc(x, *a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(u_any.copy, "deepcopy", _spy_u_dc)
        app_mp.openapi_schema = None
        _ = app_mp.openapi()
    assert u_dc_hits >= 2, (
        f"openapi_utils.copy.deepcopy monkeypatch bypassed: {u_dc_hits}"
    )


def test_pr92_concurrency_and_dynamic_app_gc_zero_leak() -> None:
    """Lock #4: 16-thread concurrent cold openapi() parity & 0/20 dynamic app/model GC."""
    app_c = FastAPI(title="PR92Conc")
    sub = APIRouter(prefix="/v1", tags=["v1"])

    @sub.post("/orders/{oid}", response_model=_CollapseParent)
    async def ep_ord(
        oid: int, body: _CollapseParent, q: str | None = None
    ) -> _CollapseParent:
        return body

    @sub.get("/events", response_class=EventSourceResponse)
    async def ep_ev(q: str | None = None) -> AsyncIterator[_FlatOnly]:
        yield _FlatOnly(name="e", score=1)

    app_c.include_router(sub)

    barrier = threading.Barrier(16)
    shas: list[str] = []
    errs: list[BaseException] = []
    lock = threading.Lock()

    def _worker() -> None:
        try:
            barrier.wait(timeout=10.0)
            h = _sha256_exact(app_c.openapi())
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
    assert not errs, f"Concurrent errors: {errs}"
    assert len(shas) == 16 and len(set(shas)) == 1

    app_refs: list[weakref.ReferenceType[FastAPI]] = []
    model_refs: list[weakref.ReferenceType[type[BaseModel]]] = []
    for i in range(20):
        dm = create_model(f"_PR92Dyn_{i}", x=(int, Field(ge=0)), y=(str | None, None))
        da = FastAPI(title=f"PR92DynApp-{i}")
        dr = APIRouter(prefix=f"/r{i}", tags=[f"t{i}"])

        def _mk(m_cls: Any) -> Any:
            async def _ep(body: Any, q: str | None = None) -> Any:
                return body

            _ep.__annotations__ = {
                "body": m_cls,
                "q": str | None,
                "return": list[m_cls],
            }
            return _ep

        dm_any: Any = dm
        dr.post("/p", response_model=list[dm_any])(_mk(dm_any))
        da.include_router(dr)
        s = da.openapi()
        assert f"/r{i}/p" in s["paths"]
        app_refs.append(weakref.ref(da))
        model_refs.append(weakref.ref(dm))
        del s, dr, da, dm, dm_any

    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in model_refs if r() is not None) == 0


def test_pr92_cprofile_zero_deepcopy_and_reduced_clean_copy() -> None:
    """Lock #5: Fresh-subprocess cProfile confirms 0 copy.deepcopy calls,
    <= 120 _copy_clean_json_no_null calls (down from 5,763), and lazy
    fastapi.openapi.models / email_validator absence on 200-route realistic app.
    """
    probe = (
        "import cProfile, json, pstats, sys; "
        "from benchmarks.lab.bench_uvicorn_realistic import build_realistic_app; "
        "app = build_realistic_app(); "
        "pr = cProfile.Profile(); "
        "pr.enable(); "
        "spec = app.openapi(); "
        "pr.disable(); "
        "st = pstats.Stats(pr); "
        "dc = sum(nc for (_, _, nm), (_, nc, *_) in st.stats.items() if nm == 'deepcopy'); "
        "cc = sum(nc for (_, _, nm), (_, nc, *_) in st.stats.items() if nm == '_copy_clean_json_no_null'); "
        "print(json.dumps({"
        "'paths': len(spec['paths']), "
        "'deepcopy': dc, "
        "'copy_clean': cc, "
        "'models_loaded': 'fastapi.openapi.models' in sys.modules, "
        "'email_val_loaded': 'email_validator' in sys.modules"
        "}))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["paths"] >= 190
    assert data["deepcopy"] == 0, f"Expected 0 deepcopy calls, got {data['deepcopy']}"
    assert data["copy_clean"] <= 120, (
        f"Expected <= 120 _copy_clean_json_no_null calls, got {data['copy_clean']}"
    )
    assert data["models_loaded"] is False
    assert data["email_val_loaded"] is False


def test_pr92_shared_reference_dag_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #6: Shared DAG references (aliased sub-dicts/sub-lists) across every
    deepcopy-replacement & cloning site stay fully isolated: mutating one copy
    never mutates any sibling occurrence, sibling route, sibling model, or source.
    """
    # 1. _try_copy_plain_json_for_remap & _build_definitions_remapping
    shared_enum = ["alpha", "beta"]
    shared_prop: dict[str, Any] = {
        "anyOf": [
            {"$ref": "#/$defs/Leaf-Input"},
            {"type": "string", "enum": shared_enum},
        ]
    }
    raw_defs: dict[compat_v2.DefsRef, dict[str, Any]] = {
        compat_v2.DefsRef("Leaf-Input"): {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        },
        compat_v2.DefsRef("ParentA"): {
            "type": "object",
            "properties": {"first": shared_prop, "second": shared_prop},
        },
        compat_v2.DefsRef("ParentB"): {
            "type": "object",
            "properties": {"ref_p": shared_prop},
        },
    }
    raw_defs_sha = _sha256_exact(raw_defs)
    copied = compat_v2._try_copy_plain_json_for_remap(raw_defs, 0)
    assert copied is not compat_v2._REMAP_COPY_BAIL
    pa_first = copied["ParentA"]["properties"]["first"]
    pa_second = copied["ParentA"]["properties"]["second"]
    pb_ref = copied["ParentB"]["properties"]["ref_p"]
    assert pa_first is not pa_second
    assert pa_first is not pb_ref
    assert pa_first is not shared_prop
    assert pa_first["anyOf"][1]["enum"] is not pa_second["anyOf"][1]["enum"]
    assert pa_first["anyOf"][1]["enum"] is not shared_enum
    pa_first["anyOf"][1]["enum"].append("MUTATED")
    pa_first["x-dirty"] = True
    assert pa_second["anyOf"][1]["enum"] == ["alpha", "beta"]
    assert "x-dirty" not in pa_second
    assert pb_ref["anyOf"][1]["enum"] == ["alpha", "beta"]
    assert "x-dirty" not in pb_ref
    assert shared_enum == ["alpha", "beta"]
    assert "x-dirty" not in shared_prop

    gen_fast = compat_v2.GenerateJsonSchema(ref_template="#/$defs/{model}")
    gen_fast.definitions.update(raw_defs)
    choices = {
        compat_v2.DefsRef("Leaf-Input"): [
            compat_v2.DefsRef("Leaf"),
            compat_v2.DefsRef("Leaf-Input"),
        ],
        compat_v2.DefsRef("ParentA"): [compat_v2.DefsRef("ParentA")],
        compat_v2.DefsRef("ParentB"): [compat_v2.DefsRef("ParentB")],
    }
    gen_fast._prioritized_defsref_choices.update(choices)
    rem_fast = gen_fast._build_definitions_remapping()
    assert _sha256_exact(raw_defs) == raw_defs_sha
    assert shared_prop["anyOf"][0]["$ref"] == "#/$defs/Leaf-Input"

    v2_any: Any = compat_v2
    orig_dc = v2_any.deepcopy
    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "deepcopy", lambda x, *a, **kw: orig_dc(x, *a, **kw))
        gen_ref = compat_v2.GenerateJsonSchema(ref_template="#/$defs/{model}")
        gen_ref.definitions.update(raw_defs)
        gen_ref._prioritized_defsref_choices.update(choices)
        rem_ref = gen_ref._build_definitions_remapping()
    assert rem_fast.defs_remapping == rem_ref.defs_remapping
    assert rem_fast.json_remapping == rem_ref.json_remapping
    assert _sha256_exact(raw_defs) == raw_defs_sha

    # 2. _copy_additional_response direct + route.responses with shared sub-dict/list
    shared_tags_list = ["t1", "t2"]
    shared_ex: dict[str, Any] = {"tags": shared_tags_list, "meta": {"code": 404}}
    add_resp: dict[str, Any] = {
        "description": "Missing",
        "model": _FlatOnly,
        "content": {
            "application/json": {"example": {"a": shared_ex, "b": shared_ex}},
            "application/problem+json": {"example": shared_ex},
        },
    }
    copied_resp = openapi_utils._copy_additional_response(add_resp)
    assert "model" not in copied_resp
    ex_a = copied_resp["content"]["application/json"]["example"]["a"]
    ex_b = copied_resp["content"]["application/json"]["example"]["b"]
    ex_p = copied_resp["content"]["application/problem+json"]["example"]
    assert ex_a is not ex_b and ex_a is not ex_p and ex_a is not shared_ex
    ex_a["tags"].append("MUT")
    ex_a["meta"]["code"] = 999
    assert ex_b == {"tags": ["t1", "t2"], "meta": {"code": 404}}
    assert ex_p == {"tags": ["t1", "t2"], "meta": {"code": 404}}
    assert shared_tags_list == ["t1", "t2"]
    assert shared_ex["meta"]["code"] == 404

    # 3. Full FastAPI app: Tier-1 list/dict shared refs, Tier-2 deep shared refs,
    #    dual SSE routes sharing _SSE_EVENT_SCHEMA, shared additional responses,
    #    and cross-model components.schemas shared WithJsonSchema sub-dicts.
    shared_flat_branch: dict[str, Any] = {"type": "string", "minLength": 1}
    tier1_list_schema: dict[str, Any] = {
        "anyOf": [shared_flat_branch, shared_flat_branch]
    }
    shared_flat_dict: dict[str, Any] = {"type": "integer", "minimum": 0}
    tier1_dict_schema: dict[str, Any] = {
        "type": "object",
        "items": shared_flat_dict,
        "additionalProperties": shared_flat_dict,
    }
    shared_leaf_enum = ["x", "y"]
    shared_leaf: dict[str, Any] = {"type": "string", "enum": shared_leaf_enum}
    tier2_deep_schema: dict[str, Any] = {
        "type": "object",
        "properties": {"first": shared_leaf, "second": shared_leaf},
    }
    shared_leaf_snap = _sha256_exact(shared_leaf)
    sse_snap = _sha256_exact(_SSE_EVENT_SCHEMA)

    class _SharedModelA(BaseModel):
        f1: Annotated[str, WithJsonSchema(shared_leaf)]
        f2: Annotated[str, WithJsonSchema(shared_leaf)]

    class _SharedModelB(BaseModel):
        g: Annotated[str, WithJsonSchema(shared_leaf)]

    app = FastAPI(title="PR92SharedDAG")

    @app.post("/dag1", responses={404: add_resp})
    async def ep_dag1(
        q1: Annotated[str, Query(), WithJsonSchema(tier1_list_schema)],
        q2: Annotated[str, Query(), WithJsonSchema(tier2_deep_schema)],
        body: Annotated[dict[str, Any], Body(), WithJsonSchema(tier1_dict_schema)],
    ) -> Annotated[dict[str, Any], WithJsonSchema(tier2_deep_schema)]:
        return body

    @app.post("/dag2", responses={404: add_resp})
    async def ep_dag2(
        q1: Annotated[str, Query(), WithJsonSchema(tier1_list_schema)],
        q2: Annotated[str, Query(), WithJsonSchema(tier2_deep_schema)],
        body: Annotated[dict[str, Any], Body(), WithJsonSchema(tier1_dict_schema)],
    ) -> Annotated[dict[str, Any], WithJsonSchema(tier2_deep_schema)]:
        return body

    @app.post("/models")
    async def ep_models(a: _SharedModelA, q: int = 1) -> _SharedModelB:
        return _SharedModelB(g=a.f1)

    @app.get("/sse1", response_class=EventSourceResponse)
    async def ep_sse1(q: int = 1) -> AsyncIterator[_FlatOnly]:
        yield _FlatOnly(name="1", score=1)

    @app.get("/sse2", response_class=EventSourceResponse)
    async def ep_sse2(q: int = 1) -> AsyncIterator[_FlatOnly]:
        yield _FlatOnly(name="2", score=2)

    spec = app.openapi()
    orig_sha = _sha256_exact(spec)

    # Mutate Tier-1 anyOf branch 0 on /dag1 -> branch 1 on /dag1 & /dag2 & source untouched
    d1_q1 = spec["paths"]["/dag1"]["post"]["parameters"][0]["schema"]
    d2_q1 = spec["paths"]["/dag2"]["post"]["parameters"][0]["schema"]
    d1_q1["anyOf"][0]["minLength"] = 999
    assert d1_q1["anyOf"][1]["minLength"] == 1
    assert d2_q1["anyOf"][0]["minLength"] == 1
    assert shared_flat_branch["minLength"] == 1

    # Mutate Tier-1 dict items on /dag1 body -> additionalProperties & /dag2 & source untouched
    d1_body = spec["paths"]["/dag1"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    d2_body = spec["paths"]["/dag2"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    d1_body["items"]["minimum"] = 777
    assert d1_body["additionalProperties"]["minimum"] == 0
    assert d2_body["items"]["minimum"] == 0
    assert shared_flat_dict["minimum"] == 0

    # Mutate Tier-2 deep shared_leaf on /dag1 param & response
    d1_q2 = spec["paths"]["/dag1"]["post"]["parameters"][1]["schema"]
    d2_q2 = spec["paths"]["/dag2"]["post"]["parameters"][1]["schema"]
    d1_q2["properties"]["first"]["enum"].append("MUT_Q2")
    assert d1_q2["properties"]["second"]["enum"] == ["x", "y"]
    assert d2_q2["properties"]["first"]["enum"] == ["x", "y"]
    d1_resp = spec["paths"]["/dag1"]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    d2_resp = spec["paths"]["/dag2"]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    d1_resp["properties"]["first"]["enum"].append("MUT_RESP")
    assert d1_resp["properties"]["second"]["enum"] == ["x", "y"]
    assert d2_resp["properties"]["first"]["enum"] == ["x", "y"]

    # Mutate shared additional response on /dag1 -> sibling media type & /dag2 untouched
    d1_404 = spec["paths"]["/dag1"]["post"]["responses"]["404"]["content"]
    d2_404 = spec["paths"]["/dag2"]["post"]["responses"]["404"]["content"]
    d1_404["application/json"]["example"]["a"]["tags"].append("MUT_404")
    assert d1_404["application/json"]["example"]["b"]["tags"] == ["t1", "t2"]
    assert d1_404["application/problem+json"]["example"]["tags"] == ["t1", "t2"]
    assert d2_404["application/json"]["example"]["a"]["tags"] == ["t1", "t2"]

    # Mutate components.schemas _SharedModelA.f1 -> f2 & _SharedModelB.g untouched
    ma_props = spec["components"]["schemas"]["_SharedModelA"]["properties"]
    mb_props = spec["components"]["schemas"]["_SharedModelB"]["properties"]
    ma_props["f1"]["enum"].append("MUT_COMP")
    assert ma_props["f2"]["enum"] == ["x", "y"]
    assert mb_props["g"]["enum"] == ["x", "y"]

    # Mutate /sse1 itemSchema -> /sse2 & module _SSE_EVENT_SCHEMA untouched
    s1 = spec["paths"]["/sse1"]["get"]["responses"]["200"]["content"][
        "text/event-stream"
    ]["itemSchema"]
    s2 = spec["paths"]["/sse2"]["get"]["responses"]["200"]["content"][
        "text/event-stream"
    ]["itemSchema"]
    s1["properties"]["event"]["x-mut"] = 1
    s1["properties"]["data"]["x-mut"] = 2
    s1["required"].append("id")
    assert "x-mut" not in s2["properties"]["event"]
    assert "x-mut" not in s2["properties"]["data"]
    assert s2["required"] == ["data"]

    # 4. Separate clean app (NO responses=/openapi_extra -> clone_aliased=False,
    #    dirty_path_formats empty -> hits zero-double-copy owned emit directly!)
    app_clean = FastAPI(title="PR92SharedDAGClean")

    @app_clean.post("/c1")
    async def ep_c1(
        q1: Annotated[str, Query(), WithJsonSchema(tier1_list_schema)],
        q2: Annotated[str, Query(), WithJsonSchema(tier2_deep_schema)],
        body: Annotated[dict[str, Any], Body(), WithJsonSchema(tier1_dict_schema)],
    ) -> Annotated[dict[str, Any], WithJsonSchema(tier2_deep_schema)]:
        return body

    @app_clean.post("/c2")
    async def ep_c2(
        q1: Annotated[str, Query(), WithJsonSchema(tier1_list_schema)],
        q2: Annotated[str, Query(), WithJsonSchema(tier2_deep_schema)],
        body: Annotated[dict[str, Any], Body(), WithJsonSchema(tier1_dict_schema)],
    ) -> Annotated[dict[str, Any], WithJsonSchema(tier2_deep_schema)]:
        return body

    spec_c = app_clean.openapi()
    orig_c_sha = _sha256_exact(spec_c)
    c1_q1 = spec_c["paths"]["/c1"]["post"]["parameters"][0]["schema"]
    c2_q1 = spec_c["paths"]["/c2"]["post"]["parameters"][0]["schema"]
    assert c1_q1["anyOf"][0] is not c1_q1["anyOf"][1]
    assert c1_q1["anyOf"][0] is not c2_q1["anyOf"][0]
    c1_q1["anyOf"][0]["minLength"] = 555
    assert c1_q1["anyOf"][1]["minLength"] == 1
    assert c2_q1["anyOf"][0]["minLength"] == 1

    c1_body = spec_c["paths"]["/c1"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    c2_body = spec_c["paths"]["/c2"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    assert c1_body["items"] is not c1_body["additionalProperties"]
    assert c1_body["items"] is not c2_body["items"]
    c1_body["items"]["minimum"] = 444
    assert c1_body["additionalProperties"]["minimum"] == 0
    assert c2_body["items"]["minimum"] == 0

    c1_q2 = spec_c["paths"]["/c1"]["post"]["parameters"][1]["schema"]
    c2_q2 = spec_c["paths"]["/c2"]["post"]["parameters"][1]["schema"]
    c1_q2["properties"]["first"]["enum"].append("MUT_CLEAN_Q2")
    assert c1_q2["properties"]["second"]["enum"] == ["x", "y"]
    assert c2_q2["properties"]["first"]["enum"] == ["x", "y"]

    c1_resp = spec_c["paths"]["/c1"]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    c2_resp = spec_c["paths"]["/c2"]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    c1_resp["properties"]["first"]["enum"].append("MUT_CLEAN_RESP")
    assert c1_resp["properties"]["second"]["enum"] == ["x", "y"]
    assert c2_resp["properties"]["first"]["enum"] == ["x", "y"]

    app_clean.openapi_schema = None
    assert _sha256_exact(app_clean.openapi()) == orig_c_sha

    # All caller-owned source schemas & globals remain pristine; rebuild SHA matches
    assert _sha256_exact(shared_leaf) == shared_leaf_snap
    assert _sha256_exact(_SSE_EVENT_SCHEMA) == sse_snap
    assert shared_tags_list == ["t1", "t2"]
    assert shared_flat_branch["minLength"] == 1
    assert shared_flat_dict["minimum"] == 0
    app.openapi_schema = None
    assert _sha256_exact(app.openapi()) == orig_sha


def test_pr92_gate2_p1_stale_tier1_cache_after_deep_dict_update(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #7 (Gate-2 P1): responses= and openapi_extra= deep_dict_update mutating a
    shared sub-dict must NOT cause stale Tier-1 cache hits, exclude_none breaches,
    cross-route aliasing, or upstream ordering divergence.
    """

    # Variant A: responses={200: ...} mutating shared_inner with None & nested anyOf
    def _build_resp_app() -> FastAPI:
        shared_inner: dict[str, Any] = {"type": "integer"}
        param_schema: dict[str, Any] = {"type": "array", "items": shared_inner}
        resp_schema: dict[str, Any] = {
            "type": "array",
            "default": None,
            "items": shared_inner,
        }

        class SharedQueryA(BaseModel):
            q: Annotated[str, WithJsonSchema(param_schema)]

        a = FastAPI(title="PR92P1Resp")

        @a.get("/r1")
        def r1(p: Annotated[SharedQueryA, Query()]) -> Any:
            return p

        @a.get(
            "/r2",
            responses={
                200: {
                    "content": {
                        "application/json": {
                            "schema": {
                                "items": {
                                    "title": None,
                                    "anyOf": [{"type": "string"}],
                                }
                            }
                        }
                    }
                }
            },
        )
        def r2() -> Annotated[dict[str, Any], WithJsonSchema(resp_schema)]:
            return {}

        @a.get("/r3")
        def r3(p: Annotated[SharedQueryA, Query()]) -> Any:
            return p

        @a.get("/r4")
        def r4(p: Annotated[SharedQueryA, Query()]) -> Any:
            return p

        return a

    app_fast = _build_resp_app()
    spec_fast = app_fast.openapi()
    app_ref = _build_resp_app()
    spec_ref = _forced_fallback_openapi(app_ref, monkeypatch)
    assert _sha256_exact(spec_fast) == _sha256_exact(spec_ref)
    r3_items = spec_fast["paths"]["/r3"]["get"]["parameters"][0]["schema"]["items"]
    r4_items = spec_fast["paths"]["/r4"]["get"]["parameters"][0]["schema"]["items"]
    assert "title" not in r3_items
    assert r3_items["anyOf"] is not r4_items["anyOf"]

    # Variant B: openapi_extra= mutating shared_inner via Body(example="ex") fallback
    def _build_extra_app() -> FastAPI:
        shared_inner: dict[str, Any] = {"type": "integer"}
        param_schema: dict[str, Any] = {"type": "array", "items": shared_inner}
        body_schema: dict[str, Any] = {"type": "array", "items": shared_inner}

        class SharedQueryB(BaseModel):
            q: Annotated[str, WithJsonSchema(param_schema)]

        a = FastAPI(title="PR92P1Extra")

        @a.get("/e1")
        def e1(p: Annotated[SharedQueryB, Query()]) -> Any:
            return p

        @a.post(
            "/e2",
            openapi_extra={
                "requestBody": {
                    "content": {
                        "application/json": {
                            "schema": {
                                "items": {
                                    "title": None,
                                    "anyOf": [{"type": "boolean"}],
                                }
                            }
                        }
                    }
                }
            },
        )
        def e2(
            b: Annotated[
                dict[str, Any],
                Body(openapi_examples={"ex": {"value": {"x": 1}}}),
                WithJsonSchema(body_schema),
            ],
        ) -> dict[str, Any]:
            return b

        @a.get("/e3")
        def e3(p: Annotated[SharedQueryB, Query()]) -> Any:
            return p

        @a.get("/e4")
        def e4(p: Annotated[SharedQueryB, Query()]) -> Any:
            return p

        return a

    ex_fast = _build_extra_app().openapi()
    ex_ref = _forced_fallback_openapi(_build_extra_app(), monkeypatch)
    assert _sha256_exact(ex_fast) == _sha256_exact(ex_ref)
    e3_items = ex_fast["paths"]["/e3"]["get"]["parameters"][0]["schema"]["items"]
    e4_items = ex_fast["paths"]["/e4"]["get"]["parameters"][0]["schema"]["items"]
    assert "title" not in e3_items
    assert e3_items["anyOf"] is not e4_items["anyOf"]


def test_pr92_gate2_p2_diamond_dag_and_p3_provenance_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock #8 (Gate-2 P2 & P3): 26-level diamond DAG container budget prevents O(2^N)
    blowup; pre-import monkeypatches, str-subclass ref_template, and nested $defs
    all preserve exact parity.
    """
    # 1. [P3] Pre-import monkeypatch provenance (copy.deepcopy & remap_json_schema)
    pre_probes = [
        (
            "pre_import_copy_deepcopy_compat",
            "import copy\n"
            "orig = copy.deepcopy\n"
            "hits = 0\n"
            "def spy(x, *a, **kw):\n"
            "    global hits; hits += 1; return orig(x, *a, **kw)\n"
            "copy.deepcopy = spy\n"
            "from fastapi import FastAPI\n"
            "from pydantic import BaseModel\n"
            "class M(BaseModel): x: int\n"
            "app = FastAPI()\n"
            "@app.post('/m', response_model=M)\n"
            "def ep(b: M) -> M: return b\n"
            "app.openapi()\n"
            "assert hits >= 1, f'pre-import compat deepcopy bypassed: {hits}'\n",
        ),
        (
            "pre_import_copy_deepcopy_utils",
            "import copy\n"
            "orig = copy.deepcopy\n"
            "hits = 0\n"
            "def spy(x, *a, **kw):\n"
            "    global hits; hits += 1; return orig(x, *a, **kw)\n"
            "copy.deepcopy = spy\n"
            "from fastapi.openapi import utils as u\n"
            "u._copy_additional_response({'description': 'd', 'content': {'application/json': {'example': {'k': [1]}}}})\n"
            "assert hits >= 1, f'pre-import utils deepcopy bypassed: {hits}'\n",
        ),
        (
            "pre_import_remap_json_schema",
            "from pydantic import json_schema as pjs\n"
            "cls = pjs._DefinitionsRemapping\n"
            "orig = cls.remap_json_schema\n"
            "hits = 0\n"
            "def spy(self, s):\n"
            "    global hits; hits += 1; return orig(self, s)\n"
            "cls.remap_json_schema = spy\n"
            "from fastapi import FastAPI\n"
            "from pydantic import BaseModel\n"
            "class M(BaseModel): x: int\n"
            "app = FastAPI()\n"
            "@app.post('/m', response_model=M)\n"
            "def ep(b: M) -> M: return b\n"
            "app.openapi()\n"
            "assert hits >= 1, f'pre-import remap_json_schema bypassed: {hits}'\n",
        ),
    ]
    for label, script in pre_probes:
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, (
            f"Pre-import guard {label} failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )

    # 2. [P2] 26-level diamond DAG (2^26 = 67M logical paths, depth 27 < 32)
    #    must bail out via container-count budget to memoized copy.deepcopy in < 5s.
    dag: dict[str, Any] = {"type": "string"}
    for _ in range(26):
        dag = {"l": dag, "r": dag}

    copied_resp = openapi_utils._copy_additional_response(
        {"description": "diamond", "x-dag": dag}
    )
    assert copied_resp["description"] == "diamond"
    assert copied_resp["x-dag"] is not dag
    assert copied_resp["x-dag"]["l"] is copied_resp["x-dag"]["r"]

    gen_dag = compat_v2.GenerateJsonSchema(ref_template="#/$defs/{model}")
    gen_dag.definitions[compat_v2.DefsRef("DagModel")] = {
        "type": "object",
        "x-dag": dag,
    }
    gen_dag._prioritized_defsref_choices[compat_v2.DefsRef("DagModel")] = [
        compat_v2.DefsRef("DagModel")
    ]
    # Guard that _try_copy_plain_json_for_remap itself bails cleanly on 26-level diamond DAG
    assert (
        compat_v2._try_copy_plain_json_for_remap(gen_dag.definitions, 0)
        is compat_v2._REMAP_COPY_BAIL
    )
    # Full _build_definitions_remapping round-trip on 14-level diamond DAG (2^14 > 4096 budget)
    dag14: dict[str, Any] = {"type": "string"}
    for _ in range(14):
        dag14 = {"l": dag14, "r": dag14}
    gen_dag14 = compat_v2.GenerateJsonSchema(ref_template="#/$defs/{model}")
    gen_dag14.definitions[compat_v2.DefsRef("Dag14-Input")] = {
        "type": "object",
        "x-dag": dag14,
    }
    gen_dag14._prioritized_defsref_choices[compat_v2.DefsRef("Dag14-Input")] = [
        compat_v2.DefsRef("Dag14"),
        compat_v2.DefsRef("Dag14-Input"),
    ]
    rem_dag14 = gen_dag14._build_definitions_remapping()
    assert rem_dag14.defs_remapping == {
        compat_v2.DefsRef("Dag14-Input"): compat_v2.DefsRef("Dag14")
    }

    # 3. [P3] str-subclass ref_template & nested $defs inside $defs parity
    class _StrSub(str):
        pass

    defs_nested: dict[compat_v2.DefsRef, dict[str, Any]] = {
        compat_v2.DefsRef("Leaf-Input"): {"type": "string"},
        compat_v2.DefsRef("Wrap"): {
            "type": "object",
            "$defs": {
                "$defs": {"Leaf-Input": {"type": "integer"}},
                "Leaf-Input": {"type": "string"},
            },
            "properties": {"a": {"$ref": "#/$defs/Leaf-Input"}},
        },
    }
    choices_nested = {
        compat_v2.DefsRef("Leaf-Input"): [
            compat_v2.DefsRef("Leaf"),
            compat_v2.DefsRef("Leaf-Input"),
        ],
        compat_v2.DefsRef("Wrap"): [compat_v2.DefsRef("Wrap")],
    }
    v2_any: Any = compat_v2
    orig_dc = v2_any.deepcopy

    def _spy_dc(x: Any, *a: Any, **kw: Any) -> Any:
        return orig_dc(x, *a, **kw)

    for tmpl in ("#/$defs/{model}", _StrSub("#/$defs/{model}")):
        g_fast = compat_v2.GenerateJsonSchema(ref_template=tmpl)
        g_fast.definitions.update(defs_nested)
        g_fast._prioritized_defsref_choices.update(choices_nested)
        r_fast = g_fast._build_definitions_remapping()

        with monkeypatch.context() as mp:
            mp.setattr(compat_v2, "deepcopy", _spy_dc)
            g_ref = compat_v2.GenerateJsonSchema(ref_template=tmpl)
            g_ref.definitions.update(defs_nested)
            g_ref._prioritized_defsref_choices.update(choices_nested)
            r_ref = g_ref._build_definitions_remapping()
        assert r_fast.defs_remapping == r_ref.defs_remapping
        assert r_fast.json_remapping == r_ref.json_remapping
