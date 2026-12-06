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
