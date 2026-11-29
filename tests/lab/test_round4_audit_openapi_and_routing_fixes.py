"""Regression and semantic-lock tests for Round-4 Audit Fix #2:
- F-OAI-2 [P1]: Dangling $refs in GenerateJsonSchema (cross-mode validation->serialization
  and custom __get_pydantic_json_schema__ resolving excluded definition refs).
- F-OAI-1 [P2]: _core_schema_has_computed_fields() mode tracking and inline val-cache
  short-circuit under separate_input_output_schemas=False.
- F-RT-1 [P3]: _AppDispatchState / _IncludedRouter invalidation on post-warmup
  instance-level route.path_regex / route.matches mutation and deletion.
"""

import dataclasses
import re
from decimal import Decimal
from typing import Annotated, Any, cast

import pydantic
import pytest
from fastapi import APIRouter, FastAPI
from fastapi import routing as fastapi_routing
from fastapi._compat.v2 import GenerateJsonSchema
from fastapi.openapi.constants import REF_TEMPLATE
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetJsonSchemaHandler,
    GetPydanticSchema,
    PlainSerializer,
    TypeAdapter,
    WithJsonSchema,
    computed_field,
)
from pydantic_core import CoreSchema
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Match, Route
from starlette.types import Scope

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31


def _collect_reachable_schema_names(openapi_schema: dict[str, Any]) -> set[str]:
    """Return every component schema name reachable from paths/webhooks via $ref."""
    component_schemas = openapi_schema.get("components", {}).get("schemas", {})
    reachable: set[str] = set()
    queue: list[Any] = [
        openapi_schema.get("paths", {}),
        openapi_schema.get("webhooks", {}),
    ]

    while queue:
        node = queue.pop()
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/components/schemas/"):
                name = ref.removeprefix("#/components/schemas/")
                if name not in reachable:
                    reachable.add(name)
                    if name in component_schemas:
                        queue.append(component_schemas[name])
            for key, value in node.items():
                if key == "properties" and isinstance(value, dict):
                    queue.extend(value.values())
                else:
                    queue.append(value)
        elif isinstance(node, list):
            queue.extend(node)
    return reachable


def _assert_no_dangling_or_orphan_schemas(openapi_schema: dict[str, Any]) -> None:
    assert_valid_openapi_31(openapi_schema)
    component_schemas = openapi_schema.get("components", {}).get("schemas", {})
    reachable = _collect_reachable_schema_names(openapi_schema)
    orphans = set(component_schemas) - reachable
    assert not orphans, f"Unexpected orphan component schemas: {sorted(orphans)}"


# ---------------------------------------------------------------------------
# 1. [P1] F-OAI-2 Case A: Cross-mode validation -> serialization & deep chains
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("separate", [True, False])
def test_f_oai_2_p1_post_only_ser_parent_shared_child(separate: bool) -> None:
    class SharedChild(BaseModel):
        x: int = 1

        @computed_field
        @property
        def c(self) -> int:
            return self.x

    class SerParent(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        a: SharedChild
        b: SharedChild

    class OuterPostSer(BaseModel):
        s: SerParent

    app = FastAPI(separate_input_output_schemas=separate)

    @app.post("/p1")
    def ep1(body: OuterPostSer) -> dict[str, int]:
        return {"sum": body.s.a.c + body.s.b.c}

    schema = app.openapi()
    _assert_no_dangling_or_orphan_schemas(schema)

    schemas = schema["components"]["schemas"]
    assert set(schemas) == {
        "HTTPValidationError",
        "OuterPostSer",
        "SerParent",
        "SharedChild",
        "ValidationError",
    }
    assert schemas["SerParent"]["properties"]["a"] == {
        "$ref": "#/components/schemas/SharedChild"
    }
    assert schemas["SerParent"]["properties"]["b"] == {
        "$ref": "#/components/schemas/SharedChild"
    }
    assert set(schemas["SharedChild"]["properties"]) == {"x", "c"}
    assert schemas["SharedChild"]["properties"]["c"]["readOnly"] is True

    resp = TestClient(app).post("/p1", json={"s": {"a": {"x": 2}, "b": {"x": 5}}})
    assert resp.status_code == 200
    assert resp.json() == {"sum": 7}

    # Mixed app: POST OuterPostSer (uses SharedChild in serialization mode) +
    # POST SharedChild (uses SharedChild in validation mode) -> clean Input/Output split!
    app_mixed = FastAPI(separate_input_output_schemas=separate)

    @app_mixed.post("/p1")
    def ep1_mixed(body: OuterPostSer) -> dict[str, int]:
        return {"sum": body.s.a.c + body.s.b.c}

    @app_mixed.post("/child")
    def ep_child(child: SharedChild) -> dict[str, int]:
        return {"x": child.x}

    schema_mixed = app_mixed.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_mixed)
    mixed_schemas = schema_mixed["components"]["schemas"]
    assert "SharedChild-Input" in mixed_schemas
    assert "SharedChild-Output" in mixed_schemas
    assert set(mixed_schemas["SharedChild-Input"]["properties"]) == {"x"}
    assert set(mixed_schemas["SharedChild-Output"]["properties"]) == {"x", "c"}
    assert mixed_schemas["SerParent"]["properties"]["a"] == {
        "$ref": "#/components/schemas/SharedChild-Output"
    }


def test_f_oai_2_p1_deep_val_ser_val_chain_and_exclusions_and_recursion() -> None:
    # Deep chain: POST (val) -> SerParent (ser) -> ValMid (val, 2x) -> GrandChild (2x)
    class GrandChild(BaseModel):
        x: int = 1

        @computed_field
        @property
        def c(self) -> int:
            return self.x

    class ValMid(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        g1: GrandChild
        g2: GrandChild

    class SerParentDeep(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        v1: ValMid
        v2: ValMid

    class OuterDeep(BaseModel):
        s: SerParentDeep

    app_deep = FastAPI()

    @app_deep.post("/deep")
    def ep_deep(body: OuterDeep) -> dict[str, int]:
        return {"x": body.s.v1.g1.x}

    schema_deep = app_deep.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_deep)
    deep_schemas = schema_deep["components"]["schemas"]
    assert set(deep_schemas["GrandChild"]["properties"]) == {"x"}
    assert deep_schemas["ValMid"]["properties"]["g1"] == {
        "$ref": "#/components/schemas/GrandChild"
    }
    assert deep_schemas["SerParentDeep"]["properties"]["v1"] == {
        "$ref": "#/components/schemas/ValMid"
    }

    # POST-only SerParent with Field(exclude=True) & PlainSerializer(return_type=str):
    # excluded/replaced models must not leak as orphans.
    class HiddenInSer(BaseModel):
        secret: Decimal

    class ReplacedInSer(BaseModel):
        raw: Decimal

    class VisibleInSer(BaseModel):
        n: int = 1

        @computed_field
        @property
        def doubled(self) -> int:
            return self.n * 2

    class SerParentExcl(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        h1: HiddenInSer = Field(exclude=True)
        h2: HiddenInSer = Field(exclude=True)
        r1: Annotated[
            ReplacedInSer, PlainSerializer(lambda v: str(v.raw), return_type=str)
        ]
        r2: Annotated[
            ReplacedInSer, PlainSerializer(lambda v: str(v.raw), return_type=str)
        ]
        v1: VisibleInSer
        v2: VisibleInSer

    class OuterSerExcl(BaseModel):
        s: SerParentExcl

    app_excl = FastAPI()

    @app_excl.post("/ser-excl")
    def ep_excl(body: OuterSerExcl) -> dict[str, int]:
        return {"n": body.s.v1.n}

    schema_excl = app_excl.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_excl)
    excl_schemas = schema_excl["components"]["schemas"]
    assert "HiddenInSer" not in excl_schemas
    assert "ReplacedInSer" not in excl_schemas
    assert "VisibleInSer" in excl_schemas
    assert set(excl_schemas["VisibleInSer"]["properties"]) == {"n", "doubled"}

    # Recursive model inside POST-only SerParent
    class RecSerChild(BaseModel):
        val: int = 1
        nxt: "RecSerChild | None" = None

        @computed_field
        @property
        def tag(self) -> str:
            return f"v={self.val}"

    RecSerChild.model_rebuild()

    class SerParentRec(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        root: RecSerChild

    class OuterSerRec(BaseModel):
        s: SerParentRec

    app_rec = FastAPI()

    @app_rec.post("/ser-rec")
    def ep_rec(body: OuterSerRec) -> dict[str, str]:
        return {"tag": body.s.root.tag}

    schema_rec = app_rec.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_rec)
    rec_schemas = schema_rec["components"]["schemas"]
    assert set(rec_schemas["RecSerChild"]["properties"]) == {"val", "nxt", "tag"}
    assert rec_schemas["RecSerChild"]["properties"]["tag"]["readOnly"] is True


# ---------------------------------------------------------------------------
# 2. [P1] F-OAI-2 Case B: Custom __get_pydantic_json_schema__ resolving
#    excluded definition refs
# ---------------------------------------------------------------------------


def test_f_oai_2_p5_custom_js_resolves_excluded_def_ref() -> None:
    class CustomDef(BaseModel):
        v: int = 1

    class UnusedExcludedDef(BaseModel):
        z: int = 2

    class CustomHolder(BaseModel):
        hidden1: CustomDef = Field(exclude=True)
        hidden2: CustomDef = Field(exclude=True)
        unused1: UnusedExcludedDef = Field(exclude=True)
        unused2: UnusedExcludedDef = Field(exclude=True)

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            fields = cast(dict[str, Any], cs)["schema"]["fields"]
            return {
                "type": "object",
                "properties": {"exposed": handler(fields["hidden1"]["schema"])},
            }

    app = FastAPI()

    @app.get("/p5", response_model=CustomHolder)
    def ep5() -> Any:
        d = CustomDef(v=1)
        u = UnusedExcludedDef(z=2)
        return CustomHolder(hidden1=d, hidden2=d, unused1=u, unused2=u)

    schema = app.openapi()
    _assert_no_dangling_or_orphan_schemas(schema)

    schemas = schema["components"]["schemas"]
    assert set(schemas) == {"CustomHolder", "CustomDef"}
    assert "UnusedExcludedDef" not in schemas
    assert schemas["CustomHolder"]["properties"]["exposed"] == {
        "$ref": "#/components/schemas/CustomDef"
    }
    assert set(schemas["CustomDef"]["properties"]) == {"v"}


def test_f_oai_2_p5_custom_js_resolve_ref_schema_and_annotations_and_transitive() -> (
    None
):
    class TransitiveLeaf(BaseModel):
        leaf: str = "ok"

    class TransitiveDef(BaseModel):
        l1: TransitiveLeaf
        l2: TransitiveLeaf

    class ResolveRefHolder(BaseModel):
        h1: TransitiveDef = Field(exclude=True)
        h2: TransitiveDef = Field(exclude=True)

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            fields = cast(dict[str, Any], cs)["schema"]["fields"]
            ref_schema = handler(fields["h1"]["schema"])
            resolved = handler.resolve_ref_schema(ref_schema)
            assert resolved["type"] == "object"
            return {
                "type": "object",
                "properties": {"exposed": ref_schema},
            }

    app_resolve = FastAPI()
    app_resolve.get("/resolve", response_model=ResolveRefHolder)(lambda: None)
    schema_resolve = app_resolve.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_resolve)
    assert set(schema_resolve["components"]["schemas"]) == {
        "ResolveRefHolder",
        "TransitiveDef",
        "TransitiveLeaf",
    }

    # Annotated[..., CustomAnno()] and GetPydanticSchema resolving excluded def ref,
    # while WithJsonSchema must NOT leak unreferenced excluded defs.
    class AnnoTargetDef(BaseModel):
        k: int = 1

    class PlainWithExcluded(BaseModel):
        h1: AnnoTargetDef = Field(exclude=True)
        h2: AnnoTargetDef = Field(exclude=True)
        ok: str = "x"

    plain_core = cast(dict[str, Any], PlainWithExcluded.__pydantic_core_schema__)
    excluded_h1_ref: CoreSchema = plain_core["schema"]["schema"]["fields"]["h1"][
        "schema"
    ]

    class CustomAnno:
        def __get_pydantic_json_schema__(
            self, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            return {
                "type": "object",
                "properties": {"from_anno": handler(excluded_h1_ref)},
            }

    class OuterCustomAnno(BaseModel):
        h1: AnnoTargetDef = Field(exclude=True)
        h2: AnnoTargetDef = Field(exclude=True)
        item: Annotated[int, CustomAnno()]

    app_anno = FastAPI()
    app_anno.get("/anno", response_model=OuterCustomAnno)(lambda: None)
    schema_anno = app_anno.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_anno)
    assert set(schema_anno["components"]["schemas"]) == {
        "OuterCustomAnno",
        "AnnoTargetDef",
    }

    def get_pyd_js(cs: CoreSchema, handler: GetJsonSchemaHandler) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {"from_gps": handler(excluded_h1_ref)},
        }

    class OuterGetPyd(BaseModel):
        h1: AnnoTargetDef = Field(exclude=True)
        h2: AnnoTargetDef = Field(exclude=True)
        item: Annotated[
            int,
            GetPydanticSchema(get_pydantic_json_schema=get_pyd_js),
        ]

    app_gps = FastAPI()
    app_gps.get("/gps", response_model=OuterGetPyd)(lambda: None)
    schema_gps = app_gps.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_gps)
    assert set(schema_gps["components"]["schemas"]) == {
        "OuterGetPyd",
        "AnnoTargetDef",
    }

    class OuterWithJS(BaseModel):
        h1: AnnoTargetDef = Field(exclude=True)
        h2: AnnoTargetDef = Field(exclude=True)
        item: Annotated[int, WithJsonSchema({"type": "string"})]

    app_wjs = FastAPI()
    app_wjs.get("/wjs", response_model=OuterWithJS)(lambda: None)
    schema_wjs = app_wjs.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_wjs)
    assert set(schema_wjs["components"]["schemas"]) == {"OuterWithJS"}
    assert "AnnoTargetDef" not in schema_wjs["components"]["schemas"]


# ---------------------------------------------------------------------------
# 3. [P2] F-OAI-1: _core_schema_has_computed_fields() mode tracking &
#    inline val-cache short-circuit under separate_input_output_schemas=False
# ---------------------------------------------------------------------------


def test_f_oai_1_basemodel_val_parent_hoisted_no_spurious_split() -> None:
    class PlainWithComp(BaseModel):
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class ValParent(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        m1: PlainWithComp
        m2: PlainWithComp

    class OuterBugExcl(BaseModel):
        v: ValParent
        secret: int = Field(exclude=True)

    # POST + response_model under separate_input_output_schemas=False:
    # PlainWithComp emits only {'x'}, so OuterBugExcl MUST NOT split into -Input/-Output.
    app = FastAPI(separate_input_output_schemas=False)

    @app.post("/b", response_model=OuterBugExcl)
    def ep(body: OuterBugExcl) -> OuterBugExcl:
        return body

    schema = app.openapi()
    _assert_no_dangling_or_orphan_schemas(schema)
    schemas = schema["components"]["schemas"]
    assert "OuterBugExcl" in schemas
    assert "OuterBugExcl-Input" not in schemas
    assert "OuterBugExcl-Output" not in schemas
    assert set(schemas["PlainWithComp"]["properties"]) == {"x"}

    # Pure GET under separate_input_output_schemas=False: PlainWithComp also emits only {'x'}.
    app_get = FastAPI(separate_input_output_schemas=False)
    app_get.get("/g", response_model=OuterBugExcl)(lambda: None)
    schema_get = app_get.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_get)
    assert set(schema_get["components"]["schemas"]["PlainWithComp"]["properties"]) == {
        "x"
    }

    # Sibling PlainWithComp outside ValParent DOES emit comp -> MUST still split!
    class OuterWithDirectComp(BaseModel):
        v: ValParent
        direct: PlainWithComp
        secret: int = Field(exclude=True)

    app_split = FastAPI(separate_input_output_schemas=False)

    @app_split.post("/split", response_model=OuterWithDirectComp)
    def ep_split(body: OuterWithDirectComp) -> OuterWithDirectComp:
        return body

    schema_split = app_split.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_split)
    split_schemas = schema_split["components"]["schemas"]
    assert "OuterWithDirectComp-Input" in split_schemas
    assert "OuterWithDirectComp-Output" in split_schemas
    assert set(split_schemas["PlainWithComp-Output"]["properties"]) == {"x", "comp"}
    assert set(split_schemas["PlainWithComp-Input"]["properties"]) == {"x"}


def test_f_oai_1_pydantic_dataclass_and_inline_single_ref_val_parent() -> None:
    @pydantic.dataclasses.dataclass
    class PydDCComp:
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class PlainWithComp(BaseModel):
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class ValWithPydDC(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        d: PydDCComp

    class OuterPydDC(BaseModel):
        v: ValWithPydDC
        secret: int = Field(exclude=True)

    class ValParentSingle(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        m1: PlainWithComp

    class OuterSingle(BaseModel):
        v: ValParentSingle
        secret: int = Field(exclude=True)

    # Reproducer B (P6): POST + response_model under separate_input_output_schemas=False.
    # Because POST body populates (PydDCComp, 'validation') / (PlainWithComp, 'validation')
    # first, Pydantic short-circuits the inline child to {'x'} — so Outer MUST NOT split!
    app_pdc = FastAPI(separate_input_output_schemas=False)

    @app_pdc.post("/p", response_model=OuterPydDC)
    def ep_pdc(body: OuterPydDC) -> OuterPydDC:
        return body

    schema_pdc = app_pdc.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_pdc)
    schemas_pdc = schema_pdc["components"]["schemas"]
    assert "OuterPydDC" in schemas_pdc
    assert "OuterPydDC-Input" not in schemas_pdc
    assert "OuterPydDC-Output" not in schemas_pdc
    assert set(schemas_pdc["PydDCComp"]["properties"]) == {"x"}

    app_single = FastAPI(separate_input_output_schemas=False)

    @app_single.post("/p", response_model=OuterSingle)
    def ep_single(body: OuterSingle) -> OuterSingle:
        return body

    schema_single = app_single.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_single)
    schemas_single = schema_single["components"]["schemas"]
    assert "OuterSingle" in schemas_single
    assert "OuterSingle-Input" not in schemas_single
    assert "OuterSingle-Output" not in schemas_single
    assert set(schemas_single["PlainWithComp"]["properties"]) == {"x"}

    # Pure GET under separate_input_output_schemas=False:
    # No preceding validation input exists, so Pydantic enters the inline child,
    # pushes its {} config (resetting mode to serialization), and ACTUALLY emits `comp`!
    for outer_cls, child_name in (
        (OuterPydDC, "PydDCComp"),
        (OuterSingle, "PlainWithComp"),
    ):
        app_get = FastAPI(separate_input_output_schemas=False)
        app_get.get("/g", response_model=outer_cls)(lambda: None)
        schema_get = app_get.openapi()
        _assert_no_dangling_or_orphan_schemas(schema_get)
        schemas_get = schema_get["components"]["schemas"]
        assert set(schemas_get[child_name]["properties"]) == {"x", "comp"}
        assert schemas_get[child_name]["properties"]["comp"]["readOnly"] is True

    # Double-ref PydDCComp (hoisted into definitions): neither GET nor POST+resp emits comp
    class ValWithPydDCDouble(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        d1: PydDCComp
        d2: PydDCComp

    class OuterPydDCDouble(BaseModel):
        v: ValWithPydDCDouble
        secret: int = Field(exclude=True)

    app_dc2 = FastAPI(separate_input_output_schemas=False)

    @app_dc2.post("/dc2", response_model=OuterPydDCDouble)
    def ep_dc2(body: OuterPydDCDouble) -> OuterPydDCDouble:
        return body

    schema_dc2 = app_dc2.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_dc2)
    schemas_dc2 = schema_dc2["components"]["schemas"]
    assert "OuterPydDCDouble" in schemas_dc2
    assert "OuterPydDCDouble-Input" not in schemas_dc2
    assert "OuterPydDCDouble-Output" not in schemas_dc2
    assert set(schemas_dc2["PydDCComp"]["properties"]) == {"x"}


# ---------------------------------------------------------------------------
# 4. [P3] F-RT-1: _AppDispatchState & _IncludedRouter post-warmup route
#    path_regex / matches mutation and deletion
# ---------------------------------------------------------------------------


def test_f_rt_1_post_warmup_path_regex_and_matches_mutation_and_delete() -> None:
    app = FastAPI()

    @app.get("/old")
    def old_ep() -> dict[str, str]:
        return {"from": "old"}

    client = TestClient(app)
    assert client.get("/old").status_code == 200  # warm _app_dispatch_state

    rt = next(r for r in app.router.routes if getattr(r, "path", None) == "/old")
    assert isinstance(rt, APIRoute)

    # Creating a standalone APIRoute must NOT spuriously bump _global_routes_version
    ver_before_init = fastapi_routing._global_routes_version
    _ = APIRoute("/unregistered", endpoint=old_ep, methods=["GET"])
    assert fastapi_routing._global_routes_version == ver_before_init

    # 1) Post-warmup path_regex mutation on static APIRoute
    orig_regex = rt.path_regex
    rt.path_regex = re.compile(r"^/mutated$")
    assert client.get("/mutated").status_code == 200
    assert client.get("/mutated").json() == {"from": "old"}
    assert client.get("/old").status_code == 404

    # Restore path_regex
    rt.path_regex = orig_regex
    assert client.get("/old").status_code == 200
    assert client.get("/mutated").status_code == 404

    # 2) Post-warmup instance-level matches monkey-patch + deletion
    def custom_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope.get("type") == "http" and scope.get("path") == "/custom":
            return Match.FULL, {
                "endpoint": rt.endpoint,
                "path_params": {},
                "route": rt,
            }
        return Match.NONE, {}

    rt_any: Any = rt
    rt_any.matches = custom_matches
    assert client.get("/custom").status_code == 200
    assert client.get("/custom").json() == {"from": "old"}
    assert client.get("/old").status_code == 404

    del rt_any.matches
    assert client.get("/custom").status_code == 404
    assert client.get("/old").status_code == 200
    assert client.get("/old").json() == {"from": "old"}


def test_f_rt_1_post_warmup_included_router_and_starlette_route_mutations() -> None:
    app = FastAPI()
    sub = APIRouter()

    @sub.get("/sub-old")
    def sub_ep() -> dict[str, str]:
        return {"from": "sub"}

    app.include_router(sub)

    async def plain_ep(_request: Request) -> JSONResponse:
        return JSONResponse({"from": "plain"})

    app.add_route("/plain-old", plain_ep, methods=["GET"])

    client = TestClient(app)
    assert client.get("/sub-old").json() == {"from": "sub"}
    assert client.get("/plain-old").json() == {"from": "plain"}

    # Mutate APIRoute inside included router after warmup
    sub_rt = next(r for r in sub.routes if getattr(r, "path", None) == "/sub-old")
    assert isinstance(sub_rt, APIRoute)
    sub_orig_regex = sub_rt.path_regex
    sub_rt.path_regex = re.compile(r"^/sub-mutated$")
    assert client.get("/sub-mutated").status_code == 200
    assert client.get("/sub-mutated").json() == {"from": "sub"}
    assert client.get("/sub-old").status_code == 404

    sub_rt.path_regex = sub_orig_regex
    assert client.get("/sub-old").status_code == 200

    def sub_custom_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope.get("type") == "http" and scope.get("path") == "/sub-custom":
            return Match.FULL, {
                "endpoint": sub_rt.endpoint,
                "path_params": {},
                "route": sub_rt,
            }
        return Match.NONE, {}

    sub_rt_any: Any = sub_rt
    sub_rt_any.matches = sub_custom_matches
    assert client.get("/sub-custom").status_code == 200
    assert client.get("/sub-custom").json() == {"from": "sub"}
    assert client.get("/sub-old").status_code == 404
    del sub_rt_any.matches
    assert client.get("/sub-old").status_code == 200

    # Mutate plain Starlette Route after warmup
    plain_rt = next(
        r for r in app.router.routes if getattr(r, "path", None) == "/plain-old"
    )
    assert isinstance(plain_rt, Route)
    plain_orig_regex = plain_rt.path_regex
    plain_rt.path_regex = re.compile(r"^/plain-mutated$")
    assert client.get("/plain-mutated").status_code == 200
    assert client.get("/plain-mutated").json() == {"from": "plain"}
    assert client.get("/plain-old").status_code == 404

    plain_rt.path_regex = plain_orig_regex
    assert client.get("/plain-old").status_code == 200

    def plain_custom_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope.get("type") == "http" and scope.get("path") == "/plain-custom":
            return Match.FULL, {
                "endpoint": plain_ep,
                "path_params": {},
            }
        return Match.NONE, {}

    plain_rt_any: Any = plain_rt
    plain_rt_any.matches = plain_custom_matches
    assert client.get("/plain-custom").status_code == 200
    assert client.get("/plain-custom").json() == {"from": "plain"}
    assert client.get("/plain-old").status_code == 404
    del plain_rt_any.matches
    assert client.get("/plain-old").status_code == 200


# ---------------------------------------------------------------------------
# 5. Deep review regression locks:
#    - Zero re-entrant double generation for self-recursive / mutually-recursive
#      models (direct, cross-mode, and excluded custom-JS) + direct generate() cleanup
#    - F-OAI-1 populated-val-ref mode accuracy (Val->Ser->@computed_field,
#      custom __get_pydantic_json_schema__ non-poisoning, stdlib dataclass,
#      and cross-route ordering)
#    - F-RT-1 dynamic APIRoute, delete+reassign path_regex, flag-only path_regex
#      change, repeated plain Starlette Route mutations, and prefixed router path
# ---------------------------------------------------------------------------


def test_f_oai_2_no_reentrant_double_generation_and_direct_generate_cleanup() -> None:
    calls: list[str] = []

    def make_hook(tag: str) -> Any:
        def hook(cs: CoreSchema, handler: GetJsonSchemaHandler) -> dict[str, Any]:
            calls.append(tag)
            return handler(cs)

        return hook

    # 1) Direct self-recursive model: hook called exactly 1x
    class SelfRec(BaseModel):
        v: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("self"))]
        nxt: "SelfRec | None" = None

    SelfRec.model_rebuild()
    app_self = FastAPI()
    app_self.get("/self", response_model=SelfRec)(lambda: None)
    schema_self = app_self.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_self)
    assert calls == ["self"]

    # 2) Direct mutually-recursive models: each hook called exactly 1x
    calls.clear()

    class MutA(BaseModel):
        a: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("A"))]
        b: "MutB | None" = None

    class MutB(BaseModel):
        b: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("B"))]
        a: "MutA | None" = None

    MutA.model_rebuild()
    MutB.model_rebuild()
    app_mut = FastAPI()
    app_mut.get("/mut", response_model=MutA)(lambda: None)
    schema_mut = app_mut.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_mut)
    assert sorted(calls) == ["A", "B"]

    # 3) Cross-mode (POST -> SerParent -> 2x hoisted MutSerA <-> MutSerB): 1x each
    calls.clear()

    class MutSerA(BaseModel):
        a: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("SA"))]
        b: "MutSerB | None" = None

        @computed_field
        @property
        def ta(self) -> str:
            return "a"

    class MutSerB(BaseModel):
        b: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("SB"))]
        a: "MutSerA | None" = None

        @computed_field
        @property
        def tb(self) -> str:
            return "b"

    MutSerA.model_rebuild()
    MutSerB.model_rebuild()

    class SerParentMut(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        r1: MutSerA
        r2: MutSerA

    class OuterSerMut(BaseModel):
        s: SerParentMut

    app_ser_mut = FastAPI()

    @app_ser_mut.post("/ser-mut")
    def ep_ser_mut(body: OuterSerMut) -> dict[str, str]:
        return {"ta": body.s.r1.ta}

    schema_ser_mut = app_ser_mut.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_ser_mut)
    assert sorted(calls) == ["SA", "SB"]
    assert set(schema_ser_mut["components"]["schemas"]["MutSerA"]["properties"]) == {
        "a",
        "b",
        "ta",
    }
    assert set(schema_ser_mut["components"]["schemas"]["MutSerB"]["properties"]) == {
        "b",
        "a",
        "tb",
    }

    # 4) Custom __get_pydantic_json_schema__ resolving excluded mutually-recursive A <-> B
    calls.clear()

    class ExclMutA(BaseModel):
        a: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("EA"))]
        b: "ExclMutB | None" = None

    class ExclMutB(BaseModel):
        b: Annotated[int, GetPydanticSchema(get_pydantic_json_schema=make_hook("EB"))]
        a: "ExclMutA | None" = None

    ExclMutA.model_rebuild()
    ExclMutB.model_rebuild()

    class ExclMutHolder(BaseModel):
        h1: ExclMutA = Field(exclude=True)
        h2: ExclMutA = Field(exclude=True)

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            fields = cast(dict[str, Any], cs)["schema"]["fields"]
            ref_schema = handler(fields["h1"]["schema"])
            resolved = handler.resolve_ref_schema(ref_schema)
            assert resolved["type"] == "object"
            return {"type": "object", "properties": {"exposed": ref_schema}}

    app_excl_mut = FastAPI()
    app_excl_mut.get("/excl-mut", response_model=ExclMutHolder)(lambda: None)
    schema_excl_mut = app_excl_mut.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_excl_mut)
    assert set(schema_excl_mut["components"]["schemas"]) == {
        "ExclMutHolder",
        "ExclMutA",
        "ExclMutB",
    }
    assert sorted(calls) == ["EA", "EB"]

    # 5) Direct GenerateJsonSchema().generate() works cross-mode and clears internal state
    gen = GenerateJsonSchema(ref_template=REF_TEMPLATE)
    direct = gen.generate(TypeAdapter(OuterSerMut).core_schema, mode="validation")
    assert set(direct["$defs"]["MutSerA"]["properties"]) == {"a", "b", "ta"}
    assert set(direct["$defs"]["MutSerB"]["properties"]) == {"b", "a", "tb"}
    assert gen._known_core_defs is None
    assert gen._generating_core_mode_refs is None
    assert gen._pending_core_mode_refs is None
    assert gen._definitions_reachability is None


def test_f_oai_1_val_to_ser_comp_skip_holder_stdlib_dc_and_cross_route_modes() -> None:
    # 1) ValParent -> SerChildWithComp (override="serialization", @computed_field):
    #    SerChildWithComp ACTUALLY emits comp even under POST+response_model -> MUST split!
    class SerChildWithComp(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class ValToSerComp(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        s: SerChildWithComp

    class OuterValToSerComp(BaseModel):
        v: ValToSerComp
        secret: int = Field(exclude=True)

    app_v2s = FastAPI(separate_input_output_schemas=False)

    @app_v2s.post("/v2s", response_model=OuterValToSerComp)
    def ep_v2s(body: OuterValToSerComp) -> OuterValToSerComp:
        return body

    schema_v2s = app_v2s.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_v2s)
    schemas_v2s = schema_v2s["components"]["schemas"]
    assert "OuterValToSerComp-Input" in schemas_v2s
    assert "OuterValToSerComp-Output" in schemas_v2s
    assert set(schemas_v2s["OuterValToSerComp-Input"]["properties"]) == {"v", "secret"}
    assert set(schemas_v2s["OuterValToSerComp-Output"]["properties"]) == {"v"}
    assert set(schemas_v2s["SerChildWithComp"]["properties"]) == {"x", "comp"}

    # 2) Preceding POST with custom __get_pydantic_json_schema__ that skips PlainWithComp
    #    MUST NOT poison GET OuterSingle (which genuinely emits comp).
    class PlainWithComp(BaseModel):
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class ValParentSingle(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        m1: PlainWithComp

    class OuterSingle(BaseModel):
        v: ValParentSingle
        secret: int = Field(exclude=True)

    class SkipHolder(BaseModel):
        p: PlainWithComp

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            return {"type": "object", "properties": {"override": {"type": "string"}}}

    app_skip = FastAPI(separate_input_output_schemas=False)

    @app_skip.post("/skip")
    def ep_skip(body: SkipHolder) -> dict[str, int]:
        return {"x": body.p.x}

    app_skip.get("/single", response_model=OuterSingle)(lambda: None)
    schema_skip = app_skip.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_skip)
    assert set(schema_skip["components"]["schemas"]["PlainWithComp"]["properties"]) == {
        "x",
        "comp",
    }
    assert set(schema_skip["components"]["schemas"]["OuterSingle"]["properties"]) == {
        "v"
    }

    # 3) 4-level POST SerTop -> 2x ValParentSingle -> 1x PlainWithComp populates
    #    (PlainWithComp, "validation") under base_mode="serialization" (emitting comp!),
    #    so GET OuterSingle must still preserve comp & exclude secret.
    class SerTop(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        v1: ValParentSingle
        v2: ValParentSingle

    app_4lvl = FastAPI(separate_input_output_schemas=False)

    @app_4lvl.post("/top")
    def ep_top(body: SerTop) -> dict[str, int]:
        return {"x": body.v1.m1.x}

    app_4lvl.get("/single", response_model=OuterSingle)(lambda: None)
    schema_4lvl = app_4lvl.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_4lvl)
    assert set(schema_4lvl["components"]["schemas"]["PlainWithComp"]["properties"]) == {
        "x",
        "comp",
    }
    assert set(schema_4lvl["components"]["schemas"]["OuterSingle"]["properties"]) == {
        "v"
    }

    # 4) Stdlib dataclass with @computed_field inside ValParent: inherits validation
    #    config (no __pydantic_config__) -> emits only {'x'} on BOTH GET and POST+resp.
    @dataclasses.dataclass
    class StdDCComp:
        x: int = 1

        @computed_field
        @property
        def comp(self) -> int:
            return self.x

    class ValWithStdDC(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        d: StdDCComp

    class OuterStdDC(BaseModel):
        v: ValWithStdDC
        secret: int = Field(exclude=True)

    app_std = FastAPI(separate_input_output_schemas=False)

    @app_std.post("/std", response_model=OuterStdDC)
    def ep_std(body: OuterStdDC) -> OuterStdDC:
        return body

    schema_std = app_std.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_std)
    assert "OuterStdDC" in schema_std["components"]["schemas"]
    assert "OuterStdDC-Input" not in schema_std["components"]["schemas"]
    assert set(schema_std["components"]["schemas"]["StdDCComp"]["properties"]) == {"x"}

    app_std_get = FastAPI(separate_input_output_schemas=False)
    app_std_get.get("/std", response_model=OuterStdDC)(lambda: None)
    schema_std_get = app_std_get.openapi()
    _assert_no_dangling_or_orphan_schemas(schema_std_get)
    assert set(schema_std_get["components"]["schemas"]["StdDCComp"]["properties"]) == {
        "x"
    }


def test_f_rt_1_dynamic_delete_reassign_flags_repeated_plain_and_prefixed_router() -> (
    None
):
    app = FastAPI()

    @app.get("/items/{item_id}")
    def dyn_ep(item_id: str) -> dict[str, str]:
        return {"id": item_id}

    @app.get("/case")
    def case_ep() -> dict[str, bool]:
        return {"ok": True}

    async def plain_ep(_request: Request) -> JSONResponse:
        return JSONResponse({"plain": True})

    app.add_route("/plain", plain_ep, methods=["GET"])

    sub = APIRouter()

    @sub.get("/orig")
    def sub_orig() -> dict[str, str]:
        return {"sub": "orig"}

    app.include_router(sub, prefix="/v1")

    client = TestClient(app)
    assert client.get("/items/42").json() == {"id": "42"}
    assert client.get("/case").status_code == 200
    assert client.get("/CASE").status_code == 404
    assert client.get("/plain").json() == {"plain": True}
    assert client.get("/v1/orig").json() == {"sub": "orig"}

    # 1) Dynamic APIRoute path_regex mutation + del/reassign after init
    dyn_rt = next(
        r for r in app.router.routes if getattr(r, "path", None) == "/items/{item_id}"
    )
    assert isinstance(dyn_rt, APIRoute)
    dyn_orig_rx = dyn_rt.path_regex
    dyn_rt.path_regex = re.compile(r"^/alt/(?P<item_id>\w+)$")
    assert client.get("/alt/99").json() == {"id": "99"}
    assert client.get("/items/99").status_code == 404
    del dyn_rt.path_regex
    dyn_rt.path_regex = dyn_orig_rx
    assert client.get("/items/77").json() == {"id": "77"}
    assert client.get("/alt/77").status_code == 404

    # 2) Same pattern with different regex flags (re.IGNORECASE)
    case_rt = next(r for r in app.router.routes if getattr(r, "path", None) == "/case")
    assert isinstance(case_rt, APIRoute)
    case_rt.path_regex = re.compile(r"^/case$", re.IGNORECASE)
    assert client.get("/CASE").status_code == 200

    # 3) Repeated plain Starlette Route path_regex mutations (2nd mutation after dyn_prefix=="")
    plain_rt = next(
        r for r in app.router.routes if getattr(r, "path", None) == "/plain"
    )
    assert isinstance(plain_rt, Route)
    plain_orig = plain_rt.path_regex
    plain_rt.path_regex = re.compile(r"^/plain-1$")
    assert client.get("/plain-1").status_code == 200
    assert client.get("/plain").status_code == 404
    plain_rt.path_regex = re.compile(r"^/plain-2$")
    assert client.get("/plain-2").status_code == 200
    assert client.get("/plain-1").status_code == 404
    plain_rt.path_regex = plain_orig
    assert client.get("/plain").status_code == 200

    # 4) Prefixed included router route.path & route.matches mutations
    sub_rt = next(r for r in sub.routes if getattr(r, "path", None) == "/orig")
    assert isinstance(sub_rt, APIRoute)
    sub_rt.path = "/renamed"
    assert client.get("/v1/renamed").json() == {"sub": "orig"}
    assert client.get("/v1/orig").status_code == 404

    def custom_sub_matches(scope: Scope) -> tuple[Match, Scope]:
        if scope.get("type") == "http" and scope.get("path") == "/v1/custom":
            return Match.FULL, {
                "endpoint": sub_rt.endpoint,
                "path_params": {},
                "route": sub_rt,
            }
        return Match.NONE, {}

    sub_rt_any: Any = sub_rt
    sub_rt_any.matches = custom_sub_matches
    assert client.get("/v1/custom").json() == {"sub": "orig"}
    assert client.get("/v1/renamed").status_code == 404
    del sub_rt_any.matches
    assert client.get("/v1/renamed").json() == {"sub": "orig"}


def test_f_oai_2_nested_deferred_resolve_ref_schema_no_lookup_error() -> None:
    """Synchronous DFS in definition_ref_schema populates nested deferred child
    definitions before custom __get_pydantic_json_schema__ calls
    handler.resolve_ref_schema(...) (both cross-mode POST->SerParent and
    excluded transitive definitions)."""

    class DeepLeaf(BaseModel):
        val: int = 1

    class InnerCustom(BaseModel):
        d1: DeepLeaf
        d2: DeepLeaf

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            schema = handler(cs)
            resolved = handler.resolve_ref_schema(schema["properties"]["d1"])
            return {**schema, "x-leaf-type": resolved["type"]}

    class SerParent(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        i1: InnerCustom
        i2: InnerCustom

    class OuterPost(BaseModel):
        s: SerParent

    app1 = FastAPI()

    @app1.post("/nested-resolve")
    def ep1(body: OuterPost) -> dict[str, int]:
        return {"v": body.s.i1.d1.val}

    s1 = app1.openapi()
    _assert_no_dangling_or_orphan_schemas(s1)
    assert s1["components"]["schemas"]["InnerCustom"]["x-leaf-type"] == "object"
    assert "DeepLeaf" in s1["components"]["schemas"]

    # Excluded transitive custom __get_pydantic_json_schema__ calling resolve_ref_schema
    class ExclHolder(BaseModel):
        hidden1: InnerCustom = Field(exclude=True)
        hidden2: InnerCustom = Field(exclude=True)

        @classmethod
        def __get_pydantic_json_schema__(
            cls, cs: CoreSchema, handler: GetJsonSchemaHandler
        ) -> dict[str, Any]:
            cs_any: Any = cs
            fields = cs_any["schema"]["fields"]
            return {
                "type": "object",
                "properties": {"exposed": handler(fields["hidden1"]["schema"])},
            }

    app2 = FastAPI()

    @app2.get("/excl-nested-resolve", response_model=ExclHolder)
    def ep2() -> Any:
        return None

    s2 = app2.openapi()
    _assert_no_dangling_or_orphan_schemas(s2)
    assert s2["components"]["schemas"]["InnerCustom"]["x-leaf-type"] == "object"
    assert "DeepLeaf" in s2["components"]["schemas"]
