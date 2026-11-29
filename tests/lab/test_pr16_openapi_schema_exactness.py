"""Semantic-lock & exactness tests for PR #16: OpenAPI 3.1 F7 + F8 + excluded
@computed_field + dead get_flat_models_from_fields() removal in get_definitions().
"""

import dataclasses
import warnings
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Generic, Literal, NotRequired, Required, TypeVar

import pydantic
import pytest
from fastapi import FastAPI, Form
from fastapi._compat import PYDANTIC_VERSION_MINOR_TUPLE
from fastapi._compat.v2 import (
    GenerateJsonSchema,
    _annotation_has_computed_fields,
    _core_schema_has_computed_fields,
)
from fastapi.openapi.constants import REF_TEMPLATE
from fastapi.testclient import TestClient
from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    GetPydanticSchema,
    Json,
    PlainSerializer,
    RootModel,
    WithJsonSchema,
    computed_field,
    field_serializer,
    model_serializer,
    with_config,
)
from pydantic_core import core_schema
from typing_extensions import ReadOnly, TypedDict

from benchmarks.lab.bench_large_app_startup import (
    _canonical_openapi_sha256,
    build_domain_model_registry,
    build_large_app,
)
from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

T = TypeVar("T")


class _MoneyM(BaseModel):
    amount: Decimal


class _CompM(BaseModel):
    n: int

    @computed_field
    def doubled(self) -> int:
        return self.n * 2


class _GenericBM(BaseModel, Generic[T]):
    hidden: T = Field(exclude=True)
    ok: int


class _GenericTD(TypedDict, Generic[T]):
    hidden: Annotated[T, Field(exclude=True)]
    ok: int


@pydantic.dataclasses.dataclass
class _GenericPDC(Generic[T]):
    hidden: Annotated[T, Field(exclude=True)]
    ok: int


@dataclasses.dataclass
class _GenericStdDC(Generic[T]):
    hidden: Annotated[T, Field(exclude=True)]
    ok: int


# ---------------------------------------------------------------------------
# Group 1: F7 Core (Excluded Models, Hoisted Defs, Self-Recursive, Nested,
#          Dataclass/TypedDict, Non-Mutation)
# ---------------------------------------------------------------------------


def test_f7_single_excluded_model_pub1_no_leak_or_split() -> None:
    class Pub1(BaseModel):
        ok: str
        secret: _MoneyM = Field(exclude=True)

    # Pure GET: zero leaked schemas
    app_get = FastAPI()

    @app_get.get("/pub1")
    def read_pub1() -> Pub1:
        return Pub1(ok="hi", secret=_MoneyM(amount=Decimal("1.25")))

    schema_get = app_get.openapi()
    assert_valid_openapi_31(schema_get)
    assert set(schema_get["components"]["schemas"]) == {"Pub1"}
    assert set(schema_get["components"]["schemas"]["Pub1"]["properties"]) == {"ok"}
    resp = TestClient(app_get).get("/pub1")
    assert resp.status_code == 200
    assert resp.json() == {"ok": "hi"}

    # Paired with POST _MoneyM: _MoneyM stays unified (no _MoneyM-Output split)
    app_mixed = FastAPI()

    @app_mixed.post("/money")
    def create_money(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    @app_mixed.get("/pub1")
    def read_pub1_mixed() -> Pub1:
        return Pub1(ok="hi", secret=_MoneyM(amount=Decimal("2.50")))

    schema_mixed = app_mixed.openapi()
    assert_valid_openapi_31(schema_mixed)
    schemas_mixed = schema_mixed["components"]["schemas"]
    assert "_MoneyM" in schemas_mixed
    assert "_MoneyM-Input" not in schemas_mixed
    assert "_MoneyM-Output" not in schemas_mixed
    assert "anyOf" in schemas_mixed["_MoneyM"]["properties"]["amount"]


def test_f7_double_hoisted_excluded_model_pub2_and_non_mutation() -> None:
    class Pub2(BaseModel):
        ok: str
        s1: _MoneyM = Field(exclude=True)
        s2: _MoneyM = Field(exclude=True)

    orig_core_schema = Pub2.__pydantic_core_schema__
    assert isinstance(orig_core_schema, dict)
    assert orig_core_schema["type"] == "definitions"
    orig_defs_list = orig_core_schema["definitions"]
    orig_defs_snapshot = list(orig_defs_list)
    assert len(orig_defs_snapshot) == 1

    # Pure GET: hoisted _MoneyM must not leak
    app_get = FastAPI()

    @app_get.get("/pub2")
    def read_pub2() -> Pub2:
        m = _MoneyM(amount=Decimal("3.00"))
        return Pub2(ok="ok", s1=m, s2=m)

    schema_get = app_get.openapi()
    assert_valid_openapi_31(schema_get)
    assert set(schema_get["components"]["schemas"]) == {"Pub2"}
    assert set(schema_get["components"]["schemas"]["Pub2"]["properties"]) == {"ok"}

    # Core schema definitions must never be mutated in place
    assert Pub2.__pydantic_core_schema__ is orig_core_schema
    assert Pub2.__pydantic_core_schema__["definitions"] is orig_defs_list
    assert Pub2.__pydantic_core_schema__["definitions"] == orig_defs_snapshot

    # Validation JSON schema on Pub2 directly must remain intact
    val_schema = Pub2.model_json_schema(mode="validation")
    assert set(val_schema["properties"]) == {"ok", "s1", "s2"}
    assert "_MoneyM" in val_schema["$defs"]

    # Paired with POST _MoneyM: zero _MoneyM-Output split
    app_mixed = FastAPI()

    @app_mixed.post("/money")
    def create_money(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    @app_mixed.get("/pub2")
    def read_pub2_mixed() -> Pub2:
        m = _MoneyM(amount=Decimal("3.00"))
        return Pub2(ok="ok", s1=m, s2=m)

    schema_mixed = app_mixed.openapi()
    assert_valid_openapi_31(schema_mixed)
    schemas_mixed = schema_mixed["components"]["schemas"]
    assert "_MoneyM" in schemas_mixed
    assert "_MoneyM-Input" not in schemas_mixed
    assert "_MoneyM-Output" not in schemas_mixed
    assert Pub2.__pydantic_core_schema__["definitions"] == orig_defs_snapshot

    # Deferred double-excluded model (defer_build=True): exercises MockCoreSchema
    # entering GenerateJsonSchema.definitions_schema() under separate=True
    class DeferredDoubleExcl(BaseModel):
        model_config = ConfigDict(defer_build=True)
        ok: str
        s1: _MoneyM = Field(exclude=True)
        s2: _MoneyM = Field(exclude=True)

    app_def = FastAPI(separate_input_output_schemas=True)
    app_def.get("/def-pub2", response_model=DeferredDoubleExcl)(lambda: None)
    schema_def = app_def.openapi()
    assert_valid_openapi_31(schema_def)
    assert set(schema_def["components"]["schemas"]) == {"DeferredDoubleExcl"}
    assert set(
        schema_def["components"]["schemas"]["DeferredDoubleExcl"]["properties"]
    ) == {"ok"}


def test_f7_self_recursive_and_nested_excluded_models() -> None:
    class RecSecret(BaseModel):
        val: int
        nxt: "RecSecret | None" = None

    class PubRec(BaseModel):
        name: str
        parent: "PubRec | None" = Field(default=None, exclude=True)
        secret: RecSecret | None = Field(default=None, exclude=True)

    RecSecret.model_rebuild()
    PubRec.model_rebuild()

    app_rec = FastAPI()

    @app_rec.get("/pub-rec")
    def read_pub_rec() -> PubRec:
        return PubRec(name="root", secret=RecSecret(val=1))

    schema_rec = app_rec.openapi()
    assert_valid_openapi_31(schema_rec)
    assert set(schema_rec["components"]["schemas"]) == {"PubRec"}
    assert set(schema_rec["components"]["schemas"]["PubRec"]["properties"]) == {"name"}

    class MidExcl(BaseModel):
        tag: str
        h1: _MoneyM = Field(exclude=True)
        h2: _MoneyM = Field(exclude=True)

    class OuterWrap(BaseModel):
        mid: MidExcl

    app_nested = FastAPI()

    @app_nested.get("/outer")
    def read_outer() -> OuterWrap:
        m = _MoneyM(amount=Decimal("4.50"))
        return OuterWrap(mid=MidExcl(tag="t", h1=m, h2=m))

    schema_nested = app_nested.openapi()
    assert_valid_openapi_31(schema_nested)
    assert set(schema_nested["components"]["schemas"]) == {"OuterWrap", "MidExcl"}
    assert set(schema_nested["components"]["schemas"]["MidExcl"]["properties"]) == {
        "tag"
    }

    app_nested_mixed = FastAPI()

    @app_nested_mixed.post("/money")
    def post_money(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    @app_nested_mixed.get("/outer")
    def read_outer_mixed() -> OuterWrap:
        m = _MoneyM(amount=Decimal("4.50"))
        return OuterWrap(mid=MidExcl(tag="t", h1=m, h2=m))

    schema_nested_mixed = app_nested_mixed.openapi()
    assert_valid_openapi_31(schema_nested_mixed)
    names = set(schema_nested_mixed["components"]["schemas"])
    assert "_MoneyM" in names
    assert "_MoneyM-Input" not in names
    assert "_MoneyM-Output" not in names


def test_f7_pydantic_dataclass_and_typed_dict_single_and_double_excluded() -> None:
    @pydantic.dataclasses.dataclass
    class PDCSingle:
        ok: str
        s1: _MoneyM = Field(exclude=True)

    @pydantic.dataclasses.dataclass
    class PDCDouble:
        ok: str
        s1: _MoneyM = Field(exclude=True)
        s2: _MoneyM = Field(exclude=True)

    class TDSingle(TypedDict):
        ok: str
        s1: Annotated[_MoneyM, Field(exclude=True)]

    class TDDouble(TypedDict):
        ok: str
        s1: Annotated[_MoneyM, Field(exclude=True)]
        s2: Annotated[_MoneyM, Field(exclude=True)]

    for cls_name, response_type in (
        ("PDCSingle", PDCSingle),
        ("PDCDouble", PDCDouble),
        ("TDSingle", TDSingle),
        ("TDDouble", TDDouble),
    ):
        app_get = FastAPI()
        app_get.get("/item", response_model=response_type)(lambda: None)
        schema_get = app_get.openapi()
        assert_valid_openapi_31(schema_get)
        assert set(schema_get["components"]["schemas"]) == {cls_name}
        assert set(schema_get["components"]["schemas"][cls_name]["properties"]) == {
            "ok"
        }

        app_mixed = FastAPI()

        @app_mixed.post("/money")
        def post_money(money: _MoneyM) -> dict[str, str]:
            return {"amount": str(money.amount)}

        app_mixed.get("/item", response_model=response_type)(lambda: None)
        schema_mixed = app_mixed.openapi()
        assert_valid_openapi_31(schema_mixed)
        names = set(schema_mixed["components"]["schemas"])
        assert "_MoneyM" in names
        assert "_MoneyM-Input" not in names
        assert "_MoneyM-Output" not in names


# ---------------------------------------------------------------------------
# Group 2: F7 Hoisted Serializers, Nested Defs, and json_schema_mode_override
# ---------------------------------------------------------------------------


def test_f7_hoisted_serializers_model_field_and_plain() -> None:
    class ModelSerM(BaseModel):
        m1: _MoneyM
        m2: _MoneyM

        @model_serializer
        def ser(self) -> dict[str, str]:
            return {"total": str(self.m1.amount + self.m2.amount)}

    class FieldSerM(BaseModel):
        m1: _MoneyM
        m2: _MoneyM

        @field_serializer("m1", "m2")
        def ser_m(self, v: _MoneyM) -> str:
            return str(v.amount)

    class PlainSerRetM(BaseModel):
        m1: Annotated[
            _MoneyM, PlainSerializer(lambda v: str(v.amount), return_type=str)
        ]
        m2: Annotated[
            _MoneyM, PlainSerializer(lambda v: str(v.amount), return_type=str)
        ]

    class PlainSerNoRetM(BaseModel):
        m1: Annotated[_MoneyM, PlainSerializer(lambda v: str(v.amount))]
        m2: Annotated[_MoneyM, PlainSerializer(lambda v: str(v.amount))]

    # Serializers with concrete return_type replace _MoneyM -> zero leak & zero split
    for model_cls in (ModelSerM, FieldSerM, PlainSerRetM):
        app_get = FastAPI()
        app_get.get("/ser", response_model=model_cls)(lambda: None)
        schema_get = app_get.openapi()
        assert_valid_openapi_31(schema_get)
        assert "_MoneyM" not in schema_get["components"]["schemas"]
        assert "_MoneyM-Output" not in schema_get["components"]["schemas"]

        app_mixed = FastAPI()

        @app_mixed.post("/money")
        def post_money(money: _MoneyM) -> dict[str, str]:
            return {"amount": str(money.amount)}

        app_mixed.get("/ser", response_model=model_cls)(lambda: None)
        schema_mixed = app_mixed.openapi()
        assert_valid_openapi_31(schema_mixed)
        names = set(schema_mixed["components"]["schemas"])
        assert "_MoneyM" in names
        assert "_MoneyM-Input" not in names
        assert "_MoneyM-Output" not in names

    # PlainSerializer without return_type falls through -> keeps _MoneyM
    app_no_ret = FastAPI()

    @app_no_ret.get("/no-ret")
    def read_no_ret() -> PlainSerNoRetM:
        m = _MoneyM(amount=Decimal("5.00"))
        return PlainSerNoRetM(m1=m, m2=m)

    schema_no_ret = app_no_ret.openapi()
    assert_valid_openapi_31(schema_no_ret)
    assert set(schema_no_ret["components"]["schemas"]) == {"PlainSerNoRetM", "_MoneyM"}
    assert (
        schema_no_ret["components"]["schemas"]["_MoneyM"]["properties"]["amount"][
            "type"
        ]
        == "string"
    )


def test_f7_outer_nested_defs_membership_check_not_length() -> None:
    class ExclM(BaseModel):
        secret: Decimal

    class VisM(BaseModel):
        label: str

    class InnerLeaf(BaseModel):
        code: int

    class InnerHolder(BaseModel):
        a: InnerLeaf
        b: InnerLeaf

    class OuterNestedDefs(BaseModel):
        e1: ExclM = Field(exclude=True)
        e2: ExclM = Field(exclude=True)
        v1: VisM
        v2: VisM
        holder: InnerHolder

    app = FastAPI()

    @app.get("/nested")
    def read_nested() -> OuterNestedDefs:
        e = ExclM(secret=Decimal("9.99"))
        v = VisM(label="ok")
        leaf = InnerLeaf(code=7)
        return OuterNestedDefs(
            e1=e, e2=e, v1=v, v2=v, holder=InnerHolder(a=leaf, b=leaf)
        )

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert set(schema["components"]["schemas"]) == {
        "OuterNestedDefs",
        "VisM",
        "InnerHolder",
        "InnerLeaf",
    }

    # Direct nested DefinitionsSchema test where len(reachable) == len(outer_defs) == 2
    # yet outer's ExclRef is NOT in reachable ({VisRef, InnerRef}):
    excl_def = core_schema.model_fields_schema(
        fields={"secret": core_schema.model_field(core_schema.decimal_schema())},
        model_name="ExclModel",
        ref="test.ExclModel:1",
    )
    vis_def = core_schema.model_fields_schema(
        fields={"label": core_schema.model_field(core_schema.str_schema())},
        model_name="VisModel",
        ref="test.VisModel:2",
    )
    inner_def = core_schema.model_fields_schema(
        fields={"code": core_schema.model_field(core_schema.int_schema())},
        model_name="InnerModel",
        ref="test.InnerModel:3",
    )
    inner_defs_schema = core_schema.definitions_schema(
        schema=core_schema.model_fields_schema(
            fields={
                "i1": core_schema.model_field(
                    core_schema.definition_reference_schema("test.InnerModel:3")
                ),
                "i2": core_schema.model_field(
                    core_schema.definition_reference_schema("test.InnerModel:3")
                ),
                "v": core_schema.model_field(
                    core_schema.definition_reference_schema("test.VisModel:2")
                ),
            },
            model_name="InnerWrap",
        ),
        definitions=[inner_def],
    )
    outer_defs_list: list[core_schema.CoreSchema] = [excl_def, vis_def]
    outer_schema = core_schema.definitions_schema(
        schema=core_schema.model_fields_schema(
            fields={
                "e1": core_schema.model_field(
                    core_schema.definition_reference_schema("test.ExclModel:1"),
                    serialization_exclude=True,
                ),
                "e2": core_schema.model_field(
                    core_schema.definition_reference_schema("test.ExclModel:1"),
                    serialization_exclude=True,
                ),
                "nested": core_schema.model_field(inner_defs_schema),
            },
            model_name="OuterRoot",
        ),
        definitions=outer_defs_list,
    )
    sg = GenerateJsonSchema(ref_template=REF_TEMPLATE)
    _, generated_defs = sg.generate_definitions(
        inputs=[("root", "serialization", outer_schema)]
    )
    assert "ExclModel" not in generated_defs
    assert "VisModel" in generated_defs
    assert "InnerModel" in generated_defs
    assert outer_schema["definitions"] is outer_defs_list
    assert len(outer_schema["definitions"]) == 2

    # Serializer to-string/format, chain (steps[-1]), lax-or-strict, and json-or-python
    # in both definitions_schema() pruning and _core_schema_has_computed_fields()
    comp_def = core_schema.model_fields_schema(
        fields={"n": core_schema.model_field(core_schema.int_schema())},
        computed_fields=[
            core_schema.computed_field("doubled", core_schema.int_schema())
        ],
        model_name="CompDef",
        ref="test.CompDef:10",
    )
    plain_def = core_schema.model_fields_schema(
        fields={"x": core_schema.model_field(core_schema.str_schema())},
        model_name="PlainDef",
        ref="test.PlainDef:11",
    )
    to_str_ref = core_schema.definition_reference_schema(
        "test.CompDef:10", serialization=core_schema.to_string_ser_schema()
    )
    chain_schema = core_schema.chain_schema(
        steps=[
            core_schema.definition_reference_schema("test.CompDef:10"),
            core_schema.definition_reference_schema("test.PlainDef:11"),
        ]
    )
    lax_strict_schema = core_schema.lax_or_strict_schema(
        lax_schema=core_schema.definition_reference_schema("test.PlainDef:11"),
        strict_schema=core_schema.definition_reference_schema("test.CompDef:10"),
        strict=False,
    )
    json_py_schema = core_schema.json_or_python_schema(
        json_schema=core_schema.definition_reference_schema("test.PlainDef:11"),
        python_schema=core_schema.definition_reference_schema("test.CompDef:10"),
    )
    combined_defs_schema = core_schema.definitions_schema(
        schema=core_schema.model_fields_schema(
            fields={
                "s": core_schema.model_field(to_str_ref),
                "c": core_schema.model_field(chain_schema),
                "ls": core_schema.model_field(lax_strict_schema),
                "jp": core_schema.model_field(json_py_schema),
            },
            model_name="CombinatorHost",
        ),
        definitions=[comp_def, plain_def],
    )
    assert _core_schema_has_computed_fields(combined_defs_schema, seen=set()) is False
    sg_comb = GenerateJsonSchema(ref_template=REF_TEMPLATE)
    _, comb_defs = sg_comb.generate_definitions(
        inputs=[("comb", "serialization", combined_defs_schema)]
    )
    assert "CompDef" not in comb_defs
    assert "PlainDef" in comb_defs

    # Flipping chain/lax-or-strict to select CompDef MUST detect computed fields & retain CompDef
    strict_comp_schema = core_schema.definitions_schema(
        schema=core_schema.lax_or_strict_schema(
            lax_schema=core_schema.definition_reference_schema("test.PlainDef:11"),
            strict_schema=core_schema.definition_reference_schema("test.CompDef:10"),
            strict=True,
        ),
        definitions=[comp_def, plain_def],
    )
    assert _core_schema_has_computed_fields(strict_comp_schema, seen=set()) is True
    sg_strict = GenerateJsonSchema(ref_template=REF_TEMPLATE)
    _, strict_defs = sg_strict.generate_definitions(
        inputs=[("strict", "serialization", strict_comp_schema)]
    )
    assert "CompDef" in strict_defs
    assert "PlainDef" not in strict_defs


def test_f7_inner_val2_json_schema_mode_override_validation_no_orphan_output() -> None:
    class InnerVal2(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        m1: _MoneyM = Field(exclude=True)
        m2: _MoneyM = Field(exclude=True)

    class OuterVal2(BaseModel):
        inner: InnerVal2

    app = FastAPI()

    @app.post("/money")
    def post_money(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    @app.get("/outer")
    def read_outer() -> OuterVal2:
        m = _MoneyM(amount=Decimal("1.00"))
        return OuterVal2(inner=InnerVal2(m1=m, m2=m))

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]
    assert "_MoneyM" in schemas
    assert "_MoneyM-Input" not in schemas
    assert "_MoneyM-Output" not in schemas
    assert schemas["InnerVal2"]["properties"]["m1"] == {
        "$ref": "#/components/schemas/_MoneyM"
    }
    assert schemas["InnerVal2"]["properties"]["m2"] == {
        "$ref": "#/components/schemas/_MoneyM"
    }

    # ConfigWrapperStack semantics:
    # 1) Normal inner BaseModel pushes {} -> resets mode back to serialization!
    class OtherM(BaseModel):
        price: Decimal

    class NormalReset(BaseModel):
        o1: OtherM
        o2: OtherM

    class ValWrappingNormal(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        sub: NormalReset

    class OuterReset(BaseModel):
        wrap: ValWrappingNormal

    app_reset = FastAPI()
    app_reset.get("/reset", response_model=OuterReset)(lambda: None)
    schema_reset = app_reset.openapi()
    assert_valid_openapi_31(schema_reset)
    assert (
        schema_reset["components"]["schemas"]["OtherM"]["properties"]["price"]["type"]
        == "string"
    )

    # 2) Unconfigured stdlib dataclass / TypedDict pushes None -> inherits validation override!
    @dataclasses.dataclass
    class UncfgDC:
        m1: _MoneyM = Field(exclude=True)
        m2: _MoneyM = Field(exclude=True)

    class ValWrappingUncfgDC(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        dc: UncfgDC

    class OuterInherit(BaseModel):
        wrap: ValWrappingUncfgDC

    app_inherit = FastAPI()

    @app_inherit.post("/money")
    def post_money_inherit(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    app_inherit.get("/inherit", response_model=OuterInherit)(lambda: None)
    schema_inherit = app_inherit.openapi()
    assert_valid_openapi_31(schema_inherit)
    assert "_MoneyM" in schema_inherit["components"]["schemas"]
    assert "_MoneyM-Output" not in schema_inherit["components"]["schemas"]

    # 3) TypedDict with json_schema_mode_override="validation":
    #    pre-push field_is_present drops excluded fields, post-push emits visible in validation mode
    @with_config(ConfigDict(json_schema_mode_override="validation"))
    class BaseValTD(TypedDict):
        m1: Annotated[_MoneyM, Field(exclude=True)]
        m2: Annotated[_MoneyM, Field(exclude=True)]
        vis: _MoneyM

    class ChildValTD(BaseValTD):
        extra_label: str

    app_td = FastAPI()

    @app_td.post("/money")
    def post_money_td(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    app_td.get("/td", response_model=ChildValTD)(lambda: None)
    schema_td = app_td.openapi()
    assert_valid_openapi_31(schema_td)
    td_schemas = schema_td["components"]["schemas"]
    assert "_MoneyM" in td_schemas
    assert "_MoneyM-Output" not in td_schemas
    assert set(td_schemas["ChildValTD"]["properties"]) == {"vis", "extra_label"}


# ---------------------------------------------------------------------------
# Group 3: F8 (separate_input_output_schemas=False)
# ---------------------------------------------------------------------------


def test_f8_pure_get_computed_field_with_nested_money_no_orphan_input() -> None:
    class Invoice(BaseModel):
        money: _MoneyM

        @computed_field
        def label(self) -> str:
            return f"USD {self.money.amount}"

    app = FastAPI(separate_input_output_schemas=False)

    @app.get("/invoice")
    def read_invoice() -> Invoice:
        return Invoice(money=_MoneyM(amount=Decimal("12.34")))

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]
    assert set(schemas) == {"Invoice", "_MoneyM"}
    assert schemas["_MoneyM"]["properties"]["amount"]["type"] == "string"
    assert schemas["Invoice"]["properties"]["label"]["readOnly"] is True

    resp = TestClient(app).get("/invoice")
    assert resp.status_code == 200
    assert resp.json() == {"money": {"amount": "12.34"}, "label": "USD 12.34"}


def test_f8_legitimate_post_money_plus_get_invoice_split_preserved() -> None:
    class Invoice(BaseModel):
        money: _MoneyM

        @computed_field
        def label(self) -> str:
            return f"USD {self.money.amount}"

    app = FastAPI(separate_input_output_schemas=False)

    @app.post("/money")
    def post_money(money: _MoneyM) -> dict[str, str]:
        return {"amount": str(money.amount)}

    @app.get("/invoice")
    def read_invoice() -> Invoice:
        return Invoice(money=_MoneyM(amount=Decimal("12.34")))

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]
    assert "_MoneyM-Input" in schemas
    assert "_MoneyM-Output" in schemas
    assert "anyOf" in schemas["_MoneyM-Input"]["properties"]["amount"]
    assert schemas["_MoneyM-Output"]["properties"]["amount"]["type"] == "string"
    assert schemas["Invoice"]["properties"]["money"] == {
        "$ref": "#/components/schemas/_MoneyM-Output"
    }
    assert schemas["Invoice"]["properties"]["label"]["readOnly"] is True


def test_f8_containerized_and_dataclass_typed_dict_computed_fields() -> None:
    class Invoice(BaseModel):
        money: _MoneyM

        @computed_field
        def label(self) -> str:
            return f"USD {self.money.amount}"

    # list[Invoice] and dict[str, Invoice]
    for container_type in (list[Invoice], dict[str, Invoice]):
        app_c = FastAPI(separate_input_output_schemas=False)
        app_c.get("/invoices", response_model=container_type)(lambda: None)
        schema_c = app_c.openapi()
        assert_valid_openapi_31(schema_c)
        schemas_c = schema_c["components"]["schemas"]
        assert set(schemas_c) == {"Invoice", "_MoneyM"}
        assert schemas_c["_MoneyM"]["properties"]["amount"]["type"] == "string"

    # pydantic.dataclasses.dataclass with @computed_field + nested _MoneyM
    @pydantic.dataclasses.dataclass
    class DCInvoice:
        money: _MoneyM

        @computed_field
        def label(self) -> str:
            return f"DC {self.money.amount}"

    app_dc = FastAPI(separate_input_output_schemas=False)
    app_dc.get("/dc-invoice", response_model=DCInvoice)(lambda: None)
    schema_dc = app_dc.openapi()
    assert_valid_openapi_31(schema_dc)
    schemas_dc = schema_dc["components"]["schemas"]
    assert set(schemas_dc) == {"DCInvoice", "_MoneyM"}
    assert schemas_dc["_MoneyM"]["properties"]["amount"]["type"] == "string"
    assert schemas_dc["DCInvoice"]["properties"]["label"]["readOnly"] is True

    # TypedDict containing dataclass with @computed_field + nested _MoneyM
    class TDEnvelope(TypedDict):
        invoice: DCInvoice

    app_td = FastAPI(separate_input_output_schemas=False)
    app_td.get("/td-invoice", response_model=TDEnvelope)(lambda: None)
    schema_td = app_td.openapi()
    assert_valid_openapi_31(schema_td)
    schemas_td = schema_td["components"]["schemas"]
    assert set(schemas_td) == {"TDEnvelope", "DCInvoice", "_MoneyM"}
    assert schemas_td["_MoneyM"]["properties"]["amount"]["type"] == "string"


# ---------------------------------------------------------------------------
# Group 4: Q2 Excluded @computed_field (separate_input_output_schemas=False & True)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("separate", [False, True])
def test_q2_excluded_computed_field_unified_when_not_separate(separate: bool) -> None:
    class RespB(BaseModel):
        hidden: _CompM = Field(exclude=True)
        ok: int

    class RespF(BaseModel):
        h1: _CompM = Field(exclude=True)
        h2: _CompM = Field(exclude=True)
        ok: int

    @pydantic.dataclasses.dataclass
    class DCExcl:
        ok: int
        hidden: _CompM = Field(exclude=True)

    @dataclasses.dataclass
    class StdDCExcl:
        hidden: Annotated[_CompM, Field(exclude=True)]
        ok: int

    class TDQualifiersExcl(TypedDict):
        a: NotRequired[Annotated[_CompM, Field(exclude=True)]]
        b: Required[Annotated[_CompM, Field(exclude=True)]]
        c: ReadOnly[Annotated[_CompM, Field(exclude=True)]]
        ok: int

    class DeferredExcl(BaseModel):
        model_config = ConfigDict(defer_build=True)
        hidden: _CompM = Field(exclude=True)
        ok: int

    def _extract_n(v: Any) -> Any:
        return v.n if isinstance(v, _CompM) else v

    class BeforeValInputTypeM(BaseModel):
        val: Annotated[
            int,
            BeforeValidator(_extract_n, json_schema_input_type=_CompM),
        ]

    cases: list[tuple[str, Any]] = [
        ("RespB", RespB),
        ("RespF", RespF),
        ("DCExcl", DCExcl),
        ("StdDCExcl", StdDCExcl),
        ("TDQualifiersExcl", TDQualifiersExcl),
        ("_GenericBM[_CompM]", _GenericBM[_CompM]),
        ("_GenericTD[_CompM]", _GenericTD[_CompM]),
        ("_GenericPDC[_CompM]", _GenericPDC[_CompM]),
        ("_GenericStdDC[_CompM]", _GenericStdDC[_CompM]),
        ("DeferredExcl", DeferredExcl),
        ("BeforeValInputTypeM", BeforeValInputTypeM),
    ]

    for label, model_type in cases:
        app_io = FastAPI(separate_input_output_schemas=separate)

        def _make_endpoint(tp: Any) -> Any:
            def endpoint(payload: Any) -> Any:
                return payload

            endpoint.__annotations__ = {"payload": tp, "return": tp}
            return endpoint

        with warnings.catch_warnings():
            if label == "TDQualifiersExcl":
                warnings.filterwarnings(
                    "ignore",
                    message=".*ReadOnly.*",
                    category=UserWarning,
                )
            app_io.post("/io", response_model=model_type)(_make_endpoint(model_type))
            app_io.get("/get", response_model=model_type)(lambda: None)
        schema = app_io.openapi()
        assert_valid_openapi_31(schema)
        schemas = schema["components"]["schemas"]
        if not separate:
            # Must stay unified: NO -Input / -Output split at all!
            split_names = [
                name
                for name in schemas
                if name.endswith("-Input") or name.endswith("-Output")
            ]
            assert split_names == [], (
                f"{label} unexpectedly split schemas under separate=False: {split_names}"
            )
            if "_CompM" in schemas:
                assert "doubled" not in schemas["_CompM"]["properties"], (
                    f"{label} leaked serialization-mode _CompM under separate=False"
                )
        else:
            # Under separate=True, excluded _CompM must NOT leak into Output schemas
            if label != "BeforeValInputTypeM":
                assert "_CompM-Output" not in schemas, (
                    f"{label} leaked _CompM-Output under separate=True"
                )


def test_q2_visible_and_non_excluded_computed_field_preserves_serialization_mode() -> (
    None
):
    # 1) RespE: visible + excluded _CompM -> preserves serialization mode
    class RespE(BaseModel):
        vis: _CompM
        hidden: _CompM = Field(exclude=True)

    app_e = FastAPI(separate_input_output_schemas=False)
    app_e.get("/e", response_model=RespE)(lambda: None)
    schema_e = app_e.openapi()
    assert_valid_openapi_31(schema_e)
    assert (
        schema_e["components"]["schemas"]["_CompM"]["properties"]["doubled"]["readOnly"]
        is True
    )

    # 2) Field(exclude_if=...) on Pydantic >= 2.12 -> preserves serialization mode
    if PYDANTIC_VERSION_MINOR_TUPLE >= (2, 12):

        class RespExcludeIf(BaseModel):
            maybe: _CompM = Field(exclude_if=lambda v: v.n == 0)

        app_eif = FastAPI(separate_input_output_schemas=False)
        app_eif.get("/eif", response_model=RespExcludeIf)(lambda: None)
        schema_eif = app_eif.openapi()
        assert_valid_openapi_31(schema_eif)
        assert (
            schema_eif["components"]["schemas"]["_CompM"]["properties"]["doubled"][
                "readOnly"
            ]
            is True
        )

    # 3) TD_ReInc: exclude=False overriding exclude=True
    class TDReInc(TypedDict):
        a: Annotated[_CompM, Field(exclude=True), Field(exclude=False)]
        b: Annotated[
            NotRequired[Annotated[_CompM, Field(exclude=True)]],
            Field(exclude=False),
        ]

    app_td = FastAPI(separate_input_output_schemas=False)
    app_td.get("/td-reinc", response_model=TDReInc)(lambda: None)
    schema_td = app_td.openapi()
    assert_valid_openapi_31(schema_td)
    assert (
        schema_td["components"]["schemas"]["_CompM"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 4) DC_DefaultOverride: dc_field.default.exclude=False overriding annotation exclude=True
    @dataclasses.dataclass
    class StdDCDefaultOverride:
        a: Annotated[_CompM, Field(exclude=True)] = Field(exclude=False)

    @pydantic.dataclasses.dataclass
    class PydDCDefaultOverride:
        a: Annotated[_CompM, Field(exclude=True)] = Field(exclude=False)

    for dc_cls in (StdDCDefaultOverride, PydDCDefaultOverride):
        app_dc = FastAPI(separate_input_output_schemas=False)
        app_dc.get("/dc-override", response_model=dc_cls)(lambda: None)
        schema_dc = app_dc.openapi()
        assert_valid_openapi_31(schema_dc)
        assert (
            schema_dc["components"]["schemas"]["_CompM"]["properties"]["doubled"][
                "readOnly"
            ]
            is True
        )

    # 5) RootModel[_CompM] with root = Field(exclude=True)
    class RootExcl(RootModel[_CompM]):
        root: _CompM = Field(exclude=True)

    app_root = FastAPI(separate_input_output_schemas=False)
    app_root.get("/root", response_model=RootExcl)(lambda: None)
    schema_root = app_root.openapi()
    assert_valid_openapi_31(schema_root)
    assert (
        schema_root["components"]["schemas"]["_CompM"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 6) Top-level Annotated[_CompM, Field(exclude=True)]
    app_top = FastAPI(separate_input_output_schemas=False)
    app_top.get("/top", response_model=Annotated[_CompM, Field(exclude=True)])(
        lambda: None
    )
    schema_top = app_top.openapi()
    assert_valid_openapi_31(schema_top)
    assert (
        schema_top["components"]["schemas"]["_CompM"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 7) DeferredComp (defer_build=True)
    class DeferredComp(BaseModel):
        model_config = ConfigDict(defer_build=True)
        vis: _CompM

    app_def = FastAPI(separate_input_output_schemas=False)
    app_def.get("/def-comp", response_model=DeferredComp)(lambda: None)
    schema_def = app_def.openapi()
    assert_valid_openapi_31(schema_def)
    assert (
        schema_def["components"]["schemas"]["_CompM"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 8) Late model_rebuild()
    class LateWrap(BaseModel):
        item: "LateTarget"

    app_late = FastAPI(separate_input_output_schemas=False)
    app_late.get("/late", response_model=LateWrap)(lambda: None)

    class LateTarget(BaseModel):
        n: int

        @computed_field
        def doubled(self) -> int:
            return self.n * 2

    LateWrap.model_rebuild(_types_namespace={"LateTarget": LateTarget})
    schema_late = app_late.openapi()
    assert_valid_openapi_31(schema_late)
    assert (
        schema_late["components"]["schemas"]["LateTarget"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 9) Json[_CompM]
    app_json = FastAPI(separate_input_output_schemas=False)
    app_json.get("/json-comp", response_model=Json[_CompM])(lambda: None)
    schema_json = app_json.openapi()
    assert_valid_openapi_31(schema_json)
    assert (
        schema_json["components"]["schemas"]["_CompM"]["properties"]["doubled"][
            "readOnly"
        ]
        is True
    )

    # 10) Direct fallback unit checks for _annotation_has_computed_fields()
    class TDExclKeepDesc(TypedDict):
        hidden: Annotated[_CompM, Field(exclude=True), Field(description="kept")]
        ok: int

    class TDReIncFallback(TypedDict):
        reinc: Annotated[
            NotRequired[Annotated[_CompM, Field(exclude=True)]],
            Field(exclude=False),
        ]

    @dataclasses.dataclass
    class StdDCExclFallback:
        hidden: Annotated[_CompM, Field(exclude=False)] = Field(exclude=True)

    @dataclasses.dataclass
    class StdDCReIncFallback:
        reinc: Annotated[_CompM, Field(exclude=True)] = Field(exclude=False)

    assert _annotation_has_computed_fields(TDExclKeepDesc, known_types=set()) is False
    assert _annotation_has_computed_fields(TDReIncFallback, known_types=set()) is True
    assert (
        _annotation_has_computed_fields(StdDCExclFallback, known_types=set()) is False
    )
    assert (
        _annotation_has_computed_fields(StdDCReIncFallback, known_types=set()) is True
    )
    assert _annotation_has_computed_fields(RootExcl, known_types=set()) is True


# ---------------------------------------------------------------------------
# Group 5: Non-Regression Locks
# ---------------------------------------------------------------------------


def test_non_regression_alias_choices_ref_root_enum_discriminator_with_json_schema() -> (
    None
):
    app = FastAPI()

    class Named(BaseModel):
        name: str = Field(validation_alias=AliasChoices("full_name", "nickname"))

    class Company(BaseModel):
        company_name: str

    @app.post("/form-union")
    def submit_form(
        token: Annotated[str, Form()],
        contact: Annotated[Named | Company | None, Form()] = None,
    ) -> Any:
        return contact

    class Color(StrEnum):
        RED = "red"
        BLUE = "blue"

    class NodeRef(BaseModel):
        color: Color
        child: "NodeRef | None" = None

    NodeRef.model_rebuild()

    class NodeListRoot(RootModel[list[NodeRef]]):
        pass

    class Cat(BaseModel):
        pet_type: Literal["cat"]
        meows: int

    class Dog(BaseModel):
        pet_type: Literal["dog"]
        barks: float

    class PetBundle(BaseModel):
        pet: Annotated[Cat | Dog, Field(discriminator="pet_type")]
        custom: Annotated[str, WithJsonSchema({"type": "string", "format": "custom"})]

    @app.get("/nodes")
    def read_nodes() -> NodeListRoot:
        return NodeListRoot([NodeRef(color=Color.RED)])

    @app.post("/pets")
    def create_pet(bundle: PetBundle) -> PetBundle:
        return bundle

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]

    assert schemas["Named"]["required"] == ["full_name"]
    assert "Company" in schemas
    assert "NodeRef" in schemas
    assert "NodeListRoot" in schemas
    assert schemas["Color"]["enum"] == ["red", "blue"]
    assert "Cat" in schemas
    assert "Dog" in schemas
    assert schemas["PetBundle"]["properties"]["pet"]["discriminator"] == {
        "propertyName": "pet_type",
        "mapping": {
            "cat": "#/components/schemas/Cat",
            "dog": "#/components/schemas/Dog",
        },
    }
    assert schemas["PetBundle"]["properties"]["custom"] == {
        "type": "string",
        "format": "custom",
        "title": "Custom",
    }

    client = TestClient(app)
    r_form = client.post("/form-union", data={"token": "t", "nickname": "Rick"})
    assert r_form.status_code == 200
    assert r_form.json() == {"name": "Rick"}


def test_non_regression_build_counts_1_1_and_native_computed_fields_invariant() -> None:
    schema_builds = 0

    def count_schema_builds(source_type: Any, handler: Any) -> Any:
        nonlocal schema_builds
        schema_builds += 1
        return handler(source_type)

    class Item(BaseModel):
        value: Annotated[int, GetPydanticSchema(count_schema_builds)]
        child: "Item | None" = None

    class Envelope(BaseModel):
        first: Item
        second: Item

    def read_item() -> Envelope:
        return Envelope(first=Item(value=1), second=Item(value=2))

    build_counts: list[int] = []
    schemas: list[dict[str, Any]] = []
    for route_count in (1, 10):
        app = FastAPI(separate_input_output_schemas=False)
        for index in range(route_count):
            app.get(f"/items/{index}")(read_item)
        schema_builds = 0
        schemas.append(app.openapi()["components"]["schemas"])
        build_counts.append(schema_builds)

    assert build_counts == [1, 1]
    assert build_counts[0] > 0
    assert build_counts[0] == build_counts[1]
    assert schemas[0] == schemas[1]
    assert set(schemas[0]) == {"Item", "Envelope"}


def test_non_regression_500_route_openapi_exact_sha256() -> None:
    registry = build_domain_model_registry(20)
    app = build_large_app(500, registry)
    sha, byte_len = _canonical_openapi_sha256(app.openapi())
    assert sha == "f24a5aca4195a282e7d7f4ea9c6582d8463d93a81a1adac5d04292e8aa4415b3"
    assert byte_len == 583739


def test_mode_override_chains_typeddict_diamond_and_suppressed_computed_field() -> None:
    """Locks 3 adversarial edge cases:
    1) Outer -> InnerVal(validation) -> 2x InnerSer(serialization) -> 2x MoneyM must NOT drop MoneyM-Output.
    2) Diamond TypedDict inheritance of __pydantic_config__ uses C3 MRO (not naive DFS), preventing dangling $ref.
    3) Model with json_schema_mode_override='validation' + @computed_field under separate=False does not split Outer."""

    # 1. Cross-mode override chain: validation -> hoisted serialization -> hoisted MoneyM
    class InnerSer(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        m1: _MoneyM
        m2: _MoneyM

    class InnerVal(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        s1: InnerSer
        s2: InnerSer

    class OuterChain(BaseModel):
        inner: InnerVal

    app_chain = FastAPI()

    @app_chain.post("/inner-ser")
    def post_inner_ser(s: InnerSer) -> dict[str, str]:
        return {"ok": str(s.m1.amount)}

    @app_chain.get("/outer-chain")
    def get_outer_chain() -> OuterChain:
        raise AssertionError("not called")

    schema_chain = app_chain.openapi()
    assert_valid_openapi_31(schema_chain)
    schemas_chain = schema_chain["components"]["schemas"]
    # F-OAI-2 eliminated the unreferenced orphan `_MoneyM-Input` on POST /inner-ser,
    # so `_MoneyM` is emitted once with its exact serialization schema (`amount: string`).
    assert "_MoneyM" in schemas_chain
    assert "_MoneyM-Input" not in schemas_chain
    assert "_MoneyM-Output" not in schemas_chain
    assert schemas_chain["_MoneyM"]["properties"]["amount"]["type"] == "string"
    assert (
        schemas_chain["InnerSer"]["properties"]["m1"]["$ref"]
        == "#/components/schemas/_MoneyM"
    )

    # When `_MoneyM` is ALSO legitimately accepted as validation input, both -Input and -Output exist.
    app_chain_split = FastAPI()

    @app_chain_split.post("/money-in")
    def post_money_in(m: _MoneyM) -> dict[str, str]:
        return {"ok": str(m.amount)}

    @app_chain_split.get("/outer-chain")
    def get_outer_chain_split() -> OuterChain:
        raise AssertionError("not called")

    schema_chain_split = app_chain_split.openapi()
    assert_valid_openapi_31(schema_chain_split)
    assert "_MoneyM-Input" in schema_chain_split["components"]["schemas"]
    assert "_MoneyM-Output" in schema_chain_split["components"]["schemas"]

    # 2. TypedDict diamond C3 MRO for __pydantic_config__
    @with_config(ConfigDict(json_schema_mode_override="validation"))
    class TDA(TypedDict):
        a: int

    class TDB(TDA):
        b: int

    @with_config(ConfigDict(json_schema_mode_override="serialization"))
    class TDC(TDA):
        c: int

    class TDDiamond(TDB, TDC):
        m1: _MoneyM
        m2: _MoneyM

    app_td = FastAPI()

    @app_td.get("/td-diamond")
    def get_td_diamond() -> TDDiamond:
        raise AssertionError("not called")

    schema_td = app_td.openapi()
    assert_valid_openapi_31(schema_td)
    assert "_MoneyM" in schema_td["components"]["schemas"]

    # 3. json_schema_mode_override="validation" suppresses @computed_field -> no split under separate=False
    class ValOverrideWithCompAndMoney(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        n: int
        m: _MoneyM

        @computed_field
        def doubled(self) -> int:
            return self.n * 2

    class OuterHoldingValOverride(BaseModel):
        v: ValOverrideWithCompAndMoney
        m: _MoneyM

    app_val = FastAPI(separate_input_output_schemas=False)

    @app_val.post("/outer-val")
    def post_outer_val(payload: OuterHoldingValOverride) -> OuterHoldingValOverride:
        return payload

    schema_val = app_val.openapi()
    assert_valid_openapi_31(schema_val)
    val_schemas = schema_val["components"]["schemas"]
    assert "OuterHoldingValOverride" in val_schemas
    assert "OuterHoldingValOverride-Input" not in val_schemas
    assert "OuterHoldingValOverride-Output" not in val_schemas
    assert "_MoneyM" in val_schemas
    assert "_MoneyM-Input" not in val_schemas
    assert "_MoneyM-Output" not in val_schemas


def test_pure_get_validation_mode_override_hoisted_defs_no_dangling_ref() -> None:
    """Locks pure-GET routes (with NO separate POST route) containing models or
    TypedDicts with json_schema_mode_override='validation' that reference hoisted
    definitions, including cross-mode chains, nested normal models, and
    parameterized generic TypedDict diamonds (Repros A, B, C, DiamondGenericTD)."""

    # Repro A: pure GET OuterValVisible -> InnerValVisible(validation) -> 2x _MoneyM
    class InnerValVisible(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        m1: _MoneyM
        m2: _MoneyM

    class OuterValVisible(BaseModel):
        inner: InnerValVisible

    app_a = FastAPI()

    @app_a.get("/outer", response_model=OuterValVisible)
    def get_outer_a() -> OuterValVisible:
        raise AssertionError("not called")

    schema_a = app_a.openapi()
    assert_valid_openapi_31(schema_a)
    schemas_a = schema_a["components"]["schemas"]
    assert set(schemas_a) == {"OuterValVisible", "InnerValVisible", "_MoneyM"}
    assert schemas_a["_MoneyM"]["properties"]["amount"]["anyOf"] == [
        {"type": "number"},
        {"type": "string"},
    ]

    # Repro B: pure GET OuterChain -> InnerVal(validation) -> 2x InnerSer(serialization) -> 2x _MoneyM
    class InnerSerOnly(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="serialization")
        m1: _MoneyM
        m2: _MoneyM

    class InnerValOnly(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        s1: InnerSerOnly
        s2: InnerSerOnly

    class OuterChainOnly(BaseModel):
        inner: InnerValOnly

    app_b = FastAPI()

    @app_b.get("/outer-chain", response_model=OuterChainOnly)
    def get_outer_b() -> OuterChainOnly:
        raise AssertionError("not called")

    schema_b = app_b.openapi()
    assert_valid_openapi_31(schema_b)
    schemas_b = schema_b["components"]["schemas"]
    assert set(schemas_b) == {
        "OuterChainOnly",
        "InnerValOnly",
        "InnerSerOnly",
        "_MoneyM",
    }
    assert schemas_b["_MoneyM"]["properties"]["amount"]["type"] == "string"

    # Repro C: pure GET @with_config(validation) TypedDict with 2x _MoneyM
    @with_config(ConfigDict(json_schema_mode_override="validation"))
    class ValTD(TypedDict):
        m1: _MoneyM
        m2: _MoneyM

    app_c = FastAPI()

    @app_c.get("/val-td", response_model=ValTD)
    def get_val_td() -> ValTD:
        raise AssertionError("not called")

    schema_c = app_c.openapi()
    assert_valid_openapi_31(schema_c)
    schemas_c = schema_c["components"]["schemas"]
    assert set(schemas_c) == {"ValTD", "_MoneyM"}
    assert schemas_c["_MoneyM"]["properties"]["amount"]["anyOf"] == [
        {"type": "number"},
        {"type": "string"},
    ]

    # Repro D: pure GET InnerVal(validation) -> 2x NormalMid({}) -> 2x _MoneyM
    class NormalMid(BaseModel):
        m1: _MoneyM
        m2: _MoneyM

    class InnerValToNormal(BaseModel):
        model_config = ConfigDict(json_schema_mode_override="validation")
        n1: NormalMid
        n2: NormalMid

    class OuterValToNormal(BaseModel):
        inner: InnerValToNormal

    app_d = FastAPI()

    @app_d.get("/outer-normal", response_model=OuterValToNormal)
    def get_outer_d() -> OuterValToNormal:
        raise AssertionError("not called")

    schema_d = app_d.openapi()
    assert_valid_openapi_31(schema_d)
    schemas_d = schema_d["components"]["schemas"]
    assert set(schemas_d) == {
        "OuterValToNormal",
        "InnerValToNormal",
        "NormalMid",
        "_MoneyM",
    }

    # Repro E: DiamondGenericTD matching Pydantic's exact _get_typed_dict_config()
    @with_config(ConfigDict(json_schema_mode_override="validation"))
    class BaseValTD(TypedDict):
        a: int

    class MidValTD(BaseValTD):
        b: int

    @with_config(ConfigDict(json_schema_mode_override="serialization"))
    class GenericSerTD(BaseValTD, Generic[T]):
        x: T

    class DiamondGenericTD(MidValTD, GenericSerTD[int]):
        m1: _MoneyM
        m2: _MoneyM

    app_e = FastAPI()

    @app_e.get("/td-generic-diamond", response_model=DiamondGenericTD)
    def get_td_generic_diamond() -> DiamondGenericTD:
        raise AssertionError("not called")

    schema_e = app_e.openapi()
    assert_valid_openapi_31(schema_e)
    schemas_e = schema_e["components"]["schemas"]
    assert set(schemas_e) == {"DiamondGenericTD", "_MoneyM"}
    assert schemas_e["_MoneyM"]["properties"]["amount"]["anyOf"] == [
        {"type": "number"},
        {"type": "string"},
    ]

    # Direct GenerateJsonSchema().generate() outside generate_definitions()
    class DirectExclHoisted(BaseModel):
        visible: int
        s1: _MoneyM = Field(exclude=True)
        s2: _MoneyM = Field(exclude=True)

    direct_schema = GenerateJsonSchema(ref_template=REF_TEMPLATE).generate(
        DirectExclHoisted.__pydantic_core_schema__, mode="serialization"
    )
    assert "$defs" not in direct_schema
    assert set(direct_schema["properties"]) == {"visible"}

    # Repro F: defer_build=True wrapping InnerValVisible under separate=True -> no dangling $ref
    class DeferredOuterVal(BaseModel):
        model_config = ConfigDict(defer_build=True)
        inner: InnerValVisible

    app_f = FastAPI(separate_input_output_schemas=True)

    @app_f.get("/def-outer-val", response_model=DeferredOuterVal)
    def get_def_outer_val() -> DeferredOuterVal:
        raise AssertionError("not called")

    schema_f = app_f.openapi()
    assert_valid_openapi_31(schema_f)
    schemas_f = schema_f["components"]["schemas"]
    assert set(schemas_f) == {"DeferredOuterVal", "InnerValVisible", "_MoneyM"}
    assert schemas_f["_MoneyM"]["properties"]["amount"]["anyOf"] == [
        {"type": "number"},
        {"type": "string"},
    ]

    # Repro G: Nested DefinitionsSchema inside serialization_exclude=True or replaced serializer
    # must NOT leak unreachable val_only_defs in GenerateJsonSchema.generate_definitions()
    class OuterNestedExcl(BaseModel):
        visible: int

    excluded_nested_schema = core_schema.model_schema(
        cls=OuterNestedExcl,
        schema=core_schema.model_fields_schema(
            fields={
                "visible": core_schema.model_field(core_schema.int_schema()),
                "hidden": core_schema.model_field(
                    InnerValVisible.__pydantic_core_schema__,
                    serialization_exclude=True,
                ),
            },
            model_name="OuterNestedExcl",
        ),
        ref="test.OuterNestedExcl:1",
    )
    _, defs_excl = GenerateJsonSchema(ref_template=REF_TEMPLATE).generate_definitions(
        inputs=[("root", "serialization", excluded_nested_schema)]
    )
    assert set(defs_excl) == {"OuterNestedExcl"}

    replaced_field = core_schema.model_field(
        core_schema.with_default_schema(
            InnerValVisible.__pydantic_core_schema__,
            default=None,
            serialization=core_schema.plain_serializer_function_ser_schema(
                lambda v: str(v),
                return_schema=core_schema.str_schema(),
            ),
        )
    )
    replaced_nested_schema = core_schema.model_schema(
        cls=OuterNestedExcl,
        schema=core_schema.model_fields_schema(
            fields={
                "visible": core_schema.model_field(core_schema.int_schema()),
                "replaced": replaced_field,
            },
            model_name="OuterNestedExcl",
        ),
        ref="test.OuterNestedExcl:2",
    )
    _, defs_repl = GenerateJsonSchema(ref_template=REF_TEMPLATE).generate_definitions(
        inputs=[("root", "serialization", replaced_nested_schema)]
    )
    assert set(defs_repl) == {"OuterNestedExcl"}
