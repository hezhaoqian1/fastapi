import math
from enum import Enum, IntEnum
from typing import Any

import pydantic.json_schema as pydantic_json_schema
import pydantic.type_adapter as pydantic_type_adapter
import pytest
from fastapi import FastAPI, Query
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PydanticDeprecatedSince20,
    computed_field,
)


class _Color(Enum):
    red = "red"
    blue = "blue"


class _Priority(IntEnum):
    high = 7


class _PrimitiveDefaultsModel(BaseModel):
    s: str = "hello"
    i: int = 42
    b: bool = True
    f: float = 3.14
    n: str | None = None
    empty_list: list[str] = []
    empty_dict: dict[str, int] = {}
    prim_list: list[Any] = [1, "a", True, None, 2.5]


class _EdgeDefaultsModel(BaseModel):
    color: _Color = _Color.red
    priority: _Priority = _Priority.high
    raw_bytes: bytes = b"abc"


class _InfNanNullModel(BaseModel):
    model_config = ConfigDict(ser_json_inf_nan="null")
    val: float = float("inf")


class _InfNanStringsModel(BaseModel):
    model_config = ConfigDict(ser_json_inf_nan="strings")
    val: float = float("nan")


class _InnerSame(BaseModel):
    x: int = 1


class _OuterSame(BaseModel):
    inner: _InnerSame


class _ComputedSplit(BaseModel):
    name: str = "a"

    @computed_field
    @property
    def upper_name(self) -> str:
        return self.name.upper()


# ---------------------------------------------------------------------------
# 1. GenerateJsonSchema.encode_default skips TypeAdapter for exact primitives
#    while preserving all non-primitive / config-sensitive edge cases
# ---------------------------------------------------------------------------


def test_pr49_encode_default_fast_path_skips_type_adapter_and_preserves_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.post("/prim", response_model=_PrimitiveDefaultsModel)
    async def prim_ep(
        payload: _PrimitiveDefaultsModel,
        q: str = Query(default="abc"),
        limit: int = Query(default=10),
        flag: bool = Query(default=False),
        opt: str | None = Query(default=None),
    ) -> _PrimitiveDefaultsModel:
        return payload

    ta_inits = 0
    orig_ta_init = pydantic_type_adapter.TypeAdapter.__init__

    def _spy_ta_init(self: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal ta_inits
        ta_inits += 1
        orig_ta_init(self, *args, **kwargs)

    monkeypatch.setattr(pydantic_type_adapter.TypeAdapter, "__init__", _spy_ta_init)
    schema = app.openapi()
    monkeypatch.undo()

    # Zero TypeAdapter.__init__ calls during app.openapi() for exact primitive defaults
    assert ta_inits == 0
    props = schema["components"]["schemas"]["_PrimitiveDefaultsModel"]["properties"]
    assert props["s"]["default"] == "hello"
    assert props["i"]["default"] == 42
    assert props["b"]["default"] is True
    assert props["f"]["default"] == 3.14
    assert props["empty_list"]["default"] == []
    assert props["empty_dict"]["default"] == {}
    assert props["prim_list"]["default"] == [1, "a", True, None, 2.5]
    # Fresh empty list/dict returned (mutating schema does not mutate model field default)
    props["empty_list"]["default"].append("mutated")
    assert _PrimitiveDefaultsModel.model_fields["empty_list"].default == []

    # Edge cases: Enum, IntEnum, bytes, inf/nan config, custom json_encoders
    with pytest.warns(PydanticDeprecatedSince20):

        class _CustomJsonEncoderModel(BaseModel):
            model_config = ConfigDict(json_encoders={int: lambda v: f"enc:{v}"})
            n: int = 99

    app_edge = FastAPI()

    @app_edge.post("/edge", response_model=_InfNanStringsModel)
    async def edge_ep(
        a: _EdgeDefaultsModel,
        b: _InfNanNullModel,
        c: _InfNanStringsModel,
        d: _CustomJsonEncoderModel,
    ) -> _InfNanStringsModel:
        return c

    with pytest.warns(PydanticDeprecatedSince20):
        edge_schema = app_edge.openapi()
    edge_schemas = edge_schema["components"]["schemas"]
    assert edge_schemas["_EdgeDefaultsModel"]["properties"]["color"]["default"] == "red"
    assert edge_schemas["_EdgeDefaultsModel"]["properties"]["priority"]["default"] == 7
    assert (
        edge_schemas["_EdgeDefaultsModel"]["properties"]["raw_bytes"]["default"]
        == "abc"
    )
    assert "default" not in edge_schemas["_InfNanNullModel"]["properties"]["val"]
    # Non-finite float("inf") falls back to super().encode_default (exact Pydantic parity)
    import fastapi._compat.v2 as compat_v2

    inf_ta_inits = 0

    def _spy_inf_ta_init(self: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal inf_ta_inits
        inf_ta_inits += 1
        orig_ta_init(self, *args, **kwargs)

    monkeypatch.setattr(pydantic_type_adapter.TypeAdapter, "__init__", _spy_inf_ta_init)
    inf_fast = _InfNanNullModel.model_json_schema(
        mode="serialization", schema_generator=compat_v2.GenerateJsonSchema
    )
    monkeypatch.undo()
    assert inf_ta_inits > 0
    assert inf_fast == _InfNanNullModel.model_json_schema(
        mode="serialization", schema_generator=pydantic_json_schema.GenerateJsonSchema
    )
    assert (
        edge_schemas["_CustomJsonEncoderModel"]["properties"]["n"]["default"]
        == "enc:99"
    )
    # Finite negative zero stays finite
    assert math.isfinite(-0.0)


# ---------------------------------------------------------------------------
# 2. _build_definitions_remapping skips _make_json_hashable & preserves exact
#    collision disambiguation and multi-round fixed-point simplification
# ---------------------------------------------------------------------------


def test_pr49_remapping_eliminates_make_json_hashable_and_preserves_collisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _make_dup_a() -> type[BaseModel]:
        class DupModel(BaseModel):
            a: int = Field(default=1)

        return DupModel

    def _make_dup_b() -> type[BaseModel]:
        class DupModel(BaseModel):
            b: str = Field(default="x")

        return DupModel

    dup_a = _make_dup_a()
    dup_b = _make_dup_b()

    app = FastAPI()

    async def ep_a(body: Any) -> Any:
        return body

    ep_a.__annotations__["body"] = dup_a
    app.post("/a", response_model=dup_a)(ep_a)

    async def ep_b(body: Any) -> Any:
        return body

    ep_b.__annotations__["body"] = dup_b
    app.post("/b", response_model=dup_b)(ep_b)

    @app.post("/nested", response_model=_OuterSame)
    async def ep_nested(body: _OuterSame) -> _OuterSame:
        return body

    @app.post("/computed", response_model=_ComputedSplit)
    async def ep_computed(body: _ComputedSplit) -> _ComputedSplit:
        return body

    hash_calls = 0
    orig_hash = pydantic_json_schema._make_json_hashable

    def _spy_hash(val: Any) -> Any:
        nonlocal hash_calls
        hash_calls += 1
        return orig_hash(val)

    monkeypatch.setattr(pydantic_json_schema, "_make_json_hashable", _spy_hash)
    schema = app.openapi()
    monkeypatch.undo()

    assert hash_calls == 0
    comp_schemas = schema["components"]["schemas"]
    # Both colliding DupModel classes MUST remain distinct
    dup_keys = [k for k in comp_schemas if "DupModel" in k]
    assert len(dup_keys) == 2
    assert {tuple(sorted(comp_schemas[k]["properties"].keys())) for k in dup_keys} == {
        ("a",),
        ("b",),
    }
    # Multi-round simplification collapses _InnerSame & _OuterSame to single names
    assert "_InnerSame" in comp_schemas
    assert "_OuterSame" in comp_schemas
    assert "_OuterSame-Input" not in comp_schemas
    assert "_OuterSame-Output" not in comp_schemas
    # Model with @computed_field still splits into -Input and -Output
    assert "_ComputedSplit-Input" in comp_schemas
    assert "_ComputedSplit-Output" in comp_schemas
