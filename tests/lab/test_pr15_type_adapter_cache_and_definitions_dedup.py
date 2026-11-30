"""Semantic-lock & safety tests for PR #15: scalar/container TypeAdapter LRU cache
and get_definitions() (effective_mode, id(core_schema)) deduplication.
"""

import datetime
import json
import math
import re
import types
import typing
import warnings
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Annotated, Any, Literal, cast
from uuid import UUID

import pytest
from annotated_types import Ge, Gt, Le, Lt, MaxLen, MinLen, MultipleOf
from fastapi import Body, FastAPI, Form, Header, Query
from fastapi._compat import v2 as compat_v2
from fastapi._compat.v2 import (
    GenerateJsonSchema,
    ModelField,
    PydanticSchemaGenerationError,
    get_definitions,
    get_schema_from_model_field,
)
from fastapi.testclient import TestClient
from pydantic import (
    AllowInfNan,
    BaseModel,
    ConfigDict,
    FailFast,
    Field,
    GetPydanticSchema,
    Strict,
    computed_field,
)
from pydantic.fields import FieldInfo
from pydantic_core import core_schema

from benchmarks.lab.bench_large_app_startup import (
    _canonical_openapi_sha256,
    build_domain_model_registry,
    build_large_app,
)


def _typing_obj(name: str) -> Any:
    return getattr(typing, name)


_TYPING_UNION: Any = _typing_obj("Union")
_TYPING_OPTIONAL: Any = _typing_obj("Optional")
_TYPING_TUPLE: Any = _typing_obj("Tuple")
_TYPING_LIST: Any = _typing_obj("List")
_TYPING_DICT: Any = _typing_obj("Dict")
_TYPING_SET: Any = _typing_obj("Set")
_TYPING_FROZENSET: Any = _typing_obj("FrozenSet")


def _field_with_meta(
    annotation: Any,
    *meta: Any,
    config: ConfigDict | None = None,
) -> ModelField:
    fi = FieldInfo(annotation=annotation)
    fi.metadata = list(meta)
    return ModelField(field_info=fi, name="x", config=config)


def _schema_json(field: ModelField) -> str:
    return json.dumps(field._type_adapter.json_schema(), sort_keys=True)


def _field(
    annotation: Any,
    *,
    field_info: FieldInfo | None = None,
    name: str = "x",
    mode: Literal["validation", "serialization"] = "validation",
    config: ConfigDict | None = None,
) -> ModelField:
    if field_info is None:
        fi = FieldInfo(annotation=annotation)
    else:
        fi = field_info
        fi.annotation = annotation
    return ModelField(field_info=fi, name=name, mode=mode, config=config)


# ---------------------------------------------------------------------------
# Group 1: Annotation & Union parity
# ---------------------------------------------------------------------------


def test_union_order_and_equivalent_forms_parity() -> None:
    mf_int_str = _field(int | str)
    mf_str_int = _field(str | int)
    mf_typing_union = _field(_TYPING_UNION[int, str])
    mf_int_bool = _field(int | bool)
    mf_bool_int = _field(bool | int)
    mf_opt_str = _field(_TYPING_OPTIONAL[str])
    mf_str_none = _field(str | None)
    mf_none_str = _field(None | str)

    assert _schema_json(mf_int_str) == _schema_json(mf_typing_union)
    assert _schema_json(mf_int_str) != _schema_json(mf_str_int)
    assert _schema_json(mf_int_bool) != _schema_json(mf_bool_int)
    assert _schema_json(mf_opt_str) == _schema_json(mf_str_none)
    assert _schema_json(mf_none_str) == _schema_json(mf_str_none)

    # Validation coercion order must be preserved for int | bool vs bool | int
    val_a, err_a = mf_int_bool.validate("1")
    val_b, err_b = mf_bool_int.validate("1")
    assert err_a == [] and err_b == []
    assert val_a == 1 and type(val_a) is int
    assert val_b is True and type(val_b) is bool


def test_all_scalar_types_and_any_roundtrip() -> None:
    sample_types: list[Any] = [
        Any,
        int,
        str,
        float,
        bool,
        bytes,
        type(None),
        UUID,
        Decimal,
        datetime.datetime,
        datetime.date,
        datetime.time,
        datetime.timedelta,
    ]
    for ann in sample_types:
        mf1 = _field(ann)
        mf2 = _field(ann)
        assert _schema_json(mf1) == _schema_json(mf2)


def test_unhashable_custom_metaclass_does_not_raise_type_error() -> None:
    UnhashMeta = type("UnhashMeta", (type,), {"__hash__": None})

    WeirdNoSchema: Any = UnhashMeta("WeirdNoSchema", (), {})

    def _weird_core_schema(
        cls: Any, source_type: Any, handler: Any
    ) -> core_schema.CoreSchema:
        return core_schema.str_schema()

    WeirdWithSchema: Any = UnhashMeta(
        "WeirdWithSchema",
        (),
        {"__get_pydantic_core_schema__": classmethod(_weird_core_schema)},
    )

    with pytest.raises(TypeError):
        hash(WeirdNoSchema)
    with pytest.raises(TypeError):
        hash(WeirdWithSchema)

    with pytest.raises(PydanticSchemaGenerationError):
        _field(WeirdNoSchema)

    mf = _field(WeirdWithSchema)
    val, errs = mf.validate("ok")
    assert errs == []
    assert val == "ok"

    # Also test unhashable metaclass inside container / union / default value
    mf_list = _field(types.GenericAlias(list, (WeirdWithSchema,)))
    val_list, errs_list = mf_list.validate(["a", "b"])
    assert errs_list == []
    assert val_list == ["a", "b"]

    mf_union = _field(WeirdWithSchema | int)
    val_u, errs_u = mf_union.validate(7)
    assert errs_u == []
    assert val_u == 7

    weird_inst = WeirdWithSchema()
    mf_default = _field(Any, field_info=FieldInfo(default=weird_inst))
    assert mf_default.field_info.default is weird_inst

    # Unhashable metametaclass: even type(annotation) itself is unhashable!
    MetaMeta = type("MetaMeta", (type,), {"__hash__": None})
    UnhashMetaMeta: Any = MetaMeta("UnhashMetaMeta", (type,), {})
    DeepWeird: Any = UnhashMetaMeta(
        "DeepWeird",
        (),
        {"__get_pydantic_core_schema__": classmethod(_weird_core_schema)},
    )
    with pytest.raises(TypeError):
        hash(type(DeepWeird))
    mf_deep = _field(DeepWeird)
    assert mf_deep.validate("deep") == ("deep", [])


# ---------------------------------------------------------------------------
# Group 2: Container arity & Ellipsis parity
# ---------------------------------------------------------------------------


def test_container_arity_tuple_ellipsis_and_depth_parity() -> None:
    mf_bare_typing_tuple = _field(_TYPING_TUPLE)
    mf_bare_builtin_tuple = _field(tuple)
    mf_empty_tuple = _field(tuple[()])
    mf_typing_empty_tuple = _field(_TYPING_TUPLE[()])
    mf_var_tuple = _field(tuple[int, ...])
    mf_typing_var_tuple = _field(_TYPING_TUPLE[int, ...])
    mf_fixed_pair = _field(tuple[int, str])
    mf_fixed_single = _field(tuple[int])

    # Bare Tuple must NEVER collide with empty tuple[()]
    assert _schema_json(mf_bare_typing_tuple) == _schema_json(mf_bare_builtin_tuple)
    assert _schema_json(mf_bare_typing_tuple) != _schema_json(mf_empty_tuple)
    assert _schema_json(mf_empty_tuple) == _schema_json(mf_typing_empty_tuple)
    assert _schema_json(mf_empty_tuple) == json.dumps(
        {"maxItems": 0, "minItems": 0, "type": "array"}, sort_keys=True
    )
    assert _schema_json(mf_var_tuple) == _schema_json(mf_typing_var_tuple)
    assert _schema_json(mf_var_tuple) != _schema_json(mf_fixed_single)
    assert _schema_json(mf_fixed_pair) != _schema_json(mf_fixed_single)

    # Malformed tuples must fail with Pydantic's native errors, not cache errors
    bad_only_ellipsis = types.GenericAlias(tuple, (Ellipsis,))
    with pytest.raises(ValueError):
        _field(bad_only_ellipsis)

    bad_mid_ellipsis = types.GenericAlias(tuple, (int, Ellipsis, str))
    with pytest.raises(PydanticSchemaGenerationError):
        _field(bad_mid_ellipsis)

    # Container element separation & typing.* parity
    assert _schema_json(_field(list[str])) != _schema_json(_field(list[int]))
    assert _schema_json(_field(list[int])) == _schema_json(_field(_TYPING_LIST[int]))
    assert _schema_json(_field(dict[str, Any])) != _schema_json(_field(dict[str, int]))
    assert _schema_json(_field(dict[str, int])) == _schema_json(
        _field(_TYPING_DICT[str, int])
    )
    assert _schema_json(_field(set[int])) == _schema_json(_field(_TYPING_SET[int]))
    assert _schema_json(_field(frozenset[int])) == _schema_json(
        _field(_TYPING_FROZENSET[int])
    )
    assert _schema_json(_field(set[int])) != _schema_json(_field(list[int]))

    # Bare unparameterized containers
    for bare in (
        list,
        _TYPING_LIST,
        dict,
        _TYPING_DICT,
        set,
        _TYPING_SET,
        frozenset,
        _TYPING_FROZENSET,
    ):
        mf = _field(bare)
        assert mf._type_adapter.json_schema() is not None

    # Nesting depth 3 and > 3 both work identically
    mf_d3 = _field(list[list[list[int]]])
    mf_d4 = _field(list[list[list[list[int]]]])
    assert _schema_json(mf_d3) != _schema_json(mf_d4)
    val, errs = mf_d4.validate([[[[1]]]])
    assert errs == []
    assert val == [[[[1]]]]

    # Nested empty tuple & nested Annotated inside containers
    mf_nested_empty = _field(tuple[tuple[()]])
    assert _schema_json(mf_nested_empty) != _schema_json(mf_empty_tuple)
    assert mf_nested_empty.validate(((),)) == (((),), [])

    mf_nested_ann = _field(list[Annotated[int, Gt(0)]])
    assert mf_nested_ann.validate([1, 2]) == ([1, 2], [])
    assert mf_nested_ann.validate([0])[1] != []


# ---------------------------------------------------------------------------
# Group 3: Default value type/value separation (JSON-serialized comparison!)
# ---------------------------------------------------------------------------


def test_default_value_exact_type_and_representation_separation() -> None:
    union_num_bool = float | int | bool

    # False vs 0 vs 0.0 vs -0.0 must produce 4 distinct JSON-serialized schemas
    js_false = _schema_json(_field(union_num_bool, field_info=FieldInfo(default=False)))
    js_zero = _schema_json(_field(union_num_bool, field_info=FieldInfo(default=0)))
    js_pos_zero = _schema_json(
        _field(union_num_bool, field_info=FieldInfo(default=0.0))
    )
    js_neg_zero = _schema_json(
        _field(union_num_bool, field_info=FieldInfo(default=-0.0))
    )
    assert len({js_false, js_zero, js_pos_zero, js_neg_zero}) == 4
    assert '"default": false' in js_false
    assert '"default": 0' in js_zero and '"default": 0.0' not in js_zero
    assert '"default": 0.0' in js_pos_zero
    assert '"default": -0.0' in js_neg_zero

    # True vs 1 vs 1.0 must produce 3 distinct JSON-serialized schemas
    js_true = _schema_json(_field(union_num_bool, field_info=FieldInfo(default=True)))
    js_one = _schema_json(_field(union_num_bool, field_info=FieldInfo(default=1)))
    js_one_float = _schema_json(
        _field(union_num_bool, field_info=FieldInfo(default=1.0))
    )
    assert len({js_true, js_one, js_one_float}) == 3
    assert '"default": true' in js_true
    assert '"default": 1' in js_one and '"default": 1.0' not in js_one
    assert '"default": 1.0' in js_one_float

    # Non-finite floats must not crash
    for non_finite in (float("nan"), float("inf"), float("-inf")):
        mf_nf = _field(float, field_info=FieldInfo(default=non_finite))
        default_val = mf_nf.get_default()
        if math.isnan(non_finite):
            assert math.isnan(default_val)
        else:
            assert default_val == non_finite

    # Decimal scale & signed zero separation + non-finite Decimal safety
    js_d10 = _schema_json(_field(Decimal, field_info=FieldInfo(default=Decimal("1.0"))))
    js_d100 = _schema_json(
        _field(Decimal, field_info=FieldInfo(default=Decimal("1.00")))
    )
    js_d0 = _schema_json(_field(Decimal, field_info=FieldInfo(default=Decimal("0.0"))))
    js_dn0 = _schema_json(
        _field(Decimal, field_info=FieldInfo(default=Decimal("-0.0")))
    )
    assert len({js_d10, js_d100, js_d0, js_dn0}) == 4
    assert '"default": "1.0"' in js_d10
    assert '"default": "1.00"' in js_d100
    assert '"default": "0.0"' in js_d0
    assert '"default": "-0.0"' in js_dn0

    for nf_dec in (Decimal("sNaN"), Decimal("NaN"), Decimal("Infinity")):
        mf_dec_nf = _field(Decimal, field_info=FieldInfo(default=nf_dec))
        assert mf_dec_nf._type_adapter.core_schema is not None

    # datetime defaults with equal timestamps in different timezones emit distinct JSON
    dt_utc = datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
    dt_plus2 = datetime.datetime(
        2020, 1, 1, 2, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    assert dt_utc == dt_plus2
    assert hash(dt_utc) == hash(dt_plus2)
    js_utc = _schema_json(
        _field(datetime.datetime, field_info=FieldInfo(default=dt_utc))
    )
    js_plus2 = _schema_json(
        _field(datetime.datetime, field_info=FieldInfo(default=dt_plus2))
    )
    assert js_utc != js_plus2
    assert "2020-01-01T00:00:00Z" in js_utc
    assert "2020-01-01T02:00:00+02:00" in js_plus2

    # time defaults with equal instants in different timezones emit distinct JSON
    t_utc = datetime.time(12, 0, tzinfo=datetime.UTC)
    t_plus2 = datetime.time(
        14, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    assert t_utc == t_plus2
    assert hash(t_utc) == hash(t_plus2)
    js_t_utc = _schema_json(_field(datetime.time, field_info=FieldInfo(default=t_utc)))
    js_t_plus2 = _schema_json(
        _field(datetime.time, field_info=FieldInfo(default=t_plus2))
    )
    assert js_t_utc != js_t_plus2

    # Mutable defaults ([], {})
    list_default: list[int] = [1, 2]
    dict_default: dict[str, int] = {"a": 1}
    mf_list_def = _field(list[int], field_info=FieldInfo(default=list_default))
    mf_dict_def = _field(dict[str, int], field_info=FieldInfo(default=dict_default))
    assert '"default": [1, 2]' in _schema_json(mf_list_def)
    assert '"default": {"a": 1}' in _schema_json(mf_dict_def)

    # _NO_DEFAULT (required / PydanticUndefined) vs default=None
    js_no_default = _schema_json(_field(int | None))
    js_none_default = _schema_json(
        _field(int | None, field_info=FieldInfo(default=None))
    )
    assert js_no_default != js_none_default
    assert '"default"' not in js_no_default
    assert '"default": null' in js_none_default


# ---------------------------------------------------------------------------
# Group 4: Config & metadata isolation
# ---------------------------------------------------------------------------


def test_config_dict_isolation_and_warning_preservation() -> None:
    mf_none = _field(str, config=None)
    mf_empty = _field(str, config=ConfigDict())
    mf_strip = _field(str, config=ConfigDict(str_strip_whitespace=True))

    assert mf_none.validate("  hi  ")[0] == "  hi  "
    assert mf_empty.validate("  hi  ")[0] == "  hi  "
    assert mf_strip.validate("  hi  ")[0] == "hi"

    mf_strict_cfg = _field(int, config=ConfigDict(strict=True))
    mf_lax_cfg = _field(int, config=None)
    assert mf_lax_cfg.validate("42") == (42, [])
    assert mf_strict_cfg.validate("42")[1] != []

    mf_b64 = _field(bytes, config=ConfigDict(ser_json_bytes="base64"))
    mf_utf8 = _field(bytes, config=None)
    assert mf_b64.serialize_json(b"hi") == b'"aGk="'
    assert mf_utf8.serialize_json(b"hi") == b'"hi"'

    # defer_build=True produces incomplete TypeAdapter
    mf_defer = _field(int, config=ConfigDict(defer_build=True))
    assert mf_defer._type_adapter.pydantic_complete is False

    # schema_generator deprecation warning must STILL be emitted every time
    for _ in range(2):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            _field(
                int,
                config=ConfigDict(schema_generator=cast(Any, GenerateJsonSchema)),
            )
        assert any("schema_generator" in str(w.message) for w in caught)

    # Deprecated/removed Pydantic V1 config keys must emit UserWarning EVERY time
    for deprecated_cfg in (
        {"orm_mode": True},
        {"orm_mode": False},
        {"allow_mutation": None},
        {"anystr_strip_whitespace": True},
        {"fields": None},
    ):
        for _ in range(2):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                _field(int, config=cast(ConfigDict, dict(deprecated_cfg)))
            assert any(
                "Valid config keys have changed in V2" in str(w.message) for w in caught
            )

    # Mutating caller's config dict (non-empty OR empty) after ModelField creation
    # must NEVER corrupt cached TypeAdapter._config or json_schema().
    mutable_cfg: dict[str, Any] = {"ser_json_bytes": "utf8"}
    _field(bytes, config=cast(ConfigDict, mutable_cfg))
    mutable_cfg["ser_json_bytes"] = "base64"
    mf_utf8_after = _field(bytes, config=ConfigDict(ser_json_bytes="utf8"))
    assert mf_utf8_after._type_adapter.json_schema(mode="serialization") == {
        "format": "binary",
        "type": "string",
    }

    mutable_empty_cfg: dict[str, Any] = {}
    _field(bytes, config=cast(ConfigDict, mutable_empty_cfg))
    mutable_empty_cfg["ser_json_bytes"] = "base64"
    mf_none_after = _field(bytes, config=None)
    assert mf_none_after._type_adapter.json_schema(mode="serialization") == {
        "format": "binary",
        "type": "string",
    }

    # Callable alias_generator in config must not crash
    mf_callable_cfg = _field(
        int, config=ConfigDict(alias_generator=lambda s: s.upper())
    )
    assert mf_callable_cfg.validate(5) == (5, [])

    # FastAPI Param/Body subclasses with subclass-only flags preserve behavior
    mf_header = _field(str, field_info=Header(convert_underscores=False), name="x_tok")
    mf_body = _field(int, field_info=Body(embed=True, media_type="text/plain"))
    mf_form = _field(int, field_info=Form(gt=0))
    assert mf_header.validate("abc") == ("abc", [])
    assert mf_body.validate(7) == (7, [])
    assert mf_form.validate(1) == (1, [])
    assert mf_form.validate(0)[1] != []

    # val_json_bytes / ser_json_bytes modes in get_definitions()
    mf_b_val = _field(
        bytes,
        name="bv",
        mode="validation",
        config=ConfigDict(val_json_bytes="base64"),
    )
    mf_b_ser = _field(
        bytes,
        name="bs",
        mode="serialization",
        config=ConfigDict(ser_json_bytes="base64"),
    )
    fm_bytes, _ = get_definitions(fields=[mf_b_val, mf_b_ser], model_name_map={})
    assert fm_bytes[(mf_b_val, "validation")]["type"] == "string"
    assert fm_bytes[(mf_b_ser, "serialization")]["type"] == "string"


def test_field_attributes_and_constraints_isolation() -> None:
    # Field metadata / attributes that must change schema or validation
    mf_base = _field(str)
    mf_title = _field(str, field_info=Field(title="Custom Title"))
    mf_desc = _field(str, field_info=Field(description="Some desc"))
    mf_examples = _field(str, field_info=Field(examples=["ex1"]))
    mf_deprecated = _field(str, field_info=Field(deprecated=True))
    mf_extra = _field(str, field_info=Field(json_schema_extra={"x-custom": 1}))
    mf_pattern = _field(str, field_info=Field(pattern=r"^[a-z]+$"))
    mf_val_def = _field(
        int, field_info=Field(default=cast(Any, "123"), validate_default=True)
    )
    mf_exclude = _field(str, field_info=Field(exclude=True))
    mf_repr = _field(str, field_info=Field(repr=False))

    assert _schema_json(mf_title) != _schema_json(mf_base)
    assert _schema_json(mf_desc) != _schema_json(mf_base)
    assert _schema_json(mf_examples) != _schema_json(mf_base)
    assert _schema_json(mf_deprecated) != _schema_json(mf_base)
    assert _schema_json(mf_extra) != _schema_json(mf_base)
    assert _schema_json(mf_pattern) != _schema_json(mf_base)
    assert mf_pattern.validate("abc") == ("abc", [])
    assert mf_pattern.validate("123")[1] != []
    assert mf_val_def._type_adapter.core_schema.get("validate_default") is True
    assert mf_exclude.field_info.exclude is True
    assert mf_repr.field_info.repr is False

    # Aliases on ModelField must remain intact for FastAPI routing/OpenAPI
    mf_alias = _field(str, field_info=Field(alias="qAlias"), name="q")
    mf_val_alias = _field(str, field_info=Field(validation_alias="qVal"), name="q")
    mf_ser_alias = _field(str, field_info=Field(serialization_alias="qSer"), name="q")
    assert mf_alias.alias == "qAlias"
    assert mf_val_alias.validation_alias == "qVal"
    assert mf_ser_alias.serialization_alias == "qSer"

    # Query constraints isolation
    mf_q100 = _field(int, field_info=Query(ge=1, le=100))
    mf_q200 = _field(int, field_info=Query(ge=1, le=200))
    assert _schema_json(mf_q100) != _schema_json(mf_q200)
    assert mf_q100.validate(150)[1] != []
    assert mf_q200.validate(150) == (150, [])

    # Strict(True) vs Strict(False) vs Strict(None) runtime validation
    mf_strict_true = _field_with_meta(int, Strict(True))
    mf_strict_false = _field_with_meta(
        int, Strict(False), config=ConfigDict(strict=True)
    )
    mf_strict_none = _field_with_meta(
        int, Strict(cast(Any, None)), config=ConfigDict(strict=True)
    )
    assert mf_strict_true.validate("7")[1] != []
    assert mf_strict_true.validate(7) == (7, [])
    assert mf_strict_false.validate("7") == (7, [])
    assert mf_strict_none.validate("7")[1] != []

    # AllowInfNan(True) vs AllowInfNan(False)
    mf_inf_ok = _field_with_meta(float, AllowInfNan(True))
    mf_inf_no = _field_with_meta(float, AllowInfNan(False))
    assert mf_inf_ok.validate(float("inf")) == (float("inf"), [])
    assert mf_inf_no.validate(float("inf"))[1] != []

    # FailFast(True) vs FailFast(False)
    mf_ff_true = _field_with_meta(list[int], FailFast(True))
    mf_ff_false = _field_with_meta(list[int], FailFast(False))
    assert len(mf_ff_true.validate(["a", "b"])[1]) == 1
    assert len(mf_ff_false.validate(["a", "b"])[1]) == 2

    # Additional annotated_types constraints
    mf_gt = _field_with_meta(int, Gt(0), Lt(10), MultipleOf(2), Ge(2), Le(8))
    mf_len = _field_with_meta(str, MinLen(2), MaxLen(4))
    assert mf_gt.validate(4) == (4, [])
    assert mf_gt.validate(3)[1] != []
    assert mf_len.validate("abc") == ("abc", [])
    assert mf_len.validate("a")[1] != []


# ---------------------------------------------------------------------------
# Group 5: Subclasses, post-creation mutation, concurrency & memory bounds
# ---------------------------------------------------------------------------


def test_scalar_subclasses_and_post_creation_mutation_safety() -> None:
    class MyInt(int):
        pass

    with pytest.raises(PydanticSchemaGenerationError):
        _field(MyInt)

    class CustomInt(int):
        @classmethod
        def __get_pydantic_core_schema__(
            cls, source_type: Any, handler: Any
        ) -> core_schema.CoreSchema:
            return core_schema.no_info_after_validator_function(
                cls, core_schema.int_schema()
            )

    mf_custom = _field(CustomInt)
    val, errs = mf_custom.validate(10)
    assert errs == []
    assert type(val) is CustomInt

    # Post-creation mutation of field_info must not corrupt other fields
    fi1 = FieldInfo(annotation=int)
    mf1 = ModelField(field_info=fi1, name="a")
    assert mf1.validate(1) == (1, [])
    fi1.metadata.append(Gt(100))
    fi1.alias = "mutatedAlias"
    fi1.description = "mutated description"

    mf2 = _field(int, name="b")
    assert mf2.validate(5) == (5, [])
    assert mf2.alias == "b"
    assert mf2.field_info.description is None
    assert "mutated" not in _schema_json(mf2)


def test_multithreaded_concurrent_model_field_construction() -> None:
    specs: list[tuple[Any, FieldInfo | None, ConfigDict | None]] = [
        (int, None, None),
        (str, FieldInfo(default="abc"), None),
        (int | str, None, None),
        (str | int, None, None),
        (list[int], None, None),
        (dict[str, float], None, None),
        (tuple[int, str], None, None),
        (tuple[()], None, None),
        (int, Query(ge=0, le=50), None),
        (str, None, ConfigDict(str_strip_whitespace=True)),
        (Decimal, FieldInfo(default=Decimal("1.00")), None),
    ]
    expected = [
        _schema_json(_field(ann, field_info=fi, config=cfg)) for ann, fi, cfg in specs
    ]

    def worker(worker_id: int) -> list[str]:
        out: list[str] = []
        for idx in range(60):
            ann, fi, cfg = specs[(worker_id + idx) % len(specs)]
            if fi is not None:
                fresh_fi = FieldInfo(annotation=ann, default=fi.default)
                fresh_fi.metadata = list(fi.metadata)
            else:
                fresh_fi = FieldInfo(annotation=ann)
            mf = ModelField(
                field_info=fresh_fi, name=f"f_{worker_id}_{idx}", config=cfg
            )
            out.append(_schema_json(mf))
        return out

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(worker, wid) for wid in range(8)]
        for wid, fut in enumerate(futures):
            results = fut.result()
            for idx, got in enumerate(results):
                assert got == expected[(wid + idx) % len(specs)]


# ---------------------------------------------------------------------------
# Group 6: get_definitions() deduplication integrity
# ---------------------------------------------------------------------------


def test_get_definitions_cross_module_same_name_models_preserved() -> None:
    app = FastAPI()

    DupA: Any = type(
        "Dup",
        (BaseModel,),
        {"__module__": "pkg_a.models", "__annotations__": {"a_field": int}},
    )
    DupB: Any = type(
        "Dup",
        (BaseModel,),
        {"__module__": "pkg_b.models", "__annotations__": {"b_field": str}},
    )

    def route_a(item: Any) -> Any:
        return item

    route_a.__annotations__ = {"item": DupA, "return": DupA}

    def route_b(item: Any) -> Any:
        return item

    route_b.__annotations__ = {"item": DupB, "return": DupB}

    app.add_api_route("/a", route_a, methods=["POST"])
    app.add_api_route("/b", route_b, methods=["POST"])

    schema = app.openapi()
    comp_schemas = schema["components"]["schemas"]
    # Both cross-module models must be present with disambiguated names
    has_a = any("a_field" in s.get("properties", {}) for s in comp_schemas.values())
    has_b = any("b_field" in s.get("properties", {}) for s in comp_schemas.values())
    assert has_a and has_b


def test_get_definitions_mutation_isolation_direct_and_via_openapi_extra() -> None:
    # 1. Direct get_definitions() caller mutating nested dicts/lists on f1 leaves f2 untouched
    f_list_1 = _field(list[int], name="nums1")
    f_list_2 = _field(list[int], name="nums2")
    f_union_1 = _field(int | str, name="u1")
    f_union_2 = _field(int | str, name="u2")
    f_tuple_1 = _field(tuple[int, str], name="t1")
    f_tuple_2 = _field(tuple[int, str], name="t2")

    # Include duplicate identical ModelField (f_list_1 twice) as well!
    field_mapping, _ = get_definitions(
        fields=[
            f_list_1,
            f_list_1,
            f_list_2,
            f_union_1,
            f_union_2,
            f_tuple_1,
            f_tuple_2,
        ],
        model_name_map={},
    )

    field_mapping[(f_list_1, "validation")]["items"]["type"] = "MUTATED"
    assert field_mapping[(f_list_2, "validation")]["items"]["type"] == "integer"

    field_mapping[(f_union_1, "validation")]["anyOf"][0]["type"] = "MUTATED"
    assert field_mapping[(f_union_2, "validation")]["anyOf"][0]["type"] == "integer"

    field_mapping[(f_tuple_1, "validation")]["prefixItems"][0]["type"] = "MUTATED"
    assert (
        field_mapping[(f_tuple_2, "validation")]["prefixItems"][0]["type"] == "integer"
    )

    # 2. FastAPI openapi_extra / responses deep_dict_update on Route 1 leaves Route 2 untouched
    app = FastAPI()

    @app.get(
        "/r1",
        response_model=list[int],
        responses={
            200: {
                "content": {
                    "application/json": {"schema": {"items": {"x-only-route-1": True}}}
                }
            }
        },
        openapi_extra={
            "responses": {
                "200": {
                    "content": {
                        "application/json": {
                            "schema": {"items": {"x-extra-route-1": "yes"}}
                        }
                    }
                }
            }
        },
    )
    def route_1() -> list[int]:
        return [1]

    @app.get("/r2", response_model=list[int])
    def route_2() -> list[int]:
        return [2]

    @app.get(
        "/u1",
        response_model=int | str,
        openapi_extra={
            "responses": {
                "200": {
                    "content": {"application/json": {"schema": {"x-union-r1": True}}}
                }
            }
        },
    )
    def route_u1() -> int | str:
        return 1

    @app.get("/u2", response_model=int | str)
    def route_u2() -> int | str:
        return "two"

    openapi = app.openapi()
    r1_schema = openapi["paths"]["/r1"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    r2_schema = openapi["paths"]["/r2"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    assert r1_schema["items"].get("x-extra-route-1") == "yes"
    assert "x-extra-route-1" not in r2_schema["items"]
    assert "x-only-route-1" not in r2_schema["items"]

    u1_schema = openapi["paths"]["/u1"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    u2_schema = openapi["paths"]["/u2"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    assert u1_schema.get("x-union-r1") is True
    assert "x-union-r1" not in u2_schema


def test_get_definitions_separate_input_output_schemas_false_mixed_modes() -> None:
    class WithComputed(BaseModel):
        x: int

        @computed_field
        def doubled(self) -> int:
            return self.x * 2

    f_val = _field(list[int], name="v", mode="validation")
    f_ser = _field(list[int], name="s", mode="serialization")
    f_comp = _field(WithComputed, name="c", mode="serialization")

    field_mapping, _ = get_definitions(
        fields=[f_val, f_ser, f_comp],
        model_name_map={},
        separate_input_output_schemas=False,
    )
    s_val = get_schema_from_model_field(
        field=f_val,
        model_name_map={},
        field_mapping=field_mapping,
        separate_input_output_schemas=False,
    )
    s_ser = get_schema_from_model_field(
        field=f_ser,
        model_name_map={},
        field_mapping=field_mapping,
        separate_input_output_schemas=False,
    )
    s_comp = get_schema_from_model_field(
        field=f_comp,
        model_name_map={},
        field_mapping=field_mapping,
        separate_input_output_schemas=False,
    )
    assert s_val["items"] == {"type": "integer"}
    assert s_ser["items"] == {"type": "integer"}
    assert "$ref" in s_comp


# ---------------------------------------------------------------------------
# Group 7: Locked contracts (computed_fields [2, 2] + 500-route exact SHA-256)
# ---------------------------------------------------------------------------


def test_locked_contract_computed_fields_build_counts_2_2() -> None:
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

    # PR #16 removed the redundant get_flat_models_from_fields() pass inside get_definitions().
    assert build_counts == [1, 1]
    assert schemas[0] == schemas[1]
    assert set(schemas[0]) == {"Item", "Envelope"}

    response = TestClient(app).get("/items/0")
    assert response.status_code == 200
    assert response.json() == {
        "first": {"value": 1, "child": None},
        "second": {"value": 2, "child": None},
    }


def test_locked_contract_500_route_openapi_exact_sha256() -> None:
    registry = build_domain_model_registry(20)
    app = build_large_app(500, registry)
    sha, byte_len = _canonical_openapi_sha256(app.openapi())
    assert sha == "f24a5aca4195a282e7d7f4ea9c6582d8463d93a81a1adac5d04292e8aa4415b3"
    assert byte_len == 583739


# ---------------------------------------------------------------------------
# Cache-internals verification (PR #15 cache hit/miss/LRU invariants)
# ---------------------------------------------------------------------------


def test_cache_internals_hit_identity_and_uncacheable_misses() -> None:
    cache = compat_v2._scalar_type_adapter_cache
    lock = compat_v2._scalar_type_adapter_lock

    # Hits: identical scalar, union, container, config, constraints, and alias-ignored fields
    mf1 = _field(int | str)
    mf2 = _field(_TYPING_UNION[int, str])
    assert mf1._type_adapter is mf2._type_adapter

    mf_str_int = _field(str | int)
    assert mf_str_int._type_adapter is not mf1._type_adapter

    mf_none_cfg = _field(str, config=None)
    mf_empty_cfg = _field(str, config=ConfigDict())
    assert mf_none_cfg._type_adapter is mf_empty_cfg._type_adapter

    mf_alias_a = _field(str, field_info=Field(alias="a"), name="x")
    mf_alias_b = _field(str, field_info=Field(alias="b"), name="y")
    assert mf_alias_a._type_adapter is mf_alias_b._type_adapter

    mf_q1 = _field(int, field_info=Query(ge=1, le=100))
    mf_q2 = _field(int, field_info=Query(ge=1, le=100))
    assert mf_q1._type_adapter is mf_q2._type_adapter

    mf_empty_t1 = _field(tuple[()])
    mf_empty_t2 = _field(_TYPING_TUPLE[()])
    assert mf_empty_t1._type_adapter is mf_empty_t2._type_adapter

    # PR #50 expanded hits: short title/description/pattern cache & stay isolated from bare str
    mf_title_1 = _field(str, field_info=Field(title="T"))
    mf_title_2 = _field(str, field_info=Field(title="T"))
    assert mf_title_1._type_adapter is mf_title_2._type_adapter
    assert mf_title_1._type_adapter is not mf_none_cfg._type_adapter

    mf_desc_1 = _field(str, field_info=Field(description="D"))
    mf_desc_2 = _field(str, field_info=Field(description="D"))
    assert mf_desc_1._type_adapter is mf_desc_2._type_adapter
    assert mf_desc_1._type_adapter is not mf_none_cfg._type_adapter

    mf_pat_1 = _field(str, field_info=Field(pattern="^a$"))
    mf_pat_2 = _field(str, field_info=Field(pattern="^a$"))
    assert mf_pat_1._type_adapter is mf_pat_2._type_adapter
    assert mf_pat_1._type_adapter is not mf_none_cfg._type_adapter

    # Misses: must NOT grow _scalar_type_adapter_cache
    class CustomInt(int):
        @classmethod
        def __get_pydantic_core_schema__(
            cls, source_type: Any, handler: Any
        ) -> core_schema.CoreSchema:
            return core_schema.no_info_after_validator_function(
                cls, core_schema.int_schema()
            )

    class CustomConfig(dict[str, Any]):
        pass

    class CustomGenericAlias(types.GenericAlias):
        pass

    mf_plain_list = _field(list[int])

    with lock:
        size_before = len(cache)

    _field(CustomInt)
    _field(_TYPING_TUPLE)
    _field(list[list[list[list[int]]]])
    mf_custom_ga = _field(CustomGenericAlias(list, (int,)))
    assert mf_custom_ga._type_adapter is not mf_plain_list._type_adapter
    _field(list[Annotated[int, Gt(0)]])
    _field(
        datetime.datetime,
        field_info=FieldInfo(
            default=datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
        ),
    )
    _field(float, field_info=FieldInfo(default=float("nan")))
    _field(Decimal, field_info=FieldInfo(default=Decimal("sNaN")))
    _field(list[int], field_info=FieldInfo(default=[]))
    _field(str, field_info=Field(examples=["x"]))
    _field(str, field_info=Field(json_schema_extra={"x-custom": 1}))
    _field(str, field_info=Field(description="D" * 600))
    _field(str, field_info=Field(pattern=re.compile("^a$")))
    _field(int, config=ConfigDict(defer_build=True))
    _field(int, config=cast(ConfigDict, CustomConfig({"str_strip_whitespace": True})))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _field(int, config=cast(ConfigDict, {"orm_mode": True}))
    _field(int, config=cast(ConfigDict, {"unknown_future_key": True}))
    _field_with_meta(int, Strict(cast(Any, None)))

    with lock:
        assert len(cache) == size_before


def test_cache_internals_lru_maxsize_2048_bound() -> None:
    cache = compat_v2._scalar_type_adapter_cache
    lock = compat_v2._scalar_type_adapter_lock

    with lock:
        snapshot = list(cache.items())
        cache.clear()

    try:
        # Insert 2100 distinct cacheable scalar fields (int with default=0..2099)
        first_mf = _field(int, field_info=FieldInfo(default=0))
        second_mf = _field(int, field_info=FieldInfo(default=1))
        for i in range(2, 2048):
            _field(int, field_info=FieldInfo(default=i))

        # Touch default=0 so it becomes MRU, making default=1 the LRU entry
        touched_first = _field(int, field_info=FieldInfo(default=0))
        assert touched_first._type_adapter is first_mf._type_adapter

        # Insert 52 more entries -> total unique = 2100, cache must stay capped at 2048
        for i in range(2048, 2100):
            _field(int, field_info=FieldInfo(default=i))

        with lock:
            assert len(cache) == 2048

        # default=0 was refreshed (MRU) so it must still be a cache hit
        still_first = _field(int, field_info=FieldInfo(default=0))
        assert still_first._type_adapter is first_mf._type_adapter

        # default=1 was evicted (LRU) so rebuilding yields a fresh TypeAdapter
        rebuilt_second = _field(int, field_info=FieldInfo(default=1))
        assert rebuilt_second._type_adapter is not second_mf._type_adapter

        with lock:
            assert len(cache) == 2048
    finally:
        with lock:
            cache.clear()
            for k, v in snapshot:
                cache[k] = v
