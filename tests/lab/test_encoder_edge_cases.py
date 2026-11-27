"""Comprehensive behavioral equivalence test matrix for ``fastapi.encoders.jsonable_encoder``."""

import dataclasses
import datetime
import ipaddress
import math
import re
import threading
from collections import deque
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Any
from uuid import UUID

import pytest
from fastapi.encoders import decimal_encoder, jsonable_encoder
from pydantic import AnyUrl, BaseModel, Field, NameEmail, SecretBytes, SecretStr
from pydantic_core import PydanticUndefined

# ---------------------------------------------------------------------------
# Fixtures & Models
# ---------------------------------------------------------------------------

UTC_DT = datetime.datetime(2026, 6, 15, 10, 30, 45, tzinfo=datetime.UTC)
SAMPLE_UUID = UUID("12345678-1234-5678-1234-567812345678")


class ColorEnum(Enum):
    RED = "red"
    GREEN = "green"


class RoleStrEnum(StrEnum):
    ADMIN = "admin"
    GUEST = "guest"


class PriorityIntEnum(IntEnum):
    LOW = 1
    HIGH = 10


class TaggedStr(str):
    pass


class TaggedInt(int):
    pass


class ChildModel(BaseModel):
    keep: str = "default-keep"
    drop: str = "default-drop"
    secret: str | None = None
    aliased_field: str = Field(default="alias-default", alias="aliasedField")


class ParentModel(BaseModel):
    name: str
    count: int = 1
    optional_note: str | None = None
    created_at: datetime.datetime = UTC_DT
    uid: UUID = SAMPLE_UUID
    color: ColorEnum = ColorEnum.RED
    child: ChildModel = Field(default_factory=ChildModel)
    items: list[ChildModel] = Field(default_factory=list)
    extra_map: dict[str, Any] = Field(default_factory=dict)


@dataclasses.dataclass
class ChildDC:
    label: str
    when: datetime.datetime
    uid: UUID
    amount: Decimal
    optional: str | None = None


@dataclasses.dataclass
class ParentDC:
    id: int
    child: ChildDC
    children: list[ChildDC]
    mapping: dict[str, ChildDC]
    color: ColorEnum
    path: PurePosixPath
    model: ChildModel
    _sa_internal: str = "hidden"


class UnserializableSlots:
    __slots__ = ("value",)

    def __init__(self, value: int) -> None:
        self.value = value


class SubUnserializableSlots(UnserializableSlots):
    __slots__ = ()


class FakeORMWithUnserializableSA:
    def __init__(self, item_id: int, name: str) -> None:
        self._sa_instance_state = UnserializableSlots(item_id)
        self._sa_extra = "drop-me"
        self.sa_public = "keep-me"
        self.id = item_id
        self.name = name
        self.created_at = UTC_DT


class FakeORMSerializableSA:
    def __init__(self, item_id: int) -> None:
        self._sa_flag = "sa-value"
        self.id = item_id


class PairIterableObject:
    def __init__(self, pairs: list[tuple[str, Any]]) -> None:
        self._pairs = pairs

    def __iter__(self) -> Iterator[tuple[str, Any]]:
        return iter(self._pairs)


# ---------------------------------------------------------------------------
# 1. Primitives, Subclasses, Custom Encoders & Non-Aliasing
# ---------------------------------------------------------------------------


def test_primitives_and_bool_type_preservation() -> None:
    assert jsonable_encoder("hello") == "hello"
    assert jsonable_encoder(42) == 42
    assert type(jsonable_encoder(42)) is int
    assert jsonable_encoder(3.25) == 3.25
    assert type(jsonable_encoder(3.25)) is float
    assert jsonable_encoder(True) is True
    assert type(jsonable_encoder(True)) is bool
    assert jsonable_encoder(False) is False
    assert type(jsonable_encoder(False)) is bool
    assert jsonable_encoder(None) is None


def test_custom_encoder_overrides_builtin_primitives_and_subclasses() -> None:
    payload = {
        "n": 7,
        "f": 1.2345,
        "s": TaggedStr("hi"),
        "i": TaggedInt(9),
        "nested": [TaggedStr("a"), 2.6789],
    }
    encoded = jsonable_encoder(
        payload,
        custom_encoder={
            float: lambda v: round(v, 2),
            TaggedStr: lambda s: f"<{s}>",
            TaggedInt: lambda n: int(n) * 10,
        },
    )
    assert encoded == {
        "n": 7,
        "f": 1.23,
        "s": "<hi>",
        "i": 90,
        "nested": ["<a>", 2.68],
    }


def test_dict_and_list_return_fresh_non_aliased_containers() -> None:
    original_inner = [1, 2, 3]
    original_dict: dict[str, Any] = {
        "a": 1,
        "nested": {"k": "v"},
        "arr": original_inner,
    }

    encoded = jsonable_encoder(original_dict)
    assert encoded == original_dict
    assert encoded is not original_dict
    assert encoded["nested"] is not original_dict["nested"]
    assert encoded["arr"] is not original_inner

    encoded["a"] = 999
    encoded["nested"]["k"] = "mutated"
    encoded["arr"].append(4)
    assert original_dict == {"a": 1, "nested": {"k": "v"}, "arr": [1, 2, 3]}


# ---------------------------------------------------------------------------
# 2. include / exclude Matrix (Falsy & Nested IncEx Edge Cases)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("empty_include", [[], set(), {}])
def test_empty_include_returns_empty_dict_not_all_keys(empty_include: Any) -> None:
    raw = {"a": 1, "b": 2}
    assert jsonable_encoder(raw, include=empty_include) == {}
    assert jsonable_encoder([raw, {"a": 3, "b": 4}], include=empty_include) == [{}, {}]

    model = ChildModel(keep="k", drop="d")
    assert jsonable_encoder(model, include=empty_include) == {}

    dc = ChildDC(label="x", when=UTC_DT, uid=SAMPLE_UUID, amount=Decimal("2"))
    assert jsonable_encoder(dc, include=empty_include) == {}


@pytest.mark.parametrize("empty_exclude", [[], set(), {}])
def test_empty_exclude_keeps_all_keys(empty_exclude: Any) -> None:
    raw = {"a": 1, "b": 2}
    assert jsonable_encoder(raw, exclude=empty_exclude) == {"a": 1, "b": 2}


def test_include_and_exclude_combined_and_scoping_semantics() -> None:
    raw = {"a": 1, "b": 2, "c": 3}
    assert jsonable_encoder(raw, include={"a", "b"}, exclude={"b"}) == {"a": 1}
    # Runtime also accepts list/tuple iterables and converts them to sets
    list_inc: Any = ["a", "b"]
    list_exc: Any = ["b"]
    tuple_inc: Any = ("a", "b")
    tuple_exc: Any = ("b",)
    assert jsonable_encoder(raw, include=list_inc, exclude=list_exc) == {"a": 1}
    assert jsonable_encoder(raw, include=tuple_inc, exclude=tuple_exc) == {"a": 1}

    # Lists forward include/exclude to items
    assert jsonable_encoder(
        [{"a": 1, "b": 2}, {"a": 3, "b": 4}],
        include={"a"},
    ) == [{"a": 1}, {"a": 3}]

    # Nested dict values do NOT inherit top-level dict include/exclude
    nested = {"outer": {"a": 1, "b": 2}, "other": 9}
    assert jsonable_encoder(nested, include={"outer"}) == {"outer": {"a": 1, "b": 2}}

    # Nested IncEx dict on BaseModel
    parent = ParentModel(
        name="p",
        child=ChildModel(keep="yes", drop="no"),
        items=[ChildModel(keep="i0", drop="d0", secret="s0")],
    )
    assert jsonable_encoder(
        parent,
        include={"name": True, "child": {"keep"}},
    ) == {"name": "p", "child": {"keep": "yes"}}
    assert jsonable_encoder(
        parent,
        include={"items": {0: {"keep"}}},
    ) == {"items": [{"keep": "i0"}]}


# ---------------------------------------------------------------------------
# 3. BaseModel Flags Matrix (exclude_defaults, exclude_unset, exclude_none, by_alias)
# ---------------------------------------------------------------------------


def test_basemodel_nested_flags_and_custom_encoder() -> None:
    child_partial = ChildModel(keep="custom-keep")
    model = ParentModel(
        name="alpha",
        count=1,  # explicitly set, equals default
        optional_note=None,
        child=child_partial,
        items=[ChildModel(keep="item-keep", secret=None)],
        extra_map={"present": 1, "empty": None},
    )

    # exclude_defaults removes fields matching default value (including nested models)
    enc_no_defaults = jsonable_encoder(model, exclude_defaults=True)
    assert "name" in enc_no_defaults
    assert "count" not in enc_no_defaults
    assert "optional_note" not in enc_no_defaults
    assert enc_no_defaults["child"] == {"keep": "custom-keep"}
    assert enc_no_defaults["items"] == [{"keep": "item-keep"}]

    # Nested BaseModel inside dict and list respects exclude_defaults
    assert jsonable_encoder({"m": child_partial}, exclude_defaults=True) == {
        "m": {"keep": "custom-keep"}
    }
    assert jsonable_encoder([child_partial], exclude_defaults=True) == [
        {"keep": "custom-keep"}
    ]

    # exclude_unset keeps explicitly passed `count=1`, drops unset fields
    enc_no_unset = jsonable_encoder(model, exclude_unset=True)
    assert enc_no_unset["count"] == 1
    assert "created_at" not in enc_no_unset
    assert enc_no_unset["child"] == {"keep": "custom-keep"}

    # exclude_none drops None in model AND in plain nested dict fields
    enc_no_none = jsonable_encoder(model, exclude_none=True)
    assert "optional_note" not in enc_no_none
    assert "secret" not in enc_no_none["child"]
    assert enc_no_none["extra_map"] == {"present": 1}

    # by_alias=True vs by_alias=False
    assert "aliasedField" in jsonable_encoder(child_partial, by_alias=True)
    assert "aliased_field" in jsonable_encoder(child_partial, by_alias=False)

    # UTC datetime serialization via Pydantic mode="json" uses 'Z' suffix
    enc_full = jsonable_encoder(model)
    assert enc_full["created_at"] == "2026-06-15T10:30:45Z"
    assert enc_full["uid"] == str(SAMPLE_UUID)
    assert enc_full["color"] == "red"

    # custom_encoder matching a BaseModel class directly (top-level & nested in list/dict)
    assert jsonable_encoder(
        {"item": child_partial},
        custom_encoder={ChildModel: lambda m: f"model:{m.keep}"},
    ) == {"item": "model:custom-keep"}


# ---------------------------------------------------------------------------
# 4. Enum, StrEnum, IntEnum Matrix
# ---------------------------------------------------------------------------


def test_enum_strenum_intenum_and_dict_keys() -> None:
    res_color = jsonable_encoder(ColorEnum.RED)
    assert res_color == "red"
    assert type(res_color) is str

    res_str_enum = jsonable_encoder(RoleStrEnum.ADMIN)
    assert res_str_enum == "admin"
    assert type(res_str_enum) is str

    res_int_enum = jsonable_encoder(PriorityIntEnum.HIGH)
    assert res_int_enum == 10
    assert type(res_int_enum) is int

    # Nested inside dict/list and as dict keys
    nested = {
        RoleStrEnum.ADMIN: [PriorityIntEnum.LOW, PriorityIntEnum.HIGH],
        ColorEnum.GREEN: RoleStrEnum.GUEST,
    }
    encoded = jsonable_encoder(nested)
    assert encoded == {"admin": [1, 10], "green": "guest"}
    assert all(type(k) is str for k in encoded)
    assert all(type(v) is int for v in encoded["admin"])
    assert type(encoded["green"]) is str

    # custom_encoder overrides Enum handling
    assert (
        jsonable_encoder(
            ColorEnum.RED,
            custom_encoder={ColorEnum: lambda c: f"COLOR:{c.name}"},
        )
        == "COLOR:RED"
    )


# ---------------------------------------------------------------------------
# 5. Nested Dataclass Matrix
# ---------------------------------------------------------------------------


def test_nested_dataclass_with_flags_and_custom_encoder() -> None:
    child = ChildDC(
        label="leaf",
        when=UTC_DT,
        uid=SAMPLE_UUID,
        amount=Decimal("12.50"),
        optional=None,
    )
    parent = ParentDC(
        id=7,
        child=child,
        children=[child],
        mapping={"first": child},
        color=ColorEnum.GREEN,
        path=PurePosixPath("/var/data/file.json"),
        model=ChildModel(keep="in-dc"),
    )

    encoded = jsonable_encoder(parent, exclude_none=True)
    assert "_sa_internal" not in encoded
    assert encoded["id"] == 7
    assert encoded["color"] == "green"
    assert encoded["path"] == "/var/data/file.json"
    assert encoded["model"]["keep"] == "in-dc"
    assert encoded["child"] == {
        "label": "leaf",
        "when": UTC_DT.isoformat(),
        "uid": str(SAMPLE_UUID),
        "amount": 12.5,
    }
    assert encoded["children"] == [encoded["child"]]
    assert encoded["mapping"] == {"first": encoded["child"]}

    # sqlalchemy_safe=False keeps _sa_internal
    encoded_unsafe = jsonable_encoder(parent, sqlalchemy_safe=False)
    assert encoded_unsafe["_sa_internal"] == "hidden"

    # custom_encoder applies to nested field types inside dataclasses
    encoded_custom = jsonable_encoder(
        parent,
        custom_encoder={
            datetime.datetime: lambda dt: dt.strftime("%Y/%m/%d"),
            UUID: lambda u: u.hex,
        },
    )
    assert encoded_custom["child"]["when"] == "2026/06/15"
    assert encoded_custom["child"]["uid"] == SAMPLE_UUID.hex

    # custom_encoder matching the outer dataclass itself
    assert (
        jsonable_encoder(parent, custom_encoder={ParentDC: lambda p: f"dc:{p.id}"})
        == "dc:7"
    )


# ---------------------------------------------------------------------------
# 6. Decimal Edge Cases (int vs float, exponents, NaN, +/-Infinity)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("dec_str", "expected_val", "expected_type"),
    [
        ("0", 0, int),
        ("1", 1, int),
        ("-42", -42, int),
        ("1e3", 1000, int),
        ("1.0", 1.0, float),
        ("1.25", 1.25, float),
        ("1e-2", 0.01, float),
    ],
)
def test_decimal_finite_int_vs_float_encoding(
    dec_str: str, expected_val: int | float, expected_type: type[int | float]
) -> None:
    dec = Decimal(dec_str)
    for out in (decimal_encoder(dec), jsonable_encoder(dec)):
        assert out == expected_val
        assert type(out) is expected_type


def test_decimal_non_finite_nan_and_infinities() -> None:
    nan_res = jsonable_encoder(Decimal("NaN"))
    assert type(nan_res) is float
    assert math.isnan(nan_res)

    pos_inf = jsonable_encoder(Decimal("Infinity"))
    assert type(pos_inf) is float
    assert math.isinf(pos_inf) and pos_inf > 0

    neg_inf = jsonable_encoder(Decimal("-Infinity"))
    assert type(neg_inf) is float
    assert math.isinf(neg_inf) and neg_inf < 0

    # custom_encoder overrides Decimal
    assert jsonable_encoder(Decimal("1.50"), custom_encoder={Decimal: str}) == "1.50"


# ---------------------------------------------------------------------------
# 7. PurePath & Path Matrix
# ---------------------------------------------------------------------------


def test_purepath_and_path_encoding() -> None:
    posix = PurePosixPath("/opt/app/config.yaml")
    win = PureWindowsPath("C:\\Users\\demo\\file.txt")
    native = Path("relative/path.txt")

    assert jsonable_encoder(posix) == "/opt/app/config.yaml"
    assert jsonable_encoder(win) == "C:\\Users\\demo\\file.txt"
    assert jsonable_encoder(native) == str(native)

    assert (
        jsonable_encoder(
            posix,
            custom_encoder={PurePath: lambda p: f"p:{p.as_posix()}"},
        )
        == "p:/opt/app/config.yaml"
    )


# ---------------------------------------------------------------------------
# 8. SQLAlchemy _sa* Safety Matrix
# ---------------------------------------------------------------------------


def test_sqlalchemy_safe_dict_and_custom_orm_objects() -> None:
    mixed_dict: dict[Any, Any] = {
        1: "int-key",
        "_sa_instance_state": UnserializableSlots(1),
        "_sa_other": "drop",
        "sa_valid": "keep",
        "nested": {"_sa_deep": "drop-deep", "ok": True},
    }
    safe = jsonable_encoder(mixed_dict, sqlalchemy_safe=True)
    assert safe == {1: "int-key", "sa_valid": "keep", "nested": {"ok": True}}

    # ORM object with unserializable _sa_instance_state succeeds when sqlalchemy_safe=True
    orm_obj = FakeORMWithUnserializableSA(item_id=11, name="widget")
    encoded_orm = jsonable_encoder(orm_obj, sqlalchemy_safe=True)
    assert encoded_orm == {
        "sa_public": "keep-me",
        "id": 11,
        "name": "widget",
        "created_at": UTC_DT.isoformat(),
    }

    # With sqlalchemy_safe=False, serializable _sa* attributes are preserved
    orm_serializable = FakeORMSerializableSA(item_id=12)
    assert jsonable_encoder(orm_serializable, sqlalchemy_safe=False) == {
        "_sa_flag": "sa-value",
        "id": 12,
    }
    # And unserializable _sa_instance_state raises ValueError when sqlalchemy_safe=False
    with pytest.raises(ValueError):
        jsonable_encoder(orm_obj, sqlalchemy_safe=False)


# ---------------------------------------------------------------------------
# 9. Built-in ENCODERS_BY_TYPE, Containers & Non-String Dict Keys
# ---------------------------------------------------------------------------


def test_builtin_encoders_containers_and_non_string_dict_keys() -> None:
    payload: dict[str, Any] = {
        "bytes": b"utf8-text",
        "date": datetime.date(2026, 6, 15),
        "datetime": UTC_DT,
        "time": datetime.time(10, 30, 45),
        "timedelta": datetime.timedelta(minutes=2, seconds=30),
        "uuid": SAMPLE_UUID,
        "ipv4": ipaddress.IPv4Address("192.0.2.1"),
        "ipv4_if": ipaddress.IPv4Interface("192.0.2.1/24"),
        "ipv4_net": ipaddress.IPv4Network("192.0.2.0/24"),
        "ipv6": ipaddress.IPv6Address("2001:db8::1"),
        "ipv6_if": ipaddress.IPv6Interface("2001:db8::1/64"),
        "ipv6_net": ipaddress.IPv6Network("2001:db8::/64"),
        "pattern": re.compile(r"^[a-z]+\d+$"),
        "secret_str": SecretStr("top-secret"),
        "secret_bytes": SecretBytes(b"raw-secret"),
        "url": AnyUrl("https://example.com/api"),
        "email": NameEmail("Ada", "ada@example.com"),
        "undefined": PydanticUndefined,
        "tuple": (1, 2),
        "deque": deque(["x", "y"]),
        "generator": (i * 2 for i in range(3)),
        "frozenset": frozenset(["only"]),
        "set": {"single"},
    }
    encoded = jsonable_encoder(payload)
    assert encoded["bytes"] == "utf8-text"
    assert encoded["date"] == "2026-06-15"
    assert encoded["datetime"] == UTC_DT.isoformat()
    assert encoded["time"] == "10:30:45"
    assert encoded["timedelta"] == 150.0
    assert encoded["uuid"] == str(SAMPLE_UUID)
    assert encoded["ipv4"] == "192.0.2.1"
    assert encoded["ipv4_if"] == "192.0.2.1/24"
    assert encoded["ipv4_net"] == "192.0.2.0/24"
    assert encoded["ipv6"] == "2001:db8::1"
    assert encoded["ipv6_if"] == "2001:db8::1/64"
    assert encoded["ipv6_net"] == "2001:db8::/64"
    assert encoded["pattern"] == r"^[a-z]+\d+$"
    assert encoded["secret_str"] == "**********"
    assert encoded["secret_bytes"] == "b'**********'"
    assert encoded["url"] == "https://example.com/api"
    assert encoded["email"] == "Ada <ada@example.com>"
    assert encoded["undefined"] is None
    assert encoded["tuple"] == [1, 2]
    assert encoded["deque"] == ["x", "y"]
    assert encoded["generator"] == [0, 2, 4]
    assert encoded["frozenset"] == ["only"]
    assert encoded["set"] == ["single"]

    # Non-string dict keys encoded recursively
    key_map: dict[Any, str] = {
        SAMPLE_UUID: "u",
        datetime.date(2026, 6, 15): "d",
        ColorEnum.RED: "c",
        PurePosixPath("/k"): "p",
    }
    assert jsonable_encoder(key_map) == {
        str(SAMPLE_UUID): "u",
        "2026-06-15": "d",
        "red": "c",
        "/k": "p",
    }


# ---------------------------------------------------------------------------
# 10. Fallback Objects & Unserializable Error Semantics
# ---------------------------------------------------------------------------


def test_pair_iterable_and_unserializable_error_semantics() -> None:
    pair_obj = PairIterableObject([("a", 1), ("when", UTC_DT)])
    assert jsonable_encoder(pair_obj) == {"a": 1, "when": UTC_DT.isoformat()}

    # Unserializable __slots__ object raises ValueError([TypeError, TypeError])
    bad = UnserializableSlots(99)
    with pytest.raises(ValueError) as exc_info:
        jsonable_encoder(bad)
    errors = exc_info.value.args[0]
    assert isinstance(errors, list)
    assert len(errors) == 2
    assert all(isinstance(err, TypeError) for err in errors)

    # custom_encoder rescues both exact type and subclass via isinstance check
    assert jsonable_encoder(
        [bad, SubUnserializableSlots(100)],
        custom_encoder={UnserializableSlots: lambda o: {"v": o.value}},
    ) == [{"v": 99}, {"v": 100}]


# ---------------------------------------------------------------------------
# 11. PR #2 Regression Tests (Dataclass, Enum, BaseModel, Thread Safety)
# ---------------------------------------------------------------------------


class NonPrimitiveEnum(Enum):
    DAY = datetime.date(2026, 6, 15)
    UID = SAMPLE_UUID
    AMOUNT = Decimal("42.50")
    LOC = PurePosixPath("/opt/data")
    MODEL = ChildModel(keep="from-enum")


@dataclasses.dataclass
class DataclassWithLock:
    name: str
    lock: Any
    child: ChildDC


class SimpleUserModel(BaseModel):
    a: int
    name: str


def test_dataclass_class_object_raises_value_error_not_assertion_error() -> None:
    # Passing a dataclass class (not an instance) must NOT hit AssertionError
    with pytest.raises(ValueError):
        jsonable_encoder(ChildDC)

    assert (
        jsonable_encoder(
            ChildDC,
            custom_encoder={type: lambda cls: f"type:{cls.__name__}"},
        )
        == "type:ChildDC"
    )


def test_nested_dataclass_custom_encoder_and_non_deepcopyable_lock() -> None:
    lock_obj = threading.Lock()
    child = ChildDC(
        label="nested-leaf",
        when=UTC_DT,
        uid=SAMPLE_UUID,
        amount=Decimal("5.0"),
    )
    wrapper = DataclassWithLock(name="guarded", lock=lock_obj, child=child)

    # Excluding non-deepcopyable lock must succeed (asdict() previously crashed via deepcopy)
    encoded_excluded = jsonable_encoder(wrapper, exclude={"lock"})
    assert encoded_excluded == {
        "name": "guarded",
        "child": {
            "label": "nested-leaf",
            "when": UTC_DT.isoformat(),
            "uid": str(SAMPLE_UUID),
            "amount": 5.0,
            "optional": None,
        },
    }

    # custom_encoder matches BOTH non-deepcopyable lock AND nested ChildDC
    encoded_custom = jsonable_encoder(
        wrapper,
        custom_encoder={
            type(lock_obj): lambda _: "<lock>",
            ChildDC: lambda c: f"child:{c.label}",
        },
    )
    assert encoded_custom == {
        "name": "guarded",
        "lock": "<lock>",
        "child": "child:nested-leaf",
    }


def test_non_primitive_enum_value_recursive_encoding() -> None:
    assert jsonable_encoder(NonPrimitiveEnum.DAY) == "2026-06-15"
    assert jsonable_encoder(NonPrimitiveEnum.UID) == str(SAMPLE_UUID)
    assert jsonable_encoder(NonPrimitiveEnum.AMOUNT) == 42.5
    assert jsonable_encoder(NonPrimitiveEnum.LOC) == "/opt/data"
    assert jsonable_encoder(NonPrimitiveEnum.MODEL) == {
        "keep": "from-enum",
        "drop": "default-drop",
        "secret": None,
        "aliasedField": "alias-default",
    }

    # custom_encoder applies when recursively encoding Enum.value
    assert (
        jsonable_encoder(
            NonPrimitiveEnum.DAY,
            custom_encoder={datetime.date: lambda d: d.strftime("%Y%m%d")},
        )
        == "20260615"
    )


def test_basemodel_not_hijacked_by_dict_or_str_custom_encoder() -> None:
    # Upstream FastAPI does NOT forward custom_encoder after BaseModel.model_dump(mode="json"),
    # ensuring custom_encoder={dict: ..., str: ...} cannot hijack models or corrupt keys.
    user = SimpleUserModel(a=1, name="alice")
    encoded = jsonable_encoder(
        user,
        custom_encoder={dict: lambda _: "HIJACKED", str: str.upper},
    )
    assert encoded == {"a": 1, "name": "alice"}

    # Direct BaseModel type match in custom_encoder still intercepts the model itself
    assert (
        jsonable_encoder(
            user,
            custom_encoder={SimpleUserModel: lambda m: f"{m.name}:{m.a}"},
        )
        == "alice:1"
    )


def test_concurrent_multithreaded_orm_and_container_encoding() -> None:
    child = ChildDC(
        label="mt-leaf",
        when=UTC_DT,
        uid=SAMPLE_UUID,
        amount=Decimal("9.25"),
    )
    payload: dict[str, Any] = {
        "orm": [FakeORMWithUnserializableSA(i, f"n-{i}") for i in range(10)],
        "models": [SimpleUserModel(a=i, name=f"u-{i}") for i in range(10)],
        "dc": child,
        "enum": NonPrimitiveEnum.UID,
    }
    expected = jsonable_encoder(payload)

    def _encode_once(_: int) -> Any:
        return jsonable_encoder(payload)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_encode_once, range(24)))

    assert len(results) == 24
    assert all(res == expected for res in results)
