"""Exhaustive byte-for-byte + exact-type differential test suite for ``jsonable_encoder``.

Compares the optimized ``fastapi.encoders.jsonable_encoder`` against the verbatim
unmodified ``05e6df7`` upstream implementation across all supported Python, stdlib,
Pydantic v2, dataclass, custom-encoder, container, and flag-combination matrices.
"""

import dataclasses
import datetime
import ipaddress
import itertools
import json
import math
import re
import threading
from collections import OrderedDict, deque
from collections.abc import Callable, Iterator
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from types import GeneratorType
from typing import Any, NamedTuple
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest
from fastapi._compat import Url, is_pydantic_v1_model_instance
from fastapi.encoders import (
    ENCODERS_BY_TYPE,
    encoders_by_class_tuples,
    jsonable_encoder,
)
from fastapi.exceptions import PydanticV1NotSupportedError
from pydantic import (
    AliasChoices,
    AnyUrl,
    BaseModel,
    ConfigDict,
    Field,
    NameEmail,
    SecretBytes,
    SecretStr,
    field_serializer,
)
from pydantic_core import (
    PydanticSerializationError,
    PydanticUndefined,
    PydanticUndefinedType,
)

# ---------------------------------------------------------------------------
# Verbatim ``05e6df7`` upstream ``jsonable_encoder`` reference implementation
# ---------------------------------------------------------------------------


def _legacy_jsonable_encoder(
    obj: Any,
    include: Any = None,
    exclude: Any = None,
    by_alias: bool = True,
    exclude_unset: bool = False,
    exclude_defaults: bool = False,
    exclude_none: bool = False,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None = None,
    sqlalchemy_safe: bool = True,
) -> Any:
    custom_encoder = custom_encoder or {}
    if custom_encoder:
        if type(obj) in custom_encoder:
            return custom_encoder[type(obj)](obj)
        else:
            for encoder_type, encoder_instance in custom_encoder.items():
                if isinstance(obj, encoder_type):
                    return encoder_instance(obj)
    if include is not None and not isinstance(include, (set, dict)):
        include = set(include)
    if exclude is not None and not isinstance(exclude, (set, dict)):
        exclude = set(exclude)
    if isinstance(obj, BaseModel):
        obj_dict = obj.model_dump(
            mode="json",
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_none=exclude_none,
            exclude_defaults=exclude_defaults,
        )
        return _legacy_jsonable_encoder(
            obj_dict,
            exclude_none=exclude_none,
            exclude_defaults=exclude_defaults,
            sqlalchemy_safe=sqlalchemy_safe,
        )
    if dataclasses.is_dataclass(obj):
        assert not isinstance(obj, type)
        obj_dict = dataclasses.asdict(obj)
        return _legacy_jsonable_encoder(
            obj_dict,
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            exclude_none=exclude_none,
            custom_encoder=custom_encoder,
            sqlalchemy_safe=sqlalchemy_safe,
        )
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, PurePath):
        return str(obj)
    if isinstance(obj, (str, int, float, type(None))):
        return obj
    if isinstance(obj, PydanticUndefinedType):
        return None
    if isinstance(obj, dict):
        encoded_dict: dict[Any, Any] = {}
        allowed_keys = set(obj.keys())
        if include is not None:
            allowed_keys &= set(include)
        if exclude is not None:
            allowed_keys -= set(exclude)
        for key, value in obj.items():
            if (
                (
                    not sqlalchemy_safe
                    or (not isinstance(key, str))
                    or (not key.startswith("_sa"))
                )
                and (value is not None or not exclude_none)
                and key in allowed_keys
            ):
                encoded_key = _legacy_jsonable_encoder(
                    key,
                    by_alias=by_alias,
                    exclude_unset=exclude_unset,
                    exclude_defaults=exclude_defaults,
                    exclude_none=exclude_none,
                    custom_encoder=custom_encoder,
                    sqlalchemy_safe=sqlalchemy_safe,
                )
                encoded_value = _legacy_jsonable_encoder(
                    value,
                    by_alias=by_alias,
                    exclude_unset=exclude_unset,
                    exclude_defaults=exclude_defaults,
                    exclude_none=exclude_none,
                    custom_encoder=custom_encoder,
                    sqlalchemy_safe=sqlalchemy_safe,
                )
                encoded_dict[encoded_key] = encoded_value
        return encoded_dict
    if isinstance(obj, (list, set, frozenset, GeneratorType, tuple, deque)):
        encoded_list = []
        for item in obj:
            encoded_list.append(
                _legacy_jsonable_encoder(
                    item,
                    include=include,
                    exclude=exclude,
                    by_alias=by_alias,
                    exclude_unset=exclude_unset,
                    exclude_defaults=exclude_defaults,
                    exclude_none=exclude_none,
                    custom_encoder=custom_encoder,
                    sqlalchemy_safe=sqlalchemy_safe,
                )
            )
        return encoded_list

    if type(obj) in ENCODERS_BY_TYPE:
        return ENCODERS_BY_TYPE[type(obj)](obj)
    for encoder, classes_tuple in encoders_by_class_tuples.items():
        if isinstance(obj, classes_tuple):
            return encoder(obj)
    if is_pydantic_v1_model_instance(obj):
        raise PydanticV1NotSupportedError(
            "pydantic.v1 models are no longer supported by FastAPI."
            f" Please update the model {obj!r}."
        )
    try:
        data = dict(obj)
    except Exception as e:
        errors: list[Exception] = []
        errors.append(e)
        try:
            data = vars(obj)
        except Exception as e:
            errors.append(e)
            raise ValueError(errors) from e
    return _legacy_jsonable_encoder(
        data,
        include=include,
        exclude=exclude,
        by_alias=by_alias,
        exclude_unset=exclude_unset,
        exclude_defaults=exclude_defaults,
        exclude_none=exclude_none,
        custom_encoder=custom_encoder,
        sqlalchemy_safe=sqlalchemy_safe,
    )


# ---------------------------------------------------------------------------
# Strict Recursive Exact-Type + Byte-for-Byte Differential Oracle
# ---------------------------------------------------------------------------


def assert_exact_deep_equal(new_val: Any, old_val: Any, path: str = "$") -> None:
    assert type(new_val) is type(old_val), (
        f"Type mismatch at {path}: new={type(new_val).__name__}({new_val!r}) "
        f"!= old={type(old_val).__name__}({old_val!r})"
    )
    if isinstance(new_val, float):
        if math.isnan(new_val) or math.isnan(old_val):
            assert math.isnan(new_val) and math.isnan(old_val), (
                f"NaN mismatch at {path}: new={new_val!r}, old={old_val!r}"
            )
        else:
            assert new_val == old_val, (
                f"Float mismatch at {path}: new={new_val!r} != old={old_val!r}"
            )
            if new_val == 0.0:
                assert math.copysign(1.0, new_val) == math.copysign(1.0, old_val), (
                    f"Signed-zero mismatch at {path}: new={new_val!r} != old={old_val!r}"
                )
    elif isinstance(new_val, dict):
        new_keys = list(new_val.keys())
        old_keys = list(old_val.keys())
        assert len(new_keys) == len(old_keys), (
            f"Dict length mismatch at {path}: {new_keys!r} vs {old_keys!r}"
        )
        for nk, ok in zip(new_keys, old_keys, strict=True):
            assert_exact_deep_equal(nk, ok, f"{path}.<key>")
            assert_exact_deep_equal(new_val[nk], old_val[ok], f"{path}[{nk!r}]")
    elif isinstance(new_val, list):
        assert len(new_val) == len(old_val), (
            f"List length mismatch at {path}: {len(new_val)} vs {len(old_val)}"
        )
        for idx, (ni, oi) in enumerate(zip(new_val, old_val, strict=True)):
            assert_exact_deep_equal(ni, oi, f"{path}[{idx}]")
    else:
        assert new_val == old_val, (
            f"Value mismatch at {path}: new={new_val!r} != old={old_val!r}"
        )


def assert_differential_equivalent(
    obj_or_factory: Any,
    *,
    is_factory: bool = False,
    sort_json_keys: bool = True,
    **kwargs: Any,
) -> Any:
    arg_new = obj_or_factory() if is_factory else obj_or_factory
    arg_old = obj_or_factory() if is_factory else obj_or_factory

    new_val = jsonable_encoder(arg_new, **kwargs)
    old_val = _legacy_jsonable_encoder(arg_old, **kwargs)

    assert_exact_deep_equal(new_val, old_val)

    new_bytes = json.dumps(new_val, sort_keys=sort_json_keys, allow_nan=True).encode(
        "utf-8"
    )
    old_bytes = json.dumps(old_val, sort_keys=sort_json_keys, allow_nan=True).encode(
        "utf-8"
    )
    assert new_bytes == old_bytes, (
        f"JSON bytes diverged:\nnew={new_bytes!r}\nold={old_bytes!r}"
    )
    return new_val


# ---------------------------------------------------------------------------
# Shared Differential Fixtures & Types
# ---------------------------------------------------------------------------

TZ_UTC = datetime.UTC
TZ_PLUS_8 = datetime.timezone(datetime.timedelta(hours=8))
TZ_MINUS_530 = datetime.timezone(datetime.timedelta(hours=-5, minutes=-30))
try:
    TZ_NY: datetime.tzinfo = ZoneInfo("America/New_York")
except Exception:
    TZ_NY = datetime.timezone(datetime.timedelta(hours=-4))

SAMPLE_UUID = UUID("12345678-1234-5678-1234-567812345678")


class PlainEnum(Enum):
    ALPHA = "alpha"
    NUM = 42


class MyStrEnum(StrEnum):
    READ = "read"
    WRITE = "write"


class MyIntEnum(IntEnum):
    ZERO = 0
    SEVEN = 7


class SubStr(str):
    pass


class SubInt(int):
    pass


class CustomBase:
    def __init__(self, label: str) -> None:
        self.label = label


class CustomDerived(CustomBase):
    def __init__(self, label: str, weight: int) -> None:
        super().__init__(label)
        self.weight = weight


class PointTuple(NamedTuple):
    x: int
    y: Decimal
    when: datetime.date


class PlainORM:
    def __init__(self, oid: int, name: str) -> None:
        self._sa_instance_state = object()
        self._sa_meta = "internal"
        self.sa_public = "visible"
        self.id = oid
        self.name = name
        self.created_at = datetime.datetime(2026, 3, 1, 9, 15, tzinfo=TZ_PLUS_8)


class PairIterable:
    def __init__(self, pairs: list[tuple[Any, Any]]) -> None:
        self._pairs = pairs

    def __iter__(self) -> Iterator[tuple[Any, Any]]:
        return iter(self._pairs)


class NestedLeafModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    keep: str = Field(default="leaf-default", alias="keepAlias")
    drop: str | None = None
    code: str = Field(
        default="c0",
        validation_alias=AliasChoices("c", "code"),
        serialization_alias="serCode",
    )


class RichAliasModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str = Field(alias="displayName")
    count: int = 1
    secret: str | None = None
    tag: str = Field(
        default="def-tag",
        validation_alias=AliasChoices("t", "tag"),
        serialization_alias="outTag",
    )
    when: datetime.datetime = datetime.datetime(2026, 5, 10, 14, 20, tzinfo=TZ_UTC)
    amount: Decimal = Decimal("12.50")
    role: MyStrEnum = MyStrEnum.READ
    priority: MyIntEnum = MyIntEnum.SEVEN
    nested: NestedLeafModel = Field(default_factory=NestedLeafModel)
    extra_dict: dict[str, Any] = Field(default_factory=dict)


class ArbitraryPayloadModel(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    title: str
    custom: CustomBase | None = None
    raw_any: Any = None

    @field_serializer("custom")
    def _ser_custom(self, v: CustomBase | None) -> dict[str, str] | None:
        return {"label": v.label} if v is not None else None


@dataclasses.dataclass
class FlatDC:
    title: str
    count: int = 2
    note: str | None = None
    when: datetime.datetime = datetime.datetime(2026, 2, 2, 8, 0, tzinfo=TZ_MINUS_530)
    uid: UUID = SAMPLE_UUID
    amount: Decimal = Decimal("3.50")
    status: PlainEnum = PlainEnum.ALPHA


@dataclasses.dataclass
class NestedDC:
    id: int
    flat: FlatDC
    items: list[FlatDC]
    model: NestedLeafModel
    _sa_tag: str = "hidden"


# ---------------------------------------------------------------------------
# 1. Temporal, Decimal, Enum & Stdlib/Pydantic Type Differential Tests
# ---------------------------------------------------------------------------


def test_differential_datetimes_dates_times_and_timedeltas() -> None:
    payload = {
        "naive_dt": datetime.datetime(2026, 6, 15, 10, 30, 45, 123456),
        "utc_dt": datetime.datetime(2026, 6, 15, 10, 30, 45, tzinfo=TZ_UTC),
        "plus8_dt": datetime.datetime(2026, 6, 15, 18, 30, 45, tzinfo=TZ_PLUS_8),
        "minus530_dt": datetime.datetime(2026, 6, 15, 5, 0, 0, tzinfo=TZ_MINUS_530),
        "ny_dt": datetime.datetime(2026, 7, 4, 12, 0, 0, tzinfo=TZ_NY),
        "date": datetime.date(2026, 6, 15),
        "naive_time": datetime.time(23, 59, 59, 500),
        "utc_time": datetime.time(8, 15, 0, tzinfo=TZ_UTC),
        "plus8_time": datetime.time(8, 15, 0, tzinfo=TZ_PLUS_8),
        "td_pos": datetime.timedelta(
            days=1, hours=2, minutes=3, seconds=4, microseconds=500
        ),
        "td_neg": datetime.timedelta(seconds=-42.5),
        "td_zero": datetime.timedelta(0),
    }
    assert_differential_equivalent(payload)


@pytest.mark.parametrize(
    "dec_str",
    [
        "0",
        "-0",
        "1",
        "-42",
        "1e3",
        "1.0",
        "1.25",
        "0.0001",
        "-0.0",
        "NaN",
        "Infinity",
        "-Infinity",
    ],
)
def test_differential_decimals(dec_str: str) -> None:
    dec = Decimal(dec_str)
    assert_differential_equivalent(dec)
    assert_differential_equivalent({"d": dec, "arr": [dec]})


def test_differential_enums_as_values_items_keys_and_models() -> None:
    payload: dict[Any, Any] = {
        "plain_str": PlainEnum.ALPHA,
        "plain_int": PlainEnum.NUM,
        "str_enum": MyStrEnum.WRITE,
        "int_enum": MyIntEnum.SEVEN,
        "list": [PlainEnum.ALPHA, MyStrEnum.READ, MyIntEnum.ZERO],
        "keyed": {
            PlainEnum.ALPHA: 1,
            MyStrEnum.WRITE: 2,
            MyIntEnum.SEVEN: 3,
        },
        "model": RichAliasModel(name="enum-user", role=MyStrEnum.WRITE),
    }
    # Mixed str/int dict keys inside "keyed" -> verify order-preserving bytes
    assert_differential_equivalent(payload, sort_json_keys=False)


def test_differential_stdlib_and_pydantic_special_types() -> None:
    payload = {
        "uuid": SAMPLE_UUID,
        "path": Path("a/b/c.txt"),
        "posix_path": PurePosixPath("/etc/hosts"),
        "win_path": PureWindowsPath("C:\\temp\\out.bin"),
        "bytes": b"hello-utf8",
        "ipv4": ipaddress.IPv4Address("192.0.2.10"),
        "ipv4_if": ipaddress.IPv4Interface("192.0.2.10/24"),
        "ipv4_net": ipaddress.IPv4Network("192.0.2.0/24"),
        "ipv6": ipaddress.IPv6Address("2001:db8::42"),
        "ipv6_if": ipaddress.IPv6Interface("2001:db8::42/64"),
        "ipv6_net": ipaddress.IPv6Network("2001:db8::/64"),
        "pattern": re.compile(r"^[a-z0-9_-]+$"),
        "secret_str": SecretStr("hidden-str"),
        "secret_bytes": SecretBytes(b"hidden-bytes"),
        "any_url": AnyUrl("https://fastapi.tiangolo.com/docs?q=1"),
        "compat_url": Url("https://example.org/items/1"),
        "name_email": NameEmail("Grace Hopper", "grace@example.org"),
        "undefined": PydanticUndefined,
    }
    assert_differential_equivalent(payload)


# ---------------------------------------------------------------------------
# 2. Dataclass Differential Tests (Flat & Nested)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("exclude_none", [False, True])
@pytest.mark.parametrize("sqlalchemy_safe", [True, False])
@pytest.mark.parametrize("include", [None, {"id", "flat"}, []])
@pytest.mark.parametrize("exclude", [None, {"items"}, []])
def test_differential_dataclasses(
    exclude_none: bool,
    sqlalchemy_safe: bool,
    include: Any,
    exclude: Any,
) -> None:
    flat_1 = FlatDC(title="one", note=None)
    flat_2 = FlatDC(title="two", count=5, note="present")
    nested = NestedDC(
        id=9,
        flat=flat_1,
        items=[flat_1, flat_2],
        model=NestedLeafModel(keep="custom", drop=None),
    )
    assert_differential_equivalent(
        flat_1,
        exclude_none=exclude_none,
        sqlalchemy_safe=sqlalchemy_safe,
    )
    assert_differential_equivalent(
        nested,
        include=include,
        exclude=exclude,
        exclude_none=exclude_none,
        sqlalchemy_safe=sqlalchemy_safe,
    )


# ---------------------------------------------------------------------------
# 3. Pydantic BaseModel Full Cartesian Flag & Include/Exclude Matrix
# ---------------------------------------------------------------------------


def test_differential_basemodel_cartesian_flags_matrix() -> None:
    model = RichAliasModel(
        displayName="Alice",
        count=1,  # explicitly set to default value
        secret=None,
        nested=NestedLeafModel(keep="leaf-set", drop=None),
        extra_dict={"_sa_internal": "drop-if-safe", "k": "v", "empty": None},
    )

    for (
        by_alias,
        exclude_none,
        exclude_unset,
        exclude_defaults,
        sqlalchemy_safe,
    ) in itertools.product(
        (True, False),
        (True, False),
        (True, False),
        (True, False),
        (True, False),
    ):
        assert_differential_equivalent(
            model,
            by_alias=by_alias,
            exclude_none=exclude_none,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            sqlalchemy_safe=sqlalchemy_safe,
        )


@pytest.mark.parametrize(
    "include",
    [
        None,
        {"name", "nested"},
        {"name": True, "nested": {"keep"}},
        ["name", "count"],
        [],
        {},
    ],
)
@pytest.mark.parametrize(
    "exclude",
    [
        None,
        {"secret"},
        {"nested": {"drop"}},
        ["secret", "when"],
        [],
        {},
    ],
)
@pytest.mark.parametrize("by_alias", [True, False])
def test_differential_basemodel_include_exclude_matrix(
    include: Any,
    exclude: Any,
    by_alias: bool,
) -> None:
    model = RichAliasModel(
        displayName="Bob",
        count=7,
        secret="top",
        tag="custom-tag",
        nested=NestedLeafModel(keep="yes", drop="no", code="c9"),
        extra_dict={"a": 1, "_sa_x": 2},
    )
    assert_differential_equivalent(
        model,
        include=include,
        exclude=exclude,
        by_alias=by_alias,
    )


def test_differential_basemodel_arbitrary_types_allowed() -> None:
    # Arbitrary CustomBase with field_serializer dumps cleanly and identically in both
    model_ok = ArbitraryPayloadModel(
        title="arb-ok",
        custom=CustomBase("serialized-custom"),
        raw_any=Path("a/b/c.txt"),
    )
    assert_differential_equivalent(model_ok, sqlalchemy_safe=True)

    # Arbitrary non-Pydantic PlainORM raises identical PydanticSerializationError in both
    model_orm = ArbitraryPayloadModel(
        title="arb-orm", raw_any=PlainORM(3, "orm-in-model")
    )
    with pytest.raises(PydanticSerializationError):
        _legacy_jsonable_encoder(model_orm, sqlalchemy_safe=True)
    with pytest.raises(PydanticSerializationError):
        jsonable_encoder(model_orm, sqlalchemy_safe=True)


# ---------------------------------------------------------------------------
# 4. custom_encoder Differential Matrix
# ---------------------------------------------------------------------------


def test_differential_custom_encoder_matrix() -> None:
    dt = datetime.datetime(2026, 8, 20, 11, 0, tzinfo=TZ_UTC)
    dec = Decimal("19.95")
    model = RichAliasModel(displayName="Carol", when=dt, amount=dec)
    flat_dc = FlatDC(title="dc", when=dt, amount=dec)

    cases: list[tuple[Any, dict[Any, Callable[[Any], Any]]]] = [
        # Exact type match & base-class isinstance match
        (
            [CustomBase("b"), CustomDerived("d", 5)],
            {CustomBase: lambda o: f"base:{o.label}"},
        ),
        (
            [CustomBase("b"), CustomDerived("d", 5)],
            {
                CustomDerived: lambda o: f"derived:{o.label}:{o.weight}",
                CustomBase: lambda o: f"base:{o.label}",
            },
        ),
        # Built-in {dict: ...}, {str: ...}, {int: ...}
        ({"x": 1, "y": "hi"}, {dict: lambda d: f"dict-len:{len(d)}"}),
        ({"x": 1, "y": "hi", "arr": ["a", "b"]}, {str: str.upper}),
        ({"x": 1, "y": True, "arr": [2, 3]}, {int: lambda n: n * 100}),
        # BaseModel is NOT hijacked by {dict: ...} or key-corrupted by {str: ...}
        (model, {dict: lambda _: "HIJACKED", str: str.upper}),
        # Direct BaseModel match intercepts model itself
        ({"m": model}, {RichAliasModel: lambda m: f"model:{m.name}"}),
        # datetime, Decimal, Enum overrides across containers and dataclasses
        (
            {"dt": dt, "dc": flat_dc},
            {datetime.datetime: lambda d: d.strftime("%Y%m%d")},
        ),
        ({"dec": dec, "dc": flat_dc}, {Decimal: lambda d: f"USD:{d}"}),
        (
            {"e": PlainEnum.ALPHA, "se": MyStrEnum.WRITE, "ie": MyIntEnum.SEVEN},
            {Enum: lambda e: f"ENUM:{e.name}"},
        ),
    ]

    for obj, custom_enc in cases:
        assert_differential_equivalent(obj, custom_encoder=custom_enc)


# ---------------------------------------------------------------------------
# 5. Deep Nested Heterogeneous Containers Differential Test
# ---------------------------------------------------------------------------


def test_differential_deep_heterogeneous_containers() -> None:
    shared_set = {"only-in-set"}
    shared_frozenset = frozenset(["only-in-frozenset"])

    def _make_payload() -> dict[str, Any]:
        return {
            "bools": [True, False, None, 0, 1, -0.0, 0.0, 1.5],
            "subclasses": [SubStr("sub-s"), SubInt(12)],
            "ordered": OrderedDict([("z", 1), ("a", 2), ("m", 3)]),
            "deque": deque([1, Decimal("2.5"), MyStrEnum.READ]),
            "tuple": (SAMPLE_UUID, PurePosixPath("/p"), b"raw"),
            "named_tuple": PointTuple(
                x=4, y=Decimal("7.5"), when=datetime.date(2026, 1, 2)
            ),
            "set": shared_set,
            "frozenset": shared_frozenset,
            "generator": ({"idx": i, "val": Decimal(str(i))} for i in range(4)),
            "pairs": PairIterable([("k1", 10), ("k2", datetime.date(2026, 4, 5))]),
            "orm": PlainORM(99, "deep-orm"),
            "_sa_root": "should-be-filtered-when-safe",
            "sa_not_filtered": "kept",
            "deep": {
                "level2": [
                    {
                        "dc": FlatDC(title="deep-dc"),
                        "model": NestedLeafModel(keep="deep-model"),
                        "_sa_nested": "filtered",
                    }
                ]
            },
        }

    for sqlalchemy_safe, exclude_none in itertools.product(
        (True, False), (True, False)
    ):
        # When sqlalchemy_safe=False, PlainORM._sa_instance_state is unserializable,
        # so test sqlalchemy_safe=False on a variant without the unserializable marker.
        if sqlalchemy_safe:
            assert_differential_equivalent(
                _make_payload,
                is_factory=True,
                sqlalchemy_safe=True,
                exclude_none=exclude_none,
            )
        else:

            def _make_safe_for_unsafe_flag() -> dict[str, Any]:
                d = _make_payload()
                d.pop("orm")
                return d

            assert_differential_equivalent(
                _make_safe_for_unsafe_flag,
                is_factory=True,
                sqlalchemy_safe=False,
                exclude_none=exclude_none,
            )


# ---------------------------------------------------------------------------
# 6. Explicit Documentation of the 3 Deliberate PR #2 Bug Fixes vs 05e6df7
# ---------------------------------------------------------------------------


def test_deliberate_pr2_improvements_over_05e6df7() -> None:
    # 1. Dataclass class object: 05e6df7 crashed with AssertionError; PR #2 raises ValueError
    with pytest.raises(AssertionError):
        _legacy_jsonable_encoder(FlatDC)
    with pytest.raises(ValueError):
        jsonable_encoder(FlatDC)

    # 2. Non-deepcopyable field (threading.Lock) + nested dataclass custom_encoder:
    #    05e6df7 crashed inside dataclasses.asdict()'s copy.deepcopy; PR #2 succeeds cleanly
    @dataclasses.dataclass
    class GuardedDC:
        name: str
        lock: Any
        inner: FlatDC

    lock = threading.Lock()
    guarded = GuardedDC(name="g", lock=lock, inner=FlatDC(title="inner"))
    with pytest.raises(TypeError):
        _legacy_jsonable_encoder(guarded, exclude={"lock"})
    assert jsonable_encoder(guarded, exclude={"lock"})["name"] == "g"
    assert jsonable_encoder(
        guarded,
        custom_encoder={
            type(lock): lambda _: "<lock>",
            FlatDC: lambda d: f"flat:{d.title}",
        },
    ) == {"name": "g", "lock": "<lock>", "inner": "flat:inner"}

    # 3. Non-primitive Enum.value: 05e6df7 leaked raw non-JSON Python objects;
    #    PR #2 recursively encodes Enum.value to JSON-compatible output
    class RichValEnum(Enum):
        DATE = datetime.date(2026, 6, 15)
        PATH = PurePosixPath("/srv/app")
        MODEL = NestedLeafModel(keep="enum-leaf")

    assert isinstance(_legacy_jsonable_encoder(RichValEnum.DATE), datetime.date)
    assert jsonable_encoder(RichValEnum.DATE) == "2026-06-15"
    assert isinstance(_legacy_jsonable_encoder(RichValEnum.PATH), PurePosixPath)
    assert jsonable_encoder(RichValEnum.PATH) == "/srv/app"
    assert isinstance(_legacy_jsonable_encoder(RichValEnum.MODEL), NestedLeafModel)
    assert jsonable_encoder(RichValEnum.MODEL) == {
        "keepAlias": "enum-leaf",
        "drop": None,
        "serCode": "c0",
    }
