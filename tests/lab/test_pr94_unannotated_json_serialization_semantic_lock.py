"""PR #94 Step 0 semantic lock:
Byte-for-byte parity for unannotated JSON response serialization (`dict`, `list`,
`list[dict]`, `dataclass`, `list[dataclass]`, scalars, nested containers) against
canonical `json.dumps(jsonable_encoder(x), ensure_ascii=False, allow_nan=False,
separators=(",", ":")).encode("utf-8")`.

All 7 semantic lock suites MUST pass identically BEFORE and AFTER every PR #94 slice:
1. Float exact formatting & non-finite error parity (including 0.0/-0.0, 1e-4 boundary,
   sub-1e-4 scientific notation, >=1e16 scientific notation, NaN/Inf/-Inf ValueError).
2. Integer boundary & `sys.set_int_max_str_digits()` parity (64-bit, >64-bit, >limit ValueError).
3. String / Unicode / control-char / lone-surrogate & exception-ordering parity.
4. Builtin subclass traps (`CustomDict.items()`, `CustomList.__iter__()`, `CustomStr`,
   `CustomInt`, `CustomFloat`, `Enum` subclasses with custom `.value` property).
5. SQLAlchemy `_sa*` key filtering across top-level, nested, and homogeneous `list[dict]`.
6. Dataclass traps (`__slots__`, deleted attr, property descriptor, `__getattr__`,
   `_sa*` field, empty dataclass, nested `list[dataclass]`, `Decimal`/`datetime`/`UUID`/
   `Enum`, dynamic dataclass zero-retention GC).
7. Circular references, depth >= 32, `ENCODERS_BY_TYPE` runtime mutation, `BaseModel`
   nested inside dict/list envelope preservation, and 200-route benchmark payload parity.
"""

import dataclasses
import datetime
import gc
import json
import math
import sys
import uuid
import weakref
from decimal import Decimal
from enum import IntEnum, StrEnum
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi import encoders as fastapi_encoders
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient
from pydantic import BaseModel

from benchmarks.lab.bench_uvicorn_realistic import LARGE_REPORT_DICT, SAMPLE_CATALOG_DC


def _canonical_json_bytes(obj: Any) -> bytes:
    encoded = jsonable_encoder(obj)
    return json.dumps(
        encoded,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _app_json_bytes(payload: Any) -> bytes:
    app = FastAPI()

    @app.get("/p", response_model=None)
    async def ep() -> Any:
        return payload

    with TestClient(app, raise_server_exceptions=True) as client:
        r = client.get("/p")
        assert r.status_code == 200
        return r.content


def test_pr94_lock1_float_exact_formatting_and_nonfinite_parity() -> None:
    """Lock 1: Exact byte parity across float exponent boundaries, -0.0, and NaN/Inf."""
    payload = {
        "zero": 0.0,
        "neg_zero": -0.0,
        "one": 1.0,
        "neg_one": -1.0,
        "point_three": 0.1 + 0.2,
        "third": 1.0 / 3.0,
        "pi": math.pi,
        "bound_low": 1e-4,
        "neg_bound_low": -1e-4,
        "just_below_low": math.nextafter(1e-4, 0.0),
        "tiny_5": 1e-5,
        "tiny_9": 1e-9,
        "neg_tiny_9": -1e-9,
        "big_15": 1e15,
        "just_below_16": math.nextafter(1e16, 0.0),
        "big_16": 1e16,
        "big_20": 1e20,
        "neg_big_20": -1e20,
        "list_mixed": [0.0, -0.0, 5.4, 1e-5, 1e-9, 1e15, 1e16, 1e20],
        "dict_list": [
            {"v": 1.5, "arr": [1e-4, 2.5, 9.99]},
            {"v": 1e-5, "arr": [1e-9, -1e-8, 0.0]},
            {"v": 1e16, "arr": [-0.0, 1e20]},
        ],
    }
    assert _app_json_bytes(payload) == _canonical_json_bytes(payload)

    # Pure in-band floats must also match byte-for-byte
    in_band = {
        "z": 0.0,
        "nz": -0.0,
        "a": 1e-4,
        "b": -1e-4,
        "c": 12345.6789,
        "d": math.nextafter(1e16, 0.0),
        "arr": [0.0, -0.0, 1e-4, 5.0, 49.99, 1e15],
    }
    assert _app_json_bytes(in_band) == _canonical_json_bytes(in_band)

    # Non-finite floats MUST raise ValueError identically to json.dumps(allow_nan=False)
    for bad in (
        {"x": float("nan")},
        {"x": float("inf")},
        {"x": float("-inf")},
        [1.0, float("nan")],
        [{"a": 1.0}, {"a": float("inf")}],
    ):
        with pytest.raises(ValueError):
            _app_json_bytes(bad)


def test_pr94_lock2_int_boundaries_and_str_digits_limit() -> None:
    """Lock 2: Exact int parity across 64-bit, >64-bit, and sys.set_int_max_str_digits."""
    payload = {
        "zero": 0,
        "neg": -1,
        "i64_max": (1 << 63) - 1,
        "i64_min": -(1 << 63),
        "u64_max": (1 << 64) - 1,
        "big_pos": 1 << 100,
        "big_neg": -(1 << 100),
        "arr": [0, 1, -1, (1 << 63) - 1, 1 << 63, -(1 << 63) - 1, 1 << 200],
    }
    assert _app_json_bytes(payload) == _canonical_json_bytes(payload)

    # Huge int exceeding sys.get_int_max_str_digits() MUST raise ValueError
    orig_limit = sys.get_int_max_str_digits()
    try:
        sys.set_int_max_str_digits(640)
        too_big = 10**700
        with pytest.raises(ValueError):
            _app_json_bytes({"n": too_big})
        with pytest.raises(ValueError):
            _app_json_bytes([{"n": 1}, {"n": too_big}])
        # Within limit (600 digits) MUST still succeed identically
        ok_big = 10**600
        assert _app_json_bytes({"n": ok_big}) == _canonical_json_bytes({"n": ok_big})
    finally:
        sys.set_int_max_str_digits(orig_limit)


def test_pr94_lock3_unicode_control_chars_surrogates_and_exception_order() -> None:
    """Lock 3: All ASCII 0..127, Unicode, lone surrogates, and exception ordering."""
    all_ascii = "".join(chr(c) for c in range(128))
    payload = {
        "ascii": all_ascii,
        "ctrl": '\x00\x08\x0c\n\r\t"\\/',
        "sep": "\u2028\u2029",
        "cjk": "中文测试🚀日本語",
        'key_with_"quote\\slash\n': "val",
        "list": [all_ascii, "中文", "\u2028", "🚀"],
    }
    assert _app_json_bytes(payload) == _canonical_json_bytes(payload)

    # Lone UTF-16 surrogate MUST raise UnicodeEncodeError (NOT PydanticSerializationError!)
    with pytest.raises(UnicodeEncodeError):
        _app_json_bytes({"bad": "\ud800"})

    # Exception ordering: unserializable object() vs NaN / surrogate in same dict
    # jsonable_encoder raises ValueError on object() BEFORE json.dumps sees NaN or surrogate!
    for bad_pair in (
        {"a": float("nan"), "b": object()},
        {"a": "\ud800", "b": object()},
    ):
        with pytest.raises(ValueError) as ref_exc:
            _canonical_json_bytes(bad_pair)
        with pytest.raises(type(ref_exc.value)):
            _app_json_bytes(bad_pair)


def test_pr94_lock4_builtin_subclasses_and_custom_enums() -> None:
    """Lock 4: Builtin subclasses and Enum subclasses with custom `.value` property."""

    class _CustomDict(dict[str, Any]):
        def items(self) -> Any:
            return [("overridden", 42)]

    class _CustomList(list[Any]):
        def __iter__(self) -> Any:
            return iter(["custom-a", "custom-b"])

    class _CustomStr(str):
        pass

    class _CustomInt(int):
        pass

    class _CustomFloat(float):
        pass

    class _PlainStrEnum(StrEnum):
        A = "alpha"

    class _PlainIntEnum(IntEnum):
        ONE = 1

    class _CustomValueEnum(StrEnum):
        X = "raw"

        @property
        def value(self) -> str:
            return "computed-value"

    class _CustomValueIntEnum(IntEnum):
        Y = 1

        @property
        def value(self) -> int:
            return 99

    cd = _CustomDict(raw=1)
    cl = _CustomList([1, 2, 3])
    for obj in (
        cd,
        {"nested": cd},
        [{"k": 1}, cd],
        cl,
        {"nested": cl},
        {"s": _CustomStr("hi"), "i": _CustomInt(7), "f": _CustomFloat(2.5)},
        {"e1": _PlainStrEnum.A, "e2": _PlainIntEnum.ONE},
        {"e3": _CustomValueEnum.X, "e4": _CustomValueIntEnum.Y},
    ):
        assert _app_json_bytes(obj) == _canonical_json_bytes(obj)


def test_pr94_lock5_sqlalchemy_sa_key_filtering() -> None:
    """Lock 5: `_sa*` keys are stripped cleanly everywhere without corrupting commas."""
    cases: list[Any] = [
        {"_sa_instance_state": "internal"},
        {"_sa_first": 1, "keep": "ok"},
        {"keep": "ok", "_sa_last": 2},
        {"outer": {"_sa_nested": object(), "v": 3}},
        [
            {"k": "v0", "n": 0},
            {"k": "v1", "n": 1},
            {"_sa_instance_state": "x", "k": "v2", "n": 2},
            {"k": "v3", "_sa_extra": 99, "n": 3},
            {"_sa_only": 1},
        ],
    ]
    for obj in cases:
        assert _app_json_bytes(obj) == _canonical_json_bytes(obj)


def test_pr94_lock6_dataclass_edge_cases_and_dynamic_gc() -> None:
    """Lock 6: Dataclass variants (slotted, deleted attr, descriptor, __getattr__,
    _sa* field, empty, nested list[dataclass], rich types) + dynamic GC 0/30.
    """

    @dataclasses.dataclass
    class _EmptyDC:
        pass

    @dataclasses.dataclass(slots=True)
    class _SlottedDC:
        a: int
        b: str
        c: Decimal
        d: datetime.datetime
        e: uuid.UUID

    @dataclasses.dataclass
    class _PlainDC:
        x: int
        y: str

    @dataclasses.dataclass
    class _WithSaFieldDC:
        _sa_meta: str
        name: str

    @dataclasses.dataclass
    class _WithPropDC:
        raw: int

        @property
        def computed(self) -> int:
            return self.raw * 2

    @dataclasses.dataclass
    class _WithGetAttrDC:
        a: int

        def __getattr__(self, name: str) -> Any:
            return f"dyn:{name}"

    class _Status(StrEnum):
        OK = "ok"

    @dataclasses.dataclass
    class _RichInner:
        amount: Decimal
        ts: datetime.datetime
        tag: _Status

    @dataclasses.dataclass
    class _RichOuter:
        uid: uuid.UUID
        inner: _RichInner
        scores: list[float]
        flags: list[bool]

    now = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)
    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")

    # Deleted __dict__ attribute on regular dataclass -> raises AttributeError via fallback
    broken = _PlainDC(x=1, y="ok")
    del broken.y

    cases: list[Any] = [
        _EmptyDC(),
        [_EmptyDC(), _EmptyDC()],
        _SlottedDC(a=1, b="s", c=Decimal("12.50"), d=now, e=uid),
        [_SlottedDC(a=i, b=f"s{i}", c=Decimal(i), d=now, e=uid) for i in range(4)],
        _WithSaFieldDC(_sa_meta="hide", name="show"),
        _WithPropDC(raw=5),
        _WithGetAttrDC(a=3),
        _RichOuter(
            uid=uid,
            inner=_RichInner(amount=Decimal("19.99"), ts=now, tag=_Status.OK),
            scores=[0.0, 1.5, 1e-5, 1e16],
            flags=[True, False],
        ),
        [
            _RichOuter(
                uid=uid,
                inner=_RichInner(amount=Decimal("10"), ts=now, tag=_Status.OK),
                scores=[1.25, 2.5],
                flags=[True],
            )
            for _ in range(5)
        ],
    ]
    for obj in cases:
        assert _app_json_bytes(obj) == _canonical_json_bytes(obj)

    with pytest.raises(AttributeError):
        _app_json_bytes(broken)

    # Dynamic dataclass GC: 0/30 retained
    refs: list[weakref.ref[Any]] = []
    app_gc = FastAPI()
    current_val: list[Any] = [None]

    @app_gc.get("/gc-dc", response_model=None)
    async def ep_gc() -> Any:
        return current_val[0]

    with TestClient(app_gc, raise_server_exceptions=True) as client:
        for i in range(30):
            dyn_cls = dataclasses.make_dataclass(f"DynDC_{i}", [("a", int), ("b", str)])
            refs.append(weakref.ref(dyn_cls))
            current_val[0] = [dyn_cls(i, f"v{i}")]
            r = client.get("/gc-dc")
            assert r.status_code == 200
            current_val[0] = None
            del dyn_cls
    gc.collect()
    alive = sum(1 for ref in refs if ref() is not None)
    assert alive == 0


def test_pr94_lock7_circular_depth_encoders_mutation_models_and_bench_payloads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock 7: Circular refs, depth >= 32, ENCODERS_BY_TYPE mutation, BaseModel
    envelope preservation, and 200-route benchmark payloads exact parity.
    """
    # 1. Benchmark payloads exact parity
    assert _app_json_bytes(SAMPLE_CATALOG_DC) == _canonical_json_bytes(
        SAMPLE_CATALOG_DC
    )
    assert _app_json_bytes(LARGE_REPORT_DICT) == _canonical_json_bytes(
        LARGE_REPORT_DICT
    )

    # 2. Circular reference raises RecursionError (matching jsonable_encoder)
    cyc: dict[str, Any] = {}
    cyc["self"] = cyc
    with pytest.raises(RecursionError):
        _app_json_bytes(cyc)

    cyc_list: list[Any] = []
    cyc_list.append(cyc_list)
    with pytest.raises(RecursionError):
        _app_json_bytes(cyc_list)

    # 3. Deep valid nesting (depth 40 > 32 fast-path cap) succeeds identically
    deep: Any = {"leaf": 1}
    for _ in range(40):
        deep = {"n": deep}
    assert _app_json_bytes(deep) == _canonical_json_bytes(deep)

    # 4. BaseModel nested inside unannotated dict / list[dict]
    class _ItemModel(BaseModel):
        id: int
        name: str
        price: Decimal

    env = {
        "meta": {"count": 2},
        "items": [
            _ItemModel(id=1, name="a", price=Decimal("9.50")),
            _ItemModel(id=2, name="b", price=Decimal("10")),
        ],
    }
    assert _app_json_bytes(env) == _canonical_json_bytes(env)

    # 5. Runtime ENCODERS_BY_TYPE mutation takes effect immediately
    with monkeypatch.context() as mp:
        mp.setitem(
            fastapi_encoders.ENCODERS_BY_TYPE,
            Decimal,
            lambda d: f"DEC:{d}",
        )
        sample_dec = {"amount": Decimal("42.50")}
        assert _app_json_bytes(sample_dec) == b'{"amount":"DEC:42.50"}'
