"""PR #56 Step 0 semantic-lock test suite for C JSON encoder & single-pass serialization.

Locks byte-for-byte parity with ``json.dumps(jsonable_encoder(content), ensure_ascii=False,
allow_nan=False, indent=None, separators=(",", ":"))`` (HTTP JSONResponse & 422 validation
responses) and ``json.dumps(jsonable_encoder(item), allow_nan=False)`` with non-finite float
normalization (unannotated JSONL/SSE streams) across key ordering, separators, UTF-8,
NaN/Infinity, custom encoders/monkeypatches, datetime/Decimal/UUID/Enum/bytes/Path/set/deque,
nested dataclasses, BaseModel-in-dict, SQLAlchemy ``_sa*`` filtering, subclasses, circular
references, thread safety, and zero GC leaks.
"""

import asyncio
import collections
import concurrent.futures
import cProfile
import dataclasses
import datetime
import enum
import gc
import ipaddress
import json
import json.encoder
import pathlib
import pstats
import subprocess
import sys
import uuid
import weakref
from collections.abc import AsyncIterator, Iterator, MutableMapping
from decimal import Decimal
from typing import Any

import fastapi.encoders as encoders_mod
import fastapi.exception_handlers as exc_handlers_mod
import fastapi.routing as routing_mod
import pytest
import starlette.responses as starlette_responses
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.responses import EventSourceResponse, JSONResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, field_serializer


def _baseline_http_bytes(obj: Any) -> bytes:
    return json.dumps(
        jsonable_encoder(obj),
        ensure_ascii=False,
        allow_nan=False,
        indent=None,
        separators=(",", ":"),
    ).encode("utf-8")


def _baseline_stream_bytes(obj: Any) -> bytes:
    encoded = jsonable_encoder(obj)
    try:
        text = json.dumps(encoded, allow_nan=False)
    except ValueError:
        text = json.dumps(routing_mod._normalize_non_finite_floats(encoded))
    return text.encode("utf-8")


async def _asgi_get(
    app: FastAPI, path: str
) -> tuple[int, bytes, list[tuple[bytes, bytes]]]:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": [(b"host", b"example.com")],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }

    sent_request = False
    done_ev = asyncio.Event()

    async def receive() -> dict[str, Any]:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await done_ev.wait()
        return {"type": "http.disconnect"}

    msgs: list[MutableMapping[str, Any]] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        msgs.append(msg)
        if msg["type"] == "http.response.body" and not msg.get("more_body", False):
            done_ev.set()

    await app(scope, receive, send)
    body = b"".join(
        bytes(m.get("body", b"")) for m in msgs if m["type"] == "http.response.body"
    )
    return int(msgs[0]["status"]), body, list(msgs[0]["headers"])


# ---------------------------------------------------------------------------
# 1. Key Insertion Order, Compact Separators, UTF-8, Escaping & Primitives
# ---------------------------------------------------------------------------


def test_pr56_key_order_separators_utf8_escaping_and_primitives_byte_parity() -> None:
    app = FastAPI()

    nested_ordered = {
        "z_last": 1,
        "a_first": 2,
        "m_middle": {
            "9": "nine",
            "0": "zero",
            "": "empty-key",
            "中文键": "值🎉🚀",
            "nested": [
                {"b": True, "a": False, "c": None},
                {"quote": 'he said "hi"\n\t\r\b\f\x00\\/'},
                {"unicode": "café 日本語 \u2028\u2029"},
            ],
        },
        "nums": [0, -1, 2**100, -(2**100), 0.0, -0.0, 1e20, 1e-20, 1.5],
        "tuple_val": ("x", 2, True, None),
    }

    @app.get("/ordered", response_model=None)
    async def ep_ordered() -> Any:
        return nested_ordered

    @app.get("/top-str", response_model=None)
    async def ep_top_str() -> Any:
        return 'hello "中文" \n\t🎉'

    @app.get("/top-int", response_model=None)
    async def ep_top_int() -> Any:
        return 42

    @app.get("/top-float-neg-zero", response_model=None)
    async def ep_top_float_neg_zero() -> Any:
        return -0.0

    @app.get("/top-bool-true", response_model=None)
    async def ep_top_bool_true() -> Any:
        return True

    @app.get("/top-bool-false", response_model=None)
    async def ep_top_bool_false() -> Any:
        return False

    @app.get("/top-none", response_model=None)
    async def ep_top_none() -> Any:
        return None

    @app.get("/top-empty-dict", response_model=None)
    async def ep_top_empty_dict() -> Any:
        return {}

    @app.get("/top-empty-list", response_model=None)
    async def ep_top_empty_list() -> Any:
        return []

    @app.get("/lone-surrogate", response_model=None)
    async def ep_lone_surrogate() -> Any:
        return {"bad": "\ud800"}

    with TestClient(app, raise_server_exceptions=True) as client:
        r = client.get("/ordered")
        expected = _baseline_http_bytes(nested_ordered)
        assert r.status_code == 200
        assert r.content == expected
        # Explicit byte-level locks: insertion order, compact separators, raw UTF-8
        assert r.content.startswith(b'{"z_last":1,"a_first":2,"m_middle":{"9":"nine"')
        assert '"中文键":"值🎉🚀"'.encode() in r.content
        assert b"-0.0" in r.content

        for path, payload in [
            ("/top-str", 'hello "中文" \n\t🎉'),
            ("/top-int", 42),
            ("/top-float-neg-zero", -0.0),
            ("/top-bool-true", True),
            ("/top-bool-false", False),
            ("/top-none", None),
            ("/top-empty-dict", {}),
            ("/top-empty-list", []),
        ]:
            resp = client.get(path)
            assert resp.status_code == 200
            assert resp.content == _baseline_http_bytes(payload)

        with pytest.raises(UnicodeEncodeError):
            client.get("/lone-surrogate")


# ---------------------------------------------------------------------------
# 2. NaN, Infinity, -Infinity Handling (HTTP Raises ValueError)
# ---------------------------------------------------------------------------


def test_pr56_nan_and_infinity_rejected_everywhere_in_http_json() -> None:
    app = FastAPI()

    @dataclasses.dataclass
    class _MetricDC:
        label: str
        value: Any

    class _FloatEnum(enum.Enum):
        BAD_NAN = float("nan")
        BAD_DEC_NAN = Decimal("NaN")
        BAD_INF = float("inf")

    nan_cases: dict[str, Any] = {
        "top_nan": float("nan"),
        "top_inf": float("inf"),
        "top_ninf": float("-inf"),
        "dict_nan": {"ok": 1, "bad": float("nan")},
        "dict_inf": {"nested": {"bad": float("inf")}},
        "dict_ninf": {"nested": [1, 2, float("-inf")]},
        "tuple_nan": (1, float("nan")),
        "set_nan": {float("nan")},
        "frozenset_inf": frozenset([float("inf")]),
        "deque_ninf": collections.deque([1, float("-inf")]),
        "dc_float_nan": _MetricDC("m", float("nan")),
        "dc_dec_nan": _MetricDC("m", Decimal("NaN")),
        "dc_dec_inf": _MetricDC("m", Decimal("Infinity")),
        "dc_dec_ninf": _MetricDC("m", Decimal("-Infinity")),
        "dec_nan": {"v": Decimal("NaN")},
        "dec_snan": {"v": Decimal("sNaN")},
        "dec_inf": {"v": Decimal("Infinity")},
        "dec_ninf": {"v": Decimal("-Infinity")},
        "dec_float_overflow": {"v": Decimal("1" + "0" * 309 + ".0")},
        "enum_nan": {"e": _FloatEnum.BAD_NAN},
        "enum_dec_nan": {"e": _FloatEnum.BAD_DEC_NAN},
        "enum_inf": {"e": _FloatEnum.BAD_INF},
        "nan_dict_key": {float("nan"): "value"},
    }

    for name, payload in nan_cases.items():

        def _make_ep(p: Any) -> Any:
            async def _ep() -> Any:
                return p

            return _ep

        app.get(f"/{name}", response_model=None)(_make_ep(payload))

    with TestClient(app, raise_server_exceptions=True) as client:
        for name in nan_cases:
            with pytest.raises(ValueError):
                client.get(f"/{name}")


# ---------------------------------------------------------------------------
# 3. datetime, date, time, timedelta & Decimal Exact Byte Parity
# ---------------------------------------------------------------------------


def test_pr56_datetime_and_decimal_exact_byte_parity() -> None:
    app = FastAPI()

    tz_plus = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
    tz_minus = datetime.timezone(datetime.timedelta(hours=-7))

    payload = {
        "dt_naive": datetime.datetime(2026, 7, 1, 10, 20, 30, 123456),
        "dt_utc": datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC),
        "dt_offset": datetime.datetime(2026, 12, 31, 23, 59, 59, 500, tzinfo=tz_plus),
        "dt_fold": datetime.datetime(2026, 11, 1, 1, 30, 0, fold=1),
        "date_val": datetime.date(2026, 2, 28),
        "time_naive": datetime.time(8, 15, 45, 999),
        "time_tz": datetime.time(8, 15, 45, tzinfo=tz_minus),
        "td_pos": datetime.timedelta(days=1, seconds=3600, microseconds=500000),
        "td_neg": datetime.timedelta(seconds=-42, milliseconds=250),
        "td_zero": datetime.timedelta(0),
        "dec_zero_int": Decimal("0"),
        "dec_neg_zero_int": Decimal("-0"),
        "dec_zero_float": Decimal("0.0"),
        "dec_neg_zero_float": Decimal("-0.0"),
        "dec_int": Decimal("1"),
        "dec_one_point_zero": Decimal("1.0"),
        "dec_frac": Decimal("1.50"),
        "dec_sci_int": Decimal("1E+2"),
        "dec_sci_float": Decimal("1E-5"),
        "dec_neg": Decimal("-42"),
        "dec_price": Decimal("19.95"),
        "dec_huge_int": Decimal("1e400"),
        "series": [
            {
                "metric": f"api.latency.s{i}",
                "ts": datetime.datetime(2026, 7, 1, 10, 0, i % 60, tzinfo=datetime.UTC),
                "rate": Decimal("0.0012") + Decimal(i) / Decimal("1000"),
                "samples": [round(5.0 + (i + j) * 0.4, 2) for j in range(12)],
            }
            for i in range(25)
        ],
    }

    @app.get("/dt-dec", response_model=None)
    async def ep_dt_dec() -> Any:
        return payload

    @app.get("/top-dt", response_model=None)
    async def ep_top_dt() -> Any:
        return datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)

    @app.get("/top-dec", response_model=None)
    async def ep_top_dec() -> Any:
        return Decimal("1E+2")

    with TestClient(app, raise_server_exceptions=True) as client:
        r = client.get("/dt-dec")
        assert r.status_code == 200
        assert r.content == _baseline_http_bytes(payload)
        # Lock exact int vs float formatting for Decimal
        assert b'"dec_zero_int":0,' in r.content
        assert b'"dec_neg_zero_int":0,' in r.content
        assert b'"dec_zero_float":0.0,' in r.content
        assert b'"dec_neg_zero_float":-0.0,' in r.content
        assert b'"dec_int":1,' in r.content
        assert b'"dec_one_point_zero":1.0,' in r.content
        assert b'"dec_frac":1.5,' in r.content
        assert b'"dec_sci_int":100,' in r.content
        assert b'"dec_sci_float":1e-05,' in r.content
        assert b'"dec_neg":-42,' in r.content

        assert client.get("/top-dt").content == _baseline_http_bytes(
            datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)
        )
        assert client.get("/top-dec").content == b"100"


# ---------------------------------------------------------------------------
# 4. UUID, Enum/StrEnum/IntEnum/TrickyEnum, bytes, Path, IPv*, set/deque/tuple
# ---------------------------------------------------------------------------


def test_pr56_rich_stdlib_types_and_tricky_enums_byte_parity() -> None:
    app = FastAPI()

    class _Status(enum.Enum):
        ACTIVE = "active"
        COUNT = 7
        PRICE = Decimal("9.50")
        WHEN = datetime.date(2026, 5, 1)
        NESTED = {"k": Decimal("2")}

    class _StrStatus(enum.StrEnum):
        OK = "ok"

    class _IntStatus(enum.IntEnum):
        READY = 3

    class _TrickyStrEnum(enum.StrEnum):
        def __new__(cls, raw: str, val: str) -> "_TrickyStrEnum":
            obj = str.__new__(cls, raw)
            obj._value_ = val
            return obj

        MISMATCH = ("raw_str", "actual_enum_value")

    class _TrickyIntEnum(enum.IntEnum):
        def __new__(cls, raw: int, val: int) -> "_TrickyIntEnum":
            obj = int.__new__(cls, raw)
            obj._value_ = val
            return obj

        MISMATCH = (1, 999)

    sample_set = {"alpha", "beta", "gamma"}
    sample_fset = frozenset(["x", "y"])

    payload = {
        "uid": uuid.UUID("11111111-2222-3333-4444-555555555555"),
        "status_str": _Status.ACTIVE,
        "status_int": _Status.COUNT,
        "status_dec": _Status.PRICE,
        "status_date": _Status.WHEN,
        "status_nested": _Status.NESTED,
        "str_enum": _StrStatus.OK,
        "int_enum": _IntStatus.READY,
        "bytes_utf8": "hello-中文".encode(),
        "path": pathlib.Path("a/b/c.txt"),
        "pure_posix": pathlib.PurePosixPath("/etc/hosts"),
        "pure_win": pathlib.PureWindowsPath(r"C:\Temp\demo.txt"),
        "ipv4": ipaddress.IPv4Address("192.0.2.1"),
        "ipv6": ipaddress.IPv6Address("2001:db8::1"),
        "net4": ipaddress.IPv4Network("192.0.2.0/24"),
        "iface6": ipaddress.IPv6Interface("2001:db8::1/64"),
        "set_val": sample_set,
        "empty_set": set(),
        "fset_val": sample_fset,
        "deque_val": collections.deque([1, Decimal("2.5"), _Status.ACTIVE]),
        "tuple_val": (uuid.UUID(int=1), b"ok"),
    }

    @app.get("/rich", response_model=None)
    async def ep_rich() -> Any:
        return payload

    @app.get("/tricky-enums", response_model=None)
    async def ep_tricky_enums() -> Any:
        return {
            "s": _TrickyStrEnum.MISMATCH,
            "i": _TrickyIntEnum.MISMATCH,
        }

    @app.get("/bad-bytes", response_model=None)
    async def ep_bad_bytes() -> Any:
        return {"raw": b"\xff\xfe"}

    with TestClient(app, raise_server_exceptions=True) as client:
        r = client.get("/rich")
        assert r.status_code == 200
        assert r.content == _baseline_http_bytes(payload)

        r_tricky = client.get("/tricky-enums")
        assert r_tricky.status_code == 200
        assert r_tricky.content == b'{"s":"actual_enum_value","i":999}'
        assert r_tricky.content == _baseline_http_bytes(
            {"s": _TrickyStrEnum.MISMATCH, "i": _TrickyIntEnum.MISMATCH}
        )

        with pytest.raises(UnicodeDecodeError):
            client.get("/bad-bytes")


# ---------------------------------------------------------------------------
# 5. Nested Dataclasses (Standard, Slotted, Frozen, Adversarial)
# ---------------------------------------------------------------------------


def test_pr56_dataclasses_standard_slotted_and_adversarial_byte_parity() -> None:
    app = FastAPI()

    @dataclasses.dataclass
    class _PriceDC:
        currency: str
        amount: Decimal
        updated_at: datetime.datetime

    @dataclasses.dataclass
    class _CatalogItemDC:
        sku: str
        title: str
        in_stock: bool
        price: _PriceDC
        tags: list[str]

    @dataclasses.dataclass(slots=True, frozen=True)
    class _SlottedDC:
        z_field: int
        a_field: Decimal
        when: datetime.date

    @dataclasses.dataclass
    class _WithSaFieldDC:
        keep: str
        _sa_instance_state: str = "drop-me"

    descriptor_reads = 0

    class _CountingDescriptor:
        def __set_name__(self, owner: type[Any], name: str) -> None:
            self.priv = f"_desc_{name}"

        def __get__(self, obj: Any, objtype: type[Any] | None = None) -> Any:
            nonlocal descriptor_reads
            if obj is None:
                return self
            descriptor_reads += 1
            return getattr(obj, self.priv)

        def __set__(self, obj: Any, value: Any) -> None:
            setattr(obj, self.priv, value)

    @dataclasses.dataclass
    class _DescriptorFieldDC:
        x: Any = _CountingDescriptor()
        name: str = "ok"

    @dataclasses.dataclass
    class _DictSubDC(dict[str, Any]):
        a: int = 1
        b: str = "two"

    @dataclasses.dataclass
    class _CyclicDC:
        name: str
        child: Any = None

    base_dt = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)
    catalog = [
        _CatalogItemDC(
            sku=f"CAT-{i:03d}",
            title=f"商品 {i}",
            in_stock=(i % 2 == 0),
            price=_PriceDC("USD", Decimal("49.99") + Decimal(i), base_dt),
            tags=[f"t-{i}", "prod"],
        )
        for i in range(10)
    ]

    dc_extra_clean = _PriceDC("EUR", Decimal("12.50"), base_dt)
    dc_extra_clean.__dict__["extra_dynamic_attr"] = "must-not-leak"

    dc_reordered = _PriceDC("JPY", Decimal("100"), base_dt)
    del dc_reordered.currency
    dc_reordered.currency = "JPY"
    assert list(dc_reordered.__dict__.keys()) == ["amount", "updated_at", "currency"]

    slotted_val = _SlottedDC(
        z_field=9, a_field=Decimal("3.25"), when=datetime.date(2026, 1, 2)
    )
    sa_dc = _WithSaFieldDC(keep="visible")
    nested_sa_dc = _CatalogItemDC(
        sku="S1",
        title="t",
        in_stock=True,
        price=_PriceDC("USD", Decimal("1"), base_dt),
        tags=[],
    )
    nested_sa_payload = {"dc": nested_sa_dc, "meta": {"_sa_hidden": 1, "ok": 2}}

    dict_sub_dc = _DictSubDC(a=10, b="hello")
    dict_sub_dc["dict_key"] = "ignored-by-dataclass-encoder"

    cyclic_dc = _CyclicDC(name="root")
    cyclic_dc.child = cyclic_dc

    @app.get("/catalog", response_model=None)
    async def ep_catalog() -> Any:
        return catalog

    @app.get("/single-dc", response_model=None)
    async def ep_single_dc() -> Any:
        return catalog[0]

    @app.get("/slotted", response_model=None)
    async def ep_slotted() -> Any:
        return slotted_val

    @app.get("/extra", response_model=None)
    async def ep_extra() -> Any:
        return dc_extra_clean

    @app.get("/reordered", response_model=None)
    async def ep_reordered() -> Any:
        return dc_reordered

    @app.get("/sa-dc", response_model=None)
    async def ep_sa_dc() -> Any:
        return sa_dc

    @app.get("/nested-sa-dc", response_model=None)
    async def ep_nested_sa_dc() -> Any:
        return nested_sa_payload

    @app.get("/descriptor-dc", response_model=None)
    async def ep_descriptor_dc() -> Any:
        return _DescriptorFieldDC(x=42, name="once")

    @app.get("/dict-sub-dc", response_model=None)
    async def ep_dict_sub_dc() -> Any:
        return dict_sub_dc

    @app.get("/cyclic-dc", response_model=None)
    async def ep_cyclic_dc() -> Any:
        return cyclic_dc

    with TestClient(app, raise_server_exceptions=True) as client:
        for path, expected_obj in [
            ("/catalog", catalog),
            ("/single-dc", catalog[0]),
            ("/slotted", slotted_val),
            ("/extra", dc_extra_clean),
            ("/reordered", dc_reordered),
            ("/sa-dc", sa_dc),
            ("/nested-sa-dc", nested_sa_payload),
            ("/dict-sub-dc", dict_sub_dc),
        ]:
            resp = client.get(path)
            assert resp.status_code == 200
            assert resp.content == _baseline_http_bytes(expected_obj), (
                f"Mismatch on {path}"
            )

        # Reordered __dict__ MUST still emit declaration order: currency -> amount -> updated_at
        assert client.get("/reordered").content.startswith(
            b'{"currency":"JPY","amount":100,'
        )
        assert b"must-not-leak" not in client.get("/extra").content
        assert b"_sa_instance_state" not in client.get("/sa-dc").content
        assert b"_sa_hidden" not in client.get("/nested-sa-dc").content

        # Descriptor field MUST be evaluated strictly once per request (no prescan double read!)
        descriptor_reads = 0
        r_desc = client.get("/descriptor-dc")
        assert r_desc.status_code == 200
        assert r_desc.content == b'{"x":42,"name":"once"}'
        assert descriptor_reads == 1

        with pytest.raises((RecursionError, ValueError)):
            client.get("/cyclic-dc")


# ---------------------------------------------------------------------------
# 6. Custom Encoders, BaseModel Nested, & Monkeypatch Fallback Transparency
# ---------------------------------------------------------------------------


def test_pr56_custom_encoders_basemodel_nested_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class _CustomThing:
        def __init__(self, tag: str) -> None:
            self.tag = tag

    class _NestedModel(BaseModel):
        model_config = ConfigDict(populate_by_name=True)

        user_id: int = Field(alias="userId")
        score: Decimal

        @field_serializer("score")
        def ser_score(self, v: Decimal) -> str:
            return f"score={v}"

    class _CustomDumpModel(BaseModel):
        name: str

        def model_dump(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            return {"dumped": self.name, "_sa_drop": True}

    class _PrettyJSONResponse(JSONResponse):
        def render(self, content: Any) -> bytes:
            return json.dumps(
                content,
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
                sort_keys=True,
            ).encode("utf-8")

    dt_val = datetime.datetime(2026, 7, 1, 12, 0, 0, tzinfo=datetime.UTC)
    dec_val = Decimal("19.95")

    @app.get("/dt-dec", response_model=None)
    async def ep_dt_dec() -> Any:
        return {"dt": dt_val, "dec": dec_val}

    @app.get("/custom-thing", response_model=None)
    async def ep_custom_thing() -> Any:
        return {"item": _CustomThing("alpha")}

    @app.get("/nested-model", response_model=None)
    async def ep_nested_model() -> Any:
        return {
            "m": _NestedModel(user_id=7, score=Decimal("3.5")),
            "c": _CustomDumpModel(name="bob"),
        }

    @app.get("/plain", response_model=None)
    async def ep_plain() -> Any:
        return {"b": 2, "a": 1}

    @app.get("/pretty", response_model=None, response_class=_PrettyJSONResponse)
    async def ep_pretty() -> Any:
        return {"b": 2, "a": 1}

    with TestClient(app, raise_server_exceptions=True) as client:
        # 1. Nested BaseModel inside dict (by_alias + field_serializer + custom model_dump)
        r_nm = client.get("/nested-model")
        assert r_nm.status_code == 200
        assert (
            r_nm.content
            == b'{"m":{"userId":7,"score":"score=3.5"},"c":{"dumped":"bob"}}'
        )

        # 2. Custom JSONResponse subclass bypasses fast path
        r_pretty = client.get("/pretty")
        assert r_pretty.status_code == 200
        assert r_pretty.content == b'{\n  "a": 1,\n  "b": 2\n}'

        # 3. Mutating ENCODERS_BY_TYPE in-place for datetime & Decimal MUST be honored
        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE,
            datetime.datetime,
            lambda dt: int(dt.timestamp()),
        )
        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE,
            Decimal,
            lambda d: f"DEC:{d}",
        )
        r_mut = client.get("/dt-dec")
        assert r_mut.status_code == 200
        assert r_mut.content == _baseline_http_bytes({"dt": dt_val, "dec": dec_val})
        assert b'"DEC:19.95"' in r_mut.content
        monkeypatch.undo()

        # Restored default behavior after undo
        assert client.get("/dt-dec").content == _baseline_http_bytes(
            {"dt": dt_val, "dec": dec_val}
        )

        # 4. Adding a custom type to ENCODERS_BY_TYPE MUST be honored
        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE,
            _CustomThing,
            lambda obj: f"custom:{obj.tag}",
        )
        r_ct = client.get("/custom-thing")
        assert r_ct.status_code == 200
        assert r_ct.content == b'{"item":"custom:alpha"}'
        monkeypatch.undo()

        # 5. Monkeypatching json.dumps, json.JSONEncoder, json.encoder.c_make_encoder,
        #    starlette.responses.json, JSONResponse.render, and
        #    fastapi.routing.jsonable_encoder MUST all be respected.
        expected_dt_dec = _baseline_http_bytes({"dt": dt_val, "dec": dec_val})

        dumps_hits: list[bool] = []
        orig_dumps = json.dumps

        def spy_dumps(*args: Any, **kwargs: Any) -> str:
            dumps_hits.append(True)
            return orig_dumps(*args, **kwargs)

        monkeypatch.setattr(json, "dumps", spy_dumps)
        assert client.get("/plain").content == b'{"b":2,"a":1}'
        assert client.get("/dt-dec").content == expected_dt_dec
        assert len(dumps_hits) == 2
        monkeypatch.undo()

        enc_cls_hits: list[bool] = []
        orig_enc_cls = json.JSONEncoder

        class _SpyEncoder(orig_enc_cls):
            def encode(self, o: Any) -> str:
                enc_cls_hits.append(True)
                return super().encode(o)

        monkeypatch.setattr(json, "JSONEncoder", _SpyEncoder)
        assert client.get("/plain").content == b'{"b":2,"a":1}'
        assert client.get("/dt-dec").content == expected_dt_dec
        assert len(enc_cls_hits) == 2
        monkeypatch.undo()

        orig_c_make = getattr(json.encoder, "c_make_encoder", None)
        if orig_c_make is not None:
            c_enc_hits: list[bool] = []

            def spy_c_make(*args: Any, **kwargs: Any) -> Any:
                c_enc_hits.append(True)
                return orig_c_make(*args, **kwargs)

            monkeypatch.setattr(json.encoder, "c_make_encoder", spy_c_make)
            assert client.get("/plain").content == b'{"b":2,"a":1}'
            assert client.get("/dt-dec").content == expected_dt_dec
            assert len(c_enc_hits) >= 2
            monkeypatch.undo()

        je_hits: list[bool] = []
        orig_je = routing_mod.jsonable_encoder

        def spy_je(*args: Any, **kwargs: Any) -> Any:
            je_hits.append(True)
            return orig_je(*args, **kwargs)

        monkeypatch.setattr(routing_mod, "jsonable_encoder", spy_je)
        assert client.get("/dt-dec").content == _baseline_http_bytes(
            {"dt": dt_val, "dec": dec_val}
        )
        assert len(je_hits) == 1
        monkeypatch.undo()

        render_hits: list[bool] = []
        orig_render = JSONResponse.render

        def spy_render(self: JSONResponse, content: Any) -> bytes:
            render_hits.append(True)
            return orig_render(self, content)

        monkeypatch.setattr(JSONResponse, "render", spy_render)
        assert client.get("/dt-dec").content == _baseline_http_bytes(
            {"dt": dt_val, "dec": dec_val}
        )
        assert len(render_hits) == 1
        monkeypatch.undo()

        # Patching starlette.responses.json module binding
        fake_json_hits: list[bool] = []

        class _FakeJsonModule:
            @staticmethod
            def dumps(*args: Any, **kwargs: Any) -> str:
                fake_json_hits.append(True)
                return orig_dumps(*args, **kwargs)

        monkeypatch.setattr(starlette_responses, "json", _FakeJsonModule)
        assert client.get("/plain").content == b'{"b":2,"a":1}'
        assert len(fake_json_hits) == 1
        monkeypatch.undo()


# ---------------------------------------------------------------------------
# 7. Special Keys, Subclasses, Deep Nesting, Cycles, Thread-Safety, Zero Leaks
# ---------------------------------------------------------------------------


def test_pr56_special_keys_subclasses_depth_cycles_threads_and_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class _CustomIterList(list[int]):
        def __iter__(self) -> Iterator[int]:
            return iter([x * 10 for x in super().__iter__()])

    class _CustomIterTuple(tuple[int, ...]):
        def __iter__(self) -> Iterator[int]:
            return iter([x + 1 for x in super().__iter__()])

    class _KeyEnum(enum.Enum):
        K = "enum_key"

    sa_payload = {
        "_sa_instance_state": "drop1",
        "_sa": "drop2",
        "_sa_x": {"nested": True},
        "_s": "keep1",
        "_": "keep2",
        "__sa": "keep3",
        "sa_": "keep4",
        "nested": {"_sa_inner": 1, "ok": "_sa_value_is_kept"},
    }

    non_str_keys_payload: dict[Any, Any] = {
        2: "int_key",
        True: "bool_key",
        None: "none_key",
        uuid.UUID("11111111-2222-3333-4444-555555555555"): "uuid_key",
        _KeyEnum.K: "enum_key_val",
        datetime.date(2026, 7, 1): "date_key",
    }

    deep_payload: Any = {"leaf": Decimal("1.5")}
    for i in range(40):
        deep_payload = {f"lvl_{i}": deep_payload}

    cyclic_dict: dict[str, Any] = {}
    cyclic_dict["self"] = cyclic_dict

    cyclic_list: list[Any] = []
    cyclic_list.append(cyclic_list)

    class _CyclicReturnObj:
        pass

    @app.get("/sa", response_model=None)
    async def ep_sa() -> Any:
        return sa_payload

    @app.get("/non-str-keys", response_model=None)
    async def ep_non_str_keys() -> Any:
        return non_str_keys_payload

    @app.get("/subclasses", response_model=None)
    async def ep_subclasses() -> Any:
        return {
            "cl": _CustomIterList([1, 2, 3]),
            "ct": _CustomIterTuple((4, 5)),
        }

    @app.get("/deep", response_model=None)
    async def ep_deep() -> Any:
        return deep_payload

    @app.get("/cyclic-dict", response_model=None)
    async def ep_cyclic_dict() -> Any:
        return cyclic_dict

    @app.get("/cyclic-list", response_model=None)
    async def ep_cyclic_list() -> Any:
        return cyclic_list

    @app.get("/cyclic-custom", response_model=None)
    async def ep_cyclic_custom() -> Any:
        return _CyclicReturnObj()

    @app.get("/concurrent-payload", response_model=None)
    async def ep_concurrent() -> Any:
        return {
            "dt": datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC),
            "dec": Decimal("42.50"),
            "uid": uuid.UUID("11111111-2222-3333-4444-555555555555"),
            "items": [1, 2, 3, "中文"],
        }

    with TestClient(app, raise_server_exceptions=True) as client:
        r_sa = client.get("/sa")
        assert r_sa.content == _baseline_http_bytes(sa_payload)
        assert b"_sa_instance_state" not in r_sa.content
        assert b'"_sa":' not in r_sa.content
        assert b"_sa_inner" not in r_sa.content
        assert b'"_s":"keep1"' in r_sa.content
        assert b'"ok":"_sa_value_is_kept"' in r_sa.content

        assert client.get("/non-str-keys").content == _baseline_http_bytes(
            non_str_keys_payload
        )
        assert client.get("/subclasses").content == b'{"cl":[10,20,30],"ct":[5,6]}'
        assert client.get("/deep").content == _baseline_http_bytes(deep_payload)

        with pytest.raises((RecursionError, ValueError)):
            client.get("/cyclic-dict")
        with pytest.raises((RecursionError, ValueError)):
            client.get("/cyclic-list")

        def _make_cycle(_obj: Any) -> dict[str, Any]:
            d: dict[str, Any] = {}
            d["loop"] = d
            return d

        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE, _CyclicReturnObj, _make_cycle
        )
        with pytest.raises(ValueError, match="Circular reference detected"):
            client.get("/cyclic-custom")
        monkeypatch.undo()

        # Thread-safety check across 8 concurrent threads
        expected_conc = _baseline_http_bytes(
            {
                "dt": datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC),
                "dec": Decimal("42.50"),
                "uid": uuid.UUID("11111111-2222-3333-4444-555555555555"),
                "items": [1, 2, 3, "中文"],
            }
        )

        def _worker() -> None:
            for _ in range(30):
                st, body, _ = asyncio.run(_asgi_get(app, "/concurrent-payload"))
                assert st == 200
                assert body == expected_conc

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futs = [pool.submit(_worker) for _ in range(8)]
            for fut in futs:
                fut.result()

    # Zero GC leaks on 20 dynamic dataclass types
    def _run_dyn_dc(idx: int) -> weakref.ReferenceType[type[Any]]:
        dyn_app = FastAPI()
        dc_cls = dataclasses.make_dataclass(
            f"_DynDC{idx}",
            [("idx", int), ("amount", Decimal), ("ts", datetime.datetime)],
        )
        ref: weakref.ReferenceType[type[Any]] = weakref.ref(dc_cls)

        @dyn_app.get("/dc", response_model=None)
        async def _ep() -> Any:
            return dc_cls(
                idx=idx,
                amount=Decimal("9.99"),
                ts=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            )

        st, body, _ = asyncio.run(_asgi_get(dyn_app, "/dc"))
        assert st == 200
        assert (
            body
            == b'{"idx":'
            + str(idx).encode()
            + b',"amount":9.99,"ts":"2026-01-01T00:00:00+00:00"}'
        )
        return ref

    refs = [_run_dyn_dc(i) for i in range(20)]
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"Leaked {alive}/20 dynamic dataclass types"


# ---------------------------------------------------------------------------
# 8. 422 Validation JSON & Unannotated JSONL / SSE Stream Byte Parity
# ---------------------------------------------------------------------------


def test_pr56_validation_422_and_stream_json_byte_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class _StrictPayload(BaseModel):
        count: int
        label: str

    @app.post("/validate")
    async def ep_validate(payload: _StrictPayload) -> dict[str, Any]:
        return {"ok": True}

    dt0 = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)
    stream_items: list[dict[str, Any]] = [
        {
            "seq": 0,
            "msg": "你好",
            "ts": dt0,
            "amount": Decimal("12.50"),
            "uid": uuid.UUID("11111111-2222-3333-4444-555555555555"),
        },
        {
            "seq": 1,
            "nan_v": float("nan"),
            "inf_v": float("inf"),
            "ninf_v": float("-inf"),
            "dec_nan": Decimal("NaN"),
        },
        {
            "seq": 2,
            "_sa_drop": "hidden",
            "keep": "visible",
        },
    ]

    @app.get("/jsonl-async", response_model=None)
    async def ep_jsonl_async() -> AsyncIterator[Any]:
        for item in stream_items:
            yield item

    @app.get("/jsonl-sync", response_model=None)
    def ep_jsonl_sync() -> Iterator[Any]:
        yield from stream_items

    @app.get("/sse-async", response_model=None, response_class=EventSourceResponse)
    async def ep_sse_async() -> AsyncIterator[Any]:
        for item in stream_items:
            yield item

    with TestClient(app, raise_server_exceptions=True) as client:
        # 1. 422 validation error exact compact UTF-8 JSON bytes
        r422 = client.post("/validate", json={"count": "非数字", "label": "ok"})
        assert r422.status_code == 422
        parsed_422 = r422.json()
        expected_422 = json.dumps(
            parsed_422,
            ensure_ascii=False,
            allow_nan=False,
            indent=None,
            separators=(",", ":"),
        ).encode("utf-8")
        assert r422.content == expected_422
        assert '"非数字"'.encode() in r422.content

        # Monkeypatch json.dumps on 422 path must still be honored
        dumps_hits: list[bool] = []
        orig_dumps = json.dumps

        def spy_dumps(*args: Any, **kwargs: Any) -> str:
            dumps_hits.append(True)
            return orig_dumps(*args, **kwargs)

        monkeypatch.setattr(json, "dumps", spy_dumps)
        r422_spy = client.post("/validate", json={"count": "bad", "label": "ok"})
        assert r422_spy.status_code == 422
        assert len(dumps_hits) == 1
        monkeypatch.undo()

        # Verify exception_handlers module guard exists
        assert hasattr(exc_handlers_mod, "request_validation_exception_handler")

        # 2. Unannotated JSONL (async & sync): ensure_ascii=True, separators=(", ", ": "),
        #    NaN/Inf normalized to null, _sa keys stripped
        expected_jsonl = b"".join(
            _baseline_stream_bytes(it) + b"\n" for it in stream_items
        )
        r_ja = client.get("/jsonl-async")
        assert r_ja.status_code == 200
        assert r_ja.content == expected_jsonl
        # Verify ASCII escaping & standard separators in stream JSON
        assert rb"\u4f60\u597d" in r_ja.content
        assert b'"nan_v": null' in r_ja.content
        assert b'"dec_nan": null' in r_ja.content
        assert b"_sa_drop" not in r_ja.content

        r_js = client.get("/jsonl-sync")
        assert r_js.status_code == 200
        assert r_js.content == expected_jsonl

        # 3. Unannotated SSE: exact wire bytes
        expected_sse = b"".join(
            b"data: " + _baseline_stream_bytes(it) + b"\n\n" for it in stream_items
        )
        r_sse = client.get("/sse-async")
        assert r_sse.status_code == 200
        assert r_sse.content == expected_sse

        # 4. Custom ENCODERS_BY_TYPE mutation MUST also be respected on stream items
        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE,
            Decimal,
            lambda d: f"STREAM_DEC:{d}",
        )
        r_stream_mut = client.get("/jsonl-async")
        assert r_stream_mut.status_code == 200
        assert b'"STREAM_DEC:12.50"' in r_stream_mut.content
        monkeypatch.undo()

        # 5. Monkeypatching json.dumps MUST also be respected on stream items
        stream_dumps_hits: list[bool] = []

        def spy_stream_dumps(*args: Any, **kwargs: Any) -> str:
            stream_dumps_hits.append(True)
            return orig_dumps(*args, **kwargs)

        monkeypatch.setattr(json, "dumps", spy_stream_dumps)
        r_stream_spy = client.get("/jsonl-async")
        assert r_stream_spy.status_code == 200
        assert len(stream_dumps_hits) >= 3
        monkeypatch.undo()


# ---------------------------------------------------------------------------
# 9. cProfile Fast-Path Proof & Additional Guard Locks (PR #56)
# ---------------------------------------------------------------------------


def test_pr56_cprofile_zero_iterencode_zero_jsonable_encoder_and_extra_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    has_c_encoder = getattr(json.encoder, "c_make_encoder", None) is not None

    app = FastAPI()
    base_dt = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)

    @dataclasses.dataclass
    class _Price:
        currency: str
        amount: Decimal
        updated_at: datetime.datetime

    @dataclasses.dataclass
    class _Item:
        sku: str
        price: _Price
        tags: list[str]

    @dataclasses.dataclass
    class _MutatedDC:
        x: int
        y: str

    class _BadInput(BaseModel):
        n: int

    rich_dict = {
        "tenant": "prod",
        "generated_at": base_dt,
        "summary": {"rate": Decimal("0.0012"), "nodes": 64},
        "series": [
            {
                "metric": f"m-{i}",
                "samples": [round(1.0 + j * 0.25, 2) for j in range(10)],
            }
            for i in range(20)
        ],
    }
    dc_list = [
        _Item(
            sku=f"SKU-{i}",
            price=_Price("USD", Decimal("19.95") + Decimal(i), base_dt),
            tags=["a", "b"],
        )
        for i in range(15)
    ]
    stream_dicts = [
        {"seq": i, "ts": base_dt, "val": Decimal("2.50"), "ok": True} for i in range(8)
    ]

    @app.get("/rich-dict", response_model=None)
    async def ep_rich_dict() -> Any:
        return rich_dict

    @app.get("/dc-list", response_model=None)
    async def ep_dc_list() -> Any:
        return dc_list

    @app.get("/stream-dicts", response_model=None)
    async def ep_stream_dicts() -> AsyncIterator[Any]:
        for item in stream_dicts:
            yield item

    mutated_dc_inst = _MutatedDC(x=1, y="ok")

    @app.get("/mutated-dc", response_model=None)
    async def ep_mutated_dc() -> Any:
        return mutated_dc_inst

    @app.post("/val422")
    async def ep_val422(body: _BadInput) -> dict[str, int]:
        return {"n": body.n}

    expected_dict = _baseline_http_bytes(rich_dict)
    expected_dc = _baseline_http_bytes(dc_list)
    expected_stream = b"".join(_baseline_stream_bytes(d) + b"\n" for d in stream_dicts)

    # Warmup
    assert asyncio.run(_asgi_get(app, "/rich-dict"))[1] == expected_dict
    assert asyncio.run(_asgi_get(app, "/dc-list"))[1] == expected_dc
    assert asyncio.run(_asgi_get(app, "/stream-dicts"))[1] == expected_stream

    async def _run_hot_batch() -> None:
        for _ in range(10):
            assert (await _asgi_get(app, "/rich-dict"))[1] == expected_dict
            assert (await _asgi_get(app, "/dc-list"))[1] == expected_dc
            assert (await _asgi_get(app, "/stream-dicts"))[1] == expected_stream

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_hot_batch())
    finally:
        pr.disable()

    ps: Any = pstats.Stats(pr)
    iterencode_calls = 0
    je_calls = 0
    encode_dict_calls = 0
    render_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "encoder.py" in filename and funcname == "iterencode":
            iterencode_calls += nc
        if "encoders.py" in filename and funcname == "jsonable_encoder":
            je_calls += nc
        if "encoders.py" in filename and funcname == "_encode_dict":
            encode_dict_calls += nc
        if "responses.py" in filename and funcname == "render":
            render_calls += nc

    if has_c_encoder:
        assert iterencode_calls == 0, (
            f"Expected 0 iterencode calls, got {iterencode_calls}"
        )
        assert je_calls == 0, f"Expected 0 jsonable_encoder calls, got {je_calls}"
        assert encode_dict_calls == 0, (
            f"Expected 0 _encode_dict calls, got {encode_dict_calls}"
        )
        assert render_calls == 0, (
            f"Expected 0 JSONResponse.render calls, got {render_calls}"
        )

    with TestClient(app, raise_server_exceptions=True) as client:
        if has_c_encoder:
            # 422 validation error also avoids iterencode (send raw bytes so httpx
            # client-side json.dumps does not pollute server-side cProfile)
            pr422 = cProfile.Profile()
            pr422.enable()
            try:
                for _ in range(10):
                    r422 = client.post(
                        "/val422",
                        content=b'{"n":"nope"}',
                        headers={"content-type": "application/json"},
                    )
                    assert r422.status_code == 422
            finally:
                pr422.disable()

            ps422: Any = pstats.Stats(pr422)
            val_iterencode = sum(
                nc
                for (fn, _ln, name), (_cc, nc, _tt, _ct, _ca) in ps422.stats.items()
                if "encoder.py" in fn and name == "iterencode"
            )
            assert val_iterencode == 0, (
                f"Expected 0 iterencode calls on 422, got {val_iterencode}"
            )

        # Monkeypatching JSONEncoder.encode MUST be honored on both HTTP and 422
        enc_hits: list[bool] = []
        orig_encode = json.JSONEncoder.encode

        def spy_encode(self: json.JSONEncoder, o: Any) -> str:
            enc_hits.append(True)
            return orig_encode(self, o)

        monkeypatch.setattr(json.JSONEncoder, "encode", spy_encode)
        assert client.get("/rich-dict").content == expected_dict
        assert (
            client.post(
                "/val422",
                content=b'{"n":"bad"}',
                headers={"content-type": "application/json"},
            ).status_code
            == 422
        )
        assert len(enc_hits) == 2
        monkeypatch.undo()

        # Monkeypatching a descriptor onto an ALREADY-CACHED dataclass MUST invalidate cache
        assert client.get("/mutated-dc").content == b'{"x":1,"y":"ok"}'
        prop_reads = 0

        def _dyn_prop(self: Any) -> int:
            nonlocal prop_reads
            prop_reads += 1
            return 999

        monkeypatch.setattr(_MutatedDC, "x", property(_dyn_prop), raising=False)
        r_mut_dc = client.get("/mutated-dc")
        assert r_mut_dc.status_code == 200
        assert r_mut_dc.content == b'{"x":999,"y":"ok"}'
        assert prop_reads == 1
        monkeypatch.undo()

        # After undo, _MutatedDC returns to normal value
        assert client.get("/mutated-dc").content == b'{"x":1,"y":"ok"}'


def test_pr56_cow_edge_cases_getattr_enum_bytes_and_dep_response_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import Response

    app = FastAPI()

    @dataclasses.dataclass(slots=True)
    class _SlottedDynGetattr:
        a: int
        b: str

    @dataclasses.dataclass
    class _CachedGetattrDC:
        x: int

    getattr_calls = 0

    @dataclasses.dataclass(slots=True)
    class _SlottedWithGetattr:
        a: int
        b: str

        def __getattr__(self, name: str) -> Any:
            nonlocal getattr_calls
            getattr_calls += 1
            if name == "b":
                return "from-getattr"
            raise AttributeError(name)

    enum_getattribute_calls = 0

    class _CustomGetattrEnum(enum.Enum):
        ITEM = "val"

        def __getattribute__(self, name: str) -> Any:
            nonlocal enum_getattribute_calls
            if name == "value":
                enum_getattribute_calls += 1
            return super().__getattribute__(name)

    class _TrickyStrEnum(enum.StrEnum):
        A = "real_a"

        def __str__(self) -> str:
            return "WRONG_STR"

    class _TrickyIntEnum(enum.IntEnum):
        ONE = 1

    # Deliberately diverge _value_ vs underlying str representation on a StrEnum subclass
    class _WeirdStrEnum(enum.StrEnum):
        def __new__(cls, raw: str, val: str) -> "_WeirdStrEnum":
            obj = str.__new__(cls, raw)
            obj._value_ = val
            return obj

        X = ("raw_str", "true_value")

    class _MutateDepRespMarker:
        def __init__(self, resp: Response) -> None:
            self.resp = resp

    @app.get("/slotted-getattr", response_model=None)
    async def ep_slotted_getattr() -> Any:
        inst = _SlottedWithGetattr(a=1, b="init")
        del inst.b
        return inst

    @app.get("/slotted-dyn-getattr", response_model=None)
    async def ep_slotted_dyn_getattr(unset: bool = False) -> Any:
        inst = _SlottedDynGetattr(a=1, b="ok")
        if unset:
            del inst.b
        return inst

    @app.get("/cached-getattr-dc", response_model=None)
    async def ep_cached_getattr_dc() -> Any:
        return _CachedGetattrDC(x=5)

    @app.get("/custom-enum", response_model=None)
    async def ep_custom_enum() -> Any:
        return {
            "e": _CustomGetattrEnum.ITEM,
            "s": _TrickyStrEnum.A,
            "w": _WeirdStrEnum.X,
            "i": _TrickyIntEnum.ONE,
        }

    @app.get("/stream-tricky", response_model=None)
    async def ep_stream_tricky() -> AsyncIterator[Any]:
        yield {"w": _WeirdStrEnum.X, "s": _TrickyStrEnum.A}

    @app.get("/stream-nan-bad-bytes", response_model=None)
    async def ep_stream_nan_bad_bytes() -> AsyncIterator[Any]:
        yield {"a": float("nan"), "b": b"\xff"}

    @app.get("/bad-bytes", response_model=None)
    async def ep_bad_bytes() -> Any:
        return {"raw": b"\xff"}

    @app.get("/dep-resp-mutate", response_model=None)
    async def ep_dep_resp_mutate(response: Response) -> Any:
        return {"marker": _MutateDepRespMarker(response)}

    with TestClient(app, raise_server_exceptions=True) as client:
        # 1. Slotted dataclass with unset slot + __getattr__ invokes __getattr__ exactly once
        getattr_calls = 0
        r_sg = client.get("/slotted-getattr")
        assert r_sg.status_code == 200
        assert r_sg.content == b'{"a":1,"b":"from-getattr"}'
        assert getattr_calls == 1

        # 2. Cached slotted & standard dataclasses + dynamically attached __getattr__
        assert client.get("/cached-getattr-dc").content == b'{"x":5}'
        assert client.get("/slotted-dyn-getattr").content == b'{"a":1,"b":"ok"}'
        dyn_ga_hits = 0

        def _dyn_ga(self: Any, name: str) -> Any:
            nonlocal dyn_ga_hits
            dyn_ga_hits += 1
            if name == "b":
                return "dyn-slot"
            raise AttributeError(name)

        monkeypatch.setattr(_CachedGetattrDC, "__getattr__", _dyn_ga, raising=False)
        monkeypatch.setattr(_SlottedDynGetattr, "__getattr__", _dyn_ga, raising=False)
        assert client.get("/cached-getattr-dc").content == b'{"x":5}'
        r_sdg = client.get("/slotted-dyn-getattr?unset=true")
        assert r_sdg.status_code == 200
        assert r_sdg.content == b'{"a":1,"b":"dyn-slot"}'
        assert dyn_ga_hits == 1
        monkeypatch.undo()

        # 3. Custom __getattribute__ Enum calls .value exactly once; tricky StrEnum emits .value
        enum_getattribute_calls = 0
        r_ce = client.get("/custom-enum")
        assert r_ce.status_code == 200
        assert enum_getattribute_calls == 1
        assert r_ce.content == _baseline_http_bytes(
            {
                "e": _CustomGetattrEnum.ITEM,
                "s": _TrickyStrEnum.A,
                "w": _WeirdStrEnum.X,
                "i": _TrickyIntEnum.ONE,
            }
        )

        # 4. Streaming tricky StrEnum emits exact .value
        r_st = client.get("/stream-tricky")
        assert r_st.status_code == 200
        assert r_st.content == (
            _baseline_stream_bytes({"w": _WeirdStrEnum.X, "s": _TrickyStrEnum.A})
            + b"\n"
        )

        # 5. Streaming NaN followed by invalid UTF-8 bytes MUST raise UnicodeDecodeError (not normalize)
        with pytest.raises(UnicodeDecodeError):
            client.get("/stream-nan-bad-bytes")

        # 6. Custom ENCODERS_BY_TYPE[bytes] MUST NOT crash on non-UTF-8 bytes
        monkeypatch.setitem(encoders_mod.ENCODERS_BY_TYPE, bytes, lambda b: b.hex())
        r_hex = client.get("/bad-bytes")
        assert r_hex.status_code == 200
        assert r_hex.content == b'{"raw":"ff"}'
        monkeypatch.undo()

        # 7. dep_response mutated during fallback jsonable_encoder MUST be preserved
        def _encode_marker(m: _MutateDepRespMarker) -> str:
            m.resp.status_code = 201
            m.resp.headers["x-mutated"] = "yes"
            return "done"

        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE, _MutateDepRespMarker, _encode_marker
        )
        r_mut = client.get("/dep-resp-mutate")
        assert r_mut.status_code == 201
        assert r_mut.headers["x-mutated"] == "yes"
        assert r_mut.content == b'{"marker":"done"}'
        monkeypatch.undo()


def test_pr56_gate2_preimport_descriptors_enum_metaclass_and_jsonencoder_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import Request, Response
    from fastapi.exceptions import RequestValidationError

    # Finding 1: Pre-import ENCODERS_BY_TYPE mutations must be respected
    preimport_script = """
import datetime
import importlib
from decimal import Decimal
import fastapi.encoders as encoders_mod
import fastapi.routing as routing_mod

encoders_mod.ENCODERS_BY_TYPE[datetime.datetime] = lambda dt: int(dt.timestamp())
encoders_mod.ENCODERS_BY_TYPE[bytes] = lambda b: b.hex()
del encoders_mod.ENCODERS_BY_TYPE[Decimal]
encoders_mod.encoders_by_class_tuples = encoders_mod.generate_encoders_by_class_tuples(
    encoders_mod.ENCODERS_BY_TYPE
)
importlib.reload(routing_mod)

from fastapi import FastAPI
from fastapi.testclient import TestClient

app = FastAPI()
app.router.route_class = routing_mod.APIRoute

@app.get("/dt", response_model=None)
async def ep_dt():
    return {"dt": datetime.datetime(2026, 7, 1, 12, 0, 0, tzinfo=datetime.UTC)}

@app.get("/raw", response_model=None)
async def ep_raw():
    return {"raw": b"\\xff"}

@app.get("/dec", response_model=None)
async def ep_dec():
    return {"d": Decimal("1.5")}

with TestClient(app, raise_server_exceptions=True) as client:
    assert client.get("/dt").content == b'{"dt":1782907200}'
    assert client.get("/raw").content == b'{"raw":"ff"}'
    try:
        client.get("/dec")
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError when Decimal encoder was removed")
print("PREIMPORT_OK")
"""
    proc = subprocess.run(
        [sys.executable, "-c", preimport_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Pre-import check failed:\n{proc.stderr}\n{proc.stdout}"
    )
    assert "PREIMPORT_OK" in proc.stdout

    app = FastAPI()

    # Finding 2: Lazy proxy class default & sneaky descriptor hiding __get__
    class _LazyProxyDefault:
        def __getattr__(self, name: str) -> Any:
            raise RuntimeError(f"proxy touched: {name}")

    @dataclasses.dataclass
    class _DCWithProxy:
        x: Any = _LazyProxyDefault()

    class _HiddenDesc:
        def __get__(self, obj: Any, objtype: Any = None) -> Any:
            return self if obj is None else obj.__dict__["x"] * 10

        def __set__(self, obj: Any, value: Any) -> None:
            obj.__dict__["x"] = value

        def __getattribute__(self, name: str) -> Any:
            if name in ("__get__", "__set__", "__delete__"):
                raise AttributeError(name)
            return super().__getattribute__(name)

    @dataclasses.dataclass
    class _SneakyDC:
        x: Any = _HiddenDesc()

    # Finding 3: Enum with _value_ property descriptor (via mixin base & setattr)
    prop_enum_reads = 0
    enum_dep_resp: list[Response] = []

    class _BailoutValMixin:
        @property
        def _value_(self) -> Any:
            nonlocal prop_enum_reads
            prop_enum_reads += 1
            return {"_sa_drop": True, "n": prop_enum_reads}

        @_value_.setter
        def _value_(self, v: Any) -> None:
            pass

    class _PropUnderValueBailoutEnum(_BailoutValMixin, enum.Enum):
        A = 1

    class _MutateValMixin:
        @property
        def _value_(self) -> str:
            if enum_dep_resp:
                enum_dep_resp[-1].status_code = 201
                enum_dep_resp[-1].headers["x-enum-mut"] = "yes"
            return "ok"

        @_value_.setter
        def _value_(self, v: Any) -> None:
            pass

    class _PropUnderValueMutateEnum(_MutateValMixin, enum.Enum):
        A = 1

    class _ShadowedDictEnum(enum.Enum):
        A = "real_value"

    _ShadowedDictEnum.A.__dict__["value"] = "shadowed_in_dict"

    # Finding 4: Metaclass-spoofed type matching int
    class _SpoofMeta(type):
        def __hash__(cls) -> int:
            return hash(int)

        def __eq__(cls, other: object) -> bool:
            return other is int or super().__eq__(other)

    class _Spoof(metaclass=_SpoofMeta):
        pass

    class _SimpleIn(BaseModel):
        n: int

    @app.get("/dc-proxy", response_model=None)
    async def ep_dc_proxy() -> Any:
        return _DCWithProxy(x=42)

    @app.get("/dc-sneaky", response_model=None)
    async def ep_dc_sneaky() -> Any:
        return _SneakyDC(x=5)

    @app.get("/enum-prop-bailout", response_model=None)
    async def ep_enum_prop_bailout() -> Any:
        return _PropUnderValueBailoutEnum.A

    @app.get("/enum-prop-mut", response_model=None)
    async def ep_enum_prop_mut(response: Response) -> Any:
        enum_dep_resp.append(response)
        return _PropUnderValueMutateEnum.A

    @app.get("/enum-dict-shadow", response_model=None)
    async def ep_enum_dict_shadow() -> Any:
        return _ShadowedDictEnum.A

    @app.get("/spoof", response_model=None)
    async def ep_spoof() -> Any:
        return {"bad": _Spoof()}

    @app.get("/spoof-stream", response_model=None)
    async def ep_spoof_stream() -> AsyncIterator[Any]:
        yield {"bad": _Spoof()}

    @app.get("/simple-dict", response_model=None)
    async def ep_simple_dict() -> Any:
        return {"a": 1, "b": 2}

    @app.get("/simple-stream", response_model=None)
    async def ep_simple_stream() -> AsyncIterator[Any]:
        yield {"a": 1, "b": 2}

    @app.post("/val422-guard")
    async def ep_val422_guard(body: _SimpleIn) -> dict[str, int]:
        return {"n": body.n}

    with TestClient(app, raise_server_exceptions=True) as client:
        # Finding 2 checks
        r_proxy = client.get("/dc-proxy")
        assert r_proxy.status_code == 200
        assert r_proxy.content == b'{"x":42}'
        # Repeat to verify cached path also never touches proxy default
        assert client.get("/dc-proxy").content == b'{"x":42}'

        r_sneaky = client.get("/dc-sneaky")
        assert r_sneaky.status_code == 200
        assert r_sneaky.content == b'{"x":50}'

        # Finding 3 checks
        prop_enum_reads = 0
        r_eb = client.get("/enum-prop-bailout")
        assert r_eb.status_code == 200
        assert r_eb.content == b'{"n":1}'
        assert prop_enum_reads == 1

        enum_dep_resp.clear()
        r_em = client.get("/enum-prop-mut")
        assert r_em.status_code == 201
        assert r_em.headers["x-enum-mut"] == "yes"
        assert r_em.content == b'"ok"'

        # Enum.value is a data descriptor: takes precedence over obj.__dict__["value"]
        assert _ShadowedDictEnum.A.value == "real_value"
        r_shadow = client.get("/enum-dict-shadow")
        assert r_shadow.status_code == 200
        assert r_shadow.content == b'"real_value"'

        # Finding 4 checks (HTTP, streaming, and 422)
        with pytest.raises(TypeError, match="not JSON serializable"):
            client.get("/spoof")
        with pytest.raises(TypeError, match="not JSON serializable"):
            client.get("/spoof-stream")
        with pytest.raises(TypeError, match="not JSON serializable"):
            dummy_req = Request(
                {"type": "http", "method": "POST", "path": "/", "headers": []}
            )
            asyncio.run(
                exc_handlers_mod.request_validation_exception_handler(
                    dummy_req,
                    RequestValidationError([{"bad": _Spoof()}]),
                )
            )

        # Finding 5 checks: JSONEncoder.__init__ / __new__ & streaming separators
        init_hits: list[bool] = []
        orig_init = json.JSONEncoder.__init__

        def spy_init(self: json.JSONEncoder, *args: Any, **kwargs: Any) -> None:
            init_hits.append(True)
            orig_init(self, *args, **kwargs)

        monkeypatch.setattr(json.JSONEncoder, "__init__", spy_init)
        assert client.get("/simple-dict").content == b'{"a":1,"b":2}'
        assert client.get("/simple-stream").content == b'{"a": 1, "b": 2}\n'
        assert (
            client.post(
                "/val422-guard",
                content=b'{"n":"bad"}',
                headers={"content-type": "application/json"},
            ).status_code
            == 422
        )
        assert len(init_hits) == 3
        monkeypatch.undo()

        monkeypatch.setattr(json.JSONEncoder, "item_separator", ",")
        assert client.get("/simple-stream").content == b'{"a": 1,"b": 2}\n'
        monkeypatch.undo()

        monkeypatch.setattr(json.JSONEncoder, "key_separator", ":")
        assert client.get("/simple-stream").content == b'{"a":1, "b":2}\n'
        monkeypatch.undo()

    # Test JSONEncoder.__new__ monkeypatch in a subprocess (mutating/deleting
    # __new__ on a class permanently alters CPython's tp_new slot in-process).
    new_patch_script = """
import json
from collections.abc import AsyncIterator
from typing import Any
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel

app = FastAPI()

class _In(BaseModel):
    n: int

@app.get("/d", response_model=None)
async def ep_d() -> Any:
    return {"a": 1}

@app.get("/s", response_model=None)
async def ep_s() -> AsyncIterator[Any]:
    yield {"a": 1}

@app.post("/v")
async def ep_v(b: _In) -> dict[str, int]:
    return {"n": b.n}

hits = []
orig_new = json.JSONEncoder.__new__
def spy_new(cls, *args, **kwargs):
    hits.append(True)
    return orig_new(cls)

json.JSONEncoder.__new__ = spy_new
with TestClient(app, raise_server_exceptions=True) as client:
    assert client.get("/d").content == b'{"a":1}'
    assert client.get("/s").content == b'{"a": 1}\\n'
    assert client.post(
        "/v", content=b'{"n":"bad"}', headers={"content-type": "application/json"}
    ).status_code == 422
assert len(hits) == 3, f"Expected 3 __new__ hits, got {len(hits)}"
print("NEW_PATCH_OK")
"""
    proc_new = subprocess.run(
        [sys.executable, "-c", new_patch_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_new.returncode == 0, (
        f"JSONEncoder.__new__ test failed:\n{proc_new.stderr}\n{proc_new.stdout}"
    )
    assert "NEW_PATCH_OK" in proc_new.stdout
