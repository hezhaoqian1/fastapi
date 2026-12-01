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
import dataclasses
import datetime
import enum
import gc
import ipaddress
import json
import json.encoder
import pathlib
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

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    msgs: list[MutableMapping[str, Any]] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        msgs.append(msg)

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
