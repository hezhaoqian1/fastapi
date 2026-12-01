"""PR #61 Step 0 semantic-lock test suite: Unannotated JSON BaseModel Lists/Envelopes & Dataclass/Rich Prep.

Locks exact pre-PR#61 behavior BEFORE any production edits across:
1. Unannotated homogeneous `list[BaseModel]` (len 0/1/2/20, aliases, nested models, custom `model_config`
   `ser_json_*`, subclasses, instance `model_dump`/`__pydantic_serializer__`/`__pydantic_extra__`,
   non-finite floats, `_sa*` keys, `model_construct` mismatch, and dynamic-class GC cleanup).
2. Unannotated dict/list envelopes embedding `BaseModel` / `list[BaseModel]` (UTF-8 `ensure_ascii=False`,
   `_sa*` stripping, non-`str` keys, `NaN` + side-effect `model_dump` exception ordering, cycles,
   `_is_pure_json_response_value` / JSONL stream parity, and dynamic-class GC cleanup).
3. Exhaustive `Decimal` & `Enum` encoding parity + `ENCODERS_BY_TYPE` runtime monkeypatch bypass.
4. Nested `dataclass` & `list[dataclass]` parity (extra attrs, deleted attr class-default fallback,
   dynamic `@property` cache invalidation, cyclic DC, `@dataclass class DictDC(dict)`, dynamic GC cleanup).
5. Pure-JSON short-list (len 0..4) & subclass/non-`str`-key traps + `json.dumps` monkeypatch parity.
"""

from __future__ import annotations

import asyncio
import cProfile
import dataclasses
import datetime
import decimal
import enum
import gc
import json
import uuid
import weakref
from collections.abc import AsyncIterator, MutableMapping
from typing import Any, NamedTuple

import fastapi.encoders as encoders_mod
import fastapi.routing as routing_mod
import pytest
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field


class _StatusEnum(enum.Enum):
    ACTIVE = "active"
    PENDING = "pending"


class _RichValEnum(enum.Enum):
    TS = datetime.datetime(2026, 12, 2, 5, 0, 0, tzinfo=datetime.UTC)
    AMT = decimal.Decimal("12.50")
    PAIR = (1, "two")


class _CustomPropEnum(enum.Enum):
    X = "orig"

    @property
    def value(self) -> str:
        return "overridden"


class _ItemSub(BaseModel):
    code: str


class _ItemSubExtra(_ItemSub):
    hidden_sub: str = "extra"


class _ItemOut(BaseModel):
    item_id: int = Field(serialization_alias="itemId")
    name: str
    score: float = 1.5
    note: str | None = None
    sub: _ItemSub = Field(default_factory=lambda: _ItemSub(code="s0"))


class _ItemOutChild(_ItemOut):
    child_only: str = "child"


class _OtherModel(BaseModel):
    label: str
    count: int


class _BytesBase64Model(BaseModel):
    model_config = ConfigDict(ser_json_bytes="base64")
    payload: bytes


class _TimedeltaFloatModel(BaseModel):
    model_config = ConfigDict(ser_json_timedelta="float")
    dur: datetime.timedelta


class _TemporalMsModel(BaseModel):
    model_config = ConfigDict(ser_json_temporal="milliseconds")
    ts: datetime.datetime


class _NestedBase64Parent(BaseModel):
    child: _BytesBase64Model


class _PolyBase(BaseModel):
    a: int


class _PolySub(_PolyBase):
    b: str = "sub-b"


class _PolyParent(BaseModel):
    model_config = ConfigDict(polymorphic_serialization=True)
    node: _PolyBase


class _ExtraAllowModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    a: int


class _SaAliasModel(BaseModel):
    internal: str = Field(serialization_alias="_sa_secret")
    ok: int = 1


@dataclasses.dataclass
class _TagDC:
    code: str
    weight: int


@dataclasses.dataclass
class _PriceDC:
    amount: decimal.Decimal
    currency: str


@dataclasses.dataclass
class _ProductDC:
    id: int
    sku: str
    price: _PriceDC
    active: bool
    status: _StatusEnum = _StatusEnum.ACTIVE
    tags: list[_TagDC] = dataclasses.field(default_factory=list)
    created_at: datetime.datetime = datetime.datetime(
        2026, 12, 2, 5, 0, 0, tzinfo=datetime.UTC
    )
    uid: uuid.UUID = uuid.UUID("12345678-1234-5678-1234-567812345678")


class _NamedPair(NamedTuple):
    x: int
    y: str


_NOW = datetime.datetime(2026, 12, 2, 5, 0, 0, tzinfo=datetime.UTC)
_UID = uuid.UUID("12345678-1234-5678-1234-567812345678")


async def _run_asgi(
    app: Any,
    path: str,
    *,
    method: str = "GET",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": [],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    sent_req = False
    disconnect_ev = asyncio.Event()

    async def _recv() -> dict[str, Any]:
        nonlocal sent_req
        if not sent_req:
            sent_req = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    status = 0
    headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def _send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, headers
        mtype = msg["type"]
        if mtype == "http.response.start":
            status = int(msg["status"])
            headers = list(msg["headers"])
        elif mtype == "http.response.body":
            b = msg.get("body", b"")
            if b:
                chunks.append(bytes(b))

    await app(scope, _recv, _send)
    return status, headers, b"".join(chunks)


def _expected_json_bytes(value: Any) -> bytes:
    return bytes(JSONResponse(jsonable_encoder(value)).body)


def test_pr61_unannotated_base_model_list_parity_and_fallbacks() -> None:
    """Lock homogeneous list[BaseModel], ser_json_* configs, subclasses, errors, and dynamic GC."""

    async def _scenario() -> None:
        payload_box: list[Any] = [[]]
        app = FastAPI()

        @app.get("/models")
        async def _ep_models():
            return payload_box[0]

        items_20 = [
            _ItemOut(
                item_id=i,
                name=f"item-{i}-中文",
                score=0.5 + i,
                note=None if i % 2 else "ok",
                sub=_ItemSub(code=f"c{i}"),
            )
            for i in range(20)
        ]

        # 1A: Exact parity for len 0, 1, 2, 20 + nested BaseModel subclass stripped identically
        cases: list[Any] = [
            [],
            [items_20[0]],
            items_20[:2],
            items_20,
            [_ItemOut(item_id=9, name="sub", sub=_ItemSubExtra(code="s9"))],
            [_BytesBase64Model(payload=b"hello"), _BytesBase64Model(payload=b"world")],
            [
                _TimedeltaFloatModel(dur=datetime.timedelta(seconds=90)),
                _TimedeltaFloatModel(dur=datetime.timedelta(seconds=3)),
            ],
            [_TemporalMsModel(ts=_NOW), _TemporalMsModel(ts=_NOW)],
            [
                _NestedBase64Parent(child=_BytesBase64Model(payload=b"a")),
                _NestedBase64Parent(child=_BytesBase64Model(payload=b"b")),
            ],
            [
                _PolyParent(node=_PolySub(a=1, b="p1")),
                _PolyParent(node=_PolySub(a=2, b="p2")),
            ],
            # Mixed subclass list must keep child_only field!
            [items_20[0], _ItemOutChild(item_id=99, name="ch", child_only="yes")],
            # Extra allow fields preserved
            [
                _ExtraAllowModel.model_validate({"a": 1, "dyn": "x"}),
                _ExtraAllowModel.model_validate({"a": 2, "dyn": "y"}),
            ],
        ]
        # _sa* alias stripped identically
        cases.append(
            [
                _SaAliasModel(internal="drop", ok=1),
                _SaAliasModel(internal="drop2", ok=2),
            ]
        )
        # Instance-level model_dump override
        m_custom_dump = _ItemOut(item_id=7, name="orig")
        m_custom_dump.__dict__["model_dump"] = lambda **kw: {"custom": True}
        cases.append([items_20[0], m_custom_dump])

        for payload in cases:
            payload_box[0] = payload
            expected = _expected_json_bytes(payload)
            # Run twice (cold + warm cache)
            for _ in range(2):
                st, _, body = await _run_asgi(app, "/models")
                assert st == 200
                assert body == expected

        # model_construct with mismatched runtime type emits UserWarning and matches bytes
        bad_construct_payload = [
            _ItemOut.model_construct(
                item_id="not-int",
                name="bad",
                score=1.0,
                note=None,
                sub=_ItemSub(code="x"),
            ),
            items_20[0],
        ]
        with pytest.warns(UserWarning):
            expected_mc = _expected_json_bytes(bad_construct_payload)
        payload_box[0] = bad_construct_payload
        for _ in range(2):
            with pytest.warns(UserWarning):
                st, _, body = await _run_asgi(app, "/models")
            assert st == 200 and body == expected_mc

        # 1B: Non-finite float raises ValueError identically
        for bad_f in (float("nan"), float("inf"), float("-inf")):
            payload_box[0] = [
                items_20[0],
                _ItemOut(item_id=10, name="nan", score=bad_f),
            ]
            with pytest.raises(ValueError):
                await _run_asgi(app, "/models")

        # 1C: Dynamic BaseModel GC cleanup (zero strong refs in module caches)
        def _make_and_run_dynamic() -> weakref.ReferenceType[Any]:
            class _TempListModel(BaseModel):
                x: int
                tag: str

            payload_box[0] = [
                _TempListModel(x=1, tag="a"),
                _TempListModel(x=2, tag="b"),
            ]
            return weakref.ref(_TempListModel)

        dyn_ref = _make_and_run_dynamic()
        st, _, body = await _run_asgi(app, "/models")
        assert st == 200 and body == b'[{"x":1,"tag":"a"},{"x":2,"tag":"b"}]'
        payload_box[0] = []
        gc.collect()
        assert dyn_ref() is None

    asyncio.run(_scenario())


def test_pr61_unannotated_model_envelope_parity_exception_order_and_cycles() -> None:
    """Lock dict/list envelopes with embedded BaseModel, exception ordering, cycles, and JSONL parity."""

    async def _scenario() -> None:
        payload_box: list[Any] = [{}]
        app = FastAPI()

        @app.get("/env")
        async def _ep_env():
            return payload_box[0]

        @app.get("/jsonl-env")
        async def _ep_jsonl_env() -> AsyncIterator[Any]:
            yield {"m": _ItemOut(item_id=1, name="stream-1")}
            yield {"m": _ItemOut(item_id=2, name="stream-2")}

        items_20 = [_ItemOut(item_id=i, name=f"e-{i}") for i in range(20)]

        # 2A: Rich envelopes, nested envelopes, heterogeneous lists, UTF-8 keys/values, _sa* keys, non-str keys
        envelopes: list[Any] = [
            {"ok": True, "count": 20, "items": items_20},
            {
                "user": items_20[0],
                "empty_d": {},
                "empty_l": [],
                "flag_f": False,
                "none_v": None,
                "flt": 1e-5,
                "meta": {
                    "ts": _NOW,
                    "uid": _UID,
                    "amt": decimal.Decimal("19.95"),
                    "status": _StatusEnum.ACTIVE,
                },
            },
            {"data": {"nested_items": items_20[:3], "中文键": "中文值"}},
            [items_20[0], _OtherModel(label="other", count=5)],
            [{"item": items_20[0]}, {"item": items_20[1]}],
            {"_sa_top": "strip-me", "ok": 1, "items": items_20[:2]},
            {"outer": {"_sa_nested": "strip-me", "m": items_20[0]}},
            {1: items_20[0], "two": items_20[1]},
        ]
        for env_val in envelopes:
            payload_box[0] = env_val
            expected = _expected_json_bytes(env_val)
            for _ in range(2):
                st, _, body = await _run_asgi(app, "/env")
                assert st == 200
                assert body == expected

        # 2B: Exception ordering — NaN sibling BEFORE custom model_dump sibling MUST still invoke model_dump!
        dump_calls: list[str] = []

        class _SideEffectModel(BaseModel):
            v: int = 1

            def model_dump(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
                dump_calls.append("dumped")
                return super().model_dump(*args, **kwargs)

        payload_box[0] = {"bad": float("nan"), "m": _SideEffectModel()}
        with pytest.raises(ValueError):
            await _run_asgi(app, "/env")
        assert dump_calls == ["dumped"]

        # 2C: Cyclic envelope raises cleanly without hanging
        cyc: dict[str, Any] = {"items": items_20[:1]}
        cyc["self"] = cyc
        payload_box[0] = cyc
        with pytest.raises((ValueError, RecursionError)):
            await _run_asgi(app, "/env")

        # 2D: _is_pure_json_response_value and unannotated JSONL stream remain 100% intact
        assert routing_mod._is_pure_json_response_value({"m": items_20[0]}) is False
        assert routing_mod._is_pure_json_response_value([items_20[0]]) is False
        st, _, body = await _run_asgi(app, "/jsonl-env")
        assert st == 200
        lines = body.strip().splitlines()
        assert len(lines) == 2
        assert json.loads(lines[0])["m"]["itemId"] == 1
        assert json.loads(lines[1])["m"]["itemId"] == 2

        # 2E: Dynamic BaseModel inside envelope GC cleanup
        def _make_env_dyn() -> weakref.ReferenceType[Any]:
            class _TempEnvModel(BaseModel):
                k: str

            payload_box[0] = {
                "ok": True,
                "items": [_TempEnvModel(k="v1"), _TempEnvModel(k="v2")],
            }
            return weakref.ref(_TempEnvModel)

        env_ref = _make_env_dyn()
        st, _, body = await _run_asgi(app, "/env")
        assert st == 200 and body == b'{"ok":true,"items":[{"k":"v1"},{"k":"v2"}]}'
        payload_box[0] = {}
        gc.collect()
        assert env_ref() is None

    asyncio.run(_scenario())


def test_pr61_decimal_and_enum_exhaustive_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock Decimal matrix, Enum edge cases, and ENCODERS_BY_TYPE runtime monkeypatch bypass."""

    async def _scenario() -> None:
        payload_box: list[Any] = [None]
        app = FastAPI()

        @app.get("/rich")
        async def _ep_rich():
            return payload_box[0]

        # 3A: Decimal exhaustive valid values
        dec_payload = [
            {
                "f": decimal.Decimal("19.95"),
                "i_dot": decimal.Decimal("1.0"),
                "i_plain": decimal.Decimal("1"),
                "sci": decimal.Decimal("1E+3"),
                "neg_zero": decimal.Decimal("-0"),
                "neg_zero_dot": decimal.Decimal("-0.0"),
                "ts": _NOW,
                "uid": _UID,
                "st": _StatusEnum.ACTIVE,
            }
            for _ in range(5)
        ]
        payload_box[0] = dec_payload
        expected_dec = _expected_json_bytes(dec_payload)
        for _ in range(2):
            st, _, body = await _run_asgi(app, "/rich")
            assert st == 200 and body == expected_dec

        # 3B: Non-finite Decimals raise ValueError
        for bad_d in (
            decimal.Decimal("NaN"),
            decimal.Decimal("Infinity"),
            decimal.Decimal("-Infinity"),
        ):
            payload_box[0] = [{"d": bad_d}]
            with pytest.raises(ValueError):
                await _run_asgi(app, "/rich")

        # 3C: Enum edge cases (non-pure values, overridden @property value, deleted _value_, cyclic _value_)
        enum_cases: list[Any] = [
            [{"e": _RichValEnum.TS}, {"e": _RichValEnum.AMT}, {"e": _RichValEnum.PAIR}],
            [{"e": _CustomPropEnum.X}, {"e": _CustomPropEnum.X}],
        ]
        for ec in enum_cases:
            payload_box[0] = ec
            expected_ec = _expected_json_bytes(ec)
            st, _, body = await _run_asgi(app, "/rich")
            assert st == 200 and body == expected_ec

        # Deleted _value_ on a dedicated enum member -> raises AttributeError cleanly
        class _DelValEnum(enum.Enum):
            A = "x"

        del _DelValEnum.A.__dict__["_value_"]
        payload_box[0] = [{"e": _DelValEnum.A}]
        with pytest.raises(AttributeError):
            await _run_asgi(app, "/rich")

        # Cyclic _value_ on enum member -> raises cleanly (no hang)
        class _CycEnum(enum.Enum):
            LOOP = []

        _CycEnum.LOOP.value.append(_CycEnum.LOOP)
        payload_box[0] = [{"e": _CycEnum.LOOP}]
        with pytest.raises((ValueError, RecursionError)):
            await _run_asgi(app, "/rich")

        # 3D: ENCODERS_BY_TYPE runtime monkeypatch bypasses fast path cleanly
        monkeypatch.setitem(
            encoders_mod.ENCODERS_BY_TYPE,
            decimal.Decimal,
            lambda d: f"DEC:{d}",
        )
        payload_box[0] = [{"amt": decimal.Decimal("9.50"), "ts": _NOW, "uid": _UID}]
        st, _, body = await _run_asgi(app, "/rich")
        assert st == 200
        assert body == _expected_json_bytes(payload_box[0])
        assert b'"DEC:9.50"' in body

    asyncio.run(_scenario())


def test_pr61_nested_dataclass_and_list_dataclass_parity_and_invalidation() -> None:
    """Lock nested dataclass & list[dataclass], extra/deleted attrs, dynamic @property, cycles, and GC."""

    async def _scenario() -> None:
        payload_box: list[Any] = [None]
        app = FastAPI()

        @app.get("/dc")
        async def _ep_dc():
            return payload_box[0]

        # 4A: 20 nested ProductDC with tags len 0, 1, 2, 4 + PriceDC + StatusEnum + datetime (UTC +00:00!) + UUID
        dc_items = [
            _ProductDC(
                id=i,
                sku=f"SKU-{i:04d}",
                price=_PriceDC(amount=decimal.Decimal(f"{10 + i}.50"), currency="USD"),
                active=i % 2 == 0,
                status=_StatusEnum.ACTIVE if i % 2 == 0 else _StatusEnum.PENDING,
                tags=[
                    _TagDC(f"t{j}", j) for j in range((i % 4) + (0 if i == 0 else 1))
                ],
                created_at=_NOW,
                uid=_UID,
            )
            for i in range(20)
        ]
        # Add extra non-field attribute on item 2 (must be ignored!)
        dc_any: Any = dc_items[2]
        dc_any.extra_non_field = "must-not-appear"
        # Delete attribute on item 3 that has a class default (must serialize class default!)
        del dc_items[3].status

        payload_box[0] = dc_items
        expected_dc = _expected_json_bytes(dc_items)
        assert b"+00:00" in expected_dc
        assert b"must-not-appear" not in expected_dc
        for _ in range(2):
            st, _, body = await _run_asgi(app, "/dc")
            assert st == 200 and body == expected_dc

        # 4B: Dynamic @property attached to dataclass class between requests invalidates fast DC cache
        @dataclasses.dataclass
        class _MutDC:
            val: int = 1

        m_dc = _MutDC(val=5)
        payload_box[0] = [m_dc, _MutDC(val=6)]
        st, _, body = await _run_asgi(app, "/dc")
        assert st == 200 and body == b'[{"val":5},{"val":6}]'

        mut_cls: Any = _MutDC
        mut_cls.val = property(lambda self: 999)
        st, _, body = await _run_asgi(app, "/dc")
        assert st == 200 and body == b'[{"val":999},{"val":999}]'

        # 4C: Cyclic dataclass raises cleanly
        @dataclasses.dataclass
        class _NodeDC:
            name: str
            nxt: Any = None

        n1 = _NodeDC("a")
        n1.nxt = n1
        payload_box[0] = [n1]
        with pytest.raises((ValueError, RecursionError)):
            await _run_asgi(app, "/dc")

        # 4D: @dataclass subclassing dict falls back identically
        @dataclasses.dataclass
        class _TypedDictDC(dict[str, Any]):
            x: int = 1

        dd = _TypedDictDC(x=7)
        dd["k"] = "v"
        payload_box[0] = [dd]
        st, _, body = await _run_asgi(app, "/dc")
        assert st == 200 and body == _expected_json_bytes([dd])

        # 4E: Dynamic dataclass GC cleanup
        def _make_dc_dyn() -> weakref.ReferenceType[type[Any]]:
            @dataclasses.dataclass
            class _TempDC:
                a: int
                b: str

            payload_box[0] = [_TempDC(1, "x"), _TempDC(2, "y")]
            return weakref.ref(_TempDC)

        dc_ref = _make_dc_dyn()
        st, _, body = await _run_asgi(app, "/dc")
        assert st == 200 and body == b'[{"a":1,"b":"x"},{"a":2,"b":"y"}]'
        payload_box[0] = None
        gc.collect()
        assert dc_ref() is None

    asyncio.run(_scenario())


def test_pr61_pure_json_short_list_and_subclass_traps_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock pure JSON short-list lengths 0..4, subclass traps, non-str keys, and json.dumps patch."""

    async def _scenario() -> None:
        payload_box: list[Any] = [None]
        app = FastAPI()

        @app.get("/pure")
        async def _ep_pure():
            return payload_box[0]

        # 5A: 50 nested dicts with lists of lengths 0, 1, 2, 3, 4
        plain_50 = [
            {
                "id": i,
                "name": f"item-{i}",
                "l0": [],
                "l1": ["a"],
                "l2": ["a", 2],
                "l3": ["a", 2, True],
                "l4": ["a", 2, True, None],
                "meta": {"region": "us-east", "tier": i % 3, "note": None},
            }
            for i in range(50)
        ]
        payload_box[0] = plain_50
        expected_plain = _expected_json_bytes(plain_50)
        for _ in range(2):
            st, _, body = await _run_asgi(app, "/pure")
            assert st == 200 and body == expected_plain

        # 5B: Subclass traps & non-str dict keys
        class _CustomDict(dict[str, Any]):
            def items(self) -> Any:
                return [("override", 42)]

        class _CustomList(list[Any]):
            def __iter__(self) -> Any:
                return iter([99, 100])

        class _CustomStr(str):
            pass

        class _CustomInt(int):
            pass

        trap_cases: list[Any] = [
            [_CustomDict({"raw": 1})],
            [_CustomList([1, 2, 3])],
            [{"s": _CustomStr("hi"), "i": _CustomInt(5), "nt": _NamedPair(1, "y")}],
            [{1: "one", False: "f", None: "n"}],
            [{"_sa_hidden": 1, "visible": 2}],
        ]
        for tc in trap_cases:
            payload_box[0] = tc
            expected_tc = _expected_json_bytes(tc)
            st, _, body = await _run_asgi(app, "/pure")
            assert st == 200 and body == expected_tc

        # 5C: json.dumps monkeypatch bypasses fast path
        orig_dumps = json.dumps
        seen_dumps: list[int] = []

        def _spy_dumps(obj: Any, **kw: Any) -> str:
            seen_dumps.append(1)
            return orig_dumps(obj, **kw)

        monkeypatch.setattr(json, "dumps", _spy_dumps)
        payload_box[0] = [{"a": 1, "b": ["x", "y", "z"]}]
        st, _, body = await _run_asgi(app, "/pure")
        assert st == 200 and body == b'[{"a":1,"b":["x","y","z"]}]'
        assert len(seen_dumps) == 1

    asyncio.run(_scenario())


def test_pr61_cprofile_structural_and_serializer_override_lock() -> None:
    """Lock zero cellvars, instance/class __pydantic_serializer__ overrides, and cProfile fast paths."""
    assert routing_mod._prepare_json_response_value.__code__.co_cellvars == ()
    assert routing_mod._prepare_dict_list_json_value.__code__.co_cellvars == ()
    assert routing_mod._prepare_dataclass_list_json_value.__code__.co_cellvars == ()
    assert routing_mod._try_serialize_unannotated_json_bytes.__code__.co_cellvars == ()
    assert routing_mod._try_serialize_model_envelope_bytes.__code__.co_cellvars == ()
    assert routing_mod._try_serialize_base_model_list_bytes.__code__.co_cellvars == ()
    assert routing_mod._try_serialize_single_base_model_bytes.__code__.co_cellvars == ()
    assert routing_mod._get_fast_dc_json_meta.__code__.co_cellvars == ()

    async def _scenario() -> None:
        # 6A: Instance-level __pydantic_serializer__ override (single, list, envelope)
        class _FakeSer:
            def to_json(self, *a: Any, **kw: Any) -> bytes:
                return b'{"fake":1}'

            def to_python(self, *a: Any, **kw: Any) -> dict[str, int]:
                return {"fake": 1}

        m_ser = _ItemOut(item_id=8, name="ser")
        m_ser.__dict__["__pydantic_serializer__"] = _FakeSer()
        m_norm = _ItemOut(item_id=1, name="ok")

        payload_box: list[Any] = [None]
        app = FastAPI()

        @app.get("/override")
        async def _ep_ovr():
            return payload_box[0]

        for payload in (m_ser, [m_norm, m_ser], {"a": m_norm, "b": m_ser}):
            payload_box[0] = payload
            expected = _expected_json_bytes(payload)
            st, _, body = await _run_asgi(app, "/override")
            assert st == 200 and body == expected

        # 6A2: polymorphic_serialization & json_encoders with NaN must raise ValueError (not null)
        class _PolyBase(BaseModel):
            model_config = ConfigDict(polymorphic_serialization=True)
            x: int

        class _PolySub(_PolyBase):
            y: float

        class _PolyWrap(BaseModel):
            model_config = ConfigDict(polymorphic_serialization=True)
            child: _PolyBase

        poly_nan = _PolyWrap(child=_PolySub(x=1, y=float("nan")))
        for payload in (poly_nan, [poly_nan], {"w": poly_nan}):
            payload_box[0] = payload
            with pytest.raises(ValueError):
                await _run_asgi(app, "/override")

        with pytest.warns(DeprecationWarning):

            class _JsonEncCustom(BaseModel):
                model_config = ConfigDict(
                    json_encoders={int: lambda v: {"_sa_secret": v, "v": v + 1}}
                )
                a: int

        jenc = _JsonEncCustom(a=1)
        for payload in (jenc, [jenc], {"j": jenc}):
            payload_box[0] = payload
            expected = _expected_json_bytes(payload)
            st, _, body = await _run_asgi(app, "/override")
            assert st == 200 and body == expected
            assert b"_sa_secret" not in body

        # 6B: cProfile structural verification across all 5 unannotated archetypes
        models_20 = [_ItemOut(item_id=i, name=f"m-{i}") for i in range(20)]
        env_20 = {"ok": True, "count": 20, "items": models_20}
        dc_20 = [
            _ProductDC(
                id=i,
                sku=f"SKU-{i:04d}",
                price=_PriceDC(amount=decimal.Decimal("19.95"), currency="USD"),
                active=i % 2 == 0,
                status=_StatusEnum.ACTIVE,
                tags=[_TagDC("fast", 1), _TagDC("hot", 2)],
                created_at=_NOW,
                uid=_UID,
            )
            for i in range(20)
        ]
        rich_20 = [
            {
                "id": i,
                "uid": _UID,
                "ts": _NOW,
                "amt": decimal.Decimal("19.95"),
                "st": _StatusEnum.ACTIVE,
                "meta": {"ok": True},
            }
            for i in range(20)
        ]
        plain_50 = [
            {
                "id": i,
                "name": f"item-{i}",
                "tags": ["a", "b", "c"],
                "meta": {"region": "us-east", "tier": i % 3},
            }
            for i in range(50)
        ]

        @app.get("/p-models")
        async def _ep_pm():
            return models_20

        @app.get("/p-env")
        async def _ep_pe():
            return env_20

        @app.get("/p-dc")
        async def _ep_pd():
            return dc_20

        @app.get("/p-rich")
        async def _ep_pr():
            return rich_20

        @app.get("/p-plain")
        async def _ep_pp():
            return plain_50

        async def _profile(path: str, n: int = 30) -> dict[str, int]:
            for _ in range(3):
                st, _, _ = await _run_asgi(app, path)
                assert st == 200
            prof = cProfile.Profile()
            prof.enable()
            for _ in range(n):
                st, _, _ = await _run_asgi(app, path)
                assert st == 200
            prof.disable()
            counts: dict[str, int] = {}
            for e in prof.getstats():
                code = e.code
                key = code if isinstance(code, str) else code.co_qualname
                counts[key] = counts.get(key, 0) + e.callcount
            return counts

        c_models = await _profile("/p-models", 30)
        assert (
            c_models.get(
                "<method 'to_json' of 'pydantic_core._pydantic_core.SchemaSerializer' objects>",
                0,
            )
            == 30
        )
        assert c_models.get("jsonable_encoder", 0) == 0

        c_env = await _profile("/p-env", 30)
        assert (
            c_env.get(
                "<method 'to_json' of 'pydantic_core._pydantic_core.SchemaSerializer' objects>",
                0,
            )
            == 30
        )
        assert c_env.get("jsonable_encoder", 0) == 0
        assert c_env.get("_encode_sequence", 0) == 0

        c_dc = await _profile("/p-dc", 30)
        assert c_dc.get("decimal_encoder", 0) == 0
        # 1 outer + at most 3 warm-up subcalls on item 0 per request (down from 41/req = 1230!)
        assert c_dc.get("_prepare_json_response_value", 0) <= 150

        c_rich = await _profile("/p-rich", 30)
        assert c_rich.get("decimal_encoder", 0) == 0
        # 1 outer + 1 enum warm-up on item 0 per request (down from 21/req = 630!)
        assert c_rich.get("_prepare_json_response_value", 0) <= 60

        c_plain = await _profile("/p-plain", 30)
        assert c_plain.get("<method 'issuperset' of 'frozenset' objects>", 0) == 0

    asyncio.run(_scenario())


def test_pr61_gate2_pass1_adversarial_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RED->GREEN locks for Gate-2 Pass-1 findings:
    1. Lone surrogates in model envelopes preserve upstream exception type & model_dump() side-effect order.
    2. Heterogeneous / fallback list[BaseModel] invokes _try_serialize_base_model_list_bytes only once.
    3. Coverage locks: len>=2 nested BaseModel subclass stripping & Decimal fields under _LIST_ANY_TO_JSON,
       Decimal('sNaN'), and base-class MRO (len(mro) > 2) dataclass @property / __getattr__ invalidation.
    """

    async def _scenario() -> None:
        payload_box: list[Any] = [None]
        app = FastAPI()

        @app.get("/g2")
        async def _ep_g2():
            return payload_box[0]

        # Finding 1A: Lone surrogate before invalid UTF-8 bytes must raise UnicodeDecodeError (not UnicodeEncodeError)
        payload_box[0] = {
            "m": _ItemOut(item_id=1, name="ok"),
            "s": "\ud800",
            "bad_bytes": b"\xff",
        }
        with pytest.raises(UnicodeDecodeError):
            await _run_asgi(app, "/g2")

        # Finding 1B: Lone surrogate in dict value / dict key / list item / Enum value must still invoke sibling model_dump()
        class _CustomSideEffectError(RuntimeError):
            pass

        dump_calls: list[int] = []

        class _SideEffectModel(BaseModel):
            x: int = 1

            def model_dump(self, *a: Any, **kw: Any) -> dict[str, Any]:
                dump_calls.append(1)
                return {"x": self.x}

        class _BoomModel(BaseModel):
            x: int = 1

            def model_dump(self, *a: Any, **kw: Any) -> dict[str, Any]:
                raise _CustomSideEffectError("boom-before-render")

        class _SurrogateEnum(enum.Enum):
            S = "\ud800"

        surrogate_side_effect_payloads: list[Any] = [
            {"s": "\ud800", "m": _SideEffectModel()},
            {"\ud800": 1, "m": _SideEffectModel()},
            ["\ud800", _SideEffectModel()],
            {"e": _SurrogateEnum.S, "m": _SideEffectModel()},
            {
                "m": _ItemOut(item_id=1, name="ok"),
                "s": "\ud800",
                "m2": _SideEffectModel(),
            },
            [_ItemOut(item_id=1, name="ok"), "\ud800", _SideEffectModel()],
            [_ItemOut(item_id=1, name="ok"), _SurrogateEnum.S, _SideEffectModel()],
        ]
        for pl in surrogate_side_effect_payloads:
            dump_calls.clear()
            payload_box[0] = pl
            with pytest.raises(UnicodeEncodeError):
                await _run_asgi(app, "/g2")
            assert len(dump_calls) == 1

        # Custom model_dump exception after lone surrogate must raise the custom exception, NOT UnicodeEncodeError
        for pl in (
            {"s": "\ud800", "m": _BoomModel()},
            {"\ud800": 1, "m": _BoomModel()},
            ["\ud800", _BoomModel()],
            {"e": _SurrogateEnum.S, "m": _BoomModel()},
        ):
            payload_box[0] = pl
            with pytest.raises(_CustomSideEffectError, match="boom-before-render"):
                await _run_asgi(app, "/g2")

        # Finding 2: Heterogeneous list[BaseModel] calls _try_serialize_base_model_list_bytes only once
        orig_bulk = routing_mod._try_serialize_base_model_list_bytes
        bulk_calls: list[int] = []

        def _spy_bulk(raw_list: list[Any]) -> bytes | None:
            bulk_calls.append(1)
            return orig_bulk(raw_list)

        monkeypatch.setattr(
            routing_mod, "_try_serialize_base_model_list_bytes", _spy_bulk
        )
        for het in (
            [_ItemOut(item_id=1, name="a"), _OtherModel(label="b", count=2)],
            {"items": [_ItemOut(item_id=1, name="a"), _OtherModel(label="b", count=2)]},
        ):
            bulk_calls.clear()
            payload_box[0] = het
            expected = _expected_json_bytes(het)
            st, _, body = await _run_asgi(app, "/g2")
            assert st == 200 and body == expected
            assert len(bulk_calls) == 1
        monkeypatch.undo()

        # Finding 3A: len >= 2 nested BaseModel subclass stripping under _LIST_ANY_TO_JSON
        nested_sub_list = [
            _ItemOut(item_id=1, name="a", sub=_ItemSubExtra(code="s1")),
            _ItemOut(item_id=2, name="b", sub=_ItemSubExtra(code="s2")),
            _ItemOut(item_id=3, name="c", sub=_ItemSubExtra(code="s3")),
        ]
        payload_box[0] = nested_sub_list
        expected_nsl = _expected_json_bytes(nested_sub_list)
        assert b"hidden_sub" not in expected_nsl
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == expected_nsl

        # Finding 3B: len >= 2 list[BaseModel] with Decimal fields (JSON string parity under _LIST_ANY_TO_JSON)
        class _DecModel(BaseModel):
            amt: decimal.Decimal
            label: str

        dec_models = [
            _DecModel(amt=decimal.Decimal("19.95"), label="a"),
            _DecModel(amt=decimal.Decimal("0.00"), label="b"),
            _DecModel(amt=decimal.Decimal("100"), label="c"),
        ]
        payload_box[0] = dec_models
        expected_dm = _expected_json_bytes(dec_models)
        assert b'"19.95"' in expected_dm
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == expected_dm

        # Finding 3C: Decimal('sNaN') raises ValueError in rich dicts & dataclasses
        payload_box[0] = [{"d": decimal.Decimal("sNaN")}]
        with pytest.raises(ValueError):
            await _run_asgi(app, "/g2")
        payload_box[0] = [
            _PriceDC(amount=decimal.Decimal("1.50"), currency="USD"),
            _PriceDC(amount=decimal.Decimal("sNaN"), currency="USD"),
        ]
        with pytest.raises(ValueError):
            await _run_asgi(app, "/g2")

        # Finding 3D: Base-class MRO (len(mro) > 2) dynamic @property & __getattr__ invalidation
        @dataclasses.dataclass
        class _BaseDC:
            val: int = 1

        @dataclasses.dataclass
        class _ChildDC(_BaseDC):
            tag: str = "a"

        assert len(_ChildDC.__mro__) > 2
        payload_box[0] = [_ChildDC(val=10, tag="x"), _ChildDC(val=20, tag="y")]
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == b'[{"val":10,"tag":"x"},{"val":20,"tag":"y"}]'

        base_any: Any = _BaseDC
        base_any.val = property(lambda self: 777)
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == b'[{"val":777,"tag":"x"},{"val":777,"tag":"y"}]'

        @dataclasses.dataclass
        class _BaseDC2:
            k: int = 1

        @dataclasses.dataclass
        class _ChildDC2(_BaseDC2):
            m: str = "ok"

        c2_a = _ChildDC2(k=1, m="ok")
        c2_b = _ChildDC2(k=2, m="ok")
        payload_box[0] = [c2_a, c2_b]
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == b'[{"k":1,"m":"ok"},{"k":2,"m":"ok"}]'

        del c2_b.k
        base2_any: Any = _BaseDC2
        base2_any.__getattr__ = lambda self, name: 888 if name == "k" else None
        st, _, body = await _run_asgi(app, "/g2")
        assert st == 200 and body == _expected_json_bytes([c2_a, c2_b])

    asyncio.run(_scenario())
