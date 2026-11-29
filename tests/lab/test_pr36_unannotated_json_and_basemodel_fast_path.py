import asyncio
import cProfile
import datetime
import decimal
import enum
import gc
import json
import pstats
import uuid
import weakref
from collections.abc import MutableMapping
from typing import Any

import fastapi.routing as routing_mod
import pytest
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient
from pydantic import (
    BaseModel,
    ConfigDict,
    RootModel,
    computed_field,
    field_serializer,
)
from pydantic.alias_generators import to_camel
from starlette.responses import JSONResponse


class _Role(enum.Enum):
    ADMIN = "admin"
    USER = "user"


class _Tag(BaseModel):
    key: str
    val: str


class _Item(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)
    item_id: int
    display_name: str
    price: float
    active: bool
    amount: decimal.Decimal
    uid: uuid.UUID
    created_at: datetime.datetime
    role: _Role
    tags: list[_Tag]


def _make_items(n: int) -> list[_Item]:
    return [
        _Item(
            item_id=i,
            display_name=f"item-{i}-中文🎉",
            price=9.5 + i,
            active=(i % 2 == 0),
            amount=decimal.Decimal("12.34"),
            uid=uuid.UUID("12345678-1234-5678-1234-567812345678"),
            created_at=datetime.datetime(2026, 1, 2, 3, 4, 5),
            role=_Role.ADMIN if i % 2 == 0 else _Role.USER,
            tags=[_Tag(key="env", val="prod"), _Tag(key="tier", val="gold")],
        )
        for i in range(n)
    ]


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
    return int(msgs[0]["status"]), bytes(msgs[1]["body"]), list(msgs[0]["headers"])


def test_unannotated_basemodel_list_and_dict_skip_jsonable_encoder_and_render() -> None:
    app = FastAPI()
    items_50 = _make_items(50)
    one_item = items_50[0]
    raw_dict = {
        "status": "ok",
        "msg": "你好🎉",
        "items": [{"id": i, "ok": True, "score": 1.5, "meta": None} for i in range(10)],
    }

    @app.get("/models", response_model=None)
    async def get_models() -> Any:
        return items_50

    @app.get("/model", response_model=None)
    async def get_model() -> Any:
        return one_item

    @app.get("/dict", response_model=None)
    async def get_dict() -> Any:
        return raw_dict

    expected_models = JSONResponse(jsonable_encoder(items_50))
    expected_model = JSONResponse(jsonable_encoder(one_item))
    expected_dict = JSONResponse(jsonable_encoder(raw_dict))

    # Warmup
    st, body, hdrs = asyncio.run(_asgi_get(app, "/models"))
    assert st == 200
    assert body == expected_models.body
    assert hdrs == expected_models.raw_headers

    st1, body1, hdrs1 = asyncio.run(_asgi_get(app, "/model"))
    assert st1 == 200
    assert body1 == expected_model.body
    assert hdrs1 == expected_model.raw_headers

    st2, body2, hdrs2 = asyncio.run(_asgi_get(app, "/dict"))
    assert st2 == 200
    assert body2 == expected_dict.body
    assert hdrs2 == expected_dict.raw_headers

    async def _run_batch() -> None:
        for _ in range(15):
            assert (await _asgi_get(app, "/models"))[1] == expected_models.body
            assert (await _asgi_get(app, "/model"))[1] == expected_model.body
            assert (await _asgi_get(app, "/dict"))[1] == expected_dict.body

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_batch())
    finally:
        pr.disable()

    ps: Any = pstats.Stats(pr)
    je_calls = 0
    render_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "encoders.py" in filename and funcname == "jsonable_encoder":
            je_calls += nc
        if "responses.py" in filename and funcname == "render":
            render_calls += nc

    assert je_calls == 0, f"Expected 0 jsonable_encoder calls, got {je_calls}"
    assert render_calls == 0, (
        f"Expected 0 JSONResponse.render calls, got {render_calls}"
    )


def test_jsonable_encoder_basemodel_skips_redundant_second_dict_walk() -> None:
    items_50 = _make_items(50)
    expected = [m.model_dump(mode="json", by_alias=True) for m in items_50]

    pr = cProfile.Profile()
    pr.enable()
    try:
        encoded = jsonable_encoder(items_50)
    finally:
        pr.disable()

    assert encoded == expected

    ps: Any = pstats.Stats(pr)
    encode_dict_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "encoders.py" in filename and funcname == "_encode_dict":
            encode_dict_calls += nc

    assert encode_dict_calls == 0, (
        f"Expected 0 _encode_dict calls on clean BaseModel list, got {encode_dict_calls}"
    )


def test_unannotated_fast_path_safety_nan_sa_construct_overrides_and_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class _FloatModel(BaseModel):
        val: float

    class _NestedFloatModel(BaseModel):
        scores: list[float]

    class _ExtraAllow(BaseModel):
        model_config = ConfigDict(extra="allow")
        name: str

    class _CustomDump(BaseModel):
        name: str

        def model_dump(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            return {"custom": self.name, "_sa_secret": "drop-me"}

    class _WithComputed(BaseModel):
        a: int

        @computed_field
        @property
        def doubled(self) -> int:
            return self.a * 2

    class _WithSerializer(BaseModel):
        a: int

        @field_serializer("a")
        def ser_a(self, v: int) -> str:
            return f"v={v}"

    class _MyRoot(RootModel[list[int]]):
        pass

    class _WithDictField(BaseModel):
        meta: dict[str, Any]

    class _FloatSub(float):
        pass

    float_node_cls: Any = type(
        "_FloatNode",
        (BaseModel,),
        {
            "__annotations__": {"val": float, "child": "_FloatNode | None"},
            "child": None,
        },
    )
    float_node_cls.model_rebuild(_types_namespace={"_FloatNode": float_node_cls})

    @app.get("/nan-model", response_model=None)
    async def ep_nan_model() -> Any:
        return _FloatModel(val=float("nan"))

    @app.get("/nan-float-sub", response_model=None)
    async def ep_nan_float_sub() -> Any:
        return _FloatModel.model_construct(val=_FloatSub("nan"))

    @app.get("/nan-recursive-float", response_model=None)
    async def ep_nan_recursive_float() -> Any:
        return float_node_cls(val=1.0, child=float_node_cls(val=float("nan")))

    @app.get("/nan-construct-nonfloat", response_model=None)
    async def ep_nan_construct_nonfloat() -> Any:
        return _Tag.model_construct(key="ok", val=float("nan"))

    @app.get("/inf-list", response_model=None)
    async def ep_inf_list() -> Any:
        return [_FloatModel(val=1.0), _FloatModel(val=float("inf"))]

    @app.get("/nested-nan", response_model=None)
    async def ep_nested_nan() -> Any:
        return _NestedFloatModel(scores=[1.0, float("nan")])

    @app.get("/nan-dict", response_model=None)
    async def ep_nan_dict() -> Any:
        return {"x": float("nan")}

    @app.get("/sa-construct", response_model=None)
    async def ep_sa_construct() -> Any:
        return _Tag.model_construct(
            key="ok", val={"_sa_instance_state": "strip", "keep": 1}
        )

    @app.get("/sa-dict", response_model=None)
    async def ep_sa_dict() -> Any:
        return {"_sa_instance_state": "strip", "keep": 2}

    @app.get("/extra-allow", response_model=None)
    async def ep_extra_allow() -> Any:
        return _ExtraAllow(name="x", _sa_internal="drop", other="stay")

    @app.get("/custom-dump", response_model=None)
    async def ep_custom_dump() -> Any:
        return _CustomDump(name="hi")

    @app.get("/computed", response_model=None)
    async def ep_computed() -> Any:
        return _WithComputed(a=21)

    @app.get("/serializer", response_model=None)
    async def ep_serializer() -> Any:
        return _WithSerializer(a=7)

    @app.get("/root", response_model=None)
    async def ep_root() -> Any:
        return _MyRoot([1, 2, 3])

    @app.get("/dict-field", response_model=None)
    async def ep_dict_field() -> Any:
        return _WithDictField(meta={"_sa_x": 1, "ok": True})

    @app.get("/clean-tag", response_model=None)
    async def ep_clean_tag() -> Any:
        return _Tag(key="a", val="b")

    # 1. NaN / Inf MUST raise ValueError under allow_nan=False in every shape
    with TestClient(app, raise_server_exceptions=True) as client:
        for path in (
            "/nan-model",
            "/nan-float-sub",
            "/nan-recursive-float",
            "/inf-list",
            "/nested-nan",
            "/nan-dict",
        ):
            with pytest.raises(ValueError, match="Out of range float"):
                client.get(path)

        # model_construct with NaN in a non-float field falls back cleanly via
        # warnings="error" on to_json, matching baseline jsonable_encoder + JSONResponse
        # output ({"key": "ok", "val": None}) with exactly 1 UserWarning (not 2).
        with pytest.warns(UserWarning) as rec_nan:
            r_nan_c = client.get("/nan-construct-nonfloat")
            assert r_nan_c.status_code == 200
            assert r_nan_c.json() == {"key": "ok", "val": None}
        assert len(rec_nan) == 1

        # 2. _sa keys stripped everywhere (model_construct emits exactly 1 warning, not 2)
        with pytest.warns(UserWarning) as rec_sa:
            assert client.get("/sa-construct").json() == {
                "key": "ok",
                "val": {"keep": 1},
            }
        assert len(rec_sa) == 1
        assert client.get("/sa-dict").json() == {"keep": 2}
        assert client.get("/extra-allow").json() == {"name": "x", "other": "stay"}
        assert client.get("/custom-dump").json() == {"custom": "hi"}
        assert client.get("/computed").json() == {"a": 21, "doubled": 42}
        assert client.get("/serializer").json() == {"a": "v=7"}
        assert client.get("/root").json() == [1, 2, 3]
        assert client.get("/dict-field").json() == {"meta": {"ok": True}}

        # 3. exclude_none=True on jsonable_encoder still strips None inside nested dicts
        m_none = _WithDictField(meta={"a": 1, "b": None})
        assert jsonable_encoder(m_none, exclude_none=True) == {"meta": {"a": 1}}

        # 4. Monkeypatching routing.jsonable_encoder, JSONResponse.render, or json.dumps falls back cleanly
        je_hits: list[bool] = []
        orig_je = routing_mod.jsonable_encoder

        def spy_je(*args: Any, **kwargs: Any) -> Any:
            je_hits.append(True)
            return orig_je(*args, **kwargs)

        monkeypatch.setattr(routing_mod, "jsonable_encoder", spy_je)
        assert client.get("/clean-tag").json() == {"key": "a", "val": "b"}
        assert len(je_hits) == 1
        monkeypatch.undo()

        render_hits: list[bool] = []
        orig_render = JSONResponse.render

        def spy_render(self: JSONResponse, content: Any) -> bytes:
            render_hits.append(True)
            return orig_render(self, content)

        monkeypatch.setattr(JSONResponse, "render", spy_render)
        assert client.get("/clean-tag").json() == {"key": "a", "val": "b"}
        assert len(render_hits) == 1
        monkeypatch.undo()

        dumps_hits: list[bool] = []
        orig_dumps = json.dumps

        def spy_dumps(*args: Any, **kwargs: Any) -> str:
            dumps_hits.append(True)
            return orig_dumps(*args, **kwargs)

        monkeypatch.setattr(json, "dumps", spy_dumps)
        assert client.get("/clean-tag").json() == {"key": "a", "val": "b"}
        assert len(dumps_hits) == 1
        monkeypatch.undo()

        enc_hits: list[bool] = []
        orig_enc = json.JSONEncoder

        class _SpyEncoder(orig_enc):
            def encode(self, o: Any) -> str:
                enc_hits.append(True)
                return super().encode(o)

        monkeypatch.setattr(json, "JSONEncoder", _SpyEncoder)
        assert client.get("/clean-tag").json() == {"key": "a", "val": "b"}
        assert len(enc_hits) == 1
        monkeypatch.undo()

        # Temporary BaseModel.model_dump patch BEFORE a class is first cached must NOT
        # poison _base_model_to_json_cache after unpatching.
        class _FreshModel(BaseModel):
            x: int

        @app.get("/fresh-model", response_model=None)
        async def ep_fresh_model() -> Any:
            return _FreshModel(x=42)

        dump_hits: list[bool] = []
        orig_dump = BaseModel.model_dump

        def spy_dump(self: BaseModel, *args: Any, **kwargs: Any) -> dict[str, Any]:
            dump_hits.append(True)
            return orig_dump(self, *args, **kwargs)

        monkeypatch.setattr(BaseModel, "model_dump", spy_dump)
        assert client.get("/fresh-model").json() == {"x": 42}
        assert len(dump_hits) == 1
        monkeypatch.undo()

        # After unpatching, _FreshModel must now use the direct to_json fast path
        dump_hits.clear()
        assert client.get("/fresh-model").json() == {"x": 42}
        assert routing_mod._get_base_model_to_json_info(_FreshModel)[0] is True

    # 5. Zero GC leaks on 50 dynamically created self-referential BaseModel classes (F-MEM-1)
    def _run_one_dynamic_node(idx: int) -> weakref.ReferenceType[type[BaseModel]]:
        dyn_app = FastAPI()
        cls_name = f"_DynNode{idx}"
        node_cls: Any = type(
            cls_name,
            (BaseModel,),
            {
                "__annotations__": {"name": str, "child": f"{cls_name} | None"},
                "child": None,
            },
        )
        node_cls.model_rebuild(_types_namespace={cls_name: node_cls})
        ref: weakref.ReferenceType[type[BaseModel]] = weakref.ref(node_cls)

        @dyn_app.get("/node", response_model=None)
        async def _get_node() -> Any:
            return node_cls(name=f"n{idx}", child=node_cls(name="leaf"))

        st_n, body_n, _ = asyncio.run(_asgi_get(dyn_app, "/node"))
        assert st_n == 200
        assert json.loads(body_n) == {
            "name": f"n{idx}",
            "child": {"name": "leaf", "child": None},
        }
        return ref

    refs = [_run_one_dynamic_node(i) for i in range(50)]
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"Leaked {alive}/50 dynamic self-referential BaseModel classes"
