import cProfile
import datetime
import decimal
import enum
import gc
import hashlib
import json
import math
import pstats
import threading
import uuid
import warnings
import weakref
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, Depends, FastAPI, Header, Query
from fastapi import routing as fastapi_routing
from fastapi._compat import v2 as compat_v2
from fastapi.openapi import utils as openapi_utils
from fastapi.openapi.models import OpenAPI
from fastapi.utils import create_model_field
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    computed_field,
    field_serializer,
)


class _PR81Color(enum.Enum):
    BLUE = "blue"


class _PR81Model(BaseModel):
    id: int
    name: str
    score: float = 1.5

    @computed_field
    def label(self) -> str:
        return f"{self.id}:{self.name}"


class _PR81InfStr(BaseModel):
    model_config = ConfigDict(ser_json_inf_nan="strings")
    val: float = float("inf")


def test_pr81_openapi_serialization_edge_cases_and_parity() -> None:
    app = FastAPI(title="PR81 Parity", version="1.2.3")

    @app.get(
        "/extra-none-sa",
        openapi_extra={
            "x-top-null": None,
            "x-nested": {"keep": 1, "drop": None, "_sa_instance_state": "secret"},
            "x-list-null": [1, None, "a"],
            "x-rich": {
                "dec": decimal.Decimal("2.50"),
                "uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
                "dt": datetime.datetime(2026, 3, 4, 5, 6, 7),
                "col": _PR81Color.BLUE,
                "raw": b"xyz",
            },
            "x-int-keys": {2: "two", True: "yes"},
            "_sa_root": "drop_me",
        },
    )
    async def ep_extra(
        q: Annotated[str | None, Query()] = None,
        x_tok: Annotated[str | None, Header()] = None,
    ) -> _PR81Model:
        return _PR81Model(id=1, name=q or x_tok or "ok")

    @app.get(
        "/extra-nan-inf",
        openapi_extra={
            "x-nan": float("nan"),
            "x-inf": float("inf"),
            "x-inf-model": _PR81InfStr(),
        },
    )
    async def ep_nan() -> dict[str, int]:
        return {"ok": 1}

    @app.get("/extra-surrogate", openapi_extra={"x-surr": "\ud800"})
    async def ep_surrogate() -> dict[str, int]:
        return {"ok": 1}

    @app.get(
        "/with-responses/{item_id}",
        responses={
            404: {
                "model": _PR81Model,
                "description": "Not found",
                "content": {"application/json": {"example": {"id": 0, "name": "none"}}},
            },
            409: {"description": "Conflict"},
        },
    )
    async def ep_resp(item_id: int) -> _PR81Model:
        return _PR81Model(id=item_id, name="r")

    # Duplicate operationId warning parity
    @app.get("/dup1", operation_id="dup_op_pr81")
    async def ep_dup1() -> dict[str, int]:
        return {"v": 1}

    @app.get("/dup2", operation_id="dup_op_pr81")
    async def ep_dup2() -> dict[str, int]:
        return {"v": 2}

    # Webhook + callback + included router
    cb_router = APIRouter()

    @cb_router.post("{$callback_url}/notify")
    def cb_notify(body: _PR81Model) -> dict[str, bool]:
        return {"ok": True}

    sub = APIRouter(prefix="/v1", tags=["v1"])

    @sub.post("/create", callbacks=cb_router.routes)
    async def sub_create(body: _PR81Model) -> _PR81Model:
        return body

    app.include_router(sub)

    @app.webhooks.post("on-event")
    def wh_event(body: _PR81Model) -> dict[str, bool]:
        return {"ok": True}

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        schema = app.openapi()

    assert any("Duplicate Operation ID dup_op_pr81" in str(w.message) for w in caught)

    op_extra = schema["paths"]["/extra-none-sa"]["get"]
    assert "x-top-null" not in op_extra
    assert "_sa_root" not in op_extra
    assert op_extra["x-nested"] == {"keep": 1}
    assert op_extra["x-list-null"] == [1, None, "a"]
    assert op_extra["x-rich"]["col"] == "blue"
    assert op_extra["x-rich"]["raw"] == "xyz"
    assert op_extra["x-int-keys"]["2"] == "two"
    assert len(op_extra["x-int-keys"]) == 2

    op_nan = schema["paths"]["/extra-nan-inf"]["get"]
    assert "x-nan" not in op_nan
    assert "x-inf" not in op_nan
    assert math.isinf(op_nan["x-inf-model"]["val"])

    op_surr = schema["paths"]["/extra-surrogate"]["get"]
    assert op_surr["x-surr"] == "\ud800"

    op_resp = schema["paths"]["/with-responses/{item_id}"]["get"]
    assert op_resp["responses"]["404"]["description"] == "Not found"
    assert op_resp["responses"]["404"]["content"]["application/json"]["example"] == {
        "id": 0,
        "name": "none",
    }
    assert "on-event" in schema["webhooks"]
    assert "callbacks" in schema["paths"]["/v1/create"]["post"]

    # separate_input_output_schemas=False with @computed_field parity
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        s_combined = openapi_utils.get_openapi(
            title="Combined",
            version="1.0",
            routes=app.routes,
            separate_input_output_schemas=False,
        )
    assert "_PR81Model-Input" in s_combined["components"]["schemas"]
    assert "_PR81Model-Output" in s_combined["components"]["schemas"]

    # Custom RouteContext subclass passed directly to get_openapi(routes=...)
    class _CustomRouteContext(fastapi_routing.RouteContext):
        pass

    custom_app = FastAPI()

    @custom_app.get("/custom-rc")
    async def ep_crc(q: str = "x") -> dict[str, str]:
        return {"q": q}

    wrapped_routes = [
        _CustomRouteContext(r)
        for r in custom_app.routes
        if isinstance(r, fastapi_routing.APIRoute)
    ]
    s_crc = openapi_utils.get_openapi(
        title="CustomRC", version="1.0", routes=wrapped_routes
    )
    assert "/custom-rc" in s_crc["paths"]


def test_pr81_monkeypatch_guards_observed(monkeypatch: pytest.MonkeyPatch) -> None:
    app = FastAPI(title="PR81 Guards")
    sub = APIRouter(prefix="/g")

    @sub.get("/item/{item_id}")
    async def ep_item(
        item_id: int, q: Annotated[str | None, Query()] = None
    ) -> dict[str, Any]:
        return {"id": item_id, "q": q}

    app.include_router(sub)

    def _run_openapi() -> dict[str, Any]:
        return openapi_utils.get_openapi(
            title="Guard", version="1.0", routes=app.routes
        )

    # 1. jsonable_encoder monkeypatch
    oai_utils: Any = openapi_utils
    je_hits = 0
    orig_je = oai_utils.jsonable_encoder

    def _spy_je(*a: Any, **kw: Any) -> Any:
        nonlocal je_hits
        je_hits += 1
        return orig_je(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "jsonable_encoder", _spy_je)
        _ = _run_openapi()
    assert je_hits >= 1

    # 2. OpenAPI.model_dump monkeypatch
    md_hits = 0
    orig_md = OpenAPI.model_dump

    def _spy_md(self: Any, *a: Any, **kw: Any) -> Any:
        nonlocal md_hits
        md_hits += 1
        return orig_md(self, *a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(OpenAPI, "model_dump", _spy_md)
        _ = _run_openapi()
    assert md_hits >= 1

    # 3. json.loads monkeypatch
    jl_hits = 0
    orig_jl = json.loads

    def _spy_jl(*a: Any, **kw: Any) -> Any:
        nonlocal jl_hits
        jl_hits += 1
        return orig_jl(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(json, "loads", _spy_jl)
        s = _run_openapi()
    assert "/g/item/{item_id}" in s["paths"]
    assert jl_hits == 0

    # 4. get_definitions monkeypatch
    gd_hits = 0
    orig_gd = oai_utils.get_definitions

    def _spy_gd(*a: Any, **kw: Any) -> Any:
        nonlocal gd_hits
        gd_hits += 1
        return orig_gd(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "get_definitions", _spy_gd)
        _ = _run_openapi()
    assert gd_hits >= 1

    # 5. get_schema_from_model_field monkeypatch
    gs_hits = 0
    orig_gs = oai_utils.get_schema_from_model_field

    def _spy_gs(*a: Any, **kw: Any) -> Any:
        nonlocal gs_hits
        gs_hits += 1
        return orig_gs(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "get_schema_from_model_field", _spy_gs)
        _ = _run_openapi()
    assert gs_hits >= 2

    # 6. get_openapi_operation_metadata & generate_operation_summary monkeypatches
    om_hits = 0
    orig_om = openapi_utils.get_openapi_operation_metadata

    def _spy_om(*a: Any, **kw: Any) -> Any:
        nonlocal om_hits
        om_hits += 1
        return orig_om(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "get_openapi_operation_metadata", _spy_om)
        _ = _run_openapi()
    assert om_hits >= 1

    os_hits = 0
    orig_os = openapi_utils.generate_operation_summary

    def _spy_os(*a: Any, **kw: Any) -> Any:
        nonlocal os_hits
        os_hits += 1
        return orig_os(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "generate_operation_summary", _spy_os)
        _ = _run_openapi()
    assert os_hits >= 1

    # 7. is_body_allowed_for_status_code & iter_route_contexts monkeypatches
    ba_hits = 0
    orig_ba = oai_utils.is_body_allowed_for_status_code

    def _spy_ba(code: Any) -> bool:
        nonlocal ba_hits
        ba_hits += 1
        return bool(orig_ba(code))

    with monkeypatch.context() as mp:
        mp.setattr(openapi_utils, "is_body_allowed_for_status_code", _spy_ba)
        _ = _run_openapi()
    assert ba_hits >= 1

    irc_hits = 0
    orig_irc = fastapi_routing.iter_route_contexts

    def _spy_irc(routes: Any) -> Any:
        nonlocal irc_hits
        irc_hits += 1
        return orig_irc(routes)

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "iter_route_contexts", _spy_irc)
        _ = _run_openapi()
    assert irc_hits >= 1


def test_pr81_get_definitions_isolation_and_concurrent_openapi_determinism() -> None:
    # 1. Public get_definitions() must return isolated schema dicts per aliased field
    f1 = create_model_field(name="a", type_=str | None, default=None)
    f2 = create_model_field(name="b", type_=str | None, default=None)
    fm, _defs = compat_v2.get_definitions(fields=[f1, f2], model_name_map={})
    s1 = fm[(f1, "validation")]
    s2 = fm[(f2, "validation")]
    assert s1 is not s2
    s1["title"] = "Mutated"
    assert "title" not in s2
    if "anyOf" in s1 and "anyOf" in s2:
        assert s1["anyOf"] is not s2["anyOf"]
        s1["anyOf"][0]["description"] = "mutated_nested"
        assert "description" not in s2["anyOf"][0]

    # 2. Multi-threaded get_openapi() produces byte-identical SHA-256 across 6 threads
    app = FastAPI(title="PR81 Threads")

    async def shared_dep(
        q: Annotated[str | None, Query()] = None,
        x_h: Annotated[str | None, Header()] = None,
    ) -> str:
        return q or x_h or ""

    for r in range(5):
        sub = APIRouter(prefix=f"/t{r}")
        for j in range(10):

            def _make(ri: int, ji: int) -> Any:
                async def ep(
                    item_id: int,
                    dep: Annotated[str, Depends(shared_dep)],
                    limit: Annotated[int, Query(ge=1)] = 5,
                ) -> _PR81Model:
                    return _PR81Model(id=item_id, name=f"{ri}-{ji}-{dep}-{limit}")

                ep.__name__ = f"t_{ri}_{ji}"
                return ep

            sub.get(f"/res_{r}_{j}/{{item_id:int}}")(_make(r, j))
        app.include_router(sub)

    barrier = threading.Barrier(6)
    shas: list[str] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def _worker() -> None:
        try:
            barrier.wait()
            schema = openapi_utils.get_openapi(
                title="PR81 Threads", version="1.0", routes=app.routes
            )
            digest = hashlib.sha256(
                json.dumps(schema, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            with lock:
                shas.append(digest)
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(shas) == 6
    assert all(s == shas[0] for s in shas)


def test_pr81_structural_cprofile_cow_isolation_and_dynamic_app_gc() -> None:
    # 1. Shared json_schema_extra dict containing None must NOT be mutated in place
    shared_extra: dict[str, Any] = {"x-drop": None, "x-keep": "ok"}

    class _SharedExtraModel(BaseModel):
        model_config = ConfigDict(json_schema_extra=shared_extra)
        x: int = 1

    extra_app = FastAPI(title="PR81 COW")

    @extra_app.get("/p1")
    async def ep_p1(q: str | None = None) -> _SharedExtraModel:
        return _SharedExtraModel(x=1 if q else 2)

    @extra_app.get("/p2")
    async def ep_p2(q: str | None = None) -> _SharedExtraModel:
        return _SharedExtraModel(x=3 if q else 4)

    s_cow = extra_app.openapi()
    assert shared_extra == {"x-drop": None, "x-keep": "ok"}
    assert "x-drop" not in s_cow["components"]["schemas"]["_SharedExtraModel"]
    assert s_cow["components"]["schemas"]["_SharedExtraModel"]["x-keep"] == "ok"

    # Returned schema must have zero aliased nested lists across operations
    p1_anyof = s_cow["paths"]["/p1"]["get"]["parameters"][0]["schema"]["anyOf"]
    p2_anyof = s_cow["paths"]["/p2"]["get"]["parameters"][0]["schema"]["anyOf"]
    assert p1_anyof is not p2_anyof
    p1_anyof.append({"type": "integer"})
    assert len(p2_anyof) == 2

    # 2. Structural cProfile on 150-route included app cold get_openapi()
    async def shared_dep(
        q: Annotated[str | None, Query()] = None,
        x_tok: Annotated[str | None, Header()] = None,
    ) -> str:
        return q or x_tok or ""

    app = FastAPI(title="PR81 Structural")
    for r in range(10):
        sub = APIRouter(prefix=f"/v1/s{r}")
        for j in range(15):

            def _make(ri: int, ji: int) -> Any:
                if ji % 2 == 0:

                    async def ep_g(
                        item_id: int,
                        dep: Annotated[str, Depends(shared_dep)],
                        limit: Annotated[int, Query(ge=1)] = 10,
                    ) -> list[_PR81Model]:
                        return [_PR81Model(id=item_id, name=f"{ri}-{ji}-{dep}-{limit}")]

                    ep_g.__name__ = f"g_{ri}_{ji}"
                    return ep_g

                async def ep_p(
                    item_id: int,
                    body: _PR81Model,
                    dep: Annotated[str, Depends(shared_dep)],
                ) -> _PR81Model:
                    return _PR81Model(id=item_id, name=f"{body.name}-{dep}")

                ep_p.__name__ = f"p_{ri}_{ji}"
                return ep_p

            if j % 2 == 0:
                sub.get(f"/r_{r}_{j}/{{item_id:int}}")(_make(r, j))
            else:
                sub.post(f"/r_{r}_{j}/{{item_id:int}}")(_make(r, j))
        app.include_router(sub)

    pr = cProfile.Profile()
    pr.enable()
    schema = app.openapi()
    pr.disable()

    assert len(schema["paths"]) == 150
    st: Any = pstats.Stats(pr)
    je_calls = 0
    clean_calls = 0
    irc_calls = 0
    meta_calls = 0
    gs_calls = 0
    for (fname, _ln, fn), (cc, _nc, _tt, _ct, _callers) in st.stats.items():
        norm = fname.replace("\\", "/").lower()
        if norm.endswith("encoders.py") and fn == "jsonable_encoder":
            je_calls += cc
        elif norm.endswith("encoders.py") and fn == "_clean_json_dict_exclude_none":
            clean_calls += cc
        elif norm.endswith("routing.py") and fn == "iter_route_contexts":
            irc_calls += cc
        elif (
            norm.endswith("openapi/utils.py") and fn == "get_openapi_operation_metadata"
        ):
            meta_calls += cc
        elif norm.endswith("_compat/v2.py") and fn == "get_schema_from_model_field":
            gs_calls += cc

    assert je_calls == 0, f"jsonable_encoder called {je_calls} times"
    assert clean_calls == 0, f"_clean_json_dict_exclude_none called {clean_calls} times"
    assert irc_calls == 0, f"iter_route_contexts called {irc_calls} times"
    assert meta_calls == 0, f"get_openapi_operation_metadata called {meta_calls} times"
    assert gs_calls <= 80, f"get_schema_from_model_field called {gs_calls} times"

    # 3. Dynamic app GC check (0/20 alive)
    refs: list[weakref.ReferenceType[FastAPI]] = []
    for k in range(20):
        da = FastAPI(title=f"DynPR81_{k}")

        @da.get(f"/d_{k}/{{item_id:int}}")
        async def _dep_ep(item_id: int, q: str | None = None) -> _PR81Model:
            return _PR81Model(id=item_id, name=q or "x")

        _ = da.openapi()
        refs.append(weakref.ref(da))
        del da
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0


def test_pr81_gate2_hardening_edge_cases() -> None:
    """Lock all Gate-2 Pass-1 [P1]/[P3] hardening edge cases."""
    # 1. [P1 #1] Isolated nested BaseModel with ser_json_inf_nan="strings" must
    # preserve float("inf") semantics (not convert to "Infinity" str via to_json).
    app_inf = FastAPI(title="PR81 InfStr Isolated")

    @app_inf.get("/inf", openapi_extra={"x-inf-model": _PR81InfStr()})
    async def ep_inf() -> dict[str, int]:
        return {"ok": 1}

    s_inf = app_inf.openapi()
    inf_val = s_inf["paths"]["/inf"]["get"]["x-inf-model"]["val"]
    assert isinstance(inf_val, float) and math.isinf(inf_val)

    # 2. [P1 #2a] Single-use generator in openapi_extra must NOT be exhausted by
    # speculative ser.to_json when an unrelated route triggers byte-guard fallback.
    app_gen = FastAPI(title="PR81 Generator")

    @app_gen.get("/a", openapi_extra={"x-items": (i for i in range(3))})
    async def ep_gen_a() -> dict[str, int]:
        return {"ok": 1}

    @app_gen.get("/b", description='Example payload: {"a":null}')
    async def ep_gen_b() -> dict[str, int]:
        return {"ok": 1}

    s_gen = app_gen.openapi()
    assert s_gen["paths"]["/a"]["get"]["x-items"] == [0, 1, 2]

    # 3. [P1 #2b] Stateful @field_serializer must be invoked ONLY ONCE even when
    # an unrelated route has ':null' in its description.
    ser_calls = 0

    class _PR81StatefulSer(BaseModel):
        v: int = 1

        @field_serializer("v", when_used="json")
        def _ser_v(self, v: int) -> int:
            nonlocal ser_calls
            ser_calls += 1
            return v * 10

    app_ser = FastAPI(title="PR81 StatefulSer")

    @app_ser.get("/s", openapi_extra={"x-ser": _PR81StatefulSer()})
    async def ep_ser_s() -> dict[str, int]:
        return {"ok": 1}

    @app_ser.get("/n", description='Hint: {"x":null}')
    async def ep_ser_n() -> dict[str, int]:
        return {"ok": 1}

    s_ser = app_ser.openapi()
    assert s_ser["paths"]["/s"]["get"]["x-ser"] == {"v": 10}
    assert ser_calls == 1

    # 4. [P1 #3a] route.responses deep_dict_update with None override must
    # overwrite stale key (then exclude_none drops it) rather than keeping "stale".
    app_resp = FastAPI(title="PR81 RespNoneOverride")

    @app_resp.get(
        "/items",
        responses={
            400: {
                "model": Annotated[str, Field(json_schema_extra={"x-flag": None})],
                "content": {"application/json": {"schema": {"x-flag": "stale"}}},
            }
        },
    )
    async def ep_resp() -> dict[str, str]:
        return {"ok": "yes"}

    s400 = app_resp.openapi()["paths"]["/items"]["get"]["responses"]["400"]["content"][
        "application/json"
    ]["schema"]
    assert "x-flag" not in s400

    # 5. [P1 #3b] Invalid Schema.properties containing None must still fail
    # OpenAPI(**output) Pydantic validation with ValidationError.
    class _PR81BadSchemaModel(BaseModel):
        model_config = ConfigDict(
            json_schema_extra=lambda s: s["properties"].__setitem__("broken", None)
        )
        x: int = 1

    app_bad = FastAPI(title="PR81 BadSchema")

    @app_bad.get("/bad")
    async def ep_bad() -> _PR81BadSchemaModel:
        return _PR81BadSchemaModel()

    with pytest.raises(ValidationError):
        app_bad.openapi()

    # 6. [P1 #4] Large integer exceeding sys.get_int_max_str_digits() (4300 digits)
    # must fall back cleanly instead of raising ValueError in json.loads.
    big_int = 10**5000
    app_big = FastAPI(title="PR81 BigInt")

    @app_big.get("/big", openapi_extra={"x-big": big_int})
    async def ep_big(
        q: int = Query(default=1, openapi_examples={"huge": {"value": big_int}}),
    ) -> dict[str, int]:
        return {"q": q}

    s_big = app_big.openapi()
    assert s_big["paths"]["/big"]["get"]["x-big"] == big_int
    assert (
        s_big["paths"]["/big"]["get"]["parameters"][0]["examples"]["huge"]["value"]
        == big_int
    )

    # 7. [P3 #5] Empty route.methods with non-numeric status_code must not eagerly
    # evaluate is_body_allowed_for_status_code before the methods loop.
    app_empty = FastAPI(title="PR81 EmptyMethods")

    @app_empty.get("/empty")
    async def ep_empty() -> dict[str, int]:
        return {"ok": 1}

    route_empty = app_empty.routes[-1]
    assert isinstance(route_empty, fastapi_routing.APIRoute)
    route_empty_any: Any = route_empty
    route_empty_any.methods = set()
    route_empty_any.status_code = "not-an-int"
    s_empty = app_empty.openapi()
    assert "/empty" not in s_empty.get("paths", {})
