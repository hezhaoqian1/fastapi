"""PR #84 Step 0 Semantic Lock: Bare FieldInfo Slot Init, Scalar ModelField Cache & Path Escape."""

import cProfile
import gc
import hashlib
import json
import pstats
import re
import threading
import typing
import weakref
from typing import Annotated, Any

import pytest
from fastapi import APIRouter, FastAPI, Query, UploadFile, params
from fastapi import utils as fastapi_utils
from fastapi._compat import shared as compat_shared
from fastapi._compat import v2 as compat_v2
from fastapi.dependencies import utils as dep_utils
from fastapi.routing import APIRoute
from pydantic import BaseModel
from pydantic.fields import FieldInfo
from pydantic_core import PydanticUndefined
from starlette.testclient import TestClient


class _PR84Item(BaseModel):
    id: int
    name: str
    desc: str | None = None


def test_pr84_param_and_body_fieldinfo_slot_and_dict_exact_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify exact FieldInfo slots, _attributes_set, __dict__, isolation & subclass/patch guards."""
    # 1. Exact slot & _attributes_set parity across all Param/Body subclasses and default forms
    cases: list[tuple[Any, Any, bool, Any]] = [
        (params.Path(annotation=int), int, False, PydanticUndefined),
        (params.Path(annotation=None), None, False, PydanticUndefined),
        (params.Query(annotation=int), int, False, PydanticUndefined),
        (params.Query(annotation=int, default=...), int, False, PydanticUndefined),
        (params.Query(annotation=str | None, default=None), str | None, True, None),
        (params.Query(annotation=int, default=42), int, True, 42),
        (params.Query(annotation=PydanticUndefined), None, False, PydanticUndefined),
        (params.Header(annotation=str), str, False, PydanticUndefined),
        (params.Cookie(annotation=str, default=None), str, True, None),
        (params.Body(annotation=_PR84Item), _PR84Item, False, PydanticUndefined),
        (
            params.Body(annotation=_PR84Item, default=...),
            _PR84Item,
            False,
            PydanticUndefined,
        ),
        (
            params.Body(annotation=_PR84Item | None, default=None),
            _PR84Item | None,
            True,
            None,
        ),
        (params.Form(annotation=str), str, False, PydanticUndefined),
        (params.File(annotation=bytes), bytes, False, PydanticUndefined),
    ]
    for fi, exp_ann, has_def, exp_def in cases:
        assert fi.annotation == exp_ann
        assert (
            fi.default is exp_def
            if exp_def is PydanticUndefined
            else fi.default == exp_def
        )
        assert fi.metadata == []
        assert fi._qualifiers == set()
        assert fi.repr is True
        if has_def:
            assert "default" in fi._attributes_set
            assert fi._attributes_set["default"] == exp_def
        else:
            assert "default" not in fi._attributes_set
        if exp_ann is None and "annotation" not in fi._attributes_set:
            # Explicit PydanticUndefined annotation omits "annotation" key
            assert fi._attributes_set == ({} if not has_def else {"default": exp_def})
        else:
            assert fi._attributes_set["annotation"] == exp_ann

    # 2. Mutable metadata & _qualifiers must NOT alias across instances
    q1 = params.Query(annotation=int)
    q2 = params.Query(annotation=int)
    assert q1.metadata is not q2.metadata
    assert q1._qualifiers is not q2._qualifiers
    assert q1._attributes_set is not q2._attributes_set
    q1.metadata.append("marker")
    q1._qualifiers.add("final")
    assert q2.metadata == []
    assert q2._qualifiers == set()

    # 3. Subclass __init__ & FieldInfo.__init__ monkeypatch must be respected
    fi_init_hits = 0
    orig_fi_init = FieldInfo.__init__

    def _spy_fi_init(self: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal fi_init_hits
        fi_init_hits += 1
        orig_fi_init(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(FieldInfo, "__init__", _spy_fi_init)
        _ = params.Query(annotation=int, default=1)
        _ = params.Body(annotation=_PR84Item)
        app_mp = FastAPI()

        @app_mp.post("/mp/{item_id:int}")
        async def _ep_mp(
            item_id: int, body: _PR84Item, q: str | None = None
        ) -> _PR84Item:
            return body

    assert fi_init_hits >= 5

    # 4. Monkeypatching params.Path.__init__ / Query.__init__ / Body.__init__ must be respected
    for cls_name in ("Path", "Query", "Body"):
        hits = 0
        orig_cls = getattr(params, cls_name)
        orig_init = orig_cls.__init__

        def _make_init_spy(fn: Any) -> Any:
            def _spy(self: Any, *a: Any, **kw: Any) -> None:
                nonlocal hits
                hits += 1
                fn(self, *a, **kw)

            return _spy

        with monkeypatch.context() as mp:
            mp.setattr(orig_cls, "__init__", _make_init_spy(orig_init))
            app_p = FastAPI()

            @app_p.post("/p/{item_id:int}")
            async def _ep_p(
                item_id: int, body: _PR84Item, q: str | None = None
            ) -> _PR84Item:
                return body

        assert hits >= 1, f"params.{cls_name}.__init__ monkeypatch was bypassed"


def test_pr84_analyze_param_and_create_model_field_monkeypatch_and_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify built-in scalar/union fast paths, validation parity, and all monkeypatch guards."""
    app = FastAPI(title="PR84 Scalar Matrix")

    @app.post("/all/{pid:int}/{pstr}")
    async def ep_all(
        pid: int,
        pstr: str,
        body: _PR84Item,
        q_int: int = 1,
        q_opt_str: str | None = None,
        q_rev_opt: None | float = None,
        q_bool: bool = False,
        q_bytes: bytes = b"x",
        q_ann: Annotated[int, Query(ge=0)] = 5,
    ) -> dict[str, Any]:
        return {
            "pid": pid,
            "pstr": pstr,
            "body": body.model_dump(),
            "q_int": q_int,
            "q_opt_str": q_opt_str,
            "q_rev_opt": q_rev_opt,
            "q_bool": q_bool,
            "q_bytes": q_bytes.decode(),
            "q_ann": q_ann,
        }

    with TestClient(app) as client:
        r = client.post(
            "/all/7/hello?q_int=3&q_opt_str=hi&q_rev_opt=2.5&q_bool=true&q_ann=9",
            json={"id": 1, "name": "n"},
        )
        assert r.status_code == 200
        assert r.json() == {
            "pid": 7,
            "pstr": "hello",
            "body": {"id": 1, "name": "n", "desc": None},
            "q_int": 3,
            "q_opt_str": "hi",
            "q_rev_opt": 2.5,
            "q_bool": True,
            "q_bytes": "x",
            "q_ann": 9,
        }
        # Validation error on invalid int query
        r_err = client.post("/all/7/hello?q_int=bad", json={"id": 1, "name": "n"})
        assert r_err.status_code == 422

    # Monkeypatch guards in dependencies.utils, fastapi.utils, and _compat.v2
    du_any: Any = dep_utils
    fu_any: Any = fastapi_utils
    v2_any: Any = compat_v2

    # 1. is_scalar_field spy
    isf_hits = 0
    orig_isf = du_any.is_scalar_field

    def _spy_isf(field: Any) -> bool:
        nonlocal isf_hits
        isf_hits += 1
        return bool(orig_isf(field))

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "is_scalar_field", _spy_isf)
        a1 = FastAPI()

        @a1.get("/s/{item_id:int}")
        async def _es(item_id: int, q: str | None = None) -> dict[str, Any]:
            return {"id": item_id, "q": q}

    assert isf_hits >= 2

    # 2. field_annotation_is_scalar spy
    fais_hits = 0
    orig_fais = du_any.field_annotation_is_scalar

    def _spy_fais(annotation: Any) -> bool:
        nonlocal fais_hits
        fais_hits += 1
        return bool(orig_fais(annotation))

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "field_annotation_is_scalar", _spy_fais)
        a2 = FastAPI()

        @a2.get("/s2")
        async def _es2(q: str | None = None, n: int = 1) -> dict[str, Any]:
            return {"q": q, "n": n}

    assert fais_hits >= 2

    # 3. annotation_is_pydantic_v1 spy in fastapi.utils
    v1_hits = 0
    orig_v1 = fu_any.annotation_is_pydantic_v1

    def _spy_v1(ann: Any) -> bool:
        nonlocal v1_hits
        v1_hits += 1
        return bool(orig_v1(ann))

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_utils, "annotation_is_pydantic_v1", _spy_v1)
        _ = fastapi_utils.create_model_field(name="x", type_=int)
    assert v1_hits == 1

    # 4. TypeAdapter spy in _compat.v2 for uncached / patched build
    ta_hits = 0
    orig_ta = v2_any.TypeAdapter

    def _spy_ta(*a: Any, **kw: Any) -> Any:
        nonlocal ta_hits
        ta_hits += 1
        return orig_ta(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "TypeAdapter", _spy_ta)
        # Ensure bare scalar bypasses BOTH fast cache and _scalar_type_adapter_cache when TypeAdapter patched
        mf = compat_v2.ModelField(
            field_info=params.Query(annotation=int, default=None), name="x"
        )
        assert mf.validate("5", {}, loc=("query", "x"))[0] == 5
    assert ta_hits >= 1
    # UploadFile annotation still produces File param
    app_uf = FastAPI()

    @app_uf.post("/upload")
    async def _ep_uf(f: UploadFile) -> dict[str, str | None]:
        return {"fn": f.filename}

    r_uf = app_uf.routes[-1]
    assert isinstance(r_uf, APIRoute)
    assert isinstance(r_uf.dependant.body_params[0].field_info, params.File)


def test_pr84_parse_path_lazy_escape_edge_cases_and_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _parse_path_lazy handles hyphens, dots, metachars, tails, Unicode & re.escape patch."""
    app = FastAPI(title="PR84 Path Escape")

    @app.get("/api/v1/users_list")
    async def ep_safe() -> dict[str, int]:
        return {"ok": 1}

    @app.get("/api/v1/my-items/{item_id:int}")
    async def ep_hyphen(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    @app.get("/v1.0/items+extra(1)/{item_id:int}/my-details")
    async def ep_meta(item_id: int) -> dict[str, int]:
        return {"meta_id": item_id}

    @app.get("/café/{item_id:int}")
    async def ep_uni(item_id: int) -> dict[str, int]:
        return {"uni": item_id}

    # Verify exact regex pattern matches re.escape semantics (especially '-' -> '\-' and '.' -> '\.')
    routes_by_path = {r.path: r for r in app.routes if isinstance(r, APIRoute)}
    assert (
        routes_by_path["/api/v1/users_list"].path_regex.pattern
        == "^/api/v1/users_list$"
    )
    assert (
        routes_by_path["/api/v1/my-items/{item_id:int}"].path_regex.pattern
        == r"^/api/v1/my\-items/(?P<item_id>[0-9]+)$"
    )
    assert (
        routes_by_path[
            "/v1.0/items+extra(1)/{item_id:int}/my-details"
        ].path_regex.pattern
        == r"^/v1\.0/items\+extra\(1\)/(?P<item_id>[0-9]+)/my\-details$"
    )

    with TestClient(app) as client:
        assert client.get("/api/v1/users_list").json() == {"ok": 1}
        assert client.get("/api/v1/my-items/42").json() == {"id": 42}
        assert client.get("/v1.0/items+extra(1)/9/my-details").json() == {"meta_id": 9}
        assert client.get("/v1X0/items+extra(1)/9/my-details").status_code == 404
        assert client.get("/café/5").json() == {"uni": 5}

    # re.escape monkeypatch must be respected
    esc_hits = 0
    orig_esc = re.escape

    def _spy_esc(pat: Any) -> Any:
        nonlocal esc_hits
        esc_hits += 1
        return orig_esc(pat)

    with monkeypatch.context() as mp:
        mp.setattr(re, "escape", _spy_esc)
        app_esc = FastAPI()

        @app_esc.get("/safe_only/{item_id:int}")
        async def _ep_esc(item_id: int) -> dict[str, int]:
            return {"id": item_id}

    assert esc_hits >= 1


def test_pr84_concurrent_registration_and_dynamic_app_gc() -> None:
    """8-thread concurrent route registration + 20 dynamic apps/models GC (0/20)."""
    barrier = threading.Barrier(8)
    shas: list[str] = [""] * 8
    errors: list[str] = []

    def _worker(tid: int) -> None:
        try:
            barrier.wait(timeout=10)
            app = FastAPI(title="PR84 Conc")
            sub = APIRouter(prefix="/v1")
            for i in range(25):

                def _mk(idx: int) -> Any:
                    async def _ep(
                        item_id: int,
                        q: str | None = None,
                        limit: int = 10,
                    ) -> _PR84Item:
                        return _PR84Item(id=item_id + idx, name=q or str(limit))

                    _ep.__name__ = f"ep_{idx}"
                    return _ep

                sub.get(f"/r_{i}/{{item_id:int}}")(_mk(i))
            app.include_router(sub)
            s = app.openapi()
            shas[tid] = hashlib.sha256(
                json.dumps(s, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
        except Exception as exc:
            errors.append(f"tid={tid}: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert all(shas)
    assert len(set(shas)) == 1

    # 20 dynamic apps + dynamic BaseModel GC check (0/20 alive)
    app_refs: list[weakref.ReferenceType[Any]] = []
    model_refs: list[weakref.ReferenceType[Any]] = []
    for k in range(20):

        class _DynM(BaseModel):
            id: int
            val: str | None = None

        da = FastAPI(title=f"DynPR84_{k}")

        @da.post(f"/d_{k}/{{item_id:int}}")
        async def _dep(item_id: int, body: _DynM, q: str | None = None) -> _DynM:
            return body

        _ = da.openapi()
        app_refs.append(weakref.ref(da))
        model_refs.append(weakref.ref(_DynM))
        del da, _dep, _DynM

    for cleanup in getattr(typing, "_cleanups", []):
        cleanup()
    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in model_refs if r() is not None) == 0


def test_pr84_structural_cprofile_bare_fieldinfo_and_scalar_cache() -> None:
    """Structural cProfile verifying zero FieldInfo.__init__/re.escape on plain routes."""
    # Warm up built-in scalar adapters once
    warm = FastAPI()

    @warm.post("/warm/{item_id:int}")
    async def _warm_ep(
        item_id: int, body: _PR84Item, q: str | None = None
    ) -> _PR84Item:
        return body

    assert params._CAN_FAST_BARE_FIELD_INFO is True

    app = FastAPI(title="PR84 Structural 150")
    sub = APIRouter(prefix="/v1")
    pr = cProfile.Profile()
    pr.enable()
    for i in range(150):

        def _mk(idx: int) -> Any:
            if idx % 2 == 0:

                async def _eg(item_id: int, q: str | None = None) -> _PR84Item:
                    return _PR84Item(id=item_id + idx, name=q or "x")

                _eg.__name__ = f"sg_{idx}"
                return _eg

            async def _ep(item_id: int, body: _PR84Item) -> _PR84Item:
                return body

            _ep.__name__ = f"sp_{idx}"
            return _ep

        if i % 2 == 0:
            sub.get(f"/r_{i}/{{item_id:int}}")(_mk(i))
        else:
            sub.post(f"/r_{i}/{{item_id:int}}")(_mk(i))
    app.include_router(sub)
    pr.disable()

    st: Any = pstats.Stats(pr)
    fi_init_calls = 0
    param_init_calls = 0
    re_escape_calls = 0
    for (fname, _ln, fn), (cc, _nc, _tt, _ct, _callers) in st.stats.items():
        norm = fname.replace("\\", "/").lower()
        if norm.endswith("pydantic/fields.py") and fn == "__init__":
            fi_init_calls += cc
        elif norm.endswith("fastapi/params.py") and fn == "__init__":
            param_init_calls += cc
        elif norm.endswith("re/__init__.py") and fn == "escape":
            re_escape_calls += cc

    assert fi_init_calls == 0, f"FieldInfo.__init__ called {fi_init_calls} times"
    assert param_init_calls == 0, f"params.__init__ called {param_init_calls} times"
    assert re_escape_calls == 0, f"re.escape called {re_escape_calls} times"


def test_pr84_gate2_hardening_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock Gate-2 Pass-1 findings [P1 #1..#2], [P2 #3..#5], [P3 #6]."""
    # [P1 #1] UnionType containing unhashable Annotated / GenericAlias metadata must not crash
    app_u = FastAPI()

    @app_u.get("/u1")
    def ep_u1(x: Annotated[int, {"meta": 1}] | None = None) -> dict[str, int | None]:
        return {"x": x}

    @app_u.get("/u2")
    def ep_u2(x: None | Annotated[str, [1, 2]] = None) -> dict[str, str | None]:
        return {"x": x}

    @app_u.post("/u3")
    def ep_u3(
        x: list[Annotated[int, {"meta": 1}]] | None = None,
    ) -> dict[str, list[int] | None]:
        return {"x": x}

    @app_u.post("/u4")
    def ep_u4(
        x: None | list[Annotated[str, [1, 2]]] = None,
    ) -> dict[str, list[str] | None]:
        return {"x": x}

    with TestClient(app_u) as client_u:
        assert client_u.get("/u1?x=7").json() == {"x": 7}
        assert client_u.get("/u2?x=hi").json() == {"x": "hi"}
        assert client_u.post("/u3", json=[1, 2]).json() == {"x": [1, 2]}
        assert client_u.post("/u4", json=["a", "b"]).json() == {"x": ["a", "b"]}

    # [P1 #2] Trailing newline must be escaped identically to Starlette compile_path + re.escape
    app_nl = FastAPI()

    @app_nl.get("/abc\n")
    def ep_nl() -> dict[str, int]:
        return {"ok": 1}

    @app_nl.get("/a\n{item_id:int}/b\n")
    def ep_nl_param(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    nl_routes = {r.path: r for r in app_nl.routes if isinstance(r, APIRoute)}
    assert nl_routes["/abc\n"].path_regex.pattern == "^/abc\\\n$"
    assert (
        nl_routes["/a\n{item_id:int}/b\n"].path_regex.pattern
        == "^/a\\\n(?P<item_id>[0-9]+)/b\\\n$"
    )

    # [P2 #3] int | None vs None | int must preserve Union member order in TypeAdapter._type
    mf_in = compat_v2.ModelField(
        field_info=params.Query(annotation=int | None, default=None), name="a"
    )
    mf_ni = compat_v2.ModelField(
        field_info=params.Query(annotation=None | int, default=None), name="b"
    )
    in_ta: Any = mf_in._type_adapter
    ni_ta: Any = mf_ni._type_adapter
    assert in_ta._type.__origin__.__args__ == (int, type(None))
    assert ni_ta._type.__origin__.__args__ == (type(None), int)
    assert in_ta is not ni_ta

    # [P2 #4a] shared.field_annotation_is_complex monkeypatch must be respected in analyze_param
    with monkeypatch.context() as mp:
        mp.setattr(compat_shared, "field_annotation_is_complex", lambda ann: True)
        app_cpx = FastAPI()
        with pytest.raises(AssertionError, match="Path params must be"):

            @app_cpx.get("/p/{item_id:int}")
            def _ep_cpx(item_id: int) -> dict[str, int]:
                return {"id": item_id}

        app_cpx_q = FastAPI()

        @app_cpx_q.post("/q")
        def _ep_cpx_q(q: int) -> dict[str, int]:
            return {"q": q}

        r_cpx_q = app_cpx_q.routes[-1]
        assert isinstance(r_cpx_q, APIRoute)
        assert len(r_cpx_q.dependant.body_params) == 1
        assert len(r_cpx_q.dependant.query_params) == 0

    # [P2 #4b] shared.field_annotation_is_scalar monkeypatch must be respected in analyze_param
    with monkeypatch.context() as mp:
        mp.setattr(compat_shared, "field_annotation_is_scalar", lambda ann: False)
        app_sc = FastAPI()
        with pytest.raises(AssertionError, match="Path params must be"):

            @app_sc.get("/p/{item_id:int}")
            def _ep_sc(item_id: int) -> dict[str, int]:
                return {"id": item_id}

    # [P2 #4c] Patched create_model_field returning Body field_info on path param must fail is_scalar_field
    dep_utils_any: Any = dep_utils
    orig_cmf = dep_utils_any.create_model_field

    def _body_cmf(**kwargs: Any) -> Any:
        body_fi = params.Body(annotation=kwargs["type_"], default=kwargs["default"])
        return orig_cmf(
            name=kwargs["name"],
            type_=kwargs["type_"],
            default=kwargs["default"],
            alias=kwargs["alias"],
            field_info=body_fi,
        )

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "create_model_field", _body_cmf)
        app_bf = FastAPI()
        with pytest.raises(AssertionError, match="Path params must be"):

            @app_bf.get("/b/{item_id:int}")
            def _ep_bf(item_id: int) -> dict[str, int]:
                return {"id": item_id}

    # [P2 #5] Warm-cache TypeAdapter and Field monkeypatches in _compat.v2 must bypass both caches
    v2_any: Any = compat_v2
    _ = compat_v2.ModelField(
        field_info=params.Query(annotation=int, default=None), name="warm"
    )
    ta_hits = 0
    orig_ta = v2_any.TypeAdapter

    def _spy_ta(*a: Any, **kw: Any) -> Any:
        nonlocal ta_hits
        ta_hits += 1
        return orig_ta(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "TypeAdapter", _spy_ta)
        mf_t = compat_v2.ModelField(
            field_info=params.Query(annotation=int, default=None), name="xt"
        )
        assert mf_t.validate("8", {}, loc=("query", "xt"))[0] == 8
    assert ta_hits >= 1

    field_hits = 0
    orig_field = v2_any.Field

    def _spy_field(*a: Any, **kw: Any) -> Any:
        nonlocal field_hits
        field_hits += 1
        return orig_field(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(compat_v2, "Field", _spy_field)
        mf_f = compat_v2.ModelField(
            field_info=params.Query(annotation=int, default=None), name="x"
        )
        assert mf_f.validate("9", {}, loc=("query", "x"))[0] == 9
    assert field_hits >= 1

    # [P3 #6] Falsy custom FieldInfo subclass matches baseline `field_info or FieldInfo(...)`
    falsy_cls: Any = type(
        "_FalsyFieldInfo", (params.Param,), {"__bool__": lambda self: False}
    )
    falsy_fi = falsy_cls(annotation=int, default=1)
    assert isinstance(falsy_fi, FieldInfo)
    mf_falsy = fastapi_utils.create_model_field(
        name="falsy", type_=int, default=2, field_info=falsy_fi
    )
    assert type(mf_falsy.field_info) is FieldInfo
    assert mf_falsy.field_info.default == 2
