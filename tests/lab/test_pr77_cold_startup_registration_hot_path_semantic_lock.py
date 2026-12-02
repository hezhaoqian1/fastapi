import cProfile
import dataclasses
import gc
import hashlib
import json
import pstats
import types
import warnings
import weakref
from collections import deque
from collections.abc import Mapping, Sequence
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Final
from uuid import UUID

import pytest
from annotated_doc import Doc
from annotated_types import Gt, MaxLen
from fastapi import (
    APIRouter,
    Body,
    Depends,
    FastAPI,
    Header,
    Path,
    Query,
    UploadFile,
)
from fastapi._compat import shared, v2
from fastapi._compat.v2 import ModelField, copy_field_info
from fastapi.exceptions import FastAPIDeprecationWarning
from fastapi.params import (
    Body as BodyParam,
)
from fastapi.params import (
    Cookie as CookieParam,
)
from fastapi.params import (
    File as FileParam,
)
from fastapi.params import (
    Form as FormParam,
)
from fastapi.params import (
    Header as HeaderParam,
)
from fastapi.params import (
    Path as PathParam,
)
from fastapi.params import (
    Query as QueryParam,
)
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, Field
from pydantic.fields import FieldInfo


class _MyEnum(StrEnum):
    A = "a"
    B = "b"


class _MyModel(BaseModel):
    x: int
    y: str = "ok"


@dataclasses.dataclass
class _MyDC:
    a: int


class _StrSub(str):
    pass


class _BytesSub(bytes):
    pass


class _ListSub(list[int]):
    pass


class _UploadSub(UploadFile):
    pass


def test_pr77_param_and_body_init_exact_attributes_metadata_and_warnings() -> None:
    q_empty = QueryParam()
    assert q_empty._attributes_set == {"annotation": None}
    assert q_empty.metadata == []
    assert q_empty.is_required() is True

    q_constrained = QueryParam(
        default=None,
        min_length=1,
        max_length=50,
        pattern="^[a-z]+$",
        alias="q_alias",
        title="QTitle",
        description="QDesc",
        deprecated=True,
        strict=True,
        include_in_schema=False,
    )
    assert q_constrained.default is None
    assert q_constrained.alias == "q_alias"
    assert q_constrained.validation_alias == "q_alias"
    assert q_constrained.serialization_alias == "q_alias"
    assert q_constrained.alias_priority == 2
    assert q_constrained.title == "QTitle"
    assert q_constrained.description == "QDesc"
    assert q_constrained.deprecated is True
    assert q_constrained.include_in_schema is False
    assert any(
        isinstance(m, MaxLen) and m.max_length == 50 for m in q_constrained.metadata
    )
    assert q_constrained._attributes_set["default"] is None
    assert q_constrained._attributes_set["alias"] == "q_alias"

    q_num = QueryParam(
        default=0,
        gt=-10,
        ge=-5,
        lt=100,
        le=50,
        multiple_of=2,
        allow_inf_nan=False,
        max_digits=5,
        decimal_places=2,
    )
    assert q_num.default == 0
    assert q_num.is_required() is False
    assert len(q_num.metadata) >= 6

    # Default + default_factory must raise TypeError
    with pytest.raises(TypeError, match="default_factory"):
        QueryParam(default=1, default_factory=list)

    # Path default assertion
    with pytest.raises(AssertionError, match="Path parameters cannot have a default"):
        PathParam(default=1)

    p = PathParam(..., gt=0, description="ID")
    assert p.is_required() is True
    assert any(isinstance(m, Gt) and m.gt == 0 for m in p.metadata)

    h = HeaderParam(default=None, convert_underscores=False, alias="X-Custom")
    assert h.convert_underscores is False
    assert h.alias == "X-Custom"

    c = CookieParam(default="c0", validation_alias=AliasChoices("c1", "c2"))
    assert c.default == "c0"
    assert isinstance(c.validation_alias, AliasChoices)

    b = BodyParam(default=None, embed=True, media_type="application/vnd.test+json")
    assert b.embed is True
    assert b.media_type == "application/vnd.test+json"

    f = FormParam(default="f", max_length=10)
    assert f.media_type == "application/x-www-form-urlencoded"
    assert any(isinstance(m, MaxLen) and m.max_length == 10 for m in f.metadata)

    fl = FileParam(default=None)
    assert fl.media_type == "multipart/form-data"

    # Deprecation warnings for legacy `regex` and `example`
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        q_dep = QueryParam(regex="^x$", example="x")
        b_dep = BodyParam(regex="^y$", example="y")
    dep_warns = [w for w in caught if issubclass(w.category, FastAPIDeprecationWarning)]
    assert len(dep_warns) == 4
    assert q_dep.example == "x"
    assert b_dep.example == "y"


def test_pr77_shared_annotation_classifiers_exhaustive_matrix() -> None:
    # field_annotation_is_sequence
    assert shared.field_annotation_is_sequence(int) is False
    assert shared.field_annotation_is_sequence(str) is False
    assert shared.field_annotation_is_sequence(bytes) is False
    assert shared.field_annotation_is_sequence(_StrSub) is False
    assert shared.field_annotation_is_sequence(_BytesSub) is False
    assert shared.field_annotation_is_sequence(str | None) is False
    assert shared.field_annotation_is_sequence(int | str | None) is False
    assert shared.field_annotation_is_sequence(dict[str, int]) is False
    assert shared.field_annotation_is_sequence(_MyModel) is False
    assert shared.field_annotation_is_sequence(list[int]) is True
    assert shared.field_annotation_is_sequence(list[int] | None) is True
    assert shared.field_annotation_is_sequence(tuple[str, ...]) is True
    assert shared.field_annotation_is_sequence(set[int]) is True
    assert shared.field_annotation_is_sequence(frozenset[str]) is True
    assert shared.field_annotation_is_sequence(deque[int]) is True
    assert shared.field_annotation_is_sequence(Sequence[int]) is True
    assert shared.field_annotation_is_sequence(_ListSub) is True
    assert shared.field_annotation_is_sequence(Annotated[list[int], Query()]) is True
    assert shared.field_annotation_is_sequence(Annotated[str | None, Query()]) is False

    # field_annotation_is_complex & field_annotation_is_scalar
    for scalar_t in (
        int,
        str,
        float,
        bool,
        bytes,
        type(None),
        UUID,
        Decimal,
        _MyEnum,
        str | None,
        int | str | None,
        Annotated[str | None, Query(max_length=10)],
        Ellipsis,
        Any,
    ):
        assert shared.field_annotation_is_scalar(scalar_t) is True, repr(scalar_t)

    for complex_t in (
        _MyModel,
        _MyModel | None,
        _MyDC,
        _MyDC | None,
        dict,
        dict[str, int],
        Mapping[str, Any],
        UploadFile,
        UploadFile | None,
        _UploadSub,
        list[int],
        list[_MyModel],
        list[int] | None,
        Annotated[_MyModel, Body()],
    ):
        assert shared.field_annotation_is_complex(complex_t) is True, repr(complex_t)
        assert shared.field_annotation_is_scalar(complex_t) is False, repr(complex_t)

    # field_annotation_is_scalar_sequence
    assert shared.field_annotation_is_scalar_sequence(list[int]) is True
    assert shared.field_annotation_is_scalar_sequence(list[str] | None) is True
    assert shared.field_annotation_is_scalar_sequence(list[int] | str) is True
    assert shared.field_annotation_is_scalar_sequence(list[_MyModel]) is False
    assert shared.field_annotation_is_scalar_sequence(list[int] | _MyModel) is False
    assert shared.field_annotation_is_scalar_sequence(str | None) is False
    assert shared.field_annotation_is_scalar_sequence(int) is False

    # bytes / UploadFile / sequences / pydantic_v1
    assert shared.is_bytes_or_nonable_bytes_annotation(bytes) is True
    assert shared.is_bytes_or_nonable_bytes_annotation(_BytesSub) is True
    assert shared.is_bytes_or_nonable_bytes_annotation(bytes | None) is True
    assert shared.is_bytes_or_nonable_bytes_annotation(str | None) is False
    assert shared.is_bytes_or_nonable_bytes_annotation(int) is False

    assert shared.is_uploadfile_or_nonable_uploadfile_annotation(UploadFile) is True
    assert shared.is_uploadfile_or_nonable_uploadfile_annotation(_UploadSub) is True
    assert (
        shared.is_uploadfile_or_nonable_uploadfile_annotation(UploadFile | None) is True
    )
    assert shared.is_uploadfile_or_nonable_uploadfile_annotation(str | None) is False
    assert shared.is_uploadfile_or_nonable_uploadfile_annotation(int) is False

    assert shared.is_bytes_sequence_annotation(list[bytes]) is True
    assert shared.is_bytes_sequence_annotation(list[bytes] | None) is True
    assert shared.is_bytes_sequence_annotation(list[str]) is False
    assert shared.is_bytes_sequence_annotation(str | None) is False

    assert shared.is_uploadfile_sequence_annotation(list[UploadFile]) is True
    assert shared.is_uploadfile_sequence_annotation(list[UploadFile] | None) is True
    assert shared.is_uploadfile_sequence_annotation(list[str]) is False
    assert shared.is_uploadfile_sequence_annotation(int) is False

    assert shared.annotation_is_pydantic_v1(int) is False
    assert shared.annotation_is_pydantic_v1(str | None) is False
    assert shared.annotation_is_pydantic_v1(list[_MyModel]) is False


def test_pr77_copy_field_info_model_field_post_init_and_app_registration_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. copy_field_info parity on single Annotated, stacked metadata, Final, and monkeypatch
    q = QueryParam(max_length=50, description="search", alias="q_a")
    copied = copy_field_info(field_info=q, annotation=Annotated[str | None, q])
    assert copied is not q
    assert copied.annotation == (str | None)
    assert copied.description == "search"
    assert copied.alias == "q_a"
    assert any(isinstance(m, MaxLen) and m.max_length == 50 for m in copied.metadata)
    assert copied._attributes_set["annotation"] == (str | None)
    # Mutation isolation
    copied.metadata.append(Doc("extra"))
    copied._attributes_set["title"] = "X"
    assert len(q.metadata) == 1
    assert "title" not in q._attributes_set

    # Stacked metadata (2+ entries in Annotated) must merge all metadata
    q2 = QueryParam(description="num")
    copied_stacked = copy_field_info(
        field_info=q2, annotation=Annotated[int, Gt(5), Field(title="NumT"), q2]
    )
    assert copied_stacked.annotation is int
    assert copied_stacked.title == "NumT"
    assert copied_stacked.description == "num"
    assert any(isinstance(m, Gt) and m.gt == 5 for m in copied_stacked.metadata)

    # Final qualifier inside Annotated must set frozen=True
    q3 = QueryParam()
    annotated_form: Any = Annotated
    final_qualifier: Any = Final
    final_ann: Any = annotated_form[final_qualifier[int], q3]
    copied_final = copy_field_info(field_info=q3, annotation=final_ann)
    assert copied_final.frozen is True

    # Monkeypatching FieldInfo.from_annotation must be observed
    fa_hits = 0
    orig_fa = FieldInfo.from_annotation

    def spy_fa(ann: Any, **kwargs: Any) -> FieldInfo:
        nonlocal fa_hits
        fa_hits += 1
        return orig_fa(ann, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(FieldInfo, "from_annotation", staticmethod(spy_fa))
        _ = copy_field_info(field_info=q, annotation=Annotated[str | None, q])
    assert fa_hits > 0

    # 2. ModelField.__post_init__ cache hits & misses (bare BaseModel, scalar, non-cacheable)
    mf_bare1 = ModelField(field_info=FieldInfo(annotation=_MyModel), name="m1")
    mf_bare2 = ModelField(field_info=FieldInfo(annotation=_MyModel), name="m2")
    assert mf_bare1._type_adapter is mf_bare2._type_adapter

    mf_nonbare = ModelField(
        field_info=FieldInfo(annotation=_MyModel, description="custom"), name="m3"
    )
    assert mf_nonbare._type_adapter is not mf_bare1._type_adapter

    mf_s1 = ModelField(
        field_info=QueryParam(annotation=str | None, default=None, max_length=50),
        name="q1",
    )
    mf_s2 = ModelField(
        field_info=QueryParam(annotation=str | None, default=None, max_length=50),
        name="q2",
    )
    assert mf_s1._type_adapter is mf_s2._type_adapter

    mf_jse = ModelField(
        field_info=QueryParam(annotation=str, json_schema_extra={"x-custom": 1}),
        name="jse",
    )
    assert mf_jse._type_adapter.json_schema().get("x-custom") == 1

    # 3. End-to-end app registration, runtime validation, and OpenAPI SHA-256 determinism
    def _build_app() -> FastAPI:
        app = FastAPI(title="PR77 Parity")
        router = APIRouter(prefix="/v1")

        def dep(x_tok: Annotated[str | None, Header()] = None) -> str:
            return x_tok or "none"

        for i in range(20):

            def _make(idx: int) -> Any:
                async def ep(
                    item_id: Annotated[int, Path(gt=0)],
                    q: Annotated[str | None, Query(max_length=20)] = None,
                    tags: Annotated[list[str] | None, Query()] = None,
                    payload: _MyModel | None = None,
                    tok: str = Depends(dep),
                ) -> _MyModel:
                    return payload or _MyModel(x=item_id, y=f"{q}:{tok}:{tags}:{idx}")

                ep.__name__ = f"ep_{idx}"
                return ep

            router.post(f"/items/{i}/{{item_id}}")(_make(i))
        app.include_router(router)
        return app

    app1 = _build_app()
    app2 = _build_app()
    s1 = hashlib.sha256(
        json.dumps(app1.openapi(), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    s2 = hashlib.sha256(
        json.dumps(app2.openapi(), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert s1 == s2

    with TestClient(app1) as client:
        r_ok = client.post("/v1/items/0/5?q=hi&tags=a&tags=b", json={"x": 5, "y": "ok"})
        assert r_ok.status_code == 200
        assert r_ok.json() == {"x": 5, "y": "ok"}
        r_422 = client.post("/v1/items/0/0", json={"x": 5})
        assert r_422.status_code == 422
    assert v2.asdict(q)["annotation"] is None


def test_pr77_edge_cases_mutated_final_custom_subclass_and_monkeypatch_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Mutated non-_final FieldInfo (attribute changed without updating _attributes_set)
    # must match upstream FieldInfo.from_annotation behavior (resetting unrecorded title).
    mut = QueryParam()
    mut.title = "MutatedDirectly"
    copied_mut = copy_field_info(field_info=mut, annotation=Annotated[int, mut])
    assert copied_mut.title is None
    assert copied_mut.annotation is int

    # 2. _final=True FieldInfo from model_fields preserves direct mutations
    final_src = _MyModel.model_fields["x"]
    assert final_src._final is True
    copied_final_src = copy_field_info(
        field_info=final_src, annotation=Annotated[int | None, final_src]
    )
    assert copied_final_src.annotation == (int | None)

    # 3. Custom Query subclass with custom __copy__ must take fallback path
    copy_calls = 0

    def _custom_copy(self: Any) -> Any:
        nonlocal copy_calls
        copy_calls += 1
        cls = type(self)
        inst = FieldInfo.__new__(cls)
        for slot in FieldInfo.__slots__:
            setattr(inst, slot, getattr(self, slot))
        inst.__dict__.update(self.__dict__)
        return inst

    custom_query_cls: Any = type(
        "_CustomQuery", (QueryParam,), {"__copy__": _custom_copy}
    )
    cq = custom_query_cls(description="sub")
    copied_cq = copy_field_info(field_info=cq, annotation=Annotated[str, cq])
    assert copy_calls == 1
    assert type(copied_cq) is custom_query_cls
    assert copied_cq.description == "sub"

    # 4. Annotated[list[str] | None, ...], Annotated[Any, ...], Annotated[_MyModel | None, ...]
    q_list = QueryParam(description="tags")
    c_list = copy_field_info(
        field_info=q_list, annotation=Annotated[list[str] | None, q_list]
    )
    assert c_list.annotation == (list[str] | None)
    assert c_list.description == "tags"

    q_any = QueryParam()
    c_any = copy_field_info(field_info=q_any, annotation=Annotated[Any, q_any])
    assert c_any.annotation is Any

    b_opt = BodyParam(embed=True)
    c_body = copy_field_info(
        field_info=b_opt, annotation=Annotated[_MyModel | None, b_opt]
    )
    assert c_body.annotation == (_MyModel | None)
    assert getattr(c_body, "embed", None) is True

    # 5. Monkeypatch guards on v2.copy, v2.asdict, FieldInfo._construct, shared classifiers
    copy_hits = 0
    v2_mod: Any = v2
    orig_copy = v2_mod.copy

    def spy_copy(obj: Any) -> Any:
        nonlocal copy_hits
        copy_hits += 1
        return orig_copy(obj)

    q_guard = QueryParam()
    with monkeypatch.context() as mp:
        mp.setattr(v2, "copy", spy_copy)
        _ = copy_field_info(field_info=q_guard, annotation=Annotated[int, q_guard])
    assert copy_hits == 1

    asdict_hits = 0
    orig_asdict = v2.asdict

    def spy_asdict(fi: FieldInfo) -> dict[str, Any]:
        nonlocal asdict_hits
        asdict_hits += 1
        return orig_asdict(fi)

    with monkeypatch.context() as mp:
        mp.setattr(v2, "asdict", spy_asdict)
        _ = ModelField(field_info=FieldInfo(annotation=int), name="n")
    assert asdict_hits == 1

    v1_hits = 0
    orig_v1 = shared.is_pydantic_v1_model_class

    def spy_v1(cls: Any) -> bool:
        nonlocal v1_hits
        v1_hits += 1
        return orig_v1(cls)

    with monkeypatch.context() as mp:
        mp.setattr(shared, "is_pydantic_v1_model_class", spy_v1)
        assert shared.annotation_is_pydantic_v1(int) is False
    assert v1_hits >= 1

    # 6. shared.py union edge cases (dict | list[int] vs dict | list[bytes])
    assert shared.field_annotation_is_scalar_sequence(dict | list[int]) is False
    assert shared.is_bytes_sequence_annotation(dict | list[bytes]) is True
    assert shared.is_uploadfile_sequence_annotation(dict | list[UploadFile]) is True

    # 7. Param explicit-None / zero-bound / empty-pattern edge cases
    p_zero = QueryParam(gt=0, ge=0, lt=0, le=0, min_length=0, max_length=0)
    assert len(p_zero.metadata) == 6
    p_explicit_none = QueryParam(
        default=None, default_factory=None, alias=None, strict=None, pattern=""
    )
    assert p_explicit_none.default is None
    assert "default" in p_explicit_none._attributes_set
    assert "default_factory" in p_explicit_none._attributes_set
    assert "alias" in p_explicit_none._attributes_set
    assert p_explicit_none.metadata == []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        p_empty_regex = QueryParam(regex="")
    assert any(issubclass(w.category, FastAPIDeprecationWarning) for w in caught)
    assert len(p_empty_regex.metadata) == 1


def test_pr77_startup_structural_call_reduction_and_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _build_mixed(n: int) -> FastAPI:
        app = FastAPI(title="PR77 Structural")

        def dep(x_tok: Annotated[str | None, Header()] = None) -> str:
            return x_tok or "none"

        for i in range(n):
            if i % 3 == 0:

                def _post(
                    item_id: Annotated[int, Path(gt=0)],
                    payload: Annotated[_MyModel, Body()],
                    q: Annotated[str | None, Query(max_length=50)] = None,
                    tok: str = Depends(dep),
                ) -> _MyModel:
                    return _MyModel(x=item_id, y=f"{payload.y}:{q}:{tok}")

                app.post(f"/p/{i}/{{item_id}}", response_model=_MyModel)(_post)
            elif i % 3 == 1:

                def _get(
                    item_id: int,
                    limit: int = 10,
                    q: str | None = None,
                    x_req: Annotated[str | None, Header()] = None,
                    tok: str = Depends(dep),
                ) -> _MyModel:
                    return _MyModel(x=item_id, y=f"{limit}:{q}:{x_req}:{tok}")

                app.get(f"/g/{i}/{{item_id}}", response_model=_MyModel)(_get)
            else:

                def _list(
                    tags: Annotated[list[str] | None, Query()] = None,
                    active: bool = True,
                    tok: str = Depends(dep),
                ) -> list[_MyModel]:
                    return []

                app.get(f"/l/{i}", response_model=list[_MyModel])(_list)
        return app

    # Warm scalar/bare-model caches once before structural profiling
    _warm = _build_mixed(3)
    _ = _warm.openapi()
    del _warm
    gc.collect()

    pr = cProfile.Profile()
    with monkeypatch.context() as mp:
        mp.setattr(shared, "_get_pydantic_v1_base_model", lambda: None)
        pr.enable()
        app = _build_mixed(150)
        pr.disable()
    stats = pstats.Stats(pr)

    from_ann_calls = 0
    asdict_calls = 0
    seq_calls = 0
    stats_obj: Any = stats
    raw_stats: dict[Any, Any] = stats_obj.stats
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in raw_stats.items():
        if funcname == "from_annotation":
            from_ann_calls += nc
        elif funcname == "asdict" and filename.endswith("v2.py"):
            asdict_calls += nc
        elif funcname == "field_annotation_is_sequence":
            seq_calls += nc

    assert from_ann_calls == 0
    assert asdict_calls <= 55
    assert seq_calls <= 60
    del app
    gc.collect()

    # Dynamic App GC leak check: 20 apps must all collect to 0 surviving weakrefs
    refs: list[weakref.ReferenceType[FastAPI]] = []
    for _ in range(20):
        a = _build_mixed(9)
        _ = a.openapi()
        refs.append(weakref.ref(a))
        del a
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0


def test_pr77_gate2_p1_p2_p3_reproducers(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi.datastructures import _Unset

    # P1-a: Bare dataclasses.InitVar inside Annotated must normalize to Any
    q_init = QueryParam()
    annotated_form: Any = Annotated
    copied_initvar = copy_field_info(
        field_info=q_init, annotation=annotated_form[dataclasses.InitVar, q_init]
    )
    assert copied_initvar.annotation is Any
    assert copied_initvar._attributes_set["annotation"] is Any

    # P1-b: types.GenericAlias wrapping typing qualifier Final must unwrap and set frozen=True
    q_ga = QueryParam()
    final_origin: Any = Final
    ga_final = types.GenericAlias(final_origin, (int,))
    copied_ga = copy_field_info(
        field_info=q_ga, annotation=annotated_form[ga_final, q_ga]
    )
    assert copied_ga.annotation is int
    assert copied_ga.frozen is True

    # P2-a: Non-list metadata iterable (tuple) must not crash with AttributeError
    q_tuple_meta: Any = QueryParam()
    q_tuple_meta.metadata = (Gt(1),)
    copied_tuple = copy_field_info(
        field_info=q_tuple_meta, annotation=Annotated[int, q_tuple_meta]
    )
    assert copied_tuple.metadata == [Gt(1)]

    # P2-b: Mutated alias_priority with bool/float equal to int must reset to int
    q_ap1: Any = QueryParam(alias="x", alias_priority=1)
    q_ap1.alias_priority = True
    copied_ap1 = copy_field_info(field_info=q_ap1, annotation=Annotated[str, q_ap1])
    assert type(copied_ap1.alias_priority) is int
    assert copied_ap1.alias_priority == 1

    q_ap2: Any = QueryParam(alias="x")
    q_ap2.alias_priority = 2.0
    copied_ap2 = copy_field_info(field_info=q_ap2, annotation=Annotated[str, q_ap2])
    assert type(copied_ap2.alias_priority) is int
    assert copied_ap2.alias_priority == 2

    # P3-a: _canonicalize_cacheable_annotation depth symmetry for depth-4 UnionType
    deep_union = list[list[list[str | None]]]
    assert v2._canonicalize_cacheable_annotation(deep_union) is None

    # P3-b: Param/Body called with internal _Unset for default/annotation preserves is_required()
    p_unset = QueryParam(default=_Unset, annotation=_Unset)
    assert p_unset.is_required() is True
    assert "default" not in p_unset._attributes_set
    assert "annotation" not in p_unset._attributes_set
    b_unset = BodyParam(default=_Unset, annotation=_Unset)
    assert b_unset.is_required() is True
    assert "default" not in b_unset._attributes_set
    assert "annotation" not in b_unset._attributes_set

    # P3-c: Monkeypatching shared.field_annotation_is_scalar is observed inside UnionType
    scalar_hits = 0
    orig_is_scalar = shared.field_annotation_is_scalar

    def spy_is_scalar(ann: Any) -> bool:
        nonlocal scalar_hits
        scalar_hits += 1
        return orig_is_scalar(ann)

    with monkeypatch.context() as mp:
        mp.setattr(shared, "field_annotation_is_scalar", spy_is_scalar)
        assert shared.field_annotation_is_scalar_sequence(str | list[int]) is True
    assert scalar_hits >= 1
