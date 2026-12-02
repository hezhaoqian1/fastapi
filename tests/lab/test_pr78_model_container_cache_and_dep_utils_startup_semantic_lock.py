import gc
import hashlib
import inspect
import json
import threading
import typing
import weakref
from typing import Annotated, Any, Generic, TypeVar

from annotated_types import Gt
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Form,
    Header,
    Path,
    Query,
    Request,
    Response,
    UploadFile,
    WebSocket,
    params,
)
from fastapi._compat import v2
from fastapi._compat.v2 import ModelField
from fastapi.dependencies import utils as dep_utils
from fastapi.params import (
    Body as BodyParam,
)
from fastapi.params import (
    Header as HeaderParam,
)
from fastapi.params import (
    Param,
)
from fastapi.params import (
    Path as PathParam,
)
from fastapi.params import (
    Query as QueryParam,
)
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, ConfigDict, RootModel, computed_field
from pydantic.fields import FieldInfo
from starlette.requests import HTTPConnection

T = TypeVar("T")


class _ItemIn(BaseModel):
    name: str
    price: float


class _ItemOut(BaseModel):
    id: int
    name: str
    price: float


class _FrozenItem(BaseModel):
    model_config = ConfigDict(frozen=True)
    id: int


class _ComputedItem(BaseModel):
    x: int

    @computed_field
    def doubled(self) -> int:
        return self.x * 2


class _GenericBox(BaseModel, Generic[T]):
    value: T


class _UserAttrModel(BaseModel):
    _fastapi_bare_type_adapter: str = "user_owned_sentinel"
    x: int


def test_pr78_model_container_type_adapter_parity_rebuild_and_isolation() -> None:
    typing_mod: Any = typing
    # 1. All supported BaseModel container & Optional shapes must match validation & serialization
    # schemas, respect Union ordering (M | None vs None | M), and honor default=None.
    mf_list1 = ModelField(field_info=FieldInfo(annotation=list[_ItemOut]), name="r1")
    mf_list2 = ModelField(
        field_info=FieldInfo(annotation=typing_mod.List[_ItemOut]), name="r2"
    )
    assert mf_list1._type_adapter.json_schema(
        mode="validation"
    ) == mf_list2._type_adapter.json_schema(mode="validation")
    assert mf_list1._type_adapter.json_schema(
        mode="serialization"
    ) == mf_list2._type_adapter.json_schema(mode="serialization")

    mf_set = ModelField(field_info=FieldInfo(annotation=set[_FrozenItem]), name="s1")
    mf_set2 = ModelField(
        field_info=FieldInfo(annotation=typing_mod.Set[_FrozenItem]), name="s2"
    )
    assert mf_set._type_adapter.json_schema() == mf_set2._type_adapter.json_schema()

    mf_fset = ModelField(
        field_info=FieldInfo(annotation=frozenset[_FrozenItem]), name="fs1"
    )
    mf_fset2 = ModelField(
        field_info=FieldInfo(annotation=typing_mod.FrozenSet[_FrozenItem]), name="fs2"
    )
    assert mf_fset._type_adapter.json_schema() == mf_fset2._type_adapter.json_schema()

    mf_dict_s = ModelField(
        field_info=FieldInfo(annotation=dict[str, _ItemOut]), name="ds1"
    )
    mf_dict_s2 = ModelField(
        field_info=FieldInfo(annotation=typing_mod.Dict[str, _ItemOut]), name="ds2"
    )
    mf_dict_i = ModelField(
        field_info=FieldInfo(annotation=dict[int, _ItemOut]), name="di1"
    )
    assert (
        mf_dict_s._type_adapter.json_schema() == mf_dict_s2._type_adapter.json_schema()
    )
    assert mf_dict_s._type_adapter is not mf_dict_i._type_adapter
    parsed_di = mf_dict_i._type_adapter.validate_python(
        {"42": {"id": 1, "name": "a", "price": 2.0}}
    )
    assert 42 in parsed_di

    # M | None vs None | M preserve exact anyOf order
    mf_opt1 = ModelField(field_info=FieldInfo(annotation=_ItemOut | None), name="o1")
    mf_opt2 = ModelField(
        field_info=FieldInfo(annotation=typing_mod.Optional[_ItemOut]), name="o2"
    )
    mf_none_first = ModelField(
        field_info=FieldInfo(annotation=None | _ItemOut), name="o3"
    )
    mf_none_first_u = ModelField(
        field_info=FieldInfo(annotation=typing_mod.Union[None, _ItemOut]), name="o4"
    )
    s_opt = mf_opt1._type_adapter.json_schema()
    s_nf = mf_none_first._type_adapter.json_schema()
    assert s_opt == mf_opt2._type_adapter.json_schema()
    assert s_nf == mf_none_first_u._type_adapter.json_schema()
    assert s_opt == s_nf
    assert s_opt["anyOf"][1] == {"type": "null"}

    # default=None emits `"default": None` while bare does not
    mf_opt_def = ModelField(
        field_info=FieldInfo(annotation=_ItemOut | None, default=None), name="od1"
    )
    assert "default" not in s_opt
    assert mf_opt_def._type_adapter.json_schema().get("default") is None
    assert mf_opt_def._type_adapter is not mf_opt1._type_adapter

    # list[M] | None with and without default=None
    mf_lopt = ModelField(
        field_info=FieldInfo(annotation=list[_ItemOut] | None, default=None),
        name="lo1",
    )
    assert mf_lopt._type_adapter.json_schema().get("default") is None
    assert mf_lopt._type_adapter.validate_python(None) is None
    assert (
        len(
            mf_lopt._type_adapter.validate_python(
                [{"id": 1, "name": "a", "price": 2.0}]
            )
        )
        == 1
    )

    # Non-bare field attributes (description, metadata, config) must NOT share bare adapter
    mf_desc = ModelField(
        field_info=FieldInfo(annotation=list[_ItemOut], description="items"),
        name="ld",
    )
    assert mf_desc._type_adapter.json_schema().get("description") == "items"
    assert mf_desc._type_adapter is not mf_list1._type_adapter

    mf_meta = ModelField(
        field_info=FieldInfo(annotation=list[_ItemOut], min_length=1), name="lm"
    )
    assert mf_meta._type_adapter.json_schema().get("minItems") == 1
    assert mf_meta._type_adapter is not mf_list1._type_adapter

    mf_cfg = ModelField(
        field_info=FieldInfo(annotation=list[_ItemOut]),
        name="lc",
        config=ConfigDict(strict=True),
    )
    assert mf_cfg._type_adapter is not mf_list1._type_adapter

    # Computed field in list[M] must expose serialization field
    mf_comp = ModelField(
        field_info=FieldInfo(annotation=list[_ComputedItem]), name="cmp"
    )
    ser_schema = mf_comp._type_adapter.json_schema(mode="serialization")
    assert "doubled" in json.dumps(ser_schema)

    # User-owned _fastapi_bare_type_adapter PrivateAttr must NEVER be overwritten
    mf_user = ModelField(
        field_info=FieldInfo(annotation=list[_UserAttrModel]), name="ua"
    )
    assert "_fastapi_bare_type_adapter" in _UserAttrModel.__private_attributes__
    assert "_fastapi_bare_type_adapter" not in _UserAttrModel.__dict__
    assert len(mf_user._type_adapter.validate_python([{"x": 1}])) == 1

    # BaseModel / RootModel / unparameterized Generic must NOT fail or corrupt
    mf_bm = ModelField(field_info=FieldInfo(annotation=list[BaseModel]), name="bm")
    assert mf_bm._type_adapter is not None
    root_cls: Any = RootModel
    mf_rm = ModelField(field_info=FieldInfo(annotation=list[root_cls]), name="rm")
    assert mf_rm._type_adapter is not None
    mf_gen_param = ModelField(
        field_info=FieldInfo(annotation=list[_GenericBox[int]]), name="gp"
    )
    assert mf_gen_param._type_adapter.validate_python([{"value": 7}])[0].value == 7

    # 2. model_rebuild(force=True) invalidates cached container TypeAdapter cleanly
    class _Rebuildable(BaseModel):
        a: int

    mf_rb1 = ModelField(field_info=FieldInfo(annotation=list[_Rebuildable]), name="rb1")
    old_schema = _Rebuildable.__pydantic_core_schema__
    _Rebuildable.model_rebuild(force=True)
    assert _Rebuildable.__pydantic_core_schema__ is not old_schema
    mf_rb2 = ModelField(field_info=FieldInfo(annotation=list[_Rebuildable]), name="rb2")
    assert mf_rb2._type_adapter is not mf_rb1._type_adapter

    # 3. Dynamic model GC leak test: 20 dynamically created models must collect cleanly
    refs: list[weakref.ReferenceType[Any]] = []
    for i in range(20):

        class _Dyn(BaseModel):
            v: int = i

        mf1 = ModelField(field_info=FieldInfo(annotation=list[_Dyn]), name="d1")
        mf2 = ModelField(
            field_info=FieldInfo(annotation=_Dyn | None, default=None), name="d2"
        )
        mf3 = ModelField(field_info=FieldInfo(annotation=dict[str, _Dyn]), name="d3")
        refs.append(weakref.ref(_Dyn))
        del mf1, mf2, mf3, _Dyn
    for cleanup in getattr(typing_mod, "_cleanups", ()):
        cleanup()
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0


def test_pr78_dep_utils_analyze_param_forward_ref_clone_and_fingerprint_parity() -> (
    None
):
    # 1. _contains_unresolved_forward_ref exhaustive check
    assert dep_utils._contains_unresolved_forward_ref(int) is False
    assert dep_utils._contains_unresolved_forward_ref(str | None) is False
    assert dep_utils._contains_unresolved_forward_ref(_ItemIn) is False
    assert dep_utils._contains_unresolved_forward_ref(_ItemIn | None) is False
    assert (
        dep_utils._contains_unresolved_forward_ref(Annotated[str | None, Header()])
        is False
    )
    assert (
        dep_utils._contains_unresolved_forward_ref(Annotated[_ItemIn, Body()]) is False
    )
    assert dep_utils._contains_unresolved_forward_ref("UnresolvedModel") is True
    list_cls: Any = list
    fwd_list_str: Any = list_cls["UnresolvedModel"]
    assert dep_utils._contains_unresolved_forward_ref(fwd_list_str) is True
    fwd_list: Any = list[Any]
    assert dep_utils._contains_unresolved_forward_ref(fwd_list) is False
    annotated_form: Any = Annotated
    fwd_ann: Any = annotated_form["UnresolvedModel", Body()]
    assert dep_utils._contains_unresolved_forward_ref(fwd_ann) is True
    typing_mod: Any = typing
    union_form: Any = typing_mod.Union
    fwd_union: Any = union_form["UnresolvedModel", int]
    assert dep_utils._contains_unresolved_forward_ref(fwd_union) is True

    # 2. analyze_param across special types, Annotated stacked metadata, Param, Form, Header, AliasChoices
    for special_cls in (
        Request,
        WebSocket,
        HTTPConnection,
        Response,
        BackgroundTasks,
        SecurityScopes,
    ):
        pd = dep_utils.analyze_param(
            param_name="s",
            annotation=special_cls,
            value=inspect.Signature.empty,
            path_param_names=set(),
        )
        assert pd.field is None
        assert pd.depends is None
        assert pd.type_annotation is special_cls

    # Multi-metadata Annotated picks last FastAPI-specific annotation (Query over Gt/Field)
    pd_stacked = dep_utils.analyze_param(
        param_name="count",
        annotation=Annotated[
            int, Gt(0), QueryParam(alias="cnt"), QueryParam(alias="c2")
        ],
        value=5,
        path_param_names=set(),
    )
    assert pd_stacked.field is not None
    assert pd_stacked.field.alias == "c2"
    assert pd_stacked.field.default == 5

    # Bare Param() without in_ gets ParamTypes.query
    bare_p = Param()
    pd_bare_p = dep_utils.analyze_param(
        param_name="bp",
        annotation=Annotated[str, bare_p],
        value="x",
        path_param_names=set(),
    )
    assert pd_bare_p.field is not None
    assert getattr(pd_bare_p.field.field_info, "in_", None) == params.ParamTypes.query

    # Header convert_underscores
    pd_hdr = dep_utils.analyze_param(
        param_name="x_req_id",
        annotation=Annotated[str | None, HeaderParam()],
        value=None,
        path_param_names=set(),
    )
    assert pd_hdr.field is not None
    assert pd_hdr.field.alias == "x-req-id"

    pd_hdr_no_conv = dep_utils.analyze_param(
        param_name="x_req_id",
        annotation=Annotated[str | None, HeaderParam(convert_underscores=False)],
        value=None,
        path_param_names=set(),
    )
    assert pd_hdr_no_conv.field is not None
    assert pd_hdr_no_conv.field.alias == "x_req_id"

    # Path AliasChoices resolution
    pd_path_ac = dep_utils.analyze_param(
        param_name="item_id",
        annotation=Annotated[
            int, PathParam(validation_alias=AliasChoices("alt", "item_id"))
        ],
        value=inspect.Signature.empty,
        path_param_names={"item_id"},
    )
    assert pd_path_ac.field is not None
    assert pd_path_ac.field.field_info.validation_alias == "item_id"

    # UploadFile inferred as File
    pd_up = dep_utils.analyze_param(
        param_name="f",
        annotation=UploadFile,
        value=inspect.Signature.empty,
        path_param_names=set(),
    )
    assert pd_up.field is not None
    assert isinstance(pd_up.field.field_info, params.File)

    # Body inferred for BaseModel
    pd_body = dep_utils.analyze_param(
        param_name="item",
        annotation=_ItemIn,
        value=inspect.Signature.empty,
        path_param_names=set(),
    )
    assert pd_body.field is not None
    assert isinstance(pd_body.field.field_info, BodyParam)

    # 3. _clone_model_field preserves all slots, __dict__, and mutation isolation
    src_mf = ModelField(
        field_info=HeaderParam(
            annotation=str | None,
            default=None,
            alias="x-tok",
            convert_underscores=False,
            max_length=32,
            pattern="^[a-z]+$",
        ),
        name="x_tok",
    )
    cloned_mf = dep_utils._clone_model_field(src_mf)
    assert cloned_mf is not src_mf
    assert cloned_mf.field_info is not src_mf.field_info
    assert cloned_mf._type_adapter is src_mf._type_adapter
    assert cloned_mf.field_info.alias == "x-tok"
    assert getattr(cloned_mf.field_info, "convert_underscores", None) is False
    assert len(cloned_mf.field_info.metadata) == 2
    assert cloned_mf.field_info.metadata[0] == src_mf.field_info.metadata[0]
    assert cloned_mf.field_info.metadata[1] is not src_mf.field_info.metadata[1]
    assert (
        cloned_mf.field_info.metadata[1].__dict__
        == src_mf.field_info.metadata[1].__dict__
    )
    cloned_mf.field_info._attributes_set["title"] = "Mut"
    cloned_mf.field_info.metadata.append(Gt(1))
    assert "title" not in src_mf.field_info._attributes_set
    assert len(src_mf.field_info.metadata) == 2

    # 4. _fingerprint_field_info_fast determinism & DefaultPlaceholder distinction
    fp1 = dep_utils._fingerprint_field_info_fast(QueryParam(max_length=10))
    fp2 = dep_utils._fingerprint_field_info_fast(QueryParam(max_length=10))
    fp3 = dep_utils._fingerprint_field_info_fast(QueryParam(max_length=20))
    assert fp1 == fp2
    assert fp1 != fp3


def test_pr78_end_to_end_app_registration_concurrent_openapi_and_runtime() -> None:
    def _build() -> FastAPI:
        app = FastAPI(title="PR78 E2E")
        router = APIRouter(prefix="/api")

        def get_tok(x_tok: Annotated[str | None, Header()] = None) -> str:
            return x_tok or "anon"

        for i in range(15):

            def _make_list(idx: int) -> Any:
                async def ep_list(
                    tags: Annotated[list[str] | None, Query()] = None,
                    session: Annotated[str | None, Cookie()] = None,
                    tok: str = Depends(get_tok),
                ) -> list[_ItemOut]:
                    return [_ItemOut(id=idx, name=f"{tok}:{session}:{tags}", price=1.5)]

                ep_list.__name__ = f"list_{idx}"
                return ep_list

            def _make_opt(idx: int) -> Any:
                async def ep_opt(
                    item_id: Annotated[int, Path(gt=0)],
                    payload: Annotated[_ItemIn | None, Body()] = None,
                    tok: str = Depends(get_tok),
                ) -> _ItemOut | None:
                    if payload is None:
                        return None
                    return _ItemOut(
                        id=item_id + idx,
                        name=f"{payload.name}:{tok}",
                        price=payload.price,
                    )

                ep_opt.__name__ = f"opt_{idx}"
                return ep_opt

            def _make_form(idx: int) -> Any:
                async def ep_form(
                    username: Annotated[str, Form()],
                ) -> dict[str, _ItemOut]:
                    return {username: _ItemOut(id=idx, name=username, price=0.0)}

                ep_form.__name__ = f"form_{idx}"
                return ep_form

            router.get(f"/list/{i}", response_model=list[_ItemOut])(_make_list(i))
            router.post(f"/opt/{i}/{{item_id}}", response_model=_ItemOut | None)(
                _make_opt(i)
            )
            router.post(f"/form/{i}", response_model=dict[str, _ItemOut])(_make_form(i))
        app.include_router(router)
        return app

    # Thread-safety check on concurrent container TypeAdapter creation + OpenAPI generation
    results: list[str] = []
    errors: list[BaseException] = []
    barrier = threading.Barrier(6)

    def _worker() -> None:
        try:
            barrier.wait()
            a = _build()
            sha = hashlib.sha256(
                json.dumps(a.openapi(), sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            results.append(sha)
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(results) == 6
    assert len(set(results)) == 1

    app = _build()
    with TestClient(app) as client:
        r1 = client.get("/api/list/2?tags=a&tags=b", headers={"x-tok": "t1"})
        assert r1.status_code == 200
        assert r1.json() == [{"id": 2, "name": "t1:None:['a', 'b']", "price": 1.5}]

        r2 = client.post("/api/opt/3/4", json={"name": "pen", "price": 3.5})
        assert r2.status_code == 200
        assert r2.json() == {"id": 7, "name": "pen:anon", "price": 3.5}

        r3 = client.post("/api/opt/3/4")
        assert r3.status_code == 200
        assert r3.json() is None

        r4 = client.post("/api/form/1", data={"username": "alice"})
        assert r4.status_code == 200
        assert r4.json() == {"alice": {"id": 1, "name": "alice", "price": 0.0}}

    assert v2.asdict(QueryParam())["annotation"] is None
