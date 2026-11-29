import gc
import pickle
import weakref
from typing import Any, ClassVar

from fastapi import Depends, FastAPI
from fastapi._compat.v2 import ModelField
from fastapi.dependencies.models import Dependant, _get_dependant_runtime_cache
from fastapi.testclient import TestClient
from pydantic import BaseModel, PrivateAttr, create_model
from pydantic.fields import FieldInfo


def _r5_sync_gen() -> object:
    yield "sync-val"


async def _r5_async_gen() -> object:
    yield "async-val"


def _r5_plain() -> str:
    return "plain-val"


class _SlottedDependantSubclass(Dependant):
    __slots__ = ("extra_tag",)

    def __init__(self, *args: Any, extra_tag: str = "tag", **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.extra_tag = extra_tag


class _DictDependantSubclass(Dependant):
    custom_attr: int


def test_r5_di_1_plain_override_by_generator_preserves_scope_separation_and_mid_request_cache() -> (
    None
):
    # Case 1a: Depends(plain_orig) (scope=None -> "") vs Depends(plain_orig, scope="request")
    # overridden by a yield generator MUST NOT collapse cache keys.
    calls_a: list[str] = []

    def plain_orig() -> int:
        calls_a.append("plain")
        return len(calls_a)

    def gen_ovr():
        calls_a.append("gen_ovr")
        yield len(calls_a)

    app_a = FastAPI()

    @app_a.get("/s")
    def ep_a(
        a: int = Depends(plain_orig),
        b: int = Depends(plain_orig, scope="request"),
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    client_a = TestClient(app_a)
    assert client_a.get("/s").json() == {"a": 1, "b": 2}
    assert calls_a == ["plain", "plain"]

    calls_a.clear()
    app_a.dependency_overrides[plain_orig] = gen_ovr
    assert client_a.get("/s").json() == {"a": 1, "b": 2}
    assert calls_a == ["gen_ovr", "gen_ovr"]

    # Control: Depends(gen_orig) vs Depends(gen_orig, scope="request") both have
    # computed_scope == "request", so overriding with plain_ovr still calls once.
    calls_ctrl: list[str] = []

    def gen_orig():
        calls_ctrl.append("gen_orig")
        yield len(calls_ctrl)

    def plain_ovr() -> int:
        calls_ctrl.append("plain_ovr")
        return len(calls_ctrl)

    app_ctrl = FastAPI()

    @app_ctrl.get("/ctrl")
    def ep_ctrl(
        a: int = Depends(gen_orig),
        b: int = Depends(gen_orig, scope="request"),
    ) -> dict[str, int]:
        return {"a": a, "b": b}

    app_ctrl.dependency_overrides[gen_orig] = plain_ovr
    assert TestClient(app_ctrl).get("/ctrl").json() == {"a": 1, "b": 1}
    assert calls_ctrl == ["plain_ovr"]

    # Case 1b: Mid-request override plain -> generator MUST hit dependency_cache[(dep_p, (), "")]
    calls_b: list[str] = []

    def dep_p() -> str:
        calls_b.append("orig_p")
        return "orig_p"

    def ovr_g():
        calls_b.append("ovr_g")
        yield "ovr_g"

    app_b = FastAPI()

    def mut() -> str:
        app_b.dependency_overrides[dep_p] = ovr_g
        return "m"

    @app_b.get("/m")
    def ep_b(
        a: str = Depends(dep_p),
        m: str = Depends(mut),
        b: str = Depends(dep_p),
    ) -> dict[str, str]:
        return {"a": a, "m": m, "b": b}

    assert TestClient(app_b).get("/m").json() == {
        "a": "orig_p",
        "m": "m",
        "b": "orig_p",
    }
    assert calls_b == ["orig_p"]


def test_r5_compat_1_user_defined_bare_adapter_attr_never_clobbered() -> None:
    class UserClassVar(BaseModel):
        _fastapi_bare_type_adapter: ClassVar[str] = "user_cv"
        x: int

    class UserProp(BaseModel):
        x: int

        @property
        def _fastapi_bare_type_adapter(self) -> str:
            return f"prop:{self.x}"

    class ChildInheritedProp(UserProp):
        y: int

    class UserPrivate(BaseModel):
        _fastapi_bare_type_adapter: str = PrivateAttr(default="priv_val")
        x: int

    class UserMethod(BaseModel):
        x: int

        def _fastapi_bare_type_adapter(self) -> str:
            return f"meth:{self.x}"

    app = FastAPI()

    @app.post("/cv")
    def e_cv(m: UserClassVar) -> UserClassVar:
        return m

    @app.post("/pr")
    def e_pr(m: UserProp) -> UserProp:
        return m

    @app.post("/ch")
    def e_ch(m: ChildInheritedProp) -> ChildInheritedProp:
        return m

    @app.post("/pv")
    def e_pv(m: UserPrivate) -> UserPrivate:
        return m

    @app.post("/mt")
    def e_mt(m: UserMethod) -> UserMethod:
        return m

    client = TestClient(app)
    assert client.post("/cv", json={"x": 1}).json() == {"x": 1}
    assert client.post("/pr", json={"x": 2}).json() == {"x": 2}
    assert client.post("/ch", json={"x": 3, "y": 4}).json() == {"x": 3, "y": 4}
    assert client.post("/pv", json={"x": 5}).json() == {"x": 5}
    assert client.post("/mt", json={"x": 6}).json() == {"x": 6}

    assert UserClassVar._fastapi_bare_type_adapter == "user_cv"
    assert UserProp(x=2)._fastapi_bare_type_adapter == "prop:2"
    assert ChildInheritedProp(x=3, y=4)._fastapi_bare_type_adapter == "prop:3"
    assert UserPrivate(x=5)._fastapi_bare_type_adapter == "priv_val"
    assert UserMethod(x=6)._fastapi_bare_type_adapter() == "meth:6"

    # Normal models still hit the bare adapter cache AND still GC cleanly
    dyn_model = create_model("DynR5Model", a=(int, ...))
    mf1 = ModelField(field_info=FieldInfo(annotation=dyn_model), name="m1")
    mf2 = ModelField(field_info=FieldInfo(annotation=dyn_model), name="m2")
    assert mf1._type_adapter is mf2._type_adapter
    model_ref = weakref.ref(dyn_model)
    del mf1, mf2, dyn_model
    gc.collect()
    assert model_ref() is None


def test_r5_di_2_dependant_pickle_after_runtime_cache_warmed() -> None:
    for fn in (_r5_plain, _r5_sync_gen, _r5_async_gen):
        for protocol in (pickle.DEFAULT_PROTOCOL, pickle.HIGHEST_PROTOCOL):
            d = Dependant(call=fn)
            rt_before = _get_dependant_runtime_cache(dependant=d)
            raw = pickle.dumps(d, protocol=protocol)
            unpickled = pickle.loads(raw)
            assert unpickled._runtime_cache is None
            rt_after = _get_dependant_runtime_cache(dependant=unpickled)
            assert rt_after.cache_key == rt_before.cache_key
            assert rt_after.call_kind == rt_before.call_kind

    # Slotted subclass
    slotted = _SlottedDependantSubclass(call=_r5_async_gen, extra_tag="custom")
    _get_dependant_runtime_cache(dependant=slotted)
    unpickled_slotted = pickle.loads(pickle.dumps(slotted))
    assert unpickled_slotted._runtime_cache is None
    assert unpickled_slotted.extra_tag == "custom"

    # __dict__ subclass
    with_dict = _DictDependantSubclass(call=_r5_sync_gen)
    with_dict.custom_attr = 42
    _get_dependant_runtime_cache(dependant=with_dict)
    unpickled_dict = pickle.loads(pickle.dumps(with_dict))
    assert unpickled_dict._runtime_cache is None
    assert unpickled_dict.custom_attr == 42
