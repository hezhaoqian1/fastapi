import cProfile
import functools
import gc
import inspect
import pstats
import weakref
from collections.abc import AsyncGenerator, Generator
from typing import Annotated, Any, ForwardRef

import pytest
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    Header,
    Query,
    Request,
    Response,
    WebSocket,
)
from fastapi import routing as fastapi_routing
from fastapi.dependencies import models as dep_models
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant, _ScopeTrackedList
from fastapi.exceptions import DependencyScopeError
from fastapi.routing import APIRoute
from fastapi.security import SecurityScopes
from fastapi.sse import EventSourceResponse, ServerSentEvent
from fastapi.testclient import TestClient
from pydantic import BaseModel
from starlette.requests import HTTPConnection


class _PR80Item(BaseModel):
    id: int
    name: str


class _PR80Out(BaseModel):
    ok: bool
    detail: str = ""


class _CustomAnnotationsDict(dict[str, Any]):
    def __init__(self, data: dict[str, Any]) -> None:
        super().__init__(data)
        self.gets = 0

    def __getitem__(self, key: str) -> Any:
        self.gets += 1
        return super().__getitem__(key)


def test_pr80_plain_function_signature_and_return_extraction_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI(title="PR80 Sig Parity")

    # 1. Complex parameter layout: pos-or-kw, kw-only with explicit None default
    @app.get("/complex/{item_id}")
    async def ep_complex(
        item_id: int,
        q: Annotated[str, Query(min_length=1)] = "abc",
        *,
        opt: str | None = None,
        flag: bool = True,
    ) -> _PR80Out:
        return _PR80Out(ok=flag, detail=f"{item_id}:{q}:{opt}")

    # Positional-only + *args + kw-only + **kwargs parameter extraction via get_dependant
    def _posonly_and_var(
        a: int,
        /,
        b: str = "x",
        *args: int,
        c: float = 1.5,
        d: bool,
        **kwargs: str,
    ) -> _PR80Out:
        return _PR80Out(ok=d, detail=f"{a}:{b}:{c}:{args}:{kwargs}")

    dep_pv = dep_utils.get_dependant(path="/pv/{a}", call=_posonly_and_var)
    assert [f.name for f in dep_pv.path_params] == ["a"]
    assert [f.name for f in dep_pv.query_params] == ["b", "args", "c", "d", "kwargs"]

    # 2. Explicit None and type(None) parameter & return annotations
    @app.get("/none-ret")
    async def ep_none_ret(x: None = None) -> None:
        assert x is None
        return None

    async def ep_nonetype_ret(x: Any = None) -> Any:
        assert x is None
        return None

    ep_nonetype_ret.__annotations__ = {"x": type(None), "return": type(None)}
    app.get("/nonetype-ret")(ep_nonetype_ret)

    # 3. Explicit response_model (no _out_return_annotation path)
    @app.post("/explicit-rm", response_model=_PR80Out)
    async def ep_explicit_rm(body: _PR80Item) -> dict[str, Any]:
        return {"ok": True, "detail": body.name}

    # 4. String & ForwardRef annotations (bare str, stringified container/Annotated, ForwardRef)
    @app.post("/fwd-str")
    async def ep_fwd_str(
        body: "_PR80Item",
        items: "list[_PR80Item] | None" = None,
        q: "Annotated[str, Query()]" = "hi",
    ) -> "_PR80Out":
        return _PR80Out(ok=True, detail=f"{body.name}:{len(items or [])}:{q}")

    async def ep_fwd_obj(x: Any = 7) -> dict[str, int]:
        return {"x": x}

    ep_fwd_obj.__annotations__ = {"x": ForwardRef("int"), "return": dict[str, int]}
    app.get("/fwd-obj")(ep_fwd_obj)

    # 5. Function with custom __signature__ and functools.wraps (__wrapped__)
    async def _raw_impl(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return dict(kwargs)

    _raw_impl_any: Any = _raw_impl
    _raw_impl_any.__signature__ = inspect.Signature(
        [
            inspect.Parameter(
                "custom_q",
                inspect.Parameter.KEYWORD_ONLY,
                default="sig_default",
                annotation=str,
            )
        ],
        return_annotation=dict[str, Any],
    )
    app.get("/custom-sig")(_raw_impl)

    async def _inner_wrapped(real_q: str = "wrapped_ok") -> dict[str, str]:
        return {"real_q": real_q}

    @functools.wraps(_inner_wrapped)
    async def _outer_wrapped(*args: Any, **kwargs: Any) -> dict[str, str]:
        return await _inner_wrapped(*args, **kwargs)

    app.get("/wrapped")(_outer_wrapped)

    # 6. Callable class & bound method
    class _CallableEndpoint:
        async def __call__(self, tag: str = "cls") -> dict[str, str]:
            return {"tag": tag}

    class _BoundHolder:
        async def handle(self, tag: str = "bound") -> dict[str, str]:
            return {"tag": tag}

    app.get("/callable-cls")(_CallableEndpoint())
    app.get("/bound-method")(_BoundHolder().handle)

    with TestClient(app) as client:
        assert client.get("/complex/5?q=hello&flag=false").json() == {
            "ok": False,
            "detail": "5:hello:None",
        }
        assert client.get("/none-ret").json() is None
        assert client.get("/nonetype-ret").json() is None
        assert client.post("/explicit-rm", json={"id": 1, "name": "box"}).json() == {
            "ok": True,
            "detail": "box",
        }
        assert client.post(
            "/fwd-str?q=yo", json={"body": {"id": 2, "name": "f"}}
        ).json() == {
            "ok": True,
            "detail": "f:0:yo",
        }
        assert client.get("/fwd-obj?x=9").json() == {"x": 9}
        assert client.get("/custom-sig?custom_q=ok").json() == {"custom_q": "ok"}
        assert client.get("/wrapped?real_q=hi").json() == {"real_q": "hi"}
        assert client.get("/callable-cls?tag=c1").json() == {"tag": "c1"}
        assert client.get("/bound-method?tag=b1").json() == {"tag": "b1"}

    # 7. Custom __annotations__ dict subclass falls back safely
    def _custom_ann_fn(a: int = 1) -> dict[str, int]:
        return {"a": a}

    cm = _CustomAnnotationsDict({"a": int, "return": dict[str, int]})
    _custom_ann_any: Any = _custom_ann_fn
    _custom_ann_any.__annotations__ = cm
    dep_cm = dep_utils.get_dependant(path="/cm", call=_custom_ann_fn)
    assert [f.name for f in dep_cm.query_params] == ["a"]

    # 8. Monkeypatching inspect.signature / get_typed_signature / get_typed_annotation / get_typed_return_annotation
    async def _plain_ep(x: int = 1) -> dict[str, int]:
        return {"x": x}

    sig_hits = 0
    orig_sig = inspect.signature

    def _spy_sig(*a: Any, **kw: Any) -> inspect.Signature:
        nonlocal sig_hits
        sig_hits += 1
        return orig_sig(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(inspect, "signature", _spy_sig)
        _ = APIRoute("/spy-sig", _plain_ep, methods=["GET"])
    assert sig_hits >= 1

    gts_hits = 0
    orig_gts = dep_utils.get_typed_signature

    def _spy_gts(c: Any) -> inspect.Signature:
        nonlocal gts_hits
        gts_hits += 1
        return orig_gts(c)

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_typed_signature", _spy_gts)
        _ = APIRoute("/spy-gts", _plain_ep, methods=["GET"])
    assert gts_hits >= 1

    gta_hits = 0
    orig_gta = dep_utils.get_typed_annotation

    def _spy_gta(ann: Any, globalns: dict[str, Any]) -> Any:
        nonlocal gta_hits
        gta_hits += 1
        return orig_gta(ann, globalns)

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "get_typed_annotation", _spy_gta)
        _ = APIRoute("/spy-gta", _plain_ep, methods=["GET"])
    assert gta_hits >= 1

    gtr_hits = 0
    orig_gtr = dep_utils.get_typed_return_annotation

    def _spy_gtr(c: Any) -> Any:
        nonlocal gtr_hits
        gtr_hits += 1
        return orig_gtr(c)

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "get_typed_return_annotation", _spy_gtr)
        _ = APIRoute("/spy-gtr", _plain_ep, methods=["GET"])
    assert gtr_hits >= 1


def test_pr80_non_field_special_params_and_dependant_subclass_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _SubRequest(Request):
        pass

    class _SubResponse(Response):
        pass

    model_and_request_cls: Any = type("_ModelAndRequest", (BaseModel, Request), {})

    async def _all_specials(
        req: _SubRequest,
        conn: HTTPConnection,
        resp: _SubResponse,
        bg: BackgroundTasks,
        scopes: SecurityScopes,
        item: _PR80Item,
        tags: list[str] | None = None,
        q: int = 1,
    ) -> dict[str, Any]:
        return {"ok": True}

    dep = dep_utils.get_dependant(path="/spec", call=_all_specials)
    assert dep.request_param_name == "req"
    assert dep.http_connection_param_name == "conn"
    assert dep.response_param_name == "resp"
    assert dep.background_tasks_param_name == "bg"
    assert dep.security_scopes_param_name == "scopes"
    assert {f.name for f in dep.body_params} == {"item", "tags"}
    assert [f.name for f in dep.query_params] == ["q"]

    async def _ws_special(ws: WebSocket) -> None:
        return None

    dep_ws = dep_utils.get_dependant(path="/ws", call=_ws_special)
    assert dep_ws.websocket_param_name == "ws"

    # Multiple inheritance (BaseModel, Request) still recognized as Request
    dep_mi = Dependant(call=_all_specials)
    assert (
        dep_utils._add_non_field_param_to_dependency(
            param_name="mr",
            type_annotation=model_and_request_cls,
            dependant=dep_mi,
        )
        is True
    )
    assert dep_mi.request_param_name == "mr"

    # Generic aliases and non-types return None cleanly
    for non_type in (None, list[Request], Request | None, Annotated[int, Query()], 123):
        assert (
            dep_utils._add_non_field_param_to_dependency(
                param_name="x",
                type_annotation=non_type,
                dependant=dep_mi,
            )
            is None
        )

    # Monkeypatching dep_utils.lenient_issubclass is observed
    li_hits = 0
    dep_utils_any: Any = dep_utils
    orig_li = dep_utils_any.lenient_issubclass

    def _spy_li(cls: Any, class_or_tuple: Any) -> bool:
        nonlocal li_hits
        li_hits += 1
        return bool(orig_li(cls, class_or_tuple))

    with monkeypatch.context() as mp:
        mp.setattr(dep_utils, "lenient_issubclass", _spy_li)
        assert (
            dep_utils._add_non_field_param_to_dependency(
                param_name="q", type_annotation=int, dependant=dep_mi
            )
            is None
        )
    assert li_hits >= 1

    # Dependant & __slots__ subclass initialization parity
    d0 = Dependant(name="d0", path="/p")
    assert isinstance(d0.path_params, _ScopeTrackedList)
    assert isinstance(d0.query_params, _ScopeTrackedList)
    assert isinstance(d0.header_params, _ScopeTrackedList)
    assert isinstance(d0.cookie_params, _ScopeTrackedList)
    assert isinstance(d0.body_params, _ScopeTrackedList)
    assert isinstance(d0.dependencies, _ScopeTrackedList)
    assert d0._runtime_cache is None

    class _SlottedDependant(Dependant):
        __slots__ = ("extra_tag",)
        extra_tag: str

        def __init__(self, extra_tag: str) -> None:
            super().__init__(name="slot_dep")
            object.__setattr__(self, "extra_tag", extra_tag)

    sd = _SlottedDependant("v1")
    assert sd.name == "slot_dep"
    assert sd.extra_tag == "v1"


def test_pr80_generator_detection_and_native_callable_cache_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI(title="PR80 Gen Parity")

    # 1. Sync generator -> JSONL stream, async generator -> JSONL & SSE stream
    @app.get("/sync-gen")
    def ep_sync_gen() -> Generator[_PR80Out, None, None]:
        yield _PR80Out(ok=True, detail="s1")

    @app.get("/async-gen")
    async def ep_async_gen() -> AsyncGenerator[_PR80Out, None]:
        yield _PR80Out(ok=True, detail="a1")

    @app.get("/sse-gen", response_class=EventSourceResponse)
    async def ep_sse_gen() -> AsyncGenerator[ServerSentEvent, None]:
        yield ServerSentEvent(data="hello")

    # 2. Wrapped generator function (plain FunctionType with __wrapped__)
    async def _raw_agen() -> AsyncGenerator[_PR80Out, None]:
        yield _PR80Out(ok=True, detail="wrapped")

    @functools.wraps(_raw_agen)
    def _wrapped_agen() -> AsyncGenerator[_PR80Out, None]:
        return _raw_agen()

    app.get("/wrapped-gen")(_wrapped_agen)

    # 3. Callable object generator
    class _CallableGen:
        async def __call__(self) -> AsyncGenerator[_PR80Out, None]:
            yield _PR80Out(ok=True, detail="obj")

    app.get("/callable-gen")(_CallableGen())

    routes = {r.path: r for r in app.routes if isinstance(r, APIRoute)}
    assert routes["/sync-gen"].is_json_stream is True
    assert routes["/async-gen"].is_json_stream is True
    assert routes["/sse-gen"].is_sse_stream is True
    assert routes["/wrapped-gen"].is_json_stream is True
    assert routes["/callable-gen"].is_json_stream is True

    with TestClient(app) as client:
        assert '"detail":"s1"' in client.get("/sync-gen").text
        assert '"detail":"a1"' in client.get("/async-gen").text
        assert 'data: "hello"' in client.get("/sse-gen").text
        assert '"detail":"wrapped"' in client.get("/wrapped-gen").text
        assert '"detail":"obj"' in client.get("/callable-gen").text

    # 4. DependencyScopeError for request-scoped generator depending on function-scoped dep
    def _fn_dep() -> Generator[int, None, None]:
        yield 1

    def _req_gen_dep(
        x: int = Depends(_fn_dep, scope="function"),
    ) -> Generator[int, None, None]:
        yield x

    bad_app = FastAPI()
    with pytest.raises(DependencyScopeError):

        @bad_app.get("/bad-scope")
        async def _bad_ep(y: int = Depends(_req_gen_dep, scope="request")) -> int:
            return y

    # 5. Monkeypatching inspect.isgeneratorfunction / routing._is_gen_callable observed
    ig_hits = 0
    orig_ig = inspect.isgeneratorfunction

    def _spy_ig(obj: Any) -> bool:
        nonlocal ig_hits
        ig_hits += 1
        return orig_ig(obj)

    async def _plain_route_ep(
        q: Annotated[str | None, Query()] = None,
        x_h: Annotated[str | None, Header()] = None,
    ) -> dict[str, str | None]:
        return {"q": q, "h": x_h}

    with monkeypatch.context() as mp:
        mp.setattr(inspect, "isgeneratorfunction", _spy_ig)
        _ = APIRoute("/spy-ig", _plain_route_ep, methods=["GET"])
    assert ig_hits >= 1

    rt_ig_hits = 0
    routing_any: Any = fastapi_routing
    orig_rt_ig = routing_any._is_gen_callable

    def _spy_rt_ig(call: Any) -> bool:
        nonlocal rt_ig_hits
        rt_ig_hits += 1
        return bool(orig_rt_ig(call))

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "_is_gen_callable", _spy_rt_ig)
        _ = APIRoute("/spy-rt-ig", _plain_route_ep, methods=["GET"])
    assert rt_ig_hits >= 1

    # 6. Native _is_*_callable_cached cache_info() contract stays 100% intact
    async def _native_probe() -> None:
        return None

    dep_models._is_gen_callable_cached.cache_clear()
    dep_models._is_async_gen_callable_cached.cache_clear()
    dep_models._is_coroutine_callable_cached.cache_clear()
    for _ in range(2):
        assert dep_models._is_gen_callable(_native_probe) is False
        assert dep_models._is_async_gen_callable(_native_probe) is False
        assert dep_models._is_coroutine_callable(_native_probe) is True
    for c in (
        dep_models._is_gen_callable_cached,
        dep_models._is_async_gen_callable_cached,
        dep_models._is_coroutine_callable_cached,
    ):
        info = c.cache_info()
        assert info.hits == 1
        assert info.misses == 1


def test_pr80_structural_cprofile_edge_cases_and_dynamic_app_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _shared_dep(
        q: Annotated[str | None, Query()] = None,
        x_tok: Annotated[str | None, Header()] = None,
    ) -> str:
        return q or x_tok or ""

    def _build_150() -> FastAPI:
        app = FastAPI(title="PR80 Structural")
        for i in range(150):

            def _make(idx: int) -> Any:
                if idx % 3 == 0:

                    async def ep_get(
                        item_id: int,
                        dep: Annotated[str, Depends(_shared_dep)],
                        limit: Annotated[int, Query(ge=1, le=50)] = 10,
                    ) -> list[_PR80Out]:
                        return [
                            _PR80Out(ok=True, detail=f"{idx}:{item_id}:{dep}:{limit}")
                        ]

                    ep_get.__name__ = f"g_{idx}"
                    return ep_get
                if idx % 3 == 1:

                    async def ep_post(
                        item_id: int,
                        body: _PR80Item,
                        dep: Annotated[str, Depends(_shared_dep)],
                    ) -> _PR80Out:
                        return _PR80Out(ok=True, detail=f"{body.name}:{item_id}:{dep}")

                    ep_post.__name__ = f"p_{idx}"
                    return ep_post

                async def ep_erm(item_id: int, q: str = "a") -> dict[str, Any]:
                    return {"ok": True, "detail": f"{item_id}:{q}"}

                ep_erm.__name__ = f"e_{idx}"
                return ep_erm

            if i % 3 == 0:
                app.get(f"/g_{i}/{{item_id:int}}")(_make(i))
            elif i % 3 == 1:
                app.post(f"/p_{i}/{{item_id:int}}")(_make(i))
            else:
                app.get(f"/e_{i}/{{item_id:int}}", response_model=_PR80Out)(_make(i))
        return app

    pr = cProfile.Profile()
    pr.enable()
    app = _build_150()
    pr.disable()

    st: Any = pstats.Stats(pr)
    sig_calls = 0
    tsr_calls = 0
    cache_calls = 0
    li_calls = 0
    for (fname, _ln, fn), (cc, _nc, _tt, _ct, _callers) in st.stats.items():
        norm = fname.replace("\\", "/").lower()
        if norm.endswith("inspect.py") and fn == "signature":
            sig_calls += cc
        elif (
            norm.endswith("dependencies/utils.py")
            and fn == "_get_typed_signature_and_return"
        ):
            tsr_calls += cc
        elif norm.endswith("dependencies/models.py") and fn == "__call__":
            cache_calls += cc
        elif norm.endswith("_compat/shared.py") and fn == "lenient_issubclass":
            li_calls += cc

    assert sig_calls <= 2, f"inspect.signature called {sig_calls} times"
    assert tsr_calls == 0, f"_get_typed_signature_and_return called {tsr_calls} times"
    assert cache_calls == 0, f"callable cache __call__ called {cache_calls} times"
    assert li_calls <= 900, f"lenient_issubclass called {li_calls} times"
    assert len(app.openapi()["paths"]) == 150

    # Edge case 1: Syntax-error string return annotation still raises SyntaxError even with explicit response_model
    def _bad_ret_str(x: int = 1) -> Any:
        return x

    _bad_ret_str.__annotations__ = {"x": int, "return": "1 +"}
    err_app = FastAPI()
    with pytest.raises(SyntaxError):
        err_app.get("/bad-ret", response_model=int)(_bad_ret_str)

    # Edge case 2: Monkeypatching dep_models._is_gen_callable is observed by _is_any_gen_callable_fast
    dm_hits = 0
    orig_dm_ig = dep_models._is_gen_callable

    def _spy_dm_ig(call: Any) -> bool:
        nonlocal dm_hits
        dm_hits += 1
        return orig_dm_ig(call)

    async def _plain_fn(x: int = 1) -> int:
        return x

    with monkeypatch.context() as mp:
        mp.setattr(dep_models, "_is_gen_callable", _spy_dm_ig)
        assert dep_models._is_any_gen_callable_fast(_plain_fn) is False
    assert dm_hits >= 1

    # Edge case 3: Dependant subclass overriding a slot attribute via property still hits setter
    prop_writes: list[Any] = []

    class _PropDependant(Dependant):
        def __init__(self) -> None:
            object.__setattr__(self, "_custom_pp", [])
            super().__init__(name="prop_dep")

        @property
        def path_params(self) -> list[Any]:
            return list(object.__getattribute__(self, "_custom_pp"))

        @path_params.setter
        def path_params(self, value: list[Any]) -> None:
            prop_writes.append(value)
            object.__setattr__(self, "_custom_pp", value)

    pd = _PropDependant()
    assert pd.name == "prop_dep"
    assert len(prop_writes) == 1

    # Edge case 4: Dynamic app GC check (0/20 alive)
    refs: list[weakref.ReferenceType[FastAPI]] = []
    for k in range(20):
        da = FastAPI(title=f"DynPR80_{k}")

        @da.get(f"/k_{k}/{{item_id:int}}")
        async def _dyn_ep(
            item_id: int, dep: Annotated[str, Depends(_shared_dep)]
        ) -> _PR80Out:
            return _PR80Out(ok=True, detail=f"{item_id}:{dep}")

        _ = da.openapi()
        with TestClient(da) as client:
            assert client.get(f"/k_{k}/3?q=hi").json() == {"ok": True, "detail": "3:hi"}
        refs.append(weakref.ref(da))
        del client, da
    gc.collect()
    assert sum(1 for r in refs if r() is not None) == 0
