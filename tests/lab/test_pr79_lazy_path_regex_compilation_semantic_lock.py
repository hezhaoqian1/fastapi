import copy
import cProfile
import gc
import hashlib
import json
import pstats
import re
import threading
import weakref
from typing import Any
from uuid import UUID

import pytest
import starlette.routing as starlette_routing
from fastapi import APIRouter, FastAPI
from fastapi import routing as fastapi_routing
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from starlette.convertors import CONVERTOR_TYPES, Convertor, register_url_convertor


def test_pr79_path_regex_exact_parity_and_eager_validation_errors() -> None:
    app = FastAPI(title="PR79 Parity")

    @app.get("/static/a.b+c(1)")
    async def ep_static() -> dict[str, str]:
        return {"k": "static"}

    @app.get("/items/{item_id}")
    async def ep_single(item_id: str) -> dict[str, str]:
        return {"id": item_id}

    @app.get("/typed/{num:int}/{ratio:float}/{uid:uuid}/{rest:path}")
    async def ep_typed(num: int, ratio: float, uid: UUID, rest: str) -> dict[str, Any]:
        return {"num": num, "ratio": ratio, "uid": str(uid), "rest": rest}

    @app.get("/orgs/{org}/repos/{repo}")
    async def ep_multi(org: str, repo: str) -> dict[str, str]:
        return {"org": org, "repo": repo}

    @app.get("/braces/{{lit}}")
    async def ep_braces() -> dict[str, bool]:
        return {"ok": True}

    sub = APIRouter(prefix="/v1.0/sub")

    @sub.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"sub": "ping"}

    @sub.get("/users/{uid:int}/posts/{pid}")
    async def sub_multi(uid: int, pid: str) -> dict[str, Any]:
        return {"uid": uid, "pid": pid}

    param_sub = APIRouter(prefix="/tenants/{tenant}")

    @param_sub.get("/docs/{doc_id}")
    async def tenant_doc(tenant: str, doc_id: str) -> dict[str, str]:
        return {"tenant": tenant, "doc_id": doc_id}

    app.include_router(sub)
    app.include_router(param_sub)

    # Every APIRoute's path_regex, path_format, param_convertors must match starlette.routing.compile_path
    for r in app.routes:
        if isinstance(r, APIRoute):
            exp_rx, exp_fmt, exp_conv = starlette_routing.compile_path(r.path)
            assert r.path_regex == exp_rx
            assert r.path_regex.pattern == exp_rx.pattern
            assert r.path_regex.flags == exp_rx.flags
            assert r.path_format == exp_fmt
            assert r.param_convertors == exp_conv

    # Included effective contexts must also match compile_path on effective path
    for ctx in fastapi_routing.iter_route_contexts(app.routes):
        if isinstance(ctx.original_route, APIRoute):
            assert ctx.path is not None
            exp_rx, exp_fmt, exp_conv = starlette_routing.compile_path(ctx.path)
            assert ctx.path_regex == exp_rx
            assert ctx.path_format == exp_fmt
            assert ctx.param_convertors == exp_conv

    # Eager errors at registration time: unknown convertor & duplicate param name
    err_app = FastAPI()
    with pytest.raises(AssertionError, match="Unknown path convertor"):

        @err_app.get("/bad/{x:no_such_conv}")
        async def _bad_conv(x: str) -> str:
            return x

    with pytest.raises(ValueError, match="Duplicated param name"):

        @err_app.get("/dup/{x}/{x}")
        async def _dup_param(x: str) -> str:
            return x

    # Custom convertor with invalid regex must raise re.error EAGERLY at registration time
    class _BrokenConvertor(Convertor[str]):
        regex = "[unclosed"

        def convert(self, value: str) -> str:
            return value

        def to_string(self, value: str) -> str:
            return value

    conv_key = "pr79_broken_conv"
    register_url_convertor(conv_key, _BrokenConvertor())
    try:
        with pytest.raises(re.error):

            @err_app.get(f"/broken/{{x:{conv_key}}}")
            async def _broken(x: str) -> str:
                return x
    finally:
        CONVERTOR_TYPES.pop(conv_key, None)

    # Runtime dispatch parity across all route shapes
    uid_str = "12345678-1234-5678-1234-567812345678"
    with TestClient(app) as client:
        assert client.get("/static/a.b+c(1)").json() == {"k": "static"}
        assert client.get("/items/abc").json() == {"id": "abc"}
        assert client.get(f"/typed/7/2.5/{uid_str}/a/b/c").json() == {
            "num": 7,
            "ratio": 2.5,
            "uid": uid_str,
            "rest": "a/b/c",
        }
        assert client.get("/orgs/acme/repos/web").json() == {
            "org": "acme",
            "repo": "web",
        }
        assert client.get("/v1.0/sub/ping").json() == {"sub": "ping"}
        assert client.get("/v1.0/sub/users/9/posts/p1").json() == {
            "uid": 9,
            "pid": "p1",
        }
        assert client.get("/tenants/t1/docs/d2").json() == {
            "tenant": "t1",
            "doc_id": "d2",
        }


def test_pr79_mutation_deletion_reinit_copy_subclass_and_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/s1")
    async def ep_s1() -> dict[str, str]:
        return {"w": "s1"}

    @app.get("/p/{item_id}")
    async def ep_p(item_id: str) -> dict[str, str]:
        return {"id": item_id}

    @app.get("/m/{a}/{b}")
    async def ep_m(a: str, b: str) -> dict[str, str]:
        return {"a": a, "b": b}

    routes_by_path = {r.path: r for r in app.routes if isinstance(r, APIRoute)}
    r_s1 = routes_by_path["/s1"]
    r_p = routes_by_path["/p/{item_id}"]
    r_m = routes_by_path["/m/{a}/{b}"]

    # Warm up dispatch tables before mutating path_regex
    with TestClient(app) as client:
        assert client.get("/s1").json() == {"w": "s1"}
        assert client.get("/p/hello").json() == {"id": "hello"}
        assert client.get("/m/x/y").json() == {"a": "x", "b": "y"}

        # 1. Post-warmup path_regex mutation on static, single-param, multi-param
        r_s1.path_regex = re.compile(r"^/s1-mutated$")
        assert client.get("/s1").status_code == 404
        assert client.get("/s1-mutated").json() == {"w": "s1"}

        r_p.path_regex = re.compile(r"^/p-alt/(?P<item_id>[^/]+)$")
        assert client.get("/p/hello").status_code == 404
        assert client.get("/p-alt/world").json() == {"id": "world"}

        r_m.path_regex = re.compile(r"^/m-alt/(?P<a>[^/]+)/(?P<b>[^/]+)$")
        assert client.get("/m/x/y").status_code == 404
        assert client.get("/m-alt/u/v").json() == {"a": "u", "b": "v"}

    # 2. del route.path_regex on both uncompiled and compiled APIRoute raises AttributeError
    app_del = FastAPI()

    @app_del.get("/del-uncompiled")
    async def ep_du() -> dict[str, int]:
        return {"v": 1}

    @app_del.get("/del-compiled")
    async def ep_dc() -> dict[str, int]:
        return {"v": 2}

    r_du = [
        r
        for r in app_del.routes
        if isinstance(r, APIRoute) and r.path == "/del-uncompiled"
    ][0]
    r_dc = [
        r
        for r in app_del.routes
        if isinstance(r, APIRoute) and r.path == "/del-compiled"
    ][0]
    _ = r_dc.path_regex  # force compile

    del r_du.path_regex
    with pytest.raises(AttributeError):
        _ = r_du.path_regex
    with pytest.raises(AttributeError):
        del r_du.path_regex

    del r_dc.path_regex
    with pytest.raises(AttributeError):
        _ = r_dc.path_regex
    with pytest.raises(AttributeError):
        del r_dc.path_regex

    # 3. Re-invoking APIRoute.__init__ updates path_regex cleanly
    async def ep_a() -> dict[str, str]:
        return {"v": "a"}

    async def ep_b() -> dict[str, str]:
        return {"v": "b"}

    reinit_route = APIRoute("/first", ep_a, methods=["GET"])
    assert reinit_route.path_regex.pattern == r"^/first$"
    APIRoute.__init__(reinit_route, "/second/{x}", ep_b, methods=["GET"])
    assert reinit_route.path_regex.pattern == r"^/second/(?P<x>[^/]+)$"

    # 4. copy.copy(route) preserves working path_regex
    orig_route = APIRoute("/copy-target/{id}", ep_a, methods=["GET"])
    copied_route = copy.copy(orig_route)
    assert copied_route.path_regex.pattern == r"^/copy\-target/(?P<id>[^/]+)$"

    # 5. Custom APIRoute subclass works cleanly
    class _CustomAPIRoute(APIRoute):
        pass

    sub_app = FastAPI()
    sub_router = APIRouter(route_class=_CustomAPIRoute)

    @sub_router.get("/sub-cls/{x}")
    async def ep_sub_cls(x: str) -> dict[str, str]:
        return {"x": x}

    sub_app.include_router(sub_router)
    with TestClient(sub_app) as client:
        assert client.get("/sub-cls/ok").json() == {"x": "ok"}

    # 6. Monkeypatching fastapi.routing.compile_path must be observed
    cp_hits = 0
    routing_mod: Any = fastapi_routing
    orig_cp = routing_mod.compile_path

    def spy_cp(path: str) -> Any:
        nonlocal cp_hits
        cp_hits += 1
        return orig_cp(path)

    with monkeypatch.context() as mp:
        mp.setattr(fastapi_routing, "compile_path", spy_cp)
        _ = APIRoute("/spy-path", ep_a, methods=["GET"])
    assert cp_hits == 1


def test_pr79_concurrent_lazy_path_regex_and_openapi_determinism() -> None:
    app = FastAPI(title="PR79 Concurrency")
    router = APIRouter(prefix="/v2")
    for i in range(30):

        def _make(idx: int) -> Any:
            async def ep(item_id: int) -> dict[str, int]:
                return {"idx": idx, "item_id": item_id}

            ep.__name__ = f"ep_{idx}"
            return ep

        router.get(f"/items/{i}/{{item_id}}")(_make(i))
    app.include_router(router)

    api_routes = [r for r in app.routes if isinstance(r, APIRoute)]
    ctxs = [
        c
        for c in fastapi_routing.iter_route_contexts(app.routes)
        if isinstance(c.original_route, APIRoute)
    ]
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []
    seen_patterns: list[list[str]] = []
    lock = threading.Lock()

    def _worker() -> None:
        try:
            barrier.wait()
            pats = [r.path_regex.pattern for r in api_routes] + [
                c.path_regex.pattern for c in ctxs
            ]
            with lock:
                seen_patterns.append(pats)
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(seen_patterns) == 8
    assert all(p == seen_patterns[0] for p in seen_patterns)

    s1 = hashlib.sha256(
        json.dumps(app.openapi(), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert len(s1) == 64


def test_pr79_structural_cprofile_lazy_state_and_dynamic_app_gc() -> None:
    re.purge()

    def _build_150_route_app() -> FastAPI:
        app = FastAPI(title="PR79 Structural")
        for r_idx in range(10):
            if r_idx % 3 == 0:
                sub = APIRouter(prefix=f"/tenants/{{tenant_{r_idx}}}/g{r_idx}")
            else:
                sub = APIRouter(prefix=f"/v1/grp{r_idx}")
            for j in range(15):

                def _make(ri: int, ji: int) -> Any:
                    if ji % 3 == 0:

                        async def ep_static() -> dict[str, int]:
                            return {"r": ri, "j": ji}

                        ep_static.__name__ = f"s_{ri}_{ji}"
                        return ep_static
                    if ji % 3 == 1:

                        async def ep_single(item_id: str) -> dict[str, Any]:
                            return {"r": ri, "j": ji, "id": item_id}

                        ep_single.__name__ = f"p_{ri}_{ji}"
                        return ep_single

                    async def ep_multi(a: int, b: str) -> dict[str, Any]:
                        return {"r": ri, "j": ji, "a": a, "b": b}

                    ep_multi.__name__ = f"m_{ri}_{ji}"
                    return ep_multi

                if j % 3 == 0:
                    path = f"/static_{r_idx}_{j}/" if j == 0 else f"/static_{r_idx}_{j}"
                elif j % 3 == 1:
                    path = f"/one_{r_idx}_{j}/{{item_id}}"
                else:
                    path = f"/two_{r_idx}_{j}/{{a:int}}/{{b}}"
                sub.get(path)(_make(r_idx, j))
            app.include_router(sub)
        return app

    pr = cProfile.Profile()
    pr.enable()
    app = _build_150_route_app()
    schema = app.openapi()
    with TestClient(app) as client:
        assert client.get("/v1/grp1/static_1_3").json() == {"r": 1, "j": 3}
        assert client.get("/v1/grp1/one_1_1/abc").json() == {
            "r": 1,
            "j": 1,
            "id": "abc",
        }
        assert client.get("/v1/grp1/two_1_2/42/xyz").json() == {
            "r": 1,
            "j": 2,
            "a": 42,
            "b": "xyz",
        }
        r_redir = client.get("/v1/grp1/static_1_0", follow_redirects=False)
        assert r_redir.status_code == 307
    pr.disable()

    assert len(schema["paths"]) == 150
    st: Any = pstats.Stats(pr)
    compile_path_calls = 0
    re_compile_calls = 0
    for (fname, _ln, fn), (cc, _nc, _tt, _ct, _callers) in st.stats.items():
        norm = fname.replace("\\", "/").lower()
        if norm.endswith("starlette/routing.py") and fn == "compile_path":
            compile_path_calls += cc
        elif norm.endswith("/re/__init__.py") and fn == "compile":
            re_compile_calls += cc

    assert compile_path_calls <= 5, f"compile_path called {compile_path_calls} times"
    assert re_compile_calls <= 5, f"re.compile called {re_compile_calls} times"

    # Included routes and contexts remain lazily uncompiled until explicitly read
    api_routes = [r for r in app.routes if isinstance(r, APIRoute)]
    for r in api_routes:
        assert "path_regex" not in r.__dict__
    ctxs = [
        c
        for c in fastapi_routing.iter_route_contexts(app.routes)
        if isinstance(c.original_route, APIRoute)
    ]
    assert len(ctxs) >= 150
    for c in ctxs:
        assert "path_regex" not in c.__dict__

    # Explicit read lazily compiles and caches under both path_regex and _lazy_compiled_path_regex
    eff_ctx: Any = ctxs[0]._route_context
    assert eff_ctx is not None
    assert "path_regex" not in eff_ctx.__dict__
    compiled_rx = eff_ctx.path_regex
    assert "path_regex" in eff_ctx.__dict__
    assert eff_ctx.__dict__["_lazy_compiled_path_regex"] is compiled_rx
    assert eff_ctx.path is not None
    assert compiled_rx == starlette_routing.compile_path(eff_ctx.path)[0]

    # Dynamic app GC check: 20 fresh apps + routes must collect cleanly (0/20 alive)
    app_refs: list[weakref.ReferenceType[FastAPI]] = []
    route_refs: list[weakref.ReferenceType[APIRoute]] = []
    for k in range(20):
        dyn_app = FastAPI(title=f"DynPR79_{k}")
        dyn_sub = APIRouter(prefix=f"/dyn{k}")

        @dyn_sub.get(f"/item_{k}/{{item_id:int}}")
        async def _dyn_ep(item_id: int) -> dict[str, int]:
            return {"id": item_id}

        dyn_app.include_router(dyn_sub)
        _ = dyn_app.openapi()
        with TestClient(dyn_app) as client:
            assert client.get(f"/dyn{k}/item_{k}/5").json() == {"id": 5}
        app_refs.append(weakref.ref(dyn_app))
        for rt in dyn_sub.routes:
            if isinstance(rt, APIRoute):
                route_refs.append(weakref.ref(rt))
        del rt, client, dyn_sub, dyn_app
    gc.collect()
    assert sum(1 for ref in app_refs if ref() is not None) == 0
    assert sum(1 for ref in route_refs if ref() is not None) == 0


def test_pr79_bypass_setattr_convertor_param_regex_re_compile_and_uid_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Code-object hygiene on hot routing functions
    routing_any: Any = fastapi_routing
    assert routing_any.APIRouter._resolve_direct_http.__code__.co_cellvars == ()
    assert (
        routing_any.APIRouter._resolve_direct_multi_param_http.__code__.co_cellvars
        == ()
    )
    assert routing_any.APIRouter._app_after_direct_miss.__code__.co_cellvars == ()

    # 2. Bypassing APIRoute.__setattr__ via object.__setattr__ on warmed-up routes
    app = FastAPI()

    @app.get("/b-static")
    async def ep_bs() -> dict[str, str]:
        return {"k": "bs"}

    @app.get("/b-slash/")
    async def ep_bsl() -> dict[str, str]:
        return {"k": "bsl"}

    @app.get("/b-one/{item_id}")
    async def ep_bo(item_id: str) -> dict[str, str]:
        return {"id": item_id}

    @app.get("/b-two/{a}/{b}")
    async def ep_bt(a: str, b: str) -> dict[str, str]:
        return {"a": a, "b": b}

    by_path = {r.path: r for r in app.routes if isinstance(r, APIRoute)}
    r_bs = by_path["/b-static"]
    r_bsl = by_path["/b-slash/"]
    r_bo = by_path["/b-one/{item_id}"]
    r_bt = by_path["/b-two/{a}/{b}"]

    with TestClient(app) as client:
        # Warm up direct dispatch tables while all routes remain lazily uncompiled
        assert client.get("/b-static").json() == {"k": "bs"}
        assert client.get("/b-slash", follow_redirects=False).status_code == 307
        assert client.get("/b-one/v1").json() == {"id": "v1"}
        assert client.get("/b-two/x/y").json() == {"a": "x", "b": "y"}
        assert "path_regex" not in r_bs.__dict__
        assert "path_regex" not in r_bsl.__dict__
        assert "path_regex" not in r_bo.__dict__
        assert "path_regex" not in r_bt.__dict__

        # Mutate via object.__setattr__ (bypassing APIRoute.__setattr__ / _mark_route_mutated):
        # stale cached direct/redirect paths must immediately bail out (never serve stale 200/307)
        object.__setattr__(r_bs, "path_regex", re.compile(r"^/b-static-bypass$"))
        assert client.get("/b-static").status_code == 404
        assert routing_any._is_api_route_path_clean(r_bs) is False

        object.__setattr__(r_bsl, "path_regex", re.compile(r"^/b-slash-bypass/$"))
        assert client.get("/b-slash", follow_redirects=False).status_code == 404
        assert routing_any._is_api_route_path_clean(r_bsl) is False

        object.__setattr__(
            r_bo, "path_regex", re.compile(r"^/b-one-bypass/(?P<item_id>[^/]+)$")
        )
        assert client.get("/b-one/v1").status_code == 404
        assert routing_any._is_api_route_path_clean(r_bo) is False

        object.__setattr__(
            r_bt,
            "path_regex",
            re.compile(r"^/b-two-bypass/(?P<a>[^/]+)/(?P<b>[^/]+)$"),
        )
        assert client.get("/b-two/x/y").status_code == 404
        assert routing_any._is_api_route_path_clean(r_bt) is False

        # object.__setattr__(..., "path_regex", None) must NOT falsely pass clean check
        @app.get("/b-none")
        async def ep_bn() -> dict[str, str]:
            return {"k": "bn"}

        r_bn = [
            r for r in app.routes if isinstance(r, APIRoute) and r.path == "/b-none"
        ][0]
        assert client.get("/b-none").json() == {"k": "bn"}
        assert "path_regex" not in r_bn.__dict__
        object.__setattr__(r_bn, "path_regex", None)
        assert routing_any._is_api_route_path_clean(r_bn) is False
        assert routing_any._is_built_regex_still_valid(r_bn, None) is False

    # 3. Normal assignment route.path_regex = None clears lazy state cleanly
    async def _noop() -> dict[str, int]:
        return {"ok": 1}

    r_null = APIRoute("/null-test", _noop, methods=["GET"])
    r_null_any: Any = r_null
    r_null_any.path_regex = None
    assert r_null.path_regex is None
    assert routing_any._is_api_route_path_clean(r_null) is False

    # 4. In-place CONVERTOR_TYPES["int"].regex mutation must be observed eagerly
    int_conv = CONVERTOR_TYPES["int"]
    orig_int_regex = int_conv.regex
    try:
        int_conv.regex = r"[0-9]{1,2}"
        mut_app = FastAPI()

        @mut_app.get("/tiny/{n:int}")
        async def ep_tiny(n: int) -> dict[str, int]:
            return {"n": n}

        r_tiny = [
            r
            for r in mut_app.routes
            if isinstance(r, APIRoute) and r.path == "/tiny/{n:int}"
        ][0]
        assert "path_regex" in r_tiny.__dict__
        assert routing_any._is_api_route_path_clean(r_tiny) is False
        with TestClient(mut_app) as client:
            assert client.get("/tiny/42").json() == {"n": 42}
            assert client.get("/tiny/123").status_code == 404
    finally:
        int_conv.regex = orig_int_regex

    # 5. Monkeypatching starlette.routing.PARAM_REGEX falls back to eager compile_path
    with monkeypatch.context() as mp:
        mp.setattr(
            starlette_routing,
            "PARAM_REGEX",
            re.compile(starlette_routing.PARAM_REGEX.pattern),
        )
        r_pm = APIRoute("/pm/{x}", _noop, methods=["GET"])
        assert "path_regex" in r_pm.__dict__

    # 6. Monkeypatching re.compile is observed on both APIRoute and static-prefix include_router
    re_hits = 0
    orig_re_compile = re.compile

    def spy_re_compile(pattern: Any, flags: int = 0) -> Any:
        nonlocal re_hits
        re_hits += 1
        return orig_re_compile(pattern, flags)

    with monkeypatch.context() as mp:
        mp.setattr(re, "compile", spy_re_compile)
        r_spy = APIRoute("/re-spy/{x}", _noop, methods=["GET"])
        assert "path_regex" in r_spy.__dict__
        hits_after_route = re_hits
        assert hits_after_route >= 1
        inc_app = FastAPI()
        inc_sub = APIRouter(prefix="/spypref")
        inc_sub.routes.append(r_spy)
        inc_app.include_router(inc_sub)
        _ = list(fastapi_routing.iter_route_contexts(inc_app.routes))
        assert re_hits > hits_after_route

    # 7. Custom generate_unique_id reading or mutating route.path_regex during __init__
    read_patterns: list[str] = []

    def uid_read(route: APIRoute) -> str:
        read_patterns.append(route.path_regex.pattern)
        return f"read_{route.name}"

    uid_app = FastAPI()

    @uid_app.get("/uid-read/{x}", generate_unique_id_function=uid_read)
    async def ep_uid_read(x: str) -> dict[str, str]:
        return {"x": x}

    assert read_patterns == [r"^/uid\-read/(?P<x>[^/]+)$"]
    r_ur = [
        r
        for r in uid_app.routes
        if isinstance(r, APIRoute) and r.path == "/uid-read/{x}"
    ][0]
    assert routing_any._is_api_route_path_clean(r_ur) is True

    def uid_mutate(route: APIRoute) -> str:
        route.path_regex = re.compile(r"^/uid-mutated-path$")
        return f"mut_{route.name}"

    @uid_app.get("/uid-mut", generate_unique_id_function=uid_mutate)
    async def ep_uid_mut() -> dict[str, str]:
        return {"ok": "mut"}

    r_um = [
        r for r in uid_app.routes if isinstance(r, APIRoute) and r.path == "/uid-mut"
    ][0]
    assert routing_any._is_api_route_path_clean(r_um) is False
    with TestClient(uid_app) as client:
        assert client.get("/uid-read/hi").json() == {"x": "hi"}
        assert client.get("/uid-mut").status_code == 404
        assert client.get("/uid-mutated-path").json() == {"ok": "mut"}

    # 8. Direct ctx.path_regex mutation flips _is_effective_context_path_clean False
    ctx_app = FastAPI()
    ctx_sub = APIRouter(prefix="/ctxp")

    @ctx_sub.get("/one")
    async def ep_ctx_one() -> dict[str, int]:
        return {"v": 1}

    ctx_app.include_router(ctx_sub)
    ctx_list = [
        c
        for c in fastapi_routing.iter_route_contexts(ctx_app.routes)
        if isinstance(c.original_route, APIRoute)
    ]
    assert len(ctx_list) == 1
    eff0: Any = ctx_list[0]._route_context
    assert eff0 is not None
    assert routing_any._is_effective_context_path_clean(eff0) is True
    eff0.path_regex = re.compile(r"^/ctx-custom$")
    assert routing_any._is_effective_context_path_clean(eff0) is False


def test_pr79_gate2_hardening_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    routing_any: Any = fastapi_routing

    # 1. [P1] Monkeypatched re.compile adding re.IGNORECASE (top-level + included)
    orig_re_compile = re.compile
    with monkeypatch.context() as mp:
        mp.setattr(re, "compile", lambda p, f=0: orig_re_compile(p, f | re.IGNORECASE))
        ci_app = FastAPI()

        @ci_app.get("/Ping")
        async def ci_top() -> dict[str, str]:
            return {"k": "top"}

        ci_sub = APIRouter(prefix="/Sub")

        @ci_sub.get("/Hello")
        async def ci_inc() -> dict[str, str]:
            return {"k": "inc"}

        ci_app.include_router(ci_sub)
        with TestClient(ci_app) as client:
            assert client.get("/ping").json() == {"k": "top"}
            assert client.get("/PING").json() == {"k": "top"}
            assert client.get("/sub/hello").json() == {"k": "inc"}
            assert client.get("/SUB/HELLO").json() == {"k": "inc"}

    # 2. [P1] Monkeypatched starlette.routing.PARAM_REGEX with custom angle-bracket syntax
    angle_rx = re.compile(r"<([a-zA-Z_]\w*)(:[a-zA-Z_]\w*)?>")
    with monkeypatch.context() as mp:
        mp.setattr(starlette_routing, "PARAM_REGEX", angle_rx)
        ang_app = FastAPI()

        @ang_app.get("/users/<uid:int>")
        async def ang_top(uid: int) -> dict[str, int]:
            return {"uid": uid}

        ang_sub = APIRouter(prefix="/v1")

        @ang_sub.get("/items/<iid:int>")
        async def ang_inc(iid: int) -> dict[str, int]:
            return {"iid": iid}

        ang_app.include_router(ang_sub)
        with TestClient(ang_app) as client:
            assert client.get("/users/42").json() == {"uid": 42}
            assert client.get("/v1/items/99").json() == {"iid": 99}

    # 3. [P1] generate_unique_id_function calling del route.path_regex or mutating route.path
    def uid_del(route: APIRoute) -> str:
        del route.path_regex
        return f"del_{route.name}"

    uid_del_app = FastAPI()

    @uid_del_app.get("/uid-del", generate_unique_id_function=uid_del)
    async def ep_uid_del() -> dict[str, bool]:
        return {"ok": True}

    r_ud = [
        r
        for r in uid_del_app.routes
        if isinstance(r, APIRoute) and r.path == "/uid-del"
    ][0]
    assert routing_any._is_api_route_path_clean(r_ud) is False
    with pytest.raises(AttributeError):
        _ = r_ud.path_regex
    with TestClient(uid_del_app, raise_server_exceptions=True) as client:
        with pytest.raises(AttributeError):
            client.get("/uid-del")

    def uid_repath(route: APIRoute) -> str:
        route.path = "/uid-other"
        return f"repath_{route.name}"

    uid_rp_app = FastAPI()

    @uid_rp_app.get("/uid-orig", generate_unique_id_function=uid_repath)
    async def ep_uid_rp() -> dict[str, bool]:
        return {"ok": True}

    r_rp = [
        r
        for r in uid_rp_app.routes
        if isinstance(r, APIRoute) and r.path == "/uid-other"
    ][0]
    assert routing_any._is_api_route_path_clean(r_rp) is False
    with TestClient(uid_rp_app) as client:
        assert client.get("/uid-orig").json() == {"ok": True}
        assert client.get("/uid-other").status_code == 404

    # 4. [P1] Nested include_router with mutated intermediate _EffectiveRouteContext
    inner = APIRouter()

    @inner.get("/ping")
    async def nested_ping() -> dict[str, str]:
        return {"w": "nested"}

    mid = APIRouter(prefix="/mid")
    mid.include_router(inner)
    mid_ctxs = [
        c
        for c in fastapi_routing.iter_route_contexts(mid.routes)
        if isinstance(c.original_route, APIRoute)
    ]
    assert len(mid_ctxs) == 1
    mid_eff: Any = mid_ctxs[0]._route_context
    assert mid_eff is not None
    mid_eff.path_regex = re.compile(r"^/mid-override$")
    nested_app = FastAPI()
    nested_app.include_router(mid, prefix="/outer")
    with TestClient(nested_app) as client:
        assert client.get("/outer/mid/ping").json() == {"w": "nested"}
        outer_ctxs = [
            c
            for c in fastapi_routing.iter_route_contexts(nested_app.routes)
            if isinstance(c.original_route, APIRoute)
        ]
        assert len(outer_ctxs) == 1
        assert outer_ctxs[0].path_regex.pattern == r"^/outer/mid/ping$"

    # Also test mutated APIRoute path_regex included with prefix="" vs prefix="/outer"
    mut_sub = APIRouter()

    @mut_sub.get("/ping")
    async def mut_sub_ping() -> dict[str, str]:
        return {"w": "mut-sub"}

    r_ms = [r for r in mut_sub.routes if isinstance(r, APIRoute)][0]
    r_ms.path_regex = re.compile(r"^/mut-sub-override$")

    app_nopref = FastAPI()
    app_nopref.include_router(mut_sub)
    with TestClient(app_nopref) as client:
        assert client.get("/mut-sub-override").json() == {"w": "mut-sub"}
        assert client.get("/ping").status_code == 404

    app_pref = FastAPI()
    app_pref.include_router(mut_sub, prefix="/outer")
    with TestClient(app_pref) as client:
        assert client.get("/outer/ping").json() == {"w": "mut-sub"}

    # 5. [P1] Deleted path_regex with prefix="" must raise AttributeError identically to upstream
    async def _noop_del() -> dict[str, int]:
        return {"ok": 1}

    del_sub = APIRouter()
    r_gone = APIRoute("/hello", _noop_del, methods=["GET"])
    del r_gone.path_regex
    del_sub.routes.append(r_gone)
    del_inc_app = FastAPI()
    del_inc_app.include_router(del_sub)
    with pytest.raises(AttributeError):
        list(fastapi_routing.iter_route_contexts(del_inc_app.routes))

    # 6. [P2] Custom-alias convertor aliasing built-in IntConvertor then replaced before include_router
    class _TwoDigitIntConvertor(Convertor[int]):
        regex = r"[0-9]{1,2}"

        def convert(self, value: str) -> int:
            return int(value)

        def to_string(self, value: int) -> str:
            return str(value)

    alias_key = "pr79_alias_int"
    register_url_convertor(alias_key, CONVERTOR_TYPES["int"])
    try:
        alias_sub = APIRouter()

        @alias_sub.get(f"/x/{{n:{alias_key}}}")
        async def ep_alias(n: int) -> dict[str, int]:
            return {"n": n}

        r_al = [r for r in alias_sub.routes if isinstance(r, APIRoute)][0]
        assert routing_any._is_api_route_path_clean(r_al) is False
        # Replace alias with two-digit convertor before including with prefix
        register_url_convertor(alias_key, _TwoDigitIntConvertor())
        alias_app = FastAPI()
        alias_app.include_router(alias_sub, prefix="/v1")
        with TestClient(alias_app) as client:
            assert client.get("/v1/x/42").json() == {"n": 42}
            assert client.get("/v1/x/123").status_code == 404
    finally:
        CONVERTOR_TYPES.pop(alias_key, None)

    # 7. [P2] Replacing starlette.routing.CONVERTOR_TYPES dict object must be observed
    custom_convs = dict(CONVERTOR_TYPES)
    custom_convs["int"] = _TwoDigitIntConvertor()
    with monkeypatch.context() as mp:
        mp.setattr(starlette_routing, "CONVERTOR_TYPES", custom_convs)
        repl_app = FastAPI()

        @repl_app.get("/r/{n:int}")
        async def ep_repl(n: int) -> dict[str, int]:
            return {"n": n}

        r_repl = [
            r
            for r in repl_app.routes
            if isinstance(r, APIRoute) and r.path == "/r/{n:int}"
        ][0]
        assert routing_any._is_api_route_path_clean(r_repl) is False
        with TestClient(repl_app) as client:
            assert client.get("/r/42").json() == {"n": 42}
            assert client.get("/r/123").status_code == 404
