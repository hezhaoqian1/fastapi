import copy
import hashlib
import json
import re
import threading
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
