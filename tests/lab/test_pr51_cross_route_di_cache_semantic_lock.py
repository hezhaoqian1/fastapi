"""Semantic-lock, isolation, invalidation & memory-safety tests for PR #51
(cross-route shared DI subtree analysis reuse).

All tests in this file MUST pass on unmodified HEAD BEFORE production edits
and remain 100% green after PR #51.
"""

import concurrent.futures
import gc
import threading
import typing
import weakref
from collections.abc import AsyncIterator, Iterator
from typing import Annotated, Any

import pytest
from fastapi import (
    APIRouter,
    Body,
    Depends,
    FastAPI,
    Form,
    Header,
    Path,
    Query,
    Security,
)
from fastapi.dependencies import utils as dep_utils
from fastapi.exceptions import (
    DependencyScopeError,
    FastAPIDeprecationWarning,
    FastAPIError,
)
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer, SecurityScopes
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, create_model

# ---------------------------------------------------------------------------
# 1. Path parameter collision & AliasChoices isolation across routes
# ---------------------------------------------------------------------------


def test_pr51_lock_path_param_collision_and_alias_choices_isolation() -> None:
    app = FastAPI()

    def shared_dep(item_id: int = 7, q: str = "def") -> dict[str, Any]:
        return {"item_id": item_id, "q": q}

    def alias_dep(
        val: Annotated[int, Path(validation_alias=AliasChoices("id_a", "id_b"))],
    ) -> int:
        return val

    @app.get("/no-path")
    def r_no_path(d: Annotated[dict[str, Any], Depends(shared_dep)]) -> dict[str, Any]:
        return d

    @app.get("/items/{item_id}")
    def r_with_path(
        d: Annotated[dict[str, Any], Depends(shared_dep)],
    ) -> dict[str, Any]:
        return d

    @app.get("/a/{id_a}")
    def r_alias_a(v: Annotated[int, Depends(alias_dep)]) -> dict[str, int]:
        return {"v": v}

    @app.get("/b/{id_b}")
    def r_alias_b(v: Annotated[int, Depends(alias_dep)]) -> dict[str, int]:
        return {"v": v}

    client = TestClient(app)
    assert client.get("/no-path").json() == {"item_id": 7, "q": "def"}
    assert client.get("/no-path?item_id=99&q=hi").json() == {"item_id": 99, "q": "hi"}
    assert client.get("/items/42").json() == {"item_id": 42, "q": "def"}
    assert client.get("/items/notanint").status_code == 422
    assert client.get("/a/11").json() == {"v": 11}
    assert client.get("/b/22").json() == {"v": 22}

    schema = app.openapi()
    no_path_params = {
        p["name"]: p for p in schema["paths"]["/no-path"]["get"]["parameters"]
    }
    with_path_params = {
        p["name"]: p for p in schema["paths"]["/items/{item_id}"]["get"]["parameters"]
    }
    assert no_path_params["item_id"]["in"] == "query"
    assert no_path_params["item_id"]["required"] is False
    assert with_path_params["item_id"]["in"] == "path"
    assert with_path_params["item_id"]["required"] is True

    a_params = {p["name"] for p in schema["paths"]["/a/{id_a}"]["get"]["parameters"]}
    b_params = {p["name"] for p in schema["paths"]["/b/{id_b}"]["get"]["parameters"]}
    assert a_params == {"id_a"}
    assert b_params == {"id_b"}


# ---------------------------------------------------------------------------
# 2. Per-route Dependant & ModelField isolation (zero cross-route mutable leaks)
# ---------------------------------------------------------------------------


def test_pr51_lock_per_route_dependant_and_field_isolation() -> None:
    app = FastAPI()

    def dep_hdr(
        x_tenant: Annotated[str, Header(description="Tenant slug")] = "acme",
    ) -> str:
        return x_tenant

    def dep_parent(tenant: Annotated[str, Depends(dep_hdr)]) -> dict[str, str]:
        return {"tenant": tenant}

    @app.get("/r1")
    def r1(p: Annotated[dict[str, str], Depends(dep_parent)]) -> dict[str, str]:
        return p

    @app.get("/r2")
    def r2(p: Annotated[dict[str, str], Depends(dep_parent)]) -> dict[str, str]:
        return p

    route1 = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/r1")
    route2 = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/r2")

    d1 = route1.dependant.dependencies[0]
    d2 = route2.dependant.dependencies[0]
    assert d1 is not d2
    assert d1.path == "/r1"
    assert d2.path == "/r2"
    assert d1.dependencies[0] is not d2.dependencies[0]
    assert d1.dependencies[0].path == "/r1"
    assert d2.dependencies[0].path == "/r2"

    # Mutating route1's ModelField or dependency list MUST NOT bleed into route2
    f1 = d1.dependencies[0].header_params[0]
    f2 = d2.dependencies[0].header_params[0]
    assert f1 is not f2
    f1.field_info.description = "MUTATED_R1_ONLY"

    def extra_dep(extra_q: int = 1) -> int:
        return extra_q

    d1.dependencies.append(dep_utils.get_dependant(path="/r1", call=extra_dep))

    schema = app.openapi()
    p1 = {p["name"]: p for p in schema["paths"]["/r1"]["get"]["parameters"]}
    p2 = {p["name"]: p for p in schema["paths"]["/r2"]["get"]["parameters"]}
    assert p1["x-tenant"]["description"] == "MUTATED_R1_ONLY"
    assert p2["x-tenant"]["description"] == "Tenant slug"
    assert "extra_q" in p1
    assert "extra_q" not in p2


# ---------------------------------------------------------------------------
# 3. SecurityScopes, use_cache, DependencyScopeError & circular dependency parity
# ---------------------------------------------------------------------------


def test_pr51_lock_scopes_use_cache_scope_error_and_cycles() -> None:
    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token",
        scopes={"read": "Read", "write": "Write", "admin": "Admin"},
    )
    api_key = APIKeyHeader(name="X-Key")

    calls = 0

    def dep_counter() -> int:
        nonlocal calls
        calls += 1
        return calls

    def dep_principal(
        scopes: SecurityScopes,
        token: Annotated[str, Depends(oauth2)],
    ) -> dict[str, Any]:
        return {"token": token, "scopes": list(scopes.scopes)}

    def dep_key(k: Annotated[str, Security(api_key)]) -> str:
        return k

    app = FastAPI()

    @app.get("/s1")
    def s1(
        p: Annotated[dict[str, Any], Security(dep_principal, scopes=["read"])],
        k: Annotated[str, Depends(dep_key)],
        a: Annotated[int, Depends(dep_counter, use_cache=True)],
        b: Annotated[int, Depends(dep_counter, use_cache=True)],
    ) -> dict[str, Any]:
        return {"p": p, "k": k, "a": a, "b": b}

    @app.get("/s2")
    def s2(
        p: Annotated[dict[str, Any], Security(dep_principal, scopes=["read", "write"])],
        a: Annotated[int, Depends(dep_counter, use_cache=False)],
        b: Annotated[int, Depends(dep_counter, use_cache=False)],
    ) -> dict[str, Any]:
        return {"p": p, "a": a, "b": b}

    client = TestClient(app)
    r1 = client.get("/s1", headers={"Authorization": "Bearer t1", "X-Key": "k1"})
    assert r1.status_code == 200
    body1 = r1.json()
    assert body1["p"] == {"token": "t1", "scopes": ["read"]}
    assert body1["k"] == "k1"
    assert body1["a"] == body1["b"]

    r2 = client.get("/s2", headers={"Authorization": "Bearer t2"})
    assert r2.status_code == 200
    body2 = r2.json()
    assert body2["p"] == {"token": "t2", "scopes": ["read", "write"]}
    assert body2["b"] == body2["a"] + 1

    schema = app.openapi()
    s1_sec = schema["paths"]["/s1"]["get"]["security"]
    s2_sec = schema["paths"]["/s2"]["get"]["security"]
    assert {"OAuth2PasswordBearer": ["read"]} in s1_sec
    assert {"APIKeyHeader": []} in s1_sec
    assert s2_sec == [{"OAuth2PasswordBearer": ["read", "write"]}]

    # DependencyScopeError must raise on EVERY route (not just first!)
    def fn_dep() -> Iterator[int]:
        yield 1

    def req_gen_bad(
        x: Annotated[int, Depends(fn_dep, scope="function")],
    ) -> Iterator[int]:
        yield x

    bad_app = FastAPI()
    for path in ("/bad1", "/bad2"):
        with pytest.raises(DependencyScopeError):

            @bad_app.get(path)
            def _ep(v: Annotated[int, Depends(req_gen_bad)]) -> int:
                return v

    # Circular dependency must raise on EVERY route
    def cyc_a(b: Any = None) -> int:
        return 1

    def cyc_b(a: Annotated[int, Depends(cyc_a)]) -> int:
        return a

    cyc_a.__annotations__["b"] = Annotated[int, Depends(cyc_b)]
    cyc_app = FastAPI()
    for path in ("/c1", "/c2"):
        with pytest.raises(FastAPIError, match="Circular dependency"):

            @cyc_app.get(path)
            def _cep(v: Annotated[int, Depends(cyc_a)]) -> int:
                return v


# ---------------------------------------------------------------------------
# 4. Live mutation & monkeypatch invalidation between routes (ZERO staleness)
# ---------------------------------------------------------------------------


def test_pr51_lock_live_mutation_invalidation_between_routes() -> None:
    app = FastAPI()

    # 4a. Mutate __annotations__, __defaults__, __kwdefaults__, __code__
    def dep_mut(x: int = 1, *, flag: bool = False) -> dict[str, Any]:
        return {"x": x, "flag": flag}

    @app.get("/m1")
    def m1(d: Annotated[dict[str, Any], Depends(dep_mut)]) -> dict[str, Any]:
        return d

    dep_mut.__annotations__["x"] = str
    dep_mut.__defaults__ = ("hello",)
    dep_mut.__kwdefaults__ = {"flag": True}

    @app.get("/m2")
    def m2(d: Annotated[dict[str, Any], Depends(dep_mut)]) -> dict[str, Any]:
        return d

    # 4b. Mutate Security.scopes and Depends.dependency / use_cache IN-PLACE
    def sub_a() -> str:
        return "A"

    def sub_b() -> str:
        return "B"

    oauth2 = OAuth2PasswordBearer(tokenUrl="/t", scopes={"read": "R", "write": "W"})

    def dep_sec_target(
        scopes: SecurityScopes,
        tok: Annotated[str, Depends(oauth2)],
    ) -> list[str]:
        return list(scopes.scopes)

    sec_obj = Security(dep_sec_target, scopes=["read"])
    dep_obj = Depends(sub_a)

    def dep_inplace(
        sc: Any = sec_obj,
        s: Any = dep_obj,
    ) -> dict[str, Any]:
        return {"sc": sc, "s": s}

    @app.get("/ip1")
    def ip1(d: Annotated[dict[str, Any], Depends(dep_inplace)]) -> dict[str, Any]:
        return d

    sec_obj.scopes.append("write")
    dep_inplace.__defaults__ = (sec_obj, Depends(sub_b))

    @app.get("/ip2")
    def ip2(d: Annotated[dict[str, Any], Depends(dep_inplace)]) -> dict[str, Any]:
        return d

    # 4c. Mutate Header FieldInfo description IN-PLACE (default-value style & Annotated)
    hdr_obj = Header(default="t", description="v1")

    def dep_hdr_mut(x_tag: str = hdr_obj) -> str:
        return x_tag

    @app.get("/h1")
    def h1(t: Annotated[str, Depends(dep_hdr_mut)]) -> dict[str, str]:
        return {"t": t}

    hdr_obj.description = "v2"

    @app.get("/h2")
    def h2(t: Annotated[str, Depends(dep_hdr_mut)]) -> dict[str, str]:
        return {"t": t}

    # 4d. Mutate global referenced by string annotation between routes
    ns: dict[str, Any] = {"T": int}
    exec("def dep_str_ann(v: 'T' = 1):\n    return v\n", ns)
    dep_str_ann = ns["dep_str_ann"]

    @app.get("/str1")
    def str1(v: Annotated[Any, Depends(dep_str_ann)]) -> dict[str, Any]:
        return {"v": v}

    ns["T"] = str
    dep_str_ann.__defaults__ = ("abc",)

    @app.get("/str2")
    def str2(v: Annotated[Any, Depends(dep_str_ann)]) -> dict[str, Any]:
        return {"v": v}

    # 4e. Callable class with mutated __call__ and instance __signature__
    class CallableDep:
        def __call__(self, x: int = 1) -> int:
            return x

    c_inst = CallableDep()

    @app.get("/cc1")
    def cc1(v: Annotated[Any, Depends(c_inst)]) -> dict[str, Any]:
        return {"v": v}

    assert TestClient(app).get("/cc1").json() == {"v": 1}

    def _new_call(self: Any, y: str = "new") -> str:
        return y

    callable_dep_cls: Any = CallableDep
    callable_dep_cls.__call__ = _new_call

    @app.get("/cc2")
    def cc2(v: Annotated[Any, Depends(c_inst)]) -> dict[str, Any]:
        return {"v": v}

    client = TestClient(app)
    assert client.get("/m1").json() == {"x": 1, "flag": False}
    assert client.get("/m2").json() == {"x": "hello", "flag": True}
    assert client.get("/ip1", headers={"Authorization": "Bearer t"}).json() == {
        "sc": ["read"],
        "s": "A",
    }
    assert client.get("/ip2", headers={"Authorization": "Bearer t"}).json() == {
        "sc": ["read", "write"],
        "s": "B",
    }
    assert client.get("/str1").json() == {"v": 1}
    assert client.get("/str2").json() == {"v": "abc"}
    assert client.get("/cc2").json() == {"v": "new"}

    schema = app.openapi()
    cc1_params = {p["name"] for p in schema["paths"]["/cc1"]["get"]["parameters"]}
    cc2_params = {p["name"] for p in schema["paths"]["/cc2"]["get"]["parameters"]}
    assert cc1_params == {"x"}
    assert cc2_params == {"y"}
    h1_params = {p["name"]: p for p in schema["paths"]["/h1"]["get"]["parameters"]}
    h2_params = {p["name"]: p for p in schema["paths"]["/h2"]["get"]["parameters"]}
    assert h1_params["x-tag"]["description"] == "v1"
    assert h2_params["x-tag"]["description"] == "v2"


def test_pr51_lock_monkeypatch_analyze_param_respected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    def shared(q: int = 1) -> int:
        return q

    @app.get("/p1")
    def p1(v: Annotated[int, Depends(shared)]) -> int:
        return v

    orig = dep_utils.analyze_param
    seen_params: list[str] = []

    def spy_analyze_param(*args: Any, **kwargs: Any) -> Any:
        seen_params.append(kwargs.get("param_name", ""))
        return orig(*args, **kwargs)

    monkeypatch.setattr(dep_utils, "analyze_param", spy_analyze_param)

    @app.get("/p2")
    def p2(v: Annotated[int, Depends(shared)]) -> int:
        return v

    assert "q" in seen_params


# ---------------------------------------------------------------------------
# 5. Body / Form / dependency_overrides parity across routes
# ---------------------------------------------------------------------------


def test_pr51_lock_body_form_and_dependency_overrides_parity() -> None:
    class Item(BaseModel):
        name: str

    def dep_body(item: Annotated[Item, Body()]) -> Item:
        return item

    def dep_form(username: Annotated[str, Form()]) -> str:
        return username

    def dep_override_target(q: int = 1) -> int:
        return q

    app = FastAPI()

    @app.post("/b1")
    def b1(it: Annotated[Item, Depends(dep_body)]) -> dict[str, str]:
        return {"name": it.name}

    @app.post("/b2")
    def b2(
        it: Annotated[Item, Depends(dep_body)],
        extra: Annotated[Item, Body()],
    ) -> dict[str, str]:
        return {"name": it.name, "extra": extra.name}

    @app.post("/f1")
    def f1(u: Annotated[str, Depends(dep_form)]) -> dict[str, str]:
        return {"u": u}

    @app.post("/f2")
    def f2(u: Annotated[str, Depends(dep_form)]) -> dict[str, str]:
        return {"u": u}

    @app.get("/o1")
    def o1(v: Annotated[int, Depends(dep_override_target)]) -> dict[str, int]:
        return {"v": v}

    @app.get("/o2")
    def o2(v: Annotated[int, Depends(dep_override_target)]) -> dict[str, int]:
        return {"v": v}

    client = TestClient(app)
    assert client.post("/b1", json={"name": "alpha"}).json() == {"name": "alpha"}
    assert client.post(
        "/b2", json={"item": {"name": "alpha"}, "extra": {"name": "beta"}}
    ).json() == {"name": "alpha", "extra": "beta"}
    assert client.post("/f1", data={"username": "u1"}).json() == {"u": "u1"}
    assert client.post("/f2", data={"username": "u2"}).json() == {"u": "u2"}

    app.dependency_overrides[dep_override_target] = lambda: 999
    assert client.get("/o1").json() == {"v": 999}
    assert client.get("/o2").json() == {"v": 999}


# ---------------------------------------------------------------------------
# 6. Memory safety (0/50 dynamic apps/closures leaked) + 16-thread concurrency
# ---------------------------------------------------------------------------


def test_pr51_lock_zero_dynamic_memory_leak_and_concurrent_registration() -> None:
    def _build_dynamic_apps() -> tuple[
        list[weakref.ref[Any]], list[weakref.ref[Any]], list[weakref.ref[Any]]
    ]:
        app_refs: list[weakref.ref[Any]] = []
        dep_refs: list[weakref.ref[Any]] = []
        model_refs: list[weakref.ref[Any]] = []

        for i in range(50):
            dyn_app = FastAPI()
            dyn_model = create_model(f"DynPR51Model_{i}", x=(int, i))

            async def dyn_leaf(
                x_h: str = Header(default="v", description=f"h{i}"),
            ) -> str:
                return x_h

            async def dyn_mid(
                h: str = Depends(dyn_leaf),
            ) -> AsyncIterator[str]:
                yield h

            for j in range(3):

                async def ep(
                    m: str = Depends(dyn_mid),
                    body: Any = None,
                ) -> dict[str, Any]:
                    return {"m": m}

                ep.__annotations__["body"] = dyn_model
                ep.__name__ = f"ep_{i}_{j}"
                dyn_app.post(f"/dyn-{j}")(ep)

            _ = dyn_app.openapi()
            app_refs.append(weakref.ref(dyn_app))
            dep_refs.append(weakref.ref(dyn_leaf))
            dep_refs.append(weakref.ref(dyn_mid))
            model_refs.append(weakref.ref(dyn_model))

        return app_refs, dep_refs, model_refs

    app_refs, dep_refs, model_refs = _build_dynamic_apps()
    gc.collect()
    gc.collect()
    assert sum(1 for r in app_refs if r() is not None) == 0
    assert sum(1 for r in dep_refs if r() is not None) == 0
    for cleanup in getattr(typing, "_cleanups", ()):
        cleanup()
    gc.collect()
    gc.collect()
    assert sum(1 for r in model_refs if r() is not None) == 0

    # 16-thread concurrent registration sharing the same 4-layer DI DAG
    oauth2 = OAuth2PasswordBearer(tokenUrl="/tok", scopes={"r": "R"})

    async def shared_tenant(
        x_t: Annotated[str, Header(description="Tenant")] = "t",
    ) -> str:
        return x_t

    async def shared_auth(
        sc: SecurityScopes,
        tok: Annotated[str, Depends(oauth2)],
    ) -> dict[str, Any]:
        return {"tok": tok, "sc": list(sc.scopes)}

    async def shared_db(
        t: Annotated[str, Depends(shared_tenant)],
        a: Annotated[dict[str, Any], Security(shared_auth, scopes=["r"])],
    ) -> AsyncIterator[dict[str, Any]]:
        yield {"t": t, "a": a}

    barrier = threading.Barrier(16)

    def register_worker(idx: int) -> dict[str, Any]:
        local_app = FastAPI()
        router = APIRouter(prefix=f"/w{idx}")
        barrier.wait()
        for k in range(10):

            async def _h(
                db: Annotated[dict[str, Any], Depends(shared_db)],
                q: int = k,
            ) -> dict[str, Any]:
                return {"q": q, "t": db["t"]}

            _h.__name__ = f"h_{idx}_{k}"
            router.add_api_route(f"/r{k}", _h, methods=["GET"])
        local_app.include_router(router)
        return local_app.openapi()

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        schemas = [
            f.result() for f in [pool.submit(register_worker, i) for i in range(16)]
        ]
    assert len(schemas) == 16
    assert all(len(s["paths"]) == 10 for s in schemas)
    assert all(
        "OAuth2PasswordBearer" in s["components"]["securitySchemes"] for s in schemas
    )


# ---------------------------------------------------------------------------
# 7. Module-level cached subtree plan: pattern metadata, descendant mutation,
#    diamond SecurityScopes, and BaseModel Query model_rebuild(force=True)
# ---------------------------------------------------------------------------

_MOD_PATTERN_HEADER = Header(description="Tenant pattern", pattern=r"^[a-z]+$")
_MOD_OAUTH2 = OAuth2PasswordBearer(
    tokenUrl="/mod-tok", scopes={"read": "Read", "write": "Write"}
)


def _mod_leaf_pattern(
    x_pat: str = _MOD_PATTERN_HEADER,
) -> str:
    return x_pat


def _mod_mid_pattern(
    pat: Annotated[str, Depends(_mod_leaf_pattern)],
) -> str:
    return pat


def _mod_outer_pattern(
    mid: Annotated[str, Depends(_mod_mid_pattern)],
) -> str:
    return mid


def _mod_sec_leaf(
    scopes: SecurityScopes,
    token: Annotated[str, Depends(_MOD_OAUTH2)],
) -> dict[str, Any]:
    return {"token": token, "scopes": list(scopes.scopes)}


def _mod_branch_read(
    s: Annotated[dict[str, Any], Security(_mod_sec_leaf, scopes=["read"])],
) -> dict[str, Any]:
    return s


def _mod_branch_write(
    s: Annotated[dict[str, Any], Security(_mod_sec_leaf, scopes=["write"])],
) -> dict[str, Any]:
    return s


def _mod_diamond_sec(
    a: Annotated[dict[str, Any], Depends(_mod_branch_read)],
    b: Annotated[dict[str, Any], Depends(_mod_branch_write)],
) -> dict[str, Any]:
    return {"a": a, "b": b}


class _ModQueryFilter(BaseModel):
    q: str = "init"


def _mod_dep_query_model(
    flt: Annotated[_ModQueryFilter, Query()],
) -> dict[str, Any]:
    return flt.model_dump()


def test_pr51_lock_subtree_pattern_metadata_isolation_and_descendant_invalidation() -> (
    None
):
    orig_pattern = _MOD_PATTERN_HEADER.metadata[0].pattern
    try:
        app1 = FastAPI()

        @app1.get("/p1")
        def p1(v: Annotated[str, Depends(_mod_outer_pattern)]) -> dict[str, str]:
            return {"v": v}

        @app1.get("/p2")
        def p2(v: Annotated[str, Depends(_mod_outer_pattern)]) -> dict[str, str]:
            return {"v": v}

        @app1.get("/p2b")
        def p2b(v: Annotated[str, Depends(_mod_outer_pattern)]) -> dict[str, str]:
            return {"v": v}

        r1 = next(r for r in app1.routes if isinstance(r, APIRoute) and r.path == "/p1")
        r2 = next(r for r in app1.routes if isinstance(r, APIRoute) and r.path == "/p2")
        r2b = next(
            r for r in app1.routes if isinstance(r, APIRoute) and r.path == "/p2b"
        )
        leaf1 = r1.dependant.dependencies[0].dependencies[0].dependencies[0]
        leaf2 = r2.dependant.dependencies[0].dependencies[0].dependencies[0]
        leaf2b = r2b.dependant.dependencies[0].dependencies[0].dependencies[0]

        # Cache-hit route metadata mutation MUST NOT leak into other routes or cached prototype
        assert leaf1.header_params[0].field_info.metadata
        assert leaf2.header_params[0].field_info.metadata
        assert leaf2b.header_params[0].field_info.metadata
        assert (
            leaf2.header_params[0].field_info.metadata[0]
            is not leaf2b.header_params[0].field_info.metadata[0]
        )
        assert (
            leaf2.header_params[0].field_info.metadata[0]
            is not _MOD_PATTERN_HEADER.metadata[0]
        )
        leaf2.header_params[0].field_info.metadata[0].pattern = r"^[0-9]+$"
        assert leaf2b.header_params[0].field_info.metadata[0].pattern == r"^[a-z]+$"
        assert _MOD_PATTERN_HEADER.metadata[0].pattern == r"^[a-z]+$"

        # In-place mutation of the leaf dependency's _PydanticGeneralMetadata MUST
        # invalidate the outer 3-level cached subtree plan on the next route.
        _MOD_PATTERN_HEADER.metadata[0].pattern = r"^[0-9]+$"

        @app1.get("/p3")
        def p3(v: Annotated[str, Depends(_mod_outer_pattern)]) -> dict[str, str]:
            return {"v": v}

        client = TestClient(app1)
        assert client.get("/p2b", headers={"x-pat": "abc"}).status_code == 200
        assert client.get("/p2b", headers={"x-pat": "123"}).status_code == 422
        assert client.get("/p3", headers={"x-pat": "123"}).status_code == 200
        assert client.get("/p3", headers={"x-pat": "abc"}).status_code == 422
    finally:
        _MOD_PATTERN_HEADER.metadata[0].pattern = orig_pattern


def test_pr51_lock_cached_subtree_diamond_security_scopes() -> None:
    app = FastAPI()

    @app.get("/d1")
    def d1(d: Annotated[dict[str, Any], Depends(_mod_diamond_sec)]) -> dict[str, Any]:
        return d

    @app.get("/d2")
    def d2(d: Annotated[dict[str, Any], Depends(_mod_diamond_sec)]) -> dict[str, Any]:
        return d

    client = TestClient(app)
    for path in ("/d1", "/d2"):
        resp = client.get(path, headers={"Authorization": "Bearer tok123"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["a"]["scopes"] == ["read"]
        assert body["b"]["scopes"] == ["write"]
        assert body["a"]["token"] == "tok123"


def test_pr51_lock_query_basemodel_model_rebuild_invalidation() -> None:
    app = FastAPI()

    @app.get("/qm1")
    def qm1(
        d: Annotated[dict[str, Any], Depends(_mod_dep_query_model)],
    ) -> dict[str, Any]:
        return d

    @app.get("/qm2")
    def qm2(
        d: Annotated[dict[str, Any], Depends(_mod_dep_query_model)],
    ) -> dict[str, Any]:
        return d

    orig_fields = dict(_ModQueryFilter.model_fields)
    orig_ann = dict(_ModQueryFilter.__annotations__)
    try:
        from pydantic.fields import FieldInfo as PydanticFieldInfo

        _ModQueryFilter.model_fields["extra"] = PydanticFieldInfo(
            annotation=int, default=42
        )
        _ModQueryFilter.__annotations__["extra"] = int
        _ModQueryFilter.model_rebuild(force=True)

        @app.get("/qm3")
        def qm3(
            d: Annotated[dict[str, Any], Depends(_mod_dep_query_model)],
        ) -> dict[str, Any]:
            return d

        client = TestClient(app)
        assert client.get("/qm2?q=hi").json() == {"q": "hi"}
        assert client.get("/qm3?q=hi&extra=7").json() == {"q": "hi", "extra": 7}
    finally:
        _ModQueryFilter.model_fields.clear()
        _ModQueryFilter.model_fields.update(orig_fields)
        _ModQueryFilter.__annotations__.clear()
        _ModQueryFilter.__annotations__.update(orig_ann)
        _ModQueryFilter.model_rebuild(force=True)


# ---------------------------------------------------------------------------
# 8. Multi-app same-process isolation & adversarial FieldInfo / ABA locks
# ---------------------------------------------------------------------------


def _mod_shared_tenant_or_path(
    tenant_id: str = "default-tenant",
    x_pat: str = _MOD_PATTERN_HEADER,
) -> dict[str, str]:
    return {"tenant_id": tenant_id, "x_pat": x_pat}


def _mod_shared_service_layer(
    ctx: Annotated[dict[str, str], Depends(_mod_shared_tenant_or_path)],
    sec: Annotated[dict[str, Any], Depends(_mod_sec_leaf)],
) -> dict[str, Any]:
    return {"ctx": ctx, "sec": sec}


def _mod_shared_outer_dag(
    svc: Annotated[dict[str, Any], Depends(_mod_shared_service_layer)],
) -> dict[str, Any]:
    return svc


def test_pr51_lock_multi_app_same_process_isolation() -> None:
    """Multiple FastAPI apps alive simultaneously in the same process sharing the
    exact same 3-level module-level DI DAG MUST remain 100% isolated across:
    - colliding path vs query parameters
    - distinct Security scopes & router parameterless dependencies
    - distinct app.dependency_overrides
    - post-registration mutation of app_a's Dependant / FieldInfo / metadata
    """
    app_a = FastAPI(title="App A")
    app_b = FastAPI(title="App B")
    app_c = FastAPI(title="App C")

    # App A: path parameter `{tenant_id}` collides with leaf dep's `tenant_id`
    # AND attaches `Security(..., scopes=["read"])` plus its own override.
    @app_a.get(
        "/tenants/{tenant_id}",
        dependencies=[Security(_mod_sec_leaf, scopes=["read"])],
    )
    def ep_a(
        data: Annotated[
            dict[str, Any], Security(_mod_shared_outer_dag, scopes=["read"])
        ],
    ) -> dict[str, Any]:
        return {"app": "a", "data": data}

    # App B: NO path parameter (so `tenant_id` stays a query param), router-level
    # parameterless dependency with `scopes=["write"]`, and a different override.
    router_b = APIRouter(
        prefix="/b",
        dependencies=[Security(_mod_sec_leaf, scopes=["write"])],
    )

    @router_b.get("/items")
    def ep_b(
        data: Annotated[
            dict[str, Any], Security(_mod_shared_outer_dag, scopes=["write"])
        ],
    ) -> dict[str, Any]:
        return {"app": "b", "data": data}

    app_b.include_router(router_b)

    # App C: shares the exact same cached 3-level DAG with NO overrides and NO scopes.
    @app_c.get("/clean")
    def ep_c(
        data: Annotated[dict[str, Any], Depends(_mod_shared_outer_dag)],
    ) -> dict[str, Any]:
        return {"app": "c", "data": data}

    # Verify structural / OpenAPI isolation across all 3 apps
    schema_a = app_a.openapi()
    schema_b = app_b.openapi()
    schema_c = app_c.openapi()

    params_a = {
        (p["name"], p["in"])
        for p in schema_a["paths"]["/tenants/{tenant_id}"]["get"]["parameters"]
    }
    params_b = {
        (p["name"], p["in"]) for p in schema_b["paths"]["/b/items"]["get"]["parameters"]
    }
    params_c = {
        (p["name"], p["in"]) for p in schema_c["paths"]["/clean"]["get"]["parameters"]
    }
    assert ("tenant_id", "path") in params_a
    assert ("tenant_id", "query") in params_b
    assert ("tenant_id", "query") in params_c
    assert ("x-pat", "header") in params_a
    assert ("x-pat", "header") in params_b
    assert ("x-pat", "header") in params_c

    # Distinct per-app dependency_overrides MUST NOT bleed across apps
    app_a.dependency_overrides[_mod_shared_tenant_or_path] = lambda: {
        "tenant_id": "override-a",
        "x_pat": "aaa",
    }
    app_b.dependency_overrides[_mod_shared_tenant_or_path] = lambda: {
        "tenant_id": "override-b",
        "x_pat": "bbb",
    }

    # Mutate App A's Dependant & FieldInfo & metadata in place after registration
    route_a = next(
        r
        for r in app_a.routes
        if isinstance(r, APIRoute) and r.path == "/tenants/{tenant_id}"
    )
    route_b = next(
        r for r in router_b.routes if isinstance(r, APIRoute) and r.path == "/b/items"
    )
    route_c = next(
        r for r in app_c.routes if isinstance(r, APIRoute) and r.path == "/clean"
    )

    leaf_a = route_a.dependant.dependencies[-1].dependencies[0].dependencies[0]
    leaf_b = route_b.dependant.dependencies[-1].dependencies[0].dependencies[0]
    leaf_c = route_c.dependant.dependencies[0].dependencies[0].dependencies[0]

    assert leaf_a is not leaf_b and leaf_b is not leaf_c and leaf_a is not leaf_c
    assert leaf_a.header_params[0] is not leaf_b.header_params[0]
    assert leaf_b.header_params[0] is not leaf_c.header_params[0]

    leaf_a.header_params[0].field_info.description = "APP_A_ONLY_MUTATED"
    leaf_a.header_params[0].field_info.metadata = []
    route_a.dependant.dependencies.append(route_a.dependant.dependencies[0])

    # Also mutate App C's cache-hit Dependant / FieldInfo / _PydanticGeneralMetadata
    # and register a 4th App D afterward to prove cached prototypes stay pristine.
    assert (
        leaf_c.header_params[0].field_info.metadata[0]
        is not _MOD_PATTERN_HEADER.metadata[0]
    )
    leaf_c.header_params[0].field_info.description = "APP_C_ONLY_MUTATED"
    leaf_c.header_params[0].field_info.metadata[0].pattern = r"^[0-9]+$"

    app_d = FastAPI(title="App D")

    @app_d.get("/after")
    def ep_d(
        data: Annotated[dict[str, Any], Depends(_mod_shared_outer_dag)],
    ) -> dict[str, Any]:
        return {"app": "d", "data": data}

    route_d = next(
        r for r in app_d.routes if isinstance(r, APIRoute) and r.path == "/after"
    )
    leaf_d = route_d.dependant.dependencies[0].dependencies[0].dependencies[0]

    assert leaf_b.header_params[0].field_info.description == "Tenant pattern"
    assert leaf_d.header_params[0].field_info.description == "Tenant pattern"
    assert leaf_b.header_params[0].field_info.metadata[0].pattern == r"^[a-z]+$"
    assert leaf_d.header_params[0].field_info.metadata[0].pattern == r"^[a-z]+$"
    assert _MOD_PATTERN_HEADER.metadata[0].pattern == r"^[a-z]+$"

    # Live runtime checks across all 4 apps simultaneously
    client_a = TestClient(app_a)
    client_b = TestClient(app_b)
    client_c = TestClient(app_c)
    client_d = TestClient(app_d)

    ra = client_a.get(
        "/tenants/acme",
        headers={"Authorization": "Bearer tok-a", "x-pat": "abc"},
    )
    assert ra.status_code == 200
    assert ra.json()["data"]["ctx"] == {"tenant_id": "override-a", "x_pat": "aaa"}
    assert ra.json()["data"]["sec"] == {"token": "tok-a", "scopes": ["read"]}

    rb = client_b.get(
        "/b/items?tenant_id=beta",
        headers={"Authorization": "Bearer tok-b", "x-pat": "abc"},
    )
    assert rb.status_code == 200
    assert rb.json()["data"]["ctx"] == {"tenant_id": "override-b", "x_pat": "bbb"}
    assert rb.json()["data"]["sec"] == {"token": "tok-b", "scopes": ["write"]}

    rc = client_c.get(
        "/clean?tenant_id=gamma",
        headers={"Authorization": "Bearer tok-c", "x-pat": "xyz"},
    )
    assert rc.status_code == 200
    assert rc.json()["data"]["ctx"] == {"tenant_id": "gamma", "x_pat": "xyz"}
    assert rc.json()["data"]["sec"] == {"token": "tok-c", "scopes": []}

    rd = client_d.get(
        "/after?tenant_id=delta",
        headers={"Authorization": "Bearer tok-d", "x-pat": "xyz"},
    )
    assert rd.status_code == 200
    assert rd.json()["data"]["ctx"] == {"tenant_id": "delta", "x_pat": "xyz"}
    assert rd.json()["data"]["sec"] == {"token": "tok-d", "scopes": []}
    # App D MUST still enforce the original ^[a-z]+$ pattern despite App A & C mutations
    assert (
        client_d.get(
            "/after",
            headers={"Authorization": "Bearer tok-d", "x-pat": "999"},
        ).status_code
        == 422
    )


def test_pr51_lock_field_info_adversarial_mutations() -> None:
    import warnings

    # 1a. Param.example live mutation invalidation
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FastAPIDeprecationWarning)
        q_ex = Query(default="a", example="v1")
        q_ex_dict = Query(default="a", example={"k": "v1"})

    def dep_ex(x: str = q_ex) -> str:
        return x

    def dep_ex_dict(x: str = q_ex_dict) -> str:
        return x

    app = FastAPI()

    @app.get("/e1")
    def e1(v: Annotated[str, Depends(dep_ex)]) -> dict[str, str]:
        return {"v": v}

    q_ex.example = "v2"

    @app.get("/e2")
    def e2(v: Annotated[str, Depends(dep_ex)]) -> dict[str, str]:
        return {"v": v}

    schema_e = app.openapi()
    assert schema_e["paths"]["/e1"]["get"]["parameters"][0]["example"] == "v1"
    assert schema_e["paths"]["/e2"]["get"]["parameters"][0]["example"] == "v2"

    # 1b. Mutable Param.example dict MUST NOT be shared across routes via cache
    @app.get("/ed1")
    def ed1(v: Annotated[str, Depends(dep_ex_dict)]) -> dict[str, str]:
        return {"v": v}

    @app.get("/ed2")
    def ed2(v: Annotated[str, Depends(dep_ex_dict)]) -> dict[str, str]:
        return {"v": v}

    q_ex_dict.example["k"] = "v2"

    @app.get("/ed3")
    def ed3(v: Annotated[str, Depends(dep_ex_dict)]) -> dict[str, str]:
        return {"v": v}

    schema_ed = app.openapi()
    assert schema_ed["paths"]["/ed3"]["get"]["parameters"][0]["example"] == {"k": "v2"}
    assert id(dep_ex_dict) not in dep_utils._FUNC_DEP_ANALYSIS_CACHE._cache

    # 2. Standalone _PydanticGeneralMetadata in Annotated[...] MUST NOT serve stale pattern
    pat_meta = Header(pattern=r"^[a-z]+$").metadata[0]

    def dep_pgm(x: Annotated[str, pat_meta] = "abc") -> str:
        return x

    @app.get("/g1")
    def g1(v: Annotated[str, Depends(dep_pgm)]) -> dict[str, str]:
        return {"v": v}

    assert id(dep_pgm) not in dep_utils._FUNC_DEP_ANALYSIS_CACHE._cache
    pat_meta.pattern = r"^[0-9]+$"

    @app.get("/g2")
    def g2(v: Annotated[str, Depends(dep_pgm)]) -> dict[str, str]:
        return {"v": v}

    # 3. Mutable FieldInfo.default assigned post-init MUST NOT enter cache or leak across routes
    q_ml = Query()
    q_ml.default = ["a"]

    def dep_ml(tags: list[str] = q_ml) -> list[str]:
        return tags

    @app.get("/ml1")
    def ml1(v: Annotated[list[str], Depends(dep_ml)]) -> dict[str, list[str]]:
        return {"v": v}

    assert id(dep_ml) not in dep_utils._FUNC_DEP_ANALYSIS_CACHE._cache
    q_ml.default.append("b")

    @app.get("/ml2")
    def ml2(v: Annotated[list[str], Depends(dep_ml)]) -> dict[str, list[str]]:
        return {"v": v}

    # 4. FieldInfo.validate_default slot mutation MUST invalidate cache
    q_vd = Query(default="not_an_int")

    def dep_vd(x: int = q_vd) -> int:
        return x

    @app.get("/v1")
    def v1(v: Annotated[int, Depends(dep_vd)]) -> dict[str, int]:
        return {"v": v}

    q_vd.validate_default = True

    @app.get("/v2")
    def v2(v: Annotated[int, Depends(dep_vd)]) -> dict[str, int]:
        return {"v": v}

    client = TestClient(app)
    assert client.get("/g1?x=abc").status_code == 200
    assert client.get("/g2?x=123").status_code == 200
    assert client.get("/g2?x=abc").status_code == 422

    r_v1 = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/v1")
    r_v2 = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/v2")
    assert (
        r_v1.dependant.dependencies[0].query_params[0].field_info.validate_default
        is None
    )
    assert (
        r_v2.dependant.dependencies[0].query_params[0].field_info.validate_default
        is True
    )
    assert client.get("/v2").status_code == 422

    # 5. Snapshot ABA default / kwdefault / code guard unit verification
    def aba_fn(a: int = 1, *, b: str = "x") -> tuple[int, str]:
        return a, b

    snap = dep_utils._prepare_sig_snapshot(aba_fn)
    assert snap is not None
    sig_orig = dep_utils.get_typed_signature(aba_fn)
    assert dep_utils._signature_params_match_snapshot(
        sig_orig.parameters.values(), snap[0], snap[1], snap[2]
    )
    # Simulate an ABA signature captured when __defaults__ was (2,) or __kwdefaults__ was {"b": "y"}
    aba_fn.__defaults__ = (2,)
    sig_mut_pos = dep_utils.inspect.signature(aba_fn)
    assert not dep_utils._signature_params_match_snapshot(
        sig_mut_pos.parameters.values(), snap[0], snap[1], snap[2]
    )
    aba_fn.__defaults__ = (1,)
    assert aba_fn.__kwdefaults__ is not None
    aba_fn.__kwdefaults__["b"] = "y"
    sig_mut_kw = dep_utils.inspect.signature(aba_fn)
    assert not dep_utils._signature_params_match_snapshot(
        sig_mut_kw.parameters.values(), snap[0], snap[1], snap[2]
    )

    # 6. *args + keyword-only param ordering & decimal.Context immutability narrowing
    import datetime
    import decimal

    def varargs_kwonly(a: int, *args: Any, b: str = "k", **kwargs: Any) -> Any:
        return a, args, b, kwargs

    snap_vk = dep_utils._prepare_sig_snapshot(varargs_kwonly)
    assert snap_vk is not None
    sig_vk = dep_utils.inspect.signature(varargs_kwonly)
    assert dep_utils._signature_params_match_snapshot(
        sig_vk.parameters.values(), snap_vk[0], snap_vk[1], snap_vk[2]
    )

    assert dep_utils._is_immutable_field_value(decimal.Decimal("1.25"))
    assert dep_utils._is_immutable_field_value(datetime.date(2026, 1, 1))
    assert not dep_utils._is_immutable_field_value(decimal.Context())
