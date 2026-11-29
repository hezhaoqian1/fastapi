import asyncio
from contextlib import AsyncExitStack
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Path, Query
from fastapi.dependencies import utils as dep_utils
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field, TypeAdapter
from starlette.requests import Request


def _get_route_dependant(app: FastAPI, path: str) -> Dependant:
    for route in app.routes:
        if isinstance(route, APIRoute) and route.path == path:
            return route.dependant
    raise AssertionError(f"Route {path!r} not found")


def test_pr18c_zero_dep_and_di_routes_compile_all_three_fast_extractors() -> None:
    app = FastAPI()

    class FilterModel(BaseModel):
        page: int = 1
        limit: int = 20
        tag: str | None = None

    async def auth_header(
        x_token: Annotated[str, Header()],
        x_opt: Annotated[str | None, Header()] = None,
    ) -> tuple[str, str | None]:
        return x_token, x_opt

    @app.get("/items/{item_id}")
    async def get_item(
        item_id: Annotated[int, Path()],
        auth: Annotated[tuple[str, str | None], Depends(auth_header)],
        filters: Annotated[FilterModel, Query()],
    ) -> dict[str, Any]:
        return {
            "item_id": item_id,
            "token": auth[0],
            "opt": auth[1],
            "filters": filters.model_dump(),
        }

    @app.post("/zero-dep/{slug}")
    async def zero_dep(
        slug: Annotated[str, Path()],
        x_req_id: Annotated[str, Header()],
        skip: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=100)] = 10,
    ) -> dict[str, Any]:
        return {"slug": slug, "req_id": x_req_id, "skip": skip, "limit": limit}

    client = TestClient(app)

    r1 = client.get("/items/42", headers={"x-token": "secret"})
    assert r1.status_code == 200
    assert r1.json() == {
        "item_id": 42,
        "token": "secret",
        "opt": None,
        "filters": {"page": 1, "limit": 20, "tag": None},
    }

    # Verify compiled plan populated all three fast extractors
    dep_items = _get_route_dependant(app, "/items/{item_id}")
    assert dep_items._runtime_cache is not None
    plan_items = dep_items._runtime_cache.solve_plan
    assert isinstance(plan_items, dep_utils._CompiledSolvePlan)
    assert plan_items.steps[0].fast_headers is not None
    assert len(plan_items.steps[0].fast_headers) == 2
    assert plan_items.root.fast_path is not None
    assert isinstance(
        plan_items.root.fast_empty_query, dep_utils._FastEmptyQueryModelSpec
    )

    # Non-empty query string seamlessly falls back to request_params_to_args
    r2 = client.get(
        "/items/42?page=3&tag=vip",
        headers={"x-token": "secret", "x-opt": "hello"},
    )
    assert r2.status_code == 200
    assert r2.json() == {
        "item_id": 42,
        "token": "secret",
        "opt": "hello",
        "filters": {"page": 3, "limit": 20, "tag": "vip"},
    }

    # 0-dependency POST route (where request._headers is pre-populated Headers)
    r3 = client.post("/zero-dep/abc", headers={"x-req-id": "r-1"})
    assert r3.status_code == 200
    assert r3.json() == {"slug": "abc", "req_id": "r-1", "skip": 0, "limit": 10}

    dep_zero = _get_route_dependant(app, "/zero-dep/{slug}")
    assert dep_zero._runtime_cache is not None
    plan_zero = dep_zero._runtime_cache.solve_plan
    assert isinstance(plan_zero, dep_utils._CompiledSolvePlan)
    assert plan_zero.steps == ()
    assert plan_zero.root.fast_path is not None
    assert plan_zero.root.fast_path[0].is_plain_str is True
    assert plan_zero.root.fast_headers is not None
    assert isinstance(plan_zero.root.fast_empty_query, tuple)

    # Missing required header & invalid path int fall back to exact 422
    r_bad_hdr = client.get("/items/42")
    assert r_bad_hdr.status_code == 422
    assert r_bad_hdr.json()["detail"][0]["loc"] == ["header", "x-token"]

    r_bad_path = client.get("/items/not-an-int", headers={"x-token": "secret"})
    assert r_bad_path.status_code == 422
    assert r_bad_path.json()["detail"][0]["loc"] == ["path", "item_id"]


def test_pr18c_path_convertor_non_str_trap_and_constrained_str_fallback() -> None:
    app = FastAPI()

    @app.get("/int-as-str/{item_id:int}")
    async def int_as_str(item_id: str) -> dict[str, str]:
        return {"item_id": item_id}

    @app.get("/uuid-path/{uid:uuid}")
    async def uuid_path(uid: UUID) -> dict[str, str]:
        return {"uid": str(uid)}

    @app.get("/constrained/{code}")
    async def constrained(code: Annotated[str, Path(min_length=3)]) -> dict[str, str]:
        return {"code": code}

    client = TestClient(app)

    # Starlette {item_id:int} supplies int -> plain-str fast path MUST reject non-str and return 422
    r_trap = client.get("/int-as-str/123")
    assert r_trap.status_code == 422
    assert r_trap.json()["detail"][0]["loc"] == ["path", "item_id"]

    # UUID path param works via TypeAdapter fast path
    uid_str = "12345678-1234-5678-1234-567812345678"
    r_uid = client.get(f"/uuid-path/{uid_str}")
    assert r_uid.status_code == 200
    assert r_uid.json() == {"uid": uid_str}

    # Constrained str is NOT marked is_plain_str -> validates min_length=3
    assert client.get("/constrained/abcd").status_code == 200
    assert client.get("/constrained/ab").status_code == 422
    dep_c = _get_route_dependant(app, "/constrained/{code}")
    assert dep_c._runtime_cache is not None
    plan_c = dep_c._runtime_cache.solve_plan
    assert isinstance(plan_c, dep_utils._CompiledSolvePlan)
    assert plan_c.root.fast_path is not None
    assert plan_c.root.fast_path[0].is_plain_str is False


def test_pr18c_non_headers_cached_headers_never_leaks_scope_headers() -> None:
    async def endpoint(x_secret: Annotated[str | None, Header()] = None) -> str | None:
        return x_secret

    root_dep = dep_utils.get_dependant(path="/hdr-mask", call=endpoint)

    async def _run(custom_headers: Any) -> Any:
        async with AsyncExitStack() as inner_stack, AsyncExitStack() as fn_stack:
            req = Request(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/hdr-mask",
                    "headers": [(b"x-secret", b"from-scope")],
                    "query_string": b"",
                    "fastapi_inner_astack": inner_stack,
                    "fastapi_function_astack": fn_stack,
                }
            )
            # First warm the compiled plan on a normal request
            if custom_headers is not dep_utils._MISSING:
                req._headers = custom_headers
            return await dep_utils.solve_dependencies(
                request=req,
                dependant=root_dep,
                async_exit_stack=inner_stack,
                embed_body_fields=False,
            )

    warm = asyncio.run(_run(dep_utils._MISSING))
    assert warm.values == {"x_secret": "from-scope"}
    assert root_dep._runtime_cache is not None
    assert isinstance(root_dep._runtime_cache.solve_plan, dep_utils._CompiledSolvePlan)

    # Empty dict set on request._headers must NOT leak scope["headers"]!
    masked = asyncio.run(_run({}))
    assert masked.errors == []
    assert masked.values == {"x_secret": None}


def test_pr18c_empty_query_model_optional_and_required_field_fallback() -> None:
    app = FastAPI()

    class OptionalModel(BaseModel):
        a: int = 1

    class RequiredModel(BaseModel):
        req_field: int = Field(...)

    @app.get("/opt-model")
    async def ep_opt(
        q: Annotated[OptionalModel | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"q": q.model_dump() if q is not None else None}

    @app.get("/req-model")
    async def ep_req(q: Annotated[RequiredModel, Query()]) -> dict[str, Any]:
        return {"q": q.model_dump()}

    client = TestClient(app)

    # Optional BaseModel must remain None on empty query string (never compiled as non-optional)
    r_opt = client.get("/opt-model")
    assert r_opt.status_code == 200
    assert r_opt.json() == {"q": None}

    # Required BaseModel field on empty query string falls back cleanly to exact 422
    r_req = client.get("/req-model")
    assert r_req.status_code == 422
    assert r_req.json()["detail"][0]["loc"] == ["query", "req_field"]


def test_pr18c_in_place_field_and_type_adapter_mutations_detected() -> None:
    app = FastAPI()

    @app.get("/mut-fast/{slug}")
    async def ep(
        slug: Annotated[str, Path()],
        x_tag: Annotated[str | None, Header()] = "default-tag",
        q_opt: Annotated[str, Query()] = "q-default",
    ) -> dict[str, str | None]:
        return {"slug": slug, "x_tag": x_tag, "q_opt": q_opt}

    client = TestClient(app)
    assert client.get("/mut-fast/hello", headers={"x-tag": "abc"}).json() == {
        "slug": "hello",
        "x_tag": "abc",
        "q_opt": "q-default",
    }

    dep = _get_route_dependant(app, "/mut-fast/{slug}")
    assert dep._runtime_cache is not None
    assert isinstance(dep._runtime_cache.solve_plan, dep_utils._CompiledSolvePlan)

    # 1. Mutate header default in place on same FieldInfo
    dep.header_params[0].field_info.default = "mutated-default"
    assert client.get("/mut-fast/hello").json()["x_tag"] == "mutated-default"

    # 2. Mutate query default in place on same FieldInfo
    dep.query_params[0].field_info.default = "q-mutated"
    assert client.get("/mut-fast/hello").json()["q_opt"] == "q-mutated"

    # 3. Mutate path ModelField._type_adapter in place to reject lowercase
    dep.path_params[0]._type_adapter = TypeAdapter(
        Annotated[str, Field(pattern="^[A-Z]+$")]
    )
    assert client.get("/mut-fast/hello").status_code == 422
    assert client.get("/mut-fast/HELLO").status_code == 200


def test_pr18c_validators_run_strictly_once_on_422_and_multi_path_bailout() -> None:
    from pydantic import BeforeValidator, model_validator

    app = FastAPI()
    single_calls = 0
    multi_calls = 0
    model_calls = 0

    def _validate_single(v: Any) -> str:
        nonlocal single_calls
        single_calls += 1
        if v == "bad":
            raise ValueError("single-bad")
        return str(v)

    def _validate_multi_a(v: Any) -> str:
        nonlocal multi_calls
        multi_calls += 1
        if v == "bad":
            raise ValueError("multi-bad")
        return str(v)

    class ValidatedFilter(BaseModel):
        q: str | None = None

        @model_validator(mode="after")
        def _reject_empty(self) -> "ValidatedFilter":
            nonlocal model_calls
            model_calls += 1
            if self.q is None:
                raise ValueError("q-required")
            return self

    @app.get("/single-val/{code}")
    async def ep_single(
        code: Annotated[str, BeforeValidator(_validate_single)],
    ) -> dict[str, str]:
        return {"code": code}

    @app.get("/multi-val/{a}/{b:int}")
    async def ep_multi(
        a: Annotated[str, BeforeValidator(_validate_multi_a)],
        b: str,
    ) -> dict[str, str]:
        return {"a": a, "b": b}

    @app.get("/multi-val-int/{a}/{b}")
    async def ep_multi_int(
        a: Annotated[str, BeforeValidator(_validate_multi_a)],
        b: int,
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    @app.get("/model-val")
    async def ep_model(
        f: Annotated[ValidatedFilter, Query()],
    ) -> dict[str, Any]:
        return f.model_dump()

    client = TestClient(app)

    # 1. Single path param 422 must invoke validator strictly ONCE
    single_calls = 0
    r1 = client.get("/single-val/bad")
    assert r1.status_code == 422
    assert single_calls == 1
    assert r1.json()["detail"][0]["loc"] == ["path", "code"]

    # 2. Multi-path bailout on {b:int} convertor trap must invoke a's validator strictly ONCE
    multi_calls = 0
    r2 = client.get("/multi-val/good/123")
    assert r2.status_code == 422
    assert multi_calls == 1
    assert r2.json()["detail"][0]["loc"] == ["path", "b"]

    # 3. Multi-path 422 on b (int) must invoke a's validator strictly ONCE
    multi_calls = 0
    r3 = client.get("/multi-val-int/good/not-int")
    assert r3.status_code == 422
    assert multi_calls == 1
    assert r3.json()["detail"][0]["loc"] == ["path", "b"]

    # 4. Empty-query BaseModel 422 must invoke @model_validator strictly ONCE
    model_calls = 0
    r4 = client.get("/model-val")
    assert r4.status_code == 422
    assert model_calls == 1
    assert r4.json()["detail"][0]["loc"] == ["query"]
