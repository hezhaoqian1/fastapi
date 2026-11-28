"""Reproducible benchmark for deeply nested FastAPI DI provider topologies.

Measures startup registration (`ms` + unique `Dependant` node count), cold
`app.openapi()` (`ms` + SHA-256), and steady-state per-request `solve_dependencies()`
latency (`us/req`, median/p95 across warmed iterations) across 8 realistic deep
linear and diamond DAG provider topologies.

Usage:
    python benchmarks/lab/bench_deep_nested_di.py
    python benchmarks/lab/bench_deep_nested_di.py --output before.json
    python benchmarks/lab/bench_deep_nested_di.py --compare before.json
"""

import argparse
import asyncio
import gc
import hashlib
import io
import json
import platform
import statistics
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Annotated, Any

import fastapi
import pydantic
import starlette
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    File,
    Header,
    Query,
    Security,
    UploadFile,
)
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import get_dependant, solve_dependencies
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.security import SecurityScopes
from starlette.datastructures import FormData
from starlette.requests import Request


def _count_unique_dependants(root: Dependant) -> int:
    seen: set[int] = set()
    stack: list[Dependant] = [root]
    while stack:
        node = stack.pop()
        node_id = id(node)
        if node_id in seen:
            continue
        seen.add(node_id)
        stack.extend(node.dependencies)
    return len(seen)


def _make_request(
    path: str = "/items/42",
    query_string: bytes = b"q=hello&limit=25",
    headers: list[tuple[bytes, bytes]] | None = None,
    path_params: dict[str, Any] | None = None,
) -> Request:
    raw_headers = (
        headers
        if headers is not None
        else [
            (b"x-tenant", b"acme"),
            (b"x-trace", b"trace-123"),
            (b"authorization", b"Bearer tok-xyz"),
        ]
    )
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": raw_headers,
        "path_params": path_params if path_params is not None else {"item_id": "42"},
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    return Request(scope, _receive)


def _build_linear_async_chain(depth: int) -> Callable[..., Any]:
    async def leaf(
        item_id: int,
        q: Annotated[str, Query()] = "default",
        x_tenant: Annotated[str, Header()] = "default",
        x_trace: Annotated[str, Header()] = "default",
    ) -> str:
        return f"{item_id}:{q}:{x_tenant}:{x_trace}"

    current: Callable[..., Any] = leaf
    for idx in range(depth - 1, 0, -1):
        prev = current

        async def layer(val: Annotated[str, Depends(prev)]) -> str:
            return val

        layer.__name__ = f"linear_async_{idx}"
        current = layer

    async def endpoint(val: Annotated[str, Depends(current)]) -> dict[str, str]:
        return {"val": val}

    return endpoint


def _build_linear_async_yield_chain(depth: int) -> Callable[..., Any]:
    async def leaf() -> AsyncIterator[int]:
        yield 1

    current: Callable[..., Any] = leaf
    for idx in range(depth - 1, 0, -1):
        prev = current

        async def layer(val: Annotated[int, Depends(prev)]) -> AsyncIterator[int]:
            yield val + 1

        layer.__name__ = f"linear_yield_{idx}"
        current = layer

    async def endpoint(val: Annotated[int, Depends(current)]) -> dict[str, int]:
        return {"val": val}

    return endpoint


def _build_diamond(depth: int, leaf: Callable[..., Any]) -> Callable[..., Any]:
    current: Callable[..., Any] = leaf
    for idx in range(depth - 1, -1, -1):
        prev = current

        async def layer(
            left: Annotated[Any, Depends(prev)],
            right: Annotated[Any, Depends(prev)],
        ) -> tuple[Any, Any]:
            return (left, right)

        layer.__name__ = f"diamond_layer_{idx}"
        current = layer
    return current


def _build_everyday_crud_endpoint() -> Callable[..., Any]:
    async def get_settings() -> dict[str, str]:
        return {"env": "prod"}

    async def get_db(
        settings: Annotated[dict[str, str], Depends(get_settings)],
    ) -> AsyncIterator[str]:
        yield f"db:{settings['env']}"

    async def get_token(
        authorization: Annotated[str, Header()] = "Bearer anon",
    ) -> str:
        return authorization

    async def get_user(
        db: Annotated[str, Depends(get_db)],
        token: Annotated[str, Depends(get_token)],
    ) -> str:
        return f"user:{db}:{token}"

    async def get_repo_a(
        db: Annotated[str, Depends(get_db)],
        settings: Annotated[dict[str, str], Depends(get_settings)],
    ) -> str:
        return f"repo_a:{db}:{settings['env']}"

    async def get_repo_b(
        db: Annotated[str, Depends(get_db)],
        user: Annotated[str, Depends(get_user)],
    ) -> str:
        return f"repo_b:{db}:{user}"

    async def get_svc_a(
        repo_a: Annotated[str, Depends(get_repo_a)],
        user: Annotated[str, Depends(get_user)],
    ) -> str:
        return f"svc_a:{repo_a}:{user}"

    async def get_svc_b(
        repo_a: Annotated[str, Depends(get_repo_a)],
        repo_b: Annotated[str, Depends(get_repo_b)],
        user: Annotated[str, Depends(get_user)],
    ) -> str:
        return f"svc_b:{repo_a}:{repo_b}:{user}"

    async def endpoint(
        item_id: int,
        svc_a: Annotated[str, Depends(get_svc_a)],
        svc_b: Annotated[str, Depends(get_svc_b)],
        user: Annotated[str, Depends(get_user)],
    ) -> dict[str, Any]:
        return {"id": item_id, "a": svc_a, "b": svc_b, "u": user}

    return endpoint


def _build_enterprise_28_app() -> tuple[FastAPI, Callable[..., Any]]:
    async def get_config() -> dict[str, str]:
        return {"region": "us-east"}

    async def get_db(
        cfg: Annotated[dict[str, str], Depends(get_config)],
    ) -> AsyncIterator[str]:
        yield f"db:{cfg['region']}"

    async def get_cache(
        cfg: Annotated[dict[str, str], Depends(get_config)],
    ) -> str:
        return f"cache:{cfg['region']}"

    async def get_headers(
        x_tenant: Annotated[str, Header()] = "acme",
        x_trace: Annotated[str, Header()] = "t0",
    ) -> tuple[str, str]:
        return (x_tenant, x_trace)

    async def get_auth(
        db: Annotated[str, Depends(get_db)],
        cache: Annotated[str, Depends(get_cache)],
        hdrs: Annotated[tuple[str, str], Depends(get_headers)],
        scopes: SecurityScopes,
    ) -> str:
        return f"auth:{db}:{cache}:{hdrs[0]}:{','.join(scopes.scopes)}"

    def _make_repo(repo_idx: int) -> Callable[..., Any]:
        async def _repo(
            db: Annotated[str, Depends(get_db)],
            cache: Annotated[str, Depends(get_cache)],
            auth: Annotated[str, Depends(get_auth)],
        ) -> str:
            return f"repo{repo_idx}:{db}:{cache}:{auth}"

        _repo.__name__ = f"repo_{repo_idx}"
        return _repo

    repos: list[Callable[..., Any]] = [_make_repo(idx) for idx in range(6)]

    def _make_service(svc_idx: int) -> Callable[..., Any]:
        r0 = repos[svc_idx % len(repos)]
        r1 = repos[(svc_idx + 1) % len(repos)]
        r2 = repos[(svc_idx + 2) % len(repos)]

        async def _svc(
            a: Annotated[str, Depends(r0)],
            b: Annotated[str, Depends(r1)],
            c: Annotated[str, Depends(r2)],
            auth: Annotated[str, Depends(get_auth)],
        ) -> str:
            return f"svc{svc_idx}:{len(a)}:{len(b)}:{len(c)}:{len(auth)}"

        _svc.__name__ = f"svc_{svc_idx}"
        return _svc

    services: list[Callable[..., Any]] = [_make_service(idx) for idx in range(8)]

    def _make_facade(fac_idx: int) -> Callable[..., Any]:
        s0 = services[fac_idx % len(services)]
        s1 = services[(fac_idx + 2) % len(services)]
        s2 = services[(fac_idx + 4) % len(services)]

        async def _fac(
            x: Annotated[str, Depends(s0)],
            y: Annotated[str, Depends(s1)],
            z: Annotated[str, Depends(s2)],
            hdrs: Annotated[tuple[str, str], Depends(get_headers)],
        ) -> str:
            return f"fac{fac_idx}:{len(x)}:{len(y)}:{len(z)}:{hdrs[1]}"

        _fac.__name__ = f"fac_{fac_idx}"
        return _fac

    facades: list[Callable[..., Any]] = [_make_facade(idx) for idx in range(6)]

    async def guard_audit(
        f0: Annotated[str, Depends(facades[0])],
        f1: Annotated[str, Depends(facades[1])],
    ) -> str:
        return f"{f0}:{f1}"

    async def guard_rbac(
        f2: Annotated[str, Security(facades[2], scopes=["read"])],
        f3: Annotated[str, Security(facades[3], scopes=["read"])],
    ) -> str:
        return f"{f2}:{f3}"

    async def guard_quota(
        f4: Annotated[str, Depends(facades[4])],
        f5: Annotated[str, Depends(facades[5])],
    ) -> str:
        return f"{f4}:{f5}"

    app = FastAPI()
    router = APIRouter(
        prefix="/api/v1",
        dependencies=[
            Depends(guard_audit),
            Depends(guard_rbac),
            Depends(guard_quota),
        ],
    )

    def _make_endpoint(route_idx: int) -> Callable[..., Any]:
        fa = facades[route_idx % len(facades)]
        fb = facades[(route_idx + 1) % len(facades)]

        async def _ep(
            item_id: int,
            a: Annotated[str, Depends(fa)],
            b: Annotated[str, Depends(fb)],
            q: Annotated[str, Query()] = "ok",
        ) -> dict[str, Any]:
            return {"id": item_id, "q": q, "a": a, "b": b}

        _ep.__name__ = f"enterprise_ep_{route_idx}"
        return _ep

    for route_idx in range(5):
        router.add_api_route(
            f"/resource-{route_idx}/{{item_id}}",
            _make_endpoint(route_idx),
            methods=["GET"],
        )

    app.include_router(router)
    return app, get_db


async def _time_solve_dependencies(
    *,
    dependant: Dependant,
    request_factory: Callable[[], Request],
    overrides_provider: Any | None = None,
    body_factory: Callable[[], Any] | None = None,
    embed_body_fields: bool = False,
    warmup: int = 20,
    iters: int = 200,
) -> tuple[float, float]:
    async def _run_once() -> None:
        req = request_factory()
        body = body_factory() if body_factory is not None else None
        async with AsyncExitStack() as request_stack:
            req.scope["fastapi_inner_astack"] = request_stack
            async with AsyncExitStack() as function_stack:
                req.scope["fastapi_function_astack"] = function_stack
                res = await solve_dependencies(
                    request=req,
                    dependant=dependant,
                    body=body,
                    dependency_overrides_provider=overrides_provider,
                    async_exit_stack=request_stack,
                    embed_body_fields=embed_body_fields,
                )
                assert not res.errors, f"Unexpected DI errors: {res.errors}"

    for _ in range(warmup):
        await _run_once()

    samples_us: list[float] = []
    batch = 5 if iters >= 50 else 1
    batches = max(1, iters // batch)
    for _ in range(batches):
        t0 = time.perf_counter()
        for _ in range(batch):
            await _run_once()
        dt_us = (time.perf_counter() - t0) * 1_000_000.0 / batch
        samples_us.append(dt_us)

    samples_us.sort()
    p50 = statistics.median(samples_us)
    p95 = samples_us[min(len(samples_us) - 1, int(len(samples_us) * 0.95))]
    return round(p50, 2), round(p95, 2)


def _measure_startup_ms(
    builder: Callable[[], Any], rounds: int = 5
) -> tuple[float, Any]:
    gc.collect()
    times_ms: list[float] = []
    last_result: Any = None
    for _ in range(rounds):
        t0 = time.perf_counter()
        last_result = builder()
        times_ms.append((time.perf_counter() - t0) * 1000.0)
    return round(statistics.median(times_ms), 3), last_result


async def _run_all(scale: float) -> dict[str, Any]:
    iters_fast = max(20, int(200 * scale))
    iters_med = max(10, int(60 * scale))
    iters_slow = max(5, int(15 * scale))
    startup_rounds = max(3, int(5 * scale))

    scenarios: dict[str, dict[str, Any]] = {}

    # 1. Depth-15 Linear Async (4 params, 0 cache hits)
    def _build_lin15() -> Dependant:
        ep = _build_linear_async_chain(15)
        return get_dependant(path="/items/{item_id}", call=ep)

    s_ms, dep_lin15 = _measure_startup_ms(_build_lin15, rounds=startup_rounds)
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_lin15,
        request_factory=_make_request,
        iters=iters_fast,
    )
    scenarios["linear_depth15_async_4params"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_lin15),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 2. Depth-15 Linear Async + 300 unrelated overrides
    class _OvrProvider:
        def __init__(self, overrides: dict[Any, Any]) -> None:
            self.dependency_overrides = overrides

    unrelated_ovrs: dict[Any, Any] = {}
    for idx in range(300):

        def _dummy(_i: int = idx) -> int:
            return _i

        unrelated_ovrs[_dummy] = _dummy
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_lin15,
        request_factory=_make_request,
        overrides_provider=_OvrProvider(unrelated_ovrs),
        iters=iters_fast,
    )
    scenarios["linear_depth15_async_300_overrides"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_lin15),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 3. Depth-15 Linear Async Yield
    def _build_lin15_yield() -> Dependant:
        ep = _build_linear_async_yield_chain(15)
        return get_dependant(path="/yield", call=ep)

    s_ms, dep_yield = _measure_startup_ms(_build_lin15_yield, rounds=startup_rounds)
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_yield,
        request_factory=lambda: _make_request(path="/yield", path_params={}),
        iters=iters_med,
    )
    scenarios["linear_depth15_async_yield"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_yield),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 4. Everyday 8-dep CRUD DAG
    def _build_crud() -> Dependant:
        ep = _build_everyday_crud_endpoint()
        return get_dependant(path="/items/{item_id}", call=ep)

    s_ms, dep_crud = _measure_startup_ms(_build_crud, rounds=startup_rounds)
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_crud,
        request_factory=_make_request,
        iters=iters_fast,
    )
    scenarios["everyday_crud_8dep"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_crud),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 5. Enterprise 28-node DAG across 5 routes + router dependencies
    s_ms, (ent_app, ent_get_db) = _measure_startup_ms(
        _build_enterprise_28_app, rounds=max(2, startup_rounds - 1)
    )
    t0 = time.perf_counter()
    ent_schema = ent_app.openapi()
    ent_openapi_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    ent_sha = hashlib.sha256(
        json.dumps(ent_schema, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    ent_ctx = next(
        ctx
        for ctx in iter_route_contexts(ent_app.routes)
        if isinstance(ctx.route, APIRoute)
        and ctx.path == "/api/v1/resource-0/{item_id}"
    )
    ent_dep = ent_ctx.dependant
    assert ent_dep is not None
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=ent_dep,
        request_factory=lambda: _make_request(path="/api/v1/resource-0/42"),
        iters=iters_med,
    )

    async def _mock_db() -> str:
        return "mock-db"

    ovr_p50, ovr_p95 = await _time_solve_dependencies(
        dependant=ent_dep,
        request_factory=lambda: _make_request(path="/api/v1/resource-0/42"),
        overrides_provider=_OvrProvider({ent_get_db: _mock_db}),
        iters=iters_med,
    )
    scenarios["enterprise_28dep_5routes"] = {
        "startup_ms": s_ms,
        "cold_openapi_ms": ent_openapi_ms,
        "openapi_sha256": ent_sha,
        "unique_nodes_route0": _count_unique_dependants(ent_dep),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
        "runtime_with_db_override_p50_us": ovr_p50,
        "runtime_with_db_override_p95_us": ovr_p95,
    }

    # 6. Depth-10 Diamond DAG (4,095 paths)
    def _build_diamond10() -> tuple[FastAPI, Dependant]:
        async def leaf(
            q: Annotated[str, Query()] = "ok",
            x_tenant: Annotated[str, Header()] = "acme",
        ) -> str:
            return f"{q}:{x_tenant}"

        top = _build_diamond(10, leaf)
        app = FastAPI()

        @app.get("/d10")
        async def ep(v: Annotated[Any, Depends(top)]) -> dict[str, bool]:
            return {"ok": v is not None}

        route = next(r for r in app.routes if isinstance(r, APIRoute))
        return app, route.dependant

    s_ms, (d10_app, dep_d10) = _measure_startup_ms(
        _build_diamond10, rounds=max(2, startup_rounds - 2)
    )
    t0 = time.perf_counter()
    d10_schema = d10_app.openapi()
    d10_openapi_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    d10_sha = hashlib.sha256(
        json.dumps(d10_schema, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_d10,
        request_factory=lambda: _make_request(path="/d10", path_params={}),
        warmup=3,
        iters=iters_slow,
    )
    scenarios["diamond_depth10"] = {
        "startup_ms": s_ms,
        "cold_openapi_ms": d10_openapi_ms,
        "openapi_sha256": d10_sha,
        "unique_nodes": _count_unique_dependants(dep_d10),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 7. Depth-10 Security Diamond (non-scope leaves)
    def _build_diamond10_sec() -> Dependant:
        async def leaf(q: Annotated[str, Query()] = "ok") -> str:
            return q

        top = _build_diamond(10, leaf)

        async def ep(
            v: Annotated[Any, Security(top, scopes=["read"])],
        ) -> dict[str, bool]:
            return {"ok": v is not None}

        return get_dependant(path="/d10-sec", call=ep)

    s_ms, dep_d10_sec = _measure_startup_ms(
        _build_diamond10_sec, rounds=max(2, startup_rounds - 2)
    )
    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_d10_sec,
        request_factory=lambda: _make_request(path="/d10-sec", path_params={}),
        warmup=3,
        iters=iters_slow,
    )
    scenarios["diamond_depth10_security"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_d10_sec),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    # 8. Depth-8 UploadFile Diamond (256 paths)
    def _build_diamond8_file() -> Dependant:
        async def leaf(file: Annotated[bytes, File()]) -> int:
            return len(file)

        top = _build_diamond(8, leaf)

        async def ep(v: Annotated[Any, Depends(top)]) -> dict[str, bool]:
            return {"ok": v is not None}

        return get_dependant(path="/d8-file", call=ep)

    s_ms, dep_d8_file = _measure_startup_ms(
        _build_diamond8_file, rounds=max(2, startup_rounds - 2)
    )

    def _make_upload_body() -> FormData:
        return FormData(
            [
                (
                    "file",
                    UploadFile(file=io.BytesIO(b"hello-world" * 32), filename="a.bin"),
                )
            ]
        )

    rt_p50, rt_p95 = await _time_solve_dependencies(
        dependant=dep_d8_file,
        request_factory=lambda: _make_request(path="/d8-file", path_params={}),
        body_factory=_make_upload_body,
        embed_body_fields=True,
        warmup=2,
        iters=max(3, int(8 * scale)),
    )
    scenarios["diamond_depth8_uploadfile"] = {
        "startup_ms": s_ms,
        "unique_nodes": _count_unique_dependants(dep_d8_file),
        "runtime_p50_us": rt_p50,
        "runtime_p95_us": rt_p95,
    }

    return {
        "meta": {
            "fastapi": fastapi.__version__,
            "fastapi_file": str(Path(fastapi.__file__).resolve()),
            "pydantic": pydantic.__version__,
            "starlette": starlette.__version__,
            "python": platform.python_version(),
        },
        "scenarios": scenarios,
    }


def _print_markdown(
    result: dict[str, Any], baseline: dict[str, Any] | None = None
) -> None:
    meta = result["meta"]
    print(
        f"# Deep Nested DI Provider Benchmark "
        f"(FastAPI {meta['fastapi']}, Pydantic {meta['pydantic']}, "
        f"Starlette {meta['starlette']}, Python {meta['python']})"
    )
    print()
    if baseline is None:
        print(
            "| Scenario | Startup (ms) | Unique Nodes | Runtime p50 (us) | Runtime p95 (us) | Cold OpenAPI (ms) |"
        )
        print("| :--- | ---: | ---: | ---: | ---: | ---: |")
        for name, data in result["scenarios"].items():
            nodes = data.get("unique_nodes", data.get("unique_nodes_route0", "-"))
            oa = data.get("cold_openapi_ms", "-")
            print(
                f"| `{name}` | {data['startup_ms']:.3f} | {nodes} | "
                f"{data['runtime_p50_us']:.2f} | {data['runtime_p95_us']:.2f} | {oa} |"
            )
            if "runtime_with_db_override_p50_us" in data:
                print(
                    f"| `{name}` *(db override)* | — | — | "
                    f"{data['runtime_with_db_override_p50_us']:.2f} | "
                    f"{data['runtime_with_db_override_p95_us']:.2f} | — |"
                )
        return

    print(
        "| Scenario | Startup Base -> Now (Speedup) | Nodes Base -> Now | Runtime p50 Base -> Now (Speedup) | OpenAPI SHA |"
    )
    print("| :--- | ---: | ---: | ---: | :---: |")
    base_scenarios = baseline["scenarios"]
    for name, data in result["scenarios"].items():
        b = base_scenarios.get(name, {})
        bs = b.get("startup_ms", 0.0)
        ns = data["startup_ms"]
        s_ratio = f"{bs / ns:.1f}x" if bs and ns else "-"
        bn = b.get("unique_nodes", b.get("unique_nodes_route0", "-"))
        nn = data.get("unique_nodes", data.get("unique_nodes_route0", "-"))
        br = b.get("runtime_p50_us", 0.0)
        nr = data["runtime_p50_us"]
        r_ratio = f"{br / nr:.1f}x" if br and nr else "-"
        sha_match = (
            "EXACT"
            if (
                "openapi_sha256" in data
                and data["openapi_sha256"] == b.get("openapi_sha256")
            )
            else ("DIFF" if "openapi_sha256" in data else "—")
        )
        print(
            f"| `{name}` | {bs:.2f} -> {ns:.2f} ms (**{s_ratio}**) | {bn} -> {nn} | "
            f"{br:.2f} -> {nr:.2f} us (**{r_ratio}**) | {sha_match} |"
        )
        if "cold_openapi_ms" in data and "cold_openapi_ms" in b:
            boa = b["cold_openapi_ms"]
            noa = data["cold_openapi_ms"]
            oa_ratio = f"{boa / noa:.1f}x" if boa and noa else "-"
            print(
                f"| `{name}` *(cold OpenAPI)* | {boa:.2f} -> {noa:.2f} ms (**{oa_ratio}**) | — | — | {sha_match} |"
            )
        if (
            "runtime_with_db_override_p50_us" in data
            and "runtime_with_db_override_p50_us" in b
        ):
            bo = b["runtime_with_db_override_p50_us"]
            no = data["runtime_with_db_override_p50_us"]
            o_ratio = f"{bo / no:.1f}x" if bo and no else "-"
            print(
                f"| `{name}` *(db override)* | — | — | "
                f"{bo:.2f} -> {no:.2f} us (**{o_ratio}**) | — |"
            )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Benchmark deeply nested FastAPI DI providers."
    )
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--compare", type=Path, default=None)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    result = asyncio.run(_run_all(args.scale))
    if args.output is not None:
        args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")

    baseline = (
        json.loads(args.compare.read_text(encoding="utf-8"))
        if args.compare is not None
        else None
    )
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        _print_markdown(result, baseline)


if __name__ == "__main__":
    main()
