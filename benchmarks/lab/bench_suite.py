"""Repeatable, in-process benchmark suite for FastAPI hot paths.

Covers four core hot paths:
1. ``jsonable_encoder`` micro-benchmarks
2. Dependency Injection (direct ``solve_dependencies`` + in-process ASGI) & request handling
3. OpenAPI 3.1 cold schema generation (50 routes with complex shared models)
4. Nested ``APIRouter`` (``include_router``) depth-4 dispatch

Usage:
    python benchmarks/lab/bench_suite.py
    python benchmarks/lab/bench_suite.py --json
    python benchmarks/lab/bench_suite.py --output benchmarks/lab/baseline_results.json
    python benchmarks/lab/bench_suite.py --compare benchmarks/lab/baseline_results.json
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import gc
import json
import math
import platform
import statistics
import sys
import time
from collections.abc import Awaitable, Callable, MutableMapping
from contextlib import AsyncExitStack
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, Literal
from uuid import UUID

import anyio
import fastapi
import pydantic
import starlette
from fastapi import APIRouter, Depends, FastAPI, Header, Query, Security
from fastapi.dependencies.utils import solve_dependencies
from fastapi.encoders import jsonable_encoder
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer
from pydantic import BaseModel, Field
from starlette.requests import Request

# ---------------------------------------------------------------------------
# Benchmark data structures & fixtures
# ---------------------------------------------------------------------------

BASE_DT = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)

SMALL_DICT: dict[str, Any] = {
    "id": 1,
    "name": "alice",
    "active": True,
    "score": 9.5,
    "tags": ["a", "b"],
}

LARGE_ITEMS: list[dict[str, Any]] = [
    {
        "id": i,
        "name": f"item-{i}",
        "values": list(range(25)),
        "meta": {
            "active": i % 2 == 0,
            "group": i % 10,
            "tag": f"t{i % 5}",
            "score": round(i * 1.25, 2),
        },
    }
    for i in range(200)
]

LARGE_METADATA: dict[str, Any] = {
    "source": "benchmark",
    "version": 1,
    "flags": {"a": True, "b": False, "c": True},
    "notes": ["x" * 50, "y" * 50, "z" * 50],
}

LARGE_NESTED_DICT: dict[str, Any] = {
    "items": LARGE_ITEMS,
    "metadata": LARGE_METADATA,
}


class ItemStatus(Enum):
    ACTIVE = "active"
    PENDING = "pending"
    ARCHIVED = "archived"


class NestedMeta(BaseModel):
    owner: str
    priority: int
    updated_at: datetime.datetime


class RichModel(BaseModel):
    id: UUID
    name: str
    status: ItemStatus
    created_at: datetime.datetime
    score: float
    tags: list[str]
    meta: NestedMeta


_STATUS_CYCLE = (ItemStatus.ACTIVE, ItemStatus.PENDING, ItemStatus.ARCHIVED)

PYDANTIC_MODEL_LIST: list[RichModel] = [
    RichModel(
        id=UUID(int=i + 1),
        name=f"model-{i}",
        status=_STATUS_CYCLE[i % 3],
        created_at=BASE_DT + datetime.timedelta(minutes=i),
        score=i * 0.5,
        tags=[f"tag-{i % 5}", "common"],
        meta=NestedMeta(
            owner=f"owner-{i % 10}",
            priority=i % 4,
            updated_at=BASE_DT + datetime.timedelta(minutes=i + 1),
        ),
    )
    for i in range(100)
]


@dataclass
class LeafRecord:
    label: str
    count: int
    recorded_at: datetime.datetime


@dataclass
class ParentRecord:
    id: int
    title: str
    active: bool
    created_at: datetime.datetime
    leaf: LeafRecord
    scores: list[float]


DATACLASS_NESTED_LIST: list[ParentRecord] = [
    ParentRecord(
        id=i,
        title=f"record-{i}",
        active=i % 2 == 0,
        created_at=BASE_DT + datetime.timedelta(seconds=i * 30),
        leaf=LeafRecord(
            label=f"leaf-{i}",
            count=i * 3,
            recorded_at=BASE_DT + datetime.timedelta(seconds=i * 30 + 5),
        ),
        scores=[float(i), float(i) + 0.5, float(i) + 1.0],
    )
    for i in range(100)
]


class FakeSAState:
    """Simulates SQLAlchemy's internal ``_sa_instance_state`` marker object."""

    def __init__(self, key: int) -> None:
        self.key = key
        self.modified = False


class CustomORMObject:
    """Plain Python ORM-style object triggering ``vars(obj)`` and ``_sa`` filtering."""

    def __init__(
        self,
        item_id: int,
        name: str,
        active: bool,
        created_at: datetime.datetime,
    ) -> None:
        self._sa_instance_state = FakeSAState(item_id)
        self.id = item_id
        self.name = name
        self.active = active
        self.created_at = created_at
        self.score = item_id * 1.5


CUSTOM_ORM_LIST: list[CustomORMObject] = [
    CustomORMObject(
        item_id=i,
        name=f"orm-{i}",
        active=i % 2 == 0,
        created_at=BASE_DT + datetime.timedelta(seconds=i),
    )
    for i in range(100)
]


# ---------------------------------------------------------------------------
# ASGI helpers
# ---------------------------------------------------------------------------


def _make_http_scope(
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    path_params: dict[str, str] | None = None,
) -> dict[str, Any]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": headers if headers is not None else [],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }
    if path_params is not None:
        scope["path_params"] = path_params
    return scope


async def _asgi_call(
    app: FastAPI,
    base_scope: dict[str, Any],
    body: bytes = b"",
) -> tuple[int, bytes]:
    scope = dict(base_scope)
    scope["state"] = {}
    body_sent = False

    async def receive() -> MutableMapping[str, Any]:
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    status_code = 0
    chunks: list[bytes] = []

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status_code
        msg_type = message["type"]
        if msg_type == "http.response.start":
            status_code = int(message["status"])
        elif msg_type == "http.response.body":
            chunk: bytes = message.get("body", b"")
            if chunk:
                chunks.append(chunk)

    await app(scope, receive, send)
    response_body = chunks[0] if len(chunks) == 1 else b"".join(chunks)
    return status_code, response_body


# ---------------------------------------------------------------------------
# App builders for DI, request-handler, OpenAPI, and nested router benchmarks
# ---------------------------------------------------------------------------


class RequestItemIn(BaseModel):
    name: str
    value: int
    tags: list[str]
    active: bool = True


class RequestItemOut(BaseModel):
    name: str
    value: int
    tags: list[str]
    active: bool
    dep_value: int


async def _di_level_1() -> int:
    return 40


async def _di_level_2(base: Annotated[int, Depends(_di_level_1)]) -> int:
    return base + 2


async def _unrelated_dep() -> str:
    return "original"


async def _unrelated_override() -> str:
    return "overridden"


def _build_di_and_request_app(
    *, with_unrelated_override: bool
) -> tuple[FastAPI, APIRoute]:
    app = FastAPI()

    @app.get("/items/{item_id}", response_model=None)
    async def get_item(
        item_id: int,
        dep: Annotated[int, Depends(_di_level_2)],
        q: str = "default",
    ) -> dict[str, Any]:
        return {"item_id": item_id, "q": q, "dep": dep}

    @app.post("/items", response_model=RequestItemOut)
    async def create_item(
        payload: RequestItemIn,
        dep: Annotated[int, Depends(_di_level_2)],
    ) -> RequestItemOut:
        return RequestItemOut(
            name=payload.name,
            value=payload.value,
            tags=payload.tags,
            active=payload.active,
            dep_value=dep,
        )

    @app.get("/large-dict", response_model=None)
    async def get_large_dict() -> dict[str, Any]:
        return LARGE_NESTED_DICT

    if with_unrelated_override:
        app.dependency_overrides[_unrelated_dep] = _unrelated_override

    target_route: APIRoute | None = None
    large_dict_route: APIRoute | None = None
    for route in app.routes:
        if isinstance(route, APIRoute) and route.path == "/items/{item_id}":
            target_route = route
        elif isinstance(route, APIRoute) and route.path == "/large-dict":
            large_dict_route = route
    if target_route is None or large_dict_route is None:
        raise RuntimeError("Expected /items/{item_id} and /large-dict routes to exist")
    assert target_route.response_field is None
    assert large_dict_route.response_field is None
    return app, target_route


# -- OpenAPI 3.1 cold schema generation app (50 routes) --


class OrgRole(Enum):
    ADMIN = "admin"
    MEMBER = "member"
    VIEWER = "viewer"


class BillingTier(Enum):
    FREE = "free"
    PRO = "pro"
    ENTERPRISE = "enterprise"


class AuditStamp(BaseModel):
    created_by: str
    created_at: datetime.datetime
    revision: int = Field(ge=1, default=1)


class MemberProfile(BaseModel):
    member_id: UUID
    display_name: str
    role: OrgRole
    active: bool = True
    audit: AuditStamp


class TeamDetail(BaseModel):
    team_id: UUID
    name: str
    members: list[MemberProfile]
    tags: list[str] = Field(default_factory=list)


class OrganizationPayload(BaseModel):
    org_id: UUID
    slug: str
    tier: BillingTier
    teams: list[TeamDetail]
    external_ref: int | str | None = None


class CardPayment(BaseModel):
    kind: Literal["card"] = "card"
    last4: str = Field(min_length=4, max_length=4)
    exp_month: int = Field(ge=1, le=12)


class BankPayment(BaseModel):
    kind: Literal["bank"] = "bank"
    iban_suffix: str
    routing_code: str


class InvoiceCreate(BaseModel):
    org: OrganizationPayload
    amount_cents: int = Field(gt=0)
    payment: CardPayment | BankPayment
    notes: str | None = None


class InvoiceResponse(BaseModel):
    invoice_id: UUID
    org_slug: str
    amount_cents: int
    payment: CardPayment | BankPayment
    audit: AuditStamp


class PaginationQuery(BaseModel):
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    role: OrgRole | None = None


class CommonRequestHeaders(BaseModel):
    x_tenant_id: str
    x_correlation_id: str | None = None


_oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")
_api_key_scheme = APIKeyHeader(name="X-API-Key")


async def _require_token(token: Annotated[str, Depends(_oauth2_scheme)]) -> str:
    return token


async def _require_api_key(api_key: Annotated[str, Security(_api_key_scheme)]) -> str:
    return api_key


def _build_openapi_50_routes_app() -> FastAPI:
    app = FastAPI(title="Hardening Lab Benchmark API", version="1.0.0")

    for idx in range(50):
        variant = idx % 5
        if variant == 0:

            async def _list_orgs(
                query: Annotated[PaginationQuery, Query()],
                headers: Annotated[CommonRequestHeaders, Header()],
                token: Annotated[str, Depends(_require_token)],
            ) -> list[OrganizationPayload]:
                return []

            _list_orgs.__name__ = f"list_orgs_{idx}"
            app.add_api_route(
                f"/v1/orgs/list-{idx}",
                _list_orgs,
                methods=["GET"],
                response_model=list[OrganizationPayload],
                tags=["orgs"],
            )
        elif variant == 1:

            async def _create_org(
                org: OrganizationPayload,
                headers: Annotated[CommonRequestHeaders, Header()],
                token: Annotated[str, Depends(_require_token)],
            ) -> OrganizationPayload:
                return org

            _create_org.__name__ = f"create_org_{idx}"
            app.add_api_route(
                f"/v1/orgs/create-{idx}",
                _create_org,
                methods=["POST"],
                response_model=OrganizationPayload,
                tags=["orgs"],
            )
        elif variant == 2:

            async def _create_invoice(
                invoice: InvoiceCreate,
                api_key: Annotated[str, Depends(_require_api_key)],
            ) -> InvoiceResponse:
                raise NotImplementedError

            _create_invoice.__name__ = f"create_invoice_{idx}"
            app.add_api_route(
                f"/v1/billing/invoice-{idx}",
                _create_invoice,
                methods=["POST"],
                response_model=InvoiceResponse,
                tags=["billing"],
            )
        elif variant == 3:

            async def _update_team(
                team_id: UUID,
                team: TeamDetail,
                query: Annotated[PaginationQuery, Query()],
                token: Annotated[str, Depends(_require_token)],
            ) -> TeamDetail:
                return team

            _update_team.__name__ = f"update_team_{idx}"
            app.add_api_route(
                f"/v1/teams/update-{idx}/{{team_id}}",
                _update_team,
                methods=["PUT"],
                response_model=TeamDetail,
                tags=["teams"],
            )
        else:

            async def _get_member_or_payment(
                resource_id: int | str,
                query: Annotated[PaginationQuery, Query()],
                api_key: Annotated[str, Depends(_require_api_key)],
            ) -> MemberProfile | CardPayment | BankPayment:
                raise NotImplementedError

            _get_member_or_payment.__name__ = f"get_resource_{idx}"
            app.add_api_route(
                f"/v1/resources/item-{idx}/{{resource_id}}",
                _get_member_or_payment,
                methods=["GET"],
                response_model=MemberProfile | CardPayment | BankPayment,
                tags=["resources"],
            )

    return app


# -- Nested include_router depth-4 app (20 sibling routes per level) --


def _make_sibling_endpoint(
    level: int, route_idx: int
) -> Callable[[int], Awaitable[dict[str, int]]]:
    async def _endpoint(item_id: int) -> dict[str, int]:
        return {"level": level, "route": route_idx, "item_id": item_id}

    _endpoint.__name__ = f"nested_l{level}_r{route_idx}"
    return _endpoint


def _build_nested_router_depth4_app() -> FastAPI:
    app = FastAPI()

    r4 = APIRouter(prefix="/l4")
    for idx in range(20):
        r4.add_api_route(
            f"/r{idx}/{{item_id}}",
            _make_sibling_endpoint(4, idx),
            methods=["GET"],
            response_model=None,
        )

    r3 = APIRouter(prefix="/l3")
    for idx in range(20):
        r3.add_api_route(
            f"/r{idx}/{{item_id}}",
            _make_sibling_endpoint(3, idx),
            methods=["GET"],
            response_model=None,
        )
    r3.include_router(r4)

    r2 = APIRouter(prefix="/l2")
    for idx in range(20):
        r2.add_api_route(
            f"/r{idx}/{{item_id}}",
            _make_sibling_endpoint(2, idx),
            methods=["GET"],
            response_model=None,
        )
    r2.include_router(r3)

    r1 = APIRouter(prefix="/l1")
    for idx in range(20):
        r1.add_api_route(
            f"/r{idx}/{{item_id}}",
            _make_sibling_endpoint(1, idx),
            methods=["GET"],
            response_model=None,
        )
    r1.include_router(r2)

    app.include_router(r1)
    return app


# ---------------------------------------------------------------------------
# Benchmark runner & statistics
# ---------------------------------------------------------------------------


@dataclass
class BenchmarkResult:
    name: str
    category: str
    iterations_per_round: int
    rounds: int
    median_us: float
    mean_us: float
    p95_us: float
    min_us: float
    ops_per_sec: float
    round_samples_us: list[float]


def _percentile(values: list[float], pct: float) -> float:
    sorted_vals = sorted(values)
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (n - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_vals[low]
    weight = rank - low
    return sorted_vals[low] * (1.0 - weight) + sorted_vals[high] * weight


def _summarize(
    *,
    name: str,
    category: str,
    iterations_per_round: int,
    samples_us: list[float],
) -> BenchmarkResult:
    median_us = statistics.median(samples_us)
    mean_us = statistics.fmean(samples_us)
    p95_us = _percentile(samples_us, 95.0)
    min_us = min(samples_us)
    ops_per_sec = 1_000_000.0 / median_us if median_us > 0 else 0.0
    return BenchmarkResult(
        name=name,
        category=category,
        iterations_per_round=iterations_per_round,
        rounds=len(samples_us),
        median_us=round(median_us, 3),
        mean_us=round(mean_us, 3),
        p95_us=round(p95_us, 3),
        min_us=round(min_us, 3),
        ops_per_sec=round(ops_per_sec, 1),
        round_samples_us=[round(s, 3) for s in samples_us],
    )


def _run_sync_benchmark(
    *,
    name: str,
    category: str,
    fn: Callable[[], Any],
    verify: Callable[[Any], None],
    iterations: int,
    rounds: int,
    warmup_rounds: int,
) -> BenchmarkResult:
    # Verify correctness before timing
    verify(fn())

    for _ in range(warmup_rounds):
        for _ in range(max(1, iterations // 4)):
            fn()

    gc.collect()
    samples_us: list[float] = []
    for _ in range(rounds):
        t0 = time.perf_counter_ns()
        for _ in range(iterations):
            fn()
        elapsed_ns = time.perf_counter_ns() - t0
        samples_us.append((elapsed_ns / iterations) / 1_000.0)

    return _summarize(
        name=name,
        category=category,
        iterations_per_round=iterations,
        samples_us=samples_us,
    )


def _run_async_benchmark(
    *,
    name: str,
    category: str,
    fn: Callable[[], Awaitable[Any]],
    verify: Callable[[Any], None],
    iterations: int,
    rounds: int,
    warmup_rounds: int,
) -> BenchmarkResult:
    async def _runner() -> list[float]:
        # Verify correctness before timing
        verify(await fn())

        for _ in range(warmup_rounds):
            for _ in range(max(1, iterations // 4)):
                await fn()

        gc.collect()
        samples: list[float] = []
        for _ in range(rounds):
            t0 = time.perf_counter_ns()
            for _ in range(iterations):
                await fn()
            elapsed_ns = time.perf_counter_ns() - t0
            samples.append((elapsed_ns / iterations) / 1_000.0)
        return samples

    samples_us = anyio.run(_runner, backend="asyncio")
    return _summarize(
        name=name,
        category=category,
        iterations_per_round=iterations,
        samples_us=samples_us,
    )


# ---------------------------------------------------------------------------
# Benchmark suite definition
# ---------------------------------------------------------------------------


@dataclass
class BenchmarkSpec:
    name: str
    category: str
    default_iterations: int
    run: Callable[[int, int, int], BenchmarkResult]


def build_benchmark_specs() -> list[BenchmarkSpec]:
    specs: list[BenchmarkSpec] = []

    # --- 1. jsonable_encoder micro-benchmarks ---

    def _verify_small_dict(result: Any) -> None:
        assert result == SMALL_DICT
        assert json.loads(json.dumps(result)) == SMALL_DICT

    specs.append(
        BenchmarkSpec(
            name="enc_small_dict",
            category="jsonable_encoder",
            default_iterations=10_000,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="enc_small_dict",
                category="jsonable_encoder",
                fn=lambda: jsonable_encoder(SMALL_DICT),
                verify=_verify_small_dict,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    def _verify_large_nested_dict(result: Any) -> None:
        assert isinstance(result, dict)
        assert len(result["items"]) == 200
        assert result["items"][0]["id"] == 0
        assert result["items"][199]["meta"]["tag"] == "t4"
        assert result["metadata"]["version"] == 1
        assert len(json.dumps(result)) > 10_000

    specs.append(
        BenchmarkSpec(
            name="enc_large_nested_dict",
            category="jsonable_encoder",
            default_iterations=20,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="enc_large_nested_dict",
                category="jsonable_encoder",
                fn=lambda: jsonable_encoder(LARGE_NESTED_DICT),
                verify=_verify_large_nested_dict,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    def _verify_pydantic_models(result: Any) -> None:
        assert isinstance(result, list)
        assert len(result) == 100
        first = result[0]
        assert first["id"] == str(UUID(int=1))
        assert first["status"] == "active"
        assert first["created_at"] == "2026-01-01T12:00:00Z"
        assert first["meta"]["owner"] == "owner-0"
        assert first["meta"]["updated_at"] == "2026-01-01T12:01:00Z"
        assert len(json.dumps(result)) > 5_000

    specs.append(
        BenchmarkSpec(
            name="enc_pydantic_model_list",
            category="jsonable_encoder",
            default_iterations=60,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="enc_pydantic_model_list",
                category="jsonable_encoder",
                fn=lambda: jsonable_encoder(PYDANTIC_MODEL_LIST),
                verify=_verify_pydantic_models,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    def _verify_dataclass_nested(result: Any) -> None:
        assert isinstance(result, list)
        assert len(result) == 100
        first = result[0]
        assert first["id"] == 0
        assert first["title"] == "record-0"
        assert first["created_at"] == BASE_DT.isoformat()
        assert first["leaf"]["label"] == "leaf-0"
        assert (
            first["leaf"]["recorded_at"]
            == (BASE_DT + datetime.timedelta(seconds=5)).isoformat()
        )
        assert len(json.dumps(result)) > 5_000

    specs.append(
        BenchmarkSpec(
            name="enc_dataclass_nested",
            category="jsonable_encoder",
            default_iterations=35,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="enc_dataclass_nested",
                category="jsonable_encoder",
                fn=lambda: jsonable_encoder(DATACLASS_NESTED_LIST),
                verify=_verify_dataclass_nested,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    def _verify_custom_orm(result: Any) -> None:
        assert isinstance(result, list)
        assert len(result) == 100
        first = result[0]
        assert "_sa_instance_state" not in first
        assert first["id"] == 0
        assert first["name"] == "orm-0"
        assert first["active"] is True
        assert first["created_at"] == BASE_DT.isoformat()
        assert len(json.dumps(result)) > 5_000

    specs.append(
        BenchmarkSpec(
            name="enc_custom_orm_objects",
            category="jsonable_encoder",
            default_iterations=60,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="enc_custom_orm_objects",
                category="jsonable_encoder",
                fn=lambda: jsonable_encoder(CUSTOM_ORM_LIST),
                verify=_verify_custom_orm,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    # --- 2. DI & Request-Handler hot-path benchmarks ---

    di_app_plain, di_route_plain = _build_di_and_request_app(
        with_unrelated_override=False
    )
    di_app_override, di_route_override = _build_di_and_request_app(
        with_unrelated_override=True
    )

    cookie_headers: list[tuple[bytes, bytes]] = [
        (b"host", b"testserver"),
        (b"cookie", b"a=1; b=2; c=3"),
    ]
    di_get_scope = _make_http_scope(
        "GET",
        "/items/42",
        query_string=b"q=test",
        headers=cookie_headers,
    )
    di_direct_scope = _make_http_scope(
        "GET",
        "/items/42",
        query_string=b"q=test",
        headers=cookie_headers,
        path_params={"item_id": "42"},
    )

    async def _solve_direct(app: FastAPI, route: APIRoute) -> Any:
        scope = dict(di_direct_scope)
        scope["state"] = {}
        async with AsyncExitStack() as inner_stack, AsyncExitStack() as func_stack:
            scope["fastapi_inner_astack"] = inner_stack
            scope["fastapi_function_astack"] = func_stack
            request = Request(scope)
            return await solve_dependencies(
                request=request,
                dependant=route.dependant,
                dependency_overrides_provider=app,
                async_exit_stack=inner_stack,
                embed_body_fields=False,
            )

    def _verify_solved(solved: Any) -> None:
        assert solved.errors == []
        assert solved.values["item_id"] == 42
        assert solved.values["q"] == "test"
        assert solved.values["dep"] == 42

    specs.append(
        BenchmarkSpec(
            name="di_solve_direct",
            category="di_and_request",
            default_iterations=1_500,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="di_solve_direct",
                category="di_and_request",
                fn=lambda: _solve_direct(di_app_plain, di_route_plain),
                verify=_verify_solved,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    specs.append(
        BenchmarkSpec(
            name="di_solve_overrides_active",
            category="di_and_request",
            default_iterations=350,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="di_solve_overrides_active",
                category="di_and_request",
                fn=lambda: _solve_direct(di_app_override, di_route_override),
                verify=_verify_solved,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    def _verify_di_get_response(result: tuple[int, bytes]) -> None:
        status, body = result
        assert status == 200
        assert json.loads(body) == {"item_id": 42, "q": "test", "dep": 42}

    specs.append(
        BenchmarkSpec(
            name="di_simple_get",
            category="di_and_request",
            default_iterations=1_000,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="di_simple_get",
                category="di_and_request",
                fn=lambda: _asgi_call(di_app_plain, di_get_scope),
                verify=_verify_di_get_response,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    specs.append(
        BenchmarkSpec(
            name="di_overrides_active",
            category="di_and_request",
            default_iterations=300,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="di_overrides_active",
                category="di_and_request",
                fn=lambda: _asgi_call(di_app_override, di_get_scope),
                verify=_verify_di_get_response,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    post_payload_bytes = json.dumps(
        {"name": "widget", "value": 99, "tags": ["alpha", "beta"], "active": True}
    ).encode("utf-8")
    post_scope = _make_http_scope(
        "POST",
        "/items",
        headers=[
            (b"host", b"testserver"),
            (b"content-type", b"application/json"),
            (b"content-length", str(len(post_payload_bytes)).encode("ascii")),
        ],
    )

    def _verify_post_response(result: tuple[int, bytes]) -> None:
        status, body = result
        assert status == 200
        assert json.loads(body) == {
            "name": "widget",
            "value": 99,
            "tags": ["alpha", "beta"],
            "active": True,
            "dep_value": 42,
        }

    specs.append(
        BenchmarkSpec(
            name="req_post_json_body",
            category="di_and_request",
            default_iterations=800,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="req_post_json_body",
                category="di_and_request",
                fn=lambda: _asgi_call(di_app_plain, post_scope, post_payload_bytes),
                verify=_verify_post_response,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    large_dict_scope = _make_http_scope(
        "GET",
        "/large-dict",
        headers=[(b"host", b"testserver")],
    )

    def _verify_large_dict_response(result: tuple[int, bytes]) -> None:
        status, body = result
        assert status == 200
        parsed = json.loads(body)
        assert len(parsed["items"]) == 200
        assert parsed["metadata"]["source"] == "benchmark"

    specs.append(
        BenchmarkSpec(
            name="req_return_large_dict_no_model",
            category="di_and_request",
            default_iterations=15,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="req_return_large_dict_no_model",
                category="di_and_request",
                fn=lambda: _asgi_call(di_app_plain, large_dict_scope),
                verify=_verify_large_dict_response,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    # --- 3. OpenAPI 3.1 cold schema generation ---

    openapi_app = _build_openapi_50_routes_app()

    def _generate_cold_openapi() -> dict[str, Any]:
        openapi_app.openapi_schema = None
        return openapi_app.openapi()

    def _verify_openapi(schema: Any) -> None:
        assert isinstance(schema, dict)
        assert str(schema["openapi"]).startswith("3.1.")
        assert len(schema["paths"]) == 50
        components = schema["components"]
        schemas = components["schemas"]
        assert "OrganizationPayload" in schemas
        assert "TeamDetail" in schemas
        assert "MemberProfile" in schemas
        assert "InvoiceCreate" in schemas
        sec_schemes = components["securitySchemes"]
        assert "OAuth2PasswordBearer" in sec_schemes
        assert "APIKeyHeader" in sec_schemes
        assert len(json.dumps(schema)) > 15_000

    specs.append(
        BenchmarkSpec(
            name="openapi_cold_50_routes",
            category="openapi",
            default_iterations=3,
            run=lambda iters, rounds, warm: _run_sync_benchmark(
                name="openapi_cold_50_routes",
                category="openapi",
                fn=_generate_cold_openapi,
                verify=_verify_openapi,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    # --- 4. Nested include_router depth-4 dispatch ---

    nested_app = _build_nested_router_depth4_app()
    nested_scope = _make_http_scope(
        "GET",
        "/l1/l2/l3/l4/r19/99",
        headers=[(b"host", b"testserver")],
    )

    def _verify_nested_response(result: tuple[int, bytes]) -> None:
        status, body = result
        assert status == 200
        assert json.loads(body) == {"level": 4, "route": 19, "item_id": 99}

    specs.append(
        BenchmarkSpec(
            name="router_nested_depth4_hit",
            category="routing",
            default_iterations=500,
            run=lambda iters, rounds, warm: _run_async_benchmark(
                name="router_nested_depth4_hit",
                category="routing",
                fn=lambda: _asgi_call(nested_app, nested_scope),
                verify=_verify_nested_response,
                iterations=iters,
                rounds=rounds,
                warmup_rounds=warm,
            ),
        )
    )

    return specs


# ---------------------------------------------------------------------------
# Output formatting & CLI
# ---------------------------------------------------------------------------


def _format_markdown_table(
    results: list[BenchmarkResult],
    baseline_map: dict[str, dict[str, Any]] | None = None,
) -> str:
    if baseline_map:
        header = (
            "| Benchmark | Category | Median (us) | P95 (us) | Ops/sec | "
            "Baseline Median (us) | Speedup |"
        )
        sep = "| --- | --- | ---: | ---: | ---: | ---: | ---: |"
    else:
        header = (
            "| Benchmark | Category | Iters/Round | Median (us) | Mean (us) | "
            "P95 (us) | Ops/sec |"
        )
        sep = "| --- | --- | ---: | ---: | ---: | ---: | ---: |"

    lines = [header, sep]
    for res in results:
        if baseline_map:
            base = baseline_map.get(res.name)
            if base is not None and base.get("median_us", 0) > 0:
                base_med = float(base["median_us"])
                speedup = base_med / res.median_us if res.median_us > 0 else 0.0
                base_str = f"{base_med:,.2f}"
                speedup_str = f"{speedup:.2f}x"
            else:
                base_str = "N/A"
                speedup_str = "N/A"
            lines.append(
                f"| `{res.name}` | {res.category} | {res.median_us:,.2f} | "
                f"{res.p95_us:,.2f} | {res.ops_per_sec:,.1f} | "
                f"{base_str} | {speedup_str} |"
            )
        else:
            lines.append(
                f"| `{res.name}` | {res.category} | {res.iterations_per_round:,} | "
                f"{res.median_us:,.2f} | {res.mean_us:,.2f} | "
                f"{res.p95_us:,.2f} | {res.ops_per_sec:,.1f} |"
            )
    return "\n".join(lines)


def _build_payload(
    results: list[BenchmarkResult],
    *,
    rounds: int,
    warmup_rounds: int,
    total_wall_seconds: float,
) -> dict[str, Any]:
    return {
        "metadata": {
            "timestamp_utc": datetime.datetime.now(datetime.UTC).isoformat(),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "fastapi_version": fastapi.__version__,
            "pydantic_version": pydantic.__version__,
            "starlette_version": starlette.__version__,
            "rounds": rounds,
            "warmup_rounds": warmup_rounds,
            "total_wall_seconds": round(total_wall_seconds, 2),
        },
        "benchmarks": [dataclasses.asdict(r) for r in results],
        "by_name": {r.name: dataclasses.asdict(r) for r in results},
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the FastAPI hardening lab benchmark suite."
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print JSON results to stdout instead of a Markdown table.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to write the full JSON benchmark report.",
    )
    parser.add_argument(
        "--compare",
        type=Path,
        default=None,
        help="Optional baseline JSON file to compare median latency against.",
    )
    parser.add_argument(
        "--rounds",
        type=int,
        default=7,
        help="Number of timed rounds per benchmark (default: 7).",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=2,
        help="Number of warmup rounds per benchmark (default: 2).",
    )
    parser.add_argument(
        "--scale",
        type=float,
        default=1.0,
        help="Scale factor for per-round iteration counts (default: 1.0).",
    )
    parser.add_argument(
        "--filter",
        type=str,
        default=None,
        dest="name_filter",
        help="Only run benchmarks whose name contains this substring.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.rounds < 1:
        raise SystemExit("--rounds must be >= 1")
    if args.scale <= 0:
        raise SystemExit("--scale must be > 0")

    specs = build_benchmark_specs()
    if args.name_filter:
        specs = [s for s in specs if args.name_filter in s.name]
        if not specs:
            raise SystemExit(f"No benchmarks matched filter: {args.name_filter!r}")

    suite_t0 = time.perf_counter()
    results: list[BenchmarkResult] = []
    for spec in specs:
        iters = max(1, round(spec.default_iterations * args.scale))
        res = spec.run(iters, args.rounds, args.warmup)
        results.append(res)
    total_wall = time.perf_counter() - suite_t0

    payload = _build_payload(
        results,
        rounds=args.rounds,
        warmup_rounds=args.warmup,
        total_wall_seconds=total_wall,
    )

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(payload, indent=2) + "\n",
            encoding="utf-8",
        )

    baseline_map: dict[str, dict[str, Any]] | None = None
    if args.compare is not None:
        baseline_data = json.loads(args.compare.read_text(encoding="utf-8"))
        baseline_map = baseline_data.get("by_name")
        if baseline_map is None and "benchmarks" in baseline_data:
            baseline_map = {b["name"]: b for b in baseline_data["benchmarks"]}

    if args.emit_json:
        print(json.dumps(payload, indent=2))
    else:
        meta = payload["metadata"]
        print(
            f"# FastAPI Lab Benchmark Suite "
            f"(FastAPI {meta['fastapi_version']}, Pydantic {meta['pydantic_version']}, "
            f"Starlette {meta['starlette_version']}, Python {meta['python_version']})"
        )
        print(
            f"Rounds: {args.rounds} | Warmup: {args.warmup} | "
            f"Total wall time: {meta['total_wall_seconds']:.2f}s\n"
        )
        print(_format_markdown_table(results, baseline_map=baseline_map))

    return 0


if __name__ == "__main__":
    sys.exit(main())
