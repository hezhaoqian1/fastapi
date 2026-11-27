"""Realistic 20-route production-style end-to-end FastAPI benchmark via ``httpx.ASGITransport``.

Exercises:
- 20 routes organized across 4 domain ``APIRouter``s (users, orders, catalog, analytics)
  with multi-level ``include_router`` nesting.
- Realistic nested ``Depends`` (auth header extraction, tenant/pagination params, async &
  sync yield session/audit mocks, ``Security`` scopes, optional ``--with-overrides``).
- Pydantic v2 request/response models (nested items, tz-aware ``datetime``, ``UUID``,
  ``Decimal``, ``Enum``, ``alias``) AND plain ``dict`` / ``dataclass`` endpoints without
  ``response_model``.
- Bounded concurrent mixed traffic (GET/POST/PUT/DELETE across all 20 routes) via
  ``httpx.AsyncClient(transport=httpx.ASGITransport(app=app))``.

Usage:
    python benchmarks/lab/bench_e2e_app.py
    python benchmarks/lab/bench_e2e_app.py --concurrency 8 --requests 400 --rounds 3
    python benchmarks/lab/bench_e2e_app.py --with-overrides --output benchmarks/lab/e2e_baseline.json
    python benchmarks/lab/bench_e2e_app.py --compare benchmarks/lab/e2e_baseline.json
"""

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
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID

import anyio
import fastapi
import httpx
import pydantic
import starlette
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Security
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.security import SecurityScopes
from pydantic import BaseModel, ConfigDict, Field

# ---------------------------------------------------------------------------
# Domain models & fixtures
# ---------------------------------------------------------------------------

BASE_DT = datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
USER_UUID = UUID("11111111-2222-3333-4444-555555555555")
ORDER_UUID = UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")


class UserRole(Enum):
    ADMIN = "admin"
    MEMBER = "member"
    ANALYST = "analyst"


class OrderStatus(Enum):
    PENDING = "pending"
    PAID = "paid"
    SHIPPED = "shipped"


class AddressModel(BaseModel):
    city: str
    country: str
    postal_code: str = Field(alias="postalCode")

    model_config = ConfigDict(populate_by_name=True)


class UserCreate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    full_name: str = Field(alias="fullName")
    email: str
    role: UserRole = UserRole.MEMBER
    address: AddressModel


class UserUpdate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    full_name: str = Field(alias="fullName")
    role: UserRole


class UserOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    user_id: UUID = Field(alias="userId")
    full_name: str = Field(alias="fullName")
    email: str
    role: UserRole
    created_at: datetime.datetime = Field(alias="createdAt")
    tenant_id: str = Field(alias="tenantId")
    address: AddressModel


class OrderLineIn(BaseModel):
    sku: str
    quantity: int = Field(ge=1)
    unit_price: Decimal


class OrderCreate(BaseModel):
    customer_id: UUID
    currency: str = "USD"
    lines: list[OrderLineIn]


class OrderOut(BaseModel):
    order_id: UUID
    customer_id: UUID
    status: OrderStatus
    currency: str
    total_amount: Decimal
    created_at: datetime.datetime
    lines: list[OrderLineIn]


class ProductIn(BaseModel):
    sku: str
    title: str
    price: Decimal
    tags: list[str] = Field(default_factory=list)


class ProductOut(BaseModel):
    sku: str
    title: str
    price: Decimal
    tags: list[str]
    updated_at: datetime.datetime


class AnalyticsQueryIn(BaseModel):
    metric: str
    start_at: datetime.datetime
    end_at: datetime.datetime
    buckets: int = Field(default=12, ge=1, le=60)


class AnalyticsPoint(BaseModel):
    ts: datetime.datetime
    value: Decimal


class AnalyticsReportOut(BaseModel):
    metric: str
    tenant_id: str
    generated_at: datetime.datetime
    points: list[AnalyticsPoint]


class ThresholdUpdate(BaseModel):
    warn_at: Decimal
    crit_at: Decimal


@dataclass
class CatalogPriceInfo:
    currency: str
    amount: Decimal
    effective_at: datetime.datetime


@dataclass
class CatalogProductDC:
    sku: str
    title: str
    in_stock: bool
    category: str
    price: CatalogPriceInfo
    tags: list[str]


SAMPLE_ADDRESS = AddressModel(city="Berlin", country="DE", postal_code="10115")

SAMPLE_USERS: list[UserOut] = [
    UserOut(
        user_id=UUID(int=100 + i),
        full_name=f"User {i}",
        email=f"user{i}@example.com",
        role=UserRole.MEMBER if i % 2 == 0 else UserRole.ANALYST,
        created_at=BASE_DT + datetime.timedelta(hours=i),
        tenant_id="tenant-acme",
        address=SAMPLE_ADDRESS,
    )
    for i in range(10)
]

SAMPLE_ORDERS: list[OrderOut] = [
    OrderOut(
        order_id=UUID(int=200 + i),
        customer_id=USER_UUID,
        status=OrderStatus.PAID if i % 2 == 0 else OrderStatus.PENDING,
        currency="USD",
        total_amount=Decimal("149.90") + Decimal(i),
        created_at=BASE_DT + datetime.timedelta(minutes=i * 15),
        lines=[
            OrderLineIn(sku=f"SKU-{i}-A", quantity=2, unit_price=Decimal("49.95")),
            OrderLineIn(sku=f"SKU-{i}-B", quantity=1, unit_price=Decimal("50.00")),
        ],
    )
    for i in range(8)
]

CATALOG_PRODUCTS_DC: list[CatalogProductDC] = [
    CatalogProductDC(
        sku=f"SKU-{i:03d}",
        title=f"Hardware Unit {i}",
        in_stock=i % 3 != 0,
        category="compute" if i % 2 == 0 else "storage",
        price=CatalogPriceInfo(
            currency="USD",
            amount=Decimal("29.99") + Decimal(i * 5),
            effective_at=BASE_DT + datetime.timedelta(days=i),
        ),
        tags=[f"tier-{i % 4}", "catalog"],
    )
    for i in range(25)
]

ANALYTICS_SUMMARY_DICT: dict[str, Any] = {
    "tenant": "tenant-acme",
    "window": "24h",
    "generated_at": BASE_DT,
    "totals": {
        "requests": 148_200,
        "errors": 42,
        "revenue": Decimal("18420.75"),
        "active_users": 3_412,
    },
    "regions": [
        {"region": f"r-{i}", "p50_ms": 12.4 + i, "p95_ms": 48.2 + i * 2, "ok": True}
        for i in range(12)
    ],
}

ANALYTICS_METRICS_LARGE_DICT: dict[str, Any] = {
    "generated_at": BASE_DT,
    "series": [
        {
            "metric": f"svc.latency.{i}",
            "tags": {"env": "prod", "shard": i % 8, "tier": f"t{i % 4}"},
            "samples": [round(10.0 + (i + j) * 0.35, 2) for j in range(15)],
            "ok": True,
        }
        for i in range(40)
    ],
}


# ---------------------------------------------------------------------------
# Realistic nested Depends (Auth, Tenant/Pagination, Async/Sync Yield Mocks)
# ---------------------------------------------------------------------------


@dataclass
class AuthPrincipal:
    subject: str
    scopes: tuple[str, ...]


@dataclass
class RequestContext:
    tenant_id: str
    principal: AuthPrincipal
    limit: int
    offset: int


@dataclass
class FakeDBSession:
    session_id: int
    tenant_id: str
    active: bool = True


@dataclass
class FakeAuditCtx:
    actor: str
    closed: bool = False


async def _unrelated_dep() -> str:
    return "orig"


async def _unrelated_override() -> str:
    return "override"


def _count_api_routes(routes: list[Any]) -> int:
    return sum(
        1
        for rc in iter_route_contexts(routes)
        if isinstance(rc.original_route, APIRoute)
    )


def build_e2e_app(*, with_overrides: bool = False) -> FastAPI:
    app = FastAPI(title="FastAPI Lab E2E Benchmark App", version="1.0.0")
    session_seq = 0

    async def extract_principal(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> AuthPrincipal:
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing bearer token")
        token = authorization.removeprefix("Bearer ").strip()
        if not token:
            raise HTTPException(status_code=401, detail="Empty bearer token")
        granted = (
            "users:read",
            "users:write",
            "orders:read",
            "orders:write",
            "catalog:write",
            "admin:read",
            "admin:write",
        )
        for required in security_scopes.scopes:
            if required not in granted:
                raise HTTPException(status_code=403, detail="Insufficient scope")
        return AuthPrincipal(
            subject=f"sub:{token}", scopes=tuple(security_scopes.scopes)
        )

    async def get_request_context(
        principal: Annotated[AuthPrincipal, Security(extract_principal)],
        x_tenant_id: Annotated[str, Header()] = "tenant-acme",
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> RequestContext:
        return RequestContext(
            tenant_id=x_tenant_id,
            principal=principal,
            limit=limit,
            offset=offset,
        )

    async def get_async_db_session(
        ctx: Annotated[RequestContext, Depends(get_request_context)],
    ) -> AsyncIterator[FakeDBSession]:
        nonlocal session_seq
        session_seq += 1
        session = FakeDBSession(session_id=session_seq, tenant_id=ctx.tenant_id)
        try:
            yield session
        finally:
            session.active = False

    def get_sync_audit_ctx(
        principal: Annotated[AuthPrincipal, Security(extract_principal)],
    ) -> Iterator[FakeAuditCtx]:
        audit = FakeAuditCtx(actor=principal.subject)
        try:
            yield audit
        finally:
            audit.closed = True

    # --- Router 1: Users (5 routes) ---
    users_router = APIRouter(prefix="/users", tags=["users"])

    @users_router.get("", response_model=list[UserOut])
    async def list_users(
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> list[UserOut]:
        return SAMPLE_USERS[ctx.offset : ctx.offset + ctx.limit]

    @users_router.get("/{user_id}", response_model=UserOut)
    async def get_user(
        user_id: UUID,
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> UserOut:
        return UserOut(
            user_id=user_id,
            full_name="Ada Lovelace",
            email="ada@example.com",
            role=UserRole.ADMIN,
            created_at=BASE_DT,
            tenant_id=ctx.tenant_id,
            address=SAMPLE_ADDRESS,
        )

    @users_router.post("", response_model=UserOut)
    async def create_user(
        payload: UserCreate,
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> UserOut:
        return UserOut(
            user_id=USER_UUID,
            full_name=payload.full_name,
            email=payload.email,
            role=payload.role,
            created_at=BASE_DT,
            tenant_id=ctx.tenant_id,
            address=payload.address,
        )

    @users_router.put("/{user_id}", response_model=UserOut)
    async def update_user(
        user_id: UUID,
        payload: UserUpdate,
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _audit: Annotated[FakeAuditCtx, Depends(get_sync_audit_ctx)],
    ) -> UserOut:
        return UserOut(
            user_id=user_id,
            full_name=payload.full_name,
            email="updated@example.com",
            role=payload.role,
            created_at=BASE_DT,
            tenant_id=ctx.tenant_id,
            address=SAMPLE_ADDRESS,
        )

    @users_router.delete("/{user_id}", response_model=None)
    async def delete_user(
        user_id: UUID,
        principal: Annotated[
            AuthPrincipal, Security(extract_principal, scopes=["users:write"])
        ],
    ) -> dict[str, Any]:
        return {"deleted": str(user_id), "actor": principal.subject}

    # --- Router 2: Orders + nested items sub-router (5 routes) ---
    orders_router = APIRouter(prefix="/orders", tags=["orders"])
    orders_items_router = APIRouter(prefix="/{order_id}/items")

    @orders_router.get("", response_model=list[OrderOut])
    async def list_orders(
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> list[OrderOut]:
        return SAMPLE_ORDERS[ctx.offset : ctx.offset + ctx.limit]

    @orders_router.get("/{order_id}", response_model=OrderOut)
    async def get_order(
        order_id: UUID,
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> OrderOut:
        first = SAMPLE_ORDERS[0]
        return first.model_copy(update={"order_id": order_id})

    @orders_router.post("", response_model=OrderOut)
    async def create_order(
        payload: OrderCreate,
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> OrderOut:
        total = sum(
            (line.unit_price * line.quantity for line in payload.lines),
            Decimal("0"),
        )
        return OrderOut(
            order_id=ORDER_UUID,
            customer_id=payload.customer_id,
            status=OrderStatus.PENDING,
            currency=payload.currency,
            total_amount=total,
            created_at=BASE_DT,
            lines=payload.lines,
        )

    @orders_items_router.put("/{line_no}", response_model=OrderLineIn)
    async def update_order_line(
        order_id: UUID,
        line_no: int,
        line: OrderLineIn,
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> OrderLineIn:
        _ = (order_id, line_no)
        return line

    @orders_router.delete("/{order_id}", response_model=None)
    async def cancel_order(
        order_id: UUID,
        principal: Annotated[
            AuthPrincipal, Security(extract_principal, scopes=["orders:write"])
        ],
    ) -> dict[str, Any]:
        return {"cancelled": str(order_id), "actor": principal.subject}

    orders_router.include_router(orders_items_router)

    # --- Router 3: Catalog + nested categories sub-router (5 routes) ---
    catalog_router = APIRouter(prefix="/catalog", tags=["catalog"])
    catalog_categories_router = APIRouter(prefix="/categories/{category}")

    @catalog_router.get("/products", response_model=None)
    async def list_products_dc(
        ctx: Annotated[RequestContext, Depends(get_request_context)],
    ) -> list[CatalogProductDC]:
        return CATALOG_PRODUCTS_DC[ctx.offset : ctx.offset + ctx.limit]

    @catalog_router.get("/products/{sku}", response_model=None)
    async def get_product_dc(
        sku: str,
        _ctx: Annotated[RequestContext, Depends(get_request_context)],
    ) -> CatalogProductDC:
        base = CATALOG_PRODUCTS_DC[0]
        return dataclasses.replace(base, sku=sku)

    @catalog_router.post("/products", response_model=ProductOut)
    async def create_product(
        payload: ProductIn,
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> ProductOut:
        return ProductOut(
            sku=payload.sku,
            title=payload.title,
            price=payload.price,
            tags=payload.tags,
            updated_at=BASE_DT,
        )

    @catalog_categories_router.put("/products/{sku}", response_model=ProductOut)
    async def update_category_product(
        category: str,
        sku: str,
        payload: ProductIn,
        _audit: Annotated[FakeAuditCtx, Depends(get_sync_audit_ctx)],
    ) -> ProductOut:
        return ProductOut(
            sku=sku,
            title=payload.title,
            price=payload.price,
            tags=[*payload.tags, category],
            updated_at=BASE_DT,
        )

    @catalog_router.delete("/products/{sku}", response_model=None)
    async def delete_product(
        sku: str,
        principal: Annotated[
            AuthPrincipal, Security(extract_principal, scopes=["catalog:write"])
        ],
    ) -> dict[str, Any]:
        return {"removed_sku": sku, "actor": principal.subject}

    catalog_router.include_router(catalog_categories_router)

    # --- Router 4: Admin -> Analytics (5 routes, 3-level include_router) ---
    admin_router = APIRouter(prefix="/admin")
    analytics_router = APIRouter(prefix="/analytics", tags=["analytics"])

    @analytics_router.get("/summary", response_model=None)
    async def get_analytics_summary(
        _ctx: Annotated[RequestContext, Depends(get_request_context)],
    ) -> dict[str, Any]:
        return ANALYTICS_SUMMARY_DICT

    @analytics_router.get("/metrics", response_model=None)
    async def get_analytics_metrics(
        _ctx: Annotated[RequestContext, Depends(get_request_context)],
    ) -> dict[str, Any]:
        return ANALYTICS_METRICS_LARGE_DICT

    @analytics_router.post("/query", response_model=AnalyticsReportOut)
    async def run_analytics_query(
        payload: AnalyticsQueryIn,
        ctx: Annotated[RequestContext, Depends(get_request_context)],
        _db: Annotated[FakeDBSession, Depends(get_async_db_session)],
    ) -> AnalyticsReportOut:
        points = [
            AnalyticsPoint(
                ts=payload.start_at + datetime.timedelta(minutes=5 * i),
                value=Decimal("10.50") + Decimal(i),
            )
            for i in range(min(payload.buckets, 12))
        ]
        return AnalyticsReportOut(
            metric=payload.metric,
            tenant_id=ctx.tenant_id,
            generated_at=BASE_DT,
            points=points,
        )

    @analytics_router.put("/thresholds/{metric_id}", response_model=None)
    async def update_threshold(
        metric_id: str,
        payload: ThresholdUpdate,
        principal: Annotated[
            AuthPrincipal, Security(extract_principal, scopes=["admin:write"])
        ],
    ) -> dict[str, Any]:
        return {
            "metric_id": metric_id,
            "warn_at": payload.warn_at,
            "crit_at": payload.crit_at,
            "actor": principal.subject,
        }

    @analytics_router.delete("/cache/{region}", response_model=None)
    async def purge_cache(
        region: str,
        principal: Annotated[
            AuthPrincipal, Security(extract_principal, scopes=["admin:write"])
        ],
    ) -> dict[str, Any]:
        return {"purged_region": region, "actor": principal.subject}

    admin_router.include_router(analytics_router)

    # --- Root API v1 router composing all 4 domain routers ---
    api_v1 = APIRouter(prefix="/api/v1")
    api_v1.include_router(users_router)
    api_v1.include_router(orders_router)
    api_v1.include_router(catalog_router)
    api_v1.include_router(admin_router)
    app.include_router(api_v1)

    if with_overrides:
        app.dependency_overrides[_unrelated_dep] = _unrelated_override

    api_route_count = _count_api_routes(app.routes)
    assert api_route_count == 20, f"Expected 20 API routes, got {api_route_count}"
    return app


# ---------------------------------------------------------------------------
# 20-route deterministic mixed traffic manifest
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TrafficCase:
    group: str
    method: str
    url: str
    json_body: dict[str, Any] | None = None


_COMMON_HEADERS: dict[str, str] = {
    "Authorization": "Bearer bench-token-42",
    "X-Tenant-Id": "tenant-acme",
    "Cookie": "pref=compact; tz=UTC; sid=abc123",
}


TRAFFIC_MANIFEST: list[TrafficCase] = [
    # Users (5)
    TrafficCase("users", "GET", "/api/v1/users?limit=5&offset=0"),
    TrafficCase("users", "GET", f"/api/v1/users/{USER_UUID}"),
    TrafficCase(
        "users",
        "POST",
        "/api/v1/users",
        {
            "fullName": "Grace Hopper",
            "email": "grace@example.com",
            "role": "admin",
            "address": {"city": "NYC", "country": "US", "postalCode": "10001"},
        },
    ),
    TrafficCase(
        "users",
        "PUT",
        f"/api/v1/users/{USER_UUID}",
        {"fullName": "Grace M. Hopper", "role": "analyst"},
    ),
    TrafficCase("users", "DELETE", f"/api/v1/users/{USER_UUID}"),
    # Orders (5)
    TrafficCase("orders", "GET", "/api/v1/orders?limit=4&offset=0"),
    TrafficCase("orders", "GET", f"/api/v1/orders/{ORDER_UUID}"),
    TrafficCase(
        "orders",
        "POST",
        "/api/v1/orders",
        {
            "customer_id": str(USER_UUID),
            "currency": "USD",
            "lines": [
                {"sku": "SKU-001", "quantity": 2, "unit_price": "19.95"},
                {"sku": "SKU-002", "quantity": 1, "unit_price": "45.00"},
            ],
        },
    ),
    TrafficCase(
        "orders",
        "PUT",
        f"/api/v1/orders/{ORDER_UUID}/items/1",
        {"sku": "SKU-001", "quantity": 3, "unit_price": "19.95"},
    ),
    TrafficCase("orders", "DELETE", f"/api/v1/orders/{ORDER_UUID}"),
    # Catalog (5)
    TrafficCase("catalog", "GET", "/api/v1/catalog/products?limit=15&offset=0"),
    TrafficCase("catalog", "GET", "/api/v1/catalog/products/SKU-007"),
    TrafficCase(
        "catalog",
        "POST",
        "/api/v1/catalog/products",
        {
            "sku": "SKU-900",
            "title": "NVMe Node",
            "price": "299.50",
            "tags": ["fast", "nvme"],
        },
    ),
    TrafficCase(
        "catalog",
        "PUT",
        "/api/v1/catalog/categories/storage/products/SKU-900",
        {
            "sku": "SKU-900",
            "title": "NVMe Node v2",
            "price": "319.50",
            "tags": ["fast"],
        },
    ),
    TrafficCase("catalog", "DELETE", "/api/v1/catalog/products/SKU-900"),
    # Analytics / Admin (5)
    TrafficCase("analytics", "GET", "/api/v1/admin/analytics/summary"),
    TrafficCase("analytics", "GET", "/api/v1/admin/analytics/metrics"),
    TrafficCase(
        "analytics",
        "POST",
        "/api/v1/admin/analytics/query",
        {
            "metric": "http.req.duration",
            "start_at": "2026-06-01T00:00:00Z",
            "end_at": "2026-06-01T12:00:00Z",
            "buckets": 10,
        },
    ),
    TrafficCase(
        "analytics",
        "PUT",
        "/api/v1/admin/analytics/thresholds/http.errors",
        {"warn_at": "1.50", "crit_at": "5.00"},
    ),
    TrafficCase("analytics", "DELETE", "/api/v1/admin/analytics/cache/eu-central-1"),
]


# ---------------------------------------------------------------------------
# Runner & statistics
# ---------------------------------------------------------------------------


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


def _latency_summary(latencies_ms: list[float]) -> dict[str, Any]:
    return {
        "count": len(latencies_ms),
        "p50_ms": round(_percentile(latencies_ms, 50.0), 3),
        "p95_ms": round(_percentile(latencies_ms, 95.0), 3),
        "p99_ms": round(_percentile(latencies_ms, 99.0), 3),
        "mean_ms": round(statistics.fmean(latencies_ms), 3),
    }


async def _run_batch(
    client: httpx.AsyncClient,
    cases: list[TrafficCase],
    *,
    concurrency: int,
    verify_json: bool,
) -> tuple[float, list[float], dict[str, list[float]]]:
    sem = anyio.Semaphore(concurrency)
    all_latencies_ms: list[float] = []
    by_group: dict[str, list[float]] = {
        "users": [],
        "orders": [],
        "catalog": [],
        "analytics": [],
    }

    async def _execute_one(case: TrafficCase) -> None:
        async with sem:
            t0 = time.perf_counter_ns()
            if case.json_body is not None:
                resp = await client.request(
                    case.method,
                    case.url,
                    headers=_COMMON_HEADERS,
                    json=case.json_body,
                )
            else:
                resp = await client.request(
                    case.method,
                    case.url,
                    headers=_COMMON_HEADERS,
                )
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            assert resp.status_code == 200, (
                f"{case.method} {case.url} failed with {resp.status_code}: {resp.text}"
            )
            if verify_json:
                parsed = resp.json()
                assert parsed is not None
            all_latencies_ms.append(elapsed_ms)
            by_group[case.group].append(elapsed_ms)

    batch_t0 = time.perf_counter()
    async with anyio.create_task_group() as tg:
        for case in cases:
            tg.start_soon(_execute_one, case)
    wall_seconds = time.perf_counter() - batch_t0
    return wall_seconds, all_latencies_ms, by_group


def run_e2e_benchmark(
    *,
    concurrency: int,
    requests_per_round: int,
    warmup_requests: int,
    rounds: int,
    with_overrides: bool,
) -> dict[str, Any]:
    app = build_e2e_app(with_overrides=with_overrides)
    manifest_len = len(TRAFFIC_MANIFEST)
    assert manifest_len == 20

    warmup_plan = [
        TRAFFIC_MANIFEST[i % manifest_len]
        for i in range(max(manifest_len, warmup_requests))
    ]
    round_plan = [TRAFFIC_MANIFEST[i % manifest_len] for i in range(requests_per_round)]

    round_throughputs: list[float] = []
    round_wall_times: list[float] = []
    pooled_latencies_ms: list[float] = []
    pooled_by_group: dict[str, list[float]] = {
        "users": [],
        "orders": [],
        "catalog": [],
        "analytics": [],
    }

    async def _runner() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            # Warmup & 100% behavioral verification across all 20 routes
            await _run_batch(
                client,
                warmup_plan,
                concurrency=concurrency,
                verify_json=True,
            )

            gc.collect()
            for _ in range(rounds):
                wall_s, lats_ms, group_lats = await _run_batch(
                    client,
                    round_plan,
                    concurrency=concurrency,
                    verify_json=False,
                )
                round_wall_times.append(round(wall_s, 4))
                round_throughputs.append(requests_per_round / wall_s)
                pooled_latencies_ms.extend(lats_ms)
                for grp, vals in group_lats.items():
                    pooled_by_group[grp].extend(vals)

    total_t0 = time.perf_counter()
    anyio.run(_runner, backend="asyncio")
    total_wall = time.perf_counter() - total_t0

    overall_throughput_median = round(statistics.median(round_throughputs), 1)
    overall_throughput_mean = round(statistics.fmean(round_throughputs), 1)
    overall_lat = _latency_summary(pooled_latencies_ms)
    groups_summary = {
        grp: _latency_summary(vals) for grp, vals in pooled_by_group.items()
    }

    return {
        "metadata": {
            "timestamp_utc": datetime.datetime.now(datetime.UTC).isoformat(),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "fastapi_version": fastapi.__version__,
            "pydantic_version": pydantic.__version__,
            "starlette_version": starlette.__version__,
            "httpx_version": httpx.__version__,
            "routes": 20,
            "concurrency": concurrency,
            "requests_per_round": requests_per_round,
            "warmup_requests": len(warmup_plan),
            "rounds": rounds,
            "with_overrides": with_overrides,
            "total_wall_seconds": round(total_wall, 2),
        },
        "overall": {
            "throughput_req_per_sec_median": overall_throughput_median,
            "throughput_req_per_sec_mean": overall_throughput_mean,
            "round_throughputs_req_per_sec": [round(t, 1) for t in round_throughputs],
            "round_wall_seconds": round_wall_times,
            **overall_lat,
        },
        "by_group": groups_summary,
    }


def _format_markdown(
    report: dict[str, Any],
    baseline: dict[str, Any] | None = None,
) -> str:
    meta = report["metadata"]
    ov = report["overall"]
    lines = [
        (
            f"# FastAPI E2E 20-Route Benchmark "
            f"(FastAPI {meta['fastapi_version']}, Pydantic {meta['pydantic_version']}, "
            f"Starlette {meta['starlette_version']}, Python {meta['python_version']})"
        ),
        (
            f"Routes: {meta['routes']} | Concurrency: {meta['concurrency']} | "
            f"Requests/round: {meta['requests_per_round']} | Rounds: {meta['rounds']} | "
            f"Overrides: {meta['with_overrides']} | Wall time: {meta['total_wall_seconds']:.2f}s"
        ),
        "",
    ]

    if baseline is not None:

        def _ratio_str(num: float, den: float) -> str:
            return f"{num / den:.2f}x" if den > 0 else "N/A"

        base_ov = baseline["overall"]
        base_rps = float(base_ov["throughput_req_per_sec_median"])
        cur_rps = float(ov["throughput_req_per_sec_median"])
        base_p50 = float(base_ov["p50_ms"])
        base_p95 = float(base_ov["p95_ms"])
        base_p99 = float(base_ov["p99_ms"])
        cur_p50 = float(ov["p50_ms"])
        cur_p95 = float(ov["p95_ms"])
        cur_p99 = float(ov["p99_ms"])
        lines.extend(
            [
                "| Metric | Current | Baseline | Delta / Speedup |",
                "| --- | ---: | ---: | ---: |",
                (
                    f"| **Throughput (req/s, median)** | {cur_rps:,.1f} | "
                    f"{base_rps:,.1f} | **{_ratio_str(cur_rps, base_rps)}** |"
                ),
                (
                    f"| **Latency p50 (ms)** | {cur_p50:.3f} | "
                    f"{base_p50:.3f} | {_ratio_str(base_p50, cur_p50)} |"
                ),
                (
                    f"| **Latency p95 (ms)** | {cur_p95:.3f} | "
                    f"{base_p95:.3f} | {_ratio_str(base_p95, cur_p95)} |"
                ),
                (
                    f"| **Latency p99 (ms)** | {cur_p99:.3f} | "
                    f"{base_p99:.3f} | {_ratio_str(base_p99, cur_p99)} |"
                ),
                "",
            ]
        )
    else:
        lines.extend(
            [
                "| Metric | Value |",
                "| --- | ---: |",
                f"| **Throughput (req/s, median)** | {ov['throughput_req_per_sec_median']:,.1f} |",
                f"| **Throughput (req/s, mean)** | {ov['throughput_req_per_sec_mean']:,.1f} |",
                f"| **Latency p50 (ms)** | {ov['p50_ms']:.3f} |",
                f"| **Latency p95 (ms)** | {ov['p95_ms']:.3f} |",
                f"| **Latency p99 (ms)** | {ov['p99_ms']:.3f} |",
                f"| **Latency mean (ms)** | {ov['mean_ms']:.3f} |",
                "",
            ]
        )

    lines.extend(
        [
            "### Per-Route-Group Breakdown",
            "",
            "| Route Group | Requests | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for grp, stats in report["by_group"].items():
        lines.append(
            f"| `{grp}` | {stats['count']:,} | {stats['p50_ms']:.3f} | "
            f"{stats['p95_ms']:.3f} | {stats['p99_ms']:.3f} | {stats['mean_ms']:.3f} |"
        )
    return "\n".join(lines)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the realistic 20-route E2E FastAPI benchmark via httpx.ASGITransport."
    )
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--requests", type=int, default=400)
    parser.add_argument("--warmup", type=int, default=40)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument(
        "--with-overrides",
        action="store_true",
        help="Attach 1 unrelated dependency override to app.dependency_overrides.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print JSON results to stdout instead of Markdown.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to save JSON benchmark results.",
    )
    parser.add_argument(
        "--compare",
        type=Path,
        default=None,
        help="Optional baseline JSON path to compare throughput and latency against.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.concurrency < 1 or args.requests < 1 or args.rounds < 1:
        raise SystemExit("--concurrency, --requests, and --rounds must be >= 1")

    report = run_e2e_benchmark(
        concurrency=args.concurrency,
        requests_per_round=args.requests,
        warmup_requests=args.warmup,
        rounds=args.rounds,
        with_overrides=args.with_overrides,
    )

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    baseline: dict[str, Any] | None = None
    if args.compare is not None:
        baseline = json.loads(args.compare.read_text(encoding="utf-8"))

    if args.emit_json:
        print(json.dumps(report, indent=2))
    else:
        print(_format_markdown(report, baseline=baseline))
    return 0


if __name__ == "__main__":
    sys.exit(main())
