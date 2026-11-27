"""Real single-worker ``uvicorn`` 200-route production-style FastAPI benchmark & profiler.

Exercises a realistic 200-route FastAPI application over real HTTP/1.1 localhost loopback:
- 8 domain ``APIRouter``s × 25 routes = 200 API routes under 3-level ``include_router``.
- Multi-layer DI: auth ``Security`` scopes -> tenant/pagination context -> async yield DB
  session (with leak tracking) & sync yield audit session.
- 40+ nested Pydantic v2 models (tz-aware ``datetime``, ``UUID``, ``Decimal``, ``Enum``,
  discriminated unions, aliases) plus no-``response_model`` dict/dataclass endpoints.
- 4 realistic workload buckets exercised in mixed concurrent traffic:
  1. ``json_crud_small``: JSON CRUD with Pydantic validation + ``response_model`` + DI
  2. ``json_large_nested``: large nested dict/dataclass/model payloads
  3. ``stream_jsonl``: async & sync JSONL generator endpoints
  4. ``stream_sse_and_raw``: ``EventSourceResponse`` SSE + raw ``StreamingResponse``
- Clean separation of measurement phases:
  - Timed throughput/latency rounds run with ``tracemalloc`` OFF (zero tracking overhead)
    while polling OS process RSS MiB and verifying zero leaked yield sessions.
  - Dedicated lightweight post-timing ``tracemalloc`` pass measures peak MiB & top-10
    allocation hotspots.
  - Optional ``--profile`` pass runs server-side ``cProfile`` printing top-25 ``cumtime``
    and top-15 ``tottime`` hotspots.
- Guaranteed leak-free teardown: ephemeral localhost port, single worker, strict
  ``try/finally`` ``terminate()`` -> ``wait(3)`` -> ``kill()`` -> ``wait()``.

Usage:
    python benchmarks/lab/bench_uvicorn_realistic.py
    python benchmarks/lab/bench_uvicorn_realistic.py --requests 400 --rounds 3 --concurrency 12
    python benchmarks/lab/bench_uvicorn_realistic.py --profile --output benchmarks/lab/uvicorn_baseline.json
    python benchmarks/lab/bench_uvicorn_realistic.py --compare benchmarks/lab/uvicorn_baseline.json
"""

import argparse
import cProfile
import ctypes
import datetime
import gc
import importlib
import io
import json
import math
import os
import platform
import pstats
import socket
import statistics
import subprocess
import sys
import time
import tracemalloc
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import GenericAlias
from typing import Annotated, Any, Literal
from uuid import UUID

import anyio
import fastapi
import httpx
import pydantic
import starlette
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Security
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.security import SecurityScopes
from pydantic import BaseModel, ConfigDict, Field, create_model

# ---------------------------------------------------------------------------
# OS Process RSS Measurement (psutil -> Windows ctypes -> POSIX fallback)
# ---------------------------------------------------------------------------


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def _get_process_rss_mib() -> float:
    try:
        psutil_mod: Any = importlib.import_module("psutil")
        rss_bytes = int(psutil_mod.Process(os.getpid()).memory_info().rss)
        return round(rss_bytes / (1024.0 * 1024.0), 2)
    except Exception:
        pass

    windll: Any = getattr(ctypes, "windll", None)
    if windll is not None:
        try:
            counters = _ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            handle = windll.kernel32.GetCurrentProcess()
            if windll.psapi.GetProcessMemoryInfo(
                handle, ctypes.byref(counters), counters.cb
            ):
                return round(float(counters.WorkingSetSize) / (1024.0 * 1024.0), 2)
        except Exception:
            pass

    proc_statm = Path("/proc/self/statm")
    sysconf_fn: Any = getattr(os, "sysconf", None)
    if proc_statm.exists() and sysconf_fn is not None:
        try:
            parts = proc_statm.read_text(encoding="utf-8").split()
            page_size = int(sysconf_fn("SC_PAGE_SIZE"))
            return round((int(parts[1]) * page_size) / (1024.0 * 1024.0), 2)
        except Exception:
            pass

    return 0.0


# ---------------------------------------------------------------------------
# Domain Models (40+ Pydantic v2 Models + Nested Dataclasses + Fixtures)
# ---------------------------------------------------------------------------

BASE_DT = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=datetime.UTC)
SAMPLE_USER_ID = UUID("11111111-2222-3333-4444-555555555555")
SAMPLE_ORDER_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")


class AccountStatus(Enum):
    ACTIVE = "active"
    SUSPENDED = "suspended"
    PENDING = "pending"


class PriorityLevel(Enum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"


class AddressInfo(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    street: str
    city: str
    country: str
    postal_code: str = Field(alias="postalCode")


class AuditMeta(BaseModel):
    created_by: str
    created_at: datetime.datetime
    revision: int = Field(default=1, ge=1)


class MoneyValue(BaseModel):
    currency: str = Field(default="USD", min_length=3, max_length=3)
    amount: Decimal = Field(ge=0)


class TagPair(BaseModel):
    key: str
    value: str


class CardInstrument(BaseModel):
    kind: Literal["card"] = "card"
    last4: str = Field(min_length=4, max_length=4)
    exp_month: int = Field(ge=1, le=12)


class BankInstrument(BaseModel):
    kind: Literal["bank"] = "bank"
    iban: str
    routing: str


PaymentInstrument = Annotated[
    CardInstrument | BankInstrument, Field(discriminator="kind")
]


class PaginationQuery(BaseModel):
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    status: AccountStatus | None = None


class OrderLineItem(BaseModel):
    sku: str
    quantity: int = Field(ge=1)
    unit_price: Decimal


class OrderCreatePayload(BaseModel):
    customer_id: UUID
    currency: str = "USD"
    priority: PriorityLevel = PriorityLevel.NORMAL
    instrument: PaymentInstrument
    lines: list[OrderLineItem]


class OrderResponse(BaseModel):
    order_id: UUID
    customer_id: UUID
    status: AccountStatus
    currency: str
    priority: PriorityLevel
    total_amount: Decimal
    instrument: PaymentInstrument
    lines: list[OrderLineItem]
    audit: AuditMeta


class UserCreatePayload(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    full_name: str = Field(alias="fullName")
    email: str
    address: AddressInfo
    tags: list[TagPair] = Field(default_factory=list)


class UserResponse(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    user_id: UUID = Field(alias="userId")
    full_name: str = Field(alias="fullName")
    email: str
    status: AccountStatus
    tenant_id: str = Field(alias="tenantId")
    address: AddressInfo
    audit: AuditMeta


class StreamEventItem(BaseModel):
    seq: int
    channel: str
    severity: PriorityLevel
    recorded_at: datetime.datetime
    value: Decimal


@dataclass
class CatalogPriceDC:
    currency: str
    amount: Decimal
    updated_at: datetime.datetime


@dataclass
class CatalogItemDC:
    sku: str
    title: str
    in_stock: bool
    category: str
    price: CatalogPriceDC
    tags: list[str]


SAMPLE_ADDRESS = AddressInfo(
    street="100 Main St", city="Berlin", country="DE", postal_code="10115"
)
SAMPLE_AUDIT = AuditMeta(created_by="system", created_at=BASE_DT, revision=3)
SAMPLE_CARD = CardInstrument(last4="4242", exp_month=12)

SAMPLE_ORDERS: list[OrderResponse] = [
    OrderResponse(
        order_id=UUID(int=300 + i),
        customer_id=SAMPLE_USER_ID,
        status=AccountStatus.ACTIVE,
        currency="USD",
        priority=PriorityLevel.HIGH if i % 3 == 0 else PriorityLevel.NORMAL,
        total_amount=Decimal("99.50") + Decimal(i * 10),
        instrument=SAMPLE_CARD,
        lines=[
            OrderLineItem(sku=f"SKU-{i}-1", quantity=2, unit_price=Decimal("24.75")),
            OrderLineItem(sku=f"SKU-{i}-2", quantity=1, unit_price=Decimal("50.00")),
        ],
        audit=SAMPLE_AUDIT,
    )
    for i in range(15)
]

SAMPLE_CATALOG_DC: list[CatalogItemDC] = [
    CatalogItemDC(
        sku=f"CAT-{i:03d}",
        title=f"Cloud Appliance {i}",
        in_stock=i % 4 != 0,
        category="compute" if i % 2 == 0 else "storage",
        price=CatalogPriceDC(
            currency="USD",
            amount=Decimal("49.99") + Decimal(i * 3),
            updated_at=BASE_DT + datetime.timedelta(hours=i),
        ),
        tags=[f"tier-{i % 4}", "prod"],
    )
    for i in range(20)
]

LARGE_REPORT_DICT: dict[str, Any] = {
    "tenant": "tenant-prod",
    "generated_at": BASE_DT,
    "summary": {
        "total_events": 250_000,
        "error_rate": Decimal("0.0012"),
        "active_nodes": 64,
    },
    "series": [
        {
            "metric": f"api.latency.s{i}",
            "tags": {"region": f"r-{i % 5}", "tier": f"t-{i % 3}", "prod": True},
            "samples": [round(5.0 + (i + j) * 0.4, 2) for j in range(12)],
        }
        for i in range(50)
    ],
}

STREAM_EVENTS: list[StreamEventItem] = [
    StreamEventItem(
        seq=i,
        channel="telemetry",
        severity=PriorityLevel.HIGH if i % 4 == 0 else PriorityLevel.NORMAL,
        recorded_at=BASE_DT + datetime.timedelta(seconds=i),
        value=Decimal("12.50") + Decimal(i),
    )
    for i in range(12)
]

STREAM_DICTS: list[dict[str, Any]] = [
    {
        "seq": i,
        "channel": "sync-jsonl",
        "ts": BASE_DT + datetime.timedelta(seconds=i),
        "val": round(i * 1.75, 2),
        "ok": True,
    }
    for i in range(12)
]


def _build_domain_extra_models() -> list[tuple[type[BaseModel], type[BaseModel]]]:
    """Create 16 additional domain In/Out model pairs (32 models -> 45+ total)."""
    pairs: list[tuple[type[BaseModel], type[BaseModel]]] = []
    for idx in range(16):
        in_cls = create_model(
            f"ServiceEntity{idx:02d}In",
            __config__=ConfigDict(populate_by_name=True),
            name=(str, Field(alias="displayName")),
            status=(AccountStatus, AccountStatus.ACTIVE),
            money=(MoneyValue, ...),
            instrument=(PaymentInstrument, ...),
            tags=(list[TagPair], Field(default_factory=list)),
        )
        out_cls = create_model(
            f"ServiceEntity{idx:02d}Out",
            __config__=ConfigDict(populate_by_name=True),
            entity_id=(UUID, Field(alias="entityId")),
            name=(str, Field(alias="displayName")),
            status=(AccountStatus, ...),
            money=(MoneyValue, ...),
            audit=(AuditMeta, ...),
        )
        pairs.append((in_cls, out_cls))
    return pairs


DOMAIN_EXTRA_MODELS = _build_domain_extra_models()


# ---------------------------------------------------------------------------
# Multi-Layer DI & Server Observability State
# ---------------------------------------------------------------------------


@dataclass
class AuthPrincipal:
    subject: str
    scopes: tuple[str, ...]


@dataclass
class RequestContext:
    tenant_id: str
    principal: AuthPrincipal
    pagination: PaginationQuery


@dataclass
class MockDBSession:
    session_id: int
    tenant_id: str
    active: bool = True


@dataclass
class MockAuditSession:
    actor: str
    closed: bool = False


class ServerTracker:
    def __init__(self) -> None:
        self.session_seq = 0
        self.open_sessions = 0
        self.total_sessions = 0
        self.open_audits = 0
        self.profiler: cProfile.Profile | None = None
        self.tm_start_snap: tracemalloc.Snapshot | None = None
        self.tm_mid_snap: tracemalloc.Snapshot | None = None


def _format_snapshot_diff(
    newer: tracemalloc.Snapshot,
    older: tracemalloc.Snapshot,
    *,
    limit: int = 10,
) -> tuple[list[dict[str, Any]], float, int]:
    all_diffs = newer.compare_to(older, "lineno")
    net_size_diff_kib = round(sum(stat.size_diff for stat in all_diffs) / 1024.0, 2)
    net_count_diff = sum(stat.count_diff for stat in all_diffs)
    top_rows = [
        {
            "location": str(stat.traceback[0]) if stat.traceback else "unknown",
            "size_diff_kib": round(stat.size_diff / 1024.0, 2),
            "size_kib": round(stat.size / 1024.0, 2),
            "count_diff": stat.count_diff,
            "count": stat.count,
        }
        for stat in all_diffs[:limit]
    ]
    return top_rows, net_size_diff_kib, net_count_diff


def _count_api_routes(routes: list[Any]) -> int:
    return sum(
        1
        for rc in iter_route_contexts(routes)
        if isinstance(rc.original_route, APIRoute)
    )


def build_realistic_app() -> FastAPI:
    app = FastAPI(
        title="FastAPI 200-Route Realistic Uvicorn Benchmark", version="1.0.0"
    )
    tracker = ServerTracker()

    async def extract_auth_principal(
        security_scopes: SecurityScopes,
        authorization: Annotated[str | None, Header()] = None,
    ) -> AuthPrincipal:
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing bearer token")
        token = authorization.removeprefix("Bearer ").strip()
        if not token:
            raise HTTPException(status_code=401, detail="Empty bearer token")
        return AuthPrincipal(
            subject=f"user:{token}",
            scopes=tuple(security_scopes.scopes),
        )

    async def get_request_ctx(
        principal: Annotated[AuthPrincipal, Security(extract_auth_principal)],
        pagination: Annotated[PaginationQuery, Query()],
        x_tenant_id: Annotated[str, Header()] = "tenant-prod",
    ) -> RequestContext:
        return RequestContext(
            tenant_id=x_tenant_id,
            principal=principal,
            pagination=pagination,
        )

    async def get_db_session(
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
    ) -> AsyncIterator[MockDBSession]:
        tracker.session_seq += 1
        tracker.open_sessions += 1
        tracker.total_sessions += 1
        session = MockDBSession(session_id=tracker.session_seq, tenant_id=ctx.tenant_id)
        try:
            yield session
        finally:
            session.active = False
            tracker.open_sessions -= 1

    def get_sync_audit_session(
        principal: Annotated[AuthPrincipal, Security(extract_auth_principal)],
    ) -> Iterator[MockAuditSession]:
        tracker.open_audits += 1
        audit = MockAuditSession(actor=principal.subject)
        try:
            yield audit
        finally:
            audit.closed = True
            tracker.open_audits -= 1

    def _fill_domain_routes(
        router: APIRouter,
        domain_name: str,
        model_pair_start: int,
        count: int,
    ) -> None:
        for i in range(count):
            in_cls, out_cls = DOMAIN_EXTRA_MODELS[
                (model_pair_start + i) % len(DOMAIN_EXTRA_MODELS)
            ]
            list_out_cls: Any = GenericAlias(list, (out_cls,))
            variant = i % 4
            if variant == 0:

                async def _get_list(
                    ctx: Annotated[RequestContext, Depends(get_request_ctx)],
                    _db: Annotated[MockDBSession, Depends(get_db_session)],
                ) -> list[Any]:
                    _ = (ctx, _db)
                    return []

                _get_list.__name__ = f"{domain_name}_list_{i}"
                router.add_api_route(
                    f"/r{i}",
                    _get_list,
                    methods=["GET"],
                    response_model=list_out_cls,
                )
            elif variant == 1:

                async def _get_one(
                    item_id: UUID,
                    ctx: Annotated[RequestContext, Depends(get_request_ctx)],
                    _db: Annotated[MockDBSession, Depends(get_db_session)],
                ) -> dict[str, Any]:
                    return {
                        "id": str(item_id),
                        "tenant": ctx.tenant_id,
                        "domain": domain_name,
                    }

                _get_one.__name__ = f"{domain_name}_get_{i}"
                router.add_api_route(
                    f"/r{i}/{{item_id}}",
                    _get_one,
                    methods=["GET"],
                    response_model=None,
                )
            elif variant == 2:

                async def _create_one(
                    payload: Any,
                    ctx: Annotated[RequestContext, Depends(get_request_ctx)],
                    _db: Annotated[MockDBSession, Depends(get_db_session)],
                ) -> dict[str, Any]:
                    return {
                        "created": True,
                        "tenant": ctx.tenant_id,
                        "name": payload.name,
                    }

                _create_one.__annotations__["payload"] = in_cls
                _create_one.__name__ = f"{domain_name}_post_{i}"
                router.add_api_route(
                    f"/r{i}",
                    _create_one,
                    methods=["POST"],
                    response_model=None,
                )
            else:

                async def _delete_one(
                    item_id: UUID,
                    principal: Annotated[
                        AuthPrincipal,
                        Security(extract_auth_principal, scopes=["write"]),
                    ],
                ) -> dict[str, Any]:
                    return {"deleted": str(item_id), "actor": principal.subject}

                _delete_one.__name__ = f"{domain_name}_delete_{i}"
                router.add_api_route(
                    f"/r{i}/{{item_id}}",
                    _delete_one,
                    methods=["DELETE"],
                    response_model=None,
                )

    # --- Group 1: /core (users: 25, notifications: 25) ---
    users_router = APIRouter(prefix="/users", tags=["users"])

    @users_router.get("/item/{user_id}", response_model=UserResponse)
    async def get_user(
        user_id: UUID,
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> UserResponse:
        return UserResponse(
            user_id=user_id,
            full_name="Ada Lovelace",
            email="ada@example.com",
            status=AccountStatus.ACTIVE,
            tenant_id=ctx.tenant_id,
            address=SAMPLE_ADDRESS,
            audit=SAMPLE_AUDIT,
        )

    @users_router.post("/item", response_model=UserResponse)
    async def create_user(
        payload: UserCreatePayload,
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> UserResponse:
        return UserResponse(
            user_id=SAMPLE_USER_ID,
            full_name=payload.full_name,
            email=payload.email,
            status=AccountStatus.ACTIVE,
            tenant_id=ctx.tenant_id,
            address=payload.address,
            audit=SAMPLE_AUDIT,
        )

    @users_router.put("/item/{user_id}", response_model=UserResponse)
    async def update_user(
        user_id: UUID,
        payload: UserCreatePayload,
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _audit: Annotated[MockAuditSession, Depends(get_sync_audit_session)],
    ) -> UserResponse:
        return UserResponse(
            user_id=user_id,
            full_name=payload.full_name,
            email=payload.email,
            status=AccountStatus.ACTIVE,
            tenant_id=ctx.tenant_id,
            address=payload.address,
            audit=SAMPLE_AUDIT,
        )

    _fill_domain_routes(users_router, "users", 0, 22)

    notifications_router = APIRouter(prefix="/notifications", tags=["notifications"])
    _fill_domain_routes(notifications_router, "notifications", 2, 25)

    core_group = APIRouter(prefix="/core")
    core_group.include_router(users_router)
    core_group.include_router(notifications_router)

    # --- Group 2: /commerce (orders: 25, catalog: 25) ---
    orders_router = APIRouter(prefix="/orders", tags=["orders"])

    @orders_router.get("/list", response_model=list[OrderResponse])
    async def list_orders(
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> list[OrderResponse]:
        return SAMPLE_ORDERS[
            ctx.pagination.offset : ctx.pagination.offset + ctx.pagination.limit
        ]

    @orders_router.post("/item", response_model=OrderResponse)
    async def create_order(
        payload: OrderCreatePayload,
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> OrderResponse:
        total = sum(
            (line.unit_price * line.quantity for line in payload.lines),
            Decimal("0"),
        )
        return OrderResponse(
            order_id=SAMPLE_ORDER_ID,
            customer_id=payload.customer_id,
            status=AccountStatus.PENDING,
            currency=payload.currency,
            priority=payload.priority,
            total_amount=total,
            instrument=payload.instrument,
            lines=payload.lines,
            audit=SAMPLE_AUDIT,
        )

    _fill_domain_routes(orders_router, "orders", 4, 23)

    catalog_router = APIRouter(prefix="/catalog", tags=["catalog"])

    @catalog_router.get("/products-dc", response_model=None)
    async def list_catalog_dc(
        ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> list[CatalogItemDC]:
        return SAMPLE_CATALOG_DC[
            ctx.pagination.offset : ctx.pagination.offset + ctx.pagination.limit
        ]

    _fill_domain_routes(catalog_router, "catalog", 6, 24)

    commerce_group = APIRouter(prefix="/commerce")
    commerce_group.include_router(orders_router)
    commerce_group.include_router(catalog_router)

    # --- Group 3: /finance (billing: 25, inventory: 25) ---
    billing_router = APIRouter(prefix="/billing", tags=["billing"])
    _fill_domain_routes(billing_router, "billing", 8, 25)

    inventory_router = APIRouter(prefix="/inventory", tags=["inventory"])
    _fill_domain_routes(inventory_router, "inventory", 10, 25)

    finance_group = APIRouter(prefix="/finance")
    finance_group.include_router(billing_router)
    finance_group.include_router(inventory_router)

    # --- Group 4: /data (reports: 25, streams: 25) ---
    reports_router = APIRouter(prefix="/reports", tags=["reports"])

    @reports_router.get("/large-dict", response_model=None)
    async def get_large_report(
        _ctx: Annotated[RequestContext, Depends(get_request_ctx)],
        _db: Annotated[MockDBSession, Depends(get_db_session)],
    ) -> dict[str, Any]:
        return LARGE_REPORT_DICT

    _fill_domain_routes(reports_router, "reports", 12, 24)

    streams_router = APIRouter(prefix="/streams", tags=["streams"])

    @streams_router.get("/jsonl-async")
    async def stream_jsonl_async(
        _db: Annotated[MockDBSession, Depends(get_db_session, scope="request")],
    ) -> AsyncIterator[StreamEventItem]:
        for item in STREAM_EVENTS:
            yield item

    @streams_router.get("/jsonl-sync")
    def stream_jsonl_sync(
        _db: Annotated[MockDBSession, Depends(get_db_session, scope="request")],
    ) -> Iterator[dict[str, Any]]:
        yield from STREAM_DICTS

    @streams_router.get("/sse-events", response_class=EventSourceResponse)
    async def stream_sse_events(
        _db: Annotated[MockDBSession, Depends(get_db_session, scope="request")],
    ) -> AsyncIterator[StreamEventItem]:
        for item in STREAM_EVENTS[:10]:
            yield item

    @streams_router.get("/raw-chunks", response_class=StreamingResponse)
    async def stream_raw_chunks(
        _db: Annotated[MockDBSession, Depends(get_db_session, scope="request")],
    ) -> AsyncIterator[bytes]:
        for i in range(10):
            yield f'{{"chunk":{i},"status":"ok"}}\n'.encode()

    _fill_domain_routes(streams_router, "streams", 14, 21)

    data_group = APIRouter(prefix="/data")
    data_group.include_router(reports_router)
    data_group.include_router(streams_router)

    # Compose 3-level API v1 tree -> verify exactly 200 API routes
    api_v1 = APIRouter(prefix="/api/v1")
    api_v1.include_router(core_group)
    api_v1.include_router(commerce_group)
    api_v1.include_router(finance_group)
    api_v1.include_router(data_group)

    api_route_count = _count_api_routes(api_v1.routes)
    assert api_route_count == 200, f"Expected 200 API routes, got {api_route_count}"

    # Register internal /_bench/* control routes directly on app BEFORE api_v1 so
    # health/memory polling matches first and NEVER warms up api_v1's nested
    # _IncludedRouter caches before the cold first-request measurements.
    @app.get("/_bench/health", include_in_schema=False)
    async def bench_health() -> dict[str, Any]:
        return {"ok": True, "api_routes": api_route_count, "pid": os.getpid()}

    @app.get("/_bench/mem", include_in_schema=False)
    async def bench_mem() -> dict[str, Any]:
        return {
            "rss_mib": _get_process_rss_mib(),
            "open_sessions": tracker.open_sessions,
            "total_sessions": tracker.total_sessions,
            "open_audits": tracker.open_audits,
        }

    @app.post("/_bench/gc", include_in_schema=False)
    async def bench_gc() -> dict[str, Any]:
        gc.collect()
        return {
            "rss_mib": _get_process_rss_mib(),
            "open_sessions": tracker.open_sessions,
            "total_sessions": tracker.total_sessions,
            "open_audits": tracker.open_audits,
            "gc_objects": len(gc.get_objects()),
        }

    @app.post("/_bench/tracemalloc/start", include_in_schema=False)
    async def bench_tm_start() -> dict[str, bool]:
        gc.collect()
        if tracemalloc.is_tracing():
            tracemalloc.stop()
        tracemalloc.start(10)
        gc.collect()
        tracker.tm_start_snap = tracemalloc.take_snapshot()
        tracker.tm_mid_snap = None
        return {"started": True}

    @app.post("/_bench/tracemalloc/mark", include_in_schema=False)
    async def bench_tm_mark() -> dict[str, bool]:
        if not tracemalloc.is_tracing():
            return {"marked": False}
        gc.collect()
        tracker.tm_mid_snap = tracemalloc.take_snapshot()
        return {"marked": True}

    @app.post("/_bench/tracemalloc/stop", include_in_schema=False)
    async def bench_tm_stop() -> dict[str, Any]:
        if not tracemalloc.is_tracing():
            tracker.tm_start_snap = None
            tracker.tm_mid_snap = None
            return {
                "current_mib": 0.0,
                "peak_mib": 0.0,
                "top_allocations": [],
                "mid_vs_start_net_kib": 0.0,
                "mid_vs_start_net_count": 0,
                "mid_vs_start": [],
                "end_vs_mid_net_kib": 0.0,
                "end_vs_mid_net_count": 0,
                "end_vs_mid": [],
            }
        gc.collect()
        current_b, peak_b = tracemalloc.get_traced_memory()
        end_snap = tracemalloc.take_snapshot()
        tracemalloc.stop()

        start_snap = tracker.tm_start_snap
        mid_snap = tracker.tm_mid_snap
        tracker.tm_start_snap = None
        tracker.tm_mid_snap = None

        top_stats = end_snap.statistics("lineno")[:10]
        top_allocs = [
            {
                "location": str(stat.traceback[0]) if stat.traceback else "unknown",
                "size_kib": round(stat.size / 1024.0, 2),
                "count": stat.count,
            }
            for stat in top_stats
        ]

        mid_vs_start: list[dict[str, Any]] = []
        mid_vs_start_net_kib = 0.0
        mid_vs_start_net_count = 0
        if start_snap is not None and mid_snap is not None:
            (
                mid_vs_start,
                mid_vs_start_net_kib,
                mid_vs_start_net_count,
            ) = _format_snapshot_diff(mid_snap, start_snap)

        end_vs_mid: list[dict[str, Any]] = []
        end_vs_mid_net_kib = 0.0
        end_vs_mid_net_count = 0
        if mid_snap is not None:
            (
                end_vs_mid,
                end_vs_mid_net_kib,
                end_vs_mid_net_count,
            ) = _format_snapshot_diff(end_snap, mid_snap)

        return {
            "current_mib": round(current_b / (1024.0 * 1024.0), 3),
            "peak_mib": round(peak_b / (1024.0 * 1024.0), 3),
            "top_allocations": top_allocs,
            "mid_vs_start_net_kib": mid_vs_start_net_kib,
            "mid_vs_start_net_count": mid_vs_start_net_count,
            "mid_vs_start": mid_vs_start,
            "end_vs_mid_net_kib": end_vs_mid_net_kib,
            "end_vs_mid_net_count": end_vs_mid_net_count,
            "end_vs_mid": end_vs_mid,
        }

    @app.post("/_bench/profile/start", include_in_schema=False)
    async def bench_profile_start() -> dict[str, bool]:
        gc.collect()
        tracker.profiler = cProfile.Profile()
        tracker.profiler.enable()
        return {"started": True}

    @app.post("/_bench/profile/stop", include_in_schema=False)
    async def bench_profile_stop() -> dict[str, str]:
        if tracker.profiler is None:
            return {"cumtime": "", "tottime": ""}
        tracker.profiler.disable()
        buf_cum = io.StringIO()
        pstats.Stats(tracker.profiler, stream=buf_cum).strip_dirs().sort_stats(
            "cumtime"
        ).print_stats(25)
        buf_tot = io.StringIO()
        pstats.Stats(tracker.profiler, stream=buf_tot).strip_dirs().sort_stats(
            "tottime"
        ).print_stats(15)
        tracker.profiler = None
        return {
            "cumtime": buf_cum.getvalue(),
            "tottime": buf_tot.getvalue(),
        }

    app.include_router(api_v1)
    return app


# ---------------------------------------------------------------------------
# Realistic Mixed Workload Manifest (4 Buckets)
# ---------------------------------------------------------------------------


WORKLOAD_BUCKETS: tuple[str, ...] = (
    "json_crud_small",
    "json_large_nested",
    "stream_jsonl",
    "stream_sse_and_raw",
)
PROFILE_BUCKET_CHOICES: tuple[str, ...] = ("all", "worst", *WORKLOAD_BUCKETS)


@dataclass(frozen=True)
class WorkloadRequest:
    bucket: str
    method: str
    path: str
    json_body: dict[str, Any] | None = None
    is_stream: bool = False


_REQ_HEADERS: dict[str, str] = {
    "Authorization": "Bearer uvicorn-bench-tok",
    "X-Tenant-Id": "tenant-prod",
    "Cookie": "sid=xyz; theme=dark; locale=en",
}

WORKLOAD_MANIFEST: list[WorkloadRequest] = [
    # Bucket 1: json_crud_small (6 entries -> 50% of mixed traffic)
    WorkloadRequest(
        "json_crud_small", "GET", f"/api/v1/core/users/item/{SAMPLE_USER_ID}"
    ),
    WorkloadRequest(
        "json_crud_small",
        "POST",
        "/api/v1/core/users/item",
        {
            "fullName": "Grace Hopper",
            "email": "grace@example.com",
            "address": {
                "street": "1 Compiler Way",
                "city": "NYC",
                "country": "US",
                "postalCode": "10001",
            },
            "tags": [{"key": "team", "value": "core"}],
        },
    ),
    WorkloadRequest(
        "json_crud_small",
        "PUT",
        f"/api/v1/core/users/item/{SAMPLE_USER_ID}",
        {
            "fullName": "Grace M. Hopper",
            "email": "grace@example.com",
            "address": {
                "street": "1 Compiler Way",
                "city": "NYC",
                "country": "US",
                "postalCode": "10001",
            },
            "tags": [{"key": "team", "value": "core"}],
        },
    ),
    WorkloadRequest(
        "json_crud_small",
        "POST",
        "/api/v1/commerce/orders/item",
        {
            "customer_id": str(SAMPLE_USER_ID),
            "currency": "USD",
            "priority": "high",
            "instrument": {"kind": "card", "last4": "4242", "exp_month": 12},
            "lines": [
                {"sku": "SKU-1", "quantity": 2, "unit_price": "19.95"},
                {"sku": "SKU-2", "quantity": 1, "unit_price": "45.00"},
            ],
        },
    ),
    WorkloadRequest(
        "json_crud_small", "GET", f"/api/v1/finance/billing/r1/{SAMPLE_ORDER_ID}"
    ),
    WorkloadRequest(
        "json_crud_small", "DELETE", f"/api/v1/finance/inventory/r3/{SAMPLE_ORDER_ID}"
    ),
    # Bucket 2: json_large_nested (3 entries -> 25% of mixed traffic)
    WorkloadRequest("json_large_nested", "GET", "/api/v1/data/reports/large-dict"),
    WorkloadRequest(
        "json_large_nested", "GET", "/api/v1/commerce/catalog/products-dc?limit=20"
    ),
    WorkloadRequest(
        "json_large_nested", "GET", "/api/v1/commerce/orders/list?limit=15"
    ),
    # Bucket 3: stream_jsonl (2 entries)
    WorkloadRequest(
        "stream_jsonl", "GET", "/api/v1/data/streams/jsonl-async", is_stream=True
    ),
    WorkloadRequest(
        "stream_jsonl", "GET", "/api/v1/data/streams/jsonl-sync", is_stream=True
    ),
    # Bucket 4: stream_sse_and_raw (2 entries)
    WorkloadRequest(
        "stream_sse_and_raw", "GET", "/api/v1/data/streams/sse-events", is_stream=True
    ),
    WorkloadRequest(
        "stream_sse_and_raw", "GET", "/api/v1/data/streams/raw-chunks", is_stream=True
    ),
]


# ---------------------------------------------------------------------------
# Client Driver & Subprocess Management
# ---------------------------------------------------------------------------


def _pick_ephemeral_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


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


def _summarize_latencies(latencies_ms: list[float]) -> dict[str, Any]:
    return {
        "count": len(latencies_ms),
        "p50_ms": round(_percentile(latencies_ms, 50.0), 3),
        "p95_ms": round(_percentile(latencies_ms, 95.0), 3),
        "p99_ms": round(_percentile(latencies_ms, 99.0), 3),
        "mean_ms": round(statistics.fmean(latencies_ms), 3),
    }


def _ratio_str(num: float, den: float) -> str:
    return f"{num / den:.2f}x" if den > 0 else "N/A"


def _linear_slope(xs: list[float], ys: list[float]) -> float:
    n = len(xs)
    if n < 2:
        return 0.0
    mean_x = statistics.fmean(xs)
    mean_y = statistics.fmean(ys)
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 0.0:
        return 0.0
    numer = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys, strict=True))
    return numer / denom


async def _measure_cold_first_requests(
    client: httpx.AsyncClient,
) -> dict[str, float]:
    """Send 1 cold first request per bucket + /openapi.json + /docs BEFORE warmup."""
    cold_targets: list[tuple[str, str, bool]] = [
        ("json_crud_small", f"/api/v1/core/users/item/{SAMPLE_USER_ID}", False),
        ("json_large_nested", "/api/v1/data/reports/large-dict", False),
        ("stream_jsonl", "/api/v1/data/streams/jsonl-async", True),
        ("stream_sse_and_raw", "/api/v1/data/streams/sse-events", True),
        ("openapi_json", "/openapi.json", False),
        ("docs_html", "/docs", True),
    ]
    timings_ms: dict[str, float] = {}
    for label, path, is_raw in cold_targets:
        t0 = time.perf_counter_ns()
        resp = await client.get(path, headers=_REQ_HEADERS)
        body = resp.content
        elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
        assert resp.status_code == 200, (
            f"Cold request {label} ({path}) failed with {resp.status_code}: {body[:200]!r}"
        )
        if label == "openapi_json":
            schema = json.loads(body)
            assert str(schema.get("openapi", "")).startswith("3.1.")
            assert len(schema.get("paths", {})) > 0
        elif label == "docs_html":
            assert b"openapi.json" in body
        elif is_raw:
            assert len(body) > 20
        else:
            assert json.loads(body) is not None
        timings_ms[label] = round(elapsed_ms, 3)
    return timings_ms


async def _run_memory_soak(
    client: httpx.AsyncClient,
    *,
    concurrency: int,
    soak_seconds: float,
    sample_interval_s: float,
) -> dict[str, Any]:
    """Run steady-state mixed traffic soak and measure post-GC RSS & object delta."""
    soak_start = (await client.post("/_bench/gc")).json()
    assert soak_start["open_sessions"] == 0, f"Leaked sessions pre-soak: {soak_start}"
    assert soak_start["open_audits"] == 0, f"Leaked audits pre-soak: {soak_start}"

    manifest_len = len(WORKLOAD_MANIFEST)
    completed = 0
    next_idx = 0
    soak_t0 = time.perf_counter()
    deadline = soak_t0 + soak_seconds
    timeline: list[dict[str, Any]] = [
        {
            "elapsed_s": 0.0,
            "requests_completed": 0,
            "rss_mib": float(soak_start["rss_mib"]),
            "open_sessions": int(soak_start["open_sessions"]),
        }
    ]
    stop_sampler = anyio.Event()

    async def _worker() -> None:
        nonlocal completed, next_idx
        while time.perf_counter() < deadline:
            req = WORKLOAD_MANIFEST[next_idx % manifest_len]
            next_idx += 1
            if req.json_body is not None:
                resp = await client.request(
                    req.method,
                    req.path,
                    headers=_REQ_HEADERS,
                    json=req.json_body,
                )
            else:
                resp = await client.request(
                    req.method,
                    req.path,
                    headers=_REQ_HEADERS,
                )
            _ = resp.content
            assert resp.status_code == 200, (
                f"Soak {req.method} {req.path} returned {resp.status_code}"
            )
            completed += 1

    async def _sampler() -> None:
        next_sample = soak_t0 + sample_interval_s
        while not stop_sampler.is_set():
            remaining = next_sample - time.perf_counter()
            if remaining > 0:
                with anyio.move_on_after(remaining):
                    await stop_sampler.wait()
                if stop_sampler.is_set():
                    break
            now = time.perf_counter()
            mem_now = (await client.get("/_bench/mem")).json()
            timeline.append(
                {
                    "elapsed_s": round(now - soak_t0, 2),
                    "requests_completed": completed,
                    "rss_mib": float(mem_now["rss_mib"]),
                    "open_sessions": int(mem_now["open_sessions"]),
                }
            )
            next_sample += sample_interval_s

    async with anyio.create_task_group() as tg:
        tg.start_soon(_sampler)
        async with anyio.create_task_group() as worker_tg:
            for _ in range(concurrency):
                worker_tg.start_soon(_worker)
        stop_sampler.set()

    actual_elapsed_s = time.perf_counter() - soak_t0
    soak_end = (await client.post("/_bench/gc")).json()
    assert soak_end["open_sessions"] == 0, f"Leaked sessions post-soak: {soak_end}"
    assert soak_end["open_audits"] == 0, f"Leaked audits post-soak: {soak_end}"

    timeline.append(
        {
            "elapsed_s": round(actual_elapsed_s, 2),
            "requests_completed": completed,
            "rss_mib": float(soak_end["rss_mib"]),
            "open_sessions": int(soak_end["open_sessions"]),
            "post_gc": True,
        }
    )

    xs_min = [float(pt["elapsed_s"]) / 60.0 for pt in timeline]
    ys_mib = [float(pt["rss_mib"]) for pt in timeline]
    slope_mib_per_min = _linear_slope(xs_min, ys_mib)

    rss_start = float(soak_start["rss_mib"])
    rss_end = float(soak_end["rss_mib"])
    objs_start = int(soak_start["gc_objects"])
    objs_end = int(soak_end["gc_objects"])

    return {
        "soak_seconds_target": soak_seconds,
        "soak_seconds_actual": round(actual_elapsed_s, 2),
        "sample_interval_s": sample_interval_s,
        "soak_requests_completed": completed,
        "soak_rss_start_mib": rss_start,
        "soak_rss_end_mib": rss_end,
        "soak_rss_delta_mib": round(rss_end - rss_start, 3),
        "soak_rss_slope_mib_per_min": round(slope_mib_per_min, 4),
        "soak_gc_objects_start": objs_start,
        "soak_gc_objects_end": objs_end,
        "soak_gc_objects_delta": objs_end - objs_start,
        "open_sessions_end": int(soak_end["open_sessions"]),
        "open_audits_end": int(soak_end["open_audits"]),
        "timeline": timeline,
    }


async def _wait_for_server(
    client: httpx.AsyncClient,
    proc: subprocess.Popen[bytes],
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        if proc.poll() is not None:
            stderr_out = (
                proc.stderr.read().decode("utf-8", errors="replace")
                if proc.stderr is not None
                else ""
            )
            raise RuntimeError(
                f"uvicorn subprocess exited prematurely (rc={proc.returncode}):\n{stderr_out}"
            )
        try:
            resp = await client.get("/_bench/health")
            if resp.status_code == 200:
                data: dict[str, Any] = resp.json()
                assert data.get("ok") is True
                assert data.get("api_routes") == 200
                return data
        except httpx.HTTPError:
            pass
        await anyio.sleep(0.05)
    raise TimeoutError(f"uvicorn server did not become healthy within {timeout_s}s")


async def _run_http_batch(
    client: httpx.AsyncClient,
    plan: list[WorkloadRequest],
    *,
    concurrency: int,
    verify_payloads: bool,
) -> tuple[float, list[float], dict[str, list[float]]]:
    sem = anyio.Semaphore(concurrency)
    all_latencies_ms: list[float] = []
    by_bucket: dict[str, list[float]] = {
        "json_crud_small": [],
        "json_large_nested": [],
        "stream_jsonl": [],
        "stream_sse_and_raw": [],
    }

    async def _one(req: WorkloadRequest) -> None:
        async with sem:
            t0 = time.perf_counter_ns()
            if req.json_body is not None:
                resp = await client.request(
                    req.method,
                    req.path,
                    headers=_REQ_HEADERS,
                    json=req.json_body,
                )
            else:
                resp = await client.request(
                    req.method,
                    req.path,
                    headers=_REQ_HEADERS,
                )
            body = resp.content
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            assert resp.status_code == 200, (
                f"{req.method} {req.path} returned {resp.status_code}: {body[:200]!r}"
            )
            if verify_payloads:
                if req.is_stream:
                    assert len(body) > 20, f"Empty stream payload on {req.path}"
                else:
                    assert json.loads(body) is not None
            all_latencies_ms.append(elapsed_ms)
            by_bucket[req.bucket].append(elapsed_ms)

    t_batch = time.perf_counter()
    async with anyio.create_task_group() as tg:
        for item in plan:
            tg.start_soon(_one, item)
    return time.perf_counter() - t_batch, all_latencies_ms, by_bucket


def _terminate_process(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3.0)
    if proc.stderr is not None:
        proc.stderr.close()


def run_uvicorn_benchmark(
    *,
    concurrency: int,
    requests_per_round: int,
    warmup_requests: int,
    rounds: int,
    run_tracemalloc: bool,
    mem_requests: int,
    run_profile: bool,
    profile_requests: int,
    profile_bucket: str = "all",
    soak_seconds: float,
    soak_sample_interval: float,
) -> tuple[dict[str, Any], dict[str, str]]:
    port = _pick_ephemeral_port()
    repo_root = str(Path(__file__).resolve().parents[2])
    env = dict(os.environ)
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root
    )

    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--serve-port",
        str(port),
    ]
    spawn_t0 = time.perf_counter_ns()
    proc = subprocess.Popen(
        cmd,
        cwd=repo_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    manifest_len = len(WORKLOAD_MANIFEST)
    warmup_plan = [
        WORKLOAD_MANIFEST[i % manifest_len]
        for i in range(max(manifest_len, warmup_requests))
    ]
    round_plan = [
        WORKLOAD_MANIFEST[i % manifest_len] for i in range(requests_per_round)
    ]
    mem_plan = [
        WORKLOAD_MANIFEST[i % manifest_len]
        for i in range(max(manifest_len, mem_requests))
    ]
    mem_half = max(1, len(mem_plan) // 2)
    mem_plan_first = mem_plan[:mem_half]
    mem_plan_second = mem_plan[mem_half:] or mem_plan[:mem_half]

    round_throughputs: list[float] = []
    round_walls: list[float] = []
    pooled_latencies_ms: list[float] = []
    pooled_by_bucket: dict[str, list[float]] = {
        "json_crud_small": [],
        "json_large_nested": [],
        "stream_jsonl": [],
        "stream_sse_and_raw": [],
    }
    server_boot_ms = 0.0
    cold_first_request_ms: dict[str, float] = {}
    rss_snapshots: dict[str, Any] = {}
    soak_report: dict[str, Any] | None = None
    tm_report: dict[str, Any] | None = None
    profile_report: dict[str, str] = {}

    async def _drive() -> None:
        nonlocal \
            server_boot_ms, \
            cold_first_request_ms, \
            soak_report, \
            tm_report, \
            profile_report
        limits = httpx.Limits(
            max_connections=max(24, concurrency * 2),
            max_keepalive_connections=max(12, concurrency),
        )
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}",
            limits=limits,
            timeout=30.0,
            trust_env=False,
        ) as client:
            await _wait_for_server(client, proc)
            server_boot_ms = round((time.perf_counter_ns() - spawn_t0) / 1_000_000.0, 2)

            # Baseline RSS before ANY business request (tracemalloc OFF)
            rss_snapshots["before_warmup"] = (await client.get("/_bench/mem")).json()

            # Cold first-request latencies across all 4 buckets + /openapi.json + /docs
            # (strictly BEFORE warmup so nested _IncludedRouter & OpenAPI caches are cold)
            cold_first_request_ms = await _measure_cold_first_requests(client)

            # Warmup + full payload verification across all 4 buckets
            await _run_http_batch(
                client,
                warmup_plan,
                concurrency=concurrency,
                verify_payloads=True,
            )
            after_warm = (await client.get("/_bench/mem")).json()
            assert after_warm["open_sessions"] == 0, f"Leaked sessions: {after_warm}"
            assert after_warm["open_audits"] == 0, f"Leaked audits: {after_warm}"
            rss_snapshots["after_warmup"] = after_warm

            # Pure timed throughput/latency rounds (tracemalloc OFF!)
            rss_rounds: list[float] = []
            for _ in range(rounds):
                wall_s, lats_ms, bucket_lats = await _run_http_batch(
                    client,
                    round_plan,
                    concurrency=concurrency,
                    verify_payloads=False,
                )
                round_walls.append(round(wall_s, 4))
                round_throughputs.append(requests_per_round / wall_s)
                pooled_latencies_ms.extend(lats_ms)
                for bkt, vals in bucket_lats.items():
                    pooled_by_bucket[bkt].extend(vals)

                mem_now = (await client.get("/_bench/mem")).json()
                assert mem_now["open_sessions"] == 0, f"Leaked sessions: {mem_now}"
                assert mem_now["open_audits"] == 0, f"Leaked audits: {mem_now}"
                rss_rounds.append(float(mem_now["rss_mib"]))

            rss_snapshots["after_rounds_mib"] = rss_rounds
            rss_snapshots["peak_rss_mib"] = max(
                [
                    float(rss_snapshots["before_warmup"]["rss_mib"]),
                    float(rss_snapshots["after_warmup"]["rss_mib"]),
                    *rss_rounds,
                ]
            )

            # Optional steady-state memory soak / leak check
            if soak_seconds > 0:
                soak_report = await _run_memory_soak(
                    client,
                    concurrency=concurrency,
                    soak_seconds=soak_seconds,
                    sample_interval_s=soak_sample_interval,
                )

            # Separate lightweight tracemalloc pass (zero impact on timed rounds)
            # Split into 2 halves with start/mid/end post-GC snapshots so end_vs_mid
            # isolates steady-state leak growth free of one-time warmup allocations.
            if run_tracemalloc:
                await client.post("/_bench/tracemalloc/start")
                await _run_http_batch(
                    client,
                    mem_plan_first,
                    concurrency=concurrency,
                    verify_payloads=False,
                )
                mark_resp = (await client.post("/_bench/tracemalloc/mark")).json()
                assert mark_resp.get("marked") is True, (
                    f"tracemalloc mark failed: {mark_resp}"
                )
                await _run_http_batch(
                    client,
                    mem_plan_second,
                    concurrency=concurrency,
                    verify_payloads=False,
                )
                tm_report = (await client.post("/_bench/tracemalloc/stop")).json()

            # Separate optional server-side cProfile pass (supports isolating worst-p99
            # or a specific workload bucket to pinpoint CPU breakdown).
            if run_profile:
                resolved_bucket = profile_bucket
                resolved_p99_ms: float | None = None
                if profile_bucket == "worst":
                    bucket_p99s = {
                        bkt: _percentile(vals, 99.0)
                        for bkt, vals in pooled_by_bucket.items()
                        if vals
                    }
                    if bucket_p99s:
                        resolved_bucket = max(
                            bucket_p99s, key=lambda bkt: bucket_p99s[bkt]
                        )
                        resolved_p99_ms = round(bucket_p99s[resolved_bucket], 3)
                    else:
                        resolved_bucket = "all"
                elif profile_bucket != "all" and pooled_by_bucket.get(profile_bucket):
                    resolved_p99_ms = round(
                        _percentile(pooled_by_bucket[profile_bucket], 99.0), 3
                    )

                if resolved_bucket == "all":
                    profile_source = WORKLOAD_MANIFEST
                else:
                    profile_source = [
                        req
                        for req in WORKLOAD_MANIFEST
                        if req.bucket == resolved_bucket
                    ]
                src_len = len(profile_source)
                active_profile_plan = [
                    profile_source[i % src_len]
                    for i in range(max(src_len, profile_requests))
                ]
                await client.post("/_bench/profile/start")
                await _run_http_batch(
                    client,
                    active_profile_plan,
                    concurrency=concurrency,
                    verify_payloads=False,
                )
                raw_profile = (await client.post("/_bench/profile/stop")).json()
                profile_report = {
                    "bucket_requested": profile_bucket,
                    "bucket_resolved": resolved_bucket,
                    "bucket_p99_ms": (
                        f"{resolved_p99_ms:.3f}"
                        if resolved_p99_ms is not None
                        else "N/A"
                    ),
                    "requests": str(len(active_profile_plan)),
                    "cumtime": str(raw_profile.get("cumtime", "")),
                    "tottime": str(raw_profile.get("tottime", "")),
                }

    total_t0 = time.perf_counter()
    try:
        anyio.run(_drive, backend="asyncio")
    finally:
        _terminate_process(proc)
    total_wall = time.perf_counter() - total_t0

    overall_lat = _summarize_latencies(pooled_latencies_ms)
    report: dict[str, Any] = {
        "metadata": {
            "timestamp_utc": datetime.datetime.now(datetime.UTC).isoformat(),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "fastapi_version": fastapi.__version__,
            "pydantic_version": pydantic.__version__,
            "starlette_version": starlette.__version__,
            "httpx_version": httpx.__version__,
            "routes": 200,
            "workers": 1,
            "concurrency": concurrency,
            "requests_per_round": requests_per_round,
            "warmup_requests": len(warmup_plan),
            "rounds": rounds,
            "soak_seconds": soak_seconds,
            "profile_bucket_requested": profile_bucket if run_profile else None,
            "profile_bucket_resolved": (
                profile_report.get("bucket_resolved") if profile_report else None
            ),
            "total_wall_seconds": round(total_wall, 2),
        },
        "cold_start": {
            "server_boot_ms": server_boot_ms,
            "first_request_ms": cold_first_request_ms,
        },
        "overall": {
            "throughput_req_per_sec_median": round(
                statistics.median(round_throughputs), 1
            ),
            "throughput_req_per_sec_mean": round(
                statistics.fmean(round_throughputs), 1
            ),
            "round_throughputs_req_per_sec": [round(t, 1) for t in round_throughputs],
            "round_wall_seconds": round_walls,
            **overall_lat,
        },
        "by_bucket": {
            bkt: _summarize_latencies(vals) for bkt, vals in pooled_by_bucket.items()
        },
        "memory": {
            "rss_before_warmup_mib": rss_snapshots["before_warmup"]["rss_mib"],
            "rss_after_warmup_mib": rss_snapshots["after_warmup"]["rss_mib"],
            "rss_after_rounds_mib": rss_snapshots["after_rounds_mib"],
            "rss_peak_mib": rss_snapshots["peak_rss_mib"],
            "tracemalloc": tm_report,
        },
        "soak": soak_report,
    }
    return report, profile_report


# ---------------------------------------------------------------------------
# Output Formatting & CLI
# ---------------------------------------------------------------------------


def _format_markdown(
    report: dict[str, Any],
    baseline: dict[str, Any] | None = None,
) -> str:
    meta = report["metadata"]
    cold = report["cold_start"]
    ov = report["overall"]
    mem = report["memory"]
    tm = mem.get("tracemalloc")
    soak = report.get("soak")

    lines = [
        (
            f"# FastAPI 200-Route Real Uvicorn Benchmark "
            f"(FastAPI {meta['fastapi_version']}, Pydantic {meta['pydantic_version']}, "
            f"Starlette {meta['starlette_version']}, Python {meta['python_version']})"
        ),
        (
            f"Routes: {meta['routes']} | Workers: {meta['workers']} | "
            f"Concurrency: {meta['concurrency']} | Requests/round: {meta['requests_per_round']} | "
            f"Rounds: {meta['rounds']} | Soak: {meta.get('soak_seconds', 0)}s | "
            f"Wall time: {meta['total_wall_seconds']:.2f}s"
        ),
        "",
    ]

    if baseline is not None:
        base_ov = baseline["overall"]
        base_mem = baseline.get("memory", {})
        base_tm = base_mem.get("tracemalloc") or {}
        base_cold = baseline.get("cold_start") or {}
        cur_rps = float(ov["throughput_req_per_sec_median"])
        base_rps = float(base_ov["throughput_req_per_sec_median"])
        cur_p50, base_p50 = float(ov["p50_ms"]), float(base_ov["p50_ms"])
        cur_p95, base_p95 = float(ov["p95_ms"]), float(base_ov["p95_ms"])
        cur_p99, base_p99 = float(ov["p99_ms"]), float(base_ov["p99_ms"])
        cur_rss = float(mem["rss_peak_mib"])
        base_rss = float(base_mem.get("rss_peak_mib", 0.0))

        lines.extend(
            [
                "| Metric | Current | Baseline | Speedup / Delta |",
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
                (
                    f"| **Peak Server RSS (MiB)** | {cur_rss:.2f} | "
                    f"{base_rss:.2f} | {cur_rss - base_rss:+.2f} MiB |"
                ),
            ]
        )
        if "server_boot_ms" in base_cold:
            cur_boot = float(cold["server_boot_ms"])
            base_boot = float(base_cold["server_boot_ms"])
            lines.append(
                f"| **Server Boot (ms)** | {cur_boot:,.2f} | "
                f"{base_boot:,.2f} | {_ratio_str(base_boot, cur_boot)} |"
            )
        if tm is not None and "peak_mib" in base_tm:
            cur_tm = float(tm["peak_mib"])
            base_tm_peak = float(base_tm["peak_mib"])
            lines.append(
                f"| **Tracemalloc Peak (MiB)** | {cur_tm:.3f} | "
                f"{base_tm_peak:.3f} | {cur_tm - base_tm_peak:+.3f} MiB |"
            )
        if (
            tm is not None
            and "end_vs_mid_net_kib" in tm
            and "end_vs_mid_net_kib" in base_tm
        ):
            cur_diff = float(tm["end_vs_mid_net_kib"])
            base_diff = float(base_tm["end_vs_mid_net_kib"])
            lines.append(
                f"| **Tracemalloc End-vs-Mid Net Diff (KiB)** | {cur_diff:+.2f} | "
                f"{base_diff:+.2f} | {cur_diff - base_diff:+.2f} KiB |"
            )
        lines.append("")
    else:
        lines.extend(
            [
                "| Metric | Value |",
                "| --- | ---: |",
                f"| **Server Boot to Healthy (ms)** | {cold['server_boot_ms']:,.2f} |",
                f"| **Throughput (req/s, median)** | {ov['throughput_req_per_sec_median']:,.1f} |",
                f"| **Throughput (req/s, mean)** | {ov['throughput_req_per_sec_mean']:,.1f} |",
                f"| **Latency p50 (ms)** | {ov['p50_ms']:.3f} |",
                f"| **Latency p95 (ms)** | {ov['p95_ms']:.3f} |",
                f"| **Latency p99 (ms)** | {ov['p99_ms']:.3f} |",
                f"| **Latency mean (ms)** | {ov['mean_ms']:.3f} |",
                f"| **Server RSS Before/After Warmup (MiB)** | {mem['rss_before_warmup_mib']:.2f} / {mem['rss_after_warmup_mib']:.2f} |",
                f"| **Server RSS Peak (MiB)** | {mem['rss_peak_mib']:.2f} |",
            ]
        )
        if tm is not None:
            lines.append(
                f"| **Tracemalloc Current / Peak (MiB)** | {tm['current_mib']:.3f} / {tm['peak_mib']:.3f} |"
            )
        lines.append("")

    # Cold First-Request Latency table
    base_first = (
        (baseline.get("cold_start") or {}).get("first_request_ms")
        if baseline is not None
        else None
    )
    lines.extend(["### Cold First-Request Latency (Pre-Warmup)", ""])
    if isinstance(base_first, dict):
        lines.extend(
            [
                "| Category | Current First-Req (ms) | Baseline First-Req (ms) | Speedup |",
                "| --- | ---: | ---: | ---: |",
            ]
        )
        for label, cur_ms in cold["first_request_ms"].items():
            base_ms = base_first.get(label)
            if base_ms is not None:
                lines.append(
                    f"| `{label}` | {float(cur_ms):.3f} | {float(base_ms):.3f} | "
                    f"{_ratio_str(float(base_ms), float(cur_ms))} |"
                )
            else:
                lines.append(f"| `{label}` | {float(cur_ms):.3f} | N/A | N/A |")
    else:
        lines.extend(
            [
                "| Category | First-Request Latency (ms) |",
                "| --- | ---: |",
            ]
        )
        for label, cur_ms in cold["first_request_ms"].items():
            lines.append(f"| `{label}` | {float(cur_ms):.3f} |")
    lines.append("")

    lines.extend(
        [
            "### Per-Workload-Bucket Breakdown",
            "",
            "| Bucket | Requests | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for bkt, stats in report["by_bucket"].items():
        lines.append(
            f"| `{bkt}` | {stats['count']:,} | {stats['p50_ms']:.3f} | "
            f"{stats['p95_ms']:.3f} | {stats['p99_ms']:.3f} | {stats['mean_ms']:.3f} |"
        )

    if soak is not None:
        base_soak = baseline.get("soak") if baseline is not None else None
        lines.extend(["", "### Steady-State Memory Soak & Leak Check", ""])
        if isinstance(base_soak, dict):
            lines.extend(
                [
                    "| Soak Metric | Current | Baseline | Delta |",
                    "| --- | ---: | ---: | ---: |",
                    f"| Requests Completed | {soak['soak_requests_completed']:,} | {base_soak['soak_requests_completed']:,} | {soak['soak_requests_completed'] - base_soak['soak_requests_completed']:+,} |",
                    f"| RSS Start -> End (MiB) | {soak['soak_rss_start_mib']:.2f} -> {soak['soak_rss_end_mib']:.2f} | {base_soak['soak_rss_start_mib']:.2f} -> {base_soak['soak_rss_end_mib']:.2f} | {soak['soak_rss_delta_mib'] - base_soak['soak_rss_delta_mib']:+.3f} MiB |",
                    f"| RSS Slope (MiB/min) | {soak['soak_rss_slope_mib_per_min']:+.4f} | {base_soak['soak_rss_slope_mib_per_min']:+.4f} | {soak['soak_rss_slope_mib_per_min'] - base_soak['soak_rss_slope_mib_per_min']:+.4f} |",
                    f"| GC Objects Delta | {soak['soak_gc_objects_delta']:+,} | {base_soak['soak_gc_objects_delta']:+,} | {soak['soak_gc_objects_delta'] - base_soak['soak_gc_objects_delta']:+,} |",
                    f"| Open Sessions / Audits End | {soak['open_sessions_end']} / {soak['open_audits_end']} | {base_soak['open_sessions_end']} / {base_soak['open_audits_end']} | — |",
                ]
            )
        else:
            lines.extend(
                [
                    "| Soak Metric | Value |",
                    "| --- | ---: |",
                    f"| Duration (s, actual) | {soak['soak_seconds_actual']:.2f} |",
                    f"| Requests Completed | {soak['soak_requests_completed']:,} |",
                    f"| RSS Start -> End (post-GC, MiB) | {soak['soak_rss_start_mib']:.2f} -> {soak['soak_rss_end_mib']:.2f} |",
                    f"| RSS Delta (MiB) | {soak['soak_rss_delta_mib']:+.3f} |",
                    f"| RSS Slope (MiB/min) | {soak['soak_rss_slope_mib_per_min']:+.4f} |",
                    f"| GC Objects Start -> End (Delta) | {soak['soak_gc_objects_start']:,} -> {soak['soak_gc_objects_end']:,} ({soak['soak_gc_objects_delta']:+,}) |",
                    f"| Open Sessions / Audits End | {soak['open_sessions_end']} / {soak['open_audits_end']} |",
                ]
            )
        lines.extend(
            [
                "",
                "| Elapsed (s) | Requests | Server RSS (MiB) | Open Sessions |",
                "| ---: | ---: | ---: | ---: |",
            ]
        )
        for pt in soak["timeline"]:
            suffix = " (post-GC)" if pt.get("post_gc") else ""
            lines.append(
                f"| {pt['elapsed_s']:.2f}{suffix} | {pt['requests_completed']:,} | "
                f"{pt['rss_mib']:.2f} | {pt['open_sessions']} |"
            )

    if tm is not None and tm.get("top_allocations"):
        lines.extend(
            [
                "",
                "### Top-10 Tracemalloc Allocation Hotspots",
                "",
                "| Location | Size (KiB) | Count |",
                "| --- | ---: | ---: |",
            ]
        )
        for row in tm["top_allocations"]:
            lines.append(
                f"| `{row['location']}` | {row['size_kib']:,.2f} | {row['count']:,} |"
            )

    if tm is not None and tm.get("end_vs_mid"):
        lines.extend(
            [
                "",
                (
                    "### Tracemalloc Snapshot Diff: End vs Mid (Steady-State Leak Isolation) — "
                    f"Net: {float(tm.get('end_vs_mid_net_kib', 0.0)):+.2f} KiB "
                    f"({int(tm.get('end_vs_mid_net_count', 0)):+,} objects)"
                ),
                "",
                "| Location | Size Diff (KiB) | Count Diff | Total Size (KiB) |",
                "| --- | ---: | ---: | ---: |",
            ]
        )
        for row in tm["end_vs_mid"]:
            lines.append(
                f"| `{row['location']}` | {row['size_diff_kib']:+,.2f} | "
                f"{row['count_diff']:+,} | {row['size_kib']:,.2f} |"
            )

    if tm is not None and tm.get("mid_vs_start"):
        lines.extend(
            [
                "",
                (
                    "### Tracemalloc Snapshot Diff: Mid vs Start (First Half) — "
                    f"Net: {float(tm.get('mid_vs_start_net_kib', 0.0)):+.2f} KiB "
                    f"({int(tm.get('mid_vs_start_net_count', 0)):+,} objects)"
                ),
                "",
                "| Location | Size Diff (KiB) | Count Diff | Total Size (KiB) |",
                "| --- | ---: | ---: | ---: |",
            ]
        )
        for row in tm["mid_vs_start"]:
            lines.append(
                f"| `{row['location']}` | {row['size_diff_kib']:+,.2f} | "
                f"{row['count_diff']:+,} | {row['size_kib']:,.2f} |"
            )

    return "\n".join(lines)


def _serve_worker(port: int) -> int:
    app = build_realistic_app()
    uvicorn_mod: Any = importlib.import_module("uvicorn")
    uvicorn_mod.run(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        access_log=False,
        lifespan="on",
    )
    return 0


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the 200-route real-uvicorn FastAPI benchmark & profiler."
    )
    parser.add_argument("--concurrency", type=int, default=12)
    parser.add_argument("--requests", type=int, default=400)
    parser.add_argument("--warmup", type=int, default=40)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--mem-requests", type=int, default=100)
    parser.add_argument(
        "--soak-seconds",
        type=float,
        default=0.0,
        help="Optional steady-state memory soak duration in seconds (default: 0; e.g. 120-180 for formal soak).",
    )
    parser.add_argument(
        "--soak-sample-interval",
        type=float,
        default=15.0,
        help="RSS sampling interval in seconds during soak (default: 15.0).",
    )
    parser.add_argument(
        "--no-tracemalloc",
        action="store_true",
        help="Skip the dedicated post-timing tracemalloc memory-audit pass.",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="Run a dedicated post-timing server-side cProfile pass.",
    )
    parser.add_argument("--profile-requests", type=int, default=160)
    parser.add_argument(
        "--profile-bucket",
        choices=PROFILE_BUCKET_CHOICES,
        default="all",
        help=(
            "Workload bucket to isolate during the --profile cProfile pass: "
            "'all' (default mixed workload), 'worst' (auto-pick highest measured p99 bucket), "
            "or a specific bucket name."
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print JSON results to stdout instead of Markdown.",
    )
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--compare", type=Path, default=None)
    parser.add_argument(
        "--serve-port",
        type=int,
        default=None,
        help=argparse.SUPPRESS,
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.serve_port is not None:
        return _serve_worker(args.serve_port)

    if args.concurrency < 1 or args.requests < 1 or args.rounds < 1:
        raise SystemExit("--concurrency, --requests, and --rounds must be >= 1")
    if args.soak_seconds < 0 or args.soak_sample_interval <= 0:
        raise SystemExit(
            "--soak-seconds must be >= 0 and --soak-sample-interval must be > 0"
        )

    report, profile_report = run_uvicorn_benchmark(
        concurrency=args.concurrency,
        requests_per_round=args.requests,
        warmup_requests=args.warmup,
        rounds=args.rounds,
        run_tracemalloc=not args.no_tracemalloc,
        mem_requests=args.mem_requests,
        run_profile=args.profile,
        profile_requests=args.profile_requests,
        profile_bucket=args.profile_bucket,
        soak_seconds=args.soak_seconds,
        soak_sample_interval=args.soak_sample_interval,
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
        if profile_report:
            bkt_resolved = profile_report.get("bucket_resolved", "all")
            bkt_req = profile_report.get("bucket_requested", bkt_resolved)
            bkt_p99 = profile_report.get("bucket_p99_ms", "N/A")
            bkt_reqs = profile_report.get("requests", "")
            req_note = (
                f" via --profile-bucket {bkt_req}" if bkt_req != bkt_resolved else ""
            )
            p99_note = f", measured p99={bkt_p99} ms" if bkt_p99 != "N/A" else ""
            header_meta = (
                f"bucket=`{bkt_resolved}`{req_note} ({bkt_reqs} reqs{p99_note})"
            )
            print(f"\n## Server cProfile Top-25 Hotspots (cumtime) — {header_meta}\n")
            print("```text")
            print(profile_report["cumtime"].rstrip())
            print("```")
            print(f"\n## Server cProfile Top-15 Hotspots (tottime) — {header_meta}\n")
            print("```text")
            print(profile_report["tottime"].rstrip())
            print("```")
    return 0


if __name__ == "__main__":
    sys.exit(main())
