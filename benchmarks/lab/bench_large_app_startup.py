"""Large-app (500–1,000+ routes) FastAPI startup & cold OpenAPI 3.1 benchmark and profiler.

Measures two cleanly separated phases across realistic multi-level ``include_router`` apps:
1. ``startup_ms``: constructing ``FastAPI()``, registering all domain routers & routes, and
   calling 3-level ``include_router(...)``.
2. ``openapi_cold_ms``: first cold ``app.openapi()`` schema generation.

Also computes exact ``openapi_sha256`` over canonical JSON so ``--compare`` enforces
100% byte-for-byte identical OpenAPI 3.1 output across optimization PRs.

Usage:
    python benchmarks/lab/bench_large_app_startup.py
    python benchmarks/lab/bench_large_app_startup.py --routes 500 1000 --rounds 3 --warmup 1
    python benchmarks/lab/bench_large_app_startup.py --routes 500 --profile
    python benchmarks/lab/bench_large_app_startup.py --routes 500 --output benchmarks/lab/startup_500_base.json
    python benchmarks/lab/bench_large_app_startup.py --routes 500 --compare benchmarks/lab/startup_500_base.json
"""

import argparse
import cProfile
import datetime
import gc
import hashlib
import io
import json
import math
import operator
import platform
import pstats
import statistics
import sys
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import GenericAlias
from typing import Annotated, Any, Literal
from uuid import UUID

import fastapi
import pydantic
import starlette
from fastapi import APIRouter, Depends, FastAPI, Header, Query, Security
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer, SecurityScopes
from pydantic import BaseModel, ConfigDict, Field, create_model

# ---------------------------------------------------------------------------
# Shared domain schemas & security/DI definitions
# ---------------------------------------------------------------------------

_HTTP_METHODS = frozenset(
    {"get", "put", "post", "delete", "options", "head", "patch", "trace"}
)
_SERVICE_GROUPS = ("core", "commerce", "platform", "ops")


class ResourceStatus(Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    ARCHIVED = "archived"


class AuditTrail(BaseModel):
    created_by: str
    created_at: datetime.datetime
    updated_at: datetime.datetime | None = None
    revision: int = Field(default=1, ge=1)


class AddressInfo(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    city: str
    country: str
    postal_code: str = Field(alias="postalCode")


class MoneyAmount(BaseModel):
    currency: str = Field(default="USD", min_length=3, max_length=3)
    amount: Decimal = Field(ge=0)


class TagEntry(BaseModel):
    key: str
    value: str


class CardSource(BaseModel):
    kind: Literal["card"] = "card"
    last4: str = Field(min_length=4, max_length=4)
    exp_month: int = Field(ge=1, le=12)


class BankSource(BaseModel):
    kind: Literal["bank"] = "bank"
    iban: str
    routing: str


class ErrorDetail(BaseModel):
    code: str
    message: str
    request_id: str | None = None


class DeleteAck(BaseModel):
    deleted: bool
    resource_id: UUID
    deleted_at: datetime.datetime


class PaginationParams(BaseModel):
    limit: int = Field(default=20, ge=1, le=200)
    offset: int = Field(default=0, ge=0)
    status: ResourceStatus | None = None
    search: str | None = None


class RequestMetaHeaders(BaseModel):
    x_tenant_id: str
    x_request_id: str | None = None


_oauth2_scheme = OAuth2PasswordBearer(
    tokenUrl="/api/v1/auth/token",
    scopes={"read": "Read resources", "write": "Mutate resources", "admin": "Admin"},
)
_api_key_scheme = APIKeyHeader(name="X-API-Key")


async def _require_tenant_header(
    x_tenant_id: Annotated[str, Header()] = "default-tenant",
) -> str:
    return x_tenant_id


async def _get_principal(
    security_scopes: SecurityScopes,
    token: Annotated[str, Depends(_oauth2_scheme)],
) -> dict[str, Any]:
    return {"token": token, "scopes": list(security_scopes.scopes)}


async def _require_api_key(
    api_key: Annotated[str, Security(_api_key_scheme)],
) -> str:
    return api_key


async def _get_db_session(
    tenant: Annotated[str, Depends(_require_tenant_header)],
    principal: Annotated[dict[str, Any], Security(_get_principal, scopes=["read"])],
) -> AsyncIterator[dict[str, Any]]:
    session = {"tenant": tenant, "subject": principal["token"], "open": True}
    try:
        yield session
    finally:
        session["open"] = False


# ---------------------------------------------------------------------------
# Pre-built per-domain Pydantic models (isolates FastAPI startup from class creation)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DomainModelPair:
    domain_idx: int
    model_in: type[BaseModel]
    model_out: type[BaseModel]


def build_domain_model_registry(num_domains: int) -> list[DomainModelPair]:
    registry: list[DomainModelPair] = []
    for d in range(num_domains):
        model_in = create_model(
            f"Domain{d:03d}In",
            __config__=ConfigDict(populate_by_name=True),
            name=(str, Field(alias="displayName", min_length=1)),
            status=(ResourceStatus, ResourceStatus.ACTIVE),
            amount=(MoneyAmount, ...),
            source=(CardSource | BankSource, ...),
            address=(AddressInfo | None, None),
            tags=(list[TagEntry], Field(default_factory=list)),
            external_ref=(int | str | None, None),
        )
        model_out = create_model(
            f"Domain{d:03d}Out",
            __config__=ConfigDict(populate_by_name=True),
            resource_id=(UUID, Field(alias="resourceId")),
            name=(str, Field(alias="displayName")),
            status=(ResourceStatus, ...),
            amount=(MoneyAmount, ...),
            source=(CardSource | BankSource, ...),
            address=(AddressInfo | None, None),
            tags=(list[TagEntry], Field(default_factory=list)),
            audit=(AuditTrail, ...),
        )
        registry.append(
            DomainModelPair(domain_idx=d, model_in=model_in, model_out=model_out)
        )
    return registry


# ---------------------------------------------------------------------------
# Large app builder (3-level include_router topology)
# ---------------------------------------------------------------------------


def _count_api_routes(routes: list[Any]) -> int:
    return sum(
        1
        for rc in iter_route_contexts(routes)
        if isinstance(rc.original_route, APIRoute)
    )


def _count_openapi_operations(schema: dict[str, Any]) -> int:
    total = 0
    for path_item in schema.get("paths", {}).values():
        if isinstance(path_item, dict):
            total += sum(1 for method in path_item if method.lower() in _HTTP_METHODS)
    return total


def _canonical_openapi_sha256(schema: dict[str, Any]) -> tuple[str, int]:
    raw = json.dumps(
        schema,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest(), len(raw)


def _register_domain_routes(
    router: APIRouter,
    pair: DomainModelPair,
    route_count: int,
) -> None:
    d = pair.domain_idx
    model_in = pair.model_in
    model_out = pair.model_out
    list_model_out: Any = GenericAlias(list, (model_out,))
    union_model_out: Any = operator.or_(model_out, ErrorDetail)
    tag = f"domain-{d:03d}"

    for local_idx in range(route_count):
        res_group = local_idx // 5
        variant = local_idx % 5

        if variant == 0:

            async def _list_items(
                query: Annotated[PaginationParams, Query()],
                headers: Annotated[RequestMetaHeaders, Header()],
                session: Annotated[dict[str, Any], Depends(_get_db_session)],
            ) -> list[Any]:
                _ = (query, headers, session)
                return []

            _list_items.__name__ = f"list_d{d}_g{res_group}"
            router.add_api_route(
                f"/res-{res_group}",
                _list_items,
                methods=["GET"],
                response_model=list_model_out,
                responses={404: {"model": ErrorDetail}},
                tags=[tag],
            )
        elif variant == 1:

            async def _get_item(
                item_id: UUID,
                session: Annotated[dict[str, Any], Depends(_get_db_session)],
                include_audit: bool = False,
            ) -> Any:
                _ = (item_id, include_audit, session)
                return None

            _get_item.__name__ = f"get_d{d}_g{res_group}"
            router.add_api_route(
                f"/res-{res_group}/{{item_id}}",
                _get_item,
                methods=["GET"],
                response_model=model_out,
                responses={404: {"model": ErrorDetail}},
                tags=[tag],
            )
        elif variant == 2:

            async def _create_item(
                payload: Any,
                headers: Annotated[RequestMetaHeaders, Header()],
                api_key: Annotated[str, Depends(_require_api_key)],
                session: Annotated[dict[str, Any], Depends(_get_db_session)],
            ) -> Any:
                _ = (payload, headers, api_key, session)
                return None

            _create_item.__annotations__["payload"] = model_in
            _create_item.__name__ = f"create_d{d}_g{res_group}"
            router.add_api_route(
                f"/res-{res_group}",
                _create_item,
                methods=["POST"],
                status_code=201,
                response_model=model_out,
                responses={
                    400: {"model": ErrorDetail},
                    409: {"model": ErrorDetail},
                },
                tags=[tag],
            )
        elif variant == 3:

            async def _update_item(
                item_id: UUID,
                payload: Any,
                principal: Annotated[
                    dict[str, Any], Security(_get_principal, scopes=["write"])
                ],
                session: Annotated[dict[str, Any], Depends(_get_db_session)],
            ) -> Any:
                _ = (item_id, payload, principal, session)
                return None

            _update_item.__annotations__["payload"] = model_in
            _update_item.__name__ = f"update_d{d}_g{res_group}"
            router.add_api_route(
                f"/res-{res_group}/{{item_id}}",
                _update_item,
                methods=["PUT"],
                response_model=union_model_out,
                responses={404: {"model": ErrorDetail}},
                tags=[tag],
            )
        else:

            async def _delete_item(
                item_id: UUID,
                principal: Annotated[
                    dict[str, Any], Security(_get_principal, scopes=["admin"])
                ],
                reason: str | None = None,
            ) -> DeleteAck:
                _ = (item_id, reason, principal)
                raise NotImplementedError

            _delete_item.__name__ = f"delete_d{d}_g{res_group}"
            router.add_api_route(
                f"/res-{res_group}/{{item_id}}",
                _delete_item,
                methods=["DELETE"],
                response_model=DeleteAck,
                responses={404: {"model": ErrorDetail}},
                tags=[tag],
            )


def build_large_app(
    num_routes: int,
    registry: list[DomainModelPair],
) -> FastAPI:
    app = FastAPI(
        title=f"FastAPI Large App Benchmark ({num_routes} routes)",
        version="1.0.0",
    )
    api_v1 = APIRouter(prefix="/api/v1")
    group_routers = [
        APIRouter(
            prefix=f"/{grp}",
            dependencies=[Depends(_require_tenant_header)],
        )
        for grp in _SERVICE_GROUPS
    ]

    num_domains = len(registry)
    base_per_domain, remainder = divmod(num_routes, num_domains)

    for idx, pair in enumerate(registry):
        domain_route_count = base_per_domain + (1 if idx < remainder else 0)
        domain_router = APIRouter(prefix=f"/d{idx:03d}")
        _register_domain_routes(domain_router, pair, domain_route_count)
        group_routers[idx % len(group_routers)].include_router(domain_router)

    for grp_router in group_routers:
        api_v1.include_router(grp_router)
    app.include_router(api_v1)
    return app


# ---------------------------------------------------------------------------
# Benchmark & cProfile runner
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


def _summarize_ms(samples: list[float]) -> dict[str, Any]:
    return {
        "median_ms": round(statistics.median(samples), 2),
        "mean_ms": round(statistics.fmean(samples), 2),
        "p95_ms": round(_percentile(samples, 95.0), 2),
        "min_ms": round(min(samples), 2),
        "samples_ms": [round(s, 2) for s in samples],
    }


def _profile_callable(fn: Any, top_n: int = 20) -> str:
    prof = cProfile.Profile()
    prof.enable()
    fn()
    prof.disable()
    buf = io.StringIO()
    stats = pstats.Stats(prof, stream=buf)
    stats.strip_dirs().sort_stats("cumtime").print_stats(top_n)
    return buf.getvalue()


def run_scale_benchmark(
    *,
    num_routes: int,
    rounds: int,
    warmup: int,
    do_profile: bool,
) -> tuple[dict[str, Any], dict[str, str]]:
    num_domains = max(1, num_routes // 25)
    registry = build_domain_model_registry(num_domains)

    # Warmup + structural verification + reference OpenAPI hash
    expected_sha256 = ""
    openapi_bytes_len = 0
    paths_count = 0
    schemas_count = 0
    sec_schemes_count = 0

    for _ in range(max(1, warmup)):
        app = build_large_app(num_routes, registry)
        assert _count_api_routes(app.routes) == num_routes
        app.openapi_schema = None
        schema = app.openapi()
        assert str(schema["openapi"]).startswith("3.1.")
        ops_count = _count_openapi_operations(schema)
        assert ops_count == num_routes, (
            f"Expected {num_routes} OpenAPI operations, got {ops_count}"
        )
        paths_count = len(schema["paths"])
        schemas_count = len(schema["components"]["schemas"])
        sec_schemes_count = len(schema["components"]["securitySchemes"])
        assert schemas_count >= 2 * num_domains + 5
        assert sec_schemes_count >= 2
        sha, byte_len = _canonical_openapi_sha256(schema)
        if expected_sha256:
            assert sha == expected_sha256, "Non-deterministic OpenAPI schema detected"
        expected_sha256 = sha
        openapi_bytes_len = byte_len

    startup_samples_ms: list[float] = []
    openapi_samples_ms: list[float] = []

    for _ in range(rounds):
        gc.collect()
        t0 = time.perf_counter_ns()
        app = build_large_app(num_routes, registry)
        startup_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
        startup_samples_ms.append(startup_ms)

        gc.collect()
        app.openapi_schema = None
        t1 = time.perf_counter_ns()
        schema = app.openapi()
        openapi_ms = (time.perf_counter_ns() - t1) / 1_000_000.0
        openapi_samples_ms.append(openapi_ms)

        sha, _ = _canonical_openapi_sha256(schema)
        assert sha == expected_sha256, (
            f"OpenAPI SHA-256 drifted across rounds: {sha} != {expected_sha256}"
        )

    profiles: dict[str, str] = {}
    if do_profile:
        gc.collect()
        built_app_holder: list[FastAPI] = []

        def _prof_startup() -> None:
            built_app_holder.append(build_large_app(num_routes, registry))

        profiles["startup"] = _profile_callable(_prof_startup, top_n=20)
        prof_app = built_app_holder[0]
        gc.collect()
        prof_app.openapi_schema = None
        profiles["openapi_cold"] = _profile_callable(prof_app.openapi, top_n=20)

    result = {
        "routes": num_routes,
        "domains": num_domains,
        "openapi_paths": paths_count,
        "openapi_operations": num_routes,
        "component_schemas": schemas_count,
        "security_schemes": sec_schemes_count,
        "openapi_json_bytes": openapi_bytes_len,
        "openapi_sha256": expected_sha256,
        "startup": _summarize_ms(startup_samples_ms),
        "openapi_cold": _summarize_ms(openapi_samples_ms),
    }
    return result, profiles


def _ratio_str(num: float, den: float) -> str:
    return f"{num / den:.2f}x" if den > 0 else "N/A"


def _format_markdown(
    report: dict[str, Any],
    *,
    baseline_by_routes: dict[str, dict[str, Any]] | None = None,
    dump_openapi_hash: bool = False,
) -> tuple[str, list[str]]:
    meta = report["metadata"]
    lines = [
        (
            f"# FastAPI Large-App Startup & Cold OpenAPI Benchmark "
            f"(FastAPI {meta['fastapi_version']}, Pydantic {meta['pydantic_version']}, "
            f"Starlette {meta['starlette_version']}, Python {meta['python_version']})"
        ),
        (
            f"Rounds: {meta['rounds']} | Warmup: {meta['warmup']} | "
            f"Wall time: {meta['total_wall_seconds']:.2f}s"
        ),
        "",
    ]

    hash_mismatches: list[str] = []

    if baseline_by_routes is not None:
        lines.extend(
            [
                "| Routes | Domains | Schemas | Startup Median (ms) | Baseline Startup (ms) | Startup Speedup | OpenAPI Cold Median (ms) | Baseline OpenAPI (ms) | OpenAPI Speedup | SHA-256 Match |",
                "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
            ]
        )
        for entry in report["scales"]:
            r_key = str(entry["routes"])
            cur_st = float(entry["startup"]["median_ms"])
            cur_oa = float(entry["openapi_cold"]["median_ms"])
            base = baseline_by_routes.get(r_key)
            if base is not None:
                base_st = float(base["startup"]["median_ms"])
                base_oa = float(base["openapi_cold"]["median_ms"])
                st_str = f"{base_st:,.2f}"
                st_spd = _ratio_str(base_st, cur_st)
                oa_str = f"{base_oa:,.2f}"
                oa_spd = _ratio_str(base_oa, cur_oa)
                same_hash = entry["openapi_sha256"] == base.get("openapi_sha256")
                match_str = "EXACT" if same_hash else "MISMATCH"
                if not same_hash:
                    hash_mismatches.append(
                        f"routes={r_key}: cur={entry['openapi_sha256']} != "
                        f"base={base.get('openapi_sha256')}"
                    )
            else:
                st_str = oa_str = st_spd = oa_spd = match_str = "N/A"
            lines.append(
                f"| {entry['routes']:,} | {entry['domains']} | "
                f"{entry['component_schemas']} | {cur_st:,.2f} | {st_str} | "
                f"**{st_spd}** | {cur_oa:,.2f} | {oa_str} | **{oa_spd}** | "
                f"{match_str} |"
            )
    else:
        lines.extend(
            [
                "| Routes | Domains | Paths | Schemas | OpenAPI Bytes | Startup Median (ms) | Startup P95 (ms) | OpenAPI Cold Median (ms) | OpenAPI Cold P95 (ms) |",
                "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for entry in report["scales"]:
            lines.append(
                f"| {entry['routes']:,} | {entry['domains']} | "
                f"{entry['openapi_paths']:,} | {entry['component_schemas']} | "
                f"{entry['openapi_json_bytes']:,} | "
                f"{entry['startup']['median_ms']:,.2f} | "
                f"{entry['startup']['p95_ms']:,.2f} | "
                f"{entry['openapi_cold']['median_ms']:,.2f} | "
                f"{entry['openapi_cold']['p95_ms']:,.2f} |"
            )

    if dump_openapi_hash or baseline_by_routes is not None:
        lines.append("")
        lines.append("### Canonical OpenAPI 3.1 SHA-256")
        for entry in report["scales"]:
            lines.append(f"- `{entry['routes']} routes`: `{entry['openapi_sha256']}`")

    return "\n".join(lines), hash_mismatches


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark & profile large-app FastAPI startup and cold OpenAPI 3.1 generation."
    )
    parser.add_argument(
        "--routes",
        type=int,
        nargs="+",
        default=[500],
        help="One or more route counts to benchmark (default: 500; e.g. --routes 500 1000).",
    )
    parser.add_argument(
        "--rounds",
        type=int,
        default=3,
        help="Timed rounds per route scale (default: 3).",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=1,
        help="Warmup rounds per route scale (default: 1).",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="Run cProfile on startup and cold app.openapi() and print top 20 cumtime hotspots.",
    )
    parser.add_argument(
        "--dump-openapi-hash",
        action="store_true",
        help="Always print canonical OpenAPI 3.1 SHA-256 hashes in Markdown output.",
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
        help="Baseline JSON file to compare timings & assert byte-for-byte OpenAPI SHA-256 match.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if any(r < 5 for r in args.routes) or args.rounds < 1:
        raise SystemExit("--routes values must be >= 5 and --rounds must be >= 1")

    t0 = time.perf_counter()
    scales: list[dict[str, Any]] = []
    all_profiles: dict[int, dict[str, str]] = {}

    for num_routes in args.routes:
        res, profs = run_scale_benchmark(
            num_routes=num_routes,
            rounds=args.rounds,
            warmup=args.warmup,
            do_profile=args.profile,
        )
        scales.append(res)
        if profs:
            all_profiles[num_routes] = profs

    total_wall = time.perf_counter() - t0
    report: dict[str, Any] = {
        "metadata": {
            "timestamp_utc": datetime.datetime.now(datetime.UTC).isoformat(),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "fastapi_version": fastapi.__version__,
            "pydantic_version": pydantic.__version__,
            "starlette_version": starlette.__version__,
            "rounds": args.rounds,
            "warmup": args.warmup,
            "total_wall_seconds": round(total_wall, 2),
        },
        "scales": scales,
        "by_routes": {str(entry["routes"]): entry for entry in scales},
    }

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    baseline_by_routes: dict[str, dict[str, Any]] | None = None
    if args.compare is not None:
        baseline_data = json.loads(args.compare.read_text(encoding="utf-8"))
        baseline_by_routes = baseline_data.get("by_routes")
        if baseline_by_routes is None and "scales" in baseline_data:
            baseline_by_routes = {str(e["routes"]): e for e in baseline_data["scales"]}

    md_text, hash_mismatches = _format_markdown(
        report,
        baseline_by_routes=baseline_by_routes,
        dump_openapi_hash=args.dump_openapi_hash,
    )

    if args.emit_json:
        print(json.dumps(report, indent=2))
    else:
        print(md_text)
        for num_routes, profs in all_profiles.items():
            print(f"\n## cProfile Top-20 Hotspots — {num_routes} Routes: App Startup\n")
            print("```text")
            print(profs["startup"].rstrip())
            print("```")
            print(
                f"\n## cProfile Top-20 Hotspots — {num_routes} Routes: Cold OpenAPI 3.1\n"
            )
            print("```text")
            print(profs["openapi_cold"].rstrip())
            print("```")

    if hash_mismatches:
        raise SystemExit(
            "OpenAPI SHA-256 mismatch vs baseline:\n" + "\n".join(hash_mismatches)
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
