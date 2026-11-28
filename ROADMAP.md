# FastAPI Deep Hardening & Evolution Roadmap (`ROADMAP.md`)

Branch: `ai-lab/fastapi-hardening` (base: `05e6df7` — FastAPI `0.165.0`)
Updated: 2026-11-27 21:21+08:00

## Four Core Workstreams
1. **DI Graph Resolution & Async Lifecycle Hardening** (`fastapi/dependencies/`, `fastapi/concurrency.py`)
2. **OpenAPI 3.1 Schema Generation, Large-App Startup & Pydantic v2 Hardening** (`fastapi/openapi/`, `fastapi/_compat/`, `fastapi/routing.py`, `fastapi/applications.py`)
3. **Request Validation, Response Serialization & Real-World `uvicorn` Runtime Optimization** (`fastapi/encoders.py`, `fastapi/dependencies/utils.py`, `fastapi/routing.py`)
4. **Security/Auth Middleware, WebSocket Boundaries & High-Complexity Modularity** (`fastapi/security/`, `fastapi/routing.py`, `fastapi/exception_handlers.py`)

---

## Completed & Pushed to `github` (`hezhaoqian1/fastapi`)

- **Commit #1 (`3dadebc`) — PR #1: DI & Request-Handler Fast Paths + Concurrency Fix `[DONE]`**
  - `fastapi/dependencies/utils.py`, `fastapi/routing.py`: skip per-request `get_dependant()` when unoverridden (`5.91×` `di_solve_overrides_active`, `3.98×` `di_overrides_active`), empty-param guards, primitive `deepcopy` bypass, RFC ASCII `_is_json_content_type`, thread-safe `WeakKeyDictionary` `_endpoint_context_cache`.
- **Commit #2 (`9b41fd9`) — Lab Benchmarks & Initial 70 Edge Tests `[DONE]`**
  - `benchmarks/lab/bench_suite.py`, `baseline_results.json`, DI concurrency, OpenAPI 3.1 fuzzer, encoder edge suites.
- **Commit #3 (`c2cd6f3`) — PR #2: `jsonable_encoder` Hot-Path Optimization + Differential Suite `[DONE]`**
  - `fastapi/encoders.py`, `fastapi/_compat/shared.py`, `tests/lab/test_encoder_differential.py`: `22.67×` large nested dict, `16.50×` small dict, `9.87×` no-model endpoint, thread-safe `pydantic.v1` check, shallow dataclass & recursive `Enum` fixes; 100% byte-for-byte differential verification against `05e6df7`.
- **Commit #4 (`4ca8fd5`) — Surprise Audit 4-Defect Hotfix `[DONE]`**
  - Streaming disconnect yield teardown (`_AsyncGeneratorStreamRunner` + SSE standalone task + sync `CapacityLimiter(1)`), sync event-loop non-blocking offload, OpenAPI callbacks `$ref` + Form union alias fix, strictly backwards-compatible `HTTPBasic`/WS close hardening.
- **Commit #5 (`23819bd`) — Lab Hardening Suites, 20-Route E2E & 500/1,000-Route Startup Benchmarks `[DONE]`**
  - 20-route back-to-back E2E benchmark (`1.16×` normal, `3.38×` with overrides) + 500/1,000-route startup/OpenAPI baseline (`8,117 ms` startup, `3,862 ms` cold `openapi()`).

---

## Active & Upcoming Queue

### Commit #6 — PR #4A: OpenAPI Flat-Model `TypeAdapter` Elimination, Webhook Cache Invalidation & DI Cycle/Cache-Key Hardening `[READY TO COMMIT]`
- **Files**: `fastapi/_compat/v2.py`, `fastapi/applications.py`, `fastapi/dependencies/utils.py`, `fastapi/openapi/utils.py`, `tests/lab/test_large_app_openapi_differential.py`, `benchmarks/lab/large_app_baseline.json`.
- **Status**: `reviewer-agent` **`VERDICT: APPROVE`** granted; finishing 20th multi-inclusion differential test & single-slot full gate, then commit & push to `github`.

### Commit #7 — PR #4B: 1,000-Route Startup & Cold `app.openapi()` Breakthrough `[NEXT]`
- **Files**: `fastapi/routing.py`, `fastapi/_compat/v2.py`, `tests/lab/test_large_app_openapi_differential.py`.
- **Targets**:
  1. Pure-string `_validate_non_empty_paths()` in `APIRouter.include_router()` eliminating 2,000× throwaway `_iter_routes_with_context()` startup builds (preserving `Mount("/")` & empty-path `FastAPIError`).
  2. Safe field-by-field reuse in `_EffectiveRouteContext.from_api_route()` + router-level parameterless dep caching in `_IncludedRouter.effective_candidates()` (strictly guarded on `type(route) is APIRoute`, path-param equality, `_body_field_depends_on_unique_id`, and `APIRoute.get_route_handler` identity).
  3. Lock-protected bounded LRU bare `BaseModel` `TypeAdapter` cache in `fastapi/_compat/v2.py` keyed on `cached_schema is current_schema` (zero leak, zero ABA staleness, zero user-class mutation).
- **Hard Gates**: 100% byte-for-byte `openapi_sha256` match on 500 & 1,000 routes; multi-prefix/multi-depth zero-contamination tests; before-vs-after numbers in `HOURLY_BRIEF.md`; **`UPSTREAM_CANDIDATES.md`** published.

### PR #5 — Realistic 200-Route `uvicorn` Production Workload Benchmark, Profiling & Real-World Bottleneck Optimization `[PLANNED — USER PRIORITY]`
- **Files**: `benchmarks/lab/bench_uvicorn_realistic.py` + targeted core optimizations based on measured real-world bottlenecks.
- **Workload**:
  - ~200 routes across multi-level routers;
  - Multi-layer DI (DB session yield dependency, auth dependency, pagination dependency);
  - Dozens of nested Pydantic v2 models;
  - Realistic mix of CRUD JSON endpoints + `StreamingResponse` (JSONL / SSE / raw streaming).
- **Methodology (Host-Resource Safe)**:
  - Launch single-worker real `uvicorn` on ephemeral localhost port strictly for the benchmark duration and terminate cleanly in `try/finally` (zero lingering processes).
  - Measure real HTTP **throughput (req/s), p50 / p95 / p99 latency, and memory (RSS + peak `tracemalloc`)** back-to-back vs `05e6df7` baseline & profile the live workload.
  - Attack the **measured #1 real-world hotspot** (e.g., nested `_IncludedRouter` $O(D^2 \cdot R)$ route dispatch, ASGI request/response & DI overhead, Pydantic validation/serialization memory churn, or streaming overhead), verify measurable p50/p99 & memory wins, pass red-team gate, push to `github`, and update `UPSTREAM_CANDIDATES.md`.

### PR #6 — High-Complexity Core Modularity & Remaining Audit Tail `[PLANNED]`
- Decompose high-complexity functions (`routing.py`, `dependencies/utils.py`) with 100% backwards-compatible re-exports, plus remaining low-risk OpenAPI / DI edge hardening.
