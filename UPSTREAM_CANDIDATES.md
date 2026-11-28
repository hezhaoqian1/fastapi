# Upstream PR Candidates for `fastapi/fastapi` (`UPSTREAM_CANDIDATES.md`)

> Curated from branch `ai-lab/fastapi-hardening` (based on `fastapi/fastapi@05e6df7`, FastAPI `0.165.0`).
> **Ranking Criteria**: Ordered by **(1) Severity & real-world user impact (especially regressions introduced in recent FastAPI releases)**, **(2) Reviewability / clean blast radius (100% backwards-compatible, zero public API change)**, and **(3) Empirical proof** (`cProfile`, real-`uvicorn` / startup benchmarks, minimal reproducer, and red-team regression suites).
>
> **Packaged Clean Upstream PR Branches (Based Directly on `origin/master` `05e6df7`, Native Tests + Full Gates + Read-Only `APPROVE`)**:
> 1. **`upstream/fix-nested-router-matching-regression`** (`8600b32`, **✅ pushed to `github`**) — Rank #1 below (`5,261 passed, 0 failed`).
> 2. **`upstream/optimize-include-router-startup-openapi`** (`f9fb04a`, **local ready — push after `gh auth refresh`**) — Rank #2 below (`5,265 passed, 0 failed`).
> 3. **`upstream/fix-include-router-duplicate-lifespan-events`** (`ad8e9d7`, **local ready — push after `gh auth refresh`**) — Rank #3 below (`5,274 passed, 0 failed`).

---

## Rank #1 — Fix `0.137.0` (`PR #15745`) Nested `_IncludedRouter` $O(D^2 \cdot R)$ Runtime Re-Matching Regression & Direct `.routes` Invalidation Bug (56% of Real-`uvicorn` ASGI CPU Eliminated!)
- **Lab Source**: Commit `99f7b0d` (**PR #5** — `fastapi/routing.py`, `tests/lab/test_nested_routing_dispatch.py`, `benchmarks/lab/bench_uvicorn_realistic.py`)
- **Upstream Regression Origin (Verified via `docs/en/docs/release-notes.md:967-1013` & `git log`)**:
  - **Introduced in**: **FastAPI `0.137.0` (`2026-06-14`) — `PR #15745`** (*"♻️ Refactor internals to preserve `APIRouter` and `APIRoute` instances"* by `@tiangolo`), which replaced flat route copying in `include_router()` with a nested tree of `_IncludedRouter` wrappers (with follow-ups in `0.137.2` `PR #15785`, `0.139.2` `PR #16013`, `0.142.1` `PR #16414`, `0.143.1` `PR #16484`).
  - **Why this is the #1 highest-value upstream PR**: Every real multi-router production FastAPI app upgrading to `>=0.137.0` silently pays a massive per-request CPU penalty on every HTTP request:
    1. **`D + 1` (4× on 3-level nesting) redundant re-matching per request**: `_IncludedRouter.matches()` traverses all the way to the leaf and **discards** its match (`return match, {}`), forcing `_IncludedRouter.handle()` -> `_handle_selected()` to re-run `_match(scope)` from scratch at every nesting depth!
    2. **Per-request full router-tree walks (`_get_routes_version()`)**: Every `_IncludedRouter._match()` calls `self.original_router._get_routes_version()`, allocating a `set[int]` and recursively traversing the router tree **57 times per single HTTP request** on a 200-route 3-level app!
    3. **Hundreds of `try/finally` `scope["fastapi"]` dict mutations + regex scans per request**: Even sibling routers with disjoint static prefixes (`/api/v1/billing` vs `/api/v1/orders/42`) are fully scanned with `_get_fastapi_scope()` / `_restore_fastapi_scope_key()` on every non-matching `APIRoute`.
    4. **Companion Bug Fix (`_TrackedRouteList`)**: Direct `sub_router.routes.append/pop/insert` and Starlette-inherited `Router.mount()`/`Router.host()` never bumped `_routes_version` on `0.137.0–0.165.0`, leaving included routers serving stale `404`s!
- **Real-`uvicorn` `cProfile` Evidence (200-Route, 3-Level Nested Realistic App)**:
  - **Before (`49dee75` / upstream `0.165.0` routing, 160-request profile window, `0.856s` total `run_asgi` CPU)**:
    ```text
    ncalls      tottime  cumtime  function
    3246/640    0.107    0.479    routing.py:2627(_match)          # 56.0% of TOTAL ASGI CPU!
    443657      0.067    0.070    {built-in method builtins.isinstance}
    33228       0.057    0.110    routing.py:2382(RouteContext.matches)
    9106/3246   0.047    0.073    routing.py:3567(_get_routes_version)   # 57 tree walks/req!
    35994       0.035    0.054    routing.py:1399(_restore_fastapi_scope_key)
    34355       0.035    0.181    routing.py:1772(APIRoute.matches)      # 215 regexes/req!
    36634       0.024    0.037    routing.py:1352(_get_fastapi_scope)
    35077       0.021    0.021    {method 'match' of 're.Pattern' objects}
    ```
  - **After (`99f7b0d` — PR #5)**: **`_IncludedRouter._match()`, `APIRoute.matches()`, `_restore_fastapi_scope_key()`, `_get_routes_version()`, and `re.Pattern.match` ALL VANISHED COMPLETELY from both Top-25 `cumtime` and Top-15 `tottime`!** (`run_asgi` CPU dropped ~5× per call.)
- **Verified Back-to-Back Benchmarks (200-Route Realistic App vs `49dee75`)**:
  - **In-Process `ASGITransport` (2 interleaved pairs, `<0.5%` variance)**:
    - Overall Throughput: **`1,069.7 → 1,541.6 req/s` (`1.44×`, `+44.1%`)**
    - Overall Latency: **p50 `0.771 → 0.499 ms` (`1.55×`)**, **p95 `2.378 → 1.811 ms` (`1.31×`)**, **p99 `3.364 → 2.492 ms` (`1.35×`)**
    - Tail-router buckets: `stream_jsonl` p50 **`1.76×`**, `stream_sse_and_raw` p99 **`1.58×`**; Cold first-request `json_large_nested` **`3.20×`** (`5.42 → 1.69 ms`).
  - **Direct Real Single-Worker `uvicorn` (`trust_env=False`, HTTP/1.1 Keep-Alive, 2 interleaved pairs)**:
    - Overall **p95 `80.50 → 53.09 ms` (`1.52×`)**, **p99 `104.51 → 71.04 ms` (`1.47×`)**, Throughput **`478.0 → 535.3 req/s` (`1.12×`)**
    - Tail-router buckets: `stream_jsonl` p50 **`67.20 → 24.48 ms` (`2.74×`)**, `stream_sse_and_raw` p50 **`46.90 → 23.14 ms` (`2.03×`)**; Cold `json_large_nested` **`2.02×`**.
  - **2-Minute Real-`uvicorn` Steady-State RSS Soak (`86,691` requests over `120.02s`)**:
    - Laser-flat Post-GC RSS **`90.05 → 90.08 MiB` (`+0.030 MiB`, slope `-0.0048 MiB/min`, `open_sessions = 0 / 0`)** — zero per-request caching, zero memory leak!
- **Minimal 30-Line Reproducer (Run Against FastAPI `0.165.0` vs PR #5 `99f7b0d`)**:
  ```python
  import cProfile, pstats
  from fastapi import APIRouter, FastAPI
  from fastapi.testclient import TestClient

  app = FastAPI()
  api = APIRouter(prefix="/api/v1")
  for g in range(4):
      grp = APIRouter(prefix=f"/g{g}")
      for d in range(2):
          dom = APIRouter(prefix=f"/d{d}")
          for r in range(25):  # 4 * 2 * 25 = 200 routes across 3 nesting levels
              dom.add_api_route(f"/r{r}/{{item_id}}", lambda item_id: {"id": item_id}, methods=["GET"])
          grp.include_router(dom)
      api.include_router(grp)
  app.include_router(api)

  client = TestClient(app)
  assert client.get("/api/v1/g3/d1/r24/1").status_code == 200  # warm caches
  prof = cProfile.Profile()
  prof.enable()
  for _ in range(100):
      assert client.get("/api/v1/g3/d1/r24/42").status_code == 200
  prof.disable()
  pstats.Stats(prof).strip_dirs().sort_stats("tottime").print_stats(10)
  # On 0.165.0: ~70,000+ APIRoute.matches() & ~6,000+ _get_routes_version() calls for 100 requests!
  # On 99f7b0d: ~100 matches total; _IncludedRouter._match() disappears from top hotspots!
  ```
- **What the Fix Does & Compatibility Proofs**:
  - Wraps `APIRouter.routes` in `_TrackedRouteList(list)` (`weakref.ref` + `__copy__`) with atomic `_global_routes_version`; adds request-local `_match_plan` (stripped before custom `APIRouter.handle()`, `redirect_slashes`, and leaf dispatch so custom scope/header mutations always re-match cleanly and never observe internal keys); adds version-invalidated pure-string subtree `_static_prefix` pruning + priority-exact O(1) static HTTP dispatch + per-dynamic-route literal prefix checks.
  - Backed by 14 dedicated routing invariant tests (`tests/lab/test_nested_routing_dispatch.py`), zero native test changes, **5,559 passed, 0 failed**, `reviewer-agent` **`APPROVE`**.

---

## Rank #2 — Fix `0.137.0` (`PR #15745`) / `0.137.1` (`PR #15763`) Redundant `include_router()` Startup Builds & Cache Bare `BaseModel` `TypeAdapter`s (8.08× Faster 1,000-Route Startup, 4.24× Faster Cold `/docs`)
- **Lab Source**: Commit `49dee75` (**PR #4B** — `fastapi/routing.py`, `fastapi/_compat/v2.py`, `tests/lab/test_large_app_openapi_differential.py`)
- **Upstream Regression Origin**: Same **`0.137.0` (`PR #15745`) + `0.137.1` (`PR #15763`)** `_IncludedRouter` lineage! `APIRouter.include_router()` validates non-empty paths by eagerly calling `_iter_routes_with_context()` at every nesting level, executing `_populate_api_route_state()` **4,000× for 1,000 routes** (1,000× in `add_api_route`, **2,000× thrown away in nested `include_router()` = 68% of startup**, and **1,000× again in cold `app.openapi()` = 65% of cold `/docs`**!).
- **Review Difficulty**: **Easy-to-Medium** (cleanly splittable into 2 small upstream PRs!)
  - **Sub-PR 2A (~45 lines, trivial review)**: Replace eager `_iter_routes_with_context()` inside `APIRouter.include_router()` with pure-string `_validate_non_empty_paths()` (preserving `Mount("/")` `.rstrip("/")`, `Host`, and nested empty-prefix+empty-path `FastAPIError`). Alone eliminates 2,000 throwaway route builds (~68% of startup!).
  - **Sub-PR 2B (~260 lines, self-contained)**: Safe field-by-field reuse in `_EffectiveRouteContext.from_api_route()` (strictly guarded on `type(route) is APIRoute`, path-param set equality, `_body_field_depends_on_unique_id`, and `APIRoute.get_route_handler` identity) + lock-protected bounded LRU (`maxsize=2048`) bare `BaseModel` `TypeAdapter` cache in `fastapi/_compat/v2.py` keyed on `core_schema` object identity (`cached[0] is current_schema` — zero `WeakKeyDictionary` leak, zero `model_rebuild()` staleness).
- **Verified Impact (1,000 routes, 40 domains, 92 schemas, 1.16 MB OpenAPI 3.1 JSON)**:
  - **App Startup**: `8,117.42 ms → 1,004.80 ms` (**8.08× faster**, `-87.6%`)
  - **Cold `app.openapi()` (First `/docs`)**: `3,862.43 ms → 911.75 ms` (**4.24× faster**, `-76.4%`)
  - **Total Cold-Start-to-`/docs`**: `11.98 s → 1.92 s` (**6.25× faster**)
  - **Byte-for-Byte OpenAPI 3.1 Proof**: Canonical `SHA-256` **`EXACT`** (`3cdd5d18...` on 1,000 routes, `f24a5aca...` on 500 routes); `_populate_api_route_state()` dropped from **`4,000 → 1,000` calls**.
  - Backed by 25 multi-depth / triple-inclusion isolation tests (`tests/lab/test_large_app_openapi_differential.py`).

---

## Rank #3 — Fix P0 `APIRouter.include_router()` Duplicate $(D+1)\times$ `on_startup`/`on_shutdown` Execution & Isolated Diamond Lifespan Deduplication (`upstream/fix-include-router-duplicate-lifespan-events` @ `ad8e9d7`)
- **Packaged Upstream Branch**: **`upstream/fix-include-router-duplicate-lifespan-events`** (`ad8e9d7` on `origin/master` `05e6df7` — `fastapi/routing.py`, `tests/test_router_events_deduplication.py`; also landed in lab commit `7b1058e`)
- **Review Difficulty**: **Easy** (~130 lines, zero dependencies on other PRs, eliminates pre-existing `# type: ignore` / `# ty: ignore` on `_merge_lifespan_context`, completes the 3-PR `include_router()` hardening trilogy!)
- **What It Fixes**:
  - `APIRouter.include_router()` copied `router.on_startup` and `router.on_shutdown` onto the parent router even though `_merge_lifespan_context()` ALREADY invokes child `_DefaultLifespan` / custom `lifespan`, executing child startup & shutdown handlers `2×` at depth 1, `3×` at depth 2, `4×` at depth 3 (breaking DB pool initialization, migrations, and cron schedulers).
  - Removes the redundant 4-line copy loop and deduplicates shared/diamond `_DefaultLifespan` routers via `_active_default_lifespans` (`ContextVar[set[int] | None]`) + `_DefaultLifespanContext` + `_MergedLifespan` + `_IsolatedLifespanContext` (suspending the internal ContextVar around user `on_startup`/`on_shutdown`, custom `lifespan`, background tasks spawned during startup, rollback teardown, and running apps).
- **Verified**: **5,274 passed, 41 skipped, 1 xfailed, 0 failed** (including 27 new tests reaching **100% line & branch coverage** on both `asyncio` and `trio`), `mypy`/`ty`/`ruff` 0 errors, read-only `diff-reviewer` **`APPROVE`**.

---

## Rank #4 — Skip Per-Request `get_dependant()` Rebuilds When Unoverridden + Thread-Safe `_endpoint_context_cache` (3.38× Faster E2E Under `dependency_overrides`, Real Concurrency Bug Fix)
- **Lab Source**: Commit `3dadebc` (`fastapi/dependencies/utils.py`, `fastapi/routing.py`, `+194/-134`)
- **Review Difficulty**: **Very Easy** (small, localized, huge win for every pytest suite & production app using `dependency_overrides`!)
- **What It Fixes & Speeds Up**:
  1. **Bug Fix (`_endpoint_context_cache`)**: Fixes concurrent in-place mutation + ABA `id()` reuse on cached `endpoint_ctx` dicts (`WeakKeyDictionary` + `TypeError` fallback + lazy `.copy()` on error paths only).
  2. **Hot-Path Perf**: Skip per-request `get_dependant()` rebuilds in `solve_dependencies()` when `original_call not in overrides` (preserving live mid-request override mutations & nested overrides), guard empty `path`/`query`/`header`/`cookie` param extraction, bypass `deepcopy()` for exact immutable scalar defaults, and add RFC-equivalent ASCII fast path `_is_json_content_type()` before `email.message.Message()`.
- **Verified Impact**: **20-Route E2E with `dependency_overrides`**: `286.7 → 970.3 req/s` (**3.38× throughput**, p50 **3.96×**); `di_solve_overrides_active` **5.91×**; removed 1 `# type: ignore`.

---

## Rank #4 — `solve_dependencies()` 5.29× Hot-Path Acceleration: Lazy `Response()`, Frozen `_DependantRuntimeCache`, Lazy `_ParamFieldMeta`, and `__slots__` Concurrency Context Managers
- **Lab Source**: Commit `d41058d` (**PR #7** — `fastapi/dependencies/{models,utils}.py`, `fastapi/concurrency.py`, `fastapi/_compat/v2.py`, `fastapi/routing.py`, `tests/lab/test_di_runtime_cache_and_lazy_response.py`)
- **Review Difficulty**: **Medium** (100% backwards-compatible, including `dataclasses.fields(SolvedDependency)` & `dataclasses.replace()` `logfire` telemetry compatibility; backed by 17 DI semantic-lock tests verified identically on unmodified `965b14e` AND PR #7)
- **What It Speeds Up**:
  1. Lazy `Response()` allocation & sibling/override upward propagation via slotted `_SolvedDependencyBase` + `@dataclass(init=False)` `SolvedDependency` (skips dummy `Response()`/`MutableHeaders` on every non-mutating request).
  2. Single frozen `_DependantRuntimeCache` slot on `Dependant` pre-wrapping `asynccontextmanager(call)`/`contextmanager(call)` (eliminating per-request `functools.wraps()`), pre-computing `oauth_scopes` tuple (copied to fresh `list` per request), and static `cache_key` validated on `(call is, scope ==)` and bypassed under `dependency_overrides`.
  3. Lazy `_ParamFieldMeta` on `ModelField` (preserving `Json[list[...]]` asymmetry & `convert_underscores`) + `__slots__` `AbstractAsyncContextManager` classes in `fastapi/concurrency.py`.
- **Verified Real-`uvicorn` Impact (200-Route Realistic App)**: `solve_dependencies()` **`5.29×` faster** (`0.185s → 0.035s` across `817/200` calls); cumulative `run_asgi` CPU **`7.02×` lower** (`0.856s → 0.122s`, `4.50×` fewer Python calls); peak real-`uvicorn` run **`797.9 req/s`**, **p50 `11.68 ms`**, **p99 `47.03 ms`** (`5,593` passed, 0 failed).

---

## Rank #5 — Deterministic Streaming Cleanup on Disconnect + Single-Stream SSE Consolidation & ASGI 2.4 `ClientDisconnect` Fix (High-Severity Bug Fixes + 1.17× Real-`uvicorn` p99 Speedup)
- **Lab Source**: Commits `4ca8fd5` & `965b14e` (**PR #6** — `fastapi/routing.py`, `fastapi/sse.py`, `fastapi/dependencies/utils.py`, `tests/lab/test_surprise_audit_fixes.py`, `tests/lab/test_streaming_hardening.py`)
- **Review Difficulty**: **Medium** (well-isolated helpers, backed by **37 deterministic red-to-green tests** — zero flaky sleeps!)
- **What It Fixes & Speeds Up**:
  1. **Resource / DB Connection Leak Fix (`4ca8fd5`)**: Guarantees async/sync JSONL, SSE, and raw streaming generator `finally: await ...` cleanup executes BEFORE `scope="request"` yield dependencies unwind on client disconnect or downstream exception.
  2. **Event-Loop Freeze Fix (`4ca8fd5`)**: Combines sync `field.validate` + `serializer` into a single `run_in_threadpool` hop and offloads non-primitive sync `jsonable_encoder`, sync SSE items, and disk-spooled `UploadFile.file.tell()` off the async event loop.
  3. **ASGI 2.4 `ClientDisconnect` Fix + SSE / Async Runner Streamlining (`965b14e`)**: Fixes AnyIO `TaskGroup` wrapping ASGI 2.4 `ClientDisconnect` into `ExceptionGroup`, consolidates SSE to a single `MemoryObjectStream(1)` with `receive_nowait()` + `checkpoint()` (eliminating `_keepalive_inserter` task & per-event `fail_after()` timers while preserving dynamic `_PING_INTERVAL`), adds zero-decode plain-JSON SSE framing, streamlines `_AsyncGeneratorStreamRunner` (`__slots__` with immediate zero-cycle refcount reclamation), defers sync `CapacityLimiter(1)`, and avoids `_normalize_non_finite_floats()` deep copies on finite JSON.
- **Verified Direct Real-`uvicorn` Impact (`965b14e` vs `99f7b0d`, 200-route interleaved)**: **1.13×** overall throughput (`438.4 → 494.2 req/s`), **1.15×** p50, **1.17×** overall p99 (`85.87 → 73.62 ms`), **1.17×** `stream_sse_and_raw` p99, **1.29×** `json_large_nested` p99, **2.69×** fewer AnyIO `_run_coro` steps, **-36.0%** event-loop callbacks, **9.6×** lower `tracemalloc` peak (`4.464 → 0.464 MiB`).

---

## Rank #6 — OpenAPI 3.1 Callbacks `$ref` & Form Union Fixes + Dynamic Webhook Cache Invalidation + DI Cycle Detection (Clean, Surgical Bug Fixes)
- **Lab Source**: Commits `4ca8fd5` & `ae6115a` (`fastapi/openapi/utils.py`, `fastapi/applications.py`, `fastapi/_compat/v2.py`, `fastapi/dependencies/utils.py`)
- **Review Difficulty**: **Very Easy** (splittable into 3 tiny 20–50 line PRs!)
  - **5A (Callbacks & Webhooks OpenAPI)**: Merge `cb_security_schemes` & `cb_definitions` from `route.callbacks` (fixes dangling `$ref: HTTPValidationError`), merge same-name callbacks, track `(router_version, webhooks_version)` in `FastAPI.openapi()`, guard `status_code = "200"` & `getattr(field_info, "example", _Unset)`.
  - **5B (`get_definitions()` Unhashable Metadata & Cross-Mode Fix)**: Mode-separated `validation_input_types` / `serialization_input_types` filtered by `not f.field_info.metadata and lenient_issubclass(..., (BaseModel, Enum))` (fixes `TypeError` on `Annotated[str, {"meta": 1}]`).
  - **5C (DI Correctness Hardening)**: Iterative cycle-safe `get_flat_params()`, static & runtime `dependency_overrides` cycle detection (`FastAPIError`), `functools.partial` unwrap, `copy(value)` for shared default `FieldInfo`, and preserving original `sub_dependant.call` at index `0` of `sub_dependant_cache_key`.

---

## Rank #7 — `jsonable_encoder` Hot-Path Kernel + Thread-Safe `pydantic.v1` Check + Dataclass/Enum Fixes (Up to 22.67× Faster, 100% Byte-for-Byte Differential Proof)
- **Lab Source**: Commit `c2cd6f3` (`fastapi/encoders.py`, `fastapi/_compat/shared.py`, `tests/lab/test_encoder_differential.py`)
- **Review Difficulty**: **Medium** (de-risked by verbatim `05e6df7` byte-for-byte differential oracle across 100+ Pydantic flag & type matrices)
- **Verified Impact**: `enc_large_nested_dict` **22.67×** | `enc_small_dict` **16.50×** | `enc_dataclass_nested` **11.30×** | `req_return_large_dict_no_model` **9.87×** | removes thread-unsafe `warnings.catch_warnings()` per fallback in `is_pydantic_v1_model_instance`, fixes dataclass class-object crash / non-deepcopyable fields / nested dataclass `custom_encoder` / non-primitive `Enum.value`, removes 2 `# type: ignore` / `# ty: ignore`.

---

## Rank #8 — Strictly Backwards-Compatible Security & WebSocket `HTTPException` Hardening
- **Lab Source**: Commit `4ca8fd5` (`fastapi/security/{http,api_key,open_id_connect_url}.py`, `fastapi/exception_handlers.py`, `fastapi/routing.py`, `tests/lab/test_security_and_websocket.py`)
- **Review Difficulty**: **Easy** (strictly rejects only illegal inputs; deliberately preserves `OAuth2*Bearer` empty-token behavior 100% unchanged!)
- **What It Fixes**: `HTTPBasic` RFC 7617 UTF-8 + strict `b64decode(validate=True)` + CR/LF `realm` `ValueError` + RFC 9110 escaping; `APIKey*`/`OpenIdConnect` raising `fastapi.HTTPException`; post-accept WebSocket `HTTPException` closing cleanly with `WS_1008_POLICY_VIOLATION` instead of 500 ASGI crash.

---

## Rank #9 — Bonus Tiny Upstream-Only PR: Eliminate Throwaway `get_model_fields()` Builds in `get_flat_models_from_model()`
- **Lab Source**: Discovered during PR #4A (`fastapi/_compat/v2.py:481-515` + 1-line test update in `tests/test_computed_fields.py:269`)
- **Review Difficulty**: **Trivial (~15 lines!)**
- **Impact**: Walking `model.model_fields.values()` directly eliminates an additional **~200–530 ms** off 500–1,000-route cold `app.openapi()` (`528 ms` profiled in post-PR #4B `cProfile`); requires updating `tests/test_computed_fields.py:269` (`assert build_counts == [0, 0]`), which is intentionally left for upstream because our lab obeys Iron Rule #1 (zero native test edits).

---

## Additional Landed Hardening (Commit `7b1058e` — PR #8 Remaining Fixes & Round-2 Surprise Audit)
- **Additional Clean Small-PR Candidates from `7b1058e`** (each easily splittable into a 10–60 line upstream PR):
  1. `AsyncExitStackMiddleware` restoring outer `scope[self.context_name]` outside `async with AsyncExitStack()` (`fastapi/middleware/asyncexitstack.py`).
  2. `format_sse_event()` & `ServerSentEvent` CR/LF/NUL & `retry` validation (`fastapi/sse.py`).
  3. `_FrontendRouteGroup` closing `function_stack` before static response streaming with `FastAPIError` auth-bypass guard (`fastapi/routing.py`).
  4. `get_websocket_app()` executing `BackgroundTasks` (including `scope="function"` teardown-scheduled tasks) before `request_stack` closes (`fastapi/routing.py`).
  5. `_ThreadpoolContextManager` / `_DeferredThreadpoolContextManager` cancellation-safe `__aenter__` cleanup on AnyIO & raw `asyncio.Task.cancel()` (`fastapi/concurrency.py`) + decorated sync `yield`/streaming off-event-loop offloading.
  6. `_core_schema_has_computed_fields` + `typing_extensions.is_typeddict` fixing `@computed_field` OpenAPI 3.1 omission under `separate_input_output_schemas=False` (`fastapi/_compat/v2.py`).
  7. `_get_multidict_value` `isinstance(value, Sized)` fixing HTTP 500 `TypeError` -> 422 on multipart file upload for `Form()` `Json[list[...]]` (`fastapi/dependencies/utils.py`).
