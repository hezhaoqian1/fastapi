# Architecture & Steering Decisions (`DECISIONS.md`)

> Records all human steering decisions, architectural trade-offs, and branch invariants for `ai-lab/fastapi-hardening`.
> Whenever the user provides hourly guidance or course corrections, record the decision here with timestamp and sync it immediately via `send_message` to all 3 persistent subagents.

## Lab Iron Rules (Round 0 — 2026-11-27 12:18+08:00)

- **Branch isolation**: All work lives exclusively on `ai-lab/fastapi-hardening` branched from `master` (`05e6df7`, FastAPI `0.165.0`). Never modify `master`.
- **100% Backwards Compatibility**: Never break public decorator signatures, return types, documented behavior, or existing native tests.
- **Zero Cheating Gate**:
  - Never delete/weaken native test assertions or add `.skip`/`xfail`.
  - Never add `# type: ignore`, `# noqa`, `Any` cheats, or stub logic.
  - Every `git commit` must pass: (1) full native test suite + `tests/lab/` + `mypy fastapi` + `ty check` + `ruff check` + `ruff format --check`, and (2) independent read-only `reviewer-agent` line-by-line `APPROVE`.
- **Strict Agent Ownership**:
  - Coordinator (Main): tracking docs, archaeology, PR slicing, verification, sole `git commit`.
  - Slot 1 (`fastapi-core-agent`): `fastapi/` core source only.
  - Slot 2 (`fastapi-test-bench-agent`): `tests/lab/` and `benchmarks/lab/` only.
  - Slot 3 (`reviewer-agent`): read-only audits & diff reviews (`APPROVE` / `REQUEST_CHANGES`).

## User Steering Log

### [2026-11-27 13:10+08:00] Host Resource & Concurrency Constraints (MANDATORY FOR ALL ROUNDS)
- **Context**: Host is concurrently running 10 labs (~93% commit memory, 100% CPU). Unthrottled concurrency risks OOM kills.
- **Hard Operational Rules (Goals Unchanged)**:
  1. **Cap test/lint/type concurrency**:
     - `pytest`: run **without xdist** for targeted tests, and **never exceed `-n 2`** (`-n 2 --dist loadgroup` max, or serial) for full runs.
     - `mypy` / `ty` / `ruff`: run **only one instance at a time** (never run `mypy` and `pytest` concurrently).
  2. **Single-slot heavy task queue**: Across this entire workspace, **at most 1 heavy task** (full test suite, benchmark run, typecheck, or build) may execute at a time. Subagents MUST request/queue with the Coordinator before running full tests or benchmarks; targeted lightweight checks should run sequentially.
  3. **Zero lingering processes & lightweight benchmarks**: Immediately terminate any unused dev server, watcher, or browser instance (none used in this FastAPI lab). Use small-scale benchmark parameters during iteration (e.g., `--filter ... --rounds 3 --warmup 1 --scale 0.5`), and run full comparison benchmarks strictly one-at-a-time under Coordinator scheduling.
  4. **Synced to all 3 subagents**: Broadcast via `send_message` to `fastapi-core-agent`, `fastapi-test-bench-agent`, and `reviewer-agent`.

### [2026-11-27 13:30+08:00] Hour 1 Check-In — Hour 2 Priority Direction
- **Backwards Compatibility Mandate**: Strictly preserve 100% public decorator APIs and Starlette/Pydantic runtime & OpenAPI snapshot compatibility.
- **Hour 2 Primary Focus**:
  1. Complete red-team review, single-slot verification, and commit of **PR #1** (`dependencies/utils.py` + `routing.py` DI/request hot-path & `_endpoint_context_cache` concurrent mutation fix) plus `benchmarks/lab/` & `tests/lab/` DI/concurrency + OpenAPI 3.1 Fuzzer suites.
  2. Execute **PR #2** (`jsonable_encoder` & response serialization hot-path measurable speedup + `dataclasses`/`Enum`/`pydantic.v1` thread-safety fixes) with verified before/after benchmark diffs.
  3. Advance **OpenAPI 3.1 generic/recursive/alias Schema Fuzzer + callback/cold-start PR** and **`dependencies/utils.py` complex nesting, cycle detection & concurrent cache isolation hardening**.
- **Synced to all 3 subagents**: Broadcast immediately via `send_message` to Slots 1, 2, and 3.

### [2026-11-27 16:02+08:00] User Surprise Quality Audit Mandate (HIGHEST PRIORITY)
- **Trigger**: User requested an immediate anti-fluff surprise audit (`【FastAPI 防糊弄突击抽检】`) after the 2-hour API quota reset.
- **Required Deliverables Before Reporting Complete**:
  1. Present real `git diff` + new `pytest` test cases for the 2 most core functions modified so far (`solve_dependencies` + `get_request_handler`/`_is_json_content_type`/`_extract_endpoint_context`, and `jsonable_encoder` once committed).
  2. Have read-only `reviewer-agent` strictly re-audit recent commits (`3dadebc`, `9b41fd9`) + core modules and surface **at least 3 genuine, line-numbered defects** across: (a) yield dependency cleanup missed on client disconnect/exception, (b) sync function blocking the async event loop, (c) Pydantic alias/union generating invalid OpenAPI Schema, (d) OAuth2/Header malformed input returning 500 instead of 401/422 (or auth protocol crash).
  3. Write failing reproduction tests for all 3+ defects, fix them cleanly with 100% backwards compatibility, pass full single-slot verification (`pytest -n 2`, `mypy`, `ty`, `ruff`), obtain fresh `reviewer-agent` `VERDICT: APPROVE`, commit, and report.

### [2026-11-27 16:05+08:00] Hourly Check-In — Post-Reset Priority Alignment
- **Backwards Compatibility Mandate**: Reaffirmed 100% public decorator API & Starlette/Pydantic backwards compatibility + strict single-slot heavy-task / `pytest -n <= 2` ops discipline.
- **Immediate Execution Sequence**:
  1. Complete Surprise Audit (3+ red-team defects reproduced, fixed, re-approved & committed).
  2. Complete red-team review, single-slot full verification & formal benchmark comparison, and commit of **PR #2** (`fastapi/encoders.py` + `fastapi/_compat/shared.py` — `jsonable_encoder` measurable speedup & serialization fixes).
  3. Advance DI nested/concurrent cache isolation + cycle detection (`dependencies/utils.py`) and OpenAPI 3.1 Schema Fuzzer & fixes (`openapi/utils.py`, `_compat/v2.py`).
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-27 16:36+08:00] User Quality & Compatibility Ruling (Differential Testing, OAuth2 Policy, E2E Benchmark)
1. **Mandatory Byte-for-Byte Differential Test Before Committing PR #2 (`jsonable_encoder`)**:
   - Build `tests/lab/test_encoder_differential.py` embedding the unmodified `05e6df7` reference `jsonable_encoder` and asserting **100% exact value + exact Python `type()` + byte-for-byte `json.dumps(..., sort_keys=True)` identity** across: timezone-aware/naive `datetime`/`date`/`time`/`timedelta`, `Decimal` (int/float/NaN/±Inf), `Enum`/`StrEnum`/`IntEnum`, `UUID`, `Path`/`PurePath`, `bytes`, flat & nested `dataclass`, Pydantic `BaseModel` across all combinations of aliases + `by_alias` + `exclude_none` + `exclude_unset` + `exclude_defaults` + `include`/`exclude`, `custom_encoder`, nested containers (`dict`/`list`/`tuple`/`set`/`frozenset`/`deque`/generator/`OrderedDict`/`NamedTuple`), and `None`/`bool`.
   - Deliberate bug fixes (dataclass class-object `ValueError`, non-deepcopyable dataclass fields / nested dataclass `custom_encoder`, non-primitive `Enum.value`) are verified separately and explicitly documented.
2. **Strict Backwards-Compatibility Principle on Auth / Security (Defect #4 Ruling)**:
   - **Principle**: Reject ONLY genuinely invalid/illegal inputs; NEVER break existing valid/accepted usage.
   - **REVERT / DO NOT CHANGE `OAuth2PasswordBearer` & `OAuth2AuthorizationCodeBearer` empty token handling**: Existing apps may intentionally receive `""` from `Authorization: Bearer` and perform custom downstream validation/error responses. Turning `200 ""` into `401` is a breaking behavior change -> **KEEP upstream behavior 100% unchanged**.
   - **KEEP strictly backwards-compatible illegal-input fixes ONLY**:
     - `HTTPBasic`: RFC 7617 UTF-8 decoding (strict superset of ASCII), strict `b64decode(validate=True)` (rejects only illegal non-base64 garbage chars), `realm` CR/LF rejection (illegal HTTP header causing 500 `LocalProtocolError`) & RFC 9110 quote/backslash escaping.
     - `APIKey*` & `OpenIdConnect`: raise `fastapi.exceptions.HTTPException` (direct subclass of `starlette.exceptions.HTTPException`, 100% backwards-compatible).
     - `http_exception_handler` on WebSocket: close with `WS_1008_POLICY_VIOLATION` ONLY when `websocket.application_state == WebSocketState.CONNECTED` (where returning `JSONResponse` crashes ASGI with 500), preserving pre-accept Starlette 1.7.0 `WebSocketDenialResponse` 100%.
   - **Priority**: Streaming disconnect yield cleanup (Defect #1) is top priority alongside event-loop non-blocking (Defect #2) and OpenAPI form/callback validity (Defect #3).
3. **Realistic End-to-End Application Benchmark (`benchmarks/lab/bench_e2e_app.py`)**:
   - ~20-route realistic app (nested `APIRouter`s, DI + yield dependencies, Pydantic request/response models, dict-return endpoints, auth/pagination) benchmarked with `httpx.AsyncClient(transport=httpx.ASGITransport(app=app))` under bounded concurrency, measured apples-to-apples back-to-back against unmodified `05e6df7` to quantify true end-to-end RPS & p50/p95 impact.
- **Synced to all 3 subagents**: Broadcast immediately via `send_message`.

### [2026-11-27 17:07+08:00] User Steering — Commit Slicing, Back-to-Back E2E Benchmark & Large-App (500–1000 Routes) Startup/OpenAPI Profiling
1. **Immediate Atomic Commit Slicing**:
   - Split queued working-tree changes (~1,000+ lines) into clean, red-team-approved atomic commits:
     - Commit #3: **PR #2** (`fastapi/encoders.py`, `fastapi/_compat/shared.py`, `tests/lab/test_encoder_differential.py`, `tests/lab/test_encoder_edge_cases.py`) — differential `PydanticSerializationError` exception equivalence already added.
     - Commit #4: **Surprise Audit 4-Defect Hotfix** (`fastapi/routing.py`, `fastapi/dependencies/utils.py`, `fastapi/openapi/utils.py`, `fastapi/security/{http,api_key,open_id_connect_url}.py`, `fastapi/exception_handlers.py`) after final `reviewer-agent` `APPROVE`.
     - Commit #5: **Lab Hardening Suites & 20-Route E2E Benchmark** (`tests/lab/test_surprise_audit_fixes.py`, `tests/lab/test_security_and_websocket.py`, `tests/lab/test_di_lifecycle_and_concurrency.py`, `benchmarks/lab/bench_e2e_app.py`).
2. **Back-to-Back 20-Route E2E Benchmark (`HOURLY_BRIEF.md`)**:
   - Immediately after committing, run `benchmarks/lab/bench_e2e_app.py` back-to-back on the exact same machine & Python `venv` comparing unmodified `05e6df7` vs current HEAD (multiple rounds, median throughput req/s + p50/p95/p99 latency + `--with-overrides` variant) and publish results in `HOURLY_BRIEF.md`.
3. **Next Major Workstream — Large-App (500–1,000 Routes) Startup & OpenAPI Cold Generation**:
   - **Measure & profile FIRST**: build `benchmarks/lab/bench_large_app_startup.py` (500 & 1,000 routes across nested routers, shared models, DI, security) measuring startup/route-registration time, first `app.openapi()` time, and `cProfile` top hotspots before optimizing.
   - **Hard Invariant**: Generated OpenAPI JSON document MUST remain **100% byte-for-byte identical** (`sha256` & full JSON equality) before vs after any startup/OpenAPI optimization.
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-27 17:36+08:00] User Steering — GitHub Fork Auto-Push Rule & Frequent Commit Discipline
- **GitHub Fork Sync**: User forked the repo to `hezhaoqian1/fastapi` with local remote `github`.
  - **Mandatory after every commit**: Coordinator runs `git push github ai-lab/fastapi-hardening`.
  - **Hard prohibitions**: NEVER `--force` / `--force-with-lease` push, and NEVER push anything to upstream `origin` (`fastapi/fastapi`).
- **Small, frequent commits**: Keep working tree lean; split completed work into atomic red-team-approved commits promptly rather than accumulating large uncommitted diffs.

### [2026-11-27 18:06+08:00] User Steering — PR #4B 1,000-Route Startup/OpenAPI Hard Gates & `UPSTREAM_CANDIDATES.md`
- **Multi-inclusion isolation gate**: Cover multi-level nested `include_router`, same `APIRouter` included at multiple locations with distinct `prefix`es (including different `{path_param}` prefixes!) and distinct `dependencies` — guarantee zero cross-prefix cache contamination.
- **Byte-for-byte OpenAPI JSON gate**: Verify exact canonical `openapi_sha256` match across both 500 & 1,000 routes + differential tests.
- **Deliverables**:
  1. Publish 1,000-route before-vs-after Startup & first `/docs` (`app.openapi()`) comparison numbers in `HOURLY_BRIEF.md`.
  2. Create `UPSTREAM_CANDIDATES.md` curating verified, high-leverage PR candidates ready to submit upstream to `fastapi/fastapi`.
  3. Run `git push github ai-lab/fastapi-hardening` immediately after every commit.

### [2026-11-27 21:21+08:00] User Steering — Real-World 200-Route `uvicorn` Workload Profiling & Continuous `UPSTREAM_CANDIDATES.md`
1. **Finish PR #4A + PR #4B cleanly first**:
   - Multi-layer `include_router` + same `APIRouter` mounted under different prefixes fully tested for zero cross-prefix contamination;
   - `openapi.json` strictly byte-for-byte identical (`openapi_sha256` EXACT MATCH);
   - Publish 1,000-route before-vs-after Startup & cold `app.openapi()` numbers in `HOURLY_BRIEF.md`.
2. **Shift next to Real-World Production Workload Profiling (Real `uvicorn`!)**:
   - Build a realistic 200-route business-like FastAPI application featuring:
     - Multi-layer DI (DB session yield dependency, auth dependency, pagination dependency),
     - Dozens of nested Pydantic v2 models,
     - A realistic mix of JSON CRUD routes + `StreamingResponse` (JSONL / SSE / raw streaming).
   - Spin up a **real `uvicorn` server** (single worker, cleanly started for the benchmark window and **immediately terminated** afterwards per host resource constraints — zero lingering servers!) and load-test over real local HTTP to measure **p50 / p99 latency, throughput, and memory (process RSS & tracemalloc/peak memory)**.
   - Profile under this realistic `uvicorn` workload to locate the **actual slowest real-world bottleneck**, optimize it cleanly with 100% backwards compatibility, and prove real before-vs-after p50/p99 & memory improvements.
3. **Continuously curate `UPSTREAM_CANDIDATES.md`**:
   - Rank the **highest-value, easiest-to-review** upstream-ready PRs at the top; update as new verified wins land.
4. **GitHub Auto-Push**: Always `git push github ai-lab/fastapi-hardening` immediately after every commit (never force push, never touch `origin`).
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-27 21:51+08:00] User Steering — Cold First-Request Latency, Steady-State RSS Soak & Immediate `HOURLY_BRIEF.md` Update
1. **Cold First-Request Latency (Serverless / Scale-to-Zero Metric)**:
   - `benchmarks/lab/bench_uvicorn_realistic.py` MUST record subprocess cold-boot time (`server_boot_ms`) AND the **very first request latency** after cold startup (BEFORE warmup) for **every route category** (`json_crud_small`, `json_large_nested`, `stream_jsonl`, `stream_sse_and_raw`, plus cold `/openapi.json` & `/docs`).
2. **Steady-State Memory Leak / Soak Verification**:
   - Run sustained multi-minute continuous mixed traffic (`--soak-seconds 120`–`180`) sampling server process RSS periodically (plus post-GC start/end RSS delta & MiB/min slope) to verify RSS stabilizes flat with **zero memory leak** (leaks are higher severity than latency).
3. **Keep `HOURLY_BRIEF.md` Fresh**: Update immediately after PR #4A (`ae6115a`) and again after PR #4B and PR #5.
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-27 22:21+08:00] User Steering — Memory-First Gate (Start/Mid/End `tracemalloc` Diff) -> Worst-p99 Bucket Isolation & Profiling
1. **Memory-First Discipline**: Always inspect steady-state RSS first; if RSS drifts upward, take start/mid/end `tracemalloc` snapshots and diff (`compare_to("lineno")`) to pinpoint and fix any leak before latency work. (Pre-PR #5 2-min soak over 7,279 requests verified flat RSS `90.00 -> 89.68 MiB`, `-0.32 MiB`, `open_sessions = 0`.)
2. **Worst-p99 Bucket Isolation**: With memory flat, isolate the single worst-p99 route category (`stream_jsonl` `145.3 ms` / `stream_sse_and_raw` `128.8 ms` in pre-PR #5 baseline), profile where its time goes (routing vs DI vs validation vs serialization vs response write), and optimize the largest measured contributor.
3. **GitHub Auto-Push**: Always `git push github ai-lab/fastapi-hardening` after every commit.
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-28 03:26+08:00] User Steering — PR #7 Mandatory 5-Pillar DI Semantic Lock & Pre/Post Equivalence Verification
1. **5 Mandatory DI Semantics Locked Before PR #7 Merge**:
   - (a) `yield` dependency teardown ordering (LIFO, `scope="function"` vs `scope="request"`) & exception propagation/suppression;
   - (b) Per-request dependency caching (`use_cache=True` vs `use_cache=False`, diamond DAGs, scope-partitioned keys);
   - (c) `dependency_overrides` (nested, shared-mock non-collision, `Response`-injecting overrides);
   - (d) `Security` scope merging across nested dependencies & per-request list isolation;
   - (e) `BackgroundTasks` receiving dependency values with exact `scope="function"` (closed before task) vs `scope="request"` (open during task, closed after) lifecycle.
2. **Pre- vs Post-Optimization Equivalence Lock**: Verify the entire `test_di_runtime_cache_and_lazy_response.py` suite passes 100% identically on BOTH unmodified `965b14e` (detached worktree) AND PR #7!
3. **200-Route Real-`uvicorn` Before/After Comparison**: Benchmark PR #7 back-to-back vs `965b14e` (plus `ASGITransport` + RSS/leak check), commit, and push to `github`.
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-28 03:57+08:00] User Steering — Clean Standalone `upstream/<desc>` PR Branches on Fork (`hezhaoqian1/fastapi`)
1. **After PR #7 and PR #8 land on `ai-lab/fastapi-hardening`**, package the **Top 3 highest-value upstream PR candidates** from `UPSTREAM_CANDIDATES.md` into **3 clean, independent branches** named `upstream/<short-desc>`:
   - Based cleanly on **latest upstream `master`** (`git fetch origin master` -> branch from `origin/master`; never touch local `master` or push to `origin`!).
   - Each branch contains **ONLY** that single focused change + its native-style FastAPI tests under `tests/` (zero lab tracking docs, zero unrelated diffs).
   - Commit messages follow **FastAPI upstream gitmoji/PR conventions**.
   - Every `upstream/*` branch must pass full `ruff` / `ty` / `mypy` / `pytest -n 2` + `reviewer-agent` `APPROVE`.
   - Push ONLY to fork remote **`github`** (`git push github upstream/<short-desc>`), NEVER to upstream `origin`, NEVER force push.
2. **Candidate Top-3 Branches**:
   - `upstream/fix-nested-router-matching-regression` (Rank #1: `0.137.0` `PR #15745` $O(D^2 \cdot R)$ nested routing + `_TrackedRouteList`)
   - `upstream/optimize-include-router-startup-openapi` (Rank #2: `0.137.0`/`0.137.1` 4,000× startup/OpenAPI rebuild elimination + bare `TypeAdapter` LRU)
   - Third highest-impact clean standalone PR selected after PR #7 & PR #8 verify (e.g., `include_router()` duplicate `on_startup`/`on_shutdown` regression fix completing the `0.137.0` `include_router()` trilogy, or `solve_dependencies()` optimization).
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-28 05:42+08:00] User Surprise Quality Audit & Hourly Check-In (Post-API-Outage Recovery)
1. **Immediate Quality Audit Mandate**:
   - Present real diffs + new `pytest` cases of the 2 most core recently modified functions (`solve_dependencies()` in `d41058d` + PR #8 `routing.py`/`sse.py`/`asyncexitstack.py`).
   - Dispatch `reviewer-agent` for a fresh strict red-team audit of recent commits (`965b14e`, `d41058d`, PR #8) + core modules to surface **at least 3 genuine, line-numbered hazards** across: (a) `yield` cleanup missed on client disconnect/exception, (b) sync function blocking async event loop, (c) Pydantic alias/union invalid OpenAPI Schema, (d) OAuth2/Header malformed input returning 500 instead of 401/422.
   - Add deterministic failing reproducer tests, fix all confirmed hazards cleanly (100% backwards-compatible, zero native test weakening, never bypass git hooks), re-pass full gates + `reviewer-agent` `VERDICT: APPROVE`, commit & `git push github ai-lab/fastapi-hardening`.
2. **Next Priority After Audit + PR #8 Land**:
   - Package & push the Top 3 clean standalone `upstream/<short-desc>` branches from `origin/master` strictly to fork `github` (`hezhaoqian1/fastapi`), never force-push, never push to `origin`.
- **Synced to all 3 subagents**: Broadcast via `send_message`.

### [2026-11-28 18:39+08:00] User Workflow Upgrade — 15-Min Silent Heartbeat & Fresh Ephemeral `DeepCoder`/`DeepInvestigator` Subagents
1. **Heartbeat**: Replaced 5-min heartbeat with 15-min daemon (`*/15 * * * *`). If nothing is actionable on a tick, end turn immediately with ZERO tool calls and ZERO progress recap in chat. Update `HOURLY_BRIEF.md` ONLY on commits, milestones, or new decisions.
2. **Ephemeral Subagents**: Retired the 3 persistent subagent sessions (progress archived in `MEMORY.md`). For every independent task, launch a fresh subagent via `invoke_subagent` with `Model="inherit"`: built-in `DeepCoder` for coding/tests and built-in `DeepInvestigator` for investigation & mandatory pre-commit read-only diff review (`VERDICT: APPROVE`). Parallelize independent tasks whenever safe while maintaining single-slot heavy verification discipline.
3. **Immediate Execution Order**: Finish & land PR #8 + Round-2 Surprise Audit fixes (PR #7 `d41058d` already committed & pushed), push to `github`, then package and push the Top 3 clean standalone `upstream/<short-desc>` branches onto fork `github`.
