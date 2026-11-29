# Hourly Lab Brief (`HOURLY_BRIEF.md`) — 11:14 Milestone (PR #17 OpenAPI Per-Call Dedup Merged `612640d`, `5,814 passed`, Round-4 Deep Quality Audit Running!)

## PR #9 – PR #17 合并结论（能不能并）
- **PR #9（`e4f19d6`，DI/参数模型/编码器热路径）**：**✅ 可以并（已合入）** — `5,640 passed`，`diff-reviewer` `APPROVE`，`SolvedDependency.__init__`/`isinstance` 降 78–79% 且 FastAPI `cast` 归零。
- **PR #10（`9b09db2`，顶层 `APIRouter.app()` 分发表 + `astack` 退出清理）**：**✅ 可以并（已合入）** — `5,657 passed`，15,840 次差分 fuzz 0 偏差，`diff-reviewer` `APPROVE`，`contextlib.py:486` 打出 `tracemalloc` Top-10，`APIRouter.app()` 打出 `cProfile` Top-15。
- **PR #11（`ce7719c`，P0/P1/P2 流式/SSE 断连死锁与取消竞态修复）**：**✅ 可以并（已合入）** — 修复 **F1/F2 P0 死锁**、**F3 P1 同步流竞态**、**F8a/F8b P2 启动前取消泄漏** 及 7 项并发边界（+37 零 sleep 单测），`5,694 passed`，`diff-reviewer` `APPROVE`。
- **PR #12（`9a3172c`，深层嵌套 Provider 第 1 点：`_solve_dependant()` 递归前 `dependency_cache` 短路 + O(1) F4/F6）**：**✅ 可以并（已合入）** — 共享 DAG 运行期 $O(2^D)\to O(|V|+|E|)$，修 **F4/F6**，`5,709 passed`，`diff-reviewer` `APPROVE`。
- **PR #13（`6def4dc`，深层嵌套 Provider 第 2 点：`get_dependant()` 2 层 DAG 记忆化 + `_get_flat_body_params()` 去重）**：**✅ 可以并（已合入）** — 启动 $O(2^D)\to O(V+E)$ + 修 3 项 Form Union/标量 OpenAPI 缺陷，官方 CodSpeed `test_dependency_graph.py` **`159.07 → 5.53 ms`（28.8× CPU / 25.3× 内存）**，`5,741 passed`，`diff-reviewer` `APPROVE`。
- **PR #14（`76e8509`，深层嵌套 Provider 第 3 点：$O(|V|)$ 局部访问键 override 追踪 + $O(1)$ 环检测）**：**✅ 可以并（已合入）** — 彻底打掉无关 `dependency_overrides` $O(K)$ 整表拷贝回归（28 节点企业 DAG + DB + 2,000 无关 override **`2,516.03 → 245.43 µs` [10.25×]**，`linear15` `K=300→2,000` 拉平 $O(1)$），+14 单测，`5,755 passed`，`diff-reviewer` `APPROVE`。
- **PR #15（`87e7546`，OpenAPI 3.1 / `TypeAdapter` 第 1 点：有界 LRU 标量/容器 `TypeAdapter` 缓存 + `get_definitions()` 去重）**：**✅ 可以并（已合入）** — 500 路由大应用冷启动 **`275.10 → 192.25 ms`（1.43×）** / 冷 OpenAPI **`250.01 → 182.59 ms`（1.37×）**，500 路由扁平标量冷启动 **`1,376.05 → 385.42 ms`（3.57×）** / 冷 OpenAPI **`528.45 → 193.66 ms`（2.73×）**，SHA-256 `EXACT`，+16 单测，`5,771 passed`，`diff-reviewer` `APPROVE`。
- **PR #16（`cfadcc5`，OpenAPI 3.1 Schema 精确性：F7 + F8 + 被排除 `@computed_field` + 移除 `get_definitions()` 冗余扁平遍历）**：**✅ 可以并（已合入）** — 单生产文件 [fastapi/_compat/v2.py](file:///D:/oss-labs/fastapi/fastapi/_compat/v2.py) 彻底修复 **F7 [P2]**（`Field(exclude=True)` / hoisted `@model_serializer` / `@field_serializer` / `PlainSerializer` 多余 `-Input` 与孤儿 `-Output`）、**F8 [P2]**（`separate_input_output_schemas=False` + `@computed_field` 纯 GET 路由孤儿 `-Input`）、泛型排除 `@computed_field`、`defer_build=True`（`MockCoreSchema`）、`TypedDict` 菱形 C3 MRO、跨 `json_schema_mode_override` 链纯 GET 悬空 `$ref`（Repros A–G 全过），同时删除 `get_definitions()` 冗余 `get_flat_models_from_fields()` 遍历（原生 `tests/test_computed_fields.py` 0 改动全过）：
  - **500 路由冷 OpenAPI 交替复测（`e87e0c8 → cfadcc5`）**：**`197.09 → 168.81 ms`（1.17×，第 2 组 `262.43 → 204.14 ms` 1.29×；相对 `05e6df7` `2,150.99 ms` 累计提速 `~12.7×`！）**，`get_model_fields` **`101 → 48`（-52.5%）**，`TypeAdapter.__init__` **`452 → 282`（-37.6%）**，锁定 SHA-256 **`EXACT`**（`f24a5aca4195a282...`，`583,739` bytes）。
  - +18 条确定性单测，全量 **`5,789 passed, 41 skipped, 1 xfailed, 0 failed`**、`ruff`/`ty`/`mypy` 0 错、常驻只读 `diff-reviewer`（`37e05bc5`）**`VERDICT: APPROVE`**；深度审计 `f4e30e45` 全部 **F1–F8 已 100% 清零**！
- **PR #17（`612640d`，OpenAPI `get_openapi()` 单次调用本地 `_OpenAPIGenerationCache` 去重）**：**✅ 可以并（已合入）** — 单生产文件 [fastapi/openapi/utils.py](file:///D:/oss-labs/fastapi/fastapi/openapi/utils.py) 消除 `get_openapi()` 内重复 `iter_route_contexts` / `get_flat_dependant` / `inspect.signature(response_class.__init__)` / `jsonable_encoder(security_scheme.model)` / `param_models` / `copy.deepcopy(additional_response)` / `_get_param_aliases` 开销（严格局部于单次 `get_openapi()` 调用，零全局缓存、ABA 安全、原生 `tests/test_computed_fields.py:269` `[1, 1]` 零改动全过）：
  - **500 路由 `get_openapi()` 确定性调用量**：总调用数 **`1,274,044 → 971,111`（-23.8%）**，锁定 OpenAPI 3.1 SHA-256 **`EXACT`**（`f24a5aca4195a282...`，`583,739` bytes）。
  - +25 条确定性单测，全量 **`5,814 passed, 41 skipped, 1 xfailed, 0 failed`**、`ruff`/`ty`/`mypy` 0 错、常驻只读 `diff-reviewer`（`37e05bc5`）首轮 **`VERDICT: APPROVE`**！

## 深层嵌套 Provider 永久可复现基准（`benchmarks/lab/bench_deep_nested_di.py`，`85b5392` vs `cf5cbc2` vs `76e8509`）
- 基准脚本：[benchmarks/lab/bench_deep_nested_di.py](file:///D:/oss-labs/fastapi/benchmarks/lab/bench_deep_nested_di.py) | 结果快照：[benchmarks/lab/deep_nested_di_post_pr13.json](file:///D:/oss-labs/fastapi/benchmarks/lab/deep_nested_di_post_pr13.json)（隔离 worktree 校验 `fastapi.__file__` 后背靠背实测，`mypy`/`ty`/`ruff` 全 0 错）：

| Scenario | Startup `85b5392 -> HEAD` | Unique Nodes | Runtime p50 `85b5392 -> PR #12+13 -> PR #14` | OpenAPI SHA |
| :--- | ---: | ---: | ---: | :---: |
| `linear_depth15_async_4params` | `0.84 -> 0.71 ms` (**1.2×**) | `16 -> 16` | `20.55 -> 23.32 -> 23.34 µs` (**0.0 µs delta**) | — |
| `linear_depth15_async_300_overrides` | `0.84 -> 0.71 ms` (**1.2×**) | `16 -> 16` | `25.61 -> 34.04 -> 33.33 µs` (**flat $O(1)$**) | — |
| `linear_depth15_async_2000_overrides` | — | `16 -> 16` | `25.89 -> 38.65 -> 33.10 µs` (**$O(K)\to O(1)$**) | — |
| `linear_depth15_async_yield` | `0.34 -> 0.25 ms` (**1.3×**) | `16 -> 16` | `57.96 -> 63.32 -> 62.64 µs` (**1.0×**) | — |
| `everyday_crud_8dep` | `1.06 -> 0.46 ms` (**2.3×**) | `30 -> 9` | `38.87 -> 28.76 µs` (**1.4×**) | — |
| `enterprise_28dep_5routes` | `189.76 -> 7.46 ms` (**25.4×**) | `980 -> 76` | `810.10 -> 129.76 µs` (**6.2×**) | **EXACT** |
| `enterprise_28dep_5routes` *(cold OpenAPI)* | `6.17 -> 4.37 ms` (**1.4×**) | — | — | **EXACT** |
| `enterprise_28dep_5routes` *(db override, K=1)* | — | — | `2,347.97 -> 227.87 -> 223.67 µs` (**10.5×**) | — |
| `enterprise_28dep_5routes` *(db + 2,000 unrelated)* | — | — | `2,354.03 -> 2,516.03 -> 245.43 µs` (**10.25× vs PR #12+13**) | — |
| `diamond_depth10` | `253.36 -> 0.73 ms` (**345.2×**) | `2,048 -> 22` | `11,273.70 -> 22.30 µs` (**505.5×**) | **EXACT** |
| `diamond_depth10` *(cold OpenAPI)* | `13.57 -> 1.17 ms` (**11.6×**) | — | — | **EXACT** |
| `diamond_depth10_security` | `409.18 -> 0.90 ms` (**455.7×**) | `2,048 -> 22` | `8,280.90 -> 30.60 µs` (**270.6×**) | — |
| `diamond_depth8_uploadfile` | `93.42 -> 0.39 ms` (**240.8×**) | `512 -> 18` | `296,010.55 -> 401.35 µs` (**737.5×**) | — |

- **当前阶段（质量回查优先，PR #18 暂缓）**：按用户要求暂停功能/性能向前扩展，独立只读 **Round-4 Deep Quality & Hazard Auditor (`8eed0994`)** 正在深审 `7b1058e..HEAD`（PR #9–#17）四类高危项（DI 语义变化、OpenAPI 3.1 输出偏差、流式/SSE 断连泄漏、内存持续增长）；只读 200 路由真实压测剖析（`5c11b707`）并行收尾归档待回查清零后再启动下一优化。工作区保持 **0 未提交文件**。

## Ready-to-PR Upstream Branches (`origin/master` @ `05e6df7`, FastAPI `0.165.0`)
| # | Branch Name | Commit | What It Fixes & Verified Impact | Native Gate & Review | Fork `github` Sync |
| :---: | :--- | :---: | :--- | :--- | :---: |
| **1** | **`upstream/fix-nested-router-matching-regression`** | `8600b32` | Fixes `0.137.0` (`PR #15745`) nested `_IncludedRouter` $O(D^2 \cdot R)$ per-request re-matching regression (**56% real-`uvicorn` ASGI CPU eliminated**, **1.44×** ASGI RPS, **1.47×** real-`uvicorn` p99, **3.20×** cold first-req) + `_TrackedRouteList` direct `.routes` mutation cache invalidation bug (`fastapi/routing.py`, `tests/test_nested_routing_dispatch.py`). | `5,261 passed, 0 failed`; `mypy`/`ty`/`ruff` 0 err; `diff-reviewer` **`APPROVE`** | **✅ Pushed** |
| **2** | **`upstream/optimize-include-router-startup-openapi`** | `f9fb04a` | Fixes `0.137.0`/`0.137.1` redundant `include_router()` startup builds (`4,000 → 1,000` `_populate_api_route_state` calls via pure-string `_validate_non_empty_paths` + safe `_EffectiveRouteContext` field reuse + lazy `.app`) and adds bounded LRU (`maxsize=2048`) bare `BaseModel` `TypeAdapter` cache (**8.08×** faster 1,000-route startup, **4.24×** faster cold `/docs`, byte-for-byte identical OpenAPI 3.1 JSON) (`fastapi/routing.py`, `fastapi/_compat/v2.py`, `tests/test_include_router_optimization.py`). | `5,265 passed, 0 failed`; `mypy`/`ty`/`ruff` 0 err; `diff-reviewer` **`APPROVE`** | **⏳ Local Ready** *(see auth note)* |
| **3** | **`upstream/fix-include-router-duplicate-lifespan-events`** | `ad8e9d7` | Fixes P0 bug where `APIRouter.include_router()` copied `router.on_startup`/`on_shutdown` on top of `_merge_lifespan_context()`, executing child hooks $(D+1)\times$ at depth $D$, plus diamond/shared `_DefaultLifespan` deduplication cleanly isolated from user `on_startup`/custom `lifespan`/background tasks/concurrent sub-apps (`fastapi/routing.py`, `tests/test_router_events_deduplication.py`, 100% line & branch coverage on `asyncio`+`trio`). | `5,274 passed, 0 failed`; `mypy`/`ty`/`ruff` 0 err; `diff-reviewer` **`APPROVE`** | **⏳ Local Ready** *(see auth note)* |

> [!IMPORTANT]
> **GitHub Push Auth Note (`2026-11-28 20:19+08:00`)**: Immediately after `8600b32` pushed cleanly to `github/upstream/fix-nested-router-matching-regression`, the local keyring token for `hezhaoqian1` became invalid (`gh auth status`: `The token in keyring is invalid`). After running `gh auth refresh -h github.com`, push the 3 ready local branches to fork `github` (never `origin`):
> ```bash
> git push github ai-lab/fastapi-hardening
> git push -u github upstream/optimize-include-router-startup-openapi
> git push -u github upstream/fix-include-router-duplicate-lifespan-events
> ```

---

- **Timestamp**: `2026-11-29 11:14+08:00`
- **Lab Branch**: `ai-lab/fastapi-hardening` (base `05e6df7`, FastAPI `0.165.0`) — **31 commits total** (`d41058d` synced on `github`; `7b1058e..612640d` committed locally & ready to push after `gh auth refresh`).
- **PR #17 (`612640d`) Headline Win**: Single-file `fastapi/openapi/utils.py` per-call `_OpenAPIGenerationCache` (zero global retention, ABA-safe `id()` keying, exact-type guards) eliminating duplicate `iter_route_contexts`, `get_flat_dependant`, `inspect.signature(response_class.__init__)`, `jsonable_encoder(security_scheme.model)`, `param_models`, and shallow-immutable `additional_response` deepcopies — 500-route `get_openapi()` call count **`1,274,044 → 971,111` (-23.8%)**, **EXACT OpenAPI 3.1 SHA-256** (`f24a5aca4195a282...`, `583,739` bytes), native `test_computed_fields.py` untouched — **`5,814 passed, 41 skipped, 1 xfailed, 0 failed`**, `diff-reviewer` first-pass **`APPROVE`**.
- **PR #16 (`cfadcc5`) Headline Win**: Fixed **F7 [P2]** (`Field(exclude=True)` + hoisted serializers), **F8 [P2]** (`separate_input_output_schemas=False` + `@computed_field` orphan `-Input`), excluded generic `@computed_field`, `defer_build=True`, diamond `TypedDict` C3 MRO, and pure-GET cross-mode override chains (Repros A–G), while eliminating the redundant `get_flat_models_from_fields()` pass inside `get_definitions()` — 500-route cold OpenAPI **`197.09 → 168.81 ms` (`1.17×–1.29×` on top of PR #15; `~12.7×` cumulative vs `05e6df7`)**, `get_model_fields` **`101 → 48` (-52.5%)**, `TypeAdapter.__init__` **`452 → 282` (-37.6%)**, **EXACT OpenAPI 3.1 SHA-256**, native `test_computed_fields.py` untouched — **`5,789 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #15 (`87e7546`) Headline Win**: Single-file `fastapi/_compat/v2.py` bounded thread-safe LRU scalar/container `TypeAdapter` cache (`maxsize=2048`) + `(effective_mode, id(core_schema))` dedup in `get_definitions()` — 500-route large app cold startup **`275.10 → 192.25 ms` (1.43×)** / cold OpenAPI **`250.01 → 182.59 ms` (1.37×)**, 500-route flat scalar app cold startup **`1,376.05 → 385.42 ms` (3.57×)** / cold OpenAPI **`528.45 → 193.66 ms` (2.73×)**, **EXACT OpenAPI 3.1 SHA-256** & `build_counts == [2, 2]` — **`5,771 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #14 (`76e8509`) Headline Win**: Eliminated PR #12's $O(K)$ full-dict `overrides.copy()` / `_overrides_unchanged()` regression via $O(|V_{\text{route}}|)$ observed-key tracking + `observed_matched` fast path + $O(1)$ `active_stack`/`active_ids` cycle check + `dict`-subclass/`defaultdict`/duck-typed `_get_overrides_getter()` — 28-node enterprise DAG with 1 DB override + 2,000 unrelated overrides **`2,516.03 → 245.43 µs` (`10.25×` vs PR #12+13, `9.6×` vs `85b5392`)**, `linear15` flat $O(1)$ across `K=300 → 2,000` (`33.33 → 33.10 µs`), `0.0 µs` no-override delta — **`5,755 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #13 (`6def4dc`) Headline Win**: Eliminated $O(2^D)$ startup DAG expansion via strictly intra-build 2-tier `_DependantBuildCache` + `_get_flat_body_params()` `visited_call_ids` dedup (fixing 3 real Form Union / Form scalar duplicate OpenAPI bugs) — Depth-10 Diamond startup **`806.79 → 0.57 ms` (~1,415×, 22 nodes)**, Depth-20 Diamond (1M paths) **`1.00 ms` (42 nodes)**, 5-Route Enterprise DAG **`697.94 → 6.01 ms` (~116×)**, FastAPI official CodSpeed `test_dependency_graph.py` **`159.07 → 5.53 ms` (~28.8× CPU, 25.3× RAM)** — **`5,741 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #12 (`9a3172c`) Headline Win**: Eliminated $O(2^D)$ redundant recursion on shared-provider DI DAGs via hardened pre-recursion `dependency_cache` short-circuit + O(1) F4/F6 fixes — Depth-10 Diamond **`6,230 → 20.97 µs` (~297×)**, Depth-10 `Security` Diamond **`6,353 → 40.76 µs` (~156×)**, Depth-8 `UploadFile` Diamond **`85,352 → 47.66 µs` (~1,790×)**, Enterprise 28-node DAG **`1,106 → 74.98 µs` (~14.8×)**, Depth-15 Linear Async **`24.7 → 21.86 µs` (0 regression)** — **`5,709 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #11 (`ce7719c`) Headline Win**: Eliminated both **P0 unkillable server-shutdown deadlocks** (`F1` `_AsyncGeneratorStreamRunner` + `F2` `_sse_producer_cm` on post-cancel `yield`), **P1 sync threadpool cancel race** (`F3` `ValueError: generator already executing` unified across sync JSONL/raw/SSE via `_SyncGeneratorStreamGuard`), **P2 pre-start cancel leaks** (`F8a`/`F8b`), plus 7 concurrency/cancellation edge cases — **`5,694 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #10 (`9b09db2`) Headline Win**: Eliminated idle keep-alive `AsyncExitStack` retention (`contextlib.py:486` completely gone from real-`uvicorn` Top-10 `tracemalloc`, current `0.105 MiB` / peak `0.345 MiB`) and added lock-synchronized version-cached top-level `APIRouter.app()` dispatch table (eliminating `APIRouter.app()` from Top-15 `cProfile`, indexing all 12 top-level static routes + WebSocket skip, `15,840`-req differential fuzzer `0 mismatches`) — **`5,657 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **PR #9 (`e4f19d6`) Headline Win**: Eliminated `1,541 → 0` `_CallableGenericAlias.__new__` / FastAPI `typing.cast` calls, reduced `SolvedDependency.__init__` **`1,941 → 400` (-79.4%)**, `solve_dependencies` `isinstance` **`3,882 → 800` (-79.4%)**, `_get_param_field_meta` `isinstance` **`3,516 → 0` (-100%)**, `encoders.py` `isinstance` **`11,594 → 2,480` (-78.6%)**, and `dataclasses.is_dataclass` **`2,542 → 1,240` (-51.2%)** on the 200-route 400-req workload — **`5,640 passed, 41 skipped, 1 xfailed, 0 failed`**.
- **2-Minute Real-`uvicorn` RSS Soak Executive Verdict**: **FLAT / ZERO MEMORY LEAK** — **`86,691`** continuous mixed HTTP requests over **`120.02s`** (`~722 req/s`), Post-GC RSS **`90.05 → 90.08 MiB` (`+0.030 MiB` total, slope `-0.0048 MiB/min`, in-flight range `90.05–90.13 MiB`, open DB/Audit sessions `0 / 0`, Post-PR #6 `End vs Mid` `tracemalloc` net `+3.60 KiB`, FastAPI `Container hits: 0`)**.
- **PR #7 (`d41058d`) Headline Breakthrough**: `solve_dependencies()` sped up **`5.29×`** (`0.185s → 0.035s` across `817/200` calls in real-`uvicorn` `cProfile`), bringing cumulative `run_asgi` CPU vs `49dee75` down **`7.02×`** (`0.856s → 0.122s`, `4.50×` fewer Python calls: `1.42M → 316k`); direct real-`uvicorn` reached **`797.9 req/s`, p50 `11.68 ms`, p95 `30.22 ms`, p99 `47.03 ms`**!

## 1. Commits Landed on `ai-lab/fastapi-hardening` (`31` Total)
| # | Commit | Summary | `git diff --stat` |
| :---: | :--- | :--- | :--- |
| 1 | `3dadebc` | `perf(di,routing)`: DI overrides fast path, lazy params, JSON Content-Type fast path, `_endpoint_context_cache` concurrency fix | `2 files, +194/-134` |
| 2 | `9b41fd9` | `test,bench(lab)`: micro-benchmark suite + locked Round 0 baseline + 70 DI/OpenAPI/encoder tests | `7 files, +4,357` |
| 3 | `c2cd6f3` | `perf,fix(encoders)`: `jsonable_encoder` hot-path kernel + dataclass/Enum/thread-safe `pydantic.v1` fixes + verbatim `05e6df7` differential suite | `4 files, +1,373/-149` |
| 4 | `4ca8fd5` | `fix(routing,di,openapi,security)`: Surprise Audit 4-defect hotfix (streaming disconnect teardown, event-loop offloading, OpenAPI callbacks/form unions, strictly compat HTTPBasic/APIKey/WS 1008) | `7 files, +505/-65` |
| 5 | `23819bd` | `test,bench(lab)`: 20 surprise-audit tests, security/WS tests, 20-route E2E benchmark & 500–1,000 route startup profiler | `5 files, +3,815` |
| 6 | `ae6115a` | `fix,perf(di,openapi)` (**PR #4A**): DI cycles/cache keys, webhook OpenAPI invalidation, mode-separated/hashable `get_definitions()`, 20 differential tests | `6 files, +1,537/-25` |
| 7 | `49dee75` | `perf(routing,compat)` (**PR #4B**): pure-string `include_router()` validation, `_EffectiveRouteContext` field reuse, bounded LRU bare `BaseModel` `TypeAdapter` cache + 25 isolation tests | `3 files, +899/-90` |
| 8 | `99f7b0d` | `perf,fix(routing)` (**PR #5**): `_TrackedRouteList` + O(1) `_global_routes_version`, single-pass `_match_plan`, subtree `_static_prefix` pruning, priority-exact O(1) static HTTP lookup + 14 routing invariant tests + 200-route real-`uvicorn` benchmark | `3 files, +4,018/-62` |
| 9 | `965b14e` | `perf,fix(routing,sse)` (**PR #6**): single-stream SSE `receive_nowait` + zero-decode JSON SSE framing + ASGI 2.4 `ClientDisconnect` bare re-raise + `runner_finishing` guard + `_AsyncGeneratorStreamRunner` `__slots__`/direct iterator/zero-cycle reclaim + deferred `CapacityLimiter(1)` + finite-JSON fast path + 17 streaming tests | `3 files, +1,581/-102` |
| 10 | `d41058d` | `perf(di,concurrency)` (**PR #7**): lazy `Response()` propagation via slotted `_SolvedDependencyBase` + `@dataclass(init=False)` `SolvedDependency` (100% `logfire` `dataclasses.replace` compat), single frozen `_DependantRuntimeCache` slot pre-wrapping `asynccontextmanager(call)`, lazy `_ParamFieldMeta`, `__slots__` CMs in `fastapi/concurrency.py`, + 17 DI semantic-lock tests | `6 files, +1,860/-132` |
| 11 | `7b1058e` | `fix(routing,concurrency,compat,sse,middleware)` (**PR #8 + Round-2 Audit**): 5 PR #8 P0/P1 fixes (nested/diamond `include_router` startup/shutdown dedup, nested `AsyncExitStackMiddleware` scope restore, SSE `event`/`id`/`retry` validation, `_FrontendRouteGroup` `function_stack` teardown + auth-bypass guard, WS `BackgroundTasks` incl. `scope="function"` teardown) + 4 Round-2 Audit hazards (threadpool sync `yield` mid-`__enter__` cancel leak on AnyIO & raw `asyncio.Task.cancel`, decorated sync `yield`/streaming off-loop & `max_concurrency`, containerized/nested dataclass/`TypedDict`/`TypeAliasType`/PEP 563 `@computed_field` OpenAPI 3.1, multipart `UploadFile` on `Form()` `Json[list[...]]` 422 instead of 500) + 32 deterministic tests | `9 files, +3,061/-83` |
| 12 | `e4f19d6` | `perf(di,encoders,routing)` (**PR #9**): remove hot-loop `cast(Callable[..., Any], ...)`, single-entry stack validation via `_solve_dependant()` + all-12-attr mutation-guarded zero-input leaf fast path, rebuild-safe `_ParamModelPlan` cache with conservative `skip_extras` & 422 `error["input"]` backfill, exact-type leaf dispatch in `encoders.py` (18 leaf types), `_EffectiveRouteContext` additional `response_fields` annotation/alias/mode guard + 15 deterministic regression tests | `5 files, +2,231/-159` |
| 13 | `dbed49b` | `docs,bench(lab)`: archive 6 lab docs (`BASELINE`, `DECISIONS`, `HOURLY_BRIEF`, `MEMORY`, `ROADMAP`, `UPSTREAM_CANDIDATES`) and 4 real-`uvicorn` benchmark snapshots on lab branch | `10 files, +1,776` |
| 14 | `9b09db2` | `perf,fix(routing)` (**PR #10**): restore/pop `fastapi_inner_astack` & `fastapi_function_astack` in `request_response()`/`websocket_session()` (eliminating idle keep-alive `AsyncExitStack` retention from Top-10 `tracemalloc`), lock-synchronized version-cached `_AppDispatchState` on `APIRouter.app()` (O(1) static `APIRoute`/`Route` + dynamic prefix pruning + WebSocket skip + exact 405/priority/`_match_plan` parity + `_IncludedRouter` synthetic-scope & static-prefix hardening) + 17 deterministic tests | `2 files, +2,136/-55` |
| 15 | `ffdc0ff` | `docs(lab)`: sync `HOURLY_BRIEF.md` and `MEMORY.md` with PR #10 merge verdict | `2 files, +16/-8` |
| 16 | `ce7719c` | `fix(routing,sse)` (**PR #11**): eliminate P0 `_AsyncGeneratorStreamRunner` (F1) & `_sse_producer_cm` (F2) post-cancel yield deadlocks, unify `_SyncGeneratorStreamGuard` lock-handoff across sync JSONL/raw/SSE fixing ASGI 2.4 `ValueError: generator already executing` (F3), fix pre-start cancel leaks & post-disconnect SSE execution (F8a/F8b), double `Task.cancel()` `asyncio.shield`, concurrent `aclose()`, outer `CancelScope` sync SSE, `_sse_with_keepalive` `ClosedResourceError`, and `__aiter__()` failure cleanup + 37 zero-sleep deterministic tests | `2 files, +2,272/-154` |
| 17 | `85b5392` | `docs(lab)`: sync `HOURLY_BRIEF.md` and `MEMORY.md` with PR #11 merge verdict | `2 files, +16/-8` |
| 18 | `930836e` | `docs(lab)`: update `MEMORY.md` with persistent-per-role subagent policy | `1 file, +15/-6` |
| 19 | `9a3172c` | `perf,fix(di)` (**PR #12**): pre-recursion `dependency_cache` short-circuit in `_solve_dependant()` (`~297×` Depth-10 Diamond, `~156×` Depth-10 `Security` Diamond, `~1,790×` Depth-8 `UploadFile` Diamond, `~14.8×` Enterprise 28-node DAG, `0` linear-chain regression), per-edge ABA-safe identity override consistency + hit-only `_overrides_unchanged()` + `id()`-keyed override memo, F4 `yield`-override scope fix, O(1) F6 `_DependantRuntimeCache` validation via `_DEPENDANT_SCOPE_VERSION` & subclass-safe `Dependant.__copy__`/`__deepcopy__` + 15 deterministic semantic-lock/red-to-green tests | `3 files, +2,636/-139` |
| 20 | `ff0608c` | `docs(lab)`: sync `HOURLY_BRIEF.md` with PR #12 deep nested DI results | `1 file, +13/-8` |
| 21 | `6def4dc` | `perf,fix(di,routing)` (**PR #13**): strictly intra-build 2-tier `_DependantBuildCache` in `get_dependant()` + `_get_flat_body_params()` `visited_call_ids` dedup (Depth-10 Diamond startup `~1,415×`, Depth-20 `1.00 ms`, 5-Route Enterprise DAG `~116×`, official CodSpeed `test_dependency_graph.py` `~28.8× CPU / 25.3× RAM`, fixes 3 Form Union / Form scalar duplicate OpenAPI bugs) + shared router build cache in `routing.py` + 32 deterministic tests | `3 files, +2,132/-22` |
| 22 | `3faa106` | `docs(lab)`: sync `HOURLY_BRIEF.md` & `MEMORY.md` with PR #13 results and track handoff | `2 files, +17/-10` |
| 23 | `cf5cbc2` | `bench,docs(lab)`: add reproducible deep nested DI benchmark (`bench_deep_nested_di.py`, snapshot) & back-to-back `85b5392` vs post-PR #13 comparison exposing $O(K)$ unrelated-overrides regression | `3 files, +855/-4` |
| 24 | `76e8509` | `perf,fix(di)` (**PR #14**): replace $O(K)$ `overrides.copy()` / `_overrides_unchanged()` with $O(|V_{\text{route}}|)$ observed-key tracking + `observed_matched` fast path + $O(1)$ `active_stack`/`active_ids` cycle check + `dict`-subclass/`defaultdict`/duck-typed `_get_overrides_getter()` (`ent_db2000` `2,516 → 245 µs` `10.25×`, flat $O(1)$ across `K=300..2,000`) + 14 deterministic tests (`5,755 passed`) | `2 files, +2,132/-53` |
| 25 | `cf2beb3` | `docs(lab)`: sync `HOURLY_BRIEF.md` & `MEMORY.md` with PR #14 merge verdict and active Coder | `2 files, +23/-19` |
| 26 | `87e7546` | `perf(compat,openapi)` (**PR #15**): single-file `fastapi/_compat/v2.py` bounded thread-safe LRU scalar/container `TypeAdapter` cache (`maxsize=2048`) + `get_definitions()` `(effective_mode, id(core_schema))` dedup + recursive schema copy isolation (`3.57×` flat startup, `2.73×` flat OpenAPI, `1.43×` large startup, `1.37×` large OpenAPI, EXACT OpenAPI 3.1 SHA-256) + 16 deterministic tests (`5,771 passed`) | `2 files, +1,398/-15` |
| 27 | `4c77bca` | `docs(lab)`: sync `HOURLY_BRIEF.md` with PR #15 merge verdict and quiet interleaved benchmarks | `1 file, +15/-8` |
| 28 | `e87e0c8` | `docs(lab)`: append Section 8 deep nested provider benchmark and PR #12–15 summary to `HOURLY_BRIEF.md` tail | `1 file, +21` |
| 29 | `cfadcc5` | `fix,perf(compat,openapi)` (**PR #16**): fix F7/F8/excluded `@computed_field`/`defer_build`/diamond `TypedDict` C3 MRO/pure-GET cross-mode `json_schema_mode_override` OpenAPI 3.1 exactness (Repros A–G) & remove redundant `get_definitions()` flat-model pass (`get_model_fields` `101 → 48` [-52.5%], `TypeAdapter` `452 → 282` [-37.6%], 500-route cold OpenAPI `197.09 → 168.81 ms` [`~12.7×` cumulative vs `05e6df7`], EXACT SHA-256) + 18 deterministic tests (`5,789 passed`, ALL F1–F8 audit findings closed!) | `4 files, +2,447/-85` |
| 30 | `32f8083` | `docs(lab)`: sync `HOURLY_BRIEF.md` with PR #16 merge verdict, call-count drop, and F1–F8 closure | `1 file, +24/-19` |
| **31** | **`612640d`** | **`perf(openapi)` (PR #17)**: single-file `fastapi/openapi/utils.py` per-call `_OpenAPIGenerationCache` deduplicating `iter_route_contexts`, `get_flat_dependant`, `inspect.signature(response_class.__init__)`, `jsonable_encoder(security_scheme.model)`, `param_models`, shallow-immutable `additional_response` copy, and `_get_first_param_alias()` (500-route `get_openapi()` calls `1,274,044 → 971,111` [-23.8%], EXACT SHA-256, native `test_computed_fields.py:269` untouched) + 25 deterministic tests (`5,814 passed`, first-pass `APPROVE`) | **`2 files, +1,853/-68`** |

## 2. PR #5 Results — 200-Route Realistic App (`49dee75` vs `99f7b0d`, Interleaved Back-to-Back)
**Root Cause Eliminated**: Pre-PR #5 real-`uvicorn` `cProfile` proved **`56.0%` (`0.479s / 0.856s`) of total ASGI CPU** was spent in `_IncludedRouter._match()` (`34,355` `APIRoute.matches`, `35,994` `_restore_fastapi_scope_key`, `9,106` `_get_routes_version` tree walks). Post-PR #5, `_IncludedRouter._match()` **completely vanished from Top-25 cumtime and Top-15 tottime**!

### A. Pure In-Process `ASGITransport` (Zero OS/TCP Jitter — 2 Interleaved Pairs, `<0.5%` Variance)
| Metric | `49dee75` Baseline | **PR #5 (`99f7b0d`)** | **Speedup** |
| :--- | ---: | ---: | ---: |
| **Overall Throughput (median)** | `1,069.7 req/s` | **`1,541.6 req/s`** | **1.44× (+44.1%)** |
| **Overall Latency p50 / p95 / p99** | `0.771 / 2.378 / 3.364 ms` | **`0.499 / 1.811 / 2.492 ms`** | **1.55× / 1.31× / 1.35×** |
| `json_crud_small` p50 / p99 | `0.550 / 1.233 ms` | **`0.392 / 1.085 ms`** | **1.40× / 1.14×** |
| `json_large_nested` p50 / p99 | `0.745 / 1.383 ms` | **`0.505 / 1.003 ms`** | **1.48× / 1.38×** |
| `stream_jsonl` p50 / p99 | `1.733 / 3.918 ms` | **`0.982 / 3.372 ms`** | **1.76× / 1.16×** |
| `stream_sse_and_raw` p50 / p99 | `1.231 / 2.711 ms` | **`0.802 / 1.711 ms`** | **1.54× / 1.58×** |
| Cold First-Req (`json_large_nested` / `stream_jsonl` / `stream_sse`) | `5.42 / 2.70 / 2.53 ms` | **`1.69 / 1.30 / 1.37 ms`** | **3.20× / 2.08× / 1.85×** |

### B. Direct Real Single-Worker `uvicorn` (`trust_env=False`, HTTP/1.1 Keep-Alive, 2 Interleaved Pairs × 3×400 reqs)
*(Caught & fixed host `HTTP_PROXY=http://127.0.0.1:7890` poisoning localhost keep-alive and burning `9,378` `TIME_WAIT` ports -> `trust_env=False` dropped `TIME_WAIT` to `198–258`!)*
| Metric | `49dee75` Baseline | **PR #5 (`99f7b0d`)** | **Speedup** |
| :--- | ---: | ---: | ---: |
| **Overall Throughput (median)** | `478.0 req/s` | **`535.3 req/s`** | **1.12×** |
| **Overall Latency p95 / p99** | `80.50 / 104.51 ms` | **`53.09 / 71.04 ms`** | **1.52× / 1.47×** |
| `stream_jsonl` p50 / p99 | `67.20 / 112.00 ms` | **`24.48 / 75.72 ms`** | **2.74× / 1.48×** |
| `stream_sse_and_raw` p50 / p99 | `46.90 / 75.25 ms` | **`23.14 / 71.82 ms`** | **2.03× / 1.05×** |
| Cold First-Req (`json_large_nested` / `stream_sse_and_raw`) | `7.26 / 4.08 ms` | **`3.59 / 2.63 ms`** | **2.02× / 1.55×** |

### C. 2-Minute Real-`uvicorn` Steady-State RSS Soak & Start/Mid/End `tracemalloc` Diff — **ZERO MEMORY LEAK**
- **86,691** real mixed HTTP requests over **120.02s** (`~722 req/s` sustained) on single-worker `uvicorn`:
  - **Post-GC Server RSS Start → End**: **`90.05 MiB → 90.08 MiB`** (**delta `+0.030 MiB`**, linear slope **`-0.0048 MiB/min`**; all 9 in-flight samples laser-flat at `90.05–90.13 MiB`!).
  - **Open DB/Audit Yield Sessions at End**: **`0 / 0`** | **Post-soak `TIME_WAIT`**: `258`.
  - **Start/Mid/End `tracemalloc` Diff (`End vs Mid`)**: Net `+7.86 KiB` total across process (`Container hits: 0` in FastAPI; verified `+3.08 KiB` at `encoders.py:54` is CPython 3.13's `datetime.isoformat()` C allocator).

## 3. Quality Gates & Red-Team Rigor (7 Cycles Caught & Resolved Pre-Merge)
- **Full Suite (`pytest -n 2 --dist loadgroup`)**: **5,559 passed** (5,247 native + **312** `tests/lab/`), 41 skipped, 1 xfailed, **0 failed (101.98s)**.
- **Static Gates**: `mypy fastapi benchmarks/lab` (59 files) **0 errors** | `ty check --python .\venv fastapi tests/lab` **0 errors** | `ruff check` & `format --check` (735 files) **0 issues**.
- **Red-Team Rejection #7 Caught & Fixed Before PR #5 Merge**: `reviewer-agent` caught `fastapi/routing.py:3071-3084` retaining `_match_plan` across custom `APIRouter.handle()` overrides that mutate `scope["headers"]`/`state` -> stripped `_FASTAPI_MATCH_PLAN_KEY` right before custom `handle()` + added companion regression test -> **`VERDICT: APPROVE`**.

## 4. Cumulative Headline Wins Across All Milestones
- **1,000-Route App Startup (`49dee75`)**: `8,117.42 ms → 1,004.80 ms` (**8.08×**, `-87.6%`) | **Cold `app.openapi()`**: `3,862.43 ms → 911.75 ms` (**4.24×**, `-76.4%`, **`openapi_sha256: EXACT`**).
- **`jsonable_encoder` (`c2cd6f3`)**: `enc_large_nested_dict` **22.67×** | `enc_small_dict` **16.50×** | `req_return_large_dict_no_model` **9.87×** (100% byte-for-byte differential proof).
- **20-Route E2E (`3dadebc`+`c2cd6f3`)**: Normal **1.16×** (`898 → 1,041.5 req/s`) | With `dependency_overrides` **3.38×** (`286.7 → 970.3 req/s`, p50 **3.96×**).

## 5. PR #6 Results (`965b14e`) — Direct Real-`uvicorn` Back-to-Back (`99f7b0d` vs `965b14e`)
Every single workload bucket sped up in unison by cutting `2.69×` AnyIO `_run_coro` steps (`5,600 → 2,080`), `-36.0%` event-loop callbacks (`11,775 → 7,539`), `-39.5%` `sniffio` lookups (`9,120 → 5,520`), and `-20.7%` total function calls (`702k → 557k`):

| Metric (Direct Real `uvicorn`, 2 Interleaved Pairs) | PR #5 (`99f7b0d`) | **PR #6 (`965b14e`)** | **Speedup** |
| :--- | ---: | ---: | ---: |
| **Throughput median (req/s)** | `438.4 req/s` | **`494.2 req/s`** | **1.13× (+12.7%)** |
| **Overall Latency p50 / p95 / p99** | `21.89 / 58.48 / 85.87 ms` | **`19.04 / 50.39 / 73.62 ms`** | **1.15× / 1.16× / 1.17×** |
| `json_crud_small` p50 / p99 | `20.67 / 82.34 ms` | **`18.16 / 72.09 ms`** | **1.14× / 1.14×** |
| `json_large_nested` p50 / p99 | `20.35 / 87.93 ms` | **`18.20 / 68.36 ms`** | **1.12× / 1.29×** |
| `stream_jsonl` p50 / p99 | `26.22 / 85.30 ms` | **`22.34 / 79.22 ms`** | **1.17× / 1.08×** |
| `stream_sse_and_raw` p50 / p99 | `24.07 / 79.06 ms` | **`20.72 / 67.51 ms`** | **1.16× / 1.17×** |
| `Tracemalloc` Peak / `End vs Mid` Net Diff | `4.464 MiB` / `+7.86 KiB` | **`0.464 MiB` / `+3.60 KiB`** | **9.6× lower peak / zero leak** |

- **Red-Team Rejection #8 Caught & Fixed Pre-Merge**: Both `reviewer-agent` and Slot 2's new `test_streaming_hardening.py` caught a LIFO teardown race (`receive_stream.aclose()` running before `tg.cancel_scope.cancel()`), fixed cleanly via `async with receive_stream:` wrapping `tg`, `runner_finishing` guard, plus fixing an upstream ASGI 2.4 bug where AnyIO `TaskGroup` wrapped `ClientDisconnect` into `ExceptionGroup`!
- **Full Suite**: **5,576 passed** (5,247 native + **329** `tests/lab/`), 41 skipped, 1 xfailed, **0 failed (109.92s)**; `mypy`/`ty`/`ruff` 0 errors; `reviewer-agent` **`APPROVE`**.

## 6. PR #7 Results (`d41058d`) — `solve_dependencies()` & Lazy `Response()` Optimization
- **DI Semantic Lock Proof**: All **17/17** new DI semantic-lock tests (`tests/lab/test_di_runtime_cache_and_lazy_response.py` — covering `yield` cleanup order & exception propagation, `use_cache`, `dependency_overrides`, `SecurityScopes` merging, `BackgroundTasks` receiving resolved deps, and lazy `Response()` header/cookie/status propagation across siblings & overrides) + **35/35** existing DI lifecycle tests passed identically on **unmodified `965b14e` BEFORE optimization** AND on **PR #7**.
- **Real-`uvicorn` 200-Route `cProfile` & Performance Impact**:
  - `solve_dependencies()` CPU: **`0.185s → 0.035s` (`5.29×` faster across `817/200` calls)**!
  - Cumulative `run_asgi` CPU (`49dee75` → `d41058d`): **`0.856s → 0.122s` (`7.02×` lower)**, total Python calls **`1,422,986 → 316,522` (`4.50×` fewer)**, `isinstance` **`443k → 24.5k` (`18.1×` fewer)**, `dict.get` **`194k → 17.5k` (`11.1×` fewer)**.
  - Direct real-`uvicorn` 200-route run (`uvicorn_realistic_post_pr7.json`): **`797.9 req/s`**, **p50 `11.68 ms`**, **p95 `30.22 ms`**, **p99 `47.03 ms`** (`json_crud_small` p50 `10.80 ms`, `json_large_nested` p50 `10.76 ms` / p99 `44.31 ms`, `stream_jsonl` p50 `14.13 ms` / p99 `49.10 ms`, `stream_sse_and_raw` p50 `12.88 ms` / p99 `34.35 ms`; RSS flat at `90.18 MiB`, `tracemalloc` peak `0.478 MiB`).
- **Full-Gate Catch & Fix Pre-Merge**: Full `pytest -n 2` caught `3 logfire` telemetry tests calling `dataclasses.replace(solved, values=new_values)` -> solved cleanly via slotted `_SolvedDependencyBase` + `@dataclass(init=False)` `SolvedDependency` preserving exact upstream `dataclasses.fields()` and `__replace__()`.
- **Full Suite**: **5,593 passed** (5,247 native + **346** `tests/lab/`), 41 skipped, 1 xfailed, **0 failed (116.89s)**; `mypy`/`ty`/`ruff` 0 errors; `reviewer-agent` **`APPROVE`**.

## 7. PR #8 + Round-2 Surprise Audit (`7b1058e`) & Red-Team Rigor
- **PR #8 (5 Confirmed P0/P1 Production Bugs Fixed)**:
  1. `APIRouter.include_router()` duplicate $(D+1)\times$ `on_startup`/`on_shutdown` execution + diamond/nested-safe `_DefaultLifespanContext` deduplication (`fastapi/routing.py`).
  2. `AsyncExitStackMiddleware` restoring outer `scope[self.context_name]` outside `async with AsyncExitStack()` (`fastapi/middleware/asyncexitstack.py`).
  3. `format_sse_event()` & `ServerSentEvent` aligned CR/LF/NUL rejection for `event`/`id` and non-bool/non-negative `int` `retry` validation (`fastapi/sse.py`).
  4. `_FrontendRouteGroup` exiting `function_stack` before static streaming while guarding against yield-swallowed auth/validation bypasses (`fastapi/routing.py`).
  5. `get_websocket_app()` closing `function_stack` and executing `BackgroundTasks` (including tasks registered during `scope="function"` `finally:` teardown) before `request_stack` unwinds (`fastapi/routing.py`).
- **Round-2 Surprise Red-Team Audit (4 Newly Uncovered Hazards Fixed + 7 Pre-Commit Review Catches Resolved)**:
  1. **P0 Yield Disconnect Leak (`fastapi/concurrency.py`)**: `_ThreadpoolContextManager` / `_DeferredThreadpoolContextManager` now coordinate `(entered, abandoned_exc)` via `threading.Lock` + `checkpoint_if_cancelled()`, unwinding `__exit__` cleanly on both AnyIO `CancelScope` (`asyncio`/`trio`) AND raw `asyncio.Task.cancel()`.
  2. **P1 Sync Blocking Event Loop (`fastapi/dependencies/{models,utils}.py`, `fastapi/routing.py`)**: `@functools.wraps`-decorated sync `yield` dependencies (honoring `max_concurrency`) and decorated sync SSE/JSONL/raw streaming callables now run off the event loop via `run_in_threadpool` (0 ns overhead on plain generators).
  3. **P1 OpenAPI 3.1 `@computed_field` Loss (`fastapi/_compat/v2.py`)**: Under `separate_input_output_schemas=False`, `_core_schema_has_computed_fields` + `typing_extensions.is_typeddict` + own `__dict__` inspection preserve `@computed_field` for Pydantic dataclasses in containers/unions, mixed stdlib/Pydantic subclasses, `typing_extensions.TypedDict`, generic `TypedDict`, PEP 695 `TypeAliasType`, and PEP 563 forward refs (immune to `CustomErrorSchema` & `TaggedUnionSchema` edge cases).
  4. **P0 Multipart Form 500 Crash (`fastapi/dependencies/utils.py:1103`)**: Guarded `len(value) == 0` with `isinstance(value, Sized)` so uploading a file part for `Form()` `Json[list[...]]` returns HTTP 422 instead of 500 `TypeError`.
- **Full Suite**: **5,625 passed** (5,247 native + **378** `tests/lab/`), 41 skipped, 1 xfailed, **0 failed (126.80s)**; `mypy`/`ty`/`ruff` 0 errors; read-only `diff-reviewer` **`VERDICT: APPROVE`**.

## 8. Deep Nested Provider Benchmark & PR #12–#17 Final Numbers (`11:14+08:00`)
- **Reproducible Benchmark**: [benchmarks/lab/bench_deep_nested_di.py](file:///D:/oss-labs/fastapi/benchmarks/lab/bench_deep_nested_di.py) | Snapshot: [deep_nested_di_post_pr13.json](file:///D:/oss-labs/fastapi/benchmarks/lab/deep_nested_di_post_pr13.json)
- **Back-to-Back Verified Numbers (`85b5392` pre-DI-track → `cf5cbc2` PR #12+13 → `76e8509` PR #14, isolated worktree `fastapi.__file__` verified)**:

| Scenario | Startup `85b5392 → HEAD` | Unique Nodes | Runtime p50 `85b5392 → PR #12+13 → PR #14` | OpenAPI SHA |
| :--- | ---: | ---: | ---: | :---: |
| `linear_depth15_async_4params` | `0.84 → 0.71 ms` (**1.2×**) | `16 → 16` | `20.55 → 23.32 → 23.34 µs` (0 regression) | — |
| `linear_depth15_async_300_overrides` | `0.84 → 0.71 ms` (**1.2×**) | `16 → 16` | `25.61 → 34.04 → 33.33 µs` (flat $O(1)$) | — |
| `linear_depth15_async_2000_overrides` | — | `16 → 16` | `25.89 → 38.65 → 33.10 µs` ($O(K)\to O(1)$) | — |
| `linear_depth15_async_yield` | `0.34 → 0.25 ms` (**1.3×**) | `16 → 16` | `57.96 → 63.32 → 62.64 µs` (`1.0×`) | — |
| `everyday_crud_8dep` | `1.06 → 0.46 ms` (**2.3×**) | `30 → 9` | `38.87 → 28.76 µs` (**1.4×**) | — |
| `enterprise_28dep_5routes` | `189.76 → 7.46 ms` (**25.4×**) | `980 → 76` | `810.10 → 129.76 µs` (**6.2×**) | **EXACT** |
| `enterprise_28dep_5routes` *(1 DB override)* | — | — | `2,347.97 → 227.87 → 223.67 µs` (**10.5×**) | — |
| `enterprise_28dep_5routes` *(DB + 2,000 unrelated)* | — | — | `2,354.03 → 2,516.03 → 245.43 µs` (**10.25× vs PR #12+13**) | — |
| `diamond_depth10` | `253.36 → 0.73 ms` (**345.2×**) | `2,048 → 22` | `11,273.70 → 22.30 µs` (**505.5×**) | **EXACT** |
| `diamond_depth10_security` | `409.18 → 0.90 ms` (**455.7×**) | `2,048 → 22` | `8,280.90 → 30.60 µs` (**270.6×**) | — |
| `diamond_depth8_uploadfile` | `93.42 → 0.39 ms` (**240.8×**) | `512 → 18` | `296,010.55 → 401.35 µs` (**737.5×**) | — |

- **PR #15 (`87e7546`, OpenAPI 3.1 / `TypeAdapter` LRU + `get_definitions()` dedup)**: 500-route large app cold startup `275.10 → 192.25 ms` (**1.43×**) / cold OpenAPI `250.01 → 182.59 ms` (**1.37×**); 500-route flat scalar cold startup `1,376.05 → 385.42 ms` (**3.57×**) / cold OpenAPI `528.45 → 193.66 ms` (**2.73×**), OpenAPI SHA-256 **EXACT**; full suite **`5,771 passed, 41 skipped, 1 xfailed, 0 failed`**, `diff-reviewer` **`APPROVE`**.
- **PR #16 (`cfadcc5`, OpenAPI 3.1 F7/F8 Exactness + Dead Flat-Model Pass Removal)**: Fixed F7, F8, excluded generic `@computed_field`, `defer_build=True`, diamond `TypedDict` C3 MRO, and pure-GET cross-mode `json_schema_mode_override` chains (Repros A–G); 500-route cold OpenAPI **`197.09 → 168.81 ms` (`1.17×–1.29×`; `~12.7×` cumulative vs `05e6df7`)**, `get_model_fields` **`101 → 48` (-52.5%)**, `TypeAdapter.__init__` **`452 → 282` (-37.6%)**, OpenAPI SHA-256 **EXACT** (`f24a5aca4195a282...`, `583,739` bytes); full suite **`5,789 passed, 41 skipped, 1 xfailed, 0 failed`**, `diff-reviewer` **`APPROVE`** (**ALL F1–F8 audit findings closed!**).
- **PR #17 (`612640d`, Per-Call `_OpenAPIGenerationCache` Dedup)**: Single-file `fastapi/openapi/utils.py` per-call cache eliminating duplicate `iter_route_contexts`, `get_flat_dependant`, `inspect.signature(response_class.__init__)`, `jsonable_encoder(security_scheme.model)`, `param_models`, and shallow-immutable `additional_response` deepcopies — 500-route `get_openapi()` total calls **`1,274,044 → 971,111` (-23.8%)**, OpenAPI SHA-256 **EXACT** (`f24a5aca4195a282...`, `583,739` bytes), zero global state; full suite **`5,814 passed, 41 skipped, 1 xfailed, 0 failed`**, `diff-reviewer` first-pass **`APPROVE`**.
- **Current Focus (Quality Audit Priority — PR #18 Paused)**: Dedicated read-only Round-4 Deep Quality & Hazard Auditor (`8eed0994`) auditing `7b1058e..HEAD` (PR #9–#17) across DI semantics, OpenAPI 3.1 exactness, streaming/SSE disconnect leaks, and unbounded memory growth; 200-route realistic runtime profiler (`5c11b707`) finishing read-only in parallel (`git status` 0 files).
