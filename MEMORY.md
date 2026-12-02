# Lab Persistent Memory & Subagent Registry (`MEMORY.md`)

> Maintained by Coordinator (Main Thread). Updated continuously as subagents complete rounds, PRs land, and discoveries accumulate.

## 会话交接（2026-12-01）

### 1. 仓库状态与核心铁律
- **工作目录 / 分支**：`D:\oss-labs\fastapi`，分支 `ai-lab/fastapi-hardening`（基线 `origin/master = 05e6df7`，FastAPI `0.165.0`）。
- **只本地提交，暂停 `git push`**：GitHub 登录尚未恢复，**不要运行 `git push`**，等用户明确通知后再推。
- **子代理模型规则**：派子代理一律使用 `Model: "inherit"`（Neon xhigh），**不要显式指定旧模型 key**（曾触发 `unknown model key MODEL_PLACEHOLDER_M535`）。
- **开发流程与门禁**：严格「Step 0 语义锁测试在未改生产代码前跑绿并提交 → 实现 → 静态检查 + Gate-1 全量 `pytest` + Gate-2 `Model: "inherit"` 只读对抗 diff 审查 → 双通过后本地提交」；零作弊门禁（新增/修改代码及测试中零 `pytest.skip` / `.skip(` / `xfail` / `# type: ignore` / `# ty: ignore` / `# noqa` / `time.sleep`）；不改原生 `tests/` 断言；Windows PowerShell 5.1 命令串联用 `;` 不用 `&&`。
- **子代理 / 后台任务**：全新常驻只读 `diff-reviewer`（`40d78dfd-ed9c-4d87-8359-524d126eec93`，`Model: "inherit"`，接替 PR #57–#65 后光荣退役的 `3eec275d`；已完成四维回溯审计 + PR #66/#67/#68/#69 连续 Gate-2 `APPROVE`）；常驻深度调研 `deep-investigator`：`c325a5fd-53d8-4ea0-a840-da48008af0af`（状态清晰，0 压缩）；15 分钟守护心跳：`c649fbcf-be00-44c3-b5df-f35a825d96e4/task-3640`（`*/15 * * * *`，服务端重启后已重建）。遵循更新后的 `D:\oss-labs\SUBAGENT_POLICY.md`：同角色长期复用，仅在上下文偏重/忘事时交接换新。
- **当前硬件约束（2026-12-02 10:21 用户告知）**：宿主机可用内存紧张（仅剩 ~1+ GB），当前阶段**仅跑单 worker 定向测试**，**全量 6,200+ 测试等内存宽松后再开 1 worker 补跑**（PR #65/66/67/68/69 均已过单 worker 大规模定向回归 + Gate-2 `APPROVE`，待内存宽松后补跑单 worker 全量回归）。

### 2. 近期已完成并提交（均在 `ai-lab/fastapi-hardening` 本地，双门禁全过）
- **`5eb27ee`（PR #52）**：受约束标量 Header 快速提取 + `_PlanNode` 位置参数分发 + 惰性 `dependency_cache`（`6,108 passed`；6 层纯 async DI `-20.5%`，5 层含 yield `-9.6%`）。
- **`b8e7169`（PR #53）**：连续 `async yield` 批量清理 `_DirectAsyncGenBatch` + 内联 AnyIO `CancelScope` 生命周期 + 单入口直接退出（`6,122 passed`；隔离 yield 2-dep `1.88×` / 10-dep `1.59×`）。
- **`7cb1c97`（Step 0）+ `b5776c5`（PR #54）**：通用位置参数步骤/根分发 + `_FastQueryModelSpec` + O(1) `direct_single_param_http` 单参数动态路由（`6,131 passed`，Gate-2 Pass-2 `APPROVE`）。
- **`6c8f1ce`（Step 0）+ `ccea864`（PR #55）**：Design B 原生 asyncio `StreamingResponse` 快路径 + 单任务 slotted `_AsyncSSEProducer`（`6,141 passed`，Gate-2 Pass-3 `APPROVE`）。
- **`e55b3b0`（Step 0）+ `bfca5b5`（PR #56）**：C `c_make_encoder` 替换 `iterencode` + 单遍 Copy-on-Write `_prepare_json_response_value` 纯 C JSON 直出（`6,152 passed`，Gate-2 `51eac379` Pass-3 `APPROVE`）。200 路由真实 `uvicorn + Locust` 交替 A/B（`u=16`，0 失败 0/0 泄漏）：
  - vs PR #55 `ccea864`：`json_all` **`2,675.8 → 2,817.3 req/s`（`+5.3%`，3/3，峰值 `3,206.7`）**，`mixed`（5 对）**`2,325.4 → 2,492.0 req/s`（`+7.2%`，峰值 `3,034.1`）**，`jsonl-sync` p50/p95 **`15.0/23.0 → 13.0/19.0 ms`**；
  - vs 上游 `05e6df7`：`mixed` **`770.7 → 2,099.2 req/s`（`2.72×`，p50 `17.0→4.0ms`）**，Server RSS **`103.75 → 78.65 MiB`（`-24.2%`）**；
  - `bench_uvicorn_realistic.py --profile` 总调用 **`146,772`**，`tracemalloc` 峰值 **`0.292 MiB`**，`iterencode`/`_encode_dict`/`jsonable_encoder`/`JSONResponse.render` 全部清零。
- **`68fdde4`（Step 0）+ `0ff79cb`（PR #57）**：融合直接 HTTP 分发 & 零包装路由执行 `_FusedAPIRouteApp`（`co_cellvars == ()`，返回绑定协程方法 `__call__` 原生兼容 Python 3.11–3.15）+ 按需延迟物化 `AsyncExitStack`（自有 3 槽 `lazy_stacks_box`）+ 跳过 `Request.__init__`/`JSONResponse.__init__`（`6,159 passed`，新 `diff-reviewer` `3eec275d` Pass-3 `APPROVE`）。200 路由真实 `uvicorn + Locust` 交替 A/B（`u=16`，0 失败 0/0 泄漏）：
  - vs PR #56 `bfca5b5`：`mixed`（5 对）**`1,891.8 → 2,182.6 req/s`（`1.15×` / `+15.4%`，4/5 胜，峰值 `2,590.1`，p50/p95/p99 `6/20/28 → 5/17/22 ms`）**，`json_all`（3 对）**`3,251.1 → 3,341.7 req/s`（`+2.8%`，峰值 **`3,477.6 req/s`**）**；
  - vs 上游 `05e6df7`：`mixed`（3 对）中位 **`836.9 → 1,740.7 req/s`（`2.08×`，3/3 全胜，安静首对 `3.34×` `2,507.1 req/s`）**，Server RSS **`105.38 → 79.22 MiB`（`-24.8%`）**；
  - `bench_uvicorn_realistic.py --profile` 总调用再创新低 **`142,163`（较 `49dee75` 少 `10.01×`）**，`tracemalloc` 峰值 **`0.287 MiB`**，Server RSS Peak **`86.61 MiB`**。
- **`7d2a452`（Step 0）+ `fc01734`（PR #58）**：统一融合流式运行时（独立零闭包 `_FusedAPIRouteApp._call_streaming_from_fastapi` 保持 JSON `_call_from_fastapi` `nlocals=90`，ASGI 2.0–2.3 内联 `_AsyncGeneratorStreamRunner` + PEP-492/380 `_await_track_suspend` + 11 槽 `_FastJsonlItemSerializer`/`_FastSSEItemSerializer` + `_SyncStreamAsyncBridge._steady` + 守卫 `inline_cb_entry` 恢复 `_DirectAsyncGenBatch._aexit_fast_no_exc()`，`6,165 passed`，`diff-reviewer` `3eec275d` Pass-2 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B：`raw_chunks_us` **`1.64×`**、`jsonl_async_us` **`1.64×`**、`jsonl_sync_us` **`1.22×`**、`sse_events_us` **`1.21×`**；
  - 确定性 `bench_uvicorn_realistic.py --profile`：总调用 **`142,163 → 132,498`（`-6.8%`，较 `49dee75` 少 `10.74×`）**，`tracemalloc` 峰值新低 **`0.259 MiB`（`-9.8%`）**；
  - 200 路由真实 `uvicorn + Locust`（PR #57 `0ff79cb` vs PR #58 `fc01734`，0 失败 0/0 泄漏）：`mixed` 5 对 **4/5 胜**、成对加速比中位数 **`1.144×`（`+14.4%`）**、安静 CPU 对 4/5 首破 3k RPS（**`3,084.8` / `3,229.5 req/s`**，`+17.9%` / `+23.5%`）、`raw-chunks` p99 **`26→17ms`（`-34.6%`）**、`jsonl-async` p99 **`28→21ms`（`-25.0%`）**；`json_all` 3 对在宿主机高负载下 0 失败 0/0 泄漏且 RSS 更低（`78.09–78.45 MiB`）。
- **`b74f82c`（Step 0）+ `9b89241`（PR #59）**：零冗余 HTTP 分发守卫去重 + 位置参数 DI 执行 + 5 类位置 async-gen 统一 `req_batch` + 预计算 `_CONTENT_LENGTH_BYTES[0..4095]` + 6 个核心热函数全零 `cellvars`（`6,173 passed`，`diff-reviewer` `3eec275d` Pass-2 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B：`health_us` **`12.42→9.18 µs`（`1.35×`）**、`post_pydantic_us` **`60.44→51.00 µs`（`1.19×`）**、`chain_5_async_gen_us` **`93.10→84.30 µs`（`1.10×`，4/5 胜）**，`gc.disable()` 零泄漏（`+0.06 vs +0.06 KiB`）。
  - 200 路由真实 `uvicorn + Locust`（`fc01734` vs `9b89241`，宿主机高负载下 0 失败 0/0 泄漏）：`mixed` `1,653.6→1,640.9 req/s`（首对 `+8.1%`）、`json_all` 对 2 `+28.1%`、中位 `2,142.2→1,923.1 req/s`，每 `WSASend` 总 Python 调用 `142.01→141.47`，RSS `78.25–80.03 MiB`。
- **`a250cd4`（Step 0）+ `b819b7c`（PR #60）**：Fast `BackgroundTasks`（`add_task` `co_flags` 直构、`__call__` 跳过 `BackgroundTask.__call__`、`_create_empty_background_tasks`、`needs_request` 延迟 `Request`、`_ROOT_POS_SPECIAL_ONLY`、空 BG 跳过、三类 `tasks` 描述符守卫）+ `scope="function"` `fn_batch` 缓存（无条件校验 `fastapi_async_cleanup_scopes`）与 `_DirectAsyncGenBatch._try_exit_empty_scope_sync()` + 编译 `use_cache=False` DI（`write_cache` first-writer-wins + `slot_has_uncached_descendant` 回退守卫）（`6,181 passed`，`diff-reviewer` `3eec275d` Pass-2 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B（`a250cd4 → PR #60`）：`bg_ep_3async` **`18.68→15.24 µs`（`1.23×`，5/5；Pass-2 `21.49→17.68` `1.22×`；calls `101→59` `-41.6%`）**、`bg_ep_1async` **`17.58→13.40 µs`（`1.31×`，5/5；Pass-2 `1.16×`；calls `57→43`）**、`bg_resp_di` **`22.91→16.75 µs`（`1.37×`，5/5；calls `71→57`）**、`bg_ep_empty` **`1.10×–1.14×`**、`nocache_y` **`33.59→28.77 µs`（`1.17×`，5/5；Pass-2 `1.10×` 5/5；calls `103→85`）**、`nocache_fn_y` **`1.12×`（calls `116→101`）**、`bg_yield_req` **`1.08×`（calls `115→88`）**、`bg_yield_fn` calls **`129→104`**、`async_y_fn_3` calls **`123→119`**，`gc.disable()` 零泄漏（`+0.06 vs +0.06 KiB`）。
  - 200 路由 `bench_uvicorn_realistic.py --profile`：`tracemalloc` Peak 创新低 **`0.251 MiB`**，RSS Peak `87.16 MiB`，服务端调用 `136,931`。
- **`9584f3b`（Step 0）+ `bf4bed9`（PR #61）**：无注解 `list[BaseModel]` & 信封 Rust `_LIST_ANY_TO_JSON` 批量字节直出 + `_prepare_json_response_value` 帧瘦身拆分（`_prepare_dict_list_json_value` / `_prepare_dataclass_list_json_value`，内联单态 `Enum`/`datetime`/`UUID`/`Decimal`/嵌套 `dataclass`/`list[dataclass]`/短纯列表，修 PR #36 实例 `__pydantic_serializer__` 漏检，守卫 `polymorphic_serialization`/`json_encoders`/孤立代理 `UnicodeEncodeError` 异常序与 `try_bulk=False` 去重）（单生产文件 `fastapi/routing.py`，`6,188 passed`，`diff-reviewer` `3eec275d` Pass-2 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B（`9584f3b → PR #61`）：`unann_models_20` **`80.62→39.38 µs`（`2.05×`, 5/5; calls `81→43` `-46.9%`）**、`unann_envelope_models_20` **`105.26→62.18 µs`（`1.69×`, 5/5; calls `192→62` `-67.7%`）**、`unann_rich_20` **`216.62→194.78 µs`（`1.11×`; calls `422→210` `-50.2%`）**、`unann_dc_20` **`312.08→302.28 µs`（calls `876→374` `-57.3%`）**、`small_dict` **`27.04→23.02 µs`（`1.17×`, 4/5）**，`gc.disable()` 零泄漏（`+0.06 vs +0.06 KiB`）。
  - 200 路由 `bench_uvicorn_realistic.py --profile`（`uvicorn_pr61_committed.json`）：服务端总调用再创历史新低 **`132,171`（`-4,760` / `-3.48%` vs PR #60，较 `49dee75` 少 `10.77×`）**，`_prepare_json_response_value` 彻底退出 Top-25 cumtime / Top-15 tottime，Server RSS Peak `86.84 MiB`，`tracemalloc` Peak `0.262 MiB`。
- **`ae6f012`（Step 0）+ `ec778f1`（PR #62）**：`application/x-www-form-urlencoded` 零分配快解析 + `_FusedAPIRouteApp._read_form_body` 融合零 `AsyncExitStack` 分发 + 编译态 `_FastOAuth2FormSpec`（懒解析 `fastapi.security.oauth2`，消除同步 `OAuth2PasswordRequestForm[Strict]` `~195 µs` AnyIO 线程池跳变）/ `_FastFormModelSpec` / `_FastCookieModelSpec` + `_PosCallPlan` 全量支持 Cookie & Form（3 生产文件 `fastapi/routing.py`、`fastapi/dependencies/utils.py`、`fastapi/security/oauth2.py`，`6,196 passed`，`diff-reviewer` `3eec275d` Pass-3 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B（`ae6f012 → PR #62`）：`oauth2_token_form` **`431.24→52.92 µs`（`8.15×`, 5/5; 安静对 `10.02×`; calls `660.9→98.0` `-85.2%`）**、`oauth2_strict_form` **`404.37→54.01 µs`（`7.49×`, 5/5; calls `694.4→103.0` `-85.2%`）**、`form_model` **`107.36→51.71 µs`（`2.08×`, 5/5; calls `323.0→93.0` `-71.2%`）**、`form_4` **`95.66→56.03 µs`（`1.71×`, 5/5; 安静对 `2.17×–2.33×`; calls `327.0→90.0` `-72.5%`）**、`combo_with_cookie` calls **`77.0→69.0`（`-10.4%`）**、`cookie_model` calls **`68.0→60.0`（`-11.8%`）**、`health_json`/`combo_no_cookie` 零回归，`gc.disable()` 零泄漏（`+0.06 vs +0.06 KiB`）。
  - 200 路由 `bench_uvicorn_realistic.py --profile`（`uvicorn_pr62_committed.json`）：零回归 `435.1 req/s`（p50 `20.943 ms`、p99 `82.275 ms`），服务端调用 `133,296`，Server RSS Peak `86.91 MiB`，`tracemalloc` Peak `0.264 MiB`。
- **`4bf311e`（Step 0）+ `490ff40`（PR #63）**：段数索引多参前缀树 `direct_multi_param_trie` / `_resolve_direct_multi_param_http`（保持 `_resolve_direct_http` `nlocals=46` 与 5 函数全零 `cellvars`）+ `_app_after_direct_miss` 懒 `AsyncExitStack` 融合分发与直抛 404/405 + `_TrackedRouteList` 追踪 `_low_priority_routes` + 首段分桶 `dynamic_by_first_seg`/`bucketed_route_dicts` + 索引 `_check_indexed_redirect_slashes`（仅 2 生产文件 `fastapi/routing.py`、`fastapi/applications.py`，`6,202 passed`，`diff-reviewer` `3eec275d` Pass-3 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B（`4bf311e → PR #63`）：`err_404_unknown_prefix` **`137.67→30.55 µs`（`4.51×`, 5/5; calls `1,026→93` `-90.9%`）**、`err_404_known_prefix` **`129.53→33.85 µs`（`3.83×`, 5/5; calls `1,041→105` `-89.9%`）**、`redirect_slash_307` **`88.79→43.49 µs`（`2.04×`, 5/5; calls `481→99` `-79.4%`）**、`multi2_params` **`56.17→36.04 µs`（`1.56×`, 5/5; calls `123→45` `-63.4%`）**、`multi3_params` **`56.29→36.92 µs`（`1.52×`, 5/5; calls `129→48` `-62.8%`）**、`mid_param` **`38.61→27.83 µs`（`1.39×`, 5/5; calls `118→41` `-65.3%`）**、`err_405_static` **`41.13→35.12 µs`（`1.17×`, 4/5; calls `-39.2%`）**、`typed_int_miss` **`48.68→41.60 µs`（`1.17×`; calls `-48.4%`）**、`health_static` `1.08×` 5/5，FastAPI `tracemalloc` `+0 B`，动态 App GC `0/20`。
  - 200 路由 `bench_uvicorn_realistic.py --profile`（`uvicorn_pr63_committed.json`）：服务端总调用创**历史新低 `131,627`**（较 `49dee75` 少 `10.81×`），`tracemalloc` Peak 平历史最低 **`0.251 MiB`**，中位吞吐 **`492.0 req/s`**（p50 `18.663 ms`），RSS Peak `87.23 MiB`。
- **`162a4c1`（Step 0）+ `0eb3f7f`（PR #64）**：用户中间件友好的外层 + 内层融合快路径（单生产文件 `fastapi/applications.py`：拆分 `_handle_inner_exception` / `_handle_server_error_exception`、3 阶段 `build_middleware_stack` 捕获无 `.app` 闭包中间件 `user_mw_entry`、`_FastExceptionMiddleware` [`nlocals=23`, `co_cellvars=()`]、`FastAPI.__call__` 外壳旁路 [`nlocals=33`, `co_cellvars=()`] + Python 3.12+ `markcoroutinefunction(_StartedSend)` / 3.11 `_call_user_mw_with_coro_send`，`6,209 passed`，`diff-reviewer` `3eec275d` Pass-3 `APPROVE`）。
  - 隔离 ASGI 5 对 A/B（`162a4c1 → PR #64`）：`pure_asgi_mw_health` calls **`-32.0%`**（`1.24×–1.30×`, 4/5）、`cors_health_no_origin` calls **`-21.9%`**（`1.35×–1.36×`）、`cors_health_origin` calls **`-19.0%`**（`1.22×–1.41×`）、`cors_single_origin` calls **`-16.8%`**（`1.23×–1.28×`）、`cors_multi2_origin` calls **`-15.5%`**、`cors_post_json_origin` calls **`-12.4%`**、`gzip_json` calls **`-9.9%`**、`bhm_http_mw` calls **`-7.5%`（`-52 calls/req`）**、`cors_err_404` calls **`-6.6%`**，`no_mw_health` `+0.0%` 零回归，`gc.disable()` FastAPI 净泄漏 **`0 B`**，动态 App GC `0/20`。
  - 200 路由 `bench_uvicorn_realistic.py --profile`（`uvicorn_pr64_committed.json`）：零回归，RSS Peak **`87.18 MiB`**（`-0.05 MiB`），`tracemalloc` Peak **`0.253 MiB`**。
- **`6879b89`（Step 0）+ `5157a4d`（PR #65）**：WebSocket 运行时融合与 O(1) 直达分发（仅 2 生产文件 `fastapi/routing.py`、`fastapi/applications.py`：`_TrackedWebSocketSend` + `_FusedAPIWebSocketApp` [零闭包 `nlocals=46`] + `_AppDispatchState` `direct_static_ws`/`direct_single_param_ws`/`ws_prior_route_dicts` + `APIRouter._resolve_direct_ws` [`nlocals=28`] + `FastAPI.__call__`/`_FastExceptionMiddleware.__call__` WS 融合；单 worker 55 文件 `889 passed, 0 failed`，`diff-reviewer` `3eec275d` Pass-2 `APPROVE`）。
  - 200 路由隔离 5 对 ASGI A/B（`6879b89 → PR #65`）：`ws_with_cors_mw` **`2.67×`（5/5, calls `-68.2%`）**、`ws_simple_included` **`2.64×`（5/5, calls `-67.9%`）**、`ws_single_param_included` **`1.78×`（5/5, calls `-66.1%`）**、`ws_top_single_param` **`1.77×`（5/5）**、`ws_di_auth_included` **`1.64×`（5/5, calls `-62.9%`）**、`ws_top_static` **`1.64×`（5/5）**、`ws_yield_dep` **`1.64×`（5/5, calls `-62.5%`）**、`ws_burst_50msgs` **`1.57×`（4/5, `-184 calls/conn`）**、`ws_validation_1008` **`1.56×`（5/5, calls `-60.2%`）**、`http_health_control` `+0.0%` 零回归；**`gc.disable()` 1,800 次 WS 连接 FastAPI 净滞留 `3,187,200 B (3.04 MiB) → 0 B`**，动态 WS App GC `0/20`。
- **`bbde7d5`（Step 0）+ `4c1f865`（PR #66）**：HTTP 运行时精修（2 生产文件 `fastapi/routing.py`、`fastapi/dependencies/utils.py`：A1 `204`/`304`/`<200` 无体直发 [严排 `205`]、A2 `PlainTextResponse`/`HTMLResponse` 内联直发 [严限 `type is str`，支持 `response_field` + `PlainSerializer` 无双验]、A3 同步编译 Multi-Body/`Body(embed=True)` `_FastMultiBodySpec`/`_ROOT_POS_MULTI_BODY` + 0-dep 单体校验去重 & `type(body) is not dict` 短路 `abc.__instancecheck__`；单 worker 202 文件 `2,275 passed, 0 failed`，`diff-reviewer` `40d78dfd` 首轮 `APPROVE`）。
  - 隔离 5 对 ASGI A/B（`scratch/pr66_http_polish_ab_results.json`）：`03_no_content_204_json` **`1.67×`（5/5, calls `-38.1%`）**、`04_no_content_204_resp` **`1.13×`（calls `-23.3%`）**、`05_plain_text_unann` **`1.42×`（calls `-35.9%`）**、`06_plain_text_ann` **`1.45×`（calls `-40.0%`）**、`07_html_response_str` **`1.61×`（calls `-40.0%`）**、`02_body_single_0dep` **`1.11×`（5/5, calls `-10.0%`）**、`08–11` embed/multi-body **`1.05×–1.16×`（calls `-8.6%~-11.4%`）**，`01_health_control` `+0.0%` 零回归，`gc.disable()` 3,300 请求净增 `0 B`，动态 App GC `0/20`。
- **`b4a3a7a`（PR #67，四维只读深度质量审计修复）**：由全新只读 `diff-reviewer`（`40d78dfd`）严审 PR #58–#66 + OpenAPI/Encoder/Streaming/Cache 全量 diff + 实测探针（OpenAPI 对比 `05e6df7` 一致、流式断连 6/6 全清理、动态 30 App 存活 `0/30`、0 无界缓存），严格红→绿修复 2 项真实缺陷：`F-02 [P1]` `_compat/v2.py` `_json_schemas_equal` 严格区分 `bool`/`int`/`float` 防 OpenAPI schema 误合并；`F-05 [P2]` `routing.py` 两处 `_asyncio_sse_producer_cm` 改为 `while not runner_task.done():` 消除原始 `Task.cancel()` 下 `RuntimeError: asynchronous generator is already running` 与孤儿任务；同步注释并锁定 `F-01` 与 Starlette `parse_options_header` 100% 一致（单 worker 128 文件 `1,362 passed, 0 failed`，`diff-reviewer` `40d78dfd` 首轮 `APPROVE`）。
- **`0e2ef35`（Step 0）+ `7f122d6`（PR #68，多参 & 非尾参 WebSocket 段数前缀树）**：单生产文件 `fastapi/routing.py` 新增不可变 `direct_multi_param_ws_trie`（HTTP-only 空表 `{}`）与独立无闭包 `_resolve_direct_multi_param_ws`（全零 `cellvars`）；200 路由 5 对隔离 WS ASGI A/B 全部 5/5 胜：`06_ws_non_trailing_included` **`2.00×`（calls `-71.5%`）**、`08_ws_multi2_with_di` **`1.97×`（`-69.4%`）**、`04_ws_multi2_included` **`1.87×`（`-67.2%`）**、`07_ws_multi2_with_cors_mw` **`1.73×`（`-66.5%`）**、`05_ws_multi3_included` **`1.59×`（`-68.3%`）**、`03_ws_multi2_top` **`1.18×`（`-26.2%`）**，`01_http_health_control`/`02_ws_single_param_control` `+0.0%` 零回归，`gc.disable()` 1,400 次 WS 连接净增 `0 B`，动态 App GC `0/20`；单 worker 109 文件 **`1,287 passed, 0 failed`**，`diff-reviewer`（`40d78dfd`）首轮 **`APPROVE`**。
- **`aab3018`（Step 0）+ `51dcbfb`（PR #69，内联快速 `HTTPException` & `422` 校验错误 ASGI 直发）**：3 生产文件 `fastapi/{exception_handlers,routing,applications}.py` 导出 `_try_build_fast_http_exception_parts` / `_try_build_fast_validation_exception_parts` / `_FAST_EXCEPTION_DECLINED` 并接入 `_FusedAPIRouteApp._handle_matched_exception`（延迟 `mw_stack`）与 `_handle_inner_exception`（含 `_StartedSend` 零包装直发），严守 `BaseException.__getattribute__`/类描述符/`"headers" in exc_dict`、导入期 provenance（`_CAN_FAST_RESPONSE_CALL`/`_CAN_FAST_RVE_ERRORS`/`_CAN_FAST_CREATE_REQUEST`）与非纯 JSON 422 单次 `jsonable_encoder`；5 对隔离 ASGI A/B（`4,000 iters/pair`）10/10 错误路径 **5/5 全胜**（路由 404 **`2.00×`**、405 **`1.99×`**、HTTP 204 **`1.79×`**、401+hdr **`1.69×`**、CORS+401 **`1.68×`**、APIKey 401 **`1.59×`**、OAuth2 401 **`1.49×`**、端点 404 **`1.31×`**、422 query **`1.20×`**、422 body **`1.15×`**，calls `-21.4% ~ -46.8%`），健康对照组 `+0.0%`，稳态 `gc.disable()` 净增 `0 B`，动态 App GC `0/20`；单 worker 163 文件 **`1,532 passed, 0 failed`**，`diff-reviewer`（`40d78dfd`）Pass-2 **`APPROVE`**。

### 3. 下一步计划
- **待宿主机内存宽松时补跑一次单 worker 全量 `pytest`（覆盖 PR #65–#69）**；
- **PR #70 高 ROI 候选（基于 `scratch/pr69_candidates_profile.json` 实测）**：
  1. `09_list_query`（`list[str]` / `list[int]` 多值 Query 参数目前落出编译态 `_FastQuerySpec` 走 `request_params_to_args` + `_get_query_params_fast`）+ `08_redirect_307`（`RedirectResponse` 内联直发 + 斜杠重定向直发）；
  2. `13_mounted_sub_app`（`Mount` 子应用前缀索引直达分发，消除 `_app_after_direct_miss` + `Mount.matches` / `handle` 线性扫描开销）。

### 6. 常用测试与基准命令（PowerShell 5.1，严格单重任务不并发）
```powershell
# 1. 静态检查（4 项全须 0 错）
.\venv\Scripts\ruff.exe check fastapi tests benchmarks/lab
.\venv\Scripts\ruff.exe format --check fastapi tests benchmarks/lab
.\venv\Scripts\ty.exe check --python .\venv\Scripts\python.exe fastapi tests\lab
.\venv\Scripts\mypy.exe fastapi

# 2. PR #56 定向语义与编码回归
.\venv\Scripts\pytest.exe tests\lab\test_pr56_c_json_encoder_and_single_pass_serialization_semantic_lock.py tests\lab\test_pr36_unannotated_json_and_basemodel_fast_path.py tests\test_jsonable_encoder.py -v

# 3. Gate-1 全量测试（严格 -n 2，勿超）
$env:PYTHONPATH = "./docs_src"; .\venv\Scripts\pytest.exe -n 2 --dist loadgroup tests scripts/tests/ -q

# 4. 200 路由真实单 worker uvicorn 基准 & cProfile
.\venv\Scripts\python.exe benchmarks\lab\bench_uvicorn_realistic.py --profile
# 参考基线快照：C:\Users\hezha\.gemini\antigravity-cli\brain\62a8b3b2-4531-48fa-8f51-2bda91035b7c\scratch\uvicorn_post_pr55_committed.json
# Locust A/B 历史数据：同 scratch 目录下 locust_200r_*_post_pr55_ab.json
```

---

## 1. Active Persistent Subagent Roles (`2026-11-29 16:43+08:00`)

> **PERSISTENT-PER-ROLE RULE**: Keep **one persistent session per role** and reuse it via `send_message` continuously (NEVER replace just to "refresh state" — re-reading the codebase is pure waste). Replace a role's session ONLY when: (1) its context window is nearly full, (2) it produces zero useful output for 2 consecutive rounds, or (3) the role's track is completely finished and switching tracks. Write a handoff entry to `MEMORY.md` ONLY when actually replacing a session — not on every round.

| Active Role | Type | Active `conversationId` | Current Track & Scope |
| :--- | :--- | :--- | :--- |
| **Runtime-Track Coder** | `DeepCoder` | `86bbbc50-d859-40f5-96fe-6f0f8212c933` | **ACTIVE TRACK (200-Route Runtime Perf)**: Implementing **PR #18** (General Composable Compiled DI Execution Plan + `_DirectAsyncGenCM` + `_AsyncCleanupScopeEntry` + unified bailout) on `70ad9e7` against the 71-test S1–S10 lock (`b804560`). |
| **Round-5 Quality Auditor** | `DeepInvestigator` | `c5ba2a48-f3c5-4089-91d1-3684a666fadf` | Strictly read-only Round-5 Deep Quality & Hazard Audit across PR #10/#11/#14–#17 + `b1abb32` (Layer 1 finalizing). |
| **Diff Reviewer** | `diff-reviewer` | `37e05bc5-b2ad-49d6-a0a5-20cdf576324c` | Pre-commit read-only diff review (`APPROVE` on PR #11–#17 + Round-4 Quality Fixes #1 & #2; ~420K tokens — rotate cleanly at PR #18 review if near context limit). |

### Retired Sessions Archive (Do NOT Revive)
| Retired Slot | Former Name | Former `conversationId` | Handoff State |
| :--- | :--- | :--- | :--- |
| **OpenAPI & Audit Coder** | `DeepCoder` | `4b4f7094-4c6e-4ca7-a1ec-cf40ef959bb7` | Track complete: landed PR #14 (`76e8509`), PR #15 (`87e7546`), PR #16 (`cfadcc5`), PR #17 (`612640d`), PR #18 Step 0 S1–S10 lock (`eddb482` + `b804560`, 71 tests), and Round-4 Quality Fixes #1 (`b1abb32`) & #2 (`70ad9e7`, `5,908 passed`). Handed off to `86bbbc50` on track switch to PR #18 runtime optimization. |
| **OpenAPI & Runtime Investigator** | `DeepInvestigator` | `5c11b707-cbea-4001-a926-61c0d70e59f7` | Track complete: delivered verified blueprints for PR #15, PR #16 (F7/F8), PR #17, and the Layer-1 verified 200-route runtime profile & PR #18 Compiled DI Plan blueprint (catching 8 Layer-0 flaws and confirming steady-state zero memory leaks). |
| **DI Track Coder** | `DeepCoder` | `333c0f0a-95f7-4d88-9452-19628b32cea8` | Track complete: landed PR #12 (`9a3172c`, runtime DI DAG short-circuit + O(1) F4/F6, `5,709 passed`) and PR #13 (`6def4dc`, startup intra-build `get_dependant()` DAG memoization + `_get_flat_body_params()` dedup, `5,741 passed`). |
| **DI Track Investigator** | `DeepInvestigator` | `4337cf0b-6e72-452c-8684-5dd67707a4c8` | Track complete: delivered verified blueprints for both PR #12 (runtime DI DAG) and PR #13 (startup DI DAG + 3 Form Union/scalar OpenAPI fixes). |
| **Former Slot 1** | `fastapi-core-agent` | `c0b452d2-2bbd-4d7e-a026-84d8654779ef` | Completed PR #1–#7 (`d41058d`) and initial PR #8 edits before quota pause. |
| **Former Slot 2** | `fastapi-test-bench-agent` | `5282ea5d-796e-443a-a684-1690076df383` | Completed PR #1–#7 lab suites and initial PR #8 test files. |
| **Former Slot 3** | `reviewer-agent` | `b1e1a3c6-43c8-4090-9e75-2f8ff49a2437` | Completed pre-commit reviews for Commits #1–#10 and Round-2 Audit findings. |

## 2. Daemon & Environment Notes

- **Heartbeat Daemon**: `62a8b3b2-4531-48fa-8f51-2bda91035b7c/task-2913` (`*/15 * * * *`, `IsDaemon: true`, silent no-op if nothing actionable)
- **Branch**: `ai-lab/fastapi-hardening` (base `05e6df7`, FastAPI `0.165.0`)
- **Remote Push Rule**: After every Coordinator `git commit`, run `git push github ai-lab/fastapi-hardening` (fork `hezhaoqian1/fastapi`). NEVER force push; NEVER push to `origin`.
- **Virtual Environment**: `D:\oss-labs\fastapi\venv` (ignored by `.gitignore`; Python `3.13.15`; synced via `uv` with `--no-default-groups --group tests --extra all --frozen`)
- **PyPI Mirror Tip**: `https://mirrors.aliyun.com/pypi/simple/` is very fast if any additional tooling is ever needed; Tsinghua returned 403.
- **Verification Commands (STRICT RESOURCE CAP — 1 heavy task at a time!)**:
  - Run sequentially (NEVER concurrently):
    1. `.\venv\Scripts\mypy.exe fastapi`
    2. `.\venv\Scripts\ty.exe check --python .\venv fastapi` (and `tests/lab`)
    3. `.\venv\Scripts\ruff.exe check fastapi tests docs_src scripts benchmarks/lab`
    4. `.\venv\Scripts\ruff.exe format fastapi tests benchmarks/lab --check`
    5. `$env:PYTHONPATH = "./docs_src"; .\venv\Scripts\pytest.exe -n 2 --dist loadgroup tests scripts/tests/ -q` (**NEVER exceed `-n 2`**; targeted tests run serially without `-n`)
  - Benchmarks: small-scale during dev (`--filter ... --rounds 3 --warmup 1 --scale 0.5`), full comparison strictly single-slot via Coordinator.

## 3. Verified Architectural Findings Log (From Coordinator + Slot 3 Audits)

1. **`fastapi/dependencies/utils.py`**:
   - `solve_dependencies()` (`708-725`) rebuilds `get_dependant()` per request for EVERY sub-dep even when `original_call not in overrides`.
   - `solve_dependencies()` (`776-795`) eagerly touches `request.cookies`/`query_params`/`headers` even when param lists are empty.
   - `_validate_value_with_model_field()` (`838`) calls `copy.deepcopy()` on immutable scalar defaults.
   - Missing cycle detection in static `get_dependant()` (`305-384`) & runtime `dependency_overrides` (`708-737`).
   - `get_typed_signature()`/`get_typed_return_annotation()` (`249, 275`) omit `_impartial` unwrap for `functools.partial`.
   - `analyze_param()` (`495-503, 568, 573, 593`) mutates caller-supplied default `FieldInfo` in-place.
   - `Json[list[...]]` empty query string bug (`875`); empty `"required": []` in `_get_form_model_schema()` (`1312`).
2. **`fastapi/routing.py`**:
   - **[P0]** `APIRouter.include_router()` (`3621-3628`) runs `on_startup`/`on_shutdown` handlers $(D+1)\times$ under `_DefaultLifespan`.
   - **[P0]** SSE/JSONL/raw streaming generators (`609-640, 710-729, 739-755`) don't deterministically `aclose()`/`close()` on disconnect/cancellation before `request_stack` unwinds.
   - **[P0/P1]** `is_sse_stream` in `get_request_handler()` (`432`) omits `is_generator`, breaking non-generator `EventSourceResponse` endpoints.
   - **[P1]** `_endpoint_context_cache` (`292-315, 449-458, 833-841`) mutates a shared cached dict in-place across concurrent requests + ABA `id()` reuse bug.
   - **[P1]** `_FrontendRouteGroup._solve_dependencies()` (`2387-2400`) keeps `function_stack` open during static file streaming.
   - **[Perf]** `email.message.Message()` instantiated per JSON body request (`479-484`); `_serialize_data` closure created on non-streaming requests (`545-570`); quadratic $O(D^2 \cdot R)$ route matching in `_IncludedRouter` (`1899-1953`).
3. **`fastapi/encoders.py` & `fastapi/_compat/shared.py`**:
   - Per-call `{}` allocation (`231`), primitive check after `BaseModel`/`is_dataclass`/`Enum`/`PurePath` (`243-278`), unconditional `set(obj.keys())` (`283`), recursive kwargs call for every plain `str` key & primitive value (`298-334`).
   - `dataclasses.is_dataclass(obj)` crashes on class objects (`260`) and `asdict()` deepcopies (breaks nested `custom_encoder` & non-deepcopyable fields); `Enum` doesn't recurse on non-primitive `.value` (`274`); `BaseModel` drops `custom_encoder` (`253`); `is_pydantic_v1_model_instance` uses thread-unsafe `warnings.catch_warnings()` on every fallback (`_compat/shared.py:186-195`).
4. **`fastapi/openapi/` & `fastapi/_compat/v2.py`**:
   - **[P0]** `route.callbacks` drops `cb_security_schemes` & `cb_definitions` (`openapi/utils.py:382-394`) and overwrites colliding callback names (`393`).
   - **[P1]** `get_openapi_path()` `UnboundLocalError` on custom `Response` subclass without int default `status_code` (`395-408`); `getattr(field_info, "example", None)` vs `_Unset` (`212`); OpenAPI 3.1 §4.7.30 scopes attached to non-OAuth2 schemes (`138-155`).
   - **[Perf]** `get_flat_models_from_model()` (`v2.py:470`) calls uncached `get_model_fields()`, compiling throwaway Rust `TypeAdapter`s 3× across OpenAPI generation.
5. **`fastapi/security/` & WebSocket**:
   - **[P0]** `HTTPBasic.__call__()` (`http.py:204-221`): note NATIVE TEST CONTRACT (`test_security_http_basic_optional.py:35-51`) asserts `401` on invalid base64 / missing `:` even when `auto_error=False`! Safe wins: UTF-8 decode, strict `b64decode(validate=True)`, `realm` CR/LF validation + `quoted-string` escaping.
   - **[P0]** `SecurityBase` raising `HTTPException(401)` on WebSocket routes returns dead `JSONResponse` without closing socket.
   - **[P1]** `OAuth2*Bearer` accepts empty Bearer tokens (`oauth2.py:539, 645`); `APIKey*`/`OpenIdConnect` raise `starlette.HTTPException` instead of `fastapi.HTTPException`; `get_websocket_app()` drops `BackgroundTasks` (`routing.py:847-867`).
   - *(NATIVE CONTRACT)*: `OAuth2PasswordRequestFormStrict` snapshots explicitly omit `"format": "password"`; keep `exclude_none=True` in `openapi/utils.py:671`; keep `fastapi.routing._PING_INTERVAL` monkeypatchable.
6. **`fastapi/applications.py`, `asyncexitstack.py`, `sse.py`, `_body_limit.py`**:
   - **[P1]** `FastAPI.openapi()` (`applications.py:1129`) ignores `self.webhooks._get_routes_version()`.
   - **[P1]** `AsyncExitStackMiddleware` (`asyncexitstack.py:16-18`) overwrites `scope["fastapi_middleware_astack"]` without restoring outer stack in nested mounted FastAPI apps.
   - **[P1]** `format_sse_event()` (`sse.py:219-229`) interpolates `event`/`id`/`retry` without CR/LF/NUL validation (frame injection).

## 4. Commit History & Red-Team Rejections Log

- **`3dadebc`** (`2026-11-27 13:52+08:00`) — `perf(di,routing): optimize hot-path dependency resolution and fix endpoint_ctx concurrency`
  - Files: `fastapi/dependencies/utils.py`, `fastapi/routing.py` (`194 insertions(+), 134 deletions(-)`)
  - Gates: `reviewer-agent` **`APPROVE`**; `5,317 passed, 0 failed` (`pytest -n 2`); `mypy`/`ty`/`ruff` 0 errors.
  - Speedups vs `baseline_results.json`: `di_solve_overrides_active` **5.91×** (`441.36us -> 74.69us`), `di_overrides_active` **3.98×** (`696.59us -> 175.11us`), `di_simple_get` **1.84×** (`329.33us -> 178.78us`), `di_solve_direct` **1.59×** (`119.41us -> 75.11us`), `req_post_json_body` **1.57×** (`255.87us -> 163.09us`).
- **`9b41fd9`** (`2026-11-27 13:52+08:00`) — `test,bench(lab): add DI/concurrency/encoder/OpenAPI 3.1 fuzzer suites and micro-benchmarks`
  - Files: `benchmarks/lab/` (`bench_suite.py`, `baseline_results.json`) + `tests/lab/` (70 tests across DI/concurrency, OpenAPI 3.1 fuzzer, encoder equivalence) (`4,357 insertions(+)`).
  - Gates: `reviewer-agent` **`APPROVE`**; `70/70` pass in 3.07s; `mypy`/`ty`/`ruff` 0 errors.
- **Red-Team Rejection #1 (PR #2 — `2026-11-27 16:16+08:00`)**: `reviewer-agent` issued `VERDICT: REQUEST_CHANGES` on `fastapi/encoders.py:412`: forwarding `custom_encoder` into `_jsonable_encoder(obj_dict, ...)` after `BaseModel.model_dump(mode="json")` allowed `custom_encoder={dict: ...}` to hijack `BaseModel`s and `custom_encoder={str: ...}` to mutate model JSON field keys. Bounced back immediately to Slot 1 (`custom_encoder` -> `None`) + regression test added by Slot 2.
- **Red-Team Rejection #2 (`tests/lab/test_surprise_audit_fixes.py` — `2026-11-27 16:23+08:00`)**: `reviewer-agent` issued `VERDICT: REQUEST_CHANGES` on brittle wall-clock timing assertions (`time.sleep(0.08)` + `ping_elapsed < 0.06`) in Defect #2 tests (`L247, 279-300, 315, 347-367`). Bounced back immediately to Slot 2 to replace with deterministic two-event `threading.Event` rendezvous (`serializer_started` + `ping_completed`).
- **Red-Team Rejection #3 (Surprise Audit 4-Defect Hotfix — `2026-11-27 17:00+08:00`)**: `reviewer-agent` issued `VERDICT: REQUEST_CHANGES` catching 3 genuine subtle bugs: (a) mid-`await` client disconnect in async JSONL/raw streaming still cancelled generator `finally: await ...` under AnyIO level-triggered `tg.cancel_scope`; (b) SSE `runner_task` double-awaited failed tasks in `finally:` and had an unretrieved-exception race; (c) dual `WebSocket` instance `application_state` hazard in `http_exception_handler` when `scope["extensions"]` contains `"websocket.http.response"`. Bounced back immediately to Slot 1 (while confirming native `tests/test_forms_optional_models.py:577` locks OAS 3.1 `"required": []`).
- **Red-Team Rejection #4 (`_AsyncGeneratorStreamRunner` — `2026-11-27 17:18+08:00`)**: `reviewer-agent` caught a subtle `asyncio` teardown race in `fastapi/routing.py:576, 609-614`: on `_transform` (`ResponseValidationError`) failure, `aclose()` called `task.cancel()` while `_run()` was ALREADY inside `finally: await _close_async_iterable(...)`, aborting native `asyncio` cleanup. Fixed cleanly via `self._finishing = True` guard + clearing `self._item_future = None`.
- **Red-Team Rejection #5 (PR #4A `sub_dependant_cache_key` — `2026-11-27 18:05+08:00`)**: `reviewer-agent` caught a real backwards-compat regression in `fastapi/dependencies/utils.py:775-778`: keying on `use_sub_dependant.call` caused two distinct dependencies overridden to the same callable (`overrides[dep_a] = shared_mock; overrides[dep_b] = shared_mock`) to collide in `dependency_cache`. Bounced back immediately to preserve `sub_dependant.call` as element 0 while using `use_sub_dependant`'s scopes & computed scope.
- **`c2cd6f3`** (`2026-11-27 17:31+08:00`) — `perf,fix(encoders): optimize jsonable_encoder hot path and fix dataclass/Enum/pydantic-v1 edge cases`
  - Gates: `reviewer-agent` **`APPROVE`**; 5,520 passed (including verbatim `05e6df7` byte-for-byte differential suite); pushed to `github`.
  - Formal speedups: `enc_large_nested_dict` **22.67×**, `enc_small_dict` **16.50×**, `enc_dataclass_nested` **11.30×**, `req_return_large_dict_no_model` **9.87×**, `enc_pydantic_model_list` **8.26×**, `enc_custom_orm_objects` **6.66×**.
- **`4ca8fd5`** (`2026-11-27 17:31+08:00`) — `fix(routing,di,openapi,security): harden streaming teardown, event-loop offloading, callbacks/form unions, and WS/Basic auth`
  - Gates: `reviewer-agent` **`APPROVE`** (after 4 refinement cycles); 5,520 passed; pushed to `github`.
- **`23819bd`** (`2026-11-27 17:31+08:00`) — `test,bench(lab): add surprise audit regression suites, security/WS tests, 20-route E2E and 500-1000 route startup benchmarks`
  - Gates: `reviewer-agent` **`APPROVE`**; 273/273 `tests/lab/` pass; pushed to `github`.
  - E2E 20-route back-to-back (`05e6df7` vs `23819bd`): Normal **1.16×** (`898.0 -> 1,041.5 req/s`, re-run `937.1`), Overrides **3.38×** (`286.7 -> 970.3 req/s`).
  - Large-app baseline locked (`benchmarks/lab/large_app_baseline.json`): 500 routes startup `4,470.71ms` / cold OpenAPI `2,150.99ms`; 1,000 routes startup `8,117.42ms` / cold OpenAPI `3,862.43ms`.
- **Native Contract Discovery (`tests/test_computed_fields.py:269`)**: `test_shared_models_do_not_rebuild_field_schemas_per_route` asserts `assert build_counts[0] > 0` and `assert build_counts[0] == build_counts[1]` (`[2, 2]`), which relies on `get_flat_models_from_model()` calling `get_model_fields(model)`. Because Iron Rule #1 forbids altering native `tests/` assertions, we kept `get_model_fields(model)` in `get_flat_models_from_model()` on this branch and will list eliminating it (+ updating `test_computed_fields.py:269` to `[0, 0]`) in `UPSTREAM_CANDIDATES.md`.
- **Red-Team Rejection #6 (PR #4A `get_definitions()` `input_types` — `2026-11-27 21:34+08:00`)**: `reviewer-agent` caught that untyped `{f.field_info.annotation for f in fields}` crashes on unhashable annotations (`Annotated[str, {"meta": 1}]`) and can drop definitions across modes / `WithJsonSchema`. Fixed via mode-separated `validation_input_types` / `serialization_input_types` guarded by `not f.field_info.metadata and lenient_issubclass(f.field_info.annotation, (BaseModel, Enum))`.
- **`ae6115a`** (`2026-11-27 21:42+08:00`) — `fix,perf(di,openapi): harden DI cycles/cache keys, webhook cache invalidation, and OpenAPI generation`
  - Files: `fastapi/_compat/v2.py`, `fastapi/applications.py`, `fastapi/dependencies/utils.py`, `fastapi/openapi/utils.py`, `tests/lab/test_large_app_openapi_differential.py`, `benchmarks/lab/large_app_baseline.json` (`1,537 insertions(+), 25 deletions(-)`).
  - Gates: `reviewer-agent` **`APPROVE`**; **5,540 passed, 41 skipped, 1 xfailed, 0 failed (92.93s)**; `mypy`/`ty`/`ruff` 0 errors; pushed to `github` (`23819bd..ae6115a`).
  - Large-app impact: 500 routes startup **1.14×** (`4,470.71 -> 3,909.41ms`), cold OpenAPI **1.26×** (`2,150.99 -> 1,704.61ms`); 1,000 routes startup **1.15×** (`8,117.42 -> 7,038.92ms`), cold OpenAPI **1.45×** (`3,862.43 -> 2,662.03ms`); **100% EXACT `openapi_sha256` match** on both 500 and 1,000 routes!
- **`49dee75`** (`2026-11-27 22:12+08:00`) — `perf(routing,compat): eliminate redundant include_router builds and cache bare BaseModel TypeAdapters` (**PR #4B**)
  - Files: `fastapi/routing.py`, `fastapi/_compat/v2.py`, `tests/lab/test_large_app_openapi_differential.py` (`899 insertions(+), 90 deletions(-)`).
  - Gates: `reviewer-agent` **`APPROVE`** (first pass!); **5,545 passed, 41 skipped, 1 xfailed, 0 failed (98.41s)**; `mypy`/`ty`/`ruff` 0 errors; pushed to `github` (`ae6115a..49dee75`).
  - Large-app breakthrough vs `large_app_baseline.json`:
    - **500 routes**: Startup **`8.28×`** (`4,470.71 -> 540.19ms`), Cold OpenAPI **`4.74×`** (`2,150.99 -> 453.73ms`), `openapi_sha256`: **EXACT**.
    - **1,000 routes**: Startup **`8.08×`** (`8,117.42 -> 1,004.80ms`), Cold OpenAPI **`4.24×`** (`3,862.43 -> 911.75ms`), Total Cold-Start-to-`/docs` **`6.25×`** (`11.98s -> 1.92s`), `openapi_sha256`: **EXACT** (`3cdd5d18...`).
  - Published `UPSTREAM_CANDIDATES.md` and refreshed `HOURLY_BRIEF.md`.
- **Red-Team Rejection #7 (PR #5 `_match_plan` custom `APIRouter.handle()` — `2026-11-28 02:06+08:00`)**: `reviewer-agent` caught `fastapi/routing.py:3071-3084` retaining `_match_plan` across custom `APIRouter.handle()` overrides that mutate `scope["headers"]`/`state` (risking stale re-match and internal key leak). Fixed by popping `_FASTAPI_MATCH_PLAN_KEY` right before custom `handle()` + added companion test (`test_custom_router_handle_header_mutation_re_matches_and_hides_match_plan`), plus `"path" in scope` guard and `_TrackedRouteList.__copy__`.
- **`99f7b0d`** (`2026-11-28 02:19+08:00`) — `perf,fix(routing): eliminate nested _IncludedRouter O(D^2*R) re-matching and track direct routes mutations` (**PR #5**)
  - Files: `fastapi/routing.py`, `tests/lab/test_nested_routing_dispatch.py`, `benchmarks/lab/bench_uvicorn_realistic.py` (`4,018 insertions(+), 62 deletions(-)`).
  - Gates: `reviewer-agent` **`APPROVE`**; **5,559 passed, 41 skipped, 1 xfailed, 0 failed (101.98s)**; `mypy`/`ty`/`ruff` 0 errors; pushed to `github` (`49dee75..99f7b0d`).
  - Verified 200-route back-to-back speedups vs `49dee75`: `ASGITransport` **1.44×** throughput / **1.55×** p50 / **1.35×** p99 / **1.76×** `stream_jsonl` p50 / **1.58×** `stream_sse_and_raw` p99; Direct real `uvicorn` (`trust_env=False` fixing host `HTTP_PROXY` trap) **1.52×** p95 / **1.47×** p99 / **2.74×** `stream_jsonl` p50; 2-min 86,691-req soak laser-flat **`90.05 -> 90.08 MiB`** (`-0.0048 MiB/min`, `open_sessions=0/0`).
- **Red-Team Rejection #8 (PR #6 SSE LIFO `BrokenResourceError` + ASGI 2.4 `ExceptionGroup` — `2026-11-28 02:43+08:00`)**: Both `reviewer-agent` and Slot 2's `test_streaming_hardening.py` independently caught `push_async_callback(sse_receive_stream.aclose)` unwinding before `tg.cancel_scope.cancel()` (raising `BrokenResourceError` or double-cancelling async `finally:`). Fixed via `async with receive_stream:` wrapping `tg`, `host_exc` bare re-raise for ASGI 2.4 `ClientDisconnect`, and `runner_finishing` guard.
- **`965b14e`** (`2026-11-28 03:10+08:00`) — `perf,fix(routing,sse): consolidate SSE pipeline, streamline async stream runner, and fix ASGI 2.4 disconnect` (**PR #6**)
  - Files: `fastapi/routing.py`, `fastapi/sse.py`, `tests/lab/test_streaming_hardening.py` (`1,581 insertions(+), 102 deletions(-)`).
  - Gates: `reviewer-agent` **`APPROVE`**; **5,576 passed, 41 skipped, 1 xfailed, 0 failed (109.92s)**; `mypy`/`ty`/`ruff` 0 errors; pushed to `github` (`99f7b0d..965b14e`).
  - Direct real-`uvicorn` 200-route interleaved vs `99f7b0d`: **1.13×** RPS (`438.4 -> 494.2`), **1.15×** p50 (`21.89 -> 19.04ms`), **1.16×** p95 (`58.48 -> 50.39ms`), **1.17×** p99 (`85.87 -> 73.62ms`), **1.17×** `stream_sse_and_raw` p99, **1.29×** `json_large_nested` p99; **2.69×** fewer AnyIO `_run_coro`, **-36.0%** event-loop callbacks, **9.6×** lower `tracemalloc` peak (`4.464 -> 0.464 MiB`).
- **`d41058d`** (`2026-11-28 04:06+08:00`) — `perf(di,concurrency): add lazy Response propagation, Dependant runtime cache, lazy param metadata, and slotted CMs` (**PR #7**)
  - Files: `fastapi/_compat/v2.py`, `fastapi/concurrency.py`, `fastapi/dependencies/models.py`, `fastapi/dependencies/utils.py`, `fastapi/routing.py`, `tests/lab/test_di_runtime_cache_and_lazy_response.py` (`1,860 insertions(+), 132 deletions(-)`).
  - Pre-merge gate catch: `3 logfire` tests call `dataclasses.replace(solved, values=new_values)` -> fixed cleanly via slotted `_SolvedDependencyBase` + `@dataclass(init=False)` `SolvedDependency` preserving exact upstream `dataclasses.fields()` and `__replace__()`.
  - Gates: `reviewer-agent` **`APPROVE`**; **5,593 passed, 41 skipped, 1 xfailed, 0 failed (116.89s)**; **17/17** DI semantic-lock tests passed identically on unmodified `965b14e` AND PR #7; `mypy`/`ty`/`ruff` 0 errors; pushed to `github` (`965b14e..d41058d`).
  - Real-`uvicorn` 200-route impact: `solve_dependencies()` **5.29× faster** (`0.185s -> 0.035s`); cumulative `run_asgi` CPU **7.02× lower** (`0.856s -> 0.122s`), **4.50× fewer Python calls** (`1.42M -> 316k`); peak real-`uvicorn` run **`797.9 req/s`**, p50 **`11.68 ms`**, p95 **`30.22 ms`**, p99 **`47.03 ms`**.
- **`7b1058e`** (`2026-11-28 20:19+08:00`) — `fix(routing,concurrency,compat,sse,middleware): fix PR #8 lifecycle/SSE/WS bugs and 4 Round-2 audit hazards` (**Commit #11**)
  - Files: `fastapi/{_compat/v2,concurrency,dependencies/models,dependencies/utils,middleware/asyncexitstack,routing,sse}.py`, `tests/lab/test_p0_lifespan_middleware_ws_sse_fixes.py`, `tests/lab/test_surprise_audit_round2_fixes.py` (`3,061 insertions(+), 83 deletions(-)`).
  - Pre-merge red-team rigor: fresh read-only `DeepInvestigator` caught 7 subtle edge-case issues -> fixed via fresh `DeepCoder` (+3 more edge cases: `CustomErrorSchema`, `TaggedUnionSchema`, cross-thread exception traceback) -> fresh read-only `diff-reviewer` **`VERDICT: APPROVE`**.
  - Gates: **5,625 passed, 41 skipped, 1 xfailed, 0 failed (126.80s)**; `mypy`/`ty`/`ruff` 0 errors.
- **Standalone Clean Upstream PR Branches (Branched Directly From `origin/master` `05e6df7`, Verified Independently & `diff-reviewer` `APPROVE`)**:
  1. `upstream/fix-nested-router-matching-regression` (`8600b32`, **✅ pushed to `github`**): `5,261 passed, 0 failed`, `mypy`/`ty`/`ruff` 0 errors.
  2. `upstream/optimize-include-router-startup-openapi` (`f9fb04a`, **local ready — push pending `gh auth refresh`**): `5,265 passed, 0 failed`, `mypy`/`ty`/`ruff` 0 errors (included `diff-reviewer` catch fixing mutated `route.responses[code]["model"]`).
  3. `upstream/fix-include-router-duplicate-lifespan-events` (`ad8e9d7`, **local ready — push pending `gh auth refresh`**): `5,274 passed, 0 failed`, `mypy`/`ty`/`ruff` 0 errors (100% statement+branch coverage on `asyncio`+`trio`).
- **`e4f19d6`** (`2026-11-28 22:34+08:00`) — `perf(di,encoders,routing): accelerate solve_dependencies, param model extraction, and exact-leaf encoding` (**PR #9 / Commit #12**)
  - Files: `fastapi/dependencies/{models,utils}.py`, `fastapi/encoders.py`, `fastapi/routing.py`, `tests/lab/test_pr9_di_param_and_encoder_hotpath.py` (`5 files, +2,231/-159`).
  - Pre-merge rigor: `DeepCoder` Improvement Worker caught & fixed 5 deep edge cases (`populate_by_name`/`validate_by_alias=False` on `dict`/`BaseModel`/`dataclass` fields with `field.config is None`, custom `__get_pydantic_core_schema__`, in-place `model_config` + `model_rebuild(force=True)`, `field_info.metadata` mutation, scalar `*_param_name` zero-input guard) + fresh read-only `diff-reviewer` **`VERDICT: APPROVE`**.
  - Gates: **5,640 passed, 41 skipped, 1 xfailed, 0 failed (117.16s)**; `ruff`/`ty`/`mypy` 0 errors; 200-route 400-req `cProfile`: `SolvedDependency.__init__` `1,941 -> 400` (-79.4%), `solve_dependencies` `isinstance` `3,882 -> 800` (-79.4%), FastAPI `cast`/`_CallableGenericAlias` `1,541 -> 0` (-100%), `encoders.py` `isinstance` `11,594 -> 2,480` (-78.6%), `dataclasses.is_dataclass` `2,542 -> 1,240` (-51.2%). Local ready — push pending `gh auth refresh -h github.com`.
- **Deep 4-Category Read-Only Audit (`f4e30e45` on `05e6df7..7b1058e`, `2026-11-28 23:04+08:00`) — 8 Real Confirmed Findings (F5 already fixed in PR #9 `e4f19d6`; 0 standalone memory leaks)**:
  - **F1 [P0]** (`fastapi/routing.py:641-650, 713-738`): `_AsyncGeneratorStreamRunner._run()` permanent unkillable deadlock on disconnect when async generator catches `CancelledError` and yields a final chunk (`self._closed` checked after `await waiter` while `aclose()` shields `await task`).
  - **F2 [P0]** (`fastapi/routing.py:1085-1098, 1125-1136`): `_sse_producer_cm()` permanent unkillable deadlock when `send_stream` buffer is full & SSE generator yields on cancel (`receive_stream` stays open outside `tg` while `await runner_task` is shielded).
  - **F3 [P1]** (`fastapi/routing.py:575-594, 1225-1246, 1276-1285`): Sync JSONL & sync raw `StreamingResponse` raise `ValueError: generator already executing` (masking `CancelledError`) & leak `finally:` on ASGI 2.4 raw `Task.cancel()` during threadpool `next(gen)` -> unify `threading.Lock` + deferred-close handoff across sync JSONL/raw/SSE.
  - **F4 [P1]** (`fastapi/dependencies/utils.py`): Overriding a `yield` dep with a plain function drops `"request"` from `raw_cache_key[2]`, breaking `Depends(db)` / `Depends(db, scope="request")` cache sharing -> `computed_scope = _get_computed_scope(dependant=sub_dependant) or raw_cache_key[2]`.
  - **F5 [P1]** (`fastapi/routing.py:2285-2294`): Mutated `route.responses[code]["model"]` stale `orig_field` clone — **ALREADY FIXED in PR #9 (`e4f19d6`)** (add `and not orig_field.field_info.metadata` for defensive completeness).
  - **F8 [P2]** (`fastapi/routing.py:722-733, 1059-1136`): Pre-start cancel leaks in `_AsyncGeneratorStreamRunner.aclose()` (`_started` flag fallback close) and `_sse_producer_cm()` (`await checkpoint_if_cancelled()` + shared `closed` fallback close in `finally:`, plus `_fallback_stream` closing `aiter`).
  - **F6 [P2]** (`fastapi/dependencies/models.py:269-310`, `fastapi/routing.py:2353, 2368, 2375`): `_DependantRuntimeCache` stale on runtime mutation of `own_oauth_scopes`/`parent_oauth_scopes`/`security_scopes_param_name`/`dependencies` (validate tuple snapshots) + clear `_runtime_cache = None` after `copy.copy`.
  - **F7 [P2]** (`fastapi/_compat/v2.py:529-561`): `get_definitions()` emits spurious `M-Input` + orphan `M-Output` when a request input model appears on a response model only inside `Field(exclude=True)` -> add `exclude_excluded=True` for `flat_serialization_models`.
  - **Memory Category**: Confirmed **ZERO** unbounded cache growth or reference cycles across all caches (`_bare_model_type_adapter_cache`, `_endpoint_context_cache`, `_TrackedRouteList`, `_active_default_lifespans`, `_FASTAPI_MATCH_PLAN_KEY`, `AsyncExitStackMiddleware`, etc.).
- **`dbed49b`** (`2026-11-28 23:16+08:00`) — `docs,bench(lab): archive lab brief, decisions, memory, roadmap, and real-uvicorn snapshots` (**Commit #13**) — archived 10 untracked lab docs & real-`uvicorn` JSON snapshots cleanly on `ai-lab/fastapi-hardening`.
- **`9b09db2`** (`2026-11-29 00:17+08:00`) — `perf,fix(routing): add version-cached APIRouter.app() dispatch table and restore astack scope keys` (**PR #10 / Commit #14**)
  - Files: `fastapi/routing.py`, `tests/lab/test_pr10_router_dispatch_and_astack_restore.py` (`2 files, +2,136/-55`).
  - Pre-merge rigor: `DeepCoder` Improvement Worker caught & fixed 5 edge cases (`request_response` returning `None` sentinel, `_IncludedRouter._get_static_prefix` `"matches" in self.__dict__`, `_IncludedRouter._match` missing `"method"`, `_routes_version_lock` around cache commit, multi-method static early `break`), verified 15,840-req differential fuzzer `0 mismatches` + real-`uvicorn` `contextlib.py:486` eliminated from Top-10 `tracemalloc` & `APIRouter.app()` eliminated from Top-15 `cProfile`; fresh read-only `diff-reviewer` (`db69795b`) **`VERDICT: APPROVE`**.
  - Gates: **5,657 passed, 41 skipped, 1 xfailed, 0 failed (109.82s)**; `ruff`/`ty`/`mypy` 0 errors. Local ready — push pending `gh auth refresh -h github.com`.
- **`ce7719c`** (`2026-11-29 01:16+08:00`) — `fix(routing,sse): eliminate P0 streaming/SSE disconnect deadlocks, sync cancel race, and pre-start leaks` (**PR #11 / Commit #16**)
  - Files: `fastapi/routing.py`, `tests/lab/test_pr11_streaming_disconnect_deadlocks.py` (`2 files, +2,272/-154`).
  - Pre-merge rigor: Fixed all 4 confirmed streaming/SSE findings from `f4e30e45` (**F1 [P0]**, **F2 [P0]**, **F3 [P1]**, **F8a/F8b [P2]**) + 7 extra concurrency/cancellation bugs caught by `DeepCoder` Improvement Worker (double `Task.cancel()` `asyncio.shield`, sync `aclose()` & cancel-handler error propagation, concurrent `aclose()` waiting, outer `anyio.CancelScope` vs raw `Task.cancel()` on sync SSE, `_sse_with_keepalive` `ClosedResourceError`, iter-vs-next close check, `__aiter__()` failure cleanup); fresh read-only `diff-reviewer` (`37e05bc5`) **`VERDICT: APPROVE`**.
  - Gates: **5,694 passed, 41 skipped, 1 xfailed, 0 failed (121.61s)**; `ruff`/`ty`/`mypy` 0 errors. Local ready — push pending `gh auth refresh -h github.com`.

**Subagent Policy (2026-11-29)**: 每个角色一个长期会话，**不按时间轮换**；只有上下文吃紧、连续两轮零产出、角色换赛道这三种情况才换，换之前在 MEMORY.md 写交接。详见 `D:oss-labsSUBAGENT_POLICY.md`。
