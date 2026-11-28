# Native Baseline Metrics (`BASELINE.md`)

- **Repository**: `https://github.com/fastapi/fastapi`
- **Branch**: `ai-lab/fastapi-hardening`
- **Base Commit**: `05e6df7` (`Release version 0.165.0 (#16785)`)
- **Recorded At**: `2026-11-27 12:46+08:00`
- **Platform**: Windows, CPython `3.13.15`, `venv` (managed via `uv` with `--no-default-groups --group tests --extra all --frozen`)
- **Key Versions**: `fastapi==0.165.0`, `pydantic==2.14.3`, `pydantic-core==2.50.4`, `starlette==1.7.0`, `anyio==4.14.2`, `pytest==9.1.1`, `mypy==2.3.1`, `ty==0.0.78`, `ruff==0.16.8`

---

## 1. Native Quality Gates (Unmodified `05e6df7`)

| Gate | Command | Result | Details |
| :--- | :--- | :--- | :--- |
| **Native Test Suite** | `PYTHONPATH=./docs_src .\venv\Scripts\pytest.exe -n auto --dist loadgroup tests scripts/tests/` | **5,247 passed** | Full run: 5,245 passed, 41 skipped, 1 xfailed, 2 `test_telemetry` subprocess timeouts under concurrent `mypy` CPU contention; clean rerun of both telemetry tests passed **11/11 (0 failed)**. Use `-n 4 --dist loadgroup` for full regression runs on Windows to avoid subprocess starvation. |
| **Type Check (`mypy`)** | `.\venv\Scripts\mypy.exe fastapi` | **PASS (exit 0)** | `Success: no issues found in 54 source files` |
| **Type Check (`ty`)** | `.\venv\Scripts\ty.exe check --python .\venv fastapi` | **PASS (exit 0)** | `All checks passed!` (0 diagnostics in `fastapi/`; full-repo `ty check` only reports 18 optional `scripts/` deps + 1 Linux-only `os.fork` in `tests/test_telemetry/test_runtime.py:561`) |
| **Lint (`ruff check`)** | `.\venv\Scripts\ruff.exe check fastapi tests docs_src scripts` | **PASS (exit 0)** | `All checks passed!` |
| **Format (`ruff format`)** | `.\venv\Scripts\ruff.exe format fastapi tests --check` | **PASS (exit 0)** | `721 files already formatted` |

---

## 2. Core Source Complexity Baseline (Lines of Code)

| File | Lines | Notes |
| :--- | ---: | :--- |
| `fastapi/routing.py` | 6,963 | `get_request_handler()` (416 L), `_IncludedRouter`/`RouteContext` (625 L), `_Frontend*` (408 L) |
| `fastapi/applications.py` | 5,132 | Public `FastAPI` class & decorator overloads |
| `fastapi/param_functions.py` | 2,605 | Public param factory signatures |
| `fastapi/dependencies/utils.py` | 1,513 | `analyze_param()` (197 L), `solve_dependencies()` (160 L), Form/Body subsystem (464 L) |
| `fastapi/security/oauth2.py` | 693 | OAuth2 flows & password forms |
| `fastapi/openapi/utils.py` | 671 | OpenAPI 3.1 schema assembly |
| `fastapi/_compat/v2.py` | 522 | Pydantic v2 adapter & schema definitions |
| `fastapi/security/http.py` | 423 | `HTTPBase`, `HTTPBasic`, `HTTPBearer`, `HTTPDigest` |
| `fastapi/encoders.py` | 366 | `jsonable_encoder()` hot path |
| `fastapi/security/api_key.py` | 320 | `APIKeyQuery`, `APIKeyHeader`, `APIKeyCookie` |
| `fastapi/dependencies/models.py` | 245 | `Dependant` & callable classifiers |

---

## 3. Initial Micro-Benchmark Baseline (Unmodified `05e6df7`)

Measured by `.\venv\Scripts\python.exe benchmarks/lab/bench_suite.py` (`Rounds: 7 | Warmup: 2 | Total wall time: 28.14s`), locked in [benchmarks/lab/baseline_results.json](file:///D:/oss-labs/fastapi/benchmarks/lab/baseline_results.json).

| Benchmark | Category | Iters/Round | Median (us) | Mean (us) | P95 (us) | Ops/sec |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `enc_small_dict` | `jsonable_encoder` | 10,000 | 17.23 | 17.55 | 20.41 | 58,048.2 |
| `enc_large_nested_dict` | `jsonable_encoder` | 20 | 10,652.94 | 10,821.91 | 11,858.62 | 93.9 |
| `enc_pydantic_model_list` | `jsonable_encoder` | 60 | 3,860.62 | 3,902.29 | 4,286.69 | 259.0 |
| `enc_dataclass_nested` | `jsonable_encoder` | 35 | 9,208.69 | 9,931.03 | 11,699.12 | 108.6 |
| `enc_custom_orm_objects` | `jsonable_encoder` | 60 | 3,579.13 | 3,594.19 | 3,934.06 | 279.4 |
| `di_solve_direct` | `di_and_request` | 1,500 | 119.41 | 116.36 | 126.36 | 8,374.5 |
| `di_solve_overrides_active` | `di_and_request` | 350 | 441.36 | 409.33 | 471.41 | 2,265.7 |
| `di_simple_get` | `di_and_request` | 1,000 | 329.33 | 331.06 | 381.79 | 3,036.4 |
| `di_overrides_active` | `di_and_request` | 300 | 696.59 | 694.00 | 773.66 | 1,435.6 |
| `req_post_json_body` | `di_and_request` | 800 | 255.87 | 268.34 | 334.25 | 3,908.3 |
| `req_return_large_dict_no_model` | `di_and_request` | 15 | 12,131.09 | 12,368.64 | 14,890.05 | 82.4 |
| `openapi_cold_50_routes` | `openapi` | 3 | 135,489.67 | 133,689.84 | 150,547.82 | 7.4 |
| `router_nested_depth4_hit` | `routing` | 500 | 1,459.74 | 1,472.12 | 1,705.58 | 685.1 |

### Key Verified Baseline Bottlenecks
1. **Unrelated `dependency_overrides` rebuild penalty**: 1 unrelated override slows direct `solve_dependencies` by **3.70x** (`119.41 us -> 441.36 us`) and full ASGI `GET` by **2.12x** (`329.33 us -> 696.59 us`).
2. **`jsonable_encoder` hot-path cost**: large nested dict takes **10.65 ms** directly (**12.13 ms** end-to-end without `response_model`), nested dataclasses **9.21 ms**, Pydantic model list **3.86 ms**, custom ORM objects **3.58 ms**.
3. **OpenAPI 3.1 cold generation (50 routes)**: **135.49 ms** median (`7.4 ops/sec`).
4. **Depth-4 nested `include_router` (80 total routes, leaf hit)**: **1.46 ms** median (`685.1 ops/sec`).
