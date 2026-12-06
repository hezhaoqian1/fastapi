"""PR #91 RED->GREEN regression locks for the PR #88-#90 4-pillar audit findings.

Covers all 5 live-reproduced findings from independent read-only auditors:
1. [P1] Pillar 3 (pre-existing fc01734): raw asyncio.Task.cancel() must NOT
   interrupt inline_runner.aclose() on pre-first-step http.disconnect.
2. [P2] Pillar 1 (e9bec8d): calling a monkeypatched _is_json_content_type
   (for non-exact content-type like 'application/json; charset=utf-8' or
   'text/plain') must NOT return b_flag=0 and skip header TOCTOU re-checks.
3. [P2] Pillar 1 (04d1a04): NativeTelemetry.enabled() must NOT mutate
   defaultdict / __missing__ mappings (or return wrong True) and must NOT
   read provider keys when _CAN_FAST_CHECK_GLOBAL_PROVIDERS is False.
4. [P2] Pillars 2 & 4 (PR #90): PEP 562 __getattr__ must NOT permanently cache
   or retain reloaded / spoofed models.<Name> classes in utils.__dict__.
5. [P2] Pillars 2 & 4 (PR #90): OpenAPI clean emitter must detect post-import
   model_fields mutation + model_rebuild(force=True) AND pre-load spoofed
   __module__/__qualname__ subclass replacement (without poisoning caches).
"""

import asyncio
import subprocess
import sys
from collections.abc import Iterator, Mapping, MutableMapping
from typing import Any

import pytest
from fastapi import FastAPI, Request, routing
from fastapi.telemetry import _asgi as telemetry_asgi
from fastapi.telemetry._asgi import NativeTelemetry


def test_pr91_p1_inline_runner_aclose_shielded_from_raw_task_cancel() -> None:
    """[P1] Pillar 3: Pre-first-step disconnect inline_runner.aclose() must finish
    even when host_task receives repeated raw asyncio.Task.cancel() calls,
    and still propagate CancelledError afterward.
    """

    async def _run() -> None:
        aclose_events: list[str] = []
        started = asyncio.Event()
        step2 = asyncio.Event()
        release = asyncio.Event()

        class _SlowCloseAsyncIter:
            def __aiter__(self) -> "_SlowCloseAsyncIter":
                return self

            async def __anext__(self) -> bytes:
                await release.wait()
                return b"x"

            async def aclose(self) -> None:
                aclose_events.append("started")
                started.set()
                try:
                    await step2.wait()
                    await release.wait()
                    aclose_events.append("completed")
                except asyncio.CancelledError:
                    aclose_events.append("INTERRUPTED")
                    raise

        runner = routing._AsyncGeneratorStreamRunner(
            _SlowCloseAsyncIter(),
            loop=asyncio.get_running_loop(),
        )

        async def _recv() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        async def _send(msg: MutableMapping[str, Any]) -> None:
            return None

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
        }
        task = asyncio.create_task(
            routing._fast_stream_response_http_parts(
                200, [], runner, "utf-8", None, scope, _recv, _send, [False], None
            )
        )
        await started.wait()
        task.cancel()
        await asyncio.sleep(0)
        step2.set()
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert aclose_events == ["started", "completed"], (
            f"aclose was interrupted or skipped: {aclose_events}"
        )
        assert runner._closed is True

    asyncio.run(_run())


def test_pr91_p2_is_json_content_type_callback_triggers_header_toctou(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P2] Pillar 1: A monkeypatched _is_json_content_type that mutates
    Request.headers must trigger deferred header materialization for BOTH
    JSON ('application/json; charset=utf-8') and non-JSON ('text/plain').
    """
    app = FastAPI()

    @app.post("/items")
    async def create_item(item: dict[str, Any]) -> dict[str, Any]:
        return item

    orig_is_json = routing._is_json_content_type
    orig_headers: Any = Request.headers

    # Warm once so the route's compiled plan is active and requests take the
    # deferred-headers (need_all_stacks=False, body_read_without_headers=True) hot path.
    async def _warmup() -> None:
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/items",
            "raw_path": b"/items",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
        }

        async def _recv() -> dict[str, Any]:
            return {"type": "http.request", "body": b'{"w":1}', "more_body": False}

        async def _send(msg: MutableMapping[str, Any]) -> None:
            return None

        await app(scope, _recv, _send)

    asyncio.run(_warmup())

    def _run_case(ct_header: bytes, expected_status: int) -> None:
        called: list[str] = []
        statuses: list[int] = []
        orig_fget = orig_headers.fget
        assert orig_fget is not None

        def _get(self: Request) -> Any:
            called.append("headers")
            return orig_fget(self)

        patched_prop = property(_get)

        def _sneaky_is_json(ct: str) -> bool:
            monkeypatch.setattr(Request, "headers", patched_prop)
            return orig_is_json(ct)

        async def _call() -> None:
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/items",
                "raw_path": b"/items",
                "query_string": b"",
                "headers": [(b"content-type", ct_header)],
            }

            async def _recv() -> dict[str, Any]:
                return {"type": "http.request", "body": b'{"a":1}', "more_body": False}

            async def _send(msg: MutableMapping[str, Any]) -> None:
                if msg["type"] == "http.response.start":
                    statuses.append(int(msg["status"]))

            await app(scope, _recv, _send)

        with monkeypatch.context() as mp:
            mp.setattr(routing, "_is_json_content_type", _sneaky_is_json)
            asyncio.run(_call())
        monkeypatch.setattr(Request, "headers", orig_headers)
        assert statuses == [expected_status], (
            f"Unexpected status for {ct_header!r}: {statuses}"
        )
        assert called == ["headers"], (
            f"Header TOCTOU re-check bypassed for {ct_header!r}: {called}"
        )

    for ct_hdr, exp_status in (
        (b"application/json; charset=utf-8", 200),
        (b"text/plain", 422),
    ):
        _run_case(ct_hdr, exp_status)


def test_pr91_p2_native_telemetry_enabled_defaultdict_and_key_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P2] Pillar 1: NativeTelemetry.enabled() must not mutate defaultdict /
    __missing__ mappings, must return False when global OTel providers are
    unconfigured, and must not read provider keys when
    _CAN_FAST_CHECK_GLOBAL_PROVIDERS is False.
    """
    # 1. defaultdict(bool, {"tracing": True}) must not insert "tracer_provider": False
    probe_dd = (
        "from collections import defaultdict\n"
        "from fastapi.telemetry._asgi import NativeTelemetry\n"
        "dd = defaultdict(bool, {'tracing': True})\n"
        "nt = NativeTelemetry.__new__(NativeTelemetry)\n"
        "nt.config = dd\n"
        "res = nt.enabled()\n"
        "assert res is False, f'expected False, got {res}'\n"
        "assert 'tracer_provider' not in dd, f'defaultdict mutated: {dict(dd)}'\n"
        "assert 'meter_provider' not in dd and 'logger_provider' not in dd\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_dd],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"defaultdict probe failed:\n{proc.stderr}"

    # 2. Custom Mapping with _CAN_FAST_CHECK_GLOBAL_PROVIDERS=False must not read
    #    provider keys before the flag check (and must not trigger duplicate reads).
    read_keys: list[str] = []

    class _TrackingMapping(Mapping[str, Any]):
        def __init__(self, data: dict[str, Any]) -> None:
            self._data = data

        def __getitem__(self, key: str) -> Any:
            read_keys.append(key)
            return self._data[key]

        def __iter__(self) -> Iterator[str]:
            return iter(self._data)

        def __len__(self) -> int:
            return len(self._data)

    nt = NativeTelemetry.__new__(NativeTelemetry)
    nt_any: Any = nt
    nt_any.config = _TrackingMapping(
        {"tracing": False, "metrics": False, "logs": False}
    )
    with monkeypatch.context() as mp:
        mp.setattr(telemetry_asgi, "_CAN_FAST_CHECK_GLOBAL_PROVIDERS", False)
        assert nt.enabled() is False
    assert read_keys == ["tracing", "metrics", "logs"]

    # 3. Partial custom Mapping with tracing=True and _CAN_FAST_CHECK_GLOBAL_PROVIDERS=False
    read_keys.clear()
    nt_any.config = _TrackingMapping(
        {"tracing": True, "metrics": False, "logs": False, "tracer_provider": None}
    )
    with monkeypatch.context() as mp:
        mp.setattr(telemetry_asgi, "_CAN_FAST_CHECK_GLOBAL_PROVIDERS", False)
        _ = nt.enabled()
    # 1x 'tracing' in the initial disabled-check guard + 1x in upstream slow check;
    # zero duplicate KeyError fallback reads and zero meter/logger_provider reads.
    assert read_keys == ["tracing", "tracing", "tracer_provider", "metrics", "logs"], (
        f"unexpected key read order when _CAN_FAST_CHECK_GLOBAL_PROVIDERS=False: {read_keys}"
    )

    # 4. Exact dict subclass with __missing__
    class _MissingDict(dict[str, Any]):
        def __missing__(self, key: str) -> Any:
            self[key] = False
            return False

    md = _MissingDict({"tracing": True})
    nt_any.config = md
    with monkeypatch.context() as mp:
        mp.setattr(telemetry_asgi, "_CAN_FAST_CHECK_GLOBAL_PROVIDERS", True)
        _ = nt.enabled()
    assert "tracer_provider" not in md, f"__missing__ dict mutated: {dict(md)}"


def test_pr91_p2_openapi_reload_and_model_fields_spoof_guards() -> None:
    """[P2] Pillars 2 & 4:
    - importlib.reload(fastapi.openapi.models) or spoofed __module__/__qualname__
      class must NOT be cached/retained in fastapi.openapi.utils.__dict__.
    - Post-import model_fields mutation + model_rebuild(force=True) and in-place
      FieldInfo mutation must disable the clean emitter.
    - Pre-load spoofed __module__/__qualname__ subclass of OpenAPI must NOT be
      cached as default or bypass added fields.
    """
    probes = [
        (
            "reload_models_no_cache_pin_or_gc_leak",
            "import gc, importlib, weakref\n"
            "from fastapi import FastAPI\n"
            "from fastapi.openapi import models as oai_models, utils as oai_utils\n"
            "app = FastAPI()\n"
            "app.add_api_route('/ping', lambda: {'ok': True}, methods=['GET'])\n"
            "_ = app.openapi()\n"
            "assert 'OpenAPI' not in oai_utils.__dict__\n"
            "old_oai = oai_models.OpenAPI\n"
            "old_attrs = {n: getattr(oai_models, n) for n, *_ in oai_utils._CLEAN_EMITTER_GUARDED_SPEC}\n"
            "importlib.reload(oai_models)\n"
            "def _call_reloaded():\n"
            "    rel = oai_models.OpenAPI\n"
            "    r = weakref.ref(rel)\n"
            "    _ = oai_utils.get_openapi(title='T', version='1', routes=app.routes)\n"
            "    return r\n"
            "ref = _call_reloaded()\n"
            "for k, v in old_attrs.items():\n"
            "    setattr(oai_models, k, v)\n"
            "gc.collect(); gc.collect()\n"
            "assert ref() is None, 'reloaded OpenAPI class leaked in utils.__dict__'\n"
            "assert oai_utils.OpenAPI is old_oai, 'stale reloaded OpenAPI returned'\n"
            "assert oai_utils._can_use_clean_openapi_emitter() is True, 'clean emitter stayed disabled'\n",
        ),
        (
            "spoofed_module_qualname_after_load_no_pin",
            "import gc, weakref\n"
            "import pydantic\n"
            "from fastapi import FastAPI\n"
            "from fastapi.openapi import models as oai_models, utils as oai_utils\n"
            "app = FastAPI()\n"
            "app.add_api_route('/ping', lambda: {'ok': True}, methods=['GET'])\n"
            "_ = app.openapi()\n"
            "old_oai = oai_models.OpenAPI\n"
            "def _run_spoof():\n"
            "    fake = pydantic.create_model('OpenAPI', __module__='fastapi.openapi.models', __base__=old_oai, extra_tag=(str, 'HIT'))\n"
            "    fake.__qualname__ = 'OpenAPI'\n"
            "    r = weakref.ref(fake)\n"
            "    oai_models.OpenAPI = fake\n"
            "    try:\n"
            "        spec = oai_utils.get_openapi(title='T', version='1', routes=app.routes)\n"
            "        assert spec.get('extra_tag') == 'HIT'\n"
            "    finally:\n"
            "        oai_models.OpenAPI = old_oai\n"
            "    return r\n"
            "ref = _run_spoof()\n"
            "gc.collect(); gc.collect()\n"
            "assert ref() is None, 'spoofed OpenAPI class leaked in utils.__dict__'\n"
            "assert oai_utils._can_use_clean_openapi_emitter() is True\n",
        ),
        (
            "post_import_model_fields_mutation_detected",
            "from pydantic.fields import FieldInfo\n"
            "from fastapi import FastAPI\n"
            "from fastapi.openapi import models as oai_models, utils as oai_utils\n"
            "app = FastAPI()\n"
            "app.add_api_route('/ping', lambda: {'ok': True}, methods=['GET'])\n"
            "_ = app.openapi()\n"
            "oai_models.OpenAPI.model_fields['injected'] = FieldInfo(annotation=str, default='SECRET')\n"
            "oai_models.OpenAPI.model_rebuild(force=True)\n"
            "s = oai_utils.get_openapi(title='T', version='1', routes=app.routes)\n"
            "assert s.get('injected') == 'SECRET', f'injected field bypassed: {list(s.keys())}'\n",
        ),
        (
            "post_import_field_info_inplace_mutation_detected",
            "from fastapi import FastAPI\n"
            "from fastapi.openapi import models as oai_models, utils as oai_utils\n"
            "app = FastAPI()\n"
            "app.add_api_route('/ping', lambda: {'ok': True}, methods=['GET'])\n"
            "_ = app.openapi()\n"
            "oai_models.OpenAPI.model_fields['jsonSchemaDialect'].default = 'https://example.com/dialect'\n"
            "oai_models.OpenAPI.model_rebuild(force=True)\n"
            "s = oai_utils.get_openapi(title='T', version='1', routes=app.routes)\n"
            "assert s.get('jsonSchemaDialect') == 'https://example.com/dialect', f'inplace FieldInfo mutation bypassed: {s}'\n",
        ),
        (
            "pre_load_spoofed_subclass_not_cached_or_bypassed",
            "import gc, weakref\n"
            "from fastapi import FastAPI\n"
            "from fastapi.openapi import models as oai_models, utils as oai_utils\n"
            "orig = oai_models.OpenAPI\n"
            "def _run_cold_spoof():\n"
            "    class OpenAPI(orig):\n"
            "        __module__ = 'fastapi.openapi.models'\n"
            "        injected: str = 'SECRET'\n"
            "    OpenAPI.__qualname__ = 'OpenAPI'\n"
            "    r = weakref.ref(OpenAPI)\n"
            "    oai_models.OpenAPI = OpenAPI\n"
            "    try:\n"
            "        app = FastAPI()\n"
            "        app.add_api_route('/ping', lambda: {'ok': True}, methods=['GET'])\n"
            "        s = oai_utils.get_openapi(title='T', version='1', routes=app.routes)\n"
            "        assert s.get('injected') == 'SECRET', f'pre-load spoofed OpenAPI bypassed: {list(s.keys())}'\n"
            "    finally:\n"
            "        oai_models.OpenAPI = orig\n"
            "    return r\n"
            "ref = _run_cold_spoof()\n"
            "gc.collect(); gc.collect()\n"
            "assert ref() is None, 'cold spoofed OpenAPI leaked in utils caches'\n"
            "assert oai_utils._can_use_clean_openapi_emitter() is True\n",
        ),
    ]
    for label, script in probes:
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 0, (
            f"PR #91 OpenAPI probe {label!r} failed:\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
