import os
from typing import Any

import pytest
from fastapi import BackgroundTasks, FastAPI, WebSocket
from fastapi.telemetry import _api as telemetry_api
from fastapi.telemetry import _asgi as telemetry_asgi
from fastapi.telemetry import get_telemetry_data
from fastapi.testclient import TestClient
from opentelemetry import _logs, metrics, trace
from opentelemetry import context as otel_context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


def test_disabled_telemetry_skips_otel_context_and_provider_getters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert telemetry_api._active_telemetry_count == 0
    assert telemetry_asgi._CAN_FAST_CHECK_GLOBAL_PROVIDERS

    app = FastAPI()
    bg_ran: list[str] = []

    def bg_task(tag: str) -> None:
        assert get_telemetry_data() is None
        bg_ran.append(tag)

    @app.get("/async")
    async def async_ep(bg: BackgroundTasks) -> dict[str, Any]:
        assert get_telemetry_data() is None
        bg.add_task(bg_task, "async")
        return {"ok": True}

    @app.get("/sync")
    def sync_ep(bg: BackgroundTasks) -> dict[str, Any]:
        assert get_telemetry_data() is None
        bg.add_task(bg_task, "sync")
        return {"ok": True}

    @app.websocket("/ws")
    async def ws_ep(websocket: WebSocket) -> None:
        await websocket.accept()
        assert get_telemetry_data() is None
        await websocket.send_text("pong")
        await websocket.close()

    otel_calls = 0
    orig_get_value = otel_context.get_value

    def spy_get_value(*args: Any, **kwargs: Any) -> Any:
        nonlocal otel_calls
        otel_calls += 1
        return orig_get_value(*args, **kwargs)

    monkeypatch.setattr(otel_context, "get_value", spy_get_value)

    with TestClient(app) as client:
        assert client.get("/async").json() == {"ok": True}
        assert client.get("/sync").json() == {"ok": True}
        with client.websocket_connect("/ws") as ws:
            assert ws.receive_text() == "pong"

    assert bg_ran == ["async", "sync"]
    assert otel_calls == 0
    assert telemetry_api._active_telemetry_count == 0


def test_native_telemetry_enabled_falls_back_on_monkeypatched_provider_getter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    try:
        app = FastAPI()

        @app.get("/ping")
        async def ping() -> dict[str, bool]:
            data = get_telemetry_data()
            return {"has_data": data is not None}

        # Before patching: disabled fast path returns False
        assert app._native_telemetry.enabled() is False
        with TestClient(app) as client:
            assert client.get("/ping").json() == {"has_data": False}

            # Monkeypatch trace.get_tracer_provider dynamically after warmup
            monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
            assert app._native_telemetry.enabled() is True
            assert client.get("/ping").json() == {"has_data": True}
            assert len(exporter.get_finished_spans()) > 0
    finally:
        provider.shutdown()
    assert telemetry_api._active_telemetry_count == 0


def test_native_telemetry_enabled_observes_env_var_and_replaced_environ(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    assert app._native_telemetry.enabled() is False

    # 1. Setting OTEL_PYTHON_TRACER_PROVIDER env var exits the fast path
    load_calls: list[tuple[Any, ...]] = []
    fake_provider = object()

    def fake_load(*args: Any, **kwargs: Any) -> Any:
        load_calls.append(args)
        return fake_provider

    def fake_set(provider: Any, log: bool = True) -> None:
        monkeypatch.setattr(trace, "_TRACER_PROVIDER", provider)

    monkeypatch.setenv("OTEL_PYTHON_TRACER_PROVIDER", "custom_provider")
    monkeypatch.setattr(trace, "_load_provider", fake_load)
    monkeypatch.setattr(trace, "_set_tracer_provider", fake_set)
    assert app._native_telemetry.enabled() is True
    assert load_calls == [("OTEL_PYTHON_TRACER_PROVIDER", "tracer_provider")]

    # Reset back to unconfigured state
    monkeypatch.undo()
    assert app._native_telemetry.enabled() is False

    # 2. Replacing os.environ object exits the fast path
    monkeypatch.setattr(os, "environ", {})
    assert app._native_telemetry.enabled() is False

    # 3. Monkeypatching meter / logger getters also exits the fast path
    monkeypatch.setattr(metrics, "get_meter_provider", lambda: object())
    assert app._native_telemetry.enabled() is True
    monkeypatch.undo()
    monkeypatch.setattr(_logs, "get_logger_provider", lambda: object())
    assert app._native_telemetry.enabled() is True


def test_active_telemetry_count_resets_when_attach_detach_or_endpoint_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert telemetry_api._active_telemetry_count == 0
    exporter = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    saved_contexts: list[Any] = []
    try:
        app = FastAPI(telemetry={"tracer_provider": provider})

        @app.get("/ok")
        async def ok() -> dict[str, bool]:
            assert telemetry_api._active_telemetry_count == 1
            saved_contexts.append(otel_context.get_current())
            return {"ok": True}

        @app.get("/boom")
        async def boom() -> None:
            assert telemetry_api._active_telemetry_count == 1
            raise RuntimeError("boom")

        with TestClient(app, raise_server_exceptions=False) as client:
            assert client.get("/ok").status_code == 200
            assert telemetry_api._active_telemetry_count == 0
            assert get_telemetry_data(saved_contexts[0]) is None
            assert client.get("/boom").status_code == 500
        assert telemetry_api._active_telemetry_count == 0

        # Simulate the 2nd otel_context.attach (request_token, after
        # _enter_active_telemetry) raising before entering `with context:`
        orig_attach = otel_context.attach
        attach_calls = 0

        def fail_second_attach(ctx: Any) -> Any:
            nonlocal attach_calls
            attach_calls += 1
            if attach_calls == 2:
                assert telemetry_api._active_telemetry_count == 1
                raise RuntimeError("request attach failed")
            return orig_attach(ctx)

        monkeypatch.setattr(otel_context, "attach", fail_second_attach)
        with pytest.raises(RuntimeError, match="request attach failed"):
            with TestClient(app) as client:
                client.get("/ok")
        assert attach_calls == 2
        assert telemetry_api._active_telemetry_count == 0
        monkeypatch.undo()

        # Simulate otel_context.detach raising in finally: counter must still reset
        orig_detach = otel_context.detach
        detach_calls = 0

        def fail_first_detach(token: Any) -> None:
            nonlocal detach_calls
            detach_calls += 1
            orig_detach(token)
            if detach_calls == 1:
                raise RuntimeError("detach failed")

        monkeypatch.setattr(otel_context, "detach", fail_first_detach)
        with pytest.raises(RuntimeError, match="detach failed"):
            with TestClient(app) as client:
                client.get("/ok")
        assert detach_calls >= 1
        assert telemetry_api._active_telemetry_count == 0
    finally:
        provider.shutdown()


def test_is_unmodified_otel_getter_rejects_external_wrappers() -> None:
    def fake_wrapper() -> Any:
        return None

    fake_wrapper.__qualname__ = "get_tracer_provider"
    assert not telemetry_asgi._is_unmodified_otel_getter(
        fake_wrapper,
        expected_globals=trace.__dict__,
        expected_qualname="get_tracer_provider",
    )
    assert telemetry_asgi._is_unmodified_otel_getter(
        trace.get_tracer_provider,
        expected_globals=trace.__dict__,
        expected_qualname="get_tracer_provider",
    )


def test_partial_telemetry_config_and_excluded_nested_request() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    try:
        partial_nt = telemetry_asgi.NativeTelemetry({"tracing": False})
        assert partial_nt.enabled() is False

        inner = FastAPI(
            telemetry={"tracer_provider": provider, "exclude": lambda scope: True}
        )

        @inner.get("/inner")
        async def inner_ep() -> dict[str, bool]:
            return {"inner_has_data": get_telemetry_data() is not None}

        outer = FastAPI(telemetry={"tracer_provider": provider})

        @outer.get("/outer")
        async def outer_ep() -> dict[str, bool]:
            outer_has = get_telemetry_data() is not None
            with TestClient(inner) as inner_client:
                inner_resp = inner_client.get("/inner").json()
            return {"outer_has_data": outer_has, **inner_resp}

        with TestClient(outer) as client:
            assert client.get("/outer").json() == {
                "outer_has_data": True,
                "inner_has_data": False,
            }
    finally:
        provider.shutdown()
    assert telemetry_api._active_telemetry_count == 0
