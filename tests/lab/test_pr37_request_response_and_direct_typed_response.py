import asyncio
import cProfile
import json
import pstats
from collections.abc import AsyncIterator, MutableMapping
from typing import Any

import fastapi.exception_handlers as eh_mod
import fastapi.routing as routing_mod
import pytest
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Request, Response
from fastapi._compat import ModelField
from fastapi.exceptions import FastAPIError, RequestValidationError
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel, TypeAdapter
from starlette.applications import Starlette
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse


class _ItemOut(BaseModel):
    id: int
    name: str
    active: bool


async def _asgi_get(
    app: FastAPI, path: str
) -> tuple[int, bytes, list[tuple[bytes, bytes]]]:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": [(b"host", b"example.com")],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    msgs: list[MutableMapping[str, Any]] = []

    async def send(msg: MutableMapping[str, Any]) -> None:
        msgs.append(msg)

    await app(scope, receive, send)
    return int(msgs[0]["status"]), bytes(msgs[1]["body"]), list(msgs[0]["headers"])


def test_request_response_and_typed_response_eliminate_wrapper_frames() -> None:
    app = FastAPI()
    sample = _ItemOut(id=7, name="widget", active=True)

    @app.get("/item", response_model=_ItemOut)
    async def get_item() -> _ItemOut:
        return sample

    @app.get("/with-resp", response_model=_ItemOut)
    async def get_item_with_resp(response: Response) -> _ItemOut:
        response.headers["x-custom"] = "yes"
        return sample

    # Warmup & parity
    st, body, hdrs = asyncio.run(_asgi_get(app, "/item"))
    assert st == 200
    assert json.loads(body) == {"id": 7, "name": "widget", "active": True}
    assert hdrs == [
        (b"content-length", str(len(body)).encode("latin-1")),
        (b"content-type", b"application/json"),
    ]

    st2, body2, hdrs2 = asyncio.run(_asgi_get(app, "/with-resp"))
    assert st2 == 200
    assert json.loads(body2) == {"id": 7, "name": "widget", "active": True}
    assert (b"x-custom", b"yes") in hdrs2

    async def _run_50() -> None:
        for _ in range(50):
            s, b, _ = await _asgi_get(app, "/item")
            assert s == 200
            assert b == body

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run_50())
    finally:
        pr.disable()

    ps: Any = pstats.Stats(pr)
    counts = {
        "wrap_app": 0,
        "wrapped_app": 0,
        "init_headers": 0,
        "starlette_call": 0,
        "mf_validate": 0,
        "mf_serialize_json": 0,
    }
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if (
            "_exception_handler.py" in filename
            and funcname == "wrap_app_handling_exceptions"
        ):
            counts["wrap_app"] += nc
        if "_exception_handler.py" in filename and funcname == "wrapped_app":
            counts["wrapped_app"] += nc
        if "responses.py" in filename and funcname == "init_headers":
            counts["init_headers"] += nc
        if (
            "starlette" in filename
            and "applications.py" in filename
            and funcname == "__call__"
        ):
            counts["starlette_call"] += nc
        if "_compat" in filename and funcname == "validate":
            counts["mf_validate"] += nc
        if "_compat" in filename and funcname == "serialize_json":
            counts["mf_serialize_json"] += nc

    # PR #37 eliminated request_response's wrap_app_handling_exceptions, init_headers,
    # Starlette.__call__, and ModelField validate/serialize_json wrappers; PR #42
    # also eliminates ExceptionMiddleware's outer wrap_app_handling_exceptions on
    # default FastAPI apps, so all wrapper counts drop to 0.
    assert counts == {
        "wrap_app": 0,
        "wrapped_app": 0,
        "init_headers": 0,
        "starlette_call": 0,
        "mf_validate": 0,
        "mf_serialize_json": 0,
    }, f"Unexpected wrapper calls: {counts}"


def test_request_response_exception_streaming_background_and_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class _CustomAsyncErr(Exception):
        pass

    class _CustomSyncErr(Exception):
        pass

    @app.exception_handler(_CustomAsyncErr)
    async def handle_async_err(request: Request, exc: _CustomAsyncErr) -> JSONResponse:
        return JSONResponse(status_code=418, content={"async": str(exc)})

    @app.exception_handler(_CustomSyncErr)
    def handle_sync_err(request: Request, exc: _CustomSyncErr) -> JSONResponse:
        return JSONResponse(status_code=409, content={"sync": str(exc)})

    @app.get("/http-err")
    async def ep_http_err() -> dict[str, str]:
        raise HTTPException(status_code=403, detail="forbidden")

    @app.get("/async-err")
    async def ep_async_err() -> dict[str, str]:
        raise _CustomAsyncErr("teapot")

    @app.get("/sync-err")
    async def ep_sync_err() -> dict[str, str]:
        raise _CustomSyncErr("conflict")

    @app.get("/stream-err")
    async def ep_stream_err() -> StreamingResponse:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"chunk1"
            raise _CustomAsyncErr("mid-stream")

        return StreamingResponse(_gen())

    @app.get("/bg-err")
    async def ep_bg_err(background_tasks: BackgroundTasks) -> dict[str, str]:
        def _boom() -> None:
            raise _CustomAsyncErr("in-bg")

        background_tasks.add_task(_boom)
        return {"ok": "sent"}

    async def _swallow_dep() -> AsyncIterator[None]:
        try:
            yield
        except Exception:
            pass

    @app.get("/swallow")
    async def ep_swallow(_: None = Depends(_swallow_dep)) -> dict[str, str]:
        raise RuntimeError("swallowed")

    @app.get("/bad-resp", response_model=_ItemOut)
    async def ep_bad_resp() -> Any:
        return {"id": "not-an-int", "name": "x", "active": True}

    @app.get("/ok", response_model=_ItemOut)
    async def ep_ok() -> _ItemOut:
        return _ItemOut(id=1, name="ok", active=True)

    with TestClient(app, raise_server_exceptions=True) as client:
        r1 = client.get("/http-err")
        assert r1.status_code == 403 and r1.json() == {"detail": "forbidden"}

        r2 = client.get("/async-err")
        assert r2.status_code == 418 and r2.json() == {"async": "teapot"}

        r3 = client.get("/sync-err")
        assert r3.status_code == 409 and r3.json() == {"sync": "conflict"}

        # Mid-stream handled exception must raise RuntimeError("already started")
        with pytest.raises(RuntimeError, match="response already started"):
            client.get("/stream-err")

        # Background task handled exception after response sent must raise RuntimeError
        with pytest.raises(RuntimeError, match="response already started"):
            client.get("/bg-err")

        # Swallowed exception -> FastAPIError("Response not awaited")
        with pytest.raises(FastAPIError, match="Response not awaited"):
            client.get("/swallow")

        # ResponseValidationError still carries endpoint_ctx & loc=("response", ...)
        from fastapi.exceptions import ResponseValidationError

        with pytest.raises(ResponseValidationError) as exc_info:
            client.get("/bad-resp")
        assert exc_info.value.errors()[0]["loc"] == ("response", "id")

        # Monkeypatching wrap_app_handling_exceptions falls back cleanly
        wrap_hits: list[bool] = []
        orig_wrap = routing_mod.wrap_app_handling_exceptions

        def spy_wrap(inner: Any, conn: Any) -> Any:
            wrap_hits.append(True)
            return orig_wrap(inner, conn)

        monkeypatch.setattr(routing_mod, "wrap_app_handling_exceptions", spy_wrap)
        assert client.get("/ok").json() == {"id": 1, "name": "ok", "active": True}
        assert len(wrap_hits) == 1
        monkeypatch.undo()

        # Monkeypatching Response.__call__ falls back cleanly
        call_hits: list[bool] = []
        orig_resp_call = Response.__call__

        async def spy_resp_call(
            self: Response, scope: Any, receive: Any, send: Any
        ) -> None:
            call_hits.append(True)
            await orig_resp_call(self, scope, receive, send)

        monkeypatch.setattr(Response, "__call__", spy_resp_call)
        assert client.get("/ok").json() == {"id": 1, "name": "ok", "active": True}
        assert len(call_hits) == 1
        monkeypatch.undo()

        # Monkeypatching Starlette.__call__ falls back cleanly
        starlette_hits: list[bool] = []
        orig_starlette_call = Starlette.__call__

        async def spy_starlette_call(
            self: Starlette, scope: Any, receive: Any, send: Any
        ) -> None:
            starlette_hits.append(True)
            await orig_starlette_call(self, scope, receive, send)

        monkeypatch.setattr(Starlette, "__call__", spy_starlette_call)
        assert client.get("/ok").json() == {"id": 1, "name": "ok", "active": True}
        assert len(starlette_hits) == 1
        monkeypatch.undo()

        # Monkeypatching ModelField.validate / TypeAdapter.dump_json falls back cleanly
        val_hits: list[bool] = []
        orig_val = ModelField.validate

        def spy_val(self: ModelField, *args: Any, **kwargs: Any) -> Any:
            val_hits.append(True)
            return orig_val(self, *args, **kwargs)

        monkeypatch.setattr(ModelField, "validate", spy_val)
        assert client.get("/ok").json() == {"id": 1, "name": "ok", "active": True}
        assert len(val_hits) >= 1
        monkeypatch.undo()

        dump_hits: list[bool] = []
        orig_dump = TypeAdapter.dump_json

        def spy_dump(self: Any, *args: Any, **kwargs: Any) -> bytes:
            dump_hits.append(True)
            return orig_dump(self, *args, **kwargs)

        monkeypatch.setattr(TypeAdapter, "dump_json", spy_dump)
        assert client.get("/ok").json() == {"id": 1, "name": "ok", "active": True}
        assert len(dump_hits) >= 1
        monkeypatch.undo()


def test_audit8_p3_json_encoder_guard_and_client_disconnect_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Runtime monkeypatching json.JSONEncoder is observed by 422 handler
    enc_hits: list[bool] = []
    orig_enc = json.JSONEncoder

    class _SpyEnc(orig_enc):
        def encode(self, o: Any) -> str:
            enc_hits.append(True)
            return super().encode(o)

    monkeypatch.setattr(json, "JSONEncoder", _SpyEnc)
    dummy_req = Request({"type": "http", "headers": [], "method": "POST", "path": "/"})
    resp = asyncio.run(
        eh_mod.request_validation_exception_handler(
            dummy_req, RequestValidationError([{"type": "x"}])
        )
    )
    assert resp.status_code == 422
    assert len(enc_hits) == 1
    monkeypatch.undo()

    # 2. Patching fastapi.routing.ClientDisconnect alone must still raise
    # starlette.requests.ClientDisconnect on http.disconnect.
    app = FastAPI()
    causes: list[BaseException | None] = []

    @app.exception_handler(StarletteHTTPException)
    async def capture_http(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        causes.append(exc.__cause__)
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.post("/p")
    async def ep_p(item: _ItemOut) -> _ItemOut:
        return item

    class _FakeDisconnect(Exception):
        pass

    monkeypatch.setattr(routing_mod, "ClientDisconnect", _FakeDisconnect)

    async def _run_dc() -> None:
        async def receive() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        async def send(msg: MutableMapping[str, Any]) -> None:
            pass

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/p",
            "raw_path": b"/p",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }
        await app(scope, receive, send)

    asyncio.run(_run_dc())
    assert len(causes) == 1
    assert type(causes[0]) is ClientDisconnect
    monkeypatch.undo()
