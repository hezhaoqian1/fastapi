import asyncio
from collections.abc import AsyncIterator
from typing import Any

import anyio
from fastapi import FastAPI, File, Form, UploadFile
from fastapi._compat.v2 import _json_schemas_equal
from fastapi.routing import APIRoute, _prepare_sse_fallback_stream_content
from fastapi.sse import EventSourceResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel


def test_pr67_f01_form_content_type_matches_starlette_parse_options_header() -> None:
    from starlette.requests import Request as StarletteRequest

    app = FastAPI()

    @app.post("/submit")
    async def submit(
        name: str = Form("missing"), count: int = Form(0)
    ) -> dict[str, Any]:
        return {"name": name, "count": count}

    @app.post("/starlette-direct")
    async def starlette_direct(request: StarletteRequest) -> dict[str, Any]:
        form = await request.form()
        return {
            "name": form.get("name", "missing"),
            "count": int(str(form.get("count", "0"))),
        }

    @app.post("/upload")
    async def upload(
        file: UploadFile = File(...),
        note: str = Form("missing"),
    ) -> dict[str, Any]:
        raw = await file.read()
        return {"filename": file.filename, "data": raw.decode(), "note": note}

    client = TestClient(app)

    # Without ";", python_multipart.parse_options_header lowercases media type
    for ct in (
        "Application/X-WWW-Form-Urlencoded",
        "application/x-www-form-urlencoded",
        "application/x-www-form-urlencoded; charset=utf-8",
        "Application/X-WWW-Form-Urlencoded; charset=utf-8",
        "Text/Plain; charset=utf-8",
    ):
        r_fast = client.post(
            "/submit",
            content=b"name=alice&count=7",
            headers={"Content-Type": ct},
        )
        r_star = client.post(
            "/starlette-direct",
            content=b"name=alice&count=7",
            headers={"Content-Type": ct},
        )
        assert r_fast.status_code == r_star.status_code == 200
        assert r_fast.json() == r_star.json(), (
            f"Parity mismatch for Content-Type={ct!r}"
        )

    # Verify lowercase multipart/form-data with boundary succeeds
    boundary = "TestBoundaryPR67"
    mp_body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="note"\r\n\r\n'
        "hello-mp\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="a.txt"\r\n'
        "Content-Type: text/plain\r\n\r\n"
        "file-bytes\r\n"
        f"--{boundary}--\r\n"
    ).encode()
    r_mp = client.post(
        "/upload",
        content=mp_body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert r_mp.status_code == 200
    assert r_mp.json() == {
        "filename": "a.txt",
        "data": "file-bytes",
        "note": "hello-mp",
    }


def test_pr67_f02_openapi_definitions_remapping_preserves_bool_int_float_distinct_schemas() -> (
    None
):
    # Direct strict JSON schema equality checks
    assert not _json_schemas_equal({"default": 1}, {"default": True})
    assert not _json_schemas_equal({"default": 0}, {"default": False})
    assert not _json_schemas_equal({"default": 1}, {"default": 1.0})
    assert not _json_schemas_equal({"enum": [1, 0]}, {"enum": [True, False]})
    assert _json_schemas_equal({"enum": [1, 2]}, {"enum": (1, 2)})
    assert _json_schemas_equal({"default": True}, {"default": True})
    assert _json_schemas_equal({"default": 1}, {"default": 1})

    app = FastAPI()

    def _reg_box_int() -> None:
        class Box(BaseModel):
            v: int | bool = 1

        @app.post("/box-int")
        async def box_int(b: Box) -> dict[str, Any]:
            return {"v": b.v}

    def _reg_box_bool() -> None:
        class Box(BaseModel):
            v: int | bool = True

        @app.post("/box-bool")
        async def box_bool(b: Box) -> dict[str, Any]:
            return {"v": b.v}

    def _reg_flag_int() -> None:
        class Flag(BaseModel):
            v: int | bool = 0

        @app.post("/flag-int")
        async def flag_int(f: Flag) -> dict[str, Any]:
            return {"v": f.v}

    def _reg_flag_bool() -> None:
        class Flag(BaseModel):
            v: int | bool = False

        @app.post("/flag-bool")
        async def flag_bool(f: Flag) -> dict[str, Any]:
            return {"v": f.v}

    def _reg_num_int() -> None:
        class Num(BaseModel):
            v: int | float = 1

        @app.post("/num-int")
        async def num_int(n: Num) -> dict[str, Any]:
            return {"v": n.v}

    def _reg_num_float() -> None:
        class Num(BaseModel):
            v: int | float = 1.0

        @app.post("/num-float")
        async def num_float(n: Num) -> dict[str, Any]:
            return {"v": n.v}

    _reg_box_int()
    _reg_box_bool()
    _reg_flag_int()
    _reg_flag_bool()
    _reg_num_int()
    _reg_num_float()

    spec = app.openapi()
    schemas = spec["components"]["schemas"]

    box_keys = [k for k in schemas if "Box" in k]
    assert len(box_keys) == 2
    box_defaults = [schemas[k]["properties"]["v"]["default"] for k in box_keys]
    assert any(type(d) is int and d == 1 for d in box_defaults)
    assert any(type(d) is bool and d is True for d in box_defaults)

    flag_keys = [k for k in schemas if "Flag" in k]
    assert len(flag_keys) == 2
    flag_defaults = [schemas[k]["properties"]["v"]["default"] for k in flag_keys]
    assert any(type(d) is int and d == 0 for d in flag_defaults)
    assert any(type(d) is bool and d is False for d in flag_defaults)

    num_keys = [k for k in schemas if "Num" in k]
    assert len(num_keys) == 2
    num_defaults = [schemas[k]["properties"]["v"]["default"] for k in num_keys]
    assert any(type(d) is int and d == 1 for d in num_defaults)
    assert any(type(d) is float and d == 1.0 for d in num_defaults)


def test_pr67_f05_sse_fallback_producer_cm_survives_raw_cancel_during_teardown() -> (
    None
):
    from contextlib import AsyncExitStack

    async def _exercise_prepare_fallback() -> None:
        in_finally = asyncio.Event()
        release_finally = asyncio.Event()
        finally_completed = False
        runtime_errors: list[BaseException] = []

        async def sse_gen() -> AsyncIterator[str]:
            nonlocal finally_completed
            try:
                yield "item-1"
                await asyncio.sleep(10)
            finally:
                in_finally.set()
                await release_finally.wait()
                finally_completed = True

        async def _consumer() -> None:
            try:
                async with AsyncExitStack() as stack:
                    channel = await _prepare_sse_fallback_stream_content(
                        sse_gen=sse_gen(),
                        is_async_gen=True,
                        serialize_sse_item=lambda x: f"data: {x}\n\n".encode(),
                        async_exit_stack=stack,
                    )
                    first = await anext(channel)
                    assert first == b"data: item-1\n\n"
                    # Exit stack triggers producer teardown -> enters sse_gen finally
            except RuntimeError as exc:
                runtime_errors.append(exc)
                raise

        consumer_task = asyncio.create_task(_consumer())
        await in_finally.wait()
        # Simulate event-loop / server shutdown raw Task.cancel() hitting the producer
        # task directly while runner_task is suspended inside sse_gen's finally block.
        producer_tasks = [
            t
            for t in asyncio.all_tasks()
            if t is not asyncio.current_task()
            and t is not consumer_task
            and "_run_async_sse" not in repr(t)
        ]
        assert producer_tasks
        for pt in producer_tasks:
            pt.cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        release_finally.set()
        try:
            await consumer_task
        except (asyncio.CancelledError, BaseExceptionGroup):
            pass
        assert not runtime_errors, f"Unexpected RuntimeError: {runtime_errors}"
        assert finally_completed
        orphaned = [t for t in asyncio.all_tasks() if "_run_async_sse" in repr(t)]
        assert not orphaned, f"Orphaned SSE runner tasks: {orphaned}"

    asyncio.run(_exercise_prepare_fallback())

    # Also exercise get_request_handler's copy via a custom APIRoute subclass
    async def _exercise_custom_api_route() -> None:
        in_finally = asyncio.Event()
        release_finally = asyncio.Event()
        finally_completed = False
        runtime_errors: list[BaseException] = []

        class CustomAPIRoute(APIRoute):
            pass

        app = FastAPI()
        app.router.route_class = CustomAPIRoute

        @app.get("/sse", response_class=EventSourceResponse)
        async def sse_endpoint() -> AsyncIterator[str]:
            nonlocal finally_completed
            try:
                yield "first"
                await asyncio.sleep(10)
            finally:
                in_finally.set()
                await release_finally.wait()
                finally_completed = True

        disconnect_ev = asyncio.Event()

        async def receive() -> dict[str, Any]:
            await disconnect_ev.wait()
            return {"type": "http.disconnect"}

        async def send(msg: Any) -> None:
            if msg["type"] == "http.response.body" and b"first" in msg.get("body", b""):
                disconnect_ev.set()

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/sse",
            "raw_path": b"/sse",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }

        async def _drive() -> None:
            try:
                with anyio.CancelScope():
                    await app(scope, receive, send)
            except RuntimeError as exc:
                runtime_errors.append(exc)
                raise

        req_task = asyncio.create_task(_drive())
        await in_finally.wait()
        producer_tasks = [
            t
            for t in asyncio.all_tasks()
            if t is not asyncio.current_task()
            and t is not req_task
            and t.get_name().endswith("._producer")
        ]
        assert producer_tasks, (
            f"Expected get_request_handler _producer task, got {asyncio.all_tasks()}"
        )
        for pt in producer_tasks:
            pt.cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        release_finally.set()
        try:
            await req_task
        except (asyncio.CancelledError, BaseExceptionGroup):
            pass
        assert not runtime_errors, f"Unexpected RuntimeError: {runtime_errors}"
        assert finally_completed
        orphaned = [t for t in asyncio.all_tasks() if "_run_async_sse" in repr(t)]
        assert not orphaned, f"Orphaned SSE runner tasks: {orphaned}"

    asyncio.run(_exercise_custom_api_route())
