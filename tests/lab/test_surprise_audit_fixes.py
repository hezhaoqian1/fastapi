"""Red-to-green regression tests for all 4 Surprise Quality Audit defects.

Defect #1: Streaming generator teardown (SSE async/sync, JSONL, StreamingResponse)
           must execute BEFORE ``scope="request"`` yield dependency cleanup on disconnect.
Defect #2: Sync endpoints' response serialization (``response_model`` & ``jsonable_encoder``)
           and disk-spooled ``UploadFile`` ``tell()`` must not block the async event loop.
Defect #3: Pydantic ``AliasChoices``/``validate_by_alias=False`` Form models and
           ``route.callbacks`` must generate valid OpenAPI 3.1 with zero dangling ``$ref``s
           and without overwriting same-name callbacks.
Defect #4: ``HTTPBasic`` strict base64 / RFC 7617 UTF-8 / RFC 9110 realm escaping & CRLF
           rejection, ``fastapi.HTTPException`` consistency across security schemes,
           WebSocket 1008 close on post-accept ``HTTPException(401)``, while preserving
           100% upstream ``OAuth2*Bearer`` empty-token & ``get_authorization_scheme_param``
           backwards compatibility.
"""

import asyncio
import gc
import tempfile
import threading
import time
from base64 import b64encode
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any, BinaryIO, cast

import anyio
import fastapi
import httpx
import pytest
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    Form,
    Request,
    Security,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.dependencies.utils import _read_file_bytes
from fastapi.responses import EventSourceResponse, StreamingResponse
from fastapi.security import (
    APIKeyCookie,
    APIKeyHeader,
    APIKeyQuery,
    HTTPBasic,
    HTTPBasicCredentials,
    HTTPBearer,
    OAuth2AuthorizationCodeBearer,
    OAuth2PasswordBearer,
    OpenIdConnect,
)
from fastapi.security.utils import get_authorization_scheme_param
from fastapi.testclient import TestClient
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_serializer
from starlette.testclient import WebSocketDenialResponse

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

# ---------------------------------------------------------------------------
# Defect #1 — Streaming Generator Teardown Before scope="request" Yield Cleanup
# ---------------------------------------------------------------------------


async def _asgi_consume_first_chunk_and_disconnect(
    app: FastAPI,
    path: str,
    *,
    wait_before_disconnect: anyio.Event | None = None,
) -> list[bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }
    got_first_chunk = anyio.Event()
    sent_request = False
    sent_disconnect = False
    chunks: list[bytes] = []

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_request, sent_disconnect
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        if not sent_disconnect:
            await got_first_chunk.wait()
            if wait_before_disconnect is not None:
                await wait_before_disconnect.wait()
            sent_disconnect = True
            return {"type": "http.disconnect"}
        await anyio.sleep(5)
        return {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        if message["type"] == "http.response.body":
            body: bytes = message.get("body", b"")
            if body:
                chunks.append(body)
                got_first_chunk.set()

    with anyio.fail_after(5):
        await app(scope, receive, send)
    return chunks


def test_sse_async_generator_closes_before_request_yield_dep_on_disconnect() -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/sse-async", response_class=EventSourceResponse)
    async def sse_async(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        try:
            for idx in range(500):
                yield {"seq": idx}
                await anyio.sleep(0.02)
        finally:
            await anyio.sleep(0)
            events.append("gen_closed")

    chunks = anyio.run(
        _asgi_consume_first_chunk_and_disconnect, app, "/sse-async", backend="asyncio"
    )
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


def test_sse_sync_generator_closes_before_request_yield_dep_on_disconnect() -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/sse-sync", response_class=EventSourceResponse)
    def sse_sync(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            for idx in range(500):
                yield {"seq": idx}
                time.sleep(0.02)
        finally:
            events.append("gen_closed")

    chunks = anyio.run(
        _asgi_consume_first_chunk_and_disconnect, app, "/sse-sync", backend="asyncio"
    )
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


def test_jsonl_async_generator_closes_before_request_yield_dep_on_disconnect() -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/jsonl-async")
    async def jsonl_async(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        try:
            for idx in range(500):
                yield {"seq": idx}
                await anyio.sleep(0.02)
        finally:
            await anyio.sleep(0)
            events.append("gen_closed")

    chunks = anyio.run(
        _asgi_consume_first_chunk_and_disconnect,
        app,
        "/jsonl-async",
        backend="asyncio",
    )
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


def test_jsonl_sync_generator_closes_before_request_yield_dep_on_disconnect() -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/jsonl-sync")
    def jsonl_sync(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> Iterator[dict[str, int]]:
        try:
            for idx in range(500):
                yield {"seq": idx}
                time.sleep(0.02)
        finally:
            events.append("gen_closed")

    chunks = anyio.run(
        _asgi_consume_first_chunk_and_disconnect,
        app,
        "/jsonl-sync",
        backend="asyncio",
    )
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


def test_raw_streaming_response_async_gen_closes_before_request_yield_dep() -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/raw-stream", response_class=StreamingResponse)
    async def raw_stream(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> AsyncIterator[bytes]:
        try:
            for idx in range(500):
                yield f"chunk-{idx}\n".encode()
                await anyio.sleep(0.02)
        finally:
            await anyio.sleep(0)
            events.append("gen_closed")

    chunks = anyio.run(
        _asgi_consume_first_chunk_and_disconnect, app, "/raw-stream", backend="asyncio"
    )
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


@pytest.mark.parametrize("mode", ["jsonl", "raw"])
def test_async_streaming_mid_await_disconnect_closes_gen_before_dep(mode: str) -> None:
    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    async def _run() -> list[bytes]:
        in_await = anyio.Event()

        if mode == "jsonl":

            @app.get("/mid-await")
            async def jsonl_mid_await(
                _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
            ) -> AsyncIterator[dict[str, int]]:
                try:
                    yield {"seq": 0}
                    in_await.set()
                    await anyio.sleep(5.0)
                finally:
                    await anyio.sleep(0)
                    events.append("gen_closed")
        else:

            @app.get("/mid-await", response_class=StreamingResponse)
            async def raw_mid_await(
                _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
            ) -> AsyncIterator[bytes]:
                try:
                    yield b"chunk-0\n"
                    in_await.set()
                    await anyio.sleep(5.0)
                finally:
                    await anyio.sleep(0)
                    events.append("gen_closed")

        return await _asgi_consume_first_chunk_and_disconnect(
            app, "/mid-await", wait_before_disconnect=in_await
        )

    chunks = anyio.run(_run, backend="asyncio")
    assert len(chunks) >= 1
    assert events == ["gen_closed", "dep_closed"]


def test_sse_async_generator_mid_stream_exception_no_duplicate_or_unretrieved_task() -> (
    None
):
    class MidStreamError(RuntimeError):
        pass

    app = FastAPI()
    events: list[str] = []

    async def request_scope_dep() -> AsyncIterator[str]:
        try:
            yield "conn"
        finally:
            events.append("dep_closed")

    @app.get("/sse-mid-error", response_class=EventSourceResponse)
    async def sse_mid_error(
        _conn: Annotated[str, Depends(request_scope_dep, scope="request")],
    ) -> AsyncIterator[dict[str, int]]:
        try:
            yield {"seq": 0}
            await anyio.sleep(0)
            raise MidStreamError("sse-boom")
        finally:
            events.append("gen_closed")

    loop_errors: list[dict[str, Any]] = []
    sent_chunks: list[bytes] = []

    async def _run() -> BaseException | None:
        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()

        def _capture_loop_exc(
            _loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            loop_errors.append(context)

        loop.set_exception_handler(_capture_loop_exc)
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/sse-mid-error",
            "raw_path": b"/sse-mid-error",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "state": {},
        }
        sent_request = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal sent_request
            if not sent_request:
                sent_request = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await anyio.sleep(5)
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body":
                body: bytes = message.get("body", b"")
                if body:
                    sent_chunks.append(body)

        raised: BaseException | None = None
        try:
            with anyio.fail_after(5):
                await app(scope, receive, send)
        except BaseException as exc:
            raised = exc
        finally:
            # Force GC while custom loop exception handler is active to catch any
            # unretrieved asyncio.Task exception warnings deterministically
            await anyio.sleep(0)
            gc.collect()
            await anyio.sleep(0)
            loop.set_exception_handler(prev_handler)
        return raised

    raised_exc = anyio.run(_run, backend="asyncio")
    assert len(sent_chunks) >= 1
    assert raised_exc is not None

    # Unwrap ExceptionGroup if present; verify exactly one MidStreamError with no duplicate chain
    leaves: list[BaseException] = []

    def _collect_leaves(exc: BaseException) -> None:
        if isinstance(exc, BaseExceptionGroup):
            for sub in exc.exceptions:
                _collect_leaves(sub)
        else:
            leaves.append(exc)

    _collect_leaves(raised_exc)
    assert len(leaves) == 1
    assert isinstance(leaves[0], MidStreamError)
    assert str(leaves[0]) == "sse-boom"
    assert leaves[0].__cause__ is None
    assert not isinstance(leaves[0].__context__, MidStreamError)
    assert loop_errors == []
    assert events == ["gen_closed", "dep_closed"]


# ---------------------------------------------------------------------------
# Defect #2 — Sync Functions Must Not Block Async Event Loop
# ---------------------------------------------------------------------------


def test_sync_endpoint_response_model_serializer_runs_off_event_loop() -> None:
    app = FastAPI()
    serializer_threads: list[int | None] = []
    serializer_started = threading.Event()
    ping_completed = threading.Event()
    unblocked: list[bool] = []

    class BlockingResponseModel(BaseModel):
        value: str

        @field_serializer("value")
        def serialize_value(self, v: str) -> str:
            serializer_threads.append(threading.current_thread().ident)
            serializer_started.set()
            unblocked.append(ping_completed.wait(timeout=1.5))
            return v.upper()

    @app.get("/sync-model", response_model=BlockingResponseModel)
    def sync_model_endpoint() -> BlockingResponseModel:
        return BlockingResponseModel(value="hello")

    @app.get("/async-ping")
    async def async_ping() -> dict[str, bool]:
        return {"pong": True}

    loop_thread: int | None = None
    sync_result: dict[str, Any] = {}
    ping_result: dict[str, Any] = {}

    async def _run() -> None:
        nonlocal loop_thread, sync_result, ping_result
        loop_thread = threading.current_thread().ident
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def call_sync() -> None:
                nonlocal sync_result
                resp = await client.get("/sync-model")
                assert resp.status_code == 200
                sync_result = resp.json()

            async def call_ping() -> None:
                nonlocal ping_result
                try:
                    with anyio.fail_after(3.0):
                        while not serializer_started.is_set():
                            await anyio.sleep(0.002)
                    resp = await client.get("/async-ping")
                    assert resp.status_code == 200
                    ping_result = resp.json()
                finally:
                    ping_completed.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(call_sync)
                tg.start_soon(call_ping)

    anyio.run(_run, backend="asyncio")

    assert sync_result == {"value": "HELLO"}
    assert ping_result == {"pong": True}
    assert len(serializer_threads) == 1
    assert serializer_threads[0] != loop_thread
    assert unblocked == [True]


def test_sync_endpoint_no_response_model_encoder_runs_off_event_loop() -> None:
    app = FastAPI()
    serializer_threads: list[int | None] = []
    serializer_started = threading.Event()
    ping_completed = threading.Event()
    unblocked: list[bool] = []

    class BlockingPlainModel(BaseModel):
        value: str

        @field_serializer("value")
        def serialize_value(self, v: str) -> str:
            serializer_threads.append(threading.current_thread().ident)
            serializer_started.set()
            unblocked.append(ping_completed.wait(timeout=1.5))
            return v.upper()

    @app.get("/sync-no-model", response_model=None)
    def sync_no_model_endpoint() -> Any:
        return BlockingPlainModel(value="raw")

    @app.get("/async-ping")
    async def async_ping() -> dict[str, bool]:
        return {"pong": True}

    loop_thread: int | None = None
    sync_result: dict[str, Any] = {}
    ping_result: dict[str, Any] = {}

    async def _run() -> None:
        nonlocal loop_thread, sync_result, ping_result
        loop_thread = threading.current_thread().ident
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:

            async def call_sync() -> None:
                nonlocal sync_result
                resp = await client.get("/sync-no-model")
                assert resp.status_code == 200
                sync_result = resp.json()

            async def call_ping() -> None:
                nonlocal ping_result
                try:
                    with anyio.fail_after(3.0):
                        while not serializer_started.is_set():
                            await anyio.sleep(0.002)
                    resp = await client.get("/async-ping")
                    assert resp.status_code == 200
                    ping_result = resp.json()
                finally:
                    ping_completed.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(call_sync)
                tg.start_soon(call_ping)

    anyio.run(_run, backend="asyncio")

    assert sync_result == {"value": "RAW"}
    assert ping_result == {"pong": True}
    assert len(serializer_threads) == 1
    assert serializer_threads[0] != loop_thread
    assert unblocked == [True]


class _TrackingSpooledFile(tempfile.SpooledTemporaryFile[bytes]):
    def __init__(self, max_size: int) -> None:
        super().__init__(max_size=max_size)
        self.tell_threads: list[int | None] = []

    def tell(self) -> int:
        self.tell_threads.append(threading.current_thread().ident)
        return super().tell()


def test_disk_spooled_uploadfile_read_file_bytes_tell_runs_off_event_loop() -> None:
    spooled = _TrackingSpooledFile(max_size=1)
    try:
        spooled.write(b"prefix-disk-payload")
        spooled.seek(7)
        upload = UploadFile(file=cast(BinaryIO, spooled), filename="rolled.bin")
        assert upload._in_memory is False

        spooled.tell_threads.clear()
        loop_thread: int | None = None

        async def _run() -> bytes:
            nonlocal loop_thread
            loop_thread = threading.current_thread().ident
            return await _read_file_bytes(upload)

        data = anyio.run(_run, backend="asyncio")
        assert data == b"disk-payload"
        assert len(spooled.tell_threads) >= 1
        assert all(tid != loop_thread for tid in spooled.tell_threads)
        assert spooled.tell() == 7
    finally:
        spooled.close()


# ---------------------------------------------------------------------------
# Defect #3 — Pydantic Alias / Union OpenAPI 3.1 Validity & Callback $refs
# ---------------------------------------------------------------------------


class AliasChoicesForm(BaseModel):
    user: str = Field(validation_alias=AliasChoices("u", "user"))
    note: str | None = None


class CardValidateByNameForm(BaseModel):
    model_config = ConfigDict(validate_by_alias=False)

    card_no: str = Field(alias="cardNumber")


class CardAliasChoicesForm(BaseModel):
    card_no: str = Field(validation_alias=AliasChoices("card_no", "cardNumber"))


class BankSimpleForm(BaseModel):
    iban: str


class CallbackPayload(BaseModel):
    event_id: int
    status: str


def _contains_subdict(node: Any, target: dict[str, Any]) -> bool:
    if isinstance(node, dict):
        if node == target:
            return True
        return any(_contains_subdict(v, target) for v in node.values())
    if isinstance(node, list):
        return any(_contains_subdict(item, target) for item in node)
    return False


def test_nullable_form_model_with_alias_choices_openapi_and_runtime() -> None:
    app = FastAPI()

    @app.post("/alias-form")
    async def submit_alias_form(
        data: Annotated[AliasChoicesForm | None, Form()] = None,
    ) -> dict[str, Any]:
        if data is None:
            return {"data": None}
        return {"user": data.user, "note": data.note}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    comp_schemas = schema["components"]["schemas"]
    body_schema = comp_schemas["Body_submit_alias_form_alias_form_post"]
    # Body_* carries rewritten AliasChoices allOf/anyOf requirement for both "u" and "user"
    assert _contains_subdict(
        body_schema,
        {"anyOf": [{"required": ["u"]}, {"required": ["user"]}]},
    )
    # Shared AliasChoicesForm component remains unmutated
    assert comp_schemas["AliasChoicesForm"]["required"] == ["u"]

    with TestClient(app) as client:
        r_none = client.post("/alias-form")
        assert r_none.status_code == 200
        assert r_none.json() == {"data": None}

        r_short = client.post("/alias-form", data={"u": "alice"})
        assert r_short.status_code == 200
        assert r_short.json() == {"user": "alice", "note": None}

        r_full = client.post("/alias-form", data={"user": "bob", "note": "hi"})
        assert r_full.status_code == 200
        assert r_full.json() == {"user": "bob", "note": "hi"}


def test_form_union_validate_by_alias_false_and_alias_choices_openapi() -> None:
    app = FastAPI()

    @app.post("/pay-form")
    async def pay_form(
        payment: Annotated[CardValidateByNameForm | BankSimpleForm, Form()],
        memo: Annotated[str, Form()] = "",
    ) -> dict[str, Any]:
        if isinstance(payment, CardValidateByNameForm):
            return {"kind": "card", "card_no": payment.card_no, "memo": memo}
        return {"kind": "bank", "iban": payment.iban, "memo": memo}

    @app.post("/pay-alias-union")
    async def pay_alias_union(
        payment: Annotated[CardAliasChoicesForm | BankSimpleForm, Form()],
        memo: Annotated[str, Form()] = "",
    ) -> dict[str, Any]:
        if isinstance(payment, CardAliasChoicesForm):
            return {"kind": "card", "card_no": payment.card_no, "memo": memo}
        return {"kind": "bank", "iban": payment.iban, "memo": memo}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    comp_schemas = schema["components"]["schemas"]

    # OpenAPI for validate_by_alias=False must document "card_no", not "cardNumber"
    card_by_name_schema = comp_schemas["CardValidateByNameForm"]
    assert "card_no" in card_by_name_schema["properties"]
    assert "cardNumber" not in card_by_name_schema["properties"]

    # Body_* for Form union carries rewritten AliasChoices allOf/anyOf (card_no | cardNumber)
    union_body_schema = comp_schemas["Body_pay_alias_union_pay_alias_union_post"]
    assert _contains_subdict(
        union_body_schema,
        {"anyOf": [{"required": ["card_no"]}, {"required": ["cardNumber"]}]},
    )
    # Shared CardAliasChoicesForm component stays unmutated as Model.model_json_schema()
    assert comp_schemas["CardAliasChoicesForm"]["required"] == ["card_no"]

    with TestClient(app) as client:
        r_card = client.post("/pay-form", data={"card_no": "4111", "memo": "ok"})
        assert r_card.status_code == 200
        assert r_card.json() == {"kind": "card", "card_no": "4111", "memo": "ok"}

        r_bank = client.post("/pay-form", data={"iban": "DE89", "memo": "wire"})
        assert r_bank.status_code == 200
        assert r_bank.json() == {"kind": "bank", "iban": "DE89", "memo": "wire"}

        r_alias_1 = client.post(
            "/pay-alias-union", data={"card_no": "5500", "memo": "a"}
        )
        assert r_alias_1.status_code == 200
        assert r_alias_1.json() == {"kind": "card", "card_no": "5500", "memo": "a"}

        r_alias_2 = client.post(
            "/pay-alias-union", data={"cardNumber": "5501", "memo": "b"}
        )
        assert r_alias_2.status_code == 200
        assert r_alias_2.json() == {"kind": "card", "card_no": "5501", "memo": "b"}


def test_route_callbacks_preserve_definitions_security_and_same_name_routes() -> None:
    app = FastAPI()
    cb_router = APIRouter()
    cb_api_key = APIKeyHeader(name="X-Callback-Key")

    @cb_router.post("{$request.body#/url}/notify", name="on_event")
    async def cb_notify(
        payload: CallbackPayload,
        _key: Annotated[str, Security(cb_api_key)],
    ) -> dict[str, bool]:
        return {"ack": True}

    @cb_router.get("{$request.body#/url}/status", name="on_event")
    async def cb_status(event_id: int) -> dict[str, int]:
        return {"event_id": event_id}

    # Main route deliberately has NO params, NO body, and NO security
    @app.post("/trigger", callbacks=cb_router.routes)
    async def trigger() -> dict[str, str]:
        return {"status": "triggered"}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    comp_schemas = schema["components"]["schemas"]
    assert "HTTPValidationError" in comp_schemas
    assert "ValidationError" in comp_schemas
    assert "CallbackPayload" in comp_schemas

    sec_schemes = schema["components"]["securitySchemes"]
    assert "APIKeyHeader" in sec_schemes

    on_event = schema["paths"]["/trigger"]["post"]["callbacks"]["on_event"]
    assert "{$request.body#/url}/notify" in on_event
    assert "post" in on_event["{$request.body#/url}/notify"]
    assert "{$request.body#/url}/status" in on_event
    assert "get" in on_event["{$request.body#/url}/status"]


# ---------------------------------------------------------------------------
# Defect #4 — OAuth2 / Header Malformed Input & WebSocket Auth Hardening
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("auto_error", [True, False])
def test_oauth2_bearer_and_scheme_param_preserve_upstream_compat(
    auto_error: bool,
) -> None:
    # Upstream get_authorization_scheme_param semantics preserved verbatim
    assert get_authorization_scheme_param("  Bearer validtok") == (
        "",
        "Bearer validtok",
    )
    assert get_authorization_scheme_param("Bearer\tvalidtok") == (
        "Bearer\tvalidtok",
        "",
    )
    assert get_authorization_scheme_param("Bearer   validtok  ") == (
        "Bearer",
        "validtok",
    )

    app = FastAPI()
    pw_scheme = OAuth2PasswordBearer(tokenUrl="/token", auto_error=auto_error)
    code_scheme = OAuth2AuthorizationCodeBearer(
        authorizationUrl="/authorize",
        tokenUrl="/token",
        auto_error=auto_error,
    )
    bearer_scheme = HTTPBearer(auto_error=auto_error)

    @app.get("/pw")
    async def ep_pw(tok: Annotated[str | None, Depends(pw_scheme)]) -> dict[str, Any]:
        return {"tok": tok}

    @app.get("/code")
    async def ep_code(
        tok: Annotated[str | None, Depends(code_scheme)],
    ) -> dict[str, Any]:
        return {"tok": tok}

    @app.get("/bearer")
    async def ep_bearer(
        creds: Annotated[Any, Depends(bearer_scheme)],
    ) -> dict[str, Any]:
        return {"tok": creds.credentials if creds is not None else None}

    with TestClient(app) as client:
        for path in ("/pw", "/code"):
            # Upstream OAuth2*Bearer preserves empty Bearer token -> "" for bwd-compat
            for empty_hdr in ("Bearer", "Bearer   "):
                resp = client.get(path, headers={"Authorization": empty_hdr})
                assert resp.status_code == 200
                assert resp.json() == {"tok": ""}

            # Wrong scheme and missing header still return 401 / None
            for wrong_hdr in (None, "Basic dXNlcjpwdw=="):
                hdrs = {} if wrong_hdr is None else {"Authorization": wrong_hdr}
                resp = client.get(path, headers=hdrs)
                if auto_error:
                    assert resp.status_code == 401
                    assert resp.headers["www-authenticate"] == "Bearer"
                else:
                    assert resp.status_code == 200
                    assert resp.json() == {"tok": None}

        # HTTPBearer continues to require non-empty credentials
        for empty_hdr in ("Bearer", "Bearer   "):
            resp = client.get("/bearer", headers={"Authorization": empty_hdr})
            if auto_error:
                assert resp.status_code == 401
                assert resp.headers["www-authenticate"] == "Bearer"
            else:
                assert resp.status_code == 200
                assert resp.json() == {"tok": None}


def test_http_basic_strict_base64_utf8_and_realm_escaping_and_crlf() -> None:
    # CRLF in realm must be rejected at construction time
    for bad_realm in ("bad\r\nX-Injected: 1", "bad\nline", "bad\rcr"):
        with pytest.raises(ValueError):
            HTTPBasic(realm=bad_realm)

    app = FastAPI()
    quoted_realm = 'my "quoted" \\ realm'
    basic_strict = HTTPBasic(realm=quoted_realm, auto_error=True)
    basic_opt = HTTPBasic(auto_error=False)

    @app.get("/basic-strict")
    async def ep_strict(
        creds: Annotated[HTTPBasicCredentials, Depends(basic_strict)],
    ) -> dict[str, str]:
        return {"username": creds.username, "password": creds.password}

    @app.get("/basic-opt")
    async def ep_opt(
        creds: Annotated[HTTPBasicCredentials | None, Depends(basic_opt)],
    ) -> dict[str, Any]:
        if creds is None:
            return {"creds": None}
        return {"username": creds.username, "password": creds.password}

    with TestClient(app) as client:
        # RFC 9110 quoted-string escaping for quotes and backslashes in realm
        unauth = client.get("/basic-strict")
        assert unauth.status_code == 401
        assert (
            unauth.headers["www-authenticate"]
            == 'Basic realm="my \\"quoted\\" \\\\ realm"'
        )

        # Non-base64 garbage surrounding valid base64 MUST be rejected with 401
        garbage = client.get(
            "/basic-strict",
            headers={"Authorization": "Basic $$$dXNlcjpwYXNz$$$"},
        )
        assert garbage.status_code == 401

        # RFC 7617 UTF-8 Basic auth credentials MUST succeed
        utf8_tok = b64encode("älice:päss".encode()).decode("ascii")
        utf8_resp = client.get(
            "/basic-strict",
            headers={"Authorization": f"Basic {utf8_tok}"},
        )
        assert utf8_resp.status_code == 200
        assert utf8_resp.json() == {"username": "älice", "password": "päss"}

        # auto_error=False still returns 401 on invalid base64 or missing colon
        assert (
            client.get(
                "/basic-opt", headers={"Authorization": "Basic notabase64token"}
            ).status_code
            == 401
        )
        no_colon = b64encode(b"johnsecret").decode("ascii")
        assert (
            client.get(
                "/basic-opt", headers={"Authorization": f"Basic {no_colon}"}
            ).status_code
            == 401
        )


def test_apikey_and_openid_connect_raise_fastapi_http_exception() -> None:
    app = FastAPI()
    schemes: dict[str, Any] = {
        "query": APIKeyQuery(name="k"),
        "header": APIKeyHeader(name="X-K"),
        "cookie": APIKeyCookie(name="c"),
        "oidc": OpenIdConnect(
            openIdConnectUrl="https://idp.example/.well-known/openid-configuration"
        ),
    }

    for name, scheme in schemes.items():

        def _make_dep(sec: Any) -> Any:
            async def _wrapped(request: Request) -> dict[str, Any]:
                try:
                    await sec(request)
                except fastapi.HTTPException as exc:
                    return {
                        "caught_fastapi_http_exc": True,
                        "status": exc.status_code,
                    }
                return {"caught_fastapi_http_exc": False}

            return _wrapped

        dep_fn = _make_dep(scheme)
        app.add_api_route(
            f"/check-{name}",
            dep_fn,
            methods=["GET"],
        )

    with TestClient(app) as client:
        for name in schemes:
            resp = client.get(f"/check-{name}")
            assert resp.status_code == 200, (
                f"{name} did not raise fastapi.HTTPException"
            )
            assert resp.json() == {"caught_fastapi_http_exc": True, "status": 401}


def test_websocket_security_http_401_pre_and_post_accept_handling() -> None:
    app = FastAPI()
    oauth2 = OAuth2PasswordBearer(tokenUrl="/token")
    api_key = APIKeyHeader(name="X-API-Key")

    @app.websocket("/ws-oauth")
    async def ws_oauth(
        websocket: WebSocket,
        token: Annotated[str, Depends(oauth2)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"token": token})
        await websocket.close()

    @app.websocket("/ws-apikey")
    async def ws_apikey(
        websocket: WebSocket,
        key: Annotated[str, Depends(api_key)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"key": key})
        await websocket.close()

    @app.websocket("/ws-post-accept-401")
    async def ws_post_accept_401(websocket: WebSocket) -> None:
        await websocket.accept()
        # Raising HTTPException(401) AFTER accept must close cleanly with 1008, not crash ASGI
        raise fastapi.HTTPException(status_code=401, detail="session-expired")

    with TestClient(app) as client:
        # Pre-accept unauthenticated WS: clean 401 denial response (Starlette 1.7+) or 1008 close
        for path in ("/ws-oauth", "/ws-apikey"):
            with pytest.raises(WebSocketDisconnect) as exc_info:
                with client.websocket_connect(path):
                    pass
            exc = exc_info.value
            if isinstance(exc, WebSocketDenialResponse):
                assert exc.status_code == 401
            else:
                assert exc.code == status.WS_1008_POLICY_VIOLATION

        # Post-accept HTTPException(401) must cleanly close with WS 1008 Policy Violation
        with pytest.raises(WebSocketDisconnect) as exc_post:
            with client.websocket_connect("/ws-post-accept-401") as ws:
                ws.receive_text()
        assert not isinstance(exc_post.value, WebSocketDenialResponse)
        assert exc_post.value.code == status.WS_1008_POLICY_VIOLATION

        # Authenticated WS connections succeed normally
        with client.websocket_connect(
            "/ws-oauth", headers={"Authorization": "Bearer ws-tok"}
        ) as ws:
            assert ws.receive_json() == {"token": "ws-tok"}

        with client.websocket_connect(
            "/ws-apikey", headers={"X-API-Key": "ws-secret"}
        ) as ws:
            assert ws.receive_json() == {"key": "ws-secret"}


def test_raw_asgi_websocket_post_accept_401_with_http_response_extension() -> None:
    app = FastAPI()

    @app.websocket("/ws-post-accept-ext")
    async def ws_post_accept_ext(websocket: WebSocket) -> None:
        await websocket.accept()
        raise fastapi.HTTPException(status_code=401, detail="session expired")

    sent_messages: list[dict[str, Any]] = []

    async def _run() -> None:
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": "/ws-post-accept-ext",
            "raw_path": b"/ws-post-accept-ext",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "subprotocols": [],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
            "extensions": {"websocket.http.response": {}},
            "state": {},
        }
        connected = False

        async def receive() -> MutableMapping[str, Any]:
            nonlocal connected
            if not connected:
                connected = True
                return {"type": "websocket.connect"}
            return {"type": "websocket.disconnect", "code": 1000}

        async def send(message: MutableMapping[str, Any]) -> None:
            sent_messages.append(dict(message))

        await app(scope, receive, send)

    anyio.run(_run, backend="asyncio")

    assert any(m["type"] == "websocket.accept" for m in sent_messages)
    close_msgs = [m for m in sent_messages if m["type"] == "websocket.close"]
    assert len(close_msgs) == 1
    assert close_msgs[0]["code"] == status.WS_1008_POLICY_VIOLATION
    assert not any(m["type"] == "websocket.http.response.start" for m in sent_messages)
