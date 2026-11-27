"""Hardening tests for FastAPI security schemes and WebSocket lifecycle/validation cleanup."""

from base64 import b64encode
from collections.abc import AsyncIterator, Iterator, MutableMapping
from typing import Annotated, Any

import anyio
import pytest
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    Header,
    Query,
    Security,
    WebSocket,
    WebSocketDisconnect,
    WebSocketException,
    status,
)
from fastapi.exceptions import WebSocketRequestValidationError
from fastapi.security import (
    APIKeyCookie,
    APIKeyHeader,
    APIKeyQuery,
    HTTPAuthorizationCredentials,
    HTTPBasic,
    HTTPBasicCredentials,
    HTTPBearer,
    HTTPDigest,
    OAuth2,
    OAuth2AuthorizationCodeBearer,
    OAuth2PasswordBearer,
    OpenIdConnect,
)
from fastapi.security.utils import get_authorization_scheme_param
from fastapi.testclient import TestClient

from tests.lab.test_openapi_schema_fuzzer import assert_valid_openapi_31

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _raw_asgi_get(
    app: FastAPI,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": headers if headers is not None else [],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }
    sent_body = False

    async def receive() -> MutableMapping[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    status_code = 0
    resp_headers: dict[str, str] = {}
    chunks: list[bytes] = []

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status_code
        msg_type = message["type"]
        if msg_type == "http.response.start":
            status_code = int(message["status"])
            for k, v in message.get("headers", []):
                resp_headers[k.decode("latin-1").lower()] = v.decode("latin-1")
        elif msg_type == "http.response.body":
            chunk: bytes = message.get("body", b"")
            if chunk:
                chunks.append(chunk)

    await app(scope, receive, send)
    return status_code, resp_headers, b"".join(chunks)


def _basic_header(raw: bytes) -> str:
    return f"Basic {b64encode(raw).decode('ascii')}"


# ---------------------------------------------------------------------------
# 1. Security Scheme Header & Input Hardening Matrix
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("header_value", "expected"),
    [
        (None, ("", "")),
        ("", ("", "")),
        ("   ", ("", "")),
        ("Bearer", ("Bearer", "")),
        ("Bearer   ", ("Bearer", "")),
        ("Bearer tok123", ("Bearer", "tok123")),
        ("Bearer   tok123   ", ("Bearer", "tok123")),
        ("bEaReR mixedCase", ("bEaReR", "mixedCase")),
        (" Bearer leading", ("", "Bearer leading")),
        ("Bearer\ttok", ("Bearer\ttok", "")),
    ],
)
def test_get_authorization_scheme_param_matrix(
    header_value: str | None, expected: tuple[str, str]
) -> None:
    assert get_authorization_scheme_param(header_value) == expected


@pytest.mark.parametrize(
    ("auth_header", "auto_error", "expected_status", "expected_body"),
    [
        # Valid credentials including multiple colons, empty user, empty password, case-insensitive scheme
        (
            _basic_header(b"alice:secret"),
            True,
            200,
            {"username": "alice", "password": "secret"},
        ),
        (
            f"bAsIc {b64encode(b'alice:p:a:s:s').decode('ascii')}",
            True,
            200,
            {"username": "alice", "password": "p:a:s:s"},
        ),
        (
            _basic_header(b":onlypass"),
            True,
            200,
            {"username": "", "password": "onlypass"},
        ),
        (
            _basic_header(b"onlyuser:"),
            True,
            200,
            {"username": "onlyuser", "password": ""},
        ),
        # Missing / empty / whitespace / wrong scheme
        (None, True, 401, None),
        (None, False, 200, {"creds": None}),
        ("", True, 401, None),
        ("", False, 200, {"creds": None}),
        ("   ", True, 401, None),
        ("   ", False, 200, {"creds": None}),
        ("Bearer some-token", True, 401, None),
        ("Bearer some-token", False, 200, {"creds": None}),
        # Malformed Basic payloads: raise 401 even when auto_error=False
        ("Basic", True, 401, None),
        ("Basic   ", True, 401, None),
        ("Basic not-valid-base64!!!", True, 401, None),
        ("Basic not-valid-base64!!!", False, 401, None),
        (_basic_header(b"nocolon"), True, 401, None),
        (_basic_header(b"nocolon"), False, 401, None),
        # RFC 7617 UTF-8 Basic auth credentials succeed; invalid UTF-8 bytes return 401
        (
            _basic_header("üser:päss".encode()),
            True,
            200,
            {"username": "üser", "password": "päss"},
        ),
        (
            _basic_header("üser:päss".encode()),
            False,
            200,
            {"username": "üser", "password": "päss"},
        ),
        (_basic_header(b"\xff\xfe:\xff"), True, 401, None),
        (_basic_header(b"\xff\xfe:\xff"), False, 401, None),
    ],
)
def test_http_basic_matrix(
    auth_header: str | None,
    auto_error: bool,
    expected_status: int,
    expected_body: dict[str, Any] | None,
) -> None:
    app = FastAPI()
    basic = HTTPBasic(realm="LabRealm", auto_error=auto_error)

    @app.get("/basic")
    async def read_basic(
        creds: Annotated[HTTPBasicCredentials | None, Depends(basic)],
    ) -> dict[str, Any]:
        if creds is None:
            return {"creds": None}
        return {"username": creds.username, "password": creds.password}

    headers: dict[str, str] = {}
    if auth_header is not None:
        headers["Authorization"] = auth_header

    with TestClient(app) as client:
        resp = client.get("/basic", headers=headers)
        assert resp.status_code == expected_status
        if expected_status == 401:
            assert resp.headers["www-authenticate"] == 'Basic realm="LabRealm"'
            assert resp.json() == {"detail": "Not authenticated"}
        else:
            assert resp.json() == expected_body


def test_http_basic_strict_b64_rejects_trailing_garbage_and_realm_header() -> None:
    app = FastAPI()
    basic = HTTPBasic(realm="simple")

    @app.get("/basic-check")
    async def read_basic(
        creds: Annotated[HTTPBasicCredentials, Depends(basic)],
    ) -> dict[str, str]:
        return {"username": creds.username, "password": creds.password}

    with TestClient(app) as client:
        valid_b64 = b64encode(b"bob:pw").decode("ascii")
        resp = client.get(
            "/basic-check",
            headers={"Authorization": f"Basic {valid_b64}!!!"},
        )
        assert resp.status_code == 401
        assert resp.headers["www-authenticate"] == 'Basic realm="simple"'

        unauth = client.get("/basic-check")
        assert unauth.status_code == 401
        assert unauth.headers["www-authenticate"] == 'Basic realm="simple"'


@pytest.mark.parametrize(
    ("scheme_cls", "expected_www_auth", "valid_scheme", "wrong_scheme"),
    [
        (HTTPBearer, "Bearer", "Bearer", "Digest"),
        (HTTPDigest, "Digest", "Digest", "Bearer"),
    ],
)
@pytest.mark.parametrize("auto_error", [True, False])
def test_http_bearer_and_digest_matrix(
    scheme_cls: type[HTTPBearer] | type[HTTPDigest],
    expected_www_auth: str,
    valid_scheme: str,
    wrong_scheme: str,
    auto_error: bool,
) -> None:
    app = FastAPI()
    sec = scheme_cls(auto_error=auto_error)

    @app.get("/auth")
    async def read_auth(
        creds: Annotated[HTTPAuthorizationCredentials | None, Depends(sec)],
    ) -> dict[str, Any]:
        if creds is None:
            return {"creds": None}
        return {"scheme": creds.scheme, "credentials": creds.credentials}

    with TestClient(app) as client:
        # Valid (including mixed case and extra spacing)
        for hdr in (
            f"{valid_scheme} tok-1",
            f"{valid_scheme.lower()}   tok-1  ",
            f"{valid_scheme.upper()} tok-1",
        ):
            ok = client.get("/auth", headers={"Authorization": hdr})
            assert ok.status_code == 200
            assert ok.json()["credentials"] == "tok-1"

        # Invalid / missing / scheme-only / leading space / tab / wrong-scheme
        invalid_headers: list[str | None] = [
            None,
            "",
            "   ",
            valid_scheme,
            f"{valid_scheme}   ",
            f" {valid_scheme} tok-1",
            f"{valid_scheme}\ttok-1",
            f"{wrong_scheme} tok-1",
        ]
        for bad_hdr in invalid_headers:
            hdrs = {} if bad_hdr is None else {"Authorization": bad_hdr}
            resp = client.get("/auth", headers=hdrs)
            if auto_error:
                assert resp.status_code == 401
                assert resp.headers["www-authenticate"] == expected_www_auth
                assert resp.json() == {"detail": "Not authenticated"}
            else:
                assert resp.status_code == 200
                assert resp.json() == {"creds": None}


@pytest.mark.parametrize("auto_error", [True, False])
def test_oauth2_variants_and_openid_connect_matrix(auto_error: bool) -> None:
    app = FastAPI()
    oauth_raw = OAuth2(auto_error=auto_error)
    oauth_pw = OAuth2PasswordBearer(tokenUrl="/token", auto_error=auto_error)
    oauth_code = OAuth2AuthorizationCodeBearer(
        authorizationUrl="/authorize",
        tokenUrl="/token",
        auto_error=auto_error,
    )
    oidc = OpenIdConnect(
        openIdConnectUrl="https://idp.example/.well-known/openid-configuration",
        auto_error=auto_error,
    )

    @app.get("/oauth-raw")
    async def ep_raw(tok: Annotated[str | None, Depends(oauth_raw)]) -> dict[str, Any]:
        return {"tok": tok}

    @app.get("/oauth-pw")
    async def ep_pw(tok: Annotated[str | None, Depends(oauth_pw)]) -> dict[str, Any]:
        return {"tok": tok}

    @app.get("/oauth-code")
    async def ep_code(
        tok: Annotated[str | None, Depends(oauth_code)],
    ) -> dict[str, Any]:
        return {"tok": tok}

    @app.get("/oidc")
    async def ep_oidc(tok: Annotated[str | None, Depends(oidc)]) -> dict[str, Any]:
        return {"tok": tok}

    with TestClient(app) as client:
        # Missing & empty header across all four
        for path in ("/oauth-raw", "/oauth-pw", "/oauth-code", "/oidc"):
            for hdrs in ({}, {"Authorization": ""}):
                resp = client.get(path, headers=hdrs)
                if auto_error:
                    assert resp.status_code == 401
                    assert resp.headers["www-authenticate"] == "Bearer"
                else:
                    assert resp.status_code == 200
                    assert resp.json() == {"tok": None}

        # Valid Bearer tokens
        assert client.get(
            "/oauth-pw", headers={"Authorization": "Bearer abc.123"}
        ).json() == {"tok": "abc.123"}
        assert client.get(
            "/oauth-code", headers={"Authorization": "bEaReR   xyz.789  "}
        ).json() == {"tok": "xyz.789"}
        assert client.get(
            "/oauth-raw", headers={"Authorization": "Custom rawval"}
        ).json() == {"tok": "Custom rawval"}
        assert client.get(
            "/oidc", headers={"Authorization": "Bearer id-token"}
        ).json() == {"tok": "Bearer id-token"}

        # Wrong scheme rejected; empty Bearer preserves upstream "" for bwd-compat
        for path in ("/oauth-pw", "/oauth-code"):
            resp = client.get(path, headers={"Authorization": "Basic dXNlcjpwdw=="})
            if auto_error:
                assert resp.status_code == 401
                assert resp.headers["www-authenticate"] == "Bearer"
            else:
                assert resp.status_code == 200
                assert resp.json() == {"tok": None}

            for empty_hdr in ("Bearer", "Bearer   "):
                empty_resp = client.get(path, headers={"Authorization": empty_hdr})
                assert empty_resp.status_code == 200
                assert empty_resp.json() == {"tok": ""}


@pytest.mark.parametrize("auto_error", [True, False])
def test_api_key_query_header_cookie_matrix(auto_error: bool) -> None:
    app = FastAPI()
    q_key = APIKeyQuery(name="api_key", auto_error=auto_error)
    h_key = APIKeyHeader(name="X-API-Key", auto_error=auto_error)
    c_key = APIKeyCookie(name="api_cookie", auto_error=auto_error)

    @app.get("/k-query")
    async def ep_q(k: Annotated[str | None, Depends(q_key)]) -> dict[str, Any]:
        return {"k": k}

    @app.get("/k-header")
    async def ep_h(k: Annotated[str | None, Depends(h_key)]) -> dict[str, Any]:
        return {"k": k}

    @app.get("/k-cookie")
    async def ep_c(k: Annotated[str | None, Depends(c_key)]) -> dict[str, Any]:
        return {"k": k}

    with TestClient(app) as client:
        # Missing & empty string cases (use Cookie header to avoid httpx2 per-request cookies deprecation)
        cases: list[tuple[str, dict[str, str]]] = [
            ("/k-query", {}),
            ("/k-query?api_key=", {}),
            ("/k-header", {}),
            ("/k-header", {"X-API-Key": ""}),
            ("/k-cookie", {}),
            ("/k-cookie", {"Cookie": "api_cookie="}),
        ]
        for path, hdrs in cases:
            resp = client.get(path, headers=hdrs)
            if auto_error:
                assert resp.status_code == 401
                assert resp.headers["www-authenticate"] == "APIKey"
                assert resp.json() == {"detail": "Not authenticated"}
            else:
                assert resp.status_code == 200
                assert resp.json() == {"k": None}

        # Valid values
        assert client.get("/k-query?api_key=q-secret").json() == {"k": "q-secret"}
        assert client.get("/k-header", headers={"X-API-Key": "h-secret"}).json() == {
            "k": "h-secret"
        }
        assert client.get(
            "/k-cookie", headers={"Cookie": "api_cookie=c-secret"}
        ).json() == {"k": "c-secret"}


def test_raw_asgi_malformed_crlf_and_non_ascii_auth_headers_never_500() -> None:
    app = FastAPI()
    basic = HTTPBasic()
    bearer = HTTPBearer()
    digest = HTTPDigest()
    oauth_pw = OAuth2PasswordBearer(tokenUrl="/token")
    api_hdr = APIKeyHeader(name="X-API-Key")
    oidc = OpenIdConnect(openIdConnectUrl="https://idp.example/.well-known")

    @app.get("/s-basic")
    async def s_basic(
        c: Annotated[HTTPBasicCredentials, Security(basic)],
    ) -> dict[str, str]:
        return {"u": c.username}

    @app.get("/s-bearer")
    async def s_bearer(
        c: Annotated[HTTPAuthorizationCredentials, Security(bearer)],
    ) -> dict[str, str]:
        return {"t": c.credentials}

    @app.get("/s-digest")
    async def s_digest(
        c: Annotated[HTTPAuthorizationCredentials, Security(digest)],
    ) -> dict[str, str]:
        return {"t": c.credentials}

    @app.get("/s-oauth")
    async def s_oauth(t: Annotated[str, Security(oauth_pw)]) -> dict[str, str]:
        return {"t": t}

    @app.get("/s-apikey")
    async def s_apikey(k: Annotated[str, Security(api_hdr)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/s-oidc")
    async def s_oidc(t: Annotated[str, Security(oidc)]) -> dict[str, str]:
        return {"t": t}

    # Verify combined security schemes generate valid OpenAPI 3.1 schema
    schema = app.openapi()
    assert_valid_openapi_31(schema)
    assert set(schema["components"]["securitySchemes"].keys()) == {
        "HTTPBasic",
        "HTTPBearer",
        "HTTPDigest",
        "OAuth2PasswordBearer",
        "APIKeyHeader",
        "OpenIdConnect",
    }

    malformed_raw_headers: list[bytes] = [
        b"Basic \r\nX-Injected: evil",
        b"Basic \xff\xfe\xfd",
        b"Bearer \r\nX-Injected: evil",
        b"Digest \r\nX-Injected: evil",
        b"\r\n",
        b"\x80\x81\x82",
    ]

    async def _run() -> None:
        for raw_val in malformed_raw_headers:
            for path in (
                "/s-basic",
                "/s-bearer",
                "/s-digest",
                "/s-oauth",
                "/s-apikey",
                "/s-oidc",
            ):
                status_code, resp_headers, _ = await _raw_asgi_get(
                    app,
                    path,
                    headers=[
                        (b"host", b"testserver"),
                        (b"authorization", raw_val),
                    ],
                )
                if path == "/s-basic":
                    assert status_code == 401, (
                        f"Expected 401 on /s-basic for malformed header {raw_val!r}, "
                        f"got {status_code}"
                    )
                else:
                    assert status_code in (200, 401), (
                        f"Unexpected status {status_code} on {path} for {raw_val!r}"
                    )
                if status_code == 401:
                    www_auth = resp_headers.get("www-authenticate", "")
                    assert "\r" not in www_auth and "\n" not in www_auth
                    assert "x-injected" not in resp_headers

    anyio.run(_run, backend="asyncio")


# ---------------------------------------------------------------------------
# 2. WebSocket Lifecycle, Validation & Yield Dependency Cleanup
# ---------------------------------------------------------------------------


def test_websocket_nested_sync_async_yield_lifo_cleanup_on_normal_close() -> None:
    events: list[str] = []

    async def app_yield() -> AsyncIterator[None]:
        events.append("enter:app")
        try:
            yield
        finally:
            events.append("exit:app")

    def router_yield() -> Iterator[None]:
        events.append("enter:router")
        try:
            yield
        finally:
            events.append("exit:router")

    async def endpoint_yield() -> AsyncIterator[str]:
        events.append("enter:endpoint_dep")
        try:
            yield "ws-ready"
        finally:
            events.append("exit:endpoint_dep")

    app = FastAPI(dependencies=[Depends(app_yield)])
    router = APIRouter(dependencies=[Depends(router_yield)])

    @router.websocket("/ws/lifo")
    async def ws_lifo(
        websocket: WebSocket,
        token: Annotated[str, Depends(endpoint_yield)],
    ) -> None:
        events.append("ws:accept")
        await websocket.accept()
        await websocket.send_json({"token": token})
        await websocket.close()
        events.append("ws:closed")

    app.include_router(router)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/lifo") as ws:
            assert ws.receive_json() == {"token": "ws-ready"}

    assert events == [
        "enter:app",
        "enter:router",
        "enter:endpoint_dep",
        "ws:accept",
        "ws:closed",
        "exit:endpoint_dep",
        "exit:router",
        "exit:app",
    ]


def test_websocket_client_abrupt_disconnect_runs_yield_cleanup_lifo() -> None:
    app = FastAPI()
    events: list[str] = []
    open_handles: set[str] = set()

    async def outer_ws_dep() -> AsyncIterator[str]:
        open_handles.add("outer")
        events.append("enter:outer")
        try:
            yield "outer"
        except WebSocketDisconnect:
            events.append("caught:outer:disconnect")
            raise
        finally:
            open_handles.discard("outer")
            events.append("exit:outer")

    def inner_ws_dep(
        _outer: Annotated[str, Depends(outer_ws_dep)],
    ) -> Iterator[str]:
        open_handles.add("inner")
        events.append("enter:inner")
        try:
            yield "inner"
        except WebSocketDisconnect:
            events.append("caught:inner:disconnect")
            raise
        finally:
            open_handles.discard("inner")
            events.append("exit:inner")

    @app.websocket("/ws/abort")
    async def ws_abort(
        websocket: WebSocket,
        _dep: Annotated[str, Depends(inner_ws_dep)],
    ) -> None:
        await websocket.accept()
        first = await websocket.receive_text()
        await websocket.send_text(f"echo:{first}")
        # Wait for next message; client closes abruptly here -> raises WebSocketDisconnect
        await websocket.receive_text()

    with TestClient(app) as client:
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/abort") as ws:
                ws.send_text("ping")
                assert ws.receive_text() == "echo:ping"

    assert open_handles == set()
    assert events == [
        "enter:outer",
        "enter:inner",
        "caught:inner:disconnect",
        "exit:inner",
        "caught:outer:disconnect",
        "exit:outer",
    ]


def test_websocket_validation_error_unwinds_already_entered_yield_dep() -> None:
    app = FastAPI()
    events: list[str] = []

    async def entered_before_validation_failure() -> AsyncIterator[str]:
        events.append("enter:resource")
        try:
            yield "acquired"
        finally:
            events.append("exit:resource")

    @app.websocket("/ws/validate")
    async def ws_validate(
        websocket: WebSocket,
        _res: Annotated[str, Depends(entered_before_validation_failure)],
        required_count: Annotated[int, Query()],
        x_client_id: Annotated[str, Header()],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"count": required_count, "client": x_client_id})
        await websocket.close()

    with TestClient(app) as client:
        with pytest.raises(WebSocketDisconnect) as exc_info:
            with client.websocket_connect("/ws/validate?required_count=not-an-int"):
                pass
        assert exc_info.value.code == status.WS_1008_POLICY_VIOLATION

    assert events == ["enter:resource", "exit:resource"]


def test_websocket_exception_in_dep_and_endpoint_unwinds_yield_deps() -> None:
    app = FastAPI()
    events: list[str] = []

    async def tracked_dep() -> AsyncIterator[str]:
        events.append("enter:tracked")
        try:
            yield "ok"
        finally:
            events.append("exit:tracked")

    async def failing_auth_dep(
        _tracked: Annotated[str, Depends(tracked_dep)],
    ) -> str:
        events.append("raise:dep_ws_exc")
        raise WebSocketException(
            code=status.WS_1008_POLICY_VIOLATION,
            reason="bad-token",
        )

    @app.websocket("/ws/dep-exc")
    async def ws_dep_exc(
        websocket: WebSocket,
        _auth: Annotated[str, Depends(failing_auth_dep)],
    ) -> None:
        await websocket.accept()

    @app.websocket("/ws/ep-exc")
    async def ws_ep_exc(
        websocket: WebSocket,
        _tracked: Annotated[str, Depends(tracked_dep)],
    ) -> None:
        await websocket.accept()
        events.append("raise:ep_ws_exc")
        raise WebSocketException(
            code=status.WS_1008_POLICY_VIOLATION,
            reason="forbidden-action",
        )

    with TestClient(app) as client:
        events.clear()
        with pytest.raises(WebSocketDisconnect) as exc_dep:
            with client.websocket_connect("/ws/dep-exc"):
                pass
        assert exc_dep.value.code == status.WS_1008_POLICY_VIOLATION
        assert exc_dep.value.reason == "bad-token"
        assert events == ["enter:tracked", "raise:dep_ws_exc", "exit:tracked"]

        events.clear()
        with pytest.raises(WebSocketDisconnect) as exc_ep:
            with client.websocket_connect("/ws/ep-exc") as ws:
                ws.receive_text()
        assert exc_ep.value.code == status.WS_1008_POLICY_VIOLATION
        assert exc_ep.value.reason == "forbidden-action"
        assert events == ["enter:tracked", "raise:ep_ws_exc", "exit:tracked"]


def test_websocket_mounted_subapp_validation_endpoint_ctx_isolation() -> None:
    captured: list[tuple[str, WebSocketRequestValidationError, str | None]] = []

    async def slow_ws_dep() -> str:
        await anyio.sleep(0.005)
        return "ok"

    async def shared_ws_endpoint(
        websocket: WebSocket,
        count: int,
        _dep: Annotated[str, Depends(slow_ws_dep)],
    ) -> None:
        await websocket.accept()
        await websocket.close()

    def build_sub_app() -> FastAPI:
        sub = FastAPI()
        sub.add_api_websocket_route("/ws-check", shared_ws_endpoint)

        @sub.exception_handler(WebSocketRequestValidationError)
        async def capture_ws_validation(
            websocket: WebSocket, exc: WebSocketRequestValidationError
        ) -> None:
            expected_path = (
                f"WS {websocket.scope.get('root_path', '').rstrip('/')}/ws-check"
            )
            assert exc.endpoint_ctx is not None
            captured.append((expected_path, exc, exc.endpoint_ctx.get("path")))
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION)

        return sub

    root_app = FastAPI()
    root_app.mount("/v1", build_sub_app())
    root_app.mount("/v2", build_sub_app())

    async def _fire_ws(path: str) -> None:
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": b"count=bad",
            "root_path": "",
            "headers": [(b"host", b"testserver")],
            "subprotocols": [],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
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
            return None

        await root_app(scope, receive, send)

    async def _run() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(_fire_ws, "/v1/ws-check")
            tg.start_soon(_fire_ws, "/v2/ws-check")

    anyio.run(_run, backend="asyncio")

    assert len(captured) == 2
    seen_paths: set[str] = set()
    for expected, exc, immediate_path in captured:
        assert exc.endpoint_ctx is not None
        assert immediate_path == expected
        assert exc.endpoint_ctx.get("path") == expected
        seen_paths.add(expected)
    assert seen_paths == {"WS /v1/ws-check", "WS /v2/ws-check"}


def test_websocket_security_schemes_and_dependency_overrides() -> None:
    app = FastAPI()
    q_key = APIKeyQuery(name="token", auto_error=False)
    h_key = APIKeyHeader(name="X-WS-Key", auto_error=False)
    c_key = APIKeyCookie(name="ws_session", auto_error=False)

    @app.websocket("/ws/sec")
    async def ws_sec(
        websocket: WebSocket,
        q: Annotated[str | None, Security(q_key)],
        h: Annotated[str | None, Security(h_key)],
        c: Annotated[str | None, Security(c_key)],
    ) -> None:
        await websocket.accept()
        await websocket.send_json({"q": q, "h": h, "c": c})
        await websocket.close()

    with TestClient(app) as client:
        with client.websocket_connect(
            "/ws/sec?token=q1",
            headers={"X-WS-Key": "h1", "Cookie": "ws_session=c1"},
        ) as ws:
            assert ws.receive_json() == {"q": "q1", "h": "h1", "c": "c1"}

        async def override_q() -> str:
            return "overridden-q"

        app.dependency_overrides[q_key] = override_q
        with client.websocket_connect("/ws/sec") as ws:
            assert ws.receive_json() == {"q": "overridden-q", "h": None, "c": None}

        app.dependency_overrides.clear()
        with client.websocket_connect("/ws/sec") as ws:
            assert ws.receive_json() == {"q": None, "h": None, "c": None}
