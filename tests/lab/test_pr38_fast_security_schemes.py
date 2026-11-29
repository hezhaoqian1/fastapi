import asyncio
import base64
import cProfile
import json
import pstats
from collections.abc import MutableMapping
from typing import Annotated, Any

import fastapi.security.api_key as sec_api_key
import fastapi.security.http as sec_http
import fastapi.security.oauth2 as sec_oauth2
import fastapi.security.open_id_connect_url as sec_oidc
import pytest
import starlette.datastructures as starlette_ds
import starlette.requests as starlette_req
from fastapi import Depends, FastAPI, HTTPException, Security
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
    SecurityScopes,
)
from fastapi.security.http import HTTPBase
from fastapi.testclient import TestClient
from starlette.datastructures import Headers, QueryParams
from starlette.requests import HTTPConnection


async def _asgi_get(
    app: FastAPI,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, bytes, list[tuple[bytes, bytes]]]:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query_string,
        "headers": list(headers)
        if headers is not None
        else [(b"host", b"example.com")],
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


def test_builtin_security_schemes_skip_starlette_wrappers_and_di_coroutines() -> None:
    app = FastAPI()

    bearer = HTTPBearer()
    basic = HTTPBasic()
    digest = HTTPDigest()
    http_base = HTTPBase(scheme="custom")
    oauth2 = OAuth2()
    oauth2_pw = OAuth2PasswordBearer(tokenUrl="/token")
    oauth2_code = OAuth2AuthorizationCodeBearer(
        authorizationUrl="/auth", tokenUrl="/token"
    )
    oidc = OpenIdConnect(openIdConnectUrl="/.well-known/openid-configuration")
    api_hdr = APIKeyHeader(name="X-API-Key")
    api_cookie = APIKeyCookie(name="session_id")
    api_query = APIKeyQuery(name="api_key")

    @app.get("/bearer")
    async def ep_bearer(
        creds: Annotated[HTTPAuthorizationCredentials, Depends(bearer)],
    ) -> dict[str, str]:
        return {"scheme": creds.scheme, "credentials": creds.credentials}

    @app.get("/basic")
    async def ep_basic(
        creds: Annotated[HTTPBasicCredentials, Depends(basic)],
    ) -> dict[str, str]:
        return {"username": creds.username, "password": creds.password}

    @app.get("/digest")
    async def ep_digest(
        creds: Annotated[HTTPAuthorizationCredentials, Depends(digest)],
    ) -> dict[str, str]:
        return {"scheme": creds.scheme, "credentials": creds.credentials}

    @app.get("/http-base")
    async def ep_http_base(
        creds: Annotated[HTTPAuthorizationCredentials, Depends(http_base)],
    ) -> dict[str, str]:
        return {"scheme": creds.scheme, "credentials": creds.credentials}

    @app.get("/oauth2")
    async def ep_oauth2(token: Annotated[str, Depends(oauth2)]) -> dict[str, str]:
        return {"token": token}

    @app.get("/oauth2-pw")
    async def ep_oauth2_pw(token: Annotated[str, Depends(oauth2_pw)]) -> dict[str, str]:
        return {"token": token}

    @app.get("/oauth2-code")
    async def ep_oauth2_code(
        token: Annotated[str, Depends(oauth2_code)],
    ) -> dict[str, str]:
        return {"token": token}

    @app.get("/oidc")
    async def ep_oidc(token: Annotated[str, Depends(oidc)]) -> dict[str, str]:
        return {"token": token}

    @app.get("/api-hdr")
    async def ep_api_hdr(key: Annotated[str, Depends(api_hdr)]) -> dict[str, str]:
        return {"key": key}

    @app.get("/api-cookie")
    async def ep_api_cookie(key: Annotated[str, Depends(api_cookie)]) -> dict[str, str]:
        return {"key": key}

    @app.get("/api-query")
    async def ep_api_query(key: Annotated[str, Depends(api_query)]) -> dict[str, str]:
        return {"key": key}

    basic_b64 = base64.b64encode(b"alice:s3cr:et").decode("ascii").encode("ascii")
    calls: list[tuple[str, bytes, list[tuple[bytes, bytes]], dict[str, str]]] = [
        (
            "/bearer",
            b"",
            [(b"authorization", b"Bearer tok123")],
            {"scheme": "Bearer", "credentials": "tok123"},
        ),
        (
            "/basic",
            b"",
            [(b"authorization", b"Basic " + basic_b64)],
            {"username": "alice", "password": "s3cr:et"},
        ),
        (
            "/digest",
            b"",
            [(b"authorization", b"Digest nonce=abc")],
            {"scheme": "Digest", "credentials": "nonce=abc"},
        ),
        (
            "/http-base",
            b"",
            [(b"authorization", b"Custom rawval")],
            {"scheme": "Custom", "credentials": "rawval"},
        ),
        (
            "/oauth2",
            b"",
            [(b"authorization", b"Bearer full-val")],
            {"token": "Bearer full-val"},
        ),
        (
            "/oauth2-pw",
            b"",
            [(b"authorization", b"Bearer pw-tok")],
            {"token": "pw-tok"},
        ),
        (
            "/oauth2-code",
            b"",
            [(b"authorization", b"Bearer code-tok")],
            {"token": "code-tok"},
        ),
        (
            "/oidc",
            b"",
            [(b"authorization", b"Bearer oidc-tok")],
            {"token": "Bearer oidc-tok"},
        ),
        (
            "/api-hdr",
            b"",
            [(b"x-api-key", b"hdr-secret")],
            {"key": "hdr-secret"},
        ),
        (
            "/api-cookie",
            b"",
            [(b"cookie", b"other=1; session_id=ck-secret")],
            {"key": "ck-secret"},
        ),
        (
            "/api-query",
            b"foo=bar&api_key=q-secret",
            [(b"host", b"example.com")],
            {"key": "q-secret"},
        ),
    ]

    async def _run(n: int) -> None:
        for _ in range(n):
            for path, qs, hdrs, expected in calls:
                st, body, _ = await _asgi_get(app, path, query_string=qs, headers=hdrs)
                assert st == 200
                assert json.loads(body) == expected

    # Warmup compiled plans
    asyncio.run(_run(2))

    pr = cProfile.Profile()
    pr.enable()
    try:
        asyncio.run(_run(20))
    finally:
        pr.disable()

    ps: Any = pstats.Stats(pr)
    headers_init_ln = Headers.__init__.__code__.co_firstlineno
    qp_init_ln = QueryParams.__init__.__code__.co_firstlineno
    counts = {
        "headers_init": 0,
        "cookie_parser": 0,
        "qp_init": 0,
        "parse_qsl": 0,
        "get_auth_scheme_param": 0,
        "security_call": 0,
    }
    for (filename, lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if (
            "datastructures.py" in filename
            and funcname == "__init__"
            and lineno == headers_init_ln
        ):
            counts["headers_init"] += nc
        if "requests.py" in filename and funcname == "cookie_parser":
            counts["cookie_parser"] += nc
        if (
            "datastructures.py" in filename
            and funcname == "__init__"
            and lineno == qp_init_ln
        ):
            counts["qp_init"] += nc
        if "urllib" in filename and funcname == "parse_qsl":
            counts["parse_qsl"] += nc
        if funcname == "get_authorization_scheme_param":
            counts["get_auth_scheme_param"] += nc
        if "fastapi" in filename and "security" in filename and funcname == "__call__":
            counts["security_call"] += nc

    assert counts == {
        "headers_init": 0,
        "cookie_parser": 0,
        "qp_init": 0,
        "parse_qsl": 0,
        "get_auth_scheme_param": 0,
        "security_call": 0,
    }, f"Unexpected security wrapper calls: {counts}"


def test_security_schemes_full_semantic_edge_cases() -> None:
    app = FastAPI()

    bearer_auto = HTTPBearer(auto_error=True)
    bearer_opt = HTTPBearer(auto_error=False)
    basic_realm = HTTPBasic(realm='My "App" \\1', auto_error=True)
    basic_opt = HTTPBasic(auto_error=False)
    digest_opt = HTTPDigest(auto_error=False)
    http_base_opt = HTTPBase(scheme="myscheme", auto_error=False)
    oauth2_opt = OAuth2(auto_error=False)
    oauth2_pw = OAuth2PasswordBearer(tokenUrl="/token", auto_error=True)
    oauth2_pw_opt = OAuth2PasswordBearer(tokenUrl="/token", auto_error=False)
    oauth2_code_opt = OAuth2AuthorizationCodeBearer(
        authorizationUrl="/a", tokenUrl="/t", auto_error=False
    )
    oidc_opt = OpenIdConnect(openIdConnectUrl="/oidc", auto_error=False)
    api_hdr = APIKeyHeader(name="X-API-Key", auto_error=True)
    api_hdr_opt = APIKeyHeader(name="X-API-Key", auto_error=False)
    api_cookie = APIKeyCookie(name="sess", auto_error=True)
    api_cookie_opt = APIKeyCookie(name="sess", auto_error=False)
    api_query = APIKeyQuery(name="k", auto_error=True)
    api_query_opt = APIKeyQuery(name="k", auto_error=False)

    @app.get("/bearer-auto")
    async def ep_bearer_auto(
        c: Annotated[HTTPAuthorizationCredentials, Depends(bearer_auto)],
    ) -> dict[str, str]:
        return {"s": c.scheme, "c": c.credentials}

    @app.get("/bearer-opt")
    async def ep_bearer_opt(
        c: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_opt)],
    ) -> dict[str, Any]:
        return {"val": c.model_dump() if c else None}

    @app.get("/basic-realm")
    async def ep_basic_realm(
        c: Annotated[HTTPBasicCredentials, Depends(basic_realm)],
    ) -> dict[str, str]:
        return {"u": c.username, "p": c.password}

    @app.get("/basic-opt")
    async def ep_basic_opt(
        c: Annotated[HTTPBasicCredentials | None, Depends(basic_opt)],
    ) -> dict[str, Any]:
        return {"val": c.model_dump() if c else None}

    @app.get("/digest-opt")
    async def ep_digest_opt(
        c: Annotated[HTTPAuthorizationCredentials | None, Depends(digest_opt)],
    ) -> dict[str, Any]:
        return {"val": c.model_dump() if c else None}

    @app.get("/http-base-opt")
    async def ep_http_base_opt(
        c: Annotated[HTTPAuthorizationCredentials | None, Depends(http_base_opt)],
    ) -> dict[str, Any]:
        return {"val": c.model_dump() if c else None}

    @app.get("/oauth2-opt")
    async def ep_oauth2_opt(
        t: Annotated[str | None, Depends(oauth2_opt)],
    ) -> dict[str, str | None]:
        return {"t": t}

    async def get_scoped_user(
        scopes: SecurityScopes,
        t: Annotated[str, Depends(oauth2_pw)],
    ) -> dict[str, Any]:
        return {"t": t, "scopes": scopes.scopes}

    @app.get("/oauth2-pw")
    async def ep_oauth2_pw(
        user: Annotated[
            dict[str, Any], Security(get_scoped_user, scopes=["read", "write"])
        ],
    ) -> dict[str, Any]:
        return user

    @app.get("/oauth2-pw-opt")
    async def ep_oauth2_pw_opt(
        t: Annotated[str | None, Depends(oauth2_pw_opt)],
    ) -> dict[str, str | None]:
        return {"t": t}

    @app.get("/oauth2-code-opt")
    async def ep_oauth2_code_opt(
        t: Annotated[str | None, Depends(oauth2_code_opt)],
    ) -> dict[str, str | None]:
        return {"t": t}

    @app.get("/oidc-opt")
    async def ep_oidc_opt(
        t: Annotated[str | None, Depends(oidc_opt)],
    ) -> dict[str, str | None]:
        return {"t": t}

    @app.get("/api-hdr")
    async def ep_api_hdr(k: Annotated[str, Depends(api_hdr)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/api-hdr-opt")
    async def ep_api_hdr_opt(
        k: Annotated[str | None, Depends(api_hdr_opt)],
    ) -> dict[str, str | None]:
        return {"k": k}

    @app.get("/api-cookie")
    async def ep_api_cookie(k: Annotated[str, Depends(api_cookie)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/api-cookie-opt")
    async def ep_api_cookie_opt(
        k: Annotated[str | None, Depends(api_cookie_opt)],
    ) -> dict[str, str | None]:
        return {"k": k}

    @app.get("/api-query")
    async def ep_api_query(k: Annotated[str, Depends(api_query)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/api-query-opt")
    async def ep_api_query_opt(
        k: Annotated[str | None, Depends(api_query_opt)],
    ) -> dict[str, str | None]:
        return {"k": k}

    @app.get("/nocache")
    async def ep_nocache(
        t: Annotated[str, Depends(oauth2_pw, use_cache=False)],
    ) -> dict[str, str]:
        return {"t": t}

    with TestClient(app) as client:
        # 401 WWW-Authenticate headers & auto_error=False None
        r = client.get("/bearer-auto")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "Bearer"

        r = client.get("/bearer-auto", headers={"Authorization": "Bearer "})
        assert r.status_code == 401

        assert client.get("/bearer-opt").json() == {"val": None}
        assert client.get(
            "/bearer-opt", headers={"Authorization": "Basic abc"}
        ).json() == {"val": None}
        assert client.get(
            "/bearer-opt", headers={"Authorization": "bEaReR   tok "}
        ).json() == {"val": {"scheme": "bEaReR", "credentials": "tok"}}

        # OAuth2PasswordBearer / OAuth2AuthorizationCodeBearer return "" on "Bearer "
        r = client.get("/oauth2-pw", headers={"Authorization": "bEaReR "})
        assert r.status_code == 200
        assert r.json() == {"t": "", "scopes": ["read", "write"]}

        r = client.get("/oauth2-pw")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "Bearer"

        assert client.get("/oauth2-pw-opt").json() == {"t": None}
        assert client.get(
            "/oauth2-code-opt", headers={"Authorization": "Bearer "}
        ).json() == {"t": ""}
        assert client.get("/oauth2-opt").json() == {"t": None}
        assert client.get("/oidc-opt").json() == {"t": None}
        assert client.get("/digest-opt").json() == {"val": None}
        assert client.get("/http-base-opt").json() == {"val": None}

        # HTTPBasic realm escaping + invalid base64 / missing colon even when auto_error=False
        r = client.get("/basic-realm")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == r'Basic realm="My \"App\" \\1"'

        assert client.get("/basic-opt").json() == {"val": None}
        assert client.get(
            "/basic-opt", headers={"Authorization": "Bearer tok"}
        ).json() == {"val": None}

        r = client.get("/basic-opt", headers={"Authorization": "Basic !!!invalid!!!"})
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "Basic"

        no_colon = base64.b64encode(b"nocolon").decode("ascii")
        r = client.get("/basic-opt", headers={"Authorization": f"Basic {no_colon}"})
        assert r.status_code == 401

        bad_utf8 = base64.b64encode(b"\xff:\xfe").decode("ascii")
        r = client.get("/basic-opt", headers={"Authorization": f"Basic {bad_utf8}"})
        assert r.status_code == 401

        # APIKeyHeader: missing / empty / mutated model.name / duplicate headers (first wins)
        r = client.get("/api-hdr")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "APIKey"
        assert client.get("/api-hdr-opt", headers={"X-API-Key": ""}).json() == {
            "k": None
        }

        st, body, _ = asyncio.run(
            _asgi_get(
                app,
                "/api-hdr",
                headers=[(b"x-api-key", b"first"), (b"x-api-key", b"second")],
            )
        )
        assert st == 200 and json.loads(body) == {"k": "first"}

        api_hdr.model.name = "X-Renamed-Key"
        try:
            assert client.get(
                "/api-hdr", headers={"X-Renamed-Key": "new-val"}
            ).json() == {"k": "new-val"}
        finally:
            api_hdr.model.name = "X-API-Key"

        # APIKeyCookie: quoted values & multiple Cookie headers (last wins) & empty
        r = client.get("/api-cookie")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "APIKey"
        assert client.get("/api-cookie-opt", headers={"Cookie": "sess="}).json() == {
            "k": None
        }
        st, body, _ = asyncio.run(
            _asgi_get(
                app,
                "/api-cookie",
                headers=[
                    (b"cookie", b"sess=old"),
                    (b"cookie", b'sess="a\\"b"'),
                ],
            )
        )
        assert st == 200 and json.loads(body) == {"k": 'a"b'}

        # APIKeyQuery: percent-encoded, +, duplicate (last wins), empty
        r = client.get("/api-query")
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "APIKey"
        assert client.get("/api-query-opt?k=").json() == {"k": None}
        assert client.get("/api-query?k=a+b").json() == {"k": "a b"}
        assert client.get("/api-query?k=hello%20world%2B1").json() == {
            "k": "hello world+1"
        }
        assert client.get("/api-query?k=first&k=second").json() == {"k": "second"}

        # use_cache=False (uncompilable plan) and direct HTTPConnection call
        assert client.get(
            "/nocache", headers={"Authorization": "Bearer nc-tok"}
        ).json() == {"t": "nc-tok"}

        conn = HTTPConnection(
            {
                "type": "http",
                "headers": [(b"authorization", b"Bearer direct-conn")],
                "query_string": b"k=direct-q",
            }
        )
        assert asyncio.run(oauth2_pw(conn)) == "direct-conn"
        assert asyncio.run(api_query(conn)) == "direct-q"


def test_security_subclasses_overrides_and_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    bearer = HTTPBearer()
    oauth2_pw = OAuth2PasswordBearer(tokenUrl="/token")
    basic = HTTPBasic()
    api_hdr = APIKeyHeader(name="X-Key")
    api_cookie = APIKeyCookie(name="ck")
    api_query = APIKeyQuery(name="qk")

    subclass_hits: list[str] = []

    class _CustomBearer(HTTPBearer):
        async def __call__(
            self, request: HTTPConnection
        ) -> HTTPAuthorizationCredentials | None:
            subclass_hits.append("custom_bearer")
            return await super().__call__(request)

    class _CustomAPIKeyHeader(APIKeyHeader):
        def check_api_key(self, api_key: str | None) -> str | None:
            subclass_hits.append("custom_check")
            return super().check_api_key(api_key)

    custom_bearer = _CustomBearer()
    custom_hdr = _CustomAPIKeyHeader(name="X-Sub-Key")

    @app.get("/b")
    async def ep_b(
        c: Annotated[HTTPAuthorizationCredentials, Depends(bearer)],
    ) -> dict[str, str]:
        return {"s": c.scheme, "c": c.credentials}

    @app.get("/o")
    async def ep_o(t: Annotated[str, Depends(oauth2_pw)]) -> dict[str, str]:
        return {"t": t}

    @app.get("/ba")
    async def ep_ba(
        c: Annotated[HTTPBasicCredentials, Depends(basic)],
    ) -> dict[str, str]:
        return {"u": c.username, "p": c.password}

    @app.get("/ah")
    async def ep_ah(k: Annotated[str, Depends(api_hdr)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/ac")
    async def ep_ac(k: Annotated[str, Depends(api_cookie)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/aq")
    async def ep_aq(k: Annotated[str, Depends(api_query)]) -> dict[str, str]:
        return {"k": k}

    @app.get("/sub-b")
    async def ep_sub_b(
        c: Annotated[HTTPAuthorizationCredentials, Depends(custom_bearer)],
    ) -> dict[str, str]:
        return {"s": c.scheme, "c": c.credentials}

    @app.get("/sub-h")
    async def ep_sub_h(k: Annotated[str, Depends(custom_hdr)]) -> dict[str, str]:
        return {"k": k}

    basic_b64 = base64.b64encode(b"u:p").decode("ascii")

    with TestClient(app) as client:
        # Warmup compiled plans first so monkeypatches happen AFTER compilation
        assert (
            client.get("/b", headers={"Authorization": "Bearer t1"}).status_code == 200
        )
        assert (
            client.get("/o", headers={"Authorization": "Bearer t2"}).status_code == 200
        )
        assert (
            client.get(
                "/ba", headers={"Authorization": f"Basic {basic_b64}"}
            ).status_code
            == 200
        )
        assert client.get("/ah", headers={"X-Key": "k1"}).status_code == 200
        assert client.get("/ac", headers={"Cookie": "ck=k2"}).status_code == 200
        assert client.get("/aq?qk=k3").status_code == 200

        # Subclasses always execute their overridden methods
        assert client.get("/sub-b", headers={"Authorization": "Bearer sb"}).json() == {
            "s": "Bearer",
            "c": "sb",
        }
        assert client.get("/sub-h", headers={"X-Sub-Key": "sh"}).json() == {"k": "sh"}
        assert subclass_hits == ["custom_bearer", "custom_check"]

        # dependency_overrides works seamlessly
        app.dependency_overrides[oauth2_pw] = lambda: "overridden"
        try:
            assert client.get("/o").json() == {"t": "overridden"}
        finally:
            app.dependency_overrides.clear()

        # Monkeypatching HTTPBearer.__call__ after warmup
        call_hits: list[bool] = []
        orig_bearer_call = HTTPBearer.__call__

        async def spy_bearer_call(
            self: HTTPBearer, request: HTTPConnection
        ) -> HTTPAuthorizationCredentials | None:
            call_hits.append(True)
            return await orig_bearer_call(self, request)

        monkeypatch.setattr(HTTPBearer, "__call__", spy_bearer_call)
        assert client.get("/b", headers={"Authorization": "Bearer t"}).json() == {
            "s": "Bearer",
            "c": "t",
        }
        assert len(call_hits) == 1
        monkeypatch.undo()

        # Monkeypatching get_authorization_scheme_param on http & oauth2 modules
        gasp_hits: list[str] = []
        orig_gasp = sec_http.get_authorization_scheme_param

        def spy_gasp_http(v: str | None) -> tuple[str, str]:
            gasp_hits.append("http")
            return orig_gasp(v)

        def spy_gasp_oauth2(v: str | None) -> tuple[str, str]:
            gasp_hits.append("oauth2")
            return orig_gasp(v)

        monkeypatch.setattr(sec_http, "get_authorization_scheme_param", spy_gasp_http)
        monkeypatch.setattr(
            sec_oauth2, "get_authorization_scheme_param", spy_gasp_oauth2
        )
        assert (
            client.get("/b", headers={"Authorization": "Bearer x"}).status_code == 200
        )
        assert (
            client.get("/o", headers={"Authorization": "Bearer y"}).status_code == 200
        )
        assert gasp_hits == ["http", "oauth2"]
        monkeypatch.undo()

        # Monkeypatching make_not_authenticated_error on instance
        monkeypatch.setattr(
            bearer,
            "make_not_authenticated_error",
            lambda: HTTPException(status_code=418, detail="custom-418"),
        )
        r = client.get("/b")
        assert r.status_code == 418 and r.json() == {"detail": "custom-418"}
        monkeypatch.undo()

        # Monkeypatching APIKeyBase.check_api_key
        ck_hits: list[bool] = []
        orig_check = sec_api_key.APIKeyBase.check_api_key

        def spy_check(self: sec_api_key.APIKeyBase, api_key: str | None) -> str | None:
            ck_hits.append(True)
            return orig_check(self, api_key)

        monkeypatch.setattr(sec_api_key.APIKeyBase, "check_api_key", spy_check)
        assert client.get("/ah", headers={"X-Key": "k"}).json() == {"k": "k"}
        assert len(ck_hits) == 1
        monkeypatch.undo()

        # Monkeypatching Headers.get, cookie_parser, parse_qsl
        hdr_hits: list[bool] = []
        orig_hdr_get = Headers.get

        def spy_hdr_get(self: Headers, key: str, default: Any = None) -> Any:
            hdr_hits.append(True)
            return orig_hdr_get(self, key, default)

        monkeypatch.setattr(Headers, "get", spy_hdr_get)
        assert client.get("/ah", headers={"X-Key": "k"}).json() == {"k": "k"}
        assert len(hdr_hits) >= 1
        monkeypatch.undo()

        cp_hits: list[bool] = []
        orig_cp = starlette_req.cookie_parser

        def spy_cp(s: str) -> dict[str, str]:
            cp_hits.append(True)
            return orig_cp(s)

        monkeypatch.setattr(starlette_req, "cookie_parser", spy_cp)
        assert client.get("/ac", headers={"Cookie": "ck=v"}).json() == {"k": "v"}
        assert len(cp_hits) == 1
        monkeypatch.undo()

        qsl_hits: list[bool] = []
        orig_qsl = starlette_ds.parse_qsl

        def spy_qsl(*args: Any, **kwargs: Any) -> Any:
            qsl_hits.append(True)
            return orig_qsl(*args, **kwargs)

        monkeypatch.setattr(starlette_ds, "parse_qsl", spy_qsl)
        assert client.get("/aq?qk=v").json() == {"k": "v"}
        assert len(qsl_hits) == 1
        monkeypatch.undo()

        # Monkeypatching HTTPBasic b64decode
        b64_hits: list[bool] = []
        orig_b64 = sec_http.b64decode

        def spy_b64(*args: Any, **kwargs: Any) -> bytes:
            b64_hits.append(True)
            return orig_b64(*args, **kwargs)

        monkeypatch.setattr(sec_http, "b64decode", spy_b64)
        assert client.get(
            "/ba", headers={"Authorization": f"Basic {basic_b64}"}
        ).json() == {"u": "u", "p": "p"}
        assert len(b64_hits) == 1
        monkeypatch.undo()

        # Audit-9 P2: deleting module globals (APIKeyBase, OpenIdConnect,
        # HTTPAuthorizationCredentials) must not raise AttributeError from fast guards.
        monkeypatch.delattr(sec_api_key, "APIKeyBase")
        assert client.get("/ah", headers={"X-Key": "k"}).json() == {"k": "k"}
        assert client.get("/ac", headers={"Cookie": "ck=v"}).json() == {"k": "v"}
        assert client.get("/aq?qk=v").json() == {"k": "v"}
        monkeypatch.undo()

        oidc_ep = OpenIdConnect(openIdConnectUrl="/.well-known/oidc")
        app_oidc = FastAPI()

        @app_oidc.get("/oidc")
        async def ep_oidc(t: Annotated[str, Depends(oidc_ep)]) -> dict[str, str]:
            return {"t": t}

        with TestClient(app_oidc) as oidc_client:
            assert oidc_client.get(
                "/oidc", headers={"Authorization": "Bearer o1"}
            ).json() == {"t": "Bearer o1"}
            monkeypatch.delattr(sec_oidc, "OpenIdConnect")
            assert oidc_client.get(
                "/oidc", headers={"Authorization": "Bearer o2"}
            ).json() == {"t": "Bearer o2"}
            monkeypatch.undo()

        monkeypatch.delattr(sec_http, "HTTPAuthorizationCredentials")
        with pytest.raises(NameError):
            client.get("/b", headers={"Authorization": "Bearer t"})
        monkeypatch.undo()

        # Audit-9 P3: APIKeyHeader caches (name, key_bytes) atomically as a single tuple.
        assert getattr(api_hdr, "_header_key_cache", None) == ("X-Key", b"x-key")
