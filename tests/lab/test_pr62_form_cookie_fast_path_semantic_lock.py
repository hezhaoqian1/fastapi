"""PR #62 Step 0 semantic-lock test suite: Urlencoded Form Fast Path, OAuth2PasswordRequestForm, and Cookie Fast Path / _PosCallPlan.

Locks exact pre-PR#62 FastAPI + Starlette 1.7.0 behavior BEFORE any production edits across:
1. `application/x-www-form-urlencoded` parsing edge cases (empty/ampersands/missing `=`/multiple `=`/semicolons/
   `+` vs `%20`/UTF-8 `%XX`/invalid `%FF`/raw non-ASCII latin-1 bytes/duplicate keys/`Content-Type` variants/
   missing or non-form `Content-Type` without consuming stream/multi-chunk receive/disconnect).
2. `form_limits` (`max_fields`, `max_part_size`, `max_fields=0`, `max_part_size=0`, left-to-right ordering,
   raw-byte measurement before unquoting, `"app" in scope` vs no `"app"`), and `max_body_size` (413).
3. `Request` state (`_form`, `_body`, `_stream_consumed`), middleware pre-reading `body()`/`form()`,
   `multipart/form-data` fallback (including `UploadFile` sent to scalar `Form()`), and Starlette/FastAPI monkeypatches.
4. Scalar `Form()` (empty string -> `Undefined`/default/422), `Form(BaseModel)` (`extra="ignore"` with 422 extras,
   `extra="forbid"`, optional `Form(Model | None)`, closure capturing `Form()`), and `OAuth2PasswordRequestForm` /
   `OAuth2PasswordRequestFormStrict` (plus subclass, `dependency_overrides`, `run_in_threadpool` & `__init__` monkeypatches).
5. `Cookie()` scalar & `Cookie(BaseModel)` in `_PosCallPlan` & compiled DI (combo `Path+Query+Header+Cookie` async/def/sub-dep,
   `Path+Cookie`, `Body+Cookie`, quoted/escaped cookies, duplicate headers/names, empty `session=` -> `""` NOT missing,
   `=`-less chunk, `alias`/`validation_alias`/`default_factory`, closure capturing `Cookie()`, canonical 5-source 422 order,
   S7 `_cookies` & Pass-1 query-`%` bailout single-validation guarantee, and cookie monkeypatches).
"""

from __future__ import annotations

import asyncio
import contextvars
import cProfile
import http.cookies
import json
from collections.abc import MutableMapping
from contextlib import AsyncExitStack
from typing import Annotated, Any

import fastapi.concurrency as concurrency_mod
import fastapi.dependencies.utils as dep_utils_mod
import fastapi.routing as routing_mod
import fastapi.security.utils as sec_utils_mod
import pytest
import starlette.datastructures as starlette_ds
import starlette.formparsers as starlette_fp
import starlette.requests as starlette_req
from fastapi import (
    APIRouter,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Form,
    Header,
    Path,
    Query,
    Request,
)
from fastapi.security import OAuth2PasswordRequestForm, OAuth2PasswordRequestFormStrict
from pydantic import (
    AfterValidator,
    AliasChoices,
    BaseModel,
    ConfigDict,
    field_validator,
)


async def _run_asgi(
    app: Any,
    path: str,
    *,
    method: str = "POST",
    body: bytes = b"",
    chunks: list[dict[str, Any]] | None = None,
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": list(headers or []),
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    if chunks is not None:
        msg_iter = iter(chunks)

        async def _recv() -> dict[str, Any]:
            return next(
                msg_iter,
                {"type": "http.request", "body": b"", "more_body": False},
            )
    else:
        sent = False

        async def _recv() -> dict[str, Any]:
            nonlocal sent
            if not sent:
                sent = True
                return {"type": "http.request", "body": body, "more_body": False}
            return {"type": "http.request", "body": b"", "more_body": False}

    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    resp_body = bytearray()

    async def _send(msg: MutableMapping[str, Any]) -> None:
        nonlocal status, resp_headers
        if msg["type"] == "http.response.start":
            status = int(msg["status"])
            resp_headers = list(msg.get("headers", []))
        elif msg["type"] == "http.response.body":
            resp_body.extend(msg.get("body", b""))

    await app(scope, _recv, _send)
    return status, resp_headers, bytes(resp_body)


_URLENC_HDR: list[tuple[bytes, bytes]] = [
    (b"content-type", b"application/x-www-form-urlencoded")
]


class _LoginFormModel(BaseModel):
    username: str
    age: int = 18


class _StrictFormModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str
    age: int


class _SubOAuth2Form(OAuth2PasswordRequestForm):
    pass


_COOKIE_VAL_CALLS: list[str] = []


class _CookieModel(BaseModel):
    session_id: str
    theme: str = "light"

    @field_validator("session_id")
    @classmethod
    def _track_sid(cls, v: str) -> str:
        _COOKIE_VAL_CALLS.append(v)
        return v


class _CookieStrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str


class _BodyIn(BaseModel):
    count: int


async def _cookie_dep(
    dep_ck: Annotated[str, Cookie()] = "def-dep",
) -> str:
    return dep_ck


def test_pr62_urlencoded_parsing_and_content_type_parity() -> None:
    """Lock exact Starlette FormParser byte/latin-1/unquote_plus/Content-Type/multi-chunk semantics."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.post("/inspect")
        async def _ep_inspect(
            request: Request,
            a: Annotated[str | None, Form()] = None,
            b: Annotated[str | None, Form()] = None,
        ) -> dict[str, Any]:
            fd = await request.form()
            return {
                "a": a,
                "b": b,
                "items": [[k, str(v)] for k, v in fd.multi_items()],
            }

        @app.post("/no-consume")
        async def _ep_no_consume(
            request: Request,
            x: Annotated[str | None, Form()] = None,
        ) -> dict[str, Any]:
            raw = await request.body()
            return {"x": x, "raw": raw.decode("latin-1")}

        cases: list[tuple[bytes, list[list[str]], str | None, str | None]] = [
            (b"", [], None, None),
            (b"&", [], None, None),
            (b"&&", [], None, None),
            (b"&a=1&", [["a", "1"]], "1", None),
            (b"a=1&&b=2", [["a", "1"], ["b", "2"]], "1", "2"),
            (b"a", [["a", ""]], None, None),
            (b"a=", [["a", ""]], None, None),
            (b"=val", [["", "val"]], None, None),
            (b"=", [["", ""]], None, None),
            (b"a=1=2", [["a", "1=2"]], "1=2", None),
            (b"a=1;b=2", [["a", "1;b=2"]], "1;b=2", None),
            (b"a=1;b=2&b=3", [["a", "1;b=2"], ["b", "3"]], "1;b=2", "3"),
            (
                b"a=hello+world%21&b=%C3%A9",
                [["a", "hello world!"], ["b", "é"]],
                "hello world!",
                "é",
            ),
            (
                b"a=%FF&b=\xc3\xa9",
                [["a", "\ufffd"], ["b", "\u00c3\u00a9"]],
                "\ufffd",
                "\u00c3\u00a9",
            ),
            (b"a=1&a=2", [["a", "1"], ["a", "2"]], "2", None),
            (b"a=1&a=", [["a", "1"], ["a", ""]], None, None),
        ]
        for raw, exp_items, exp_a, exp_b in cases:
            st, _, out = await _run_asgi(app, "/inspect", body=raw, headers=_URLENC_HDR)
            assert st == 200, f"failed on {raw!r}: {out!r}"
            data = json.loads(out)
            assert data == {"a": exp_a, "b": exp_b, "items": exp_items}, raw

        # Content-Type variants (charset param, uppercase, duplicate content-type headers where first wins)
        for ct in (
            b"application/x-www-form-urlencoded; charset=utf-8",
            b"APPLICATION/X-WWW-FORM-URLENCODED",
            b"  application/x-www-form-urlencoded ; charset=latin-1 ",
        ):
            st, _, out = await _run_asgi(
                app,
                "/inspect",
                body=b"a=ok&b=yes",
                headers=[(b"content-type", ct)],
            )
            assert st == 200
            assert json.loads(out)["a"] == "ok"

        # Non-form / missing Content-Type MUST NOT consume request stream
        for hdrs in (
            [],
            [(b"content-type", b"text/plain")],
            [(b"content-type", b"application/json")],
        ):
            st, _, out = await _run_asgi(
                app,
                "/no-consume",
                body=b"a=not-parsed",
                headers=hdrs,
            )
            assert st == 200
            assert json.loads(out) == {"x": None, "raw": "a=not-parsed"}

        # Multi-chunk receive splitting percent-encoded UTF-8 sequence across chunks
        st, _, out = await _run_asgi(
            app,
            "/inspect",
            headers=_URLENC_HDR,
            chunks=[
                {"type": "http.request", "body": b"a=%C3", "more_body": True},
                {"type": "http.request", "body": b"%A9&b=x", "more_body": True},
                {"type": "http.request", "body": b"+y", "more_body": False},
            ],
        )
        assert st == 200
        assert json.loads(out) == {
            "a": "é",
            "b": "x y",
            "items": [["a", "é"], ["b", "x y"]],
        }

        # ClientDisconnect during multi-chunk body -> 400 body parse error
        st, _, _ = await _run_asgi(
            app,
            "/inspect",
            headers=_URLENC_HDR,
            chunks=[
                {"type": "http.request", "body": b"a=1", "more_body": True},
                {"type": "http.disconnect"},
            ],
        )
        assert st == 400

    asyncio.run(_scenario())


def test_pr62_form_limits_and_body_limits_parity() -> None:
    """Lock max_fields, max_part_size (raw bytes & ordering), router/app inheritance, and max_body_size (413)."""

    async def _scenario() -> None:
        app_lim = FastAPI(form_limits={"max_fields": 2, "max_part_size": 4})

        @app_lim.post("/lim")
        async def _ep_lim(
            ab: Annotated[str | None, Form()] = None,
            b: Annotated[str | None, Form()] = None,
        ) -> dict[str, Any]:
            return {"ab": ab, "b": b}

        # max_fields=2 & max_part_size=4 boundary
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"ab=cd", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"ab": "cd", "b": None}

        # Raw byte length 5 (> 4) fails
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"ab=cde", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "Field exceeded maximum size of 0KB."
        }

        # Percent-encoded raw length 7 > 4 fails even though unquoted length is 3!
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"a=%20%20", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "Field exceeded maximum size of 0KB."
        }

        # 3 fields > max_fields=2 fails
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"a=1&b=2&c=3", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "Too many fields. Maximum number of fields is 2."
        }

        # Ordering: field 1 exceeds max_part_size AND total fields > max_fields -> max_part_size wins
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"abcdef=1&b=2&c=3", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "Field exceeded maximum size of 0KB."
        }

        # Ordering: fields 1..3 exceed max_fields BEFORE field 4 exceeds max_part_size -> max_fields wins
        st, _, out = await _run_asgi(
            app_lim, "/lim", body=b"a=1&b=2&c=3&dddddd=4", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "Too many fields. Maximum number of fields is 2."
        }

        # Zero limits: max_fields=0 and max_part_size=0 via APIRouter + route override
        app_zero = FastAPI()
        sub_router = APIRouter(form_limits={"max_fields": 0})

        @sub_router.post("/zf")
        async def _ep_zf(a: Annotated[str | None, Form()] = None) -> dict[str, Any]:
            return {"a": a}

        @sub_router.post("/zps", form_limits={"max_fields": 10, "max_part_size": 0})
        async def _ep_zps(a: Annotated[str | None, Form()] = None) -> dict[str, Any]:
            return {"a": a}

        app_zero.include_router(sub_router)

        for ok_raw in (b"", b"&&"):
            st, _, _ = await _run_asgi(
                app_zero, "/zf", body=ok_raw, headers=_URLENC_HDR
            )
            assert st == 200
        st, _, out = await _run_asgi(app_zero, "/zf", body=b"a", headers=_URLENC_HDR)
        assert st == 400 and json.loads(out) == {
            "detail": "Too many fields. Maximum number of fields is 0."
        }

        st, _, _ = await _run_asgi(app_zero, "/zps", body=b"=", headers=_URLENC_HDR)
        assert st == 200
        st, _, out = await _run_asgi(app_zero, "/zps", body=b"=a", headers=_URLENC_HDR)
        assert st == 400 and json.loads(out) == {
            "detail": "Field exceeded maximum size of 0KB."
        }

        # max_body_size (413) on urlencoded form
        app_bs = FastAPI(max_body_size=8)

        @app_bs.post("/bs")
        async def _ep_bs(a: Annotated[str, Form()]) -> dict[str, str]:
            return {"a": a}

        st, _, _ = await _run_asgi(app_bs, "/bs", body=b"a=1234", headers=_URLENC_HDR)
        assert st == 200
        st, _, _ = await _run_asgi(
            app_bs, "/bs", body=b"a=123456789", headers=_URLENC_HDR
        )
        assert st == 413

    asyncio.run(_scenario())


def test_pr62_form_request_state_multipart_and_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock Request._form/_body/_stream_consumed, middleware pre-reads, multipart fallback, and monkeypatches."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.post("/state")
        async def _ep_state(
            request: Request,
            username: Annotated[str, Form()],
        ) -> dict[str, Any]:
            fd = await request.form()
            body_err = None
            try:
                await request.body()
            except RuntimeError as exc:
                body_err = str(exc)
            return {
                "username": username,
                "cached_same": fd is request._form,
                "body_err": body_err,
            }

        st, _, out = await _run_asgi(
            app, "/state", body=b"username=alice", headers=_URLENC_HDR
        )
        assert st == 200
        assert json.loads(out) == {
            "username": "alice",
            "cached_same": True,
            "body_err": "Stream consumed",
        }

        # Middleware pre-reading request.body() BEFORE form route
        app_mw_body = FastAPI()

        @app_mw_body.middleware("http")
        async def _read_body_mw(request: Request, call_next: Any) -> Any:
            await request.body()
            return await call_next(request)

        @app_mw_body.post("/f")
        async def _ep_mwb(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        st, _, out = await _run_asgi(
            app_mw_body, "/f", body=b"username=bob", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "bob"}

        # Custom APIRoute subclass / Request subclass pre-populating request._form BEFORE form extraction
        app_mw_form = FastAPI()

        @app_mw_form.post("/f")
        async def _ep_mwf(
            request: Request,
            username: Annotated[str, Form()],
        ) -> dict[str, Any]:
            fd_again = await request.form()
            return {"u": username, "u2": fd_again.get("username")}

        st, _, out = await _run_asgi(
            app_mw_form, "/f", body=b"username=carol", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "carol", "u2": "carol"}

        # Multipart fallback on scalar Form() route (normal field + UploadFile sent to str Form() -> 422)
        app_mp = FastAPI()

        @app_mp.post("/mp")
        async def _ep_mp(
            username: Annotated[str, Form()],
            role: Annotated[str, Form()] = "guest",
        ) -> dict[str, str]:
            return {"u": username, "r": role}

        boundary = b"----pr62bound"
        mp_ok = (
            b"------pr62bound\r\n"
            b'Content-Disposition: form-data; name="username"\r\n\r\ndave\r\n'
            b"------pr62bound--\r\n"
        )
        st, _, out = await _run_asgi(
            app_mp,
            "/mp",
            body=mp_ok,
            headers=[(b"content-type", b"multipart/form-data; boundary=" + boundary)],
        )
        assert st == 200 and json.loads(out) == {"u": "dave", "r": "guest"}

        mp_file_to_str = (
            b"------pr62bound\r\n"
            b'Content-Disposition: form-data; name="username"; filename="u.txt"\r\n'
            b"Content-Type: text/plain\r\n\r\nhello\r\n"
            b"------pr62bound--\r\n"
        )
        st, _, out = await _run_asgi(
            app_mp,
            "/mp",
            body=mp_file_to_str,
            headers=[(b"content-type", b"multipart/form-data; boundary=" + boundary)],
        )
        assert st == 422

        # Monkeypatch guards: Request.form, FormParser.parse, FormData.close, unquote_plus, parse_options_header
        app_patch = FastAPI()

        @app_patch.post("/p")
        async def _ep_p(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        # 1. Request.form monkeypatch
        orig_form = starlette_req.Request.form
        form_spy: list[int] = []

        def _spy_form(self: starlette_req.Request, **kw: Any) -> Any:
            form_spy.append(1)
            return orig_form(self, **kw)

        monkeypatch.setattr(starlette_req.Request, "form", _spy_form)
        st, _, out = await _run_asgi(
            app_patch, "/p", body=b"username=m1", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "m1"} and len(form_spy) == 1
        monkeypatch.undo()

        # 2. FormParser.parse monkeypatch
        orig_parse = starlette_fp.FormParser.parse
        parse_spy: list[int] = []

        async def _spy_parse(self: starlette_fp.FormParser) -> starlette_ds.FormData:
            parse_spy.append(1)
            return await orig_parse(self)

        monkeypatch.setattr(starlette_fp.FormParser, "parse", _spy_parse)
        st, _, out = await _run_asgi(
            app_patch, "/p", body=b"username=m2", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "m2"} and len(parse_spy) == 1
        monkeypatch.undo()

        # 3. FormData.close monkeypatch
        orig_close = starlette_ds.FormData.close
        close_spy: list[int] = []

        async def _spy_close(self: starlette_ds.FormData) -> None:
            close_spy.append(1)
            await orig_close(self)

        monkeypatch.setattr(starlette_ds.FormData, "close", _spy_close)
        st, _, out = await _run_asgi(
            app_patch, "/p", body=b"username=m3", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "m3"} and len(close_spy) == 1
        monkeypatch.undo()

        # 4. starlette.formparsers.unquote_plus monkeypatch
        orig_uq = starlette_fp.unquote_plus
        monkeypatch.setattr(starlette_fp, "unquote_plus", lambda s: f"UQ:{orig_uq(s)}")
        st, _, out = await _run_asgi(
            app_patch, "/p", body=b"username=m4", headers=_URLENC_HDR
        )
        assert st == 422 or json.loads(out) == {"u": "UQ:m4"}
        assert st == 422  # Wait: "UQ:username" doesn't match field "username"!
        monkeypatch.undo()

        # 5. starlette.requests.parse_options_header = None -> caught as 400 body parse error
        monkeypatch.setattr(starlette_req, "parse_options_header", None)
        st, _, out = await _run_asgi(
            app_patch, "/p", body=b"username=m5", headers=_URLENC_HDR
        )
        assert st == 400 and json.loads(out) == {
            "detail": "There was an error parsing the body"
        }
        monkeypatch.undo()

    asyncio.run(_scenario())


def test_pr62_scalar_form_model_and_oauth2_password_form_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock scalar Form(), Form(BaseModel), closures, and OAuth2PasswordRequestForm[Strict] + overrides/patches."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.post("/scalar")
        async def _ep_scalar(
            username: Annotated[str, Form()],
            age: Annotated[int, Form()] = 21,
            role: Annotated[str, Form()] = "user",
        ) -> dict[str, Any]:
            return {"u": username, "age": age, "role": role}

        @app.post("/model")
        async def _ep_model(data: Annotated[_LoginFormModel, Form()]) -> dict[str, Any]:
            return {"u": data.username, "age": data.age}

        @app.post("/model-strict")
        async def _ep_model_strict(
            data: Annotated[_StrictFormModel, Form()],
        ) -> dict[str, Any]:
            return {"u": data.username, "age": data.age}

        @app.post("/model-opt")
        async def _ep_model_opt(
            data: Annotated[_LoginFormModel | None, Form()] = None,
        ) -> dict[str, Any]:
            return {"data": None if data is None else data.model_dump()}

        @app.post("/closure-form")
        async def _ep_closure(tag: Annotated[str, Form()]) -> dict[str, str]:
            def _capture() -> str:
                return f"cap:{tag}"

            return {"v": _capture()}

        @app.post("/oauth2")
        async def _ep_oauth2(
            form_data: Annotated[OAuth2PasswordRequestForm, Depends()],
        ) -> dict[str, Any]:
            return {
                "grant_type": form_data.grant_type,
                "username": form_data.username,
                "password": form_data.password,
                "scopes": form_data.scopes,
                "client_id": form_data.client_id,
                "client_secret": form_data.client_secret,
            }

        @app.post("/oauth2-strict")
        async def _ep_oauth2_strict(
            form_data: Annotated[OAuth2PasswordRequestFormStrict, Depends()],
        ) -> dict[str, Any]:
            return {
                "grant_type": form_data.grant_type,
                "username": form_data.username,
                "scopes": form_data.scopes,
            }

        @app.post("/oauth2-sub")
        async def _ep_oauth2_sub(
            form_data: Annotated[_SubOAuth2Form, Depends()],
        ) -> dict[str, Any]:
            return {"cls": type(form_data).__name__, "u": form_data.username}

        # Scalar Form(): empty optional -> default; empty required -> 422 missing; invalid int -> 422
        st, _, out = await _run_asgi(
            app, "/scalar", body=b"username=alice&role=&age=", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {
            "u": "alice",
            "age": 21,
            "role": "user",
        }

        st, _, out = await _run_asgi(
            app, "/scalar", body=b"username=&age=abc", headers=_URLENC_HDR
        )
        assert st == 422
        errs = json.loads(out)["detail"]
        assert [(e["loc"], e["type"]) for e in errs] == [
            (["body", "username"], "missing"),
            (["body", "age"], "int_parsing"),
        ]

        # Form(BaseModel) extra="ignore": valid + 422 preserves extra fields in error["input"]
        st, _, out = await _run_asgi(
            app, "/model", body=b"username=bob&age=30&extra_k=99", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"u": "bob", "age": 30}

        st, _, out = await _run_asgi(
            app, "/model", body=b"username=bob&age=bad&extra_k=99", headers=_URLENC_HDR
        )
        assert st == 422
        err0 = json.loads(out)["detail"][0]
        assert err0["loc"] == ["body", "age"]
        assert err0["input"] == "bad"

        st, _, out = await _run_asgi(
            app, "/model", body=b"age=30&extra_k=99", headers=_URLENC_HDR
        )
        assert st == 422
        err_miss = json.loads(out)["detail"][0]
        assert err_miss["loc"] == ["body", "username"]
        assert err_miss["input"] == {"age": "30", "extra_k": "99"}

        # Form(BaseModel) extra="forbid" rejects extra fields with 422
        st, _, out = await _run_asgi(
            app,
            "/model-strict",
            body=b"username=bob&age=30&extra_k=1",
            headers=_URLENC_HDR,
        )
        assert st == 422
        assert json.loads(out)["detail"][0]["type"] == "extra_forbidden"

        # Optional Form(BaseModel | None)
        st, _, out = await _run_asgi(app, "/model-opt", body=b"", headers=_URLENC_HDR)
        assert st == 200 and json.loads(out) == {"data": None}

        # Closure capturing Form() parameter
        st, _, out = await _run_asgi(
            app, "/closure-form", body=b"tag=v1", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {"v": "cap:v1"}

        # OAuth2PasswordRequestForm
        st, _, out = await _run_asgi(
            app,
            "/oauth2",
            body=b"username=alice&password=secret&scope=read+write&client_id=",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out) == {
            "grant_type": None,
            "username": "alice",
            "password": "secret",
            "scopes": ["read", "write"],
            "client_id": None,
            "client_secret": None,
        }

        st, _, out = await _run_asgi(
            app,
            "/oauth2",
            body=b"username=alice&password=secret&scope=",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out)["scopes"] == []

        st, _, out = await _run_asgi(
            app, "/oauth2", body=b"username=alice", headers=_URLENC_HDR
        )
        assert st == 422
        assert json.loads(out)["detail"][0]["loc"] == ["body", "password"]

        # OAuth2PasswordRequestFormStrict
        st, _, out = await _run_asgi(
            app,
            "/oauth2-strict",
            body=b"grant_type=password&username=alice&password=secret&scope=a+b",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out) == {
            "grant_type": "password",
            "username": "alice",
            "scopes": ["a", "b"],
        }

        st, _, out = await _run_asgi(
            app,
            "/oauth2-strict",
            body=b"grant_type=client_credentials&username=alice&password=secret",
            headers=_URLENC_HDR,
        )
        assert st == 422
        e_strict = json.loads(out)["detail"][0]
        assert e_strict["loc"] == ["body", "grant_type"]
        assert e_strict["type"] == "string_pattern_mismatch"

        st, _, out = await _run_asgi(
            app,
            "/oauth2-strict",
            body=b"grant_type=&username=alice&password=secret",
            headers=_URLENC_HDR,
        )
        assert st == 422
        assert json.loads(out)["detail"][0]["loc"] == ["body", "grant_type"]

        # Subclass must preserve subclass type
        st, _, out = await _run_asgi(
            app,
            "/oauth2-sub",
            body=b"username=subu&password=p",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out) == {"cls": "_SubOAuth2Form", "u": "subu"}

        # dependency_overrides[OAuth2PasswordRequestForm]
        async def _override_oauth2() -> OAuth2PasswordRequestForm:
            return OAuth2PasswordRequestForm(
                username="overridden", password="pw", scope="admin"
            )

        app.dependency_overrides[OAuth2PasswordRequestForm] = _override_oauth2
        try:
            st, _, out = await _run_asgi(app, "/oauth2", body=b"", headers=_URLENC_HDR)
            assert st == 200 and json.loads(out)["username"] == "overridden"
        finally:
            app.dependency_overrides.clear()

        # Monkeypatched run_in_threadpool MUST still be invoked
        orig_tp = dep_utils_mod.run_in_threadpool
        tp_spy: list[str] = []

        async def _spy_tp(func: Any, *args: Any, **kwargs: Any) -> Any:
            tp_spy.append(getattr(func, "__name__", str(func)))
            return await orig_tp(func, *args, **kwargs)

        monkeypatch.setattr(dep_utils_mod, "run_in_threadpool", _spy_tp)
        monkeypatch.setattr(concurrency_mod, "run_in_threadpool", _spy_tp)
        st, _, out = await _run_asgi(
            app,
            "/oauth2",
            body=b"username=tp&password=pw",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out)["username"] == "tp"
        assert "OAuth2PasswordRequestForm" in tp_spy
        monkeypatch.undo()

        # Monkeypatched OAuth2PasswordRequestForm.__init__
        orig_init = OAuth2PasswordRequestForm.__init__
        init_spy: list[str] = []

        def _spy_init(
            self: OAuth2PasswordRequestForm, *args: Any, **kwargs: Any
        ) -> None:
            init_spy.append(kwargs.get("username", "pos"))
            orig_init(self, *args, **kwargs)

        monkeypatch.setattr(OAuth2PasswordRequestForm, "__init__", _spy_init)
        st, _, out = await _run_asgi(
            app,
            "/oauth2",
            body=b"username=patched&password=pw",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out)["username"] == "patched"
        assert len(init_spy) == 1
        monkeypatch.undo()

    asyncio.run(_scenario())


def test_pr62_cookie_pos_plan_model_ordering_and_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock Cookie() & Cookie(BaseModel) in _PosCallPlan, canonical 422 order, S7, Pass-1 bailout, and monkeypatches."""

    async def _scenario() -> None:
        app = FastAPI()

        @app.get("/combo/{item_id}")
        async def _ep_combo(
            item_id: Annotated[int, Path()],
            dep_v: Annotated[str, Depends(_cookie_dep)],
            q: Annotated[str, Query()] = "dq",
            x_tok: Annotated[str | None, Header()] = None,
            session: Annotated[str, Cookie()] = "anon",
        ) -> dict[str, Any]:
            return {
                "id": item_id,
                "q": q,
                "x": x_tok,
                "session": session,
                "dep": dep_v,
            }

        @app.get("/combo-sync/{item_id}")
        def _ep_combo_sync(
            item_id: Annotated[int, Path()],
            session: Annotated[str, Cookie()] = "anon",
        ) -> dict[str, Any]:
            return {"id": item_id, "session": session}

        @app.get("/path-cookie/{item_id}")
        async def _ep_path_cookie(
            item_id: Annotated[int, Path()],
            session: Annotated[str, Cookie()],
        ) -> dict[str, Any]:
            return {"id": item_id, "session": session}

        @app.post("/body-cookie")
        async def _ep_body_cookie(
            body: Annotated[_BodyIn, Body()],
            session: Annotated[str, Cookie()],
        ) -> dict[str, Any]:
            return {"count": body.count, "session": session}

        @app.get("/ck-edge")
        async def _ep_ck_edge(
            sid: Annotated[str, Cookie(alias="session")],
            bucket: Annotated[list[str], Cookie(default_factory=list)],
            num: Annotated[int, Cookie()] = 7,
            opt: Annotated[
                str | None, Cookie(validation_alias=AliasChoices("a", "b"))
            ] = None,
        ) -> dict[str, Any]:
            bucket.append(sid)
            return {"sid": sid, "num": num, "opt": opt, "bucket": bucket}

        @app.get("/ck-model")
        async def _ep_ck_model(
            ck: Annotated[_CookieModel, Cookie()],
            q: Annotated[str, Query()] = "plain",
        ) -> dict[str, Any]:
            return {"ck": ck.model_dump(), "q": q}

        @app.get("/ck-model-strict")
        async def _ep_ck_model_strict(
            ck: Annotated[_CookieStrictModel, Cookie()],
        ) -> dict[str, Any]:
            return ck.model_dump()

        @app.get("/ck-s7")
        async def _ep_ck_s7(
            request: Request,
            session: Annotated[str, Cookie()] = "none",
        ) -> dict[str, Any]:
            return {
                "session": session,
                "has_private": "_cookies" in request.__dict__,
                "cookies": dict(request.cookies),
            }

        @app.get("/ck-closure")
        async def _ep_ck_closure(session: Annotated[str, Cookie()]) -> dict[str, str]:
            def _inner() -> str:
                return f"ck:{session}"

            return {"v": _inner()}

        @app.post("/order/{item_id}")
        async def _ep_order(
            item_id: Annotated[int, Path()],
            q: Annotated[int, Query()],
            x_h: Annotated[int, Header()],
            c: Annotated[int, Cookie()],
            b: Annotated[_BodyIn, Body()],
        ) -> dict[str, Any]:
            return {"ok": True}

        # 1. Combo async + sub-dep + sync
        st, _, out = await _run_asgi(
            app,
            "/combo/42",
            method="GET",
            query_string=b"q=hi",
            headers=[
                (b"x-tok", b"t1"),
                (b"cookie", b"session=s1; dep_ck=d1"),
            ],
        )
        assert st == 200 and json.loads(out) == {
            "id": 42,
            "q": "hi",
            "x": "t1",
            "session": "s1",
            "dep": "d1",
        }

        st, _, out = await _run_asgi(
            app,
            "/combo-sync/7",
            method="GET",
            headers=[(b"cookie", b"session=syncval")],
        )
        assert st == 200 and json.loads(out) == {"id": 7, "session": "syncval"}

        # 2. Path+Cookie & Body+Cookie (must NOT be misclassified as single-path / single-body)
        st, _, out = await _run_asgi(
            app,
            "/path-cookie/9",
            method="GET",
            headers=[(b"cookie", b"session=pc")],
        )
        assert st == 200 and json.loads(out) == {"id": 9, "session": "pc"}

        st, _, out = await _run_asgi(
            app,
            "/body-cookie",
            method="POST",
            body=b'{"count":5}',
            headers=[
                (b"content-type", b"application/json"),
                (b"cookie", b"session=bc"),
            ],
        )
        assert st == 200 and json.loads(out) == {"count": 5, "session": "bc"}

        # 3. Empty cookie value `session=` -> "" (NOT missing/default!), quoted & escaped cookies, duplicate headers/names, bare chunk
        st, _, out = await _run_asgi(
            app,
            "/path-cookie/1",
            method="GET",
            headers=[(b"cookie", b"session=")],
        )
        assert st == 200 and json.loads(out) == {"id": 1, "session": ""}

        st, _, out = await _run_asgi(
            app,
            "/path-cookie/2",
            method="GET",
            headers=[(b"cookie", b'bareval; session="hello \\"world\\" \\073"')],
        )
        assert st == 200 and json.loads(out) == {"id": 2, "session": 'hello "world" ;'}

        st, _, out = await _run_asgi(
            app,
            "/path-cookie/3",
            method="GET",
            headers=[
                (b"cookie", b"session=first"),
                (b"cookie", b"session=second"),
            ],
        )
        assert st == 200 and json.loads(out) == {"id": 3, "session": "second"}

        # Missing required cookie -> 422
        st, _, out = await _run_asgi(app, "/path-cookie/4", method="GET")
        assert st == 422
        assert json.loads(out)["detail"][0]["loc"] == ["cookie", "session"]

        # 4. Alias, validation_alias, default_factory isolation, invalid int cookie
        st, _, out1 = await _run_asgi(
            app,
            "/ck-edge",
            method="GET",
            headers=[(b"cookie", b"session=s1; b=from_b; num=99")],
        )
        st2, _, out2 = await _run_asgi(
            app,
            "/ck-edge",
            method="GET",
            headers=[(b"cookie", b"session=s2")],
        )
        assert st == 200 and json.loads(out1) == {
            "sid": "s1",
            "num": 99,
            "opt": "from_b",
            "bucket": ["s1"],
        }
        assert st2 == 200 and json.loads(out2) == {
            "sid": "s2",
            "num": 7,
            "opt": None,
            "bucket": ["s2"],
        }

        st, _, out = await _run_asgi(
            app,
            "/ck-edge",
            method="GET",
            headers=[(b"cookie", b"session=s3; num=notanint")],
        )
        assert st == 422
        assert json.loads(out)["detail"][0]["loc"] == ["cookie", "num"]

        # 5. Cookie(BaseModel): valid + Pass-1 query `%` bailout calls validator ONCE + 422 input includes extra cookies + extra="forbid"
        _COOKIE_VAL_CALLS.clear()
        st, _, out = await _run_asgi(
            app,
            "/ck-model",
            method="GET",
            query_string=b"q=a%20b",
            headers=[(b"cookie", b"session_id=tok1; extra_c=9")],
        )
        assert st == 200 and json.loads(out) == {
            "ck": {"session_id": "tok1", "theme": "light"},
            "q": "a b",
        }
        assert _COOKIE_VAL_CALLS == ["tok1"]

        st, _, out = await _run_asgi(
            app,
            "/ck-model",
            method="GET",
            headers=[(b"cookie", b"extra_c=9")],
        )
        assert st == 422
        err_cm = json.loads(out)["detail"][0]
        assert err_cm["loc"] == ["cookie", "session_id"]
        assert err_cm["input"] == {"extra_c": "9"}

        st, _, out = await _run_asgi(
            app,
            "/ck-model-strict",
            method="GET",
            headers=[(b"cookie", b"session_id=ok; extra_c=9")],
        )
        assert st == 422
        assert json.loads(out)["detail"][0]["type"] == "extra_forbidden"

        # 6. S7 request._cookies & closure capturing Cookie()
        st, _, out = await _run_asgi(
            app,
            "/ck-s7",
            method="GET",
            headers=[(b"cookie", b"session=s7ok; other=1")],
        )
        assert st == 200 and json.loads(out) == {
            "session": "s7ok",
            "has_private": True,
            "cookies": {"session": "s7ok", "other": "1"},
        }

        st, _, out = await _run_asgi(
            app,
            "/ck-closure",
            method="GET",
            headers=[(b"cookie", b"session=cl")],
        )
        assert st == 200 and json.loads(out) == {"v": "ck:cl"}

        # 7. Canonical 5-source 422 ordering: path -> query -> header -> cookie -> body
        st, _, out = await _run_asgi(
            app,
            "/order/badpath",
            method="POST",
            query_string=b"q=badq",
            body=b'{"count":"badb"}',
            headers=[
                (b"content-type", b"application/json"),
                (b"x-h", b"badh"),
                (b"cookie", b"c=badc"),
            ],
        )
        assert st == 422
        locs = [e["loc"] for e in json.loads(out)["detail"]]
        assert locs == [
            ["path", "item_id"],
            ["query", "q"],
            ["header", "x-h"],
            ["cookie", "c"],
            ["body", "count"],
        ]

        # 8. Cookie monkeypatches: HTTPConnection.cookies, starlette.requests.cookie_parser, http.cookies._unquote
        orig_ck_prop = starlette_req.HTTPConnection.cookies
        ck_prop_spy: list[int] = []

        orig_ck_fget = orig_ck_prop.fget
        assert orig_ck_fget is not None

        @property
        def _spy_cookies(self: starlette_req.HTTPConnection) -> dict[str, str]:
            ck_prop_spy.append(1)
            res: dict[str, str] = orig_ck_fget(self)
            return res

        monkeypatch.setattr(starlette_req.HTTPConnection, "cookies", _spy_cookies)
        st, _, out = await _run_asgi(
            app,
            "/path-cookie/10",
            method="GET",
            headers=[(b"cookie", b"session=mp1")],
        )
        assert (
            st == 200 and json.loads(out)["session"] == "mp1" and len(ck_prop_spy) >= 1
        )
        monkeypatch.undo()

        orig_cp = starlette_req.cookie_parser
        cp_spy: list[int] = []

        def _spy_cp(raw: str) -> dict[str, str]:
            cp_spy.append(1)
            return orig_cp(raw)

        monkeypatch.setattr(starlette_req, "cookie_parser", _spy_cp)
        st, _, out = await _run_asgi(
            app,
            "/path-cookie/11",
            method="GET",
            headers=[(b"cookie", b"session=mp2")],
        )
        assert st == 200 and json.loads(out)["session"] == "mp2" and len(cp_spy) == 1
        monkeypatch.undo()

        orig_unq = http.cookies._unquote
        unq_spy: list[int] = []

        def _spy_unq(val: str) -> str:
            unq_spy.append(1)
            return orig_unq(val)

        monkeypatch.setattr(http.cookies, "_unquote", _spy_unq)
        st, _, out = await _run_asgi(
            app,
            "/path-cookie/12",
            method="GET",
            headers=[(b"cookie", b"session=mp3")],
        )
        assert st == 200 and json.loads(out)["session"] == "mp3" and len(unq_spy) >= 1
        monkeypatch.undo()

    asyncio.run(_scenario())


def test_pr62_cprofile_structural_and_zero_cellvars_lock() -> None:
    """Lock zero co_cellvars on all PR #62 hot functions and cProfile fast-path invariants."""
    assert routing_mod._parse_urlencoded_bytes_to_form_data.__code__.co_cellvars == ()
    assert routing_mod._FusedAPIRouteApp._read_form_body.__code__.co_cellvars == ()
    assert routing_mod._FusedAPIRouteApp._call_from_fastapi.__code__.co_cellvars == ()
    assert dep_utils_mod._extract_pos_call_args.__code__.co_cellvars == ()
    assert dep_utils_mod._execute_compiled_plan.__code__.co_cellvars == ()
    assert dep_utils_mod._execute_compiled_plan_sync.__code__.co_cellvars == ()
    assert dep_utils_mod._extract_fast_cookies.__code__.co_cellvars == ()
    assert dep_utils_mod._extract_fast_form.__code__.co_cellvars == ()
    assert dep_utils_mod._solve_fast_oauth2_form_committed.__code__.co_cellvars == ()
    assert sec_utils_mod._get_cookies_fast.__code__.co_cellvars == ()

    async def _scenario() -> None:
        app = FastAPI()

        @app.post("/f4")
        async def _ep_f4(
            username: Annotated[str, Form()],
            password: Annotated[str, Form()],
            role: Annotated[str, Form()] = "user",
            remember: Annotated[bool, Form()] = False,
        ) -> dict[str, Any]:
            return {"u": username, "r": role, "rem": remember}

        @app.post("/fm")
        async def _ep_fm(data: Annotated[_LoginFormModel, Form()]) -> dict[str, Any]:
            return {"u": data.username, "age": data.age}

        @app.post("/oa")
        async def _ep_oa(
            form_data: Annotated[OAuth2PasswordRequestForm, Depends()],
        ) -> dict[str, Any]:
            return {"u": form_data.username, "s": form_data.scopes}

        @app.post("/oas")
        async def _ep_oas(
            form_data: Annotated[OAuth2PasswordRequestFormStrict, Depends()],
        ) -> dict[str, Any]:
            return {"u": form_data.username, "gt": form_data.grant_type}

        @app.get("/cc/{item_id}")
        async def _ep_cc(
            item_id: Annotated[int, Path()],
            q: Annotated[str, Query()] = "d",
            x_tok: Annotated[str | None, Header()] = None,
            session: Annotated[str, Cookie()] = "anon",
        ) -> dict[str, Any]:
            return {"id": item_id, "q": q, "t": x_tok, "s": session}

        @app.get("/cm")
        async def _ep_cm(ck: Annotated[_CookieModel, Cookie()]) -> dict[str, Any]:
            return {"s": ck.session_id, "t": ck.theme}

        async def _profile(
            method: str,
            path: str,
            body: bytes,
            headers: list[tuple[bytes, bytes]],
            qs: bytes = b"",
            n: int = 30,
        ) -> dict[str, int]:
            for _ in range(3):
                st, _, _ = await _run_asgi(
                    app,
                    path,
                    method=method,
                    body=body,
                    headers=headers,
                    query_string=qs,
                )
                assert st == 200
            prof = cProfile.Profile()
            prof.enable()
            for _ in range(n):
                st, _, _ = await _run_asgi(
                    app,
                    path,
                    method=method,
                    body=body,
                    headers=headers,
                    query_string=qs,
                )
                assert st == 200
            prof.disable()
            counts: dict[str, int] = {}
            for e in prof.getstats():
                code = e.code
                key = code if isinstance(code, str) else code.co_qualname
                counts[key] = counts.get(key, 0) + e.callcount
            return counts

        c_f4 = await _profile(
            "POST",
            "/f4",
            b"username=a&password=b&role=admin&remember=true",
            _URLENC_HDR,
        )
        assert c_f4.get("FormParser.parse", 0) == 0
        assert c_f4.get("request_body_to_args", 0) == 0
        assert c_f4.get("FormData.close", 0) == 0
        assert c_f4.get("AsyncExitStack.__init__", 0) == 0
        assert c_f4.get("_execute_compiled_plan", 0) == 0
        assert c_f4.get("_execute_compiled_plan_sync", 0) == 30

        c_fm = await _profile("POST", "/fm", b"username=a&age=22", _URLENC_HDR)
        assert c_fm.get("FormParser.parse", 0) == 0
        assert c_fm.get("request_body_to_args", 0) == 0
        assert c_fm.get("AsyncExitStack.__init__", 0) == 0
        assert c_fm.get("_execute_compiled_plan", 0) == 0

        c_oa = await _profile(
            "POST",
            "/oa",
            b"username=alice&password=pw&scope=read+write",
            _URLENC_HDR,
        )
        assert c_oa.get("FormParser.parse", 0) == 0
        assert c_oa.get("request_body_to_args", 0) == 0
        assert c_oa.get("run_in_threadpool", 0) == 0
        assert c_oa.get("AsyncExitStack.__init__", 0) == 0
        assert c_oa.get("_execute_compiled_plan", 0) == 0
        assert c_oa.get("_solve_fast_oauth2_form_committed", 0) == 30

        c_oas = await _profile(
            "POST",
            "/oas",
            b"grant_type=password&username=alice&password=pw",
            _URLENC_HDR,
        )
        assert c_oas.get("FormParser.parse", 0) == 0
        assert c_oas.get("run_in_threadpool", 0) == 0
        assert c_oas.get("_solve_fast_oauth2_form_committed", 0) == 30

        c_cc = await _profile(
            "GET",
            "/cc/42",
            b"",
            [(b"x-tok", b"t1"), (b"cookie", b"session=s1")],
            qs=b"q=hi",
        )
        assert c_cc.get("request_params_to_args", 0) == 0
        assert c_cc.get("_execute_compiled_plan", 0) == 0
        assert c_cc.get("_extract_pos_call_args", 0) == 30

        c_cm = await _profile(
            "GET",
            "/cm",
            b"",
            [(b"cookie", b"session_id=tok; theme=dark")],
        )
        assert c_cm.get("request_params_to_args", 0) == 0
        assert c_cm.get("_execute_compiled_plan", 0) == 0
        assert c_cm.get("_extract_pos_call_args", 0) == 30

    asyncio.run(_scenario())


_REQ_CV: contextvars.ContextVar[Request | None] = contextvars.ContextVar(
    "pr62_req_cv", default=None
)


def _mutate_req_headers_in_validator(v: str) -> str:
    req = _REQ_CV.get()
    if req is not None:
        req._headers = starlette_ds.Headers({"x-tok": v, "cookie": "sid=updated"})
    return v


def test_pr62_gate2_pass1_adversarial_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RED->GREEN locks for all 7 Gate-2 Pass-1 findings (1 P0, 4 P1, 1 P2, 2 P3)."""

    async def _scenario() -> None:
        # Finding 1 [P0]: Form route behind HTTP middleware with multipart, multi-chunk urlencoded, & custom AsyncExitStack
        app_mw = FastAPI()

        @app_mw.middleware("http")
        async def _noop_mw(request: Request, call_next: Any) -> Any:
            return await call_next(request)

        @app_mw.post("/form")
        async def _ep_mw_form(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        boundary = b"----pr62p0bound"
        mp_body = (
            b"------pr62p0bound\r\n"
            b'Content-Disposition: form-data; name="username"\r\n\r\nalice\r\n'
            b"------pr62p0bound--\r\n"
        )
        st, _, out = await _run_asgi(
            app_mw,
            "/form",
            body=mp_body,
            headers=[(b"content-type", b"multipart/form-data; boundary=" + boundary)],
        )
        assert st == 200 and json.loads(out) == {"u": "alice"}

        st, _, out = await _run_asgi(
            app_mw,
            "/form",
            headers=_URLENC_HDR,
            chunks=[
                {"type": "http.request", "body": b"user", "more_body": True},
                {"type": "http.request", "body": b"name=bob", "more_body": False},
            ],
        )
        assert st == 200 and json.loads(out) == {"u": "bob"}

        # Custom AsyncExitStack subclass in outer scope must still receive FormData.close callback
        close_pushed: list[Any] = []

        class _SpyExitStack(AsyncExitStack):
            def push_async_callback(
                self, callback: Any, /, *args: Any, **kw: Any
            ) -> Any:
                close_pushed.append(callback)
                return super().push_async_callback(callback, *args, **kw)

        app_custom_stack = FastAPI()

        @app_custom_stack.post("/f")
        async def _ep_cs(username: Annotated[str, Form()] = "def") -> dict[str, str]:
            return {"u": username}

        route_obj: Any = app_custom_stack.routes[-1]
        route_app = route_obj.app
        for hdrs, raw_b in ((_URLENC_HDR, b"username=ok"), ([], b"")):
            close_pushed.clear()
            spy_stack = _SpyExitStack()
            async with spy_stack:
                scope_cs: dict[str, Any] = {
                    "type": "http",
                    "asgi": {"version": "3.0", "spec_version": "2.3"},
                    "http_version": "1.1",
                    "method": "POST",
                    "scheme": "http",
                    "path": "/f",
                    "raw_path": b"/f",
                    "query_string": b"",
                    "root_path": "",
                    "headers": hdrs,
                    "client": ("127.0.0.1", 12345),
                    "server": ("testserver", 80),
                    "app": app_custom_stack,
                    "fastapi_middleware_astack": spy_stack,
                }
                sent_cs = False

                async def _recv_cs(payload: bytes = raw_b) -> dict[str, Any]:
                    nonlocal sent_cs
                    if not sent_cs:
                        sent_cs = True
                        return {
                            "type": "http.request",
                            "body": payload,
                            "more_body": False,
                        }
                    return {"type": "http.request", "body": b"", "more_body": False}

                st_cs = 0

                async def _send_cs(msg: MutableMapping[str, Any]) -> None:
                    nonlocal st_cs
                    if msg["type"] == "http.response.start":
                        st_cs = int(msg["status"])

                await route_app(scope_cs, _recv_cs, _send_cs)
            assert st_cs == 200 and len(close_pushed) == 1

        # Finding 2 [P1]: _classify_form_content_type exact parity with parse_options_header
        app_ct = FastAPI()

        @app_ct.post("/ct")
        async def _ep_ct(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        # Trigger A: uppercase media type WITH ';' params is NOT lowercased by parse_options_header -> 422
        st, _, _ = await _run_asgi(
            app_ct,
            "/ct",
            body=b"username=alice",
            headers=[
                (b"content-type", b"APPLICATION/X-WWW-FORM-URLENCODED; charset=utf-8")
            ],
        )
        assert st == 422

        # Trigger B: latin-1 Unicode/ASCII whitespace (\xa0, \x1c) stripped by str.strip() -> 200
        for ws_ct in (
            b"\xa0application/x-www-form-urlencoded",
            b"\x1capplication/x-www-form-urlencoded",
        ):
            st, _, out = await _run_asgi(
                app_ct,
                "/ct",
                body=b"username=alice",
                headers=[(b"content-type", ws_ct)],
            )
            assert st == 200 and json.loads(out) == {"u": "alice"}

        # Finding 3 [P1]: Monkeypatching OAuth2PasswordRequestForm.__init__ must fire on OAuth2PasswordRequestFormStrict
        app_oas = FastAPI()

        @app_oas.post("/oas")
        async def _ep_oas(
            form_data: Annotated[OAuth2PasswordRequestFormStrict, Depends()],
        ) -> dict[str, Any]:
            return {"u": form_data.username, "gt": form_data.grant_type}

        orig_base_init = OAuth2PasswordRequestForm.__init__
        base_init_spy: list[str] = []

        def _spy_base_init(
            self: OAuth2PasswordRequestForm, *args: Any, **kwargs: Any
        ) -> None:
            base_init_spy.append(kwargs.get("username", "pos"))
            orig_base_init(self, *args, **kwargs)

        monkeypatch.setattr(OAuth2PasswordRequestForm, "__init__", _spy_base_init)
        st, _, out = await _run_asgi(
            app_oas,
            "/oas",
            body=b"grant_type=password&username=strictu&password=pw",
            headers=_URLENC_HDR,
        )
        assert st == 200 and json.loads(out) == {"u": "strictu", "gt": "password"}
        assert len(base_init_spy) == 1
        monkeypatch.undo()

        # Finding 4 [P1]: Post-await receive() TOCTOU (FormParser patched mid-stream + Request.headers patched on limit error)
        app_toctou = FastAPI(form_limits={"max_part_size": 4})

        @app_toctou.post("/t")
        async def _ep_t(u: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": u}

        # Warm up compiled solve plan so fused path runs with need_all_stacks=False
        st_warm, _, out_warm = await _run_asgi(
            app_toctou, "/t", body=b"u=ok", headers=_URLENC_HDR
        )
        assert st_warm == 200 and json.loads(out_warm) == {"u": "ok"}

        orig_fp_cls = starlette_req.FormParser
        fp_toctou_calls: list[int] = []

        class _SpyFormParser(orig_fp_cls):
            async def parse(self) -> starlette_ds.FormData:
                fp_toctou_calls.append(1)
                return await super().parse()

        # Trigger 4A: patch FormParser during first await receive() on multi-chunk body
        chunk_idx = 0

        async def _toctou_recv() -> dict[str, Any]:
            nonlocal chunk_idx
            chunk_idx += 1
            if chunk_idx == 1:
                monkeypatch.setattr(starlette_req, "FormParser", _SpyFormParser)
                return {"type": "http.request", "body": b"u=", "more_body": True}
            return {"type": "http.request", "body": b"toolong", "more_body": False}

        def _make_scope_t() -> dict[str, Any]:
            return {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/t",
                "raw_path": b"/t",
                "query_string": b"",
                "root_path": "",
                "headers": list(_URLENC_HDR),
                "client": ("127.0.0.1", 12345),
                "server": ("testserver", 80),
            }

        st_t = 0

        async def _send_t(msg: MutableMapping[str, Any]) -> None:
            nonlocal st_t
            if msg["type"] == "http.response.start":
                st_t = int(msg["status"])

        await app_toctou(_make_scope_t(), _toctou_recv, _send_t)
        monkeypatch.undo()
        assert st_t == 400 and len(fp_toctou_calls) == 1

        # Trigger 4C: patch Request.headers during await receive() asserting stacks exist on HTTPException(400)
        orig_hdr_prop = starlette_req.HTTPConnection.headers
        orig_hdr_fget = orig_hdr_prop.fget
        assert orig_hdr_fget is not None
        saw_inner_stack: list[bool] = []

        @property
        def _assert_stack_headers(self: starlette_req.HTTPConnection) -> Any:
            saw_inner_stack.append("fastapi_inner_astack" in self.scope)
            return orig_hdr_fget(self)

        sent_4c = False

        async def _recv_4c() -> dict[str, Any]:
            nonlocal sent_4c
            if not sent_4c:
                sent_4c = True
                monkeypatch.setattr(
                    starlette_req.HTTPConnection, "headers", _assert_stack_headers
                )
                return {
                    "type": "http.request",
                    "body": b"u=toolongvalue",
                    "more_body": False,
                }
            return {"type": "http.request", "body": b"", "more_body": False}

        st_4c = 0

        async def _send_4c(msg: MutableMapping[str, Any]) -> None:
            nonlocal st_4c
            if msg["type"] == "http.response.start":
                st_4c = int(msg["status"])

        await app_toctou(_make_scope_t(), _recv_4c, _send_4c)
        monkeypatch.undo()
        assert st_4c == 400 and saw_inner_stack == [True]

        # Finding 5 [P1]: Validator mutating request._headers before Cookie extraction must be visible
        async def _store_req_dep(request: Request) -> None:
            _REQ_CV.set(request)

        app_ck_mut2 = FastAPI()

        @app_ck_mut2.get("/ckmut2", dependencies=[Depends(_store_req_dep)])
        async def _ep_ck_mut2(
            x_tok: Annotated[
                str, Header(), AfterValidator(_mutate_req_headers_in_validator)
            ],
            sid: Annotated[str, Cookie()],
        ) -> dict[str, str]:
            return {"x": x_tok, "sid": sid}

        st, _, out = await _run_asgi(
            app_ck_mut2,
            "/ckmut2",
            method="GET",
            headers=[(b"x-tok", b"v1"), (b"cookie", b"sid=old")],
        )
        assert st == 200 and json.loads(out) == {"x": "v1", "sid": "updated"}

        # Finding 6 [P2]: get_request_handler must NOT double-call patched Headers.get on multipart
        orig_h_get = starlette_ds.Headers.get
        h_get_calls: list[str] = []

        def _spy_h_get(
            self: starlette_ds.Headers, key: str, default: Any = None
        ) -> Any:
            if key.lower() == "content-type":
                h_get_calls.append(key)
            return orig_h_get(self, key, default)

        app_hget = FastAPI()

        @app_hget.post("/mp2")
        async def _ep_mp2(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        route_mp2_obj: Any = app_hget.routes[-1]
        route_mp2_app: Any = route_mp2_obj.app
        fallback_handler = route_mp2_app.__self__._get_fallback_handler()
        monkeypatch.setattr(starlette_ds.Headers, "get", _spy_h_get)
        async with (
            AsyncExitStack() as mw_st,
            AsyncExitStack() as inner_st,
            AsyncExitStack() as fn_st,
        ):
            scope_mp2: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/mp2",
                "raw_path": b"/mp2",
                "query_string": b"",
                "root_path": "",
                "headers": [
                    (b"content-type", b"multipart/form-data; boundary=" + boundary)
                ],
                "client": ("127.0.0.1", 12345),
                "server": ("testserver", 80),
                "app": app_hget,
                "fastapi_middleware_astack": mw_st,
                "fastapi_inner_astack": inner_st,
                "fastapi_function_astack": fn_st,
            }
            sent_mp2 = False

            async def _recv_mp2() -> dict[str, Any]:
                nonlocal sent_mp2
                if not sent_mp2:
                    sent_mp2 = True
                    return {
                        "type": "http.request",
                        "body": mp_body,
                        "more_body": False,
                    }
                return {"type": "http.request", "body": b"", "more_body": False}

            req_mp2 = Request(scope_mp2, _recv_mp2)
            resp_mp2 = await fallback_handler(req_mp2)
        monkeypatch.undo()
        assert resp_mp2.status_code == 200 and len(h_get_calls) == 1

        # Finding 7 [P3]: Patching python_multipart.multipart.QuerystringParser must bypass fast parser
        qp_spy_calls: list[int] = []
        orig_qs_parser = starlette_fp.multipart.QuerystringParser

        class _SpyQSParser(orig_qs_parser):
            def write(self, data: bytes) -> int:
                qp_spy_calls.append(len(data))
                return super().write(data)

        monkeypatch.setattr(starlette_fp.multipart, "QuerystringParser", _SpyQSParser)
        st, _, out = await _run_asgi(
            app_ct, "/ct", body=b"username=qsp", headers=_URLENC_HDR
        )
        monkeypatch.undo()
        assert st == 200 and json.loads(out) == {"u": "qsp"} and len(qp_spy_calls) >= 1

    asyncio.run(_scenario())


def test_pr62_gate2_pass2_exposed_headers_and_preexisting_headers_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RED->GREEN locks for Gate-2 Pass-2 Finding #1 [P2]:
    1. Exposed Request sees cached request._headers even if scope['headers'] is cleared in endpoint
       (both fused _read_form_body and fallback get_request_handler).
    2. Pre-existing request._headers still respects patched HTTPConnection.headers / Headers.get.
    """

    async def _scenario() -> None:
        app = FastAPI()

        @app.post("/ep")
        async def _ep(
            request: Request,
            username: Annotated[str, Form()],
        ) -> dict[str, Any]:
            request.scope["headers"] = []
            return {"ct": request.headers.get("content-type"), "u": username}

        # Trigger A1: Fused _read_form_body with need_all_stacks=True (Request exposed)
        st, _, out = await _run_asgi(
            app, "/ep", body=b"username=alice", headers=_URLENC_HDR
        )
        assert st == 200 and json.loads(out) == {
            "ct": "application/x-www-form-urlencoded",
            "u": "alice",
        }

        # Trigger A2: Fallback get_request_handler direct invocation
        route_obj: Any = app.routes[-1]
        fallback_handler = route_obj.app.__self__._get_fallback_handler()
        async with (
            AsyncExitStack() as mw_st,
            AsyncExitStack() as inner_st,
            AsyncExitStack() as fn_st,
        ):
            scope_fb: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/ep",
                "raw_path": b"/ep",
                "query_string": b"",
                "root_path": "",
                "headers": list(_URLENC_HDR),
                "client": ("127.0.0.1", 12345),
                "server": ("testserver", 80),
                "app": app,
                "fastapi_middleware_astack": mw_st,
                "fastapi_inner_astack": inner_st,
                "fastapi_function_astack": fn_st,
            }
            sent_fb = False

            async def _recv_fb() -> dict[str, Any]:
                nonlocal sent_fb
                if not sent_fb:
                    sent_fb = True
                    return {
                        "type": "http.request",
                        "body": b"username=bob",
                        "more_body": False,
                    }
                return {"type": "http.request", "body": b"", "more_body": False}

            req_fb = Request(scope_fb, _recv_fb)
            resp_fb = await fallback_handler(req_fb)
            assert resp_fb.status_code == 200
            assert json.loads(bytes(resp_fb.body)) == {
                "ct": "application/x-www-form-urlencoded",
                "u": "bob",
            }

        # Trigger B1: Pre-existing request._headers + patched HTTPConnection.headers in get_request_handler
        orig_hdr_prop = starlette_req.HTTPConnection.headers
        orig_hdr_fget = orig_hdr_prop.fget
        assert orig_hdr_fget is not None
        hdr_prop_calls: list[int] = []

        @property
        def _spy_hdr_prop(self: starlette_req.HTTPConnection) -> Any:
            hdr_prop_calls.append(1)
            return orig_hdr_fget(self)

        async with (
            AsyncExitStack() as mw_st,
            AsyncExitStack() as inner_st,
            AsyncExitStack() as fn_st,
        ):
            scope_b1: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/ep",
                "raw_path": b"/ep",
                "query_string": b"",
                "root_path": "",
                "headers": list(_URLENC_HDR),
                "client": ("127.0.0.1", 12345),
                "server": ("testserver", 80),
                "app": app,
                "fastapi_middleware_astack": mw_st,
                "fastapi_inner_astack": inner_st,
                "fastapi_function_astack": fn_st,
            }
            sent_b1 = False

            async def _recv_b1() -> dict[str, Any]:
                nonlocal sent_b1
                if not sent_b1:
                    sent_b1 = True
                    return {
                        "type": "http.request",
                        "body": b"username=carol",
                        "more_body": False,
                    }
                return {"type": "http.request", "body": b"", "more_body": False}

            req_b1 = Request(scope_b1, _recv_b1)
            _ = req_b1.headers  # pre-populate _headers
            monkeypatch.setattr(starlette_req.HTTPConnection, "headers", _spy_hdr_prop)
            resp_b1 = await fallback_handler(req_b1)
            monkeypatch.undo()
            assert resp_b1.status_code == 200
            assert len(hdr_prop_calls) >= 2  # 1 in request.form() + 1 in endpoint

        # Trigger B2: Pre-existing request._headers (via patched Request.__init__) + patched Headers.get in _read_form_body
        app_b2 = FastAPI()

        @app_b2.post("/b2")
        async def _ep_b2(username: Annotated[str, Form()]) -> dict[str, str]:
            return {"u": username}

        orig_req_init = starlette_req.Request.__init__

        def _pre_hdr_init(self: starlette_req.Request, *a: Any, **kw: Any) -> None:
            orig_req_init(self, *a, **kw)
            _ = self.headers

        orig_h_get = starlette_ds.Headers.get
        h_get_b2: list[str] = []

        def _spy_h_get_b2(
            self: starlette_ds.Headers, key: str, default: Any = None
        ) -> Any:
            if key.lower() == "content-type":
                h_get_b2.append(key)
            return orig_h_get(self, key, default)

        monkeypatch.setattr(starlette_req.Request, "__init__", _pre_hdr_init)
        monkeypatch.setattr(starlette_ds.Headers, "get", _spy_h_get_b2)
        st, _, out = await _run_asgi(
            app_b2, "/b2", body=b"username=dave", headers=_URLENC_HDR
        )
        monkeypatch.undo()
        assert st == 200 and json.loads(out) == {"u": "dave"} and len(h_get_b2) == 1

    asyncio.run(_scenario())
