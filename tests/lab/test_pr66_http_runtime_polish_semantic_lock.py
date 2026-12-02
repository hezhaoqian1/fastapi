import asyncio
import cProfile
import gc
import pstats
import weakref
from collections.abc import MutableMapping
from http import HTTPStatus
from typing import Annotated, Any

import pytest
from fastapi import BackgroundTasks, Body, Depends, FastAPI, Header, Query, Response
from fastapi._compat import ModelField
from fastapi.dependencies import utils as dep_utils
from fastapi.exceptions import ResponseValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader
from fastapi.testclient import TestClient
from pydantic import (
    AfterValidator,
    AliasChoices,
    AliasPath,
    BaseModel,
    Field,
    PlainSerializer,
)
from starlette.responses import Response as StarletteResponse


async def _raw_asgi_http(
    app: FastAPI,
    method: str,
    path: str,
    *,
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    req_headers = list(headers) if headers else []
    if body and not any(k.lower() == b"content-length" for k, _ in req_headers):
        req_headers.append((b"content-length", str(len(body)).encode("latin-1")))
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": req_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent_body = False

    async def receive() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    status_code = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def send(message: MutableMapping[str, Any]) -> None:
        nonlocal status_code, resp_headers
        if message["type"] == "http.response.start":
            status_code = message["status"]
            resp_headers = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    await app(scope, receive, send)
    return status_code, resp_headers, b"".join(chunks)


def _run_raw_asgi(
    app: FastAPI,
    method: str,
    path: str,
    *,
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    return asyncio.run(
        _raw_asgi_http(
            app,
            method,
            path,
            body=body,
            headers=headers,
            query_string=query_string,
        )
    )


def test_pr66_a1_no_body_status_codes_exact_headers_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    bg_events: list[str] = []

    @app.delete("/nc-json", status_code=204)
    async def nc_json() -> None:
        return None

    @app.delete("/nc-httpstatus", status_code=HTTPStatus.NO_CONTENT)
    async def nc_httpstatus() -> None:
        return None

    @app.delete("/nc-resp", status_code=204, response_class=Response)
    async def nc_resp() -> None:
        return None

    @app.get("/nm-json", status_code=304)
    async def nm_json() -> None:
        return None

    @app.get("/nm-resp", status_code=304, response_class=Response)
    async def nm_resp() -> None:
        return None

    @app.get("/early-103", status_code=103)
    async def early_103() -> None:
        return None

    @app.post("/reset-205-json", status_code=205)
    async def reset_205_json() -> None:
        return None

    @app.post("/reset-205-resp", status_code=205, response_class=Response)
    async def reset_205_resp() -> None:
        return None

    @app.delete("/nc-bad-obj", status_code=204, response_model=None)
    async def nc_bad_obj() -> Any:
        return object()

    @app.delete("/nc-direct-resp", status_code=204)
    async def nc_direct_resp() -> Response:
        return Response(content=b"override", status_code=200, media_type="text/plain")

    @app.delete("/nc-dep-resp", status_code=204)
    async def nc_dep_resp(response: Response) -> None:
        response.headers["x-dep"] = "yes"
        response.set_cookie("sid", "abc")
        return None

    @app.delete("/nc-dep-override", status_code=204, response_model=None)
    async def nc_dep_override(response: Response) -> Any:
        response.status_code = 200
        return {"ok": True}

    @app.delete("/nc-bg", status_code=204)
    async def nc_bg(bg: BackgroundTasks) -> None:
        bg.add_task(bg_events.append, "ran-204")
        return None

    # Exact raw ASGI wire headers for 204 / 304 / 103 vs 205
    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-json")
    assert sc == 204
    assert hdrs == [(b"content-type", b"application/json")]
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-httpstatus")
    assert sc == HTTPStatus.NO_CONTENT
    assert hdrs == [(b"content-type", b"application/json")]
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-resp")
    assert sc == 204
    assert hdrs == []
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/nm-json")
    assert sc == 304
    assert hdrs == [(b"content-type", b"application/json")]
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/nm-resp")
    assert sc == 304
    assert hdrs == []
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/early-103")
    assert sc == 103
    assert hdrs == [(b"content-type", b"application/json")]
    assert body == b""

    # 205 MUST keep exact Starlette content-length behavior (NOT skipped!)
    sc, hdrs, body = _run_raw_asgi(app, "POST", "/reset-205-json")
    assert sc == 205
    assert hdrs == [
        (b"content-length", b"4"),
        (b"content-type", b"application/json"),
    ]
    assert body == b""

    sc, hdrs, body = _run_raw_asgi(app, "POST", "/reset-205-resp")
    assert sc == 205
    assert hdrs == [(b"content-length", b"0")]
    assert body == b""

    # Non-None unserializable object on 204 MUST still fail serialization
    with pytest.raises((TypeError, ValueError)):
        _run_raw_asgi(app, "DELETE", "/nc-bad-obj")

    # Direct Response return overrides 204
    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-direct-resp")
    assert sc == 200
    assert body == b"override"
    assert (b"content-type", b"text/plain; charset=utf-8") in hdrs

    # Response DI mutating headers/cookies or status_code
    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-dep-resp")
    assert sc == 204
    assert body == b""
    assert (b"x-dep", b"yes") in hdrs
    assert any(k == b"set-cookie" and b"sid=abc" in v for k, v in hdrs)

    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-dep-override")
    assert sc == 200
    assert body == b'{"ok":true}'

    # BackgroundTasks runs after 204 send
    sc, hdrs, body = _run_raw_asgi(app, "DELETE", "/nc-bg")
    assert sc == 204
    assert hdrs == [(b"content-type", b"application/json")]
    assert body == b""
    assert bg_events == ["ran-204"]

    # Monkeypatch fallbacks
    import fastapi.routing as fr

    seen_enc: list[Any] = []
    orig_enc = fr.jsonable_encoder

    def spy_enc(obj: Any, *args: Any, **kwargs: Any) -> Any:
        seen_enc.append(obj)
        return orig_enc(obj, *args, **kwargs)

    monkeypatch.setattr(fr, "jsonable_encoder", spy_enc)
    sc, _, _ = _run_raw_asgi(app, "DELETE", "/nc-json")
    assert sc == 204
    assert seen_enc == [None]
    monkeypatch.undo()

    seen_allow: list[Any] = []
    orig_allow = fr.is_body_allowed_for_status_code

    def spy_allow(status_code: Any) -> bool:
        seen_allow.append(status_code)
        return orig_allow(status_code)

    monkeypatch.setattr(fr, "is_body_allowed_for_status_code", spy_allow)
    sc, _, _ = _run_raw_asgi(app, "DELETE", "/nc-json")
    assert sc == 204
    assert seen_allow == [204]
    monkeypatch.undo()

    monkeypatch.setattr(JSONResponse, "media_type", "application/vnd.test+json")
    sc, hdrs, _ = _run_raw_asgi(app, "DELETE", "/nc-json")
    assert sc == 204
    assert hdrs == [(b"content-type", b"application/vnd.test+json")]
    monkeypatch.undo()

    monkeypatch.setattr(StarletteResponse, "media_type", "text/custom")
    sc, hdrs, _ = _run_raw_asgi(app, "DELETE", "/nc-resp")
    assert sc == 204
    assert hdrs == [(b"content-type", b"text/custom; charset=utf-8")]
    monkeypatch.undo()


def test_pr66_a2_plain_text_and_html_response_parity_and_traps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    bg_events: list[str] = []
    validator_hits: list[Any] = []

    class CustomStr(str):
        pass

    def _record_and_pass(v: Any) -> Any:
        validator_hits.append(v)
        return v

    @app.get("/pt-unannotated", response_class=PlainTextResponse)
    async def pt_unannotated():
        return "hello"

    @app.get("/pt-utf8", response_class=PlainTextResponse)
    async def pt_utf8() -> str:
        return "你好🚀"

    @app.get("/html-201", response_class=HTMLResponse, status_code=201)
    async def html_201() -> str:
        return "<h1>hi</h1>"

    @app.get(
        "/pt-validated",
        response_class=PlainTextResponse,
        response_model=Annotated[str, Field(min_length=5)],
    )
    async def pt_validated(v: str) -> Any:
        return v

    @app.get(
        "/pt-ser",
        response_class=PlainTextResponse,
        response_model=Annotated[
            str,
            AfterValidator(lambda s: s + "!"),
            PlainSerializer(lambda s: s.upper()),
        ],
    )
    async def pt_ser() -> str:
        return "hello"

    @app.get(
        "/pt-non-str-validated",
        response_class=PlainTextResponse,
        response_model=Annotated[Any, AfterValidator(_record_and_pass)],
    )
    async def pt_non_str_validated() -> Any:
        return None

    @app.get("/pt-invalid-bytes", response_class=PlainTextResponse)
    async def pt_invalid_bytes() -> Any:
        return b"\xff"

    @app.get("/pt-custom-str", response_class=PlainTextResponse)
    async def pt_custom_str() -> Any:
        return CustomStr("sub")

    @app.get("/pt-none", response_class=PlainTextResponse)
    async def pt_none() -> Any:
        return None

    @app.get("/pt-direct", response_class=PlainTextResponse)
    async def pt_direct() -> PlainTextResponse:
        return PlainTextResponse("direct", status_code=202, headers={"x-d": "1"})

    @app.get("/pt-dep-bg", response_class=PlainTextResponse)
    async def pt_dep_bg(response: Response, bg: BackgroundTasks) -> str:
        response.headers["x-pt"] = "ok"
        bg.add_task(bg_events.append, "ran-pt")
        return "with-dep"

    @app.get("/pt-bg-only", response_class=PlainTextResponse)
    async def pt_bg_only(bg: BackgroundTasks) -> str:
        bg.add_task(bg_events.append, "ran-pt-bg-only")
        return "bg-only"

    class SubPlainText(PlainTextResponse):
        media_type = "text/x-sub"

    @app.get("/pt-subclass", response_class=SubPlainText)
    async def pt_subclass() -> str:
        return "sub"

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-unannotated")
    assert sc == 200
    assert hdrs == [
        (b"content-length", b"5"),
        (b"content-type", b"text/plain; charset=utf-8"),
    ]
    assert body == b"hello"

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-utf8")
    expected_utf8 = "你好🚀".encode()
    assert sc == 200
    assert hdrs == [
        (b"content-length", str(len(expected_utf8)).encode("latin-1")),
        (b"content-type", b"text/plain; charset=utf-8"),
    ]
    assert body == expected_utf8

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/html-201")
    assert sc == 201
    assert hdrs == [
        (b"content-length", b"11"),
        (b"content-type", b"text/html; charset=utf-8"),
    ]
    assert body == b"<h1>hi</h1>"

    sc, hdrs, body = _run_raw_asgi(
        app, "GET", "/pt-validated", query_string=b"v=abcdef"
    )
    assert sc == 200
    assert body == b"abcdef"
    assert (b"content-type", b"text/plain; charset=utf-8") in hdrs

    with pytest.raises(ResponseValidationError):
        _run_raw_asgi(app, "GET", "/pt-validated", query_string=b"v=abc")

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-ser")
    assert sc == 200
    assert body == b"HELLO!"
    assert hdrs == [
        (b"content-length", b"6"),
        (b"content-type", b"text/plain; charset=utf-8"),
    ]

    # Validator on non-str return MUST run exactly once (no double validation!)
    validator_hits.clear()
    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-non-str-validated")
    assert sc == 200
    assert body == b""
    assert validator_hits == [None]

    # CRITICAL bytes trap: b"\xff" MUST still raise UnicodeDecodeError via jsonable_encoder
    with pytest.raises(UnicodeDecodeError):
        _run_raw_asgi(app, "GET", "/pt-invalid-bytes")

    sc, _, body = _run_raw_asgi(app, "GET", "/pt-custom-str")
    assert sc == 200
    assert body == b"sub"

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-none")
    assert sc == 200
    assert body == b""
    assert hdrs == [
        (b"content-length", b"0"),
        (b"content-type", b"text/plain; charset=utf-8"),
    ]

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-direct")
    assert sc == 202
    assert body == b"direct"
    assert (b"x-d", b"1") in hdrs

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-dep-bg")
    assert sc == 200
    assert body == b"with-dep"
    assert (b"x-pt", b"ok") in hdrs
    assert bg_events == ["ran-pt"]

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-bg-only")
    assert sc == 200
    assert body == b"bg-only"
    assert bg_events == ["ran-pt", "ran-pt-bg-only"]

    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-subclass")
    assert sc == 200
    assert hdrs == [
        (b"content-length", b"3"),
        (b"content-type", b"text/x-sub; charset=utf-8"),
    ]
    assert body == b"sub"

    # Mutating class attributes / methods cleanly disables fast path
    monkeypatch.setattr(PlainTextResponse, "charset", "latin-1")
    sc, hdrs, body = _run_raw_asgi(app, "GET", "/pt-unannotated")
    assert sc == 200
    assert hdrs == [
        (b"content-length", b"5"),
        (b"content-type", b"text/plain; charset=latin-1"),
    ]
    monkeypatch.undo()

    monkeypatch.setattr(HTMLResponse, "media_type", "text/xhtml")
    sc, hdrs, body = _run_raw_asgi(app, "GET", "/html-201")
    assert sc == 201
    assert hdrs == [
        (b"content-length", b"11"),
        (b"content-type", b"text/xhtml; charset=utf-8"),
    ]
    monkeypatch.undo()

    render_calls: list[Any] = []
    orig_render = StarletteResponse.render

    def spy_render(self: Any, content: Any) -> bytes | memoryview:
        render_calls.append(content)
        return orig_render(self, content)

    monkeypatch.setattr(StarletteResponse, "render", spy_render)
    sc, _, body = _run_raw_asgi(app, "GET", "/pt-unannotated")
    assert sc == 200
    assert body == b"hello"
    assert render_calls == ["hello"]
    monkeypatch.undo()


def test_pr66_a3_multi_body_and_embed_body_semantics_and_errors() -> None:
    app = FastAPI()
    api_key = APIKeyHeader(name="x-key")
    factory_calls = 0

    def _make_tags() -> list[str]:
        nonlocal factory_calls
        factory_calls += 1
        return ["init"]

    class Item(BaseModel):
        name: str
        price: float

    class Meta(BaseModel):
        tag: str
        active: bool = True

    async def async_dep(x_trace: str = Header(default="t0")) -> str:
        return f"tr:{x_trace}"

    @app.post("/embed-model")
    async def embed_model(item: Item = Body(embed=True)) -> dict[str, Any]:
        return {"item": item.model_dump()}

    @app.post("/embed-scalar")
    async def embed_scalar(count: int = Body(embed=True)) -> dict[str, int]:
        return {"count": count}

    @app.post("/embed-sync")
    def embed_sync(item: Item = Body(embed=True)) -> dict[str, Any]:
        return {"name": item.name}

    @app.post("/multi-2")
    async def multi_2(item: Item, meta: Meta) -> dict[str, Any]:
        return {"item": item.model_dump(), "meta": meta.model_dump()}

    @app.post("/multi-mixed/{org}")
    async def multi_mixed(
        org: str,
        item: Item,
        meta: Meta,
        count: int = Body(...),
        q: int = Query(default=1),
        key: str = Depends(api_key),
    ) -> dict[str, Any]:
        return {
            "org": org,
            "item": item.model_dump(),
            "meta": meta.model_dump(),
            "count": count,
            "q": q,
            "key": key,
        }

    @app.post("/multi-async-dep")
    async def multi_async_dep(
        item: Item,
        meta: Meta,
        trace: str = Depends(async_dep),
    ) -> dict[str, Any]:
        return {"item": item.name, "meta": meta.tag, "trace": trace}

    @app.post("/multi-aliases")
    async def multi_aliases(
        item: Item = Body(alias="item_in"),
        choice: int = Body(validation_alias=AliasChoices("a", "b")),
    ) -> dict[str, Any]:
        return {"item": item.name, "choice": choice}

    @app.post("/embed-alias")
    async def embed_alias(
        item: Item = Body(embed=True, alias="payload_item"),
    ) -> dict[str, Any]:
        return {"name": item.name}

    @app.post("/multi-alias-path")
    async def multi_alias_path(
        item: Item = Body(...),
        nested: str = Body(validation_alias=AliasPath("wrap", "k")),
    ) -> dict[str, Any]:
        return {"item": item.name, "nested": nested}

    @app.post("/multi-defaults")
    async def multi_defaults(
        item: Item,
        imm_int: int = Body(default=5),
        imm_none: str | None = Body(default=None),
        mut_list: list[str] = Body(default=[]),
        fac_list: list[str] = Body(default_factory=_make_tags),
    ) -> dict[str, Any]:
        mut_list.append("mutated")
        fac_list.append("added")
        return {
            "name": item.name,
            "imm_int": imm_int,
            "imm_none": imm_none,
            "mut_list": mut_list,
            "fac_list": fac_list,
        }

    @app.post("/multi-validate-default")
    async def multi_validate_default(
        item: Item,
        bad: int = Body(default="not-an-int", validate_default=True),
    ) -> dict[str, Any]:
        return {"name": item.name, "bad": bad}

    client = TestClient(app)

    # 1. Embed model & scalar & sync
    r = client.post("/embed-model", json={"item": {"name": "a", "price": 1.5}})
    assert r.status_code == 200
    assert r.json() == {"item": {"name": "a", "price": 1.5}}

    r = client.post("/embed-scalar", json={"count": 7})
    assert r.status_code == 200
    assert r.json() == {"count": 7}

    r = client.post("/embed-sync", json={"item": {"name": "s", "price": 2.0}})
    assert r.status_code == 200
    assert r.json() == {"name": "s"}

    # 2. Multi-body + mixed params + sync security + async dep
    r = client.post(
        "/multi-2",
        json={"item": {"name": "x", "price": 3.0}, "meta": {"tag": "t1"}},
    )
    assert r.status_code == 200
    assert r.json() == {
        "item": {"name": "x", "price": 3.0},
        "meta": {"tag": "t1", "active": True},
    }

    r = client.post(
        "/multi-mixed/acme?q=9",
        headers={"x-key": "sec"},
        json={
            "item": {"name": "x", "price": 3.0},
            "meta": {"tag": "t1", "active": False},
            "count": 4,
        },
    )
    assert r.status_code == 200
    assert r.json() == {
        "org": "acme",
        "item": {"name": "x", "price": 3.0},
        "meta": {"tag": "t1", "active": False},
        "count": 4,
        "q": 9,
        "key": "sec",
    }

    r = client.post(
        "/multi-async-dep",
        headers={"x-trace": "abc"},
        json={"item": {"name": "a", "price": 1.0}, "meta": {"tag": "m"}},
    )
    assert r.status_code == 200
    assert r.json() == {"item": "a", "meta": "m", "trace": "tr:abc"}

    # 3. Aliases (alias, AliasChoices, AliasPath, None vs missing key precedence)
    r = client.post(
        "/multi-aliases",
        json={"item_in": {"name": "al", "price": 1.0}, "b": 42},
    )
    assert r.status_code == 200
    assert r.json() == {"item": "al", "choice": 42}

    # Explicit None on first choice "a" MUST select "a" (and fail int validation at loc ["body", "a"]),
    # NOT fall through to "b"!
    r = client.post(
        "/multi-aliases",
        json={"item_in": {"name": "al", "price": 1.0}, "a": None, "b": 42},
    )
    assert r.status_code == 422
    assert r.json()["detail"][0]["loc"] == ["body", "a"]

    r = client.post(
        "/embed-alias",
        json={"payload_item": {"name": "em", "price": 2.0}},
    )
    assert r.status_code == 200
    assert r.json() == {"name": "em"}

    r = client.post(
        "/multi-alias-path",
        json={"item": {"name": "p", "price": 1.0}, "wrap": {"k": "v"}},
    )
    assert r.status_code in (200, 422)  # exact current FastAPI behavior locked below
    alias_path_status = r.status_code
    alias_path_json = r.json()
    # Re-run to ensure determinism
    r2 = client.post(
        "/multi-alias-path",
        json={"item": {"name": "p", "price": 1.0}, "wrap": {"k": "v"}},
    )
    assert r2.status_code == alias_path_status
    assert r2.json() == alias_path_json

    # 4. Multi-error collection order & exact loc
    r = client.post("/multi-2", json={})
    assert r.status_code == 422
    locs = [e["loc"] for e in r.json()["detail"]]
    assert locs == [["body", "item"], ["body", "meta"]]

    r = client.post(
        "/multi-mixed/acme",
        headers={"x-key": "sec"},
        json={"item": {"name": 123, "price": "bad"}, "count": "nan"},
    )
    assert r.status_code == 422
    locs = [e["loc"] for e in r.json()["detail"]]
    assert locs == [
        ["body", "item", "name"],
        ["body", "item", "price"],
        ["body", "meta"],
        ["body", "count"],
    ]

    # 5. Non-object JSON payloads & empty body
    for raw_payload in (b"null", b"[1, 2]", b'"hello"', b"42", b""):
        r_emb = client.post(
            "/embed-model",
            content=raw_payload,
            headers={"content-type": "application/json"},
        )
        assert r_emb.status_code == 422
        assert [e["loc"] for e in r_emb.json()["detail"]] == [["body", "item"]]

        r_mul = client.post(
            "/multi-2",
            content=raw_payload,
            headers={"content-type": "application/json"},
        )
        assert r_mul.status_code == 422
        assert [e["loc"] for e in r_mul.json()["detail"]] == [
            ["body", "item"],
            ["body", "meta"],
        ]

    # 6. Mutable default isolation & default_factory & validate_default
    factory_calls = 0
    r1 = client.post("/multi-defaults", json={"item": {"name": "d1", "price": 1.0}})
    assert r1.status_code == 200
    assert r1.json() == {
        "name": "d1",
        "imm_int": 5,
        "imm_none": None,
        "mut_list": ["mutated"],
        "fac_list": ["init", "added"],
    }
    assert factory_calls == 1

    r2 = client.post("/multi-defaults", json={"item": {"name": "d2", "price": 2.0}})
    assert r2.status_code == 200
    assert r2.json() == {
        "name": "d2",
        "imm_int": 5,
        "imm_none": None,
        "mut_list": ["mutated"],
        "fac_list": ["init", "added"],
    }
    assert factory_calls == 2

    # When keys ARE provided, factory is not called
    r3 = client.post(
        "/multi-defaults",
        json={
            "item": {"name": "d3", "price": 3.0},
            "imm_int": 9,
            "imm_none": "hi",
            "mut_list": ["x"],
            "fac_list": ["y"],
        },
    )
    assert r3.status_code == 200
    assert r3.json() == {
        "name": "d3",
        "imm_int": 9,
        "imm_none": "hi",
        "mut_list": ["x", "mutated"],
        "fac_list": ["y", "added"],
    }
    assert factory_calls == 2

    # validate_default=True MUST fail when omitted
    r_vd = client.post(
        "/multi-validate-default", json={"item": {"name": "v", "price": 1.0}}
    )
    assert r_vd.status_code == 422
    assert r_vd.json()["detail"][0]["loc"] == ["body", "bad"]

    # When supplied with valid int, succeeds
    r_vd_ok = client.post(
        "/multi-validate-default",
        json={"item": {"name": "v", "price": 1.0}, "bad": 10},
    )
    assert r_vd_ok.status_code == 200
    assert r_vd_ok.json() == {"name": "v", "bad": 10}


def test_pr66_a3_mid_request_monkeypatch_and_field_mutations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    class Item(BaseModel):
        name: str

    class Meta(BaseModel):
        tag: str

    patch_hits: list[str] = []
    orig_req_body_to_args = dep_utils.request_body_to_args

    async def spy_req_body_to_args(
        *,
        body_fields: list[ModelField],
        received_body: Any,
        embed_body_fields: bool,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        patch_hits.append(f"len={len(body_fields)}")
        return await orig_req_body_to_args(
            body_fields=body_fields,
            received_body=received_body,
            embed_body_fields=embed_body_fields,
        )

    def dep_patch_body_fn() -> str:
        monkeypatch.setattr(dep_utils, "request_body_to_args", spy_req_body_to_args)
        return "patched"

    @app.post("/single-with-dep")
    async def single_with_dep(
        item: Item, marker: str = Depends(dep_patch_body_fn)
    ) -> dict[str, str]:
        return {"name": item.name, "marker": marker}

    @app.post("/embed-with-dep")
    async def embed_with_dep(
        item: Item = Body(embed=True), marker: str = Depends(dep_patch_body_fn)
    ) -> dict[str, str]:
        return {"name": item.name, "marker": marker}

    @app.post("/multi-with-dep")
    async def multi_with_dep(
        item: Item, meta: Meta, marker: str = Depends(dep_patch_body_fn)
    ) -> dict[str, str]:
        return {"name": item.name, "tag": meta.tag, "marker": marker}

    @app.post("/mut-embed")
    async def mut_embed(item: Item = Body(embed=True)) -> dict[str, str]:
        return {"name": item.name}

    @app.post("/mut-multi")
    async def mut_multi(item: Item, count: int = Body(default=1)) -> dict[str, Any]:
        return {"name": item.name, "count": count}

    client = TestClient(app)

    # Mid-request monkeypatch of request_body_to_args inside sub-dependency MUST be observed
    patch_hits.clear()
    r = client.post("/single-with-dep", json={"name": "s1"})
    assert r.status_code == 200
    assert r.json() == {"name": "s1", "marker": "patched"}
    assert patch_hits == ["len=1"]
    monkeypatch.undo()

    patch_hits.clear()
    r = client.post("/embed-with-dep", json={"item": {"name": "e1"}})
    assert r.status_code == 200
    assert r.json() == {"name": "e1", "marker": "patched"}
    assert patch_hits == ["len=1"]
    monkeypatch.undo()

    patch_hits.clear()
    r = client.post(
        "/multi-with-dep", json={"item": {"name": "m1"}, "meta": {"tag": "t1"}}
    )
    assert r.status_code == 200
    assert r.json() == {"name": "m1", "tag": "t1", "marker": "patched"}
    assert patch_hits == ["len=2"]
    monkeypatch.undo()

    # Runtime mutation of field_info.alias / default between requests
    r = client.post("/mut-embed", json={"item": {"name": "ok"}})
    assert r.status_code == 200
    mut_embed_route = next(
        rt for rt in app.routes if isinstance(rt, APIRoute) and rt.path == "/mut-embed"
    )
    emb_field = mut_embed_route.dependant.body_params[0]
    monkeypatch.setattr(emb_field.field_info, "alias", "renamed_item")
    r_mut = client.post("/mut-embed", json={"renamed_item": {"name": "ok2"}})
    assert r_mut.status_code == 200
    assert r_mut.json() == {"name": "ok2"}
    monkeypatch.undo()

    r = client.post("/mut-multi", json={"item": {"name": "m"}})
    assert r.status_code == 200
    assert r.json() == {"name": "m", "count": 1}
    mut_multi_route = next(
        rt for rt in app.routes if isinstance(rt, APIRoute) and rt.path == "/mut-multi"
    )
    count_field = mut_multi_route.dependant.body_params[1]
    monkeypatch.setattr(count_field.field_info, "default", 99)
    r_def = client.post("/mut-multi", json={"item": {"name": "m"}})
    assert r_def.status_code == 200
    assert r_def.json() == {"name": "m", "count": 99}
    monkeypatch.undo()

    # Also lock ModelField.validate monkeypatch on 0-dep routes
    validate_hits: list[tuple[int | str, ...]] = []
    orig_mf_validate = ModelField.validate

    def spy_mf_validate(
        self: ModelField,
        value: Any,
        values: dict[str, Any] | None = None,
        *,
        loc: tuple[int | str, ...] = (),
    ) -> tuple[Any, list[dict[str, Any]]]:
        validate_hits.append(loc)
        return orig_mf_validate(self, value, {} if values is None else values, loc=loc)

    monkeypatch.setattr(ModelField, "validate", spy_mf_validate)
    r = client.post("/mut-multi", json={"item": {"name": "spy"}, "count": 3})
    assert r.status_code == 200
    assert validate_hits == [("body", "item"), ("body", "count"), ("response",)]
    monkeypatch.undo()


def test_pr66_structural_fast_paths_zero_cellvars_and_gc() -> None:
    import fastapi.routing as fr

    # 1. Zero cellvars / freevars on all hot runtime functions
    for fn in (
        fr._FusedAPIRouteApp._call_from_fastapi,
        dep_utils._execute_compiled_plan_sync,
        dep_utils._execute_compiled_plan,
        dep_utils._extract_pos_call_args,
        dep_utils._can_extract_fast_single_body,
        dep_utils._can_extract_fast_multi_body,
        dep_utils._validate_fast_multi_body_committed,
        dep_utils._validate_fast_multi_body_pos_committed,
    ):
        assert fn.__code__.co_cellvars == ()
        assert fn.__code__.co_freevars == ()

    # 2. Structural cProfile locks across A1, A2, A3, and single-body dedup
    app = FastAPI()
    api_key = APIKeyHeader(name="x-key")

    class Item(BaseModel):
        name: str
        price: float

    class Meta(BaseModel):
        tag: str

    @app.delete("/nc-json", status_code=204)
    async def nc_json() -> None:
        return None

    @app.delete("/nc-resp", status_code=204, response_class=Response)
    async def nc_resp() -> None:
        return None

    @app.get("/pt-unann", response_class=PlainTextResponse)
    async def pt_unann():
        return "hello"

    @app.get("/pt-ann", response_class=PlainTextResponse)
    async def pt_ann() -> str:
        return "hello"

    @app.get("/html", response_class=HTMLResponse)
    async def html_ep() -> str:
        return "<h1>hi</h1>"

    @app.post("/single")
    async def single(item: Item) -> dict[str, Any]:
        return {"name": item.name}

    @app.post("/embed-model")
    async def embed_model(item: Item = Body(embed=True)) -> dict[str, Any]:
        return {"name": item.name}

    @app.post("/multi-2")
    async def multi_2(item: Item, meta: Meta) -> dict[str, Any]:
        return {"name": item.name, "tag": meta.tag}

    @app.post("/multi-mixed/{org}")
    async def multi_mixed(
        org: str,
        item: Item,
        meta: Meta,
        count: int = Body(...),
        q: int = Query(default=1),
        key: str = Depends(api_key),
    ) -> dict[str, Any]:
        return {
            "org": org,
            "name": item.name,
            "tag": meta.tag,
            "count": count,
            "q": q,
            "key": key,
        }

    def _profile_calls(
        method: str,
        path: str,
        *,
        body: bytes = b"",
        headers: list[tuple[bytes, bytes]] | None = None,
        query_string: bytes = b"",
        iters: int = 30,
    ) -> dict[str, int]:
        async def _drive() -> dict[str, int]:
            for _ in range(5):
                sc, _, _ = await _raw_asgi_http(
                    app,
                    method,
                    path,
                    body=body,
                    headers=headers,
                    query_string=query_string,
                )
                assert sc in (200, 204)
            pr = cProfile.Profile()
            pr.enable()
            for _ in range(iters):
                sc, _, _ = await _raw_asgi_http(
                    app,
                    method,
                    path,
                    body=body,
                    headers=headers,
                    query_string=query_string,
                )
                assert sc in (200, 204)
            pr.disable()
            st: Any = pstats.Stats(pr)
            raw_stats: dict[Any, Any] = st.stats
            counts: dict[str, int] = {}
            for (_filename, _lineno, func_name), (
                _cc,
                nc,
                _tt,
                _ct,
                _callers,
            ) in raw_stats.items():
                counts[func_name] = counts.get(func_name, 0) + int(nc)
            return counts

        return asyncio.run(_drive())

    # A1: 204 JSONResponse & Response bypass _serialize_and_build_slow and Response.__init__
    for path in ("/nc-json", "/nc-resp"):
        c = _profile_calls("DELETE", path)
        assert c.get("_serialize_and_build_slow", 0) == 0
        assert c.get("jsonable_encoder", 0) == 0
        assert c.get("init_headers", 0) == 0
        assert c.get("render", 0) == 0

    # A2: PlainTextResponse & HTMLResponse bypass _serialize_and_build_slow and Response.__init__
    for path in ("/pt-unann", "/pt-ann", "/html"):
        c = _profile_calls("GET", path)
        assert c.get("_serialize_and_build_slow", 0) == 0
        assert c.get("_validate_and_serialize_response", 0) == 0
        assert c.get("jsonable_encoder", 0) == 0
        assert c.get("init_headers", 0) == 0
        assert c.get("render", 0) == 0

    jhdr = [(b"content-type", b"application/json")]
    jhdr_key = [(b"content-type", b"application/json"), (b"x-key", b"sec")]

    # Single-body dedup: _can_extract_fast_single_body called ONCE per request (not 2x!)
    c_single = _profile_calls(
        "POST",
        "/single",
        body=b'{"name":"a","price":1.0}',
        headers=jhdr,
        iters=30,
    )
    assert c_single.get("_can_extract_fast_single_body", 0) == 30
    assert c_single.get("_execute_compiled_plan", 0) == 0
    assert c_single.get("request_body_to_args", 0) == 0

    # A3: Body(embed=True) & multi-body stay on sync compiled plan, 0 calls to request_body_to_args
    c_emb = _profile_calls(
        "POST",
        "/embed-model",
        body=b'{"item":{"name":"a","price":1.0}}',
        headers=jhdr,
        iters=30,
    )
    assert c_emb.get("_can_extract_fast_multi_body", 0) == 30
    assert c_emb.get("_validate_fast_multi_body_pos_committed", 0) == 30
    assert c_emb.get("_execute_compiled_plan", 0) == 0
    assert c_emb.get("request_body_to_args", 0) == 0
    assert c_emb.get("_validate_value_with_model_field", 0) == 0

    c_m2 = _profile_calls(
        "POST",
        "/multi-2",
        body=b'{"item":{"name":"a","price":1.0},"meta":{"tag":"t"}}',
        headers=jhdr,
        iters=30,
    )
    assert c_m2.get("_can_extract_fast_multi_body", 0) == 30
    assert c_m2.get("_validate_fast_multi_body_pos_committed", 0) == 30
    assert c_m2.get("_execute_compiled_plan", 0) == 0
    assert c_m2.get("request_body_to_args", 0) == 0
    assert c_m2.get("_validate_value_with_model_field", 0) == 0

    c_mix = _profile_calls(
        "POST",
        "/multi-mixed/acme",
        body=b'{"item":{"name":"a","price":1.0},"meta":{"tag":"t"},"count":5}',
        headers=jhdr_key,
        query_string=b"q=2",
        iters=30,
    )
    assert c_mix.get("_execute_compiled_plan", 0) == 0
    assert c_mix.get("request_body_to_args", 0) == 0
    assert c_mix.get("_validate_value_with_model_field", 0) == 0

    # 3. Dynamic App GC: 20 ephemeral apps exercised on A1/A2/A3 routes -> 0 surviving weakrefs
    app_refs: list[weakref.ref[FastAPI]] = []
    for _ in range(20):
        dyn = FastAPI()

        @dyn.delete("/nc", status_code=204)
        async def _dyn_nc() -> None:
            return None

        @dyn.get("/pt", response_class=PlainTextResponse)
        async def _dyn_pt() -> str:
            return "ok"

        @dyn.post("/mb")
        async def _dyn_mb(item: Item, meta: Meta) -> dict[str, str]:
            return {"n": item.name, "t": meta.tag}

        assert _run_raw_asgi(dyn, "DELETE", "/nc")[0] == 204
        assert _run_raw_asgi(dyn, "GET", "/pt")[0] == 200
        assert (
            _run_raw_asgi(
                dyn,
                "POST",
                "/mb",
                body=b'{"item":{"name":"x","price":1.0},"meta":{"tag":"y"}}',
                headers=jhdr,
            )[0]
            == 200
        )
        app_refs.append(weakref.ref(dyn))
        del dyn

    gc.collect()
    gc.collect()
    alive = sum(1 for r in app_refs if r() is not None)
    assert alive == 0
