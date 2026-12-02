import asyncio
import cProfile
import gc
import json
import pstats
import subprocess
import sys
import tracemalloc
import weakref
from typing import Annotated, Any
from urllib.parse import quote as stdlib_quote

import pytest
from fastapi import Depends, FastAPI, Query, Request, Response
from fastapi import routing as routing_mod
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse
from pydantic import AfterValidator
from starlette import datastructures as starlette_ds_mod
from starlette import responses as starlette_resp_mod
from starlette.datastructures import URL, MutableHeaders, QueryParams
from starlette.types import ASGIApp, Message, Receive, Scope, Send


async def _raw_asgi_http(
    app: ASGIApp,
    path: str,
    *,
    method: str = "GET",
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
    scheme: str = "http",
    server: tuple[str, int | None] | None = ("testserver", 80),
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": scheme,
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": query_string,
        "root_path": "",
        "headers": list(headers or []),
        "client": ("127.0.0.1", 12345),
    }
    if server is not None:
        scope["server"] = server
    status = 0
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: Message) -> None:
        nonlocal status, resp_headers
        if message["type"] == "http.response.start":
            status = int(message["status"])
            resp_headers = list(message["headers"])
        elif message["type"] == "http.response.body":
            chunks.append(bytes(message.get("body", b"")))

    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


def test_pr70_redirect_response_exact_wire_parity_and_edge_cases() -> None:
    app = FastAPI()

    @app.get("/rc-default", response_class=RedirectResponse)
    async def rc_default() -> str:
        return "/target/path?a=1&b=2#sec"

    @app.get("/rc-302", response_class=RedirectResponse, status_code=302)
    async def rc_302() -> str:
        return "https://example.com/hello world/中文?q=a b"

    @app.get("/rc-unann", response_class=RedirectResponse, response_model=None)
    async def rc_unann() -> Any:
        return "/unann/path"

    @app.get("/rc-url-obj", response_class=RedirectResponse, response_model=None)
    async def rc_url_obj() -> Any:
        return URL("https://example.com/from-url")

    @app.get("/rc-with-dep-resp", response_class=RedirectResponse)
    async def rc_with_dep_resp(response: Response) -> str:
        response.headers["X-Dep"] = "yes"
        return "/with-dep"

    @app.get("/ret-direct")
    async def ret_direct() -> RedirectResponse:
        return RedirectResponse("/direct", status_code=301)

    @app.get("/ret-direct-hdrs")
    async def ret_direct_hdrs() -> RedirectResponse:
        return RedirectResponse(
            "/direct-hdr", status_code=303, headers={"X-Custom": "1"}
        )

    @app.get("/slash-only/")
    async def slash_only() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/no-slash")
    async def no_slash() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/unicode-slash/café/")
    async def unicode_slash() -> dict[str, bool]:
        return {"ok": True}

    # 1. response_class=RedirectResponse exact wire parity
    for path, ref in [
        ("/rc-default", RedirectResponse("/target/path?a=1&b=2#sec")),
        (
            "/rc-302",
            RedirectResponse(
                "https://example.com/hello world/中文?q=a b", status_code=302
            ),
        ),
        ("/rc-unann", RedirectResponse("/unann/path")),
        (
            "/rc-url-obj",
            RedirectResponse(str({"_url": "https://example.com/from-url"})),
        ),
        ("/ret-direct", RedirectResponse("/direct", status_code=301)),
        (
            "/ret-direct-hdrs",
            RedirectResponse("/direct-hdr", status_code=303, headers={"X-Custom": "1"}),
        ),
    ]:
        st, hdrs, body = asyncio.run(_raw_asgi_http(app, path))
        assert st == ref.status_code, path
        assert hdrs == list(ref.raw_headers), (path, hdrs, ref.raw_headers)
        assert body == bytes(ref.body), path

    # 2. dep_response header preservation
    st_dep, hdrs_dep, body_dep = asyncio.run(_raw_asgi_http(app, "/rc-with-dep-resp"))
    assert st_dep == 307
    assert body_dep == b""
    assert dict(hdrs_dep).get(b"location") == b"/with-dep"
    assert dict(hdrs_dep).get(b"x-dep") == b"yes"

    # 3. redirect_slashes=True exact wire parity across host/server/port/IPv6/query/no-server
    slash_cases: list[dict[str, Any]] = [
        {"path": "/slash-only"},
        {"path": "/slash-only", "query_string": b"a=1&b=hello%20world"},
        {"path": "/no-slash/"},
        {
            "path": "/slash-only",
            "headers": [(b"host", b"api.example.com:8443")],
            "scheme": "https",
        },
        {
            "path": "/slash-only",
            "server": ("testserver", 8080),
        },
        {
            "path": "/slash-only",
            "server": ("::1", 8000),
        },
        {
            "path": "/slash-only",
            "server": ("::1", 443),
            "scheme": "https",
        },
        {
            "path": "/slash-only",
            "server": None,
            "query_string": b"k=v",
        },
        {
            "path": "/slash-only",
            "headers": [(b"host", b"bad host:invalid")],
            "server": ("fallback.local", 80),
        },
        {
            "path": "/unicode-slash/café",
        },
    ]
    for kwargs in slash_cases:
        st, hdrs, body = asyncio.run(_raw_asgi_http(app, **kwargs))
        assert st == 307, kwargs
        assert body == b""
        assert [k for k, _ in hdrs] == [b"content-length", b"location"]
        assert hdrs[0] == (b"content-length", b"0")
        # Compare directly against Starlette's URL + RedirectResponse
        path_arg = kwargs["path"]
        redir_path = path_arg.rstrip("/") if path_arg.endswith("/") else path_arg + "/"
        ref_scope: Scope = {
            "type": "http",
            "scheme": kwargs.get("scheme", "http"),
            "path": redir_path,
            "query_string": kwargs.get("query_string", b""),
            "headers": list(kwargs.get("headers", [])),
        }
        if kwargs.get("server", ("testserver", 80)) is not None:
            ref_scope["server"] = kwargs.get("server", ("testserver", 80))
        ref_resp = RedirectResponse(url=str(URL(scope=ref_scope)))
        assert hdrs == list(ref_resp.raw_headers), (kwargs, hdrs, ref_resp.raw_headers)


def test_pr70_redirect_monkeypatch_fallback_matrix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/rc", response_class=RedirectResponse)
    async def rc() -> str:
        return "/to-rc"

    @app.get("/ret")
    async def ret() -> RedirectResponse:
        return RedirectResponse("/to-ret", status_code=302)

    @app.get("/slash/")
    async def slash() -> dict[str, bool]:
        return {"ok": True}

    # Warm routes
    assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
    assert asyncio.run(_raw_asgi_http(app, "/ret"))[0] == 302
    assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307

    # 1. Response.__call__
    call_hits = 0
    orig_call = Response.__call__

    async def spy_call(
        self: Response, scope: Scope, receive: Receive, send: Send
    ) -> None:
        nonlocal call_hits
        call_hits += 1
        await orig_call(self, scope, receive, send)

    with monkeypatch.context() as mp:
        mp.setattr(Response, "__call__", spy_call)
        assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/ret"))[0] == 302
        assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307
    assert call_hits == 3

    # 2. RedirectResponse.__init__
    init_hits = 0
    orig_init = RedirectResponse.__init__

    def spy_init(self: RedirectResponse, *args: Any, **kwargs: Any) -> None:
        nonlocal init_hits
        init_hits += 1
        orig_init(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(RedirectResponse, "__init__", spy_init)
        assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307
    assert init_hits == 2

    # 3. starlette.responses.quote
    quote_hits = 0

    def spy_quote(string: str, *args: Any, **kwargs: Any) -> str:
        nonlocal quote_hits
        quote_hits += 1
        return stdlib_quote(string, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_resp_mod, "quote", spy_quote)
        assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307
    assert quote_hits == 2

    # 4. routing_mod.URL & starlette.datastructures.parse_host_header
    url_hits = 0
    orig_url_init = URL.__init__

    def spy_url_init(self: URL, *args: Any, **kwargs: Any) -> None:
        nonlocal url_hits
        url_hits += 1
        orig_url_init(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(URL, "__init__", spy_url_init)
        assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307
    assert url_hits == 1

    phh_hits = 0
    ds_any: Any = starlette_ds_mod
    orig_phh = ds_any.parse_host_header

    def spy_phh(h: str | None) -> Any:
        nonlocal phh_hits
        phh_hits += 1
        return orig_phh(h)

    with monkeypatch.context() as mp:
        mp.setattr(starlette_ds_mod, "parse_host_header", spy_phh)
        assert (
            asyncio.run(
                _raw_asgi_http(app, "/slash", headers=[(b"host", b"example.com")])
            )[0]
            == 307
        )
    assert phh_hits == 1

    # 5. routing_mod.RedirectResponse replaced
    rr_hits = 0

    class _SpyRR(RedirectResponse):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            nonlocal rr_hits
            rr_hits += 1
            super().__init__(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(routing_mod, "RedirectResponse", _SpyRR)
        assert asyncio.run(_raw_asgi_http(app, "/slash"))[0] == 307
    assert rr_hits == 1


def test_pr70_sequence_query_params_semantic_parity_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    validator_calls: list[list[str]] = []

    def _upper_tags(v: list[str]) -> list[str]:
        validator_calls.append(list(v))
        return [x.upper() for x in v]

    @app.get("/str-req")
    async def str_req(tag: Annotated[list[str], Query()]) -> dict[str, list[str]]:
        return {"tag": tag}

    @app.get("/int-mix")
    async def int_mix(
        id: Annotated[list[int], Query()],
        limit: int = 10,
        q: str | None = None,
    ) -> dict[str, Any]:
        return {"id": id, "limit": limit, "q": q}

    @app.get("/opt-none")
    async def opt_none(
        tag: Annotated[list[str] | None, Query()] = None,
    ) -> dict[str, Any]:
        return {"tag": tag}

    @app.get("/set-and-tuple")
    async def set_and_tuple(
        s: Annotated[set[str], Query()],
        t: Annotated[tuple[int, ...], Query()] = (),
    ) -> dict[str, Any]:
        return {"s": sorted(s), "t": list(t)}

    @app.get("/constrained")
    async def constrained(
        tag: Annotated[list[str], Query(min_length=2)],
    ) -> dict[str, list[str]]:
        return {"tag": tag}

    @app.get("/validated")
    async def validated(
        tag: Annotated[list[str], AfterValidator(_upper_tags), Query()],
    ) -> dict[str, list[str]]:
        return {"tag": tag}

    @app.get("/mut-default")
    async def mut_default(
        tag: list[str] = Query(default=["d"]),
    ) -> dict[str, list[str]]:
        tag.append("mutated")
        return {"tag": tag}

    @app.get("/multi-seq")
    async def multi_seq(
        a: Annotated[list[str], Query()],
        b: Annotated[list[int], Query()],
        c: Annotated[str, Query(alias="c-key")] = "def",
    ) -> dict[str, Any]:
        return {"a": a, "b": b, "c": c}

    async def dep_seq(
        tag: Annotated[list[str], Query()],
        request: Request,
    ) -> tuple[list[str], list[str]]:
        # S7 parity: request.query_params must reflect exact parsed values
        return tag, request.query_params.getlist("tag")

    @app.get("/with-dep")
    async def with_dep(
        info: Annotated[tuple[list[str], list[str]], Depends(dep_seq)],
    ) -> dict[str, Any]:
        return {"tag": info[0], "qp": info[1]}

    @app.get("/aliased")
    async def aliased(
        tags: Annotated[list[str], Query(alias="t[]")],
        items: Annotated[tuple[int, ...], Query()] = (),
    ) -> dict[str, Any]:
        return {"tags": tags, "items": list(items)}

    # 1. Plain list[str] required: multi, single, plus, percent-encoded, empty value, missing -> 422
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/str-req", query_string=b"tag=a&tag=b+c&tag=d")
    )
    assert st == 200 and json.loads(b) == {"tag": ["a", "b c", "d"]}

    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/str-req", query_string=b"tag=hello%20world&tag=%E4%B8%AD")
    )
    assert st == 200 and json.loads(b) == {"tag": ["hello world", "中"]}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/str-req", query_string=b"tag="))
    assert st == 200 and json.loads(b) == {"tag": [""]}

    st, _, b = asyncio.run(_raw_asgi_http(app, "/str-req", query_string=b"other=1"))
    assert st == 422 and json.loads(b)["detail"][0]["loc"] == ["query", "tag"]
    assert json.loads(b)["detail"][0]["type"] == "missing"

    # 2. Mixed list[int] + scalar query params + 422 multi-error collection
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/int-mix", query_string=b"id=1&id=2&id=3&limit=25&q=hi")
    )
    assert st == 200 and json.loads(b) == {"id": [1, 2, 3], "limit": 25, "q": "hi"}

    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/int-mix", query_string=b"id=1&id=bad&limit=nope")
    )
    assert st == 422
    locs = [e["loc"] for e in json.loads(b)["detail"]]
    assert ["query", "id", 1] in locs
    assert ["query", "limit"] in locs

    # 3. Optional list[str] | None = None
    st, _, b = asyncio.run(_raw_asgi_http(app, "/opt-none", query_string=b""))
    assert st == 200 and json.loads(b) == {"tag": None}
    st, _, b = asyncio.run(_raw_asgi_http(app, "/opt-none", query_string=b"other=1"))
    assert st == 200 and json.loads(b) == {"tag": None}
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/opt-none", query_string=b"tag=x&tag=y")
    )
    assert st == 200 and json.loads(b) == {"tag": ["x", "y"]}

    # 4. set[str] and tuple[int, ...]
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/set-and-tuple", query_string=b"s=b&s=a&s=b&t=3&t=4")
    )
    assert st == 200 and json.loads(b) == {"s": ["a", "b"], "t": [3, 4]}
    st, _, b = asyncio.run(_raw_asgi_http(app, "/set-and-tuple", query_string=b"s=z"))
    assert st == 200 and json.loads(b) == {"s": ["z"], "t": []}

    # 5. Constrained list[str] (min_length=2) must NOT bypass validation
    st, _, _ = asyncio.run(
        _raw_asgi_http(app, "/constrained", query_string=b"tag=only1")
    )
    assert st == 422
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/constrained", query_string=b"tag=a&tag=b")
    )
    assert st == 200 and json.loads(b) == {"tag": ["a", "b"]}

    # 6. AfterValidator runs strictly once
    validator_calls.clear()
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/validated", query_string=b"tag=a&tag=b")
    )
    assert st == 200 and json.loads(b) == {"tag": ["A", "B"]}
    assert validator_calls == [["a", "b"]]

    # 7. Mutable default list is NEVER aliased across requests
    st1, _, b1 = asyncio.run(_raw_asgi_http(app, "/mut-default", query_string=b""))
    st2, _, b2 = asyncio.run(_raw_asgi_http(app, "/mut-default", query_string=b""))
    assert st1 == 200 and json.loads(b1) == {"tag": ["d", "mutated"]}
    assert st2 == 200 and json.loads(b2) == {"tag": ["d", "mutated"]}

    # 8. Multiple sequence params + aliased scalar
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/multi-seq", query_string=b"a=x&b=1&a=y&b=2&c-key=ok")
    )
    assert st == 200 and json.loads(b) == {"a": ["x", "y"], "b": [1, 2], "c": "ok"}

    # 9. Dependency + Request.query_params S7 parity
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/with-dep", query_string=b"tag=p&tag=q")
    )
    assert st == 200 and json.loads(b) == {"tag": ["p", "q"], "qp": ["p", "q"]}

    # 10. Aliased sequence
    st, _, b = asyncio.run(
        _raw_asgi_http(app, "/aliased", query_string=b"t[]=1&t[]=2&items=7")
    )
    assert st == 200 and json.loads(b) == {"tags": ["1", "2"], "items": [7]}

    # 11. Monkeypatching QueryParams.getlist or Request.query_params falls back cleanly
    gl_hits = 0
    orig_gl = QueryParams.getlist

    def spy_gl(self: QueryParams, key: Any) -> list[str]:
        nonlocal gl_hits
        gl_hits += 1
        return orig_gl(self, key)

    with monkeypatch.context() as mp:
        mp.setattr(QueryParams, "getlist", spy_gl)
        st, _, b = asyncio.run(
            _raw_asgi_http(app, "/str-req", query_string=b"tag=m1&tag=m2")
        )
        assert st == 200 and json.loads(b) == {"tag": ["m1", "m2"]}
    assert gl_hits == 1


def test_pr70_redirect_structural_cprofile_provenance_leak_and_dynamic_app_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Zero cellvars & tight locals on hot functions
    routing_any: Any = routing_mod
    hot_fns = [
        routing_any._quote_redirect_location_bytes,
        routing_any._try_build_fast_redirect_url_bytes,
        routing_any._FusedAPIRouteApp._call_from_fastapi,
        routing_any.APIRouter._app_after_direct_miss,
    ]
    for fn in hot_fns:
        assert fn.__code__.co_cellvars == (), f"{fn} unexpectedly has cellvars"
    assert routing_any._FusedAPIRouteApp._call_from_fastapi.__code__.co_nlocals <= 100

    # 2. CORSMiddleware isolation & MutableHeaders.__setitem__ monkeypatch fallback
    cors_app = FastAPI()
    cors_app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )

    @cors_app.get("/go", response_class=RedirectResponse)
    async def cors_go() -> str:
        return "/dest"

    @cors_app.get("/slash/")
    async def cors_slash() -> dict[str, bool]:
        return {"ok": True}

    for i in range(4):
        hdrs_in = [(b"origin", b"https://example.com")] if i % 2 == 0 else []
        st_g, h_g, b_g = asyncio.run(_raw_asgi_http(cors_app, "/go", headers=hdrs_in))
        assert st_g == 307 and b_g == b""
        assert (b"access-control-allow-origin" in dict(h_g)) == (i % 2 == 0)

        st_s, h_s, b_s = asyncio.run(
            _raw_asgi_http(cors_app, "/slash", headers=hdrs_in)
        )
        assert st_s == 307 and b_s == b""
        assert (b"access-control-allow-origin" in dict(h_s)) == (i % 2 == 0)

    app = FastAPI()

    @app.get("/rc-ann", response_class=RedirectResponse)
    async def rc_ann() -> str:
        return "/target/path?a=1&b=2"

    @app.get("/rc-unann", response_class=RedirectResponse, response_model=None)
    async def rc_unann() -> Any:
        return "/target/plain"

    @app.get("/rc-unicode", response_class=RedirectResponse, status_code=302)
    async def rc_unicode() -> str:
        return "https://example.com/a b/中文"

    @app.get("/ret-direct")
    async def ret_direct() -> RedirectResponse:
        return RedirectResponse("/direct", status_code=302)

    @app.get("/slash-target/")
    async def slash_target() -> dict[str, bool]:
        return {"ok": True}

    # MutableHeaders.__setitem__ monkeypatch falls back cleanly
    mh_hits = 0
    orig_mh_set = MutableHeaders.__setitem__

    def spy_mh_set(self: MutableHeaders, key: str, value: str) -> None:
        nonlocal mh_hits
        mh_hits += 1
        orig_mh_set(self, key, value)

    with monkeypatch.context() as mp:
        mp.setattr(MutableHeaders, "__setitem__", spy_mh_set)
        assert asyncio.run(_raw_asgi_http(app, "/rc-ann"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/slash-target"))[0] == 307
    assert mh_hits == 2

    # Pre-import wrap probe on RedirectResponse.__init__ and URL.__init__
    probe_script = "\n".join(
        [
            "import asyncio",
            "from starlette.datastructures import URL",
            "from starlette.responses import RedirectResponse",
            "hits = {'rr': 0, 'url': 0}",
            "orig_rr = RedirectResponse.__init__",
            "def wrap_rr(self, *a, **kw):",
            "    hits['rr'] += 1",
            "    return orig_rr(self, *a, **kw)",
            "RedirectResponse.__init__ = wrap_rr",
            "orig_url = URL.__init__",
            "def wrap_url(self, *a, **kw):",
            "    hits['url'] += 1",
            "    return orig_url(self, *a, **kw)",
            "URL.__init__ = wrap_url",
            "from fastapi import FastAPI",
            "app = FastAPI()",
            "@app.get('/go', response_class=RedirectResponse)",
            "async def go() -> str: return '/dst'",
            "@app.get('/sl/')",
            "async def sl(): return {'ok': 1}",
            "async def call(path):",
            "    sc = {'type':'http','asgi':{'version':'3.0'},'http_version':'1.1','method':'GET','scheme':'http','path':path,'raw_path':path.encode(),'query_string':b'','root_path':'','headers':[],'client':('127.0.0.1',1),'server':('test',80)}",
            "    st = 0",
            "    async def recv(): return {'type':'http.request','body':b'','more_body':False}",
            "    async def send(m):",
            "        nonlocal st",
            "        if m['type'] == 'http.response.start': st = m['status']",
            "    await app(sc, recv, send)",
            "    return st",
            "async def main():",
            "    assert await call('/go') == 307",
            "    assert await call('/sl') == 307",
            "    assert hits['rr'] >= 2, hits",
            "    assert hits['url'] >= 1, hits",
            "asyncio.run(main())",
        ]
    )
    res = subprocess.run(
        [sys.executable, "-c", probe_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"Pre-import wrap probe failed:\n{res.stderr}"

    # 3. cProfile confirms 0 slow RedirectResponse/URL/Response.__call__/AsyncExitStack calls
    async def _hit_inline_redirects() -> None:
        assert (await _raw_asgi_http(app, "/rc-ann"))[0] == 307
        assert (await _raw_asgi_http(app, "/rc-unann"))[0] == 307
        assert (await _raw_asgi_http(app, "/rc-unicode"))[0] == 302
        assert (
            await _raw_asgi_http(
                app,
                "/slash-target",
                query_string=b"a=1",
                headers=[(b"host", b"example.com")],
            )
        )[0] == 307

    async def _profile_redirects() -> dict[tuple[str, int, str], Any]:
        for _ in range(5):
            await _hit_inline_redirects()
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(30):
            await _hit_inline_redirects()
        pr.disable()
        st: Any = pstats.Stats(pr)
        stats_map: dict[tuple[str, int, str], Any] = st.stats
        return stats_map

    stats = asyncio.run(_profile_redirects())
    for (filename, _lineno, funcname), (cc, _nc, _tt, _ct, _callers) in stats.items():
        norm = filename.replace("\\", "/")
        if funcname in ("__init__", "__call__", "init_headers", "render") and (
            norm.endswith("starlette/responses.py") or norm.endswith("contextlib.py")
        ):
            raise AssertionError(
                f"Slow {funcname} in {filename} called {cc} times on inline redirect path"
            )
        if funcname == "__init__" and norm.endswith("starlette/datastructures.py"):
            raise AssertionError(
                f"Slow URL/Headers.__init__ in {filename} called {cc} times"
            )

    # Also verify return RedirectResponse skips Response.__call__ and AsyncExitStack.__init__
    async def _profile_ret_direct() -> dict[tuple[str, int, str], Any]:
        for _ in range(5):
            assert (await _raw_asgi_http(app, "/ret-direct"))[0] == 302
        pr = cProfile.Profile()
        pr.enable()
        for _ in range(30):
            assert (await _raw_asgi_http(app, "/ret-direct"))[0] == 302
        pr.disable()
        st: Any = pstats.Stats(pr)
        stats_map: dict[tuple[str, int, str], Any] = st.stats
        return stats_map

    ret_stats = asyncio.run(_profile_ret_direct())
    for (filename, _lineno, funcname), (
        cc,
        _nc,
        _tt,
        _ct,
        _callers,
    ) in ret_stats.items():
        norm = filename.replace("\\", "/")
        if funcname == "__call__" and norm.endswith("starlette/responses.py"):
            raise AssertionError(f"Response.__call__ called {cc} times on ret-direct")
        if funcname == "__init__" and norm.endswith("contextlib.py"):
            raise AssertionError(
                f"AsyncExitStack.__init__ called {cc} times on ret-direct"
            )

    # 4. Steady-state gc.disable() zero-leak verification across 1,000 redirect requests
    async def _check_leak() -> int:
        for _ in range(20):
            await _hit_inline_redirects()
            await _raw_asgi_http(app, "/ret-direct")
        gc.collect()
        gc.disable()
        tracemalloc.start()
        try:
            for _ in range(100):
                await _hit_inline_redirects()
                await _raw_asgi_http(app, "/ret-direct")
            snap1 = tracemalloc.take_snapshot()
            for _ in range(200):
                await _hit_inline_redirects()
                await _raw_asgi_http(app, "/ret-direct")
            snap2 = tracemalloc.take_snapshot()
        finally:
            tracemalloc.stop()
            gc.enable()
            gc.collect()
        diff = snap2.compare_to(snap1, "filename")
        return sum(
            d.size_diff
            for d in diff
            if "fastapi" in str(d.traceback).lower() and d.size_diff > 0
        )

    assert asyncio.run(_check_leak()) == 0

    # 5. Dynamic ephemeral App GC test (0/20 retained)
    refs: list[weakref.ref[FastAPI]] = []

    def _run_one_ephemeral() -> None:
        ep_app = FastAPI()

        @ep_app.get("/go", response_class=RedirectResponse)
        async def _ep_go() -> str:
            return "/dst"

        @ep_app.get("/ret")
        async def _ep_ret() -> RedirectResponse:
            return RedirectResponse("/dst2", status_code=302)

        @ep_app.get("/sl/")
        async def _ep_sl() -> dict[str, bool]:
            return {"ok": True}

        assert asyncio.run(_raw_asgi_http(ep_app, "/go"))[0] == 307
        assert asyncio.run(_raw_asgi_http(ep_app, "/ret"))[0] == 302
        assert asyncio.run(_raw_asgi_http(ep_app, "/sl"))[0] == 307
        refs.append(weakref.ref(ep_app))

    for _ in range(20):
        _run_one_ephemeral()
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, (
        f"{alive}/20 ephemeral FastAPI apps leaked after redirect requests"
    )


def test_pr70_gate2_headers_override_mutating_match_validator_toctou_and_url_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from starlette.routing import BaseRoute, Match

    # 1. Parity against Starlette RedirectResponse(url=str(URL(scope=...))) for ?, #, \, //double, server=("unix", None)
    app = FastAPI()

    @app.get("/items/{item}/")
    async def read_item(item: str) -> dict[str, str]:
        return {"item": item}

    @app.get("//double/")
    async def double_slash() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/rc", response_class=RedirectResponse)
    async def rc() -> str:
        return "/to-rc"

    for p, srv in [
        ("/items/a?b", ("testserver", 80)),
        ("/items/a?b", None),
        ("/items/a#b", ("testserver", 80)),
        ("/items/a#b", None),
        ("/items/a\\b", ("testserver", 80)),
        ("/items/a\\b", None),
        ("//double", ("testserver", 80)),
        ("//double", None),
        ("/items/plain", ("unix", None)),
    ]:
        st, hdrs, body = asyncio.run(_raw_asgi_http(app, p, server=srv))
        assert st == 307 and body == b"", (p, srv)
        ref_scope: Scope = {
            "type": "http",
            "scheme": "http",
            "path": p + "/",
            "query_string": b"",
            "headers": [],
        }
        if srv is not None:
            ref_scope["server"] = srv
        ref = RedirectResponse(url=str(URL(scope=ref_scope)))
        assert hdrs == list(ref.raw_headers), (p, srv, hdrs, ref.raw_headers)

    # 2. Finding 2: Both Response.headers and RedirectResponse.headers monkeypatches observed
    orig_resp_hdrs: Any = Response.headers
    assert orig_resp_hdrs.fget is not None
    orig_fget: Any = orig_resp_hdrs.fget

    resp_hdr_hits = 0

    def spy_resp_hdrs(self: Response) -> Any:
        nonlocal resp_hdr_hits
        resp_hdr_hits += 1
        return orig_fget(self)

    with monkeypatch.context() as mp:
        mp.setattr(Response, "headers", property(spy_resp_hdrs))
        assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/items/x"))[0] == 307
    assert resp_hdr_hits == 2

    rr_hdr_hits = 0

    def spy_rr_hdrs(self: Response) -> Any:
        nonlocal rr_hdr_hits
        rr_hdr_hits += 1
        return orig_fget(self)

    with monkeypatch.context() as mp:
        mp.setattr(RedirectResponse, "headers", property(spy_rr_hdrs))
        assert asyncio.run(_raw_asgi_http(app, "/rc"))[0] == 307
        assert asyncio.run(_raw_asgi_http(app, "/items/x"))[0] == 307
    assert rr_hdr_hits == 2

    # 3. Finding 3: Custom route.matches(redirect_scope) mutating redirect_scope must be honored
    class _MutatingRoute(BaseRoute):
        def matches(self, scope: Scope) -> tuple[Match, Scope]:
            if scope["type"] == "http" and scope["path"] == "/custom-slash/":
                scope["path"] = "/mutated-by-match/"
                scope["query_string"] = b"from=match"
                return Match.FULL, {}
            return Match.NONE, {}

        async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
            return None

    mut_app = FastAPI()
    mut_app.router.routes.append(_MutatingRoute())
    st_m, hdrs_m, b_m = asyncio.run(_raw_asgi_http(mut_app, "/custom-slash"))
    assert st_m == 307 and b_m == b""
    assert (
        dict(hdrs_m).get(b"location")
        == b"http://testserver/mutated-by-match/?from=match"
    )

    # 4. Finding 4: AfterValidator mutating starlette.responses.quote mid-validation must be honored
    adv_app = FastAPI()
    adv_val_calls = 0
    adv_quote_hits = 0
    sr_any: Any = starlette_resp_mod
    orig_sr_quote = sr_any.quote

    def _mutating_validator(v: str) -> str:
        nonlocal adv_val_calls
        adv_val_calls += 1

        def _spy_q(s: str, *args: Any, **kwargs: Any) -> str:
            nonlocal adv_quote_hits
            adv_quote_hits += 1
            return str(orig_sr_quote(s, *args, **kwargs))

        monkeypatch.setattr(starlette_resp_mod, "quote", _spy_q)
        return v

    @adv_app.get("/adv-redir", response_class=RedirectResponse)
    async def adv_redir() -> Annotated[str, AfterValidator(_mutating_validator)]:
        return "/target-adv"

    try:
        st_a, hdrs_a, b_a = asyncio.run(_raw_asgi_http(adv_app, "/adv-redir"))
        assert st_a == 307 and b_a == b""
        assert dict(hdrs_a).get(b"location") == b"/target-adv"
        assert adv_val_calls == 1
        assert adv_quote_hits == 1
    finally:
        monkeypatch.setattr(starlette_resp_mod, "quote", orig_sr_quote)
