import cProfile
import pstats
from typing import Annotated, Any

import pytest
import starlette.datastructures as starlette_ds
from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request
from fastapi._compat import ModelField
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import AfterValidator, BaseModel, Field
from starlette.datastructures import QueryParams
from starlette.requests import HTTPConnection


class SearchFilter(BaseModel):
    q: str = ""
    page: int = Field(default=1, ge=1)
    limit: int = Field(default=20, ge=1, le=100)
    sort: str = "id"
    desc: bool = False


def test_non_empty_ascii_query_skips_parse_qsl_and_scalar_multidict_overhead() -> None:
    app = FastAPI()

    async def get_auth(x_key: Annotated[str, Header()] = "k") -> str:
        return x_key

    @app.get("/items")
    async def list_items(
        request: Request,
        q: str = "",
        page: int = 1,
        limit: int = 20,
        sort: str = "id",
        desc: bool = False,
        opt: str | None = None,
        tags: Annotated[list[str] | None, Query()] = None,
        auth: Annotated[str, Depends(get_auth)] = "",
    ) -> dict[str, Any]:
        # Verify request.query_params was populated with an exact QueryParams instance
        assert type(request.query_params) is QueryParams
        assert request.query_params.getlist("tags") == (tags or [])
        return {
            "q": q,
            "page": page,
            "limit": limit,
            "sort": sort,
            "desc": desc,
            "opt": opt,
            "tags": tags,
            "auth": auth,
        }

    @app.get("/search")
    async def search(params: Annotated[SearchFilter, Query()]) -> dict[str, Any]:
        return params.model_dump()

    with TestClient(app) as client:
        url = "/items?q=laptop&page=2&limit=50&sort=price&desc=true&tags=a&tags=b"
        r = client.get(url, headers={"x-key": "tok"})
        assert r.status_code == 200
        assert r.json() == {
            "q": "laptop",
            "page": 2,
            "limit": 50,
            "sort": "price",
            "desc": True,
            "opt": None,
            "tags": ["a", "b"],
            "auth": "tok",
        }

        s_url = "/search?q=phone&page=3&limit=10&sort=name&desc=false"
        rs = client.get(s_url)
        assert rs.status_code == 200
        assert rs.json() == {
            "q": "phone",
            "page": 3,
            "limit": 10,
            "sort": "name",
            "desc": False,
        }

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(10):
            assert client.get(url, headers={"x-key": "tok"}).status_code == 200
            assert client.get(s_url).status_code == 200
        pr.disable()

    ps: Any = pstats.Stats(pr)
    parse_qsl_calls = 0
    qp_init_calls = 0
    qp_init_lineno = QueryParams.__init__.__code__.co_firstlineno
    for (filename, lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "urllib" in filename and funcname == "parse_qsl":
            parse_qsl_calls += nc
        if (
            "starlette" in filename
            and "datastructures" in filename
            and funcname == "__init__"
            and lineno == qp_init_lineno
        ):
            # QueryParams.__init__ must not be called for non-% ASCII query strings
            qp_init_calls += nc

    assert parse_qsl_calls == 0, f"Expected 0 parse_qsl calls, got {parse_qsl_calls}"
    assert qp_init_calls == 0, (
        f"Expected 0 QueryParams.__init__ calls, got {qp_init_calls}"
    )


def test_fast_query_params_edge_cases_and_validation_parity() -> None:
    app = FastAPI()

    @app.get("/edge")
    async def edge(
        request: Request,
        q: str = "",
        flag: str = "missing",
        eq: str = "",
        constrained: Annotated[str, Query(min_length=2)] = "ok",
        validated: Annotated[str, AfterValidator(lambda v: v.upper())] = "def",
        opt: str | None = None,
        tags: Annotated[list[str] | None, Query()] = None,
    ) -> dict[str, Any]:
        expected_qp = QueryParams(request.scope["query_string"])
        assert request.query_params == expected_qp
        assert request.query_params.multi_items() == expected_qp.multi_items()
        return {
            "q": q,
            "flag": flag,
            "eq": eq,
            "constrained": constrained,
            "validated": validated,
            "opt": opt,
            "tags": tags,
        }

    @app.get("/req-int")
    async def req_int(n: int) -> dict[str, int]:
        return {"n": n}

    @app.get("/unhashable-meta")
    async def unhashable_meta(
        x: Annotated[str, {"meta": 1}] | None = None,
    ) -> dict[str, str | None]:
        return {"x": x}

    with TestClient(app) as client:
        # Plus decoding, empty segments, bare flag, '=' in value, optional str
        r1 = client.get(
            "/edge?&&q=hello+world&flag&eq=a=b=c&validated=abc&opt=hi&tags=x&tags=y&"
        )
        assert r1.status_code == 200
        assert r1.json() == {
            "q": "hello world",
            "flag": "",
            "eq": "a=b=c",
            "constrained": "ok",
            "validated": "ABC",
            "opt": "hi",
            "tags": ["x", "y"],
        }

        # Percent-encoded UTF-8 falls back cleanly
        r2 = client.get("/edge?q=%E4%B8%AD%E6%96%87&tags=a%20b")
        assert r2.status_code == 200
        assert r2.json()["q"] == "中文"
        assert r2.json()["tags"] == ["a b"]

        # Constrained str still enforces min_length=2
        r_bad_str = client.get("/edge?constrained=x")
        assert r_bad_str.status_code == 422
        assert r_bad_str.json()["detail"][0]["loc"] == ["query", "constrained"]

        # Required int missing & invalid preserve exact error loc
        r_missing = client.get("/req-int?other=1")
        assert r_missing.status_code == 422
        assert r_missing.json()["detail"][0]["loc"] == ["query", "n"]

        r_bad_int = client.get("/req-int?n=notanint")
        assert r_bad_int.status_code == 422
        assert r_bad_int.json()["detail"][0]["loc"] == ["query", "n"]

        # Unhashable Annotated metadata inside Union[..., None] must not raise TypeError
        assert client.get("/unhashable-meta?x=ok").json() == {"x": "ok"}
        assert client.get("/unhashable-meta").json() == {"x": None}


def test_fast_query_params_monkeypatch_and_subclass_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/q")
    async def ep(q: str = "d", n: int = 1) -> dict[str, Any]:
        return {"q": q, "n": n}

    # Custom Request subclass overriding query_params
    subclass_hits: list[str] = []

    class CustomRequest(Request):
        @property
        def query_params(self) -> QueryParams:
            subclass_hits.append("custom_req")
            return QueryParams({"q": "from-sub", "n": "9"})

    class CustomRoute(APIRoute):
        def get_route_handler(self) -> Any:
            orig = super().get_route_handler()

            async def custom_handler(request: Request) -> Any:
                return await orig(CustomRequest(request.scope, request.receive))

            return custom_handler

    sub = APIRouter(route_class=CustomRoute)

    @sub.get("/sub-q")
    async def sub_ep(q: str = "d", n: int = 1) -> dict[str, Any]:
        return {"q": q, "n": n}

    app.include_router(sub)

    with TestClient(app) as client:
        # Warm fast path first
        assert client.get("/q?q=warm&n=2").json() == {"q": "warm", "n": 2}

        # Custom Request subclass falls back
        assert client.get("/sub-q?q=ignored&n=1").json() == {"q": "from-sub", "n": 9}
        assert subclass_hits == ["custom_req"]

        # Monkeypatching starlette.datastructures.parse_qsl falls back
        parse_hits: list[str] = []
        orig_parse_qsl = starlette_ds.parse_qsl

        def spy_parse_qsl(*args: Any, **kwargs: Any) -> Any:
            parse_hits.append("parse_qsl")
            return orig_parse_qsl(*args, **kwargs)

        monkeypatch.setattr(starlette_ds, "parse_qsl", spy_parse_qsl)
        assert client.get("/q?q=patched&n=3").json() == {"q": "patched", "n": 3}
        assert parse_hits == ["parse_qsl"]
        monkeypatch.undo()

        # Monkeypatching HTTPConnection.query_params falls back
        prop_hits: list[str] = []
        orig_fget = HTTPConnection.query_params.fget
        assert orig_fget is not None

        def spy_qp(self: HTTPConnection) -> QueryParams:
            prop_hits.append("prop")
            return orig_fget(self)

        monkeypatch.setattr(HTTPConnection, "query_params", property(spy_qp))
        assert client.get("/q?q=prop&n=4").json() == {"q": "prop", "n": 4}
        assert prop_hits == ["prop"]
        monkeypatch.undo()

        # Monkeypatching Request.query_params directly (both uncached and pre-cached)
        req_prop_hits: list[str] = []

        def spy_req_qp(self: Request) -> QueryParams:
            req_prop_hits.append("req_prop")
            return QueryParams({"q": "from-req-prop", "n": "6"})

        monkeypatch.setattr(Request, "query_params", property(spy_req_qp))
        assert client.get("/q?q=ignored&n=1").json() == {"q": "from-req-prop", "n": 6}
        assert req_prop_hits == ["req_prop"]

        # Pre-cached _query_params must STILL observe Request.query_params class patch
        async def _dep_precaching(request: Request) -> None:
            request._query_params = QueryParams({"q": "stale", "n": "0"})

        @app.get("/q-cached", dependencies=[Depends(_dep_precaching)])
        async def ep_cached(q: str = "d", n: int = 1) -> dict[str, Any]:
            return {"q": q, "n": n}

        req_prop_hits.clear()
        assert client.get("/q-cached?q=ignored&n=1").json() == {
            "q": "from-req-prop",
            "n": 6,
        }
        assert req_prop_hits == ["req_prop"]
        monkeypatch.undo()

        # Monkeypatching QueryParams.__getitem__ falls back from qp_dict shortcut
        getitem_hits: list[str] = []
        orig_getitem = QueryParams.__getitem__

        def spy_getitem(self: QueryParams, key: str) -> str:
            getitem_hits.append(key)
            return orig_getitem(self, key)

        monkeypatch.setattr(QueryParams, "__getitem__", spy_getitem)
        assert client.get("/q?q=gi&n=7").json() == {"q": "gi", "n": 7}
        assert "q" in getitem_hits and "n" in getitem_hits
        monkeypatch.undo()

        # Monkeypatching ModelField.validate falls back
        val_hits: list[str] = []
        orig_validate = ModelField.validate

        def spy_validate(self: ModelField, *args: Any, **kwargs: Any) -> Any:
            val_hits.append(self.name)
            return orig_validate(self, *args, **kwargs)

        monkeypatch.setattr(ModelField, "validate", spy_validate)
        assert client.get("/q?q=val&n=5").json() == {"q": "val", "n": 5}
        assert val_hits[:2] == ["q", "n"]
