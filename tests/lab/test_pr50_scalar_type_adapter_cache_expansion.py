import re
from decimal import Decimal
from typing import Annotated, Any

import pytest
from annotated_doc import Doc
from fastapi import FastAPI, Header, Path, Query
from fastapi.routing import APIRoute
from pydantic import ValidationError
from typing_extensions import deprecated as typing_deprecated

# ---------------------------------------------------------------------------
# 1. Shared scalar params with description/title/deprecated/Doc/pattern share
#    a single TypeAdapter across routes & emit exact OpenAPI schemas
# ---------------------------------------------------------------------------


def test_pr50_scalar_cache_hits_for_description_title_deprecated_doc_and_pattern() -> (
    None
):
    app = FastAPI()

    for i in range(10):

        def _make_ep(idx: int) -> Any:
            async def ep(
                item_id: Annotated[
                    int,
                    Path(ge=1, description="Item identifier"),
                    Doc("Primary key"),
                ],
                limit: Annotated[
                    int,
                    Query(ge=1, le=200, description="Page size", title="Limit"),
                ] = 20,
                tenant: Annotated[
                    str,
                    Header(description="Tenant slug", pattern=r"^[a-z0-9_-]+$"),
                ] = "acme",
                legacy: Annotated[
                    str | None,
                    Query(description="Legacy filter", deprecated=True),
                    Doc("Use v2 filter instead"),
                ] = None,
            ) -> dict[str, Any]:
                return {
                    "idx": idx,
                    "item_id": item_id,
                    "limit": limit,
                    "tenant": tenant,
                    "legacy": legacy,
                }

            ep.__name__ = f"ep_{idx}"
            return ep

        app.get(f"/r{i}/{{item_id}}")(_make_ep(i))

    routes = [
        r for r in app.routes if isinstance(r, APIRoute) and r.path.startswith("/r")
    ]
    assert len(routes) == 10

    # All 10 routes must share the EXACT same cached TypeAdapter per parameter shape
    path_adapters = {id(r.dependant.path_params[0]._type_adapter) for r in routes}
    query_limit_adapters = {
        id(r.dependant.query_params[0]._type_adapter) for r in routes
    }
    query_legacy_adapters = {
        id(r.dependant.query_params[1]._type_adapter) for r in routes
    }
    header_adapters = {id(r.dependant.header_params[0]._type_adapter) for r in routes}

    assert len(path_adapters) == 1
    assert len(query_limit_adapters) == 1
    assert len(query_legacy_adapters) == 1
    assert len(header_adapters) == 1

    # Verify exact OpenAPI output on first and last route
    schema = app.openapi()
    for p in ("/r0/{item_id}", "/r9/{item_id}"):
        params_by_name = {
            param["name"]: param for param in schema["paths"][p]["get"]["parameters"]
        }
        assert params_by_name["item_id"]["description"] == "Item identifier"
        assert params_by_name["item_id"]["schema"]["minimum"] == 1
        assert params_by_name["limit"]["description"] == "Page size"
        assert params_by_name["limit"]["schema"]["title"] == "Limit"
        assert params_by_name["limit"]["schema"]["minimum"] == 1
        assert params_by_name["limit"]["schema"]["maximum"] == 200
        assert params_by_name["limit"]["schema"]["default"] == 20
        assert params_by_name["tenant"]["description"] == "Tenant slug"
        assert params_by_name["tenant"]["schema"]["pattern"] == r"^[a-z0-9_-]+$"
        assert params_by_name["legacy"]["description"] == "Legacy filter"
        assert params_by_name["legacy"]["deprecated"] is True


# ---------------------------------------------------------------------------
# 2. Strict isolation across differing metadata + safe non-cacheable fallbacks
# ---------------------------------------------------------------------------


def test_pr50_scalar_cache_isolation_and_non_cacheable_fallbacks() -> None:
    app = FastAPI()

    @app.get("/a")
    async def ep_a(
        q: Annotated[
            str, Query(description="Desc A", title="Title A", pattern=r"^[a-z]+$")
        ],
        d: Annotated[Decimal, Query(max_digits=6, decimal_places=2)],
        doc_only: Annotated[int, Query(ge=1, description="Shared"), Doc("Doc A")],
        pure_doc: Annotated[int, Query(ge=1), Doc("Pure Doc A")],
    ) -> dict[str, Any]:
        return {"q": q, "d": str(d), "doc_only": doc_only, "pure_doc": pure_doc}

    @app.get("/b")
    async def ep_b(
        q: Annotated[
            str, Query(description="Desc B", title="Title B", pattern=r"^[0-9]+$")
        ],
        d: Annotated[Decimal, Query(max_digits=8, decimal_places=4)],
        doc_only: Annotated[int, Query(ge=1, description="Shared"), Doc("Doc B")],
        pure_doc: Annotated[int, Query(ge=1), Doc("Pure Doc B")],
    ) -> dict[str, Any]:
        return {"q": q, "d": str(d), "doc_only": doc_only, "pure_doc": pure_doc}

    @app.get("/fallback")
    async def ep_fb(
        long_desc: Annotated[str, Query(description="x" * 600)] = "ok",
        dep_obj: Annotated[
            str | None, Query(deprecated=typing_deprecated("use new"))
        ] = None,
        compiled_pat: Annotated[str, Query(pattern=re.compile(r"^[a-z]+$"))] = "abc",
    ) -> dict[str, Any]:
        return {
            "long_desc": long_desc,
            "dep_obj": dep_obj,
            "compiled_pat": compiled_pat,
        }

    ra = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/a")
    rb = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/b")

    # Distinct description/title/pattern/decimal constraints MUST NOT collide
    assert (
        ra.dependant.query_params[0]._type_adapter
        is not rb.dependant.query_params[0]._type_adapter
    )
    assert (
        ra.dependant.query_params[1]._type_adapter
        is not rb.dependant.query_params[1]._type_adapter
    )
    # Same description with different Doc(...) safely shares the same TypeAdapter
    assert (
        ra.dependant.query_params[2]._type_adapter
        is rb.dependant.query_params[2]._type_adapter
    )
    # Different Doc(...) without explicit description ALSO safely shares the TypeAdapter
    # while each route's field_info.metadata still retains its own Doc(...)!
    assert (
        ra.dependant.query_params[3]._type_adapter
        is rb.dependant.query_params[3]._type_adapter
    )
    assert any(
        isinstance(m, Doc) and m.documentation == "Pure Doc A"
        for m in ra.dependant.query_params[3].field_info.metadata
    )
    assert any(
        isinstance(m, Doc) and m.documentation == "Pure Doc B"
        for m in rb.dependant.query_params[3].field_info.metadata
    )

    schema = app.openapi()
    pa = {p["name"]: p for p in schema["paths"]["/a"]["get"]["parameters"]}
    pb = {p["name"]: p for p in schema["paths"]["/b"]["get"]["parameters"]}
    pf = {p["name"]: p for p in schema["paths"]["/fallback"]["get"]["parameters"]}

    assert pa["q"]["description"] == "Desc A"
    assert pb["q"]["description"] == "Desc B"
    assert pa["q"]["schema"]["title"] == "Title A"
    assert pb["q"]["schema"]["title"] == "Title B"
    assert pa["q"]["schema"]["pattern"] == r"^[a-z]+$"
    assert pb["q"]["schema"]["pattern"] == r"^[0-9]+$"
    with pytest.raises(ValidationError):
        ra.dependant.query_params[1]._type_adapter.validate_python("1234.5678")
    assert rb.dependant.query_params[1]._type_adapter.validate_python(
        "1234.5678"
    ) == Decimal("1234.5678")
    assert pa["pure_doc"]["schema"]["minimum"] == 1
    assert pb["pure_doc"]["schema"]["minimum"] == 1
    assert "description" not in pa["pure_doc"]
    assert "description" not in pb["pure_doc"]
    assert pf["long_desc"]["description"] == "x" * 600
    assert pf["dep_obj"]["deprecated"] is True
    assert pf["compiled_pat"]["schema"]["pattern"] == r"^[a-z]+$"
