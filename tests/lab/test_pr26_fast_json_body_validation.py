import cProfile
import json
import pstats
import types
from typing import Annotated, Any

import fastapi.dependencies.utils as dep_utils
import fastapi.routing as routing_mod
import pytest
import starlette.requests as starlette_requests
from fastapi import APIRouter, Body, Depends, FastAPI, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel, field_validator
from starlette.requests import Request as StarletteRequest


class _ItemPayload(BaseModel):
    sku: str
    qty: int


def test_single_body_json_fast_path_skips_request_json_and_request_body_to_args() -> (
    None
):
    assert routing_mod._CAN_FAST_PARSE_REQUEST_JSON
    app = FastAPI()
    cached_json_seen: list[Any] = []

    @app.post("/items")
    async def create_item(item: _ItemPayload, request: Request) -> dict[str, Any]:
        # Fast path must still populate request._json identically to Request.json()
        cached_json_seen.append(request.__dict__.get("_json"))
        return {"sku": item.sku, "qty": item.qty}

    async def extract_dep(item: _ItemPayload) -> str:
        return f"{item.sku}:{item.qty}"

    @app.post("/items-dep")
    async def create_item_dep(
        tag: Annotated[str, Depends(extract_dep)],
    ) -> dict[str, str]:
        return {"tag": tag}

    with TestClient(app) as client:
        # Warm up compiled plans
        assert client.post("/items", json={"sku": "A1", "qty": 2}).json() == {
            "sku": "A1",
            "qty": 2,
        }
        assert client.post("/items-dep", json={"sku": "B2", "qty": 3}).json() == {
            "tag": "B2:3"
        }
        cached_json_seen.clear()

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(5):
            assert client.post("/items", json={"sku": "A1", "qty": 2}).json() == {
                "sku": "A1",
                "qty": 2,
            }
            assert client.post("/items-dep", json={"sku": "B2", "qty": 3}).json() == {
                "tag": "B2:3"
            }
        pr.disable()

    assert cached_json_seen == [{"sku": "A1", "qty": 2}] * 5

    ps: Any = pstats.Stats(pr)
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "starlette" in filename and "requests.py" in filename:
            assert funcname != "json", f"Request.json was called {nc} times"
        if (
            "fastapi" in filename
            and "dependencies" in filename
            and "utils.py" in filename
        ):
            assert funcname != "request_body_to_args", (
                f"request_body_to_args was called {nc} times"
            )


def test_single_body_fast_path_422_single_validator_and_invalid_json_parity() -> None:
    validator_calls: list[Any] = []

    class _StrictItem(BaseModel):
        qty: int

        @field_validator("qty")
        @classmethod
        def _check_qty(cls, v: int) -> int:
            validator_calls.append(v)
            if v <= 0:
                raise ValueError("qty must be positive")
            return v

    app = FastAPI()

    @app.post("/strict")
    async def strict_ep(item: _StrictItem) -> dict[str, int]:
        return {"qty": item.qty}

    @app.post("/embedded")
    async def embedded_ep(
        item: Annotated[_ItemPayload, Body(embed=True)],
    ) -> dict[str, Any]:
        return {"sku": item.sku, "qty": item.qty}

    @app.post("/optional")
    async def optional_ep(item: _ItemPayload | None = None) -> dict[str, Any]:
        return {"present": item is not None}

    lax_router = APIRouter(strict_content_type=False)

    @lax_router.post("/lax")
    async def lax_ep(item: _ItemPayload) -> dict[str, Any]:
        return {"sku": item.sku, "qty": item.qty}

    app.include_router(lax_router)

    with TestClient(app) as client:
        # 1. Valid request runs validator strictly once
        assert client.post("/strict", json={"qty": 5}).json() == {"qty": 5}
        assert validator_calls == [5]

        # 2. 422 runs validator strictly once and preserves exact ("body", "qty") loc
        validator_calls.clear()
        r422 = client.post("/strict", json={"qty": -1})
        assert r422.status_code == 422
        assert validator_calls == [-1]
        assert r422.json()["detail"][0]["loc"] == ["body", "qty"]

        # 3. Invalid JSON preserves exact json_invalid 422 shape
        r_bad = client.post(
            "/strict",
            content=b"{bad json",
            headers={"content-type": "application/json"},
        )
        assert r_bad.status_code == 422
        assert r_bad.json()["detail"][0]["type"] == "json_invalid"
        assert r_bad.json()["detail"][0]["loc"] == ["body", 1]

        # 4. Non-UTF8 JSON bytes returns 400 identically to Starlette Request.json()
        r_utf8 = client.post(
            "/strict",
            content=b"\x80\x81",
            headers={"content-type": "application/json"},
        )
        assert r_utf8.status_code == 400

        # 5. Embedded body and empty optional body work identically
        assert client.post(
            "/embedded", json={"item": {"sku": "E1", "qty": 1}}
        ).json() == {"sku": "E1", "qty": 1}
        assert client.post("/optional").json() == {"present": False}

        # 6. strict_content_type=False parses missing content-type as JSON
        assert client.post("/lax", content=b'{"sku":"L1","qty":4}').json() == {
            "sku": "L1",
            "qty": 4,
        }

        # 7. strict_content_type=True with text/plain rejects non-JSON body with 422
        r_plain = client.post(
            "/strict",
            content=b'{"qty": 5}',
            headers={"content-type": "text/plain"},
        )
        assert r_plain.status_code == 422


def test_single_body_fast_path_respects_custom_request_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class _CustomRequest(StarletteRequest):
        async def json(self) -> Any:
            events.append("custom_request_json")
            return await super().json()

    class _CustomRoute(APIRoute):
        def get_route_handler(self) -> Any:
            original = super().get_route_handler()

            async def custom_handler(request: Request) -> Any:
                return await original(_CustomRequest(request.scope, request.receive))

            return custom_handler

    app = FastAPI()
    app.router.route_class = _CustomRoute

    @app.post("/custom-req")
    async def custom_req_ep(item: _ItemPayload) -> dict[str, Any]:
        return {"sku": item.sku, "qty": item.qty}

    app2 = FastAPI()

    @app2.post("/std")
    async def std_ep(item: _ItemPayload) -> dict[str, Any]:
        return {"sku": item.sku, "qty": item.qty}

    with TestClient(app) as client:
        assert client.post("/custom-req", json={"sku": "C1", "qty": 9}).json() == {
            "sku": "C1",
            "qty": 9,
        }
        assert events == ["custom_request_json"]

    with TestClient(app2) as client2:
        # Warm up
        assert client2.post("/std", json={"sku": "S1", "qty": 1}).json() == {
            "sku": "S1",
            "qty": 1,
        }
        # Monkeypatching Request.json falls back cleanly
        orig_json = StarletteRequest.json

        async def spy_json(self: StarletteRequest) -> Any:
            events.append("patched_request_json")
            return await orig_json(self)

        monkeypatch.setattr(StarletteRequest, "json", spy_json)
        events.clear()
        assert client2.post("/std", json={"sku": "S2", "qty": 2}).json() == {
            "sku": "S2",
            "qty": 2,
        }
        assert events == ["patched_request_json"]
        monkeypatch.undo()

        # Monkeypatching request_body_to_args falls back cleanly
        orig_rbta = dep_utils.request_body_to_args

        async def spy_rbta(*args: Any, **kwargs: Any) -> Any:
            events.append("patched_rbta")
            return await orig_rbta(*args, **kwargs)

        monkeypatch.setattr(dep_utils, "request_body_to_args", spy_rbta)
        events.clear()
        assert client2.post("/std", json={"sku": "S3", "qty": 3}).json() == {
            "sku": "S3",
            "qty": 3,
        }
        assert events == ["patched_rbta"]
        monkeypatch.undo()

        # Replacing starlette.requests.json falls back cleanly to Request.json()
        fake_json = types.SimpleNamespace(
            loads=lambda raw: (events.append("starlette_json_loads"), json.loads(raw))[
                1
            ]
        )
        monkeypatch.setattr(starlette_requests, "json", fake_json)
        events.clear()
        assert client2.post("/std", json={"sku": "S4", "qty": 4}).json() == {
            "sku": "S4",
            "qty": 4,
        }
        assert events == ["starlette_json_loads"]
        monkeypatch.undo()

    # Pre-cached request._json set by a custom route handler is reused without re-parsing
    class _PreCachedJsonRoute(APIRoute):
        def get_route_handler(self) -> Any:
            original = super().get_route_handler()

            async def handler(request: Request) -> Any:
                request._json = {"sku": "CACHED", "qty": 99}
                return await original(request)

            return handler

    app3 = FastAPI()
    app3.router.route_class = _PreCachedJsonRoute

    @app3.post("/cached")
    async def cached_ep(item: _ItemPayload) -> dict[str, Any]:
        return {"sku": item.sku, "qty": item.qty}

    with TestClient(app3) as client3:
        assert client3.post("/cached", json={"sku": "RAW", "qty": 1}).json() == {
            "sku": "CACHED",
            "qty": 99,
        }
