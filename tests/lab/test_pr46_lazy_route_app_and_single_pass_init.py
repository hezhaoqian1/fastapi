import inspect
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

import fastapi.routing as fastapi_routing
import pytest
from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import EventSourceResponse, JSONResponse
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel


class _ItemOut(BaseModel):
    id: int
    name: str


# ---------------------------------------------------------------------------
# 1. Lazy APIRoute.app descriptor + subclass/monkeypatch/mutation parity
# ---------------------------------------------------------------------------


def test_pr46_lazy_api_route_app_and_subclass_monkeypatch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/top")
    async def top_ep() -> dict[str, bool]:
        return {"top": True}

    top_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/top"
    )
    # Must NOT eagerly build route.app during APIRoute.__init__
    assert "app" not in top_route.__dict__

    # Post-init dispatch mutation MUST still invalidate dispatch even before .app is built
    before_ver = fastapi_routing._route_mutation_version
    top_route.methods = {"GET", "POST"}
    assert fastapi_routing._route_mutation_version > before_ver
    top_route.methods = {"GET"}

    client = TestClient(app)
    r1 = client.get("/top")
    assert r1.status_code == 200
    assert r1.json() == {"top": True}
    assert "app" in top_route.__dict__
    cached_app = top_route.app
    assert top_route.app is cached_app

    # Included router child routes never materialize original_route.__dict__["app"]
    sub = APIRouter(prefix="/sub")

    @sub.get("/item")
    async def sub_ep() -> dict[str, str]:
        return {"from": "sub"}

    orig_sub_route = sub.routes[0]
    assert isinstance(orig_sub_route, APIRoute)
    assert "app" not in orig_sub_route.__dict__

    app2 = FastAPI()
    app2.include_router(sub)
    r_sub = TestClient(app2).get("/sub/item")
    assert r_sub.status_code == 200
    assert r_sub.json() == {"from": "sub"}
    assert "app" not in orig_sub_route.__dict__

    # Direct custom route.app assignment before first access works cleanly
    app3 = FastAPI()

    @app3.get("/override-app")
    async def override_ep() -> dict[str, str]:
        return {"orig": "yes"}

    ov_route = next(
        r for r in app3.routes if isinstance(r, APIRoute) and r.path == "/override-app"
    )
    assert "app" not in ov_route.__dict__

    async def custom_asgi(scope: Any, receive: Any, send: Any) -> None:
        resp = JSONResponse({"custom": True})
        await resp(scope, receive, send)

    ov_route.app = custom_asgi
    assert TestClient(app3).get("/override-app").json() == {"custom": True}

    # Subclass overriding get_route_handler() still invokes it eagerly in __init__
    eager_init_calls = 0

    class _CustomRoute(APIRoute):
        def get_route_handler(
            self,
        ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            nonlocal eager_init_calls
            eager_init_calls += 1
            return super().get_route_handler()

    sub_custom = APIRouter(route_class=_CustomRoute)

    @sub_custom.get("/c")
    async def c_ep() -> dict[str, bool]:
        return {"c": True}

    assert eager_init_calls == 1
    assert "app" in sub_custom.routes[0].__dict__

    # Monkeypatching get_request_handler before route creation triggers eager build
    patched_calls = 0
    orig_grh = fastapi_routing.get_request_handler

    def _patched_grh(*args: Any, **kwargs: Any) -> Any:
        nonlocal patched_calls
        patched_calls += 1
        return orig_grh(*args, **kwargs)

    monkeypatch.setattr(fastapi_routing, "get_request_handler", _patched_grh)
    app4 = FastAPI()

    @app4.get("/p")
    async def p_ep() -> dict[str, bool]:
        return {"p": True}

    assert patched_calls == 1
    p_route = next(r for r in app4.routes if isinstance(r, APIRoute) and r.path == "/p")
    assert "app" in p_route.__dict__


# ---------------------------------------------------------------------------
# 2. Non-streaming handlers do not allocate _serialize_stream_data closure
# ---------------------------------------------------------------------------


def test_pr46_non_streaming_handler_omits_stream_serializer_closure() -> None:
    app = FastAPI()

    @app.get("/rest", response_model=_ItemOut)
    async def rest_ep() -> _ItemOut:
        return _ItemOut(id=1, name="rest")

    @app.get("/jsonl")
    async def jsonl_ep() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=1, name="j1")
        yield _ItemOut(id=2, name="j2")

    @app.get("/sse", response_class=EventSourceResponse)
    async def sse_ep() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=3, name="s1")

    rest_route = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/rest"
    )
    handler = rest_route.get_route_handler()
    closure_objs = [
        c.cell_contents for c in (getattr(handler, "__closure__", None) or ())
    ]
    assert not any(
        callable(obj) and getattr(obj, "__name__", None) == "_serialize_stream_data"
        for obj in closure_objs
    )

    client = TestClient(app)
    assert client.get("/rest").json() == {"id": 1, "name": "rest"}
    assert client.get("/jsonl").text == '{"id":1,"name":"j1"}\n{"id":2,"name":"j2"}\n'
    assert client.get("/sse").text == 'data: {"id":3,"name":"s1"}\n\n'


# ---------------------------------------------------------------------------
# 3. Single-pass endpoint signature + return annotation extraction
# ---------------------------------------------------------------------------


def test_pr46_single_pass_endpoint_signature_and_return_annotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    orig_inspect_sig = inspect.signature
    sig_calls: list[Any] = []

    def _counting_sig(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        sig_calls.append(obj)
        return orig_inspect_sig(obj, *args, **kwargs)

    app = FastAPI()

    def _ep_dict(q: int = 1) -> dict[str, int]:
        return {"q": q}

    def _ep_response() -> Response:
        return Response(content=b"ok")

    async def _ep_stream() -> AsyncIterator[_ItemOut]:
        yield _ItemOut(id=7, name="stream")

    monkeypatch.setattr(inspect, "signature", _counting_sig)
    app.get("/dict")(_ep_dict)
    app.get("/resp")(_ep_response)
    app.get("/stream")(_ep_stream)
    monkeypatch.undo()

    # Each endpoint must be inspected via inspect.signature AT MOST ONCE
    assert sig_calls.count(_ep_dict) == 1
    assert sig_calls.count(_ep_response) == 1
    assert sig_calls.count(_ep_stream) == 1

    # Verify inferred response_model & stream_item_type match 100%
    r_dict = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/dict"
    )
    r_resp = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/resp"
    )
    r_stream = next(
        r for r in app.routes if isinstance(r, APIRoute) and r.path == "/stream"
    )
    assert r_dict.response_model == dict[str, int]
    assert r_resp.response_model is None
    assert r_stream.response_model is None
    assert r_stream.stream_item_type is _ItemOut

    # Monkeypatching get_typed_return_annotation must still be respected
    custom_ret_calls = 0

    def _patched_ret(call: Any) -> Any:
        nonlocal custom_ret_calls
        custom_ret_calls += 1
        return _ItemOut

    monkeypatch.setattr(fastapi_routing, "get_typed_return_annotation", _patched_ret)
    app2 = FastAPI()

    @app2.get("/patched-ret")
    async def patched_ret_ep() -> dict[str, int]:
        return {"a": 1}

    assert custom_ret_calls == 1
    r_p = next(
        r for r in app2.routes if isinstance(r, APIRoute) and r.path == "/patched-ret"
    )
    assert r_p.response_model is _ItemOut
