from collections.abc import AsyncIterator, Iterator, MutableMapping
from contextlib import asynccontextmanager as std_asynccontextmanager
from contextlib import contextmanager as std_contextmanager
from typing import Annotated, Any

import fastapi.dependencies.utils as dep_utils
import pytest
from fastapi import APIRouter, Depends, FastAPI, File, UploadFile
from fastapi.routing import _IncludedRouter
from fastapi.testclient import TestClient


def test_flattened_route_non_dict_fastapi_scope_raises_assertion_error() -> None:
    import asyncio

    app = FastAPI()
    router = APIRouter(prefix="/v1")
    endpoint_called = False

    @router.get("/ping")
    async def ping() -> dict[str, bool]:
        nonlocal endpoint_called
        endpoint_called = True
        return {"ok": True}

    app.include_router(router)

    # Warm flattened dispatch table
    with TestClient(app) as client:
        assert client.get("/v1/ping").json() == {"ok": True}
    endpoint_called = False

    # Injecting scope["fastapi"] = None through full app (with middleware stack)
    # must fail with AssertionError before reaching the endpoint, matching _get_fastapi_scope.
    async def _run() -> None:
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/v1/ping",
            "raw_path": b"/v1/ping",
            "query_string": b"",
            "headers": [],
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
            "fastapi": None,
        }

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(_message: MutableMapping[str, Any]) -> None:
            pass

        await app(scope, receive, send)

    with pytest.raises(AssertionError):
        asyncio.run(_run())
    assert endpoint_called is False


def test_post_warmup_include_context_form_limits_rebind_invalidates_flat_cache() -> (
    None
):
    app = FastAPI()
    router = APIRouter(prefix="/upload")

    @router.post("/files")
    async def upload_files(
        files: list[UploadFile] = File(...),
    ) -> dict[str, int]:
        return {"count": len(files)}

    app.include_router(router)

    with TestClient(app) as client:
        # Warm flattened dispatch cache while form_limits is empty
        resp = client.post(
            "/upload/files",
            files=[
                ("files", ("a.txt", b"a", "text/plain")),
                ("files", ("b.txt", b"b", "text/plain")),
            ],
        )
        assert resp.status_code == 200
        assert resp.json() == {"count": 2}

        # Rebind include_context.form_limits after warmup
        included = [r for r in app.router.routes if isinstance(r, _IncludedRouter)]
        assert len(included) == 1
        included[0].include_context.form_limits = {"max_files": 1}

        resp2 = client.post(
            "/upload/files",
            files=[
                ("files", ("a.txt", b"a", "text/plain")),
                ("files", ("b.txt", b"b", "text/plain")),
            ],
        )
        assert resp2.status_code == 400


def test_monkeypatched_dep_utils_contextmanagers_bypass_cached_cm_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    hits: list[str] = []

    async def async_gen_dep() -> AsyncIterator[str]:
        yield "async-val"

    def sync_gen_dep() -> Iterator[str]:
        yield "sync-val"

    @app.get("/gens")
    async def gens(
        a: Annotated[str, Depends(async_gen_dep)],
        s: Annotated[str, Depends(sync_gen_dep)],
    ) -> dict[str, str]:
        return {"a": a, "s": s}

    with TestClient(app) as client:
        # Warm runtime cache & compiled plan first
        assert client.get("/gens").json() == {"a": "async-val", "s": "sync-val"}

        def custom_acm(func: Any) -> Any:
            hits.append("acm")
            return std_asynccontextmanager(func)

        def custom_cm(func: Any) -> Any:
            hits.append("cm")
            return std_contextmanager(func)

        monkeypatch.setattr(dep_utils, "asynccontextmanager", custom_acm)
        monkeypatch.setattr(dep_utils, "contextmanager", custom_cm)

        assert client.get("/gens").json() == {"a": "async-val", "s": "sync-val"}
        assert hits == ["acm", "cm"]
