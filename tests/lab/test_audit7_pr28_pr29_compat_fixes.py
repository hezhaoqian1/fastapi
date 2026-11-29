from contextlib import contextmanager
from typing import Any

import fastapi.dependencies.models as dep_models
import fastapi.dependencies.utils as dep_utils
import pytest
from fastapi import APIRouter, Depends, FastAPI, File, Form
from fastapi.routing import _IncludedRouter
from fastapi.testclient import TestClient
from pydantic import BaseModel


def test_p1_file_bytes_and_bytes_sequence_union_returns_200() -> None:
    app = FastAPI()

    @app.post("/upload-direct")
    async def upload_direct(
        file: list[bytes] | bytes = File(),
    ) -> dict[str, Any]:
        return {
            "val": [x.decode() for x in file]
            if isinstance(file, list)
            else file.decode()
        }

    @app.post("/upload-optional")
    async def upload_optional(
        file: list[bytes] | bytes | None = File(None),
    ) -> dict[str, Any]:
        if file is None:
            return {"val": None}
        return {
            "val": [x.decode() for x in file]
            if isinstance(file, list)
            else file.decode()
        }

    class UploadForm(BaseModel):
        files: list[bytes] | bytes = File()

    @app.post("/upload-form-model")
    async def upload_form_model(
        form: UploadForm = Form(),
    ) -> dict[str, Any]:
        val = form.files
        return {
            "val": [x.decode() for x in val] if isinstance(val, list) else val.decode()
        }

    client = TestClient(app)
    r1 = client.post(
        "/upload-direct",
        files=[("file", ("a.txt", b"hello", "text/plain"))],
    )
    assert r1.status_code == 200, r1.text
    assert r1.json() == {"val": ["hello"]}

    r2 = client.post(
        "/upload-direct",
        files=[
            ("file", ("a.txt", b"one", "text/plain")),
            ("file", ("b.txt", b"two", "text/plain")),
        ],
    )
    assert r2.status_code == 200, r2.text
    assert r2.json() == {"val": ["one", "two"]}

    r3 = client.post(
        "/upload-optional",
        files=[("file", ("a.txt", b"opt", "text/plain"))],
    )
    assert r3.status_code == 200, r3.text
    assert r3.json() == {"val": ["opt"]}

    r4 = client.post("/upload-optional")
    assert r4.status_code == 200, r4.text
    assert r4.json() == {"val": None}

    r5 = client.post(
        "/upload-form-model",
        files=[("files", ("a.txt", b"model", "text/plain"))],
    )
    assert r5.status_code == 200, r5.text
    assert r5.json() == {"val": ["model"]}


def test_p2_sync_contextmanager_monkeypatch_no_double_wrap_and_no_stale_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str]] = []

    def patched_cm(fn: Any) -> Any:
        calls.append(("wrap", fn.__name__))
        real = contextmanager(fn)

        def wrapped(*args: Any, **kwargs: Any) -> Any:
            calls.append(("call", fn.__name__))
            return real(*args, **kwargs)

        return wrapped

    app = FastAPI()

    def sync_dep() -> Any:
        yield "ok"

    @app.get("/t")
    def ep(v: str = Depends(sync_dep)) -> dict[str, str]:
        return {"v": v}

    client = TestClient(app)

    # Patching dep_models.contextmanager before first resolution must wrap ONCE
    # (not twice) and must NOT leave a stale wrapper cached after unpatching.
    monkeypatch.setattr(dep_models, "contextmanager", patched_cm)
    r1 = client.get("/t")
    assert r1.status_code == 200
    assert r1.json() == {"v": "ok"}
    assert calls == [("wrap", "sync_dep"), ("call", "sync_dep")]

    monkeypatch.undo()
    calls.clear()
    r2 = client.get("/t")
    assert r2.status_code == 200
    assert r2.json() == {"v": "ok"}
    assert calls == []

    # Patching dep_utils.contextmanager alone must still intercept cleanly.
    monkeypatch.setattr(dep_utils, "contextmanager", patched_cm)
    r3 = client.get("/t")
    assert r3.status_code == 200
    assert r3.json() == {"v": "ok"}
    assert calls == [("wrap", "sync_dep"), ("call", "sync_dep")]


def test_p3_router_include_context_delattr_then_setattr_invalidates_dispatch() -> None:
    app = FastAPI()
    sub = APIRouter()

    @sub.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    app.include_router(sub, prefix="/v1")
    client = TestClient(app)
    assert client.get("/v1/ping").status_code == 200

    included = [r for r in app.router.routes if isinstance(r, _IncludedRouter)]
    assert len(included) == 1
    ctx = included[0].include_context
    del ctx.prefix
    assert client.get("/ping").status_code == 200
    assert client.get("/v1/ping").status_code == 404

    ctx.prefix = "/v2"
    assert client.get("/v2/ping").status_code == 200
    assert client.get("/ping").status_code == 404
