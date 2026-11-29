import cProfile
import pstats
from typing import Any

import fastapi.routing as routing_mod
import pytest
from fastapi import BackgroundTasks, FastAPI, Response
from fastapi.exceptions import ResponseValidationError
from fastapi.testclient import TestClient
from pydantic import BaseModel


class _OrderOut(BaseModel):
    ok: bool
    id: int


def test_async_handler_skips_wrapper_coroutines_and_response_args_dict() -> None:
    app = FastAPI()
    bg_ran: list[str] = []

    @app.get("/health")
    async def health() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/order", response_model=_OrderOut, status_code=201)
    async def get_order(bg: BackgroundTasks) -> dict[str, Any]:
        bg.add_task(bg_ran.append, "order")
        return {"ok": True, "id": 7}

    with TestClient(app) as client:
        # Warm up
        assert client.get("/health").json() == {"ok": True}
        r = client.get("/order")
        assert r.status_code == 201
        assert r.json() == {"ok": True, "id": 7}
        bg_ran.clear()

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(5):
            assert client.get("/health").json() == {"ok": True}
            r2 = client.get("/order")
            assert r2.status_code == 201
            assert r2.json() == {"ok": True, "id": 7}
        pr.disable()

    assert bg_ran == ["order"] * 5

    ps: Any = pstats.Stats(pr)
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "fastapi" in filename and "routing.py" in filename:
            assert funcname != "run_endpoint_function", (
                f"run_endpoint_function was called {nc} times"
            )
            assert funcname != "serialize_response", (
                f"serialize_response was called {nc} times"
            )
            assert funcname != "_build_response_args", (
                f"_build_response_args was called {nc} times"
            )
        if "fastapi" in filename and "utils.py" in filename:
            assert funcname != "is_body_allowed_for_status_code", (
                f"is_body_allowed_for_status_code was called {nc} times"
            )


def test_handler_response_parity_204_dep_response_validation_error_and_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.delete("/empty", status_code=204)
    async def delete_empty() -> None:
        return None

    @app.get("/dep-resp")
    async def dep_resp(response: Response) -> dict[str, str]:
        response.headers["X-Custom"] = "yes"
        response.status_code = 204
        return {"ignored": "body"}

    @app.get("/bad-model", response_model=_OrderOut)
    async def bad_model() -> dict[str, Any]:
        return {"ok": True, "id": "not-an-int"}

    @app.get("/ok", response_model=_OrderOut)
    async def ok_ep() -> dict[str, Any]:
        return {"ok": True, "id": 1}

    with TestClient(app) as client:
        r204 = client.delete("/empty")
        assert r204.status_code == 204
        assert r204.content == b""

        r_dep = client.get("/dep-resp")
        assert r_dep.status_code == 204
        assert r_dep.headers["x-custom"] == "yes"
        assert r_dep.content == b""

        with pytest.raises(ResponseValidationError) as exc_info:
            client.get("/bad-model")
        assert exc_info.value.endpoint_ctx is not None

        # Monkeypatching run_endpoint_function falls back cleanly
        hits: list[str] = []
        orig_run = routing_mod.run_endpoint_function

        async def spy_run(*args: Any, **kwargs: Any) -> Any:
            hits.append("run_endpoint_function")
            return await orig_run(*args, **kwargs)

        monkeypatch.setattr(routing_mod, "run_endpoint_function", spy_run)
        assert client.get("/ok").json() == {"ok": True, "id": 1}
        assert hits == ["run_endpoint_function"]
        monkeypatch.undo()

        # Monkeypatching serialize_response falls back cleanly
        orig_ser = routing_mod.serialize_response

        async def spy_ser(*args: Any, **kwargs: Any) -> Any:
            hits.append("serialize_response")
            return await orig_ser(*args, **kwargs)

        monkeypatch.setattr(routing_mod, "serialize_response", spy_ser)
        hits.clear()
        assert client.get("/ok").json() == {"ok": True, "id": 1}
        assert hits == ["serialize_response"]
