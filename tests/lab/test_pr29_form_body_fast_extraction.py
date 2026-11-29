import asyncio
import cProfile
import pstats
from typing import Annotated, Any

from fastapi import Body, FastAPI, File, Form, UploadFile, params
from fastapi.dependencies.utils import request_body_to_args
from fastapi.testclient import TestClient
from fastapi.utils import create_model_field
from pydantic import AliasChoices, BaseModel, ConfigDict
from pydantic.fields import FieldInfo
from starlette.datastructures import FormData


class LoginFormModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str
    password: str
    tags: list[str] = []


class AltFormModelA(BaseModel):
    kind: str = "a"
    a_val: int


class AltFormModelB(BaseModel):
    kind: str = "b"
    b_val: str


def test_multi_form_extraction_skips_redundant_metadata_and_generators() -> None:
    app = FastAPI()

    @app.post("/login")
    async def login(
        username: Annotated[
            str, Form(validation_alias=AliasChoices("username", "user"))
        ],
        password: Annotated[str, Form()],
        grant_type: Annotated[str, Form()] = "password",
        scope: Annotated[str, Form()] = "",
    ) -> dict[str, str]:
        return {
            "username": username,
            "grant_type": grant_type,
            "scope": scope,
            "pw_len": str(len(password)),
        }

    with TestClient(app) as client:
        # Warmup
        r = client.post(
            "/login",
            data={"username": "alice", "password": "secret", "scope": "read"},
        )
        assert r.status_code == 200
        assert r.json() == {
            "username": "alice",
            "grant_type": "password",
            "scope": "read",
            "pw_len": "6",
        }
        # Secondary AliasChoices lookup
        r_alias = client.post(
            "/login",
            data={"user": "bob", "password": "pw"},
        )
        assert r_alias.status_code == 200
        assert r_alias.json() == {
            "username": "bob",
            "grant_type": "password",
            "scope": "",
            "pw_len": "2",
        }
        # Validation error preserves exact body loc
        r_err = client.post("/login", data={"username": "alice"})
        assert r_err.status_code == 422
        assert r_err.json()["detail"][0]["loc"] == ["body", "password"]

        pr = cProfile.Profile()
        pr.enable()
        for _ in range(10):
            resp = client.post(
                "/login",
                data={"username": "alice", "password": "secret", "scope": "read"},
            )
            assert resp.status_code == 200
        pr.disable()

    ps: Any = pstats.Stats(pr)
    forbidden_funcs = {
        "_get_form_models",
        "_get_param_aliases",
        "_should_embed_body_fields",
        "_extract_form_body",
        "_extract_form_items",
        "_get_multidict_extras",
        "_is_empty_file_input",
    }
    observed: dict[str, int] = {}
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps.stats.items():
        if "dependencies" in filename and funcname in forbidden_funcs:
            observed[funcname] = observed.get(funcname, 0) + nc
    assert observed == {}, f"Unexpected per-request form metadata calls: {observed}"


def test_form_models_unions_files_and_embedded_json_parity() -> None:
    app = FastAPI()

    @app.post("/form-model")
    async def form_model_ep(
        data: Annotated[LoginFormModel, Form()],
    ) -> dict[str, Any]:
        return data.model_dump()

    @app.post("/nullable-form-model")
    async def nullable_form_model_ep(
        data: Annotated[LoginFormModel | None, Form()] = None,
    ) -> dict[str, Any]:
        return {"present": data is not None}

    @app.post("/union-form")
    async def union_form_ep(
        data: Annotated[AltFormModelA | AltFormModelB, Form()],
    ) -> dict[str, Any]:
        return data.model_dump()

    @app.post("/files")
    async def files_ep(
        raw: Annotated[bytes, File()],
        uploads: Annotated[list[UploadFile], File()],
        note: Annotated[str, Form()] = "none",
    ) -> dict[str, Any]:
        return {
            "raw_len": len(raw),
            "names": [u.filename for u in uploads],
            "note": note,
        }

    @app.post("/embedded")
    async def embedded_ep(
        a: Annotated[int, Body(embed=True)],
        b: Annotated[str, Body(validation_alias=AliasChoices("b", "beta"))] = "d",
    ) -> dict[str, Any]:
        return {"a": a, "b": b}

    with TestClient(app) as client:
        # Form model valid + extra="forbid"
        r1 = client.post(
            "/form-model",
            data={"username": "u1", "password": "p1", "tags": ["x", "y"]},
        )
        assert r1.status_code == 200
        assert r1.json() == {"username": "u1", "password": "p1", "tags": ["x", "y"]}

        r1_extra = client.post(
            "/form-model",
            data={"username": "u1", "password": "p1", "unexpected": "1"},
        )
        assert r1_extra.status_code == 422

        # Nullable form model omitted vs provided
        assert client.post("/nullable-form-model", data={}).json() == {"present": False}
        assert client.post(
            "/nullable-form-model", data={"username": "u1", "password": "p1"}
        ).json() == {"present": True}

        # Union form model
        assert client.post("/union-form", data={"kind": "a", "a_val": "7"}).json() == {
            "kind": "a",
            "a_val": 7,
        }
        assert client.post("/union-form", data={"kind": "b", "b_val": "hi"}).json() == {
            "kind": "b",
            "b_val": "hi",
        }

        # Bytes File + UploadFile list
        r_files = client.post(
            "/files",
            files=[
                ("raw", ("raw.bin", b"12345", "application/octet-stream")),
                ("uploads", ("one.txt", b"a", "text/plain")),
                ("uploads", ("two.txt", b"bc", "text/plain")),
            ],
            data={"note": "ok"},
        )
        assert r_files.status_code == 200
        assert r_files.json() == {
            "raw_len": 5,
            "names": ["one.txt", "two.txt"],
            "note": "ok",
        }

        # Empty browser file input skipped by _is_empty_file_input
        r_empty_file = client.post(
            "/files",
            headers={"content-type": "multipart/form-data; boundary=BOUND"},
            content=(
                b"--BOUND\r\n"
                b'Content-Disposition: form-data; name="raw"; filename="raw.bin"\r\n'
                b"Content-Type: application/octet-stream\r\n\r\n"
                b"12345\r\n"
                b"--BOUND\r\n"
                b'Content-Disposition: form-data; name="uploads"; filename="one.txt"\r\n'
                b"Content-Type: text/plain\r\n\r\n"
                b"a\r\n"
                b"--BOUND\r\n"
                b'Content-Disposition: form-data; name="uploads"; filename=""\r\n'
                b"Content-Type: application/octet-stream\r\n\r\n"
                b"\r\n"
                b"--BOUND--\r\n"
            ),
        )
        assert r_empty_file.status_code == 200
        assert r_empty_file.json() == {
            "raw_len": 5,
            "names": ["one.txt"],
            "note": "none",
        }

        # Embedded JSON body + AliasChoices + non-dict error
        assert client.post("/embedded", json={"a": 3, "beta": "z"}).json() == {
            "a": 3,
            "b": "z",
        }
        assert client.post("/embedded", json=[1, 2, 3]).status_code == 422


def test_request_body_to_args_direct_plain_field_and_duplicate_name_parity() -> None:
    plain_field = create_model_field(
        name="item",
        type_=int,
        field_info=FieldInfo(annotation=int, alias="item_id"),
    )
    values, errors = asyncio.run(
        request_body_to_args([plain_field], {"item_id": "42"}, embed_body_fields=True)
    )
    assert errors == []
    assert values == {"item": 42}

    # Duplicate field names with FormData preserve last-extracted value semantics
    f1 = create_model_field(
        name="shared",
        type_=str,
        field_info=params.Form(annotation=str, alias="first"),
    )
    f2 = create_model_field(
        name="shared",
        type_=str,
        field_info=params.Form(annotation=str, alias="second"),
    )
    form = FormData([("first", "one"), ("second", "two")])
    dup_values, dup_errors = asyncio.run(
        request_body_to_args([f1, f2], form, embed_body_fields=True)
    )
    assert dup_errors == []
    assert dup_values == {"shared": "two"}
