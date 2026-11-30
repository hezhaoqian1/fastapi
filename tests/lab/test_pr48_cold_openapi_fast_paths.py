import json
import os
import subprocess
import sys
from enum import Enum
from typing import Any

import fastapi._compat.v2 as compat_v2
import fastapi.encoders as fastapi_encoders
import pytest
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, ConfigDict


class _StatusEnum(Enum):
    active = "active"
    done = "done"


class _NestedMeta(BaseModel):
    tag: str
    status: _StatusEnum = _StatusEnum.active


class _ItemOut(BaseModel):
    id: int
    name: str
    meta: _NestedMeta | None = None
    note: str | None = None


class _ExtraAllowed(BaseModel):
    model_config = ConfigDict(extra="allow")
    a: int
    b: str | None = None
    items: list[int | None] = []
    nested_dicts: list[dict[str, int | None]] = []


# ---------------------------------------------------------------------------
# 1. get_flat_models_from_model skips throwaway ModelField builds & honors monkeypatch
# ---------------------------------------------------------------------------


def test_pr48_flat_models_skips_throwaway_model_fields_and_respects_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    @app.get("/items", response_model=list[_ItemOut])
    async def list_items() -> list[_ItemOut]:
        return []

    # Verify default app.openapi() builds ZERO throwaway ModelFields during
    # get_flat_models_from_model while still discovering all nested models/enums
    mf_builds = 0
    orig_post_init = compat_v2.ModelField.__post_init__

    def _spy_post_init(self: Any) -> None:
        nonlocal mf_builds
        mf_builds += 1
        orig_post_init(self)

    monkeypatch.setattr(compat_v2.ModelField, "__post_init__", _spy_post_init)
    schema_default = app.openapi()
    flat_found = compat_v2.get_flat_models_from_model(_ItemOut, known_models={_ItemOut})
    monkeypatch.undo()
    assert mf_builds == 0
    assert flat_found == {_ItemOut, _NestedMeta, _StatusEnum}
    assert {"_ItemOut", "_NestedMeta", "_StatusEnum"}.issubset(
        schema_default["components"]["schemas"]
    )

    # Monkeypatching compat_v2.get_model_fields MUST still be honored
    gmf_calls = 0
    orig_gmf = compat_v2.get_model_fields

    def _patched_gmf(model: Any) -> Any:
        nonlocal gmf_calls
        gmf_calls += 1
        return orig_gmf(model)

    monkeypatch.setattr(compat_v2, "get_model_fields", _patched_gmf)
    app.openapi_schema = None
    schema_patched = app.openapi()
    assert gmf_calls >= 2
    assert schema_patched == schema_default


# ---------------------------------------------------------------------------
# 2. fastapi.openapi.models defers build at import time & validates cleanly
# ---------------------------------------------------------------------------


def test_pr48_openapi_models_defer_build_and_full_validation_parity() -> None:
    env = dict(os.environ)
    env["PYDANTIC_DISABLE_PLUGINS"] = "__all__"
    code = """
import concurrent.futures, json, threading
import fastapi.openapi.models as m
from pydantic import TypeAdapter

pre_complete = {
    name: getattr(getattr(m, name), "__pydantic_complete__", None)
    for name in (
        "Contact", "License", "Info", "Server", "Reference", "Discriminator",
        "Schema", "Encoding", "MediaType", "Parameter", "Header", "RequestBody",
        "Response", "Operation", "PathItem", "Components", "Tag", "OpenAPI",
    )
}
# Subclass & extra-config parity
is_sub_ok = issubclass(m.OpenAPI, m.BaseModelWithConfig) and issubclass(
    m.Schema, m.BaseModelWithConfig
)
ref_extra = m.Reference.model_config.get("extra")
disc_extra = m.Discriminator.model_config.get("extra")

# 16-thread cold concurrent OpenAPI(**payload) first build BEFORE warming OpenAPI
payload = {
    "openapi": "3.1.0",
    "info": {"title": "T", "version": "1.0", "contact": {"email": "a@example.com"}},
    "paths": {"/x": {"get": {"responses": {"200": {"description": "ok"}}}}},
}
barrier = threading.Barrier(16)
def _build():
    barrier.wait()
    return m.OpenAPI(**payload).info.title

with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
    titles = [f.result() for f in [pool.submit(_build) for _ in range(16)]]

# Instantiate & validate recursive/forward-ref models directly
s = m.Schema.model_validate({
    "type": "object",
    "properties": {"self": {"type": "string"}},
    "additionalProperties": False,
})
enc = m.Encoding.model_validate({
    "contentType": "application/json",
    "headers": {"X-Rate": {"description": "rate", "schema": {"type": "integer"}}},
})
op = m.Operation.model_validate({
    "responses": {"200": {"description": "ok"}},
    "callbacks": {"onEvent": {"{$request.body#/url}": {"post": {"responses": {"200": {"description": "ok"}}}}}},
})
ta_schema = TypeAdapter(m.OpenAPI).json_schema()

print(json.dumps({
    "pre_complete": pre_complete,
    "is_sub_ok": is_sub_ok,
    "ref_extra": ref_extra,
    "disc_extra": disc_extra,
    "schema_type": s.type,
    "enc_ct": enc.contentType,
    "op_cb": "onEvent" in (op.callbacks or {}),
    "ta_has_props": "properties" in ta_schema,
    "titles_ok": titles == ["T"] * 16,
}))
"""
    cp = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    res = json.loads(cp.stdout.strip().splitlines()[-1])
    pre = res["pre_complete"]
    eager_fwd_ref_models = {"Schema", "Encoding", "Operation"}
    assert all(pre[name] is True for name in eager_fwd_ref_models), (
        f"Forward-ref models must be rebuilt: {pre}"
    )
    assert all(
        pre[name] is False for name in pre if name not in eager_fwd_ref_models
    ), f"Unexpected eagerly built models: {pre}"
    assert res["is_sub_ok"] is True
    assert res["ref_extra"] is None
    assert res["disc_extra"] is None
    assert res["schema_type"] == "object"
    assert res["enc_ct"] == "application/json"
    assert res["op_cb"] is True
    assert res["ta_has_props"] is True
    assert res["titles_ok"] is True


# ---------------------------------------------------------------------------
# 3. jsonable_encoder exclude_none=True clean-dict fast path & edge parity
# ---------------------------------------------------------------------------


def test_pr48_jsonable_encoder_exclude_none_clean_dict_fast_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    encode_dict_calls = 0
    orig_encode_dict = fastapi_encoders._encode_dict

    def _spy_encode_dict(*args: Any, **kwargs: Any) -> Any:
        nonlocal encode_dict_calls
        encode_dict_calls += 1
        return orig_encode_dict(*args, **kwargs)

    monkeypatch.setattr(fastapi_encoders, "_encode_dict", _spy_encode_dict)

    # Clean BaseModel (and list[BaseModel]) with exclude_none=True skips _encode_dict
    clean = _ExtraAllowed(a=1, b=None, items=[1, None, 2], nested_dicts=[{"k": 3}])
    encoded_clean = jsonable_encoder(clean, exclude_none=True)
    assert encoded_clean == {"a": 1, "items": [1, None, 2], "nested_dicts": [{"k": 3}]}
    assert encode_dict_calls == 0

    encoded_list = jsonable_encoder([clean, clean], exclude_none=True)
    assert encoded_list == [encoded_clean, encoded_clean]
    assert encode_dict_calls == 0

    # Copy-on-write BaseModel: raw dict inside extra field with None value strips None
    # WITHOUT calling _encode_dict AND without mutating shared dicts
    shared_extra: dict[str, Any] = {"keep": 1, "drop": None}
    dirty_none = _ExtraAllowed(a=1, raw_extra=shared_extra)
    assert jsonable_encoder(dirty_none, exclude_none=True) == {
        "a": 1,
        "items": [],
        "nested_dicts": [],
        "raw_extra": {"keep": 1},
    }
    assert shared_extra == {"keep": 1, "drop": None}
    assert encode_dict_calls == 0

    # Dict inside list containing None value strips None via COW without _encode_dict
    dirty_list_dict = _ExtraAllowed(a=2, nested_dicts=[{"x": 1, "y": None}])
    assert jsonable_encoder(dirty_list_dict, exclude_none=True) == {
        "a": 2,
        "items": [],
        "nested_dicts": [{"x": 1}],
    }
    assert encode_dict_calls == 0

    # _sa* key in extra dict respects sqlalchemy_safe
    sa_model = _ExtraAllowed(a=3, _sa_instance_state="secret")
    assert "_sa_instance_state" not in jsonable_encoder(
        sa_model, exclude_none=True, sqlalchemy_safe=True
    )
    assert (
        jsonable_encoder(sa_model, exclude_none=True, sqlalchemy_safe=False)[
            "_sa_instance_state"
        ]
        == "secret"
    )
    assert encode_dict_calls == 0

    # Non-JSON value returned by model_dump (e.g. tuple from custom model_dump)
    # cleanly bails out to _encode_dict
    class _CustomDumpModel(BaseModel):
        a: int

        def model_dump(self, **kwargs: Any) -> dict[str, Any]:
            return {"a": self.a, "pair": (1, 2), "drop": None}

    encoded_fb = jsonable_encoder(_CustomDumpModel(a=4), exclude_none=True)
    assert encoded_fb == {"a": 4, "pair": [1, 2]}
    assert encode_dict_calls > 0
