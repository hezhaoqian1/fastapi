import subprocess
import sys
from typing import Annotated, Any

import pytest
from fastapi._compat import v2 as compat_v2
from pydantic import ValidationError
from pydantic.fields import FieldInfo


def _run_fresh_python(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )


def test_audit13_f1_openapi_deferred_models_subclass_and_create_model() -> None:
    """[13-F1] External subclassing & create_model() of Schema/Operation/Encoding
    must succeed even before parent models are first instantiated.
    """
    code = r"""
from pydantic import ConfigDict, create_model
from fastapi.openapi.models import Encoding, Operation, Schema

class MySchema(Schema):
    custom: int = 1

class MySchemaEager(Schema):
    model_config = ConfigDict(defer_build=False)
    custom: int = 1

class MyOperation(Operation):
    custom: int = 1

class MyEncoding(Encoding):
    custom: int = 1

DynSchema = create_model("DynSchema", __base__=Schema, custom=(int, 1))
DynOperation = create_model("DynOperation", __base__=Operation, custom=(int, 1))
DynEncoding = create_model("DynEncoding", __base__=Encoding, custom=(int, 1))

for cls in (
    MySchema,
    MySchemaEager,
    MyOperation,
    MyEncoding,
    DynSchema,
    DynOperation,
    DynEncoding,
):
    inst = cls()
    assert inst.custom == 1
    validated = cls.model_validate({})
    assert validated.custom == 1
    js = cls.model_json_schema()
    assert isinstance(js, dict)
    cls.model_rebuild(force=True)
"""
    proc = _run_fresh_python(code)
    assert proc.returncode == 0, (
        f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )


def test_audit13_f2_openapi_deferred_models_resolved_fields_and_flat_models() -> None:
    """[13-F2] Schema/Encoding/Operation model_fields must have resolved annotations
    so get_flat_models_from_model() finds Header & PathItem before instantiation.
    """
    code = r"""
from typing import ForwardRef
from fastapi._compat.v2 import get_flat_models_from_model
from fastapi.openapi.models import (
    Discriminator,
    Encoding,
    Header,
    MediaType,
    Operation,
    PathItem,
    Schema,
    XML,
)

for cls in (Schema, Encoding, Operation):
    assert cls.__pydantic_fields_complete__ is True, f"{cls.__name__} fields incomplete"
    for fname, finfo in cls.model_fields.items():
        ann = finfo.annotation
        assert not isinstance(ann, (str, ForwardRef)), (
            f"{cls.__name__}.{fname} has unresolved annotation {ann!r}"
        )

enc_models = get_flat_models_from_model(Encoding)
for expected in (Header, MediaType, Schema, Discriminator, XML):
    assert expected in enc_models, f"Missing {expected.__name__} from Encoding flat models"

op_models = get_flat_models_from_model(Operation)
assert PathItem in op_models, "Missing PathItem from Operation flat models"
"""
    proc = _run_fresh_python(code)
    assert proc.returncode == 0, (
        f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )


def test_audit13_f3_openapi_deferred_models_signature_and_depends() -> None:
    """[13-F3] inspect.signature() and Depends() on deferred OpenAPI models must
    expose real model fields even before first instantiation.
    """
    code = r"""
import inspect
from fastapi import Depends, FastAPI
from fastapi.openapi.models import Contact, Info, OpenAPI, Reference, Schema

ref_sig = inspect.signature(Reference)
assert "ref" in ref_sig.parameters, f"Bad Reference sig: {ref_sig}"
assert "data" not in ref_sig.parameters, f"Bogus data param in Reference sig: {ref_sig}"

contact_sig = inspect.signature(Contact)
assert {"name", "url", "email"} <= set(contact_sig.parameters), f"Bad Contact sig: {contact_sig}"

info_sig = inspect.signature(Info)
assert {"title", "version"} <= set(info_sig.parameters), f"Bad Info sig: {info_sig}"

openapi_sig = inspect.signature(OpenAPI)
assert {"openapi", "info", "paths"} <= set(openapi_sig.parameters), f"Bad OpenAPI sig: {openapi_sig}"

schema_sig = inspect.signature(Schema)
assert {"type", "properties"} <= set(schema_sig.parameters), f"Bad Schema sig: {schema_sig}"

app = FastAPI()

@app.get("/r")
def ep_ref(ref: Reference = Depends()):
    return ref

@app.get("/c")
def ep_contact(contact: Contact = Depends()):
    return contact

spec = app.openapi()
r_params = {p["name"] for p in spec["paths"]["/r"]["get"]["parameters"]}
c_params = {p["name"] for p in spec["paths"]["/c"]["get"]["parameters"]}
assert r_params == {"ref"}, f"Unexpected /r params: {r_params}"
assert {"name", "url", "email"} <= c_params, f"Unexpected /c params: {c_params}"

# Subclassing Contact AFTER Contact has already been built must still expose new fields
class SubContact(Contact):
    custom: int = 1

class SubSchema(Schema):
    custom: int = 1

class UnresolvedSub(Contact):
    missing: "NonExistentForwardTypeXYZ"

assert "custom" in inspect.signature(SubContact).parameters
assert "custom" in inspect.signature(SubSchema).parameters
assert not hasattr(Contact(), "__signature__")
assert inspect.signature(UnresolvedSub) is not None
"""
    proc = _run_fresh_python(code)
    assert proc.returncode == 0, (
        f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )


def test_audit13_f4_pydantic_general_metadata_preserves_insertion_order() -> None:
    """[13-F4] _canonicalize_cacheable_metadata must preserve insertion order of
    _PydanticGeneralMetadata.__dict__ because chain_schema_constraints depend on it.
    """
    pgm_type = compat_v2._PYDANTIC_GENERAL_META_TYPE
    assert pgm_type is not None

    m1 = pgm_type({"to_lower": True, "pattern": r"^[a-z]+$"})
    m2 = pgm_type({"pattern": r"^[a-z]+$", "to_lower": True})

    mf1 = compat_v2.ModelField(
        field_info=FieldInfo.from_annotation(Annotated[Any, m1]),
        name="a",
    )
    mf2 = compat_v2.ModelField(
        field_info=FieldInfo.from_annotation(Annotated[Any, m2]),
        name="b",
    )

    assert mf1._type_adapter is not mf2._type_adapter
    assert mf1._type_adapter.validate_python("ABC") == "abc"
    with pytest.raises(ValidationError):
        mf2._type_adapter.validate_python("ABC")


def test_audit13_cold_concurrent_openapi_model_builds() -> None:
    """Cold concurrent first-time instantiation, schema generation, and subclassing
    across 24 threads must complete with zero errors.
    """
    code = r"""
import sys
import threading
from fastapi.openapi.models import Encoding, OpenAPI, Operation, Schema

sys.setswitchinterval(1e-6)
barrier = threading.Barrier(24)
errors: list[BaseException] = []
lock = threading.Lock()

payload = {
    "openapi": "3.1.0",
    "info": {"title": "Concurrent", "version": "1.0.0"},
    "paths": {"/x": {"get": {"responses": {"200": {"description": "ok"}}}}},
}

def worker(i: int) -> None:
    try:
        barrier.wait()
        mode = i % 4
        if mode == 0:
            OpenAPI(**payload)
        elif mode == 1:
            Schema(type="string", properties={"a": Schema(type="integer")})
        elif mode == 2:
            Operation(responses={"200": {"description": "ok"}})
            Encoding(contentType="application/json")
        else:
            class DynSub(Schema):
                tag: str = "ok"
            assert DynSub().tag == "ok"
    except BaseException as exc:
        with lock:
            errors.append(exc)

threads = [threading.Thread(target=worker, args=(i,)) for i in range(24)]
for t in threads:
    t.start()
for t in threads:
    t.join()

assert not errors, f"Concurrent errors: {errors!r}"
"""
    proc = _run_fresh_python(code)
    assert proc.returncode == 0, (
        f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
