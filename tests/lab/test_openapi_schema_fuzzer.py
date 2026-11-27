"""OpenAPI 3.1 structural validator, complex Pydantic v2 schema matrix, and deterministic fuzzer."""

import datetime
import inspect
import json
import random
from enum import Enum
from typing import Annotated, Any, Generic, Literal, TypeVar
from urllib.parse import unquote
from uuid import UUID

import pytest
from fastapi import (
    Cookie,
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    Query,
    Security,
    UploadFile,
)
from fastapi.openapi.models import OpenAPI
from fastapi.security import APIKeyHeader, HTTPBearer, OAuth2PasswordBearer
from fastapi.testclient import TestClient
from pydantic import (
    AliasChoices,
    AliasPath,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
)

# ---------------------------------------------------------------------------
# Reusable OpenAPI 3.1 Structural Validator
# ---------------------------------------------------------------------------

_HTTP_METHODS = frozenset(
    {"get", "put", "post", "delete", "options", "head", "patch", "trace"}
)
_COMBINATORS = frozenset({"anyOf", "oneOf", "allOf"})


def _resolve_json_pointer(root: dict[str, Any], pointer: str) -> Any:
    assert pointer.startswith("#/"), (
        f"Expected local JSON pointer starting with '#/', got {pointer!r}"
    )
    current: Any = root
    for raw_token in pointer[2:].split("/"):
        token = unquote(raw_token).replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict):
            assert token in current, (
                f"Dangling $ref pointer {pointer!r}: missing segment {token!r}"
            )
            current = current[token]
        elif isinstance(current, list):
            idx = int(token)
            assert 0 <= idx < len(current), (
                f"Dangling $ref pointer {pointer!r}: list index {idx} out of bounds"
            )
            current = current[idx]
        else:
            raise AssertionError(
                f"Dangling $ref pointer {pointer!r}: cannot traverse {type(current).__name__}"
            )
    return current


def _walk_schema_node(
    node: Any,
    *,
    root: dict[str, Any],
    component_schemas: dict[str, Any],
    parent_key: str | None = None,
) -> None:
    if isinstance(node, dict):
        if parent_key != "properties":
            ref = node.get("$ref")
            if ref is not None:
                assert isinstance(ref, str) and ref.startswith("#/"), (
                    f"Invalid $ref value: {ref!r}"
                )
                if ref.startswith("#/components/schemas/"):
                    schema_name = unquote(ref.removeprefix("#/components/schemas/"))
                    assert schema_name in component_schemas, (
                        f"Dangling schema $ref {ref!r} not in components.schemas"
                    )
                _resolve_json_pointer(root, ref)

            discriminator = node.get("discriminator")
            if isinstance(discriminator, dict):
                mapping = discriminator.get("mapping")
                if isinstance(mapping, dict):
                    for mapped_ref in mapping.values():
                        if isinstance(mapped_ref, str) and mapped_ref.startswith("#/"):
                            _resolve_json_pointer(root, mapped_ref)

            for combinator in _COMBINATORS:
                if combinator in node:
                    items = node[combinator]
                    assert isinstance(items, list) and len(items) > 0, (
                        f"Combinator {combinator!r} must be a non-empty list, got {items!r}"
                    )

        for key, value in node.items():
            _walk_schema_node(
                value,
                root=root,
                component_schemas=component_schemas,
                parent_key=key,
            )
    elif isinstance(node, list):
        for item in node:
            _walk_schema_node(
                item,
                root=root,
                component_schemas=component_schemas,
                parent_key=parent_key,
            )


def assert_valid_openapi_31(
    schema: dict[str, Any],
    *,
    allow_duplicate_operation_ids: bool = False,
) -> OpenAPI:
    """Validate structural, reference, security, and operation invariants of OpenAPI 3.1."""
    assert isinstance(schema, dict)
    assert str(schema.get("openapi", "")).startswith("3.1."), (
        f"Expected OpenAPI 3.1.x, got {schema.get('openapi')!r}"
    )

    # Strict JSON serializability (no NaN/Infinity/raw Python objects)
    serialized = json.dumps(schema, allow_nan=False)
    assert serialized

    # Official FastAPI OpenAPI 3.1 Pydantic schema validation
    parsed_model = OpenAPI(**schema)

    components = schema.get("components", {})
    assert isinstance(components, dict)
    component_schemas = components.get("schemas", {})
    security_schemes = components.get("securitySchemes", {})
    assert isinstance(component_schemas, dict)
    assert isinstance(security_schemes, dict)

    # Recursive tree walk: zero dangling $refs + valid combinators
    _walk_schema_node(schema, root=schema, component_schemas=component_schemas)

    # Top-level security references
    for req in schema.get("security", []) or []:
        assert isinstance(req, dict)
        for scheme_name, scopes in req.items():
            assert scheme_name in security_schemes, (
                f"Top-level security references unknown scheme {scheme_name!r}"
            )
            assert isinstance(scopes, list)

    # Paths & operations checks
    seen_operation_ids: set[str] = set()
    paths = schema.get("paths", {})
    assert isinstance(paths, dict)
    for path_key, path_item in paths.items():
        assert isinstance(path_item, dict), f"Invalid path item at {path_key!r}"
        path_params = path_item.get("parameters", [])
        assert isinstance(path_params, list)

        for method, operation in path_item.items():
            if method.lower() not in _HTTP_METHODS:
                continue
            assert isinstance(operation, dict)

            op_id = operation.get("operationId")
            assert isinstance(op_id, str) and op_id.strip(), (
                f"Missing operationId on {method.upper()} {path_key}"
            )
            if not allow_duplicate_operation_ids:
                assert op_id not in seen_operation_ids, (
                    f"Duplicate operationId {op_id!r} on {method.upper()} {path_key}"
                )
            seen_operation_ids.add(op_id)

            # No duplicate (in, name) parameters on any operation
            seen_params: set[tuple[str, str]] = set()
            op_params = operation.get("parameters", [])
            assert isinstance(op_params, list)
            for param in [*path_params, *op_params]:
                resolved_param = (
                    _resolve_json_pointer(schema, param["$ref"])
                    if isinstance(param, dict) and "$ref" in param
                    else param
                )
                assert isinstance(resolved_param, dict)
                pair = (str(resolved_param["in"]), str(resolved_param["name"]))
                assert pair not in seen_params, (
                    f"Duplicate parameter {pair!r} on {method.upper()} {path_key}"
                )
                seen_params.add(pair)

            # Every security requirement must reference a declared securityScheme
            for req in operation.get("security", []) or []:
                assert isinstance(req, dict)
                for scheme_name, scopes in req.items():
                    assert scheme_name in security_schemes, (
                        f"Operation {method.upper()} {path_key} references "
                        f"unknown securityScheme {scheme_name!r}"
                    )
                    assert isinstance(scopes, list)

    return parsed_model


def test_validator_rejects_broken_schemas() -> None:
    """Meta-test proving assert_valid_openapi_31 catches real structural bugs."""
    base_app = FastAPI()

    @base_app.get("/ok")
    def ok_route() -> dict[str, str]:
        return {"ok": "yes"}

    valid = base_app.openapi()
    assert_valid_openapi_31(valid)

    # 1. Dangling $ref
    bad_ref = json.loads(json.dumps(valid))
    bad_ref["components"] = {
        "schemas": {
            "Broken": {
                "type": "object",
                "properties": {"x": {"$ref": "#/components/schemas/DoesNotExist"}},
            }
        }
    }
    with pytest.raises(AssertionError, match="Dangling schema \\$ref"):
        assert_valid_openapi_31(bad_ref)

    # 2. Unknown security scheme
    bad_sec = json.loads(json.dumps(valid))
    bad_sec["paths"]["/ok"]["get"]["security"] = [{"GhostAuth": []}]
    with pytest.raises(AssertionError, match="unknown securityScheme"):
        assert_valid_openapi_31(bad_sec)

    # 3. Duplicate (in, name) parameters
    bad_params = json.loads(json.dumps(valid))
    bad_params["paths"]["/ok"]["get"]["parameters"] = [
        {"name": "q", "in": "query", "schema": {"type": "string"}},
        {"name": "q", "in": "query", "schema": {"type": "integer"}},
    ]
    with pytest.raises(AssertionError, match="Duplicate parameter"):
        assert_valid_openapi_31(bad_params)

    # 4. Empty anyOf combinator
    bad_comb = json.loads(json.dumps(valid))
    bad_comb["components"] = {"schemas": {"EmptyUnion": {"anyOf": []}}}
    with pytest.raises(AssertionError, match="non-empty list"):
        assert_valid_openapi_31(bad_comb)

    # 5. Duplicate operationId
    bad_opid = json.loads(json.dumps(valid))
    bad_opid["paths"]["/ok2"] = json.loads(json.dumps(bad_opid["paths"]["/ok"]))
    with pytest.raises(AssertionError, match="Duplicate operationId"):
        assert_valid_openapi_31(bad_opid)


# ---------------------------------------------------------------------------
# Complex Pydantic v2 & FastAPI Schema Models
# ---------------------------------------------------------------------------

T = TypeVar("T")
U = TypeVar("U")


class ColorEnum(Enum):
    RED = "red"
    GREEN = "green"
    BLUE = "blue"


class TreeNode(BaseModel):
    label: str
    weight: int = 1
    children: list["TreeNode"] | None = None


class OrgNode(BaseModel):
    name: str
    lead: "MemberNode | None" = None
    members: list["MemberNode"] = Field(default_factory=list)


class MemberNode(BaseModel):
    handle: str
    org: OrgNode | None = None


TreeNode.model_rebuild()
OrgNode.model_rebuild()
MemberNode.model_rebuild()


class ItemModel(BaseModel):
    id: int
    title: str
    color: ColorEnum = ColorEnum.BLUE


class Page(BaseModel, Generic[T]):
    items: list[T]
    total: int
    next_cursor: str | None = None


class Envelope(BaseModel, Generic[T]):
    request_id: str
    payload: T


class ResultBox(BaseModel, Generic[U]):
    ok: bool = True
    data: U


class Cat(BaseModel):
    kind: Literal["cat"] = "cat"
    meows: bool = True


class Dog(BaseModel):
    kind: Literal["dog"] = "dog"
    bark_volume: int = Field(ge=1, le=10)


class Bird(BaseModel):
    kind: Literal["bird"] = "bird"
    wingspan_cm: float


PetUnion = Annotated[Cat | Dog | Bird, Field(discriminator="kind")]


class AliasShowcaseModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    full_name: str = Field(alias="fullName")
    contact_email: str = Field(
        validation_alias=AliasChoices("email", "contact_email"),
        serialization_alias="contactEmail",
    )
    nested_code: str = Field(
        validation_alias=AliasPath("meta", "code"),
        serialization_alias="metaCode",
    )


class QueryAliasParams(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    search_term: str = Field(alias="q")
    page_size: int = Field(default=10, validation_alias=AliasChoices("limit", "size"))


class HeaderParams(BaseModel):
    x_trace_id: str
    x_custom_flag: str | None = None


class CookieAliasParams(BaseModel):
    session_token: str = Field(alias="sid")
    theme_mode: str = "light"


class FormMeta(BaseModel):
    title: str
    priority: int = 1


class FormCard(BaseModel):
    method: Literal["card"] = "card"
    last4: str


class FormBank(BaseModel):
    method: Literal["bank"] = "bank"
    routing: str


class DefaultedRecord(BaseModel):
    model_config = ConfigDict(json_schema_serialization_defaults_required=True)

    name: str
    tags: list[str] = Field(default_factory=list)
    note: str | None = None


class ComputedInvoice(BaseModel):
    unit_price: int
    quantity: int = 2
    memo: str | None = None

    @computed_field
    @property
    def total_price(self) -> int:
        return self.unit_price * self.quantity


# ---------------------------------------------------------------------------
# Schema Matrix Tests
# ---------------------------------------------------------------------------


def test_recursive_and_mutually_recursive_models_openapi() -> None:
    app = FastAPI()

    @app.post("/tree", response_model=TreeNode)
    async def echo_tree(node: TreeNode) -> TreeNode:
        return node

    @app.post("/org", response_model=OrgNode)
    async def echo_org(org: OrgNode) -> OrgNode:
        return org

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]
    assert any(name.startswith("TreeNode") for name in schemas)
    assert any(name.startswith("OrgNode") for name in schemas)
    assert any(name.startswith("MemberNode") for name in schemas)

    with TestClient(app) as client:
        r_tree = client.post(
            "/tree",
            json={"label": "root", "children": [{"label": "leaf", "weight": 3}]},
        )
        assert r_tree.status_code == 200
        assert r_tree.json()["children"][0]["label"] == "leaf"

        r_org = client.post(
            "/org",
            json={
                "name": "Acme",
                "lead": {"handle": "alice"},
                "members": [{"handle": "bob", "org": {"name": "SubAcme"}}],
            },
        )
        assert r_org.status_code == 200
        assert r_org.json()["members"][0]["org"]["name"] == "SubAcme"


def test_nested_python_generics_openapi() -> None:
    app = FastAPI()

    @app.post("/envelope", response_model=Envelope[Page[ItemModel]])
    async def echo_envelope(
        body: Envelope[Page[ItemModel]],
    ) -> Envelope[Page[ItemModel]]:
        return body

    @app.post("/result-map", response_model=ResultBox[dict[str, TreeNode]])
    async def echo_result_map(
        body: ResultBox[dict[str, TreeNode]],
    ) -> ResultBox[dict[str, TreeNode]]:
        return body

    schema = app.openapi()
    assert_valid_openapi_31(schema)
    schemas = schema["components"]["schemas"]
    assert any("Envelope" in name and "Page" in name for name in schemas)
    assert any("ResultBox" in name for name in schemas)

    with TestClient(app) as client:
        resp = client.post(
            "/envelope",
            json={
                "request_id": "req-1",
                "payload": {
                    "items": [{"id": 1, "title": "first", "color": "red"}],
                    "total": 1,
                },
            },
        )
        assert resp.status_code == 200
        assert resp.json()["payload"]["items"][0]["color"] == "red"


def test_discriminated_and_mixed_unions_openapi() -> None:
    app = FastAPI()

    @app.post("/pet", response_model=PetUnion)
    async def register_pet(pet: PetUnion) -> Cat | Dog | Bird:
        return pet

    @app.post("/mixed", response_model=str | int | ItemModel | None)
    async def echo_mixed(
        value: str | int | ItemModel | None = None,
    ) -> str | int | ItemModel | None:
        return value

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    pet_schema = schema["paths"]["/pet"]["post"]["requestBody"]["content"][
        "application/json"
    ]["schema"]
    assert pet_schema["discriminator"]["propertyName"] == "kind"
    assert set(pet_schema["discriminator"]["mapping"].keys()) == {"cat", "dog", "bird"}

    with TestClient(app) as client:
        r_dog = client.post("/pet", json={"kind": "dog", "bark_volume": 7})
        assert r_dog.status_code == 200
        assert r_dog.json() == {"kind": "dog", "bark_volume": 7}

        r_bad = client.post("/pet", json={"kind": "dragon"})
        assert r_bad.status_code == 422

        r_mixed = client.post("/mixed", json={"id": 9, "title": "item"})
        assert r_mixed.status_code == 200
        assert r_mixed.json()["title"] == "item"


@pytest.mark.parametrize("separate_schemas", [True, False])
def test_aliases_body_query_header_cookie_models(separate_schemas: bool) -> None:
    app = FastAPI(separate_input_output_schemas=separate_schemas)

    @app.post("/aliases-body", response_model=AliasShowcaseModel)
    async def aliases_body(payload: AliasShowcaseModel) -> AliasShowcaseModel:
        return payload

    @app.get("/aliases-query")
    async def aliases_query(
        q_params: Annotated[QueryAliasParams, Query()],
    ) -> dict[str, Any]:
        return {"q": q_params.search_term, "size": q_params.page_size}

    @app.get("/headers-converted")
    async def headers_converted(
        hdr: Annotated[HeaderParams, Header(convert_underscores=True)],
    ) -> dict[str, Any]:
        return {"trace": hdr.x_trace_id, "flag": hdr.x_custom_flag}

    @app.get("/headers-raw")
    async def headers_raw(
        hdr: Annotated[HeaderParams, Header(convert_underscores=False)],
    ) -> dict[str, Any]:
        return {"trace": hdr.x_trace_id, "flag": hdr.x_custom_flag}

    @app.get("/cookies-aliased")
    async def cookies_aliased(
        ck: Annotated[CookieAliasParams, Cookie()],
    ) -> dict[str, str]:
        return {"sid": ck.session_token, "theme": ck.theme_mode}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    # Verify Header convert_underscores=True vs False parameter naming in OpenAPI
    conv_names = {
        p["name"] for p in schema["paths"]["/headers-converted"]["get"]["parameters"]
    }
    raw_names = {
        p["name"] for p in schema["paths"]["/headers-raw"]["get"]["parameters"]
    }
    assert "x-trace-id" in conv_names
    assert "x_trace_id" in raw_names

    cookie_params = {
        (p["in"], p["name"])
        for p in schema["paths"]["/cookies-aliased"]["get"]["parameters"]
    }
    assert ("cookie", "sid") in cookie_params

    with TestClient(app) as client:
        r_body = client.post(
            "/aliases-body",
            json={
                "fullName": "Ada Lovelace",
                "email": "ada@example.com",
                "meta": {"code": "XYZ"},
            },
        )
        assert r_body.status_code == 200
        assert r_body.json() == {
            "fullName": "Ada Lovelace",
            "contactEmail": "ada@example.com",
            "metaCode": "XYZ",
        }

        r_q = client.get("/aliases-query?q=fastapi&size=25")
        assert r_q.status_code == 200
        assert r_q.json() == {"q": "fastapi", "size": 25}

        r_hc = client.get("/headers-converted", headers={"x-trace-id": "t-1"})
        assert r_hc.status_code == 200
        assert r_hc.json() == {"trace": "t-1", "flag": None}

        r_hr = client.get("/headers-raw", headers={"x_trace_id": "t-2"})
        assert r_hr.status_code == 200
        assert r_hr.json() == {"trace": "t-2", "flag": None}


def test_mixed_form_and_file_uploads_openapi() -> None:
    app = FastAPI()

    @app.post("/upload-mixed")
    async def upload_mixed(
        note: Annotated[str, Form()],
        primary: UploadFile,
        attachments: list[UploadFile],
        raw_bytes: Annotated[bytes, File()],
    ) -> dict[str, Any]:
        return {
            "note": note,
            "primary": primary.filename,
            "count": len(attachments),
            "raw_len": len(raw_bytes),
        }

    @app.post("/upload-form-model")
    async def upload_form_model(
        meta: Annotated[FormMeta, Form()],
        doc: UploadFile,
    ) -> dict[str, Any]:
        return {"title": meta.title, "priority": meta.priority, "doc": doc.filename}

    @app.post("/upload-nullable-form")
    async def upload_nullable_form(
        meta: Annotated[FormMeta | None, Form()] = None,
    ) -> dict[str, Any]:
        return {"present": meta is not None}

    @app.post("/upload-union-form")
    async def upload_union_form(
        payment: Annotated[FormCard | FormBank, Form()],
    ) -> dict[str, str]:
        return {"method": payment.method}

    schema = app.openapi()
    assert_valid_openapi_31(schema)

    for path in (
        "/upload-mixed",
        "/upload-form-model",
        "/upload-nullable-form",
        "/upload-union-form",
    ):
        assert "requestBody" in schema["paths"][path]["post"]

    with TestClient(app) as client:
        resp = client.post(
            "/upload-mixed",
            data={"note": "hello"},
            files=[
                ("primary", ("a.txt", b"abc", "text/plain")),
                ("attachments", ("b.txt", b"def", "text/plain")),
                ("attachments", ("c.txt", b"ghi", "text/plain")),
                ("raw_bytes", ("r.bin", b"1234", "application/octet-stream")),
            ],
        )
        assert resp.status_code == 200
        assert resp.json() == {
            "note": "hello",
            "primary": "a.txt",
            "count": 2,
            "raw_len": 4,
        }


def test_separate_input_output_schemas_true_vs_false() -> None:
    app_split = FastAPI(separate_input_output_schemas=True)
    app_merged = FastAPI(separate_input_output_schemas=False)

    for target_app in (app_split, app_merged):

        @target_app.post("/records", response_model=DefaultedRecord)
        async def create_record(rec: DefaultedRecord) -> DefaultedRecord:
            return rec

        @target_app.post("/invoices", response_model=ComputedInvoice)
        async def create_invoice(inv: ComputedInvoice) -> ComputedInvoice:
            return inv

    split_schema = app_split.openapi()
    merged_schema = app_merged.openapi()
    assert_valid_openapi_31(split_schema)
    assert_valid_openapi_31(merged_schema)

    split_defs = split_schema["components"]["schemas"]
    # DefaultedRecord splits when separate_input_output_schemas=True
    assert "DefaultedRecord-Input" in split_defs
    assert "DefaultedRecord-Output" in split_defs
    assert split_defs["DefaultedRecord-Input"]["required"] == ["name"]
    assert set(split_defs["DefaultedRecord-Output"]["required"]) == {
        "name",
        "tags",
        "note",
    }
    # ComputedInvoice splits with readOnly computed field in -Output only
    assert "ComputedInvoice-Input" in split_defs
    assert "ComputedInvoice-Output" in split_defs
    assert "total_price" not in split_defs["ComputedInvoice-Input"]["properties"]
    assert "total_price" in split_defs["ComputedInvoice-Output"]["properties"]
    assert (
        split_defs["ComputedInvoice-Output"]["properties"]["total_price"].get(
            "readOnly"
        )
        is True
    )
    assert "total_price" in split_defs["ComputedInvoice-Output"].get("required", [])

    merged_defs = merged_schema["components"]["schemas"]
    # DefaultedRecord stays unified when separate_input_output_schemas=False
    assert "DefaultedRecord" in merged_defs
    assert "DefaultedRecord-Input" not in merged_defs
    assert "DefaultedRecord-Output" not in merged_defs
    # ComputedInvoice still separates serialization-only @computed_field
    assert "ComputedInvoice-Input" in merged_defs
    assert "ComputedInvoice-Output" in merged_defs

    with TestClient(app_split) as client:
        r = client.post("/invoices", json={"unit_price": 250, "quantity": 3})
        assert r.status_code == 200
        assert r.json() == {
            "unit_price": 250,
            "quantity": 3,
            "memo": None,
            "total_price": 750,
        }


# ---------------------------------------------------------------------------
# Randomized Deterministic OpenAPI 3.1 Fuzzer
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("seed", [42, 1337])
@pytest.mark.parametrize("separate_schemas", [True, False])
def test_deterministic_openapi_31_fuzzer(seed: int, separate_schemas: bool) -> None:
    rng = random.Random(seed)
    app = FastAPI(
        title=f"Fuzzed API (seed={seed})",
        version="3.1.0",
        separate_input_output_schemas=separate_schemas,
    )

    oauth2 = OAuth2PasswordBearer(
        tokenUrl="/token", scopes={"read": "Read", "write": "Write"}
    )
    api_key = APIKeyHeader(name="X-Fuzz-Key")
    bearer = HTTPBearer(auto_error=False)

    async def sec_oauth(
        token: Annotated[str, Security(oauth2, scopes=["read"])],
    ) -> str:
        return token

    async def sec_key(key: Annotated[str, Security(api_key)]) -> str:
        return key

    async def sec_bearer(creds: Annotated[Any, Depends(bearer)]) -> Any:
        return creds

    sec_choices = [None, sec_oauth, sec_key, sec_bearer]
    body_types: list[Any] = [
        ItemModel,
        TreeNode,
        OrgNode,
        Envelope[Page[ItemModel]],
        ResultBox[dict[str, ItemModel]],
        PetUnion,
        AliasShowcaseModel,
        ComputedInvoice,
        list[ItemModel],
        str | int | ItemModel | None,
    ]
    response_types: list[Any] = [
        ItemModel,
        TreeNode,
        OrgNode,
        Envelope[Page[ItemModel]],
        PetUnion,
        ComputedInvoice,
        list[ItemModel],
        dict[str, ItemModel],
        ItemModel | ComputedInvoice | None,
        None,
    ]
    path_param_types: list[tuple[str, Any]] = [
        ("item_id", int),
        ("slug", str),
        ("entity_uuid", UUID),
        ("color", ColorEnum),
    ]
    methods_pool = ["GET", "POST", "PUT", "PATCH", "DELETE"]

    route_count = 36
    for idx in range(route_count):
        method = methods_pool[idx % len(methods_pool)]
        has_body = method in {"POST", "PUT", "PATCH"}
        include_path_param = rng.random() < 0.65
        include_query_model = rng.random() < 0.35
        include_header = rng.random() < 0.35
        include_cookie = rng.random() < 0.25
        sec_dep = rng.choice(sec_choices)
        resp_type = rng.choice(response_types)
        body_type = rng.choice(body_types) if has_body else None

        path = f"/fuzz/r{idx}"
        if include_path_param:
            p_name, p_type = rng.choice(path_param_types)
            path = f"{path}/{{{p_name}}}"
        else:
            p_name, p_type = "", None

        # Build a clean endpoint signature via exec-free closure + __annotations__
        annotations: dict[str, Any] = {}
        defaults: dict[str, Any] = {}

        if include_path_param:
            annotations[p_name] = p_type
        if include_query_model:
            annotations["q_model"] = Annotated[QueryAliasParams, Query()]
        else:
            annotations["limit"] = Annotated[int, Query(ge=1, le=500)]
            defaults["limit"] = 20
            annotations["since"] = Annotated[datetime.date | None, Query()]
            defaults["since"] = None
        if include_header:
            annotations["x_req_id"] = Annotated[str | None, Header()]
            defaults["x_req_id"] = None
        if include_cookie:
            annotations["pref"] = Annotated[str | None, Cookie()]
            defaults["pref"] = None
        if sec_dep is not None:
            annotations["auth"] = Annotated[Any, Depends(sec_dep)]
        if body_type is not None:
            annotations["payload"] = body_type

        param_names = list(annotations.keys())
        # Construct an exact-signature Python function via inspect.Signature
        sig_params: list[inspect.Parameter] = []
        for name in param_names:
            default_val = defaults.get(name, inspect.Parameter.empty)
            sig_params.append(
                inspect.Parameter(
                    name=name,
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=default_val,
                    annotation=annotations[name],
                )
            )

        async def _handler(**kwargs: Any) -> Any:
            return None

        handler_ref: Any = _handler
        handler_ref.__name__ = f"fuzz_handler_{seed}_{idx}"
        handler_ref.__annotations__ = annotations
        handler_ref.__signature__ = inspect.Signature(parameters=sig_params)

        app.add_api_route(
            path,
            _handler,
            methods=[method],
            response_model=resp_type,
            tags=[f"group-{idx % 4}"],
            status_code=201 if method == "POST" and resp_type is not None else 200,
        )

    schema_1 = app.openapi()
    assert_valid_openapi_31(schema_1)
    assert len(schema_1["paths"]) == route_count

    # Cold regeneration must produce identical OpenAPI JSON
    app.openapi_schema = None
    schema_2 = app.openapi()
    assert_valid_openapi_31(schema_2)
    assert json.dumps(schema_1, sort_keys=True) == json.dumps(schema_2, sort_keys=True)
