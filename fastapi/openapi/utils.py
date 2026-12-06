import copy
import http.client
import inspect
import json
import math
import os
import sys
import threading
import types
import warnings
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

import pydantic.main as _pydantic_main
from fastapi import encoders as _fastapi_encoders
from fastapi import params, routing
from fastapi._compat import (
    ModelField,
    Undefined,
    get_cached_model_fields,
    get_definitions,
    get_flat_models_from_fields,
    get_model_name_map,
    get_schema_from_model_field,
    lenient_issubclass,
)
from fastapi._compat.v2 import _get_definitions_impl, _is_plain_json_value
from fastapi.datastructures import DefaultPlaceholder, _Unset
from fastapi.dependencies import models as _dep_models
from fastapi.dependencies.models import (
    Dependant,
    _get_cache_key,
    _get_computed_scope,
    _get_oauth_scopes,
    _get_security_scheme,
    _is_security_scheme,
    _uses_scopes,
    _UsesScopesCache,
)
from fastapi.dependencies.utils import (
    _get_flat_fields_from_params,
    _get_param_model,
    _is_json_field,
    get_flat_params,
    get_validation_alias,
)
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import FastAPIDeprecationWarning
from fastapi.openapi.constants import METHODS_WITH_BODY, REF_PREFIX
from fastapi.params import ParamTypes, Path
from fastapi.responses import Response
from fastapi.sse import _SSE_EVENT_SCHEMA
from fastapi.types import DependencyCacheKey, ModelNameMap
from fastapi.utils import (
    deep_dict_update,
    generate_operation_id_for_path,
    is_body_allowed_for_status_code,
)
from pydantic import AliasChoices, AliasPath, BaseModel
from pydantic._internal import _mock_val_ser as _pydantic_mock_val_ser
from pydantic_core import SchemaSerializer, SchemaValidator
from starlette.responses import JSONResponse
from starlette.routing import BaseRoute

if TYPE_CHECKING:
    from fastapi.openapi.models import (
        OpenAPI as OpenAPI,
    )
    from fastapi.openapi.models import (
        Operation as Operation,
    )
    from fastapi.openapi.models import (
        Parameter as Parameter,
    )
    from fastapi.openapi.models import (
        PathItem as PathItem,
    )
    from fastapi.openapi.models import (
        Reference as Reference,
    )

validation_error_definition = {
    "title": "ValidationError",
    "type": "object",
    "properties": {
        "loc": {
            "title": "Location",
            "type": "array",
            "items": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        },
        "msg": {"title": "Message", "type": "string"},
        "type": {"title": "Error Type", "type": "string"},
        "input": {"title": "Input"},
        "ctx": {"title": "Context", "type": "object"},
    },
    "required": ["loc", "msg", "type"],
}

validation_error_response_definition = {
    "title": "HTTPValidationError",
    "type": "object",
    "properties": {
        "detail": {
            "title": "Detail",
            "type": "array",
            "items": {"$ref": REF_PREFIX + "ValidationError"},
        }
    },
}

status_code_ranges: dict[str, str] = {
    "1XX": "Information",
    "2XX": "Success",
    "3XX": "Redirection",
    "4XX": "Client Error",
    "5XX": "Server Error",
    "DEFAULT": "Default Response",
}


@dataclass(slots=True)
class _OpenAPIDependencyData:
    path_params: list[ModelField] = field(default_factory=list)
    query_params: list[ModelField] = field(default_factory=list)
    header_params: list[ModelField] = field(default_factory=list)
    cookie_params: list[ModelField] = field(default_factory=list)
    security_dependencies: list[tuple[Dependant, list[str]]] = field(
        default_factory=list
    )


_SHALLOW_IMMUTABLE_TYPES = frozenset({str, int, float, bool, type(None)})
_SCALAR_NON_MODEL_TYPES = frozenset({str, int, float, bool, bytes, object})
_SCALAR_UNION_ARG_TYPES = frozenset({str, int, float, bool, bytes, object, type(None)})
_QHC_PARAM_TYPES = (params.Query, params.Header, params.Cookie)
_EXACT_PARAM_TYPES: frozenset[type[Any]] = frozenset(
    {params.Path, params.Query, params.Header, params.Cookie}
)
_DEFAULT_GET_PARAM_MODEL = _get_param_model
_DEFAULT_GET_CACHED_MODEL_FIELDS = get_cached_model_fields
_DEFAULT_GET_CACHE_KEY = _get_cache_key
_DEFAULT_GET_OAUTH_SCOPES = _get_oauth_scopes
_DEFAULT_IS_SECURITY_SCHEME = _is_security_scheme
_DEFAULT_GET_COMPUTED_SCOPE = _get_computed_scope
_DEFAULT_USES_SCOPES = _uses_scopes
_DEFAULT_JSONABLE_ENCODER: Any = jsonable_encoder
_FASTAPI_ENCODERS_FILE: str | None = getattr(_fastapi_encoders, "__file__", None)
_PYDANTIC_MAIN_FILE: str | None = getattr(_pydantic_main, "__file__", None)
_BASE_MODEL_META: Any = type(BaseModel)
_DEFAULT_BASE_MODEL_INIT: Any = BaseModel.__init__
_DEFAULT_BASE_MODEL_POST_INIT: Any = BaseModel.model_post_init
_DEFAULT_BASE_MODEL_DUMP: Any = BaseModel.model_dump
_DEFAULT_OPENAPI_SERIALIZER_TYPE: Any = SchemaSerializer
_DEFAULT_OPENAPI_VALIDATOR_TYPE: Any = SchemaValidator
_DEFAULT_MOCK_VAL_SER_TYPE: Any = getattr(_pydantic_mock_val_ser, "MockValSer", None)
_DEFAULT_MOCK_VAL_SER_GETATTR: Any = (
    getattr(_DEFAULT_MOCK_VAL_SER_TYPE, "__getattr__", None)
    if _DEFAULT_MOCK_VAL_SER_TYPE is not None
    else None
)
_THIS_FILE: Any = globals().get("__file__")
_EXPECTED_OPENAPI_MODELS_FILE: str | None = (
    os.path.normcase(
        os.path.join(os.path.dirname(os.path.abspath(_THIS_FILE)), "models.py")
    )
    if type(_THIS_FILE) is str and _THIS_FILE
    else None
)
_LAZY_OPENAPI_MODEL_NAMES: tuple[str, ...] = (
    "OpenAPI",
    "Operation",
    "Parameter",
    "PathItem",
    "Reference",
)
_LAZY_OPENAPI_MODEL_NAME_SET: frozenset[str] = frozenset(_LAZY_OPENAPI_MODEL_NAMES)
_UNSET_GLOBAL = object()
_CLEAN_EMIT_BAIL = object()
_CLEAN_EMIT_MAX_DEPTH = 32
_OPENAPI_MODELS_LOCK = threading.Lock()
_OPENAPI_MODELS_MODULE: Any = None
_DEFAULT_OPENAPI_MODEL: Any = None
_DEFAULT_REFERENCE_MODEL: Any = None
_LAZY_DEFAULT_MODELS: dict[str, Any] = {}
_PATH_ITEM_GUARDED_MODELS: tuple[Any, ...] = ()
_DEFERRED_OPENAPI_CONFIG: dict[str, Any] = {"extra": "allow", "defer_build": True}
_DEFERRED_BASE_CONFIG: dict[str, Any] = {"defer_build": True}
_BASE_MODEL_WITH_CONFIG_CFG: dict[str, Any] = {"extra": "allow"}
_PARAMETER_BASE_FIELDS: tuple[str, ...] = (
    "description",
    "required",
    "deprecated",
    "style",
    "explode",
    "allowReserved",
    "schema_",
    "example",
    "examples",
    "content",
)
_CLEAN_EMITTER_GUARDED_SPEC: tuple[
    tuple[str, dict[str, Any], str, tuple[str, ...]], ...
] = (
    ("_DeferredBaseModel", _DEFERRED_BASE_CONFIG, "BaseModel", ()),
    ("_DeferredOpenAPIModel", _DEFERRED_OPENAPI_CONFIG, "BaseModelWithConfig", ()),
    (
        "OpenAPI",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "openapi",
            "info",
            "jsonSchemaDialect",
            "servers",
            "paths",
            "webhooks",
            "components",
            "security",
            "tags",
            "externalDocs",
        ),
    ),
    (
        "Info",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "title",
            "summary",
            "description",
            "termsOfService",
            "contact",
            "license",
            "version",
        ),
    ),
    (
        "Components",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "schemas",
            "responses",
            "parameters",
            "examples",
            "requestBodies",
            "headers",
            "securitySchemes",
            "links",
            "callbacks",
            "pathItems",
        ),
    ),
    (
        "Schema",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "schema_",
            "vocabulary",
            "id",
            "anchor",
            "dynamicAnchor",
            "ref",
            "dynamicRef",
            "defs",
            "comment",
            "allOf",
            "anyOf",
            "oneOf",
            "not_",
            "if_",
            "then",
            "else_",
            "dependentSchemas",
            "prefixItems",
            "items",
            "contains",
            "properties",
            "patternProperties",
            "additionalProperties",
            "propertyNames",
            "unevaluatedItems",
            "unevaluatedProperties",
            "type",
            "enum",
            "const",
            "multipleOf",
            "maximum",
            "exclusiveMaximum",
            "minimum",
            "exclusiveMinimum",
            "maxLength",
            "minLength",
            "pattern",
            "maxItems",
            "minItems",
            "uniqueItems",
            "maxContains",
            "minContains",
            "maxProperties",
            "minProperties",
            "required",
            "dependentRequired",
            "format",
            "contentEncoding",
            "contentMediaType",
            "contentSchema",
            "title",
            "description",
            "default",
            "deprecated",
            "readOnly",
            "writeOnly",
            "examples",
            "discriminator",
            "xml",
            "externalDocs",
            "example",
        ),
    ),
    (
        "Discriminator",
        _DEFERRED_BASE_CONFIG,
        "_DeferredBaseModel",
        ("propertyName", "mapping"),
    ),
    (
        "PathItem",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "ref",
            "summary",
            "description",
            "get",
            "put",
            "post",
            "delete",
            "options",
            "head",
            "patch",
            "trace",
            "servers",
            "parameters",
        ),
    ),
    (
        "Operation",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        (
            "tags",
            "summary",
            "description",
            "externalDocs",
            "operationId",
            "parameters",
            "requestBody",
            "responses",
            "callbacks",
            "deprecated",
            "security",
            "servers",
        ),
    ),
    (
        "Response",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        ("description", "headers", "content", "links"),
    ),
    (
        "RequestBody",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        ("description", "content", "required"),
    ),
    (
        "MediaType",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        ("schema_", "example", "examples", "encoding"),
    ),
    (
        "ParameterBase",
        _DEFERRED_OPENAPI_CONFIG,
        "_DeferredOpenAPIModel",
        _PARAMETER_BASE_FIELDS,
    ),
    (
        "Parameter",
        _DEFERRED_OPENAPI_CONFIG,
        "ParameterBase",
        (*_PARAMETER_BASE_FIELDS, "name", "in_"),
    ),
    ("Reference", _DEFERRED_BASE_CONFIG, "_DeferredBaseModel", ("ref",)),
)
_ModelFieldsSnapshot = tuple[
    tuple[str, Any, Any, Any, Any, Any, Any, Any, Any, tuple[Any, ...]], ...
]
_CLEAN_EMITTER_GUARDED_MODELS: tuple[
    tuple[str, Any, dict[str, Any], tuple[Any, ...], _ModelFieldsSnapshot], ...
] = ()
_DEFAULT_COPY_DEEPCOPY: Any = (
    copy.deepcopy
    if (
        isinstance(copy.deepcopy, types.FunctionType)
        and getattr(copy.deepcopy, "__module__", None) == "copy"
        and getattr(copy.deepcopy, "__qualname__", None) == "deepcopy"
        and not hasattr(copy.deepcopy, "__wrapped__")
    )
    else None
)
_COPY_ALLOW_NULL_MAX_CONTAINERS: int = 4096
_DEFAULT_JSON_LOADS: Any = json.loads
_DEFAULT_GET_DEFINITIONS: Any = get_definitions
_DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD: Any = get_schema_from_model_field
_DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE: Any = is_body_allowed_for_status_code
_DEFAULT_ITER_ROUTE_CONTEXTS: Any = routing.iter_route_contexts
_PARAM_IN_PATH: str = ParamTypes.path.value
_PARAM_IN_QUERY: str = ParamTypes.query.value
_PARAM_IN_HEADER: str = ParamTypes.header.value
_PARAM_IN_COOKIE: str = ParamTypes.cookie.value
_PATH_ITEM_OPERATION_KEYS: tuple[str, ...] = (
    "get",
    "put",
    "post",
    "delete",
    "options",
    "head",
    "patch",
    "trace",
)
_PATH_ITEM_OPERATION_KEY_SET: frozenset[str] = frozenset(_PATH_ITEM_OPERATION_KEYS)
_OPERATION_CLEAN_KEYS: frozenset[str] = frozenset(
    {
        "tags",
        "summary",
        "description",
        "operationId",
        "requestBody",
        "responses",
        "deprecated",
    }
)
_REQUEST_BODY_CLEAN_KEYS: frozenset[str] = frozenset(
    {"description", "content", "required"}
)
_RESPONSE_CLEAN_KEYS: frozenset[str] = frozenset({"description", "content"})
_MEDIA_TYPE_CLEAN_KEYS: frozenset[str] = frozenset({"schema", "example"})
_DISCRIMINATOR_CLEAN_KEYS: frozenset[str] = frozenset({"propertyName", "mapping"})
_EXACT_JSON_SCALARS_NO_NULL: frozenset[type[Any]] = frozenset({str, int, bool})
_SCHEMA_TYPE_VALUES: frozenset[str] = frozenset(
    {"array", "boolean", "integer", "null", "number", "object", "string"}
)
_SK_STR = 0
_SK_BOOL = 1
_SK_NONNEG_INT = 2
_SK_FLOAT = 3
_SK_POS_FLOAT = 4
_SK_TYPE = 5
_SK_STR_LIST = 6
_SK_SCHEMA_OR_BOOL = 7
_SK_SCHEMA_OR_BOOL_LIST = 8
_SK_SCHEMA_OR_BOOL_DICT = 9
_SK_JSON_ANY = 10
_SK_JSON_LIST = 11
_SK_DISCRIMINATOR = 12
# Exact field declaration order & kinds matching fastapi.openapi.models.Schema.
# dependentRequired, xml, and externalDocs are intentionally omitted to bail to Pydantic.
_SCHEMA_FIELD_SPECS: dict[str, tuple[int, int]] = {
    "$schema": (0, _SK_STR),
    "$vocabulary": (1, _SK_STR),
    "$id": (2, _SK_STR),
    "$anchor": (3, _SK_STR),
    "$dynamicAnchor": (4, _SK_STR),
    "$ref": (5, _SK_STR),
    "$dynamicRef": (6, _SK_STR),
    "$defs": (7, _SK_SCHEMA_OR_BOOL_DICT),
    "$comment": (8, _SK_STR),
    "allOf": (9, _SK_SCHEMA_OR_BOOL_LIST),
    "anyOf": (10, _SK_SCHEMA_OR_BOOL_LIST),
    "oneOf": (11, _SK_SCHEMA_OR_BOOL_LIST),
    "not": (12, _SK_SCHEMA_OR_BOOL),
    "if": (13, _SK_SCHEMA_OR_BOOL),
    "then": (14, _SK_SCHEMA_OR_BOOL),
    "else": (15, _SK_SCHEMA_OR_BOOL),
    "dependentSchemas": (16, _SK_SCHEMA_OR_BOOL_DICT),
    "prefixItems": (17, _SK_SCHEMA_OR_BOOL_LIST),
    "items": (18, _SK_SCHEMA_OR_BOOL),
    "contains": (19, _SK_SCHEMA_OR_BOOL),
    "properties": (20, _SK_SCHEMA_OR_BOOL_DICT),
    "patternProperties": (21, _SK_SCHEMA_OR_BOOL_DICT),
    "additionalProperties": (22, _SK_SCHEMA_OR_BOOL),
    "propertyNames": (23, _SK_SCHEMA_OR_BOOL),
    "unevaluatedItems": (24, _SK_SCHEMA_OR_BOOL),
    "unevaluatedProperties": (25, _SK_SCHEMA_OR_BOOL),
    "type": (26, _SK_TYPE),
    "enum": (27, _SK_JSON_LIST),
    "const": (28, _SK_JSON_ANY),
    "multipleOf": (29, _SK_POS_FLOAT),
    "maximum": (30, _SK_FLOAT),
    "exclusiveMaximum": (31, _SK_FLOAT),
    "minimum": (32, _SK_FLOAT),
    "exclusiveMinimum": (33, _SK_FLOAT),
    "maxLength": (34, _SK_NONNEG_INT),
    "minLength": (35, _SK_NONNEG_INT),
    "pattern": (36, _SK_STR),
    "maxItems": (37, _SK_NONNEG_INT),
    "minItems": (38, _SK_NONNEG_INT),
    "uniqueItems": (39, _SK_BOOL),
    "maxContains": (40, _SK_NONNEG_INT),
    "minContains": (41, _SK_NONNEG_INT),
    "maxProperties": (42, _SK_NONNEG_INT),
    "minProperties": (43, _SK_NONNEG_INT),
    "required": (44, _SK_STR_LIST),
    "format": (46, _SK_STR),
    "contentEncoding": (47, _SK_STR),
    "contentMediaType": (48, _SK_STR),
    "contentSchema": (49, _SK_SCHEMA_OR_BOOL),
    "title": (50, _SK_STR),
    "description": (51, _SK_STR),
    "default": (52, _SK_JSON_ANY),
    "deprecated": (53, _SK_BOOL),
    "readOnly": (54, _SK_BOOL),
    "writeOnly": (55, _SK_BOOL),
    "examples": (56, _SK_JSON_LIST),
    "discriminator": (57, _SK_DISCRIMINATOR),
    "example": (60, _SK_JSON_ANY),
}
_STANDARD_HTTP_METHOD_LOWER: dict[str, str] = {
    "GET": "get",
    "POST": "post",
    "PUT": "put",
    "DELETE": "delete",
    "PATCH": "patch",
    "OPTIONS": "options",
    "HEAD": "head",
    "TRACE": "trace",
}
_VERIFIED_PARAM_PATH_SKIP: tuple[Any, bool] = (None, False)


def _is_authentic_openapi_models_module(mod: Any) -> bool:
    if not isinstance(mod, types.ModuleType):
        return False
    if sys.modules.get("fastapi.openapi.models") is not mod:
        return False
    mod_file = getattr(mod, "__file__", None)
    if type(mod_file) is not str or not mod_file:
        return False
    if _EXPECTED_OPENAPI_MODELS_FILE is not None:
        norm_mod = os.path.normcase(os.path.abspath(mod_file))
        if norm_mod != _EXPECTED_OPENAPI_MODELS_FILE and norm_mod != (
            _EXPECTED_OPENAPI_MODELS_FILE + "c"
        ):
            return False
    return True


def _snapshot_model_fields(model_fields: dict[str, Any]) -> _ModelFieldsSnapshot:
    return tuple(
        (
            fname,
            fi,
            fi.annotation,
            fi.default,
            fi.default_factory,
            fi.alias,
            fi.validation_alias,
            fi.serialization_alias,
            fi.exclude,
            tuple(fi.metadata),
        )
        for fname, fi in model_fields.items()
    )


def _model_fields_match_snapshot(
    model_fields: Any, snapshot: _ModelFieldsSnapshot
) -> bool:
    if type(model_fields) is not dict or len(model_fields) != len(snapshot):
        return False
    for (fname, fi), (
        s_name,
        s_fi,
        s_ann,
        s_def,
        s_df,
        s_alias,
        s_val_alias,
        s_ser_alias,
        s_exc,
        s_meta,
    ) in zip(model_fields.items(), snapshot, strict=True):
        if (
            fname != s_name
            or fi is not s_fi
            or fi.annotation is not s_ann
            or fi.default is not s_def
            or fi.default_factory is not s_df
            or fi.alias is not s_alias
            or fi.validation_alias is not s_val_alias
            or fi.serialization_alias is not s_ser_alias
            or fi.exclude is not s_exc
        ):
            return False
        cur_meta = fi.metadata
        if len(cur_meta) != len(s_meta):
            return False
        for m_cur, m_snap in zip(cur_meta, s_meta, strict=True):
            if m_cur is not m_snap:
                return False
    return True


def _ensure_openapi_models_loaded() -> Any:
    global _OPENAPI_MODELS_MODULE
    global _DEFAULT_OPENAPI_MODEL
    global _DEFAULT_REFERENCE_MODEL
    global _LAZY_DEFAULT_MODELS
    global _PATH_ITEM_GUARDED_MODELS
    global _CLEAN_EMITTER_GUARDED_MODELS
    mod = _OPENAPI_MODELS_MODULE
    if mod is not None:
        return mod
    with _OPENAPI_MODELS_LOCK:
        mod = _OPENAPI_MODELS_MODULE
        if mod is not None:
            return mod
        from fastapi.openapi import models as _oai_models

        if not _is_authentic_openapi_models_module(_oai_models):
            return _oai_models
        sec_mod = sys.modules.get("fastapi.openapi._security_models")
        bmwc: Any = getattr(sec_mod, "BaseModelWithConfig", None) if sec_mod else None
        if (
            bmwc is None
            or type(bmwc) is not _BASE_MODEL_META
            or getattr(bmwc, "__module__", None) != "fastapi.openapi._security_models"
            or getattr(bmwc, "__qualname__", None) != "BaseModelWithConfig"
            or bmwc.__bases__ != (BaseModel,)
            or type(bmwc.model_fields) is not dict
            or bool(bmwc.model_fields)
        ):
            return _oai_models
        guarded: list[
            tuple[str, Any, dict[str, Any], tuple[Any, ...], _ModelFieldsSnapshot]
        ] = []
        cls_map: dict[str, Any] = {
            "BaseModel": BaseModel,
            "BaseModelWithConfig": bmwc,
        }
        for (
            cls_name,
            expected_cfg,
            base_name,
            expected_fields,
        ) in _CLEAN_EMITTER_GUARDED_SPEC:
            cls_obj: Any = getattr(_oai_models, cls_name, None)
            expected_base = cls_map.get(base_name)
            if (
                expected_base is None
                or cls_obj is None
                or type(cls_obj) is not _BASE_MODEL_META
                or getattr(cls_obj, "__module__", None) != "fastapi.openapi.models"
                or getattr(cls_obj, "__qualname__", None) != cls_name
                or cls_obj.__bases__ != (expected_base,)
            ):
                return _oai_models
            mf = getattr(cls_obj, "model_fields", None)
            if type(mf) is not dict or tuple(mf.keys()) != expected_fields:
                return _oai_models
            cls_map[cls_name] = cls_obj
            guarded.append(
                (
                    cls_name,
                    cls_obj,
                    expected_cfg,
                    (expected_base,),
                    _snapshot_model_fields(mf),
                )
            )
        _DEFAULT_OPENAPI_MODEL = cls_map["OpenAPI"]
        _DEFAULT_REFERENCE_MODEL = cls_map["Reference"]
        _LAZY_DEFAULT_MODELS = {
            lazy_name: cls_map[lazy_name] for lazy_name in _LAZY_OPENAPI_MODEL_NAMES
        }
        _PATH_ITEM_GUARDED_MODELS = (
            cls_map["OpenAPI"],
            cls_map["PathItem"],
            cls_map["Operation"],
            cls_map["Parameter"],
            cls_map["Reference"],
        )
        _CLEAN_EMITTER_GUARDED_MODELS = tuple(guarded)
        _OPENAPI_MODELS_MODULE = _oai_models
        return _oai_models


def __getattr__(name: str) -> Any:
    if name in _LAZY_OPENAPI_MODEL_NAME_SET:
        mod = _ensure_openapi_models_loaded()
        live_mod = sys.modules.get("fastapi.openapi.models", _UNSET_GLOBAL)
        target_mod = live_mod if isinstance(live_mod, types.ModuleType) else mod
        val = getattr(target_mod, name)
        if (
            _OPENAPI_MODELS_MODULE is not None
            and target_mod is _OPENAPI_MODELS_MODULE
            and val is _LAZY_DEFAULT_MODELS.get(name)
        ):
            return globals().setdefault(name, val)
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | _LAZY_OPENAPI_MODEL_NAME_SET)


def _get_openapi_model_cls() -> Any:
    oai_cls = globals().get("OpenAPI", _UNSET_GLOBAL)
    if oai_cls is not _UNSET_GLOBAL:
        return oai_cls
    return __getattr__("OpenAPI")


def _is_unpatched_pydantic_base_method(fn: Any, expected_qualname: str) -> bool:
    return (
        type(fn) is types.FunctionType
        and fn.__module__ == "pydantic.main"
        and fn.__qualname__ == expected_qualname
        and not hasattr(fn, "__wrapped__")
        and (
            _PYDANTIC_MAIN_FILE is None
            or fn.__code__.co_filename == _PYDANTIC_MAIN_FILE
        )
    )


def _has_unpatched_base_model_dump() -> bool:
    dump_fn = BaseModel.model_dump
    return dump_fn is _DEFAULT_BASE_MODEL_DUMP and _is_unpatched_pydantic_base_method(
        dump_fn, "BaseModel.model_dump"
    )


def _has_unpatched_jsonable_encoder() -> bool:
    enc = jsonable_encoder
    return (
        enc is _DEFAULT_JSONABLE_ENCODER
        and type(enc) is types.FunctionType
        and enc.__module__ == "fastapi.encoders"
        and enc.__qualname__ == "jsonable_encoder"
        and not hasattr(enc, "__wrapped__")
        and (
            _FASTAPI_ENCODERS_FILE is None
            or enc.__code__.co_filename == _FASTAPI_ENCODERS_FILE
        )
    )


def _has_no_pydantic_decorators(model_cls: Any) -> bool:
    decs = getattr(model_cls, "__pydantic_decorators__", None)
    if decs is None:
        return True
    return not (
        decs.model_validators
        or decs.field_validators
        or decs.root_validators
        or decs.field_serializers
        or decs.model_serializers
        or decs.computed_fields
    )


def _has_unpatched_base_model_core() -> bool:
    init_fn = BaseModel.__init__
    post_init_fn = BaseModel.model_post_init
    pydantic_pkg = sys.modules.get("pydantic")
    return (
        BaseModel is getattr(_pydantic_main, "BaseModel", None)
        and getattr(pydantic_pkg, "BaseModel", None) is BaseModel
        and BaseModel.__module__ == "pydantic.main"
        and BaseModel.__qualname__ == "BaseModel"
        and BaseModel.__new__ is object.__new__
        and init_fn is _DEFAULT_BASE_MODEL_INIT
        and _is_unpatched_pydantic_base_method(init_fn, "BaseModel.__init__")
        and post_init_fn is _DEFAULT_BASE_MODEL_POST_INIT
        and _is_unpatched_pydantic_base_method(
            post_init_fn, "BaseModel.model_post_init"
        )
        and _has_unpatched_base_model_dump()
        and type(BaseModel.model_config) is dict
        and not BaseModel.model_config
        and type(BaseModel.model_fields) is dict
        and not BaseModel.model_fields
        and getattr(BaseModel, "__pydantic_post_init__", None) is None
        and _has_no_pydantic_decorators(BaseModel)
    )


def _has_active_pydantic_plugin() -> bool:
    loader = sys.modules.get("pydantic.plugin._loader", _UNSET_GLOBAL)
    if loader is None:
        return True
    if loader is _UNSET_GLOBAL:
        try:
            from pydantic.plugin import _loader as loader
        except Exception:
            return True
    plugins_fn = getattr(loader, "get_plugins", None)
    if not callable(plugins_fn):
        return True
    try:
        plugins = plugins_fn()
    except Exception:
        return True
    for plugin in plugins:
        p_cls = type(plugin)
        if (
            p_cls.__module__ == "logfire.integrations.pydantic"
            and p_cls.__name__ == "LogfirePydanticPlugin"
        ):
            lf_mod = sys.modules.get("logfire.integrations.pydantic")
            get_cfg = (
                getattr(lf_mod, "get_pydantic_plugin_config", None)
                if lf_mod is not None
                else None
            )
            if callable(get_cfg):
                try:
                    if getattr(get_cfg(), "record", None) == "off":
                        continue
                except Exception:
                    return True
        return True
    return False


def _is_unhooked_schema_validator(validator: Any) -> bool:
    if type(validator) is _DEFAULT_OPENAPI_VALIDATOR_TYPE:
        return True
    inner = getattr(validator, "_schema_validator", None)
    if type(inner) is _DEFAULT_OPENAPI_VALIDATOR_TYPE:
        vp = getattr(validator, "validate_python", None)
        return type(vp) is types.BuiltinMethodType and vp.__self__ is inner
    return False


def _is_unhooked_mock_val_ser(obj: Any, expected_type: Any) -> bool:
    mock_cls = _DEFAULT_MOCK_VAL_SER_TYPE
    if (
        mock_cls is None
        or type(obj) is not mock_cls
        or getattr(mock_cls, "__getattr__", None) is not _DEFAULT_MOCK_VAL_SER_GETATTR
        or obj._val_or_ser is not expected_type
    ):
        return False
    attempt_rebuild = obj._attempt_rebuild
    return attempt_rebuild is None or (
        type(attempt_rebuild) is types.FunctionType
        and attempt_rebuild.__module__.startswith("pydantic._internal.")
        and not hasattr(attempt_rebuild, "__wrapped__")
    )


def _is_unpatched_model_cls(
    cls: Any,
    expected_module: str,
    expected_qualname: str,
    expected_cfg: dict[str, Any],
    expected_bases: tuple[Any, ...],
    fields_snapshot: _ModelFieldsSnapshot,
) -> bool:
    if (
        type(cls) is not _BASE_MODEL_META
        or cls.__module__ != expected_module
        or cls.__qualname__ != expected_qualname
        or cls.__bases__ != expected_bases
        or cls.__new__ is not object.__new__
        or cls.__init__ is not BaseModel.__init__
        or cls.model_post_init is not BaseModel.model_post_init
        or cls.model_dump is not BaseModel.model_dump
        or getattr(cls, "__pydantic_post_init__", None) is not None
        or type(cls.model_config) is not dict
        or cls.model_config != expected_cfg
        or not _has_no_pydantic_decorators(cls)
        or not _model_fields_match_snapshot(
            getattr(cls, "model_fields", None), fields_snapshot
        )
    ):
        return False
    val = getattr(cls, "__pydantic_validator__", None)
    ser = getattr(cls, "__pydantic_serializer__", None)
    if getattr(cls, "__pydantic_complete__", False):
        if type(val) is _DEFAULT_MOCK_VAL_SER_TYPE or not _is_unhooked_schema_validator(
            val
        ):
            return False
        if type(ser) is not _DEFAULT_OPENAPI_SERIALIZER_TYPE:
            return False
    else:
        if type(val) is _DEFAULT_MOCK_VAL_SER_TYPE:
            if not _is_unhooked_mock_val_ser(val, _DEFAULT_OPENAPI_VALIDATOR_TYPE):
                return False
        elif not _is_unhooked_schema_validator(val):
            return False
        if type(ser) is _DEFAULT_MOCK_VAL_SER_TYPE:
            if not _is_unhooked_mock_val_ser(ser, _DEFAULT_OPENAPI_SERIALIZER_TYPE):
                return False
        elif type(ser) is not _DEFAULT_OPENAPI_SERIALIZER_TYPE:
            return False
    return True


def _can_use_clean_openapi_emitter() -> bool:
    if not _has_unpatched_jsonable_encoder() or not _has_unpatched_base_model_core():
        return False
    if _has_active_pydantic_plugin():
        return False
    sec_mod = sys.modules.get("fastapi.openapi._security_models", _UNSET_GLOBAL)
    if sec_mod is not _UNSET_GLOBAL:
        if not isinstance(sec_mod, types.ModuleType):
            return False
        bmwc = getattr(sec_mod, "BaseModelWithConfig", None)
        if not _is_unpatched_model_cls(
            bmwc,
            "fastapi.openapi._security_models",
            "BaseModelWithConfig",
            _BASE_MODEL_WITH_CONFIG_CFG,
            (BaseModel,),
            (),
        ):
            return False
    g = globals()
    any_lazy_global = False
    for lazy_name in _LAZY_OPENAPI_MODEL_NAMES:
        if lazy_name in g:
            any_lazy_global = True
            gv = g[lazy_name]
            if (
                type(gv) is not _BASE_MODEL_META
                or getattr(gv, "__module__", None) != "fastapi.openapi.models"
                or getattr(gv, "__qualname__", None) != lazy_name
            ):
                return False
    mod_in_sys = sys.modules.get("fastapi.openapi.models", _UNSET_GLOBAL)
    if mod_in_sys is _UNSET_GLOBAL and not any_lazy_global:
        return True
    if mod_in_sys is not _UNSET_GLOBAL and not isinstance(mod_in_sys, types.ModuleType):
        return False
    mod = _ensure_openapi_models_loaded()
    if (
        _OPENAPI_MODELS_MODULE is None
        or mod is not _OPENAPI_MODELS_MODULE
        or sys.modules.get("fastapi.openapi.models") is not mod
    ):
        return False
    for (
        cls_name,
        cls_obj,
        expected_cfg,
        expected_bases,
        fields_snapshot,
    ) in _CLEAN_EMITTER_GUARDED_MODELS:
        if getattr(mod, cls_name, None) is not cls_obj:
            return False
        if cls_name in _LAZY_OPENAPI_MODEL_NAME_SET and cls_name in g:
            if g[cls_name] is not cls_obj:
                return False
        if not _is_unpatched_model_cls(
            cls_obj,
            "fastapi.openapi.models",
            cls_name,
            expected_cfg,
            expected_bases,
            fields_snapshot,
        ):
            return False
    return True


_EXACT_JSON_SCALARS_WITH_NULL: frozenset[type[Any]] = frozenset(
    {str, int, bool, type(None)}
)


def _try_copy_plain_json_allow_null(
    val: Any, depth: int = 0, budget: list[int] | None = None
) -> Any:
    if depth >= _CLEAN_EMIT_MAX_DEPTH:
        return _CLEAN_EMIT_BAIL
    t = type(val)
    scalars = _EXACT_JSON_SCALARS_WITH_NULL
    if t in scalars:
        return val
    if t is float:
        return val if math.isfinite(val) else _CLEAN_EMIT_BAIL
    bail = _CLEAN_EMIT_BAIL
    if budget is None:
        budget = [_COPY_ALLOW_NULL_MAX_CONTAINERS]
    if t is list:
        if not val:
            return []
        rem = budget[0] - 1
        if rem < 0:
            return bail
        budget[0] = rem
        next_depth = depth + 1
        out_list: list[Any] = []
        for item in val:
            it = type(item)
            if it in scalars:
                out_list.append(item)
            elif it is float:
                if not math.isfinite(item):
                    return bail
                out_list.append(item)
            else:
                copied = _try_copy_plain_json_allow_null(item, next_depth, budget)
                if copied is bail:
                    return bail
                out_list.append(copied)
        return out_list
    if t is dict:
        if not val:
            return {}
        rem = budget[0] - 1
        if rem < 0:
            return bail
        budget[0] = rem
        next_depth = depth + 1
        out_dict: dict[str, Any] = {}
        for k, v in val.items():
            if type(k) is not str:
                return bail
            vt = type(v)
            if vt in scalars:
                out_dict[k] = v
            elif vt is float:
                if not math.isfinite(v):
                    return bail
                out_dict[k] = v
            else:
                copied = _try_copy_plain_json_allow_null(v, next_depth, budget)
                if copied is bail:
                    return bail
                out_dict[k] = copied
        return out_dict
    return bail


def _copy_clean_json_no_null(val: Any, depth: int) -> Any:
    if depth >= _CLEAN_EMIT_MAX_DEPTH:
        return _CLEAN_EMIT_BAIL
    t = type(val)
    if t in _EXACT_JSON_SCALARS_NO_NULL:
        return val
    if t is float:
        return val if math.isfinite(val) else _CLEAN_EMIT_BAIL
    if t is list:
        if not val:
            return []
        next_depth = depth + 1
        out_list: list[Any] = []
        scalars = _EXACT_JSON_SCALARS_NO_NULL
        bail = _CLEAN_EMIT_BAIL
        for item in val:
            it = type(item)
            if it in scalars:
                out_list.append(item)
            elif it is float:
                if not math.isfinite(item):
                    return bail
                out_list.append(item)
            else:
                copied = _copy_clean_json_no_null(item, next_depth)
                if copied is bail:
                    return bail
                out_list.append(copied)
        return out_list
    if t is dict:
        if not val:
            return {}
        next_depth = depth + 1
        out_dict: dict[str, Any] = {}
        scalars = _EXACT_JSON_SCALARS_NO_NULL
        bail = _CLEAN_EMIT_BAIL
        for k, v in val.items():
            if type(k) is not str or (k and k[0] == "_" and k.startswith("_sa")):
                return bail
            vt = type(v)
            if vt in scalars:
                out_dict[k] = v
            elif vt is float:
                if not math.isfinite(v):
                    return bail
                out_dict[k] = v
            else:
                copied = _copy_clean_json_no_null(v, next_depth)
                if copied is bail:
                    return bail
                out_dict[k] = copied
        return out_dict
    return _CLEAN_EMIT_BAIL


def _try_normalize_clean_discriminator(raw: Any) -> Any:
    if type(raw) is not dict or "propertyName" not in raw:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _DISCRIMINATOR_CLEAN_KEYS:
            return _CLEAN_EMIT_BAIL
    prop_name = raw["propertyName"]
    if type(prop_name) is not str:
        return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {"propertyName": prop_name}
    if "mapping" in raw:
        mapping = raw["mapping"]
        if mapping is not None:
            if type(mapping) is not dict:
                return _CLEAN_EMIT_BAIL
            clean_mapping: dict[str, str] = {}
            for mk, mv in mapping.items():
                if (
                    type(mk) is not str
                    or (mk and mk[0] == "_" and mk.startswith("_sa"))
                    or type(mv) is not str
                ):
                    return _CLEAN_EMIT_BAIL
                clean_mapping[mk] = mv
            out["mapping"] = clean_mapping
    return out


def _try_normalize_clean_schema(raw: Any, depth: int) -> Any:
    if depth >= _CLEAN_EMIT_MAX_DEPTH or type(raw) is not dict:
        return _CLEAN_EMIT_BAIL
    if not raw:
        return {}
    specs = _SCHEMA_FIELD_SPECS
    bail = _CLEAN_EMIT_BAIL
    next_depth = depth + 1
    items: list[tuple[int, str, Any]] = []
    prev_rank = -1
    in_order = True
    for k, v in raw.items():
        if type(k) is not str:
            return bail
        spec = specs.get(k)
        if spec is None:
            return bail
        if v is None:
            continue
        rank, kind = spec
        nv: Any
        if kind == _SK_STR:
            if type(v) is not str:
                return bail
            nv = v
        elif kind == _SK_BOOL:
            if type(v) is not bool:
                return bail
            nv = v
        elif kind == _SK_NONNEG_INT:
            if type(v) is not int or v < 0:
                return bail
            nv = v
        elif kind == _SK_FLOAT or kind == _SK_POS_FLOAT:
            vt = type(v)
            if vt is float:
                if not math.isfinite(v):
                    return bail
                nv = v
            elif vt is int:
                try:
                    fv = float(v)
                except OverflowError:
                    return bail
                if not math.isfinite(fv):
                    return bail
                nv = fv
            else:
                return bail
            if kind == _SK_POS_FLOAT and not (nv > 0.0):
                return bail
        elif kind == _SK_TYPE:
            vt = type(v)
            if vt is str:
                if v not in _SCHEMA_TYPE_VALUES:
                    return bail
                nv = v
            elif vt is list:
                clean_types: list[str] = []
                for elem in v:
                    if type(elem) is not str or elem not in _SCHEMA_TYPE_VALUES:
                        return bail
                    clean_types.append(elem)
                nv = clean_types
            else:
                return bail
        elif kind == _SK_STR_LIST:
            if type(v) is not list:
                return bail
            clean_strs: list[str] = []
            for elem in v:
                if type(elem) is not str:
                    return bail
                clean_strs.append(elem)
            nv = clean_strs
        elif kind == _SK_SCHEMA_OR_BOOL:
            vt = type(v)
            if vt is bool:
                nv = v
            elif vt is dict:
                nv = _try_normalize_clean_schema(v, next_depth)
                if nv is bail:
                    return bail
            else:
                return bail
        elif kind == _SK_SCHEMA_OR_BOOL_LIST:
            if type(v) is not list:
                return bail
            clean_sub_list: list[Any] = []
            for elem in v:
                et = type(elem)
                if et is bool:
                    clean_sub_list.append(elem)
                elif et is dict:
                    ne = _try_normalize_clean_schema(elem, next_depth)
                    if ne is bail:
                        return bail
                    clean_sub_list.append(ne)
                else:
                    return bail
            nv = clean_sub_list
        elif kind == _SK_SCHEMA_OR_BOOL_DICT:
            if type(v) is not dict:
                return bail
            clean_sub_dict: dict[str, Any] = {}
            for dk, dv in v.items():
                if type(dk) is not str or (
                    dk and dk[0] == "_" and dk.startswith("_sa")
                ):
                    return bail
                dvt = type(dv)
                if dvt is bool:
                    clean_sub_dict[dk] = dv
                elif dvt is dict:
                    ndv = _try_normalize_clean_schema(dv, next_depth)
                    if ndv is bail:
                        return bail
                    clean_sub_dict[dk] = ndv
                else:
                    return bail
            nv = clean_sub_dict
        elif kind == _SK_JSON_ANY:
            nv = _copy_clean_json_no_null(v, next_depth)
            if nv is bail:
                return bail
        elif kind == _SK_JSON_LIST:
            if type(v) is not list:
                return bail
            nv = _copy_clean_json_no_null(v, next_depth)
            if nv is bail:
                return bail
        else:
            nv = _try_normalize_clean_discriminator(v)
            if nv is bail:
                return bail
        if rank < prev_rank:
            in_order = False
        prev_rank = rank
        items.append((rank, k, nv))
    if not in_order:
        items.sort()
    return {k: nv for _, k, nv in items}


def _try_normalize_clean_media_type(raw: Any, depth: int) -> Any:
    if type(raw) is not dict:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _MEDIA_TYPE_CLEAN_KEYS:
            return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {}
    if "schema" in raw:
        schema_val = raw["schema"]
        if schema_val is not None:
            norm_schema = _try_normalize_clean_schema(schema_val, depth + 1)
            if norm_schema is _CLEAN_EMIT_BAIL:
                return _CLEAN_EMIT_BAIL
            out["schema"] = norm_schema
    if "example" in raw:
        ex_val = raw["example"]
        if ex_val is not None:
            norm_ex = _copy_clean_json_no_null(ex_val, depth + 1)
            if norm_ex is _CLEAN_EMIT_BAIL:
                return _CLEAN_EMIT_BAIL
            out["example"] = norm_ex
    return out


def _try_normalize_clean_content_map(raw: Any, depth: int) -> Any:
    if type(raw) is not dict:
        return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {}
    for mk, mv in raw.items():
        if type(mk) is not str or (mk and mk[0] == "_" and mk.startswith("_sa")):
            return _CLEAN_EMIT_BAIL
        norm_mv = _try_normalize_clean_media_type(mv, depth + 1)
        if norm_mv is _CLEAN_EMIT_BAIL:
            return _CLEAN_EMIT_BAIL
        out[mk] = norm_mv
    return out


def _try_normalize_clean_request_body(raw: Any, depth: int) -> Any:
    if type(raw) is not dict or "content" not in raw:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _REQUEST_BODY_CLEAN_KEYS:
            return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {}
    if "description" in raw:
        desc = raw["description"]
        if desc is not None:
            if type(desc) is not str:
                return _CLEAN_EMIT_BAIL
            out["description"] = desc
    norm_content = _try_normalize_clean_content_map(raw["content"], depth + 1)
    if norm_content is _CLEAN_EMIT_BAIL:
        return _CLEAN_EMIT_BAIL
    out["content"] = norm_content
    if "required" in raw:
        req = raw["required"]
        if req is not None:
            if type(req) is not bool:
                return _CLEAN_EMIT_BAIL
            out["required"] = req
    return out


def _try_normalize_clean_response(raw: Any, depth: int) -> Any:
    if type(raw) is not dict or "description" not in raw:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _RESPONSE_CLEAN_KEYS:
            return _CLEAN_EMIT_BAIL
    desc = raw["description"]
    if type(desc) is not str:
        return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {"description": desc}
    if "content" in raw:
        content = raw["content"]
        if content is not None:
            norm_content = _try_normalize_clean_content_map(content, depth + 1)
            if norm_content is _CLEAN_EMIT_BAIL:
                return _CLEAN_EMIT_BAIL
            out["content"] = norm_content
    return out


def _try_normalize_clean_operation(raw: Any, depth: int) -> Any:
    if type(raw) is not dict:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _OPERATION_CLEAN_KEYS:
            return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {}
    if "tags" in raw:
        tags = raw["tags"]
        if tags is not None:
            if type(tags) is not list:
                return _CLEAN_EMIT_BAIL
            clean_tags: list[str] = []
            for t in tags:
                if type(t) is not str:
                    return _CLEAN_EMIT_BAIL
                clean_tags.append(t)
            out["tags"] = clean_tags
    if "summary" in raw:
        summary = raw["summary"]
        if summary is not None:
            if type(summary) is not str:
                return _CLEAN_EMIT_BAIL
            out["summary"] = summary
    if "description" in raw:
        desc = raw["description"]
        if desc is not None:
            if type(desc) is not str:
                return _CLEAN_EMIT_BAIL
            out["description"] = desc
    if "operationId" in raw:
        op_id = raw["operationId"]
        if op_id is not None:
            if type(op_id) is not str:
                return _CLEAN_EMIT_BAIL
            out["operationId"] = op_id
    if "requestBody" in raw:
        req_body = raw["requestBody"]
        if req_body is not None:
            norm_rb = _try_normalize_clean_request_body(req_body, depth + 1)
            if norm_rb is _CLEAN_EMIT_BAIL:
                return _CLEAN_EMIT_BAIL
            out["requestBody"] = norm_rb
    if "responses" in raw:
        responses = raw["responses"]
        if responses is not None:
            if type(responses) is not dict:
                return _CLEAN_EMIT_BAIL
            clean_resps: dict[str, Any] = {}
            for sc, rv in responses.items():
                if type(sc) is not str or (
                    sc and sc[0] == "_" and sc.startswith("_sa")
                ):
                    return _CLEAN_EMIT_BAIL
                norm_rv = _try_normalize_clean_response(rv, depth + 1)
                if norm_rv is _CLEAN_EMIT_BAIL:
                    return _CLEAN_EMIT_BAIL
                clean_resps[sc] = norm_rv
            out["responses"] = clean_resps
    if "deprecated" in raw:
        dep = raw["deprecated"]
        if dep is not None:
            if type(dep) is not bool:
                return _CLEAN_EMIT_BAIL
            out["deprecated"] = dep
    return out


def _try_normalize_clean_path_item(raw: Any) -> Any:
    if type(raw) is not dict:
        return _CLEAN_EMIT_BAIL
    for k in raw:
        if type(k) is not str or k not in _PATH_ITEM_OPERATION_KEY_SET:
            return _CLEAN_EMIT_BAIL
    out: dict[str, Any] = {}
    for method_key in _PATH_ITEM_OPERATION_KEYS:
        if method_key in raw:
            op = raw[method_key]
            if op is None:
                continue
            norm_op = _try_normalize_clean_operation(op, 1)
            if norm_op is _CLEAN_EMIT_BAIL:
                return _CLEAN_EMIT_BAIL
            out[method_key] = norm_op
    return out


def _try_emit_clean_openapi(
    *,
    openapi_version: str,
    title: str,
    version: str,
    summary: str | None,
    description: str | None,
    terms_of_service: str | None,
    contact: dict[str, str | Any] | None,
    license_info: dict[str, str | Any] | None,
    servers: list[dict[str, str | Any]] | None,
    paths: dict[str, dict[str, Any]],
    webhook_paths: dict[str, dict[str, Any]],
    components: dict[str, dict[str, Any]],
    tags: list[dict[str, Any]] | None,
    external_docs: dict[str, Any] | None,
    _owned_clean_paths: bool = False,
    _dirty_path_formats: set[str] | None = None,
) -> dict[str, Any] | None:
    if (
        type(openapi_version) is not str
        or type(title) is not str
        or type(version) is not str
        or (summary is not None and type(summary) is not str)
        or (description is not None and type(description) is not str)
        or (terms_of_service is not None and type(terms_of_service) is not str)
        or contact
        or license_info
        or servers
        or webhook_paths
        or tags
        or external_docs
    ):
        return None
    if components and (len(components) != 1 or "schemas" not in components):
        return None
    clean_info: dict[str, Any] = {"title": title}
    if summary:
        clean_info["summary"] = summary
    if description:
        clean_info["description"] = description
    if terms_of_service:
        clean_info["termsOfService"] = terms_of_service
    clean_info["version"] = version
    clean_paths: dict[str, Any] = {}
    bail = _CLEAN_EMIT_BAIL
    for pk, pv in paths.items():
        if (
            type(pk) is not str
            or (pk and pk[0] == "_" and pk.startswith("_sa"))
            or type(pv) is not dict
        ):
            return None
        if _is_param_bearing_path_item(pv):
            if _owned_clean_paths and (
                _dirty_path_formats is None or pk not in _dirty_path_formats
            ):
                norm_pv: Any = pv
            else:
                norm_pv = _copy_clean_json_no_null(pv, 0)
        else:
            norm_pv = _try_normalize_clean_path_item(pv)
        if norm_pv is bail:
            return None
        clean_paths[pk] = norm_pv
    if components:
        raw_schemas = components["schemas"]
        if type(raw_schemas) is not dict:
            return None
        clean_schemas: dict[str, Any] = {}
        for sk, sv in raw_schemas.items():
            if (
                type(sk) is not str
                or (sk and sk[0] == "_" and sk.startswith("_sa"))
                or type(sv) is not dict
            ):
                return None
            norm_sv = _try_normalize_clean_schema(sv, 0)
            if norm_sv is bail:
                return None
            clean_schemas[sk] = norm_sv
        return {
            "openapi": openapi_version,
            "info": clean_info,
            "paths": clean_paths,
            "components": {"schemas": clean_schemas},
        }
    return {
        "openapi": openapi_version,
        "info": clean_info,
        "paths": clean_paths,
    }


def _can_skip_param_path_item_validation() -> bool:
    global _VERIFIED_PARAM_PATH_SKIP
    if not _has_unpatched_base_model_core():
        return False
    g_oai = globals().get("OpenAPI", _UNSET_GLOBAL)
    if g_oai is not _UNSET_GLOBAL and (
        _DEFAULT_OPENAPI_MODEL is None or g_oai is not _DEFAULT_OPENAPI_MODEL
    ):
        return False
    mod_in_sys = sys.modules.get("fastapi.openapi.models", _UNSET_GLOBAL)
    if mod_in_sys is not _UNSET_GLOBAL and not isinstance(mod_in_sys, types.ModuleType):
        return False
    mod = _ensure_openapi_models_loaded()
    default_oai = _DEFAULT_OPENAPI_MODEL
    ref_cls = _DEFAULT_REFERENCE_MODEL
    live_oai: Any = getattr(mod, "OpenAPI", _UNSET_GLOBAL)
    if (
        _OPENAPI_MODELS_MODULE is None
        or mod is not _OPENAPI_MODELS_MODULE
        or sys.modules.get("fastapi.openapi.models") is not mod
        or default_oai is None
        or ref_cls is None
        or live_oai is not default_oai
    ):
        return False
    oai_cls: Any = _get_openapi_model_cls()
    if (
        oai_cls is not default_oai
        or oai_cls.__module__ != "fastapi.openapi.models"
        or oai_cls.__qualname__ != "OpenAPI"
        or oai_cls.__init__ is not BaseModel.__init__
        or oai_cls.__new__ is not object.__new__
        or oai_cls.model_post_init is not BaseModel.model_post_init
    ):
        return False
    oai_cfg = oai_cls.model_config
    if (
        oai_cfg.get("strict")
        or oai_cfg.get("str_strip_whitespace")
        or oai_cfg.get("str_to_lower")
        or oai_cfg.get("str_to_upper")
        or oai_cfg.get("str_min_length") is not None
        or oai_cfg.get("str_max_length") is not None
    ):
        return False
    ref_cfg = ref_cls.model_config
    if ref_cfg.get("validate_by_name") or ref_cfg.get("populate_by_name"):
        return False
    for model_cls in _PATH_ITEM_GUARDED_MODELS:
        if (
            model_cls.model_post_init is not BaseModel.model_post_init
            or getattr(model_cls, "__pydantic_post_init__", None) is not None
        ):
            return False
        decs = getattr(model_cls, "__pydantic_decorators__", None)
        if decs is not None and (
            decs.model_validators or decs.field_validators or decs.root_validators
        ):
            return False
    if not oai_cls.__pydantic_complete__:
        cur_val = getattr(oai_cls, "__pydantic_validator__", None)
        if type(cur_val) is _DEFAULT_MOCK_VAL_SER_TYPE:
            if not _is_unhooked_mock_val_ser(cur_val, _DEFAULT_OPENAPI_VALIDATOR_TYPE):
                return False
        elif not _is_unhooked_schema_validator(cur_val):
            return False
        oai_cls.model_rebuild()
    validator = oai_cls.__pydantic_validator__
    if not _is_unhooked_schema_validator(validator):
        return False
    cached_validator, cached_ok = _VERIFIED_PARAM_PATH_SKIP
    if cached_validator is validator:
        return cached_ok
    try:
        probe_paths: dict[str, Any] = {
            f"/{in_val}": {
                "get": {
                    "responses": {"200": {"description": "OK"}},
                    "parameters": [
                        {
                            "name": "p",
                            "in": in_val,
                            "required": True,
                            "schema": {"type": "string"},
                        }
                    ],
                }
            }
            for in_val in ("path", "query", "header", "cookie")
        }
        probe_model = oai_cls(
            openapi="3.1.0",
            info={"title": "", "version": ""},
            paths=probe_paths,
        )
        ok = (
            isinstance(probe_model.paths, dict)
            and len(probe_model.paths) == 4
            and all(
                type(probe_model.paths.get(f"/{in_val}")) is dict
                for in_val in ("path", "query", "header", "cookie")
            )
        )
    except Exception:
        ok = False
    _VERIFIED_PARAM_PATH_SKIP = (validator, ok)
    return ok


def _is_param_bearing_path_item(path_item: Any) -> bool:
    if type(path_item) is not dict:
        return False
    for method_key in _PATH_ITEM_OPERATION_KEYS:
        op = path_item.get(method_key)
        if type(op) is dict:
            op_params = op.get("parameters")
            if type(op_params) is list and op_params:
                for p in op_params:
                    if type(p) is dict and "$ref" not in p and type(p.get("in")) is str:
                        return True
    return False


@dataclass(slots=True)
class _OpenAPIGenerationCache:
    dependency_data: dict[int, tuple[Dependant, _OpenAPIDependencyData, bool]] = field(
        default_factory=dict
    )
    param_models: dict[
        int, tuple[ModelField, type[BaseModel] | None, tuple[ModelField, ...]]
    ] = field(default_factory=dict)
    non_model_annotations: dict[tuple[int, bool], Any] = field(default_factory=dict)
    uses_scopes_cache: _UsesScopesCache = field(default_factory=dict)
    computed_scopes: dict[int, tuple[Any, str]] = field(default_factory=dict)
    is_security_call: dict[int, tuple[Any, bool]] = field(default_factory=dict)
    response_status_codes: dict[int, tuple[type[Response], str]] = field(
        default_factory=dict
    )
    security_definitions: dict[int, tuple[Any, dict[str, Any]]] = field(
        default_factory=dict
    )
    title_cache: dict[str, str] = field(default_factory=dict)
    dirty_path_formats: set[str] = field(default_factory=set)
    field_schema_copy_cache: dict[
        tuple[int, int, bool],
        tuple[dict[str, Any], int, tuple[str, ...], tuple[str, ...], bool],
    ] = field(default_factory=dict)
    plain_json_ok: bool = False
    has_validation_error_defs: bool = False


def _copy_clean_schema_root_no_null(
    raw_schema: dict[str, Any],
    start_depth: int,
    strip_top_default_none: bool,
) -> Any:
    if start_depth >= _CLEAN_EMIT_MAX_DEPTH:
        return _CLEAN_EMIT_BAIL
    if not raw_schema:
        return {}
    next_depth = start_depth + 1
    out_dict: dict[str, Any] = {}
    scalars = _EXACT_JSON_SCALARS_NO_NULL
    bail = _CLEAN_EMIT_BAIL
    for k, v in raw_schema.items():
        if type(k) is not str or (k and k[0] == "_" and k.startswith("_sa")):
            return bail
        if strip_top_default_none and k == "default" and v is None:
            continue
        vt = type(v)
        if vt in scalars:
            out_dict[k] = v
        elif vt is float:
            if not math.isfinite(v):
                return bail
            out_dict[k] = v
        else:
            copied = _copy_clean_json_no_null(v, next_depth)
            if copied is bail:
                return bail
            out_dict[k] = copied
    return out_dict


def _clone_clean_field_schema(
    raw_schema: Any,
    cache: _OpenAPIGenerationCache,
    start_depth: int,
    strip_top_default_none: bool,
) -> Any:
    if type(raw_schema) is not dict:
        return _CLEAN_EMIT_BAIL
    schema_cache = cache.field_schema_copy_cache
    cache_key = (id(raw_schema), start_depth, strip_top_default_none)
    cached = schema_cache.get(cache_key)
    if cached is not None and cached[0] is raw_schema:
        _, tier, list_keys, dict_keys, has_default_none = cached
        if tier == 0:
            out = raw_schema.copy()
            if has_default_none:
                del out["default"]
            return out
        if tier == 1:
            out = raw_schema.copy()
            if has_default_none:
                del out["default"]
            for lk in list_keys:
                out[lk] = [
                    elem.copy() if type(elem) is dict else elem
                    for elem in raw_schema[lk]
                ]
            for dk in dict_keys:
                out[dk] = raw_schema[dk].copy()
            return out
        if tier == 2:
            return _copy_clean_schema_root_no_null(
                raw_schema, start_depth, strip_top_default_none
            )
        return _CLEAN_EMIT_BAIL

    if start_depth >= _CLEAN_EMIT_MAX_DEPTH:
        schema_cache[cache_key] = (raw_schema, -1, (), (), False)
        return _CLEAN_EMIT_BAIL
    scalars = _EXACT_JSON_SCALARS_NO_NULL
    bail = _CLEAN_EMIT_BAIL
    list_key_buf: list[str] = []
    dict_key_buf: list[str] = []
    has_default_none = False
    is_deep = False
    for k, v in raw_schema.items():
        if type(k) is not str or (k and k[0] == "_" and k.startswith("_sa")):
            schema_cache[cache_key] = (raw_schema, -1, (), (), False)
            return bail
        if strip_top_default_none and k == "default" and v is None:
            has_default_none = True
            continue
        vt = type(v)
        if vt in scalars:
            continue
        if vt is float:
            if not math.isfinite(v):
                schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                return bail
            continue
        if vt is list:
            if start_depth + 1 >= _CLEAN_EMIT_MAX_DEPTH:
                schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                return bail
            elem_flat = True
            for elem in v:
                et = type(elem)
                if et in scalars:
                    continue
                if et is float:
                    if not math.isfinite(elem):
                        schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                        return bail
                    continue
                if et is dict and start_depth + 2 < _CLEAN_EMIT_MAX_DEPTH:
                    for ek, ev in elem.items():
                        if type(ek) is not str or (
                            ek and ek[0] == "_" and ek.startswith("_sa")
                        ):
                            schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                            return bail
                        evt = type(ev)
                        if evt in scalars:
                            continue
                        if evt is float:
                            if not math.isfinite(ev):
                                schema_cache[cache_key] = (
                                    raw_schema,
                                    -1,
                                    (),
                                    (),
                                    False,
                                )
                                return bail
                            continue
                        elem_flat = False
                        break
                    if not elem_flat:
                        break
                    continue
                elem_flat = False
                break
            if elem_flat:
                list_key_buf.append(k)
            else:
                is_deep = True
                break
            continue
        if vt is dict:
            if start_depth + 1 >= _CLEAN_EMIT_MAX_DEPTH:
                schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                return bail
            sub_flat = True
            for sk, sv in v.items():
                if type(sk) is not str or (
                    sk and sk[0] == "_" and sk.startswith("_sa")
                ):
                    schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                    return bail
                svt = type(sv)
                if svt in scalars:
                    continue
                if svt is float:
                    if not math.isfinite(sv):
                        schema_cache[cache_key] = (raw_schema, -1, (), (), False)
                        return bail
                    continue
                sub_flat = False
                break
            if sub_flat:
                dict_key_buf.append(k)
            else:
                is_deep = True
                break
            continue
        schema_cache[cache_key] = (raw_schema, -1, (), (), False)
        return bail

    if is_deep:
        deep_copied = _copy_clean_schema_root_no_null(
            raw_schema, start_depth, strip_top_default_none
        )
        if deep_copied is bail:
            schema_cache[cache_key] = (raw_schema, -1, (), (), False)
            return bail
        schema_cache[cache_key] = (raw_schema, 2, (), (), has_default_none)
        return deep_copied
    if not list_key_buf and not dict_key_buf:
        schema_cache[cache_key] = (raw_schema, 0, (), (), has_default_none)
        out = raw_schema.copy()
        if has_default_none:
            del out["default"]
        return out
    lk_tuple = tuple(list_key_buf)
    dk_tuple = tuple(dict_key_buf)
    schema_cache[cache_key] = (raw_schema, 1, lk_tuple, dk_tuple, has_default_none)
    out = raw_schema.copy()
    if has_default_none:
        del out["default"]
    for lk in lk_tuple:
        out[lk] = [
            elem.copy() if type(elem) is dict else elem for elem in raw_schema[lk]
        ]
    for dk in dk_tuple:
        out[dk] = raw_schema[dk].copy()
    return out


def _get_param_model_and_flat_fields(
    parent: ModelField,
    _cache: _OpenAPIGenerationCache | None = None,
) -> tuple[type[BaseModel] | None, tuple[ModelField, ...]]:
    parent_id = 0
    if _cache is not None:
        parent_id = id(parent)
        cached = _cache.param_models.get(parent_id)
        if cached is not None and cached[0] is parent:
            return cached[1], cached[2]
        if (
            _get_param_model is _DEFAULT_GET_PARAM_MODEL
            and get_cached_model_fields is _DEFAULT_GET_CACHED_MODEL_FIELDS
        ):
            field_info = parent.field_info
            ann: Any = field_info.annotation
            ann_type = type(ann)
            is_scalar_non_model = (
                ann_type is type and ann in _SCALAR_NON_MODEL_TYPES
            ) or ann is Any
            if not is_scalar_non_model and ann_type is types.UnionType:
                is_scalar_non_model = True
                for arg in ann.__args__:
                    if type(arg) is not type or arg not in _SCALAR_UNION_ARG_TYPES:
                        is_scalar_non_model = False
                        break
            if is_scalar_non_model:
                flat_fields: tuple[ModelField, ...] = (parent,)
                _cache.param_models[parent_id] = (parent, None, flat_fields)
                return None, flat_fields
            is_qhc = isinstance(field_info, _QHC_PARAM_TYPES)
            ann_key = (id(ann), is_qhc)
            if _cache.non_model_annotations.get(ann_key) is ann:
                flat_fields = (parent,)
                _cache.param_models[parent_id] = (parent, None, flat_fields)
                return None, flat_fields
            model = _get_param_model(parent)
            if model is not None:
                flat_fields = tuple(get_cached_model_fields(model))
            else:
                flat_fields = (parent,)
                if not field_info.metadata or not _is_json_field(parent):
                    _cache.non_model_annotations[ann_key] = ann
            _cache.param_models[parent_id] = (parent, model, flat_fields)
            return model, flat_fields
    model = _get_param_model(parent)
    if model is not None:
        flat_fields = tuple(get_cached_model_fields(model))
    else:
        flat_fields = (parent,)
    if _cache is not None:
        _cache.param_models[parent_id] = (parent, model, flat_fields)
    return model, flat_fields


def _get_default_response_status_code(
    response_class: type[Response],
    _cache: _OpenAPIGenerationCache | None = None,
) -> str:
    class_id = 0
    if _cache is not None:
        class_id = id(response_class)
        cached = _cache.response_status_codes.get(class_id)
        if cached is not None and cached[0] is response_class:
            return cached[1]
    status_code = "200"
    # It would probably make more sense for all response classes to have an
    # explicit default status_code, and to extract it from them, instead of
    # doing this inspection tricks, that would probably be in the future
    # TODO: probably make status_code a default class attribute for all
    # responses in Starlette
    response_signature = inspect.signature(response_class.__init__)
    status_code_param = response_signature.parameters.get("status_code")
    if status_code_param is not None:
        if isinstance(status_code_param.default, int):
            status_code = str(status_code_param.default)
    if _cache is not None:
        _cache.response_status_codes[class_id] = (
            response_class,
            status_code,
        )
    return status_code


def _copy_additional_response(
    additional_response: dict[str, Any],
) -> dict[str, Any]:
    if type(additional_response) is dict:
        shallow_copy: dict[str, Any] = {}
        can_deep_fast = (
            _DEFAULT_COPY_DEEPCOPY is not None
            and copy.deepcopy is _DEFAULT_COPY_DEEPCOPY
        )
        copy_budget: list[int] | None = None
        bail = _CLEAN_EMIT_BAIL
        for k, v in additional_response.items():
            if type(k) is not str:
                break
            if k == "model":
                continue
            if type(v) in _SHALLOW_IMMUTABLE_TYPES:
                shallow_copy[k] = v
            elif can_deep_fast:
                if copy_budget is None:
                    copy_budget = [_COPY_ALLOW_NULL_MAX_CONTAINERS]
                copied_v = _try_copy_plain_json_allow_null(v, 1, copy_budget)
                if copied_v is bail:
                    break
                shallow_copy[k] = copied_v
            else:
                break
        else:
            return shallow_copy
    process_response = copy.deepcopy(additional_response)
    process_response.pop("model", None)
    return process_response


def _get_first_param_alias(
    field: ModelField, *, convert_underscores: bool = False
) -> tuple[str, str]:
    """Return the primary (validation alias, request key) pair for OpenAPI."""
    field_info = field.field_info
    validation_alias = field_info.validation_alias
    if validation_alias is None:
        config = field.config
        if (
            config
            and config.get("validate_by_alias") is False
            and not isinstance(field_info, Path)
        ):
            name = field.name
            return name, name.replace("_", "-") if convert_underscores else name
        if type(field) is ModelField:
            a = field_info.alias
            alias = a if a is not None else field.name
        else:
            alias = get_validation_alias(field)
        if convert_underscores and alias == field.name:
            return alias, alias.replace("_", "-")
        return alias, alias
    if isinstance(field_info, Path) or isinstance(validation_alias, AliasPath):
        alias = get_validation_alias(field)
        if convert_underscores and alias == field.name:
            return alias, alias.replace("_", "-")
        return alias, alias
    if isinstance(validation_alias, AliasChoices):
        choices = validation_alias.choices
        if any(isinstance(choice, AliasPath) for choice in choices):
            alias = get_validation_alias(field)
            if convert_underscores and alias == field.name:
                return alias, alias.replace("_", "-")
            return alias, alias
        config = field.config
        if config and config.get("validate_by_alias") is False:
            name = field.name
            return name, name.replace("_", "-") if convert_underscores else name
        if (
            not choices
            and config
            and config.get("validate_by_name", config.get("populate_by_name", False))
        ):
            name = field.name
            return name, name.replace("_", "-") if convert_underscores else name
        first_choice_raw: Any = choices[0]
        first_choice: str = first_choice_raw
        return first_choice, first_choice
    config = field.config
    if config and config.get("validate_by_alias") is False:
        name = field.name
        return name, name.replace("_", "-") if convert_underscores else name
    alias = get_validation_alias(field)
    if convert_underscores and alias == field.name:
        return alias, alias.replace("_", "-")
    return alias, alias


_DEFAULT_GET_FIRST_PARAM_ALIAS = _get_first_param_alias


def _get_openapi_dependency_data(
    dependant: Dependant,
    _cache: _OpenAPIGenerationCache | None = None,
) -> _OpenAPIDependencyData:
    use_fast_dep_cache = (
        _cache is not None
        and _get_cache_key is _DEFAULT_GET_CACHE_KEY
        and _is_security_scheme is _DEFAULT_IS_SECURITY_SCHEME
        and _get_oauth_scopes is _DEFAULT_GET_OAUTH_SCOPES
        and _get_computed_scope is _DEFAULT_GET_COMPUTED_SCOPE
        and _uses_scopes is _DEFAULT_USES_SCOPES
        and _dep_models._is_security_scheme is _DEFAULT_IS_SECURITY_SCHEME
        and _dep_models._get_oauth_scopes is _DEFAULT_GET_OAUTH_SCOPES
        and _dep_models._get_computed_scope is _DEFAULT_GET_COMPUTED_SCOPE
        and _dep_models._uses_scopes is _DEFAULT_USES_SCOPES
    )
    if use_fast_dep_cache and not dependant.dependencies:
        return _OpenAPIDependencyData(
            path_params=list(dependant.path_params),
            query_params=list(dependant.query_params),
            header_params=list(dependant.header_params),
            cookie_params=list(dependant.cookie_params),
        )
    dependency_data = _OpenAPIDependencyData()
    visited_hashable: set[DependencyCacheKey] = set()
    visited_unhashable: list[DependencyCacheKey] = []
    uses_scopes_cache: _UsesScopesCache = (
        _cache.uses_scopes_cache if _cache is not None and use_fast_dep_cache else {}
    )
    computed_scopes_cache = (
        _cache.computed_scopes if _cache is not None and use_fast_dep_cache else None
    )
    is_sec_cache = (
        _cache.is_security_call if _cache is not None and use_fast_dep_cache else None
    )
    dependants: list[tuple[Dependant, list[str], bool]] = [(dependant, [], True)]
    while dependants:
        current_dependant, parent_oauth_scopes, is_root = dependants.pop()
        if (
            use_fast_dep_cache
            and computed_scopes_cache is not None
            and is_sec_cache is not None
        ):
            dep_call = current_dependant.call
            call_id = id(dep_call)
            if current_dependant.own_oauth_scopes:
                dep_scopes = _get_oauth_scopes(dependant=current_dependant)
            elif current_dependant.parent_oauth_scopes:
                dep_scopes = current_dependant.parent_oauth_scopes
            else:
                dep_scopes = []
            if is_root and not dep_scopes:
                is_sec = False
            else:
                cached_sec = is_sec_cache.get(call_id)
                if cached_sec is not None and cached_sec[0] is dep_call:
                    is_sec = cached_sec[1]
                else:
                    is_sec = _is_security_scheme(dependant=current_dependant)
                    is_sec_cache[call_id] = (dep_call, is_sec)
            comp_scope: str
            if current_dependant.scope:
                comp_scope = current_dependant.scope
            else:
                cached_cs = computed_scopes_cache.get(call_id)
                if cached_cs is not None and cached_cs[0] is dep_call:
                    comp_scope = cached_cs[1]
                else:
                    comp_scope = _get_computed_scope(dependant=current_dependant) or ""
                    computed_scopes_cache[call_id] = (dep_call, comp_scope)
            if dep_scopes:
                if (
                    is_sec
                    or current_dependant.own_oauth_scopes
                    or current_dependant.security_scopes_param_name is not None
                ):
                    dep_uses_scopes = True
                elif not current_dependant.dependencies:
                    dep_uses_scopes = False
                else:
                    dep_uses_scopes = _uses_scopes(
                        dependant=current_dependant, cache=uses_scopes_cache
                    )
                if dep_uses_scopes:
                    scopes_for_cache: tuple[str, ...] = (
                        (dep_scopes[0],)
                        if len(dep_scopes) == 1
                        else tuple(sorted(set(dep_scopes)))
                    )
                else:
                    scopes_for_cache = ()
            else:
                scopes_for_cache = ()
            cache_key: DependencyCacheKey = (dep_call, scopes_for_cache, comp_scope)
        else:
            cache_key = _get_cache_key(
                dependant=current_dependant,
                uses_scopes_cache=uses_scopes_cache,
            )
            dep_scopes = _get_oauth_scopes(dependant=current_dependant)
            is_sec = (
                False if is_root else _is_security_scheme(dependant=current_dependant)
            )
        try:
            if cache_key in visited_hashable:
                continue
            visited_hashable.add(cache_key)
        except TypeError:
            if cache_key in visited_unhashable:
                continue
            visited_unhashable.append(cache_key)
        if current_dependant.path_params:
            dependency_data.path_params.extend(current_dependant.path_params)
        if current_dependant.query_params:
            dependency_data.query_params.extend(current_dependant.query_params)
        if current_dependant.header_params:
            dependency_data.header_params.extend(current_dependant.header_params)
        if current_dependant.cookie_params:
            dependency_data.cookie_params.extend(current_dependant.cookie_params)
        sub_deps = current_dependant.dependencies
        record_sec = not is_root and is_sec
        if sub_deps or record_sec:
            if dep_scopes and not (
                (len(dep_scopes) == 1 and dep_scopes[0] in parent_oauth_scopes)
                or dep_scopes == parent_oauth_scopes
            ):
                oauth_scopes = parent_oauth_scopes.copy()
                for scope in dep_scopes:
                    if scope not in oauth_scopes:
                        oauth_scopes.append(scope)
            else:
                oauth_scopes = parent_oauth_scopes
            if record_sec:
                dependency_data.security_dependencies.append(
                    (current_dependant, oauth_scopes.copy())
                )
            if sub_deps:
                if len(sub_deps) == 1:
                    dependants.append((sub_deps[0], oauth_scopes, False))
                else:
                    for sub_dependant in reversed(sub_deps):
                        dependants.append((sub_dependant, oauth_scopes, False))
    return dependency_data


_DEFAULT_GET_OPENAPI_DEPENDENCY_DATA = _get_openapi_dependency_data


def _get_openapi_security_definitions(
    security_dependencies: list[tuple[Dependant, list[str]]],
    *,
    _cache: _OpenAPIGenerationCache | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    security_definitions = {}
    # Use a dict to merge scopes for same security scheme
    operation_security_dict: dict[str, list[str]] = {}
    for security_dependency, oauth_scopes in security_dependencies:
        security_scheme = _get_security_scheme(dependant=security_dependency)
        model = security_scheme.model
        if _cache is not None:
            model_id = id(model)
            cached = _cache.security_definitions.get(model_id)
            if cached is not None and cached[0] is model:
                security_definition = cached[1]
            else:
                security_definition = jsonable_encoder(
                    model,
                    by_alias=True,
                    exclude_none=True,
                )
                if _cache.plain_json_ok and not _is_plain_json_value(
                    security_definition
                ):
                    _cache.plain_json_ok = False
                _cache.security_definitions[model_id] = (model, security_definition)
        else:
            security_definition = jsonable_encoder(
                model,
                by_alias=True,
                exclude_none=True,
            )
        security_name = security_scheme.scheme_name
        if _cache is not None and _cache.plain_json_ok:
            if (
                type(security_name) is not str
                or security_name.startswith("_sa")
                or any(type(scope) is not str for scope in oauth_scopes)
            ):
                _cache.plain_json_ok = False
        security_definitions[security_name] = security_definition
        # Merge scopes for the same security scheme
        if security_name not in operation_security_dict:
            operation_security_dict[security_name] = []
        for scope in oauth_scopes:
            if scope not in operation_security_dict[security_name]:
                operation_security_dict[security_name].append(scope)
    operation_security = [
        {name: scopes} for name, scopes in operation_security_dict.items()
    ]
    return security_definitions, operation_security


def _get_openapi_operation_parameters(
    *,
    dependency_data: _OpenAPIDependencyData,
    model_name_map: ModelNameMap,
    field_mapping: dict[
        tuple[ModelField, Literal["validation", "serialization"]], dict[str, Any]
    ],
    separate_input_output_schemas: bool = True,
    _cache: _OpenAPIGenerationCache | None = None,
    _strip_param_default_none: bool = False,
    _own_path_format: str | None = None,
) -> list[dict[str, Any]]:
    parameters = []
    parameter_groups = (
        (_PARAM_IN_PATH, dependency_data.path_params),
        (_PARAM_IN_QUERY, dependency_data.query_params),
        (_PARAM_IN_HEADER, dependency_data.header_params),
        (_PARAM_IN_COOKIE, dependency_data.cookie_params),
    )
    param_models_cache = _cache.param_models if _cache is not None else None
    title_cache = _cache.title_cache if _cache is not None else None
    use_fast_alias = _get_first_param_alias is _DEFAULT_GET_FIRST_PARAM_ALIAS
    use_fast_schema = (
        get_schema_from_model_field is _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
        and separate_input_output_schemas
    )
    use_fast_param_model = (
        _get_param_model is _DEFAULT_GET_PARAM_MODEL
        and get_cached_model_fields is _DEFAULT_GET_CACHED_MODEL_FIELDS
    )
    scalar_non_model_types = _SCALAR_NON_MODEL_TYPES
    scalar_union_arg_types = _SCALAR_UNION_ARG_TYPES
    union_type_cls = types.UnionType
    exact_param_types = _EXACT_PARAM_TYPES
    header_type = params.Header
    for param_in, param_group in parameter_groups:
        if not param_group:
            continue
        is_header = param_in is _PARAM_IN_HEADER
        for parent in param_group:
            parent_field_info: Any = parent.field_info
            parent_fi_type = type(parent_field_info)
            if parent_fi_type in exact_param_types:
                if not parent_field_info.include_in_schema:
                    continue
            elif not getattr(parent_field_info, "include_in_schema", True):
                continue
            parent_ann: Any = parent_field_info.annotation
            parent_ann_type = type(parent_ann)
            if use_fast_param_model and (
                (parent_ann_type is type and parent_ann in scalar_non_model_types)
                or parent_ann is Any
                or (
                    parent_ann_type is union_type_cls
                    and len(parent_ann.__args__) == 2
                    and type(parent_ann.__args__[0]) is type
                    and type(parent_ann.__args__[1]) is type
                    and parent_ann.__args__[0] in scalar_union_arg_types
                    and parent_ann.__args__[1] in scalar_union_arg_types
                )
            ):
                model: type[BaseModel] | None = None
                flat_fields: tuple[ModelField, ...] = (parent,)
            elif param_models_cache is not None:
                cached_pm = param_models_cache.get(id(parent))
                if cached_pm is not None and cached_pm[0] is parent:
                    model, flat_fields = cached_pm[1], cached_pm[2]
                else:
                    model, flat_fields = _get_param_model_and_flat_fields(
                        parent, _cache=_cache
                    )
            else:
                model, flat_fields = _get_param_model_and_flat_fields(
                    parent, _cache=_cache
                )
            optional_model = (
                model is not None
                and parent_field_info.annotation is not model
                and not parent_field_info.is_required()
            )
            if is_header:
                if parent_fi_type is header_type:
                    parent_convert_underscores = parent_field_info.convert_underscores
                else:
                    parent_convert_underscores = getattr(
                        parent_field_info, "convert_underscores", True
                    )
            else:
                parent_convert_underscores = False
            for param in flat_fields:
                field_info: Any = param.field_info
                fi_type = type(field_info)
                is_exact_param = fi_type in exact_param_types
                if is_header:
                    if fi_type is header_type:
                        convert_underscores = field_info.convert_underscores
                    else:
                        convert_underscores = getattr(
                            field_info,
                            "convert_underscores",
                            parent_convert_underscores,
                        )
                else:
                    convert_underscores = False
                if (
                    use_fast_alias
                    and field_info.validation_alias is None
                    and not param.config
                    and type(param) is ModelField
                ):
                    a = field_info.alias
                    alias = a if a is not None else param.name
                    name = (
                        alias.replace("_", "-")
                        if (convert_underscores and alias == param.name)
                        else alias
                    )
                else:
                    alias, name = _get_first_param_alias(
                        param, convert_underscores=convert_underscores
                    )
                if use_fast_schema:
                    raw_param_schema = field_mapping[(param, param.mode)]
                    param_default_stripped = False
                    if _own_path_format is not None and _cache is not None:
                        cloned_ps = _clone_clean_field_schema(
                            raw_param_schema, _cache, 4, _strip_param_default_none
                        )
                        if cloned_ps is _CLEAN_EMIT_BAIL:
                            param_schema = raw_param_schema.copy()
                            _cache.dirty_path_formats.add(_own_path_format)
                        else:
                            param_schema = cloned_ps
                            param_default_stripped = _strip_param_default_none
                    else:
                        param_schema = raw_param_schema.copy()
                    if "$ref" not in param_schema:
                        fi_title = field_info.title
                        if fi_title:
                            param_schema["title"] = fi_title
                            if _cache is not None and type(fi_title) is not str:
                                if _cache.plain_json_ok:
                                    _cache.plain_json_ok = False
                                if _own_path_format is not None:
                                    _cache.dirty_path_formats.add(_own_path_format)
                        elif title_cache is not None and type(alias) is str:
                            cached_title = title_cache.get(alias)
                            if cached_title is None:
                                cached_title = alias.title().replace("_", " ")
                                title_cache[alias] = cached_title
                            param_schema["title"] = cached_title
                        else:
                            param_schema["title"] = alias.title().replace("_", " ")
                            if (
                                _cache is not None
                                and type(param_schema["title"]) is not str
                            ):
                                if _cache.plain_json_ok:
                                    _cache.plain_json_ok = False
                                if _own_path_format is not None:
                                    _cache.dirty_path_formats.add(_own_path_format)
                else:
                    param_default_stripped = False
                    if _own_path_format is not None and _cache is not None:
                        _cache.dirty_path_formats.add(_own_path_format)
                    param_schema = get_schema_from_model_field(
                        field=param,
                        model_name_map=model_name_map,
                        field_mapping=field_mapping,
                        separate_input_output_schemas=separate_input_output_schemas,
                        field_alias=alias,
                    )
                    if (
                        _cache is not None
                        and _cache.plain_json_ok
                        and "title" in param_schema
                        and type(param_schema["title"]) is not str
                    ):
                        _cache.plain_json_ok = False
                if (
                    _strip_param_default_none
                    and not param_default_stripped
                    and "default" in param_schema
                    and param_schema["default"] is None
                ):
                    del param_schema["default"]
                if is_exact_param:
                    exact_fi = field_info
                    required = (
                        exact_fi.default is Undefined
                        and exact_fi.default_factory is None
                        and not optional_model
                    )
                    parameter: dict[str, Any] = {
                        "name": name,
                        "in": param_in,
                        "required": required,
                        "schema": param_schema,
                    }
                    if exact_fi.description:
                        parameter["description"] = exact_fi.description
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and type(exact_fi.description) is not str
                        ):
                            _cache.plain_json_ok = False
                    if exact_fi.openapi_examples:
                        enc_examples = jsonable_encoder(exact_fi.openapi_examples)
                        parameter["examples"] = enc_examples
                        if _own_path_format is not None and _cache is not None:
                            _cache.dirty_path_formats.add(_own_path_format)
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and not _is_plain_json_value(enc_examples)
                        ):
                            _cache.plain_json_ok = False
                    elif exact_fi.example is not _Unset:
                        enc_example = jsonable_encoder(exact_fi.example)
                        parameter["example"] = enc_example
                        if _own_path_format is not None and _cache is not None:
                            _cache.dirty_path_formats.add(_own_path_format)
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and not _is_plain_json_value(enc_example)
                        ):
                            _cache.plain_json_ok = False
                    if exact_fi.deprecated:
                        parameter["deprecated"] = True
                else:
                    non_exact_req = field_info.is_required() and not optional_model
                    if (
                        _own_path_format is not None
                        and _cache is not None
                        and type(non_exact_req) is not bool
                    ):
                        _cache.dirty_path_formats.add(_own_path_format)
                    parameter = {
                        "name": name,
                        "in": param_in,
                        "required": non_exact_req,
                        "schema": param_schema,
                    }
                    if field_info.description:
                        parameter["description"] = field_info.description
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and type(field_info.description) is not str
                        ):
                            _cache.plain_json_ok = False
                    openapi_examples = getattr(field_info, "openapi_examples", None)
                    if openapi_examples:
                        enc_examples = jsonable_encoder(openapi_examples)
                        parameter["examples"] = enc_examples
                        if _own_path_format is not None and _cache is not None:
                            _cache.dirty_path_formats.add(_own_path_format)
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and not _is_plain_json_value(enc_examples)
                        ):
                            _cache.plain_json_ok = False
                    else:
                        example = getattr(field_info, "example", _Unset)
                        if example is not _Unset:
                            enc_example = jsonable_encoder(example)
                            parameter["example"] = enc_example
                            if _own_path_format is not None and _cache is not None:
                                _cache.dirty_path_formats.add(_own_path_format)
                            if (
                                _cache is not None
                                and _cache.plain_json_ok
                                and not _is_plain_json_value(enc_example)
                            ):
                                _cache.plain_json_ok = False
                    if getattr(field_info, "deprecated", None):
                        parameter["deprecated"] = True
                if (
                    _cache is not None
                    and _cache.plain_json_ok
                    and type(name) is not str
                ):
                    _cache.plain_json_ok = False
                parameters.append(parameter)
    return parameters


def get_openapi_operation_request_body(
    *,
    body_field: ModelField | None,
    model_name_map: ModelNameMap,
    field_mapping: dict[
        tuple[ModelField, Literal["validation", "serialization"]], dict[str, Any]
    ],
    separate_input_output_schemas: bool = True,
) -> dict[str, Any] | None:
    if not body_field:
        return None
    assert isinstance(body_field, ModelField)
    body_schema = get_schema_from_model_field(
        field=body_field,
        model_name_map=model_name_map,
        field_mapping=field_mapping,
        separate_input_output_schemas=separate_input_output_schemas,
    )
    field_info: Any = body_field.field_info
    request_media_type = field_info.media_type
    required = body_field.field_info.is_required()
    request_body_oai: dict[str, Any] = {}
    if required:
        request_body_oai["required"] = required
    request_media_content: dict[str, Any] = {"schema": body_schema}
    if field_info.openapi_examples:
        request_media_content["examples"] = jsonable_encoder(
            field_info.openapi_examples
        )
    elif field_info.example is not _Unset:
        request_media_content["example"] = jsonable_encoder(field_info.example)
    request_body_oai["content"] = {request_media_type: request_media_content}
    return request_body_oai


def generate_operation_id(
    *, route: routing._APIRouteLike, method: str
) -> str:  # pragma: nocover
    warnings.warn(
        message="fastapi.openapi.utils.generate_operation_id() was deprecated, "
        "it is not used internally, and will be removed soon",
        category=FastAPIDeprecationWarning,
        stacklevel=2,
    )
    if route.operation_id:
        return route.operation_id
    path: str = route.path_format
    return generate_operation_id_for_path(name=route.name, path=path, method=method)


def generate_operation_summary(*, route: routing._APIRouteLike, method: str) -> str:
    if route.summary:
        return route.summary
    return route.name.replace("_", " ").title()


def get_openapi_operation_metadata(
    *, route: routing._APIRouteLike, method: str, operation_ids: set[str]
) -> dict[str, Any]:
    operation: dict[str, Any] = {}
    if route.tags:
        operation["tags"] = route.tags
    operation["summary"] = generate_operation_summary(route=route, method=method)
    if route.description:
        operation["description"] = route.description
    operation_id = route.operation_id or route.unique_id
    if operation_id in operation_ids:
        endpoint_name = getattr(route.endpoint, "__name__", "<unnamed_endpoint>")
        message = f"Duplicate Operation ID {operation_id} for function {endpoint_name}"
        file_name = getattr(route.endpoint, "__globals__", {}).get("__file__")
        if file_name:
            message += f" at {file_name}"
        warnings.warn(message, stacklevel=1)
    operation_ids.add(operation_id)
    operation["operationId"] = operation_id
    if route.deprecated:
        operation["deprecated"] = route.deprecated
    return operation


_DEFAULT_GET_OPENAPI_OPERATION_REQUEST_BODY: Any = get_openapi_operation_request_body
_DEFAULT_GENERATE_OPERATION_SUMMARY: Any = generate_operation_summary
_DEFAULT_GET_OPENAPI_OPERATION_METADATA: Any = get_openapi_operation_metadata
_DEFAULT_GET_OPENAPI_SECURITY_DEFINITIONS: Any = _get_openapi_security_definitions


def _get_openapi_path(
    *,
    route: routing._APIRouteLike,
    operation_ids: set[str],
    model_name_map: ModelNameMap,
    field_mapping: dict[
        tuple[ModelField, Literal["validation", "serialization"]], dict[str, Any]
    ],
    separate_input_output_schemas: bool = True,
    _cache: _OpenAPIGenerationCache | None = None,
    _strip_param_default_none: bool = False,
    _own_for_clean_emit: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    path = {}
    security_schemes: dict[str, Any] = {}
    definitions: dict[str, Any] = {}
    assert route.methods is not None, "Methods must be a list"
    if isinstance(route.response_class, DefaultPlaceholder):
        current_response_class: type[Response] = route.response_class.value
    else:
        current_response_class = route.response_class
    assert current_response_class, "A response class is needed to generate OpenAPI"
    route_response_media_type: str | None = current_response_class.media_type
    if route.include_in_schema:
        dep = route.dependant
        has_flat_params: bool | None = None
        if _cache is not None:
            dep_id = id(dep)
            cached_dep = _cache.dependency_data.get(dep_id)
            if cached_dep is not None and cached_dep[0] is dep:
                _, dependency_data, has_flat_params = cached_dep
            else:
                dependency_data = (
                    _get_openapi_dependency_data(dep, _cache=_cache)
                    if _get_openapi_dependency_data
                    is _DEFAULT_GET_OPENAPI_DEPENDENCY_DATA
                    else _get_openapi_dependency_data(dep)
                )
                has_flat_params = any(
                    _get_param_model_and_flat_fields(parent, _cache=_cache)[1]
                    for group in (
                        dependency_data.path_params,
                        dependency_data.query_params,
                        dependency_data.header_params,
                        dependency_data.cookie_params,
                    )
                    for parent in group
                )
                _cache.dependency_data[dep_id] = (
                    dep,
                    dependency_data,
                    has_flat_params,
                )
        else:
            dependency_data = _get_openapi_dependency_data(dep)
        if route.status_code is not None:
            default_status_code = str(route.status_code)
        else:
            default_status_code = _get_default_response_status_code(
                current_response_class, _cache=_cache
            )
        is_json_response_class = current_response_class is JSONResponse or (
            lenient_issubclass(current_response_class, JSONResponse)
        )
        use_fast_meta = (
            get_openapi_operation_metadata is _DEFAULT_GET_OPENAPI_OPERATION_METADATA
            and generate_operation_summary is _DEFAULT_GENERATE_OPERATION_SUMMARY
        )
        use_fast_schema = (
            get_schema_from_model_field is _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
            and separate_input_output_schemas
        )
        title_cache = _cache.title_cache if _cache is not None else None
        default_body_allowed_fn = (
            is_body_allowed_for_status_code is _DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE
        )
        body_allowed = (
            (
                True
                if route.status_code is None
                else is_body_allowed_for_status_code(route.status_code)
            )
            if default_body_allowed_fn and route.methods
            else False
        )
        if _cache is not None and _cache.plain_json_ok and route.methods:
            pf = route.path_format
            if (
                not use_fast_meta
                or get_schema_from_model_field
                is not _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
                or get_openapi_operation_request_body
                is not _DEFAULT_GET_OPENAPI_OPERATION_REQUEST_BODY
                or _get_openapi_security_definitions
                is not _DEFAULT_GET_OPENAPI_SECURITY_DEFINITIONS
                or type(pf) is not str
                or (pf and pf[0] == "_" and pf.startswith("_sa"))
                or (route.summary is not None and type(route.summary) is not str)
                or (
                    route.description is not None and type(route.description) is not str
                )
                or (
                    route.operation_id is not None
                    and type(route.operation_id) is not str
                )
                or (not route.operation_id and type(route.unique_id) is not str)
                or (not route.summary and type(route.name) is not str)
                or (route.deprecated is not None and type(route.deprecated) is not bool)
                or type(route.response_description) is not str
                or type(default_status_code) is not str
                or (
                    route_response_media_type is not None
                    and type(route_response_media_type) is not str
                )
                or (
                    route.tags is not None
                    and not (
                        type(route.tags) is list
                        and all(type(t) is str for t in route.tags)
                    )
                )
            ):
                _cache.plain_json_ok = False
        own_pf: str | None = (
            route.path_format
            if (
                _own_for_clean_emit
                and _cache is not None
                and _cache.plain_json_ok
                and type(route.path_format) is str
            )
            else None
        )
        path_dirty = False
        if own_pf is not None and (not use_fast_meta or not use_fast_schema):
            path_dirty = True
        use_fast_req_body = (
            own_pf is not None
            and use_fast_schema
            and get_openapi_operation_request_body
            is _DEFAULT_GET_OPENAPI_OPERATION_REQUEST_BODY
        )
        for method in route.methods:
            if use_fast_meta:
                operation: dict[str, Any] = {}
                if route.tags:
                    operation["tags"] = (
                        list(route.tags)
                        if (own_pf is not None and type(route.tags) is list)
                        else route.tags
                    )
                operation["summary"] = (
                    route.summary
                    if route.summary
                    else route.name.replace("_", " ").title()
                )
                if route.description:
                    operation["description"] = route.description
                operation_id = route.operation_id or route.unique_id
                if operation_id in operation_ids:
                    endpoint_name = getattr(
                        route.endpoint, "__name__", "<unnamed_endpoint>"
                    )
                    message = (
                        f"Duplicate Operation ID {operation_id} "
                        f"for function {endpoint_name}"
                    )
                    file_name = getattr(route.endpoint, "__globals__", {}).get(
                        "__file__"
                    )
                    if file_name:
                        message += f" at {file_name}"
                    warnings.warn(message, stacklevel=1)
                operation_ids.add(operation_id)
                operation["operationId"] = operation_id
                if route.deprecated:
                    operation["deprecated"] = route.deprecated
            else:
                operation = get_openapi_operation_metadata(
                    route=route, method=method, operation_ids=operation_ids
                )
            if dependency_data.security_dependencies:
                if own_pf is not None:
                    path_dirty = True
                security_definitions, operation_security = (
                    _get_openapi_security_definitions(
                        security_dependencies=dependency_data.security_dependencies,
                        _cache=_cache,
                    )
                )
                if operation_security:
                    operation.setdefault("security", []).extend(operation_security)
                if security_definitions:
                    security_schemes.update(security_definitions)
            if has_flat_params is not False:
                operation_parameters = _get_openapi_operation_parameters(
                    dependency_data=dependency_data,
                    model_name_map=model_name_map,
                    field_mapping=field_mapping,
                    separate_input_output_schemas=separate_input_output_schemas,
                    _cache=_cache,
                    _strip_param_default_none=_strip_param_default_none,
                    _own_path_format=own_pf,
                )
                if operation_parameters:
                    if len(operation_parameters) == 1:
                        operation["parameters"] = operation_parameters
                    else:
                        all_parameters: dict[tuple[str, str], dict[str, Any]] = {}
                        for param in operation_parameters:
                            p_key = (param["in"], param["name"])
                            prev_param = all_parameters.get(p_key)
                            if (
                                prev_param is None
                                or param.get("required")
                                or not prev_param.get("required")
                            ):
                                all_parameters[p_key] = param
                        operation["parameters"] = list(all_parameters.values())
            if method in METHODS_WITH_BODY:
                body_field = route.body_field
                if use_fast_req_body and _cache is not None:
                    if body_field:
                        assert isinstance(body_field, ModelField)
                        bf_fi: Any = body_field.field_info
                        bf_media = bf_fi.media_type
                        if (
                            not bf_fi.openapi_examples
                            and bf_fi.example is _Unset
                            and type(bf_media) is str
                            and not (
                                bf_media
                                and bf_media[0] == "_"
                                and bf_media.startswith("_sa")
                            )
                        ):
                            raw_body_schema = field_mapping[
                                (body_field, body_field.mode)
                            ]
                            cloned_bs = _clone_clean_field_schema(
                                raw_body_schema, _cache, 5, False
                            )
                            if cloned_bs is _CLEAN_EMIT_BAIL:
                                body_schema = raw_body_schema.copy()
                                path_dirty = True
                            else:
                                body_schema = cloned_bs
                            if "$ref" not in body_schema:
                                b_fi_title = bf_fi.title
                                if b_fi_title:
                                    body_schema["title"] = b_fi_title
                                    if type(b_fi_title) is not str:
                                        _cache.plain_json_ok = False
                                        path_dirty = True
                                else:
                                    b_alias = (
                                        (
                                            body_field.validation_alias
                                            or body_field.alias
                                        )
                                        if body_field.mode == "validation"
                                        else (
                                            body_field.serialization_alias
                                            or body_field.alias
                                        )
                                    )
                                    if title_cache is not None and type(b_alias) is str:
                                        cached_b_title = title_cache.get(b_alias)
                                        if cached_b_title is None:
                                            cached_b_title = b_alias.title().replace(
                                                "_", " "
                                            )
                                            title_cache[b_alias] = cached_b_title
                                        body_schema["title"] = cached_b_title
                                    else:
                                        body_schema["title"] = b_alias.title().replace(
                                            "_", " "
                                        )
                                        if type(body_schema["title"]) is not str:
                                            _cache.plain_json_ok = False
                                            path_dirty = True
                            req_flag = bf_fi.is_required()
                            fast_req_body_oai: dict[str, Any] = {}
                            if req_flag:
                                if type(req_flag) is not bool:
                                    path_dirty = True
                                fast_req_body_oai["required"] = req_flag
                            fast_req_body_oai["content"] = {
                                bf_media: {"schema": body_schema}
                            }
                            operation["requestBody"] = fast_req_body_oai
                        else:
                            path_dirty = True
                            request_body_oai = get_openapi_operation_request_body(
                                body_field=body_field,
                                model_name_map=model_name_map,
                                field_mapping=field_mapping,
                                separate_input_output_schemas=separate_input_output_schemas,
                            )
                            if request_body_oai:
                                operation["requestBody"] = request_body_oai
                                if _cache.plain_json_ok and (
                                    type(bf_media) is not str
                                    or (
                                        (
                                            bf_fi.openapi_examples
                                            or bf_fi.example is not _Unset
                                        )
                                        and not _is_plain_json_value(request_body_oai)
                                    )
                                ):
                                    _cache.plain_json_ok = False
                else:
                    request_body_oai = get_openapi_operation_request_body(
                        body_field=body_field,
                        model_name_map=model_name_map,
                        field_mapping=field_mapping,
                        separate_input_output_schemas=separate_input_output_schemas,
                    )
                    if request_body_oai:
                        if own_pf is not None:
                            path_dirty = True
                        operation["requestBody"] = request_body_oai
                        if (
                            _cache is not None
                            and _cache.plain_json_ok
                            and body_field is not None
                        ):
                            bf_fi_else: Any = body_field.field_info
                            if type(bf_fi_else.media_type) is not str or (
                                (
                                    bf_fi_else.openapi_examples
                                    or bf_fi_else.example is not _Unset
                                )
                                and not _is_plain_json_value(request_body_oai)
                            ):
                                _cache.plain_json_ok = False
            if route.callbacks:
                if own_pf is not None:
                    path_dirty = True
                callbacks: dict[str, dict[str, Any]] = {}
                for callback_context in routing.iter_route_contexts(route.callbacks):
                    cb_route = _get_api_route_for_openapi(callback_context)
                    if cb_route is not None:
                        (
                            cb_path,
                            cb_security_schemes,
                            cb_definitions,
                        ) = _get_openapi_path(
                            route=cb_route,
                            operation_ids=operation_ids,
                            model_name_map=model_name_map,
                            field_mapping=field_mapping,
                            separate_input_output_schemas=separate_input_output_schemas,
                            _cache=_cache,
                        )
                        if cb_path:
                            if _cache is not None and _cache.plain_json_ok:
                                if (
                                    type(cb_route.name) is not str
                                    or cb_route.name.startswith("_sa")
                                    or type(cb_route.path) is not str
                                    or cb_route.path.startswith("_sa")
                                ):
                                    _cache.plain_json_ok = False
                            callbacks.setdefault(cb_route.name, {}).setdefault(
                                cb_route.path, {}
                            ).update(cb_path)
                        if cb_security_schemes:
                            security_schemes.update(cb_security_schemes)
                        if cb_definitions:
                            definitions.update(cb_definitions)
                if callbacks:
                    operation["callbacks"] = callbacks
            status_code = default_status_code
            if (
                own_pf is not None
                and status_code
                and status_code[0] == "_"
                and status_code.startswith("_sa")
            ):
                path_dirty = True
            status_response: dict[str, Any] = {
                "description": route.response_description
            }
            operation_responses: dict[str, Any] = {status_code: status_response}
            operation["responses"] = operation_responses
            if (
                body_allowed
                if default_body_allowed_fn
                else is_body_allowed_for_status_code(route.status_code)
            ):
                # Check for JSONL streaming (generator endpoints)
                if route.is_json_stream:
                    if own_pf is not None:
                        path_dirty = True
                    jsonl_content: dict[str, Any] = {}
                    if route.stream_item_field:
                        item_schema = get_schema_from_model_field(
                            field=route.stream_item_field,
                            model_name_map=model_name_map,
                            field_mapping=field_mapping,
                            separate_input_output_schemas=separate_input_output_schemas,
                        )
                        jsonl_content["itemSchema"] = item_schema
                    else:
                        jsonl_content["itemSchema"] = {}
                    status_response["content"] = {"application/jsonl": jsonl_content}
                elif route.is_sse_stream:
                    if own_pf is not None:
                        path_dirty = True
                    sse_content: dict[str, Any] = {}
                    if (
                        _DEFAULT_COPY_DEEPCOPY is not None
                        and copy.deepcopy is _DEFAULT_COPY_DEEPCOPY
                    ):
                        copied_sse = _try_copy_plain_json_allow_null(
                            _SSE_EVENT_SCHEMA, 0
                        )
                        item_schema = (
                            copied_sse
                            if copied_sse is not _CLEAN_EMIT_BAIL
                            else copy.deepcopy(_SSE_EVENT_SCHEMA)
                        )
                    else:
                        item_schema = copy.deepcopy(_SSE_EVENT_SCHEMA)
                    if route.stream_item_field:
                        content_schema = get_schema_from_model_field(
                            field=route.stream_item_field,
                            model_name_map=model_name_map,
                            field_mapping=field_mapping,
                            separate_input_output_schemas=separate_input_output_schemas,
                        )
                        item_schema["required"] = ["data"]
                        item_schema["properties"]["data"] = {
                            "type": "string",
                            "contentMediaType": "application/json",
                            "contentSchema": content_schema,
                        }
                    sse_content["itemSchema"] = item_schema
                    status_response["content"] = {"text/event-stream": sse_content}
                elif route_response_media_type:
                    if (
                        own_pf is not None
                        and route_response_media_type[0] == "_"
                        and route_response_media_type.startswith("_sa")
                    ):
                        path_dirty = True
                    if is_json_response_class:
                        resp_field = route.response_field
                        if resp_field:
                            if use_fast_schema:
                                raw_resp_schema = field_mapping[
                                    (resp_field, resp_field.mode)
                                ]
                                if own_pf is not None and _cache is not None:
                                    cloned_rs = _clone_clean_field_schema(
                                        raw_resp_schema, _cache, 6, False
                                    )
                                    if cloned_rs is _CLEAN_EMIT_BAIL:
                                        response_schema = raw_resp_schema.copy()
                                        path_dirty = True
                                    else:
                                        response_schema = cloned_rs
                                else:
                                    response_schema = raw_resp_schema.copy()
                                if "$ref" not in response_schema:
                                    r_fi_title = resp_field.field_info.title
                                    if r_fi_title:
                                        response_schema["title"] = r_fi_title
                                        if (
                                            _cache is not None
                                            and _cache.plain_json_ok
                                            and type(r_fi_title) is not str
                                        ):
                                            _cache.plain_json_ok = False
                                    else:
                                        r_alias = (
                                            (
                                                resp_field.validation_alias
                                                or resp_field.alias
                                            )
                                            if resp_field.mode == "validation"
                                            else (
                                                resp_field.serialization_alias
                                                or resp_field.alias
                                            )
                                        )
                                        if (
                                            title_cache is not None
                                            and type(r_alias) is str
                                        ):
                                            cached_r_title = title_cache.get(r_alias)
                                            if cached_r_title is None:
                                                cached_r_title = (
                                                    r_alias.title().replace("_", " ")
                                                )
                                                title_cache[r_alias] = cached_r_title
                                            response_schema["title"] = cached_r_title
                                        else:
                                            response_schema["title"] = (
                                                r_alias.title().replace("_", " ")
                                            )
                                            if (
                                                _cache is not None
                                                and _cache.plain_json_ok
                                                and type(response_schema["title"])
                                                is not str
                                            ):
                                                _cache.plain_json_ok = False
                            else:
                                response_schema = get_schema_from_model_field(
                                    field=resp_field,
                                    model_name_map=model_name_map,
                                    field_mapping=field_mapping,
                                    separate_input_output_schemas=separate_input_output_schemas,
                                )
                        else:
                            response_schema = {}
                    else:
                        response_schema = {"type": "string"}
                    status_response["content"] = {
                        route_response_media_type: {"schema": response_schema}
                    }
            if route.responses:
                if own_pf is not None:
                    path_dirty = True
                if _cache is not None and _cache.plain_json_ok:
                    for resp_val in route.responses.values():
                        if type(resp_val) is not dict:
                            _cache.plain_json_ok = False
                            break
                        for rk, rv in resp_val.items():
                            if rk == "model":
                                continue
                            if (
                                type(rk) is not str
                                or rk.startswith("_sa")
                                or not _is_plain_json_value(rv)
                            ):
                                _cache.plain_json_ok = False
                                break
                        if not _cache.plain_json_ok:
                            break
                for (
                    additional_status_code,
                    additional_response,
                ) in route.responses.items():
                    process_response = _copy_additional_response(additional_response)
                    assert isinstance(process_response, dict), (
                        "An additional response must be a dict"
                    )
                    upper_status_code = str(additional_status_code).upper()
                    status_code_key = (
                        "default"
                        if upper_status_code == "DEFAULT"
                        else upper_status_code
                    )
                    field = route.response_fields.get(additional_status_code)
                    status_text: str | None = status_code_ranges.get(
                        upper_status_code
                    ) or http.client.responses.get(
                        additional_status_code
                        if type(additional_status_code) is int
                        else int(additional_status_code)
                    )
                    if (
                        not process_response
                        and status_code_key not in operation_responses
                    ):
                        description = status_text or "Additional Response"
                        if field:
                            additional_field_schema = get_schema_from_model_field(
                                field=field,
                                model_name_map=model_name_map,
                                field_mapping=field_mapping,
                                separate_input_output_schemas=separate_input_output_schemas,
                            )
                            media_type = route_response_media_type or "application/json"
                            operation_responses[status_code_key] = {
                                "content": {
                                    media_type: {"schema": additional_field_schema}
                                },
                                "description": description,
                            }
                        else:
                            operation_responses[status_code_key] = {
                                "description": description
                            }
                        continue
                    openapi_response = operation_responses.setdefault(
                        status_code_key, {}
                    )
                    if field:
                        additional_field_schema = get_schema_from_model_field(
                            field=field,
                            model_name_map=model_name_map,
                            field_mapping=field_mapping,
                            separate_input_output_schemas=separate_input_output_schemas,
                        )
                        media_type = route_response_media_type or "application/json"
                        additional_schema = (
                            process_response.setdefault("content", {})
                            .setdefault(media_type, {})
                            .setdefault("schema", {})
                        )
                        deep_dict_update(additional_schema, additional_field_schema)
                    description = (
                        process_response.get("description")
                        or openapi_response.get("description")
                        or status_text
                        or "Additional Response"
                    )
                    deep_dict_update(openapi_response, process_response)
                    openapi_response["description"] = description
            http422 = "422"
            if (
                http422 not in operation_responses
                and "4XX" not in operation_responses
                and "default" not in operation_responses
            ):
                has_input_params = bool(route.body_field)
                if not has_input_params:
                    if has_flat_params is None:
                        has_flat_params = any(
                            _get_flat_fields_from_params(group)
                            for group in (
                                dependency_data.path_params,
                                dependency_data.query_params,
                                dependency_data.header_params,
                                dependency_data.cookie_params,
                            )
                            if group
                        )
                    has_input_params = has_flat_params
                if has_input_params:
                    operation_responses[http422] = {
                        "description": "Validation Error",
                        "content": {
                            "application/json": {
                                "schema": {"$ref": REF_PREFIX + "HTTPValidationError"}
                            }
                        },
                    }
                    if _cache is not None:
                        if not _cache.has_validation_error_defs:
                            definitions["ValidationError"] = validation_error_definition
                            definitions["HTTPValidationError"] = (
                                validation_error_response_definition
                            )
                            _cache.has_validation_error_defs = True
                    elif "ValidationError" not in definitions:
                        definitions["ValidationError"] = validation_error_definition
                        definitions["HTTPValidationError"] = (
                            validation_error_response_definition
                        )
            if route.openapi_extra:
                if own_pf is not None:
                    path_dirty = True
                if (
                    _cache is not None
                    and _cache.plain_json_ok
                    and not _is_plain_json_value(route.openapi_extra)
                ):
                    _cache.plain_json_ok = False
                deep_dict_update(operation, route.openapi_extra)
            method_lower = (
                _STANDARD_HTTP_METHOD_LOWER.get(method) if type(method) is str else None
            )
            if method_lower is None:
                method_lower = method.lower()
                if _cache is not None and _cache.plain_json_ok:
                    if (
                        type(method) is not str
                        or type(method_lower) is not str
                        or (
                            method_lower
                            and method_lower[0] == "_"
                            and method_lower.startswith("_sa")
                        )
                    ):
                        _cache.plain_json_ok = False
            path[method_lower] = operation
        if path_dirty and own_pf is not None and _cache is not None:
            _cache.dirty_path_formats.add(own_pf)
    return path, security_schemes, definitions


def get_openapi_path(
    *,
    route: routing._APIRouteLike,
    operation_ids: set[str],
    model_name_map: ModelNameMap,
    field_mapping: dict[
        tuple[ModelField, Literal["validation", "serialization"]], dict[str, Any]
    ],
    separate_input_output_schemas: bool = True,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    return _get_openapi_path(
        route=route,
        operation_ids=operation_ids,
        model_name_map=model_name_map,
        field_mapping=field_mapping,
        separate_input_output_schemas=separate_input_output_schemas,
    )


def _get_api_route_for_openapi(
    route_context: routing.RouteContext,
) -> routing._APIRouteLike | None:
    if isinstance(route_context.original_route, routing.APIRoute):
        if type(route_context) is routing.RouteContext:
            eff_any: Any = route_context._effective_route
            eff_route: routing._APIRouteLike = eff_any
            return eff_route
        ctx_any: Any = route_context
        ctx_route: routing._APIRouteLike = ctx_any
        return ctx_route
    return None


def _collect_api_routes_for_openapi(
    routes: Sequence[BaseRoute | routing.RouteContext],
) -> tuple[list[routing._APIRouteLike], bool]:
    out: list[routing._APIRouteLike] = []
    has_extra_or_responses = False
    if routing.iter_route_contexts is not _DEFAULT_ITER_ROUTE_CONTEXTS:
        for rc in routing.iter_route_contexts(routes):
            ar = _get_api_route_for_openapi(rc)
            if ar is not None:
                out.append(ar)
                if ar.openapi_extra or ar.responses or ar.callbacks:
                    has_extra_or_responses = True
        return out, has_extra_or_responses
    api_route_cls = routing.APIRoute
    inc_router_cls = routing._IncludedRouter
    route_ctx_cls = routing.RouteContext
    for route in routes:
        r_type = type(route)
        if r_type is api_route_cls:
            ar_direct: Any = route
            out.append(ar_direct)
            if ar_direct.openapi_extra or ar_direct.responses or ar_direct.callbacks:
                has_extra_or_responses = True
        elif r_type is inc_router_cls:
            inc_direct: Any = route
            for ctx in inc_direct.effective_route_contexts():
                if isinstance(ctx.original_route, api_route_cls):
                    ar_ctx: Any = ctx
                    out.append(ar_ctx)
                    if ar_ctx.openapi_extra or ar_ctx.responses or ar_ctx.callbacks:
                        has_extra_or_responses = True
        elif isinstance(route, route_ctx_cls):
            ar = _get_api_route_for_openapi(route)
            if ar is not None:
                out.append(ar)
                if ar.openapi_extra or ar.responses or ar.callbacks:
                    has_extra_or_responses = True
        elif isinstance(route, inc_router_cls):
            for ctx in route.effective_route_contexts():
                if isinstance(ctx.original_route, api_route_cls):
                    ar_inc_ctx: Any = ctx
                    out.append(ar_inc_ctx)
                    if (
                        ar_inc_ctx.openapi_extra
                        or ar_inc_ctx.responses
                        or ar_inc_ctx.callbacks
                    ):
                        has_extra_or_responses = True
        elif isinstance(route, api_route_cls):
            ar_sub: Any = route
            out.append(ar_sub)
            if ar_sub.openapi_extra or ar_sub.responses or ar_sub.callbacks:
                has_extra_or_responses = True
    return out, has_extra_or_responses


def _get_fields_from_api_routes(
    api_routes: Iterable[routing._APIRouteLike],
    *,
    _cache: _OpenAPIGenerationCache | None = None,
) -> list[ModelField]:
    body_fields_from_routes: list[ModelField] = []
    responses_from_routes: list[ModelField] = []
    request_fields_from_routes: list[ModelField] = []
    callback_flat_models: list[ModelField] = []
    param_models_cache = _cache.param_models if _cache is not None else None
    use_fast_param_model = (
        _cache is not None
        and _get_param_model is _DEFAULT_GET_PARAM_MODEL
        and get_cached_model_fields is _DEFAULT_GET_CACHED_MODEL_FIELDS
    )
    scalar_non_model_types = _SCALAR_NON_MODEL_TYPES
    scalar_union_arg_types = _SCALAR_UNION_ARG_TYPES
    union_type_cls = types.UnionType
    for api_route in api_routes:
        if api_route.include_in_schema:
            if api_route.body_field:
                assert isinstance(api_route.body_field, ModelField), (
                    "A request body must be a Pydantic Field"
                )
                body_fields_from_routes.append(api_route.body_field)
            if api_route.response_field:
                responses_from_routes.append(api_route.response_field)
            if api_route.response_fields:
                responses_from_routes.extend(api_route.response_fields.values())
            if api_route.stream_item_field:
                responses_from_routes.append(api_route.stream_item_field)
            if api_route.callbacks:
                callback_flat_models.extend(
                    _get_fields_from_routes(api_route.callbacks, _cache=_cache)
                )
            if _cache is not None:
                dep = api_route.dependant
                dep_id = id(dep)
                cached_dep = _cache.dependency_data.get(dep_id)
                if cached_dep is not None and cached_dep[0] is dep:
                    dep_data = cached_dep[1]
                else:
                    dep_data = (
                        _get_openapi_dependency_data(dep, _cache=_cache)
                        if _get_openapi_dependency_data
                        is _DEFAULT_GET_OPENAPI_DEPENDENCY_DATA
                        else _get_openapi_dependency_data(dep)
                    )
                before_len = len(request_fields_from_routes)
                for group in (
                    dep_data.path_params,
                    dep_data.query_params,
                    dep_data.header_params,
                    dep_data.cookie_params,
                ):
                    if not group:
                        continue
                    for parent in group:
                        if use_fast_param_model:
                            p_ann: Any = parent.field_info.annotation
                            p_ann_type = type(p_ann)
                            if (
                                (p_ann_type is type and p_ann in scalar_non_model_types)
                                or p_ann is Any
                                or (
                                    p_ann_type is union_type_cls
                                    and len(p_ann.__args__) == 2
                                    and type(p_ann.__args__[0]) is type
                                    and type(p_ann.__args__[1]) is type
                                    and p_ann.__args__[0] in scalar_union_arg_types
                                    and p_ann.__args__[1] in scalar_union_arg_types
                                )
                            ):
                                request_fields_from_routes.append(parent)
                                continue
                        if param_models_cache is not None:
                            cached_pm = param_models_cache.get(id(parent))
                            if cached_pm is not None and cached_pm[0] is parent:
                                request_fields_from_routes.extend(cached_pm[2])
                                continue
                        _, flat_fields = _get_param_model_and_flat_fields(
                            parent, _cache=_cache
                        )
                        request_fields_from_routes.extend(flat_fields)
                if cached_dep is None or cached_dep[0] is not dep:
                    has_flat_params = len(request_fields_from_routes) > before_len
                    _cache.dependency_data[dep_id] = (dep, dep_data, has_flat_params)
            else:
                params = get_flat_params(api_route.dependant)
                request_fields_from_routes.extend(params)

    flat_models = callback_flat_models + list(
        body_fields_from_routes + responses_from_routes + request_fields_from_routes
    )
    return flat_models


def _get_fields_from_route_contexts(
    route_contexts: Iterable[routing.RouteContext],
    *,
    _cache: _OpenAPIGenerationCache | None = None,
) -> list[ModelField]:
    return _get_fields_from_api_routes(
        (
            ar
            for rc in route_contexts
            if (ar := _get_api_route_for_openapi(rc)) is not None
        ),
        _cache=_cache,
    )


def _get_fields_from_routes(
    routes: Sequence[BaseRoute | routing.RouteContext],
    *,
    _cache: _OpenAPIGenerationCache | None = None,
) -> list[ModelField]:
    return _get_fields_from_route_contexts(
        routing.iter_route_contexts(routes), _cache=_cache
    )


def get_fields_from_routes(
    routes: Sequence[BaseRoute | routing.RouteContext],
) -> list[ModelField]:
    return _get_fields_from_routes(routes)


def get_openapi(
    *,
    title: str,
    version: str,
    openapi_version: str = "3.1.0",
    summary: str | None = None,
    description: str | None = None,
    routes: Sequence[BaseRoute | routing.RouteContext],
    webhooks: Sequence[BaseRoute | routing.RouteContext] | None = None,
    tags: list[dict[str, Any]] | None = None,
    servers: list[dict[str, str | Any]] | None = None,
    terms_of_service: str | None = None,
    contact: dict[str, str | Any] | None = None,
    license_info: dict[str, str | Any] | None = None,
    separate_input_output_schemas: bool = True,
    external_docs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    info: dict[str, Any] = {"title": title, "version": version}
    if summary:
        info["summary"] = summary
    if description:
        info["description"] = description
    if terms_of_service:
        info["termsOfService"] = terms_of_service
    if contact:
        info["contact"] = contact
    if license_info:
        info["license"] = license_info
    output: dict[str, Any] = {"openapi": openapi_version, "info": info}
    if servers:
        output["servers"] = servers
    components: dict[str, dict[str, Any]] = {}
    paths: dict[str, dict[str, Any]] = {}
    webhook_paths: dict[str, dict[str, Any]] = {}
    operation_ids: set[str] = set()
    cache = _OpenAPIGenerationCache()
    api_routes, routes_has_extra_or_resp = _collect_api_routes_for_openapi(routes)
    if webhooks:
        webhook_routes, wh_has_extra_or_resp = _collect_api_routes_for_openapi(webhooks)
    else:
        webhook_routes, wh_has_extra_or_resp = [], False
    has_extra_or_resp = routes_has_extra_or_resp or wh_has_extra_or_resp
    all_fields = _get_fields_from_api_routes(
        (*api_routes, *webhook_routes) if webhook_routes else api_routes,
        _cache=cache,
    )
    flat_models = get_flat_models_from_fields(all_fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    can_clean_oai_emit = _can_use_clean_openapi_emitter()
    g_oai_pre: Any = globals().get("OpenAPI", _UNSET_GLOBAL)
    default_oai_pre: Any = _DEFAULT_OPENAPI_MODEL
    live_oai_pre: Any = (
        getattr(_OPENAPI_MODELS_MODULE, "OpenAPI", _UNSET_GLOBAL)
        if _OPENAPI_MODELS_MODULE is not None
        else _UNSET_GLOBAL
    )
    default_oai_serialization = can_clean_oai_emit or (
        _has_unpatched_jsonable_encoder()
        and _has_unpatched_base_model_dump()
        and json.loads is _DEFAULT_JSON_LOADS
        and _OPENAPI_MODELS_MODULE is not None
        and default_oai_pre is not None
        and sys.modules.get("fastapi.openapi.models") is _OPENAPI_MODELS_MODULE
        and live_oai_pre is default_oai_pre
        and (g_oai_pre is _UNSET_GLOBAL or g_oai_pre is default_oai_pre)
        and default_oai_pre.__module__ == "fastapi.openapi.models"
        and default_oai_pre.__qualname__ == "OpenAPI"
        and default_oai_pre.model_dump is BaseModel.model_dump
    )
    can_fast_oai_json = (
        default_oai_serialization
        and get_definitions is _DEFAULT_GET_DEFINITIONS
        and get_schema_from_model_field is _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
        and get_openapi_operation_metadata is _DEFAULT_GET_OPENAPI_OPERATION_METADATA
        and generate_operation_summary is _DEFAULT_GENERATE_OPERATION_SUMMARY
        and get_openapi_operation_request_body
        is _DEFAULT_GET_OPENAPI_OPERATION_REQUEST_BODY
        and _get_openapi_security_definitions
        is _DEFAULT_GET_OPENAPI_SECURITY_DEFINITIONS
        and type(openapi_version) is str
        and type(title) is str
        and type(version) is str
        and (summary is None or type(summary) is str)
        and (description is None or type(description) is str)
        and (terms_of_service is None or type(terms_of_service) is str)
        and (servers is None or _is_plain_json_value(servers))
        and (contact is None or _is_plain_json_value(contact))
        and (license_info is None or _is_plain_json_value(license_info))
        and (tags is None or _is_plain_json_value(tags))
        and (external_docs is None or _is_plain_json_value(external_docs))
    )
    plain_json_state: list[bool] = [can_fast_oai_json]
    if (
        get_definitions is _DEFAULT_GET_DEFINITIONS
        and get_schema_from_model_field is _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
    ):
        field_mapping, definitions = _get_definitions_impl(
            fields=all_fields,
            model_name_map=model_name_map,
            separate_input_output_schemas=separate_input_output_schemas,
            clone_aliased=has_extra_or_resp or not default_oai_serialization,
            plain_json_state=plain_json_state,
        )
    else:
        field_mapping, definitions = get_definitions(
            fields=all_fields,
            model_name_map=model_name_map,
            separate_input_output_schemas=separate_input_output_schemas,
        )
    cache.plain_json_ok = plain_json_state[0]
    strip_param_default_none = (
        default_oai_serialization
        and get_schema_from_model_field is _DEFAULT_GET_SCHEMA_FROM_MODEL_FIELD
    )
    own_for_clean_emit = (
        can_clean_oai_emit and cache.plain_json_ok and not has_extra_or_resp
    )
    for api_route in api_routes:
        result = _get_openapi_path(
            route=api_route,
            operation_ids=operation_ids,
            model_name_map=model_name_map,
            field_mapping=field_mapping,
            separate_input_output_schemas=separate_input_output_schemas,
            _cache=cache,
            _strip_param_default_none=strip_param_default_none,
            _own_for_clean_emit=own_for_clean_emit,
        )
        if result:
            path, security_schemes, path_definitions = result
            if path:
                pf = api_route.path_format
                existing_path = paths.get(pf)
                if existing_path is None:
                    paths[pf] = path
                else:
                    existing_path.update(path)
            if security_schemes:
                components.setdefault("securitySchemes", {}).update(security_schemes)
            if path_definitions:
                definitions.update(path_definitions)
    for api_webhook in webhook_routes:
        result = _get_openapi_path(
            route=api_webhook,
            operation_ids=operation_ids,
            model_name_map=model_name_map,
            field_mapping=field_mapping,
            separate_input_output_schemas=separate_input_output_schemas,
            _cache=cache,
        )
        if result:
            path, security_schemes, path_definitions = result
            if path:
                webhook_paths.setdefault(api_webhook.path_format, {}).update(path)
            if security_schemes:
                components.setdefault("securitySchemes", {}).update(security_schemes)
            if path_definitions:
                definitions.update(path_definitions)
    if cache.has_validation_error_defs and cache.plain_json_ok:
        if not _is_plain_json_value(
            validation_error_definition
        ) or not _is_plain_json_value(validation_error_response_definition):
            cache.plain_json_ok = False
    if definitions:
        components["schemas"] = {k: definitions[k] for k in sorted(definitions)}
    if can_clean_oai_emit and cache.plain_json_ok and _can_use_clean_openapi_emitter():
        clean_openapi = _try_emit_clean_openapi(
            openapi_version=openapi_version,
            title=title,
            version=version,
            summary=summary,
            description=description,
            terms_of_service=terms_of_service,
            contact=contact,
            license_info=license_info,
            servers=servers,
            paths=paths,
            webhook_paths=webhook_paths,
            components=components,
            tags=tags,
            external_docs=external_docs,
            _owned_clean_paths=own_for_clean_emit,
            _dirty_path_formats=cache.dirty_path_formats,
        )
        if clean_openapi is not None:
            return clean_openapi
    if components:
        output["components"] = components
    skipped_paths: dict[str, Any] | None = None
    if paths and _can_skip_param_path_item_validation():
        paths_to_validate: dict[str, Any] = {}
        has_skipped = False
        for pk, pv in paths.items():
            if type(pk) is not str:
                has_skipped = False
                break
            if _is_param_bearing_path_item(pv):
                has_skipped = True
            else:
                paths_to_validate[pk] = pv
        if has_skipped:
            skipped_paths = paths
            output["paths"] = paths_to_validate
        else:
            output["paths"] = paths
    else:
        output["paths"] = paths
    if webhook_paths:
        output["webhooks"] = webhook_paths
    if tags:
        output["tags"] = tags
    if external_docs:
        output["externalDocs"] = external_docs
    oai_cls = _get_openapi_model_cls()
    oai_model = oai_cls(**output)
    if skipped_paths is not None:
        validated_paths = oai_model.__dict__.get("paths")
        if not validated_paths:
            oai_model.__dict__["paths"] = skipped_paths
        else:
            oai_model.__dict__["paths"] = {
                pk: validated_paths[pk] if pk in validated_paths else pv
                for pk, pv in skipped_paths.items()
            }
    default_oai_post: Any = _DEFAULT_OPENAPI_MODEL
    live_oai_post: Any = (
        getattr(_OPENAPI_MODELS_MODULE, "OpenAPI", _UNSET_GLOBAL)
        if _OPENAPI_MODELS_MODULE is not None
        else _UNSET_GLOBAL
    )
    if (
        cache.plain_json_ok
        and _has_unpatched_jsonable_encoder()
        and _has_unpatched_base_model_dump()
        and _OPENAPI_MODELS_MODULE is not None
        and default_oai_post is not None
        and sys.modules.get("fastapi.openapi.models") is _OPENAPI_MODELS_MODULE
        and live_oai_post is default_oai_post
        and oai_cls is default_oai_post
        and oai_cls.__module__ == "fastapi.openapi.models"
        and oai_cls.__qualname__ == "OpenAPI"
        and oai_cls.model_dump is BaseModel.model_dump
        and "model_dump" not in oai_model.__dict__
        and json.loads is _DEFAULT_JSON_LOADS
        and oai_cls.model_config.get("ser_json_inf_nan", "null") == "null"
        and type(ser := oai_model.__pydantic_serializer__)
        is _DEFAULT_OPENAPI_SERIALIZER_TYPE
    ):
        try:
            raw_json: bytes | None = ser.to_json(
                oai_model, by_alias=True, exclude_none=True
            )
        except Exception:
            raw_json = None
        if (
            raw_json is not None
            and raw_json.startswith(b"{")
            and b":null" not in raw_json
            and b"[null" not in raw_json
            and b",null" not in raw_json
            and b'"_sa' not in raw_json
        ):
            try:
                loaded_schema: dict[str, Any] = json.loads(raw_json)
                return loaded_schema
            except (ValueError, RecursionError):
                pass
    encoded_schema: dict[str, Any] = jsonable_encoder(
        oai_model, by_alias=True, exclude_none=True
    )
    return encoded_schema
