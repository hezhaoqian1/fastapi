import copy
import http.client
import inspect
import types
import warnings
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, cast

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
from fastapi.openapi.models import OpenAPI
from fastapi.params import Body, ParamTypes, Path
from fastapi.responses import Response
from fastapi.sse import _SSE_EVENT_SCHEMA
from fastapi.types import DependencyCacheKey, ModelNameMap
from fastapi.utils import (
    deep_dict_update,
    generate_operation_id_for_path,
    is_body_allowed_for_status_code,
)
from pydantic import AliasChoices, AliasPath, BaseModel
from starlette.responses import JSONResponse
from starlette.routing import BaseRoute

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
        for k, v in additional_response.items():
            if type(k) is not str:
                break
            if k == "model":
                continue
            if type(v) not in _SHALLOW_IMMUTABLE_TYPES:
                break
            shallow_copy[k] = v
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
        first_choice = cast(str, choices[0])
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
                _cache.security_definitions[model_id] = (model, security_definition)
        else:
            security_definition = jsonable_encoder(
                model,
                by_alias=True,
                exclude_none=True,
            )
        security_name = security_scheme.scheme_name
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
) -> list[dict[str, Any]]:
    parameters = []
    parameter_groups = (
        (ParamTypes.path, dependency_data.path_params),
        (ParamTypes.query, dependency_data.query_params),
        (ParamTypes.header, dependency_data.header_params),
        (ParamTypes.cookie, dependency_data.cookie_params),
    )
    param_models_cache = _cache.param_models if _cache is not None else None
    use_fast_alias = _get_first_param_alias is _DEFAULT_GET_FIRST_PARAM_ALIAS
    exact_param_types = _EXACT_PARAM_TYPES
    header_type = params.Header
    for param_type, param_group in parameter_groups:
        if not param_group:
            continue
        is_header = param_type == ParamTypes.header
        param_in = param_type.value
        for parent in param_group:
            parent_field_info = parent.field_info
            parent_fi_type = type(parent_field_info)
            if parent_fi_type in exact_param_types:
                if not cast(params.Param, parent_field_info).include_in_schema:
                    continue
            elif not getattr(parent_field_info, "include_in_schema", True):
                continue
            if param_models_cache is not None:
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
                    parent_convert_underscores = cast(
                        params.Header, parent_field_info
                    ).convert_underscores
                else:
                    parent_convert_underscores = getattr(
                        parent_field_info, "convert_underscores", True
                    )
            else:
                parent_convert_underscores = False
            for param in flat_fields:
                field_info = param.field_info
                fi_type = type(field_info)
                is_exact_param = fi_type in exact_param_types
                if is_header:
                    if fi_type is header_type:
                        convert_underscores = cast(
                            params.Header, field_info
                        ).convert_underscores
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
                param_schema = get_schema_from_model_field(
                    field=param,
                    model_name_map=model_name_map,
                    field_mapping=field_mapping,
                    separate_input_output_schemas=separate_input_output_schemas,
                    field_alias=alias,
                )
                if is_exact_param:
                    exact_fi = cast(params.Param, field_info)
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
                    if exact_fi.openapi_examples:
                        parameter["examples"] = jsonable_encoder(
                            exact_fi.openapi_examples
                        )
                    elif exact_fi.example is not _Unset:
                        parameter["example"] = jsonable_encoder(exact_fi.example)
                    if exact_fi.deprecated:
                        parameter["deprecated"] = True
                else:
                    parameter = {
                        "name": name,
                        "in": param_in,
                        "required": field_info.is_required() and not optional_model,
                        "schema": param_schema,
                    }
                    if field_info.description:
                        parameter["description"] = field_info.description
                    openapi_examples = getattr(field_info, "openapi_examples", None)
                    if openapi_examples:
                        parameter["examples"] = jsonable_encoder(openapi_examples)
                    else:
                        example = getattr(field_info, "example", _Unset)
                        if example is not _Unset:
                            parameter["example"] = jsonable_encoder(example)
                    if getattr(field_info, "deprecated", None):
                        parameter["deprecated"] = True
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
    field_info = cast(Body, body_field.field_info)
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
        for method in route.methods:
            operation = get_openapi_operation_metadata(
                route=route, method=method, operation_ids=operation_ids
            )
            if dependency_data.security_dependencies:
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
                request_body_oai = get_openapi_operation_request_body(
                    body_field=route.body_field,
                    model_name_map=model_name_map,
                    field_mapping=field_mapping,
                    separate_input_output_schemas=separate_input_output_schemas,
                )
                if request_body_oai:
                    operation["requestBody"] = request_body_oai
            if route.callbacks:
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
            status_response: dict[str, Any] = {
                "description": route.response_description
            }
            operation_responses: dict[str, Any] = {status_code: status_response}
            operation["responses"] = operation_responses
            if is_body_allowed_for_status_code(route.status_code):
                # Check for JSONL streaming (generator endpoints)
                if route.is_json_stream:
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
                    sse_content: dict[str, Any] = {}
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
                    if is_json_response_class:
                        if route.response_field:
                            response_schema = get_schema_from_model_field(
                                field=route.response_field,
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
                    if "ValidationError" not in definitions:
                        definitions["ValidationError"] = validation_error_definition
                        definitions["HTTPValidationError"] = (
                            validation_error_response_definition
                        )
            if route.openapi_extra:
                deep_dict_update(operation, route.openapi_extra)
            path[method.lower()] = operation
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
            return cast(routing._APIRouteLike, route_context._effective_route)
        return cast(routing._APIRouteLike, route_context)
    return None


def _get_fields_from_route_contexts(
    route_contexts: Iterable[routing.RouteContext],
    *,
    _cache: _OpenAPIGenerationCache | None = None,
) -> list[ModelField]:
    body_fields_from_routes: list[ModelField] = []
    responses_from_routes: list[ModelField] = []
    request_fields_from_routes: list[ModelField] = []
    callback_flat_models: list[ModelField] = []
    for route_context in route_contexts:
        api_route = _get_api_route_for_openapi(route_context)
        if api_route is None:
            continue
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
    route_contexts = list(routing.iter_route_contexts(routes))
    webhook_contexts = list(routing.iter_route_contexts(webhooks)) if webhooks else []
    all_fields = _get_fields_from_route_contexts(
        (*route_contexts, *webhook_contexts) if webhook_contexts else route_contexts,
        _cache=cache,
    )
    flat_models = get_flat_models_from_fields(all_fields, known_models=set())
    model_name_map = get_model_name_map(flat_models)
    field_mapping, definitions = get_definitions(
        fields=all_fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=separate_input_output_schemas,
    )
    for route_context in route_contexts:
        api_route = _get_api_route_for_openapi(route_context)
        if api_route is not None:
            result = _get_openapi_path(
                route=api_route,
                operation_ids=operation_ids,
                model_name_map=model_name_map,
                field_mapping=field_mapping,
                separate_input_output_schemas=separate_input_output_schemas,
                _cache=cache,
            )
            if result:
                path, security_schemes, path_definitions = result
                if path:
                    paths.setdefault(api_route.path_format, {}).update(path)
                if security_schemes:
                    components.setdefault("securitySchemes", {}).update(
                        security_schemes
                    )
                if path_definitions:
                    definitions.update(path_definitions)
    for webhook_context in webhook_contexts:
        api_webhook = _get_api_route_for_openapi(webhook_context)
        if api_webhook is not None:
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
                    components.setdefault("securitySchemes", {}).update(
                        security_schemes
                    )
                if path_definitions:
                    definitions.update(path_definitions)
    if definitions:
        components["schemas"] = {k: definitions[k] for k in sorted(definitions)}
    if components:
        output["components"] = components
    output["paths"] = paths
    if webhook_paths:
        output["webhooks"] = webhook_paths
    if tags:
        output["tags"] = tags
    if external_docs:
        output["externalDocs"] = external_docs
    return jsonable_encoder(OpenAPI(**output), by_alias=True, exclude_none=True)  # type: ignore[no-any-return]
