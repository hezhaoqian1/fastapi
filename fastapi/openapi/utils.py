import copy
import http.client
import inspect
import warnings
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, cast

from fastapi import routing
from fastapi._compat import (
    ModelField,
    get_cached_model_fields,
    get_definitions,
    get_flat_models_from_fields,
    get_model_name_map,
    get_schema_from_model_field,
    lenient_issubclass,
)
from fastapi.datastructures import DefaultPlaceholder, _Unset
from fastapi.dependencies.models import (
    Dependant,
    _get_cache_key,
    _get_oauth_scopes,
    _get_security_scheme,
    _is_security_scheme,
    _UsesScopesCache,
)
from fastapi.dependencies.utils import (
    _get_flat_fields_from_params,
    _get_param_model,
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


@dataclass
class _OpenAPIDependencyData:
    path_params: list[ModelField] = field(default_factory=list)
    query_params: list[ModelField] = field(default_factory=list)
    header_params: list[ModelField] = field(default_factory=list)
    cookie_params: list[ModelField] = field(default_factory=list)
    security_dependencies: list[tuple[Dependant, list[str]]] = field(
        default_factory=list
    )


_SHALLOW_IMMUTABLE_TYPES = frozenset({str, int, float, bool, type(None)})


@dataclass(slots=True)
class _OpenAPIGenerationCache:
    dependency_data: dict[int, tuple[Dependant, _OpenAPIDependencyData, bool]] = field(
        default_factory=dict
    )
    param_models: dict[
        int, tuple[ModelField, type[BaseModel] | None, tuple[ModelField, ...]]
    ] = field(default_factory=dict)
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
    model = _get_param_model(parent)
    if model is not None:
        flat_fields: tuple[ModelField, ...] = tuple(get_cached_model_fields(model))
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


def _get_openapi_dependency_data(dependant: Dependant) -> _OpenAPIDependencyData:
    dependency_data = _OpenAPIDependencyData()
    visited_hashable: set[DependencyCacheKey] = set()
    visited_unhashable: list[DependencyCacheKey] = []
    uses_scopes_cache: _UsesScopesCache = {}
    dependants: list[tuple[Dependant, list[str], bool]] = [(dependant, [], True)]
    while dependants:
        current_dependant, parent_oauth_scopes, is_root = dependants.pop()
        cache_key = _get_cache_key(
            dependant=current_dependant,
            uses_scopes_cache=uses_scopes_cache,
        )
        try:
            if cache_key in visited_hashable:
                continue
            visited_hashable.add(cache_key)
        except TypeError:
            if cache_key in visited_unhashable:
                continue
            visited_unhashable.append(cache_key)
        dependency_data.path_params.extend(current_dependant.path_params)
        dependency_data.query_params.extend(current_dependant.query_params)
        dependency_data.header_params.extend(current_dependant.header_params)
        dependency_data.cookie_params.extend(current_dependant.cookie_params)
        oauth_scopes = parent_oauth_scopes.copy()
        for scope in _get_oauth_scopes(dependant=current_dependant):
            if scope not in oauth_scopes:
                oauth_scopes.append(scope)
        if not is_root and _is_security_scheme(dependant=current_dependant):
            dependency_data.security_dependencies.append(
                (current_dependant, oauth_scopes)
            )
        dependants.extend(
            (sub_dependant, oauth_scopes, False)
            for sub_dependant in reversed(current_dependant.dependencies)
        )
    return dependency_data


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
    for param_type, param_group in parameter_groups:
        for parent in param_group:
            if not getattr(parent.field_info, "include_in_schema", True):
                continue
            model, flat_fields = _get_param_model_and_flat_fields(parent, _cache=_cache)
            optional_model = (
                model is not None
                and parent.field_info.annotation is not model
                and not parent.field_info.is_required()
            )
            for param in flat_fields:
                field_info = param.field_info
                convert_underscores = param_type == ParamTypes.header and getattr(
                    field_info,
                    "convert_underscores",
                    getattr(parent.field_info, "convert_underscores", True),
                )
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

                parameter = {
                    "name": name,
                    "in": param_type.value,
                    "required": param.field_info.is_required() and not optional_model,
                    "schema": param_schema,
                }
                if field_info.description:
                    parameter["description"] = field_info.description
                openapi_examples = getattr(field_info, "openapi_examples", None)
                example = getattr(field_info, "example", _Unset)
                if openapi_examples:
                    parameter["examples"] = jsonable_encoder(openapi_examples)
                elif example is not _Unset:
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
                dependency_data = _get_openapi_dependency_data(dep)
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
        for method in route.methods:
            operation = get_openapi_operation_metadata(
                route=route, method=method, operation_ids=operation_ids
            )
            parameters: list[dict[str, Any]] = []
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
            operation_parameters = _get_openapi_operation_parameters(
                dependency_data=dependency_data,
                model_name_map=model_name_map,
                field_mapping=field_mapping,
                separate_input_output_schemas=separate_input_output_schemas,
                _cache=_cache,
            )
            parameters.extend(operation_parameters)
            if parameters:
                all_parameters = {
                    (param["in"], param["name"]): param for param in parameters
                }
                required_parameters = {
                    (param["in"], param["name"]): param
                    for param in parameters
                    if param.get("required")
                }
                # Make sure required definitions of the same parameter take precedence
                # over non-required definitions
                all_parameters.update(required_parameters)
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
            if route.status_code is not None:
                status_code = str(route.status_code)
            else:
                status_code = _get_default_response_status_code(
                    current_response_class, _cache=_cache
                )
            operation.setdefault("responses", {}).setdefault(status_code, {})[
                "description"
            ] = route.response_description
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
                    operation.setdefault("responses", {}).setdefault(
                        status_code, {}
                    ).setdefault("content", {})["application/jsonl"] = jsonl_content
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
                    operation.setdefault("responses", {}).setdefault(
                        status_code, {}
                    ).setdefault("content", {})["text/event-stream"] = sse_content
                elif route_response_media_type:
                    response_schema = {"type": "string"}
                    if lenient_issubclass(current_response_class, JSONResponse):
                        if route.response_field:
                            response_schema = get_schema_from_model_field(
                                field=route.response_field,
                                model_name_map=model_name_map,
                                field_mapping=field_mapping,
                                separate_input_output_schemas=separate_input_output_schemas,
                            )
                        else:
                            response_schema = {}
                    operation.setdefault("responses", {}).setdefault(
                        status_code, {}
                    ).setdefault("content", {}).setdefault(
                        route_response_media_type, {}
                    )["schema"] = response_schema
            if route.responses:
                operation_responses = operation.setdefault("responses", {})
                for (
                    additional_status_code,
                    additional_response,
                ) in route.responses.items():
                    process_response = _copy_additional_response(additional_response)
                    status_code_key = str(additional_status_code).upper()
                    if status_code_key == "DEFAULT":
                        status_code_key = "default"
                    openapi_response = operation_responses.setdefault(
                        status_code_key, {}
                    )
                    assert isinstance(process_response, dict), (
                        "An additional response must be a dict"
                    )
                    field = route.response_fields.get(additional_status_code)
                    additional_field_schema: dict[str, Any] | None = None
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
                    status_text: str | None = status_code_ranges.get(
                        str(additional_status_code).upper()
                    ) or http.client.responses.get(int(additional_status_code))
                    description = (
                        process_response.get("description")
                        or openapi_response.get("description")
                        or status_text
                        or "Additional Response"
                    )
                    deep_dict_update(openapi_response, process_response)
                    openapi_response["description"] = description
            http422 = "422"
            if not any(
                status in operation["responses"]
                for status in [http422, "4XX", "default"]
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
                    operation["responses"][http422] = {
                        "description": "Validation Error",
                        "content": {
                            "application/json": {
                                "schema": {"$ref": REF_PREFIX + "HTTPValidationError"}
                            }
                        },
                    }
                    if "ValidationError" not in definitions:
                        definitions.update(
                            {
                                "ValidationError": validation_error_definition,
                                "HTTPValidationError": validation_error_response_definition,
                            }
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
                    dep_data = _get_openapi_dependency_data(dep)
                before_len = len(request_fields_from_routes)
                for group in (
                    dep_data.path_params,
                    dep_data.query_params,
                    dep_data.header_params,
                    dep_data.cookie_params,
                ):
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
