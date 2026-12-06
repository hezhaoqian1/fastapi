import math
import re
import threading
import types
import typing
import warnings
from collections import OrderedDict, deque
from collections.abc import Callable, Sequence
from copy import copy, deepcopy
from dataclasses import InitVar, dataclass, is_dataclass
from dataclasses import field as dataclass_field
from dataclasses import fields as dataclass_fields
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from itertools import islice
from typing import (
    Annotated,
    Any,
    Literal,
    NotRequired,
    Required,
    Union,
    cast,
    get_args,
    get_origin,
)
from uuid import UUID

from annotated_doc import Doc
from annotated_types import Ge, Gt, Le, Lt, MaxLen, MinLen, MultipleOf
from fastapi._compat import lenient_issubclass, shared
from fastapi.openapi.constants import REF_TEMPLATE
from fastapi.types import IncEx, ModelNameMap, UnionType
from pydantic import (
    AllowInfNan,
    BaseModel,
    ConfigDict,
    FailFast,
    Field,
    RootModel,
    Strict,
    TypeAdapter,
    create_model,
)
from pydantic import (
    PydanticInvalidForJsonSchema as PydanticInvalidForJsonSchema,
)
from pydantic import PydanticSchemaGenerationError as PydanticSchemaGenerationError
from pydantic import PydanticUndefinedAnnotation as PydanticUndefinedAnnotation
from pydantic import ValidationError as ValidationError
from pydantic import fields as _pydantic_fields
from pydantic import json_schema as _pydantic_json_schema
from pydantic._internal import _typing_extra as _pydantic_typing_extra
from pydantic._internal._schema_generation_shared import (  # type: ignore[attr-defined]
    GetJsonSchemaHandler as GetJsonSchemaHandler,
)
from pydantic.fields import ComputedFieldInfo
from pydantic.fields import FieldInfo as FieldInfo
from pydantic.json_schema import CoreRef as CoreRef
from pydantic.json_schema import DefsRef as DefsRef
from pydantic.json_schema import GenerateJsonSchema as _GenerateJsonSchema
from pydantic.json_schema import JsonRef as JsonRef
from pydantic.json_schema import JsonSchemaKeyT as JsonSchemaKeyT
from pydantic.json_schema import JsonSchemaMode as JsonSchemaMode
from pydantic.json_schema import JsonSchemaValue as JsonSchemaValue
from pydantic_core import CoreSchema as CoreSchema
from pydantic_core import PydanticUndefined
from pydantic_core import Url as Url
from pydantic_core.core_schema import (
    DefinitionReferenceSchema,
    DefinitionsSchema,
)
from pydantic_core.core_schema import (
    with_info_plain_validator_function as with_info_plain_validator_function,
)
from typing_extensions import ReadOnly, is_typeddict
from typing_inspection.typing_objects import is_typealiastype

RequiredParam = PydanticUndefined
Undefined = PydanticUndefined
_ENCODE_DEFAULT_EXACT_PRIMITIVES: frozenset[type[Any]] = frozenset({str, int, bool})
_DEFINITIONS_REMAPPING_CLS: Any = getattr(
    _pydantic_json_schema, "_DefinitionsRemapping", None
)


def _is_unpatched_func(fn: Any, expected_module: str, expected_qualname: str) -> bool:
    return (
        isinstance(fn, types.FunctionType)
        and getattr(fn, "__module__", None) == expected_module
        and getattr(fn, "__qualname__", None) == expected_qualname
        and not hasattr(fn, "__wrapped__")
    )


_DEFAULT_DEEPCOPY: Any = (
    deepcopy if _is_unpatched_func(deepcopy, "copy", "deepcopy") else None
)
_RAW_REMAP_JSON_SCHEMA: Any = (
    getattr(_DEFINITIONS_REMAPPING_CLS, "remap_json_schema", None)
    if _DEFINITIONS_REMAPPING_CLS is not None
    else None
)
_RAW_REMAP_DEFS_REF: Any = (
    getattr(_DEFINITIONS_REMAPPING_CLS, "remap_defs_ref", None)
    if _DEFINITIONS_REMAPPING_CLS is not None
    else None
)
_RAW_REMAP_JSON_REF: Any = (
    getattr(_DEFINITIONS_REMAPPING_CLS, "remap_json_ref", None)
    if _DEFINITIONS_REMAPPING_CLS is not None
    else None
)
_DEFAULT_REMAP_JSON_SCHEMA: Any = (
    _RAW_REMAP_JSON_SCHEMA
    if _is_unpatched_func(
        _RAW_REMAP_JSON_SCHEMA,
        "pydantic.json_schema",
        "_DefinitionsRemapping.remap_json_schema",
    )
    else None
)
_DEFAULT_REMAP_DEFS_REF: Any = (
    _RAW_REMAP_DEFS_REF
    if _is_unpatched_func(
        _RAW_REMAP_DEFS_REF,
        "pydantic.json_schema",
        "_DefinitionsRemapping.remap_defs_ref",
    )
    else None
)
_DEFAULT_REMAP_JSON_REF: Any = (
    _RAW_REMAP_JSON_REF
    if _is_unpatched_func(
        _RAW_REMAP_JSON_REF,
        "pydantic.json_schema",
        "_DefinitionsRemapping.remap_json_ref",
    )
    else None
)
_REMAP_COPY_BAIL: Any = object()
_REMAP_MAX_DEPTH: int = 32
_REMAP_COPY_MAX_CONTAINERS: int = 4096
_EXACT_PLAIN_JSON_ATOMS: frozenset[type[Any]] = frozenset({str, int, bool, type(None)})


def _try_copy_plain_json_for_remap(
    obj: Any, depth: int = 0, budget: list[int] | None = None
) -> Any:
    if depth >= _REMAP_MAX_DEPTH:
        return _REMAP_COPY_BAIL
    t = type(obj)
    atoms = _EXACT_PLAIN_JSON_ATOMS
    if t in atoms:
        return obj
    if t is float:
        return obj if math.isfinite(obj) else _REMAP_COPY_BAIL
    bail = _REMAP_COPY_BAIL
    if budget is None:
        budget = [_REMAP_COPY_MAX_CONTAINERS]
    if t is dict:
        if not obj:
            return {}
        rem = budget[0] - 1
        if rem < 0:
            return bail
        budget[0] = rem
        next_depth = depth + 1
        out_dict: dict[str, Any] = {}
        for k, v in obj.items():
            if type(k) is not str:
                return bail
            vt = type(v)
            if k == "$defs" and (vt is not dict or "$defs" in v):
                return bail
            if vt in atoms:
                out_dict[k] = v
            elif vt is float:
                if not math.isfinite(v):
                    return bail
                out_dict[k] = v
            else:
                cv = _try_copy_plain_json_for_remap(v, next_depth, budget)
                if cv is bail:
                    return bail
                out_dict[k] = cv
        return out_dict
    if t is list:
        if not obj:
            return []
        rem = budget[0] - 1
        if rem < 0:
            return bail
        budget[0] = rem
        next_depth = depth + 1
        out_list: list[Any] = []
        for item in obj:
            it = type(item)
            if it in atoms:
                out_list.append(item)
            elif it is float:
                if not math.isfinite(item):
                    return bail
                out_list.append(item)
            else:
                ci = _try_copy_plain_json_for_remap(item, next_depth, budget)
                if ci is bail:
                    return bail
                out_list.append(ci)
        return out_list
    return bail


def _fast_remap_in_place(
    obj: Any,
    json_get: Callable[[Any, Any], Any],
    defs_get: Callable[[Any, Any], Any],
) -> bool:
    changed = False
    t = type(obj)
    if t is dict:
        for k, v in obj.items():
            vt = type(v)
            if vt is str:
                nv = json_get(v, v)
                if nv is not v and nv != v:
                    obj[k] = nv
                    changed = True
            elif k == "$defs" and vt is dict:
                new_defs: dict[str, Any] = {}
                defs_changed = False
                for dk, dv in v.items():
                    ndk = defs_get(dk, dk)
                    if ndk is not dk and ndk != dk:
                        defs_changed = True
                    dvt = type(dv)
                    if dvt is str:
                        ndv = json_get(dv, dv)
                        if ndv is not dv and ndv != dv:
                            defs_changed = True
                        new_defs[ndk] = ndv
                    elif dvt is dict or dvt is list:
                        if _fast_remap_in_place(dv, json_get, defs_get):
                            defs_changed = True
                        new_defs[ndk] = dv
                    else:
                        new_defs[ndk] = dv
                if defs_changed or len(new_defs) != len(v):
                    obj[k] = new_defs
                    changed = True
            elif vt is dict or vt is list:
                if _fast_remap_in_place(v, json_get, defs_get):
                    changed = True
    elif t is list:
        for idx, item in enumerate(obj):
            it = type(item)
            if it is str:
                ni = json_get(item, item)
                if ni is not item and ni != item:
                    obj[idx] = ni
                    changed = True
            elif it is dict or it is list:
                if _fast_remap_in_place(item, json_get, defs_get):
                    changed = True
    return changed


def _json_schemas_equal(a: Any, b: Any) -> bool:
    if a is b:
        return True
    ta = type(a)
    tb = type(b)
    if ta is dict and tb is dict:
        if len(a) != len(b):
            return False
        for k, va in a.items():
            if k not in b:
                return False
            if not _json_schemas_equal(va, b[k]):
                return False
        return True
    if (ta is list or ta is tuple) and (tb is list or tb is tuple):
        if len(a) != len(b):
            return False
        return all(_json_schemas_equal(x, y) for x, y in zip(a, b, strict=True))
    if ta is bool or tb is bool:
        return ta is tb and bool(a == b)
    if (ta is int and tb is float) or (ta is float and tb is int):
        return False
    return bool(a == b)


_REMAPPING_MISSING: Any = object()
_REMAPPING_COLLISION: Any = object()


def evaluate_forwardref(
    value: Any,
    globalns: dict[str, Any] | None = None,
    localns: dict[str, Any] | None = None,
) -> Any:
    # eval_type_lenient has been deprecated since Pydantic v2.10.0b1 (PR #10530)
    try_eval_type = getattr(_pydantic_typing_extra, "try_eval_type", None)
    if try_eval_type is not None:
        return try_eval_type(value, globalns, localns)[0]
    return _pydantic_typing_extra.eval_type_lenient(  # ty: ignore[deprecated]
        value, globalns, localns
    )


class GenerateJsonSchema(_GenerateJsonSchema):
    _definitions_reachability: (
        dict[
            tuple[int, Literal["validation", "serialization"]],
            tuple[dict[str, Any], set[str], set[str]],
        ]
        | None
    ) = None
    _known_core_defs: dict[str, CoreSchema] | None = None
    _generating_core_mode_refs: set[tuple[str, JsonSchemaMode]] | None = None
    _pending_core_mode_refs: set[tuple[str, JsonSchemaMode]] | None = None

    # TODO: remove when this is merged (or equivalent): https://github.com/pydantic/pydantic/pull/12841
    # and dropping support for any version of Pydantic before that one (so, in a very long time)
    def bytes_schema(self, schema: CoreSchema) -> JsonSchemaValue:
        json_schema = {"type": "string", "contentMediaType": "application/octet-stream"}
        bytes_mode = (
            self._config.ser_json_bytes
            if self.mode == "serialization"
            else self._config.val_json_bytes
        )
        if bytes_mode == "base64":
            json_schema["contentEncoding"] = "base64"
        self.update_with_validations(json_schema, schema, self.ValidationsMapping.bytes)
        return json_schema

    def generate(
        self, schema: CoreSchema, mode: JsonSchemaMode = "validation"
    ) -> JsonSchemaValue:
        prev_cache = self._definitions_reachability
        prev_known = self._known_core_defs
        prev_generating = self._generating_core_mode_refs
        prev_pending = self._pending_core_mode_refs
        self._definitions_reachability = {}
        self._known_core_defs = {}
        self._generating_core_mode_refs = set()
        self._pending_core_mode_refs = set()
        try:
            return super().generate(schema=schema, mode=mode)
        finally:
            self._definitions_reachability = prev_cache
            self._known_core_defs = prev_known
            self._generating_core_mode_refs = prev_generating
            self._pending_core_mode_refs = prev_pending

    def generate_definitions(
        self,
        inputs: Sequence[tuple[JsonSchemaKeyT, JsonSchemaMode, CoreSchema]],
    ) -> tuple[
        dict[tuple[JsonSchemaKeyT, JsonSchemaMode], JsonSchemaValue],
        dict[DefsRef, JsonSchemaValue],
    ]:
        prev_cache = self._definitions_reachability
        prev_known = self._known_core_defs
        prev_generating = self._generating_core_mode_refs
        prev_pending = self._pending_core_mode_refs
        self._definitions_reachability = {}
        self._known_core_defs = {}
        self._generating_core_mode_refs = set()
        self._pending_core_mode_refs = set()
        try:
            return super().generate_definitions(inputs=inputs)
        finally:
            self._definitions_reachability = prev_cache
            self._known_core_defs = prev_known
            self._generating_core_mode_refs = prev_generating
            self._pending_core_mode_refs = prev_pending

    def generate_inner(self, schema: Any) -> JsonSchemaValue:
        generating = self._generating_core_mode_refs
        if generating is not None and isinstance(schema, dict) and "ref" in schema:
            ref_val = schema.get("ref")
            if isinstance(ref_val, str):
                core_mode_ref = (ref_val, self.mode)
                if core_mode_ref in generating:
                    _, ref_json_schema = self.get_cache_defs_ref_schema(
                        CoreRef(ref_val)
                    )
                    return ref_json_schema
                generating.add(core_mode_ref)
                try:
                    return super().generate_inner(schema)
                finally:
                    generating.discard(core_mode_ref)
        return super().generate_inner(schema)

    def definitions_schema(self, schema: DefinitionsSchema) -> JsonSchemaValue:
        known_defs = self._known_core_defs
        if known_defs is None:
            known_defs = self._known_core_defs = {}
        for definition in schema["definitions"]:
            if isinstance(definition, dict) and isinstance(
                (ref := definition.get("ref")), str
            ):
                known_defs.setdefault(ref, definition)

        mode = self.mode
        cache = self._definitions_reachability
        cache_key = (id(schema), mode)
        cached = cache.get(cache_key) if cache is not None else None
        if cached is None:
            cached = _get_definitions_reachability(schema, mode)
            if cache is not None:
                cache[cache_key] = cached
        defs_by_ref, reachable_ser, reachable_val = cached
        definitions_to_generate = schema["definitions"]
        if defs_by_ref:
            keep_refs = reachable_ser if mode == "serialization" else reachable_val
            if any(ref not in keep_refs for ref in defs_by_ref):
                definitions_to_generate = [
                    definition
                    for definition in schema["definitions"]
                    if not (
                        isinstance(definition, dict)
                        and isinstance((ref := definition.get("ref")), str)
                        and ref not in keep_refs
                    )
                ]

        pending = self._pending_core_mode_refs
        if pending is None:
            pending = self._pending_core_mode_refs = set()

        added_pending: list[tuple[str, JsonSchemaMode]] = []
        for definition in definitions_to_generate:
            if isinstance(definition, dict) and isinstance(
                (ref := definition.get("ref")), str
            ):
                key = (ref, mode)
                if key not in pending:
                    pending.add(key)
                    added_pending.append(key)

        try:
            for definition in definitions_to_generate:
                def_ref = (
                    definition.get("ref") if isinstance(definition, dict) else None
                )
                try:
                    self.generate_inner(definition)
                except PydanticInvalidForJsonSchema as e:
                    if isinstance(def_ref, str):
                        core_ref = CoreRef(def_ref)
                        self._core_defs_invalid_for_json_schema[
                            self.get_defs_ref((core_ref, self.mode))
                        ] = e
                    continue
        finally:
            pending.difference_update(added_pending)
        return self.generate_inner(schema["schema"])

    def definition_ref_schema(
        self, schema: DefinitionReferenceSchema
    ) -> JsonSchemaValue:
        core_ref = CoreRef(schema["schema_ref"])
        target_mode = self.mode
        defs_ref, ref_json_schema = self.get_cache_defs_ref_schema(core_ref)
        known_defs = self._known_core_defs
        if (
            known_defs is not None
            and defs_ref not in self.definitions
            and defs_ref not in self._core_defs_invalid_for_json_schema
            and (definition := known_defs.get(core_ref)) is not None
        ):
            core_mode_ref = (str(core_ref), target_mode)
            pending = self._pending_core_mode_refs
            generating = self._generating_core_mode_refs
            if (pending is None or core_mode_ref not in pending) and (
                generating is None or core_mode_ref not in generating
            ):
                prev_mode = self._mode
                try:
                    self._mode = target_mode
                    with self._config_wrapper_stack.push({}):
                        try:
                            self.generate_inner(definition)
                        except PydanticInvalidForJsonSchema as e:
                            self._core_defs_invalid_for_json_schema[defs_ref] = e
                finally:
                    self._mode = prev_mode
        return ref_json_schema

    def encode_default(self, dft: Any) -> Any:
        if not self._config.config_dict.get("json_encoders"):
            if dft is None:
                return None
            dft_type = type(dft)
            if dft_type in _ENCODE_DEFAULT_EXACT_PRIMITIVES:
                return dft
            if dft_type is float and math.isfinite(dft):
                return dft
            if dft_type is list:
                if not dft:
                    return []
                if len(dft) <= 64 and all(
                    item is None
                    or type(item) in _ENCODE_DEFAULT_EXACT_PRIMITIVES
                    or (type(item) is float and math.isfinite(item))
                    for item in dft
                ):
                    return list(dft)
            if dft_type is dict and not dft:
                return {}
        return super().encode_default(dft)

    def _build_definitions_remapping(self) -> Any:
        remapping_cls = _DEFINITIONS_REMAPPING_CLS
        prioritized_choices = getattr(self, "_prioritized_defsref_choices", None)
        if remapping_cls is None or prioritized_choices is None:
            return super()._build_definitions_remapping()
        definitions = self.definitions
        if not definitions:
            return remapping_cls({}, {})
        defs_to_json: dict[DefsRef, JsonRef] = {}
        ref_template = self.ref_template
        for defs_refs in prioritized_choices.values():
            for defs_ref in defs_refs:
                defs_to_json[defs_ref] = JsonRef(ref_template.format(model=defs_ref))
        plain_copied = False
        if _DEFAULT_DEEPCOPY is not None and deepcopy is _DEFAULT_DEEPCOPY:
            fast_copied = _try_copy_plain_json_for_remap(definitions, 0)
            if fast_copied is not _REMAP_COPY_BAIL:
                copied_definitions: dict[Any, Any] = fast_copied
                plain_copied = True
            else:
                copied_definitions = deepcopy(definitions)
        else:
            copied_definitions = deepcopy(definitions)
        can_fast_remap = (
            plain_copied
            and type(ref_template) is str
            and _DEFAULT_REMAP_JSON_SCHEMA is not None
            and _DEFAULT_REMAP_DEFS_REF is not None
            and _DEFAULT_REMAP_JSON_REF is not None
            and remapping_cls.remap_json_schema is _DEFAULT_REMAP_JSON_SCHEMA
            and remapping_cls.remap_defs_ref is _DEFAULT_REMAP_DEFS_REF
            and remapping_cls.remap_json_ref is _DEFAULT_REMAP_JSON_REF
            and all(type(v) is dict for v in copied_definitions.values())
        )
        definitions_schema: dict[str, Any] = {"$defs": copied_definitions}
        prev_defs_dict: dict[Any, Any] = copied_definitions
        missing = _REMAPPING_MISSING
        collision = _REMAPPING_COLLISION
        for _iter in range(100):
            alt_schema: dict[DefsRef, Any] = {}
            for defs_ref, cur_schema in copied_definitions.items():
                for alternative in prioritized_choices[defs_ref]:
                    existing = alt_schema.get(alternative, missing)
                    if existing is missing:
                        alt_schema[alternative] = cur_schema
                    elif existing is not collision and not _json_schemas_equal(
                        existing, cur_schema
                    ):
                        alt_schema[alternative] = collision

            defs_remapping: dict[DefsRef, DefsRef] = {}
            json_remapping: dict[JsonRef, JsonRef] = {}
            for original_defs_ref in definitions:
                alternatives = prioritized_choices[original_defs_ref]
                remapped_defs_ref = next(
                    x for x in alternatives if alt_schema.get(x) is not collision
                )
                defs_remapping[original_defs_ref] = remapped_defs_ref
                remapped_index = alternatives.index(remapped_defs_ref)
                target_json = defs_to_json[remapped_defs_ref]
                for alt in alternatives[remapped_index:]:
                    json_remapping[defs_to_json[alt]] = target_json

            remapping = remapping_cls(defs_remapping, json_remapping)
            if can_fast_remap:
                json_get: Callable[[Any, Any], Any] = remapping.json_remapping.get
                defs_get: Callable[[Any, Any], Any] = remapping.defs_remapping.get
                inner_changed = False
                for cur_def in copied_definitions.values():
                    if _fast_remap_in_place(cur_def, json_get, defs_get):
                        inner_changed = True
                if not inner_changed and _iter < 99:
                    return remapping
                new_defs_dict = {
                    defs_get(k, k): v for k, v in copied_definitions.items()
                }
                if _json_schemas_equal(prev_defs_dict, new_defs_dict):
                    return remapping
                prev_defs_dict = new_defs_dict
            else:
                new_definitions_schema = remapping.remap_json_schema(
                    {"$defs": copied_definitions}
                )
                if _json_schemas_equal(definitions_schema, new_definitions_schema):
                    return remapping
                definitions_schema = new_definitions_schema

        raise PydanticInvalidForJsonSchema(
            "Failed to simplify the JSON schema definitions"
        )


# TODO: remove when dropping support for Pydantic < v2.12.3
_Attrs = {
    "default": ...,
    "default_factory": None,
    "alias": None,
    "alias_priority": None,
    "validation_alias": None,
    "serialization_alias": None,
    "title": None,
    "field_title_generator": None,
    "description": None,
    "examples": None,
    "exclude": None,
    "exclude_if": None,
    "discriminator": None,
    "deprecated": None,
    "json_schema_extra": None,
    "frozen": None,
    "validate_default": None,
    "repr": True,
    "init": None,
    "init_var": None,
    "kw_only": None,
}


# TODO: remove when dropping support for Pydantic < v2.12.3
def asdict(field_info: FieldInfo) -> dict[str, Any]:
    attributes = {}
    for attr in _Attrs:
        value = getattr(field_info, attr, Undefined)
        if value is not Undefined:
            attributes[attr] = value
    return {
        "annotation": field_info.annotation,
        "metadata": field_info.metadata,
        "attributes": attributes,
    }


_DEFAULT_ASDICT: Any = asdict
_DEFAULT_COPY: Any = copy
_HAS_EXCLUDE_IF_SLOT: bool = "exclude_if" in FieldInfo.__slots__
_HAS_FINAL_SLOT: bool = "_final" in FieldInfo.__slots__
_PYDANTIC_FIELD_ATTRS: Any = getattr(_pydantic_fields, "_Attrs", None)
_CAN_FAST_FIELD_INFO_ATTRS: bool = not isinstance(
    _PYDANTIC_FIELD_ATTRS, dict
) or frozenset(_PYDANTIC_FIELD_ATTRS) <= frozenset(_Attrs)
_UNSUPPORTED_FIELD_ATTRIBUTE_WARNING: type[Warning] | None = None
if shared.PYDANTIC_VERSION_MINOR_TUPLE >= (2, 12):
    from pydantic.warnings import UnsupportedFieldAttributeWarning

    _UNSUPPORTED_FIELD_ATTRIBUTE_WARNING = UnsupportedFieldAttributeWarning

_ANNOTATED_ALIAS_TYPE: type[Any] = type(Annotated[int, 1])
_FIELD_INFO_SLOT_DESCRIPTORS: tuple[Any, ...] = tuple(
    getattr(FieldInfo, slot_name) for slot_name in FieldInfo.__slots__
)
_DEFAULT_FIELD_INFO_FROM_ANNOTATION: Any = FieldInfo.from_annotation
_DEFAULT_FIELD_INFO_CONSTRUCT_FUNC: Any = getattr(
    getattr(FieldInfo, "_construct", None), "__func__", None
)
_FIELD_INFO_VALID_ATTRS_SET_KEYS: frozenset[str] = frozenset(_Attrs) | {"annotation"}
_MODEL_METACLASS = type(BaseModel)
_ENUM_METACLASS = type(Enum)
_PLAIN_ORIGIN_METATYPES: frozenset[type[Any]] = frozenset(
    {type, _MODEL_METACLASS, _ENUM_METACLASS}
)
_FAST_FIELD_INFO_TYPES: frozenset[type[Any]] | None = None


def _get_fast_field_info_types() -> frozenset[type[Any]]:
    global _FAST_FIELD_INFO_TYPES
    if _FAST_FIELD_INFO_TYPES is None:
        from fastapi import params

        _FAST_FIELD_INFO_TYPES = frozenset(
            {
                FieldInfo,
                params.Param,
                params.Path,
                params.Query,
                params.Header,
                params.Cookie,
                params.Body,
                params.Form,
                params.File,
            }
        )
    return _FAST_FIELD_INFO_TYPES


_BARE_TYPE_ADAPTER_ATTR = "_fastapi_bare_type_adapter"
_bare_model_type_adapter_lock = threading.Lock()
_MODEL_CONTAINER_ADAPTER_MAXSIZE = 32
_DEFAULT_TYPE_ADAPTER: Any = TypeAdapter
_DEFAULT_FIELD: Any = Field


class _BareTypeAdapterCacheEntry:
    __slots__ = ("schema", "adapter", "containers")

    def __init__(
        self,
        schema: Any,
        adapter: TypeAdapter[Any] | None,
        containers: dict[Any, TypeAdapter[Any]] | None = None,
    ) -> None:
        self.schema = schema
        self.adapter = adapter
        self.containers = containers


def _has_user_bare_adapter_attr(model_cls: type[BaseModel]) -> bool:
    if _BARE_TYPE_ADAPTER_ATTR in getattr(model_cls, "__private_attributes__", ()):
        return True
    if _BARE_TYPE_ADAPTER_ATTR in getattr(model_cls, "model_fields", ()):
        return True
    for base in model_cls.__mro__:
        if _BARE_TYPE_ADAPTER_ATTR in base.__dict__ and not isinstance(
            base.__dict__[_BARE_TYPE_ADAPTER_ATTR], _BareTypeAdapterCacheEntry
        ):
            return True
    return False


_SCALAR_TYPE_ADAPTER_CACHE_MAXSIZE = 2048
_scalar_type_adapter_cache: OrderedDict[Any, TypeAdapter[Any]] = OrderedDict()
_scalar_type_adapter_lock = threading.Lock()
_NO_DEFAULT = object()
_MAX_CACHEABLE_ANNOTATION_DEPTH = 3

_CACHEABLE_SCALAR_TYPES = frozenset(
    {
        int,
        str,
        float,
        bool,
        bytes,
        type(None),
        UUID,
        Decimal,
        datetime,
        date,
        time,
        timedelta,
    }
)


def _typing_attr(name: str) -> Any:
    return getattr(typing, name)


_CACHEABLE_GENERIC_ALIAS_TYPES: frozenset[type[Any]] = frozenset(
    {
        types.GenericAlias,
        types.UnionType,
        type(_typing_attr("Union")[int, str]),
        type(_typing_attr("List")[int]),
        type(_typing_attr("Tuple")[()]),
    }
)
_UNCACHEABLE_CONFIG_KEYS = frozenset(
    {"defer_build", "schema_generator", "json_encoders"}
)
_CACHEABLE_CONFIG_KEYS: frozenset[str] = (
    frozenset(
        getattr(ConfigDict, "__optional_keys__", frozenset())
        | getattr(ConfigDict, "__required_keys__", frozenset())
    )
    - _UNCACHEABLE_CONFIG_KEYS
)


_ADAPTER_IGNORED_FIELD_ATTRS = frozenset(
    {"alias", "alias_priority", "validation_alias", "serialization_alias"}
)
_sample_pattern_meta = Field(pattern="x").metadata
_PYDANTIC_GENERAL_META_TYPE: type[Any] | None = (
    type(_sample_pattern_meta[0]) if _sample_pattern_meta else None
)
_MAX_CACHEABLE_FIELD_STR_LEN = 512


def _canonicalize_cacheable_primitive(value: Any) -> Any:
    value_type = type(value)
    if value_type is type(None):
        return (type(None), None)
    if (
        value_type is bool
        or value_type is int
        or value_type is str
        or value_type is bytes
    ):
        return (value_type, value)
    if value_type is float:
        if not math.isfinite(value):
            return None
        return (float, value, math.copysign(1.0, value) < 0.0)
    if value_type is Decimal:
        if not value.is_finite():
            return None
        return (Decimal, str(value))
    if value_type is UUID:
        return (UUID, value)
    # Deliberately reject datetime/time defaults (e.g. equal timestamps in
    # different timezones share hash() yet emit different JSON Schema default
    # strings), mutable values, and all subclasses.
    return None


def _canonicalize_cacheable_annotation(annotation: Any, depth: int = 0) -> Any:
    if depth > _MAX_CACHEABLE_ANNOTATION_DEPTH:
        return None
    if annotation is Any:
        return Any
    ann_type = type(annotation)
    if ann_type is type:
        if annotation in _CACHEABLE_SCALAR_TYPES:
            return annotation
        return None
    if ann_type is types.UnionType and depth < _MAX_CACHEABLE_ANNOTATION_DEPTH:
        union_args = annotation.__args__
        if len(union_args) == 2:
            a0, a1 = union_args
            if (
                type(a0) is type
                and a0 in _CACHEABLE_SCALAR_TYPES
                and type(a1) is type
                and a1 in _CACHEABLE_SCALAR_TYPES
            ):
                return ("union", union_args)
    if type(ann_type) is not type or ann_type not in _CACHEABLE_GENERIC_ALIAS_TYPES:
        return None
    origin = get_origin(annotation)
    if origin is None:
        return None
    args = get_args(annotation)
    if origin is Union or origin is UnionType:
        if not args:
            return None
        canon_args: list[Any] = []
        for arg in args:
            canon_arg = _canonicalize_cacheable_annotation(arg, depth + 1)
            if canon_arg is None:
                return None
            canon_args.append(canon_arg)
        return ("union", tuple(canon_args))
    if origin is list or origin is set or origin is frozenset:
        if len(args) != 1:
            return None
        canon_arg = _canonicalize_cacheable_annotation(args[0], depth + 1)
        if canon_arg is None:
            return None
        return (origin, canon_arg)
    if origin is dict:
        if len(args) != 2:
            return None
        canon_key = _canonicalize_cacheable_annotation(args[0], depth + 1)
        if canon_key is None:
            return None
        canon_val = _canonicalize_cacheable_annotation(args[1], depth + 1)
        if canon_val is None:
            return None
        return (dict, canon_key, canon_val)
    if origin is tuple:
        if len(args) == 1 and type(args[0]) is tuple and len(args[0]) == 0:
            return ("tuple_empty",)
        if not args:
            raw_args = getattr(annotation, "__args__", None)
            if type(raw_args) is tuple and len(raw_args) == 0:
                return ("tuple_empty",)
            return None
        if len(args) == 2 and args[1] is Ellipsis and args[0] is not Ellipsis:
            canon_arg = _canonicalize_cacheable_annotation(args[0], depth + 1)
            if canon_arg is None:
                return None
            return ("tuple_var", canon_arg)
        if any(arg is Ellipsis for arg in args):
            return None
        canon_elems: list[Any] = []
        for arg in args:
            canon_arg = _canonicalize_cacheable_annotation(arg, depth + 1)
            if canon_arg is None:
                return None
            canon_elems.append(canon_arg)
        return ("tuple_fixed", tuple(canon_elems))
    return None


def _canonicalize_cacheable_default(attributes: dict[str, Any]) -> Any:
    default_key: Any = _NO_DEFAULT
    desc_key: str | None = None
    title_key: str | None = None
    dep_key: bool | str | None = None
    for attr, value in attributes.items():
        if attr == "default":
            canon_default = _canonicalize_cacheable_primitive(value)
            if canon_default is None:
                return None
            default_key = canon_default
            continue
        if attr == "alias_priority":
            if value is not None and type(value) is not int:
                return None
            continue
        if attr in ("alias", "validation_alias", "serialization_alias"):
            if value is not None and type(value) is not str:
                return None
            continue
        if attr == "description":
            if value is None:
                continue
            if type(value) is not str or len(value) > _MAX_CACHEABLE_FIELD_STR_LEN:
                return None
            desc_key = value
            continue
        if attr == "title":
            if value is None:
                continue
            if type(value) is not str or len(value) > _MAX_CACHEABLE_FIELD_STR_LEN:
                return None
            title_key = value
            continue
        if attr == "deprecated":
            if value is None:
                continue
            if type(value) is bool:
                dep_key = value
                continue
            if type(value) is str and len(value) <= _MAX_CACHEABLE_FIELD_STR_LEN:
                dep_key = value
                continue
            return None
        if value is not _Attrs.get(attr):
            return None
    if desc_key is None and title_key is None and dep_key is None:
        return default_key
    return (default_key, desc_key, title_key, dep_key)


def _canonicalize_cacheable_metadata(
    metadata: Sequence[Any],
) -> tuple[Any, ...] | None:
    if not metadata:
        return ()
    canon_items: list[Any] = []
    for meta in metadata:
        meta_type = type(meta)
        if meta_type is Doc:
            continue
        if meta_type is Gt:
            val = _canonicalize_cacheable_primitive(meta.gt)
            if val is None:
                return None
            canon_items.append((Gt, val))
        elif meta_type is Ge:
            val = _canonicalize_cacheable_primitive(meta.ge)
            if val is None:
                return None
            canon_items.append((Ge, val))
        elif meta_type is Lt:
            val = _canonicalize_cacheable_primitive(meta.lt)
            if val is None:
                return None
            canon_items.append((Lt, val))
        elif meta_type is Le:
            val = _canonicalize_cacheable_primitive(meta.le)
            if val is None:
                return None
            canon_items.append((Le, val))
        elif meta_type is MultipleOf:
            val = _canonicalize_cacheable_primitive(meta.multiple_of)
            if val is None:
                return None
            canon_items.append((MultipleOf, val))
        elif meta_type is MinLen:
            if type(meta.min_length) is not int:
                return None
            canon_items.append((MinLen, meta.min_length))
        elif meta_type is MaxLen:
            if type(meta.max_length) is not int:
                return None
            canon_items.append((MaxLen, meta.max_length))
        elif meta_type is Strict:
            if type(meta.strict) is not bool:
                return None
            canon_items.append((Strict, meta.strict))
        elif meta_type is AllowInfNan:
            if type(meta.allow_inf_nan) is not bool:
                return None
            canon_items.append((AllowInfNan, meta.allow_inf_nan))
        elif meta_type is FailFast:
            if type(meta.fail_fast) is not bool:
                return None
            canon_items.append((FailFast, meta.fail_fast))
        elif (
            _PYDANTIC_GENERAL_META_TYPE is not None
            and meta_type is _PYDANTIC_GENERAL_META_TYPE
        ):
            meta_dict = getattr(meta, "__dict__", None)
            if type(meta_dict) is not dict:
                return None
            meta_pairs: list[tuple[str, Any]] = []
            for mk, mv in meta_dict.items():
                if type(mk) is not str:
                    return None
                if type(mv) is str and len(mv) > _MAX_CACHEABLE_FIELD_STR_LEN:
                    return None
                canon_mv = _canonicalize_cacheable_primitive(mv)
                if canon_mv is None:
                    return None
                meta_pairs.append((mk, canon_mv))
            canon_items.append((_PYDANTIC_GENERAL_META_TYPE, tuple(meta_pairs)))
        else:
            return None
    return tuple(canon_items)


def _canonicalize_cacheable_config(
    config: ConfigDict | None,
) -> tuple[tuple[str, Any], ...] | None:
    if config is None:
        return ()
    if type(config) is not dict:
        return None
    if not config:
        return ()
    canon_items: list[tuple[str, Any]] = []
    for key, value in config.items():
        if type(key) is not str or key not in _CACHEABLE_CONFIG_KEYS:
            return None
        canon_val = _canonicalize_cacheable_primitive(value)
        if canon_val is None:
            return None
        canon_items.append((key, canon_val))
    canon_items.sort(key=lambda pair: pair[0])
    return tuple(canon_items)


def _get_scalar_type_adapter_cache_key(
    *,
    config: ConfigDict | None,
    field_dict: dict[str, Any],
) -> tuple[Any, Any, tuple[Any, ...], tuple[tuple[str, Any], ...]] | None:
    canon_annotation = _canonicalize_cacheable_annotation(field_dict["annotation"])
    if canon_annotation is None:
        return None
    canon_default = _canonicalize_cacheable_default(field_dict["attributes"])
    if canon_default is None:
        return None
    canon_metadata = _canonicalize_cacheable_metadata(field_dict["metadata"])
    if canon_metadata is None:
        return None
    canon_config = _canonicalize_cacheable_config(config)
    if canon_config is None:
        return None
    return (canon_annotation, canon_default, canon_metadata, canon_config)


def _is_bare_field_attributes(attributes: dict[str, Any]) -> bool:
    for attr, value in attributes.items():
        if attr == "default":
            return False
        if attr == "alias_priority":
            if value is not None and type(value) is not int:
                return False
            continue
        if attr in ("alias", "validation_alias", "serialization_alias"):
            if value is not None and type(value) is not str:
                return False
            continue
        if value is not _Attrs.get(attr):
            return False
    return True


def _get_cacheable_base_model(
    *,
    config: ConfigDict | None,
    field_dict: dict[str, Any],
) -> tuple[type[BaseModel], dict[str, Any]] | None:
    if config is not None or field_dict["metadata"]:
        return None
    annotation = field_dict["annotation"]
    if (
        (
            not issubclass(annotation, BaseModel)
            if type(annotation) is _PYDANTIC_MODEL_METACLASS
            else not lenient_issubclass(annotation, BaseModel)
        )
        or annotation is BaseModel
        or annotation is RootModel
    ):
        return None
    generic_meta = getattr(annotation, "__pydantic_generic_metadata__", None)
    if generic_meta and generic_meta.get("parameters"):
        return None
    if getattr(annotation, "__pydantic_complete__", False) is not True:
        return None
    current_schema = getattr(annotation, "__pydantic_core_schema__", None)
    if not isinstance(current_schema, dict):
        return None
    if not _is_bare_field_attributes(field_dict["attributes"]):
        return None
    return annotation, current_schema


def _is_bare_non_default_field_info(field_info: FieldInfo) -> bool:
    undef: Any = Undefined
    if (
        (
            field_info.default_factory is not None
            and field_info.default_factory is not undef
        )
        or (field_info.title is not None and field_info.title is not undef)
        or (
            field_info.field_title_generator is not None
            and field_info.field_title_generator is not undef
        )
        or (field_info.description is not None and field_info.description is not undef)
        or (field_info.examples is not None and field_info.examples is not undef)
        or (field_info.exclude is not None and field_info.exclude is not undef)
        or (
            _HAS_EXCLUDE_IF_SLOT
            and field_info.exclude_if is not None
            and field_info.exclude_if is not undef
        )
        or (
            field_info.discriminator is not None
            and field_info.discriminator is not undef
        )
        or (field_info.deprecated is not None and field_info.deprecated is not undef)
        or (
            field_info.json_schema_extra is not None
            and field_info.json_schema_extra is not undef
        )
        or (field_info.frozen is not None and field_info.frozen is not undef)
        or (
            field_info.validate_default is not None
            and field_info.validate_default is not undef
        )
        or (field_info.repr is not True and field_info.repr is not undef)
        or (field_info.init is not None and field_info.init is not undef)
        or (field_info.init_var is not None and field_info.init_var is not undef)
        or (field_info.kw_only is not None and field_info.kw_only is not undef)
    ):
        return False
    ap = field_info.alias_priority
    if ap is not None and ap is not undef and type(ap) is not int:
        return False
    alias = field_info.alias
    if alias is not None and alias is not undef and type(alias) is not str:
        return False
    va = field_info.validation_alias
    if va is not None and va is not undef and type(va) is not str:
        return False
    sa = field_info.serialization_alias
    if sa is not None and sa is not undef and type(sa) is not str:
        return False
    return True


def _is_bare_field_info(field_info: FieldInfo) -> bool:
    undef: Any = Undefined
    if field_info.default is not undef:
        return False
    return _is_bare_non_default_field_info(field_info)


_PYDANTIC_MODEL_METACLASS = type(BaseModel)
_BARE_BUILTIN_SCALAR_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes}
)
# Bounded lock-free cache of at most ~30 built-in scalar / Optional[scalar] adapters
# (zero user types or objects, populated under _scalar_type_adapter_lock).
_bare_builtin_scalar_adapters: dict[tuple[Any, bool], TypeAdapter[Any]] = {}


def _validate_cacheable_inner_model(
    inner: Any,
) -> tuple[type[BaseModel], dict[str, Any]] | None:
    inner_type = type(inner)
    if inner_type is type or inner_type is types.UnionType:
        return None
    if (
        (
            not issubclass(inner, BaseModel)
            if inner_type is _PYDANTIC_MODEL_METACLASS
            else not lenient_issubclass(inner, BaseModel)
        )
        or inner is BaseModel
        or inner is RootModel
    ):
        return None
    generic_meta = getattr(inner, "__pydantic_generic_metadata__", None)
    if generic_meta and generic_meta.get("parameters"):
        return None
    if getattr(inner, "__pydantic_complete__", False) is not True:
        return None
    current_schema = getattr(inner, "__pydantic_core_schema__", None)
    if not isinstance(current_schema, dict):
        return None
    return inner, current_schema


def _get_cacheable_model_container_from_field_info(
    *,
    config: ConfigDict | None,
    field_info: FieldInfo,
) -> tuple[type[BaseModel], dict[str, Any], tuple[Any, ...], bool, Any] | None:
    if config is not None or field_info.metadata:
        return None
    annotation: Any = field_info.annotation
    ann_type = type(annotation)
    if (
        ann_type is type
        or type(ann_type) is not type
        or ann_type not in _CACHEABLE_GENERIC_ALIAS_TYPES
    ):
        return None
    undef: Any = Undefined
    default_val = field_info.default
    if default_val is undef:
        has_default_none = False
    elif default_val is None:
        has_default_none = True
    else:
        return None
    if not _is_bare_non_default_field_info(field_info):
        return None
    origin = get_origin(annotation)
    args = get_args(annotation)
    validated: tuple[type[BaseModel], dict[str, Any]] | None = None
    shape_key: tuple[Any, ...] | None = None
    if origin is list or origin is set or origin is frozenset:
        if len(args) == 1:
            validated = _validate_cacheable_inner_model(args[0])
            if validated is not None:
                shape_key = (origin,)
    elif origin is dict:
        if (
            len(args) == 2
            and type(args[0]) is type
            and args[0] in _CACHEABLE_SCALAR_TYPES
        ):
            validated = _validate_cacheable_inner_model(args[1])
            if validated is not None:
                shape_key = (dict, args[0])
    elif (origin is Union or origin is UnionType) and len(args) == 2:
        a0, a1 = args
        if a1 is type(None):
            validated = _validate_cacheable_inner_model(a0)
            if validated is not None:
                shape_key = ("union_model_none",)
            elif (
                type(type(a0)) is type
                and type(a0) in _CACHEABLE_GENERIC_ALIAS_TYPES
                and get_origin(a0) is list
            ):
                sub_args = get_args(a0)
                if len(sub_args) == 1:
                    validated = _validate_cacheable_inner_model(sub_args[0])
                    if validated is not None:
                        shape_key = ("union_list_none",)
        elif a0 is type(None):
            validated = _validate_cacheable_inner_model(a1)
            if validated is not None:
                shape_key = ("union_none_model",)
            elif (
                type(type(a1)) is type
                and type(a1) in _CACHEABLE_GENERIC_ALIAS_TYPES
                and get_origin(a1) is list
            ):
                sub_args = get_args(a1)
                if len(sub_args) == 1:
                    validated = _validate_cacheable_inner_model(sub_args[0])
                    if validated is not None:
                        shape_key = ("union_none_list",)
    if validated is None or shape_key is None:
        return None
    model_cls, current_schema = validated
    return (
        model_cls,
        current_schema,
        (*shape_key, has_default_none),
        has_default_none,
        annotation,
    )


def _get_cacheable_base_model_from_field_info(
    *,
    config: ConfigDict | None,
    field_info: FieldInfo,
) -> tuple[type[BaseModel], dict[str, Any]] | None:
    if config is not None or field_info.metadata:
        return None
    annotation: Any = field_info.annotation
    ann_type = type(annotation)
    if ann_type is type or ann_type is types.UnionType:
        return None
    if (
        (
            not issubclass(annotation, BaseModel)
            if ann_type is _PYDANTIC_MODEL_METACLASS
            else not lenient_issubclass(annotation, BaseModel)
        )
        or annotation is BaseModel
        or annotation is RootModel
    ):
        return None
    generic_meta = getattr(annotation, "__pydantic_generic_metadata__", None)
    if generic_meta and generic_meta.get("parameters"):
        return None
    if getattr(annotation, "__pydantic_complete__", False) is not True:
        return None
    current_schema = getattr(annotation, "__pydantic_core_schema__", None)
    if not isinstance(current_schema, dict):
        return None
    if not _is_bare_field_info(field_info):
        return None
    return annotation, current_schema


def _canonicalize_cacheable_default_from_field_info(field_info: FieldInfo) -> Any:
    undef: Any = Undefined
    if (
        (
            field_info.default_factory is not None
            and field_info.default_factory is not undef
        )
        or (
            field_info.field_title_generator is not None
            and field_info.field_title_generator is not undef
        )
        or (field_info.examples is not None and field_info.examples is not undef)
        or (field_info.exclude is not None and field_info.exclude is not undef)
        or (
            _HAS_EXCLUDE_IF_SLOT
            and field_info.exclude_if is not None
            and field_info.exclude_if is not undef
        )
        or (
            field_info.discriminator is not None
            and field_info.discriminator is not undef
        )
        or (
            field_info.json_schema_extra is not None
            and field_info.json_schema_extra is not undef
        )
        or (field_info.frozen is not None and field_info.frozen is not undef)
        or (
            field_info.validate_default is not None
            and field_info.validate_default is not undef
        )
        or (field_info.repr is not True and field_info.repr is not undef)
        or (field_info.init is not None and field_info.init is not undef)
        or (field_info.init_var is not None and field_info.init_var is not undef)
        or (field_info.kw_only is not None and field_info.kw_only is not undef)
    ):
        return None
    ap = field_info.alias_priority
    if ap is not None and ap is not undef and type(ap) is not int:
        return None
    alias = field_info.alias
    if alias is not None and alias is not undef and type(alias) is not str:
        return None
    va = field_info.validation_alias
    if va is not None and va is not undef and type(va) is not str:
        return None
    sa = field_info.serialization_alias
    if sa is not None and sa is not undef and type(sa) is not str:
        return None

    default_val = field_info.default
    if default_val is undef:
        default_key: Any = _NO_DEFAULT
    else:
        default_key = _canonicalize_cacheable_primitive(default_val)
        if default_key is None:
            return None

    desc_val = field_info.description
    if desc_val is None or desc_val is undef:
        desc_key: str | None = None
    elif type(desc_val) is str and len(desc_val) <= _MAX_CACHEABLE_FIELD_STR_LEN:
        desc_key = desc_val
    else:
        return None

    title_val = field_info.title
    if title_val is None or title_val is undef:
        title_key: str | None = None
    elif type(title_val) is str and len(title_val) <= _MAX_CACHEABLE_FIELD_STR_LEN:
        title_key = title_val
    else:
        return None

    dep_val = field_info.deprecated
    if dep_val is None or dep_val is undef:
        dep_key: bool | str | None = None
    elif type(dep_val) is bool:
        dep_key = dep_val
    elif type(dep_val) is str and len(dep_val) <= _MAX_CACHEABLE_FIELD_STR_LEN:
        dep_key = dep_val
    else:
        return None

    if desc_key is None and title_key is None and dep_key is None:
        return default_key
    return (default_key, desc_key, title_key, dep_key)


def _get_scalar_type_adapter_cache_key_from_field_info(
    *,
    config: ConfigDict | None,
    field_info: FieldInfo,
) -> tuple[Any, Any, tuple[Any, ...], tuple[tuple[str, Any], ...]] | None:
    canon_annotation = _canonicalize_cacheable_annotation(field_info.annotation)
    if canon_annotation is None:
        return None
    canon_default = _canonicalize_cacheable_default_from_field_info(field_info)
    if canon_default is None:
        return None
    canon_metadata = _canonicalize_cacheable_metadata(field_info.metadata)
    if canon_metadata is None:
        return None
    canon_config = _canonicalize_cacheable_config(config)
    if canon_config is None:
        return None
    return (canon_annotation, canon_default, canon_metadata, canon_config)


@dataclass
class ModelField:
    field_info: FieldInfo
    name: str
    mode: Literal["validation", "serialization"] = "validation"
    config: ConfigDict | None = None
    _param_meta: Any = dataclass_field(
        default=None, init=False, repr=False, compare=False
    )

    @property
    def alias(self) -> str:
        a = self.field_info.alias
        return a if a is not None else self.name

    @property
    def validation_alias(self) -> str | None:
        va = self.field_info.validation_alias
        if isinstance(va, str) and va:
            return va
        return None

    @property
    def serialization_alias(self) -> str | None:
        sa = self.field_info.serialization_alias
        return sa or None

    @property
    def default(self) -> Any:
        return self.get_default()

    def __post_init__(self) -> None:
        # TODO: remove after setting the min Pydantic to v2.12.3
        # that adds asdict(), and use self.field_info.asdict() instead
        self._type_adapter: TypeAdapter[Any]
        field_info = self.field_info
        use_direct_field_info = (
            _CAN_FAST_FIELD_INFO_ATTRS
            and asdict is _DEFAULT_ASDICT
            and type(field_info) in _get_fast_field_info_types()
        )
        ann: Any = field_info.annotation
        ann_type = type(ann)
        bare_scalar_fast_key: tuple[Any, bool] | None = None
        if (
            use_direct_field_info
            and self.config is None
            and not field_info.metadata
            and TypeAdapter is _DEFAULT_TYPE_ADAPTER
            and Field is _DEFAULT_FIELD
        ):
            if ann_type is type:
                is_builtin_scalar_ann = ann in _BARE_BUILTIN_SCALAR_TYPES
            elif ann_type is types.UnionType and len(ann.__args__) == 2:
                a0, a1 = ann.__args__
                is_builtin_scalar_ann = (
                    a1 is type(None)
                    and type(a0) is type
                    and a0 in _BARE_BUILTIN_SCALAR_TYPES
                ) or (
                    a0 is type(None)
                    and type(a1) is type
                    and a1 in _BARE_BUILTIN_SCALAR_TYPES
                )
            else:
                is_builtin_scalar_ann = False
            if is_builtin_scalar_ann:
                def_val = field_info.default
                if (
                    def_val is Undefined or def_val is None
                ) and _is_bare_non_default_field_info(field_info):
                    bare_scalar_fast_key = (
                        ann if ann_type is type else ann.__args__,
                        def_val is None,
                    )
                    fast_hit = _bare_builtin_scalar_adapters.get(bare_scalar_fast_key)
                    if fast_hit is not None:
                        self._type_adapter = fast_hit
                        return
        field_dict: dict[str, Any] | None = None
        if use_direct_field_info:
            if ann_type is type or ann_type is types.UnionType:
                cacheable = None
            else:
                cacheable = _get_cacheable_base_model_from_field_info(
                    config=self.config,
                    field_info=field_info,
                )
        else:
            field_dict = asdict(field_info)
            cacheable = _get_cacheable_base_model(
                config=self.config,
                field_dict=field_dict,
            )
        if cacheable is not None:
            model_cls, current_schema = cacheable
            cached = model_cls.__dict__.get(_BARE_TYPE_ADAPTER_ATTR)
            if (
                isinstance(cached, _BareTypeAdapterCacheEntry)
                and cached.schema is current_schema
                and cached.adapter is not None
            ):
                self._type_adapter = cached.adapter
                return
        if (
            cacheable is not None
            or TypeAdapter is not _DEFAULT_TYPE_ADAPTER
            or Field is not _DEFAULT_FIELD
        ):
            scalar_cache_key = None
        elif use_direct_field_info:
            scalar_cache_key = _get_scalar_type_adapter_cache_key_from_field_info(
                config=self.config,
                field_info=field_info,
            )
        else:
            assert field_dict is not None
            scalar_cache_key = _get_scalar_type_adapter_cache_key(
                config=self.config,
                field_dict=field_dict,
            )
        if scalar_cache_key is not None:
            with _scalar_type_adapter_lock:
                cached_scalar = _scalar_type_adapter_cache.get(scalar_cache_key)
                if cached_scalar is not None:
                    _scalar_type_adapter_cache.move_to_end(scalar_cache_key)
                    if bare_scalar_fast_key is not None:
                        _bare_builtin_scalar_adapters[bare_scalar_fast_key] = (
                            cached_scalar
                        )
                    self._type_adapter = cached_scalar
                    return
        container_cacheable: (
            tuple[type[BaseModel], dict[str, Any], tuple[Any, ...], bool, Any] | None
        ) = None
        if (
            cacheable is None
            and scalar_cache_key is None
            and use_direct_field_info
            and TypeAdapter is _DEFAULT_TYPE_ADAPTER
            and Field is _DEFAULT_FIELD
        ):
            container_cacheable = _get_cacheable_model_container_from_field_info(
                config=self.config,
                field_info=field_info,
            )
            if container_cacheable is not None:
                c_model_cls, c_schema, c_key, _, _ = container_cacheable
                with _bare_model_type_adapter_lock:
                    c_entry = c_model_cls.__dict__.get(_BARE_TYPE_ADAPTER_ATTR)
                    if (
                        isinstance(c_entry, _BareTypeAdapterCacheEntry)
                        and c_entry.schema is c_schema
                        and c_entry.containers is not None
                    ):
                        c_hit = c_entry.containers.get(c_key)
                        if c_hit is not None:
                            self._type_adapter = c_hit
                            return
        with warnings.catch_warnings():
            # Pydantic >= 2.12.0 warns about field specific metadata that is unused
            # (e.g. `TypeAdapter(Annotated[int, Field(alias='b')])`). In some cases, we
            # end up building the type adapter from a model field annotation so we
            # need to ignore the warning:
            if (
                shared.PYDANTIC_VERSION_MINOR_TUPLE >= (2, 12)
                and _UNSUPPORTED_FIELD_ATTRIBUTE_WARNING is not None
            ):
                warnings.simplefilter(
                    "ignore", category=_UNSUPPORTED_FIELD_ATTRIBUTE_WARNING
                )
            if cacheable is not None:
                self._type_adapter = TypeAdapter(cacheable[0])
            elif container_cacheable is not None:
                _, _, _, c_has_default_none, c_ann = container_cacheable
                if c_has_default_none:
                    annotated_form: Any = Annotated
                    self._type_adapter = TypeAdapter(
                        annotated_form[c_ann, Field(default=None)]
                    )
                else:
                    self._type_adapter = TypeAdapter(c_ann)
            else:
                if field_dict is None:
                    field_dict = asdict(field_info)
                adapter_attrs = {
                    k: v
                    for k, v in field_dict["attributes"].items()
                    if k not in _ADAPTER_IGNORED_FIELD_ATTRS
                }
                adapter_metadata = (
                    tuple(m for m in field_dict["metadata"] if type(m) is not Doc)
                    if scalar_cache_key is not None
                    else field_dict["metadata"]
                )
                annotated_args = (
                    field_dict["annotation"],
                    *adapter_metadata,
                    # this FieldInfo needs to be created again so that it doesn't include
                    # the old field info metadata and only the rest of the attributes
                    Field(**adapter_attrs),
                )
                adapter_config = (
                    (self.config.copy() if self.config else None)
                    if scalar_cache_key is not None
                    else self.config
                )
                self._type_adapter = TypeAdapter(
                    cast(Any, Annotated[annotated_args]),  # ty: ignore[invalid-type-form]
                    config=adapter_config,
                )
        if cacheable is not None:
            model_cls, current_schema = cacheable
            with _bare_model_type_adapter_lock:
                if (
                    not _has_user_bare_adapter_attr(model_cls)
                    and getattr(model_cls, "__pydantic_core_schema__", None)
                    is current_schema
                ):
                    existing = model_cls.__dict__.get(_BARE_TYPE_ADAPTER_ATTR)
                    if (
                        isinstance(existing, _BareTypeAdapterCacheEntry)
                        and existing.schema is current_schema
                    ):
                        if existing.adapter is not None:
                            self._type_adapter = existing.adapter
                        else:
                            existing.adapter = self._type_adapter
                    else:
                        try:
                            type.__setattr__(
                                model_cls,
                                _BARE_TYPE_ADAPTER_ATTR,
                                _BareTypeAdapterCacheEntry(
                                    current_schema, self._type_adapter
                                ),
                            )
                        except (TypeError, AttributeError):
                            pass
        elif (
            container_cacheable is not None
            and getattr(self._type_adapter, "pydantic_complete", False) is True
        ):
            c_model_cls, c_schema, c_key, _, _ = container_cacheable
            with _bare_model_type_adapter_lock:
                if (
                    not _has_user_bare_adapter_attr(c_model_cls)
                    and getattr(c_model_cls, "__pydantic_core_schema__", None)
                    is c_schema
                ):
                    existing = c_model_cls.__dict__.get(_BARE_TYPE_ADAPTER_ATTR)
                    if (
                        isinstance(existing, _BareTypeAdapterCacheEntry)
                        and existing.schema is c_schema
                    ):
                        if existing.containers is None:
                            existing.containers = {c_key: self._type_adapter}
                        elif c_key in existing.containers:
                            self._type_adapter = existing.containers[c_key]
                        elif (
                            len(existing.containers) < _MODEL_CONTAINER_ADAPTER_MAXSIZE
                        ):
                            existing.containers[c_key] = self._type_adapter
                    else:
                        try:
                            type.__setattr__(
                                c_model_cls,
                                _BARE_TYPE_ADAPTER_ATTR,
                                _BareTypeAdapterCacheEntry(
                                    c_schema, None, {c_key: self._type_adapter}
                                ),
                            )
                        except (TypeError, AttributeError):
                            pass
        elif (
            scalar_cache_key is not None
            and getattr(self._type_adapter, "pydantic_complete", False) is True
        ):
            with _scalar_type_adapter_lock:
                existing_scalar = _scalar_type_adapter_cache.get(scalar_cache_key)
                if existing_scalar is not None:
                    _scalar_type_adapter_cache.move_to_end(scalar_cache_key)
                    self._type_adapter = existing_scalar
                else:
                    _scalar_type_adapter_cache[scalar_cache_key] = self._type_adapter
                    if (
                        len(_scalar_type_adapter_cache)
                        > _SCALAR_TYPE_ADAPTER_CACHE_MAXSIZE
                    ):
                        _scalar_type_adapter_cache.popitem(last=False)
                if bare_scalar_fast_key is not None:
                    _bare_builtin_scalar_adapters[bare_scalar_fast_key] = (
                        self._type_adapter
                    )

    def get_default(self) -> Any:
        if self.field_info.is_required():
            return Undefined
        return self.field_info.get_default(call_default_factory=True)

    def validate(
        self,
        value: Any,
        values: dict[str, Any] = {},  # noqa: B006
        *,
        loc: tuple[int | str, ...] = (),
    ) -> tuple[Any, list[dict[str, Any]]]:
        try:
            return (
                self._type_adapter.validate_python(value, from_attributes=True),
                [],
            )
        except ValidationError as exc:
            return None, _regenerate_error_with_loc(
                errors=exc.errors(include_url=False), loc_prefix=loc
            )

    def serialize(
        self,
        value: Any,
        *,
        mode: Literal["json", "python"] = "json",
        include: IncEx | None = None,
        exclude: IncEx | None = None,
        by_alias: bool = True,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
    ) -> Any:
        # What calls this code passes a value that already called
        # self._type_adapter.validate_python(value)
        return self._type_adapter.dump_python(
            value,
            mode=mode,
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            exclude_none=exclude_none,
        )

    def serialize_json(
        self,
        value: Any,
        *,
        include: IncEx | None = None,
        exclude: IncEx | None = None,
        by_alias: bool = True,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
    ) -> bytes:
        # What calls this code passes a value that already called
        # self._type_adapter.validate_python(value)
        # This uses Pydantic's dump_json() which serializes directly to JSON
        # bytes in one pass (via Rust), avoiding the intermediate Python dict
        # step of dump_python(mode="json") + json.dumps().
        return self._type_adapter.dump_json(
            value,
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            exclude_none=exclude_none,
        )

    def __hash__(self) -> int:
        # Each ModelField is unique for our purposes, to allow making a dict from
        # ModelField to its JSON Schema.
        return id(self)


def _annotation_field_exclude_state(annotation: Any) -> bool | None:
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        exclude = _annotation_field_exclude_state(args[0]) if args else None
        for meta in args[1:]:
            if isinstance(meta, FieldInfo) and meta.exclude is not None:
                exclude = meta.exclude
        return exclude
    if origin in (Required, NotRequired, ReadOnly):
        args = get_args(annotation)
        return _annotation_field_exclude_state(args[0]) if args else None
    return None


def _annotation_has_computed_fields(annotation: Any, *, known_types: set[Any]) -> bool:
    if is_typealiastype(annotation):
        if annotation in known_types:
            return False
        known_types.add(annotation)
        return _annotation_has_computed_fields(
            annotation.__value__, known_types=known_types
        )
    if lenient_issubclass(annotation, BaseModel):
        if annotation in known_types:
            return False
        known_types.add(annotation)
        if annotation.model_computed_fields:
            return True
        is_root_model = bool(getattr(annotation, "__pydantic_root_model__", False))
        return any(
            _annotation_has_computed_fields(
                field_info.annotation, known_types=known_types
            )
            for field_info in annotation.model_fields.values()
            if is_root_model or not field_info.exclude
        )
    if isinstance(annotation, type) and is_dataclass(annotation):
        if annotation in known_types:
            return False
        known_types.add(annotation)
        pydantic_decorators = annotation.__dict__.get("__pydantic_decorators__")
        if pydantic_decorators is not None and pydantic_decorators.computed_fields:
            return True
        pydantic_fields = annotation.__dict__.get("__pydantic_fields__")
        if pydantic_fields is not None:
            return any(
                _annotation_has_computed_fields(
                    field_info.annotation, known_types=known_types
                )
                for field_info in pydantic_fields.values()
                if not field_info.exclude
            )
        for base in annotation.__mro__:
            base_decorators = base.__dict__.get("__pydantic_decorators__")
            if base_decorators is not None and base_decorators.computed_fields:
                return True
            for attr_value in base.__dict__.values():
                if isinstance(
                    getattr(attr_value, "decorator_info", None), ComputedFieldInfo
                ):
                    return True
        for dc_field in dataclass_fields(annotation):
            field_exclude = _annotation_field_exclude_state(dc_field.type)
            if (
                isinstance(dc_field.default, FieldInfo)
                and dc_field.default.exclude is not None
            ):
                field_exclude = dc_field.default.exclude
            if field_exclude:
                continue
            if _annotation_has_computed_fields(dc_field.type, known_types=known_types):
                return True
        return False
    if is_typeddict(annotation):
        if annotation in known_types:
            return False
        known_types.add(annotation)
        return any(
            _annotation_has_computed_fields(field_type, known_types=known_types)
            for field_type in getattr(annotation, "__annotations__", {}).values()
            if not _annotation_field_exclude_state(field_type)
        )
    origin = get_origin(annotation)
    if origin is not None and (
        is_typealiastype(origin)
        or is_typeddict(origin)
        or (isinstance(origin, type) and is_dataclass(origin))
    ):
        if _annotation_has_computed_fields(origin, known_types=known_types):
            return True
    return any(
        _annotation_has_computed_fields(arg, known_types=known_types)
        for arg in get_args(annotation)
    )


_NON_SCHEMA_CORE_KEYS = frozenset(
    {
        "metadata",
        "default",
        "expected",
        "custom_error_context",
        "config",
        "function",
        "validation_alias",
        "discriminator",
        "include",
        "exclude",
        "json_schema_input_schema",
        "python_schema",
        "serialization",
    }
)
_NO_SERIALIZATION_OVERRIDE = object()


def _get_serialization_override_schema(schema: dict[str, Any]) -> Any:
    ser_schema = schema.get("serialization")
    if not isinstance(ser_schema, dict):
        return _NO_SERIALIZATION_OVERRIDE
    ser_type = ser_schema.get("type")
    if ser_type in ("function-plain", "function-wrap"):
        return_schema = ser_schema.get("return_schema")
        if return_schema is not None:
            return return_schema
    elif ser_type in ("format", "to-string"):
        return None
    elif ser_type == "model" and "schema" in ser_schema:
        return ser_schema["schema"]
    return _NO_SERIALIZATION_OVERRIDE


def _typed_dict_mro_for_bases(bases: tuple[type[Any], ...]) -> tuple[type[Any], ...]:
    seqs = [deque(_typed_dict_mro(base)) for base in bases] + [deque(bases)]
    result: list[type[Any]] = []
    while True:
        non_empty = [seq for seq in seqs if seq]
        if not non_empty:
            return tuple(result)
        candidate: type[Any] | None = None
        for seq in non_empty:
            candidate = seq[0]
            if any(candidate in islice(other, 1, None) for other in non_empty):
                candidate = None
            else:
                break
        if candidate is None:
            return tuple(result)
        result.append(candidate)
        for seq in non_empty:
            if seq[0] == candidate:
                seq.popleft()


def _typed_dict_mro(tp: type[Any]) -> tuple[type[Any], ...]:
    if not is_typeddict(tp):
        try:
            return tp.__mro__
        except AttributeError:
            pass
    raw_bases = (
        getattr(tp, "__orig_bases__", ())
        if is_typeddict(tp)
        else getattr(tp, "__bases__", ())
    )
    bases = tuple(base for base in raw_bases if isinstance(base, type))
    return (tp,) + _typed_dict_mro_for_bases(bases)


def _get_typed_dict_config(cls: Any) -> dict[str, Any] | None:
    if not isinstance(cls, type):
        return None
    for base in _typed_dict_mro(cls):
        if "__pydantic_config__" in base.__dict__:
            config = base.__dict__["__pydantic_config__"]
            return config if isinstance(config, dict) else None
    return None


def _get_schema_mode_override(
    schema_type: Any,
    schema: dict[str, Any],
    *,
    base_mode: Literal["validation", "serialization"],
    current_mode: Literal["validation", "serialization"],
) -> Literal["validation", "serialization"]:
    cls = schema.get("cls")
    config: Any = None
    if schema_type == "model":
        config = getattr(cls, "model_config", None)
    elif schema_type == "dataclass":
        config = getattr(cls, "__pydantic_config__", None)
    elif schema_type == "typed-dict":
        config = _get_typed_dict_config(cls)
    else:
        return current_mode
    if not isinstance(config, dict):
        return current_mode
    mode_override = config.get("json_schema_mode_override")
    if mode_override == "validation":
        return "validation"
    if mode_override == "serialization":
        return "serialization"
    return base_mode


def _get_definitions_reachability(
    schema: DefinitionsSchema,
    base_mode: Literal["validation", "serialization"],
) -> tuple[dict[str, Any], set[str], set[str]]:
    definitions = schema["definitions"]
    defs_by_ref = {
        ref: definition
        for definition in definitions
        if isinstance(definition, dict)
        and isinstance((ref := definition.get("ref")), str)
    }
    reachable_ser: set[str] = set()
    reachable_val: set[str] = set()
    if defs_by_ref:
        _collect_reachable_core_refs(
            schema["schema"],
            defs_by_ref,
            reachable_ser=reachable_ser,
            reachable_val=reachable_val,
            seen=set(),
            base_mode=base_mode,
            current_mode=base_mode,
        )
    return defs_by_ref, reachable_ser, reachable_val


_DEFAULT_BASE_MODEL_JSON_SCHEMA: Any = getattr(
    BaseModel.__get_pydantic_json_schema__,
    "__func__",
    BaseModel.__get_pydantic_json_schema__,
)


def _has_custom_js_functions(schema: dict[str, Any]) -> bool:
    metadata = schema.get("metadata")
    if not isinstance(metadata, dict):
        return False
    if metadata.get("pydantic_js_annotation_functions"):
        return True
    js_functions = metadata.get("pydantic_js_functions")
    if js_functions:
        for fn in js_functions:
            if getattr(fn, "__func__", fn) is not _DEFAULT_BASE_MODEL_JSON_SCHEMA:
                return True
    return False


def _collect_reachable_core_refs(
    schema: Any,
    defs_by_ref: dict[str, Any],
    *,
    reachable_ser: set[str],
    reachable_val: set[str],
    seen: set[
        tuple[
            int,
            Literal["validation", "serialization"],
            Literal["validation", "serialization"],
        ]
    ],
    base_mode: Literal["validation", "serialization"],
    current_mode: Literal["validation", "serialization"],
    populated_val_ref_modes: dict[str, Literal["validation", "serialization"]]
    | None = None,
) -> None:
    if isinstance(schema, dict):
        state_key = (id(schema), base_mode, current_mode)
        if state_key in seen:
            return
        seen.add(state_key)
        if populated_val_ref_modes is not None:
            if _has_custom_js_functions(schema):
                return
            if current_mode == "validation" and isinstance(
                (node_ref := schema.get("ref")), str
            ):
                if node_ref in populated_val_ref_modes:
                    return
                populated_val_ref_modes[node_ref] = base_mode
        if current_mode == "serialization":
            if schema.get("serialization_exclude"):
                return
            ser_override = _get_serialization_override_schema(schema)
            if ser_override is not _NO_SERIALIZATION_OVERRIDE:
                if ser_override is not None:
                    _collect_reachable_core_refs(
                        ser_override,
                        defs_by_ref,
                        reachable_ser=reachable_ser,
                        reachable_val=reachable_val,
                        seen=seen,
                        base_mode=base_mode,
                        current_mode=current_mode,
                        populated_val_ref_modes=populated_val_ref_modes,
                    )
                return
        schema_type = schema.get("type")
        if schema_type == "definition-ref":
            schema_ref = schema.get("schema_ref")
            if isinstance(schema_ref, str):
                if current_mode == "serialization":
                    reachable_ser.add(schema_ref)
                else:
                    reachable_val.add(schema_ref)
                target = defs_by_ref.get(schema_ref)
                if target is not None:
                    _collect_reachable_core_refs(
                        target,
                        defs_by_ref,
                        reachable_ser=reachable_ser,
                        reachable_val=reachable_val,
                        seen=seen,
                        base_mode=current_mode,
                        current_mode=current_mode,
                        populated_val_ref_modes=populated_val_ref_modes,
                    )
            return
        if schema_type == "definitions":
            nested_defs = schema.get("definitions")
            merged_defs = defs_by_ref
            if isinstance(nested_defs, list):
                nested_map = {
                    ref: definition
                    for definition in nested_defs
                    if isinstance(definition, dict)
                    and isinstance((ref := definition.get("ref")), str)
                }
                if nested_map:
                    merged_defs = {**defs_by_ref, **nested_map}
                if populated_val_ref_modes is not None and nested_map:
                    _, def_reachable_ser, def_reachable_val = (
                        _get_definitions_reachability(
                            cast(DefinitionsSchema, schema), current_mode
                        )
                    )
                    keep_refs = (
                        def_reachable_ser
                        if current_mode == "serialization"
                        else def_reachable_val
                    )
                    for definition in nested_defs:
                        if (
                            isinstance(definition, dict)
                            and isinstance((def_ref := definition.get("ref")), str)
                            and def_ref in keep_refs
                        ):
                            _collect_reachable_core_refs(
                                definition,
                                merged_defs,
                                reachable_ser=reachable_ser,
                                reachable_val=reachable_val,
                                seen=seen,
                                base_mode=current_mode,
                                current_mode=current_mode,
                                populated_val_ref_modes=populated_val_ref_modes,
                            )
            _collect_reachable_core_refs(
                schema.get("schema"),
                merged_defs,
                reachable_ser=reachable_ser,
                reachable_val=reachable_val,
                seen=seen,
                base_mode=base_mode,
                current_mode=current_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )
            return
        if schema_type == "chain":
            steps = schema.get("steps")
            if isinstance(steps, list) and steps:
                step = steps[0] if current_mode == "validation" else steps[-1]
                _collect_reachable_core_refs(
                    step,
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
            return
        if schema_type == "lax-or-strict":
            branch = (
                schema.get("strict_schema")
                if schema.get("strict", False)
                else schema.get("lax_schema")
            )
            _collect_reachable_core_refs(
                branch,
                defs_by_ref,
                reachable_ser=reachable_ser,
                reachable_val=reachable_val,
                seen=seen,
                base_mode=base_mode,
                current_mode=current_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )
            return
        if schema_type == "json-or-python":
            _collect_reachable_core_refs(
                schema.get("json_schema"),
                defs_by_ref,
                reachable_ser=reachable_ser,
                reachable_val=reachable_val,
                seen=seen,
                base_mode=base_mode,
                current_mode=current_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )
            return
        if schema_type in ("function-before", "function-wrap", "function-plain"):
            if current_mode == "validation" and (
                input_schema := schema.get("json_schema_input_schema")
            ):
                _collect_reachable_core_refs(
                    input_schema,
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
            elif schema_type != "function-plain":
                _collect_reachable_core_refs(
                    schema.get("schema"),
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
            return
        if schema_type in ("model", "dataclass"):
            child_mode = _get_schema_mode_override(
                schema_type,
                schema,
                base_mode=base_mode,
                current_mode=current_mode,
            )
            _collect_reachable_core_refs(
                schema.get("schema"),
                defs_by_ref,
                reachable_ser=reachable_ser,
                reachable_val=reachable_val,
                seen=seen,
                base_mode=base_mode,
                current_mode=child_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )
            return
        if schema_type == "typed-dict":
            child_mode = _get_schema_mode_override(
                schema_type,
                schema,
                base_mode=base_mode,
                current_mode=current_mode,
            )
            fields = schema.get("fields")
            if isinstance(fields, dict):
                for field_schema in fields.values():
                    if isinstance(field_schema, dict):
                        if current_mode == "serialization" and field_schema.get(
                            "serialization_exclude"
                        ):
                            continue
                        _collect_reachable_core_refs(
                            field_schema.get("schema"),
                            defs_by_ref,
                            reachable_ser=reachable_ser,
                            reachable_val=reachable_val,
                            seen=seen,
                            base_mode=base_mode,
                            current_mode=child_mode,
                            populated_val_ref_modes=populated_val_ref_modes,
                        )
            if current_mode == "serialization":
                computed_fields = schema.get("computed_fields")
                if isinstance(computed_fields, list):
                    for cf in computed_fields:
                        if isinstance(cf, dict):
                            _collect_reachable_core_refs(
                                cf.get("return_schema"),
                                defs_by_ref,
                                reachable_ser=reachable_ser,
                                reachable_val=reachable_val,
                                seen=seen,
                                base_mode=base_mode,
                                current_mode=child_mode,
                                populated_val_ref_modes=populated_val_ref_modes,
                            )
            extras_schema = schema.get("extras_schema")
            if extras_schema is not None:
                _collect_reachable_core_refs(
                    extras_schema,
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
            return
        if schema_type == "model-fields":
            fields = schema.get("fields")
            if isinstance(fields, dict):
                for field_schema in fields.values():
                    if isinstance(field_schema, dict):
                        if current_mode == "serialization" and field_schema.get(
                            "serialization_exclude"
                        ):
                            continue
                        _collect_reachable_core_refs(
                            field_schema.get("schema"),
                            defs_by_ref,
                            reachable_ser=reachable_ser,
                            reachable_val=reachable_val,
                            seen=seen,
                            base_mode=base_mode,
                            current_mode=current_mode,
                            populated_val_ref_modes=populated_val_ref_modes,
                        )
            if current_mode == "serialization":
                computed_fields = schema.get("computed_fields")
                if isinstance(computed_fields, list):
                    for cf in computed_fields:
                        if isinstance(cf, dict):
                            _collect_reachable_core_refs(
                                cf.get("return_schema"),
                                defs_by_ref,
                                reachable_ser=reachable_ser,
                                reachable_val=reachable_val,
                                seen=seen,
                                base_mode=base_mode,
                                current_mode=current_mode,
                                populated_val_ref_modes=populated_val_ref_modes,
                            )
            extras_schema = schema.get("extras_schema")
            if extras_schema is not None:
                _collect_reachable_core_refs(
                    extras_schema,
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
            return
        if schema_type == "dataclass-args":
            dc_fields = schema.get("fields")
            if isinstance(dc_fields, list):
                for field_schema in dc_fields:
                    if isinstance(field_schema, dict):
                        if current_mode == "serialization" and field_schema.get(
                            "serialization_exclude"
                        ):
                            continue
                        _collect_reachable_core_refs(
                            field_schema.get("schema"),
                            defs_by_ref,
                            reachable_ser=reachable_ser,
                            reachable_val=reachable_val,
                            seen=seen,
                            base_mode=base_mode,
                            current_mode=current_mode,
                            populated_val_ref_modes=populated_val_ref_modes,
                        )
            if current_mode == "serialization":
                computed_fields = schema.get("computed_fields")
                if isinstance(computed_fields, list):
                    for cf in computed_fields:
                        if isinstance(cf, dict):
                            _collect_reachable_core_refs(
                                cf.get("return_schema"),
                                defs_by_ref,
                                reachable_ser=reachable_ser,
                                reachable_val=reachable_val,
                                seen=seen,
                                base_mode=base_mode,
                                current_mode=current_mode,
                                populated_val_ref_modes=populated_val_ref_modes,
                            )
            return
        for key, value in schema.items():
            if key in _NON_SCHEMA_CORE_KEYS:
                continue
            if key in ("fields", "choices") and isinstance(value, dict):
                value_key = (id(value), base_mode, current_mode)
                if value_key in seen:
                    continue
                seen.add(value_key)
                for child in value.values():
                    _collect_reachable_core_refs(
                        child,
                        defs_by_ref,
                        reachable_ser=reachable_ser,
                        reachable_val=reachable_val,
                        seen=seen,
                        base_mode=base_mode,
                        current_mode=current_mode,
                        populated_val_ref_modes=populated_val_ref_modes,
                    )
            else:
                _collect_reachable_core_refs(
                    value,
                    defs_by_ref,
                    reachable_ser=reachable_ser,
                    reachable_val=reachable_val,
                    seen=seen,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    populated_val_ref_modes=populated_val_ref_modes,
                )
        return
    if isinstance(schema, (list, tuple)):
        seq_key = (id(schema), base_mode, current_mode)
        if seq_key in seen:
            return
        seen.add(seq_key)
        for item in schema:
            _collect_reachable_core_refs(
                item,
                defs_by_ref,
                reachable_ser=reachable_ser,
                reachable_val=reachable_val,
                seen=seen,
                base_mode=base_mode,
                current_mode=current_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )


def _core_schema_has_computed_fields(
    schema: Any,
    seen: set[int],
    defs_by_ref: dict[str, Any] | None = None,
    *,
    base_mode: Literal["validation", "serialization"] = "serialization",
    current_mode: Literal["validation", "serialization"] = "serialization",
    mode_seen: set[
        tuple[
            int,
            Literal["validation", "serialization"],
            Literal["validation", "serialization"],
        ]
    ]
    | None = None,
    get_populated_val_ref_modes: Callable[
        [], dict[str, Literal["validation", "serialization"]]
    ]
    | None = None,
) -> bool:
    active_mode_seen: set[
        tuple[
            int,
            Literal["validation", "serialization"],
            Literal["validation", "serialization"],
        ]
    ] = (
        mode_seen
        if mode_seen is not None
        else {(schema_id, "serialization", "serialization") for schema_id in seen}
    )
    if isinstance(schema, dict):
        if (
            current_mode == "validation"
            and get_populated_val_ref_modes is not None
            and isinstance((node_ref := schema.get("ref")), str)
        ):
            populated_base_mode = get_populated_val_ref_modes().get(node_ref)
            if populated_base_mode is not None:
                base_mode = populated_base_mode
        state_key = (id(schema), base_mode, current_mode)
        if state_key in active_mode_seen:
            return False
        active_mode_seen.add(state_key)
        if current_mode == "serialization":
            if base_mode == "serialization":
                seen.add(id(schema))
            if schema.get("serialization_exclude"):
                return False
            ser_override = _get_serialization_override_schema(schema)
            if ser_override is not _NO_SERIALIZATION_OVERRIDE:
                if ser_override is None:
                    return False
                return _core_schema_has_computed_fields(
                    ser_override,
                    seen,
                    defs_by_ref=defs_by_ref,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    mode_seen=active_mode_seen,
                    get_populated_val_ref_modes=get_populated_val_ref_modes,
                )
        schema_type = schema.get("type")
        if schema_type == "definitions":
            nested_defs = schema.get("definitions")
            merged_defs = defs_by_ref
            if isinstance(nested_defs, list):
                nested_map = {
                    ref: definition
                    for definition in nested_defs
                    if isinstance(definition, dict)
                    and isinstance((ref := definition.get("ref")), str)
                }
                if nested_map:
                    merged_defs = (
                        {**defs_by_ref, **nested_map}
                        if defs_by_ref is not None
                        else nested_map
                    )
            return _core_schema_has_computed_fields(
                schema.get("schema"),
                seen,
                defs_by_ref=merged_defs,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            )
        if schema_type == "definition-ref":
            if defs_by_ref is not None:
                schema_ref = schema.get("schema_ref")
                if isinstance(schema_ref, str) and schema_ref in defs_by_ref:
                    return _core_schema_has_computed_fields(
                        defs_by_ref[schema_ref],
                        seen,
                        defs_by_ref=defs_by_ref,
                        base_mode=current_mode,
                        current_mode=current_mode,
                        mode_seen=active_mode_seen,
                        get_populated_val_ref_modes=get_populated_val_ref_modes,
                    )
            return False
        if schema_type == "chain":
            steps = schema.get("steps")
            if isinstance(steps, list) and steps:
                step = steps[0] if current_mode == "validation" else steps[-1]
                return _core_schema_has_computed_fields(
                    step,
                    seen,
                    defs_by_ref=defs_by_ref,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    mode_seen=active_mode_seen,
                    get_populated_val_ref_modes=get_populated_val_ref_modes,
                )
            return False
        if schema_type == "lax-or-strict":
            branch = (
                schema.get("strict_schema")
                if schema.get("strict", False)
                else schema.get("lax_schema")
            )
            return _core_schema_has_computed_fields(
                branch,
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            )
        if schema_type == "json-or-python":
            return _core_schema_has_computed_fields(
                schema.get("json_schema"),
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            )
        if schema_type in ("function-before", "function-wrap", "function-plain"):
            if current_mode == "validation" and (
                input_schema := schema.get("json_schema_input_schema")
            ):
                return _core_schema_has_computed_fields(
                    input_schema,
                    seen,
                    defs_by_ref=defs_by_ref,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    mode_seen=active_mode_seen,
                    get_populated_val_ref_modes=get_populated_val_ref_modes,
                )
            if schema_type != "function-plain":
                return _core_schema_has_computed_fields(
                    schema.get("schema"),
                    seen,
                    defs_by_ref=defs_by_ref,
                    base_mode=base_mode,
                    current_mode=current_mode,
                    mode_seen=active_mode_seen,
                    get_populated_val_ref_modes=get_populated_val_ref_modes,
                )
            return False
        if schema_type in ("model", "dataclass"):
            child_mode = _get_schema_mode_override(
                schema_type,
                schema,
                base_mode=base_mode,
                current_mode=current_mode,
            )
            return _core_schema_has_computed_fields(
                schema.get("schema"),
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=child_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            )
        if schema_type == "typed-dict":
            child_mode = _get_schema_mode_override(
                schema_type,
                schema,
                base_mode=base_mode,
                current_mode=current_mode,
            )
            if current_mode == "serialization":
                computed_fields = schema.get("computed_fields")
                if isinstance(computed_fields, list) and any(
                    isinstance(cf, dict) and cf.get("type") == "computed-field"
                    for cf in computed_fields
                ):
                    return True
            fields = schema.get("fields")
            if isinstance(fields, dict):
                for field_schema in fields.values():
                    if isinstance(field_schema, dict):
                        if current_mode == "serialization" and field_schema.get(
                            "serialization_exclude"
                        ):
                            continue
                        if _core_schema_has_computed_fields(
                            field_schema.get("schema"),
                            seen,
                            defs_by_ref=defs_by_ref,
                            base_mode=base_mode,
                            current_mode=child_mode,
                            mode_seen=active_mode_seen,
                            get_populated_val_ref_modes=get_populated_val_ref_modes,
                        ):
                            return True
            extras_schema = schema.get("extras_schema")
            if extras_schema is not None and _core_schema_has_computed_fields(
                extras_schema,
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            ):
                return True
            return False
        if current_mode == "serialization":
            computed_fields = schema.get("computed_fields")
            if isinstance(computed_fields, list) and any(
                isinstance(cf, dict) and cf.get("type") == "computed-field"
                for cf in computed_fields
            ):
                return True
        for key, value in schema.items():
            if key in _NON_SCHEMA_CORE_KEYS:
                continue
            if key in ("fields", "choices") and isinstance(value, dict):
                value_key = (id(value), base_mode, current_mode)
                if value_key in active_mode_seen:
                    continue
                active_mode_seen.add(value_key)
                if any(
                    _core_schema_has_computed_fields(
                        child,
                        seen,
                        defs_by_ref=defs_by_ref,
                        base_mode=base_mode,
                        current_mode=current_mode,
                        mode_seen=active_mode_seen,
                        get_populated_val_ref_modes=get_populated_val_ref_modes,
                    )
                    for child in value.values()
                ):
                    return True
            elif _core_schema_has_computed_fields(
                value,
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            ):
                return True
        return False
    if isinstance(schema, (list, tuple)):
        seq_key = (id(schema), base_mode, current_mode)
        if seq_key in active_mode_seen:
            return False
        active_mode_seen.add(seq_key)
        return any(
            _core_schema_has_computed_fields(
                item,
                seen,
                defs_by_ref=defs_by_ref,
                base_mode=base_mode,
                current_mode=current_mode,
                mode_seen=active_mode_seen,
                get_populated_val_ref_modes=get_populated_val_ref_modes,
            )
            for item in schema
        )
    return False


def _has_computed_fields(
    field: ModelField,
    *,
    get_populated_val_ref_modes: Callable[
        [], dict[str, Literal["validation", "serialization"]]
    ]
    | None = None,
) -> bool:
    type_adapter_core_schema = field._type_adapter.core_schema
    if not isinstance(type_adapter_core_schema, dict) and not getattr(
        field._type_adapter, "pydantic_complete", True
    ):
        field._type_adapter.rebuild(raise_errors=False)
        type_adapter_core_schema = field._type_adapter.core_schema
    if isinstance(type_adapter_core_schema, dict):
        # Dataclasses, TypedDicts, and resolved forward refs are represented
        # directly in core_schema; avoid falling through to annotation inspection.
        return _core_schema_has_computed_fields(
            type_adapter_core_schema,
            seen=set(),
            get_populated_val_ref_modes=get_populated_val_ref_modes,
        )
    return _annotation_has_computed_fields(
        field.field_info.annotation, known_types=set()
    )


def get_schema_from_model_field(
    *,
    field: ModelField,
    model_name_map: ModelNameMap,
    field_mapping: dict[
        tuple[ModelField, Literal["validation", "serialization"]], JsonSchemaValue
    ],
    separate_input_output_schemas: bool = True,
    field_alias: str | None = None,
) -> dict[str, Any]:
    override_mode: Literal["validation"] | None = None
    if not separate_input_output_schemas and field.mode != "validation":
        has_ser = (field, field.mode) in field_mapping
        has_val = (field, "validation") in field_mapping
        if has_val and not has_ser:
            override_mode = "validation"
        elif has_ser and not has_val:
            override_mode = None
        else:
            override_mode = None if _has_computed_fields(field) else "validation"
    if field_alias is None:
        field_alias = (
            (field.validation_alias or field.alias)
            if field.mode == "validation"
            else (field.serialization_alias or field.alias)
        )

    # This expects that GenerateJsonSchema was already used to generate the definitions
    json_schema = field_mapping[(field, override_mode or field.mode)].copy()
    if "$ref" not in json_schema:
        # TODO remove when deprecating Pydantic v1
        # Ref: https://github.com/pydantic/pydantic/blob/d61792cc42c80b13b23e3ffa74bc37ec7c77f7d1/pydantic/schema.py#L207
        json_schema["title"] = field.field_info.title or field_alias.title().replace(
            "_", " "
        )
    return json_schema


_IMMUTABLE_JSON_SCHEMA_TYPES = frozenset({str, int, float, bool, type(None)})


def _copy_json_schema_value(value: Any) -> Any:
    val_type = type(value)
    if val_type in _IMMUTABLE_JSON_SCHEMA_TYPES:
        return value
    if val_type is dict:
        return {
            k: v
            if type(v) in _IMMUTABLE_JSON_SCHEMA_TYPES
            else _copy_json_schema_value(v)
            for k, v in value.items()
        }
    if val_type is list:
        return [
            item
            if type(item) in _IMMUTABLE_JSON_SCHEMA_TYPES
            else _copy_json_schema_value(item)
            for item in value
        ]
    if isinstance(value, dict):
        return {k: _copy_json_schema_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy_json_schema_value(item) for item in value]
    if val_type is tuple:
        return tuple(_copy_json_schema_value(item) for item in value)
    if isinstance(value, set):
        return {_copy_json_schema_value(item) for item in value}
    return value


def _copy_json_schema(schema: JsonSchemaValue) -> JsonSchemaValue:
    return {
        k: v if type(v) in _IMMUTABLE_JSON_SCHEMA_TYPES else _copy_json_schema_value(v)
        for k, v in schema.items()
    }


def _classify_json_schema_for_copy(
    schema: JsonSchemaValue,
) -> tuple[int, tuple[str, ...]]:
    if type(schema) is not dict:
        return 2, ()
    list_keys: list[str] = []
    for k, v in schema.items():
        vt = type(v)
        if vt in _IMMUTABLE_JSON_SCHEMA_TYPES:
            continue
        if vt is list:
            for item in v:
                if type(item) is not dict or not all(
                    type(iv) in _IMMUTABLE_JSON_SCHEMA_TYPES for iv in item.values()
                ):
                    return 2, ()
            list_keys.append(k)
            continue
        return 2, ()
    if not list_keys:
        return 0, ()
    return 1, tuple(list_keys)


_PLAIN_JSON_SCALAR_TYPES = frozenset({str, int, bool, type(None)})


def _is_plain_json_value(value: Any, depth: int = 0) -> bool:
    if depth >= 32:
        return False
    vt = type(value)
    if vt in _PLAIN_JSON_SCALAR_TYPES:
        return True
    if vt is float:
        return math.isfinite(value)
    if vt is dict:
        next_depth = depth + 1
        for k, v in value.items():
            if type(k) is not str or (k and k[0] == "_" and k.startswith("_sa")):
                return False
            if type(v) in _PLAIN_JSON_SCALAR_TYPES:
                continue
            if not _is_plain_json_value(v, next_depth):
                return False
        return True
    if vt is list:
        next_depth = depth + 1
        for item in value:
            if type(item) in _PLAIN_JSON_SCALAR_TYPES:
                continue
            if not _is_plain_json_value(item, next_depth):
                return False
        return True
    return False


def _get_definitions_impl(
    *,
    fields: Sequence[ModelField],
    model_name_map: ModelNameMap,
    separate_input_output_schemas: bool = True,
    clone_aliased: bool = True,
    plain_json_state: list[bool] | None = None,
) -> tuple[
    dict[tuple[ModelField, Literal["validation", "serialization"]], JsonSchemaValue],
    dict[str, dict[str, Any]],
]:
    schema_generator = GenerateJsonSchema(ref_template=REF_TEMPLATE)
    dedup_inputs: list[
        tuple[ModelField, Literal["validation", "serialization"], CoreSchema]
    ] = []
    seen_inputs: dict[
        tuple[Literal["validation", "serialization"], int], ModelField
    ] = {}
    seen_field_modes: set[tuple[int, Literal["validation", "serialization"]]] = set()
    aliased_fields: list[
        tuple[ModelField, Literal["validation", "serialization"], ModelField]
    ] = []
    preceding_schemas: list[
        tuple[Literal["validation", "serialization"], CoreSchema]
    ] = []
    populated_val_ref_modes: dict[str, Literal["validation", "serialization"]] = {}
    populated_val_refs_idx = 0
    populated_val_refs_seen: set[
        tuple[
            int,
            Literal["validation", "serialization"],
            Literal["validation", "serialization"],
        ]
    ] = set()

    def _get_populated_val_ref_modes() -> dict[
        str, Literal["validation", "serialization"]
    ]:
        nonlocal populated_val_refs_idx
        while populated_val_refs_idx < len(preceding_schemas):
            prev_mode, prev_schema = preceding_schemas[populated_val_refs_idx]
            populated_val_refs_idx += 1
            _collect_reachable_core_refs(
                prev_schema,
                {},
                reachable_ser=set(),
                reachable_val=set(),
                seen=populated_val_refs_seen,
                base_mode=prev_mode,
                current_mode=prev_mode,
                populated_val_ref_modes=populated_val_ref_modes,
            )
        return populated_val_ref_modes

    for field in fields:
        if separate_input_output_schemas or field.mode == "validation":
            effective_mode: Literal["validation", "serialization"] = field.mode
        else:
            effective_mode = (
                "serialization"
                if _has_computed_fields(
                    field, get_populated_val_ref_modes=_get_populated_val_ref_modes
                )
                else "validation"
            )
        field_mode_id = (id(field), effective_mode)
        if field_mode_id in seen_field_modes:
            continue
        seen_field_modes.add(field_mode_id)
        core_schema = field._type_adapter.core_schema
        if (
            effective_mode == "serialization"
            and not isinstance(core_schema, dict)
            and not getattr(field._type_adapter, "pydantic_complete", True)
        ):
            field._type_adapter.rebuild(raise_errors=False)
            core_schema = field._type_adapter.core_schema
        dedup_key = (effective_mode, id(core_schema))
        rep = seen_inputs.get(dedup_key)
        if rep is None:
            seen_inputs[dedup_key] = field
            dedup_inputs.append((field, effective_mode, core_schema))
            if not separate_input_output_schemas:
                preceding_schemas.append((effective_mode, core_schema))
        else:
            aliased_fields.append((field, effective_mode, rep))
    field_mapping, definitions = schema_generator.generate_definitions(
        inputs=dedup_inputs
    )
    if plain_json_state is not None and plain_json_state[0]:
        for schema_val in field_mapping.values():
            if not _is_plain_json_value(schema_val):
                plain_json_state[0] = False
                break
        if plain_json_state[0]:
            for def_k, def_val in definitions.items():
                if (
                    type(def_k) is not str
                    or def_k.startswith("_sa")
                    or not _is_plain_json_value(def_val)
                ):
                    plain_json_state[0] = False
                    break
    if aliased_fields:
        if not clone_aliased:
            for field, effective_mode, rep in aliased_fields:
                field_mapping[(field, effective_mode)] = field_mapping[
                    (rep, effective_mode)
                ]
        else:
            rep_schema_cache: dict[
                tuple[int, Literal["validation", "serialization"]],
                tuple[JsonSchemaValue, int, tuple[str, ...]],
            ] = {}
            for field, effective_mode, rep in aliased_fields:
                rep_cache_key = (id(rep), effective_mode)
                cached_rep = rep_schema_cache.get(rep_cache_key)
                if cached_rep is None:
                    rep_schema = field_mapping[(rep, effective_mode)]
                    copy_kind, list_keys = _classify_json_schema_for_copy(rep_schema)
                    rep_schema_cache[rep_cache_key] = (rep_schema, copy_kind, list_keys)
                else:
                    rep_schema, copy_kind, list_keys = cached_rep
                if copy_kind == 0:
                    copied_schema: JsonSchemaValue = rep_schema.copy()
                elif copy_kind == 1:
                    copied_schema = rep_schema.copy()
                    for lk in list_keys:
                        copied_schema[lk] = [item.copy() for item in rep_schema[lk]]
                else:
                    copied_schema = _copy_json_schema(rep_schema)
                field_mapping[(field, effective_mode)] = copied_schema
    definitions_any: Any = definitions
    definitions_out: dict[str, dict[str, Any]] = definitions_any
    for item_def in definitions_out.values():
        if "description" in item_def:
            item_desc: str = item_def["description"]
            item_def["description"] = item_desc.split("\f")[0]
    return field_mapping, definitions_out


def get_definitions(
    *,
    fields: Sequence[ModelField],
    model_name_map: ModelNameMap,
    separate_input_output_schemas: bool = True,
) -> tuple[
    dict[tuple[ModelField, Literal["validation", "serialization"]], JsonSchemaValue],
    dict[str, dict[str, Any]],
]:
    return _get_definitions_impl(
        fields=fields,
        model_name_map=model_name_map,
        separate_input_output_schemas=separate_input_output_schemas,
        clone_aliased=True,
    )


def is_scalar_field(field: ModelField) -> bool:
    from fastapi import params

    return shared.field_annotation_is_scalar(
        field.field_info.annotation
    ) and not isinstance(field.field_info, params.Body)


def _is_plain_annotation_origin(origin: Any) -> bool:
    if origin is Any:
        return True
    orig_type = type(origin)
    if orig_type in _PLAIN_ORIGIN_METATYPES:
        return origin is not InitVar
    if orig_type is types.GenericAlias:
        ga_origin = origin.__origin__
        if not isinstance(ga_origin, type) or ga_origin is InitVar:
            return False
    elif orig_type is not types.UnionType:
        return False
    for arg in origin.__args__:
        if arg is Any:
            continue
        arg_type = type(arg)
        if arg_type in _PLAIN_ORIGIN_METATYPES:
            if arg is InitVar:
                return False
            continue
        if arg_type is types.GenericAlias:
            arg_origin = arg.__origin__
            if not isinstance(arg_origin, type) or arg_origin is InitVar:
                return False
            for sub in arg.__args__:
                if sub is Any or (
                    type(sub) in _PLAIN_ORIGIN_METATYPES and sub is not InitVar
                ):
                    continue
                return False
            continue
        return False
    return True


def _is_pristine_field_info_for_copy(field_info: FieldInfo) -> bool:
    if _HAS_FINAL_SLOT and field_info._final:
        return False
    attrs_set = field_info._attributes_set
    n_attrs = len(attrs_set)
    if n_attrs == 0 or (n_attrs == 1 and "annotation" in attrs_set):
        return (
            field_info.default is Undefined
            and field_info.default_factory is None
            and field_info.alias is None
            and field_info.alias_priority is None
            and field_info.validation_alias is None
            and field_info.serialization_alias is None
            and field_info.title is None
            and field_info.field_title_generator is None
            and field_info.description is None
            and field_info.examples is None
            and field_info.exclude is None
            and (not _HAS_EXCLUDE_IF_SLOT or field_info.exclude_if is None)
            and field_info.discriminator is None
            and field_info.deprecated is None
            and field_info.json_schema_extra is None
            and field_info.frozen is None
            and field_info.validate_default is None
            and field_info.repr is True
            and field_info.init is None
            and field_info.init_var is None
            and field_info.kw_only is None
        )
    for k in attrs_set:
        if k not in _FIELD_INFO_VALID_ATTRS_SET_KEYS:
            return False
    if "default" in attrs_set:
        dv = attrs_set["default"]
        if dv is Undefined or dv is Ellipsis or field_info.default is not dv:
            return False
    elif field_info.default is not Undefined:
        return False
    if field_info.default is not Undefined and field_info.default_factory is not None:
        return False
    alias_is_set = (
        field_info.alias is not None
        or field_info.validation_alias is not None
        or field_info.serialization_alias is not None
    )
    expected_ap = (attrs_set.get("alias_priority") or 2) if alias_is_set else None
    if (
        type(field_info.alias_priority) is not type(expected_ap)
        or field_info.alias_priority != expected_ap
    ):
        return False
    expected_repr = attrs_set["repr"] if "repr" in attrs_set else True
    if expected_repr is Undefined or field_info.repr is not expected_repr:
        return False
    return (
        field_info.default_factory is attrs_set.get("default_factory")
        and field_info.alias is attrs_set.get("alias")
        and field_info.validation_alias is attrs_set.get("validation_alias")
        and field_info.serialization_alias is attrs_set.get("serialization_alias")
        and field_info.title is attrs_set.get("title")
        and field_info.field_title_generator is attrs_set.get("field_title_generator")
        and field_info.description is attrs_set.get("description")
        and field_info.examples is attrs_set.get("examples")
        and field_info.exclude is attrs_set.get("exclude")
        and (
            not _HAS_EXCLUDE_IF_SLOT
            or field_info.exclude_if is attrs_set.get("exclude_if")
        )
        and field_info.discriminator is attrs_set.get("discriminator")
        and field_info.deprecated is attrs_set.get("deprecated")
        and field_info.json_schema_extra is attrs_set.get("json_schema_extra")
        and field_info.frozen is attrs_set.get("frozen")
        and field_info.validate_default is attrs_set.get("validate_default")
        and field_info.init is attrs_set.get("init")
        and field_info.init_var is attrs_set.get("init_var")
        and field_info.kw_only is attrs_set.get("kw_only")
    )


def copy_field_info(*, field_info: FieldInfo, annotation: Any) -> FieldInfo:
    cls = type(field_info)
    if (
        _CAN_FAST_FIELD_INFO_ATTRS
        and copy is _DEFAULT_COPY
        and type(annotation) is _ANNOTATED_ALIAS_TYPE
        and cls in _get_fast_field_info_types()
        and cls.from_annotation is _DEFAULT_FIELD_INFO_FROM_ANNOTATION
        and _DEFAULT_FIELD_INFO_CONSTRUCT_FUNC is not None
        and getattr(FieldInfo._construct, "__func__", None)
        is _DEFAULT_FIELD_INFO_CONSTRUCT_FUNC
        and len(annotation.__metadata__) == 1
        and annotation.__metadata__[0] is field_info
        and _is_plain_annotation_origin(annotation.__origin__)
        and _is_pristine_field_info_for_copy(field_info)
    ):
        origin = annotation.__origin__
        new_field_info: FieldInfo = FieldInfo.__new__(cls)
        for desc in _FIELD_INFO_SLOT_DESCRIPTORS:
            desc.__set__(new_field_info, desc.__get__(field_info))
        if cls is not FieldInfo:
            new_field_info.__dict__.update(field_info.__dict__)
        new_attrs = field_info._attributes_set.copy()
        new_attrs["annotation"] = origin
        new_field_info._attributes_set = new_attrs
        new_field_info.metadata = list(field_info.metadata)
        new_field_info.annotation = origin
        return new_field_info
    merged_field_info = cls.from_annotation(annotation)
    new_field_info = copy(field_info)
    for attr in _Attrs:
        value = getattr(merged_field_info, attr, Undefined)
        if value is not Undefined:
            setattr(new_field_info, attr, value)
    new_field_info._attributes_set = merged_field_info._attributes_set.copy()
    new_field_info.metadata = merged_field_info.metadata
    new_field_info.annotation = merged_field_info.annotation
    return new_field_info


def serialize_sequence_value(*, field: ModelField, value: Any) -> Sequence[Any]:
    origin_type = get_origin(field.field_info.annotation) or field.field_info.annotation
    if origin_type is Union or origin_type is UnionType:  # Handle optional sequences
        union_args = get_args(field.field_info.annotation)
        for union_arg in union_args:
            if union_arg is type(None):
                continue
            origin_type = get_origin(union_arg) or union_arg
            break
    assert issubclass(origin_type, shared.sequence_types)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    return shared.sequence_annotation_to_type[origin_type](value)  # type: ignore[no-any-return,index]  # ty: ignore[invalid-return-type]


def get_missing_field_error(loc: tuple[int | str, ...]) -> dict[str, Any]:
    error = ValidationError.from_exception_data(
        "Field required", [{"type": "missing", "loc": loc, "input": {}}]
    ).errors(include_url=False)[0]
    error["input"] = None
    return error  # type: ignore[return-value]  # ty: ignore[invalid-return-type]


def create_body_model(
    *, fields: Sequence[ModelField], model_name: str, config: ConfigDict | None = None
) -> type[BaseModel]:
    field_params = {f.name: (f.field_info.annotation, f.field_info) for f in fields}
    BodyModel: type[BaseModel] = create_model(
        model_name, __config__=config, **field_params
    )  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
    return BodyModel


def get_model_fields(model: type[BaseModel]) -> list[ModelField]:
    model_fields: list[ModelField] = []
    for name, field_info in model.model_fields.items():
        type_ = field_info.annotation
        if lenient_issubclass(type_, (BaseModel, dict)) or is_dataclass(type_):
            model_config = None
        else:
            model_config = model.model_config
        model_fields.append(
            ModelField(
                field_info=field_info,
                name=name,
                config=model_config,
            )
        )
    return model_fields


@lru_cache
def get_cached_model_fields(model: type[BaseModel]) -> list[ModelField]:
    return get_model_fields(model)


# Duplicate of several schema functions from Pydantic v1 to make them compatible with
# Pydantic v2 and allow mixing the models

TypeModelOrEnum = type["BaseModel"] | type[Enum]
TypeModelSet = set[TypeModelOrEnum]


def normalize_name(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9.\-_]", "_", name)


def get_model_name_map(unique_models: TypeModelSet) -> dict[TypeModelOrEnum, str]:
    name_model_map = {}
    for model in unique_models:
        model_name = normalize_name(model.__name__)
        name_model_map[model_name] = model
    return {v: k for k, v in name_model_map.items()}


_DEFAULT_GET_MODEL_FIELDS: Any = get_model_fields
_FLAT_MODEL_PRIMITIVE_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes, type(None)}
)


def _walk_flat_models_from_type(
    field_type: Any, known_models: TypeModelSet
) -> TypeModelSet:
    ft_type = type(field_type)
    if ft_type is type and field_type in _FLAT_MODEL_PRIMITIVE_TYPES:
        return known_models
    if (
        ft_type is _MODEL_METACLASS or ft_type is _ENUM_METACLASS
    ) and field_type in known_models:
        return known_models
    if (
        ft_type is types.UnionType
        and get_flat_models_from_annotation is _DEFAULT_GET_FLAT_MODELS_FROM_ANNOTATION
    ):
        for arg in field_type.__args__:
            arg_type = type(arg)
            if arg_type is type and arg in _FLAT_MODEL_PRIMITIVE_TYPES:
                continue
            if (
                arg_type is _MODEL_METACLASS or arg_type is _ENUM_METACLASS
            ) and arg in known_models:
                continue
            _walk_flat_models_from_type(arg, known_models)
        return known_models
    if lenient_issubclass(field_type, BaseModel):
        if field_type in known_models:
            return known_models
        known_models.add(field_type)
        get_flat_models_from_model(field_type, known_models=known_models)
    elif lenient_issubclass(field_type, Enum):
        known_models.add(field_type)
    else:
        get_flat_models_from_annotation(field_type, known_models=known_models)
    return known_models


def get_flat_models_from_model(
    model: type["BaseModel"], known_models: TypeModelSet | None = None
) -> TypeModelSet:
    if known_models is None:
        known_models = set()
    if get_model_fields is not _DEFAULT_GET_MODEL_FIELDS:
        fields = get_model_fields(model)
        get_flat_models_from_fields(fields, known_models=known_models)
        return known_models
    for name, field_info in model.model_fields.items():
        field_type = field_info.annotation
        if field_info.metadata and any(
            hasattr(m, "__get_pydantic_core_schema__") for m in field_info.metadata
        ):
            if lenient_issubclass(field_type, (BaseModel, dict)) or is_dataclass(
                field_type
            ):
                model_config = None
            else:
                model_config = model.model_config
            ModelField(field_info=field_info, name=name, config=model_config)
        _walk_flat_models_from_type(field_type, known_models)
    return known_models


def get_flat_models_from_annotation(
    annotation: Any, known_models: TypeModelSet
) -> TypeModelSet:
    origin = get_origin(annotation)
    if origin is not None:
        for arg in get_args(annotation):
            if type(arg) is type and arg in _FLAT_MODEL_PRIMITIVE_TYPES:
                continue
            if lenient_issubclass(arg, (BaseModel, Enum)):
                if arg not in known_models:
                    known_models.add(arg)  # type: ignore[arg-type]
                    if lenient_issubclass(arg, BaseModel):
                        get_flat_models_from_model(arg, known_models=known_models)
            else:
                get_flat_models_from_annotation(arg, known_models=known_models)
    return known_models


_DEFAULT_GET_FLAT_MODELS_FROM_ANNOTATION: Any = get_flat_models_from_annotation


def get_flat_models_from_field(
    field: ModelField, known_models: TypeModelSet
) -> TypeModelSet:
    return _walk_flat_models_from_type(field.field_info.annotation, known_models)


_DEFAULT_GET_FLAT_MODELS_FROM_FIELD: Any = get_flat_models_from_field
_DEFAULT_WALK_FLAT_MODELS_FROM_TYPE: Any = _walk_flat_models_from_type


def get_flat_models_from_fields(
    fields: Sequence[ModelField], known_models: TypeModelSet
) -> TypeModelSet:
    if (
        get_flat_models_from_field is not _DEFAULT_GET_FLAT_MODELS_FROM_FIELD
        or _walk_flat_models_from_type is not _DEFAULT_WALK_FLAT_MODELS_FROM_TYPE
        or get_flat_models_from_annotation
        is not _DEFAULT_GET_FLAT_MODELS_FROM_ANNOTATION
    ):
        for field in fields:
            get_flat_models_from_field(field, known_models=known_models)
        return known_models
    primitives = _FLAT_MODEL_PRIMITIVE_TYPES
    union_type = types.UnionType
    model_meta = _MODEL_METACLASS
    enum_meta = _ENUM_METACLASS
    for field in fields:
        field_type: Any = field.field_info.annotation
        ft_type = type(field_type)
        if ft_type is type:
            if field_type in primitives:
                continue
        elif ft_type is model_meta or ft_type is enum_meta:
            if field_type in known_models:
                continue
        elif ft_type is union_type:
            for arg in field_type.__args__:
                arg_type = type(arg)
                if arg_type is type and arg in primitives:
                    continue
                if (
                    arg_type is model_meta or arg_type is enum_meta
                ) and arg in known_models:
                    continue
                _walk_flat_models_from_type(arg, known_models)
            continue
        _walk_flat_models_from_type(field_type, known_models)
    return known_models


def _regenerate_error_with_loc(
    *, errors: Sequence[Any], loc_prefix: tuple[str | int, ...]
) -> list[dict[str, Any]]:
    updated_loc_errors: list[Any] = [
        {**err, "loc": loc_prefix + err.get("loc", ())} for err in errors
    ]

    return updated_loc_errors
