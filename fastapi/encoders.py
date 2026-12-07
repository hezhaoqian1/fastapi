import dataclasses
import datetime
import threading
import weakref
from collections import defaultdict, deque
from collections.abc import Callable
from decimal import Decimal
from enum import Enum
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from pathlib import Path, PurePath
from re import Pattern
from types import GeneratorType
from typing import Annotated, Any
from uuid import UUID

from annotated_doc import Doc
from fastapi.exceptions import PydanticV1NotSupportedError
from fastapi.types import IncEx
from pydantic import BaseModel
from pydantic.networks import AnyUrl, NameEmail
from pydantic.types import SecretBytes, SecretStr
from pydantic_core import PydanticUndefinedType

from ._compat import (
    Url,
    is_pydantic_v1_model_instance,
)

try:
    # pydantic.color.Color is deprecated since v2.0b3, but supporting for bwd-compat
    from pydantic.color import Color  # ty: ignore[deprecated]
except ImportError:  # pragma: no cover

    class Color:  # type: ignore[no-redef]
        pass


try:
    # Supporting the new Color format for newer versions of Pydantic
    from pydantic_extra_types.color import Color as PyExtraColor
except ImportError:  # pragma: no cover

    class PyExtraColor:  # type: ignore[no-redef]
        pass


# Taken from Pydantic v1 as is
def isoformat(o: datetime.date | datetime.time) -> str:
    return o.isoformat()


# Adapted from Pydantic v1
# TODO: pv2 should this return strings instead?
def decimal_encoder(dec_value: Decimal) -> int | float:
    """
    Encodes a Decimal as int if there's no exponent, otherwise float

    This is useful when we use ConstrainedDecimal to represent Numeric(x,0)
    where an integer (but not int typed) is used. Encoding this as a float
    results in failed round-tripping between encode and parse.
    Our Id type is a prime example of this.

    >>> decimal_encoder(Decimal("1.0"))
    1.0

    >>> decimal_encoder(Decimal("1"))
    1

    >>> decimal_encoder(Decimal("NaN"))
    nan
    """
    exponent = dec_value.as_tuple().exponent
    if isinstance(exponent, int) and exponent >= 0:
        return int(dec_value)
    else:
        return float(dec_value)


ENCODERS_BY_TYPE: dict[type[Any], Callable[[Any], Any]] = {
    bytes: lambda o: o.decode(),
    Color: str,
    PyExtraColor: str,
    datetime.date: isoformat,
    datetime.datetime: isoformat,
    datetime.time: isoformat,
    datetime.timedelta: lambda td: td.total_seconds(),
    Decimal: decimal_encoder,
    Enum: lambda o: o.value,
    frozenset: list,
    deque: list,
    GeneratorType: list,
    IPv4Address: str,
    IPv4Interface: str,
    IPv4Network: str,
    IPv6Address: str,
    IPv6Interface: str,
    IPv6Network: str,
    NameEmail: str,
    Path: str,
    Pattern: lambda o: o.pattern,
    SecretBytes: str,
    SecretStr: str,
    set: list,
    UUID: str,
    Url: str,
    AnyUrl: str,
}


def generate_encoders_by_class_tuples(
    type_encoder_map: dict[Any, Callable[[Any], Any]],
) -> dict[Callable[[Any], Any], tuple[Any, ...]]:
    encoders_by_class_tuples: dict[Callable[[Any], Any], tuple[Any, ...]] = defaultdict(
        tuple
    )
    for type_, encoder in type_encoder_map.items():
        encoders_by_class_tuples[encoder] += (type_,)
    return encoders_by_class_tuples


encoders_by_class_tuples = generate_encoders_by_class_tuples(ENCODERS_BY_TYPE)

_PRIMITIVE_TYPES: frozenset[type[Any]] = frozenset({str, int, float, bool, type(None)})
_NON_NONE_PRIMITIVE_TYPES: frozenset[type[Any]] = frozenset({str, int, float, bool})
_CLEAN_COW_BAILOUT: Any = object()
_DIRECT_EXACT_ENCODER_TYPES: frozenset[type[Any]] = frozenset(
    {
        bytes,
        datetime.date,
        datetime.datetime,
        datetime.time,
        datetime.timedelta,
        Decimal,
        IPv4Address,
        IPv4Interface,
        IPv4Network,
        IPv6Address,
        IPv6Interface,
        IPv6Network,
        Pattern,
        SecretBytes,
        SecretStr,
        UUID,
        Url,
        AnyUrl,
    }
)
_SEQUENCE_TYPES = (list, set, frozenset, GeneratorType, tuple, deque)
_MISSING_ATTR: Any = object()

# Weakref-keyed cache mapping a dataclass type to:
#   (id(cls.__dataclass_fields__), tuple(cls.__dataclass_fields__), field_names, can_fast_encode)
# Values contain only primitive ints/bools/str tuples (never referencing cls or
# Field objects), so dynamically created and self-referential dataclasses are
# always garbage-collected cleanly.
_dataclass_fields_cache: weakref.WeakKeyDictionary[
    type[Any], tuple[int, tuple[str, ...], tuple[str, ...], bool]
] = weakref.WeakKeyDictionary()
_dataclass_fields_lock = threading.Lock()


def _get_dataclass_field_names(
    cls: type[Any],
    dc_fields_map: dict[str, Any],
) -> tuple[tuple[str, ...], bool]:
    fields_id = id(dc_fields_map)
    raw_keys = tuple(dc_fields_map)
    with _dataclass_fields_lock:
        try:
            cached = _dataclass_fields_cache.get(cls)
        except TypeError:
            cached = None
    if cached is not None and cached[0] == fields_id and cached[1] == raw_keys:
        return cached[2], cached[3]
    names = tuple(f.name for f in dataclasses.fields(cls))
    can_fast_encode = not issubclass(cls, BaseModel) and not any(
        name.startswith("_sa") for name in names
    )
    entry = (fields_id, raw_keys, names, can_fast_encode)
    with _dataclass_fields_lock:
        try:
            _dataclass_fields_cache[cls] = entry
        except TypeError:
            pass
    return names, can_fast_encode


def _encode_dataclass(
    obj: Any,
    field_names: tuple[str, ...],
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    sqlalchemy_safe: bool,
) -> dict[Any, Any]:
    encoded_dict: dict[Any, Any] = {}
    for name in field_names:
        value = getattr(obj, name)
        val_type = type(value)
        if val_type in _PRIMITIVE_TYPES:
            encoded_dict[name] = value
        elif val_type is dict:
            encoded_dict[name] = _encode_dict(
                value,
                None,
                None,
                by_alias,
                exclude_unset,
                exclude_defaults,
                False,
                None,
                sqlalchemy_safe,
            )
        elif val_type is list or val_type is tuple:
            encoded_dict[name] = _encode_sequence(
                value,
                None,
                None,
                by_alias,
                exclude_unset,
                exclude_defaults,
                False,
                None,
                sqlalchemy_safe,
            )
        elif (
            val_type in _DIRECT_EXACT_ENCODER_TYPES
            and (direct_encoder := ENCODERS_BY_TYPE.get(val_type)) is not None
        ):
            encoded_dict[name] = direct_encoder(value)
        elif type(
            sub_dc := getattr(val_type, "__dataclass_fields__", None)
        ) is dict and not isinstance(value, type):
            sub_names, sub_can_fast = _get_dataclass_field_names(val_type, sub_dc)
            if sub_can_fast:
                encoded_dict[name] = _encode_dataclass(
                    value,
                    sub_names,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    sqlalchemy_safe,
                )
            else:
                encoded_dict[name] = _jsonable_encoder(
                    value,
                    None,
                    None,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    False,
                    None,
                    sqlalchemy_safe,
                )
        else:
            encoded_dict[name] = _jsonable_encoder(
                value,
                None,
                None,
                by_alias,
                exclude_unset,
                exclude_defaults,
                False,
                None,
                sqlalchemy_safe,
            )
    return encoded_dict


def _encode_hashable_enum_key_value(
    value: Any,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None,
    sqlalchemy_safe: bool,
) -> Any:
    val_type = type(value)
    if val_type in _PRIMITIVE_TYPES:
        return value
    if custom_encoder is not None:
        encoder = custom_encoder.get(val_type)
        if encoder is not None:
            return encoder(value)
        for encoder_type, encoder_instance in custom_encoder.items():
            if isinstance(value, encoder_type):
                return encoder_instance(value)
    if (
        isinstance(value, Enum)
        and not isinstance(value, BaseModel)
        and getattr(val_type, "__dataclass_fields__", _MISSING_ATTR) is _MISSING_ATTR
    ):
        return _encode_hashable_enum_key_value(
            value.value,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if isinstance(value, tuple):
        return tuple(
            _encode_hashable_enum_key_value(
                item,
                by_alias,
                exclude_unset,
                exclude_defaults,
                exclude_none,
                custom_encoder,
                sqlalchemy_safe,
            )
            for item in value
        )
    if isinstance(value, frozenset):
        return frozenset(
            _encode_hashable_enum_key_value(
                item,
                by_alias,
                exclude_unset,
                exclude_defaults,
                exclude_none,
                custom_encoder,
                sqlalchemy_safe,
            )
            for item in value
        )
    return _jsonable_encoder(
        value,
        None,
        None,
        by_alias,
        exclude_unset,
        exclude_defaults,
        exclude_none,
        custom_encoder,
        sqlalchemy_safe,
    )


def _encode_dict_key(
    key: Any,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None,
    sqlalchemy_safe: bool,
) -> Any:
    if (
        isinstance(key, Enum)
        and not isinstance(key, BaseModel)
        and getattr(type(key), "__dataclass_fields__", _MISSING_ATTR) is _MISSING_ATTR
    ):
        if custom_encoder is not None:
            encoder = custom_encoder.get(type(key))
            if encoder is not None:
                return encoder(key)
            for encoder_type, encoder_instance in custom_encoder.items():
                if isinstance(key, encoder_type):
                    return encoder_instance(key)
        value = key.value
        if type(value) in _PRIMITIVE_TYPES:
            return value
        if isinstance(value, (tuple, frozenset, Enum)):
            return _encode_hashable_enum_key_value(
                value,
                by_alias,
                exclude_unset,
                exclude_defaults,
                exclude_none,
                custom_encoder,
                sqlalchemy_safe,
            )
        return _jsonable_encoder(
            value,
            None,
            None,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    return _jsonable_encoder(
        key,
        None,
        None,
        by_alias,
        exclude_unset,
        exclude_defaults,
        exclude_none,
        custom_encoder,
        sqlalchemy_safe,
    )


def _encode_dict(
    obj: dict[Any, Any],
    include: Any,
    exclude: Any,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None,
    sqlalchemy_safe: bool,
) -> dict[Any, Any]:
    if custom_encoder is None:
        if include is None and exclude is None and not exclude_none:
            encoded_dict: dict[Any, Any] = {}
            for key, value in obj.items():
                if type(key) is str:
                    if sqlalchemy_safe and key.startswith("_sa"):
                        continue
                    encoded_key: Any = key
                else:
                    if (
                        sqlalchemy_safe
                        and isinstance(key, str)
                        and key.startswith("_sa")
                    ):
                        continue
                    encoded_key = _encode_dict_key(
                        key,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        False,
                        None,
                        sqlalchemy_safe,
                    )
                val_type = type(value)
                if val_type in _PRIMITIVE_TYPES:
                    encoded_dict[encoded_key] = value
                elif val_type is dict:
                    encoded_dict[encoded_key] = _encode_dict(
                        value,
                        None,
                        None,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        False,
                        None,
                        sqlalchemy_safe,
                    )
                elif val_type is list or val_type is tuple:
                    encoded_dict[encoded_key] = _encode_sequence(
                        value,
                        None,
                        None,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        False,
                        None,
                        sqlalchemy_safe,
                    )
                elif (
                    val_type in _DIRECT_EXACT_ENCODER_TYPES
                    and (direct_encoder := ENCODERS_BY_TYPE.get(val_type)) is not None
                ):
                    encoded_dict[encoded_key] = direct_encoder(value)
                else:
                    encoded_dict[encoded_key] = _jsonable_encoder(
                        value,
                        None,
                        None,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        False,
                        None,
                        sqlalchemy_safe,
                    )
            return encoded_dict
        if include is not None and not include:
            return {}
        encoded_dict = {}
        for key, value in obj.items():
            if exclude_none and value is None:
                continue
            if include is not None and key not in include:
                continue
            if exclude is not None and key in exclude:
                continue
            if type(key) is str:
                if sqlalchemy_safe and key.startswith("_sa"):
                    continue
                encoded_key = key
            else:
                if sqlalchemy_safe and isinstance(key, str) and key.startswith("_sa"):
                    continue
                encoded_key = _encode_dict_key(
                    key,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    exclude_none,
                    None,
                    sqlalchemy_safe,
                )
            val_type = type(value)
            if val_type in _PRIMITIVE_TYPES:
                encoded_dict[encoded_key] = value
            elif (
                val_type in _DIRECT_EXACT_ENCODER_TYPES
                and (direct_encoder := ENCODERS_BY_TYPE.get(val_type)) is not None
            ):
                encoded_dict[encoded_key] = direct_encoder(value)
            else:
                encoded_dict[encoded_key] = _jsonable_encoder(
                    value,
                    None,
                    None,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    exclude_none,
                    None,
                    sqlalchemy_safe,
                )
        return encoded_dict

    if include is not None and not include:
        return {}
    encoded_dict = {}
    for key, value in obj.items():
        if exclude_none and value is None:
            continue
        if include is not None and key not in include:
            continue
        if exclude is not None and key in exclude:
            continue
        if sqlalchemy_safe and isinstance(key, str) and key.startswith("_sa"):
            continue
        encoded_key = _encode_dict_key(
            key,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
        encoded_value = _jsonable_encoder(
            value,
            None,
            None,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
        encoded_dict[encoded_key] = encoded_value
    return encoded_dict


def _is_clean_json_list(obj: list[Any], sqlalchemy_safe: bool, depth: int = 0) -> bool:
    if depth >= 32:
        return False
    next_depth = depth + 1
    for item in obj:
        item_type = type(item)
        if item_type in _PRIMITIVE_TYPES:
            continue
        if item_type is dict:
            if not _is_clean_json_dict(item, sqlalchemy_safe, next_depth):
                return False
            continue
        if item_type is list:
            if not _is_clean_json_list(item, sqlalchemy_safe, next_depth):
                return False
            continue
        return False
    return True


def _is_clean_json_dict(
    obj: dict[Any, Any], sqlalchemy_safe: bool, depth: int = 0
) -> bool:
    if depth >= 32:
        return False
    next_depth = depth + 1
    for key, value in obj.items():
        if type(key) is not str or (
            sqlalchemy_safe and key and key[0] == "_" and key.startswith("_sa")
        ):
            return False
        val_type = type(value)
        if val_type in _PRIMITIVE_TYPES:
            continue
        if val_type is dict:
            if not _is_clean_json_dict(value, sqlalchemy_safe, next_depth):
                return False
            continue
        if val_type is list:
            if not _is_clean_json_list(value, sqlalchemy_safe, next_depth):
                return False
            continue
        return False
    return True


def _clean_json_list_exclude_none(
    obj: list[Any], sqlalchemy_safe: bool, depth: int = 0
) -> Any:
    if depth >= 32:
        return _CLEAN_COW_BAILOUT
    next_depth = depth + 1
    copied: list[Any] | None = None
    for idx, item in enumerate(obj):
        item_type = type(item)
        if item_type in _PRIMITIVE_TYPES:
            if copied is not None:
                copied.append(item)
            continue
        if item_type is dict:
            cleaned = _clean_json_dict_exclude_none(item, sqlalchemy_safe, next_depth)
            if cleaned is _CLEAN_COW_BAILOUT:
                return _CLEAN_COW_BAILOUT
            if copied is not None:
                copied.append(cleaned)
            elif cleaned is not item:
                copied = obj[:idx]
                copied.append(cleaned)
            continue
        if item_type is list:
            cleaned = _clean_json_list_exclude_none(item, sqlalchemy_safe, next_depth)
            if cleaned is _CLEAN_COW_BAILOUT:
                return _CLEAN_COW_BAILOUT
            if copied is not None:
                copied.append(cleaned)
            elif cleaned is not item:
                copied = obj[:idx]
                copied.append(cleaned)
            continue
        return _CLEAN_COW_BAILOUT
    return copied if copied is not None else obj


def _clean_json_dict_exclude_none(
    obj: dict[Any, Any], sqlalchemy_safe: bool, depth: int = 0
) -> Any:
    if depth >= 32:
        return _CLEAN_COW_BAILOUT
    next_depth = depth + 1
    copied: dict[Any, Any] | None = None
    for key, value in obj.items():
        if type(key) is not str:
            return _CLEAN_COW_BAILOUT
        if value is None or (
            sqlalchemy_safe and key and key[0] == "_" and key.startswith("_sa")
        ):
            if copied is None:
                copied = {}
                for prev_k, prev_v in obj.items():
                    if prev_k is key:
                        break
                    copied[prev_k] = prev_v
            continue
        val_type = type(value)
        if val_type in _NON_NONE_PRIMITIVE_TYPES:
            if copied is not None:
                copied[key] = value
            continue
        if val_type is dict:
            cleaned = _clean_json_dict_exclude_none(value, sqlalchemy_safe, next_depth)
            if cleaned is _CLEAN_COW_BAILOUT:
                return _CLEAN_COW_BAILOUT
            if copied is not None:
                copied[key] = cleaned
            elif cleaned is not value:
                copied = {}
                for prev_k, prev_v in obj.items():
                    if prev_k is key:
                        break
                    copied[prev_k] = prev_v
                copied[key] = cleaned
            continue
        if val_type is list:
            cleaned = _clean_json_list_exclude_none(value, sqlalchemy_safe, next_depth)
            if cleaned is _CLEAN_COW_BAILOUT:
                return _CLEAN_COW_BAILOUT
            if copied is not None:
                copied[key] = cleaned
            elif cleaned is not value:
                copied = {}
                for prev_k, prev_v in obj.items():
                    if prev_k is key:
                        break
                    copied[prev_k] = prev_v
                copied[key] = cleaned
            continue
        return _CLEAN_COW_BAILOUT
    return copied if copied is not None else obj


def _encode_sequence(
    obj: Any,
    include: Any,
    exclude: Any,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None,
    sqlalchemy_safe: bool,
) -> list[Any]:
    if custom_encoder is None:
        if (
            include is None
            and exclude is None
            and not exclude_none
            and (type(obj) is list or type(obj) is tuple)
            and obj
            and type(
                first_dc := getattr(
                    (first_type := type(obj[0])), "__dataclass_fields__", None
                )
            )
            is dict
            and not isinstance(obj[0], type)
        ):
            first_names, first_can_fast = _get_dataclass_field_names(
                first_type, first_dc
            )
            if first_can_fast:
                return [
                    _encode_dataclass(
                        item,
                        first_names,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        sqlalchemy_safe,
                    )
                    if type(item) is first_type
                    else _jsonable_encoder(
                        item,
                        None,
                        None,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        False,
                        None,
                        sqlalchemy_safe,
                    )
                    for item in obj
                ]
        elif (
            include is None
            and exclude is None
            and (type(obj) is list or type(obj) is tuple)
            and obj
            and isinstance(obj[0], BaseModel)
        ):
            out_models: list[Any] = []
            for item in obj:
                if isinstance(item, BaseModel):
                    dumped = item.model_dump(
                        mode="json",
                        by_alias=by_alias,
                        exclude_unset=exclude_unset,
                        exclude_none=exclude_none,
                        exclude_defaults=exclude_defaults,
                    )
                    if type(dumped) is dict:
                        if not exclude_none:
                            if _is_clean_json_dict(dumped, sqlalchemy_safe):
                                out_models.append(dumped)
                                continue
                        else:
                            cleaned = _clean_json_dict_exclude_none(
                                dumped, sqlalchemy_safe
                            )
                            if cleaned is not _CLEAN_COW_BAILOUT:
                                out_models.append(cleaned)
                                continue
                    out_models.append(
                        _jsonable_encoder(
                            dumped,
                            None,
                            None,
                            True,
                            False,
                            exclude_defaults,
                            exclude_none,
                            None,
                            sqlalchemy_safe,
                        )
                    )
                else:
                    out_models.append(
                        _jsonable_encoder(
                            item,
                            None,
                            None,
                            by_alias,
                            exclude_unset,
                            exclude_defaults,
                            exclude_none,
                            None,
                            sqlalchemy_safe,
                        )
                    )
            return out_models
        return [
            item
            if (item_type := type(item)) in _PRIMITIVE_TYPES
            else (
                _encode_dict(
                    item,
                    include,
                    exclude,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    exclude_none,
                    None,
                    sqlalchemy_safe,
                )
                if item_type is dict
                else (
                    direct_encoder(item)
                    if item_type in _DIRECT_EXACT_ENCODER_TYPES
                    and (direct_encoder := ENCODERS_BY_TYPE.get(item_type)) is not None
                    else _jsonable_encoder(
                        item,
                        include,
                        exclude,
                        by_alias,
                        exclude_unset,
                        exclude_defaults,
                        exclude_none,
                        None,
                        sqlalchemy_safe,
                    )
                )
            )
            for item in obj
        ]
    return [
        _jsonable_encoder(
            item,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
        for item in obj
    ]


def _jsonable_encoder(
    obj: Any,
    include: Any,
    exclude: Any,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    custom_encoder: dict[Any, Callable[[Any], Any]] | None,
    sqlalchemy_safe: bool,
) -> Any:
    obj_type = type(obj)
    if custom_encoder is not None:
        encoder = custom_encoder.get(obj_type)
        if encoder is not None:
            return encoder(obj)
        for encoder_type, encoder_instance in custom_encoder.items():
            if isinstance(obj, encoder_type):
                return encoder_instance(obj)
    if obj_type in _PRIMITIVE_TYPES:
        return obj
    if obj_type is dict:
        return _encode_dict(
            obj,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if obj_type is list or obj_type is tuple:
        return _encode_sequence(
            obj,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if (
        custom_encoder is None
        and obj_type in _DIRECT_EXACT_ENCODER_TYPES
        and (direct_encoder := ENCODERS_BY_TYPE.get(obj_type)) is not None
    ):
        return direct_encoder(obj)
    if isinstance(obj, BaseModel):
        obj_dict = obj.model_dump(
            mode="json",
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_none=exclude_none,
            exclude_defaults=exclude_defaults,
        )
        if type(obj_dict) is dict:
            if not exclude_none:
                if _is_clean_json_dict(obj_dict, sqlalchemy_safe):
                    return obj_dict
            else:
                cleaned = _clean_json_dict_exclude_none(obj_dict, sqlalchemy_safe)
                if cleaned is not _CLEAN_COW_BAILOUT:
                    return cleaned
        return _jsonable_encoder(
            obj_dict,
            None,
            None,
            True,
            False,
            exclude_defaults,
            exclude_none,
            None,
            sqlalchemy_safe,
        )
    dc_fields_map = getattr(obj_type, "__dataclass_fields__", _MISSING_ATTR)
    if dc_fields_map is not _MISSING_ATTR and not isinstance(obj, type):
        if type(dc_fields_map) is dict:
            field_names, can_fast_encode = _get_dataclass_field_names(
                obj_type, dc_fields_map
            )
            if (
                can_fast_encode
                and custom_encoder is None
                and include is None
                and exclude is None
                and not exclude_none
            ):
                return _encode_dataclass(
                    obj,
                    field_names,
                    by_alias,
                    exclude_unset,
                    exclude_defaults,
                    sqlalchemy_safe,
                )
            obj_dict = {name: getattr(obj, name) for name in field_names}
        else:
            obj_dict = {
                field.name: getattr(obj, field.name)
                for field in dataclasses.fields(obj)
            }
        return _jsonable_encoder(
            obj_dict,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if isinstance(obj, Enum):
        value = obj.value
        if type(value) in _PRIMITIVE_TYPES:
            return value
        return _jsonable_encoder(
            value,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if isinstance(obj, PurePath):
        return str(obj)
    if isinstance(obj, (str, int, float, type(None))):
        return obj
    if isinstance(obj, PydanticUndefinedType):
        return None
    if isinstance(obj, dict):
        return _encode_dict(
            obj,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )
    if isinstance(obj, _SEQUENCE_TYPES):
        return _encode_sequence(
            obj,
            include,
            exclude,
            by_alias,
            exclude_unset,
            exclude_defaults,
            exclude_none,
            custom_encoder,
            sqlalchemy_safe,
        )

    if obj_type in ENCODERS_BY_TYPE:
        return ENCODERS_BY_TYPE[obj_type](obj)
    for encoder, classes_tuple in encoders_by_class_tuples.items():
        if isinstance(obj, classes_tuple):
            return encoder(obj)
    if is_pydantic_v1_model_instance(obj):
        raise PydanticV1NotSupportedError(
            "pydantic.v1 models are no longer supported by FastAPI."
            f" Please update the model {obj!r}."
        )
    try:
        data = dict(obj)
    except Exception as e:
        errors: list[Exception] = []
        errors.append(e)
        try:
            data = vars(obj)
        except Exception as e:
            errors.append(e)
            raise ValueError(errors) from e
    return _jsonable_encoder(
        data,
        include,
        exclude,
        by_alias,
        exclude_unset,
        exclude_defaults,
        exclude_none,
        custom_encoder,
        sqlalchemy_safe,
    )


def jsonable_encoder(
    obj: Annotated[
        Any,
        Doc(
            """
            The input object to convert to JSON.
            """
        ),
    ],
    include: Annotated[
        IncEx | None,
        Doc(
            """
            Pydantic's `include` parameter, passed to Pydantic models to set the
            fields to include.
            """
        ),
    ] = None,
    exclude: Annotated[
        IncEx | None,
        Doc(
            """
            Pydantic's `exclude` parameter, passed to Pydantic models to set the
            fields to exclude.
            """
        ),
    ] = None,
    by_alias: Annotated[
        bool,
        Doc(
            """
            Pydantic's `by_alias` parameter, passed to Pydantic models to define if
            the output should use the alias names (when provided) or the Python
            attribute names. In an API, if you set an alias, it's probably because you
            want to use it in the result, so you probably want to leave this set to
            `True`.
            """
        ),
    ] = True,
    exclude_unset: Annotated[
        bool,
        Doc(
            """
            Pydantic's `exclude_unset` parameter, passed to Pydantic models to define
            if it should exclude from the output the fields that were not explicitly
            set (and that only had their default values).
            """
        ),
    ] = False,
    exclude_defaults: Annotated[
        bool,
        Doc(
            """
            Pydantic's `exclude_defaults` parameter, passed to Pydantic models to define
            if it should exclude from the output the fields that had the same default
            value, even when they were explicitly set.
            """
        ),
    ] = False,
    exclude_none: Annotated[
        bool,
        Doc(
            """
            Pydantic's `exclude_none` parameter, passed to Pydantic models to define
            if it should exclude from the output any fields that have a `None` value.
            """
        ),
    ] = False,
    custom_encoder: Annotated[
        dict[Any, Callable[[Any], Any]] | None,
        Doc(
            """
            Pydantic's `custom_encoder` parameter, passed to Pydantic models to define
            a custom encoder.
            """
        ),
    ] = None,
    sqlalchemy_safe: Annotated[
        bool,
        Doc(
            """
            Exclude from the output any fields that start with the name `_sa`.

            This is mainly a hack for compatibility with SQLAlchemy objects, they
            store internal SQLAlchemy-specific state in attributes named with `_sa`,
            and those objects can't (and shouldn't be) serialized to JSON.
            """
        ),
    ] = True,
) -> Any:
    """
    Convert any object to something that can be encoded in JSON.

    This is used internally by FastAPI to make sure anything you return can be
    encoded as JSON before it is sent to the client.

    You can also use it yourself, for example to convert objects before saving them
    in a database that supports only JSON.

    Read more about it in the
    [FastAPI docs for JSON Compatible Encoder](https://fastapi.tiangolo.com/tutorial/encoder/).
    """
    if not custom_encoder and type(obj) in _PRIMITIVE_TYPES:
        return obj
    normalized_custom_encoder = custom_encoder if custom_encoder else None
    normalized_include: Any = (
        set(include)
        if include is not None and not isinstance(include, (set, dict))
        else include
    )
    normalized_exclude: Any = (
        set(exclude)
        if exclude is not None and not isinstance(exclude, (set, dict))
        else exclude
    )
    return _jsonable_encoder(
        obj,
        normalized_include,
        normalized_exclude,
        by_alias,
        exclude_unset,
        exclude_defaults,
        exclude_none,
        normalized_custom_encoder,
        sqlalchemy_safe,
    )
