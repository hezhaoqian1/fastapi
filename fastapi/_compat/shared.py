import sys
import types
import typing
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import is_dataclass
from typing import (
    Annotated,
    Any,
    TypeGuard,
    TypeVar,
    Union,
    get_args,
    get_origin,
)

from fastapi.types import UnionType
from pydantic import BaseModel
from pydantic.version import VERSION as PYDANTIC_VERSION
from starlette.datastructures import UploadFile

_T = TypeVar("_T")

# Copy from Pydantic: pydantic/_internal/_typing_extra.py
WithArgsTypes: tuple[Any, ...] = (
    typing._GenericAlias,  # type: ignore[attr-defined]  # ty: ignore[unresolved-attribute]
    types.GenericAlias,
    types.UnionType,
)  # pyright: ignore[reportAttributeAccessIssue]

PYDANTIC_VERSION_MINOR_TUPLE = tuple(int(x) for x in PYDANTIC_VERSION.split(".")[:2])


sequence_annotation_to_type = {
    Sequence: list,
    list: list,
    tuple: tuple,
    set: set,
    frozenset: frozenset,
    deque: deque,
}

sequence_types: tuple[type[Any], ...] = tuple(sequence_annotation_to_type.keys())

_SCALAR_SIMPLE_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes, type(None)}
)
_NON_SEQUENCE_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes, type(None), dict, object}
)
_NON_BYTES_SCALAR_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, type(None), object}
)


# Copy of Pydantic: pydantic/_internal/_utils.py with added TypeGuard
def lenient_issubclass(
    cls: Any, class_or_tuple: type[_T] | tuple[type[_T], ...] | None
) -> TypeGuard[type[_T]]:
    try:
        return isinstance(cls, type) and issubclass(cls, class_or_tuple)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    except TypeError:  # pragma: no cover
        if isinstance(cls, WithArgsTypes):
            return False
        raise  # pragma: no cover


def _annotation_is_sequence(annotation: object) -> bool:
    if lenient_issubclass(annotation, (str, bytes)):
        return False
    return lenient_issubclass(annotation, sequence_types)


def field_annotation_is_sequence(annotation: object) -> bool:
    ann_type = type(annotation)
    if ann_type is type:
        if annotation in _NON_SEQUENCE_TYPES:
            return False
        if annotation in sequence_annotation_to_type:
            return True
        return _annotation_is_sequence(annotation)
    if isinstance(annotation, types.UnionType):
        for arg in annotation.__args__:
            if type(arg) is type and arg in _NON_SEQUENCE_TYPES:
                continue
            if field_annotation_is_sequence(arg):
                return True
        return False

    origin = get_origin(annotation)

    if origin is Annotated:
        return field_annotation_is_sequence(get_args(annotation)[0])

    if origin is Union or origin is UnionType:
        for arg in get_args(annotation):
            if field_annotation_is_sequence(arg):
                return True
        return False
    if origin is None:
        return _annotation_is_sequence(annotation)
    return _annotation_is_sequence(annotation) or _annotation_is_sequence(origin)


def value_is_sequence(value: Any) -> bool:
    return isinstance(value, sequence_types) and not isinstance(value, (str, bytes))


def _annotation_is_complex(annotation: object) -> bool:
    return (
        lenient_issubclass(annotation, (BaseModel, Mapping, UploadFile))
        or _annotation_is_sequence(annotation)
        or is_dataclass(annotation)
    )


def field_annotation_is_complex(annotation: object) -> bool:
    ann_type = type(annotation)
    if ann_type is type:
        if annotation in _SCALAR_SIMPLE_TYPES:
            return False
        return _annotation_is_complex(annotation)
    if isinstance(annotation, types.UnionType):
        for arg in annotation.__args__:
            if type(arg) is type and arg in _SCALAR_SIMPLE_TYPES:
                continue
            if field_annotation_is_complex(arg):
                return True
        return False

    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        for arg in get_args(annotation):
            if field_annotation_is_complex(arg):
                return True
        return False

    if origin is Annotated:
        return field_annotation_is_complex(get_args(annotation)[0])

    if origin is None:
        return _annotation_is_complex(annotation)

    return (
        _annotation_is_complex(annotation)
        or _annotation_is_complex(origin)
        or hasattr(origin, "__pydantic_core_schema__")
        or hasattr(origin, "__get_pydantic_core_schema__")
    )


_DEFAULT_FIELD_ANNOTATION_IS_COMPLEX: Any = field_annotation_is_complex


def field_annotation_is_scalar(annotation: Any) -> bool:
    if (
        type(annotation) is type
        and annotation in _SCALAR_SIMPLE_TYPES
        and field_annotation_is_complex is _DEFAULT_FIELD_ANNOTATION_IS_COMPLEX
    ):
        return True
    # handle Ellipsis here to make tuple[int, ...] work nicely
    return annotation is Ellipsis or not field_annotation_is_complex(annotation)


_DEFAULT_FIELD_ANNOTATION_IS_SCALAR: Any = field_annotation_is_scalar


def field_annotation_is_scalar_sequence(annotation: object) -> bool:
    ann_type = type(annotation)
    if ann_type is type and annotation in _NON_SEQUENCE_TYPES:
        return False
    if isinstance(annotation, types.UnionType):
        use_fast_scalar = (
            field_annotation_is_complex is _DEFAULT_FIELD_ANNOTATION_IS_COMPLEX
            and field_annotation_is_scalar is _DEFAULT_FIELD_ANNOTATION_IS_SCALAR
        )
        at_least_one_scalar_sequence = False
        for arg in annotation.__args__:
            if use_fast_scalar and type(arg) is type and arg in _SCALAR_SIMPLE_TYPES:
                continue
            if field_annotation_is_scalar_sequence(arg):
                at_least_one_scalar_sequence = True
                continue
            elif not field_annotation_is_scalar(arg):
                return False
        return at_least_one_scalar_sequence

    origin = get_origin(annotation)

    if origin is Annotated:
        return field_annotation_is_scalar_sequence(get_args(annotation)[0])

    if origin is Union or origin is UnionType:
        at_least_one_scalar_sequence = False
        for arg in get_args(annotation):
            if field_annotation_is_scalar_sequence(arg):
                at_least_one_scalar_sequence = True
                continue
            elif not field_annotation_is_scalar(arg):
                return False
        return at_least_one_scalar_sequence
    if not field_annotation_is_sequence(annotation):
        return False
    for sub_annotation in get_args(annotation):
        if not field_annotation_is_scalar(sub_annotation):
            return False
    return True


def is_bytes_or_nonable_bytes_annotation(annotation: Any) -> bool:
    if annotation is bytes:
        return True
    ann_type = type(annotation)
    if ann_type is type:
        if annotation in _NON_BYTES_SCALAR_TYPES:
            return False
        return issubclass(annotation, bytes)
    if isinstance(annotation, types.UnionType):
        for arg in annotation.__args__:
            if arg is bytes:
                return True
            if type(arg) is type and arg in _NON_BYTES_SCALAR_TYPES:
                continue
            if lenient_issubclass(arg, bytes):
                return True
        return False
    if lenient_issubclass(annotation, bytes):
        return True
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        for arg in get_args(annotation):
            if lenient_issubclass(arg, bytes):
                return True
    return False


def is_uploadfile_or_nonable_uploadfile_annotation(annotation: Any) -> bool:
    if annotation is UploadFile:
        return True
    ann_type = type(annotation)
    if ann_type is type:
        if annotation in _NON_SEQUENCE_TYPES:
            return False
        return issubclass(annotation, UploadFile)
    if isinstance(annotation, types.UnionType):
        for arg in annotation.__args__:
            if arg is UploadFile:
                return True
            if type(arg) is type and arg in _NON_SEQUENCE_TYPES:
                continue
            if lenient_issubclass(arg, UploadFile):
                return True
        return False
    if lenient_issubclass(annotation, UploadFile):
        return True
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        for arg in get_args(annotation):
            if lenient_issubclass(arg, UploadFile):
                return True
    return False


def is_bytes_sequence_annotation(annotation: Any) -> bool:
    ann_type = type(annotation)
    if ann_type is type and annotation in _NON_SEQUENCE_TYPES:
        return False
    if isinstance(annotation, types.UnionType):
        at_least_one = False
        for arg in annotation.__args__:
            if type(arg) is type and arg in _NON_SEQUENCE_TYPES:
                continue
            if is_bytes_sequence_annotation(arg):
                at_least_one = True
        return at_least_one
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        at_least_one = False
        for arg in get_args(annotation):
            if is_bytes_sequence_annotation(arg):
                at_least_one = True
                continue
        return at_least_one
    if not field_annotation_is_sequence(annotation):
        return False
    for sub_annotation in get_args(annotation):
        if not is_bytes_or_nonable_bytes_annotation(sub_annotation):
            return False
    return True


def is_uploadfile_sequence_annotation(annotation: Any) -> bool:
    ann_type = type(annotation)
    if ann_type is type and annotation in _NON_SEQUENCE_TYPES:
        return False
    if isinstance(annotation, types.UnionType):
        at_least_one = False
        for arg in annotation.__args__:
            if type(arg) is type and arg in _NON_SEQUENCE_TYPES:
                continue
            if is_uploadfile_sequence_annotation(arg):
                at_least_one = True
        return at_least_one
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        at_least_one = False
        for arg in get_args(annotation):
            if is_uploadfile_sequence_annotation(arg):
                at_least_one = True
                continue
        return at_least_one
    if not field_annotation_is_sequence(annotation):
        return False
    for sub_annotation in get_args(annotation):
        if not is_uploadfile_or_nonable_uploadfile_annotation(sub_annotation):
            return False
    return True


_pydantic_v1_base_model: type[Any] | None = None


def _get_pydantic_v1_base_model() -> type[Any] | None:
    global _pydantic_v1_base_model
    if _pydantic_v1_base_model is not None:
        return _pydantic_v1_base_model
    # A pydantic.v1 BaseModel instance or subclass can only exist if pydantic.v1
    # has already been imported in this process. Checking sys.modules avoids
    # importing pydantic.v1 (and avoids thread-unsafe warnings.catch_warnings()).
    v1_module = sys.modules.get("pydantic.v1")
    if v1_module is None:
        return None
    v1_base_model = getattr(v1_module, "BaseModel", None)
    if isinstance(v1_base_model, type):
        _pydantic_v1_base_model = v1_base_model
        return v1_base_model
    return None


def is_pydantic_v1_model_instance(obj: Any) -> bool:
    # TODO: remove this function once the required version of Pydantic fully
    # removes pydantic.v1
    v1_base_model = _get_pydantic_v1_base_model()
    return v1_base_model is not None and isinstance(obj, v1_base_model)


def is_pydantic_v1_model_class(cls: Any) -> bool:
    # TODO: remove this function once the required version of Pydantic fully
    # removes pydantic.v1
    v1_base_model = _get_pydantic_v1_base_model()
    return v1_base_model is not None and lenient_issubclass(cls, v1_base_model)


_DEFAULT_IS_PYDANTIC_V1_MODEL_CLASS: Any = is_pydantic_v1_model_class


def annotation_is_pydantic_v1(annotation: Any) -> bool:
    if is_pydantic_v1_model_class is _DEFAULT_IS_PYDANTIC_V1_MODEL_CLASS:
        if _get_pydantic_v1_base_model() is None:
            return False
        ann_type = type(annotation)
        if ann_type is type and annotation in _NON_SEQUENCE_TYPES:
            return False
        if isinstance(annotation, types.UnionType):
            all_non_seq = True
            for arg in annotation.__args__:
                if type(arg) is type and arg in _NON_SEQUENCE_TYPES:
                    continue
                all_non_seq = False
                break
            if all_non_seq:
                return False
    if is_pydantic_v1_model_class(annotation):
        return True
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        for arg in get_args(annotation):
            if is_pydantic_v1_model_class(arg):
                return True
    if field_annotation_is_sequence(annotation):
        for sub_annotation in get_args(annotation):
            if annotation_is_pydantic_v1(sub_annotation):
                return True
    return False
