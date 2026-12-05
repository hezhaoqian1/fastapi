import re
import warnings
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Annotated, Any, Literal

from fastapi.concurrency import _DependencyConcurrency
from fastapi.exceptions import FastAPIDeprecationWarning
from fastapi.openapi._example import Example
from pydantic import AliasChoices, AliasPath, Discriminator
from pydantic.fields import FieldInfo
from typing_extensions import deprecated

from ._compat import (
    Undefined,
)
from .datastructures import _Unset


class ParamTypes(Enum):
    query = "query"
    header = "header"
    path = "path"
    cookie = "cookie"


class Param(FieldInfo):  # type: ignore[misc]  # ty: ignore[subclass-of-final-class]
    in_: ParamTypes

    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        if example is not _Unset:
            warnings.warn(
                "`example` has been deprecated, please use `examples` instead",
                category=FastAPIDeprecationWarning,
                stacklevel=4,
            )
        self.example = example
        self.include_in_schema = include_in_schema
        self.openapi_examples = openapi_examples
        if regex is not None:
            warnings.warn(
                "`regex` has been deprecated, please use `pattern` instead",
                category=FastAPIDeprecationWarning,
                stacklevel=4,
            )

        if serialization_alias in (_Unset, None) and isinstance(alias, str):
            serialization_alias = alias
        if validation_alias in (_Unset, None):
            validation_alias = alias
        pattern_value = pattern or regex

        if (
            default is not _Unset
            and annotation is not _Unset
            and default_factory is _Unset
            and alias is _Unset
            and alias_priority is _Unset
            and validation_alias is _Unset
            and serialization_alias is _Unset
            and title is _Unset
            and description is _Unset
            and gt is None
            and ge is None
            and lt is None
            and le is None
            and min_length is None
            and max_length is None
            and pattern_value is None
            and discriminator is _Unset
            and strict is _Unset
            and validate_default is _Unset
            and union_mode is _Unset
            and fail_fast is _Unset
            and multiple_of is _Unset
            and allow_inf_nan is _Unset
            and max_digits is _Unset
            and decimal_places is _Unset
            and examples is _Unset
            and deprecated is _Unset
            and json_schema_extra is _Unset
        ):
            if (
                _CAN_FAST_BARE_FIELD_INFO
                and type(self) in _EXACT_PARAM_CLASSES
                and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
            ):
                _init_bare_field_info_slots(self, annotation, default)
                return
            super().__init__(default=default, annotation=annotation)
            return

        use_kwargs: dict[str, Any] = {}
        if default is not _Unset:
            use_kwargs["default"] = default
        if annotation is not _Unset:
            use_kwargs["annotation"] = annotation
        if default_factory is not _Unset:
            use_kwargs["default_factory"] = default_factory
        if alias is not _Unset:
            use_kwargs["alias"] = alias
        if alias_priority is not _Unset:
            use_kwargs["alias_priority"] = alias_priority
        if validation_alias is not _Unset:
            use_kwargs["validation_alias"] = validation_alias
        if serialization_alias is not _Unset:
            use_kwargs["serialization_alias"] = serialization_alias
        if title is not _Unset:
            use_kwargs["title"] = title
        if description is not _Unset:
            use_kwargs["description"] = description
        if examples is not _Unset:
            use_kwargs["examples"] = examples
        if gt is not None:
            use_kwargs["gt"] = gt
        if ge is not None:
            use_kwargs["ge"] = ge
        if lt is not None:
            use_kwargs["lt"] = lt
        if le is not None:
            use_kwargs["le"] = le
        if min_length is not None:
            use_kwargs["min_length"] = min_length
        if max_length is not None:
            use_kwargs["max_length"] = max_length
        if pattern_value is not None:
            use_kwargs["pattern"] = pattern_value
        if discriminator is not _Unset:
            use_kwargs["discriminator"] = discriminator
        if strict is not _Unset:
            use_kwargs["strict"] = strict
        if validate_default is not _Unset:
            use_kwargs["validate_default"] = validate_default
        if union_mode is not _Unset:
            use_kwargs["union_mode"] = union_mode
        if fail_fast is not _Unset:
            use_kwargs["fail_fast"] = fail_fast
        if multiple_of is not _Unset:
            use_kwargs["multiple_of"] = multiple_of
        if allow_inf_nan is not _Unset:
            use_kwargs["allow_inf_nan"] = allow_inf_nan
        if max_digits is not _Unset:
            use_kwargs["max_digits"] = max_digits
        if decimal_places is not _Unset:
            use_kwargs["decimal_places"] = decimal_places
        if deprecated is not _Unset:
            use_kwargs["deprecated"] = deprecated
        if json_schema_extra is not _Unset:
            use_kwargs["json_schema_extra"] = json_schema_extra

        super().__init__(**use_kwargs)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.default})"


class Path(Param):  # type: ignore[misc]
    in_ = ParamTypes.path

    def __init__(
        self,
        default: Any = ...,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        assert default is ..., "Path parameters cannot have a default value"
        self.in_ = self.in_
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


class Query(Param):  # type: ignore[misc]
    in_ = ParamTypes.query

    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


class Header(Param):  # type: ignore[misc]
    in_ = ParamTypes.header

    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        convert_underscores: bool = True,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        self.convert_underscores = convert_underscores
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


class Cookie(Param):  # type: ignore[misc]
    in_ = ParamTypes.cookie

    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


class Body(FieldInfo):  # type: ignore[misc]  # ty: ignore[subclass-of-final-class]
    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        embed: bool | None = None,
        media_type: str = "application/json",
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        self.embed = embed
        self.media_type = media_type
        if example is not _Unset:
            warnings.warn(
                "`example` has been deprecated, please use `examples` instead",
                category=FastAPIDeprecationWarning,
                stacklevel=4,
            )
        self.example = example
        self.include_in_schema = include_in_schema
        self.openapi_examples = openapi_examples
        if regex is not None:
            warnings.warn(
                "`regex` has been deprecated, please use `pattern` instead",
                category=FastAPIDeprecationWarning,
                stacklevel=4,
            )
        if serialization_alias in (_Unset, None) and isinstance(alias, str):
            serialization_alias = alias
        if validation_alias in (_Unset, None):
            validation_alias = alias
        pattern_value = pattern or regex

        if (
            default is not _Unset
            and annotation is not _Unset
            and default_factory is _Unset
            and alias is _Unset
            and alias_priority is _Unset
            and validation_alias is _Unset
            and serialization_alias is _Unset
            and title is _Unset
            and description is _Unset
            and gt is None
            and ge is None
            and lt is None
            and le is None
            and min_length is None
            and max_length is None
            and pattern_value is None
            and discriminator is _Unset
            and strict is _Unset
            and validate_default is _Unset
            and union_mode is _Unset
            and fail_fast is _Unset
            and multiple_of is _Unset
            and allow_inf_nan is _Unset
            and max_digits is _Unset
            and decimal_places is _Unset
            and examples is _Unset
            and deprecated is _Unset
            and json_schema_extra is _Unset
        ):
            if (
                _CAN_FAST_BARE_FIELD_INFO
                and type(self) in _EXACT_PARAM_CLASSES
                and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
            ):
                _init_bare_field_info_slots(self, annotation, default)
                return
            super().__init__(default=default, annotation=annotation)
            return

        use_kwargs: dict[str, Any] = {}
        if default is not _Unset:
            use_kwargs["default"] = default
        if annotation is not _Unset:
            use_kwargs["annotation"] = annotation
        if default_factory is not _Unset:
            use_kwargs["default_factory"] = default_factory
        if alias is not _Unset:
            use_kwargs["alias"] = alias
        if alias_priority is not _Unset:
            use_kwargs["alias_priority"] = alias_priority
        if validation_alias is not _Unset:
            use_kwargs["validation_alias"] = validation_alias
        if serialization_alias is not _Unset:
            use_kwargs["serialization_alias"] = serialization_alias
        if title is not _Unset:
            use_kwargs["title"] = title
        if description is not _Unset:
            use_kwargs["description"] = description
        if examples is not _Unset:
            use_kwargs["examples"] = examples
        if gt is not None:
            use_kwargs["gt"] = gt
        if ge is not None:
            use_kwargs["ge"] = ge
        if lt is not None:
            use_kwargs["lt"] = lt
        if le is not None:
            use_kwargs["le"] = le
        if min_length is not None:
            use_kwargs["min_length"] = min_length
        if max_length is not None:
            use_kwargs["max_length"] = max_length
        if pattern_value is not None:
            use_kwargs["pattern"] = pattern_value
        if discriminator is not _Unset:
            use_kwargs["discriminator"] = discriminator
        if strict is not _Unset:
            use_kwargs["strict"] = strict
        if validate_default is not _Unset:
            use_kwargs["validate_default"] = validate_default
        if union_mode is not _Unset:
            use_kwargs["union_mode"] = union_mode
        if fail_fast is not _Unset:
            use_kwargs["fail_fast"] = fail_fast
        if multiple_of is not _Unset:
            use_kwargs["multiple_of"] = multiple_of
        if allow_inf_nan is not _Unset:
            use_kwargs["allow_inf_nan"] = allow_inf_nan
        if max_digits is not _Unset:
            use_kwargs["max_digits"] = max_digits
        if decimal_places is not _Unset:
            use_kwargs["decimal_places"] = decimal_places
        if deprecated is not _Unset:
            use_kwargs["deprecated"] = deprecated
        if json_schema_extra is not _Unset:
            use_kwargs["json_schema_extra"] = json_schema_extra

        super().__init__(**use_kwargs)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.default})"


class Form(Body):  # type: ignore[misc]
    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        media_type: str = "application/x-www-form-urlencoded",
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            media_type=media_type,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


class File(Form):  # type: ignore[misc]
    def __init__(
        self,
        default: Any = Undefined,
        *,
        default_factory: Callable[[], Any] | None = _Unset,
        annotation: Any | None = None,
        media_type: str = "multipart/form-data",
        alias: str | None = _Unset,
        alias_priority: int | None = _Unset,
        validation_alias: str | AliasPath | AliasChoices | None = _Unset,
        serialization_alias: str | None = _Unset,
        title: str | None = _Unset,
        description: str | None = _Unset,
        gt: float | None = None,
        ge: float | None = None,
        lt: float | None = None,
        le: float | None = None,
        min_length: int | None = None,
        max_length: int | None = None,
        pattern: str | re.Pattern[str] | None = None,
        regex: Annotated[
            str | None,
            deprecated(
                "Deprecated in FastAPI 0.100.0 and Pydantic v2, use `pattern` instead."
            ),
        ] = None,
        discriminator: str | Discriminator | None = _Unset,
        strict: bool | None = _Unset,
        validate_default: bool | None = _Unset,
        union_mode: Literal["smart", "left_to_right"] | None = _Unset,
        fail_fast: bool | None = _Unset,
        multiple_of: float | None = _Unset,
        allow_inf_nan: bool | None = _Unset,
        max_digits: int | None = _Unset,
        decimal_places: int | None = _Unset,
        examples: list[Any] | None = _Unset,
        example: Annotated[
            Any | None,
            deprecated(
                "Deprecated in OpenAPI 3.1.0 that now uses JSON Schema 2020-12, "
                "although still supported. Use examples instead."
            ),
        ] = _Unset,
        openapi_examples: dict[str, Example] | None = None,
        deprecated: deprecated | str | bool | None = _Unset,
        include_in_schema: bool = True,
        json_schema_extra: dict[str, Any]
        | Callable[[dict[str, Any]], None]
        | None = _Unset,
    ):
        super().__init__(
            default=default,
            default_factory=default_factory,
            annotation=annotation,
            media_type=media_type,
            alias=alias,
            alias_priority=alias_priority,
            validation_alias=validation_alias,
            serialization_alias=serialization_alias,
            title=title,
            description=description,
            gt=gt,
            ge=ge,
            lt=lt,
            le=le,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            regex=regex,
            discriminator=discriminator,
            validate_default=validate_default,
            union_mode=union_mode,
            fail_fast=fail_fast,
            strict=strict,
            multiple_of=multiple_of,
            allow_inf_nan=allow_inf_nan,
            max_digits=max_digits,
            decimal_places=decimal_places,
            deprecated=deprecated,
            example=example,
            examples=examples,
            openapi_examples=openapi_examples,
            include_in_schema=include_in_schema,
            json_schema_extra=json_schema_extra,
        )


@dataclass(frozen=True)
class Depends:
    dependency: Callable[..., Any] | None = None
    use_cache: bool = True
    scope: Literal["function", "request"] | None = None
    max_concurrency: int | None = field(default=None, kw_only=True)
    # Identity prevents typing.Annotated from merging independent declarations.
    # Keep this init field so dataclasses.replace preserves it when inferring
    # the dependency callable from an annotation.
    _concurrency: _DependencyConcurrency | None = field(
        default=None, repr=False, kw_only=True
    )

    def __post_init__(self) -> None:
        if self.max_concurrency is None:
            object.__setattr__(self, "_concurrency", None)
            return
        if type(self.max_concurrency) is not int or self.max_concurrency < 1:
            raise ValueError("max_concurrency must be a positive integer or None")
        # A replacement with a different limit needs separate accounting.
        if (
            self._concurrency is None
            or self._concurrency.max_concurrency != self.max_concurrency
        ):
            object.__setattr__(
                self, "_concurrency", _DependencyConcurrency(self.max_concurrency)
            )


@dataclass(frozen=True)
class Security(Depends):
    scopes: Sequence[str] | None = None


_DEFAULT_FIELD_INFO_INIT: Any = FieldInfo.__init__
_DEFAULT_FIELD_INFO_NEW: Any = FieldInfo.__new__
_DEFAULT_PARAM_INIT: Any = Param.__init__
_DEFAULT_PATH_INIT: Any = Path.__init__
_DEFAULT_QUERY_INIT: Any = Query.__init__
_DEFAULT_BODY_INIT: Any = Body.__init__
_DEFAULT_FORM_INIT: Any = Form.__init__
_DEFAULT_FILE_INIT: Any = File.__init__
_DEFAULT_PATH_CLS: Any = Path
_DEFAULT_QUERY_CLS: Any = Query
_DEFAULT_BODY_CLS: Any = Body
_DEFAULT_FILE_CLS: Any = File
_EXACT_PARAM_CLASSES: frozenset[type[Any]] = frozenset(
    {Param, Path, Query, Header, Cookie, Body, Form, File}
)
_IMMUTABLE_SLOT_VALUE_TYPES: frozenset[type[Any]] = frozenset(
    {bool, int, str, type(None)}
)
_DYNAMIC_FIELD_INFO_SLOTS: frozenset[str] = frozenset(
    {"annotation", "default", "metadata", "_qualifiers", "_attributes_set"}
)
_FIELD_INFO_FIXED_SETTERS: tuple[tuple[Callable[[Any, Any], None], Any], ...] = ()
_SET_FI_ANNOTATION: Any = None
_SET_FI_DEFAULT: Any = None
_SET_FI_METADATA: Any = None
_SET_FI_QUALIFIERS: Any = None
_SET_FI_ATTRIBUTES_SET: Any = None
_CAN_FAST_BARE_FIELD_INFO: bool = False


def _init_bare_field_info_slots(obj: Any, annotation: Any, default: Any) -> None:
    for setter, val in _FIELD_INFO_FIXED_SETTERS:
        setter(obj, val)
    _SET_FI_METADATA(obj, [])
    _SET_FI_QUALIFIERS(obj, set())
    attrs: dict[str, Any] = {}
    if annotation is Undefined:
        _SET_FI_ANNOTATION(obj, None)
    else:
        _SET_FI_ANNOTATION(obj, annotation)
        attrs["annotation"] = annotation
    if default is Undefined or default is ...:
        _SET_FI_DEFAULT(obj, Undefined)
    else:
        _SET_FI_DEFAULT(obj, default)
        attrs["default"] = default
    _SET_FI_ATTRIBUTES_SET(obj, attrs)


def _setup_fast_bare_field_info() -> bool:
    global _FIELD_INFO_FIXED_SETTERS
    global _SET_FI_ANNOTATION
    global _SET_FI_DEFAULT
    global _SET_FI_METADATA
    global _SET_FI_QUALIFIERS
    global _SET_FI_ATTRIBUTES_SET
    try:
        slots = getattr(FieldInfo, "__slots__", ())
        if not slots or not _DYNAMIC_FIELD_INFO_SLOTS.issubset(slots):
            return False
        probe = FieldInfo(annotation=int)
        fi_dict = FieldInfo.__dict__
        fixed: list[tuple[Callable[[Any, Any], None], Any]] = []
        for slot_name in slots:
            descr = fi_dict.get(slot_name)
            if descr is None or not hasattr(descr, "__set__"):
                return False
            if slot_name in _DYNAMIC_FIELD_INFO_SLOTS:
                continue
            val = getattr(probe, slot_name)
            if type(val) not in _IMMUTABLE_SLOT_VALUE_TYPES and val is not Undefined:
                return False
            fixed.append((descr.__set__, val))
        _FIELD_INFO_FIXED_SETTERS = tuple(fixed)
        _SET_FI_ANNOTATION = fi_dict["annotation"].__set__
        _SET_FI_DEFAULT = fi_dict["default"].__set__
        _SET_FI_METADATA = fi_dict["metadata"].__set__
        _SET_FI_QUALIFIERS = fi_dict["_qualifiers"].__set__
        _SET_FI_ATTRIBUTES_SET = fi_dict["_attributes_set"].__set__

        checks: list[tuple[Any, Any, Any, dict[str, Any]]] = [
            (
                Path(annotation=int),
                int,
                Undefined,
                {
                    "in_": ParamTypes.path,
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                Query(annotation=int),
                int,
                Undefined,
                {
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                Query(annotation=int, default=...),
                int,
                ...,
                {
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                Query(annotation=int, default=None),
                int,
                None,
                {
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                Query(annotation=Undefined),
                Undefined,
                Undefined,
                {
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                Body(annotation=int),
                int,
                Undefined,
                {
                    "embed": None,
                    "media_type": "application/json",
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
            (
                File(annotation=bytes),
                bytes,
                Undefined,
                {
                    "embed": None,
                    "media_type": "multipart/form-data",
                    "example": _Unset,
                    "include_in_schema": True,
                    "openapi_examples": None,
                },
            ),
        ]
        for ref_obj, ann, dflt, exp_dict in checks:
            fast_obj = object.__new__(type(ref_obj))
            _init_bare_field_info_slots(fast_obj, ann, dflt)
            fast_obj.__dict__ = dict(exp_dict)
            if fast_obj.__dict__ != ref_obj.__dict__:
                return False
            for slot_name in slots:
                fv = getattr(fast_obj, slot_name)
                rv = getattr(ref_obj, slot_name)
                if type(fv) is not type(rv) or fv != rv:
                    return False
                if slot_name == "_attributes_set" and list(fv.keys()) != list(
                    rv.keys()
                ):
                    return False
        fi_ref = FieldInfo(annotation=int, default=Undefined, alias=None)
        fi_fast = object.__new__(FieldInfo)
        _init_bare_field_info_slots(fi_fast, int, Undefined)
        fi_fast._attributes_set["alias"] = None
        for slot_name in slots:
            fv = getattr(fi_fast, slot_name)
            rv = getattr(fi_ref, slot_name)
            if type(fv) is not type(rv) or fv != rv:
                return False
            if slot_name == "_attributes_set" and list(fv.keys()) != list(rv.keys()):
                return False
        return True
    except Exception:
        return False


_CAN_FAST_BARE_FIELD_INFO = _setup_fast_bare_field_info()


def _new_default_path(annotation: Any) -> Path:
    if (
        _CAN_FAST_BARE_FIELD_INFO
        and annotation is not _Unset
        and Path is _DEFAULT_PATH_CLS
        and Path.__init__ is _DEFAULT_PATH_INIT
        and Param.__init__ is _DEFAULT_PARAM_INIT
        and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
        and Path.__new__ is _DEFAULT_FIELD_INFO_NEW
    ):
        obj = object.__new__(Path)
        _init_bare_field_info_slots(obj, annotation, Undefined)
        obj.__dict__ = {
            "in_": Path.in_,
            "example": _Unset,
            "include_in_schema": True,
            "openapi_examples": None,
        }
        return obj
    return Path(annotation=annotation)


def _new_default_query(annotation: Any, default: Any) -> Query:
    if (
        _CAN_FAST_BARE_FIELD_INFO
        and annotation is not _Unset
        and default is not _Unset
        and Query is _DEFAULT_QUERY_CLS
        and Query.__init__ is _DEFAULT_QUERY_INIT
        and Param.__init__ is _DEFAULT_PARAM_INIT
        and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
        and Query.__new__ is _DEFAULT_FIELD_INFO_NEW
    ):
        obj = object.__new__(Query)
        _init_bare_field_info_slots(obj, annotation, default)
        obj.__dict__ = {
            "example": _Unset,
            "include_in_schema": True,
            "openapi_examples": None,
        }
        return obj
    return Query(annotation=annotation, default=default)


def _new_default_body(annotation: Any, default: Any) -> Body:
    if (
        _CAN_FAST_BARE_FIELD_INFO
        and annotation is not _Unset
        and default is not _Unset
        and Body is _DEFAULT_BODY_CLS
        and Body.__init__ is _DEFAULT_BODY_INIT
        and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
        and Body.__new__ is _DEFAULT_FIELD_INFO_NEW
    ):
        obj = object.__new__(Body)
        _init_bare_field_info_slots(obj, annotation, default)
        obj.__dict__ = {
            "embed": None,
            "media_type": "application/json",
            "example": _Unset,
            "include_in_schema": True,
            "openapi_examples": None,
        }
        return obj
    return Body(annotation=annotation, default=default)


def _new_default_file(annotation: Any, default: Any) -> File:
    if (
        _CAN_FAST_BARE_FIELD_INFO
        and annotation is not _Unset
        and default is not _Unset
        and File is _DEFAULT_FILE_CLS
        and File.__init__ is _DEFAULT_FILE_INIT
        and Form.__init__ is _DEFAULT_FORM_INIT
        and Body.__init__ is _DEFAULT_BODY_INIT
        and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
        and File.__new__ is _DEFAULT_FIELD_INFO_NEW
    ):
        obj = object.__new__(File)
        _init_bare_field_info_slots(obj, annotation, default)
        obj.__dict__ = {
            "embed": None,
            "media_type": "multipart/form-data",
            "example": _Unset,
            "include_in_schema": True,
            "openapi_examples": None,
        }
        return obj
    return File(annotation=annotation, default=default)


def _new_default_field_info(annotation: Any, default: Any) -> FieldInfo:
    if (
        _CAN_FAST_BARE_FIELD_INFO
        and annotation is not _Unset
        and default is not _Unset
        and FieldInfo.__init__ is _DEFAULT_FIELD_INFO_INIT
        and FieldInfo.__new__ is _DEFAULT_FIELD_INFO_NEW
    ):
        obj = object.__new__(FieldInfo)
        _init_bare_field_info_slots(obj, annotation, default)
        obj._attributes_set["alias"] = None
        return obj
    return FieldInfo(annotation=annotation, default=default, alias=None)
