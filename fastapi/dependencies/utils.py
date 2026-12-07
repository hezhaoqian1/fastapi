import binascii
import dataclasses
import inspect
import operator
import sys
import threading
import types
import weakref
from base64 import b64decode as _DEFAULT_B64DECODE
from collections import deque
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
    Sized,
)
from contextlib import AbstractAsyncContextManager, AsyncExitStack, contextmanager
from copy import copy, deepcopy
from dataclasses import dataclass
from enum import Enum
from functools import partial, reduce
from typing import (
    Annotated,
    Any,
    ForwardRef,
    Literal,
    Union,
    cast,
    get_args,
    get_origin,
    overload,
)

from anyio import CancelScope
from anyio import to_thread as _anyio_to_thread
from fastapi import concurrency as _concurrency_mod
from fastapi import params
from fastapi._compat import (
    ModelField,
    RequiredParam,
    Undefined,
    copy_field_info,
    create_body_model,
    evaluate_forwardref,
    field_annotation_is_scalar,
    field_annotation_is_scalar_sequence,
    field_annotation_is_sequence,
    get_cached_model_fields,
    get_missing_field_error,
    is_bytes_or_nonable_bytes_annotation,
    is_bytes_sequence_annotation,
    is_scalar_field,
    is_uploadfile_or_nonable_uploadfile_annotation,
    is_uploadfile_sequence_annotation,
    lenient_issubclass,
    sequence_types,
    serialize_sequence_value,
    value_is_sequence,
)
from fastapi._compat import shared as _compat_shared
from fastapi._compat.v2 import (
    _ANNOTATED_ALIAS_TYPE,
    _ENUM_METACLASS,
    _FIELD_INFO_SLOT_DESCRIPTORS,
    _MODEL_METACLASS,
    _PYDANTIC_GENERAL_META_TYPE,
    _canonicalize_cacheable_annotation,
    _regenerate_error_with_loc,
)
from fastapi.background import (
    _CAN_FAST_BG_TASK,
    _DEFAULT_FASTAPI_BG_TASKS,
    _DEFAULT_FASTAPI_BG_TASKS_INIT,
    _DEFAULT_STARLETTE_BG_TASK,
    _DEFAULT_STARLETTE_BG_TASKS,
    _DEFAULT_STARLETTE_BG_TASKS_INIT,
    BackgroundTasks,
)
from fastapi.concurrency import (
    _ANYIO_ASYNCIO_CANCEL_SCOPE,
    _DEFAULT_ASYNC_EXIT_STACK,
    _DEFAULT_ASYNC_EXIT_STACK_AEXIT,
    _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT,
    _DEFAULT_ASYNCIO_CS_SHIELD,
    _AsyncCleanupScopeEntry,
    _asynccontextmanager_with_shielded_exit,
    _commit_direct_async_gen_batch,
    _contextmanager_with_concurrency_limit,
    _deferred_contextmanager_in_threadpool,
    _DependencyConcurrency,
    _DirectAsyncGenBatch,
    _DirectAsyncGenCM,
    _enter_direct_async_gen_batched,
    _enter_direct_async_gen_fallback,
    _prepare_direct_async_gen_batch,
    _prepare_request_async_gen_batch,
    _push_direct_async_gen_fallback,
    asynccontextmanager,
    contextmanager_in_threadpool,
)
from fastapi.datastructures import DefaultPlaceholder
from fastapi.dependencies import models as _dep_models
from fastapi.dependencies.models import (
    _CALL_ASYNC_GEN,
    _CALL_CORO,
    _CALL_GEN,
    Dependant,
    _DependantRuntimeCache,
    _get_cache_key,
    _get_dependant_runtime_cache,
    _impartial,
    _is_any_gen_callable_fast,
    _is_async_gen_callable,
    _is_gen_callable,
    _KeyedWeakRef,
    _new_dependant_slotted,
    _ScopeTrackedList,
    _unwrapped_call,
    _UsesScopesCache,
)
from fastapi.exceptions import DependencyScopeError, FastAPIError
from fastapi.logger import logger
from fastapi.security._scopes import SecurityScopes
from fastapi.security.base import SecurityBase
from fastapi.security.utils import (
    _CAN_FAST_HEADERS,
    _CAN_FAST_QUERY_PARAMS,
    _DEFAULT_HEADERS,
    _DEFAULT_HEADERS_GET,
    _DEFAULT_HEADERS_GETITEM,
    _DEFAULT_HEADERS_GETLIST,
    _DEFAULT_HTTP_CONN_QUERY_PARAMS,
    _DEFAULT_PARSE_QSL,
    _DEFAULT_QUERY_PARAMS,
    _DEFAULT_QUERY_PARAMS_GET,
    _DEFAULT_QUERY_PARAMS_GETITEM,
    _DEFAULT_QUERY_PARAMS_INIT,
    _STARLETTE_DS_NS,
    _STARLETTE_REQ_QP_NS,
    _can_get_cookies_fast,
    _can_get_query_param_value_fast,
    _get_cookies_fast,
    _get_header_value_fast,
    _get_query_dict_fast,
    _get_query_param_value_fast,
    _get_query_params_fast,
    _get_query_params_obj_fast,
    _get_raw_headers_fast,
    get_authorization_scheme_param,
)
from fastapi.types import DependencyCacheKey, UnionType
from fastapi.utils import create_model_field, get_path_param_names
from pydantic import (
    AliasChoices,
    AliasPath,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    GetJsonSchemaHandler,
    GetPydanticSchema,
    Json,
    Tag,
    TypeAdapter,
    ValidationError,
)
from pydantic.fields import FieldInfo
from pydantic_core import CoreSchema
from starlette.background import BackgroundTasks as StarletteBackgroundTasks
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import (
    FormData,
    Headers,
    ImmutableMultiDict,
    QueryParams,
    UploadFile,
)
from starlette.requests import HTTPConnection, Request
from starlette.responses import Response
from starlette.types import Message, Send
from starlette.websockets import WebSocket
from typing_extensions import Doc as _DOC_TYPE
from typing_inspection.typing_objects import is_typealiastype

multipart_not_installed_error = (
    'Form data requires "python-multipart" to be installed. \n'
    'You can install "python-multipart" with: \n\n'
    "pip install python-multipart\n"
)
multipart_incorrect_install_error = (
    'Form data requires "python-multipart" to be installed. '
    'It seems you installed "multipart" instead. \n'
    'You can remove "multipart" with: \n\n'
    "pip uninstall multipart\n\n"
    'And then install "python-multipart" with: \n\n'
    "pip install python-multipart\n"
)


def ensure_multipart_is_installed() -> None:
    try:
        from python_multipart import __version__

        # Import an attribute that can be mocked/deleted in testing
        assert __version__ > "0.0.12"
    except (ImportError, AssertionError):
        try:
            # __version__ is available in both multiparts, and can be mocked
            from multipart import (  # type: ignore[no-redef,import-untyped]
                __version__,
            )

            assert __version__
            try:
                # parse_options_header is only available in the right multipart
                from multipart.multipart import (  # type: ignore[import-untyped]
                    parse_options_header,
                )

                assert parse_options_header
            except ImportError:
                logger.error(multipart_incorrect_install_error)
                raise RuntimeError(multipart_incorrect_install_error) from None
        except ImportError:
            logger.error(multipart_not_installed_error)
            raise RuntimeError(multipart_not_installed_error) from None


_SubtreeKey = tuple[
    int,
    tuple[str, ...] | None,
    tuple[str, ...] | None,
    Literal["function", "request"] | None,
]
_ExactKey = tuple[_SubtreeKey, str | None, bool, int | None]
_SubDepSpec = tuple[
    str,
    Callable[..., Any],
    tuple[str, ...],
    bool,
    Literal["function", "request"] | None,
    _DependencyConcurrency | None,
]
_CallAnalysis = tuple[Dependant, bool, tuple[_SubDepSpec, ...]]


class _DependantBuildCache:
    __slots__ = (
        "path_param_names",
        "use_global_cache",
        "clone_fields",
        "call_analysis",
        "sub_dependants",
        "exact_sub_dependants",
        "node_cache_info",
    )

    def __init__(
        self, path_param_names: set[str], *, clone_fields: bool = True
    ) -> None:
        self.path_param_names: set[str] = path_param_names
        self.use_global_cache: bool = _can_use_dep_analysis_cache()
        self.clone_fields: bool = clone_fields
        self.call_analysis: dict[int, _CallAnalysis] = {}
        self.sub_dependants: dict[_SubtreeKey, Dependant] = {}
        self.exact_sub_dependants: dict[_ExactKey, Dependant] = {}
        self.node_cache_info: dict[
            int,
            tuple[
                Callable[..., Any],
                types.FunctionType,
                bool,
                _DepAnalysisCacheEntry,
            ],
        ] = {}


_UNSET_CALL: Any = object()


def _clone_model_field(field: ModelField) -> ModelField:
    fi = field.field_info
    fi_cls = type(fi)
    if fi_cls in _CACHEABLE_FIELD_INFO_TYPES:
        fi_copy: FieldInfo = object.__new__(fi_cls)
        try:
            for desc in _FIELD_INFO_SLOT_DESCRIPTORS:
                desc.__set__(fi_copy, desc.__get__(fi))
        except AttributeError:
            for slot in FieldInfo.__slots__:
                val = getattr(fi, slot, _UNSET_CALL)
                if val is not _UNSET_CALL:
                    setattr(fi_copy, slot, val)
        fi_dict = getattr(fi, "__dict__", None)
        if fi_dict:
            fi_copy.__dict__.update(fi_dict)
    else:
        fi_copy = copy(fi)
    fi_copy._attributes_set = fi_copy._attributes_set.copy()
    qualifiers = getattr(fi_copy, "_qualifiers", None)
    if qualifiers is not None:
        fi_copy._qualifiers = qualifiers.copy() if qualifiers else set()
    raw_meta = fi_copy.metadata
    if raw_meta:
        if _PYDANTIC_GENERAL_META_TYPE is not None:
            meta_copy: list[Any] = []
            for m in raw_meta:
                if type(m) is _PYDANTIC_GENERAL_META_TYPE:
                    mc = object.__new__(_PYDANTIC_GENERAL_META_TYPE)
                    mc.__dict__.update(m.__dict__)
                    meta_copy.append(mc)
                else:
                    meta_copy.append(m)
            fi_copy.metadata = meta_copy
        else:
            fi_copy.metadata = list(raw_meta)
    else:
        fi_copy.metadata = []
    cloned = object.__new__(ModelField)
    cloned.field_info = fi_copy
    cloned.name = field.name
    cloned.mode = field.mode
    cloned.config = field.config
    cloned._param_meta = None
    cloned._type_adapter = field._type_adapter
    return cloned


def _clone_dependant_from_template(
    template: Dependant,
    *,
    dependencies: list[Dependant],
    name: str | None,
    own_oauth_scopes: list[str] | None,
    parent_oauth_scopes: list[str] | None,
    use_cache: bool,
    path: str | None,
    scope: Literal["function", "request"] | None,
    concurrency: _DependencyConcurrency | None,
    call: Any = _UNSET_CALL,
) -> Dependant:
    return _new_dependant_slotted(
        path_params=(
            _ScopeTrackedList(template.path_params)
            if template.path_params
            else _ScopeTrackedList()
        ),
        query_params=(
            _ScopeTrackedList(template.query_params)
            if template.query_params
            else _ScopeTrackedList()
        ),
        header_params=(
            _ScopeTrackedList(template.header_params)
            if template.header_params
            else _ScopeTrackedList()
        ),
        cookie_params=(
            _ScopeTrackedList(template.cookie_params)
            if template.cookie_params
            else _ScopeTrackedList()
        ),
        body_params=(
            _ScopeTrackedList(template.body_params)
            if template.body_params
            else _ScopeTrackedList()
        ),
        dependencies=dependencies,
        name=name,
        call=template.call if call is _UNSET_CALL else call,
        request_param_name=template.request_param_name,
        websocket_param_name=template.websocket_param_name,
        http_connection_param_name=template.http_connection_param_name,
        response_param_name=template.response_param_name,
        background_tasks_param_name=template.background_tasks_param_name,
        security_scopes_param_name=template.security_scopes_param_name,
        own_oauth_scopes=(
            _ScopeTrackedList(own_oauth_scopes)
            if own_oauth_scopes is not None
            else None
        ),
        parent_oauth_scopes=(
            _ScopeTrackedList(parent_oauth_scopes)
            if parent_oauth_scopes is not None
            else None
        ),
        use_cache=use_cache,
        path=path,
        scope=scope,
        concurrency=concurrency,
    )


def _clone_dependant_for_edge(
    template: Dependant,
    *,
    name: str | None,
    use_cache: bool,
    concurrency: _DependencyConcurrency | None,
) -> Dependant:
    return _clone_dependant_from_template(
        template,
        dependencies=_ScopeTrackedList(template.dependencies),
        name=name,
        own_oauth_scopes=template.own_oauth_scopes,
        parent_oauth_scopes=template.parent_oauth_scopes,
        use_cache=use_cache,
        path=template.path,
        scope=template.scope,
        concurrency=concurrency,
    )


def get_parameterless_sub_dependant(
    *,
    depends: params.Depends,
    path: str,
    _build_cache: _DependantBuildCache | None = None,
) -> Dependant:
    assert callable(depends.dependency), (
        "A parameter-less dependency must have a callable dependency"
    )
    own_oauth_scopes: list[str] = _ScopeTrackedList()
    if isinstance(depends, params.Security) and depends.scopes:
        own_oauth_scopes.extend(depends.scopes)
    return get_dependant(
        path=path,
        call=depends.dependency,
        scope=depends.scope,
        concurrency=depends._concurrency,
        own_oauth_scopes=own_oauth_scopes,
        _build_cache=_build_cache,
        _allow_cache=_build_cache is not None,
    )


def _get_flat_body_params(dependant: Dependant) -> list[ModelField]:
    body_params: list[ModelField] = []
    visited_call_ids: set[int] = set()
    visited_dependant_ids: set[int] = set()
    dependants = [dependant]
    while dependants:
        current_dependant = dependants.pop()
        call = current_dependant.call
        if call is not None:
            call_id = id(call)
            if call_id in visited_call_ids:
                continue
            visited_call_ids.add(call_id)
        else:
            dep_id = id(current_dependant)
            if dep_id in visited_dependant_ids:
                continue
            visited_dependant_ids.add(dep_id)
        body_params.extend(current_dependant.body_params)
        dependants.extend(reversed(current_dependant.dependencies))
    return body_params


def _get_model_type(annotation: Any) -> type[BaseModel] | None:
    if get_origin(annotation) in (Union, UnionType):
        args = get_args(annotation)
        if len(args) == 2 and type(None) in args:
            annotation = next(arg for arg in args if arg is not type(None))
    if lenient_issubclass(annotation, BaseModel):
        return annotation
    return None


def _get_param_model(field: ModelField) -> type[BaseModel] | None:
    annotation = field.field_info.annotation
    if isinstance(field.field_info, (params.Query, params.Header, params.Cookie)):
        annotation = _get_model_type(annotation)
    if lenient_issubclass(annotation, BaseModel) and not _is_json_field(field):
        return annotation
    return None


def _get_flat_fields_from_params(fields: Sequence[ModelField]) -> list[ModelField]:
    flat_fields: list[ModelField] = []
    for field in fields:
        if (model := _get_param_model(field)) is not None:
            flat_fields.extend(get_cached_model_fields(model))
        else:
            flat_fields.append(field)
    return flat_fields


def get_flat_params(dependant: Dependant) -> list[ModelField]:
    path_params: list[ModelField] = []
    query_params: list[ModelField] = []
    header_params: list[ModelField] = []
    cookie_params: list[ModelField] = []
    visited_hashable: set[DependencyCacheKey] = set()
    visited_unhashable: list[DependencyCacheKey] = []
    uses_scopes_cache: _UsesScopesCache = {}
    dependants = [dependant]
    while dependants:
        current_dependant = dependants.pop()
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
        path_params.extend(current_dependant.path_params)
        query_params.extend(current_dependant.query_params)
        header_params.extend(current_dependant.header_params)
        cookie_params.extend(current_dependant.cookie_params)
        dependants.extend(reversed(current_dependant.dependencies))
    path_params = _get_flat_fields_from_params(path_params)
    query_params = _get_flat_fields_from_params(query_params)
    header_params = _get_flat_fields_from_params(header_params)
    cookie_params = _get_flat_fields_from_params(cookie_params)
    return path_params + query_params + header_params + cookie_params


_SIG_CACHE_MISSING: Any = object()
_DEFERRED_RETURN_ANNOTATION: Any = object()
_SIG_CACHE_MAXSIZE = 2048
_SIG_SAFE_PRIMITIVE_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes, complex}
)
_DEFAULT_INSPECT_SIGNATURE: Any = inspect.signature
_SAFE_ANNOTATION_CALL_FACTORIES: frozenset[Any] | None = None
_DEPENDS_ALLOWED_DICT_KEYS: frozenset[str] = frozenset(
    {"dependency", "use_cache", "scope", "scopes", "max_concurrency", "_concurrency"}
)
_FIELD_INFO_EXTRA_ATTRS: tuple[str, ...] = (
    "json_schema_extra",
    "examples",
    "openapi_examples",
    "field_title_generator",
    "exclude_if",
    "discriminator",
    "validation_alias",
    "serialization_alias",
    "alias",
    "title",
    "description",
    "deprecated",
)


def _get_safe_annotation_call_factories() -> frozenset[Any]:
    global _SAFE_ANNOTATION_CALL_FACTORIES
    factories = _SAFE_ANNOTATION_CALL_FACTORIES
    if factories is not None:
        return factories
    import annotated_types
    from annotated_doc import Doc
    from fastapi import param_functions
    from pydantic import Field

    factories = frozenset(
        {
            params.Depends,
            params.Security,
            params.Query,
            params.Path,
            params.Header,
            params.Cookie,
            params.Body,
            params.Form,
            params.File,
            param_functions.Depends,
            param_functions.Security,
            param_functions.Query,
            param_functions.Path,
            param_functions.Header,
            param_functions.Cookie,
            param_functions.Body,
            param_functions.Form,
            param_functions.File,
            Field,
            Doc,
            annotated_types.Gt,
            annotated_types.Ge,
            annotated_types.Lt,
            annotated_types.Le,
            annotated_types.Interval,
            annotated_types.MultipleOf,
            annotated_types.MinLen,
            annotated_types.MaxLen,
            annotated_types.Len,
            annotated_types.Timezone,
        }
    )
    _SAFE_ANNOTATION_CALL_FACTORIES = factories
    return factories


def _is_module_reachable_type(cls: type[Any]) -> bool:
    mod_name = getattr(cls, "__module__", None)
    if mod_name == "builtins":
        return True
    qualname = getattr(cls, "__qualname__", "<locals>")
    if not mod_name or "<locals>" in qualname:
        return False
    mod = sys.modules.get(mod_name)
    if mod is None:
        return False
    cur: Any = mod
    for part in qualname.split("."):
        cur = getattr(cur, part, None)
        if cur is None:
            return False
    return cur is cls


def _is_module_reachable_function(fn: types.FunctionType) -> bool:
    if fn.__closure__ is not None:
        return False
    qualname = fn.__qualname__
    mod_name = fn.__module__
    if not mod_name or "<locals>" in qualname:
        return False
    mod = sys.modules.get(mod_name)
    if mod is None:
        return False
    cur: Any = mod
    for part in qualname.split("."):
        cur = getattr(cur, part, None)
        if cur is None:
            return False
    return cur is fn


def _is_immutable_field_value(obj: Any, depth: int = 0) -> bool:
    if depth > 6:
        return False
    if (
        obj is None
        or obj is _SIG_CACHE_MISSING
        or obj is inspect.Parameter.empty
        or obj is Undefined
        or type(obj) in _SIG_SAFE_PRIMITIVE_TYPES
    ):
        return True
    obj_cls = type(obj)
    obj_mod = getattr(obj_cls, "__module__", "")
    if (
        (obj_mod == "decimal" and obj_cls.__name__ == "Decimal")
        or (
            obj_mod == "datetime"
            and obj_cls.__name__
            in ("date", "datetime", "time", "timedelta", "timezone")
        )
    ) and _is_module_reachable_type(obj_cls):
        return True
    if (
        obj_mod == "uuid"
        and obj_cls.__name__ == "UUID"
        and _is_module_reachable_type(obj_cls)
    ):
        return True
    if isinstance(obj, Enum):
        return _is_module_reachable_type(obj_cls) and _is_immutable_field_value(
            obj.value, depth + 1
        )
    if obj_cls.__name__ == "DefaultPlaceholder" and obj_mod == "fastapi.datastructures":
        return _is_immutable_field_value(obj.value, depth + 1)
    if obj_cls is tuple or obj_cls is frozenset:
        return len(obj) <= 32 and all(
            _is_immutable_field_value(x, depth + 1) for x in obj
        )
    return False


def _is_safe_primitive_or_container(obj: Any, depth: int = 0) -> bool:
    if depth > 6:
        return False
    if (
        obj is None
        or obj is _SIG_CACHE_MISSING
        or obj is inspect.Parameter.empty
        or obj is Undefined
        or type(obj) in _SIG_SAFE_PRIMITIVE_TYPES
    ):
        return True
    if isinstance(obj, Enum):
        return _is_module_reachable_type(type(obj)) and _is_safe_primitive_or_container(
            obj.value, depth + 1
        )
    if (
        type(obj).__name__ == "DefaultPlaceholder"
        and type(obj).__module__ == "fastapi.datastructures"
    ):
        return _is_safe_primitive_or_container(obj.value, depth + 1)
    if type(obj) is tuple or type(obj) is list:
        return len(obj) <= 32 and all(
            _is_safe_primitive_or_container(x, depth + 1) for x in obj
        )
    if type(obj) is dict:
        return len(obj) <= 32 and all(
            type(k) in _SIG_SAFE_PRIMITIVE_TYPES
            and _is_safe_primitive_or_container(v, depth + 1)
            for k, v in obj.items()
        )
    return False


def _is_safe_annotated_types_meta(obj: Any) -> bool:
    obj_cls = type(obj)
    if obj_cls.__name__ == "Predicate" or not _is_module_reachable_type(obj_cls):
        return False
    obj_dict = getattr(obj, "__dict__", None)
    if obj_dict:
        for v in obj_dict.values():
            if not (
                v is None
                or type(v) in _SIG_SAFE_PRIMITIVE_TYPES
                or type(v).__module__ in ("decimal", "datetime")
            ):
                return False
    for base in obj_cls.__mro__:
        slots = base.__dict__.get("__slots__")
        if not slots:
            continue
        slot_names = (slots,) if isinstance(slots, str) else slots
        for slot in slot_names:
            if slot in ("__dict__", "__weakref__"):
                continue
            v = getattr(obj, slot, None)
            if not (
                v is None
                or type(v) in _SIG_SAFE_PRIMITIVE_TYPES
                or type(v).__module__ in ("decimal", "datetime")
            ):
                return False
    return True


def _is_safe_sig_cache_obj(
    obj: Any,
    target_fn: types.FunctionType,
    depth: int = 0,
    *,
    allow_mutable_containers: bool = False,
) -> bool:
    if depth > 6:
        return False
    if obj is target_fn:
        return False
    if (
        obj is None
        or obj is _SIG_CACHE_MISSING
        or obj is inspect.Parameter.empty
        or obj is Undefined
        or type(obj) in _SIG_SAFE_PRIMITIVE_TYPES
    ):
        return True
    if isinstance(obj, types.ModuleType):
        return True
    if isinstance(obj, Enum):
        return _is_module_reachable_type(type(obj)) and _is_safe_sig_cache_obj(
            obj.value, target_fn, depth + 1, allow_mutable_containers=False
        )
    if isinstance(obj, type):
        return _is_module_reachable_type(obj)
    if type(obj) is types.FunctionType:
        return _is_module_reachable_function(obj)
    if isinstance(obj, params.Depends):
        if not _is_module_reachable_type(type(obj)):
            return False
        inst_dict = getattr(obj, "__dict__", None)
        if inst_dict is not None and not set(inst_dict).issubset(
            _DEPENDS_ALLOWED_DICT_KEYS
        ):
            return False
        if getattr(obj, "_concurrency", None) is not None:
            return False
        scopes = getattr(obj, "scopes", None)
        if scopes is not None and not (
            isinstance(scopes, (list, tuple)) and all(type(s) is str for s in scopes)
        ):
            return False
        return obj.dependency is None or _is_safe_sig_cache_obj(
            obj.dependency, target_fn, depth + 1, allow_mutable_containers=False
        )
    if isinstance(obj, FieldInfo):
        if not _is_module_reachable_type(type(obj)):
            return False
        if obj.default_factory is not None:
            return False
        if not _is_safe_sig_cache_obj(
            obj.default, target_fn, depth + 1, allow_mutable_containers=True
        ):
            return False
        if not all(
            _is_safe_sig_cache_obj(
                m, target_fn, depth + 1, allow_mutable_containers=True
            )
            for m in obj.metadata
        ):
            return False
        for attr_name in _FIELD_INFO_EXTRA_ATTRS:
            val = getattr(obj, attr_name, None)
            if val is not None and not _is_safe_primitive_or_container(val, depth + 1):
                return False
        obj_dict = getattr(obj, "__dict__", None)
        if obj_dict:
            for k, v in obj_dict.items():
                if k in ("default", "default_factory", "metadata", "_attributes_set"):
                    continue
                if k in _FIELD_INFO_EXTRA_ATTRS:
                    continue
                if v is not None and not _is_safe_primitive_or_container(v, depth + 1):
                    return False
        return True
    if isinstance(obj, SecurityBase):
        if not _is_module_reachable_type(type(obj)):
            return False
        inst_dict = getattr(obj, "__dict__", None)
        if inst_dict is None:
            return False
        for k, v in inst_dict.items():
            if (
                k == "model"
                and type(v).__module__ == "fastapi.openapi._security_models"
            ):
                continue
            if not _is_safe_sig_cache_obj(
                v, target_fn, depth + 1, allow_mutable_containers=False
            ):
                return False
        return True
    if type(obj) is tuple:
        return len(obj) <= 32 and all(
            _is_safe_sig_cache_obj(
                x,
                target_fn,
                depth + 1,
                allow_mutable_containers=allow_mutable_containers,
            )
            for x in obj
        )
    if allow_mutable_containers and (type(obj) is list or type(obj) is dict):
        return _is_safe_primitive_or_container(obj, depth + 1)
    obj_cls = type(obj)
    obj_mod = getattr(obj_cls, "__module__", "")
    origin = get_origin(obj)
    if origin is not None:
        if not _is_safe_sig_cache_obj(
            origin, target_fn, depth + 1, allow_mutable_containers=False
        ):
            return False
        for a in get_args(obj):
            if not _is_safe_sig_cache_obj(
                a, target_fn, depth + 1, allow_mutable_containers=False
            ):
                return False
        meta = getattr(obj, "__metadata__", ())
        if meta:
            for m in meta:
                if not _is_safe_sig_cache_obj(
                    m, target_fn, depth + 1, allow_mutable_containers=False
                ):
                    return False
        return True
    if obj_mod in ("typing", "typing_extensions"):
        if obj is Any:
            return True
        for b in obj_cls.__mro__:
            if b.__name__ in ("_SpecialForm", "_AnyMeta"):
                return True
        return False
    if obj_mod == "annotated_types" or obj_mod.startswith("annotated_types."):
        return _is_safe_annotated_types_meta(obj)
    if (
        obj_mod == "annotated_doc"
        and obj_cls.__name__ == "Doc"
        and _is_module_reachable_type(obj_cls)
    ):
        return type(getattr(obj, "documentation", None)) is str
    if (
        _PYDANTIC_GENERAL_META_TYPE is not None
        and obj_cls is _PYDANTIC_GENERAL_META_TYPE
    ):
        meta_dict = getattr(obj, "__dict__", None)
        if type(meta_dict) is not dict or len(meta_dict) > 32:
            return False
        for k, v in meta_dict.items():
            if type(k) is not str or not _is_immutable_field_value(v, depth + 1):
                return False
        return True
    return False


def _extract_safe_str_annotation_names(
    expr: str,
    g: dict[str, Any],
    b_dict: dict[str, Any],
) -> set[str] | None:
    if "." in expr:
        return None
    import ast

    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError:
        return None
    names: set[str] = set()
    factories: frozenset[Any] | None = None
    stack: list[ast.AST] = [tree.body]
    visited = 0
    while stack:
        visited += 1
        if visited > 64:
            return None
        node = stack.pop()
        if isinstance(node, ast.Name):
            if not isinstance(node.ctx, ast.Load):
                return None
            names.add(node.id)
        elif isinstance(node, ast.Constant):
            continue
        elif isinstance(node, ast.Subscript):
            stack.append(node.value)
            stack.append(node.slice)
        elif isinstance(node, (ast.Tuple, ast.List)):
            stack.extend(node.elts)
        elif isinstance(node, ast.BinOp):
            if not isinstance(node.op, ast.BitOr):
                return None
            stack.append(node.left)
            stack.append(node.right)
        elif isinstance(node, ast.UnaryOp):
            if not isinstance(node.op, (ast.UAdd, ast.USub)):
                return None
            stack.append(node.operand)
        elif isinstance(node, ast.Call):
            if not isinstance(node.func, ast.Name):
                return None
            func_name = node.func.id
            callee = g.get(func_name, _SIG_CACHE_MISSING)
            if callee is _SIG_CACHE_MISSING:
                callee = b_dict.get(func_name, _SIG_CACHE_MISSING)
            if factories is None:
                factories = _get_safe_annotation_call_factories()
            try:
                is_allowed = callee in factories
            except TypeError:
                is_allowed = False
            if not is_allowed:
                return None
            names.add(func_name)
            for arg in node.args:
                if isinstance(arg, ast.Starred):
                    return None
                stack.append(arg)
            for kw in node.keywords:
                if kw.arg is None:
                    return None
                stack.append(kw.value)
        else:
            return None
    return names


_TypedSigSnapshot = tuple[
    types.CodeType,
    tuple[Any, ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...],
    tuple[tuple[str, Any], ...],
    bool,
]

_TypedSigCacheEntry = tuple[
    _KeyedWeakRef,
    inspect.Signature,
    types.CodeType,
    tuple[Any, ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...],
    tuple[tuple[str, Any], ...],
]


def _snapshot_matches_function(
    target_fn: types.FunctionType,
    snap_code: types.CodeType,
    snap_defaults: tuple[Any, ...] | None,
    snap_kwdefaults: tuple[tuple[str, Any], ...] | None,
    snap_ann: tuple[tuple[str, Any], ...] | None,
    snap_globals: tuple[tuple[str, Any], ...],
    snap_builtins: tuple[tuple[str, Any], ...],
) -> bool:
    if target_fn.__code__ is not snap_code:
        return False
    if target_fn.__defaults__ is not snap_defaults:
        return False
    kw = target_fn.__kwdefaults__
    if snap_kwdefaults is None:
        if kw is not None:
            return False
    else:
        if kw is None or len(kw) != len(snap_kwdefaults):
            return False
        for k, v in snap_kwdefaults:
            if kw.get(k, _SIG_CACHE_MISSING) is not v:
                return False
    ann = target_fn.__annotations__
    if type(ann) is not dict:
        return False
    if snap_ann is None:
        if ann:
            return False
    else:
        if len(ann) != len(snap_ann):
            return False
        for k, v in snap_ann:
            if ann.get(k, _SIG_CACHE_MISSING) is not v:
                return False
    if snap_globals or snap_builtins:
        g = target_fn.__globals__
        if type(g) is not dict:
            return False
        if snap_globals:
            for k, v in snap_globals:
                if g.get(k, _SIG_CACHE_MISSING) is not v:
                    return False
        if snap_builtins:
            raw_b = getattr(target_fn, "__builtins__", None)
            b_dict = raw_b if type(raw_b) is dict else getattr(raw_b, "__dict__", None)
            if type(b_dict) is not dict:
                return False
            for k, v in snap_builtins:
                if k in g or b_dict.get(k, _SIG_CACHE_MISSING) is not v:
                    return False
    return True


_NON_FWDREF_METATYPES: frozenset[type[Any]] = frozenset(
    {type, _MODEL_METACLASS, _ENUM_METACLASS}
)


def _contains_unresolved_forward_ref(annotation: Any, depth: int = 0) -> bool:
    ann_type = type(annotation)
    if (
        ann_type in _NON_FWDREF_METATYPES
        or annotation is Any
        or annotation is inspect.Parameter.empty
    ):
        return False
    if depth > 8:
        return True
    if ann_type is _ANNOTATED_ALIAS_TYPE:
        inner = annotation.__origin__
        inner_type = type(inner)
        if inner_type in _NON_FWDREF_METATYPES or inner is Any:
            return False
        if inner_type is types.UnionType:
            if depth >= 8:
                return True
            for arg in inner.__args__:
                if type(arg) in _NON_FWDREF_METATYPES or arg is Any:
                    continue
                if _contains_unresolved_forward_ref(arg, depth + 2):
                    return True
            return False
        return _contains_unresolved_forward_ref(inner, depth + 1)
    if ann_type is types.UnionType:
        for arg in annotation.__args__:
            if type(arg) in _NON_FWDREF_METATYPES or arg is Any:
                continue
            if _contains_unresolved_forward_ref(arg, depth + 1):
                return True
        return False
    if isinstance(annotation, (str, ForwardRef)):
        return True
    if isinstance(annotation, list):
        for item in annotation:
            if _contains_unresolved_forward_ref(item, depth + 1):
                return True
        return False
    origin = get_origin(annotation)
    if origin is None:
        return False
    if origin is Literal:
        return False
    args = get_args(annotation)
    if origin is Annotated:
        return bool(args) and _contains_unresolved_forward_ref(args[0], depth + 1)
    for arg in args:
        if _contains_unresolved_forward_ref(arg, depth + 1):
            return True
    return False


def _signature_params_match_snapshot(
    params_vals: Iterable[inspect.Parameter],
    snap_code: types.CodeType,
    snap_defaults: tuple[Any, ...] | None,
    snap_kwdefaults: tuple[tuple[str, Any], ...] | None,
) -> bool:
    pos_count = snap_code.co_argcount
    kwonly_count = snap_code.co_kwonlyargcount
    total = pos_count + kwonly_count
    expected_names = list(snap_code.co_varnames[:pos_count])
    if snap_code.co_flags & inspect.CO_VARARGS:
        expected_names.append(snap_code.co_varnames[total])
        total += 1
    if kwonly_count:
        expected_names.extend(
            snap_code.co_varnames[pos_count : pos_count + kwonly_count]
        )
    if snap_code.co_flags & inspect.CO_VARKEYWORDS:
        expected_names.append(snap_code.co_varnames[total])
    params_list = list(params_vals)
    actual_names = [p.name for p in params_list]
    if actual_names != expected_names and not (
        expected_names and actual_names == expected_names[1:]
    ):
        return False
    pos_defaults_map: dict[str, Any] | None = None
    if snap_defaults:
        pos_count = snap_code.co_argcount
        d_len = len(snap_defaults)
        if d_len > pos_count:
            return False
        pos_names = snap_code.co_varnames[pos_count - d_len : pos_count]
        pos_defaults_map = dict(zip(pos_names, snap_defaults, strict=True))
    kw_defaults_map = dict(snap_kwdefaults) if snap_kwdefaults else None
    for p in params_list:
        kind = p.kind
        if (
            kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
            or kind is inspect.Parameter.POSITIONAL_ONLY
        ):
            expected_default = (
                pos_defaults_map.get(p.name, inspect.Parameter.empty)
                if pos_defaults_map is not None
                else inspect.Parameter.empty
            )
        elif kind is inspect.Parameter.KEYWORD_ONLY:
            expected_default = (
                kw_defaults_map.get(p.name, inspect.Parameter.empty)
                if kw_defaults_map is not None
                else inspect.Parameter.empty
            )
        else:
            expected_default = inspect.Parameter.empty
        if p.default is not expected_default:
            return False
    return True


def _eval_signature_from_snapshot(
    call: Callable[..., Any],
    target_fn: types.FunctionType,
    pre_snap: _TypedSigSnapshot,
) -> inspect.Signature | None:
    (
        snap_code,
        snap_defaults,
        snap_kwdefaults,
        snap_ann,
        snap_globals,
        snap_builtins,
        _has_str_param_ann,
    ) = pre_snap
    raw_sig = inspect.signature(call)
    # Ensure structural attributes did not change during inspect.signature(call)
    if (
        target_fn.__code__ is not snap_code
        or target_fn.__defaults__ is not snap_defaults
    ):
        return None
    kw = target_fn.__kwdefaults__
    if snap_kwdefaults is None:
        if kw is not None:
            return None
    else:
        if kw is None or len(kw) != len(snap_kwdefaults):
            return None
        for k, v in snap_kwdefaults:
            if kw.get(k, _SIG_CACHE_MISSING) is not v:
                return None
    if not _signature_params_match_snapshot(
        raw_sig.parameters.values(), snap_code, snap_defaults, snap_kwdefaults
    ):
        return None
    ann_map = dict(snap_ann) if snap_ann is not None else {}
    frozen_ns: dict[str, Any] = {
        k: v for k, v in snap_globals if v is not _SIG_CACHE_MISSING
    }
    frozen_ns["__builtins__"] = {
        k: v for k, v in snap_builtins if v is not _SIG_CACHE_MISSING
    }
    typed_params: list[inspect.Parameter] = []
    for param in raw_sig.parameters.values():
        expected_ann = ann_map.get(param.name, inspect.Parameter.empty)
        if param.annotation is not expected_ann:
            return None
        if type(expected_ann) is str:
            try:
                resolved = eval(expected_ann, frozen_ns)
            except Exception:
                return None
            if _contains_unresolved_forward_ref(resolved):
                return None
            if resolved is type(None):
                resolved = None
            typed_params.append(
                inspect.Parameter(
                    name=param.name,
                    kind=param.kind,
                    default=param.default,
                    annotation=resolved,
                )
            )
        else:
            typed_params.append(param)
    return inspect.Signature(typed_params)


def _prepare_sig_snapshot(target_fn: types.FunctionType) -> _TypedSigSnapshot | None:
    ann = target_fn.__annotations__
    if type(ann) is not dict:
        return None
    g = target_fn.__globals__
    if type(g) is not dict:
        return None
    raw_b = getattr(target_fn, "__builtins__", None)
    b_dict = raw_b if type(raw_b) is dict else getattr(raw_b, "__dict__", None)
    if type(b_dict) is not dict:
        return None
    str_names: set[str] = set()
    has_str_param_ann = False
    for k, v in ann.items():
        if k == "return":
            continue
        if type(v) is str:
            has_str_param_ann = True
            extracted = _extract_safe_str_annotation_names(v, g, b_dict)
            if extracted is None:
                return None
            str_names.update(extracted)
    globals_items: list[tuple[str, Any]] = []
    builtins_items: list[tuple[str, Any]] = []
    for name in sorted(str_names):
        gv = g.get(name, _SIG_CACHE_MISSING)
        if gv is _SIG_CACHE_MISSING:
            bv = b_dict.get(name, _SIG_CACHE_MISSING)
            if not _is_safe_sig_cache_obj(
                bv, target_fn, allow_mutable_containers=False
            ):
                return None
            builtins_items.append((name, bv))
        else:
            if not _is_safe_sig_cache_obj(
                gv, target_fn, allow_mutable_containers=False
            ):
                return None
            globals_items.append((name, gv))
    snap_globals = tuple(globals_items)
    snap_builtins = tuple(builtins_items)
    snap_code = target_fn.__code__
    snap_defaults = target_fn.__defaults__
    kw = target_fn.__kwdefaults__
    snap_kwdefaults = tuple(kw.items()) if kw is not None else None
    snap_ann = tuple(ann.items()) if ann else None
    if snap_defaults is not None and not _is_safe_sig_cache_obj(
        snap_defaults, target_fn, allow_mutable_containers=False
    ):
        return None
    if snap_kwdefaults is not None and any(
        not _is_safe_sig_cache_obj(v, target_fn, allow_mutable_containers=False)
        for _, v in snap_kwdefaults
    ):
        return None
    if snap_ann is not None and any(
        not _is_safe_sig_cache_obj(v, target_fn, allow_mutable_containers=False)
        for _, v in snap_ann
    ):
        return None
    return (
        snap_code,
        snap_defaults,
        snap_kwdefaults,
        snap_ann,
        snap_globals,
        snap_builtins,
        has_str_param_ann,
    )


class _TypedSignatureCache:
    __slots__ = (
        "_cache",
        "_seen",
        "_lock",
        "_evict_ref",
        "_maxsize",
        "_admit_on_second",
    )

    def __init__(
        self,
        maxsize: int = _SIG_CACHE_MAXSIZE,
        *,
        admit_on_second: bool = False,
    ) -> None:
        cache: dict[int, _TypedSigCacheEntry] = {}
        lock = threading.RLock()
        self._cache = cache
        self._seen: dict[int, None] = {}
        self._lock = lock
        self._maxsize = maxsize
        self._admit_on_second = admit_on_second

        def _evict_ref(dead_ref: _KeyedWeakRef) -> None:
            key = dead_ref.key
            with lock:
                entry = cache.get(key)
                if entry is not None and entry[0] is dead_ref:
                    cache.pop(key, None)

        self._evict_ref = _evict_ref

    def get(self, target_fn: types.FunctionType) -> inspect.Signature | None:
        key = id(target_fn)
        cache = self._cache
        with self._lock:
            entry = cache.get(key)
            if entry is None:
                return None
            (
                ref,
                sig,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ) = entry
            if ref() is not target_fn:
                return None
            if not _snapshot_matches_function(
                target_fn,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ):
                return None
            del cache[key]
            cache[key] = entry
            return sig

    def prepare_put(self, target_fn: types.FunctionType) -> _TypedSigSnapshot | None:
        key = id(target_fn)
        if self._admit_on_second:
            seen = self._seen
            with self._lock:
                if key not in seen and key not in self._cache:
                    seen[key] = None
                    if len(seen) > 512:
                        seen.pop(next(iter(seen)), None)
                    return None
        return _prepare_sig_snapshot(target_fn)

    def commit_put(
        self,
        target_fn: types.FunctionType,
        pre_snap: _TypedSigSnapshot,
        sig: inspect.Signature,
    ) -> None:
        (
            snap_code,
            snap_defaults,
            snap_kwdefaults,
            snap_ann,
            snap_globals,
            snap_builtins,
            has_str_param_ann,
        ) = pre_snap
        if not _signature_params_match_snapshot(
            sig.parameters.values(), snap_code, snap_defaults, snap_kwdefaults
        ):
            return
        if not has_str_param_ann:
            ann_map = dict(snap_ann) if snap_ann is not None else {}
            for p in sig.parameters.values():
                expected_ann = ann_map.get(p.name, inspect.Parameter.empty)
                if p.annotation is not expected_ann:
                    return
        for p in sig.parameters.values():
            if not _is_safe_sig_cache_obj(
                p.default, target_fn, allow_mutable_containers=False
            ) or not _is_safe_sig_cache_obj(
                p.annotation, target_fn, allow_mutable_containers=False
            ):
                return
        key = id(target_fn)
        try:
            ref = _KeyedWeakRef(target_fn, key, self._evict_ref)
        except TypeError:
            return
        entry: _TypedSigCacheEntry = (
            ref,
            sig,
            snap_code,
            snap_defaults,
            snap_kwdefaults,
            snap_ann,
            snap_globals,
            snap_builtins,
        )
        cache = self._cache
        with self._lock:
            if not _snapshot_matches_function(
                target_fn,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ):
                return
            if self._admit_on_second:
                self._seen.pop(key, None)
            if key in cache:
                del cache[key]
            cache[key] = entry
            if len(cache) > self._maxsize:
                cache.pop(next(iter(cache)), None)


_FUNC_TYPED_SIG_CACHE = _TypedSignatureCache(admit_on_second=True)
_BOUND_CALL_TYPED_SIG_CACHE = _TypedSignatureCache(maxsize=512)

_HAS_PEP649_ANNOTATE = sys.version_info >= (3, 14)
_MAX_SUBTREE_PLAN_NODES = 32

_CACHEABLE_FIELD_INFO_TYPES: tuple[type[Any], ...] = (
    params.Query,
    params.Header,
    params.Cookie,
    FieldInfo,
)

_DepEdgeCheck = tuple[
    params.Depends,
    Callable[..., Any] | None,
    bool,
    Literal["function", "request"] | None,
    _DependencyConcurrency | None,
    tuple[str, ...] | None,
]

_SubtreeChildEdge = tuple[
    str,
    tuple[str, ...],
    bool,
    Literal["function", "request"] | None,
    _DependencyConcurrency | None,
    int,
]


_FP_NONE: tuple[type[None], None] = (type(None), None)
_FP_TRUE: tuple[type[bool], bool] = (bool, True)
_FP_FALSE: tuple[type[bool], bool] = (bool, False)


def _normalize_fp_value(v: Any) -> Any:
    if v is None:
        return _FP_NONE
    v_cls = type(v)
    if v_cls is bool:
        return _FP_TRUE if v else _FP_FALSE
    if v_cls is DefaultPlaceholder:
        inner = v.value
        return (v_cls, type(inner), inner)
    return (v_cls, v)


def _fingerprint_field_info_fast(fi: FieldInfo) -> tuple[Any, ...]:
    meta = fi.metadata
    if meta:
        if _PYDANTIC_GENERAL_META_TYPE is not None:
            meta_items: list[Any] = []
            for m in meta:
                if type(m) is _PYDANTIC_GENERAL_META_TYPE:
                    md_items = [
                        (k, _FP_NONE if v is None else _normalize_fp_value(v))
                        for k, v in m.__dict__.items()
                    ]
                    meta_items.append((_PYDANTIC_GENERAL_META_TYPE, tuple(md_items)))
                else:
                    meta_items.append(m)
            meta_fp: tuple[Any, ...] = tuple(meta_items)
        else:
            meta_fp = tuple(meta)
    else:
        meta_fp = ()
    attrs = fi._attributes_set
    attrs_fp = (
        tuple(
            [
                (k, _FP_NONE if v is None else _normalize_fp_value(v))
                for k, v in attrs.items()
            ]
        )
        if attrs
        else ()
    )
    fi_dict = getattr(fi, "__dict__", None)
    dict_fp = (
        tuple(
            [
                (k, _FP_NONE if v is None else _normalize_fp_value(v))
                for k, v in fi_dict.items()
            ]
        )
        if fi_dict
        else ()
    )
    qualifiers = getattr(fi, "_qualifiers", None)
    qual_fp: frozenset[Any] = frozenset(qualifiers) if qualifiers else frozenset()
    ap = fi.alias_priority
    va = fi.validation_alias
    sa = fi.serialization_alias
    dep = fi.deprecated
    exc = fi.exclude
    disc = fi.discriminator
    frz = fi.frozen
    vd = fi.validate_default
    rp = fi.repr
    ini = fi.init
    iv = fi.init_var
    ko = fi.kw_only
    orig_asgn = getattr(fi, "_original_assignment", _SIG_CACHE_MISSING)
    return (
        type(fi),
        _FP_NONE if fi.default is None else _normalize_fp_value(fi.default),
        fi.alias,
        _FP_NONE if ap is None else _normalize_fp_value(ap),
        _FP_NONE if va is None else _normalize_fp_value(va),
        _FP_NONE if sa is None else _normalize_fp_value(sa),
        fi.title,
        fi.description,
        _FP_NONE if dep is None else _normalize_fp_value(dep),
        _FP_NONE if exc is None else _normalize_fp_value(exc),
        _FP_NONE if disc is None else _normalize_fp_value(disc),
        _FP_NONE if frz is None else _normalize_fp_value(frz),
        _FP_NONE if vd is None else _normalize_fp_value(vd),
        _FP_TRUE
        if rp is True
        else (_FP_FALSE if rp is False else _normalize_fp_value(rp)),
        _FP_NONE if ini is None else _normalize_fp_value(ini),
        _FP_NONE if iv is None else _normalize_fp_value(iv),
        _FP_NONE if ko is None else _normalize_fp_value(ko),
        fi.annotation,
        getattr(fi, "_complete", None),
        getattr(fi, "_final", None),
        _FP_NONE if orig_asgn is None else _normalize_fp_value(orig_asgn),
        getattr(fi, "_original_annotation", _SIG_CACHE_MISSING),
        getattr(fi, "in_", None),
        qual_fp,
        meta_fp,
        attrs_fp,
        dict_fp,
    )


def _fingerprint_field_info(
    fi: FieldInfo, target_fn: types.FunctionType
) -> tuple[Any, ...] | None:
    if type(fi) not in _CACHEABLE_FIELD_INFO_TYPES:
        return None
    if (
        fi.default_factory is not None
        or fi.examples is not None
        or fi.json_schema_extra is not None
        or fi.field_title_generator is not None
        or fi.exclude_if is not None
        or getattr(fi, "openapi_examples", None) is not None
    ):
        return None
    if not _is_immutable_field_value(fi.default):
        return None
    for slot_val in (
        fi.alias,
        fi.alias_priority,
        fi.validation_alias,
        fi.serialization_alias,
        fi.title,
        fi.description,
        fi.deprecated,
        fi.exclude,
        fi.discriminator,
        fi.frozen,
        fi.validate_default,
        fi.repr,
        fi.init,
        fi.init_var,
        fi.kw_only,
        getattr(fi, "_complete", None),
        getattr(fi, "_final", None),
        getattr(fi, "_original_assignment", None),
    ):
        if not _is_immutable_field_value(slot_val):
            return None
    if not _is_safe_sig_cache_obj(
        fi.annotation, target_fn, allow_mutable_containers=False
    ):
        return None
    orig_ann = getattr(fi, "_original_annotation", Undefined)
    if not _is_safe_sig_cache_obj(orig_ann, target_fn, allow_mutable_containers=False):
        return None
    qualifiers = getattr(fi, "_qualifiers", None)
    if qualifiers is not None and not (
        isinstance(qualifiers, (set, frozenset))
        and all(type(q) is str for q in qualifiers)
    ):
        return None
    for m in fi.metadata:
        if not _is_safe_sig_cache_obj(m, target_fn, allow_mutable_containers=False):
            return None
    for k, v in fi._attributes_set.items():
        if type(k) is not str:
            return None
        if k == "annotation":
            if (
                _PYDANTIC_GENERAL_META_TYPE is not None
                and type(v) is _PYDANTIC_GENERAL_META_TYPE
            ) or not _is_safe_sig_cache_obj(
                v, target_fn, allow_mutable_containers=False
            ):
                return None
        elif not _is_immutable_field_value(v):
            return None
    fi_dict = getattr(fi, "__dict__", None)
    if fi_dict is not None:
        if type(fi_dict) is not dict or len(fi_dict) > 32:
            return None
        for k, v in fi_dict.items():
            if type(k) is not str or not _is_immutable_field_value(v):
                return None
    return _fingerprint_field_info_fast(fi)


def _extract_raw_param_objects(
    param: inspect.Parameter,
) -> tuple[params.Depends | None, list[FieldInfo], bool]:
    raw_dep: params.Depends | None = None
    raw_fis: list[FieldInfo] = []
    has_standalone_pgm = False
    ann = param.annotation
    if is_typealiastype(ann):
        ann = ann.__value__
    if ann is not inspect.Signature.empty and get_origin(ann) is Annotated:
        ann_args = get_args(ann)
        for arg in ann_args[1:]:
            if isinstance(arg, params.Depends):
                raw_dep = arg
            elif isinstance(arg, FieldInfo):
                raw_fis.append(arg)
            elif (
                _PYDANTIC_GENERAL_META_TYPE is not None
                and type(arg) is _PYDANTIC_GENERAL_META_TYPE
            ):
                has_standalone_pgm = True
    val = param.default
    if isinstance(val, params.Depends):
        raw_dep = val
    elif isinstance(val, FieldInfo):
        raw_fis.append(val)
    return raw_dep, raw_fis, has_standalone_pgm


def _collect_model_field_schema_checks(
    fields: Sequence[ModelField],
) -> tuple[tuple[type[Any], dict[str, Any]], ...] | None:
    if not fields:
        return ()
    checks: list[tuple[type[Any], dict[str, Any]]] = []
    for field in fields:
        if field.config is not None:
            return None
        ann = field.field_info.annotation
        if _canonicalize_cacheable_annotation(ann) is not None:
            continue
        if isinstance(ann, type) and issubclass(ann, Enum):
            if not _is_module_reachable_type(ann):
                return None
            continue
        if (
            isinstance(ann, type)
            and getattr(ann, "__pydantic_complete__", False) is True
        ):
            core_schema = getattr(ann, "__pydantic_core_schema__", None)
            if isinstance(core_schema, dict) and _is_module_reachable_type(ann):
                checks.append((ann, core_schema))
                continue
        return None
    return tuple(checks)


@dataclass(frozen=True, slots=True)
class _CachedCallTemplate:
    param_names: frozenset[str]
    query_params: tuple[ModelField, ...]
    header_params: tuple[ModelField, ...]
    cookie_params: tuple[ModelField, ...]
    request_param_name: str | None
    websocket_param_name: str | None
    http_connection_param_name: str | None
    response_param_name: str | None
    background_tasks_param_name: str | None
    security_scopes_param_name: str | None
    is_gen: bool
    sub_dep_specs: tuple[_SubDepSpec, ...]
    dep_edge_checks: tuple[_DepEdgeCheck, ...]
    field_info_checks: tuple[tuple[FieldInfo, tuple[Any, ...]], ...]
    schema_checks: tuple[tuple[type[Any], dict[str, Any]], ...]


@dataclass(frozen=True, slots=True)
class _SubtreeNodeSpec:
    call: Callable[..., Any] | None
    is_plain_fn: bool
    target_fn_ref: weakref.ref[types.FunctionType]
    tmpl: _CachedCallTemplate
    snap_code: types.CodeType
    snap_defaults: tuple[Any, ...] | None
    snap_kwdefaults: tuple[tuple[str, Any], ...] | None
    snap_ann: tuple[tuple[str, Any], ...] | None
    snap_globals: tuple[tuple[str, Any], ...]
    snap_builtins: tuple[tuple[str, Any], ...]
    children: tuple[_SubtreeChildEdge, ...]


@dataclass(frozen=True, slots=True)
class _CachedSubtreePlan:
    all_param_names: frozenset[str]
    descendant_call_ids: frozenset[int]
    nodes: tuple[_SubtreeNodeSpec, ...]


_DepAnalysisCacheEntry = tuple[
    _KeyedWeakRef,
    _CachedCallTemplate,
    _CachedSubtreePlan | None,
    types.CodeType,
    tuple[Any, ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...] | None,
    tuple[tuple[str, Any], ...],
    tuple[tuple[str, Any], ...],
]


def _dep_template_checks_match(tmpl: _CachedCallTemplate) -> bool:
    dep_checks = tmpl.dep_edge_checks
    if dep_checks:
        for (
            dep_obj,
            expected_dep,
            expected_use_cache,
            expected_scope,
            expected_conc,
            expected_scopes,
        ) in dep_checks:
            if (
                dep_obj.dependency is not expected_dep
                or dep_obj.use_cache is not expected_use_cache
                or dep_obj.scope != expected_scope
                or dep_obj._concurrency is not expected_conc
            ):
                return False
            if expected_scopes is not None:
                if type(dep_obj) is not params.Security:
                    return False
                cur_scopes = tuple(dep_obj.scopes) if dep_obj.scopes is not None else ()
                if cur_scopes != expected_scopes:
                    return False
    fi_checks = tmpl.field_info_checks
    if fi_checks:
        for raw_fi, snap_fp in fi_checks:
            if (
                raw_fi.default_factory is not None
                or raw_fi.examples is not None
                or raw_fi.json_schema_extra is not None
                or raw_fi.field_title_generator is not None
                or raw_fi.exclude_if is not None
                or getattr(raw_fi, "openapi_examples", None) is not None
                or _fingerprint_field_info_fast(raw_fi) != snap_fp
            ):
                return False
    schema_checks = tmpl.schema_checks
    if schema_checks:
        for model_cls, expected_schema in schema_checks:
            if (
                getattr(model_cls, "__pydantic_core_schema__", None)
                is not expected_schema
            ):
                return False
    return True


def _build_subtree_plan(
    *,
    root_call: Callable[..., Any],
    root_target_fn: types.FunctionType,
    root_is_plain_fn: bool,
    root_tmpl: _CachedCallTemplate,
    root_pre_snap: _TypedSigSnapshot,
    build_cache: _DependantBuildCache,
) -> _CachedSubtreePlan | None:
    if not root_tmpl.sub_dep_specs:
        return None
    root_call_id = id(root_call)
    try:
        root_ref: weakref.ref[types.FunctionType] = weakref.ref(root_target_fn)
    except TypeError:
        return None
    nodes: list[_SubtreeNodeSpec | None] = [None]
    idx_by_call_id: dict[int, int] = {}

    def _merge_node(
        call_obj: Callable[..., Any],
        is_plain_fn: bool,
        target_fn_ref: weakref.ref[types.FunctionType],
        tmpl: _CachedCallTemplate,
        snap_code: types.CodeType,
        snap_defaults: tuple[Any, ...] | None,
        snap_kwdefaults: tuple[tuple[str, Any], ...] | None,
        snap_ann: tuple[tuple[str, Any], ...] | None,
        snap_globals: tuple[tuple[str, Any], ...],
        snap_builtins: tuple[tuple[str, Any], ...],
        src_nodes: tuple[_SubtreeNodeSpec, ...] | None,
        src_idx: int,
    ) -> int | None:
        cid = id(call_obj)
        if cid == root_call_id:
            return None
        existing = idx_by_call_id.get(cid)
        if existing is not None:
            existing_node = nodes[existing]
            if existing_node is None or existing_node.call is not call_obj:
                return None
            return existing
        if len(nodes) >= _MAX_SUBTREE_PLAN_NODES:
            return None
        my_idx = len(nodes)
        nodes.append(None)
        idx_by_call_id[cid] = my_idx
        mapped_children: list[_SubtreeChildEdge] = []
        if src_nodes is not None:
            src_node = src_nodes[src_idx]
            if not src_node.children and src_node.call is call_obj:
                nodes[my_idx] = src_node
                return my_idx
            for (
                e_name,
                e_own,
                e_use_cache,
                e_scope,
                e_conc,
                src_child_idx,
            ) in src_node.children:
                src_child = src_nodes[src_child_idx]
                if src_child.call is None:
                    return None
                mapped_idx = _merge_node(
                    src_child.call,
                    src_child.is_plain_fn,
                    src_child.target_fn_ref,
                    src_child.tmpl,
                    src_child.snap_code,
                    src_child.snap_defaults,
                    src_child.snap_kwdefaults,
                    src_child.snap_ann,
                    src_child.snap_globals,
                    src_child.snap_builtins,
                    src_nodes,
                    src_child_idx,
                )
                if mapped_idx is None:
                    return None
                mapped_children.append(
                    (e_name, e_own, e_use_cache, e_scope, e_conc, mapped_idx)
                )
        elif tmpl.sub_dep_specs:
            return None
        nodes[my_idx] = _SubtreeNodeSpec(
            call=call_obj,
            is_plain_fn=is_plain_fn,
            target_fn_ref=target_fn_ref,
            tmpl=tmpl,
            snap_code=snap_code,
            snap_defaults=snap_defaults,
            snap_kwdefaults=snap_kwdefaults,
            snap_ann=snap_ann,
            snap_globals=snap_globals,
            snap_builtins=snap_builtins,
            children=tuple(mapped_children),
        )
        return my_idx

    root_children: list[_SubtreeChildEdge] = []
    node_cache_info = build_cache.node_cache_info
    for (
        spec_name,
        spec_call,
        spec_own_scopes,
        spec_use_cache,
        spec_scope,
        spec_concurrency,
    ) in root_tmpl.sub_dep_specs:
        child_info = node_cache_info.get(id(spec_call))
        if child_info is None or child_info[0] is not spec_call:
            return None
        c_call, c_target_fn, c_is_plain_fn, c_entry = child_info
        (
            _c_ref,
            c_tmpl,
            c_plan,
            c_code,
            c_defaults,
            c_kwdefaults,
            c_ann,
            c_globals,
            c_builtins,
        ) = c_entry
        if c_tmpl.sub_dep_specs and c_plan is None:
            return None
        try:
            c_fn_ref: weakref.ref[types.FunctionType] = weakref.ref(c_target_fn)
        except TypeError:
            return None
        mapped_idx = _merge_node(
            c_call,
            c_is_plain_fn,
            c_fn_ref,
            c_tmpl,
            c_code,
            c_defaults,
            c_kwdefaults,
            c_ann,
            c_globals,
            c_builtins,
            c_plan.nodes if c_plan is not None else None,
            0,
        )
        if mapped_idx is None:
            return None
        root_children.append(
            (
                spec_name,
                spec_own_scopes,
                spec_use_cache,
                spec_scope,
                spec_concurrency,
                mapped_idx,
            )
        )

    (
        r_code,
        r_defaults,
        r_kwdefaults,
        r_ann,
        r_globals,
        r_builtins,
        _r_has_str,
    ) = root_pre_snap
    nodes[0] = _SubtreeNodeSpec(
        call=None,
        is_plain_fn=root_is_plain_fn,
        target_fn_ref=root_ref,
        tmpl=root_tmpl,
        snap_code=r_code,
        snap_defaults=r_defaults,
        snap_kwdefaults=r_kwdefaults,
        snap_ann=r_ann,
        snap_globals=r_globals,
        snap_builtins=r_builtins,
        children=tuple(root_children),
    )
    final_nodes: list[_SubtreeNodeSpec] = []
    all_params: set[str] = set()
    desc_call_ids: set[int] = set()
    for idx, n in enumerate(nodes):
        if n is None:
            return None
        final_nodes.append(n)
        all_params.update(n.tmpl.param_names)
        if idx > 0:
            if n.call is None:
                return None
            desc_call_ids.add(id(n.call))
    return _CachedSubtreePlan(
        all_param_names=frozenset(all_params),
        descendant_call_ids=frozenset(desc_call_ids),
        nodes=tuple(final_nodes),
    )


def _new_dependant_from_cached_template(
    tmpl: _CachedCallTemplate,
    *,
    dependencies: list[Dependant],
    name: str | None,
    call: Callable[..., Any],
    own_oauth_scopes: list[str] | None,
    parent_oauth_scopes: list[str] | None,
    use_cache: bool,
    path: str,
    scope: Literal["function", "request"] | None,
    concurrency: _DependencyConcurrency | None,
    clone_fields: bool = True,
) -> Dependant:
    if tmpl.query_params:
        if clone_fields:
            qp: _ScopeTrackedList[ModelField] = _ScopeTrackedList()
            for f in tmpl.query_params:
                list.append(qp, _clone_model_field(f))
        else:
            qp = _ScopeTrackedList(tmpl.query_params)
    else:
        qp = _ScopeTrackedList()
    if tmpl.header_params:
        if clone_fields:
            hp: _ScopeTrackedList[ModelField] = _ScopeTrackedList()
            for f in tmpl.header_params:
                list.append(hp, _clone_model_field(f))
        else:
            hp = _ScopeTrackedList(tmpl.header_params)
    else:
        hp = _ScopeTrackedList()
    if tmpl.cookie_params:
        if clone_fields:
            cp: _ScopeTrackedList[ModelField] = _ScopeTrackedList()
            for f in tmpl.cookie_params:
                list.append(cp, _clone_model_field(f))
        else:
            cp = _ScopeTrackedList(tmpl.cookie_params)
    else:
        cp = _ScopeTrackedList()
    return _new_dependant_slotted(
        path_params=_ScopeTrackedList(),
        query_params=qp,
        header_params=hp,
        cookie_params=cp,
        body_params=_ScopeTrackedList(),
        dependencies=dependencies,
        name=name,
        call=call,
        request_param_name=tmpl.request_param_name,
        websocket_param_name=tmpl.websocket_param_name,
        http_connection_param_name=tmpl.http_connection_param_name,
        response_param_name=tmpl.response_param_name,
        background_tasks_param_name=tmpl.background_tasks_param_name,
        security_scopes_param_name=tmpl.security_scopes_param_name,
        own_oauth_scopes=own_oauth_scopes,
        parent_oauth_scopes=parent_oauth_scopes,
        use_cache=use_cache,
        path=path,
        scope=scope,
        concurrency=concurrency,
    )


def _instantiate_subtree_node(
    nodes: tuple[_SubtreeNodeSpec, ...],
    node_idx: int,
    *,
    call: Callable[..., Any],
    path: str,
    name: str | None,
    own_key: tuple[str, ...] | None,
    parent_key: tuple[str, ...] | None,
    use_cache: bool,
    scope: Literal["function", "request"] | None,
    concurrency: _DependencyConcurrency | None,
    build_cache: _DependantBuildCache,
) -> Dependant:
    call_id = id(call)
    subtree_key: _SubtreeKey = (call_id, own_key, parent_key, scope)
    conc_key = id(concurrency) if concurrency is not None else None
    exact_key: _ExactKey = (subtree_key, name, use_cache, conc_key)
    cached_exact = build_cache.exact_sub_dependants.get(exact_key)
    if (
        cached_exact is not None
        and cached_exact.call is call
        and cached_exact.concurrency is concurrency
    ):
        return cached_exact
    cached_sub = build_cache.sub_dependants.get(subtree_key)
    if cached_sub is not None and cached_sub.call is call:
        cloned = _clone_dependant_for_edge(
            cached_sub,
            name=name,
            use_cache=use_cache,
            concurrency=concurrency,
        )
        build_cache.exact_sub_dependants[exact_key] = cloned
        return cloned
    node = nodes[node_idx]
    tmpl = node.tmpl
    dependencies: list[Dependant] = _ScopeTrackedList()
    if node.children:
        if parent_key and own_key:
            child_parent_key: tuple[str, ...] = parent_key + own_key
        elif parent_key:
            child_parent_key = parent_key
        elif own_key:
            child_parent_key = own_key
        else:
            child_parent_key = ()
        for (
            spec_name,
            spec_own_scopes,
            spec_use_cache,
            spec_scope,
            spec_concurrency,
            child_idx,
        ) in node.children:
            if (
                spec_scope == "function"
                and tmpl.is_gen
                and (not scope or scope == "request")
            ):
                call_name = getattr(call, "__name__", "<unnamed_callable>")
                raise DependencyScopeError(
                    f'The dependency "{call_name}" has a scope of '
                    '"request", it cannot depend on dependencies with scope "function".'
                )
            child_call = nodes[child_idx].call
            assert child_call is not None
            dependencies.append(
                _instantiate_subtree_node(
                    nodes,
                    child_idx,
                    call=child_call,
                    path=path,
                    name=spec_name,
                    own_key=spec_own_scopes,
                    parent_key=child_parent_key,
                    use_cache=spec_use_cache,
                    scope=spec_scope,
                    concurrency=spec_concurrency,
                    build_cache=build_cache,
                )
            )
    own_list: list[str] | None = (
        _ScopeTrackedList(own_key)
        if own_key
        else (_ScopeTrackedList() if own_key is not None else None)
    )
    parent_list: list[str] | None = (
        _ScopeTrackedList(parent_key)
        if parent_key
        else (_ScopeTrackedList() if parent_key is not None else None)
    )
    dependant = _new_dependant_from_cached_template(
        tmpl,
        dependencies=dependencies,
        name=name,
        call=call,
        own_oauth_scopes=own_list,
        parent_oauth_scopes=parent_list,
        use_cache=use_cache,
        path=path,
        scope=scope,
        concurrency=concurrency,
        clone_fields=build_cache.clone_fields,
    )
    build_cache.call_analysis[call_id] = (
        dependant,
        tmpl.is_gen,
        tmpl.sub_dep_specs,
    )
    build_cache.sub_dependants[subtree_key] = dependant
    build_cache.exact_sub_dependants[exact_key] = dependant
    return dependant


_DEP_ANALYSIS_LOCK = threading.RLock()


class _DependantCallAnalysisCache:
    __slots__ = ("_cache", "_lock", "_evict_ref", "_maxsize")

    def __init__(
        self,
        maxsize: int = 1024,
        *,
        lock: threading.RLock = _DEP_ANALYSIS_LOCK,
    ) -> None:
        cache: dict[int, _DepAnalysisCacheEntry] = {}
        self._cache = cache
        self._lock = lock
        self._maxsize = maxsize

        def _evict_ref(dead_ref: _KeyedWeakRef) -> None:
            key = dead_ref.key
            with lock:
                entry = cache.get(key)
                if entry is not None and entry[0] is dead_ref:
                    cache.pop(key, None)

        self._evict_ref = _evict_ref

    def get_with_plan(
        self,
        target_fn: types.FunctionType,
        call: Callable[..., Any],
        path_param_names: set[str],
        call_stack: tuple[Callable[..., Any], ...],
    ) -> tuple[
        _CachedCallTemplate | None,
        _CachedSubtreePlan | None,
        _DepAnalysisCacheEntry | None,
    ]:
        key = id(target_fn)
        cache = self._cache
        with self._lock:
            entry = cache.get(key)
            if entry is None:
                return None, None, None
            (
                ref,
                tmpl,
                subtree_plan,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ) = entry
            if ref() is not target_fn:
                return None, None, None
            if path_param_names and not tmpl.param_names.isdisjoint(path_param_names):
                return None, None, None
            if not _snapshot_matches_function(
                target_fn,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ):
                return None, None, None
            if not _dep_template_checks_match(tmpl):
                return None, None, None
            valid_plan: _CachedSubtreePlan | None = None
            if subtree_plan is not None:
                if not path_param_names or subtree_plan.all_param_names.isdisjoint(
                    path_param_names
                ):
                    desc_ids = subtree_plan.descendant_call_ids
                    has_cycle = id(call) in desc_ids
                    if not has_cycle and call_stack:
                        for c in call_stack:
                            if id(c) in desc_ids:
                                has_cycle = True
                                break
                    if not has_cycle:
                        all_ok = True
                        for node in subtree_plan.nodes[1:]:
                            t_fn = node.target_fn_ref()
                            if t_fn is None:
                                all_ok = False
                                break
                            if node.is_plain_fn:
                                fn_dict = t_fn.__dict__
                                if fn_dict and (
                                    "__signature__" in fn_dict
                                    or "__wrapped__" in fn_dict
                                    or "__annotate__" in fn_dict
                                    or "__call__" in fn_dict
                                ):
                                    all_ok = False
                                    break
                                if (
                                    _HAS_PEP649_ANNOTATE
                                    and getattr(t_fn, "__annotate__", None) is not None
                                ):
                                    all_ok = False
                                    break
                            else:
                                assert node.call is not None
                                resolved_fn, _ = _resolve_cacheable_sig_target(
                                    node.call
                                )
                                if resolved_fn is not t_fn:
                                    all_ok = False
                                    break
                            if not _snapshot_matches_function(
                                t_fn,
                                node.snap_code,
                                node.snap_defaults,
                                node.snap_kwdefaults,
                                node.snap_ann,
                                node.snap_globals,
                                node.snap_builtins,
                            ) or not _dep_template_checks_match(node.tmpl):
                                all_ok = False
                                break
                        if all_ok:
                            valid_plan = subtree_plan
                        else:
                            cache.pop(key, None)
                            return None, None, None
            del cache[key]
            cache[key] = entry
            return tmpl, valid_plan, entry

    def prepare_put(self, target_fn: types.FunctionType) -> _TypedSigSnapshot | None:
        return _prepare_sig_snapshot(target_fn)

    def commit_put(
        self,
        target_fn: types.FunctionType,
        pre_snap: _TypedSigSnapshot,
        tmpl: _CachedCallTemplate,
        subtree_plan: _CachedSubtreePlan | None,
        signature_params: Mapping[str, inspect.Parameter],
    ) -> _DepAnalysisCacheEntry | None:
        (
            snap_code,
            snap_defaults,
            snap_kwdefaults,
            snap_ann,
            snap_globals,
            snap_builtins,
            has_str_param_ann,
        ) = pre_snap
        if not _signature_params_match_snapshot(
            signature_params.values(), snap_code, snap_defaults, snap_kwdefaults
        ):
            return None
        if not has_str_param_ann:
            ann_map = dict(snap_ann) if snap_ann is not None else {}
            for p in signature_params.values():
                expected_ann = ann_map.get(p.name, inspect.Parameter.empty)
                if p.annotation is not expected_ann:
                    return None
        for p in signature_params.values():
            if (
                _contains_unresolved_forward_ref(p.annotation)
                or not _is_safe_sig_cache_obj(
                    p.default, target_fn, allow_mutable_containers=False
                )
                or not _is_safe_sig_cache_obj(
                    p.annotation, target_fn, allow_mutable_containers=False
                )
            ):
                return None
        key = id(target_fn)
        try:
            ref = _KeyedWeakRef(target_fn, key, self._evict_ref)
        except TypeError:
            return None
        entry: _DepAnalysisCacheEntry = (
            ref,
            tmpl,
            subtree_plan,
            snap_code,
            snap_defaults,
            snap_kwdefaults,
            snap_ann,
            snap_globals,
            snap_builtins,
        )
        cache = self._cache
        with self._lock:
            if not _snapshot_matches_function(
                target_fn,
                snap_code,
                snap_defaults,
                snap_kwdefaults,
                snap_ann,
                snap_globals,
                snap_builtins,
            ):
                return None
            if not _dep_template_checks_match(tmpl):
                return None
            if key in cache:
                del cache[key]
            cache[key] = entry
            if len(cache) > self._maxsize:
                cache.pop(next(iter(cache)), None)
        return entry


_FUNC_DEP_ANALYSIS_CACHE = _DependantCallAnalysisCache(maxsize=1024)
_BOUND_CALL_DEP_ANALYSIS_CACHE = _DependantCallAnalysisCache(maxsize=512)


def _resolve_cacheable_sig_target(
    call: Callable[..., Any],
) -> tuple[types.FunctionType | None, _TypedSignatureCache | None]:
    if type(call) is types.FunctionType:
        fn_dict = call.__dict__
        if (
            not fn_dict
            or (
                "__signature__" not in fn_dict
                and "__wrapped__" not in fn_dict
                and "__annotate__" not in fn_dict
                and "__call__" not in fn_dict
            )
        ) and (not _HAS_PEP649_ANNOTATE or getattr(call, "__annotate__", None) is None):
            return call, _FUNC_TYPED_SIG_CACHE
        return None, None
    if not isinstance(call, type) and not isinstance(call, partial):
        inst_dict = getattr(call, "__dict__", None)
        if inst_dict is None or (
            "__call__" not in inst_dict
            and "__signature__" not in inst_dict
            and "__wrapped__" not in inst_dict
        ):
            cls = type(call)
            dunder_call: Any = None
            has_sig_or_wrapped = False
            for base in cls.__mro__:
                base_dict = base.__dict__
                if (
                    "__signature__" in base_dict
                    or "__wrapped__" in base_dict
                    or "__getattr__" in base_dict
                    or (
                        "__getattribute__" in base_dict
                        and base_dict["__getattribute__"] is not object.__getattribute__
                    )
                ):
                    has_sig_or_wrapped = True
                    break
                if dunder_call is None and "__call__" in base_dict:
                    dunder_call = base_dict["__call__"]
            if (
                not has_sig_or_wrapped
                and type(dunder_call) is types.FunctionType
                and (
                    not dunder_call.__dict__
                    or (
                        "__signature__" not in dunder_call.__dict__
                        and "__wrapped__" not in dunder_call.__dict__
                        and "__annotate__" not in dunder_call.__dict__
                    )
                )
                and (
                    not _HAS_PEP649_ANNOTATE
                    or getattr(dunder_call, "__annotate__", None) is None
                )
            ):
                call_any: Any = call
                bound = call_any.__call__
                if (
                    isinstance(bound, types.MethodType)
                    and bound.__func__ is dunder_call
                    and bound.__self__ is call
                ):
                    return dunder_call, _BOUND_CALL_TYPED_SIG_CACHE
    return None, None


def _get_signature(call: Callable[..., Any]) -> inspect.Signature:
    try:
        signature = inspect.signature(call, eval_str=True)
    except NameError:
        # Handle type annotations with if TYPE_CHECKING, not used by FastAPI
        # e.g. dependency return types
        if sys.version_info >= (3, 14):
            from annotationlib import Format

            signature = inspect.signature(call, annotation_format=Format.FORWARDREF)
        else:
            signature = inspect.signature(call)
    return signature


_DEFAULT_GET_SIGNATURE: Any = _get_signature


def _get_typed_signature_impl(
    call: Callable[..., Any],
    *,
    skip_cache_prepare: bool = False,
    pre_snap_override: _TypedSigSnapshot | None = None,
) -> inspect.Signature:
    can_cache = (
        _get_signature is _DEFAULT_GET_SIGNATURE
        and get_typed_annotation is _DEFAULT_GET_TYPED_ANNOTATION
        and inspect.signature is _DEFAULT_INSPECT_SIGNATURE
    )
    target_fn: types.FunctionType | None = None
    sig_cache: _TypedSignatureCache | None = None
    pre_snap: _TypedSigSnapshot | None = None
    if can_cache:
        target_fn, sig_cache = _resolve_cacheable_sig_target(call)
        if target_fn is not None and sig_cache is not None:
            cached = sig_cache.get(target_fn)
            if cached is not None:
                return cached
            if pre_snap_override is not None:
                pre_snap = pre_snap_override
            elif not skip_cache_prepare:
                pre_snap = sig_cache.prepare_put(target_fn)
    if (
        pre_snap is not None
        and pre_snap[6]
        and target_fn is not None
        and sig_cache is not None
    ):
        frozen_sig = _eval_signature_from_snapshot(call, target_fn, pre_snap)
        if frozen_sig is not None:
            sig_cache.commit_put(target_fn, pre_snap, frozen_sig)
            return frozen_sig
        pre_snap = None
    eval_succeeded = True
    if can_cache and target_fn is not None:
        try:
            signature = inspect.signature(call, eval_str=True)
        except NameError:
            eval_succeeded = False
            if sys.version_info >= (3, 14):
                from annotationlib import Format

                signature = inspect.signature(call, annotation_format=Format.FORWARDREF)
            else:
                signature = inspect.signature(call)
        else:
            has_unresolved = False
            for p in signature.parameters.values():
                if _contains_unresolved_forward_ref(p.annotation):
                    has_unresolved = True
                    break
            if has_unresolved:
                eval_succeeded = False
                if sys.version_info >= (3, 14):
                    from annotationlib import Format

                    signature = inspect.signature(
                        call, annotation_format=Format.FORWARDREF
                    )
                else:
                    signature = inspect.signature(call)
    else:
        signature = _get_signature(call)
    params_vals = signature.parameters.values()
    raw_ann = target_fn.__annotations__ if target_fn is not None else None
    has_str_param = False
    has_str_nonetype = False
    check_str_nonetype = eval_succeeded and type(raw_ann) is dict
    for p in params_vals:
        p_ann = p.annotation
        if isinstance(p_ann, str):
            has_str_param = True
        elif (
            check_str_nonetype
            and p_ann is type(None)
            and raw_ann is not None
            and type(raw_ann.get(p.name)) is str
        ):
            has_str_nonetype = True
    if (
        can_cache
        and eval_succeeded
        and signature.return_annotation is inspect.Signature.empty
        and not has_str_param
        and not has_str_nonetype
    ):
        typed_signature = signature
    elif can_cache and eval_succeeded and not has_str_param and not has_str_nonetype:
        typed_signature = inspect.Signature(list(params_vals))
    else:
        unwrapped = _unwrapped_call(call)
        globalns = getattr(unwrapped, "__globals__", None)
        if globalns is None:
            globalns = (
                getattr(target_fn, "__globals__", {})
                if target_fn is not None
                else (
                    getattr(type(unwrapped).__call__, "__globals__", {})
                    if callable(unwrapped)
                    else {}
                )
            )
        typed_params = [
            inspect.Parameter(
                name=param.name,
                kind=param.kind,
                default=param.default,
                annotation=(
                    None
                    if (
                        has_str_nonetype
                        and param.annotation is type(None)
                        and type(raw_ann) is dict
                        and type(raw_ann.get(param.name)) is str
                    )
                    else get_typed_annotation(param.annotation, globalns)
                ),
            )
            for param in params_vals
        ]
        typed_signature = inspect.Signature(typed_params)
    if (
        can_cache
        and eval_succeeded
        and not has_str_param
        and pre_snap is not None
        and target_fn is not None
        and sig_cache is not None
    ):
        sig_cache.commit_put(target_fn, pre_snap, typed_signature)
    return typed_signature


def get_typed_signature(call: Callable[..., Any]) -> inspect.Signature:
    return _get_typed_signature_impl(call)


_DEFAULT_GET_TYPED_SIGNATURE: Any = get_typed_signature


def get_typed_annotation(annotation: Any, globalns: dict[str, Any]) -> Any:
    if isinstance(annotation, str):
        annotation = ForwardRef(annotation)
        annotation = evaluate_forwardref(annotation, globalns, globalns)
        if annotation is type(None):
            return None
    return annotation


_DEFAULT_GET_TYPED_ANNOTATION: Any = get_typed_annotation


def get_typed_return_annotation(call: Callable[..., Any]) -> Any:
    signature = _get_signature(call)
    unwrapped = _unwrapped_call(call)
    annotation = signature.return_annotation

    if annotation is inspect.Signature.empty:
        return None

    globalns = getattr(unwrapped, "__globals__", {})
    return get_typed_annotation(annotation, globalns)


_DEFAULT_GET_TYPED_RETURN_ANNOTATION: Any = get_typed_return_annotation
_DEFAULT_LENIENT_ISSUBCLASS: Any = lenient_issubclass
_DEFAULT_IS_UPLOADFILE_OR_NONABLE: Any = is_uploadfile_or_nonable_uploadfile_annotation
_DEFAULT_IS_UPLOADFILE_SEQUENCE: Any = is_uploadfile_sequence_annotation
_DEFAULT_FIELD_ANNOTATION_IS_SCALAR: Any = field_annotation_is_scalar
_DEFAULT_IS_SCALAR_FIELD: Any = is_scalar_field
_BUILTIN_SCALAR_TYPES: frozenset[type[Any]] = frozenset({int, str, float, bool, bytes})
_BUILTIN_SCALAR_OR_NONE_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes, type(None)}
)
_INSPECT_EMPTY: Any = inspect.Parameter.empty
_CO_VARARGS: int = inspect.CO_VARARGS
_CO_VARKEYWORDS: int = inspect.CO_VARKEYWORDS


def _extract_plain_function_params_and_return(
    call: Callable[..., Any],
    *,
    include_return: bool,
) -> tuple[list[tuple[str, Any, Any]], Any] | None:
    if (
        sys.version_info >= (3, 14)
        or type(call) is not types.FunctionType
        or _get_signature is not _DEFAULT_GET_SIGNATURE
        or inspect.signature is not _DEFAULT_INSPECT_SIGNATURE
        or get_typed_signature is not _DEFAULT_GET_TYPED_SIGNATURE
        or get_typed_annotation is not _DEFAULT_GET_TYPED_ANNOTATION
        or (
            include_return
            and get_typed_return_annotation is not _DEFAULT_GET_TYPED_RETURN_ANNOTATION
        )
    ):
        return None
    call_dict = call.__dict__
    if call_dict and ("__signature__" in call_dict or "__wrapped__" in call_dict):
        return None
    raw_ann = call.__annotations__
    if type(raw_ann) is not dict:
        return None
    has_ann = bool(raw_ann)
    if has_ann:
        for ann_val in raw_ann.values():
            if isinstance(ann_val, str) or _contains_unresolved_forward_ref(ann_val):
                return None
    code = call.__code__
    pos_count = code.co_argcount
    defaults = call.__defaults__
    if defaults is not None and len(defaults) > pos_count:
        return None
    kwonly_count = code.co_kwonlyargcount
    varnames = code.co_varnames
    flags = code.co_flags
    kwdefaults = call.__kwdefaults__
    empty = _INSPECT_EMPTY
    params_out: list[tuple[str, Any, Any]] = []

    if pos_count:
        def_start = pos_count - len(defaults) if defaults else pos_count
        for i in range(pos_count):
            p_name = varnames[i]
            p_ann = raw_ann[p_name] if has_ann and p_name in raw_ann else empty
            p_def = (
                defaults[i - def_start]
                if defaults is not None and i >= def_start
                else empty
            )
            params_out.append((p_name, p_ann, p_def))

    if flags & _CO_VARARGS:
        va_name = varnames[pos_count + kwonly_count]
        va_ann = raw_ann[va_name] if has_ann and va_name in raw_ann else empty
        params_out.append((va_name, va_ann, empty))

    if kwonly_count:
        for i in range(pos_count, pos_count + kwonly_count):
            kw_name = varnames[i]
            kw_ann = raw_ann[kw_name] if has_ann and kw_name in raw_ann else empty
            kw_def = (
                kwdefaults[kw_name]
                if kwdefaults is not None and kw_name in kwdefaults
                else empty
            )
            params_out.append((kw_name, kw_ann, kw_def))

    if flags & _CO_VARKEYWORDS:
        vkw_idx = pos_count + kwonly_count + (1 if (flags & _CO_VARARGS) else 0)
        vkw_name = varnames[vkw_idx]
        vkw_ann = raw_ann[vkw_name] if has_ann and vkw_name in raw_ann else empty
        params_out.append((vkw_name, vkw_ann, empty))

    typed_return: Any = None
    if include_return and has_ann and "return" in raw_ann:
        ret_ann = raw_ann["return"]
        typed_return = None if ret_ann is inspect.Signature.empty else ret_ann
    return params_out, typed_return


def _get_typed_signature_and_return(
    call: Callable[..., Any],
) -> tuple[inspect.Signature, Any]:
    can_cache = (
        _get_signature is _DEFAULT_GET_SIGNATURE
        and get_typed_annotation is _DEFAULT_GET_TYPED_ANNOTATION
        and inspect.signature is _DEFAULT_INSPECT_SIGNATURE
    )
    target_fn: types.FunctionType | None = None
    sig_cache: _TypedSignatureCache | None = None
    pre_snap: _TypedSigSnapshot | None = None
    eval_succeeded = True
    if can_cache:
        target_fn, sig_cache = _resolve_cacheable_sig_target(call)
        if target_fn is not None and sig_cache is not None:
            pre_snap = sig_cache.prepare_put(target_fn)
    if can_cache and target_fn is not None:
        try:
            signature = inspect.signature(call, eval_str=True)
        except NameError:
            eval_succeeded = False
            if sys.version_info >= (3, 14):
                from annotationlib import Format

                signature = inspect.signature(call, annotation_format=Format.FORWARDREF)
            else:
                signature = inspect.signature(call)
        else:
            if any(
                _contains_unresolved_forward_ref(p.annotation)
                for p in signature.parameters.values()
            ) or _contains_unresolved_forward_ref(signature.return_annotation):
                eval_succeeded = False
                if sys.version_info >= (3, 14):
                    from annotationlib import Format

                    signature = inspect.signature(
                        call, annotation_format=Format.FORWARDREF
                    )
                else:
                    signature = inspect.signature(call)
    else:
        signature = _get_signature(call)

    params_vals = signature.parameters.values()
    ret_ann = signature.return_annotation
    raw_ann = target_fn.__annotations__ if target_fn is not None else None
    custom_typed_ann = get_typed_annotation is not _DEFAULT_GET_TYPED_ANNOTATION
    has_str_param = any(isinstance(p.annotation, str) for p in params_vals)
    has_str_nonetype = (
        eval_succeeded
        and type(raw_ann) is dict
        and any(
            p.annotation is type(None) and type(raw_ann.get(p.name)) is str
            for p in params_vals
        )
    )
    has_str_ret = isinstance(ret_ann, str)
    if custom_typed_ann or has_str_param or has_str_ret:
        unwrapped_ret = _unwrapped_call(call)
        globalns = getattr(unwrapped_ret, "__globals__", None)
        if globalns is None:
            globalns = (
                getattr(target_fn, "__globals__", {})
                if target_fn is not None
                else (
                    getattr(type(unwrapped_ret).__call__, "__globals__", {})
                    if callable(unwrapped_ret)
                    else {}
                )
            )
    else:
        globalns = {}
    if (
        not custom_typed_ann
        and not has_str_param
        and not has_str_nonetype
        and ret_ann is inspect.Signature.empty
    ):
        typed_signature = signature
    elif not custom_typed_ann and not has_str_param and not has_str_nonetype:
        typed_signature = inspect.Signature(list(params_vals))
    else:
        typed_params = [
            inspect.Parameter(
                name=param.name,
                kind=param.kind,
                default=param.default,
                annotation=(
                    None
                    if (
                        has_str_nonetype
                        and param.annotation is type(None)
                        and type(raw_ann) is dict
                        and type(raw_ann.get(param.name)) is str
                    )
                    else get_typed_annotation(param.annotation, globalns)
                ),
            )
            for param in params_vals
        ]
        typed_signature = inspect.Signature(typed_params)

    if ret_ann is inspect.Signature.empty:
        typed_return: Any = None
    elif has_str_ret:
        typed_return = _DEFERRED_RETURN_ANNOTATION
    elif (
        eval_succeeded
        and ret_ann is type(None)
        and type(raw_ann) is dict
        and type(raw_ann.get("return")) is str
    ):
        typed_return = None
    elif custom_typed_ann:
        typed_return = get_typed_annotation(ret_ann, globalns)
    else:
        typed_return = ret_ann

    if (
        can_cache
        and eval_succeeded
        and not has_str_param
        and pre_snap is not None
        and not pre_snap[6]
        and target_fn is not None
        and sig_cache is not None
    ):
        sig_cache.commit_put(target_fn, pre_snap, typed_signature)
    return typed_signature, typed_return


_STREAM_ORIGINS = {
    AsyncIterable,
    AsyncIterator,
    AsyncGenerator,
    Iterable,
    Iterator,
    Generator,
}


def get_stream_item_type(annotation: Any) -> Any | None:
    origin = get_origin(annotation)
    if origin is not None and origin in _STREAM_ORIGINS:
        type_args = get_args(annotation)
        if type_args:
            return type_args[0]
        return Any
    return None


def _check_dependency_cycle(
    call: Callable[..., Any],
    call_stack: tuple[Callable[..., Any], ...],
) -> None:
    for idx, existing in enumerate(call_stack):
        if existing is call:
            cycle_calls = (*call_stack[idx:], call)
            cycle_path = " -> ".join(
                getattr(c, "__qualname__", None)
                or getattr(c, "__name__", None)
                or repr(c)
                for c in cycle_calls
            )
            raise FastAPIError(f"Circular dependency detected: {cycle_path}")


def get_dependant(
    *,
    path: str,
    call: Callable[..., Any],
    name: str | None = None,
    own_oauth_scopes: list[str] | None = None,
    parent_oauth_scopes: list[str] | None = None,
    use_cache: bool = True,
    scope: Literal["function", "request"] | None = None,
    concurrency: _DependencyConcurrency | None = None,
    _call_stack: tuple[Callable[..., Any], ...] = (),
    _build_cache: _DependantBuildCache | None = None,
    _allow_cache: bool = False,
    _out_return_annotation: list[Any] | None = None,
) -> Dependant:
    _check_dependency_cycle(call, _call_stack)
    call_id = 0
    subtree_key: _SubtreeKey | None = None
    exact_key: _ExactKey | None = None
    if _build_cache is not None:
        call_id = id(call)
        own_key = tuple(own_oauth_scopes) if own_oauth_scopes is not None else None
        parent_key = (
            tuple(parent_oauth_scopes) if parent_oauth_scopes is not None else None
        )
        subtree_key = (call_id, own_key, parent_key, scope)
        conc_key = id(concurrency) if concurrency is not None else None
        exact_key = (subtree_key, name, use_cache, conc_key)
        if _allow_cache:
            cached_exact = _build_cache.exact_sub_dependants.get(exact_key)
            if (
                cached_exact is not None
                and cached_exact.call is call
                and cached_exact.concurrency is concurrency
            ):
                return cached_exact
        cached_sub = _build_cache.sub_dependants.get(subtree_key)
        if cached_sub is not None and cached_sub.call is call:
            cloned = _clone_dependant_for_edge(
                cached_sub,
                name=name,
                use_cache=use_cache,
                concurrency=concurrency,
            )
            if _allow_cache:
                _build_cache.exact_sub_dependants[exact_key] = cloned
            return cloned
        analyzed = _build_cache.call_analysis.get(call_id)
        if analyzed is not None and analyzed[0].call is call:
            template, cached_is_gen, cached_specs = analyzed
            dependencies: list[Dependant] = _ScopeTrackedList()
            if cached_specs:
                next_call_stack = (*_call_stack, call)
                current_scopes = (parent_oauth_scopes or []) + (own_oauth_scopes or [])
                for (
                    spec_name,
                    spec_call,
                    spec_own_scopes,
                    spec_use_cache,
                    spec_scope,
                    spec_concurrency,
                ) in cached_specs:
                    if (
                        spec_scope == "function"
                        and cached_is_gen
                        and (not scope or scope == "request")
                    ):
                        call_name = getattr(call, "__name__", "<unnamed_callable>")
                        raise DependencyScopeError(
                            f'The dependency "{call_name}" has a scope of '
                            '"request", it cannot depend on dependencies with scope "function".'
                        )
                    dependencies.append(
                        get_dependant(
                            path=path,
                            call=spec_call,
                            name=spec_name,
                            own_oauth_scopes=_ScopeTrackedList(spec_own_scopes),
                            parent_oauth_scopes=_ScopeTrackedList(current_scopes),
                            use_cache=spec_use_cache,
                            scope=spec_scope,
                            concurrency=spec_concurrency,
                            _call_stack=next_call_stack,
                            _build_cache=_build_cache,
                            _allow_cache=True,
                        )
                    )
            dependant = _clone_dependant_from_template(
                template,
                dependencies=dependencies,
                name=name,
                own_oauth_scopes=own_oauth_scopes,
                parent_oauth_scopes=parent_oauth_scopes,
                use_cache=use_cache,
                path=path,
                scope=scope,
                concurrency=concurrency,
                call=call,
            )
            if _allow_cache:
                _build_cache.sub_dependants[subtree_key] = dependant
                _build_cache.exact_sub_dependants[exact_key] = dependant
            return dependant

    dep_target_fn: types.FunctionType | None = None
    dep_sig_cache: _TypedSignatureCache | None = None
    dep_is_plain_fn = False
    dep_analysis_cache: _DependantCallAnalysisCache | None = None
    dep_pre_snap: _TypedSigSnapshot | None = None
    if (
        _allow_cache
        and _build_cache is not None
        and _out_return_annotation is None
        and _build_cache.use_global_cache
    ):
        dep_target_fn, dep_sig_cache = _resolve_cacheable_sig_target(call)
        if dep_target_fn is not None and dep_sig_cache is not None:
            dep_is_plain_fn = dep_sig_cache is _FUNC_TYPED_SIG_CACHE
            dep_analysis_cache = (
                _FUNC_DEP_ANALYSIS_CACHE
                if dep_is_plain_fn
                else _BOUND_CALL_DEP_ANALYSIS_CACHE
            )
            cached_tmpl, cached_plan, cached_entry = dep_analysis_cache.get_with_plan(
                dep_target_fn,
                call,
                _build_cache.path_param_names,
                _call_stack,
            )
            if cached_tmpl is not None:
                assert cached_entry is not None
                if cached_plan is not None or not cached_tmpl.sub_dep_specs:
                    _build_cache.node_cache_info[call_id] = (
                        call,
                        dep_target_fn,
                        dep_is_plain_fn,
                        cached_entry,
                    )
                if cached_plan is not None:
                    return _instantiate_subtree_node(
                        cached_plan.nodes,
                        0,
                        call=call,
                        path=path,
                        name=name,
                        own_key=own_key,
                        parent_key=parent_key,
                        use_cache=use_cache,
                        scope=scope,
                        concurrency=concurrency,
                        build_cache=_build_cache,
                    )
                dependencies = _ScopeTrackedList()
                if cached_tmpl.sub_dep_specs:
                    next_call_stack = (*_call_stack, call)
                    current_scopes = (parent_oauth_scopes or []) + (
                        own_oauth_scopes or []
                    )
                    for (
                        spec_name,
                        spec_call,
                        spec_own_scopes,
                        spec_use_cache,
                        spec_scope,
                        spec_concurrency,
                    ) in cached_tmpl.sub_dep_specs:
                        if (
                            spec_scope == "function"
                            and cached_tmpl.is_gen
                            and (not scope or scope == "request")
                        ):
                            call_name = getattr(call, "__name__", "<unnamed_callable>")
                            raise DependencyScopeError(
                                f'The dependency "{call_name}" has a scope of '
                                '"request", it cannot depend on dependencies with scope "function".'
                            )
                        dependencies.append(
                            get_dependant(
                                path=path,
                                call=spec_call,
                                name=spec_name,
                                own_oauth_scopes=_ScopeTrackedList(spec_own_scopes),
                                parent_oauth_scopes=_ScopeTrackedList(current_scopes),
                                use_cache=spec_use_cache,
                                scope=spec_scope,
                                concurrency=spec_concurrency,
                                _call_stack=next_call_stack,
                                _build_cache=_build_cache,
                                _allow_cache=True,
                            )
                        )
                dependant = _new_dependant_from_cached_template(
                    cached_tmpl,
                    dependencies=dependencies,
                    name=name,
                    call=call,
                    own_oauth_scopes=(
                        _ScopeTrackedList(own_oauth_scopes)
                        if own_oauth_scopes is not None
                        else None
                    ),
                    parent_oauth_scopes=(
                        _ScopeTrackedList(parent_oauth_scopes)
                        if parent_oauth_scopes is not None
                        else None
                    ),
                    use_cache=use_cache,
                    path=path,
                    scope=scope,
                    concurrency=concurrency,
                    clone_fields=_build_cache.clone_fields,
                )
                assert subtree_key is not None and exact_key is not None
                _build_cache.call_analysis[call_id] = (
                    dependant,
                    cached_tmpl.is_gen,
                    cached_tmpl.sub_dep_specs,
                )
                _build_cache.sub_dependants[subtree_key] = dependant
                _build_cache.exact_sub_dependants[exact_key] = dependant
                return dependant
            dep_pre_snap = dep_analysis_cache.prepare_put(dep_target_fn)

    next_call_stack = (*_call_stack, call)
    dependant = Dependant(
        call=call,
        name=name,
        path=path,
        use_cache=use_cache,
        scope=scope,
        concurrency=concurrency,
        own_oauth_scopes=own_oauth_scopes,
        parent_oauth_scopes=parent_oauth_scopes,
    )
    current_scopes = (parent_oauth_scopes or []) + (own_oauth_scopes or [])
    path_param_names = (
        _build_cache.path_param_names
        if _build_cache is not None
        else (
            set()
            if (
                "{" not in path
                and _CAN_SKIP_GET_PATH_PARAM_NAMES
                and get_path_param_names is _DEFAULT_GET_PATH_PARAM_NAMES
            )
            else get_path_param_names(path)
        )
    )
    build_cache = _build_cache
    fast_plain_params: list[tuple[str, Any, Any]] | None = None
    if dep_pre_snap is None and dep_analysis_cache is None:
        fast_sig_res = _extract_plain_function_params_and_return(
            call, include_return=_out_return_annotation is not None
        )
        if fast_sig_res is not None:
            fast_plain_params, _fast_ret_ann = fast_sig_res
            if _out_return_annotation is not None:
                _out_return_annotation.append(_fast_ret_ann)
    signature_params: Any = None
    if fast_plain_params is None:
        if (
            _out_return_annotation is not None
            and get_typed_signature is _DEFAULT_GET_TYPED_SIGNATURE
            and get_typed_return_annotation is _DEFAULT_GET_TYPED_RETURN_ANNOTATION
        ):
            endpoint_signature, _ret_ann = _get_typed_signature_and_return(call)
            _out_return_annotation.append(_ret_ann)
        elif (
            dep_pre_snap is not None
            and dep_pre_snap[6]
            and dep_target_fn is not None
            and get_typed_signature is _DEFAULT_GET_TYPED_SIGNATURE
        ):
            frozen_dep_sig = _eval_signature_from_snapshot(
                call, dep_target_fn, dep_pre_snap
            )
            if frozen_dep_sig is not None:
                endpoint_signature = frozen_dep_sig
                if dep_sig_cache is not None:
                    dep_sig_cache.commit_put(
                        dep_target_fn, dep_pre_snap, frozen_dep_sig
                    )
            else:
                dep_pre_snap = None
                endpoint_signature = _get_typed_signature_impl(
                    call, skip_cache_prepare=True
                )
        elif (
            dep_analysis_cache is not None
            and get_typed_signature is _DEFAULT_GET_TYPED_SIGNATURE
        ):
            endpoint_signature = _get_typed_signature_impl(
                call,
                skip_cache_prepare=True,
                pre_snap_override=dep_pre_snap,
            )
        else:
            endpoint_signature = get_typed_signature(call)
        signature_params = endpoint_signature.parameters
    is_gen_for_scope_check: bool | None = None
    sub_dep_specs: list[_SubDepSpec] | None = [] if _build_cache is not None else None
    dep_edge_checks: list[_DepEdgeCheck] | None = (
        [] if dep_pre_snap is not None else None
    )
    field_info_checks: list[tuple[FieldInfo, tuple[Any, ...]]] | None = (
        [] if dep_pre_snap is not None else None
    )
    dep_cache_checks_ok = dep_pre_snap is not None
    param_iter: Any = (
        fast_plain_params if fast_plain_params is not None else signature_params.items()
    )
    for item in param_iter:
        if fast_plain_params is not None:
            param_name, param_annotation, param_default = item
            raw_dep_obj = None
        else:
            param_name, param = item
            param_annotation = param.annotation
            param_default = param.default
            if dep_cache_checks_ok and dep_target_fn is not None:
                raw_dep_obj, raw_fi_objs, has_standalone_pgm = (
                    _extract_raw_param_objects(param)
                )
                if has_standalone_pgm:
                    dep_cache_checks_ok = False
                elif raw_fi_objs:
                    for raw_fi_obj in raw_fi_objs:
                        fp = _fingerprint_field_info(raw_fi_obj, dep_target_fn)
                        if fp is None or field_info_checks is None:
                            dep_cache_checks_ok = False
                            break
                        field_info_checks.append((raw_fi_obj, fp))
            else:
                raw_dep_obj = None
        param_details = analyze_param(
            param_name=param_name,
            annotation=param_annotation,
            value=param_default,
            path_param_names=path_param_names,
        )
        if param_details.depends is not None:
            dep_call = param_details.depends.dependency
            assert dep_call
            if dep_cache_checks_ok:
                if (
                    raw_dep_obj is None
                    or dep_edge_checks is None
                    or type(raw_dep_obj) not in (params.Depends, params.Security)
                ):
                    dep_cache_checks_ok = False
                else:
                    dep_edge_checks.append(
                        (
                            raw_dep_obj,
                            raw_dep_obj.dependency,
                            raw_dep_obj.use_cache,
                            raw_dep_obj.scope,
                            raw_dep_obj._concurrency,
                            (
                                (
                                    tuple(raw_dep_obj.scopes)
                                    if raw_dep_obj.scopes is not None
                                    else ()
                                )
                                if isinstance(raw_dep_obj, params.Security)
                                else None
                            ),
                        )
                    )
            if param_details.depends.scope == "function":
                if is_gen_for_scope_check is None:
                    is_gen_for_scope_check = (
                        _is_any_gen_callable_fast(call)
                        if (
                            _is_gen_callable is _DEFAULT_IS_GEN_CALLABLE
                            and _is_async_gen_callable is _DEFAULT_IS_ASYNC_GEN_CALLABLE
                        )
                        else (_is_gen_callable(call) or _is_async_gen_callable(call))
                    )
                if is_gen_for_scope_check and (not scope or scope == "request"):
                    call_name = getattr(call, "__name__", "<unnamed_callable>")
                    raise DependencyScopeError(
                        f'The dependency "{call_name}" has a scope of '
                        '"request", it cannot depend on dependencies with scope "function".'
                    )
            sub_own_oauth_scopes: list[str] = _ScopeTrackedList()
            if isinstance(param_details.depends, params.Security):
                if param_details.depends.scopes:
                    sub_own_oauth_scopes = _ScopeTrackedList(
                        param_details.depends.scopes
                    )
            if build_cache is None and _is_default_get_path_param_names():
                build_cache = _DependantBuildCache(path_param_names)
            sub_dependant = get_dependant(
                path=path,
                call=dep_call,
                name=param_name,
                own_oauth_scopes=sub_own_oauth_scopes,
                parent_oauth_scopes=_ScopeTrackedList(current_scopes),
                use_cache=param_details.depends.use_cache,
                scope=param_details.depends.scope,
                concurrency=param_details.depends._concurrency,
                _call_stack=next_call_stack,
                _build_cache=build_cache,
                _allow_cache=True,
            )
            dependant.dependencies.append(sub_dependant)
            if sub_dep_specs is not None:
                sub_dep_specs.append(
                    (
                        param_name,
                        dep_call,
                        tuple(sub_own_oauth_scopes),
                        param_details.depends.use_cache,
                        param_details.depends.scope,
                        param_details.depends._concurrency,
                    )
                )
            continue
        if _add_non_field_param_to_dependency(
            param_name=param_name,
            type_annotation=param_details.type_annotation,
            dependant=dependant,
            bypass_scope_version=True,
        ):
            assert param_details.field is None, (
                f"Cannot specify multiple FastAPI annotations for {param_name!r}"
            )
            continue
        assert param_details.field is not None
        if isinstance(param_details.field.field_info, params.Body):
            dependant.body_params.append(param_details.field)
        else:
            add_param_to_fields(field=param_details.field, dependant=dependant)
    if _build_cache is not None:
        assert sub_dep_specs is not None
        sub_dep_specs_tuple = tuple(sub_dep_specs)
        cached_is_gen_val = bool(is_gen_for_scope_check)
        if (
            dep_cache_checks_ok
            and dep_pre_snap is not None
            and dep_target_fn is not None
            and dep_analysis_cache is not None
            and dep_edge_checks is not None
            and field_info_checks is not None
            and not dependant.body_params
            and not dependant.path_params
            and (
                not path_param_names
                or frozenset(signature_params.keys()).isdisjoint(path_param_names)
            )
            and _can_use_dep_analysis_cache()
        ):
            schema_checks = _collect_model_field_schema_checks(
                (
                    *dependant.query_params,
                    *dependant.header_params,
                    *dependant.cookie_params,
                )
            )
            if schema_checks is not None:
                cached_is_gen_val = (
                    bool(is_gen_for_scope_check)
                    if is_gen_for_scope_check is not None
                    else (
                        _is_any_gen_callable_fast(call)
                        if (
                            _is_gen_callable is _DEFAULT_IS_GEN_CALLABLE
                            and _is_async_gen_callable is _DEFAULT_IS_ASYNC_GEN_CALLABLE
                        )
                        else (_is_gen_callable(call) or _is_async_gen_callable(call))
                    )
                )
                tmpl = _CachedCallTemplate(
                    param_names=frozenset(signature_params.keys()),
                    query_params=tuple(
                        _clone_model_field(f) for f in dependant.query_params
                    ),
                    header_params=tuple(
                        _clone_model_field(f) for f in dependant.header_params
                    ),
                    cookie_params=tuple(
                        _clone_model_field(f) for f in dependant.cookie_params
                    ),
                    request_param_name=dependant.request_param_name,
                    websocket_param_name=dependant.websocket_param_name,
                    http_connection_param_name=dependant.http_connection_param_name,
                    response_param_name=dependant.response_param_name,
                    background_tasks_param_name=dependant.background_tasks_param_name,
                    security_scopes_param_name=dependant.security_scopes_param_name,
                    is_gen=cached_is_gen_val,
                    sub_dep_specs=sub_dep_specs_tuple,
                    dep_edge_checks=tuple(dep_edge_checks),
                    field_info_checks=tuple(field_info_checks),
                    schema_checks=schema_checks,
                )
                subtree_plan = _build_subtree_plan(
                    root_call=call,
                    root_target_fn=dep_target_fn,
                    root_is_plain_fn=dep_is_plain_fn,
                    root_tmpl=tmpl,
                    root_pre_snap=dep_pre_snap,
                    build_cache=_build_cache,
                )
                committed_entry = dep_analysis_cache.commit_put(
                    dep_target_fn,
                    dep_pre_snap,
                    tmpl,
                    subtree_plan,
                    signature_params,
                )
                if committed_entry is not None:
                    _build_cache.node_cache_info[call_id] = (
                        call,
                        dep_target_fn,
                        dep_is_plain_fn,
                        committed_entry,
                    )
        _build_cache.call_analysis[call_id] = (
            dependant,
            cached_is_gen_val,
            sub_dep_specs_tuple,
        )
        if _allow_cache:
            assert subtree_key is not None and exact_key is not None
            _build_cache.sub_dependants[subtree_key] = dependant
            _build_cache.exact_sub_dependants[exact_key] = dependant
    return dependant


_NON_FIELD_PARAM_BASES = (
    Request,
    WebSocket,
    HTTPConnection,
    Response,
    StarletteBackgroundTasks,
    SecurityScopes,
)


def _add_non_field_param_to_dependency(
    *,
    param_name: str,
    type_annotation: Any,
    dependant: Dependant,
    bypass_scope_version: bool = False,
) -> bool | None:
    if lenient_issubclass is _DEFAULT_LENIENT_ISSUBCLASS:
        if not isinstance(type_annotation, type):
            return None
        try:
            if not issubclass(type_annotation, _NON_FIELD_PARAM_BASES):
                return None
        except TypeError:
            pass
    if lenient_issubclass(type_annotation, Request):
        if bypass_scope_version:
            object.__setattr__(dependant, "request_param_name", param_name)
        else:
            dependant.request_param_name = param_name
        return True
    elif lenient_issubclass(type_annotation, WebSocket):
        if bypass_scope_version:
            object.__setattr__(dependant, "websocket_param_name", param_name)
        else:
            dependant.websocket_param_name = param_name
        return True
    elif lenient_issubclass(type_annotation, HTTPConnection):
        if bypass_scope_version:
            object.__setattr__(dependant, "http_connection_param_name", param_name)
        else:
            dependant.http_connection_param_name = param_name
        return True
    elif lenient_issubclass(type_annotation, Response):
        if bypass_scope_version:
            object.__setattr__(dependant, "response_param_name", param_name)
        else:
            dependant.response_param_name = param_name
        return True
    elif lenient_issubclass(type_annotation, StarletteBackgroundTasks):
        if bypass_scope_version:
            object.__setattr__(dependant, "background_tasks_param_name", param_name)
        else:
            dependant.background_tasks_param_name = param_name
        return True
    elif lenient_issubclass(type_annotation, SecurityScopes):
        if bypass_scope_version:
            object.__setattr__(dependant, "security_scopes_param_name", param_name)
        else:
            dependant.security_scopes_param_name = param_name
        return True
    return None


def add_non_field_param_to_dependency(
    *, param_name: str, type_annotation: Any, dependant: Dependant
) -> bool | None:
    return _add_non_field_param_to_dependency(
        param_name=param_name,
        type_annotation=type_annotation,
        dependant=dependant,
    )


@dataclass
class ParamDetails:
    type_annotation: Any
    depends: params.Depends | None
    field: ModelField | None


_DEFAULT_IS_TYPEALIASTYPE: Any = is_typealiastype
_DEFAULT_GET_ORIGIN: Any = get_origin
_DEFAULT_GET_ARGS: Any = get_args
_NON_TYPEALIAS_TYPES: frozenset[type[Any]] = frozenset(
    {
        type,
        types.UnionType,
        _ANNOTATED_ALIAS_TYPE,
        types.GenericAlias,
        _MODEL_METACLASS,
        _ENUM_METACLASS,
    }
)
_NON_ANNOTATED_TYPES: frozenset[type[Any]] = frozenset(
    {
        type,
        types.UnionType,
        types.GenericAlias,
        _MODEL_METACLASS,
        _ENUM_METACLASS,
    }
)
_BUILTIN_NON_SPECIAL_TYPES: frozenset[type[Any]] = frozenset(
    {
        int,
        str,
        float,
        bool,
        bytes,
        type(None),
        dict,
        list,
        tuple,
        set,
        frozenset,
        object,
    }
)
_FASTAPI_SPECIFIC_ANNOTATIONS = (params.Param, params.Body, params.Depends)
_KNOWN_IN_PARAM_TYPES: frozenset[type[Any]] = frozenset(
    {params.Path, params.Query, params.Header, params.Cookie}
)
_NON_FORM_FIELD_INFO_TYPES: frozenset[type[Any]] = frozenset(
    {
        FieldInfo,
        params.Param,
        params.Path,
        params.Query,
        params.Header,
        params.Cookie,
        params.Body,
    }
)
_NO_CONVERT_UNDERSCORES_TYPES: frozenset[type[Any]] = frozenset(
    {
        FieldInfo,
        params.Param,
        params.Path,
        params.Query,
        params.Cookie,
        params.Body,
        params.Form,
        params.File,
    }
)


def analyze_param(
    *,
    param_name: str,
    annotation: Any,
    value: Any,
    path_param_names: set[str],
) -> ParamDetails:
    is_path_param = param_name in path_param_names
    field_info = None
    depends = None
    type_annotation: Any = Any
    use_annotation: Any = Any
    if annotation is not inspect.Signature.empty:
        if (
            is_typealiastype is not _DEFAULT_IS_TYPEALIASTYPE
            or type(annotation) not in _NON_TYPEALIAS_TYPES
        ) and is_typealiastype(annotation):
            # unpack in case PEP 695 type syntax is used
            annotation = annotation.__value__
        use_annotation = annotation
        type_annotation = annotation
    # Extract Annotated info
    use_ann_type = type(use_annotation)
    is_annotated = False
    if (
        use_ann_type is _ANNOTATED_ALIAS_TYPE
        and get_origin is _DEFAULT_GET_ORIGIN
        and get_args is _DEFAULT_GET_ARGS
    ):
        is_annotated = True
        type_annotation = use_annotation.__origin__
        meta = use_annotation.__metadata__
        fastapi_annotation: FieldInfo | params.Depends | None = None
        if len(meta) == 1:
            m0 = meta[0]
            if isinstance(m0, _FASTAPI_SPECIFIC_ANNOTATIONS):
                fastapi_annotation = m0
        else:
            for arg in reversed(meta):
                if isinstance(arg, _FASTAPI_SPECIFIC_ANNOTATIONS):
                    fastapi_annotation = arg
                    break
    elif (
        get_origin is not _DEFAULT_GET_ORIGIN
        or use_ann_type not in _NON_ANNOTATED_TYPES
    ) and get_origin(use_annotation) is Annotated:
        is_annotated = True
        annotated_args = get_args(annotation)
        type_annotation = annotated_args[0]
        fastapi_annotations = [
            arg
            for arg in annotated_args[1:]
            if isinstance(arg, (FieldInfo, params.Depends))
        ]
        fastapi_specific_annotations = [
            arg
            for arg in fastapi_annotations
            if isinstance(arg, _FASTAPI_SPECIFIC_ANNOTATIONS)
        ]
        if fastapi_specific_annotations:
            fastapi_annotation = fastapi_specific_annotations[-1]
        else:
            fastapi_annotation = None
    else:
        fastapi_annotation = None

    if is_annotated:
        # Set default for Annotated FieldInfo
        if isinstance(fastapi_annotation, FieldInfo):
            # Copy `field_info` because we mutate `field_info.default` below.
            field_info = copy_field_info(
                field_info=fastapi_annotation,
                annotation=use_annotation,
            )
            assert (
                field_info.default == Undefined or field_info.default == RequiredParam
            ), (
                f"`{field_info.__class__.__name__}` default value cannot be set in"
                f" `Annotated` for {param_name!r}. Set the default value with `=` instead."
            )
            if value is not inspect.Signature.empty:
                assert not is_path_param, "Path parameters cannot have default values"
                field_info.default = value
            else:
                field_info.default = RequiredParam
        # Get Annotated Depends
        elif isinstance(fastapi_annotation, params.Depends):
            depends = fastapi_annotation
    # Get Depends from default value
    if isinstance(value, params.Depends):
        assert depends is None, (
            "Cannot specify `Depends` in `Annotated` and default value"
            f" together for {param_name!r}"
        )
        assert field_info is None, (
            "Cannot specify a FastAPI annotation in `Annotated` and `Depends` as a"
            f" default value together for {param_name!r}"
        )
        depends = value
    # Get FieldInfo from default value
    elif isinstance(value, FieldInfo):
        assert field_info is None, (
            "Cannot specify FastAPI annotations in `Annotated` and default value"
            f" together for {param_name!r}"
        )
        field_info = copy(value)
        field_info.annotation = type_annotation

    # Get Depends from type annotation
    if depends is not None and depends.dependency is None:
        # Copy `depends` before mutating it
        depends = copy(depends)
        depends = dataclasses.replace(depends, dependency=type_annotation)

    # Handle non-param type annotations like Request
    # Only apply special handling when there's no explicit Depends - if there's a Depends,
    # the dependency will be called and its return value used instead of the special injection
    type_ann_type = type(type_annotation)
    is_special_type = (
        depends is None
        and not (
            lenient_issubclass is _DEFAULT_LENIENT_ISSUBCLASS
            and (
                type_ann_type is types.UnionType
                or type_ann_type is types.GenericAlias
                or (
                    type_ann_type is type
                    and type_annotation in _BUILTIN_NON_SPECIAL_TYPES
                )
            )
        )
        and lenient_issubclass(
            type_annotation,
            (
                Request,
                WebSocket,
                HTTPConnection,
                Response,
                StarletteBackgroundTasks,
                SecurityScopes,
            ),
        )
    )
    # Handle default assignations, neither field_info nor depends was not found in Annotated nor default value
    known_scalar_field = False
    if is_special_type:
        assert field_info is None, (
            f"Cannot specify FastAPI annotation for type {type_annotation!r}"
        )
    elif field_info is None and depends is None:
        default_value = value if value is not inspect.Signature.empty else RequiredParam
        is_builtin_scalar_ann = (
            type_ann_type is type and type_annotation in _BUILTIN_SCALAR_TYPES
        )
        if not is_builtin_scalar_ann and type_ann_type is types.UnionType:
            u_args = type_annotation.__args__
            if len(u_args) == 2:
                a0, a1 = u_args
                is_builtin_scalar_ann = (
                    type(a0) is type
                    and type(a1) is type
                    and a0 in _BUILTIN_SCALAR_OR_NONE_TYPES
                    and a1 in _BUILTIN_SCALAR_OR_NONE_TYPES
                )
            else:
                is_builtin_scalar_ann = True
                for ua in u_args:
                    if type(ua) is not type or ua not in _BUILTIN_SCALAR_OR_NONE_TYPES:
                        is_builtin_scalar_ann = False
                        break
        if is_path_param:
            # We might check here that `default_value is RequiredParam`, but the fact is that the same
            # parameter might sometimes be a path parameter and sometimes not. See
            # `tests/test_infer_param_optionality.py` for an example.
            field_info = params._new_default_path(use_annotation)
            known_scalar_field = is_builtin_scalar_ann and not is_annotated
        elif (
            is_builtin_scalar_ann
            and is_uploadfile_or_nonable_uploadfile_annotation
            is _DEFAULT_IS_UPLOADFILE_OR_NONABLE
            and is_uploadfile_sequence_annotation is _DEFAULT_IS_UPLOADFILE_SEQUENCE
            and field_annotation_is_scalar is _DEFAULT_FIELD_ANNOTATION_IS_SCALAR
            and _compat_shared.field_annotation_is_scalar
            is _compat_shared._DEFAULT_FIELD_ANNOTATION_IS_SCALAR
            and _compat_shared.field_annotation_is_complex
            is _compat_shared._DEFAULT_FIELD_ANNOTATION_IS_COMPLEX
        ):
            field_info = params._new_default_query(use_annotation, default_value)
            known_scalar_field = not is_annotated
        elif is_uploadfile_or_nonable_uploadfile_annotation(
            type_annotation
        ) or is_uploadfile_sequence_annotation(type_annotation):
            field_info = params._new_default_file(use_annotation, default_value)
        elif not field_annotation_is_scalar(annotation=type_annotation):
            field_info = params._new_default_body(use_annotation, default_value)
        else:
            field_info = params._new_default_query(use_annotation, default_value)
            known_scalar_field = not is_annotated
        if is_annotated:
            inferred_default = field_info.default
            field_info = copy_field_info(
                field_info=field_info,
                annotation=use_annotation,
            )
            field_info.default = inferred_default
            if is_path_param:
                # A default factory can apply when this endpoint is used without the
                # path parameter, but path parameters must always be required.
                field_info.default_factory = None

    field = None
    # It's a field_info, not a dependency
    if field_info is not None:
        fi_type = type(field_info)
        # Handle field_info.in_
        if is_path_param:
            assert isinstance(field_info, params.Path), (
                f"Cannot use `{field_info.__class__.__name__}` for path param"
                f" {param_name!r}"
            )
        elif (
            fi_type not in _KNOWN_IN_PARAM_TYPES
            and isinstance(field_info, params.Param)
            and getattr(field_info, "in_", None) is None
        ):
            field_info.in_ = params.ParamTypes.query
        use_annotation_from_field_info = use_annotation
        if fi_type not in _NON_FORM_FIELD_INFO_TYPES and isinstance(
            field_info, params.Form
        ):
            ensure_multipart_is_installed()
            if _get_form_union_models(field_info.annotation):
                field_info.annotation = _add_form_union_validators(
                    field_info.annotation
                )
        validation_alias = field_info.validation_alias
        if (
            validation_alias is not None
            and isinstance(field_info, params.Path)
            and isinstance(validation_alias, AliasChoices)
            and all(isinstance(choice, str) for choice in validation_alias.choices)
        ):
            for choice in cast(list[str], validation_alias.choices):
                if choice in path_param_names:
                    # Resolve the route name for both validation and OpenAPI without
                    # changing metadata shared with other routes.
                    field_info = copy(field_info)
                    field_info.validation_alias = choice
                    break
        if (
            not field_info.alias
            and fi_type not in _NO_CONVERT_UNDERSCORES_TYPES
            and getattr(field_info, "convert_underscores", None)
        ):
            alias = param_name.replace("_", "-")
        else:
            alias = field_info.alias or param_name
        field_info.alias = alias
        field = create_model_field(
            name=param_name,
            type_=use_annotation_from_field_info,
            default=field_info.default,
            alias=alias,
            field_info=field_info,
        )
        if not (
            known_scalar_field
            and is_scalar_field is _DEFAULT_IS_SCALAR_FIELD
            and field_annotation_is_scalar is _DEFAULT_FIELD_ANNOTATION_IS_SCALAR
            and _compat_shared.field_annotation_is_scalar
            is _compat_shared._DEFAULT_FIELD_ANNOTATION_IS_SCALAR
            and _compat_shared.field_annotation_is_complex
            is _compat_shared._DEFAULT_FIELD_ANNOTATION_IS_COMPLEX
            and field.field_info is field_info
            and not isinstance(field_info, params.Body)
            and field.field_info.annotation is type_annotation
        ):
            if is_path_param:
                assert is_scalar_field(field=field), (
                    "Path params must be of one of the supported types"
                )
            elif isinstance(field_info, params.Query):
                assert (
                    is_scalar_field(field)
                    or field_annotation_is_scalar_sequence(field.field_info.annotation)
                    or _get_model_type(field.field_info.annotation) is not None
                ), f"Query parameter {param_name!r} must be one of the supported types"

    return ParamDetails(type_annotation=type_annotation, depends=depends, field=field)


def add_param_to_fields(*, field: ModelField, dependant: Dependant) -> None:
    field_info = field.field_info
    field_info_in = getattr(field_info, "in_", None)
    if field_info_in == params.ParamTypes.path:
        dependant.path_params.append(field)
    elif field_info_in == params.ParamTypes.query:
        dependant.query_params.append(field)
    elif field_info_in == params.ParamTypes.header:
        dependant.header_params.append(field)
    else:
        assert field_info_in == params.ParamTypes.cookie, (
            f"non-body parameters must be in path, query, header or cookie: {field.name}"
        )
        dependant.cookie_params.append(field)


_DEFAULT_GET_DEPENDANT: Any = get_dependant
_DEFAULT_ANALYZE_PARAM: Any = analyze_param
_DEFAULT_CREATE_MODEL_FIELD: Any = create_model_field
_DEFAULT_ADD_PARAM_TO_FIELDS: Any = add_param_to_fields
_DEFAULT_IS_GEN_CALLABLE: Any = _is_gen_callable
_DEFAULT_IS_ASYNC_GEN_CALLABLE: Any = _is_async_gen_callable
_DEFAULT_GET_PATH_PARAM_NAMES: Any = get_path_param_names
_CAN_SKIP_GET_PATH_PARAM_NAMES: bool = (
    type(get_path_param_names) is types.FunctionType
    and getattr(get_path_param_names, "__module__", None) == "fastapi.utils"
    and getattr(get_path_param_names, "__qualname__", None) == "get_path_param_names"
    and not hasattr(get_path_param_names, "__wrapped__")
)


def _is_default_get_path_param_names() -> bool:
    return (
        _CAN_SKIP_GET_PATH_PARAM_NAMES
        and get_path_param_names is _DEFAULT_GET_PATH_PARAM_NAMES
    )


_DEFAULT_DEPENDANT_CLS: Any = Dependant
_DEFAULT_DEPENDANT_INIT: Any = Dependant.__init__
_CAN_FAST_DEPENDANT_INIT: bool = (
    Dependant.__new__ is object.__new__
    and type(Dependant.__init__) is types.FunctionType
    and getattr(Dependant.__init__, "__module__", None) == "fastapi.dependencies.models"
    and getattr(Dependant.__init__, "__qualname__", None) == "Dependant.__init__"
    and not hasattr(Dependant.__init__, "__wrapped__")
)


def _can_use_dep_analysis_cache() -> bool:
    return (
        _CAN_FAST_DEPENDANT_INIT
        and Dependant is _DEFAULT_DEPENDANT_CLS
        and Dependant.__new__ is object.__new__
        and Dependant.__init__ is _DEFAULT_DEPENDANT_INIT
        and _get_signature is _DEFAULT_GET_SIGNATURE
        and get_typed_annotation is _DEFAULT_GET_TYPED_ANNOTATION
        and get_typed_signature is _DEFAULT_GET_TYPED_SIGNATURE
        and get_dependant is _DEFAULT_GET_DEPENDANT
        and inspect.signature is _DEFAULT_INSPECT_SIGNATURE
        and analyze_param is _DEFAULT_ANALYZE_PARAM
        and create_model_field is _DEFAULT_CREATE_MODEL_FIELD
        and add_param_to_fields is _DEFAULT_ADD_PARAM_TO_FIELDS
        and _is_gen_callable is _DEFAULT_IS_GEN_CALLABLE
        and _is_async_gen_callable is _DEFAULT_IS_ASYNC_GEN_CALLABLE
        and _CAN_SKIP_GET_PATH_PARAM_NAMES
        and get_path_param_names is _DEFAULT_GET_PATH_PARAM_NAMES
    )


_DEFAULT_ASYNCCONTEXTMANAGER = asynccontextmanager
_DEFAULT_CONTEXTMANAGER = contextmanager
_DEFAULT_SHIELDED_EXIT = _asynccontextmanager_with_shielded_exit


async def _solve_generator(
    *,
    dependant: Dependant,
    stack: AsyncExitStack,
    sub_values: dict[str, Any],
    request: Request | WebSocket,
    _runtime_cache: _DependantRuntimeCache | None = None,
) -> Any:
    assert dependant.call
    if _runtime_cache is not None:
        is_async_gen = _runtime_cache.call_kind == _CALL_ASYNC_GEN
        is_gen = _runtime_cache.call_kind == _CALL_GEN
        cm_factory = _runtime_cache.cm_factory
        defer_sync_gen_call = _runtime_cache.sync_gen_needs_deferred_call
    else:
        is_async_gen = _is_async_gen_callable(dependant.call)
        is_gen = not is_async_gen and _is_gen_callable(dependant.call)
        cm_factory = None
        defer_sync_gen_call = is_gen and not inspect.isgeneratorfunction(
            _impartial(dependant.call)
        )
    if is_async_gen:
        use_direct = (
            _asynccontextmanager_with_shielded_exit is _DEFAULT_SHIELDED_EXIT
            and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
            and _dep_models.asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
        )
        if use_direct:
            agen = dependant.call(**sub_values)
            request_stack: AsyncExitStack = request.scope["fastapi_inner_astack"]
            if dependant.concurrency is None:
                return await _enter_direct_async_gen_batched(
                    agen,
                    request.scope,
                    request_stack,
                    stack,
                    AsyncExitStack,
                )
            cleanup_scopes: dict[AsyncExitStack, CancelScope] = (
                request.scope.setdefault("fastapi_async_cleanup_scopes", {})
            )
            cleanup_scope = cleanup_scopes.get(request_stack)
            if cleanup_scope is None:
                # The request stack outlives both dependency scopes. Enter this
                # before the first async generator so it encloses their own scopes.
                cleanup_scope = request_stack.enter_context(
                    _AsyncCleanupScopeEntry(cleanup_scopes, request_stack)
                )
            cm: AbstractAsyncContextManager[Any] = _DirectAsyncGenCM(
                agen, cleanup_scope
            )
        else:
            cm = (
                cm_factory(**sub_values)
                if (
                    cm_factory is not None
                    and (
                        asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                        or _dep_models.asynccontextmanager
                        is not _DEFAULT_ASYNCCONTEXTMANAGER
                    )
                )
                else asynccontextmanager(dependant.call)(**sub_values)
            )
            cleanup_scopes = request.scope.setdefault(
                "fastapi_async_cleanup_scopes", {}
            )
            request_stack = request.scope["fastapi_inner_astack"]
            cleanup_scope = cleanup_scopes.get(request_stack)
            if cleanup_scope is None:
                cleanup_scope = request_stack.enter_context(
                    _AsyncCleanupScopeEntry(cleanup_scopes, request_stack)
                )
            cm = _asynccontextmanager_with_shielded_exit(cm, cleanup_scope)
    elif is_gen:
        resolved_cm_factory = (
            cm_factory
            if (
                cm_factory is not None
                and (
                    contextmanager is _DEFAULT_CONTEXTMANAGER
                    or _dep_models.contextmanager is not _DEFAULT_CONTEXTMANAGER
                )
            )
            else contextmanager(dependant.call)
        )
        if defer_sync_gen_call:
            cm = _deferred_contextmanager_in_threadpool(resolved_cm_factory, sub_values)
        else:
            cm = contextmanager_in_threadpool(resolved_cm_factory(**sub_values))
    if dependant.concurrency is not None:
        cm = _contextmanager_with_concurrency_limit(
            cm, dependant.concurrency.get_semaphore()
        )
    return await stack.enter_async_context(cm)


_DEFAULT_STARLETTE_RESPONSE = Response
_DEFAULT_STARLETTE_RESPONSE_INIT: Any = Response.__init__
_DEFAULT_STARLETTE_RESPONSE_RENDER: Any = Response.render
_DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS: Any = Response.init_headers
_DEFAULT_STARLETTE_RESPONSE_HEADERS: Any = Response.headers
_CAN_FAST_EMPTY_RESPONSE: bool = (
    isinstance(_DEFAULT_STARLETTE_RESPONSE_INIT, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_INIT.__qualname__ == "Response.__init__"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_INIT, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_RENDER, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_RENDER.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_RENDER.__qualname__ == "Response.render"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_RENDER, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS.__qualname__ == "Response.init_headers"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_HEADERS, property)
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_HEADERS.fget, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_HEADERS.fget.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_HEADERS.fget.__qualname__ == "Response.headers"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_HEADERS.fget, "__wrapped__")
    and Response.__new__ is object.__new__
    and Response.media_type is None
)


def _create_empty_response() -> Response:
    if (
        _CAN_FAST_EMPTY_RESPONSE
        and Response is _DEFAULT_STARLETTE_RESPONSE
        and Response.__new__ is object.__new__
        and Response.__init__ is _DEFAULT_STARLETTE_RESPONSE_INIT
        and Response.render is _DEFAULT_STARLETTE_RESPONSE_RENDER
        and Response.init_headers is _DEFAULT_STARLETTE_RESPONSE_INIT_HEADERS
        and Response.headers is _DEFAULT_STARLETTE_RESPONSE_HEADERS
        and Response.media_type is None
    ):
        response = _DEFAULT_STARLETTE_RESPONSE.__new__(_DEFAULT_STARLETTE_RESPONSE)
        status_none: Any = None
        response.status_code = status_none
        response.background = None
        response.body = b""
        response.raw_headers = []
        return response
    response = Response()
    del response.headers["content-length"]
    response.status_code = None  # type: ignore
    return response


def _create_empty_background_tasks() -> BackgroundTasks:
    if (
        _CAN_FAST_BG_TASK
        and BackgroundTasks is _DEFAULT_FASTAPI_BG_TASKS
        and BackgroundTasks.__new__ is object.__new__
        and BackgroundTasks.__init__ is _DEFAULT_FASTAPI_BG_TASKS_INIT
        and _DEFAULT_STARLETTE_BG_TASKS.__init__ is _DEFAULT_STARLETTE_BG_TASKS_INIT
        and "tasks" not in _DEFAULT_FASTAPI_BG_TASKS.__dict__
        and "tasks" not in _DEFAULT_STARLETTE_BG_TASKS.__dict__
        and "tasks" not in _DEFAULT_STARLETTE_BG_TASK.__dict__
    ):
        bg = _DEFAULT_FASTAPI_BG_TASKS.__new__(_DEFAULT_FASTAPI_BG_TASKS)
        bg.tasks = []
        return bg
    return BackgroundTasks()


class _SolvedDependencyBase:
    __slots__ = ("_response",)
    _response: Response | None

    @property
    def response(self) -> Response:
        if self._response is None:
            self._response = _create_empty_response()
        return self._response

    @response.setter
    def response(self, value: Response) -> None:
        self._response = value


@dataclass(init=False)
class SolvedDependency(_SolvedDependencyBase):
    __slots__ = (
        "values",
        "errors",
        "background_tasks",
        "dependency_cache",
    )
    values: dict[str, Any]
    errors: list[Any]
    background_tasks: StarletteBackgroundTasks | None
    response: Response
    dependency_cache: dict[DependencyCacheKey, Any]

    def __init__(
        self,
        values: dict[str, Any],
        errors: list[Any],
        background_tasks: StarletteBackgroundTasks | None,
        response: Response | None,
        dependency_cache: dict[DependencyCacheKey, Any],
    ) -> None:
        self.values = values
        self.errors = errors
        self.background_tasks = background_tasks
        self._response = response
        self.dependency_cache = dependency_cache

    def __replace__(self, /, **changes: Any) -> "SolvedDependency":
        params: dict[str, Any] = {
            "values": self.values,
            "errors": self.errors,
            "background_tasks": self.background_tasks,
            "response": self._response,
            "dependency_cache": self.dependency_cache,
        }
        params.update(changes)
        return self.__class__(**params)


_MISSING: Any = object()


def _get_overrides_getter(overrides: Any) -> Callable[[Any, Any], Any]:
    overrides_type = type(overrides)
    if overrides_type is dict:
        dict_get: Callable[[Any, Any], Any] = overrides.get
        return dict_get
    if (
        isinstance(overrides, dict)
        and overrides_type.get is dict.get
        and (
            overrides_type.__getitem__ is not dict.__getitem__
            or overrides_type.__contains__ is not dict.__contains__
        )
    ):

        def _dict_subclass_get(key: Any, default: Any = _MISSING) -> Any:
            return overrides[key] if key in overrides else default

        return _dict_subclass_get
    getter: Callable[[Any, Any], Any] | None = getattr(overrides, "get", None)
    if getter is not None:
        return getter

    def _fallback_get(key: Any, default: Any = _MISSING) -> Any:
        try:
            return overrides[key]
        except KeyError:
            return default

    return _fallback_get


def _observed_overrides_unchanged(
    overrides: Any,
    overrides_get: Callable[[Any, Any], Any],
    observed: dict[Any, Any],
    observed_matched: dict[Any, Any] | None,
) -> bool:
    if (
        observed_matched is not None
        and type(overrides) is dict
        and len(overrides) == len(observed_matched)
    ):
        for k, v in observed_matched.items():
            if overrides_get(k, _MISSING) is not v:
                return False
        return True
    for k, v in observed.items():
        if overrides_get(k, _MISSING) is not v:
            return False
    return True


def _reset_override_state(
    solve_state: list[Any],
    dependency_cache: dict[DependencyCacheKey, Any],
    call: Any,
    exec_or_missing: Any,
) -> dict[Any, Any]:
    observed: dict[Any, Any] = {call: exec_or_missing}
    solve_state[1] = observed
    solve_state[2] = None
    solve_state[3] = None
    solve_state[4] = False
    solve_state[7] = None if exec_or_missing is _MISSING else {call: exec_or_missing}
    if dependency_cache:
        skip_keys: set[DependencyCacheKey] | None = solve_state[0]
        if skip_keys is None:
            solve_state[0] = set(dependency_cache)
        else:
            skip_keys.update(dependency_cache)
    return observed


async def _solve_dependant(
    *,
    request: Request | WebSocket,
    dependant: Dependant,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None = None,
    dependency_cache: dict[DependencyCacheKey, Any],
    request_astack: AsyncExitStack,
    function_astack: AsyncExitStack,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    solve_state: list[Any],
    _start_dep_index: int = 0,
    _initial_values: dict[str, Any] | None = None,
    _initial_errors: list[Any] | None = None,
    _initial_subtree_cacheable: bool = True,
) -> tuple[
    dict[str, Any] | None,
    list[Any] | None,
    StarletteBackgroundTasks | None,
    Response | None,
    bool,
]:
    values: dict[str, Any] | None = _initial_values
    errors: list[Any] | None = _initial_errors
    subtree_cacheable = _initial_subtree_cacheable
    sub_deps = (
        dependant.dependencies
        if _start_dep_index == 0
        else dependant.dependencies[_start_dep_index:]
    )
    for sub_dependant in sub_deps:
        call = sub_dependant.call
        assert call is not None
        if not sub_dependant.use_cache:
            subtree_cacheable = False

        if dependency_overrides_provider:
            overrides = dependency_overrides_provider.dependency_overrides
            if overrides is not solve_state[9]:
                solve_state[9] = overrides
                solve_state[8] = None
                if solve_state[1] is not None:
                    solve_state[1] = None
                    solve_state[2] = None
                    solve_state[3] = None
                    solve_state[4] = False
                    solve_state[7] = None
                subtree_cacheable = False
                if dependency_cache:
                    skip_keys_reassigned: set[DependencyCacheKey] | None = solve_state[
                        0
                    ]
                    if skip_keys_reassigned is None:
                        solve_state[0] = set(dependency_cache)
                    else:
                        skip_keys_reassigned.update(dependency_cache)

        if not overrides:
            if solve_state[1] is not None:
                solve_state[1] = None
                solve_state[2] = None
                solve_state[3] = None
                solve_state[4] = False
                solve_state[7] = None
                subtree_cacheable = False
                if dependency_cache:
                    skip_keys: set[DependencyCacheKey] | None = solve_state[0]
                    if skip_keys is None:
                        solve_state[0] = set(dependency_cache)
                    else:
                        skip_keys.update(dependency_cache)

            use_sub_dependant = sub_dependant
            exec_call = call
            use_sub_rt = _get_dependant_runtime_cache(
                dependant=sub_dependant,
                uses_scopes_cache=uses_scopes_cache,
            )
            sub_dependant_cache_key = use_sub_rt.cache_key
            if (
                sub_dependant.use_cache
                and dependency_cache
                and (
                    (skip_keys := solve_state[0]) is None
                    or sub_dependant_cache_key not in skip_keys
                )
                and sub_dependant_cache_key in dependency_cache
            ):
                if sub_dependant.name is not None:
                    cached_val = dependency_cache[sub_dependant_cache_key]
                    if values is None:
                        values = {sub_dependant.name: cached_val}
                    else:
                        values[sub_dependant.name] = cached_val
                continue
            ovr_branch = False
            obs_at_entry: dict[Any, Any] | None = None
            v_key: Any = None
            exec_call_id = 0
            active_ids: set[int] | None = None
        else:
            observed: dict[Any, Any] | None = solve_state[1]
            if observed is None:
                overrides_get: Callable[[Any, Any], Any] = (
                    solve_state[8]
                    if solve_state[8] is not None
                    else _get_overrides_getter(overrides)
                )
                solve_state[8] = overrides_get
                exec_or_missing = overrides_get(call, _MISSING)
                observed = _reset_override_state(
                    solve_state, dependency_cache, call, exec_or_missing
                )
                subtree_cacheable = False
            else:
                cached_overrides_get: Callable[[Any, Any], Any] | None = solve_state[8]
                if cached_overrides_get is None:
                    overrides_get = _get_overrides_getter(overrides)
                    solve_state[8] = overrides_get
                else:
                    overrides_get = cached_overrides_get
                exec_or_missing = overrides_get(call, _MISSING)
                if observed.setdefault(call, exec_or_missing) is not exec_or_missing:
                    observed = _reset_override_state(
                        solve_state, dependency_cache, call, exec_or_missing
                    )
                    subtree_cacheable = False

            exec_call = call if exec_or_missing is _MISSING else exec_or_missing
            exec_call_id = id(exec_call)
            active_ids = solve_state[6]
            if active_ids and exec_call_id in active_ids:
                _check_dependency_cycle(exec_call, tuple(solve_state[5]))

            ovr_memo_key: tuple[Any, ...] | None = None
            if exec_or_missing is not _MISSING:
                observed_matched: dict[Any, Any] | None = solve_state[7]
                if observed_matched is None:
                    solve_state[7] = {call: exec_or_missing}
                else:
                    observed_matched[call] = exec_or_missing
                assert sub_dependant.path is not None
                if uses_scopes_cache is None:
                    uses_scopes_cache = {}
                orig_rt = _get_dependant_runtime_cache(
                    dependant=sub_dependant,
                    uses_scopes_cache=uses_scopes_cache,
                )
                deduped_scopes = orig_rt.oauth_scopes
                resolved_overrides: dict[tuple[Any, ...], Dependant] | None = (
                    solve_state[3]
                )
                ovr_memo_key = (
                    id(call),
                    exec_call_id,
                    sub_dependant.path,
                    sub_dependant.scope,
                    deduped_scopes,
                    sub_dependant.concurrency,
                )
                cached_ovr_dep = (
                    resolved_overrides.get(ovr_memo_key)
                    if resolved_overrides is not None
                    else None
                )
                inline_sub_rt: _DependantRuntimeCache | None = None
                if cached_ovr_dep is None:
                    ovr_path = sub_dependant.path
                    if (
                        type(exec_call) is types.FunctionType
                        and (exec_code := exec_call.__code__).co_argcount == 0
                        and exec_code.co_kwonlyargcount == 0
                        and not (exec_code.co_flags & 0x0C)
                        and (
                            not (exec_dict := exec_call.__dict__)
                            or (
                                "__signature__" not in exec_dict
                                and "__wrapped__" not in exec_dict
                            )
                        )
                        and _can_use_dep_analysis_cache()
                    ):
                        cached_ovr_dep = _new_dependant_slotted(
                            path_params=_ScopeTrackedList(),
                            query_params=_ScopeTrackedList(),
                            header_params=_ScopeTrackedList(),
                            cookie_params=_ScopeTrackedList(),
                            body_params=_ScopeTrackedList(),
                            dependencies=_ScopeTrackedList(),
                            name=sub_dependant.name,
                            call=exec_call,
                            request_param_name=None,
                            websocket_param_name=None,
                            http_connection_param_name=None,
                            response_param_name=None,
                            background_tasks_param_name=None,
                            security_scopes_param_name=None,
                            own_oauth_scopes=None,
                            parent_oauth_scopes=_ScopeTrackedList(deduped_scopes),
                            use_cache=True,
                            path=ovr_path,
                            scope=sub_dependant.scope,
                            concurrency=sub_dependant.concurrency,
                        )
                        fast_kind = _dep_models._classify_plain_fn_call_kind(exec_call)
                        if fast_kind is not None and (
                            (
                                fast_kind != _CALL_ASYNC_GEN
                                or (
                                    _dep_models._CAN_SKIP_ASYNC_CM_WRAP
                                    and _dep_models.asynccontextmanager
                                    is _dep_models._DEFAULT_ASYNCCONTEXTMANAGER
                                )
                            )
                            and (
                                fast_kind != _CALL_GEN
                                or _dep_models.contextmanager is _DEFAULT_CONTEXTMANAGER
                            )
                        ):
                            inline_sub_rt = _DependantRuntimeCache(
                                call=exec_call,
                                call_kind=fast_kind,
                                cm_factory=None,
                                sync_gen_needs_deferred_call=False,
                                oauth_scopes=deduped_scopes,
                                cache_key=(
                                    exec_call,
                                    (),
                                    sub_dependant.scope
                                    or ("request" if fast_kind >= _CALL_GEN else ""),
                                ),
                                scope=sub_dependant.scope,
                                has_no_inputs=True,
                                own_oauth_scopes_copy=None,
                                parent_oauth_scopes_copy=(
                                    list(deduped_scopes) if deduped_scopes else None
                                ),
                                security_scopes_param_name=None,
                                descendants_snapshot=() if deduped_scopes else None,
                                scope_version=_dep_models._DEPENDANT_SCOPE_VERSION,
                                async_cm_decorator=(
                                    _dep_models.asynccontextmanager
                                    if fast_kind == _CALL_ASYNC_GEN
                                    else None
                                ),
                                sync_cm_decorator=(
                                    _dep_models.contextmanager
                                    if fast_kind == _CALL_GEN
                                    else None
                                ),
                            )
                            _dep_models._DEP_SET_RUNTIME_CACHE(
                                cached_ovr_dep, inline_sub_rt
                            )
                    elif _can_use_dep_analysis_cache() and (
                        type(exec_call) is not types.FunctionType
                        or (
                            exec_call.__closure__ is None
                            and "<locals>" not in exec_call.__qualname__
                        )
                    ):
                        ovr_path_params = (
                            get_path_param_names(ovr_path) if "{" in ovr_path else set()
                        )
                        cached_ovr_dep = get_dependant(
                            path=ovr_path,
                            call=exec_call,
                            name=sub_dependant.name,
                            own_oauth_scopes=None,
                            parent_oauth_scopes=_ScopeTrackedList(deduped_scopes),
                            scope=sub_dependant.scope,
                            concurrency=sub_dependant.concurrency,
                            _build_cache=_DependantBuildCache(
                                ovr_path_params, clone_fields=False
                            ),
                            _allow_cache=True,
                        )
                    else:
                        cached_ovr_dep = get_dependant(
                            path=ovr_path,
                            call=exec_call,
                            name=sub_dependant.name,
                            own_oauth_scopes=None,
                            parent_oauth_scopes=_ScopeTrackedList(deduped_scopes),
                            scope=sub_dependant.scope,
                            concurrency=sub_dependant.concurrency,
                        )
                    if resolved_overrides is None:
                        solve_state[3] = {ovr_memo_key: cached_ovr_dep}
                    else:
                        resolved_overrides[ovr_memo_key] = cached_ovr_dep
                use_sub_dependant = cached_ovr_dep
                if inline_sub_rt is not None:
                    use_sub_rt = inline_sub_rt
                else:
                    use_sub_rt = _get_dependant_runtime_cache(
                        dependant=use_sub_dependant,
                        uses_scopes_cache=uses_scopes_cache,
                    )
                raw_cache_key = use_sub_rt.cache_key
                scopes_for_cache = raw_cache_key[1] or orig_rt.cache_key[1]
                computed_scope = orig_rt.cache_key[2]
                sub_dependant_cache_key = (
                    sub_dependant.call,
                    scopes_for_cache,
                    computed_scope,
                )
                sub_oauth_scopes = use_sub_rt.oauth_scopes
                v_key = (
                    (sub_dependant_cache_key, sub_oauth_scopes)
                    if (sub_oauth_scopes and not sub_dependant_cache_key[1])
                    else sub_dependant_cache_key
                )
            else:
                use_sub_dependant = sub_dependant
                use_sub_rt = _get_dependant_runtime_cache(
                    dependant=sub_dependant,
                    uses_scopes_cache=uses_scopes_cache,
                )
                sub_dependant_cache_key = use_sub_rt.cache_key
                sub_oauth_scopes = use_sub_rt.oauth_scopes
                v_key = (
                    (sub_dependant_cache_key, sub_oauth_scopes)
                    if (sub_oauth_scopes and not sub_dependant_cache_key[1])
                    else sub_dependant_cache_key
                )

            if (
                sub_dependant.use_cache
                and (ovr_verified := solve_state[2]) is not None
                and v_key in ovr_verified
                and sub_dependant_cache_key in dependency_cache
            ):
                if solve_state[4]:
                    if _observed_overrides_unchanged(
                        overrides, overrides_get, observed, solve_state[7]
                    ):
                        solve_state[4] = False
                        if sub_dependant.name is not None:
                            cached_val = dependency_cache[sub_dependant_cache_key]
                            if values is None:
                                values = {sub_dependant.name: cached_val}
                            else:
                                values[sub_dependant.name] = cached_val
                        continue
                    observed = _reset_override_state(
                        solve_state, dependency_cache, call, exec_or_missing
                    )
                    subtree_cacheable = False
                    if ovr_memo_key is not None:
                        solve_state[3] = {ovr_memo_key: use_sub_dependant}
                else:
                    if sub_dependant.name is not None:
                        cached_val = dependency_cache[sub_dependant_cache_key]
                        if values is None:
                            values = {sub_dependant.name: cached_val}
                        else:
                            values[sub_dependant.name] = cached_val
                    continue
            obs_at_entry = observed
            ovr_branch = True

        if use_sub_rt.has_no_inputs and not (
            use_sub_dependant.dependencies
            or use_sub_dependant.path_params
            or use_sub_dependant.query_params
            or use_sub_dependant.header_params
            or use_sub_dependant.cookie_params
            or use_sub_dependant.body_params
            or use_sub_dependant.request_param_name
            or use_sub_dependant.websocket_param_name
            or use_sub_dependant.http_connection_param_name
            or use_sub_dependant.response_param_name
            or use_sub_dependant.background_tasks_param_name
            or use_sub_dependant.security_scopes_param_name
        ):
            sub_values: dict[str, Any] | None = None
            sub_cacheable = True
        elif ovr_branch and use_sub_dependant.dependencies:
            if active_ids is None:
                active_stack: list[Callable[..., Any]] = [exec_call]
                active_ids = {exec_call_id}
                solve_state[5] = active_stack
                solve_state[6] = active_ids
            else:
                active_stack = solve_state[5]
                active_stack.append(exec_call)
                active_ids.add(exec_call_id)
            try:
                (
                    sub_values,
                    sub_errors,
                    background_tasks,
                    response,
                    sub_cacheable,
                ) = await _solve_dependant(
                    request=request,
                    dependant=use_sub_dependant,
                    body=body,
                    background_tasks=background_tasks,
                    response=response,
                    overrides=overrides,
                    dependency_overrides_provider=dependency_overrides_provider,
                    dependency_cache=dependency_cache,
                    request_astack=request_astack,
                    function_astack=function_astack,
                    embed_body_fields=embed_body_fields,
                    uses_scopes_cache=uses_scopes_cache,
                    solve_state=solve_state,
                )
            finally:
                active_stack.pop()
                active_ids.remove(exec_call_id)
            if sub_errors:
                if errors is None:
                    errors = sub_errors
                else:
                    errors.extend(sub_errors)
                continue
        else:
            (
                sub_values,
                sub_errors,
                background_tasks,
                response,
                sub_cacheable,
            ) = await _solve_dependant(
                request=request,
                dependant=use_sub_dependant,
                body=body,
                background_tasks=background_tasks,
                response=response,
                overrides=overrides,
                dependency_overrides_provider=dependency_overrides_provider,
                dependency_cache=dependency_cache,
                request_astack=request_astack,
                function_astack=function_astack,
                embed_body_fields=embed_body_fields,
                uses_scopes_cache=uses_scopes_cache,
                solve_state=solve_state,
            )
            if sub_errors:
                if errors is None:
                    errors = sub_errors
                else:
                    errors.extend(sub_errors)
                continue

        if sub_dependant.use_cache and sub_dependant_cache_key in dependency_cache:
            solved = dependency_cache[sub_dependant_cache_key]
        elif use_sub_rt.call_kind == _CALL_CORO:
            solve_state[4] = True
            if use_sub_dependant.concurrency is None:
                solved = await (exec_call(**sub_values) if sub_values else exec_call())
            else:
                async with use_sub_dependant.concurrency.get_semaphore():
                    solved = await (
                        exec_call(**sub_values) if sub_values else exec_call()
                    )
        elif use_sub_rt.call_kind >= _CALL_GEN:
            use_astack = (
                function_astack if sub_dependant.scope == "function" else request_astack
            )
            solve_state[4] = True
            solved = await _solve_generator(
                request=request,
                dependant=use_sub_dependant,
                stack=use_astack,
                sub_values=sub_values if sub_values is not None else {},
                _runtime_cache=use_sub_rt,
            )
        else:
            solve_state[4] = True
            if use_sub_dependant.concurrency is None:
                solved = (
                    await run_in_threadpool(exec_call, **sub_values)
                    if sub_values
                    else await run_in_threadpool(exec_call)
                )
            else:
                async with use_sub_dependant.concurrency.get_semaphore():
                    solved = (
                        await run_in_threadpool(exec_call, **sub_values)
                        if sub_values
                        else await run_in_threadpool(exec_call)
                    )

        if not sub_cacheable or (ovr_branch and solve_state[1] is not obs_at_entry):
            subtree_cacheable = False
            skip_keys = solve_state[0]
            if skip_keys is None:
                solve_state[0] = {sub_dependant_cache_key}
            else:
                skip_keys.add(sub_dependant_cache_key)
        elif ovr_branch and sub_dependant.use_cache:
            ovr_verified = solve_state[2]
            if ovr_verified is None:
                solve_state[2] = {v_key}
            else:
                ovr_verified.add(v_key)

        if sub_dependant.name is not None:
            if values is None:
                values = {sub_dependant.name: solved}
            else:
                values[sub_dependant.name] = solved
        if sub_dependant_cache_key not in dependency_cache:
            dependency_cache[sub_dependant_cache_key] = solved
    if dependant.path_params:
        solve_state[4] = True
        path_values, path_errors = request_params_to_args(
            dependant.path_params, request.path_params
        )
        if path_values:
            if values is None:
                values = path_values
            else:
                values.update(path_values)
        if path_errors:
            if errors is None:
                errors = path_errors
            else:
                errors.extend(path_errors)
    if dependant.query_params:
        solve_state[4] = True
        query_values, query_errors = request_params_to_args(
            dependant.query_params,
            _get_query_params_fast(request),
        )
        if query_values:
            if values is None:
                values = query_values
            else:
                values.update(query_values)
        if query_errors:
            if errors is None:
                errors = query_errors
            else:
                errors.extend(query_errors)
    if dependant.header_params:
        solve_state[4] = True
        header_values, header_errors = request_params_to_args(
            dependant.header_params,
            request.headers,
        )
        if header_values:
            if values is None:
                values = header_values
            else:
                values.update(header_values)
        if header_errors:
            if errors is None:
                errors = header_errors
            else:
                errors.extend(header_errors)
    if dependant.cookie_params:
        solve_state[4] = True
        cookie_values, cookie_errors = request_params_to_args(
            dependant.cookie_params,
            _get_cookies_fast(request),
        )
        if cookie_values:
            if values is None:
                values = cookie_values
            else:
                values.update(cookie_values)
        if cookie_errors:
            if errors is None:
                errors = cookie_errors
            else:
                errors.extend(cookie_errors)
    if dependant.body_params:
        solve_state[4] = True
        (
            body_values,
            body_errors,
        ) = await request_body_to_args(  # body_params checked above
            body_fields=dependant.body_params,
            received_body=body,
            embed_body_fields=embed_body_fields,
        )
        if body_values:
            if values is None:
                values = body_values
            else:
                values.update(body_values)
        if body_errors:
            if errors is None:
                errors = body_errors
            else:
                errors.extend(body_errors)
    if dependant.http_connection_param_name:
        if values is None:
            values = {}
        values[dependant.http_connection_param_name] = request
    if dependant.request_param_name and isinstance(request, Request):
        if values is None:
            values = {}
        values[dependant.request_param_name] = request
    elif dependant.websocket_param_name and isinstance(request, WebSocket):
        if values is None:
            values = {}
        values[dependant.websocket_param_name] = request
    if dependant.background_tasks_param_name:
        if background_tasks is None:
            background_tasks = _create_empty_background_tasks()
        if values is None:
            values = {}
        values[dependant.background_tasks_param_name] = background_tasks
    if dependant.response_param_name:
        if response is None:
            response = _create_empty_response()
        if values is None:
            values = {}
        values[dependant.response_param_name] = response
    if dependant.security_scopes_param_name:
        rt = _get_dependant_runtime_cache(
            dependant=dependant,
            uses_scopes_cache=uses_scopes_cache,
        )
        if values is None:
            values = {}
        values[dependant.security_scopes_param_name] = SecurityScopes(
            scopes=list(rt.oauth_scopes)
        )
    return values, errors, background_tasks, response, subtree_cacheable


_DEFAULT_SOLVE_DEPENDANT: Any = _solve_dependant
_AncestorFrame = tuple[Dependant | None, int, tuple[tuple[str, int], ...]]


@dataclass(frozen=True, slots=True)
class _FastHeaderSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any]
    key_bytes: bytes
    loc: tuple[str, str]
    expected_fi_alias: Any
    expected_fi_validation_alias: Any
    expected_annotation: Any
    expected_default: Any
    is_required: bool
    is_plain_str: bool


@dataclass(frozen=True, slots=True)
class _FastHeaderModelSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any]
    model: type[BaseModel]
    core_schema: Any
    model_config: dict[str, Any]
    convert_underscores: bool
    in_value: str
    header_bytes_map: dict[bytes, tuple[str, bool]]
    single_processed_keys: frozenset[str]
    header_aliases_static: dict[str, str] | None
    loc_by_alias: bool


_FastHeadersSpec = _FastHeaderModelSpec | tuple[_FastHeaderSpec, ...]


@dataclass(frozen=True, slots=True)
class _FastPathSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any] | None
    alias: str
    in_value: str
    expected_fi_alias: Any
    expected_fi_validation_alias: Any
    expected_annotation: Any
    expected_default: Any
    is_plain_str: bool


@dataclass(frozen=True, slots=True)
class _FastEmptyQueryModelSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any] | None
    model: type[BaseModel]
    core_schema: Any
    in_value: str


@dataclass(frozen=True, slots=True)
class _FastEmptyQueryDefaultSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    expected_annotation: Any
    default: Any


_FastEmptyQuerySpec = _FastEmptyQueryModelSpec | tuple[_FastEmptyQueryDefaultSpec, ...]


_FastQueryFieldTuple = tuple[
    ModelField,  # field
    FieldInfo,  # field_info
    ConfigDict | None,  # config
    str,  # field_name
    Any,  # type_adapter
    Any,  # validator
    Callable[..., Any],  # validator.validate_python
    str,  # alias
    tuple[str, str],  # loc
    Any,  # expected_fi_alias
    Any,  # expected_fi_validation_alias
    Any,  # expected_annotation
    Any,  # expected_default
    Any,  # immutable_default
    bool,  # is_plain_str
]


@dataclass(frozen=True, slots=True)
class _FastQueryModelSpec:
    field: ModelField
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any]
    model: type[BaseModel]
    core_schema: Any
    model_config: dict[str, Any]
    in_value: str
    scalar_entries: tuple[tuple[str, str], ...]
    key_map: dict[str, tuple[str, bool]] | None
    single_processed_keys: frozenset[str]
    identity_aliases: bool = False


_FastQuerySpec = _FastQueryModelSpec | tuple[_FastQueryFieldTuple, ...]


def _is_plain_str_annotation(ann: Any) -> bool:
    if ann is str:
        return True
    if get_origin(ann) in (Union, UnionType):
        args = get_args(ann)
        return len(args) == 2 and str in args and type(None) in args
    return False


def _is_strict_plain_str_schema(schema: Any) -> bool:
    if not isinstance(schema, dict):
        return False
    if schema.get("type") == "default":
        if any(k not in ("type", "schema", "default", "metadata") for k in schema):
            return False
        inner = schema.get("schema")
        if not isinstance(inner, dict):
            return False
        schema = inner
    if schema.get("type") == "nullable":
        if any(k not in ("type", "schema", "metadata") for k in schema):
            return False
        inner = schema.get("schema")
        if not isinstance(inner, dict):
            return False
        schema = inner
    if schema.get("type") != "str":
        return False
    return all(k in ("type", "metadata") for k in schema)


def _compile_fast_headers(
    fields: list[ModelField] | None,
) -> _FastHeadersSpec | None:
    if not fields:
        return None
    if len(fields) == 1:
        f0 = fields[0]
        meta0 = _get_param_field_meta(f0)
        model = meta0.param_model
        if model is not None:
            fi0 = f0.field_info
            ann0: Any = fi0.annotation
            if (
                type(f0) is not ModelField
                or ann0 is not model
                or fi0.metadata
                or meta0.in_value is None
            ):
                return None
            default_convert = bool(getattr(fi0, "convert_underscores", True))
            plan = _get_param_model_plan(
                f0,
                meta0,
                model,
                is_headers=True,
                default_convert_underscores=default_convert,
            )
            if (
                not plan.skip_extras
                or plan.header_bytes_map is None
                or plan.single_processed_keys is None
            ):
                return None
            ta0 = f0._type_adapter
            if type(ta0) is not TypeAdapter or not getattr(
                ta0, "pydantic_complete", False
            ):
                return None
            val0 = ta0.validator
            return _FastHeaderModelSpec(
                field=f0,
                field_info=fi0,
                config=f0.config,
                field_name=f0.name,
                type_adapter=ta0,
                validator=val0,
                validate_python=val0.validate_python,
                model=model,
                core_schema=plan.core_schema,
                model_config=plan.model_config,
                convert_underscores=default_convert,
                in_value=meta0.in_value,
                header_bytes_map=plan.header_bytes_map,
                single_processed_keys=plan.single_processed_keys,
                header_aliases_static=plan.header_aliases_static,
                loc_by_alias=plan.loc_by_alias,
            )
    specs: list[_FastHeaderSpec] = []
    for field in fields:
        if type(field) is not ModelField:
            return None
        ta = field._type_adapter
        if type(ta) is not TypeAdapter or not getattr(ta, "pydantic_complete", False):
            return None
        meta = _get_param_field_meta(field)
        if (
            meta.param_model is not None
            or meta.is_json
            or meta.is_sequence
            or meta.single_request_alias is None
            or meta.single_loc is None
        ):
            return None
        fi = field.field_info
        if fi.default_factory is not None or fi.validate_default:
            return None
        is_required = fi.is_required()
        if not is_required and not _is_immutable_default(fi.default):
            return None
        alias = meta.single_request_alias
        if type(alias) is not str:
            return None
        try:
            key_bytes = alias.lower().encode("latin-1")
        except UnicodeEncodeError:
            return None
        validator = ta.validator
        specs.append(
            _FastHeaderSpec(
                field=field,
                field_info=fi,
                config=field.config,
                field_name=field.name,
                type_adapter=ta,
                validator=validator,
                validate_python=validator.validate_python,
                key_bytes=key_bytes,
                loc=meta.single_loc,
                expected_fi_alias=fi.alias,
                expected_fi_validation_alias=fi.validation_alias,
                expected_annotation=fi.annotation,
                expected_default=fi.default,
                is_required=is_required,
                is_plain_str=meta.is_plain_str,
            )
        )
    return tuple(specs)


def _compile_fast_path(
    fields: list[ModelField] | None,
) -> tuple[_FastPathSpec, ...] | None:
    if not fields:
        return None
    specs: list[_FastPathSpec] = []
    for field in fields:
        meta = _get_param_field_meta(field)
        if (
            meta.param_model is not None
            or meta.is_json
            or meta.is_sequence
            or meta.in_value is None
        ):
            return None
        if len(meta.aliases_default) != 1:
            return None
        fi = field.field_info
        if not fi.is_required() or fi.default_factory is not None:
            return None
        ta = field._type_adapter
        is_plain_str = (
            field.config is None
            and not fi.metadata
            and not fi.validate_default
            and _is_plain_str_annotation(fi.annotation)
            and _is_strict_plain_str_schema(getattr(ta, "core_schema", None))
        )
        if not is_plain_str and type(ta) is TypeAdapter:
            p_validator: Any = ta.validator
            p_validate_python: Callable[..., Any] | None = p_validator.validate_python
        else:
            p_validator = None
            p_validate_python = None
        specs.append(
            _FastPathSpec(
                field=field,
                field_info=fi,
                config=field.config,
                field_name=field.name,
                type_adapter=ta,
                validator=p_validator,
                validate_python=p_validate_python,
                alias=meta.aliases_default[0][1],
                in_value=meta.in_value,
                expected_fi_alias=fi.alias,
                expected_fi_validation_alias=fi.validation_alias,
                expected_annotation=fi.annotation,
                expected_default=fi.default,
                is_plain_str=is_plain_str,
            )
        )
    return tuple(specs)


def _compile_fast_empty_query(
    fields: list[ModelField] | None,
) -> _FastEmptyQuerySpec | None:
    if not fields:
        return None
    if len(fields) == 1:
        f0 = fields[0]
        meta0 = _get_param_field_meta(f0)
        model = meta0.param_model
        if model is not None:
            fi0 = f0.field_info
            ann0: Any = fi0.annotation
            if ann0 is not model or fi0.metadata or meta0.in_value is None:
                return None
            core_schema = getattr(model, "__pydantic_core_schema__", None)
            if not isinstance(core_schema, dict):
                return None
            ta0 = f0._type_adapter
            if type(ta0) is TypeAdapter:
                eq_validator: Any = ta0.validator
                eq_validate_python: Callable[..., Any] | None = (
                    eq_validator.validate_python
                )
            else:
                eq_validator = None
                eq_validate_python = None
            return _FastEmptyQueryModelSpec(
                field=f0,
                field_info=fi0,
                config=f0.config,
                field_name=f0.name,
                type_adapter=ta0,
                validator=eq_validator,
                validate_python=eq_validate_python,
                model=model,
                core_schema=core_schema,
                in_value=meta0.in_value,
            )
    specs: list[_FastEmptyQueryDefaultSpec] = []
    for field in fields:
        meta = _get_param_field_meta(field)
        if meta.param_model is not None:
            return None
        fi = field.field_info
        if fi.is_required() or fi.default_factory is not None or fi.validate_default:
            return None
        default = fi.default
        if not _is_immutable_default(default):
            return None
        specs.append(
            _FastEmptyQueryDefaultSpec(
                field=field,
                field_info=fi,
                config=field.config,
                field_name=field.name,
                type_adapter=field._type_adapter,
                expected_annotation=fi.annotation,
                default=default,
            )
        )
    return tuple(specs)


def _compile_fast_query(
    fields: list[ModelField] | None,
) -> _FastQuerySpec | None:
    if not fields:
        return None
    if len(fields) == 1:
        f0 = fields[0]
        meta0 = _get_param_field_meta(f0)
        model = meta0.param_model
        if model is not None:
            fi0 = f0.field_info
            ann0: Any = fi0.annotation
            if (
                type(f0) is not ModelField
                or ann0 is not model
                or fi0.metadata
                or meta0.in_value is None
            ):
                return None
            plan = _get_param_model_plan(
                f0,
                meta0,
                model,
                is_headers=False,
                default_convert_underscores=False,
            )
            if not plan.skip_extras or plan.single_processed_keys is None:
                return None
            ta0 = f0._type_adapter
            if type(ta0) is not TypeAdapter or not getattr(
                ta0, "pydantic_complete", False
            ):
                return None
            scalar_list: list[tuple[str, str]] = []
            has_seq = False
            qmap: dict[str, tuple[str, bool]] = {}
            for (
                _sub_f,
                f_meta,
                _als,
                s_alias,
                s_req_alias,
                _h_loc,
            ) in plan.entries:
                if s_alias is None or s_req_alias is None:
                    return None
                if f_meta.is_json and f_meta.is_sequence:
                    return None
                if s_req_alias in qmap:
                    return None
                if f_meta.is_sequence:
                    has_seq = True
                else:
                    scalar_list.append((s_req_alias, s_alias))
                qmap[s_req_alias] = (s_alias, f_meta.is_sequence)
            val0 = ta0.validator
            return _FastQueryModelSpec(
                field=f0,
                field_info=fi0,
                config=f0.config,
                field_name=f0.name,
                type_adapter=ta0,
                validator=val0,
                validate_python=val0.validate_python,
                model=model,
                core_schema=plan.core_schema,
                model_config=plan.model_config,
                in_value=meta0.in_value,
                scalar_entries=tuple(scalar_list) if not has_seq else (),
                key_map=qmap if has_seq else None,
                single_processed_keys=plan.single_processed_keys,
                identity_aliases=(not has_seq)
                and all(ra == ta for ra, ta in scalar_list),
            )
    specs: list[_FastQueryFieldTuple] = []
    for field in fields:
        if type(field) is not ModelField:
            return None
        ta = field._type_adapter
        if type(ta) is not TypeAdapter or not getattr(ta, "pydantic_complete", False):
            return None
        meta = _get_param_field_meta(field)
        if (
            meta.param_model is not None
            or meta.is_json
            or meta.is_sequence
            or meta.single_request_alias is None
            or meta.single_loc is None
        ):
            return None
        fi = field.field_info
        if fi.default_factory is not None or fi.validate_default:
            return None
        is_required = fi.is_required()
        if not is_required and meta.immutable_default is _MISSING:
            return None
        validator = ta.validator
        specs.append(
            (
                field,
                fi,
                field.config,
                field.name,
                ta,
                validator,
                validator.validate_python,
                meta.single_request_alias,
                meta.single_loc,
                fi.alias,
                fi.validation_alias,
                fi.annotation,
                fi.default,
                meta.immutable_default,
                meta.is_plain_str,
            )
        )
    return tuple(specs)


def _extract_raw_header_model_params(
    raw_h: Sequence[tuple[bytes, bytes]],
    header_bytes_map: dict[bytes, tuple[str, bool]],
) -> dict[str, Any]:
    params_to_process: dict[str, Any] = {}
    for raw_k, raw_v in raw_h:
        entry = header_bytes_map.get(raw_k)
        if entry is not None:
            target_alias, is_seq = entry
            if not is_seq:
                if target_alias not in params_to_process:
                    params_to_process[target_alias] = raw_v.decode("latin-1")
            else:
                existing = params_to_process.get(target_alias)
                if existing is None:
                    params_to_process[target_alias] = [raw_v.decode("latin-1")]
                else:
                    existing.append(raw_v.decode("latin-1"))
    return params_to_process


def _extract_fast_headers(
    specs: _FastHeadersSpec,
    request: Request | WebSocket,
    out_vals: dict[str, Any],
    raw_h: Any = _MISSING,
) -> tuple[bool, list[Any] | None]:
    if raw_h is _MISSING:
        raw_h = _get_raw_headers_fast(request)
    if raw_h is None:
        return False, None
    if type(specs) is _FastHeaderModelSpec:
        spec_m = specs
        f = spec_m.field
        fi = spec_m.field_info
        ta = spec_m.type_adapter
        if (
            not _CAN_FAST_TYPE_ADAPTER_VALIDATE
            or ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
            or type(f) is not ModelField
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec_m.config
            or f.name != spec_m.field_name
            or f._type_adapter is not ta
            or fi.annotation is not spec_m.model
            or fi.metadata
            or bool(getattr(fi, "convert_underscores", True))
            != spec_m.convert_underscores
            or getattr(spec_m.model, "__pydantic_core_schema__", None)
            is not spec_m.core_schema
            or spec_m.model.model_config != spec_m.model_config
            or type(ta) is not TypeAdapter
            or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
            or "validate_python" in ta.__dict__
            or ta.validator is not spec_m.validator
        ):
            return False, None
        params_to_process = _extract_raw_header_model_params(
            raw_h, spec_m.header_bytes_map
        )
        try:
            out_vals[spec_m.field_name] = spec_m.validate_python(
                params_to_process, from_attributes=True
            )
            return True, None
        except ValidationError as exc:
            errs = _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(spec_m.in_value,),
            )
            extras_loaded = False
            received_headers: Headers | None = None
            for error in errs:
                if error.get("input") is params_to_process:
                    if not extras_loaded:
                        if received_headers is None:
                            received_headers = request.headers
                        params_to_process.update(
                            _get_multidict_extras(
                                received_headers, spec_m.single_processed_keys
                            )
                        )
                        extras_loaded = True
            if spec_m.header_aliases_static and spec_m.loc_by_alias:
                for error in errs:
                    error_loc = error["loc"]
                    if (
                        len(error_loc) > 1
                        and error_loc[1] in spec_m.header_aliases_static
                    ):
                        error["loc"] = (
                            error_loc[0],
                            spec_m.header_aliases_static[error_loc[1]],
                            *error_loc[2:],
                        )
            return True, errs
    assert isinstance(specs, tuple)
    if ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE:
        return False, None
    if len(specs) == 1:
        spec = specs[0]
        f = spec.field
        fi = spec.field_info
        ta = spec.type_adapter
        if (
            type(f) is not ModelField
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec.config
            or f.name != spec.field_name
            or f._type_adapter is not ta
            or fi.default_factory is not None
            or fi.validate_default
            or fi.alias != spec.expected_fi_alias
            or fi.validation_alias != spec.expected_fi_validation_alias
            or fi.annotation is not spec.expected_annotation
            or fi.default is not spec.expected_default
        ):
            return False, None
        if spec.is_plain_str:
            if fi.metadata:
                return False, None
        elif (
            not _CAN_FAST_TYPE_ADAPTER_VALIDATE
            or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
            or type(ta) is not TypeAdapter
            or "validate_python" in ta.__dict__
            or ta.validator is not spec.validator
        ):
            return False, None
        target = spec.key_bytes
        for k, v in raw_h:
            if k == target:
                raw = v.decode("latin-1")
                if spec.is_plain_str:
                    if type(raw) is not str:
                        return False, None
                    out_vals[spec.field_name] = raw
                    return True, None
                try:
                    out_vals[spec.field_name] = spec.validate_python(
                        raw, from_attributes=True
                    )
                    return True, None
                except ValidationError as exc:
                    return True, _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=spec.loc,
                    )
        if spec.is_required:
            return True, [get_missing_field_error(loc=spec.loc)]
        out_vals[spec.field_name] = spec.expected_default
        return True, None

    # Pass 1: verify all field/adapter invariants before invoking any validator
    # so a bailout never causes duplicate validator calls in request_params_to_args.
    for spec in specs:
        f = spec.field
        fi = spec.field_info
        ta = spec.type_adapter
        if (
            type(f) is not ModelField
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec.config
            or f.name != spec.field_name
            or f._type_adapter is not ta
            or fi.default_factory is not None
            or fi.validate_default
            or fi.alias != spec.expected_fi_alias
            or fi.validation_alias != spec.expected_fi_validation_alias
            or fi.annotation is not spec.expected_annotation
            or fi.default is not spec.expected_default
        ):
            return False, None
        if spec.is_plain_str:
            if fi.metadata:
                return False, None
        elif (
            not _CAN_FAST_TYPE_ADAPTER_VALIDATE
            or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
            or type(ta) is not TypeAdapter
            or "validate_python" in ta.__dict__
            or ta.validator is not spec.validator
        ):
            return False, None

    # Pass 2: committed — extract & validate each spec strictly once.
    scalar_errs: list[Any] | None = None
    for spec in specs:
        target = spec.key_bytes
        found: Any = _MISSING
        for k, v in raw_h:
            if k == target:
                found = v.decode("latin-1")
                break
        if found is _MISSING:
            if spec.is_required:
                missing_err = get_missing_field_error(loc=spec.loc)
                if scalar_errs is None:
                    scalar_errs = [missing_err]
                else:
                    scalar_errs.append(missing_err)
            else:
                out_vals[spec.field_name] = spec.expected_default
        elif spec.is_plain_str and type(found) is str:
            out_vals[spec.field_name] = found
        else:
            try:
                if not spec.is_plain_str:
                    out_vals[spec.field_name] = spec.validate_python(
                        found, from_attributes=True
                    )
                else:
                    out_vals[spec.field_name] = spec.type_adapter.validate_python(
                        found, from_attributes=True
                    )
            except ValidationError as exc:
                err_items = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=spec.loc,
                )
                if scalar_errs is None:
                    scalar_errs = err_items
                else:
                    scalar_errs.extend(err_items)
    return True, scalar_errs


def _extract_single_fast_header_value(
    spec: _FastHeaderSpec,
    raw_h: Sequence[tuple[bytes, bytes]],
) -> tuple[bool, Any, list[Any] | None]:
    f = spec.field
    fi = spec.field_info
    ta = spec.type_adapter
    if (
        ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
        or type(f) is not ModelField
        or "validate" in f.__dict__
        or f.field_info is not fi
        or f.config is not spec.config
        or f.name != spec.field_name
        or f._type_adapter is not ta
        or fi.default_factory is not None
        or fi.validate_default
        or fi.alias != spec.expected_fi_alias
        or fi.validation_alias != spec.expected_fi_validation_alias
        or fi.annotation is not spec.expected_annotation
        or fi.default is not spec.expected_default
    ):
        return False, None, None
    if spec.is_plain_str:
        if fi.metadata:
            return False, None, None
    elif (
        not _CAN_FAST_TYPE_ADAPTER_VALIDATE
        or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
        or type(ta) is not TypeAdapter
        or "validate_python" in ta.__dict__
        or ta.validator is not spec.validator
    ):
        return False, None, None
    target = spec.key_bytes
    for k, v in raw_h:
        if k == target:
            raw = v.decode("latin-1")
            if spec.is_plain_str:
                if type(raw) is not str:
                    return False, None, None
                return True, raw, None
            try:
                return True, spec.validate_python(raw, from_attributes=True), None
            except ValidationError as exc:
                return (
                    True,
                    None,
                    _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=spec.loc,
                    ),
                )
    if spec.is_required:
        return True, None, [get_missing_field_error(loc=spec.loc)]
    return True, spec.expected_default, None


def _extract_fast_path(
    specs: tuple[_FastPathSpec, ...],
    request: Request | WebSocket,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if type(request) not in (Request, WebSocket):
        return False, None
    path_params = request.scope.get("path_params")
    if type(path_params) is not dict:
        return False, None
    if len(specs) == 1:
        spec = specs[0]
        f = spec.field
        fi = spec.field_info
        ta = spec.type_adapter
        if (
            ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
            or type(f) is not ModelField
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec.config
            or f.name != spec.field_name
            or f._type_adapter is not ta
            or fi.default_factory is not None
            or fi.alias != spec.expected_fi_alias
            or fi.validation_alias != spec.expected_fi_validation_alias
            or fi.annotation is not spec.expected_annotation
            or fi.default is not spec.expected_default
        ):
            return False, None
        raw = path_params.get(spec.alias)
        if raw is None:
            return False, None
        if spec.is_plain_str:
            if fi.metadata or fi.validate_default or type(raw) is not str:
                return False, None
            out_vals[spec.field_name] = raw
            return True, None
        try:
            if (
                spec.validate_python is not None
                and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                and "validate_python" not in ta.__dict__
                and ta.validator is spec.validator
            ):
                out_vals[spec.field_name] = spec.validate_python(
                    raw, from_attributes=True
                )
            else:
                out_vals[spec.field_name] = ta.validate_python(
                    raw, from_attributes=True
                )
            return True, None
        except ValidationError as exc:
            return True, _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(spec.in_value, spec.alias),
            )
    if ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE:
        return False, None
    # Pass 1: run ALL pre-checks before executing any validator so a bailout
    # never triggers duplicate validator invocations in request_params_to_args.
    raw_values: list[Any] = []
    for spec in specs:
        f = spec.field
        fi = spec.field_info
        if (
            type(f) is not ModelField
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec.config
            or f.name != spec.field_name
            or f._type_adapter is not spec.type_adapter
            or fi.default_factory is not None
            or fi.alias != spec.expected_fi_alias
            or fi.validation_alias != spec.expected_fi_validation_alias
            or fi.annotation is not spec.expected_annotation
            or fi.default is not spec.expected_default
        ):
            return False, None
        raw = path_params.get(spec.alias)
        if raw is None:
            return False, None
        if spec.is_plain_str and (
            fi.metadata or fi.validate_default or type(raw) is not str
        ):
            return False, None
        raw_values.append(raw)
    # Pass 2: committed — validate each spec once and collect all errors directly.
    can_direct_ta = (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )
    errs: list[Any] | None = None
    for spec, raw in zip(specs, raw_values, strict=True):
        if spec.is_plain_str:
            out_vals[spec.field_name] = raw
        else:
            ta = spec.type_adapter
            try:
                if (
                    can_direct_ta
                    and spec.validate_python is not None
                    and "validate_python" not in ta.__dict__
                    and ta.validator is spec.validator
                ):
                    out_vals[spec.field_name] = spec.validate_python(
                        raw, from_attributes=True
                    )
                else:
                    out_vals[spec.field_name] = ta.validate_python(
                        raw, from_attributes=True
                    )
            except ValidationError as exc:
                err_items = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=(spec.in_value, spec.alias),
                )
                if errs is None:
                    errs = err_items
                else:
                    errs.extend(err_items)
    return True, errs


_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON: Any = TypeAdapter.validate_python
_CAN_FAST_TYPE_ADAPTER_VALIDATE: bool = (
    isinstance(_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON, types.FunctionType)
    and _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON.__module__ == "pydantic.type_adapter"
    and _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON.__qualname__
    == "TypeAdapter.validate_python"
    and not hasattr(_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON, "__wrapped__")
    and isinstance(getattr(TypeAdapter(int), "__dict__", None), dict)
)


def _extract_fast_empty_query(
    spec: _FastEmptyQuerySpec,
    request: Request | WebSocket,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    req_type = type(request)
    if (
        (req_type is not Request and req_type is not WebSocket)
        or not _CAN_FAST_QUERY_PARAMS
        or req_type.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
        or QueryParams is not _DEFAULT_QUERY_PARAMS
        or _DEFAULT_QUERY_PARAMS.__init__ is not _DEFAULT_QUERY_PARAMS_INIT
        or _STARLETTE_REQ_QP_NS.get("QueryParams") is not _DEFAULT_QUERY_PARAMS
        or _STARLETTE_DS_NS.get("parse_qsl") is not _DEFAULT_PARSE_QSL
        or "_query_params" in request.__dict__
    ):
        return False, None
    scope = request.scope
    if type(scope) is not dict:
        return False, None
    qs = scope.get("query_string")
    if type(qs) is not bytes or qs:
        return False, None
    if type(spec) is _FastEmptyQueryModelSpec:
        f = spec.field
        fi = spec.field_info
        ta = spec.type_adapter
        if (
            ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
            or "validate" in f.__dict__
            or f.field_info is not fi
            or f.config is not spec.config
            or f.name != spec.field_name
            or f._type_adapter is not ta
            or fi.annotation is not spec.model
            or fi.metadata
            or getattr(spec.model, "__pydantic_core_schema__", None)
            is not spec.core_schema
        ):
            return False, None
        try:
            if (
                spec.validate_python is not None
                and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                and "validate_python" not in ta.__dict__
                and ta.validator is spec.validator
            ):
                out_vals[spec.field_name] = spec.validate_python(
                    {}, from_attributes=True
                )
            else:
                out_vals[spec.field_name] = ta.validate_python({}, from_attributes=True)
            return True, None
        except ValidationError as exc:
            return True, _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(spec.in_value,),
            )
    assert isinstance(spec, tuple)
    for item in spec:
        f = item.field
        fi = item.field_info
        if (
            f.field_info is not fi
            or f.config is not item.config
            or f.name != item.field_name
            or f._type_adapter is not item.type_adapter
            or fi.annotation is not item.expected_annotation
            or fi.default is not item.default
            or fi.default_factory is not None
            or fi.validate_default
        ):
            return False, None
    for item in spec:
        out_vals[item.field_name] = item.default
    return True, None


def _can_extract_fast_query_model(spec: _FastQueryModelSpec) -> bool:
    f = spec.field
    fi = spec.field_info
    ta = spec.type_adapter
    return (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
        and type(f) is ModelField
        and "validate" not in f.__dict__
        and f.field_info is fi
        and f.config is spec.config
        and f.name == spec.field_name
        and f._type_adapter is ta
        and fi.annotation is spec.model
        and not fi.metadata
        and getattr(spec.model, "__pydantic_core_schema__", None) is spec.core_schema
        and spec.model.model_config == spec.model_config
        and type(ta) is TypeAdapter
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
        and "validate_python" not in ta.__dict__
        and ta.validator is spec.validator
    )


def _validate_fast_query_model_committed(
    spec: _FastQueryModelSpec,
    qp_obj: QueryParams,
) -> tuple[Any, list[Any] | None]:
    key_map = spec.key_map
    if key_map is None and spec.identity_aliases:
        qp_dict = qp_obj._dict
        try:
            return spec.validate_python(qp_dict, from_attributes=True), None
        except ValidationError as exc:
            errs = _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(spec.in_value,),
            )
            rebuilt_input: dict[str, Any] | None = None
            for error in errs:
                if error.get("input") is qp_dict:
                    if rebuilt_input is None:
                        rebuilt_input = {}
                        qp_get = qp_dict.get
                        for req_alias, target_alias in spec.scalar_entries:
                            val = qp_get(req_alias)
                            if val is not None:
                                rebuilt_input[target_alias] = val
                        rebuilt_input.update(
                            _get_multidict_extras(qp_obj, spec.single_processed_keys)
                        )
                    error["input"] = rebuilt_input
            return None, errs
    params_to_process: dict[str, Any] = {}
    if key_map is None:
        qp_get = qp_obj._dict.get
        for req_alias, target_alias in spec.scalar_entries:
            val = qp_get(req_alias)
            if val is not None:
                params_to_process[target_alias] = val
    else:
        for k, v in qp_obj._list:
            entry = key_map.get(k)
            if entry is not None:
                target_alias, is_seq = entry
                if not is_seq:
                    params_to_process[target_alias] = v
                else:
                    existing = params_to_process.get(target_alias)
                    if existing is None:
                        params_to_process[target_alias] = [v]
                    else:
                        existing.append(v)
    try:
        return spec.validate_python(params_to_process, from_attributes=True), None
    except ValidationError as exc:
        errs = _regenerate_error_with_loc(
            errors=exc.errors(include_url=False),
            loc_prefix=(spec.in_value,),
        )
        extras_loaded = False
        for error in errs:
            if error.get("input") is params_to_process:
                if not extras_loaded:
                    params_to_process.update(
                        _get_multidict_extras(qp_obj, spec.single_processed_keys)
                    )
                    extras_loaded = True
        return None, errs


def _extract_fast_query(
    specs: _FastQuerySpec,
    request: Request | WebSocket,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if type(specs) is _FastQueryModelSpec:
        if not _can_extract_fast_query_model(specs):
            return False, None
        qp_obj_m = _get_query_params_obj_fast(request)
        if qp_obj_m is None:
            return False, None
        val_m, errs_m = _validate_fast_query_model_committed(specs, qp_obj_m)
        if errs_m is None:
            out_vals[specs.field_name] = val_m
        return True, errs_m
    assert isinstance(specs, tuple)
    req_type = type(request)
    if (
        (req_type is not Request and req_type is not WebSocket)
        or not _CAN_FAST_QUERY_PARAMS
        or req_type.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
        or not _CAN_FAST_TYPE_ADAPTER_VALIDATE
        or ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
        or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    ):
        return False, None
    if len(specs) == 1:
        (
            f,
            fi,
            cfg,
            field_name,
            ta,
            validator,
            validate_py,
            alias,
            loc,
            exp_alias,
            exp_val_alias,
            exp_ann,
            exp_def,
            imm_def,
            is_plain_str,
        ) = specs[0]
        if (
            f.field_info is not fi
            or f._type_adapter is not ta
            or f.config is not cfg
            or f.name != field_name
            or "validate" in f.__dict__
            or "validate_python" in ta.__dict__
            or ta.validator is not validator
            or fi.default is not exp_def
            or fi.annotation is not exp_ann
            or fi.default_factory is not None
            or fi.validate_default
            or fi.alias != exp_alias
            or fi.validation_alias != exp_val_alias
            or (is_plain_str and fi.metadata)
        ):
            return False, None
        qp_dict = _get_query_dict_fast(request)
        if qp_dict is None:
            return False, None
        raw = qp_dict.get(alias)
        if raw is None:
            if imm_def is not _MISSING:
                out_vals[field_name] = imm_def
                return True, None
            return True, [get_missing_field_error(loc=loc)]
        if is_plain_str and type(raw) is str:
            out_vals[field_name] = raw
            return True, None
        try:
            out_vals[field_name] = validate_py(raw, from_attributes=True)
            return True, None
        except ValidationError as exc:
            return True, _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=loc,
            )

    # Pass 1: verify all field/adapter invariants before invoking any validator
    # or touching request.query_params so bailouts never amplify calls.
    for (
        f,
        fi,
        cfg,
        field_name,
        ta,
        validator,
        _validate_py,
        _alias,
        _loc,
        exp_alias,
        exp_val_alias,
        exp_ann,
        exp_def,
        _imm_def,
        is_plain_str,
    ) in specs:
        if (
            f.field_info is not fi
            or f._type_adapter is not ta
            or f.config is not cfg
            or f.name != field_name
            or "validate" in f.__dict__
            or "validate_python" in ta.__dict__
            or ta.validator is not validator
            or fi.default is not exp_def
            or fi.annotation is not exp_ann
            or fi.default_factory is not None
            or fi.validate_default
            or fi.alias != exp_alias
            or fi.validation_alias != exp_val_alias
            or (is_plain_str and fi.metadata)
        ):
            return False, None
    qp_dict = _get_query_dict_fast(request)
    if qp_dict is None:
        return False, None

    # Pass 2: committed — extract & validate each spec strictly once.
    qp_get = qp_dict.get
    errs: list[Any] | None = None
    for (
        _f,
        _fi,
        _cfg,
        field_name,
        _ta,
        _validator,
        validate_py,
        alias,
        loc,
        _exp_alias,
        _exp_val_alias,
        _exp_ann,
        _exp_def,
        imm_def,
        is_plain_str,
    ) in specs:
        raw = qp_get(alias)
        if raw is None:
            if imm_def is not _MISSING:
                out_vals[field_name] = imm_def
            else:
                missing_err = get_missing_field_error(loc=loc)
                if errs is None:
                    errs = [missing_err]
                else:
                    errs.append(missing_err)
        elif is_plain_str and type(raw) is str:
            out_vals[field_name] = raw
        else:
            try:
                out_vals[field_name] = validate_py(raw, from_attributes=True)
            except ValidationError as exc:
                err_items = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=loc,
                )
                if errs is None:
                    errs = err_items
                else:
                    errs.extend(err_items)
    return True, errs


@dataclass(frozen=True, slots=True)
class _FastSingleBodySpec:
    field: ModelField
    field_info: Any
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any] | None
    expected_annotation: Any
    expected_embed: Any


_DEFAULT_MODEL_FIELD_VALIDATE = ModelField.validate


def _compile_fast_single_body(
    body_params: list[ModelField] | None,
) -> _FastSingleBodySpec | None:
    if not body_params or len(body_params) != 1:
        return None
    field = body_params[0]
    if type(field) is not ModelField:
        return None
    fi = field.field_info
    if isinstance(fi, params.Form):
        return None
    if _should_embed_body_fields(body_params) or _get_form_models(field):
        return None
    ta = field._type_adapter
    if type(ta) is TypeAdapter:
        validator: Any = ta.validator
        validate_python: Callable[..., Any] | None = validator.validate_python
    else:
        validator = None
        validate_python = None
    return _FastSingleBodySpec(
        field=field,
        field_info=fi,
        field_name=field.name,
        type_adapter=ta,
        validator=validator,
        validate_python=validate_python,
        expected_annotation=fi.annotation,
        expected_embed=getattr(fi, "embed", None),
    )


def _can_extract_fast_single_body(
    spec: _FastSingleBodySpec,
    body: Any,
    embed_body_fields: bool,
) -> bool:
    if (
        embed_body_fields
        or body is Undefined
        or (type(body) is not dict and isinstance(body, FormData))
        or ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
        or request_body_to_args is not _DEFAULT_REQUEST_BODY_TO_ARGS
    ):
        return False
    f = spec.field
    fi = spec.field_info
    return not (
        f.field_info is not fi
        or f.name != spec.field_name
        or f._type_adapter is not spec.type_adapter
        or fi.annotation is not spec.expected_annotation
        or getattr(fi, "embed", None) is not spec.expected_embed
        or "validate" in f.__dict__
    )


def _validate_fast_single_body_committed(
    spec: _FastSingleBodySpec,
    body: Any,
    out_vals: dict[str, Any],
) -> list[Any] | None:
    ta = spec.type_adapter
    try:
        if (
            spec.validate_python is not None
            and _CAN_FAST_TYPE_ADAPTER_VALIDATE
            and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
            and "validate_python" not in ta.__dict__
            and ta.validator is spec.validator
        ):
            out_vals[spec.field_name] = spec.validate_python(body, from_attributes=True)
        else:
            out_vals[spec.field_name] = ta.validate_python(body, from_attributes=True)
        return None
    except ValidationError as exc:
        out_vals[spec.field_name] = None
        return _regenerate_error_with_loc(
            errors=exc.errors(include_url=False),
            loc_prefix=("body",),
        )


def _extract_fast_single_body(
    spec: _FastSingleBodySpec,
    body: Any,
    embed_body_fields: bool,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if not _can_extract_fast_single_body(spec, body, embed_body_fields):
        return False, None
    return True, _validate_fast_single_body_committed(spec, body, out_vals)


@dataclass(frozen=True, slots=True)
class _FastEmbedBodyItem:
    field: ModelField
    field_info: Any
    field_name: str
    aliases: tuple[str, ...]
    first_alias: str
    first_loc: tuple[str, str]
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any] | None
    expected_annotation: Any
    expected_embed: Any
    expected_alias: Any
    expected_validation_alias: Any
    expected_validation_alias_choices: tuple[str, ...] | None
    expected_default: Any
    expected_default_factory: Any
    expected_validate_default: bool
    is_required: bool
    immutable_default: Any
    is_plain_str: bool


@dataclass(frozen=True, slots=True)
class _FastMultiBodySpec:
    items: tuple[_FastEmbedBodyItem, ...]
    has_non_immutable_optional: bool


def _compile_fast_multi_body(
    body_params: list[ModelField] | None,
) -> _FastMultiBodySpec | None:
    if not body_params:
        return None
    if len(body_params) == 1 and not _should_embed_body_fields(body_params):
        return None
    items: list[_FastEmbedBodyItem] = []
    seen_names: set[str] = set()
    has_non_immutable_optional = False
    for field in body_params:
        if type(field) is not ModelField or field.config is not None:
            return None
        if field.name in seen_names:
            return None
        seen_names.add(field.name)
        fi = field.field_info
        if isinstance(fi, params.Form) or _get_form_models(field):
            return None
        val_alias = fi.validation_alias
        val_alias_choices: tuple[str, ...] | None = None
        if isinstance(val_alias, AliasPath):
            return None
        if isinstance(val_alias, AliasChoices):
            if not val_alias.choices or any(
                type(choice) is not str for choice in val_alias.choices
            ):
                return None
            val_alias_choices = tuple(cast(list[str], val_alias.choices))
        meta = _get_param_field_meta(field)
        aliases = meta.body_aliases
        if not aliases:
            return None
        ta = field._type_adapter
        if type(ta) is TypeAdapter:
            validator: Any = ta.validator
            validate_python: Callable[..., Any] | None = validator.validate_python
        else:
            validator = None
            validate_python = None
        is_required = fi.is_required()
        immutable_default = meta.immutable_default
        if not is_required and immutable_default is _MISSING:
            has_non_immutable_optional = True
        first_alias = aliases[0]
        items.append(
            _FastEmbedBodyItem(
                field=field,
                field_info=fi,
                field_name=field.name,
                aliases=aliases,
                first_alias=first_alias,
                first_loc=("body", first_alias),
                type_adapter=ta,
                validator=validator,
                validate_python=validate_python,
                expected_annotation=fi.annotation,
                expected_embed=getattr(fi, "embed", None),
                expected_alias=fi.alias,
                expected_validation_alias=val_alias,
                expected_validation_alias_choices=val_alias_choices,
                expected_default=fi.default,
                expected_default_factory=fi.default_factory,
                expected_validate_default=bool(fi.validate_default),
                is_required=is_required,
                immutable_default=immutable_default,
                is_plain_str=meta.is_plain_str,
            )
        )
    return _FastMultiBodySpec(
        items=tuple(items),
        has_non_immutable_optional=has_non_immutable_optional,
    )


def _can_extract_fast_multi_body(
    spec: _FastMultiBodySpec,
    body: Any,
    embed_body_fields: bool,
) -> bool:
    del embed_body_fields
    if (
        type(body) is not dict
        or ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
        or request_body_to_args is not _DEFAULT_REQUEST_BODY_TO_ARGS
    ):
        return False
    body_get = body.get if spec.has_non_immutable_optional else None
    for item in spec.items:
        f = item.field
        fi = item.field_info
        if (
            f.field_info is not fi
            or f.config is not None
            or f.name != item.field_name
            or f._type_adapter is not item.type_adapter
            or fi.annotation is not item.expected_annotation
            or getattr(fi, "embed", None) is not item.expected_embed
            or fi.alias != item.expected_alias
            or fi.validation_alias != item.expected_validation_alias
            or (
                item.expected_validation_alias_choices is not None
                and (
                    not isinstance(fi.validation_alias, AliasChoices)
                    or tuple(fi.validation_alias.choices)
                    != item.expected_validation_alias_choices
                )
            )
            or fi.default is not item.expected_default
            or fi.default_factory is not item.expected_default_factory
            or bool(fi.validate_default) != item.expected_validate_default
            or "validate" in f.__dict__
        ):
            return False
        if (
            body_get is not None
            and not item.is_required
            and item.immutable_default is _MISSING
        ):
            found_key = False
            for al in item.aliases:
                if body_get(al, Undefined) is not Undefined:
                    found_key = True
                    break
            if not found_key:
                return False
    return True


def _validate_fast_multi_body_committed(
    spec: _FastMultiBodySpec,
    body: dict[str, Any],
    out_vals: dict[str, Any],
) -> list[Any] | None:
    body_get = body.get
    can_direct_ta = (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )
    errs: list[Any] | None = None
    for item in spec.items:
        aliases = item.aliases
        if len(aliases) == 1:
            raw_v = body_get(item.first_alias, Undefined)
            loc = item.first_loc
        else:
            raw_v = Undefined
            loc = item.first_loc
            for al in aliases:
                cand = body_get(al, Undefined)
                if cand is not Undefined:
                    raw_v = cand
                    loc = ("body", al)
                    break
        if raw_v is Undefined:
            if item.is_required:
                m_err = get_missing_field_error(loc=item.first_loc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
            else:
                out_vals[item.field_name] = item.immutable_default
        else:
            ta = item.type_adapter
            direct_ta = (
                item.validate_python is not None
                and can_direct_ta
                and "validate_python" not in ta.__dict__
                and ta.validator is item.validator
            )
            if (
                direct_ta
                and item.is_plain_str
                and not item.field_info.metadata
                and type(raw_v) is str
            ):
                out_vals[item.field_name] = raw_v
            else:
                try:
                    if direct_ta:
                        assert item.validate_python is not None
                        out_vals[item.field_name] = item.validate_python(
                            raw_v, from_attributes=True
                        )
                    else:
                        out_vals[item.field_name] = ta.validate_python(
                            raw_v, from_attributes=True
                        )
                except ValidationError as exc:
                    b_err = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=loc,
                    )
                    if errs is None:
                        errs = b_err
                    else:
                        errs.extend(b_err)
    return errs


def _validate_fast_multi_body_pos_committed(
    binds: tuple[tuple[int, _FastEmbedBodyItem], ...],
    body: dict[str, Any],
    args: list[Any],
) -> list[Any] | None:
    body_get = body.get
    can_direct_ta = (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )
    errs: list[Any] | None = None
    for arg_pos, item in binds:
        aliases = item.aliases
        if len(aliases) == 1:
            raw_v = body_get(item.first_alias, Undefined)
            loc = item.first_loc
        else:
            raw_v = Undefined
            loc = item.first_loc
            for al in aliases:
                cand = body_get(al, Undefined)
                if cand is not Undefined:
                    raw_v = cand
                    loc = ("body", al)
                    break
        if raw_v is Undefined:
            if item.is_required:
                m_err = get_missing_field_error(loc=item.first_loc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
            else:
                args[arg_pos] = item.immutable_default
        else:
            ta = item.type_adapter
            direct_ta = (
                item.validate_python is not None
                and can_direct_ta
                and "validate_python" not in ta.__dict__
                and ta.validator is item.validator
            )
            if (
                direct_ta
                and item.is_plain_str
                and not item.field_info.metadata
                and type(raw_v) is str
            ):
                args[arg_pos] = raw_v
            else:
                try:
                    if direct_ta:
                        assert item.validate_python is not None
                        args[arg_pos] = item.validate_python(
                            raw_v, from_attributes=True
                        )
                    else:
                        args[arg_pos] = ta.validate_python(raw_v, from_attributes=True)
                except ValidationError as exc:
                    b_err = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=loc,
                    )
                    if errs is None:
                        errs = b_err
                    else:
                        errs.extend(b_err)
    return errs


def _extract_fast_multi_body(
    spec: _FastMultiBodySpec,
    body: Any,
    embed_body_fields: bool,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if not _can_extract_fast_multi_body(spec, body, embed_body_fields):
        return False, None
    return True, _validate_fast_multi_body_committed(spec, body, out_vals)


_DEFAULT_FORM_DATA_GET: Any = FormData.get
_DEFAULT_FORM_DATA_GETITEM: Any = FormData.__getitem__
_DEFAULT_FORM_DATA_GETLIST: Any = FormData.getlist
_DEFAULT_RUN_IN_THREADPOOL: Any = run_in_threadpool
_DEFAULT_TO_THREAD_RUN_SYNC: Any = _anyio_to_thread.run_sync

_FastCookieFieldTuple = _FastQueryFieldTuple
_FastFormFieldTuple = _FastQueryFieldTuple


@dataclass(frozen=True, slots=True)
class _FastCookieModelSpec:
    field: ModelField
    field_info: Any
    config: Any
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any]
    model: type[BaseModel]
    core_schema: Any
    model_config: Any
    in_value: str
    scalar_entries: tuple[tuple[str, str], ...]
    single_processed_keys: frozenset[str]


_FastCookieSpec = _FastCookieModelSpec | tuple[_FastCookieFieldTuple, ...]


@dataclass(frozen=True, slots=True)
class _FastFormModelSpec:
    field: ModelField
    field_info: Any
    config: Any
    field_name: str
    type_adapter: Any
    validator: Any
    validate_python: Callable[..., Any]
    model: type[BaseModel]
    core_schema: Any
    model_config: Any
    scalar_entries: tuple[tuple[str, str], ...]
    single_processed_keys: frozenset[str]


_FastFormSpec = _FastFormModelSpec | tuple[_FastFormFieldTuple, ...]


@dataclass(frozen=True, slots=True)
class _FastOAuth2FormSpec:
    expected_cls: type[Any]
    expected_init: Any
    base_cls: type[Any]
    expected_base_init: Any
    form_specs: tuple[_FastFormFieldTuple, ...]


def _compile_fast_cookies(
    fields: list[ModelField] | None,
) -> _FastCookieSpec | None:
    if not fields:
        return None
    if len(fields) == 1:
        f0 = fields[0]
        meta0 = _get_param_field_meta(f0)
        model = meta0.param_model
        if model is not None:
            fi0 = f0.field_info
            ann0: Any = fi0.annotation
            if (
                type(f0) is not ModelField
                or ann0 is not model
                or fi0.metadata
                or meta0.in_value is None
            ):
                return None
            plan = _get_param_model_plan(
                f0,
                meta0,
                model,
                is_headers=False,
                default_convert_underscores=False,
            )
            if not plan.skip_extras or plan.single_processed_keys is None:
                return None
            ta0 = f0._type_adapter
            if type(ta0) is not TypeAdapter or not getattr(
                ta0, "pydantic_complete", False
            ):
                return None
            scalar_list: list[tuple[str, str]] = []
            seen_keys: set[str] = set()
            for (
                _sub_f,
                f_meta,
                _als,
                s_alias,
                s_req_alias,
                _h_loc,
            ) in plan.entries:
                if (
                    s_alias is None
                    or s_req_alias is None
                    or f_meta.is_sequence
                    or f_meta.is_json
                    or s_req_alias in seen_keys
                ):
                    return None
                seen_keys.add(s_req_alias)
                scalar_list.append((s_req_alias, s_alias))
            val0 = ta0.validator
            return _FastCookieModelSpec(
                field=f0,
                field_info=fi0,
                config=f0.config,
                field_name=f0.name,
                type_adapter=ta0,
                validator=val0,
                validate_python=val0.validate_python,
                model=model,
                core_schema=plan.core_schema,
                model_config=plan.model_config,
                in_value=meta0.in_value,
                scalar_entries=tuple(scalar_list),
                single_processed_keys=plan.single_processed_keys,
            )
    specs: list[_FastCookieFieldTuple] = []
    for field in fields:
        if type(field) is not ModelField:
            return None
        ta = field._type_adapter
        if type(ta) is not TypeAdapter or not getattr(ta, "pydantic_complete", False):
            return None
        meta = _get_param_field_meta(field)
        if (
            meta.param_model is not None
            or meta.is_json
            or meta.is_sequence
            or meta.single_request_alias is None
            or meta.single_loc is None
        ):
            return None
        fi = field.field_info
        if fi.default_factory is not None or fi.validate_default:
            return None
        is_required = fi.is_required()
        if not is_required and meta.immutable_default is _MISSING:
            return None
        validator = ta.validator
        specs.append(
            (
                field,
                fi,
                field.config,
                field.name,
                ta,
                validator,
                validator.validate_python,
                meta.single_request_alias,
                meta.single_loc,
                fi.alias,
                fi.validation_alias,
                fi.annotation,
                fi.default,
                meta.immutable_default,
                meta.is_plain_str,
            )
        )
    return tuple(specs)


def _can_extract_fast_cookie_model(spec: _FastCookieModelSpec) -> bool:
    f = spec.field
    fi = spec.field_info
    ta = spec.type_adapter
    return (
        ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
        and request_params_to_args is _DEFAULT_REQUEST_PARAMS_TO_ARGS
        and _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
        and f.field_info is fi
        and f.config is spec.config
        and f.name == spec.field_name
        and f._type_adapter is ta
        and "validate" not in f.__dict__
        and "validate_python" not in ta.__dict__
        and ta.validator is spec.validator
        and fi.annotation is spec.model
        and not fi.metadata
        and getattr(spec.model, "__pydantic_core_schema__", None) is spec.core_schema
        and spec.model.model_config == spec.model_config
    )


def _validate_fast_cookie_model_committed(
    spec: _FastCookieModelSpec,
    cookies: dict[str, str],
) -> tuple[Any, list[Any] | None]:
    params_to_process: dict[str, Any] = {}
    ck_get = cookies.get
    for req_alias, target_alias in spec.scalar_entries:
        raw = ck_get(req_alias)
        if raw is not None:
            params_to_process[target_alias] = raw
    try:
        return spec.validate_python(params_to_process, from_attributes=True), None
    except ValidationError as exc:
        errors_ = _regenerate_error_with_loc(
            errors=exc.errors(include_url=False),
            loc_prefix=(spec.in_value,),
        )
        extras_loaded = False
        processed = spec.single_processed_keys
        for error in errors_:
            if error.get("input") is params_to_process:
                if not extras_loaded:
                    for k, v in cookies.items():
                        if k not in processed:
                            params_to_process[k] = v
                    extras_loaded = True
        return None, errors_


def _can_extract_fast_cookie_scalars(
    specs: tuple[_FastCookieFieldTuple, ...],
) -> bool:
    if (
        ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE
        or request_params_to_args is not _DEFAULT_REQUEST_PARAMS_TO_ARGS
        or not _CAN_FAST_TYPE_ADAPTER_VALIDATE
        or TypeAdapter.validate_python is not _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    ):
        return False
    for (
        cf,
        cfi,
        ccfg,
        cname,
        cta,
        cval,
        _cvpy,
        _cal,
        _cloc,
        cea,
        ceva,
        ceann,
        cedef,
        _cimm,
        cplain,
    ) in specs:
        if (
            cf.field_info is not cfi
            or cf._type_adapter is not cta
            or cf.config is not ccfg
            or cf.name != cname
            or "validate" in cf.__dict__
            or "validate_python" in cta.__dict__
            or cta.validator is not cval
            or cfi.default is not cedef
            or cfi.annotation is not ceann
            or cfi.default_factory is not None
            or cfi.validate_default
            or cfi.alias != cea
            or cfi.validation_alias != ceva
            or (cplain and cfi.metadata)
        ):
            return False
    return True


def _extract_fast_cookies(
    specs: _FastCookieSpec,
    request: Request | WebSocket,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if not _can_get_cookies_fast(request):
        return False, None
    if type(specs) is _FastCookieModelSpec:
        if not _can_extract_fast_cookie_model(specs):
            return False, None
        cookies = _get_cookies_fast(request)
        c_val, c_errs = _validate_fast_cookie_model_committed(specs, cookies)
        if c_errs is None:
            out_vals[specs.field_name] = c_val
        return True, c_errs
    assert isinstance(specs, tuple)
    if not _can_extract_fast_cookie_scalars(specs):
        return False, None
    cookies = _get_cookies_fast(request)
    ck_get = cookies.get
    errs: list[Any] | None = None
    for (
        _cf,
        _cfi,
        _ccfg,
        cname,
        _cta,
        _cval,
        cvpy,
        cal,
        cloc,
        _cea,
        _ceva,
        _ceann,
        _cedef,
        cimm,
        cplain,
    ) in specs:
        raw_c = ck_get(cal)
        if raw_c is None:
            if cimm is not _MISSING:
                out_vals[cname] = cimm
            else:
                m_err = get_missing_field_error(loc=cloc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
        elif cplain and type(raw_c) is str:
            out_vals[cname] = raw_c
        else:
            try:
                out_vals[cname] = cvpy(raw_c, from_attributes=True)
            except ValidationError as exc:
                c_err = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=cloc,
                )
                if errs is None:
                    errs = c_err
                else:
                    errs.extend(c_err)
    return True, errs


def _compile_fast_form(
    body_params: list[ModelField] | None,
) -> _FastFormSpec | None:
    if not body_params:
        return None
    if len(body_params) == 1:
        f0 = body_params[0]
        fi0 = f0.field_info
        if isinstance(fi0, params.Form) and not isinstance(fi0, params.File):
            meta0 = _get_param_field_meta(f0)
            if (
                len(meta0.form_models) == 1
                and not meta0.is_nullable_form_model
                and not meta0.is_embed
                and not meta0.is_json
            ):
                model = meta0.form_models[0]
                ann0: Any = fi0.annotation
                if type(f0) is not ModelField or ann0 is not model or fi0.metadata:
                    return None
                plan = _get_param_model_plan(
                    f0,
                    meta0,
                    model,
                    is_headers=False,
                    default_convert_underscores=False,
                )
                if not plan.skip_extras or plan.single_processed_keys is None:
                    return None
                ta0 = f0._type_adapter
                if type(ta0) is not TypeAdapter or not getattr(
                    ta0, "pydantic_complete", False
                ):
                    return None
                scalar_list: list[tuple[str, str]] = []
                seen_keys: set[str] = set()
                for (
                    _sub_f,
                    f_meta,
                    _als,
                    s_alias,
                    s_req_alias,
                    _h_loc,
                ) in plan.entries:
                    if (
                        s_alias is None
                        or s_req_alias is None
                        or s_alias != s_req_alias
                        or len(f_meta.body_aliases) != 1
                        or f_meta.body_aliases[0] != s_alias
                        or f_meta.is_file
                        or f_meta.is_bytes_file
                        or f_meta.is_bytes_seq_file
                        or f_meta.is_sequence
                        or f_meta.is_json
                        or s_req_alias in seen_keys
                    ):
                        return None
                    seen_keys.add(s_req_alias)
                    scalar_list.append((s_req_alias, s_alias))
                val0 = ta0.validator
                return _FastFormModelSpec(
                    field=f0,
                    field_info=fi0,
                    config=f0.config,
                    field_name=f0.name,
                    type_adapter=ta0,
                    validator=val0,
                    validate_python=val0.validate_python,
                    model=model,
                    core_schema=plan.core_schema,
                    model_config=plan.model_config,
                    scalar_entries=tuple(scalar_list),
                    single_processed_keys=plan.single_processed_keys,
                )
    specs: list[_FastFormFieldTuple] = []
    seen_names: set[str] = set()
    for field in body_params:
        if type(field) is not ModelField:
            return None
        fi = field.field_info
        if not isinstance(fi, params.Form) or isinstance(fi, params.File):
            return None
        if field.name in seen_names:
            return None
        seen_names.add(field.name)
        ta = field._type_adapter
        if type(ta) is not TypeAdapter or not getattr(ta, "pydantic_complete", False):
            return None
        meta = _get_param_field_meta(field)
        if (
            meta.is_file
            or meta.is_bytes_file
            or meta.is_bytes_seq_file
            or meta.form_models
            or meta.is_sequence
            or meta.is_json
            or len(meta.body_aliases) != 1
        ):
            return None
        if fi.default_factory is not None or fi.validate_default:
            return None
        is_required = fi.is_required()
        if not is_required and meta.immutable_default is _MISSING:
            return None
        alias = meta.body_aliases[0]
        validator = ta.validator
        specs.append(
            (
                field,
                fi,
                field.config,
                field.name,
                ta,
                validator,
                validator.validate_python,
                alias,
                ("body", alias),
                fi.alias,
                fi.validation_alias,
                fi.annotation,
                fi.default,
                meta.immutable_default,
                meta.is_plain_str,
            )
        )
    return tuple(specs)


def _can_extract_fast_form_container(body: Any) -> bool:
    return (
        type(body) is FormData
        and FormData.get is _DEFAULT_FORM_DATA_GET
        and FormData.__getitem__ is _DEFAULT_FORM_DATA_GETITEM
        and FormData.getlist is _DEFAULT_FORM_DATA_GETLIST
        and "get" not in body.__dict__
        and "__getitem__" not in body.__dict__
        and "getlist" not in body.__dict__
        and request_body_to_args is _DEFAULT_REQUEST_BODY_TO_ARGS
        and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
        and _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )


def _can_extract_fast_form_model(spec: _FastFormModelSpec, body: Any) -> bool:
    if not _can_extract_fast_form_container(body):
        return False
    f = spec.field
    fi = spec.field_info
    ta = spec.type_adapter
    if (
        f.field_info is not fi
        or f.config is not spec.config
        or f.name != spec.field_name
        or f._type_adapter is not ta
        or "validate" in f.__dict__
        or "validate_python" in ta.__dict__
        or ta.validator is not spec.validator
        or fi.annotation is not spec.model
        or fi.metadata
        or getattr(spec.model, "__pydantic_core_schema__", None) is not spec.core_schema
        or spec.model.model_config != spec.model_config
    ):
        return False
    fd_dict: dict[str, Any] = body._dict
    for req_alias, _ in spec.scalar_entries:
        raw = fd_dict.get(req_alias)
        if raw is not None and type(raw) is not str:
            return False
    return True


def _validate_fast_form_model_committed(
    spec: _FastFormModelSpec,
    body: FormData,
) -> tuple[Any, list[Any] | None]:
    fd_dict: dict[str, Any] = body._dict
    fd_get = fd_dict.get
    params_to_process: dict[str, Any] = {}
    for req_alias, target_alias in spec.scalar_entries:
        raw = fd_get(req_alias)
        if raw is not None and raw != "":
            params_to_process[target_alias] = raw
    try:
        return spec.validate_python(params_to_process, from_attributes=True), None
    except ValidationError as exc:
        errors_ = _regenerate_error_with_loc(
            errors=exc.errors(include_url=False),
            loc_prefix=("body",),
        )
        extras_loaded = False
        processed = spec.single_processed_keys
        for error in errors_:
            if error.get("input") is params_to_process:
                if not extras_loaded:
                    params_to_process.update(_get_multidict_extras(body, processed))
                    extras_loaded = True
        return None, errors_


def _can_extract_fast_form_scalars(
    specs: tuple[_FastFormFieldTuple, ...],
    body: Any,
) -> bool:
    if not _can_extract_fast_form_container(body):
        return False
    fd_dict: dict[str, Any] = body._dict
    fd_get = fd_dict.get
    for (
        ff,
        ffi,
        fcfg,
        fname,
        fta,
        fval,
        _fvpy,
        fal,
        _floc,
        fea,
        feva,
        feann,
        fedef,
        _fimm,
        fplain,
    ) in specs:
        if (
            ff.field_info is not ffi
            or ff._type_adapter is not fta
            or ff.config is not fcfg
            or ff.name != fname
            or "validate" in ff.__dict__
            or "validate_python" in fta.__dict__
            or fta.validator is not fval
            or ffi.default is not fedef
            or ffi.annotation is not feann
            or ffi.default_factory is not None
            or ffi.validate_default
            or ffi.alias != fea
            or ffi.validation_alias != feva
            or (fplain and ffi.metadata)
        ):
            return False
        raw = fd_get(fal)
        if raw is not None and type(raw) is not str:
            return False
    return True


def _can_extract_fast_form(specs: _FastFormSpec, body: Any) -> bool:
    if type(specs) is _FastFormModelSpec:
        return _can_extract_fast_form_model(specs, body)
    assert isinstance(specs, tuple)
    return _can_extract_fast_form_scalars(specs, body)


def _validate_fast_form_committed(
    specs: _FastFormSpec,
    body: FormData,
    out_vals: dict[str, Any],
) -> list[Any] | None:
    if type(specs) is _FastFormModelSpec:
        f_val, f_errs = _validate_fast_form_model_committed(specs, body)
        if f_errs is None:
            out_vals[specs.field_name] = f_val
        return f_errs
    assert isinstance(specs, tuple)
    fd_get = body._dict.get
    errs: list[Any] | None = None
    for (
        _ff,
        _ffi,
        _fcfg,
        fname,
        _fta,
        _fval,
        fvpy,
        fal,
        floc,
        _fea,
        _feva,
        _feann,
        _fedef,
        fimm,
        fplain,
    ) in specs:
        raw_f = fd_get(fal)
        if raw_f is None or raw_f == "":
            if fimm is not _MISSING:
                out_vals[fname] = fimm
            else:
                m_err = get_missing_field_error(loc=floc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
        elif fplain:
            out_vals[fname] = raw_f
        else:
            try:
                out_vals[fname] = fvpy(raw_f, from_attributes=True)
            except ValidationError as exc:
                f_err = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=floc,
                )
                if errs is None:
                    errs = f_err
                else:
                    errs.extend(f_err)
    return errs


def _extract_fast_form(
    specs: _FastFormSpec,
    body: Any,
    out_vals: dict[str, Any],
) -> tuple[bool, list[Any] | None]:
    if not _can_extract_fast_form(specs, body):
        return False, None
    return True, _validate_fast_form_committed(specs, body, out_vals)


_OAUTH2_FORM_FIELD_NAMES = (
    "grant_type",
    "username",
    "password",
    "scope",
    "client_id",
    "client_secret",
)


def _compile_fast_oauth2_form(
    *,
    call: Callable[..., Any],
    has_sub_deps: bool,
    has_other_params: bool,
    fast_form: _FastFormSpec | None,
) -> _FastOAuth2FormSpec | None:
    if (
        has_sub_deps
        or has_other_params
        or not isinstance(call, type)
        or call.__module__ != "fastapi.security.oauth2"
        or not isinstance(fast_form, tuple)
        or len(fast_form) != 6
    ):
        return None
    oauth2_mod = sys.modules.get("fastapi.security.oauth2")
    if oauth2_mod is None:
        return None
    base_cls = getattr(oauth2_mod, "_DEFAULT_OAUTH2_PASSWORD_REQUEST_FORM_CLS", None)
    expected_base_init = getattr(
        oauth2_mod, "_DEFAULT_OAUTH2_PASSWORD_REQUEST_FORM_INIT", None
    )
    if base_cls is None or expected_base_init is None:
        return None
    if call is base_cls:
        expected_init = expected_base_init
    elif call is getattr(
        oauth2_mod, "_DEFAULT_OAUTH2_PASSWORD_REQUEST_FORM_STRICT_CLS", None
    ):
        expected_init = getattr(
            oauth2_mod, "_DEFAULT_OAUTH2_PASSWORD_REQUEST_FORM_STRICT_INIT", None
        )
    else:
        return None
    if expected_init is None:
        return None
    for idx, exp_nm in enumerate(_OAUTH2_FORM_FIELD_NAMES):
        if fast_form[idx][3] != exp_nm:
            return None
    oa_specs: list[_FastFormFieldTuple] = []
    for f_tup in fast_form:
        if (
            not f_tup[14]
            and len(f_tup[1].metadata) == 1
            and type(f_tup[1].metadata[0]) is _DOC_TYPE
            and _is_strict_plain_str_schema(f_tup[4].core_schema)
        ):
            oa_specs.append((*f_tup[:14], True))
        else:
            oa_specs.append(f_tup)
    return _FastOAuth2FormSpec(
        expected_cls=call,
        expected_init=expected_init,
        base_cls=base_cls,
        expected_base_init=expected_base_init,
        form_specs=tuple(oa_specs),
    )


def _can_solve_fast_oauth2_form(
    spec: _FastOAuth2FormSpec,
    call: Callable[..., Any],
    body: Any,
) -> bool:
    cls: Any = spec.expected_cls
    if call is not cls:
        return False
    cls_new: Any = cls.__new__
    if not (
        cls.__init__ is spec.expected_init
        and spec.base_cls.__init__ is spec.expected_base_init
        and cls_new is object.__new__
        and run_in_threadpool is _DEFAULT_RUN_IN_THREADPOOL
        and _anyio_to_thread.run_sync is _DEFAULT_TO_THREAD_RUN_SYNC
        and _can_extract_fast_form_container(body)
    ):
        return False
    fd_get = body._dict.get
    for (
        ff,
        ffi,
        fcfg,
        fname,
        fta,
        fval,
        _fvpy,
        fal,
        _floc,
        fea,
        feva,
        feann,
        fedef,
        _fimm,
        fplain,
    ) in spec.form_specs:
        if (
            ff.field_info is not ffi
            or ff._type_adapter is not fta
            or ff.config is not fcfg
            or ff.name != fname
            or "validate" in ff.__dict__
            or "validate_python" in fta.__dict__
            or fta.validator is not fval
            or ffi.default is not fedef
            or ffi.annotation is not feann
            or ffi.default_factory is not None
            or ffi.validate_default
            or ffi.alias != fea
            or ffi.validation_alias != feva
            or (
                fplain
                and ffi.metadata
                and not (len(ffi.metadata) == 1 and type(ffi.metadata[0]) is _DOC_TYPE)
            )
        ):
            return False
        raw = fd_get(fal)
        if raw is not None and type(raw) is not str:
            return False
    return True


def _solve_fast_oauth2_form_committed(
    spec: _FastOAuth2FormSpec,
    body: FormData,
) -> tuple[Any, list[Any] | None]:
    fd_get = body._dict.get
    vals: list[Any] = [None, None, None, "", None, None]
    errs: list[Any] | None = None
    for idx, (
        _ff,
        _ffi,
        _fcfg,
        _fname,
        _fta,
        _fval,
        fvpy,
        fal,
        floc,
        _fea,
        _feva,
        _feann,
        _fedef,
        fimm,
        fplain,
    ) in enumerate(spec.form_specs):
        raw_f = fd_get(fal)
        if raw_f is None or raw_f == "":
            if fimm is not _MISSING:
                vals[idx] = fimm
            else:
                m_err = get_missing_field_error(loc=floc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
        elif fplain:
            vals[idx] = raw_f
        else:
            try:
                vals[idx] = fvpy(raw_f, from_attributes=True)
            except ValidationError as exc:
                f_err = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=floc,
                )
                if errs is None:
                    errs = f_err
                else:
                    errs.extend(f_err)
    if errs is not None:
        return None, errs
    cls: Any = spec.expected_cls
    obj: Any = cls.__new__(cls)
    obj.grant_type = vals[0]
    obj.username = vals[1]
    obj.password = vals[2]
    obj.scopes = vals[3].split()
    obj.client_id = vals[4]
    obj.client_secret = vals[5]
    return obj, None


_AUTHORIZATION_HEADER_BYTES = b"authorization"
_FAST_SEC_HEADER = 0
_FAST_SEC_COOKIE = 1
_FAST_SEC_QUERY = 2
_SEC_HTTP_NS: dict[str, Any] = {}
_SEC_OAUTH2_NS: dict[str, Any] = {}
_DEFAULT_GET_AUTH_SCHEME_PARAM = get_authorization_scheme_param
_DEFAULT_HTTP_AUTH_CREDENTIALS: Any = None
_DEFAULT_HTTP_BASIC_CREDENTIALS: Any = None
_DEFAULT_API_KEY_CHECK: Any = None
_GET_API_KEY_HEADER_VALUE: Any = None
_DEFAULT_SECURITY_SCOPES = SecurityScopes
_DEFAULT_SECURITY_SCOPES_INIT: Any = SecurityScopes.__init__


def _make_security_scopes(
    oauth_scopes: tuple[str, ...], oauth_scope_str: str
) -> SecurityScopes:
    if (
        SecurityScopes is _DEFAULT_SECURITY_SCOPES
        and SecurityScopes.__init__ is _DEFAULT_SECURITY_SCOPES_INIT
        and SecurityScopes.__new__ is object.__new__
    ):
        sc = _DEFAULT_SECURITY_SCOPES.__new__(_DEFAULT_SECURITY_SCOPES)
        sc.scopes = list(oauth_scopes)
        sc.scope_str = oauth_scope_str
        return sc
    return SecurityScopes(scopes=list(oauth_scopes))


@dataclass(frozen=True, slots=True)
class _FastSecuritySpec:
    solver: Callable[
        [
            "_FastSecuritySpec",
            Request | WebSocket,
            Sequence[tuple[bytes, bytes]] | None,
        ],
        tuple[bool, Any],
    ]
    scheme: Any
    expected_cls: type[Any]
    expected_call: Any
    uses_raw_headers: bool
    kind: int


def _scan_raw_header_bytes(
    raw_h: Sequence[tuple[bytes, bytes]], key_bytes: bytes
) -> str | None:
    for k, v in raw_h:
        if k == key_bytes:
            return v.decode("latin-1")
    return None


def _solve_fast_oauth2_bearer(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    try:
        if (
            type(scheme) is not cls
            or "__call__" in scheme.__dict__
            or cls.__call__ is not spec.expected_call
            or _SEC_OAUTH2_NS["get_authorization_scheme_param"]
            is not _DEFAULT_GET_AUTH_SCHEME_PARAM
        ):
            return False, None
    except KeyError:
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    scheme_str, _, raw_param = authorization.partition(" ")
    if scheme_str.lower() != "bearer":
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, raw_param.strip()


def _solve_fast_http_bearer(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    try:
        if (
            type(scheme) is not cls
            or "__call__" in scheme.__dict__
            or cls.__call__ is not spec.expected_call
            or _SEC_HTTP_NS["get_authorization_scheme_param"]
            is not _DEFAULT_GET_AUTH_SCHEME_PARAM
            or _SEC_HTTP_NS["HTTPAuthorizationCredentials"]
            is not _DEFAULT_HTTP_AUTH_CREDENTIALS
        ):
            return False, None
    except KeyError:
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    scheme_str, _, raw_cred = authorization.partition(" ")
    credentials = raw_cred.strip()
    if not (scheme_str and credentials) or scheme_str.lower() != "bearer":
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, _DEFAULT_HTTP_AUTH_CREDENTIALS(
        scheme=scheme_str, credentials=credentials
    )


def _solve_fast_api_key_header(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    s_dict = scheme.__dict__
    if (
        type(scheme) is not cls
        or "__call__" in s_dict
        or cls.__call__ is not spec.expected_call
        or "check_api_key" in s_dict
        or cls.check_api_key is not _DEFAULT_API_KEY_CHECK
    ):
        return False, None
    if raw_h is not None:
        name = scheme.model.name
        cached = s_dict.get("_header_key_cache")
        key_bytes: bytes | None = None
        if cached is not None and cached[0] == name:
            key_bytes = cached[1]
        elif type(name) is str:
            try:
                key_bytes = name.lower().encode("latin-1")
            except UnicodeEncodeError:
                key_bytes = None
            else:
                scheme._header_key_cache = (name, key_bytes)
        if key_bytes is not None:
            api_key: str | None = _scan_raw_header_bytes(raw_h, key_bytes)
        else:
            api_key = request.headers.get(name)
    else:
        api_key = _GET_API_KEY_HEADER_VALUE(scheme, request)
    if not api_key:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, api_key


def _solve_fast_api_key_cookie(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    _raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    s_dict = scheme.__dict__
    if (
        type(scheme) is not cls
        or "__call__" in s_dict
        or cls.__call__ is not spec.expected_call
        or "check_api_key" in s_dict
        or cls.check_api_key is not _DEFAULT_API_KEY_CHECK
    ):
        return False, None
    api_key = _get_cookies_fast(request).get(scheme.model.name)
    if not api_key:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, api_key


def _solve_fast_api_key_query(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    _raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    s_dict = scheme.__dict__
    if (
        type(scheme) is not cls
        or "__call__" in s_dict
        or cls.__call__ is not spec.expected_call
        or "check_api_key" in s_dict
        or cls.check_api_key is not _DEFAULT_API_KEY_CHECK
    ):
        return False, None
    api_key = _get_query_param_value_fast(request, scheme.model.name)
    if not api_key:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, api_key


def _solve_fast_http_basic(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    try:
        if (
            type(scheme) is not cls
            or "__call__" in scheme.__dict__
            or cls.__call__ is not spec.expected_call
            or _SEC_HTTP_NS["get_authorization_scheme_param"]
            is not _DEFAULT_GET_AUTH_SCHEME_PARAM
            or _SEC_HTTP_NS["HTTPBasicCredentials"]
            is not _DEFAULT_HTTP_BASIC_CREDENTIALS
            or _SEC_HTTP_NS["b64decode"] is not _DEFAULT_B64DECODE
        ):
            return False, None
    except KeyError:
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    scheme_str, _, raw_param = authorization.partition(" ")
    if scheme_str.lower() != "basic":
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    param = raw_param.strip()
    try:
        data = _DEFAULT_B64DECODE(param, validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError, binascii.Error) as e:
        raise scheme.make_not_authenticated_error() from e
    username, separator, password = data.partition(":")
    if not separator:
        raise scheme.make_not_authenticated_error()
    return True, _DEFAULT_HTTP_BASIC_CREDENTIALS(username=username, password=password)


def _solve_fast_raw_auth_header(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    if (
        type(scheme) is not cls
        or "__call__" in scheme.__dict__
        or cls.__call__ is not spec.expected_call
    ):
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, authorization


def _solve_fast_http_digest(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    try:
        if (
            type(scheme) is not cls
            or "__call__" in scheme.__dict__
            or cls.__call__ is not spec.expected_call
            or _SEC_HTTP_NS["get_authorization_scheme_param"]
            is not _DEFAULT_GET_AUTH_SCHEME_PARAM
            or _SEC_HTTP_NS["HTTPAuthorizationCredentials"]
            is not _DEFAULT_HTTP_AUTH_CREDENTIALS
        ):
            return False, None
    except KeyError:
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    scheme_str, _, raw_cred = authorization.partition(" ")
    credentials = raw_cred.strip()
    if not (scheme_str and credentials) or scheme_str.lower() != "digest":
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, _DEFAULT_HTTP_AUTH_CREDENTIALS(
        scheme=scheme_str, credentials=credentials
    )


def _solve_fast_http_base(
    spec: _FastSecuritySpec,
    request: Request | WebSocket,
    raw_h: Sequence[tuple[bytes, bytes]] | None,
) -> tuple[bool, Any]:
    scheme = spec.scheme
    cls = spec.expected_cls
    try:
        if (
            type(scheme) is not cls
            or "__call__" in scheme.__dict__
            or cls.__call__ is not spec.expected_call
            or _SEC_HTTP_NS["get_authorization_scheme_param"]
            is not _DEFAULT_GET_AUTH_SCHEME_PARAM
            or _SEC_HTTP_NS["HTTPAuthorizationCredentials"]
            is not _DEFAULT_HTTP_AUTH_CREDENTIALS
        ):
            return False, None
    except KeyError:
        return False, None
    if raw_h is not None:
        authorization = _scan_raw_header_bytes(raw_h, _AUTHORIZATION_HEADER_BYTES)
    else:
        authorization = _get_header_value_fast(
            request, _AUTHORIZATION_HEADER_BYTES, "Authorization"
        )
    if not authorization:
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    scheme_str, _, raw_cred = authorization.partition(" ")
    credentials = raw_cred.strip()
    if not (scheme_str and credentials):
        if scheme.auto_error:
            raise scheme.make_not_authenticated_error()
        return True, None
    return True, _DEFAULT_HTTP_AUTH_CREDENTIALS(
        scheme=scheme_str, credentials=credentials
    )


_FAST_SECURITY_CLASS_MAP: dict[
    type[Any],
    tuple[
        Callable[
            [
                _FastSecuritySpec,
                Request | WebSocket,
                Sequence[tuple[bytes, bytes]] | None,
            ],
            tuple[bool, Any],
        ],
        Any,
        bool,
        int,
    ],
] = {}
_FAST_SECURITY_LOADED: bool = False
_FAST_SECURITY_LOAD_LOCK = threading.Lock()


def _ensure_fast_security_loaded() -> None:
    global _FAST_SECURITY_LOADED
    global _SEC_HTTP_NS
    global _SEC_OAUTH2_NS
    global _DEFAULT_HTTP_AUTH_CREDENTIALS
    global _DEFAULT_HTTP_BASIC_CREDENTIALS
    global _DEFAULT_API_KEY_CHECK
    global _GET_API_KEY_HEADER_VALUE
    if _FAST_SECURITY_LOADED:
        return
    with _FAST_SECURITY_LOAD_LOCK:
        if _FAST_SECURITY_LOADED:
            return
        from fastapi.security import http as sec_http
        from fastapi.security import oauth2 as sec_oauth2
        from fastapi.security.api_key import (
            _DEFAULT_API_KEY_CHECK as default_api_key_check,
        )
        from fastapi.security.api_key import (
            _DEFAULT_API_KEY_COOKIE_CALL,
            _DEFAULT_API_KEY_COOKIE_CLS,
            _DEFAULT_API_KEY_HEADER_CALL,
            _DEFAULT_API_KEY_HEADER_CLS,
            _DEFAULT_API_KEY_QUERY_CALL,
            _DEFAULT_API_KEY_QUERY_CLS,
            _DEFAULT_GET_API_KEY_HEADER_VALUE,
        )
        from fastapi.security.http import (
            _DEFAULT_HTTP_AUTH_CREDENTIALS as default_http_auth_creds,
        )
        from fastapi.security.http import (
            _DEFAULT_HTTP_BASE_CALL,
            _DEFAULT_HTTP_BASE_CLS,
            _DEFAULT_HTTP_BASIC_CALL,
            _DEFAULT_HTTP_BASIC_CLS,
            _DEFAULT_HTTP_BEARER_CALL,
            _DEFAULT_HTTP_BEARER_CLS,
            _DEFAULT_HTTP_DIGEST_CALL,
            _DEFAULT_HTTP_DIGEST_CLS,
        )
        from fastapi.security.http import (
            _DEFAULT_HTTP_BASIC_CREDENTIALS as default_http_basic_creds,
        )
        from fastapi.security.oauth2 import (
            _DEFAULT_OAUTH2_AUTH_CODE_BEARER_CALL,
            _DEFAULT_OAUTH2_AUTH_CODE_BEARER_CLS,
            _DEFAULT_OAUTH2_CALL,
            _DEFAULT_OAUTH2_CLS,
            _DEFAULT_OAUTH2_PASSWORD_BEARER_CALL,
            _DEFAULT_OAUTH2_PASSWORD_BEARER_CLS,
        )
        from fastapi.security.open_id_connect_url import (
            _DEFAULT_OPENID_CONNECT_CALL,
            _DEFAULT_OPENID_CONNECT_CLS,
        )

        _SEC_HTTP_NS = sec_http.__dict__
        _SEC_OAUTH2_NS = sec_oauth2.__dict__
        _DEFAULT_HTTP_AUTH_CREDENTIALS = default_http_auth_creds
        _DEFAULT_HTTP_BASIC_CREDENTIALS = default_http_basic_creds
        _DEFAULT_API_KEY_CHECK = default_api_key_check
        _GET_API_KEY_HEADER_VALUE = _DEFAULT_GET_API_KEY_HEADER_VALUE
        _FAST_SECURITY_CLASS_MAP.update(
            {
                _DEFAULT_HTTP_BASE_CLS: (
                    _solve_fast_http_base,
                    _DEFAULT_HTTP_BASE_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_HTTP_BASIC_CLS: (
                    _solve_fast_http_basic,
                    _DEFAULT_HTTP_BASIC_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_HTTP_BEARER_CLS: (
                    _solve_fast_http_bearer,
                    _DEFAULT_HTTP_BEARER_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_HTTP_DIGEST_CLS: (
                    _solve_fast_http_digest,
                    _DEFAULT_HTTP_DIGEST_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_OAUTH2_CLS: (
                    _solve_fast_raw_auth_header,
                    _DEFAULT_OAUTH2_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_OAUTH2_PASSWORD_BEARER_CLS: (
                    _solve_fast_oauth2_bearer,
                    _DEFAULT_OAUTH2_PASSWORD_BEARER_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_OAUTH2_AUTH_CODE_BEARER_CLS: (
                    _solve_fast_oauth2_bearer,
                    _DEFAULT_OAUTH2_AUTH_CODE_BEARER_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_OPENID_CONNECT_CLS: (
                    _solve_fast_raw_auth_header,
                    _DEFAULT_OPENID_CONNECT_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_API_KEY_HEADER_CLS: (
                    _solve_fast_api_key_header,
                    _DEFAULT_API_KEY_HEADER_CALL,
                    True,
                    _FAST_SEC_HEADER,
                ),
                _DEFAULT_API_KEY_COOKIE_CLS: (
                    _solve_fast_api_key_cookie,
                    _DEFAULT_API_KEY_COOKIE_CALL,
                    False,
                    _FAST_SEC_COOKIE,
                ),
                _DEFAULT_API_KEY_QUERY_CLS: (
                    _solve_fast_api_key_query,
                    _DEFAULT_API_KEY_QUERY_CALL,
                    False,
                    _FAST_SEC_QUERY,
                ),
            }
        )
        _FAST_SECURITY_LOADED = True


def _compile_fast_security(
    call: Callable[..., Any],
    call_kind: int,
    has_sub_deps: bool,
    has_other_params: bool,
    http_connection_param_name: str | None,
) -> _FastSecuritySpec | None:
    if (
        call_kind != _CALL_CORO
        or has_sub_deps
        or has_other_params
        or http_connection_param_name != "request"
        or not isinstance(call, SecurityBase)
    ):
        return None
    if not _FAST_SECURITY_LOADED:
        _ensure_fast_security_loaded()
    cls = type(call)
    entry = _FAST_SECURITY_CLASS_MAP.get(cls)
    if entry is None:
        return None
    solver, expected_call, uses_raw_headers, kind = entry
    return _FastSecuritySpec(
        solver=solver,
        scheme=call,
        expected_cls=cls,
        expected_call=expected_call,
        uses_raw_headers=uses_raw_headers,
        kind=kind,
    )


_STEP_GENERAL = 0
_STEP_FAST_SEC = 1
_STEP_PURE_POS = 2
_STEP_SEC_SCOPES_POS = 3
_STEP_SINGLE_HEADER_POS = 4
_STEP_COMPILED_POS = 5
_STEP_SEC_HEADER_POS = 6
_STEP_FAST_OAUTH2_FORM = 7

_ROOT_POS_GENERAL = 0
_ROOT_POS_SINGLE_PATH = 1
_ROOT_POS_SINGLE_BODY = 2
_ROOT_POS_SPECIAL_ONLY = 3
_ROOT_POS_MULTI_BODY = 4

_POS_SHAPE_GENERAL = 0
_POS_SHAPE_QUERY_MODEL_HEADER = 1
_POS_SHAPE_PATH_BODY = 2

_PosSolvedTuple = tuple[
    Sequence[Any],
    None,
    StarletteBackgroundTasks | None,
    Response | None,
]


@dataclass(frozen=True, slots=True)
class _PosCallPlan:
    call_fn: types.FunctionType
    expected_code: types.CodeType
    arity: int
    slot_binds: tuple[tuple[int, int], ...]
    path_binds: tuple[tuple[int, _FastPathSpec], ...]
    query_model_bind: (
        tuple[int, _FastEmptyQueryModelSpec | None, _FastQueryModelSpec] | None
    )
    query_empty_defaults_binds: tuple[tuple[int, _FastEmptyQueryDefaultSpec], ...]
    query_scalar_binds: tuple[tuple[int, _FastQueryFieldTuple], ...]
    header_binds: tuple[tuple[int, _FastHeaderSpec], ...]
    cookie_model_bind: tuple[int, _FastCookieModelSpec] | None
    cookie_scalar_binds: tuple[tuple[int, _FastCookieFieldTuple], ...]
    body_bind: tuple[int, _FastSingleBodySpec] | None
    multi_body_bind: (
        tuple[_FastMultiBodySpec, tuple[tuple[int, _FastEmbedBodyItem], ...]] | None
    )
    form_model_bind: tuple[int, _FastFormModelSpec] | None
    form_scalar_binds: tuple[tuple[int, _FastFormFieldTuple], ...]
    http_conn_pos: int
    req_pos: int
    ws_pos: int
    bg_pos: int
    resp_pos: int
    sec_pos: int
    has_http_params: bool
    has_special_params: bool
    fast_shape: int = _POS_SHAPE_GENERAL


def _compile_pos_call_plan(
    *,
    call: Callable[..., Any] | None,
    named_deps: tuple[tuple[str, int], ...],
    path_params: list[ModelField] | None,
    query_params: list[ModelField] | None,
    header_params: list[ModelField] | None,
    cookie_params: list[ModelField] | None,
    body_params: list[ModelField] | None,
    fast_path: tuple[_FastPathSpec, ...] | None,
    fast_empty_query: _FastEmptyQuerySpec | None,
    fast_query: _FastQuerySpec | None,
    fast_headers: _FastHeadersSpec | None,
    fast_cookies: _FastCookieSpec | None,
    fast_single_body: _FastSingleBodySpec | None,
    fast_multi_body: _FastMultiBodySpec | None,
    fast_form: _FastFormSpec | None,
    http_connection_param_name: str | None,
    request_param_name: str | None,
    websocket_param_name: str | None,
    background_tasks_param_name: str | None,
    response_param_name: str | None,
    security_scopes_param_name: str | None,
) -> _PosCallPlan | None:
    if (
        call is None
        or type(call) is not types.FunctionType
        or "__signature__" in call.__dict__
        or "__wrapped__" in call.__dict__
    ):
        return None
    if path_params is not None and fast_path is None:
        return None
    if query_params is not None and fast_query is None:
        return None
    if header_params is not None and not isinstance(fast_headers, tuple):
        return None
    if cookie_params is not None and fast_cookies is None:
        return None
    if (
        body_params is not None
        and fast_single_body is None
        and fast_multi_body is None
        and fast_form is None
    ):
        return None
    code = call.__code__
    if (
        code.co_posonlyargcount != 0
        or code.co_kwonlyargcount != 0
        or (code.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS)) != 0
    ):
        return None
    arity = code.co_argcount
    varname_to_pos: dict[str, int] = {
        nm: i for i, nm in enumerate(code.co_varnames[:arity])
    }
    used: set[int] = set()

    def _claim(name: str) -> int | None:
        pos = varname_to_pos.get(name)
        if pos is None or pos in used:
            return None
        used.add(pos)
        return pos

    slot_binds_list: list[tuple[int, int]] = []
    for dep_name, slot_idx in named_deps:
        p = _claim(dep_name)
        if p is None:
            return None
        slot_binds_list.append((p, slot_idx))

    path_binds_list: list[tuple[int, _FastPathSpec]] = []
    if fast_path is not None:
        for p_spec in fast_path:
            p = _claim(p_spec.field_name)
            if p is None:
                return None
            path_binds_list.append((p, p_spec))

    query_model_bind: (
        tuple[int, _FastEmptyQueryModelSpec | None, _FastQueryModelSpec] | None
    ) = None
    query_empty_defaults_list: list[tuple[int, _FastEmptyQueryDefaultSpec]] = []
    query_scalar_list: list[tuple[int, _FastQueryFieldTuple]] = []
    if fast_query is not None:
        if type(fast_query) is _FastQueryModelSpec:
            p = _claim(fast_query.field_name)
            if p is None:
                return None
            eq_spec = (
                fast_empty_query
                if type(fast_empty_query) is _FastEmptyQueryModelSpec
                else None
            )
            query_model_bind = (p, eq_spec, fast_query)
        else:
            assert isinstance(fast_query, tuple)
            q_pos_by_name: dict[str, int] = {}
            for q_tup in fast_query:
                q_nm = q_tup[3]
                p = _claim(q_nm)
                if p is None:
                    return None
                q_pos_by_name[q_nm] = p
                query_scalar_list.append((p, q_tup))
            if isinstance(fast_empty_query, tuple):
                for eq_def in fast_empty_query:
                    ep = q_pos_by_name.get(eq_def.field_name)
                    if ep is None:
                        query_empty_defaults_list.clear()
                        break
                    query_empty_defaults_list.append((ep, eq_def))

    header_binds_list: list[tuple[int, _FastHeaderSpec]] = []
    if isinstance(fast_headers, tuple):
        for h_spec in fast_headers:
            p = _claim(h_spec.field_name)
            if p is None:
                return None
            header_binds_list.append((p, h_spec))

    cookie_model_bind: tuple[int, _FastCookieModelSpec] | None = None
    cookie_scalar_list: list[tuple[int, _FastCookieFieldTuple]] = []
    if fast_cookies is not None:
        if type(fast_cookies) is _FastCookieModelSpec:
            p = _claim(fast_cookies.field_name)
            if p is None:
                return None
            cookie_model_bind = (p, fast_cookies)
        else:
            assert isinstance(fast_cookies, tuple)
            for c_tup in fast_cookies:
                p = _claim(c_tup[3])
                if p is None:
                    return None
                cookie_scalar_list.append((p, c_tup))

    body_bind: tuple[int, _FastSingleBodySpec] | None = None
    multi_body_bind: (
        tuple[_FastMultiBodySpec, tuple[tuple[int, _FastEmbedBodyItem], ...]] | None
    ) = None
    form_model_bind: tuple[int, _FastFormModelSpec] | None = None
    form_scalar_list: list[tuple[int, _FastFormFieldTuple]] = []
    if fast_single_body is not None:
        p = _claim(fast_single_body.field_name)
        if p is None:
            return None
        body_bind = (p, fast_single_body)
    elif fast_multi_body is not None:
        multi_body_binds_list: list[tuple[int, _FastEmbedBodyItem]] = []
        for mb_item in fast_multi_body.items:
            p = _claim(mb_item.field_name)
            if p is None:
                return None
            multi_body_binds_list.append((p, mb_item))
        multi_body_bind = (fast_multi_body, tuple(multi_body_binds_list))
    elif fast_form is not None:
        if type(fast_form) is _FastFormModelSpec:
            p = _claim(fast_form.field_name)
            if p is None:
                return None
            form_model_bind = (p, fast_form)
        else:
            assert isinstance(fast_form, tuple)
            for f_tup in fast_form:
                p = _claim(f_tup[3])
                if p is None:
                    return None
                form_scalar_list.append((p, f_tup))

    http_conn_pos = -1
    if http_connection_param_name is not None:
        p = _claim(http_connection_param_name)
        if p is None:
            return None
        http_conn_pos = p

    req_pos = -1
    if request_param_name is not None:
        p = _claim(request_param_name)
        if p is None:
            return None
        req_pos = p

    ws_pos = -1
    if websocket_param_name is not None:
        p = _claim(websocket_param_name)
        if p is None:
            return None
        ws_pos = p

    bg_pos = -1
    if background_tasks_param_name is not None:
        p = _claim(background_tasks_param_name)
        if p is None:
            return None
        bg_pos = p

    resp_pos = -1
    if response_param_name is not None:
        p = _claim(response_param_name)
        if p is None:
            return None
        resp_pos = p

    sec_pos = -1
    if security_scopes_param_name is not None:
        p = _claim(security_scopes_param_name)
        if p is None:
            return None
        sec_pos = p

    if len(used) != arity:
        return None
    has_http = bool(
        path_binds_list
        or query_model_bind is not None
        or query_scalar_list
        or header_binds_list
        or cookie_model_bind is not None
        or cookie_scalar_list
        or body_bind is not None
        or multi_body_bind is not None
        or form_model_bind is not None
        or form_scalar_list
    )
    has_special = (
        http_conn_pos >= 0
        or req_pos >= 0
        or ws_pos >= 0
        or bg_pos >= 0
        or resp_pos >= 0
        or sec_pos >= 0
    )
    fast_shape = _POS_SHAPE_GENERAL
    if not has_special:
        if (
            query_model_bind is not None
            and len(header_binds_list) <= 1
            and not path_binds_list
            and not query_scalar_list
            and cookie_model_bind is None
            and not cookie_scalar_list
            and body_bind is None
            and multi_body_bind is None
            and form_model_bind is None
            and not form_scalar_list
        ):
            fast_shape = _POS_SHAPE_QUERY_MODEL_HEADER
        elif (
            len(path_binds_list) == 1
            and body_bind is not None
            and query_model_bind is None
            and not query_scalar_list
            and not header_binds_list
            and cookie_model_bind is None
            and not cookie_scalar_list
            and multi_body_bind is None
            and form_model_bind is None
            and not form_scalar_list
        ):
            fast_shape = _POS_SHAPE_PATH_BODY
    return _PosCallPlan(
        call_fn=call,
        expected_code=code,
        arity=arity,
        slot_binds=tuple(slot_binds_list),
        path_binds=tuple(path_binds_list),
        query_model_bind=query_model_bind,
        query_empty_defaults_binds=tuple(query_empty_defaults_list),
        query_scalar_binds=tuple(query_scalar_list),
        header_binds=tuple(header_binds_list),
        cookie_model_bind=cookie_model_bind,
        cookie_scalar_binds=tuple(cookie_scalar_list),
        body_bind=body_bind,
        multi_body_bind=multi_body_bind,
        form_model_bind=form_model_bind,
        form_scalar_binds=tuple(form_scalar_list),
        http_conn_pos=http_conn_pos,
        req_pos=req_pos,
        ws_pos=ws_pos,
        bg_pos=bg_pos,
        resp_pos=resp_pos,
        sec_pos=sec_pos,
        has_http_params=has_http,
        has_special_params=has_special,
        fast_shape=fast_shape,
    )


def _extract_pos_query_model_header_args(
    pos_plan: _PosCallPlan,
    request: Request | WebSocket,
    slots: list[Any],
    cached_raw_h: Any,
) -> tuple[bool, list[Any] | None, list[Any] | None, Any]:
    """Compact positional extractor for Query(BaseModel) + 0..1 Header steps."""
    if ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE:
        return False, None, None, cached_raw_h
    can_direct_ta = (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )
    # Pass 1: Header pre-guards FIRST (side-effect-free; never touch query_params on bailout)
    header_binds = pos_plan.header_binds
    if header_binds:
        if cached_raw_h is _MISSING:
            cached_raw_h = _get_raw_headers_fast(request)
        if cached_raw_h is None:
            return False, None, None, cached_raw_h
        _h_pos, h_spec = header_binds[0]
        hf = h_spec.field
        hfi = h_spec.field_info
        hta = h_spec.type_adapter
        if (
            type(hf) is not ModelField
            or "validate" in hf.__dict__
            or hf.field_info is not hfi
            or hf.config is not h_spec.config
            or hf.name != h_spec.field_name
            or hf._type_adapter is not hta
            or hfi.default_factory is not None
            or hfi.validate_default
            or hfi.alias != h_spec.expected_fi_alias
            or hfi.validation_alias != h_spec.expected_fi_validation_alias
            or hfi.annotation is not h_spec.expected_annotation
            or hfi.default is not h_spec.expected_default
        ):
            return False, None, None, cached_raw_h
        if h_spec.is_plain_str:
            if hfi.metadata:
                return False, None, None, cached_raw_h
        elif (
            not can_direct_ta
            or type(hta) is not TypeAdapter
            or "validate_python" in hta.__dict__
            or hta.validator is not h_spec.validator
        ):
            return False, None, None, cached_raw_h

    # Query pre-guards LAST (after header pre-guards pass)
    qm_bind = pos_plan.query_model_bind
    assert qm_bind is not None
    q_pos, eq_spec, qm_spec = qm_bind
    q_mode = 0
    q_qp_obj: QueryParams | None = None
    req_type = type(request)
    if (
        eq_spec is not None
        and (req_type is Request or req_type is WebSocket)
        and type(req_scope := request.scope) is dict
        and type(qs_bytes := req_scope.get("query_string")) is bytes
        and not qs_bytes
        and _CAN_FAST_QUERY_PARAMS
        and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
        and QueryParams is _DEFAULT_QUERY_PARAMS
        and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
        and _STARLETTE_REQ_QP_NS.get("QueryParams") is _DEFAULT_QUERY_PARAMS
        and _STARLETTE_DS_NS.get("parse_qsl") is _DEFAULT_PARSE_QSL
        and "_query_params" not in request.__dict__
    ):
        ef = eq_spec.field
        efi = eq_spec.field_info
        eta = eq_spec.type_adapter
        if (
            "validate" not in ef.__dict__
            and ef.field_info is efi
            and ef.config is eq_spec.config
            and ef.name == eq_spec.field_name
            and ef._type_adapter is eta
            and efi.annotation is eq_spec.model
            and not efi.metadata
            and getattr(eq_spec.model, "__pydantic_core_schema__", None)
            is eq_spec.core_schema
        ):
            q_mode = 1
    if q_mode == 0:
        if not _can_extract_fast_query_model(qm_spec):
            return False, None, None, cached_raw_h
        q_qp_obj = _get_query_params_obj_fast(request)
        if q_qp_obj is None:
            return False, None, None, cached_raw_h
        q_mode = 2

    # Pass 2: Committed extraction in canonical Query -> Header order
    args: list[Any] = [None] * pos_plan.arity
    errs: list[Any] | None = None
    if q_mode == 1:
        assert eq_spec is not None
        eta = eq_spec.type_adapter
        try:
            if (
                eq_spec.validate_python is not None
                and can_direct_ta
                and "validate_python" not in eta.__dict__
                and eta.validator is eq_spec.validator
            ):
                args[q_pos] = eq_spec.validate_python({}, from_attributes=True)
            else:
                args[q_pos] = eta.validate_python({}, from_attributes=True)
        except ValidationError as exc:
            errs = _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(eq_spec.in_value,),
            )
    else:
        assert q_qp_obj is not None
        qm_val, qm_err = _validate_fast_query_model_committed(qm_spec, q_qp_obj)
        if qm_err is None:
            args[q_pos] = qm_val
        else:
            errs = qm_err

    if header_binds:
        assert cached_raw_h is not None
        h_pos, h_spec = header_binds[0]
        target_b = h_spec.key_bytes
        found_h = False
        for rk, rv in cached_raw_h:
            if rk == target_b:
                found_h = True
                raw_h_str = rv.decode("latin-1")
                if h_spec.is_plain_str:
                    args[h_pos] = raw_h_str
                else:
                    try:
                        args[h_pos] = h_spec.validate_python(
                            raw_h_str, from_attributes=True
                        )
                    except ValidationError as exc:
                        h_err = _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False),
                            loc_prefix=h_spec.loc,
                        )
                        if errs is None:
                            errs = h_err
                        else:
                            errs.extend(h_err)
                break
        if not found_h:
            if h_spec.is_required:
                m_err = get_missing_field_error(loc=h_spec.loc)
                if errs is None:
                    errs = [m_err]
                else:
                    errs.append(m_err)
            else:
                args[h_pos] = h_spec.expected_default

    if errs is not None:
        return True, None, errs, cached_raw_h
    for arg_pos, slot_idx in pos_plan.slot_binds:
        args[arg_pos] = slots[slot_idx]
    return True, args, None, cached_raw_h


def _extract_pos_path_body_args(
    pos_plan: _PosCallPlan,
    request: Request | WebSocket,
    body: Any,
    embed_body_fields: bool,
    slots: list[Any],
) -> tuple[bool, list[Any] | None, list[Any] | None]:
    """Compact positional extractor for single Path + single Body routes (e.g. PUT/PATCH /{id})."""
    if ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE:
        return False, None, None
    req_type = type(request)
    if req_type is not Request and req_type is not WebSocket:
        return False, None, None
    path_params = request.scope.get("path_params")
    if type(path_params) is not dict:
        return False, None, None
    p0_pos, p_spec = pos_plan.path_binds[0]
    pf = p_spec.field
    pfi = p_spec.field_info
    if (
        type(pf) is not ModelField
        or "validate" in pf.__dict__
        or pf.field_info is not pfi
        or pf.config is not p_spec.config
        or pf.name != p_spec.field_name
        or pf._type_adapter is not p_spec.type_adapter
        or pfi.default_factory is not None
        or pfi.alias != p_spec.expected_fi_alias
        or pfi.validation_alias != p_spec.expected_fi_validation_alias
        or pfi.annotation is not p_spec.expected_annotation
        or pfi.default is not p_spec.expected_default
    ):
        return False, None, None
    raw_p0 = path_params.get(p_spec.alias)
    if raw_p0 is None:
        return False, None, None
    if p_spec.is_plain_str and (
        pfi.metadata or pfi.validate_default or type(raw_p0) is not str
    ):
        return False, None, None
    body_bind = pos_plan.body_bind
    assert body_bind is not None
    b_pos, b_spec = body_bind
    if not _can_extract_fast_single_body(b_spec, body, embed_body_fields):
        return False, None, None

    # Pass 2: Committed extraction in canonical Path -> Body order
    can_direct_ta = (
        _CAN_FAST_TYPE_ADAPTER_VALIDATE
        and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
    )
    args: list[Any] = [None] * pos_plan.arity
    errs: list[Any] | None = None
    if p_spec.is_plain_str:
        args[p0_pos] = raw_p0
    else:
        pta = p_spec.type_adapter
        try:
            if (
                can_direct_ta
                and p_spec.validate_python is not None
                and "validate_python" not in pta.__dict__
                and pta.validator is p_spec.validator
            ):
                args[p0_pos] = p_spec.validate_python(raw_p0, from_attributes=True)
            else:
                args[p0_pos] = pta.validate_python(raw_p0, from_attributes=True)
        except ValidationError as exc:
            errs = _regenerate_error_with_loc(
                errors=exc.errors(include_url=False),
                loc_prefix=(p_spec.in_value, p_spec.alias),
            )

    bta = b_spec.type_adapter
    try:
        if (
            b_spec.validate_python is not None
            and can_direct_ta
            and "validate_python" not in bta.__dict__
            and bta.validator is b_spec.validator
        ):
            args[b_pos] = b_spec.validate_python(body, from_attributes=True)
        else:
            args[b_pos] = bta.validate_python(body, from_attributes=True)
    except ValidationError as exc:
        b_err = _regenerate_error_with_loc(
            errors=exc.errors(include_url=False),
            loc_prefix=("body",),
        )
        if errs is None:
            errs = b_err
        else:
            errs.extend(b_err)

    if errs is not None:
        return True, None, errs
    for arg_pos, slot_idx in pos_plan.slot_binds:
        args[arg_pos] = slots[slot_idx]
    return True, args, None


def _extract_pos_call_args(
    pos_plan: _PosCallPlan,
    request: Request | WebSocket,
    body: Any,
    embed_body_fields: bool,
    slots: list[Any],
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    oauth_scopes: tuple[str, ...],
    oauth_scope_str: str,
    cached_raw_h: Any,
) -> tuple[
    bool,
    list[Any] | None,
    list[Any] | None,
    StarletteBackgroundTasks | None,
    Response | None,
    Any,
]:
    # Pass 1: verify ALL pre-guards before running any Pydantic validator so
    # bailouts never double-invoke side-effecting validators.
    has_special = pos_plan.has_special_params
    if has_special:
        if pos_plan.req_pos >= 0 and not isinstance(request, Request):
            return False, None, None, background_tasks, response, cached_raw_h
        if pos_plan.ws_pos >= 0 and not isinstance(request, WebSocket):
            return False, None, None, background_tasks, response, cached_raw_h

    raw_p0: Any = _MISSING
    raw_path_values: list[Any] | None = None
    q_mode = 0
    q_qp_dict: dict[str, str] | None = None
    q_qp_obj: QueryParams | None = None
    can_direct_ta = False

    if pos_plan.has_http_params:
        if ModelField.validate is not _DEFAULT_MODEL_FIELD_VALIDATE:
            return False, None, None, background_tasks, response, cached_raw_h
        can_direct_ta = (
            _CAN_FAST_TYPE_ADAPTER_VALIDATE
            and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
        )

        # 1. Path pre-guards
        path_binds = pos_plan.path_binds
        if path_binds:
            req_type = type(request)
            if req_type is not Request and req_type is not WebSocket:
                return False, None, None, background_tasks, response, cached_raw_h
            path_params = request.scope.get("path_params")
            if type(path_params) is not dict:
                return False, None, None, background_tasks, response, cached_raw_h
            if len(path_binds) == 1:
                _p0_pos, p_spec = path_binds[0]
                pf = p_spec.field
                pfi = p_spec.field_info
                if (
                    type(pf) is not ModelField
                    or "validate" in pf.__dict__
                    or pf.field_info is not pfi
                    or pf.config is not p_spec.config
                    or pf.name != p_spec.field_name
                    or pf._type_adapter is not p_spec.type_adapter
                    or pfi.default_factory is not None
                    or pfi.alias != p_spec.expected_fi_alias
                    or pfi.validation_alias != p_spec.expected_fi_validation_alias
                    or pfi.annotation is not p_spec.expected_annotation
                    or pfi.default is not p_spec.expected_default
                ):
                    return False, None, None, background_tasks, response, cached_raw_h
                raw_p0 = path_params.get(p_spec.alias)
                if raw_p0 is None:
                    return False, None, None, background_tasks, response, cached_raw_h
                if p_spec.is_plain_str and (
                    pfi.metadata or pfi.validate_default or type(raw_p0) is not str
                ):
                    return False, None, None, background_tasks, response, cached_raw_h
            else:
                raw_path_values = []
                for _p_pos, p_spec in path_binds:
                    pf = p_spec.field
                    pfi = p_spec.field_info
                    if (
                        type(pf) is not ModelField
                        or "validate" in pf.__dict__
                        or pf.field_info is not pfi
                        or pf.config is not p_spec.config
                        or pf.name != p_spec.field_name
                        or pf._type_adapter is not p_spec.type_adapter
                        or pfi.default_factory is not None
                        or pfi.alias != p_spec.expected_fi_alias
                        or pfi.validation_alias != p_spec.expected_fi_validation_alias
                        or pfi.annotation is not p_spec.expected_annotation
                        or pfi.default is not p_spec.expected_default
                    ):
                        return (
                            False,
                            None,
                            None,
                            background_tasks,
                            response,
                            cached_raw_h,
                        )
                    raw_p = path_params.get(p_spec.alias)
                    if raw_p is None:
                        return (
                            False,
                            None,
                            None,
                            background_tasks,
                            response,
                            cached_raw_h,
                        )
                    if p_spec.is_plain_str and (
                        pfi.metadata or pfi.validate_default or type(raw_p) is not str
                    ):
                        return (
                            False,
                            None,
                            None,
                            background_tasks,
                            response,
                            cached_raw_h,
                        )
                    raw_path_values.append(raw_p)

        # 2. Header pre-guards (side-effect-free; run BEFORE query param access)
        header_binds = pos_plan.header_binds
        if header_binds:
            if cached_raw_h is _MISSING:
                cached_raw_h = _get_raw_headers_fast(request)
            if cached_raw_h is None:
                return False, None, None, background_tasks, response, cached_raw_h
            for _h_pos, h_spec in header_binds:
                hf = h_spec.field
                hfi = h_spec.field_info
                hta = h_spec.type_adapter
                if (
                    type(hf) is not ModelField
                    or "validate" in hf.__dict__
                    or hf.field_info is not hfi
                    or hf.config is not h_spec.config
                    or hf.name != h_spec.field_name
                    or hf._type_adapter is not hta
                    or hfi.default_factory is not None
                    or hfi.validate_default
                    or hfi.alias != h_spec.expected_fi_alias
                    or hfi.validation_alias != h_spec.expected_fi_validation_alias
                    or hfi.annotation is not h_spec.expected_annotation
                    or hfi.default is not h_spec.expected_default
                ):
                    return False, None, None, background_tasks, response, cached_raw_h
                if h_spec.is_plain_str:
                    if hfi.metadata:
                        return (
                            False,
                            None,
                            None,
                            background_tasks,
                            response,
                            cached_raw_h,
                        )
                elif (
                    not can_direct_ta
                    or type(hta) is not TypeAdapter
                    or "validate_python" in hta.__dict__
                    or hta.validator is not h_spec.validator
                ):
                    return False, None, None, background_tasks, response, cached_raw_h

        # 3. Cookie pre-guards (side-effect-free; run BEFORE query param access)
        cm_bind = pos_plan.cookie_model_bind
        cs_binds = pos_plan.cookie_scalar_binds
        if cm_bind is not None:
            if not _can_get_cookies_fast(request) or not _can_extract_fast_cookie_model(
                cm_bind[1]
            ):
                return False, None, None, background_tasks, response, cached_raw_h
        elif cs_binds:
            if not _can_get_cookies_fast(request) or not can_direct_ta:
                return False, None, None, background_tasks, response, cached_raw_h
            for _cp, (
                cf,
                cfi,
                ccfg,
                cname,
                cta,
                cval,
                _cvpy,
                _cal,
                _cloc,
                cea,
                ceva,
                ceann,
                cedef,
                _cimm,
                cplain,
            ) in cs_binds:
                if (
                    cf.field_info is not cfi
                    or cf._type_adapter is not cta
                    or cf.config is not ccfg
                    or cf.name != cname
                    or "validate" in cf.__dict__
                    or "validate_python" in cta.__dict__
                    or cta.validator is not cval
                    or cfi.default is not cedef
                    or cfi.annotation is not ceann
                    or cfi.default_factory is not None
                    or cfi.validate_default
                    or cfi.alias != cea
                    or cfi.validation_alias != ceva
                    or (cplain and cfi.metadata)
                ):
                    return False, None, None, background_tasks, response, cached_raw_h

        # 4. Body / Form pre-guards (side-effect-free; run BEFORE query param access)
        body_bind = pos_plan.body_bind
        mb_bind = pos_plan.multi_body_bind
        fm_bind = pos_plan.form_model_bind
        fs_binds = pos_plan.form_scalar_binds
        if body_bind is not None:
            if not _can_extract_fast_single_body(body_bind[1], body, embed_body_fields):
                return False, None, None, background_tasks, response, cached_raw_h
        elif mb_bind is not None:
            if not _can_extract_fast_multi_body(mb_bind[0], body, embed_body_fields):
                return False, None, None, background_tasks, response, cached_raw_h
        elif fm_bind is not None:
            if not _can_extract_fast_form_model(fm_bind[1], body):
                return False, None, None, background_tasks, response, cached_raw_h
        elif fs_binds:
            if not _can_extract_fast_form_container(body):
                return False, None, None, background_tasks, response, cached_raw_h
            fd_pre_get = body._dict.get
            for _fp, (
                ff,
                ffi,
                fcfg,
                fname,
                fta,
                fval,
                _fvpy,
                fal,
                _floc,
                fea,
                feva,
                feann,
                fedef,
                _fimm,
                fplain,
            ) in fs_binds:
                if (
                    ff.field_info is not ffi
                    or ff._type_adapter is not fta
                    or ff.config is not fcfg
                    or ff.name != fname
                    or "validate" in ff.__dict__
                    or "validate_python" in fta.__dict__
                    or fta.validator is not fval
                    or ffi.default is not fedef
                    or ffi.annotation is not feann
                    or ffi.default_factory is not None
                    or ffi.validate_default
                    or ffi.alias != fea
                    or ffi.validation_alias != feva
                    or (fplain and ffi.metadata)
                ):
                    return False, None, None, background_tasks, response, cached_raw_h
                raw_fp = fd_pre_get(fal)
                if raw_fp is not None and type(raw_fp) is not str:
                    return False, None, None, background_tasks, response, cached_raw_h

        # 5. Query pre-guards LAST: all other pre-guards have already passed, so
        # resolving query_params here cannot cause a post-access Pass-1 bailout.
        qm_bind = pos_plan.query_model_bind
        qs_binds = pos_plan.query_scalar_binds
        if qm_bind is not None:
            _q_pos, eq_spec, qm_spec = qm_bind
            req_type = type(request)
            if (
                eq_spec is not None
                and (req_type is Request or req_type is WebSocket)
                and type(req_scope := request.scope) is dict
                and type(qs_bytes := req_scope.get("query_string")) is bytes
                and not qs_bytes
                and _CAN_FAST_QUERY_PARAMS
                and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
                and QueryParams is _DEFAULT_QUERY_PARAMS
                and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
                and _STARLETTE_REQ_QP_NS.get("QueryParams") is _DEFAULT_QUERY_PARAMS
                and _STARLETTE_DS_NS.get("parse_qsl") is _DEFAULT_PARSE_QSL
                and "_query_params" not in request.__dict__
            ):
                ef = eq_spec.field
                efi = eq_spec.field_info
                eta = eq_spec.type_adapter
                if (
                    "validate" not in ef.__dict__
                    and ef.field_info is efi
                    and ef.config is eq_spec.config
                    and ef.name == eq_spec.field_name
                    and ef._type_adapter is eta
                    and efi.annotation is eq_spec.model
                    and not efi.metadata
                    and getattr(eq_spec.model, "__pydantic_core_schema__", None)
                    is eq_spec.core_schema
                ):
                    q_mode = 1
            if q_mode == 0:
                if not _can_extract_fast_query_model(qm_spec):
                    return False, None, None, background_tasks, response, cached_raw_h
                q_qp_obj = _get_query_params_obj_fast(request)
                if q_qp_obj is None:
                    return False, None, None, background_tasks, response, cached_raw_h
                q_mode = 2
        elif qs_binds:
            eq_defs = pos_plan.query_empty_defaults_binds
            req_type = type(request)
            if (
                eq_defs
                and (req_type is Request or req_type is WebSocket)
                and type(req_scope := request.scope) is dict
                and type(qs_bytes := req_scope.get("query_string")) is bytes
                and not qs_bytes
                and _CAN_FAST_QUERY_PARAMS
                and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
                and QueryParams is _DEFAULT_QUERY_PARAMS
                and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
                and _STARLETTE_REQ_QP_NS.get("QueryParams") is _DEFAULT_QUERY_PARAMS
                and _STARLETTE_DS_NS.get("parse_qsl") is _DEFAULT_PARSE_QSL
                and "_query_params" not in request.__dict__
            ):
                eq_ok = True
                for _ep, item in eq_defs:
                    ef = item.field
                    efi = item.field_info
                    if (
                        ef.field_info is not efi
                        or ef.config is not item.config
                        or ef.name != item.field_name
                        or ef._type_adapter is not item.type_adapter
                        or efi.annotation is not item.expected_annotation
                        or efi.default is not item.default
                        or efi.default_factory is not None
                        or efi.validate_default
                    ):
                        eq_ok = False
                        break
                if eq_ok:
                    q_mode = 3
            if q_mode == 0:
                if (
                    not can_direct_ta
                    or (req_type is not Request and req_type is not WebSocket)
                    or not _CAN_FAST_QUERY_PARAMS
                    or req_type.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
                ):
                    return False, None, None, background_tasks, response, cached_raw_h
                for _qp, (
                    qf,
                    qfi,
                    qcfg,
                    qname,
                    qta,
                    qval,
                    _qvpy,
                    _qal,
                    _qloc,
                    qea,
                    qeva,
                    qeann,
                    qedef,
                    _qimm,
                    qplain,
                ) in qs_binds:
                    if (
                        qf.field_info is not qfi
                        or qf._type_adapter is not qta
                        or qf.config is not qcfg
                        or qf.name != qname
                        or "validate" in qf.__dict__
                        or "validate_python" in qta.__dict__
                        or qta.validator is not qval
                        or qfi.default is not qedef
                        or qfi.annotation is not qeann
                        or qfi.default_factory is not None
                        or qfi.validate_default
                        or qfi.alias != qea
                        or qfi.validation_alias != qeva
                        or (qplain and qfi.metadata)
                    ):
                        return (
                            False,
                            None,
                            None,
                            background_tasks,
                            response,
                            cached_raw_h,
                        )
                q_qp_dict = _get_query_dict_fast(request)
                if q_qp_dict is None:
                    return False, None, None, background_tasks, response, cached_raw_h
                q_mode = 4

    # Pass 2: committed — zero bailouts possible; extract in exact canonical
    # Path -> Query -> Header -> Body order.
    args: list[Any] = [None] * pos_plan.arity
    errs: list[Any] | None = None

    if pos_plan.has_http_params:
        # 1. Path
        if raw_p0 is not _MISSING:
            p0_pos, p_spec = pos_plan.path_binds[0]
            if p_spec.is_plain_str:
                args[p0_pos] = raw_p0
            else:
                pta = p_spec.type_adapter
                try:
                    if (
                        can_direct_ta
                        and p_spec.validate_python is not None
                        and "validate_python" not in pta.__dict__
                        and pta.validator is p_spec.validator
                    ):
                        args[p0_pos] = p_spec.validate_python(
                            raw_p0, from_attributes=True
                        )
                    else:
                        args[p0_pos] = pta.validate_python(raw_p0, from_attributes=True)
                except ValidationError as exc:
                    errs = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=(p_spec.in_value, p_spec.alias),
                    )
        elif raw_path_values is not None:
            for (p_pos, p_spec), raw_p in zip(
                pos_plan.path_binds, raw_path_values, strict=True
            ):
                if p_spec.is_plain_str:
                    args[p_pos] = raw_p
                else:
                    pta = p_spec.type_adapter
                    try:
                        if (
                            can_direct_ta
                            and p_spec.validate_python is not None
                            and "validate_python" not in pta.__dict__
                            and pta.validator is p_spec.validator
                        ):
                            args[p_pos] = p_spec.validate_python(
                                raw_p, from_attributes=True
                            )
                        else:
                            args[p_pos] = pta.validate_python(
                                raw_p, from_attributes=True
                            )
                    except ValidationError as exc:
                        p_err = _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False),
                            loc_prefix=(p_spec.in_value, p_spec.alias),
                        )
                        if errs is None:
                            errs = p_err
                        else:
                            errs.extend(p_err)

        # 2. Query
        if q_mode == 1:
            assert pos_plan.query_model_bind is not None
            q_pos, eq_spec, _qm_spec = pos_plan.query_model_bind
            assert eq_spec is not None
            eta = eq_spec.type_adapter
            try:
                if (
                    eq_spec.validate_python is not None
                    and can_direct_ta
                    and "validate_python" not in eta.__dict__
                    and eta.validator is eq_spec.validator
                ):
                    args[q_pos] = eq_spec.validate_python({}, from_attributes=True)
                else:
                    args[q_pos] = eta.validate_python({}, from_attributes=True)
            except ValidationError as exc:
                q_err = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=(eq_spec.in_value,),
                )
                if errs is None:
                    errs = q_err
                else:
                    errs.extend(q_err)
        elif q_mode == 2:
            assert pos_plan.query_model_bind is not None
            assert q_qp_obj is not None
            q_pos, _eq_spec, qm_spec = pos_plan.query_model_bind
            qm_val, qm_err = _validate_fast_query_model_committed(qm_spec, q_qp_obj)
            if qm_err is None:
                args[q_pos] = qm_val
            elif errs is None:
                errs = qm_err
            else:
                errs.extend(qm_err)
        elif q_mode == 3:
            for ep, item in pos_plan.query_empty_defaults_binds:
                args[ep] = item.default
        elif q_mode == 4:
            assert q_qp_dict is not None
            qp_get = q_qp_dict.get
            for q_pos, (
                _qf,
                _qfi,
                _qcfg,
                _qname,
                _qta,
                _qval,
                qvpy,
                qal,
                qloc,
                _qea,
                _qeva,
                _qeann,
                _qedef,
                qimm,
                qplain,
            ) in pos_plan.query_scalar_binds:
                raw_q = qp_get(qal)
                if raw_q is None:
                    if qimm is not _MISSING:
                        args[q_pos] = qimm
                    else:
                        m_err = get_missing_field_error(loc=qloc)
                        if errs is None:
                            errs = [m_err]
                        else:
                            errs.append(m_err)
                elif qplain and type(raw_q) is str:
                    args[q_pos] = raw_q
                else:
                    try:
                        args[q_pos] = qvpy(raw_q, from_attributes=True)
                    except ValidationError as exc:
                        q_err = _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False),
                            loc_prefix=qloc,
                        )
                        if errs is None:
                            errs = q_err
                        else:
                            errs.extend(q_err)

        # 3. Header
        header_binds = pos_plan.header_binds
        if header_binds:
            assert cached_raw_h is not None
            for h_pos, h_spec in header_binds:
                target_b = h_spec.key_bytes
                found_h = False
                for rk, rv in cached_raw_h:
                    if rk == target_b:
                        found_h = True
                        raw_h_str = rv.decode("latin-1")
                        if h_spec.is_plain_str:
                            args[h_pos] = raw_h_str
                        else:
                            try:
                                args[h_pos] = h_spec.validate_python(
                                    raw_h_str, from_attributes=True
                                )
                            except ValidationError as exc:
                                h_err = _regenerate_error_with_loc(
                                    errors=exc.errors(include_url=False),
                                    loc_prefix=h_spec.loc,
                                )
                                if errs is None:
                                    errs = h_err
                                else:
                                    errs.extend(h_err)
                        break
                if not found_h:
                    if h_spec.is_required:
                        m_err = get_missing_field_error(loc=h_spec.loc)
                        if errs is None:
                            errs = [m_err]
                        else:
                            errs.append(m_err)
                    else:
                        args[h_pos] = h_spec.expected_default

        # 4. Cookie
        cm_bind = pos_plan.cookie_model_bind
        cs_binds = pos_plan.cookie_scalar_binds
        if cm_bind is not None:
            c_pos, cm_spec = cm_bind
            cookies_m = _get_cookies_fast(request)
            cm_val, cm_err = _validate_fast_cookie_model_committed(cm_spec, cookies_m)
            if cm_err is None:
                args[c_pos] = cm_val
            elif errs is None:
                errs = cm_err
            else:
                errs.extend(cm_err)
        elif cs_binds:
            cookies_s = _get_cookies_fast(request)
            ck_get = cookies_s.get
            for c_pos, (
                _cf,
                _cfi,
                _ccfg,
                _cname,
                _cta,
                _cval,
                cvpy,
                cal,
                cloc,
                _cea,
                _ceva,
                _ceann,
                _cedef,
                cimm,
                cplain,
            ) in cs_binds:
                raw_c = ck_get(cal)
                if raw_c is None:
                    if cimm is not _MISSING:
                        args[c_pos] = cimm
                    else:
                        m_err = get_missing_field_error(loc=cloc)
                        if errs is None:
                            errs = [m_err]
                        else:
                            errs.append(m_err)
                elif cplain and type(raw_c) is str:
                    args[c_pos] = raw_c
                else:
                    try:
                        args[c_pos] = cvpy(raw_c, from_attributes=True)
                    except ValidationError as exc:
                        c_err = _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False),
                            loc_prefix=cloc,
                        )
                        if errs is None:
                            errs = c_err
                        else:
                            errs.extend(c_err)

        # 5. Body / Form
        body_bind = pos_plan.body_bind
        mb_bind = pos_plan.multi_body_bind
        fm_bind = pos_plan.form_model_bind
        fs_binds = pos_plan.form_scalar_binds
        if body_bind is not None:
            b_pos, b_spec = body_bind
            bta = b_spec.type_adapter
            try:
                if (
                    b_spec.validate_python is not None
                    and can_direct_ta
                    and "validate_python" not in bta.__dict__
                    and bta.validator is b_spec.validator
                ):
                    args[b_pos] = b_spec.validate_python(body, from_attributes=True)
                else:
                    args[b_pos] = bta.validate_python(body, from_attributes=True)
            except ValidationError as exc:
                b_err = _regenerate_error_with_loc(
                    errors=exc.errors(include_url=False),
                    loc_prefix=("body",),
                )
                if errs is None:
                    errs = b_err
                else:
                    errs.extend(b_err)
        elif mb_bind is not None:
            mb_err = _validate_fast_multi_body_pos_committed(mb_bind[1], body, args)
            if mb_err is not None:
                if errs is None:
                    errs = mb_err
                else:
                    errs.extend(mb_err)
        elif fm_bind is not None:
            f_pos, fm_spec = fm_bind
            fm_val, fm_err = _validate_fast_form_model_committed(fm_spec, body)
            if fm_err is None:
                args[f_pos] = fm_val
            elif errs is None:
                errs = fm_err
            else:
                errs.extend(fm_err)
        elif fs_binds:
            fd_get = body._dict.get
            for f_pos, (
                _ff,
                _ffi,
                _fcfg,
                _fname,
                _fta,
                _fval,
                fvpy,
                fal,
                floc,
                _fea,
                _feva,
                _feann,
                _fedef,
                fimm,
                fplain,
            ) in fs_binds:
                raw_f = fd_get(fal)
                if raw_f is None or raw_f == "":
                    if fimm is not _MISSING:
                        args[f_pos] = fimm
                    else:
                        m_err = get_missing_field_error(loc=floc)
                        if errs is None:
                            errs = [m_err]
                        else:
                            errs.append(m_err)
                elif fplain:
                    args[f_pos] = raw_f
                else:
                    try:
                        args[f_pos] = fvpy(raw_f, from_attributes=True)
                    except ValidationError as exc:
                        f_err = _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False),
                            loc_prefix=floc,
                        )
                        if errs is None:
                            errs = f_err
                        else:
                            errs.extend(f_err)

    slot_binds = pos_plan.slot_binds
    for arg_pos, slot_idx in slot_binds:
        args[arg_pos] = slots[slot_idx]
    if has_special:
        if pos_plan.http_conn_pos >= 0:
            args[pos_plan.http_conn_pos] = request
        if pos_plan.req_pos >= 0:
            args[pos_plan.req_pos] = request
        elif pos_plan.ws_pos >= 0:
            args[pos_plan.ws_pos] = request
        if pos_plan.bg_pos >= 0:
            if background_tasks is None:
                background_tasks = _create_empty_background_tasks()
            args[pos_plan.bg_pos] = background_tasks
        if pos_plan.resp_pos >= 0:
            if response is None:
                response = _create_empty_response()
            args[pos_plan.resp_pos] = response
        if pos_plan.sec_pos >= 0:
            args[pos_plan.sec_pos] = _make_security_scopes(
                oauth_scopes, oauth_scope_str
            )
    return True, args, errs, background_tasks, response, cached_raw_h


def _compile_pos_arg_slots(
    call: Callable[..., Any],
    named_deps: tuple[tuple[str, int], ...],
    extra_param_name: str | None = None,
) -> tuple[types.CodeType, tuple[int, ...]] | None:
    if (
        type(call) is not types.FunctionType
        or "__signature__" in call.__dict__
        or "__wrapped__" in call.__dict__
    ):
        return None
    code = call.__code__
    total = len(named_deps) + (1 if extra_param_name is not None else 0)
    if (
        code.co_posonlyargcount != 0
        or code.co_kwonlyargcount != 0
        or (code.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS)) != 0
        or code.co_argcount != total
    ):
        return None
    name_to_slot: dict[str, int] = dict(named_deps)
    if extra_param_name is not None:
        if extra_param_name in name_to_slot:
            return None
        name_to_slot[extra_param_name] = -1
    if len(name_to_slot) != total:
        return None
    slots_order: list[int] = []
    for param_name in code.co_varnames[:total]:
        slot = name_to_slot.get(param_name)
        if slot is None:
            return None
        slots_order.append(slot)
    return code, tuple(slots_order)


@dataclass(frozen=True, slots=True)
class _PlanNode:
    dep: Dependant
    call: Callable[..., Any]
    call_kind: int
    cache_key: DependencyCacheKey
    write_cache: bool
    subtree_cacheable: bool
    use_function_stack: bool
    named_deps: tuple[tuple[str, int], ...]
    child_slots: tuple[int, ...]
    is_pure_dep_only: bool
    has_http_params: bool
    has_special_params: bool
    fast_step_kind: int
    call_fn: types.FunctionType | None
    expected_code: types.CodeType | None
    pos_arg_slots: tuple[int, ...]
    pos_plan: _PosCallPlan | None
    fast_single_header: _FastHeaderSpec | None
    fast_security: _FastSecuritySpec | None
    fast_oauth2_form: _FastOAuth2FormSpec | None
    path_params: list[ModelField] | None
    query_params: list[ModelField] | None
    header_params: list[ModelField] | None
    cookie_params: list[ModelField] | None
    body_params: list[ModelField] | None
    fast_path: tuple[_FastPathSpec, ...] | None
    fast_empty_query: _FastEmptyQuerySpec | None
    fast_query: _FastQuerySpec | None
    fast_headers: _FastHeadersSpec | None
    fast_cookies: _FastCookieSpec | None
    fast_single_body: _FastSingleBodySpec | None
    fast_multi_body: _FastMultiBodySpec | None
    fast_form: _FastFormSpec | None
    http_connection_param_name: str | None
    request_param_name: str | None
    websocket_param_name: str | None
    background_tasks_param_name: str | None
    response_param_name: str | None
    security_scopes_param_name: str | None
    oauth_scopes: tuple[str, ...]
    oauth_scope_str: str
    ancestor_path: tuple[_AncestorFrame, ...]


@dataclass(frozen=True, slots=True)
class _RootPlan:
    named_deps: tuple[tuple[str, int], ...]
    is_pure_dep_only: bool
    has_http_params: bool
    has_special_params: bool
    pos_arg_slots: tuple[int, ...]
    pos_plan: _PosCallPlan | None
    root_pos_kind: int
    path_params: list[ModelField] | None
    query_params: list[ModelField] | None
    header_params: list[ModelField] | None
    cookie_params: list[ModelField] | None
    body_params: list[ModelField] | None
    fast_path: tuple[_FastPathSpec, ...] | None
    fast_empty_query: _FastEmptyQuerySpec | None
    fast_query: _FastQuerySpec | None
    fast_headers: _FastHeadersSpec | None
    fast_cookies: _FastCookieSpec | None
    fast_single_body: _FastSingleBodySpec | None
    fast_multi_body: _FastMultiBodySpec | None
    fast_form: _FastFormSpec | None
    http_connection_param_name: str | None
    request_param_name: str | None
    websocket_param_name: str | None
    background_tasks_param_name: str | None
    response_param_name: str | None
    security_scopes_param_name: str | None
    oauth_scopes: tuple[str, ...]
    oauth_scope_str: str


def _overrides_disjoint(
    overrides: dict[Any, Any],
    step_calls: tuple[Callable[..., Any], ...],
) -> bool:
    try:
        for call in step_calls:
            if call in overrides:
                return False
        return True
    except Exception:
        return False


_OVR_DISJOINT: Any = object()


@dataclass(frozen=True, slots=True)
class _Compiled0ArgOverridePlan:
    step_overrides: tuple[Callable[..., Any] | None, ...]
    step_kinds: tuple[int, ...]
    active_mask: tuple[bool, ...]
    observed_items: tuple[tuple[Callable[..., Any], Any], ...]
    ovr_checks: tuple[tuple[types.FunctionType, types.CodeType, int], ...]
    has_step_path: bool


def _resolve_compiled_plan_0arg_overrides(
    overrides: dict[Any, Any],
    plan: "_CompiledSolvePlan",
) -> Any:
    step_calls = plan.hashable_step_calls
    if step_calls is None:
        return None
    try:
        has_match = False
        for call in step_calls:
            if call in overrides:
                has_match = True
                break
        if not has_match:
            return _OVR_DISJOINT
        if not _can_use_dep_analysis_cache():
            return None
        steps = plan.steps
        n_steps = len(steps)
        needed = [False] * n_steps
        step_ovrs: list[Callable[..., Any] | None] = [None] * n_steps
        step_kinds: list[int] = [0] * n_steps
        obs_seen: dict[int, tuple[Callable[..., Any], Any]] = {}
        ovr_checks_seen: dict[int, tuple[types.FunctionType, types.CodeType, int]] = {}
        has_step_path = False
        any_matched = False
        visited = [False] * n_steps
        last_emitted = -1
        dfs_stack: list[tuple[int, bool]] = [
            (s, False) for s in reversed(plan.root_dep_slots)
        ]
        while dfs_stack:
            slot_i, expanded = dfs_stack.pop()
            if expanded:
                if slot_i <= last_emitted:
                    return None
                last_emitted = slot_i
                needed[slot_i] = True
                continue
            if visited[slot_i]:
                continue
            visited[slot_i] = True
            st = steps[slot_i]
            st_call = st.call
            ovr = overrides.get(st_call, _MISSING)
            if ovr is _MISSING:
                obs_seen[id(st_call)] = (st_call, _MISSING)
                dfs_stack.append((slot_i, True))
                for c_slot in reversed(st.child_slots):
                    if not visited[c_slot]:
                        dfs_stack.append((c_slot, False))
                continue
            if type(ovr) is not types.FunctionType:
                return None
            ovr_code = ovr.__code__
            if (
                ovr_code.co_argcount != 0
                or ovr_code.co_kwonlyargcount != 0
                or (ovr_code.co_flags & 0x0C)
            ):
                return None
            ovr_dict = ovr.__dict__
            if ovr_dict and ("__signature__" in ovr_dict or "__wrapped__" in ovr_dict):
                return None
            if st.dep.path is not None:
                has_step_path = True
                if not (
                    _CAN_SKIP_GET_PATH_PARAM_NAMES
                    and get_path_param_names is _DEFAULT_GET_PATH_PARAM_NAMES
                ):
                    return None
            ovr_kind = _dep_models._classify_plain_fn_call_kind(ovr)
            if ovr_kind is None:
                return None
            if ovr_kind == _CALL_ASYNC_GEN:
                if not (
                    _dep_models._CAN_SKIP_ASYNC_CM_WRAP
                    and _asynccontextmanager_with_shielded_exit
                    is _DEFAULT_SHIELDED_EXIT
                    and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                    and _dep_models.asynccontextmanager
                    is _dep_models._DEFAULT_ASYNCCONTEXTMANAGER
                ):
                    return None
            elif ovr_kind == _CALL_GEN:
                if not (
                    contextmanager is _DEFAULT_CONTEXTMANAGER
                    and _dep_models.contextmanager is _DEFAULT_CONTEXTMANAGER
                ):
                    return None
            if slot_i <= last_emitted:
                return None
            last_emitted = slot_i
            needed[slot_i] = True
            step_ovrs[slot_i] = ovr
            step_kinds[slot_i] = ovr_kind
            obs_seen[id(st_call)] = (st_call, ovr)
            ovr_checks_seen[id(ovr)] = (ovr, ovr_code, ovr_kind)
            any_matched = True
        if not any_matched:
            return _OVR_DISJOINT
        return _Compiled0ArgOverridePlan(
            step_overrides=tuple(step_ovrs),
            step_kinds=tuple(step_kinds),
            active_mask=tuple(needed),
            observed_items=tuple(obs_seen.values()),
            ovr_checks=tuple(ovr_checks_seen.values()),
            has_step_path=has_step_path,
        )
    except Exception:
        return None


def _can_use_compiled_plan_overrides(
    overrides: dict[Any, Any],
    plan: "_CompiledSolvePlan",
) -> bool:
    return _resolve_compiled_plan_0arg_overrides(overrides, plan) is not None


def _overlay_matches_overrides(
    overrides: dict[Any, Any],
    ovr_overlay: _Compiled0ArgOverridePlan,
) -> bool:
    try:
        for call, expected in ovr_overlay.observed_items:
            if overrides.get(call, _MISSING) is not expected:
                return False
        for fn, exp_code, exp_kind in ovr_overlay.ovr_checks:
            if fn.__code__ is not exp_code:
                return False
            d = fn.__dict__
            if d and ("__signature__" in d or "__wrapped__" in d):
                return False
            if _dep_models._classify_plain_fn_call_kind(fn) != exp_kind:
                return False
        if not _can_use_dep_analysis_cache():
            return False
        if ovr_overlay.has_step_path and not (
            _CAN_SKIP_GET_PATH_PARAM_NAMES
            and get_path_param_names is _DEFAULT_GET_PATH_PARAM_NAMES
        ):
            return False
        return True
    except Exception:
        return False


def _build_bailout_dep_cache(
    steps: tuple[_PlanNode, ...],
    slots: list[Any],
    count: int,
    active_mask: tuple[bool, ...] | None,
) -> dict[DependencyCacheKey, Any]:
    cache: dict[DependencyCacheKey, Any] = {}
    for i in range(count):
        if steps[i].write_cache and (active_mask is None or active_mask[i]):
            try:
                cache[steps[i].cache_key] = slots[i]
            except Exception:
                continue
    return cache


def _build_bailout_overlay_state(
    steps: tuple[_PlanNode, ...],
    count: int,
    ovr_overlay: _Compiled0ArgOverridePlan,
    uses_scopes_cache: _UsesScopesCache | None,
) -> tuple[dict[Any, Any], dict[Any, Any] | None, set[Any]]:
    init_observed: dict[Any, Any] = {}
    init_observed_matched: dict[Any, Any] | None = None
    init_ovr_verified: set[Any] = set()
    active_mask = ovr_overlay.active_mask
    step_ovrs = ovr_overlay.step_overrides
    for i in range(count):
        if not active_mask[i]:
            continue
        st = steps[i]
        st_call = st.call
        st_ovr = step_ovrs[i]
        try:
            init_observed[st_call] = st_ovr if st_ovr is not None else _MISSING
            if st_ovr is not None:
                if init_observed_matched is None:
                    init_observed_matched = {st_call: st_ovr}
                else:
                    init_observed_matched[st_call] = st_ovr
            if st.write_cache and st.subtree_cacheable:
                ck = st.cache_key
                st_rt = _get_dependant_runtime_cache(
                    dependant=st.dep,
                    uses_scopes_cache=uses_scopes_cache,
                )
                st_scopes = st_rt.oauth_scopes
                v_key: Any = (ck, st_scopes) if (st_scopes and not ck[1]) else ck
                init_ovr_verified.add(v_key)
        except Exception:
            continue
    return init_observed, init_observed_matched, init_ovr_verified


@dataclass(frozen=True, slots=True)
class _CompiledSolvePlan:
    plan_version: int
    steps: tuple[_PlanNode, ...]
    root: _RootPlan
    root_dep_slots: tuple[int, ...]
    untracked_lists: tuple[tuple[list[Any], tuple[Any, ...]], ...]
    is_empty: bool
    is_sync_only: bool
    needs_request: bool
    exposes_connection_to_user: bool
    has_function_gen: bool
    has_request_gen: bool
    hashable_step_calls: tuple[Callable[..., Any], ...] | None


_UNCOMPILABLE_PLAN = object()


def _arm_or_record_dependant_lists(
    dep: Dependant,
    untracked_lists: list[tuple[list[Any], tuple[Any, ...]]],
    seen_list_ids: set[int],
) -> None:
    for lst in (
        dep.dependencies,
        dep.path_params,
        dep.query_params,
        dep.header_params,
        dep.cookie_params,
        dep.body_params,
        dep.own_oauth_scopes,
        dep.parent_oauth_scopes,
    ):
        if lst is None:
            continue
        lst_id = id(lst)
        if lst_id in seen_list_ids:
            continue
        seen_list_ids.add(lst_id)
        if type(lst) is _ScopeTrackedList:
            lst._plan_armed = True
        else:
            untracked_lists.append((lst, tuple(lst)))


def _arm_subtree_lists(
    root: Dependant,
    untracked_lists: list[tuple[list[Any], tuple[Any, ...]]],
    seen_list_ids: set[int],
    uses_scopes_cache: _UsesScopesCache | None,
) -> bool:
    stack: list[Dependant] = [root]
    visited_dep_ids: set[int] = set()
    while stack:
        dep = stack.pop()
        dep_id = id(dep)
        if dep_id in visited_dep_ids:
            continue
        visited_dep_ids.add(dep_id)
        if type(dep).__setattr__ is not Dependant.__setattr__:
            return False
        if dep is not root and not dep.use_cache:
            return False
        if dep._runtime_cache is None:
            _get_dependant_runtime_cache(
                dependant=dep,
                uses_scopes_cache=uses_scopes_cache,
            )
        _arm_or_record_dependant_lists(dep, untracked_lists, seen_list_ids)
        stack.extend(dep.dependencies)
    return True


def _plan_is_valid(plan: _CompiledSolvePlan) -> bool:
    if plan.plan_version != _dep_models._DEPENDANT_PLAN_VERSION:
        return False
    if plan.untracked_lists:
        for lst, snap in plan.untracked_lists:
            if len(lst) != len(snap) or any(
                cur is not prev for cur, prev in zip(lst, snap, strict=True)
            ):
                return False
    return True


def _compile_plan_visit_children(
    parent_dep: Dependant,
    ancestors: tuple[_AncestorFrame, ...],
    *,
    uses_scopes_cache: _UsesScopesCache | None,
    steps: list[_PlanNode],
    key_to_slot: dict[DependencyCacheKey, int],
    slot_has_uncached_descendant: list[bool],
    untracked_lists: list[tuple[list[Any], tuple[Any, ...]]],
    seen_list_ids: set[int],
    active_call_ids: set[int],
    active_dep_ids: set[int],
) -> tuple[tuple[tuple[str, int], ...], tuple[int, ...], bool] | None:
    named_deps: list[tuple[str, int]] = []
    child_slots: list[int] = []
    any_uncached = False
    for idx, sub_dep in enumerate(parent_dep.dependencies):
        if type(sub_dep).__setattr__ is not Dependant.__setattr__:
            return None
        sub_rt = _get_dependant_runtime_cache(
            dependant=sub_dep,
            uses_scopes_cache=uses_scopes_cache,
        )
        _arm_or_record_dependant_lists(sub_dep, untracked_lists, seen_list_ids)
        call = sub_dep.call
        if call is None or sub_dep.concurrency is not None:
            return None
        call_id = id(call)
        sub_dep_id = id(sub_dep)
        if call_id in active_call_ids or sub_dep_id in active_dep_ids:
            return None
        ck = sub_rt.cache_key
        try:
            existing_slot = key_to_slot.get(ck)
        except TypeError:
            return None
        if existing_slot is not None and sub_dep.use_cache:
            if slot_has_uncached_descendant[existing_slot]:
                return None
            if sub_dep.dependencies and not _arm_subtree_lists(
                sub_dep, untracked_lists, seen_list_ids, uses_scopes_cache
            ):
                return None
            child_slots.append(existing_slot)
            if sub_dep.name is not None:
                named_deps.append((sub_dep.name, existing_slot))
            continue
        frame: _AncestorFrame = (
            None if not ancestors else parent_dep,
            idx,
            tuple(named_deps),
        )
        child_ancestors = (*ancestors, frame)
        active_call_ids.add(call_id)
        active_dep_ids.add(sub_dep_id)
        try:
            sub_result = _compile_plan_visit_children(
                sub_dep,
                child_ancestors,
                uses_scopes_cache=uses_scopes_cache,
                steps=steps,
                key_to_slot=key_to_slot,
                slot_has_uncached_descendant=slot_has_uncached_descendant,
                untracked_lists=untracked_lists,
                seen_list_ids=seen_list_ids,
                active_call_ids=active_call_ids,
                active_dep_ids=active_dep_ids,
            )
        finally:
            active_call_ids.remove(call_id)
            active_dep_ids.remove(sub_dep_id)
        if sub_result is None:
            return None
        sub_named, sub_child_slots, sub_has_uncached = sub_result
        if existing_slot is None and ck in key_to_slot:
            return None
        slot_idx = len(steps)
        write_cache = existing_slot is None
        if write_cache:
            key_to_slot[ck] = slot_idx
        slot_has_uncached_descendant.append(sub_has_uncached)
        if not sub_dep.use_cache or sub_has_uncached:
            any_uncached = True
        path_p = sub_dep.path_params or None
        query_p = sub_dep.query_params or None
        header_p = sub_dep.header_params or None
        cookie_p = sub_dep.cookie_params or None
        body_p = sub_dep.body_params or None
        http_nm = sub_dep.http_connection_param_name or None
        req_nm = sub_dep.request_param_name or None
        ws_nm = sub_dep.websocket_param_name or None
        bg_nm = sub_dep.background_tasks_param_name or None
        resp_nm = sub_dep.response_param_name or None
        sec_nm = sub_dep.security_scopes_param_name or None
        has_http_params = bool(path_p or query_p or header_p or cookie_p or body_p)
        has_special_params = bool(
            http_nm or req_nm or ws_nm or bg_nm or resp_nm or sec_nm
        )
        has_other_params = bool(
            has_http_params or req_nm or ws_nm or bg_nm or resp_nm or sec_nm
        )
        is_pure = not (has_http_params or has_special_params)
        fast_sec = _compile_fast_security(
            call=call,
            call_kind=sub_rt.call_kind,
            has_sub_deps=bool(sub_named or sub_dep.dependencies),
            has_other_params=has_other_params,
            http_connection_param_name=http_nm,
        )
        fast_path = _compile_fast_path(path_p)
        fast_empty_query = _compile_fast_empty_query(query_p)
        fast_query = _compile_fast_query(query_p)
        fast_headers = _compile_fast_headers(header_p)
        fast_cookies = _compile_fast_cookies(cookie_p)
        fast_single_body = _compile_fast_single_body(body_p)
        fast_multi_body = _compile_fast_multi_body(body_p)
        fast_form = _compile_fast_form(body_p)
        fast_oauth2_form = _compile_fast_oauth2_form(
            call=call,
            has_sub_deps=bool(sub_named or sub_dep.dependencies),
            has_other_params=bool(
                has_special_params or path_p or query_p or header_p or cookie_p
            ),
            fast_form=fast_form,
        )
        fast_step_kind = _STEP_GENERAL
        call_fn: types.FunctionType | None = None
        expected_code: types.CodeType | None = None
        pos_arg_slots: tuple[int, ...] = ()
        step_pos_plan: _PosCallPlan | None = None
        fast_single_header: _FastHeaderSpec | None = None
        if fast_sec is not None:
            fast_step_kind = _STEP_FAST_SEC
        elif fast_oauth2_form is not None:
            fast_step_kind = _STEP_FAST_OAUTH2_FORM
        elif sub_rt.call_kind == _CALL_CORO or sub_rt.call_kind == _CALL_ASYNC_GEN:
            if is_pure:
                compiled_pos = _compile_pos_arg_slots(call, sub_named)
                if compiled_pos is not None:
                    assert isinstance(call, types.FunctionType)
                    call_fn = call
                    expected_code, pos_arg_slots = compiled_pos
                    fast_step_kind = _STEP_PURE_POS
            elif (
                not has_http_params
                and sec_nm is not None
                and not (http_nm or req_nm or ws_nm or bg_nm or resp_nm)
            ):
                compiled_pos = _compile_pos_arg_slots(call, sub_named, sec_nm)
                if compiled_pos is not None:
                    assert isinstance(call, types.FunctionType)
                    call_fn = call
                    expected_code, pos_arg_slots = compiled_pos
                    fast_step_kind = _STEP_SEC_SCOPES_POS
            elif (
                not has_special_params
                and header_p is not None
                and not (path_p or query_p or cookie_p or body_p)
                and isinstance(fast_headers, tuple)
                and len(fast_headers) == 1
            ):
                h_spec0 = fast_headers[0]
                compiled_pos = _compile_pos_arg_slots(
                    call, sub_named, h_spec0.field_name
                )
                if compiled_pos is not None:
                    assert isinstance(call, types.FunctionType)
                    call_fn = call
                    expected_code, pos_arg_slots = compiled_pos
                    fast_single_header = h_spec0
                    fast_step_kind = _STEP_SINGLE_HEADER_POS
            elif (
                sec_nm is not None
                and not (http_nm or req_nm or ws_nm or bg_nm or resp_nm)
                and header_p is not None
                and not (path_p or query_p or cookie_p or body_p)
                and isinstance(fast_headers, tuple)
                and len(fast_headers) == 1
                and type(call) is types.FunctionType
                and "__signature__" not in call.__dict__
                and "__wrapped__" not in call.__dict__
            ):
                h_spec0 = fast_headers[0]
                code_sh = call.__code__
                total_sh = len(sub_named) + 2
                if (
                    code_sh.co_posonlyargcount == 0
                    and code_sh.co_kwonlyargcount == 0
                    and (
                        code_sh.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS)
                    )
                    == 0
                    and code_sh.co_argcount == total_sh
                ):
                    nm_to_s: dict[str, int] = dict(sub_named)
                    if (
                        sec_nm not in nm_to_s
                        and h_spec0.field_name not in nm_to_s
                        and sec_nm != h_spec0.field_name
                    ):
                        nm_to_s[sec_nm] = -1
                        nm_to_s[h_spec0.field_name] = -2
                        if len(nm_to_s) == total_sh:
                            sh_order: list[int] = []
                            sh_ok = True
                            for pn in code_sh.co_varnames[:total_sh]:
                                sv = nm_to_s.get(pn)
                                if sv is None:
                                    sh_ok = False
                                    break
                                sh_order.append(sv)
                            if sh_ok:
                                call_fn = call
                                expected_code = code_sh
                                pos_arg_slots = tuple(sh_order)
                                fast_single_header = h_spec0
                                fast_step_kind = _STEP_SEC_HEADER_POS
            else:
                step_pos_plan = _compile_pos_call_plan(
                    call=call,
                    named_deps=sub_named,
                    path_params=path_p,
                    query_params=query_p,
                    header_params=header_p,
                    cookie_params=cookie_p,
                    body_params=body_p,
                    fast_path=fast_path,
                    fast_empty_query=fast_empty_query,
                    fast_query=fast_query,
                    fast_headers=fast_headers,
                    fast_cookies=fast_cookies,
                    fast_single_body=fast_single_body,
                    fast_multi_body=fast_multi_body,
                    fast_form=fast_form,
                    http_connection_param_name=http_nm,
                    request_param_name=req_nm,
                    websocket_param_name=ws_nm,
                    background_tasks_param_name=bg_nm,
                    response_param_name=resp_nm,
                    security_scopes_param_name=sec_nm,
                )
                if step_pos_plan is not None:
                    call_fn = step_pos_plan.call_fn
                    expected_code = step_pos_plan.expected_code
                    fast_step_kind = _STEP_COMPILED_POS
        step_scopes = sub_rt.oauth_scopes if sec_nm else ()
        steps.append(
            _PlanNode(
                dep=sub_dep,
                call=call,
                call_kind=sub_rt.call_kind,
                cache_key=ck,
                write_cache=write_cache,
                subtree_cacheable=(sub_dep.use_cache and not sub_has_uncached),
                use_function_stack=(sub_dep.scope == "function"),
                named_deps=sub_named,
                child_slots=sub_child_slots,
                is_pure_dep_only=is_pure,
                has_http_params=has_http_params,
                has_special_params=has_special_params,
                fast_step_kind=fast_step_kind,
                call_fn=call_fn,
                expected_code=expected_code,
                pos_arg_slots=pos_arg_slots,
                pos_plan=step_pos_plan,
                fast_single_header=fast_single_header,
                fast_security=fast_sec,
                fast_oauth2_form=fast_oauth2_form,
                path_params=path_p,
                query_params=query_p,
                header_params=header_p,
                cookie_params=cookie_p,
                body_params=body_p,
                fast_path=fast_path,
                fast_empty_query=fast_empty_query,
                fast_query=fast_query,
                fast_headers=fast_headers,
                fast_cookies=fast_cookies,
                fast_single_body=fast_single_body,
                fast_multi_body=fast_multi_body,
                fast_form=fast_form,
                http_connection_param_name=http_nm,
                request_param_name=req_nm,
                websocket_param_name=ws_nm,
                background_tasks_param_name=bg_nm,
                response_param_name=resp_nm,
                security_scopes_param_name=sec_nm,
                oauth_scopes=step_scopes,
                oauth_scope_str=" ".join(step_scopes) if step_scopes else "",
                ancestor_path=child_ancestors,
            )
        )
        child_slots.append(slot_idx)
        if sub_dep.name is not None:
            named_deps.append((sub_dep.name, slot_idx))
    return tuple(named_deps), tuple(child_slots), any_uncached


def _compile_solve_plan(
    root_dependant: Dependant,
    uses_scopes_cache: _UsesScopesCache | None,
) -> _CompiledSolvePlan | None:
    if type(root_dependant).__setattr__ is not Dependant.__setattr__:
        return None
    steps: list[_PlanNode] = []
    key_to_slot: dict[DependencyCacheKey, int] = {}
    slot_has_uncached_descendant: list[bool] = []
    untracked_lists: list[tuple[list[Any], tuple[Any, ...]]] = []
    seen_list_ids: set[int] = set()
    active_call_ids: set[int] = set()
    active_dep_ids: set[int] = {id(root_dependant)}

    if root_dependant._runtime_cache is None:
        _get_dependant_runtime_cache(
            dependant=root_dependant,
            uses_scopes_cache=uses_scopes_cache,
        )
    _arm_or_record_dependant_lists(root_dependant, untracked_lists, seen_list_ids)
    start_version = _dep_models._DEPENDANT_PLAN_VERSION
    if root_dependant.call is not None:
        active_call_ids.add(id(root_dependant.call))

    root_result = _compile_plan_visit_children(
        root_dependant,
        (),
        uses_scopes_cache=uses_scopes_cache,
        steps=steps,
        key_to_slot=key_to_slot,
        slot_has_uncached_descendant=slot_has_uncached_descendant,
        untracked_lists=untracked_lists,
        seen_list_ids=seen_list_ids,
        active_call_ids=active_call_ids,
        active_dep_ids=active_dep_ids,
    )
    if root_result is None:
        return None
    root_named, root_dep_slots, _ = root_result
    root_sec_nm = root_dependant.security_scopes_param_name or None
    root_oauth_scopes: tuple[str, ...] = (
        _get_dependant_runtime_cache(
            dependant=root_dependant,
            uses_scopes_cache=uses_scopes_cache,
        ).oauth_scopes
        if root_sec_nm
        else ()
    )
    r_path = root_dependant.path_params or None
    r_query = root_dependant.query_params or None
    r_header = root_dependant.header_params or None
    r_cookie = root_dependant.cookie_params or None
    r_body = root_dependant.body_params or None
    r_http = root_dependant.http_connection_param_name or None
    r_req = root_dependant.request_param_name or None
    r_ws = root_dependant.websocket_param_name or None
    r_bg = root_dependant.background_tasks_param_name or None
    r_resp = root_dependant.response_param_name or None
    r_fast_path = _compile_fast_path(r_path)
    r_fast_empty_query = _compile_fast_empty_query(r_query)
    r_fast_query = _compile_fast_query(r_query)
    r_fast_headers = _compile_fast_headers(r_header)
    r_fast_cookies = _compile_fast_cookies(r_cookie)
    r_fast_single_body = _compile_fast_single_body(r_body)
    r_fast_multi_body = _compile_fast_multi_body(r_body)
    r_fast_form = _compile_fast_form(r_body)
    if _dep_models._DEPENDANT_PLAN_VERSION != start_version:
        return None
    root_has_http_params = bool(r_path or r_query or r_header or r_cookie or r_body)
    root_has_special_params = bool(
        r_http or r_req or r_ws or r_bg or r_resp or root_sec_nm
    )
    root_has_non_dep_input = root_has_http_params or root_has_special_params
    steps_tuple = tuple(steps)
    is_empty = not steps_tuple and not root_has_non_dep_input
    is_sync_only = all(
        step.fast_security is not None or step.fast_oauth2_form is not None
        for step in steps_tuple
    ) and (
        r_body is None
        or r_fast_single_body is not None
        or r_fast_multi_body is not None
        or r_fast_form is not None
    )
    exposes_connection_to_user = bool(
        r_http
        or r_req
        or r_ws
        or any(
            step.fast_security is None
            and step.fast_oauth2_form is None
            and (
                step.http_connection_param_name is not None
                or step.request_param_name is not None
                or step.websocket_param_name is not None
            )
            for step in steps_tuple
        )
    )
    needs_request = bool(
        steps_tuple or root_has_http_params or exposes_connection_to_user
    )
    has_function_gen = any(
        step.use_function_stack
        and (step.call_kind == _CALL_GEN or step.call_kind == _CALL_ASYNC_GEN)
        for step in steps_tuple
    )
    has_request_gen = any(
        not step.use_function_stack
        and (step.call_kind == _CALL_GEN or step.call_kind == _CALL_ASYNC_GEN)
        for step in steps_tuple
    )
    root_pos_plan = _compile_pos_call_plan(
        call=root_dependant.call,
        named_deps=root_named,
        path_params=r_path,
        query_params=r_query,
        header_params=r_header,
        cookie_params=r_cookie,
        body_params=r_body,
        fast_path=r_fast_path,
        fast_empty_query=r_fast_empty_query,
        fast_query=r_fast_query,
        fast_headers=r_fast_headers,
        fast_cookies=r_fast_cookies,
        fast_single_body=r_fast_single_body,
        fast_multi_body=r_fast_multi_body,
        fast_form=r_fast_form,
        http_connection_param_name=r_http,
        request_param_name=r_req,
        websocket_param_name=r_ws,
        background_tasks_param_name=r_bg,
        response_param_name=r_resp,
        security_scopes_param_name=root_sec_nm,
    )
    root_pos_arg_slots: tuple[int, ...] = ()
    root_pos_kind = _ROOT_POS_GENERAL
    if root_pos_plan is not None:
        if not root_has_non_dep_input:
            ordered_slots = [0] * root_pos_plan.arity
            for arg_pos, slot_idx in root_pos_plan.slot_binds:
                ordered_slots[arg_pos] = slot_idx
            root_pos_arg_slots = tuple(ordered_slots)
        elif not root_pos_plan.has_special_params:
            if (
                len(root_pos_plan.path_binds) == 1
                and root_pos_plan.query_model_bind is None
                and not root_pos_plan.query_scalar_binds
                and not root_pos_plan.header_binds
                and root_pos_plan.cookie_model_bind is None
                and not root_pos_plan.cookie_scalar_binds
                and root_pos_plan.body_bind is None
                and root_pos_plan.multi_body_bind is None
                and root_pos_plan.form_model_bind is None
                and not root_pos_plan.form_scalar_binds
            ):
                ordered_slots = [-1] * root_pos_plan.arity
                for arg_pos, slot_idx in root_pos_plan.slot_binds:
                    ordered_slots[arg_pos] = slot_idx
                root_pos_arg_slots = tuple(ordered_slots)
                root_pos_kind = _ROOT_POS_SINGLE_PATH
            elif (
                root_pos_plan.body_bind is not None
                and not root_pos_plan.path_binds
                and root_pos_plan.query_model_bind is None
                and not root_pos_plan.query_scalar_binds
                and not root_pos_plan.header_binds
                and root_pos_plan.cookie_model_bind is None
                and not root_pos_plan.cookie_scalar_binds
                and root_pos_plan.multi_body_bind is None
                and root_pos_plan.form_model_bind is None
                and not root_pos_plan.form_scalar_binds
            ):
                ordered_slots = [-1] * root_pos_plan.arity
                for arg_pos, slot_idx in root_pos_plan.slot_binds:
                    ordered_slots[arg_pos] = slot_idx
                root_pos_arg_slots = tuple(ordered_slots)
                root_pos_kind = _ROOT_POS_SINGLE_BODY
            elif (
                root_pos_plan.multi_body_bind is not None
                and not root_pos_plan.path_binds
                and root_pos_plan.query_model_bind is None
                and not root_pos_plan.query_scalar_binds
                and not root_pos_plan.header_binds
                and root_pos_plan.cookie_model_bind is None
                and not root_pos_plan.cookie_scalar_binds
                and root_pos_plan.body_bind is None
                and root_pos_plan.form_model_bind is None
                and not root_pos_plan.form_scalar_binds
            ):
                root_pos_kind = _ROOT_POS_MULTI_BODY
        elif (
            not root_has_http_params
            and root_pos_plan.http_conn_pos < 0
            and root_pos_plan.req_pos < 0
            and root_pos_plan.ws_pos < 0
        ):
            root_pos_kind = _ROOT_POS_SPECIAL_ONLY
    root_plan = _RootPlan(
        named_deps=root_named,
        is_pure_dep_only=not root_has_non_dep_input,
        has_http_params=root_has_http_params,
        has_special_params=root_has_special_params,
        pos_arg_slots=root_pos_arg_slots,
        pos_plan=root_pos_plan,
        root_pos_kind=root_pos_kind,
        path_params=r_path,
        query_params=r_query,
        header_params=r_header,
        cookie_params=r_cookie,
        body_params=r_body,
        fast_path=r_fast_path,
        fast_empty_query=r_fast_empty_query,
        fast_query=r_fast_query,
        fast_headers=r_fast_headers,
        fast_cookies=r_fast_cookies,
        fast_single_body=r_fast_single_body,
        fast_multi_body=r_fast_multi_body,
        fast_form=r_fast_form,
        http_connection_param_name=r_http,
        request_param_name=r_req,
        websocket_param_name=r_ws,
        background_tasks_param_name=r_bg,
        response_param_name=r_resp,
        security_scopes_param_name=root_sec_nm,
        oauth_scopes=root_oauth_scopes,
        oauth_scope_str=" ".join(root_oauth_scopes) if root_oauth_scopes else "",
    )
    hashable_calls_list: list[Callable[..., Any]] = []
    seen_step_call_ids: set[int] = set()
    all_calls_hashable = True
    for st in steps_tuple:
        st_call = st.call
        st_call_id = id(st_call)
        if st_call_id not in seen_step_call_ids:
            try:
                hash(st_call)
            except Exception:
                all_calls_hashable = False
                break
            seen_step_call_ids.add(st_call_id)
            hashable_calls_list.append(st_call)
    hashable_step_calls: tuple[Callable[..., Any], ...] | None = (
        tuple(hashable_calls_list) if all_calls_hashable else None
    )
    return _CompiledSolvePlan(
        plan_version=start_version,
        steps=steps_tuple,
        root=root_plan,
        root_dep_slots=root_dep_slots,
        untracked_lists=tuple(untracked_lists),
        is_empty=is_empty,
        is_sync_only=is_sync_only,
        needs_request=needs_request,
        exposes_connection_to_user=exposes_connection_to_user,
        has_function_gen=has_function_gen,
        has_request_gen=has_request_gen,
        hashable_step_calls=hashable_step_calls,
    )


async def _resume_from_plan_bailout(
    *,
    root_dependant: Dependant,
    request: Request | WebSocket,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    dependency_overrides_provider: Any | None,
    dependency_cache: dict[DependencyCacheKey, Any],
    request_astack: AsyncExitStack,
    function_astack: AsyncExitStack,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    slots: list[Any],
    step: _PlanNode,
    step_failed_errors: list[Any] | None,
    step_succeeded_val: Any,
    init_observed: dict[Any, Any] | None = None,
    init_observed_matched: dict[Any, Any] | None = None,
    init_ovr_verified: set[Any] | None = None,
) -> SolvedDependency:
    ancestor_path = step.ancestor_path
    overrides = (
        dependency_overrides_provider.dependency_overrides
        if dependency_overrides_provider
        else None
    )
    active_stack: list[Callable[..., Any]] = [
        anc.call
        for anc, _, _ in ancestor_path[1:]
        if anc is not None and anc.call is not None
    ]
    active_ids: set[int] = {id(c) for c in active_stack}
    skip_keys_init: set[DependencyCacheKey] | None = (
        set(dependency_cache)
        if step_failed_errors is None and dependency_cache and init_observed is None
        else None
    )
    solve_state: list[Any] = [
        skip_keys_init,
        init_observed,
        init_ovr_verified,
        None,
        True,
        active_stack if active_stack else None,
        active_ids if active_ids else None,
        init_observed_matched,
        None,
        overrides,
    ]
    child_dep = step.dep
    child_errors = step_failed_errors
    child_val = step_succeeded_val

    for frame_idx in range(len(ancestor_path) - 1, -1, -1):
        parent_dep_opt, child_idx, completed_named = ancestor_path[frame_idx]
        parent_dep = root_dependant if parent_dep_opt is None else parent_dep_opt
        init_values: dict[str, Any] | None = (
            {nm: slots[si] for nm, si in completed_named} if completed_named else None
        )
        init_errors: list[Any] | None = None
        if child_errors is not None:
            init_errors = list(child_errors)
        elif child_dep.name is not None:
            if init_values is None:
                init_values = {child_dep.name: child_val}
            else:
                init_values[child_dep.name] = child_val

        (
            parent_values,
            parent_errors,
            background_tasks,
            response,
            _,
        ) = await _solve_dependant(
            request=request,
            dependant=parent_dep,
            body=body,
            background_tasks=background_tasks,
            response=response,
            overrides=solve_state[9],
            dependency_overrides_provider=dependency_overrides_provider,
            dependency_cache=dependency_cache,
            request_astack=request_astack,
            function_astack=function_astack,
            embed_body_fields=embed_body_fields,
            uses_scopes_cache=uses_scopes_cache,
            solve_state=solve_state,
            _start_dep_index=child_idx + 1,
            _initial_values=init_values,
            _initial_errors=init_errors,
            _initial_subtree_cacheable=False,
        )

        if frame_idx == 0:
            return SolvedDependency(
                values=parent_values if parent_values is not None else {},
                errors=parent_errors if parent_errors is not None else [],
                background_tasks=background_tasks,
                response=response,
                dependency_cache=dependency_cache,
            )

        if active_stack:
            popped = active_stack.pop()
            active_ids.discard(id(popped))
            if not active_stack:
                solve_state[5] = None
                solve_state[6] = None

        if parent_errors:
            child_dep = parent_dep
            child_errors = parent_errors
            child_val = None
            continue

        parent_call = parent_dep.call
        assert parent_call is not None
        parent_rt = _get_dependant_runtime_cache(
            dependant=parent_dep,
            uses_scopes_cache=uses_scopes_cache,
        )
        parent_ck = parent_rt.cache_key
        if parent_dep.use_cache and parent_ck in dependency_cache:
            solved = dependency_cache[parent_ck]
        elif parent_rt.call_kind == _CALL_CORO:
            solve_state[4] = True
            if parent_dep.concurrency is None:
                solved = await (
                    parent_call(**parent_values) if parent_values else parent_call()
                )
            else:
                async with parent_dep.concurrency.get_semaphore():
                    solved = await (
                        parent_call(**parent_values) if parent_values else parent_call()
                    )
        elif parent_rt.call_kind >= _CALL_GEN:
            use_astack = (
                function_astack if parent_dep.scope == "function" else request_astack
            )
            solve_state[4] = True
            solved = await _solve_generator(
                request=request,
                dependant=parent_dep,
                stack=use_astack,
                sub_values=parent_values if parent_values is not None else {},
                _runtime_cache=parent_rt,
            )
        else:
            solve_state[4] = True
            if parent_dep.concurrency is None:
                solved = (
                    await run_in_threadpool(parent_call, **parent_values)
                    if parent_values
                    else await run_in_threadpool(parent_call)
                )
            else:
                async with parent_dep.concurrency.get_semaphore():
                    solved = (
                        await run_in_threadpool(parent_call, **parent_values)
                        if parent_values
                        else await run_in_threadpool(parent_call)
                    )
        if parent_ck not in dependency_cache:
            dependency_cache[parent_ck] = solved
        if step_failed_errors is None:
            skip_keys: set[DependencyCacheKey] | None = solve_state[0]
            if skip_keys is None:
                solve_state[0] = {parent_ck}
            else:
                skip_keys.add(parent_ck)
        child_dep = parent_dep
        child_errors = None
        child_val = solved

    raise AssertionError("unreachable")  # pragma: no cover


class _FusedTrackedSend:
    __slots__ = ("_send", "_started_box", "started")

    def __init__(self, send: Send, started_box: list[bool] | None) -> None:
        self._send = send
        self._started_box = started_box
        self.started = False

    def __call__(self, message: Message) -> Awaitable[None]:
        if message["type"] == "http.response.start":
            self.started = True
            if self._started_box is not None:
                self._started_box[0] = True
        return self._send(message)


if sys.version_info >= (3, 12):
    inspect.markcoroutinefunction(_FusedTrackedSend.__call__)


def _materialize_lazy_stacks(
    request: Request | WebSocket,
    lazy_stacks_box: list[AsyncExitStack | None],
    lazy_mw_context_name: str | None,
    lazy_started_box: list[bool] | None,
    lazy_body_no_headers: bool,
) -> tuple[AsyncExitStack, AsyncExitStack]:
    scope = request.scope
    mw_stack = lazy_stacks_box[0]
    if lazy_mw_context_name is not None and mw_stack is None:
        mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
        lazy_stacks_box[0] = mw_stack
        scope[lazy_mw_context_name] = mw_stack
    request_astack = lazy_stacks_box[1]
    if request_astack is None:
        request_astack = _DEFAULT_ASYNC_EXIT_STACK()
        lazy_stacks_box[1] = request_astack
        scope["fastapi_inner_astack"] = request_astack
    function_astack = lazy_stacks_box[2]
    if function_astack is None:
        function_astack = _DEFAULT_ASYNC_EXIT_STACK()
        lazy_stacks_box[2] = function_astack
        scope["fastapi_function_astack"] = function_astack
    if isinstance(request, Request) and type(request._send) is not _FusedTrackedSend:
        request._send = _FusedTrackedSend(request._send, lazy_started_box)
    if lazy_body_no_headers and "_headers" not in request.__dict__:
        _ = request.headers
    return request_astack, function_astack


@overload
async def _execute_compiled_plan(
    plan: _CompiledSolvePlan,
    dependant: Dependant,
    request: Request | WebSocket,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    request_astack: AsyncExitStack | None,
    function_astack: AsyncExitStack | None,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    need_dependency_cache: bool = True,
    want_pos_args: Literal[False] = False,
    lazy_stacks_box: list[AsyncExitStack | None] | None = None,
    lazy_mw_context_name: str | None = None,
    lazy_started_box: list[bool] | None = None,
    lazy_body_no_headers: bool = False,
) -> SolvedDependency: ...


@overload
async def _execute_compiled_plan(
    plan: _CompiledSolvePlan,
    dependant: Dependant,
    request: Request | WebSocket,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    request_astack: AsyncExitStack | None,
    function_astack: AsyncExitStack | None,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    need_dependency_cache: bool,
    want_pos_args: Literal[True],
    lazy_stacks_box: list[AsyncExitStack | None] | None = None,
    lazy_mw_context_name: str | None = None,
    lazy_started_box: list[bool] | None = None,
    lazy_body_no_headers: bool = False,
) -> SolvedDependency | _PosSolvedTuple: ...


@overload
async def _execute_compiled_plan(
    plan: _CompiledSolvePlan,
    dependant: Dependant,
    request: Request | WebSocket,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    request_astack: AsyncExitStack | None,
    function_astack: AsyncExitStack | None,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    need_dependency_cache: bool = True,
    *,
    want_pos_args: Literal[True],
    lazy_stacks_box: list[AsyncExitStack | None] | None = None,
    lazy_mw_context_name: str | None = None,
    lazy_started_box: list[bool] | None = None,
    lazy_body_no_headers: bool = False,
) -> SolvedDependency | _PosSolvedTuple: ...


async def _execute_compiled_plan(
    plan: _CompiledSolvePlan,
    dependant: Dependant,
    request: Request | WebSocket,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    request_astack: AsyncExitStack | None,
    function_astack: AsyncExitStack | None,
    embed_body_fields: bool,
    uses_scopes_cache: _UsesScopesCache | None,
    need_dependency_cache: bool = True,
    want_pos_args: bool = False,
    lazy_stacks_box: list[AsyncExitStack | None] | None = None,
    lazy_mw_context_name: str | None = None,
    lazy_started_box: list[bool] | None = None,
    lazy_body_no_headers: bool = False,
) -> SolvedDependency | _PosSolvedTuple:
    steps = plan.steps
    dependency_cache: dict[DependencyCacheKey, Any] | None = (
        {} if need_dependency_cache else None
    )
    ovr_overlay: _Compiled0ArgOverridePlan | None = None
    if steps and overrides:
        resolved_ovr = (
            _resolve_compiled_plan_0arg_overrides(overrides, plan)
            if type(overrides) is dict
            else None
        )
        if resolved_ovr is _OVR_DISJOINT:
            ovr_overlay = None
        elif isinstance(resolved_ovr, _Compiled0ArgOverridePlan):
            ovr_overlay = resolved_ovr
        else:
            if lazy_stacks_box is not None:
                request_astack, function_astack = _materialize_lazy_stacks(
                    request,
                    lazy_stacks_box,
                    lazy_mw_context_name,
                    lazy_started_box,
                    lazy_body_no_headers,
                )
                lazy_stacks_box = None
            assert request_astack is not None
            return await solve_dependencies(
                request=request,
                dependant=dependant,
                body=body,
                background_tasks=background_tasks,
                response=response,
                dependency_overrides_provider=dependency_overrides_provider,
                dependency_cache=dependency_cache,
                async_exit_stack=request_astack,
                embed_body_fields=embed_body_fields,
                _uses_scopes_cache=uses_scopes_cache,
            )
    cached_raw_h: Any = _MISSING
    if steps:
        plan_version = plan.plan_version
        has_untracked = bool(plan.untracked_lists)
        slots: list[Any] = [None] * len(steps)
        req_batch: _DirectAsyncGenBatch | None = None
        req_batch_entry: Any = None
        req_batch_cbs: Any = None
        req_batch_fast = False
        fn_batch: _DirectAsyncGenBatch | None = None
        fn_batch_entry: Any = None
        fn_batch_cbs: Any = None
        fn_batch_fast = False
    else:
        plan_version = 0
        has_untracked = False
        slots = []
        req_batch = None
        req_batch_entry = None
        req_batch_cbs = None
        req_batch_fast = False
        fn_batch = None
        fn_batch_entry = None
        fn_batch_cbs = None
        fn_batch_fast = False

    for idx, step in enumerate(steps):
        if ovr_overlay is not None:
            if not ovr_overlay.active_mask[idx]:
                continue
            ovr_fn = ovr_overlay.step_overrides[idx]
        else:
            ovr_fn = None
        step_kind = step.fast_step_kind
        fast_handled = False
        keep_raw_h = False
        solved: Any = None
        fast_agen: Any = None
        if ovr_fn is not None:
            assert ovr_overlay is not None
            ovr_kind = ovr_overlay.step_kinds[idx]
            if ovr_kind == _CALL_CORO:
                solved = await ovr_fn()
                fast_handled = True
            elif ovr_kind == _CALL_ASYNC_GEN:
                if (
                    _asynccontextmanager_with_shielded_exit is _DEFAULT_SHIELDED_EXIT
                    and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                    and _dep_models.asynccontextmanager
                    is _dep_models._DEFAULT_ASYNCCONTEXTMANAGER
                ):
                    fast_agen = ovr_fn()
                else:
                    use_fn_ovr = step.use_function_stack
                    if (
                        request_astack is None
                        or (use_fn_ovr and function_astack is None)
                    ) and lazy_stacks_box is not None:
                        request_astack, function_astack = _materialize_lazy_stacks(
                            request,
                            lazy_stacks_box,
                            lazy_mw_context_name,
                            lazy_started_box,
                            lazy_body_no_headers,
                        )
                        lazy_stacks_box = None
                    assert request_astack is not None
                    use_stack_ovr = function_astack if use_fn_ovr else request_astack
                    assert use_stack_ovr is not None
                    cm_dec_ovr = (
                        _dep_models.asynccontextmanager
                        if _dep_models.asynccontextmanager
                        is not _dep_models._DEFAULT_ASYNCCONTEXTMANAGER
                        else asynccontextmanager
                    )
                    cleanup_scopes_ovr: dict[AsyncExitStack, CancelScope] = (
                        request.scope.setdefault("fastapi_async_cleanup_scopes", {})
                    )
                    cleanup_scope_ovr = cleanup_scopes_ovr.get(request_astack)
                    if cleanup_scope_ovr is None:
                        cleanup_scope_ovr = request_astack.enter_context(
                            _AsyncCleanupScopeEntry(cleanup_scopes_ovr, request_astack)
                        )
                    solved = await use_stack_ovr.enter_async_context(
                        _asynccontextmanager_with_shielded_exit(
                            cm_dec_ovr(ovr_fn)(), cleanup_scope_ovr
                        )
                    )
                    fast_handled = True
            elif ovr_kind == _CALL_GEN:
                use_fn_ovr = step.use_function_stack
                if (
                    request_astack is None or (use_fn_ovr and function_astack is None)
                ) and lazy_stacks_box is not None:
                    request_astack, function_astack = _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        lazy_started_box,
                        lazy_body_no_headers,
                    )
                    lazy_stacks_box = None
                use_stack_ovr = function_astack if use_fn_ovr else request_astack
                assert use_stack_ovr is not None
                sync_cm_dec_ovr = (
                    _dep_models.contextmanager
                    if _dep_models.contextmanager is not _DEFAULT_CONTEXTMANAGER
                    else contextmanager
                )
                solved = await use_stack_ovr.enter_async_context(
                    contextmanager_in_threadpool(sync_cm_dec_ovr(ovr_fn)())
                )
                fast_handled = True
            else:
                solved = await run_in_threadpool(ovr_fn)
                fast_handled = True
        elif step_kind == _STEP_PURE_POS:
            call_fn = step.call_fn
            if call_fn is not None and call_fn.__code__ is step.expected_code:
                call_kind = step.call_kind
                if call_kind == _CALL_CORO:
                    pos = step.pos_arg_slots
                    n_pos = len(pos)
                    if n_pos == 1:
                        solved = await call_fn(slots[pos[0]])
                    elif n_pos == 2:
                        solved = await call_fn(slots[pos[0]], slots[pos[1]])
                    elif n_pos == 3:
                        solved = await call_fn(
                            slots[pos[0]], slots[pos[1]], slots[pos[2]]
                        )
                    elif n_pos == 0:
                        solved = await call_fn()
                    else:
                        solved = await call_fn(*[slots[s] for s in pos])
                    fast_handled = True
                elif (
                    _asynccontextmanager_with_shielded_exit is _DEFAULT_SHIELDED_EXIT
                    and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                    and _dep_models.asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                ):
                    pos = step.pos_arg_slots
                    n_pos = len(pos)
                    if n_pos == 1:
                        fast_agen = call_fn(slots[pos[0]])
                    elif n_pos == 2:
                        fast_agen = call_fn(slots[pos[0]], slots[pos[1]])
                    elif n_pos == 3:
                        fast_agen = call_fn(slots[pos[0]], slots[pos[1]], slots[pos[2]])
                    elif n_pos == 0:
                        fast_agen = call_fn()
                    else:
                        fast_agen = call_fn(*[slots[s] for s in pos])
        elif step_kind == _STEP_FAST_SEC:
            fast_sec = step.fast_security
            assert fast_sec is not None
            if fast_sec.uses_raw_headers:
                if cached_raw_h is _MISSING:
                    cached_raw_h = _get_raw_headers_fast(request)
                if cached_raw_h is None and lazy_stacks_box is not None:
                    request_astack, function_astack = _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        lazy_started_box,
                        lazy_body_no_headers,
                    )
                    lazy_stacks_box = None
                handled_sec, solved_sec = fast_sec.solver(
                    fast_sec, request, cached_raw_h
                )
                if handled_sec:
                    solved = solved_sec
                    fast_handled = True
                    keep_raw_h = cached_raw_h is not None
            else:
                if lazy_stacks_box is not None and (
                    (
                        fast_sec.kind == _FAST_SEC_COOKIE
                        and not _can_get_cookies_fast(request)
                    )
                    or (
                        fast_sec.kind == _FAST_SEC_QUERY
                        and not _can_get_query_param_value_fast(request)
                    )
                ):
                    request_astack, function_astack = _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        lazy_started_box,
                        lazy_body_no_headers,
                    )
                    lazy_stacks_box = None
                handled_sec, solved_sec = fast_sec.solver(fast_sec, request, None)
                # Non-header security schemes may invoke patched query_params/cookies
                # getters that mutate request.scope["headers"] or request._headers.
                cached_raw_h = _MISSING
                if handled_sec:
                    solved = solved_sec
                    fast_handled = True
        elif step_kind == _STEP_FAST_OAUTH2_FORM:
            fast_oa = step.fast_oauth2_form
            assert fast_oa is not None
            if _can_solve_fast_oauth2_form(fast_oa, step.call, body):
                solved_oa, errs_oa = _solve_fast_oauth2_form_committed(fast_oa, body)
                if errs_oa is not None:
                    if lazy_stacks_box is not None:
                        request_astack, function_astack = _materialize_lazy_stacks(
                            request,
                            lazy_stacks_box,
                            lazy_mw_context_name,
                            lazy_started_box,
                            lazy_body_no_headers,
                        )
                        lazy_stacks_box = None
                    assert request_astack is not None
                    assert function_astack is not None
                    if dependency_cache is None:
                        dependency_cache = _build_bailout_dep_cache(
                            steps,
                            slots,
                            idx,
                            ovr_overlay.active_mask
                            if ovr_overlay is not None
                            else None,
                        )
                    b_obs, b_matched, b_ver = (
                        _build_bailout_overlay_state(
                            steps, idx, ovr_overlay, uses_scopes_cache
                        )
                        if ovr_overlay is not None
                        else (None, None, None)
                    )
                    return await _resume_from_plan_bailout(
                        root_dependant=dependant,
                        request=request,
                        body=body,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_overrides_provider=dependency_overrides_provider,
                        dependency_cache=dependency_cache,
                        request_astack=request_astack,
                        function_astack=function_astack,
                        embed_body_fields=embed_body_fields,
                        uses_scopes_cache=uses_scopes_cache,
                        slots=slots,
                        step=step,
                        step_failed_errors=errs_oa,
                        step_succeeded_val=None,
                        init_observed=b_obs,
                        init_observed_matched=b_matched,
                        init_ovr_verified=b_ver,
                    )
                solved = solved_oa
                fast_handled = True
                keep_raw_h = cached_raw_h is not _MISSING and cached_raw_h is not None
        elif step_kind == _STEP_SEC_SCOPES_POS or step_kind == _STEP_SINGLE_HEADER_POS:
            call_fn = step.call_fn
            call_kind = step.call_kind
            if (
                call_fn is not None
                and call_fn.__code__ is step.expected_code
                and (
                    call_kind == _CALL_CORO
                    or (
                        _asynccontextmanager_with_shielded_exit
                        is _DEFAULT_SHIELDED_EXIT
                        and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                        and _dep_models.asynccontextmanager
                        is _DEFAULT_ASYNCCONTEXTMANAGER
                    )
                )
            ):
                extra_ready = False
                extra_val: Any = None
                if step_kind == _STEP_SEC_SCOPES_POS:
                    extra_val = _make_security_scopes(
                        step.oauth_scopes, step.oauth_scope_str
                    )
                    extra_ready = True
                else:
                    h_spec = step.fast_single_header
                    assert h_spec is not None
                    if cached_raw_h is _MISSING:
                        cached_raw_h = _get_raw_headers_fast(request)
                    if cached_raw_h is not None:
                        handled_h, h_val, h_errs = _extract_single_fast_header_value(
                            h_spec, cached_raw_h
                        )
                        if handled_h:
                            if h_errs is not None:
                                if lazy_stacks_box is not None:
                                    (
                                        request_astack,
                                        function_astack,
                                    ) = _materialize_lazy_stacks(
                                        request,
                                        lazy_stacks_box,
                                        lazy_mw_context_name,
                                        lazy_started_box,
                                        lazy_body_no_headers,
                                    )
                                    lazy_stacks_box = None
                                assert request_astack is not None
                                assert function_astack is not None
                                if dependency_cache is None:
                                    dependency_cache = _build_bailout_dep_cache(
                                        steps,
                                        slots,
                                        idx,
                                        ovr_overlay.active_mask
                                        if ovr_overlay is not None
                                        else None,
                                    )
                                b_obs, b_matched, b_ver = (
                                    _build_bailout_overlay_state(
                                        steps, idx, ovr_overlay, uses_scopes_cache
                                    )
                                    if ovr_overlay is not None
                                    else (None, None, None)
                                )
                                return await _resume_from_plan_bailout(
                                    root_dependant=dependant,
                                    request=request,
                                    body=body,
                                    background_tasks=background_tasks,
                                    response=response,
                                    dependency_overrides_provider=dependency_overrides_provider,
                                    dependency_cache=dependency_cache,
                                    request_astack=request_astack,
                                    function_astack=function_astack,
                                    embed_body_fields=embed_body_fields,
                                    uses_scopes_cache=uses_scopes_cache,
                                    slots=slots,
                                    step=step,
                                    step_failed_errors=h_errs,
                                    step_succeeded_val=None,
                                    init_observed=b_obs,
                                    init_observed_matched=b_matched,
                                    init_ovr_verified=b_ver,
                                )
                            extra_val = h_val
                            extra_ready = True
                if extra_ready:
                    pos = step.pos_arg_slots
                    n_pos = len(pos)
                    if n_pos == 1:
                        raw_res = call_fn(extra_val)
                    elif n_pos == 2:
                        s0, s1 = pos
                        raw_res = call_fn(
                            extra_val if s0 < 0 else slots[s0],
                            extra_val if s1 < 0 else slots[s1],
                        )
                    elif n_pos == 3:
                        s0, s1, s2 = pos
                        raw_res = call_fn(
                            extra_val if s0 < 0 else slots[s0],
                            extra_val if s1 < 0 else slots[s1],
                            extra_val if s2 < 0 else slots[s2],
                        )
                    else:
                        raw_res = call_fn(
                            *[extra_val if s < 0 else slots[s] for s in pos]
                        )
                    if call_kind == _CALL_CORO:
                        solved = await raw_res
                        fast_handled = True
                    else:
                        fast_agen = raw_res
        elif step_kind == _STEP_SEC_HEADER_POS:
            call_fn = step.call_fn
            call_kind = step.call_kind
            if (
                call_fn is not None
                and call_fn.__code__ is step.expected_code
                and (
                    call_kind == _CALL_CORO
                    or (
                        _asynccontextmanager_with_shielded_exit
                        is _DEFAULT_SHIELDED_EXIT
                        and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                        and _dep_models.asynccontextmanager
                        is _DEFAULT_ASYNCCONTEXTMANAGER
                    )
                )
            ):
                h_spec = step.fast_single_header
                assert h_spec is not None
                if cached_raw_h is _MISSING:
                    cached_raw_h = _get_raw_headers_fast(request)
                if cached_raw_h is not None:
                    handled_h, h_val, h_errs = _extract_single_fast_header_value(
                        h_spec, cached_raw_h
                    )
                    if handled_h:
                        if h_errs is not None:
                            if lazy_stacks_box is not None:
                                (
                                    request_astack,
                                    function_astack,
                                ) = _materialize_lazy_stacks(
                                    request,
                                    lazy_stacks_box,
                                    lazy_mw_context_name,
                                    lazy_started_box,
                                    lazy_body_no_headers,
                                )
                                lazy_stacks_box = None
                            assert request_astack is not None
                            assert function_astack is not None
                            if dependency_cache is None:
                                dependency_cache = _build_bailout_dep_cache(
                                    steps,
                                    slots,
                                    idx,
                                    ovr_overlay.active_mask
                                    if ovr_overlay is not None
                                    else None,
                                )
                            b_obs, b_matched, b_ver = (
                                _build_bailout_overlay_state(
                                    steps, idx, ovr_overlay, uses_scopes_cache
                                )
                                if ovr_overlay is not None
                                else (None, None, None)
                            )
                            return await _resume_from_plan_bailout(
                                root_dependant=dependant,
                                request=request,
                                body=body,
                                background_tasks=background_tasks,
                                response=response,
                                dependency_overrides_provider=dependency_overrides_provider,
                                dependency_cache=dependency_cache,
                                request_astack=request_astack,
                                function_astack=function_astack,
                                embed_body_fields=embed_body_fields,
                                uses_scopes_cache=uses_scopes_cache,
                                slots=slots,
                                step=step,
                                step_failed_errors=h_errs,
                                step_succeeded_val=None,
                                init_observed=b_obs,
                                init_observed_matched=b_matched,
                                init_ovr_verified=b_ver,
                            )
                        sc_val = _make_security_scopes(
                            step.oauth_scopes, step.oauth_scope_str
                        )
                        pos = step.pos_arg_slots
                        if len(pos) == 2:
                            s0, s1 = pos
                            raw_res = call_fn(
                                sc_val if s0 == -1 else h_val,
                                sc_val if s1 == -1 else h_val,
                            )
                        elif len(pos) == 3:
                            s0, s1, s2 = pos
                            raw_res = call_fn(
                                sc_val
                                if s0 == -1
                                else (h_val if s0 == -2 else slots[s0]),
                                sc_val
                                if s1 == -1
                                else (h_val if s1 == -2 else slots[s1]),
                                sc_val
                                if s2 == -1
                                else (h_val if s2 == -2 else slots[s2]),
                            )
                        else:
                            raw_res = call_fn(
                                *[
                                    sc_val
                                    if s == -1
                                    else (h_val if s == -2 else slots[s])
                                    for s in pos
                                ]
                            )
                        if call_kind == _CALL_CORO:
                            solved = await raw_res
                            fast_handled = True
                        else:
                            fast_agen = raw_res
        elif step_kind == _STEP_COMPILED_POS:
            pos_plan = step.pos_plan
            call_fn = step.call_fn
            call_kind = step.call_kind
            if (
                pos_plan is not None
                and call_fn is not None
                and call_fn.__code__ is step.expected_code
                and (
                    call_kind == _CALL_CORO
                    or (
                        _asynccontextmanager_with_shielded_exit
                        is _DEFAULT_SHIELDED_EXIT
                        and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                        and _dep_models.asynccontextmanager
                        is _DEFAULT_ASYNCCONTEXTMANAGER
                    )
                )
            ):
                if pos_plan.fast_shape == _POS_SHAPE_QUERY_MODEL_HEADER:
                    (
                        pos_handled,
                        pos_args,
                        pos_errs,
                        cached_raw_h,
                    ) = _extract_pos_query_model_header_args(
                        pos_plan,
                        request,
                        slots,
                        cached_raw_h,
                    )
                elif pos_plan.fast_shape == _POS_SHAPE_PATH_BODY:
                    pos_handled, pos_args, pos_errs = _extract_pos_path_body_args(
                        pos_plan,
                        request,
                        body,
                        embed_body_fields,
                        slots,
                    )
                else:
                    (
                        pos_handled,
                        pos_args,
                        pos_errs,
                        background_tasks,
                        response,
                        cached_raw_h,
                    ) = _extract_pos_call_args(
                        pos_plan,
                        request,
                        body,
                        embed_body_fields,
                        slots,
                        background_tasks,
                        response,
                        step.oauth_scopes,
                        step.oauth_scope_str,
                        cached_raw_h,
                    )
                if pos_handled:
                    if pos_errs is not None:
                        if lazy_stacks_box is not None:
                            request_astack, function_astack = _materialize_lazy_stacks(
                                request,
                                lazy_stacks_box,
                                lazy_mw_context_name,
                                lazy_started_box,
                                lazy_body_no_headers,
                            )
                            lazy_stacks_box = None
                        assert request_astack is not None
                        assert function_astack is not None
                        if dependency_cache is None:
                            dependency_cache = _build_bailout_dep_cache(
                                steps,
                                slots,
                                idx,
                                ovr_overlay.active_mask
                                if ovr_overlay is not None
                                else None,
                            )
                        b_obs, b_matched, b_ver = (
                            _build_bailout_overlay_state(
                                steps, idx, ovr_overlay, uses_scopes_cache
                            )
                            if ovr_overlay is not None
                            else (None, None, None)
                        )
                        return await _resume_from_plan_bailout(
                            root_dependant=dependant,
                            request=request,
                            body=body,
                            background_tasks=background_tasks,
                            response=response,
                            dependency_overrides_provider=dependency_overrides_provider,
                            dependency_cache=dependency_cache,
                            request_astack=request_astack,
                            function_astack=function_astack,
                            embed_body_fields=embed_body_fields,
                            uses_scopes_cache=uses_scopes_cache,
                            slots=slots,
                            step=step,
                            step_failed_errors=pos_errs,
                            step_succeeded_val=None,
                            init_observed=b_obs,
                            init_observed_matched=b_matched,
                            init_ovr_verified=b_ver,
                        )
                    assert pos_args is not None
                    n_pa = len(pos_args)
                    if n_pa == 2:
                        raw_res = call_fn(pos_args[0], pos_args[1])
                    elif n_pa == 3:
                        raw_res = call_fn(pos_args[0], pos_args[1], pos_args[2])
                    elif n_pa == 1:
                        raw_res = call_fn(pos_args[0])
                    elif n_pa == 4:
                        raw_res = call_fn(
                            pos_args[0], pos_args[1], pos_args[2], pos_args[3]
                        )
                    else:
                        raw_res = call_fn(*pos_args)
                    if call_kind == _CALL_CORO:
                        solved = await raw_res
                        fast_handled = True
                    else:
                        fast_agen = raw_res

        if fast_agen is not None:
            use_fn = step.use_function_stack
            if (
                request_astack is None or (use_fn and function_astack is None)
            ) and lazy_stacks_box is not None:
                request_astack, function_astack = _materialize_lazy_stacks(
                    request,
                    lazy_stacks_box,
                    lazy_mw_context_name,
                    lazy_started_box,
                    lazy_body_no_headers,
                )
                lazy_stacks_box = None
            assert request_astack is not None
            use_stack = function_astack if use_fn else request_astack
            assert use_stack is not None
            cached_batch = fn_batch if use_fn else req_batch
            cached_entry = fn_batch_entry if use_fn else req_batch_entry
            cached_cbs = fn_batch_cbs if use_fn else req_batch_cbs
            cached_fast = fn_batch_fast if use_fn else req_batch_fast
            if (
                cached_batch is not None
                and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                and _concurrency_mod.AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                and _DEFAULT_ASYNC_EXIT_STACK.enter_async_context
                is _DEFAULT_ASYNC_EXIT_STACK_ENTER_ASYNC_CONTEXT
                and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                and "enter_async_context" not in use_stack.__dict__
                and "__aexit__" not in use_stack.__dict__
                and use_stack.__dict__.get("_exit_callbacks") is cached_cbs
                and cached_cbs
                and cached_cbs[-1] is cached_entry
                and type(req_scope_ag := request.scope) is dict
                and type(cs_map := req_scope_ag.get("fastapi_async_cleanup_scopes"))
                is dict
                and cs_map.get(request_astack) is cached_batch._cleanup_scope
            ):
                r_scope: Any = cached_batch._cleanup_scope
                p_ws: bool = (
                    r_scope._shield
                    if (
                        cached_fast
                        and _ANYIO_ASYNCIO_CANCEL_SCOPE.shield
                        is _DEFAULT_ASYNCIO_CS_SHIELD
                    )
                    else r_scope.shield
                )
                try:
                    solved = await anext(fast_agen)
                except StopAsyncIteration:
                    r_scope.shield = p_ws
                    raise RuntimeError("generator didn't yield") from None
                except BaseException:
                    r_scope.shield = p_ws
                    raise
                cur_cbs = use_stack.__dict__.get("_exit_callbacks")
                if cur_cbs is cached_cbs and cur_cbs and cur_cbs[-1] is cached_entry:
                    cached_batch._entries.append((fast_agen, p_ws))
                elif type(cur_cbs) is deque:
                    new_batch, new_entry = _commit_direct_async_gen_batch(
                        cur_cbs,
                        r_scope,
                        fast_agen,
                        p_ws,
                        None,
                        None,
                        None,
                        cached_fast,
                    )
                    if use_fn:
                        fn_batch = new_batch
                        fn_batch_entry = new_entry
                        fn_batch_cbs = cur_cbs
                    else:
                        req_batch = new_batch
                        req_batch_entry = new_entry
                        req_batch_cbs = cur_cbs
                else:
                    _push_direct_async_gen_fallback(use_stack, fast_agen, r_scope, p_ws)
                    if use_fn:
                        fn_batch = None
                        fn_batch_entry = None
                        fn_batch_cbs = None
                    else:
                        req_batch = None
                        req_batch_entry = None
                        req_batch_cbs = None
            else:
                if (
                    not use_fn
                    and (
                        req_prep := _prepare_request_async_gen_batch(
                            request.scope,
                            request_astack,
                            AsyncExitStack,
                        )
                    )
                    is not None
                ):
                    cached_batch, cached_entry, p_ws = req_prep
                    r_scope = cached_batch._cleanup_scope
                    try:
                        solved = await anext(fast_agen)
                    except StopAsyncIteration:
                        r_scope.shield = p_ws
                        raise RuntimeError("generator didn't yield") from None
                    except BaseException:
                        r_scope.shield = p_ws
                        raise
                    cur_cbs = request_astack.__dict__.get("_exit_callbacks")
                    if (
                        cur_cbs is cached_batch._owner_callbacks
                        and cur_cbs
                        and cur_cbs[-1] is cached_entry
                    ):
                        cached_batch._entries.append((fast_agen, p_ws))
                        req_batch = cached_batch
                        req_batch_entry = cached_entry
                        req_batch_cbs = cur_cbs
                        req_batch_fast = cached_batch._fast_asyncio
                    elif type(cur_cbs) is deque:
                        (
                            req_batch,
                            req_batch_entry,
                        ) = _commit_direct_async_gen_batch(
                            cur_cbs,
                            r_scope,
                            fast_agen,
                            p_ws,
                            cached_batch._host_task,
                            cached_batch._task_ref,
                            cached_batch._task_state,
                            cached_batch._fast_asyncio,
                        )
                        req_batch_cbs = cur_cbs
                        req_batch_fast = cached_batch._fast_asyncio
                    else:
                        _push_direct_async_gen_fallback(
                            request_astack, fast_agen, r_scope, p_ws
                        )
                        req_batch = None
                        req_batch_entry = None
                        req_batch_cbs = None
                        req_batch_fast = False
                elif (
                    prep := _prepare_direct_async_gen_batch(
                        request.scope,
                        request_astack,
                        use_stack,
                        AsyncExitStack,
                    )
                ) is not None:
                    (
                        p_scope,
                        p_cbs,
                        p_batch,
                        p_entry,
                        p_task,
                        p_tref,
                        p_tstate,
                        p_fast,
                        p_was_shielded,
                    ) = prep
                    try:
                        solved = await anext(fast_agen)
                    except StopAsyncIteration:
                        p_scope.shield = p_was_shielded
                        raise RuntimeError("generator didn't yield") from None
                    except BaseException:
                        p_scope.shield = p_was_shielded
                        raise
                    cur_cbs = use_stack.__dict__.get("_exit_callbacks")
                    committed_batch: _DirectAsyncGenBatch | None
                    committed_entry: Any
                    if (
                        p_batch is not None
                        and cur_cbs is p_cbs
                        and cur_cbs
                        and cur_cbs[-1] is p_entry
                    ):
                        p_batch._entries.append((fast_agen, p_was_shielded))
                        committed_batch = p_batch
                        committed_entry = p_entry
                    elif type(cur_cbs) is deque:
                        (
                            committed_batch,
                            committed_entry,
                        ) = _commit_direct_async_gen_batch(
                            cur_cbs,
                            p_scope,
                            fast_agen,
                            p_was_shielded,
                            p_task,
                            p_tref,
                            p_tstate,
                            p_fast,
                        )
                    else:
                        _push_direct_async_gen_fallback(
                            use_stack, fast_agen, p_scope, p_was_shielded
                        )
                        committed_batch = None
                        committed_entry = None
                    if use_fn:
                        fn_batch = committed_batch
                        fn_batch_entry = committed_entry
                        fn_batch_cbs = cur_cbs if committed_batch is not None else None
                        fn_batch_fast = p_fast
                    else:
                        req_batch = committed_batch
                        req_batch_entry = committed_entry
                        req_batch_cbs = cur_cbs if committed_batch is not None else None
                        req_batch_fast = p_fast
                else:
                    solved = await _enter_direct_async_gen_fallback(
                        fast_agen, request.scope, request_astack, use_stack
                    )
            fast_handled = True

        if not fast_handled:
            if lazy_stacks_box is not None and (
                step.fast_security is not None
                or step.call_kind == _CALL_GEN
                or step.call_kind == _CALL_ASYNC_GEN
                or step.http_connection_param_name is not None
                or step.request_param_name is not None
                or step.websocket_param_name is not None
            ):
                request_astack, function_astack = _materialize_lazy_stacks(
                    request,
                    lazy_stacks_box,
                    lazy_mw_context_name,
                    lazy_started_box,
                    lazy_body_no_headers,
                )
                lazy_stacks_box = None
            named_deps = step.named_deps
            vals: dict[str, Any] | None
            if step.is_pure_dep_only:
                n_deps = len(named_deps)
                if n_deps == 0:
                    vals = None
                elif n_deps == 1:
                    k0, s0 = named_deps[0]
                    vals = {k0: slots[s0]}
                else:
                    vals = {k: slots[s] for k, s in named_deps}
            else:
                step_vals: dict[str, Any] = (
                    {k: slots[s] for k, s in named_deps} if named_deps else {}
                )
                errs: list[Any] | None = None
                if step.has_http_params:
                    if step.path_params is not None:
                        if step.fast_path is not None:
                            handled, fpe = _extract_fast_path(
                                step.fast_path, request, step_vals
                            )
                            if handled:
                                if fpe:
                                    errs = fpe
                            else:
                                pv, pe = request_params_to_args(
                                    step.path_params, request.path_params
                                )
                                if pv:
                                    step_vals.update(pv)
                                if pe:
                                    errs = pe
                        else:
                            pv, pe = request_params_to_args(
                                step.path_params, request.path_params
                            )
                            if pv:
                                step_vals.update(pv)
                            if pe:
                                errs = pe
                    if step.query_params is not None:
                        handled = False
                        fqe: list[Any] | None = None
                        if (
                            step.fast_empty_query is not None
                            and type(req_scope := request.scope) is dict
                            and type(qs := req_scope.get("query_string")) is bytes
                            and not qs
                        ):
                            handled, fqe = _extract_fast_empty_query(
                                step.fast_empty_query, request, step_vals
                            )
                        if not handled and step.fast_query is not None:
                            handled, fqe = _extract_fast_query(
                                step.fast_query, request, step_vals
                            )
                        if handled:
                            if fqe:
                                if errs is None:
                                    errs = fqe
                                else:
                                    errs.extend(fqe)
                        else:
                            qv, qe = request_params_to_args(
                                step.query_params, _get_query_params_fast(request)
                            )
                            if qv:
                                step_vals.update(qv)
                            if qe:
                                if errs is None:
                                    errs = qe
                                else:
                                    errs.extend(qe)
                    if step.header_params is not None:
                        if step.fast_headers is not None:
                            if cached_raw_h is _MISSING:
                                cached_raw_h = _get_raw_headers_fast(request)
                            handled, fhe = _extract_fast_headers(
                                step.fast_headers, request, step_vals, cached_raw_h
                            )
                            if handled:
                                if fhe:
                                    if errs is None:
                                        errs = fhe
                                    else:
                                        errs.extend(fhe)
                            else:
                                hv, he = request_params_to_args(
                                    step.header_params, request.headers
                                )
                                if hv:
                                    step_vals.update(hv)
                                if he:
                                    if errs is None:
                                        errs = he
                                    else:
                                        errs.extend(he)
                        else:
                            hv, he = request_params_to_args(
                                step.header_params, request.headers
                            )
                            if hv:
                                step_vals.update(hv)
                            if he:
                                if errs is None:
                                    errs = he
                                else:
                                    errs.extend(he)
                    if step.cookie_params is not None:
                        if step.fast_cookies is not None:
                            handled_c, fce = _extract_fast_cookies(
                                step.fast_cookies, request, step_vals
                            )
                            if handled_c:
                                if fce:
                                    if errs is None:
                                        errs = fce
                                    else:
                                        errs.extend(fce)
                            else:
                                cv, ce = request_params_to_args(
                                    step.cookie_params, _get_cookies_fast(request)
                                )
                                if cv:
                                    step_vals.update(cv)
                                if ce:
                                    if errs is None:
                                        errs = ce
                                    else:
                                        errs.extend(ce)
                        else:
                            cv, ce = request_params_to_args(
                                step.cookie_params, _get_cookies_fast(request)
                            )
                            if cv:
                                step_vals.update(cv)
                            if ce:
                                if errs is None:
                                    errs = ce
                                else:
                                    errs.extend(ce)
                    if step.body_params is not None:
                        if step.fast_single_body is not None:
                            handled, fbe = _extract_fast_single_body(
                                step.fast_single_body,
                                body,
                                embed_body_fields,
                                step_vals,
                            )
                            if handled:
                                if fbe:
                                    if errs is None:
                                        errs = fbe
                                    else:
                                        errs.extend(fbe)
                            else:
                                bv, be = await request_body_to_args(
                                    body_fields=step.body_params,
                                    received_body=body,
                                    embed_body_fields=embed_body_fields,
                                )
                                if bv:
                                    step_vals.update(bv)
                                if be:
                                    if errs is None:
                                        errs = be
                                    else:
                                        errs.extend(be)
                        elif step.fast_multi_body is not None:
                            handled_mb, fmbe = _extract_fast_multi_body(
                                step.fast_multi_body,
                                body,
                                embed_body_fields,
                                step_vals,
                            )
                            if handled_mb:
                                if fmbe:
                                    if errs is None:
                                        errs = fmbe
                                    else:
                                        errs.extend(fmbe)
                            else:
                                bv, be = await request_body_to_args(
                                    body_fields=step.body_params,
                                    received_body=body,
                                    embed_body_fields=embed_body_fields,
                                )
                                if bv:
                                    step_vals.update(bv)
                                if be:
                                    if errs is None:
                                        errs = be
                                    else:
                                        errs.extend(be)
                        elif step.fast_form is not None:
                            handled_f, ffe = _extract_fast_form(
                                step.fast_form,
                                body,
                                step_vals,
                            )
                            if handled_f:
                                if ffe:
                                    if errs is None:
                                        errs = ffe
                                    else:
                                        errs.extend(ffe)
                            else:
                                bv, be = await request_body_to_args(
                                    body_fields=step.body_params,
                                    received_body=body,
                                    embed_body_fields=embed_body_fields,
                                )
                                if bv:
                                    step_vals.update(bv)
                                if be:
                                    if errs is None:
                                        errs = be
                                    else:
                                        errs.extend(be)
                        else:
                            bv, be = await request_body_to_args(
                                body_fields=step.body_params,
                                received_body=body,
                                embed_body_fields=embed_body_fields,
                            )
                            if bv:
                                step_vals.update(bv)
                            if be:
                                if errs is None:
                                    errs = be
                                else:
                                    errs.extend(be)
                if step.has_special_params:
                    if step.http_connection_param_name is not None:
                        step_vals[step.http_connection_param_name] = request
                    if step.request_param_name is not None and isinstance(
                        request, Request
                    ):
                        step_vals[step.request_param_name] = request
                    elif step.websocket_param_name is not None and isinstance(
                        request, WebSocket
                    ):
                        step_vals[step.websocket_param_name] = request
                    if step.background_tasks_param_name is not None:
                        if background_tasks is None:
                            background_tasks = _create_empty_background_tasks()
                        step_vals[step.background_tasks_param_name] = background_tasks
                    if step.response_param_name is not None:
                        if response is None:
                            response = _create_empty_response()
                        step_vals[step.response_param_name] = response
                    if step.security_scopes_param_name is not None:
                        step_vals[step.security_scopes_param_name] = (
                            _make_security_scopes(
                                step.oauth_scopes, step.oauth_scope_str
                            )
                        )
                if errs is not None:
                    if lazy_stacks_box is not None:
                        request_astack, function_astack = _materialize_lazy_stacks(
                            request,
                            lazy_stacks_box,
                            lazy_mw_context_name,
                            lazy_started_box,
                            lazy_body_no_headers,
                        )
                        lazy_stacks_box = None
                    assert request_astack is not None
                    assert function_astack is not None
                    if dependency_cache is None:
                        dependency_cache = _build_bailout_dep_cache(
                            steps,
                            slots,
                            idx,
                            ovr_overlay.active_mask
                            if ovr_overlay is not None
                            else None,
                        )
                    b_obs, b_matched, b_ver = (
                        _build_bailout_overlay_state(
                            steps, idx, ovr_overlay, uses_scopes_cache
                        )
                        if ovr_overlay is not None
                        else (None, None, None)
                    )
                    return await _resume_from_plan_bailout(
                        root_dependant=dependant,
                        request=request,
                        body=body,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_overrides_provider=dependency_overrides_provider,
                        dependency_cache=dependency_cache,
                        request_astack=request_astack,
                        function_astack=function_astack,
                        embed_body_fields=embed_body_fields,
                        uses_scopes_cache=uses_scopes_cache,
                        slots=slots,
                        step=step,
                        step_failed_errors=errs,
                        step_succeeded_val=None,
                        init_observed=b_obs,
                        init_observed_matched=b_matched,
                        init_ovr_verified=b_ver,
                    )
                vals = step_vals if step_vals else None

            call_kind = step.call_kind
            call = step.call
            if call_kind == _CALL_CORO:
                solved = await (call(**vals) if vals else call())
            elif call_kind == _CALL_ASYNC_GEN:
                assert request_astack is not None
                use_stack = (
                    function_astack if step.use_function_stack else request_astack
                )
                assert use_stack is not None
                if (
                    _asynccontextmanager_with_shielded_exit is _DEFAULT_SHIELDED_EXIT
                    and asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                    and _dep_models.asynccontextmanager is _DEFAULT_ASYNCCONTEXTMANAGER
                ):
                    agen = call(**vals) if vals else call()
                    solved = await _enter_direct_async_gen_batched(
                        agen,
                        request.scope,
                        request_astack,
                        use_stack,
                        AsyncExitStack,
                    )
                else:
                    step_rt = _get_dependant_runtime_cache(
                        dependant=step.dep,
                        uses_scopes_cache=uses_scopes_cache,
                    )
                    solved = await _solve_generator(
                        request=request,
                        dependant=step.dep,
                        stack=use_stack,
                        sub_values=vals if vals is not None else {},
                        _runtime_cache=step_rt,
                    )
            elif call_kind == _CALL_GEN:
                use_stack = (
                    function_astack if step.use_function_stack else request_astack
                )
                assert use_stack is not None
                step_rt = _get_dependant_runtime_cache(
                    dependant=step.dep,
                    uses_scopes_cache=uses_scopes_cache,
                )
                solved = await _solve_generator(
                    request=request,
                    dependant=step.dep,
                    stack=use_stack,
                    sub_values=vals if vals is not None else {},
                    _runtime_cache=step_rt,
                )
            else:
                solved = (
                    await run_in_threadpool(call, **vals)
                    if vals
                    else await run_in_threadpool(call)
                )

        if not keep_raw_h:
            # User dependency code may mutate request.scope["headers"] or request._headers.
            cached_raw_h = _MISSING

        slots[idx] = solved
        if dependency_cache is not None and step.write_cache:
            dependency_cache[step.cache_key] = solved

        overrides_rebound = bool(
            dependency_overrides_provider
            and dependency_overrides_provider.dependency_overrides is not overrides
        )
        if (
            (
                (
                    type(overrides) is not dict
                    or not _overlay_matches_overrides(overrides, ovr_overlay)
                )
                if ovr_overlay is not None
                else bool(
                    overrides
                    and (
                        type(overrides) is not dict
                        or plan.hashable_step_calls is None
                        or not _overrides_disjoint(overrides, plan.hashable_step_calls)
                    )
                )
            )
            or overrides_rebound
            or _solve_dependant is not _DEFAULT_SOLVE_DEPENDANT
            or plan_version != _dep_models._DEPENDANT_PLAN_VERSION
            or (has_untracked and not _plan_is_valid(plan))
        ):
            if lazy_stacks_box is not None:
                request_astack, function_astack = _materialize_lazy_stacks(
                    request,
                    lazy_stacks_box,
                    lazy_mw_context_name,
                    lazy_started_box,
                    lazy_body_no_headers,
                )
                lazy_stacks_box = None
            assert request_astack is not None
            assert function_astack is not None
            if dependency_cache is None:
                dependency_cache = _build_bailout_dep_cache(
                    steps,
                    slots,
                    idx + 1,
                    ovr_overlay.active_mask if ovr_overlay is not None else None,
                )
            b_obs, b_matched, b_ver = (
                _build_bailout_overlay_state(
                    steps, idx + 1, ovr_overlay, uses_scopes_cache
                )
                if (ovr_overlay is not None and not overrides_rebound)
                else (None, None, None)
            )
            return await _resume_from_plan_bailout(
                root_dependant=dependant,
                request=request,
                body=body,
                background_tasks=background_tasks,
                response=response,
                dependency_overrides_provider=dependency_overrides_provider,
                dependency_cache=dependency_cache,
                request_astack=request_astack,
                function_astack=function_astack,
                embed_body_fields=embed_body_fields,
                uses_scopes_cache=uses_scopes_cache,
                slots=slots,
                step=step,
                step_failed_errors=None,
                step_succeeded_val=solved,
                init_observed=b_obs,
                init_observed_matched=b_matched,
                init_ovr_verified=b_ver,
            )

    root = plan.root
    root_named = root.named_deps
    if root.is_pure_dep_only:
        if want_pos_args and root.pos_plan is not None:
            r_slots = root.pos_arg_slots
            return (
                [slots[s] for s in r_slots],
                None,
                background_tasks,
                response,
            )
        root_values: dict[str, Any] = {k: slots[s] for k, s in root_named}
        return SolvedDependency(
            values=root_values,
            errors=[],
            background_tasks=background_tasks,
            response=response,
            dependency_cache=dependency_cache if dependency_cache is not None else {},
        )

    if want_pos_args and root.pos_plan is not None:
        r_pk = root.root_pos_kind
        if r_pk == _ROOT_POS_SINGLE_PATH:
            req_type = type(request)
            if (
                (req_type is Request or req_type is WebSocket)
                and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
                and type(r_pp := request.scope.get("path_params")) is dict
            ):
                p_spec = root.pos_plan.path_binds[0][1]
                pf = p_spec.field
                pfi = p_spec.field_info
                pta = p_spec.type_adapter
                if (
                    type(pf) is ModelField
                    and "validate" not in pf.__dict__
                    and pf.field_info is pfi
                    and pf.config is p_spec.config
                    and pf.name == p_spec.field_name
                    and pf._type_adapter is pta
                    and pfi.default_factory is None
                    and pfi.alias == p_spec.expected_fi_alias
                    and pfi.validation_alias == p_spec.expected_fi_validation_alias
                    and pfi.annotation is p_spec.expected_annotation
                    and pfi.default is p_spec.expected_default
                    and (raw_p := r_pp.get(p_spec.alias)) is not None
                    and (
                        not p_spec.is_plain_str
                        or (
                            not pfi.metadata
                            and not pfi.validate_default
                            and type(raw_p) is str
                        )
                    )
                ):
                    p_err_r: list[Any] | None = None
                    p_val_r: Any = raw_p
                    if not p_spec.is_plain_str:
                        try:
                            if (
                                p_spec.validate_python is not None
                                and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                                and TypeAdapter.validate_python
                                is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                                and "validate_python" not in pta.__dict__
                                and pta.validator is p_spec.validator
                            ):
                                p_val_r = p_spec.validate_python(
                                    raw_p, from_attributes=True
                                )
                            else:
                                p_val_r = pta.validate_python(
                                    raw_p, from_attributes=True
                                )
                        except ValidationError as exc:
                            p_err_r = _regenerate_error_with_loc(
                                errors=exc.errors(include_url=False),
                                loc_prefix=(p_spec.in_value, p_spec.alias),
                            )
                    if p_err_r is not None:
                        return SolvedDependency(
                            values={},
                            errors=p_err_r,
                            background_tasks=background_tasks,
                            response=response,
                            dependency_cache=dependency_cache
                            if dependency_cache is not None
                            else {},
                        )
                    r_slots = root.pos_arg_slots
                    n_rs = len(r_slots)
                    if n_rs == 3:
                        rs0, rs1, rs2 = r_slots
                        return (
                            (
                                p_val_r if rs0 < 0 else slots[rs0],
                                p_val_r if rs1 < 0 else slots[rs1],
                                p_val_r if rs2 < 0 else slots[rs2],
                            ),
                            None,
                            background_tasks,
                            response,
                        )
                    if n_rs == 2:
                        rs0, rs1 = r_slots
                        return (
                            (
                                p_val_r if rs0 < 0 else slots[rs0],
                                p_val_r if rs1 < 0 else slots[rs1],
                            ),
                            None,
                            background_tasks,
                            response,
                        )
                    if n_rs == 1:
                        return ((p_val_r,), None, background_tasks, response)
                    return (
                        [p_val_r if s < 0 else slots[s] for s in r_slots],
                        None,
                        background_tasks,
                        response,
                    )
        elif r_pk == _ROOT_POS_SINGLE_BODY:
            assert root.pos_plan.body_bind is not None
            b_spec = root.pos_plan.body_bind[1]
            if _can_extract_fast_single_body(b_spec, body, embed_body_fields):
                bta = b_spec.type_adapter
                b_err_r: list[Any] | None = None
                b_val_r: Any = None
                try:
                    if (
                        b_spec.validate_python is not None
                        and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                        and TypeAdapter.validate_python
                        is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                        and "validate_python" not in bta.__dict__
                        and bta.validator is b_spec.validator
                    ):
                        b_val_r = b_spec.validate_python(body, from_attributes=True)
                    else:
                        b_val_r = bta.validate_python(body, from_attributes=True)
                except ValidationError as exc:
                    b_err_r = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=("body",),
                    )
                if b_err_r is not None:
                    return SolvedDependency(
                        values={},
                        errors=b_err_r,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                r_slots = root.pos_arg_slots
                n_rs = len(r_slots)
                if n_rs == 3:
                    rs0, rs1, rs2 = r_slots
                    return (
                        (
                            b_val_r if rs0 < 0 else slots[rs0],
                            b_val_r if rs1 < 0 else slots[rs1],
                            b_val_r if rs2 < 0 else slots[rs2],
                        ),
                        None,
                        background_tasks,
                        response,
                    )
                if n_rs == 2:
                    rs0, rs1 = r_slots
                    return (
                        (
                            b_val_r if rs0 < 0 else slots[rs0],
                            b_val_r if rs1 < 0 else slots[rs1],
                        ),
                        None,
                        background_tasks,
                        response,
                    )
                if n_rs == 1:
                    return ((b_val_r,), None, background_tasks, response)
                return (
                    [b_val_r if s < 0 else slots[s] for s in r_slots],
                    None,
                    background_tasks,
                    response,
                )
        elif r_pk == _ROOT_POS_MULTI_BODY:
            r_mb_plan = root.pos_plan
            assert r_mb_plan.multi_body_bind is not None
            mb_spec, mb_binds = r_mb_plan.multi_body_bind
            if _can_extract_fast_multi_body(mb_spec, body, embed_body_fields):
                r_args_mb: list[Any] = [None] * r_mb_plan.arity
                for arg_pos, slot_idx in r_mb_plan.slot_binds:
                    r_args_mb[arg_pos] = slots[slot_idx]
                mb_err_r = _validate_fast_multi_body_pos_committed(
                    mb_binds, body, r_args_mb
                )
                if mb_err_r is not None:
                    return SolvedDependency(
                        values={},
                        errors=mb_err_r,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                return (r_args_mb, None, background_tasks, response)
        elif r_pk == _ROOT_POS_SPECIAL_ONLY:
            r_pp_sp = root.pos_plan
            r_arity_sp = r_pp_sp.arity
            r_bg_p = r_pp_sp.bg_pos
            r_resp_p = r_pp_sp.resp_pos
            r_sec_p = r_pp_sp.sec_pos
            if r_arity_sp == 1 and r_bg_p == 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                return ((background_tasks,), None, background_tasks, response)
            if r_arity_sp == 1 and r_resp_p == 0:
                if response is None:
                    response = _create_empty_response()
                return ((response,), None, background_tasks, response)
            r_args_sp: list[Any] = [None] * r_arity_sp
            for arg_pos, slot_idx in r_pp_sp.slot_binds:
                r_args_sp[arg_pos] = slots[slot_idx]
            if r_bg_p >= 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                r_args_sp[r_bg_p] = background_tasks
            if r_resp_p >= 0:
                if response is None:
                    response = _create_empty_response()
                r_args_sp[r_resp_p] = response
            if r_sec_p >= 0:
                r_args_sp[r_sec_p] = _make_security_scopes(
                    root.oauth_scopes, root.oauth_scope_str
                )
            return (r_args_sp, None, background_tasks, response)
        else:
            r_pos_plan = root.pos_plan
            if r_pos_plan.fast_shape == _POS_SHAPE_PATH_BODY:
                r_pos_handled, r_pos_args, r_pos_errs = _extract_pos_path_body_args(
                    r_pos_plan,
                    request,
                    body,
                    embed_body_fields,
                    slots,
                )
            elif r_pos_plan.fast_shape == _POS_SHAPE_QUERY_MODEL_HEADER:
                (
                    r_pos_handled,
                    r_pos_args,
                    r_pos_errs,
                    cached_raw_h,
                ) = _extract_pos_query_model_header_args(
                    r_pos_plan,
                    request,
                    slots,
                    cached_raw_h,
                )
            else:
                (
                    r_pos_handled,
                    r_pos_args,
                    r_pos_errs,
                    background_tasks,
                    response,
                    cached_raw_h,
                ) = _extract_pos_call_args(
                    r_pos_plan,
                    request,
                    body,
                    embed_body_fields,
                    slots,
                    background_tasks,
                    response,
                    root.oauth_scopes,
                    root.oauth_scope_str,
                    cached_raw_h,
                )
            if r_pos_handled:
                if r_pos_errs is not None:
                    return SolvedDependency(
                        values={},
                        errors=r_pos_errs,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                assert r_pos_args is not None
                return (r_pos_args, None, background_tasks, response)

    root_vals: dict[str, Any] = (
        {k: slots[s] for k, s in root_named} if root_named else {}
    )
    root_errs: list[Any] = []
    if root.has_http_params:
        if root.path_params is not None:
            if root.fast_path is not None:
                handled, fpe = _extract_fast_path(root.fast_path, request, root_vals)
                if handled:
                    if fpe:
                        root_errs.extend(fpe)
                else:
                    pv, pe = request_params_to_args(
                        root.path_params, request.path_params
                    )
                    if pv:
                        root_vals.update(pv)
                    if pe:
                        root_errs.extend(pe)
            else:
                pv, pe = request_params_to_args(root.path_params, request.path_params)
                if pv:
                    root_vals.update(pv)
                if pe:
                    root_errs.extend(pe)
        if root.query_params is not None:
            handled = False
            fqe = None
            if (
                root.fast_empty_query is not None
                and type(req_scope := request.scope) is dict
                and type(qs := req_scope.get("query_string")) is bytes
                and not qs
            ):
                handled, fqe = _extract_fast_empty_query(
                    root.fast_empty_query, request, root_vals
                )
            if not handled and root.fast_query is not None:
                handled, fqe = _extract_fast_query(root.fast_query, request, root_vals)
            if handled:
                if fqe:
                    root_errs.extend(fqe)
            else:
                qv, qe = request_params_to_args(
                    root.query_params, _get_query_params_fast(request)
                )
                if qv:
                    root_vals.update(qv)
                if qe:
                    root_errs.extend(qe)
        if root.header_params is not None:
            if root.fast_headers is not None:
                if cached_raw_h is _MISSING:
                    cached_raw_h = _get_raw_headers_fast(request)
                handled, fhe = _extract_fast_headers(
                    root.fast_headers, request, root_vals, cached_raw_h
                )
                if handled:
                    if fhe:
                        root_errs.extend(fhe)
                else:
                    hv, he = request_params_to_args(root.header_params, request.headers)
                    if hv:
                        root_vals.update(hv)
                    if he:
                        root_errs.extend(he)
            else:
                hv, he = request_params_to_args(root.header_params, request.headers)
                if hv:
                    root_vals.update(hv)
                if he:
                    root_errs.extend(he)
        if root.cookie_params is not None:
            if root.fast_cookies is not None:
                handled_c, fce = _extract_fast_cookies(
                    root.fast_cookies, request, root_vals
                )
                if handled_c:
                    if fce:
                        root_errs.extend(fce)
                else:
                    cv, ce = request_params_to_args(
                        root.cookie_params, _get_cookies_fast(request)
                    )
                    if cv:
                        root_vals.update(cv)
                    if ce:
                        root_errs.extend(ce)
            else:
                cv, ce = request_params_to_args(
                    root.cookie_params, _get_cookies_fast(request)
                )
                if cv:
                    root_vals.update(cv)
                if ce:
                    root_errs.extend(ce)
        if root.body_params is not None:
            if root.fast_single_body is not None:
                handled, fbe = _extract_fast_single_body(
                    root.fast_single_body, body, embed_body_fields, root_vals
                )
                if handled:
                    if fbe:
                        root_errs.extend(fbe)
                else:
                    bv, be = await request_body_to_args(
                        body_fields=root.body_params,
                        received_body=body,
                        embed_body_fields=embed_body_fields,
                    )
                    if bv:
                        root_vals.update(bv)
                    if be:
                        root_errs.extend(be)
            elif root.fast_multi_body is not None:
                handled_mb, fmbe = _extract_fast_multi_body(
                    root.fast_multi_body, body, embed_body_fields, root_vals
                )
                if handled_mb:
                    if fmbe:
                        root_errs.extend(fmbe)
                else:
                    bv, be = await request_body_to_args(
                        body_fields=root.body_params,
                        received_body=body,
                        embed_body_fields=embed_body_fields,
                    )
                    if bv:
                        root_vals.update(bv)
                    if be:
                        root_errs.extend(be)
            elif root.fast_form is not None:
                handled_f, ffe = _extract_fast_form(root.fast_form, body, root_vals)
                if handled_f:
                    if ffe:
                        root_errs.extend(ffe)
                else:
                    bv, be = await request_body_to_args(
                        body_fields=root.body_params,
                        received_body=body,
                        embed_body_fields=embed_body_fields,
                    )
                    if bv:
                        root_vals.update(bv)
                    if be:
                        root_errs.extend(be)
            else:
                bv, be = await request_body_to_args(
                    body_fields=root.body_params,
                    received_body=body,
                    embed_body_fields=embed_body_fields,
                )
                if bv:
                    root_vals.update(bv)
                if be:
                    root_errs.extend(be)
    if root.has_special_params:
        if root.http_connection_param_name is not None:
            root_vals[root.http_connection_param_name] = request
        if root.request_param_name is not None and isinstance(request, Request):
            root_vals[root.request_param_name] = request
        elif root.websocket_param_name is not None and isinstance(request, WebSocket):
            root_vals[root.websocket_param_name] = request
        if root.background_tasks_param_name is not None:
            if background_tasks is None:
                background_tasks = _create_empty_background_tasks()
            root_vals[root.background_tasks_param_name] = background_tasks
        if root.response_param_name is not None:
            if response is None:
                response = _create_empty_response()
            root_vals[root.response_param_name] = response
        if root.security_scopes_param_name is not None:
            root_vals[root.security_scopes_param_name] = _make_security_scopes(
                root.oauth_scopes, root.oauth_scope_str
            )
    return SolvedDependency(
        values=root_vals,
        errors=root_errs,
        background_tasks=background_tasks,
        response=response,
        dependency_cache=dependency_cache if dependency_cache is not None else {},
    )


@overload
def _execute_compiled_plan_sync(
    plan: _CompiledSolvePlan,
    request: Request | WebSocket | None,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    embed_body_fields: bool,
    need_dependency_cache: bool = True,
    want_pos_args: Literal[False] = False,
) -> SolvedDependency | None: ...


@overload
def _execute_compiled_plan_sync(
    plan: _CompiledSolvePlan,
    request: Request | WebSocket | None,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    embed_body_fields: bool,
    need_dependency_cache: bool,
    want_pos_args: Literal[True],
) -> SolvedDependency | _PosSolvedTuple | None: ...


@overload
def _execute_compiled_plan_sync(
    plan: _CompiledSolvePlan,
    request: Request | WebSocket | None,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    embed_body_fields: bool,
    need_dependency_cache: bool = True,
    *,
    want_pos_args: Literal[True],
) -> SolvedDependency | _PosSolvedTuple | None: ...


def _execute_compiled_plan_sync(
    plan: _CompiledSolvePlan,
    request: Request | WebSocket | None,
    body: Any,
    background_tasks: StarletteBackgroundTasks | None,
    response: Response | None,
    overrides: Any | None,
    dependency_overrides_provider: Any | None,
    embed_body_fields: bool,
    need_dependency_cache: bool = True,
    want_pos_args: bool = False,
) -> SolvedDependency | _PosSolvedTuple | None:
    if plan.is_empty:
        if want_pos_args and plan.root.pos_plan is not None:
            return ([], None, background_tasks, response)
        return SolvedDependency(
            values={},
            errors=[],
            background_tasks=background_tasks,
            response=response,
            dependency_cache={},
        )
    root = plan.root
    if not plan.needs_request:
        if (
            want_pos_args
            and root.pos_plan is not None
            and root.root_pos_kind == _ROOT_POS_SPECIAL_ONLY
        ):
            r_pp_nr = root.pos_plan
            r_arity_nr = r_pp_nr.arity
            r_bg_p_nr = r_pp_nr.bg_pos
            r_resp_p_nr = r_pp_nr.resp_pos
            r_sec_p_nr = r_pp_nr.sec_pos
            if r_arity_nr == 1 and r_bg_p_nr == 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                return ((background_tasks,), None, background_tasks, response)
            if r_arity_nr == 1 and r_resp_p_nr == 0:
                if response is None:
                    response = _create_empty_response()
                return ((response,), None, background_tasks, response)
            r_args_nr: list[Any] = [None] * r_arity_nr
            if r_bg_p_nr >= 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                r_args_nr[r_bg_p_nr] = background_tasks
            if r_resp_p_nr >= 0:
                if response is None:
                    response = _create_empty_response()
                r_args_nr[r_resp_p_nr] = response
            if r_sec_p_nr >= 0:
                r_args_nr[r_sec_p_nr] = _make_security_scopes(
                    root.oauth_scopes, root.oauth_scope_str
                )
            return (r_args_nr, None, background_tasks, response)
        root_vals_nr: dict[str, Any] = {}
        if root.background_tasks_param_name is not None:
            if background_tasks is None:
                background_tasks = _create_empty_background_tasks()
            root_vals_nr[root.background_tasks_param_name] = background_tasks
        if root.response_param_name is not None:
            if response is None:
                response = _create_empty_response()
            root_vals_nr[root.response_param_name] = response
        if root.security_scopes_param_name is not None:
            root_vals_nr[root.security_scopes_param_name] = _make_security_scopes(
                root.oauth_scopes, root.oauth_scope_str
            )
        return SolvedDependency(
            values=root_vals_nr,
            errors=[],
            background_tasks=background_tasks,
            response=response,
            dependency_cache={},
        )
    if request is None:
        return None
    steps = plan.steps
    if steps and type(request) not in (Request, WebSocket):
        return None
    root_fast_body = root.fast_single_body
    root_fast_multi_body = root.fast_multi_body
    root_fast_form = root.fast_form
    root_body_prechecked = False
    root_form_prechecked = False
    if root.body_params is not None:
        if root_fast_body is not None:
            if steps or not want_pos_args or root.pos_plan is None:
                if not _can_extract_fast_single_body(
                    root_fast_body, body, embed_body_fields
                ):
                    return None
                root_body_prechecked = True
        elif root_fast_multi_body is not None:
            if steps or not want_pos_args or root.pos_plan is None:
                if not _can_extract_fast_multi_body(
                    root_fast_multi_body, body, embed_body_fields
                ):
                    return None
                root_body_prechecked = True
        elif root_fast_form is not None:
            if (
                steps
                or not want_pos_args
                or root.pos_plan is None
                or root.root_pos_kind != _ROOT_POS_GENERAL
            ):
                if not _can_extract_fast_form(root_fast_form, body):
                    return None
                root_form_prechecked = True
        else:
            return None
    if steps:
        for pre_step in steps:
            pre_oa = pre_step.fast_oauth2_form
            if pre_oa is not None and not _can_solve_fast_oauth2_form(
                pre_oa, pre_step.call, body
            ):
                return None

    cached_raw_h: Any = _MISSING
    dependency_cache: dict[DependencyCacheKey, Any] | None = (
        {} if need_dependency_cache else None
    )
    if steps:
        plan_version = plan.plan_version
        has_untracked = bool(plan.untracked_lists)
        n_steps = len(steps)
        slots: list[Any] = [None] * n_steps
        for idx, step in enumerate(steps):
            fast_sec = step.fast_security
            if fast_sec is not None:
                if fast_sec.uses_raw_headers:
                    if cached_raw_h is _MISSING:
                        cached_raw_h = _get_raw_headers_fast(request)
                    if cached_raw_h is None:
                        return None
                    handled_sec, solved_sec = fast_sec.solver(
                        fast_sec, request, cached_raw_h
                    )
                else:
                    if (
                        fast_sec.kind == _FAST_SEC_COOKIE
                        and not _can_get_cookies_fast(request)
                    ) or (
                        fast_sec.kind == _FAST_SEC_QUERY
                        and not _can_get_query_param_value_fast(request)
                    ):
                        return None
                    handled_sec, solved_sec = fast_sec.solver(fast_sec, request, None)
                    cached_raw_h = _MISSING
                if not handled_sec:
                    return None
                slots[idx] = solved_sec
                if dependency_cache is not None and step.write_cache:
                    dependency_cache[step.cache_key] = solved_sec
            else:
                fast_oa = step.fast_oauth2_form
                if fast_oa is None:
                    return None
                solved_oa, errs_oa = _solve_fast_oauth2_form_committed(fast_oa, body)
                if errs_oa is not None:
                    if idx == n_steps - 1 and root.is_pure_dep_only:
                        return SolvedDependency(
                            values={},
                            errors=errs_oa,
                            background_tasks=background_tasks,
                            response=response,
                            dependency_cache=dependency_cache
                            if dependency_cache is not None
                            else {},
                        )
                    return None
                slots[idx] = solved_oa
                if dependency_cache is not None and step.write_cache:
                    dependency_cache[step.cache_key] = solved_oa
            if (
                (
                    overrides
                    and (
                        type(overrides) is not dict
                        or plan.hashable_step_calls is None
                        or not _overrides_disjoint(overrides, plan.hashable_step_calls)
                    )
                )
                or (
                    dependency_overrides_provider
                    and dependency_overrides_provider.dependency_overrides
                    is not overrides
                )
                or _solve_dependant is not _DEFAULT_SOLVE_DEPENDANT
                or plan_version != _dep_models._DEPENDANT_PLAN_VERSION
                or (has_untracked and not _plan_is_valid(plan))
            ):
                return None
        root_named = root.named_deps
        if root.is_pure_dep_only:
            if want_pos_args and root.pos_plan is not None:
                return (
                    [slots[s] for s in root.pos_arg_slots],
                    None,
                    background_tasks,
                    response,
                )
            return SolvedDependency(
                values={k: slots[s] for k, s in root_named},
                errors=[],
                background_tasks=background_tasks,
                response=response,
                dependency_cache=dependency_cache
                if dependency_cache is not None
                else {},
            )
    else:
        slots = []
        root_named = root.named_deps

    if want_pos_args and root.pos_plan is not None:
        r_pk = root.root_pos_kind
        if r_pk == _ROOT_POS_SINGLE_PATH:
            req_type = type(request)
            if (
                (req_type is Request or req_type is WebSocket)
                and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
                and type(r_pp := request.scope.get("path_params")) is dict
            ):
                p_spec = root.pos_plan.path_binds[0][1]
                pf = p_spec.field
                pfi = p_spec.field_info
                pta = p_spec.type_adapter
                if (
                    type(pf) is ModelField
                    and "validate" not in pf.__dict__
                    and pf.field_info is pfi
                    and pf.config is p_spec.config
                    and pf.name == p_spec.field_name
                    and pf._type_adapter is pta
                    and pfi.default_factory is None
                    and pfi.alias == p_spec.expected_fi_alias
                    and pfi.validation_alias == p_spec.expected_fi_validation_alias
                    and pfi.annotation is p_spec.expected_annotation
                    and pfi.default is p_spec.expected_default
                    and (raw_p := r_pp.get(p_spec.alias)) is not None
                    and (
                        not p_spec.is_plain_str
                        or (
                            not pfi.metadata
                            and not pfi.validate_default
                            and type(raw_p) is str
                        )
                    )
                ):
                    p_err_r: list[Any] | None = None
                    p_val_r: Any = raw_p
                    if not p_spec.is_plain_str:
                        try:
                            if (
                                p_spec.validate_python is not None
                                and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                                and TypeAdapter.validate_python
                                is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                                and "validate_python" not in pta.__dict__
                                and pta.validator is p_spec.validator
                            ):
                                p_val_r = p_spec.validate_python(
                                    raw_p, from_attributes=True
                                )
                            else:
                                p_val_r = pta.validate_python(
                                    raw_p, from_attributes=True
                                )
                        except ValidationError as exc:
                            p_err_r = _regenerate_error_with_loc(
                                errors=exc.errors(include_url=False),
                                loc_prefix=(p_spec.in_value, p_spec.alias),
                            )
                    if p_err_r is not None:
                        return SolvedDependency(
                            values={},
                            errors=p_err_r,
                            background_tasks=background_tasks,
                            response=response,
                            dependency_cache=dependency_cache
                            if dependency_cache is not None
                            else {},
                        )
                    r_slots = root.pos_arg_slots
                    n_rs = len(r_slots)
                    if n_rs == 3:
                        rs0, rs1, rs2 = r_slots
                        return (
                            (
                                p_val_r if rs0 < 0 else slots[rs0],
                                p_val_r if rs1 < 0 else slots[rs1],
                                p_val_r if rs2 < 0 else slots[rs2],
                            ),
                            None,
                            background_tasks,
                            response,
                        )
                    if n_rs == 2:
                        rs0, rs1 = r_slots
                        return (
                            (
                                p_val_r if rs0 < 0 else slots[rs0],
                                p_val_r if rs1 < 0 else slots[rs1],
                            ),
                            None,
                            background_tasks,
                            response,
                        )
                    if n_rs == 1:
                        return ((p_val_r,), None, background_tasks, response)
                    return (
                        [p_val_r if s < 0 else slots[s] for s in r_slots],
                        None,
                        background_tasks,
                        response,
                    )
        elif r_pk == _ROOT_POS_SINGLE_BODY:
            assert root.pos_plan.body_bind is not None
            b_spec = root.pos_plan.body_bind[1]
            if _can_extract_fast_single_body(b_spec, body, embed_body_fields):
                bta = b_spec.type_adapter
                b_err_r: list[Any] | None = None
                b_val_r: Any = None
                try:
                    if (
                        b_spec.validate_python is not None
                        and _CAN_FAST_TYPE_ADAPTER_VALIDATE
                        and TypeAdapter.validate_python
                        is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                        and "validate_python" not in bta.__dict__
                        and bta.validator is b_spec.validator
                    ):
                        b_val_r = b_spec.validate_python(body, from_attributes=True)
                    else:
                        b_val_r = bta.validate_python(body, from_attributes=True)
                except ValidationError as exc:
                    b_err_r = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=("body",),
                    )
                if b_err_r is not None:
                    return SolvedDependency(
                        values={},
                        errors=b_err_r,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                r_slots = root.pos_arg_slots
                n_rs = len(r_slots)
                if n_rs == 3:
                    rs0, rs1, rs2 = r_slots
                    return (
                        (
                            b_val_r if rs0 < 0 else slots[rs0],
                            b_val_r if rs1 < 0 else slots[rs1],
                            b_val_r if rs2 < 0 else slots[rs2],
                        ),
                        None,
                        background_tasks,
                        response,
                    )
                if n_rs == 2:
                    rs0, rs1 = r_slots
                    return (
                        (
                            b_val_r if rs0 < 0 else slots[rs0],
                            b_val_r if rs1 < 0 else slots[rs1],
                        ),
                        None,
                        background_tasks,
                        response,
                    )
                if n_rs == 1:
                    return ((b_val_r,), None, background_tasks, response)
                return (
                    [b_val_r if s < 0 else slots[s] for s in r_slots],
                    None,
                    background_tasks,
                    response,
                )
            return None
        elif r_pk == _ROOT_POS_MULTI_BODY:
            r_mb_plan = root.pos_plan
            assert r_mb_plan.multi_body_bind is not None
            mb_spec, mb_binds = r_mb_plan.multi_body_bind
            if _can_extract_fast_multi_body(mb_spec, body, embed_body_fields):
                r_args_mb: list[Any] = [None] * r_mb_plan.arity
                for arg_pos, slot_idx in r_mb_plan.slot_binds:
                    r_args_mb[arg_pos] = slots[slot_idx]
                mb_err_r = _validate_fast_multi_body_pos_committed(
                    mb_binds, body, r_args_mb
                )
                if mb_err_r is not None:
                    return SolvedDependency(
                        values={},
                        errors=mb_err_r,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                return (r_args_mb, None, background_tasks, response)
            return None
        elif r_pk == _ROOT_POS_SPECIAL_ONLY:
            r_pp_sp = root.pos_plan
            r_arity_sp = r_pp_sp.arity
            r_bg_p = r_pp_sp.bg_pos
            r_resp_p = r_pp_sp.resp_pos
            r_sec_p = r_pp_sp.sec_pos
            if r_arity_sp == 1 and r_bg_p == 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                return ((background_tasks,), None, background_tasks, response)
            if r_arity_sp == 1 and r_resp_p == 0:
                if response is None:
                    response = _create_empty_response()
                return ((response,), None, background_tasks, response)
            r_args_sp: list[Any] = [None] * r_arity_sp
            for arg_pos, slot_idx in r_pp_sp.slot_binds:
                r_args_sp[arg_pos] = slots[slot_idx]
            if r_bg_p >= 0:
                if background_tasks is None:
                    background_tasks = _create_empty_background_tasks()
                r_args_sp[r_bg_p] = background_tasks
            if r_resp_p >= 0:
                if response is None:
                    response = _create_empty_response()
                r_args_sp[r_resp_p] = response
            if r_sec_p >= 0:
                r_args_sp[r_sec_p] = _make_security_scopes(
                    root.oauth_scopes, root.oauth_scope_str
                )
            return (r_args_sp, None, background_tasks, response)
        else:
            r_pos_plan = root.pos_plan
            if r_pos_plan.fast_shape == _POS_SHAPE_PATH_BODY:
                r_pos_handled, r_pos_args, r_pos_errs = _extract_pos_path_body_args(
                    r_pos_plan,
                    request,
                    body,
                    embed_body_fields,
                    slots,
                )
            elif r_pos_plan.fast_shape == _POS_SHAPE_QUERY_MODEL_HEADER:
                (
                    r_pos_handled,
                    r_pos_args,
                    r_pos_errs,
                    cached_raw_h,
                ) = _extract_pos_query_model_header_args(
                    r_pos_plan,
                    request,
                    slots,
                    cached_raw_h,
                )
            else:
                (
                    r_pos_handled,
                    r_pos_args,
                    r_pos_errs,
                    background_tasks,
                    response,
                    cached_raw_h,
                ) = _extract_pos_call_args(
                    r_pos_plan,
                    request,
                    body,
                    embed_body_fields,
                    slots,
                    background_tasks,
                    response,
                    root.oauth_scopes,
                    root.oauth_scope_str,
                    cached_raw_h,
                )
            if r_pos_handled:
                if r_pos_errs is not None:
                    return SolvedDependency(
                        values={},
                        errors=r_pos_errs,
                        background_tasks=background_tasks,
                        response=response,
                        dependency_cache=dependency_cache
                        if dependency_cache is not None
                        else {},
                    )
                assert r_pos_args is not None
                return (r_pos_args, None, background_tasks, response)
            if (
                root_fast_body is not None
                and not root_body_prechecked
                and not _can_extract_fast_single_body(
                    root_fast_body, body, embed_body_fields
                )
            ):
                return None
            if (
                root_fast_multi_body is not None
                and not root_body_prechecked
                and not _can_extract_fast_multi_body(
                    root_fast_multi_body, body, embed_body_fields
                )
            ):
                return None
            if (
                root_fast_form is not None
                and not root_form_prechecked
                and not _can_extract_fast_form(root_fast_form, body)
            ):
                return None

    root_vals: dict[str, Any] = (
        {k: slots[s] for k, s in root_named} if root_named else {}
    )

    root_errs: list[Any] = []
    if root.has_http_params:
        if root.path_params is not None:
            if root.fast_path is not None:
                handled, fpe = _extract_fast_path(root.fast_path, request, root_vals)
                if handled:
                    if fpe:
                        root_errs.extend(fpe)
                else:
                    pv, pe = request_params_to_args(
                        root.path_params, request.path_params
                    )
                    if pv:
                        root_vals.update(pv)
                    if pe:
                        root_errs.extend(pe)
            else:
                pv, pe = request_params_to_args(root.path_params, request.path_params)
                if pv:
                    root_vals.update(pv)
                if pe:
                    root_errs.extend(pe)
        if root.query_params is not None:
            handled = False
            fqe: list[Any] | None = None
            if (
                root.fast_empty_query is not None
                and type(req_scope := request.scope) is dict
                and type(qs := req_scope.get("query_string")) is bytes
                and not qs
            ):
                handled, fqe = _extract_fast_empty_query(
                    root.fast_empty_query, request, root_vals
                )
            if not handled and root.fast_query is not None:
                handled, fqe = _extract_fast_query(root.fast_query, request, root_vals)
            if handled:
                if fqe:
                    root_errs.extend(fqe)
            else:
                qv, qe = request_params_to_args(
                    root.query_params, _get_query_params_fast(request)
                )
                if qv:
                    root_vals.update(qv)
                if qe:
                    root_errs.extend(qe)
        if root.header_params is not None:
            if root.fast_headers is not None:
                if cached_raw_h is _MISSING:
                    cached_raw_h = _get_raw_headers_fast(request)
                handled, fhe = _extract_fast_headers(
                    root.fast_headers, request, root_vals, cached_raw_h
                )
                if handled:
                    if fhe:
                        root_errs.extend(fhe)
                else:
                    hv, he = request_params_to_args(root.header_params, request.headers)
                    if hv:
                        root_vals.update(hv)
                    if he:
                        root_errs.extend(he)
            else:
                hv, he = request_params_to_args(root.header_params, request.headers)
                if hv:
                    root_vals.update(hv)
                if he:
                    root_errs.extend(he)
        if root.cookie_params is not None:
            if root.fast_cookies is not None:
                handled_c, fce = _extract_fast_cookies(
                    root.fast_cookies, request, root_vals
                )
                if handled_c:
                    if fce:
                        root_errs.extend(fce)
                else:
                    cv, ce = request_params_to_args(
                        root.cookie_params, _get_cookies_fast(request)
                    )
                    if cv:
                        root_vals.update(cv)
                    if ce:
                        root_errs.extend(ce)
            else:
                cv, ce = request_params_to_args(
                    root.cookie_params, _get_cookies_fast(request)
                )
                if cv:
                    root_vals.update(cv)
                if ce:
                    root_errs.extend(ce)
        if root_fast_body is not None:
            fbe = _validate_fast_single_body_committed(root_fast_body, body, root_vals)
            if fbe:
                root_errs.extend(fbe)
        elif root_fast_multi_body is not None:
            fmbe = _validate_fast_multi_body_committed(
                root_fast_multi_body, body, root_vals
            )
            if fmbe:
                root_errs.extend(fmbe)
        elif root_fast_form is not None:
            ffe = _validate_fast_form_committed(root_fast_form, body, root_vals)
            if ffe:
                root_errs.extend(ffe)
    if root.has_special_params:
        if root.http_connection_param_name is not None:
            root_vals[root.http_connection_param_name] = request
        if root.request_param_name is not None and isinstance(request, Request):
            root_vals[root.request_param_name] = request
        elif root.websocket_param_name is not None and isinstance(request, WebSocket):
            root_vals[root.websocket_param_name] = request
        if root.background_tasks_param_name is not None:
            if background_tasks is None:
                background_tasks = _create_empty_background_tasks()
            root_vals[root.background_tasks_param_name] = background_tasks
        if root.response_param_name is not None:
            if response is None:
                response = _create_empty_response()
            root_vals[root.response_param_name] = response
        if root.security_scopes_param_name is not None:
            root_vals[root.security_scopes_param_name] = _make_security_scopes(
                root.oauth_scopes, root.oauth_scope_str
            )
    return SolvedDependency(
        values=root_vals,
        errors=root_errs,
        background_tasks=background_tasks,
        response=response,
        dependency_cache=dependency_cache if dependency_cache is not None else {},
    )


async def solve_dependencies(
    *,
    request: Request | WebSocket,
    dependant: Dependant,
    body: Any = Undefined,
    background_tasks: StarletteBackgroundTasks | None = None,
    response: Response | None = None,
    dependency_overrides_provider: Any | None = None,
    dependency_cache: dict[DependencyCacheKey, Any] | None = None,
    # TODO: remove this parameter later, no longer used, not removing it yet as some
    # people might be monkey patching this function (although that's not supported)
    async_exit_stack: AsyncExitStack,
    embed_body_fields: bool,
    _uses_scopes_cache: _UsesScopesCache | None = None,
    _call_stack: tuple[Callable[..., Any], ...] = (),
) -> SolvedDependency:
    request_astack = request.scope.get("fastapi_inner_astack")
    assert isinstance(request_astack, AsyncExitStack), (
        "fastapi_inner_astack not found in request scope"
    )
    function_astack = request.scope.get("fastapi_function_astack")
    assert isinstance(function_astack, AsyncExitStack), (
        "fastapi_function_astack not found in request scope"
    )
    overrides = (
        dependency_overrides_provider.dependency_overrides
        if dependency_overrides_provider and dependant.dependencies
        else None
    )
    if (
        dependency_cache is None
        and not _call_stack
        and _solve_dependant is _DEFAULT_SOLVE_DEPENDANT
        and (overrides is None or type(overrides) is dict)
    ):
        root_rt = _get_dependant_runtime_cache(
            dependant=dependant,
            uses_scopes_cache=_uses_scopes_cache,
        )
        cached_plan = root_rt.solve_plan
        if (
            isinstance(cached_plan, _CompiledSolvePlan)
            and cached_plan.plan_version == _dep_models._DEPENDANT_PLAN_VERSION
            and (not cached_plan.untracked_lists or _plan_is_valid(cached_plan))
        ):
            if cached_plan.is_empty:
                return SolvedDependency(
                    values={},
                    errors=[],
                    background_tasks=background_tasks,
                    response=response,
                    dependency_cache={},
                )
            if (
                overrides is None
                or not overrides
                or (
                    cached_plan.hashable_step_calls is not None
                    and _can_use_compiled_plan_overrides(overrides, cached_plan)
                )
            ):
                if cached_plan.is_sync_only and (
                    not overrides
                    or (
                        cached_plan.hashable_step_calls is not None
                        and _overrides_disjoint(
                            overrides, cached_plan.hashable_step_calls
                        )
                    )
                ):
                    sync_solved = _execute_compiled_plan_sync(
                        plan=cached_plan,
                        request=request,
                        body=body,
                        background_tasks=background_tasks,
                        response=response,
                        overrides=overrides,
                        dependency_overrides_provider=dependency_overrides_provider,
                        embed_body_fields=embed_body_fields,
                    )
                    if sync_solved is not None:
                        return sync_solved
                    overrides = (
                        dependency_overrides_provider.dependency_overrides
                        if dependency_overrides_provider and dependant.dependencies
                        else None
                    )
                    if not (
                        (
                            overrides is None
                            or (
                                type(overrides) is dict
                                and (
                                    not overrides
                                    or (
                                        cached_plan.hashable_step_calls is not None
                                        and _can_use_compiled_plan_overrides(
                                            overrides, cached_plan
                                        )
                                    )
                                )
                            )
                        )
                        and _solve_dependant is _DEFAULT_SOLVE_DEPENDANT
                        and cached_plan.plan_version
                        == _dep_models._DEPENDANT_PLAN_VERSION
                        and (
                            not cached_plan.untracked_lists
                            or _plan_is_valid(cached_plan)
                        )
                    ):
                        cached_plan = None
                if isinstance(cached_plan, _CompiledSolvePlan):
                    return await _execute_compiled_plan(
                        plan=cached_plan,
                        dependant=dependant,
                        request=request,
                        body=body,
                        background_tasks=background_tasks,
                        response=response,
                        overrides=overrides,
                        dependency_overrides_provider=dependency_overrides_provider,
                        request_astack=request_astack,
                        function_astack=function_astack,
                        embed_body_fields=embed_body_fields,
                        uses_scopes_cache=_uses_scopes_cache,
                    )
        else:
            pre_version = _dep_models._DEPENDANT_PLAN_VERSION
            if not (
                isinstance(cached_plan, tuple)
                and len(cached_plan) == 2
                and cached_plan[0] is _UNCOMPILABLE_PLAN
                and cached_plan[1] == pre_version
            ):
                compiled = _compile_solve_plan(dependant, _uses_scopes_cache)
                if compiled is not None:
                    if _dep_models._DEPENDANT_PLAN_VERSION == compiled.plan_version:
                        object.__setattr__(root_rt, "solve_plan", compiled)
                        if compiled.is_empty:
                            return SolvedDependency(
                                values={},
                                errors=[],
                                background_tasks=background_tasks,
                                response=response,
                                dependency_cache={},
                            )
                        if (
                            overrides is None
                            or not overrides
                            or (
                                compiled.hashable_step_calls is not None
                                and _can_use_compiled_plan_overrides(
                                    overrides, compiled
                                )
                            )
                        ):
                            if compiled.is_sync_only and (
                                not overrides
                                or (
                                    compiled.hashable_step_calls is not None
                                    and _overrides_disjoint(
                                        overrides, compiled.hashable_step_calls
                                    )
                                )
                            ):
                                sync_solved = _execute_compiled_plan_sync(
                                    plan=compiled,
                                    request=request,
                                    body=body,
                                    background_tasks=background_tasks,
                                    response=response,
                                    overrides=overrides,
                                    dependency_overrides_provider=dependency_overrides_provider,
                                    embed_body_fields=embed_body_fields,
                                )
                                if sync_solved is not None:
                                    return sync_solved
                                overrides = (
                                    dependency_overrides_provider.dependency_overrides
                                    if dependency_overrides_provider
                                    and dependant.dependencies
                                    else None
                                )
                                if not (
                                    (
                                        overrides is None
                                        or (
                                            type(overrides) is dict
                                            and (
                                                not overrides
                                                or (
                                                    compiled.hashable_step_calls
                                                    is not None
                                                    and _can_use_compiled_plan_overrides(
                                                        overrides,
                                                        compiled,
                                                    )
                                                )
                                            )
                                        )
                                    )
                                    and _solve_dependant is _DEFAULT_SOLVE_DEPENDANT
                                    and compiled.plan_version
                                    == _dep_models._DEPENDANT_PLAN_VERSION
                                    and (
                                        not compiled.untracked_lists
                                        or _plan_is_valid(compiled)
                                    )
                                ):
                                    compiled = None
                            if compiled is not None:
                                return await _execute_compiled_plan(
                                    plan=compiled,
                                    dependant=dependant,
                                    request=request,
                                    body=body,
                                    background_tasks=background_tasks,
                                    response=response,
                                    overrides=overrides,
                                    dependency_overrides_provider=dependency_overrides_provider,
                                    request_astack=request_astack,
                                    function_astack=function_astack,
                                    embed_body_fields=embed_body_fields,
                                    uses_scopes_cache=_uses_scopes_cache,
                                )
                elif _dep_models._DEPENDANT_PLAN_VERSION == pre_version:
                    object.__setattr__(
                        root_rt,
                        "solve_plan",
                        (_UNCOMPILABLE_PLAN, pre_version),
                    )
    if (
        not dependant.dependencies
        and not dependant.path_params
        and not dependant.query_params
        and not dependant.header_params
        and not dependant.cookie_params
        and not dependant.body_params
        and not dependant.http_connection_param_name
        and not dependant.request_param_name
        and not dependant.websocket_param_name
        and not dependant.background_tasks_param_name
        and not dependant.response_param_name
        and not dependant.security_scopes_param_name
    ):
        return SolvedDependency(
            values={},
            errors=[],
            background_tasks=background_tasks,
            response=response,
            dependency_cache={} if dependency_cache is None else dependency_cache,
        )
    if dependency_cache is None:
        dependency_cache = {}
    solve_state: list[Any] = [
        set(dependency_cache) if dependency_cache else None,
        None,
        None,
        None,
        False,
        list(_call_stack) if _call_stack else None,
        {id(c) for c in _call_stack} if _call_stack else None,
        None,
        None,
        overrides,
    ]
    values, errors, background_tasks, response, _ = await _solve_dependant(
        request=request,
        dependant=dependant,
        body=body,
        background_tasks=background_tasks,
        response=response,
        overrides=overrides,
        dependency_overrides_provider=dependency_overrides_provider,
        dependency_cache=dependency_cache,
        request_astack=request_astack,
        function_astack=function_astack,
        embed_body_fields=embed_body_fields,
        uses_scopes_cache=_uses_scopes_cache,
        solve_state=solve_state,
    )
    return SolvedDependency(
        values=values if values is not None else {},
        errors=errors if errors is not None else [],
        background_tasks=background_tasks,
        response=response,
        dependency_cache=dependency_cache,
    )


_IMMUTABLE_DEFAULT_TYPES: frozenset[type[Any]] = frozenset(
    {int, str, float, bool, bytes}
)
_DEFAULT_ENUM_DEEPCOPY: Any = getattr(Enum, "__deepcopy__", None)


def _is_immutable_default(default: Any) -> bool:
    return (
        default is None
        or type(default) in _IMMUTABLE_DEFAULT_TYPES
        or (
            isinstance(default, Enum)
            and _DEFAULT_ENUM_DEEPCOPY is not None
            and getattr(type(default), "__deepcopy__", None) is _DEFAULT_ENUM_DEEPCOPY
            and "__deepcopy__" not in getattr(default, "__dict__", ())
        )
    )


def _validate_value_with_model_field(
    *, field: ModelField, value: Any, values: dict[str, Any], loc: tuple[str, ...]
) -> tuple[Any, list[Any]]:
    if value is Undefined:
        if field.field_info.is_required():
            return None, [get_missing_field_error(loc=loc)]
        default = field.default
        if _is_immutable_default(default):
            value = default
        else:
            value = deepcopy(default)
        if not field.field_info.validate_default:
            return value, []
    return field.validate(value, values, loc=loc)


def _is_json_field(field: ModelField) -> bool:
    return any(type(item) is Json for item in field.field_info.metadata)


_ParamModelEntry = tuple[
    ModelField,
    "_ParamFieldMeta",
    tuple[tuple[str, str], ...],
    str | None,
    str | None,
    str | None,
]


@dataclass(frozen=True, slots=True)
class _ParamModelPlan:
    model: type[BaseModel]
    core_schema: Any
    model_config: dict[str, Any]
    default_convert_underscores: bool
    has_field_metadata: bool
    entries: tuple[_ParamModelEntry, ...]
    own_names: frozenset[str]
    single_processed_keys: frozenset[str] | None
    header_aliases_static: dict[str, str] | None
    skip_extras: bool
    loc_by_alias: bool
    extra_in_allow_forbid: bool
    header_bytes_map: dict[bytes, tuple[str, bool]] | None = None


_EMPTY_FROZENSET: frozenset[str] = frozenset()


@dataclass(slots=True)
class _ParamFieldMeta:
    field_info: FieldInfo
    config: ConfigDict | None
    field_name: str
    annotation: Any
    field_alias: str | None
    validation_alias: Any
    type_adapter: Any
    param_model: type[BaseModel] | None
    is_json: bool
    is_sequence: bool
    aliases_default: tuple[tuple[str, str], ...]
    aliases_convert_underscores: tuple[tuple[str, str], ...]
    body_aliases: tuple[str, ...]
    single_request_alias: str | None
    single_loc: tuple[str, str] | None
    is_plain_str: bool
    immutable_default: Any
    in_value: str | None
    is_body: bool
    is_embed: bool
    is_file: bool
    is_bytes_file: bool
    is_bytes_seq_file: bool
    is_form_not_model: bool
    is_nullable_form_model: bool
    form_models: tuple[type[BaseModel], ...]
    param_model_plan: _ParamModelPlan | None = None
    param_model_header_plan: _ParamModelPlan | None = None


def _get_param_field_meta(field: ModelField) -> _ParamFieldMeta:
    meta: _ParamFieldMeta | None = field._param_meta
    field_info = field.field_info
    if (
        meta is not None
        and meta.field_info is field_info
        and meta.config is field.config
        and meta.field_name == field.name
        and meta.annotation is field_info.annotation
        and meta.field_alias == field_info.alias
        and meta.validation_alias == field_info.validation_alias
        and (
            not meta.is_body
            or meta.is_embed == bool(getattr(field_info, "embed", None))
        )
    ):
        return meta
    annotation = field_info.annotation
    is_json = _is_json_field(field)
    param_model = _get_param_model(field)
    is_sequence = field_annotation_is_sequence(annotation)
    aliases_default = tuple(_get_param_aliases(field, convert_underscores=False))
    aliases_convert_underscores = tuple(
        _get_param_aliases(field, convert_underscores=True)
    )
    body_aliases = (
        (aliases_default[0][0],)
        if len(aliases_default) == 1
        else tuple(alias for alias, _ in aliases_default)
    )
    in_value = field_info.in_.value if isinstance(field_info, params.Param) else None
    single_request_alias = aliases_default[0][1] if len(aliases_default) == 1 else None
    single_loc = (
        (in_value, single_request_alias)
        if in_value is not None and single_request_alias is not None
        else None
    )
    is_plain_str = (
        field.config is None
        and not field_info.metadata
        and field_info.default_factory is None
        and not field_info.validate_default
        and _is_plain_str_annotation(annotation)
        and _is_strict_plain_str_schema(
            getattr(field._type_adapter, "core_schema", None)
        )
    )
    if (
        not field_info.is_required()
        and field_info.default_factory is None
        and not field_info.validate_default
        and _is_immutable_default(field_info.default)
    ):
        immutable_default: Any = field_info.default
    else:
        immutable_default = _MISSING
    is_body = isinstance(field_info, params.Body)
    is_embed = bool(getattr(field_info, "embed", None))
    if is_body:
        is_file = isinstance(field_info, params.File)
        is_form = isinstance(field_info, params.Form)
        if is_form and not is_embed and not is_json:
            model = _get_model_type(annotation)
            if model is not None:
                form_models: tuple[type[BaseModel], ...] = (model,)
            else:
                form_models = tuple(_get_form_union_models(annotation))
        else:
            form_models = ()
        is_bytes_file = is_file and is_bytes_or_nonable_bytes_annotation(annotation)
        is_bytes_seq_file = is_file and is_bytes_sequence_annotation(annotation)
        is_form_not_model = (
            is_form
            and not form_models
            and not lenient_issubclass(annotation, BaseModel)
        )
        is_nullable_form_model = bool(form_models) and (
            type(None) in get_args(annotation)
        )
    else:
        is_file = False
        form_models = ()
        is_bytes_file = False
        is_bytes_seq_file = False
        is_form_not_model = False
        is_nullable_form_model = False
    meta = _ParamFieldMeta(
        field_info=field_info,
        config=field.config,
        field_name=field.name,
        annotation=annotation,
        field_alias=field_info.alias,
        validation_alias=field_info.validation_alias,
        type_adapter=field._type_adapter,
        param_model=param_model,
        is_json=is_json,
        is_sequence=is_sequence,
        aliases_default=aliases_default,
        aliases_convert_underscores=aliases_convert_underscores,
        body_aliases=body_aliases,
        single_request_alias=single_request_alias,
        single_loc=single_loc,
        is_plain_str=is_plain_str,
        immutable_default=immutable_default,
        in_value=in_value,
        is_body=is_body,
        is_embed=is_embed,
        is_file=is_file,
        is_bytes_file=is_bytes_file,
        is_bytes_seq_file=is_bytes_seq_file,
        is_form_not_model=is_form_not_model,
        is_nullable_form_model=is_nullable_form_model,
        form_models=form_models,
    )
    field._param_meta = meta
    return meta


def _classify_received_params(
    received_params: Mapping[str, Any],
) -> tuple[bool, bool, bool]:
    params_type = type(received_params)
    if params_type is QueryParams:
        return False, True, False
    if params_type is Headers:
        return True, True, False
    if params_type is dict:
        return False, False, False
    is_headers = isinstance(received_params, Headers)
    is_multidict = is_headers or isinstance(received_params, ImmutableMultiDict)
    is_form_data = isinstance(received_params, FormData)
    return is_headers, is_multidict, is_form_data


def _is_empty_file_input(value: Any) -> bool:
    # Browsers send an empty filename and content when no file is selected.
    return isinstance(value, UploadFile) and value.filename == "" and value.size == 0


def _get_multidict_value(
    field: ModelField,
    values: Mapping[str, Any],
    alias: str,
    *,
    _meta: _ParamFieldMeta | None = None,
    _is_multidict: bool | None = None,
    _is_form_data: bool | None = None,
) -> Any:
    if _meta is None:
        _meta = _get_param_field_meta(field)
    is_sequence = _meta.is_sequence
    if (not _meta.is_json) and is_sequence:
        if _is_multidict is None:
            _is_multidict = isinstance(values, (ImmutableMultiDict, Headers))
        if _is_multidict and (getlist := getattr(values, "getlist", None)) is not None:
            value = getlist(alias)
            if _is_form_data is None:
                _is_form_data = isinstance(values, FormData)
            if _is_form_data:
                value = [item for item in value if not _is_empty_file_input(item)]
        else:
            value = values.get(alias, None)
    else:
        value = values.get(alias, None)
    if value is None:
        # Apply defaults during validation, not while extracting request data.
        return Undefined
    if _is_form_data is None:
        _is_form_data = isinstance(values, FormData)
    if _is_form_data:
        if isinstance(value, str):
            if value == "":
                return Undefined
        elif not isinstance(value, list) and _is_empty_file_input(value):
            return Undefined
    if is_sequence and isinstance(value, Sized) and len(value) == 0:
        # Apply defaults during validation, not while extracting request data.
        return Undefined
    return value


def _get_multidict_extras(
    received_params: Mapping[str, Any],
    processed_keys: set[str] | frozenset[str],
) -> Iterator[tuple[str, Any]]:
    if isinstance(received_params, ImmutableMultiDict):
        # Unlike items(), multi_items() preserves duplicate query and form keys.
        items = received_params.multi_items()
    elif isinstance(received_params, Headers):
        # Headers.items() already includes every occurrence of each header.
        items = received_params.items()
    else:
        for key in received_params:
            if key not in processed_keys:
                yield key, received_params.get(key)
        return

    # Group repeated values once instead of scanning all entries for every key.
    grouped: dict[str, list[Any]] = {}
    for key, value in items:
        if key not in processed_keys:
            grouped.setdefault(key, []).append(value)
    for key, values in grouped.items():
        yield key, values[0] if len(values) == 1 else values


def _get_param_model_plan(
    model_field: ModelField,
    model_field_meta: _ParamFieldMeta,
    model: type[BaseModel],
    *,
    is_headers: bool,
    default_convert_underscores: bool,
) -> _ParamModelPlan:
    core_schema = getattr(model, "__pydantic_core_schema__", None)
    has_field_metadata = bool(model_field.field_info.metadata)
    cached = (
        model_field_meta.param_model_header_plan
        if is_headers
        else model_field_meta.param_model_plan
    )
    if (
        cached is not None
        and cached.model is model
        and cached.core_schema is core_schema
        and cached.model_config == model.model_config
        and cached.default_convert_underscores == default_convert_underscores
        and cached.has_field_metadata == has_field_metadata
    ):
        return cached

    fields_to_extract = get_cached_model_fields(model)
    entries_list: list[_ParamModelEntry] = []
    own_names_set: set[str] = set()
    static_processed_keys_set: set[str] = set()
    header_aliases_map: dict[str, str] = {}
    all_single_alias = True
    has_non_str_validation_alias = False
    has_field_without_config = False

    for field in fields_to_extract:
        field_meta = _get_param_field_meta(field)
        if field.config is None:
            has_field_without_config = True
        else:
            fresh_aliases_default = tuple(
                _get_param_aliases(field, convert_underscores=False)
            )
            fresh_aliases_convert = tuple(
                _get_param_aliases(field, convert_underscores=True)
            )
            if (
                field_meta.aliases_default != fresh_aliases_default
                or field_meta.aliases_convert_underscores != fresh_aliases_convert
            ):
                field._param_meta = None
                field_meta = _get_param_field_meta(field)
        validation_alias = field.field_info.validation_alias
        if validation_alias is not None and not isinstance(validation_alias, str):
            if not (
                isinstance(validation_alias, AliasChoices)
                and all(isinstance(choice, str) for choice in validation_alias.choices)
            ):
                has_non_str_validation_alias = True
        convert_underscores = is_headers and getattr(
            field.field_info, "convert_underscores", default_convert_underscores
        )
        aliases = (
            field_meta.aliases_convert_underscores
            if convert_underscores
            else field_meta.aliases_default
        )
        for _, name in aliases:
            own_names_set.add(name.lower() if is_headers else name)
        if len(aliases) == 1:
            single_alias: str | None = aliases[0][0]
            single_request_alias: str | None = aliases[0][1]
            assert single_alias is not None and single_request_alias is not None
            header_loc_alias: str | None = (
                single_request_alias
                if is_headers and single_alias != single_request_alias
                else None
            )
            if all_single_alias:
                if is_headers:
                    static_processed_keys_set.add(single_request_alias.lower())
                    if single_alias != single_request_alias:
                        static_processed_keys_set.add(single_alias.lower())
                    if header_loc_alias is not None:
                        header_aliases_map[field.name] = header_loc_alias
                else:
                    static_processed_keys_set.add(single_request_alias)
        else:
            all_single_alias = False
            single_alias = None
            single_request_alias = None
            header_loc_alias = None
        entries_list.append(
            (
                field,
                field_meta,
                aliases,
                single_alias,
                single_request_alias,
                header_loc_alias,
            )
        )

    model_config_snapshot: dict[str, Any] = dict(model.model_config)
    extra_policy = model_config_snapshot.get("extra", "ignore")
    pydantic_decorators = getattr(model, "__pydantic_decorators__", None)
    has_model_or_root_validators = (
        pydantic_decorators is None
        or bool(pydantic_decorators.model_validators)
        or bool(pydantic_decorators.root_validators)
    )
    inner_schema = core_schema.get("schema") if isinstance(core_schema, dict) else None
    is_plain_model_schema = (
        isinstance(core_schema, dict)
        and core_schema.get("type") == "model"
        and not core_schema.get("custom_init")
        and not core_schema.get("root_model")
        and isinstance(inner_schema, dict)
        and inner_schema.get("type") == "model-fields"
        and inner_schema.get("extra_behavior", "ignore") in (None, "ignore")
        and not inner_schema.get("extras_schema")
    )
    model_validates_by_name = bool(
        model_config_snapshot.get("validate_by_alias") is False
        or model_config_snapshot.get(
            "validate_by_name", model_config_snapshot.get("populate_by_name", False)
        )
    )
    single_processed_keys = (
        frozenset(static_processed_keys_set) if all_single_alias else None
    )
    skip_extras = (
        extra_policy == "ignore"
        and model_field.field_info.annotation is model
        and not has_field_metadata
        and not has_model_or_root_validators
        and is_plain_model_schema
        and not has_non_str_validation_alias
        and not (model_validates_by_name and has_field_without_config)
        and single_processed_keys is not None
    )
    header_bytes_map: dict[bytes, tuple[str, bool]] | None = None
    if is_headers and all_single_alias:
        hmap: dict[bytes, tuple[str, bool]] = {}
        hmap_ok = True
        for (
            _f,
            f_meta,
            _als,
            s_alias,
            s_req_alias,
            _h_loc,
        ) in entries_list:
            assert s_alias is not None and s_req_alias is not None
            if f_meta.is_json and f_meta.is_sequence:
                hmap_ok = False
                break
            try:
                key_b = s_req_alias.lower().encode("latin-1")
            except UnicodeEncodeError:
                hmap_ok = False
                break
            if key_b in hmap:
                hmap_ok = False
                break
            hmap[key_b] = (s_alias, f_meta.is_sequence)
        if hmap_ok:
            header_bytes_map = hmap

    plan = _ParamModelPlan(
        model=model,
        core_schema=core_schema,
        model_config=model_config_snapshot,
        default_convert_underscores=default_convert_underscores,
        has_field_metadata=has_field_metadata,
        entries=tuple(entries_list),
        own_names=frozenset(own_names_set),
        single_processed_keys=single_processed_keys,
        header_aliases_static=(
            header_aliases_map if all_single_alias and header_aliases_map else None
        ),
        skip_extras=skip_extras,
        loc_by_alias=bool(model_config_snapshot.get("loc_by_alias", True)),
        extra_in_allow_forbid=extra_policy in ("allow", "forbid"),
        header_bytes_map=header_bytes_map,
    )
    if is_headers:
        model_field_meta.param_model_header_plan = plan
    else:
        model_field_meta.param_model_plan = plan
    return plan


def _request_param_model_to_args(
    model_field: ModelField,
    model: type[BaseModel],
    received_params: Mapping[str, Any],
    *,
    _meta: _ParamFieldMeta | None = None,
    _is_headers: bool | None = None,
    _is_multidict: bool | None = None,
    _is_form_data: bool | None = None,
) -> tuple[Any, list[Any]]:
    if _meta is None:
        _meta = _get_param_field_meta(model_field)
    if _is_headers is None or _is_multidict is None or _is_form_data is None:
        is_headers, is_multidict, is_form_data = _classify_received_params(
            received_params
        )
    else:
        is_headers = _is_headers
        is_multidict = _is_multidict
        is_form_data = _is_form_data

    default_convert_underscores = getattr(
        model_field.field_info, "convert_underscores", True
    )
    plan = _get_param_model_plan(
        model_field,
        _meta,
        model,
        is_headers=is_headers,
        default_convert_underscores=default_convert_underscores,
    )
    params_to_process: dict[str, Any] = {}
    qp_dict: dict[str, str] | None = (
        received_params._dict
        if (
            _CAN_FAST_QUERY_PARAMS
            and type(received_params) is _DEFAULT_QUERY_PARAMS
            and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
            and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
            and "get" not in received_params.__dict__
        )
        else None
    )

    if plan.single_processed_keys is not None:
        if (
            is_headers
            and plan.header_bytes_map is not None
            and _CAN_FAST_HEADERS
            and Headers is _DEFAULT_HEADERS
            and type(received_params) is _DEFAULT_HEADERS
            and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
            and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
            and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
            and "get" not in received_params.__dict__
            and "getlist" not in received_params.__dict__
            and "__getitem__" not in received_params.__dict__
        ):
            params_to_process = _extract_raw_header_model_params(
                received_params._list, plan.header_bytes_map
            )
        else:
            for (
                field,
                field_meta,
                _aliases,
                single_alias,
                single_request_alias,
                _header_loc_alias,
            ) in plan.entries:
                assert single_alias is not None and single_request_alias is not None
                if qp_dict is not None and not field_meta.is_sequence:
                    value: Any = qp_dict.get(single_request_alias, Undefined)
                else:
                    value = _get_multidict_value(
                        field,
                        received_params,
                        alias=single_request_alias,
                        _meta=field_meta,
                        _is_multidict=is_multidict,
                        _is_form_data=is_form_data,
                    )
                if value is not Undefined:
                    params_to_process[single_alias] = value
        header_aliases = plan.header_aliases_static
        if not plan.skip_extras:
            # Let each model apply its extra policy to all remaining inputs.
            params_to_process.update(
                _get_multidict_extras(received_params, plan.single_processed_keys)
            )
    else:
        header_aliases_dynamic: dict[str, str] = {}
        processed_keys: set[str] = set()
        for (
            field,
            field_meta,
            aliases,
            single_alias,
            single_request_alias,
            _header_loc_alias,
        ) in plan.entries:
            if single_alias is not None and single_request_alias is not None:
                alias = single_alias
                request_alias = single_request_alias
            else:
                alias, request_alias = next(
                    (pair for pair in aliases if pair[1] in received_params),
                    aliases[0],
                )
            # Only reshape the selected alias. Unused choices can be extra fields
            # or aliases used by other fields with different types.
            value = _get_multidict_value(
                field,
                received_params,
                alias=request_alias,
                _meta=field_meta,
                _is_multidict=is_multidict,
                _is_form_data=is_form_data,
            )
            if value is not Undefined:
                params_to_process[alias] = value
            if is_headers:
                processed_keys.add(request_alias.lower())
                for validation_alias, header_alias in aliases:
                    if validation_alias != header_alias:
                        # Do not accept an unconverted field name as an extra header.
                        processed_keys.add(validation_alias.lower())
                if alias != request_alias:
                    header_aliases_dynamic[field.name] = request_alias
            else:
                processed_keys.add(request_alias)
        header_aliases = header_aliases_dynamic if header_aliases_dynamic else None
        if not plan.skip_extras:
            # Let each model apply its extra policy to all remaining inputs.
            params_to_process.update(
                _get_multidict_extras(received_params, processed_keys)
            )

    assert _meta.in_value is not None, "Params must be subclasses of Param"
    loc: tuple[str, ...] = (_meta.in_value,)
    value = params_to_process
    if model_field.field_info.annotation is not model and not (
        plan.own_names.intersection(received_params)
        or (plan.extra_in_allow_forbid and value)
    ):
        value = Undefined
    v_, errors_ = _validate_value_with_model_field(
        field=model_field, value=value, values={}, loc=loc
    )
    if errors_ and plan.skip_extras and plan.single_processed_keys is not None:
        extras_loaded = False
        for error in errors_:
            if error.get("input") is params_to_process:
                if not extras_loaded:
                    params_to_process.update(
                        _get_multidict_extras(
                            received_params, plan.single_processed_keys
                        )
                    )
                    extras_loaded = True
    if errors_ and header_aliases and plan.loc_by_alias:
        # Report the header names without changing model aliases or schema.
        for error in errors_:
            error_loc = error["loc"]
            if len(error_loc) > 1 and error_loc[1] in header_aliases:
                error["loc"] = (
                    error_loc[0],
                    header_aliases[error_loc[1]],
                    *error_loc[2:],
                )
    return v_, errors_


def request_params_to_args(
    fields: Sequence[ModelField],
    received_params: Mapping[str, Any] | QueryParams | Headers,
) -> tuple[dict[str, Any], list[Any]]:
    values: dict[str, Any] = {}
    errors: list[Any] = []
    if not fields:
        return values, errors
    is_headers, is_multidict, is_form_data = _classify_received_params(received_params)
    fast_dict: Mapping[str, Any] | None = (
        received_params
        if type(received_params) is dict
        else (
            received_params._dict
            if (
                _CAN_FAST_QUERY_PARAMS
                and type(received_params) is _DEFAULT_QUERY_PARAMS
                and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
                and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
                and "get" not in received_params.__dict__
            )
            else None
        )
    )
    can_fast_validate = ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
    for field in fields:
        meta = _get_param_field_meta(field)
        if meta.param_model is not None:
            v_, errors_ = _request_param_model_to_args(
                field,
                meta.param_model,
                received_params,
                _meta=meta,
                _is_headers=is_headers,
                _is_multidict=is_multidict,
                _is_form_data=is_form_data,
            )
            if errors_:
                errors.extend(errors_)
            else:
                values[field.name] = v_
            continue
        single_alias = meta.single_request_alias
        if single_alias is not None:
            alias = single_alias
            if fast_dict is not None and not meta.is_sequence:
                raw_val: Any = fast_dict.get(alias)
                value: Any = Undefined if raw_val is None else raw_val
            else:
                value = _get_multidict_value(
                    field,
                    received_params,
                    alias=alias,
                    _meta=meta,
                    _is_multidict=is_multidict,
                    _is_form_data=is_form_data,
                )
            loc = meta.single_loc
            assert loc is not None, "Params must be subclasses of Param"
        else:
            aliases = meta.aliases_default
            _, alias = next(
                (pair for pair in aliases if pair[1] in received_params), aliases[0]
            )
            value = _get_multidict_value(
                field,
                received_params,
                alias=alias,
                _meta=meta,
                _is_multidict=is_multidict,
                _is_form_data=is_form_data,
            )
            assert meta.in_value is not None, "Params must be subclasses of Param"
            loc = (meta.in_value, alias)

        if (
            can_fast_validate
            and type(field) is ModelField
            and "validate" not in field.__dict__
        ):
            if value is Undefined:
                fi = field.field_info
                if (
                    meta.immutable_default is not _MISSING
                    and fi.default is meta.immutable_default
                    and fi.default_factory is None
                    and not fi.validate_default
                ):
                    values[field.name] = meta.immutable_default
                    continue
            elif (
                meta.is_plain_str
                and type(value) is str
                and not field.field_info.metadata
                and not field.field_info.validate_default
                and field._type_adapter is meta.type_adapter
            ):
                values[field.name] = value
                continue
            else:
                ta = field._type_adapter
                try:
                    if (
                        _CAN_FAST_TYPE_ADAPTER_VALIDATE
                        and type(ta) is TypeAdapter
                        and TypeAdapter.validate_python
                        is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                        and "validate_python" not in ta.__dict__
                    ):
                        values[field.name] = ta.validator.validate_python(
                            value, from_attributes=True
                        )
                    else:
                        values[field.name] = ta.validate_python(
                            value, from_attributes=True
                        )
                    continue
                except ValidationError as exc:
                    errors.extend(
                        _regenerate_error_with_loc(
                            errors=exc.errors(include_url=False), loc_prefix=loc
                        )
                    )
                    continue

        v_, errors_ = _validate_value_with_model_field(
            field=field, value=value, values=values, loc=loc
        )
        if errors_:
            errors.extend(errors_)
        else:
            values[field.name] = v_
    return values, errors


_DEFAULT_REQUEST_PARAMS_TO_ARGS = request_params_to_args


def _get_form_union_models(annotation: Any) -> list[type[BaseModel]]:
    if get_origin(annotation) not in (Union, UnionType):
        return []
    models = []
    for arg in get_args(annotation):
        if arg is type(None):
            continue
        if get_origin(arg) is Annotated:
            arg = get_args(arg)[0]
        if not lenient_issubclass(arg, BaseModel):
            return []
        models.append(arg)
    # A nullable single model uses the regular form model extraction.
    return models if len(models) > 1 else []


def _add_form_union_validators(annotation: Any) -> Any:
    choices: list[Any] = []
    for choice in get_args(annotation):
        if choice is type(None):
            choices.append(choice)
            continue
        model = choice
        metadata: Sequence[Any] = ()
        if get_origin(choice) is Annotated:
            model, *metadata = get_args(choice)
        validator = BeforeValidator(partial(_normalize_form_model, model=model))
        # Keep existing discriminator tags or model names in union errors.
        tag = next(
            (item for item in reversed(metadata) if isinstance(item, Tag)),
            Tag(model.__name__),
        )
        choices.append(Annotated[choice, validator, tag])
    return Union[tuple(choices)]  # noqa: UP007


def _normalize_form_model(value: Any, *, model: type[BaseModel]) -> Any:
    if isinstance(value, dict):
        # Repeated form values must be interpreted separately by each union branch.
        form_data = FormData(
            [
                (key, item)
                for key, items in value.items()
                for item in (items if isinstance(items, list) else [items])
            ]
        )
        normalized = {
            alias: item
            for alias, item, _ in _extract_form_items(
                get_cached_model_fields(model), form_data
            )
        }
        # These cannot come from browser form entries, but a validator can supply them.
        for key, item in value.items():
            if item is None or (isinstance(item, list) and not item):
                normalized[key] = item
        return normalized
    return value


def _get_form_models(field: ModelField) -> list[type[BaseModel]]:
    if (
        not isinstance(field.field_info, params.Form)
        or field.field_info.embed
        or _is_json_field(field)
    ):
        return []
    model = _get_model_type(field.field_info.annotation)
    if model is not None:
        return [model]
    return _get_form_union_models(field.field_info.annotation)


def _get_form_model(field: ModelField) -> type[BaseModel] | None:
    models = _get_form_models(field)
    return models[0] if len(models) == 1 else None


def _should_embed_body_fields(fields: list[ModelField]) -> bool:
    if not fields:
        return False
    # More than one dependency could have the same field, it would show up as multiple
    # fields but it's the same one, so count them by name
    body_param_names_set = {field.name for field in fields}
    # A top level field has to be a single field, not multiple
    if len(body_param_names_set) > 1:
        return True
    first_field = fields[0]
    # Dependencies can use the same parameter name for different form models.
    if _get_form_models(first_field) and any(
        not _get_form_models(field)
        or field.field_info.annotation is not first_field.field_info.annotation
        for field in fields[1:]
    ):
        return True
    # If it explicitly specifies it is embedded, it has to be embedded
    if getattr(first_field.field_info, "embed", None):
        return True
    # If it's a Form (or File) field, it has to be a BaseModel (or a union of BaseModels) to be top level
    # otherwise it has to be embedded, so that the key value pair can be extracted
    if (
        isinstance(first_field.field_info, params.Form)
        and not lenient_issubclass(first_field.field_info.annotation, BaseModel)
        and not _get_form_models(first_field)
    ):
        return True
    return False


def _extract_form_items(
    body_fields: list[ModelField],
    received_body: FormData,
) -> Iterator[tuple[str, Any, ModelField | None]]:
    field_aliases: set[str] = set()

    for field in body_fields:
        meta = _get_param_field_meta(field)
        for alias in meta.body_aliases:
            field_aliases.add(alias)
            value = _get_multidict_value(
                field,
                received_body,
                alias=alias,
                _meta=meta,
                _is_multidict=True,
                _is_form_data=True,
            )
            if value is not Undefined:
                yield alias, value, field
                # Leave later aliases unchanged for other fields or extra validation.
                break
    for key, value in _get_multidict_extras(received_body, field_aliases):
        yield key, value, None


async def _read_file_bytes(file: UploadFile) -> bytes:
    # Automatic conversion must not consume a file shared with other parameters.
    if getattr(file, "_in_memory", False):
        position = file.file.tell()
    else:
        position = await run_in_threadpool(file.file.tell)
    try:
        return await file.read()
    finally:
        await file.seek(position)


async def _extract_form_body(
    body_fields: list[ModelField],
    received_body: FormData,
) -> AsyncIterator[tuple[str, Any, ModelField | None]]:
    for alias, value, field in _extract_form_items(body_fields, received_body):
        if field is not None:
            meta = _get_param_field_meta(field)
            if meta.is_file:
                if meta.is_bytes_file and isinstance(value, UploadFile):
                    value = await _read_file_bytes(value)
                elif meta.is_bytes_seq_file and value_is_sequence(value):
                    assert isinstance(value, sequence_types)
                    results: list[bytes | str] = []
                    for sub_value in value:
                        if isinstance(sub_value, UploadFile):
                            results.append(await _read_file_bytes(sub_value))
                        else:
                            results.append(sub_value)
                    value = serialize_sequence_value(field=field, value=results)
        yield alias, value, field


def _is_form_model_supplied(
    model: type[BaseModel],
    received_body: FormData,
) -> bool:
    # Check raw keys before empty fields are removed.
    own_names = {
        alias
        for item in get_cached_model_fields(model)
        for alias in _get_param_field_meta(item).body_aliases
    }
    return bool(
        own_names.intersection(received_body)
        or (model.model_config.get("extra") in ("allow", "forbid") and received_body)
    )


async def _extract_form_model(
    field: ModelField,
    models: Sequence[type[BaseModel]],
    received_body: FormData,
    *,
    _is_nullable: bool | None = None,
) -> Any:
    is_nullable = (
        type(None) in get_args(field.field_info.annotation)
        if _is_nullable is None
        else _is_nullable
    )
    if is_nullable and not any(
        _is_form_model_supplied(model, received_body) for model in models
    ):
        return Undefined
    # Union validators normalize each branch from the original form values.
    model_fields = get_cached_model_fields(models[0]) if len(models) == 1 else []
    if not model_fields:
        return dict(_get_multidict_extras(received_body, _EMPTY_FROZENSET))
    mf_metas = [_get_param_field_meta(mf) for mf in model_fields]
    if not any(m.is_bytes_file or m.is_bytes_seq_file for m in mf_metas):
        extracted: dict[str, Any] = {}
        field_aliases: set[str] = set()
        for mf, mf_meta in zip(model_fields, mf_metas, strict=True):
            for alias in mf_meta.body_aliases:
                field_aliases.add(alias)
                val = _get_multidict_value(
                    mf,
                    received_body,
                    alias=alias,
                    _meta=mf_meta,
                    _is_multidict=True,
                    _is_form_data=True,
                )
                if val is not Undefined:
                    extracted[alias] = val
                    break
        for key, val in _get_multidict_extras(received_body, field_aliases):
            extracted[key] = val
        return extracted
    return {
        alias: item
        async for alias, item, _ in _extract_form_body(model_fields, received_body)
    }


async def request_body_to_args(
    body_fields: list[ModelField],
    received_body: Any,
    embed_body_fields: bool,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    values: dict[str, Any] = {}
    errors: list[dict[str, Any]] = []
    assert body_fields, "request_body_to_args() should be called with fields"
    num_fields = len(body_fields)
    is_form_data = isinstance(received_body, FormData)
    if num_fields == 1:
        first_field = body_fields[0]
        first_meta = _get_param_field_meta(first_field)
        if (
            not embed_body_fields
            and not first_meta.is_embed
            and not first_meta.form_models
            and not first_meta.is_form_not_model
        ):
            body_to_process = received_body
            if is_form_data:
                body_to_process = {
                    alias: value
                    async for alias, value, _ in _extract_form_body(
                        body_fields, received_body
                    )
                }
            v_, errors_ = _validate_value_with_model_field(
                field=first_field,
                value=body_to_process,
                values=values,
                loc=("body",),
            )
            return {first_field.name: v_}, errors_
        metas = [first_meta]
    else:
        metas = [_get_param_field_meta(field) for field in body_fields]

    if is_form_data:
        has_bytes_file = False
        has_duplicate_name = False
        if num_fields > 1:
            seen_names: set[str] = set()
            for field, meta in zip(body_fields, metas, strict=True):
                if meta.is_bytes_file or meta.is_bytes_seq_file:
                    has_bytes_file = True
                field_name = field.name
                if field_name in seen_names:
                    has_duplicate_name = True
                else:
                    seen_names.add(field_name)
        elif metas[0].is_bytes_file or metas[0].is_bytes_seq_file:
            has_bytes_file = True

        if not has_bytes_file and not has_duplicate_name:
            for field, meta in zip(body_fields, metas, strict=True):
                if meta.form_models:
                    value = await _extract_form_model(
                        field,
                        meta.form_models,
                        received_body,
                        _is_nullable=meta.is_nullable_form_model,
                    )
                    loc: tuple[str, ...] = ("body",)
                else:
                    aliases = meta.body_aliases
                    if len(aliases) == 1:
                        alias = aliases[0]
                        value = _get_multidict_value(
                            field,
                            received_body,
                            alias=alias,
                            _meta=meta,
                            _is_multidict=True,
                            _is_form_data=True,
                        )
                    else:
                        alias = aliases[0]
                        value = Undefined
                        for candidate_alias in aliases:
                            candidate_val = _get_multidict_value(
                                field,
                                received_body,
                                alias=candidate_alias,
                                _meta=meta,
                                _is_multidict=True,
                                _is_form_data=True,
                            )
                            if candidate_val is not Undefined:
                                alias = candidate_alias
                                value = candidate_val
                                break
                    loc = ("body", alias)
                v_, errors_ = _validate_value_with_model_field(
                    field=field, value=value, values=values, loc=loc
                )
                if errors_:
                    errors.extend(errors_)
                else:
                    values[field.name] = v_
            return values, errors

        form_values: dict[str, tuple[str, Any]] = {}
        for field, meta in zip(body_fields, metas, strict=True):
            if meta.form_models:
                continue
            aliases = meta.body_aliases
            selected_alias = aliases[0]
            extracted_val: Any = Undefined
            for candidate_alias in aliases:
                candidate_val = _get_multidict_value(
                    field,
                    received_body,
                    alias=candidate_alias,
                    _meta=meta,
                    _is_multidict=True,
                    _is_form_data=True,
                )
                if candidate_val is not Undefined:
                    selected_alias = candidate_alias
                    extracted_val = candidate_val
                    break
            if extracted_val is Undefined:
                continue
            if meta.is_file:
                if meta.is_bytes_file and isinstance(extracted_val, UploadFile):
                    extracted_val = await _read_file_bytes(extracted_val)
                elif meta.is_bytes_seq_file and value_is_sequence(extracted_val):
                    assert isinstance(extracted_val, sequence_types)
                    results: list[bytes | str] = []
                    for sub_value in extracted_val:
                        if isinstance(sub_value, UploadFile):
                            results.append(await _read_file_bytes(sub_value))
                        else:
                            results.append(sub_value)
                    extracted_val = serialize_sequence_value(field=field, value=results)
            form_values[field.name] = (selected_alias, extracted_val)

        for field, meta in zip(body_fields, metas, strict=True):
            if meta.form_models:
                value = await _extract_form_model(
                    field,
                    meta.form_models,
                    received_body,
                    _is_nullable=meta.is_nullable_form_model,
                )
                loc = ("body",)
            else:
                alias, value = form_values.get(
                    field.name, (meta.body_aliases[0], Undefined)
                )
                loc = ("body", alias)
            v_, errors_ = _validate_value_with_model_field(
                field=field, value=value, values=values, loc=loc
            )
            if errors_:
                errors.extend(errors_)
            else:
                values[field.name] = v_
        return values, errors

    body_to_process = received_body
    can_lookup_body = body_to_process is not Undefined and not isinstance(
        body_to_process, bytes
    )
    for field, meta in zip(body_fields, metas, strict=True):
        aliases = meta.body_aliases
        loc = ("body", aliases[0])
        value = Undefined
        if can_lookup_body:
            try:
                for alias in aliases:
                    value = body_to_process.get(alias, Undefined)
                    if value is not Undefined:
                        loc = ("body", alias)
                        break
            # Embedded fields require an object, not a list, scalar, or null.
            except AttributeError:
                errors.append(get_missing_field_error(loc))
                continue
        v_, errors_ = _validate_value_with_model_field(
            field=field, value=value, values=values, loc=loc
        )
        if errors_:
            errors.extend(errors_)
        else:
            values[field.name] = v_
    return values, errors


_DEFAULT_REQUEST_BODY_TO_ARGS = request_body_to_args


def _get_form_model_schema(
    model: type[BaseModel], core_schema: CoreSchema, handler: GetJsonSchemaHandler
) -> dict[str, Any]:
    schema = handler(core_schema)
    model_schema = handler.resolve_ref_schema(schema)
    properties = model_schema.get("properties", {})
    required = model_schema.get("required", [])
    aliases = {}
    for field in get_cached_model_fields(model):
        validation_alias = field.field_info.validation_alias
        schema_name = (
            validation_alias.choices[0]
            if isinstance(validation_alias, AliasChoices)
            else get_validation_alias(field)
        )
        names = [alias for alias, _ in _get_param_aliases(field)]
        if (
            isinstance(schema_name, str)
            and schema_name in properties
            and (
                names[0] != schema_name or (len(names) > 1 and schema_name in required)
            )
        ):
            aliases[schema_name] = names
    if not aliases:
        return schema
    # Adjust only this form's aliases, leaving shared model schemas intact.
    model_schema = deepcopy(model_schema)
    model_schema["properties"] = {
        aliases.get(name, [name])[0]: value
        for name, value in model_schema["properties"].items()
    }
    model_schema["required"] = []
    for name in required:
        names = aliases.get(name, [name])
        if len(names) == 1:
            model_schema["required"].append(names[0])
        else:
            model_schema.setdefault("allOf", []).append(
                {"anyOf": [{"required": [name]} for name in names]}
            )
    return model_schema


def _add_form_union_schema_handlers(annotation: Any) -> Any:
    choices: list[Any] = []
    for choice in get_args(annotation):
        if choice is type(None):
            choices.append(choice)
            continue
        model: Any = choice
        if get_origin(model) is Annotated:
            model = get_args(model)[0]
        if lenient_issubclass(model, BaseModel):
            choices.append(
                Annotated[
                    choice,
                    GetPydanticSchema(
                        get_pydantic_json_schema=partial(_get_form_model_schema, model)
                    ),
                ]
            )
            continue
        choices.append(choice)
    return reduce(operator.or_, choices)


def _apply_form_body_schema(
    body_params: list[ModelField], schema: dict[str, Any]
) -> None:
    parameter_schemas = schema.pop("properties")
    schema.pop("required", None)
    properties: dict[str, Any] = {}
    required: list[str] = []
    conditions: list[dict[str, Any]] = []
    for index, param in enumerate(body_params):
        field_schema = parameter_schemas[f"field_{index}"]
        models = _get_form_models(param)
        if not models:
            alias = _get_param_aliases(param)[0][0]
            if alias in properties:
                conditions.append({"properties": {alias: field_schema}})
            else:
                properties[alias] = field_schema
            if param.field_info.is_required() and alias not in required:
                required.append(alias)
            continue

        field_schema.pop("default", None)
        if type(None) in get_args(param.field_info.annotation):
            # A flat form group is omitted through absent fields, not a null body.
            field_schema["anyOf"] = [
                choice
                for choice in field_schema["anyOf"]
                if choice.get("type") != "null"
            ]
            if any(
                model.model_config.get("extra") in ("allow", "forbid")
                for model in models
            ):
                absent: dict[str, Any] = {"maxProperties": 0}
            else:
                names = sorted(
                    {
                        alias
                        for model in models
                        for item in get_cached_model_fields(model)
                        for alias, _ in _get_param_aliases(item)
                    }
                )
                absent = (
                    {"not": {"anyOf": [{"required": [name]} for name in names]}}
                    if names
                    else {}
                )
            if param.field_info.is_required():
                conditions.append({"not": absent})
            else:
                field_schema = {"anyOf": [absent, field_schema]}
        conditions.append(field_schema)
    if properties:
        schema["properties"] = properties
    if required:
        schema["required"] = required
    schema["allOf"] = conditions


def _get_body_field(
    *, body_params: list[ModelField], name: str, embed_body_fields: bool
) -> ModelField | None:
    """
    Get a ModelField representing the request body for a path operation, combining
    all body parameters into a single field if necessary.

    Used to check if it's form data (with `isinstance(body_field, params.Form)`)
    or JSON and to generate the JSON Schema for a request body.

    This is **not** used to validate/parse the request body, that's done with each
    individual body parameter.
    """
    if not body_params:
        return None
    first_param = body_params[0]
    has_nullable_form_model = any(
        _get_form_models(field) and type(None) in get_args(field.field_info.annotation)
        for field in body_params
    )
    if not embed_body_fields and not has_nullable_form_model:
        return first_param
    model_name = "Body_" + name
    fields = body_params
    config: ConfigDict | None = None
    if any(_get_form_models(field) for field in body_params):
        fields = []
        for index, field in enumerate(body_params):
            field_info = copy(field.field_info)
            if (model := _get_form_model(field)) is not None:
                model_annotation: Any = model
                model_annotation = Annotated[
                    model_annotation,
                    GetPydanticSchema(
                        get_pydantic_json_schema=partial(_get_form_model_schema, model)
                    ),
                ]
                field_info.annotation = cast(
                    Any,
                    model_annotation
                    if field_info.annotation is model
                    else model_annotation | None,
                )
            elif _get_form_models(field):
                field_info.annotation = _add_form_union_schema_handlers(
                    field_info.annotation
                )
            field_info.alias = field_info.validation_alias = f"field_{index}"
            field_info.serialization_alias = f"field_{index}"
            field_info.title = field_info.title or field.name.replace("_", " ").title()
            fields.append(ModelField(name=f"field_{index}", field_info=field_info))
        config = {"json_schema_extra": partial(_apply_form_body_schema, body_params)}
    BodyModel = create_body_model(fields=fields, model_name=model_name, config=config)
    if not embed_body_fields:
        field_info = copy(first_param.field_info)
        field_info.annotation = BodyModel
        # The original form field already carries the validation metadata.
        field_info.metadata = []
        field_info.discriminator = None
        return ModelField(name=first_param.name, field_info=field_info)
    required = any(True for f in body_params if f.field_info.is_required())
    BodyFieldInfo_kwargs: dict[str, Any] = {
        "annotation": BodyModel,
        "alias": "body",
    }
    if not required:
        BodyFieldInfo_kwargs["default"] = None
    if any(isinstance(f.field_info, params.File) for f in body_params):
        BodyFieldInfo: type[params.Body] = params.File
    elif any(isinstance(f.field_info, params.Form) for f in body_params):
        BodyFieldInfo = params.Form
    else:
        BodyFieldInfo = params.Body

    if BodyFieldInfo is not params.File:
        body_param_media_types = [
            f.field_info.media_type
            for f in body_params
            if isinstance(f.field_info, BodyFieldInfo)
        ]
        if (
            BodyFieldInfo is params.Form
            and "multipart/form-data" in body_param_media_types
        ):
            BodyFieldInfo_kwargs["media_type"] = "multipart/form-data"
        elif len(set(body_param_media_types)) == 1:
            BodyFieldInfo_kwargs["media_type"] = body_param_media_types[0]
    final_field = create_model_field(
        name="body",
        type_=BodyModel,
        alias="body",
        field_info=BodyFieldInfo(**BodyFieldInfo_kwargs),
    )
    return final_field


def get_validation_alias(field: ModelField) -> str:
    va = getattr(field, "validation_alias", None)
    return va or field.alias


def _get_param_aliases(
    field: ModelField, *, convert_underscores: bool = False
) -> list[tuple[str, str]]:
    """Return (validation alias, request key) pairs in preference order."""
    alias = get_validation_alias(field)
    request_alias = alias
    if convert_underscores and alias == field.name:
        request_alias = alias.replace("_", "-")
    validation_alias = field.field_info.validation_alias
    if isinstance(field.field_info, params.Path) or isinstance(
        validation_alias, AliasPath
    ):
        return [(alias, request_alias)]
    aliases = [(alias, request_alias)]
    if isinstance(validation_alias, AliasChoices):
        if any(isinstance(choice, AliasPath) for choice in validation_alias.choices):
            return aliases
        # Explicit choices are literal names, including underscores in headers.
        aliases = [
            (choice, choice) for choice in cast(list[str], validation_alias.choices)
        ]
    config = field.config or {}
    if config.get("validate_by_alias") is False or config.get(
        "validate_by_name", config.get("populate_by_name", False)
    ):
        request_name = field.name
        if convert_underscores:
            request_name = request_name.replace("_", "-")
        if config.get("validate_by_alias") is False:
            return [(field.name, request_name)]
        if field.name not in [alias for alias, _ in aliases]:
            aliases.append((field.name, request_name))
    return aliases
