import asyncio
import contextlib
import copy
import dataclasses
import datetime
import email.message
import errno
import functools
import inspect
import ipaddress
import json
import math
import os
import pathlib
import re
import stat
import threading
import types
import uuid
import warnings
import weakref
from collections import deque
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    AsyncExitStack,
    asynccontextmanager,
)
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum, IntEnum
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Literal,
    Protocol,
    Self,
    SupportsIndex,
    TypeVar,
    cast,
)

import anyio
from annotated_doc import Doc
from anyio import to_thread
from anyio.lowlevel import checkpoint, checkpoint_if_cancelled
from anyio.streams.memory import MemoryObjectReceiveStream
from fastapi import encoders as _encoders_mod
from fastapi import params
from fastapi._body_limit import (
    get_body_limit_error,
    get_body_size_limit,
    validate_max_body_size,
    wrap_app_with_body_limit,
)
from fastapi._compat import (
    ModelField,
    Undefined,
    lenient_issubclass,
)
from fastapi._compat.v2 import _regenerate_error_with_loc
from fastapi._form_limits import _FormLimits, _validate_form_limits
from fastapi.background import (
    _DEFAULT_FASTAPI_BG_TASKS,
    _DEFAULT_FASTAPI_BG_TASKS_CALL,
    _DEFAULT_STARLETTE_BG_TASK,
    _DEFAULT_STARLETTE_BG_TASKS,
)
from fastapi.concurrency import (
    _GET_CURRENT_EXCEPTION,
    _asyncio_checkpoint_is_noop,
    _create_and_enter_cleanup_scope_fast,
    _DirectAsyncGenBatch,
    _exit_cleanup_scope_fast,
    _get_fast_asyncio_unscoped_host,
)
from fastapi.datastructures import Default, DefaultPlaceholder
from fastapi.dependencies import models as _dep_models
from fastapi.dependencies.models import (
    Dependant,
    _impartial,
    _is_async_gen_callable,
    _is_coroutine_callable,
    _is_gen_callable,
    _ScopeTrackedList,
)
from fastapi.dependencies.utils import (
    _DEFERRED_RETURN_ANNOTATION,
    SolvedDependency,
    _CompiledSolvePlan,
    _DependantBuildCache,
    _execute_compiled_plan,
    _execute_compiled_plan_sync,
    _FusedTrackedSend,
    _get_body_field,
    _get_flat_body_params,
    _materialize_lazy_stacks,
    _plan_is_valid,
    _should_embed_body_fields,
    get_dependant,
    get_parameterless_sub_dependant,
    get_stream_item_type,
    get_typed_return_annotation,
    solve_dependencies,
)
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import (
    EndpointContext,
    FastAPIError,
    RequestValidationError,
    ResponseValidationError,
    WebSocketRequestValidationError,
)
from fastapi.middleware import asyncexitstack as _astack_mw_mod
from fastapi.middleware.asyncexitstack import (
    _CAN_FAST_EXIT_EMPTY_ASTACK,
    _DEFAULT_ASYNC_EXIT_STACK,
    _DEFAULT_ASYNC_EXIT_STACK_AENTER,
    _DEFAULT_ASYNC_EXIT_STACK_AEXIT,
)
from fastapi.security.utils import (
    _CAN_FAST_HEADERS,
    _CAN_FAST_QUERY_PARAMS,
    _DEFAULT_HEADERS,
    _DEFAULT_HEADERS_GET,
    _DEFAULT_HEADERS_GETITEM,
    _DEFAULT_HEADERS_GETLIST,
    _DEFAULT_HEADERS_INIT,
    _DEFAULT_HTTP_CONN_COOKIES,
    _DEFAULT_HTTP_CONN_HEADERS,
    _DEFAULT_HTTP_CONN_QUERY_PARAMS,
    _DEFAULT_QUERY_PARAMS,
    _DEFAULT_QUERY_PARAMS_INIT,
    _STARLETTE_REQ_QP_NS,
    _get_header_value_fast,
)
from fastapi.sse import (
    _PING_INTERVAL,
    KEEPALIVE_COMMENT,
    EventSourceResponse,
    ServerSentEvent,
    format_sse_event,
)
from fastapi.telemetry import _api as _telemetry_api
from fastapi.telemetry._api import (
    _operation,
    _route_selected,
    _run_sync_endpoint,
    _validation_failed,
    get_telemetry_data,
)
from fastapi.types import DecoratedCallable, IncEx
from fastapi.utils import (
    create_model_field,
    generate_unique_id,
    get_path_param_names,
    get_value_or_default,
    is_body_allowed_for_status_code,
)
from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic_core import SchemaSerializer as _PydanticSchemaSerializer
from pydantic_core import core_schema as _pydantic_core_schema
from starlette import formparsers as _starlette_formparsers
from starlette import routing
from starlette._exception_handler import wrap_app_handling_exceptions
from starlette._utils import get_route_path, is_async_callable
from starlette.concurrency import iterate_in_threadpool, run_in_threadpool
from starlette.convertors import StringConvertor
from starlette.datastructures import URL, FormData, Headers, MutableHeaders, URLPath
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.middleware.body_limit import MAX_BODY_SIZE_SCOPE_KEY
from starlette.requests import ClientDisconnect, HTTPConnection, Request
from starlette.responses import (
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from starlette.routing import (
    BaseRoute,
    Match,
    NoMatchFound,
    compile_path,
    get_name,
)
from starlette.routing import Mount as Mount  # noqa
from starlette.staticfiles import StaticFiles
from starlette.types import AppType, ASGIApp, Lifespan, Message, Receive, Scope, Send
from starlette.websockets import WebSocket, WebSocketState
from typing_extensions import deprecated

_SCOPE_MISSING = object()
_DEFAULT_GET_ROUTE_PATH: Any = get_route_path
_CAN_FAST_GET_ROUTE_PATH: bool = (
    isinstance(_DEFAULT_GET_ROUTE_PATH, types.FunctionType)
    and _DEFAULT_GET_ROUTE_PATH.__module__ == "starlette._utils"
    and _DEFAULT_GET_ROUTE_PATH.__qualname__ == "get_route_path"
    and not hasattr(_DEFAULT_GET_ROUTE_PATH, "__wrapped__")
)
_DEFAULT_STRING_CONVERTOR = StringConvertor
_DEFAULT_STRING_CONVERTOR_CONVERT: Any = StringConvertor.convert
_CAN_FAST_STRING_CONVERTOR: bool = (
    StringConvertor.__module__ == "starlette.convertors"
    and isinstance(_DEFAULT_STRING_CONVERTOR_CONVERT, types.FunctionType)
    and _DEFAULT_STRING_CONVERTOR_CONVERT.__module__ == "starlette.convertors"
    and _DEFAULT_STRING_CONVERTOR_CONVERT.__qualname__ == "StringConvertor.convert"
    and not hasattr(_DEFAULT_STRING_CONVERTOR_CONVERT, "__wrapped__")
)
_DEFAULT_STARLETTE_REQUEST = Request
_DEFAULT_HTTP_CONNECTION = HTTPConnection
_DEFAULT_STARLETTE_REQUEST_INIT: Any = Request.__init__
_DEFAULT_HTTP_CONNECTION_INIT: Any = HTTPConnection.__init__
_DEFAULT_HTTP_CONN_PATH_PARAMS: Any = HTTPConnection.path_params
_DEFAULT_ASYNC_EXIT_STACK_INIT: Any = _DEFAULT_ASYNC_EXIT_STACK.__init__
_DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK: Any = (
    _DEFAULT_ASYNC_EXIT_STACK.push_async_callback
)
_DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_EXIT: Any = (
    _DEFAULT_ASYNC_EXIT_STACK.push_async_exit
)
_CONTENT_TYPE_HEADER_BYTES = b"content-type"
_CONTENT_LENGTH_BYTES: tuple[bytes, ...] = tuple(
    str(i).encode("ascii") for i in range(4096)
)


def _probe_fast_create_request() -> bool:
    if (
        Request.__new__ is not object.__new__
        or not isinstance(_DEFAULT_STARLETTE_REQUEST_INIT, types.FunctionType)
        or _DEFAULT_STARLETTE_REQUEST_INIT.__module__ != "starlette.requests"
        or _DEFAULT_STARLETTE_REQUEST_INIT.__qualname__ != "Request.__init__"
        or hasattr(_DEFAULT_STARLETTE_REQUEST_INIT, "__wrapped__")
        or not isinstance(_DEFAULT_HTTP_CONNECTION_INIT, types.FunctionType)
        or _DEFAULT_HTTP_CONNECTION_INIT.__module__ != "starlette.requests"
        or _DEFAULT_HTTP_CONNECTION_INIT.__qualname__ != "HTTPConnection.__init__"
        or hasattr(_DEFAULT_HTTP_CONNECTION_INIT, "__wrapped__")
    ):
        return False
    sample = Request({"type": "http"})
    return set(sample.__dict__.keys()) == {
        "scope",
        "_receive",
        "_send",
        "_stream_consumed",
        "_is_disconnected",
        "_form",
    }


_CAN_FAST_CREATE_REQUEST: bool = _probe_fast_create_request()
_DEFAULT_STARLETTE_REQUEST_JSON: Any = Request.json
_DEFAULT_STARLETTE_REQUEST_BODY: Any = Request.body
_DEFAULT_STARLETTE_REQUEST_STREAM: Any = Request.stream
_DEFAULT_CLIENT_DISCONNECT = ClientDisconnect
_STARLETTE_REQUESTS_NS: dict[str, Any] = (
    _DEFAULT_STARLETTE_REQUEST_BODY.__globals__
    if isinstance(_DEFAULT_STARLETTE_REQUEST_BODY, types.FunctionType)
    else {}
)
_CAN_FAST_PARSE_REQUEST_JSON: bool = (
    isinstance(_DEFAULT_STARLETTE_REQUEST_JSON, types.FunctionType)
    and isinstance(_DEFAULT_STARLETTE_REQUEST_BODY, types.FunctionType)
    and _DEFAULT_STARLETTE_REQUEST_JSON.__globals__
    is _DEFAULT_STARLETTE_REQUEST_BODY.__globals__
    and _STARLETTE_REQUESTS_NS.get("__name__") == "starlette.requests"
    and "json" in _STARLETTE_REQUESTS_NS
    and _DEFAULT_STARLETTE_REQUEST_JSON.__qualname__ == "Request.json"
    and not hasattr(_DEFAULT_STARLETTE_REQUEST_JSON, "__wrapped__")
    and _DEFAULT_STARLETTE_REQUEST_BODY.__qualname__ == "Request.body"
    and not hasattr(_DEFAULT_STARLETTE_REQUEST_BODY, "__wrapped__")
)
_CAN_FAST_READ_REQUEST_BODY: bool = (
    isinstance(_DEFAULT_STARLETTE_REQUEST_BODY, types.FunctionType)
    and inspect.isasyncgenfunction(_DEFAULT_STARLETTE_REQUEST_STREAM)
    and _DEFAULT_STARLETTE_REQUEST_BODY.__globals__ is _STARLETTE_REQUESTS_NS
    and _DEFAULT_STARLETTE_REQUEST_STREAM.__globals__ is _STARLETTE_REQUESTS_NS
    and _STARLETTE_REQUESTS_NS.get("__name__") == "starlette.requests"
    and _DEFAULT_STARLETTE_REQUEST_BODY.__qualname__ == "Request.body"
    and not hasattr(_DEFAULT_STARLETTE_REQUEST_BODY, "__wrapped__")
    and _DEFAULT_STARLETTE_REQUEST_STREAM.__qualname__ == "Request.stream"
    and not hasattr(_DEFAULT_STARLETTE_REQUEST_STREAM, "__wrapped__")
    and _STARLETTE_REQUESTS_NS.get("ClientDisconnect") is _DEFAULT_CLIENT_DISCONNECT
)
_DEFAULT_STARLETTE_REQUEST_FORM: Any = Request.form
_DEFAULT_STARLETTE_REQUEST_GET_FORM: Any = Request._get_form
_DEFAULT_FORM_DATA = FormData
_DEFAULT_FORM_DATA_INIT: Any = FormData.__init__
_DEFAULT_FORM_DATA_CLOSE: Any = FormData.close
_DEFAULT_FORM_PARSER: Any = _starlette_formparsers.FormParser
_DEFAULT_FORM_PARSER_INIT: Any = _DEFAULT_FORM_PARSER.__init__
_DEFAULT_FORM_PARSER_PARSE: Any = _DEFAULT_FORM_PARSER.parse
_DEFAULT_MULTIPART_EXCEPTION = _starlette_formparsers.MultiPartException
_STARLETTE_FORMPARSERS_NS: dict[str, Any] = _starlette_formparsers.__dict__
_DEFAULT_PARSE_OPTIONS_HEADER: Any = _STARLETTE_REQUESTS_NS.get("parse_options_header")
_DEFAULT_MULTIPART_MOD: Any = _STARLETTE_FORMPARSERS_NS.get("multipart")
_DEFAULT_QUERYSTRING_PARSER: Any = getattr(
    _DEFAULT_MULTIPART_MOD, "QuerystringParser", None
)
_DEFAULT_UNQUOTE_PLUS: Any = _STARLETTE_FORMPARSERS_NS.get("unquote_plus")
_DEFAULT_STARLETTE_HTTP_EXCEPTION = HTTPException


def _probe_fast_urlencoded_form() -> bool:
    if (
        not _CAN_FAST_READ_REQUEST_BODY
        or _DEFAULT_PARSE_OPTIONS_HEADER is None
        or _DEFAULT_MULTIPART_MOD is None
        or _DEFAULT_QUERYSTRING_PARSER is None
        or not callable(_DEFAULT_UNQUOTE_PLUS)
        or _DEFAULT_FORM_DATA.__new__ is not object.__new__
        or not isinstance(_DEFAULT_STARLETTE_REQUEST_FORM, types.FunctionType)
        or _DEFAULT_STARLETTE_REQUEST_FORM.__globals__ is not _STARLETTE_REQUESTS_NS
        or _DEFAULT_STARLETTE_REQUEST_FORM.__qualname__ != "Request.form"
        or hasattr(_DEFAULT_STARLETTE_REQUEST_FORM, "__wrapped__")
        or not isinstance(_DEFAULT_STARLETTE_REQUEST_GET_FORM, types.FunctionType)
        or _DEFAULT_STARLETTE_REQUEST_GET_FORM.__globals__ is not _STARLETTE_REQUESTS_NS
        or _DEFAULT_STARLETTE_REQUEST_GET_FORM.__qualname__ != "Request._get_form"
        or hasattr(_DEFAULT_STARLETTE_REQUEST_GET_FORM, "__wrapped__")
        or not isinstance(_DEFAULT_FORM_PARSER_INIT, types.FunctionType)
        or _DEFAULT_FORM_PARSER_INIT.__module__ != "starlette.formparsers"
        or hasattr(_DEFAULT_FORM_PARSER_INIT, "__wrapped__")
        or not isinstance(_DEFAULT_FORM_PARSER_PARSE, types.FunctionType)
        or _DEFAULT_FORM_PARSER_PARSE.__module__ != "starlette.formparsers"
        or hasattr(_DEFAULT_FORM_PARSER_PARSE, "__wrapped__")
        or not isinstance(_DEFAULT_FORM_DATA_INIT, types.FunctionType)
        or _DEFAULT_FORM_DATA_INIT.__module__ != "starlette.datastructures"
        or hasattr(_DEFAULT_FORM_DATA_INIT, "__wrapped__")
        or not isinstance(_DEFAULT_FORM_DATA_CLOSE, types.FunctionType)
        or _DEFAULT_FORM_DATA_CLOSE.__module__ != "starlette.datastructures"
        or hasattr(_DEFAULT_FORM_DATA_CLOSE, "__wrapped__")
    ):
        return False
    sample = _DEFAULT_FORM_DATA([("a", "1")])
    return (
        set(sample.__dict__.keys()) == {"_dict", "_list"}
        and sample._dict == {"a": "1"}
        and sample._list == [("a", "1")]
    )


_CAN_FAST_URLENCODED_FORM: bool = _probe_fast_urlencoded_form()


def _can_fast_urlencoded_form_globals() -> bool:
    if not (
        _CAN_FAST_URLENCODED_FORM
        and Request.form is _DEFAULT_STARLETTE_REQUEST_FORM
        and Request._get_form is _DEFAULT_STARLETTE_REQUEST_GET_FORM
        and Request.stream is _DEFAULT_STARLETTE_REQUEST_STREAM
        and _DEFAULT_FORM_PARSER.__init__ is _DEFAULT_FORM_PARSER_INIT
        and _DEFAULT_FORM_PARSER.parse is _DEFAULT_FORM_PARSER_PARSE
        and _DEFAULT_FORM_DATA.__new__ is object.__new__
        and _DEFAULT_FORM_DATA.__init__ is _DEFAULT_FORM_DATA_INIT
        and _DEFAULT_FORM_DATA.close is _DEFAULT_FORM_DATA_CLOSE
    ):
        return False
    try:
        return (
            _STARLETTE_REQUESTS_NS["FormParser"] is _DEFAULT_FORM_PARSER
            and _STARLETTE_REQUESTS_NS["FormData"] is _DEFAULT_FORM_DATA
            and _STARLETTE_REQUESTS_NS["parse_options_header"]
            is _DEFAULT_PARSE_OPTIONS_HEADER
            and _STARLETTE_REQUESTS_NS["MultiPartException"]
            is _DEFAULT_MULTIPART_EXCEPTION
            and _STARLETTE_REQUESTS_NS["HTTPException"]
            is _DEFAULT_STARLETTE_HTTP_EXCEPTION
            and _STARLETTE_REQUESTS_NS["ClientDisconnect"] is _DEFAULT_CLIENT_DISCONNECT
            and _STARLETTE_FORMPARSERS_NS["multipart"] is _DEFAULT_MULTIPART_MOD
            and getattr(_DEFAULT_MULTIPART_MOD, "QuerystringParser", None)
            is _DEFAULT_QUERYSTRING_PARSER
            and _STARLETTE_FORMPARSERS_NS["FormData"] is _DEFAULT_FORM_DATA
            and _STARLETTE_FORMPARSERS_NS["MultiPartException"]
            is _DEFAULT_MULTIPART_EXCEPTION
            and _STARLETTE_FORMPARSERS_NS["unquote_plus"] is _DEFAULT_UNQUOTE_PLUS
        )
    except KeyError:
        return False


async def _replay_request_stream(
    request: Request,
    first_msg: Message,
) -> AsyncIterator[bytes]:
    msg = first_msg
    while not request._stream_consumed:
        msg_type = msg["type"]
        if msg_type == "http.request":
            chunk = msg.get("body", b"")
            if not msg.get("more_body", False):
                request._stream_consumed = True
            if chunk:
                yield chunk
        elif msg_type == "http.disconnect":
            request._is_disconnected = True
            raise _STARLETTE_REQUESTS_NS["ClientDisconnect"]()
        if request._stream_consumed:
            break
        msg = await request._receive()
    yield b""


def _parse_urlencoded_bytes_to_form_data(
    body_bytes: bytes,
    max_fields: int | float,
    max_part_size: int,
    scope: Scope,
) -> FormData:
    pairs: list[tuple[str, str]] = []
    d: dict[str, str] = {}
    if body_bytes:
        raw_str = body_bytes.decode("latin-1")
        has_pct = b"%" in body_bytes
        has_plus = b"+" in body_bytes
        field_count = 0
        append = pairs.append
        if not has_pct:
            for part in raw_str.split("&"):
                if not part:
                    continue
                raw_k, _, raw_v = part.partition("=")
                if len(raw_k) + len(raw_v) > max_part_size:
                    msg = (
                        f"Field exceeded maximum size of {int(max_part_size / 1024)}KB."
                    )
                    if "app" in scope:
                        raise _DEFAULT_STARLETTE_HTTP_EXCEPTION(
                            status_code=400, detail=msg
                        )
                    raise _DEFAULT_MULTIPART_EXCEPTION(msg)
                field_count += 1
                if field_count > max_fields:
                    msg = f"Too many fields. Maximum number of fields is {max_fields}."
                    if "app" in scope:
                        raise _DEFAULT_STARLETTE_HTTP_EXCEPTION(
                            status_code=400, detail=msg
                        )
                    raise _DEFAULT_MULTIPART_EXCEPTION(msg)
                if has_plus:
                    if "+" in raw_k:
                        raw_k = raw_k.replace("+", " ")
                    if "+" in raw_v:
                        raw_v = raw_v.replace("+", " ")
                append((raw_k, raw_v))
                d[raw_k] = raw_v
        else:
            unquote_plus_fn = _DEFAULT_UNQUOTE_PLUS
            for part in raw_str.split("&"):
                if not part:
                    continue
                raw_k, _, raw_v = part.partition("=")
                if len(raw_k) + len(raw_v) > max_part_size:
                    msg = (
                        f"Field exceeded maximum size of {int(max_part_size / 1024)}KB."
                    )
                    if "app" in scope:
                        raise _DEFAULT_STARLETTE_HTTP_EXCEPTION(
                            status_code=400, detail=msg
                        )
                    raise _DEFAULT_MULTIPART_EXCEPTION(msg)
                field_count += 1
                if field_count > max_fields:
                    msg = f"Too many fields. Maximum number of fields is {max_fields}."
                    if "app" in scope:
                        raise _DEFAULT_STARLETTE_HTTP_EXCEPTION(
                            status_code=400, detail=msg
                        )
                    raise _DEFAULT_MULTIPART_EXCEPTION(msg)
                if "%" in raw_k or (has_plus and "+" in raw_k):
                    raw_k = unquote_plus_fn(raw_k)
                if "%" in raw_v or (has_plus and "+" in raw_v):
                    raw_v = unquote_plus_fn(raw_v)
                append((raw_k, raw_v))
                d[raw_k] = raw_v
    fd: FormData = _DEFAULT_FORM_DATA.__new__(_DEFAULT_FORM_DATA)
    fd_any: Any = fd
    fd_any._dict = d
    fd_any._list = pairs
    return fd


def _classify_form_content_type(ct_bytes: bytes | None) -> int:
    """Return 0 (non-form/missing -> empty FormData), 1 (urlencoded), or 2 (fallback)."""
    if ct_bytes is None:
        return 0
    if ct_bytes == b"application/x-www-form-urlencoded":
        return 1
    ct_str = ct_bytes.decode("latin-1")
    if '"' in ct_str or "\\" in ct_str:
        return 2
    if ";" in ct_str:
        ct_prefix = ct_str.partition(";")[0].strip()
    else:
        ct_prefix = ct_str.strip().lower()
    if ct_prefix == "application/x-www-form-urlencoded":
        return 1
    if ct_prefix == "multipart/form-data":
        return 2
    return 0


_RESPONSE_LOC: tuple[str, ...] = ("response",)
_DEFAULT_FORMAT_SSE_EVENT = format_sse_event
_DEFAULT_BASE_MODEL_DUMP: Any = BaseModel.model_dump
_DEFAULT_BASE_MODEL_DUMP_JSON: Any = BaseModel.model_dump_json
_DEFAULT_JSONABLE_ENCODER = jsonable_encoder
_DEFAULT_JSON_DUMPS = json.dumps
_DEFAULT_JSON_ENCODER = json.JSONEncoder
_DEFAULT_JSON_RESPONSE = JSONResponse
_DEFAULT_STARLETTE_RESPONSE = Response
_DEFAULT_PLAIN_TEXT_RESPONSE = PlainTextResponse
_DEFAULT_HTML_RESPONSE = HTMLResponse
_DEFAULT_RESPONSE_INIT: Any = Response.__init__
_DEFAULT_STARLETTE_RESPONSE_RENDER: Any = Response.render
_DEFAULT_STARLETTE_RESPONSE_CALL: Any = Response.__call__
_DEFAULT_JSON_RESPONSE_INIT: Any = JSONResponse.__init__
_DEFAULT_JSON_RESPONSE_RENDER: Any = JSONResponse.render
_DEFAULT_JSON_RESPONSE_INIT_HEADERS: Any = JSONResponse.init_headers
_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS: Any = wrap_app_handling_exceptions
_STARLETTE_EXC_HANDLER_NS: dict[str, Any] = (
    _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__globals__
    if isinstance(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, types.FunctionType)
    else {}
)
_DEFAULT_LOOKUP_EXCEPTION_HANDLER: Callable[[Any, Exception], Any] | None = (
    _STARLETTE_EXC_HANDLER_NS.get("_lookup_exception_handler")
)
_CAN_FAST_REQUEST_RESPONSE: bool = (
    isinstance(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, types.FunctionType)
    and _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__module__
    == "starlette._exception_handler"
    and _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__qualname__
    == "wrap_app_handling_exceptions"
    and not hasattr(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, "__wrapped__")
    and _STARLETTE_EXC_HANDLER_NS.get("__name__") == "starlette._exception_handler"
    and isinstance(_DEFAULT_LOOKUP_EXCEPTION_HANDLER, types.FunctionType)
    and _DEFAULT_LOOKUP_EXCEPTION_HANDLER.__module__ == "starlette._exception_handler"
    and _DEFAULT_LOOKUP_EXCEPTION_HANDLER.__qualname__ == "_lookup_exception_handler"
    and not hasattr(_DEFAULT_LOOKUP_EXCEPTION_HANDLER, "__wrapped__")
    and _STARLETTE_EXC_HANDLER_NS.get("HTTPException") is HTTPException
    and _STARLETTE_EXC_HANDLER_NS.get("is_async_callable") is is_async_callable
    and _STARLETTE_EXC_HANDLER_NS.get("run_in_threadpool") is run_in_threadpool
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_CALL, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_CALL.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_CALL.__qualname__ == "Response.__call__"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_CALL, "__wrapped__")
)
_CAN_FAST_STARLETTE_RESPONSE: bool = (
    isinstance(_DEFAULT_RESPONSE_INIT, types.FunctionType)
    and _DEFAULT_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_INIT.__qualname__ == "Response.__init__"
    and not hasattr(_DEFAULT_RESPONSE_INIT, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_RESPONSE_RENDER, types.FunctionType)
    and _DEFAULT_STARLETTE_RESPONSE_RENDER.__module__ == "starlette.responses"
    and _DEFAULT_STARLETTE_RESPONSE_RENDER.__qualname__ == "Response.render"
    and not hasattr(_DEFAULT_STARLETTE_RESPONSE_RENDER, "__wrapped__")
    and isinstance(_DEFAULT_JSON_RESPONSE_INIT_HEADERS, types.FunctionType)
    and _DEFAULT_JSON_RESPONSE_INIT_HEADERS.__module__ == "starlette.responses"
    and _DEFAULT_JSON_RESPONSE_INIT_HEADERS.__qualname__ == "Response.init_headers"
    and not hasattr(_DEFAULT_JSON_RESPONSE_INIT_HEADERS, "__wrapped__")
    and Response.__new__ is object.__new__
)
_STARLETTE_RESPONSES_NS: dict[str, Any] = (
    _DEFAULT_JSON_RESPONSE_RENDER.__globals__
    if isinstance(_DEFAULT_JSON_RESPONSE_RENDER, types.FunctionType)
    else {}
)
_DEFAULT_STREAMING_RESPONSE = StreamingResponse
_DEFAULT_EVENT_SOURCE_RESPONSE = EventSourceResponse
_DEFAULT_STREAMING_RESPONSE_INIT: Any = StreamingResponse.__init__
_DEFAULT_STREAMING_RESPONSE_CALL: Any = StreamingResponse.__call__
_DEFAULT_STREAMING_RESPONSE_STREAM: Any = StreamingResponse.stream_response
_DEFAULT_STREAMING_RESPONSE_LISTEN: Any = StreamingResponse.listen_for_disconnect
_DEFAULT_CREATE_COLLAPSING_TG: Any = _STARLETTE_RESPONSES_NS.get(
    "create_collapsing_task_group"
)
_DEFAULT_STARLETTE_CLIENT_DISCONNECT: Any = _STARLETTE_RESPONSES_NS.get(
    "ClientDisconnect"
)
_DEFAULT_ANYIO_CREATE_TASK_GROUP: Any = anyio.create_task_group
_STARLETTE_UTILS_NS: dict[str, Any] = (
    getattr(
        _DEFAULT_CREATE_COLLAPSING_TG, "__wrapped__", _DEFAULT_CREATE_COLLAPSING_TG
    ).__globals__
    if isinstance(
        getattr(
            _DEFAULT_CREATE_COLLAPSING_TG, "__wrapped__", _DEFAULT_CREATE_COLLAPSING_TG
        ),
        types.FunctionType,
    )
    else {}
)
_CAN_FAST_STREAMING_RESPONSE_CALL: bool = (
    isinstance(_DEFAULT_STREAMING_RESPONSE_CALL, types.FunctionType)
    and _DEFAULT_STREAMING_RESPONSE_CALL.__module__ == "starlette.responses"
    and _DEFAULT_STREAMING_RESPONSE_CALL.__qualname__ == "StreamingResponse.__call__"
    and not hasattr(_DEFAULT_STREAMING_RESPONSE_CALL, "__wrapped__")
    and isinstance(_DEFAULT_STREAMING_RESPONSE_STREAM, types.FunctionType)
    and _DEFAULT_STREAMING_RESPONSE_STREAM.__module__ == "starlette.responses"
    and _DEFAULT_STREAMING_RESPONSE_STREAM.__qualname__
    == "StreamingResponse.stream_response"
    and not hasattr(_DEFAULT_STREAMING_RESPONSE_STREAM, "__wrapped__")
    and isinstance(_DEFAULT_STREAMING_RESPONSE_LISTEN, types.FunctionType)
    and _DEFAULT_STREAMING_RESPONSE_LISTEN.__module__ == "starlette.responses"
    and _DEFAULT_STREAMING_RESPONSE_LISTEN.__qualname__
    == "StreamingResponse.listen_for_disconnect"
    and not hasattr(_DEFAULT_STREAMING_RESPONSE_LISTEN, "__wrapped__")
    and EventSourceResponse.__call__ is _DEFAULT_STREAMING_RESPONSE_CALL
    and EventSourceResponse.stream_response is _DEFAULT_STREAMING_RESPONSE_STREAM
    and EventSourceResponse.listen_for_disconnect is _DEFAULT_STREAMING_RESPONSE_LISTEN
    and isinstance(_DEFAULT_CREATE_COLLAPSING_TG, types.FunctionType)
    and _DEFAULT_CREATE_COLLAPSING_TG.__module__ == "starlette._utils"
    and _DEFAULT_CREATE_COLLAPSING_TG.__qualname__ == "create_collapsing_task_group"
    and _DEFAULT_STARLETTE_CLIENT_DISCONNECT is ClientDisconnect
    and _STARLETTE_UTILS_NS.get("__name__") == "starlette._utils"
    and _STARLETTE_UTILS_NS.get("anyio") is anyio
)
_DEFAULT_ITERATE_IN_THREADPOOL: Any = iterate_in_threadpool
_DEFAULT_TO_THREAD_RUN_SYNC: Any = to_thread.run_sync
_CAN_FAST_SYNC_STREAM_BRIDGE: bool = (
    isinstance(_DEFAULT_STREAMING_RESPONSE_INIT, types.FunctionType)
    and _DEFAULT_STREAMING_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_STREAMING_RESPONSE_INIT.__qualname__ == "StreamingResponse.__init__"
    and not hasattr(_DEFAULT_STREAMING_RESPONSE_INIT, "__wrapped__")
    and _STARLETTE_RESPONSES_NS.get("__name__") == "starlette.responses"
    and _STARLETTE_RESPONSES_NS.get("iterate_in_threadpool")
    is _DEFAULT_ITERATE_IN_THREADPOOL
)
_FAST_JSON_ENCODER = json.JSONEncoder(
    ensure_ascii=False,
    allow_nan=False,
    indent=None,
    separators=(",", ":"),
)
_FAST_JSON_ENCODE = _FAST_JSON_ENCODER.encode
_DEFAULT_JSON_ENCODER_INIT: Any = json.JSONEncoder.__init__
_DEFAULT_JSON_ENCODER_ENCODE: Any = json.JSONEncoder.encode
_DEFAULT_JSON_ENCODER_ITERENCODE: Any = json.JSONEncoder.iterencode
_DEFAULT_JSON_ENCODER_DEFAULT_METHOD: Any = json.JSONEncoder.default
_DEFAULT_JSON_ENCODER_DEFAULT: Any = _FAST_JSON_ENCODER.default
_JSON_ENCODER_NS: dict[str, Any] = (
    _DEFAULT_JSON_ENCODER_ITERENCODE.__globals__
    if isinstance(_DEFAULT_JSON_ENCODER_ITERENCODE, types.FunctionType)
    else {}
)
_DEFAULT_C_MAKE_ENCODER: Any = _JSON_ENCODER_NS.get("c_make_encoder")
_DEFAULT_ENCODE_BASESTRING: Any = _JSON_ENCODER_NS.get("encode_basestring")
_DEFAULT_ENCODE_BASESTRING_ASCII: Any = _JSON_ENCODER_NS.get("encode_basestring_ascii")
_CAN_FAST_C_JSON_HTTP: bool = (
    isinstance(_DEFAULT_C_MAKE_ENCODER, type)
    and getattr(_DEFAULT_C_MAKE_ENCODER, "__module__", None) == "_json"
    and getattr(_DEFAULT_C_MAKE_ENCODER, "__qualname__", None) == "Encoder"
    and isinstance(_DEFAULT_ENCODE_BASESTRING, types.BuiltinFunctionType)
    and getattr(_DEFAULT_ENCODE_BASESTRING, "__module__", None) == "_json"
    and getattr(_DEFAULT_ENCODE_BASESTRING, "__qualname__", None) == "encode_basestring"
    and json.JSONEncoder.__new__ is object.__new__
    and isinstance(_DEFAULT_JSON_ENCODER_INIT, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_INIT.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_INIT.__qualname__ == "JSONEncoder.__init__"
    and not hasattr(_DEFAULT_JSON_ENCODER_INIT, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_ENCODE, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_ENCODE.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_ENCODE.__qualname__ == "JSONEncoder.encode"
    and not hasattr(_DEFAULT_JSON_ENCODER_ENCODE, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_ITERENCODE, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_ITERENCODE.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_ITERENCODE.__qualname__ == "JSONEncoder.iterencode"
    and not hasattr(_DEFAULT_JSON_ENCODER_ITERENCODE, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_DEFAULT_METHOD, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_DEFAULT_METHOD.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_DEFAULT_METHOD.__qualname__ == "JSONEncoder.default"
    and not hasattr(_DEFAULT_JSON_ENCODER_DEFAULT_METHOD, "__wrapped__")
)
_CAN_FAST_C_JSON_STREAM: bool = (
    _CAN_FAST_C_JSON_HTTP
    and isinstance(_DEFAULT_ENCODE_BASESTRING_ASCII, types.BuiltinFunctionType)
    and getattr(_DEFAULT_ENCODE_BASESTRING_ASCII, "__module__", None) == "_json"
    and getattr(_DEFAULT_ENCODE_BASESTRING_ASCII, "__qualname__", None)
    == "encode_basestring_ascii"
    and isinstance(_DEFAULT_JSON_DUMPS, types.FunctionType)
    and _DEFAULT_JSON_DUMPS.__module__ == "json"
    and _DEFAULT_JSON_DUMPS.__qualname__ == "dumps"
    and not hasattr(_DEFAULT_JSON_DUMPS, "__wrapped__")
    and json.JSONEncoder.__module__ == "json.encoder"
    and json.JSONEncoder.__qualname__ == "JSONEncoder"
    and json.JSONEncoder.item_separator == ", "
    and json.JSONEncoder.key_separator == ": "
)
_DEFAULT_ENCODERS_BY_TYPE: dict[type[Any], Callable[[Any], Any]] = (
    _encoders_mod.ENCODERS_BY_TYPE
)
_DEFAULT_ENCODERS_BY_TYPE_SNAP: dict[type[Any], Callable[[Any], Any]] = dict(
    _DEFAULT_ENCODERS_BY_TYPE
)
_DEFAULT_ENCODERS_BY_CLASS_TUPLES: dict[Callable[[Any], Any], tuple[Any, ...]] = (
    _encoders_mod.encoders_by_class_tuples
)
_DEFAULT_ENCODERS_BY_CLASS_TUPLES_SNAP: dict[Callable[[Any], Any], tuple[Any, ...]] = (
    dict(_DEFAULT_ENCODERS_BY_CLASS_TUPLES)
)
_DEFAULT_ISOFORMAT: Any = _encoders_mod.isoformat
_DEFAULT_DECIMAL_ENCODER: Any = _encoders_mod.decimal_encoder
_CAN_FAST_UNANNOTATED_JSON_RESPONSE: bool = (
    isinstance(_DEFAULT_RESPONSE_INIT, types.FunctionType)
    and isinstance(_DEFAULT_JSON_RESPONSE_INIT, types.FunctionType)
    and isinstance(_DEFAULT_JSON_RESPONSE_RENDER, types.FunctionType)
    and isinstance(_DEFAULT_JSON_RESPONSE_INIT_HEADERS, types.FunctionType)
    and isinstance(_DEFAULT_JSONABLE_ENCODER, types.FunctionType)
    and isinstance(_DEFAULT_JSON_DUMPS, types.FunctionType)
    and _STARLETTE_RESPONSES_NS.get("__name__") == "starlette.responses"
    and "json" in _STARLETTE_RESPONSES_NS
    and _DEFAULT_JSON_DUMPS.__module__ == "json"
    and _DEFAULT_JSON_DUMPS.__qualname__ == "dumps"
    and not hasattr(_DEFAULT_JSON_DUMPS, "__wrapped__")
    and json.JSONEncoder.__module__ == "json.encoder"
    and json.JSONEncoder.__qualname__ == "JSONEncoder"
    and json.JSONEncoder.__new__ is object.__new__
    and isinstance(_DEFAULT_JSON_ENCODER_INIT, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_INIT.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_INIT.__qualname__ == "JSONEncoder.__init__"
    and not hasattr(_DEFAULT_JSON_ENCODER_INIT, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_ENCODE, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_ENCODE.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_ENCODE.__qualname__ == "JSONEncoder.encode"
    and not hasattr(_DEFAULT_JSON_ENCODER_ENCODE, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_ITERENCODE, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_ITERENCODE.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_ITERENCODE.__qualname__ == "JSONEncoder.iterencode"
    and not hasattr(_DEFAULT_JSON_ENCODER_ITERENCODE, "__wrapped__")
    and isinstance(_DEFAULT_JSON_ENCODER_DEFAULT_METHOD, types.FunctionType)
    and _DEFAULT_JSON_ENCODER_DEFAULT_METHOD.__module__ == "json.encoder"
    and _DEFAULT_JSON_ENCODER_DEFAULT_METHOD.__qualname__ == "JSONEncoder.default"
    and not hasattr(_DEFAULT_JSON_ENCODER_DEFAULT_METHOD, "__wrapped__")
    and _DEFAULT_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_INIT.__qualname__ == "Response.__init__"
    and not hasattr(_DEFAULT_RESPONSE_INIT, "__wrapped__")
    and _DEFAULT_JSON_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_JSON_RESPONSE_INIT.__qualname__ == "JSONResponse.__init__"
    and not hasattr(_DEFAULT_JSON_RESPONSE_INIT, "__wrapped__")
    and _DEFAULT_JSON_RESPONSE_RENDER.__module__ == "starlette.responses"
    and _DEFAULT_JSON_RESPONSE_RENDER.__qualname__ == "JSONResponse.render"
    and not hasattr(_DEFAULT_JSON_RESPONSE_RENDER, "__wrapped__")
    and _DEFAULT_JSON_RESPONSE_INIT_HEADERS.__module__ == "starlette.responses"
    and _DEFAULT_JSON_RESPONSE_INIT_HEADERS.__qualname__ == "Response.init_headers"
    and not hasattr(_DEFAULT_JSON_RESPONSE_INIT_HEADERS, "__wrapped__")
    and _DEFAULT_JSONABLE_ENCODER.__module__ == "fastapi.encoders"
    and _DEFAULT_JSONABLE_ENCODER.__qualname__ == "jsonable_encoder"
    and not hasattr(_DEFAULT_JSONABLE_ENCODER, "__wrapped__")
    and JSONResponse.media_type == "application/json"
    and JSONResponse.charset == "utf-8"
    and JSONResponse.__new__ is object.__new__
)
_CAN_FAST_BASE_MODEL_TO_JSON: bool = (
    isinstance(_DEFAULT_BASE_MODEL_DUMP, types.FunctionType)
    and _DEFAULT_BASE_MODEL_DUMP.__module__ == "pydantic.main"
    and _DEFAULT_BASE_MODEL_DUMP.__qualname__ == "BaseModel.model_dump"
    and not hasattr(_DEFAULT_BASE_MODEL_DUMP, "__wrapped__")
)
_PURE_JSON_PRIMITIVES = frozenset((str, int, float, bool, type(None)))
_PURE_JSON_NON_FLOAT_SCALARS = frozenset((str, int, bool, type(None)))
_PURE_JSON_ISSUPERSET = _PURE_JSON_PRIMITIVES.issuperset
_RICH_JSON_CONVERTERS: dict[type[Any], Callable[[Any], Any]] = {
    datetime.datetime: datetime.datetime.isoformat,
    datetime.date: datetime.date.isoformat,
    datetime.time: datetime.time.isoformat,
    datetime.timedelta: datetime.timedelta.total_seconds,
    Decimal: _DEFAULT_DECIMAL_ENCODER,
    uuid.UUID: str,
    bytes: bytes.decode,
    pathlib.Path: str,
    pathlib.PurePath: str,
    pathlib.PosixPath: str,
    pathlib.WindowsPath: str,
    pathlib.PurePosixPath: str,
    pathlib.PureWindowsPath: str,
    ipaddress.IPv4Address: str,
    ipaddress.IPv6Address: str,
    ipaddress.IPv4Interface: str,
    ipaddress.IPv6Interface: str,
    ipaddress.IPv4Network: str,
    ipaddress.IPv6Network: str,
}
_RICH_JSON_CONVERTER_GET = _RICH_JSON_CONVERTERS.get
_DATETIME_CLS = datetime.datetime
_DATETIME_ISOFORMAT: Any = datetime.datetime.isoformat
_UUID_CLS = uuid.UUID
_DECIMAL_CLS = Decimal
_RICH_JSON_SEQ_TYPES: frozenset[type[Any]] = frozenset((set, frozenset, deque))
_ENUM_VALUE_PROP: Any = Enum.__dict__["value"]
_ENUM_VALUE_IS_DATA_DESCRIPTOR: bool = any(
    "__set__" in b.__dict__ or "__delete__" in b.__dict__
    for b in type(_ENUM_VALUE_PROP).__mro__
)
_DEFAULT_ENUM_GETATTRIBUTE: Any = Enum.__getattribute__
_DC_ATTR_MISSING: Any = object()
_JSON_PREP_BAILOUT: Any = object()
_DC_FORBIDDEN_BASES = (BaseModel, dict, list, tuple, str, int, float)
# WeakKeyDictionary mapping a dataclass type to:
#   (id(dc_fields_map), raw_keys, field_names, can_fast, is_slotted, no_cls_attrs, forbidden_cls_keys)
# Values hold only primitive ints, bools, and str tuples/frozensets (never
# referencing cls, Field objects, or descriptors) so dynamically created
# dataclass types are always garbage-collected cleanly.
_fast_dc_json_cache: weakref.WeakKeyDictionary[
    type[Any],
    tuple[
        int,
        tuple[str, ...],
        tuple[str, ...],
        bool,
        bool,
        bool,
        frozenset[str],
    ],
] = weakref.WeakKeyDictionary()
_fast_dc_json_lock = threading.Lock()


def _is_default_encoders_lambda(fn: Any, attr_name: str) -> bool:
    return (
        isinstance(fn, types.FunctionType)
        and fn.__module__ == "fastapi.encoders"
        and fn.__qualname__ == "<lambda>"
        and fn.__closure__ is None
        and fn.__code__.co_argcount == 1
        and fn.__code__.co_kwonlyargcount == 0
        and fn.__code__.co_names == (attr_name,)
        and not hasattr(fn, "__wrapped__")
    )


def _verify_default_rich_encoders() -> bool:
    if not (
        isinstance(_DEFAULT_ISOFORMAT, types.FunctionType)
        and _DEFAULT_ISOFORMAT.__module__ == "fastapi.encoders"
        and _DEFAULT_ISOFORMAT.__qualname__ == "isoformat"
        and not hasattr(_DEFAULT_ISOFORMAT, "__wrapped__")
        and isinstance(_DEFAULT_DECIMAL_ENCODER, types.FunctionType)
        and _DEFAULT_DECIMAL_ENCODER.__module__ == "fastapi.encoders"
        and _DEFAULT_DECIMAL_ENCODER.__qualname__ == "decimal_encoder"
        and not hasattr(_DEFAULT_DECIMAL_ENCODER, "__wrapped__")
        and isinstance(_DEFAULT_ENCODERS_BY_TYPE, dict)
        and isinstance(_DEFAULT_ENCODERS_BY_CLASS_TUPLES, dict)
    ):
        return False
    if (
        _DEFAULT_ENCODERS_BY_TYPE.get(datetime.datetime) is not _DEFAULT_ISOFORMAT
        or _DEFAULT_ENCODERS_BY_TYPE.get(datetime.date) is not _DEFAULT_ISOFORMAT
        or _DEFAULT_ENCODERS_BY_TYPE.get(datetime.time) is not _DEFAULT_ISOFORMAT
        or _DEFAULT_ENCODERS_BY_TYPE.get(Decimal) is not _DEFAULT_DECIMAL_ENCODER
        or not _is_default_encoders_lambda(
            _DEFAULT_ENCODERS_BY_TYPE.get(bytes), "decode"
        )
        or not _is_default_encoders_lambda(
            _DEFAULT_ENCODERS_BY_TYPE.get(datetime.timedelta), "total_seconds"
        )
    ):
        return False
    expected_str_types = (
        uuid.UUID,
        pathlib.Path,
        ipaddress.IPv4Address,
        ipaddress.IPv4Interface,
        ipaddress.IPv4Network,
        ipaddress.IPv6Address,
        ipaddress.IPv6Interface,
        ipaddress.IPv6Network,
    )
    for t in expected_str_types:
        if _DEFAULT_ENCODERS_BY_TYPE.get(t) is not str:
            return False
    verified_keys: frozenset[type[Any]] = frozenset(
        (
            datetime.datetime,
            datetime.date,
            datetime.time,
            datetime.timedelta,
            Decimal,
            bytes,
            *expected_str_types,
        )
    )
    for k in _DEFAULT_ENCODERS_BY_TYPE:
        if k in verified_keys:
            continue
        if isinstance(k, type) and any(
            issubclass(rt, k) for rt in _RICH_JSON_CONVERTERS
        ):
            return False
    expected_tuples: dict[Callable[[Any], Any], tuple[Any, ...]] = {}
    for type_, encoder in _DEFAULT_ENCODERS_BY_TYPE.items():
        expected_tuples[encoder] = expected_tuples.get(encoder, ()) + (type_,)
    return _DEFAULT_ENCODERS_BY_CLASS_TUPLES == expected_tuples


_CAN_FAST_RICH_JSON: bool = _verify_default_rich_encoders()


def _encoders_by_type_is_default() -> bool:
    return (
        _CAN_FAST_RICH_JSON
        and _encoders_mod.ENCODERS_BY_TYPE is _DEFAULT_ENCODERS_BY_TYPE
        and _encoders_mod.ENCODERS_BY_TYPE == _DEFAULT_ENCODERS_BY_TYPE_SNAP
        and _encoders_mod.encoders_by_class_tuples is _DEFAULT_ENCODERS_BY_CLASS_TUPLES
        and _encoders_mod.encoders_by_class_tuples
        == _DEFAULT_ENCODERS_BY_CLASS_TUPLES_SNAP
        and _encoders_mod.isoformat is _DEFAULT_ISOFORMAT
        and _encoders_mod.decimal_encoder is _DEFAULT_DECIMAL_ENCODER
    )


def _is_descriptor_obj(obj: Any) -> bool:
    for base in type(obj).__mro__:
        d = base.__dict__
        if "__get__" in d or "__set__" in d or "__delete__" in d:
            return True
    return False


def _dc_descriptor_layout_matches(
    cls: type[Any],
    mro_bases: tuple[type[Any], ...],
    field_names: tuple[str, ...],
    is_slotted: bool,
) -> bool:
    if any("__getattr__" in base.__dict__ for base in mro_bases):
        return False
    if not field_names:
        return True
    if not is_slotted and cls.__dictoffset__ == 0:
        return False
    for name in field_names:
        found = _DC_ATTR_MISSING
        for base in mro_bases:
            attr = base.__dict__.get(name, _DC_ATTR_MISSING)
            if attr is not _DC_ATTR_MISSING:
                found = attr
                break
        if is_slotted:
            if not isinstance(found, types.MemberDescriptorType):
                return False
        else:
            if found is _DC_ATTR_MISSING:
                continue
            if isinstance(found, types.MemberDescriptorType) or _is_descriptor_obj(
                found
            ):
                return False
    return True


def _get_fast_dc_json_meta(
    cls: type[Any], dc_fields_map: dict[str, Any]
) -> tuple[tuple[str, ...], bool, bool]:
    cls_getattribute: Any = cls.__getattribute__
    if cls_getattribute is not object.__getattribute__:
        return (), False, False
    fields_id = id(dc_fields_map)
    with _fast_dc_json_lock:
        try:
            cached = _fast_dc_json_cache.get(cls)
        except TypeError:
            cached = None
    if (
        cached is not None
        and cached[0] == fields_id
        and len(dc_fields_map) == len(cached[1])
        and tuple(dc_fields_map) == cached[1]
    ):
        cached_names = cached[2]
        cached_can_fast = cached[3]
        cached_is_slotted = cached[4]
        mro = cls.__mro__
        if cached_can_fast and cached[5] and len(mro) == 2:
            if cls.__dict__.keys().isdisjoint(cached[6]):
                return cached_names, True, False
        elif cached_can_fast and _dc_descriptor_layout_matches(
            cls, mro[:-1], cached_names, cached_is_slotted
        ):
            return cached_names, True, cached_is_slotted
    raw_keys = tuple(dc_fields_map)
    mro = cls.__mro__
    mro_bases = mro[:-1]
    field_names = tuple(f.name for f in dataclasses.fields(cls))
    can_fast = (
        not issubclass(cls, _DC_FORBIDDEN_BASES)
        and not any(name.startswith("_sa") for name in field_names)
        and not any("__getattr__" in base.__dict__ for base in mro_bases)
    )
    all_member_slots = bool(field_names)
    any_member_slot = False
    if can_fast and field_names:
        for name in field_names:
            found = _DC_ATTR_MISSING
            for base in mro_bases:
                attr = base.__dict__.get(name, _DC_ATTR_MISSING)
                if attr is not _DC_ATTR_MISSING:
                    found = attr
                    break
            if found is _DC_ATTR_MISSING:
                all_member_slots = False
            elif isinstance(found, types.MemberDescriptorType):
                any_member_slot = True
            elif _is_descriptor_obj(found):
                can_fast = False
                all_member_slots = False
                break
            else:
                all_member_slots = False
        if any_member_slot and not all_member_slots:
            can_fast = False
        if can_fast and not all_member_slots and cls.__dictoffset__ == 0:
            can_fast = False
    is_slotted = can_fast and all_member_slots
    no_cls_attrs = False
    forbidden_cls_keys: frozenset[str] = frozenset((*field_names, "__getattr__"))
    if can_fast and not is_slotted and len(mro) == 2:
        no_cls_attrs = cls.__dict__.keys().isdisjoint(forbidden_cls_keys)
    entry = (
        fields_id,
        raw_keys,
        field_names,
        can_fast,
        is_slotted,
        no_cls_attrs,
        forbidden_cls_keys,
    )
    with _fast_dc_json_lock:
        try:
            _fast_dc_json_cache[cls] = entry
        except TypeError:
            pass
    return field_names, can_fast, is_slotted


def _is_safe_fast_enum_type(cls: type[Any]) -> bool:
    if not _ENUM_VALUE_IS_DATA_DESCRIPTOR:
        return False
    cls_getattribute: Any = cls.__getattribute__
    if cls_getattribute is not _DEFAULT_ENUM_GETATTRIBUTE or cls.__dictoffset__ == 0:
        return False
    mro = cls.__mro__
    mro_bases = mro[:-1]
    value_attr = _DC_ATTR_MISSING
    for base in mro_bases:
        base_dict = base.__dict__
        if "__getattr__" in base_dict:
            return False
        if "_value_" in base_dict and _is_descriptor_obj(base_dict["_value_"]):
            return False
        if value_attr is _DC_ATTR_MISSING:
            attr = base_dict.get("value", _DC_ATTR_MISSING)
            if attr is not _DC_ATTR_MISSING:
                value_attr = attr
    return value_attr is _ENUM_VALUE_PROP


def _prepare_dict_list_json_value(
    obj: list[Any],
    next_depth: int,
    ctx: list[Any],
) -> Any:
    _type = type
    _str = str
    _int = int
    _float = float
    _dict = dict
    _list = list
    _len = len
    _map = map
    pure = _PURE_JSON_PRIMITIVES
    _issuperset = _PURE_JSON_ISSUPERSET
    _rich_get = _RICH_JSON_CONVERTER_GET
    _dt_cls = _DATETIME_CLS
    _dt_iso = _DATETIME_ISOFORMAT
    _uuid_cls = _UUID_CLS
    _dec_cls = _DECIMAL_CLS

    sub_next_depth = next_depth + 1
    can_sub_dict = sub_next_depth < 32
    out_ld: list[Any] | None = None
    allow_rich = ctx[0]
    last_enum_t: Any = None
    for idx, item in enumerate(obj):
        it = _type(item)
        if it is _dict:
            sub_out: dict[str, Any] | None = None
            for k, v in item.items():
                if _type(k) is not _str or (k and k[0] == "_" and k.startswith("_sa")):
                    return _JSON_PREP_BAILOUT
                vt = _type(v)
                if vt in pure:
                    continue
                if vt is _list:
                    if not v:
                        continue
                    lv = _len(v)
                    if _type(v[0]) in pure and (
                        lv == 1
                        or (
                            _type(v[1]) in pure
                            and (lv == 2 or (_type(v[2]) in pure and lv == 3))
                        )
                        or (lv > 3 and _issuperset(_map(_type, v)))
                    ):
                        continue
                    if isinstance(v[0], BaseModel):
                        ctx[2] = True
                        return _JSON_PREP_BAILOUT
                    nv = _prepare_json_response_value(v, sub_next_depth, ctx)
                    allow_rich = ctx[0]
                elif vt is _dict:
                    if not v:
                        continue
                    if can_sub_dict:
                        flat_pure = True
                        for sk, sv in v.items():
                            if (
                                _type(sk) is not _str
                                or (sk and sk[0] == "_" and sk.startswith("_sa"))
                                or _type(sv) not in pure
                            ):
                                flat_pure = False
                                break
                        if flat_pure:
                            continue
                    nv = _prepare_json_response_value(v, sub_next_depth, ctx)
                    allow_rich = ctx[0]
                else:
                    if allow_rich is None:
                        allow_rich = _encoders_by_type_is_default()
                        ctx[0] = allow_rich
                    if not allow_rich:
                        if isinstance(v, BaseModel):
                            ctx[2] = True
                        return _JSON_PREP_BAILOUT
                    if vt is _dt_cls:
                        nv = _dt_iso(v)
                    elif vt is _uuid_cls:
                        nv = _str(v)
                    elif vt is _dec_cls:
                        exp = v.as_tuple().exponent
                        nv = _int(v) if _type(exp) is _int and exp >= 0 else _float(v)
                    elif vt is last_enum_t:
                        try:
                            ev = v.__dict__["_value_"]
                        except KeyError:
                            return _JSON_PREP_BAILOUT
                        if _type(ev) in pure:
                            nv = ev
                        else:
                            nv = _prepare_json_response_value(
                                ev, sub_next_depth + 1, ctx
                            )
                    else:
                        conv = _rich_get(vt)
                        if conv is not None:
                            nv = conv(v)
                        elif isinstance(v, BaseModel):
                            ctx[2] = True
                            return _JSON_PREP_BAILOUT
                        else:
                            nv = _prepare_json_response_value(v, sub_next_depth, ctx)
                            if (
                                nv is not _JSON_PREP_BAILOUT
                                and ctx[1] is not None
                                and ctx[1].get(vt) == 1
                            ):
                                last_enum_t = vt
                if nv is _JSON_PREP_BAILOUT:
                    return _JSON_PREP_BAILOUT
                if nv is not v:
                    if sub_out is None:
                        sub_out = item.copy()
                    sub_out[k] = nv
            if sub_out is not None:
                if out_ld is None:
                    out_ld = obj.copy()
                out_ld[idx] = sub_out
        elif it in pure:
            continue
        else:
            nv = _prepare_json_response_value(item, next_depth, ctx)
            allow_rich = ctx[0]
            if nv is _JSON_PREP_BAILOUT:
                return _JSON_PREP_BAILOUT
            if nv is not item:
                if out_ld is None:
                    out_ld = obj.copy()
                out_ld[idx] = nv
    return obj if out_ld is None else out_ld


def _prepare_dataclass_list_json_value(
    obj: list[Any],
    first_t: type[Any],
    fnames: tuple[str, ...],
    n_fields: int,
    next_depth: int,
    ctx: list[Any],
    type_cache: dict[type[Any], Any],
) -> Any:
    _type = type
    _str = str
    _int = int
    _float = float
    _dict = dict
    _list = list
    _len = len
    _map = map
    pure = _PURE_JSON_PRIMITIVES
    _issuperset = _PURE_JSON_ISSUPERSET
    _rich_get = _RICH_JSON_CONVERTER_GET
    _dt_cls = _DATETIME_CLS
    _dt_iso = _DATETIME_ISOFORMAT
    _uuid_cls = _UUID_CLS
    _dec_cls = _DECIMAL_CLS

    dc_next_depth = next_depth + 1
    can_sub_dc_list = dc_next_depth + 1 < 32
    can_nested_dc = dc_next_depth < 32
    out_dc_list: list[Any] = []
    append = out_dc_list.append
    last_enum_t: Any = None
    last_sub_dc_t: Any = None
    last_sub_dc_fnames: tuple[str, ...] = ()
    last_sub_dc_n = 0
    last_nested_dc_t: Any = None
    last_nested_dc_fnames: tuple[str, ...] = ()
    likely_converts = False
    for item in obj:
        if _type(item) is first_t:
            d = item.__dict__
            if likely_converts:
                dc_built: dict[str, Any] = {}
                key_ok = True
                for k in fnames:
                    try:
                        v = d[k]
                    except KeyError:
                        key_ok = False
                        break
                    vt = _type(v)
                    if vt in pure:
                        dc_built[k] = v
                        continue
                    if vt is _dt_cls:
                        dc_built[k] = _dt_iso(v)
                        continue
                    if vt is _uuid_cls:
                        dc_built[k] = _str(v)
                        continue
                    if vt is _dec_cls:
                        exp = v.as_tuple().exponent
                        dc_built[k] = (
                            _int(v) if _type(exp) is _int and exp >= 0 else _float(v)
                        )
                        continue
                    if vt is last_enum_t:
                        try:
                            ev = v.__dict__["_value_"]
                        except KeyError:
                            return _JSON_PREP_BAILOUT
                        if _type(ev) in pure:
                            dc_built[k] = ev
                        else:
                            nv = _prepare_json_response_value(
                                ev, dc_next_depth + 1, ctx
                            )
                            if nv is _JSON_PREP_BAILOUT:
                                return _JSON_PREP_BAILOUT
                            dc_built[k] = nv
                        continue
                    if vt is _list:
                        if not v:
                            dc_built[k] = v
                            continue
                        lv = _len(v)
                        if _type(v[0]) in pure and (
                            lv == 1
                            or (
                                _type(v[1]) in pure
                                and (lv == 2 or (_type(v[2]) in pure and lv == 3))
                            )
                            or (lv > 3 and _issuperset(_map(_type, v)))
                        ):
                            dc_built[k] = v
                            continue
                        if can_sub_dc_list:
                            st0 = _type(v[0])
                            if st0 is not last_sub_dc_t and (
                                st0 not in pure
                                and st0 is not _dict
                                and st0 is not _list
                                and st0 is not tuple
                                and _rich_get(st0) is None
                            ):
                                sm = type_cache.get(st0)
                                if sm is None:
                                    sd_map = getattr(
                                        st0,
                                        "__dataclass_fields__",
                                        _DC_ATTR_MISSING,
                                    )
                                    if (
                                        sd_map is not _DC_ATTR_MISSING
                                        and not isinstance(v[0], type)
                                        and _type(sd_map) is _dict
                                    ):
                                        sfn, scf, ssl = _get_fast_dc_json_meta(
                                            st0, sd_map
                                        )
                                        sm = (sfn, ssl, _len(sfn)) if scf else False
                                        type_cache[st0] = sm
                                if isinstance(sm, tuple) and not sm[1] and sm[2] > 0:
                                    last_sub_dc_t = st0
                                    last_sub_dc_fnames = sm[0]
                                    last_sub_dc_n = sm[2]
                            if st0 is last_sub_dc_t:
                                sub_list: list[Any] = []
                                sub_append = sub_list.append
                                for sub_item in v:
                                    if _type(sub_item) is last_sub_dc_t:
                                        sd = sub_item.__dict__
                                        if (
                                            _len(sd) == last_sub_dc_n
                                            and tuple(sd) == last_sub_dc_fnames
                                        ):
                                            sd_out: dict[str, Any] | None = None
                                            sd_ok = True
                                            for sk, sv in sd.items():
                                                svt = _type(sv)
                                                if svt in pure:
                                                    continue
                                                if svt is _dt_cls:
                                                    snv: Any = _dt_iso(sv)
                                                elif svt is _uuid_cls:
                                                    snv = _str(sv)
                                                elif svt is _dec_cls:
                                                    sexp = sv.as_tuple().exponent
                                                    snv = (
                                                        _int(sv)
                                                        if _type(sexp) is _int
                                                        and sexp >= 0
                                                        else _float(sv)
                                                    )
                                                else:
                                                    sd_ok = False
                                                    break
                                                if sd_out is None:
                                                    sd_out = sd.copy()
                                                sd_out[sk] = snv
                                            if sd_ok:
                                                sub_append(
                                                    sd if sd_out is None else sd_out
                                                )
                                                continue
                                    snv_fb = _prepare_json_response_value(
                                        sub_item,
                                        dc_next_depth + 1,
                                        ctx,
                                    )
                                    if snv_fb is _JSON_PREP_BAILOUT:
                                        return _JSON_PREP_BAILOUT
                                    sub_append(snv_fb)
                                dc_built[k] = sub_list
                                continue
                        nv = _prepare_json_response_value(v, dc_next_depth, ctx)
                        if nv is _JSON_PREP_BAILOUT:
                            return _JSON_PREP_BAILOUT
                        dc_built[k] = nv
                        continue
                    if can_nested_dc and vt is last_nested_dc_t:
                        nd = v.__dict__
                        nd_built: dict[str, Any] = {}
                        nd_ok = True
                        for nk in last_nested_dc_fnames:
                            try:
                                nv_i = nd[nk]
                            except KeyError:
                                nd_ok = False
                                break
                            nvt = _type(nv_i)
                            if nvt in pure:
                                nd_built[nk] = nv_i
                            elif nvt is _dt_cls:
                                nd_built[nk] = _dt_iso(nv_i)
                            elif nvt is _uuid_cls:
                                nd_built[nk] = _str(nv_i)
                            elif nvt is _dec_cls:
                                nexp = nv_i.as_tuple().exponent
                                nd_built[nk] = (
                                    _int(nv_i)
                                    if _type(nexp) is _int and nexp >= 0
                                    else _float(nv_i)
                                )
                            elif nvt is last_enum_t:
                                try:
                                    nev = nv_i.__dict__["_value_"]
                                except KeyError:
                                    return _JSON_PREP_BAILOUT
                                if _type(nev) in pure:
                                    nd_built[nk] = nev
                                else:
                                    nd_ok = False
                                    break
                            else:
                                nd_ok = False
                                break
                        if nd_ok:
                            dc_built[k] = nd_built
                            continue
                    conv = _rich_get(vt)
                    if conv is not None:
                        dc_built[k] = conv(v)
                    else:
                        nv = _prepare_json_response_value(v, dc_next_depth, ctx)
                        if nv is _JSON_PREP_BAILOUT:
                            return _JSON_PREP_BAILOUT
                        tc_entry = type_cache.get(vt)
                        if tc_entry == 1:
                            last_enum_t = vt
                        elif (
                            can_nested_dc
                            and isinstance(tc_entry, tuple)
                            and not tc_entry[1]
                            and tc_entry[2] > 0
                        ):
                            last_nested_dc_t = vt
                            last_nested_dc_fnames = tc_entry[0]
                        dc_built[k] = nv
                if key_ok:
                    append(dc_built)
                    continue
            elif _len(d) == n_fields and tuple(d) == fnames:
                dc_out: dict[str, Any] | None = None
                for k, v in d.items():
                    vt = _type(v)
                    if vt in pure:
                        continue
                    if vt is _dt_cls:
                        nv = _dt_iso(v)
                    elif vt is _uuid_cls:
                        nv = _str(v)
                    elif vt is _dec_cls:
                        exp = v.as_tuple().exponent
                        nv = _int(v) if _type(exp) is _int and exp >= 0 else _float(v)
                    elif vt is last_enum_t:
                        try:
                            ev = v.__dict__["_value_"]
                        except KeyError:
                            return _JSON_PREP_BAILOUT
                        if _type(ev) in pure:
                            nv = ev
                        else:
                            nv = _prepare_json_response_value(
                                ev, dc_next_depth + 1, ctx
                            )
                            if nv is _JSON_PREP_BAILOUT:
                                return _JSON_PREP_BAILOUT
                    elif vt is _list:
                        if not v:
                            continue
                        lv = _len(v)
                        if _type(v[0]) in pure and (
                            lv == 1
                            or (
                                _type(v[1]) in pure
                                and (lv == 2 or (_type(v[2]) in pure and lv == 3))
                            )
                            or (lv > 3 and _issuperset(_map(_type, v)))
                        ):
                            continue
                        nv = _prepare_json_response_value(v, dc_next_depth, ctx)
                        if nv is _JSON_PREP_BAILOUT:
                            return _JSON_PREP_BAILOUT
                        if can_sub_dc_list:
                            st0 = _type(v[0])
                            sm0 = type_cache.get(st0)
                            if isinstance(sm0, tuple) and not sm0[1] and sm0[2] > 0:
                                last_sub_dc_t = st0
                                last_sub_dc_fnames = sm0[0]
                                last_sub_dc_n = sm0[2]
                    else:
                        conv = _rich_get(vt)
                        if conv is not None:
                            nv = conv(v)
                        else:
                            nv = _prepare_json_response_value(v, dc_next_depth, ctx)
                            if nv is _JSON_PREP_BAILOUT:
                                return _JSON_PREP_BAILOUT
                            tc_entry = type_cache.get(vt)
                            if tc_entry == 1:
                                last_enum_t = vt
                            elif (
                                can_nested_dc
                                and isinstance(tc_entry, tuple)
                                and not tc_entry[1]
                                and tc_entry[2] > 0
                            ):
                                last_nested_dc_t = vt
                                last_nested_dc_fnames = tc_entry[0]
                    if nv is not v:
                        if dc_out is None:
                            dc_out = d.copy()
                        dc_out[k] = nv
                if dc_out is not None:
                    likely_converts = True
                    append(dc_out)
                else:
                    append(d)
                continue
        nv = _prepare_json_response_value(item, next_depth, ctx)
        if nv is _JSON_PREP_BAILOUT:
            return _JSON_PREP_BAILOUT
        append(nv)
    return out_dc_list


def _prepare_json_response_value(
    obj: Any,
    depth: int,
    ctx: list[Any],
) -> Any:
    """Single-pass copy-on-write preparation for sound pure-C JSON encoding.

    ``ctx`` is a 3-element per-call state list ``[allow_rich, type_cache, has_model]``:
    - ``ctx[0]``: ``None`` (lazily checks ``_encoders_by_type_is_default()`` on
      first non-pure value), ``True`` (rich stdlib/dataclass/Enum enabled), or
      ``False`` (pure JSON only).
    - ``ctx[1]``: lazily created per-call ``dict[type, Any]`` caching dataclass
      and Enum metadata across homogeneous payloads.
    - ``ctx[2]``: ``True`` if bailout was caused by encountering a ``BaseModel``
      (enabling direct envelope byte assembly without altering the bailout sentinel).

    Returns a pure-JSON object graph (exact ``str``/``int``/``float``/``bool``/
    ``None``/``dict``/``list``/``tuple``, depth < 32, no ``_sa*`` keys) sharing
    untouched containers by reference, or ``_JSON_PREP_BAILOUT`` on any
    unsupported/unsafe value.
    """
    pure = _PURE_JSON_PRIMITIVES
    obj_type = type(obj)
    if obj_type in pure:
        return obj
    if depth >= 32:
        return _JSON_PREP_BAILOUT
    next_depth = depth + 1

    if obj_type is dict:
        out: dict[str, Any] | None = None
        for k, v in obj.items():
            if type(k) is not str or (k and k[0] == "_" and k.startswith("_sa")):
                return _JSON_PREP_BAILOUT
            vt = type(v)
            if vt in pure:
                continue
            if vt is list:
                if not v:
                    continue
                lv = len(v)
                if type(v[0]) in pure and (
                    lv == 1
                    or (
                        type(v[1]) in pure
                        and (lv == 2 or (type(v[2]) in pure and lv == 3))
                    )
                    or (lv > 3 and _PURE_JSON_ISSUPERSET(map(type, v)))
                ):
                    continue
                if isinstance(v[0], BaseModel):
                    ctx[2] = True
                    return _JSON_PREP_BAILOUT
                nv = _prepare_json_response_value(v, next_depth, ctx)
            elif vt is dict:
                if not v:
                    continue
                if next_depth < 32:
                    flat_pure = True
                    for sk, sv in v.items():
                        if (
                            type(sk) is not str
                            or (sk and sk[0] == "_" and sk.startswith("_sa"))
                            or type(sv) not in pure
                        ):
                            flat_pure = False
                            break
                    if flat_pure:
                        continue
                nv = _prepare_json_response_value(v, next_depth, ctx)
            else:
                conv = _RICH_JSON_CONVERTER_GET(vt)
                if conv is not None:
                    allow_rich = ctx[0]
                    if allow_rich is None:
                        allow_rich = _encoders_by_type_is_default()
                        ctx[0] = allow_rich
                    if not allow_rich:
                        return _JSON_PREP_BAILOUT
                    nv = conv(v)
                elif isinstance(v, BaseModel):
                    ctx[2] = True
                    return _JSON_PREP_BAILOUT
                else:
                    nv = _prepare_json_response_value(v, next_depth, ctx)
            if nv is _JSON_PREP_BAILOUT:
                return _JSON_PREP_BAILOUT
            if nv is not v:
                if out is None:
                    out = obj.copy()
                out[k] = nv
        return obj if out is None else out

    if obj_type is list:
        if not obj:
            return obj
        first = obj[0]
        first_t = type(first)
        if first_t in pure:
            lobj = len(obj)
            if (
                lobj == 1
                or (
                    type(obj[1]) in pure
                    and (lobj == 2 or (type(obj[2]) in pure and lobj == 3))
                )
                or (lobj > 3 and _PURE_JSON_ISSUPERSET(map(type, obj)))
            ):
                return obj
        elif first_t is dict and next_depth < 32:
            return _prepare_dict_list_json_value(obj, next_depth, ctx)
        elif (
            first_t is not list
            and first_t is not tuple
            and next_depth < 32
            and _RICH_JSON_CONVERTER_GET(first_t) is None
        ):
            if isinstance(first, BaseModel):
                ctx[2] = True
                return _JSON_PREP_BAILOUT
            allow_rich = ctx[0]
            if allow_rich is None:
                allow_rich = _encoders_by_type_is_default()
                ctx[0] = allow_rich
            if not allow_rich:
                return _JSON_PREP_BAILOUT
            type_cache: dict[type[Any], Any] | None = ctx[1]
            if type_cache is None:
                type_cache = {}
                ctx[1] = type_cache
            dc_meta = type_cache.get(first_t)
            if dc_meta is None:
                dc_fields_map = getattr(
                    first_t, "__dataclass_fields__", _DC_ATTR_MISSING
                )
                if dc_fields_map is not _DC_ATTR_MISSING and not isinstance(
                    first, type
                ):
                    if type(dc_fields_map) is dict:
                        fnames, can_fast, is_slotted = _get_fast_dc_json_meta(
                            first_t, dc_fields_map
                        )
                        if can_fast:
                            dc_meta = (fnames, is_slotted, len(fnames))
                            type_cache[first_t] = dc_meta
                        else:
                            type_cache[first_t] = False
                            return _JSON_PREP_BAILOUT
                    else:
                        type_cache[first_t] = False
                        return _JSON_PREP_BAILOUT
            if isinstance(dc_meta, tuple) and not dc_meta[1] and dc_meta[2] > 0:
                return _prepare_dataclass_list_json_value(
                    obj,
                    first_t,
                    dc_meta[0],
                    dc_meta[2],
                    next_depth,
                    ctx,
                    type_cache,
                )

        out_list: list[Any] | None = None
        for idx, item in enumerate(obj):
            it = type(item)
            if it in pure:
                continue
            conv = _RICH_JSON_CONVERTER_GET(it)
            if conv is not None:
                allow_rich = ctx[0]
                if allow_rich is None:
                    allow_rich = _encoders_by_type_is_default()
                    ctx[0] = allow_rich
                if not allow_rich:
                    return _JSON_PREP_BAILOUT
                nv = conv(item)
            else:
                nv = _prepare_json_response_value(item, next_depth, ctx)
            if nv is _JSON_PREP_BAILOUT:
                return _JSON_PREP_BAILOUT
            if nv is not item:
                if out_list is None:
                    out_list = obj.copy()
                out_list[idx] = nv
        return obj if out_list is None else out_list

    if obj_type is tuple:
        if not obj:
            return obj
        lt = len(obj)
        if type(obj[0]) in pure and (
            lt == 1
            or (
                type(obj[1]) in pure and (lt == 2 or (type(obj[2]) in pure and lt == 3))
            )
            or (lt > 3 and _PURE_JSON_ISSUPERSET(map(type, obj)))
        ):
            return obj
        out_t: list[Any] | None = None
        for idx, item in enumerate(obj):
            it = type(item)
            if it in pure:
                continue
            conv = _RICH_JSON_CONVERTER_GET(it)
            if conv is not None:
                allow_rich = ctx[0]
                if allow_rich is None:
                    allow_rich = _encoders_by_type_is_default()
                    ctx[0] = allow_rich
                if not allow_rich:
                    return _JSON_PREP_BAILOUT
                nv = conv(item)
            else:
                nv = _prepare_json_response_value(item, next_depth, ctx)
            if nv is _JSON_PREP_BAILOUT:
                return _JSON_PREP_BAILOUT
            if nv is not item:
                if out_t is None:
                    out_t = list(obj)
                out_t[idx] = nv
        return obj if out_t is None else out_t

    if isinstance(obj, BaseModel):
        ctx[2] = True
        return _JSON_PREP_BAILOUT

    allow_rich = ctx[0]
    if allow_rich is None:
        allow_rich = _encoders_by_type_is_default()
        ctx[0] = allow_rich
    if not allow_rich:
        return _JSON_PREP_BAILOUT

    if obj_type is _DATETIME_CLS:
        return _DATETIME_ISOFORMAT(obj)
    if obj_type is _UUID_CLS:
        return str(obj)
    if obj_type is _DECIMAL_CLS:
        exp = obj.as_tuple().exponent
        return int(obj) if type(exp) is int and exp >= 0 else float(obj)

    conv = _RICH_JSON_CONVERTER_GET(obj_type)
    if conv is not None:
        return conv(obj)

    if obj_type in _RICH_JSON_SEQ_TYPES:
        res: list[Any] = []
        append = res.append
        for item in obj:
            it = type(item)
            if it in pure:
                append(item)
            else:
                conv = _RICH_JSON_CONVERTER_GET(it)
                if conv is not None:
                    append(conv(item))
                else:
                    nv = _prepare_json_response_value(item, next_depth, ctx)
                    if nv is _JSON_PREP_BAILOUT:
                        return _JSON_PREP_BAILOUT
                    append(nv)
        return res

    type_cache = ctx[1]
    if type_cache is None:
        type_cache = {}
        ctx[1] = type_cache
    cached = type_cache.get(obj_type)
    if cached is None:
        dc_fields_map = getattr(obj_type, "__dataclass_fields__", _DC_ATTR_MISSING)
        if dc_fields_map is not _DC_ATTR_MISSING and not isinstance(obj, type):
            if type(dc_fields_map) is not dict:
                type_cache[obj_type] = False
                return _JSON_PREP_BAILOUT
            field_names, can_fast, is_slotted = _get_fast_dc_json_meta(
                obj_type, dc_fields_map
            )
            if not can_fast:
                type_cache[obj_type] = False
                return _JSON_PREP_BAILOUT
            cached = (field_names, is_slotted, len(field_names))
            type_cache[obj_type] = cached
        elif isinstance(obj, Enum):
            if _is_safe_fast_enum_type(obj_type):
                cached = 1
                type_cache[obj_type] = cached
            else:
                type_cache[obj_type] = False
                return _JSON_PREP_BAILOUT
        else:
            type_cache[obj_type] = False
            return _JSON_PREP_BAILOUT

    if cached is False:
        return _JSON_PREP_BAILOUT

    if not isinstance(cached, tuple):
        try:
            ev = obj.__dict__["_value_"]
        except KeyError:
            return _JSON_PREP_BAILOUT
        evt = type(ev)
        if evt in pure:
            return ev
        conv = _RICH_JSON_CONVERTER_GET(evt)
        if conv is not None:
            return conv(ev)
        return _prepare_json_response_value(ev, next_depth, ctx)

    field_names, is_slotted, n_fields = cached
    if not n_fields:
        return {}
    if not is_slotted:
        d = obj.__dict__
        if len(d) == n_fields and tuple(d) == field_names:
            dc_out = None
            for k, v in d.items():
                vt = type(v)
                if vt in pure:
                    continue
                if vt is _DATETIME_CLS:
                    nv = _DATETIME_ISOFORMAT(v)
                elif vt is _UUID_CLS:
                    nv = str(v)
                elif vt is _DECIMAL_CLS:
                    exp = v.as_tuple().exponent
                    nv = int(v) if type(exp) is int and exp >= 0 else float(v)
                elif vt is list:
                    if not v:
                        continue
                    lv = len(v)
                    if type(v[0]) in pure and (
                        lv == 1
                        or (
                            type(v[1]) in pure
                            and (lv == 2 or (type(v[2]) in pure and lv == 3))
                        )
                        or (lv > 3 and _PURE_JSON_ISSUPERSET(map(type, v)))
                    ):
                        continue
                    nv = _prepare_json_response_value(v, next_depth, ctx)
                    if nv is _JSON_PREP_BAILOUT:
                        return _JSON_PREP_BAILOUT
                else:
                    conv = _RICH_JSON_CONVERTER_GET(vt)
                    if conv is not None:
                        nv = conv(v)
                    else:
                        nv = _prepare_json_response_value(v, next_depth, ctx)
                        if nv is _JSON_PREP_BAILOUT:
                            return _JSON_PREP_BAILOUT
                if nv is not v:
                    if dc_out is None:
                        dc_out = d.copy()
                    dc_out[k] = nv
            return d if dc_out is None else dc_out
        dc_res: dict[str, Any] = {}
        for name in field_names:
            v = d.get(name, _DC_ATTR_MISSING)
            if v is _DC_ATTR_MISSING:
                return _JSON_PREP_BAILOUT
            vt = type(v)
            if vt in pure:
                dc_res[name] = v
            elif vt is _DATETIME_CLS:
                dc_res[name] = _DATETIME_ISOFORMAT(v)
            elif vt is _UUID_CLS:
                dc_res[name] = str(v)
            elif vt is _DECIMAL_CLS:
                exp = v.as_tuple().exponent
                dc_res[name] = int(v) if type(exp) is int and exp >= 0 else float(v)
            else:
                conv = _RICH_JSON_CONVERTER_GET(vt)
                if conv is not None:
                    dc_res[name] = conv(v)
                else:
                    nv = _prepare_json_response_value(v, next_depth, ctx)
                    if nv is _JSON_PREP_BAILOUT:
                        return _JSON_PREP_BAILOUT
                    dc_res[name] = nv
        return dc_res
    dc_sres: dict[str, Any] = {}
    for name in field_names:
        try:
            v = getattr(obj, name)
        except AttributeError:
            return _JSON_PREP_BAILOUT
        vt = type(v)
        if vt in pure:
            dc_sres[name] = v
        elif vt is _DATETIME_CLS:
            dc_sres[name] = _DATETIME_ISOFORMAT(v)
        elif vt is _UUID_CLS:
            dc_sres[name] = str(v)
        elif vt is _DECIMAL_CLS:
            exp = v.as_tuple().exponent
            dc_sres[name] = int(v) if type(exp) is int and exp >= 0 else float(v)
        else:
            conv = _RICH_JSON_CONVERTER_GET(vt)
            if conv is not None:
                dc_sres[name] = conv(v)
            else:
                nv = _prepare_json_response_value(v, next_depth, ctx)
                if nv is _JSON_PREP_BAILOUT:
                    return _JSON_PREP_BAILOUT
                dc_sres[name] = nv
    return dc_sres


_C_HTTP_JSON_ENCODE_PURE: Any = (
    _DEFAULT_C_MAKE_ENCODER(
        None,
        _DEFAULT_JSON_ENCODER_DEFAULT,
        _DEFAULT_ENCODE_BASESTRING,
        None,
        ":",
        ",",
        False,
        False,
        False,
    )
    if _CAN_FAST_C_JSON_HTTP
    else None
)
_C_STREAM_JSON_ENCODE_PURE: Any = (
    _DEFAULT_C_MAKE_ENCODER(
        None,
        _DEFAULT_JSON_ENCODER_DEFAULT,
        _DEFAULT_ENCODE_BASESTRING_ASCII,
        None,
        ": ",
        ", ",
        False,
        False,
        False,
    )
    if _CAN_FAST_C_JSON_STREAM
    else None
)


def _encode_http_json_bytes_with_markers(content: Any) -> bytes:
    if isinstance(content, str):
        encoded_str: str = _DEFAULT_ENCODE_BASESTRING(content)
        return encoded_str.encode("utf-8")
    return "".join(
        _DEFAULT_C_MAKE_ENCODER(
            {},
            _DEFAULT_JSON_ENCODER_DEFAULT,
            _DEFAULT_ENCODE_BASESTRING,
            None,
            ":",
            ",",
            False,
            False,
            False,
        )(content, 0)
    ).encode("utf-8")


_SAFE_JSON_LEAF_SCHEMA_TYPES = frozenset(
    (
        "str",
        "int",
        "bool",
        "none",
        "date",
        "time",
        "datetime",
        "timedelta",
        "uuid",
        "url",
        "multi-host-url",
        "decimal",
        "bytes",
    )
)
# Stateless Rust list[Any] serializer used for homogeneous BaseModel lists whose
# model_config uses default JSON serialization settings. Holds zero references
# to any user BaseModel class so dynamically created models are always GC-collected.
_LIST_ANY_TO_JSON: Any = _PydanticSchemaSerializer(
    _pydantic_core_schema.list_schema(_pydantic_core_schema.any_schema())
).to_json
# Weakref-keyed cache mapping a BaseModel subclass to:
#   (id(core_schema), id(serializer), can_direct_to_json, float_field_names, can_any_list_to_json)
# Values hold only primitive ints/bools/str tuples (never referencing cls,
# core_schema, or serializer) so dynamically created and self-referential
# BaseModel classes are always garbage-collected cleanly.
_base_model_to_json_cache: weakref.WeakKeyDictionary[
    type[Any], tuple[int, int, bool, tuple[str, ...], bool]
] = weakref.WeakKeyDictionary()
_base_model_to_json_lock = threading.Lock()


def _is_pure_json_response_value(obj: Any, depth: int = 0) -> bool:
    return (
        _prepare_json_response_value(obj, depth, [False, None, False])
        is not _JSON_PREP_BAILOUT
    )


def _schema_is_direct_to_json_safe(
    schema: Any,
    defs: dict[str, dict[str, Any]],
    visited: set[tuple[str, bool]],
    *,
    allow_float: bool,
    top_level_model: bool,
    float_fields: list[str],
    default_ser_config: list[bool],
    field_name: str | None = None,
    depth: int = 0,
) -> bool:
    if depth >= 48 or not isinstance(schema, dict) or "serialization" in schema:
        return False
    stype = schema.get("type")
    if stype in _SAFE_JSON_LEAF_SCHEMA_TYPES:
        return True
    if stype == "float":
        if not allow_float or field_name is None:
            return False
        if field_name not in float_fields:
            float_fields.append(field_name)
        return True
    if stype == "literal":
        expected = schema.get("expected")
        return isinstance(expected, (list, tuple)) and all(
            type(v) in _PURE_JSON_NON_FLOAT_SCALARS for v in expected
        )
    if stype == "enum":
        members = schema.get("members")
        return isinstance(members, (list, tuple)) and all(
            type(getattr(m, "value", None)) in _PURE_JSON_NON_FLOAT_SCALARS
            for m in members
        )
    if stype == "definitions":
        raw_defs = schema.get("definitions")
        if isinstance(raw_defs, list):
            for entry in raw_defs:
                if isinstance(entry, dict):
                    ref = entry.get("ref")
                    if isinstance(ref, str):
                        defs[ref] = entry
        return _schema_is_direct_to_json_safe(
            schema.get("schema"),
            defs,
            visited,
            allow_float=allow_float,
            top_level_model=top_level_model,
            float_fields=float_fields,
            default_ser_config=default_ser_config,
            field_name=field_name,
            depth=depth + 1,
        )
    if stype == "definition-ref":
        ref = schema.get("schema_ref")
        if not isinstance(ref, str):
            return False
        visit_key = (ref, top_level_model)
        if visit_key in visited:
            return True
        target = defs.get(ref)
        if target is None:
            return False
        visited.add(visit_key)
        return _schema_is_direct_to_json_safe(
            target,
            defs,
            visited,
            allow_float=allow_float,
            top_level_model=top_level_model,
            float_fields=float_fields,
            default_ser_config=default_ser_config,
            field_name=field_name,
            depth=depth + 1,
        )
    if stype in ("nullable", "default"):
        return _schema_is_direct_to_json_safe(
            schema.get("schema"),
            defs,
            visited,
            allow_float=allow_float,
            top_level_model=False,
            float_fields=float_fields,
            default_ser_config=default_ser_config,
            field_name=field_name,
            depth=depth + 1,
        )
    if stype in ("list", "set", "frozenset"):
        items_schema = schema.get("items_schema")
        if not isinstance(items_schema, dict):
            return False
        return _schema_is_direct_to_json_safe(
            items_schema,
            defs,
            visited,
            allow_float=False,
            top_level_model=False,
            float_fields=float_fields,
            default_ser_config=default_ser_config,
            depth=depth + 1,
        )
    if stype == "tuple":
        items_schema = schema.get("items_schema")
        if not isinstance(items_schema, list):
            return False
        return all(
            _schema_is_direct_to_json_safe(
                sub,
                defs,
                visited,
                allow_float=False,
                top_level_model=False,
                float_fields=float_fields,
                default_ser_config=default_ser_config,
                depth=depth + 1,
            )
            for sub in items_schema
        )
    if stype == "union":
        choices = schema.get("choices")
        if not isinstance(choices, list):
            return False
        for choice in choices:
            sub = choice[0] if isinstance(choice, tuple) and choice else choice
            if not _schema_is_direct_to_json_safe(
                sub,
                defs,
                visited,
                allow_float=allow_float,
                top_level_model=False,
                float_fields=float_fields,
                default_ser_config=default_ser_config,
                field_name=field_name,
                depth=depth + 1,
            ):
                return False
        return True
    if stype == "tagged-union":
        choices_map = schema.get("choices")
        if not isinstance(choices_map, dict):
            return False
        return all(
            _schema_is_direct_to_json_safe(
                sub,
                defs,
                visited,
                allow_float=False,
                top_level_model=False,
                float_fields=float_fields,
                default_ser_config=default_ser_config,
                depth=depth + 1,
            )
            for sub in choices_map.values()
        )
    if stype == "model":
        if schema.get("root_model"):
            return False
        sub_cls = schema.get("cls")
        if not isinstance(sub_cls, type) or not issubclass(sub_cls, BaseModel):
            return False
        mc = sub_cls.model_config
        if (
            sub_cls.model_dump is not _DEFAULT_BASE_MODEL_DUMP
            or mc.get("extra", "ignore") == "allow"
            or bool(mc.get("polymorphic_serialization", False))
            or bool(mc.get("json_encoders"))
        ):
            return False
        if default_ser_config[0] and (
            mc.get("ser_json_timedelta", "iso8601") != "iso8601"
            or mc.get("ser_json_temporal", "iso8601") != "iso8601"
            or mc.get("ser_json_bytes", "utf8") != "utf8"
            or mc.get("ser_json_inf_nan", "null") != "null"
        ):
            default_ser_config[0] = False
        decorators = getattr(sub_cls, "__pydantic_decorators__", None)
        if decorators is None or (
            decorators.field_serializers or decorators.model_serializers
        ):
            return False
        inner = schema.get("schema")
        if (
            not isinstance(inner, dict)
            or inner.get("type") != "model-fields"
            or "serialization" in inner
            or inner.get("extras_schema")
            or inner.get("computed_fields")
        ):
            return False
        fields = inner.get("fields")
        if not isinstance(fields, dict):
            return False
        ref = schema.get("ref")
        if isinstance(ref, str):
            visited.add((ref, top_level_model))
        for fname, fschema in fields.items():
            if not isinstance(fname, str) or fname.startswith("_sa"):
                return False
            if not isinstance(fschema, dict) or "serialization" in fschema:
                return False
            ser_alias = fschema.get("serialization_alias")
            if isinstance(ser_alias, str) and ser_alias.startswith("_sa"):
                return False
            val_alias = fschema.get("validation_alias")
            if isinstance(val_alias, str) and val_alias.startswith("_sa"):
                return False
            if not _schema_is_direct_to_json_safe(
                fschema.get("schema"),
                defs,
                visited,
                allow_float=top_level_model,
                top_level_model=False,
                float_fields=float_fields,
                default_ser_config=default_ser_config,
                field_name=fname if top_level_model else None,
                depth=depth + 1,
            ):
                return False
        return True
    return False


def _get_base_model_to_json_info(
    cls: type[BaseModel],
) -> tuple[bool, tuple[str, ...], bool]:
    if (
        not _CAN_FAST_BASE_MODEL_TO_JSON
        or BaseModel.model_dump is not _DEFAULT_BASE_MODEL_DUMP
        or cls.model_dump is not _DEFAULT_BASE_MODEL_DUMP
    ):
        return False, (), False
    core_schema = getattr(cls, "__pydantic_core_schema__", None)
    serializer = getattr(cls, "__pydantic_serializer__", None)
    if (
        not isinstance(core_schema, dict)
        or type(serializer) is not _PydanticSchemaSerializer
    ):
        return False, (), False
    cs_id = id(core_schema)
    ser_id = id(serializer)
    with _base_model_to_json_lock:
        try:
            cached = _base_model_to_json_cache.get(cls)
        except TypeError:
            cached = None
    if cached is not None and cached[0] == cs_id and cached[1] == ser_id:
        return cached[2], cached[3], cached[4]
    float_fields: list[str] = []
    default_ser_config: list[bool] = [True]
    can_to_json = _schema_is_direct_to_json_safe(
        core_schema,
        {},
        set(),
        allow_float=True,
        top_level_model=True,
        float_fields=float_fields,
        default_ser_config=default_ser_config,
    )
    float_tuple = tuple(float_fields)
    can_any_list = can_to_json and default_ser_config[0]
    entry = (cs_id, ser_id, can_to_json, float_tuple, can_any_list)
    with _base_model_to_json_lock:
        try:
            _base_model_to_json_cache[cls] = entry
        except TypeError:
            pass
    return can_to_json, float_tuple, can_any_list


def _try_serialize_single_base_model_bytes(obj: BaseModel) -> bytes | None:
    obj_cls = type(obj)
    can_to_json, float_fields, _ = _get_base_model_to_json_info(obj_cls)
    if not can_to_json:
        return None
    obj_dict = obj.__dict__
    if (
        "model_dump" in obj_dict
        or "__pydantic_serializer__" in obj_dict
        or obj.__pydantic_extra__
    ):
        return None
    if float_fields:
        for fn in float_fields:
            fv = obj_dict.get(fn)
            if isinstance(fv, float) and not math.isfinite(fv):
                return None
    try:
        raw_bytes: bytes = obj_cls.__pydantic_serializer__.to_json(
            obj, by_alias=True, warnings="error"
        )
    except ValueError:
        return None
    if b'"_sa' in raw_bytes:
        return None
    return raw_bytes


def _try_serialize_base_model_list_bytes(raw_list: list[Any]) -> bytes | None:
    n_items = len(raw_list)
    if n_items == 0:
        return b"[]"
    first = raw_list[0]
    if n_items == 1:
        chunk = _try_serialize_single_base_model_bytes(first)
        if chunk is None:
            return None
        return b"[" + chunk + b"]"
    first_cls = type(first)
    can_to_json, float_fields, can_any_list = _get_base_model_to_json_info(first_cls)
    if not can_to_json:
        return None
    if can_any_list:
        if float_fields:
            if len(float_fields) == 1:
                f0 = float_fields[0]
                for item in raw_list:
                    if type(item) is not first_cls:
                        return None
                    item_dict = item.__dict__
                    if (
                        "model_dump" in item_dict
                        or "__pydantic_serializer__" in item_dict
                        or item.__pydantic_extra__
                    ):
                        return None
                    fv = item_dict.get(f0)
                    if isinstance(fv, float) and not math.isfinite(fv):
                        return None
            else:
                for item in raw_list:
                    if type(item) is not first_cls:
                        return None
                    item_dict = item.__dict__
                    if (
                        "model_dump" in item_dict
                        or "__pydantic_serializer__" in item_dict
                        or item.__pydantic_extra__
                    ):
                        return None
                    for fn in float_fields:
                        fv = item_dict.get(fn)
                        if isinstance(fv, float) and not math.isfinite(fv):
                            return None
        else:
            for item in raw_list:
                if type(item) is not first_cls:
                    return None
                item_dict = item.__dict__
                if (
                    "model_dump" in item_dict
                    or "__pydantic_serializer__" in item_dict
                    or item.__pydantic_extra__
                ):
                    return None
        try:
            raw_bytes: bytes = _LIST_ANY_TO_JSON(
                raw_list, by_alias=True, warnings="error"
            )
        except ValueError:
            return None
        if b'"_sa' in raw_bytes:
            return None
        return raw_bytes
    to_json = first_cls.__pydantic_serializer__.to_json
    parts: list[bytes] = []
    append = parts.append
    try:
        if float_fields:
            for item in raw_list:
                if type(item) is not first_cls:
                    return None
                item_dict = item.__dict__
                if (
                    "model_dump" in item_dict
                    or "__pydantic_serializer__" in item_dict
                    or item.__pydantic_extra__
                ):
                    return None
                for fn in float_fields:
                    fv = item_dict.get(fn)
                    if isinstance(fv, float) and not math.isfinite(fv):
                        return None
                chunk_i: bytes = to_json(item, by_alias=True, warnings="error")
                if b'"_sa' in chunk_i:
                    return None
                append(chunk_i)
        else:
            for item in raw_list:
                if type(item) is not first_cls:
                    return None
                item_dict = item.__dict__
                if (
                    "model_dump" in item_dict
                    or "__pydantic_serializer__" in item_dict
                    or item.__pydantic_extra__
                ):
                    return None
                chunk_i = to_json(item, by_alias=True, warnings="error")
                if b'"_sa' in chunk_i:
                    return None
                append(chunk_i)
    except ValueError:
        return None
    return b"[" + b",".join(parts) + b"]"


def _try_serialize_model_envelope_bytes(
    obj: Any,
    depth: int,
    ctx: list[Any],
    try_bulk: bool = True,
) -> bytes | None:
    if depth >= 32:
        return None
    _type = type
    _str = str
    _int = int
    _float = float
    _dict = dict
    _list = list
    _encode_str = _DEFAULT_ENCODE_BASESTRING
    _c_encode = _C_HTTP_JSON_ENCODE_PURE
    _dt_cls = _DATETIME_CLS
    _dt_iso = _DATETIME_ISOFORMAT
    _uuid_cls = _UUID_CLS
    _dec_cls = _DECIMAL_CLS
    obj_type = _type(obj)
    next_depth = depth + 1

    if obj_type is _dict:
        if not obj:
            return b"{}"
        parts: list[bytes] = []
        append = parts.append
        allow_rich = ctx[0]
        try:
            for k, v in obj.items():
                if _type(k) is not _str or (k and k[0] == "_" and k.startswith("_sa")):
                    return None
                kb: bytes = _encode_str(k).encode("utf-8")
                vt = _type(v)
                vb: bytes | None
                if v is None:
                    vb = b"null"
                elif vt is _str:
                    vb = _encode_str(v).encode("utf-8")
                elif vt is _int:
                    try:
                        vb = _str(v).encode("ascii")
                    except ValueError:
                        return None
                elif v is True:
                    vb = b"true"
                elif v is False:
                    vb = b"false"
                elif vt is _float:
                    if not math.isfinite(v):
                        return None
                    vb = repr(v).encode("ascii")
                elif isinstance(v, BaseModel):
                    vb = _try_serialize_single_base_model_bytes(v)
                elif vt is _list:
                    if not v:
                        vb = b"[]"
                    elif isinstance(v[0], BaseModel):
                        vb = _try_serialize_base_model_list_bytes(v)
                        if vb is None:
                            vb = _try_serialize_model_envelope_bytes(
                                v, next_depth, ctx, False
                            )
                            allow_rich = ctx[0]
                    else:
                        sub_ctx: list[Any] = [allow_rich, ctx[1], False]
                        prep_v = _prepare_json_response_value(v, next_depth, sub_ctx)
                        allow_rich = sub_ctx[0]
                        ctx[0] = allow_rich
                        ctx[1] = sub_ctx[1]
                        if prep_v is _JSON_PREP_BAILOUT:
                            if sub_ctx[2]:
                                vb = _try_serialize_model_envelope_bytes(
                                    v, next_depth, ctx, False
                                )
                                allow_rich = ctx[0]
                            else:
                                return None
                        else:
                            try:
                                vb = "".join(_c_encode(prep_v, 0)).encode("utf-8")
                            except ValueError:
                                return None
                elif vt is _dict:
                    if not v:
                        vb = b"{}"
                    else:
                        vb = _try_serialize_model_envelope_bytes(v, next_depth, ctx)
                        allow_rich = ctx[0]
                else:
                    if allow_rich is None:
                        allow_rich = _encoders_by_type_is_default()
                        ctx[0] = allow_rich
                    if not allow_rich:
                        return None
                    if vt is _dt_cls:
                        vb = _encode_str(_dt_iso(v)).encode("utf-8")
                    elif vt is _uuid_cls:
                        vb = _encode_str(_str(v)).encode("utf-8")
                    elif vt is _dec_cls:
                        exp = v.as_tuple().exponent
                        if _type(exp) is _int and exp >= 0:
                            try:
                                vb = _str(_int(v)).encode("ascii")
                            except ValueError:
                                return None
                        else:
                            try:
                                df = _float(v)
                            except ValueError:
                                return None
                            if not math.isfinite(df):
                                return None
                            vb = repr(df).encode("ascii")
                    else:
                        sub_ctx = [allow_rich, ctx[1], False]
                        prep_v = _prepare_json_response_value(v, next_depth, sub_ctx)
                        allow_rich = sub_ctx[0]
                        ctx[0] = allow_rich
                        ctx[1] = sub_ctx[1]
                        if prep_v is _JSON_PREP_BAILOUT:
                            return None
                        if _type(prep_v) is _str:
                            vb = _encode_str(prep_v).encode("utf-8")
                        else:
                            try:
                                vb = "".join(_c_encode(prep_v, 0)).encode("utf-8")
                            except ValueError:
                                return None
                if vb is None:
                    return None
                append(kb + b":" + vb)
        except UnicodeEncodeError:
            return None
        return b"{" + b",".join(parts) + b"}"

    if obj_type is _list:
        if not obj:
            return b"[]"
        if try_bulk and isinstance(obj[0], BaseModel):
            bulk = _try_serialize_base_model_list_bytes(obj)
            if bulk is not None:
                return bulk
        l_parts: list[bytes] = []
        l_append = l_parts.append
        try:
            for item in obj:
                it = _type(item)
                ib: bytes | None
                if item is None:
                    ib = b"null"
                elif it is _str:
                    ib = _encode_str(item).encode("utf-8")
                elif it is _int:
                    try:
                        ib = _str(item).encode("ascii")
                    except ValueError:
                        return None
                elif item is True:
                    ib = b"true"
                elif item is False:
                    ib = b"false"
                elif it is _float:
                    if not math.isfinite(item):
                        return None
                    ib = repr(item).encode("ascii")
                elif isinstance(item, BaseModel):
                    ib = _try_serialize_single_base_model_bytes(item)
                elif it is _dict or it is _list:
                    ib = _try_serialize_model_envelope_bytes(item, next_depth, ctx)
                else:
                    sub_ctx = [ctx[0], ctx[1], False]
                    prep_i = _prepare_json_response_value(item, next_depth, sub_ctx)
                    ctx[0] = sub_ctx[0]
                    ctx[1] = sub_ctx[1]
                    if prep_i is _JSON_PREP_BAILOUT:
                        return None
                    if _type(prep_i) is _str:
                        ib = _encode_str(prep_i).encode("utf-8")
                    else:
                        try:
                            ib = "".join(_c_encode(prep_i, 0)).encode("utf-8")
                        except ValueError:
                            return None
                if ib is None:
                    return None
                l_append(ib)
        except UnicodeEncodeError:
            return None
        return b"[" + b",".join(l_parts) + b"]"

    if isinstance(obj, BaseModel):
        return _try_serialize_single_base_model_bytes(obj)
    return None


def _try_serialize_unannotated_json_bytes(raw_response: Any) -> bytes | None:
    resp_type = type(raw_response)
    if resp_type is str:
        if _CAN_FAST_C_JSON_HTTP:
            encoded_str: str = _DEFAULT_ENCODE_BASESTRING(raw_response)
            return encoded_str.encode("utf-8")
        return _FAST_JSON_ENCODE(raw_response).encode("utf-8")
    if raw_response is None:
        return b"null"
    if raw_response is True:
        return b"true"
    if raw_response is False:
        return b"false"
    if resp_type is dict and not raw_response:
        return b"{}"
    if resp_type is list:
        if not raw_response:
            return b"[]"
        if isinstance(raw_response[0], BaseModel):
            bulk = _try_serialize_base_model_list_bytes(raw_response)
            if bulk is not None:
                return bulk
            if _C_HTTP_JSON_ENCODE_PURE is not None:
                return _try_serialize_model_envelope_bytes(
                    raw_response, 0, [None, None, True], False
                )
            return None
    elif isinstance(raw_response, BaseModel):
        return _try_serialize_single_base_model_bytes(raw_response)
    ctx: list[Any] = [None, None, False]
    prepared = _prepare_json_response_value(raw_response, 0, ctx)
    if prepared is _JSON_PREP_BAILOUT:
        if ctx[2] and _C_HTTP_JSON_ENCODE_PURE is not None:
            return _try_serialize_model_envelope_bytes(raw_response, 0, ctx)
        return None
    if _C_HTTP_JSON_ENCODE_PURE is not None:
        if type(prepared) is str:
            encoded_prep: str = _DEFAULT_ENCODE_BASESTRING(prepared)
            return encoded_prep.encode("utf-8")
        return "".join(_C_HTTP_JSON_ENCODE_PURE(prepared, 0)).encode("utf-8")
    return _FAST_JSON_ENCODE(prepared).encode("utf-8")


def _try_serialize_stream_json_bytes(data: Any) -> bytes | None:
    data_type = type(data)
    if data_type is str:
        encoded_str: str = _DEFAULT_ENCODE_BASESTRING_ASCII(data)
        return encoded_str.encode("utf-8")
    if data is None:
        return b"null"
    if data is True:
        return b"true"
    if data is False:
        return b"false"
    if data_type is dict and not data:
        return b"{}"
    if data_type is list and not data:
        return b"[]"
    prepared = _prepare_json_response_value(data, 0, [None, None, False])
    if prepared is _JSON_PREP_BAILOUT:
        return None
    if type(prepared) is str:
        encoded_prep: str = _DEFAULT_ENCODE_BASESTRING_ASCII(prepared)
        return encoded_prep.encode("utf-8")
    try:
        return "".join(_C_STREAM_JSON_ENCODE_PURE(prepared, 0)).encode("utf-8")
    except ValueError:
        return None


_DEFAULT_MODEL_FIELD_VALIDATE: Any = ModelField.validate
_DEFAULT_MODEL_FIELD_SERIALIZE_JSON: Any = ModelField.serialize_json
_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON: Any = TypeAdapter.validate_python
_DEFAULT_TYPE_ADAPTER_DUMP_JSON: Any = TypeAdapter.dump_json
_CAN_FAST_FORMAT_SSE_EVENT: bool = (
    isinstance(_DEFAULT_FORMAT_SSE_EVENT, types.FunctionType)
    and _DEFAULT_FORMAT_SSE_EVENT.__module__ == "fastapi.sse"
    and _DEFAULT_FORMAT_SSE_EVENT.__qualname__ == "format_sse_event"
    and not hasattr(_DEFAULT_FORMAT_SSE_EVENT, "__wrapped__")
)
_CAN_FAST_BASE_MODEL_DUMP_JSON: bool = (
    isinstance(_DEFAULT_BASE_MODEL_DUMP_JSON, types.FunctionType)
    and _DEFAULT_BASE_MODEL_DUMP_JSON.__module__ == "pydantic.main"
    and _DEFAULT_BASE_MODEL_DUMP_JSON.__qualname__ == "BaseModel.model_dump_json"
    and not hasattr(_DEFAULT_BASE_MODEL_DUMP_JSON, "__wrapped__")
)
_CAN_FAST_STREAM_ITEM_FIELD: bool = (
    isinstance(_DEFAULT_MODEL_FIELD_VALIDATE, types.FunctionType)
    and _DEFAULT_MODEL_FIELD_VALIDATE.__module__ == "fastapi._compat.v2"
    and _DEFAULT_MODEL_FIELD_VALIDATE.__qualname__ == "ModelField.validate"
    and not hasattr(_DEFAULT_MODEL_FIELD_VALIDATE, "__wrapped__")
    and isinstance(_DEFAULT_MODEL_FIELD_SERIALIZE_JSON, types.FunctionType)
    and _DEFAULT_MODEL_FIELD_SERIALIZE_JSON.__module__ == "fastapi._compat.v2"
    and _DEFAULT_MODEL_FIELD_SERIALIZE_JSON.__qualname__ == "ModelField.serialize_json"
    and not hasattr(_DEFAULT_MODEL_FIELD_SERIALIZE_JSON, "__wrapped__")
    and isinstance(_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON, types.FunctionType)
    and _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON.__module__ == "pydantic.type_adapter"
    and _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON.__qualname__
    == "TypeAdapter.validate_python"
    and not hasattr(_DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON, "__wrapped__")
    and isinstance(_DEFAULT_TYPE_ADAPTER_DUMP_JSON, types.FunctionType)
    and _DEFAULT_TYPE_ADAPTER_DUMP_JSON.__module__ == "pydantic.type_adapter"
    and _DEFAULT_TYPE_ADAPTER_DUMP_JSON.__qualname__ == "TypeAdapter.dump_json"
    and not hasattr(_DEFAULT_TYPE_ADAPTER_DUMP_JSON, "__wrapped__")
    and isinstance(getattr(TypeAdapter(int), "__dict__", None), dict)
)


def _probe_async_gen_asend_type() -> type[Any]:
    async def _probe_gen() -> AsyncIterator[None]:
        yield None

    gen = _probe_gen()
    asend: Any = gen.__anext__()
    asend_type: type[Any] = type(asend)
    asend.close()
    return asend_type


_ASYNC_GEN_ASEND_TYPE: type[Any] = _probe_async_gen_asend_type()


@types.coroutine
def _await_track_suspend(
    awaitable: Any, suspended: list[bool]
) -> Generator[Any, Any, Any]:
    aw_type = type(awaitable)
    if (
        aw_type is types.CoroutineType
        or aw_type is _ASYNC_GEN_ASEND_TYPE
        or (aw_type is types.GeneratorType and bool(awaitable.gi_code.co_flags & 0x100))
    ):
        it: Any = awaitable
    else:
        raw_await: Any = _SCOPE_MISSING
        for cls in aw_type.__mro__:
            if "__await__" in cls.__dict__:
                raw_await = cls.__dict__["__await__"]
                break
        if raw_await is _SCOPE_MISSING:
            raise TypeError(
                f"object {aw_type.__name__} can't be used in 'await' expression"
            )
        if type(raw_await) is types.FunctionType:
            it = raw_await(awaitable)
        else:
            desc_get = getattr(type(raw_await), "__get__", None)
            bound_await = (
                desc_get(raw_await, awaitable, aw_type)
                if desc_get is not None
                else raw_await
            )
            it = bound_await()
        if getattr(type(it), "__next__", None) is None:
            raise TypeError(
                f"__await__() returned non-iterator of type {type(it).__name__!r}"
            )
    it_send = getattr(it, "send", None)
    if it_send is None:
        try:
            y = next(it)
        except StopIteration as stop:
            return stop.value
        suspended[0] = True
        it_throw = getattr(it, "throw", None)
        while True:
            try:
                sent = yield y
            except GeneratorExit:
                close = getattr(it, "close", None)
                if close is not None:
                    close()
                raise
            except BaseException as exc:
                if it_throw is None:
                    close = getattr(it, "close", None)
                    if close is not None:
                        close()
                    raise
                try:
                    y = it_throw(exc)
                except StopIteration as stop:
                    return stop.value
            else:
                if sent is not None:
                    raise AttributeError(
                        f"{type(it).__name__!r} object has no attribute 'send'"
                    )
                try:
                    y = next(it)
                except StopIteration as stop:
                    return stop.value
    try:
        y = it_send(None)
    except StopIteration as stop:
        return stop.value
    suspended[0] = True
    it_throw = getattr(it, "throw", None)
    while True:
        try:
            sent = yield y
        except GeneratorExit:
            close = getattr(it, "close", None)
            if close is not None:
                close()
            raise
        except BaseException as exc:
            if it_throw is None:
                close = getattr(it, "close", None)
                if close is not None:
                    close()
                raise
            try:
                y = it_throw(exc)
            except StopIteration as stop:
                return stop.value
        else:
            try:
                y = it_send(sent)
            except StopIteration as stop:
                return stop.value


async def _fast_stream_response_http_parts(
    status_code: int,
    raw_headers: list[tuple[bytes, bytes]],
    body_iterator: Any,
    charset: str,
    background: Any,
    scope: Scope,
    receive: Receive,
    send: Send,
    started_box: list[bool],
    request_stack: AsyncExitStack | None,
) -> bool:
    asgi_info = scope.get("asgi", _SCOPE_MISSING)
    if asgi_info is _SCOPE_MISSING:
        is_asgi_24 = False
    elif type(asgi_info) is dict:
        spec_ver_str = asgi_info.get("spec_version", "2.0")
        if (
            spec_ver_str == "2.3"
            or spec_ver_str == "2.0"
            or spec_ver_str == "2.1"
            or spec_ver_str == "2.2"
        ):
            is_asgi_24 = False
        elif spec_ver_str == "2.4" or spec_ver_str == "2.5":
            is_asgi_24 = True
        elif type(spec_ver_str) is str:
            try:
                is_asgi_24 = tuple(map(int, spec_ver_str.split("."))) >= (2, 4)
            except ValueError:
                return False
        else:
            return False
    else:
        return False

    if is_asgi_24:
        os_err: OSError | None = None
        try:
            started_box[0] = True
            await send(
                {
                    "type": "http.response.start",
                    "status": status_code,
                    "headers": raw_headers,
                }
            )
            async for chunk in body_iterator:
                if (
                    type(chunk) is not bytes
                    and type(chunk) is not memoryview
                    and not isinstance(chunk, bytes | memoryview)
                ):
                    chunk = chunk.encode(charset)
                await send(
                    {
                        "type": "http.response.body",
                        "body": chunk,
                        "more_body": True,
                    }
                )
            await send(
                {
                    "type": "http.response.body",
                    "body": b"",
                    "more_body": False,
                }
            )
        except OSError as exc:
            os_err = exc
        if os_err is not None:
            cd_err = ClientDisconnect()
            cd_err.__context__ = os_err
            raise cd_err
        if background is not None:
            await background()
        return True

    inline_runner: _AsyncGeneratorStreamRunner | None = (
        body_iterator
        if (
            type(body_iterator) is _AsyncGeneratorStreamRunner
            and not body_iterator._started
            and body_iterator._task is None
            and not body_iterator._closed
        )
        else None
    )

    host_info = _get_fast_asyncio_unscoped_host(scope, request_stack)
    if host_info is None:
        return False
    loop, host_task = host_info

    use_inline_runner = inline_runner is not None and inline_runner._loop is loop
    stream_scope: Any = None
    stream_finishing = False
    cancel_stream_requested = False
    listen_exited = False
    cancelled_by_stream = False
    stream_exc: BaseException | None = None

    if use_inline_runner:
        assert inline_runner is not None

        async def _run_stream_inline() -> None:
            nonlocal stream_finishing, cancelled_by_stream, stream_exc
            try:
                if inline_runner._closed or cancel_stream_requested:
                    stream_finishing = True
                    aiter_pre = inline_runner._aiter
                    gen_pre = inline_runner._gen
                    inline_runner._closed = True
                    inline_runner._aiter = None
                    inline_runner._gen = None
                    inline_runner._transform = None
                    if aiter_pre is not None or gen_pre is not None:
                        await _close_async_iterable(aiter_pre, gen_pre)
                    return
                aiter = inline_runner._aiter
                gen = inline_runner._gen
                transform = inline_runner._transform
                assert aiter is not None
                suspended_box = [False]
                normal_eof = False
                try:
                    try:
                        inline_runner._started = True
                        started_box[0] = True
                        await send(
                            {
                                "type": "http.response.start",
                                "status": status_code,
                                "headers": raw_headers,
                            }
                        )
                        aiter_anext = aiter.__anext__
                        while not cancel_stream_requested:
                            suspended_box[0] = False
                            try:
                                raw_item = await _await_track_suspend(
                                    aiter_anext(), suspended_box
                                )
                            except StopAsyncIteration:
                                normal_eof = True
                                break
                            if cancel_stream_requested:
                                break
                            chunk = (
                                transform(raw_item)
                                if transform is not None
                                else raw_item
                            )
                            if (
                                type(chunk) is not bytes
                                and type(chunk) is not memoryview
                                and not isinstance(chunk, bytes | memoryview)
                            ):
                                chunk = chunk.encode(charset)
                            await _await_track_suspend(
                                send(
                                    {
                                        "type": "http.response.body",
                                        "body": chunk,
                                        "more_body": True,
                                    }
                                ),
                                suspended_box,
                            )
                            if cancel_stream_requested:
                                break
                            if not suspended_box[0]:
                                await _yield_once()
                        if normal_eof and not cancel_stream_requested:
                            await send(
                                {
                                    "type": "http.response.body",
                                    "body": b"",
                                    "more_body": False,
                                }
                            )
                    finally:
                        stream_finishing = True
                        inline_runner._closed = True
                        inline_runner._aiter = None
                        inline_runner._gen = None
                        inline_runner._transform = None
                        if not (
                            type(aiter) is types.AsyncGeneratorType
                            and aiter is gen
                            and aiter.ag_frame is None
                        ):
                            await _close_async_iterable(aiter, gen)
                except asyncio.CancelledError:
                    pass
                except BaseException as exc:
                    stream_exc = exc
            finally:
                if not listen_exited and not host_task.done():
                    cancelled_by_stream = True
                    host_task.cancel()

        stream_task = loop.create_task(_run_stream_inline())
    else:

        async def _run_stream() -> None:
            nonlocal stream_scope, cancelled_by_stream, stream_exc
            (
                sc,
                st_task,
                st_ref,
                st_state,
                st_fast,
            ) = _create_and_enter_cleanup_scope_fast()
            stream_scope = sc
            if cancel_stream_requested:
                # Match AnyIO TaskGroup (_task_started): calling sc.cancel() from
                # current task schedules delivery via call_soon so synchronous
                # non-suspending stream paths run their initial step while any
                # suspending send()/body_iterator cancels immediately.
                sc.cancel()
            exc_type: type[BaseException] | None = None
            exc_val: BaseException | None = None
            exc_tb: types.TracebackType | None = None
            try:
                try:
                    started_box[0] = True
                    await send(
                        {
                            "type": "http.response.start",
                            "status": status_code,
                            "headers": raw_headers,
                        }
                    )
                    async for chunk in body_iterator:
                        if (
                            type(chunk) is not bytes
                            and type(chunk) is not memoryview
                            and not isinstance(chunk, bytes | memoryview)
                        ):
                            chunk = chunk.encode(charset)
                        await send(
                            {
                                "type": "http.response.body",
                                "body": chunk,
                                "more_body": True,
                            }
                        )
                    await send(
                        {
                            "type": "http.response.body",
                            "body": b"",
                            "more_body": False,
                        }
                    )
                except BaseException as exc:
                    exc_type = type(exc)
                    exc_val = exc
                    exc_tb = exc.__traceback__
                    if not _exit_cleanup_scope_fast(
                        sc,
                        st_task,
                        st_ref,
                        st_state,
                        st_fast,
                        exc_type,
                        exc_val,
                        exc_tb,
                    ):
                        if not isinstance(exc, asyncio.CancelledError):
                            stream_exc = exc
                else:
                    _exit_cleanup_scope_fast(
                        sc, st_task, st_ref, st_state, st_fast, None, None, None
                    )
            finally:
                exc_tb = None
                exc_val = None
                exc_type = None
                if not listen_exited and not host_task.done():
                    cancelled_by_stream = True
                    host_task.cancel()

        stream_task = loop.create_task(_run_stream())

    host_exc: BaseException | None = None
    ext_cancel_during_teardown: asyncio.CancelledError | None = None
    outer_cancelled = False
    uncancelled = False
    checked_noop = False
    try:
        try:
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    break
        except asyncio.CancelledError as cancel_exc:
            if cancelled_by_stream:
                host_task.uncancel()
                uncancelled = True
                checked_noop = True
                if (
                    host_task.cancelling() > 0
                    or not _asyncio_checkpoint_is_noop(checkpoint_if_cancelled)[0]
                ):
                    outer_cancelled = True
                    host_exc = cancel_exc
            else:
                outer_cancelled = True
                host_exc = cancel_exc
        except BaseException as exc:
            host_exc = exc
        finally:
            listen_exited = True
            if cancelled_by_stream and not uncancelled:
                host_task.uncancel()
                uncancelled = True
            if not outer_cancelled and (
                host_task.cancelling() > 0
                or (
                    not checked_noop
                    and not _asyncio_checkpoint_is_noop(checkpoint_if_cancelled)[0]
                )
            ):
                outer_cancelled = True
    finally:
        if not stream_task.done():
            cancel_stream_requested = True
            if use_inline_runner:
                if not stream_finishing:
                    stream_task.cancel()
            elif stream_scope is not None:
                stream_scope.cancel()
            with anyio.CancelScope(shield=True):
                while not stream_task.done():
                    try:
                        await asyncio.shield(stream_task)
                    except asyncio.CancelledError as c_exc:
                        if (
                            not stream_task.done()
                            or host_task.cancelling() > 0
                            or not _asyncio_checkpoint_is_noop(checkpoint_if_cancelled)[
                                0
                            ]
                        ):
                            outer_cancelled = True
                            if ext_cancel_during_teardown is None:
                                ext_cancel_during_teardown = c_exc
        if stream_task.done() and not stream_task.cancelled():
            task_exc = stream_task.exception()
            if task_exc is not None and stream_exc is None:
                stream_exc = task_exc
        if (
            use_inline_runner
            and inline_runner is not None
            and not inline_runner._closed
        ):
            with anyio.CancelScope(shield=True):
                await inline_runner.aclose()
        stream_scope = None

    if outer_cancelled:
        if stream_exc is not None:
            raise stream_exc
        if host_exc is not None:
            raise host_exc
        if ext_cancel_during_teardown is not None:
            raise ext_cancel_during_teardown
        await checkpoint_if_cancelled()
        raise asyncio.CancelledError()
    if host_exc is not None and stream_exc is not None:
        raise BaseExceptionGroup(
            "unhandled errors in a TaskGroup", [host_exc, stream_exc]
        )
    if stream_exc is not None:
        raise stream_exc
    if host_exc is not None:
        raise host_exc

    if background is not None:
        await background()
    return True


async def _fast_stream_response_http(
    response: StreamingResponse,
    scope: Scope,
    receive: Receive,
    send: Send,
    started_box: list[bool],
    request_stack: AsyncExitStack | None,
) -> bool:
    return await _fast_stream_response_http_parts(
        response.status_code,
        response.raw_headers,
        response.body_iterator,
        response.charset,
        response.background,
        scope,
        receive,
        send,
        started_box,
        request_stack,
    )


# Copy of starlette.routing.request_response modified to include the
# dependencies' AsyncExitStack
def request_response(
    func: Callable[[Request], Awaitable[Response] | Response],
) -> ASGIApp:
    """
    Takes a function or coroutine `func(request) -> response`,
    and returns an ASGI application.
    """
    f: Callable[[Request], Awaitable[Response]] = (
        func  # type: ignore[assignment]
        if is_async_callable(func)
        else functools.partial(run_in_threadpool, func)  # type: ignore[call-arg]
    )  # ty: ignore[invalid-assignment]

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive, send)
        lookup_exc_handler = _DEFAULT_LOOKUP_EXCEPTION_HANDLER
        if (
            _CAN_FAST_REQUEST_RESPONSE
            and lookup_exc_handler is not None
            and wrap_app_handling_exceptions is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
            and _STARLETTE_EXC_HANDLER_NS.get("HTTPException") is HTTPException
            and _STARLETTE_EXC_HANDLER_NS.get(
                "_lookup_exception_handler", _SCOPE_MISSING
            )
            is lookup_exc_handler
            and _STARLETTE_EXC_HANDLER_NS.get("is_async_callable") is is_async_callable
            and _STARLETTE_EXC_HANDLER_NS.get("run_in_threadpool") is run_in_threadpool
        ):
            try:
                exception_handlers, status_handlers = request.scope[
                    "starlette.exception_handlers"
                ]
            except KeyError:
                exception_handlers, status_handlers = None, None
            response_started = False
            try:
                previous_inner_astack = scope.get(
                    "fastapi_inner_astack", _SCOPE_MISSING
                )
                response_awaited = False
                try:
                    if (
                        _CAN_FAST_EXIT_EMPTY_ASTACK
                        and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                        and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                        is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                        is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                    ):
                        request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                        scope["fastapi_inner_astack"] = request_stack
                        try:
                            previous_function_astack = scope.get(
                                "fastapi_function_astack", _SCOPE_MISSING
                            )
                            response: Any = _SCOPE_MISSING
                            try:
                                function_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                scope["fastapi_function_astack"] = function_stack
                                try:
                                    response = await f(request)
                                except BaseException as exc:
                                    try:
                                        fn_has_callbacks = bool(
                                            function_stack.__dict__["_exit_callbacks"]
                                        )
                                    except KeyError:
                                        fn_has_callbacks = True
                                    if fn_has_callbacks:
                                        if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack,
                                            type(exc),
                                            exc,
                                            exc.__traceback__,
                                        ):
                                            raise
                                    else:
                                        raise
                                else:
                                    try:
                                        fn_callbacks = function_stack.__dict__[
                                            "_exit_callbacks"
                                        ]
                                    except KeyError:
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack, None, None, None
                                        )
                                    else:
                                        if fn_callbacks:
                                            if (
                                                type(fn_callbacks) is deque
                                                and len(fn_callbacks) == 1
                                                and not fn_callbacks[0][0]
                                                and type(fn_cb := fn_callbacks[0][1])
                                                is types.MethodType
                                                and fn_cb.__func__
                                                is _DirectAsyncGenBatch.__aexit__
                                                and type(fn_batch := fn_cb.__self__)
                                                is _DirectAsyncGenBatch
                                                and _GET_CURRENT_EXCEPTION() is None
                                            ):
                                                fn_callbacks.pop()
                                                fn_batch_exc: BaseException | None = (
                                                    None
                                                )
                                                try:
                                                    if (
                                                        fn_batch._entries
                                                        or not fn_batch._try_exit_empty_scope_sync()
                                                    ):
                                                        await fn_batch._aexit_fast_no_exc()
                                                except BaseException as exc:
                                                    fn_batch_exc = exc
                                                if fn_batch_exc is not None:
                                                    try:
                                                        if function_stack.__dict__.get(
                                                            "_exit_callbacks",
                                                            _SCOPE_MISSING,
                                                        ):
                                                            if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                                function_stack,
                                                                type(fn_batch_exc),
                                                                fn_batch_exc,
                                                                fn_batch_exc.__traceback__,
                                                            ):
                                                                raise fn_batch_exc
                                                        else:
                                                            raise fn_batch_exc
                                                    finally:
                                                        fn_batch_exc = None
                                                elif function_stack.__dict__.get(
                                                    "_exit_callbacks",
                                                    _SCOPE_MISSING,
                                                ):
                                                    await (
                                                        _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                            function_stack,
                                                            None,
                                                            None,
                                                            None,
                                                        )
                                                    )
                                            else:
                                                await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                    function_stack, None, None, None
                                                )
                            finally:
                                if previous_function_astack is _SCOPE_MISSING:
                                    scope.pop("fastapi_function_astack", None)
                                else:
                                    scope["fastapi_function_astack"] = (
                                        previous_function_astack
                                    )
                            if response is not _SCOPE_MISSING:
                                resp_type = type(response)
                                if (
                                    scope["type"] == "http"
                                    and (
                                        resp_type is _DEFAULT_STARLETTE_RESPONSE
                                        or resp_type is _DEFAULT_JSON_RESPONSE
                                        or resp_type is _DEFAULT_PLAIN_TEXT_RESPONSE
                                        or resp_type is _DEFAULT_HTML_RESPONSE
                                    )
                                    and resp_type.__call__
                                    is _DEFAULT_STARLETTE_RESPONSE_CALL
                                    and "__call__" not in response.__dict__
                                ):
                                    start_message: Message = {
                                        "type": "http.response.start",
                                        "status": response.status_code,
                                        "headers": response.raw_headers,
                                    }
                                    response_started = True
                                    await send(start_message)
                                    await send(
                                        {
                                            "type": "http.response.body",
                                            "body": response.body,
                                        }
                                    )
                                    bg = response.background
                                    if bg is not None and not (
                                        type(bg) is _DEFAULT_FASTAPI_BG_TASKS
                                        and _DEFAULT_FASTAPI_BG_TASKS.__call__
                                        is _DEFAULT_FASTAPI_BG_TASKS_CALL
                                        and "__call__" not in bg.__dict__
                                        and "tasks"
                                        not in _DEFAULT_FASTAPI_BG_TASKS.__dict__
                                        and "tasks"
                                        not in _DEFAULT_STARLETTE_BG_TASKS.__dict__
                                        and "tasks"
                                        not in _DEFAULT_STARLETTE_BG_TASK.__dict__
                                        and type(bg_tasks := bg.__dict__.get("tasks"))
                                        is list
                                        and not bg_tasks
                                    ):
                                        await bg()
                                elif (
                                    _CAN_FAST_STREAMING_RESPONSE_CALL
                                    and scope["type"] == "http"
                                    and (
                                        resp_type is _DEFAULT_STREAMING_RESPONSE
                                        or resp_type is _DEFAULT_EVENT_SOURCE_RESPONSE
                                    )
                                    and resp_type.__call__
                                    is _DEFAULT_STREAMING_RESPONSE_CALL
                                    and resp_type.stream_response
                                    is _DEFAULT_STREAMING_RESPONSE_STREAM
                                    and resp_type.listen_for_disconnect
                                    is _DEFAULT_STREAMING_RESPONSE_LISTEN
                                    and "__call__" not in response.__dict__
                                    and "stream_response" not in response.__dict__
                                    and "listen_for_disconnect" not in response.__dict__
                                    and _STARLETTE_RESPONSES_NS.get(
                                        "create_collapsing_task_group"
                                    )
                                    is _DEFAULT_CREATE_COLLAPSING_TG
                                    and _STARLETTE_RESPONSES_NS.get("ClientDisconnect")
                                    is _DEFAULT_STARLETTE_CLIENT_DISCONNECT
                                    and anyio.create_task_group
                                    is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                    and _STARLETTE_UTILS_NS.get("anyio") is anyio
                                ):
                                    stream_started = [False]
                                    try:
                                        handled_stream = (
                                            await _fast_stream_response_http(
                                                cast(StreamingResponse, response),
                                                scope,
                                                receive,
                                                send,
                                                stream_started,
                                                request_stack,
                                            )
                                        )
                                    finally:
                                        if stream_started[0]:
                                            response_started = True
                                    if not handled_stream:

                                        async def _sender_stream_fb(
                                            message: Message,
                                        ) -> None:
                                            nonlocal response_started
                                            if message["type"] == "http.response.start":
                                                response_started = True
                                            await send(message)

                                        await response(
                                            scope, receive, _sender_stream_fb
                                        )
                                else:

                                    async def _sender(message: Message) -> None:
                                        nonlocal response_started
                                        if message["type"] == "http.response.start":
                                            response_started = True
                                        await send(message)

                                    await response(scope, receive, _sender)
                                # Continues customization
                                response_awaited = True
                        except BaseException as exc:
                            try:
                                req_has_callbacks = bool(
                                    request_stack.__dict__["_exit_callbacks"]
                                )
                            except KeyError:
                                req_has_callbacks = True
                            if req_has_callbacks:
                                if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    request_stack, type(exc), exc, exc.__traceback__
                                ):
                                    raise
                            else:
                                raise
                        else:
                            try:
                                req_callbacks = request_stack.__dict__[
                                    "_exit_callbacks"
                                ]
                            except KeyError:
                                await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    request_stack, None, None, None
                                )
                            else:
                                if req_callbacks:
                                    if (
                                        type(req_callbacks) is deque
                                        and len(req_callbacks) == 1
                                        and not req_callbacks[0][0]
                                        and type(req_cb := req_callbacks[0][1])
                                        is types.MethodType
                                        and req_cb.__func__
                                        is _DirectAsyncGenBatch.__aexit__
                                        and type(req_batch := req_cb.__self__)
                                        is _DirectAsyncGenBatch
                                        and _GET_CURRENT_EXCEPTION() is None
                                    ):
                                        req_callbacks.pop()
                                        req_batch_exc: BaseException | None = None
                                        try:
                                            if (
                                                req_batch._entries
                                                or not req_batch._try_exit_empty_scope_sync()
                                            ):
                                                await req_batch._aexit_fast_no_exc()
                                        except BaseException as exc:
                                            req_batch_exc = exc
                                        if req_batch_exc is not None:
                                            try:
                                                if request_stack.__dict__.get(
                                                    "_exit_callbacks",
                                                    _SCOPE_MISSING,
                                                ):
                                                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                        request_stack,
                                                        type(req_batch_exc),
                                                        req_batch_exc,
                                                        req_batch_exc.__traceback__,
                                                    ):
                                                        raise req_batch_exc
                                                else:
                                                    raise req_batch_exc
                                            finally:
                                                req_batch_exc = None
                                        elif request_stack.__dict__.get(
                                            "_exit_callbacks",
                                            _SCOPE_MISSING,
                                        ):
                                            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                request_stack, None, None, None
                                            )
                                    else:
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            request_stack, None, None, None
                                        )
                    else:
                        async with AsyncExitStack() as request_stack:
                            scope["fastapi_inner_astack"] = request_stack
                            previous_function_astack = scope.get(
                                "fastapi_function_astack", _SCOPE_MISSING
                            )
                            response = _SCOPE_MISSING
                            try:
                                async with AsyncExitStack() as function_stack:
                                    scope["fastapi_function_astack"] = function_stack
                                    response = await f(request)
                            finally:
                                if previous_function_astack is _SCOPE_MISSING:
                                    scope.pop("fastapi_function_astack", None)
                                else:
                                    scope["fastapi_function_astack"] = (
                                        previous_function_astack
                                    )
                            if response is not _SCOPE_MISSING:

                                async def _sender_fallback(message: Message) -> None:
                                    nonlocal response_started
                                    if message["type"] == "http.response.start":
                                        response_started = True
                                    await send(message)

                                await response(scope, receive, _sender_fallback)
                                # Continues customization
                                response_awaited = True
                    if not response_awaited:
                        raise FastAPIError(
                            "Response not awaited. There's a high chance that the "
                            "application code is raising an exception and a dependency with yield "
                            "has a block with a bare except, or a block with except Exception, "
                            "and is not raising the exception again. Read more about it in the "
                            "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                        )
                finally:
                    if previous_inner_astack is _SCOPE_MISSING:
                        scope.pop("fastapi_inner_astack", None)
                    else:
                        scope["fastapi_inner_astack"] = previous_inner_astack
            except Exception as exc:
                handler = None
                if status_handlers is not None and isinstance(exc, HTTPException):
                    handler = status_handlers.get(exc.status_code)
                if handler is None and exception_handlers is not None:
                    handler = lookup_exc_handler(exception_handlers, exc)
                if handler is None:
                    raise exc
                if response_started:
                    raise RuntimeError(
                        "Caught handled exception, but response already started."
                    ) from exc
                if is_async_callable(handler):
                    exc_response = await handler(request, exc)
                else:
                    exc_response = await run_in_threadpool(handler, request, exc)
                if exc_response is not None:

                    async def _exc_sender(message: Message) -> None:
                        nonlocal response_started
                        if message["type"] == "http.response.start":
                            response_started = True
                        await send(message)

                    await exc_response(scope, receive, _exc_sender)
                exc.__traceback__ = None
            return

        async def inner_app(scope: Scope, receive: Receive, send: Send) -> None:
            # Starts customization
            previous_inner_astack = scope.get("fastapi_inner_astack", _SCOPE_MISSING)
            response_awaited = False
            try:
                async with AsyncExitStack() as request_stack:
                    scope["fastapi_inner_astack"] = request_stack
                    previous_function_astack = scope.get(
                        "fastapi_function_astack", _SCOPE_MISSING
                    )
                    response: Any = _SCOPE_MISSING
                    try:
                        async with AsyncExitStack() as function_stack:
                            scope["fastapi_function_astack"] = function_stack
                            response = await f(request)
                    finally:
                        if previous_function_astack is _SCOPE_MISSING:
                            scope.pop("fastapi_function_astack", None)
                        else:
                            scope["fastapi_function_astack"] = previous_function_astack
                    if response is not _SCOPE_MISSING:
                        await response(scope, receive, send)
                        # Continues customization
                        response_awaited = True
                if not response_awaited:
                    raise FastAPIError(
                        "Response not awaited. There's a high chance that the "
                        "application code is raising an exception and a dependency with yield "
                        "has a block with a bare except, or a block with except Exception, "
                        "and is not raising the exception again. Read more about it in the "
                        "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                    )
            finally:
                if previous_inner_astack is _SCOPE_MISSING:
                    scope.pop("fastapi_inner_astack", None)
                else:
                    scope["fastapi_inner_astack"] = previous_inner_astack

        # Same as in Starlette
        await wrap_app_handling_exceptions(inner_app, request)(scope, receive, send)

    return app


# Copy of starlette.routing.websocket_session modified to include the
# dependencies' AsyncExitStack
def websocket_session(
    func: Callable[[WebSocket], Awaitable[None]],
) -> ASGIApp:
    """
    Takes a coroutine `func(session)`, and returns an ASGI application.
    """
    # assert asyncio.iscoroutinefunction(func), "WebSocket endpoints must be async"

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        async def tracked_send(message: Message) -> None:
            msg_type = message["type"]
            if msg_type == "websocket.accept":
                scope["_fastapi_ws_state"] = WebSocketState.CONNECTED
            elif msg_type == "websocket.close":
                scope["_fastapi_ws_state"] = WebSocketState.DISCONNECTED
            elif msg_type == "websocket.http.response.start":
                scope["_fastapi_ws_state"] = WebSocketState.RESPONSE
            await send(message)

        session = WebSocket(scope, receive=receive, send=tracked_send)

        async def app(scope: Scope, receive: Receive, send: Send) -> None:
            previous_inner_astack = scope.get("fastapi_inner_astack", _SCOPE_MISSING)
            try:
                if (
                    _CAN_FAST_EXIT_EMPTY_ASTACK
                    and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                    and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                    is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                    and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                    is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                ):
                    request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                    scope["fastapi_inner_astack"] = request_stack
                    try:
                        previous_function_astack = scope.get(
                            "fastapi_function_astack", _SCOPE_MISSING
                        )
                        try:
                            function_stack = _DEFAULT_ASYNC_EXIT_STACK()
                            scope["fastapi_function_astack"] = function_stack
                            try:
                                await func(session)
                            except BaseException as exc:
                                try:
                                    fn_has_callbacks = bool(
                                        function_stack.__dict__["_exit_callbacks"]
                                    )
                                except KeyError:
                                    fn_has_callbacks = True
                                if fn_has_callbacks:
                                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                        function_stack,
                                        type(exc),
                                        exc,
                                        exc.__traceback__,
                                    ):
                                        raise
                                else:
                                    raise
                            else:
                                try:
                                    fn_has_callbacks = bool(
                                        function_stack.__dict__["_exit_callbacks"]
                                    )
                                except KeyError:
                                    fn_has_callbacks = True
                                if fn_has_callbacks:
                                    await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                        function_stack, None, None, None
                                    )
                        finally:
                            if previous_function_astack is _SCOPE_MISSING:
                                scope.pop("fastapi_function_astack", None)
                            else:
                                scope["fastapi_function_astack"] = (
                                    previous_function_astack
                                )
                    except BaseException as exc:
                        try:
                            req_has_callbacks = bool(
                                request_stack.__dict__["_exit_callbacks"]
                            )
                        except KeyError:
                            req_has_callbacks = True
                        if req_has_callbacks:
                            if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                request_stack, type(exc), exc, exc.__traceback__
                            ):
                                raise
                        else:
                            raise
                    else:
                        try:
                            req_has_callbacks = bool(
                                request_stack.__dict__["_exit_callbacks"]
                            )
                        except KeyError:
                            req_has_callbacks = True
                        if req_has_callbacks:
                            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                request_stack, None, None, None
                            )
                else:
                    async with AsyncExitStack() as request_stack:
                        scope["fastapi_inner_astack"] = request_stack
                        previous_function_astack = scope.get(
                            "fastapi_function_astack", _SCOPE_MISSING
                        )
                        try:
                            async with AsyncExitStack() as function_stack:
                                scope["fastapi_function_astack"] = function_stack
                                await func(session)
                        finally:
                            if previous_function_astack is _SCOPE_MISSING:
                                scope.pop("fastapi_function_astack", None)
                            else:
                                scope["fastapi_function_astack"] = (
                                    previous_function_astack
                                )
            finally:
                if previous_inner_astack is _SCOPE_MISSING:
                    scope.pop("fastapi_inner_astack", None)
                else:
                    scope["fastapi_inner_astack"] = previous_inner_astack

        # Same as in Starlette
        await wrap_app_handling_exceptions(app, session)(scope, receive, tracked_send)

    return app


_T = TypeVar("_T")


# Vendored from starlette.routing to avoid importing private symbols
class _AsyncLiftContextManager(AbstractAsyncContextManager[_T]):
    """
    Wraps a synchronous context manager to make it async.

    This is vendored from Starlette to avoid importing private symbols.
    """

    def __init__(self, cm: AbstractContextManager[_T]) -> None:
        self._cm = cm

    async def __aenter__(self) -> _T:
        return self._cm.__enter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: types.TracebackType | None,
    ) -> bool | None:
        return self._cm.__exit__(exc_type, exc_value, traceback)


# Vendored from starlette.routing to avoid importing private symbols
def _wrap_gen_lifespan_context(
    lifespan_context: Callable[[Any], Generator[Any, Any, Any]],
) -> Callable[[Any], AbstractAsyncContextManager[Any]]:
    """
    Wrap a generator-based lifespan context into an async context manager.

    This is vendored from Starlette to avoid importing private symbols.
    """
    cmgr = contextlib.contextmanager(lifespan_context)

    @functools.wraps(cmgr)
    def wrapper(app: Any) -> _AsyncLiftContextManager[Any]:
        return _AsyncLiftContextManager(cmgr(app))

    return wrapper


_active_default_lifespans: ContextVar[set[int] | None] = ContextVar(
    "fastapi_active_default_lifespans", default=None
)


def _merge_lifespan_context(
    original_context: Lifespan[Any], nested_context: Lifespan[Any]
) -> Lifespan[Any]:
    @asynccontextmanager
    async def merged_lifespan(
        app: AppType,
    ) -> AsyncIterator[Mapping[str, Any] | None]:
        token: Token[set[int] | None] | None = None
        if _active_default_lifespans.get() is None:
            token = _active_default_lifespans.set(set())
        try:
            async with original_context(app) as maybe_original_state:
                async with nested_context(app) as maybe_nested_state:
                    if token is not None:
                        _active_default_lifespans.reset(token)
                        token = None
                    if maybe_nested_state is None and maybe_original_state is None:
                        yield None  # old ASGI compatibility
                    else:
                        yield {
                            **(maybe_nested_state or {}),
                            **(maybe_original_state or {}),
                        }
        finally:
            if token is not None:
                _active_default_lifespans.reset(token)

    return merged_lifespan  # type: ignore[return-value]  # ty: ignore[invalid-return-type]


class _DefaultLifespanContext(AbstractAsyncContextManager[None]):
    __slots__ = ("_router", "_entered", "_active")

    def __init__(self, router: "APIRouter") -> None:
        self._router = router
        self._entered = False
        self._active: set[int] | None = None

    async def __aenter__(self) -> None:
        active = _active_default_lifespans.get()
        if active is not None:
            router_id = id(self._router)
            if router_id in active:
                return
            active.add(router_id)
            self._active = active
        try:
            await self._router._startup()
        except BaseException:
            if active is not None:
                active.discard(id(self._router))
            self._active = None
            raise
        self._entered = True

    async def __aexit__(self, *exc_info: object) -> None:
        if self._entered:
            try:
                await self._router._shutdown()
            finally:
                if self._active is not None:
                    self._active.discard(id(self._router))


class _DefaultLifespan:
    """
    Default lifespan context manager that runs on_startup and on_shutdown handlers.

    This is a copy of the Starlette _DefaultLifespan class that was removed
    in Starlette. FastAPI keeps it to maintain backward compatibility with
    on_startup and on_shutdown event handlers.

    Ref: https://github.com/Kludex/starlette/pull/3117
    """

    def __init__(self, router: "APIRouter") -> None:
        self._router = router

    async def __aenter__(self) -> None:
        await self._router._startup()

    async def __aexit__(self, *exc_info: object) -> None:
        await self._router._shutdown()

    def __call__(self, app: object) -> _DefaultLifespanContext:
        return _DefaultLifespanContext(self._router)


# Cache for endpoint context to avoid re-extracting on every error
_endpoint_context_cache: weakref.WeakKeyDictionary[Any, EndpointContext] = (
    weakref.WeakKeyDictionary()
)


def _extract_endpoint_context(func: Any) -> EndpointContext:
    """Extract endpoint context with caching to avoid repeated file I/O."""
    try:
        cached = _endpoint_context_cache.get(func)
    except TypeError:
        cached = None
    if cached is not None:
        return cached.copy()

    try:
        ctx: EndpointContext = {}

        if (source_file := inspect.getsourcefile(func)) is not None:
            ctx["file"] = source_file
        if (line_number := inspect.getsourcelines(func)[1]) is not None:
            ctx["line"] = line_number
        if (func_name := getattr(func, "__name__", None)) is not None:
            ctx["function"] = func_name
    except Exception:
        ctx = EndpointContext()

    try:
        _endpoint_context_cache[func] = ctx
    except TypeError:
        pass
    return ctx.copy()


def _get_request_endpoint_context(
    dependant: Dependant, request: Request
) -> EndpointContext:
    endpoint_ctx = (
        _extract_endpoint_context(dependant.call)
        if dependant.call
        else EndpointContext()
    )
    if dependant.path:
        # For mounted sub-apps, include the mount path prefix
        mount_path = request.scope.get("root_path", "").rstrip("/")
        endpoint_ctx["path"] = f"{request.method} {mount_path}{dependant.path}"
    return endpoint_ctx


def _get_websocket_endpoint_context(
    dependant: Dependant, websocket: WebSocket
) -> EndpointContext:
    endpoint_ctx = (
        _extract_endpoint_context(dependant.call)
        if dependant.call
        else EndpointContext()
    )
    if dependant.path:
        # For mounted sub-apps, include the mount path prefix
        mount_path = websocket.scope.get("root_path", "").rstrip("/")
        endpoint_ctx["path"] = f"WS {mount_path}{dependant.path}"
    return endpoint_ctx


def _is_json_content_type(content_type_value: str) -> bool:
    if (
        content_type_value == "application/json"
        or content_type_value == "application/json; charset=utf-8"
    ):
        return True
    if (
        content_type_value.isascii()
        and '"' not in content_type_value
        and "(" not in content_type_value
        and ")" not in content_type_value
        and "\\" not in content_type_value
    ):
        media_type = content_type_value.partition(";")[0].strip().lower()
        if media_type == "application/json":
            return True
        return (
            media_type.startswith("application/")
            and media_type.endswith("+json")
            and media_type.count("/") == 1
        )
    message = email.message.Message()
    message["content-type"] = content_type_value
    if message.get_content_maintype() == "application":
        subtype = message.get_content_subtype()
        return subtype == "json" or subtype.endswith("+json")
    return False


def _normalize_non_finite_floats(data: Any) -> Any:
    """Replace non-finite values in JSON-compatible data, preserving dict keys."""
    if isinstance(data, float):
        return data if math.isfinite(data) else None
    if isinstance(data, dict):
        return {key: _normalize_non_finite_floats(value) for key, value in data.items()}
    if isinstance(data, list):
        return [_normalize_non_finite_floats(value) for value in data]
    return data


def _dumps_json_str(data: Any) -> str:
    if (
        _CAN_FAST_C_JSON_STREAM
        and json.dumps is _DEFAULT_JSON_DUMPS
        and json.JSONEncoder is _DEFAULT_JSON_ENCODER
        and json.JSONEncoder.__new__ is object.__new__
        and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
        and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
        and json.JSONEncoder.iterencode is _DEFAULT_JSON_ENCODER_ITERENCODE
        and json.JSONEncoder.default is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
        and json.JSONEncoder.item_separator == ", "
        and json.JSONEncoder.key_separator == ": "
        and _JSON_ENCODER_NS.get("c_make_encoder") is _DEFAULT_C_MAKE_ENCODER
        and _JSON_ENCODER_NS.get("encode_basestring_ascii")
        is _DEFAULT_ENCODE_BASESTRING_ASCII
    ):
        c_make_encoder_fn: Any = _DEFAULT_C_MAKE_ENCODER
        encode_ascii_fn: Any = _DEFAULT_ENCODE_BASESTRING_ASCII
        try:
            if isinstance(data, str):
                encoded_str: str = encode_ascii_fn(data)
                return encoded_str
            return "".join(
                c_make_encoder_fn(
                    {},
                    _DEFAULT_JSON_ENCODER_DEFAULT,
                    encode_ascii_fn,
                    None,
                    ": ",
                    ", ",
                    False,
                    False,
                    False,
                )(data, 0)
            )
        except ValueError:
            return json.dumps(_normalize_non_finite_floats(data))
    try:
        return json.dumps(data, allow_nan=False)
    except ValueError:
        return json.dumps(_normalize_non_finite_floats(data))


_PRIMITIVE_RESPONSE_TYPES: frozenset[type[Any]] = frozenset({str, int, float, bool})


def _validate_and_serialize_response(
    *,
    field: ModelField,
    response_content: Any,
    include: IncEx | None,
    exclude: IncEx | None,
    by_alias: bool,
    exclude_unset: bool,
    exclude_defaults: bool,
    exclude_none: bool,
    endpoint_ctx: EndpointContext | None,
    dump_json: bool,
) -> Any:
    value, errors = field.validate(response_content, {}, loc=("response",))
    if errors:
        ctx = endpoint_ctx or EndpointContext()
        raise ResponseValidationError(
            errors=errors,
            body=response_content,
            endpoint_ctx=ctx,
        )
    serializer = field.serialize_json if dump_json else field.serialize
    return serializer(
        value,
        include=include,
        exclude=exclude,
        by_alias=by_alias,
        exclude_unset=exclude_unset,
        exclude_defaults=exclude_defaults,
        exclude_none=exclude_none,
    )


async def serialize_response(
    *,
    field: ModelField | None = None,
    response_content: Any,
    include: IncEx | None = None,
    exclude: IncEx | None = None,
    by_alias: bool = True,
    exclude_unset: bool = False,
    exclude_defaults: bool = False,
    exclude_none: bool = False,
    is_coroutine: bool = True,
    endpoint_ctx: EndpointContext | None = None,
    dump_json: bool = False,
) -> Any:
    if field:
        if is_coroutine:
            return _validate_and_serialize_response(
                field=field,
                response_content=response_content,
                include=include,
                exclude=exclude,
                by_alias=by_alias,
                exclude_unset=exclude_unset,
                exclude_defaults=exclude_defaults,
                exclude_none=exclude_none,
                endpoint_ctx=endpoint_ctx,
                dump_json=dump_json,
            )
        return await run_in_threadpool(
            _validate_and_serialize_response,
            field=field,
            response_content=response_content,
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            exclude_none=exclude_none,
            endpoint_ctx=endpoint_ctx,
            dump_json=dump_json,
        )

    else:
        if (
            is_coroutine
            or response_content is None
            or type(response_content) in _PRIMITIVE_RESPONSE_TYPES
        ):
            return jsonable_encoder(response_content)
        return await run_in_threadpool(jsonable_encoder, response_content)


_DEFAULT_SERIALIZE_RESPONSE = serialize_response
_STREAM_END = object()


async def _close_async_iterable(aiter: Any, gen: Any) -> None:
    with anyio.CancelScope(shield=True):
        try:
            aclose = getattr(aiter, "aclose", None)
            if aclose is not None:
                await aclose()
        finally:
            if aiter is not gen:
                gen_aclose = getattr(gen, "aclose", None)
                if gen_aclose is not None:
                    await gen_aclose()


class _SyncGeneratorStreamGuard:
    """Thread-safe sync stream iterator with ownership-handoff teardown.

    Coordinates ``next()`` execution on worker threads with async ``aclose()``
    teardown so raw ``asyncio.Task.cancel()`` while a worker thread is blocked
    inside ``next(gen)`` never races ``gen.close()`` on a second thread
    (preventing ``ValueError: generator already executing``) and ensures the
    underlying iterator's ``close()`` / ``finally`` block executes once the
    in-flight ``next()`` returns.
    """

    __slots__ = (
        "_gen",
        "_transform",
        "_iter",
        "_lock",
        "_in_next",
        "_close_requested",
        "_closed",
    )

    def __init__(
        self,
        gen: Any,
        *,
        transform: Callable[[Any], Any] | None = None,
    ) -> None:
        self._gen: Any = gen
        self._transform = transform
        self._iter: Iterator[Any] | None = None
        self._lock = threading.Lock()
        self._in_next = False
        self._close_requested = False
        self._closed = False

    def _close_sync(self) -> None:
        it = self._iter
        gen = self._gen
        self._iter = None
        self._gen = None
        self._transform = None
        try:
            if it is not None:
                close = getattr(it, "close", None)
                if close is not None:
                    close()
        finally:
            if it is not gen and gen is not None:
                gen_close = getattr(gen, "close", None)
                if gen_close is not None:
                    gen_close()

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Any:
        with self._lock:
            if self._close_requested or self._closed:
                raise StopIteration
            self._in_next = True
        should_close_on_exit = True
        try:
            it = self._iter
            if it is None:
                it = iter(self._gen)
                self._iter = it
                if self._close_requested:
                    raise StopIteration
            raw_item = next(it)
            if self._close_requested:
                raise StopIteration
            item = (
                self._transform(raw_item) if self._transform is not None else raw_item
            )
            should_close_on_exit = False
            return item
        finally:
            should_close = False
            with self._lock:
                self._in_next = False
                if (should_close_on_exit or self._close_requested) and not self._closed:
                    self._closed = True
                    should_close = True
            if should_close:
                self._close_sync()

    async def aclose(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._close_requested = True
            if self._in_next:
                return
            self._closed = True
        it = self._iter
        gen = self._gen
        has_iter_close = (
            it is not None
            and getattr(it, "gi_frame", True) is not None
            and getattr(it, "close", None) is not None
        )
        has_gen_close = (
            it is not gen
            and gen is not None
            and getattr(gen, "gi_frame", True) is not None
            and getattr(gen, "close", None) is not None
        )
        if not has_iter_close and not has_gen_close:
            self._iter = None
            self._gen = None
            self._transform = None
            return
        with anyio.CancelScope(shield=True):
            await to_thread.run_sync(
                self._close_sync,
                abandon_on_cancel=False,
                limiter=anyio.CapacityLimiter(1),
            )


_SSE_KEEPALIVE = object()


@types.coroutine
def _yield_once() -> Generator[None, None, None]:
    yield


def _on_sse_timeout(channel: "_AsyncSSEChannel", waiter: asyncio.Future[Any]) -> None:
    if not waiter.done():
        if channel._item_waiter is waiter:
            channel._item_waiter = None
        waiter.set_result(_SSE_KEEPALIVE)


def _wake_sync_waiter(waiter: asyncio.Future[Any]) -> None:
    if not waiter.done():
        waiter.set_result(None)


def _on_sync_bridge_timeout(
    bridge: "_SyncStreamAsyncBridge", waiter: asyncio.Future[Any]
) -> None:
    if not waiter.done():
        with bridge._lock:
            if bridge._waiter is waiter:
                bridge._waiter = None
        if not waiter.done():
            waiter.set_result(_SSE_KEEPALIVE)


def _consume_task_result(task: asyncio.Task[Any]) -> None:
    if not task.cancelled():
        task.exception()


def _get_sync_bridge_loop(
    response_class: type[Response] | None = None,
) -> asyncio.AbstractEventLoop | None:
    if (
        not _CAN_FAST_SYNC_STREAM_BRIDGE
        or iterate_in_threadpool is not _DEFAULT_ITERATE_IN_THREADPOOL
        or to_thread.run_sync is not _DEFAULT_TO_THREAD_RUN_SYNC
    ):
        return None
    if response_class is not None and (
        response_class is not _DEFAULT_STREAMING_RESPONSE
        or _DEFAULT_STREAMING_RESPONSE.__init__ is not _DEFAULT_STREAMING_RESPONSE_INIT
        or _STARLETTE_RESPONSES_NS.get("iterate_in_threadpool")
        is not _DEFAULT_ITERATE_IN_THREADPOOL
    ):
        return None
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


_SYNC_BRIDGE_IDLE_RELEASE_TIMEOUT = 0.01


class _SyncStreamAsyncBridge:
    """Single-worker bounded-ring bridge for sync streaming on asyncio.

    Replaces Starlette's per-chunk ``iterate_in_threadpool`` (which schedules
    ``anyio.to_thread.run_sync`` on every yielded item) with a single worker
    thread per stream feeding a bounded ring buffer. Preserves lazy worker
    launch (pre-start disconnect never starts the generator body), 0 ms TTFB
    on chunk 0, bounded backpressure (releasing the worker thread and AnyIO
    default threadpool token when consumer backpressure stalls), optional SSE
    keepalive pings without cancelling the worker thread, PR #11 F3 raw
    ``asyncio.Task.cancel()`` ownership handoff, and
    ``gen_closed``-before-``dep_closed`` teardown on structured disconnects
    and AnyIO ``CancelScope`` cancellations.
    """

    __slots__ = (
        "__weakref__",
        "_gen",
        "_transform",
        "_iter",
        "_loop",
        "_lock",
        "_buf",
        "_max_buf",
        "_low_water",
        "_keepalive",
        "_space_ev",
        "_waiter",
        "_worker_task",
        "_consumer_task_ref",
        "_steady",
        "_producer_waiting",
        "_in_next",
        "_started",
        "_worker_active",
        "_done",
        "_close_requested",
        "_closed",
        "_raw_cancelled",
        "_exc",
        "_close_exc",
    )

    def __init__(
        self,
        gen: Any,
        *,
        loop: asyncio.AbstractEventLoop,
        transform: Callable[[Any], Any] | None = None,
        max_buf: int = 16,
        keepalive: bool = False,
    ) -> None:
        self._gen: Any = gen
        self._transform = transform
        self._iter: Iterator[Any] | None = None
        self._loop = loop
        self._lock = threading.Lock()
        self._buf: deque[Any] = deque()
        self._max_buf = max_buf
        self._low_water = max_buf >> 1
        self._keepalive = keepalive
        self._space_ev = threading.Event()
        self._waiter: asyncio.Future[Any] | None = None
        self._worker_task: asyncio.Task[None] | None = None
        self._consumer_task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None = None
        self._steady = False
        self._producer_waiting = False
        self._in_next = False
        self._started = False
        self._worker_active = False
        self._done = False
        self._close_requested = False
        self._closed = False
        self._raw_cancelled = False
        self._exc: BaseException | None = None
        self._close_exc: BaseException | None = None

    def _close_sync(self) -> None:
        it = self._iter
        gen = self._gen
        self._iter = None
        self._gen = None
        self._transform = None
        try:
            if it is not None:
                close = getattr(it, "close", None)
                if close is not None:
                    close()
        finally:
            if it is not gen and gen is not None:
                gen_close = getattr(gen, "close", None)
                if gen_close is not None:
                    gen_close()

    def _wake_consumer_from_worker(self, waiter: asyncio.Future[Any] | None) -> None:
        if waiter is not None:
            try:
                self._loop.call_soon_threadsafe(_wake_sync_waiter, waiter)
            except RuntimeError:
                pass

    def _on_worker_task_done(self, task: asyncio.Task[None]) -> None:
        exc: BaseException | None
        if task.cancelled():
            exc = asyncio.CancelledError()
        else:
            exc = task.exception()
        waiter_to_wake: asyncio.Future[Any] | None = None
        with self._lock:
            if task is not self._worker_task or not self._worker_active:
                return
            self._worker_active = False
            self._producer_waiting = False
            self._done = True
            if (
                exc is not None
                and not (self._close_requested and self._raw_cancelled)
                and self._exc is None
            ):
                self._exc = exc
            waiter_to_wake = self._waiter
            self._waiter = None
        if waiter_to_wake is not None and not waiter_to_wake.done():
            waiter_to_wake.set_result(None)
        exc = None

    def _start_worker_task(self) -> None:
        old_task = self._worker_task
        if old_task is not None:
            if old_task.done():
                _consume_task_result(old_task)
            else:
                old_task.add_done_callback(_consume_task_result)
        try:
            coro = to_thread.run_sync(self._run_worker, abandon_on_cancel=False)
            task = self._loop.create_task(coro)
        except BaseException as exc:
            waiter_to_wake: asyncio.Future[Any] | None = None
            with self._lock:
                self._worker_active = False
                self._producer_waiting = False
                self._done = True
                if (
                    not (self._close_requested and self._raw_cancelled)
                    and self._exc is None
                ):
                    self._exc = exc
                waiter_to_wake = self._waiter
                self._waiter = None
            if waiter_to_wake is not None and not waiter_to_wake.done():
                waiter_to_wake.set_result(None)
            return
        self._worker_task = task
        task.add_done_callback(self._on_worker_task_done)

    def _run_worker(self) -> None:
        lock = self._lock
        buf = self._buf
        max_buf = self._max_buf
        space_ev = self._space_ev
        transform = self._transform
        pending_exc: BaseException | None = None
        close_exc: BaseException | None = None
        paused_exit = False
        try:
            it = self._iter
            if it is None:
                with lock:
                    if self._close_requested or self._closed:
                        return
                    self._in_next = True
                try:
                    it = iter(self._gen)
                    self._iter = it
                except BaseException as exc:
                    pending_exc = exc
                    return
                finally:
                    with lock:
                        self._in_next = False

            it_next = it.__next__
            while True:
                with lock:
                    if self._close_requested or self._closed:
                        break
                    self._in_next = True
                try:
                    raw_item = it_next()
                    if self._close_requested:
                        break
                    item = transform(raw_item) if transform is not None else raw_item
                except StopIteration:
                    break
                except BaseException as exc:
                    pending_exc = exc
                    break
                finally:
                    with lock:
                        self._in_next = False

                waiter_to_wake: asyncio.Future[Any] | None = None
                need_wait = False
                with lock:
                    if self._close_requested or self._closed:
                        break
                    buf.append(item)
                    waiter_to_wake = self._waiter
                    self._waiter = None
                    if not self._steady or len(buf) >= max_buf:
                        space_ev.clear()
                        self._producer_waiting = True
                        need_wait = True
                if waiter_to_wake is not None:
                    self._wake_consumer_from_worker(waiter_to_wake)
                if need_wait:
                    if not space_ev.wait(timeout=_SYNC_BRIDGE_IDLE_RELEASE_TIMEOUT):
                        with lock:
                            if self._close_requested or self._closed:
                                break
                            if not self._steady or len(buf) >= max_buf:
                                paused_exit = True
                                self._producer_waiting = False
                                self._worker_active = False
                                break
        finally:
            if not paused_exit:
                should_close = False
                with lock:
                    self._in_next = False
                    self._producer_waiting = False
                    if not self._closed:
                        self._closed = True
                        should_close = True
                if should_close:
                    try:
                        self._close_sync()
                    except BaseException as exc:
                        close_exc = exc
                with lock:
                    self._worker_active = False
                    if not (self._close_requested and self._raw_cancelled):
                        if pending_exc is not None and self._exc is None:
                            self._exc = pending_exc
                        if close_exc is not None and self._close_exc is None:
                            self._close_exc = close_exc
                    self._done = True
                    waiter_to_wake = self._waiter
                    self._waiter = None
                pending_exc = None
                close_exc = None
                if waiter_to_wake is not None:
                    self._wake_consumer_from_worker(waiter_to_wake)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Any:
        is_noop, task_ref = _asyncio_checkpoint_is_noop(
            checkpoint_if_cancelled, self._consumer_task_ref
        )
        if task_ref is not self._consumer_task_ref:
            self._consumer_task_ref = task_ref
        if not is_noop:
            try:
                await checkpoint_if_cancelled()
            except BaseException:
                await self.aclose()
                raise

        if self._close_requested:
            raise StopAsyncIteration

        lock = self._lock
        buf = self._buf
        if self._started and not self._steady and not buf:
            # Give disconnect listeners a turn on the event loop before waking
            # the chunk-0 worker to compute chunk 1.
            try:
                await _yield_once()
            except BaseException as exc_yield:
                if isinstance(exc_yield, asyncio.CancelledError):
                    try:
                        await checkpoint_if_cancelled()
                    except asyncio.CancelledError:
                        pass
                    else:
                        self._raw_cancelled = True
                await self.aclose()
                raise
            if self._close_requested:
                await checkpoint_if_cancelled()
                raise StopAsyncIteration
        if not self._steady:
            need_spawn = False
            with lock:
                if not self._started:
                    self._started = True
                    if not self._done and not self._close_requested:
                        self._worker_active = True
                        need_spawn = True
                elif not self._steady:
                    self._steady = True
                    if self._producer_waiting:
                        self._producer_waiting = False
                        self._space_ev.set()
                    elif (
                        not self._worker_active
                        and not self._done
                        and not self._close_requested
                    ):
                        self._worker_active = True
                        need_spawn = True
            if need_spawn:
                self._start_worker_task()

        if buf:
            # Yield once to the asyncio loop so disconnect listeners, timers,
            # and pending Task.cancel() scopes run even with non-suspending send().
            try:
                await _yield_once()
            except BaseException as exc_yield:
                if isinstance(exc_yield, asyncio.CancelledError):
                    try:
                        await checkpoint_if_cancelled()
                    except asyncio.CancelledError:
                        pass
                    else:
                        self._raw_cancelled = True
                await self.aclose()
                raise
            if self._close_requested:
                await checkpoint_if_cancelled()
                raise StopAsyncIteration

        exc_to_raise: BaseException | None = None
        while True:
            need_spawn = False
            got_item = False
            item: Any = None
            waiter: asyncio.Future[Any] | None = None
            with lock:
                if buf:
                    item = buf.popleft()
                    got_item = True
                    if len(buf) <= self._low_water:
                        if self._steady and self._producer_waiting:
                            self._producer_waiting = False
                            self._space_ev.set()
                        elif (
                            self._steady
                            and not self._worker_active
                            and not self._done
                            and not self._close_requested
                        ):
                            self._worker_active = True
                            need_spawn = True
                elif self._done:
                    exc_to_raise = self._exc
                    self._exc = None
                    if exc_to_raise is None:
                        exc_to_raise = self._close_exc
                        self._close_exc = None
                    break
                else:
                    if not self._worker_active and not self._close_requested:
                        self._worker_active = True
                        need_spawn = True
                    waiter = self._loop.create_future()
                    self._waiter = waiter
            if need_spawn:
                self._start_worker_task()
            if got_item:
                return item
            assert waiter is not None

            timer: asyncio.TimerHandle | None = None
            if self._keepalive:
                timer = self._loop.call_later(
                    _PING_INTERVAL, _on_sync_bridge_timeout, self, waiter
                )
            try:
                res = await waiter
            except BaseException as exc_wait:
                with lock:
                    if self._waiter is waiter:
                        self._waiter = None
                if isinstance(exc_wait, asyncio.CancelledError):
                    try:
                        await checkpoint_if_cancelled()
                    except asyncio.CancelledError:
                        pass
                    else:
                        self._raw_cancelled = True
                await self.aclose()
                raise
            finally:
                if timer is not None:
                    timer.cancel()
                with lock:
                    if self._waiter is waiter:
                        self._waiter = None
            if res is _SSE_KEEPALIVE:
                return KEEPALIVE_COMMENT

        await self.aclose()
        if exc_to_raise is not None:
            raise exc_to_raise
        raise StopAsyncIteration

    async def aclose(self) -> None:
        is_raw_cancel = self._raw_cancelled
        if not is_raw_cancel:
            try:
                current_task = asyncio.current_task(self._loop)
            except RuntimeError:
                current_task = None
            if current_task is not None and current_task.cancelling() > 0:
                try:
                    await checkpoint_if_cancelled()
                except asyncio.CancelledError:
                    pass
                else:
                    is_raw_cancel = True
                    self._raw_cancelled = True

        with self._lock:
            self._close_requested = True
            self._consumer_task_ref = None
            self._buf.clear()
            self._exc = None
            waiter = self._waiter
            self._waiter = None
            self._producer_waiting = False
            self._space_ev.set()
            in_next = self._in_next
            worker_active = self._worker_active
            already_closed = self._closed
            if not worker_active and not already_closed:
                self._closed = True
                need_direct_close = True
            else:
                need_direct_close = False

        if waiter is not None and not waiter.done():
            waiter.set_result(None)

        worker_task = self._worker_task
        if need_direct_close:
            if worker_task is not None:
                self._worker_task = None
                if worker_task.done():
                    _consume_task_result(worker_task)
                else:
                    worker_task.add_done_callback(_consume_task_result)
            with self._lock:
                self._exc = None
                self._close_exc = None
            it = self._iter
            gen = self._gen
            has_iter_close = (
                it is not None
                and getattr(it, "gi_frame", True) is not None
                and getattr(it, "close", None) is not None
            )
            has_gen_close = (
                it is not gen
                and gen is not None
                and getattr(gen, "gi_frame", True) is not None
                and getattr(gen, "close", None) is not None
            )
            if not has_iter_close and not has_gen_close:
                self._iter = None
                self._gen = None
                self._transform = None
                return
            if (
                it is None
                and isinstance(gen, types.GeneratorType)
                and gen.gi_frame is not None
                and not getattr(gen, "gi_suspended", True)
                and not getattr(gen, "gi_running", True)
            ):
                self._close_sync()
                return
            with anyio.CancelScope(shield=True):
                await to_thread.run_sync(
                    self._close_sync,
                    abandon_on_cancel=False,
                    limiter=anyio.CapacityLimiter(1),
                )
            return

        if worker_task is not None:
            if worker_task.done():
                self._worker_task = None
                _consume_task_result(worker_task)
            elif is_raw_cancel and in_next:
                self._worker_task = None
                worker_task.add_done_callback(_consume_task_result)
                return
            else:
                with anyio.CancelScope(shield=True):
                    try:
                        await asyncio.shield(worker_task)
                    except asyncio.CancelledError:
                        with self._lock:
                            self._raw_cancelled = True
                            self._exc = None
                            self._close_exc = None
                        if not worker_task.done():
                            self._worker_task = None
                            worker_task.add_done_callback(_consume_task_result)
                        raise
                    finally:
                        if worker_task.done():
                            self._worker_task = None
                            _consume_task_result(worker_task)
        with self._lock:
            close_exc = self._close_exc
            self._close_exc = None
            self._exc = None
        if close_exc is not None and not is_raw_cancel:
            raise close_exc


class _AsyncGeneratorStreamRunner:
    """Pull-on-demand async generator runner backed by a standalone asyncio Task.

    Keeps all yields and cleanup in one contextvars Context without eager
    prefetch, and ensures disconnect cancellation delivers native edge-triggered
    Task.cancel() so async ``finally`` cleanup finishes before request-scoped
    yield dependencies unwind.
    """

    __slots__ = (
        "__weakref__",
        "_gen",
        "_transform",
        "_aiter",
        "_loop",
        "_pull_waiter",
        "_item_future",
        "_task",
        "_consumer_task_ref",
        "_close_done",
        "_close_waiters",
        "_closed",
        "_finishing",
        "_started",
    )

    def __init__(
        self,
        gen: Any,
        *,
        loop: asyncio.AbstractEventLoop | None = None,
        transform: Callable[[Any], Any] | None = None,
    ) -> None:
        self._gen: Any = gen
        self._transform = transform
        self._aiter: AsyncIterator[Any] | None = gen.__aiter__()
        self._loop = loop if loop is not None else asyncio.get_running_loop()
        self._pull_waiter: asyncio.Future[None] | None = None
        self._item_future: asyncio.Future[Any] | None = None
        self._task: asyncio.Task[None] | None = None
        self._consumer_task_ref: weakref.ReferenceType[asyncio.Task[Any]] | None = None
        self._close_done: asyncio.Future[None] | None = None
        self._close_waiters = 0
        self._closed = False
        self._finishing = False
        self._started = False

    async def _run(self) -> None:
        aiter = self._aiter
        gen = self._gen
        assert aiter is not None
        create_future = self._loop.create_future
        aiter_anext = aiter.__anext__
        transform = self._transform
        active_fut: asyncio.Future[Any] | None = None
        try:
            self._started = True
            while True:
                if self._closed:
                    break
                fut = self._item_future
                if fut is None:
                    waiter: asyncio.Future[None] = create_future()
                    self._pull_waiter = waiter
                    await waiter
                    if self._closed:
                        break
                    fut = self._item_future
                self._item_future = None
                if self._closed or fut is None:
                    if fut is not None and not fut.done():
                        fut.set_result(_STREAM_END)
                    break
                active_fut = fut
                try:
                    raw_item = await aiter_anext()
                    if self._closed:
                        break
                    item = transform(raw_item) if transform is not None else raw_item
                except StopAsyncIteration:
                    self._finishing = True
                    if not fut.done():
                        fut.set_result(_STREAM_END)
                    active_fut = None
                    break
                except BaseException as exc:
                    self._finishing = True
                    if self._closed:
                        if not isinstance(exc, asyncio.CancelledError):
                            raise
                    elif not fut.done():
                        fut.set_exception(exc)
                    break
                if self._closed:
                    break
                if not fut.done():
                    fut.set_result(item)
                active_fut = None
        finally:
            self._finishing = True
            self._pull_waiter = None
            try:
                await _close_async_iterable(aiter, gen)
            finally:
                if active_fut is not None and not active_fut.done():
                    active_fut.set_result(_STREAM_END)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Any:
        # Check for cancellation BEFORE pulling the next chunk so fast
        # producers stop promptly on disconnect (Issue #14680) without an
        # extra post-yield sleep(0) loop turn per chunk.
        is_noop, task_ref = _asyncio_checkpoint_is_noop(
            checkpoint_if_cancelled, self._consumer_task_ref
        )
        if task_ref is not self._consumer_task_ref:
            self._consumer_task_ref = task_ref
        if not is_noop:
            try:
                await checkpoint_if_cancelled()
            except BaseException:
                await self.aclose()
                raise
        if self._closed:
            raise StopAsyncIteration
        fut: asyncio.Future[Any] = self._loop.create_future()
        self._item_future = fut
        if self._task is None:
            # Start pulling chunk #1 immediately — zero waiter allocation on chunk #1.
            self._task = self._loop.create_task(self._run())
        else:
            waiter = self._pull_waiter
            if waiter is not None:
                self._pull_waiter = None
                if not waiter.done():
                    waiter.set_result(None)
        try:
            item = await fut
        except BaseException:
            self._item_future = None
            if fut.done() and not fut.cancelled():
                fut.exception()
            await self.aclose()
            raise
        if item is _STREAM_END:
            await self.aclose()
            raise StopAsyncIteration
        return item

    async def aclose(self) -> None:
        if (
            self._closed
            and self._task is None
            and self._aiter is None
            and self._gen is None
        ):
            return
        first_close = not self._closed
        if first_close:
            self._closed = True
            self._consumer_task_ref = None
            item_future = self._item_future
            self._item_future = None
            if item_future is not None and not item_future.done():
                item_future.set_result(_STREAM_END)
            waiter = self._pull_waiter
            self._pull_waiter = None
            if waiter is not None and not waiter.done():
                waiter.set_result(None)
        with anyio.CancelScope(shield=True):
            task = self._task
            if task is not None:
                awaited_task = False
                try:
                    if not task.done():
                        if first_close and not self._finishing:
                            task.cancel()
                        self._close_waiters += 1
                        awaited_task = True
                        try:
                            await asyncio.shield(task)
                        except asyncio.CancelledError:
                            if not task.done() or not task.cancelled():
                                raise
                    elif not task.cancelled():
                        exc = task.exception()
                        if exc is not None and self._close_waiters == 0:
                            raise exc
                finally:
                    if awaited_task:
                        self._close_waiters -= 1
                    if task.done():
                        self._task = None
                        if self._started:
                            self._aiter = None
                            self._gen = None
                            self._transform = None
            if not self._started and (self._aiter is not None or self._gen is not None):
                if self._close_done is not None:
                    await asyncio.shield(self._close_done)
                else:
                    close_done: asyncio.Future[None] = self._loop.create_future()
                    self._close_done = close_done
                    aiter = self._aiter
                    gen = self._gen
                    try:
                        await _close_async_iterable(aiter, gen)
                    finally:
                        self._aiter = None
                        self._gen = None
                        self._transform = None
                        self._close_done = None
                        if not close_done.done():
                            close_done.set_result(None)
            elif self._task is None:
                self._aiter = None
                self._gen = None
                self._transform = None


_DEFAULT_ASYNC_GEN_RUNNER_ACLOSE: Any = _AsyncGeneratorStreamRunner.aclose


class _AsyncSSEChannel:
    """Pure-asyncio 1-slot bounded SSE channel with non-cancelling keepalive timer.

    Replaces anyio.create_memory_object_stream(1) + anyio.fail_after(_PING_INTERVAL)
    + anyio.checkpoint() on the asyncio async-SSE hot path while preserving exact
    max_buffer_size=1 backpressure, structured cancellation, and keepalive semantics.
    """

    __slots__ = (
        "_loop",
        "_buf_item",
        "_buf_has_item",
        "_item_waiter",
        "_space_waiter",
        "_send_closed",
        "_recv_closed",
        "_producer_woken",
        "_exc",
    )

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._buf_item: bytes | None = None
        self._buf_has_item = False
        self._item_waiter: asyncio.Future[Any] | None = None
        self._space_waiter: asyncio.Future[None] | None = None
        self._send_closed = False
        self._recv_closed = False
        self._producer_woken = False
        self._exc: BaseException | None = None

    async def send(self, item: bytes) -> bool:
        if self._recv_closed or self._send_closed:
            return False
        waiter = self._item_waiter
        if waiter is not None:
            self._item_waiter = None
            if not waiter.done():
                waiter.set_result(item)
                return True
        while self._buf_has_item:
            if self._recv_closed or self._send_closed:
                return False
            space: asyncio.Future[None] = self._loop.create_future()
            self._space_waiter = space
            try:
                await space
            finally:
                self._producer_woken = False
                if self._space_waiter is space:
                    self._space_waiter = None
        if self._recv_closed or self._send_closed:
            return False
        waiter = self._item_waiter
        if waiter is not None:
            self._item_waiter = None
            if not waiter.done():
                waiter.set_result(item)
                return True
        self._buf_item = item
        self._buf_has_item = True
        return True

    def close_send(self, exc: BaseException | None = None) -> None:
        if exc is not None and self._exc is None:
            self._exc = exc
        if self._send_closed:
            return
        self._send_closed = True
        self._producer_woken = False
        waiter = self._item_waiter
        if waiter is not None:
            self._item_waiter = None
            if not waiter.done():
                waiter.set_result(_STREAM_END)

    def close_receive(self) -> None:
        if self._recv_closed:
            return
        self._recv_closed = True
        self._producer_woken = False
        self._buf_item = None
        self._buf_has_item = False
        space = self._space_waiter
        if space is not None:
            self._space_waiter = None
            if not space.done():
                space.set_result(None)
        waiter = self._item_waiter
        if waiter is not None:
            self._item_waiter = None
            if not waiter.done():
                waiter.set_result(_STREAM_END)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> bytes:
        if self._buf_has_item or self._producer_woken:
            # Yield once to the asyncio event loop so disconnect listeners,
            # pending Task.cancel() scopes, and any woken producer run before
            # popping buffered items or arming a keepalive timer.
            await _yield_once()
            self._producer_woken = False
            if self._recv_closed:
                await checkpoint_if_cancelled()
                raise StopAsyncIteration
            if self._buf_has_item:
                item = self._buf_item
                assert item is not None
                self._buf_item = None
                self._buf_has_item = False
                space = self._space_waiter
                if space is not None:
                    self._space_waiter = None
                    if not space.done():
                        space.set_result(None)
                        self._producer_woken = True
                return item
        if self._recv_closed:
            await checkpoint_if_cancelled()
            raise StopAsyncIteration
        if self._send_closed:
            await checkpoint_if_cancelled()
            if self._exc is not None:
                exc = self._exc
                self._exc = None
                raise exc
            raise StopAsyncIteration
        waiter: asyncio.Future[Any] = self._loop.create_future()
        self._item_waiter = waiter
        timer = self._loop.call_later(_PING_INTERVAL, _on_sse_timeout, self, waiter)
        try:
            res = await waiter
        finally:
            timer.cancel()
            if self._item_waiter is waiter:
                self._item_waiter = None
        if res is _SSE_KEEPALIVE:
            return KEEPALIVE_COMMENT
        if res is _STREAM_END:
            if self._recv_closed:
                await checkpoint_if_cancelled()
                raise StopAsyncIteration
            if self._exc is not None:
                exc = self._exc
                self._exc = None
                raise exc
            raise StopAsyncIteration
        assert isinstance(res, bytes)
        return res


class _AsyncSSEProducer:
    """Direct single-task asyncio SSE producer without an AnyIO TaskGroup wrapper.

    Spawns a single asyncio Task driving the async generator into `_AsyncSSEChannel`
    and registers `__aexit__` directly on the request-scoped `AsyncExitStack`.
    """

    __slots__ = (
        "_gen",
        "_aiter",
        "_transform",
        "_loop",
        "_host_task",
        "_channel",
        "_task",
        "_closing",
        "_finishing",
        "_cleanup_done",
        "_cancelled_host",
        "_exc",
    )

    def __init__(
        self,
        gen: Any,
        *,
        loop: asyncio.AbstractEventLoop,
        host_task: asyncio.Task[Any],
        transform: Callable[[Any], bytes],
    ) -> None:
        self._gen: Any = gen
        self._aiter: AsyncIterator[Any] | None = None
        self._transform: Callable[[Any], bytes] | None = transform
        self._loop = loop
        self._host_task: asyncio.Task[Any] | None = host_task
        self._channel = _AsyncSSEChannel(loop)
        self._closing = False
        self._finishing = False
        self._cleanup_done = False
        self._cancelled_host = False
        self._exc: BaseExceptionGroup[BaseException] | None = None
        self._task: asyncio.Task[None] | None = loop.create_task(self._run())

    async def _cleanup(self) -> None:
        if self._cleanup_done:
            return
        self._cleanup_done = True
        aiter = self._aiter
        gen = self._gen
        self._aiter = None
        self._gen = None
        self._transform = None
        with anyio.CancelScope(shield=True):
            await _close_async_iterable(aiter, gen)

    async def _run(self) -> None:
        final_exc: BaseException | None = None
        try:
            try:
                if not self._closing:
                    gen = self._gen
                    transform = self._transform
                    assert transform is not None
                    channel = self._channel
                    aiter: AsyncIterator[Any] = gen.__aiter__()
                    self._aiter = aiter
                    async for raw_item in aiter:
                        if self._closing:
                            break
                        if not await channel.send(transform(raw_item)):
                            break
            finally:
                self._finishing = True
                await self._cleanup()
        except asyncio.CancelledError as cancel_exc:
            if not self._closing:
                final_exc = cancel_exc
        except BaseException as exc:
            final_exc = exc

        if final_exc is not None:
            wrapped = BaseExceptionGroup("unhandled errors in a TaskGroup", [final_exc])
            self._exc = wrapped
            self._channel.close_send(wrapped)
            host_task = self._host_task
            if not self._closing and host_task is not None and not host_task.done():
                self._cancelled_host = True
                host_task.cancel()
            final_exc = None
        else:
            self._channel.close_send()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> bool:
        self._closing = True
        channel = self._channel
        channel.close_receive()
        host_task = self._host_task
        if self._cancelled_host and host_task is not None:
            self._cancelled_host = False
            host_task.uncancel()
        task = self._task
        ext_cancel: asyncio.CancelledError | None = None
        try:
            if task is not None and not task.done():
                with anyio.CancelScope(shield=True):
                    if not self._finishing:
                        task.cancel()
                    while not task.done():
                        try:
                            await asyncio.shield(task)
                        except asyncio.CancelledError as c_exc:
                            if (
                                not task.done()
                                or (
                                    host_task is not None and host_task.cancelling() > 0
                                )
                                or not _asyncio_checkpoint_is_noop(
                                    checkpoint_if_cancelled
                                )[0]
                            ):
                                if ext_cancel is None:
                                    ext_cancel = c_exc
            if task is not None and task.done() and not task.cancelled():
                task.exception()
            if not self._cleanup_done:
                await self._cleanup()
            if self._cancelled_host and host_task is not None:
                self._cancelled_host = False
                host_task.uncancel()
            pending = self._exc
            if ext_cancel is not None:
                if pending is not None and channel._exc is not None:
                    channel._exc = None
                    self._exc = None
                    raise pending
                raise ext_cancel
            if pending is not None and channel._exc is not None:
                channel._exc = None
                self._exc = None
                if exc_val is None or isinstance(exc_val, asyncio.CancelledError):
                    raise pending
                raise BaseExceptionGroup(
                    "unhandled errors in a TaskGroup",
                    [exc_val, *pending.exceptions],
                )
        finally:
            if self._cancelled_host and host_task is not None:
                self._cancelled_host = False
                host_task.uncancel()
            self._task = None
            self._host_task = None
            self._exc = None
            channel._exc = None
            self._gen = None
            self._aiter = None
            self._transform = None
            ext_cancel = None
        return False


def _create_async_stream_content(
    gen: Any,
    async_exit_stack: AsyncExitStack,
    *,
    transform: Callable[[Any], Any] | None = None,
) -> AsyncIterator[Any]:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    try:
        if loop is not None:
            runner = _AsyncGeneratorStreamRunner(gen, loop=loop, transform=transform)
            async_exit_stack.push_async_callback(runner.aclose)
            return runner
        aiter: AsyncIterator[Any] = gen.__aiter__()
    except BaseException:
        async_exit_stack.push_async_callback(_close_async_iterable, None, gen)
        raise
    closed = False

    async def _close_fallback() -> None:
        nonlocal closed
        if closed:
            return
        closed = True
        await _close_async_iterable(aiter, gen)

    async_exit_stack.push_async_callback(_close_fallback)

    async def _fallback_stream() -> AsyncIterator[Any]:
        try:
            while True:
                try:
                    item = await aiter.__anext__()
                except StopAsyncIteration:
                    break
                yield transform(item) if transform is not None else item
                # To allow for cancellation to trigger
                # Ref: https://github.com/fastapi/fastapi/issues/14680
                await anyio.sleep(0)
        finally:
            if not closed:
                await _close_fallback()

    return _fallback_stream()


async def run_endpoint_function(
    *, dependant: Dependant, values: dict[str, Any], is_coroutine: bool
) -> Any:
    # Only called by get_request_handler. Has been split into its own function to
    # facilitate profiling endpoints, since inner functions are harder to profile.
    assert dependant.call is not None, "dependant.call must be a function"

    if is_coroutine:
        if _telemetry_api._active_telemetry_count:
            with _operation(name="endpoint", function=dependant.call):
                return await dependant.call(**values)
        return await dependant.call(**values)
    else:
        return await run_in_threadpool(
            _run_sync_endpoint, function=dependant.call, arguments=values
        )


_DEFAULT_RUN_ENDPOINT_FUNCTION = run_endpoint_function
_DEFAULT_SOLVE_DEPENDENCIES = solve_dependencies


def _invoke_with_kwargs(call: Callable[..., Any], kwargs: dict[str, Any], /) -> Any:
    return call(**kwargs)


def _build_response_args_from_parts(
    *,
    status_code: int | None,
    background_tasks: Any,
    dep_response: Response | None,
) -> dict[str, Any]:
    response_args: dict[str, Any] = {
        "background": background_tasks,
    }
    dep_status_code = dep_response.status_code if dep_response is not None else None
    # If status_code was set, use it, otherwise use the default from the
    # response class, in the case of redirect it's 307
    current_status_code = status_code if status_code else dep_status_code
    if current_status_code is not None:
        response_args["status_code"] = current_status_code
    if dep_status_code:
        response_args["status_code"] = dep_status_code
    return response_args


def _build_response_args(
    *, status_code: int | None, solved_result: SolvedDependency
) -> dict[str, Any]:
    return _build_response_args_from_parts(
        status_code=status_code,
        background_tasks=solved_result.background_tasks,
        dep_response=solved_result._response,
    )


def _serialize_stream_data_item(
    data: Any,
    request: Request,
    stream_item_field: ModelField | None,
    dependant: Dependant,
    response_model_include: IncEx | None,
    response_model_exclude: IncEx | None,
    response_model_by_alias: bool,
    response_model_exclude_unset: bool,
    response_model_exclude_defaults: bool,
    response_model_exclude_none: bool,
) -> bytes:
    if stream_item_field:
        if (
            _CAN_FAST_STREAM_ITEM_FIELD
            and type(stream_item_field) is ModelField
            and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
            and ModelField.serialize_json is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
            and "validate" not in stream_item_field.__dict__
            and "serialize_json" not in stream_item_field.__dict__
        ):
            ta = stream_item_field._type_adapter
            if (
                type(ta) is TypeAdapter
                and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                and TypeAdapter.dump_json is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                and "validate_python" not in ta.__dict__
                and "dump_json" not in ta.__dict__
            ):
                stream_errors: list[dict[str, Any]] | None = None
                try:
                    value = ta.validator.validate_python(data, from_attributes=True)
                except ValidationError as exc:
                    stream_errors = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=_RESPONSE_LOC,
                    )
                if stream_errors is not None:
                    raise ResponseValidationError(
                        errors=stream_errors,
                        body=data,
                        endpoint_ctx=_get_request_endpoint_context(dependant, request),
                    )
                return ta.serializer.to_json(
                    value,
                    include=response_model_include,
                    exclude=response_model_exclude,
                    by_alias=response_model_by_alias,
                    exclude_unset=response_model_exclude_unset,
                    exclude_defaults=response_model_exclude_defaults,
                    exclude_none=response_model_exclude_none,
                )
        value, errors_ = stream_item_field.validate(data, {}, loc=_RESPONSE_LOC)
        if errors_:
            raise ResponseValidationError(
                errors=errors_,
                body=data,
                endpoint_ctx=_get_request_endpoint_context(dependant, request),
            )
        return stream_item_field.serialize_json(
            value,
            include=response_model_include,
            exclude=response_model_exclude,
            by_alias=response_model_by_alias,
            exclude_unset=response_model_exclude_unset,
            exclude_defaults=response_model_exclude_defaults,
            exclude_none=response_model_exclude_none,
        )
    if (
        _CAN_FAST_C_JSON_STREAM
        and jsonable_encoder is _DEFAULT_JSONABLE_ENCODER
        and json.dumps is _DEFAULT_JSON_DUMPS
        and json.JSONEncoder is _DEFAULT_JSON_ENCODER
        and json.JSONEncoder.__new__ is object.__new__
        and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
        and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
        and json.JSONEncoder.iterencode is _DEFAULT_JSON_ENCODER_ITERENCODE
        and json.JSONEncoder.default is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
        and json.JSONEncoder.item_separator == ", "
        and json.JSONEncoder.key_separator == ": "
        and _JSON_ENCODER_NS.get("c_make_encoder") is _DEFAULT_C_MAKE_ENCODER
        and _JSON_ENCODER_NS.get("encode_basestring_ascii")
        is _DEFAULT_ENCODE_BASESTRING_ASCII
    ):
        fast_stream_bytes = _try_serialize_stream_json_bytes(data)
        if fast_stream_bytes is not None:
            return fast_stream_bytes
    data = jsonable_encoder(data)
    return _dumps_json_str(data).encode("utf-8")


def get_request_handler(
    dependant: Dependant,
    body_field: ModelField | None = None,
    status_code: int | None = None,
    response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
    response_field: ModelField | None = None,
    response_model_include: IncEx | None = None,
    response_model_exclude: IncEx | None = None,
    response_model_by_alias: bool = True,
    response_model_exclude_unset: bool = False,
    response_model_exclude_defaults: bool = False,
    response_model_exclude_none: bool = False,
    dependency_overrides_provider: Any | None = None,
    embed_body_fields: bool = False,
    strict_content_type: bool | DefaultPlaceholder = Default(True),
    stream_item_field: ModelField | None = None,
    is_json_stream: bool = False,
    form_limits: _FormLimits | None = None,
) -> Callable[[Request], Coroutine[Any, Any, Response]]:
    assert dependant.call is not None, "dependant.call must be a function"
    is_coroutine = _is_coroutine_callable(dependant.call)
    is_async_gen = _is_async_gen_callable(dependant.call)
    is_gen = _is_gen_callable(dependant.call)
    sync_stream_needs_threadpool_call = (
        is_gen
        and not is_async_gen
        and not inspect.isgeneratorfunction(_impartial(dependant.call))
    )
    is_body_form = body_field and isinstance(body_field.field_info, params.Form)
    if isinstance(response_class, DefaultPlaceholder):
        actual_response_class: type[Response] = response_class.value
    else:
        actual_response_class = response_class
    is_sse_stream = lenient_issubclass(actual_response_class, EventSourceResponse)
    if isinstance(strict_content_type, DefaultPlaceholder):
        actual_strict_content_type: bool = strict_content_type.value
    else:
        actual_strict_content_type = strict_content_type
    # Use the fast path (dump_json) when no custom response class was set and a
    # response field with a TypeAdapter exists. Serializes directly to JSON
    # bytes via Pydantic's Rust core, skipping the intermediate Python dict +
    # json.dumps() step.
    use_dump_json = response_field is not None and isinstance(
        response_class, DefaultPlaceholder
    )
    default_status_code = status_code if status_code else None
    skip_static_body_allowed_check = (
        use_dump_json or actual_response_class is JSONResponse
    ) and is_body_allowed_for_status_code(
        default_status_code if default_status_code is not None else 200
    )

    async def app(request: Request) -> Response:
        if _telemetry_api._active_telemetry_count:
            telemetry_data = get_telemetry_data()
            if telemetry_data is not None:
                telemetry_data.request = request
        else:
            telemetry_data = None
        response: Response | None = None
        file_stack = request.scope.get("fastapi_middleware_astack")
        assert isinstance(file_stack, AsyncExitStack), (
            "fastapi_middleware_astack not found in request scope"
        )

        # Read body and auto-close files
        try:
            body: Any = Undefined
            if body_field:
                if is_body_form:
                    limits = _resolve_form_limits(
                        request.scope.get(_FASTAPI_SCOPE_KEY, {}), form_limits
                    )
                    fast_fd: FormData | None = None
                    req_d = request.__dict__
                    if (
                        _can_fast_urlencoded_form_globals()
                        and type(request) is Request
                        and req_d.get("_form") is None
                        and "form" not in req_d
                        and "_get_form" not in req_d
                        and "stream" not in req_d
                    ):
                        ct_bytes_h: bytes | None = None
                        ct_ok_h = False
                        if "_headers" in req_d:
                            hdr_obj_h = req_d["_headers"]
                            if (
                                Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                                and type(hdr_obj_h) is _DEFAULT_HEADERS
                                and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
                                and "get" not in hdr_obj_h.__dict__
                                and "getlist" not in hdr_obj_h.__dict__
                                and "__getitem__" not in hdr_obj_h.__dict__
                            ):
                                ct_ok_h = True
                                for hk, hv in hdr_obj_h._list:
                                    if hk == _CONTENT_TYPE_HEADER_BYTES:
                                        ct_bytes_h = hv
                                        break
                        elif (
                            _CAN_FAST_HEADERS
                            and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                            and Headers is _DEFAULT_HEADERS
                            and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                            and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
                            and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
                            and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
                            and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                            and type(request.scope) is dict
                        ):
                            raw_h_fb: Any = request.scope.get("headers", _SCOPE_MISSING)
                            if type(raw_h_fb) is list or type(raw_h_fb) is tuple:
                                ct_ok_h = True
                                for h_pair in raw_h_fb:
                                    if (
                                        type(h_pair) is tuple
                                        and len(h_pair) == 2
                                        and type(hk := h_pair[0]) is bytes
                                        and type(hv := h_pair[1]) is bytes
                                    ):
                                        if hk == _CONTENT_TYPE_HEADER_BYTES:
                                            ct_bytes_h = hv
                                            break
                                    else:
                                        ct_ok_h = False
                                        break
                        if ct_ok_h:
                            ct_kind = _classify_form_content_type(ct_bytes_h)
                            if ct_kind == 0:
                                if "_headers" not in req_d:
                                    _ = request.headers
                                fast_fd_res: FormData = _DEFAULT_FORM_DATA.__new__(
                                    _DEFAULT_FORM_DATA
                                )
                                fast_fd_obj: Any = fast_fd_res
                                fast_fd_obj._dict = {}
                                fast_fd_obj._list = []
                                req_d["_form"] = fast_fd_res
                                fast_fd = fast_fd_res
                            elif ct_kind == 1:
                                mf_lim = limits.get("max_fields", 1000)
                                mps_lim = limits.get("max_part_size", 1048576)
                                if isinstance(mf_lim, (int, float)) and isinstance(
                                    mps_lim, int
                                ):
                                    if "_headers" not in req_d:
                                        _ = request.headers
                                    if "_body" in req_d:
                                        fast_fd = _parse_urlencoded_bytes_to_form_data(
                                            req_d["_body"],
                                            mf_lim,
                                            mps_lim,
                                            request.scope,
                                        )
                                        req_d["_form"] = fast_fd
                                    elif request._stream_consumed:
                                        raise RuntimeError("Stream consumed")
                                    else:
                                        f_msg = await request._receive()
                                        f_type = f_msg["type"]
                                        if f_type == "http.request" and not f_msg.get(
                                            "more_body", False
                                        ):
                                            if _can_fast_urlencoded_form_globals():
                                                request._stream_consumed = True
                                                f_raw = f_msg.get("body", b"")
                                                if not f_raw:
                                                    f_bytes = b""
                                                elif type(f_raw) is bytes:
                                                    f_bytes = f_raw
                                                else:
                                                    f_bytes = b"".join((f_raw,))
                                                fast_fd = _parse_urlencoded_bytes_to_form_data(
                                                    f_bytes,
                                                    mf_lim,
                                                    mps_lim,
                                                    request.scope,
                                                )
                                                req_d["_form"] = fast_fd
                                            else:
                                                fp_fb = _STARLETTE_REQUESTS_NS[
                                                    "FormParser"
                                                ](
                                                    request.headers,
                                                    _replay_request_stream(
                                                        request, f_msg
                                                    ),
                                                    max_fields=mf_lim,
                                                    max_part_size=mps_lim,
                                                )
                                                mp_exc_cls_fb = _STARLETTE_REQUESTS_NS[
                                                    "MultiPartException"
                                                ]
                                                try:
                                                    fast_fd = await fp_fb.parse()
                                                except mp_exc_cls_fb as exc:
                                                    if "app" in request.scope:
                                                        raise _STARLETTE_REQUESTS_NS[
                                                            "HTTPException"
                                                        ](
                                                            status_code=400,
                                                            detail=exc.message,
                                                        ) from exc
                                                    raise
                                                req_d["_form"] = fast_fd
                                        elif f_type == "http.disconnect":
                                            request._is_disconnected = True
                                            raise _STARLETTE_REQUESTS_NS[
                                                "ClientDisconnect"
                                            ]()
                                        else:
                                            fp_mc = _STARLETTE_REQUESTS_NS[
                                                "FormParser"
                                            ](
                                                request.headers,
                                                _replay_request_stream(request, f_msg),
                                                max_fields=mf_lim,
                                                max_part_size=mps_lim,
                                            )
                                            mp_exc_cls_mc = _STARLETTE_REQUESTS_NS[
                                                "MultiPartException"
                                            ]
                                            try:
                                                fast_fd = await fp_mc.parse()
                                            except mp_exc_cls_mc as exc:
                                                if "app" in request.scope:
                                                    raise _STARLETTE_REQUESTS_NS[
                                                        "HTTPException"
                                                    ](
                                                        status_code=400,
                                                        detail=exc.message,
                                                    ) from exc
                                                raise
                                            req_d["_form"] = fast_fd
                    body = (
                        fast_fd if fast_fd is not None else await request.form(**limits)
                    )
                    file_stack.push_async_callback(body.close)
                else:
                    if (
                        _CAN_FAST_READ_REQUEST_BODY
                        and type(request) is Request
                        and Request.body is _DEFAULT_STARLETTE_REQUEST_BODY
                        and Request.stream is _DEFAULT_STARLETTE_REQUEST_STREAM
                        and _STARLETTE_REQUESTS_NS.get("ClientDisconnect")
                        is _DEFAULT_CLIENT_DISCONNECT
                        and "body" not in request.__dict__
                        and "stream" not in request.__dict__
                    ):
                        req_dict = request.__dict__
                        if "_body" in req_dict:
                            body_bytes = req_dict["_body"]
                        elif request._stream_consumed:
                            raise RuntimeError("Stream consumed")
                        else:
                            message = await request._receive()
                            msg_type = message["type"]
                            if msg_type == "http.request" and not message.get(
                                "more_body", False
                            ):
                                request._stream_consumed = True
                                raw_body = message.get("body", b"")
                                if not raw_body:
                                    body_bytes = b""
                                elif type(raw_body) is bytes:
                                    body_bytes = raw_body
                                else:
                                    body_bytes = b"".join((raw_body,))
                                req_dict["_body"] = body_bytes
                            else:
                                chunks: list[bytes] = []
                                while True:
                                    if msg_type == "http.request":
                                        chunk = message.get("body", b"")
                                        if not message.get("more_body", False):
                                            request._stream_consumed = True
                                        if chunk:
                                            chunks.append(chunk)
                                    elif msg_type == "http.disconnect":
                                        request._is_disconnected = True
                                        raise _DEFAULT_CLIENT_DISCONNECT()
                                    if request._stream_consumed:
                                        break
                                    message = await request._receive()
                                    msg_type = message["type"]
                                body_bytes = b"".join(chunks)
                                req_dict["_body"] = body_bytes
                    else:
                        body_bytes = await request.body()
                    if body_bytes:
                        json_body: Any = Undefined
                        content_type_value = request.headers.get("content-type")
                        should_parse_json = (
                            not actual_strict_content_type
                            if not content_type_value
                            else (
                                content_type_value == "application/json"
                                or _is_json_content_type(content_type_value)
                            )
                        )
                        if should_parse_json:
                            if (
                                _CAN_FAST_PARSE_REQUEST_JSON
                                and type(request) is Request
                                and Request.json is _DEFAULT_STARLETTE_REQUEST_JSON
                                and Request.body is _DEFAULT_STARLETTE_REQUEST_BODY
                                and _STARLETTE_REQUESTS_NS.get("json") is json
                                and "json" not in request.__dict__
                                and "body" not in request.__dict__
                            ):
                                req_dict = request.__dict__
                                if "_json" in req_dict:
                                    json_body = req_dict["_json"]
                                else:
                                    json_body = json.loads(body_bytes)
                                    req_dict["_json"] = json_body
                            else:
                                json_body = await request.json()
                        if json_body is not Undefined:
                            body = json_body
                        else:
                            body = body_bytes
        except json.JSONDecodeError as e:
            validation_error = RequestValidationError(
                [
                    {
                        "type": "json_invalid",
                        "loc": ("body", e.pos),
                        "msg": "JSON decode error",
                        "input": {},
                        "ctx": {"error": e.msg},
                    }
                ],
                body=e.doc,
                endpoint_ctx=_get_request_endpoint_context(dependant, request),
            )
            _validation_failed(validation_error)
            raise validation_error from e
        except HTTPException:
            # If a middleware raises an HTTPException, it should be raised again
            raise
        except Exception as e:
            if MAX_BODY_SIZE_SCOPE_KEY in request.scope and (
                error := get_body_limit_error(e)
            ):
                raise error from e
            http_error = HTTPException(
                status_code=400, detail="There was an error parsing the body"
            )
            raise http_error from e

        if telemetry_data is not None:
            telemetry_data.body = None if body is Undefined else body

        # Solve dependencies and run path operation function, auto-closing dependencies
        errors: list[Any] = []
        solved_values: dict[str, Any] = {}
        solved_pos_args: Sequence[Any] | None = None
        root_pos_call_fn: types.FunctionType | None = None
        root_pos_expected_code: types.CodeType | None = None
        solved_bg: Any = None
        dep_response: Response | None = None
        solved_result: SolvedDependency | None = None
        pos_or_solved: Any = None
        async_exit_stack = request.scope.get("fastapi_inner_astack")
        assert isinstance(async_exit_stack, AsyncExitStack), (
            "fastapi_inner_astack not found in request scope"
        )
        if _telemetry_api._active_telemetry_count:
            with _operation(name="dependencies", function=dependant.call):
                solved_result = await solve_dependencies(
                    request=request,
                    dependant=dependant,
                    body=body,
                    dependency_overrides_provider=dependency_overrides_provider,
                    async_exit_stack=async_exit_stack,
                    embed_body_fields=embed_body_fields,
                )
                if telemetry_data is not None:
                    telemetry_data.values = solved_result.values
                    telemetry_data.errors = solved_result.errors
        elif solve_dependencies is _DEFAULT_SOLVE_DEPENDENCIES:
            root_rt = dependant._runtime_cache
            if (
                root_rt is not None
                and type(cached_plan := root_rt.solve_plan) is _CompiledSolvePlan
                and cached_plan.plan_version == _dep_models._DEPENDANT_PLAN_VERSION
                and (not cached_plan.untracked_lists or _plan_is_valid(cached_plan))
            ):
                function_astack = request.scope.get("fastapi_function_astack")
                assert isinstance(function_astack, AsyncExitStack), (
                    "fastapi_function_astack not found in request scope"
                )
                if not cached_plan.is_empty:
                    overrides = (
                        dependency_overrides_provider.dependency_overrides
                        if dependency_overrides_provider and cached_plan.steps
                        else None
                    )
                    if overrides is None or (type(overrides) is dict and not overrides):
                        if (
                            is_coroutine
                            and not is_sse_stream
                            and not is_json_stream
                            and not is_async_gen
                            and not is_gen
                            and run_endpoint_function is _DEFAULT_RUN_ENDPOINT_FUNCTION
                            and (r_pos_plan := cached_plan.root.pos_plan) is not None
                            and r_pos_plan.call_fn is dependant.call
                            and r_pos_plan.call_fn.__code__ is r_pos_plan.expected_code
                        ):
                            root_pos_call_fn = r_pos_plan.call_fn
                            root_pos_expected_code = r_pos_plan.expected_code
                        if cached_plan.is_sync_only:
                            if root_pos_call_fn is not None:
                                pos_or_solved = _execute_compiled_plan_sync(
                                    cached_plan,
                                    request,
                                    body,
                                    None,
                                    None,
                                    overrides,
                                    dependency_overrides_provider,
                                    embed_body_fields,
                                    False,
                                    True,
                                )
                            else:
                                solved_result = _execute_compiled_plan_sync(
                                    cached_plan,
                                    request,
                                    body,
                                    None,
                                    None,
                                    overrides,
                                    dependency_overrides_provider,
                                    embed_body_fields,
                                    False,
                                )
                            if solved_result is None and pos_or_solved is None:
                                overrides = (
                                    dependency_overrides_provider.dependency_overrides
                                    if dependency_overrides_provider
                                    and cached_plan.steps
                                    else None
                                )
                                if (
                                    (
                                        overrides is None
                                        or (type(overrides) is dict and not overrides)
                                    )
                                    and cached_plan.plan_version
                                    == _dep_models._DEPENDANT_PLAN_VERSION
                                    and (
                                        not cached_plan.untracked_lists
                                        or _plan_is_valid(cached_plan)
                                    )
                                ):
                                    if root_pos_call_fn is not None:
                                        pos_or_solved = await _execute_compiled_plan(
                                            cached_plan,
                                            dependant,
                                            request,
                                            body,
                                            None,
                                            None,
                                            overrides,
                                            dependency_overrides_provider,
                                            async_exit_stack,
                                            function_astack,
                                            embed_body_fields,
                                            None,
                                            False,
                                            True,
                                        )
                                    else:
                                        solved_result = await _execute_compiled_plan(
                                            cached_plan,
                                            dependant,
                                            request,
                                            body,
                                            None,
                                            None,
                                            overrides,
                                            dependency_overrides_provider,
                                            async_exit_stack,
                                            function_astack,
                                            embed_body_fields,
                                            None,
                                            False,
                                        )
                                else:
                                    solved_result = await solve_dependencies(
                                        request=request,
                                        dependant=dependant,
                                        body=body,
                                        dependency_overrides_provider=dependency_overrides_provider,
                                        async_exit_stack=async_exit_stack,
                                        embed_body_fields=embed_body_fields,
                                    )
                        else:
                            if root_pos_call_fn is not None:
                                pos_or_solved = await _execute_compiled_plan(
                                    cached_plan,
                                    dependant,
                                    request,
                                    body,
                                    None,
                                    None,
                                    overrides,
                                    dependency_overrides_provider,
                                    async_exit_stack,
                                    function_astack,
                                    embed_body_fields,
                                    None,
                                    False,
                                    True,
                                )
                            else:
                                solved_result = await _execute_compiled_plan(
                                    cached_plan,
                                    dependant,
                                    request,
                                    body,
                                    None,
                                    None,
                                    overrides,
                                    dependency_overrides_provider,
                                    async_exit_stack,
                                    function_astack,
                                    embed_body_fields,
                                    None,
                                    False,
                                )
                    else:
                        solved_result = await solve_dependencies(
                            request=request,
                            dependant=dependant,
                            body=body,
                            dependency_overrides_provider=dependency_overrides_provider,
                            async_exit_stack=async_exit_stack,
                            embed_body_fields=embed_body_fields,
                        )
            else:
                solved_result = await solve_dependencies(
                    request=request,
                    dependant=dependant,
                    body=body,
                    dependency_overrides_provider=dependency_overrides_provider,
                    async_exit_stack=async_exit_stack,
                    embed_body_fields=embed_body_fields,
                )
        else:
            solved_result = await solve_dependencies(
                request=request,
                dependant=dependant,
                body=body,
                dependency_overrides_provider=dependency_overrides_provider,
                async_exit_stack=async_exit_stack,
                embed_body_fields=embed_body_fields,
            )
        if pos_or_solved is not None:
            if isinstance(pos_or_solved, tuple):
                solved_pos_args, _, solved_bg, dep_response = pos_or_solved
            else:
                solved_result = pos_or_solved
        if solved_result is not None:
            solved_values = solved_result.values
            errors = solved_result.errors
            solved_bg = solved_result.background_tasks
            dep_response = solved_result._response
        assert dependant.call  # For types
        if not errors:
            if is_sse_stream:
                # Generator endpoint: stream as Server-Sent Events
                if sync_stream_needs_threadpool_call:
                    sse_gen = await run_in_threadpool(
                        _invoke_with_kwargs, dependant.call, solved_values
                    )
                else:
                    sse_gen = dependant.call(**solved_values)

                def _serialize_sse_item(item: Any) -> bytes:
                    if isinstance(item, ServerSentEvent):
                        # User controls the event structure.
                        # Serialize the data payload if present.
                        # For ServerSentEvent items we skip stream_item_field
                        # validation (the user may mix types intentionally).
                        raw_data = item.raw_data
                        data = item.data
                        event = item.event
                        event_id = item.id
                        retry = item.retry
                        comment = item.comment
                        if raw_data is not None:
                            data_str: str | None = raw_data
                        elif data is not None:
                            if (
                                _CAN_FAST_BASE_MODEL_DUMP_JSON
                                and _CAN_FAST_FORMAT_SSE_EVENT
                                and format_sse_event is _DEFAULT_FORMAT_SSE_EVENT
                                and comment is None
                                and retry is None
                                and isinstance(data, BaseModel)
                                and BaseModel.model_dump_json
                                is _DEFAULT_BASE_MODEL_DUMP_JSON
                                and type(data).model_dump_json
                                is _DEFAULT_BASE_MODEL_DUMP_JSON
                                and "model_dump_json" not in data.__dict__
                            ):
                                data_bytes = data.__pydantic_serializer__.to_json(data)
                                if b"\n" not in data_bytes and b"\r" not in data_bytes:
                                    if event is None:
                                        if event_id is None:
                                            return b"data: " + data_bytes + b"\n\n"
                                        if (
                                            type(event_id) is str
                                            and "\r" not in event_id
                                            and "\n" not in event_id
                                            and "\0" not in event_id
                                        ):
                                            return (
                                                b"data: "
                                                + data_bytes
                                                + b"\nid: "
                                                + event_id.encode("utf-8")
                                                + b"\n\n"
                                            )
                                    elif (
                                        type(event) is str
                                        and "\r" not in event
                                        and "\n" not in event
                                        and "\0" not in event
                                    ):
                                        if event_id is None:
                                            return (
                                                b"event: "
                                                + event.encode("utf-8")
                                                + b"\ndata: "
                                                + data_bytes
                                                + b"\n\n"
                                            )
                                        if (
                                            type(event_id) is str
                                            and "\r" not in event_id
                                            and "\n" not in event_id
                                            and "\0" not in event_id
                                        ):
                                            return (
                                                b"event: "
                                                + event.encode("utf-8")
                                                + b"\ndata: "
                                                + data_bytes
                                                + b"\nid: "
                                                + event_id.encode("utf-8")
                                                + b"\n\n"
                                            )
                                return format_sse_event(
                                    data_str=data_bytes.decode("utf-8"),
                                    event=event,
                                    id=event_id,
                                    retry=retry,
                                    comment=comment,
                                )
                            if hasattr(data, "model_dump_json"):
                                data_str = data.model_dump_json()
                            else:
                                data_str = _dumps_json_str(jsonable_encoder(data))
                        else:
                            data_str = None
                        return format_sse_event(
                            data_str=data_str,
                            event=event,
                            id=event_id,
                            retry=retry,
                            comment=comment,
                        )
                    else:
                        # Plain object: validate + serialize via
                        # stream_item_field (if set) and wrap in data field
                        data_bytes = _serialize_stream_data_item(
                            item,
                            request,
                            stream_item_field,
                            dependant,
                            response_model_include,
                            response_model_exclude,
                            response_model_by_alias,
                            response_model_exclude_unset,
                            response_model_exclude_defaults,
                            response_model_exclude_none,
                        )
                        if (
                            _CAN_FAST_FORMAT_SSE_EVENT
                            and format_sse_event is _DEFAULT_FORMAT_SSE_EVENT
                            and b"\n" not in data_bytes
                            and b"\r" not in data_bytes
                        ):
                            return b"data: " + data_bytes + b"\n\n"
                        return format_sse_event(data_str=data_bytes.decode("utf-8"))

                sync_sse_guard: _SyncGeneratorStreamGuard | None = None
                sse_aiter: AsyncIterator[Any] | None = None
                sse_asyncio_loop: asyncio.AbstractEventLoop | None = None
                sse_unscoped_host: (
                    tuple[asyncio.AbstractEventLoop, asyncio.Task[Any]] | None
                ) = None
                sync_sse_bridge_loop: asyncio.AbstractEventLoop | None = None
                if is_async_gen:
                    if anyio.create_task_group is _DEFAULT_ANYIO_CREATE_TASK_GROUP:
                        sse_unscoped_host = _get_fast_asyncio_unscoped_host(
                            request.scope, async_exit_stack
                        )
                    if sse_unscoped_host is None:
                        try:
                            sse_asyncio_loop = asyncio.get_running_loop()
                        except RuntimeError:
                            sse_asyncio_loop = None
                else:
                    sync_sse_bridge_loop = _get_sync_bridge_loop()
                    if sync_sse_bridge_loop is None:
                        sync_sse_guard = _SyncGeneratorStreamGuard(
                            sse_gen, transform=_serialize_sse_item
                        )

                if sync_sse_bridge_loop is not None:
                    sync_sse_bridge = _SyncStreamAsyncBridge(
                        sse_gen,
                        loop=sync_sse_bridge_loop,
                        transform=_serialize_sse_item,
                        keepalive=True,
                    )
                    async_exit_stack.push_async_callback(sync_sse_bridge.aclose)
                    sse_stream_content: AsyncIterator[bytes] | Iterator[bytes] = (
                        sync_sse_bridge
                    )
                elif sse_unscoped_host is not None:
                    sse_producer = _AsyncSSEProducer(
                        sse_gen,
                        loop=sse_unscoped_host[0],
                        host_task=sse_unscoped_host[1],
                        transform=_serialize_sse_item,
                    )
                    async_exit_stack.push_async_exit(sse_producer.__aexit__)
                    sse_stream_content = sse_producer._channel
                elif sse_asyncio_loop is not None:

                    @asynccontextmanager
                    async def _asyncio_sse_producer_cm() -> AsyncIterator[
                        _AsyncSSEChannel
                    ]:
                        channel = _AsyncSSEChannel(sse_asyncio_loop)
                        closing = False
                        cleanup_done = False

                        async def _cleanup_sse() -> None:
                            nonlocal cleanup_done
                            if cleanup_done:
                                return
                            cleanup_done = True
                            with anyio.CancelScope(shield=True):
                                await _close_async_iterable(sse_aiter, sse_gen)

                        async def _producer() -> None:
                            nonlocal closing, sse_aiter
                            await checkpoint_if_cancelled()
                            if closing:
                                return
                            aiter: AsyncIterator[Any] = sse_gen.__aiter__()
                            sse_aiter = aiter
                            runner_finishing = False

                            async def _run_async_sse() -> None:
                                nonlocal runner_finishing
                                try:
                                    async for raw_item in aiter:
                                        if closing:
                                            break
                                        if not await channel.send(
                                            _serialize_sse_item(raw_item)
                                        ):
                                            break
                                finally:
                                    runner_finishing = True
                                    channel.close_send()
                                    await _cleanup_sse()

                            runner_task = sse_asyncio_loop.create_task(_run_async_sse())
                            try:
                                await asyncio.shield(runner_task)
                            finally:
                                if not runner_task.done():
                                    closing = True
                                    channel.close_receive()
                                    with anyio.CancelScope(shield=True):
                                        if not runner_finishing:
                                            runner_task.cancel()
                                        try:
                                            await asyncio.shield(runner_task)
                                        except asyncio.CancelledError:
                                            if (
                                                not runner_task.done()
                                                or not runner_task.cancelled()
                                            ):
                                                raise
                                elif not runner_task.cancelled():
                                    runner_task.exception()

                        try:
                            host_exc: BaseException | None = None
                            async with anyio.create_task_group() as tg:
                                tg.start_soon(_producer)
                                try:
                                    yield channel
                                except BaseException as exc:
                                    host_exc = exc
                                finally:
                                    closing = True
                                    channel.close_receive()
                                    tg.cancel_scope.cancel()
                            if host_exc is not None:
                                raise host_exc
                        finally:
                            closing = True
                            channel.close_receive()
                            channel.close_send()
                            if not cleanup_done:
                                await _cleanup_sse()

                    sse_stream_content = await async_exit_stack.enter_async_context(
                        _asyncio_sse_producer_cm()
                    )
                else:

                    @asynccontextmanager
                    async def _sse_producer_cm() -> AsyncIterator[
                        MemoryObjectReceiveStream[bytes]
                    ]:
                        # Use a memory stream to decouple generator iteration
                        # from the keepalive timer. A producer task pulls items
                        # from the generator independently, so
                        # `anyio.fail_after` never wraps the generator's
                        # `__anext__` directly - avoiding CancelledError that
                        # would finalize the generator and also working for sync
                        # generators running in a thread pool.
                        #
                        # This context manager is entered on the request-scoped
                        # AsyncExitStack so its __aexit__ (which cancels the
                        # task group) is called by the exit stack after the
                        # streaming response completes — not by async generator
                        # finalization via GeneratorExit.
                        # Ref: https://peps.python.org/pep-0789/
                        send_stream, receive_stream = anyio.create_memory_object_stream[
                            bytes
                        ](max_buffer_size=1)
                        closing = False
                        cleanup_done = False
                        sync_producer_task: asyncio.Task[Any] | None = None
                        sync_producer_finishing = False

                        async def _cleanup_sse() -> None:
                            nonlocal cleanup_done
                            if cleanup_done:
                                return
                            cleanup_done = True
                            with anyio.CancelScope(shield=True):
                                if is_async_gen:
                                    await _close_async_iterable(sse_aiter, sse_gen)
                                elif sync_sse_guard is not None:
                                    await sync_sse_guard.aclose()

                        async def _producer() -> None:
                            nonlocal closing, sse_aiter
                            nonlocal sync_producer_task, sync_producer_finishing
                            await checkpoint_if_cancelled()
                            if closing:
                                return
                            if is_async_gen:
                                aiter: AsyncIterator[Any] = sse_gen.__aiter__()
                                sse_aiter = aiter
                                try:
                                    async with send_stream:
                                        async for raw_item in aiter:
                                            if closing:
                                                break
                                            try:
                                                await send_stream.send(
                                                    _serialize_sse_item(raw_item)
                                                )
                                            except (
                                                anyio.BrokenResourceError,
                                                anyio.ClosedResourceError,
                                            ):
                                                break
                                finally:
                                    await _cleanup_sse()
                                return

                            assert sync_sse_guard is not None
                            try:
                                sync_producer_task = asyncio.current_task()
                            except RuntimeError:
                                sync_producer_task = None
                            sync_aiter = iterate_in_threadpool(sync_sse_guard)
                            try:
                                async with send_stream:
                                    async for serialized_item in sync_aiter:
                                        if closing:
                                            break
                                        try:
                                            await send_stream.send(serialized_item)
                                        except (
                                            anyio.BrokenResourceError,
                                            anyio.ClosedResourceError,
                                        ):
                                            break
                            finally:
                                sync_producer_finishing = True
                                with anyio.CancelScope(shield=True):
                                    try:
                                        aclose = getattr(sync_aiter, "aclose", None)
                                        if aclose is not None:
                                            await aclose()
                                    finally:
                                        await _cleanup_sse()

                        try:
                            host_exc: BaseException | None = None
                            async with anyio.create_task_group() as tg:
                                tg.start_soon(_producer)
                                try:
                                    yield receive_stream
                                except BaseException as exc:
                                    host_exc = exc
                                finally:
                                    is_raw_asyncio_cancel = False
                                    if isinstance(host_exc, asyncio.CancelledError):
                                        try:
                                            await checkpoint_if_cancelled()
                                        except asyncio.CancelledError:
                                            pass
                                        else:
                                            is_raw_asyncio_cancel = True
                                    closing = True
                                    receive_stream.close()
                                    tg.cancel_scope.cancel()
                                    if (
                                        is_raw_asyncio_cancel
                                        and sync_producer_task is not None
                                        and not sync_producer_finishing
                                        and not sync_producer_task.done()
                                        and sync_producer_task.cancelling() == 0
                                    ):
                                        sync_producer_task.cancel()
                            if host_exc is not None:
                                raise host_exc
                        finally:
                            closing = True
                            receive_stream.close()
                            send_stream.close()
                            if not cleanup_done:
                                await _cleanup_sse()

                    # Enter the SSE context manager on the request-scoped
                    # exit stack. The stack outlives the streaming response,
                    # so __aexit__ runs via proper structured teardown, not
                    # via GeneratorExit thrown into an async generator.
                    sse_receive_stream = await async_exit_stack.enter_async_context(
                        _sse_producer_cm()
                    )

                    async def _sse_with_keepalive(
                        stream: MemoryObjectReceiveStream[bytes],
                    ) -> AsyncIterator[bytes]:
                        while True:
                            try:
                                data = stream.receive_nowait()
                            except anyio.WouldBlock:
                                try:
                                    with anyio.fail_after(_PING_INTERVAL):
                                        data = await stream.receive()
                                except TimeoutError:
                                    yield KEEPALIVE_COMMENT
                                    continue
                                except anyio.EndOfStream:
                                    return
                                except anyio.ClosedResourceError:
                                    await checkpoint_if_cancelled()
                                    return
                                yield data
                            except anyio.EndOfStream:
                                return
                            except anyio.ClosedResourceError:
                                await checkpoint_if_cancelled()
                                return
                            else:
                                # Guarantee a checkpoint so cancellation can be
                                # delivered even when the producer is faster than
                                # the consumer and receive_nowait() never suspends.
                                await checkpoint()
                                yield data

                    sse_stream_content = _sse_with_keepalive(sse_receive_stream)

                response_args: dict[str, Any]
                if solved_result is not None:
                    response_args = _build_response_args(
                        status_code=status_code, solved_result=solved_result
                    )
                else:
                    response_args = (
                        {"background": None, "status_code": status_code}
                        if status_code
                        else {"background": None}
                    )
                response = StreamingResponse(
                    sse_stream_content,
                    media_type="text/event-stream",
                    **response_args,
                )
                response.headers["Cache-Control"] = "no-cache"
                # For Nginx proxies to not buffer server sent events
                response.headers["X-Accel-Buffering"] = "no"
                if dep_response is not None:
                    response.headers.raw.extend(dep_response.headers.raw)
            elif is_json_stream:
                # Generator endpoint: stream as JSONL
                if sync_stream_needs_threadpool_call:
                    jsonl_gen = await run_in_threadpool(
                        _invoke_with_kwargs, dependant.call, solved_values
                    )
                else:
                    jsonl_gen = dependant.call(**solved_values)

                def _serialize_item(item: Any) -> bytes:
                    return (
                        _serialize_stream_data_item(
                            item,
                            request,
                            stream_item_field,
                            dependant,
                            response_model_include,
                            response_model_exclude,
                            response_model_by_alias,
                            response_model_exclude_unset,
                            response_model_exclude_defaults,
                            response_model_exclude_none,
                        )
                        + b"\n"
                    )

                if is_async_gen:
                    jsonl_stream_content: AsyncIterator[bytes] | Iterator[bytes] = (
                        _create_async_stream_content(
                            jsonl_gen,
                            async_exit_stack,
                            transform=_serialize_item,
                        )
                    )
                else:
                    sync_jsonl_loop = _get_sync_bridge_loop(StreamingResponse)
                    if sync_jsonl_loop is not None:
                        sync_jsonl_bridge = _SyncStreamAsyncBridge(
                            jsonl_gen,
                            loop=sync_jsonl_loop,
                            transform=_serialize_item,
                        )
                        async_exit_stack.push_async_callback(sync_jsonl_bridge.aclose)
                        jsonl_stream_content = sync_jsonl_bridge
                    else:
                        sync_jsonl_guard = _SyncGeneratorStreamGuard(
                            jsonl_gen, transform=_serialize_item
                        )
                        async_exit_stack.push_async_callback(sync_jsonl_guard.aclose)
                        jsonl_stream_content = sync_jsonl_guard

                jsonl_response_args: dict[str, Any]
                if solved_result is not None:
                    jsonl_response_args = _build_response_args(
                        status_code=status_code, solved_result=solved_result
                    )
                else:
                    jsonl_response_args = (
                        {"background": None, "status_code": status_code}
                        if status_code
                        else {"background": None}
                    )
                response = StreamingResponse(
                    jsonl_stream_content,
                    media_type="application/jsonl",
                    **jsonl_response_args,
                )
                if dep_response is not None:
                    response.headers.raw.extend(dep_response.headers.raw)
            elif is_async_gen or is_gen:
                # Raw streaming with explicit response_class (e.g. StreamingResponse)
                if sync_stream_needs_threadpool_call:
                    raw_gen = await run_in_threadpool(
                        _invoke_with_kwargs, dependant.call, solved_values
                    )
                else:
                    raw_gen = dependant.call(**solved_values)
                raw_stream_content: Any
                if is_async_gen:
                    raw_stream_content = _create_async_stream_content(
                        raw_gen, async_exit_stack
                    )
                else:
                    sync_raw_loop = _get_sync_bridge_loop(actual_response_class)
                    if sync_raw_loop is not None:
                        sync_raw_bridge = _SyncStreamAsyncBridge(
                            raw_gen,
                            loop=sync_raw_loop,
                        )
                        async_exit_stack.push_async_callback(sync_raw_bridge.aclose)
                        raw_stream_content = sync_raw_bridge
                    else:
                        sync_raw_guard = _SyncGeneratorStreamGuard(raw_gen)
                        async_exit_stack.push_async_callback(sync_raw_guard.aclose)
                        raw_stream_content = sync_raw_guard
                raw_response_args: dict[str, Any]
                if solved_result is not None:
                    raw_response_args = _build_response_args(
                        status_code=status_code, solved_result=solved_result
                    )
                else:
                    raw_response_args = (
                        {"background": None, "status_code": status_code}
                        if status_code
                        else {"background": None}
                    )
                response = actual_response_class(
                    content=raw_stream_content, **raw_response_args
                )
                if dep_response is not None:
                    response.headers.raw.extend(dep_response.headers.raw)
            else:
                if (
                    solved_pos_args is not None
                    and root_pos_call_fn is not None
                    and not _telemetry_api._active_telemetry_count
                    and run_endpoint_function is _DEFAULT_RUN_ENDPOINT_FUNCTION
                    and root_pos_call_fn is dependant.call
                    and root_pos_call_fn.__code__ is root_pos_expected_code
                ):
                    n_rpa = len(solved_pos_args)
                    if n_rpa == 2:
                        raw_response = await root_pos_call_fn(
                            solved_pos_args[0], solved_pos_args[1]
                        )
                    elif n_rpa == 3:
                        raw_response = await root_pos_call_fn(
                            solved_pos_args[0],
                            solved_pos_args[1],
                            solved_pos_args[2],
                        )
                    elif n_rpa == 1:
                        raw_response = await root_pos_call_fn(solved_pos_args[0])
                    elif n_rpa == 4:
                        raw_response = await root_pos_call_fn(
                            solved_pos_args[0],
                            solved_pos_args[1],
                            solved_pos_args[2],
                            solved_pos_args[3],
                        )
                    elif n_rpa == 0:
                        raw_response = await root_pos_call_fn()
                    else:
                        raw_response = await root_pos_call_fn(*solved_pos_args)
                else:
                    if (
                        solved_pos_args is not None
                        and root_pos_expected_code is not None
                    ):
                        solved_values = dict(
                            zip(
                                root_pos_expected_code.co_varnames[
                                    : len(solved_pos_args)
                                ],
                                solved_pos_args,
                                strict=True,
                            )
                        )
                    if (
                        is_coroutine
                        and not _telemetry_api._active_telemetry_count
                        and run_endpoint_function is _DEFAULT_RUN_ENDPOINT_FUNCTION
                    ):
                        raw_response = (
                            await dependant.call(**solved_values)
                            if solved_values
                            else await dependant.call()
                        )
                    else:
                        raw_response = await run_endpoint_function(
                            dependant=dependant,
                            values=solved_values,
                            is_coroutine=is_coroutine,
                        )
                if isinstance(raw_response, Response):
                    if raw_response.background is None:
                        raw_response.background = solved_bg
                    response = raw_response
                else:
                    dep_raw_headers: list[tuple[bytes, bytes]] | None = None
                    dep_fast_status: int = (
                        default_status_code if default_status_code is not None else 200
                    )
                    dep_sc_snap: Any = None
                    dep_headers_obj_snap: Any = None
                    if dep_response is None:
                        dep_fast_ok = skip_static_body_allowed_check
                    else:
                        dep_dict = dep_response.__dict__
                        dep_sc = dep_response.status_code
                        dep_sc_snap = dep_sc
                        eff_sc = (
                            dep_sc
                            if dep_sc
                            else (
                                default_status_code
                                if default_status_code
                                else (dep_sc if dep_sc is not None else 200)
                            )
                        )
                        if (
                            type(dep_response) is _DEFAULT_STARLETTE_RESPONSE
                            and "headers" not in dep_dict
                            and type(eff_sc) is int
                            and eff_sc >= 200
                            and eff_sc not in (204, 205, 304)
                        ):
                            dep_headers_obj = dep_dict.get("_headers")
                            dep_headers_obj_snap = dep_headers_obj
                            if dep_headers_obj is None:
                                raw_h_candidate: Any = dep_response.raw_headers
                            elif type(dep_headers_obj) is MutableHeaders:
                                raw_h_candidate = dep_headers_obj._list
                            else:
                                raw_h_candidate = None
                            if type(raw_h_candidate) is list:
                                dep_fast_ok = True
                                dep_fast_status = eff_sc
                                dep_raw_headers = raw_h_candidate
                            else:
                                dep_fast_ok = False
                        else:
                            dep_fast_ok = False
                    fast_json_bytes: bytes | None = None
                    can_fast_unannotated = (
                        response_field is None
                        and is_coroutine
                        and dep_fast_ok
                        and _CAN_FAST_UNANNOTATED_JSON_RESPONSE
                        and serialize_response is _DEFAULT_SERIALIZE_RESPONSE
                        and jsonable_encoder is _DEFAULT_JSONABLE_ENCODER
                        and actual_response_class is _DEFAULT_JSON_RESPONSE
                        and JSONResponse is _DEFAULT_JSON_RESPONSE
                        and JSONResponse.__new__ is object.__new__
                        and Response.__init__ is _DEFAULT_RESPONSE_INIT
                        and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
                        and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
                        and JSONResponse.init_headers
                        is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                        and JSONResponse.media_type == "application/json"
                        and JSONResponse.charset == "utf-8"
                        and _STARLETTE_RESPONSES_NS.get("json") is json
                        and json.dumps is _DEFAULT_JSON_DUMPS
                        and json.JSONEncoder is _DEFAULT_JSON_ENCODER
                        and json.JSONEncoder.__new__ is object.__new__
                        and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
                        and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
                        and json.JSONEncoder.iterencode
                        is _DEFAULT_JSON_ENCODER_ITERENCODE
                        and json.JSONEncoder.default
                        is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
                        and _JSON_ENCODER_NS.get("c_make_encoder")
                        is _DEFAULT_C_MAKE_ENCODER
                        and _JSON_ENCODER_NS.get("encode_basestring")
                        is _DEFAULT_ENCODE_BASESTRING
                    )
                    if _telemetry_api._active_telemetry_count:
                        with _operation(name="serialization", function=dependant.call):
                            if can_fast_unannotated:
                                fast_json_bytes = _try_serialize_unannotated_json_bytes(
                                    raw_response
                                )
                            if fast_json_bytes is None:
                                try:
                                    if (
                                        is_coroutine
                                        and serialize_response
                                        is _DEFAULT_SERIALIZE_RESPONSE
                                    ):
                                        if response_field is not None:
                                            content = _validate_and_serialize_response(
                                                field=response_field,
                                                response_content=raw_response,
                                                include=response_model_include,
                                                exclude=response_model_exclude,
                                                by_alias=response_model_by_alias,
                                                exclude_unset=response_model_exclude_unset,
                                                exclude_defaults=response_model_exclude_defaults,
                                                exclude_none=response_model_exclude_none,
                                                endpoint_ctx=None,
                                                dump_json=use_dump_json,
                                            )
                                        else:
                                            content = jsonable_encoder(raw_response)
                                    else:
                                        content = await serialize_response(
                                            field=response_field,
                                            response_content=raw_response,
                                            include=response_model_include,
                                            exclude=response_model_exclude,
                                            by_alias=response_model_by_alias,
                                            exclude_unset=response_model_exclude_unset,
                                            exclude_defaults=response_model_exclude_defaults,
                                            exclude_none=response_model_exclude_none,
                                            is_coroutine=is_coroutine,
                                            dump_json=use_dump_json,
                                        )
                                except ResponseValidationError as exc:
                                    if not exc.endpoint_ctx:
                                        raise ResponseValidationError(
                                            errors=exc.errors(),
                                            body=exc.body,
                                            endpoint_ctx=_get_request_endpoint_context(
                                                dependant, request
                                            ),
                                        ) from None
                                    raise
                    else:
                        if can_fast_unannotated:
                            fast_json_bytes = _try_serialize_unannotated_json_bytes(
                                raw_response
                            )
                        if fast_json_bytes is None:
                            try:
                                if (
                                    is_coroutine
                                    and serialize_response
                                    is _DEFAULT_SERIALIZE_RESPONSE
                                ):
                                    if response_field is not None:
                                        if (
                                            use_dump_json
                                            and _CAN_FAST_STREAM_ITEM_FIELD
                                            and type(response_field) is ModelField
                                            and ModelField.validate
                                            is _DEFAULT_MODEL_FIELD_VALIDATE
                                            and ModelField.serialize_json
                                            is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
                                            and "validate"
                                            not in response_field.__dict__
                                            and "serialize_json"
                                            not in response_field.__dict__
                                            and type(response_field._type_adapter)
                                            is TypeAdapter
                                            and TypeAdapter.validate_python
                                            is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                                            and TypeAdapter.dump_json
                                            is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                                            and "validate_python"
                                            not in response_field._type_adapter.__dict__
                                            and "dump_json"
                                            not in response_field._type_adapter.__dict__
                                        ):
                                            ta = response_field._type_adapter
                                            resp_errors: list[dict[str, Any]] | None = (
                                                None
                                            )
                                            try:
                                                validated_resp = (
                                                    ta.validator.validate_python(
                                                        raw_response,
                                                        from_attributes=True,
                                                    )
                                                )
                                            except ValidationError as exc:
                                                resp_errors = (
                                                    _regenerate_error_with_loc(
                                                        errors=exc.errors(
                                                            include_url=False
                                                        ),
                                                        loc_prefix=_RESPONSE_LOC,
                                                    )
                                                )
                                            if resp_errors is not None:
                                                raise ResponseValidationError(
                                                    errors=resp_errors,
                                                    body=raw_response,
                                                    endpoint_ctx=_get_request_endpoint_context(
                                                        dependant, request
                                                    ),
                                                )
                                            content = ta.serializer.to_json(
                                                validated_resp,
                                                include=response_model_include,
                                                exclude=response_model_exclude,
                                                by_alias=response_model_by_alias,
                                                exclude_unset=response_model_exclude_unset,
                                                exclude_defaults=response_model_exclude_defaults,
                                                exclude_none=response_model_exclude_none,
                                            )
                                        else:
                                            content = _validate_and_serialize_response(
                                                field=response_field,
                                                response_content=raw_response,
                                                include=response_model_include,
                                                exclude=response_model_exclude,
                                                by_alias=response_model_by_alias,
                                                exclude_unset=response_model_exclude_unset,
                                                exclude_defaults=response_model_exclude_defaults,
                                                exclude_none=response_model_exclude_none,
                                                endpoint_ctx=None,
                                                dump_json=use_dump_json,
                                            )
                                    else:
                                        content = jsonable_encoder(raw_response)
                                else:
                                    content = await serialize_response(
                                        field=response_field,
                                        response_content=raw_response,
                                        include=response_model_include,
                                        exclude=response_model_exclude,
                                        by_alias=response_model_by_alias,
                                        exclude_unset=response_model_exclude_unset,
                                        exclude_defaults=response_model_exclude_defaults,
                                        exclude_none=response_model_exclude_none,
                                        is_coroutine=is_coroutine,
                                        dump_json=use_dump_json,
                                    )
                            except ResponseValidationError as exc:
                                if not exc.endpoint_ctx:
                                    raise ResponseValidationError(
                                        errors=exc.errors(),
                                        body=exc.body,
                                        endpoint_ctx=_get_request_endpoint_context(
                                            dependant, request
                                        ),
                                    ) from None
                                raise
                    if (
                        fast_json_bytes is None
                        and can_fast_unannotated
                        and _CAN_FAST_C_JSON_HTTP
                        and JSONResponse is _DEFAULT_JSON_RESPONSE
                        and JSONResponse.__new__ is object.__new__
                        and Response.__init__ is _DEFAULT_RESPONSE_INIT
                        and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
                        and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
                        and JSONResponse.init_headers
                        is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                        and JSONResponse.media_type == "application/json"
                        and JSONResponse.charset == "utf-8"
                        and _STARLETTE_RESPONSES_NS.get("json") is json
                        and json.dumps is _DEFAULT_JSON_DUMPS
                        and json.JSONEncoder is _DEFAULT_JSON_ENCODER
                        and json.JSONEncoder.__new__ is object.__new__
                        and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
                        and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
                        and json.JSONEncoder.iterencode
                        is _DEFAULT_JSON_ENCODER_ITERENCODE
                        and json.JSONEncoder.default
                        is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
                        and _JSON_ENCODER_NS.get("c_make_encoder")
                        is _DEFAULT_C_MAKE_ENCODER
                        and _JSON_ENCODER_NS.get("encode_basestring")
                        is _DEFAULT_ENCODE_BASESTRING
                        and (
                            dep_response is None
                            or (
                                dep_response.status_code == dep_sc_snap
                                and type(dep_response.status_code) is type(dep_sc_snap)
                                and "headers" not in dep_response.__dict__
                                and dep_response.__dict__.get("_headers")
                                is dep_headers_obj_snap
                                and (
                                    dep_headers_obj_snap._list is dep_raw_headers
                                    if dep_headers_obj_snap is not None
                                    else dep_response.raw_headers is dep_raw_headers
                                )
                            )
                        )
                    ):
                        fast_json_bytes = _encode_http_json_bytes_with_markers(content)
                    if fast_json_bytes is not None:
                        fast_resp = _DEFAULT_JSON_RESPONSE.__new__(
                            _DEFAULT_JSON_RESPONSE
                        )
                        fast_resp.status_code = dep_fast_status
                        fast_resp.background = solved_bg
                        fast_resp.body = fast_json_bytes
                        n_fjb = len(fast_json_bytes)
                        fast_resp_headers: list[tuple[bytes, bytes]] = [
                            (
                                b"content-length",
                                _CONTENT_LENGTH_BYTES[n_fjb]
                                if n_fjb < 4096
                                else str(n_fjb).encode("latin-1"),
                            ),
                            (b"content-type", b"application/json"),
                        ]
                        if dep_raw_headers:
                            fast_resp_headers.extend(dep_raw_headers)
                        fast_resp.raw_headers = fast_resp_headers
                        response = fast_resp
                    elif (
                        use_dump_json
                        and dep_fast_ok
                        and _CAN_FAST_STARLETTE_RESPONSE
                        and Response is _DEFAULT_STARLETTE_RESPONSE
                        and Response.__new__ is object.__new__
                        and Response.__init__ is _DEFAULT_RESPONSE_INIT
                        and Response.render is _DEFAULT_STARLETTE_RESPONSE_RENDER
                        and Response.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                        and type(content) is bytes
                    ):
                        fast_plain = _DEFAULT_STARLETTE_RESPONSE.__new__(
                            _DEFAULT_STARLETTE_RESPONSE
                        )
                        fast_plain.status_code = dep_fast_status
                        fast_plain.media_type = "application/json"
                        fast_plain.background = solved_bg
                        fast_plain.body = content
                        n_cb = len(content)
                        fast_plain_headers: list[tuple[bytes, bytes]] = [
                            (
                                b"content-length",
                                _CONTENT_LENGTH_BYTES[n_cb]
                                if n_cb < 4096
                                else str(n_cb).encode("latin-1"),
                            ),
                            (b"content-type", b"application/json"),
                        ]
                        if dep_raw_headers:
                            fast_plain_headers.extend(dep_raw_headers)
                        fast_plain.raw_headers = fast_plain_headers
                        response = fast_plain
                    elif dep_response is None:
                        if use_dump_json:
                            if default_status_code is not None:
                                response = Response(
                                    content=content,
                                    media_type="application/json",
                                    status_code=default_status_code,
                                    background=solved_bg,
                                )
                            else:
                                response = Response(
                                    content=content,
                                    media_type="application/json",
                                    background=solved_bg,
                                )
                        else:
                            if default_status_code is not None:
                                response = actual_response_class(
                                    content,
                                    status_code=default_status_code,
                                    background=solved_bg,
                                )
                            else:
                                response = actual_response_class(
                                    content,
                                    background=solved_bg,
                                )
                        if (
                            not skip_static_body_allowed_check
                            and not is_body_allowed_for_status_code(
                                response.status_code
                            )
                        ):
                            response.body = b""
                    else:
                        response_args = _build_response_args_from_parts(
                            status_code=status_code,
                            background_tasks=solved_bg,
                            dep_response=dep_response,
                        )
                        if use_dump_json:
                            response = Response(
                                content=content,
                                media_type="application/json",
                                **response_args,
                            )
                        else:
                            response = actual_response_class(content, **response_args)
                        if not is_body_allowed_for_status_code(response.status_code):
                            response.body = b""
                        response.headers.raw.extend(dep_response.headers.raw)
        if errors:
            validation_error = RequestValidationError(
                errors,
                body=None if body is Undefined else body,
                endpoint_ctx=_get_request_endpoint_context(dependant, request),
            )
            _validation_failed(validation_error)
            raise validation_error

        # Return response
        assert response
        return response

    return app


def get_websocket_app(
    dependant: Dependant,
    dependency_overrides_provider: Any | None = None,
    embed_body_fields: bool = False,
) -> Callable[[WebSocket], Coroutine[Any, Any, Any]]:
    async def app(websocket: WebSocket) -> None:
        if _telemetry_api._active_telemetry_count:
            telemetry_data = get_telemetry_data()
            if telemetry_data is not None:
                telemetry_data.websocket = websocket
        else:
            telemetry_data = None
        async_exit_stack = websocket.scope.get("fastapi_inner_astack")
        assert isinstance(async_exit_stack, AsyncExitStack), (
            "fastapi_inner_astack not found in request scope"
        )
        ws_values: dict[str, Any] = {}
        ws_errors: list[Any] = []
        ws_bg: Any = None
        solved_result: SolvedDependency | None = None
        if _telemetry_api._active_telemetry_count:
            with _operation(name="dependencies", function=dependant.call):
                solved_result = await solve_dependencies(
                    request=websocket,
                    dependant=dependant,
                    dependency_overrides_provider=dependency_overrides_provider,
                    async_exit_stack=async_exit_stack,
                    embed_body_fields=embed_body_fields,
                )
                if telemetry_data is not None:
                    telemetry_data.values = solved_result.values
                    telemetry_data.errors = solved_result.errors
        elif solve_dependencies is _DEFAULT_SOLVE_DEPENDENCIES:
            root_rt = dependant._runtime_cache
            if (
                root_rt is not None
                and type(cached_plan := root_rt.solve_plan) is _CompiledSolvePlan
                and cached_plan.plan_version == _dep_models._DEPENDANT_PLAN_VERSION
                and (not cached_plan.untracked_lists or _plan_is_valid(cached_plan))
            ):
                function_astack = websocket.scope.get("fastapi_function_astack")
                assert isinstance(function_astack, AsyncExitStack), (
                    "fastapi_function_astack not found in request scope"
                )
                if not cached_plan.is_empty:
                    overrides = (
                        dependency_overrides_provider.dependency_overrides
                        if dependency_overrides_provider and cached_plan.steps
                        else None
                    )
                    if overrides is None or (type(overrides) is dict and not overrides):
                        if cached_plan.is_sync_only:
                            solved_result = _execute_compiled_plan_sync(
                                plan=cached_plan,
                                request=websocket,
                                body=Undefined,
                                background_tasks=None,
                                response=None,
                                overrides=overrides,
                                dependency_overrides_provider=dependency_overrides_provider,
                                embed_body_fields=embed_body_fields,
                                need_dependency_cache=False,
                            )
                            if solved_result is None:
                                overrides = (
                                    dependency_overrides_provider.dependency_overrides
                                    if dependency_overrides_provider
                                    and cached_plan.steps
                                    else None
                                )
                                if (
                                    (
                                        overrides is None
                                        or (type(overrides) is dict and not overrides)
                                    )
                                    and cached_plan.plan_version
                                    == _dep_models._DEPENDANT_PLAN_VERSION
                                    and (
                                        not cached_plan.untracked_lists
                                        or _plan_is_valid(cached_plan)
                                    )
                                ):
                                    solved_result = await _execute_compiled_plan(
                                        plan=cached_plan,
                                        dependant=dependant,
                                        request=websocket,
                                        body=Undefined,
                                        background_tasks=None,
                                        response=None,
                                        overrides=overrides,
                                        dependency_overrides_provider=dependency_overrides_provider,
                                        request_astack=async_exit_stack,
                                        function_astack=function_astack,
                                        embed_body_fields=embed_body_fields,
                                        uses_scopes_cache=None,
                                        need_dependency_cache=False,
                                    )
                                else:
                                    solved_result = await solve_dependencies(
                                        request=websocket,
                                        dependant=dependant,
                                        dependency_overrides_provider=dependency_overrides_provider,
                                        async_exit_stack=async_exit_stack,
                                        embed_body_fields=embed_body_fields,
                                    )
                        else:
                            solved_result = await _execute_compiled_plan(
                                plan=cached_plan,
                                dependant=dependant,
                                request=websocket,
                                body=Undefined,
                                background_tasks=None,
                                response=None,
                                overrides=overrides,
                                dependency_overrides_provider=dependency_overrides_provider,
                                request_astack=async_exit_stack,
                                function_astack=function_astack,
                                embed_body_fields=embed_body_fields,
                                uses_scopes_cache=None,
                                need_dependency_cache=False,
                            )
                    else:
                        solved_result = await solve_dependencies(
                            request=websocket,
                            dependant=dependant,
                            dependency_overrides_provider=dependency_overrides_provider,
                            async_exit_stack=async_exit_stack,
                            embed_body_fields=embed_body_fields,
                        )
            else:
                solved_result = await solve_dependencies(
                    request=websocket,
                    dependant=dependant,
                    dependency_overrides_provider=dependency_overrides_provider,
                    async_exit_stack=async_exit_stack,
                    embed_body_fields=embed_body_fields,
                )
        else:
            solved_result = await solve_dependencies(
                request=websocket,
                dependant=dependant,
                dependency_overrides_provider=dependency_overrides_provider,
                async_exit_stack=async_exit_stack,
                embed_body_fields=embed_body_fields,
            )
        if solved_result is not None:
            ws_values = solved_result.values
            ws_errors = solved_result.errors
            ws_bg = solved_result.background_tasks
        if ws_errors:
            validation_error = WebSocketRequestValidationError(
                ws_errors,
                endpoint_ctx=_get_websocket_endpoint_context(dependant, websocket),
            )
            _validation_failed(validation_error)
            raise validation_error
        assert dependant.call is not None, "dependant.call must be a function"
        if _telemetry_api._active_telemetry_count:
            with _operation(name="endpoint", function=dependant.call):
                await dependant.call(**ws_values)
        else:
            await dependant.call(**ws_values)
        if ws_bg is not None:
            function_stack = websocket.scope.get("fastapi_function_astack")
            if isinstance(function_stack, AsyncExitStack):
                await function_stack.aclose()
            if ws_bg.tasks:
                await ws_bg()

    return app


class APIWebSocketRoute(routing.WebSocketRoute):
    def __init__(
        self,
        path: str,
        endpoint: Callable[..., Any],
        *,
        name: str | None = None,
        dependencies: Sequence[params.Depends] | None = None,
        dependency_overrides_provider: Any | None = None,
    ) -> None:
        self.path = path
        self.endpoint = endpoint
        self.name = get_name(endpoint) if name is None else name
        self.dependencies = list(dependencies or [])
        self.path_regex, self.path_format, self.param_convertors = compile_path(path)
        (
            self.dependant,
            _,
            self._embed_body_fields,
        ) = _build_dependant_with_parameterless_dependencies(
            path=self.path_format,
            call=self.endpoint,
            dependencies=self.dependencies,
        )
        self.app = websocket_session(
            get_websocket_app(
                dependant=self.dependant,
                dependency_overrides_provider=dependency_overrides_provider,
                embed_body_fields=self._embed_body_fields,
            )
        )

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        match, child_scope = super().matches(scope)
        if match != Match.NONE:
            child_scope["route"] = self
        return match, child_scope

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if name == "matches":
            _mark_route_mutated()

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name == "matches":
            _mark_route_mutated()


_DEFAULT_API_WEBSOCKET_ROUTE_MATCHES = APIWebSocketRoute.matches
_DEFAULT_STARLETTE_WEBSOCKET_ROUTE_MATCHES = routing.WebSocketRoute.matches


_FASTAPI_SCOPE_KEY = "fastapi"
_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY = "effective_route_context"
_FASTAPI_FORM_LIMITS_KEY = "form_limits"
_FASTAPI_FRONTEND_PATH_KEY = "frontend_path"
_FASTAPI_FRONTEND_SPECIFICITY_KEY = "frontend_specificity"
_FASTAPI_INCLUDED_ROUTER_KEY = "included_router"
_FASTAPI_MATCH_PLAN_KEY = "_match_plan"
_effective_route_context_var: ContextVar[Any | None] = ContextVar(
    "fastapi_effective_route_context", default=None
)
_global_routes_version: int = 0
_route_mutation_version: int = 0
_routes_version_lock = threading.Lock()
_ROUTE_DISPATCH_MUTATION_ATTRS = frozenset(
    {"path_regex", "matches", "path", "param_convertors", "methods"}
)
_ROUTER_DISPATCH_MUTATION_ATTRS = frozenset(
    {
        "matches",
        "handle",
        "_get_routes_version",
        "form_limits",
        "include_context",
        "original_router",
    }
)
_ROUTER_ALWAYS_MARK_ATTRS = frozenset({"matches", "handle", "_get_routes_version"})


def _mark_route_mutated() -> None:
    global _global_routes_version, _route_mutation_version
    with _routes_version_lock:
        _route_mutation_version += 1
        _global_routes_version += 1


def _frontend_dependency_endpoint() -> None:
    pass  # pragma: no cover


def _build_dependant_with_parameterless_dependencies(
    *,
    path: str,
    call: Callable[..., Any],
    dependencies: Sequence[params.Depends],
    _out_return_annotation: list[Any] | None = None,
) -> tuple[Dependant, list[ModelField], bool]:
    build_cache = (
        _DependantBuildCache(get_path_param_names(path) if "{" in path else set())
        if dependencies
        else None
    )
    dependant = get_dependant(
        path=path,
        call=call,
        scope="function",
        _build_cache=build_cache,
        _out_return_annotation=_out_return_annotation,
    )
    for depends in dependencies[::-1]:
        dependant.dependencies.insert(
            0,
            get_parameterless_sub_dependant(
                depends=depends,
                path=path,
                _build_cache=build_cache,
            ),
        )
    body_params = _get_flat_body_params(dependant)
    embed_body_fields = _should_embed_body_fields(body_params)
    return dependant, body_params, embed_body_fields


class _RouteWithPath(Protocol):
    path: str


def _get_fastapi_scope(scope: Scope) -> dict[str, Any]:
    fastapi_scope = scope.setdefault(_FASTAPI_SCOPE_KEY, {})
    assert isinstance(fastapi_scope, dict)
    return fastapi_scope


def _resolve_form_limits(
    fastapi_scope: dict[str, Any], overrides: _FormLimits | None
) -> _FormLimits:
    inherited: _FormLimits = fastapi_scope.get(_FASTAPI_FORM_LIMITS_KEY, {})
    return {**inherited, **overrides} if overrides else inherited


def _apply_router_form_limits(scope: Scope, limits: _FormLimits) -> None:
    if limits and scope["type"] == "http":
        fastapi_scope = _get_fastapi_scope(scope)
        fastapi_scope[_FASTAPI_FORM_LIMITS_KEY] = _resolve_form_limits(
            fastapi_scope, limits
        )


def _update_scope(scope: Scope, child_scope: Scope) -> None:
    if _FASTAPI_SCOPE_KEY in child_scope:
        child_scope = dict(child_scope)
        fastapi_child_scope = child_scope.pop(_FASTAPI_SCOPE_KEY)
        if isinstance(fastapi_child_scope, dict):
            _get_fastapi_scope(scope).update(fastapi_child_scope)
    scope.update(child_scope)


def _get_scope_effective_route_context(scope: Scope) -> Any | None:
    fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY)
    if isinstance(fastapi_scope, dict):
        return fastapi_scope.get(_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY)
    return None


def _get_scope_included_router(scope: Scope) -> Any | None:
    return scope.get(_FASTAPI_SCOPE_KEY, {}).get(_FASTAPI_INCLUDED_ROUTER_KEY)


def _frontend_scope_specificity(scope: Scope) -> int | None:
    specificity = scope.get(_FASTAPI_SCOPE_KEY, {}).get(
        _FASTAPI_FRONTEND_SPECIFICITY_KEY
    )
    if isinstance(specificity, int):
        return specificity
    return None


def _restore_fastapi_scope_key(scope: Scope, key: str, previous: Any) -> None:
    fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY)
    if not isinstance(fastapi_scope, dict):
        return
    if previous is _SCOPE_MISSING:
        fastapi_scope.pop(key, None)
    else:
        fastapi_scope[key] = previous


class _APIRouteLike(Protocol):
    path: str
    endpoint: Callable[..., Any]
    stream_item_type: Any | None
    response_model: Any
    summary: str | None
    response_description: str
    deprecated: bool | None
    operation_id: str | None
    response_model_include: IncEx | None
    response_model_exclude: IncEx | None
    response_model_by_alias: bool
    response_model_exclude_unset: bool
    response_model_exclude_defaults: bool
    response_model_exclude_none: bool
    include_in_schema: bool
    response_class: type[Response] | DefaultPlaceholder
    dependency_overrides_provider: Any | None
    callbacks: list[BaseRoute] | None
    openapi_extra: dict[str, Any] | None
    generate_unique_id_function: Callable[[Any], str] | DefaultPlaceholder
    strict_content_type: bool | DefaultPlaceholder
    max_body_size: int | None
    tags: list[str | Enum]
    responses: dict[int | str, dict[str, Any]]
    name: str
    path_regex: Any
    path_format: str
    param_convertors: dict[str, Any]
    methods: set[str]
    unique_id: str
    status_code: int | None
    response_field: ModelField | None
    stream_item_field: ModelField | None
    dependencies: list[params.Depends]
    description: str
    response_fields: dict[int | str, ModelField]
    dependant: Dependant
    _embed_body_fields: bool
    _body_field_depends_on_unique_id: bool
    body_field: ModelField | None
    is_sse_stream: bool
    is_json_stream: bool


def _resolve_unique_id(
    route: _APIRouteLike,
    generate_unique_id_function: Callable[[Any], str] | DefaultPlaceholder,
) -> str:
    if isinstance(generate_unique_id_function, DefaultPlaceholder):
        current_generate_unique_id: Callable[[Any], str] = (
            generate_unique_id_function.value
        )
    else:
        current_generate_unique_id = generate_unique_id_function
    return route.operation_id or current_generate_unique_id(route)


def _populate_api_route_state(
    route: _APIRouteLike,
    path: str,
    endpoint: Callable[..., Any],
    *,
    response_model: Any = Default(None),
    status_code: int | None = None,
    tags: list[str | Enum] | None = None,
    dependencies: Sequence[params.Depends] | None = None,
    summary: str | None = None,
    description: str | None = None,
    response_description: str = "Successful Response",
    responses: dict[int | str, dict[str, Any]] | None = None,
    deprecated: bool | None = None,
    name: str | None = None,
    methods: set[str] | list[str] | None = None,
    operation_id: str | None = None,
    response_model_include: IncEx | None = None,
    response_model_exclude: IncEx | None = None,
    response_model_by_alias: bool = True,
    response_model_exclude_unset: bool = False,
    response_model_exclude_defaults: bool = False,
    response_model_exclude_none: bool = False,
    include_in_schema: bool = True,
    response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
    dependency_overrides_provider: Any | None = None,
    callbacks: list[BaseRoute] | None = None,
    openapi_extra: dict[str, Any] | None = None,
    generate_unique_id_function: Callable[[Any], str] | DefaultPlaceholder = Default(
        generate_unique_id
    ),
    strict_content_type: bool | DefaultPlaceholder = Default(True),
    stream_item_type: Any | None = None,
    max_body_size: int | None = None,
) -> None:
    validate_max_body_size(max_body_size)
    route_name = get_name(endpoint) if name is None else name
    path_regex, path_format, param_convertors = compile_path(path)
    if methods is None:
        methods = ["GET"]
    route_methods = {method.upper() for method in methods}
    if isinstance(status_code, IntEnum):
        status_code = int(status_code)
    route_tags = tags or []
    route_responses = responses or {}
    route_dependencies = list(dependencies or [])
    route_description = (
        (description or inspect.cleandoc(endpoint.__doc__ or "")).split("\f")[0].strip()
    )

    route_cls: Any = type(route)
    use_direct_dict = (
        route_cls is APIRoute
        and APIRoute.__setattr__ is _DEFAULT_API_ROUTE_SETATTR
        and "_route_initialized" not in route.__dict__
    )
    if use_direct_dict:
        d = route.__dict__
        d["path"] = path
        d["endpoint"] = endpoint
        d["stream_item_type"] = stream_item_type
        d["summary"] = summary
        d["response_description"] = response_description
        d["deprecated"] = deprecated
        d["operation_id"] = operation_id
        d["response_model_include"] = response_model_include
        d["response_model_exclude"] = response_model_exclude
        d["response_model_by_alias"] = response_model_by_alias
        d["response_model_exclude_unset"] = response_model_exclude_unset
        d["response_model_exclude_defaults"] = response_model_exclude_defaults
        d["response_model_exclude_none"] = response_model_exclude_none
        d["include_in_schema"] = include_in_schema
        d["response_class"] = response_class
        d["dependency_overrides_provider"] = dependency_overrides_provider
        d["callbacks"] = callbacks
        d["openapi_extra"] = openapi_extra
        d["generate_unique_id_function"] = generate_unique_id_function
        d["strict_content_type"] = strict_content_type
        d["max_body_size"] = max_body_size
        d["tags"] = route_tags
        d["responses"] = route_responses
        d["name"] = route_name
        d["path_regex"] = path_regex
        d["path_format"] = path_format
        d["param_convertors"] = param_convertors
        d["methods"] = route_methods
        if isinstance(generate_unique_id_function, DefaultPlaceholder):
            current_generate_unique_id: Callable[[Any], str] = (
                generate_unique_id_function.value
            )
        else:
            current_generate_unique_id = generate_unique_id_function
        unique_id = operation_id or current_generate_unique_id(route)
        d["unique_id"] = unique_id
        d["status_code"] = status_code
        d["dependencies"] = route_dependencies
        d["description"] = route_description
    else:
        route.path = path
        route.endpoint = endpoint
        route.stream_item_type = stream_item_type
        route.summary = summary
        route.response_description = response_description
        route.deprecated = deprecated
        route.operation_id = operation_id
        route.response_model_include = response_model_include
        route.response_model_exclude = response_model_exclude
        route.response_model_by_alias = response_model_by_alias
        route.response_model_exclude_unset = response_model_exclude_unset
        route.response_model_exclude_defaults = response_model_exclude_defaults
        route.response_model_exclude_none = response_model_exclude_none
        route.include_in_schema = include_in_schema
        route.response_class = response_class
        route.dependency_overrides_provider = dependency_overrides_provider
        route.callbacks = callbacks
        route.openapi_extra = openapi_extra
        route.generate_unique_id_function = generate_unique_id_function
        route.strict_content_type = strict_content_type
        route.max_body_size = max_body_size
        route.tags = route_tags
        route.responses = route_responses
        route.name = route_name
        route.path_regex = path_regex
        route.path_format = path_format
        route.param_convertors = param_convertors
        route.methods = route_methods
        if isinstance(generate_unique_id_function, DefaultPlaceholder):
            current_generate_unique_id = generate_unique_id_function.value
        else:
            current_generate_unique_id = generate_unique_id_function
        unique_id = operation_id or current_generate_unique_id(route)
        route.unique_id = unique_id
        route.status_code = status_code
        route.dependencies = route_dependencies
        route.description = route_description

    response_fields: dict[int | str, ModelField] = {}
    if route_responses:
        for additional_status_code, response in route_responses.items():
            assert isinstance(response, dict), "An additional response must be a dict"
            model = response.get("model")
            if model:
                assert is_body_allowed_for_status_code(additional_status_code), (
                    f"Status code {additional_status_code} must not have a response body"
                )
                response_name = f"Response_{additional_status_code}_{unique_id}"
                response_field = create_model_field(
                    name=response_name, type_=model, mode="serialization"
                )
                response_fields[additional_status_code] = response_field

    assert callable(endpoint), "An endpoint must be a callable"
    want_return_annotation = (
        isinstance(response_model, DefaultPlaceholder)
        and get_typed_return_annotation is _DEFAULT_GET_TYPED_RETURN_ANNOTATION
    )
    out_return_annotation: list[Any] | None = [] if want_return_annotation else None
    (
        dependant,
        body_params,
        embed_body_fields,
    ) = _build_dependant_with_parameterless_dependencies(
        path=path_format,
        call=endpoint,
        dependencies=route_dependencies,
        _out_return_annotation=out_return_annotation,
    )
    body_field = _get_body_field(
        body_params=body_params,
        name=unique_id,
        embed_body_fields=embed_body_fields,
    )
    body_field_depends_on_unique_id = body_field is not None and (
        not body_params or body_field is not body_params[0]
    )
    # Detect generator endpoints that should stream as JSONL or SSE
    is_generator = _is_async_gen_callable(dependant.call) or _is_gen_callable(
        dependant.call
    )
    is_sse_stream = is_generator and lenient_issubclass(
        response_class, EventSourceResponse
    )
    is_json_stream = is_generator and isinstance(response_class, DefaultPlaceholder)
    final_stream_item_type = stream_item_type
    if isinstance(response_model, DefaultPlaceholder):
        if (
            out_return_annotation
            and out_return_annotation[0] is not _DEFERRED_RETURN_ANNOTATION
        ):
            return_annotation = out_return_annotation[0]
        else:
            return_annotation = get_typed_return_annotation(endpoint)
        if lenient_issubclass(return_annotation, Response):
            response_model = None
        else:
            stream_item = get_stream_item_type(return_annotation)
            if stream_item is not None and is_generator:
                # Extract item type for JSONL or SSE streaming for
                # generator endpoints when response_class is
                # DefaultPlaceholder (JSONL) or EventSourceResponse (SSE).
                # ServerSentEvent is excluded: it's a transport
                # wrapper, not a data model, so it shouldn't feed
                # into validation or OpenAPI schema generation.
                if (
                    isinstance(response_class, DefaultPlaceholder)
                    or lenient_issubclass(response_class, EventSourceResponse)
                ) and not lenient_issubclass(stream_item, ServerSentEvent):
                    final_stream_item_type = stream_item
                response_model = None
            else:
                response_model = return_annotation
    if response_model:
        assert is_body_allowed_for_status_code(status_code), (
            f"Status code {status_code} must not have a response body"
        )
        response_name = "Response_" + unique_id
        route_response_field: ModelField | None = create_model_field(
            name=response_name,
            type_=response_model,
            mode="serialization",
        )
    else:
        route_response_field = None
    if final_stream_item_type:
        stream_item_name = "StreamItem_" + unique_id
        route_stream_item_field: ModelField | None = create_model_field(
            name=stream_item_name,
            type_=final_stream_item_type,
            mode="serialization",
        )
    else:
        route_stream_item_field = None

    if use_direct_dict:
        d = route.__dict__
        d["response_fields"] = response_fields
        d["dependant"] = dependant
        d["_embed_body_fields"] = embed_body_fields
        d["body_field"] = body_field
        d["_body_field_depends_on_unique_id"] = body_field_depends_on_unique_id
        d["is_sse_stream"] = is_sse_stream
        d["is_json_stream"] = is_json_stream
        d["stream_item_type"] = final_stream_item_type
        d["response_model"] = response_model
        d["response_field"] = route_response_field
        d["stream_item_field"] = route_stream_item_field
    else:
        route.response_fields = response_fields
        route.dependant = dependant
        route._embed_body_fields = embed_body_fields
        route.body_field = body_field
        route._body_field_depends_on_unique_id = body_field_depends_on_unique_id
        route.is_sse_stream = is_sse_stream
        route.is_json_stream = is_json_stream
        route.stream_item_type = final_stream_item_type
        route.response_model = response_model
        route.response_field = route_response_field
        route.stream_item_field = route_stream_item_field


async def _exit_astack_normal_nonempty(
    stack: AsyncExitStack,
    callbacks: Any,
) -> None:
    if (
        type(callbacks) is deque
        and len(callbacks) == 1
        and not callbacks[0][0]
        and type(cb := callbacks[0][1]) is types.MethodType
        and cb.__func__ is _DirectAsyncGenBatch.__aexit__
        and type(batch := cb.__self__) is _DirectAsyncGenBatch
        and _GET_CURRENT_EXCEPTION() is None
    ):
        callbacks.pop()
        batch_exc: BaseException | None = None
        try:
            if batch._entries or not batch._try_exit_empty_scope_sync():
                await batch._aexit_fast_no_exc()
        except BaseException as exc:
            batch_exc = exc
        if batch_exc is not None:
            try:
                if stack.__dict__.get("_exit_callbacks", _SCOPE_MISSING):
                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                        stack,
                        type(batch_exc),
                        batch_exc,
                        batch_exc.__traceback__,
                    ):
                        raise batch_exc
                else:
                    raise batch_exc
            finally:
                batch_exc = None
        elif stack.__dict__.get("_exit_callbacks", _SCOPE_MISSING):
            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(stack, None, None, None)
    else:
        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(stack, None, None, None)


def _create_request_obj(
    scope: Scope,
    receive: Receive,
    send_fn: Send,
    can_fast_create_req: bool,
) -> Request:
    if can_fast_create_req:
        req = _DEFAULT_STARLETTE_REQUEST.__new__(_DEFAULT_STARLETTE_REQUEST)
        req.scope = scope
        req._receive = receive
        req._send = send_fn
        req._stream_consumed = False
        req._is_disconnected = False
        req._form = None
        return req
    return Request(scope, receive, send_fn)


class _FastJsonlItemSerializer:
    __slots__ = (
        "_app",
        "_request",
        "_scope",
        "_receive",
        "_req_send",
        "_can_fast_create_req",
        "_ta",
        "_validator",
        "_validate_python",
        "_serializer",
        "_to_json",
    )

    def __init__(
        self,
        app: "_FusedAPIRouteApp",
        request: Request | None,
        scope: Scope,
        receive: Receive,
        req_send: Send,
        can_fast_create_req: bool,
    ) -> None:
        self._app = app
        self._request = request
        self._scope = scope
        self._receive = receive
        self._req_send = req_send
        self._can_fast_create_req = can_fast_create_req
        stream_item_field = app.stream_item_field
        if (
            stream_item_field is not None
            and _CAN_FAST_STREAM_ITEM_FIELD
            and type(stream_item_field) is ModelField
            and type(ta := stream_item_field._type_adapter) is TypeAdapter
        ):
            self._ta: Any = ta
            validator = ta.validator
            serializer = ta.serializer
            self._validator: Any = validator
            self._validate_python: Any = validator.validate_python
            self._serializer: Any = serializer
            self._to_json: Any = serializer.to_json
        else:
            self._ta = None
            self._validator = None
            self._validate_python = None
            self._serializer = None
            self._to_json = None

    def _get_request(self) -> Request:
        req = self._request
        if req is None:
            can_fast = (
                self._can_fast_create_req
                and Request is _DEFAULT_STARLETTE_REQUEST
                and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
                and _DEFAULT_STARLETTE_REQUEST.__init__
                is _DEFAULT_STARLETTE_REQUEST_INIT
                and _DEFAULT_HTTP_CONNECTION.__init__ is _DEFAULT_HTTP_CONNECTION_INIT
            )
            req = _create_request_obj(
                self._scope,
                self._receive,
                self._req_send,
                can_fast,
            )
            self._request = req
        return req

    def __call__(self, item: Any) -> bytes:
        ta = self._ta
        app = self._app
        if ta is not None:
            sf = app.stream_item_field
            if (
                sf is not None
                and type(sf) is ModelField
                and sf._type_adapter is ta
                and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
                and ModelField.serialize_json is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
                and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                and TypeAdapter.dump_json is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                and "validate" not in sf.__dict__
                and "serialize_json" not in sf.__dict__
                and "validate_python" not in ta.__dict__
                and "dump_json" not in ta.__dict__
                and ta.validator is self._validator
                and ta.serializer is self._serializer
            ):
                stream_errors: list[dict[str, Any]] | None = None
                try:
                    value = self._validate_python(item, from_attributes=True)
                except ValidationError as exc:
                    stream_errors = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=_RESPONSE_LOC,
                    )
                if stream_errors is not None:
                    raise ResponseValidationError(
                        errors=stream_errors,
                        body=item,
                        endpoint_ctx=_get_request_endpoint_context(
                            app.dependant, self._get_request()
                        ),
                    )
                if app.default_stream_ser_flags:
                    data_bytes: bytes = self._to_json(value, by_alias=True)
                else:
                    data_bytes = self._to_json(
                        value,
                        include=app.response_model_include,
                        exclude=app.response_model_exclude,
                        by_alias=app.response_model_by_alias,
                        exclude_unset=app.response_model_exclude_unset,
                        exclude_defaults=app.response_model_exclude_defaults,
                        exclude_none=app.response_model_exclude_none,
                    )
                return data_bytes + b"\n"
        return (
            _serialize_stream_data_item(
                item,
                self._get_request(),
                app.stream_item_field,
                app.dependant,
                app.response_model_include,
                app.response_model_exclude,
                app.response_model_by_alias,
                app.response_model_exclude_unset,
                app.response_model_exclude_defaults,
                app.response_model_exclude_none,
            )
            + b"\n"
        )


class _FastSSEItemSerializer:
    __slots__ = (
        "_app",
        "_request",
        "_scope",
        "_receive",
        "_req_send",
        "_can_fast_create_req",
        "_ta",
        "_validator",
        "_validate_python",
        "_serializer",
        "_to_json",
    )

    def __init__(
        self,
        app: "_FusedAPIRouteApp",
        request: Request | None,
        scope: Scope,
        receive: Receive,
        req_send: Send,
        can_fast_create_req: bool,
    ) -> None:
        self._app = app
        self._request = request
        self._scope = scope
        self._receive = receive
        self._req_send = req_send
        self._can_fast_create_req = can_fast_create_req
        stream_item_field = app.stream_item_field
        if (
            stream_item_field is not None
            and _CAN_FAST_STREAM_ITEM_FIELD
            and type(stream_item_field) is ModelField
            and type(ta := stream_item_field._type_adapter) is TypeAdapter
        ):
            self._ta: Any = ta
            validator = ta.validator
            serializer = ta.serializer
            self._validator: Any = validator
            self._validate_python: Any = validator.validate_python
            self._serializer: Any = serializer
            self._to_json: Any = serializer.to_json
        else:
            self._ta = None
            self._validator = None
            self._validate_python = None
            self._serializer = None
            self._to_json = None

    def _get_request(self) -> Request:
        req = self._request
        if req is None:
            can_fast = (
                self._can_fast_create_req
                and Request is _DEFAULT_STARLETTE_REQUEST
                and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
                and _DEFAULT_STARLETTE_REQUEST.__init__
                is _DEFAULT_STARLETTE_REQUEST_INIT
                and _DEFAULT_HTTP_CONNECTION.__init__ is _DEFAULT_HTTP_CONNECTION_INIT
            )
            req = _create_request_obj(
                self._scope,
                self._receive,
                self._req_send,
                can_fast,
            )
            self._request = req
        return req

    def __call__(self, item: Any) -> bytes:
        if isinstance(item, ServerSentEvent):
            raw_data = item.raw_data
            data = item.data
            event = item.event
            event_id = item.id
            retry = item.retry
            comment = item.comment
            if raw_data is not None:
                data_str: str | None = raw_data
            elif data is not None:
                if (
                    _CAN_FAST_BASE_MODEL_DUMP_JSON
                    and _CAN_FAST_FORMAT_SSE_EVENT
                    and format_sse_event is _DEFAULT_FORMAT_SSE_EVENT
                    and comment is None
                    and retry is None
                    and isinstance(data, BaseModel)
                    and BaseModel.model_dump_json is _DEFAULT_BASE_MODEL_DUMP_JSON
                    and type(data).model_dump_json is _DEFAULT_BASE_MODEL_DUMP_JSON
                    and "model_dump_json" not in data.__dict__
                ):
                    data_bytes = data.__pydantic_serializer__.to_json(data)
                    if b"\n" not in data_bytes and b"\r" not in data_bytes:
                        if event is None:
                            if event_id is None:
                                return b"data: " + data_bytes + b"\n\n"
                            if (
                                type(event_id) is str
                                and "\r" not in event_id
                                and "\n" not in event_id
                                and "\0" not in event_id
                            ):
                                return (
                                    b"data: "
                                    + data_bytes
                                    + b"\nid: "
                                    + event_id.encode("utf-8")
                                    + b"\n\n"
                                )
                        elif (
                            type(event) is str
                            and "\r" not in event
                            and "\n" not in event
                            and "\0" not in event
                        ):
                            if event_id is None:
                                return (
                                    b"event: "
                                    + event.encode("utf-8")
                                    + b"\ndata: "
                                    + data_bytes
                                    + b"\n\n"
                                )
                            if (
                                type(event_id) is str
                                and "\r" not in event_id
                                and "\n" not in event_id
                                and "\0" not in event_id
                            ):
                                return (
                                    b"event: "
                                    + event.encode("utf-8")
                                    + b"\ndata: "
                                    + data_bytes
                                    + b"\nid: "
                                    + event_id.encode("utf-8")
                                    + b"\n\n"
                                )
                    return format_sse_event(
                        data_str=data_bytes.decode("utf-8"),
                        event=event,
                        id=event_id,
                        retry=retry,
                        comment=comment,
                    )
                if hasattr(data, "model_dump_json"):
                    data_str = data.model_dump_json()
                else:
                    data_str = _dumps_json_str(jsonable_encoder(data))
            else:
                data_str = None
            return format_sse_event(
                data_str=data_str,
                event=event,
                id=event_id,
                retry=retry,
                comment=comment,
            )

        data_bytes_out: bytes | None = None
        ta = self._ta
        app = self._app
        if ta is not None:
            sf = app.stream_item_field
            if (
                sf is not None
                and type(sf) is ModelField
                and sf._type_adapter is ta
                and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
                and ModelField.serialize_json is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
                and TypeAdapter.validate_python is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                and TypeAdapter.dump_json is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                and "validate" not in sf.__dict__
                and "serialize_json" not in sf.__dict__
                and "validate_python" not in ta.__dict__
                and "dump_json" not in ta.__dict__
                and ta.validator is self._validator
                and ta.serializer is self._serializer
            ):
                stream_errors: list[dict[str, Any]] | None = None
                try:
                    value = self._validate_python(item, from_attributes=True)
                except ValidationError as exc:
                    stream_errors = _regenerate_error_with_loc(
                        errors=exc.errors(include_url=False),
                        loc_prefix=_RESPONSE_LOC,
                    )
                if stream_errors is not None:
                    raise ResponseValidationError(
                        errors=stream_errors,
                        body=item,
                        endpoint_ctx=_get_request_endpoint_context(
                            app.dependant, self._get_request()
                        ),
                    )
                if app.default_stream_ser_flags:
                    data_bytes_out = self._to_json(value, by_alias=True)
                else:
                    data_bytes_out = self._to_json(
                        value,
                        include=app.response_model_include,
                        exclude=app.response_model_exclude,
                        by_alias=app.response_model_by_alias,
                        exclude_unset=app.response_model_exclude_unset,
                        exclude_defaults=app.response_model_exclude_defaults,
                        exclude_none=app.response_model_exclude_none,
                    )
        if data_bytes_out is None:
            data_bytes_out = _serialize_stream_data_item(
                item,
                self._get_request(),
                app.stream_item_field,
                app.dependant,
                app.response_model_include,
                app.response_model_exclude,
                app.response_model_by_alias,
                app.response_model_exclude_unset,
                app.response_model_exclude_defaults,
                app.response_model_exclude_none,
            )
        if (
            _CAN_FAST_FORMAT_SSE_EVENT
            and format_sse_event is _DEFAULT_FORMAT_SSE_EVENT
            and b"\n" not in data_bytes_out
            and b"\r" not in data_bytes_out
        ):
            return b"data: " + data_bytes_out + b"\n\n"
        return format_sse_event(data_str=data_bytes_out.decode("utf-8"))


async def _prepare_sse_fallback_stream_content(
    sse_gen: Any,
    is_async_gen: bool,
    serialize_sse_item: Callable[[Any], bytes],
    async_exit_stack: AsyncExitStack,
) -> AsyncIterator[bytes]:
    sse_aiter: AsyncIterator[Any] | None = None
    sse_asyncio_loop: asyncio.AbstractEventLoop | None = None
    sync_sse_guard: _SyncGeneratorStreamGuard | None = None
    if is_async_gen:
        try:
            sse_asyncio_loop = asyncio.get_running_loop()
        except RuntimeError:
            sse_asyncio_loop = None
    else:
        sync_sse_guard = _SyncGeneratorStreamGuard(
            sse_gen, transform=serialize_sse_item
        )

    if sse_asyncio_loop is not None:

        @asynccontextmanager
        async def _asyncio_sse_producer_cm() -> AsyncIterator[_AsyncSSEChannel]:
            channel = _AsyncSSEChannel(sse_asyncio_loop)
            closing = False
            cleanup_done = False

            async def _cleanup_sse() -> None:
                nonlocal cleanup_done
                if cleanup_done:
                    return
                cleanup_done = True
                with anyio.CancelScope(shield=True):
                    await _close_async_iterable(sse_aiter, sse_gen)

            async def _producer() -> None:
                nonlocal closing, sse_aiter
                await checkpoint_if_cancelled()
                if closing:
                    return
                aiter: AsyncIterator[Any] = sse_gen.__aiter__()
                sse_aiter = aiter
                runner_finishing = False

                async def _run_async_sse() -> None:
                    nonlocal runner_finishing
                    try:
                        async for raw_item in aiter:
                            if closing:
                                break
                            if not await channel.send(serialize_sse_item(raw_item)):
                                break
                    finally:
                        runner_finishing = True
                        channel.close_send()
                        await _cleanup_sse()

                runner_task = sse_asyncio_loop.create_task(_run_async_sse())
                try:
                    await asyncio.shield(runner_task)
                finally:
                    if not runner_task.done():
                        closing = True
                        channel.close_receive()
                        with anyio.CancelScope(shield=True):
                            if not runner_finishing:
                                runner_task.cancel()
                            try:
                                await asyncio.shield(runner_task)
                            except asyncio.CancelledError:
                                if (
                                    not runner_task.done()
                                    or not runner_task.cancelled()
                                ):
                                    raise
                    elif not runner_task.cancelled():
                        runner_task.exception()

            try:
                host_exc: BaseException | None = None
                async with anyio.create_task_group() as tg:
                    tg.start_soon(_producer)
                    try:
                        yield channel
                    except BaseException as exc:
                        host_exc = exc
                    finally:
                        closing = True
                        channel.close_receive()
                        tg.cancel_scope.cancel()
                if host_exc is not None:
                    raise host_exc
            finally:
                closing = True
                channel.close_receive()
                channel.close_send()
                if not cleanup_done:
                    await _cleanup_sse()

        return await async_exit_stack.enter_async_context(_asyncio_sse_producer_cm())

    @asynccontextmanager
    async def _sse_producer_cm() -> AsyncIterator[MemoryObjectReceiveStream[bytes]]:
        send_stream, receive_stream = anyio.create_memory_object_stream[bytes](
            max_buffer_size=1
        )
        closing = False
        cleanup_done = False
        sync_producer_task: asyncio.Task[Any] | None = None
        sync_producer_finishing = False

        async def _cleanup_sse() -> None:
            nonlocal cleanup_done
            if cleanup_done:
                return
            cleanup_done = True
            with anyio.CancelScope(shield=True):
                if is_async_gen:
                    await _close_async_iterable(sse_aiter, sse_gen)
                elif sync_sse_guard is not None:
                    await sync_sse_guard.aclose()

        async def _producer() -> None:
            nonlocal closing, sse_aiter
            nonlocal sync_producer_task, sync_producer_finishing
            await checkpoint_if_cancelled()
            if closing:
                return
            if is_async_gen:
                aiter: AsyncIterator[Any] = sse_gen.__aiter__()
                sse_aiter = aiter
                try:
                    async with send_stream:
                        async for raw_item in aiter:
                            if closing:
                                break
                            try:
                                await send_stream.send(serialize_sse_item(raw_item))
                            except (
                                anyio.BrokenResourceError,
                                anyio.ClosedResourceError,
                            ):
                                break
                finally:
                    await _cleanup_sse()
                return

            assert sync_sse_guard is not None
            try:
                sync_producer_task = asyncio.current_task()
            except RuntimeError:
                sync_producer_task = None
            sync_aiter = iterate_in_threadpool(sync_sse_guard)
            try:
                async with send_stream:
                    async for serialized_item in sync_aiter:
                        if closing:
                            break
                        try:
                            await send_stream.send(serialized_item)
                        except (
                            anyio.BrokenResourceError,
                            anyio.ClosedResourceError,
                        ):
                            break
            finally:
                sync_producer_finishing = True
                with anyio.CancelScope(shield=True):
                    try:
                        aclose = getattr(sync_aiter, "aclose", None)
                        if aclose is not None:
                            await aclose()
                    finally:
                        await _cleanup_sse()

        try:
            host_exc: BaseException | None = None
            async with anyio.create_task_group() as tg:
                tg.start_soon(_producer)
                try:
                    yield receive_stream
                except BaseException as exc:
                    host_exc = exc
                finally:
                    is_raw_asyncio_cancel = False
                    if isinstance(host_exc, asyncio.CancelledError):
                        try:
                            await checkpoint_if_cancelled()
                        except asyncio.CancelledError:
                            pass
                        else:
                            is_raw_asyncio_cancel = True
                    closing = True
                    receive_stream.close()
                    tg.cancel_scope.cancel()
                    if (
                        is_raw_asyncio_cancel
                        and sync_producer_task is not None
                        and not sync_producer_finishing
                        and not sync_producer_task.done()
                        and sync_producer_task.cancelling() == 0
                    ):
                        sync_producer_task.cancel()
            if host_exc is not None:
                raise host_exc
        finally:
            closing = True
            receive_stream.close()
            send_stream.close()
            if not cleanup_done:
                await _cleanup_sse()

    sse_receive_stream = await async_exit_stack.enter_async_context(_sse_producer_cm())

    async def _sse_with_keepalive(
        stream: MemoryObjectReceiveStream[bytes],
    ) -> AsyncIterator[bytes]:
        while True:
            try:
                data = stream.receive_nowait()
            except anyio.WouldBlock:
                try:
                    with anyio.fail_after(_PING_INTERVAL):
                        data = await stream.receive()
                except TimeoutError:
                    yield KEEPALIVE_COMMENT
                    continue
                except anyio.EndOfStream:
                    return
                except anyio.ClosedResourceError:
                    await checkpoint_if_cancelled()
                    return
                yield data
            except anyio.EndOfStream:
                return
            except anyio.ClosedResourceError:
                await checkpoint_if_cancelled()
                return
            else:
                await checkpoint()
                yield data

    return _sse_with_keepalive(sse_receive_stream)


class _FusedAPIRouteApp:
    __slots__ = (
        "dependant",
        "body_field",
        "status_code",
        "response_class",
        "response_field",
        "response_model_include",
        "response_model_exclude",
        "response_model_by_alias",
        "response_model_exclude_unset",
        "response_model_exclude_defaults",
        "response_model_exclude_none",
        "dependency_overrides_provider",
        "embed_body_fields",
        "strict_content_type",
        "form_limits",
        "stream_item_field",
        "is_json_stream",
        "is_coroutine",
        "is_async_gen",
        "is_gen",
        "sync_stream_needs_threadpool_call",
        "default_stream_ser_flags",
        "is_body_form",
        "actual_response_class",
        "is_sse_stream",
        "actual_strict_content_type",
        "use_dump_json",
        "default_status_code",
        "skip_static_body_allowed_check",
        "is_streaming_endpoint",
        "_fallback_handler",
    )

    def __init__(
        self,
        *,
        dependant: Dependant,
        body_field: ModelField | None = None,
        status_code: int | None = None,
        response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
        response_field: ModelField | None = None,
        response_model_include: IncEx | None = None,
        response_model_exclude: IncEx | None = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
        dependency_overrides_provider: Any | None = None,
        embed_body_fields: bool = False,
        strict_content_type: bool | DefaultPlaceholder = Default(True),
        stream_item_field: ModelField | None = None,
        is_json_stream: bool = False,
        form_limits: _FormLimits | None = None,
    ) -> None:
        assert dependant.call is not None, "dependant.call must be a function"
        self.dependant = dependant
        self.body_field = body_field
        self.status_code = status_code
        self.response_class = response_class
        self.response_field = response_field
        self.response_model_include = response_model_include
        self.response_model_exclude = response_model_exclude
        self.response_model_by_alias = response_model_by_alias
        self.response_model_exclude_unset = response_model_exclude_unset
        self.response_model_exclude_defaults = response_model_exclude_defaults
        self.response_model_exclude_none = response_model_exclude_none
        self.dependency_overrides_provider = dependency_overrides_provider
        self.embed_body_fields = embed_body_fields
        self.strict_content_type = strict_content_type
        self.form_limits = form_limits
        self.stream_item_field = stream_item_field
        self.is_json_stream = is_json_stream
        self.is_coroutine = _is_coroutine_callable(dependant.call)
        self.is_async_gen = _is_async_gen_callable(dependant.call)
        self.is_gen = _is_gen_callable(dependant.call)
        self.sync_stream_needs_threadpool_call = (
            self.is_gen
            and not self.is_async_gen
            and not inspect.isgeneratorfunction(_impartial(dependant.call))
        )
        self.default_stream_ser_flags = (
            response_model_include is None
            and response_model_exclude is None
            and response_model_by_alias is True
            and not response_model_exclude_unset
            and not response_model_exclude_defaults
            and not response_model_exclude_none
        )
        self.is_body_form = bool(
            body_field and isinstance(body_field.field_info, params.Form)
        )
        if isinstance(response_class, DefaultPlaceholder):
            actual_response_class: type[Response] = response_class.value
        else:
            actual_response_class = response_class
        self.actual_response_class = actual_response_class
        self.is_sse_stream = lenient_issubclass(
            actual_response_class, EventSourceResponse
        )
        if isinstance(strict_content_type, DefaultPlaceholder):
            actual_strict_content_type: bool = strict_content_type.value
        else:
            actual_strict_content_type = strict_content_type
        self.actual_strict_content_type = actual_strict_content_type
        self.use_dump_json = response_field is not None and isinstance(
            response_class, DefaultPlaceholder
        )
        default_status_code = status_code if status_code else None
        self.default_status_code = default_status_code
        self.skip_static_body_allowed_check = (
            self.use_dump_json or actual_response_class is JSONResponse
        ) and is_body_allowed_for_status_code(
            default_status_code if default_status_code is not None else 200
        )
        self.is_streaming_endpoint = (
            self.is_sse_stream or is_json_stream or self.is_async_gen or self.is_gen
        )
        self._fallback_handler: (
            Callable[[Request], Coroutine[Any, Any, Response]] | None
        ) = None

    async def _call_streaming_from_fastapi(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        manage_mw_astack: bool = False,
        mw_context_name: str = "fastapi_middleware_astack",
        started_box: list[bool] | None = None,
        trusted_from_fastapi: bool = False,
        exc_handlers_tuple: tuple[Any, Any] | None = None,
    ) -> None:
        lookup_exc_handler = _DEFAULT_LOOKUP_EXCEPTION_HANDLER
        try:
            fast_entry_ok = (
                _CAN_FAST_REQUEST_RESPONSE
                and lookup_exc_handler is not None
                and wrap_app_handling_exceptions
                is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
                and _STARLETTE_EXC_HANDLER_NS["HTTPException"] is HTTPException
                and _STARLETTE_EXC_HANDLER_NS["_lookup_exception_handler"]
                is lookup_exc_handler
                and _STARLETTE_EXC_HANDLER_NS["is_async_callable"] is is_async_callable
                and _STARLETTE_EXC_HANDLER_NS["run_in_threadpool"] is run_in_threadpool
                and _CAN_FAST_EXIT_EMPTY_ASTACK
                and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                and (
                    trusted_from_fastapi
                    or (
                        _DEFAULT_ASYNC_EXIT_STACK.__new__ is object.__new__
                        and _DEFAULT_ASYNC_EXIT_STACK.__init__
                        is _DEFAULT_ASYNC_EXIT_STACK_INIT
                        and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                        is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                        is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                        and scope["type"] == "http"
                    )
                )
            )
        except KeyError:
            fast_entry_ok = False
        if lookup_exc_handler is None or not fast_entry_ok:
            await self._call_fallback(
                scope,
                receive,
                send,
                manage_mw_astack,
                mw_context_name,
                started_box,
            )
            return

        if exc_handlers_tuple is not None:
            exception_handlers, status_handlers = exc_handlers_tuple
        else:
            try:
                exception_handlers, status_handlers = scope[
                    "starlette.exception_handlers"
                ]
            except KeyError:
                exception_handlers, status_handlers = None, None

        previous_mw_astack = (
            scope.get(mw_context_name, _SCOPE_MISSING)
            if manage_mw_astack
            else _SCOPE_MISSING
        )
        previous_inner_astack = scope.get("fastapi_inner_astack", _SCOPE_MISSING)
        previous_function_astack = scope.get("fastapi_function_astack", _SCOPE_MISSING)

        dependant = self.dependant
        root_rt = dependant._runtime_cache
        cached_plan: _CompiledSolvePlan | None = None
        if (
            root_rt is not None
            and type(p := root_rt.solve_plan) is _CompiledSolvePlan
            and p.plan_version == _dep_models._DEPENDANT_PLAN_VERSION
            and (not p.untracked_lists or _plan_is_valid(p))
        ):
            cached_plan = p

        dep_overrides_provider = self.dependency_overrides_provider
        overrides = (
            dep_overrides_provider.dependency_overrides
            if dep_overrides_provider and cached_plan is not None and cached_plan.steps
            else None
        )
        use_fallback_handler = bool(
            _telemetry_api._active_telemetry_count
            or self.is_body_form
            or self.body_field is not None
        )
        can_use_fused_plan = (
            not use_fallback_handler
            and solve_dependencies is _DEFAULT_SOLVE_DEPENDENCIES
            and cached_plan is not None
            and (overrides is None or (type(overrides) is dict and not overrides))
        )
        can_fast_create_req = (
            _CAN_FAST_CREATE_REQUEST
            and Request is _DEFAULT_STARLETTE_REQUEST
            and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
            and _DEFAULT_STARLETTE_REQUEST.__init__ is _DEFAULT_STARLETTE_REQUEST_INIT
            and _DEFAULT_HTTP_CONNECTION.__init__ is _DEFAULT_HTTP_CONNECTION_INIT
        )
        need_all_stacks = (
            not can_use_fused_plan
            or cached_plan is None
            or type(scope) is not dict
            or cached_plan.exposes_connection_to_user
            or previous_mw_astack is not _SCOPE_MISSING
            or previous_inner_astack is not _SCOPE_MISSING
            or previous_function_astack is not _SCOPE_MISSING
            or not can_fast_create_req
            or Request.headers is not _DEFAULT_HTTP_CONN_HEADERS
            or Request.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
            or Request.cookies is not _DEFAULT_HTTP_CONN_COOKIES
            or Request.path_params is not _DEFAULT_HTTP_CONN_PATH_PARAMS
            or not _CAN_FAST_HEADERS
            or Headers is not _DEFAULT_HEADERS
            or _DEFAULT_HEADERS.__init__ is not _DEFAULT_HEADERS_INIT
            or _STARLETTE_REQ_QP_NS.get("Headers") is not _DEFAULT_HEADERS
            or not _CAN_FAST_QUERY_PARAMS
            or _DEFAULT_QUERY_PARAMS.__init__ is not _DEFAULT_QUERY_PARAMS_INIT
            or _STARLETTE_REQ_QP_NS.get("QueryParams") is not _DEFAULT_QUERY_PARAMS
        )

        active_started_box = started_box if started_box is not None else [False]
        req_send: Send = (
            _FusedTrackedSend(send, active_started_box) if need_all_stacks else send
        )
        request: Request | None = None
        lazy_stacks_box: list[AsyncExitStack | None] | None = None
        mw_stack: AsyncExitStack | None = None
        request_stack: AsyncExitStack | None = None
        function_stack: AsyncExitStack | None = None

        try:
            if need_all_stacks and manage_mw_astack:
                mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                scope[mw_context_name] = mw_stack
            if not need_all_stacks and cached_plan is not None and cached_plan.is_empty:
                request = None
            elif can_fast_create_req:
                request = _DEFAULT_STARLETTE_REQUEST.__new__(_DEFAULT_STARLETTE_REQUEST)
                request.scope = scope
                request._receive = receive
                request._send = req_send
                request._stream_consumed = False
                request._is_disconnected = False
                request._form = None
            else:
                request = Request(scope, receive, req_send)
            try:
                response_awaited = False
                try:
                    request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                    scope["fastapi_inner_astack"] = request_stack
                    try:
                        response: Any = _SCOPE_MISSING
                        has_fast_stream = False
                        stream_toctou_dirty = False
                        stream_status: int = 200
                        stream_headers: list[tuple[bytes, bytes]] = []
                        stream_content: Any = None
                        stream_bg: Any = None
                        inline_cb_entry: Any = None
                        try:
                            if need_all_stacks or (
                                cached_plan is not None and cached_plan.has_function_gen
                            ):
                                function_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                scope["fastapi_function_astack"] = function_stack
                            try:
                                if not manage_mw_astack:
                                    file_stack = scope.get("fastapi_middleware_astack")
                                    assert isinstance(file_stack, AsyncExitStack), (
                                        "fastapi_middleware_astack not found in request scope"
                                    )
                                if use_fallback_handler:
                                    assert request is not None
                                    response = await self._get_fallback_handler()(
                                        request
                                    )
                                else:
                                    errors: list[Any] = []
                                    solved_values: dict[str, Any] = {}
                                    solved_pos_args: Sequence[Any] | None = None
                                    root_pos_call_fn: types.FunctionType | None = None
                                    root_pos_expected_code: types.CodeType | None = None
                                    solved_bg: Any = None
                                    dep_response: Response | None = None
                                    solved_result: SolvedDependency | None = None
                                    pos_or_solved: Any = None
                                    embed_body_fields = self.embed_body_fields

                                    if can_use_fused_plan:
                                        assert cached_plan is not None
                                        if not cached_plan.is_empty:
                                            assert request is not None
                                            if (
                                                not self.sync_stream_needs_threadpool_call
                                                and run_endpoint_function
                                                is _DEFAULT_RUN_ENDPOINT_FUNCTION
                                                and (
                                                    r_pos_plan
                                                    := cached_plan.root.pos_plan
                                                )
                                                is not None
                                                and r_pos_plan.call_fn is dependant.call
                                                and r_pos_plan.call_fn.__code__
                                                is r_pos_plan.expected_code
                                            ):
                                                root_pos_call_fn = r_pos_plan.call_fn
                                                root_pos_expected_code = (
                                                    r_pos_plan.expected_code
                                                )
                                            if cached_plan.is_sync_only:
                                                if root_pos_call_fn is not None:
                                                    pos_or_solved = (
                                                        _execute_compiled_plan_sync(
                                                            cached_plan,
                                                            request,
                                                            Undefined,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            embed_body_fields,
                                                            False,
                                                            True,
                                                        )
                                                    )
                                                else:
                                                    solved_result = (
                                                        _execute_compiled_plan_sync(
                                                            cached_plan,
                                                            request,
                                                            Undefined,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            embed_body_fields,
                                                            False,
                                                        )
                                                    )
                                                if (
                                                    solved_result is None
                                                    and pos_or_solved is None
                                                ):
                                                    overrides = (
                                                        dep_overrides_provider.dependency_overrides
                                                        if dep_overrides_provider
                                                        and cached_plan.steps
                                                        else None
                                                    )
                                                    if (
                                                        (
                                                            overrides is None
                                                            or (
                                                                type(overrides) is dict
                                                                and not overrides
                                                            )
                                                        )
                                                        and cached_plan.plan_version
                                                        == _dep_models._DEPENDANT_PLAN_VERSION
                                                        and (
                                                            not cached_plan.untracked_lists
                                                            or _plan_is_valid(
                                                                cached_plan
                                                            )
                                                        )
                                                    ):
                                                        if not need_all_stacks:
                                                            lazy_stacks_box = [
                                                                mw_stack,
                                                                request_stack,
                                                                function_stack,
                                                            ]
                                                        if root_pos_call_fn is not None:
                                                            pos_or_solved = await _execute_compiled_plan(
                                                                cached_plan,
                                                                dependant,
                                                                request,
                                                                Undefined,
                                                                None,
                                                                None,
                                                                overrides,
                                                                dep_overrides_provider,
                                                                request_stack,
                                                                function_stack,
                                                                embed_body_fields,
                                                                None,
                                                                False,
                                                                True,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                False,
                                                            )
                                                        else:
                                                            solved_result = await _execute_compiled_plan(
                                                                cached_plan,
                                                                dependant,
                                                                request,
                                                                Undefined,
                                                                None,
                                                                None,
                                                                overrides,
                                                                dep_overrides_provider,
                                                                request_stack,
                                                                function_stack,
                                                                embed_body_fields,
                                                                None,
                                                                False,
                                                                False,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                False,
                                                            )
                                                    else:
                                                        if not need_all_stacks:
                                                            lazy_stacks_box = [
                                                                mw_stack,
                                                                request_stack,
                                                                function_stack,
                                                            ]
                                                            (
                                                                request_stack,
                                                                function_stack,
                                                            ) = _materialize_lazy_stacks(
                                                                request,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                False,
                                                            )
                                                            mw_stack = lazy_stacks_box[
                                                                0
                                                            ]
                                                        solved_result = await solve_dependencies(
                                                            request=request,
                                                            dependant=dependant,
                                                            body=Undefined,
                                                            dependency_overrides_provider=dep_overrides_provider,
                                                            async_exit_stack=request_stack,
                                                            embed_body_fields=embed_body_fields,
                                                        )
                                            else:
                                                if not need_all_stacks:
                                                    lazy_stacks_box = [
                                                        mw_stack,
                                                        request_stack,
                                                        function_stack,
                                                    ]
                                                if root_pos_call_fn is not None:
                                                    pos_or_solved = (
                                                        await _execute_compiled_plan(
                                                            cached_plan,
                                                            dependant,
                                                            request,
                                                            Undefined,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            request_stack,
                                                            function_stack,
                                                            embed_body_fields,
                                                            None,
                                                            False,
                                                            True,
                                                            lazy_stacks_box,
                                                            mw_context_name
                                                            if manage_mw_astack
                                                            else None,
                                                            active_started_box,
                                                            False,
                                                        )
                                                    )
                                                else:
                                                    solved_result = (
                                                        await _execute_compiled_plan(
                                                            cached_plan,
                                                            dependant,
                                                            request,
                                                            Undefined,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            request_stack,
                                                            function_stack,
                                                            embed_body_fields,
                                                            None,
                                                            False,
                                                            False,
                                                            lazy_stacks_box,
                                                            mw_context_name
                                                            if manage_mw_astack
                                                            else None,
                                                            active_started_box,
                                                            False,
                                                        )
                                                    )
                                    else:
                                        assert request is not None
                                        solved_result = await solve_dependencies(
                                            request=request,
                                            dependant=dependant,
                                            body=Undefined,
                                            dependency_overrides_provider=dep_overrides_provider,
                                            async_exit_stack=request_stack,
                                            embed_body_fields=embed_body_fields,
                                        )

                                    if pos_or_solved is not None:
                                        if isinstance(pos_or_solved, tuple):
                                            (
                                                solved_pos_args,
                                                _,
                                                solved_bg,
                                                dep_response,
                                            ) = pos_or_solved
                                        else:
                                            solved_result = pos_or_solved
                                    if solved_result is not None:
                                        solved_values = solved_result.values
                                        errors = solved_result.errors
                                        solved_bg = solved_result.background_tasks
                                        dep_response = solved_result._response
                                    assert dependant.call
                                    if errors:
                                        if request is None:
                                            request = _create_request_obj(
                                                scope,
                                                receive,
                                                req_send,
                                                can_fast_create_req,
                                            )
                                        validation_error = RequestValidationError(
                                            errors,
                                            body=None,
                                            endpoint_ctx=_get_request_endpoint_context(
                                                dependant, request
                                            ),
                                        )
                                        _validation_failed(validation_error)
                                        raise validation_error

                                    # Invoke streaming endpoint
                                    if (
                                        solved_pos_args is not None
                                        and root_pos_call_fn is not None
                                        and not _telemetry_api._active_telemetry_count
                                        and root_pos_call_fn is dependant.call
                                        and root_pos_call_fn.__code__
                                        is root_pos_expected_code
                                    ):
                                        n_rpa = len(solved_pos_args)
                                        if n_rpa == 1:
                                            stream_gen = root_pos_call_fn(
                                                solved_pos_args[0]
                                            )
                                        elif n_rpa == 2:
                                            stream_gen = root_pos_call_fn(
                                                solved_pos_args[0], solved_pos_args[1]
                                            )
                                        elif n_rpa == 0:
                                            stream_gen = root_pos_call_fn()
                                        elif n_rpa == 3:
                                            stream_gen = root_pos_call_fn(
                                                solved_pos_args[0],
                                                solved_pos_args[1],
                                                solved_pos_args[2],
                                            )
                                        elif n_rpa == 4:
                                            stream_gen = root_pos_call_fn(
                                                solved_pos_args[0],
                                                solved_pos_args[1],
                                                solved_pos_args[2],
                                                solved_pos_args[3],
                                            )
                                        else:
                                            stream_gen = root_pos_call_fn(
                                                *solved_pos_args
                                            )
                                    else:
                                        if (
                                            solved_pos_args is not None
                                            and root_pos_expected_code is not None
                                        ):
                                            solved_values = dict(
                                                zip(
                                                    root_pos_expected_code.co_varnames[
                                                        : len(solved_pos_args)
                                                    ],
                                                    solved_pos_args,
                                                    strict=True,
                                                )
                                            )
                                        if self.sync_stream_needs_threadpool_call:
                                            stream_gen = await run_in_threadpool(
                                                _invoke_with_kwargs,
                                                dependant.call,
                                                solved_values,
                                            )
                                        elif solved_values:
                                            stream_gen = dependant.call(**solved_values)
                                        else:
                                            stream_gen = dependant.call()

                                    if (
                                        type(scope) is not dict
                                        or (
                                            type(stream_gen)
                                            is not types.AsyncGeneratorType
                                            and type(stream_gen)
                                            is not types.GeneratorType
                                        )
                                        or AsyncExitStack.push_async_callback
                                        is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                                        or _DEFAULT_ASYNC_EXIT_STACK.push_async_callback
                                        is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                                        or "push_async_callback"
                                        in request_stack.__dict__
                                        or AsyncExitStack.push_async_exit
                                        is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_EXIT
                                        or _DEFAULT_ASYNC_EXIT_STACK.push_async_exit
                                        is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_EXIT
                                        or "push_async_exit" in request_stack.__dict__
                                    ):
                                        stream_toctou_dirty = True

                                    dep_raw_headers: (
                                        list[tuple[bytes, bytes]] | None
                                    ) = None
                                    dep_fast_ok = False
                                    default_status_code = self.default_status_code
                                    if dep_response is None:
                                        if default_status_code is None:
                                            dep_fast_ok = True
                                            stream_status = 200
                                        elif type(default_status_code) is int:
                                            dep_fast_ok = True
                                            stream_status = default_status_code
                                    else:
                                        dep_dict = dep_response.__dict__
                                        dep_sc = dep_response.status_code
                                        eff_sc = (
                                            dep_sc
                                            if dep_sc
                                            else (
                                                default_status_code
                                                if default_status_code
                                                else (
                                                    dep_sc
                                                    if dep_sc is not None
                                                    else 200
                                                )
                                            )
                                        )
                                        if (
                                            type(dep_response)
                                            is _DEFAULT_STARLETTE_RESPONSE
                                            and "headers" not in dep_dict
                                            and type(eff_sc) is int
                                        ):
                                            dep_headers_obj = dep_dict.get("_headers")
                                            if dep_headers_obj is None:
                                                raw_h_candidate: Any = (
                                                    dep_response.raw_headers
                                                )
                                            elif (
                                                type(dep_headers_obj) is MutableHeaders
                                            ):
                                                raw_h_candidate = dep_headers_obj._list
                                            else:
                                                raw_h_candidate = None
                                            if type(raw_h_candidate) is list:
                                                dep_fast_ok = True
                                                stream_status = eff_sc
                                                dep_raw_headers = raw_h_candidate

                                    can_inline_sr = (
                                        dep_fast_ok
                                        and _CAN_FAST_STREAMING_RESPONSE_CALL
                                        and _CAN_FAST_SYNC_STREAM_BRIDGE
                                        and StreamingResponse
                                        is _DEFAULT_STREAMING_RESPONSE
                                        and StreamingResponse.__new__ is object.__new__
                                        and StreamingResponse.__init__
                                        is _DEFAULT_STREAMING_RESPONSE_INIT
                                        and StreamingResponse.init_headers
                                        is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                                        and StreamingResponse.__call__
                                        is _DEFAULT_STREAMING_RESPONSE_CALL
                                        and StreamingResponse.stream_response
                                        is _DEFAULT_STREAMING_RESPONSE_STREAM
                                        and StreamingResponse.listen_for_disconnect
                                        is _DEFAULT_STREAMING_RESPONSE_LISTEN
                                        and StreamingResponse.charset == "utf-8"
                                        and _STARLETTE_RESPONSES_NS.get(
                                            "create_collapsing_task_group"
                                        )
                                        is _DEFAULT_CREATE_COLLAPSING_TG
                                        and _STARLETTE_RESPONSES_NS.get(
                                            "ClientDisconnect"
                                        )
                                        is _DEFAULT_STARLETTE_CLIENT_DISCONNECT
                                        and anyio.create_task_group
                                        is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                        and _STARLETTE_UTILS_NS.get("anyio") is anyio
                                    )

                                    if self.is_sse_stream:
                                        sse_serializer = _FastSSEItemSerializer(
                                            self,
                                            request,
                                            scope,
                                            receive,
                                            req_send,
                                            can_fast_create_req,
                                        )
                                        sse_fast_asyncio = False
                                        if self.is_async_gen:
                                            sse_unscoped_host: (
                                                tuple[
                                                    asyncio.AbstractEventLoop,
                                                    asyncio.Task[Any],
                                                ]
                                                | None
                                            ) = None
                                            if (
                                                anyio.create_task_group
                                                is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                            ):
                                                sse_unscoped_host = (
                                                    _get_fast_asyncio_unscoped_host(
                                                        scope, request_stack
                                                    )
                                                )
                                            if sse_unscoped_host is not None:
                                                sse_producer = _AsyncSSEProducer(
                                                    stream_gen,
                                                    loop=sse_unscoped_host[0],
                                                    host_task=sse_unscoped_host[1],
                                                    transform=sse_serializer,
                                                )
                                                request_stack.push_async_exit(
                                                    sse_producer.__aexit__
                                                )
                                                stream_content = sse_producer._channel
                                                sse_fast_asyncio = True
                                            else:
                                                stream_content = await _prepare_sse_fallback_stream_content(
                                                    stream_gen,
                                                    True,
                                                    sse_serializer,
                                                    request_stack,
                                                )
                                        else:
                                            sync_sse_loop = _get_sync_bridge_loop()
                                            if sync_sse_loop is not None:
                                                sync_sse_bridge = (
                                                    _SyncStreamAsyncBridge(
                                                        stream_gen,
                                                        loop=sync_sse_loop,
                                                        transform=sse_serializer,
                                                        keepalive=True,
                                                    )
                                                )
                                                request_stack.push_async_callback(
                                                    sync_sse_bridge.aclose
                                                )
                                                stream_content = sync_sse_bridge
                                                sse_fast_asyncio = True
                                            else:
                                                stream_content = await _prepare_sse_fallback_stream_content(
                                                    stream_gen,
                                                    False,
                                                    sse_serializer,
                                                    request_stack,
                                                )
                                        if can_inline_sr and sse_fast_asyncio:
                                            has_fast_stream = True
                                            stream_headers = [
                                                (
                                                    b"content-type",
                                                    b"text/event-stream; charset=utf-8",
                                                ),
                                                (b"cache-control", b"no-cache"),
                                                (b"x-accel-buffering", b"no"),
                                            ]
                                            if dep_raw_headers:
                                                stream_headers.extend(dep_raw_headers)
                                            stream_bg = solved_bg
                                        else:
                                            sse_resp_args = (
                                                _build_response_args_from_parts(
                                                    status_code=self.status_code,
                                                    background_tasks=solved_bg,
                                                    dep_response=dep_response,
                                                )
                                            )
                                            response = StreamingResponse(
                                                stream_content,
                                                media_type="text/event-stream",
                                                **sse_resp_args,
                                            )
                                            response.headers["Cache-Control"] = (
                                                "no-cache"
                                            )
                                            response.headers["X-Accel-Buffering"] = "no"
                                            if dep_response is not None:
                                                response.headers.raw.extend(
                                                    dep_response.headers.raw
                                                )
                                    elif self.is_json_stream:
                                        jsonl_serializer = _FastJsonlItemSerializer(
                                            self,
                                            request,
                                            scope,
                                            receive,
                                            req_send,
                                            can_fast_create_req,
                                        )
                                        jsonl_fast_asyncio = False
                                        if self.is_async_gen:
                                            stream_content = (
                                                _create_async_stream_content(
                                                    stream_gen,
                                                    request_stack,
                                                    transform=jsonl_serializer,
                                                )
                                            )
                                            if (
                                                type(stream_content)
                                                is _AsyncGeneratorStreamRunner
                                            ):
                                                jsonl_fast_asyncio = True
                                                if (
                                                    AsyncExitStack.push_async_callback
                                                    is _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                                                    and "push_async_callback"
                                                    not in request_stack.__dict__
                                                    and _AsyncGeneratorStreamRunner.aclose
                                                    is _DEFAULT_ASYNC_GEN_RUNNER_ACLOSE
                                                ):
                                                    req_cbs = (
                                                        request_stack.__dict__.get(
                                                            "_exit_callbacks"
                                                        )
                                                    )
                                                    if (
                                                        type(req_cbs) is deque
                                                        and req_cbs
                                                    ):
                                                        cand_entry = req_cbs[-1]
                                                        cand_wrapped = (
                                                            getattr(
                                                                cand_entry[1],
                                                                "__wrapped__",
                                                                None,
                                                            )
                                                            if type(cand_entry) is tuple
                                                            and len(cand_entry) == 2
                                                            and cand_entry[0] is False
                                                            else None
                                                        )
                                                        if (
                                                            cand_wrapped is not None
                                                            and getattr(
                                                                cand_wrapped,
                                                                "__self__",
                                                                None,
                                                            )
                                                            is stream_content
                                                            and getattr(
                                                                cand_wrapped,
                                                                "__func__",
                                                                None,
                                                            )
                                                            is _DEFAULT_ASYNC_GEN_RUNNER_ACLOSE
                                                        ):
                                                            inline_cb_entry = cand_entry
                                        else:
                                            sync_jsonl_loop = _get_sync_bridge_loop(
                                                StreamingResponse
                                            )
                                            if sync_jsonl_loop is not None:
                                                sync_jsonl_bridge = (
                                                    _SyncStreamAsyncBridge(
                                                        stream_gen,
                                                        loop=sync_jsonl_loop,
                                                        transform=jsonl_serializer,
                                                    )
                                                )
                                                request_stack.push_async_callback(
                                                    sync_jsonl_bridge.aclose
                                                )
                                                stream_content = sync_jsonl_bridge
                                                jsonl_fast_asyncio = True
                                            else:
                                                sync_jsonl_guard = (
                                                    _SyncGeneratorStreamGuard(
                                                        stream_gen,
                                                        transform=jsonl_serializer,
                                                    )
                                                )
                                                request_stack.push_async_callback(
                                                    sync_jsonl_guard.aclose
                                                )
                                                stream_content = sync_jsonl_guard
                                        if can_inline_sr and jsonl_fast_asyncio:
                                            has_fast_stream = True
                                            stream_headers = [
                                                (b"content-type", b"application/jsonl")
                                            ]
                                            if dep_raw_headers:
                                                stream_headers.extend(dep_raw_headers)
                                            stream_bg = solved_bg
                                        else:
                                            jsonl_resp_args = (
                                                _build_response_args_from_parts(
                                                    status_code=self.status_code,
                                                    background_tasks=solved_bg,
                                                    dep_response=dep_response,
                                                )
                                            )
                                            response = StreamingResponse(
                                                stream_content,
                                                media_type="application/jsonl",
                                                **jsonl_resp_args,
                                            )
                                            if dep_response is not None:
                                                response.headers.raw.extend(
                                                    dep_response.headers.raw
                                                )
                                    else:
                                        raw_fast_asyncio = False
                                        if self.is_async_gen:
                                            stream_content = (
                                                _create_async_stream_content(
                                                    stream_gen, request_stack
                                                )
                                            )
                                            if (
                                                type(stream_content)
                                                is _AsyncGeneratorStreamRunner
                                            ):
                                                raw_fast_asyncio = True
                                                if (
                                                    AsyncExitStack.push_async_callback
                                                    is _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                                                    and "push_async_callback"
                                                    not in request_stack.__dict__
                                                    and _AsyncGeneratorStreamRunner.aclose
                                                    is _DEFAULT_ASYNC_GEN_RUNNER_ACLOSE
                                                ):
                                                    req_cbs_raw = (
                                                        request_stack.__dict__.get(
                                                            "_exit_callbacks"
                                                        )
                                                    )
                                                    if (
                                                        type(req_cbs_raw) is deque
                                                        and req_cbs_raw
                                                    ):
                                                        cand_entry_raw = req_cbs_raw[-1]
                                                        cand_wrapped_raw = (
                                                            getattr(
                                                                cand_entry_raw[1],
                                                                "__wrapped__",
                                                                None,
                                                            )
                                                            if type(cand_entry_raw)
                                                            is tuple
                                                            and len(cand_entry_raw) == 2
                                                            and cand_entry_raw[0]
                                                            is False
                                                            else None
                                                        )
                                                        if (
                                                            cand_wrapped_raw is not None
                                                            and getattr(
                                                                cand_wrapped_raw,
                                                                "__self__",
                                                                None,
                                                            )
                                                            is stream_content
                                                            and getattr(
                                                                cand_wrapped_raw,
                                                                "__func__",
                                                                None,
                                                            )
                                                            is _DEFAULT_ASYNC_GEN_RUNNER_ACLOSE
                                                        ):
                                                            inline_cb_entry = (
                                                                cand_entry_raw
                                                            )
                                        else:
                                            sync_raw_loop = _get_sync_bridge_loop(
                                                self.actual_response_class
                                            )
                                            if sync_raw_loop is not None:
                                                sync_raw_bridge = (
                                                    _SyncStreamAsyncBridge(
                                                        stream_gen,
                                                        loop=sync_raw_loop,
                                                    )
                                                )
                                                request_stack.push_async_callback(
                                                    sync_raw_bridge.aclose
                                                )
                                                stream_content = sync_raw_bridge
                                                raw_fast_asyncio = True
                                            else:
                                                sync_raw_guard = (
                                                    _SyncGeneratorStreamGuard(
                                                        stream_gen
                                                    )
                                                )
                                                request_stack.push_async_callback(
                                                    sync_raw_guard.aclose
                                                )
                                                stream_content = sync_raw_guard
                                        if (
                                            can_inline_sr
                                            and raw_fast_asyncio
                                            and self.actual_response_class
                                            is _DEFAULT_STREAMING_RESPONSE
                                            and StreamingResponse.media_type is None
                                        ):
                                            has_fast_stream = True
                                            if dep_raw_headers:
                                                stream_headers.extend(dep_raw_headers)
                                            stream_bg = solved_bg
                                        else:
                                            raw_resp_args = (
                                                _build_response_args_from_parts(
                                                    status_code=self.status_code,
                                                    background_tasks=solved_bg,
                                                    dep_response=dep_response,
                                                )
                                            )
                                            response = self.actual_response_class(
                                                content=stream_content, **raw_resp_args
                                            )
                                            if dep_response is not None:
                                                response.headers.raw.extend(
                                                    dep_response.headers.raw
                                                )
                            except BaseException as exc:
                                if lazy_stacks_box is not None:
                                    if function_stack is None:
                                        function_stack = lazy_stacks_box[2]
                                    if mw_stack is None:
                                        mw_stack = lazy_stacks_box[0]
                                if function_stack is not None:
                                    try:
                                        fn_has_callbacks = bool(
                                            function_stack.__dict__["_exit_callbacks"]
                                        )
                                    except KeyError:
                                        fn_has_callbacks = True
                                    if fn_has_callbacks:
                                        stream_toctou_dirty = True
                                        if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack,
                                            type(exc),
                                            exc,
                                            exc.__traceback__,
                                        ):
                                            raise
                                    else:
                                        raise
                                else:
                                    raise
                            else:
                                if lazy_stacks_box is not None:
                                    if function_stack is None:
                                        function_stack = lazy_stacks_box[2]
                                    if mw_stack is None:
                                        mw_stack = lazy_stacks_box[0]
                                if function_stack is not None:
                                    try:
                                        fn_callbacks = function_stack.__dict__[
                                            "_exit_callbacks"
                                        ]
                                    except KeyError:
                                        stream_toctou_dirty = True
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack, None, None, None
                                        )
                                    else:
                                        if fn_callbacks:
                                            stream_toctou_dirty = True
                                            await _exit_astack_normal_nonempty(
                                                function_stack, fn_callbacks
                                            )
                        finally:
                            if (
                                function_stack is not None
                                or previous_function_astack is not _SCOPE_MISSING
                            ):
                                if previous_function_astack is _SCOPE_MISSING:
                                    scope.pop("fastapi_function_astack", None)
                                else:
                                    scope["fastapi_function_astack"] = (
                                        previous_function_astack
                                    )

                        if has_fast_stream:
                            if (
                                not stream_toctou_dirty
                                or (
                                    _CAN_FAST_STREAMING_RESPONSE_CALL
                                    and _DEFAULT_STREAMING_RESPONSE.__call__
                                    is _DEFAULT_STREAMING_RESPONSE_CALL
                                    and _DEFAULT_STREAMING_RESPONSE.stream_response
                                    is _DEFAULT_STREAMING_RESPONSE_STREAM
                                    and _DEFAULT_STREAMING_RESPONSE.listen_for_disconnect
                                    is _DEFAULT_STREAMING_RESPONSE_LISTEN
                                    and _DEFAULT_STREAMING_RESPONSE.charset == "utf-8"
                                    and _STARLETTE_RESPONSES_NS.get(
                                        "create_collapsing_task_group"
                                    )
                                    is _DEFAULT_CREATE_COLLAPSING_TG
                                    and _STARLETTE_RESPONSES_NS.get("ClientDisconnect")
                                    is _DEFAULT_STARLETTE_CLIENT_DISCONNECT
                                    and anyio.create_task_group
                                    is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                    and _STARLETTE_UTILS_NS.get("anyio") is anyio
                                )
                            ) and await _fast_stream_response_http_parts(
                                stream_status,
                                stream_headers,
                                stream_content,
                                "utf-8",
                                stream_bg,
                                scope,
                                receive,
                                send,
                                active_started_box,
                                request_stack,
                            ):
                                if (
                                    inline_cb_entry is not None
                                    and type(stream_content)
                                    is _AsyncGeneratorStreamRunner
                                    and _AsyncGeneratorStreamRunner.aclose
                                    is _DEFAULT_ASYNC_GEN_RUNNER_ACLOSE
                                    and stream_content._closed
                                    and stream_content._task is None
                                    and stream_content._aiter is None
                                    and stream_content._gen is None
                                    and type(
                                        req_cbs_pop := request_stack.__dict__.get(
                                            "_exit_callbacks"
                                        )
                                    )
                                    is deque
                                    and req_cbs_pop
                                    and req_cbs_pop[-1] is inline_cb_entry
                                ):
                                    req_cbs_pop.pop()
                            else:
                                if manage_mw_astack and mw_stack is None:
                                    mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                    scope[mw_context_name] = mw_stack
                                ts_stream_fb = _FusedTrackedSend(
                                    send, active_started_box
                                )
                                if request is not None:
                                    request._send = ts_stream_fb
                                fallback_stream_resp = _DEFAULT_STREAMING_RESPONSE(
                                    stream_content,
                                    status_code=stream_status,
                                    media_type=(
                                        "text/event-stream"
                                        if self.is_sse_stream
                                        else (
                                            "application/jsonl"
                                            if self.is_json_stream
                                            else None
                                        )
                                    ),
                                    background=stream_bg,
                                )
                                fallback_stream_resp.raw_headers = stream_headers
                                await fallback_stream_resp(scope, receive, ts_stream_fb)
                            response_awaited = True
                        elif response is not _SCOPE_MISSING:
                            resp_type = type(response)
                            if (
                                _CAN_FAST_STREAMING_RESPONSE_CALL
                                and (
                                    resp_type is _DEFAULT_STREAMING_RESPONSE
                                    or resp_type is _DEFAULT_EVENT_SOURCE_RESPONSE
                                )
                                and resp_type.__call__
                                is _DEFAULT_STREAMING_RESPONSE_CALL
                                and resp_type.stream_response
                                is _DEFAULT_STREAMING_RESPONSE_STREAM
                                and resp_type.listen_for_disconnect
                                is _DEFAULT_STREAMING_RESPONSE_LISTEN
                                and "__call__" not in response.__dict__
                                and "stream_response" not in response.__dict__
                                and "listen_for_disconnect" not in response.__dict__
                                and _STARLETTE_RESPONSES_NS.get(
                                    "create_collapsing_task_group"
                                )
                                is _DEFAULT_CREATE_COLLAPSING_TG
                                and _STARLETTE_RESPONSES_NS.get("ClientDisconnect")
                                is _DEFAULT_STARLETTE_CLIENT_DISCONNECT
                                and anyio.create_task_group
                                is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                and _STARLETTE_UTILS_NS.get("anyio") is anyio
                            ):
                                if not await _fast_stream_response_http(
                                    cast(StreamingResponse, response),
                                    scope,
                                    receive,
                                    send,
                                    active_started_box,
                                    request_stack,
                                ):
                                    if manage_mw_astack and mw_stack is None:
                                        mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                        scope[mw_context_name] = mw_stack
                                    ts_stream = _FusedTrackedSend(
                                        send, active_started_box
                                    )
                                    if request is not None:
                                        request._send = ts_stream
                                    await response(scope, receive, ts_stream)
                            else:
                                if manage_mw_astack and mw_stack is None:
                                    mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                    scope[mw_context_name] = mw_stack
                                ts_resp = _FusedTrackedSend(send, active_started_box)
                                if request is not None:
                                    request._send = ts_resp
                                await response(scope, receive, ts_resp)
                            response_awaited = True
                    except BaseException as exc:
                        try:
                            req_has_callbacks = bool(
                                request_stack.__dict__["_exit_callbacks"]
                            )
                        except KeyError:
                            req_has_callbacks = True
                        if req_has_callbacks:
                            if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                request_stack,
                                type(exc),
                                exc,
                                exc.__traceback__,
                            ):
                                raise
                        else:
                            raise
                    else:
                        try:
                            req_callbacks = request_stack.__dict__["_exit_callbacks"]
                        except KeyError:
                            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                request_stack, None, None, None
                            )
                        else:
                            if req_callbacks:
                                if (
                                    type(req_callbacks) is deque
                                    and len(req_callbacks) == 1
                                    and not req_callbacks[0][0]
                                    and type(req_cb := req_callbacks[0][1])
                                    is types.MethodType
                                    and req_cb.__func__
                                    is _DirectAsyncGenBatch.__aexit__
                                    and type(req_batch := req_cb.__self__)
                                    is _DirectAsyncGenBatch
                                    and _GET_CURRENT_EXCEPTION() is None
                                ):
                                    req_callbacks.pop()
                                    req_batch_exc: BaseException | None = None
                                    try:
                                        if (
                                            req_batch._entries
                                            or not req_batch._try_exit_empty_scope_sync()
                                        ):
                                            await req_batch._aexit_fast_no_exc()
                                    except BaseException as exc:
                                        req_batch_exc = exc
                                    if req_batch_exc is not None:
                                        try:
                                            if request_stack.__dict__.get(
                                                "_exit_callbacks",
                                                _SCOPE_MISSING,
                                            ):
                                                if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                    request_stack,
                                                    type(req_batch_exc),
                                                    req_batch_exc,
                                                    req_batch_exc.__traceback__,
                                                ):
                                                    raise req_batch_exc
                                            else:
                                                raise req_batch_exc
                                        finally:
                                            req_batch_exc = None
                                    elif request_stack.__dict__.get(
                                        "_exit_callbacks",
                                        _SCOPE_MISSING,
                                    ):
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            request_stack, None, None, None
                                        )
                                else:
                                    await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                        request_stack, None, None, None
                                    )
                    if not response_awaited:
                        raise FastAPIError(
                            "Response not awaited. There's a high chance that the "
                            "application code is raising an exception and a dependency with yield "
                            "has a block with a bare except, or a block with except Exception, "
                            "and is not raising the exception again. Read more about it in the "
                            "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                        )
                finally:
                    if previous_inner_astack is _SCOPE_MISSING:
                        scope.pop("fastapi_inner_astack", None)
                    else:
                        scope["fastapi_inner_astack"] = previous_inner_astack
            except Exception as exc:
                handler = None
                if status_handlers is not None and isinstance(exc, HTTPException):
                    handler = status_handlers.get(exc.status_code)
                if handler is None and exception_handlers is not None:
                    handler = lookup_exc_handler(exception_handlers, exc)
                if handler is None:
                    raise exc
                if manage_mw_astack and mw_stack is None:
                    if lazy_stacks_box is not None:
                        mw_stack = lazy_stacks_box[0]
                    if mw_stack is None:
                        mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                        scope[mw_context_name] = mw_stack
                await self._handle_matched_exception(
                    exc,
                    handler,
                    scope,
                    receive,
                    send,
                    request,
                    active_started_box,
                    can_fast_create_req,
                    False,
                )
        except BaseException as mw_exc:
            if manage_mw_astack and mw_stack is None and lazy_stacks_box is not None:
                mw_stack = lazy_stacks_box[0]
            if mw_stack is not None:
                try:
                    mw_has_callbacks = bool(mw_stack.__dict__["_exit_callbacks"])
                except KeyError:
                    mw_has_callbacks = True
                if mw_has_callbacks:
                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                        mw_stack,
                        type(mw_exc),
                        mw_exc,
                        mw_exc.__traceback__,
                    ):
                        raise
                else:
                    raise
            else:
                raise
        else:
            if manage_mw_astack and mw_stack is None and lazy_stacks_box is not None:
                mw_stack = lazy_stacks_box[0]
            if mw_stack is not None:
                try:
                    mw_callbacks = mw_stack.__dict__["_exit_callbacks"]
                except KeyError:
                    await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(mw_stack, None, None, None)
                else:
                    if mw_callbacks:
                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                            mw_stack, None, None, None
                        )
        finally:
            if manage_mw_astack and (
                mw_stack is not None or previous_mw_astack is not _SCOPE_MISSING
            ):
                if previous_mw_astack is _SCOPE_MISSING:
                    scope.pop(mw_context_name, None)
                else:
                    scope[mw_context_name] = previous_mw_astack

    def _get_fallback_handler(
        self,
    ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = self._fallback_handler
        if handler is None:
            handler = _DEFAULT_GET_REQUEST_HANDLER(
                dependant=self.dependant,
                body_field=self.body_field,
                status_code=self.status_code,
                response_class=self.response_class,
                response_field=self.response_field,
                response_model_include=self.response_model_include,
                response_model_exclude=self.response_model_exclude,
                response_model_by_alias=self.response_model_by_alias,
                response_model_exclude_unset=self.response_model_exclude_unset,
                response_model_exclude_defaults=self.response_model_exclude_defaults,
                response_model_exclude_none=self.response_model_exclude_none,
                dependency_overrides_provider=self.dependency_overrides_provider,
                embed_body_fields=self.embed_body_fields,
                strict_content_type=self.strict_content_type,
                form_limits=self.form_limits,
                stream_item_field=self.stream_item_field,
                is_json_stream=self.is_json_stream,
            )
            self._fallback_handler = handler
        return handler

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.is_streaming_endpoint:
            await self._call_streaming_from_fastapi(scope, receive, send)
        else:
            await self._call_from_fastapi(scope, receive, send)

    async def _call_fallback(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        manage_mw_astack: bool,
        mw_context_name: str,
        started_box: list[bool] | None,
    ) -> None:
        fallback_app = _DEFAULT_REQUEST_RESPONSE(self._get_fallback_handler())
        if not manage_mw_astack:
            await fallback_app(scope, receive, send)
            return
        call_send: Send = (
            _FusedTrackedSend(send, started_box) if started_box is not None else send
        )
        prev_mw_fb = scope.get(mw_context_name, _SCOPE_MISSING)
        mw_stack_cls: Any = _astack_mw_mod.__dict__["AsyncExitStack"]
        try:
            async with mw_stack_cls() as mw_fb_stack:
                scope[mw_context_name] = mw_fb_stack
                await fallback_app(scope, receive, call_send)
        finally:
            if prev_mw_fb is _SCOPE_MISSING:
                scope.pop(mw_context_name, None)
            else:
                scope[mw_context_name] = prev_mw_fb

    async def _read_body_slow(
        self,
        request: Request,
        need_all_stacks: bool,
        first_message: Message | None,
        lazy_stacks_box: list[AsyncExitStack | None] | None,
        lazy_mw_context_name: str | None,
        active_started_box: list[bool],
    ) -> tuple[Any, bool, bool]:
        body_read_without_headers = False
        try:
            if first_message is not None:
                req_dict = request.__dict__
                message = first_message
                msg_type = message["type"]
                chunks: list[bytes] = []
                while True:
                    if msg_type == "http.request":
                        chunk = message.get("body", b"")
                        if not message.get("more_body", False):
                            request._stream_consumed = True
                        if chunk:
                            chunks.append(chunk)
                    elif msg_type == "http.disconnect":
                        request._is_disconnected = True
                        raise _DEFAULT_CLIENT_DISCONNECT()
                    if request._stream_consumed:
                        break
                    message = await request._receive()
                    msg_type = message["type"]
                body_bytes = b"".join(chunks)
                req_dict["_body"] = body_bytes
            else:
                body_bytes = await request.body()
            if not body_bytes:
                return Undefined, body_read_without_headers, need_all_stacks
            json_body: Any = Undefined
            if not need_all_stacks:
                if (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                ):
                    content_type_value = _get_header_value_fast(
                        request,
                        _CONTENT_TYPE_HEADER_BYTES,
                        "content-type",
                    )
                    body_read_without_headers = True
                else:
                    assert lazy_stacks_box is not None
                    _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        active_started_box,
                        False,
                    )
                    need_all_stacks = True
                    content_type_value = request.headers.get("content-type")
            else:
                content_type_value = request.headers.get("content-type")
            should_parse_json = (
                not self.actual_strict_content_type
                if not content_type_value
                else (
                    content_type_value == "application/json"
                    or _is_json_content_type(content_type_value)
                )
            )
            if should_parse_json:
                if (
                    _CAN_FAST_PARSE_REQUEST_JSON
                    and type(request) is Request
                    and Request.json is _DEFAULT_STARLETTE_REQUEST_JSON
                    and Request.body is _DEFAULT_STARLETTE_REQUEST_BODY
                    and _STARLETTE_REQUESTS_NS.get("json") is json
                    and "json" not in request.__dict__
                    and "body" not in request.__dict__
                ):
                    req_dict = request.__dict__
                    if "_json" in req_dict:
                        json_body = req_dict["_json"]
                    else:
                        json_body = json.loads(body_bytes)
                        req_dict["_json"] = json_body
                else:
                    if not need_all_stacks:
                        assert lazy_stacks_box is not None
                        _materialize_lazy_stacks(
                            request,
                            lazy_stacks_box,
                            lazy_mw_context_name,
                            active_started_box,
                            body_read_without_headers,
                        )
                        need_all_stacks = True
                        body_read_without_headers = False
                    json_body = await request.json()
            if json_body is not Undefined:
                return json_body, body_read_without_headers, need_all_stacks
            return body_bytes, body_read_without_headers, need_all_stacks
        except json.JSONDecodeError as e:
            if body_read_without_headers and "_headers" not in request.__dict__:
                if not need_all_stacks and not (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                ):
                    assert lazy_stacks_box is not None
                    _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        active_started_box,
                        False,
                    )
                    need_all_stacks = True
                _ = request.headers
            validation_error = RequestValidationError(
                [
                    {
                        "type": "json_invalid",
                        "loc": ("body", e.pos),
                        "msg": "JSON decode error",
                        "input": {},
                        "ctx": {"error": e.msg},
                    }
                ],
                body=e.doc,
                endpoint_ctx=_get_request_endpoint_context(self.dependant, request),
            )
            _validation_failed(validation_error)
            raise validation_error from e
        except HTTPException:
            raise
        except Exception as e:
            if body_read_without_headers and "_headers" not in request.__dict__:
                if not need_all_stacks and not (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                ):
                    assert lazy_stacks_box is not None
                    _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        active_started_box,
                        False,
                    )
                    need_all_stacks = True
                _ = request.headers
            if MAX_BODY_SIZE_SCOPE_KEY in request.scope and (
                error := get_body_limit_error(e)
            ):
                raise error from e
            http_error = HTTPException(
                status_code=400,
                detail="There was an error parsing the body",
            )
            raise http_error from e

    async def _read_form_body(
        self,
        request: Request,
        need_all_stacks: bool,
        lazy_stacks_box: list[AsyncExitStack | None] | None,
        lazy_mw_context_name: str | None,
        active_started_box: list[bool],
        file_stack: AsyncExitStack | None,
    ) -> tuple[Any, bool, bool]:
        scope = request.scope
        req_dict = request.__dict__
        body_read_without_headers = False
        try:
            if (
                (not need_all_stacks or _can_fast_urlencoded_form_globals())
                and type(request) is Request
                and req_dict.get("_form") is None
                and "form" not in req_dict
                and "_get_form" not in req_dict
                and "stream" not in req_dict
            ):
                ct_bytes: bytes | None = None
                ct_ok = False
                if "_headers" in req_dict:
                    hdr_obj = req_dict["_headers"]
                    if (
                        Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                        and type(hdr_obj) is _DEFAULT_HEADERS
                        and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
                        and "get" not in hdr_obj.__dict__
                        and "getlist" not in hdr_obj.__dict__
                        and "__getitem__" not in hdr_obj.__dict__
                    ):
                        ct_ok = True
                        for hk, hv in hdr_obj._list:
                            if hk == _CONTENT_TYPE_HEADER_BYTES:
                                ct_bytes = hv
                                break
                elif (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
                    and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
                    and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                    and type(scope) is dict
                ):
                    raw_h: Any = scope.get("headers", _SCOPE_MISSING)
                    if type(raw_h) is list or type(raw_h) is tuple:
                        ct_ok = True
                        for h_pair in raw_h:
                            if (
                                type(h_pair) is tuple
                                and len(h_pair) == 2
                                and type(hk := h_pair[0]) is bytes
                                and type(hv := h_pair[1]) is bytes
                            ):
                                if hk == _CONTENT_TYPE_HEADER_BYTES:
                                    ct_bytes = hv
                                    break
                            else:
                                ct_ok = False
                                break
                        if ct_ok:
                            if need_all_stacks:
                                _ = request.headers
                            else:
                                body_read_without_headers = True

                if ct_ok:
                    ct_kind = _classify_form_content_type(ct_bytes)
                    if ct_kind == 0:
                        fd_empty: Any = _DEFAULT_FORM_DATA.__new__(_DEFAULT_FORM_DATA)
                        fd_empty._dict = {}
                        fd_empty._list = []
                        req_dict["_form"] = fd_empty
                        if (
                            need_all_stacks
                            or _DEFAULT_FORM_DATA.close is not _DEFAULT_FORM_DATA_CLOSE
                            or _DEFAULT_ASYNC_EXIT_STACK.push_async_callback
                            is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                            or (
                                file_stack is not None
                                and (
                                    type(file_stack) is not _DEFAULT_ASYNC_EXIT_STACK
                                    or "push_async_callback" in file_stack.__dict__
                                )
                            )
                        ):
                            if file_stack is None:
                                if not need_all_stacks:
                                    assert lazy_stacks_box is not None
                                    _materialize_lazy_stacks(
                                        request,
                                        lazy_stacks_box,
                                        lazy_mw_context_name,
                                        active_started_box,
                                        body_read_without_headers,
                                    )
                                    file_stack = lazy_stacks_box[0]
                                    need_all_stacks = True
                                    body_read_without_headers = False
                            assert file_stack is not None
                            file_stack.push_async_callback(fd_empty.close)
                        return fd_empty, body_read_without_headers, need_all_stacks

                    if ct_kind == 1:
                        fl_overrides = self.form_limits
                        fastapi_scope: Any = (
                            scope.get(_FASTAPI_SCOPE_KEY)
                            if type(scope) is dict
                            else None
                        )
                        if fl_overrides is None and not fastapi_scope:
                            max_fields: Any = 1000
                            max_part_size: Any = 1048576
                        else:
                            fl_resolved = _resolve_form_limits(
                                fastapi_scope if fastapi_scope else {}, fl_overrides
                            )
                            max_fields = fl_resolved.get("max_fields", 1000)
                            max_part_size = fl_resolved.get("max_part_size", 1048576)

                        if isinstance(max_fields, (int, float)) and isinstance(
                            max_part_size, int
                        ):
                            if "_body" in req_dict:
                                fd = _parse_urlencoded_bytes_to_form_data(
                                    req_dict["_body"], max_fields, max_part_size, scope
                                )
                                req_dict["_form"] = fd
                            elif request._stream_consumed:
                                raise RuntimeError("Stream consumed")
                            else:
                                first_msg = await request._receive()
                                first_msg_type = first_msg["type"]
                                if (
                                    first_msg_type == "http.request"
                                    and not first_msg.get("more_body", False)
                                ):
                                    if _can_fast_urlencoded_form_globals():
                                        request._stream_consumed = True
                                        raw_b = first_msg.get("body", b"")
                                        if not raw_b:
                                            b_bytes = b""
                                        elif type(raw_b) is bytes:
                                            b_bytes = raw_b
                                        else:
                                            b_bytes = b"".join((raw_b,))
                                        fd = _parse_urlencoded_bytes_to_form_data(
                                            b_bytes, max_fields, max_part_size, scope
                                        )
                                        req_dict["_form"] = fd
                                    else:
                                        if not need_all_stacks:
                                            assert lazy_stacks_box is not None
                                            _materialize_lazy_stacks(
                                                request,
                                                lazy_stacks_box,
                                                lazy_mw_context_name,
                                                active_started_box,
                                                body_read_without_headers,
                                            )
                                            if file_stack is None:
                                                file_stack = lazy_stacks_box[0]
                                            need_all_stacks = True
                                            body_read_without_headers = False
                                        elif (
                                            body_read_without_headers
                                            and "_headers" not in req_dict
                                        ):
                                            _ = request.headers
                                            body_read_without_headers = False
                                        fp_toctou = _STARLETTE_REQUESTS_NS[
                                            "FormParser"
                                        ](
                                            request.headers,
                                            _replay_request_stream(request, first_msg),
                                            max_fields=max_fields,
                                            max_part_size=max_part_size,
                                        )
                                        mp_exc_cls_t = _STARLETTE_REQUESTS_NS[
                                            "MultiPartException"
                                        ]
                                        try:
                                            fd = await fp_toctou.parse()
                                        except mp_exc_cls_t as exc:
                                            if "app" in scope:
                                                raise _STARLETTE_REQUESTS_NS[
                                                    "HTTPException"
                                                ](
                                                    status_code=400, detail=exc.message
                                                ) from exc
                                            raise
                                        req_dict["_form"] = fd
                                elif first_msg_type == "http.disconnect":
                                    request._is_disconnected = True
                                    raise _STARLETTE_REQUESTS_NS["ClientDisconnect"]()
                                else:
                                    if not need_all_stacks:
                                        assert lazy_stacks_box is not None
                                        _materialize_lazy_stacks(
                                            request,
                                            lazy_stacks_box,
                                            lazy_mw_context_name,
                                            active_started_box,
                                            body_read_without_headers,
                                        )
                                        if file_stack is None:
                                            file_stack = lazy_stacks_box[0]
                                        need_all_stacks = True
                                        body_read_without_headers = False
                                    elif (
                                        body_read_without_headers
                                        and "_headers" not in req_dict
                                    ):
                                        _ = request.headers
                                        body_read_without_headers = False
                                    fp_mc = _STARLETTE_REQUESTS_NS["FormParser"](
                                        request.headers,
                                        _replay_request_stream(request, first_msg),
                                        max_fields=max_fields,
                                        max_part_size=max_part_size,
                                    )
                                    mp_exc_cls_m = _STARLETTE_REQUESTS_NS[
                                        "MultiPartException"
                                    ]
                                    try:
                                        fd = await fp_mc.parse()
                                    except mp_exc_cls_m as exc:
                                        if "app" in scope:
                                            raise _STARLETTE_REQUESTS_NS[
                                                "HTTPException"
                                            ](
                                                status_code=400, detail=exc.message
                                            ) from exc
                                        raise
                                    req_dict["_form"] = fd

                            if (
                                need_all_stacks
                                or _DEFAULT_FORM_DATA.close
                                is not _DEFAULT_FORM_DATA_CLOSE
                                or _DEFAULT_ASYNC_EXIT_STACK.push_async_callback
                                is not _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                                or (
                                    file_stack is not None
                                    and (
                                        type(file_stack)
                                        is not _DEFAULT_ASYNC_EXIT_STACK
                                        or "push_async_callback" in file_stack.__dict__
                                    )
                                )
                            ):
                                if file_stack is None:
                                    if not need_all_stacks:
                                        assert lazy_stacks_box is not None
                                        _materialize_lazy_stacks(
                                            request,
                                            lazy_stacks_box,
                                            lazy_mw_context_name,
                                            active_started_box,
                                            body_read_without_headers,
                                        )
                                        file_stack = lazy_stacks_box[0]
                                        need_all_stacks = True
                                        body_read_without_headers = False
                                assert file_stack is not None
                                file_stack.push_async_callback(fd.close)
                            return fd, body_read_without_headers, need_all_stacks

            # Fallback: multipart/form-data, pre-populated request._form, or monkeypatched symbols
            if not need_all_stacks:
                assert lazy_stacks_box is not None
                _materialize_lazy_stacks(
                    request,
                    lazy_stacks_box,
                    lazy_mw_context_name,
                    active_started_box,
                    body_read_without_headers,
                )
                if file_stack is None:
                    file_stack = lazy_stacks_box[0]
                need_all_stacks = True
                body_read_without_headers = False
            elif body_read_without_headers and "_headers" not in req_dict:
                _ = request.headers
                body_read_without_headers = False
            limits = _resolve_form_limits(
                scope.get(_FASTAPI_SCOPE_KEY, {}), self.form_limits
            )
            body = await request.form(**limits)
            assert file_stack is not None
            file_stack.push_async_callback(body.close)
            return body, False, need_all_stacks
        except HTTPException:
            if body_read_without_headers and "_headers" not in req_dict:
                if not need_all_stacks and not (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                ):
                    assert lazy_stacks_box is not None
                    _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        active_started_box,
                        False,
                    )
                    need_all_stacks = True
                _ = request.headers
            raise
        except Exception as e:
            if body_read_without_headers and "_headers" not in req_dict:
                if not need_all_stacks and not (
                    _CAN_FAST_HEADERS
                    and Request.headers is _DEFAULT_HTTP_CONN_HEADERS
                    and Headers is _DEFAULT_HEADERS
                    and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
                    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
                ):
                    assert lazy_stacks_box is not None
                    _materialize_lazy_stacks(
                        request,
                        lazy_stacks_box,
                        lazy_mw_context_name,
                        active_started_box,
                        False,
                    )
                    need_all_stacks = True
                _ = request.headers
            if MAX_BODY_SIZE_SCOPE_KEY in request.scope and (
                error := get_body_limit_error(e)
            ):
                raise error from e
            http_error = HTTPException(
                status_code=400,
                detail="There was an error parsing the body",
            )
            raise http_error from e

    async def _serialize_and_build_slow(
        self,
        raw_response: Any,
        request: Request | None,
        dep_response: Response | None,
        solved_bg: Any,
        scope: Scope,
        receive: Receive,
        req_send: Send,
        can_fast_create_req: bool,
        tried_fast_unannotated: bool = False,
    ) -> tuple[Any, bool, int, list[tuple[bytes, bytes]], bytes, Any]:
        dependant = self.dependant
        is_coroutine = self.is_coroutine
        default_status_code = self.default_status_code
        response_field = self.response_field
        use_dump_json = self.use_dump_json
        actual_response_class = self.actual_response_class
        dep_raw_headers: list[tuple[bytes, bytes]] | None = None
        dep_fast_status: int = (
            default_status_code if default_status_code is not None else 200
        )
        dep_sc_snap: Any = None
        dep_headers_obj_snap: Any = None
        if dep_response is None:
            dep_fast_ok = self.skip_static_body_allowed_check
        else:
            dep_dict = dep_response.__dict__
            dep_sc = dep_response.status_code
            dep_sc_snap = dep_sc
            eff_sc = (
                dep_sc
                if dep_sc
                else (
                    default_status_code
                    if default_status_code
                    else (dep_sc if dep_sc is not None else 200)
                )
            )
            if (
                type(dep_response) is _DEFAULT_STARLETTE_RESPONSE
                and "headers" not in dep_dict
                and type(eff_sc) is int
                and eff_sc >= 200
                and eff_sc not in (204, 205, 304)
            ):
                dep_headers_obj = dep_dict.get("_headers")
                dep_headers_obj_snap = dep_headers_obj
                if dep_headers_obj is None:
                    raw_h_candidate: Any = dep_response.raw_headers
                elif type(dep_headers_obj) is MutableHeaders:
                    raw_h_candidate = dep_headers_obj._list
                else:
                    raw_h_candidate = None
                if type(raw_h_candidate) is list:
                    dep_fast_ok = True
                    dep_fast_status = eff_sc
                    dep_raw_headers = raw_h_candidate
                else:
                    dep_fast_ok = False
            else:
                dep_fast_ok = False

        fast_json_bytes: bytes | None = None
        can_fast_unannotated = (
            response_field is None
            and is_coroutine
            and dep_fast_ok
            and _CAN_FAST_UNANNOTATED_JSON_RESPONSE
            and serialize_response is _DEFAULT_SERIALIZE_RESPONSE
            and jsonable_encoder is _DEFAULT_JSONABLE_ENCODER
            and actual_response_class is _DEFAULT_JSON_RESPONSE
            and JSONResponse is _DEFAULT_JSON_RESPONSE
            and JSONResponse.__new__ is object.__new__
            and Response.__init__ is _DEFAULT_RESPONSE_INIT
            and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
            and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
            and JSONResponse.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
            and JSONResponse.media_type == "application/json"
            and JSONResponse.charset == "utf-8"
            and _STARLETTE_RESPONSES_NS.get("json") is json
            and json.dumps is _DEFAULT_JSON_DUMPS
            and json.JSONEncoder is _DEFAULT_JSON_ENCODER
            and json.JSONEncoder.__new__ is object.__new__
            and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
            and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
            and json.JSONEncoder.iterencode is _DEFAULT_JSON_ENCODER_ITERENCODE
            and json.JSONEncoder.default is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
            and _JSON_ENCODER_NS.get("c_make_encoder") is _DEFAULT_C_MAKE_ENCODER
            and _JSON_ENCODER_NS.get("encode_basestring") is _DEFAULT_ENCODE_BASESTRING
        )
        ser_cm: Any = None
        if _telemetry_api._active_telemetry_count:
            ser_cm = _operation(name="serialization", function=dependant.call)
            ser_cm.__enter__()
        try:
            if can_fast_unannotated and not tried_fast_unannotated:
                fast_json_bytes = _try_serialize_unannotated_json_bytes(raw_response)
            if fast_json_bytes is None:
                try:
                    if (
                        is_coroutine
                        and serialize_response is _DEFAULT_SERIALIZE_RESPONSE
                    ):
                        if response_field is not None:
                            if (
                                use_dump_json
                                and ser_cm is None
                                and _CAN_FAST_STREAM_ITEM_FIELD
                                and type(response_field) is ModelField
                                and ModelField.validate is _DEFAULT_MODEL_FIELD_VALIDATE
                                and ModelField.serialize_json
                                is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
                                and "validate" not in response_field.__dict__
                                and "serialize_json" not in response_field.__dict__
                                and type(response_field._type_adapter) is TypeAdapter
                                and TypeAdapter.validate_python
                                is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                                and TypeAdapter.dump_json
                                is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                                and "validate_python"
                                not in response_field._type_adapter.__dict__
                                and "dump_json"
                                not in response_field._type_adapter.__dict__
                            ):
                                ta = response_field._type_adapter
                                resp_errors: list[dict[str, Any]] | None = None
                                try:
                                    validated_resp = ta.validator.validate_python(
                                        raw_response,
                                        from_attributes=True,
                                    )
                                except ValidationError as exc:
                                    resp_errors = _regenerate_error_with_loc(
                                        errors=exc.errors(include_url=False),
                                        loc_prefix=_RESPONSE_LOC,
                                    )
                                if resp_errors is not None:
                                    if request is None:
                                        request = _create_request_obj(
                                            scope,
                                            receive,
                                            req_send,
                                            can_fast_create_req,
                                        )
                                    raise ResponseValidationError(
                                        errors=resp_errors,
                                        body=raw_response,
                                        endpoint_ctx=_get_request_endpoint_context(
                                            dependant, request
                                        ),
                                    )
                                if self.default_stream_ser_flags:
                                    content = ta.serializer.to_json(
                                        validated_resp, by_alias=True
                                    )
                                else:
                                    content = ta.serializer.to_json(
                                        validated_resp,
                                        include=self.response_model_include,
                                        exclude=self.response_model_exclude,
                                        by_alias=self.response_model_by_alias,
                                        exclude_unset=self.response_model_exclude_unset,
                                        exclude_defaults=self.response_model_exclude_defaults,
                                        exclude_none=self.response_model_exclude_none,
                                    )
                            else:
                                content = _validate_and_serialize_response(
                                    field=response_field,
                                    response_content=raw_response,
                                    include=self.response_model_include,
                                    exclude=self.response_model_exclude,
                                    by_alias=self.response_model_by_alias,
                                    exclude_unset=self.response_model_exclude_unset,
                                    exclude_defaults=self.response_model_exclude_defaults,
                                    exclude_none=self.response_model_exclude_none,
                                    endpoint_ctx=None,
                                    dump_json=use_dump_json,
                                )
                        else:
                            content = jsonable_encoder(raw_response)
                    else:
                        content = await serialize_response(
                            field=response_field,
                            response_content=raw_response,
                            include=self.response_model_include,
                            exclude=self.response_model_exclude,
                            by_alias=self.response_model_by_alias,
                            exclude_unset=self.response_model_exclude_unset,
                            exclude_defaults=self.response_model_exclude_defaults,
                            exclude_none=self.response_model_exclude_none,
                            is_coroutine=is_coroutine,
                            dump_json=use_dump_json,
                        )
                except ResponseValidationError as exc:
                    if not exc.endpoint_ctx:
                        if request is None:
                            request = _create_request_obj(
                                scope, receive, req_send, can_fast_create_req
                            )
                        raise ResponseValidationError(
                            errors=exc.errors(),
                            body=exc.body,
                            endpoint_ctx=_get_request_endpoint_context(
                                dependant, request
                            ),
                        ) from None
                    raise
        except BaseException as ser_exc:
            if ser_cm is not None:
                if not ser_cm.__exit__(type(ser_exc), ser_exc, ser_exc.__traceback__):
                    raise
            else:
                raise
        else:
            if ser_cm is not None:
                ser_cm.__exit__(None, None, None)

        if (
            fast_json_bytes is None
            and can_fast_unannotated
            and _CAN_FAST_C_JSON_HTTP
            and JSONResponse is _DEFAULT_JSON_RESPONSE
            and JSONResponse.__new__ is object.__new__
            and Response.__init__ is _DEFAULT_RESPONSE_INIT
            and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
            and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
            and JSONResponse.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
            and JSONResponse.media_type == "application/json"
            and JSONResponse.charset == "utf-8"
            and _STARLETTE_RESPONSES_NS.get("json") is json
            and json.dumps is _DEFAULT_JSON_DUMPS
            and json.JSONEncoder is _DEFAULT_JSON_ENCODER
            and json.JSONEncoder.__new__ is object.__new__
            and json.JSONEncoder.__init__ is _DEFAULT_JSON_ENCODER_INIT
            and json.JSONEncoder.encode is _DEFAULT_JSON_ENCODER_ENCODE
            and json.JSONEncoder.iterencode is _DEFAULT_JSON_ENCODER_ITERENCODE
            and json.JSONEncoder.default is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
            and _JSON_ENCODER_NS.get("c_make_encoder") is _DEFAULT_C_MAKE_ENCODER
            and _JSON_ENCODER_NS.get("encode_basestring") is _DEFAULT_ENCODE_BASESTRING
            and (
                dep_response is None
                or (
                    dep_response.status_code == dep_sc_snap
                    and type(dep_response.status_code) is type(dep_sc_snap)
                    and "headers" not in dep_response.__dict__
                    and dep_response.__dict__.get("_headers") is dep_headers_obj_snap
                    and (
                        dep_headers_obj_snap._list is dep_raw_headers
                        if dep_headers_obj_snap is not None
                        else dep_response.raw_headers is dep_raw_headers
                    )
                )
            )
        ):
            fast_json_bytes = _encode_http_json_bytes_with_markers(content)

        if fast_json_bytes is not None:
            n_fjb_s = len(fast_json_bytes)
            fast_resp_headers: list[tuple[bytes, bytes]] = [
                (
                    b"content-length",
                    _CONTENT_LENGTH_BYTES[n_fjb_s]
                    if n_fjb_s < 4096
                    else str(n_fjb_s).encode("latin-1"),
                ),
                (b"content-type", b"application/json"),
            ]
            if dep_raw_headers:
                fast_resp_headers.extend(dep_raw_headers)
            if JSONResponse.__call__ is _DEFAULT_STARLETTE_RESPONSE_CALL:
                return (
                    _SCOPE_MISSING,
                    True,
                    dep_fast_status,
                    fast_resp_headers,
                    fast_json_bytes,
                    solved_bg,
                )
            fast_resp = _DEFAULT_JSON_RESPONSE.__new__(_DEFAULT_JSON_RESPONSE)
            fast_resp.status_code = dep_fast_status
            fast_resp.background = solved_bg
            fast_resp.body = fast_json_bytes
            fast_resp.raw_headers = fast_resp_headers
            return fast_resp, False, 200, [], b"", None

        if (
            use_dump_json
            and dep_fast_ok
            and _CAN_FAST_STARLETTE_RESPONSE
            and Response is _DEFAULT_STARLETTE_RESPONSE
            and Response.__new__ is object.__new__
            and Response.__init__ is _DEFAULT_RESPONSE_INIT
            and Response.render is _DEFAULT_STARLETTE_RESPONSE_RENDER
            and Response.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
            and type(content) is bytes
            and (
                dep_response is None
                or (
                    dep_response.status_code == dep_sc_snap
                    and type(dep_response.status_code) is type(dep_sc_snap)
                    and "headers" not in dep_response.__dict__
                    and dep_response.__dict__.get("_headers") is dep_headers_obj_snap
                    and (
                        dep_headers_obj_snap._list is dep_raw_headers
                        if dep_headers_obj_snap is not None
                        else dep_response.raw_headers is dep_raw_headers
                    )
                )
            )
        ):
            n_cb_s = len(content)
            fast_plain_headers: list[tuple[bytes, bytes]] = [
                (
                    b"content-length",
                    _CONTENT_LENGTH_BYTES[n_cb_s]
                    if n_cb_s < 4096
                    else str(n_cb_s).encode("latin-1"),
                ),
                (b"content-type", b"application/json"),
            ]
            if dep_raw_headers:
                fast_plain_headers.extend(dep_raw_headers)
            if Response.__call__ is _DEFAULT_STARLETTE_RESPONSE_CALL:
                return (
                    _SCOPE_MISSING,
                    True,
                    dep_fast_status,
                    fast_plain_headers,
                    content,
                    solved_bg,
                )
            fast_plain = _DEFAULT_STARLETTE_RESPONSE.__new__(
                _DEFAULT_STARLETTE_RESPONSE
            )
            fast_plain.status_code = dep_fast_status
            fast_plain.media_type = "application/json"
            fast_plain.background = solved_bg
            fast_plain.body = content
            fast_plain.raw_headers = fast_plain_headers
            return fast_plain, False, 200, [], b"", None

        if dep_response is None:
            if use_dump_json:
                if default_status_code is not None:
                    resp: Response = Response(
                        content=content,
                        media_type="application/json",
                        status_code=default_status_code,
                        background=solved_bg,
                    )
                else:
                    resp = Response(
                        content=content,
                        media_type="application/json",
                        background=solved_bg,
                    )
            else:
                if default_status_code is not None:
                    resp = actual_response_class(
                        content,
                        status_code=default_status_code,
                        background=solved_bg,
                    )
                else:
                    resp = actual_response_class(
                        content,
                        background=solved_bg,
                    )
            if (
                not self.skip_static_body_allowed_check
                and not is_body_allowed_for_status_code(resp.status_code)
            ):
                resp.body = b""
            return resp, False, 200, [], b"", None

        response_args = _build_response_args_from_parts(
            status_code=self.status_code,
            background_tasks=solved_bg,
            dep_response=dep_response,
        )
        if use_dump_json:
            resp = Response(
                content=content,
                media_type="application/json",
                **response_args,
            )
        else:
            resp = actual_response_class(content, **response_args)
        if not is_body_allowed_for_status_code(resp.status_code):
            resp.body = b""
        resp.headers.raw.extend(dep_response.headers.raw)
        return resp, False, 200, [], b"", None

    async def _handle_matched_exception(
        self,
        exc: Exception,
        handler: Any,
        scope: Scope,
        receive: Receive,
        send: Send,
        request: Request | None,
        active_started_box: list[bool],
        can_fast_create_req: bool,
        body_read_without_headers: bool,
    ) -> None:
        if active_started_box[0]:
            raise RuntimeError(
                "Caught handled exception, but response already started."
            ) from exc
        ts_exc = _FusedTrackedSend(send, active_started_box)
        if request is None:
            request = _create_request_obj(scope, receive, ts_exc, can_fast_create_req)
        else:
            request._send = ts_exc
            if body_read_without_headers and "_headers" not in request.__dict__:
                _ = request.headers
        if is_async_callable(handler):
            exc_response = await handler(request, exc)
        else:
            exc_response = await run_in_threadpool(handler, request, exc)
        if exc_response is not None:
            await exc_response(scope, receive, ts_exc)
        exc.__traceback__ = None

    async def _call_from_fastapi(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        manage_mw_astack: bool = False,
        mw_context_name: str = "fastapi_middleware_astack",
        started_box: list[bool] | None = None,
        trusted_from_fastapi: bool = False,
        exc_handlers_tuple: tuple[Any, Any] | None = None,
    ) -> None:
        lookup_exc_handler = _DEFAULT_LOOKUP_EXCEPTION_HANDLER
        try:
            fast_entry_ok = (
                _CAN_FAST_REQUEST_RESPONSE
                and lookup_exc_handler is not None
                and wrap_app_handling_exceptions
                is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
                and _STARLETTE_EXC_HANDLER_NS["HTTPException"] is HTTPException
                and _STARLETTE_EXC_HANDLER_NS["_lookup_exception_handler"]
                is lookup_exc_handler
                and _STARLETTE_EXC_HANDLER_NS["is_async_callable"] is is_async_callable
                and _STARLETTE_EXC_HANDLER_NS["run_in_threadpool"] is run_in_threadpool
                and _CAN_FAST_EXIT_EMPTY_ASTACK
                and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                and (
                    trusted_from_fastapi
                    or (
                        _DEFAULT_ASYNC_EXIT_STACK.__new__ is object.__new__
                        and _DEFAULT_ASYNC_EXIT_STACK.__init__
                        is _DEFAULT_ASYNC_EXIT_STACK_INIT
                        and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                        is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                        is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                        and scope["type"] == "http"
                    )
                )
            )
        except KeyError:
            fast_entry_ok = False
        if lookup_exc_handler is None or not fast_entry_ok:
            await self._call_fallback(
                scope,
                receive,
                send,
                manage_mw_astack,
                mw_context_name,
                started_box,
            )
            return

        if exc_handlers_tuple is not None:
            exception_handlers, status_handlers = exc_handlers_tuple
        else:
            try:
                exception_handlers, status_handlers = scope[
                    "starlette.exception_handlers"
                ]
            except KeyError:
                exception_handlers, status_handlers = None, None

        previous_mw_astack = (
            scope.get(mw_context_name, _SCOPE_MISSING)
            if manage_mw_astack
            else _SCOPE_MISSING
        )
        previous_inner_astack = scope.get("fastapi_inner_astack", _SCOPE_MISSING)
        previous_function_astack = scope.get("fastapi_function_astack", _SCOPE_MISSING)

        dependant = self.dependant
        root_rt = dependant._runtime_cache
        cached_plan: _CompiledSolvePlan | None = None
        if (
            root_rt is not None
            and type(p := root_rt.solve_plan) is _CompiledSolvePlan
            and p.plan_version == _dep_models._DEPENDANT_PLAN_VERSION
            and (not p.untracked_lists or _plan_is_valid(p))
        ):
            cached_plan = p

        dep_overrides_provider = self.dependency_overrides_provider
        overrides = (
            dep_overrides_provider.dependency_overrides
            if dep_overrides_provider and cached_plan is not None and cached_plan.steps
            else None
        )
        use_fallback_handler = bool(_telemetry_api._active_telemetry_count)
        can_use_fused_plan = (
            not use_fallback_handler
            and solve_dependencies is _DEFAULT_SOLVE_DEPENDENCIES
            and cached_plan is not None
            and (overrides is None or (type(overrides) is dict and not overrides))
        )
        can_fast_create_req = (
            _CAN_FAST_CREATE_REQUEST
            and Request is _DEFAULT_STARLETTE_REQUEST
            and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
            and _DEFAULT_STARLETTE_REQUEST.__init__ is _DEFAULT_STARLETTE_REQUEST_INIT
            and _DEFAULT_HTTP_CONNECTION.__init__ is _DEFAULT_HTTP_CONNECTION_INIT
        )
        body_field = self.body_field
        need_all_stacks = (
            not can_use_fused_plan
            or cached_plan is None
            or type(scope) is not dict
            or cached_plan.exposes_connection_to_user
            or previous_mw_astack is not _SCOPE_MISSING
            or previous_inner_astack is not _SCOPE_MISSING
            or previous_function_astack is not _SCOPE_MISSING
            or not can_fast_create_req
            or Request.headers is not _DEFAULT_HTTP_CONN_HEADERS
            or Request.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
            or Request.cookies is not _DEFAULT_HTTP_CONN_COOKIES
            or Request.path_params is not _DEFAULT_HTTP_CONN_PATH_PARAMS
            or not _CAN_FAST_HEADERS
            or Headers is not _DEFAULT_HEADERS
            or _DEFAULT_HEADERS.__init__ is not _DEFAULT_HEADERS_INIT
            or _STARLETTE_REQ_QP_NS.get("Headers") is not _DEFAULT_HEADERS
            or not _CAN_FAST_QUERY_PARAMS
            or _DEFAULT_QUERY_PARAMS.__init__ is not _DEFAULT_QUERY_PARAMS_INIT
            or _STARLETTE_REQ_QP_NS.get("QueryParams") is not _DEFAULT_QUERY_PARAMS
            or (
                body_field is not None
                and (
                    not (
                        _can_fast_urlencoded_form_globals()
                        and _DEFAULT_ASYNC_EXIT_STACK.push_async_callback
                        is _DEFAULT_ASYNC_EXIT_STACK_PUSH_ASYNC_CALLBACK
                    )
                    if self.is_body_form
                    else not (
                        _CAN_FAST_READ_REQUEST_BODY
                        and _CAN_FAST_PARSE_REQUEST_JSON
                        and Request.body is _DEFAULT_STARLETTE_REQUEST_BODY
                        and Request.stream is _DEFAULT_STARLETTE_REQUEST_STREAM
                        and Request.json is _DEFAULT_STARLETTE_REQUEST_JSON
                        and _STARLETTE_REQUESTS_NS.get("ClientDisconnect")
                        is _DEFAULT_CLIENT_DISCONNECT
                        and _STARLETTE_REQUESTS_NS.get("json") is json
                    )
                )
            )
        )

        active_started_box = started_box if started_box is not None else [False]
        req_send: Send = (
            _FusedTrackedSend(send, active_started_box) if need_all_stacks else send
        )
        request: Request | None = None
        body_read_without_headers = False
        lazy_stacks_box: list[AsyncExitStack | None] | None = None
        mw_stack: AsyncExitStack | None = None
        request_stack: AsyncExitStack | None = None
        function_stack: AsyncExitStack | None = None

        try:
            if need_all_stacks and manage_mw_astack:
                mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                scope[mw_context_name] = mw_stack
            if (
                not need_all_stacks
                and body_field is None
                and cached_plan is not None
                and not cached_plan.needs_request
            ):
                request = None
            elif can_fast_create_req:
                request = _DEFAULT_STARLETTE_REQUEST.__new__(_DEFAULT_STARLETTE_REQUEST)
                request.scope = scope
                request._receive = receive
                request._send = req_send
                request._stream_consumed = False
                request._is_disconnected = False
                request._form = None
            else:
                request = Request(scope, receive, req_send)
            try:
                response_awaited = False
                try:
                    if need_all_stacks or (
                        cached_plan is not None
                        and (
                            cached_plan.has_request_gen or cached_plan.has_function_gen
                        )
                    ):
                        request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                        scope["fastapi_inner_astack"] = request_stack
                    try:
                        response: Any = _SCOPE_MISSING
                        has_fast_inline = False
                        fast_inline_status: int = 200
                        fast_inline_headers: list[tuple[bytes, bytes]] = []
                        fast_inline_body: bytes = b""
                        fast_inline_bg: Any = None
                        try:
                            if need_all_stacks or (
                                cached_plan is not None and cached_plan.has_function_gen
                            ):
                                function_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                scope["fastapi_function_astack"] = function_stack
                            try:
                                if not manage_mw_astack:
                                    file_stack = scope.get("fastapi_middleware_astack")
                                    assert isinstance(file_stack, AsyncExitStack), (
                                        "fastapi_middleware_astack not found in request scope"
                                    )
                                if use_fallback_handler:
                                    assert request is not None
                                    response = await self._get_fallback_handler()(
                                        request
                                    )
                                else:
                                    body: Any = Undefined
                                    if body_field is not None:
                                        assert request is not None
                                        req_dict = request.__dict__
                                        if self.is_body_form:
                                            if (
                                                not need_all_stacks
                                                and lazy_stacks_box is None
                                            ):
                                                lazy_stacks_box = [
                                                    mw_stack,
                                                    request_stack,
                                                    function_stack,
                                                ]
                                            (
                                                body,
                                                body_read_without_headers,
                                                need_all_stacks,
                                            ) = await self._read_form_body(
                                                request,
                                                need_all_stacks,
                                                lazy_stacks_box,
                                                mw_context_name
                                                if manage_mw_astack
                                                else None,
                                                active_started_box,
                                                mw_stack
                                                if manage_mw_astack
                                                else scope.get(
                                                    "fastapi_middleware_astack"
                                                ),
                                            )
                                            if lazy_stacks_box is not None:
                                                mw_stack = lazy_stacks_box[0]
                                                request_stack = lazy_stacks_box[1]
                                                function_stack = lazy_stacks_box[2]
                                        elif not need_all_stacks or (
                                            _CAN_FAST_READ_REQUEST_BODY
                                            and _CAN_FAST_PARSE_REQUEST_JSON
                                            and type(request) is Request
                                            and Request.body
                                            is _DEFAULT_STARLETTE_REQUEST_BODY
                                            and Request.stream
                                            is _DEFAULT_STARLETTE_REQUEST_STREAM
                                            and Request.json
                                            is _DEFAULT_STARLETTE_REQUEST_JSON
                                            and _STARLETTE_REQUESTS_NS.get(
                                                "ClientDisconnect"
                                            )
                                            is _DEFAULT_CLIENT_DISCONNECT
                                            and _STARLETTE_REQUESTS_NS.get("json")
                                            is json
                                            and "_body" not in req_dict
                                            and "body" not in req_dict
                                            and "stream" not in req_dict
                                            and "json" not in req_dict
                                            and not request._stream_consumed
                                        ):
                                            try:
                                                first_msg = await request._receive()
                                                first_msg_type = first_msg["type"]
                                                is_single_chunk = (
                                                    first_msg_type == "http.request"
                                                    and not first_msg.get(
                                                        "more_body", False
                                                    )
                                                )
                                                if is_single_chunk:
                                                    request._stream_consumed = True
                                                    raw_body = first_msg.get(
                                                        "body", b""
                                                    )
                                                    if not raw_body:
                                                        body_bytes = b""
                                                    elif type(raw_body) is bytes:
                                                        body_bytes = raw_body
                                                    else:
                                                        body_bytes = b"".join(
                                                            (raw_body,)
                                                        )
                                                    req_dict["_body"] = body_bytes
                                            except HTTPException:
                                                raise
                                            except Exception as e:
                                                if (
                                                    MAX_BODY_SIZE_SCOPE_KEY
                                                    in request.scope
                                                    and (
                                                        error := get_body_limit_error(e)
                                                    )
                                                ):
                                                    raise error from e
                                                raise HTTPException(
                                                    status_code=400,
                                                    detail="There was an error parsing the body",
                                                ) from e
                                            if is_single_chunk:
                                                if body_bytes:
                                                    try:
                                                        if not need_all_stacks:
                                                            if (
                                                                _CAN_FAST_HEADERS
                                                                and Request.headers
                                                                is _DEFAULT_HTTP_CONN_HEADERS
                                                                and Headers
                                                                is _DEFAULT_HEADERS
                                                                and _DEFAULT_HEADERS.__init__
                                                                is _DEFAULT_HEADERS_INIT
                                                                and _DEFAULT_HEADERS.__getitem__
                                                                is _DEFAULT_HEADERS_GETITEM
                                                                and _DEFAULT_HEADERS.getlist
                                                                is _DEFAULT_HEADERS_GETLIST
                                                                and _DEFAULT_HEADERS.get
                                                                is _DEFAULT_HEADERS_GET
                                                                and _STARLETTE_REQ_QP_NS.get(
                                                                    "Headers"
                                                                )
                                                                is _DEFAULT_HEADERS
                                                            ):
                                                                if (
                                                                    "_headers"
                                                                    not in req_dict
                                                                ):
                                                                    raw_h_ct: Any = (
                                                                        scope.get(
                                                                            "headers",
                                                                            _SCOPE_MISSING,
                                                                        )
                                                                        if type(scope)
                                                                        is dict
                                                                        else _SCOPE_MISSING
                                                                    )
                                                                    inline_ct_ok = False
                                                                    ct_val = None
                                                                    if (
                                                                        type(raw_h_ct)
                                                                        is list
                                                                        or type(
                                                                            raw_h_ct
                                                                        )
                                                                        is tuple
                                                                    ):
                                                                        inline_ct_ok = (
                                                                            True
                                                                        )
                                                                        for (
                                                                            h_pair
                                                                        ) in raw_h_ct:
                                                                            if (
                                                                                type(
                                                                                    h_pair
                                                                                )
                                                                                is tuple
                                                                                and len(
                                                                                    h_pair
                                                                                )
                                                                                == 2
                                                                                and type(
                                                                                    hk
                                                                                    := h_pair[
                                                                                        0
                                                                                    ]
                                                                                )
                                                                                is bytes
                                                                                and type(
                                                                                    hv
                                                                                    := h_pair[
                                                                                        1
                                                                                    ]
                                                                                )
                                                                                is bytes
                                                                            ):
                                                                                if (
                                                                                    hk
                                                                                    == _CONTENT_TYPE_HEADER_BYTES
                                                                                ):
                                                                                    ct_val = hv.decode(
                                                                                        "latin-1"
                                                                                    )
                                                                                    break
                                                                            else:
                                                                                inline_ct_ok = False
                                                                                break
                                                                    if inline_ct_ok:
                                                                        body_read_without_headers = True
                                                                    else:
                                                                        if (
                                                                            lazy_stacks_box
                                                                            is None
                                                                        ):
                                                                            lazy_stacks_box = [
                                                                                mw_stack,
                                                                                request_stack,
                                                                                function_stack,
                                                                            ]
                                                                        (
                                                                            request_stack,
                                                                            function_stack,
                                                                        ) = _materialize_lazy_stacks(
                                                                            request,
                                                                            lazy_stacks_box,
                                                                            mw_context_name
                                                                            if manage_mw_astack
                                                                            else None,
                                                                            active_started_box,
                                                                            False,
                                                                        )
                                                                        mw_stack = lazy_stacks_box[
                                                                            0
                                                                        ]
                                                                        need_all_stacks = True
                                                                        ct_val = request.headers.get(
                                                                            "content-type"
                                                                        )
                                                                else:
                                                                    ct_val = _get_header_value_fast(
                                                                        request,
                                                                        _CONTENT_TYPE_HEADER_BYTES,
                                                                        "content-type",
                                                                    )
                                                            else:
                                                                if (
                                                                    lazy_stacks_box
                                                                    is None
                                                                ):
                                                                    lazy_stacks_box = [
                                                                        mw_stack,
                                                                        request_stack,
                                                                        function_stack,
                                                                    ]
                                                                (
                                                                    request_stack,
                                                                    function_stack,
                                                                ) = _materialize_lazy_stacks(
                                                                    request,
                                                                    lazy_stacks_box,
                                                                    mw_context_name
                                                                    if manage_mw_astack
                                                                    else None,
                                                                    active_started_box,
                                                                    False,
                                                                )
                                                                mw_stack = (
                                                                    lazy_stacks_box[0]
                                                                )
                                                                need_all_stacks = True
                                                                ct_val = (
                                                                    request.headers.get(
                                                                        "content-type"
                                                                    )
                                                                )
                                                        else:
                                                            ct_val = (
                                                                request.headers.get(
                                                                    "content-type"
                                                                )
                                                            )
                                                        should_parse_json = (
                                                            not self.actual_strict_content_type
                                                            if not ct_val
                                                            else (
                                                                ct_val
                                                                == "application/json"
                                                                or _is_json_content_type(
                                                                    ct_val
                                                                )
                                                            )
                                                        )
                                                        if should_parse_json:
                                                            if (
                                                                _CAN_FAST_PARSE_REQUEST_JSON
                                                                and type(request)
                                                                is Request
                                                                and Request.json
                                                                is _DEFAULT_STARLETTE_REQUEST_JSON
                                                                and Request.body
                                                                is _DEFAULT_STARLETTE_REQUEST_BODY
                                                                and _STARLETTE_REQUESTS_NS.get(
                                                                    "json"
                                                                )
                                                                is json
                                                                and "json"
                                                                not in req_dict
                                                                and "body"
                                                                not in req_dict
                                                            ):
                                                                if "_json" in req_dict:
                                                                    body = req_dict[
                                                                        "_json"
                                                                    ]
                                                                else:
                                                                    body = json.loads(
                                                                        body_bytes
                                                                    )
                                                                    req_dict[
                                                                        "_json"
                                                                    ] = body
                                                            else:
                                                                if not need_all_stacks:
                                                                    if (
                                                                        lazy_stacks_box
                                                                        is None
                                                                    ):
                                                                        lazy_stacks_box = [
                                                                            mw_stack,
                                                                            request_stack,
                                                                            function_stack,
                                                                        ]
                                                                    (
                                                                        request_stack,
                                                                        function_stack,
                                                                    ) = _materialize_lazy_stacks(
                                                                        request,
                                                                        lazy_stacks_box,
                                                                        mw_context_name
                                                                        if manage_mw_astack
                                                                        else None,
                                                                        active_started_box,
                                                                        body_read_without_headers,
                                                                    )
                                                                    mw_stack = (
                                                                        lazy_stacks_box[
                                                                            0
                                                                        ]
                                                                    )
                                                                    need_all_stacks = (
                                                                        True
                                                                    )
                                                                    body_read_without_headers = False
                                                                body = (
                                                                    await request.json()
                                                                )
                                                        else:
                                                            body = body_bytes
                                                    except json.JSONDecodeError as e:
                                                        validation_error = RequestValidationError(
                                                            [
                                                                {
                                                                    "type": "json_invalid",
                                                                    "loc": (
                                                                        "body",
                                                                        e.pos,
                                                                    ),
                                                                    "msg": "JSON decode error",
                                                                    "input": {},
                                                                    "ctx": {
                                                                        "error": e.msg
                                                                    },
                                                                }
                                                            ],
                                                            body=e.doc,
                                                            endpoint_ctx=_get_request_endpoint_context(
                                                                dependant, request
                                                            ),
                                                        )
                                                        _validation_failed(
                                                            validation_error
                                                        )
                                                        raise validation_error from e
                                                    except HTTPException:
                                                        raise
                                                    except Exception as e:
                                                        if (
                                                            MAX_BODY_SIZE_SCOPE_KEY
                                                            in request.scope
                                                            and (
                                                                error
                                                                := get_body_limit_error(
                                                                    e
                                                                )
                                                            )
                                                        ):
                                                            raise error from e
                                                        raise HTTPException(
                                                            status_code=400,
                                                            detail="There was an error parsing the body",
                                                        ) from e
                                            else:
                                                if (
                                                    not need_all_stacks
                                                    and lazy_stacks_box is None
                                                ):
                                                    lazy_stacks_box = [
                                                        mw_stack,
                                                        request_stack,
                                                        function_stack,
                                                    ]
                                                (
                                                    body,
                                                    body_read_without_headers,
                                                    need_all_stacks,
                                                ) = await self._read_body_slow(
                                                    request,
                                                    need_all_stacks,
                                                    first_msg,
                                                    lazy_stacks_box,
                                                    mw_context_name
                                                    if manage_mw_astack
                                                    else None,
                                                    active_started_box,
                                                )
                                                if lazy_stacks_box is not None:
                                                    mw_stack = lazy_stacks_box[0]
                                                    request_stack = lazy_stacks_box[1]
                                                    function_stack = lazy_stacks_box[2]
                                        else:
                                            if (
                                                not need_all_stacks
                                                and lazy_stacks_box is None
                                            ):
                                                lazy_stacks_box = [
                                                    mw_stack,
                                                    request_stack,
                                                    function_stack,
                                                ]
                                            (
                                                body,
                                                body_read_without_headers,
                                                need_all_stacks,
                                            ) = await self._read_body_slow(
                                                request,
                                                need_all_stacks,
                                                None,
                                                lazy_stacks_box,
                                                mw_context_name
                                                if manage_mw_astack
                                                else None,
                                                active_started_box,
                                            )
                                            if lazy_stacks_box is not None:
                                                mw_stack = lazy_stacks_box[0]
                                                request_stack = lazy_stacks_box[1]
                                                function_stack = lazy_stacks_box[2]
                                        # Re-validate dynamic state after async body read
                                        # to prevent TOCTOU races across await receive().
                                        if can_use_fused_plan:
                                            assert cached_plan is not None
                                            overrides = (
                                                dep_overrides_provider.dependency_overrides
                                                if dep_overrides_provider
                                                and cached_plan.steps
                                                else None
                                            )
                                            if (
                                                _telemetry_api._active_telemetry_count
                                                or solve_dependencies
                                                is not _DEFAULT_SOLVE_DEPENDENCIES
                                                or cached_plan.plan_version
                                                != _dep_models._DEPENDANT_PLAN_VERSION
                                                or (
                                                    cached_plan.untracked_lists
                                                    and not _plan_is_valid(cached_plan)
                                                )
                                                or not (
                                                    overrides is None
                                                    or (
                                                        type(overrides) is dict
                                                        and not overrides
                                                    )
                                                )
                                                or Request.headers
                                                is not _DEFAULT_HTTP_CONN_HEADERS
                                                or Request.query_params
                                                is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
                                                or Request.cookies
                                                is not _DEFAULT_HTTP_CONN_COOKIES
                                                or Request.path_params
                                                is not _DEFAULT_HTTP_CONN_PATH_PARAMS
                                                or not _CAN_FAST_HEADERS
                                                or Headers is not _DEFAULT_HEADERS
                                                or _DEFAULT_HEADERS.__init__
                                                is not _DEFAULT_HEADERS_INIT
                                                or _STARLETTE_REQ_QP_NS.get("Headers")
                                                is not _DEFAULT_HEADERS
                                                or not _CAN_FAST_QUERY_PARAMS
                                                or _DEFAULT_QUERY_PARAMS.__init__
                                                is not _DEFAULT_QUERY_PARAMS_INIT
                                                or _STARLETTE_REQ_QP_NS.get(
                                                    "QueryParams"
                                                )
                                                is not _DEFAULT_QUERY_PARAMS
                                            ):
                                                can_use_fused_plan = False
                                                if not need_all_stacks:
                                                    if lazy_stacks_box is None:
                                                        lazy_stacks_box = [
                                                            mw_stack,
                                                            request_stack,
                                                            function_stack,
                                                        ]
                                                    (
                                                        request_stack,
                                                        function_stack,
                                                    ) = _materialize_lazy_stacks(
                                                        request,
                                                        lazy_stacks_box,
                                                        mw_context_name
                                                        if manage_mw_astack
                                                        else None,
                                                        active_started_box,
                                                        body_read_without_headers,
                                                    )
                                                    mw_stack = lazy_stacks_box[0]
                                                    need_all_stacks = True
                                                    body_read_without_headers = False

                                    errors: list[Any] = []
                                    solved_values: dict[str, Any] = {}
                                    solved_pos_args: Sequence[Any] | None = None
                                    root_pos_call_fn: types.FunctionType | None = None
                                    root_pos_expected_code: types.CodeType | None = None
                                    solved_bg: Any = None
                                    dep_response: Response | None = None
                                    solved_result: SolvedDependency | None = None
                                    pos_or_solved: Any = None
                                    is_coroutine = self.is_coroutine
                                    embed_body_fields = self.embed_body_fields

                                    if can_use_fused_plan:
                                        assert cached_plan is not None
                                        if not cached_plan.is_empty:
                                            if (
                                                is_coroutine
                                                and run_endpoint_function
                                                is _DEFAULT_RUN_ENDPOINT_FUNCTION
                                                and (
                                                    r_pos_plan
                                                    := cached_plan.root.pos_plan
                                                )
                                                is not None
                                                and r_pos_plan.call_fn is dependant.call
                                                and r_pos_plan.call_fn.__code__
                                                is r_pos_plan.expected_code
                                            ):
                                                root_pos_call_fn = r_pos_plan.call_fn
                                                root_pos_expected_code = (
                                                    r_pos_plan.expected_code
                                                )
                                            if cached_plan.is_sync_only:
                                                if root_pos_call_fn is not None:
                                                    pos_or_solved = (
                                                        _execute_compiled_plan_sync(
                                                            cached_plan,
                                                            request,
                                                            body,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            embed_body_fields,
                                                            False,
                                                            True,
                                                        )
                                                    )
                                                else:
                                                    solved_result = (
                                                        _execute_compiled_plan_sync(
                                                            cached_plan,
                                                            request,
                                                            body,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            embed_body_fields,
                                                            False,
                                                        )
                                                    )
                                                if (
                                                    solved_result is None
                                                    and pos_or_solved is None
                                                ):
                                                    if request is None:
                                                        request = _create_request_obj(
                                                            scope,
                                                            receive,
                                                            req_send,
                                                            can_fast_create_req,
                                                        )
                                                    overrides = (
                                                        dep_overrides_provider.dependency_overrides
                                                        if dep_overrides_provider
                                                        and cached_plan.steps
                                                        else None
                                                    )
                                                    if (
                                                        (
                                                            overrides is None
                                                            or (
                                                                type(overrides) is dict
                                                                and not overrides
                                                            )
                                                        )
                                                        and cached_plan.plan_version
                                                        == _dep_models._DEPENDANT_PLAN_VERSION
                                                        and (
                                                            not cached_plan.untracked_lists
                                                            or _plan_is_valid(
                                                                cached_plan
                                                            )
                                                        )
                                                    ):
                                                        if not need_all_stacks:
                                                            if lazy_stacks_box is None:
                                                                lazy_stacks_box = [
                                                                    mw_stack,
                                                                    request_stack,
                                                                    function_stack,
                                                                ]
                                                        if root_pos_call_fn is not None:
                                                            pos_or_solved = await _execute_compiled_plan(
                                                                cached_plan,
                                                                dependant,
                                                                request,
                                                                body,
                                                                None,
                                                                None,
                                                                overrides,
                                                                dep_overrides_provider,
                                                                request_stack,
                                                                function_stack,
                                                                embed_body_fields,
                                                                None,
                                                                False,
                                                                True,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                body_read_without_headers,
                                                            )
                                                        else:
                                                            solved_result = await _execute_compiled_plan(
                                                                cached_plan,
                                                                dependant,
                                                                request,
                                                                body,
                                                                None,
                                                                None,
                                                                overrides,
                                                                dep_overrides_provider,
                                                                request_stack,
                                                                function_stack,
                                                                embed_body_fields,
                                                                None,
                                                                False,
                                                                False,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                body_read_without_headers,
                                                            )
                                                    else:
                                                        if not need_all_stacks:
                                                            if lazy_stacks_box is None:
                                                                lazy_stacks_box = [
                                                                    mw_stack,
                                                                    request_stack,
                                                                    function_stack,
                                                                ]
                                                            (
                                                                request_stack,
                                                                function_stack,
                                                            ) = _materialize_lazy_stacks(
                                                                request,
                                                                lazy_stacks_box,
                                                                mw_context_name
                                                                if manage_mw_astack
                                                                else None,
                                                                active_started_box,
                                                                body_read_without_headers,
                                                            )
                                                            mw_stack = lazy_stacks_box[
                                                                0
                                                            ]
                                                        assert request_stack is not None
                                                        solved_result = await solve_dependencies(
                                                            request=request,
                                                            dependant=dependant,
                                                            body=body,
                                                            dependency_overrides_provider=dep_overrides_provider,
                                                            async_exit_stack=request_stack,
                                                            embed_body_fields=embed_body_fields,
                                                        )
                                            else:
                                                if request is None:
                                                    request = _create_request_obj(
                                                        scope,
                                                        receive,
                                                        req_send,
                                                        can_fast_create_req,
                                                    )
                                                if not need_all_stacks:
                                                    if lazy_stacks_box is None:
                                                        lazy_stacks_box = [
                                                            mw_stack,
                                                            request_stack,
                                                            function_stack,
                                                        ]
                                                if root_pos_call_fn is not None:
                                                    pos_or_solved = (
                                                        await _execute_compiled_plan(
                                                            cached_plan,
                                                            dependant,
                                                            request,
                                                            body,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            request_stack,
                                                            function_stack,
                                                            embed_body_fields,
                                                            None,
                                                            False,
                                                            True,
                                                            lazy_stacks_box,
                                                            mw_context_name
                                                            if manage_mw_astack
                                                            else None,
                                                            active_started_box,
                                                            body_read_without_headers,
                                                        )
                                                    )
                                                else:
                                                    solved_result = (
                                                        await _execute_compiled_plan(
                                                            cached_plan,
                                                            dependant,
                                                            request,
                                                            body,
                                                            None,
                                                            None,
                                                            overrides,
                                                            dep_overrides_provider,
                                                            request_stack,
                                                            function_stack,
                                                            embed_body_fields,
                                                            None,
                                                            False,
                                                            False,
                                                            lazy_stacks_box,
                                                            mw_context_name
                                                            if manage_mw_astack
                                                            else None,
                                                            active_started_box,
                                                            body_read_without_headers,
                                                        )
                                                    )
                                    else:
                                        assert request is not None
                                        assert request_stack is not None
                                        if _telemetry_api._active_telemetry_count:
                                            tel_data = get_telemetry_data()
                                            if tel_data is not None:
                                                tel_data.request = request
                                                tel_data.body = (
                                                    None if body is Undefined else body
                                                )
                                            with _operation(
                                                name="dependencies",
                                                function=dependant.call,
                                            ):
                                                solved_result = await solve_dependencies(
                                                    request=request,
                                                    dependant=dependant,
                                                    body=body,
                                                    dependency_overrides_provider=dep_overrides_provider,
                                                    async_exit_stack=request_stack,
                                                    embed_body_fields=embed_body_fields,
                                                )
                                                if tel_data is not None:
                                                    tel_data.values = (
                                                        solved_result.values
                                                    )
                                                    tel_data.errors = (
                                                        solved_result.errors
                                                    )
                                        else:
                                            solved_result = await solve_dependencies(
                                                request=request,
                                                dependant=dependant,
                                                body=body,
                                                dependency_overrides_provider=dep_overrides_provider,
                                                async_exit_stack=request_stack,
                                                embed_body_fields=embed_body_fields,
                                            )

                                    if pos_or_solved is not None:
                                        if isinstance(pos_or_solved, tuple):
                                            (
                                                solved_pos_args,
                                                _,
                                                solved_bg,
                                                dep_response,
                                            ) = pos_or_solved
                                        else:
                                            solved_result = pos_or_solved
                                    if solved_result is not None:
                                        solved_values = solved_result.values
                                        errors = solved_result.errors
                                        solved_bg = solved_result.background_tasks
                                        dep_response = solved_result._response
                                    assert dependant.call
                                    if errors:
                                        if request is None:
                                            request = _create_request_obj(
                                                scope,
                                                receive,
                                                req_send,
                                                can_fast_create_req,
                                            )
                                        validation_error = RequestValidationError(
                                            errors,
                                            body=None if body is Undefined else body,
                                            endpoint_ctx=_get_request_endpoint_context(
                                                dependant, request
                                            ),
                                        )
                                        _validation_failed(validation_error)
                                        raise validation_error

                                    # Invoke endpoint
                                    if (
                                        solved_pos_args is not None
                                        and root_pos_call_fn is not None
                                        and not _telemetry_api._active_telemetry_count
                                        and run_endpoint_function
                                        is _DEFAULT_RUN_ENDPOINT_FUNCTION
                                        and root_pos_call_fn is dependant.call
                                        and root_pos_call_fn.__code__
                                        is root_pos_expected_code
                                    ):
                                        n_rpa = len(solved_pos_args)
                                        if n_rpa == 2:
                                            raw_response = await root_pos_call_fn(
                                                solved_pos_args[0], solved_pos_args[1]
                                            )
                                        elif n_rpa == 3:
                                            raw_response = await root_pos_call_fn(
                                                solved_pos_args[0],
                                                solved_pos_args[1],
                                                solved_pos_args[2],
                                            )
                                        elif n_rpa == 1:
                                            raw_response = await root_pos_call_fn(
                                                solved_pos_args[0]
                                            )
                                        elif n_rpa == 4:
                                            raw_response = await root_pos_call_fn(
                                                solved_pos_args[0],
                                                solved_pos_args[1],
                                                solved_pos_args[2],
                                                solved_pos_args[3],
                                            )
                                        elif n_rpa == 0:
                                            raw_response = await root_pos_call_fn()
                                        else:
                                            raw_response = await root_pos_call_fn(
                                                *solved_pos_args
                                            )
                                    else:
                                        if (
                                            solved_pos_args is not None
                                            and root_pos_expected_code is not None
                                        ):
                                            solved_values = dict(
                                                zip(
                                                    root_pos_expected_code.co_varnames[
                                                        : len(solved_pos_args)
                                                    ],
                                                    solved_pos_args,
                                                    strict=True,
                                                )
                                            )
                                        if (
                                            is_coroutine
                                            and not _telemetry_api._active_telemetry_count
                                            and run_endpoint_function
                                            is _DEFAULT_RUN_ENDPOINT_FUNCTION
                                        ):
                                            raw_response = (
                                                await dependant.call(**solved_values)
                                                if solved_values
                                                else await dependant.call()
                                            )
                                        else:
                                            raw_response = await run_endpoint_function(
                                                dependant=dependant,
                                                values=solved_values,
                                                is_coroutine=is_coroutine,
                                            )

                                    if isinstance(raw_response, Response):
                                        if raw_response.background is None:
                                            raw_response.background = solved_bg
                                        response = raw_response
                                    elif (
                                        dep_response is None
                                        and is_coroutine
                                        and self.skip_static_body_allowed_check
                                        and not _telemetry_api._active_telemetry_count
                                        and serialize_response
                                        is _DEFAULT_SERIALIZE_RESPONSE
                                    ):
                                        response_field = self.response_field
                                        fast_bytes: bytes | None = None
                                        tried_fast_unannotated = False
                                        if (
                                            response_field is None
                                            and _CAN_FAST_UNANNOTATED_JSON_RESPONSE
                                            and jsonable_encoder
                                            is _DEFAULT_JSONABLE_ENCODER
                                            and self.actual_response_class
                                            is _DEFAULT_JSON_RESPONSE
                                            and JSONResponse is _DEFAULT_JSON_RESPONSE
                                            and JSONResponse.__new__ is object.__new__
                                            and Response.__init__
                                            is _DEFAULT_RESPONSE_INIT
                                            and JSONResponse.__init__
                                            is _DEFAULT_JSON_RESPONSE_INIT
                                            and JSONResponse.render
                                            is _DEFAULT_JSON_RESPONSE_RENDER
                                            and JSONResponse.init_headers
                                            is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                                            and JSONResponse.__call__
                                            is _DEFAULT_STARLETTE_RESPONSE_CALL
                                            and JSONResponse.media_type
                                            == "application/json"
                                            and JSONResponse.charset == "utf-8"
                                            and _STARLETTE_RESPONSES_NS.get("json")
                                            is json
                                            and json.dumps is _DEFAULT_JSON_DUMPS
                                            and json.JSONEncoder
                                            is _DEFAULT_JSON_ENCODER
                                            and json.JSONEncoder.__new__
                                            is object.__new__
                                            and json.JSONEncoder.__init__
                                            is _DEFAULT_JSON_ENCODER_INIT
                                            and json.JSONEncoder.encode
                                            is _DEFAULT_JSON_ENCODER_ENCODE
                                            and json.JSONEncoder.iterencode
                                            is _DEFAULT_JSON_ENCODER_ITERENCODE
                                            and json.JSONEncoder.default
                                            is _DEFAULT_JSON_ENCODER_DEFAULT_METHOD
                                            and _JSON_ENCODER_NS.get("c_make_encoder")
                                            is _DEFAULT_C_MAKE_ENCODER
                                            and _JSON_ENCODER_NS.get(
                                                "encode_basestring"
                                            )
                                            is _DEFAULT_ENCODE_BASESTRING
                                        ):
                                            tried_fast_unannotated = True
                                            fast_bytes = (
                                                _try_serialize_unannotated_json_bytes(
                                                    raw_response
                                                )
                                            )
                                        elif (
                                            response_field is not None
                                            and self.use_dump_json
                                            and _CAN_FAST_STREAM_ITEM_FIELD
                                            and _CAN_FAST_STARLETTE_RESPONSE
                                            and Response is _DEFAULT_STARLETTE_RESPONSE
                                            and Response.__new__ is object.__new__
                                            and Response.__init__
                                            is _DEFAULT_RESPONSE_INIT
                                            and Response.render
                                            is _DEFAULT_STARLETTE_RESPONSE_RENDER
                                            and Response.init_headers
                                            is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
                                            and Response.__call__
                                            is _DEFAULT_STARLETTE_RESPONSE_CALL
                                            and type(response_field) is ModelField
                                            and ModelField.validate
                                            is _DEFAULT_MODEL_FIELD_VALIDATE
                                            and ModelField.serialize_json
                                            is _DEFAULT_MODEL_FIELD_SERIALIZE_JSON
                                            and "validate"
                                            not in response_field.__dict__
                                            and "serialize_json"
                                            not in response_field.__dict__
                                            and type(response_field._type_adapter)
                                            is TypeAdapter
                                            and TypeAdapter.validate_python
                                            is _DEFAULT_TYPE_ADAPTER_VALIDATE_PYTHON
                                            and TypeAdapter.dump_json
                                            is _DEFAULT_TYPE_ADAPTER_DUMP_JSON
                                            and "validate_python"
                                            not in response_field._type_adapter.__dict__
                                            and "dump_json"
                                            not in response_field._type_adapter.__dict__
                                        ):
                                            ta = response_field._type_adapter
                                            resp_errors: list[dict[str, Any]] | None = (
                                                None
                                            )
                                            try:
                                                validated_resp = (
                                                    ta.validator.validate_python(
                                                        raw_response,
                                                        from_attributes=True,
                                                    )
                                                )
                                            except ValidationError as exc:
                                                resp_errors = (
                                                    _regenerate_error_with_loc(
                                                        errors=exc.errors(
                                                            include_url=False
                                                        ),
                                                        loc_prefix=_RESPONSE_LOC,
                                                    )
                                                )
                                            if resp_errors is not None:
                                                if request is None:
                                                    request = _create_request_obj(
                                                        scope,
                                                        receive,
                                                        req_send,
                                                        can_fast_create_req,
                                                    )
                                                raise ResponseValidationError(
                                                    errors=resp_errors,
                                                    body=raw_response,
                                                    endpoint_ctx=_get_request_endpoint_context(
                                                        dependant, request
                                                    ),
                                                )
                                            if self.default_stream_ser_flags:
                                                fast_bytes = ta.serializer.to_json(
                                                    validated_resp, by_alias=True
                                                )
                                            else:
                                                fast_bytes = ta.serializer.to_json(
                                                    validated_resp,
                                                    include=self.response_model_include,
                                                    exclude=self.response_model_exclude,
                                                    by_alias=self.response_model_by_alias,
                                                    exclude_unset=self.response_model_exclude_unset,
                                                    exclude_defaults=self.response_model_exclude_defaults,
                                                    exclude_none=self.response_model_exclude_none,
                                                )
                                        if fast_bytes is not None:
                                            has_fast_inline = True
                                            fast_inline_status = (
                                                self.default_status_code
                                                if self.default_status_code is not None
                                                else 200
                                            )
                                            n_fb = len(fast_bytes)
                                            fast_inline_headers = [
                                                (
                                                    b"content-length",
                                                    _CONTENT_LENGTH_BYTES[n_fb]
                                                    if n_fb < 4096
                                                    else str(n_fb).encode("latin-1"),
                                                ),
                                                (b"content-type", b"application/json"),
                                            ]
                                            fast_inline_body = fast_bytes
                                            fast_inline_bg = solved_bg
                                        else:
                                            (
                                                response,
                                                has_fast_inline,
                                                fast_inline_status,
                                                fast_inline_headers,
                                                fast_inline_body,
                                                fast_inline_bg,
                                            ) = await self._serialize_and_build_slow(
                                                raw_response,
                                                request,
                                                dep_response,
                                                solved_bg,
                                                scope,
                                                receive,
                                                req_send,
                                                can_fast_create_req,
                                                tried_fast_unannotated,
                                            )
                                    else:
                                        (
                                            response,
                                            has_fast_inline,
                                            fast_inline_status,
                                            fast_inline_headers,
                                            fast_inline_body,
                                            fast_inline_bg,
                                        ) = await self._serialize_and_build_slow(
                                            raw_response,
                                            request,
                                            dep_response,
                                            solved_bg,
                                            scope,
                                            receive,
                                            req_send,
                                            can_fast_create_req,
                                        )
                            except BaseException as exc:
                                if lazy_stacks_box is not None:
                                    if function_stack is None:
                                        function_stack = lazy_stacks_box[2]
                                    if request_stack is None:
                                        request_stack = lazy_stacks_box[1]
                                    if mw_stack is None:
                                        mw_stack = lazy_stacks_box[0]
                                if function_stack is not None:
                                    try:
                                        fn_has_callbacks = bool(
                                            function_stack.__dict__["_exit_callbacks"]
                                        )
                                    except KeyError:
                                        fn_has_callbacks = True
                                    if fn_has_callbacks:
                                        if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack,
                                            type(exc),
                                            exc,
                                            exc.__traceback__,
                                        ):
                                            raise
                                    else:
                                        raise
                                else:
                                    raise
                            else:
                                if lazy_stacks_box is not None:
                                    if function_stack is None:
                                        function_stack = lazy_stacks_box[2]
                                    if request_stack is None:
                                        request_stack = lazy_stacks_box[1]
                                    if mw_stack is None:
                                        mw_stack = lazy_stacks_box[0]
                                if function_stack is not None:
                                    try:
                                        fn_callbacks = function_stack.__dict__[
                                            "_exit_callbacks"
                                        ]
                                    except KeyError:
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            function_stack, None, None, None
                                        )
                                    else:
                                        if fn_callbacks:
                                            await _exit_astack_normal_nonempty(
                                                function_stack, fn_callbacks
                                            )
                        finally:
                            if (
                                function_stack is not None
                                or previous_function_astack is not _SCOPE_MISSING
                            ):
                                if previous_function_astack is _SCOPE_MISSING:
                                    scope.pop("fastapi_function_astack", None)
                                else:
                                    scope["fastapi_function_astack"] = (
                                        previous_function_astack
                                    )

                        if has_fast_inline:
                            active_started_box[0] = True
                            await send(
                                {
                                    "type": "http.response.start",
                                    "status": fast_inline_status,
                                    "headers": fast_inline_headers,
                                }
                            )
                            await send(
                                {
                                    "type": "http.response.body",
                                    "body": fast_inline_body,
                                }
                            )
                            if fast_inline_bg is not None and not (
                                type(fast_inline_bg) is _DEFAULT_FASTAPI_BG_TASKS
                                and _DEFAULT_FASTAPI_BG_TASKS.__call__
                                is _DEFAULT_FASTAPI_BG_TASKS_CALL
                                and "__call__" not in fast_inline_bg.__dict__
                                and "tasks" not in _DEFAULT_FASTAPI_BG_TASKS.__dict__
                                and "tasks" not in _DEFAULT_STARLETTE_BG_TASKS.__dict__
                                and "tasks" not in _DEFAULT_STARLETTE_BG_TASK.__dict__
                                and type(
                                    bg_tasks := fast_inline_bg.__dict__.get("tasks")
                                )
                                is list
                                and not bg_tasks
                            ):
                                await fast_inline_bg()
                            response_awaited = True
                        elif response is not _SCOPE_MISSING:
                            resp_type = type(response)
                            if (
                                (
                                    resp_type is _DEFAULT_STARLETTE_RESPONSE
                                    or resp_type is _DEFAULT_JSON_RESPONSE
                                    or resp_type is _DEFAULT_PLAIN_TEXT_RESPONSE
                                    or resp_type is _DEFAULT_HTML_RESPONSE
                                )
                                and resp_type.__call__
                                is _DEFAULT_STARLETTE_RESPONSE_CALL
                                and "__call__" not in response.__dict__
                            ):
                                active_started_box[0] = True
                                await send(
                                    {
                                        "type": "http.response.start",
                                        "status": response.status_code,
                                        "headers": response.raw_headers,
                                    }
                                )
                                await send(
                                    {
                                        "type": "http.response.body",
                                        "body": response.body,
                                    }
                                )
                                bg = response.background
                                if bg is not None and not (
                                    type(bg) is _DEFAULT_FASTAPI_BG_TASKS
                                    and _DEFAULT_FASTAPI_BG_TASKS.__call__
                                    is _DEFAULT_FASTAPI_BG_TASKS_CALL
                                    and "__call__" not in bg.__dict__
                                    and "tasks"
                                    not in _DEFAULT_FASTAPI_BG_TASKS.__dict__
                                    and "tasks"
                                    not in _DEFAULT_STARLETTE_BG_TASKS.__dict__
                                    and "tasks"
                                    not in _DEFAULT_STARLETTE_BG_TASK.__dict__
                                    and type(bg_tasks := bg.__dict__.get("tasks"))
                                    is list
                                    and not bg_tasks
                                ):
                                    await bg()
                            elif (
                                _CAN_FAST_STREAMING_RESPONSE_CALL
                                and (
                                    resp_type is _DEFAULT_STREAMING_RESPONSE
                                    or resp_type is _DEFAULT_EVENT_SOURCE_RESPONSE
                                )
                                and resp_type.__call__
                                is _DEFAULT_STREAMING_RESPONSE_CALL
                                and resp_type.stream_response
                                is _DEFAULT_STREAMING_RESPONSE_STREAM
                                and resp_type.listen_for_disconnect
                                is _DEFAULT_STREAMING_RESPONSE_LISTEN
                                and "__call__" not in response.__dict__
                                and "stream_response" not in response.__dict__
                                and "listen_for_disconnect" not in response.__dict__
                                and _STARLETTE_RESPONSES_NS.get(
                                    "create_collapsing_task_group"
                                )
                                is _DEFAULT_CREATE_COLLAPSING_TG
                                and _STARLETTE_RESPONSES_NS.get("ClientDisconnect")
                                is _DEFAULT_STARLETTE_CLIENT_DISCONNECT
                                and anyio.create_task_group
                                is _DEFAULT_ANYIO_CREATE_TASK_GROUP
                                and _STARLETTE_UTILS_NS.get("anyio") is anyio
                            ):
                                if not await _fast_stream_response_http(
                                    cast(StreamingResponse, response),
                                    scope,
                                    receive,
                                    send,
                                    active_started_box,
                                    request_stack,
                                ):
                                    if manage_mw_astack and mw_stack is None:
                                        mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                        scope[mw_context_name] = mw_stack
                                    if request_stack is None:
                                        request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                        scope["fastapi_inner_astack"] = request_stack
                                    ts_stream = _FusedTrackedSend(
                                        send, active_started_box
                                    )
                                    if request is not None:
                                        request._send = ts_stream
                                    await response(scope, receive, ts_stream)
                            else:
                                if manage_mw_astack and mw_stack is None:
                                    mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                    scope[mw_context_name] = mw_stack
                                if request_stack is None:
                                    request_stack = _DEFAULT_ASYNC_EXIT_STACK()
                                    scope["fastapi_inner_astack"] = request_stack
                                ts_resp = _FusedTrackedSend(send, active_started_box)
                                if request is not None:
                                    request._send = ts_resp
                                await response(scope, receive, ts_resp)
                            response_awaited = True
                    except BaseException as exc:
                        if request_stack is None and lazy_stacks_box is not None:
                            request_stack = lazy_stacks_box[1]
                        if request_stack is not None:
                            try:
                                req_has_callbacks = bool(
                                    request_stack.__dict__["_exit_callbacks"]
                                )
                            except KeyError:
                                req_has_callbacks = True
                            if req_has_callbacks:
                                if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    request_stack,
                                    type(exc),
                                    exc,
                                    exc.__traceback__,
                                ):
                                    raise
                            else:
                                raise
                        else:
                            raise
                    else:
                        if request_stack is None and lazy_stacks_box is not None:
                            request_stack = lazy_stacks_box[1]
                        if request_stack is not None:
                            try:
                                req_callbacks = request_stack.__dict__[
                                    "_exit_callbacks"
                                ]
                            except KeyError:
                                await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    request_stack, None, None, None
                                )
                            else:
                                if req_callbacks:
                                    if (
                                        type(req_callbacks) is deque
                                        and len(req_callbacks) == 1
                                        and not req_callbacks[0][0]
                                        and type(req_cb := req_callbacks[0][1])
                                        is types.MethodType
                                        and req_cb.__func__
                                        is _DirectAsyncGenBatch.__aexit__
                                        and type(req_batch := req_cb.__self__)
                                        is _DirectAsyncGenBatch
                                        and _GET_CURRENT_EXCEPTION() is None
                                    ):
                                        req_callbacks.pop()
                                        req_batch_exc: BaseException | None = None
                                        try:
                                            if (
                                                req_batch._entries
                                                or not req_batch._try_exit_empty_scope_sync()
                                            ):
                                                await req_batch._aexit_fast_no_exc()
                                        except BaseException as exc:
                                            req_batch_exc = exc
                                        if req_batch_exc is not None:
                                            try:
                                                if request_stack.__dict__.get(
                                                    "_exit_callbacks",
                                                    _SCOPE_MISSING,
                                                ):
                                                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                        request_stack,
                                                        type(req_batch_exc),
                                                        req_batch_exc,
                                                        req_batch_exc.__traceback__,
                                                    ):
                                                        raise req_batch_exc
                                                else:
                                                    raise req_batch_exc
                                            finally:
                                                req_batch_exc = None
                                        elif request_stack.__dict__.get(
                                            "_exit_callbacks",
                                            _SCOPE_MISSING,
                                        ):
                                            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                request_stack, None, None, None
                                            )
                                    else:
                                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                            request_stack, None, None, None
                                        )
                    if not response_awaited:
                        raise FastAPIError(
                            "Response not awaited. There's a high chance that the "
                            "application code is raising an exception and a dependency with yield "
                            "has a block with a bare except, or a block with except Exception, "
                            "and is not raising the exception again. Read more about it in the "
                            "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                        )
                finally:
                    if (
                        request_stack is not None
                        or previous_inner_astack is not _SCOPE_MISSING
                    ):
                        if previous_inner_astack is _SCOPE_MISSING:
                            scope.pop("fastapi_inner_astack", None)
                        else:
                            scope["fastapi_inner_astack"] = previous_inner_astack
            except Exception as exc:
                handler = None
                if status_handlers is not None and isinstance(exc, HTTPException):
                    handler = status_handlers.get(exc.status_code)
                if handler is None and exception_handlers is not None:
                    handler = lookup_exc_handler(exception_handlers, exc)
                if handler is None:
                    raise exc
                if manage_mw_astack and mw_stack is None:
                    if lazy_stacks_box is not None:
                        mw_stack = lazy_stacks_box[0]
                    if mw_stack is None:
                        mw_stack = _DEFAULT_ASYNC_EXIT_STACK()
                        scope[mw_context_name] = mw_stack
                await self._handle_matched_exception(
                    exc,
                    handler,
                    scope,
                    receive,
                    send,
                    request,
                    active_started_box,
                    can_fast_create_req,
                    body_read_without_headers,
                )
        except BaseException as mw_exc:
            if manage_mw_astack and mw_stack is None and lazy_stacks_box is not None:
                mw_stack = lazy_stacks_box[0]
            if mw_stack is not None:
                try:
                    mw_has_callbacks = bool(mw_stack.__dict__["_exit_callbacks"])
                except KeyError:
                    mw_has_callbacks = True
                if mw_has_callbacks:
                    if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                        mw_stack,
                        type(mw_exc),
                        mw_exc,
                        mw_exc.__traceback__,
                    ):
                        raise
                else:
                    raise
            else:
                raise
        else:
            if manage_mw_astack and mw_stack is None and lazy_stacks_box is not None:
                mw_stack = lazy_stacks_box[0]
            if mw_stack is not None:
                try:
                    mw_callbacks = mw_stack.__dict__["_exit_callbacks"]
                except KeyError:
                    await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(mw_stack, None, None, None)
                else:
                    if mw_callbacks:
                        await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                            mw_stack, None, None, None
                        )
        finally:
            if manage_mw_astack and (
                mw_stack is not None or previous_mw_astack is not _SCOPE_MISSING
            ):
                if previous_mw_astack is _SCOPE_MISSING:
                    scope.pop(mw_context_name, None)
                else:
                    scope[mw_context_name] = previous_mw_astack


def _build_default_api_route_app(route: "APIRoute") -> ASGIApp:
    target = cast(_APIRouteLike, route)
    effective_context = _effective_route_context_var.get()
    if effective_context is not None and effective_context.original_route is route:
        target = cast(_APIRouteLike, effective_context)
    if route.max_body_size is None:
        return _FusedAPIRouteApp(
            dependant=target.dependant,
            body_field=target.body_field,
            status_code=target.status_code,
            response_class=target.response_class,
            response_field=target.response_field,
            response_model_include=target.response_model_include,
            response_model_exclude=target.response_model_exclude,
            response_model_by_alias=target.response_model_by_alias,
            response_model_exclude_unset=target.response_model_exclude_unset,
            response_model_exclude_defaults=target.response_model_exclude_defaults,
            response_model_exclude_none=target.response_model_exclude_none,
            dependency_overrides_provider=target.dependency_overrides_provider,
            embed_body_fields=target._embed_body_fields,
            strict_content_type=target.strict_content_type,
            form_limits=route.form_limits,
            stream_item_field=target.stream_item_field,
            is_json_stream=target.is_json_stream,
        ).__call__
    handler = _DEFAULT_GET_REQUEST_HANDLER(
        dependant=target.dependant,
        body_field=target.body_field,
        status_code=target.status_code,
        response_class=target.response_class,
        response_field=target.response_field,
        response_model_include=target.response_model_include,
        response_model_exclude=target.response_model_exclude,
        response_model_by_alias=target.response_model_by_alias,
        response_model_exclude_unset=target.response_model_exclude_unset,
        response_model_exclude_defaults=target.response_model_exclude_defaults,
        response_model_exclude_none=target.response_model_exclude_none,
        dependency_overrides_provider=target.dependency_overrides_provider,
        embed_body_fields=target._embed_body_fields,
        strict_content_type=target.strict_content_type,
        form_limits=route.form_limits,
        stream_item_field=target.stream_item_field,
        is_json_stream=target.is_json_stream,
    )
    return _DEFAULT_WRAP_APP_WITH_BODY_LIMIT(
        _DEFAULT_REQUEST_RESPONSE(handler), route.max_body_size
    )


class _LazyAPIRouteApp:
    __slots__ = ()

    def __get__(
        self, instance: "APIRoute | None", owner: type["APIRoute"] | None = None
    ) -> Any:
        if instance is None:
            return self
        inst_dict = instance.__dict__
        if "app" in inst_dict:
            return inst_dict["app"]
        with _effective_app_build_lock:
            if "app" in inst_dict:
                return inst_dict["app"]
            if type(instance) is APIRoute and "get_route_handler" not in inst_dict:
                built = _build_default_api_route_app(instance)
            else:
                built = wrap_app_with_body_limit(
                    request_response(instance.get_route_handler()),
                    instance.max_body_size,
                )
            return inst_dict.setdefault("app", built)


class APIRoute(routing.Route):
    stream_item_type: Any | None
    response_model: Any
    summary: str | None
    response_description: str
    deprecated: bool | None
    operation_id: str | None
    response_model_include: IncEx | None
    response_model_exclude: IncEx | None
    response_model_by_alias: bool
    response_model_exclude_unset: bool
    response_model_exclude_defaults: bool
    response_model_exclude_none: bool
    include_in_schema: bool
    response_class: type[Response] | DefaultPlaceholder
    dependency_overrides_provider: Any | None
    callbacks: list[BaseRoute] | None
    openapi_extra: dict[str, Any] | None
    generate_unique_id_function: Callable[[Any], str] | DefaultPlaceholder
    strict_content_type: bool | DefaultPlaceholder
    max_body_size: int | None
    tags: list[str | Enum]
    responses: dict[int | str, dict[str, Any]]
    unique_id: str
    status_code: int | None
    response_field: ModelField | None
    stream_item_field: ModelField | None
    dependencies: list[params.Depends]
    description: str
    response_fields: dict[int | str, ModelField]
    dependant: Dependant
    _embed_body_fields: bool
    _body_field_depends_on_unique_id: bool
    body_field: ModelField | None
    is_sse_stream: bool
    is_json_stream: bool

    def __init__(
        self,
        path: str,
        endpoint: Callable[..., Any],
        *,
        response_model: Any = Default(None),
        status_code: int | None = None,
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[params.Depends] | None = None,
        summary: str | None = None,
        description: str | None = None,
        response_description: str = "Successful Response",
        responses: dict[int | str, dict[str, Any]] | None = None,
        deprecated: bool | None = None,
        name: str | None = None,
        methods: set[str] | list[str] | None = None,
        operation_id: str | None = None,
        response_model_include: IncEx | None = None,
        response_model_exclude: IncEx | None = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
        include_in_schema: bool = True,
        response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
        dependency_overrides_provider: Any | None = None,
        callbacks: list[BaseRoute] | None = None,
        openapi_extra: dict[str, Any] | None = None,
        generate_unique_id_function: Callable[["APIRoute"], str]
        | DefaultPlaceholder = Default(generate_unique_id),
        strict_content_type: bool | DefaultPlaceholder = Default(True),
        max_body_size: int | None = None,
        form_limits: _FormLimits | None = None,
    ) -> None:
        validated_limits = _validate_form_limits(form_limits)
        if (
            type(self) is APIRoute
            and APIRoute.__setattr__ is _DEFAULT_API_ROUTE_SETATTR
            and "_route_initialized" not in self.__dict__
        ):
            self.__dict__["form_limits"] = validated_limits
        else:
            self.form_limits = validated_limits
        _populate_api_route_state(
            cast(_APIRouteLike, self),
            path,
            endpoint,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            name=name,
            methods=methods,
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            dependency_overrides_provider=dependency_overrides_provider,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            strict_content_type=strict_content_type,
            max_body_size=max_body_size,
        )
        if (
            type(self) is not APIRoute
            or APIRoute.get_route_handler is not _DEFAULT_API_ROUTE_GET_ROUTE_HANDLER
            or get_request_handler is not _DEFAULT_GET_REQUEST_HANDLER
            or request_response is not _DEFAULT_REQUEST_RESPONSE
            or wrap_app_with_body_limit is not _DEFAULT_WRAP_APP_WITH_BODY_LIMIT
        ):
            self.app = wrap_app_with_body_limit(
                request_response(self.get_route_handler()), max_body_size
            )
        else:
            self.__dict__.pop("app", None)
        self.__dict__["_route_initialized"] = True

    if TYPE_CHECKING:
        app: ASGIApp
    else:
        app = _LazyAPIRouteApp()

    def __setattr__(self, name: str, value: Any) -> None:
        d = self.__dict__
        should_mark = name in _ROUTE_DISPATCH_MUTATION_ATTRS and (
            name == "matches" or name in d or "_route_initialized" in d or "app" in d
        )
        super().__setattr__(name, value)
        if should_mark:
            _mark_route_mutated()

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name in _ROUTE_DISPATCH_MUTATION_ATTRS:
            _mark_route_mutated()

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        route = cast(_APIRouteLike, self)
        # TODO: Replace or deprecate this no-scope hook so included-route
        # effective context can be passed explicitly instead of via ContextVar.
        effective_context = _effective_route_context_var.get()
        if effective_context is not None and effective_context.original_route is self:
            route = cast(_APIRouteLike, effective_context)
        return get_request_handler(
            dependant=route.dependant,
            body_field=route.body_field,
            status_code=route.status_code,
            response_class=route.response_class,
            response_field=route.response_field,
            response_model_include=route.response_model_include,
            response_model_exclude=route.response_model_exclude,
            response_model_by_alias=route.response_model_by_alias,
            response_model_exclude_unset=route.response_model_exclude_unset,
            response_model_exclude_defaults=route.response_model_exclude_defaults,
            response_model_exclude_none=route.response_model_exclude_none,
            dependency_overrides_provider=route.dependency_overrides_provider,
            embed_body_fields=route._embed_body_fields,
            strict_content_type=route.strict_content_type,
            form_limits=self.form_limits,
            stream_item_field=route.stream_item_field,
            is_json_stream=route.is_json_stream,
        )

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        effective_context = _get_scope_effective_route_context(scope)
        if effective_context is not None and effective_context.original_route is self:
            match, child_scope = effective_context.matches(scope)
        else:
            match, child_scope = super().matches(scope)
        if match != Match.NONE:
            child_scope["route"] = self
        return match, child_scope

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        effective_context = _get_scope_effective_route_context(scope)
        if effective_context is not None and effective_context.original_route is self:
            methods = effective_context.methods
            if methods and scope["method"] not in methods:
                headers = {"Allow": ", ".join(methods)}
                if "app" in scope:
                    raise HTTPException(status_code=405, headers=headers)
                response = PlainTextResponse(
                    "Method Not Allowed", status_code=405, headers=headers
                )
                await response(scope, receive, send)
                return
            app = effective_context.app
            assert app is not None
            await app(scope, receive, send)
            return
        await super().handle(scope, receive, send)


_DEFAULT_API_ROUTE_GET_ROUTE_HANDLER = APIRoute.get_route_handler
_DEFAULT_API_ROUTE_SETATTR = APIRoute.__setattr__
_DEFAULT_API_ROUTE_MATCHES = APIRoute.matches
_DEFAULT_API_ROUTE_HANDLE = APIRoute.handle
_DEFAULT_GET_REQUEST_HANDLER = get_request_handler
_DEFAULT_REQUEST_RESPONSE = request_response
_DEFAULT_WRAP_APP_WITH_BODY_LIMIT = wrap_app_with_body_limit
_DEFAULT_GET_TYPED_RETURN_ANNOTATION = get_typed_return_annotation
_DEFAULT_STARLETTE_ROUTE_MATCHES = routing.Route.matches
_DEFAULT_STARLETTE_ROUTE_HANDLE = routing.Route.handle
_effective_app_build_lock = threading.RLock()


def _clone_model_field_with_name(field: ModelField, name: str) -> ModelField:
    cloned = copy.copy(field)
    cloned.name = name
    return cloned


@dataclass
class _RouterIncludeContext:
    included_router: "APIRouter"
    prefix: str = ""
    tags: list[str | Enum] = field(default_factory=list)
    dependencies: list[params.Depends] = field(default_factory=list)
    default_response_class: type[Response] | DefaultPlaceholder = field(
        default_factory=lambda: Default(JSONResponse)
    )
    responses: dict[int | str, dict[str, Any]] = field(default_factory=dict)
    callbacks: list[BaseRoute] = field(default_factory=list)
    deprecated: bool | None = None
    include_in_schema: bool = True
    generate_unique_id_function: Callable[[APIRoute], str] | DefaultPlaceholder = field(
        default_factory=lambda: Default(generate_unique_id)
    )
    strict_content_type: bool | DefaultPlaceholder = field(
        default_factory=lambda: Default(True)
    )
    dependency_overrides_provider: Any | None = None
    max_body_size: int | None = None
    form_limits: _FormLimits = field(default_factory=_FormLimits)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_initialized", True)

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if "_initialized" in self.__dict__:
            _mark_route_mutated()

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        _mark_route_mutated()

    @classmethod
    def for_include(
        cls,
        *,
        parent_router: "APIRouter",
        included_router: "APIRouter",
        prefix: str = "",
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[params.Depends] | None = None,
        default_response_class: type[Response] | DefaultPlaceholder = Default(
            JSONResponse
        ),
        responses: dict[int | str, dict[str, Any]] | None = None,
        callbacks: list[BaseRoute] | None = None,
        deprecated: bool | None = None,
        include_in_schema: bool = True,
        generate_unique_id_function: Callable[[APIRoute], str]
        | DefaultPlaceholder = Default(generate_unique_id),
        max_body_size: int | None = None,
        form_limits: _FormLimits | None = None,
    ) -> "_RouterIncludeContext":
        validate_max_body_size(max_body_size)
        return cls(
            included_router=included_router,
            form_limits={
                **_validate_form_limits(form_limits),
                **included_router.form_limits,
            },
            prefix=parent_router.prefix + prefix,
            tags=[*parent_router.tags, *(tags or [])],
            dependencies=[*parent_router.dependencies, *(dependencies or [])],
            default_response_class=get_value_or_default(
                default_response_class, parent_router.default_response_class
            ),
            responses={**parent_router.responses, **(responses or {})},
            callbacks=[*parent_router.callbacks, *(callbacks or [])],
            deprecated=deprecated or parent_router.deprecated,
            include_in_schema=parent_router.include_in_schema and include_in_schema,
            generate_unique_id_function=get_value_or_default(
                generate_unique_id_function, parent_router.generate_unique_id_function
            ),
            strict_content_type=parent_router.strict_content_type,
            max_body_size=get_body_size_limit(
                included_router.max_body_size,
                max_body_size,
                parent_router.max_body_size,
            ),
            dependency_overrides_provider=parent_router.dependency_overrides_provider,
        )

    def combine(
        self, child_context: "_RouterIncludeContext"
    ) -> "_RouterIncludeContext":
        return _RouterIncludeContext(
            included_router=child_context.included_router,
            # The enclosing router applies its form limits when it enters the request.
            form_limits=child_context.form_limits,
            prefix=self.prefix + child_context.prefix,
            tags=[*self.tags, *child_context.tags],
            dependencies=[*self.dependencies, *child_context.dependencies],
            default_response_class=get_value_or_default(
                child_context.default_response_class, self.default_response_class
            ),
            responses={**self.responses, **child_context.responses},
            callbacks=[*self.callbacks, *child_context.callbacks],
            deprecated=self.deprecated or child_context.deprecated,
            include_in_schema=self.include_in_schema
            and child_context.include_in_schema,
            generate_unique_id_function=get_value_or_default(
                child_context.generate_unique_id_function,
                self.generate_unique_id_function,
            ),
            strict_content_type=get_value_or_default(
                child_context.strict_content_type, self.strict_content_type
            ),
            dependency_overrides_provider=self.dependency_overrides_provider,
            max_body_size=get_body_size_limit(
                child_context.max_body_size, self.max_body_size
            ),
        )

    def path_for(self, route: _RouteWithPath) -> str:
        return self.prefix + route.path


@dataclass
class _EffectiveRouteContext:
    original_route: BaseRoute
    starlette_route: BaseRoute | None = None
    _app: ASGIApp | None = field(default=None, repr=False, compare=False)
    frontend_prefix: str = ""
    path: str = ""
    endpoint: Callable[..., Any] | None = None
    stream_item_type: Any | None = None
    response_model: Any = None
    summary: str | None = None
    response_description: str = "Successful Response"
    deprecated: bool | None = None
    operation_id: str | None = None
    response_model_include: IncEx | None = None
    response_model_exclude: IncEx | None = None
    response_model_by_alias: bool = True
    response_model_exclude_unset: bool = False
    response_model_exclude_defaults: bool = False
    response_model_exclude_none: bool = False
    include_in_schema: bool = True
    response_class: type[Response] | DefaultPlaceholder = field(
        default_factory=lambda: Default(JSONResponse)
    )
    dependency_overrides_provider: Any | None = None
    callbacks: list[BaseRoute] | None = None
    openapi_extra: dict[str, Any] | None = None
    generate_unique_id_function: Callable[[Any], str] | DefaultPlaceholder = field(
        default_factory=lambda: Default(generate_unique_id)
    )
    strict_content_type: bool | DefaultPlaceholder = field(
        default_factory=lambda: Default(True)
    )
    max_body_size: int | None = None
    tags: list[str | Enum] = field(default_factory=list)
    responses: dict[int | str, dict[str, Any]] = field(default_factory=dict)
    name: str = ""
    path_regex: Any = None
    path_format: str = ""
    param_convertors: dict[str, Any] = field(default_factory=dict)
    methods: set[str] = field(default_factory=set)
    unique_id: str = ""
    status_code: int | None = None
    response_field: ModelField | None = None
    stream_item_field: ModelField | None = None
    dependencies: list[params.Depends] = field(default_factory=list)
    description: str = ""
    response_fields: dict[int | str, ModelField] = field(default_factory=dict)
    dependant: Dependant | None = None
    _embed_body_fields: bool = False
    _body_field_depends_on_unique_id: bool = False
    body_field: ModelField | None = None
    is_sse_stream: bool = False
    is_json_stream: bool = False

    @property
    def app(self) -> ASGIApp | None:
        if self._app is not None:
            return self._app
        if not isinstance(self.original_route, APIRoute):
            return None
        with _effective_app_build_lock:
            if self._app is not None:
                return self._app
            # Build once per inclusion context, just as APIRoute does for direct routes.
            # Integrations may wrap dependant.call while constructing the handler.
            orig = self.original_route
            if (
                type(orig) is APIRoute
                and "get_route_handler" not in orig.__dict__
                and APIRoute.get_route_handler is _DEFAULT_API_ROUTE_GET_ROUTE_HANDLER
                and get_request_handler is _DEFAULT_GET_REQUEST_HANDLER
                and request_response is _DEFAULT_REQUEST_RESPONSE
                and wrap_app_with_body_limit is _DEFAULT_WRAP_APP_WITH_BODY_LIMIT
                and self.max_body_size is None
                and self.dependant is not None
            ):
                built_app: ASGIApp = _FusedAPIRouteApp(
                    dependant=self.dependant,
                    body_field=self.body_field,
                    status_code=self.status_code,
                    response_class=self.response_class,
                    response_field=self.response_field,
                    response_model_include=self.response_model_include,
                    response_model_exclude=self.response_model_exclude,
                    response_model_by_alias=self.response_model_by_alias,
                    response_model_exclude_unset=self.response_model_exclude_unset,
                    response_model_exclude_defaults=self.response_model_exclude_defaults,
                    response_model_exclude_none=self.response_model_exclude_none,
                    dependency_overrides_provider=self.dependency_overrides_provider,
                    embed_body_fields=self._embed_body_fields,
                    strict_content_type=self.strict_content_type,
                    form_limits=orig.form_limits,
                    stream_item_field=self.stream_item_field,
                    is_json_stream=self.is_json_stream,
                ).__call__
            else:
                token = _effective_route_context_var.set(self)
                try:
                    built_app = wrap_app_with_body_limit(
                        request_response(self.original_route.get_route_handler()),
                        self.max_body_size,
                    )
                finally:
                    _effective_route_context_var.reset(token)
            self._app = built_app
            return built_app

    @app.setter
    def app(self, value: ASGIApp | None) -> None:
        self._app = value

    @classmethod
    def from_api_route(
        cls,
        *,
        original_route: APIRoute,
        include_context: _RouterIncludeContext,
        _router_dep_cache: dict[tuple[int, frozenset[str]], tuple[Dependant, bool]]
        | None = None,
        _router_response_fields: dict[int | str, tuple[Any, ModelField]] | None = None,
    ) -> "_EffectiveRouteContext":
        route = cast(_APIRouteLike, original_route)
        context = cls(original_route=original_route)
        effective_path = include_context.path_for(original_route)
        effective_response_class = get_value_or_default(
            route.response_class,
            include_context.included_router.default_response_class,
            include_context.default_response_class,
        )
        effective_generate_unique_id_function = get_value_or_default(
            route.generate_unique_id_function,
            include_context.included_router.generate_unique_id_function,
            include_context.generate_unique_id_function,
        )
        effective_strict_content_type = get_value_or_default(
            route.strict_content_type,
            include_context.included_router.strict_content_type,
            include_context.strict_content_type,
        )
        effective_max_body_size = get_body_size_limit(
            route.max_body_size, include_context.max_body_size
        )
        effective_tags = [*include_context.tags, *route.tags]
        effective_dependencies = [*include_context.dependencies, *route.dependencies]
        effective_responses = {**include_context.responses, **route.responses}
        effective_callbacks = [*include_context.callbacks, *(route.callbacks or [])]
        effective_deprecated = route.deprecated or include_context.deprecated
        effective_include_in_schema = (
            route.include_in_schema and include_context.include_in_schema
        )

        # Strict subclass guard: custom APIRoute subclasses may customize state
        # or validate/wrap during handler construction, so fall back cleanly.
        if type(original_route) is not APIRoute or isinstance(
            route.response_model, DefaultPlaceholder
        ):
            _populate_api_route_state(
                cast(_APIRouteLike, context),
                effective_path,
                route.endpoint,
                response_model=route.response_model,
                status_code=route.status_code,
                tags=effective_tags,
                dependencies=effective_dependencies,
                summary=route.summary,
                description=route.description,
                response_description=route.response_description,
                responses=effective_responses,
                deprecated=effective_deprecated,
                methods=route.methods,
                operation_id=route.operation_id,
                response_model_include=route.response_model_include,
                response_model_exclude=route.response_model_exclude,
                response_model_by_alias=route.response_model_by_alias,
                response_model_exclude_unset=route.response_model_exclude_unset,
                response_model_exclude_defaults=route.response_model_exclude_defaults,
                response_model_exclude_none=route.response_model_exclude_none,
                include_in_schema=effective_include_in_schema,
                response_class=effective_response_class,
                name=route.name,
                dependency_overrides_provider=include_context.dependency_overrides_provider,
                callbacks=effective_callbacks,
                openapi_extra=route.openapi_extra,
                generate_unique_id_function=effective_generate_unique_id_function,
                strict_content_type=effective_strict_content_type,
                stream_item_type=route.stream_item_type,
                max_body_size=effective_max_body_size,
            )
            _ = context.app
            return context

        # Fast path for plain APIRoute: safely reuse validated state while keeping
        # fresh mutable collections and distinct ModelField identities per context.
        context.path = effective_path
        context.endpoint = route.endpoint
        context.stream_item_type = route.stream_item_type
        context.summary = route.summary
        context.response_description = route.response_description
        context.deprecated = effective_deprecated
        context.operation_id = route.operation_id
        context.response_model_include = route.response_model_include
        context.response_model_exclude = route.response_model_exclude
        context.response_model_by_alias = route.response_model_by_alias
        context.response_model_exclude_unset = route.response_model_exclude_unset
        context.response_model_exclude_defaults = route.response_model_exclude_defaults
        context.response_model_exclude_none = route.response_model_exclude_none
        context.include_in_schema = effective_include_in_schema
        context.response_class = effective_response_class
        context.dependency_overrides_provider = (
            include_context.dependency_overrides_provider
        )
        context.callbacks = effective_callbacks
        context.openapi_extra = route.openapi_extra
        context.generate_unique_id_function = effective_generate_unique_id_function
        context.strict_content_type = effective_strict_content_type
        validate_max_body_size(effective_max_body_size)
        context.max_body_size = effective_max_body_size
        context.tags = effective_tags
        context.responses = effective_responses
        context.name = get_name(route.endpoint) if route.name is None else route.name
        if not include_context.prefix:
            context.path_regex = route.path_regex
            context.path_format = route.path_format
            context.param_convertors = dict(route.param_convertors)
        else:
            (
                context.path_regex,
                context.path_format,
                context.param_convertors,
            ) = compile_path(effective_path)
        context.methods = (
            {method.upper() for method in route.methods}
            if route.methods is not None
            else {"GET"}
        )
        context.unique_id = _resolve_unique_id(
            cast(_APIRouteLike, context), effective_generate_unique_id_function
        )
        status_code = route.status_code
        if isinstance(status_code, IntEnum):
            status_code = int(status_code)
        context.status_code = status_code
        context.dependencies = effective_dependencies
        if route.description:
            context.description = route.description.split("\f")[0].strip()
        else:
            context.description = (
                inspect.cleandoc(route.endpoint.__doc__ or "").split("\f")[0].strip()
            )

        response_fields: dict[int | str, ModelField] = {}
        orig_response_fields = route.response_fields
        for additional_status_code, response in context.responses.items():
            assert isinstance(response, dict), "An additional response must be a dict"
            model = response.get("model")
            if model:
                assert is_body_allowed_for_status_code(additional_status_code), (
                    f"Status code {additional_status_code} must not have a response body"
                )
                response_name = f"Response_{additional_status_code}_{context.unique_id}"
                orig_field = orig_response_fields.get(additional_status_code)
                if (
                    orig_field is not None
                    and orig_field.field_info.annotation is model
                    and orig_field.field_info.alias is None
                    and orig_field.mode == "serialization"
                ):
                    response_fields[additional_status_code] = (
                        _clone_model_field_with_name(orig_field, response_name)
                    )
                elif (
                    _router_response_fields is not None
                    and (
                        cached_resp := _router_response_fields.get(
                            additional_status_code
                        )
                    )
                    is not None
                    and cached_resp[0] is model
                ):
                    response_fields[additional_status_code] = (
                        _clone_model_field_with_name(cached_resp[1], response_name)
                    )
                else:
                    created_field = create_model_field(
                        name=response_name, type_=model, mode="serialization"
                    )
                    response_fields[additional_status_code] = created_field
                    include_resp = include_context.responses.get(additional_status_code)
                    if (
                        _router_response_fields is not None
                        and isinstance(include_resp, dict)
                        and include_resp.get("model") is model
                    ):
                        _router_response_fields[additional_status_code] = (
                            model,
                            created_field,
                        )
        context.response_fields = response_fields

        assert callable(route.endpoint), "An endpoint must be a callable"
        same_path_params = (
            "{" not in include_context.prefix and "}" not in include_context.prefix
        ) or (
            get_path_param_names(context.path_format)
            == get_path_param_names(route.path_format)
        )
        can_reuse_dependant = (
            route.dependant.call is route.endpoint and same_path_params
        )
        effective_dependant: Dependant
        if can_reuse_dependant:
            prepended_deps: list[Dependant] = []
            router_deps_have_body = False
            if include_context.dependencies:
                path_param_names_fs = (
                    frozenset(get_path_param_names(context.path_format))
                    if "{" in context.path_format
                    else frozenset()
                )
                router_build_cache: _DependantBuildCache | None = None
                for dep_index, depends in enumerate(include_context.dependencies):
                    cached_entry = (
                        _router_dep_cache.get((dep_index, path_param_names_fs))
                        if _router_dep_cache is not None
                        else None
                    )
                    if cached_entry is not None:
                        cached_dep, dep_has_body = cached_entry
                        cloned_sub = copy.copy(cached_dep)
                        cloned_sub.path = context.path_format
                        prepended_deps.append(cloned_sub)
                        if dep_has_body:
                            router_deps_have_body = True
                    else:
                        if router_build_cache is None:
                            router_build_cache = _DependantBuildCache(
                                set(path_param_names_fs)
                            )
                        sub_dep = get_parameterless_sub_dependant(
                            depends=depends,
                            path=context.path_format,
                            _build_cache=router_build_cache,
                        )
                        dep_has_body = bool(_get_flat_body_params(sub_dep))
                        if _router_dep_cache is not None:
                            _router_dep_cache[(dep_index, path_param_names_fs)] = (
                                sub_dep,
                                dep_has_body,
                            )
                            cloned_sub = copy.copy(sub_dep)
                            cloned_sub.path = context.path_format
                            prepended_deps.append(cloned_sub)
                        else:
                            prepended_deps.append(sub_dep)
                        if dep_has_body:
                            router_deps_have_body = True
            effective_dependant = copy.copy(route.dependant)
            effective_dependant.path = context.path_format
            effective_dependant.dependencies = _ScopeTrackedList(
                (*prepended_deps, *route.dependant.dependencies)
            )
            context.dependant = effective_dependant
            if router_deps_have_body:
                body_params = _get_flat_body_params(effective_dependant)
                context._embed_body_fields = _should_embed_body_fields(body_params)
                context.body_field = _get_body_field(
                    body_params=body_params,
                    name=context.unique_id,
                    embed_body_fields=context._embed_body_fields,
                )
                context._body_field_depends_on_unique_id = (
                    context.body_field is not None
                    and (not body_params or context.body_field is not body_params[0])
                )
            else:
                context._embed_body_fields = route._embed_body_fields
                context._body_field_depends_on_unique_id = (
                    route._body_field_depends_on_unique_id
                )
                if (
                    not route._body_field_depends_on_unique_id
                    or context.unique_id == route.unique_id
                ):
                    context.body_field = route.body_field
                else:
                    body_params = _get_flat_body_params(effective_dependant)
                    context.body_field = _get_body_field(
                        body_params=body_params,
                        name=context.unique_id,
                        embed_body_fields=context._embed_body_fields,
                    )
        else:
            (
                effective_dependant,
                body_params,
                context._embed_body_fields,
            ) = _build_dependant_with_parameterless_dependencies(
                path=context.path_format,
                call=route.endpoint,
                dependencies=context.dependencies,
            )
            context.dependant = effective_dependant
            context.body_field = _get_body_field(
                body_params=body_params,
                name=context.unique_id,
                embed_body_fields=context._embed_body_fields,
            )
            context._body_field_depends_on_unique_id = (
                context.body_field is not None
                and (not body_params or context.body_field is not body_params[0])
            )

        is_generator = _is_async_gen_callable(
            effective_dependant.call
        ) or _is_gen_callable(effective_dependant.call)
        context.is_sse_stream = is_generator and lenient_issubclass(
            context.response_class, EventSourceResponse
        )
        context.is_json_stream = is_generator and isinstance(
            context.response_class, DefaultPlaceholder
        )
        context.response_model = route.response_model
        if context.response_model:
            assert is_body_allowed_for_status_code(context.status_code), (
                f"Status code {context.status_code} must not have a response body"
            )
            response_name = "Response_" + context.unique_id
            if (
                route.response_field is not None
                and route.response_field.field_info.annotation is context.response_model
                and route.response_field.field_info.alias is None
                and route.response_field.mode == "serialization"
            ):
                context.response_field = _clone_model_field_with_name(
                    route.response_field, response_name
                )
            else:
                context.response_field = create_model_field(
                    name=response_name,
                    type_=context.response_model,
                    mode="serialization",
                )
        else:
            context.response_field = None
        if context.stream_item_type:
            stream_item_name = "StreamItem_" + context.unique_id
            if (
                route.stream_item_field is not None
                and route.stream_item_field.field_info.annotation
                is context.stream_item_type
                and route.stream_item_field.field_info.alias is None
                and route.stream_item_field.mode == "serialization"
            ):
                context.stream_item_field = _clone_model_field_with_name(
                    route.stream_item_field, stream_item_name
                )
            else:
                context.stream_item_field = create_model_field(
                    name=stream_item_name,
                    type_=context.stream_item_type,
                    mode="serialization",
                )
        else:
            context.stream_item_field = None

        if (
            APIRoute.get_route_handler is not _DEFAULT_API_ROUTE_GET_ROUTE_HANDLER
            or "get_route_handler" in original_route.__dict__
        ):
            _ = context.app
        return context

    @classmethod
    def from_frontend_route_group(
        cls,
        *,
        original_route: "_FrontendRouteGroup",
        include_context: _RouterIncludeContext,
    ) -> "_EffectiveRouteContext":
        dependencies = [*include_context.dependencies, *original_route.dependencies]
        context = cls(
            original_route=original_route,
            frontend_prefix=include_context.prefix,
            dependencies=dependencies,
            dependency_overrides_provider=include_context.dependency_overrides_provider,
        )
        (
            context.dependant,
            _,
            context._embed_body_fields,
        ) = _build_dependant_with_parameterless_dependencies(
            path="",
            call=_frontend_dependency_endpoint,
            dependencies=dependencies,
        )
        return context

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        if isinstance(self.original_route, _FrontendRouteGroup):
            return self.original_route.matches_with_prefix(scope, self.frontend_prefix)
        if not isinstance(self.original_route, APIRoute):
            assert self.starlette_route is not None
            return self.starlette_route.matches(scope)
        if scope["type"] != "http":
            return Match.NONE, {}
        route_path = get_route_path(scope)
        match = self.path_regex.match(route_path)
        if not match:
            return Match.NONE, {}
        matched_params = match.groupdict()
        for key, value in matched_params.items():
            matched_params[key] = self.param_convertors[key].convert(value)
        path_params = dict(scope.get("path_params", {}))
        path_params.update(matched_params)
        child_scope = {"endpoint": self.endpoint, "path_params": path_params}
        methods = self.methods
        if methods and scope["method"] not in methods:
            return Match.PARTIAL, child_scope
        return Match.FULL, child_scope

    def url_path_for(self, name: str, /, **path_params: Any) -> Any:
        if not isinstance(self.original_route, APIRoute):
            assert self.starlette_route is not None
            return self.starlette_route.url_path_for(name, **path_params)
        seen_params = set(path_params.keys())
        param_convertors = self.param_convertors
        expected_params = set(param_convertors.keys())
        if name != self.name or seen_params != expected_params:
            raise routing.NoMatchFound(name, path_params)
        path, remaining_params = routing.replace_params(
            self.path_format, param_convertors, path_params
        )
        assert not remaining_params
        return URLPath(path=path, protocol="http")


@dataclass(frozen=True)
class RouteContext:
    route: BaseRoute
    _route_context: _EffectiveRouteContext | None = field(default=None, repr=False)

    @property
    def original_route(self) -> BaseRoute:
        if self._route_context is not None:
            return self._route_context.original_route
        return self.route

    @property
    def _effective_route(self) -> BaseRoute | _EffectiveRouteContext:
        if self._route_context is not None:
            if self._route_context.starlette_route is not None:
                return self._route_context.starlette_route
            return self._route_context
        return self.route

    @property
    def path(self) -> str | None:
        return getattr(self._effective_route, "path", None)

    @property
    def path_format(self) -> str | None:
        return getattr(self._effective_route, "path_format", None)

    @property
    def name(self) -> str | None:
        return getattr(self._effective_route, "name", None)

    @property
    def methods(self) -> set[str] | None:
        return getattr(self._effective_route, "methods", None)

    @property
    def endpoint(self) -> Callable[..., Any] | None:
        return getattr(self._effective_route, "endpoint", None)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._effective_route, name)


_DynamicCandidateEntry = tuple[
    int,
    "_EffectiveRouteContext | _IncludedRouter",
    str,
    bool,
]


@dataclass(frozen=True, slots=True)
class _CandidatesState:
    candidates: list["_EffectiveRouteContext | _IncludedRouter"]
    static_http_routes: dict[str, list[tuple[int, "_EffectiveRouteContext"]]]
    dynamic_candidates: list[_DynamicCandidateEntry]
    non_http_candidates: tuple["_EffectiveRouteContext | _IncludedRouter", ...]
    version: int
    global_version: int
    mutation_version: int = 0


def _common_prefix(a: str, b: str) -> str:
    limit = min(len(a), len(b))
    index = 0
    while index < limit and a[index] == b[index]:
        index += 1
    return a[:index]


def _collect_router_static_prefix(
    routes: Sequence[BaseRoute],
    *,
    prefix: str,
    current_common: str | None,
) -> tuple[bool, str | None]:
    for route in routes:
        if isinstance(route, _IncludedRouter):
            child_router = route.original_router
            if (
                "matches" in route.__dict__
                or type(child_router) is not APIRouter
                or "matches" in child_router.__dict__
            ):
                return False, None
            ok, current_common = _collect_router_static_prefix(
                child_router.routes,
                prefix=prefix + route.include_context.prefix,
                current_common=current_common,
            )
            if not ok:
                return False, None
            continue
        if isinstance(route, APIRoute):
            if type(route) is not APIRoute or "matches" in route.__dict__:
                return False, None
            if not prefix:
                try:
                    expected_regex, _, expected_convertors = compile_path(route.path)
                except (AssertionError, ValueError):
                    return False, None
                if (
                    route.path_regex != expected_regex
                    or route.param_convertors != expected_convertors
                ):
                    return False, None
            effective_path = prefix + route.path
        elif type(route) in (
            routing.Route,
            APIWebSocketRoute,
            routing.WebSocketRoute,
        ):
            if "matches" in route.__dict__:
                return False, None
            effective_path = prefix + cast(_RouteWithPath, route).path
        elif type(route) is routing.Mount:
            if "matches" in route.__dict__:
                return False, None
            effective_path = (prefix + route.path).rstrip("/")
        else:
            return False, None
        brace_idx = effective_path.find("{")
        literal = effective_path if brace_idx == -1 else effective_path[:brace_idx]
        if current_common is None:
            current_common = literal
        else:
            current_common = _common_prefix(current_common, literal)
        if not current_common:
            return True, ""
    return True, current_common


def _match_http_route(
    route_context: _EffectiveRouteContext,
    route_path: str,
    method: str,
    scope: Scope,
) -> tuple[Match, Scope]:
    match = route_context.path_regex.match(route_path)
    if not match:
        return Match.NONE, {}
    matched_params = match.groupdict()
    param_convertors = route_context.param_convertors
    fast_str_conv = (
        _CAN_FAST_STRING_CONVERTOR
        and _DEFAULT_STRING_CONVERTOR.convert is _DEFAULT_STRING_CONVERTOR_CONVERT
    )
    for key, value in matched_params.items():
        conv = param_convertors[key]
        if (
            not fast_str_conv
            or type(conv) is not _DEFAULT_STRING_CONVERTOR
            or "convert" in conv.__dict__
        ):
            matched_params[key] = conv.convert(value)
    existing_params = scope.get("path_params")
    if existing_params:
        path_params = dict(existing_params)
        path_params.update(matched_params)
    else:
        path_params = matched_params
    child_scope: Scope = {
        "endpoint": route_context.endpoint,
        "path_params": path_params,
        "route": route_context.original_route,
    }
    methods = route_context.methods
    if methods and method not in methods:
        return Match.PARTIAL, child_scope
    return Match.FULL, child_scope


def _build_static_http_child_scope(
    route_context: _EffectiveRouteContext,
    scope: Scope,
) -> Scope:
    existing_params = scope.get("path_params")
    return {
        "endpoint": route_context.endpoint,
        "path_params": dict(existing_params) if existing_params else {},
        "route": route_context.original_route,
    }


def _match_api_route_via_scope(
    route_context: _EffectiveRouteContext,
    scope: Scope,
) -> tuple[Match, Scope]:
    fastapi_scope = _get_fastapi_scope(scope)
    previous_context = fastapi_scope.get(
        _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY, _SCOPE_MISSING
    )
    fastapi_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = route_context
    try:
        return route_context.original_route.matches(scope)
    finally:
        _restore_fastapi_scope_key(
            scope, _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY, previous_context
        )


@dataclass
class _IncludedRouter(BaseRoute):
    original_router: "APIRouter"
    include_context: _RouterIncludeContext
    _effective_routes_lock: Any = field(
        default_factory=threading.Lock, repr=False, compare=False
    )
    _effective_candidates: list["_EffectiveRouteContext | _IncludedRouter"] = field(
        default_factory=list
    )
    _effective_candidates_version: int | None = None
    _candidates_state: _CandidatesState | None = field(
        default=None, repr=False, compare=False
    )
    _static_prefix_cache: tuple[str | None, int] | None = field(
        default=None, repr=False, compare=False
    )
    _effective_low_priority_routes: list["_EffectiveRouteContext"] = field(
        default_factory=list
    )
    _effective_low_priority_routes_version: int | None = None

    def __setattr__(self, name: str, value: Any) -> None:
        should_mark = name in _ROUTER_DISPATCH_MUTATION_ATTRS and (
            name in _ROUTER_ALWAYS_MARK_ATTRS or name in self.__dict__
        )
        super().__setattr__(name, value)
        if should_mark:
            _mark_route_mutated()

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name in _ROUTER_DISPATCH_MUTATION_ATTRS:
            _mark_route_mutated()

    def _get_static_prefix(self) -> str | None:
        if (
            APIRouter.matches is not _DEFAULT_API_ROUTER_MATCHES
            or APIRoute.matches is not _DEFAULT_API_ROUTE_MATCHES
            or routing.Route.matches is not _DEFAULT_STARLETTE_ROUTE_MATCHES
            or "matches" in self.__dict__
            or type(self.original_router) is not APIRouter
            or "matches" in self.original_router.__dict__
        ):
            return None
        global_version = _global_routes_version
        cached = self._static_prefix_cache
        if cached is not None and cached[1] == global_version:
            return cached[0]
        ok, common = _collect_router_static_prefix(
            self.original_router.routes,
            prefix=self.include_context.prefix,
            current_common=None,
        )
        static_prefix = common if ok and common else None
        self._static_prefix_cache = (static_prefix, global_version)
        return static_prefix

    def _get_candidates_state(self) -> _CandidatesState:
        orig_router = self.original_router
        can_use_global_version = (
            type(orig_router)._get_routes_version is _DEFAULT_GET_ROUTES_VERSION
            and "_get_routes_version" not in orig_router.__dict__
        )
        if can_use_global_version:
            state = self._candidates_state
            if state is not None and state.global_version == _global_routes_version:
                return state
        with self._effective_routes_lock:
            global_version = _global_routes_version
            mutation_version = _route_mutation_version
            routes_version = orig_router._get_routes_version()
            state = self._candidates_state
            if (
                state is not None
                and routes_version == self._effective_candidates_version
                and state.mutation_version == mutation_version
            ):
                if state.global_version != global_version:
                    state = _CandidatesState(
                        candidates=state.candidates,
                        static_http_routes=state.static_http_routes,
                        dynamic_candidates=state.dynamic_candidates,
                        non_http_candidates=state.non_http_candidates,
                        version=state.version,
                        global_version=global_version,
                        mutation_version=mutation_version,
                    )
                    self._candidates_state = state
                return state
            router_dep_cache: dict[
                tuple[int, frozenset[str]], tuple[Dependant, bool]
            ] = {}
            router_response_fields: dict[int | str, tuple[Any, ModelField]] = {}
            effective_candidates: list[_EffectiveRouteContext | _IncludedRouter] = []
            static_http_routes: dict[str, list[tuple[int, _EffectiveRouteContext]]] = {}
            dynamic_candidates: list[_DynamicCandidateEntry] = []
            non_http_candidates: list[_EffectiveRouteContext | _IncludedRouter] = []
            for route in orig_router.routes:
                if isinstance(route, _IncludedRouter):
                    child_context = self.include_context.combine(route.include_context)
                    child_branch = _IncludedRouter(
                        original_router=route.original_router,
                        include_context=child_context,
                    )
                    idx = len(effective_candidates)
                    effective_candidates.append(child_branch)
                    dynamic_candidates.append((idx, child_branch, "", False))
                    non_http_candidates.append(child_branch)
                    continue
                route_context = self._build_effective_context(
                    route,
                    _router_dep_cache=router_dep_cache,
                    _router_response_fields=router_response_fields,
                )
                if route_context is not None:
                    idx = len(effective_candidates)
                    effective_candidates.append(route_context)
                    orig_route = route_context.original_route
                    if (
                        type(orig_route) is APIRoute
                        and "matches" not in orig_route.__dict__
                    ):
                        route_path = route_context.path
                        path_regex = route_context.path_regex
                        if (
                            not route_context.param_convertors
                            and route_path.startswith("/")
                            and path_regex.pattern == f"^{re.escape(route_path)}$"
                            and path_regex.flags == re.UNICODE
                        ):
                            static_http_routes.setdefault(route_path, []).append(
                                (idx, route_context)
                            )
                        else:
                            dyn_prefix = ""
                            if route_path.startswith("/"):
                                expected_regex: re.Pattern[str] | None = None
                                expected_convertors: dict[str, Any] | None = None
                                try:
                                    expected_regex, _, expected_convertors = (
                                        compile_path(route_path)
                                    )
                                except (AssertionError, ValueError):
                                    pass
                                if (
                                    expected_regex is not None
                                    and path_regex == expected_regex
                                    and route_context.param_convertors
                                    == expected_convertors
                                ):
                                    brace_idx = route_path.find("{")
                                    dyn_prefix = (
                                        route_path
                                        if brace_idx == -1
                                        else route_path[:brace_idx]
                                    )
                            dynamic_candidates.append(
                                (idx, route_context, dyn_prefix, True)
                            )
                    else:
                        dynamic_candidates.append((idx, route_context, "", False))
                        non_http_candidates.append(route_context)
            new_state = _CandidatesState(
                candidates=effective_candidates,
                static_http_routes=static_http_routes,
                dynamic_candidates=dynamic_candidates,
                non_http_candidates=tuple(non_http_candidates),
                version=routes_version,
                global_version=global_version,
                mutation_version=mutation_version,
            )
            self._effective_candidates = effective_candidates
            self._effective_candidates_version = routes_version
            self._candidates_state = new_state
            return new_state

    def effective_candidates(self) -> list["_EffectiveRouteContext | _IncludedRouter"]:
        return self._get_candidates_state().candidates

    def effective_low_priority_routes(self) -> list["_EffectiveRouteContext"]:
        routes_version = self.original_router._get_routes_version()
        if routes_version == self._effective_low_priority_routes_version:
            return self._effective_low_priority_routes
        with self._effective_routes_lock:
            routes_version = self.original_router._get_routes_version()
            if routes_version == self._effective_low_priority_routes_version:
                return self._effective_low_priority_routes
            effective_low_priority_routes: list[_EffectiveRouteContext] = []
            for route in self.original_router._low_priority_routes:
                route_context = self._build_effective_context(route)
                if route_context is not None:
                    if not isinstance(route, APIRoute):
                        effective_route = route_context.starlette_route or route
                        route_context.app = wrap_app_with_body_limit(
                            effective_route.handle, self.include_context.max_body_size
                        )
                    effective_low_priority_routes.append(route_context)
            for route in self.original_router.routes:
                if isinstance(route, _IncludedRouter):
                    child_context = self.include_context.combine(route.include_context)
                    child_branch = _IncludedRouter(
                        original_router=route.original_router,
                        include_context=child_context,
                    )
                    effective_low_priority_routes.extend(
                        child_branch.effective_low_priority_routes()
                    )
            self._effective_low_priority_routes = effective_low_priority_routes
            self._effective_low_priority_routes_version = routes_version
            return effective_low_priority_routes

    def _build_effective_context(
        self,
        route: BaseRoute,
        *,
        _router_dep_cache: dict[tuple[int, frozenset[str]], tuple[Dependant, bool]]
        | None = None,
        _router_response_fields: dict[int | str, tuple[Any, ModelField]] | None = None,
    ) -> _EffectiveRouteContext | None:
        if isinstance(route, APIRoute):
            return _EffectiveRouteContext.from_api_route(
                original_route=route,
                include_context=self.include_context,
                _router_dep_cache=_router_dep_cache,
                _router_response_fields=_router_response_fields,
            )
        if isinstance(route, _FrontendRouteGroup):
            return _EffectiveRouteContext.from_frontend_route_group(
                original_route=route,
                include_context=self.include_context,
            )
        if isinstance(route, routing.Route):
            starlette_route: BaseRoute = routing.Route(
                self.include_context.path_for(route),
                endpoint=route.endpoint,
                methods=list(route.methods or []),
                name=route.name,
                include_in_schema=route.include_in_schema,
            )
            return _EffectiveRouteContext(
                original_route=route,
                starlette_route=starlette_route,
            )
        if isinstance(route, APIWebSocketRoute):
            starlette_route = APIWebSocketRoute(
                self.include_context.path_for(route),
                endpoint=route.endpoint,
                name=route.name,
                dependencies=[*self.include_context.dependencies, *route.dependencies],
                dependency_overrides_provider=(
                    self.include_context.dependency_overrides_provider
                ),
            )
            return _EffectiveRouteContext(
                original_route=route,
                starlette_route=starlette_route,
            )
        if isinstance(route, routing.WebSocketRoute):
            starlette_route = routing.WebSocketRoute(
                self.include_context.path_for(route), route.endpoint, name=route.name
            )
            return _EffectiveRouteContext(
                original_route=route,
                starlette_route=starlette_route,
            )
        if isinstance(route, routing.Mount):
            starlette_route = copy.copy(route)
            starlette_route.path = self.include_context.path_for(route).rstrip("/")
            (
                starlette_route.path_regex,
                starlette_route.path_format,
                starlette_route.param_convertors,
            ) = compile_path(starlette_route.path + "/{path:path}")
            return _EffectiveRouteContext(
                original_route=route,
                starlette_route=starlette_route,
            )
        if isinstance(route, routing.Host):
            if self.include_context.prefix:
                prefixed_app: ASGIApp = routing.Router(
                    routes=[routing.Mount(self.include_context.prefix, app=route.app)]
                )
            else:
                prefixed_app = route.app
            starlette_route = routing.Host(
                route.host, app=prefixed_app, name=route.name
            )
            return _EffectiveRouteContext(
                original_route=route,
                starlette_route=starlette_route,
            )
        return None

    def _match(
        self, scope: Scope
    ) -> tuple[Match, Scope, BaseRoute | None, _EffectiveRouteContext | None]:
        state = self._get_candidates_state()
        scope_type = scope["type"]
        route_path = get_route_path(scope) if "path" in scope else ""
        use_fast_api_route = APIRoute.matches is _DEFAULT_API_ROUTE_MATCHES
        use_fast_router = APIRouter.matches is _DEFAULT_API_ROUTER_MATCHES

        best_match: Match = Match.NONE
        best_child_scope: Scope = {}
        best_route: BaseRoute | None = None
        best_context: _EffectiveRouteContext | None = None

        if (
            scope_type == "http"
            and use_fast_api_route
            and "path" in scope
            and "method" in scope
            and "\n" not in route_path
        ):
            method: str = scope["method"]
            best_full_idx: int | None = None
            best_full_ctx: _EffectiveRouteContext | None = None
            best_full_scope: Scope | None = None
            best_partial_idx: int | None = None
            best_partial_ctx: _EffectiveRouteContext | None = None
            best_partial_scope: Scope | None = None

            static_entries = state.static_http_routes.get(route_path)
            if static_entries is not None:
                for static_idx, static_ctx in static_entries:
                    if "matches" in static_ctx.original_route.__dict__:
                        match, child_scope = _match_api_route_via_scope(
                            static_ctx, scope
                        )
                        if match == Match.FULL:
                            best_full_idx = static_idx
                            best_full_ctx = static_ctx
                            best_full_scope = child_scope
                            break
                        if match == Match.PARTIAL and best_partial_idx is None:
                            best_partial_idx = static_idx
                            best_partial_ctx = static_ctx
                            best_partial_scope = child_scope
                        continue
                    methods = static_ctx.methods
                    if not methods or method in methods:
                        best_full_idx = static_idx
                        best_full_ctx = static_ctx
                        best_full_scope = None
                        break
                    if best_partial_idx is None:
                        best_partial_idx = static_idx
                        best_partial_ctx = static_ctx
                        best_partial_scope = None

            dyn_partial: (
                tuple[int, Scope, BaseRoute, _EffectiveRouteContext | None] | None
            ) = None
            for (
                dyn_idx,
                candidate,
                dyn_prefix,
                is_plain_api_route,
            ) in state.dynamic_candidates:
                if best_full_idx is not None and dyn_idx > best_full_idx:
                    break
                if is_plain_api_route:
                    if dyn_prefix and not route_path.startswith(dyn_prefix):
                        continue
                    route_ctx = cast(_EffectiveRouteContext, candidate)
                    orig_route = route_ctx.original_route
                    if "matches" not in orig_route.__dict__:
                        match, child_scope = _match_http_route(
                            route_ctx, route_path, method, scope
                        )
                    else:
                        match, child_scope = _match_api_route_via_scope(
                            route_ctx, scope
                        )
                    route: BaseRoute = orig_route
                    route_context: _EffectiveRouteContext | None = route_ctx
                elif isinstance(candidate, _IncludedRouter):
                    if use_fast_router:
                        child_prefix = candidate._get_static_prefix()
                        if child_prefix is not None and not route_path.startswith(
                            child_prefix
                        ):
                            continue
                        if (
                            type(candidate.original_router) is APIRouter
                            and "matches" not in candidate.original_router.__dict__
                        ):
                            match, _, _, _ = candidate._match(scope)
                            child_scope = {}
                        else:
                            match, child_scope = candidate.matches(scope)
                    else:
                        match, child_scope = candidate.matches(scope)
                    route = candidate
                    route_context = None
                elif isinstance(candidate.original_route, APIRoute):
                    route_context = candidate
                    match, child_scope = _match_api_route_via_scope(candidate, scope)
                    route = candidate.original_route
                else:
                    route_context = candidate
                    match, child_scope = candidate.matches(scope)
                    route = candidate.starlette_route or candidate.original_route

                if match == Match.FULL:
                    best_match = Match.FULL
                    best_child_scope = child_scope
                    best_route = route
                    best_context = route_context
                    break
                if match == Match.PARTIAL and dyn_partial is None:
                    dyn_partial = (dyn_idx, child_scope, route, route_context)

            if best_match == Match.NONE:
                if best_full_ctx is not None:
                    best_match = Match.FULL
                    best_child_scope = (
                        best_full_scope
                        if best_full_scope is not None
                        else _build_static_http_child_scope(best_full_ctx, scope)
                    )
                    best_route = best_full_ctx.original_route
                    best_context = best_full_ctx
                elif dyn_partial is not None and (
                    best_partial_idx is None or dyn_partial[0] < best_partial_idx
                ):
                    _, best_child_scope, best_route, best_context = dyn_partial
                    best_match = Match.PARTIAL
                elif best_partial_ctx is not None:
                    best_match = Match.PARTIAL
                    best_child_scope = (
                        best_partial_scope
                        if best_partial_scope is not None
                        else _build_static_http_child_scope(best_partial_ctx, scope)
                    )
                    best_route = best_partial_ctx.original_route
                    best_context = best_partial_ctx
        else:
            partial: tuple[Scope, BaseRoute, _EffectiveRouteContext | None] | None = (
                None
            )
            cand_iterable: Sequence[_EffectiveRouteContext | _IncludedRouter] = (
                state.non_http_candidates
                if (scope_type != "http" and use_fast_api_route)
                else state.candidates
            )
            for candidate in cand_iterable:
                if isinstance(candidate, _IncludedRouter):
                    if use_fast_router:
                        child_prefix = candidate._get_static_prefix()
                        if child_prefix is not None and not route_path.startswith(
                            child_prefix
                        ):
                            continue
                    match, child_scope = candidate.matches(scope)
                    route = candidate
                    route_context = None
                elif isinstance(candidate.original_route, APIRoute):
                    route_context = candidate
                    match, child_scope = _match_api_route_via_scope(candidate, scope)
                    route = candidate.original_route
                else:
                    route_context = candidate
                    match, child_scope = candidate.matches(scope)
                    route = candidate.starlette_route or candidate.original_route
                if match == Match.FULL:
                    best_match = Match.FULL
                    best_child_scope = child_scope
                    best_route = route
                    best_context = route_context
                    break
                if match == Match.PARTIAL and partial is None:
                    partial = (child_scope, route, route_context)
            if best_match == Match.NONE and partial is not None:
                best_child_scope, best_route, best_context = partial
                best_match = Match.PARTIAL

        if best_match != Match.NONE and best_route is not None:
            fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY)
            if isinstance(fastapi_scope, dict):
                match_plan = fastapi_scope.get(_FASTAPI_MATCH_PLAN_KEY)
                if match_plan is not None:
                    match_plan[id(self)] = (
                        (
                            scope_type,
                            scope.get("path"),
                            scope.get("root_path"),
                            scope.get("method"),
                        ),
                        best_match,
                        best_child_scope,
                        best_route,
                        best_context,
                    )
        return best_match, best_child_scope, best_route, best_context

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        static_prefix = self._get_static_prefix()
        if static_prefix is not None and not (
            get_route_path(scope) if "path" in scope else ""
        ).startswith(static_prefix):
            return Match.NONE, {}
        if (
            type(self.original_router) is APIRouter
            and APIRouter.matches is _DEFAULT_API_ROUTER_MATCHES
            and "matches" not in self.original_router.__dict__
        ):
            match, _, _, _ = self._match(scope)
            return match, {}
        fastapi_scope = _get_fastapi_scope(scope)
        previous_router = fastapi_scope.get(
            _FASTAPI_INCLUDED_ROUTER_KEY, _SCOPE_MISSING
        )
        fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = self
        try:
            match, _ = self.original_router.matches(scope)
            return match, {}
        finally:
            _restore_fastapi_scope_key(
                scope, _FASTAPI_INCLUDED_ROUTER_KEY, previous_router
            )

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        _apply_router_form_limits(scope, self.include_context.form_limits)
        fastapi_scope = _get_fastapi_scope(scope)
        fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = self
        if (
            type(self.original_router) is APIRouter
            and APIRouter.handle is _DEFAULT_API_ROUTER_HANDLE
            and "handle" not in self.original_router.__dict__
        ):
            await self._handle_selected(scope, receive, send)
            return
        fastapi_scope.pop(_FASTAPI_MATCH_PLAN_KEY, None)
        await self.original_router.handle(scope, receive, send)

    async def _handle_selected(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY)
        match_plan = (
            fastapi_scope.get(_FASTAPI_MATCH_PLAN_KEY)
            if isinstance(fastapi_scope, dict)
            else None
        )
        planned = match_plan.pop(id(self), None) if match_plan is not None else None
        if planned is not None and planned[0] == (
            scope.get("type"),
            scope.get("path"),
            scope.get("root_path"),
            scope.get("method"),
        ):
            _, match, child_scope, route, effective_context = planned
        else:
            match, child_scope, route, effective_context = self._match(scope)
        if match == Match.NONE or route is None:
            if isinstance(fastapi_scope, dict):
                fastapi_scope.pop(_FASTAPI_MATCH_PLAN_KEY, None)
            default = wrap_app_with_body_limit(
                self.original_router.default, self.include_context.max_body_size
            )
            await default(scope, receive, send)
            return
        _update_scope(scope, child_scope)
        if isinstance(route, _IncludedRouter):
            await route.handle(scope, receive, send)
            return
        if isinstance(fastapi_scope, dict):
            fastapi_scope.pop(_FASTAPI_MATCH_PLAN_KEY, None)
        if effective_context is not None:
            _route_selected(
                scope=scope,
                path=getattr(effective_context.starlette_route, "path_format", None)
                or effective_context.path_format,
                mount=isinstance(route, routing.Mount),
            )
            _get_fastapi_scope(scope)[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = (
                effective_context
            )
            original_route = effective_context.original_route
            if isinstance(original_route, APIRoute):
                scope["route"] = original_route
                await original_route.handle(scope, receive, send)
                return
        # FastAPI routes already apply their resolved limit in effective_context.app.
        # Other routes, including mounts, inherit this inclusion's default.
        handle = wrap_app_with_body_limit(
            route.handle, self.include_context.max_body_size
        )
        await handle(scope, receive, send)

    def effective_route_contexts(self) -> Iterator[_EffectiveRouteContext]:
        for candidate in self.effective_candidates():
            if isinstance(candidate, _IncludedRouter):
                yield from candidate.effective_route_contexts()
            else:
                yield candidate

    def url_path_for(self, name: str, /, **path_params: Any) -> Any:
        for route_context in self.effective_route_contexts():
            try:
                return route_context.url_path_for(name, **path_params)
            except routing.NoMatchFound:
                pass
        raise routing.NoMatchFound(name, path_params)


def _iter_included_route_candidates(routes: Sequence[BaseRoute]) -> Iterator[BaseRoute]:
    for route, route_context in _iter_routes_with_context(routes):
        if route_context is not None and route_context.starlette_route is not None:
            yield route_context.starlette_route
        else:
            yield route


def iter_route_contexts(
    routes: Sequence[BaseRoute | RouteContext],
) -> Iterator[RouteContext]:
    for route in routes:
        if isinstance(route, RouteContext):
            yield route
            continue
        for original_route, route_context in _iter_routes_with_context([route]):
            if route_context is None:
                yield RouteContext(original_route)
            else:
                yield RouteContext(original_route, route_context)


def _iter_routes_with_context(
    routes: Sequence[BaseRoute],
) -> Iterator[tuple[BaseRoute, _EffectiveRouteContext | None]]:
    for route in routes:
        if isinstance(route, _IncludedRouter):
            for route_context in route.effective_route_contexts():
                yield route_context.original_route, route_context
        else:
            yield route, None


def _validate_non_empty_paths(
    routes: Sequence[BaseRoute],
    *,
    prefix: str = "",
    in_included: bool = False,
) -> None:
    for route in routes:
        if isinstance(route, _IncludedRouter):
            _validate_non_empty_paths(
                route.original_router.routes,
                prefix=prefix + route.include_context.prefix,
                in_included=True,
            )
            continue
        if isinstance(route, (_FrontendRouteGroup, routing.Host)):
            continue
        if in_included and not isinstance(
            route,
            (
                APIRoute,
                routing.Route,
                APIWebSocketRoute,
                routing.WebSocketRoute,
                routing.Mount,
            ),
        ):
            continue
        raw_path = getattr(route, "path", None)
        if raw_path is None:
            continue
        if in_included and isinstance(route, routing.Mount):
            effective_path = (prefix + raw_path).rstrip("/")
        else:
            effective_path = prefix + raw_path
        if not effective_path:
            name = getattr(route, "name", "unknown")
            raise FastAPIError(
                f"Prefix and path cannot be both empty (path operation: {name})"
            )


def _normalize_frontend_path(path: str) -> str:
    if not path:
        raise AssertionError("A frontend path cannot be empty")
    if not path.startswith("/"):
        raise AssertionError("A frontend path must start with '/'")
    if path != "/":
        path = path.rstrip("/")
    return path


def _join_frontend_paths(prefix: str, path: str) -> str:
    if not prefix:
        return path
    if path == "/":
        return prefix
    return prefix + path


def _frontend_path_specificity(path: str) -> int:
    if path == "/":
        return 0
    return len(path)


def _get_resolved_absolute_path(path: str | os.PathLike[str]) -> str:
    return os.path.realpath(os.fspath(path))


def _resolve_frontend_check_dir(
    *,
    directory: str | os.PathLike[str],
    check_dir: bool | Literal["auto"],
) -> bool:
    if check_dir != "auto":
        return check_dir
    if os.environ.get("FASTAPI_ENV") != "development":
        return True
    if not os.path.isdir(directory):
        warnings.warn(
            f"Frontend directory '{directory}' does not exist. "
            f"Resolved absolute path: '{_get_resolved_absolute_path(directory)}'",
            stacklevel=3,
        )
    return False


class _FrontendStaticFiles(StaticFiles):
    def __init__(
        self,
        *,
        directory: str | os.PathLike[str],
        fallback: Literal["auto", "index.html", "404.html"] | None,
        check_dir: bool,
    ) -> None:
        self.fallback = fallback
        if check_dir and not os.path.isdir(directory):
            raise RuntimeError(
                f"Frontend directory '{directory}' does not exist. "
                f"Resolved absolute path: '{_get_resolved_absolute_path(directory)}'"
            )
        super().__init__(
            directory=directory,
            html=True,
            check_dir=check_dir,
            follow_symlink=False,
        )
        if check_dir and fallback in {"index.html", "404.html"}:
            self._check_fallback_file(fallback)

    def _check_fallback_file(self, fallback: str) -> None:
        _, stat_result = self.lookup_path(fallback)
        if stat_result is None or not stat.S_ISREG(stat_result.st_mode):
            raise RuntimeError(
                f"Frontend fallback file '{fallback}' does not exist in "
                f"directory '{self.directory}'. Resolved absolute directory: "
                f"'{self._get_resolved_directory()}'"
            )

    def _get_resolved_directory(self) -> str:
        assert self.directory is not None
        return _get_resolved_absolute_path(self.directory)

    def get_path(self, scope: Scope) -> str:
        path = _get_fastapi_scope(scope).get(_FASTAPI_FRONTEND_PATH_KEY, "")
        assert isinstance(path, str)
        return os.path.normpath(os.path.join(*path.split("/")))

    async def get_response_for_scope(self, scope: Scope) -> Response:
        if not self.config_checked:
            await self.check_config()
            self.config_checked = True
        return await self.get_response(self.get_path(scope), scope)

    async def get_response(self, path: str, scope: Scope) -> Response:
        if scope["method"] not in ("GET", "HEAD"):
            if await self._lookup_static_resource(path) is not None:
                raise HTTPException(status_code=405)
            raise HTTPException(status_code=404)

        static_resource = await self._lookup_static_resource(path)
        if static_resource is not None:
            full_path, stat_result, is_directory_index = static_resource
            if is_directory_index and not scope["path"].endswith("/"):
                url = URL(scope=scope)
                url = url.replace(path=url.path + "/")
                return RedirectResponse(url=url)
            return self.file_response(full_path, stat_result, scope)

        if self.fallback == "404.html" or (
            self.fallback == "auto" and await self._fallback_file_exists("404.html")
        ):
            return await self._fallback_response("404.html", scope, status_code=404)

        if (
            self.fallback == "index.html"
            or (
                self.fallback == "auto"
                and await self._fallback_file_exists("index.html")
            )
        ) and _is_frontend_navigation_request(scope):
            return await self._fallback_response("index.html", scope, status_code=200)

        raise HTTPException(status_code=404)

    async def _lookup_path(self, path: str) -> tuple[str, os.stat_result | None]:
        try:
            return await run_in_threadpool(self.lookup_path, path)
        except PermissionError:
            raise HTTPException(status_code=401) from None
        except OSError as exc:
            if exc.errno == errno.ENAMETOOLONG:
                raise HTTPException(status_code=404) from None
            raise exc
        except ValueError:
            raise HTTPException(status_code=404) from None

    async def _lookup_static_resource(
        self, path: str
    ) -> tuple[str, os.stat_result, bool] | None:
        full_path, stat_result = await self._lookup_path(path)
        if stat_result is None:
            return None
        if stat.S_ISREG(stat_result.st_mode):
            return full_path, stat_result, False
        if stat.S_ISDIR(stat_result.st_mode):
            index_path = os.path.join(path, "index.html")
            full_path, stat_result = await self._lookup_path(index_path)
            if stat_result is not None and stat.S_ISREG(stat_result.st_mode):
                return full_path, stat_result, True
        return None

    async def _fallback_file_exists(self, fallback: str) -> bool:
        _, stat_result = await run_in_threadpool(self.lookup_path, fallback)
        return stat_result is not None and stat.S_ISREG(stat_result.st_mode)

    async def _fallback_response(
        self, fallback: str, scope: Scope, *, status_code: int
    ) -> Response:
        full_path, stat_result = await run_in_threadpool(self.lookup_path, fallback)
        if stat_result is None or not stat.S_ISREG(stat_result.st_mode):
            raise RuntimeError(
                f"Frontend fallback file '{fallback}' does not exist in "
                f"directory '{self.directory}'. Resolved absolute directory: "
                f"'{self._get_resolved_directory()}'"
            )
        return self.file_response(
            full_path, stat_result, scope, status_code=status_code
        )


def _iter_accept_media_types(accept: str) -> Iterator[tuple[str, float]]:
    for raw_value in accept.split(","):
        message = email.message.Message()
        message["content-type"] = raw_value.strip()
        q = message.get_param("q")
        quality = 1.0
        if isinstance(q, str):
            try:
                quality = float(q)
            except ValueError:
                pass
        yield (
            f"{message.get_content_maintype()}/{message.get_content_subtype()}",
            quality,
        )


def _is_frontend_navigation_request(scope: Scope) -> bool:
    request = Request(scope)
    for media_type, quality in _iter_accept_media_types(
        request.headers.get("accept", "")
    ):
        if media_type in {"text/html", "application/xhtml+xml"} and quality != 0:
            return True
    return False


class _FrontendRoute(BaseRoute):
    def __init__(
        self,
        path: str,
        *,
        directory: str | os.PathLike[str],
        fallback: Literal["auto", "index.html", "404.html"] | None = "auto",
        check_dir: bool,
    ) -> None:
        if fallback not in {"auto", "index.html", "404.html", None}:
            raise AssertionError(
                "fallback must be 'auto', 'index.html', '404.html', or None"
            )
        self.path = _normalize_frontend_path(path)
        self.methods = {"GET", "HEAD"}
        self.app = _FrontendStaticFiles(
            directory=directory, fallback=fallback, check_dir=check_dir
        )

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        return self.matches_with_path(scope, self.path)

    def matches_with_path(self, scope: Scope, path: str) -> tuple[Match, Scope]:
        if scope["type"] != "http":
            return Match.NONE, {}
        frontend_path = self._get_frontend_path(path, get_route_path(scope))
        if frontend_path is None:
            return Match.NONE, {}
        child_scope = {
            _FASTAPI_SCOPE_KEY: {
                _FASTAPI_FRONTEND_PATH_KEY: frontend_path,
                _FASTAPI_FRONTEND_SPECIFICITY_KEY: _frontend_path_specificity(path),
            }
        }
        if scope["method"] not in self.methods:
            return Match.PARTIAL, child_scope
        return Match.FULL, child_scope

    def _get_frontend_path(self, path: str, route_path: str) -> str | None:
        if path == "/":
            return route_path.lstrip("/")
        if route_path == path:
            return ""
        prefix = path + "/"
        if route_path.startswith(prefix):
            return route_path[len(prefix) :]
        return None

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        response = await self.app.get_response_for_scope(scope)
        await response(scope, receive, send)

    def url_path_for(self, name: str, /, **path_params: Any) -> URLPath:
        raise NoMatchFound(name, path_params)


class _FrontendRouteGroup(BaseRoute):
    def __init__(
        self,
        *,
        dependencies: Sequence[params.Depends] | None = None,
        dependency_overrides_provider: Any | None = None,
    ) -> None:
        self.routes: list[_FrontendRoute] = []
        self.dependencies = list(dependencies or [])
        self.dependency_overrides_provider = dependency_overrides_provider
        (
            self.dependant,
            _,
            self._embed_body_fields,
        ) = _build_dependant_with_parameterless_dependencies(
            path="",
            call=_frontend_dependency_endpoint,
            dependencies=self.dependencies,
        )

    def add_frontend_route(
        self,
        path: str,
        *,
        directory: str | os.PathLike[str],
        fallback: Literal["auto", "index.html", "404.html"] | None = "auto",
        check_dir: bool,
    ) -> None:
        self.routes.append(
            _FrontendRoute(
                path,
                directory=directory,
                fallback=fallback,
                check_dir=check_dir,
            )
        )

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        match, child_scope, _ = self._match(scope, prefix="")
        return match, child_scope

    def matches_with_prefix(self, scope: Scope, prefix: str) -> tuple[Match, Scope]:
        match, child_scope, _ = self._match(scope, prefix=prefix)
        return match, child_scope

    def _match(
        self, scope: Scope, *, prefix: str
    ) -> tuple[Match, Scope, _FrontendRoute | None]:
        full: tuple[Scope, _FrontendRoute, int] | None = None
        partial: tuple[Scope, _FrontendRoute, int] | None = None
        for route in self.routes:
            path = _join_frontend_paths(prefix, route.path)
            match, child_scope = route.matches_with_path(scope, path)
            specificity = _frontend_path_specificity(path)
            if match == Match.FULL:
                if full is None or specificity > full[2]:
                    full = (child_scope, route, specificity)
            elif match == Match.PARTIAL:
                if partial is None or specificity > partial[2]:
                    partial = (child_scope, route, specificity)
        if full is not None:
            child_scope, route, _ = full
            return Match.FULL, child_scope, route
        if partial is not None:
            child_scope, route, _ = partial
            return Match.PARTIAL, child_scope, route
        return Match.NONE, {}, None

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        effective_context = _get_scope_effective_route_context(scope)
        if (
            isinstance(effective_context, _EffectiveRouteContext)
            and effective_context.original_route is self
        ):
            prefix = effective_context.frontend_prefix
            dependant = effective_context.dependant
            dependency_overrides_provider = (
                effective_context.dependency_overrides_provider
            )
            embed_body_fields = effective_context._embed_body_fields
        else:
            prefix = ""
            dependant = self.dependant
            dependency_overrides_provider = self.dependency_overrides_provider
            embed_body_fields = self._embed_body_fields
        match, child_scope, route = self._match(scope, prefix=prefix)
        if match == Match.NONE or route is None:
            raise HTTPException(status_code=404)
        _update_scope(scope, child_scope)
        _route_selected(
            scope=scope,
            path=_join_frontend_paths(prefix, route.path).rstrip("/") + "/{path}",
        )
        if match == Match.FULL and dependant and dependant.dependencies:
            await self._handle_with_dependencies(
                scope,
                receive,
                send,
                route=route,
                dependant=dependant,
                dependency_overrides_provider=dependency_overrides_provider,
                embed_body_fields=embed_body_fields,
            )
            return
        await route.handle(scope, receive, send)

    def url_path_for(self, name: str, /, **path_params: Any) -> URLPath:
        raise NoMatchFound(name, path_params)

    # TODO: probably move this out of the Route / Route Group, same in APIRoute
    # this should probably be top level FastAPI logic, not part of APIRoute and
    # duplicated here
    async def _handle_with_dependencies(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        *,
        route: _FrontendRoute,
        dependant: Dependant,
        dependency_overrides_provider: Any | None,
        embed_body_fields: bool,
    ) -> None:
        request = Request(scope, receive, send)
        previous_inner_astack = scope.get("fastapi_inner_astack", _SCOPE_MISSING)
        previous_function_astack = scope.get("fastapi_function_astack", _SCOPE_MISSING)
        response_awaited = False
        try:
            async with AsyncExitStack() as request_stack:
                scope["fastapi_inner_astack"] = request_stack
                response: Response | None = None
                try:
                    async with AsyncExitStack() as function_stack:
                        scope["fastapi_function_astack"] = function_stack
                        solved_result = await solve_dependencies(
                            request=request,
                            dependant=dependant,
                            dependency_overrides_provider=dependency_overrides_provider,
                            async_exit_stack=request_stack,
                            embed_body_fields=embed_body_fields,
                        )
                        if solved_result.errors:
                            raise RequestValidationError(solved_result.errors)
                        response = await route.app.get_response_for_scope(scope)
                        if response.background is None:
                            response.background = solved_result.background_tasks
                        if solved_result._response is not None:
                            response.headers.raw.extend(
                                solved_result._response.headers.raw
                            )
                finally:
                    if previous_function_astack is _SCOPE_MISSING:
                        scope.pop("fastapi_function_astack", None)
                    else:
                        scope["fastapi_function_astack"] = previous_function_astack
                if response is None:
                    raise FastAPIError(
                        "Response not awaited. There's a high chance that the "
                        "application code is raising an exception and a dependency with yield "
                        "has a block with a bare except, or a block with except Exception, "
                        "and is not raising the exception again. Read more about it in the "
                        "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                    )
                await response(scope, receive, send)
                response_awaited = True
            if not response_awaited:
                raise FastAPIError(
                    "Response not awaited. There's a high chance that the "
                    "application code is raising an exception and a dependency with yield "
                    "has a block with a bare except, or a block with except Exception, "
                    "and is not raising the exception again. Read more about it in the "
                    "docs: https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-with-yield/#dependencies-with-yield-and-except"
                )
        finally:
            if previous_inner_astack is _SCOPE_MISSING:
                scope.pop("fastapi_inner_astack", None)
            else:
                scope["fastapi_inner_astack"] = previous_inner_astack


class _TrackedRouteList(list[BaseRoute]):
    def __init__(
        self,
        router: "APIRouter",
        routes: Iterable[BaseRoute] = (),
    ) -> None:
        super().__init__(routes)
        self._router_ref = weakref.ref(router)

    def _notify(self) -> None:
        router = self._router_ref()
        if router is not None:
            router._mark_routes_changed()

    def __copy__(self) -> list[BaseRoute]:
        return list(self)

    def append(self, object: BaseRoute, /) -> None:
        super().append(object)
        self._notify()

    def extend(self, iterable: Iterable[BaseRoute], /) -> None:
        super().extend(iterable)
        self._notify()

    def insert(self, index: SupportsIndex, object: BaseRoute, /) -> None:
        super().insert(index, object)
        self._notify()

    def pop(self, index: SupportsIndex = -1, /) -> BaseRoute:
        item = super().pop(index)
        self._notify()
        return item

    def remove(self, value: BaseRoute, /) -> None:
        super().remove(value)
        self._notify()

    def clear(self) -> None:
        super().clear()
        self._notify()

    def reverse(self) -> None:
        super().reverse()
        self._notify()

    def sort(self, *args: Any, **kwargs: Any) -> None:
        super().sort(*args, **kwargs)
        self._notify()

    def __setitem__(self, index: Any, value: Any) -> None:
        super().__setitem__(index, value)
        self._notify()

    def __delitem__(self, index: Any) -> None:
        super().__delitem__(index)
        self._notify()

    def __add__(self, value: Any, /) -> Any:
        return super().__add__(value)

    def __iadd__(self, value: Any, /) -> Any:
        super().__iadd__(value)
        self._notify()
        return self

    def __imul__(self, value: SupportsIndex, /) -> Self:
        super().__imul__(value)
        self._notify()
        return self


_TOP_LEVEL_DYNAMIC_HTTP = 0
_TOP_LEVEL_INCLUDED_ROUTER = 1
_TOP_LEVEL_OTHER = 2
_TOP_LEVEL_FLATTENED_API_ROUTE = 3
_TOP_LEVEL_FLATTENED_PREFIX_GROUP = 4


@dataclass(frozen=True, slots=True)
class _FlattenedIncludedEntry:
    owner_router: _IncludedRouter
    effective_context: _EffectiveRouteContext
    original_route: APIRoute
    form_limits_chain: tuple[_FormLimits, ...]

    @property
    def path(self) -> str:
        return self.effective_context.path


_FlattenedPrefixGroupItems = tuple[tuple[int, _FlattenedIncludedEntry, str], ...]
_TopLevelStaticEntry = tuple[
    int,
    routing.Route | _FlattenedIncludedEntry,
    bool,
    re.Pattern[str] | None,
]
_TopLevelDynamicEntry = tuple[
    int,
    Any,
    int,
    str,
    bool,
    re.Pattern[str] | None,
]
_DirectStaticEntry = tuple[
    routing.Route | _FlattenedIncludedEntry,
    bool,
    re.Pattern[str] | None,
    tuple[routing.Route | _FlattenedIncludedEntry, ...],
]
_DirectSingleParamEntry = tuple[
    routing.Route | _FlattenedIncludedEntry,
    bool,
    re.Pattern[str] | None,
    str,
    Any,
    tuple[routing.Route | _FlattenedIncludedEntry, ...],
]


@dataclass(frozen=True, slots=True)
class _AppDispatchState:
    routes_obj: _TrackedRouteList
    version: int
    global_version: int
    mutation_version: int
    has_flattened_included: bool
    static_http_routes: dict[str, tuple[_TopLevelStaticEntry, ...]]
    direct_static_http: dict[tuple[str, str], _DirectStaticEntry]
    direct_single_param_http: dict[tuple[str, str], _DirectSingleParamEntry]
    dynamic_candidates: tuple[_TopLevelDynamicEntry, ...]
    non_http_candidates: tuple[BaseRoute, ...]
    starlette_route_guards: tuple[tuple[routing.Route, re.Pattern[str]], ...]


def _try_flatten_included_router_http(
    inc: _IncludedRouter,
    parent_form_limits: tuple[_FormLimits, ...],
    seen_router_ids: set[int],
    flat_items: list[tuple[bool, str, _FlattenedIncludedEntry]],
) -> tuple[bool, bool]:
    if (
        type(inc) is not _IncludedRouter
        or "matches" in inc.__dict__
        or "handle" in inc.__dict__
    ):
        return False, False
    orig_router = inc.original_router
    if (
        type(orig_router) is not APIRouter
        or "matches" in orig_router.__dict__
        or "handle" in orig_router.__dict__
        or type(orig_router)._get_routes_version is not _DEFAULT_GET_ROUTES_VERSION
        or "_get_routes_version" in orig_router.__dict__
    ):
        return False, False
    orig_routes = orig_router.routes
    if (
        type(orig_routes) is not _TrackedRouteList
        or orig_routes._router_ref() is not orig_router
    ):
        return False, False
    orig_id = id(orig_router)
    if orig_id in seen_router_ids:
        return False, False
    seen_router_ids.add(orig_id)
    try:
        cand_state = inc._get_candidates_state()
        inc_limits = inc.include_context.form_limits
        chain_limits = (
            (*parent_form_limits, inc_limits) if inc_limits else parent_form_limits
        )
        has_ws = False
        for cand in cand_state.candidates:
            if isinstance(cand, _IncludedRouter):
                child_ok, child_has_ws = _try_flatten_included_router_http(
                    cand, chain_limits, seen_router_ids, flat_items
                )
                if not child_ok:
                    return False, False
                if child_has_ws:
                    has_ws = True
                continue
            orig_route = cand.original_route
            orig_type = type(orig_route)
            if orig_type is APIWebSocketRoute and "matches" not in orig_route.__dict__:
                has_ws = True
                continue
            if orig_type is not APIRoute or "matches" in orig_route.__dict__:
                return False, False
            route_path = cand.path
            path_regex = cand.path_regex
            entry = _FlattenedIncludedEntry(
                owner_router=inc,
                effective_context=cand,
                original_route=cast(APIRoute, orig_route),
                form_limits_chain=chain_limits,
            )
            if (
                not cand.param_convertors
                and route_path.startswith("/")
                and path_regex.pattern == f"^{re.escape(route_path)}$"
                and path_regex.flags == re.UNICODE
            ):
                flat_items.append((True, route_path, entry))
            else:
                dyn_prefix = ""
                if route_path.startswith("/"):
                    expected_regex: re.Pattern[str] | None = None
                    expected_convertors: dict[str, Any] | None = None
                    try:
                        expected_regex, _, expected_convertors = compile_path(
                            route_path
                        )
                    except (AssertionError, ValueError):
                        pass
                    if (
                        expected_regex is not None
                        and path_regex == expected_regex
                        and cand.param_convertors == expected_convertors
                    ):
                        brace_idx = route_path.find("{")
                        dyn_prefix = (
                            route_path if brace_idx == -1 else route_path[:brace_idx]
                        )
                flat_items.append((False, dyn_prefix, entry))
        return True, has_ws
    finally:
        seen_router_ids.remove(orig_id)


def _build_top_level_static_http_child_scope(
    route: routing.Route,
    scope: Scope,
    is_api_route: bool,
) -> Scope:
    existing_params = scope.get("path_params")
    path_params: dict[str, Any] = dict(existing_params) if existing_params else {}
    if is_api_route:
        return {
            "endpoint": route.endpoint,
            "path_params": path_params,
            "route": route,
        }
    return {
        "endpoint": route.endpoint,
        "path_params": path_params,
    }


def _match_top_level_http_route(
    route: routing.Route,
    route_path: str,
    method: str,
    scope: Scope,
    is_api_route: bool,
) -> tuple[Match, Scope]:
    match = route.path_regex.match(route_path)
    if not match:
        return Match.NONE, {}
    matched_params = match.groupdict()
    param_convertors = route.param_convertors
    fast_str_conv = (
        _CAN_FAST_STRING_CONVERTOR
        and _DEFAULT_STRING_CONVERTOR.convert is _DEFAULT_STRING_CONVERTOR_CONVERT
    )
    for key, value in matched_params.items():
        conv = param_convertors[key]
        if (
            not fast_str_conv
            or type(conv) is not _DEFAULT_STRING_CONVERTOR
            or "convert" in conv.__dict__
        ):
            matched_params[key] = conv.convert(value)
    existing_params = scope.get("path_params")
    if existing_params:
        path_params = dict(existing_params)
        path_params.update(matched_params)
    else:
        path_params = matched_params
    child_scope: Scope = (
        {
            "endpoint": route.endpoint,
            "path_params": path_params,
            "route": route,
        }
        if is_api_route
        else {
            "endpoint": route.endpoint,
            "path_params": path_params,
        }
    )
    methods = route.methods
    if methods and method not in methods:
        return Match.PARTIAL, child_scope
    return Match.FULL, child_scope


def _common_str_prefix(a: str, b: str) -> str:
    limit = min(len(a), len(b))
    idx = 0
    while idx < limit and a[idx] == b[idx]:
        idx += 1
    return a[:idx]


def _compact_flattened_dynamic_candidates(
    raw_candidates: list[_TopLevelDynamicEntry],
) -> tuple[_TopLevelDynamicEntry, ...]:
    compacted: list[_TopLevelDynamicEntry] = []
    run_owner: _IncludedRouter | None = None
    run_prefix = ""
    run_entries: list[tuple[int, _FlattenedIncludedEntry, str]] = []
    run_raw: list[_TopLevelDynamicEntry] = []

    def _flush() -> None:
        nonlocal run_owner, run_prefix
        if not run_entries:
            return
        if len(run_entries) >= 2 and len(run_prefix) > 1:
            compacted.append(
                (
                    run_entries[0][0],
                    tuple(run_entries),
                    _TOP_LEVEL_FLATTENED_PREFIX_GROUP,
                    run_prefix,
                    True,
                    None,
                )
            )
        else:
            compacted.extend(run_raw)
        run_owner = None
        run_prefix = ""
        run_entries.clear()
        run_raw.clear()

    for entry in raw_candidates:
        idx, target, kind, dyn_prefix, _, _ = entry
        if kind == _TOP_LEVEL_FLATTENED_API_ROUTE and len(dyn_prefix) > 1:
            flat_entry = cast(_FlattenedIncludedEntry, target)
            owner = flat_entry.owner_router
            if run_owner is owner:
                next_prefix = _common_str_prefix(run_prefix, dyn_prefix)
                if len(next_prefix) > 1:
                    run_prefix = next_prefix
                    run_entries.append((idx, flat_entry, dyn_prefix))
                    run_raw.append(entry)
                    continue
            _flush()
            run_owner = owner
            run_prefix = dyn_prefix
            run_entries.append((idx, flat_entry, dyn_prefix))
            run_raw.append(entry)
        else:
            _flush()
            compacted.append(entry)
    _flush()
    return tuple(compacted)


def _build_app_dispatch_state(
    *,
    routes_obj: _TrackedRouteList,
    routes_snapshot: tuple[BaseRoute, ...],
    version: int,
    global_version: int,
    mutation_version: int,
) -> _AppDispatchState:
    static_buckets: dict[str, list[_TopLevelStaticEntry]] = {}
    dynamic_candidates: list[_TopLevelDynamicEntry] = []
    non_http_candidates: list[BaseRoute] = []
    starlette_route_guards: list[tuple[routing.Route, re.Pattern[str]]] = []
    has_flattened_included = False
    next_idx = 0

    for route in routes_snapshot:
        route_type = type(route)
        if route_type is APIRoute or route_type is routing.Route:
            idx = next_idx
            next_idx += 1
            http_route = cast(routing.Route, route)
            if "matches" in http_route.__dict__:
                dynamic_candidates.append(
                    (idx, route, _TOP_LEVEL_OTHER, "", False, None)
                )
                non_http_candidates.append(route)
                continue
            is_api_route = route_type is APIRoute
            route_path = http_route.path
            path_regex = http_route.path_regex
            if (
                not http_route.param_convertors
                and route_path.startswith("/")
                and path_regex.pattern == f"^{re.escape(route_path)}$"
                and path_regex.flags == re.UNICODE
            ):
                static_buckets.setdefault(route_path, []).append(
                    (idx, http_route, is_api_route, path_regex)
                )
                if not is_api_route:
                    starlette_route_guards.append((http_route, path_regex))
            else:
                dyn_prefix = ""
                if route_path.startswith("/"):
                    expected_regex: re.Pattern[str] | None = None
                    expected_convertors: dict[str, Any] | None = None
                    try:
                        expected_regex, _, expected_convertors = compile_path(
                            route_path
                        )
                    except (AssertionError, ValueError):
                        pass
                    if (
                        expected_regex is not None
                        and path_regex == expected_regex
                        and http_route.param_convertors == expected_convertors
                    ):
                        brace_idx = route_path.find("{")
                        dyn_prefix = (
                            route_path if brace_idx == -1 else route_path[:brace_idx]
                        )
                if not is_api_route:
                    starlette_route_guards.append((http_route, path_regex))
                dynamic_candidates.append(
                    (
                        idx,
                        http_route,
                        _TOP_LEVEL_DYNAMIC_HTTP,
                        dyn_prefix,
                        is_api_route,
                        path_regex,
                    )
                )
            continue

        if isinstance(route, _IncludedRouter):
            flat_items: list[tuple[bool, str, _FlattenedIncludedEntry]] = []
            flattened_ok, flattened_has_ws = _try_flatten_included_router_http(
                route, (), set(), flat_items
            )
            if flattened_ok:
                has_flattened_included = True
                if flattened_has_ws:
                    non_http_candidates.append(route)
                for is_static, path_or_prefix, flat_entry in flat_items:
                    idx = next_idx
                    next_idx += 1
                    if is_static:
                        static_buckets.setdefault(path_or_prefix, []).append(
                            (idx, flat_entry, True, None)
                        )
                    else:
                        dynamic_candidates.append(
                            (
                                idx,
                                flat_entry,
                                _TOP_LEVEL_FLATTENED_API_ROUTE,
                                path_or_prefix,
                                True,
                                None,
                            )
                        )
                continue
            non_http_candidates.append(route)
            idx = next_idx
            next_idx += 1
            dynamic_candidates.append(
                (idx, route, _TOP_LEVEL_INCLUDED_ROUTER, "", False, None)
            )
        else:
            non_http_candidates.append(route)
            idx = next_idx
            next_idx += 1
            dynamic_candidates.append((idx, route, _TOP_LEVEL_OTHER, "", False, None))

    static_http_routes = {
        path: tuple(entries) for path, entries in static_buckets.items()
    }
    direct_static_http: dict[tuple[str, str], _DirectStaticEntry] = {}
    for route_path, entries in static_buckets.items():
        if "\n" in route_path:
            continue
        prior_targets: list[routing.Route | _FlattenedIncludedEntry] = []
        for static_idx, static_target, is_api_route, built_regex in entries:
            shadowed_by_dynamic = False
            for (
                dyn_idx,
                dyn_target,
                kind,
                dyn_prefix,
                _,
                _,
            ) in dynamic_candidates:
                if dyn_idx >= static_idx:
                    break
                if kind == _TOP_LEVEL_DYNAMIC_HTTP:
                    if dyn_prefix and not route_path.startswith(dyn_prefix):
                        continue
                    if dyn_target.path_regex.match(route_path):
                        shadowed_by_dynamic = True
                        break
                elif kind == _TOP_LEVEL_FLATTENED_API_ROUTE:
                    if dyn_prefix and not route_path.startswith(dyn_prefix):
                        continue
                    if dyn_target.effective_context.path_regex.match(route_path):
                        shadowed_by_dynamic = True
                        break
                else:
                    shadowed_by_dynamic = True
                    break
            if shadowed_by_dynamic:
                break
            if isinstance(static_target, _FlattenedIncludedEntry):
                target_methods: set[str] | None = (
                    static_target.effective_context.methods
                )
            else:
                target_methods = static_target.methods
            if not target_methods:
                break
            prior_tuple = tuple(prior_targets)
            for m in target_methods:
                key = (route_path, m)
                if key not in direct_static_http:
                    direct_static_http[key] = (
                        static_target,
                        is_api_route,
                        built_regex,
                        prior_tuple,
                    )
            prior_targets.append(static_target)

    direct_single_param_http: dict[tuple[str, str], _DirectSingleParamEntry] = {}
    if dynamic_candidates:
        sp_priors: dict[str, list[routing.Route | _FlattenedIncludedEntry]] = {}
        sp_shadowed_dirs: set[str] = set()
        sp_prior_dyn: list[tuple[str | None, str]] = []
        sp_has_opaque = False
        for (
            _dyn_idx,
            dyn_target,
            kind,
            dyn_prefix,
            is_api_route,
            built_regex,
        ) in dynamic_candidates:
            if kind in (_TOP_LEVEL_OTHER, _TOP_LEVEL_INCLUDED_ROUTER):
                sp_has_opaque = True
                continue
            if kind == _TOP_LEVEL_FLATTENED_API_ROUTE:
                eff_c = dyn_target.effective_context
                d_path = eff_c.path
                d_regex = eff_c.path_regex
                d_convs = eff_c.param_convertors
                d_methods: set[str] | None = eff_c.methods
            else:
                d_path = dyn_target.path
                d_regex = dyn_target.path_regex
                d_convs = dyn_target.param_convertors
                d_methods = dyn_target.methods
            sp_parsed: tuple[str, str, Any] | None = None
            if (
                len(d_convs) == 1
                and d_path.startswith("/")
                and d_path.endswith("}")
                and d_path.count("{") == 1
                and d_path.count("}") == 1
            ):
                sp_name, sp_conv = next(iter(d_convs.items()))
                if (
                    type(sp_conv) is _DEFAULT_STRING_CONVERTOR
                    and "convert" not in sp_conv.__dict__
                ):
                    p_dir, p_sep, p_seg = d_path.rpartition("/")
                    if (
                        p_sep == "/"
                        and p_seg == f"{{{sp_name}}}"
                        and "\n" not in p_dir
                        and d_regex.pattern
                        == f"^{re.escape(p_dir)}/(?P<{sp_name}>[^/]+)$"
                        and d_regex.flags == re.UNICODE
                    ):
                        sp_parsed = (p_dir, sp_name, sp_conv)
            if sp_parsed is not None:
                p_dir, sp_name, sp_conv = sp_parsed
                p_slash = f"{p_dir}/"
                is_shadowed = sp_has_opaque or p_dir in sp_shadowed_dirs
                if not is_shadowed:
                    for prior_dir, prior_pref in sp_prior_dyn:
                        if prior_dir == p_dir:
                            continue
                        if (
                            not prior_pref
                            or p_slash.startswith(prior_pref)
                            or prior_pref.startswith(p_slash)
                        ):
                            is_shadowed = True
                            break
                if not is_shadowed and d_methods:
                    prior_tuple = tuple(sp_priors.get(p_dir, ()))
                    for m in d_methods:
                        sp_key = (p_dir, m)
                        if sp_key not in direct_single_param_http:
                            direct_single_param_http[sp_key] = (
                                dyn_target,
                                is_api_route,
                                built_regex,
                                sp_name,
                                sp_conv,
                                prior_tuple,
                            )
                    sp_priors.setdefault(p_dir, []).append(dyn_target)
                    sp_prior_dyn.append((p_dir, dyn_prefix))
                else:
                    sp_shadowed_dirs.add(p_dir)
                    sp_prior_dyn.append((None, dyn_prefix))
            else:
                sp_prior_dyn.append((None, dyn_prefix))

    compacted_dynamic = (
        _compact_flattened_dynamic_candidates(dynamic_candidates)
        if has_flattened_included
        else tuple(dynamic_candidates)
    )
    return _AppDispatchState(
        routes_obj=routes_obj,
        version=version,
        global_version=global_version,
        mutation_version=mutation_version,
        has_flattened_included=has_flattened_included,
        static_http_routes=static_http_routes,
        direct_static_http=direct_static_http,
        direct_single_param_http=direct_single_param_http,
        dynamic_candidates=compacted_dynamic,
        non_http_candidates=tuple(non_http_candidates),
        starlette_route_guards=tuple(starlette_route_guards),
    )


class APIRouter(routing.Router):
    """
    `APIRouter` class, used to group *path operations*, for example to structure
    an app in multiple files. It would then be included in the `FastAPI` app, or
    in another `APIRouter` (ultimately included in the app).

    Read more about it in the
    [FastAPI docs for Bigger Applications - Multiple Files](https://fastapi.tiangolo.com/tutorial/bigger-applications/).

    ## Example

    ```python
    from fastapi import APIRouter, FastAPI

    app = FastAPI()
    router = APIRouter()


    @router.get("/users/", tags=["users"])
    async def read_users():
        return [{"username": "Rick"}, {"username": "Morty"}]


    app.include_router(router)
    ```
    """

    _routes_version: int = 0
    _app_dispatch_state: _AppDispatchState | None = None

    def __init__(
        self,
        *,
        prefix: Annotated[str, Doc("An optional path prefix for the router.")] = "",
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to all the *path operations* in this
                router.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to all the
                *path operations* in this router.

                Read more about it in the
                [FastAPI docs for Bigger Applications - Multiple Files](https://fastapi.tiangolo.com/tutorial/bigger-applications/#include-an-apirouter-with-a-custom-prefix-tags-responses-and-dependencies).
                """
            ),
        ] = None,
        default_response_class: Annotated[
            type[Response],
            Doc(
                """
                The default response class to be used.

                Read more in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#default-response-class).
                """
            ),
        ] = Default(JSONResponse),
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses to be shown in OpenAPI.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Additional Responses in OpenAPI](https://fastapi.tiangolo.com/advanced/additional-responses/).

                And in the
                [FastAPI docs for Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/#include-an-apirouter-with-a-custom-prefix-tags-responses-and-dependencies).
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                OpenAPI callbacks that should apply to all *path operations* in this
                router.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        routes: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                **Note**: you probably shouldn't use this parameter, it is inherited
                from Starlette and supported for compatibility.

                ---

                A list of routes to serve incoming HTTP and WebSocket requests.
                """
            ),
            deprecated(
                """
                You normally wouldn't use this parameter with FastAPI, it is inherited
                from Starlette and supported for compatibility.

                In FastAPI, you normally would use the *path operation methods*,
                like `router.get()`, `router.post()`, etc.
                """
            ),
        ] = None,
        redirect_slashes: Annotated[
            bool,
            Doc(
                """
                Whether to detect and redirect slashes in URLs when the client doesn't
                use the same format.
                """
            ),
        ] = True,
        default: Annotated[
            ASGIApp | None,
            Doc(
                """
                Default function handler for this router. Used to handle
                404 Not Found errors.
                """
            ),
        ] = None,
        dependency_overrides_provider: Annotated[
            Any | None,
            Doc(
                """
                Only used internally by FastAPI to handle dependency overrides.

                You shouldn't need to use it. It normally points to the `FastAPI` app
                object.
                """
            ),
        ] = None,
        route_class: Annotated[
            type[APIRoute],
            Doc(
                """
                Custom route (*path operation*) class to be used by this router.

                Read more about it in the
                [FastAPI docs for Custom Request and APIRoute class](https://fastapi.tiangolo.com/how-to/custom-request-and-route/#custom-apiroute-class-in-a-router).
                """
            ),
        ] = APIRoute,
        on_startup: Annotated[
            Sequence[Callable[[], Any]] | None,
            Doc(
                """
                A list of startup event handler functions.

                You should instead use the `lifespan` handlers.

                Read more in the [FastAPI docs for `lifespan`](https://fastapi.tiangolo.com/advanced/events/).
                """
            ),
        ] = None,
        on_shutdown: Annotated[
            Sequence[Callable[[], Any]] | None,
            Doc(
                """
                A list of shutdown event handler functions.

                You should instead use the `lifespan` handlers.

                Read more in the
                [FastAPI docs for `lifespan`](https://fastapi.tiangolo.com/advanced/events/).
                """
            ),
        ] = None,
        # the generic to Lifespan[AppType] is the type of the top level application
        # which the router cannot know statically, so we use typing.Any
        lifespan: Annotated[
            Lifespan[Any] | None,
            Doc(
                """
                A `Lifespan` context manager handler. This replaces `startup` and
                `shutdown` functions with a single context manager.

                Read more in the
                [FastAPI docs for `lifespan`](https://fastapi.tiangolo.com/advanced/events/).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark all *path operations* in this router as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                To include (or not) all the *path operations* in this router in the
                generated OpenAPI.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        strict_content_type: Annotated[
            bool,
            Doc(
                """
                Enable strict checking for request Content-Type headers.

                When `True` (the default), requests with a body that do not include
                a `Content-Type` header will **not** be parsed as JSON.

                This prevents potential cross-site request forgery (CSRF) attacks
                that exploit the browser's ability to send requests without a
                Content-Type header, bypassing CORS preflight checks. In particular
                applicable for apps that need to be run locally (in localhost).

                When `False`, requests without a `Content-Type` header will have
                their body parsed as JSON, which maintains compatibility with
                certain clients that don't send `Content-Type` headers.

                Read more about it in the
                [FastAPI docs for Strict Content-Type](https://fastapi.tiangolo.com/advanced/strict-content-type/).
                """
            ),
        ] = Default(True),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> None:
        validate_max_body_size(max_body_size)
        # Determine the lifespan context to use
        if lifespan is None:
            # Use the default lifespan that runs on_startup/on_shutdown handlers
            lifespan_context: Lifespan[Any] = _DefaultLifespan(self)
        elif inspect.isasyncgenfunction(lifespan):
            lifespan_context = asynccontextmanager(lifespan)
        elif inspect.isgeneratorfunction(lifespan):
            lifespan_context = _wrap_gen_lifespan_context(lifespan)
        else:
            lifespan_context = lifespan
        self.lifespan_context = lifespan_context
        self._routes_version: int = 0

        super().__init__(
            routes=routes,
            redirect_slashes=redirect_slashes,
            default=default,
            lifespan=lifespan_context,
            middleware=(
                [Middleware(wrap_app_with_body_limit, max_body_size=max_body_size)]
                if max_body_size is not None
                else None
            ),
        )
        if prefix:
            assert prefix.startswith("/"), "A path prefix must start with '/'"
            assert not prefix.endswith("/"), (
                "A path prefix must not end with '/', as the routes will start with '/'"
            )

        # Handle on_startup/on_shutdown locally since Starlette removed support
        # Ref: https://github.com/Kludex/starlette/pull/3117
        # TODO: deprecate this once the lifespan (or alternative) interface is improved
        self.on_startup: list[Callable[[], Any]] = (
            [] if on_startup is None else list(on_startup)
        )
        self.on_shutdown: list[Callable[[], Any]] = (
            [] if on_shutdown is None else list(on_shutdown)
        )

        self.prefix = prefix
        self.tags: list[str | Enum] = tags or []
        self.dependencies = list(dependencies or [])
        self.deprecated = deprecated
        self.include_in_schema = include_in_schema
        self.responses = responses or {}
        self.callbacks = callbacks or []
        self.dependency_overrides_provider = dependency_overrides_provider
        self.route_class = route_class
        self.default_response_class = default_response_class
        self.generate_unique_id_function = generate_unique_id_function
        self.form_limits = _validate_form_limits(form_limits)
        self.strict_content_type = strict_content_type
        self.max_body_size = max_body_size
        self._low_priority_routes: list[BaseRoute] = []
        self._frontend_routes: _FrontendRouteGroup | None = None

    @property
    def routes(self) -> list[BaseRoute]:
        return self._routes

    @routes.setter
    def routes(self, value: list[BaseRoute]) -> None:
        initialized = hasattr(self, "_routes")
        if isinstance(value, _TrackedRouteList) and value._router_ref() is self:
            self._routes = value
        else:
            self._routes = _TrackedRouteList(self, value)
        if initialized:
            self._mark_routes_changed()

    def _mark_routes_changed(self) -> None:
        global _global_routes_version
        with _routes_version_lock:
            self._routes_version += 1
            self._app_dispatch_state = None
            _global_routes_version += 1

    def __setattr__(self, name: str, value: Any) -> None:
        should_mark = name in _ROUTER_DISPATCH_MUTATION_ATTRS and (
            name in _ROUTER_ALWAYS_MARK_ATTRS or name in self.__dict__
        )
        super().__setattr__(name, value)
        if should_mark:
            _mark_route_mutated()

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name in _ROUTER_DISPATCH_MUTATION_ATTRS:
            _mark_route_mutated()

    def _get_app_dispatch_state(
        self, routes: list[BaseRoute]
    ) -> _AppDispatchState | None:
        if type(routes) is not _TrackedRouteList or routes._router_ref() is not self:
            return None
        version = self._routes_version
        global_version = _global_routes_version
        mutation_version = _route_mutation_version
        state = self._app_dispatch_state
        if (
            state is not None
            and state.routes_obj is routes
            and state.version == version
            and state.mutation_version == mutation_version
            and (
                not state.has_flattened_included
                or state.global_version == global_version
            )
        ):
            guards = state.starlette_route_guards
            if not guards:
                return state
            for starlette_route, built_regex in guards:
                if (
                    starlette_route.path_regex is not built_regex
                    or "matches" in starlette_route.__dict__
                ):
                    break
            else:
                return state
        snapshot = tuple(routes)
        new_state = _build_app_dispatch_state(
            routes_obj=routes,
            routes_snapshot=snapshot,
            version=version,
            global_version=global_version,
            mutation_version=mutation_version,
        )
        with _routes_version_lock:
            if (
                self.routes is routes
                and self._routes_version == version
                and _route_mutation_version == mutation_version
                and (
                    not new_state.has_flattened_included
                    or _global_routes_version == global_version
                )
            ):
                self._app_dispatch_state = new_state
        return new_state

    def _get_routes_version(self, seen: set[int] | None = None) -> int:
        if seen is None:
            seen = set()
        router_id = id(self)
        if router_id in seen:
            return self._routes_version
        seen.add(router_id)
        version = self._routes_version
        for route in self.routes:
            if isinstance(route, _IncludedRouter):
                version += route.original_router._get_routes_version(seen)
        return version

    def _contains_router(
        self, router: "APIRouter", seen: set[int] | None = None
    ) -> bool:
        if seen is None:
            seen = set()
        router_id = id(self)
        if router_id in seen:
            return False
        seen.add(router_id)
        for route in self.routes:
            if not isinstance(route, _IncludedRouter):
                continue
            if route.original_router is router:
                return True
            if route.original_router._contains_router(router, seen):
                return True
        return False

    def add_route(
        self,
        path: str,
        endpoint: Callable[[Request], Awaitable[Response] | Response],
        methods: Collection[str] | None = None,
        name: str | None = None,
        include_in_schema: bool = True,
    ) -> None:
        super().add_route(
            path,
            endpoint,
            methods=methods,
            name=name,
            include_in_schema=include_in_schema,
        )
        self._mark_routes_changed()

    def add_websocket_route(
        self,
        path: str,
        endpoint: Callable[[WebSocket], Awaitable[None]],
        name: str | None = None,
    ) -> None:
        super().add_websocket_route(path, endpoint, name=name)
        self._mark_routes_changed()

    def frontend(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path prefix where the frontend build should be served.
                """
            ),
        ],
        *,
        directory: Annotated[
            str | os.PathLike[str],
            Doc(
                """
                The directory containing the static frontend build output.
                """
            ),
        ],
        fallback: Annotated[
            Literal["auto", "index.html", "404.html"] | None,
            Doc(
                """
                The fallback file behavior for missing frontend paths.
                """
            ),
        ] = "auto",
        check_dir: Annotated[
            bool | Literal["auto"],
            Doc(
                """
                Check that the frontend directory exists when the app is created. When
                set to `"auto"`, skip the check with a warning when `FASTAPI_ENV` is
                `"development"`, and check it otherwise. The `fastapi dev` command
                sets `FASTAPI_ENV` to `"development"` if it is not already set.
                """
            ),
        ] = "auto",
    ) -> None:
        """
        Serve a static frontend build as low-priority routes.

        Use this for frontend tools that build static files into a directory,
        such as `dist`. **FastAPI** path operations are checked first, and
        the frontend files are checked only if no normal route matched.

        A typical project could look like this:

        ```text
        .
        ├── pyproject.toml
        ├── app
        │   ├── __init__.py
        │   └── main.py
        └── dist
            ├── index.html
            └── assets
                └── app.js
        ```

        Then in `app/main.py`:

        ```python
        from fastapi import APIRouter, FastAPI

        app = FastAPI()
        router = APIRouter()
        router.frontend("/", directory="dist")
        app.include_router(router)
        ```
        """
        check_dir = _resolve_frontend_check_dir(
            directory=directory, check_dir=check_dir
        )
        normalized_path = _normalize_frontend_path(path)
        if self._frontend_routes is None:
            self._frontend_routes = _FrontendRouteGroup(
                dependencies=self.dependencies,
                dependency_overrides_provider=self.dependency_overrides_provider,
            )
            self._low_priority_routes.append(self._frontend_routes)
        self._frontend_routes.add_frontend_route(
            _join_frontend_paths(self.prefix, normalized_path),
            directory=directory,
            fallback=fallback,
            check_dir=check_dir,
        )
        self._mark_routes_changed()

    def _resolve_direct_http(self, scope: Scope) -> ASGIApp | None:
        if (
            type(self) is not APIRouter
            or APIRouter.routes is not _DEFAULT_API_ROUTER_ROUTES
            or APIRoute.matches is not _DEFAULT_API_ROUTE_MATCHES
            or routing.Route.matches is not _DEFAULT_STARLETTE_ROUTE_MATCHES
            or APIRoute.handle is not _DEFAULT_API_ROUTE_HANDLE
            or get_route_path is not _DEFAULT_GET_ROUTE_PATH
        ):
            return None
        fastapi_scope_val = scope.get(_FASTAPI_SCOPE_KEY)
        if (
            isinstance(fastapi_scope_val, dict)
            and fastapi_scope_val.get(_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY) is not None
        ):
            return None
        routes = self._routes
        cached_state = self._app_dispatch_state
        if (
            cached_state is not None
            and cached_state.routes_obj is routes
            and cached_state.version == self._routes_version
            and cached_state.mutation_version == _route_mutation_version
            and (
                not cached_state.has_flattened_included
                or cached_state.global_version == _global_routes_version
            )
        ):
            guards = cached_state.starlette_route_guards
            if not guards:
                state: _AppDispatchState | None = cached_state
            else:
                for sr, built_rx in guards:
                    if sr.path_regex is not built_rx or "matches" in sr.__dict__:
                        state = self._get_app_dispatch_state(routes)
                        break
                else:
                    state = cached_state
        else:
            state = self._get_app_dispatch_state(routes)
        if state is None:
            return None
        if state.has_flattened_included and not (
            APIRouter.matches is _DEFAULT_API_ROUTER_MATCHES
            and APIRouter.handle is _DEFAULT_API_ROUTER_HANDLE
            and APIWebSocketRoute.matches is _DEFAULT_API_WEBSOCKET_ROUTE_MATCHES
            and routing.WebSocketRoute.matches
            is _DEFAULT_STARLETTE_WEBSOCKET_ROUTE_MATCHES
        ):
            return None
        if "path" not in scope or "method" not in scope:
            return None
        if (
            _CAN_FAST_GET_ROUTE_PATH
            and get_route_path is _DEFAULT_GET_ROUTE_PATH
            and not ("root_path" in scope and scope["root_path"])
        ):
            route_path: str = scope["path"]
        else:
            if "router" not in scope:
                scope["router"] = self
            route_path = get_route_path(scope)
        method: str = scope["method"]

        direct = state.direct_static_http.get((route_path, method))
        if direct is not None:
            (
                direct_target,
                direct_is_api,
                direct_built_regex,
                direct_priors,
            ) = direct
            direct_ok = True
            if direct_priors:
                for prior_target in direct_priors:
                    if isinstance(prior_target, _FlattenedIncludedEntry):
                        if "matches" in prior_target.original_route.__dict__:
                            direct_ok = False
                            break
                        prior_methods: set[str] | None = (
                            prior_target.effective_context.methods
                        )
                    else:
                        if "matches" in prior_target.__dict__:
                            direct_ok = False
                            break
                        prior_methods = prior_target.methods
                    if not prior_methods or method in prior_methods:
                        direct_ok = False
                        break
            if direct_ok:
                if isinstance(direct_target, _FlattenedIncludedEntry):
                    flat_entry = direct_target
                    orig_route = flat_entry.original_route
                    eff_ctx = flat_entry.effective_context
                    flat_methods = eff_ctx.methods
                    if (
                        type(orig_route) is APIRoute
                        and "matches" not in orig_route.__dict__
                        and "handle" not in orig_route.__dict__
                        and flat_methods
                        and method in flat_methods
                    ):
                        eff_app = eff_ctx._app
                        if eff_app is None:
                            if "router" not in scope:
                                scope["router"] = self
                            eff_app = eff_ctx.app
                        if eff_app is not None:
                            if self.form_limits:
                                _apply_router_form_limits(scope, self.form_limits)
                            if "router" not in scope:
                                scope["router"] = self
                            if flat_entry.form_limits_chain:
                                for lim in flat_entry.form_limits_chain:
                                    _apply_router_form_limits(scope, lim)
                            existing_params = (
                                scope["path_params"] if "path_params" in scope else None
                            )
                            scope["endpoint"] = eff_ctx.endpoint
                            scope["path_params"] = (
                                dict(existing_params) if existing_params else {}
                            )
                            scope["route"] = orig_route
                            if (
                                "fastapi.telemetry" in scope
                                and scope["fastapi.telemetry"] is not None
                            ):
                                _route_selected(
                                    scope=scope,
                                    path=getattr(
                                        eff_ctx.starlette_route,
                                        "path_format",
                                        None,
                                    )
                                    or eff_ctx.path_format,
                                    mount=False,
                                )
                            cur_fastapi_scope: Any = (
                                scope[_FASTAPI_SCOPE_KEY]
                                if _FASTAPI_SCOPE_KEY in scope
                                else _SCOPE_MISSING
                            )
                            if type(cur_fastapi_scope) is dict:
                                cur_fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = (
                                    flat_entry.owner_router
                                )
                                cur_fastapi_scope[
                                    _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY
                                ] = eff_ctx
                            elif cur_fastapi_scope is _SCOPE_MISSING:
                                scope[_FASTAPI_SCOPE_KEY] = {
                                    _FASTAPI_INCLUDED_ROUTER_KEY: (
                                        flat_entry.owner_router
                                    ),
                                    _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY: eff_ctx,
                                }
                            else:
                                fastapi_scope = _get_fastapi_scope(scope)
                                fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = (
                                    flat_entry.owner_router
                                )
                                fastapi_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = (
                                    eff_ctx
                                )
                            return eff_app
                else:
                    top_route = direct_target
                    top_methods = top_route.methods
                    if (
                        direct_is_api
                        and type(top_route) is APIRoute
                        and routing.Route.handle is _DEFAULT_STARLETTE_ROUTE_HANDLE
                        and "matches" not in top_route.__dict__
                        and "handle" not in top_route.__dict__
                        and top_route.path_regex is direct_built_regex
                        and top_methods
                        and method in top_methods
                    ):
                        if "router" not in scope:
                            scope["router"] = self
                        top_app = top_route.app
                        if self.form_limits:
                            _apply_router_form_limits(scope, self.form_limits)
                        existing_params = (
                            scope["path_params"] if "path_params" in scope else None
                        )
                        scope["endpoint"] = top_route.endpoint
                        scope["path_params"] = (
                            dict(existing_params) if existing_params else {}
                        )
                        scope["route"] = top_route
                        if (
                            "fastapi.telemetry" in scope
                            and scope["fastapi.telemetry"] is not None
                        ):
                            _route_selected(
                                scope=scope,
                                path=getattr(top_route, "path_format", None),
                                mount=False,
                            )
                        return top_app

        if (
            "\n" not in route_path
            and state.direct_single_param_http
            and route_path not in state.static_http_routes
            and _CAN_FAST_STRING_CONVERTOR
            and _DEFAULT_STRING_CONVERTOR.convert is _DEFAULT_STRING_CONVERTOR_CONVERT
        ):
            sp_prefix, sp_sep, sp_val = route_path.rpartition("/")
            if sp_sep and sp_val:
                sp_direct = state.direct_single_param_http.get((sp_prefix, method))
                if sp_direct is not None:
                    (
                        sp_target,
                        sp_is_api,
                        sp_built_regex,
                        sp_param_name,
                        sp_param_conv,
                        sp_priors,
                    ) = sp_direct
                    sp_ok = "convert" not in sp_param_conv.__dict__
                    if sp_ok and sp_priors:
                        for prior_target in sp_priors:
                            if isinstance(prior_target, _FlattenedIncludedEntry):
                                if "matches" in prior_target.original_route.__dict__:
                                    sp_ok = False
                                    break
                                prior_methods_sp: set[str] | None = (
                                    prior_target.effective_context.methods
                                )
                            else:
                                if "matches" in prior_target.__dict__:
                                    sp_ok = False
                                    break
                                prior_methods_sp = prior_target.methods
                            if not prior_methods_sp or method in prior_methods_sp:
                                sp_ok = False
                                break
                    if sp_ok:
                        if isinstance(sp_target, _FlattenedIncludedEntry):
                            flat_entry = sp_target
                            orig_route = flat_entry.original_route
                            eff_ctx = flat_entry.effective_context
                            flat_methods = eff_ctx.methods
                            if (
                                type(orig_route) is APIRoute
                                and "matches" not in orig_route.__dict__
                                and "handle" not in orig_route.__dict__
                                and flat_methods
                                and method in flat_methods
                                and type(p_convs := eff_ctx.param_convertors) is dict
                                and p_convs.get(sp_param_name) is sp_param_conv
                            ):
                                eff_app = eff_ctx._app
                                if eff_app is None:
                                    if "router" not in scope:
                                        scope["router"] = self
                                    eff_app = eff_ctx.app
                                if eff_app is not None:
                                    if self.form_limits:
                                        _apply_router_form_limits(
                                            scope, self.form_limits
                                        )
                                    if "router" not in scope:
                                        scope["router"] = self
                                    if flat_entry.form_limits_chain:
                                        for lim in flat_entry.form_limits_chain:
                                            _apply_router_form_limits(scope, lim)
                                    existing_params = (
                                        scope["path_params"]
                                        if "path_params" in scope
                                        else None
                                    )
                                    if existing_params:
                                        sp_pp: dict[str, Any] = dict(existing_params)
                                        sp_pp[sp_param_name] = sp_val
                                    else:
                                        sp_pp = {sp_param_name: sp_val}
                                    scope["endpoint"] = eff_ctx.endpoint
                                    scope["path_params"] = sp_pp
                                    scope["route"] = orig_route
                                    if (
                                        "fastapi.telemetry" in scope
                                        and scope["fastapi.telemetry"] is not None
                                    ):
                                        _route_selected(
                                            scope=scope,
                                            path=getattr(
                                                eff_ctx.starlette_route,
                                                "path_format",
                                                None,
                                            )
                                            or eff_ctx.path_format,
                                            mount=False,
                                        )
                                    sp_fastapi_scope: Any = (
                                        scope[_FASTAPI_SCOPE_KEY]
                                        if _FASTAPI_SCOPE_KEY in scope
                                        else _SCOPE_MISSING
                                    )
                                    if type(sp_fastapi_scope) is dict:
                                        sp_fastapi_scope[
                                            _FASTAPI_INCLUDED_ROUTER_KEY
                                        ] = flat_entry.owner_router
                                        sp_fastapi_scope[
                                            _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY
                                        ] = eff_ctx
                                    elif sp_fastapi_scope is _SCOPE_MISSING:
                                        scope[_FASTAPI_SCOPE_KEY] = {
                                            _FASTAPI_INCLUDED_ROUTER_KEY: (
                                                flat_entry.owner_router
                                            ),
                                            _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY: (
                                                eff_ctx
                                            ),
                                        }
                                    else:
                                        fastapi_scope = _get_fastapi_scope(scope)
                                        fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = (
                                            flat_entry.owner_router
                                        )
                                        fastapi_scope[
                                            _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY
                                        ] = eff_ctx
                                    return eff_app
                        else:
                            top_route = sp_target
                            top_methods = top_route.methods
                            if (
                                sp_is_api
                                and type(top_route) is APIRoute
                                and routing.Route.handle
                                is _DEFAULT_STARLETTE_ROUTE_HANDLE
                                and "matches" not in top_route.__dict__
                                and "handle" not in top_route.__dict__
                                and top_route.path_regex is sp_built_regex
                                and top_methods
                                and method in top_methods
                                and type(p_convs := top_route.param_convertors) is dict
                                and p_convs.get(sp_param_name) is sp_param_conv
                            ):
                                if "router" not in scope:
                                    scope["router"] = self
                                top_app = top_route.app
                                if self.form_limits:
                                    _apply_router_form_limits(scope, self.form_limits)
                                existing_params = (
                                    scope["path_params"]
                                    if "path_params" in scope
                                    else None
                                )
                                if existing_params:
                                    sp_pp = dict(existing_params)
                                    sp_pp[sp_param_name] = sp_val
                                else:
                                    sp_pp = {sp_param_name: sp_val}
                                scope["endpoint"] = top_route.endpoint
                                scope["path_params"] = sp_pp
                                scope["route"] = top_route
                                if (
                                    "fastapi.telemetry" in scope
                                    and scope["fastapi.telemetry"] is not None
                                ):
                                    _route_selected(
                                        scope=scope,
                                        path=getattr(
                                            top_route,
                                            "path_format",
                                            None,
                                        ),
                                        mount=False,
                                    )
                                return top_app
        return None

    async def app(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        assert scope_type in ("http", "websocket", "lifespan")

        if scope_type == "http":
            direct_app = self._resolve_direct_http(scope)
            if direct_app is not None:
                await direct_app(scope, receive, send)
                return

        await self._app_after_direct_miss(scope, receive, send)

    async def _app_after_direct_miss(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        scope_type = scope["type"]
        assert scope_type in ("http", "websocket", "lifespan")

        if self.form_limits and scope_type == "http":
            _apply_router_form_limits(scope, self.form_limits)
        if "router" not in scope:
            scope["router"] = self

        if scope_type == "lifespan":
            await self.lifespan(scope, receive, send)
            return

        routes = (
            self._routes
            if type(self) is APIRouter
            and APIRouter.routes is _DEFAULT_API_ROUTER_ROUTES
            else self.routes
        )
        fastapi_scope_val = scope.get(_FASTAPI_SCOPE_KEY)
        has_eff_ctx = (
            isinstance(fastapi_scope_val, dict)
            and fastapi_scope_val.get(_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY) is not None
        )
        use_fast_api_route = APIRoute.matches is _DEFAULT_API_ROUTE_MATCHES
        use_fast_starlette_route = (
            routing.Route.matches is _DEFAULT_STARLETTE_ROUTE_MATCHES
        )
        use_fast_router = APIRouter.matches is _DEFAULT_API_ROUTER_MATCHES
        use_fast_router_handle = APIRouter.handle is _DEFAULT_API_ROUTER_HANDLE
        use_fast_ws_route = (
            APIWebSocketRoute.matches is _DEFAULT_API_WEBSOCKET_ROUTE_MATCHES
            and routing.WebSocketRoute.matches
            is _DEFAULT_STARLETTE_WEBSOCKET_ROUTE_MATCHES
        )
        if use_fast_api_route and use_fast_starlette_route and not has_eff_ctx:
            cached_state = self._app_dispatch_state
            if (
                cached_state is not None
                and cached_state.routes_obj is routes
                and cached_state.version == self._routes_version
                and cached_state.mutation_version == _route_mutation_version
                and (
                    not cached_state.has_flattened_included
                    or cached_state.global_version == _global_routes_version
                )
            ):
                guards = cached_state.starlette_route_guards
                if not guards:
                    state: _AppDispatchState | None = cached_state
                else:
                    for sr, built_rx in guards:
                        if sr.path_regex is not built_rx or "matches" in sr.__dict__:
                            state = self._get_app_dispatch_state(routes)
                            break
                    else:
                        state = cached_state
            else:
                state = self._get_app_dispatch_state(routes)
        else:
            state = None
        if (
            state is not None
            and state.has_flattened_included
            and not (use_fast_router and use_fast_router_handle and use_fast_ws_route)
        ):
            state = None

        match_plan_installed = False
        previous_match_plan: Any = _SCOPE_MISSING
        partial: tuple[BaseRoute, Scope] | None = None
        selected: tuple[BaseRoute, Scope] | None = None
        selected_is_full = False
        selected_flat: tuple[_FlattenedIncludedEntry, Scope | None, bool] | None = None
        fallback_to_linear = False
        try:
            if state is not None and scope_type == "http":
                if "path" in scope and "method" in scope:
                    if (
                        _CAN_FAST_GET_ROUTE_PATH
                        and get_route_path is _DEFAULT_GET_ROUTE_PATH
                        and not ("root_path" in scope and scope["root_path"])
                    ):
                        route_path: str = scope["path"]
                    else:
                        route_path = get_route_path(scope)
                    method: str = scope["method"]
                    if "\n" not in route_path:
                        best_full_idx: int | None = None
                        best_full_route: routing.Route | None = None
                        best_full_flat: _FlattenedIncludedEntry | None = None
                        best_full_is_api = False
                        best_partial_idx: int | None = None
                        best_partial_route: routing.Route | None = None
                        best_partial_flat: _FlattenedIncludedEntry | None = None
                        best_partial_is_api = False

                        static_entries = state.static_http_routes.get(route_path)
                        if static_entries is not None:
                            for (
                                static_idx,
                                static_target,
                                is_api_route,
                                built_regex,
                            ) in static_entries:
                                if isinstance(static_target, _FlattenedIncludedEntry):
                                    if (
                                        "matches"
                                        in static_target.original_route.__dict__
                                    ):
                                        fallback_to_linear = True
                                        break
                                    flat_methods = (
                                        static_target.effective_context.methods
                                    )
                                    if not flat_methods or method in flat_methods:
                                        best_full_idx = static_idx
                                        best_full_flat = static_target
                                        break
                                    if best_partial_idx is None:
                                        best_partial_idx = static_idx
                                        best_partial_flat = static_target
                                    continue
                                if (
                                    "matches" in static_target.__dict__
                                    or static_target.path_regex is not built_regex
                                ):
                                    fallback_to_linear = True
                                    break
                                methods = static_target.methods
                                if not methods or method in methods:
                                    best_full_idx = static_idx
                                    best_full_route = static_target
                                    best_full_is_api = is_api_route
                                    break
                                if best_partial_idx is None:
                                    best_partial_idx = static_idx
                                    best_partial_route = static_target
                                    best_partial_is_api = is_api_route

                        if not fallback_to_linear:
                            dyn_partial: (
                                tuple[
                                    int,
                                    Any,
                                    Scope,
                                    bool,
                                ]
                                | None
                            ) = None
                            for (
                                dyn_idx,
                                dyn_route,
                                kind,
                                dyn_prefix,
                                is_api_route,
                                built_dyn_regex,
                            ) in state.dynamic_candidates:
                                if (
                                    best_full_idx is not None
                                    and dyn_idx > best_full_idx
                                ):
                                    break
                                if kind == _TOP_LEVEL_FLATTENED_PREFIX_GROUP:
                                    if not route_path.startswith(dyn_prefix):
                                        continue
                                    for sub_idx, flat_dyn, sub_prefix in dyn_route:
                                        if (
                                            best_full_idx is not None
                                            and sub_idx > best_full_idx
                                        ):
                                            break
                                        if (
                                            "matches"
                                            in flat_dyn.original_route.__dict__
                                        ):
                                            fallback_to_linear = True
                                            break
                                        if sub_prefix and not route_path.startswith(
                                            sub_prefix
                                        ):
                                            continue
                                        match, child_scope = _match_http_route(
                                            flat_dyn.effective_context,
                                            route_path,
                                            method,
                                            scope,
                                        )
                                        if match == Match.FULL:
                                            selected_flat = (
                                                flat_dyn,
                                                child_scope,
                                                True,
                                            )
                                            break
                                        if (
                                            match == Match.PARTIAL
                                            and dyn_partial is None
                                        ):
                                            dyn_partial = (
                                                sub_idx,
                                                flat_dyn,
                                                child_scope,
                                                True,
                                            )
                                    if selected_flat is not None or fallback_to_linear:
                                        break
                                    continue
                                if kind == _TOP_LEVEL_FLATTENED_API_ROUTE:
                                    flat_dyn = dyn_route
                                    if "matches" in flat_dyn.original_route.__dict__:
                                        fallback_to_linear = True
                                        break
                                    if dyn_prefix and not route_path.startswith(
                                        dyn_prefix
                                    ):
                                        continue
                                    match, child_scope = _match_http_route(
                                        flat_dyn.effective_context,
                                        route_path,
                                        method,
                                        scope,
                                    )
                                    if match == Match.FULL:
                                        selected_flat = (flat_dyn, child_scope, True)
                                        break
                                    if match == Match.PARTIAL and dyn_partial is None:
                                        dyn_partial = (
                                            dyn_idx,
                                            flat_dyn,
                                            child_scope,
                                            True,
                                        )
                                    continue
                                if kind == _TOP_LEVEL_DYNAMIC_HTTP:
                                    if "matches" in dyn_route.__dict__:
                                        match, child_scope = dyn_route.matches(scope)
                                    else:
                                        if (
                                            dyn_prefix
                                            and dyn_route.path_regex is built_dyn_regex
                                            and not route_path.startswith(dyn_prefix)
                                        ):
                                            continue
                                        match, child_scope = (
                                            _match_top_level_http_route(
                                                dyn_route,
                                                route_path,
                                                method,
                                                scope,
                                                is_api_route,
                                            )
                                        )
                                elif kind == _TOP_LEVEL_INCLUDED_ROUTER:
                                    if (
                                        use_fast_router
                                        and "matches" not in dyn_route.__dict__
                                    ):
                                        child_prefix = dyn_route._get_static_prefix()
                                        if (
                                            child_prefix is not None
                                            and not route_path.startswith(child_prefix)
                                        ):
                                            continue
                                    if not match_plan_installed:
                                        fastapi_scope = _get_fastapi_scope(scope)
                                        previous_match_plan = fastapi_scope.get(
                                            _FASTAPI_MATCH_PLAN_KEY, _SCOPE_MISSING
                                        )
                                        fastapi_scope[_FASTAPI_MATCH_PLAN_KEY] = {}
                                        match_plan_installed = True
                                    if (
                                        use_fast_router
                                        and "matches" not in dyn_route.__dict__
                                        and type(dyn_route.original_router) is APIRouter
                                        and "matches"
                                        not in dyn_route.original_router.__dict__
                                    ):
                                        match, _, _, _ = dyn_route._match(scope)
                                        child_scope = {}
                                    else:
                                        match, child_scope = dyn_route.matches(scope)
                                else:
                                    match, child_scope = dyn_route.matches(scope)

                                if match == Match.FULL:
                                    selected = (dyn_route, child_scope)
                                    selected_is_full = (
                                        kind == _TOP_LEVEL_DYNAMIC_HTTP
                                        and "matches" not in dyn_route.__dict__
                                    )
                                    break
                                if match == Match.PARTIAL and dyn_partial is None:
                                    dyn_partial = (
                                        dyn_idx,
                                        dyn_route,
                                        child_scope,
                                        False,
                                    )

                            if (
                                not fallback_to_linear
                                and selected is None
                                and selected_flat is None
                            ):
                                if best_full_flat is not None:
                                    selected_flat = (best_full_flat, None, True)
                                elif best_full_route is not None:
                                    selected = (
                                        best_full_route,
                                        _build_top_level_static_http_child_scope(
                                            best_full_route,
                                            scope,
                                            best_full_is_api,
                                        ),
                                    )
                                    selected_is_full = True
                                elif dyn_partial is not None and (
                                    best_partial_idx is None
                                    or dyn_partial[0] < best_partial_idx
                                ):
                                    if dyn_partial[3]:
                                        selected_flat = (
                                            dyn_partial[1],
                                            dyn_partial[2],
                                            False,
                                        )
                                    else:
                                        selected = (
                                            dyn_partial[1],
                                            dyn_partial[2],
                                        )
                                elif best_partial_flat is not None:
                                    selected_flat = (best_partial_flat, None, False)
                                elif best_partial_route is not None:
                                    selected = (
                                        best_partial_route,
                                        _build_top_level_static_http_child_scope(
                                            best_partial_route,
                                            scope,
                                            best_partial_is_api,
                                        ),
                                    )
                    else:
                        fallback_to_linear = True
                else:
                    fallback_to_linear = True
            elif state is not None:
                route_path = get_route_path(scope) if "path" in scope else ""
                for route in state.non_http_candidates:
                    if isinstance(route, _IncludedRouter):
                        if use_fast_router and "matches" not in route.__dict__:
                            child_prefix = route._get_static_prefix()
                            if child_prefix is not None and not route_path.startswith(
                                child_prefix
                            ):
                                continue
                        if not match_plan_installed:
                            fastapi_scope = _get_fastapi_scope(scope)
                            previous_match_plan = fastapi_scope.get(
                                _FASTAPI_MATCH_PLAN_KEY, _SCOPE_MISSING
                            )
                            fastapi_scope[_FASTAPI_MATCH_PLAN_KEY] = {}
                            match_plan_installed = True
                        if (
                            use_fast_router
                            and "matches" not in route.__dict__
                            and type(route.original_router) is APIRouter
                            and "matches" not in route.original_router.__dict__
                        ):
                            match, _, _, _ = route._match(scope)
                            child_scope = {}
                        else:
                            match, child_scope = route.matches(scope)
                    else:
                        match, child_scope = route.matches(scope)
                    if match == Match.FULL:
                        selected = (route, child_scope)
                        break
                    if match == Match.PARTIAL and partial is None:
                        partial = (route, child_scope)
                if selected is None and partial is not None:
                    selected = partial
            else:
                fallback_to_linear = True

            if fallback_to_linear:
                for route in routes:
                    if not match_plan_installed and isinstance(route, _IncludedRouter):
                        fastapi_scope = _get_fastapi_scope(scope)
                        previous_match_plan = fastapi_scope.get(
                            _FASTAPI_MATCH_PLAN_KEY, _SCOPE_MISSING
                        )
                        fastapi_scope[_FASTAPI_MATCH_PLAN_KEY] = {}
                        match_plan_installed = True
                    match, child_scope = route.matches(scope)
                    if match == Match.FULL:
                        selected = (route, child_scope)
                        break
                    if match == Match.PARTIAL and partial is None:
                        partial = (route, child_scope)
                if selected is None and partial is not None:
                    selected = partial

            if selected_flat is not None:
                flat_entry, flat_child_scope, flat_is_full = selected_flat
                if match_plan_installed:
                    _restore_fastapi_scope_key(
                        scope, _FASTAPI_MATCH_PLAN_KEY, previous_match_plan
                    )
                    match_plan_installed = False
                if flat_entry.form_limits_chain:
                    for lim in flat_entry.form_limits_chain:
                        _apply_router_form_limits(scope, lim)
                eff_ctx = flat_entry.effective_context
                orig_route = flat_entry.original_route
                if flat_child_scope is None:
                    existing_params = scope.get("path_params")
                    scope["endpoint"] = eff_ctx.endpoint
                    scope["path_params"] = (
                        dict(existing_params) if existing_params else {}
                    )
                    scope["route"] = orig_route
                else:
                    scope.update(flat_child_scope)
                    scope["route"] = orig_route
                if scope.get("fastapi.telemetry") is not None:
                    _route_selected(
                        scope=scope,
                        path=getattr(eff_ctx.starlette_route, "path_format", None)
                        or eff_ctx.path_format,
                        mount=False,
                    )
                cur_fastapi_scope = scope.get(_FASTAPI_SCOPE_KEY, _SCOPE_MISSING)
                if type(cur_fastapi_scope) is dict:
                    cur_fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = (
                        flat_entry.owner_router
                    )
                    cur_fastapi_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = eff_ctx
                elif cur_fastapi_scope is _SCOPE_MISSING:
                    scope[_FASTAPI_SCOPE_KEY] = {
                        _FASTAPI_INCLUDED_ROUTER_KEY: flat_entry.owner_router,
                        _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY: eff_ctx,
                    }
                else:
                    fastapi_scope = _get_fastapi_scope(scope)
                    fastapi_scope[_FASTAPI_INCLUDED_ROUTER_KEY] = (
                        flat_entry.owner_router
                    )
                    fastapi_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = eff_ctx
                if (
                    flat_is_full
                    and type(orig_route) is APIRoute
                    and APIRoute.handle is _DEFAULT_API_ROUTE_HANDLE
                    and "handle" not in orig_route.__dict__
                ):
                    eff_app = eff_ctx._app
                    if eff_app is None:
                        eff_app = eff_ctx.app
                    assert eff_app is not None
                    await eff_app(scope, receive, send)
                    return
                await orig_route.handle(scope, receive, send)
                return

            if selected is not None:
                route, child_scope = selected
                if match_plan_installed and not isinstance(route, _IncludedRouter):
                    _restore_fastapi_scope_key(
                        scope, _FASTAPI_MATCH_PLAN_KEY, previous_match_plan
                    )
                    match_plan_installed = False
                if child_scope:
                    _update_scope(scope, child_scope)
                if scope.get("fastapi.telemetry") is not None:
                    _route_selected(
                        scope=scope,
                        path=getattr(route, "path_format", None),
                        mount=isinstance(route, routing.Mount),
                    )
                if (
                    selected_is_full
                    and type(route) is APIRoute
                    and APIRoute.handle is _DEFAULT_API_ROUTE_HANDLE
                    and routing.Route.handle is _DEFAULT_STARLETTE_ROUTE_HANDLE
                    and "handle" not in route.__dict__
                    and "matches" not in route.__dict__
                ):
                    await route.app(scope, receive, send)
                    return
                await route.handle(scope, receive, send)
                return
        finally:
            if match_plan_installed:
                _restore_fastapi_scope_key(
                    scope, _FASTAPI_MATCH_PLAN_KEY, previous_match_plan
                )

        route_path = get_route_path(scope)
        if scope["type"] == "http" and self.redirect_slashes and route_path != "/":
            redirect_scope = dict(scope)
            if route_path.endswith("/"):
                redirect_scope["path"] = redirect_scope["path"].rstrip("/")
            else:
                redirect_scope["path"] = redirect_scope["path"] + "/"

            for route in self.routes:
                match, _ = route.matches(redirect_scope)
                if match != Match.NONE:
                    if scope.get("fastapi.telemetry") is not None:
                        telemetry_route: BaseRoute | _EffectiveRouteContext | None = (
                            route
                        )
                        while isinstance(telemetry_route, _IncludedRouter):
                            _, _, matched_route, matched_context = (
                                telemetry_route._match(redirect_scope)
                            )
                            telemetry_route = (
                                matched_context.starlette_route or matched_context
                                if matched_context is not None
                                else matched_route
                            )
                        _route_selected(
                            scope=scope,
                            path=getattr(telemetry_route, "path_format", None),
                        )
                    redirect_url = URL(scope=redirect_scope)
                    response = RedirectResponse(url=str(redirect_url))
                    await response(scope, receive, send)
                    return

        (
            low_priority_match,
            low_priority_scope,
            low_priority_route,
            low_priority_context,
        ) = self._match_low_priority(scope)
        if low_priority_match != Match.NONE and low_priority_route is not None:
            _update_scope(scope, low_priority_scope)
            if scope.get("fastapi.telemetry") is not None:
                _route_selected(
                    scope=scope,
                    path=getattr(
                        low_priority_context or low_priority_route, "path_format", None
                    ),
                )
            if low_priority_context is not None:
                _get_fastapi_scope(scope)[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = (
                    low_priority_context
                )
                original_route = low_priority_context.original_route
                if isinstance(original_route, APIRoute):
                    scope["route"] = original_route
                    await original_route.handle(scope, receive, send)
                    return
                assert low_priority_context.app is not None
                await low_priority_context.app(scope, receive, send)
            else:
                await low_priority_route.handle(scope, receive, send)
            return

        await self.default(scope, receive, send)

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        included_router = _get_scope_included_router(scope)
        if (
            isinstance(included_router, _IncludedRouter)
            and included_router.original_router is self
        ):
            await included_router._handle_selected(scope, receive, send)
            return
        await self.app(scope, receive, send)

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        included_router = _get_scope_included_router(scope)
        if (
            isinstance(included_router, _IncludedRouter)
            and included_router.original_router is self
        ):
            match, child_scope, _, _ = included_router._match(scope)
            return match, child_scope
        return Match.NONE, {}

    def _iter_low_priority_routes(
        self,
    ) -> Iterator[BaseRoute | _EffectiveRouteContext]:
        yield from self._low_priority_routes
        for route in self.routes:
            if isinstance(route, _IncludedRouter):
                yield from route.effective_low_priority_routes()

    def _match_low_priority(
        self, scope: Scope
    ) -> tuple[Match, Scope, BaseRoute | None, _EffectiveRouteContext | None]:
        full: tuple[Scope, BaseRoute, _EffectiveRouteContext | None] | None = None
        partial: tuple[Scope, BaseRoute, _EffectiveRouteContext | None] | None = None
        for candidate in self._iter_low_priority_routes():
            route: BaseRoute
            if isinstance(candidate, _EffectiveRouteContext):
                route_context: _EffectiveRouteContext | None = candidate
                original_route = candidate.original_route
                if isinstance(original_route, APIRoute):
                    fastapi_scope = _get_fastapi_scope(scope)
                    previous_context = fastapi_scope.get(
                        _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY, _SCOPE_MISSING
                    )
                    fastapi_scope[_FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY] = route_context
                    try:
                        match, child_scope = original_route.matches(scope)
                    finally:
                        _restore_fastapi_scope_key(
                            scope,
                            _FASTAPI_EFFECTIVE_ROUTE_CONTEXT_KEY,
                            previous_context,
                        )
                    route = original_route
                else:
                    match, child_scope = candidate.matches(scope)
                    route = candidate.starlette_route or original_route
            else:
                route_context = None
                match, child_scope = candidate.matches(scope)
                route = candidate
            if match == Match.FULL:
                if full is None or self._frontend_match_is_more_specific(
                    child_scope, full[0]
                ):
                    full = (child_scope, route, route_context)
            elif match == Match.PARTIAL:
                if partial is None or self._frontend_match_is_more_specific(
                    child_scope, partial[0]
                ):
                    partial = (child_scope, route, route_context)
        if full is not None:
            child_scope, route, route_context = full
            return Match.FULL, child_scope, route, route_context
        if partial is not None:
            child_scope, route, route_context = partial
            return Match.PARTIAL, child_scope, route, route_context
        return Match.NONE, {}, None, None

    def _frontend_match_is_more_specific(
        self, child_scope: Scope, previous_child_scope: Scope
    ) -> bool:
        specificity = _frontend_scope_specificity(child_scope)
        previous_specificity = _frontend_scope_specificity(previous_child_scope)
        if specificity is None or previous_specificity is None:
            return False
        return specificity > previous_specificity

    def route(
        self,
        path: str,
        methods: Collection[str] | None = None,
        name: str | None = None,
        include_in_schema: bool = True,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_route(
                path,
                func,
                methods=methods,
                name=name,
                include_in_schema=include_in_schema,
            )
            return func

        return decorator

    def add_api_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        *,
        response_model: Any = Default(None),
        status_code: int | None = None,
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[params.Depends] | None = None,
        summary: str | None = None,
        description: str | None = None,
        response_description: str = "Successful Response",
        responses: dict[int | str, dict[str, Any]] | None = None,
        deprecated: bool | None = None,
        methods: set[str] | list[str] | None = None,
        operation_id: str | None = None,
        response_model_include: IncEx | None = None,
        response_model_exclude: IncEx | None = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
        include_in_schema: bool = True,
        response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
        name: str | None = None,
        route_class_override: type[APIRoute] | None = None,
        callbacks: list[BaseRoute] | None = None,
        openapi_extra: dict[str, Any] | None = None,
        generate_unique_id_function: Callable[[APIRoute], str]
        | DefaultPlaceholder = Default(generate_unique_id),
        strict_content_type: bool | DefaultPlaceholder = Default(True),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> None:
        route_class = route_class_override or self.route_class
        responses = responses or {}
        combined_responses = {**self.responses, **responses}
        current_response_class = get_value_or_default(
            response_class, self.default_response_class
        )
        current_tags = self.tags.copy()
        if tags:
            current_tags.extend(tags)
        current_dependencies = self.dependencies.copy()
        if dependencies:
            current_dependencies.extend(dependencies)
        current_callbacks = self.callbacks.copy()
        if callbacks:
            current_callbacks.extend(callbacks)
        current_generate_unique_id = get_value_or_default(
            generate_unique_id_function, self.generate_unique_id_function
        )
        # Keep the existing constructor call for custom routes without form settings.
        route_options: dict[str, Any] = {}
        if form_limits is not None:
            route_options["form_limits"] = form_limits
        route = route_class(
            self.prefix + path,
            endpoint=endpoint,
            response_model=response_model,
            status_code=status_code,
            tags=current_tags,
            dependencies=current_dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=combined_responses,
            deprecated=deprecated or self.deprecated,
            methods=methods,
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema and self.include_in_schema,
            response_class=current_response_class,
            name=name,
            dependency_overrides_provider=self.dependency_overrides_provider,
            callbacks=current_callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=current_generate_unique_id,
            strict_content_type=get_value_or_default(
                strict_content_type, self.strict_content_type
            ),
            max_body_size=get_body_size_limit(max_body_size, self.max_body_size),
            **route_options,
        )
        self.routes.append(route)
        self._mark_routes_changed()

    def api_route(
        self,
        path: str,
        *,
        response_model: Any = Default(None),
        status_code: int | None = None,
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[params.Depends] | None = None,
        summary: str | None = None,
        description: str | None = None,
        response_description: str = "Successful Response",
        responses: dict[int | str, dict[str, Any]] | None = None,
        deprecated: bool | None = None,
        methods: list[str] | None = None,
        operation_id: str | None = None,
        response_model_include: IncEx | None = None,
        response_model_exclude: IncEx | None = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
        include_in_schema: bool = True,
        response_class: type[Response] = Default(JSONResponse),
        name: str | None = None,
        callbacks: list[BaseRoute] | None = None,
        openapi_extra: dict[str, Any] | None = None,
        generate_unique_id_function: Callable[[APIRoute], str] = Default(
            generate_unique_id
        ),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_api_route(
                path,
                func,
                response_model=response_model,
                status_code=status_code,
                tags=tags,
                dependencies=dependencies,
                summary=summary,
                description=description,
                response_description=response_description,
                responses=responses,
                deprecated=deprecated,
                methods=methods,
                operation_id=operation_id,
                response_model_include=response_model_include,
                response_model_exclude=response_model_exclude,
                response_model_by_alias=response_model_by_alias,
                response_model_exclude_unset=response_model_exclude_unset,
                response_model_exclude_defaults=response_model_exclude_defaults,
                response_model_exclude_none=response_model_exclude_none,
                include_in_schema=include_in_schema,
                response_class=response_class,
                name=name,
                callbacks=callbacks,
                openapi_extra=openapi_extra,
                generate_unique_id_function=generate_unique_id_function,
                max_body_size=max_body_size,
                form_limits=form_limits,
            )
            return func

        return decorator

    def add_api_websocket_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        name: str | None = None,
        *,
        dependencies: Sequence[params.Depends] | None = None,
    ) -> None:
        current_dependencies = self.dependencies.copy()
        if dependencies:
            current_dependencies.extend(dependencies)

        route = APIWebSocketRoute(
            self.prefix + path,
            endpoint=endpoint,
            name=name,
            dependencies=current_dependencies,
            dependency_overrides_provider=self.dependency_overrides_provider,
        )
        self.routes.append(route)
        self._mark_routes_changed()

    def websocket(
        self,
        path: Annotated[
            str,
            Doc(
                """
                WebSocket path.
                """
            ),
        ],
        name: Annotated[
            str | None,
            Doc(
                """
                A name for the WebSocket. Only used internally.
                """
            ),
        ] = None,
        *,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be used for this
                WebSocket.

                Read more about it in the
                [FastAPI docs for WebSockets](https://fastapi.tiangolo.com/advanced/websockets/).
                """
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Decorate a WebSocket function.

        Read more about it in the
        [FastAPI docs for WebSockets](https://fastapi.tiangolo.com/advanced/websockets/).

        **Example**

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI, WebSocket

        app = FastAPI()
        router = APIRouter()

        @router.websocket("/ws")
        async def websocket_endpoint(websocket: WebSocket):
            await websocket.accept()
            while True:
                data = await websocket.receive_text()
                await websocket.send_text(f"Message text was: {data}")

        app.include_router(router)
        ```
        """

        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_api_websocket_route(
                path, func, name=name, dependencies=dependencies
            )
            return func

        return decorator

    def websocket_route(
        self, path: str, name: str | None = None
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_websocket_route(path, func, name=name)
            return func

        return decorator

    def include_router(
        self,
        router: Annotated["APIRouter", Doc("The `APIRouter` to include.")],
        *,
        prefix: Annotated[str, Doc("An optional path prefix for the router.")] = "",
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to all the *path operations* in this
                router.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to all the
                *path operations* in this router.

                Read more about it in the
                [FastAPI docs for Bigger Applications - Multiple Files](https://fastapi.tiangolo.com/tutorial/bigger-applications/#include-an-apirouter-with-a-custom-prefix-tags-responses-and-dependencies).
                """
            ),
        ] = None,
        default_response_class: Annotated[
            type[Response],
            Doc(
                """
                The default response class to be used.

                Read more in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#default-response-class).
                """
            ),
        ] = Default(JSONResponse),
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses to be shown in OpenAPI.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Additional Responses in OpenAPI](https://fastapi.tiangolo.com/advanced/additional-responses/).

                And in the
                [FastAPI docs for Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/#include-an-apirouter-with-a-custom-prefix-tags-responses-and-dependencies).
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                OpenAPI callbacks that should apply to all *path operations* in this
                router.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark all *path operations* in this router as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include (or not) all the *path operations* in this router in the
                generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = True,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> None:
        """
        Include another `APIRouter` in the same current `APIRouter`.

        Read more about it in the
        [FastAPI docs for Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/).

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI

        app = FastAPI()
        internal_router = APIRouter()
        users_router = APIRouter()

        @users_router.get("/users/")
        def read_users():
            return [{"name": "Rick"}, {"name": "Morty"}]

        internal_router.include_router(users_router)
        app.include_router(internal_router)
        ```
        """
        assert self is not router, (
            "Cannot include the same APIRouter instance into itself. "
            "Did you mean to include a different router?"
        )
        assert not router._contains_router(self), (
            "Cannot include an APIRouter instance that already includes this router. "
            "Did you mean to include a different router?"
        )
        if prefix:
            assert prefix.startswith("/"), "A path prefix must start with '/'"
            assert not prefix.endswith("/"), (
                "A path prefix must not end with '/', as the routes will start with '/'"
            )
        else:
            _validate_non_empty_paths(router.routes)
        include_context = _RouterIncludeContext.for_include(
            parent_router=self,
            included_router=router,
            prefix=prefix,
            tags=tags,
            dependencies=dependencies,
            default_response_class=default_response_class,
            responses=responses,
            callbacks=callbacks,
            deprecated=deprecated,
            include_in_schema=include_in_schema,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )
        self.routes.append(
            _IncludedRouter(original_router=router, include_context=include_context)
        )
        self._mark_routes_changed()
        self.lifespan_context = _merge_lifespan_context(
            self.lifespan_context,
            router.lifespan_context,
        )

    def get(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP GET operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI

        app = FastAPI()
        router = APIRouter()

        @router.get("/items/")
        def read_items():
            return [{"name": "Empanada"}, {"name": "Arepa"}]

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["GET"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def put(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP PUT operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()
        router = APIRouter()

        @router.put("/items/{item_id}")
        def replace_item(item_id: str, item: Item):
            return {"message": "Item replaced", "id": item_id}

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["PUT"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def post(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP POST operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()
        router = APIRouter()

        @router.post("/items/")
        def create_item(item: Item):
            return {"message": "Item created"}

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["POST"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def delete(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP DELETE operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI

        app = FastAPI()
        router = APIRouter()

        @router.delete("/items/{item_id}")
        def delete_item(item_id: str):
            return {"message": "Item deleted"}

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["DELETE"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def options(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP OPTIONS operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI

        app = FastAPI()
        router = APIRouter()

        @router.options("/items/")
        def get_item_options():
            return {"additions": ["Aji", "Guacamole"]}

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["OPTIONS"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def head(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP HEAD operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()
        router = APIRouter()

        @router.head("/items/", status_code=204)
        def get_items_headers(response: Response):
            response.headers["X-Cat-Dog"] = "Alone in the world"

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["HEAD"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def patch(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP PATCH operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()
        router = APIRouter()

        @router.patch("/items/")
        def update_item(item: Item):
            return {"message": "Item updated in place"}

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["PATCH"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    def trace(
        self,
        path: Annotated[
            str,
            Doc(
                """
                The URL path to be used for this *path operation*.

                For example, in `http://example.com/items`, the path is `/items`.
                """
            ),
        ],
        *,
        response_model: Annotated[
            Any,
            Doc(
                """
                The type to use for the response.

                It could be any valid Pydantic *field* type. So, it doesn't have to
                be a Pydantic model, it could be other things, like a `list`, `dict`,
                etc.

                It will be used for:

                * Documentation: the generated OpenAPI (and the UI at `/docs`) will
                    show it as the response (JSON Schema).
                * Serialization: you could return an arbitrary object and the
                    `response_model` would be used to serialize that object into the
                    corresponding JSON.
                * Filtering: the JSON sent to the client will only contain the data
                    (fields) defined in the `response_model`. If you returned an object
                    that contains an attribute `password` but the `response_model` does
                    not include that field, the JSON sent to the client would not have
                    that `password`.
                * Validation: whatever you return will be serialized with the
                    `response_model`, converting any data as necessary to generate the
                    corresponding JSON. But if the data in the object returned is not
                    valid, that would mean a violation of the contract with the client,
                    so it's an error from the API developer. So, FastAPI will raise an
                    error and return a 500 error code (Internal Server Error).

                Read more about it in the
                [FastAPI docs for Response Model](https://fastapi.tiangolo.com/tutorial/response-model/).
                """
            ),
        ] = Default(None),
        status_code: Annotated[
            int | None,
            Doc(
                """
                The default status code to be used for the response.

                You could override the status code by returning a response directly.

                Read more about it in the
                [FastAPI docs for Response Status Code](https://fastapi.tiangolo.com/tutorial/response-status-code/).
                """
            ),
        ] = None,
        tags: Annotated[
            list[str | Enum] | None,
            Doc(
                """
                A list of tags to be applied to the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#tags).
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[params.Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to the
                *path operation*.

                Read more about it in the
                [FastAPI docs for Dependencies in path operation decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/).
                """
            ),
        ] = None,
        summary: Annotated[
            str | None,
            Doc(
                """
                A summary for the *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        description: Annotated[
            str | None,
            Doc(
                """
                A description for the *path operation*.

                If not provided, it will be extracted automatically from the docstring
                of the *path operation function*.

                It can contain Markdown.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/).
                """
            ),
        ] = None,
        response_description: Annotated[
            str,
            Doc(
                """
                The description for the default response.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = "Successful Response",
        responses: Annotated[
            dict[int | str, dict[str, Any]] | None,
            Doc(
                """
                Additional responses that could be returned by this *path operation*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark this *path operation* as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).
                """
            ),
        ] = None,
        operation_id: Annotated[
            str | None,
            Doc(
                """
                Custom operation ID to be used by this *path operation*.

                By default, it is generated automatically.

                If you provide a custom operation ID, you need to make sure it is
                unique for the whole API.

                You can customize the
                operation ID generation with the parameter
                `generate_unique_id_function` in the `FastAPI` class.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = None,
        response_model_include: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to include only certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_exclude: Annotated[
            IncEx | None,
            Doc(
                """
                Configuration passed to Pydantic to exclude certain fields in the
                response data.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = None,
        response_model_by_alias: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response model
                should be serialized by alias when an alias is used.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_include-and-response_model_exclude).
                """
            ),
        ] = True,
        response_model_exclude_unset: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that were not set and
                have their default values. This is different from
                `response_model_exclude_defaults` in that if the fields are set,
                they will be included in the response, even if the value is the same
                as the default.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_defaults: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data
                should have all the fields, including the ones that have the same value
                as the default. This is different from `response_model_exclude_unset`
                in that if the fields are set but contain the same default values,
                they will be excluded from the response.

                When `True`, default values are omitted from the response.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#use-the-response_model_exclude_unset-parameter).
                """
            ),
        ] = False,
        response_model_exclude_none: Annotated[
            bool,
            Doc(
                """
                Configuration passed to Pydantic to define if the response data should
                exclude fields set to `None`.

                This is much simpler (less smart) than `response_model_exclude_unset`
                and `response_model_exclude_defaults`. You probably want to use one of
                those two instead of this one, as those allow returning `None` values
                when it makes sense.

                Read more about it in the
                [FastAPI docs for Response Model - Return Type](https://fastapi.tiangolo.com/tutorial/response-model/#response_model_exclude_none).
                """
            ),
        ] = False,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                Include this *path operation* in the generated OpenAPI schema.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        response_class: Annotated[
            type[Response],
            Doc(
                """
                Response class to be used for this *path operation*.

                This will not be used if you return a response directly.

                Read more about it in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#redirectresponse).
                """
            ),
        ] = Default(JSONResponse),
        name: Annotated[
            str | None,
            Doc(
                """
                Name for this *path operation*. Only used internally.
                """
            ),
        ] = None,
        callbacks: Annotated[
            list[BaseRoute] | None,
            Doc(
                """
                List of *path operations* that will be used as OpenAPI callbacks.

                This is only for OpenAPI documentation, the callbacks won't be used
                directly.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        openapi_extra: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Extra metadata to be included in the OpenAPI schema for this *path
                operation*.

                Read more about it in the
                [FastAPI docs for Path Operation Advanced Configuration](https://fastapi.tiangolo.com/advanced/path-operation-advanced-configuration/#custom-openapi-path-operation-schema).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[APIRoute], str],
            Doc(
                """
                Customize the function used to generate unique IDs for the *path
                operations* shown in the generated OpenAPI.

                This is particularly useful when automatically generating clients or
                SDKs for your API.

                Read more about it in the
                [FastAPI docs about how to Generate Clients](https://fastapi.tiangolo.com/advanced/generate-clients/#custom-generate-unique-id-function).
                """
            ),
        ] = Default(generate_unique_id),
        max_body_size: Annotated[
            int | None,
            Doc(
                """
                Maximum total HTTP request body size in bytes, including files and
                multipart overhead.

                A more specific configured limit overrides the enclosing default.
                `None` inherits that default, or leaves the body unlimited when no
                limit is configured. `0` allows only an empty body.

                Read more in the
                [FastAPI docs for Request Body Limits](https://fastapi.tiangolo.com/advanced/request-body-limits/).
                """
            ),
        ] = None,
        form_limits: Annotated[
            _FormLimits | None,
            Doc(
                "Limits for automatic form parsing. Set field and file counts with "
                "`max_fields` and `max_files`, or the size of a text field in bytes "
                "with `max_part_size`. Each omitted setting inherits its default."
            ),
        ] = None,
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a *path operation* using an HTTP TRACE operation.

        ## Example

        ```python
        from fastapi import APIRouter, FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()
        router = APIRouter()

        @router.trace("/items/{item_id}")
        def trace_item(item_id: str):
            return None

        app.include_router(router)
        ```
        """
        return self.api_route(
            path=path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
            methods=["TRACE"],
            operation_id=operation_id,
            response_model_include=response_model_include,
            response_model_exclude=response_model_exclude,
            response_model_by_alias=response_model_by_alias,
            response_model_exclude_unset=response_model_exclude_unset,
            response_model_exclude_defaults=response_model_exclude_defaults,
            response_model_exclude_none=response_model_exclude_none,
            include_in_schema=include_in_schema,
            response_class=response_class,
            name=name,
            callbacks=callbacks,
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

    # TODO: remove this once the lifespan (or alternative) interface is improved
    async def _startup(self) -> None:
        """
        Run any `.on_startup` event handlers.

        This method is kept for backward compatibility after Starlette removed
        support for on_startup/on_shutdown handlers.

        Ref: https://github.com/Kludex/starlette/pull/3117
        """
        for handler in self.on_startup:
            if is_async_callable(handler):
                await handler()
            else:
                handler()

    # TODO: remove this once the lifespan (or alternative) interface is improved
    async def _shutdown(self) -> None:
        """
        Run any `.on_shutdown` event handlers.

        This method is kept for backward compatibility after Starlette removed
        support for on_startup/on_shutdown handlers.

        Ref: https://github.com/Kludex/starlette/pull/3117
        """
        for handler in self.on_shutdown:
            if is_async_callable(handler):
                await handler()
            else:
                handler()

    # TODO: remove this once the lifespan (or alternative) interface is improved
    def add_event_handler(
        self,
        event_type: str,
        func: Callable[[], Any],
    ) -> None:
        """
        Add an event handler function for startup or shutdown.

        This method is kept for backward compatibility after Starlette removed
        support for on_startup/on_shutdown handlers.

        Ref: https://github.com/Kludex/starlette/pull/3117
        """
        assert event_type in ("startup", "shutdown")
        if event_type == "startup":
            self.on_startup.append(func)
        else:
            self.on_shutdown.append(func)

    @deprecated(
        """
        on_event is deprecated, use lifespan event handlers instead.

        Read more about it in the
        [FastAPI docs for Lifespan Events](https://fastapi.tiangolo.com/advanced/events/).
        """
    )
    def on_event(
        self,
        event_type: Annotated[
            str,
            Doc(
                """
                The type of event. `startup` or `shutdown`.
                """
            ),
        ],
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add an event handler for the router.

        `on_event` is deprecated, use `lifespan` event handlers instead.

        Read more about it in the
        [FastAPI docs for Lifespan Events](https://fastapi.tiangolo.com/advanced/events/#alternative-events-deprecated).
        """

        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_event_handler(event_type, func)
            return func

        return decorator


_DEFAULT_API_ROUTER_APP = APIRouter.app
_DEFAULT_API_ROUTER_MATCHES = APIRouter.matches
_DEFAULT_API_ROUTER_HANDLE = APIRouter.handle
_DEFAULT_API_ROUTER_ROUTES = APIRouter.routes
_DEFAULT_GET_ROUTES_VERSION = APIRouter._get_routes_version
