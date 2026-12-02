import json
import types
from typing import Any, overload

from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import HTTPException as FastAPIHTTPException
from fastapi.exceptions import RequestValidationError, WebSocketRequestValidationError
from fastapi.utils import is_body_allowed_for_status_code
from fastapi.websockets import WebSocket, WebSocketState
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.status import WS_1008_POLICY_VIOLATION

_VALIDATION_JSON_ENCODER = json.JSONEncoder(
    ensure_ascii=False,
    allow_nan=False,
    indent=None,
    separators=(",", ":"),
)
_VALIDATION_JSON_ENCODE = _VALIDATION_JSON_ENCODER.encode
_DEFAULT_JSON_DUMPS = json.dumps
_DEFAULT_JSON_ENCODER = json.JSONEncoder
_DEFAULT_JSON_ENCODER_INIT: Any = json.JSONEncoder.__init__
_DEFAULT_JSON_ENCODER_ENCODE: Any = json.JSONEncoder.encode
_DEFAULT_JSON_ENCODER_ITERENCODE: Any = json.JSONEncoder.iterencode
_DEFAULT_JSON_ENCODER_DEFAULT_METHOD: Any = json.JSONEncoder.default
_DEFAULT_JSON_ENCODER_DEFAULT: Any = _VALIDATION_JSON_ENCODER.default
_JSON_ENCODER_NS: dict[str, Any] = (
    _DEFAULT_JSON_ENCODER_ITERENCODE.__globals__
    if isinstance(_DEFAULT_JSON_ENCODER_ITERENCODE, types.FunctionType)
    else {}
)
_DEFAULT_C_MAKE_ENCODER: Any = _JSON_ENCODER_NS.get("c_make_encoder")
_DEFAULT_ENCODE_BASESTRING: Any = _JSON_ENCODER_NS.get("encode_basestring")
_CAN_FAST_C_VALIDATION_JSON: bool = (
    isinstance(_DEFAULT_C_MAKE_ENCODER, type)
    and getattr(_DEFAULT_C_MAKE_ENCODER, "__module__", None) == "_json"
    and getattr(_DEFAULT_C_MAKE_ENCODER, "__qualname__", None) == "Encoder"
    and isinstance(_DEFAULT_ENCODE_BASESTRING, types.BuiltinFunctionType)
    and getattr(_DEFAULT_ENCODE_BASESTRING, "__module__", None) == "_json"
    and getattr(_DEFAULT_ENCODE_BASESTRING, "__qualname__", None) == "encode_basestring"
)
_C_VALIDATION_JSON_ENCODE: Any = (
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
    if _CAN_FAST_C_VALIDATION_JSON
    else None
)
_DEFAULT_RESPONSE = Response
_DEFAULT_JSON_RESPONSE = JSONResponse
_DEFAULT_RESPONSE_INIT: Any = Response.__init__
_DEFAULT_RESPONSE_RENDER: Any = Response.render
_DEFAULT_RESPONSE_INIT_HEADERS: Any = Response.init_headers
_DEFAULT_RESPONSE_CALL: Any = Response.__call__
_DEFAULT_JSON_RESPONSE_INIT: Any = JSONResponse.__init__
_DEFAULT_JSON_RESPONSE_RENDER: Any = JSONResponse.render
_DEFAULT_JSON_RESPONSE_INIT_HEADERS: Any = JSONResponse.init_headers
_DEFAULT_JSONABLE_ENCODER = jsonable_encoder
_DEFAULT_WEBSOCKET = WebSocket
_DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE: Any = is_body_allowed_for_status_code
_DEFAULT_STARLETTE_HTTP_EXCEPTION = HTTPException
_DEFAULT_FASTAPI_HTTP_EXCEPTION = FastAPIHTTPException
_DEFAULT_REQUEST_VALIDATION_ERROR = RequestValidationError
_DEFAULT_RVE_ERRORS: Any = RequestValidationError.errors
_FAST_EXCEPTION_DECLINED = object()
_CONTENT_LENGTH_BYTES: tuple[bytes, ...] = tuple(
    str(i).encode("latin-1") for i in range(1024)
)
_CAN_FAST_RESPONSE_CALL: bool = (
    isinstance(_DEFAULT_RESPONSE_INIT, types.FunctionType)
    and _DEFAULT_RESPONSE_INIT.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_INIT.__qualname__ == "Response.__init__"
    and not hasattr(_DEFAULT_RESPONSE_INIT, "__wrapped__")
    and isinstance(_DEFAULT_RESPONSE_INIT_HEADERS, types.FunctionType)
    and _DEFAULT_RESPONSE_INIT_HEADERS.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_INIT_HEADERS.__qualname__ == "Response.init_headers"
    and not hasattr(_DEFAULT_RESPONSE_INIT_HEADERS, "__wrapped__")
    and isinstance(_DEFAULT_RESPONSE_CALL, types.FunctionType)
    and _DEFAULT_RESPONSE_CALL.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_CALL.__qualname__ == "Response.__call__"
    and not hasattr(_DEFAULT_RESPONSE_CALL, "__wrapped__")
    and isinstance(_DEFAULT_RESPONSE_RENDER, types.FunctionType)
    and _DEFAULT_RESPONSE_RENDER.__module__ == "starlette.responses"
    and _DEFAULT_RESPONSE_RENDER.__qualname__ == "Response.render"
    and not hasattr(_DEFAULT_RESPONSE_RENDER, "__wrapped__")
    and isinstance(_DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE, types.FunctionType)
    and _DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE.__module__ == "fastapi.utils"
    and _DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE.__qualname__
    == "is_body_allowed_for_status_code"
    and not hasattr(_DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE, "__wrapped__")
    and Response.__new__ is object.__new__
    and Response.media_type is None
    and Response.charset == "utf-8"
)
_CAN_FAST_RVE_ERRORS: bool = (
    isinstance(_DEFAULT_RVE_ERRORS, types.FunctionType)
    and _DEFAULT_RVE_ERRORS.__module__ == "fastapi.exceptions"
    and _DEFAULT_RVE_ERRORS.__qualname__ == "ValidationException.errors"
    and not hasattr(_DEFAULT_RVE_ERRORS, "__wrapped__")
)
_STARLETTE_RESPONSES_NS: dict[str, Any] = (
    _DEFAULT_JSON_RESPONSE_RENDER.__globals__
    if isinstance(_DEFAULT_JSON_RESPONSE_RENDER, types.FunctionType)
    else {}
)
_CAN_FAST_VALIDATION_JSON_RESPONSE: bool = (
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
_PURE_JSON_PRIMITIVE_TYPES = frozenset((str, int, float, bool, type(None)))


def _is_pure_json_validation_value(obj: Any, depth: int = 0) -> bool:
    obj_type = type(obj)
    if obj_type in _PURE_JSON_PRIMITIVE_TYPES:
        return True
    if depth >= 32:
        return False
    if obj_type is list or obj_type is tuple:
        next_depth = depth + 1
        for item in obj:
            item_type = type(item)
            if item_type in _PURE_JSON_PRIMITIVE_TYPES:
                continue
            if (
                item_type is dict or item_type is list or item_type is tuple
            ) and _is_pure_json_validation_value(item, next_depth):
                continue
            return False
        return True
    if obj_type is dict:
        next_depth = depth + 1
        for key, value in obj.items():
            if type(key) is not str or (
                key and key[0] == "_" and key.startswith("_sa")
            ):
                return False
            val_type = type(value)
            if val_type in _PURE_JSON_PRIMITIVE_TYPES:
                continue
            if (
                val_type is dict or val_type is list or val_type is tuple
            ) and _is_pure_json_validation_value(value, next_depth):
                continue
            return False
        return True
    return False


def _truncate_ws_reason(detail: Any, max_bytes: int = 123) -> str:
    if detail is None:
        return ""
    text = detail if isinstance(detail, str) else str(detail)
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


@overload
async def http_exception_handler(request: Request, exc: HTTPException) -> Response: ...


@overload
async def http_exception_handler(
    request: WebSocket, exc: HTTPException
) -> Response | None: ...


async def http_exception_handler(
    request: Request | WebSocket, exc: HTTPException
) -> Response | None:
    if isinstance(request, WebSocket):
        ws_state = request.scope.get("_fastapi_ws_state", request.application_state)
        if request.application_state != WebSocketState.CONNECTING:
            ws_state = request.application_state
        extensions = request.scope.get("extensions")
        supports_denial = isinstance(extensions, dict) and (
            "websocket.http.response" in extensions
        )
        if ws_state != WebSocketState.CONNECTING or not supports_denial:
            if ws_state in (WebSocketState.CONNECTING, WebSocketState.CONNECTED):
                await request.close(
                    code=WS_1008_POLICY_VIOLATION,
                    reason=_truncate_ws_reason(exc.detail),
                )
            return None
    headers = getattr(exc, "headers", None)
    if not is_body_allowed_for_status_code(exc.status_code):
        return Response(status_code=exc.status_code, headers=headers)
    return JSONResponse(
        {"detail": exc.detail}, status_code=exc.status_code, headers=headers
    )


async def request_validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = exc.errors()
    if (
        _CAN_FAST_VALIDATION_JSON_RESPONSE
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
        and jsonable_encoder is _DEFAULT_JSONABLE_ENCODER
    ):
        if _is_pure_json_validation_value(errors):
            if _C_VALIDATION_JSON_ENCODE is not None:
                body = "".join(_C_VALIDATION_JSON_ENCODE({"detail": errors}, 0)).encode(
                    "utf-8"
                )
            else:
                body = _VALIDATION_JSON_ENCODE({"detail": errors}).encode("utf-8")
        else:
            detail = jsonable_encoder(errors)
            if not (
                JSONResponse is _DEFAULT_JSON_RESPONSE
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
                and _JSON_ENCODER_NS.get("encode_basestring")
                is _DEFAULT_ENCODE_BASESTRING
            ):
                return JSONResponse(status_code=422, content={"detail": detail})
            if _CAN_FAST_C_VALIDATION_JSON and callable(_DEFAULT_C_MAKE_ENCODER):
                body = "".join(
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
                    )({"detail": detail}, 0)
                ).encode("utf-8")
            else:
                body = _VALIDATION_JSON_ENCODE({"detail": detail}).encode("utf-8")
        response = _DEFAULT_JSON_RESPONSE.__new__(_DEFAULT_JSON_RESPONSE)
        response.status_code = 422
        response.background = None
        response.body = body
        response.raw_headers = [
            (b"content-length", str(len(body)).encode("latin-1")),
            (b"content-type", b"application/json"),
        ]
        return response
    return JSONResponse(
        status_code=422,
        content={"detail": jsonable_encoder(errors)},
    )


async def websocket_request_validation_exception_handler(
    websocket: WebSocket, exc: WebSocketRequestValidationError
) -> None:
    await websocket.close(
        code=WS_1008_POLICY_VIOLATION, reason=jsonable_encoder(exc.errors())
    )


_DEFAULT_HTTP_EXCEPTION_HANDLER = http_exception_handler
_DEFAULT_REQUEST_VALIDATION_EXCEPTION_HANDLER = request_validation_exception_handler


def _try_build_fast_http_exception_parts(
    exc: Exception,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | object:
    exc_type = type(exc)
    if (
        (
            exc_type is not _DEFAULT_FASTAPI_HTTP_EXCEPTION
            and exc_type is not _DEFAULT_STARLETTE_HTTP_EXCEPTION
        )
        or not _CAN_FAST_RESPONSE_CALL
        or exc_type.__getattribute__ is not BaseException.__getattribute__
        or hasattr(exc_type, "__getattr__")
        or hasattr(exc_type, "status_code")
        or hasattr(exc_type, "headers")
        or hasattr(exc_type, "detail")
        or WebSocket is not _DEFAULT_WEBSOCKET
        or is_body_allowed_for_status_code
        is not _DEFAULT_IS_BODY_ALLOWED_FOR_STATUS_CODE
    ):
        return _FAST_EXCEPTION_DECLINED
    exc_dict = exc.__dict__
    if "headers" not in exc_dict:
        return _FAST_EXCEPTION_DECLINED
    status_code = exc_dict.get("status_code")
    if type(status_code) is not int or status_code == 205:
        return _FAST_EXCEPTION_DECLINED
    headers = exc_dict["headers"]
    if headers is not None and type(headers) is not dict:
        return _FAST_EXCEPTION_DECLINED
    if status_code < 200 or status_code in (204, 304):
        if not (
            Response is _DEFAULT_RESPONSE
            and Response.__new__ is object.__new__
            and Response.__init__ is _DEFAULT_RESPONSE_INIT
            and Response.render is _DEFAULT_RESPONSE_RENDER
            and Response.init_headers is _DEFAULT_RESPONSE_INIT_HEADERS
            and Response.__call__ is _DEFAULT_RESPONSE_CALL
            and Response.media_type is None
            and Response.charset == "utf-8"
        ):
            return _FAST_EXCEPTION_DECLINED
        if headers is None:
            return status_code, [], b""
        raw_headers: list[tuple[bytes, bytes]] = []
        for k, v in headers.items():
            if type(k) is not str or type(v) is not str:
                return _FAST_EXCEPTION_DECLINED
            raw_headers.append((k.lower().encode("latin-1"), v.encode("latin-1")))
        return status_code, raw_headers, b""
    if "detail" not in exc_dict:
        return _FAST_EXCEPTION_DECLINED
    if not (
        _CAN_FAST_VALIDATION_JSON_RESPONSE
        and JSONResponse is _DEFAULT_JSON_RESPONSE
        and JSONResponse.__new__ is object.__new__
        and Response.__init__ is _DEFAULT_RESPONSE_INIT
        and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
        and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
        and JSONResponse.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
        and JSONResponse.__call__ is _DEFAULT_RESPONSE_CALL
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
    ):
        return _FAST_EXCEPTION_DECLINED
    detail = exc_dict["detail"]
    detail_type = type(detail)
    if detail_type is str:
        if _CAN_FAST_C_VALIDATION_JSON and callable(_DEFAULT_ENCODE_BASESTRING):
            body = ('{"detail":' + _DEFAULT_ENCODE_BASESTRING(detail) + "}").encode()
        else:
            body = _VALIDATION_JSON_ENCODE({"detail": detail}).encode()
    elif detail is None:
        body = b'{"detail":null}'
    elif _is_pure_json_validation_value(detail):
        if _C_VALIDATION_JSON_ENCODE is not None:
            body = "".join(_C_VALIDATION_JSON_ENCODE({"detail": detail}, 0)).encode()
        else:
            body = _VALIDATION_JSON_ENCODE({"detail": detail}).encode()
    else:
        return _FAST_EXCEPTION_DECLINED
    body_len = len(body)
    cl_bytes = (
        _CONTENT_LENGTH_BYTES[body_len]
        if body_len < 1024
        else str(body_len).encode("latin-1")
    )
    if headers is None:
        return (
            status_code,
            [
                (b"content-length", cl_bytes),
                (b"content-type", b"application/json"),
            ],
            body,
        )
    raw_headers = []
    has_cl = False
    has_ct = False
    for k, v in headers.items():
        if type(k) is not str or type(v) is not str:
            return _FAST_EXCEPTION_DECLINED
        kb = k.lower().encode("latin-1")
        if kb == b"content-length":
            has_cl = True
        elif kb == b"content-type":
            has_ct = True
        raw_headers.append((kb, v.encode("latin-1")))
    if not has_cl:
        raw_headers.append((b"content-length", cl_bytes))
    if not has_ct:
        raw_headers.append((b"content-type", b"application/json"))
    return status_code, raw_headers, body


def _try_build_fast_validation_exception_parts(
    exc: Exception,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | Response | object:
    if not (
        _CAN_FAST_VALIDATION_JSON_RESPONSE
        and _CAN_FAST_RESPONSE_CALL
        and _CAN_FAST_RVE_ERRORS
        and type(exc) is _DEFAULT_REQUEST_VALIDATION_ERROR
        and _DEFAULT_REQUEST_VALIDATION_ERROR.__getattribute__
        is BaseException.__getattribute__
        and not hasattr(_DEFAULT_REQUEST_VALIDATION_ERROR, "__getattr__")
        and not hasattr(_DEFAULT_REQUEST_VALIDATION_ERROR, "_errors")
        and _DEFAULT_REQUEST_VALIDATION_ERROR.errors is _DEFAULT_RVE_ERRORS
        and JSONResponse is _DEFAULT_JSON_RESPONSE
        and JSONResponse.__new__ is object.__new__
        and Response.__init__ is _DEFAULT_RESPONSE_INIT
        and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
        and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
        and JSONResponse.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
        and JSONResponse.__call__ is _DEFAULT_RESPONSE_CALL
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
        and jsonable_encoder is _DEFAULT_JSONABLE_ENCODER
    ):
        return _FAST_EXCEPTION_DECLINED
    exc_dict = exc.__dict__
    if "errors" in exc_dict or "_errors" not in exc_dict:
        return _FAST_EXCEPTION_DECLINED
    errors = exc_dict["_errors"]
    if _is_pure_json_validation_value(errors):
        if _C_VALIDATION_JSON_ENCODE is not None:
            body = "".join(_C_VALIDATION_JSON_ENCODE({"detail": errors}, 0)).encode()
        else:
            body = _VALIDATION_JSON_ENCODE({"detail": errors}).encode()
    else:
        detail = _DEFAULT_JSONABLE_ENCODER(errors)
        if not (
            JSONResponse is _DEFAULT_JSON_RESPONSE
            and JSONResponse.__new__ is object.__new__
            and Response.__init__ is _DEFAULT_RESPONSE_INIT
            and JSONResponse.__init__ is _DEFAULT_JSON_RESPONSE_INIT
            and JSONResponse.render is _DEFAULT_JSON_RESPONSE_RENDER
            and JSONResponse.init_headers is _DEFAULT_JSON_RESPONSE_INIT_HEADERS
            and JSONResponse.__call__ is _DEFAULT_RESPONSE_CALL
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
        ):
            return JSONResponse(status_code=422, content={"detail": detail})
        if _CAN_FAST_C_VALIDATION_JSON and callable(_DEFAULT_C_MAKE_ENCODER):
            body = "".join(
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
                )({"detail": detail}, 0)
            ).encode()
        else:
            body = _VALIDATION_JSON_ENCODE({"detail": detail}).encode()
    body_len = len(body)
    cl_bytes = (
        _CONTENT_LENGTH_BYTES[body_len]
        if body_len < 1024
        else str(body_len).encode("latin-1")
    )
    return (
        422,
        [
            (b"content-length", cl_bytes),
            (b"content-type", b"application/json"),
        ],
        body,
    )
