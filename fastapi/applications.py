import inspect
import os
import sys
import types
import warnings
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from enum import Enum
from typing import TYPE_CHECKING, Annotated, Any, Literal, TypeVar

from annotated_doc import Doc
from fastapi import routing
from fastapi._body_limit import AppBodyLimitMiddleware
from fastapi._form_limits import _FormLimits
from fastapi.datastructures import Default, DefaultPlaceholder
from fastapi.exception_handlers import (
    _DEFAULT_HTTP_EXCEPTION_HANDLER,
    _DEFAULT_REQUEST_VALIDATION_EXCEPTION_HANDLER,
    _FAST_EXCEPTION_DECLINED,
    _try_build_fast_http_exception_parts,
    _try_build_fast_validation_exception_parts,
    http_exception_handler,
    request_validation_exception_handler,
    websocket_request_validation_exception_handler,
)
from fastapi.exceptions import (
    FastAPIDeprecationWarning,
    RequestValidationError,
    WebSocketRequestValidationError,
)
from fastapi.middleware import asyncexitstack as _astack_mw_mod
from fastapi.middleware.asyncexitstack import (
    _CAN_FAST_EXIT_EMPTY_ASTACK,
    _DEFAULT_ASYNC_EXIT_STACK,
    _DEFAULT_ASYNC_EXIT_STACK_AENTER,
    _DEFAULT_ASYNC_EXIT_STACK_AEXIT,
    AsyncExitStackMiddleware,
)
from fastapi.middleware.asyncexitstack import _MISSING as _ASTACK_MISSING
from fastapi.params import Depends
from fastapi.telemetry import TelemetryConfig
from fastapi.telemetry import _asgi as _telemetry_asgi
from fastapi.telemetry._asgi import (
    ExceptionTelemetryMiddleware,
    NativeTelemetry,
    _legacy_otel,
)
from fastapi.types import DecoratedCallable, IncEx
from fastapi.utils import generate_unique_id
from starlette._exception_handler import wrap_app_handling_exceptions
from starlette._utils import is_async_callable
from starlette.applications import Starlette
from starlette.datastructures import State
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.body_limit import MAX_BODY_SIZE_SCOPE_KEY
from starlette.middleware.errors import ServerErrorMiddleware
from starlette.middleware.exceptions import ExceptionMiddleware
from starlette.requests import HTTPConnection, Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import BaseRoute, Router
from starlette.types import (
    ASGIApp,
    ExceptionHandler,
    Lifespan,
    Message,
    Receive,
    Scope,
    Send,
)
from starlette.websockets import WebSocket
from typing_extensions import deprecated

AppType = TypeVar("AppType", bound="FastAPI")

_DEFAULT_STARLETTE_CALL: Any = Starlette.__call__
_CAN_FAST_STARLETTE_CALL: bool = (
    isinstance(_DEFAULT_STARLETTE_CALL, types.FunctionType)
    and _DEFAULT_STARLETTE_CALL.__module__ == "starlette.applications"
    and _DEFAULT_STARLETTE_CALL.__qualname__ == "Starlette.__call__"
    and not hasattr(_DEFAULT_STARLETTE_CALL, "__wrapped__")
)
_DEFAULT_SERVER_ERROR_MW = ServerErrorMiddleware
_DEFAULT_SERVER_ERROR_MW_CALL: Any = ServerErrorMiddleware.__call__
_DEFAULT_EXC_TELEMETRY_MW = ExceptionTelemetryMiddleware
_DEFAULT_EXC_TELEMETRY_MW_CALL: Any = ExceptionTelemetryMiddleware.__call__
_DEFAULT_BODY_LIMIT_MW = AppBodyLimitMiddleware
_DEFAULT_BODY_LIMIT_MW_CALL: Any = AppBodyLimitMiddleware.__call__
_DEFAULT_EXC_MW = ExceptionMiddleware
_DEFAULT_EXC_MW_INIT: Any = ExceptionMiddleware.__init__
_DEFAULT_EXC_MW_CALL: Any = ExceptionMiddleware.__call__
_DEFAULT_ASTACK_MW = AsyncExitStackMiddleware
_DEFAULT_ASTACK_MW_CALL: Any = AsyncExitStackMiddleware.__call__
_DEFAULT_MIDDLEWARE = Middleware
_DEFAULT_STARLETTE_REQUEST = Request
_DEFAULT_STARLETTE_REQUEST_INIT: Any = Request.__init__
_DEFAULT_HTTP_CONNECTION = HTTPConnection
_DEFAULT_HTTP_CONNECTION_INIT: Any = HTTPConnection.__init__
_DEFAULT_STARLETTE_WEBSOCKET = WebSocket
_DEFAULT_STARLETTE_WEBSOCKET_INIT: Any = WebSocket.__init__
_CAN_MARK_COROUTINE_CALLABLE: bool = sys.version_info >= (3, 12)
_DEFAULT_ROUTER_CALL: Any = Router.__call__
_DEFAULT_API_ROUTER_APP: Any = routing._DEFAULT_API_ROUTER_APP
_DEFAULT_GET_ROUTE_PATH: Any = routing._DEFAULT_GET_ROUTE_PATH
_CAN_FAST_CREATE_REQUEST: bool = routing._CAN_FAST_CREATE_REQUEST
_ROUTING_NS: dict[str, Any] = routing.__dict__
_DEFAULT_ASYNC_EXIT_STACK_INIT: Any = _DEFAULT_ASYNC_EXIT_STACK.__init__
_FUSED_API_ROUTE_APP = routing._FusedAPIRouteApp
_FUSED_API_ROUTE_APP_CALL: Any = routing._FusedAPIRouteApp.__call__
_FUSED_API_WS_APP = routing._FusedAPIWebSocketApp
_FUSED_API_WS_APP_CALL: Any = routing._FusedAPIWebSocketApp.__call__
_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS: Any = wrap_app_handling_exceptions
_DEFAULT_IS_ASYNC_CALLABLE: Any = is_async_callable
_CAN_FAST_IS_ASYNC_CALLABLE: bool = (
    isinstance(_DEFAULT_IS_ASYNC_CALLABLE, types.FunctionType)
    and _DEFAULT_IS_ASYNC_CALLABLE.__module__ == "starlette._utils"
    and _DEFAULT_IS_ASYNC_CALLABLE.__qualname__ == "is_async_callable"
    and not hasattr(_DEFAULT_IS_ASYNC_CALLABLE, "__wrapped__")
)
_STARLETTE_ERR_MW_NS: dict[str, Any] = (
    _DEFAULT_SERVER_ERROR_MW_CALL.__globals__
    if isinstance(_DEFAULT_SERVER_ERROR_MW_CALL, types.FunctionType)
    else {}
)
_STARLETTE_EXC_MW_NS: dict[str, Any] = (
    _DEFAULT_EXC_MW_CALL.__globals__
    if isinstance(_DEFAULT_EXC_MW_CALL, types.FunctionType)
    else {}
)
_STARLETTE_EXC_HANDLER_NS: dict[str, Any] = (
    _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__globals__
    if isinstance(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, types.FunctionType)
    else {}
)
_ASTACK_MW_NS: dict[str, Any] = _astack_mw_mod.__dict__
_CAN_FAST_ROUTER_CALL: bool = (
    isinstance(_DEFAULT_ROUTER_CALL, types.FunctionType)
    and _DEFAULT_ROUTER_CALL.__module__ == "starlette.routing"
    and _DEFAULT_ROUTER_CALL.__qualname__ == "Router.__call__"
    and not hasattr(_DEFAULT_ROUTER_CALL, "__wrapped__")
)
_CAN_FAST_DEFAULT_MIDDLEWARE: bool = (
    _CAN_FAST_STARLETTE_CALL
    and _CAN_FAST_EXIT_EMPTY_ASTACK
    and isinstance(_DEFAULT_SERVER_ERROR_MW_CALL, types.FunctionType)
    and _DEFAULT_SERVER_ERROR_MW_CALL.__module__ == "starlette.middleware.errors"
    and _DEFAULT_SERVER_ERROR_MW_CALL.__qualname__ == "ServerErrorMiddleware.__call__"
    and not hasattr(_DEFAULT_SERVER_ERROR_MW_CALL, "__wrapped__")
    and _STARLETTE_ERR_MW_NS.get("__name__") == "starlette.middleware.errors"
    and "Request" in _STARLETTE_ERR_MW_NS
    and "is_async_callable" in _STARLETTE_ERR_MW_NS
    and "run_in_threadpool" in _STARLETTE_ERR_MW_NS
    and isinstance(_DEFAULT_EXC_TELEMETRY_MW_CALL, types.FunctionType)
    and _DEFAULT_EXC_TELEMETRY_MW_CALL.__module__ == "fastapi.telemetry._asgi"
    and _DEFAULT_EXC_TELEMETRY_MW_CALL.__qualname__
    == "ExceptionTelemetryMiddleware.__call__"
    and not hasattr(_DEFAULT_EXC_TELEMETRY_MW_CALL, "__wrapped__")
    and isinstance(_DEFAULT_BODY_LIMIT_MW_CALL, types.FunctionType)
    and _DEFAULT_BODY_LIMIT_MW_CALL.__module__ == "fastapi._body_limit"
    and _DEFAULT_BODY_LIMIT_MW_CALL.__qualname__ == "AppBodyLimitMiddleware.__call__"
    and not hasattr(_DEFAULT_BODY_LIMIT_MW_CALL, "__wrapped__")
    and isinstance(_DEFAULT_EXC_MW_CALL, types.FunctionType)
    and _DEFAULT_EXC_MW_CALL.__module__ == "starlette.middleware.exceptions"
    and _DEFAULT_EXC_MW_CALL.__qualname__ == "ExceptionMiddleware.__call__"
    and not hasattr(_DEFAULT_EXC_MW_CALL, "__wrapped__")
    and _STARLETTE_EXC_MW_NS.get("__name__") == "starlette.middleware.exceptions"
    and _STARLETTE_EXC_MW_NS.get("wrap_app_handling_exceptions")
    is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
    and "Request" in _STARLETTE_EXC_MW_NS
    and "WebSocket" in _STARLETTE_EXC_MW_NS
    and isinstance(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, types.FunctionType)
    and _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__module__
    == "starlette._exception_handler"
    and _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS.__qualname__
    == "wrap_app_handling_exceptions"
    and not hasattr(_DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS, "__wrapped__")
    and _STARLETTE_EXC_HANDLER_NS.get("__name__") == "starlette._exception_handler"
    and callable(_STARLETTE_EXC_HANDLER_NS.get("_lookup_exception_handler"))
    and "HTTPException" in _STARLETTE_EXC_HANDLER_NS
    and "is_async_callable" in _STARLETTE_EXC_HANDLER_NS
    and "run_in_threadpool" in _STARLETTE_EXC_HANDLER_NS
    and isinstance(_DEFAULT_ASTACK_MW_CALL, types.FunctionType)
    and _DEFAULT_ASTACK_MW_CALL.__module__ == "fastapi.middleware.asyncexitstack"
    and _DEFAULT_ASTACK_MW_CALL.__qualname__ == "AsyncExitStackMiddleware.__call__"
    and not hasattr(_DEFAULT_ASTACK_MW_CALL, "__wrapped__")
)


if TYPE_CHECKING:
    from fastapi.openapi.docs import (
        get_redoc_html as get_redoc_html,
    )
    from fastapi.openapi.docs import (
        get_swagger_ui_html as get_swagger_ui_html,
    )
    from fastapi.openapi.docs import (
        get_swagger_ui_oauth2_redirect_html as get_swagger_ui_oauth2_redirect_html,
    )
    from fastapi.openapi.utils import get_openapi as get_openapi

_LAZY_OPENAPI_EXPORTS = (
    "get_openapi",
    "get_redoc_html",
    "get_swagger_ui_html",
    "get_swagger_ui_oauth2_redirect_html",
)
_LAZY_MISSING = object()


def __getattr__(name: str) -> Any:
    if name == "get_openapi":
        from fastapi.openapi.utils import get_openapi as _val

        return globals().setdefault("get_openapi", _val)
    if name in (
        "get_redoc_html",
        "get_swagger_ui_html",
        "get_swagger_ui_oauth2_redirect_html",
    ):
        from fastapi.openapi import docs as _openapi_docs

        val = getattr(_openapi_docs, name)
        return globals().setdefault(name, val)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_LAZY_OPENAPI_EXPORTS))


def _get_lazy_openapi_attr(name: str) -> Any:
    val = globals().get(name, _LAZY_MISSING)
    if val is _LAZY_MISSING:
        val = __getattr__(name)
    return val


def _ns_get(ns: dict[str, Any], name: str) -> Any:
    try:
        return ns[name]
    except KeyError:
        raise NameError(f"name '{name}' is not defined") from None


class _StartedSend:
    __slots__ = ("_send", "started")

    def __init__(self, send: Send) -> None:
        self._send = send
        self.started = False

    def __call__(self, message: Message) -> Awaitable[None]:
        if message["type"] == "http.response.start":
            self.started = True
        return self._send(message)


if _CAN_MARK_COROUTINE_CALLABLE:
    inspect.markcoroutinefunction(_StartedSend)
    inspect.markcoroutinefunction(_StartedSend.__call__)


async def _call_user_mw_with_coro_send(
    target: ASGIApp,
    scope: Scope,
    receive: Receive,
    send: Send,
    server_error_mw: ServerErrorMiddleware,
) -> None:
    started = False

    async def _send(message: Message) -> None:
        nonlocal started
        if message["type"] == "http.response.start":
            started = True
        await send(message)

    try:
        await target(scope, receive, _send)
    except Exception as exc:
        await _handle_server_error_exception(
            exc,
            scope=scope,
            scope_type="http",
            receive=receive,
            send=send,
            started=started,
            server_error_mw=server_error_mw,
        )


async def _handle_inner_exception(
    exc: Exception,
    *,
    scope: Scope,
    scope_type: str,
    receive: Receive,
    response_send: Send,
    started: bool,
    exc_handlers: dict[Any, Any],
    status_handlers: dict[Any, Any],
) -> None:
    handler: Any = None
    try:
        http_exc_cls = _STARLETTE_EXC_HANDLER_NS["HTTPException"]
    except KeyError:
        raise NameError("name 'HTTPException' is not defined") from None
    if isinstance(exc, http_exc_cls):
        handler = status_handlers.get(exc.status_code)
    if handler is None:
        try:
            lookup_fn = _STARLETTE_EXC_HANDLER_NS["_lookup_exception_handler"]
        except KeyError:
            raise NameError("name '_lookup_exception_handler' is not defined") from None
        handler = lookup_fn(exc_handlers, exc)
    if handler is None:
        raise exc
    if started:
        raise RuntimeError(
            "Caught handled exception, but response already started."
        ) from exc
    if (
        scope_type == "http"
        and (
            handler is _DEFAULT_HTTP_EXCEPTION_HANDLER
            or handler is _DEFAULT_REQUEST_VALIDATION_EXCEPTION_HANDLER
        )
        and _CAN_FAST_IS_ASYNC_CALLABLE
        and _CAN_FAST_CREATE_REQUEST
        and _STARLETTE_EXC_HANDLER_NS.get("is_async_callable")
        is _DEFAULT_IS_ASYNC_CALLABLE
        and _STARLETTE_EXC_MW_NS.get("Request") is _DEFAULT_STARLETTE_REQUEST
        and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
        and _DEFAULT_STARLETTE_REQUEST.__init__ is _DEFAULT_STARLETTE_REQUEST_INIT
        and _DEFAULT_HTTP_CONNECTION.__new__ is object.__new__
        and _DEFAULT_HTTP_CONNECTION.__init__ is _DEFAULT_HTTP_CONNECTION_INIT
    ):
        fast_res: Any = (
            _try_build_fast_http_exception_parts(exc)
            if handler is _DEFAULT_HTTP_EXCEPTION_HANDLER
            else _try_build_fast_validation_exception_parts(exc)
        )
        if type(fast_res) is tuple:
            status_code, raw_headers, body = fast_res
            if type(response_send) is _StartedSend:
                response_send.started = True
                raw_send = response_send._send
                await raw_send(
                    {
                        "type": "http.response.start",
                        "status": status_code,
                        "headers": raw_headers,
                    }
                )
                await raw_send(
                    {
                        "type": "http.response.body",
                        "body": body,
                    }
                )
            else:
                await response_send(
                    {
                        "type": "http.response.start",
                        "status": status_code,
                        "headers": raw_headers,
                    }
                )
                await response_send(
                    {
                        "type": "http.response.body",
                        "body": body,
                    }
                )
            exc.__traceback__ = None
            return
        if fast_res is not _FAST_EXCEPTION_DECLINED:
            if fast_res is not None:
                await fast_res(scope, receive, response_send)
            exc.__traceback__ = None
            return
    conn: Any
    if scope_type == "http":
        try:
            conn_cls = _STARLETTE_EXC_MW_NS["Request"]
        except KeyError:
            raise NameError("name 'Request' is not defined") from None
    else:
        try:
            conn_cls = _STARLETTE_EXC_MW_NS["WebSocket"]
        except KeyError:
            raise NameError("name 'WebSocket' is not defined") from None
    conn = conn_cls(scope, receive, response_send)
    try:
        is_async_fn = _STARLETTE_EXC_HANDLER_NS["is_async_callable"]
    except KeyError:
        raise NameError("name 'is_async_callable' is not defined") from None
    if is_async_fn(handler):
        response = await handler(conn, exc)
    else:
        try:
            run_in_tp = _STARLETTE_EXC_HANDLER_NS["run_in_threadpool"]
        except KeyError:
            raise NameError("name 'run_in_threadpool' is not defined") from None
        response = await run_in_tp(handler, conn, exc)
    if response is not None:
        await response(scope, receive, response_send)
    exc.__traceback__ = None


async def _handle_server_error_exception(
    server_exc: Exception,
    *,
    scope: Scope,
    scope_type: str,
    receive: Receive,
    send: Send,
    started: bool,
    server_error_mw: ServerErrorMiddleware,
) -> None:
    _telemetry_asgi._exception(scope=scope, exc=server_exc)
    if scope_type == "http":
        request = _ns_get(_STARLETTE_ERR_MW_NS, "Request")(scope)
        if server_error_mw.debug:
            err_response = await _ns_get(_STARLETTE_ERR_MW_NS, "run_in_threadpool")(
                server_error_mw.debug_response, request, server_exc
            )
        elif server_error_mw.handler is None:
            err_response = server_error_mw.error_response(request, server_exc)
        else:
            server_handler: Any = server_error_mw.handler
            if _ns_get(_STARLETTE_ERR_MW_NS, "is_async_callable")(server_handler):
                err_response = await server_handler(request, server_exc)
            else:
                err_response = await _ns_get(_STARLETTE_ERR_MW_NS, "run_in_threadpool")(
                    server_handler, request, server_exc
                )
        if not started:
            await err_response(scope, receive, send)
    raise server_exc


async def _handle_default_middleware_exception(
    exc: Exception,
    *,
    scope: Scope,
    scope_type: str,
    receive: Receive,
    send: Send,
    sender: _StartedSend,
    exc_handlers: dict[Any, Any],
    status_handlers: dict[Any, Any],
    server_error_mw: ServerErrorMiddleware,
) -> None:
    try:
        await _handle_inner_exception(
            exc,
            scope=scope,
            scope_type=scope_type,
            receive=receive,
            response_send=sender,
            started=sender.started,
            exc_handlers=exc_handlers,
            status_handlers=status_handlers,
        )
        return
    except Exception as server_exc:
        await _handle_server_error_exception(
            server_exc,
            scope=scope,
            scope_type=scope_type,
            receive=receive,
            send=send,
            started=sender.started,
            server_error_mw=server_error_mw,
        )


class _FastExceptionMiddleware(ExceptionMiddleware):
    def __init__(
        self,
        app: ASGIApp,
        handlers: dict[Any, ExceptionHandler] | None = None,
        debug: bool = False,
    ) -> None:
        super().__init__(app, handlers=handlers, debug=debug)
        self._fast_astack_mw: AsyncExitStackMiddleware | None = None
        self._fast_router: Any = None
        self._fast_exc_handlers_tuple: tuple[dict[Any, Any], dict[Any, Any]] | None = (
            None
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        astack_mw = self._fast_astack_mw
        router = self._fast_router
        if (
            (scope_type == "http" or scope_type == "websocket")
            and astack_mw is not None
            and router is not None
            and self.app is astack_mw
            and astack_mw.app is router
            and _DEFAULT_EXC_MW.__call__ is _DEFAULT_EXC_MW_CALL
            and _DEFAULT_ASTACK_MW.__call__ is _DEFAULT_ASTACK_MW_CALL
            and _DEFAULT_ASYNC_EXIT_STACK.__aenter__ is _DEFAULT_ASYNC_EXIT_STACK_AENTER
            and _DEFAULT_ASYNC_EXIT_STACK.__aexit__ is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
        ):
            try:
                can_fast_ns = (
                    _STARLETTE_EXC_MW_NS["wrap_app_handling_exceptions"]
                    is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
                    and _DEFAULT_HTTP_CONNECTION.__new__ is object.__new__
                    and _DEFAULT_HTTP_CONNECTION.__init__
                    is _DEFAULT_HTTP_CONNECTION_INIT
                    and _ASTACK_MW_NS["AsyncExitStack"] is _DEFAULT_ASYNC_EXIT_STACK
                    and (
                        (
                            _STARLETTE_EXC_MW_NS["Request"]
                            is _DEFAULT_STARLETTE_REQUEST
                            and _DEFAULT_STARLETTE_REQUEST.__new__ is object.__new__
                            and _DEFAULT_STARLETTE_REQUEST.__init__
                            is _DEFAULT_STARLETTE_REQUEST_INIT
                        )
                        if scope_type == "http"
                        else (
                            _STARLETTE_EXC_MW_NS["WebSocket"]
                            is _DEFAULT_STARLETTE_WEBSOCKET
                            and _DEFAULT_STARLETTE_WEBSOCKET.__new__ is object.__new__
                            and _DEFAULT_STARLETTE_WEBSOCKET.__init__
                            is _DEFAULT_STARLETTE_WEBSOCKET_INIT
                        )
                    )
                )
            except KeyError:
                can_fast_ns = False
            if can_fast_ns:
                exc_handlers_tuple = self._fast_exc_handlers_tuple
                if (
                    exc_handlers_tuple is None
                    or exc_handlers_tuple[0] is not self._exception_handlers
                    or exc_handlers_tuple[1] is not self._status_handlers
                ):
                    exc_handlers_tuple = (
                        self._exception_handlers,
                        self._status_handlers,
                    )
                    self._fast_exc_handlers_tuple = exc_handlers_tuple
                scope["starlette.exception_handlers"] = exc_handlers_tuple
                context_name = astack_mw.context_name
                target: Any = None
                if (
                    scope_type == "http"
                    and _CAN_FAST_ROUTER_CALL
                    and type(router) is routing.APIRouter
                    and routing.APIRouter.__call__ is _DEFAULT_ROUTER_CALL
                    and routing.APIRouter.app is _DEFAULT_API_ROUTER_APP
                    and "app" not in router.__dict__
                    and type(router_mw_stack := router.middleware_stack)
                    is types.MethodType
                    and router_mw_stack.__func__ is _DEFAULT_API_ROUTER_APP
                    and router_mw_stack.__self__ is router
                ):
                    try:
                        direct_app = router._resolve_direct_http(scope)
                    except Exception as exc:
                        await _handle_inner_exception(
                            exc,
                            scope=scope,
                            scope_type=scope_type,
                            receive=receive,
                            response_send=send,
                            started=False,
                            exc_handlers=exc_handlers_tuple[0],
                            status_handlers=exc_handlers_tuple[1],
                        )
                        return
                    if direct_app is not None:
                        if (
                            type(direct_app) is types.MethodType
                            and direct_app.__func__ is _FUSED_API_ROUTE_APP_CALL
                            and type(fused_app := direct_app.__self__)
                            is _FUSED_API_ROUTE_APP
                            and context_name == "fastapi_middleware_astack"
                            and _DEFAULT_ASYNC_EXIT_STACK.__new__ is object.__new__
                            and _DEFAULT_ASYNC_EXIT_STACK.__init__
                            is _DEFAULT_ASYNC_EXIT_STACK_INIT
                        ):
                            started_box = [False]
                            trusted_direct = (
                                type(scope) is dict and "fastapi.telemetry" not in scope
                            )
                            direct_exc_tuple = (
                                exc_handlers_tuple if trusted_direct else None
                            )
                            try:
                                if fused_app.is_streaming_endpoint:
                                    await fused_app._call_streaming_from_fastapi(
                                        scope,
                                        receive,
                                        send,
                                        True,
                                        context_name,
                                        started_box,
                                        trusted_direct,
                                        direct_exc_tuple,
                                    )
                                else:
                                    await fused_app._call_from_fastapi(
                                        scope,
                                        receive,
                                        send,
                                        True,
                                        context_name,
                                        started_box,
                                        trusted_direct,
                                        direct_exc_tuple,
                                    )
                            except Exception as exc:
                                await _handle_inner_exception(
                                    exc,
                                    scope=scope,
                                    scope_type=scope_type,
                                    receive=receive,
                                    response_send=send,
                                    started=started_box[0],
                                    exc_handlers=exc_handlers_tuple[0],
                                    status_handlers=exc_handlers_tuple[1],
                                )
                            return
                        target = direct_app
                    elif (
                        context_name == "fastapi_middleware_astack"
                        and _ROUTING_NS.get("get_route_path") is _DEFAULT_GET_ROUTE_PATH
                        and _DEFAULT_ASYNC_EXIT_STACK.__new__ is object.__new__
                        and _DEFAULT_ASYNC_EXIT_STACK.__init__
                        is _DEFAULT_ASYNC_EXIT_STACK_INIT
                    ):
                        started_box = [False]
                        trusted_direct = (
                            type(scope) is dict and "fastapi.telemetry" not in scope
                        )
                        direct_exc_tuple = (
                            exc_handlers_tuple if trusted_direct else None
                        )
                        try:
                            await router._app_after_direct_miss(
                                scope,
                                receive,
                                send,
                                True,
                                context_name,
                                started_box,
                                trusted_direct,
                                direct_exc_tuple,
                            )
                        except Exception as exc:
                            await _handle_inner_exception(
                                exc,
                                scope=scope,
                                scope_type=scope_type,
                                receive=receive,
                                response_send=send,
                                started=started_box[0],
                                exc_handlers=exc_handlers_tuple[0],
                                status_handlers=exc_handlers_tuple[1],
                            )
                        return
                    else:
                        target = router._app_after_direct_miss
                elif (
                    scope_type == "websocket"
                    and _CAN_FAST_ROUTER_CALL
                    and type(router) is routing.APIRouter
                    and routing.APIRouter.__call__ is _DEFAULT_ROUTER_CALL
                    and routing.APIRouter.app is _DEFAULT_API_ROUTER_APP
                    and "app" not in router.__dict__
                    and type(router_mw_stack := router.middleware_stack)
                    is types.MethodType
                    and router_mw_stack.__func__ is _DEFAULT_API_ROUTER_APP
                    and router_mw_stack.__self__ is router
                ):
                    try:
                        direct_app = router._resolve_direct_ws(scope)
                    except Exception as exc:
                        await _handle_inner_exception(
                            exc,
                            scope=scope,
                            scope_type=scope_type,
                            receive=receive,
                            response_send=send,
                            started=False,
                            exc_handlers=exc_handlers_tuple[0],
                            status_handlers=exc_handlers_tuple[1],
                        )
                        return
                    if direct_app is not None:
                        if (
                            type(direct_app) is types.MethodType
                            and direct_app.__func__ is _FUSED_API_WS_APP_CALL
                            and type(fused_app := direct_app.__self__)
                            is _FUSED_API_WS_APP
                            and context_name == "fastapi_middleware_astack"
                            and _DEFAULT_ASYNC_EXIT_STACK.__new__ is object.__new__
                            and _DEFAULT_ASYNC_EXIT_STACK.__init__
                            is _DEFAULT_ASYNC_EXIT_STACK_INIT
                        ):
                            started_box = [False]
                            trusted_direct = (
                                type(scope) is dict and "fastapi.telemetry" not in scope
                            )
                            direct_exc_tuple = (
                                exc_handlers_tuple if trusted_direct else None
                            )
                            try:
                                await fused_app._call_from_fastapi(
                                    scope,
                                    receive,
                                    send,
                                    True,
                                    context_name,
                                    started_box,
                                    trusted_direct,
                                    direct_exc_tuple,
                                )
                            except Exception as exc:
                                await _handle_inner_exception(
                                    exc,
                                    scope=scope,
                                    scope_type=scope_type,
                                    receive=receive,
                                    response_send=send,
                                    started=started_box[0],
                                    exc_handlers=exc_handlers_tuple[0],
                                    status_handlers=exc_handlers_tuple[1],
                                )
                            return
                        target = direct_app
                    else:
                        target = router._app_after_direct_miss
                sender = _StartedSend(send)
                if target is None:
                    target = (
                        router.middleware_stack
                        if (
                            _CAN_FAST_ROUTER_CALL
                            and type(router) is routing.APIRouter
                            and routing.APIRouter.__call__ is _DEFAULT_ROUTER_CALL
                        )
                        else router
                    )
                try:
                    previous_stack = scope.get(context_name, _ASTACK_MISSING)
                    try:
                        stack = _DEFAULT_ASYNC_EXIT_STACK()
                        scope[context_name] = stack
                        try:
                            await target(scope, receive, sender)
                        except BaseException as inner_exc:
                            try:
                                has_callbacks = bool(stack.__dict__["_exit_callbacks"])
                            except KeyError:
                                has_callbacks = True
                            if has_callbacks:
                                if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    stack,
                                    type(inner_exc),
                                    inner_exc,
                                    inner_exc.__traceback__,
                                ):
                                    raise
                            else:
                                raise
                        else:
                            try:
                                has_callbacks = bool(stack.__dict__["_exit_callbacks"])
                            except KeyError:
                                has_callbacks = True
                            if has_callbacks:
                                await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                    stack, None, None, None
                                )
                    finally:
                        if previous_stack is _ASTACK_MISSING:
                            scope.pop(context_name, None)
                        else:
                            scope[context_name] = previous_stack
                except Exception as exc:
                    await _handle_inner_exception(
                        exc,
                        scope=scope,
                        scope_type=scope_type,
                        receive=receive,
                        response_send=send,
                        started=sender.started,
                        exc_handlers=exc_handlers_tuple[0],
                        status_handlers=exc_handlers_tuple[1],
                    )
                return
        await super().__call__(scope, receive, send)


class FastAPI(Starlette):
    """
    `FastAPI` app class, the main entrypoint to use FastAPI.

    Read more in the
    [FastAPI docs for First Steps](https://fastapi.tiangolo.com/tutorial/first-steps/).

    ## Example

    ```python
    from fastapi import FastAPI

    app = FastAPI()
    ```
    """

    def __init__(
        self: AppType,
        *,
        telemetry: Annotated[
            TelemetryConfig | None,
            Doc(
                """
                Native OpenTelemetry configuration as a dictionary. Uses global
                providers by default. Omitted options keep their defaults.

                ```python
                app = FastAPI(telemetry={"tracing": False})
                ```
                """
            ),
        ] = None,
        debug: Annotated[
            bool,
            Doc(
                """
                Boolean indicating if debug tracebacks should be returned on server
                errors.

                Read more in the
                [Starlette docs for Applications](https://starlette.dev/applications/#starlette.applications.Starlette).
                """
            ),
        ] = False,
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
                like `app.get()`, `app.post()`, etc.
                """
            ),
        ] = None,
        title: Annotated[
            str,
            Doc(
                """
                The title of the API.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(title="ChimichangApp")
                ```
                """
            ),
        ] = "FastAPI",
        summary: Annotated[
            str | None,
            Doc(
                """
                A short summary of the API.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(summary="Deadpond's favorite app. Nuff said.")
                ```
                """
            ),
        ] = None,
        description: Annotated[
            str,
            Doc(
                '''
                A description of the API. Supports Markdown (using
                [CommonMark syntax](https://commonmark.org/)).

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(
                    description="""
                                ChimichangApp API helps you do awesome stuff. 🚀

                                ## Items

                                You can **read items**.

                                ## Users

                                You will be able to:

                                * **Create users** (_not implemented_).
                                * **Read users** (_not implemented_).

                                """
                )
                ```
                '''
            ),
        ] = "",
        version: Annotated[
            str,
            Doc(
                """
                The version of the API.

                **Note** This is the version of your application, not the version of
                the OpenAPI specification nor the version of FastAPI being used.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(version="0.0.1")
                ```
                """
            ),
        ] = "0.1.0",
        openapi_url: Annotated[
            str | None,
            Doc(
                """
                The URL where the OpenAPI schema will be served from.

                If you set it to `None`, no OpenAPI schema will be served publicly, and
                the default automatic endpoints `/docs` and `/redoc` will also be
                disabled.

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#openapi-url).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(openapi_url="/api/v1/openapi.json")
                ```
                """
            ),
        ] = "/openapi.json",
        openapi_tags: Annotated[
            list[dict[str, Any]] | None,
            Doc(
                """
                A list of tags used by OpenAPI, these are the same `tags` you can set
                in the *path operations*, like:

                * `@app.get("/users/", tags=["users"])`
                * `@app.get("/items/", tags=["items"])`

                The order of the tags can be used to specify the order shown in
                tools like Swagger UI, used in the automatic path `/docs`.

                It's not required to specify all the tags used.

                The tags that are not declared MAY be organized randomly or based
                on the tools' logic. Each tag name in the list MUST be unique.

                The value of each item is a `dict` containing:

                * `name`: The name of the tag.
                * `description`: A short description of the tag.
                    [CommonMark syntax](https://commonmark.org/) MAY be used for rich
                    text representation.
                * `externalDocs`: Additional external documentation for this tag. If
                    provided, it would contain a `dict` with:
                    * `description`: A short description of the target documentation.
                        [CommonMark syntax](https://commonmark.org/) MAY be used for
                        rich text representation.
                    * `url`: The URL for the target documentation. Value MUST be in
                        the form of a URL.

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-tags).

                **Example**

                ```python
                from fastapi import FastAPI

                tags_metadata = [
                    {
                        "name": "users",
                        "description": "Operations with users. The **login** logic is also here.",
                    },
                    {
                        "name": "items",
                        "description": "Manage items. So _fancy_ they have their own docs.",
                        "externalDocs": {
                            "description": "Items external docs",
                            "url": "https://fastapi.tiangolo.com/",
                        },
                    },
                ]

                app = FastAPI(openapi_tags=tags_metadata)
                ```
                """
            ),
        ] = None,
        servers: Annotated[
            list[dict[str, str | Any]] | None,
            Doc(
                """
                A `list` of `dict`s with connectivity information to a target server.

                You would use it, for example, if your application is served from
                different domains and you want to use the same Swagger UI in the
                browser to interact with each of them (instead of having multiple
                browser tabs open). Or if you want to leave fixed the possible URLs.

                If the servers `list` is not provided, or is an empty `list`, the
                `servers` property in the generated OpenAPI will be:

                * a `dict` with a `url` value of the application's mounting point
                (`root_path`) if it's different from `/`.
                * otherwise, the `servers` property will be omitted from the OpenAPI
                schema.

                Each item in the `list` is a `dict` containing:

                * `url`: A URL to the target host. This URL supports Server Variables
                and MAY be relative, to indicate that the host location is relative
                to the location where the OpenAPI document is being served. Variable
                substitutions will be made when a variable is named in `{`brackets`}`.
                * `description`: An optional string describing the host designated by
                the URL. [CommonMark syntax](https://commonmark.org/) MAY be used for
                rich text representation.
                * `variables`: A `dict` between a variable name and its value. The value
                    is used for substitution in the server's URL template.

                Read more in the
                [FastAPI docs for Behind a Proxy](https://fastapi.tiangolo.com/advanced/behind-a-proxy/#additional-servers).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(
                    servers=[
                        {"url": "https://stag.example.com", "description": "Staging environment"},
                        {"url": "https://prod.example.com", "description": "Production environment"},
                    ]
                )
                ```
                """
            ),
        ] = None,
        dependencies: Annotated[
            Sequence[Depends] | None,
            Doc(
                """
                A list of global dependencies, they will be applied to each
                *path operation*, including in sub-routers.

                Read more about it in the
                [FastAPI docs for Global Dependencies](https://fastapi.tiangolo.com/tutorial/dependencies/global-dependencies/).

                **Example**

                ```python
                from fastapi import Depends, FastAPI

                from .dependencies import func_dep_1, func_dep_2

                app = FastAPI(dependencies=[Depends(func_dep_1), Depends(func_dep_2)])
                ```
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

                **Example**

                ```python
                from fastapi import FastAPI
                from fastapi.responses import ORJSONResponse

                app = FastAPI(default_response_class=ORJSONResponse)
                ```
                """
            ),
        ] = Default(JSONResponse),
        redirect_slashes: Annotated[
            bool,
            Doc(
                """
                Whether to detect and redirect slashes in URLs when the client doesn't
                use the same format.

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(redirect_slashes=True)  # the default

                @app.get("/items/")
                async def read_items():
                    return [{"item_id": "Foo"}]
                ```

                With this app, if a client goes to `/items` (without a trailing slash),
                they will be automatically redirected with an HTTP status code of 307
                to `/items/`.
                """
            ),
        ] = True,
        docs_url: Annotated[
            str | None,
            Doc(
                """
                The path to the automatic interactive API documentation.
                It is handled in the browser by Swagger UI.

                The default URL is `/docs`. You can disable it by setting it to `None`.

                If `openapi_url` is set to `None`, this will be automatically disabled.

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#docs-urls).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(docs_url="/documentation", redoc_url=None)
                ```
                """
            ),
        ] = "/docs",
        redoc_url: Annotated[
            str | None,
            Doc(
                """
                The path to the alternative automatic interactive API documentation
                provided by ReDoc.

                The default URL is `/redoc`. You can disable it by setting it to `None`.

                If `openapi_url` is set to `None`, this will be automatically disabled.

                Read more in the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#docs-urls).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(docs_url="/documentation", redoc_url="redocumentation")
                ```
                """
            ),
        ] = "/redoc",
        swagger_ui_oauth2_redirect_url: Annotated[
            str | None,
            Doc(
                """
                The OAuth2 redirect endpoint for the Swagger UI.

                By default it is `/docs/oauth2-redirect`.

                This is only used if you use OAuth2 (with the "Authorize" button)
                with Swagger UI.
                """
            ),
        ] = "/docs/oauth2-redirect",
        swagger_ui_init_oauth: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                OAuth2 configuration for the Swagger UI, by default shown at `/docs`.

                Read more about the available configuration options in the
                [Swagger UI docs](https://swagger.io/docs/open-source-tools/swagger-ui/usage/oauth2/).
                """
            ),
        ] = None,
        middleware: Annotated[
            Sequence[Middleware] | None,
            Doc(
                """
                List of middleware to be added when creating the application.

                In FastAPI you would normally do this with `app.add_middleware()`
                instead.

                Read more in the
                [FastAPI docs for Middleware](https://fastapi.tiangolo.com/tutorial/middleware/).
                """
            ),
        ] = None,
        exception_handlers: Annotated[
            dict[
                int | type[Exception],
                Callable[[Request, Any], Coroutine[Any, Any, Response]],
            ]
            | None,
            Doc(
                """
                A dictionary with handlers for exceptions.

                In FastAPI, you would normally use the decorator
                `@app.exception_handler()`.

                Read more in the
                [FastAPI docs for Handling Errors](https://fastapi.tiangolo.com/tutorial/handling-errors/).
                """
            ),
        ] = None,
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
        lifespan: Annotated[
            Lifespan[AppType] | None,
            Doc(
                """
                A `Lifespan` context manager handler. This replaces `startup` and
                `shutdown` functions with a single context manager.

                Read more in the
                [FastAPI docs for `lifespan`](https://fastapi.tiangolo.com/advanced/events/).
                """
            ),
        ] = None,
        terms_of_service: Annotated[
            str | None,
            Doc(
                """
                A URL to the Terms of Service for your API.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more at the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                app = FastAPI(terms_of_service="http://example.com/terms/")
                ```
                """
            ),
        ] = None,
        contact: Annotated[
            dict[str, str | Any] | None,
            Doc(
                """
                A dictionary with the contact information for the exposed API.

                It can contain several fields.

                * `name`: (`str`) The name of the contact person/organization.
                * `url`: (`str`) A URL pointing to the contact information. MUST be in
                    the format of a URL.
                * `email`: (`str`) The email address of the contact person/organization.
                    MUST be in the format of an email address.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more at the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                app = FastAPI(
                    contact={
                        "name": "Deadpoolio the Amazing",
                        "url": "http://x-force.example.com/contact/",
                        "email": "dp@x-force.example.com",
                    }
                )
                ```
                """
            ),
        ] = None,
        license_info: Annotated[
            dict[str, str | Any] | None,
            Doc(
                """
                A dictionary with the license information for the exposed API.

                It can contain several fields.

                * `name`: (`str`) **REQUIRED** (if a `license_info` is set). The
                    license name used for the API.
                * `identifier`: (`str`) An [SPDX](https://spdx.dev/) license expression
                    for the API. The `identifier` field is mutually exclusive of the `url`
                    field. Available since OpenAPI 3.1.0, FastAPI 0.99.0.
                * `url`: (`str`) A URL to the license used for the API. This MUST be
                    the format of a URL.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more at the
                [FastAPI docs for Metadata and Docs URLs](https://fastapi.tiangolo.com/tutorial/metadata/#metadata-for-api).

                **Example**

                ```python
                app = FastAPI(
                    license_info={
                        "name": "Apache 2.0",
                        "url": "https://www.apache.org/licenses/LICENSE-2.0.html",
                    }
                )
                ```
                """
            ),
        ] = None,
        root_path: Annotated[
            str,
            Doc(
                """
                Deprecated. Configure the server with
                `fastapi run --root-path /api/v1` instead.

                Read more in the
                [FastAPI docs for Behind a Proxy](https://fastapi.tiangolo.com/advanced/behind-a-proxy/).
                """
            ),
            deprecated(
                """
                The `root_path` parameter is deprecated. Configure the server's
                root path instead, for example with
                `fastapi run --root-path /api/v1`.
                """
            ),
        ] = "",
        root_path_in_servers: Annotated[
            bool,
            Doc(
                """
                To disable automatically generating the URLs in the `servers` field
                in the autogenerated OpenAPI using the `root_path`.

                Read more about it in the
                [FastAPI docs for Behind a Proxy](https://fastapi.tiangolo.com/advanced/behind-a-proxy/#disable-automatic-server-from-root-path).

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI(root_path_in_servers=False)
                ```
                """
            ),
        ] = True,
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
                OpenAPI callbacks that should apply to all *path operations*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for OpenAPI Callbacks](https://fastapi.tiangolo.com/advanced/openapi-callbacks/).
                """
            ),
        ] = None,
        webhooks: Annotated[
            routing.APIRouter | None,
            Doc(
                """
                Add OpenAPI webhooks. This is similar to `callbacks` but it doesn't
                depend on specific *path operations*.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                **Note**: This is available since OpenAPI 3.1.0, FastAPI 0.99.0.

                Read more about it in the
                [FastAPI docs for OpenAPI Webhooks](https://fastapi.tiangolo.com/advanced/openapi-webhooks/).
                """
            ),
        ] = None,
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark all *path operations* as deprecated. You probably don't need it,
                but it's available.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Path Operation Configuration](https://fastapi.tiangolo.com/tutorial/path-operation-configuration/#deprecate-a-path-operation).
                """
            ),
        ] = None,
        include_in_schema: Annotated[
            bool,
            Doc(
                """
                To include (or not) all the *path operations* in the generated OpenAPI.
                You probably don't need it, but it's available.

                This affects the generated OpenAPI (e.g. visible at `/docs`).

                Read more about it in the
                [FastAPI docs for Query Parameters and String Validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#exclude-parameters-from-openapi).
                """
            ),
        ] = True,
        swagger_ui_parameters: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                Parameters to configure Swagger UI, the autogenerated interactive API
                documentation (by default at `/docs`).

                Read more about it in the
                [FastAPI docs about how to Configure Swagger UI](https://fastapi.tiangolo.com/how-to/configure-swagger-ui/).
                """
            ),
        ] = None,
        generate_unique_id_function: Annotated[
            Callable[[routing.APIRoute], str],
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
        separate_input_output_schemas: Annotated[
            bool,
            Doc(
                """
                Whether to generate separate OpenAPI schemas for request body and
                response body when the results would be more precise.

                This is particularly useful when automatically generating clients.

                For example, if you have a model like:

                ```python
                from pydantic import BaseModel

                class Item(BaseModel):
                    name: str
                    tags: list[str] = []
                ```

                When `Item` is used for input, a request body, `tags` is not required,
                the client doesn't have to provide it.

                But when using `Item` for output, for a response body, `tags` is always
                available because it has a default value, even if it's just an empty
                list. So, the client should be able to always expect it.

                In this case, there would be two different schemas, one for input and
                another one for output.

                Read more about it in the
                [FastAPI docs about how to separate schemas for input and output](https://fastapi.tiangolo.com/how-to/separate-openapi-schemas)
                """
            ),
        ] = True,
        openapi_external_docs: Annotated[
            dict[str, Any] | None,
            Doc(
                """
                This field allows you to provide additional external documentation links.
                If provided, it must be a dictionary containing:

                * `description`: A brief description of the external documentation.
                * `url`: The URL pointing to the external documentation. The value **MUST**
                be a valid URL format.

                **Example**:

                ```python
                from fastapi import FastAPI

                external_docs = {
                    "description": "Detailed API Reference",
                    "url": "https://example.com/api-docs",
                }

                app = FastAPI(openapi_external_docs=external_docs)
                ```
                """
            ),
        ] = None,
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
        ] = True,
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
        self.max_body_size = max_body_size
        self.debug = debug
        self.title = title
        self.summary = summary
        self.description = description
        self.version = version
        self.terms_of_service = terms_of_service
        self.contact = contact
        self.license_info = license_info
        self.openapi_url = openapi_url
        self.openapi_tags = openapi_tags
        self.root_path_in_servers = root_path_in_servers
        self.docs_url = docs_url
        self.redoc_url = redoc_url
        self.swagger_ui_oauth2_redirect_url = swagger_ui_oauth2_redirect_url
        self.swagger_ui_init_oauth = swagger_ui_init_oauth
        self.swagger_ui_parameters = swagger_ui_parameters
        self.servers = servers or []
        self.separate_input_output_schemas = separate_input_output_schemas
        self.openapi_external_docs = openapi_external_docs
        self.openapi_version: Annotated[
            str,
            Doc(
                """
                The version string of OpenAPI.

                FastAPI will generate OpenAPI version 3.1.0, and will output that as
                the OpenAPI version. But some tools, even though they might be
                compatible with OpenAPI 3.1.0, might not recognize it as a valid.

                So you could override this value to trick those tools into using
                the generated OpenAPI. Have in mind that this is a hack. But if you
                avoid using features added in OpenAPI 3.1.0, it might work for your
                use case.

                This is not passed as a parameter to the `FastAPI` class to avoid
                giving the false idea that FastAPI would generate a different OpenAPI
                schema. It is only available as an attribute.

                **Example**

                ```python
                from fastapi import FastAPI

                app = FastAPI()

                app.openapi_version = "3.0.2"
                ```
                """
            ),
        ] = "3.1.0"
        self.openapi_schema: dict[str, Any] | None = None
        self._openapi_routes_version: tuple[int, int] | None = None
        if self.openapi_url:
            assert self.title, "A title must be provided for OpenAPI, e.g.: 'My API'"
            assert self.version, "A version must be provided for OpenAPI, e.g.: '2.1.0'"
        self.webhooks: Annotated[
            routing.APIRouter,
            Doc(
                """
                The `app.webhooks` attribute is an `APIRouter` with the *path
                operations* that will be used just for documentation of webhooks.

                Read more about it in the
                [FastAPI docs for OpenAPI Webhooks](https://fastapi.tiangolo.com/advanced/openapi-webhooks/).
                """
            ),
        ] = webhooks or routing.APIRouter()
        if root_path:
            warnings.warn(
                "The `root_path` parameter is deprecated. Configure the "
                "server's root path instead, for example with "
                "`fastapi run --root-path /api/v1`.",
                category=FastAPIDeprecationWarning,
                stacklevel=2,
            )
        self.root_path = root_path
        self.state: Annotated[
            State,
            Doc(
                """
                A state object for the application. This is the same object for the
                entire application, it doesn't change from request to request.

                You normally wouldn't use this in FastAPI, for most of the cases you
                would instead use FastAPI dependencies.

                This is simply inherited from Starlette.

                Read more about it in the
                [Starlette docs for Applications](https://starlette.dev/applications/#storing-state-on-the-app-instance).
                """
            ),
        ] = State()
        self.dependency_overrides: Annotated[
            dict[Callable[..., Any], Callable[..., Any]],
            Doc(
                """
                A dictionary with overrides for the dependencies.

                Each key is the original dependency callable, and the value is the
                actual dependency that should be called.

                This is for testing, to replace expensive dependencies with testing
                versions.

                Read more about it in the
                [FastAPI docs for Testing Dependencies with Overrides](https://fastapi.tiangolo.com/advanced/testing-dependencies/).
                """
            ),
        ] = {}
        self.router: routing.APIRouter = routing.APIRouter(
            routes=routes,
            redirect_slashes=redirect_slashes,
            dependency_overrides_provider=self,
            on_startup=on_startup,
            on_shutdown=on_shutdown,
            lifespan=lifespan,
            default_response_class=default_response_class,
            dependencies=dependencies,
            callbacks=callbacks,
            deprecated=deprecated,
            include_in_schema=include_in_schema,
            responses=responses,
            generate_unique_id_function=generate_unique_id_function,
            strict_content_type=strict_content_type,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )
        self.exception_handlers: dict[
            Any, Callable[[Request, Any], Response | Awaitable[Response]]
        ] = {} if exception_handlers is None else dict(exception_handlers)
        self.exception_handlers.setdefault(HTTPException, http_exception_handler)
        self.exception_handlers.setdefault(
            RequestValidationError, request_validation_exception_handler
        )

        # Starlette still has incorrect type specification for the handlers
        self.exception_handlers.setdefault(
            WebSocketRequestValidationError,
            websocket_request_validation_exception_handler,  # type: ignore[arg-type]
        )  # ty: ignore[no-matching-overload]

        self._telemetry: TelemetryConfig = {
            "tracer_provider": None,
            "meter_provider": None,
            "logger_provider": None,
            "tracing": True,
            "metrics": True,
            "logs": True,
            "operation_spans": True,
            "auto_configure": os.getenv("FASTAPI_OTEL_AUTO_CONFIGURE", "").lower()
            == "true",
            "exclude": None,
            **(telemetry if telemetry is not None else {}),
        }
        self._native_telemetry = NativeTelemetry(self._telemetry)

        self.user_middleware: list[Middleware] = (
            [] if middleware is None else list(middleware)
        )
        self.middleware_stack: ASGIApp | None = None
        self._fast_default_mw: (
            tuple[
                ServerErrorMiddleware,
                ExceptionTelemetryMiddleware,
                AppBodyLimitMiddleware,
                ExceptionMiddleware,
                AsyncExitStackMiddleware,
                tuple[dict[Any, Any], dict[Any, Any]],
                Any,
            ]
            | None
        ) = None
        self._fast_user_mw: (
            tuple[
                ServerErrorMiddleware,
                ExceptionTelemetryMiddleware,
                AppBodyLimitMiddleware,
                ASGIApp,
            ]
            | None
        ) = None
        self.setup()

    def build_middleware_stack(self) -> ASGIApp:
        # Duplicate/override from Starlette to add AsyncExitStackMiddleware
        # inside of ExceptionMiddleware, inside of custom user middlewares
        debug = self.debug
        error_handler = None
        exception_handlers: dict[Any, ExceptionHandler] = {}

        for key, value in self.exception_handlers.items():
            if key in (500, Exception):
                error_handler = value
            else:
                exception_handlers[key] = value

        has_user_mw = bool(self.user_middleware)
        use_fast_exc_mw = (
            _CAN_FAST_DEFAULT_MIDDLEWARE
            and has_user_mw
            and Middleware is _DEFAULT_MIDDLEWARE
            and ExceptionMiddleware is _DEFAULT_EXC_MW
            and ExceptionMiddleware.__new__ is object.__new__
            and ExceptionMiddleware.__init__ is _DEFAULT_EXC_MW_INIT
            and ExceptionMiddleware.__call__ is _DEFAULT_EXC_MW_CALL
            and AsyncExitStackMiddleware is _DEFAULT_ASTACK_MW
            and AsyncExitStackMiddleware.__call__ is _DEFAULT_ASTACK_MW_CALL
        )
        inner_exc_cls: type[ExceptionMiddleware] = (
            _FastExceptionMiddleware if use_fast_exc_mw else ExceptionMiddleware
        )

        outer_middleware = [
            Middleware(ServerErrorMiddleware, handler=error_handler, debug=debug),
            Middleware(ExceptionTelemetryMiddleware),
            Middleware(AppBodyLimitMiddleware, max_body_size=self.max_body_size),
        ]
        inner_middleware = [
            Middleware(
                inner_exc_cls,
                handlers=exception_handlers,
                debug=debug,
            ),
            # Add FastAPI-specific AsyncExitStackMiddleware for closing files.
            # Before this was also used for closing dependencies with yield but
            # those now have their own AsyncExitStack, to properly support
            # streaming responses while keeping compatibility with the previous
            # versions (as of writing 0.117.1) that allowed doing
            # except HTTPException inside a dependency with yield.
            # This needs to happen after user middlewares because those create a
            # new contextvars context copy by using a new AnyIO task group.
            # This AsyncExitStack preserves the context for contextvars, not
            # strictly necessary for closing files but it was one of the original
            # intentions.
            # If the AsyncExitStack lived outside of the custom middlewares and
            # contextvars were set, for example in a dependency with 'yield'
            # in that internal contextvars context, the values would not be
            # available in the outer context of the AsyncExitStack.
            # By placing the middleware and the AsyncExitStack here, inside all
            # user middlewares, the same context is used.
            # This is currently not needed, only for closing files, but used to be
            # important when dependencies with yield were closed here.
            Middleware(AsyncExitStackMiddleware),
        ]

        app: ASGIApp = self.router
        for cls, args, kwargs in reversed(inner_middleware):
            app = cls(app, *args, **kwargs)
        if (
            use_fast_exc_mw
            and type(app) is _FastExceptionMiddleware
            and type(app.app) is _DEFAULT_ASTACK_MW
            and app.app.app is self.router
        ):
            app._fast_astack_mw = app.app
            app._fast_router = self.router
        for cls, args, kwargs in reversed(self.user_middleware):
            app = cls(app, *args, **kwargs)
        user_mw_entry: ASGIApp = app
        for cls, args, kwargs in reversed(outer_middleware):
            app = cls(app, *args, **kwargs)

        built_app: Any = app
        if (
            _CAN_FAST_DEFAULT_MIDDLEWARE
            and not has_user_mw
            and self.max_body_size is None
            and ServerErrorMiddleware is _DEFAULT_SERVER_ERROR_MW
            and ExceptionTelemetryMiddleware is _DEFAULT_EXC_TELEMETRY_MW
            and AppBodyLimitMiddleware is _DEFAULT_BODY_LIMIT_MW
            and ExceptionMiddleware is _DEFAULT_EXC_MW
            and AsyncExitStackMiddleware is _DEFAULT_ASTACK_MW
            and type(built_app) is _DEFAULT_SERVER_ERROR_MW
            and type(built_app.app) is _DEFAULT_EXC_TELEMETRY_MW
            and type(built_app.app.app) is _DEFAULT_BODY_LIMIT_MW
            and type(built_app.app.app.app) is _DEFAULT_EXC_MW
            and type(built_app.app.app.app.app) is _DEFAULT_ASTACK_MW
            and built_app.app.app.app.app.app is self.router
        ):
            server_error_mw: ServerErrorMiddleware = built_app
            exc_telem_mw: ExceptionTelemetryMiddleware = built_app.app
            body_limit_mw: AppBodyLimitMiddleware = built_app.app.app
            exc_mw: ExceptionMiddleware = built_app.app.app.app
            astack_mw: AsyncExitStackMiddleware = built_app.app.app.app.app
            self._fast_default_mw = (
                server_error_mw,
                exc_telem_mw,
                body_limit_mw,
                exc_mw,
                astack_mw,
                (exc_mw._exception_handlers, exc_mw._status_handlers),
                self.router,
            )
            self._fast_user_mw = None
        elif (
            _CAN_FAST_DEFAULT_MIDDLEWARE
            and has_user_mw
            and self.max_body_size is None
            and ServerErrorMiddleware is _DEFAULT_SERVER_ERROR_MW
            and ExceptionTelemetryMiddleware is _DEFAULT_EXC_TELEMETRY_MW
            and AppBodyLimitMiddleware is _DEFAULT_BODY_LIMIT_MW
            and type(built_app) is _DEFAULT_SERVER_ERROR_MW
            and type(built_app.app) is _DEFAULT_EXC_TELEMETRY_MW
            and type(built_app.app.app) is _DEFAULT_BODY_LIMIT_MW
            and built_app.app.app.app is user_mw_entry
        ):
            self._fast_default_mw = None
            self._fast_user_mw = (
                built_app,
                built_app.app,
                built_app.app.app,
                user_mw_entry,
            )
        else:
            self._fast_default_mw = None
            self._fast_user_mw = None
        return app

    def openapi(self) -> dict[str, Any]:
        """
        Generate the OpenAPI schema of the application. This is called by FastAPI
        internally.

        The first time it is called it stores the result in the attribute
        `app.openapi_schema`, and next times it is called, it just returns that same
        result. To avoid the cost of generating the schema every time.

        If you need to modify the generated OpenAPI schema, you could modify it.

        Read more in the
        [FastAPI docs for OpenAPI](https://fastapi.tiangolo.com/how-to/extending-openapi/).
        """
        routes_version = (
            self.router._get_routes_version(),
            self.webhooks._get_routes_version(),
        )
        if not self.openapi_schema or self._openapi_routes_version != routes_version:
            get_openapi_fn: Callable[..., dict[str, Any]] = _get_lazy_openapi_attr(
                "get_openapi"
            )
            self.openapi_schema = get_openapi_fn(
                title=self.title,
                version=self.version,
                openapi_version=self.openapi_version,
                summary=self.summary,
                description=self.description,
                terms_of_service=self.terms_of_service,
                contact=self.contact,
                license_info=self.license_info,
                routes=self.routes,
                webhooks=self.webhooks.routes,
                tags=self.openapi_tags,
                servers=self.servers,
                separate_input_output_schemas=self.separate_input_output_schemas,
                external_docs=self.openapi_external_docs,
            )
            self._openapi_routes_version = routes_version
        return self.openapi_schema

    def setup(self) -> None:
        if self.openapi_url:

            async def openapi(req: Request) -> JSONResponse:
                root_path = req.scope.get("root_path", "").rstrip("/")
                schema = self.openapi()
                if root_path and self.root_path_in_servers:
                    server_urls = {s.get("url") for s in schema.get("servers", [])}
                    if root_path not in server_urls:
                        schema = dict(schema)
                        schema["servers"] = [{"url": root_path}] + schema.get(
                            "servers", []
                        )
                return JSONResponse(schema)

            self.add_route(self.openapi_url, openapi, include_in_schema=False)
        if self.openapi_url and self.docs_url:

            async def swagger_ui_html(req: Request) -> HTMLResponse:
                root_path = req.scope.get("root_path", "").rstrip("/")
                openapi_url = root_path + self.openapi_url
                oauth2_redirect_url = self.swagger_ui_oauth2_redirect_url
                if oauth2_redirect_url:
                    oauth2_redirect_url = root_path + oauth2_redirect_url
                get_swagger_ui_html_fn: Callable[..., HTMLResponse] = (
                    _get_lazy_openapi_attr("get_swagger_ui_html")
                )
                return get_swagger_ui_html_fn(
                    openapi_url=openapi_url,
                    title=f"{self.title} - Swagger UI",
                    oauth2_redirect_url=oauth2_redirect_url,
                    init_oauth=self.swagger_ui_init_oauth,
                    swagger_ui_parameters=self.swagger_ui_parameters,
                )

            self.add_route(self.docs_url, swagger_ui_html, include_in_schema=False)

            if self.swagger_ui_oauth2_redirect_url:

                async def swagger_ui_redirect(req: Request) -> HTMLResponse:
                    get_swagger_ui_oauth2_redirect_html_fn: Callable[
                        ..., HTMLResponse
                    ] = _get_lazy_openapi_attr("get_swagger_ui_oauth2_redirect_html")
                    return get_swagger_ui_oauth2_redirect_html_fn()

                self.add_route(
                    self.swagger_ui_oauth2_redirect_url,
                    swagger_ui_redirect,
                    include_in_schema=False,
                )
        if self.openapi_url and self.redoc_url:

            async def redoc_html(req: Request) -> HTMLResponse:
                root_path = req.scope.get("root_path", "").rstrip("/")
                openapi_url = root_path + self.openapi_url
                get_redoc_html_fn: Callable[..., HTMLResponse] = _get_lazy_openapi_attr(
                    "get_redoc_html"
                )
                return get_redoc_html_fn(
                    openapi_url=openapi_url, title=f"{self.title} - ReDoc"
                )

            self.add_route(self.redoc_url, redoc_html, include_in_schema=False)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.root_path:
            scope["root_path"] = self.root_path
        scope_type = scope["type"]
        if scope_type == "lifespan":
            from fastapi.telemetry._runtime import lifespan

            await lifespan(
                config=self._telemetry,
                app=super().__call__,
                scope=scope,
                receive=receive,
                send=send,
            )
            return
        is_http_or_ws = scope_type == "http" or scope_type == "websocket"
        if (
            not is_http_or_ws
            or "fastapi.telemetry" in scope
            or not self._native_telemetry.enabled()
        ):
            if (
                _CAN_FAST_STARLETTE_CALL
                and type(self) is FastAPI
                and Starlette.__call__ is _DEFAULT_STARLETTE_CALL
            ):
                scope["app"] = self
                middleware_stack = self.middleware_stack
                if middleware_stack is None:
                    middleware_stack = self.build_middleware_stack()
                    self.middleware_stack = middleware_stack
                fast_mw = self._fast_default_mw
                if (
                    is_http_or_ws
                    and fast_mw is not None
                    and MAX_BODY_SIZE_SCOPE_KEY not in scope
                ):
                    (
                        server_error_mw,
                        exc_telem_mw,
                        body_limit_mw,
                        exc_mw,
                        astack_mw,
                        exc_handlers_tuple,
                        router,
                    ) = fast_mw
                    if (
                        server_error_mw is middleware_stack
                        and router is self.router
                        and server_error_mw.app is exc_telem_mw
                        and exc_telem_mw.app is body_limit_mw
                        and body_limit_mw.app is exc_mw
                        and exc_mw.app is astack_mw
                        and astack_mw.app is router
                        and exc_mw._exception_handlers is exc_handlers_tuple[0]
                        and exc_mw._status_handlers is exc_handlers_tuple[1]
                        and _DEFAULT_SERVER_ERROR_MW.__call__
                        is _DEFAULT_SERVER_ERROR_MW_CALL
                        and _DEFAULT_EXC_TELEMETRY_MW.__call__
                        is _DEFAULT_EXC_TELEMETRY_MW_CALL
                        and _DEFAULT_BODY_LIMIT_MW.__call__
                        is _DEFAULT_BODY_LIMIT_MW_CALL
                        and _DEFAULT_EXC_MW.__call__ is _DEFAULT_EXC_MW_CALL
                        and _DEFAULT_ASTACK_MW.__call__ is _DEFAULT_ASTACK_MW_CALL
                        and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                        is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                        and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                        is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                    ):
                        try:
                            can_fast_ns = (
                                _STARLETTE_EXC_MW_NS["wrap_app_handling_exceptions"]
                                is _DEFAULT_WRAP_APP_HANDLING_EXCEPTIONS
                                and _ASTACK_MW_NS["AsyncExitStack"]
                                is _DEFAULT_ASYNC_EXIT_STACK
                                and (
                                    _STARLETTE_EXC_MW_NS["Request"]
                                    is _DEFAULT_STARLETTE_REQUEST
                                    if scope_type == "http"
                                    else _STARLETTE_EXC_MW_NS["WebSocket"]
                                    is _DEFAULT_STARLETTE_WEBSOCKET
                                )
                            )
                        except KeyError:
                            can_fast_ns = False
                        if can_fast_ns:
                            scope["starlette.exception_handlers"] = exc_handlers_tuple
                            context_name = astack_mw.context_name
                            target: Any = None
                            if (
                                scope_type == "http"
                                and _CAN_FAST_ROUTER_CALL
                                and type(router) is routing.APIRouter
                                and routing.APIRouter.__call__ is _DEFAULT_ROUTER_CALL
                                and routing.APIRouter.app is _DEFAULT_API_ROUTER_APP
                                and "app" not in router.__dict__
                                and type(router_mw_stack := router.middleware_stack)
                                is types.MethodType
                                and router_mw_stack.__func__ is _DEFAULT_API_ROUTER_APP
                                and router_mw_stack.__self__ is router
                            ):
                                try:
                                    direct_app = router._resolve_direct_http(scope)
                                except Exception as exc:
                                    await _handle_default_middleware_exception(
                                        exc,
                                        scope=scope,
                                        scope_type=scope_type,
                                        receive=receive,
                                        send=send,
                                        sender=_StartedSend(send),
                                        exc_handlers=exc_handlers_tuple[0],
                                        status_handlers=exc_handlers_tuple[1],
                                        server_error_mw=server_error_mw,
                                    )
                                    return
                                if direct_app is not None:
                                    if (
                                        type(direct_app) is types.MethodType
                                        and direct_app.__func__
                                        is _FUSED_API_ROUTE_APP_CALL
                                        and type(fused_app := direct_app.__self__)
                                        is _FUSED_API_ROUTE_APP
                                        and context_name == "fastapi_middleware_astack"
                                        and _DEFAULT_ASYNC_EXIT_STACK.__new__
                                        is object.__new__
                                        and _DEFAULT_ASYNC_EXIT_STACK.__init__
                                        is _DEFAULT_ASYNC_EXIT_STACK_INIT
                                    ):
                                        started_box = [False]
                                        trusted_direct = (
                                            type(scope) is dict
                                            and "fastapi.telemetry" not in scope
                                        )
                                        direct_exc_tuple = (
                                            exc_handlers_tuple
                                            if trusted_direct
                                            else None
                                        )
                                        try:
                                            if fused_app.is_streaming_endpoint:
                                                await fused_app._call_streaming_from_fastapi(
                                                    scope,
                                                    receive,
                                                    send,
                                                    True,
                                                    context_name,
                                                    started_box,
                                                    trusted_direct,
                                                    direct_exc_tuple,
                                                )
                                            else:
                                                await fused_app._call_from_fastapi(
                                                    scope,
                                                    receive,
                                                    send,
                                                    True,
                                                    context_name,
                                                    started_box,
                                                    trusted_direct,
                                                    direct_exc_tuple,
                                                )
                                        except Exception as exc:
                                            exc_sender = _StartedSend(send)
                                            exc_sender.started = started_box[0]
                                            await _handle_default_middleware_exception(
                                                exc,
                                                scope=scope,
                                                scope_type=scope_type,
                                                receive=receive,
                                                send=send,
                                                sender=exc_sender,
                                                exc_handlers=exc_handlers_tuple[0],
                                                status_handlers=exc_handlers_tuple[1],
                                                server_error_mw=server_error_mw,
                                            )
                                        return
                                    target = direct_app
                                elif (
                                    context_name == "fastapi_middleware_astack"
                                    and _ROUTING_NS.get("get_route_path")
                                    is _DEFAULT_GET_ROUTE_PATH
                                    and _DEFAULT_ASYNC_EXIT_STACK.__new__
                                    is object.__new__
                                    and _DEFAULT_ASYNC_EXIT_STACK.__init__
                                    is _DEFAULT_ASYNC_EXIT_STACK_INIT
                                ):
                                    started_box = [False]
                                    trusted_direct = (
                                        type(scope) is dict
                                        and "fastapi.telemetry" not in scope
                                    )
                                    direct_exc_tuple = (
                                        exc_handlers_tuple if trusted_direct else None
                                    )
                                    try:
                                        await router._app_after_direct_miss(
                                            scope,
                                            receive,
                                            send,
                                            True,
                                            context_name,
                                            started_box,
                                            trusted_direct,
                                            direct_exc_tuple,
                                        )
                                    except Exception as exc:
                                        exc_sender = _StartedSend(send)
                                        exc_sender.started = started_box[0]
                                        await _handle_default_middleware_exception(
                                            exc,
                                            scope=scope,
                                            scope_type=scope_type,
                                            receive=receive,
                                            send=send,
                                            sender=exc_sender,
                                            exc_handlers=exc_handlers_tuple[0],
                                            status_handlers=exc_handlers_tuple[1],
                                            server_error_mw=server_error_mw,
                                        )
                                    return
                                else:
                                    target = router._app_after_direct_miss
                            elif (
                                scope_type == "websocket"
                                and _CAN_FAST_ROUTER_CALL
                                and type(router) is routing.APIRouter
                                and routing.APIRouter.__call__ is _DEFAULT_ROUTER_CALL
                                and routing.APIRouter.app is _DEFAULT_API_ROUTER_APP
                                and "app" not in router.__dict__
                                and type(router_mw_stack := router.middleware_stack)
                                is types.MethodType
                                and router_mw_stack.__func__ is _DEFAULT_API_ROUTER_APP
                                and router_mw_stack.__self__ is router
                            ):
                                try:
                                    direct_app = router._resolve_direct_ws(scope)
                                except Exception as exc:
                                    await _handle_default_middleware_exception(
                                        exc,
                                        scope=scope,
                                        scope_type=scope_type,
                                        receive=receive,
                                        send=send,
                                        sender=_StartedSend(send),
                                        exc_handlers=exc_handlers_tuple[0],
                                        status_handlers=exc_handlers_tuple[1],
                                        server_error_mw=server_error_mw,
                                    )
                                    return
                                if direct_app is not None:
                                    if (
                                        type(direct_app) is types.MethodType
                                        and direct_app.__func__
                                        is _FUSED_API_WS_APP_CALL
                                        and type(fused_app := direct_app.__self__)
                                        is _FUSED_API_WS_APP
                                        and context_name == "fastapi_middleware_astack"
                                        and _DEFAULT_ASYNC_EXIT_STACK.__new__
                                        is object.__new__
                                        and _DEFAULT_ASYNC_EXIT_STACK.__init__
                                        is _DEFAULT_ASYNC_EXIT_STACK_INIT
                                    ):
                                        started_box = [False]
                                        trusted_direct = (
                                            type(scope) is dict
                                            and "fastapi.telemetry" not in scope
                                        )
                                        direct_exc_tuple = (
                                            exc_handlers_tuple
                                            if trusted_direct
                                            else None
                                        )
                                        try:
                                            await fused_app._call_from_fastapi(
                                                scope,
                                                receive,
                                                send,
                                                True,
                                                context_name,
                                                started_box,
                                                trusted_direct,
                                                direct_exc_tuple,
                                            )
                                        except Exception as exc:
                                            exc_sender = _StartedSend(send)
                                            exc_sender.started = started_box[0]
                                            await _handle_default_middleware_exception(
                                                exc,
                                                scope=scope,
                                                scope_type=scope_type,
                                                receive=receive,
                                                send=send,
                                                sender=exc_sender,
                                                exc_handlers=exc_handlers_tuple[0],
                                                status_handlers=exc_handlers_tuple[1],
                                                server_error_mw=server_error_mw,
                                            )
                                        return
                                    target = direct_app
                                else:
                                    target = router._app_after_direct_miss
                            sender = _StartedSend(send)
                            if target is None:
                                target = (
                                    router.middleware_stack
                                    if (
                                        _CAN_FAST_ROUTER_CALL
                                        and type(router) is routing.APIRouter
                                        and routing.APIRouter.__call__
                                        is _DEFAULT_ROUTER_CALL
                                    )
                                    else router
                                )
                            try:
                                previous_stack = scope.get(
                                    context_name, _ASTACK_MISSING
                                )
                                try:
                                    stack = _DEFAULT_ASYNC_EXIT_STACK()
                                    scope[context_name] = stack
                                    try:
                                        await target(scope, receive, sender)
                                    except BaseException as inner_exc:
                                        try:
                                            has_callbacks = bool(
                                                stack.__dict__["_exit_callbacks"]
                                            )
                                        except KeyError:
                                            has_callbacks = True
                                        if has_callbacks:
                                            if not await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                stack,
                                                type(inner_exc),
                                                inner_exc,
                                                inner_exc.__traceback__,
                                            ):
                                                raise
                                        else:
                                            raise
                                    else:
                                        try:
                                            has_callbacks = bool(
                                                stack.__dict__["_exit_callbacks"]
                                            )
                                        except KeyError:
                                            has_callbacks = True
                                        if has_callbacks:
                                            await _DEFAULT_ASYNC_EXIT_STACK_AEXIT(
                                                stack, None, None, None
                                            )
                                finally:
                                    if previous_stack is _ASTACK_MISSING:
                                        scope.pop(context_name, None)
                                    else:
                                        scope[context_name] = previous_stack
                            except Exception as exc:
                                await _handle_default_middleware_exception(
                                    exc,
                                    scope=scope,
                                    scope_type=scope_type,
                                    receive=receive,
                                    send=send,
                                    sender=sender,
                                    exc_handlers=exc_handlers_tuple[0],
                                    status_handlers=exc_handlers_tuple[1],
                                    server_error_mw=server_error_mw,
                                )
                            return
                elif (
                    is_http_or_ws
                    and (fast_user_mw := self._fast_user_mw) is not None
                    and MAX_BODY_SIZE_SCOPE_KEY not in scope
                ):
                    (
                        server_error_mw,
                        exc_telem_mw,
                        body_limit_mw,
                        target,
                    ) = fast_user_mw
                    if (
                        server_error_mw is middleware_stack
                        and server_error_mw.app is exc_telem_mw
                        and exc_telem_mw.app is body_limit_mw
                        and body_limit_mw.app is target
                        and _DEFAULT_SERVER_ERROR_MW.__call__
                        is _DEFAULT_SERVER_ERROR_MW_CALL
                        and _DEFAULT_EXC_TELEMETRY_MW.__call__
                        is _DEFAULT_EXC_TELEMETRY_MW_CALL
                        and _DEFAULT_BODY_LIMIT_MW.__call__
                        is _DEFAULT_BODY_LIMIT_MW_CALL
                    ):
                        if scope_type == "http":
                            if _CAN_MARK_COROUTINE_CALLABLE:
                                sender = _StartedSend(send)
                                try:
                                    await target(scope, receive, sender)
                                except Exception as exc:
                                    await _handle_server_error_exception(
                                        exc,
                                        scope=scope,
                                        scope_type=scope_type,
                                        receive=receive,
                                        send=send,
                                        started=sender.started,
                                        server_error_mw=server_error_mw,
                                    )
                            else:
                                await _call_user_mw_with_coro_send(
                                    target, scope, receive, send, server_error_mw
                                )
                        else:
                            try:
                                await target(scope, receive, send)
                            except Exception as exc:
                                _telemetry_asgi._exception(scope=scope, exc=exc)
                                raise
                        return
                await middleware_stack(scope, receive, send)
                return
            await super().__call__(scope, receive, send)
            return
        if self.middleware_stack is None:
            self.middleware_stack = self.build_middleware_stack()
        scope["app"] = self
        await self._native_telemetry(
            app=super().__call__,
            scope=scope,
            receive=receive,
            send=send,
            legacy_otel=_legacy_otel(self.middleware_stack),
        )

    def add_api_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        *,
        response_model: Any = Default(None),
        status_code: int | None = None,
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[Depends] | None = None,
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
        response_class: type[Response] | DefaultPlaceholder = Default(JSONResponse),
        name: str | None = None,
        openapi_extra: dict[str, Any] | None = None,
        generate_unique_id_function: Callable[[routing.APIRoute], str] = Default(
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
    ) -> None:
        self.router.add_api_route(
            path,
            endpoint=endpoint,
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
            openapi_extra=openapi_extra,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
        )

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
        from fastapi import FastAPI

        app = FastAPI()
        app.frontend("/", directory="dist")
        ```
        """
        check_dir = routing._resolve_frontend_check_dir(
            directory=directory, check_dir=check_dir
        )
        self.router.frontend(
            path,
            directory=directory,
            fallback=fallback,
            check_dir=check_dir,
        )

    def api_route(
        self,
        path: str,
        *,
        response_model: Any = Default(None),
        status_code: int | None = None,
        tags: list[str | Enum] | None = None,
        dependencies: Sequence[Depends] | None = None,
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
        openapi_extra: dict[str, Any] | None = None,
        generate_unique_id_function: Callable[[routing.APIRoute], str] = Default(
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
            self.router.add_api_route(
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
        dependencies: Sequence[Depends] | None = None,
    ) -> None:
        self.router.add_api_websocket_route(
            path,
            endpoint,
            name=name,
            dependencies=dependencies,
        )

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
            Sequence[Depends] | None,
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

        ```python
        from fastapi import FastAPI, WebSocket

        app = FastAPI()

        @app.websocket("/ws")
        async def websocket_endpoint(websocket: WebSocket):
            await websocket.accept()
            while True:
                data = await websocket.receive_text()
                await websocket.send_text(f"Message text was: {data}")
        ```
        """

        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_api_websocket_route(
                path,
                func,
                name=name,
                dependencies=dependencies,
            )
            return func

        return decorator

    def include_router(
        self,
        router: Annotated[routing.APIRouter, Doc("The `APIRouter` to include.")],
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
            Sequence[Depends] | None,
            Doc(
                """
                A list of dependencies (using `Depends()`) to be applied to all the
                *path operations* in this router.

                Read more about it in the
                [FastAPI docs for Bigger Applications - Multiple Files](https://fastapi.tiangolo.com/tutorial/bigger-applications/#include-an-apirouter-with-a-custom-prefix-tags-responses-and-dependencies).

                **Example**

                ```python
                from fastapi import Depends, FastAPI

                from .dependencies import get_token_header
                from .internal import admin

                app = FastAPI()

                app.include_router(
                    admin.router,
                    dependencies=[Depends(get_token_header)],
                )
                ```
                """
            ),
        ] = None,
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
        deprecated: Annotated[
            bool | None,
            Doc(
                """
                Mark all the *path operations* in this router as deprecated.

                It will be added to the generated OpenAPI (e.g. visible at `/docs`).

                **Example**

                ```python
                from fastapi import FastAPI

                from .internal import old_api

                app = FastAPI()

                app.include_router(
                    old_api.router,
                    deprecated=True,
                )
                ```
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

                **Example**

                ```python
                from fastapi import FastAPI

                from .internal import old_api

                app = FastAPI()

                app.include_router(
                    old_api.router,
                    include_in_schema=False,
                )
                ```
                """
            ),
        ] = True,
        default_response_class: Annotated[
            type[Response],
            Doc(
                """
                Default response class to be used for the *path operations* in this
                router.

                Read more in the
                [FastAPI docs for Custom Response - HTML, Stream, File, others](https://fastapi.tiangolo.com/advanced/custom-response/#default-response-class).

                **Example**

                ```python
                from fastapi import FastAPI
                from fastapi.responses import ORJSONResponse

                from .internal import old_api

                app = FastAPI()

                app.include_router(
                    old_api.router,
                    default_response_class=ORJSONResponse,
                )
                ```
                """
            ),
        ] = Default(JSONResponse),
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
        generate_unique_id_function: Annotated[
            Callable[[routing.APIRoute], str],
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
        Include an `APIRouter` in the same app.

        Read more about it in the
        [FastAPI docs for Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/).

        ## Example

        ```python
        from fastapi import FastAPI

        from .users import users_router

        app = FastAPI()

        app.include_router(users_router)
        ```
        """
        self.router.include_router(
            router,
            prefix=prefix,
            tags=tags,
            dependencies=dependencies,
            responses=responses,
            deprecated=deprecated,
            include_in_schema=include_in_schema,
            default_response_class=default_response_class,
            callbacks=callbacks,
            generate_unique_id_function=generate_unique_id_function,
            max_body_size=max_body_size,
            form_limits=form_limits,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI

        app = FastAPI()

        @app.get("/items/")
        def read_items():
            return [{"name": "Empanada"}, {"name": "Arepa"}]
        ```
        """
        return self.router.get(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()

        @app.put("/items/{item_id}")
        def replace_item(item_id: str, item: Item):
            return {"message": "Item replaced", "id": item_id}
        ```
        """
        return self.router.put(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()

        @app.post("/items/")
        def create_item(item: Item):
            return {"message": "Item created"}
        ```
        """
        return self.router.post(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI

        app = FastAPI()

        @app.delete("/items/{item_id}")
        def delete_item(item_id: str):
            return {"message": "Item deleted"}
        ```
        """
        return self.router.delete(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI

        app = FastAPI()

        @app.options("/items/")
        def get_item_options():
            return {"additions": ["Aji", "Guacamole"]}
        ```
        """
        return self.router.options(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI, Response

        app = FastAPI()

        @app.head("/items/", status_code=204)
        def get_items_headers(response: Response):
            response.headers["X-Cat-Dog"] = "Alone in the world"
        ```
        """
        return self.router.head(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI
        from pydantic import BaseModel

        class Item(BaseModel):
            name: str
            description: str | None = None

        app = FastAPI()

        @app.patch("/items/")
        def update_item(item: Item):
            return {"message": "Item updated in place"}
        ```
        """
        return self.router.patch(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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
            Sequence[Depends] | None,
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
            Callable[[routing.APIRoute], str],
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
        from fastapi import FastAPI

        app = FastAPI()

        @app.trace("/items/{item_id}")
        def trace_item(item_id: str):
            return None
        ```
        """
        return self.router.trace(
            path,
            response_model=response_model,
            status_code=status_code,
            tags=tags,
            dependencies=dependencies,
            summary=summary,
            description=description,
            response_description=response_description,
            responses=responses,
            deprecated=deprecated,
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

    def websocket_route(
        self, path: str, name: str | None = None
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.router.add_websocket_route(path, func, name=name)
            return func

        return decorator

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
        Add an event handler for the application.

        `on_event` is deprecated, use `lifespan` event handlers instead.

        Read more about it in the
        [FastAPI docs for Lifespan Events](https://fastapi.tiangolo.com/advanced/events/#alternative-events-deprecated).
        """
        return self.router.on_event(event_type)  # ty: ignore[deprecated]

    def middleware(
        self,
        middleware_type: Annotated[
            str,
            Doc(
                """
                The type of middleware. Currently only supports `http`.
                """
            ),
        ],
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add a middleware to the application.

        Read more about it in the
        [FastAPI docs for Middleware](https://fastapi.tiangolo.com/tutorial/middleware/).

        ## Example

        ```python
        import time
        from typing import Awaitable, Callable

        from fastapi import FastAPI, Request, Response

        app = FastAPI()


        @app.middleware("http")
        async def add_process_time_header(
            request: Request, call_next: Callable[[Request], Awaitable[Response]]
        ) -> Response:
            start_time = time.time()
            response = await call_next(request)
            process_time = time.time() - start_time
            response.headers["X-Process-Time"] = str(process_time)
            return response
        ```
        """

        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_middleware(BaseHTTPMiddleware, dispatch=func)
            return func

        return decorator

    def exception_handler(
        self,
        exc_class_or_status_code: Annotated[
            int | type[Exception],
            Doc(
                """
                The Exception class this would handle, or a status code.
                """
            ),
        ],
    ) -> Callable[[DecoratedCallable], DecoratedCallable]:
        """
        Add an exception handler to the app.

        Read more about it in the
        [FastAPI docs for Handling Errors](https://fastapi.tiangolo.com/tutorial/handling-errors/).

        ## Example

        ```python
        from fastapi import FastAPI, Request
        from fastapi.responses import JSONResponse


        class UnicornException(Exception):
            def __init__(self, name: str):
                self.name = name


        app = FastAPI()


        @app.exception_handler(UnicornException)
        async def unicorn_exception_handler(request: Request, exc: UnicornException):
            return JSONResponse(
                status_code=418,
                content={"message": f"Oops! {exc.name} did something. There goes a rainbow..."},
            )
        ```
        """

        def decorator(func: DecoratedCallable) -> DecoratedCallable:
            self.add_exception_handler(exc_class_or_status_code, func)
            return func

        return decorator
