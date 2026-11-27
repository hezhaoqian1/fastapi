from typing import Any, overload

from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError, WebSocketRequestValidationError
from fastapi.utils import is_body_allowed_for_status_code
from fastapi.websockets import WebSocket, WebSocketState
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.status import WS_1008_POLICY_VIOLATION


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
    return JSONResponse(
        status_code=422,
        content={"detail": jsonable_encoder(exc.errors())},
    )


async def websocket_request_validation_exception_handler(
    websocket: WebSocket, exc: WebSocketRequestValidationError
) -> None:
    await websocket.close(
        code=WS_1008_POLICY_VIOLATION, reason=jsonable_encoder(exc.errors())
    )
