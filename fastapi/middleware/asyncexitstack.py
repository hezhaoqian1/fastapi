import types
from collections import deque
from contextlib import AsyncExitStack
from typing import Any

from starlette.types import ASGIApp, Receive, Scope, Send

_MISSING = object()
_DEFAULT_ASYNC_EXIT_STACK = AsyncExitStack
_DEFAULT_ASYNC_EXIT_STACK_AENTER: Any = AsyncExitStack.__aenter__
_DEFAULT_ASYNC_EXIT_STACK_AEXIT: Any = AsyncExitStack.__aexit__
_CAN_FAST_EXIT_EMPTY_ASTACK: bool = (
    AsyncExitStack.__module__ == "contextlib"
    and isinstance(_DEFAULT_ASYNC_EXIT_STACK_AENTER, types.FunctionType)
    and _DEFAULT_ASYNC_EXIT_STACK_AENTER.__module__ == "contextlib"
    and _DEFAULT_ASYNC_EXIT_STACK_AENTER.__qualname__ == "AsyncExitStack.__aenter__"
    and not hasattr(_DEFAULT_ASYNC_EXIT_STACK_AENTER, "__wrapped__")
    and isinstance(_DEFAULT_ASYNC_EXIT_STACK_AEXIT, types.FunctionType)
    and _DEFAULT_ASYNC_EXIT_STACK_AEXIT.__module__ == "contextlib"
    and _DEFAULT_ASYNC_EXIT_STACK_AEXIT.__qualname__ == "AsyncExitStack.__aexit__"
    and not hasattr(_DEFAULT_ASYNC_EXIT_STACK_AEXIT, "__wrapped__")
    and isinstance(AsyncExitStack().__dict__.get("_exit_callbacks"), deque)
)


# Used mainly to close files after the request is done, dependencies are closed
# in their own AsyncExitStack
class AsyncExitStackMiddleware:
    def __init__(
        self, app: ASGIApp, context_name: str = "fastapi_middleware_astack"
    ) -> None:
        self.app = app
        self.context_name = context_name

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        previous_stack = scope.get(self.context_name, _MISSING)
        try:
            if (
                _CAN_FAST_EXIT_EMPTY_ASTACK
                and AsyncExitStack is _DEFAULT_ASYNC_EXIT_STACK
                and _DEFAULT_ASYNC_EXIT_STACK.__aenter__
                is _DEFAULT_ASYNC_EXIT_STACK_AENTER
                and _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                is _DEFAULT_ASYNC_EXIT_STACK_AEXIT
            ):
                stack = _DEFAULT_ASYNC_EXIT_STACK()
                scope[self.context_name] = stack
                try:
                    await self.app(scope, receive, send)
                except BaseException as exc:
                    stack_dict = stack.__dict__
                    try:
                        needs_aexit = (
                            bool(stack_dict["_exit_callbacks"])
                            or "__aexit__" in stack_dict
                            or _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                            is not _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                        )
                    except KeyError:
                        needs_aexit = True
                    if needs_aexit:
                        if not await stack.__aexit__(type(exc), exc, exc.__traceback__):
                            raise
                    else:
                        raise
                else:
                    stack_dict = stack.__dict__
                    try:
                        needs_aexit = (
                            bool(stack_dict["_exit_callbacks"])
                            or "__aexit__" in stack_dict
                            or _DEFAULT_ASYNC_EXIT_STACK.__aexit__
                            is not _DEFAULT_ASYNC_EXIT_STACK_AEXIT
                        )
                    except KeyError:
                        needs_aexit = True
                    if needs_aexit:
                        await stack.__aexit__(None, None, None)
            else:
                async with AsyncExitStack() as stack:
                    scope[self.context_name] = stack
                    await self.app(scope, receive, send)
        finally:
            if previous_stack is _MISSING:
                scope.pop(self.context_name, None)
            else:
                scope[self.context_name] = previous_stack
