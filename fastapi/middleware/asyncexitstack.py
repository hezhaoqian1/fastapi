from contextlib import AsyncExitStack

from starlette.types import ASGIApp, Receive, Scope, Send

_MISSING = object()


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
            async with AsyncExitStack() as stack:
                scope[self.context_name] = stack
                await self.app(scope, receive, send)
        finally:
            if previous_stack is _MISSING:
                scope.pop(self.context_name, None)
            else:
                scope[self.context_name] = previous_stack
