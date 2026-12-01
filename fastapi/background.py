import inspect
import types
from collections.abc import Callable
from typing import Annotated, Any

from annotated_doc import Doc
from fastapi.telemetry import _api as _telemetry_api
from fastapi.telemetry._api import _operation
from starlette import _utils as _starlette_utils_mod
from starlette import background as _starlette_bg_mod
from starlette.background import BackgroundTask as _StarletteBackgroundTask
from starlette.background import BackgroundTasks as StarletteBackgroundTasks
from starlette.concurrency import (
    run_in_threadpool as _DEFAULT_STARLETTE_RUN_IN_THREADPOOL,
)
from typing_extensions import ParamSpec

P = ParamSpec("P")

_DEFAULT_STARLETTE_BG_TASKS = StarletteBackgroundTasks
_DEFAULT_STARLETTE_BG_TASKS_INIT: Any = StarletteBackgroundTasks.__init__
_DEFAULT_STARLETTE_BG_TASKS_ADD_TASK: Any = StarletteBackgroundTasks.add_task
_DEFAULT_STARLETTE_BG_TASK = _StarletteBackgroundTask
_DEFAULT_STARLETTE_BG_TASK_INIT: Any = _StarletteBackgroundTask.__init__
_DEFAULT_STARLETTE_BG_TASK_CALL: Any = _StarletteBackgroundTask.__call__
_STARLETTE_BG_NS: dict[str, Any] = _starlette_bg_mod.__dict__
_STARLETTE_UTILS_NS: dict[str, Any] = _starlette_utils_mod.__dict__
_DEFAULT_STARLETTE_IS_ASYNC_CALLABLE: Any = _STARLETTE_BG_NS.get("is_async_callable")
_DEFAULT_INSPECT_ISCOROUTINEFUNCTION: Any = inspect.iscoroutinefunction

_CAN_FAST_BG_TASK: bool = (
    _DEFAULT_STARLETTE_BG_TASKS.__new__ is object.__new__
    and _DEFAULT_STARLETTE_BG_TASK.__new__ is object.__new__
    and isinstance(_DEFAULT_STARLETTE_BG_TASKS_INIT, types.FunctionType)
    and _DEFAULT_STARLETTE_BG_TASKS_INIT.__module__ == "starlette.background"
    and _DEFAULT_STARLETTE_BG_TASKS_INIT.__qualname__ == "BackgroundTasks.__init__"
    and not hasattr(_DEFAULT_STARLETTE_BG_TASKS_INIT, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_BG_TASKS_ADD_TASK, types.FunctionType)
    and _DEFAULT_STARLETTE_BG_TASKS_ADD_TASK.__module__ == "starlette.background"
    and _DEFAULT_STARLETTE_BG_TASKS_ADD_TASK.__qualname__ == "BackgroundTasks.add_task"
    and not hasattr(_DEFAULT_STARLETTE_BG_TASKS_ADD_TASK, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_BG_TASK_INIT, types.FunctionType)
    and _DEFAULT_STARLETTE_BG_TASK_INIT.__module__ == "starlette.background"
    and _DEFAULT_STARLETTE_BG_TASK_INIT.__qualname__ == "BackgroundTask.__init__"
    and not hasattr(_DEFAULT_STARLETTE_BG_TASK_INIT, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_BG_TASK_CALL, types.FunctionType)
    and _DEFAULT_STARLETTE_BG_TASK_CALL.__module__ == "starlette.background"
    and _DEFAULT_STARLETTE_BG_TASK_CALL.__qualname__ == "BackgroundTask.__call__"
    and not hasattr(_DEFAULT_STARLETTE_BG_TASK_CALL, "__wrapped__")
    and isinstance(_DEFAULT_STARLETTE_IS_ASYNC_CALLABLE, types.FunctionType)
    and _DEFAULT_STARLETTE_IS_ASYNC_CALLABLE.__module__ == "starlette._utils"
    and _DEFAULT_STARLETTE_IS_ASYNC_CALLABLE.__qualname__ == "is_async_callable"
    and not hasattr(_DEFAULT_STARLETTE_IS_ASYNC_CALLABLE, "__wrapped__")
    and callable(_DEFAULT_STARLETTE_RUN_IN_THREADPOOL)
    and _STARLETTE_BG_NS.get("BackgroundTask") is _DEFAULT_STARLETTE_BG_TASK
    and _STARLETTE_BG_NS.get("is_async_callable")
    is _DEFAULT_STARLETTE_IS_ASYNC_CALLABLE
    and _STARLETTE_UTILS_NS.get("iscoroutinefunction")
    is _DEFAULT_INSPECT_ISCOROUTINEFUNCTION
)


class BackgroundTasks(StarletteBackgroundTasks):
    """
    A collection of background tasks that will be called after a response has been
    sent to the client.

    Read more about it in the
    [FastAPI docs for Background Tasks](https://fastapi.tiangolo.com/tutorial/background-tasks/).

    ## Example

    ```python
    from fastapi import BackgroundTasks, FastAPI

    app = FastAPI()


    def write_notification(email: str, message=""):
        with open("log.txt", mode="w") as email_file:
            content = f"notification for {email}: {message}"
            email_file.write(content)


    @app.post("/send-notification/{email}")
    async def send_notification(email: str, background_tasks: BackgroundTasks):
        background_tasks.add_task(write_notification, email, message="some notification")
        return {"message": "Notification sent in the background"}
    ```
    """

    def add_task(
        self,
        func: Annotated[
            Callable[P, Any],
            Doc(
                """
                The function to call after the response is sent.

                It can be a regular `def` function or an `async def` function.
                """
            ),
        ],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """
        Add a function to be called in the background after the response is sent.

        Read more about it in the
        [FastAPI docs for Background Tasks](https://fastapi.tiangolo.com/tutorial/background-tasks/).
        """
        if (
            _CAN_FAST_BG_TASK
            and type(self) is _DEFAULT_FASTAPI_BG_TASKS
            and _DEFAULT_STARLETTE_BG_TASKS.add_task
            is _DEFAULT_STARLETTE_BG_TASKS_ADD_TASK
            and _DEFAULT_STARLETTE_BG_TASK.__new__ is object.__new__
            and _DEFAULT_STARLETTE_BG_TASK.__init__ is _DEFAULT_STARLETTE_BG_TASK_INIT
            and _STARLETTE_BG_NS.get("BackgroundTask") is _DEFAULT_STARLETTE_BG_TASK
            and _STARLETTE_BG_NS.get("is_async_callable")
            is _DEFAULT_STARLETTE_IS_ASYNC_CALLABLE
            and _STARLETTE_UTILS_NS.get("iscoroutinefunction")
            is _DEFAULT_INSPECT_ISCOROUTINEFUNCTION
            and "tasks" not in _DEFAULT_FASTAPI_BG_TASKS.__dict__
            and "tasks" not in _DEFAULT_STARLETTE_BG_TASKS.__dict__
            and "tasks" not in _DEFAULT_STARLETTE_BG_TASK.__dict__
            and type(tasks := self.__dict__.get("tasks")) is list
        ):
            func_any: Any = func
            func_type = type(func_any)
            fn_target: types.FunctionType | None = None
            if func_type is types.FunctionType:
                fn_target = func_any
            elif (
                func_type is types.MethodType
                and type(bound_fn := func_any.__func__) is types.FunctionType
            ):
                fn_target = bound_fn
            if fn_target is not None:
                is_async_fn: bool | None
                if fn_target.__code__.co_flags & 0x80:
                    is_async_fn = True
                else:
                    fn_dict = fn_target.__dict__
                    is_async_fn = (
                        False
                        if (
                            not fn_dict
                            or (
                                "_is_coroutine_marker" not in fn_dict
                                and "__call__" not in fn_dict
                            )
                        )
                        else None
                    )
                if is_async_fn is not None:
                    task: Any = _DEFAULT_STARLETTE_BG_TASK.__new__(
                        _DEFAULT_STARLETTE_BG_TASK
                    )
                    task.func = func_any
                    task.args = args
                    task.kwargs = kwargs
                    task.is_async = is_async_fn
                    tasks.append(task)
                    return
        return super().add_task(func, *args, **kwargs)

    async def __call__(self) -> None:
        fast_bt_cls = _DEFAULT_STARLETTE_BG_TASK
        fast_bt_call = _DEFAULT_STARLETTE_BG_TASK_CALL
        fast_rit = _DEFAULT_STARLETTE_RUN_IN_THREADPOOL
        bg_ns = _STARLETTE_BG_NS
        for task in self.tasks:
            if _telemetry_api._active_telemetry_count:
                with _operation(name="background_task", function=task.func):
                    await task()
            elif (
                _CAN_FAST_BG_TASK
                and type(task) is fast_bt_cls
                and fast_bt_cls.__call__ is fast_bt_call
                and "__call__" not in task.__dict__
            ):
                task_any: Any = task
                if task_any.is_async:
                    task_func = task_any.func
                    task_args = task_any.args
                    task_kwargs = task_any.kwargs
                    if type(task_kwargs) is dict and not task_kwargs:
                        await task_func(*task_args)
                    else:
                        await task_func(*task_args, **task_kwargs)
                elif bg_ns.get("run_in_threadpool") is fast_rit:
                    await fast_rit(task_any.func, *task_any.args, **task_any.kwargs)
                else:
                    await task()
            else:
                await task()


_DEFAULT_FASTAPI_BG_TASKS = BackgroundTasks
_DEFAULT_FASTAPI_BG_TASKS_INIT: Any = BackgroundTasks.__init__
_DEFAULT_FASTAPI_BG_TASKS_CALL: Any = BackgroundTasks.__call__
