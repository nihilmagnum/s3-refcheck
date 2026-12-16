import asyncio
from collections.abc import Callable
from contextvars import copy_context
from threading import Event
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


class Worker:
    def __init__(self) -> None:
        self._stop = Event()

    def check_cancelled(self) -> None:
        if self._stop.is_set():
            raise asyncio.CancelledError

    async def run(self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T:
        def execute() -> T:
            self.check_cancelled()
            return fn(*args, **kwargs)

        work = asyncio.get_running_loop().run_in_executor(None, copy_context().run, execute)
        # Отмена задачи не останавливает поток. До его выхода нельзя закрывать ресурсы сверки.
        cancellation = None
        while not work.done():
            try:
                await asyncio.wait([work])
            except asyncio.CancelledError as error:
                self._stop.set()
                cancellation = error
        if cancellation is not None:
            raise cancellation from work.exception()
        return work.result()
