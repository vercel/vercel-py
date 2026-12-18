"""Context managers that also decorate ``def`` and ``async def`` functions."""

from __future__ import annotations

import contextlib
import functools
import inspect
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar, cast

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from types import TracebackType

_T = TypeVar("_T")
_P = ParamSpec("_P")
_F = TypeVar("_F", bound="Callable[..., Any]")


class Scope(Generic[_T]):
    """A ``with`` block that can also wrap a function, sync or async.

    :func:`contextlib.contextmanager` alone is not enough for the second
    use: on an ``async def`` it would leave the block as soon as the
    coroutine object is created, before any of the function runs.
    """

    def __init__(
        self, enter: Callable[[], contextlib.AbstractContextManager[_T]]
    ) -> None:
        self._enter = enter
        self._open: list[contextlib.AbstractContextManager[_T]] = []

    def __enter__(self) -> _T:
        manager = self._enter()
        value = manager.__enter__()
        self._open.append(manager)
        return value

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        return self._open.pop().__exit__(exc_type, exc, traceback)

    def __call__(self, fn: _F) -> _F:
        """Run each call of ``fn`` inside a fresh block."""
        if inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
            name = getattr(fn, "__qualname__", fn)
            raise TypeError(
                f"cannot decorate generator function {name!r}; "
                "open the span or context with 'with' inside the generator "
                "instead"
            )
        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def run_async(*args: Any, **kwargs: Any) -> Any:
                with self._enter():
                    return await fn(*args, **kwargs)

            return cast("_F", run_async)

        @functools.wraps(fn)
        def run(*args: Any, **kwargs: Any) -> Any:
            with self._enter():
                return fn(*args, **kwargs)

        return cast("_F", run)


def scope(
    fn: Callable[_P, Generator[_T, None, None]],
) -> Callable[_P, Scope[_T]]:
    """Turn a one-``yield`` generator function into a :class:`Scope` maker."""
    manager = contextlib.contextmanager(fn)

    @functools.wraps(fn)
    def make(*args: _P.args, **kwargs: _P.kwargs) -> Scope[_T]:
        return Scope(lambda: manager(*args, **kwargs))

    return make
