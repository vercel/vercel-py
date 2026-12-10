"""The blocking API runs the shared coroutines without an event loop."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

import pytest

from anyspan import _core, sync


def test_iter_coroutine_returns_the_result() -> None:
    async def answer() -> int:
        return 42

    assert _core.iter_coroutine(answer()) == 42


def test_iter_coroutine_rejects_a_coroutine_that_suspends() -> None:
    class Suspend:
        def __await__(self) -> Generator[None, None, None]:
            yield

    async def waits() -> None:
        await Suspend()

    with pytest.raises(RuntimeError, match="did not stop"):
        _core.iter_coroutine(waits())


def test_blocking_api_does_not_await_what_a_callback_returns() -> None:
    returned = []

    class Sink:
        def on_push(self, span: sync.Span, /) -> object:
            async def never_awaited() -> None:
                raise AssertionError("the blocking API awaited a callback")

            coro = never_awaited()
            returned.append(coro)
            return coro

    sink = Sink()
    wrong_sink: Any = sink
    with sync.use_sink(wrong_sink), sync.span("work"):
        pass
    assert len(returned) == 2
    for coro in returned:
        coro.close()
