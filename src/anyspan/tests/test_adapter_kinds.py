"""``BlockingAdapter`` gets a thread; ``NonBlockingAdapter`` gets a task."""

from __future__ import annotations

import threading
from typing import Any

import anyio
import anyio.to_thread
import pytest

import anyspan


class Backend(anyspan.BlockingAdapter):
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.threads: set[threading.Thread] = set()
        self.gate: threading.Event | None = None
        self.flushed = 0

    def on_span_event(self, span: anyspan.Span, event: Any, /) -> None:
        self.calls.append((event.name, span.name))

    def on_span_end(self, span: anyspan.Span, /) -> None:
        if self.gate is not None:
            self.gate.wait(5)
        self.calls.append(("end", span.name))
        self.threads.add(threading.current_thread())

    def flush(self, timeout: float | None = None) -> bool:
        self.flushed += 1
        return True


def test_register_gives_a_blocking_adapter_a_thread() -> None:
    backend = Backend()
    backend.gate = threading.Event()
    anyspan.register(backend)
    try:
        assert anyspan.is_enabled()
        with anyspan.span("work") as sp:
            sp.add_event("tick")
        # The span is closed and the backend is still held up.
        assert ("end", "work") not in backend.calls
        assert anyspan.flush(0.05) is False
        backend.gate.set()
        # flush waits for the thread, then flushes the backend itself.
        assert anyspan.flush(5)
        assert backend.flushed == 1
    finally:
        backend.gate.set()
        anyspan.unregister(backend)
    assert backend.calls == [("tick", "work"), ("end", "work")]
    (thread,) = backend.threads
    assert thread is not threading.current_thread()
    assert not anyspan.is_enabled()
    # After unregister the thread delivers what is queued and ends.
    thread.join(5)
    assert not thread.is_alive()


def test_unregister_does_not_lose_what_a_blocking_adapter_has_queued() -> None:
    backend = Backend()
    backend.gate = threading.Event()
    anyspan.register(backend)
    with anyspan.span("first"):
        pass
    with anyspan.span("second"):
        pass
    anyspan.unregister(backend)
    backend.gate.set()
    assert backend._anyspan_front().close(5)
    assert backend.calls == [("end", "first"), ("end", "second")]


def test_a_blocking_adapter_can_set_its_limit() -> None:
    class Small(Backend):
        limit = 2

    backend = Small()
    backend.gate = threading.Event()
    anyspan.register(backend)
    try:
        for number in range(5):
            with anyspan.span(f"span-{number}"):
                pass
        assert backend._anyspan_front().rejected == 3
        backend.gate.set()
        assert anyspan.flush(5)
    finally:
        backend.gate.set()
        anyspan.unregister(backend)
    assert backend.calls == [("end", "span-0"), ("end", "span-1")]


class AsyncBackend(anyspan.NonBlockingAdapter):
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.threads: set[int] = set()
        self.gate: anyio.Event | None = None

    async def on_span_start(self, span: anyspan.Span, /) -> None:
        if span.name == "broken":
            raise ValueError("boom")

    async def on_span_event(self, span: anyspan.Span, event: Any, /) -> None:
        await anyio.sleep(0)
        self.calls.append((event.name, span.name))

    async def on_span_end(self, span: anyspan.Span, /) -> None:
        if self.gate is not None:
            await self.gate.wait()
        await anyio.sleep(0)  # a real await: the request to the backend
        self.calls.append(("end", span.name))
        self.threads.add(threading.get_ident())


def _blocking_work(name: str) -> None:
    with anyspan.span(name) as sp:
        sp.add_event("tick")


@pytest.mark.anyio
async def test_a_non_blocking_adapter_is_called_by_a_task_of_its_loop() -> None:
    backend = AsyncBackend()
    backend.gate = anyio.Event()
    async with backend:
        anyspan.register(backend)
        try:
            with anyspan.span("on the loop") as sp:
                sp.add_event("tick")
            # A span can end in any thread; this one ends in a worker.
            await anyio.to_thread.run_sync(_blocking_work, "in a thread")
            # Both spans are closed; the backend has not been awaited to
            # the end of either.
            assert [c for c in backend.calls if c[0] == "end"] == []
            # On the loop's own thread, flush cannot wait.
            assert anyspan.flush(0.01) is False
            backend.gate.set()
            # In another thread it can.
            assert await anyio.to_thread.run_sync(anyspan.flush, 5)
        finally:
            anyspan.unregister(backend)
    assert backend.calls == [
        ("tick", "on the loop"),
        ("end", "on the loop"),
        ("tick", "in a thread"),
        ("end", "in a thread"),
    ]
    # The callbacks ran on the loop's thread, whoever pushed the span.
    assert backend.threads == {threading.get_ident()}


@pytest.mark.anyio
async def test_leaving_a_non_blocking_adapter_delivers_what_is_queued() -> None:
    backend = AsyncBackend()
    # Pushed before the adapter is entered: it waits in the queue.
    anyspan.register(backend)
    try:
        with anyspan.span("early"):
            pass
        assert backend.calls == []
        async with backend:
            with anyspan.span("broken"):  # its start callback raises
                pass
            with anyspan.span("late"):
                pass
        # Leaving the block waited for the task to empty the queue, and
        # one failed callback did not cost a span its later ones.
        assert backend.calls == [
            ("end", "early"),
            ("end", "broken"),
            ("end", "late"),
        ]
        front = backend._anyspan_front()
        assert front._spans == {}
        assert front._views == {}
        # It can be entered again.
        async with backend:
            with anyspan.span("again"):
                pass
        assert backend.calls[-1] == ("end", "again")
    finally:
        anyspan.unregister(backend)


@pytest.mark.anyio
async def test_a_non_blocking_adapter_ignores_new_spans_at_its_limit() -> None:
    class Small(AsyncBackend):
        limit = 2

    backend = Small()
    anyspan.register(backend)
    try:
        for number in range(5):
            with anyspan.span(f"span-{number}") as sp:
                assert sp.id  # recorded as usual; only this adapter is behind
        assert backend._anyspan_front().rejected == 3
        async with backend:
            pass
    finally:
        anyspan.unregister(backend)
    assert backend.calls == [("end", "span-0"), ("end", "span-1")]


def test_async_callbacks_need_the_non_blocking_base() -> None:
    class Loose:
        async def on_span_start(self, span: anyspan.Span) -> None: ...
        async def on_span_event(self, span: anyspan.Span, ev: Any) -> None: ...
        async def on_span_end(self, span: anyspan.Span) -> None: ...

    wrong: Any = Loose()
    with pytest.raises(TypeError, match="NonBlockingAdapter"):
        anyspan.register(wrong)
