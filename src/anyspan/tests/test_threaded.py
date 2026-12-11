"""``threaded`` runs a blocking adapter on a thread of its own."""

from __future__ import annotations

import contextvars
import os
import threading
from collections.abc import Generator, Iterator
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

import anyspan
from anyspan import otel


class Blocking:
    """An adapter that records each call, the thread, and can be held up."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.spans: list[anyspan.Span] = []
        self.threads: set[threading.Thread] = set()
        self.gate: threading.Event | None = None

    def _note(self, what: str, span: anyspan.Span) -> None:
        if self.gate is not None:
            self.gate.wait(5)
        self.calls.append((what, span.name))
        self.spans.append(span)
        self.threads.add(threading.current_thread())

    def on_span_start(self, span: anyspan.Span) -> None:
        self._note("start", span)

    def on_span_event(self, span: anyspan.Span, event: Any) -> None:
        self._note(event.name, span)

    def on_span_end(self, span: anyspan.Span) -> None:
        self._note("end", span)


@pytest.fixture
def wrapped() -> Iterator[tuple[anyspan.ThreadedAdapter, Blocking]]:
    target = Blocking()
    wrapper = anyspan.threaded(target, limit=4)
    anyspan.register(wrapper)
    yield wrapper, target
    target.gate = None
    anyspan.unregister(wrapper)
    assert wrapper.close(5)
    # Nothing is left behind once everything has been delivered.
    assert wrapper._spans == {}
    assert wrapper._views == {}


def test_target_gets_copies_in_order_on_another_thread(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    with anyspan.span("outer") as outer:
        outer.add_event("tick")
        outer.push()
        with anyspan.span("inner"):
            pass

    assert anyspan.flush(5)
    assert target.calls == [
        ("start", "outer"),
        ("tick", "outer"),
        ("start", "inner"),
        ("end", "inner"),
        ("end", "outer"),
    ]
    (thread,) = target.threads
    assert thread is not threading.current_thread()
    assert thread.daemon
    # The target has a span of its own, the same one in each callback.
    seen = [span for span in target.spans if span.name == "outer"]
    assert all(span is seen[0] for span in seen)
    assert seen[0] is not outer
    assert seen[0].model_dump() == outer.model_dump()
    assert repr(wrapper).startswith("threaded(")


def test_a_span_does_not_wait_for_a_slow_target(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    target.gate = threading.Event()
    with anyspan.span("work"):
        pass
    # The span is closed and the target has not finished its first call.
    assert target.calls == []
    assert anyspan.flush(0.05) is False
    assert wrapper.flush(0.05) is False
    target.gate.set()
    assert anyspan.flush(5)
    assert target.calls == [("start", "work"), ("end", "work")]


def test_a_failing_target_does_not_stop_delivery() -> None:
    ended: list[str] = []

    class Broken:
        def on_span_start(self, span: anyspan.Span) -> None:
            raise ValueError("boom")

        def on_span_event(self, span: anyspan.Span, event: Any) -> None:
            raise ValueError("boom")

        def on_span_end(self, span: anyspan.Span) -> None:
            ended.append(span.name)
            raise ValueError("boom")

    wrapper = anyspan.threaded(Broken())
    anyspan.register(wrapper)
    try:
        with anyspan.span("first") as sp:
            sp.add_event("tick")
        with anyspan.span("second"):
            pass
        assert wrapper.flush(5)
    finally:
        anyspan.unregister(wrapper)
        wrapper.close(5)
    assert ended == ["first", "second"]


def test_flush_reaches_the_target_and_does_not_deadlock_inside_it() -> None:
    results: list[object] = []

    class Target(Blocking):
        def on_span_start(self, span: anyspan.Span) -> None:
            results.append(wrapper.flush(5))  # on the wrapper's thread

        def flush(self, timeout: float | None = None) -> bool:
            results.append("target flushed")
            return True

    wrapper = anyspan.threaded(Target())
    anyspan.register(wrapper)
    try:
        with anyspan.span("work"):
            pass
        assert anyspan.flush(5)
    finally:
        anyspan.unregister(wrapper)
        wrapper.close(5)
    assert results == [False, "target flushed"]


def test_at_the_limit_new_spans_are_not_delivered_until_there_is_room(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    target.gate = threading.Event()
    for number in range(20):
        with anyspan.span(f"span-{number}") as sp:
            # The span itself is recorded as usual: only this adapter is
            # behind.
            assert sp.id
    assert wrapper.rejected == 16
    target.gate.set()
    assert wrapper.flush(5)
    ended = [name for what, name in target.calls if what == "end"]
    assert ended == [f"span-{number}" for number in range(4)]
    # Their ends were delivered, so there is room again.
    with anyspan.span("after"):
        pass
    assert wrapper.flush(5)
    assert target.calls[-1] == ("end", "after")


def test_dropped_events_are_delivered_in_order_at_the_end(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    target.gate = threading.Event()
    with anyspan.span("busy") as sp:
        for number in range(50):
            sp.add_event(f"tick-{number}")
            sp.push()
    assert wrapper.dropped > 0
    target.gate.set()
    assert wrapper.flush(5)
    # Starts and events were dropped, and nothing was lost: the copy from
    # the end of the span holds all of them.
    assert target.calls == [
        ("start", "busy"),
        *[(f"tick-{number}", "busy") for number in range(50)],
        ("end", "busy"),
    ]


def test_a_span_that_arrives_complete_is_delivered_whole(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    sink = anyspan.DictSink()
    with anyspan.use_sink(sink), anyspan.span("stored") as sp:
        sp.add_event("tick")
    anyspan.push_all(sink.finished_spans)
    assert wrapper.flush(5)
    assert target.calls == [
        ("start", "stored"),
        ("tick", "stored"),
        ("end", "stored"),
    ]


def test_overflow_leaves_no_span_state_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A slow exporter and more spans than the wrapper has room for.
    gate = threading.Event()
    exporter = InMemorySpanExporter()
    export = exporter.export

    def slow_export(spans: Any) -> Any:
        gate.wait(5)
        return export(spans)

    monkeypatch.setattr(exporter, "export", slow_export)
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    adapter = otel.OtelAdapter(tracer_provider=provider)
    wrapper = anyspan.threaded(adapter, limit=4)
    anyspan.register(wrapper)
    try:
        for number in range(200):
            with anyspan.span(f"request-{number}") as sp:
                sp.add_event("tick")
                sp.push()
        assert wrapper.rejected > 0
        gate.set()
        assert wrapper.flush(5)
        # Every span that was started was also ended and forgotten.
        assert adapter._live == {}
        assert wrapper._spans == {}
        assert wrapper._views == {}
        exported = len(exporter.get_finished_spans())
        assert exported == 200 - wrapper.rejected
    finally:
        gate.set()
        anyspan.unregister(wrapper)
        wrapper.close(5)


def test_each_trace_gets_its_own_context_on_the_thread() -> None:
    # A vendor SDK that tracks its own current span in a context variable.
    vendor_current: contextvars.ContextVar[str | None] = contextvars.ContextVar(
        "vendor_current", default=None
    )
    vendor_parents: dict[str, str | None] = {}

    @anyspan.adapter
    def vendor(span: anyspan.Span) -> Generator[None, Any, None]:
        vendor_parents[span.name] = vendor_current.get()
        token = vendor_current.set(span.name)
        try:
            while (yield) is not None:
                pass
        finally:
            vendor_current.reset(token)

    wrapper = anyspan.threaded(vendor)
    anyspan.register(wrapper)
    try:
        # Two traces whose spans interleave on the wrapper's thread.
        one = anyspan.span("one")
        two = anyspan.span("two")
        first = one.__enter__()
        token = anyspan._core._current.set(None)
        second = two.__enter__()
        with anyspan.span("two-child"):
            pass
        with anyspan.span("one-child", parent=first, set_as_current=False):
            pass
        two.__exit__(None, None, None)
        anyspan._core._current.reset(token)
        one.__exit__(None, None, None)
        assert second.trace_id != first.trace_id
        assert wrapper.flush(5)
    finally:
        anyspan.unregister(wrapper)
        wrapper.close(5)
    assert vendor_parents == {
        "one": None,
        "two": None,
        "two-child": "two",
        "one-child": "one",
    }
    # Nothing leaked into the context of the code that opened the spans.
    assert vendor_current.get() is None


def test_close_stops_the_thread_and_a_later_span_starts_a_new_one() -> None:
    target = Blocking()
    wrapper = anyspan.threaded(target)
    anyspan.register(wrapper)
    try:
        with anyspan.span("work"):
            pass
        assert wrapper.close(5)
        (thread,) = target.threads
        assert not thread.is_alive()
        with anyspan.span("again"):
            pass
        assert wrapper.close(5)
    finally:
        anyspan.unregister(wrapper)
    assert target.calls[-1] == ("end", "again")
    assert len(target.threads) == 2


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_a_forked_child_gets_its_own_thread(
    wrapped: tuple[anyspan.ThreadedAdapter, Blocking],
) -> None:
    wrapper, target = wrapped
    with anyspan.span("before-fork"):
        pass
    assert wrapper.flush(5)
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        status = 1
        try:
            target.calls.clear()
            with anyspan.span("in-child"):
                pass
            if wrapper.flush(5) and target.calls == [
                ("start", "in-child"),
                ("end", "in-child"),
            ]:
                status = 0
            os.write(write, repr(target.calls).encode())
        finally:
            os._exit(status)
    os.close(write)
    _, status = os.waitpid(pid, 0)
    output = os.read(read, 4096).decode()
    os.close(read)
    assert os.waitstatus_to_exitcode(status) == 0, output
