"""Adapters run on the delivery thread; spans are opened with ``with``."""

from __future__ import annotations

import contextlib
import contextvars
import itertools
import os
import random
import threading
from collections.abc import Generator, Iterator
from typing import Any

import anyio
import anyio.to_thread
import opentelemetry.trace
import pytest
from opentelemetry.sdk.trace import TracerProvider, sampling
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

import anyspan
from anyspan import ids, otel
from anyspan._core import _default_sink as delivery


@pytest.fixture(params=["asyncio", "trio"])
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture(autouse=True)
def inline_delivery() -> Iterator[None]:
    """Replace the suite-wide fixture: these tests use the real thread."""
    delivery.inline = False
    yield
    assert anyspan.flush(5)


class Recorder:
    """Records each callback with the thread that made it."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.threads: set[threading.Thread] = set()
        self.gate: threading.Event | None = None

    def _note(self, what: str, span: anyspan.Span) -> None:
        if self.gate is not None:
            self.gate.wait(5)
        self.calls.append((what, span.name))
        self.threads.add(threading.current_thread())

    def on_span_start(self, span: anyspan.Span) -> None:
        self._note("start", span)

    def on_span_event(self, span: anyspan.Span, event: Any) -> None:
        self._note(event.name, span)

    def on_span_end(self, span: anyspan.Span) -> None:
        self._note("end", span)


@pytest.fixture
def recorder() -> Iterator[Recorder]:
    r = Recorder()
    anyspan.register(r)
    yield r
    r.gate = None
    anyspan.unregister(r)


def test_adapters_run_in_push_order_on_another_thread(
    recorder: Recorder,
) -> None:
    with anyspan.span("outer") as outer:
        outer.add_event("tick")
        outer.push()
        with anyspan.span("inner"):
            pass

    assert anyspan.flush(5)
    assert recorder.calls == [
        ("start", "outer"),
        ("tick", "outer"),
        ("start", "inner"),
        ("end", "inner"),
        ("end", "outer"),
    ]
    (thread,) = recorder.threads
    assert thread is not threading.current_thread()
    assert thread.daemon


def test_a_span_does_not_wait_for_a_slow_adapter(recorder: Recorder) -> None:
    recorder.gate = threading.Event()
    with anyspan.span("work"):
        pass
    # The span is closed and the adapter has not finished its first call.
    assert recorder.calls == []
    assert anyspan.flush(0.05) is False
    recorder.gate.set()
    assert anyspan.flush(5)
    assert recorder.calls == [("start", "work"), ("end", "work")]


def test_a_failing_adapter_does_not_stop_delivery(recorder: Recorder) -> None:
    class Broken:
        def on_span_start(self, span: anyspan.Span) -> None:
            raise ValueError("boom")

        def on_span_event(self, span: anyspan.Span, event: Any) -> None:
            raise ValueError("boom")

        def on_span_end(self, span: anyspan.Span) -> None:
            raise ValueError("boom")

    broken = Broken()
    anyspan.register(broken)
    try:
        with anyspan.span("first"):
            pass
        with anyspan.span("second"):
            pass
        assert anyspan.flush(5)
    finally:
        anyspan.unregister(broken)
    assert [name for what, name in recorder.calls if what == "end"] == [
        "first",
        "second",
    ]


def test_a_routed_sink_is_called_in_the_pushing_thread() -> None:
    threads = []

    class Sink:
        def on_push(self, span: anyspan.Span, /) -> None:
            threads.append(threading.current_thread())

    with anyspan.use_sink(Sink()), anyspan.span("work"):
        pass
    assert threads == [threading.current_thread()] * 2


def test_flush_from_an_adapter_does_not_deadlock() -> None:
    results = []

    class Flusher:
        def on_span_start(self, span: anyspan.Span) -> None:
            results.append(anyspan.flush(5))

        def on_span_event(self, span: anyspan.Span, event: Any) -> None:
            pass

        def on_span_end(self, span: anyspan.Span) -> None:
            pass

    flusher = Flusher()
    anyspan.register(flusher)
    try:
        with anyspan.span("work"):
            pass
        assert anyspan.flush(5)
    finally:
        anyspan.unregister(flusher)
    assert results == [False]


def test_async_callbacks_and_async_with_are_rejected() -> None:
    class AsyncAdapter:
        async def on_span_start(self, span: anyspan.Span) -> None: ...
        async def on_span_event(self, span: anyspan.Span, ev: Any) -> None: ...
        async def on_span_end(self, span: anyspan.Span) -> None: ...

    wrong: Any = AsyncAdapter()
    with pytest.raises(TypeError, match="not async def"):
        anyspan.register(wrong)
    assert not hasattr(anyspan.span("work"), "__aenter__")


@pytest.mark.anyio
async def test_with_works_in_concurrent_tasks(recorder: Recorder) -> None:
    loop_thread = threading.current_thread()
    parents: dict[str, str | None] = {}

    async def worker(name: str) -> None:
        with anyspan.span(name) as sp:
            await anyio.sleep(0.01)
            # Other tasks opened spans meanwhile; ours is still current.
            assert anyspan.current_span() is sp
            with anyspan.span(f"{name}-child") as child:
                await anyio.sleep(0.01)
                parents[child.name] = child.parent_id
                parents[f"{name}-id"] = sp.id

    with anyspan.span("request") as request:
        async with anyio.create_task_group() as tg:
            for name in ("a", "b", "c"):
                tg.start_soon(worker, name)
    assert anyspan.current_span() is None

    for name in ("a", "b", "c"):
        assert parents[f"{name}-child"] == parents[f"{name}-id"]
    assert await anyio.to_thread.run_sync(anyspan.flush, 5)
    ended = [name for what, name in recorder.calls if what == "end"]
    assert len(ended) == 7
    assert ended[-1] == request.name
    assert loop_thread not in recorder.threads


def test_generator_adapters_keep_separate_contexts_per_trace() -> None:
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

    anyspan.register(vendor)
    try:
        # Two traces whose spans interleave on the delivery thread.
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
        assert anyspan.flush(5)
    finally:
        anyspan.unregister(vendor)
    assert vendor_parents == {
        "one": None,
        "two": None,
        "two-child": "two",
        "one-child": "one",
    }
    # Nothing leaked into the context of the code that opened the spans.
    assert vendor_current.get() is None


def test_otel_nesting_survives_the_thread_hop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("user-code")
    exported_on: set[threading.Thread] = set()
    export = exporter.export

    def recording_export(spans: Any) -> Any:
        if any(s.name.startswith("ours") for s in spans):
            exported_on.add(threading.current_thread())
        return export(spans)

    monkeypatch.setattr(exporter, "export", recording_export)
    adapter = otel.OtelAdapter(tracer_provider=provider)
    anyspan.register(adapter)
    try:
        with tracer.start_as_current_span("raw-root"):
            with anyspan.span("ours-outer"):
                with tracer.start_as_current_span("raw-inner"):
                    with anyspan.span("ours-inner"):
                        pass
        adapter.flush()
    finally:
        anyspan.unregister(adapter)

    spans = {s.name: s for s in exporter.get_finished_spans()}
    chain = ["raw-root", "ours-outer", "raw-inner", "ours-inner"]
    for parent, child in itertools.pairwise(chain):
        link = spans[child].parent
        assert link is not None
        assert link.span_id == spans[parent].context.span_id
        assert spans[child].context.trace_id == spans[parent].context.trace_id
    # The exporter ran for our spans on the delivery thread only.
    assert exported_on
    assert threading.current_thread() not in exported_on


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_a_forked_child_gets_its_own_delivery_thread(
    recorder: Recorder,
) -> None:
    with anyspan.span("before-fork"):
        pass
    assert anyspan.flush(5)
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        status = 1
        try:
            recorder.calls.clear()
            with anyspan.span("in-child"):
                pass
            if anyspan.flush(5) and recorder.calls == [
                ("start", "in-child"),
                ("end", "in-child"),
            ]:
                status = 0
            os.write(write, repr(recorder.calls).encode())
        finally:
            os._exit(status)
    os.close(write)
    _, status = os.waitpid(pid, 0)
    output = os.read(read, 4096).decode()
    os.close(read)
    assert os.waitstatus_to_exitcode(status) == 0, output


def test_callbacks_are_looked_up_at_each_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    target = anyspan.AdapterMixin()
    anyspan.register(target)
    try:
        monkeypatch.setattr(
            target, "on_span_start", lambda span: seen.append("start")
        )
        span = anyspan.create_span("work").stamp_start()
        span.push()
        monkeypatch.setattr(
            target, "on_span_event", lambda span, event: seen.append("event")
        )
        span.add_event("event")
        span.push()
        monkeypatch.setattr(
            target, "on_span_end", lambda span: seen.append("end")
        )
        span.stamp_end().push()
        assert anyspan.flush(5)
    finally:
        anyspan.unregister(target)
    assert seen == ["start", "event", "end"]


def test_unregister_waits_for_queued_pushes() -> None:
    recorder = Recorder()
    anyspan.register(recorder)
    with anyspan.span("work"):
        pass
    anyspan.unregister(recorder)
    assert recorder.calls == [("start", "work"), ("end", "work")]


@pytest.mark.anyio
async def test_scopes_decorate_async_functions() -> None:
    sink = anyspan.DictSink()
    ticks = iter(range(100, 200))

    @anyspan.use_sink(sink)
    @anyspan.use_time(lambda: next(ticks))
    @anyspan.use_random(random.Random(7))
    @anyspan.span("decorated")
    async def run() -> str:
        await anyio.sleep(0)
        current = anyspan.current_span()
        assert current is not None
        return current.id

    first = await run()
    second = await run()
    assert first != second
    assert [s.name for s in sink.finished_spans] == ["decorated"] * 2
    assert [s.started_at for s in sink.finished_spans] == [100, 102]
    # Each call left its block: nothing is routed or current out here.
    assert not anyspan.is_enabled()
    assert anyspan.current_span() is None


@pytest.fixture
def small_queue() -> Iterator[int]:
    limit = delivery.limit
    delivery.limit = 4
    delivery.dropped = delivery.rejected = 0
    yield delivery.limit
    delivery.limit = limit
    delivery.dropped = delivery.rejected = 0


def test_full_queue_drops_updates_and_the_final_push_delivers_them(
    recorder: Recorder, small_queue: int
) -> None:
    recorder.gate = threading.Event()
    with anyspan.span("busy") as sp:
        for number in range(50):
            sp.add_event(f"tick-{number}")
            sp.push()
    assert delivery.dropped > 0
    recorder.gate.set()
    assert anyspan.flush(5)
    # Snapshots were dropped, and no event was lost: the last snapshot of
    # the span carries all of them.
    events = [what for what, _ in recorder.calls if what.startswith("tick")]
    assert events == [f"tick-{number}" for number in range(50)]
    assert recorder.calls[-1] == ("end", "busy")


def test_at_the_limit_new_spans_are_noops_until_there_is_room(
    recorder: Recorder, small_queue: int
) -> None:
    recorder.gate = threading.Event()
    opened = []
    for number in range(20):
        with anyspan.span(f"span-{number}") as sp:
            opened.append(sp)
    # The first spans took all the room; the rest were not recorded,
    # exactly as if telemetry were off.
    assert [bool(sp.id) for sp in opened] == [True] * 4 + [False] * 16
    assert all(sp.started_at is None for sp in opened[4:])
    assert delivery.rejected == 16
    recorder.gate.set()
    assert anyspan.flush(5)
    ended = [name for what, name in recorder.calls if what == "end"]
    assert ended == [f"span-{number}" for number in range(4)]
    # Their ends were delivered, so there is room again.
    with anyspan.span("after") as sp:
        pass
    assert sp.id
    assert anyspan.flush(5)
    assert recorder.calls[-1] == ("end", "after")


def test_overflow_leaves_no_span_state_behind(
    small_queue: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A slow exporter and more spans than the sink has room for.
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
    anyspan.register(adapter)
    try:
        for number in range(200):
            with anyspan.span(f"request-{number}") as sp:
                sp.add_event("tick")
                sp.push()
        assert delivery.rejected > 0
        gate.set()
        assert anyspan.flush(5)
        # Every span that was started was also ended and forgotten.
        assert adapter._live == {}
        registry: Any = delivery.target
        assert registry._views == {}
        assert delivery._spans == {}
        exported = len(exporter.get_finished_spans())
        assert exported == 200 - delivery.rejected
    finally:
        gate.set()
        anyspan.unregister(adapter)


def test_a_pushed_span_waits_for_room_and_is_delivered_whole(
    recorder: Recorder, small_queue: int
) -> None:
    recorder.gate = threading.Event()
    for number in range(4):
        with anyspan.span(f"span-{number}"):
            pass
    # No room: the pushes of a span made with create_span are dropped.
    late = anyspan.create_span("late").stamp_start()
    late.push()
    late.add_event("tick")
    late.push()
    recorder.gate.set()
    assert anyspan.flush(5)
    assert ("start", "late") not in recorder.calls
    # Now there is room, and its last push still carries everything.
    late.stamp_end().push()
    assert anyspan.flush(5)
    assert recorder.calls[-3:] == [
        ("start", "late"),
        ("tick", "late"),
        ("end", "late"),
    ]


def test_otel_span_is_real_and_current_in_the_opening_thread() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(sampler=sampling.ALWAYS_OFF)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    recording = TracerProvider()
    recording.add_span_processor(SimpleSpanProcessor(exporter))
    for tracer_provider, expect_recording in (
        (recording, True),
        (provider, False),
    ):
        adapter = otel.OtelAdapter(tracer_provider=tracer_provider)
        anyspan.register(adapter)
        try:
            with anyspan.span("ours") as sp:
                current = opentelemetry.trace.get_current_span()
                assert current.is_recording() is expect_recording
                assert current.get_span_context().span_id == (
                    otel._derive_span_id(sp.id)
                )
                current.set_attribute("set.on.otel", "yes")
                with tracer_provider.get_tracer("user").start_span("raw"):
                    pass
        finally:
            anyspan.unregister(adapter)
    spans = {s.name: s for s in exporter.get_finished_spans()}
    # The sampler's decision for our span also covers the raw child, so
    # the provider that samples nothing exported nothing.
    assert len(exporter.get_finished_spans()) == 2
    assert spans["ours"].attributes is not None
    assert spans["ours"].attributes["set.on.otel"] == "yes"


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_a_forked_child_does_not_repeat_the_parents_ids() -> None:
    ids.generate_id()  # the generator exists before the fork
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        try:
            os.write(write, ids.generate_id().encode())
        finally:
            os._exit(0)
    os.close(write)
    os.waitpid(pid, 0)
    child_id = os.read(read, 64).decode()
    os.close(read)
    assert child_id
    assert child_id != ids.generate_id()


def test_a_queue_sink_of_your_own_delivers_on_its_thread() -> None:
    received: list[tuple[str, threading.Thread]] = []

    class Slow:
        def on_push(self, span: anyspan.Span, /) -> None:
            received.append((span.name, threading.current_thread()))

    sink = anyspan.QueueSink(Slow(), limit=100)
    with anyspan.use_sink(sink), anyspan.span("work"):
        pass
    assert sink.flush(5)
    assert [name for name, _ in received] == ["work", "work"]
    threads = {thread for _, thread in received}
    assert threading.current_thread() not in threads
    (thread,) = threads

    assert sink.close(5)
    assert not thread.is_alive()
    # A closed sink starts a new thread at the next push.
    with anyspan.use_sink(sink), anyspan.span("again"):
        pass
    assert sink.close(5)
    assert [name for name, _ in received][2:] == ["again", "again"]
    assert received[-1][1] is not thread


def test_the_three_ways_to_open_a_span_all_end_it(recorder: Recorder) -> None:
    with anyspan.span("with"):
        pass

    stack = contextlib.ExitStack()
    stack.enter_context(anyspan.span("stack-outer"))
    stack.enter_context(anyspan.span("stack-inner"))
    stack.close()

    manual = anyspan.create_span("manual")
    manual.stamp_start().push()
    error: BaseException | None = None
    try:
        with anyspan.use_span(manual), anyspan.span("manual-child"):
            raise ValueError("boom")
    except ValueError as exc:
        error = exc
    finally:
        manual.stamp_end(error=error).push()

    assert anyspan.flush(5)
    ended = [name for what, name in recorder.calls if what == "end"]
    assert ended == [
        "with",
        "stack-inner",
        "stack-outer",
        "manual-child",
        "manual",
    ]
    # Every span gave its place in the sink back.
    assert delivery._spans == {}
    assert anyspan.current_span() is None
