"""Adapters are called in the pushing thread; spans are opened with ``with``."""

from __future__ import annotations

import contextlib
import dataclasses
import os
import random
import threading
from collections.abc import AsyncIterator, Iterator
from typing import Any

import anyio
import opentelemetry.trace
import pytest
from opentelemetry.sdk.trace import TracerProvider, sampling
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

import anyspan
from anyspan import _core, ids, otel

from .conftest import Recorder


def test_adapters_get_the_span_itself_before_the_push_returns(
    recorder: Recorder,
) -> None:
    threads: list[threading.Thread] = []

    class Where:
        def on_span_start(self, span: anyspan.Span) -> None:
            threads.append(threading.current_thread())

        def on_span_event(self, span: anyspan.Span, event: Any) -> None:
            threads.append(threading.current_thread())

        def on_span_end(self, span: anyspan.Span) -> None:
            threads.append(threading.current_thread())

    where = Where()
    anyspan.register(where)
    try:
        with anyspan.span("work") as sp:
            # The start was delivered before the block began: no queue,
            # no thread, and no copy.
            assert recorder.started == [sp]
            assert recorder.started[0] is sp
            sp.add_event("tick")
            sp.push()
            assert len(threads) == 2
        assert recorder.ended[0] is sp
    finally:
        anyspan.unregister(where)
    assert threads == [threading.current_thread()] * 3
    assert _core._registry_sink._seen == {}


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
    assert len(recorder.ended) == 7
    assert recorder.ended[-1] is request


@pytest.mark.anyio
async def test_scopes_decorate_async_functions() -> None:
    collector = anyspan.DictAdapter()
    ticks = iter(range(100, 200))

    @anyspan.use_adapters([collector])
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
    assert [s.name for s in collector.finished_spans] == ["decorated"] * 2
    assert [s.started_at for s in collector.finished_spans] == [100, 102]
    # Each call left its block: nothing is routed or current out here.
    assert not anyspan.is_enabled()
    assert anyspan.current_span() is None


def test_scopes_reject_decorating_generator_functions() -> None:
    def sync_stream() -> Iterator[str]:
        yield "a"

    async def async_stream() -> AsyncIterator[str]:
        yield "a"

    for decorator in (
        anyspan.span("stream"),
        anyspan.use_adapters([anyspan.DictAdapter()]),
        anyspan.use_time(lambda: 1),
        anyspan.use_random(random.Random(1)),
    ):
        with pytest.raises(TypeError, match="sync_stream"):
            decorator(sync_stream)
        with pytest.raises(TypeError, match="async_stream"):
            decorator(async_stream)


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

    assert [span.name for span in recorder.ended] == [
        "with",
        "stack-inner",
        "stack-outer",
        "manual-child",
        "manual",
    ]
    # Nothing is left behind for a span that has ended.
    assert _core._registry_sink._seen == {}
    assert anyspan.current_span() is None


def test_flush_asks_each_adapter_that_can_flush(recorder: Recorder) -> None:
    calls: list[tuple[str, float | None]] = []

    class Buffering(Recorder):
        def __init__(self, name: str, result: object) -> None:
            super().__init__()
            self.name, self.result = name, result

        def flush(self, timeout: float | None = None) -> object:
            calls.append((self.name, timeout))
            if isinstance(self.result, Exception):
                raise self.result
            return self.result

    # ``recorder`` has no flush, and that is fine.
    assert anyspan.flush() is True
    good, quiet = Buffering("good", True), Buffering("quiet", None)
    anyspan.register(good)
    anyspan.register(quiet)
    try:
        assert anyspan.flush() is True
        assert calls == [("good", None), ("quiet", None)]
        calls.clear()
        assert anyspan.flush(5) is True
        assert [name for name, _ in calls] == ["good", "quiet"]
        assert all(left is not None and 0 < left <= 5 for _, left in calls)
        for result in (False, RuntimeError("boom")):
            late = Buffering("late", result)
            anyspan.register(late)
            try:
                assert anyspan.flush() is False
            finally:
                anyspan.unregister(late)
    finally:
        anyspan.unregister(good)
        anyspan.unregister(quiet)


def test_otel_span_is_real_and_current_where_the_span_is_open() -> None:
    exporter = InMemorySpanExporter()
    dropping = TracerProvider(sampler=sampling.ALWAYS_OFF)
    dropping.add_span_processor(SimpleSpanProcessor(exporter))
    recording = TracerProvider()
    recording.add_span_processor(SimpleSpanProcessor(exporter))
    for provider, expect_recording in ((recording, True), (dropping, False)):
        adapter = otel.OtelAdapter(tracer_provider=provider)
        anyspan.register(adapter)
        try:
            with anyspan.span("ours") as sp:
                current = opentelemetry.trace.get_current_span()
                assert current.is_recording() is expect_recording
                assert current.get_span_context().span_id == (
                    otel._derive_span_id(sp.id)
                )
                current.set_attribute("set.on.otel", "yes")
                with provider.get_tracer("user").start_span("raw"):
                    pass
        finally:
            anyspan.unregister(adapter)
        assert adapter._live == {}
    spans = {s.name: s for s in exporter.get_finished_spans()}
    # The sampler's decision for our span also covers the raw child, so
    # the provider that samples nothing exported nothing.
    assert len(exporter.get_finished_spans()) == 2
    assert spans["ours"].attributes is not None
    assert spans["ours"].attributes["set.on.otel"] == "yes"


def test_callbacks_are_looked_up_at_each_push(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    target = anyspan.InlineAdapter()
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
    finally:
        anyspan.unregister(target)
    assert seen == ["start", "event", "end"]


def test_inline_adapter_base_supplies_callbacks_that_do_nothing() -> None:
    ended: list[str] = []

    class OnlyEnds(anyspan.InlineAdapter):
        def on_span_end(self, span: anyspan.Span, /) -> None:
            ended.append(span.name)

    adapter = OnlyEnds()
    anyspan.register(adapter)
    try:
        with anyspan.span("work") as sp:
            sp.add_event("tick")
            # Called in this thread, before the block ends.
        assert ended == ["work"]
    finally:
        anyspan.unregister(adapter)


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


def test_register_same_adapter_twice_keeps_one_entry() -> None:
    calls: list[str] = []

    class Counter(anyspan.InlineAdapter):
        __hash__ = None  # type: ignore[assignment]

        def __eq__(self, other: object) -> bool:
            return isinstance(other, Counter)

        def on_span_start(self, span: anyspan.Span, /) -> None:
            calls.append(f"start:{span.name}")

        def on_span_event(
            self, span: anyspan.Span, event: anyspan.SpanEvent, /
        ) -> None:
            calls.append(f"event:{event.name}")

        def on_span_end(self, span: anyspan.Span, /) -> None:
            calls.append(f"end:{span.name}")

    first = Counter()
    second = Counter()
    anyspan.register(first)
    anyspan.register(first)
    try:
        with anyspan.span("work") as sp:
            sp.add_event("tick")
            sp.push()
    finally:
        anyspan.unregister(first)

    with pytest.raises(ValueError):
        anyspan.unregister(first)

    assert calls == ["start:work", "event:tick", "end:work"]

    calls.clear()
    anyspan.register(first)
    anyspan.register(second)
    try:
        with anyspan.span("both"):
            pass
    finally:
        anyspan.unregister(second)
        anyspan.unregister(first)

    assert calls == [
        "start:both",
        "start:both",
        "end:both",
        "end:both",
    ]


def test_unregister_removes_adapter_by_identity() -> None:
    @dataclasses.dataclass
    class EqualAdapter(anyspan.InlineAdapter):
        seen: list[str] = dataclasses.field(default_factory=list)

        def on_span_end(self, span: anyspan.Span, /) -> None:
            self.seen.append(span.name)

    first = EqualAdapter()
    second = EqualAdapter()
    assert first == second
    anyspan.register(first)
    anyspan.register(second)
    try:
        anyspan.unregister(second)
        with pytest.raises(ValueError, match="not registered"):
            anyspan.unregister(second)
        with anyspan.span("after"):
            pass
    finally:
        anyspan.unregister(first)

    assert first.seen == ["after"]
    assert second.seen == []


def test_adapter_mixin_concurrent_first_spans_keep_both_generators() -> None:
    t1_saw_none = threading.Event()
    t2_saw_none = threading.Event()
    t1_stored = threading.Event()
    ended: list[str] = []
    lock = threading.Lock()
    first_tid: int | None = None

    @anyspan.adapter
    class Concurrent:
        def __init__(self, tag: str) -> None:
            self.tag = tag

        def __getattribute__(self, name: str) -> Any:
            nonlocal first_tid
            value = super().__getattribute__(name)
            if name == "_AdapterMixin__live" and value is None:
                tid = threading.get_ident()
                with lock:
                    if first_tid is None:
                        first_tid = tid
                if tid == first_tid:
                    t1_saw_none.set()
                    t2_saw_none.wait(timeout=2)
                else:
                    t1_saw_none.wait(timeout=2)
                    t2_saw_none.set()
                    t1_stored.wait(timeout=2)
            return value

        def __call__(self, span: anyspan.Span) -> Any:
            yield
            with lock:
                ended.append(span.id)

    adapter = Concurrent("custom")
    assert adapter.tag == "custom"

    anyspan.register(adapter)
    try:
        first = anyspan.create_span("first").stamp_start()
        second = anyspan.create_span("second").stamp_start()

        def run_first() -> None:
            first.push()
            t1_stored.set()

        def run_second() -> None:
            second.push()

        t1 = threading.Thread(target=run_first)
        t2 = threading.Thread(target=run_second)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        assert not t1.is_alive()
        assert not t2.is_alive()

        first.stamp_end().push()
        second.stamp_end().push()
    finally:
        anyspan.unregister(adapter)

    assert sorted(ended) == sorted([first.id, second.id])
