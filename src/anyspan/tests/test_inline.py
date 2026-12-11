"""Adapters are called in the pushing thread; spans are opened with ``with``."""

from __future__ import annotations

import asyncio
import contextlib
import os
import random
import threading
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
    finally:
        anyspan.unregister(target)
    assert seen == ["start", "event", "end"]


def test_an_adapter_can_hand_spans_to_an_asyncio_worker_task() -> None:
    # The pattern for a backend with an async client: the callbacks only
    # queue, and a task of the event loop awaits the backend.
    sent: list[tuple[str, str]] = []

    class AsyncBackend:
        def __init__(self) -> None:
            self._loop = asyncio.get_running_loop()
            self._queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
            self._worker = self._loop.create_task(self._send())

        def on_span_start(self, span: anyspan.Span) -> None:
            pass

        def on_span_event(self, span: anyspan.Span, event: Any) -> None:
            pass

        def on_span_end(self, span: anyspan.Span) -> None:
            # Copy here, as data, and cross to the loop's thread safely:
            # a span can end in any thread.
            record = span.model_dump(mode="json")
            self._loop.call_soon_threadsafe(self._queue.put_nowait, record)

        async def _send(self) -> None:
            while (record := await self._queue.get()) is not None:
                await asyncio.sleep(0)  # the request to the backend
                task = asyncio.current_task()
                assert task is not None
                sent.append((record["name"], task.get_name()))

        async def aclose(self) -> None:
            self._loop.call_soon_threadsafe(self._queue.put_nowait, None)
            await self._worker

    def blocking_work() -> None:
        with anyspan.span("in a thread"):
            pass

    async def main() -> None:
        backend = AsyncBackend()
        backend._worker.set_name("worker")
        anyspan.register(backend)
        try:
            with anyspan.span("on the loop"):
                await asyncio.sleep(0)
            await asyncio.to_thread(blocking_work)
        finally:
            anyspan.unregister(backend)
            await backend.aclose()

    asyncio.run(main())
    assert sent == [("on the loop", "worker"), ("in a thread", "worker")]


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
