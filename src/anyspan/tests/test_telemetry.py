"""Core span API: nesting, errors, adapters, replay, span events."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import gc
import random
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import pydantic
import pytest

import anyspan as telemetry
from anyspan import ids, use_random
from anyspan._core import _AdapterMixin

from .conftest import Recorder

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Generator


class LocalSpanData(pydantic.BaseModel):
    kind: Literal["local"] = "local"
    args: dict[str, int] = pydantic.Field(default_factory=dict)


def _add_event(
    sp: telemetry.Span,
    name: str,
    **attrs: Any,
) -> telemetry.SpanEvent:
    """The event pattern: append, then push for live delivery."""
    event = sp.add_event(name, **attrs)
    sp.push()
    return event


@contextlib.contextmanager
def _registered(
    adapter: telemetry.AdapterProtocol | telemetry.AdapterCallable,
) -> Generator[None, None, None]:
    telemetry.register(adapter)
    try:
        yield
    finally:
        telemetry.unregister(adapter)


class _NoopAdapter:
    """Raw-hook adapter base: tests override the hooks they care about."""

    def on_span_start(self, span: telemetry.Span) -> None:
        pass

    def on_span_event(
        self,
        span: telemetry.Span,
        event: telemetry.SpanEvent,
    ) -> None:
        pass

    def on_span_end(self, span: telemetry.Span) -> None:
        pass


def test_nesting_and_ids(recorder: Recorder) -> None:
    with telemetry.span("outer") as outer:
        assert telemetry.current_span() is outer
        with telemetry.span("inner") as inner:
            assert inner.parent_id == outer.id
            assert inner.trace_id == outer.trace_id
    assert telemetry.current_span() is None
    assert outer.parent_id is None
    assert [s.name for s in recorder.started] == ["outer", "inner"]
    assert [s.name for s in recorder.ended] == ["inner", "outer"]
    assert all(s.ended_at is not None for s in recorder.ended)


def test_task_inherits_current_span(recorder: Recorder) -> None:
    def work() -> None:
        with telemetry.span("child"):
            pass

    with telemetry.span("parent") as parent:
        with _task_group() as tasks:
            tasks.start_soon(work)

    child = next(s for s in recorder.ended if s.name == "child")
    assert child.parent_id == parent.id
    assert child.trace_id == parent.trace_id


def test_error_recorded_and_reraised(recorder: Recorder) -> None:
    with pytest.raises(ValueError, match="boom"):
        with telemetry.span("failing"):
            raise ValueError("boom")
    (span,) = recorder.ended
    # The error is serializable data, not a live exception.
    assert span.error == telemetry.SpanError(type="ValueError", message="boom")
    assert span.ended_at is not None


def test_embed_span_roundtrips() -> None:
    class LocalEmbedSpanData(pydantic.BaseModel):
        kind: Literal["test_embed_roundtrip"] = "test_embed_roundtrip"
        model: str
        provider: str
        input_count: int
        output_count: int
        dimensions: int

    telemetry.register_span_data(LocalEmbedSpanData)
    data = LocalEmbedSpanData(
        model="m",
        provider="p",
        input_count=1,
        output_count=1,
        dimensions=8,
    )
    span = telemetry.Span(
        name="embed", data=data, id="span-1", trace_id="trace-1"
    )

    restored = telemetry.Span.model_validate(span.model_dump(mode="json"))

    assert isinstance(restored.data, LocalEmbedSpanData)
    assert restored.data.dimensions == 8


def test_set_attrs(recorder: Recorder) -> None:
    with telemetry.span("s") as span:
        span.set_attrs(a=1)
        span.set_attrs(b=2)
    (ended,) = recorder.ended
    assert isinstance(ended.data, telemetry.CustomSpanData)
    assert ended.data.attrs == {"a": 1, "b": 2}


def test_set_attrs_rejects_framework_spans() -> None:
    with telemetry.span(LocalSpanData()) as span:
        with pytest.raises(TypeError):
            span.set_attrs(a=1)


def test_replay_flag(recorder: Recorder) -> None:
    with telemetry.span("s", replay=True):
        pass
    assert recorder.ended[0].replay


def test_not_set_as_current(recorder: Recorder) -> None:
    with telemetry.span("outer") as outer:
        with telemetry.span("overlapping", set_as_current=False) as overlapping:
            # The span exists and parents normally...
            assert overlapping.parent_id == outer.id
            # ...but is not current: work opened meanwhile parents to
            # the outer span instead.
            assert telemetry.current_span() is outer
            with telemetry.span("child") as child:
                assert child.parent_id == outer.id


def test_out_of_order_close_raises(recorder: Recorder) -> None:
    cm_a = telemetry.span("a")
    cm_b = telemetry.span("b")
    cm_a.__enter__()
    cm_b.__enter__()
    with pytest.raises(RuntimeError, match="closed out of order"):
        cm_a.__exit__(None, None, None)
    # The span was still ended for adapters before raising.
    assert [s.name for s in recorder.ended] == ["a"]
    cm_b.__exit__(None, None, None)


def test_out_of_order_close_names_ended_stale_span(
    recorder: Recorder,
) -> None:
    async def stream() -> AsyncIterator[int]:
        with telemetry.span("stream"):
            yield 0
            yield 1

    async def run() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, _ctx: None)
        with telemetry.span("turn"):
            async for _ in stream():
                break
            gc.collect()
            await asyncio.sleep(0)
            await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="closed out of order") as exc:
        asyncio.run(run())

    message = str(exc.value)
    assert "The current span is 'stream', which has ended." in message
    assert "another task or thread" in message
    assert [s.name for s in recorder.ended] == ["stream", "turn"]
    assert telemetry.current_span() is None


def test_out_of_order_close_in_one_task_claims_no_other_task(
    recorder: Recorder,
) -> None:
    cm_a = telemetry.span("a")
    cm_b = telemetry.span("b")
    cm_c = telemetry.span("c")
    cm_a.__enter__()
    cm_b.__enter__()
    cm_c.__enter__()
    with pytest.raises(RuntimeError, match="closed out of order"):
        cm_b.__exit__(None, None, None)
    cm_c.__exit__(None, None, None)
    with pytest.raises(RuntimeError, match="closed out of order") as exc:
        cm_a.__exit__(None, None, None)

    message = str(exc.value)
    assert "The current span is 'b', which has ended." in message
    assert "it was closed in another task or thread" not in message
    assert [s.name for s in recorder.ended] == ["b", "c", "a"]


def test_failing_adapter_is_isolated(recorder: Recorder) -> None:
    class Broken(_NoopAdapter):
        def on_span_start(self, span: telemetry.Span) -> None:
            raise RuntimeError("adapter bug")

    broken = Broken()
    telemetry.register(broken)
    try:
        with telemetry.span("s"):
            pass
    finally:
        telemetry.unregister(broken)
    # The broken adapter neither killed the span nor the other adapter.
    assert [s.name for s in recorder.ended] == ["s"]


def test_adapter_methods_called() -> None:
    ended: list[str] = []

    class SyncAdapter(_NoopAdapter):
        def on_span_end(self, span: telemetry.Span) -> None:
            ended.append(span.name)

    adapter = SyncAdapter()
    telemetry.register(adapter)
    try:
        with telemetry.span("s"):
            pass
    finally:
        telemetry.unregister(adapter)
    assert ended == ["s"]


# ── Serializable spans + explicit parent ──────────────────────────


def test_explicit_span_parent(recorder: Recorder) -> None:
    with telemetry.span("elsewhere") as elsewhere:
        pass
    with telemetry.span("ambient"):
        with telemetry.span("child", parent=elsewhere) as child:
            # The explicit parent wins over the ambient one...
            assert child.parent_id == elsewhere.id
            assert child.trace_id == elsewhere.trace_id
            # ...and only changes where the span hangs: it is still
            # current inside the block.
            with telemetry.span("grandchild") as grandchild:
                assert grandchild.parent_id == child.id


def test_restored_span_parent_continues_trace(
    recorder: Recorder,
) -> None:
    # "Process one": the span itself is the serializable position.
    with telemetry.span("origin") as origin:
        payload = origin.model_dump(mode="json")

    # "Process two": restore and continue the same trace.
    restored = telemetry.Span.model_validate(payload)
    with telemetry.span("pickup", parent=restored) as pickup:
        assert pickup.trace_id == origin.trace_id
        assert pickup.parent_id == origin.id
        with telemetry.span("nested") as nested:
            assert nested.trace_id == origin.trace_id
            assert nested.parent_id == pickup.id


def test_trace_attrs_propagate_to_children(recorder: Recorder) -> None:
    with telemetry.span("root") as root:
        root.trace_attrs["session.id"] = "s-1"
        with telemetry.span("child") as child:
            # A copy of the parent's attrs at creation time...
            assert child.trace_attrs == {"session.id": "s-1"}
            with telemetry.span("grandchild") as gc:
                assert gc.trace_attrs == {"session.id": "s-1"}
            # ...independent of the parent's dict.
            child.trace_attrs["extra"] = True
        assert root.trace_attrs == {"session.id": "s-1"}
        # Later mutations reach spans created afterwards, not before.
        root.trace_attrs["user.id"] = "u-1"
        with telemetry.span("sibling") as sibling:
            assert sibling.trace_attrs == {
                "session.id": "s-1",
                "user.id": "u-1",
            }
        assert child.trace_attrs == {"session.id": "s-1", "extra": True}


def test_trace_attrs_survive_restore(recorder: Recorder) -> None:
    # "Process one": trace_attrs travel inside the serialized span.
    with telemetry.span("origin") as origin:
        origin.trace_attrs["session.id"] = "s-1"
        payload = origin.model_dump(mode="json")

    # "Process two": children of the restored span inherit them.
    restored = telemetry.Span.model_validate(payload)
    assert restored.trace_attrs == {"session.id": "s-1"}
    with telemetry.span("pickup", parent=restored) as pickup:
        assert pickup.trace_attrs == {"session.id": "s-1"}


def test_use_span_parents_without_lifecycle(
    recorder: Recorder,
) -> None:
    # ``use_span`` is pure context plumbing: no pushes, no timestamps.
    outer = telemetry.create_span("outer")
    with telemetry.use_span(outer):
        assert telemetry.current_span() is outer
        with telemetry.span("child") as child:
            assert child.parent_id == outer.id
            assert child.trace_id == outer.trace_id
    assert telemetry.current_span() is None
    # Only the child was reported; outer was never pushed.
    assert [s.name for s in recorder.started] == ["child"]


def test_span_round_trips_typed_data() -> None:
    class LocalToolSpanData(pydantic.BaseModel):
        kind: Literal["test_tool_roundtrip"] = "test_tool_roundtrip"
        tool_name: str
        tool_call_id: str
        args: dict[str, int]
        result: str | None = None

    telemetry.register_span_data(LocalToolSpanData)
    data = LocalToolSpanData(
        tool_name="lookup", tool_call_id="tc-1", args={"x": 1}
    )
    with telemetry.span(data) as sp:
        sp.data.result = "ok"
    payload = sp.model_dump(mode="json")

    # A bare restore rebuilds the registered data type (matched by the
    # ``kind`` tag serialized in the data), so adapters dispatch on
    # re-pushed spans like live ones.
    restored = telemetry.Span.model_validate(payload)
    assert restored.data == LocalToolSpanData(
        tool_name="lookup",
        tool_call_id="tc-1",
        args={"x": 1},
        result="ok",
    )
    assert restored.id == sp.id
    assert restored.started_at == sp.started_at
    assert restored.ended_at == sp.ended_at


def test_restored_user_span_data() -> None:
    # A user span made with span("name") restores typed...
    with telemetry.span("turn") as sp:
        sp.set_attrs(session="s1")
    restored = telemetry.Span.model_validate(sp.model_dump(mode="json"))
    assert restored.data == telemetry.CustomSpanData(attrs={"session": "s1"})
    restored.set_attrs(extra=1)

    # ...even when its name collides with a framework kind: the type
    # travels in the data, not the span name.
    with telemetry.span("loop_turn") as sp2:
        sp2.set_attrs(foo=1)
    collided = telemetry.Span.model_validate(sp2.model_dump(mode="json"))
    assert collided.data == telemetry.CustomSpanData(attrs={"foo": 1})

    # ...while a user-defined span data type stays a dict on a bare
    # restore (its type isn't in the framework's tagged union);
    # parametrized validation returns the typed form.
    class RetrievalSpanData(pydantic.BaseModel):
        kind: Literal["retrieval"] = "retrieval"
        query: str

    with telemetry.span(RetrievalSpanData(query="q")) as sp3:
        pass
    payload = sp3.model_dump(mode="json")
    bare = telemetry.Span.model_validate(payload)
    assert isinstance(bare.data, dict)
    assert bare.data == {"kind": "retrieval", "query": "q"}
    typed = telemetry.Span[RetrievalSpanData].model_validate(payload)
    assert typed.data == RetrievalSpanData(query="q")

    # A plain dataclass with a ``kind`` ClassVar also works as span
    # data; the ClassVar isn't serialized, so its dump has no tag.
    @dataclasses.dataclass
    class LegacySpanData:
        query: str

        kind: ClassVar[str] = "legacy"

    with telemetry.span(LegacySpanData("q")) as sp4:
        pass
    assert sp4.name == "legacy"
    bare = telemetry.Span.model_validate(sp4.model_dump(mode="json"))
    assert isinstance(bare.data, dict)
    assert bare.data == {"query": "q"}


# ── create_span + push ────────────────────────────────────────────


def test_create_span_reports_nothing(recorder: Recorder) -> None:
    sp = telemetry.create_span("quiet")
    assert sp.started_at is None
    assert sp.ended_at is None
    # Even a push reports nothing before the span started.
    sp.push()
    assert recorder.started == []
    assert recorder.ended == []


def test_push_lifecycle_split_across_pushes(
    recorder: Recorder,
) -> None:
    sp = telemetry.create_span("turn")
    sp.set_attrs(session="s1")
    sp.started_at = telemetry.now_ns()
    sp.push()
    assert [s.name for s in recorder.started] == ["turn"]
    assert recorder.ended == []

    sp.ended_at = telemetry.now_ns()
    sp.push()
    (ended,) = recorder.ended
    assert ended.name == "turn"
    assert ended.ended_at == sp.ended_at


def test_push_snapshots_are_frozen(recorder: Recorder) -> None:
    collector = telemetry.DictAdapter()
    data = LocalSpanData(args={"x": 1})
    with telemetry.use_adapters([collector]):
        sp = telemetry.create_span(data)
        sp.started_at = telemetry.now_ns()
        sp.push()
        # Mutations after a push don't leak into the snapshot.
        sp.data.args = {"x": 2}
    snapshot = collector.spans[sp.id]
    assert isinstance(snapshot.data, LocalSpanData)
    assert snapshot.data.args == {"x": 1}


def test_finished_span_delivered_whole(recorder: Recorder) -> None:
    order: list[str] = []

    class Adapter:
        def on_span_start(self, span: telemetry.Span) -> None:
            order.append(f"start {span.name}")

        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            order.append(f"event {event.name}")

        def on_span_end(self, span: telemetry.Span) -> None:
            order.append(f"end {span.name} error={span.error is not None}")

    # A span that lived elsewhere arrives as one complete record...
    sp = telemetry.create_span("done-elsewhere")
    sp.started_at = telemetry.now_ns()
    sp.events.append(
        telemetry.SpanEvent(
            name="milestone",
            time_ns=telemetry.now_ns(),
            attrs={},
        )
    )
    sp.ended_at = telemetry.now_ns()
    sp.error = telemetry.SpanError(type="E", message="m")
    payload = sp.model_dump(mode="json")

    adapter = Adapter()
    with _registered(adapter):
        # ...and one push fires the full callback sequence.
        telemetry.Span.model_validate(payload).push()

    assert order == [
        "start done-elsewhere",
        "event milestone",
        "end done-elsewhere error=True",
    ]


def test_adapter_view_updated_in_place() -> None:
    starts: list[telemetry.Span] = []
    ends: list[telemetry.Span] = []

    class Holder(_NoopAdapter):
        def on_span_start(self, span: telemetry.Span) -> None:
            starts.append(span)

        def on_span_end(self, span: telemetry.Span) -> None:
            ends.append(span)

    with _registered(Holder()):
        with telemetry.span("s") as sp:
            sp.set_attrs(a=1)

    # The adapter holds one object across callbacks; by span end it
    # shows the final data, like the live object it used to be handed.
    (start_view,) = starts
    (end_view,) = ends
    assert start_view is end_view
    assert isinstance(end_view.data, telemetry.CustomSpanData)
    assert end_view.data.attrs == {"a": 1}
    assert end_view.ended_at is not None


def test_repush_after_end_redelivers(recorder: Recorder) -> None:
    with telemetry.span("s") as sp:
        pass
    assert [s.name for s in recorder.ended] == ["s"]
    # Re-pushing a completed span re-delivers it whole (the durable
    # re-emission path); dedup belongs to the backend, keyed on id.
    sp.push()
    assert [s.name for s in recorder.started] == ["s", "s"]
    assert [s.name for s in recorder.ended] == ["s", "s"]
    assert recorder.ended[0].id == recorder.ended[1].id


# ── Context adapters ──────────────────────────────────────────────


def test_use_adapters_reroutes_pushes(recorder: Recorder) -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("inside") as sp:
            sp.events.append(
                telemetry.SpanEvent(
                    name="milestone",
                    time_ns=telemetry.now_ns(),
                    attrs={},
                )
            )
            sp.push()
    # Global adapters saw nothing; the block adapter kept the latest snapshot.
    assert recorder.started == []
    assert recorder.ended == []
    (snapshot,) = collector.spans.values()
    assert snapshot.name == "inside"
    assert snapshot.ended_at is not None
    assert [e.name for e in snapshot.events] == ["milestone"]
    # Outside the context pushes reach registered adapters again.
    with telemetry.span("outside"):
        pass
    assert [s.name for s in recorder.ended] == ["outside"]


def test_use_adapters_empty_disables_recording(recorder: Recorder) -> None:
    clock_calls = 0

    def clock() -> int:
        nonlocal clock_calls
        clock_calls += 1
        return 1

    class CountingRandom(random.Random):
        def __init__(self) -> None:
            super().__init__(7)
            self.calls = 0

        def getrandbits(self, k: int) -> int:
            self.calls += 1
            return super().getrandbits(k)

    rng = CountingRandom()
    with (
        telemetry.use_adapters([]),
        telemetry.use_time(clock),
        use_random(rng),
    ):
        assert not telemetry.is_enabled()
        with telemetry.span("inside") as sp:
            pass
    assert sp.id == ""
    assert clock_calls == 0
    assert rng.calls == 0
    assert recorder.ended == []


def test_use_adapters_nesting(recorder: Recorder) -> None:
    outer = telemetry.DictAdapter()
    inner = telemetry.DictAdapter()
    with telemetry.use_adapters([outer]):
        with telemetry.span("outer-before"):
            pass
        with telemetry.use_adapters([inner]):
            with telemetry.span("inner"):
                pass
        with telemetry.span("outer-after"):
            pass
    with telemetry.span("global"):
        pass
    assert [s.name for s in outer.finished_spans] == [
        "outer-before",
        "outer-after",
    ]
    assert [s.name for s in inner.finished_spans] == ["inner"]
    assert [s.name for s in recorder.ended] == ["global"]


def test_use_adapters_flush() -> None:
    flushed: list[str] = []

    class BufferingAdapter(telemetry.InlineAdapter):
        def __init__(self, label: str) -> None:
            self.label = label

        def flush(self, timeout: float | None = None) -> bool:
            flushed.append(self.label)
            return True

    global_adapter = BufferingAdapter("global")
    block_adapter = BufferingAdapter("block")
    with _registered(global_adapter):
        with telemetry.use_adapters([block_adapter]):
            assert telemetry.flush() is True
        assert flushed == ["block"]
        assert telemetry.flush() is True
        assert flushed == ["block", "global"]


def test_use_adapters_register_inside_block(recorder: Recorder) -> None:
    scoped = telemetry.DictAdapter()
    extra = telemetry.DictAdapter()
    try:
        with telemetry.use_adapters([scoped]):
            telemetry.register(extra)
            with telemetry.span("in-block"):
                pass
        with telemetry.span("after-block"):
            pass
    finally:
        telemetry.unregister(extra)
    assert [s.name for s in scoped.finished_spans] == ["in-block"]
    assert [s.name for s in extra.finished_spans] == ["after-block"]
    assert [s.name for s in recorder.ended] == ["after-block"]


def test_use_adapters_deduplicates_and_copies_entries() -> None:
    seen: list[str] = []

    @telemetry.adapter
    def log_end(span: telemetry.Span) -> Generator[None, Any, None]:
        while (yield) is not None:
            pass
        seen.append(span.name)

    entries: list[telemetry.AdapterProtocol] = [log_end, log_end]
    scope = telemetry.use_adapters(entries)
    entries.clear()
    with scope, telemetry.span("once"):
        pass
    assert seen == ["once"]

    gen_scope = telemetry.use_adapters(a for a in [log_end])
    with gen_scope, telemetry.span("first"):
        pass
    with gen_scope, telemetry.span("second"):
        pass
    assert seen == ["once", "first", "second"]


def test_use_adapters_validation() -> None:
    class AsyncAdapter:
        async def on_span_start(self, span: telemetry.Span) -> None: ...
        async def on_span_event(
            self, span: telemetry.Span, event: telemetry.SpanEvent
        ) -> None: ...
        async def on_span_end(self, span: telemetry.Span) -> None: ...

    bad_async: Any = [AsyncAdapter()]
    bad_empty: Any = [object()]
    bad_none: Any = None
    bad_single: Any = telemetry.DictAdapter()

    for bad in (bad_async, bad_empty):
        with pytest.raises(TypeError, match="anyspan\\.use_adapters"):
            telemetry.use_adapters(bad)
    for bad in (bad_none, bad_single):
        with pytest.raises(TypeError):
            telemetry.use_adapters(bad)


def test_use_adapters_decorates_def_and_async_def(recorder: Recorder) -> None:
    collector = telemetry.DictAdapter()

    @telemetry.use_adapters([collector])
    def sync_work(label: str) -> None:
        with telemetry.span(label):
            pass

    @telemetry.use_adapters([collector])
    async def async_work(label: str) -> None:
        await asyncio.sleep(0)
        with telemetry.span(label):
            pass

    sync_work("sync-1")
    sync_work("sync-2")
    asyncio.run(async_work("async-1"))
    asyncio.run(async_work("async-2"))
    with telemetry.span("outside"):
        pass

    assert [s.name for s in collector.finished_spans] == [
        "sync-1",
        "sync-2",
        "async-1",
        "async-2",
    ]
    assert [s.name for s in recorder.ended] == ["outside"]


def test_dict_adapter_copies_and_finished_order() -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("outer") as outer:
            outer.set_attrs(step="start")
            with telemetry.span("inner") as inner:
                inner.add_event("e1")
                inner.add_event("e2")
                inner.push()
                after_events = collector.spans[inner.id]
                inner.set_attrs(step="mutated")
            assert isinstance(after_events.data, telemetry.CustomSpanData)
            assert after_events.data.attrs == {}
            assert [e.name for e in after_events.events] == ["e1", "e2"]
        outer.set_attrs(step="after-end")
        # Stored snapshot from span end is unaffected by later mutations.
        stored_end = collector.spans[outer.id]
        assert isinstance(stored_end.data, telemetry.CustomSpanData)
        assert stored_end.data.attrs == {"step": "start"}
        # Re-pushing a finished span does not duplicate it in finished_spans.
        outer.push()

    assert [s.name for s in collector.finished_spans] == ["inner", "outer"]
    assert stored_end.data.attrs == {"step": "start"}
    latest = collector.spans[outer.id]
    assert isinstance(latest.data, telemetry.CustomSpanData)
    assert latest.data.attrs == {"step": "after-end"}


def test_push_all_into_use_adapters_block(recorder: Recorder) -> None:
    source = telemetry.DictAdapter()
    target = telemetry.DictAdapter()
    with telemetry.use_adapters([source]):
        with telemetry.span("parent"):
            with telemetry.span("child"):
                pass
    payload = [s.model_dump(mode="json") for s in source.finished_spans]

    with telemetry.use_adapters([target]):
        telemetry.push_all(payload)

    assert [s.name for s in target.finished_spans] == ["child", "parent"]
    assert recorder.ended == []


def test_dict_adapter_ships_to_adapters_exactly_as_pushed(
    recorder: Recorder,
) -> None:
    # The durable-body pattern: collect inside, re-push from a "step".
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("outer"):
            with telemetry.span("inner"):
                pass
    payload = [s.model_dump(mode="json") for s in collector.spans.values()]

    for item in payload:
        telemetry.Span.model_validate(item).push()

    assert {s.name for s in recorder.ended} == {"outer", "inner"}
    inner = next(s for s in recorder.ended if s.name == "inner")
    outer = next(s for s in recorder.ended if s.name == "outer")
    assert inner.parent_id == outer.id
    assert inner.trace_id == outer.trace_id


def test_push_never_raises(recorder: Recorder) -> None:
    class BrokenAdapter(telemetry.InlineAdapter):
        def on_span_start(self, span: telemetry.Span) -> None:
            raise RuntimeError("adapter bug")

        def on_span_end(self, span: telemetry.Span) -> None:
            raise RuntimeError("adapter bug")

    with telemetry.use_adapters([BrokenAdapter()]):
        with telemetry.span("s"):
            pass  # both pushes hit the broken adapter; neither raises


# ── span/trace ids ────────────────────────────────────────────────


def test_ids_deterministic_under_use_random() -> None:
    def run() -> tuple[str, str, str]:
        with use_random(random.Random(7)):
            with telemetry.span("outer") as outer:
                with telemetry.span("inner") as inner:
                    pass
        return outer.trace_id, outer.id, inner.id

    # The replay contract: re-running the same work under the same
    # random source re-emits spans with identical identities.
    assert run() == run()


# ── @adapter on a class ──────────────────────────────────────────


def test_adapter_class_driven() -> None:
    @telemetry.adapter
    class Vendor:
        def __init__(self) -> None:
            self.log: list[str] = []  # vendor-specific state

        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            if span.name == "boring":
                return  # opt out before the first yield
            self.log.append(f"start {span.name}")
            while (ev := (yield)) is not None:
                self.log.append(f"event {ev.name}")
            self.log.append(f"end {span.name}")

    vendor = Vendor()
    with _registered(vendor):
        with telemetry.span("boring"):
            pass
        with telemetry.span("outer") as outer:
            with telemetry.span("inner"):
                pass
            _add_event(outer, "milestone")

    # The mixed-in driver ran one generator frame per span, with the
    # same semantics as decorating a free-standing function.
    assert vendor.log == [
        "start outer",
        "start inner",
        "end inner",
        "event milestone",
        "end outer",
    ]


def test_adapter_class_keeps_identity() -> None:
    @telemetry.adapter
    class Vendor:
        """Vendor bridge."""

        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass

    assert Vendor.__name__ == "Vendor"
    assert Vendor.__qualname__.endswith("Vendor")
    assert Vendor.__doc__ == "Vendor bridge."
    assert isinstance(Vendor(), telemetry.InlineAdapter)


def test_adapter_decorated_class_supports_subclassing() -> None:
    log: list[str] = []

    @telemetry.adapter
    class Base:
        def label(self, span: telemetry.Span) -> str:
            return span.name

        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass
            log.append(f"end {self.label(span)}")

    class Enriched(Base):
        def label(self, span: telemetry.Span) -> str:
            return f"enriched:{span.name}"

    # A subclass of a decorated class inherits the driver; no second
    # decoration needed.
    with _registered(Enriched()):
        with telemetry.span("s"):
            pass

    assert log == ["end enriched:s"]


def test_adapter_class_requires_generator_call() -> None:
    class NoCall:
        pass

    class PlainCall:
        def __call__(self, span: telemetry.Span) -> None:
            pass

    bad_classes: list[Any] = [NoCall, PlainCall]
    for bad in bad_classes:
        with pytest.raises(TypeError, match="generator method"):
            telemetry.adapter(bad)


def test_adapter_rejects_double_decoration() -> None:
    @telemetry.adapter
    class Vendor:
        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass

    with pytest.raises(TypeError, match="already an adapter"):
        telemetry.adapter(Vendor)


def test_register_rejects_undecorated_class() -> None:
    class Vendor:
        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass

    with pytest.raises(TypeError, match="@adapter"):
        telemetry.register(Vendor())


def test_adapter_defaults_are_noops(recorder: Recorder) -> None:
    # A bare _AdapterMixin (its defaults) is valid: no per-span
    # frames.
    with _registered(_AdapterMixin()):
        with telemetry.span("s") as sp:
            _add_event(sp, "e")
    assert [s.name for s in recorder.ended] == ["s"]


def test_hook_override_composes_with_super() -> None:
    log: list[str] = []

    @telemetry.adapter
    class Both:
        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass
            log.append(f"frame end {span.name}")

        def on_span_end(self, span: telemetry.Span, /) -> None:
            log.append(f"hook end {span.name}")
            # Overriding a hook replaces the driver for that phase;
            # super() plugs it back in (the mixin sits after this
            # class in the MRO; static checkers can't see it).
            super().on_span_end(  # type: ignore[misc]  # ty: ignore[unresolved-attribute]
                span
            )

    with _registered(Both()):
        with telemetry.span("s"):
            pass

    assert log == ["hook end s", "frame end s"]


def test_decorated_class_state_cannot_collide_with_driver() -> None:
    @telemetry.adapter
    class Clashy:
        def __init__(self) -> None:
            self._live = "mine"  # same name the driver mangles away
            self.ended: list[str] = []

        def __call__(self, span: telemetry.Span) -> Generator[None, Any, None]:
            while (yield) is not None:
                pass
            self.ended.append(span.name)

    clashy = Clashy()
    with _registered(clashy):
        with telemetry.span("s"):
            pass
    assert clashy.ended == ["s"]
    assert clashy._live == "mine"


def test_adapter_function_returns_adapter() -> None:
    @telemetry.adapter
    def vendor(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (yield) is not None:
            pass

    assert isinstance(vendor, telemetry.InlineAdapter)
    assert "adapter" in repr(vendor)


# ── @adapter on a function ────────────────────────────────────────


def test_adapter_locals_across_yield() -> None:
    events: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        name = span.name  # local state, no bookkeeping dict
        events.append(f"start {name}")
        while (yield) is not None:
            pass
        assert span.ended_at is not None
        assert isinstance(span.data, telemetry.CustomSpanData)
        events.append(f"end {name} a={span.data.attrs.get('a')}")

    with _registered(adapter):
        with telemetry.span("outer") as outer:
            with telemetry.span("inner") as inner:
                inner.set_attrs(a=1)
            outer.set_attrs(a=2)

    # One generator frame per live span, each resumed at its own
    # span's end with the final data visible after the yield.
    assert events == [
        "start outer",
        "start inner",
        "end inner a=1",
        "end outer a=2",
    ]


def test_adapter_reads_error_after_loop() -> None:
    seen: list[telemetry.SpanError | None] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (yield) is not None:
            pass
        # A failed span ends the loop like any other: the failure is
        # data on the span, never a live exception (the span may have
        # failed in another process).
        seen.append(span.error)

    error = ValueError("boom")
    with _registered(adapter):
        with pytest.raises(ValueError) as excinfo:
            with telemetry.span("failing"):
                raise error
        # The app still gets the original exception...
        assert excinfo.value is error
        # ...and the bridge saw its serializable record.
        assert seen == [telemetry.SpanError(type="ValueError", message="boom")]

        with telemetry.span("fine"):
            pass
        assert seen[-1] is None


def test_adapter_opt_out_before_yield(recorder: Recorder) -> None:
    ended: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        if span.name == "boring":
            return
        while (yield) is not None:
            pass
        ended.append(span.name)

    with _registered(adapter):
        with telemetry.span("boring"):
            pass
        with telemetry.span("interesting"):
            pass

    assert ended == ["interesting"]
    assert [s.name for s in recorder.ended] == ["boring", "interesting"]


def test_adapter_failures_isolated(recorder: Recorder) -> None:
    @telemetry.adapter
    def broken_before(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        raise RuntimeError("pre-yield bug")
        while (yield) is not None:
            pass

    @telemetry.adapter
    def broken_after(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (yield) is not None:
            pass
        raise RuntimeError("post-loop bug")

    @telemetry.adapter
    def yields_after_end(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (yield) is not None:
            pass
        yield  # one yield too many: span already ended

    with _registered(broken_before):
        with _registered(broken_after):
            with _registered(yields_after_end):
                with telemetry.span("s"):
                    pass

    # None of the broken generators killed the span or other adapters.
    assert [s.name for s in recorder.ended] == ["s"]


def test_adapter_rejects_plain_functions() -> None:
    def not_a_generator(span: telemetry.Span) -> None:
        pass

    fn: Any = not_a_generator
    with pytest.raises(TypeError, match="generator function"):
        telemetry.adapter(fn)


def test_adapter_events_live_loop() -> None:
    seen: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        vendor = f"vendor:{span.name}"  # frame-local state
        while (ev := (yield)) is not None:
            # Delivered live, while the span is still open.
            assert span.ended_at is None
            seen.append(f"{vendor} event {ev.name}")
        assert isinstance(span.data, telemetry.CustomSpanData)
        seen.append(f"{vendor} end a={span.data.attrs.get('a')}")

    with _registered(adapter):
        with telemetry.span("s") as sp:
            _add_event(sp, "one")
            _add_event(sp, "two")
            sp.set_attrs(a=1)

    assert seen == [
        "vendor:s event one",
        "vendor:s event two",
        "vendor:s end a=1",
    ]


def test_adapter_error_reaches_loop() -> None:
    seen: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (ev := (yield)) is not None:
            seen.append(ev.name)
        if span.error is not None:
            seen.append(f"error {span.error.message}")

    with _registered(adapter):
        with pytest.raises(ValueError, match="boom"):
            with telemetry.span("failing") as sp:
                _add_event(sp, "one")
                raise ValueError("boom")

    # Events delivered live, the error read after the loop ends.
    assert seen == ["one", "error boom"]


def test_adapter_early_finish_opts_out(
    recorder: Recorder,
) -> None:
    seen: list[str] = []
    ended: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        ev = yield  # handle one event, then finish
        assert ev is not None
        seen.append(ev.name)
        ended.append(span.name)

    with _registered(adapter):
        with telemetry.span("s") as sp:
            _add_event(sp, "one")
            _add_event(sp, "two")

    # Finishing mid-span opted out of the rest: the second event and
    # the span end were skipped, and nothing blew up.
    assert seen == ["one"]
    assert ended == ["s"]
    assert [s.name for s in recorder.ended] == ["s"]


def test_adapter_raising_event_handler_isolated(
    recorder: Recorder,
) -> None:
    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        while (yield) is not None:
            raise RuntimeError("event bug")

    with _registered(adapter):
        with telemetry.span("s") as sp:
            _add_event(sp, "one")
            _add_event(sp, "two")  # generator already dead: skipped

    assert [s.name for s in recorder.ended] == ["s"]


def test_adapter_drain_loop() -> None:
    order: list[str] = []

    @telemetry.adapter
    def adapter(
        span: telemetry.Span,
    ) -> Generator[None, Any, None]:
        order.append("start")
        while (yield) is not None:
            pass  # a bridge that doesn't react to events drains them
        # The events are still on the span at end, with timestamps.
        order.append(f"end events={[e.name for e in span.events]}")

    with _registered(adapter):
        with telemetry.span("s") as sp:
            _add_event(sp, "one")
            order.append("event added")

    assert order == ["start", "event added", "end events=['one']"]


# ── span events ───────────────────────────────────────────────────


def test_events_appended_and_stamped(recorder: Recorder) -> None:
    with telemetry.span("s") as sp:
        first = _add_event(sp, "first", a=1)
        second = _add_event(sp, "second")

    assert sp.events == [first, second]
    assert first.name == "first"
    assert first.attrs == {"a": 1}
    assert second.attrs == {}
    # Stamps from the ambient clock, in append order.
    assert sp.started_at is not None
    assert sp.ended_at is not None
    assert sp.started_at <= first.time_ns <= second.time_ns
    assert second.time_ns <= sp.ended_at


def test_unpushed_events_delivered_by_end_push(
    recorder: Recorder,
) -> None:
    seen: list[str] = []

    class EventAdapter(_NoopAdapter):
        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            seen.append(event.name)

    with _registered(EventAdapter()):
        with telemetry.span("s") as sp:
            # Appended but never pushed: the context manager's end
            # push carries it — nothing is lost, just delivered late.
            sp.events.append(
                telemetry.SpanEvent(
                    name="quiet",
                    time_ns=telemetry.now_ns(),
                    attrs={},
                )
            )

    assert seen == ["quiet"]
    (ended,) = recorder.ended
    assert [e.name for e in ended.events] == ["quiet"]


def test_span_event_dispatched_live_to_multiple_adapters(
    recorder: Recorder,
) -> None:
    seen: list[tuple[str, str, bool]] = []

    class FirstAdapter(_NoopAdapter):
        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            seen.append(("first", event.name, span.ended_at is None))

    class SecondAdapter(_NoopAdapter):
        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            seen.append(("second", event.name, span.ended_at is None))

    with _registered(FirstAdapter()), _registered(SecondAdapter()):
        with telemetry.span("s") as sp:
            _add_event(sp, "milestone")

    # Both handlers saw the event while the span was still live; the
    # recorder (no-op on_span_event) stayed out of the way.
    assert seen == [
        ("first", "milestone", True),
        ("second", "milestone", True),
    ]
    assert [s.name for s in recorder.ended] == ["s"]


def test_span_event_raising_handler_isolated(
    recorder: Recorder,
) -> None:
    seen: list[str] = []

    class Broken(_NoopAdapter):
        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            raise RuntimeError("adapter bug")

    class Fine(_NoopAdapter):
        def on_span_event(
            self,
            span: telemetry.Span,
            event: telemetry.SpanEvent,
        ) -> None:
            seen.append(event.name)

    # Broken registers first: it must not stop dispatch to Fine.
    with _registered(Broken()), _registered(Fine()):
        with telemetry.span("s") as sp:
            event = _add_event(sp, "milestone")

    assert seen == ["milestone"]
    assert sp.events == [event]
    assert [s.name for s in recorder.ended] == ["s"]


# ── noop spans (telemetry off) ───────────────────────────────────


def test_span_without_adapters_is_noop() -> None:
    with telemetry.span("outer") as sp:
        assert sp.id == ""
        assert sp.trace_id == ""
        assert sp.parent_id is None
        assert sp.started_at is None
        # Never current: nothing to parent under.
        assert telemetry.current_span() is None
        # Attribute writes still work; they are just never observed.
        sp.set_attrs(b=2)
        event = sp.add_event("milestone", c=3)
    assert event.name == "milestone"
    assert event.time_ns == 0
    assert event.attrs == {"c": 3}
    assert sp.events == [event]
    assert sp.ended_at is None


def test_noop_span_reraises_without_recording() -> None:
    with pytest.raises(ValueError, match="boom"):
        with telemetry.span("s") as sp:
            raise ValueError("boom")
    assert sp.error is None


def test_no_clock_reads_without_adapters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden() -> int:
        raise AssertionError("clock read while telemetry is off")

    monkeypatch.setattr(time, "time_ns", forbidden)
    # The durable-execution contract: unused telemetry makes no
    # non-deterministic calls, so no use_time setup is needed.
    with telemetry.span("outer") as sp:
        sp.add_event("milestone")
        sp.push()
        with telemetry.span(LocalSpanData()):
            pass


def test_no_rng_draws_without_adapters() -> None:
    def id_after_spans(spans: int) -> str:
        with use_random(random.Random(7)):
            for _ in range(spans):
                with telemetry.span("s"):
                    pass
            return ids.generate_id()

    # Noop spans consume nothing from the ambient random source, so
    # ids drawn afterwards are unaffected by how many spans opened.
    assert id_after_spans(0) == id_after_spans(5)


def test_use_adapters_keeps_spans_live_without_registered_adapters() -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("s") as sp:
            pass
    assert sp.id
    assert [s.name for s in collector.finished_spans] == ["s"]


# ── use_time ──────────────────────────────────────────────────────


def _ticking_clock(now_ns: int, tick_ns: int = 10) -> Callable[[], int]:
    """Deterministic clock: each reading ticks forward by ``tick_ns``."""

    def time_ns() -> int:
        nonlocal now_ns
        now_ns += tick_ns
        return now_ns

    return time_ns


def _stamps() -> tuple[int | None, int, int | None]:
    with telemetry.span("s") as sp:
        event = _add_event(sp, "milestone")
    return sp.started_at, event.time_ns, sp.ended_at


def test_use_time_overrides_and_restores(recorder: Recorder) -> None:
    # A ticking clock gives a deterministic timestamp sequence; the
    # override drives started_at, event stamps, and ended_at alike.
    with telemetry.use_time(_ticking_clock(1_000)):
        first = _stamps()
    with telemetry.use_time(_ticking_clock(1_000)):
        second = _stamps()

    assert first == second == (1_010, 1_020, 1_030)

    # Restored on exit -- back to the wall clock.
    with telemetry.span("s") as sp:
        pass
    assert sp.started_at is not None
    assert sp.started_at > 1_030


def test_use_time_decorator_shares_the_clock_across_calls(
    recorder: Recorder,
) -> None:
    # Works as a decorator; the clock is shared across
    # calls, so the second call continues where the first left off.
    @telemetry.use_time(_ticking_clock(1_000))
    def run() -> tuple[int | None, int, int | None]:
        return _stamps()

    assert run() == (1_010, 1_020, 1_030)
    assert run() == (1_040, 1_050, 1_060)


def test_use_time_accepts_time_time_ns(recorder: Recorder) -> None:
    before = time.time_ns()
    with telemetry.use_time(time.time_ns):
        with telemetry.span("s") as sp:
            pass
    assert sp.started_at is not None
    assert sp.ended_at is not None
    assert before <= sp.started_at <= sp.ended_at <= time.time_ns()


# ── Sugar: stamps, add_event, is_enabled, shipping helpers ────────


def test_use_span_accepts_none(recorder: Recorder) -> None:
    # "no span" is a normal state in gated instrumentation; None means
    # no reparenting, no separate code path at the callsite.
    with telemetry.use_span(None):
        assert telemetry.current_span() is None
        with telemetry.span("child") as child:
            pass
    assert child.parent_id is None


def test_is_enabled_reflects_use_adapters_and_registered() -> None:
    # No adapters registered here (no recorder fixture).
    assert not telemetry.is_enabled()
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        assert telemetry.is_enabled()
        with telemetry.use_adapters([]):
            assert not telemetry.is_enabled()
        assert telemetry.is_enabled()
    assert not telemetry.is_enabled()


def test_is_enabled_with_adapter_registered(recorder: Recorder) -> None:
    assert telemetry.is_enabled()


def test_stamp_start_and_end(recorder: Recorder) -> None:
    clock = _ticking_clock(100)
    with telemetry.use_time(clock):
        sp = telemetry.create_span("turn").stamp_start()
        assert sp.started_at == 110
        assert sp.stamp_end(error=ValueError("boom")) is sp
    assert sp.ended_at == 120
    assert sp.error == telemetry.SpanError(type="ValueError", message="boom")
    # Stamps only write fields; nothing was pushed.
    assert recorder.started == []

    # A SpanError passes through as-is; error=None keeps an existing one.
    err = telemetry.SpanError(type="TurnError", message="m")
    sp2 = telemetry.create_span("t").stamp_start()
    sp2.stamp_end(error=err)
    assert sp2.error is err
    sp2.stamp_end()
    assert sp2.error is err


def test_stamp_start_and_end_noop_reads_no_clock() -> None:
    assert not telemetry.is_enabled()

    def forbid_clock() -> int:
        raise AssertionError("clock must not be read when recording is off")

    with telemetry.use_time(forbid_clock):
        sp = telemetry.create_span("x")
        assert sp.stamp_start() is sp
        assert sp.stamp_end() is sp
        sp.push()

    assert sp.id == ""
    assert sp.started_at is None
    assert sp.ended_at is None

    collector = telemetry.DictAdapter()
    with (
        telemetry.use_adapters([collector]),
        telemetry.use_time(_ticking_clock(100)),
    ):
        live = telemetry.create_span("x").stamp_start().stamp_end()
        live.push()

    assert live.started_at == 110
    assert live.ended_at == 120
    assert [s.name for s in collector.finished_spans] == ["x"]


def test_add_event_appends_without_pushing() -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("s") as sp:
            event = sp.add_event("cache_hit", {"cache.key": "k"}, size=3)
            assert event.attrs == {"cache.key": "k", "size": 3}
            assert sp.events == [event]
            # Append only: the latest snapshot (from the start push)
            # doesn't have it yet.
            assert collector.spans[sp.id].events == []
    # The end push delivered it.
    assert [e.name for e in collector.spans[sp.id].events] == ["cache_hit"]


def test_dict_adapter_finished_spans_and_push_all(
    recorder: Recorder,
) -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]):
        with telemetry.span("done"):
            pass
        dangling = telemetry.create_span("open").stamp_start()
        dangling.push()
    # Only complete records are safe to ship.
    assert [s.name for s in collector.finished_spans] == ["done"]

    # The ship step: re-deliver dumped payloads where the adapters are.
    payload = [s.model_dump(mode="json") for s in collector.finished_spans]
    telemetry.push_all(payload)
    assert [s.name for s in recorder.started] == ["done"]
    assert [s.name for s in recorder.ended] == ["done"]

    # Live spans are accepted alongside dumped ones.
    telemetry.push_all([dangling.stamp_end()])
    assert [s.name for s in recorder.ended] == ["done", "open"]


def test_attribute_mappings_for_dotted_names(
    recorder: Recorder,
) -> None:
    # Viewer attribute names ("session.id") aren't valid keywords, so
    # set_attrs() merges a positional mapping with keywords.
    with telemetry.span("generate_title") as sp:
        sp.set_attrs({"session.id": "s1"}, model="haiku")
        sp.set_attrs({"output.value": "t"}, plain=1)
    assert sp.data.attrs == {
        "session.id": "s1",
        "model": "haiku",
        "output.value": "t",
        "plain": 1,
    }


class _TaskGroup:
    """Sync test twin: execute each child inline in its parent's context."""

    def start_soon(self, fn: Callable[[], None]) -> None:
        fn()


@contextlib.contextmanager
def _task_group() -> Generator[_TaskGroup, None, None]:
    yield _TaskGroup()
