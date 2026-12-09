"""Live objects stay in one world; only records and parent metadata cross."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator
from typing import Any, get_type_hints

import pytest

import anyspan as aio
from anyspan import _async, data, sync


@pytest.mark.anyio
async def test_worlds_have_separate_registries_sinks_and_current_spans() -> (
    None
):
    assert aio.__all__ == sync.__all__
    assert not isinstance(
        sync.Span(
            name="sync", data=data.CustomSpanData(attrs={}), id="", trace_id=""
        ),
        aio.Span,
    )
    assert not hasattr(data.SpanRecord, "push")
    assert not aio.is_enabled() and not sync.is_enabled()
    async_sink = aio.DictSink()
    sync_sink = sync.DictSink()
    async with aio.use_sink(async_sink):
        assert aio.is_enabled() and not sync.is_enabled()
        assert not sync.create_span("disabled").id
        with sync.use_sink(sync_sink):
            async with aio.span("parent") as parent:
                parent.trace_attrs["shared"] = "metadata"
                assert sync.current_span() is None
                with sync.span("child") as child:
                    assert aio.current_span() is parent
                    assert sync.current_span() is child
                    assert child.parent_id == parent.id
                    assert child.trace_id == parent.trace_id
                    assert child.trace_attrs == parent.trace_attrs
                    child.trace_attrs["shared"] = "independent copy"
                assert sync.current_span() is None
            with sync.span("parent") as parent_sync:
                assert aio.current_span() is None
                async with aio.span("child") as child_async:
                    assert sync.current_span() is parent_sync
                    assert child_async.parent_id == parent_sync.id
                    assert child_async.trace_id == parent_sync.trace_id
    assert [span.name for span in async_sink.finished_spans] == [
        "parent",
        "child",
    ]
    assert [span.name for span in sync_sink.finished_spans] == [
        "child",
        "parent",
    ]
    assert aio.current_span() is None
    assert sync.current_span() is None
    assert not aio.is_enabled() and not sync.is_enabled()

    async_adapter = aio.AdapterMixin()
    sync_adapter = sync.AdapterMixin()
    aio.register(async_adapter)
    try:
        assert aio.is_enabled() and not sync.is_enabled()
    finally:
        aio.unregister(async_adapter)
    sync.register(sync_adapter)
    try:
        assert sync.is_enabled() and not aio.is_enabled()
    finally:
        sync.unregister(sync_adapter)


@pytest.mark.anyio
async def test_stored_spans_move_as_data_not_live_objects() -> None:
    async_sink = aio.DictSink()
    sync_sink = sync.DictSink()
    async with aio.use_sink(async_sink), aio.span("stored") as original:
        original.set_attrs(answer=42)
        original.add_event("ready")
    converted = sync.Span.model_validate(original.model_dump())
    assert converted.model_dump() == original.model_dump()
    assert isinstance(converted, sync.Span)
    assert not isinstance(converted, aio.Span)
    with sync.use_sink(sync_sink):
        converted.push()
        sync.push_all([original.model_dump()])
    async with aio.use_sink(async_sink):
        await aio.push_all([converted.model_dump()])
    assert sync_sink.finished_spans[0].model_dump() == original.model_dump()
    assert async_sink.finished_spans[0].model_dump() == original.model_dump()


@pytest.mark.anyio
async def test_mixing_raises_world_named_type_errors() -> None:
    wrong_async: Any = sync.AdapterMixin()
    wrong_sync: Any = aio.AdapterMixin()
    with pytest.raises(TypeError, match=r"anyspan.register"):
        aio.register(wrong_async)
    with pytest.raises(TypeError, match=r"anyspan.sync.register"):
        sync.register(wrong_sync)

    def blocking(span: sync.Span) -> Generator[None, Any, None]:
        yield

    async def asynchronous(span: aio.Span) -> AsyncGenerator[None, Any]:
        yield

    wrong_generator: Any = blocking
    with pytest.raises(TypeError, match=r"anyspan.adapter"):
        aio.adapter(wrong_generator)
    wrong_generator = asynchronous
    with pytest.raises(TypeError, match=r"anyspan.sync.adapter"):
        # Exercise rejection of an async generator in the blocking API.
        sync.adapter(wrong_generator)  # ty: ignore[no-matching-overload]

    class Blocking:
        __call__ = blocking

    class Asynchronous:
        __call__ = asynchronous

    wrong_class: Any = Blocking
    with pytest.raises(TypeError, match=r"anyspan.adapter"):
        aio.adapter(wrong_class)
    wrong_class = Asynchronous
    with pytest.raises(TypeError, match=r"anyspan.sync.adapter"):
        # Exercise rejection of an async adapter class in the blocking API.
        sync.adapter(wrong_class)  # ty: ignore[no-matching-overload]

    wrong_sink: Any = sync.DictSink()
    with pytest.raises(TypeError, match=r"anyspan.use_sink"):
        async with aio.use_sink(wrong_sink):
            pass
    wrong_sink = aio.DictSink()
    with pytest.raises(TypeError, match=r"anyspan.sync.use_sink"):
        # Exercise rejection of an async sink in the blocking API.
        with sync.use_sink(wrong_sink):  # ty: ignore[invalid-argument-type]
            pass

    # Validate parents even when that world's telemetry is disabled.
    async_span: Any = aio.Span(
        name="async",
        data=data.CustomSpanData(attrs={}),
        id="a",
        trace_id="t",
    )
    sync_span: Any = sync.Span(
        name="sync",
        data=data.CustomSpanData(attrs={}),
        id="s",
        trace_id="t",
    )
    with pytest.raises(TypeError, match=r"anyspan.create_span"):
        aio.create_span("bad", parent=sync_span)
    with pytest.raises(TypeError, match=r"anyspan.sync.create_span"):
        sync.create_span("bad", parent=async_span)
    with pytest.raises(TypeError, match=r"anyspan.use_span"):
        async with aio.use_span(sync_span):
            pass
    with pytest.raises(TypeError, match=r"anyspan.sync.use_span"):
        with sync.use_span(async_span):
            pass
    with pytest.raises(TypeError, match=r"anyspan.push_all"):
        await aio.push_all([sync_span])
    with pytest.raises(TypeError, match=r"anyspan.sync.push_all"):
        sync.push_all([async_span])


@pytest.mark.anyio
async def test_callbacks_and_generator_entrypoints_are_resolved_at_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    @aio.adapter
    class AsyncVendor:
        async def __call__(self, span: aio.Span) -> AsyncGenerator[None, Any]:
            seen.append("old async")
            while (yield) is not None:
                pass

    @sync.adapter
    class BlockingVendor:
        def __call__(self, span: sync.Span) -> Generator[None, Any, None]:
            seen.append("old sync")
            while (yield) is not None:
                pass

    async def asynchronous(
        self: object, span: aio.Span
    ) -> AsyncGenerator[None, Any]:
        seen.append("new async")
        while (yield) is not None:
            pass

    def blocking(self: object, span: sync.Span) -> Generator[None, Any, None]:
        seen.append("new sync")
        while (yield) is not None:
            pass

    async_adapter = AsyncVendor()
    sync_adapter = BlockingVendor()
    aio.register(async_adapter)
    sync.register(sync_adapter)
    try:
        monkeypatch.setattr(AsyncVendor, "__call__", asynchronous)
        monkeypatch.setattr(BlockingVendor, "__call__", blocking)
        async with aio.span("async"):
            with sync.span("sync"):
                pass
    finally:
        aio.unregister(async_adapter)
        sync.unregister(sync_adapter)
    assert seen == ["new async", "new sync"]
    for world in (aio, sync):
        assert get_type_hints(world.register)["return"] is type(None)


@pytest.mark.anyio
@pytest.mark.parametrize("blocking", [False, True])
async def test_replaced_callbacks_are_resolved_at_each_delivery(
    blocking: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    world: Any = sync if blocking else aio
    seen: list[str] = []
    target = world.AdapterMixin()

    def start(span: Any) -> None:
        seen.append("start")

    def event(span: Any, event: Any) -> None:
        seen.append("event")

    def end(span: Any) -> None:
        seen.append("end")

    async def async_start(span: Any) -> None:
        start(span)

    async def async_event(span: Any, ev: Any) -> None:
        event(span, ev)

    async def async_end(span: Any) -> None:
        end(span)

    world.register(target)
    try:
        monkeypatch.setattr(
            target, "on_span_start", start if blocking else async_start
        )
        span = world.create_span("work").stamp_start()
        if blocking:
            span.push()
        else:
            await span.push()
        monkeypatch.setattr(
            target, "on_span_event", event if blocking else async_event
        )
        span.add_event("event")
        if blocking:
            span.push()
        else:
            await span.push()
        monkeypatch.setattr(
            target, "on_span_end", end if blocking else async_end
        )
        if blocking:
            span.stamp_end().push()
        else:
            await span.stamp_end().push()
    finally:
        world.unregister(target)
    assert seen == ["start", "event", "end"]

    sink = world.DictSink()
    with monkeypatch.context() as patch:
        patch.setattr(sink, "on_push", start if blocking else async_start)
        if blocking:
            with sync.use_sink(sink):
                span.push()
                patch.setattr(sink, "on_push", end)
                span.push()
        else:
            async with aio.use_sink(sink):
                await span.push()
                patch.setattr(sink, "on_push", async_end)
                await span.push()
    assert seen == ["start", "event", "end", "start", "end"]


@pytest.mark.anyio
async def test_async_span_cannot_close_before_inner_sync_span() -> None:
    sink = aio.DictSink()
    current_token = _async._current.set(None)
    parent_token = data._parent.set(None)
    try:
        async with aio.use_sink(sink):
            with sync.use_sink(sync.DictSink()):
                outer = aio.span("outer")
                span = await outer.__aenter__()
                with sync.span("inner") as inner:
                    with pytest.raises(
                        RuntimeError, match="closed out of order"
                    ):
                        await outer.__aexit__(None, None, None)
                    assert data._parent.get() is inner
                    assert span.ended_at is not None
                    assert sink.spans[span.id].ended_at == span.ended_at
                    with sync.span("child") as child:
                        assert child.parent_id == inner.id
    finally:
        _async._current.reset(current_token)
        data._parent.reset(parent_token)


@pytest.mark.anyio
async def test_sync_span_cannot_close_before_inner_async_span() -> None:
    sink = sync.DictSink()
    current_token = sync._current.set(None)
    parent_token = data._parent.set(None)
    try:
        async with aio.use_sink(aio.DictSink()):
            with sync.use_sink(sink):
                outer = sync.span("outer")
                span = outer.__enter__()
                async with aio.span("inner") as inner:
                    with pytest.raises(
                        RuntimeError, match="closed out of order"
                    ):
                        outer.__exit__(None, None, None)
                    assert data._parent.get() is inner
                    assert span.ended_at is not None
                    assert sink.spans[span.id].ended_at == span.ended_at
                    async with aio.span("child") as child:
                        assert child.parent_id == inner.id
    finally:
        sync._current.reset(current_token)
        data._parent.reset(parent_token)
