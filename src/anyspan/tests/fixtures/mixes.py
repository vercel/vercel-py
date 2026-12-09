"""Deliberate mix-ups: each numbered line must be a strict mypy error."""

import anyspan as aio
from anyspan import sync


class AsyncVendor:
    async def on_span_start(self, span: aio.Span, /) -> None: ...
    async def on_span_event(self, span: aio.Span, event: aio.SpanEvent, /) -> None: ...
    async def on_span_end(self, span: aio.Span, /) -> None: ...


class BlockingVendor:
    def on_span_start(self, span: sync.Span, /) -> None: ...
    def on_span_event(self, span: sync.Span, event: sync.SpanEvent, /) -> None: ...
    def on_span_end(self, span: sync.Span, /) -> None: ...


aio.register(AsyncVendor())  # valid
sync.register(BlockingVendor())  # valid
sync.register(AsyncVendor())  # error: 1
aio.register(BlockingVendor())  # error: 2


async def async_code() -> None:
    async with aio.span("async") as span:
        with sync.span("child", parent=span):  # error: 3
            pass
        sync.push_all([span])  # error: 4
    async with sync.span("sync"):  # error: 5
        pass


def sync_code() -> None:
    with sync.span("sync") as span:
        span.push()  # valid
    with aio.span("async"):  # error: 6
        pass
    pending = aio.Span(name="stored", data={}, id="a", trace_id="t")
    pending.push()  # error: 7


async def more() -> None:
    stored = sync.Span(name="stored", data={}, id="s", trace_id="t")
    await stored.push()  # error: 8
    await aio.push_all([stored])  # error: 9
    await aio.push_all([stored.model_dump()])  # valid: stored data can cross
