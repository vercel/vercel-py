"""Console adapter: live lines and end-of-trace tree."""

from __future__ import annotations

import io

import pytest

import anyspan as telemetry
from anyspan.utils import console

pytestmark = pytest.mark.anyio


async def test_console_prints_tree() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        async with telemetry.span("outer"):
            async with telemetry.span("inner") as sp:
                sp.set_attrs(k=1)
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "▸ outer" in text
    # The live line prints at span start, before attributes are set;
    # the end-of-trace tree shows them.
    assert "▸   inner" in text
    assert "└─ inner (k=1)" in text
    assert "trace " in text


async def test_console_prints_live_span_events() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        async with telemetry.span("outer") as sp:
            sp.events.append(
                telemetry.SpanEvent(
                    name="first_token",
                    time_ns=telemetry.now_ns(),
                    attrs={"event_type": "TextStart"},
                )
            )
            await sp.push()
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "·   first_token +" in text
    assert "ms (event_type='TextStart')" in text


async def test_console_tree_uses_response_complete_duration() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    span = telemetry.Span(
        name="ai_stream",
        data=telemetry.CustomSpanData(attrs={}),
        id="span-1",
        trace_id="trace-1",
        parent_id=None,
        started_at=0,
        ended_at=5_000_000_000,
        events=[
            telemetry.SpanEvent(
                name=telemetry.RESPONSE_COMPLETE,
                time_ns=1_500_000_000,
                attrs={},
            )
        ],
    )
    await adapter.on_span_start(span)
    await adapter.on_span_end(span)

    text = out.getvalue()
    # The reported duration is the model latency, not the span
    # lifetime (which includes tool dispatch while the stream is open).
    assert "1.50s" in text
    assert "5.00s" not in text


async def test_generic_custom_span_output() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    span = telemetry.Span(
        name="custom-operation",
        data=telemetry.CustomSpanData(attrs={"count": 3}),
        id="span-custom",
        trace_id="trace-custom",
        started_at=1_000_000_000,
        ended_at=3_500_000_000,
        replay=True,
        error=telemetry.SpanError(type="CustomError", message="failed"),
    )
    await adapter.on_span_start(span)
    await adapter.on_span_end(span)

    assert out.getvalue() == (
        "▸ ↻ custom-operation (count=3)\n"
        "trace trace-custom\n"
        "↻ custom-operation (count=3)  2.50s  ✗ CustomError: failed\n"
    )


async def test_subclass_can_override_label() -> None:
    class Labeled(console.ConsoleAdapter):
        def label(self, span: telemetry.Span) -> str:
            return f"label:{super().label(span)}"

    out = io.StringIO()
    adapter = Labeled(out=out)
    span = telemetry.Span(
        name="custom",
        data=telemetry.CustomSpanData(attrs={}),
        id="s",
        trace_id="t",
    )
    await adapter.on_span_start(span)
    await adapter.on_span_end(span)
    assert "▸ label:custom\n" in out.getvalue()
    assert "label:custom  0.00s\n" in out.getvalue()


async def test_console_prints_stored_child_in_tree() -> None:
    sink = telemetry.DictSink()
    async with telemetry.use_sink(sink), telemetry.span("root"):
        async with telemetry.span("child"):
            pass

    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        await telemetry.push_all(sink.finished_spans)
    finally:
        telemetry.unregister(adapter)

    assert "└─ child" in out.getvalue()
    assert [span.name for span in sink.finished_spans] == ["child", "root"]
    sink.spans.clear()
    assert sink.finished_spans == []
