"""Console adapter: live lines and end-of-trace tree."""

from __future__ import annotations

import io

import anyspan as telemetry
from anyspan.utils import console


def test_console_prints_tree() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        with telemetry.span("outer"):
            with telemetry.span("inner") as sp:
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


def test_console_prints_live_span_events() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        with telemetry.span("outer") as sp:
            sp.events.append(
                telemetry.SpanEvent(
                    name="first_token",
                    time_ns=telemetry.now_ns(),
                    attrs={"event_type": "TextStart"},
                )
            )
            sp.push()
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "·   first_token +" in text
    assert "ms (event_type='TextStart')" in text


def test_console_tree_uses_response_complete_duration() -> None:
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
    adapter.on_span_start(span)
    adapter.on_span_end(span)

    text = out.getvalue()
    # The reported duration is the model latency, not the span
    # lifetime (which includes tool dispatch while the stream is open).
    assert "1.50s" in text
    assert "5.00s" not in text


def test_generic_custom_span_output() -> None:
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
    adapter.on_span_start(span)
    adapter.on_span_end(span)

    assert out.getvalue() == (
        "▸ ↻ custom-operation (count=3)\n"
        "trace trace-custom\n"
        "↻ custom-operation (count=3)  2.50s  ✗ CustomError: failed\n"
    )


def test_subclass_can_override_label() -> None:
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
    adapter.on_span_start(span)
    adapter.on_span_end(span)
    assert "▸ label:custom\n" in out.getvalue()
    assert "label:custom  0.00s\n" in out.getvalue()


def test_console_prints_stored_child_in_tree() -> None:
    collector = telemetry.DictAdapter()
    with telemetry.use_adapters([collector]), telemetry.span("root"):
        with telemetry.span("child"):
            pass

    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        telemetry.push_all(collector.finished_spans)
    finally:
        telemetry.unregister(adapter)

    assert "└─ child" in out.getvalue()
    assert [span.name for span in collector.finished_spans] == ["child", "root"]
    collector.spans.clear()
    assert collector.finished_spans == []


def test_console_releases_spans_under_remote_parent() -> None:
    remote = telemetry.Span(
        name="remote",
        data=telemetry.CustomSpanData(attrs={}),
        id="span_remote",
        trace_id="trace_remote",
        started_at=telemetry.now_ns(),
    )
    restored = telemetry.Span.model_validate(remote.model_dump(mode="json"))

    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        with telemetry.use_span(restored):
            with telemetry.span("worker-a"):
                with telemetry.span("step"):
                    pass
        with telemetry.span("worker-b", parent=restored):
            pass
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "worker-a" in text
    assert "└─ step" in text
    assert "worker-b" in text
    assert adapter._depth == {}
    assert adapter._ended == {}


def test_console_releases_child_ending_after_root() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        root = telemetry.create_span("root").stamp_start()
        root.push()
        child = telemetry.create_span("late", parent=root).stamp_start()
        child.push()
        root.stamp_end().push()
        child.stamp_end().push()
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "root  " in text
    assert "late  " in text
    assert adapter._depth == {}
    assert adapter._ended == {}


def test_console_keeps_concurrent_sibling_subtrees_separate() -> None:
    remote = telemetry.Span(
        name="remote",
        data=telemetry.CustomSpanData(attrs={}),
        id="span_remote",
        trace_id="trace_remote",
        started_at=telemetry.now_ns(),
    )

    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        first = telemetry.create_span("first", parent=remote).stamp_start()
        first.push()
        second = telemetry.create_span("second", parent=remote).stamp_start()
        second.push()
        first_kid = telemetry.create_span(
            "first-kid", parent=first
        ).stamp_start()
        first_kid.push()
        second_kid = telemetry.create_span(
            "second-kid", parent=second
        ).stamp_start()
        second_kid.push()
        first_kid.stamp_end().push()
        second_kid.stamp_end().push()
        first.stamp_end().push()
        second.stamp_end().push()
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert "└─ first-kid" in text
    assert "└─ second-kid" in text
    assert adapter._depth == {}
    assert adapter._ended == {}


def test_console_bounds_complete_spans_without_local_parent() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        for i in range(console._MAX_ENDED * 2):
            telemetry.Span(
                name=f"orphan-{i}",
                data=telemetry.CustomSpanData(attrs={}),
                id=f"span_orphan_{i}",
                trace_id=f"trace_remote_{i}",
                parent_id=f"span_missing_{i}",
                started_at=i,
                ended_at=i + 1,
            ).push()
    finally:
        telemetry.unregister(adapter)

    assert len(adapter._ended) == console._MAX_ENDED
    assert "span_orphan_0" not in adapter._ended
    assert f"span_orphan_{console._MAX_ENDED - 1}" not in adapter._ended
    assert f"span_orphan_{console._MAX_ENDED}" in adapter._ended
    assert f"span_orphan_{console._MAX_ENDED * 2 - 1}" in adapter._ended
    assert adapter._depth == {}
    assert adapter._live == set()


def test_console_bounds_ended_children_of_open_root() -> None:
    out = io.StringIO()
    adapter = console.ConsoleAdapter(out=out)
    telemetry.register(adapter)
    try:
        with telemetry.span("session"):
            for i in range(console._MAX_ENDED * 2):
                with telemetry.span(f"step-{i}"):
                    pass
            assert len(adapter._ended) == console._MAX_ENDED
            names = [sp.name for sp in adapter._ended.values()]
            assert names[0] == f"step-{console._MAX_ENDED}"
            assert names[-1] == f"step-{console._MAX_ENDED * 2 - 1}"
    finally:
        telemetry.unregister(adapter)

    text = out.getvalue()
    assert f"├─ step-{console._MAX_ENDED}  " in text
    assert f"└─ step-{console._MAX_ENDED * 2 - 1}  " in text
    assert "├─ step-0  " not in text
    assert adapter._depth == {}
    assert adapter._live == set()
    assert adapter._ended == {}
