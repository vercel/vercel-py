"""Otel adapter: names, attributes, parenting, context bridging."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import SpanKind

import anyspan as telemetry
from anyspan import otel

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture
def otel_env() -> Iterator[tuple[InMemorySpanExporter, TracerProvider]]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    adapter = otel.OtelAdapter(tracer_provider=provider)
    telemetry.register(adapter)
    yield exporter, provider
    telemetry.unregister(adapter)


def test_nesting_names_and_attributes(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with telemetry.span("outer") as sp:
        sp.set_attrs(foo="bar")
        with telemetry.span("inner"):
            pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    outer, inner = spans["outer"], spans["inner"]
    assert inner.parent is not None
    assert inner.parent.span_id == outer.context.span_id
    assert outer.attributes is not None
    assert outer.attributes["foo"] == "bar"


def test_trace_attrs_exported_on_every_span(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with telemetry.span("outer") as sp:
        sp.trace_attrs["session.id"] = "s-1"
        sp.trace_attrs["obj"] = {"a": 1}  # non-scalar: exported as repr
        with telemetry.span("inner"):
            pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    for span in spans.values():
        assert span.attributes is not None
        assert span.attributes["session.id"] == "s-1"
        assert span.attributes["obj"] == repr({"a": 1})


def test_error_status(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with pytest.raises(ValueError, match="boom"):
        with telemetry.span("failing"):
            raise ValueError("boom")

    (span,) = exporter.get_finished_spans()
    assert not span.status.is_ok
    # The error arrives as serializable data (never a live exception —
    # the span may have failed in another process), so it exports as
    # the status description.
    assert span.status.description == "ValueError: boom"


def test_span_events_exported_with_original_timestamps(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env

    class Marker:
        # A stable repr: pushes snapshot the span, so the adapter sees
        # a copy of this value, not the original object.
        def __repr__(self) -> str:
            return "<marker>"

    marker = Marker()
    with telemetry.span("s") as sp:
        first = telemetry.SpanEvent(
            name="first_token",
            time_ns=telemetry.now_ns(),
            attrs={"event_type": "TextStart"},
        )
        sp.events.append(first)
        sp.push()
        second = telemetry.SpanEvent(
            name="custom",
            time_ns=telemetry.now_ns(),
            attrs={"obj": marker},
        )
        sp.events.append(second)
        sp.push()

    (span,) = exporter.get_finished_spans()
    events = {e.name: e for e in span.events}
    assert events["first_token"].timestamp == first.time_ns
    assert events["custom"].timestamp == second.time_ns
    assert events["first_token"].attributes is not None
    assert events["first_token"].attributes["event_type"] == "TextStart"
    # Non-primitive attribute values are sanitized to their repr.
    assert events["custom"].attributes is not None
    assert events["custom"].attributes["obj"] == repr(marker)


def test_raw_otel_span_nests_under_ours(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, provider = otel_env
    tracer = provider.get_tracer("test")
    with telemetry.span("outer"):
        with tracer.start_as_current_span("raw"):
            pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    raw, outer = spans["raw"], spans["outer"]
    assert raw.parent is not None
    assert raw.parent.span_id == outer.context.span_id


def test_non_current_span_not_attached_to_otel_context(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, provider = otel_env
    tracer = provider.get_tracer("test")
    with telemetry.span("outer"):
        with telemetry.span("overlapping", set_as_current=False):
            # A raw otel span opened while the non-current span is
            # open parents like our own spans do: under the outer
            # span, not under the overlapping one.
            with tracer.start_as_current_span("raw"):
                pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    outer, overlapping, raw = (
        spans["outer"],
        spans["overlapping"],
        spans["raw"],
    )
    assert raw.parent is not None
    assert raw.parent.span_id == outer.context.span_id
    # The overlapping span itself still parents exactly (via ids).
    assert overlapping.parent is not None
    assert overlapping.parent.span_id == outer.context.span_id


def test_our_root_nests_under_raw_otel_span(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, provider = otel_env
    tracer = provider.get_tracer("test")
    with tracer.start_as_current_span("raw"):
        with telemetry.span("inner"):
            pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    inner, raw = spans["inner"], spans["raw"]
    assert inner.parent is not None
    assert inner.parent.span_id == raw.context.span_id


def test_span_finished_elsewhere_exports_and_parents(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    # "Process one": mint the span and carry it as data.  No push —
    # the record is delivered whole once the work completes.
    turn = telemetry.create_span("turn")
    turn.started_at = telemetry.now_ns()
    payload = turn.model_dump(mode="json")

    # "Process two": live children under the restored span.
    restored = telemetry.Span.model_validate(payload)
    with telemetry.use_span(restored):
        with telemetry.span("child"):
            pass

    # "Process three": finish the span and push the complete record.
    done = telemetry.Span.model_validate(payload)
    done.ended_at = telemetry.now_ns()
    done.error = telemetry.SpanError(type="TurnError", message="nope")
    done.push()

    spans = {s.name: s for s in exporter.get_finished_spans()}
    child, turn_span = spans["child"], spans["turn"]
    # The child parented on ids derived from the framework's before the
    # turn span existed anywhere in otel; the finished record exports
    # under those exact ids, so the tree lines up.
    assert child.parent is not None
    assert child.parent.span_id == turn_span.context.span_id
    assert child.context.trace_id == turn_span.context.trace_id
    # Timestamps and outcome come from the record, not the clock here.
    assert turn_span.start_time == turn.started_at
    assert turn_span.end_time == done.ended_at
    assert not turn_span.status.is_ok
    assert turn_span.status.description == "TurnError: nope"


def test_otel_ids_derived_from_framework_ids(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with telemetry.span("s") as sp:
        pass

    (span,) = exporter.get_finished_spans()
    # Deterministic identity: replays and cross-process re-emission of
    # the same framework span come out under the same otel ids.
    assert span.context.span_id == otel._derive_span_id(sp.id)
    assert span.context.trace_id == otel._derive_trace_id(sp.trace_id)


def test_subclass_can_enrich_names_and_attributes() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    class Enriched(otel.OtelAdapter):
        def span_name(self, span: telemetry.Span, /) -> str:
            return f"seal:{super().span_name(span)}"

        def span_attrs(self, span: telemetry.Span, /) -> dict[str, Any]:
            return super().span_attrs(span) | {"extra": True}

    adapter = Enriched(tracer_provider=provider)
    telemetry.register(adapter)
    try:
        with telemetry.span("s") as sp:
            sp.set_attrs(foo="bar")
    finally:
        telemetry.unregister(adapter)

    (span,) = exporter.get_finished_spans()
    assert span.name == "seal:s"
    assert span.attributes is not None
    assert span.attributes["foo"] == "bar"
    assert span.attributes["extra"] is True


def test_generic_custom_span_output(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with telemetry.span("custom-operation", replay=True) as sp:
        sp.set_attrs(count=3, description="custom")
        sp.trace_attrs["session.id"] = "session-1"

    (exported,) = exporter.get_finished_spans()
    assert exported.name == "custom-operation"
    assert exported.kind is SpanKind.INTERNAL
    assert exported.attributes is not None
    assert exported.attributes["count"] == 3
    assert exported.attributes["description"] == "custom"
    assert exported.attributes["session.id"] == "session-1"
    assert exported.attributes["ai.replay"] is True
    assert not any(key.startswith("gen_ai.") for key in exported.attributes)


def test_subclass_can_override_span_kind_and_tracer_name() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    class CustomAdapter(otel.OtelAdapter):
        tracer_name = "test-custom-telemetry"

        def span_kind(self, span: telemetry.Span, /) -> SpanKind:
            return SpanKind.CLIENT

    adapter = CustomAdapter(tracer_provider=provider)
    telemetry.register(adapter)
    try:
        with telemetry.span("request"):
            pass
    finally:
        telemetry.unregister(adapter)

    (exported,) = exporter.get_finished_spans()
    assert exported.kind is SpanKind.CLIENT
    assert exported.instrumentation_scope is not None
    assert exported.instrumentation_scope.name == "test-custom-telemetry"


def test_capture_content_changes_export_or_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "false"
    )
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    attributes = []
    for flag in (False, True):
        options: dict[str, Any] = {"capture_content": flag}
        try:
            adapter = otel.OtelAdapter(tracer_provider=provider, **options)
        except TypeError as error:
            assert "capture_content" in str(error)
            return
        telemetry.register(adapter)
        try:
            with telemetry.span("signup") as span:
                span.set_attrs(email="ada@example.com")
        finally:
            telemetry.unregister(adapter)
        attributes.append(
            dict(exporter.get_finished_spans()[-1].attributes or {})
        )

    assert attributes[0] != attributes[1]


def test_explicit_live_parent_is_the_otel_parent(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with (
        telemetry.span("a") as a,
        telemetry.span("b"),
        telemetry.span("c", parent=a) as c,
    ):
        assert c.parent_id == a.id

    spans = {s.name: s for s in exporter.get_finished_spans()}
    parent = spans["c"].parent
    assert parent is not None
    assert parent.span_id == spans["a"].context.span_id


def test_child_of_a_not_current_span_is_its_otel_child(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with (
        telemetry.span("outer"),
        telemetry.span("stream", set_as_current=False) as stream,
        telemetry.span("child", parent=stream, set_as_current=False),
    ):
        pass

    spans = {s.name: s for s in exporter.get_finished_spans()}
    parent = spans["child"].parent
    assert parent is not None
    assert parent.span_id == spans["stream"].context.span_id


def test_span_inside_raw_span_keeps_ambient_otel_parent(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, provider = otel_env
    tracer = provider.get_tracer("user-code")
    with telemetry.span("a") as a:
        with tracer.start_as_current_span("raw"):
            with telemetry.span("b") as b:
                assert b.parent_id == a.id

    spans = {s.name: s for s in exporter.get_finished_spans()}
    raw, child = spans["raw"], spans["b"]
    assert raw.parent is not None
    assert raw.parent.span_id == spans["a"].context.span_id
    assert child.parent is not None
    assert child.parent.span_id == raw.context.span_id


def test_register_same_otel_adapter_twice_exports_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    adapter = otel.OtelAdapter(tracer_provider=provider)
    telemetry.register(adapter)
    telemetry.register(adapter)
    try:
        with (
            caplog.at_level(logging.WARNING),
            telemetry.span("outer"),
            telemetry.span("inner"),
        ):
            pass
    finally:
        telemetry.unregister(adapter)

    with pytest.raises(ValueError):
        telemetry.unregister(adapter)

    finished = exporter.get_finished_spans()
    assert len(finished) == 2
    by_name = {s.name: s for s in finished}
    assert by_name["outer"].parent is None
    assert by_name["inner"].parent is not None
    assert by_name["inner"].parent.span_id == by_name["outer"].context.span_id
    assert caplog.records == []


def test_use_span_on_non_current_span_exports_child_under_it(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with (
        telemetry.span("outer"),
        telemetry.span("stream", set_as_current=False) as stream,
        telemetry.use_span(stream),
        telemetry.span("child") as child,
    ):
        assert child.parent_id == stream.id

    spans = {s.name: s for s in exporter.get_finished_spans()}
    parent = spans["child"].parent
    assert parent is not None
    assert parent.span_id == spans["stream"].context.span_id


def test_use_span_on_outer_span_exports_child_under_outer(
    otel_env: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = otel_env
    with (
        telemetry.span("outer") as outer,
        telemetry.span("inner"),
        telemetry.use_span(outer),
        telemetry.span("child") as child,
    ):
        assert child.parent_id == outer.id

    spans = {s.name: s for s in exporter.get_finished_spans()}
    parent = spans["child"].parent
    assert parent is not None
    assert parent.span_id == spans["outer"].context.span_id


def test_propagated_otel_context_keeps_remote_span_in_raw_trace() -> None:
    from opentelemetry import context as otel_context
    from opentelemetry import propagate

    exporter_a = InMemorySpanExporter()
    provider_a = TracerProvider()
    provider_a.add_span_processor(SimpleSpanProcessor(exporter_a))
    tracer_a = provider_a.get_tracer("http")
    carrier: dict[str, str] = {}

    with telemetry.use_adapters([otel.OtelAdapter(tracer_provider=provider_a)]):
        with tracer_a.start_as_current_span("http.request"):
            with telemetry.span("handler"):
                propagate.inject(carrier)

    exporter_b = InMemorySpanExporter()
    provider_b = TracerProvider()
    provider_b.add_span_processor(SimpleSpanProcessor(exporter_b))

    with telemetry.use_adapters([otel.OtelAdapter(tracer_provider=provider_b)]):
        token = otel_context.attach(propagate.extract(carrier))
        try:
            with telemetry.span("worker.propagated"):
                pass
        finally:
            otel_context.detach(token)

    spans_a = {s.name: s for s in exporter_a.get_finished_spans()}
    spans_b = {s.name: s for s in exporter_b.get_finished_spans()}
    req = spans_a["http.request"]
    handler_otel = spans_a["handler"]
    via_propagate = spans_b["worker.propagated"]

    assert handler_otel.context.trace_id == req.context.trace_id
    assert via_propagate.context.trace_id == req.context.trace_id
    assert via_propagate.parent is not None
    assert via_propagate.parent.span_id == handler_otel.context.span_id
