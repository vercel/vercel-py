from __future__ import annotations

import math
from collections.abc import Awaitable
from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest
from conftest import SPAN_ID, TRACE_ID, FakeTelemetry, RootSpanContext, install_runtime
from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.propagators import composite
from opentelemetry.sdk import resources, trace as sdk_trace
from opentelemetry.sdk.trace import sampling
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation import tracecontext

from vercel.otel import VercelRuntimePropagator, VercelSpanProcessor, register_otel
from vercel.otel._internal import encoding
from vercel.otel._internal.flush import FlushOnRootSpanEnd

CLIENT_TRACEPARENT = "00-11111111111111111111111111111111-2222222222222222-01"


def _global_propagators() -> list[object]:
    textmap = propagate.get_global_textmap()
    assert isinstance(textmap, composite.CompositePropagator)
    return list(textmap._propagators)


def _provider(*processors: sdk_trace.SpanProcessor) -> sdk_trace.TracerProvider:
    provider = sdk_trace.TracerProvider(resource=resources.Resource.create({"service.name": "svc"}))
    for processor in processors:
        provider.add_span_processor(processor)
    return provider


class TestEncodeSpans:
    def test_otlp_json_shape(self) -> None:
        exporter = InMemorySpanExporter()
        tracer = _provider(SimpleSpanProcessor(exporter)).get_tracer("test-scope", "2.0")
        parent = trace.NonRecordingSpan(
            trace.SpanContext(
                int(TRACE_ID, 16),
                int(SPAN_ID, 16),
                is_remote=True,
                trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
            )
        )
        with tracer.start_as_current_span(
            "work",
            context=trace.set_span_in_context(parent),
            kind=trace.SpanKind.CLIENT,
            attributes={
                "s": "x",
                "b": True,
                "i": 3,
                "big": 2**70,
                "f": 1.5,
                "nan": math.nan,
                "list": [1, 2],
            },
        ) as span:
            span.add_event("evt", {"k": "v"})
            span.set_status(trace.Status(trace.StatusCode.ERROR, "boom"))

        payload = encoding.encode_spans(exporter.get_finished_spans())

        [resource_spans] = payload["resourceSpans"]
        assert {
            "key": "service.name",
            "value": {"stringValue": "svc"},
        } in resource_spans["resource"]["attributes"]
        [scope_spans] = resource_spans["scopeSpans"]
        assert scope_spans["scope"] == {"name": "test-scope", "version": "2.0"}
        [encoded] = scope_spans["spans"]
        assert encoded["traceId"] == TRACE_ID
        assert encoded["parentSpanId"] == SPAN_ID
        assert len(encoded["spanId"]) == 16
        assert encoded["name"] == "work"
        assert encoded["kind"] == 3  # OTLP SPAN_KIND_CLIENT
        assert isinstance(encoded["startTimeUnixNano"], str)
        assert isinstance(encoded["endTimeUnixNano"], str)
        assert encoded["status"] == {"code": 2, "message": "boom"}
        assert {a["key"]: a["value"] for a in encoded["attributes"]} == {
            "s": {"stringValue": "x"},
            "b": {"boolValue": True},
            "i": {"intValue": 3},
            "big": {"stringValue": str(2**70)},
            "f": {"doubleValue": 1.5},
            "nan": {"stringValue": "nan"},
            "list": {"arrayValue": {"values": [{"intValue": 1}, {"intValue": 2}]}},
        }
        [event] = encoded["events"]
        assert event["name"] == "evt"
        assert event["attributes"] == [{"key": "k", "value": {"stringValue": "v"}}]

    def test_internal_kind_and_unset_status(self) -> None:
        exporter = InMemorySpanExporter()
        tracer = _provider(SimpleSpanProcessor(exporter)).get_tracer("t")
        with tracer.start_as_current_span("work"):
            pass

        [encoded] = encoding.encode_spans(exporter.get_finished_spans())["resourceSpans"][0][
            "scopeSpans"
        ][0]["spans"]
        assert encoded["kind"] == 1  # OTLP SPAN_KIND_INTERNAL
        assert encoded["status"] == {"code": 0}
        assert "parentSpanId" not in encoded


class TestSpanProcessor:
    def test_reports_each_finished_span(self, telemetry: FakeTelemetry) -> None:
        tracer = _provider(VercelSpanProcessor()).get_tracer("t")
        with tracer.start_as_current_span("outer"):
            with tracer.start_as_current_span("inner"):
                pass

        assert len(telemetry.payloads) == 2
        assert [span["name"] for span in telemetry.spans()] == ["inner", "outer"]

    def test_drops_unsampled_spans(self, telemetry: FakeTelemetry) -> None:
        provider = sdk_trace.TracerProvider(sampler=sampling.ALWAYS_OFF)
        provider.add_span_processor(VercelSpanProcessor())
        with provider.get_tracer("t").start_as_current_span("work"):
            pass
        assert telemetry.payloads == []

    @pytest.mark.parametrize("module", [None, SimpleNamespace()])
    def test_noop_outside_vercel_or_on_older_runtime(
        self, monkeypatch: pytest.MonkeyPatch, module: object | None
    ) -> None:
        install_runtime(monkeypatch, module)
        exporter = InMemorySpanExporter()
        tracer = _provider(VercelSpanProcessor(), SimpleSpanProcessor(exporter)).get_tracer("t")
        with tracer.start_as_current_span("work"):
            pass
        assert [span.name for span in exporter.get_finished_spans()] == ["work"]

    def test_runtime_errors_do_not_propagate(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def report_spans(_payload: object) -> None:
            raise OSError("socket broken")

        install_runtime(
            monkeypatch,
            SimpleNamespace(report_spans=report_spans, get_root_span_context=lambda: None),
        )
        tracer = _provider(VercelSpanProcessor()).get_tracer("t")
        with tracer.start_as_current_span("work"):
            pass


class TestPropagator:
    def test_platform_root_wins_over_client_traceparent(self, telemetry: FakeTelemetry) -> None:
        del telemetry
        propagator = composite.CompositePropagator(
            [tracecontext.TraceContextTextMapPropagator(), VercelRuntimePropagator()]
        )
        context = propagator.extract({"traceparent": CLIENT_TRACEPARENT})
        span_context = trace.get_current_span(context).get_span_context()
        assert trace.format_trace_id(span_context.trace_id) == TRACE_ID
        assert trace.format_span_id(span_context.span_id) == SPAN_ID
        assert span_context.is_remote
        assert span_context.trace_flags.sampled

    @pytest.mark.parametrize(
        "root",
        [
            None,
            RootSpanContext("0" * 32, SPAN_ID),
            RootSpanContext("not-hex", SPAN_ID),
            # A tuple, as from runtime builds before `RootSpanContext`.
            (TRACE_ID, SPAN_ID),
            SimpleNamespace(trace_id=1, span_id=SPAN_ID),
        ],
    )
    def test_without_valid_root_context_is_unchanged(
        self, telemetry: FakeTelemetry, root: object
    ) -> None:
        telemetry.root = root
        context = tracecontext.TraceContextTextMapPropagator().extract(
            {"traceparent": CLIENT_TRACEPARENT}
        )
        assert VercelRuntimePropagator().extract({}, context) is context

    def test_injects_nothing(self, telemetry: FakeTelemetry) -> None:
        del telemetry
        carrier: dict[str, str] = {}
        VercelRuntimePropagator().inject(carrier)
        assert carrier == {}
        assert VercelRuntimePropagator().fields == set()


class TestRegisterOtel:
    def test_request_spans_join_the_platform_trace(self, telemetry: FakeTelemetry) -> None:
        provider = register_otel("my-app")
        assert trace.get_tracer_provider() is provider

        # What an HTTP server instrumentation does for each request.
        context = propagate.extract({"traceparent": CLIENT_TRACEPARENT})
        tracer = trace.get_tracer("server")
        with tracer.start_as_current_span("GET /", context=context):
            with tracer.start_as_current_span("work"):
                pass

        work, server = telemetry.spans()
        assert server["traceId"] == TRACE_ID
        assert server["parentSpanId"] == SPAN_ID
        assert work["traceId"] == TRACE_ID
        assert work["parentSpanId"] == server["spanId"]

    def test_client_traceparent_without_platform_root(self, telemetry: FakeTelemetry) -> None:
        telemetry.root = None
        register_otel()
        context = propagate.extract({"traceparent": CLIENT_TRACEPARENT})
        with trace.get_tracer("t").start_as_current_span("GET /", context=context):
            pass
        [span] = telemetry.spans()
        assert span["traceId"] == "1" * 32

    def test_resource_attributes(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("VERCEL_ENV", "preview")
        monkeypatch.setenv("VERCEL_REGION", "iad1")
        monkeypatch.setenv("VERCEL_DEPLOYMENT_ID", "dpl_1")
        monkeypatch.setenv("VERCEL_PROJECT_ID", "prj_1")
        monkeypatch.setenv("VERCEL_URL", "")
        monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "team=core")

        attributes = register_otel("my-app", attributes={"team": "web", "x": 1}).resource.attributes

        assert attributes["service.name"] == "my-app"
        assert attributes["service.version"] == "dpl_1"
        assert attributes["env"] == "preview"
        assert attributes["vercel.region"] == "iad1"
        assert attributes["vercel.runtime"] == "python"
        assert attributes["vercel.deployment_id"] == "dpl_1"
        assert attributes["vercel.project_id"] == "prj_1"
        assert "vercel.host" not in attributes
        assert attributes["x"] == 1
        # `OTEL_RESOURCE_ATTRIBUTES` wins, as with `@vercel/otel`.
        assert attributes["team"] == "core"

    def test_service_name_defaults(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert register_otel().resource.attributes["service.name"] == "app"

    def test_otel_service_name_wins(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("OTEL_SERVICE_NAME", "from-env")
        assert register_otel("my-app").resource.attributes["service.name"] == "from-env"

    def test_extra_span_processors_and_sampler(self, telemetry: FakeTelemetry) -> None:
        exporter = InMemorySpanExporter()
        register_otel(span_processors=[SimpleSpanProcessor(exporter)], sampler=sampling.ALWAYS_ON)
        with trace.get_tracer("t").start_as_current_span("work"):
            pass
        assert [span.name for span in exporter.get_finished_spans()] == ["work"]
        assert len(telemetry.payloads) == 1

    def test_second_call_reuses_provider(self, telemetry: FakeTelemetry) -> None:
        first = register_otel("my-app")
        assert register_otel("my-app") is first
        with trace.get_tracer("t").start_as_current_span("work"):
            pass
        # One Vercel processor and one Vercel propagator, not two.
        assert len(telemetry.payloads) == 1
        propagators = _global_propagators()
        assert sum(isinstance(p, VercelRuntimePropagator) for p in propagators) == 1

    def test_custom_propagators_come_before_vercel(self, telemetry: FakeTelemetry) -> None:
        del telemetry
        custom = tracecontext.TraceContextTextMapPropagator()
        register_otel(propagators=[custom])
        propagators = _global_propagators()
        assert propagators[0] is custom
        assert isinstance(propagators[-1], VercelRuntimePropagator)

    def test_existing_tracer_provider(self, telemetry: FakeTelemetry) -> None:
        exporter = InMemorySpanExporter()
        provider = _provider(SimpleSpanProcessor(exporter))
        assert register_otel(tracer_provider=provider) is provider
        assert trace.get_tracer_provider() is provider
        with provider.get_tracer("t").start_as_current_span("work"):
            pass
        assert [span.name for span in exporter.get_finished_spans()] == ["work"]
        assert [span["name"] for span in telemetry.spans()] == ["work"]

        # Passing it again does not add a second Vercel processor.
        register_otel(tracer_provider=provider)
        with provider.get_tracer("t").start_as_current_span("again"):
            pass
        assert [span["name"] for span in telemetry.spans()] == ["work", "again"]

    def test_existing_tracer_provider_rejects_provider_options(self) -> None:
        with pytest.raises(ValueError, match="cannot be combined"):
            cast("Any", register_otel)("my-app", tracer_provider=_provider())


class _PhoenixLikeProvider(sdk_trace.TracerProvider):
    """Replaces its default processor on `add_span_processor`, as Phoenix's does."""

    def __init__(self, exporter: InMemorySpanExporter) -> None:
        super().__init__()
        self.default_processor = SimpleSpanProcessor(exporter)
        super().add_span_processor(self.default_processor)

    def add_span_processor(
        self, span_processor: sdk_trace.SpanProcessor, replace_default_processor: bool = True
    ) -> None:
        if replace_default_processor:
            self._active_span_processor._span_processors = tuple(
                p
                for p in self._active_span_processor._span_processors
                if p is not self.default_processor
            )
        super().add_span_processor(span_processor)


class _WrappingProvider(trace.TracerProvider):
    """Not an SDK provider, but wraps one, as Logfire's does."""

    def __init__(self, provider: sdk_trace.TracerProvider) -> None:
        self.provider = provider

    def get_tracer(self, *args: Any, **kwargs: Any) -> trace.Tracer:
        return self.provider.get_tracer(*args, **kwargs)

    def add_span_processor(self, span_processor: sdk_trace.SpanProcessor) -> None:
        self.provider.add_span_processor(span_processor)


class TestOtherLibraryProviders:
    def test_keeps_a_replacing_providers_default_processor(self, telemetry: FakeTelemetry) -> None:
        exporter = InMemorySpanExporter()
        extra = InMemorySpanExporter()
        provider = _PhoenixLikeProvider(exporter)

        result = register_otel(
            tracer_provider=provider, span_processors=[SimpleSpanProcessor(extra)]
        )

        assert result is provider
        with provider.get_tracer("t").start_as_current_span("work"):
            pass
        assert [span.name for span in exporter.get_finished_spans()] == ["work"]
        assert [span.name for span in extra.get_finished_spans()] == ["work"]
        assert [span["name"] for span in telemetry.spans()] == ["work"]

    def test_accepts_a_provider_that_wraps_the_sdk(self, telemetry: FakeTelemetry) -> None:
        exporter = InMemorySpanExporter()
        provider = _WrappingProvider(_provider(SimpleSpanProcessor(exporter)))

        result: _WrappingProvider = register_otel(tracer_provider=provider)

        assert result is provider
        assert trace.get_tracer_provider() is provider
        with trace.get_tracer("t").start_as_current_span("work"):
            pass
        assert [span.name for span in exporter.get_finished_spans()] == ["work"]
        assert [span["name"] for span in telemetry.spans()] == ["work"]
        assert isinstance(_global_propagators()[-1], VercelRuntimePropagator)


def _batch(exporter: InMemorySpanExporter) -> BatchSpanProcessor:
    return BatchSpanProcessor(exporter, schedule_delay_millis=60_000)


async def _drain(awaitables: list[Awaitable[object]]) -> None:
    for awaitable in awaitables:
        await awaitable


class TestFlushOnRootSpanEnd:
    def test_flushes_other_processors_when_the_root_span_ends(
        self, telemetry: FakeTelemetry, wait_until: list[Awaitable[object]]
    ) -> None:
        exporter = InMemorySpanExporter()
        register_otel(span_processors=[_batch(exporter)])

        context = propagate.extract({})  # parented to the platform root
        tracer = trace.get_tracer("t")
        with tracer.start_as_current_span("GET /", context=context):
            with tracer.start_as_current_span("work"):
                pass
            assert wait_until == []  # not for child spans

        assert len(wait_until) == 1
        assert exporter.get_finished_spans() == ()
        anyio.run(_drain, wait_until)
        assert [span.name for span in exporter.get_finished_spans()] == ["work", "GET /"]
        # Vercel already had them, without waiting for the flush.
        assert len(telemetry.payloads) == 2

    def test_flushes_a_passed_providers_processors(
        self, telemetry: FakeTelemetry, wait_until: list[Awaitable[object]]
    ) -> None:
        del telemetry
        exporter = InMemorySpanExporter()
        provider = _PhoenixLikeProvider(exporter)
        provider.add_span_processor(_batch(exporter), replace_default_processor=False)
        register_otel(tracer_provider=provider)
        register_otel(tracer_provider=provider)

        with provider.get_tracer("t").start_as_current_span("root"):
            pass

        assert len(wait_until) == 1  # one flush processor, even when passed twice

    def test_not_added_without_other_processors(
        self, telemetry: FakeTelemetry, wait_until: list[Awaitable[object]]
    ) -> None:
        del telemetry
        register_otel()
        with trace.get_tracer("t").start_as_current_span("root"):
            pass
        assert wait_until == []

    def test_noop_outside_a_function(self, telemetry: FakeTelemetry) -> None:
        del telemetry
        exporter = InMemorySpanExporter()
        register_otel(span_processors=[_batch(exporter)])
        with trace.get_tracer("t").start_as_current_span("root"):
            pass

    def test_flush_errors_do_not_propagate(self, wait_until: list[Awaitable[object]]) -> None:
        def force_flush() -> bool:
            raise RuntimeError("exporter broken")

        provider = _provider(FlushOnRootSpanEnd(force_flush))
        with provider.get_tracer("t").start_as_current_span("root"):
            pass
        anyio.run(_drain, wait_until)


class _RecordsFlush(sdk_trace.SpanProcessor):
    def __init__(self) -> None:
        self.flushed = False

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        self.flushed = True
        return True


def test_flush_reaches_processors_after_vercels() -> None:
    # Before SDK 1.42, the base `force_flush` returns None, and the provider
    # stops at the first processor that does not return True.
    later = _RecordsFlush()
    provider = _provider(VercelSpanProcessor(), FlushOnRootSpanEnd(lambda: True), later)
    assert VercelSpanProcessor().force_flush() is True
    assert FlushOnRootSpanEnd(lambda: True).force_flush() is True
    assert provider.force_flush() is True
    assert later.flushed


class TestSpansWithoutServerSpan:
    def test_manual_spans_join_the_platform_trace(self, telemetry: FakeTelemetry) -> None:
        register_otel()
        tracer = trace.get_tracer("t")
        with tracer.start_as_current_span("outer"):
            with tracer.start_as_current_span("inner"):
                pass

        inner, outer = telemetry.spans()
        assert outer["traceId"] == TRACE_ID
        assert outer["parentSpanId"] == SPAN_ID
        assert inner["traceId"] == TRACE_ID
        assert inner["parentSpanId"] == outer["spanId"]

    def test_start_span(self, telemetry: FakeTelemetry) -> None:
        register_otel()
        trace.get_tracer("t").start_span("work").end()
        [span] = telemetry.spans()
        assert span["parentSpanId"] == SPAN_ID

    def test_decorators_look_up_the_root_on_each_call(self, telemetry: FakeTelemetry) -> None:
        tracer = trace.get_tracer("t")  # before register_otel(), as at import
        telemetry.root = None  # import time: no request

        @tracer.start_as_current_span("sync")
        def sync_work() -> None:
            pass

        @tracer.start_as_current_span("async")
        async def async_work() -> None:
            pass

        register_otel()
        telemetry.root = RootSpanContext(TRACE_ID, SPAN_ID)
        sync_work()
        anyio.run(async_work)

        assert [(s["name"], s["parentSpanId"]) for s in telemetry.spans()] == [
            ("sync", SPAN_ID),
            ("async", SPAN_ID),
        ]

    def test_explicit_context_is_used_as_given(self, telemetry: FakeTelemetry) -> None:
        register_otel()
        with trace.get_tracer("t").start_as_current_span("new-trace", context=Context()):
            pass
        [span] = telemetry.spans()
        assert span["traceId"] != TRACE_ID
        assert "parentSpanId" not in span

    def test_outside_a_request_spans_start_a_trace(self, telemetry: FakeTelemetry) -> None:
        telemetry.root = None
        register_otel()
        with trace.get_tracer("t").start_as_current_span("work"):
            pass
        [span] = telemetry.spans()
        assert "parentSpanId" not in span

    def test_not_for_a_passed_provider(self, telemetry: FakeTelemetry) -> None:
        provider = _provider()
        register_otel(tracer_provider=provider)
        with provider.get_tracer("t").start_as_current_span("work"):
            pass
        [span] = telemetry.spans()
        assert span["traceId"] != TRACE_ID
        assert "parentSpanId" not in span
