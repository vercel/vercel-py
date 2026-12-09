"""OpenTelemetry adapter.

::

    import anyspan.sync as anyspan
    from anyspan.sync import otel

    anyspan.register(otel.OtelAdapter())

The adapter uses the global tracer provider by default. To set up a
tracer provider and OTLP export, see the OpenTelemetry docs:
https://opentelemetry.io/docs/languages/python/exporters/#otlp

Exports generic span names, attributes, events, errors, and stable IDs.
Subclass the span_name, span_attrs, and span_kind hooks for domain mappings.
"""

from __future__ import annotations

from collections.abc import Generator

from .._otel import OtelMapping
from .._otel import _derive_span_id as _derive_span_id
from .._otel import _derive_trace_id as _derive_trace_id
from . import AdapterMixin, Span, SpanEvent


class OtelAdapter(OtelMapping[Span], AdapterMixin):
    """Maps framework spans onto otel spans."""

    def __call__(
        self, span: Span, /
    ) -> Generator[None, SpanEvent | None, None]:
        with self._span_context(span) as otel_span:
            # span end resumes with None
            while (event := (yield)) is not None:
                self._span_event(otel_span, event)
