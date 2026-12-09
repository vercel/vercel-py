"""OpenTelemetry adapter.

::

    import anyspan
    from anyspan import otel

    anyspan.register(otel.OtelAdapter())

The adapter uses the global tracer provider by default. To set up a
tracer provider and OTLP export, see the OpenTelemetry docs:
https://opentelemetry.io/docs/languages/python/exporters/#otlp

Exports generic span names, attributes, events, errors, and stable IDs.
Subclass the span_name, span_attrs, and span_kind hooks for domain mappings.
Use BatchSpanProcessor in async applications so exporter IO runs off the loop.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator

from ._async import AdapterMixin, Span
from ._otel import OtelMapping
from ._otel import _derive_span_id as _derive_span_id
from ._otel import _derive_trace_id as _derive_trace_id
from .data import SpanEvent  # noqa: TC001 - runtime type hints


class OtelAdapter(OtelMapping[Span], AdapterMixin):
    """Maps framework spans onto otel spans."""

    async def __call__(
        self, span: Span, /
    ) -> AsyncGenerator[None, SpanEvent | None]:
        with self._span_context(span) as otel_span:
            # span end resumes with None
            while (event := (yield)) is not None:
                self._span_event(otel_span, event)
