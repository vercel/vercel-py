from __future__ import annotations

import logging

from opentelemetry.sdk import trace as sdk_trace

from . import encoding, runtime

_logger = logging.getLogger("vercel.otel")


class VercelSpanProcessor(sdk_trace.SpanProcessor):
    """Send each finished, sampled span to Vercel tracing.

    Spans are sent synchronously from ``on_end`` over the runtime's local IPC
    channel, so they are attributed to the request whose context they end in.
    Spans that end outside a request, and all spans outside a Vercel
    Function, are dropped.
    """

    def on_end(self, span: sdk_trace.ReadableSpan) -> None:
        context = span.get_span_context()
        if context is None or not context.trace_flags.sampled:
            return
        if not runtime.is_available():
            return
        try:
            payload = encoding.encode_spans([span])
        except Exception:
            _logger.debug("could not encode span %r", span.name, exc_info=True)
            return
        runtime.report_spans(payload)

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        # Nothing is buffered. Return True explicitly: before SDK 1.42, the
        # base class returns None, and the provider stops flushing at the
        # first processor that does not return True.
        return True
