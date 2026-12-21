from __future__ import annotations

from opentelemetry import context as otel_context, trace
from opentelemetry.propagators import textmap

from . import runtime


def root_span() -> trace.NonRecordingSpan | None:
    """Return the platform's root span for the current request, if any."""
    root = runtime.get_root_span_context()
    if root is None:
        return None
    try:
        span_context = trace.SpanContext(
            trace_id=int(root.trace_id, 16),
            span_id=int(root.span_id, 16),
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    except ValueError:
        return None
    if not span_context.is_valid:
        return None
    return trace.NonRecordingSpan(span_context)


class VercelRuntimePropagator(textmap.TextMapPropagator):
    """Extract the platform's root span for the request as the remote parent.

    Mirrors ``VercelRuntimePropagator`` in ``@vercel/otel``: HTTP server
    instrumentations that extract their parent from the incoming request
    (such as the ASGI, WSGI, and FastAPI instrumentations) parent their span
    to the request's span in Vercel tracing instead of starting a new trace.
    Place it last, so the platform's root wins over a client ``traceparent``.
    It injects nothing.
    """

    def extract(
        self,
        carrier: textmap.CarrierT,
        context: otel_context.Context | None = None,
        getter: textmap.Getter[textmap.CarrierT] = textmap.default_getter,
    ) -> otel_context.Context:
        if context is None:
            context = otel_context.get_current()
        root = root_span()
        if root is None:
            return context
        return trace.set_span_in_context(root, context)

    def inject(
        self,
        carrier: textmap.CarrierT,
        context: otel_context.Context | None = None,
        setter: textmap.Setter[textmap.CarrierT] = textmap.default_setter,
    ) -> None:
        return None

    @property
    def fields(self) -> set[str]:
        return set()
