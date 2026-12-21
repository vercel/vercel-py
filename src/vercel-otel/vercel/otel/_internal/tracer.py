from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from opentelemetry import context as otel_context, trace
from opentelemetry.sdk import trace as sdk_trace
from opentelemetry.util import types
from opentelemetry.util._decorator import _agnosticcontextmanager

from .propagator import root_span


def _with_root(context: otel_context.Context | None) -> otel_context.Context | None:
    """Return the parent context for a new span.

    A span started with no explicit context and no current span gets the
    platform's root span for the request as its parent. An explicit context
    is used as given, so a caller can still start a new trace with
    ``context=Context()``.
    """
    if context is not None:
        return context
    current = otel_context.get_current()
    if trace.get_current_span(current).get_span_context().is_valid:
        return None
    root = root_span()
    if root is None:
        return None
    return trace.set_span_in_context(root, current)


class _RootParentTracer(trace.Tracer):
    """A tracer that parents otherwise parentless spans to the platform root."""

    def __init__(self, tracer: trace.Tracer) -> None:
        self._tracer = tracer

    def start_span(
        self,
        name: str,
        context: otel_context.Context | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> trace.Span:
        return self._tracer.start_span(name, _with_root(context), *args, **kwargs)

    # Entered lazily, so that `@tracer.start_as_current_span(...)` used as a
    # decorator looks up the request's root span on each call, not once at
    # import. Supports `async def`, like the SDK's own tracer.
    @_agnosticcontextmanager
    def start_as_current_span(
        self,
        name: str,
        context: otel_context.Context | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Iterator[trace.Span]:
        with self._tracer.start_as_current_span(name, _with_root(context), *args, **kwargs) as span:
            yield span

    def __getattr__(self, name: str) -> Any:
        return getattr(self._tracer, name)


class VercelTracerProvider(sdk_trace.TracerProvider):
    """The tracer provider that `register_otel` creates.

    Its tracers parent spans started with no parent (no explicit context and
    no current span) to the platform's root span for the request, so manual
    spans join the request's trace without an instrumented server span.
    """

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: str | None = None,
        schema_url: str | None = None,
        attributes: types.Attributes | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> trace.Tracer:
        return _RootParentTracer(
            super().get_tracer(
                instrumenting_module_name,
                instrumenting_library_version,
                schema_url,
                attributes,
                *args,
                **kwargs,
            )
        )
