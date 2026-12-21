from __future__ import annotations

import logging
from collections.abc import Callable

import anyio.to_thread
from opentelemetry.sdk import trace as sdk_trace

from vercel.functions import wait_until

_logger = logging.getLogger("vercel.otel")


class FlushOnRootSpanEnd(sdk_trace.SpanProcessor):
    """Flush the provider's span processors before the invocation ends.

    When a local root span (one with no parent, or a remote parent such as
    the platform's root span) ends, registers a `wait_until` task that
    flushes the tracer provider, so processors that buffer, such as a
    ``BatchSpanProcessor`` exporting to another backend, export before the
    Function can be frozen. ``@vercel/otel`` does the same. Outside a
    Function, `wait_until` does nothing.
    """

    def __init__(self, force_flush: Callable[[], object]) -> None:
        self._force_flush = force_flush

    def on_end(self, span: sdk_trace.ReadableSpan) -> None:
        if span.parent is not None and not span.parent.is_remote:
            return
        context = span.get_span_context()
        if context is None or not context.trace_flags.sampled:
            return
        try:
            wait_until(self._flush())
        except Exception:
            _logger.debug("could not schedule a span flush", exc_info=True)

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        # See `VercelSpanProcessor.force_flush`.
        return True

    async def _flush(self) -> None:
        try:
            await anyio.to_thread.run_sync(self._force_flush)
        except Exception:
            _logger.debug("could not flush spans", exc_info=True)
