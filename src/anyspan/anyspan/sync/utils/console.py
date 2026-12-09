"""Console adapter: prints spans to a terminal as they happen.

Register it like any adapter::

    import anyspan.sync as anyspan
    from anyspan.sync.utils import console
    anyspan.register(console.ConsoleAdapter())

Prints one ``▸`` line when a span starts (so long runs are visible
live) and, when a trace's root span ends, the whole tree with
durations.
"""

from __future__ import annotations

from ..._console import ConsoleRendering
from .. import Span, SpanEvent


class ConsoleAdapter(ConsoleRendering[Span]):
    """Print spans to ``out`` (default: stdout)."""

    def on_span_start(self, span: Span) -> None:
        self._span_start(span)

    def on_span_event(self, span: Span, event: SpanEvent) -> None:
        self._span_event(span, event)

    def on_span_end(self, span: Span) -> None:
        self._span_end(span)
