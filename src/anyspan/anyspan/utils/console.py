"""Console adapter: prints spans to a terminal as they happen.

Register it like any adapter::

    import anyspan
    from anyspan.utils import console
    anyspan.register(console.ConsoleAdapter())

Prints one ``▸`` line when a span starts (so long runs are visible
live) and, when a trace's root span ends, the whole tree with
durations.
"""

from __future__ import annotations

from .._async import Span
from .._console import ConsoleRendering
from ..data import SpanEvent  # noqa: TC001 - runtime type hints


class ConsoleAdapter(ConsoleRendering[Span]):
    """Print spans to ``out`` (default: stdout)."""

    async def on_span_start(self, span: Span) -> None:
        self._span_start(span)

    async def on_span_event(self, span: Span, event: SpanEvent) -> None:
        self._span_event(span, event)

    async def on_span_end(self, span: Span) -> None:
        self._span_end(span)
