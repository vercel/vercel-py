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

import sys
from typing import TYPE_CHECKING

from .. import data as telemetry
from .._core import InlineAdapter, Span

if TYPE_CHECKING:
    from typing import TextIO

_MAX_ENDED = 10_000


def _short(text: str, limit: int = 60) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _line(sp: Span, label: str) -> str:
    started = sp.started_at or 0
    end = sp.ended_at or started
    # A span's lifetime can extend past the response (tool dispatch
    # while the stream is open); when the milestone is there, report
    # the true response latency instead.
    for ev in sp.events:
        if ev.name == telemetry.RESPONSE_COMPLETE:
            end = ev.time_ns
            break
    duration = (end - started) / 1e9
    replay = "↻ " if sp.replay else ""
    error = (
        f"  ✗ {sp.error.type}: {_short(sp.error.message)}"
        if sp.error is not None
        else ""
    )
    return f"{replay}{label}  {duration:.2f}s{error}"


class ConsoleAdapter(InlineAdapter):
    """Print spans to ``out`` (default: stdout).

    Buffers at most 10,000 ended spans waiting for their tree and drops
    the oldest when more arrive.
    """

    def __init__(self, *, out: TextIO | None = None) -> None:
        self._out = out if out is not None else sys.stdout
        self._depth: dict[str, int] = {}
        self._live: set[str] = set()
        self._ended: dict[str, Span] = {}

    def label(self, span: Span) -> str:
        """Return the span label. Override to customize."""
        if isinstance(span.data, telemetry.CustomSpanData):
            attrs = ", ".join(f"{k}={v!r}" for k, v in span.data.attrs.items())
            return span.name + (f" ({_short(attrs)})" if attrs else "")
        return span.name

    def on_span_start(self, span: Span) -> None:
        depth = 0
        if span.parent_id is not None:
            depth = self._depth.get(span.parent_id, -1) + 1
        self._depth[span.id] = depth
        if span.ended_at is None:
            self._live.add(span.id)
        replay = "↻ " if span.replay else ""
        self._out.write(f"▸ {'  ' * depth}{replay}{self.label(span)}\n")

    def on_span_event(self, span: Span, event: telemetry.SpanEvent) -> None:
        depth = self._depth.get(span.id, 0) + 1
        offset_ms = (event.time_ns - (span.started_at or 0)) / 1e6
        attrs = ", ".join(f"{k}={v!r}" for k, v in event.attrs.items())
        suffix = f" ({_short(attrs)})" if attrs else ""
        self._out.write(
            f"· {'  ' * depth}{event.name} +{offset_ms:.0f}ms{suffix}\n"
        )

    def on_span_end(self, span: Span) -> None:
        self._depth.pop(span.id, None)
        was_live = span.id in self._live
        self._live.discard(span.id)
        if span.parent_id is not None and (
            span.parent_id in self._depth or not was_live
        ):
            self._ended.pop(span.id, None)
            self._ended[span.id] = span
            if len(self._ended) > _MAX_ENDED:
                del self._ended[next(iter(self._ended))]
            return

        # Local top span ended: print its tree and drop only its spans.
        children: dict[str | None, list[Span]] = {}
        for s in self._ended.values():
            if s.trace_id == span.trace_id:
                children.setdefault(s.parent_id, []).append(s)

        rendered: set[str] = set()
        lines = [f"trace {span.trace_id}"]

        def render(s: Span, prefix: str, kid_prefix: str) -> None:
            rendered.add(s.id)
            lines.append(prefix + _line(s, self.label(s)))
            kids = sorted(
                children.get(s.id, []), key=lambda c: c.started_at or 0
            )
            for i, kid in enumerate(kids):
                last = i == len(kids) - 1
                render(
                    kid,
                    kid_prefix + ("└─ " if last else "├─ "),
                    kid_prefix + ("   " if last else "│  "),
                )

        render(span, "", "")
        for sid in rendered:
            self._ended.pop(sid, None)
        self._out.write("\n".join(lines) + "\n")
