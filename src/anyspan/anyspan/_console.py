"""Shared console rendering for both adapter worlds."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Generic, TypeVar

from . import data as telemetry

if TYPE_CHECKING:
    from typing import TextIO


def _short(text: str, limit: int = 60) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _line(sp: telemetry.SpanRecord, label: str) -> str:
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


SpanT = TypeVar("SpanT", bound=telemetry.SpanRecord)


class ConsoleRendering(Generic[SpanT]):
    """Print spans to ``out`` (default: stdout)."""

    def __init__(self, *, out: TextIO | None = None) -> None:
        self._out = out if out is not None else sys.stdout
        self._depth: dict[str, int] = {}
        self._ended: dict[str, list[SpanT]] = {}

    def label(self, span: SpanT) -> str:
        """Return the span label. Override to customize."""
        if isinstance(span.data, telemetry.CustomSpanData):
            attrs = ", ".join(f"{k}={v!r}" for k, v in span.data.attrs.items())
            return span.name + (f" ({_short(attrs)})" if attrs else "")
        return span.name

    def _span_start(self, span: SpanT) -> None:
        depth = 0
        if span.parent_id is not None:
            depth = self._depth.get(span.parent_id, -1) + 1
        self._depth[span.id] = depth
        replay = "↻ " if span.replay else ""
        self._out.write(f"▸ {'  ' * depth}{replay}{self.label(span)}\n")

    def _span_event(self, span: SpanT, event: telemetry.SpanEvent) -> None:
        depth = self._depth.get(span.id, 0) + 1
        offset_ms = (event.time_ns - (span.started_at or 0)) / 1e6
        attrs = ", ".join(f"{k}={v!r}" for k, v in event.attrs.items())
        suffix = f" ({_short(attrs)})" if attrs else ""
        self._out.write(
            f"· {'  ' * depth}{event.name} +{offset_ms:.0f}ms{suffix}\n"
        )

    def _span_end(self, span: SpanT) -> None:
        self._ended.setdefault(span.trace_id, []).append(span)
        if span.parent_id is not None:
            return

        # Root ended: print the tree and forget the trace.
        spans = self._ended.pop(span.trace_id)
        for s in spans:
            self._depth.pop(s.id, None)
        children: dict[str | None, list[SpanT]] = {}
        for s in spans:
            children.setdefault(s.parent_id, []).append(s)

        lines = [f"trace {span.trace_id}"]

        def render(s: SpanT, prefix: str, kid_prefix: str) -> None:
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
        self._out.write("\n".join(lines) + "\n")
