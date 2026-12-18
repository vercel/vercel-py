"""Access to the Vercel Python runtime's telemetry primitives.

``vercel_runtime.telemetry`` exists only inside a Vercel Function, and only
in runtime versions that support span export. Everywhere else these helpers
do nothing.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Mapping
from importlib import import_module
from typing import Any, TypeAlias, cast

_ReportSpans: TypeAlias = Callable[[Mapping[str, Any]], None]
_GetRootSpanContext: TypeAlias = Callable[[], "tuple[str, str] | None"]


@functools.cache
def _telemetry() -> tuple[_ReportSpans, _GetRootSpanContext] | None:
    try:
        module = import_module("vercel_runtime.telemetry")
    except Exception:
        return None
    report_spans = getattr(module, "report_spans", None)
    get_root_span_context = getattr(module, "get_root_span_context", None)
    if not callable(report_spans) or not callable(get_root_span_context):
        return None
    return (
        cast("_ReportSpans", report_spans),
        cast("_GetRootSpanContext", get_root_span_context),
    )


def is_available() -> bool:
    """Return whether the runtime can receive spans."""
    return _telemetry() is not None


def report_spans(payload: Mapping[str, Any]) -> None:
    """Send an OTLP/JSON payload for the current request, if possible."""
    telemetry = _telemetry()
    if telemetry is None:
        return
    try:
        telemetry[0](payload)
    except Exception:
        return


def get_root_span_context() -> tuple[str, str] | None:
    """Return the platform's root ``(trace_id, span_id)`` for the request."""
    telemetry = _telemetry()
    if telemetry is None:
        return None
    try:
        return telemetry[1]()
    except Exception:
        return None
