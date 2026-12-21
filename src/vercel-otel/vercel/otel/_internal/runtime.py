"""Access to the Vercel Python runtime's telemetry primitives.

``vercel_runtime.telemetry`` exists only inside a Vercel Function, and only
in runtime versions that support span export. Everywhere else these helpers
do nothing.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Mapping
from importlib import import_module
from typing import Any, Protocol, TypeAlias, cast

_ReportSpans: TypeAlias = Callable[[Mapping[str, Any]], None]


class RootSpanContext(Protocol):
    """``vercel_runtime.telemetry.RootSpanContext``: the platform's root span.

    A frozen dataclass in the runtime. Described here by its fields, so this
    package does not import the runtime.
    """

    @property
    def trace_id(self) -> str: ...
    @property
    def span_id(self) -> str: ...


_GetRootSpanContext: TypeAlias = Callable[[], object]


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


def get_root_span_context() -> RootSpanContext | None:
    """Return the platform's root span for the current request, if any."""
    telemetry = _telemetry()
    if telemetry is None:
        return None
    try:
        root = telemetry[1]()
    except Exception:
        return None
    if not isinstance(getattr(root, "trace_id", None), str) or not isinstance(
        getattr(root, "span_id", None), str
    ):
        return None
    return cast("RootSpanContext", root)
