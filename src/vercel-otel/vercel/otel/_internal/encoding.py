"""OTLP/JSON encoding of finished spans.

The functions runtime parses ``otel-spans`` payloads with a strict OTLP/JSON
deserializer: trace and span IDs are lower-case hex and span kinds and status
codes are numbers. ``MessageToDict`` of the protobuf encoding produces base64
IDs and string enums instead, so spans are encoded here directly.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk import resources, trace as sdk_trace

_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _encode_value(value: object) -> dict[str, Any]:
    """Encode a value as an OTLP/JSON ``AnyValue``."""
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        if _INT64_MIN <= value <= _INT64_MAX:
            return {"intValue": value}
        return {"stringValue": str(value)}
    if isinstance(value, float):
        # JSON has no NaN or Infinity.
        if math.isfinite(value):
            return {"doubleValue": value}
        return {"stringValue": str(value)}
    if isinstance(value, str):
        return {"stringValue": value}
    if isinstance(value, Mapping):
        return {"kvlistValue": {"values": _encode_attributes(value)}}
    if isinstance(value, Sequence) and not isinstance(value, bytes | bytearray):
        return {"arrayValue": {"values": [_encode_value(v) for v in value]}}
    return {"stringValue": str(value)}


def _encode_attributes(attributes: Mapping[Any, object] | None) -> list[dict[str, Any]]:
    if not attributes:
        return []
    return [{"key": str(key), "value": _encode_value(value)} for key, value in attributes.items()]


def _encode_span(span: sdk_trace.ReadableSpan) -> dict[str, Any]:
    context = span.get_span_context() or trace.INVALID_SPAN_CONTEXT
    status: dict[str, Any] = {"code": span.status.status_code.value}
    if span.status.description:
        status["message"] = span.status.description
    encoded: dict[str, Any] = {
        "traceId": trace.format_trace_id(context.trace_id),
        "spanId": trace.format_span_id(context.span_id),
        "name": span.name,
        # OTLP numbers span kinds from 1 (0 is "unspecified").
        "kind": span.kind.value + 1,
        "startTimeUnixNano": str(span.start_time or 0),
        "endTimeUnixNano": str(span.end_time or 0),
        "attributes": _encode_attributes(span.attributes),
        "events": [
            {
                "timeUnixNano": str(event.timestamp),
                "name": event.name,
                "attributes": _encode_attributes(event.attributes),
            }
            for event in span.events
        ],
        "status": status,
    }
    if span.parent is not None:
        encoded["parentSpanId"] = trace.format_span_id(span.parent.span_id)
    if context.trace_state:
        encoded["traceState"] = context.trace_state.to_header()
    if span.links:
        encoded["links"] = [
            {
                "traceId": trace.format_trace_id(link.context.trace_id),
                "spanId": trace.format_span_id(link.context.span_id),
                "attributes": _encode_attributes(link.attributes),
            }
            for link in span.links
        ]
    if span.dropped_attributes:
        encoded["droppedAttributesCount"] = span.dropped_attributes
    if span.dropped_events:
        encoded["droppedEventsCount"] = span.dropped_events
    if span.dropped_links:
        encoded["droppedLinksCount"] = span.dropped_links
    return encoded


def encode_spans(spans: Sequence[sdk_trace.ReadableSpan]) -> dict[str, Any]:
    """Encode spans as an OTLP/JSON ``ExportTraceServiceRequest``."""
    by_resource: dict[
        int, tuple[resources.Resource, dict[tuple[str, str | None], list[dict[str, Any]]]]
    ] = {}
    for span in spans:
        _, scopes = by_resource.setdefault(id(span.resource), (span.resource, {}))
        scope = span.instrumentation_scope
        scope_key = (scope.name, scope.version) if scope else ("", None)
        scopes.setdefault(scope_key, []).append(_encode_span(span))

    resource_spans: list[dict[str, Any]] = []
    for resource, scopes in by_resource.values():
        scope_spans: list[dict[str, Any]] = []
        for (name, version), encoded_spans in scopes.items():
            encoded_scope: dict[str, Any] = {"name": name}
            if version:
                encoded_scope["version"] = version
            scope_spans.append({"scope": encoded_scope, "spans": encoded_spans})
        resource_spans.append(
            {
                "resource": {"attributes": _encode_attributes(resource.attributes)},
                "scopeSpans": scope_spans,
            }
        )
    return {"resourceSpans": resource_spans}
