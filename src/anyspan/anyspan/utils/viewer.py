"""Terminal trace viewer: an OTLP/HTTP server that prints span trees.

Run::

    python -m anyspan.utils.viewer [--port 4318]

and point any OTLP/HTTP exporter at ``http://127.0.0.1:4318/v1/traces``
(the OTLP/HTTP default); see
https://opentelemetry.io/docs/languages/python/exporters/#otlp for the
exporter setup. Then register the adapter::

    import anyspan
    from anyspan import otel

    anyspan.register(otel.OtelAdapter())

Spans are buffered per trace, and the tree is printed when the trace's
root span arrives (roots end — and therefore export — last). When buffered
spans reach the limit, the oldest incomplete trace is dropped.
"""

from __future__ import annotations

import argparse
import socketserver
import sys
from http import server
from typing import Any

from .. import errors

try:
    from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
except ModuleNotFoundError as exc:  # pragma: no cover
    raise errors.InstallationError(
        "could not import `opentelemetry.proto`, which the telemetry viewer "
        "needs to decode OTLP, you can install it with "
        "`pip install opentelemetry-exporter-otlp-proto-http`"
    ) from exc

_MAX_BODY_BYTES = 20 * 1024 * 1024
_MAX_BUFFERED_SPANS = 4_096
_MAX_BUFFERED_BYTES = 64 * 1024 * 1024


def _value(any_value: Any) -> Any:
    kind = any_value.WhichOneof("value")
    return getattr(any_value, kind) if kind else None


def _line(span: Any) -> str:
    attrs = {kv.key: _value(kv.value) for kv in span.attributes}
    duration = (span.end_time_unix_nano - span.start_time_unix_nano) / 1e9
    tokens = ""
    if "gen_ai.usage.input_tokens" in attrs:
        tokens = (
            f"  in:{attrs['gen_ai.usage.input_tokens']}"
            f" out:{attrs.get('gen_ai.usage.output_tokens', '?')} tok"
        )
    replay = "↻ " if attrs.get("ai.replay") else ""
    error = "  ✗" if span.status.code == 2 else ""  # STATUS_CODE_ERROR
    return f"{replay}{span.name}{tokens}  {duration:.2f}s{error}"


def _print_trace(spans: list[Any]) -> None:
    by_id = {span.span_id: span for span in spans}
    children: dict[bytes, list[Any]] = {}
    roots = []
    for span in by_id.values():
        if span.parent_span_id:
            children.setdefault(span.parent_span_id, []).append(span)
        else:
            roots.append(span)

    lines = [f"trace {spans[0].trace_id.hex()}"]

    def render(span: Any, prefix: str, kid_prefix: str) -> None:
        lines.append(prefix + _line(span))
        kids = sorted(
            children.get(span.span_id, []),
            key=lambda s: s.start_time_unix_nano,
        )
        for i, kid in enumerate(kids):
            last = i == len(kids) - 1
            render(
                kid,
                kid_prefix + ("└─ " if last else "├─ "),
                kid_prefix + ("   " if last else "│  "),
            )

    for root in roots:
        render(root, "", "")
    sys.stdout.write("\n".join(lines) + "\n")
    sys.stdout.flush()


class _Buffer:
    def __init__(self) -> None:
        self.traces: dict[bytes, list[Any]] = {}
        self.spans = 0
        self.bytes = 0

    def pop(self, trace_id: bytes) -> list[Any]:
        spans = self.traces.pop(trace_id, [])
        self.spans -= len(spans)
        self.bytes -= sum(span.ByteSize() for span in spans)
        return spans

    def add(self, span: Any) -> None:
        # A span keeps its whole request in memory, so buffer a copy.
        copy = type(span)()
        copy.CopyFrom(span)
        size = copy.ByteSize()
        while self.traces and (
            self.spans >= _MAX_BUFFERED_SPANS
            or self.bytes + size > _MAX_BUFFERED_BYTES
        ):
            trace_id = next(iter(self.traces))
            count = len(self.pop(trace_id))
            unit = "span" if count == 1 else "spans"
            sys.stdout.write(
                f"dropped incomplete trace {trace_id.hex()} ({count} {unit})\n"
            )
            sys.stdout.flush()
        self.traces.setdefault(span.trace_id, []).append(copy)
        self.spans += 1
        self.bytes += size


_buffer = _Buffer()


class _Handler(server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("content-length") or 0)
        if not 0 <= length <= _MAX_BODY_BYTES:
            self.send_error(413)
            return
        request = trace_service_pb2.ExportTraceServiceRequest()
        request.ParseFromString(self.rfile.read(length))
        for resource_spans in request.resource_spans:
            for scope_spans in resource_spans.scope_spans:
                for span in scope_spans.spans:
                    if span.parent_span_id:
                        _buffer.add(span)
                    else:
                        _print_trace([*_buffer.pop(span.trace_id), span])
        payload = trace_service_pb2.ExportTraceServiceResponse()
        body = payload.SerializeToString()
        self.send_response(200)
        self.send_header("content-type", "application/x-protobuf")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        """Silence per-request logging."""


class _Server(server.HTTPServer):
    def server_bind(self) -> None:
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = int(port)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Print OTLP traces to the terminal as trees."
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help=(
            "Interface to bind (default: 127.0.0.1). "
            "The viewer has no authentication and is for a trusted network."
        ),
    )
    parser.add_argument("--port", type=int, default=4318)
    args = parser.parse_args()
    httpd = _Server((args.host, args.port), _Handler)
    sys.stdout.write(f"listening on http://{args.host}:{args.port}/v1/traces\n")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
