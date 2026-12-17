"""Tests for the OTLP terminal trace viewer."""

from __future__ import annotations

import contextlib
import http.client
import os
import queue
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from typing import Any

from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    OTLPSpanExporter,
)
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor

import anyspan
from anyspan import otel

_PARENT = (1).to_bytes(8, "big")


class _Viewer:
    def __init__(
        self,
        port: int,
        lines: queue.Queue[str | None],
        stderr: list[str],
        stderr_thread: threading.Thread,
    ) -> None:
        self.port = port
        self._lines = lines
        self._stderr = stderr
        self._stderr_thread = stderr_thread

    def post(self, body: bytes, length: int | None = None) -> int:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.putrequest("POST", "/v1/traces")
            conn.putheader(
                "Content-Length", str(len(body) if length is None else length)
            )
            conn.endheaders(body)
            response = conn.getresponse()
            response.read()
            return response.status
        finally:
            conn.close()

    def read_until(self, needle: str, *, timeout: float = 10) -> str:
        output = ""
        deadline = time.monotonic() + timeout
        while needle not in output:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                line = self._lines.get(timeout=remaining)
            except queue.Empty as exc:
                err = "".join(list(self._stderr))
                raise TimeoutError(
                    f"timed out after {timeout}s waiting for {needle!r}; "
                    f"stdout={output!r}, stderr={err!r}"
                ) from exc
            if line is None:
                self._stderr_thread.join(timeout=1)
                err = "".join(list(self._stderr))
                raise AssertionError(
                    f"viewer exited: stdout={output!r}, stderr={err!r}"
                )
            output += line
        return output


@contextlib.contextmanager
def _viewer() -> Iterator[_Viewer]:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    proc = subprocess.Popen(
        [
            sys.executable,
            "-u",
            "-m",
            "anyspan.utils.viewer",
            "--port",
            str(port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONUTF8": "1"},
    )
    lines: queue.Queue[str | None] = queue.Queue()
    stderr: list[str] = []

    def drain_stdout() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            lines.put(line)
        lines.put(None)

    def drain_stderr() -> None:
        assert proc.stderr is not None
        for line in proc.stderr:
            stderr.append(line)

    threading.Thread(target=drain_stdout, daemon=True).start()
    stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
    stderr_thread.start()
    try:
        viewer = _Viewer(port, lines, stderr, stderr_thread)
        viewer.read_until("listening on", timeout=60)
        yield viewer
    finally:
        proc.kill()
        proc.wait(timeout=10)


def _encode(*spans: dict[str, Any]) -> bytes:
    request = trace_service_pb2.ExportTraceServiceRequest()
    scope_spans = request.resource_spans.add().scope_spans.add()
    for span in spans:
        scope_spans.spans.add(**span)
    return bytes(request.SerializeToString())


def _orphan(trace: int, span: int = 2, **extra: Any) -> dict[str, Any]:
    return {
        "trace_id": trace.to_bytes(16, "big"),
        "span_id": span.to_bytes(8, "big"),
        "parent_span_id": _PARENT,
        "name": f"orphan-{trace}-{span}",
        **extra,
    }


def _root(trace: int, name: str) -> dict[str, Any]:
    return {
        "trace_id": trace.to_bytes(16, "big"),
        "span_id": _PARENT,
        "name": name,
    }


def test_trace_prints_when_root_arrives() -> None:
    with _viewer() as viewer:
        provider = TracerProvider()
        endpoint = f"http://127.0.0.1:{viewer.port}/v1/traces"
        provider.add_span_processor(
            SimpleSpanProcessor(OTLPSpanExporter(endpoint=endpoint))
        )
        adapter = otel.OtelAdapter(tracer_provider=provider)
        anyspan.register(adapter)
        try:
            with anyspan.span("parent"):
                with anyspan.span("child-a"):
                    pass
                with anyspan.span("child-b"):
                    pass
        finally:
            anyspan.unregister(adapter)
            adapter.shutdown()

        output = viewer.read_until("child-b")
        assert "parent" in output
        assert "├─ child-a" in output
        assert "└─ child-b" in output


def test_span_limit_drops_oldest_incomplete_trace() -> None:
    with _viewer() as viewer:
        assert viewer.post(_encode(_orphan(1, 2), _orphan(1, 3))) == 200
        for batch in range(10):
            orphans = [_orphan(100 + batch * 500 + i) for i in range(500)]
            assert viewer.post(_encode(*orphans)) == 200
        assert viewer.post(_encode(_root(1, "late-root"))) == 200

        output = viewer.read_until("late-root")
        first = (1).to_bytes(16, "big").hex()
        assert f"dropped incomplete trace {first} (2 spans)" in output
        assert "orphan-1-" not in output


def test_byte_limit_drops_trace_that_never_ends() -> None:
    big = [{"key": "a", "value": {"string_value": "x" * 2**20}}]
    with _viewer() as viewer:
        for span in range(70):
            assert (
                viewer.post(_encode(_orphan(1, span + 2, attributes=big)))
                == 200
            )
        assert viewer.post(_encode(_root(2, "sentinel"))) == 200

        output = viewer.read_until("sentinel")
        assert (
            f"dropped incomplete trace {(1).to_bytes(16, 'big').hex()}"
            in output
        )


def test_oversized_request_is_refused_before_read() -> None:
    with _viewer() as viewer:
        assert viewer.post(b"", length=21 * 1024 * 1024) == 413
        assert viewer.post(b"", length=-1) == 413
        assert viewer.post(_encode(_root(3, "after-413"))) == 200
        viewer.read_until("after-413")


def test_buffer_keeps_a_copy_not_the_request() -> None:
    from anyspan.utils import viewer

    request = trace_service_pb2.ExportTraceServiceRequest()
    span = (
        request.resource_spans.add().scope_spans.add().spans.add(**_orphan(1))
    )
    buffer = viewer._Buffer()
    buffer.add(span)
    span.name = "changed"
    assert buffer.traces[(1).to_bytes(16, "big")][0].name == "orphan-1-2"


def test_duplicate_span_ids_render_once() -> None:
    import io

    from anyspan.utils import viewer

    depth = 16
    trace_id = (10).to_bytes(16, "big")
    spans: list[dict[str, Any]] = []
    for level in range(1, depth + 1):
        for copy in range(2):
            spans.append(
                {
                    "trace_id": trace_id,
                    "span_id": (level + 1).to_bytes(8, "big"),
                    "parent_span_id": level.to_bytes(8, "big"),
                    "name": f"level-{level}-copy-{copy}",
                }
            )
    spans.append(_root(10, "dup-root"))
    distinct_ids = depth + 1

    request = trace_service_pb2.ExportTraceServiceRequest()
    request.ParseFromString(_encode(*spans))
    buffer = viewer._Buffer()
    output = io.StringIO()
    start = time.monotonic()
    with contextlib.redirect_stdout(output):
        for resource_spans in request.resource_spans:
            for scope_spans in resource_spans.scope_spans:
                for span in scope_spans.spans:
                    if span.parent_span_id:
                        buffer.add(span)
                    else:
                        viewer._print_trace([*buffer.pop(span.trace_id), span])
    elapsed = time.monotonic() - start

    lines = output.getvalue().splitlines()
    assert len(lines) == 1 + distinct_ids
    assert any("level-16-copy-1" in line for line in lines)
    assert all("level-16-copy-0" not in line for line in lines)
    assert elapsed < 1.0
