"""Shows: Offloading a blocking backend to a background thread.
Code: blocking
Run: uv run --frozen python examples/13_slow_backends.py
"""

import atexit
import logging
import queue
import threading
from collections.abc import Callable
from typing import Any

import anyspan

logger = logging.getLogger(__name__)
SendFn = Callable[[dict[str, Any]], object]


class ThreadAdapter(anyspan.InlineAdapter):
    def __init__(self, send: SendFn, limit: int = 10_000) -> None:
        self._send, self._limit, self.dropped = send, limit, 0
        self._queue: queue.SimpleQueue[Any] = queue.SimpleQueue()
        self._thread = threading.Thread(
            target=self._run, name="anyspan-worker", daemon=True
        )
        self._thread.start()

    def on_span_end(self, span: anyspan.Span, /) -> None:
        if self._queue.qsize() >= self._limit:
            self.dropped += 1
            return
        self._queue.put(span.model_dump(mode="json"))

    def flush(self, timeout: float | None = None) -> bool:
        t = self._thread
        if not t.is_alive() or threading.current_thread() is t:
            return False
        done = threading.Event()
        self._queue.put(done)
        return done.wait(timeout)

    def close(self, timeout: float | None = 5.0) -> bool:
        t = self._thread
        if t.is_alive() and threading.current_thread() is not t:
            self._queue.put(None)
            t.join(timeout)
        return not t.is_alive()

    def _run(self) -> None:
        while (item := self._queue.get()) is not None:
            if isinstance(item, threading.Event):
                item.set()
            else:
                try:
                    self._send(item)
                except Exception:
                    logger.exception("span export failed")


def main() -> None:
    sent: list[tuple[str, str]] = []
    # The backend waits for this event, which is set after both spans close.
    # So the output shows that closing a span does not wait for the backend.
    backend_ready = threading.Event()

    def send_to_backend(record: dict[str, Any]) -> None:
        backend_ready.wait()  # simulates a blocking HTTP or file write
        where = threading.current_thread().name
        sent.append((record["name"], where))
        print(f"thread backend got {record['name']!r} on {where}")

    adapter = ThreadAdapter(send_to_backend)
    anyspan.register(adapter)
    atexit.register(adapter.close)
    try:
        with anyspan.span("request"):
            with anyspan.span("query"):
                pass
        caller = threading.current_thread().name
        print(f"both spans closed on {caller} while backend was still waiting")
        assert not sent
        backend_ready.set()
        assert anyspan.flush(5.0)
        assert [name for name, _ in sent] == ["query", "request"]
        assert all(where == "anyspan-worker" for _, where in sent)
    finally:
        backend_ready.set()
        anyspan.unregister(adapter)
        assert adapter.close(5.0)


if __name__ == "__main__":
    main()
