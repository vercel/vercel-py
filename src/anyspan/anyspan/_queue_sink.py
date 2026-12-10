"""A sink that delivers on a background thread.

Code that opens a span must not wait for a tracing backend. :class:`QueueSink`
is a sink that only queues each snapshot it is pushed. One daemon thread
that it owns takes the snapshots off the queue in order and pushes them to
the sink it wraps. That sink therefore never runs on the thread that pushed
the span, and it gets one snapshot at a time.
"""

from __future__ import annotations

import atexit
import logging
import os
import threading
import weakref
from collections import deque
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing import Protocol

    class _Target(Protocol):
        def on_push(self, span: Any, /) -> None: ...


logger = logging.getLogger("anyspan")

# How long interpreter exit waits for queued snapshots to be delivered.
EXIT_FLUSH_TIMEOUT = 10.0

# How many spans can be in progress in one sink.
QUEUE_LIMIT = 10_000

_Queued = tuple[int, Any]  # the push number and the span snapshot


class QueueSink:
    """A sink that pushes to ``target`` from a thread of its own.

    Memory is bounded by ``limit``, the number of spans it has in progress:
    spans it has been pushed, or has admitted, whose end it has not yet
    delivered.

    - At the limit, a new span is turned away.  :func:`anyspan.span` asks
      :meth:`admit` before it starts a span, and the span becomes a no-op,
      as if telemetry were off.  ``rejected`` counts them.
    - A span that is in progress always gets its end delivered, so
      whatever was set up for it at its start is cleaned up.
    - Pushes in between are dropped, oldest first, when ``limit`` of them
      are waiting.  That loses nothing: each snapshot holds the whole span
      so far, so the one from the span's end delivers everything.
      ``dropped`` counts them.

    The sink that anyspan uses outside :func:`use_sink` is one of these,
    around the registered adapters.  Make your own to put a slow sink
    behind a thread::

        sink = anyspan.QueueSink(MySlowSink())
        with anyspan.use_sink(sink):
            ...  # pushes return at once
        sink.close()  # deliver what is queued, then stop the thread

    The thread starts at the first push.  Interpreter exit flushes each
    sink, for up to 10 seconds each.
    """

    def __init__(self, target: _Target, *, limit: int = QUEUE_LIMIT) -> None:
        self.target = target
        self.limit = limit
        self.dropped = 0
        self.rejected = 0
        # Tests set this to push to the target in the caller's thread.
        self.inline = False
        self._reset()
        _sinks.add(self)

    def _reset(self) -> None:
        # Also runs in a forked child: the thread does not exist there,
        # and the snapshots queued before the fork belong to the parent.
        self._changed = threading.Condition()
        self._updates: deque[_Queued] = deque()
        self._finals: deque[_Queued] = deque()
        self._next = 0  # the number of the next push
        self._busy = False  # the thread is pushing to the target
        self._flushes: list[tuple[int, threading.Event]] = []
        self._thread: threading.Thread | None = None
        self._closing = False
        # The spans in progress: id -> whether the final snapshot is queued.
        self._spans: dict[str, bool] = {}

    def admit(self, span_id: str, /) -> bool:
        """Reserve room for a new span; ``False`` when the sink is full.

        A span that is admitted counts as in progress until its final
        snapshot has been delivered.
        """
        if self.inline:
            return True
        with self._changed:
            admitted = self._admit(span_id)
            rejected = self.rejected
        if not admitted:
            self._warn_full(rejected)
        return admitted

    def _admit(self, span_id: str) -> bool:
        if span_id in self._spans:
            return True
        if len(self._spans) >= self.limit:
            self.rejected += 1
            return False
        self._spans[span_id] = False
        return True

    def _warn_full(self, rejected: int) -> None:
        if rejected == 1 or rejected % 1000 == 0:
            logger.warning(
                "telemetry is over capacity: %d spans are waiting for the "
                "adapters, which are slower than the code that opens spans; "
                "new spans are not recorded (%d so far)",
                self.limit,
                rejected,
            )

    def on_push(self, span: Any, /) -> None:
        """Queue ``span`` for the thread; return without waiting for it."""
        if self.inline:
            self.target.on_push(span)
            return
        final = span.ended_at is not None
        with self._changed:
            if not self._admit(span.id):
                # A span that was not opened with ``anyspan.span`` asks
                # for room at each push, so a later one can still get in.
                rejected = self.rejected
            elif final and self._spans[span.id]:
                # Pushed again while its end is still waiting.
                self.dropped += 1
                return
            else:
                rejected = 0
                if final:
                    self._spans[span.id] = True
                    self._finals.append((self._next, span))
                else:
                    if len(self._updates) >= self.limit:
                        self._updates.popleft()
                        self.dropped += 1
                    self._updates.append((self._next, span))
                self._next += 1
                self._changed.notify_all()
            start = self._thread is None
        if rejected:
            self._warn_full(rejected)
        elif start:
            self._start()

    def _start(self) -> None:
        with self._changed:
            if self._thread is not None:
                return
            thread = threading.Thread(
                target=self._run, name="anyspan-delivery", daemon=True
            )
            # Set before the start: the target may ask at once whether it
            # is running on this thread, by calling ``flush``.
            self._thread = thread
            try:
                thread.start()
            except RuntimeError:
                # The interpreter is shutting down and starts no more
                # threads: deliver the queued snapshots here.
                self._thread = None
                while self._updates or self._finals:
                    self._deliver(self._take())
                return

    def _take(self) -> _Queued:
        # The older of the two heads keeps the snapshots in push order.
        updates, finals = self._updates, self._finals
        if not finals or (updates and updates[0][0] < finals[0][0]):
            return updates.popleft()
        return finals.popleft()

    def _oldest(self) -> int:
        heads = [q[0][0] for q in (self._updates, self._finals) if q]
        return min(heads, default=self._next)

    def _run(self) -> None:
        changed = self._changed
        while True:
            with changed:
                self._busy = False
                while True:
                    # Every snapshot queued before a flush began is now
                    # delivered or dropped: let that flush return.
                    oldest = self._oldest()
                    waiting = self._flushes
                    self._flushes = [f for f in waiting if f[0] > oldest]
                    for number, done in waiting:
                        if number <= oldest:
                            done.set()
                    if self._updates or self._finals:
                        break
                    if self._closing:
                        self._closing = False
                        self._thread = None
                        return
                    changed.wait()
                item = self._take()
                self._busy = True
            self._deliver(item)

    def flush(self, timeout: float | None = None) -> bool:
        """Wait until the snapshots queued so far have reached the target.

        Returns ``False`` if ``timeout`` seconds pass first, or if this is
        the sink's own thread, which cannot wait for itself.
        """
        with self._changed:
            thread = self._thread
            if thread is None:
                return True
            if thread is threading.current_thread():
                return False
            if not self._busy and not self._updates and not self._finals:
                return True
            done = threading.Event()
            self._flushes.append((self._next, done))
            self._changed.notify_all()
        return done.wait(timeout)

    def close(self, timeout: float | None = None) -> bool:
        """Deliver what is queued, then stop the thread.

        A later push starts a new thread.  Returns ``False`` if ``timeout``
        seconds pass first, or if this is the sink's own thread.
        """
        with self._changed:
            thread = self._thread
            if thread is None:
                return True
            if thread is threading.current_thread():
                return False
            self._closing = True
            self._changed.notify_all()
        thread.join(timeout)
        return not thread.is_alive()

    def _deliver(self, item: _Queued) -> None:
        span = item[1]
        try:
            self.target.on_push(span)
        except Exception:
            logger.exception("telemetry sink %r raised in on_push", self.target)
        if span.ended_at is not None:
            # The span is over: make room for a new one.
            with self._changed:
                self._spans.pop(span.id, None)


# Every sink that exists, for the two process-wide hooks below.  Weak, so
# the hooks do not keep a sink alive.
_sinks: weakref.WeakSet[QueueSink] = weakref.WeakSet()


def _flush_at_exit() -> None:
    for sink in list(_sinks):
        sink.flush(EXIT_FLUSH_TIMEOUT)


def _reset_after_fork() -> None:
    for sink in list(_sinks):
        sink._reset()


atexit.register(_flush_at_exit)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)
