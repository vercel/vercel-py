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

# How many span snapshots can wait for the thread.
QUEUE_LIMIT = 10_000

_Queued = tuple[int, Any]  # the push number and the span snapshot


class QueueSink:
    """A sink that pushes to ``target`` from a thread of its own.

    It keeps a bounded queue of snapshots.  A snapshot holds the whole span
    so far, so a later snapshot of a span replaces every earlier one; the
    last one, pushed when the span ends, is *final*.  When the queue is
    full, the newest snapshot gets in and the oldest one that is not final
    is dropped: the span's final snapshot still delivers everything.  Only
    when the queue holds nothing but final snapshots is the oldest of
    those dropped, and that span's end is lost.  ``limit`` is the size of
    the queue and ``dropped`` counts the snapshots dropped so far.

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

    def on_push(self, span: Any, /) -> None:
        """Queue ``span`` for the thread; return without waiting for it."""
        if self.inline:
            self.target.on_push(span)
            return
        final = span.ended_at is not None
        with self._changed:
            dropped = 0
            if len(self._updates) + len(self._finals) >= self.limit:
                (self._updates or self._finals).popleft()
                self.dropped = dropped = self.dropped + 1
            (self._finals if final else self._updates).append(
                (self._next, span)
            )
            self._next += 1
            self._changed.notify_all()
            start = self._thread is None
        if dropped == 1 or (dropped % 1000 == 0 and dropped):
            logger.warning(
                "telemetry delivery queue is full (%d snapshots): adapters "
                "are slower than the code that pushes spans; dropped %d "
                "snapshots so far",
                self.limit,
                dropped,
            )
        if start:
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
        try:
            self.target.on_push(item[1])
        except Exception:
            logger.exception("telemetry sink %r raised in on_push", self.target)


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
