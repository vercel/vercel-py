"""Run a blocking adapter on a thread of its own.

anyspan calls adapters in the thread that pushes a span, so an adapter must
not block.  :func:`threaded` wraps one that does: the wrapper's callbacks
only copy and queue, and one daemon thread per wrapper makes the real calls
in order.
"""

from __future__ import annotations

import atexit
import contextvars
import logging
import os
import threading
import time
import weakref
from collections import deque
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from ._core import AdapterCallable, AdapterProtocol, Span
    from .data import SpanEvent

logger = logging.getLogger("anyspan")

# How long interpreter exit waits for each wrapper to deliver its queue.
EXIT_FLUSH_TIMEOUT = 10.0

# How many spans one wrapper can have in progress.
QUEUE_LIMIT = 10_000

# What waits for the thread: the push number, then one of
#   ("start", span copy)
#   ("event", span id, index of the event in the span, event)
#   ("end", span copy)
_Queued = tuple[Any, ...]


class ThreadedAdapter:
    """An adapter that calls ``target`` from a thread of its own.

    Make one with :func:`threaded`.

    Each callback returns at once.  ``on_span_start`` and ``on_span_end``
    queue a copy of the span, and ``on_span_event`` queues the event, so
    ``target`` never sees a span that the pushing code is still changing.
    ``target`` gets its three callbacks in the same order, one at a time,
    from one thread.  Spans of unrelated traces interleave there, so each
    span's callbacks run in a ``contextvars`` context of its own, copied
    from its parent span's; a vendor SDK that keeps its current span in a
    context variable sees the nesting it expects.

    Memory is bounded by ``limit``, the number of spans in progress: spans
    that have started and whose end ``target`` has not yet been given.

    - At the limit, a span that starts is ignored, with its events and its
      end.  ``rejected`` counts them.
    - A span that is in progress always gets its end delivered, so
      ``target`` can clean up what it set up at the start.
    - Starts and events are dropped, oldest first, when ``limit`` of them
      are waiting.  That loses nothing: the copy made at the span's end
      holds the whole span, and ``target`` then gets what it missed, in
      order, right before the end.  ``dropped`` counts them.

    Interpreter exit flushes each wrapper, for up to 10 seconds each.
    """

    def __init__(
        self,
        target: AdapterProtocol | AdapterCallable,
        *,
        limit: int = QUEUE_LIMIT,
    ) -> None:
        self.target = cast("AdapterProtocol", target)
        self.limit = limit
        self.dropped = 0
        self.rejected = 0
        self._reset()
        _wrappers.add(self)

    def __repr__(self) -> str:
        return f"threaded({self.target!r})"

    def _reset(self) -> None:
        # Also runs in a forked child: the thread does not exist there,
        # and what was queued before the fork belongs to the parent.
        self._changed = threading.Condition()
        self._updates: deque[_Queued] = deque()  # starts and events
        self._finals: deque[_Queued] = deque()  # ends
        self._next = 0  # the number of the next push
        self._busy = False  # the thread is calling the target
        self._flushes: list[tuple[int, threading.Event]] = []
        self._thread: threading.Thread | None = None
        self._closing = False
        # The spans in progress: id -> [events seen, ends not yet delivered]
        self._spans: dict[str, list[int]] = {}
        # What the thread knows of each span it has started on the target:
        # id -> [the target's span, events delivered, context]
        self._views: dict[str, list[Any]] = {}

    # the adapter callbacks: they run in the thread that pushes the span

    def on_span_start(self, span: Span, /) -> None:
        with self._changed:
            progress = self._spans.get(span.id)
            if progress is None:
                if len(self._spans) >= self.limit:
                    self.rejected += 1
                    rejected = self.rejected
                else:
                    rejected = 0
                    self._spans[span.id] = [0, 0]
            else:
                # Pushed again after its end, which is still waiting.
                rejected = 0
                progress[0] = 0
        if rejected:
            if rejected == 1 or rejected % 1000 == 0:
                logger.warning(
                    "%r is over capacity: %d spans are waiting for it, "
                    "and it is slower than the code that opens spans; "
                    "new spans are not delivered to it (%d so far)",
                    self,
                    self.limit,
                    rejected,
                )
            return
        if span.ended_at is not None:
            return  # arrives complete: the end delivers it whole
        copy = span.model_copy(deep=True)
        # ``on_span_event`` follows for each event that is already there.
        del copy.events[:]
        self._queue(("start", copy), final=False)

    def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        with self._changed:
            progress = self._spans.get(span.id)
            if progress is None:
                return  # the span was turned away
            index = progress[0]
            progress[0] += 1
        if span.ended_at is None:
            self._queue(("event", span.id, index, event), final=False)

    def on_span_end(self, span: Span, /) -> None:
        with self._changed:
            progress = self._spans.get(span.id)
            if progress is None:
                return  # the span was turned away
            progress[1] += 1
        self._queue(("end", span.model_copy(deep=True)), final=True)

    def _queue(self, item: _Queued, *, final: bool) -> None:
        with self._changed:
            if final:
                self._finals.append((self._next, *item))
            else:
                if len(self._updates) >= self.limit:
                    self._updates.popleft()
                    self.dropped += 1
                self._updates.append((self._next, *item))
            self._next += 1
            self._changed.notify_all()
            start = self._thread is None
        if start:
            self._start()

    # the thread

    def _start(self) -> None:
        with self._changed:
            if self._thread is not None:
                return
            thread = threading.Thread(
                target=self._run, name="anyspan-threaded", daemon=True
            )
            # Set before the start: the target may ask at once whether it
            # is running on this thread, by calling ``flush``.
            self._thread = thread
            try:
                thread.start()
            except RuntimeError:
                # The interpreter is shutting down and starts no more
                # threads: deliver what is queued here.
                self._thread = None
                while self._updates or self._finals:
                    self._deliver(self._take())

    def _take(self) -> _Queued:
        # The older of the two heads keeps everything in push order.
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
                    # Everything queued before a flush began is now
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

    def _deliver(self, item: _Queued) -> None:
        if item[1] == "start":
            self._deliver_start(item[2])
        elif item[1] == "event":
            self._deliver_event(item[2], item[3], item[4])
        else:
            self._deliver_end(item[2])

    def _call(
        self, context: contextvars.Context, callback: str, *args: Any
    ) -> None:
        # One failed callback must not cost the span its later ones.
        try:
            context.run(getattr(self.target, callback), *args)
        except Exception:
            logger.exception("telemetry adapter %r raised", self.target)

    def _deliver_start(self, span: Span) -> list[Any]:
        parent = self._views.get(span.parent_id or "")
        context = parent[2].copy() if parent else contextvars.Context()
        view = self._views[span.id] = [span, 0, context]
        self._call(context, "on_span_start", span)
        return view

    def _deliver_event(self, span_id: str, index: int, event: Any) -> None:
        view = self._views.get(span_id)
        if view is None or index != view[1]:
            # The start or an earlier event was dropped.  Keep the order:
            # the end delivers this event with the ones before it.
            return
        span, _, context = view
        span.events.append(event)
        view[1] += 1
        self._call(context, "on_span_event", span, event)

    def _deliver_end(self, final: Span) -> None:
        try:
            view = self._views.get(final.id)
            if view is None:
                view = self._deliver_start(final)
            span, delivered, context = view
            # Keep the object the target already has, with the final
            # fields.
            span.__dict__.update(final.__dict__)
            for event in final.events[delivered:]:
                view[1] += 1
                self._call(context, "on_span_event", span, event)
            self._call(context, "on_span_end", span)
        finally:
            self._views.pop(final.id, None)
            with self._changed:
                progress = self._spans.get(final.id)
                if progress is not None:
                    progress[1] -= 1
                    if progress[1] <= 0:
                        # The span is over: make room for a new one.
                        del self._spans[final.id]

    # waiting for the thread

    def flush(self, timeout: float | None = None) -> bool:
        """Wait until ``target`` has received everything queued so far.

        Then flush ``target`` too, if it has a ``flush``.  Returns
        ``False`` if ``timeout`` seconds pass first, or if this is the
        wrapper's own thread, which cannot wait for itself.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._changed:
            thread = self._thread
            if thread is threading.current_thread():
                return False
            if thread is None or not (
                self._busy or self._updates or self._finals
            ):
                done = None
            else:
                done = threading.Event()
                self._flushes.append((self._next, done))
                self._changed.notify_all()
        if done is not None and not done.wait(timeout):
            return False
        flush_target = getattr(self.target, "flush", None)
        if flush_target is None:
            return True
        left = (
            None if deadline is None else max(0.0, deadline - time.monotonic())
        )
        return flush_target(left) is not False

    def close(self, timeout: float | None = None) -> bool:
        """Deliver what is queued, then stop the thread.

        A later span starts a new thread.  Returns ``False`` if ``timeout``
        seconds pass first, or if this is the wrapper's own thread.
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


def threaded(
    adapter: AdapterProtocol | AdapterCallable, *, limit: int = QUEUE_LIMIT
) -> ThreadedAdapter:
    """Wrap ``adapter`` so that it runs on a thread of its own.

    Use it for an adapter that blocks, for example one that writes a file
    or sends a request in its callbacks::

        anyspan.register(anyspan.threaded(MyHttpAdapter()))

    The code that opens spans then never waits for ``adapter``.  See
    :class:`ThreadedAdapter` for the order of the calls, the ``limit``, and
    ``flush`` and ``close``.
    """
    return ThreadedAdapter(adapter, limit=limit)


# Every wrapper that exists, for the two process-wide hooks below.  Weak,
# so the hooks do not keep a wrapper alive.
_wrappers: weakref.WeakSet[ThreadedAdapter] = weakref.WeakSet()


def _flush_at_exit() -> None:
    for wrapper in list(_wrappers):
        wrapper.flush(EXIT_FLUSH_TIMEOUT)


def _reset_after_fork() -> None:
    for wrapper in list(_wrappers):
        wrapper._reset()


atexit.register(_flush_at_exit)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)
