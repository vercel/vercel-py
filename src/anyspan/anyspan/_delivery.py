"""Adapters whose work must not run in the code that opens spans.

anyspan calls adapters in the thread that pushes a span, so an adapter must
not block there.  This module holds the two ways to move the work
elsewhere:

- a thread: :class:`BlockingAdapter`, or :func:`threaded` around an
  adapter that you do not own;
- a task of your event loop: :class:`NonBlockingAdapter`.

Both put a quick front in the registry.  The front's callbacks only copy
and queue.  What takes the queue differs, and the delivery itself is
written once, as coroutines: the task awaits them, and the thread runs
them to the end with :func:`_run_now`, because a blocking adapter never
makes them wait.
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
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Any, Self, TypeVar, cast

import anyio
import anyio.from_thread

if TYPE_CHECKING:
    from collections.abc import Coroutine
    from types import TracebackType

    from ._core import AdapterCallable, AdapterProtocol, Span
    from .data import SpanEvent

_T = TypeVar("_T")

logger = logging.getLogger("anyspan")

# How long interpreter exit waits for each thread to deliver its queue.
EXIT_FLUSH_TIMEOUT = 10.0

# How many spans one front can have in progress.
QUEUE_LIMIT = 10_000

# What waits for the thread: the push number, then one of
#   ("start", span copy)
#   ("event", span id, index of the event in the span, event)
#   ("end", span copy)
_Queued = tuple[Any, ...]


def _run_now(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run a coroutine that never suspends, and return its result."""
    try:
        coro.send(None)
    except StopIteration as exc:
        return exc.value  # type: ignore[no-any-return]
    else:
        raise RuntimeError(f"{coro!r} did not finish without waiting")
    finally:
        coro.close()


class _Front:
    """The quick adapter that stands in the registry for a slow one.

    Its callbacks copy and queue.  A subclass takes the queue and makes
    the calls to ``target``; :class:`ThreadedAdapter` documents the rules
    that both follow.
    """

    def __init__(
        self,
        target: object,
        *,
        limit: int = QUEUE_LIMIT,
    ) -> None:
        self.target: Any = target
        self.limit = limit
        self.dropped = 0
        self.rejected = 0
        self._reset()

    def _reset(self) -> None:
        # Also runs in a forked child: the thread does not exist there,
        # and what was queued before the fork belongs to the parent.
        self._changed = threading.Condition()
        self._updates: deque[_Queued] = deque()  # starts and events
        self._finals: deque[_Queued] = deque()  # ends
        self._next = 0  # the number of the next push
        self._busy = False  # a callback of the target is running
        self._flushes: list[tuple[int, threading.Event]] = []
        self._closing = False
        # The spans in progress: id -> [events seen, ends not yet delivered]
        self._spans: dict[str, list[int]] = {}
        # What is known of each span that has been started on the target:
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
        self._wake()

    def _wake(self) -> None:
        """Tell whatever takes the queue that there is something in it."""
        raise NotImplementedError

    async def _call(
        self, context: contextvars.Context, callback: str, *args: Any
    ) -> None:
        """Make one callback of the target."""
        raise NotImplementedError

    # taking the queue

    def _take(self) -> _Queued | None:
        """Take the oldest item; ``None`` when there is none.

        Call it with ``_changed`` held, when no callback is running.
        """
        self._busy = False
        # Everything queued before a flush began is now delivered or
        # dropped: let that flush return.
        updates, finals = self._updates, self._finals
        heads = [q[0][0] for q in (updates, finals) if q]
        oldest = min(heads, default=self._next)
        waiting = self._flushes
        self._flushes = [f for f in waiting if f[0] > oldest]
        for number, done in waiting:
            if number <= oldest:
                done.set()
        if not heads:
            return None
        self._busy = True
        # The older of the two heads keeps everything in push order.
        if not finals or (updates and updates[0][0] < finals[0][0]):
            return updates.popleft()
        return finals.popleft()

    async def _deliver(self, item: _Queued) -> None:
        if item[1] == "start":
            await self._deliver_start(item[2])
        elif item[1] == "event":
            await self._deliver_event(item[2], item[3], item[4])
        else:
            await self._deliver_end(item[2])

    async def _deliver_start(self, span: Span) -> list[Any]:
        parent = self._views.get(span.parent_id or "")
        context = parent[2].copy() if parent else contextvars.Context()
        view = self._views[span.id] = [span, 0, context]
        await self._call(context, "on_span_start", span)
        return view

    async def _deliver_event(
        self, span_id: str, index: int, event: Any
    ) -> None:
        view = self._views.get(span_id)
        if view is None or index != view[1]:
            # The start or an earlier event was dropped.  Keep the order:
            # the end delivers this event with the ones before it.
            return
        span, _, context = view
        span.events.append(event)
        view[1] += 1
        await self._call(context, "on_span_event", span, event)

    async def _deliver_end(self, final: Span) -> None:
        try:
            view = self._views.get(final.id)
            if view is None:
                view = await self._deliver_start(final)
            span, delivered, context = view
            # Keep the object the target already has, with the final
            # fields.
            span.__dict__.update(final.__dict__)
            for event in final.events[delivered:]:
                view[1] += 1
                await self._call(context, "on_span_event", span, event)
            await self._call(context, "on_span_end", span)
        finally:
            self._views.pop(final.id, None)
            with self._changed:
                progress = self._spans.get(final.id)
                if progress is not None:
                    progress[1] -= 1
                    if progress[1] <= 0:
                        # The span is over: make room for a new one.
                        del self._spans[final.id]

    def _wait(self, timeout: float | None) -> bool:
        """Block until everything queued so far has been delivered."""
        with self._changed:
            if not (self._busy or self._updates or self._finals):
                return True
            done = threading.Event()
            self._flushes.append((self._next, done))
        self._wake()
        return done.wait(timeout)


class ThreadedAdapter(_Front):
    """An adapter that calls ``target`` from a thread of its own.

    Make one with :func:`threaded`, or subclass :class:`BlockingAdapter`,
    which :func:`register` wraps in one for you.

    Each of its callbacks returns at once.  ``on_span_start`` and
    ``on_span_end`` queue a copy of the span, and ``on_span_event`` queues
    the event, so ``target`` never sees a span that the pushing code is
    still changing.  ``target`` gets its three callbacks in the same
    order, one at a time, from one daemon thread.  Spans of unrelated
    traces interleave there, so each span's callbacks run in a
    ``contextvars`` context of its own, copied from its parent span's; a
    vendor SDK that keeps its current span in a context variable sees the
    nesting it expects.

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

    Interpreter exit flushes each one, for up to 10 seconds each.
    """

    def __init__(
        self,
        target: AdapterProtocol | AdapterCallable,
        *,
        limit: int = QUEUE_LIMIT,
    ) -> None:
        self._thread: threading.Thread | None = None
        super().__init__(target, limit=limit)
        _threads.add(self)

    def __repr__(self) -> str:
        return f"threaded({self.target!r})"

    def _reset(self) -> None:
        super()._reset()
        self._thread = None

    def _wake(self) -> None:
        # The thread waits on ``_changed``, which ``_queue`` has notified.
        if self._thread is None:
            self._start()

    async def _call(
        self, context: contextvars.Context, callback: str, *args: Any
    ) -> None:
        # One failed callback must not cost the span its later ones.
        try:
            context.run(getattr(self.target, callback), *args)
        except Exception:
            logger.exception("telemetry adapter %r raised", self.target)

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
                while (item := self._take()) is not None:
                    _run_now(self._deliver(item))

    def _run(self) -> None:
        changed = self._changed
        while True:
            with changed:
                while (item := self._take()) is None:
                    if self._closing:
                        self._closing = False
                        self._thread = None
                        return
                    changed.wait()
            _run_now(self._deliver(item))

    # waiting for the thread

    def flush(self, timeout: float | None = None) -> bool:
        """Wait until ``target`` has received everything queued so far.

        Then flush ``target`` too, if it has a ``flush``.  Returns
        ``False`` if ``timeout`` seconds pass first, or if this is the
        wrapper's own thread, which cannot wait for itself.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        thread = self._thread
        if thread is threading.current_thread():
            return False
        if thread is not None and not self._wait(timeout):
            return False
        flush_target = getattr(self.target, "flush", None)
        if flush_target is None:
            return True
        left = None
        if deadline is not None:
            left = max(0.0, deadline - time.monotonic())
        return flush_target(left) is not False

    def stop(self) -> None:
        """Let the thread deliver what is queued and then end.

        Does not wait for it; :meth:`close` does.
        """
        with self._changed:
            if self._thread is not None:
                self._closing = True
                self._changed.notify_all()

    def close(self, timeout: float | None = None) -> bool:
        """Deliver what is queued, then stop the thread.

        A later span starts a new thread.  Returns ``False`` if ``timeout``
        seconds pass first, or if this is the wrapper's own thread.
        """
        thread = self._thread
        if thread is None:
            return True
        if thread is threading.current_thread():
            return False
        self.stop()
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


class BlockingAdapter:
    """Base class of an adapter whose callbacks block.

    Subclass it and override the callbacks you need, with plain ``def``.
    They may write files, send requests, or call a blocking vendor client::

        class Backend(anyspan.BlockingAdapter):
            def on_span_end(self, span):
                requests.post(URL, json=span.model_dump(mode="json"))

        anyspan.register(Backend())

    :func:`register` gives the adapter a thread of its own (a
    :class:`ThreadedAdapter`), so the code that opens spans, and an event
    loop that it may run on, never waits for the callbacks.  They are
    called in order, one at a time, with copies of the spans.

    :func:`flush` waits until the adapter has received what is queued, and
    then calls its ``flush(timeout)`` if it defines one.  After
    :func:`unregister`, the thread delivers what is queued and ends.
    """

    #: The number of spans that can be in progress; see
    #: :class:`ThreadedAdapter`.
    limit: int = QUEUE_LIMIT

    def on_span_start(self, span: Span, /) -> None:
        """Handle the start of ``span``."""

    def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Handle one new event of ``span``."""

    def on_span_end(self, span: Span, /) -> None:
        """Handle the end of ``span``."""

    # Created lazily so that a subclass keeps its ``__init__`` entirely to
    # itself, and name-mangled so that it can't collide with its attributes.
    __front: ThreadedAdapter | None = None

    def _anyspan_front(self) -> ThreadedAdapter:
        """Return the quick adapter that the registry holds for this one."""
        if self.__front is None:
            self.__front = ThreadedAdapter(
                cast("AdapterProtocol", self), limit=self.limit
            )
        return self.__front


class _TaskFront(_Front):
    """Delivers to a :class:`NonBlockingAdapter` from a task of its loop."""

    def __init__(self, target: object, *, limit: int) -> None:
        self._stack: AsyncExitStack | None = None
        self._portal: anyio.from_thread.BlockingPortal | None = None
        self._loop_thread: int | None = None
        # Set by the task when it finds the queue empty, taken by whoever
        # queues next.
        self._wakeup: anyio.Event | None = None
        super().__init__(target, limit=limit)
        _tasks.add(self)

    def __repr__(self) -> str:
        return repr(self.target)

    def _reset(self) -> None:
        super()._reset()
        # In a forked child the event loop is gone.
        self._stack = self._portal = self._loop_thread = self._wakeup = None

    async def start(self) -> None:
        if self._stack is not None:
            raise RuntimeError(f"{self.target!r} is already running")
        stack = AsyncExitStack()
        portal = await stack.enter_async_context(
            anyio.from_thread.BlockingPortal()
        )
        tasks = await stack.enter_async_context(anyio.create_task_group())
        with self._changed:
            self._closing = False
            self._portal = portal
            self._loop_thread = threading.get_ident()
            self._stack = stack
        tasks.start_soon(self._work)

    async def stop(self) -> None:
        stack = self._stack
        if stack is None:
            return
        with self._changed:
            self._closing = True
        self._wake()
        try:
            # Waits for the task, which ends once the queue is empty.
            await stack.aclose()
        finally:
            with self._changed:
                self._stack = self._portal = self._loop_thread = None
                self._wakeup = None

    async def _work(self) -> None:
        while True:
            with self._changed:
                item = self._take()
                if item is None:
                    if self._closing:
                        return
                    wakeup = self._wakeup = anyio.Event()
            if item is None:
                await wakeup.wait()
            else:
                await self._deliver(item)

    def _wake(self) -> None:
        with self._changed:
            wakeup, self._wakeup = self._wakeup, None
            portal, loop_thread = self._portal, self._loop_thread
        if wakeup is None or portal is None:
            return  # the task is busy, or there is none
        if threading.get_ident() == loop_thread:
            wakeup.set()
            return
        try:
            # Spans end in any thread: cross to the loop's.
            portal.start_task_soon(wakeup.set)
        except RuntimeError:
            pass  # the loop is shutting down

    async def _call(
        self, context: contextvars.Context, callback: str, *args: Any
    ) -> None:
        # One failed callback must not cost the span its later ones.
        try:
            await getattr(self.target, callback)(*args)
        except Exception:
            logger.exception("telemetry adapter %r raised", self.target)

    def flush(self, timeout: float | None = None) -> bool:
        """Wait, in another thread, until the task has emptied the queue.

        Returns ``False`` if ``timeout`` seconds pass first, if the adapter
        is not running, or on the event loop's own thread, where waiting
        would stop the task that is waited for.
        """
        with self._changed:
            pending = bool(self._busy or self._updates or self._finals)
            loop_thread = self._loop_thread
        if not pending:
            return True
        if loop_thread is None or loop_thread == threading.get_ident():
            return False
        return self._wait(timeout)


class NonBlockingAdapter:
    """Base class of an adapter whose callbacks are ``async def``.

    Subclass it and override the callbacks you need.  They may await an
    async client.  Enter the adapter with ``async with`` on the event loop
    that should run them, and register it::

        class Backend(anyspan.NonBlockingAdapter):
            async def on_span_end(self, span):
                await client.post(URL, json=span.model_dump(mode="json"))

        async with Backend() as backend:
            anyspan.register(backend)
            ...  # the application runs
            anyspan.unregister(backend)

    Entering starts one task on that loop, which calls the callbacks in
    order, one at a time, with copies of the spans.  The code that opens
    spans never waits for them, on the loop or in any other thread.
    Leaving the block delivers what is queued and ends the task.  Spans
    pushed while the adapter is not entered wait in its queue, within its
    limit.  It works with asyncio and with Trio.

    :func:`flush` waits for the queue when you call it in another thread
    (``await asyncio.to_thread(anyspan.flush)``).  On the loop's own
    thread it cannot wait, and returns ``False`` if spans are queued.
    """

    #: The number of spans that can be in progress.  At the limit a new
    #: span is ignored by this adapter; see :class:`ThreadedAdapter`.
    limit: int = QUEUE_LIMIT

    async def on_span_start(self, span: Span, /) -> None:
        """Handle the start of ``span``."""

    async def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Handle one new event of ``span``."""

    async def on_span_end(self, span: Span, /) -> None:
        """Handle the end of ``span``."""

    __front: _TaskFront | None = None

    def _anyspan_front(self) -> _TaskFront:
        """Return the quick adapter that the registry holds for this one."""
        if self.__front is None:
            self.__front = _TaskFront(self, limit=self.limit)
        return self.__front

    async def __aenter__(self) -> Self:
        await self._anyspan_front().start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._anyspan_front().stop()


# Every thread front that exists, for the two process-wide hooks below.
# Weak, so the hooks do not keep one alive.
_threads: weakref.WeakSet[ThreadedAdapter] = weakref.WeakSet()
# Task fronts only need the fork hook: their queues live and die with the
# event loop that runs them.
_tasks: weakref.WeakSet[_TaskFront] = weakref.WeakSet()


def _flush_at_exit() -> None:
    for front in list(_threads):
        front.flush(EXIT_FLUSH_TIMEOUT)


def _reset_after_fork() -> None:
    for front in [*_threads, *_tasks]:
        front._reset()


atexit.register(_flush_at_exit)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)
