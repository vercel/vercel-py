"""Telemetry API: spans, sinks, and adapters.

:class:`Span` is a record of work. It carries ids, timestamps, parent id, and
work-specific data::

    with anyspan.span("retrieval") as sp:
        sp.set_attrs(query=q)
        docs = search(q)
        sp.set_attrs(count=len(docs))

Nesting is automatic: the current span is tracked using a context var.

Every span that starts must also end, in the same process: a span that
is started and never ended keeps its place in the sink for the life of the
process (see :class:`QueueSink`).  There are three ways to open a span.
Use the first one that fits.

1. ``with``, when the work is one block of code.  The span ends when the
   block does, also when it raises::

    with anyspan.span("retrieval") as sp:
        ...

2. :class:`contextlib.ExitStack`, when the span must outlive the block
   that opens it, for example a span that one method opens and another
   closes, or a number of spans that is not known in advance.  The stack
   ends the spans in the right order, also when one of them raises::

    class Session:
        def open(self) -> None:
            self._stack = contextlib.ExitStack()
            self._span = self._stack.enter_context(anyspan.span("session"))

        def close(self) -> None:
            self._stack.close()

   Open and close such a span in the same task.  If other spans run
   beside it rather than inside it, pass ``set_as_current=False``.

3. The manual API, when you need to set fields before the span starts or
   to control each push.  :func:`create_span` makes the span,
   :meth:`Span.push` delivers a snapshot of it to the current *sink*, and
   ``try``/``finally`` makes sure that the span ends::

    sp = anyspan.create_span("turn")         # identity only, reports nothing
    sp.set_attrs(session=sid)
    sp.stamp_start().push()                  # visible to sinks/adapters
    error = None
    try:
        with anyspan.use_span(sp):           # children parent under it
            ...
    except BaseException as exc:
        error = exc
        raise
    finally:
        sp.stamp_end(error=error).push()     # complete

Because ``Span`` is a pydantic model it crosses process boundaries like
any other data (``model_dump`` / ``model_validate``); you can restore it
and set it as current using :func:`use_span` or pass to a child span explicity.
For a span that starts in one process and ends in another, do not push its
start.  Carry the span as data, and push it once, complete, where it ends::

    sp = anyspan.create_span("turn").stamp_start()
    payload = sp.model_dump(mode="json")     # nothing pushed here
    ...                                      # elsewhere, later:
    sp = anyspan.Span.model_validate(payload)
    sp.stamp_end().push()                    # delivered whole

The same API serves blocking and async code: nothing here awaits, so use
a plain ``with`` inside ``async def`` too.  Opening, pushing and closing a
span only records it and puts a snapshot on a queue.

An adapter processes spans and decides what to do with them::

    class MyAdapter:
        def on_span_start(self, span): ...
        def on_span_end(self, span): ...
        def on_span_event(self, span, event): ...

    anyspan.register(MyAdapter())

Adapters dispatch on the type of ``span.data``.  An adapter that crashes
is logged and skipped, it never kills the run.

Adapter callbacks run on one background delivery thread, in push order,
never on the thread that pushed the span.  That is where the I/O to a
tracing backend belongs.  :func:`flush` waits for the queue to empty; call
it before a process or a serverless invocation ends.

:func:`adapter` builds an adapter from a generator function or
class, using the pytest fixture-style trick.

A :class:`Sink` is what sits *before* the adapters and routes span snapshots.
It exists, again, because of the durable execution case: the user can control
whether spans in the current context get sent to telemetry adapters, collected
into a list to be pushed later, or discarded.

:func:`use_sink` sets the current sink.

If telemetry is off, i.e. no adapters registered and no sink used, the module
doesn't use random or read the clock.

A :class:`SpanEvent` is a named, timestamped milestone inside a span's
lifetime (``first_token``, ``hook_resolved``, ...): append it to
``span.events`` and push.

Span timestamps come from the ambient clock (:func:`now_ns`);
:func:`use_time` overrides it per-context, e.g. with a deterministic
clock inside a durable workflow.
"""

from __future__ import annotations

import contextvars
import inspect
import logging
from collections.abc import (
    Callable,
    Generator,
    Iterable,
    Mapping,
)
from typing import Any, Protocol, cast, overload, runtime_checkable

from typing_extensions import TypeVar

from . import data, ids
from ._queue_sink import QueueSink as QueueSink
from ._scope import Scope, scope
from .data import (
    CustomSpanData,
    DataT,
    SpanData,
    SpanError,
    SpanEvent,
    _span_clock,
    now_ns,
)


class Span(data.SpanRecord[data.DataT_co]):
    """A span record that can be pushed to the current sink."""

    def push(self) -> None:
        """Deliver a frozen copy of this span to the current sink.

        The default sink queues the copy for its delivery thread, which
        drives the registered adapters (see :func:`register`), so this
        returns without waiting for them.  :func:`use_sink` reroutes
        pushes within a context to another sink, which is called right
        here.
        Each push snapshots the whole span, so keep mutating
        and push again as the work progresses. The last push with
        ``ended_at`` set is the complete record.

        Telemetry never kills the run: a sink (or adapter) failure is
        logged and swallowed.
        """
        if not self.id:
            return  # noop: telemetry was off at creation
        sink = _current_sink.get() or _default_sink
        try:
            sink.on_push(self.model_copy(deep=True))
        except Exception:
            logger.exception("telemetry sink %r raised in on_push", sink)


class Sink(Protocol):
    """Where :meth:`Span.push` sends span snapshots.

    ``push`` calls the sink in the pushing thread.  When and where the
    snapshot goes from there is up to the sink: :class:`DictSink` stores
    it at once, and the default sink queues it for a thread of its own
    that calls the registered adapters.
    """

    def on_push(self, span: Span, /) -> None:
        """Receive a deep copy of a span at each :meth:`Span.push`.

        :meth:`Span.push` logs an exception that this method raises and
        does not raise it again.
        """
        ...


@runtime_checkable
class AdapterProtocol(Protocol):
    """The callbacks implemented by a telemetry adapter.

    The delivery thread calls them, one at a time and in push order, so
    they can block on I/O without holding up the code that opened the span.

    An adapter may also define ``on_span_enter(span)``.  :func:`span` calls
    it in the caller's thread as the span starts, and enters the context
    manager it returns for as long as the span is open.  Use it only to
    make the span visible to another tracing library's ambient context; it
    must not block.
    """

    def on_span_start(self, span: Span, /) -> None:
        """Handle the first push of ``span`` that has ``started_at`` set.

        The default sink logs an exception that a callback raises, and
        the other adapters still get the span.
        """
        ...

    def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Handle one new event of ``span``, in the order of ``events``."""
        ...

    def on_span_end(self, span: Span, /) -> None:
        """Handle the first push of ``span`` that has ``ended_at`` set.

        The default sink then forgets the span. A later push of the same
        finished span delivers it again, from :meth:`on_span_start`.
        """
        ...


class AdapterCallable(Protocol):
    """The ``__call__`` shape the :func:`adapter` decorator accepts.

    Static-typing companion to :class:`AdapterProtocol`: checkers don't
    see the callbacks :func:`adapter` mixes into a decorated class, so
    :func:`register` accepts this shape as well.
    """

    def __call__(self, span: Span, /) -> Generator[None, Any, None] | None:
        """Return the generator for one span, or ``None`` to skip it."""
        ...


class DictSink:
    """A sink that keeps the latest snapshot of every span pushed to it.

    ``spans`` maps span id to the most recent snapshot, in first-push
    order.  Scoop the complete ones out as data (:attr:`finished_spans`) and
    re-push them where the real sink is available::

        sink = DictSink()
        with use_sink(sink):
            ...  # replayed / suspendable code
        payload = [s.model_dump(mode="json") for s in sink.finished_spans]

        # elsewhere (a workflow step, another process):
        push_all(payload)
    """

    def __init__(self) -> None:
        self.spans: dict[str, Span] = {}
        self._ended: dict[str, None] = {}

    def on_push(self, span: Span, /) -> None:
        """Keep ``span`` as the latest snapshot for its id."""
        self.spans[span.id] = span
        if span.ended_at is not None:
            self._ended.setdefault(span.id)

    @property
    def finished_spans(self) -> list[Span]:
        """Ended spans, in the order of their first push with an end time."""
        return [
            s
            for i in self._ended
            if (s := self.spans.get(i)) is not None and s.ended_at is not None
        ]


_adapters: list[AdapterProtocol] = []
_current: contextvars.ContextVar[Span | None] = contextvars.ContextVar(
    "anyspan_current", default=None
)
_current_sink: contextvars.ContextVar[Sink | None] = contextvars.ContextVar(
    "anyspan_sink", default=None
)


def current_span() -> Span | None:
    """Return the current span of this task or thread, or None."""
    return _current.get()


def register(adapter: AdapterProtocol | AdapterCallable) -> None:
    """Add an adapter; the delivery thread calls it for each span."""
    for name in ("on_span_start", "on_span_event", "on_span_end"):
        method = getattr(adapter, name, None)
        if (
            not callable(method)
            or inspect.iscoroutinefunction(method)
            or inspect.isasyncgenfunction(method)
        ):
            raise TypeError(
                "anyspan.register requires plain def callbacks, "
                f"not async def: {name}; "
                "decorate generator classes with @adapter"
            )
    _adapters.append(cast("AdapterProtocol", adapter))


def unregister(adapter: AdapterProtocol | AdapterCallable) -> None:
    """Remove a previously registered adapter.

    Waits first until the adapter has received every push made so far,
    like :func:`flush`, so it blocks the calling thread.  In async code,
    await it in a worker thread so the event loop keeps running::

        await asyncio.to_thread(anyspan.unregister, adapter)
    """
    _default_sink.flush()
    _adapters.remove(cast("AdapterProtocol", adapter))


def is_enabled() -> bool:
    """Whether anything is listening for spans.

    True when a sink is routed with :func:`use_sink` or at least one
    adapter is registered.
    """
    return _current_sink.get() is not None or bool(_adapters)


@overload
def create_span(
    name_or_data: str,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Span[CustomSpanData]: ...


@overload
def create_span(
    name_or_data: DataT,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Span[DataT]: ...


def create_span(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Span[Any]:
    """Create a span: identity only, nothing is reported.

    Mints the span id, and takes trace id, parentage, and a copy of
    ``trace_attrs`` from ``parent`` (default: the current span; a fresh
    trace when there is none).  ``parent`` may be a span restored from
    JSON.

    The span has no timestamps yet: :meth:`Span.stamp_start` and
    :meth:`Span.push` when the work begins, or hand the whole
    lifecycle to the :func:`span` context manager.

    While telemetry is off (see :func:`is_enabled`) this returns a noop
    span instead.
    """
    return _new_span(
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
        reserve=False,
    )


def _new_span(
    name_or_data: str | SpanData,
    *,
    parent: Span | None,
    replay: bool,
    set_as_current: bool,
    reserve: bool,
) -> Span[Any]:
    # ``reserve`` asks the current sink for room first, and makes a noop
    # span when it has none.  :func:`span` does that, because its span is
    # sure to end.  A bare :func:`create_span` may never be pushed here, so
    # it takes no room until it is.
    if parent is not None and not isinstance(parent, Span):
        raise TypeError("anyspan.create_span parent must be an anyspan.Span")
    if isinstance(name_or_data, str):
        name = name_or_data
        data: SpanData = CustomSpanData(attrs={})
    else:
        name = name_or_data.kind
        data = name_or_data
    noop = Span(
        name=name,
        data=data,
        id="",
        trace_id="",
        parent_id=None,
        replay=replay,
        set_as_current=False,
    )
    if not is_enabled():
        return noop
    parent_record = parent if parent is not None else _current.get()
    if parent_record is None:
        trace_id, parent_id = ids.generate_id("trace"), None
        trace_attrs: dict[str, Any] = {}
    else:
        trace_id, parent_id = parent_record.trace_id, parent_record.id
        trace_attrs = dict(parent_record.trace_attrs)
    span_id = ids.generate_id("span")
    if reserve:
        admit = getattr(_current_sink.get() or _default_sink, "admit", None)
        if admit is not None and not admit(span_id):
            return noop
    return Span(
        name=name,
        data=data,
        id=span_id,
        trace_id=trace_id,
        parent_id=parent_id,
        replay=replay,
        set_as_current=set_as_current,
        trace_attrs=trace_attrs,
    )


logger = logging.getLogger("anyspan")


@scope
def use_time(now_ns: Callable[[], int]) -> Generator[None, None, None]:
    """Read span timestamps from ``now_ns`` within this context.

    Framework's observability creates timestamps. This API can be
    used to plug an approved clock function in durable execution
    settings::

        with anyspan.use_time(workflow.time_ns):
            ...  # spans opened here read time from workflow.time_ns

    This can also be used as a decorator, on ``def`` and ``async def``::

        @anyspan.use_time(clock.time_ns)
        async def run(...):
            ...
    """
    token = _span_clock.set(now_ns)
    try:
        yield
    finally:
        _span_clock.reset(token)


@scope
def use_span(span_: Span | None) -> Generator[None, None, None]:
    """Make ``span_`` the current span within this context.

    Unlike :func:`span` this is pure context plumbing with no timestamps
    and no pushes.  Use it to continue a trace around existing work, e.g.
    parenting under a span restored from another process::

        turn_span = Span.model_validate(payload["turn_span"])
        with anyspan.use_span(turn_span):
            ...  # spans opened here parent under turn_span

    ``None`` is a no-op.

    ``use_span`` does not turn recording on. With no adapter registered
    and no sink routed, a span opened inside gets an empty
    ``id`` and ``trace_id`` and reports nothing::

        with anyspan.use_span(turn_span):
            with anyspan.span("child") as child:
                assert child.id == ""  # recording is off
    """
    if span_ is None:
        yield
        return
    if not isinstance(span_, Span):
        raise TypeError("anyspan.use_span requires an anyspan.Span")
    token = _current.set(span_)
    try:
        yield
    finally:
        _current.reset(token)


# sinks are used to control where spans go within the current context.
# that could be the adapter registry (so they immediately get sent to the
# observability backend; or it could be a DictSink that allows us to defer
# sending them until later.


@scope
def use_sink(sink: Sink | None) -> Generator[None, None, None]:
    """Route span pushes to ``sink`` within this context.

    The default (outside any ``use_sink``) is the adapter registry.
    Inside a durable workflow body where side effects are not allowed, you
    can route to a :class:`DictSink` instead and re-push the collected spans
    from a step / activity.

    ``None`` is a no-op.
    """
    if sink is None:
        yield
        return
    method = getattr(sink, "on_push", None)
    if (
        not callable(method)
        or inspect.iscoroutinefunction(method)
        or inspect.isasyncgenfunction(method)
    ):
        raise TypeError(
            "anyspan.use_sink requires a sink with a plain def on_push, "
            "not async def"
        )
    token = _current_sink.set(sink)
    try:
        yield
    finally:
        _current_sink.reset(token)


def push_all(spans: Iterable[Span | Mapping[str, Any]]) -> None:
    """Push each span, in order; dumped spans are validated first.

    This is a utility that can be used with :class:`DictSink` to push
    a bunch of collected spans all at once::

        push_all(payload)
    """
    for item in spans:
        if isinstance(item, data.SpanRecord) and not isinstance(item, Span):
            raise TypeError(
                "anyspan.push_all requires local spans or dumped data"
            )
        span = item if isinstance(item, Span) else Span.model_validate(item)
        span.push()


def flush(timeout: float | None = None) -> bool:
    """Wait until the adapters have received every push made so far.

    Pushes are queued and the adapters run on a background thread, so
    spans can still be on their way when your code moves on.  Call this
    before a process exits, before a serverless invocation returns, or in
    a test before reading what an adapter recorded.

    It blocks the calling thread.  In async code, await it in a worker
    thread so the event loop keeps running::

        await asyncio.to_thread(anyspan.flush)
        delivered = await asyncio.to_thread(anyspan.flush, 5.0)  # timeout

    It waits for anyspan's own queue only.  An adapter that buffers, such
    as an OpenTelemetry batch processor, has its own flush.

    Returns ``False`` if ``timeout`` seconds passed first.  Interpreter
    exit flushes with a timeout on its own.
    """
    return _default_sink.flush(timeout)


class _RegistrySink:
    """The default sink: drives registered adapters.

    Translates a stream of span snapshots into
    ``on_span_start`` / ``on_span_event`` / ``on_span_end`` callbacks.

    Rules:

    - a snapshot with ``started_at=None`` reports nothing (the span
      hasn't started);
    - the first snapshot of an id fires ``on_span_start``, then
      ``on_span_event`` per event, then ``on_span_end`` if the snapshot
      is already complete; so a span that lived elsewhere and arrives
      finished is delivered whole;
    - later snapshots fire ``on_span_event`` for events not seen
      before, and ``on_span_end`` once ``ended_at`` appears;
    - after the end the id is forgotten: pushing a completed span again
      re-delivers it in full.
    """

    def __init__(self) -> None:
        self._views: dict[str, Span] = {}

    def on_push(self, span: Span, /) -> None:
        if span.started_at is None:
            return
        view = self._views.get(span.id)
        if view is None:
            view = span
            self._views[view.id] = view
            _dispatch(lambda a: a.on_span_start(view))
            fresh = list(view.events)
        else:
            seen = len(view.events)
            # we need to preserve the view's identity
            # but update all of the fields
            view.__dict__.update(span.__dict__)
            fresh = view.events[seen:]
        for event in fresh:
            # the default binds `event` now; a plain lambda would trip B023
            def call(a: AdapterProtocol, ev: SpanEvent = event) -> None:
                return a.on_span_event(view, ev)

            _dispatch(call)
        if view.ended_at is not None:
            del self._views[view.id]
            _dispatch(lambda a: a.on_span_end(view))


# Pushes outside ``use_sink`` go here: a queue and a thread in front of the
# adapter registry.
_default_sink = QueueSink(_RegistrySink())


# adapter registry utilities


def _dispatch(
    call: Callable[[AdapterProtocol], None],
) -> None:
    for entry in list(_adapters):
        try:
            call(entry)
        except Exception:
            logger.exception("telemetry adapter %r raised", entry)


@overload
def span(
    name_or_data: str,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Scope[Span[CustomSpanData]]: ...


@overload
def span(
    name_or_data: DataT,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Scope[Span[DataT]]: ...


def span(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> Scope[Span[Any]]:
    """Open a span; it sets itself as current inside the block.

    Sugar over the data api: creates the span, stamps ``started_at``
    and pushes on enter; stamps ``ended_at`` (and ``error``, if the
    block raised) and pushes on exit.

    Pass a name for a user span (set attributes on it with
    :meth:`Span.set_attrs`), or a :class:`SpanData` instance
    for a typed one. Exceptions are recorded on the span and
    re-raised.

    ``parent`` overrides the ambient parent for this span: a live
    :class:`Span`, or one restored from another process to continue its
    trace here.  The default parents under the current span.

    ``set_as_current=False`` keeps the span from becoming current:
    work done while it is open parents to *its* parent instead. Use it for
    a span that stays open while other work runs beside it, for example a
    streaming response, so that work does not become its child.
    """
    # type checkers can't apply ``scope``
    # to an overloaded function directly.
    return _span_impl(
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )


@scope
def _span_impl(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None,
    replay: bool,
    set_as_current: bool,
) -> Generator[Span[Any], None, None]:
    sp: Span[Any] = _new_span(
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
        reserve=True,
    )
    if not sp.id:
        # noop: no timestamps, no pushes, never current
        yield sp
        return
    sp.stamp_start()
    exit_hooks = _enter_hooks(sp)
    sp.push()
    token = _current.set(sp) if set_as_current else None
    try:
        yield sp
    except BaseException as exc:
        # GeneratorExit is how a consumer closes a stream early.
        if not isinstance(exc, GeneratorExit) and sp.error is None:
            sp.error = SpanError.from_exception(exc)
        raise
    finally:
        # a span that set itself as current must be closed while it is
        # still current, in the task that opened it.
        misordered = False
        if token is not None:
            if _current.get() is not sp:
                misordered = True
            else:
                try:
                    _current.reset(token)
                except ValueError:
                    # token from a different task's context.
                    misordered = True
        sp.ended_at = now_ns()
        sp.push()
        for exit_hook in reversed(exit_hooks):
            try:
                exit_hook(None, None, None)
            except Exception:
                logger.exception("telemetry on_span_enter exit raised")
        if misordered:
            raise RuntimeError(
                f"span {sp.name!r} closed out of order: it is not the "
                "current span at close, or was closed in a different "
                "task than it was opened in. A span that sets itself "
                "as current must be closed innermost-first in the "
                "opening task; open overlapping spans with "
                "set_as_current=False."
            )


def _enter_hooks(sp: Span[Any]) -> list[Callable[..., Any]]:
    """Enter each adapter's optional ``on_span_enter`` context for ``sp``.

    Returns the ``__exit__`` methods to call when the span closes.  A sink
    routed with :func:`use_sink` replaces the adapters, so then there is
    nothing to enter.
    """
    exits: list[Callable[..., Any]] = []
    if _current_sink.get() is not None:
        return exits
    for entry in list(_adapters):
        enter = getattr(entry, "on_span_enter", None)
        if enter is None:
            continue
        try:
            context = enter(sp)
            if context is not None:
                context.__enter__()
                exits.append(context.__exit__)
        except Exception:
            logger.exception("telemetry adapter %r raised", entry)
    return exits


class AdapterMixin(AdapterProtocol):
    """The driver :func:`adapter` mixes into a decorated class.

    Implements the adapter callbacks. Don't subclass it directly. Put
    :func:`adapter` over a class with ``__call__`` generator method.
    """

    # Name-mangled so the driver's bookkeeping can never collide with
    # an attribute of the class it is mixed into; created lazily so
    # that class keeps its ``__init__`` entirely to itself.
    #
    # Each generator runs in a context of its own, copied from its parent
    # span's.  All generators share the delivery thread, so without this a
    # vendor SDK that tracks its current span in a context variable would
    # see the spans of unrelated traces as nested.
    __live: (
        dict[str, tuple[Generator[None, Any, None], contextvars.Context]] | None
    ) = None

    # Positional-only params on all overridable methods, so overrides
    # are free to pick their own names.
    def __call__(self, span: Span, /) -> Generator[None, Any, None] | None:
        """Return the generator frame for one span, or ``None``.

        The decorated class's ``__call__`` overrides this.
        """
        return None

    def on_span_start(self, span: Span, /) -> None:
        """Call ``self(span)`` and run the generator to its first ``yield``.

        A generator that returns before its first ``yield`` skips the span.
        """
        gen = self(span)
        if gen is None:
            return
        if self.__live is None:
            self.__live = {}
        parent = self.__live.get(span.parent_id or "")
        context = (
            parent[1].copy() if parent is not None else contextvars.Context()
        )
        try:
            context.run(next, gen)
        except StopIteration:
            return  # returned before yielding: opted out of this span
        self.__live[span.id] = gen, context

    def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Send ``event`` to the generator of ``span``.

        A generator that returns here skips the rest of the span,
        including its end.
        """
        live = self.__live
        entry = live.get(span.id) if live is not None else None
        if live is None or entry is None:
            return  # opted out, span already ended, or start raised
        gen, context = entry
        try:
            context.run(gen.send, event)
        except StopIteration:
            # Finished mid-span: opted out of the rest of this span,
            # including its end.
            del live[span.id]
        except BaseException:
            # The generator frame is dead, don't resume it again at
            # span end.  The error itself is logged by _dispatch.
            del live[span.id]
            raise

    def on_span_end(self, span: Span, /) -> None:
        """Send ``None`` to the generator of ``span`` to run its end code.

        Raises :class:`RuntimeError` if the generator yields again.
        """
        entry = self.__live.pop(span.id, None) if self.__live else None
        if entry is None:  # opted out, or start raised (and was logged)
            return
        gen, context = entry
        try:
            context.run(next, gen)
        except StopIteration:
            return
        context.run(gen.close)
        raise RuntimeError("adapter generator yielded again after span end")


class _AdapterFn(AdapterMixin):
    """Adapter built by :func:`adapter` from a function."""

    def __init__(
        self, fn: Callable[[Span], Generator[None, Any, None]]
    ) -> None:
        self._fn = fn

    def __repr__(self) -> str:
        return f"adapter({getattr(self._fn, '__qualname__', self._fn)!r})"

    def __call__(self, span: Span, /) -> Generator[None, Any, None]:
        return self._fn(span)


_AdapterCallableT = TypeVar("_AdapterCallableT", bound=AdapterCallable)


@overload
def adapter(target: type[_AdapterCallableT]) -> type[_AdapterCallableT]: ...


@overload
def adapter(
    target: Callable[[Span], Generator[None, Any, None]],
) -> AdapterMixin: ...


def adapter(
    target: type[_AdapterCallableT]
    | Callable[[Span], Generator[None, Any, None]],
) -> type[_AdapterCallableT] | AdapterMixin:
    """Build an adapter from a generator function or class.

    Decorating a free-standing generator function returns a
    ready-to-register adapter.

    Decorating a class whose ``__call__`` is a
    generator method returns that class with the adapter
    machinery (:class:`AdapterMixin`) mixed in::

        @adapter
        class Vendor:
            def __init__(self, *, api_key):
                self._client = sdk.Client(api_key)

            def __call__(self, span):
                ...  # same yield loop as the function form

        anyspan.register(Vendor(api_key="..."))

    How to use to bridge a vendor SDKs:
    write the vendor's ``with`` around one yield loop.
    Code before the loop runs at span start; each span event resumes the
    yield with the :class:`SpanEvent`, live; span end resumes it with
    ``None``, and the code after the loop runs with ``span.data``
    fully populated and ``ended_at`` set::

        @adapter
        def vendor(span):
            with sdk.start_span(span.name) as v:
                while (ev := (yield)) is not None:   # each event, live
                    v.log_event(ev.name, timestamp=ev.time_ns)
                v.update(output=span.data)           # span end

        anyspan.register(vendor)

    - A failed span ends the loop normally, like any other; read
      ``span.error`` (a serializable :class:`SpanError`, never a live
      exception — the span may have failed in another process) after
      the loop to report it.
    - A span that lived elsewhere and arrives complete is replayed to
      the generator as start, events, end, back to back — write the
      bridge against the span's fields and it handles both live and
      after-the-fact delivery.
    - Returning before the first ``yield`` skips that span — cheap
      filtering by span type.  Returning mid-span, from inside the
      loop, opts out of the rest of that span, including its end.
    - Don't make a bare ``yield`` that ignores the sent value, because
      it runs the code after it on the first event, not at span
      end.  Always loop until the yield returns ``None``.
    - Like any adapter, a generator that raises is logged and skipped;
      it never kills the run.
    """
    if inspect.isclass(target):
        if issubclass(target, AdapterMixin):
            raise TypeError(
                f"{target.__name__} is already an adapter in anyspan"
            )
        call = inspect.getattr_static(target, "__call__", None)
        if not inspect.isgeneratorfunction(call):
            raise TypeError(
                "anyspan.adapter on a class requires __call__ "
                "to be a generator method, not an async generator"
            )
        mixed = type(
            target.__name__,
            (target, AdapterMixin),
            {
                "__module__": target.__module__,
                "__qualname__": target.__qualname__,
                "__doc__": target.__doc__,
            },
        )
        return cast("type[_AdapterCallableT]", mixed)
    if not inspect.isgeneratorfunction(target):
        raise TypeError(
            "anyspan.adapter requires a generator function, "
            "not an async generator"
        )
    return _AdapterFn(target)
