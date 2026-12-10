"""Telemetry API: spans, sinks, and adapters.

:class:`Span` is a record of work. It carries ids, timestamps, parent id, and
work-specific data::

    async with anyspan.span("retrieval") as sp:
        sp.set_attrs(query=q)
        docs = await search(q)
        sp.set_attrs(count=len(docs))

Nesting is automatic: the current span is tracked using a context var.

In cases where the high-level API doesn't work (e.g. durable execution),
selectively using low-level API may be a better fit.

1. make a span using `create_span`
2. set `.started_at`, `ended_at`, and necessary data fields
3. push updates to the sink one or more times

:meth:`Span.push` delivers a snapshot of the span to the current *sink*.
The default sink is the adapter registry, meaning on push all registered
adapters will get the updated version of the span::

    sp = create_span("turn")                 # identity only, reports nothing
    sp.set_attrs(session=sid)
    sp.stamp_start()                         # writes started_at
    await sp.push()                          # visible to sinks/adapters
    ...                                      # possibly elsewhere, later:
    await sp.stamp_end().push()              # complete

Because ``Span`` is a pydantic model it crosses process boundaries like
any other data (``model_dump`` / ``model_validate``); you can restore it
and set it as current using :func:`use_span` or pass to a child span explicity.

An adapter processes spans and decides what to do with them::

    class MyAdapter:
        async def on_span_start(self, span): ...
        async def on_span_end(self, span): ...
        async def on_span_event(self, span, event): ...

    anyspan.register(MyAdapter())

Adapters dispatch on the type of ``span.data``.  An adapter that crashes
is logged and skipped, it never kills the run.

:func:`adapter` builds an adapter from an async generator function or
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

import contextlib
import logging
from collections.abc import (
    AsyncGenerator,
    Callable,
    Iterable,
    Mapping,
)
from typing import Any, Protocol, cast, overload, runtime_checkable

from typing_extensions import TypeVar

from . import _core, data
from .data import (  # noqa: TC001 - runtime type hints
    CustomSpanData,
    DataT,
    SpanData,
    SpanEvent,
)


class Span(data.SpanRecord[data.DataT_co]):
    """An async span record with delivery in this world."""

    async def push(self) -> None:
        """Deliver a frozen copy of this span to the current sink.

        The default sink drives the registered adapters (see
        :func:`register`); :func:`use_sink` reroutes pushes within a
        context.  Each push snapshots the whole span, so keep mutating
        and push again as the work progresses. The last push with
        ``ended_at`` set is the complete record.

        Telemetry never kills the run: a sink (or adapter) failure is
        logged and swallowed.
        """
        await _core.push(_world, self)


class Sink(Protocol):
    """A sink in the anyspan world."""

    async def on_push(self, span: Span, /) -> None:
        """Receive a deep copy of a span at each :meth:`Span.push`.

        :meth:`Span.push` logs an exception that this method raises and
        does not raise it again.
        """
        ...


@runtime_checkable
class AdapterProtocol(Protocol):
    """The async callbacks implemented by a telemetry adapter."""

    async def on_span_start(self, span: Span, /) -> None:
        """Handle the first push of ``span`` that has ``started_at`` set.

        The default sink logs an exception that a callback raises, and
        the other adapters still get the span.
        """
        ...

    async def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Handle one new event of ``span``, in the order of ``events``."""
        ...

    async def on_span_end(self, span: Span, /) -> None:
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

    def __call__(self, span: Span, /) -> AsyncGenerator[None, Any] | None:
        """Return the async generator for one span, or ``None`` to skip it."""
        ...


class DictSink(_core.DictSink[Span]):
    """A sink that keeps the latest snapshot of every span pushed to it.

    ``spans`` maps span id to the most recent snapshot, in first-push
    order.  Scoop the complete ones out as data (:attr:`finished_spans`) and
    re-push them where the real sink is available::

        sink = DictSink()
        async with use_sink(sink):
            ...  # replayed / suspendable code
        payload = [s.model_dump(mode="json") for s in sink.finished_spans]

        # elsewhere (a workflow step, another process):
        await push_all(payload)
    """

    async def on_push(self, span: Span, /) -> None:
        """Keep ``span`` as the latest snapshot for its id."""
        self._keep(span)


logger = logging.getLogger(__name__)

_world: _core.World[Span] = _core.World(
    name="anyspan", is_async=True, span_cls=Span, logger=logger
)
_adapters = _world.adapters
_current = _world.current
_current_sink = _world.current_sink


def current_span() -> Span | None:
    """Return this world's current span, or None."""
    return _current.get()


def register(adapter: AdapterProtocol | AdapterCallable) -> None:
    """Add an adapter in this world."""
    _core.register(_world, adapter)


def unregister(adapter: AdapterProtocol | AdapterCallable) -> None:
    """Remove a previously registered adapter."""
    _adapters.remove(adapter)


def is_enabled() -> bool:
    """Whether anything is listening for spans.

    True when a sink is routed with :func:`use_sink` or at least one
    adapter is registered.
    """
    return _world.is_enabled()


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
    return _core.create_span(
        _world,
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )


@contextlib.asynccontextmanager
async def use_time(now_ns: Callable[[], int]) -> AsyncGenerator[None, None]:
    """Read span timestamps from ``now_ns`` within this context.

    Framework's observability creates timestamps. This API can be
    used to plug an approved clock function in durable execution
    settings::

        async with anyspan.use_time(workflow.time_ns):
            ...  # spans opened here read time from workflow.time_ns

    This can also be used as a decorator on async functions::

        @anyspan.use_time(clock.time_ns)
        async def run(...):
            ...
    """
    with _core.use_time(now_ns):
        yield


@contextlib.asynccontextmanager
async def use_span(span_: Span | None) -> AsyncGenerator[None, None]:
    """Make ``span_`` the current span within this context.

    Unlike :func:`span` this is pure context plumbing with no timestamps
    and no pushes.  Use it to continue a trace around existing work, e.g.
    parenting under a span restored from another process::

        turn_span = Span.model_validate(payload["turn_span"])
        async with anyspan.use_span(turn_span):
            ...  # spans opened here parent under turn_span

    ``None`` is a no-op.

    ``use_span`` does not turn recording on. With no adapter registered
    and no sink routed in this world, a span opened inside gets an empty
    ``id`` and ``trace_id`` and reports nothing::

        async with anyspan.use_span(turn_span):
            async with anyspan.span("child") as child:
                assert child.id == ""  # recording is off
    """
    with _core.use_span(_world, span_):
        yield


# sinks are used to control where spans go within the current context.
# that could be the adapter registry (so they immediately get sent to the
# observability backend; or it could be a DictSink that allows us to defer
# sending them until later.


@contextlib.asynccontextmanager
async def use_sink(sink: Sink | None) -> AsyncGenerator[None, None]:
    """Route span pushes to ``sink`` within this context.

    The default (outside any ``use_sink``) is the adapter registry.
    Inside a durable workflow body where side effects are not allowed, you
    can route to a :class:`DictSink` instead and re-push the collected spans
    from a step / activity.

    ``None`` is a no-op.
    """
    with _core.use_sink(_world, sink):
        yield


async def push_all(spans: Iterable[Span | Mapping[str, Any]]) -> None:
    """Push each span, in order; dumped spans are validated first.

    This is a utility that can be used with :class:`DictSink` to push
    a bunch of collected spans all at once::

        await push_all(payload)
    """
    await _core.push_all(_world, spans)


@overload
def span(
    name_or_data: str,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractAsyncContextManager[Span[CustomSpanData]]: ...


@overload
def span(
    name_or_data: DataT,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractAsyncContextManager[Span[DataT]]: ...


def span(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractAsyncContextManager[Span[Any]]:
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
    # type checkers can't apply asynccontextmanager
    # to an overloaded function directly.
    return _span_impl(
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )


@contextlib.asynccontextmanager
async def _span_impl(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None,
    replay: bool,
    set_as_current: bool,
) -> AsyncGenerator[Span[Any], None]:
    sp, tokens = await _core.span_enter(
        _world,
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )
    try:
        yield sp
    except BaseException as exc:
        await _core.span_exit(_world, sp, tokens, exc)
        raise
    else:
        await _core.span_exit(_world, sp, tokens, None)


class AdapterMixin(AdapterProtocol):
    """The driver :func:`adapter` mixes into a decorated class.

    Implements the adapter callbacks. Don't subclass it directly. Put
    :func:`adapter` over a class with ``__call__`` async generator method.
    """

    # Positional-only params on all overridable methods, so overrides
    # are free to pick their own names.
    def __call__(self, span: Span, /) -> AsyncGenerator[None, Any] | None:
        """Return the generator frame for one span, or ``None``.

        The decorated class's ``__call__`` overrides this.
        """
        return None

    async def on_span_start(self, span: Span, /) -> None:
        """Call ``self(span)`` and run the generator to its first ``yield``.

        A generator that returns before its first ``yield`` skips the span.
        """
        await _core.adapter_start(_world, self, span)

    async def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Send ``event`` to the generator of ``span``.

        A generator that returns here skips the rest of the span,
        including its end.
        """
        await _core.adapter_event(_world, self, span, event)

    async def on_span_end(self, span: Span, /) -> None:
        """Send ``None`` to the generator of ``span`` to run its end code.

        Raises :class:`RuntimeError` if the generator yields again.
        """
        await _core.adapter_end(_world, self, span)


class _AdapterFn(
    _core.AdapterFn[Callable[[Span], AsyncGenerator[None, Any]]],
    AdapterMixin,
):
    """Adapter built by :func:`adapter` from a function."""

    def __call__(self, span: Span, /) -> AsyncGenerator[None, Any]:
        return self._fn(span)


_AdapterCallableT = TypeVar("_AdapterCallableT", bound=AdapterCallable)


@overload
def adapter(target: type[_AdapterCallableT]) -> type[_AdapterCallableT]: ...


@overload
def adapter(
    target: Callable[[Span], AsyncGenerator[None, Any]],
) -> AdapterMixin: ...


def adapter(
    target: type[_AdapterCallableT]
    | Callable[[Span], AsyncGenerator[None, Any]],
) -> type[_AdapterCallableT] | AdapterMixin:
    """Build an adapter from an async generator function or class.

    Decorating a free-standing async generator function returns a
    ready-to-register adapter.

    Decorating a class whose ``__call__`` is an
    async generator method returns that class with the adapter
    machinery (:class:`AdapterMixin`) mixed in::

        @adapter
        class Vendor:
            def __init__(self, *, api_key):
                self._client = sdk.Client(api_key)

            async def __call__(self, span):
                ...  # same yield loop as the function form

        anyspan.register(Vendor(api_key="..."))

    How to use to bridge a vendor SDKs:
    write the vendor's ``with``/``async with`` around one yield loop.
    Code before the loop runs at span start; each span event resumes the
    yield with the :class:`SpanEvent`, live; span end resumes it with
    ``None``, and the code after the loop runs with ``span.data``
    fully populated and ``ended_at`` set::

        @adapter
        async def vendor(span):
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
    return cast(
        "type[_AdapterCallableT] | AdapterMixin",
        _core.make_adapter(
            _world, target, mixin=AdapterMixin, from_fn=_AdapterFn
        ),
    )
