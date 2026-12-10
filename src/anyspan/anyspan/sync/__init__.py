"""Synchronous spans and context managers over the shared telemetry records."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import (
    Callable,
    Generator,
    Iterable,
    Mapping,
)
from typing import Any, Protocol, cast, overload, runtime_checkable

from typing_extensions import TypeVar

from .. import _core, data, ids
from .._core import iter_coroutine
from ..data import (
    FIRST_TOKEN,
    HOOK_CANCELLED,
    HOOK_DEFERRED,
    HOOK_RESOLVED,
    RESPONSE_COMPLETE,
    CustomSpanData,
    DataT,
    SpanData,
    SpanError,
    SpanEvent,
    now_ns,
    register_span_data,
)
from ..ids import RandomSource  # noqa: TC001 - runtime type hints


class Span(data.SpanRecord[data.DataT_co]):
    """A sync span record with delivery in this world."""

    def push(self) -> None:
        """Deliver a frozen copy of this span to the current sink.

        The default sink drives the registered adapters (see
        :func:`register`); :func:`use_sink` reroutes pushes within a
        context.  Each push snapshots the whole span, so keep mutating
        and push again as the work progresses. The last push with
        ``ended_at`` set is the complete record.

        Telemetry never kills the run: a sink (or adapter) failure is
        logged and swallowed.
        """
        iter_coroutine(_core.push(_world, self))


class Sink(Protocol):
    """A sink in the anyspan.sync world."""

    def on_push(self, span: Span, /) -> None:
        """Receive a deep copy of a span at each :meth:`Span.push`.

        :meth:`Span.push` logs an exception that this method raises and
        does not raise it again.
        """
        ...


@runtime_checkable
class AdapterProtocol(Protocol):
    """The sync callbacks implemented by a telemetry adapter."""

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


class DictSink(_core.DictSink[Span]):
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

    def on_push(self, span: Span, /) -> None:
        """Keep ``span`` as the latest snapshot for its id."""
        self._keep(span)


logger = logging.getLogger(__name__)

_world: _core.World[Span] = _core.World(
    name="anyspan.sync", is_async=False, span_cls=Span, logger=logger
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


@contextlib.contextmanager
def use_time(now_ns: Callable[[], int]) -> Generator[None, None, None]:
    """Read span timestamps from ``now_ns`` within this context.

    Framework's observability creates timestamps. This API can be
    used to plug an approved clock function in durable execution
    settings::

        with anyspan.sync.use_time(workflow.time_ns):
            ...  # spans opened here read time from workflow.time_ns

    This can also be used as a decorator on sync functions::

        @anyspan.sync.use_time(clock.time_ns)
        def run(...):
            ...
    """
    with _core.use_time(now_ns):
        yield


@contextlib.contextmanager
def use_span(span_: Span | None) -> Generator[None, None, None]:
    """Make ``span_`` the current span within this context.

    Unlike :func:`span` this is pure context plumbing with no timestamps
    and no pushes.  Use it to continue a trace around existing work, e.g.
    parenting under a span restored from another process::

        turn_span = Span.model_validate(payload["turn_span"])
        with anyspan.sync.use_span(turn_span):
            ...  # spans opened here parent under turn_span

    ``None`` is a no-op.

    ``use_span`` does not turn recording on. With no adapter registered
    and no sink routed in this world, a span opened inside gets an empty
    ``id`` and ``trace_id`` and reports nothing::

        with anyspan.sync.use_span(turn_span):
            with anyspan.sync.span("child") as child:
                assert child.id == ""  # recording is off
    """
    with _core.use_span(_world, span_):
        yield


# sinks are used to control where spans go within the current context.
# that could be the adapter registry (so they immediately get sent to the
# observability backend; or it could be a DictSink that allows us to defer
# sending them until later.


@contextlib.contextmanager
def use_sink(sink: Sink | None) -> Generator[None, None, None]:
    """Route span pushes to ``sink`` within this context.

    The default (outside any ``use_sink``) is the adapter registry.
    Inside a durable workflow body where side effects are not allowed, you
    can route to a :class:`DictSink` instead and re-push the collected spans
    from a step / activity.

    ``None`` is a no-op.
    """
    with _core.use_sink(_world, sink):
        yield


def push_all(spans: Iterable[Span | Mapping[str, Any]]) -> None:
    """Push each span, in order; dumped spans are validated first.

    This is a utility that can be used with :class:`DictSink` to push
    a bunch of collected spans all at once::

        push_all(payload)
    """
    iter_coroutine(_core.push_all(_world, spans))


@overload
def span(
    name_or_data: str,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractContextManager[Span[CustomSpanData]]: ...


@overload
def span(
    name_or_data: DataT,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractContextManager[Span[DataT]]: ...


def span(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None = None,
    replay: bool = False,
    set_as_current: bool = True,
) -> contextlib.AbstractContextManager[Span[Any]]:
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
    # type checkers can't apply contextmanager
    # to an overloaded function directly.
    return _span_impl(
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )


@contextlib.contextmanager
def _span_impl(
    name_or_data: str | SpanData,
    /,
    *,
    parent: Span | None,
    replay: bool,
    set_as_current: bool,
) -> Generator[Span[Any], None, None]:
    sp, tokens = iter_coroutine(
        _core.span_enter(
            _world,
            name_or_data,
            parent=parent,
            replay=replay,
            set_as_current=set_as_current,
        )
    )
    try:
        yield sp
    except BaseException as exc:
        iter_coroutine(_core.span_exit(_world, sp, tokens, exc))
        raise
    else:
        iter_coroutine(_core.span_exit(_world, sp, tokens, None))


class AdapterMixin(AdapterProtocol):
    """The driver :func:`adapter` mixes into a decorated class.

    Implements the adapter callbacks. Don't subclass it directly. Put
    :func:`adapter` over a class with ``__call__`` sync generator method.
    """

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
        iter_coroutine(_core.adapter_start(_world, self, span))

    def on_span_event(self, span: Span, event: SpanEvent, /) -> None:
        """Send ``event`` to the generator of ``span``.

        A generator that returns here skips the rest of the span,
        including its end.
        """
        iter_coroutine(_core.adapter_event(_world, self, span, event))

    def on_span_end(self, span: Span, /) -> None:
        """Send ``None`` to the generator of ``span`` to run its end code.

        Raises :class:`RuntimeError` if the generator yields again.
        """
        iter_coroutine(_core.adapter_end(_world, self, span))


class _AdapterFn(
    _core.AdapterFn[Callable[[Span], Generator[None, Any, None]]],
    AdapterMixin,
):
    """Adapter built by :func:`adapter` from a function."""

    def __call__(self, span: Span, /) -> Generator[None, Any, None]:
        return self._fn(span)


@contextlib.contextmanager
def use_random(source: RandomSource) -> Generator[None, None, None]:
    """Draw span and trace IDs from ``source`` within this context.

    ``source`` is a ``Random`` or a zero-arg factory returning one. A
    factory is resolved on entry, so a generator only valid inside a
    workflow (e.g. ``workflow.random``) can be passed and built lazily
    there. The override is scoped to the calling task and tasks spawned
    from it, and restored on exit::

        with anyspan.sync.use_random(rng):
            ...  # ids built here are drawn from rng

    This can also be used as a decorator on sync functions::

        @anyspan.sync.use_random(workflow.random)
        def run(...):
            ...
    """
    with ids._random_scope(source):
        yield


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
    """Build an adapter from a sync generator function or class.

    Decorating a free-standing sync generator function returns a
    ready-to-register adapter.

    Decorating a class whose ``__call__`` is a
    sync generator method returns that class with the adapter
    machinery (:class:`AdapterMixin`) mixed in::

        @adapter
        class Vendor:
            def __init__(self, *, api_key):
                self._client = sdk.Client(api_key)

            def __call__(self, span):
                ...  # same yield loop as the function form

        anyspan.sync.register(Vendor(api_key="..."))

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

        anyspan.sync.register(vendor)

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


__all__ = [
    "FIRST_TOKEN",
    "HOOK_CANCELLED",
    "HOOK_DEFERRED",
    "HOOK_RESOLVED",
    "RESPONSE_COMPLETE",
    "AdapterCallable",
    "AdapterMixin",
    "AdapterProtocol",
    "CustomSpanData",
    "DictSink",
    "Sink",
    "Span",
    "SpanData",
    "SpanError",
    "SpanEvent",
    "adapter",
    "create_span",
    "current_span",
    "is_enabled",
    "now_ns",
    "push_all",
    "register",
    "register_span_data",
    "span",
    "unregister",
    "use_random",
    "use_sink",
    "use_span",
    "use_time",
]
