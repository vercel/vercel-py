"""Shared implementation of the async and blocking telemetry APIs.

``anyspan`` and ``anyspan.sync`` are two public APIs over the code in this
module. Each one owns a :class:`World`: its ``Span`` class, its adapter
registry, and its context variables. The functions here take the world as
their first argument.

Everything that delivers a span is written once, as a coroutine. The only
places a coroutine can suspend are the calls into user code: a sink, an
adapter callback, or an adapter generator. In the async world those calls
are awaited. In the blocking world they are plain calls, so the coroutine
runs to completion without suspending and the blocking API drives it with
:func:`iter_coroutine`.
"""

from __future__ import annotations

import contextlib
import contextvars
import inspect
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

from . import data, ids
from .data import CustomSpanData, SpanData, SpanError, SpanEvent

if TYPE_CHECKING:
    import logging
    from collections.abc import (
        Callable,
        Coroutine,
        Generator,
        Iterable,
        Mapping,
    )

SpanT = TypeVar("SpanT", bound="data.SpanRecord[Any]")
_T = TypeVar("_T")
_FnT = TypeVar("_FnT", bound="Callable[[Any], Any]")

_CALLBACKS = ("on_span_start", "on_span_event", "on_span_end")

# Where the generator driver keeps its live generators on an adapter
# instance. It is the name ``AdapterMixin.__live`` mangles to, so it can't
# collide with an attribute of the class the driver is mixed into.
_LIVE = "_AdapterMixin__live"


def iter_coroutine(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run a coroutine that never suspends, and return its result."""
    try:
        coro.send(None)
    except StopIteration as exc:
        return exc.value  # type: ignore[no-any-return]
    else:
        raise RuntimeError(
            f"coroutine {coro!r} did not stop after one iteration"
        )
    finally:
        coro.close()


class World(Generic[SpanT]):
    """The state and the calling convention of one telemetry API."""

    def __init__(
        self,
        *,
        name: str,
        is_async: bool,
        span_cls: type[SpanT],
        logger: logging.Logger,
    ) -> None:
        self.name = name
        self.is_async = is_async
        # how error messages name the callables this world accepts
        self.kind = "async" if is_async else "sync"
        self.a_kind = "an async" if is_async else "a sync"
        self.span_cls = span_cls
        self.logger = logger
        self.adapters: list[Any] = []
        self.current: contextvars.ContextVar[SpanT | None] = (
            contextvars.ContextVar(f"{name}_current", default=None)
        )
        self.current_sink: contextvars.ContextVar[Any] = contextvars.ContextVar(
            f"{name}_sink", default=None
        )
        self.registry: RegistrySink[SpanT] = RegistrySink(self)

    def accepts(self, fn: object) -> bool:
        """Whether ``fn`` is a callback this world can call."""
        if self.is_async:
            return inspect.iscoroutinefunction(fn)
        return (
            callable(fn)
            and not inspect.iscoroutinefunction(fn)
            and not inspect.isasyncgenfunction(fn)
        )

    def accepts_generator(self, fn: object) -> bool:
        """Whether ``fn`` is a generator function this world can drive."""
        if self.is_async:
            return inspect.isasyncgenfunction(fn)
        return inspect.isgeneratorfunction(fn)

    def is_enabled(self) -> bool:
        return self.current_sink.get() is not None or bool(self.adapters)


# registration


def register(world: World[Any], adapter: object) -> None:
    for name in _CALLBACKS:
        if not world.accepts(getattr(adapter, name, None)):
            raise TypeError(
                f"{world.name}.register requires "
                f"{world.kind} def callbacks: {name}; "
                "decorate generator classes with @adapter"
            )
    world.adapters.append(adapter)


# span creation


def create_span(
    world: World[SpanT],
    name_or_data: str | SpanData,
    *,
    parent: SpanT | None,
    replay: bool,
    set_as_current: bool,
) -> SpanT:
    if parent is not None and not isinstance(parent, world.span_cls):
        raise TypeError(
            f"{world.name}.create_span parent must be an {world.name}.Span"
        )
    if isinstance(name_or_data, str):
        name = name_or_data
        payload: SpanData = CustomSpanData(attrs={})
    else:
        name = name_or_data.kind
        payload = name_or_data
    if not world.is_enabled():
        return world.span_cls(
            name=name,
            data=payload,
            id="",
            trace_id="",
            parent_id=None,
            replay=replay,
            set_as_current=False,
        )
    parent_record = parent if parent is not None else data._parent.get()
    if parent_record is None:
        trace_id, parent_id = ids.generate_id("trace"), None
        trace_attrs: dict[str, Any] = {}
    else:
        trace_id, parent_id = parent_record.trace_id, parent_record.id
        trace_attrs = dict(parent_record.trace_attrs)
    return world.span_cls(
        name=name,
        data=payload,
        id=ids.generate_id("span"),
        trace_id=trace_id,
        parent_id=parent_id,
        replay=replay,
        set_as_current=set_as_current,
        trace_attrs=trace_attrs,
    )


# context plumbing; none of it suspends, so both worlds wrap these as is.


@contextlib.contextmanager
def use_time(now_ns: Callable[[], int]) -> Generator[None, None, None]:
    token = data._span_clock.set(now_ns)
    try:
        yield
    finally:
        data._span_clock.reset(token)


@contextlib.contextmanager
def use_span(
    world: World[SpanT], span: SpanT | None
) -> Generator[None, None, None]:
    if span is None:
        yield
        return
    if not isinstance(span, world.span_cls):
        raise TypeError(f"{world.name}.use_span requires an {world.name}.Span")
    token = world.current.set(span)
    parent_token = data._parent.set(span)
    try:
        yield
    finally:
        world.current.reset(token)
        data._parent.reset(parent_token)


@contextlib.contextmanager
def use_sink(world: World[Any], sink: object) -> Generator[None, None, None]:
    if sink is None:
        yield
        return
    if not world.accepts(getattr(sink, "on_push", None)):
        raise TypeError(f"{world.name}.use_sink requires {world.a_kind} sink")
    token = world.current_sink.set(sink)
    try:
        yield
    finally:
        world.current_sink.reset(token)


# delivery


async def push(world: World[Any], span: data.SpanRecord[Any]) -> None:
    if not span.id:
        return  # noop: telemetry was off at creation
    sink = world.current_sink.get() or world.registry
    try:
        result = sink.on_push(span.model_copy(deep=True))
        if world.is_async or sink is world.registry:
            await result
    except Exception:
        world.logger.exception("telemetry sink %r raised in on_push", sink)


async def push_all(
    world: World[SpanT], spans: Iterable[SpanT | Mapping[str, Any]]
) -> None:
    for item in spans:
        if isinstance(item, world.span_cls):
            span = item
        elif isinstance(item, data.SpanRecord):
            raise TypeError(
                f"{world.name}.push_all requires local spans or dumped data"
            )
        else:
            span = world.span_cls.model_validate(item)
        # Through the method, so a ``Span`` subclass can override it.
        result = cast("Any", span).push()
        if world.is_async:
            await result


class DictSink(Generic[SpanT]):
    """The storage of a sink that keeps the latest snapshot of every span."""

    def __init__(self) -> None:
        self.spans: dict[str, SpanT] = {}
        self._ended: dict[str, None] = {}

    def _keep(self, span: SpanT) -> None:
        self.spans[span.id] = span
        if span.ended_at is not None:
            self._ended.setdefault(span.id)

    @property
    def finished_spans(self) -> list[SpanT]:
        """Ended spans, in the order of their first push with an end time."""
        return [
            s
            for i in self._ended
            if (s := self.spans.get(i)) is not None and s.ended_at is not None
        ]


class RegistrySink(Generic[SpanT]):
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

    def __init__(self, world: World[SpanT]) -> None:
        self._world = world
        self._views: dict[str, SpanT] = {}

    async def on_push(self, span: SpanT, /) -> None:
        if span.started_at is None:
            return
        view = self._views.get(span.id)
        if view is None:
            view = span
            self._views[view.id] = view
            await self._dispatch("on_span_start", view)
            fresh = list(view.events)
        else:
            seen = len(view.events)
            # we need to preserve the view's identity
            # but update all of the fields
            view.__dict__.update(span.__dict__)
            fresh = view.events[seen:]
        for event in fresh:
            await self._dispatch("on_span_event", view, event)
        if view.ended_at is not None:
            del self._views[view.id]
            await self._dispatch("on_span_end", view)

    async def _dispatch(self, callback: str, *args: Any) -> None:
        world = self._world
        for entry in list(world.adapters):
            try:
                result = getattr(entry, callback)(*args)
                if world.is_async:
                    await result
            except Exception:
                world.logger.exception("telemetry adapter %r raised", entry)


# the span() context manager, as its enter and exit halves

_Tokens = tuple[contextvars.Token[Any], contextvars.Token[Any]]


async def span_enter(
    world: World[SpanT],
    name_or_data: str | SpanData,
    *,
    parent: SpanT | None,
    replay: bool,
    set_as_current: bool,
) -> tuple[SpanT, _Tokens | None]:
    """Create, start and push a span, and make it current.

    Returns the span and the context tokens to hand back to
    :func:`span_exit`, or ``None`` for them when the span did not become
    current.
    """
    sp = create_span(
        world,
        name_or_data,
        parent=parent,
        replay=replay,
        set_as_current=set_as_current,
    )
    if not sp.id:
        # noop: no timestamps, no pushes, never current
        return sp, None
    sp.stamp_start()
    await push(world, sp)
    if not set_as_current:
        return sp, None
    return sp, (world.current.set(sp), data._parent.set(sp))


async def span_exit(
    world: World[SpanT],
    sp: SpanT,
    tokens: _Tokens | None,
    exc: BaseException | None,
) -> None:
    """End and push a span opened by :func:`span_enter`.

    ``exc`` is the exception that left the block, if any.
    """
    if not sp.id:
        return
    # GeneratorExit is how a consumer closes a stream early.
    if (
        exc is not None
        and not isinstance(exc, GeneratorExit)
        and sp.error is None
    ):
        sp.error = SpanError.from_exception(exc)
    # a span that set itself as current must be closed while it is
    # still current, in the task that opened it.
    misordered = False
    if tokens is not None:
        if world.current.get() is not sp or data._parent.get() is not sp:
            misordered = True
        else:
            try:
                world.current.reset(tokens[0])
                data._parent.reset(tokens[1])
            except ValueError:
                # token from a different task's context.
                misordered = True
    sp.ended_at = data.now_ns()
    await push(world, sp)
    if misordered:
        raise RuntimeError(
            f"span {sp.name!r} closed out of order: it is not the "
            "current span at close, or was closed in a different "
            "task than it was opened in. A span that sets itself "
            "as current must be closed innermost-first in the "
            "opening task; open overlapping spans with "
            "set_as_current=False."
        )


# the generator driver behind ``AdapterMixin``


async def _resume(world: World[Any], gen: Any, value: object) -> bool:
    """Resume ``gen`` with ``value``; return whether it yielded again."""
    try:
        if world.is_async:
            await gen.asend(value)
        else:
            gen.send(value)
    except (StopIteration, StopAsyncIteration):
        return False
    return True


async def adapter_start(world: World[SpanT], adapter: Any, span: SpanT) -> None:
    gen = adapter(span)
    if gen is None:
        return
    if not await _resume(world, gen, None):
        return  # returned before yielding: opted out of this span
    live = getattr(adapter, _LIVE, None)
    if live is None:
        # created lazily so the adapter class keeps its ``__init__``
        # entirely to itself.
        live = {}
        setattr(adapter, _LIVE, live)
    live[span.id] = gen


async def adapter_event(
    world: World[SpanT], adapter: Any, span: SpanT, event: SpanEvent
) -> None:
    live = getattr(adapter, _LIVE, None)
    gen = live.get(span.id) if live is not None else None
    if live is None or gen is None:
        return  # opted out, span already ended, or start raised
    try:
        yielded = await _resume(world, gen, event)
    except BaseException:
        # The generator frame is dead, don't resume it again at
        # span end.  The error itself is logged by the registry sink.
        del live[span.id]
        raise
    if not yielded:
        # Finished mid-span: opted out of the rest of this span,
        # including its end.
        del live[span.id]


async def adapter_end(world: World[SpanT], adapter: Any, span: SpanT) -> None:
    live = getattr(adapter, _LIVE, None)
    gen = live.pop(span.id, None) if live else None
    if gen is None:  # opted out, or start raised (and was logged)
        return
    if not await _resume(world, gen, None):
        return
    if world.is_async:
        await gen.aclose()
    else:
        gen.close()
    raise RuntimeError("adapter generator yielded again after span end")


class AdapterFn(Generic[_FnT]):
    """The storage of an adapter built by ``adapter`` from a function."""

    def __init__(self, fn: _FnT) -> None:
        self._fn = fn

    def __repr__(self) -> str:
        return f"adapter({getattr(self._fn, '__qualname__', self._fn)!r})"


def make_adapter(
    world: World[Any],
    target: Any,
    *,
    mixin: type,
    from_fn: Callable[[Any], Any],
) -> Any:
    """Build an adapter from a generator function or class.

    ``mixin`` is the world's ``AdapterMixin`` and ``from_fn`` wraps a
    free-standing generator function.
    """
    generator = f"{world.a_kind} generator"
    if inspect.isclass(target):
        if issubclass(target, mixin):
            raise TypeError(
                f"{target.__name__} is already an adapter in {world.name}"
            )
        call = inspect.getattr_static(target, "__call__", None)
        if not world.accepts_generator(call):
            raise TypeError(
                f"{world.name}.adapter on a class requires __call__ "
                f"to be {generator} method"
            )
        return type(
            target.__name__,
            (target, mixin),
            {
                "__module__": target.__module__,
                "__qualname__": target.__qualname__,
                "__doc__": target.__doc__,
            },
        )
    if not world.accepts_generator(target):
        raise TypeError(f"{world.name}.adapter requires {generator} function")
    return from_fn(target)
