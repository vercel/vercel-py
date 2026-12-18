"""OpenTelemetry adapter.

::

    import anyspan
    from anyspan import otel

    anyspan.register(otel.OtelAdapter())

The adapter uses the global tracer provider by default. To set up a
tracer provider and OTLP export, see the OpenTelemetry docs:
https://opentelemetry.io/docs/languages/python/exporters/#otlp

Exports generic span names, attributes, events, errors, and stable IDs.
Subclass the span_name, span_attrs, and span_kind hooks for domain mappings.

The adapter starts and ends otel spans in the thread that pushes the
anyspan span, and does no I/O of its own.  A span processor that exports
in ``on_end`` then does so in that thread: use ``BatchSpanProcessor``,
which exports on a thread of its own.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import logging
from collections.abc import Generator
from typing import Any, Protocol, runtime_checkable

from . import data as telemetry
from . import errors
from ._core import Span, _AdapterMixin
from .data import SpanEvent  # noqa: TC001 - runtime type hints

try:
    import opentelemetry.context
    import opentelemetry.sdk.trace.id_generator
    import opentelemetry.trace
except ModuleNotFoundError as exc:  # pragma: no cover
    raise errors.InstallationError(
        "could not import `opentelemetry`, which is required for the otel "
        'telemetry adapter; install with `pip install "anyspan[otel]"` '
        'or `uv add "anyspan[otel]"`'
    ) from exc

logger = logging.getLogger(__name__)


def _attributes(sp: telemetry.SpanRecord) -> dict[str, Any]:
    # process trace_attrs
    attrs: dict[str, Any] = {
        # otel only allows scalar attribute values or lists of them
        key: value
        if isinstance(value, str | bool | int | float)
        else repr(value)
        for key, value in sp.trace_attrs.items()
    }
    if sp.replay:
        attrs["ai.replay"] = True
    match sp.data:
        case telemetry.CustomSpanData() as d:
            for key, value in d.attrs.items():
                # otel only allows scalar attribute values or lists of them
                attrs[key] = (
                    value
                    if isinstance(value, str | bool | int | float)
                    else repr(value)
                )
    return attrs


def _derive_trace_id(id_: str) -> int:
    """Derive a stable otel trace id (128 bits) from one of ours."""
    return int.from_bytes(hashlib.sha256(id_.encode()).digest()[:16])


def _derive_span_id(id_: str) -> int:
    """Derive a stable otel span id (64 bits) from one of ours."""
    return int.from_bytes(hashlib.sha256(id_.encode()).digest()[:8])


# otel spec requires ids to be always minted by the otel sdk. we can't have
# that because of the durable execution case, where we can't always emit the
# span right where we created it. that's why we're using a smuggling hack to
# smuggle our ids in via a contextvar. fable is telling me that's a classic
# trick.
_smuggled_ids: contextvars.ContextVar[tuple[int, int] | None] = (
    contextvars.ContextVar("otel_smuggled_ids", default=None)
)


class _SmugglingIdGenerator(
    opentelemetry.sdk.trace.id_generator.RandomIdGenerator
):
    """Fake id generator for smuggling ids via a contextvar."""

    def __init__(
        self, inner: opentelemetry.sdk.trace.id_generator.IdGenerator
    ) -> None:
        self._inner = inner  # stock id generator

    def generate_trace_id(self) -> int:
        smuggled = _smuggled_ids.get()
        return (
            smuggled[0]
            if smuggled is not None
            else self._inner.generate_trace_id()
        )

    def generate_span_id(self) -> int:
        smuggled = _smuggled_ids.get()
        return (
            smuggled[1]
            if smuggled is not None
            else self._inner.generate_span_id()
        )


@runtime_checkable
class _Flushable(Protocol):
    """Duck type whether tracer provider can flush."""

    def force_flush(self, timeout_millis: int = 30000) -> bool: ...
    def shutdown(self) -> None: ...


class OtelAdapter(_AdapterMixin):
    """Maps framework spans onto otel spans."""

    tracer_name = "anyspan"

    def span_kind(self, span: Span, /) -> opentelemetry.trace.SpanKind:
        """Return the exported span kind. Override to customize."""
        return opentelemetry.trace.SpanKind.INTERNAL

    def __init__(
        self,
        *,
        tracer_provider: opentelemetry.trace.TracerProvider | None = None,
    ) -> None:
        provider = tracer_provider or opentelemetry.trace.get_tracer_provider()
        self._provider = provider
        self._live: dict[str, opentelemetry.trace.Span] = {}
        self._current_key = opentelemetry.context.create_key(
            "anyspan_current_span_id"
        )

        self._is_smuggling_ids = False
        # printed a warning once when failing to smuggle ids
        self._warning_issued = False

        # swap TracerProvider's id generator with a smuggling one
        if isinstance(provider, opentelemetry.sdk.trace.TracerProvider):
            provider.id_generator = _SmugglingIdGenerator(provider.id_generator)
            self._is_smuggling_ids = True

        self._tracer = opentelemetry.trace.get_tracer(
            self.tracer_name, tracer_provider=provider
        )

    def span_name(self, span: Span, /) -> str:
        """Return the exported otel span name.  Override to customize."""
        return span.name

    def span_attrs(self, span: Span, /) -> dict[str, Any]:
        """Return the attributes set at span end.  Override to enrich.

        ::

            class MyAdapter(otel.OtelAdapter):
                def span_attrs(self, span):
                    return super().span_attrs(span) | {"k": "v"}
        """
        return _attributes(span)

    def flush(self, timeout: float | None = None) -> bool:
        """Flush the provider's exporters; ``False`` if it timed out."""
        # otel *api protocol* doesn't assume the tracer provider would have
        # a buffer, so it doesn't declare a flush method.
        # otel *sdk's* tracer provider DOES have a buffer, and therefore needs
        # to flush. users may also pass their own tracer providers modelled
        # after the stock one.
        if not isinstance(self._provider, _Flushable):
            return True
        if timeout is None:
            return self._provider.force_flush()
        return self._provider.force_flush(int(timeout * 1000))

    def shutdown(self) -> None:
        """Flush and stop the provider; spans pushed after this are lost."""
        if isinstance(self._provider, _Flushable):
            self._provider.shutdown()

    def _parent_context(
        self, span: Span
    ) -> opentelemetry.context.Context | None:
        # sometimes we need to set a parent span that isn't currently live.
        if span.parent_id is None:
            return None
        if parent := self._live.get(span.parent_id):
            if (
                opentelemetry.context.get_value(self._current_key)
                == span.parent_id
            ):
                # Keep ambient otel context, including raw spans under parent.
                return None
            # The parent is live, not current in the otel context.
            return opentelemetry.trace.set_span_in_context(parent)

        # parent is indeed not live
        # opentelemetry.io/docs/languages/python/cookbook/
        # 1. wrap the ids in a ``SpanContext``
        # 2. wrap that in a ``NonRecordingSpan``
        # 3. set it in a *fresh* ``Context()``

        if not self._is_smuggling_ids and not self._warning_issued:
            # trying to restore a parent when not smuggling ids
            # will result in a broken tree
            self._warning_issued = True
            logger.warning(
                "otel adapter: continuing a trace from another process "
                "needs an SDK tracer provider to control span ids; ids "
                "will not line up across processes"
            )
        return opentelemetry.trace.set_span_in_context(
            opentelemetry.trace.NonRecordingSpan(
                opentelemetry.trace.SpanContext(
                    trace_id=_derive_trace_id(span.trace_id),
                    span_id=_derive_span_id(span.parent_id),
                    is_remote=True,  # marks the parent as living elsewhere
                    trace_flags=opentelemetry.trace.TraceFlags(
                        opentelemetry.trace.TraceFlags.SAMPLED
                    ),
                )
            ),
            opentelemetry.context.Context(),
        )

    @contextlib.contextmanager
    def _span_context(
        self, span: Span
    ) -> Generator[opentelemetry.trace.Span, None, None]:
        parent_context = self._parent_context(span)

        # convert framework's span ids into otel's and prepare for smuggling
        smuggled_token = _smuggled_ids.set(
            (_derive_trace_id(span.trace_id), _derive_span_id(span.id))
        )
        try:
            otel_span = self._tracer.start_span(
                self.span_name(span),
                context=parent_context,
                kind=self.span_kind(span),
                start_time=span.started_at,
            )
        finally:
            _smuggled_ids.reset(smuggled_token)

        self._live[span.id] = otel_span

        try:
            # set live span as otel's current, so raw spans user opens in their
            # code can nest under it.
            if span.set_as_current:
                ctx = opentelemetry.trace.set_span_in_context(otel_span)
                ctx = opentelemetry.context.set_value(
                    self._current_key, span.id, ctx
                )
                token = opentelemetry.context.attach(ctx)
                try:
                    yield otel_span
                finally:
                    opentelemetry.context.detach(token)
            else:
                yield otel_span
        finally:
            self._live.pop(span.id, None)
            for key, value in self.span_attrs(span).items():
                otel_span.set_attribute(key, value)
            if span.error is not None:
                otel_span.set_attribute("error.type", span.error.type)
                otel_span.set_status(
                    opentelemetry.trace.StatusCode.ERROR,
                    f"{span.error.type}: {span.error.message}",
                )
            otel_span.end(end_time=span.ended_at)

    def __call__(
        self, span: Span, /
    ) -> Generator[None, SpanEvent | None, None]:
        with self._span_context(span) as otel_span:
            # span end resumes with None
            while (event := (yield)) is not None:
                self._span_event(otel_span, event)

    def _span_event(
        self, otel_span: opentelemetry.trace.Span, event: SpanEvent
    ) -> None:
        otel_span.add_event(
            event.name,
            {
                k: v  # squash everything into scalars
                if isinstance(v, str | bool | int | float)
                else repr(v)
                for k, v in event.attrs.items()
            },
            timestamp=event.time_ns,
        )
