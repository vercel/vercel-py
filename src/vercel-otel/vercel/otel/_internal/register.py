from __future__ import annotations

import inspect
import logging
import os
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import Protocol, TypeVar, cast, overload

from opentelemetry import propagate, trace
from opentelemetry.propagators import composite, textmap
from opentelemetry.sdk import resources, trace as sdk_trace
from opentelemetry.sdk.trace import sampling
from opentelemetry.util import types

from .flush import FlushOnRootSpanEnd
from .processor import VercelSpanProcessor
from .propagator import VercelRuntimePropagator
from .tracer import VercelTracerProvider

_logger = logging.getLogger("vercel.otel")


class SpanProcessorTarget(Protocol):
    """A tracer provider that takes span processors.

    The SDK's ``TracerProvider`` and subclasses of it (such as Phoenix's), and
    providers that wrap one (such as Logfire's).
    """

    def add_span_processor(self, span_processor: sdk_trace.SpanProcessor, /) -> None: ...


_ProviderT = TypeVar("_ProviderT", bound=SpanProcessorTarget)

_lock = threading.Lock()
_registered: SpanProcessorTarget | None = None
# Providers that already have a `FlushOnRootSpanEnd`.
_flushing: list[SpanProcessorTarget] = []


class _VercelCompositePropagator(composite.CompositePropagator):
    """The global propagator installed by `register_otel`."""

    def __init__(self, base: Sequence[textmap.TextMapPropagator]) -> None:
        self.base = list(base)
        super().__init__([*self.base, VercelRuntimePropagator()])


def _resource(
    service_name: str | None,
    attributes: Mapping[str, types.AttributeValue] | None,
) -> resources.Resource:
    env = os.environ.get
    # The same attributes as `@vercel/otel`.
    # https://vercel.com/docs/projects/environment-variables/system-environment-variables
    values: dict[str, types.AttributeValue | None] = {
        "service.name": env("OTEL_SERVICE_NAME") or service_name or "app",
        "env": env("VERCEL_ENV"),
        "vercel.region": env("VERCEL_REGION"),
        "vercel.runtime": "python",
        "vercel.sha": env("VERCEL_GIT_COMMIT_SHA"),
        "vercel.host": env("VERCEL_URL") or None,
        "vercel.branch_host": env("VERCEL_BRANCH_URL") or None,
        "vercel.deployment_id": env("VERCEL_DEPLOYMENT_ID") or None,
        "service.version": env("VERCEL_DEPLOYMENT_ID"),
        "vercel.project_id": env("VERCEL_PROJECT_ID") or None,
        **(attributes or {}),
    }
    resource = resources.Resource.create({k: v for k, v in values.items() if v is not None})
    # `OTEL_RESOURCE_ATTRIBUTES` wins, as with `@vercel/otel`.
    return resource.merge(resources.OTELResourceDetector().detect())


def _install_propagator(propagators: Sequence[textmap.TextMapPropagator] | None) -> None:
    if propagators is None:
        current = propagate.get_global_textmap()
        # The default global propagator honors `OTEL_PROPAGATORS`.
        base = current.base if isinstance(current, _VercelCompositePropagator) else [current]
    else:
        base = list(propagators)
    propagate.set_global_textmap(_VercelCompositePropagator(base))


def _add_span_processor(
    provider: SpanProcessorTarget, span_processor: sdk_trace.SpanProcessor
) -> None:
    """Add a span processor without removing the provider's own.

    Some providers replace their default processor on `add_span_processor`,
    such as Phoenix's (``replace_default_processor=True``), which would drop
    the exporter to the application's own backend.
    """
    add = cast("Callable[..., None]", provider.add_span_processor)
    try:
        replaces_default = "replace_default_processor" in inspect.signature(add).parameters
    except (TypeError, ValueError):
        replaces_default = False
    if replaces_default:
        add(span_processor, replace_default_processor=False)
    else:
        add(span_processor)


@overload
def register_otel(
    service_name: str | None = None,
    *,
    attributes: Mapping[str, types.AttributeValue] | None = None,
    span_processors: Sequence[sdk_trace.SpanProcessor] = (),
    sampler: sampling.Sampler | None = None,
    propagators: Sequence[textmap.TextMapPropagator] | None = None,
    tracer_provider: None = None,
) -> sdk_trace.TracerProvider: ...


@overload
def register_otel(
    *,
    span_processors: Sequence[sdk_trace.SpanProcessor] = (),
    propagators: Sequence[textmap.TextMapPropagator] | None = None,
    tracer_provider: _ProviderT,
) -> _ProviderT: ...


def register_otel(
    service_name: str | None = None,
    *,
    attributes: Mapping[str, types.AttributeValue] | None = None,
    span_processors: Sequence[sdk_trace.SpanProcessor] = (),
    sampler: sampling.Sampler | None = None,
    propagators: Sequence[textmap.TextMapPropagator] | None = None,
    tracer_provider: SpanProcessorTarget | None = None,
) -> SpanProcessorTarget:
    """Set up OpenTelemetry to report spans to Vercel tracing.

    Call it once, at import time, before creating the application. It
    creates a ``TracerProvider`` that sends spans to Vercel (see
    `VercelSpanProcessor`) and makes it the global tracer provider, and
    installs a global propagator that parents incoming requests to the
    request's span in Vercel tracing (see `VercelRuntimePropagator`).

    Spans started during a request with no parent (no explicit context and
    no current span) are parented to the request's span in Vercel tracing
    too, so they join its trace without an instrumented server span. This
    applies to the tracer provider this creates, not to a passed
    ``tracer_provider``: an application that brings its own provider keeps
    its own trace context.

    When another library sets up OpenTelemetry (such as Phoenix's
    ``register()`` or ``logfire.configure()``), call this after it and pass
    its tracer provider as ``tracer_provider``.

    Args:
        service_name: The ``service.name`` resource attribute. Defaults to
            ``OTEL_SERVICE_NAME``, then ``"app"``.
        attributes: Extra resource attributes.
        span_processors: More span processors, such as a
            ``BatchSpanProcessor`` with an OTLP exporter to send spans to
            another backend too.
        sampler: The sampler for the new tracer provider.
        propagators: The propagators to use before the Vercel propagator.
            Defaults to the current global propagator, which honors
            ``OTEL_PROPAGATORS`` (W3C Trace Context and Baggage by default).
        tracer_provider: An existing tracer provider to add the Vercel span
            processor to, instead of creating one: any object with
            ``add_span_processor``. Its own processors are kept. It becomes
            the global tracer provider unless one is already set. Cannot be
            combined with ``service_name``, ``attributes``, or ``sampler``.

    Returns:
        The tracer provider.

    Outside a Vercel Function, spans are not sent to Vercel, but other span
    processors still receive them.

    With other span processors (``span_processors``, or the processors of a
    passed ``tracer_provider``), the provider is flushed with
    ``vercel.functions.wait_until`` when each request's root span ends, so
    spans that those processors buffer are exported before the invocation
    ends.
    """
    global _registered  # noqa: PLW0603
    if tracer_provider is not None and (
        service_name is not None or attributes is not None or sampler is not None
    ):
        raise ValueError(
            "service_name, attributes, and sampler cannot be combined with tracer_provider"
        )

    with _lock:
        provider: SpanProcessorTarget
        if tracer_provider is None and _registered is not None:
            _logger.warning("register_otel() was already called; reusing its tracer provider")
            provider = _registered
        elif tracer_provider is None:
            sdk_provider = VercelTracerProvider(
                resource=_resource(service_name, attributes), sampler=sampler
            )
            sdk_provider.add_span_processor(VercelSpanProcessor())
            if not isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
                _logger.warning(
                    "a global tracer provider is already set, so spans from it are not sent"
                    " to Vercel; call register_otel() after the library that set it, and pass"
                    " its provider as register_otel(tracer_provider=...)"
                )
            trace.set_tracer_provider(sdk_provider)
            provider = _registered = sdk_provider
        else:
            provider = tracer_provider
            if provider is not _registered:
                _add_span_processor(provider, VercelSpanProcessor())
                _registered = provider
            if isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider) and isinstance(
                provider, trace.TracerProvider
            ):
                trace.set_tracer_provider(provider)

        for processor in span_processors:
            _add_span_processor(provider, processor)
        # Only other processors can buffer spans: `VercelSpanProcessor`
        # sends each span as it ends.
        if (tracer_provider is not None or span_processors) and not any(
            p is provider for p in _flushing
        ):
            force_flush = getattr(provider, "force_flush", None)
            if callable(force_flush):
                _add_span_processor(provider, FlushOnRootSpanEnd(force_flush))
                _flushing.append(provider)
        _install_propagator(propagators)
    return provider
