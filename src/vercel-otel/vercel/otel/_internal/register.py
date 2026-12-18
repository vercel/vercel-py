from __future__ import annotations

import logging
import os
import threading
from collections.abc import Mapping, Sequence

from opentelemetry import propagate, trace
from opentelemetry.propagators import composite, textmap
from opentelemetry.sdk import resources, trace as sdk_trace
from opentelemetry.sdk.trace import sampling
from opentelemetry.util import types

from .processor import VercelSpanProcessor
from .propagator import VercelRuntimePropagator

_logger = logging.getLogger("vercel.otel")

_lock = threading.Lock()
_registered: sdk_trace.TracerProvider | None = None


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


def register_otel(
    service_name: str | None = None,
    *,
    attributes: Mapping[str, types.AttributeValue] | None = None,
    span_processors: Sequence[sdk_trace.SpanProcessor] = (),
    sampler: sampling.Sampler | None = None,
    propagators: Sequence[textmap.TextMapPropagator] | None = None,
    tracer_provider: sdk_trace.TracerProvider | None = None,
) -> sdk_trace.TracerProvider:
    """Set up OpenTelemetry to report spans to Vercel tracing.

    Call it once, at import time, before creating the application. It
    creates a ``TracerProvider`` that sends spans to Vercel (see
    `VercelSpanProcessor`) and makes it the global tracer provider, and
    installs a global propagator that parents incoming requests to the
    request's span in Vercel tracing (see `VercelRuntimePropagator`).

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
            processor to, instead of creating one. It becomes the global
            tracer provider unless one is already set. Cannot be combined
            with ``service_name``, ``attributes``, or ``sampler``.

    Returns:
        The tracer provider.

    Outside a Vercel Function, spans are not sent to Vercel, but other span
    processors still receive them.
    """
    global _registered  # noqa: PLW0603
    if tracer_provider is not None and (
        service_name is not None or attributes is not None or sampler is not None
    ):
        raise ValueError(
            "service_name, attributes, and sampler cannot be combined with tracer_provider"
        )

    with _lock:
        if tracer_provider is None and _registered is not None:
            _logger.warning("register_otel() was already called; reusing its tracer provider")
            provider = _registered
        elif tracer_provider is None:
            provider = sdk_trace.TracerProvider(
                resource=_resource(service_name, attributes), sampler=sampler
            )
            provider.add_span_processor(VercelSpanProcessor())
            if not isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
                _logger.warning(
                    "a global tracer provider is already set, so spans from it are not sent"
                    " to Vercel; pass it as register_otel(tracer_provider=...) instead"
                )
            trace.set_tracer_provider(provider)
            _registered = provider
        else:
            provider = tracer_provider
            if provider is not _registered:
                provider.add_span_processor(VercelSpanProcessor())
                _registered = provider
            if isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
                trace.set_tracer_provider(provider)

        for processor in span_processors:
            provider.add_span_processor(processor)
        _install_propagator(propagators)
    return provider
