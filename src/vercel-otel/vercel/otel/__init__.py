"""OpenTelemetry for Vercel Functions.

The Python counterpart of ``@vercel/otel``: spans from the application appear
in Vercel tracing (session traces and trace drains), nested under the
request's span.

::

    from vercel.otel import register_otel

    register_otel("my-app")
"""

from ._internal.processor import VercelSpanProcessor
from ._internal.propagator import VercelRuntimePropagator
from ._internal.register import register_otel

__all__ = [
    "VercelRuntimePropagator",
    "VercelSpanProcessor",
    "register_otel",
]
