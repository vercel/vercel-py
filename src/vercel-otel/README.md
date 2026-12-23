# vercel-otel

OpenTelemetry for Vercel Functions, the Python counterpart of
[`@vercel/otel`](https://www.npmjs.com/package/@vercel/otel). Spans from your
application appear in [Vercel tracing](https://vercel.com/docs/tracing)
(session traces and trace drains), nested under the request's span.

```sh
pip install vercel-otel
```

Call `register_otel()` once, at import time, before creating the app:

```python
from fastapi import FastAPI
from opentelemetry import trace
from vercel.otel import register_otel

register_otel("my-app")

app = FastAPI()
tracer = trace.get_tracer(__name__)


@app.get("/")
def index():
    with tracer.start_as_current_span("work"):
        ...
```

`register_otel()` creates a `TracerProvider` that sends finished spans to the
Vercel Functions runtime, makes it the global tracer provider, and adds a
propagator that parents incoming requests to the request's span in Vercel
tracing.

FastAPI 0.142.0 and later trace each request natively once `register_otel()`
has set the global tracer provider: the request's server span, and spans for
dependencies, the endpoint, and serialization, nest under the request's span.
Other frameworks, and older FastAPI, need their OpenTelemetry instrumentation
for a server span, such as `opentelemetry-instrumentation-starlette`,
`-django`, `-flask`, or `-fastapi`; it extracts the parent from the request the
same way.

Spans you start without a server span or another parent are parented
to the request's span too, so a handler with only manual spans still shows up
in the request's trace. To start a separate trace instead, pass an empty
context: `tracer.start_as_current_span("job", context=Context())`, with
`Context` from `opentelemetry.context`.

To send spans to another backend as well, pass more span processors:

```python
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor

register_otel("my-app", span_processors=[BatchSpanProcessor(OTLPSpanExporter())])
```

When there are other span processors, `register_otel()` flushes them with
`vercel.functions.wait_until` as each request's root span ends, so spans a
`BatchSpanProcessor` is still holding are exported before the invocation ends,
as with `@vercel/otel`. Spans sent to Vercel do not wait for this: they are sent
as each span ends.

If you already create your own `TracerProvider`, pass it instead:
`register_otel(tracer_provider=provider)`. The Vercel span processor is added
to it, and its own processors and exporters are kept.

## With other OpenTelemetry libraries

Libraries such as Phoenix and Logfire set up their own global tracer provider.
Call `register_otel()` after them and pass their provider, so spans go to both
that library's backend and Vercel. Otherwise the second library to run cannot
set the global provider, and `logfire.configure()` also replaces the global
propagator.

[Phoenix](https://arize.com/docs/phoenix/sdk-api-reference/python/arize-phoenix-otel):

```python
from phoenix.otel import register
from vercel.otel import register_otel

tracer_provider = register(project_name="my-app")
register_otel(tracer_provider=tracer_provider)
```

[Logfire](https://pydantic.dev/docs/logfire/get-started/first-trace/):

```python
import logfire
from vercel.otel import register_otel

instance = logfire.configure()
register_otel(tracer_provider=instance.config.get_tracer_provider())
```

Outside a Vercel Function, or on a runtime version without span export, no
spans are sent to Vercel; other span processors still receive them.
