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
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from vercel.otel import register_otel

register_otel("my-app")

app = FastAPI()
FastAPIInstrumentor.instrument_app(app)
tracer = trace.get_tracer(__name__)


@app.get("/")
def index():
    with tracer.start_as_current_span("work"):
        ...
```

`register_otel()` creates a `TracerProvider` that sends finished spans to the
Vercel Functions runtime, makes it the global tracer provider, and adds a
propagator that parents incoming requests to the request's span in Vercel
tracing. As with `@vercel/otel`, spans join that trace through an
instrumented HTTP server span (such as the FastAPI, Starlette, ASGI, Django, or
Flask instrumentations), which extracts its parent from the request.

To send spans to another backend as well, pass more span processors:

```python
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor

register_otel("my-app", span_processors=[BatchSpanProcessor(OTLPSpanExporter())])
```

If you already create your own `TracerProvider`, pass it instead:
`register_otel(tracer_provider=provider)`.

Outside a Vercel Function, or on a runtime version without span export, no
spans are sent to Vercel; other span processors still receive them.
