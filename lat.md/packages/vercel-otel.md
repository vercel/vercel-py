# vercel-otel

OpenTelemetry setup for Vercel Functions, the Python counterpart of `@vercel/otel`: application spans appear in Vercel tracing under the request's span.

Lives in [[src/vercel-otel]] and is exposed as [[src/vercel-otel/vercel/otel/__init__.py|vercel.otel]]. It depends on `opentelemetry-api`, `opentelemetry-sdk`, and [[vercel-context]] (for `wait_until`), and is listed in [[scripts/bundle_release.py#UNBUNDLED_PACKAGES]] because the tracer provider and propagator it configures are OpenTelemetry globals shared with application code, which a vendored copy would not see.

## Runtime split

The Vercel Python runtime knows nothing about OpenTelemetry; this package owns the SDK side, as `@vercel/otel` does for Node.js.

The runtime (`vercel_runtime.telemetry`, in vercel/vercel-internal) exposes two primitives: `report_spans()` sends an OTLP/JSON payload as an `otel-spans` IPC message tagged with the current request, and `get_root_span_context()` returns the platform's root span IDs for the request as a frozen `RootSpanContext` dataclass. This package reads its `trace_id` and `span_id` by name through [[src/vercel-otel/vercel/otel/_internal/runtime.py#RootSpanContext]] rather than importing the runtime, and treats any other shape as no root. [[src/vercel-otel/vercel/otel/_internal/runtime.py#_telemetry]] imports them lazily and caches the result. When the module or either function is missing, outside a Function or on an older runtime, every helper does nothing.

## Spans and parenting

Finished spans go to the runtime one at a time, and incoming requests are parented to the platform's root span through the propagator.

[[src/vercel-otel/vercel/otel/_internal/processor.py#VercelSpanProcessor]] encodes each sampled span in `on_end` and reports it synchronously, so the runtime attributes it to the request whose context it ends in; a batching processor would export from its own thread and lose that context. [[src/vercel-otel/vercel/otel/_internal/encoding.py#encode_spans]] writes OTLP/JSON by hand, with hex IDs and numeric enums, because the runtime's deserializer rejects the protobuf `MessageToDict` form.

[[src/vercel-otel/vercel/otel/_internal/propagator.py#VercelRuntimePropagator]] extracts the root span as a sampled remote parent and injects nothing. HTTP server instrumentations parent their server span through that extraction, as with `@vercel/otel`.

Unlike `@vercel/otel`, spans also join the request's trace without a server span. The provider `register_otel()` creates is a [[src/vercel-otel/vercel/otel/_internal/tracer.py#VercelTracerProvider]], whose tracers give a span with no explicit context and no current span the platform's root span as its parent ([[src/vercel-otel/vercel/otel/_internal/tracer.py#_with_root]]). `start_as_current_span` looks the root up when it is entered, so it also works as a decorator applied at import. An explicit context is used as given, and a provider passed to `register_otel()` is left alone, because that application keeps its own trace context, as in vercel/vercel-internal#3957.

## Registration

`register_otel()` is the one call an application makes, at import time, to wire the processor, resource, and propagator into OpenTelemetry's globals.

[[src/vercel-otel/vercel/otel/_internal/register.py#register_otel]] creates a `TracerProvider` with the Vercel processor and makes it global, or adds the processor to a provider the application passes in. Resource attributes match `@vercel/otel`, with `service.name` from `OTEL_SERVICE_NAME`, the argument, then `"app"`, and `OTEL_RESOURCE_ATTRIBUTES` merged last ([[src/vercel-otel/vercel/otel/_internal/register.py#_resource]]). The global propagator becomes the given propagators, or the current global one (which honors `OTEL_PROPAGATORS`), followed by the Vercel propagator last so the platform root wins over a client `traceparent`. Repeated calls reuse the first provider and never stack a second Vercel processor or propagator.

### Flushing other processors

Processors other than the Vercel one may buffer spans, so their exports are kept inside the invocation, as `@vercel/otel` does.

When `register_otel()` gets extra span processors or a provider of its own, it adds [[src/vercel-otel/vercel/otel/_internal/flush.py#FlushOnRootSpanEnd]] once per provider. When a local root span ends (no parent, or a remote one such as the platform root), it registers `vercel.functions.wait_until` work that runs the provider's `force_flush` in a worker thread. The runtime drains that work before it ends the request, so a `BatchSpanProcessor` exports before the Function can be frozen. Without other processors nothing is added: the Vercel processor sends each span as it ends and has nothing to flush.

### Other libraries' providers

Libraries such as Phoenix and Logfire install their own provider, so the application passes it to `register_otel()` rather than letting the runtime guess.

A passed provider only needs `add_span_processor` ([[src/vercel-otel/vercel/otel/_internal/register.py#SpanProcessorTarget]]), so Logfire's wrapper, which is not an SDK `TracerProvider`, is accepted. [[src/vercel-otel/vercel/otel/_internal/register.py#_add_span_processor]] passes `replace_default_processor=False` to providers that accept it, because Phoenix's provider otherwise drops its own exporter when another processor is added. Tests use stand-ins for both shapes instead of depending on the libraries.
