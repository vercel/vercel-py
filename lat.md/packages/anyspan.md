# anyspan

Standalone telemetry library for recording spans, sinks, and adapter callbacks in async and blocking Python.

Lives in [[src/anyspan]] and is exposed as the top-level packages [[src/anyspan/anyspan/__init__.py|anyspan]] (async) and [[src/anyspan/anyspan/sync/__init__.py|anyspan.sync]] (blocking). It has no workspace dependencies, declares static runtime dependencies (`pydantic` and `typing-extensions`), and does not publish a `-bundle` variant.

## Dual APIs

Async and blocking code run in separate telemetry worlds with identical names over one shared implementation, so the two worlds never mix silently.

[[src/anyspan/anyspan/_core.py]] holds the behavior of both worlds. Each world owns a [[src/anyspan/anyspan/_core.py#World]] with its `Span` class, adapter registry, and context variables, and the core functions take it as their first argument. Delivery is written once as coroutines whose only suspension points are calls into sinks, adapter callbacks, and adapter generators. The async world awaits those calls. The blocking world makes them as plain calls, so the coroutine never suspends and [[src/anyspan/anyspan/_core.py#iter_coroutine]] runs it to completion without an event loop.

[[src/anyspan/anyspan/_async.py]] declares the async world (`[[src/anyspan/anyspan/_async.py#Span]]`, `[[src/anyspan/anyspan/_async.py#DictSink]]`, `[[src/anyspan/anyspan/_async.py#register]]`, `[[src/anyspan/anyspan/_async.py#span]]`) and [[src/anyspan/anyspan/sync/__init__.py]] declares the same signatures and docstrings for blocking code (`[[src/anyspan/anyspan/sync/__init__.py#Span]]`). Mixing an object from one world into the other raises `TypeError` at runtime and fails static type checks, enforced by [[src/anyspan/tests/test_api_parity.py]] and [[src/anyspan/tests/test_type_mixing.py]]. Recording stays off without reading the clock or generating random IDs until an adapter is registered or a sink is routed.

## Span data and adapters

Spans are Pydantic models that serialize to JSON for cross-process handoff, and optional adapters map them to console output or OpenTelemetry.

[[src/anyspan/anyspan/data.py#SpanRecord]] carries typed payloads registered via [[src/anyspan/anyspan/data.py#register_span_data]] or fallback [[src/anyspan/anyspan/data.py#CustomSpanData]]. [[src/anyspan/anyspan/otel.py#OtelAdapter]] and [[src/anyspan/anyspan/sync/otel.py#OtelAdapter]] share [[src/anyspan/anyspan/_otel.py#OtelMapping]] and require the optional `otel` extra. [[src/anyspan/anyspan/utils/console.py#ConsoleAdapter]] and [[src/anyspan/anyspan/sync/utils/console.py#ConsoleAdapter]] render live span starts, events, and trace trees.

## Testing

Unit tests run under `poe test anyspan` while executable examples are opted out of default test runs and selected by `poe test-examples anyspan`.

The unit suite lives in [[src/anyspan/tests]] and runs with `poe test anyspan`. [[src/anyspan/tests/test_core.py]] checks that the blocking world runs the shared coroutines without awaiting what a callback returns. The offline example scripts in [[src/anyspan/examples]] are exercised by [[src/anyspan/tests/test_examples.py]], marked `examples` so `poe test` skips them and `poe test-examples anyspan` runs all nine.
