# anyspan

Standalone telemetry library for recording spans and sending them to adapters, with one API for blocking and async Python.

Lives in [[src/anyspan]] and is exposed as the top-level package [[src/anyspan/anyspan/__init__.py|anyspan]]. It has no workspace dependencies, declares static runtime dependencies (`pydantic` and `typing-extensions`), and does not publish a `-bundle` variant.

## One API

Blocking and async code open spans with the same plain `with`; nothing in the API awaits, so there is no separate async surface.

[[src/anyspan/anyspan/_core.py]] holds the public API: [[src/anyspan/anyspan/_core.py#Span]], [[src/anyspan/anyspan/_core.py#span]], [[src/anyspan/anyspan/_core.py#create_span]], [[src/anyspan/anyspan/_core.py#register]], [[src/anyspan/anyspan/_core.py#use_adapters]], and [[src/anyspan/anyspan/_core.py#DictAdapter]]. The current span is a context variable, so each asyncio or Trio task and each thread tracks its own. Recording stays off, without reading the clock or generating random IDs, until an adapter is active via `register` or `use_adapters`.

The context managers are built with [[src/anyspan/anyspan/_scope.py#scope]]. A [[src/anyspan/anyspan/_scope.py#Scope]] is a `with` block that also decorates `def` and `async def` functions; plain `contextlib.contextmanager` would exit before an async function body runs. Durable workflows rely on this to wrap an `async def` in [[src/anyspan/anyspan/_core.py#use_time]] and [[src/anyspan/anyspan/ids.py#use_random]].

## Delivery

anyspan starts no thread and no task of its own: a push calls the adapters in the pushing thread, and an adapter decides how to offload slow work.

[[src/anyspan/anyspan/_core.py#Span#push]] hands the span itself, without a copy, to the active [[src/anyspan/anyspan/_core.py#_RegistrySink]]. The default instance drives the global list managed by [[src/anyspan/anyspan/_core.py#register]], while [[src/anyspan/anyspan/_core.py#use_adapters]] installs a fresh instance with its own adapter list and open-span counter table for that context. Each instance keeps one counter per open span (events delivered so far) and turns pushes into `on_span_start`, `on_span_event`, and `on_span_end` calls before the push returns. Adapter callbacks are plain `def`, must not block, and may run concurrently when several threads push; `async def` callbacks and uninstantiated classes are rejected by `register` and `use_adapters`, both of which deduplicate adapters by identity. [[src/anyspan/anyspan/_core.py#DictAdapter]] copies what it keeps (at start, at the last new event of a push, and at end), because the owner goes on mutating the span.

[[src/anyspan/anyspan/_core.py#InlineAdapter]] supplies default callbacks that do nothing, and any object with the three callbacks is treated the same way. [[src/anyspan/anyspan/_core.py#flush]] calls `flush(timeout)` on each active adapter that defines it, which matters only for adapters that buffer. After `os.fork`, [[src/anyspan/anyspan/ids.py]] gives the child a fresh ID generator.

## Span data and adapters

Spans are Pydantic models that serialize to JSON for cross-process handoff, and optional adapters map them to console output or OpenTelemetry.

[[src/anyspan/anyspan/data.py#SpanRecord]] carries typed payloads registered via [[src/anyspan/anyspan/data.py#register_span_data]] or fallback [[src/anyspan/anyspan/data.py#CustomSpanData]]. [[src/anyspan/anyspan/utils/console.py#ConsoleAdapter]] renders live span starts, events, and trace trees.

[[src/anyspan/anyspan/otel.py#OtelAdapter]] requires the optional `otel` extra. It is an inline adapter: it starts the OTel span in `on_span_start` with IDs derived from anyspan IDs, makes it the current OTel span while the anyspan span is current so raw OTel spans nest in both directions, and ends it at span end. It does no I/O itself; export belongs to the provider's span processor, which should be the batching one.

## Testing

Unit tests run under `poe test anyspan` while executable examples are opted out of default test runs and selected by `poe test-examples anyspan`.

The unit suite lives in [[src/anyspan/tests]]. [[src/anyspan/tests/test_inline.py]] covers inline delivery of the span itself, `with` in concurrent asyncio and Trio tasks, decorating `async def`, and the aggregate `flush`. The offline example scripts in [[src/anyspan/examples]] are exercised by [[src/anyspan/tests/test_examples.py]], marked `examples` so `poe test` skips them.
