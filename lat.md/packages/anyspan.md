# anyspan

Standalone telemetry library for recording spans and sending them to sinks and adapters, with one API for blocking and async Python.

Lives in [[src/anyspan]] and is exposed as the top-level package [[src/anyspan/anyspan/__init__.py|anyspan]]. It has no workspace dependencies, declares static runtime dependencies (`pydantic` and `typing-extensions`), and does not publish a `-bundle` variant.

## One API

Blocking and async code open spans with the same plain `with`; nothing in the API awaits, so there is no separate async surface.

[[src/anyspan/anyspan/_core.py]] holds the public API: [[src/anyspan/anyspan/_core.py#Span]], [[src/anyspan/anyspan/_core.py#span]], [[src/anyspan/anyspan/_core.py#create_span]], [[src/anyspan/anyspan/_core.py#register]], and [[src/anyspan/anyspan/_core.py#DictSink]]. The current span is a context variable, so each asyncio or Trio task and each thread tracks its own. Recording stays off, without reading the clock or generating random IDs, until an adapter is registered or a sink is routed.

The context managers are built with [[src/anyspan/anyspan/_scope.py#scope]]. A [[src/anyspan/anyspan/_scope.py#Scope]] is a `with` block that also decorates `def` and `async def` functions; plain `contextlib.contextmanager` would exit before an async function body runs. Durable workflows rely on this to wrap an `async def` in [[src/anyspan/anyspan/_core.py#use_time]] and [[src/anyspan/anyspan/ids.py#use_random]].

## Delivery

anyspan starts no thread and no task of its own: a push calls the adapters in the pushing thread, and an adapter decides how to offload slow work.

[[src/anyspan/anyspan/_core.py#Span#push]] hands the span itself, without a copy, to the current sink. The default sink is [[src/anyspan/anyspan/_core.py#_RegistrySink]], which keeps one counter per open span, the number of events adapters have seen, and turns pushes into `on_span_start`, `on_span_event`, and `on_span_end` calls before the push returns. Adapter callbacks are plain `def`, must not block, and may run concurrently when several threads push; `async def` callbacks are rejected by [[src/anyspan/anyspan/_core.py#register]]. A sink routed with [[src/anyspan/anyspan/_core.py#use_sink]] replaces the registry for that context. [[src/anyspan/anyspan/_core.py#DictSink]] copies what it keeps, because the owner goes on mutating the span.

An adapter that blocks is wrapped with [[src/anyspan/anyspan/_threaded.py#threaded]]. A [[src/anyspan/anyspan/_threaded.py#ThreadedAdapter]] copies the span at start and at end, queues those copies and the events, and calls its target in order from one daemon thread, so the target never sees a span the pushing code is still changing. Each span's callbacks run in their own `contextvars.Context`, copied from the parent span's, because unrelated traces interleave on that thread and a vendor SDK may track its current span in a context variable. An adapter for an async backend instead queues for a worker task of the caller's event loop; that pattern is documented and tested but not shipped, since implementation code may not use `asyncio`.

Memory in a wrapper is bounded by admission at span start. It allows [[src/anyspan/anyspan/_threaded.py#QUEUE_LIMIT]] spans in progress, from start until the target has received the end; at the limit a new span is ignored by that wrapper only. An admitted span's end is never dropped, so the target can always clean up. Starts and events are dropped oldest first beyond the same limit, which loses nothing: the copy made at the end holds the whole span and the target then receives what it missed, in order. A forked child drops the parent's queue and starts its own thread, and [[src/anyspan/anyspan/ids.py]] gives the child a fresh ID generator.

[[src/anyspan/anyspan/_core.py#flush]] calls `flush(timeout)` on each registered adapter that defines it, which matters only for adapters that buffer. [[src/anyspan/anyspan/_threaded.py#ThreadedAdapter#flush]] drains its queue and then flushes its target; interpreter exit flushes each wrapper with [[src/anyspan/anyspan/_threaded.py#EXIT_FLUSH_TIMEOUT]].

## Span data and adapters

Spans are Pydantic models that serialize to JSON for cross-process handoff, and optional adapters map them to console output or OpenTelemetry.

[[src/anyspan/anyspan/data.py#SpanRecord]] carries typed payloads registered via [[src/anyspan/anyspan/data.py#register_span_data]] or fallback [[src/anyspan/anyspan/data.py#CustomSpanData]]. [[src/anyspan/anyspan/utils/console.py#ConsoleAdapter]] renders live span starts, events, and trace trees.

[[src/anyspan/anyspan/otel.py#OtelAdapter]] requires the optional `otel` extra. It is an inline adapter: it starts the OTel span in `on_span_start` with IDs derived from anyspan IDs, makes it the current OTel span while the anyspan span is current so raw OTel spans nest in both directions, and ends it at span end. It does no I/O itself; export belongs to the provider's span processor, which should be the batching one.

## Testing

Unit tests run under `poe test anyspan` while executable examples are opted out of default test runs and selected by `poe test-examples anyspan`.

The unit suite lives in [[src/anyspan/tests]]. [[src/anyspan/tests/test_inline.py]] covers inline delivery of the span itself, `with` in concurrent asyncio and Trio tasks, decorating `async def`, the aggregate `flush`, and an adapter that hands spans to an asyncio worker task. [[src/anyspan/tests/test_threaded.py]] covers the wrapper: order and copies on another thread, slow and failing targets, the limit, events dropped and redelivered at the end, the absence of leftover span state after overflow, per-trace contexts, `close`, and fork. The offline example scripts in [[src/anyspan/examples]] are exercised by [[src/anyspan/tests/test_examples.py]], marked `examples` so `poe test` skips them.
