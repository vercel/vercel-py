# anyspan

Standalone telemetry library for recording spans and sending them to sinks and adapters, with one API for blocking and async Python.

Lives in [[src/anyspan]] and is exposed as the top-level package [[src/anyspan/anyspan/__init__.py|anyspan]]. It has no workspace dependencies, declares static runtime dependencies (`pydantic` and `typing-extensions`), and does not publish a `-bundle` variant.

## One API

Blocking and async code open spans with the same plain `with`; nothing in the API awaits, so there is no separate async surface.

[[src/anyspan/anyspan/_core.py]] holds the public API: [[src/anyspan/anyspan/_core.py#Span]], [[src/anyspan/anyspan/_core.py#span]], [[src/anyspan/anyspan/_core.py#create_span]], [[src/anyspan/anyspan/_core.py#register]], and [[src/anyspan/anyspan/_core.py#DictSink]]. The current span is a context variable, so each asyncio or Trio task and each thread tracks its own. Recording stays off, without reading the clock or generating random IDs, until an adapter is registered or a sink is routed.

The context managers are built with [[src/anyspan/anyspan/_scope.py#scope]]. A [[src/anyspan/anyspan/_scope.py#Scope]] is a `with` block that also decorates `def` and `async def` functions; plain `contextlib.contextmanager` would exit before an async function body runs. Durable workflows rely on this to wrap an `async def` in [[src/anyspan/anyspan/_core.py#use_time]] and [[src/anyspan/anyspan/ids.py#use_random]].

## Delivery

Opening, pushing, and closing a span only records it and hands a snapshot to a sink; the default sink queues it and runs adapters on its own thread.

[[src/anyspan/anyspan/_core.py#Span#push]] deep-copies the span in the caller's thread. It then calls `on_push` of the current sink, so the queue and the thread belong to one sink rather than to `push`. The default sink is a [[src/anyspan/anyspan/_queue_sink.py#QueueSink]] wrapped around [[src/anyspan/anyspan/_core.py#_RegistrySink]]: `QueueSink` queues the copy and its daemon thread pushes it to the registry sink, which turns snapshots into `on_span_start`, `on_span_event`, and `on_span_end` calls in push order. Adapter callbacks are plain `def` and may block on I/O; `async def` callbacks are rejected by [[src/anyspan/anyspan/_core.py#register]]. A sink routed with [[src/anyspan/anyspan/_core.py#use_sink]] replaces the default one and is called in the pushing thread, which keeps durable workflow bodies free of threads.

[[src/anyspan/anyspan/_core.py#flush]] waits for the default sink's queue to drain. [[src/anyspan/anyspan/_core.py#unregister]] flushes first, and interpreter exit flushes with [[src/anyspan/anyspan/_queue_sink.py#EXIT_FLUSH_TIMEOUT]]. Memory is bounded by admission at span start, not by dropping ends. A `QueueSink` tracks the spans in progress, from admission until their final snapshot is delivered, and allows [[src/anyspan/anyspan/_queue_sink.py#QUEUE_LIMIT]] of them. [[src/anyspan/anyspan/_core.py#span]] calls [[src/anyspan/anyspan/_queue_sink.py#QueueSink#admit]] before it starts a span; at the limit the span is a no-op, as if telemetry were off, so no adapter state is created for it. An admitted span's final snapshot is never dropped, which guarantees that whatever an adapter set up at span start is cleaned up. Non-final snapshots are dropped oldest first beyond the same limit, which loses nothing because the final snapshot carries the whole span. A span from [[src/anyspan/anyspan/_core.py#create_span]] is admitted at its first push and holds its place until it is pushed ended. `QueueSink` is public, so a caller can route a slow sink of their own behind a thread with `use_sink`; [[src/anyspan/anyspan/_queue_sink.py#QueueSink#close]] drains it and stops its thread. A forked child drops the parent's queued calls and starts its own thread at its first push, and [[src/anyspan/anyspan/ids.py]] gives the child a fresh ID generator so it does not repeat the parent's IDs.

Adapter state is confined to the delivery thread. [[src/anyspan/anyspan/_core.py#AdapterMixin]] runs each span's generator in its own `contextvars.Context`, copied from the parent span's generator, so a vendor SDK that tracks its current span in a context variable sees correct nesting even though unrelated traces interleave on the one thread.

An adapter may define `on_span_enter(span)`. [[src/anyspan/anyspan/_core.py#_enter_hooks]] calls it in the thread that opens the span and keeps the returned context manager entered while the span is open. It exists to bridge another tracing library's ambient context and must not do I/O.

## Span data and adapters

Spans are Pydantic models that serialize to JSON for cross-process handoff, and optional adapters map them to console output or OpenTelemetry.

[[src/anyspan/anyspan/data.py#SpanRecord]] carries typed payloads registered via [[src/anyspan/anyspan/data.py#register_span_data]] or fallback [[src/anyspan/anyspan/data.py#CustomSpanData]]. [[src/anyspan/anyspan/utils/console.py#ConsoleAdapter]] renders live span starts, events, and trace trees.

[[src/anyspan/anyspan/otel.py#OtelAdapter]] requires the optional `otel` extra. OTel span IDs are derived from anyspan IDs. [[src/anyspan/anyspan/otel.py#OtelAdapter#on_span_enter]] starts the OTel span in the opening thread, which is in-memory work, and makes it current there, so it parents under an ambient raw OTel span and raw OTel spans opened inside nest under it. The delivery thread adds events, sets attributes, and ends the span, which is where a processor exports. Spans that arrive another way, such as `push_all`, are started on the delivery thread.

## Testing

Unit tests run under `poe test anyspan` while executable examples are opted out of default test runs and selected by `poe test-examples anyspan`.

The unit suite lives in [[src/anyspan/tests]]. [[src/anyspan/tests/conftest.py#inline_delivery]] makes most tests deliver in the pushing thread so they can read adapters immediately. [[src/anyspan/tests/test_delivery.py]] turns that off and covers the real thread: push order, slow and failing adapters, `flush`, admission at the limit and the absence of leftover span state after overflow, `with` in concurrent asyncio and Trio tasks, per-trace generator contexts, OTel nesting across the thread hop, and fork. The offline example scripts in [[src/anyspan/examples]] are exercised by [[src/anyspan/tests/test_examples.py]], marked `examples` so `poe test` skips them.
