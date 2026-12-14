# anyspan

Standalone telemetry library for recording spans and sending them to sinks and adapters, with one API for blocking and async Python.

Lives in [[src/anyspan]] and is exposed as the top-level package [[src/anyspan/anyspan/__init__.py|anyspan]]. It has no workspace dependencies, declares static runtime dependencies (`anyio`, `pydantic`, and `typing-extensions`), and does not publish a `-bundle` variant.

## One API

Blocking and async code open spans with the same plain `with`; nothing in the API awaits, so there is no separate async surface.

[[src/anyspan/anyspan/_core.py]] holds the public API: [[src/anyspan/anyspan/_core.py#Span]], [[src/anyspan/anyspan/_core.py#span]], [[src/anyspan/anyspan/_core.py#create_span]], [[src/anyspan/anyspan/_core.py#register]], and [[src/anyspan/anyspan/_core.py#DictSink]]. The current span is a context variable, so each asyncio or Trio task and each thread tracks its own. Recording stays off, without reading the clock or generating random IDs, until an adapter is registered or a sink is routed.

The context managers are built with [[src/anyspan/anyspan/_scope.py#scope]]. A [[src/anyspan/anyspan/_scope.py#Scope]] is a `with` block that also decorates `def` and `async def` functions; plain `contextlib.contextmanager` would exit before an async function body runs. Durable workflows rely on this to wrap an `async def` in [[src/anyspan/anyspan/_core.py#use_time]] and [[src/anyspan/anyspan/ids.py#use_random]].

## Delivery

anyspan starts no thread and no task of its own: a push calls the adapters in the pushing thread, and an adapter decides how to offload slow work.

[[src/anyspan/anyspan/_core.py#Span#push]] hands the span itself, without a copy, to the current sink. The default sink is [[src/anyspan/anyspan/_core.py#_RegistrySink]], which keeps one counter per open span, the number of events adapters have seen, and turns pushes into `on_span_start`, `on_span_event`, and `on_span_end` calls before the push returns. Adapter callbacks are plain `def`, must not block, and may run concurrently when several threads push; `async def` callbacks are rejected by [[src/anyspan/anyspan/_core.py#register]]. A sink routed with [[src/anyspan/anyspan/_core.py#use_sink]] replaces the registry for that context. [[src/anyspan/anyspan/_core.py#DictSink]] copies what it keeps, because the owner goes on mutating the span.

Adapters come in three kinds, as base classes, and [[src/anyspan/anyspan/_core.py#register]] treats each differently. [[src/anyspan/anyspan/_core.py#InlineAdapter]] is called inline as above; any object with the three callbacks is treated the same way. [[src/anyspan/anyspan/_delivery.py#BlockingAdapter]] has `def` callbacks that may block and gets a thread of its own. [[src/anyspan/anyspan/_delivery.py#NonBlockingAdapter]] has `async def` callbacks, made by a task of the event loop it was entered on with `async with`.

For the last two, the registry holds a quick front, [[src/anyspan/anyspan/_delivery.py#_Front]], instead of the adapter. The front copies the span at start and at end, queues those copies and the events, and the adapter gets its callbacks in order, one at a time, so it never sees a span the pushing code is still changing. The delivery logic is written once as coroutines. [[src/anyspan/anyspan/_delivery.py#_TaskFront]] awaits them in a task, woken from other threads through an AnyIO blocking portal, so it works on asyncio and Trio. [[src/anyspan/anyspan/_delivery.py#ThreadedAdapter]] runs them to completion on its thread with [[src/anyspan/anyspan/_delivery.py#_run_now]], since a blocking adapter never makes them wait, and runs each span's callbacks in their own `contextvars.Context`, copied from the parent span's, because unrelated traces interleave on that thread. [[src/anyspan/anyspan/_delivery.py#threaded]] wraps an adapter the caller cannot subclass.

Memory in a front is bounded by admission at span start. It allows [[src/anyspan/anyspan/_delivery.py#QUEUE_LIMIT]] spans in progress, from start until the adapter has received the end; at the limit a new span is ignored by that adapter only. An admitted span's end is never dropped, so the adapter can always clean up. Starts and events are dropped oldest first beyond the same limit, which loses nothing: the copy made at the end holds the whole span and the adapter then receives what it missed, in order. A forked child drops the parent's queue and starts its own thread, and [[src/anyspan/anyspan/ids.py]] gives the child a fresh ID generator.

[[src/anyspan/anyspan/_core.py#flush]] calls `flush(timeout)` on each registered adapter that defines it, which matters only for adapters that buffer. [[src/anyspan/anyspan/_delivery.py#ThreadedAdapter#flush]] drains its queue and then flushes its target; interpreter exit flushes each thread with [[src/anyspan/anyspan/_delivery.py#EXIT_FLUSH_TIMEOUT]]. [[src/anyspan/anyspan/_delivery.py#_TaskFront#flush]] can wait only from a thread other than its event loop's.

## Span data and adapters

Spans are Pydantic models that serialize to JSON for cross-process handoff, and optional adapters map them to console output or OpenTelemetry.

[[src/anyspan/anyspan/data.py#SpanRecord]] carries typed payloads registered via [[src/anyspan/anyspan/data.py#register_span_data]] or fallback [[src/anyspan/anyspan/data.py#CustomSpanData]]. [[src/anyspan/anyspan/utils/console.py#ConsoleAdapter]] renders live span starts, events, and trace trees.

[[src/anyspan/anyspan/otel.py#OtelAdapter]] requires the optional `otel` extra. It is an inline adapter: it starts the OTel span in `on_span_start` with IDs derived from anyspan IDs, makes it the current OTel span while the anyspan span is current so raw OTel spans nest in both directions, and ends it at span end. It does no I/O itself; export belongs to the provider's span processor, which should be the batching one.

## Testing

Unit tests run under `poe test anyspan` while executable examples are opted out of default test runs and selected by `poe test-examples anyspan`.

The unit suite lives in [[src/anyspan/tests]]. [[src/anyspan/tests/test_inline.py]] covers inline delivery of the span itself, `with` in concurrent asyncio and Trio tasks, decorating `async def`, and the aggregate `flush`. [[src/anyspan/tests/test_adapter_kinds.py]] covers the thread that `register` gives a `BlockingAdapter` and the task of a `NonBlockingAdapter` on asyncio and Trio, including spans that end in other threads and draining on exit. [[src/anyspan/tests/test_threaded.py]] covers the thread front: order and copies on another thread, slow and failing targets, the limit, events dropped and redelivered at the end, the absence of leftover span state after overflow, per-trace contexts, `close`, and fork. The offline example scripts in [[src/anyspan/examples]] are exercised by [[src/anyspan/tests/test_examples.py]], marked `examples` so `poe test` skips them.
