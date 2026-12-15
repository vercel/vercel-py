# Examples

Run these commands from the repository root. Braintrust uses a marked logger stand-in; Temporal uses a real local test server and history replay.

| File | Code | What it shows | Command |
|---|---|---|---|
| [01_async_basics.py](01_async_basics.py) | Async | Nested work, events, attributes, and a caught error | `uv run --frozen python examples/01_async_basics.py` |
| [02_blocking_basics.py](02_blocking_basics.py) | Blocking | The same work and the same API without an event loop | `uv run --frozen python examples/02_blocking_basics.py` |
| [03_typed_span_data.py](03_typed_span_data.py) | Async | Typed payload registration, storage, and adapter selection | `uv run --frozen python examples/03_typed_span_data.py` |
| [04_braintrust_adapter.py](04_braintrust_adapter.py) | Both | One generator adapter around vendor spans | `uv run --frozen --with braintrust python examples/04_braintrust_adapter.py` |
| [05_class_adapter_jsonl.py](05_class_adapter_jsonl.py) | Blocking | Three-callback JSONL adapter and exporter failure isolation | `uv run --frozen python examples/05_class_adapter_jsonl.py` |
| [06_otel.py](06_otel.py) | Both | In-memory OTel export with matching parent IDs | `uv run --frozen python examples/06_otel.py` |
| [07_live_updates_sse.py](07_live_updates_sse.py) | Async | Request-local snapshot delivery over SSE | `uv run --frozen --with fastapi --with httpx python examples/07_live_updates_sse.py` |
| [08_fastapi_request_spans.py](08_fastapi_request_spans.py) | Async | Request middleware and inherited trace attributes | `uv run --frozen --with fastapi --with httpx python examples/08_fastapi_request_spans.py` |
| [09_temporal_workflow.py](09_temporal_workflow.py) | Async | Deterministic collection, activity export, and replay suppression | `uv run --frozen --with temporalio python examples/09_temporal_workflow.py` |
| [10_queue_trace_handoff.py](10_queue_trace_handoff.py) | Both | JSON span handoff to a separate worker process | `uv run --frozen python examples/10_queue_trace_handoff.py` |
| [11_blocking_thread_pool.py](11_blocking_thread_pool.py) | Blocking | Explicit parent spans for thread-pool work | `uv run --frozen python examples/11_blocking_thread_pool.py` |
| [12_testing_spans.py](12_testing_spans.py) | Async | Deterministic records and disabled telemetry checks | `uv run --frozen python examples/12_testing_spans.py` |
| [13_slow_backends.py](13_slow_backends.py) | Blocking | Offloading a blocking backend to a background thread | `uv run --frozen python examples/13_slow_backends.py` |
| [14_async_adapter.py](14_async_adapter.py) | Async | Handing finished spans to an asyncio worker task | `uv run --frozen python examples/14_async_adapter.py` |

The JSONL example intentionally logs an exporter failure and continues. Replay suppression does not deduplicate activity retries or explicitly repeated exports. The SSE test client buffers the response; it does not prove incremental delivery over a network.
