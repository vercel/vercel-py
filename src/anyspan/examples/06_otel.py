"""Shows: Both OTel adapters preserve parent IDs with a real in-memory exporter.
World: async and blocking
Run: uv run --frozen python examples/06_otel.py
"""

import asyncio
import anyspan as aio
from anyspan import otel, sync
from anyspan.sync import otel as blocking_otel
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)


async def main():
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.get_empty())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    asynchronous = otel.OtelAdapter(tracer_provider=provider)
    blocking = blocking_otel.OtelAdapter(tracer_provider=provider)
    aio.register(asynchronous)
    sync.register(blocking)
    try:
        async with aio.span("async parent"):
            async with aio.span("async child") as child:
                child.add_event("ready")
        with sync.span("blocking parent"):
            with sync.span("blocking child") as child:
                child.add_event("ready")
        spans = {span.name: span for span in exporter.get_finished_spans()}
        for world in ("async", "blocking"):
            parent, child = spans[f"{world} parent"], spans[f"{world} child"]
            assert child.parent.span_id == parent.context.span_id
            assert child.context.trace_id == parent.context.trace_id
            print(f"{world}: trace={parent.context.trace_id:032x}")
            print(
                f"parent={parent.context.span_id:016x}, child.parent={child.parent.span_id:016x}"
            )
            print("events:", [event.name for event in child.events])
    finally:
        aio.unregister(asynchronous)
        sync.unregister(blocking)
        provider.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
