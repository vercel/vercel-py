"""Shows: The OTel adapter preserves parent IDs with a real in-memory exporter.
Code: async and blocking
Run: uv run --frozen python examples/06_otel.py
"""

import asyncio
import anyspan
from anyspan import otel
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)


def work(label):
    with anyspan.span(f"{label} parent"):
        with anyspan.span(f"{label} child") as child:
            child.add_event("ready")


async def main():
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.get_empty())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    adapter = otel.OtelAdapter(tracer_provider=provider)
    anyspan.register(adapter)
    try:
        work("async")
        await asyncio.to_thread(work, "blocking")
        # The adapter exports on anyspan's delivery thread: wait for it.
        await asyncio.to_thread(adapter.flush)
        spans = {span.name: span for span in exporter.get_finished_spans()}
        for label in ("async", "blocking"):
            parent, child = spans[f"{label} parent"], spans[f"{label} child"]
            assert child.parent.span_id == parent.context.span_id
            assert child.context.trace_id == parent.context.trace_id
            print(f"{label}: trace={parent.context.trace_id:032x}")
            print(
                f"parent={parent.context.span_id:016x}, child.parent={child.parent.span_id:016x}"
            )
            print("events:", [event.name for event in child.events])
    finally:
        anyspan.unregister(adapter)
        provider.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
