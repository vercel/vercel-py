"""Shows: One generator adapter wraps Braintrust spans for async and blocking code.
Code: async and blocking
Run: uv run --frozen --with braintrust python examples/04_braintrust_adapter.py
"""

import asyncio
import braintrust
import anyspan


def search(label):
    with anyspan.span(f"{label} search") as span:
        span.add_event("results", count=3)
        span.set_attrs(answer="Paris")


async def main(logger: braintrust.Logger):
    @anyspan.adapter
    def to_braintrust(span):
        with logger.start_span(
            name=span.name, span_id=span.id, root_span_id=span.trace_id
        ) as remote:
            while (event := (yield)) is not None:
                remote.log(metadata={"event": event.model_dump(mode="json")})
            remote.log(
                output=span.model_dump(mode="json")["data"],
                error=span.error.message if span.error else None,
            )

    anyspan.register(to_braintrust)
    try:
        search("async")
        await asyncio.to_thread(search, "blocking")
    finally:
        # Waits for the adapter to receive both spans, off the event loop.
        await asyncio.to_thread(anyspan.unregister, to_braintrust)


# --- stand-in so the file runs without a Braintrust API key ---
class StandInSpan:
    def __init__(self, **kwargs):
        self.name = kwargs["name"]
        print("start_span", kwargs)

    def __enter__(self):
        return self

    def log(self, **event):
        print("log", self.name, event)

    def __exit__(self, *exc):
        print("end", self.name)


class StandInLogger:
    def start_span(self, **kwargs):
        return StandInSpan(**kwargs)


if __name__ == "__main__":
    print(
        "Stand-in logger; for production use braintrust.init_logger(project='demo')."
    )
    asyncio.run(main(StandInLogger()))
