"""Shows: Generator adapters wrap Braintrust spans in both worlds.
World: async and blocking
Run: uv run --frozen --with braintrust python examples/04_braintrust_adapter.py
"""

import asyncio
import braintrust
import anyspan as aio
from anyspan import sync


async def main(logger: braintrust.Logger):
    @aio.adapter
    async def asynchronous(span):
        with logger.start_span(
            name=span.name, span_id=span.id, root_span_id=span.trace_id
        ) as remote:
            while (event := (yield)) is not None:
                remote.log(metadata={"event": event.model_dump(mode="json")})
            remote.log(
                output=span.model_dump(mode="json")["data"],
                error=span.error.message if span.error else None,
            )

    @sync.adapter
    def blocking(span):
        with logger.start_span(
            name=span.name, span_id=span.id, root_span_id=span.trace_id
        ) as remote:
            while (event := (yield)) is not None:
                remote.log(metadata={"event": event.model_dump(mode="json")})
            remote.log(
                output=span.model_dump(mode="json")["data"],
                error=span.error.message if span.error else None,
            )

    aio.register(asynchronous)
    sync.register(blocking)
    try:
        async with aio.span("async search") as span:
            span.add_event("results", count=3)
            span.set_attrs(answer="Paris")
        with sync.span("blocking search") as span:
            span.add_event("results", count=3)
            span.set_attrs(answer="Paris")
    finally:
        aio.unregister(asynchronous)
        sync.unregister(blocking)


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
