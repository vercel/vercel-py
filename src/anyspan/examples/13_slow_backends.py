"""Shows: The three kinds of adapter, and which one keeps a slow backend out of your code.
Code: async and blocking
Run: uv run --frozen python examples/13_slow_backends.py
"""

import asyncio
import threading
import time
import anyspan


class Counter(anyspan.InlineAdapter):
    """Quick: called in the code that opens the span, before it goes on."""

    def __init__(self):
        self.ended = 0

    def on_span_end(self, span):
        self.ended += 1


class BlockingBackend(anyspan.BlockingAdapter):
    """Blocks: anyspan gives it a thread of its own."""

    def on_span_end(self, span):
        time.sleep(0.05)  # stands in for a blocking request
        print(f"blocking backend got {span.name!r} on {where()}")


class AsyncBackend(anyspan.NonBlockingAdapter):
    """Awaits: a task of the event loop calls it."""

    async def on_span_end(self, span):
        await asyncio.sleep(0.05)  # stands in for an async request
        print(f"async backend got {span.name!r} on {where()}")


def where():
    return threading.current_thread().name


async def main():
    counter, blocking = Counter(), BlockingBackend()
    async with AsyncBackend() as asynchronous:
        for adapter in (counter, blocking, asynchronous):
            anyspan.register(adapter)
        try:
            started = time.perf_counter()
            with anyspan.span("request"):
                with anyspan.span("query"):
                    pass
            elapsed = time.perf_counter() - started
            print(f"both spans closed in {elapsed * 1000:.0f} ms on {where()}")
            assert elapsed < 0.05
            print(f"inline adapter has counted {counter.ended} spans already")
            # Wait for the two slow backends, off the event loop.
            await asyncio.to_thread(anyspan.flush)
        finally:
            for adapter in (counter, blocking, asynchronous):
                anyspan.unregister(adapter)


if __name__ == "__main__":
    asyncio.run(main())
