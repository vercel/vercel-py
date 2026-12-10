"""Shows: Two ways to keep a slow backend out of the code that opens spans.
Code: async and blocking
Run: uv run --frozen python examples/13_slow_backends.py
"""

import asyncio
import threading
import time
import anyspan


class BlockingBackend:
    """Sends each finished span with a blocking call."""

    def on_span_start(self, span):
        pass

    def on_span_event(self, span, event):
        pass

    def on_span_end(self, span):
        time.sleep(0.05)  # stands in for a blocking request
        print(f"blocking backend got {span.name!r} on {where()}")


class AsyncBackend:
    """Sends each finished span from a worker task of the event loop."""

    def __init__(self):
        self.loop = asyncio.get_running_loop()
        self.queue = asyncio.Queue()
        self.worker = asyncio.create_task(self.send())

    def on_span_start(self, span):
        pass

    def on_span_event(self, span, event):
        pass

    def on_span_end(self, span):
        # Only queue. A span can end in any thread, so cross to the loop
        # with call_soon_threadsafe, and pass a copy of the span as data.
        record = span.model_dump(mode="json")
        self.loop.call_soon_threadsafe(self.queue.put_nowait, record)

    async def send(self):
        while (record := await self.queue.get()) is not None:
            await asyncio.sleep(0.05)  # stands in for an async request
            print(f"async backend got {record['name']!r} on {where()}")

    async def aclose(self):
        self.loop.call_soon_threadsafe(self.queue.put_nowait, None)
        await self.worker


def where():
    return threading.current_thread().name


async def main():
    blocking = anyspan.threaded(BlockingBackend())
    asynchronous = AsyncBackend()
    anyspan.register(blocking)
    anyspan.register(asynchronous)
    try:
        started = time.perf_counter()
        with anyspan.span("request"):
            with anyspan.span("query"):
                pass
        elapsed = time.perf_counter() - started
        print(f"both spans closed in {elapsed * 1000:.0f} ms on {where()}")
        assert elapsed < 0.05
    finally:
        anyspan.unregister(blocking)
        anyspan.unregister(asynchronous)
        # Deliver what is queued: off the loop for the thread, awaited
        # for the task.
        await asyncio.to_thread(blocking.close)
        await asynchronous.aclose()


if __name__ == "__main__":
    asyncio.run(main())
