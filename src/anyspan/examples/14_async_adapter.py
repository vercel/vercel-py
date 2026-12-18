"""Shows: Handing finished spans from any thread to an asyncio worker task.
Code: async
Run: uv run --frozen python examples/14_async_adapter.py
"""

import asyncio
import logging
import threading
from collections.abc import Awaitable, Callable
from typing import Any, Self

import anyspan

logger = logging.getLogger(__name__)
SendFn = Callable[[dict[str, Any]], Awaitable[object]]


class AsyncAdapter(anyspan.InlineAdapter):
    def __init__(self, send: SendFn, limit: int = 10_000) -> None:
        self._send, self._limit, self.dropped = send, limit, 0
        self._loop = asyncio.get_running_loop()
        self._thread = threading.current_thread()
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._worker = self._loop.create_task(self._run(), name="span-sender")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def on_span_end(self, span: anyspan.Span, /) -> None:
        if not self._worker.done():
            record = span.model_dump(mode="json")
            self._loop.call_soon_threadsafe(self._put, record)

    def _put(self, record: dict[str, Any]) -> None:
        if self._queue.qsize() >= self._limit:
            self.dropped += 1
        else:
            self._queue.put_nowait(record)

    def flush(self, timeout: float | None = None) -> bool:
        if threading.current_thread() is self._thread:
            raise RuntimeError("call await asyncio.to_thread(anyspan.flush)")
        if self._worker.done():
            return False
        done = threading.Event()
        self._loop.call_soon_threadsafe(self._queue.put_nowait, done)
        return done.wait(timeout)

    async def _run(self) -> None:
        while (item := await self._queue.get()) is not None:
            if isinstance(item, threading.Event):
                item.set()
            else:
                try:
                    await self._send(item)
                except Exception:
                    logger.exception("async span export failed")

    async def aclose(self) -> None:
        self._loop.call_soon_threadsafe(self._queue.put_nowait, None)
        await self._worker


def blocking_work() -> None:
    with anyspan.span("in-thread"):
        pass


async def main() -> None:
    sent: list[tuple[str, str]] = []
    # The backend waits for this event, which is set after both spans close.
    # So the output shows that closing a span does not wait for the backend.
    backend_ready = asyncio.Event()

    async def send_to_backend(record: dict[str, Any]) -> None:
        await backend_ready.wait()  # simulates a slow async HTTP request
        task = asyncio.current_task()
        task_name = task.get_name() if task is not None else "?"
        sent.append((record["name"], task_name))
        print(f"async backend got {record['name']!r} in task {task_name}")

    async with AsyncAdapter(send_to_backend) as adapter:
        anyspan.register(adapter)
        try:
            with anyspan.span("on-loop"):
                await asyncio.sleep(0)
            await asyncio.to_thread(blocking_work)
            where = threading.current_thread().name
            print(
                f"both spans closed on {where} while backend was still waiting"
            )
            assert not sent
            backend_ready.set()
            assert await asyncio.to_thread(anyspan.flush, 5.0)
            assert [name for name, _ in sent] == ["on-loop", "in-thread"]
            assert all(task == "span-sender" for _, task in sent)
        finally:
            backend_ready.set()
            anyspan.unregister(adapter)


if __name__ == "__main__":
    asyncio.run(main())
