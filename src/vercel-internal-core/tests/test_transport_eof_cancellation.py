"""Native cancellation while a streaming response closes at EOF must reach the caller."""

import asyncio

import httpx2 as httpx

from vercel._internal.core.http import AsyncTransport


class _SlowClosingChunks(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.closing = asyncio.Event()
        self.release = asyncio.Event()

    async def __aiter__(self):  # type: ignore[no-untyped-def]
        for chunk in self.chunks:
            yield chunk

    async def aclose(self) -> None:
        self.closing.set()
        await self.release.wait()


def _transport(body: httpx.AsyncByteStream) -> AsyncTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=body)

    return AsyncTransport(httpx.AsyncClient(transport=httpx.MockTransport(handler)))


async def _cancel_during_close(task: asyncio.Task[None], body: _SlowClosingChunks) -> None:
    await asyncio.wait_for(body.closing.wait(), 5)
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    body.release.set()
    await asyncio.wait({task}, timeout=5)


def test_cancel_during_eof_close_is_not_replaced_by_final_line() -> None:
    received: list[str] = []

    async def main() -> None:
        body = _SlowClosingChunks([b"first\nlast"])
        stream = await _transport(body).open_response_stream("GET", "https://example.com/logs")

        async def consume() -> None:
            async for line in stream.aiter_lines():
                received.append(line)

        await _cancel_during_close(asyncio.create_task(consume()), body)

    asyncio.run(main())
    assert received == ["first"]


def test_cancel_during_eof_close_is_not_replaced_by_final_chunk() -> None:
    received: list[bytes] = []

    async def main() -> None:
        body = _SlowClosingChunks([b"abcdef"])
        stream = await _transport(body).open_response_stream(
            "GET", "https://example.com/blob", chunk_size=4
        )

        async def consume() -> None:
            async for chunk in stream:
                received.append(chunk)

        await _cancel_during_close(asyncio.create_task(consume()), body)

    asyncio.run(main())
    assert received == [b"abcd"]


def test_timeout_during_eof_close_is_not_lost() -> None:
    outcome: list[object] = []

    async def main() -> None:
        body = _SlowClosingChunks([b"only line"])
        stream = await _transport(body).open_response_stream("GET", "https://example.com/logs")
        lines = stream.aiter_lines()
        asyncio.get_running_loop().call_later(0.2, body.release.set)
        try:
            async with asyncio.timeout(0.05):
                outcome.append(await anext(lines))
        except TimeoutError:
            outcome.append("timeout")

    asyncio.run(main())
    assert outcome == ["timeout"]
