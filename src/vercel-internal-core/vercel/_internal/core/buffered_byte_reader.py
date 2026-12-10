from collections import deque
from collections.abc import Awaitable, Callable, Iterator
from typing import Protocol, TypeAlias, cast

import anyio

from vercel._internal.core.polyfills import Buffer


class _ByteSource(Protocol):
    async def __anext__(self) -> bytes: ...

    async def aclose(self) -> None: ...


CloseByteSource: TypeAlias = Callable[[_ByteSource], Awaitable[None]]


async def close_byte_source_inline(source: _ByteSource) -> None:
    await source.aclose()


async def close_byte_source_shielded(source: _ByteSource) -> None:
    with anyio.CancelScope(shield=True):
        await source.aclose()


def validate_read_size(size: int) -> None:
    if not isinstance(size, int):
        raise TypeError("size must be an integer")
    if size < -1:
        raise ValueError("size must be -1 or non-negative")


class BufferedByteReader:
    """Take sole ownership of an open source; calls must not overlap.

    Exhaustion or a failed pull closes the source, leaving queued bytes readable.
    Explicit close also discards unread bytes. Sync callers must supply a source
    and close capability that don't suspend or require an async runtime.
    """

    def __init__(self, source: _ByteSource, *, close_source: CloseByteSource) -> None:
        self._source: _ByteSource | None = source
        self._close_source = close_source
        self._chunks: deque[bytes] = deque()
        self._head = 0
        self._available = 0

    async def read(self, size: int = -1) -> bytes:
        validate_read_size(size)
        return b"".join(self._take(await self._fill(size)))

    async def readline(self, size: int = -1) -> bytes:
        validate_read_size(size)
        if size == 0:
            return b""

        scanned = 0

        def scan(chunk: bytes, start: int) -> bool:
            nonlocal scanned
            end = len(chunk) if size < 0 else min(len(chunk), start + size - scanned)
            newline = chunk.find(b"\n", start, end)
            scanned += (newline + 1 if newline >= 0 else end) - start
            return newline >= 0 or scanned == size

        start = self._head
        for chunk in self._chunks:
            if scan(chunk, start):
                return b"".join(self._take(scanned))
            start = 0
        while (new_chunk := await self._pull()) is not None:
            if scan(new_chunk, 0):
                break
        return b"".join(self._take(scanned))

    async def readinto(self, buffer: object, /) -> int:
        with memoryview(cast(Buffer, buffer)) as view:
            if view.readonly:
                raise TypeError("readinto() argument must be read-write bytes-like object")
            with view.cast("B") as target:
                count = await self._fill(target.nbytes)
                offset = 0
                for chunk in self._take(count):
                    end = offset + len(chunk)
                    target[offset:end] = chunk
                    offset = end
                return count

    async def aclose(self) -> None:
        self._chunks.clear()
        self._head = 0
        self._available = 0
        await self._close()

    async def _fill(self, size: int) -> int:
        while size < 0 or self._available < size:
            if await self._pull() is None:
                break
        return self._available if size < 0 else min(size, self._available)

    async def _pull(self) -> bytes | None:
        source = self._source
        if source is None:
            return None
        while True:
            try:
                chunk = await source.__anext__()
            except StopAsyncIteration:
                await self._close()
                return None
            except BaseException:
                try:
                    await self._close()
                except BaseException:
                    pass
                raise
            if chunk:
                self._chunks.append(chunk)
                self._available += len(chunk)
                return chunk

    async def _close(self) -> None:
        source, self._source = self._source, None
        if source is not None:
            await self._close_source(source)

    def _take(self, count: int) -> Iterator[bytes | memoryview]:
        while count:
            chunk = self._chunks[0]
            start = self._head
            length = min(len(chunk) - start, count)
            end = start + length
            if end == len(chunk):
                self._chunks.popleft()
                self._head = 0
            else:
                self._head = end
            self._available -= length
            count -= length
            yield chunk if length == len(chunk) else memoryview(chunk)[start:end]
