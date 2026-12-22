"""Pull-based request body adapters; input sources remain caller-owned."""

from collections.abc import AsyncIterable, AsyncIterator, Iterable, Iterator
from typing import TypeAlias, cast

from vercel._internal.core.byte_stream import AsyncByteReader, SyncByteReader

CHUNK_SIZE = 64 * 1024
SyncSource: TypeAlias = SyncByteReader | Iterable[bytes]
AsyncSource: TypeAlias = AsyncByteReader | AsyncIterable[bytes]


def _chunk(value: object) -> bytes:
    if not isinstance(value, bytes):
        raise TypeError("byte stream must produce bytes")
    return value


# @lat: [[vercel-drives#Filesystem byte streams]]
def sync_chunks(source: SyncSource) -> Iterator[bytes]:
    if isinstance(source, (bytes, bytearray, memoryview, str)):
        raise TypeError("byte stream must be a reader or iterable of bytes")
    read = getattr(source, "read", None)
    if callable(read):
        while True:
            chunk = _chunk(read(CHUNK_SIZE))
            if not chunk:
                break
            yield chunk
    else:
        for value in cast(Iterable[bytes], source):
            chunk = _chunk(value)
            if chunk:
                yield chunk


async def async_chunks(source: AsyncSource) -> AsyncIterator[bytes]:
    if isinstance(source, (bytes, bytearray, memoryview, str)):
        raise TypeError("byte stream must be an async reader or async iterable of bytes")
    read = getattr(source, "read", None)
    if callable(read):
        while True:
            chunk = _chunk(await read(CHUNK_SIZE))
            if not chunk:
                break
            yield chunk
    else:
        async for value in cast(AsyncIterable[bytes], source):
            chunk = _chunk(value)
            if chunk:
                yield chunk
