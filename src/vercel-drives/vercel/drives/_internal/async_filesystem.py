"""Asynchronous Drive filesystem facade."""

from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any, Self

import anyio

from vercel._internal.core.byte_stream import AsyncByteSource, AsyncByteStreamRuntime
from vercel.drives._internal.filesystem import (
    DriveFsCapabilities,
    DriveFsExport,
    DriveFsFlushResult,
    DriveFsStat,
    FilesystemCore,
    RemotePath,
    StreamCore,
)


class DriveReadStream:
    """A lazy, sequential byte stream. Use as an async context manager."""

    def __init__(self, core: StreamCore) -> None:
        self._core = core
        self._guard = anyio.ResourceGuard("reading from")

    @property
    def closed(self) -> bool:
        return self._core.closed

    async def __aenter__(self) -> Self:
        await self._core.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        with anyio.CancelScope(shield=True):
            await self.aclose()

    async def read(self, size: int = -1) -> bytes:
        with self._guard:
            try:
                return await self._core.read(size)
            except BaseException:
                with anyio.CancelScope(shield=True):
                    await self._core.close()
                raise

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> bytes:
        data = await self.read(65536)
        if not data:
            raise StopAsyncIteration
        return data

    async def aclose(self) -> None:
        await self._core.close()


class DriveFilesystem:
    """Perform filesystem operations on a Drive's head or a snapshot ref."""

    def __init__(self, core: FilesystemCore) -> None:
        self._core = core

    async def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        """Return the filesystem capabilities for a ref."""
        return await self._core.capabilities(ref=ref)

    async def stat(self, path: RemotePath, *, ref: str | None = None) -> DriveFsStat:
        """Describe a path without following symlinks."""
        return await self._core.stat(path, ref=ref)

    async def listdir(
        self,
        path: RemotePath = "/",
        *,
        recursive: bool = False,
        page_size: int | None = None,
        ref: str | None = None,
    ) -> list[DriveFsStat]:
        """Return every entry, following all pagination cursors."""
        return await self._core.listdir(path, recursive=recursive, page_size=page_size, ref=ref)

    async def read_bytes(self, path: RemotePath, *, ref: str | None = None) -> bytes:
        """Read an entire file."""
        return await self._core.read_bytes(path, ref=ref)

    async def read_text(
        self,
        path: RemotePath,
        *,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        """Read and decode an entire file."""
        return (await self._core.read_bytes(path, ref=ref)).decode(encoding, errors)

    async def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> int:
        """Replace a file and return the number of bytes written."""
        await self._core.write_bytes(path, data, mode=mode, if_revision=if_revision)
        return len(data)

    async def write_text(
        self,
        path: RemotePath,
        data: str,
        *,
        encoding: str = "utf-8",
        errors: str = "strict",
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> int:
        """Encode and replace a file; return the number of characters written."""
        if not isinstance(data, str):
            raise TypeError("data must be str")
        await self._core.write_bytes(
            path, data.encode(encoding, errors), mode=mode, if_revision=if_revision
        )
        return len(data)

    async def mkdir(
        self,
        path: RemotePath,
        *,
        recursive: bool = False,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        """Create a directory, optionally creating parents."""
        await self._core.mkdir(path, recursive=recursive, mode=mode, if_revision=if_revision)

    async def remove(
        self, path: RemotePath, *, recursive: bool = False, if_revision: str | None = None
    ) -> None:
        """Remove a file or directory without following symlinks."""
        await self._core.remove(path, recursive=recursive, if_revision=if_revision)

    async def rename(
        self, old_path: RemotePath, new_path: RemotePath, *, if_revision: str | None = None
    ) -> None:
        """Rename a Drive path."""
        await self._core.rename(old_path, new_path, if_revision=if_revision)

    async def batch(
        self,
        ops: Sequence[Mapping[str, Any]],
        *,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> DriveFsFlushResult | None:
        """Apply up to 50 operations in order; a batch is not atomic."""
        return await self._core.batch(ops, flush=flush, if_revision=if_revision)

    async def flush(self) -> DriveFsFlushResult:
        """Commit pending changes and return the resulting revision."""
        return await self._core.flush()

    def open_read(
        self,
        path: RemotePath,
        *,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> DriveReadStream:
        """Create a lazy byte stream; end is inclusive."""
        return DriveReadStream(self._core.open_read(path, ref=ref, start=start, end=end))

    async def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[DriveReadStream]:
        """Create a tar stream and return the ID of its new snapshot."""
        stream, snapshot = await self._core.export(path=path, since=since)
        return DriveFsExport(stream=DriveReadStream(stream), snapshot_id=snapshot)

    async def import_archive(
        self, content: AsyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        """Import a tar archive and flush it; failures may leave partial changes."""
        stream = (
            bytes(content)
            if isinstance(content, (bytes, bytearray, memoryview))
            else AsyncByteStreamRuntime.reader(content)
        )
        return await self._core.import_archive(stream, path=path, if_revision=if_revision)
