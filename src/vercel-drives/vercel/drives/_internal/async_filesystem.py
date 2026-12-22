"""Asynchronous Drive filesystem facade."""

from types import TracebackType
from typing import Any, Literal, Self, overload

import anyio

from vercel._internal.core.byte_stream import AsyncByteSource, AsyncByteStreamRuntime
from vercel.drives._internal.async_batch import DriveBatch
from vercel.drives._internal.async_drive_file import (
    AsyncDriveReader,
    AsyncDriveWriter,
    open_async_file,
)
from vercel.drives._internal.byte_stream import AsyncSource, async_chunks
from vercel.drives._internal.filesystem import (
    DriveFsCapabilities,
    DriveFsExport,
    DriveFsFlushResult,
    DriveFsStat,
    FilesystemCore,
    StreamCore,
)
from vercel.drives._internal.scope import DriveDirectoryEntry, RemotePath


class DriveReadStream:
    """A lazy, sequential byte stream. Use as an async context manager.

    Not thread-safe; use a separate handle per thread.
    """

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
    """Scope exit requests a flush for confirmed writes, even on ordinary exceptions.

    A handle is not thread-safe. Create one handle per thread with ``drive.fs()``
    rather than sharing a handle across threads.
    """

    def __init__(self, core: FilesystemCore) -> None:
        self._core = core

    @property
    def last_flush(self) -> DriveFsFlushResult | None:
        """The most recent flush result, or None if this handle has not flushed."""
        return self._core.last_flush

    async def __aenter__(self) -> Self:
        self._core.enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._core.exit(exc, checkpoint=anyio.lowlevel.checkpoint)

    async def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        return await self._core.capabilities(ref=ref)

    async def stat(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> DriveFsStat:
        """Describe the entry itself without following symlinks."""
        return await self._core.stat(path, cwd=cwd, ref=ref)

    async def listdir(
        self,
        path: RemotePath = ".",
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        page_size: int | None = None,
        ref: str | None = None,
    ) -> list[DriveDirectoryEntry]:
        """Return entries relative to the listed directory."""
        return await self._core.listdir(
            path, cwd=cwd, recursive=recursive, page_size=page_size, ref=ref
        )

    async def read_bytes(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> bytes:
        return await self._core.read_bytes(path, cwd=cwd, ref=ref)

    async def read_text(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        return await self._core.read_text(path, cwd=cwd, encoding=encoding, errors=errors, ref=ref)

    async def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        cwd: RemotePath | None = None,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        await self._core.write_bytes(path, data, cwd=cwd, mode=mode, if_revision=if_revision)

    async def write_byte_stream(
        self,
        path: RemotePath,
        source: AsyncSource,
        *,
        cwd: RemotePath | None = None,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        """Upload a caller-owned byte reader or async iterable with backpressure."""
        await self._core.write_byte_stream(
            path, async_chunks(source), cwd=cwd, mode=mode, if_revision=if_revision
        )

    async def write_text(
        self,
        path: RemotePath,
        text: str,
        *,
        cwd: RemotePath | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        await self._core.write_text(
            path,
            text,
            cwd=cwd,
            encoding=encoding,
            errors=errors,
            mode=mode,
            if_revision=if_revision,
        )

    async def mkdir(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        recursive: bool = True,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        await self._core.mkdir(
            path, cwd=cwd, recursive=recursive, mode=mode, if_revision=if_revision
        )

    async def remove(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        if_revision: str | None = None,
    ) -> None:
        await self._core.remove(path, cwd=cwd, recursive=recursive, if_revision=if_revision)

    async def rename(
        self,
        source: RemotePath,
        destination: RemotePath,
        *,
        cwd: RemotePath | None = None,
        if_revision: str | None = None,
    ) -> None:
        await self._core.rename(source, destination, cwd=cwd, if_revision=if_revision)

    def batch(
        self, *, cwd: RemotePath | None = None, flush: bool = False, if_revision: str | None = None
    ) -> DriveBatch:
        """Stage ordered changes, submitted on successful batch exit.

        `if_revision` checks the Drive revision at batch start. With `flush`,
        the server flushes after the last operation and `batch.last_flush` holds
        its result. A batch is not atomic and a failure may leave changes.
        """
        return self._core.batch(DriveBatch, cwd=cwd, flush=flush, if_revision=if_revision)

    async def flush(self) -> DriveFsFlushResult:
        """Flush all pending Drive writes, including writes by other callers."""
        return await self._core.flush()

    @overload
    def open(
        self,
        path: RemotePath,
        mode: Literal["r"] = "r",
        *,
        cwd: RemotePath | None = None,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        size: int | None = None,
        permissions: int | None = None,
        ref: str | None = None,
        if_revision: str | None = None,
    ) -> AsyncDriveReader[str]: ...

    @overload
    def open(
        self,
        path: RemotePath,
        mode: Literal["rb"],
        *,
        cwd: RemotePath | None = None,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        size: int | None = None,
        permissions: int | None = None,
        ref: str | None = None,
        if_revision: str | None = None,
    ) -> AsyncDriveReader[bytes]: ...

    @overload
    def open(
        self,
        path: RemotePath,
        mode: Literal["w"],
        *,
        cwd: RemotePath | None = None,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        size: int | None = None,
        permissions: int | None = None,
        ref: str | None = None,
        if_revision: str | None = None,
    ) -> AsyncDriveWriter[str]: ...

    @overload
    def open(
        self,
        path: RemotePath,
        mode: Literal["wb"],
        *,
        cwd: RemotePath | None = None,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        size: int | None = None,
        permissions: int | None = None,
        ref: str | None = None,
        if_revision: str | None = None,
    ) -> AsyncDriveWriter[bytes]: ...

    def open(
        self,
        path: RemotePath,
        mode: str = "r",
        *,
        cwd: RemotePath | None = None,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        size: int | None = None,
        permissions: int | None = None,
        ref: str | None = None,
        if_revision: str | None = None,
    ) -> AsyncDriveReader[Any] | AsyncDriveWriter[Any]:
        """Open a sequential file; writes stage locally until successful close."""
        return open_async_file(
            self._core.api,
            self._core.file_path(path, mode, cwd=cwd, ref=ref, if_revision=if_revision),
            mode,
            encoding=encoding,
            errors=errors,
            newline=newline,
            size=size,
            permissions=permissions,
            ref=ref,
            if_revision=if_revision,
            on_write_attempt=self._core.writer_attempted,
            on_open=self._core.writer_opened,
            on_close=self._core.writer_closed,
        )

    def read_byte_stream(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> DriveReadStream:
        """Return a lazy byte stream over part or all of a file.

        ``path`` is resolved relative to ``cwd`` when given. ``start`` and
        ``end`` are non-negative byte offsets and ``end`` is inclusive, matching
        HTTP Range and the TypeScript SDK. Omit either bound to read from the
        start or through the end of the file. Use ``ref`` to read a snapshot.
        """
        return DriveReadStream(
            self._core.read_byte_stream(path, cwd=cwd, ref=ref, start=start, end=end)
        )

    async def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[DriveReadStream]:
        return await self._core.export(DriveReadStream, path=path, since=since)

    async def import_archive(
        self, content: AsyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        return await self._core.import_archive(
            content, reader=AsyncByteStreamRuntime.reader, path=path, if_revision=if_revision
        )
