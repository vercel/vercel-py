"""Async Drive file handle wrappers."""

from collections.abc import Callable, Iterable
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Any, Generic, Self, TypeVar, cast

import anyio

from vercel._internal.core.byte_stream import AsyncByteStreamRuntime, StagingByteFile
from vercel.drives._internal.byte_stream import async_chunks
from vercel.drives._internal.drive_file_handles import (
    ReaderCore,
    WriterCallback,
    WriterCore,
    validate_options,
)
from vercel.drives._internal.fs_api import DriveFilesystemAPI


async def _cleanup(context: AbstractAsyncContextManager[StagingByteFile]) -> None:
    with anyio.CancelScope(shield=True):
        await context.__aexit__(None, None, None)


class _AsyncWriterCore(WriterCore):
    _close_scope: anyio.CancelScope | None = None
    _close_done: anyio.Event | None = None

    async def close(self) -> None:
        if self.closed:
            return
        if self._close_scope is not None:
            raise anyio.BusyResourceError("closing")
        scope = anyio.CancelScope()
        done = anyio.Event()
        self._close_scope, self._close_done = scope, done
        try:
            with scope:
                await super().close()
            if scope.cancel_called:
                raise anyio.BrokenResourceError
        finally:
            self._close_scope = None
            self._close_done = None
            done.set()

    async def abort(self) -> None:
        if self._close_scope is None:
            await super().abort()
        else:
            self._close_scope.cancel()
            assert self._close_done is not None
            with anyio.CancelScope(shield=True):
                await self._close_done.wait()


class _AsyncDriveFile:
    _core: ReaderCore | WriterCore

    @property
    def name(self) -> str:
        return self._core.name

    @property
    def mode(self) -> str:
        return self._core.mode

    @property
    def closed(self) -> bool:
        return self._core.closed

    def readable(self) -> bool:
        return self._core.readable()

    def writable(self) -> bool:
        return self._core.writable()

    def seekable(self) -> bool:
        return False

    async def __aenter__(self) -> Self:
        await self._core.enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            try:
                if isinstance(self._core, WriterCore):
                    await self._core.abort()
                else:
                    with anyio.CancelScope(shield=True):
                        await self._core.close()
            except BaseException:
                pass
        else:
            await self._core.close()

    async def aclose(self) -> None:
        await self._core.close()


_Data = TypeVar("_Data", bytes, str)


class AsyncDriveReader(_AsyncDriveFile, Generic[_Data]):
    """A sequential Drive file handle for reading. Not thread-safe."""

    _core: ReaderCore

    def __init__(self, core: ReaderCore) -> None:
        self._core = core
        self._guard = anyio.ResourceGuard("reading from")

    async def _close_after_error(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                await self._core.close()
            except BaseException:
                pass

    async def read(self, size: int = -1) -> _Data:
        with self._guard:
            try:
                return cast(_Data, await self._core.read(size))
            except BaseException:
                await self._close_after_error()
                raise

    async def readline(self, size: int = -1) -> _Data:
        with self._guard:
            try:
                return cast(_Data, await self._core.readline(size))
            except BaseException:
                await self._close_after_error()
                raise

    async def readinto(self, buffer: object) -> int:
        with self._guard:
            try:
                return await self._core.readinto(buffer)
            except BaseException:
                await self._close_after_error()
                raise

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> _Data:
        line = await self.readline()
        if not line:
            raise StopAsyncIteration
        return line


class AsyncDriveWriter(_AsyncDriveFile, Generic[_Data]):
    """A sequential Drive file handle for writing. Not thread-safe."""

    _core: WriterCore

    def __init__(self, core: WriterCore) -> None:
        self._core = core
        self._guard = anyio.ResourceGuard("writing to")

    async def write(self, data: _Data) -> int:
        with self._guard:
            return await self._core.write(data)

    async def writelines(self, lines: Iterable[_Data]) -> None:
        for line in lines:
            await self.write(line)

    async def flush(self) -> None:
        with self._guard:
            await self._core.flush()

    async def abort(self) -> None:
        await self._core.abort()


def open_async_file(
    api: DriveFilesystemAPI,
    path: str,
    mode: str = "r",
    *,
    encoding: str | None = None,
    errors: str | None = None,
    newline: str | None = None,
    size: int | None = None,
    permissions: int | None = None,
    if_revision: str | None = None,
    ref: str | None = None,
    on_write_attempt: Callable[[], None] = lambda: None,
    on_open: WriterCallback | None = None,
    on_close: WriterCallback | None = None,
) -> AsyncDriveReader[Any] | AsyncDriveWriter[Any]:
    path, mode, encoding, errors = validate_options(
        path, mode, encoding, errors, newline, size, permissions
    )
    if mode.startswith("r"):
        return AsyncDriveReader(ReaderCore(api, path, mode, encoding, errors, newline, ref))
    return AsyncDriveWriter(
        _AsyncWriterCore(
            api,
            path,
            mode,
            encoding,
            errors,
            newline,
            size,
            permissions,
            if_revision,
            on_write_attempt,
            on_open,
            on_close,
            AsyncByteStreamRuntime(),
            async_chunks,
            _cleanup,
        )
    )
