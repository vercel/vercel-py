"""Sync Drive file handle wrappers, using the non-suspending sync transport."""

from collections.abc import Callable, Iterable
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Any, Generic, Self, TypeVar, cast

from vercel._internal.core.http import StreamingRequest
from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.drive_file_handles import (
    ReaderCore,
    WriterCallback,
    WriterCore,
    validate_options,
)
from vercel.drives._internal.fs_api import DriveFilesystemAPI


class _SyncWriteOwner(WriterCore):
    _context: AbstractAsyncContextManager[StreamingRequest] | None = None
    _request: StreamingRequest | None = None

    async def enter(self) -> None:
        self._enter()
        try:
            self._register()
            self._context = await self._api.open_write_stream(params=self._params)
            self._request = await self._context.__aenter__()
        except BaseException:
            self._context = None
            self.closed = True
            self._unregister()
            raise

    async def write(self, data: bytes | str) -> int:
        self._check()
        try:
            assert self._request is not None
            return await self._write(self._request, data)
        except BaseException:
            try:
                await self.abort()
            except BaseException:
                pass
            raise

    async def flush(self) -> None:
        self._check()

    async def close(self) -> None:
        if self.closed:
            return
        self._check()
        try:
            assert self._request is not None
            await self._finish(self._request)
        except BaseException:
            try:
                await self.abort()
            except BaseException:
                pass
            raise
        else:
            self.closed = True
            await self._release(abort=False)

    async def _release(self, *, abort: bool) -> None:
        try:
            if abort and self._request is not None:
                await self._request.abort()
        finally:
            try:
                if self._context is not None:
                    await self._context.__aexit__(None, None, None)
            finally:
                self._context = None
                self._request = None
                self._unregister()

    async def abort(self) -> None:
        if self.closed:
            return
        self.closed = True
        await self._release(abort=True)


class _SyncDriveFile:
    _core: ReaderCore | _SyncWriteOwner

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

    def __enter__(self) -> Self:
        iter_coroutine(self._core.enter())
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            try:
                if isinstance(self._core, _SyncWriteOwner):
                    iter_coroutine(self._core.abort())
                else:
                    iter_coroutine(self._core.close())
            except BaseException:
                pass
        else:
            iter_coroutine(self._core.close())

    def close(self) -> None:
        iter_coroutine(self._core.close())


_Data = TypeVar("_Data", bytes, str)


class SyncDriveReader(_SyncDriveFile, Generic[_Data]):
    """A sequential Drive file handle for reading. Not thread-safe."""

    _core: ReaderCore

    def __init__(self, core: ReaderCore) -> None:
        self._core = core

    def read(self, size: int = -1) -> _Data:
        return cast(_Data, iter_coroutine(self._core.read(size)))

    def readline(self, size: int = -1) -> _Data:
        return cast(_Data, iter_coroutine(self._core.readline(size)))

    def readinto(self, buffer: object) -> int:
        return iter_coroutine(self._core.readinto(buffer))

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> _Data:
        line = self.readline()
        if not line:
            raise StopIteration
        return line


class SyncDriveWriter(_SyncDriveFile, Generic[_Data]):
    """A sequential Drive file handle for writing. Not thread-safe."""

    _core: _SyncWriteOwner

    def __init__(self, core: _SyncWriteOwner) -> None:
        self._core = core

    def write(self, data: _Data) -> int:
        return iter_coroutine(self._core.write(data))

    def writelines(self, lines: Iterable[_Data]) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        iter_coroutine(self._core.flush())

    def abort(self) -> None:
        iter_coroutine(self._core.abort())


def open_sync_file(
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
) -> SyncDriveReader[Any] | SyncDriveWriter[Any]:
    path, mode, encoding, errors = validate_options(
        path, mode, encoding, errors, newline, size, permissions
    )
    if mode.startswith("r"):
        return SyncDriveReader(ReaderCore(api, path, mode, encoding, errors, newline, ref))
    return SyncDriveWriter(
        _SyncWriteOwner(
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
        )
    )
