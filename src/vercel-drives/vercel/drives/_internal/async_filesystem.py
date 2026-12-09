"""Asynchronous Drive filesystem facade."""

from collections.abc import Mapping, Sequence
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
from vercel.drives._internal.filesystem import (
    DriveFsCapabilities,
    DriveFsExport,
    DriveFsFlushResult,
    DriveFsStat,
    FilesystemCore,
    RemotePath,
    StreamCore,
)
from vercel.drives._internal.scope import (
    DriveDirectoryEntry,
    ScopeState,
    directory_entries,
    resolve_path,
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
    """Drive filesystem operations; enter to flush attempted writes on exit."""

    def __init__(self, core: FilesystemCore) -> None:
        self._core = core
        self._state = ScopeState(core)

    @property
    def last_flush(self) -> DriveFsFlushResult | None:
        """The most recent flush result, or None if this handle has not flushed."""
        return self._state.last_flush

    async def __aenter__(self) -> Self:
        self._state.enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        unclosed = self._state.begin_close()
        cleanup_error: BaseException | None = None
        cancelled_during_exit: BaseException | None = None
        try:
            try:
                await self._state.abort_writers()
            except BaseException as error:
                cleanup_error = error
            if self._state.has_inflight and cleanup_error is None:
                cleanup_error = RuntimeError(
                    "Drive filesystem scope exited with operations still in progress"
                )
            try:
                if exc is None and cleanup_error is None:
                    await self._state.flush_pending()
                else:
                    await self._shielded_flush()
            except anyio.get_cancelled_exc_class() as cancellation:
                cancelled_during_exit = cancellation
                try:
                    await self._shielded_flush()
                except BaseException as error:
                    cleanup_error = error
            except BaseException as error:
                if cleanup_error is not None:
                    error.__cause__ = cleanup_error
                cleanup_error = error
        finally:
            self._state.end_close()

        if cancelled_during_exit is not None:
            if cleanup_error is not None:
                raise cancelled_during_exit from cleanup_error
            raise cancelled_during_exit
        if exc is not None and cleanup_error is not None:
            raise exc.with_traceback(traceback) from cleanup_error
        if exc is None and unclosed:
            unclosed_error = RuntimeError(
                "Drive filesystem scope exited with an open writable file"
            )
            if cleanup_error is not None:
                raise unclosed_error from cleanup_error
            raise unclosed_error
        if cleanup_error is not None:
            raise cleanup_error

    async def _shielded_flush(self) -> None:
        # A cancellation or body error must not wait indefinitely for cleanup.
        with anyio.move_on_after(15, shield=True) as scope:
            await self._state.flush_pending()
        if scope.cancel_called:
            raise TimeoutError("Timed out while flushing the Drive filesystem scope")

    async def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        self._state.check()
        return await self._core.capabilities(ref=ref)

    async def stat(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> DriveFsStat:
        """Describe the entry itself without following symlinks."""
        self._state.check()
        return await self._core.stat(resolve_path(path, cwd), ref=ref)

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
        self._state.check()
        directory = resolve_path(path, cwd)
        entries = await self._core.listdir(
            directory, recursive=recursive, page_size=page_size, ref=ref
        )
        return directory_entries(directory, entries, self._core.response_error)

    async def read_bytes(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> bytes:
        self._state.check()
        return await self._core.read_bytes(resolve_path(path, cwd), ref=ref)

    async def read_text(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        return (await self.read_bytes(path, cwd=cwd, ref=ref)).decode(encoding, errors)

    async def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        cwd: RemotePath | None = None,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        target = resolve_path(path, cwd)
        self._state.attempted()
        try:
            await self._core.write_bytes(target, data, mode=mode, if_revision=if_revision)
        finally:
            self._state.completed()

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
        if not isinstance(text, str):
            raise TypeError("text must be str")
        await self.write_bytes(
            path, text.encode(encoding, errors), cwd=cwd, mode=mode, if_revision=if_revision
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
        target = resolve_path(path, cwd)
        self._state.attempted()
        try:
            await self._core.mkdir(target, recursive=recursive, mode=mode, if_revision=if_revision)
        finally:
            self._state.completed()

    async def remove(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        if_revision: str | None = None,
    ) -> None:
        target = resolve_path(path, cwd)
        self._state.attempted()
        try:
            await self._core.remove(target, recursive=recursive, if_revision=if_revision)
        finally:
            self._state.completed()

    async def rename(
        self,
        source: RemotePath,
        destination: RemotePath,
        *,
        cwd: RemotePath | None = None,
        if_revision: str | None = None,
    ) -> None:
        source_path = resolve_path(source, cwd)
        target = resolve_path(destination, cwd)
        self._state.attempted()
        try:
            await self._core.rename(source_path, target, if_revision=if_revision)
        finally:
            self._state.completed()

    async def _submit_batch(self, ops: Sequence[Mapping[str, Any]]) -> None:
        self._state.attempted()
        try:
            await self._core.batch(ops)
        finally:
            self._state.completed()

    def batch(self, *, cwd: RemotePath | None = None) -> DriveBatch:
        """Stage ordered changes, submitted on successful batch exit."""
        self._state.check()
        return DriveBatch(self._submit_batch, lambda path: resolve_path(path, cwd))

    async def flush(self) -> DriveFsFlushResult:
        """Flush all pending Drive writes, including writes by other callers."""
        return await self._state.flush()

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
        """Open a sequential Drive file; writes stream to the direct write API."""
        self._state.check()
        if mode in ("r", "rb") and if_revision is not None:
            raise ValueError("if_revision is only supported for writes")
        if mode in ("w", "wb") and ref is not None:
            raise ValueError("ref is only supported for reads")
        return open_async_file(
            self._core.api,
            resolve_path(path, cwd),
            mode,
            encoding=encoding,
            errors=errors,
            newline=newline,
            size=size,
            permissions=permissions,
            ref=ref,
            if_revision=if_revision,
            on_write_attempt=self._state.attempted,
            on_open=self._state.writer_opened,
            on_close=self._state.writer_closed,
        )

    def open_read(
        self,
        path: RemotePath,
        *,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> DriveReadStream:
        self._state.check()
        return DriveReadStream(
            self._core.open_read(resolve_path(path), ref=ref, start=start, end=end)
        )

    async def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[DriveReadStream]:
        self._state.check()
        stream, snapshot = await self._core.export(path=resolve_path(path), since=since)
        return DriveFsExport(stream=DriveReadStream(stream), snapshot_id=snapshot)

    async def import_archive(
        self, content: AsyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        stream = (
            bytes(content)
            if isinstance(content, (bytes, bytearray, memoryview))
            else AsyncByteStreamRuntime.reader(content)
        )
        target = resolve_path(path)
        self._state.attempted()
        try:
            return await self._core.import_archive(stream, path=target, if_revision=if_revision)
        finally:
            self._state.completed()
