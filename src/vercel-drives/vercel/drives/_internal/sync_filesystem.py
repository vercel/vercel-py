"""Synchronous Drive filesystem facade."""

from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any, Literal, Self, overload

from vercel._internal.core.byte_stream import SyncByteSource, SyncByteStreamRuntime
from vercel._internal.core.iter_coroutine import iter_coroutine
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
from vercel.drives._internal.sync_batch import SyncDriveBatch
from vercel.drives._internal.sync_drive_file import SyncDriveReader, SyncDriveWriter, open_sync_file


class SyncDriveReadStream:
    """A lazy, sequential byte stream. Use as a context manager."""

    def __init__(self, core: StreamCore) -> None:
        self._core = core

    @property
    def closed(self) -> bool:
        return self._core.closed

    def __enter__(self) -> Self:
        iter_coroutine(self._core.open())
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def read(self, size: int = -1) -> bytes:
        try:
            return iter_coroutine(self._core.read(size))
        except BaseException:
            self.close()
            raise

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> bytes:
        data = self.read(65536)
        if not data:
            raise StopIteration
        return data

    def close(self) -> None:
        iter_coroutine(self._core.close())


class SyncDriveFilesystem:
    """Drive filesystem operations; enter to flush attempted writes on exit."""

    def __init__(self, core: FilesystemCore) -> None:
        self._core = core
        self._state = ScopeState(core)

    @property
    def last_flush(self) -> DriveFsFlushResult | None:
        """The most recent flush result, or None if this handle has not flushed."""
        return self._state.last_flush

    def __enter__(self) -> Self:
        self._state.enter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        unclosed = self._state.begin_close()
        cleanup_error: BaseException | None = None
        try:
            try:
                iter_coroutine(self._state.abort_writers())
            except BaseException as error:
                cleanup_error = error
            if self._state.has_inflight and cleanup_error is None:
                cleanup_error = RuntimeError(
                    "Drive filesystem scope exited with operations still in progress"
                )
            try:
                iter_coroutine(self._state.flush_pending())
            except BaseException as error:
                if cleanup_error is not None:
                    error.__cause__ = cleanup_error
                cleanup_error = error
        finally:
            self._state.end_close()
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

    def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        self._state.check()
        return iter_coroutine(self._core.capabilities(ref=ref))

    def stat(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> DriveFsStat:
        """Describe the entry itself without following symlinks."""
        self._state.check()
        return iter_coroutine(self._core.stat(resolve_path(path, cwd), ref=ref))

    def listdir(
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
        entries = iter_coroutine(
            self._core.listdir(directory, recursive=recursive, page_size=page_size, ref=ref)
        )
        return directory_entries(directory, entries, self._core.response_error)

    def read_bytes(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> bytes:
        self._state.check()
        return iter_coroutine(self._core.read_bytes(resolve_path(path, cwd), ref=ref))

    def read_text(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        return self.read_bytes(path, cwd=cwd, ref=ref).decode(encoding, errors)

    def write_bytes(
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
            iter_coroutine(self._core.write_bytes(target, data, mode=mode, if_revision=if_revision))
        finally:
            self._state.completed()

    def write_text(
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
        self.write_bytes(
            path, text.encode(encoding, errors), cwd=cwd, mode=mode, if_revision=if_revision
        )

    def mkdir(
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
            iter_coroutine(
                self._core.mkdir(target, recursive=recursive, mode=mode, if_revision=if_revision)
            )
        finally:
            self._state.completed()

    def remove(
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
            iter_coroutine(self._core.remove(target, recursive=recursive, if_revision=if_revision))
        finally:
            self._state.completed()

    def rename(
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
            iter_coroutine(self._core.rename(source_path, target, if_revision=if_revision))
        finally:
            self._state.completed()

    async def _submit_batch(self, ops: Sequence[Mapping[str, Any]]) -> None:
        self._state.attempted()
        try:
            await self._core.batch(ops)
        finally:
            self._state.completed()

    def batch(self, *, cwd: RemotePath | None = None) -> SyncDriveBatch:
        """Stage ordered changes, submitted on successful batch exit."""
        self._state.check()
        return SyncDriveBatch(self._submit_batch, lambda path: resolve_path(path, cwd))

    def flush(self) -> DriveFsFlushResult:
        """Flush all pending Drive writes, including writes by other callers."""
        return iter_coroutine(self._state.flush())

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
    ) -> SyncDriveReader[str]: ...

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
    ) -> SyncDriveReader[bytes]: ...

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
    ) -> SyncDriveWriter[str]: ...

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
    ) -> SyncDriveWriter[bytes]: ...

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
    ) -> SyncDriveReader[Any] | SyncDriveWriter[Any]:
        """Open a sequential Drive file; writes stream to the direct write API."""
        self._state.check()
        if mode in ("r", "rb") and if_revision is not None:
            raise ValueError("if_revision is only supported for writes")
        if mode in ("w", "wb") and ref is not None:
            raise ValueError("ref is only supported for reads")
        return open_sync_file(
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
    ) -> SyncDriveReadStream:
        self._state.check()
        return SyncDriveReadStream(
            self._core.open_read(resolve_path(path), ref=ref, start=start, end=end)
        )

    def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[SyncDriveReadStream]:
        self._state.check()
        stream, snapshot = iter_coroutine(self._core.export(path=resolve_path(path), since=since))
        return DriveFsExport(stream=SyncDriveReadStream(stream), snapshot_id=snapshot)

    def import_archive(
        self, content: SyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        stream = (
            bytes(content)
            if isinstance(content, (bytes, bytearray, memoryview))
            else SyncByteStreamRuntime.reader(content)
        )
        target = resolve_path(path)
        self._state.attempted()
        try:
            return iter_coroutine(
                self._core.import_archive(stream, path=target, if_revision=if_revision)
            )
        finally:
            self._state.completed()
