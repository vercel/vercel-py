"""Synchronous Drive filesystem facade."""

from types import TracebackType
from typing import Any, Literal, Self, overload

from vercel._internal.core.byte_stream import SyncByteSource, SyncByteStreamRuntime
from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.byte_stream import SyncSource, sync_chunks
from vercel.drives._internal.filesystem import (
    DriveFsCapabilities,
    DriveFsExport,
    DriveFsFlushResult,
    DriveFsStat,
    FilesystemCore,
    StreamCore,
)
from vercel.drives._internal.scope import DriveDirectoryEntry, RemotePath
from vercel.drives._internal.sync_batch import SyncDriveBatch
from vercel.drives._internal.sync_drive_file import SyncDriveReader, SyncDriveWriter, open_sync_file


class SyncDriveReadStream:
    """A lazy, sequential byte stream. Use as a context manager.

    Not thread-safe; use a separate handle per thread.
    """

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

    def __enter__(self) -> Self:
        self._core.enter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        iter_coroutine(self._core.exit(exc))

    def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        return iter_coroutine(self._core.capabilities(ref=ref))

    def stat(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> DriveFsStat:
        """Describe the entry itself without following symlinks."""
        return iter_coroutine(self._core.stat(path, cwd=cwd, ref=ref))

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
        return iter_coroutine(
            self._core.listdir(path, cwd=cwd, recursive=recursive, page_size=page_size, ref=ref)
        )

    def read_bytes(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> bytes:
        return iter_coroutine(self._core.read_bytes(path, cwd=cwd, ref=ref))

    def read_text(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        return iter_coroutine(
            self._core.read_text(path, cwd=cwd, encoding=encoding, errors=errors, ref=ref)
        )

    def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        cwd: RemotePath | None = None,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        iter_coroutine(
            self._core.write_bytes(path, data, cwd=cwd, mode=mode, if_revision=if_revision)
        )

    def write_byte_stream(
        self,
        path: RemotePath,
        source: SyncSource,
        *,
        cwd: RemotePath | None = None,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        """Upload a caller-owned byte reader or iterable with backpressure."""
        iter_coroutine(
            self._core.write_byte_stream(
                path, sync_chunks(source), cwd=cwd, mode=mode, if_revision=if_revision
            )
        )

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
        iter_coroutine(
            self._core.write_text(
                path,
                text,
                cwd=cwd,
                encoding=encoding,
                errors=errors,
                mode=mode,
                if_revision=if_revision,
            )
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
        iter_coroutine(
            self._core.mkdir(path, cwd=cwd, recursive=recursive, mode=mode, if_revision=if_revision)
        )

    def remove(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        if_revision: str | None = None,
    ) -> None:
        iter_coroutine(
            self._core.remove(path, cwd=cwd, recursive=recursive, if_revision=if_revision)
        )

    def rename(
        self,
        source: RemotePath,
        destination: RemotePath,
        *,
        cwd: RemotePath | None = None,
        if_revision: str | None = None,
    ) -> None:
        iter_coroutine(self._core.rename(source, destination, cwd=cwd, if_revision=if_revision))

    def batch(
        self, *, cwd: RemotePath | None = None, flush: bool = False, if_revision: str | None = None
    ) -> SyncDriveBatch:
        """Stage ordered changes, submitted on successful batch exit.

        `if_revision` checks the Drive revision at batch start. With `flush`,
        the server flushes after the last operation and `batch.last_flush` holds
        its result. A batch is not atomic and a failure may leave changes.
        """
        return self._core.batch(SyncDriveBatch, cwd=cwd, flush=flush, if_revision=if_revision)

    def flush(self) -> DriveFsFlushResult:
        """Flush all pending Drive writes, including writes by other callers."""
        return iter_coroutine(self._core.flush())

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
        """Open a sequential file; writes stage locally until successful close."""
        return open_sync_file(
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
    ) -> SyncDriveReadStream:
        """Return a lazy byte stream over part or all of a file.

        ``path`` is resolved relative to ``cwd`` when given. ``start`` and
        ``end`` are non-negative byte offsets and ``end`` is inclusive, matching
        HTTP Range and the TypeScript SDK. Omit either bound to read from the
        start or through the end of the file. Use ``ref`` to read a snapshot.
        """
        return SyncDriveReadStream(
            self._core.read_byte_stream(path, cwd=cwd, ref=ref, start=start, end=end)
        )

    def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[SyncDriveReadStream]:
        return iter_coroutine(self._core.export(SyncDriveReadStream, path=path, since=since))

    def import_archive(
        self, content: SyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        return iter_coroutine(
            self._core.import_archive(
                content, reader=SyncByteStreamRuntime.reader, path=path, if_revision=if_revision
            )
        )
