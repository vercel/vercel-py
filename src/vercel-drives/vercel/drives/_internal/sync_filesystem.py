"""Synchronous Drive filesystem facade."""

from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any, Self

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
    """Perform filesystem operations on a Drive's head or a snapshot ref."""

    def __init__(self, core: FilesystemCore) -> None:
        self._core = core

    def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        """Return the filesystem capabilities for a ref."""
        return iter_coroutine(self._core.capabilities(ref=ref))

    def stat(self, path: RemotePath, *, ref: str | None = None) -> DriveFsStat:
        """Describe a path without following symlinks."""
        return iter_coroutine(self._core.stat(path, ref=ref))

    def listdir(
        self,
        path: RemotePath = "/",
        *,
        recursive: bool = False,
        page_size: int | None = None,
        ref: str | None = None,
    ) -> list[DriveFsStat]:
        """Return every entry, following all pagination cursors."""
        return iter_coroutine(
            self._core.listdir(path, recursive=recursive, page_size=page_size, ref=ref)
        )

    def read_bytes(self, path: RemotePath, *, ref: str | None = None) -> bytes:
        """Read an entire file."""
        return iter_coroutine(self._core.read_bytes(path, ref=ref))

    def read_text(
        self,
        path: RemotePath,
        *,
        encoding: str = "utf-8",
        errors: str = "strict",
        ref: str | None = None,
    ) -> str:
        """Read and decode an entire file."""
        return iter_coroutine(self._core.read_bytes(path, ref=ref)).decode(encoding, errors)

    def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> int:
        """Replace a file and return the number of bytes written."""
        iter_coroutine(self._core.write_bytes(path, data, mode=mode, if_revision=if_revision))
        return len(data)

    def write_text(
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
        iter_coroutine(
            self._core.write_bytes(
                path, data.encode(encoding, errors), mode=mode, if_revision=if_revision
            )
        )
        return len(data)

    def mkdir(
        self,
        path: RemotePath,
        *,
        recursive: bool = False,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        """Create a directory, optionally creating parents."""
        iter_coroutine(
            self._core.mkdir(path, recursive=recursive, mode=mode, if_revision=if_revision)
        )

    def remove(
        self, path: RemotePath, *, recursive: bool = False, if_revision: str | None = None
    ) -> None:
        """Remove a file or directory without following symlinks."""
        iter_coroutine(self._core.remove(path, recursive=recursive, if_revision=if_revision))

    def rename(
        self, old_path: RemotePath, new_path: RemotePath, *, if_revision: str | None = None
    ) -> None:
        """Rename a Drive path."""
        iter_coroutine(self._core.rename(old_path, new_path, if_revision=if_revision))

    def batch(
        self,
        ops: Sequence[Mapping[str, Any]],
        *,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> DriveFsFlushResult | None:
        """Apply up to 50 operations in order; a batch is not atomic."""
        return iter_coroutine(self._core.batch(ops, flush=flush, if_revision=if_revision))

    def flush(self) -> DriveFsFlushResult:
        """Commit pending changes and return the resulting revision."""
        return iter_coroutine(self._core.flush())

    def open_read(
        self,
        path: RemotePath,
        *,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> SyncDriveReadStream:
        """Create a lazy byte stream; end is inclusive."""
        return SyncDriveReadStream(self._core.open_read(path, ref=ref, start=start, end=end))

    def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> DriveFsExport[SyncDriveReadStream]:
        """Create a tar stream and return the ID of its new snapshot."""
        stream, snapshot = iter_coroutine(self._core.export(path=path, since=since))
        return DriveFsExport(stream=SyncDriveReadStream(stream), snapshot_id=snapshot)

    def import_archive(
        self, content: SyncByteSource, *, path: RemotePath = "/", if_revision: str | None = None
    ) -> DriveFsFlushResult:
        """Import a tar archive and flush it; failures may leave partial changes."""
        stream = (
            bytes(content)
            if isinstance(content, (bytes, bytearray, memoryview))
            else SyncByteStreamRuntime.reader(content)
        )
        return iter_coroutine(self._core.import_archive(stream, path=path, if_revision=if_revision))
