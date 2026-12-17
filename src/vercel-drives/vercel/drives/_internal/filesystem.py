"""Shared async-shaped implementation of Drive filesystem operations."""

import base64
import os
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, Literal, Protocol, TypeVar

from httpx2 import Response
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from vercel._internal.core.byte_stream import ReadableByteStream
from vercel._internal.core.http import StreamingResponse
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.fs_api import (
    DriveFilesystemAPI,
    DriveFsError,
    DriveRevisionConflictError,
)
from vercel.drives._internal.scope import (
    DriveDirectoryEntry,
    RemotePath,
    directory_entries,
    resolve_path,
)

if TYPE_CHECKING:
    from vercel.drives._internal.batch import BatchCore

StreamT = TypeVar("StreamT")
_SourceT = TypeVar("_SourceT")
_BatchT = TypeVar("_BatchT", bound="BatchCore")


class _Value(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore", populate_by_name=True, strict=True)


class DriveFsStat(_Value):
    """Metadata for a Drive path. Symlinks are not followed by stat."""

    path: str
    type: Literal["file", "dir", "symlink", "other"]
    size: int | float
    mode: int | float
    mtime: int | float
    link_target: str | None = Field(default=None, alias="linkTarget")


class DriveFsCapabilities(_Value):
    """Filesystem capabilities for a particular ref."""

    writable: bool
    max_file_size: int | float = Field(alias="maxFileSize")


class DriveFsFlushResult(_Value):
    """The committed revision, or None if the Drive has no revision."""

    revision: str | None


@dataclass(frozen=True)
class DriveFsExport(Generic[StreamT]):
    """A tar stream and the snapshot ID for a subsequent incremental export."""

    stream: StreamT
    snapshot_id: str


class _StatResponse(_Value):
    stat: DriveFsStat


class _CapabilitiesResponse(_Value):
    capabilities: DriveFsCapabilities


class _Pagination(_Value):
    count: int | float
    next: str | None


class _ListResponse(_Value):
    entries: list[DriveFsStat]
    pagination: _Pagination


class _ChangeResponse(_Value):
    pass


ModelT = TypeVar("ModelT", bound=BaseModel)


def _parse(response: Response, model: type[ModelT], error: type[DriveResponseError]) -> ModelT:
    try:
        data = response.json()
    except ValueError as exc:
        raise error("Drive filesystem response body could not be decoded as JSON") from exc
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        raise error(
            "Drive filesystem response did not match the expected shape", data=data
        ) from exc


def _path(path: RemotePath) -> str:
    value = os.fspath(path)
    if not isinstance(value, str):
        raise TypeError("Drive paths must be strings or string-valued path-like objects")
    if not value.startswith("/") or "\x00" in value:
        raise ValueError("Drive paths must be absolute and must not contain NUL")
    return value


def _mode(mode: int | None) -> str | None:
    if mode is None:
        return None
    if isinstance(mode, bool) or not isinstance(mode, int):
        raise TypeError("mode must be an integer")
    if not 0 <= mode <= 0o777:
        raise ValueError("mode must be between 0 and 0o777")
    return format(mode, "o")


def _range(start: int | None, end: int | None) -> str | None:
    for name, value in (("start", start), ("end", end)):
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise TypeError(f"{name} must be an integer")
        if value is not None and value < 0:
            raise ValueError(f"{name} must be non-negative")
    first = 0 if start is None else start
    if end is not None and end < first:
        raise ValueError("end must not be less than start")
    if first == 0 and end is None:
        return None
    return f"bytes={first}-{'' if end is None else end}"


def _compact(**values: Any) -> dict[str, Any]:
    return {key: value for key, value in values.items() if value is not None}


def _wire_op(op: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(op, Mapping):
        raise TypeError("batch operations must be mappings")
    name = op.get("op")
    if name in ("write", "write_file", "writeFile"):
        allowed = {"op", "path", "data", "mode"}
        data = op.get("data")
        if isinstance(data, str):
            data = data.encode("utf-8")
        elif isinstance(data, (bytearray, memoryview)):
            data = bytes(data)
        if not isinstance(data, bytes):
            raise TypeError("batch write data must be bytes or str")
        result = _compact(
            op="write",
            path=_path(op["path"]),
            content=base64.b64encode(data).decode("ascii"),
            mode=_mode(op.get("mode")),
        )
    elif name == "mkdir":
        allowed = {"op", "path", "recursive", "mode"}
        recursive = op.get("recursive")
        if recursive is not None and not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        result = _compact(
            op="mkdir", path=_path(op["path"]), parents=recursive, mode=_mode(op.get("mode"))
        )
    elif name in ("rm", "remove"):
        allowed = {"op", "path", "recursive"}
        recursive = op.get("recursive")
        if recursive is not None and not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        result = _compact(op="rm", path=_path(op["path"]), recursive=recursive)
    elif name == "rename":
        allowed = {"op", "old_path", "new_path"}
        result = {"op": "rename", "from": _path(op["old_path"]), "to": _path(op["new_path"])}
    else:
        raise ValueError(f"Unknown batch operation: {name!r}")
    unknown = set(op) - allowed
    if unknown:
        raise ValueError(f"Unexpected batch operation keys: {sorted(unknown)!r}")
    return result


class _Abortable(Protocol):
    succeeded: bool

    async def abort(self) -> None: ...


def _partially_applied(error: DriveFsError, count: int | None) -> bool:
    return not isinstance(error, DriveRevisionConflictError) and (count or 0) > 0


# @lat: [[vercel-drives#Layering]]
class FilesystemCore:
    """Filesystem operations and scope state for one sync or async Drive handle."""

    def __init__(self, api: DriveFilesystemAPI, response_error: type[DriveResponseError]) -> None:
        self.api = api
        self._response_error = response_error
        self._phase: Literal["fresh", "active", "closing", "closed"] = "fresh"
        self._generation = 0
        self._flush_requested_through = 0
        self._inflight = 0
        self.last_flush: DriveFsFlushResult | None = None
        self._writers: list[_Abortable] = []

    def _check_open(self) -> None:
        if self._phase in ("closing", "closed"):
            raise RuntimeError("Drive filesystem scope is closed")

    def enter(self) -> None:
        if self._phase != "fresh":
            raise RuntimeError("Drive filesystem scopes can only be entered once")
        self._phase = "active"

    async def exit(
        self,
        exc: BaseException | None,
        *,
        checkpoint: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        if self._phase != "active":
            raise RuntimeError("Drive filesystem scope is not active")
        self._phase = "closing"
        unclosed = bool(self._writers)
        cleanup_error: BaseException | None = None
        try:
            await self._abort_writers()
            if self._inflight:
                raise RuntimeError(
                    "Drive filesystem scope exited with operations still in progress"
                )
            if not unclosed and (exc is None or isinstance(exc, Exception)):
                if checkpoint is not None:
                    await checkpoint()
                if self._generation > self._flush_requested_through:
                    await self._flush()
        except BaseException as error:
            cleanup_error = error
        finally:
            self._phase = "closed"

        if exc is not None and cleanup_error is not None:
            exc.add_note(
                f"Drive filesystem cleanup failed: {type(cleanup_error).__name__}: {cleanup_error}"
            )
            return
        if exc is None and unclosed:
            unclosed_error = RuntimeError(
                "Drive filesystem scope exited with an open writable file"
            )
            if cleanup_error is not None:
                raise unclosed_error from cleanup_error
            raise unclosed_error
        if cleanup_error is not None:
            raise cleanup_error

    async def _abort_writers(self) -> None:
        error: BaseException | None = None
        for writer in reversed(self._writers.copy()):
            try:
                await writer.abort()
            except BaseException as exc:
                if error is None:
                    error = exc
        if error is not None:
            raise error

    def _attempted(self) -> None:
        self._check_open()
        self._inflight += 1

    def _completed(
        self,
        *,
        succeeded: bool,
        flushed: DriveFsFlushResult | None = None,
        dirty_before: int | None = None,
    ) -> None:
        """Record confirmed changes and only flush coverage that is certain."""
        self._inflight -= 1
        if flushed is not None:
            self.last_flush = flushed
            if dirty_before is not None:
                self._flush_requested_through = max(self._flush_requested_through, dirty_before)
        elif succeeded:
            self._generation += 1

    @contextmanager
    def _change(self) -> Iterator[None]:
        self._attempted()
        succeeded = False
        try:
            yield
            succeeded = True
        finally:
            self._completed(succeeded=succeeded)

    def writer_attempted(self) -> None:
        self._attempted()

    def writer_opened(self, writer: _Abortable) -> None:
        self._check_open()
        self._writers.append(writer)

    def writer_closed(self, writer: _Abortable) -> None:
        if writer in self._writers:
            self._writers.remove(writer)
            self._completed(succeeded=writer.succeeded)

    async def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        self._check_open()
        response = await self.api.request("GET", "capabilities", params=_compact(ref=ref))
        return _parse(response, _CapabilitiesResponse, self._response_error).capabilities

    async def stat(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> DriveFsStat:
        self._check_open()
        response = await self.api.request(
            "GET", "stat", params=_compact(path=resolve_path(path, cwd), ref=ref)
        )
        return _parse(response, _StatResponse, self._response_error).stat

    async def listdir(
        self,
        path: RemotePath = ".",
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        page_size: int | None = None,
        ref: str | None = None,
    ) -> list[DriveDirectoryEntry]:
        self._check_open()
        directory = resolve_path(path, cwd)
        if page_size is not None and (
            isinstance(page_size, bool) or not isinstance(page_size, int)
        ):
            raise TypeError("page_size must be an integer")
        if page_size is not None and not 1 <= page_size <= 1000:
            raise ValueError("page_size must be between 1 and 1000")
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        params = _compact(
            path=directory, recursive=str(recursive).lower(), limit=page_size, ref=ref
        )
        entries: list[DriveFsStat] = []
        seen: set[str] = set()
        while True:
            response = await self.api.request("GET", "list", params=params)
            page = _parse(response, _ListResponse, self._response_error)
            entries.extend(page.entries)
            cursor = page.pagination.next
            if cursor is None:
                return directory_entries(directory, entries, self._response_error)
            if not cursor or cursor in seen:
                raise self._response_error(
                    "Drive filesystem pagination returned a repeated or empty cursor"
                )
            seen.add(cursor)
            params["cursor"] = cursor

    async def read_bytes(
        self, path: RemotePath, *, cwd: RemotePath | None = None, ref: str | None = None
    ) -> bytes:
        self._check_open()
        response = await self.api.request(
            "GET", "read", params=_compact(path=resolve_path(path, cwd), ref=ref)
        )
        return response.content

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
        with self._change():
            if not isinstance(data, (bytes, bytearray, memoryview)):
                raise TypeError("data must be bytes-like")
            response = await self.api.request(
                "POST",
                "write",
                params=_compact(path=target, mode=_mode(mode), ifRevision=if_revision),
                content=bytes(data),
            )
            _parse(response, _ChangeResponse, self._response_error)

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

    async def remove(
        self,
        path: RemotePath,
        *,
        cwd: RemotePath | None = None,
        recursive: bool = False,
        if_revision: str | None = None,
    ) -> None:
        target = resolve_path(path, cwd)
        with self._change():
            if not isinstance(recursive, bool):
                raise TypeError("recursive must be a bool")
            response = await self.api.request(
                "POST",
                "rm",
                json=_compact(path=target, recursive=recursive, ifRevision=if_revision),
            )
            _parse(response, _ChangeResponse, self._response_error)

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
        with self._change():
            response = await self.api.request(
                "POST",
                "rename",
                json=_compact(**{"from": source_path, "to": target, "ifRevision": if_revision}),
            )
            _parse(response, _ChangeResponse, self._response_error)

    def batch(
        self,
        batch_type: type[_BatchT],
        *,
        cwd: RemotePath | None = None,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> _BatchT:
        self._check_open()
        return batch_type(
            self._submit_batch,
            lambda path: resolve_path(path, cwd),
            flush=flush,
            if_revision=if_revision,
        )

    async def _submit_batch(
        self,
        ops: Sequence[Mapping[str, Any]],
        *,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> DriveFsFlushResult | None:
        self._attempted()
        dirty_before = self._generation if flush else None
        succeeded = False
        flushed: DriveFsFlushResult | None = None
        try:
            if not isinstance(flush, bool):
                raise TypeError("flush must be a bool")
            if not 1 <= len(ops) <= 50:
                raise ValueError("batch must contain between 1 and 50 operations")
            response = await self.api.request(
                "POST",
                "batch",
                json=_compact(
                    ops=[_wire_op(op) for op in ops], flush=flush, ifRevision=if_revision
                ),
            )
            if flush:
                flushed = _parse(response, DriveFsFlushResult, self._response_error)
            else:
                _parse(response, _ChangeResponse, self._response_error)
            succeeded = True
            return flushed
        except DriveFsError as error:
            succeeded = _partially_applied(error, error.applied_ops)
            # A revision in a conflict response does not confirm a flush.
            if flush and succeeded and error.revision_present:
                flushed = DriveFsFlushResult(revision=error.revision)
            raise
        finally:
            self._completed(succeeded=succeeded, flushed=flushed, dirty_before=dirty_before)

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
        await self._submit_batch(
            [{"op": "mkdir", "path": target, "recursive": recursive, "mode": mode}],
            if_revision=if_revision,
        )

    async def flush(self) -> DriveFsFlushResult:
        self._attempted()
        try:
            return await self._flush()
        finally:
            self._inflight -= 1

    async def _flush(self) -> DriveFsFlushResult:
        # A failed request may have persisted writes. Never retry it on exit.
        self._flush_requested_through = self._generation
        response = await self.api.request("POST", "flush")
        result = _parse(response, DriveFsFlushResult, self._response_error)
        self.last_flush = result
        return result

    async def import_archive(
        self,
        content: _SourceT,
        *,
        reader: Callable[[_SourceT], ReadableByteStream],
        path: RemotePath = "/",
        if_revision: str | None = None,
    ) -> DriveFsFlushResult:
        stream = (
            bytes(content)
            if isinstance(content, (bytes, bytearray, memoryview))
            else reader(content)
        )
        target = resolve_path(path)
        self._attempted()
        dirty_before = self._generation
        flushed: DriveFsFlushResult | None = None
        partially_applied = False
        try:
            response = await self.api.import_archive(
                stream, params=_compact(path=target, ifRevision=if_revision)
            )
            flushed = _parse(response, DriveFsFlushResult, self._response_error)
            return flushed
        except DriveFsError as error:
            partially_applied = _partially_applied(error, error.entries_applied)
            raise
        finally:
            self._completed(
                succeeded=flushed is not None or partially_applied,
                flushed=flushed,
                dirty_before=dirty_before,
            )

    def file_path(
        self,
        path: RemotePath,
        mode: str,
        *,
        cwd: RemotePath | None,
        ref: str | None,
        if_revision: str | None,
    ) -> str:
        self._check_open()
        if mode in ("r", "rb") and if_revision is not None:
            raise ValueError("if_revision is only supported for writes")
        if mode in ("w", "wb") and ref is not None:
            raise ValueError("ref is only supported for reads")
        return resolve_path(path, cwd)

    def open_read(
        self,
        path: RemotePath,
        *,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> "StreamCore":
        self._check_open()
        params = _compact(path=resolve_path(path), ref=ref)
        range_header = _range(start, end)
        headers = {} if range_header is None else {"range": range_header}
        return StreamCore(lambda: self.api.open_response("read", params=params, headers=headers))

    async def export(
        self,
        wrap_stream: Callable[["StreamCore"], StreamT],
        *,
        path: RemotePath = "/",
        since: str | None = None,
    ) -> DriveFsExport[StreamT]:
        self._check_open()
        response = await self.api.open_response(
            "export", params=_compact(path=resolve_path(path), since=since)
        )
        snapshot = response.response.headers.get("drive-snapshot")
        if not snapshot:
            await response.aclose()
            raise self._response_error(
                "Drive filesystem export response has no Drive-Snapshot header"
            )
        return DriveFsExport(
            stream=wrap_stream(StreamCore(response=response)), snapshot_id=snapshot
        )


class StreamCore:
    """Own a response, lazily open it, and buffer partial reads."""

    def __init__(
        self,
        opener: Callable[[], Awaitable[StreamingResponse]] | None = None,
        *,
        response: StreamingResponse | None = None,
    ) -> None:
        self._opener = opener
        self._response = response
        self._buffer = bytearray()
        self._eof = False
        self.closed = False

    async def open(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed stream")
        if self._response is None and self._opener is not None:
            self._response = await self._opener()
            self._opener = None

    async def read(self, size: int = -1) -> bytes:
        if not isinstance(size, int):
            raise TypeError("size must be an integer")
        await self.open()
        if size == 0:
            return b""
        while not self._eof and (size < 0 or len(self._buffer) < size):
            assert self._response is not None
            try:
                chunk = await self._response.__anext__()
            except StopAsyncIteration:
                self._eof = True
                await self._response.aclose()
                break
            self._buffer.extend(chunk)
        count = len(self._buffer) if size < 0 else min(size, len(self._buffer))
        result = bytes(self._buffer[:count])
        del self._buffer[:count]
        return result

    async def close(self) -> None:
        if not self.closed:
            if self._response is not None:
                await self._response.aclose()
            self.closed = True
