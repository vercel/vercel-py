"""Shared async-shaped implementation of Drive filesystem operations."""

import base64
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Generic, Literal, TypeVar

from httpx2 import Response
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from vercel._internal.core.byte_stream import ReadableByteStream
from vercel._internal.core.http import StreamingResponse
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.fs_api import DriveFilesystemAPI

RemotePath = str | os.PathLike[str]
StreamT = TypeVar("StreamT")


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


class FilesystemCore:
    """Neutral operations; changes except flush have no implicit retries."""

    def __init__(self, api: DriveFilesystemAPI, response_error: type[DriveResponseError]) -> None:
        self.api = api
        self.response_error = response_error

    async def capabilities(self, *, ref: str | None = None) -> DriveFsCapabilities:
        response = await self.api.request("GET", "capabilities", params=_compact(ref=ref))
        return _parse(response, _CapabilitiesResponse, self.response_error).capabilities

    async def stat(self, path: RemotePath, *, ref: str | None = None) -> DriveFsStat:
        response = await self.api.request("GET", "stat", params=_compact(path=_path(path), ref=ref))
        return _parse(response, _StatResponse, self.response_error).stat

    async def listdir(
        self,
        path: RemotePath = "/",
        *,
        recursive: bool = False,
        page_size: int | None = None,
        ref: str | None = None,
    ) -> list[DriveFsStat]:
        if page_size is not None and (
            isinstance(page_size, bool) or not isinstance(page_size, int)
        ):
            raise TypeError("page_size must be an integer")
        if page_size is not None and not 1 <= page_size <= 1000:
            raise ValueError("page_size must be between 1 and 1000")
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        params = _compact(
            path=_path(path), recursive=str(recursive).lower(), limit=page_size, ref=ref
        )
        result: list[DriveFsStat] = []
        seen: set[str] = set()
        while True:
            response = await self.api.request("GET", "list", params=params)
            page = _parse(response, _ListResponse, self.response_error)
            result.extend(page.entries)
            cursor = page.pagination.next
            if cursor is None:
                return result
            if not cursor or cursor in seen:
                raise self.response_error(
                    "Drive filesystem pagination returned a repeated or empty cursor"
                )
            seen.add(cursor)
            params["cursor"] = cursor

    async def read_bytes(self, path: RemotePath, *, ref: str | None = None) -> bytes:
        response = await self.api.request("GET", "read", params=_compact(path=_path(path), ref=ref))
        return response.content

    async def write_bytes(
        self,
        path: RemotePath,
        data: bytes,
        *,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        response = await self.api.request(
            "POST",
            "write",
            params=_compact(path=_path(path), mode=_mode(mode), ifRevision=if_revision),
            content=bytes(data),
        )
        _parse(response, _ChangeResponse, self.response_error)

    async def remove(
        self, path: RemotePath, *, recursive: bool = False, if_revision: str | None = None
    ) -> None:
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        response = await self.api.request(
            "POST",
            "rm",
            json=_compact(path=_path(path), recursive=recursive, ifRevision=if_revision),
        )
        _parse(response, _ChangeResponse, self.response_error)

    async def rename(
        self, old_path: RemotePath, new_path: RemotePath, *, if_revision: str | None = None
    ) -> None:
        response = await self.api.request(
            "POST",
            "rename",
            json=_compact(
                **{"from": _path(old_path), "to": _path(new_path), "ifRevision": if_revision}
            ),
        )
        _parse(response, _ChangeResponse, self.response_error)

    async def batch(
        self,
        ops: Sequence[Mapping[str, Any]],
        *,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> DriveFsFlushResult | None:
        if not isinstance(flush, bool):
            raise TypeError("flush must be a bool")
        if not 1 <= len(ops) <= 50:
            raise ValueError("batch must contain between 1 and 50 operations")
        response = await self.api.request(
            "POST",
            "batch",
            json=_compact(ops=[_wire_op(op) for op in ops], flush=flush, ifRevision=if_revision),
        )
        if flush:
            return _parse(response, DriveFsFlushResult, self.response_error)
        _parse(response, _ChangeResponse, self.response_error)
        return None

    async def mkdir(
        self,
        path: RemotePath,
        *,
        recursive: bool = False,
        mode: int | None = None,
        if_revision: str | None = None,
    ) -> None:
        await self.batch(
            [{"op": "mkdir", "path": path, "recursive": recursive, "mode": mode}],
            if_revision=if_revision,
        )

    async def flush(self) -> DriveFsFlushResult:
        response = await self.api.request("POST", "flush")
        return _parse(response, DriveFsFlushResult, self.response_error)

    async def import_archive(
        self,
        content: bytes | ReadableByteStream,
        *,
        path: RemotePath = "/",
        if_revision: str | None = None,
    ) -> DriveFsFlushResult:
        response = await self.api.import_archive(
            content, params=_compact(path=_path(path), ifRevision=if_revision)
        )
        return _parse(response, DriveFsFlushResult, self.response_error)

    def open_read(
        self,
        path: RemotePath,
        *,
        ref: str | None = None,
        start: int | None = None,
        end: int | None = None,
    ) -> "StreamCore":
        params = _compact(path=_path(path), ref=ref)
        range_header = _range(start, end)
        headers = {} if range_header is None else {"range": range_header}
        return StreamCore(lambda: self.api.open_response("read", params=params, headers=headers))

    async def export(
        self, *, path: RemotePath = "/", since: str | None = None
    ) -> tuple["StreamCore", str]:
        response = await self.api.open_response(
            "export", params=_compact(path=_path(path), since=since)
        )
        snapshot = response.response.headers.get("drive-snapshot")
        if not snapshot:
            await response.aclose()
            raise self.response_error(
                "Drive filesystem export response has no Drive-Snapshot header"
            )
        return StreamCore(response=response), snapshot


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
