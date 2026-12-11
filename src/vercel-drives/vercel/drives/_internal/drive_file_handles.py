"""Streaming, single-use Drive file handle state machines.

The writer sends the direct filesystem write request, not a tar archive.  A
successful close only means that the server accepted the response; aborting a
request cannot establish whether a remote mutation happened.
"""

import codecs
import io
import os
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

import anyio

from vercel._internal.core.http import StreamingRequest, StreamingResponse
from vercel.drives._internal.filesystem import _ChangeResponse, _mode, _parse, _path
from vercel.drives._internal.fs_api import DriveFilesystemAPI, drive_fs_error

MAX_FILE_SIZE = 3_670_016  # 3.5 MiB
CHUNK_SIZE = 64 * 1024
WriterCallback = Callable[["WriterCore"], None]


def validate_options(
    path: str,
    mode: str,
    encoding: str | None,
    errors: str | None,
    newline: str | None,
    size: int | None,
    permissions: int | None,
) -> tuple[str, str, str, str]:
    path = _path(path)
    if mode not in ("r", "rb", "w", "wb"):
        raise ValueError("mode must be 'r', 'rb', 'w', or 'wb'")
    if "b" in mode and (encoding is not None or errors is not None or newline is not None):
        raise ValueError("encoding, errors, and newline are not supported in binary mode")
    if newline not in (None, "", "\n", "\r", "\r\n"):
        raise ValueError("illegal newline value")
    if size is not None:
        if mode != "wb":
            raise ValueError("size is only supported in 'wb' mode")
        if isinstance(size, bool) or not isinstance(size, int):
            raise TypeError("size must be an integer")
        if size < 0 or size > MAX_FILE_SIZE:
            raise ValueError(f"size must be between 0 and {MAX_FILE_SIZE}")
    if permissions is not None:
        if mode.startswith("r"):
            raise ValueError("permissions are not supported in read mode")
        _mode(permissions)
    encoding = "utf-8" if encoding is None else encoding
    errors = "strict" if errors is None else errors
    if "b" not in mode:
        codecs.lookup(encoding)
        codecs.lookup_error(errors)
    return path, mode, encoding, errors


def _validate_read_size(size: int) -> None:
    if not isinstance(size, int):
        raise TypeError("size must be an integer")
    if size < -1:
        raise ValueError("size must be -1 or non-negative")


class HandleCore:
    def __init__(self, name: str, mode: str) -> None:
        self.name = name
        self.mode = mode
        self.closed = False
        self._active = False

    def readable(self) -> bool:
        return self.mode.startswith("r")

    def writable(self) -> bool:
        return self.mode.startswith("w")

    def _enter(self) -> None:
        if self.closed or self._active:
            raise ValueError("I/O operation on closed or already-entered file")
        self._active = True

    def _check(self) -> None:
        if self.closed or not self._active:
            raise ValueError("I/O operation on closed or unopened file")


class ReaderCore(HandleCore):
    def __init__(
        self,
        api: DriveFilesystemAPI,
        path: str,
        mode: str,
        encoding: str,
        errors: str,
        newline: str | None,
        ref: str | None,
    ) -> None:
        super().__init__(path, mode)
        params = {"path": path}
        if ref is not None:
            params["ref"] = ref
        self._api = api
        self._params = params
        self._response_stream: StreamingResponse | None = None
        self._buffer = b"" if mode == "rb" else ""
        self._eof = False
        self._newline = newline
        self._decoder: Any = None
        if mode == "r":
            self._decoder = codecs.getincrementaldecoder(encoding)(errors)
            if newline in (None, ""):
                self._decoder = io.IncrementalNewlineDecoder(self._decoder, newline is None)

    async def enter(self) -> None:
        self._enter()
        try:
            self._response_stream = await self._api.open_response("read", params=self._params)
        except BaseException:
            self.closed = True
            raise

    async def _pump(self) -> None:
        assert self._response_stream is not None
        try:
            data = await anext(self._response_stream)
        except StopAsyncIteration:
            self._eof = True
            data = b""
            await self._response_stream.aclose()
            self._response_stream = None
        if self.mode == "rb":
            assert isinstance(self._buffer, bytes)
            self._buffer += data
        else:
            assert isinstance(self._buffer, str)
            self._buffer += self._decoder.decode(data, final=self._eof)

    def _take(self, size: int) -> bytes | str:
        result = self._buffer if size < 0 else self._buffer[:size]
        self._buffer = self._buffer[len(result) :]
        return result

    async def read(self, size: int = -1) -> bytes | str:
        self._check()
        _validate_read_size(size)
        while not self._eof and (size < 0 or len(self._buffer) < size):
            await self._pump()
        return self._take(size)

    def _line_end(self, limit: int) -> int | None:
        text = self._buffer[:limit]
        if isinstance(text, bytes):
            index = text.find(b"\n")
            return None if index < 0 else index + 1
        if self._newline == "":
            for index, char in enumerate(text):
                if char == "\n":
                    return index + 1
                if char == "\r":
                    if index + 1 < len(text):
                        return index + (2 if text[index + 1] == "\n" else 1)
                    if self._eof or limit < len(self._buffer):
                        return index + 1
                    return None
            return None
        newline = "\n" if self._newline is None else self._newline
        index = text.find(newline)
        return None if index < 0 else index + len(newline)

    async def readline(self, size: int = -1) -> bytes | str:
        self._check()
        _validate_read_size(size)
        while True:
            limit = len(self._buffer) if size < 0 else min(size, len(self._buffer))
            end = self._line_end(limit)
            if end is not None:
                return self._take(end)
            if (size >= 0 and len(self._buffer) >= size) or self._eof:
                return self._take(limit)
            await self._pump()

    async def readinto(self, buffer: object) -> int:
        if self.mode != "rb":
            raise io.UnsupportedOperation("readinto")
        view = memoryview(buffer)  # type: ignore[arg-type]
        if view.readonly:
            raise TypeError("readinto() argument must be read-write bytes-like object")
        data = await self.read(view.nbytes)
        assert isinstance(data, bytes)
        view.cast("B")[: len(data)] = data
        return len(data)

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            if self._response_stream is not None:
                await self._response_stream.aclose()
                self._response_stream = None


class WriterCore(HandleCore):
    """A registered in-flight write. ``abort`` is async-shaped for both runtimes."""

    def __init__(
        self,
        api: DriveFilesystemAPI,
        path: str,
        mode: str,
        encoding: str,
        errors: str,
        newline: str | None,
        size: int | None,
        permissions: int | None,
        if_revision: str | None,
        on_write_attempt: Callable[[], None],
        on_open: WriterCallback | None,
        on_close: WriterCallback | None,
        *,
        async_runtime: bool,
    ) -> None:
        super().__init__(path, mode)
        self._api = api
        self._params = {"path": path, "mode": _mode(permissions), "ifRevision": if_revision}
        self._size = size
        self._written = 0
        self.succeeded: bool = False
        self._on_write_attempt = on_write_attempt
        self._on_open = on_open
        self._on_close = on_close
        self._registered = False
        self._context: AbstractAsyncContextManager[StreamingRequest] | None = None
        self._request: StreamingRequest | None = None
        self._async_runtime = async_runtime
        self._cleanup_scope: anyio.CancelScope | None = None
        self._encoder: Any = None
        self._newline = os.linesep if newline is None else newline
        if mode == "w":
            self._encoder = codecs.getincrementalencoder(encoding)(errors)

    async def enter(self) -> None:
        self._enter()
        try:
            if self._on_open is not None:
                self._registered = True
                self._on_open(self)
            self._on_write_attempt()
            self._context = await self._api.open_write_stream(params=self._params)
            if self._async_runtime:
                # The transport's task group must exit before this enclosing
                # scope. Enable its shield only for abort/cleanup.
                self._cleanup_scope = anyio.CancelScope()
                self._cleanup_scope.__enter__()
            self._request = await self._context.__aenter__()
        except BaseException:
            self._context = None
            if self._cleanup_scope is not None:
                self._cleanup_scope.__exit__(None, None, None)
                self._cleanup_scope = None
            self.closed = True
            self._unregister()
            raise

    def _unregister(self) -> None:
        if self._registered:
            self._registered = False
            if self._on_close is not None:
                self._on_close(self)

    async def _response(self, response: StreamingResponse, *, confirm_write: bool = True) -> None:
        try:
            if not response.response.is_success:
                raise drive_fs_error(response.response)
            _parse(response.response, _ChangeResponse, self._api._client.response_error)
            if confirm_write:
                self.succeeded = True
        finally:
            await response.aclose()

    async def _send(self, data: bytes) -> None:
        total = self._written + len(data)
        if total > MAX_FILE_SIZE or (self._size is not None and total > self._size):
            raise ValueError("file exceeds maximum or declared size")
        assert self._request is not None
        for offset in range(0, len(data), CHUNK_SIZE):
            try:
                await self._request.write(data[offset : offset + CHUNK_SIZE])
            except (anyio.BrokenResourceError, anyio.ClosedResourceError):
                # finish exposes a buffered non-success response if the server
                # rejected the body before consuming it.
                response = await self._request.finish()
                await self._response(response, confirm_write=False)
                raise
        self._written = total

    async def write(self, data: bytes | str) -> int:
        self._check()
        try:
            if self.mode == "wb":
                if not isinstance(data, (bytes, bytearray, memoryview)):
                    raise TypeError("a bytes-like object is required")
                count = memoryview(data).nbytes
                if self._written + count > MAX_FILE_SIZE or (
                    self._size is not None and self._written + count > self._size
                ):
                    raise ValueError("file exceeds maximum or declared size")
                view = memoryview(data)
                if not view.contiguous:
                    view = memoryview(bytes(view))
                view = view.cast("B")
                for offset in range(0, count, CHUNK_SIZE):
                    await self._send(bytes(view[offset : offset + CHUNK_SIZE]))
                return count
            if not isinstance(data, str):
                raise TypeError("write() argument must be str")
            for offset in range(0, len(data), CHUNK_SIZE // 4):
                text = data[offset : offset + CHUNK_SIZE // 4]
                if self._newline not in ("", "\n"):
                    text = text.replace("\n", self._newline)
                await self._send(self._encoder.encode(text))
            return len(data)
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
            if self._encoder is not None:
                await self._send(self._encoder.encode("", final=True))
            if self._size is not None and self._written != self._size:
                raise ValueError("file is shorter than declared size")
            assert self._request is not None
            await self._response(await self._request.finish())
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
        scope = self._cleanup_scope
        if scope is not None:
            scope.shield = True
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
                try:
                    if scope is not None:
                        scope.__exit__(None, None, None)
                finally:
                    self._cleanup_scope = None
                    self._unregister()

    async def abort(self) -> None:
        if self.closed:
            return
        self.closed = True
        await self._release(abort=True)
