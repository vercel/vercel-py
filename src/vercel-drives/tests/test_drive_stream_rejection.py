"""Early responses for Drive's streamed import and direct file writes."""

import json
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

import anyio
import anyio.to_thread
import httpx2 as httpx
import pytest

from vercel._internal.core.http import (
    AsyncTransport,
    BaseTransport,
    StreamingRequest,
    StreamingResponse,
    SyncTransport,
)
from vercel._internal.core.http.transport import _AsyncStreamingRequest, _SyncStreamingRequest
from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.api_client import DriveApiClient
from vercel.drives._internal.async_drive_file import AsyncDriveWriter, open_async_file
from vercel.drives._internal.fs_api import (
    DriveFilesystemAPI,
    DriveForbiddenError,
    DriveFsError,
    DriveRateLimitError,
)
from vercel.drives._internal.options import DriveCredentials
from vercel.drives._internal.sync_drive_file import SyncDriveWriter, open_sync_file

_CASES = [
    (401, "unauthorized", DriveFsError),
    (403, "forbidden", DriveForbiddenError),
    (429, "rate_limit_exceeded", DriveRateLimitError),
]
_RUNTIMES = ["sync", "asyncio", "trio"]


async def _credentials() -> DriveCredentials:
    return DriveCredentials("token", "team", "project")


def _api(transport: BaseTransport, base_url: str = "http://test") -> DriveFilesystemAPI:
    return DriveFilesystemAPI(
        DriveApiClient(base_url=base_url, credentials_factory=_credentials, transport=transport),
        lambda: None,
        "drive",
        project_id="project",
    )


class _Reader:
    def __init__(self) -> None:
        self.reads = 0

    async def read(self, size: int = -1, /) -> bytes:
        self.reads += 1
        return b"archive data" if self.reads == 1 else b""


class _Observations:
    def __init__(self) -> None:
        self.requests = 0
        self.response: httpx.Response | None = None
        self.write_error: BaseException | None = None
        self.finished = 0
        self.response_closed = 0
        self.read_error = httpx.ReadError("test read failure")
        self.force_closed = False


class _SyncPeer(httpx.BaseTransport):
    def __init__(self, observations: _Observations, status: int | None, code: str) -> None:
        self.observations = observations
        self.status = status
        self.code = code

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.observations.requests += 1
        if self.status is None:
            raise self.observations.read_error
        response = httpx.Response(
            self.status,
            json={"error": {"code": self.code, "message": "denied"}},
            headers={"Retry-After": "17"},
        )
        self.observations.response = response
        return response


class _AsyncPeer(httpx.AsyncBaseTransport):
    def __init__(self, observations: _Observations, status: int | None, code: str) -> None:
        self.observations = observations
        self.status = status
        self.code = code

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.observations.requests += 1
        if self.status is None:
            raise self.observations.read_error
        response = httpx.Response(
            self.status,
            json={"error": {"code": self.code, "message": "denied"}},
            headers={"Retry-After": "17"},
        )
        self.observations.response = response
        return response


class _ResponseProbe(StreamingResponse):
    def __init__(self, inner: StreamingResponse, observations: _Observations) -> None:
        self.inner = inner
        self.observations = observations
        self.response = inner.response

    async def __anext__(self) -> bytes:
        return await self.inner.__anext__()

    def aiter_lines(self) -> AsyncIterator[str]:
        return self.inner.aiter_lines()

    async def aclose(self) -> None:
        self.observations.response_closed += 1
        await self.inner.aclose()


class _RequestProbe(StreamingRequest):
    def __init__(self, inner: StreamingRequest, observations: _Observations) -> None:
        self.inner = inner
        self.observations = observations

    async def write(self, data: bytes) -> None:
        try:
            await self.inner.write(data)
        except anyio.BrokenResourceError as error:
            if self.observations.force_closed:
                closed = anyio.ClosedResourceError()
                self.observations.write_error = closed
                raise closed from error
            self.observations.write_error = error
            raise
        except BaseException as error:
            self.observations.write_error = error
            raise

    async def finish(self) -> StreamingResponse:
        self.observations.finished += 1
        return _ResponseProbe(await self.inner.finish(), self.observations)

    async def abort(self) -> None:
        await self.inner.abort()


class _GatedSyncTransport(SyncTransport):
    def __init__(self, client: httpx.Client, observations: _Observations) -> None:
        super().__init__(client)
        self.observations = observations

    @asynccontextmanager
    async def request_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[StreamingRequest]:
        async with super().request_stream(*args, **kwargs) as request:
            assert isinstance(request, _SyncStreamingRequest)
            assert request._finished.wait(10), "early response worker did not finish"
            yield _RequestProbe(request, self.observations)


class _GatedAsyncTransport(AsyncTransport):
    def __init__(self, client: httpx.AsyncClient, observations: _Observations) -> None:
        super().__init__(client)
        self.observations = observations

    @asynccontextmanager
    async def request_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[StreamingRequest]:
        async with super().request_stream(*args, **kwargs) as request:
            assert isinstance(request, _AsyncStreamingRequest)
            with anyio.fail_after(10):
                await request._done.wait()
            yield _RequestProbe(request, self.observations)


async def _operation(
    api: DriveFilesystemAPI, runtime: str, operation: str, reader: _Reader
) -> None:
    if operation == "import":
        await api.import_archive(reader)
    elif runtime == "sync":
        writer = cast(SyncDriveWriter[bytes], open_sync_file(api, "/file", "wb"))
        assert isinstance(writer, SyncDriveWriter)
        try:
            with writer:
                writer.write(b"data")
        finally:
            assert writer.closed
    else:
        async_writer = cast(AsyncDriveWriter[bytes], open_async_file(api, "/file", "wb"))
        assert isinstance(async_writer, AsyncDriveWriter)
        try:
            async with async_writer:
                await async_writer.write(b"data")
        finally:
            assert async_writer.closed


def _memory_case(
    runtime: str, operation: str, status: int | None, code: str, *, force_closed: bool = False
) -> tuple[BaseException, _Observations, _Reader]:
    observations = _Observations()
    observations.force_closed = force_closed
    reader = _Reader()

    async def run() -> BaseException:
        if runtime == "sync":
            with httpx.Client(transport=_SyncPeer(observations, status, code)) as client:
                with pytest.raises(BaseException) as caught:
                    await _operation(
                        _api(_GatedSyncTransport(client, observations)), runtime, operation, reader
                    )
        else:
            async with httpx.AsyncClient(
                transport=_AsyncPeer(observations, status, code)
            ) as client:
                with pytest.raises(BaseException) as caught:
                    await _operation(
                        _api(_GatedAsyncTransport(client, observations)), runtime, operation, reader
                    )
        return caught.value

    error = iter_coroutine(run()) if runtime == "sync" else anyio.run(run, backend=runtime)
    return error, observations, reader


@pytest.mark.parametrize("runtime", _RUNTIMES)
@pytest.mark.parametrize("operation", ["import", "write"])
@pytest.mark.parametrize("force_closed", [False, True], ids=["broken", "closed"])
@pytest.mark.parametrize(("status", "code", "error_type"), _CASES)
def test_buffered_early_error_is_typed_and_closed(
    runtime: str,
    operation: str,
    force_closed: bool,
    status: int,
    code: str,
    error_type: type[DriveFsError],
) -> None:
    error, seen, reader = _memory_case(runtime, operation, status, code, force_closed=force_closed)
    assert type(error) is error_type
    assert error.status_code == status
    assert error.code == code
    assert error.retry_after == 17
    assert error.data == {"error": {"code": code, "message": "denied"}}
    assert error.response is seen.response
    assert error.response.is_closed
    assert seen.requests == 1
    assert type(seen.write_error) is (
        anyio.ClosedResourceError if force_closed else anyio.BrokenResourceError
    )
    assert seen.finished == 1
    assert seen.response_closed == 1
    if operation == "import":
        assert reader.reads == 1


@pytest.mark.parametrize("runtime", _RUNTIMES)
@pytest.mark.parametrize("operation", ["import", "write"])
def test_early_success_is_not_accepted(runtime: str, operation: str) -> None:
    error, seen, reader = _memory_case(runtime, operation, 200, "unused")
    assert isinstance(error, anyio.BrokenResourceError)
    assert isinstance(seen.write_error, anyio.BrokenResourceError)
    # A premature success must not replace the write failure or create success.
    if operation == "import":
        assert error is seen.write_error
        assert reader.reads == 1
    assert seen.response is not None and seen.response.is_closed
    assert seen.requests == 1
    assert seen.finished == 1


@pytest.mark.parametrize("runtime", _RUNTIMES)
@pytest.mark.parametrize("operation", ["import", "write"])
def test_transport_read_error_is_not_converted_or_retried(runtime: str, operation: str) -> None:
    error, seen, _ = _memory_case(runtime, operation, None, "")
    assert error is seen.read_error
    assert seen.write_error is seen.read_error
    assert seen.requests == 1
    assert seen.response is None
    assert seen.finished == 0


@pytest.mark.parametrize("runtime", _RUNTIMES)
@pytest.mark.parametrize(("status", "code", "error_type"), _CASES)
def test_real_socket_direct_writer_rejection(
    runtime: str, status: int, code: str, error_type: type[DriveFsError]
) -> None:
    sent = threading.Event()
    requests: list[str] = []
    body = json.dumps({"error": {"code": code, "message": "denied"}}).encode()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            requests.append(self.path)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Retry-After", "17")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            self.close_connection = True
            sent.set()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"
    completed = False

    async def run() -> BaseException:
        nonlocal completed
        if runtime == "sync":
            with httpx.Client(timeout=10, trust_env=False) as client:
                writer = cast(
                    SyncDriveWriter[bytes],
                    open_sync_file(_api(SyncTransport(client), url), "/file", "wb"),
                )
                assert isinstance(writer, SyncDriveWriter)
                with pytest.raises((DriveFsError, httpx.TransportError)) as caught:
                    with writer:
                        assert sent.wait(10)
                        for _ in range(32):
                            writer.write(b"x" * 65536)
                    completed = True
                assert writer.closed
        else:
            async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
                async_writer = cast(
                    AsyncDriveWriter[bytes],
                    open_async_file(_api(AsyncTransport(client), url), "/file", "wb"),
                )
                assert isinstance(async_writer, AsyncDriveWriter)
                with pytest.raises((DriveFsError, httpx.TransportError)) as caught:
                    with anyio.fail_after(30):
                        async with async_writer:
                            assert await anyio.to_thread.run_sync(sent.wait, 10)
                            for _ in range(32):
                                await async_writer.write(b"x" * 65536)
                        completed = True
                assert async_writer.closed
        return caught.value

    try:
        error = iter_coroutine(run()) if runtime == "sync" else anyio.run(run, backend=runtime)
        assert sent.is_set()
        assert not completed
        assert len(requests) == 1
        if isinstance(error, DriveFsError):
            assert type(error) is error_type
            assert error.status_code == status
            assert error.code == code
            assert error.retry_after == 17
            assert error.response.is_closed
        else:
            # httpcore may lose the unread response after the peer closes; the
            # SDK must preserve a genuine transport error rather than fabricate it.
            assert isinstance(error, httpx.TransportError)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)
