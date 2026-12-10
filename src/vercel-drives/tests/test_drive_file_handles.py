"""Drive file handles use bounded direct streams and own their request scopes."""

import anyio
import httpx2 as httpx
import pytest

from vercel._internal.core.http import AsyncTransport, BaseTransport, SyncTransport
from vercel.drives._internal.api_client import DriveApiClient
from vercel.drives._internal.async_drive_file import (
    AsyncDriveReader,
    AsyncDriveWriter,
    open_async_file,
)
from vercel.drives._internal.drive_file_handles import CHUNK_SIZE, MAX_FILE_SIZE, WriterCore
from vercel.drives._internal.fs_api import DriveFilesystemAPI, DriveFsError
from vercel.drives._internal.options import DriveCredentials
from vercel.drives._internal.sync_drive_file import SyncDriveReader, SyncDriveWriter, open_sync_file


class SyncServer(httpx.BaseTransport):
    def __init__(self, *, early: bool = False) -> None:
        self.early = early
        self.calls: list[httpx.Request] = []
        self.chunks: list[bytes] = []
        self.finished = False
        self.read_body = b"caf\xc3\xa9\r\nsecond\rthird\n"

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if request.method == "GET":
            return httpx.Response(200, content=self.read_body)
        if self.early:
            return httpx.Response(403, json={"error": {"code": "forbidden", "message": "denied"}})
        try:
            assert isinstance(request.stream, httpx.SyncByteStream)
            for chunk in request.stream:
                self.chunks.append(chunk)
            self.finished = True
        except BaseException:
            raise
        return httpx.Response(200, json={"ok": True})


class AsyncServer(httpx.AsyncBaseTransport):
    def __init__(self, *, early: bool = False) -> None:
        self.early = early
        self.calls: list[httpx.Request] = []
        self.chunks: list[bytes] = []
        self.finished = False
        self.read_body = b"caf\xc3\xa9\r\nsecond\rthird\n"

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if request.method == "GET":
            return httpx.Response(200, content=self.read_body)
        if self.early:
            return httpx.Response(403, json={"error": {"code": "forbidden", "message": "denied"}})
        assert isinstance(request.stream, httpx.AsyncByteStream)
        async for chunk in request.stream:
            self.chunks.append(chunk)
            await anyio.lowlevel.checkpoint()
        self.finished = True
        return httpx.Response(200, json={"ok": True})


def api(transport: BaseTransport) -> DriveFilesystemAPI:
    async def credentials() -> DriveCredentials:
        return DriveCredentials("token", "team", "project")

    return DriveFilesystemAPI(
        DriveApiClient(
            base_url="https://test", credentials_factory=credentials, transport=transport
        ),
        lambda: None,
        "drive",
        project_id="project",
    )


def check_request(request: httpx.Request) -> None:
    assert request.url.path == "/v1/drives/drive/fs/write"
    assert dict(request.url.params) == {
        "path": "/test",
        "mode": "640",
        "ifRevision": "abc",
        "teamId": "team",
        "projectId": "project",
    }
    assert request.headers["authorization"] == "Bearer token"
    assert request.headers["user-agent"].startswith("vercel-drives/")
    assert request.headers["content-type"] == "application/octet-stream"


def test_sync_stream_write_scope_and_callbacks() -> None:
    server = SyncServer()
    client = httpx.Client(transport=server)
    fs = api(SyncTransport(client))
    opened: list[WriterCore] = []
    closed: list[WriterCore] = []
    attempted: list[str] = []
    handle = open_sync_file(
        fs,
        "/test",
        "wb",
        permissions=0o640,
        if_revision="abc",
        on_open=opened.append,
        on_close=closed.append,
        on_write_attempt=lambda: attempted.append("yes"),
    )
    assert isinstance(handle, SyncDriveWriter)
    assert server.calls == []
    with handle as f:
        assert f.write(b"a" * (CHUNK_SIZE * 2 + 1)) == CHUNK_SIZE * 2 + 1
        assert len(opened) == 1 and not closed
        f.flush()
    assert attempted == ["yes"] and opened == closed and handle.closed
    assert server.finished and b"".join(server.chunks) == b"a" * (CHUNK_SIZE * 2 + 1)
    assert all(len(c) <= CHUNK_SIZE for c in server.chunks)
    check_request(server.calls[0])
    client.close()


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_streaming_write_read_abort_and_early_error(backend: str) -> None:
    async def run() -> None:
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            opened: list[WriterCore] = []
            closed: list[WriterCore] = []
            handle = open_async_file(
                fs,
                "/test",
                "wb",
                permissions=0o640,
                if_revision="abc",
                on_open=opened.append,
                on_close=closed.append,
            )
            assert isinstance(handle, AsyncDriveWriter)
            async with handle as f:
                assert await f.write(b"a" * (CHUNK_SIZE * 2 + 1)) == CHUNK_SIZE * 2 + 1
            assert opened == closed and handle.closed and server.finished
            assert b"".join(server.chunks) == b"a" * (CHUNK_SIZE * 2 + 1)
            assert all(len(c) <= CHUNK_SIZE for c in server.chunks)
            check_request(server.calls[0])
            reader = open_async_file(fs, "/read", "r", newline=None)
            assert isinstance(reader, AsyncDriveReader)
            async with reader as f:
                assert await f.read(2) == "ca"
                assert [line async for line in f] == ["fé\n", "second\n", "third\n"]
            assert reader.closed
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            active: list[WriterCore] = []
            handle = open_async_file(
                fs, "/test", "wb", on_open=active.append, on_close=active.remove
            )
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(RuntimeError, match="body"):
                async with handle as f:
                    await f.write(b"abc")
                    raise RuntimeError("body")
            assert handle.closed and active == [] and not server.finished
        server = AsyncServer(early=True)
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            handle = open_async_file(fs, "/test", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(DriveFsError) as err:
                async with handle as f:
                    for _ in range(5):
                        await f.write(b"abc")
            assert err.value.status_code == 403 and err.value.code == "forbidden"
            assert handle.closed

    anyio.run(run, backend=backend)


def test_sync_read_overflow_and_body_exception() -> None:
    server = SyncServer()
    client = httpx.Client(transport=server)
    fs = api(SyncTransport(client))
    reader = open_sync_file(fs, "/read", "rb")
    assert isinstance(reader, SyncDriveReader)
    with reader as f:
        buf = bytearray(3)
        assert f.readinto(buf) == 3 and buf == b"caf"
        assert f.readline() == b"\xc3\xa9\r\n"
        assert list(f) == [b"second\rthird\n"]
    writer = open_sync_file(fs, "/test", "wb")
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(ValueError, match="size"):
        with writer as f:
            f.write(b"x" * (MAX_FILE_SIZE + 1))
    assert writer.closed and not server.finished
    server2 = SyncServer()
    client2 = httpx.Client(transport=server2)
    writer = open_sync_file(api(SyncTransport(client2)), "/test", "wb")
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(RuntimeError, match="body"):
        with writer as f:
            f.write(b"abc")
            raise RuntimeError("body")
    assert writer.closed and not server2.finished
    client.close()
    client2.close()


def test_sync_size_mismatch_and_early_response() -> None:
    server = SyncServer()
    client = httpx.Client(transport=server)
    writer = open_sync_file(api(SyncTransport(client)), "/test", "wb", size=4)
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(ValueError, match="shorter"):
        with writer as f:
            f.write(b"abc")
    assert not server.finished
    client.close()
    server = SyncServer(early=True)
    client = httpx.Client(transport=server)
    writer = open_sync_file(api(SyncTransport(client)), "/test", "wb")
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(DriveFsError) as err:
        with writer as f:
            for _ in range(8):
                f.write(b"x")
    assert err.value.code == "forbidden"
    client.close()


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_cancel_and_external_abort(backend: str) -> None:
    async def run() -> None:
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            active: list[WriterCore] = []
            handle = open_async_file(
                fs, "/test", "wb", on_open=active.append, on_close=active.remove
            )
            assert isinstance(handle, AsyncDriveWriter)
            with anyio.move_on_after(0.01):
                async with handle as f:
                    await f.write(b"hello")
                    await anyio.sleep(1)
            assert handle.closed and not active and not server.finished
            handle = open_async_file(
                fs, "/test", "wb", on_open=active.append, on_close=active.remove
            )
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()
            await handle.write(b"unfinished")
            await active[-1].abort()
            assert handle.closed and not active and not server.finished

    anyio.run(run, backend=backend)


def test_sync_maximum_and_size_are_exact() -> None:
    server = SyncServer()
    client = httpx.Client(transport=server)
    handle = open_sync_file(api(SyncTransport(client)), "/test", "wb", size=MAX_FILE_SIZE)
    assert isinstance(handle, SyncDriveWriter)
    with handle as f:
        for _ in range(MAX_FILE_SIZE // CHUNK_SIZE):
            f.write(b"x" * CHUNK_SIZE)
    assert server.finished and sum(map(len, server.chunks)) == MAX_FILE_SIZE
    client.close()


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_text_encoding_and_cap(backend: str) -> None:
    async def run() -> None:
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            handle = open_async_file(fs, "/test", "w", encoding="utf-16-le", newline="\r\n")
            assert isinstance(handle, AsyncDriveWriter)
            async with handle as f:
                assert await f.write("hello\nworld") == 11
            assert b"".join(server.chunks) == "hello\r\nworld".encode("utf-16-le")
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            active: list[WriterCore] = []
            handle = open_async_file(
                fs, "/test", "w", on_open=active.append, on_close=active.remove
            )
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(ValueError, match="size"):
                async with handle as f:
                    await f.write("é" * (MAX_FILE_SIZE // 2 + 1))
            assert handle.closed and not active and not server.finished

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_body_error_survives_failed_abort_and_scope_is_released(backend: str) -> None:
    class Request:
        async def abort(self) -> None:
            raise RuntimeError("cleanup")

    class Context:
        exited = False

        async def __aenter__(self) -> Request:
            return Request()

        async def __aexit__(self, *args: object) -> None:
            self.exited = True

    class Api:
        context = Context()

        async def open_write_stream(self, **kwargs: object) -> Context:
            return self.context

    async def run() -> None:
        fake = Api()
        active: list[WriterCore] = []
        handle = open_async_file(fake, "/test", "wb", on_open=active.append, on_close=active.remove)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="body"):
            async with handle:
                raise ValueError("body")
        assert fake.context.exited and not active and handle.closed

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_real_http_upload_starts_before_close(backend: str) -> None:
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    started = threading.Event()
    received: list[bytes] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            assert self.headers["Transfer-Encoding"] == "chunked"
            while True:
                header = self.rfile.readline()
                if not header:
                    return
                size = int(header.split(b";", 1)[0], 16)
                if size == 0:
                    self.rfile.readline()
                    break
                received.append(self.rfile.read(size))
                self.rfile.read(2)
                started.set()
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def run() -> None:
        async with httpx.AsyncClient() as client:

            async def credentials() -> DriveCredentials:
                return DriveCredentials("token", "team", "project")

            client_api = DriveApiClient(
                base_url=f"http://127.0.0.1:{server.server_port}",
                credentials_factory=credentials,
                transport=AsyncTransport(client),
            )
            fs = DriveFilesystemAPI(client_api, lambda: None, "drive", project_id="project")
            handle = open_async_file(fs, "/test", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            async with handle as writer:
                await writer.write(b"first" * 10000)
                assert await anyio.to_thread.run_sync(started.wait, 3)
                assert received and not writer.closed
                await writer.write(b"second")
        assert b"".join(received) == b"first" * 10000 + b"second"
        received.clear()
        started.clear()
        with httpx.Client() as sync_client:
            sync_api = DriveApiClient(
                base_url=f"http://127.0.0.1:{server.server_port}",
                credentials_factory=credentials,
                transport=SyncTransport(sync_client),
            )
            sync_fs = DriveFilesystemAPI(sync_api, lambda: None, "drive", project_id="project")
            sync_handle = open_sync_file(sync_fs, "/test", "wb")
            assert isinstance(sync_handle, SyncDriveWriter)
            with sync_handle as sync_writer:
                sync_writer.write(b"sync" * 10000)
                assert started.wait(3)
                sync_writer.write(b"tail")
        assert b"".join(received) == b"sync" * 10000 + b"tail"

    try:
        anyio.run(run, backend=backend)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_nested_context_and_cancellation_cleanup(backend: str) -> None:
    from contextlib import asynccontextmanager

    async def run() -> None:
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            active: list[WriterCore] = []

            @asynccontextmanager
            async def outer():  # type: ignore[no-untyped-def]
                try:
                    yield
                finally:
                    for core in reversed(active[:]):
                        await core.abort()

            with anyio.move_on_after(0.01):
                async with outer():
                    handle = open_async_file(
                        fs, "/test", "wb", on_open=active.append, on_close=active.remove
                    )
                    assert isinstance(handle, AsyncDriveWriter)
                    await handle.__aenter__()
                    await handle.write(b"partial")
                    await anyio.sleep(1)
            assert handle.closed and not active and not server.finished

    anyio.run(run, backend=backend)
